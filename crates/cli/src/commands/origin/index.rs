//! `decdn origin index <root>`: write the `.decdn/{hh}/{H}.meta` index of an
//! origin root in place (issue #3038).
//!
//! The `.meta` headers are the whole record of what is indexed. A run lists
//! the root and reads every header, then compares each listed path with the
//! fingerprint its header holds, by exact equality:
//!
//! - **unchanged**: a header lists the path with the listed fingerprint;
//! - **modified**: a header lists the path with another fingerprint;
//! - **added**: no header lists the path;
//! - **removed**: a header lists a path the listing does not hold.
//!
//! Added and modified paths are hashed and become sources of the `.meta` of
//! their hash, which is written whole with the outboard just computed. A
//! header that only lost sources is rewritten around its stored outboard, or
//! deleted when no source is left. A header whose bytes do not change is never
//! written, so a run over an unchanged tree writes nothing.
//!
//! A fingerprint is local to the store that listed it: a file's mtime never
//! equals an object's `ETag`, so indexing a bucket after indexing the
//! directory it was uploaded from hashes every object once more.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use anyhow::{Context as _, anyhow};
use bytes::Bytes;
use decdn_bao_range::{
    EncodedOutboard, Fingerprint, MAX_META_HEADER_BYTES, MAX_SOURCES, MetaHeader, Source,
    SourcePath, encode_meta, encode_outboard, meta_key,
};
use decdn_client::uri::{DecdnUri, UriTarget};
use decdn_common::cli::OriginIndexArgs;
use futures_util::{StreamExt as _, TryStreamExt as _};

use super::store::{OriginStore, S3Opts};

/// `.meta` header reads in flight while scanning.
const HEADER_READS_IN_FLIGHT: usize = 32;
/// Sources hashed at once.
const HASHES_IN_FLIGHT: usize = 4;
/// Rewrites and deletions of shrunk headers in flight.
const SHRINK_WRITES_IN_FLIGHT: usize = 32;

/// One path the run hashed, with the URI of its content.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Indexed {
    /// The path under the root.
    pub path: SourcePath,
    /// `decdn:<hex>` of the content at the path.
    pub uri: String,
}

/// What a run found and did.
#[derive(Debug, Default)]
pub(crate) struct IndexReport {
    /// Paths no header listed, now indexed, ordered by path.
    pub added: Vec<Indexed>,
    /// Paths whose fingerprint changed, indexed again, ordered by path.
    pub modified: Vec<Indexed>,
    /// Paths a header listed that are gone, ordered by path.
    pub removed: Vec<SourcePath>,
    /// Paths whose header lists the listed fingerprint.
    pub unchanged: usize,
    /// Things the operator should know about; none stops the run.
    pub warnings: Vec<String>,
    /// Paths that could not be hashed. Each one also has a warning.
    pub failed: usize,
}

/// Every parseable `.meta` header under a root, by hash.
#[derive(Debug, Default)]
pub(crate) struct IndexedHeaders(pub(crate) HashMap<[u8; 32], MetaHeader>);

impl IndexedHeaders {
    /// Each source path with the hash whose header lists it and its fingerprint.
    /// A path two headers list maps to the lower hash.
    pub(crate) fn paths(&self) -> HashMap<SourcePath, ([u8; 32], Fingerprint)> {
        let mut hashes: Vec<&[u8; 32]> = self.0.keys().collect();
        hashes.sort_unstable();
        let mut out = HashMap::new();
        for hash in hashes {
            let Some(header) = self.0.get(hash) else {
                continue;
            };
            for source in &header.sources {
                out.entry(source.path.clone())
                    .or_insert_with(|| (*hash, source.fingerprint.clone()));
            }
        }
        out
    }
}

/// The `.meta` objects under a root, as read.
#[derive(Debug, Default)]
struct Scan {
    headers: IndexedHeaders,
    /// Encoded header length of each parsed `.meta`: where its outboard starts.
    header_lens: HashMap<[u8; 32], usize>,
    /// `.meta` objects whose header does not parse.
    broken: Vec<[u8; 32]>,
    warnings: Vec<String>,
}

/// Every source path the `.meta` headers under `store` list, with its hash and
/// fingerprint. An unparseable header is skipped with a warning on stderr.
///
/// # Errors
///
/// The listing or a header read fails.
pub(crate) async fn scan_meta(
    store: &OriginStore,
) -> anyhow::Result<HashMap<SourcePath, ([u8; 32], Fingerprint)>> {
    let scan = read_headers(store, store.list_meta().await?).await?;
    for warning in &scan.warnings {
        eprintln!("warning: {warning}");
    }
    Ok(scan.headers.paths())
}

/// Reads the header of each `.meta` in `hashes`, [`HEADER_READS_IN_FLIGHT`] at a time.
async fn read_headers(store: &OriginStore, hashes: Vec<[u8; 32]>) -> anyhow::Result<Scan> {
    let max = u64::try_from(MAX_META_HEADER_BYTES).unwrap_or(u64::MAX);
    let mut reads = futures_util::stream::iter(hashes)
        .map(|hash| async move {
            let key = meta_key(&hex(&hash));
            let read = store.read_prefix(&key, max).await;
            (hash, key, read)
        })
        .buffer_unordered(HEADER_READS_IN_FLIGHT);
    let mut scan = Scan::default();
    while let Some((hash, key, read)) = reads.next().await {
        let Some(prefix) = read.with_context(|| format!("read {key}"))? else {
            continue;
        };
        match MetaHeader::parse(&prefix) {
            Ok((header, len)) => {
                scan.headers.0.insert(hash, header);
                scan.header_lens.insert(hash, len);
            }
            Err(e) => {
                scan.warnings.push(format!(
                    "{key} does not parse ({e}): the files it covered are indexed again"
                ));
                scan.broken.push(hash);
            }
        }
    }
    Ok(scan)
}

/// One hash's `.meta` as the run sees it.
#[derive(Debug)]
struct Entry {
    size: u64,
    size_proof: Bytes,
    /// The sources the `.meta` should list.
    sources: BTreeMap<SourcePath, Fingerprint>,
    /// The sources the stored `.meta` lists; `None` when there is no
    /// parseable `.meta`.
    stored: Option<BTreeMap<SourcePath, Fingerprint>>,
    /// Where the stored outboard starts.
    header_len: Option<usize>,
    /// The store holds a `.meta` for this hash, parseable or not.
    exists: bool,
    /// A hashed source settled this entry; the shrink step leaves it alone.
    hashed: bool,
}

impl Entry {
    fn from_header(header: MetaHeader, len: usize) -> Self {
        let sources: BTreeMap<SourcePath, Fingerprint> = header
            .sources
            .into_iter()
            .map(|s| (s.path, s.fingerprint))
            .collect();
        Self {
            size: header.size,
            size_proof: header.size_proof,
            stored: Some(sources.clone()),
            sources,
            header_len: Some(len),
            exists: true,
            hashed: false,
        }
    }

    const fn absent(exists: bool) -> Self {
        Self {
            size: 0,
            size_proof: Bytes::new(),
            sources: BTreeMap::new(),
            stored: None,
            header_len: None,
            exists,
            hashed: false,
        }
    }

    fn changed(&self) -> bool {
        self.stored.as_ref() != Some(&self.sources)
    }

    /// The `.meta` object bytes around `outboard`.
    fn encode(&self, outboard: &[u8]) -> anyhow::Result<(Vec<u8>, usize)> {
        let header = MetaHeader {
            size: self.size,
            size_proof: self.size_proof.clone(),
            sources: self
                .sources
                .iter()
                .map(|(path, fingerprint)| Source {
                    path: path.clone(),
                    fingerprint: fingerprint.clone(),
                })
                .collect(),
        };
        let len = header.encode()?.len();
        Ok((encode_meta(&header, outboard)?, len))
    }
}

/// `decdn origin index <root>`.
///
/// # Errors
///
/// The root cannot be opened, listed or written, or a source cannot be hashed.
pub(crate) async fn origin_index(args: &OriginIndexArgs) -> anyhow::Result<()> {
    let store = OriginStore::open(&args.root, &S3Opts::from_env(args.s3_path_style)?).await?;
    let report = run_index(&store, args.dry_run).await?;
    for warning in &report.warnings {
        eprintln!("warning: {warning}");
    }
    if args.json {
        println!("{}", render_json(&args.root, &report));
    } else {
        print!("{}", render_human(&report, args.dry_run));
    }
    if report.failed > 0 {
        anyhow::bail!(
            "{} file(s) could not be indexed; the warnings name them",
            report.failed
        );
    }
    Ok(())
}

/// Indexes `store`. A dry run hashes but writes and deletes nothing.
///
/// # Errors
///
/// The listing, a header read, a write or a delete fails. A source that cannot
/// be hashed is a warning and counts in [`IndexReport::failed`].
pub(crate) async fn run_index(store: &OriginStore, dry_run: bool) -> anyhow::Result<IndexReport> {
    let (listing, metas) = tokio::try_join!(store.list_objects(), store.list_meta())?;
    // Files under an unreadable place look removed, and their `.meta`s would be
    // deleted: nothing is written until the whole root lists.
    if let Some(unread) = listing.error_summary(None) {
        anyhow::bail!("cannot list the root completely; nothing was written: {unread}");
    }
    let scan = read_headers(store, metas).await?;
    let mut report = IndexReport::default();
    for (name, reason) in &listing.skipped {
        report.warnings.push(format!("skipped {name}: {reason}"));
    }
    report.warnings.extend(scan.warnings);

    let mut entries: HashMap<[u8; 32], Entry> = HashMap::new();
    for (hash, header) in scan.headers.0 {
        let len = scan.header_lens.get(&hash).copied().unwrap_or_default();
        entries.insert(hash, Entry::from_header(header, len));
    }
    for hash in scan.broken {
        entries.insert(hash, Entry::absent(true));
    }

    // Each indexed path belongs to one header: a path two headers list stays
    // with the lower hash and leaves the other.
    let mut hashes: Vec<[u8; 32]> = entries.keys().copied().collect();
    hashes.sort_unstable();
    let mut indexed: BTreeMap<SourcePath, [u8; 32]> = BTreeMap::new();
    for hash in &hashes {
        let Some(entry) = entries.get_mut(hash) else {
            continue;
        };
        entry.sources.retain(|path, _| {
            if indexed.contains_key(path) {
                return false;
            }
            indexed.insert(path.clone(), *hash);
            true
        });
    }

    let listed: BTreeMap<SourcePath, Fingerprint> = listing
        .objects
        .into_iter()
        .map(|o| (o.path, o.fingerprint))
        .collect();
    let mut to_hash: Vec<(SourcePath, Fingerprint, bool)> = Vec::new();
    let mut unchanged: BTreeSet<SourcePath> = BTreeSet::new();
    for (path, hash) in &indexed {
        let Some(entry) = entries.get_mut(hash) else {
            continue;
        };
        let stored = entry.sources.get(path);
        match listed.get(path) {
            Some(fp) if Some(fp) == stored => {
                unchanged.insert(path.clone());
            }
            Some(fp) => {
                entry.sources.remove(path);
                to_hash.push((path.clone(), fp.clone(), true));
            }
            None => {
                entry.sources.remove(path);
                report.removed.push(path.clone());
            }
        }
    }
    for (path, fp) in &listed {
        if !indexed.contains_key(path) {
            to_hash.push((path.clone(), fp.clone(), false));
        }
    }

    let left_out = hash_and_write(store, dry_run, to_hash, &mut entries, &mut report).await?;
    for (hash, paths) in &left_out {
        let names: Vec<&str> = paths.iter().map(SourcePath::as_str).collect();
        report.warnings.push(format!(
            "{} has more than {MAX_SOURCES} sources; left out: {}",
            uri(hash),
            names.join(", ")
        ));
    }
    let dropped: BTreeSet<&SourcePath> = left_out.values().flatten().collect();
    report.added.retain(|e| !dropped.contains(&e.path));
    report.modified.retain(|e| !dropped.contains(&e.path));
    // A left-out path that a stored header listed is no longer indexed.
    for path in dropped {
        unchanged.remove(path);
        if indexed.contains_key(path) {
            report.removed.push(path.clone());
        }
    }
    report.unchanged = unchanged.len();
    report.added.sort_by(|a, b| a.path.cmp(&b.path));
    report.modified.sort_by(|a, b| a.path.cmp(&b.path));
    report.removed.sort();

    if !dry_run {
        shrink(store, &entries).await?;
    }
    Ok(report)
}

/// Hashes each path, [`HASHES_IN_FLIGHT`] at a time, adds it as a source of its
/// hash's entry and writes that `.meta` when its sources changed. Returns the
/// paths left out of a `.meta` that would list more than [`MAX_SOURCES`].
async fn hash_and_write(
    store: &OriginStore,
    dry_run: bool,
    to_hash: Vec<(SourcePath, Fingerprint, bool)>,
    entries: &mut HashMap<[u8; 32], Entry>,
    report: &mut IndexReport,
) -> anyhow::Result<BTreeMap<[u8; 32], BTreeSet<SourcePath>>> {
    let mut left_out: BTreeMap<[u8; 32], BTreeSet<SourcePath>> = BTreeMap::new();
    // Results are applied one at a time, so a hash's entry has one writer.
    let mut results = futures_util::stream::iter(to_hash)
        .map(|(path, fp, modified)| async move {
            let encoded = hash_source(store, &path, fp.size).await;
            (path, fp, modified, encoded)
        })
        .buffer_unordered(HASHES_IN_FLIGHT);
    while let Some((path, fp, modified, encoded)) = results.next().await {
        let encoded = match encoded {
            Ok(e) => e,
            Err(e) => {
                report.warnings.push(format!("cannot hash {path}: {e:#}"));
                report.failed += 1;
                continue;
            }
        };
        let hash: [u8; 32] = blake3::Hash::from_hex(&encoded.hash_hex)
            .map_err(|e| anyhow!("encoder returned a bad hash: {e}"))?
            .into();
        let entry = entries.entry(hash).or_insert_with(|| Entry::absent(false));
        entry.size = encoded.size;
        entry.size_proof = encoded.size_proof.clone();
        entry.hashed = true;
        entry.sources.insert(path.clone(), fp);
        while entry.sources.len() > MAX_SOURCES {
            if let Some((last, _)) = entry.sources.pop_last() {
                left_out.entry(hash).or_default().insert(last);
            }
        }
        let indexed = Indexed {
            path,
            uri: uri(&hash),
        };
        if modified {
            report.modified.push(indexed);
        } else {
            report.added.push(indexed);
        }
        if !entry.changed() {
            continue;
        }
        let (bytes, len) = entry.encode(&encoded.outboard)?;
        if !dry_run {
            store.put(&meta_key(&encoded.hash_hex), bytes).await?;
        }
        entry.stored = Some(entry.sources.clone());
        entry.header_len = Some(len);
        entry.exists = true;
    }
    Ok(left_out)
}

/// The encoded outboard of the source at `path`, read once.
async fn hash_source(
    store: &OriginStore,
    path: &SourcePath,
    size: u64,
) -> anyhow::Result<EncodedOutboard> {
    let reader = store.reader(path).await?;
    tokio::task::spawn_blocking(move || encode_outboard(reader, size))
        .await
        .context("hashing panicked")?
        .context("read the source")
}

/// Rewrites each `.meta` that only lost sources around its stored outboard,
/// and deletes each one with no source left.
async fn shrink(store: &OriginStore, entries: &HashMap<[u8; 32], Entry>) -> anyhow::Result<()> {
    futures_util::stream::iter(entries.iter().filter(|(_, e)| !e.hashed && e.changed()))
        .map(Ok)
        .try_for_each_concurrent(SHRINK_WRITES_IN_FLIGHT, |(hash, entry)| async move {
            let key = meta_key(&hex(hash));
            if entry.sources.is_empty() {
                if entry.exists {
                    store.delete(&key).await?;
                }
                return Ok(());
            }
            let start = entry
                .header_len
                .ok_or_else(|| anyhow!("{key} has sources but no stored header"))?;
            let outboard = store
                .read_from(&key, u64::try_from(start).unwrap_or(u64::MAX))
                .await?;
            let (bytes, _) = entry.encode(&outboard)?;
            store.put(&key, bytes).await
        })
        .await
}

fn hex(hash: &[u8; 32]) -> String {
    blake3::Hash::from_bytes(*hash).to_hex().to_string()
}

pub(super) fn uri(hash: &[u8; 32]) -> String {
    DecdnUri::new(*hash, UriTarget::Blob, None).to_string()
}

/// The human report: one `decdn:<hex>  <path>` line per hashed path, then the counts.
pub(crate) fn render_human(report: &IndexReport, dry_run: bool) -> String {
    use std::fmt::Write as _;
    let mut out = String::new();
    // Writing to a `String` cannot fail.
    for entry in report.added.iter().chain(&report.modified) {
        let _ = writeln!(out, "{}  {}", entry.uri, entry.path);
    }
    let _ = writeln!(
        out,
        "added {}, modified {}, removed {}, unchanged {}",
        report.added.len(),
        report.modified.len(),
        report.removed.len(),
        report.unchanged
    );
    if dry_run {
        out.push_str("dry run: nothing written\n");
    }
    out
}

/// The `--json` report.
pub(crate) fn render_json(root: &str, report: &IndexReport) -> serde_json::Value {
    let list = |entries: &[Indexed]| -> Vec<serde_json::Value> {
        entries
            .iter()
            .map(|e| serde_json::json!({ "path": e.path.as_str(), "uri": e.uri }))
            .collect()
    };
    serde_json::json!({
        "root": root,
        "added": list(&report.added),
        "modified": list(&report.modified),
        "removed": report.removed.iter().map(SourcePath::as_str).collect::<Vec<_>>(),
        "unchanged": report.unchanged,
    })
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic
)]
mod tests;
