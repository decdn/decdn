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
//! - **removed**: a header lists a path the listing does not hold, outside
//!   every place the listing could not read. A path under such a place
//!   counts as unchanged.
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
//!
//! `decdn origin index <root> <path>...` is a scoped run (#3067). It lists only
//! the given files and folders, hashes every file there, and reads and writes
//! only the `.meta` of each hash it finds, so its cost does not grow with the
//! root. A path new to its hash's `.meta` is added; a path the `.meta` already
//! lists with another fingerprint is modified; a path it lists with the same
//! fingerprint is unchanged. A scoped run cannot find the `.meta` of a file's
//! previous content, so a modified file's old hash keeps the path as a stale
//! source, and a deleted file keeps its source, until a run over the whole
//! root drops them. A node never serves a wrong byte from a stale source:
//! bao verification against the hash rejects it.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use anyhow::{Context as _, anyhow};
use bytes::Bytes;
use decdn_bao_range::{
    EncodedOutboard, Fingerprint, MAX_META_HEADER_BYTES, MAX_SOURCES, MetaHeader, Source,
    SourcePath, encode_meta, encode_outboard, expected_outboard_len, meta_key, verify_size_proof,
};
use decdn_client::uri::{DecdnUri, UriTarget};
use decdn_common::cli::OriginIndexArgs;
use futures_util::{StreamExt as _, TryStreamExt as _};

use super::store::{MetaInfo, ObjectListing, OriginStore, S3Opts, is_at_or_under};

/// `.meta` header reads in flight while scanning.
const HEADER_READS_IN_FLIGHT: usize = 32;
/// Sources hashed at once.
const HASHES_IN_FLIGHT: usize = 4;
/// Rewrites of shrunk headers in flight. Each one holds a whole stored
/// outboard in memory.
const SHRINK_REWRITES_IN_FLIGHT: usize = 4;
/// Deletions of emptied headers in flight.
const SHRINK_DELETES_IN_FLIGHT: usize = 32;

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
    /// Paths that could not be hashed, with the error. Each one also has a
    /// warning.
    pub failed: Vec<(SourcePath, String)>,
}

/// Every parseable `.meta` header under a root, by hash.
#[derive(Debug, Default)]
pub(crate) struct IndexedHeaders(pub(crate) HashMap<[u8; 32], MetaHeader>);

impl IndexedHeaders {
    /// Each source path with the hash whose header lists it and its fingerprint.
    /// A path two headers list maps to the lower hash.
    pub(crate) fn paths(&self) -> HashMap<SourcePath, ([u8; 32], Fingerprint)> {
        self.sources()
            .into_iter()
            .filter_map(|(path, listed)| listed.into_iter().next().map(|first| (path, first)))
            .collect()
    }

    /// Each source path with every hash whose header lists it, and the
    /// fingerprint each lists, lowest hash first.
    pub(crate) fn sources(&self) -> HashMap<SourcePath, Vec<([u8; 32], Fingerprint)>> {
        let mut hashes: Vec<&[u8; 32]> = self.0.keys().collect();
        hashes.sort_unstable();
        let mut out: HashMap<SourcePath, Vec<([u8; 32], Fingerprint)>> = HashMap::new();
        for hash in hashes {
            let Some(header) = self.0.get(hash) else {
                continue;
            };
            for source in &header.sources {
                out.entry(source.path.clone())
                    .or_default()
                    .push((*hash, source.fingerprint.clone()));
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
    /// `.meta` objects a node cannot serve from ([`check_header`]).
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
    Ok(scan_headers(store).await?.paths())
}

/// Every `.meta` header under `store`, by hash. An unparseable header is
/// skipped with a warning on stderr.
///
/// # Errors
///
/// The listing or a header read fails.
pub(crate) async fn scan_headers(store: &OriginStore) -> anyhow::Result<IndexedHeaders> {
    let scan = read_headers(store, store.list_meta().await?).await?;
    for warning in &scan.warnings {
        eprintln!("warning: {warning}");
    }
    Ok(scan.headers)
}

/// Reads the header of each `.meta` in `metas`, [`HEADER_READS_IN_FLIGHT`] at a
/// time. A `.meta` whose header does not parse, whose size proof does not
/// verify, or whose length is not its header plus the outboard of the size it
/// states is broken: a node cannot serve from it.
async fn read_headers(store: &OriginStore, metas: Vec<MetaInfo>) -> anyhow::Result<Scan> {
    let max = u64::try_from(MAX_META_HEADER_BYTES).unwrap_or(u64::MAX);
    let mut reads = futures_util::stream::iter(metas)
        .map(|meta| async move {
            let key = meta_key(&hex(&meta.hash));
            let read = store.read_prefix(&key, max).await;
            (meta, key, read)
        })
        .buffer_unordered(HEADER_READS_IN_FLIGHT);
    let mut scan = Scan::default();
    while let Some((meta, key, read)) = reads.next().await {
        let Some(prefix) = read.with_context(|| format!("read {key}"))? else {
            continue;
        };
        match check_header(&meta, &prefix) {
            Ok((header, len)) => {
                scan.headers.0.insert(meta.hash, header);
                scan.header_lens.insert(meta.hash, len);
            }
            Err(why) => {
                scan.warnings.push(format!(
                    "{key} {why}: the files it covered are indexed again"
                ));
                scan.broken.push(meta.hash);
            }
        }
    }
    Ok(scan)
}

/// The header at the front of `prefix` and its encoded length, when it parses,
/// its size proof verifies against the hash, and the object `meta` lists is
/// exactly the header plus the outboard of the stated size. `Err` says what is
/// wrong.
fn check_header(meta: &MetaInfo, prefix: &[u8]) -> Result<(MetaHeader, usize), String> {
    let (header, len) = MetaHeader::parse(prefix).map_err(|e| format!("does not parse ({e})"))?;
    if !verify_size_proof(meta.hash, header.size, &header.size_proof) {
        return Err(format!(
            "has a size proof that does not verify for {} bytes",
            header.size
        ));
    }
    let want = u64::try_from(len)
        .unwrap_or(u64::MAX)
        .saturating_add(expected_outboard_len(header.size));
    match meta.len {
        Some(got) if got != want => Err(format!(
            "is {got} bytes long, not the {want} its header and outboard take"
        )),
        _ => Ok((header, len)),
    }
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
    let scopes = parse_scopes(&args.paths)?;
    let store = OriginStore::open(&args.root, &S3Opts::from_env(args.s3_path_style)?).await?;
    let report = if scopes.is_empty() {
        run_index(&store, args.dry_run).await?
    } else {
        run_scoped(&store, &scopes, args.dry_run).await?
    };
    for warning in &report.warnings {
        eprintln!("warning: {warning}");
    }
    if args.json {
        println!("{}", render_json(&args.root, &report));
    } else {
        print!("{}", render_human(&report, args.dry_run));
    }
    if !report.failed.is_empty() {
        anyhow::bail!(
            "{} file(s) could not be indexed; the warnings name them",
            report.failed.len()
        );
    }
    Ok(())
}

/// Indexes `store`. A dry run hashes but writes and deletes nothing.
///
/// A place under the root that cannot be listed is a warning: the stored
/// sources under it count as unchanged and keep their `.meta`s, and every
/// other path is indexed as usual.
///
/// # Errors
///
/// The root itself cannot be listed, or the listing, a header read, a write
/// or a delete fails. A source that cannot be hashed is a warning and is
/// listed in [`IndexReport::failed`].
pub(crate) async fn run_index(store: &OriginStore, dry_run: bool) -> anyhow::Result<IndexReport> {
    let (listing, metas) = tokio::try_join!(store.list_objects(), store.list_meta())?;
    let mut report = IndexReport::default();
    let unreadable = unreadable_places(&listing, &mut report.warnings)?;
    let scan = read_headers(store, metas).await?;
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
            None if under_any(&unreadable, path) => {
                unchanged.insert(path.clone());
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

/// The scope paths of a scoped run, each relative to the root, with one
/// trailing `/` allowed. A path inside another one is dropped.
///
/// # Errors
///
/// A path is not a valid relative path under the root.
pub(crate) fn parse_scopes(raw: &[String]) -> anyhow::Result<Vec<SourcePath>> {
    let mut scopes: Vec<SourcePath> = raw
        .iter()
        .map(|p| {
            let trimmed = p.strip_suffix('/').unwrap_or(p);
            SourcePath::new(trimmed).with_context(|| format!("{p} is not a path under the root"))
        })
        .collect::<anyhow::Result<_>>()?;
    scopes.sort();
    let mut out: Vec<SourcePath> = Vec::with_capacity(scopes.len());
    for scope in scopes {
        if !out
            .iter()
            .any(|kept| is_at_or_under(scope.as_str(), kept.as_str()))
        {
            out.push(scope);
        }
    }
    Ok(out)
}

/// Indexes only the files at or below `scopes`. Each file is hashed, and the
/// `.meta` of each hash found is read once and written back with the file as a
/// source. No other `.meta` is read or written. A dry run writes nothing.
///
/// A `.meta` already holding [`MAX_SOURCES`] other sources is left as it is,
/// with a warning: any of its sources serves the hash.
///
/// # Errors
///
/// A scope cannot be listed, or a header read or a write fails. A file that
/// cannot be hashed is a warning and is listed in [`IndexReport::failed`].
pub(crate) async fn run_scoped(
    store: &OriginStore,
    scopes: &[SourcePath],
    dry_run: bool,
) -> anyhow::Result<IndexReport> {
    let mut report = IndexReport::default();
    let mut listed: BTreeMap<SourcePath, Fingerprint> = BTreeMap::new();
    for scope in scopes {
        let listing = store.list_objects_under(scope).await?;
        if let Some((place, reason)) = listing.errors.first() {
            anyhow::bail!("cannot list {place} ({reason}); nothing was written");
        }
        for (name, reason) in &listing.skipped {
            report.warnings.push(format!("skipped {name}: {reason}"));
        }
        if listing.objects.is_empty() {
            report.warnings.push(format!("{scope} holds no file"));
        }
        listed.extend(listing.objects.into_iter().map(|o| (o.path, o.fingerprint)));
    }

    let max = u64::try_from(MAX_META_HEADER_BYTES).unwrap_or(u64::MAX);
    let mut results = futures_util::stream::iter(listed)
        .map(|(path, fp)| async move {
            let encoded = hash_source(store, &path, fp.size).await;
            (path, fp, encoded)
        })
        .buffer_unordered(HASHES_IN_FLIGHT);
    // Results are applied one at a time, so a hash's entry has one writer.
    let mut entries: HashMap<[u8; 32], Entry> = HashMap::new();
    while let Some((path, fp, encoded)) = results.next().await {
        let encoded = match encoded {
            Ok(e) => e,
            Err(e) => {
                let error = format!("{e:#}");
                report.warnings.push(format!("cannot hash {path}: {error}"));
                report.failed.push((path, error));
                continue;
            }
        };
        let hash: [u8; 32] = blake3::Hash::from_hex(&encoded.hash_hex)
            .map_err(|e| anyhow!("encoder returned a bad hash: {e}"))?
            .into();
        // The first file of a hash reads its stored header, once; a later one
        // finds the entry this run already holds.
        let entry = match entries.entry(hash) {
            std::collections::hash_map::Entry::Occupied(held) => held.into_mut(),
            std::collections::hash_map::Entry::Vacant(slot) => {
                let key = meta_key(&encoded.hash_hex);
                let stored = store
                    .read_prefix(&key, max)
                    .await
                    .with_context(|| format!("read {key}"))?;
                slot.insert(scoped_entry(hash, stored, &mut report.warnings))
            }
        };
        entry.size = encoded.size;
        entry.size_proof = encoded.size_proof.clone();
        let indexed = Indexed {
            path: path.clone(),
            uri: uri(&hash),
        };
        match entry.sources.get(&path) {
            Some(stored_fp) if *stored_fp == fp => {
                report.unchanged = report.unchanged.saturating_add(1);
                continue;
            }
            Some(_) => report.modified.push(indexed),
            None if entry.sources.len() >= MAX_SOURCES => {
                report.warnings.push(format!(
                    "{} already has {MAX_SOURCES} sources; left out: {path}",
                    uri(&hash)
                ));
                continue;
            }
            None => report.added.push(indexed),
        }
        entry.sources.insert(path, fp);
        let (bytes, len) = entry.encode(&encoded.outboard)?;
        if !dry_run {
            store.put(&meta_key(&encoded.hash_hex), bytes).await?;
        }
        entry.stored = Some(entry.sources.clone());
        entry.header_len = Some(len);
        entry.exists = true;
    }
    report.added.sort_by(|a, b| a.path.cmp(&b.path));
    report.modified.sort_by(|a, b| a.path.cmp(&b.path));
    Ok(report)
}

/// The entry of `hash` as its stored `.meta` holds it: the parsed header, or an
/// empty entry when there is none. A `.meta` a node cannot serve from is
/// rewritten with this run's sources only, with a warning.
fn scoped_entry(hash: [u8; 32], stored: Option<Bytes>, warnings: &mut Vec<String>) -> Entry {
    let Some(prefix) = stored else {
        return Entry::absent(false);
    };
    match check_header(&MetaInfo { hash, len: None }, &prefix) {
        Ok((header, len)) => Entry::from_header(header, len),
        Err(why) => {
            warnings.push(format!(
                "{} {why}: rewritten with the sources this run finds",
                meta_key(&hex(&hash))
            ));
            Entry::absent(true)
        }
    }
}

/// The places under the root that `listing` could not read, with one warning
/// each in `warnings`. Files under such a place are unknown, not gone, so the
/// run keeps their stored sources as they are.
///
/// # Errors
///
/// The root itself cannot be listed: every path would look removed.
fn unreadable_places(
    listing: &ObjectListing,
    warnings: &mut Vec<String>,
) -> anyhow::Result<Vec<String>> {
    if let Some((_, reason)) = listing.errors.iter().find(|(place, _)| place == ".") {
        anyhow::bail!("cannot list the origin root ({reason}); nothing was written");
    }
    for (place, reason) in &listing.errors {
        warnings.push(format!(
            "cannot list {place} ({reason}): the indexed files under it are kept as they are"
        ));
    }
    Ok(listing
        .errors
        .iter()
        .map(|(place, _)| place.clone())
        .collect())
}

/// Whether `path` is one of `places` or lies below one.
fn under_any(places: &[String], path: &SourcePath) -> bool {
    places
        .iter()
        .any(|place| is_at_or_under(path.as_str(), place))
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
                let error = format!("{e:#}");
                report.warnings.push(format!("cannot hash {path}: {error}"));
                report.failed.push((path, error));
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
    let (emptied, shrunk): (Vec<_>, Vec<_>) = entries
        .iter()
        .filter(|(_, e)| !e.hashed && e.changed())
        .partition(|(_, e)| e.sources.is_empty());
    let deletes = futures_util::stream::iter(emptied.into_iter().filter(|(_, e)| e.exists))
        .map(Ok)
        .try_for_each_concurrent(SHRINK_DELETES_IN_FLIGHT, |(hash, _)| async move {
            store.delete(&meta_key(&hex(hash))).await
        });
    let rewrites = futures_util::stream::iter(shrunk)
        .map(Ok)
        .try_for_each_concurrent(SHRINK_REWRITES_IN_FLIGHT, |(hash, entry)| async move {
            let key = meta_key(&hex(hash));
            let start = entry
                .header_len
                .ok_or_else(|| anyhow!("{key} has sources but no stored header"))?;
            let outboard = store
                .read_from(&key, u64::try_from(start).unwrap_or(u64::MAX))
                .await?;
            let (bytes, _) = entry.encode(&outboard)?;
            store.put(&key, bytes).await
        });
    tokio::try_join!(deletes, rewrites)?;
    Ok(())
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
        "warnings": report.warnings,
        "failed": report
            .failed
            .iter()
            .map(|(path, error)| serde_json::json!({ "path": path.as_str(), "error": error }))
            .collect::<Vec<_>>(),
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
