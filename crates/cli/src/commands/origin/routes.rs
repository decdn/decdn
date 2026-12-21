//! `decdn origin routes <routes root>`: write a custom host's routes.
//!
//! A routes root is a directory or S3 bucket apart from the origin root. It
//! holds one object per URL path of the host, at the path itself, whose body
//! is the 32-byte BLAKE3 hash of the file at that path. A public `decdn
//! gateway` reads `<routes URL>/<path>` to answer a request for the path
//! (`adr/appendix-gateway.md` § Routes).
//!
//! With `--from <origin root>`, the command reads the origin's listing and
//! its `.meta` index, and only reads them: whoever holds write access to the
//! routes root keeps it in step without write access to the origin. A path
//! gets the hash the index names for the file's current version. A route
//! whose path the origin no longer holds is deleted. A file changed since the
//! index ran keeps its route, with a warning, until the index catches up.
//! Each existing route is read once to tell an unchanged route from a stale
//! one, so a rerun writes only what changed.
//!
//! With `PATH=HASH` pairs, the command writes those routes and reads nothing,
//! so an upload can add its routes at a cost that does not grow with the
//! host.

use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Context as _, bail};
use decdn_bao_range::SourcePath;
use decdn_common::cli::OriginRoutesArgs;
use futures_util::StreamExt as _;

use super::index::{scan_headers, uri};
use super::store::{OriginStore, S3Opts};

/// The length of a route object: one BLAKE3 hash.
const ROUTE_BYTES: u64 = 32;

/// Route objects read or written at once.
const IN_FLIGHT: usize = 16;

/// What a run changed in the routes root.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct RoutesReport {
    /// Routes written, by path, with their hash.
    pub written: Vec<(SourcePath, [u8; 32])>,
    /// Routes deleted, by path.
    pub deleted: Vec<SourcePath>,
    /// Routes left as they were.
    pub unchanged: usize,
    /// Problems that change nothing by themselves.
    pub warnings: Vec<String>,
}

/// `decdn origin routes`.
///
/// # Errors
///
/// A root cannot be opened or listed, a pair does not parse, or a route
/// cannot be read, written or deleted.
pub(crate) async fn origin_routes(args: &OriginRoutesArgs) -> anyhow::Result<()> {
    let opts = S3Opts::from_env(args.s3_path_style)?;
    let routes = OriginStore::open(&args.routes, &opts).await?;
    let report = if let Some(from) = &args.from {
        if from.trim_end_matches('/') == args.routes.trim_end_matches('/') {
            bail!("the routes root must be apart from the origin root {from}");
        }
        let origin = OriginStore::open(from, &opts).await?;
        run_sync(&origin, &routes, args.dry_run).await?
    } else {
        let pairs = args
            .pairs
            .iter()
            .map(|pair| parse_pair(pair))
            .collect::<anyhow::Result<Vec<_>>>()?;
        run_pairs(&routes, pairs, args.dry_run).await?
    };
    if args.json {
        println!("{}", render_json(&args.routes, &report));
    } else {
        for warning in &report.warnings {
            eprintln!("warning: {warning}");
        }
        print!("{}", render_human(&report, args.dry_run));
    }
    Ok(())
}

/// `PATH=HASH` as a route: the path under the [`SourcePath`] rules, and the
/// hash as 64 hex digits or `decdn:<hex>`.
///
/// # Errors
///
/// No `=`, a path that breaks a rule, or a hash that does not parse.
pub(crate) fn parse_pair(pair: &str) -> anyhow::Result<(SourcePath, [u8; 32])> {
    let (path, hash) = pair
        .rsplit_once('=')
        .with_context(|| format!("expected PATH=HASH, not {pair:?}"))?;
    let path = SourcePath::new(path).with_context(|| format!("route path {path:?}"))?;
    let hex = hash.strip_prefix("decdn:").unwrap_or(hash);
    let hash = blake3::Hash::from_hex(hex)
        .with_context(|| format!("route hash {hash:?}: expected 64 hex digits or decdn:<hex>"))?;
    Ok((path, *hash.as_bytes()))
}

/// Write each of `pairs` to `routes`, reading nothing.
///
/// # Errors
///
/// A write fails.
pub(crate) async fn run_pairs(
    routes: &OriginStore,
    pairs: Vec<(SourcePath, [u8; 32])>,
    dry_run: bool,
) -> anyhow::Result<RoutesReport> {
    let written: BTreeMap<SourcePath, [u8; 32]> = pairs.into_iter().collect();
    if !dry_run {
        write_all(routes, &written).await?;
    }
    Ok(RoutesReport {
        written: written.into_iter().collect(),
        ..RoutesReport::default()
    })
}

/// Bring `routes` in step with the index of `origin`, which it only reads.
///
/// # Errors
///
/// Either root cannot be listed whole, the index cannot be read, or a route
/// cannot be read, written or deleted.
pub(crate) async fn run_sync(
    origin: &OriginStore,
    routes: &OriginStore,
    dry_run: bool,
) -> anyhow::Result<RoutesReport> {
    let (listing, indexed, held) = tokio::try_join!(
        origin.list_objects(),
        scan_headers(origin),
        routes.list_objects()
    )?;
    // A scoped index leaves a changed file listed under its old hash too, so
    // the hash whose fingerprint matches the file is the current one.
    let indexed = indexed.sources();
    if let Some(places) = listing.error_summary(None) {
        bail!("the origin root has places it cannot read, so no route is deleted: {places}");
    }
    if let Some(places) = held.error_summary(None) {
        bail!("the routes root has places it cannot read: {places}");
    }
    let mut report = RoutesReport::default();
    for (name, reason) in listing.skipped.iter().chain(&held.skipped) {
        report.warnings.push(format!("skipped {name}: {reason}"));
    }
    // The hash of each file at its current version, and the paths whose file
    // changed since the index ran: their routes stay as they are.
    let mut wanted: BTreeMap<SourcePath, [u8; 32]> = BTreeMap::new();
    let mut kept: BTreeSet<SourcePath> = BTreeSet::new();
    for object in listing.objects {
        let current = indexed.get(&object.path).and_then(|listed| {
            listed
                .iter()
                .find(|(_, fingerprint)| *fingerprint == object.fingerprint)
        });
        if let Some((hash, _)) = current {
            wanted.insert(object.path, *hash);
        } else {
            report.warnings.push(format!(
                "{} is not indexed at its current version: run `decdn origin index` \
                 on the origin root, then this again",
                object.path.as_str()
            ));
            kept.insert(object.path);
        }
    }
    let mut deleted = Vec::new();
    let mut to_read = Vec::new();
    for route in held.objects {
        if wanted.contains_key(&route.path) {
            to_read.push(route);
        } else if kept.contains(&route.path) {
            report.unchanged += 1;
        } else {
            deleted.push(route.path);
        }
    }
    let mut reads = futures_util::stream::iter(to_read)
        .map(|route| async move {
            let body = if route.fingerprint.size == ROUTE_BYTES {
                routes
                    .read_prefix(route.path.as_str(), ROUTE_BYTES + 1)
                    .await
                    .with_context(|| format!("read the route of {}", route.path.as_str()))?
            } else {
                None
            };
            anyhow::Ok((route.path, body))
        })
        .buffer_unordered(IN_FLIGHT);
    while let Some(read) = reads.next().await {
        let (path, body) = read?;
        let same = body
            .as_deref()
            .zip(wanted.get(&path))
            .is_some_and(|(body, hash)| body == hash.as_slice());
        if same {
            wanted.remove(&path);
            report.unchanged += 1;
        }
    }
    if !dry_run {
        write_all(routes, &wanted).await?;
        let mut removals = futures_util::stream::iter(&deleted)
            .map(|path| async move {
                routes
                    .delete(path.as_str())
                    .await
                    .with_context(|| format!("delete the route of {}", path.as_str()))
            })
            .buffer_unordered(IN_FLIGHT);
        while let Some(done) = removals.next().await {
            done?;
        }
    }
    report.written = wanted.into_iter().collect();
    deleted.sort();
    report.deleted = deleted;
    Ok(report)
}

/// Write the route of each path in `routes_to_write`.
async fn write_all(
    routes: &OriginStore,
    routes_to_write: &BTreeMap<SourcePath, [u8; 32]>,
) -> anyhow::Result<()> {
    let mut writes = futures_util::stream::iter(routes_to_write)
        .map(|(path, hash)| async move {
            routes
                .put(path.as_str(), hash.to_vec())
                .await
                .with_context(|| format!("write the route of {}", path.as_str()))
        })
        .buffer_unordered(IN_FLIGHT);
    while let Some(done) = writes.next().await {
        done?;
    }
    Ok(())
}

/// The `--json` report.
pub(crate) fn render_json(root: &str, report: &RoutesReport) -> serde_json::Value {
    serde_json::json!({
        "routes": root,
        "written": report
            .written
            .iter()
            .map(|(path, hash)| serde_json::json!({ "path": path.as_str(), "uri": uri(hash) }))
            .collect::<Vec<_>>(),
        "deleted": report.deleted.iter().map(SourcePath::as_str).collect::<Vec<_>>(),
        "unchanged": report.unchanged,
        "warnings": report.warnings,
    })
}

/// The human report: one `decdn:<hex>  <path>` line per written route, one
/// `deleted  <path>` line per deleted route, then the counts.
pub(crate) fn render_human(report: &RoutesReport, dry_run: bool) -> String {
    use std::fmt::Write as _;
    let mut out = String::new();
    // Writing to a `String` cannot fail.
    for (path, hash) in &report.written {
        let _ = writeln!(out, "{}  {}", uri(hash), path.as_str());
    }
    for path in &report.deleted {
        let _ = writeln!(out, "deleted  {}", path.as_str());
    }
    let (write, delete) = if dry_run {
        ("would write", "would delete")
    } else {
        ("wrote", "deleted")
    };
    let _ = writeln!(
        out,
        "{write} {} routes, {delete} {}, {} unchanged",
        report.written.len(),
        report.deleted.len(),
        report.unchanged
    );
    out
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests;
