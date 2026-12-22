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
//!
//! A route object in a bucket can carry a `Cache-Control`, which gateways
//! return with the file ([`CacheControl`] says where a sync takes it from).
//! An object's `ETag` does not cover its headers, so only a read of the
//! object shows the one it has. The read that compares the hash returns the
//! header too, so comparing both costs no further read.

use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Context as _, bail};
use decdn_bao_range::SourcePath;
use decdn_common::cli::OriginRoutesArgs;
use futures_util::StreamExt as _;
use reqwest::header::HeaderValue;

use super::index::{scan_headers, uri};
use super::store::{OriginStore, S3Opts};
use crate::commands::cache_control;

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

/// Where a sync takes the `Cache-Control` of the routes it writes from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CacheControl {
    /// Each route keeps the header it has, and a new route gets none.
    Keep,
    /// Every route gets this header, or none.
    Set(Option<HeaderValue>),
    /// Each route gets the header of its file in the origin root, read with
    /// one `HEAD` per file.
    Copy,
}

impl CacheControl {
    /// What the flags of `args` ask for.
    ///
    /// # Errors
    ///
    /// The value of `--cache-control` is one no gateway holds.
    fn from_args(args: &OriginRoutesArgs) -> anyhow::Result<Self> {
        if args.copy_cache_control {
            return Ok(Self::Copy);
        }
        let Some(raw) = &args.cache_control else {
            return Ok(Self::Keep);
        };
        let value = cache_control::accept(raw.as_bytes());
        if value.is_none() && !raw.trim().is_empty() {
            bail!(
                "--cache-control takes at most {} bytes of visible ASCII",
                cache_control::MAX_BYTES
            );
        }
        Ok(Self::Set(value))
    }
}

/// One route to write.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Route {
    hash: [u8; 32],
    cache_control: Option<HeaderValue>,
}

/// `decdn origin routes`.
///
/// # Errors
///
/// A root cannot be opened or listed, a pair or the `Cache-Control` does not
/// parse, a directory root would have to hold a header, or a route cannot be
/// read, written or deleted.
pub(crate) async fn origin_routes(args: &OriginRoutesArgs) -> anyhow::Result<()> {
    let opts = S3Opts::from_env(args.s3_path_style)?;
    let cache_control = CacheControl::from_args(args)?;
    let holds_headers = |store: &OriginStore, root: &str| {
        if cache_control != CacheControl::Keep && matches!(store, OriginStore::Fs(_)) {
            bail!("{root} is a directory, whose files hold no Cache-Control: use an S3 bucket");
        }
        Ok(())
    };
    let routes = OriginStore::open(&args.routes, &opts).await?;
    holds_headers(&routes, &args.routes)?;
    let report = if let Some(from) = &args.from {
        if from.trim_end_matches('/') == args.routes.trim_end_matches('/') {
            bail!("the routes root must be apart from the origin root {from}");
        }
        let origin = OriginStore::open(from, &opts).await?;
        if cache_control == CacheControl::Copy {
            holds_headers(&origin, from)?;
        }
        run_sync(&origin, &routes, &cache_control, args.dry_run).await?
    } else {
        let pairs = args
            .pairs
            .iter()
            .map(|pair| parse_pair(pair))
            .collect::<anyhow::Result<Vec<_>>>()?;
        let header = match &cache_control {
            CacheControl::Set(value) => value.as_ref(),
            CacheControl::Keep | CacheControl::Copy => None,
        };
        run_pairs(&routes, pairs, header, args.dry_run).await?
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

/// Write each of `pairs` to `routes` with `cache_control`, reading nothing.
///
/// # Errors
///
/// A write fails.
pub(crate) async fn run_pairs(
    routes: &OriginStore,
    pairs: Vec<(SourcePath, [u8; 32])>,
    cache_control: Option<&HeaderValue>,
    dry_run: bool,
) -> anyhow::Result<RoutesReport> {
    let written: BTreeMap<SourcePath, Route> = pairs
        .into_iter()
        .map(|(path, hash)| {
            let cache_control = cache_control.cloned();
            (
                path,
                Route {
                    hash,
                    cache_control,
                },
            )
        })
        .collect();
    if !dry_run {
        write_all(routes, &written).await?;
    }
    Ok(RoutesReport {
        written: hashes(written),
        ..RoutesReport::default()
    })
}

/// The path and hash of each of `routes`, for the report.
fn hashes(routes: BTreeMap<SourcePath, Route>) -> Vec<(SourcePath, [u8; 32])> {
    routes
        .into_iter()
        .map(|(path, route)| (path, route.hash))
        .collect()
}

/// Bring `routes` in step with the index of `origin`, which it only reads. A
/// route is written when it is missing, names another hash, or has another
/// `Cache-Control` than `cache_control` gives it.
///
/// # Errors
///
/// Either root cannot be listed whole, the index cannot be read, or a route
/// cannot be read, written or deleted.
pub(crate) async fn run_sync(
    origin: &OriginStore,
    routes: &OriginStore,
    cache_control: &CacheControl,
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
    let set = match cache_control {
        CacheControl::Set(value) => value.clone(),
        CacheControl::Keep | CacheControl::Copy => None,
    };
    // The route of each file at its current version, and the paths whose file
    // changed since the index ran: their routes stay as they are.
    let mut wanted: BTreeMap<SourcePath, Route> = BTreeMap::new();
    let mut kept: BTreeSet<SourcePath> = BTreeSet::new();
    for object in listing.objects {
        let current = indexed.get(&object.path).and_then(|listed| {
            listed
                .iter()
                .find(|(_, fingerprint)| *fingerprint == object.fingerprint)
        });
        if let Some((hash, _)) = current {
            let route = Route {
                hash: *hash,
                cache_control: set.clone(),
            };
            wanted.insert(object.path, route);
        } else {
            report.warnings.push(format!(
                "{} is not indexed at its current version: run `decdn origin index` \
                 on the origin root, then this again",
                object.path.as_str()
            ));
            kept.insert(object.path);
        }
    }
    if *cache_control == CacheControl::Copy {
        copy_headers(origin, &mut wanted, &mut report.warnings).await?;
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
            let read = routes
                .read_prefix_with_cache_control(route.path.as_str(), ROUTE_BYTES + 1)
                .await
                .with_context(|| format!("read the route of {}", route.path.as_str()))?;
            anyhow::Ok((route.path, read))
        })
        .buffer_unordered(IN_FLIGHT);
    while let Some(read) = reads.next().await {
        let (path, read) = read?;
        let (Some((body, header)), Some(route)) = (read, wanted.get_mut(&path)) else {
            continue;
        };
        let same_header = if *cache_control == CacheControl::Keep {
            route.cache_control = header.and_then(|raw| cache_control::accept(raw.as_bytes()));
            true
        } else {
            header == route.cache_control
        };
        if body == route.hash.as_slice() && same_header {
            wanted.remove(&path);
            report.unchanged += 1;
        }
    }
    if !dry_run {
        write_all(routes, &wanted).await?;
        delete_all(routes, &deleted).await?;
    }
    report.written = hashes(wanted);
    deleted.sort();
    report.deleted = deleted;
    Ok(report)
}

/// Give each of `wanted` the `Cache-Control` of its file in `origin`, with
/// one `HEAD` per file. A header that no gateway holds
/// ([`cache_control::accept`]) is left out, with a warning.
async fn copy_headers(
    origin: &OriginStore,
    wanted: &mut BTreeMap<SourcePath, Route>,
    warnings: &mut Vec<String>,
) -> anyhow::Result<()> {
    // `buffered` keeps the order of the map, and so of the warnings.
    let mut reads = futures_util::stream::iter(wanted)
        .map(|(path, route)| async move {
            let raw = origin
                .cache_control(path.as_str())
                .await
                .with_context(|| format!("read the headers of {}", path.as_str()))?;
            anyhow::Ok((path, route, raw))
        })
        .buffered(IN_FLIGHT);
    while let Some(read) = reads.next().await {
        let (path, route, raw) = read?;
        let Some(raw) = raw.filter(|raw| !raw.as_bytes().trim_ascii().is_empty()) else {
            continue;
        };
        route.cache_control = cache_control::accept(raw.as_bytes());
        if route.cache_control.is_none() {
            warnings.push(format!(
                "the Cache-Control of {} is not copied: a route takes at most {} bytes of \
                 visible ASCII",
                path.as_str(),
                cache_control::MAX_BYTES
            ));
        }
    }
    Ok(())
}

/// Delete the route of each of `paths`.
async fn delete_all(routes: &OriginStore, paths: &[SourcePath]) -> anyhow::Result<()> {
    let mut removals = futures_util::stream::iter(paths)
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
    Ok(())
}

/// Write the route of each path in `routes_to_write`.
async fn write_all(
    routes: &OriginStore,
    routes_to_write: &BTreeMap<SourcePath, Route>,
) -> anyhow::Result<()> {
    let mut writes = futures_util::stream::iter(routes_to_write)
        .map(|(path, route)| async move {
            routes
                .put_with_cache_control(
                    path.as_str(),
                    route.hash.to_vec(),
                    route.cache_control.as_ref(),
                )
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
