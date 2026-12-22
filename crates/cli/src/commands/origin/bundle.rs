//! `decdn origin bundle <root> <folder>`: write the bundle manifest of a folder
//! under an origin root (issue #3038).
//!
//! The manifest lists every file under `<folder>/`, with its path relative to
//! the folder, its BLAKE3 content address and its size. It is stored at
//! `<folder>/.decdn-bundle`, an ordinary file under the root, so `decdn origin
//! index` indexes it like any other and `decdn get decdn:<hex>` pulls the whole
//! folder by the manifest's hash.
//!
//! A file's hash comes from the `.meta` index when the index lists the file with
//! the fingerprint the listing reports. Any other file is read once and hashed.
//! Every object whose last path segment is `.decdn-bundle` is left out of the
//! manifest, so a rerun and a nested bundle never enter an outer one.

use std::path::Path;

use anyhow::{Context as _, anyhow, bail};
use decdn_bao_range::{Fingerprint, SourcePath, encode_outboard};
use decdn_client::bundle::BundleManifest;
use decdn_common::cli::OriginBundleArgs;
use futures_util::StreamExt as _;

use super::index::{scan_meta, uri};
use super::store::{OriginStore, S3Opts};
use crate::commands::manifest::{BundleEntry, b3_hex_str, serialize_canonical, validate_relpath};

/// File name of a bundle manifest inside its folder.
pub const BUNDLE_FILE_NAME: &str = ".decdn-bundle";

/// Files hashed at once.
const HASHES_IN_FLIGHT: usize = 4;

/// The manifest `decdn origin bundle` wrote.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct BundleOutcome {
    /// The folder, without a trailing slash.
    pub folder: String,
    /// `decdn:<hex>` of the manifest.
    pub uri: String,
    /// Files the manifest lists.
    pub entries: usize,
}

/// `decdn origin bundle <root> <folder>`.
///
/// # Errors
///
/// The root cannot be opened, the folder holds no file, a file cannot be hashed
/// or the manifest cannot be written.
pub(crate) async fn origin_bundle(args: &OriginBundleArgs) -> anyhow::Result<()> {
    let store = OriginStore::open(&args.root, &S3Opts::from_env(args.s3_path_style)?).await?;
    let outcome = run_bundle(&store, &args.folder).await?;
    if args.json {
        println!(
            "{}",
            serde_json::json!({
                "folder": outcome.folder,
                "uri": outcome.uri,
                "entries": outcome.entries,
            })
        );
    } else {
        println!("{}", outcome.uri);
        eprintln!("{}", serve_hint(&args.root));
    }
    Ok(())
}

/// The stderr line after a human-mode bundle: nodes serve the manifest once
/// the root is indexed.
pub(crate) fn serve_hint(root: &str) -> String {
    format!("run `decdn origin index {root}` to serve it")
}

/// Writes the manifest of `folder` under `store`.
///
/// # Errors
///
/// The folder is not a relative path, holds no file or has a file the store
/// skipped; a file path breaks a bundle path rule; a file cannot be read; the
/// manifest is rejected by the reader or cannot be written.
pub(crate) async fn run_bundle(store: &OriginStore, folder: &str) -> anyhow::Result<BundleOutcome> {
    let folder = validate_relpath(Path::new(folder.trim_end_matches('/')))
        .map_err(|e| anyhow!("invalid folder {folder:?}: {e}"))?;
    let prefix = format!("{folder}/");

    let listing = store.list_objects().await?;
    if let Some(unread) = listing.error_summary(Some(&folder)) {
        bail!("cannot list {folder}/ completely, so the manifest could miss files: {unread}");
    }
    if let Some((name, reason)) = listing.skipped.iter().find(|(n, _)| n.starts_with(&prefix)) {
        bail!("{name} cannot be bundled ({reason}); the manifest would miss it");
    }
    let mut files: Vec<(String, SourcePath, Fingerprint)> = Vec::new();
    for object in listing.objects {
        let Some(rel) = object.path.as_str().strip_prefix(&prefix) else {
            continue;
        };
        if rel.rsplit('/').next() == Some(BUNDLE_FILE_NAME) {
            continue;
        }
        let rel = validate_relpath(Path::new(rel))
            .map_err(|e| anyhow!("{} cannot be bundled: {e}", object.path))?;
        files.push((rel, object.path, object.fingerprint));
    }
    if files.is_empty() {
        bail!("{folder}/ holds no file to bundle");
    }
    files.sort_by(|a, b| a.0.as_bytes().cmp(b.0.as_bytes()));

    let indexed = scan_meta(store).await?;
    let mut hashed = futures_util::stream::iter(files)
        .map(|(rel, path, fp)| {
            let known = indexed
                .get(&path)
                .filter(|(_, stored)| *stored == fp)
                .map(|(hash, _)| *hash);
            async move {
                let hash = match known {
                    Some(hash) => hash,
                    None => hash_source(store, &path, fp.size).await?,
                };
                anyhow::Ok(BundleEntry {
                    path: rel,
                    hash: b3_hex_str(blake3::Hash::from_bytes(hash)),
                    size: fp.size,
                })
            }
        })
        .buffered(HASHES_IN_FLIGHT);
    let mut entries = Vec::new();
    while let Some(entry) = hashed.next().await {
        entries.push(entry?);
    }

    let bytes = serialize_canonical(&entries)?;
    // A manifest no reader accepts is never written, whatever rule it breaks.
    BundleManifest::parse(&bytes).context("the manifest is not one a reader accepts")?;
    let hash: [u8; 32] = *blake3::hash(&bytes).as_bytes();
    store
        .put(&format!("{prefix}{BUNDLE_FILE_NAME}"), bytes)
        .await?;
    Ok(BundleOutcome {
        folder,
        uri: uri(&hash),
        entries: entries.len(),
    })
}

/// The BLAKE3 hash of the source at `path`, read once.
async fn hash_source(
    store: &OriginStore,
    path: &SourcePath,
    size: u64,
) -> anyhow::Result<[u8; 32]> {
    let reader = store
        .reader(path)
        .await
        .with_context(|| format!("open {path}"))?;
    let encoded = tokio::task::spawn_blocking(move || encode_outboard(reader, size))
        .await
        .context("hashing panicked")?
        .with_context(|| format!("read {path}"))?;
    Ok(blake3::Hash::from_hex(&encoded.hash_hex)
        .map_err(|e| anyhow!("encoder returned a bad hash: {e}"))?
        .into())
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic
)]
mod tests;
