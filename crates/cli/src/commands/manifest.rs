//! Shared bundle-manifest machinery: path-safety rules, canonical JSON
//! serialization and the glob matcher used by `decdn origin bundle` and
//! `decdn get` (issues #391, #3038).
//!
//! `origin bundle` lists a folder of an origin root and emits canonical manifest
//! bytes. Keeping the entry type and the serializer in one place is what makes
//! the manifest's hash stable across runs.
//!
//! The on-disk schema, hash format (64 lowercase hex), path-safety rules, and the
//! determinism contract that makes single-hash bundle distribution viable are
//! specified in [`appendix-bundles`](https://github.com/decdn/decdn/blob/main/adr/appendix-bundles.md).

use std::path::{Component, Path};

use anyhow::{Context as _, anyhow, bail};
use decdn_client::bundle::path_segment_problem;
use globset::{GlobBuilder, GlobSet, GlobSetBuilder};
use serde::Serialize;

// Do not reorder: JSON key order is part of the bundle hash. Determinism
// requires the produced bytes to be stable across runs, so the only way to add
// a field in v1 is to add it at the end (and prefer a v2 bump instead — see
// `appendix-bundles.md` § Determinism).
#[derive(Serialize)]
struct Bundle<'a> {
    version: u32,
    entries: &'a [BundleEntry],
}

/// One manifest entry: a file's relative POSIX path, its BLAKE3 content
/// address in hex, and its byte length. `hash`/`size` describe the whole file, stored
/// and served as one blob.
#[derive(Serialize)]
pub(crate) struct BundleEntry {
    /// Relative POSIX path within the bundle root (`a/b.txt`, never absolute).
    pub(crate) path: String,
    /// The whole file's BLAKE3 content address: 64 lowercase hex characters.
    pub(crate) hash: String,
    /// The whole file's length in bytes.
    pub(crate) size: u64,
}

/// Format a BLAKE3 hash as the content-address string a manifest writes: 64
/// lowercase hex characters.
pub(crate) fn b3_hex_str(h: blake3::Hash) -> String {
    decdn_client::bundle::format_hash(*h.as_bytes())
}

/// Compile the repeatable glob `patterns` given for `flag` into a single
/// matcher. `flag` names the source flag so a bad pattern reports the flag the
/// operator actually typed. Used by bundle pull's `--include`/`--exclude` entry
/// filter.
pub(crate) fn build_glob_set(patterns: &[String], flag: &str) -> anyhow::Result<GlobSet> {
    let mut builder = GlobSetBuilder::new();
    for raw in patterns {
        // `literal_separator(true)` aligns with gitignore semantics: `*` does
        // not cross `/`. Operators expect `tmp/*` to match files directly under
        // `tmp/` and `tmp/**` to recurse, not for `*` to greedily span
        // separators.
        let glob = GlobBuilder::new(raw)
            .literal_separator(true)
            .build()
            .with_context(|| format!("invalid {flag} pattern {raw:?}"))?;
        builder.add(glob);
    }
    builder
        .build()
        .map_err(|e| anyhow!("failed to build glob set: {e}"))
}

/// Build the POSIX-`/`-joined relative path string from a `Path`, rejecting any
/// non-`Normal` component and any component that is not a portable file name
/// ([`path_segment_problem`]). The manifest's `path` field is the contract
/// verifiers re-validate against, so the writer asserts it rather than trusting
/// the listing.
pub(crate) fn validate_relpath(rel: &Path) -> anyhow::Result<String> {
    let mut out = String::new();
    let mut empty = true;
    for comp in rel.components() {
        match comp {
            Component::Normal(os) => {
                let s = os
                    .to_str()
                    .ok_or_else(|| anyhow!("non-UTF-8 path component in {}", rel.display()))?;
                if let Some(why) = path_segment_problem(s) {
                    bail!(
                        "rejected component {s:?} in {:?}: {why}",
                        rel.display().to_string()
                    );
                }
                if !empty {
                    out.push('/');
                }
                out.push_str(s);
                empty = false;
            }
            Component::CurDir => {
                // ADR `appendix-bundles.md` § Path-safety rules requires every
                // component to be `Component::Normal`. Rust's Path::components
                // normalizes most `.` segments away, but a leading `./` still
                // surfaces here — bail to match the spec rather than silently
                // collapse to `Normal` order.
                bail!("rejected current-dir component '.' in {}", rel.display());
            }
            Component::ParentDir => {
                bail!("rejected parent-dir component '..' in {}", rel.display());
            }
            Component::RootDir => {
                bail!("rejected root-dir component '/' in {}", rel.display());
            }
            Component::Prefix(_) => {
                bail!("rejected path prefix component in {}", rel.display());
            }
        }
    }
    if out.is_empty() {
        bail!("empty relative path");
    }
    Ok(out)
}

/// Render the manifest to its canonical byte form: single-line compact JSON, no
/// trailing newline, UTF-8, struct-order keys.
pub(crate) fn serialize_canonical(entries: &[BundleEntry]) -> anyhow::Result<Vec<u8>> {
    let bundle = Bundle {
        version: 1,
        entries,
    };
    serde_json::to_vec(&bundle).map_err(|e| anyhow!("serialize bundle: {e}"))
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic
)]
mod tests;
