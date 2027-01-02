//! Pull a whole bundle: every blob a bundle manifest names, into an output
//! directory, over the paid `cdn/client/v1` path.
//!
//! A bundle is a JSON manifest of `(path, hash, size)` entries
//! (`adr/appendix-bundles.md`). [`BundlePuller`] fetches each distinct blob
//! once, from one shared payment pool, and lands it at every path that names
//! it. It resumes from what an earlier run left: a file already on disk is
//! skipped, a byte-identical file elsewhere in the output directory is linked,
//! and the store an interrupted run left is the next fetch's prefix.
//!
//! # A pull, end to end
//!
//! 1. Resolve the holders once for the run with [`select_nodes`]: the pinned
//!    node, or every active registered node for each entry to sample.
//! 2. Build a [`BundlePuller`] over the chain, the local site, an endpoint, a
//!    buyer-pool store and the [`Funding`] the pull pays from.
//! 3. Get the manifest: [`BundlePuller::fetch_manifest`] it by its hash, or
//!    [`BundleManifest::parse`] bytes you already hold.
//! 4. Drop the entries you do not want, then [`BundlePuller::pull`] the rest.
//!    The puller writes every entry path the path-safety rules accept, hidden
//!    (`.`-prefixed) components included, except its own state paths: when
//!    the user did not choose the output directory, vet the entry paths
//!    first, as the `decdn get` CLI does. Progress reaches a [`BundleObserver`]; the result is a
//!    [`BundleOutcome`].
//! 5. [`BundlePuller::finish`] waits for the lanes' watermark writes.
//!
//! The pull future is not `Send`: every entry and lane runs on the task that
//! awaits it. Await it in place, or on a `tokio::task::LocalSet`.

use std::collections::HashMap;
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use alloy::primitives::U256;
use alloy::providers::{DynProvider, Provider as _};
use alloy::signers::local::PrivateKeySigner;
use anyhow::Context as _;
use decdn_incentive::buyer_pool::BuyerPoolStore;
use decdn_incentive::payment_pool::PaymentPool;
use decdn_incentive::{Deployment, operator_registry_domain};
use iroh::{Endpoint, RelayUrl};
use serde::Deserialize;
use tokio_util::sync::CancellationToken;

use crate::buyer_pool::{OwnedPayer, UnconfirmedEscrows};
use crate::ordered_writes::OrderedWrites;
use crate::pool_route::{PoolPasses, PoolRoute};
use crate::receipt::ReceiptEvidence;
use crate::session::{
    ChainAdoption, ChainConfig, DepositPolicy, DiscoveryOptions, PaymentPoolChain, PinnedNode,
    PoolOpen, PullSite,
};
use crate::stream_cap::LaneStreamCap;
use crate::uri::DecdnUri;
use crate::{
    Connections, CredentialSlot, FundingNeeded, PeerHealth, PoolReplaced, ProgressCallback,
    ProgressClock, RunDemand, StopPolicy,
};

mod blob_reads;
mod engine;
mod landing;
mod manifest_cache;
mod run_store;
mod skip_cache;
#[cfg(test)]
mod tests;

pub use blob_reads::{BlobPart, BlobRead};

#[doc(hidden)]
pub use crate::lane_sources::FaultContext;

/// The directory under the output root where a pull stages the blobs it
/// fetches: the run's download store (`store/`, one for every entry) while a
/// blob is in flight, and `<hex>` once it is verified and before it lands at
/// its paths. A pull refuses a symbolic link here, or in the store.
pub const STAGING_DIR: &str = ".decdn-partial";

/// The largest bundle manifest a pull fetches, in bytes. A manifest fetch
/// runs under this cap or the run's own blob cap, whichever is lower, so a
/// blob that is not a manifest costs the fetch at most the cap in paid bytes.
pub const MAX_MANIFEST_BYTES: usize = 64 << 20;

/// [`MAX_MANIFEST_BYTES`] in MiB.
pub const MAX_MANIFEST_MB: u64 = 64;

/// Parse a BLAKE3 hash as a user names it: 64 hex characters in either case,
/// with an optional `0x` prefix. A manifest entry takes one form only
/// ([`BundleManifest::parse`]).
///
/// # Errors
///
/// When `s` is not a 64-character hex digest.
pub fn parse_hash(s: &str) -> anyhow::Result<[u8; 32]> {
    let hex = s.strip_prefix("0x").unwrap_or(s);
    let h = blake3::Hash::from_hex(hex).map_err(|e| {
        anyhow::anyhow!(
            "invalid hash {s:?}: expected 64 hex chars (BLAKE3 digest), optional `0x` prefix: {e}"
        )
    })?;
    Ok(*h.as_bytes())
}

/// A BLAKE3 hash in the form a bundle manifest writes it: 64 lowercase hex
/// characters.
#[must_use]
pub fn format_hash(hash: [u8; 32]) -> String {
    blake3::Hash::from_bytes(hash).to_hex().to_string()
}

/// The hash of a manifest entry, from the one form a manifest writes
/// ([`format_hash`]): 64 lowercase hex characters. `None` for every other
/// spelling, so one bundle has one byte form
/// (`appendix-bundles.md` § Hash format).
fn parse_entry_hash(s: &str) -> Option<[u8; 32]> {
    if s.len() != 64 || !s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) {
        return None;
    }
    blake3::Hash::from_hex(s).ok().map(|h| *h.as_bytes())
}

/// A bundle manifest: the files a bundle publishes (`adr/appendix-bundles.md`).
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct BundleManifest {
    /// The manifest blob's BLAKE3 hash: the hash a `decdn:<hash>/` URI names.
    hash: [u8; 32],
    /// Its files, in manifest order.
    pub entries: Vec<ManifestEntry>,
}

/// The wire form of a manifest: a version gate around the entries, whose
/// hashes parse only once the version is known.
#[derive(Deserialize)]
struct ManifestV1 {
    version: u32,
    entries: Vec<WireEntry>,
}

impl BundleManifest {
    /// A manifest of `entries` whose blob has the BLAKE3 hash `hash`. A pull
    /// records `hash` as the source of each file it writes, so a wrong one
    /// makes a later pull of the same entry see its own files as foreign.
    ///
    /// Each entry `path` must name its own file ([`path_collision`]): a pull
    /// fails every entry whose path names the same file as another's, and
    /// writes none of them. A pull also fails an entry whose path holds a
    /// segment [`path_segment_problem`] refuses. [`BundleManifest::parse`]
    /// rejects such a manifest outright.
    #[must_use]
    pub const fn new(hash: [u8; 32], entries: Vec<ManifestEntry>) -> Self {
        Self { hash, entries }
    }

    /// The manifest blob's BLAKE3 hash. A pull records it as the source of
    /// each file it writes. Filtering `entries` keeps it: it names the whole
    /// manifest.
    #[must_use]
    pub const fn hash(&self) -> [u8; 32] {
        self.hash
    }

    /// Parse manifest JSON, check its version, then parse every hash.
    ///
    /// # Errors
    ///
    /// [`NotAManifest`] when the bytes are not a manifest or name a version
    /// other than 1. [`MalformedManifest`] when a v1 manifest holds an entry
    /// hash that is not 64 lowercase hex characters, an entry path
    /// with a segment that is
    /// not a portable file name ([`path_segment_problem`]), or two entries
    /// whose paths name one file on a case- or normalization-insensitive file
    /// system ([`path_collision`]). One bad entry makes the whole manifest
    /// invalid. A retry cannot fix either error: the bytes are
    /// content-addressed, so every read of them gets the same answer.
    pub fn parse(bytes: &[u8]) -> anyhow::Result<Self> {
        let manifest: ManifestV1 = serde_json::from_slice(bytes)
            .map_err(|e| NotAManifest(format!("parse bundle JSON (expected v1 manifest): {e}")))?;
        if manifest.version != 1 {
            return Err(NotAManifest(format!(
                "unsupported bundle version {} (this build supports v1)",
                manifest.version
            ))
            .into());
        }
        let entries: Vec<ManifestEntry> = manifest
            .entries
            .into_iter()
            .map(WireEntry::parse)
            .collect::<Result<_, _>>()?;
        if let Some((first, second)) = path_collision(entries.iter().map(|en| en.path.as_str())) {
            return Err(MalformedManifest(format!(
                "two bundle entries name the same file on a case- or normalization-insensitive \
                 file system: {first:?} and {second:?}"
            ))
            .into());
        }
        Ok(Self {
            hash: *blake3::hash(bytes).as_bytes(),
            entries,
        })
    }

    /// The manifest blob `hash` a pull into `out_dir` cached, or `None` when
    /// none is cached. The cache is self-verifying: bytes that do not hash to
    /// `hash` are an error, as is an unreadable cache file.
    ///
    /// # Errors
    ///
    /// The cached file cannot be read, does not hash to `hash`, or is not a
    /// manifest.
    pub fn cached(out_dir: &Path, hash: [u8; 32]) -> anyhow::Result<Option<Self>> {
        manifest_cache::load(out_dir, hash)?
            .map(|bytes| {
                Self::parse(&bytes).with_context(|| {
                    format!(
                        "cached bundle manifest {}",
                        manifest_cache::cache_path(out_dir, hash).display()
                    )
                })
            })
            .transpose()
    }

    /// Where a pull into `out_dir` caches the manifest blob `hash`.
    #[must_use]
    pub fn cache_path(out_dir: &Path, hash: [u8; 32]) -> PathBuf {
        manifest_cache::cache_path(out_dir, hash)
    }
}

/// The key under which two entry paths name the same file on a file system
/// that ignores case or Unicode normalization (by default, macOS ignores both
/// and Windows ignores case), close to the canonical caseless match of Unicode
/// § 3.13. The path is decomposed (NFD), folded to lower case, then upper
/// case, then lower case again, and composed (NFC). The fold joins `ẞ`, `ß` and `ss`, as full case
/// folding does. It also joins a few pairs full case folding keeps apart, such
/// as dotless `ı` and `i`; such a pair is refused, not written over.
fn path_key(path: &str) -> String {
    let decomposed = icu_normalizer::DecomposingNormalizerBorrowed::new_nfd().normalize(path);
    let folded = decomposed.to_lowercase().to_uppercase().to_lowercase();
    icu_normalizer::ComposingNormalizerBorrowed::new_nfc()
        .normalize(&folded)
        .into_owned()
}

/// Two of `paths` that name the same file on a file system that ignores case
/// or Unicode normalization: the earliest path whose key repeats an earlier
/// path's, paired with that earlier path. `None` when every path names its own
/// file. The key is NFD, then lower, upper and lower case, then NFC, so
/// `README` and `readme`, `straße` and `STRASSE`, and a composed and a
/// decomposed `é` each collide.
///
/// [`BundleManifest::parse`] rejects a manifest with such a pair, and a pull
/// fails every entry of one. A publisher checks its paths with it before it
/// writes anything.
pub fn path_collision<'a>(paths: impl IntoIterator<Item = &'a str>) -> Option<(&'a str, &'a str)> {
    let mut seen: HashMap<String, &'a str> = HashMap::new();
    paths
        .into_iter()
        .find_map(|path| seen.insert(path_key(path), path).map(|first| (first, path)))
}

/// Why `segment`, one `/`-separated segment of a bundle entry path, is not a
/// file name that names one file on every supported platform, or `None` when
/// it is (`appendix-bundles.md` § Path-safety rules, rules 2 and 8).
///
/// Refused on every platform, so a manifest that parses on one reads the same
/// on all of them:
/// - an empty segment, `.` or `..`;
/// - a control character (C0, DEL or C1), which a terminal that prints the
///   path would interpret;
/// - a character Windows reserves: `\ : * ? " < > |` (`:` names an NTFS
///   stream, as in `README::$DATA`);
/// - a trailing `.` or space, which Windows strips, so `README.` and
///   `README ` name `README`;
/// - a Windows device name as the stem (`CON`, `PRN`, `AUX`, `NUL`, `COM0`–`9`,
///   `LPT0`–`9`, and `COM` / `LPT` with a superscript `¹`, `²` or `³`, in any
///   case and with any extension);
/// - a stem that ends in `~` and digits, the form of an 8.3 short name
///   (`LONGFI~1.TXT`), which Windows resolves to whichever long name it was
///   generated for.
#[must_use]
pub fn path_segment_problem(segment: &str) -> Option<&'static str> {
    if segment.is_empty() {
        return Some("empty segment");
    }
    if segment == "." || segment == ".." {
        return Some("relative-directory segment");
    }
    if segment.chars().any(char::is_control) {
        return Some("control character");
    }
    if segment.contains(['\\', ':', '*', '?', '"', '<', '>', '|']) {
        return Some("character Windows reserves");
    }
    if segment.ends_with(['.', ' ']) {
        return Some("trailing dot or space");
    }
    // Windows also strips spaces before the extension: `CON .txt` is `CON`.
    let stem = segment
        .split('.')
        .next()
        .unwrap_or(segment)
        .trim_end_matches(' ');
    if is_device_name(stem) {
        return Some("Windows device name");
    }
    if let Some((base, digits)) = stem.rsplit_once('~')
        && !base.is_empty()
        && !digits.is_empty()
        && digits.bytes().all(|b| b.is_ascii_digit())
    {
        return Some("8.3 short-name form");
    }
    None
}

/// Whether `stem` is a Windows device name, in any case: `CON`, `PRN`, `AUX`,
/// `NUL`, or `COM` / `LPT` and one digit, superscript `¹`, `²` and `³` included.
fn is_device_name(stem: &str) -> bool {
    let upper = stem.to_ascii_uppercase();
    if matches!(upper.as_str(), "CON" | "PRN" | "AUX" | "NUL") {
        return true;
    }
    let Some(port) = upper
        .strip_prefix("COM")
        .or_else(|| upper.strip_prefix("LPT"))
    else {
        return false;
    };
    let mut chars = port.chars();
    matches!(
        (chars.next(), chars.next()),
        (Some('0'..='9' | '\u{b9}' | '\u{b2}' | '\u{b3}'), None)
    )
}

/// The entries of `manifest` whose path under `out_dir` holds something that
/// a pull of the same entry may replace without the user's say: a file,
/// directory or link that no record in the skip-cache in `out_dir` vouches
/// for. A record vouches for a path when the file there still has the
/// recorded size and mtime, and the record names this entry (this manifest
/// hash and manifest path) or holds this entry's bytes. A caller that did not
/// choose `out_dir` can refuse the pull first.
///
/// An entry whose path escapes `out_dir`, or that lands on the pull's own
/// state, is not named: the pull fails that entry and writes nothing there.
#[must_use]
pub fn foreign_paths(manifest: &BundleManifest, out_dir: &Path) -> Vec<ForeignPath> {
    let saved = skip_cache::load_checked(out_dir);
    manifest
        .entries
        .iter()
        .filter_map(|en| {
            let dest = engine::writable_dest(out_dir, &en.path).ok()?;
            let meta = std::fs::symlink_metadata(dest).ok()?;
            let reason = match &saved {
                Err(e) => ForeignReason::UnreadableCache(format!("{e:#}")),
                Ok(saved) => match saved.get(&en.path) {
                    None => ForeignReason::Unrecorded,
                    Some(rec) if !rec.still_matches(&meta) => {
                        ForeignReason::Changed(rec.source.uri())
                    }
                    Some(rec)
                        if rec.source.is(manifest.hash, en.manifest_path())
                            || rec.holds(en.hash) =>
                    {
                        return None;
                    }
                    Some(rec) => ForeignReason::OtherSource(rec.source.uri()),
                },
            };
            Some(ForeignPath {
                path: en.path.clone(),
                reason,
            })
        })
        .collect()
}

/// A path a pull may replace that no record vouches for ([`foreign_paths`]).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ForeignPath {
    /// The entry's path under the output directory.
    pub path: String,
    /// Why no record vouches for `path`.
    pub reason: ForeignReason,
}

/// Why no skip-cache record vouches for a [`ForeignPath`].
///
/// A held [`DecdnUri`] is the bundle entry an earlier pull wrote the path
/// from. It is `None` when the record names no readable manifest hash.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ForeignReason {
    /// No pull recorded writing the path.
    Unrecorded,
    /// The skip-cache file is there, but it cannot be used: it cannot be
    /// read, it is not a skip-cache, or another build wrote it. Holds the
    /// cause.
    UnreadableCache(String),
    /// A pull wrote the path, and it changed after: its size, its mtime, or
    /// its kind differs from the record.
    Changed(Option<DecdnUri>),
    /// A pull wrote the path from another bundle entry, with other bytes.
    OtherSource(Option<DecdnUri>),
}

/// Bytes that are not a v1 bundle manifest: [`BundleManifest::parse`]'s error,
/// so a caller can tell a blob that is not a manifest from a failed fetch.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct NotAManifest(String);

/// A v1 bundle manifest with an entry hash that does not parse, an
/// entry path segment that is not a portable file name
/// ([`path_segment_problem`]), or two entry paths that name one file
/// ([`path_collision`]):
/// [`BundleManifest::parse`]'s error for a manifest its publisher wrote wrong.
/// Fetching the raw blob only returns the same manifest bytes; only a fixed
/// manifest, under a new hash, serves the entries.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct MalformedManifest(String);

/// One file of a [`BundleManifest`].
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ManifestEntry {
    /// The file's POSIX relative path under the output directory.
    pub path: String,
    /// The file's whole-file BLAKE3 hash, which the fetch verifies.
    pub hash: [u8; 32],
    /// The file's declared size. Optional on the wire: the pull uses it for
    /// progress totals. It sizes no store and plans no range.
    pub size: Option<u64>,
    /// The manifest `path` of an entry that [`Self::land_at`] moved, or `None`
    /// when `path` is still the manifest path.
    landed_from: Option<String>,
}

/// The wire form of a [`ManifestEntry`]: its hash as the manifest writes it,
/// before it parses. A key the entry does not name is ignored.
#[derive(Deserialize)]
struct WireEntry {
    path: String,
    hash: String,
    #[serde(default)]
    size: Option<u64>,
}

impl WireEntry {
    /// This entry with its hash parsed, or the error naming the entry and why
    /// it is malformed.
    fn parse(self) -> Result<ManifestEntry, MalformedManifest> {
        let Self { path, hash, size } = self;
        if let Some((segment, why)) = path
            .split('/')
            .find_map(|seg| path_segment_problem(seg).map(|why| (seg, why)))
        {
            return Err(MalformedManifest(format!(
                "bundle entry {path:?} has an unsafe path segment {segment:?}: {why}"
            )));
        }
        let Some(hash) = parse_entry_hash(&hash) else {
            return Err(MalformedManifest(format!(
                "bundle entry {path:?} has a malformed hash {hash:?}: expected 64 lowercase hex \
                 characters"
            )));
        };
        Ok(ManifestEntry {
            path,
            hash,
            size,
            landed_from: None,
        })
    }
}

impl ManifestEntry {
    /// An entry for the file at `path` with whole-file `hash` and `size`.
    #[must_use]
    pub fn new(path: impl Into<String>, hash: [u8; 32], size: Option<u64>) -> Self {
        Self {
            path: path.into(),
            hash,
            size,
            landed_from: None,
        }
    }

    /// This entry, landing at `path` under the output directory in place of
    /// its manifest path. The pull records the manifest path as the source of
    /// the file it writes. A second `land_at` keeps the first manifest path.
    /// Setting the `path` field directly makes the pull record that path as
    /// the manifest path. A pull fails every entry that lands at the same file
    /// as another ([`path_collision`]).
    #[must_use]
    pub fn land_at(mut self, path: impl Into<String>) -> Self {
        let manifest_path = std::mem::replace(&mut self.path, path.into());
        self.landed_from.get_or_insert(manifest_path);
        self
    }

    /// The entry's `path` in its manifest: where it lands, unless
    /// [`Self::land_at`] moved it.
    #[must_use]
    pub fn manifest_path(&self) -> &str {
        self.landed_from.as_deref().unwrap_or(&self.path)
    }
}

/// What a bundle pull pays from.
#[derive(Debug)]
#[non_exhaustive]
pub enum Funding {
    /// The buyer's own pool: reused from the buyer store, adopted from chain,
    /// or opened at the working deposit, and topped up when it runs low.
    SelfOwned {
        /// The pool owner's key: it signs every pool transaction and the
        /// capability for the lane key. The vouchers sign under a lane key
        /// derived from it and the buyer store's salt
        /// ([`crate::buyer_pool::OwnedPayer::for_store`]), so two stores on one
        /// owner sign on disjoint lanes.
        owner: Arc<PrivateKeySigner>,
        /// How the pool is funded.
        deposit: DepositPolicy,
    },
    /// A pool another owner funds, under the capability the slot holds. The
    /// pull opens and tops up nothing; when the capability cannot pay for the
    /// rest, the pull ends [`FundingNeeded`].
    Delegated {
        /// The delegate key and the owner-signed capability.
        slot: CredentialSlot,
        /// The `PaymentPool` contract of the capability's pool: every pass
        /// pays through it.
        pool: Deployment,
    },
}

/// Where a pull's entries find their holders: the pinned node, or every
/// active registered node for each entry to sample. Resolve it with
/// [`select_nodes`].
#[derive(Debug, Clone)]
pub struct NodeSelection {
    /// The pinned node or the registry list.
    selection: Selection,
}

impl NodeSelection {
    /// `discovery` with its pinned node taken from this selection, so an
    /// entry's first holders, its rediscovery and a pinned node's dial address
    /// all follow one node.
    const fn applied_to(&self, mut discovery: DiscoveryOptions) -> DiscoveryOptions {
        discovery.pinned = match &self.selection {
            Selection::Pinned(pinned) => Some(*pinned),
            Selection::Registry(_) => None,
        };
        discovery
    }
}

/// Where every entry of a run finds its holders, resolved once by
/// [`select_nodes`].
#[derive(Debug, Clone)]
enum Selection {
    /// The node every entry pulls from.
    Pinned(PinnedNode),
    /// Every active registered node, and whether the list is the
    /// registry-outage fallback.
    Registry(crate::targets::Registry),
}

/// Resolve where a pull's entries find their holders, once for the run.
///
/// With a pinned node every entry pulls from it. Otherwise the run's
/// candidate list is every active registered node: the peer store's
/// identity-fresh records when enough of them qualify, else one
/// `OperatorRegistry` read bounded by
/// [`DiscoveryOptions::registry_timeout`]. Each entry then opens its own
/// sample of the list. Resolve the selection before you unlock a key, so a
/// failed discovery costs no password prompt.
///
/// # Errors
///
/// No node is pinned and `chain` names no `OperatorRegistry`, or the registry
/// read fails with no usable peer store, or the registry lists no node.
pub async fn select_nodes(
    chain: &ChainConfig,
    site: &PullSite,
    discovery: &DiscoveryOptions,
) -> anyhow::Result<NodeSelection> {
    if let Some(pinned) = discovery.pinned {
        return Ok(NodeSelection {
            selection: Selection::Pinned(pinned),
        });
    }
    chain.verify().await?;
    Ok(NodeSelection {
        selection: Selection::Registry(engine::discover_candidates(chain, site, discovery).await?),
    })
}

/// The unpinned run's candidate list of [`select_nodes`].
pub(crate) async fn registry_nodes(
    chain: &ChainConfig,
    site: &PullSite,
    discovery: &DiscoveryOptions,
) -> anyhow::Result<crate::targets::Registry> {
    chain.verify().await?;
    engine::discover_candidates(chain, site, discovery).await
}

/// One distinct blob of a manifest and the bytes a fresh pull of it pays for
/// ([`planned_downloads`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct PlannedBlob {
    /// The blob's hash.
    pub hash: [u8; 32],
    /// The blob's size as its manifest entries declare it: the content bytes
    /// a pull fetches for it. `None` when no entry declares one.
    pub size: Option<u64>,
    /// The wire bytes that fetch pays for: the whole blob with its bao proof
    /// tree, as the nodes meter it (ADR 038 § Payment metering). `0` for a
    /// blob with no declared size.
    pub wire: u64,
}

/// Each distinct blob of `entries`, in first-seen order, with the bytes a
/// fresh pull of them all pays for. A blob two paths name counts once
/// ([`BundleObserver::run_started`] reports the same content total).
#[must_use]
pub fn planned_downloads(entries: &[ManifestEntry]) -> Vec<PlannedBlob> {
    engine::planned_downloads(entries)
}

/// Where a bundle pull reports its progress. Every method has a default
/// that does nothing. The pull calls them from the task that awaits it.
pub trait BundleObserver: Send + Sync {
    /// The pull starts on the entries it was given. `total` is the content
    /// bytes of their distinct blobs, a blob two paths name counted once;
    /// `None` when no entry declares a size.
    fn run_started(&self, total: Option<u64>) {
        let _ = total;
    }

    /// One blob starts: it lands at every one of `paths`. `total` is its
    /// declared size, or `0` without one. The returned observer follows that
    /// blob.
    fn file_started(&self, paths: &[String], total: u64) -> Arc<dyn FileObserver> {
        let _ = (paths, total);
        Arc::new(NoFileObserver)
    }

    /// One blob landed in its staging file.
    fn entry_landed(&self, landed: &EntryLanded) {
        let _ = landed;
    }

    /// Something went wrong that does not fail the pull, such as a manifest
    /// cache file that cannot be read or written.
    fn warning(&self, warning: &str) {
        let _ = warning;
    }

    /// A funding recovery step replaced the pool. The pull runs the remaining
    /// entries once more against the new pool.
    fn pool_replaced(&self, replaced: &PoolReplaced) {
        let _ = replaced;
    }
}

/// Where one blob of a bundle pull reports its progress. Every method has a
/// default that does nothing.
pub trait FileObserver: Send + Sync {
    /// `received` of the blob's `expected` content bytes are verified. Every
    /// fetch of the blob reports its whole position.
    fn delivered(&self, received: u64, expected: u64) {
        let _ = (received, expected);
    }

    /// The blob discovers its holders before any byte arrives.
    fn discovering(&self) {}

    /// The blob's pull settled, landed or failed.
    fn finished(&self) {}
}

/// The [`FileObserver`] that ignores everything.
struct NoFileObserver;

impl FileObserver for NoFileObserver {}

/// One blob that landed ([`BundleObserver::entry_landed`]). No byte counts in
/// both `paid` and `resumed`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct EntryLanded {
    /// The blob's hash.
    pub hash: [u8; 32],
    /// The blob's size.
    pub size: u64,
    /// The content bytes this pull fetched and paid for.
    pub paid: u64,
    /// The bytes an earlier, interrupted pull fetched, which this pull resumed.
    pub resumed: u64,
    /// How long the blob took: probing and every fetch.
    pub elapsed: Duration,
}

/// Explains a failed fetch to the caller's user, before the pull records the
/// error. The `decdn` CLI names its own flags and commands here.
#[doc(hidden)]
pub trait FaultHints: Send + Sync {
    /// `err` with what the user can do about it, given what the failed
    /// fetch's lanes saw.
    fn annotate(&self, err: anyhow::Error, at: &FaultContext) -> anyhow::Error;
}

/// How a bundle pull ended, and what it did.
#[derive(Debug)]
#[non_exhaustive]
pub struct BundleOutcome {
    /// What every entry did.
    pub report: BundleReport,
    /// Why the pull ended.
    pub end: BundleEnd,
    /// Every pool replacement this pull's funding recovery steps made, in the
    /// order they made them. Each closed pool may still hold a balance to
    /// reclaim once its dispute window ends. A replacement that ended the
    /// first pass runs the rest again against the new pool. One a sibling
    /// entry's step made while another entry ended the pull, or one that an
    /// untracked escrow ended the pull over, runs nothing again, and is still
    /// listed here. A second replacement, in the pass against the new pool,
    /// runs nothing again and is listed after the first: the pool the first
    /// one opened is the one it closed. One that ends that pass ends the pull
    /// "funding needed". [`BundlePuller::replacements`] also lists a manifest
    /// fetch's.
    pub replaced: Vec<PoolReplaced>,
}

/// Why a bundle pull ended.
#[derive(Debug)]
#[non_exhaustive]
pub enum BundleEnd {
    /// Every entry settled. Some may have failed
    /// ([`BundleReport::failures`]); a rerun retries them.
    Complete,
    /// The cancel token fired. What landed is recorded, and a rerun resumes.
    /// The caller names what the puller's handle
    /// ([`BundlePuller::unconfirmed_escrows`]) still holds: each pending
    /// `openPool` and `topUp` ([`UnconfirmedEscrows::pending`]) and each
    /// untracked escrow ([`UnconfirmedEscrows::untracked`]). A rerun before
    /// those resolve escrows again.
    Interrupted,
    /// The pool cannot pay for the rest: the capability is spent, expired or
    /// refused by nodes, or the delegated pool is unfunded. `error` is the whole
    /// chain.
    FundingNeeded {
        /// What funding the pull needs.
        needed: FundingNeeded,
        /// The error the pull ended with.
        error: anyhow::Error,
    },
    /// A fault only the user can fix ended the pull, or it gave up after
    /// making no progress for its whole limit ([`crate::GaveUp`]). A pull that
    /// is not interrupted ends here while its handle holds an untracked escrow
    /// ([`UnconfirmedEscrows::untracked`]) or a pending `openPool` or `topUp`
    /// ([`UnconfirmedEscrows::pending`]), with an error that names each tx:
    /// an entry dropped while its receipt read was pending leaves one there.
    /// This includes every later pull on the same handle.
    Stopped(anyhow::Error),
}

/// What a bundle pull did. Counts are per entry, and `fetched`, `linked`,
/// `skipped`, `reused`, `failed` and `not_run` add up to the manifest's entry
/// count. Every byte total but [`Self::paid_bytes`] and
/// [`Self::wire_bytes`] is content bytes and leaves out the bao proof
/// overhead.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct BundleReport {
    /// Entries this pull fetched and paid for, one per distinct blob.
    pub fetched: u64,
    /// Entries linked or copied from a blob another path of this pull fetched.
    pub linked: u64,
    /// Entries already on disk.
    pub skipped: u64,
    /// Entries that failed ([`Self::failures`]).
    pub failed: u64,
    /// Entries this pull did not run: another entry ended the pull, or the
    /// cancel token fired, before their fetch ended. A rerun runs them.
    pub not_run: u64,
    /// Distinct blobs linked from a byte-identical file already in the output
    /// directory, with no download.
    pub reused: u64,
    /// The size of those blobs, once each.
    pub reused_bytes: u64,
    /// The content bytes this pull fetched and paid for, from entry sizes: a
    /// blob counts once, less what it resumed.
    pub downloaded: u64,
    /// The lane bytes this pull's vouchers and hash-chain reveals paid for:
    /// how far it grew the claims the nodes can redeem, summed over every lane
    /// ([`crate::PoolLedger::paid_bytes`]). These are wire bytes, so they
    /// include the bao proof overhead. Content delivered twice, or paid for and
    /// then dropped after a lane fault, counts each time it is paid. An entry
    /// that fails or is interrupted counts here but not in `downloaded`; a
    /// later pull resumes from its store and reports it as `resumed_bytes`.
    pub paid_bytes: u64,
    /// The `ChunkData` wire bytes this pull's lanes read, verified or not,
    /// summed over every lane ([`crate::PoolLedger::wire_bytes`]). They
    /// include the bao proof overhead. Payment follows verification, so this
    /// figure holds bytes that no proof pays for: for example, frames past a
    /// steal split, or past a stream's verified frontier before a fault. A
    /// leg that ends early can also leave verified bytes unpaid. A voucher
    /// armed before this pull can confirm during it, so `paid_bytes` can come
    /// out above this figure.
    pub wire_bytes: u64,
    /// The bytes written to disk: every landed copy of every blob.
    pub reconstructed: u64,
    /// The bytes earlier pulls fetched into entry stores, which this pull
    /// resumed. Never part of `downloaded`.
    pub resumed_bytes: u64,
    /// Every failed entry, in manifest order.
    pub failures: Vec<EntryFailure>,
    /// Lines that do not fail the pull: a blob whose size differs from its
    /// manifest, or a wallet too short of USDC to top the pool up.
    pub warnings: Vec<String>,
}

/// One entry a bundle pull failed to land.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct EntryFailure {
    /// The entry's path.
    pub path: String,
    /// Why, with secrets redacted. For an entry whose every source asks for more
    /// than the price limit, it holds the text of [`crate::PriceAboveLimit`].
    pub error: String,
}

/// Pulls bundles into a directory over one paid run: one pass per payment
/// pool a holder is routed to, one connection per node, one progress clock.
///
/// Build it with [`Self::builder`]. One puller serves one run: a manifest
/// fetch and one [`Self::pull`], or several pulls that share the run's lanes.
pub struct BundlePuller {
    ctx: engine::PullCtx<DynProvider>,
}

impl std::fmt::Debug for BundlePuller {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BundlePuller")
            .field("chain", &self.ctx.chain)
            .field("self_address", &self.ctx.self_address)
            .finish_non_exhaustive()
    }
}

/// Builds a [`BundlePuller`] ([`BundlePuller::builder`]).
#[must_use]
pub struct BundlePullerBuilder {
    chain: ChainConfig,
    site: PullSite,
    endpoint: Endpoint,
    store: Arc<dyn BuyerPoolStore>,
    funding: Funding,
    discovery: DiscoveryOptions,
    nodes: NodeSelection,
    relays: Vec<RelayUrl>,
    namespace: Option<u64>,
    jobs: usize,
    max_lane_streams: usize,
    max_rate_per_mb: u64,
    min_throughput_bps: Option<NonZeroU64>,
    max_blob_bytes: u64,
    interactive: bool,
    give_up_after: Option<Duration>,
    observer: Option<Arc<dyn BundleObserver>>,
    hints: Option<Arc<dyn FaultHints>>,
    escrows: UnconfirmedEscrows,
    evidence: Option<Arc<ReceiptEvidence>>,
}

impl std::fmt::Debug for BundlePullerBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BundlePullerBuilder")
            .field("chain", &self.chain)
            .field("jobs", &self.jobs)
            .finish_non_exhaustive()
    }
}

impl BundlePuller {
    /// A builder for a pull on `chain`, keeping its peer store and scratch
    /// files in `site`, dialing from `endpoint`, recording its pool and lanes
    /// in `store`, and paying from `funding`. `discovery` and `nodes`
    /// ([`select_nodes`]) say where entries find their holders. `nodes`
    /// decides whether the run is pinned and to which node: it replaces
    /// `discovery.pinned`.
    pub fn builder(
        chain: ChainConfig,
        site: PullSite,
        endpoint: Endpoint,
        store: Arc<dyn BuyerPoolStore>,
        funding: Funding,
        discovery: DiscoveryOptions,
        nodes: NodeSelection,
    ) -> BundlePullerBuilder {
        BundlePullerBuilder {
            chain,
            site,
            endpoint,
            store,
            funding,
            discovery,
            nodes,
            relays: Vec::new(),
            namespace: None,
            jobs: 4,
            max_lane_streams: 4,
            max_rate_per_mb: decdn_common::config::DEFAULT_MAX_RATE_PER_MB,
            min_throughput_bps: None,
            max_blob_bytes: 1 << 40,
            interactive: false,
            give_up_after: None,
            observer: None,
            hints: None,
            escrows: UnconfirmedEscrows::default(),
            evidence: None,
        }
    }

    /// Fetch the manifest blob `hash`, and cache it in `out_dir`. With
    /// `use_cache`, a manifest an earlier pull cached there is read instead,
    /// and nothing is paid; a cache file that cannot be read is reported to
    /// the observer and fetched over.
    ///
    /// # Errors
    ///
    /// The fetch fails, or the bytes are not a manifest.
    pub async fn fetch_manifest(
        &mut self,
        hash: [u8; 32],
        out_dir: &Path,
        use_cache: bool,
    ) -> anyhow::Result<BundleManifest> {
        Box::pin(self.ctx.fetch_manifest(hash, out_dir, use_cache)).await
    }

    /// Pull every entry of `manifest` into `out_dir`. With `overwrite`, files
    /// already on disk are fetched again instead of skipped. A fired `cancel`
    /// stops every fetch where it is; what landed is recorded, and the next
    /// pull resumes.
    ///
    /// The puller writes every entry path the path-safety rules accept,
    /// hidden (`.`-prefixed) components included, except its own state
    /// paths. When the user did not choose `out_dir`, vetting the entry
    /// paths first is the caller's job — the `decdn get` CLI refuses hidden
    /// paths into a default destination.
    ///
    /// An entry that fails does not stop the others. A fault only the user
    /// can fix, or the stop policy, ends the pull ([`BundleEnd`]).
    pub async fn pull(
        &mut self,
        manifest: &BundleManifest,
        out_dir: &Path,
        overwrite: bool,
        cancel: &CancellationToken,
    ) -> BundleOutcome {
        self.ctx.run_store.pull_started(out_dir);
        let outcome = Box::pin(self.ctx.run(manifest, out_dir, overwrite, cancel)).await;
        if matches!(outcome.end, BundleEnd::Complete) && outcome.report.failed == 0 {
            self.ctx.run_store.pull_settled();
        }
        outcome
    }

    /// Fetch the blob `hash` to the file `dest`, which needs no manifest.
    /// `on_progress` gets the bytes verified so far and the blob's size
    /// ([`ProgressCallback`]).
    ///
    /// The bytes gather in a store beside `dest` (`<dest>.decdn`), which a
    /// later fetch to the same `dest` resumes, as `decdn get` does, and which
    /// is removed once the blob is whole. A `dest` that already holds the blob
    /// is left as it is. Any other file there is replaced. So is a link, and the
    /// file it names stays as it is. A store that is a symbolic link, or that
    /// holds one, is refused before any node is asked.
    ///
    /// A fired `cancel` ends the fetch [`BundleEnd::Interrupted`] with its
    /// store closed, so another fetch can resume it at once. A fetch that does
    /// not stop within 40 s is dropped. A blob that lands first is
    /// [`BundleEnd::Complete`].
    pub async fn fetch_blob(
        &mut self,
        hash: [u8; 32],
        dest: &Path,
        on_progress: Option<&ProgressCallback>,
        cancel: &CancellationToken,
    ) -> BundleEnd {
        Box::pin(self.ctx.fetch_blob(hash, dest, on_progress, cancel)).await
    }

    /// Serve `reads` of the blob `hash`, at any offset, until the channel
    /// closes or `cancel` fires, and say how it ended. A read gets the first
    /// verified bytes at its offset, so it can be shorter than it asked for.
    ///
    /// Reads are answered one at a time, in order. While they follow each other
    /// the puller fetches, and pays for, up to `read_ahead` bytes past the last
    /// one (16 MiB when `None`; never under about 1 MiB), and between reads it
    /// stops there. A read elsewhere starts the read-ahead at its own offset.
    /// What was fetched stays in a store in a subdirectory of `scratch`, named
    /// by `hash`, until the call ends, which removes the subdirectory. Reading
    /// it again pays nothing and needs no node. Two calls at once for one blob
    /// need two directories. A read elsewhere in the middle of a fetch loses
    /// what is paid for and not stored yet: up to `read_ahead` bytes, paid for
    /// again if read later.
    ///
    /// A read that fails gets its error, typed as [`Self::fetch_blob`]'s is, and
    /// the next read tries again: with the credential swapped in since, or with
    /// another top-up from the wallet. One that leaves an `openPool` or `topUp`
    /// unconfirmed ends the call too ([`BundleEnd::Stopped`]), as another try
    /// could send a second one beside it. Otherwise the returned end names no
    /// read's error: it is [`BundleEnd::Complete`], or
    /// [`BundleEnd::Interrupted`] on `cancel`. Every read left unanswered, the
    /// queued ones included, has its reply dropped.
    pub async fn stream_blob(
        &mut self,
        hash: [u8; 32],
        scratch: &Path,
        read_ahead: Option<u64>,
        mut reads: tokio::sync::mpsc::Receiver<BlobRead>,
        cancel: &CancellationToken,
    ) -> BundleEnd {
        Box::pin(
            self.ctx
                .stream_blob(hash, scratch, read_ahead, &mut reads, cancel),
        )
        .await
    }

    /// Every pool replacement this puller's funding recovery steps made, in
    /// order: its manifest fetches' and its pulls' alike, and a step in a
    /// pull its caller dropped or cancelled. It also lists each tracked pool
    /// that the chain showed closed as a fetch began, with the pool that a lane
    /// adopted or opened in its place. Each closed pool may still hold
    /// a balance to reclaim once its dispute window ends. A replacement that
    /// ended a manifest fetch is in no [`BundleOutcome`].
    #[must_use]
    pub fn replacements(&self) -> Vec<PoolReplaced> {
        self.ctx.replacements()
    }

    /// Every warning for a wallet seen to hold too little USDC to top a pool
    /// up during this run, one line each, or `None` if the run saw none. The
    /// warnings are kept across pool replacements and retries.
    #[must_use]
    pub fn funding_shortfall(&self) -> Option<String> {
        let shortfalls = self.ctx.funding_shortfalls();
        (!shortfalls.is_empty()).then(|| shortfalls.join("\n"))
    }

    /// The handle that holds each `openPool` and `topUp` of the puller that no
    /// local record credits yet, and each that escrowed with no local record
    /// crediting it: the one passed to
    /// [`BundlePullerBuilder::unconfirmed_escrows`], or the puller's own.
    #[must_use]
    pub const fn unconfirmed_escrows(&self) -> &UnconfirmedEscrows {
        &self.ctx.escrows
    }

    /// The rates the run's nodes signed, nearest first: from the discovery
    /// opens this puller's fetches ran, else from the peer store. A node with neither is
    /// left out. `decdn get` prints its estimate from these before the pull
    /// starts (#2600).
    #[doc(hidden)]
    #[must_use]
    pub fn rate_hints(&self) -> Vec<crate::quote::RateHint> {
        self.ctx.rate_hints()
    }

    /// Wait for every queued peer-record and watermark write to land, and close
    /// the run's download store: once every pull settled every entry, the
    /// store and each pull's staging directory (`.decdn-partial/`) are
    /// removed, and otherwise they are kept for the next run. The store is
    /// also removed when an entry met a lost export of its blob. Call it
    /// before the process exits, after a cancelled pull too, so the next run
    /// resumes each lane from what it paid and each entry from what it
    /// fetched.
    pub async fn finish(self) {
        self.ctx.writes.settle().await;
        self.ctx.run_store.close().await;
    }
}

impl BundlePullerBuilder {
    /// The relays to hint when dialing a node. The first one rides each dial.
    pub fn relays(mut self, relays: Vec<RelayUrl>) -> Self {
        self.relays = relays;
        self
    }

    /// The namespace (ADR 002) every request carries: a node routes a cache
    /// miss to that namespace's origins. `None` is the best-effort default.
    pub const fn namespace(mut self, namespace: Option<u64>) -> Self {
        self.namespace = namespace;
        self
    }

    /// How many blobs fetch at once (at least 1; 4 by default).
    pub const fn jobs(mut self, jobs: usize) -> Self {
        self.jobs = jobs;
        self
    }

    /// How many streams one provider's lane runs at once across the whole
    /// pull (at least 1; 4 by default).
    pub const fn max_lane_streams(mut self, n: usize) -> Self {
        self.max_lane_streams = n;
        self
    }

    /// The most to pay a node per MiB, in micro-USDC, from 1 to 1000: a node
    /// whose signed price is above it is never paid. The default is
    /// [`decdn_common::config::DEFAULT_MAX_RATE_PER_MB`], and 1000 accepts any
    /// price. A blob whose every source asks for more fails with
    /// [`crate::PriceAboveLimit`]. An entry of a bundle is one of the report's
    /// failures ([`EntryFailure`]) with the text of that error.
    pub const fn max_rate_per_mb(mut self, rate: u64) -> Self {
        self.max_rate_per_mb = rate;
        self
    }

    /// The slowest source to stay with, in content bytes per second. A source
    /// that runs alone, with less than that over its last 30 s, gives its work
    /// to another source that can take it, at most once per attempt at a blob.
    /// A standby or an origin takes it only once the slow source was alone for
    /// 30 s. It keeps the work when there is none. While the pull as a whole reaches the
    /// target, this rule is off: the entries of a bundle share one link. A
    /// stream of one blob is judged alone. None by default.
    pub const fn min_throughput_bps(mut self, target: Option<NonZeroU64>) -> Self {
        self.min_throughput_bps = target;
        self
    }

    /// The largest blob one entry fetches (1 TiB by default).
    pub const fn max_blob_bytes(mut self, bytes: u64) -> Self {
        self.max_blob_bytes = bytes;
        self
    }

    /// When the pull gives up after making no progress
    /// ([`crate::StopPolicy`]): an `interactive` pull waits for its caller to
    /// cancel, and any other stops after 10 minutes. `give_up_after`
    /// overrides both. Non-interactive by default.
    pub const fn stop(mut self, interactive: bool, give_up_after: Option<Duration>) -> Self {
        self.interactive = interactive;
        self.give_up_after = give_up_after;
        self
    }

    /// Where the pull reports its progress. None by default.
    pub fn observer(mut self, observer: Arc<dyn BundleObserver>) -> Self {
        self.observer = Some(observer);
        self
    }

    /// Where the pull holds each `openPool` and `topUp` that no local record
    /// credits yet ([`UnconfirmedEscrows::pending`]), across every pass. A
    /// cancel or a fault that ends the pull can drop a receipt wait, and the
    /// transaction may still escrow. A pull that is not interrupted ends
    /// [`BundleEnd::Stopped`] on each one, and the caller keeps a clone to
    /// name what is left on [`BundleEnd::Interrupted`]. A `topUp` the handle
    /// holds also refuses every later `topUp` of the pull, across passes. The
    /// handle also holds each `openPool` and `topUp` that escrowed with no
    /// local record crediting it ([`UnconfirmedEscrows::untracked`]). It
    /// refuses every later `openPool` and `topUp`, ends every later pull on
    /// the handle [`BundleEnd::Stopped`], and is the caller's to name on
    /// [`BundleEnd::Interrupted`]. A private handle by default
    /// ([`BundlePuller::unconfirmed_escrows`]).
    pub fn unconfirmed_escrows(mut self, escrows: UnconfirmedEscrows) -> Self {
        self.escrows = escrows;
        self
    }

    /// Where every lane of the run keeps the signed messages a pull receipt
    /// holds ([`ReceiptEvidence::lanes`]). Nothing is kept by default.
    pub fn receipt_evidence(mut self, evidence: Arc<ReceiptEvidence>) -> Self {
        self.evidence = Some(evidence);
        self
    }

    /// What explains a failed fetch to the caller's user.
    #[doc(hidden)]
    pub fn fault_hints(mut self, hints: Arc<dyn FaultHints>) -> Self {
        self.hints = Some(hints);
        self
    }

    /// Build the puller: check that each RPC serves its configured chain
    /// ([`ChainConfig::verify`]), connect to the RPC endpoint and read the
    /// pool's settlement token.
    ///
    /// # Errors
    ///
    /// The price limit is not one
    /// ([`decdn_common::config::check_max_rate_per_mb`]), an RPC serves another
    /// chain, the RPC URL is malformed, the capability
    /// does not decode, the buyer store cannot read or record its lane salt (a
    /// self-owned run), or the `PaymentPool` token read fails.
    pub async fn build(self) -> anyhow::Result<BundlePuller> {
        decdn_common::config::check_max_rate_per_mb(self.max_rate_per_mb)
            .map_err(|why| anyhow::anyhow!("max_rate_per_mb: {why}"))?;
        self.chain.verify().await?;
        // The first pass pays through the first pool of the buyer's route,
        // and pays only the nodes routed to it; each later pass pays through
        // the next pool a node is routed to (ADR 005 § Payment pool routing).
        // A delegated run pays through its capability's contract only.
        let (signer, payer, deposit, route) = match self.funding {
            Funding::SelfOwned { owner, deposit } => {
                let payer = OwnedPayer::for_store(Arc::clone(&owner), self.store.as_ref())?;
                let route = PoolRoute::for_buyer(
                    &self.chain,
                    self.store.as_ref(),
                    Some(payer.owner().address()),
                )?;
                (owner, engine::RunPayer::Owned(payer), deposit, route)
            }
            Funding::Delegated { slot, pool } => {
                // A delegate owns no pool, so it funds and adopts none. Its
                // lanes sign under the slot's credential as each is built; the
                // provider below sends no transaction.
                let deposit = DepositPolicy {
                    working_deposit: U256::ZERO,
                    max_approve: false,
                    adoption: ChainAdoption::Refused,
                    open: PoolOpen::Refused,
                };
                (
                    slot.current().signer,
                    engine::RunPayer::Delegated(slot),
                    deposit,
                    PoolRoute::single(pool),
                )
            }
        };
        let self_address = signer.address();
        let deployment = *route
            .order()
            .first()
            .ok_or_else(|| anyhow::anyhow!("no payment pool configured"))?;
        let pool = self.chain.pool(deployment).cloned().ok_or_else(|| {
            anyhow::anyhow!(
                "payment pool {} is not configured",
                deployment.pool_account()
            )
        })?;
        let passes = PoolPasses::new(route);
        passes.start(deployment);
        let connect = move |pool: &PaymentPoolChain| {
            Ok(
                crate::provider::build_provider(&pool.rpc_url, pool.deployment.chain_id, &signer)?
                    .erased(),
            )
        };
        let rpc = connect(&pool)?;
        let token = PaymentPool::new(deployment.payment_pool, rpc.clone())
            .usdc()
            .call()
            .await
            .map_err(|e| anyhow::Error::new(e).context("read PaymentPool.usdc()"))?;
        let discovery = self.nodes.applied_to(self.discovery);
        let governance = &self.chain.governance;
        let ctx = engine::PullCtx {
            stream_dom: operator_registry_domain(governance.chain_id, governance.operator_registry),
            pass: engine::PassPool::new(pool, rpc, token, &self.escrows),
            parked: std::collections::HashMap::new(),
            connect: Box::new(connect),
            escrows: self.escrows,
            passes,
            connections: Connections::new(self.endpoint.clone()),
            self_address,
            endpoint: self.endpoint,
            store: self.store,
            payer,
            chain: self.chain,
            site: self.site,
            relays: self.relays,
            nodes: self.nodes,
            discovery,
            max_rate_per_mb: self.max_rate_per_mb,
            min_throughput_bps: self.min_throughput_bps,
            max_blob_bytes: self.max_blob_bytes,
            deposit,
            namespace_id: namespace_id(self.namespace),
            open_lock: tokio::sync::Mutex::new(()),
            gate: engine::JobGate::new(self.jobs.max(1)),
            lane_cap: LaneStreamCap::new(self.max_lane_streams),
            health: Arc::new(PeerHealth::default()),
            writes: OrderedWrites::default(),
            // One clock for the whole run: a stuck entry waits while another
            // lands bytes.
            stop: StopPolicy::new(
                self.interactive,
                self.give_up_after,
                Arc::new(ProgressClock::new()),
            ),
            demand: Arc::new(RunDemand::default()),
            observer: self.observer,
            hints: self.hints,
            evidence: self.evidence,
            rate_samples: std::sync::Mutex::default(),
            run_store: run_store::RunStore::default(),
        };
        Ok(BundlePuller { ctx })
    }
}

/// The namespace id (ADR 002) every paid pull in the run carries: `namespace`
/// as a big-endian `uint256`, or `NO_NAMESPACE` when it is `None`.
fn namespace_id(namespace: Option<u64>) -> [u8; 32] {
    namespace.map_or(decdn_protocol::client::NO_NAMESPACE, |n| {
        U256::from(n).to_be_bytes()
    })
}
