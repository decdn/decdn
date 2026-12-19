//! Origin backends: the source of truth a node falls back to on a cache miss.
//!
//! [`Origin`] is the seam. Three concrete implementations ship:
//! `HttpOrigin` (generic HTTP/S), `FilesystemOrigin` (local disk), and
//! `S3Origin` (S3-compatible object stores: AWS S3, R2, B2, `MinIO`). The
//! `s3` feature, on by default, builds `S3Origin` and links the AWS SDK.
//!
//! An origin serves each blob from the publisher's own paths. One
//! `.decdn/{hh}/{H}.meta` object per hash, which `decdn origin index`
//! writes, holds the blob's size proof, the source paths that hold its bytes
//! and its pre-order bao outboard ([`decdn_bao_range::MetaHeader`]). A node
//! reads an origin only by key: one bounded prefix read of the `.meta`
//! answers presence and size, and ranged reads of the outboard behind the
//! header and of a source path answer ranges. A missing or broken object
//! is an ordinary origin fault.

pub mod fs;
pub mod http;
pub(crate) mod io_runtime;
#[cfg(test)]
mod log_capture;
#[cfg(feature = "s3")]
pub mod s3;

use std::collections::HashSet;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use bytes::Bytes;
use iroh_blobs::Hash;

pub use fs::FilesystemOrigin;
pub use http::HttpOrigin;
#[cfg(feature = "s3")]
pub use s3::{S3Credentials, S3Origin, S3OriginConfig};
// Re-exported from the `decdn-config-types` leaf crate so
// `decdn_cache::origin::*` paths and the `Origin` trait's `kind()` return
// type stay identical to the top-level `decdn_cache::*` re-exports.
pub use decdn_config_types::{
    DEFAULT_USER_AGENT, OriginKind, OriginUrl, parse_origin_url, redact_for_log,
};

use crate::error::OriginPullError;

/// A namespace id: a big-endian `uint256`, as a `StreamRequest` carries it.
pub type NamespaceId = [u8; 32];

/// The zero namespace: content requested with no namespace. A miss in it
/// tries every origin root.
pub const ANY_NAMESPACE: NamespaceId = [0; 32];

/// One configured origin root and the namespaces its operator serves from
/// it.
///
/// A miss in a non-zero namespace tries only the roots whose `namespaces`
/// list it; a miss in [`ANY_NAMESPACE`] tries every root. The engine tries
/// roots in the order they are configured.
#[derive(Debug, Clone)]
pub struct OriginRoot {
    /// The backend that serves the root.
    pub origin: Arc<dyn Origin>,
    /// The namespaces a miss reaches this root in.
    pub namespaces: Vec<NamespaceId>,
}

impl OriginRoot {
    /// Whether a miss in `ns` tries this root.
    #[must_use]
    pub fn routes(&self, ns: &NamespaceId) -> bool {
        *ns == ANY_NAMESPACE || self.namespaces.contains(ns)
    }
}

/// Result of an [`Origin::read_range`] call ([ADR 037 §Origin-tier
/// pull-through](https://github.com/decdn/decdn/blob/main/adr/037-regional-proxy-warming.md), #823).
///
/// A range-scoped origin pull reads the requested byte span of a source path
/// in windows of at most [`crate::RANGE_PULL_WINDOW_BYTES`], and the outboard
/// behind the blob's `.meta` header page by page, as the encode needs its
/// nodes. It verifies both against the root `H` before any byte is imported
/// or served, so its memory and origin egress follow the span rather than
/// the blob (#2065, #3207). The verifier is the
/// engine: one [`bao_tree::io::fsm::encode_ranges_validated`] pass on the
/// [`crate::CacheEngine::origin_range_wire`] path.
pub enum OriginRangeFetch {
    /// The origin served the requested byte span. `data` covers exactly
    /// `[req.fetch_start, req.fetch_end)` and is untrusted until the engine
    /// verifies it against `H`.
    Ranged {
        /// The span's bytes, exactly `req.len()` long.
        data: Bytes,
    },
    /// The origin reported the object does not exist.
    NotFound,
}

impl std::fmt::Debug for OriginRangeFetch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Ranged { data } => f
                .debug_struct("Ranged")
                .field("data_len", &data.len())
                .finish(),
            Self::NotFound => f.write_str("NotFound"),
        }
    }
}

/// The byte span an [`Origin::read_range`] call must read, passed from the
/// engine to the adapter. This is the produced-by-engine half of the range
/// pull; the verify-against-root half lives in [`crate::range_pull`] and
/// [`crate::origin_range`].
#[derive(Debug, Clone, Copy)]
pub struct OriginRangeRequest {
    /// First byte of the span to read (inclusive).
    pub fetch_start: u64,
    /// One past the last byte of the span to read (exclusive). The adapter
    /// issues an inclusive-end `Range`/`GetObject` read of
    /// `[fetch_start, fetch_end)`.
    pub fetch_end: u64,
}

impl OriginRangeRequest {
    /// Number of bytes to read (`fetch_end - fetch_start`). Saturating so a
    /// mis-constructed request can never underflow; the engine always builds
    /// these with `fetch_end >= fetch_start`.
    #[must_use]
    pub const fn len(&self) -> u64 {
        self.fetch_end.saturating_sub(self.fetch_start)
    }

    /// Is the requested span empty? True for a zero-length blob and for the
    /// empty outboard of a blob of one chunk group.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.fetch_end <= self.fetch_start
    }
}

/// The most pages of a shard an [`Origin::list_meta_shard`] call reads. With
/// 1000 keys a page and 256 shards it covers a root of about two million
/// blobs, and it bounds what one listing costs and holds in memory.
pub const MAX_META_SHARD_PAGES: u32 = 8;

/// One listing of a `.decdn/{hh}/` shard: every hash whose `.meta` object the
/// shard holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetaShard {
    /// The listed hashes.
    pub hashes: HashSet<Hash>,
    /// How many list requests the listing took, at least 1.
    pub pages: u32,
}

/// An origin backend: a store of objects under `/`-separated keys relative
/// to its root.
///
/// The origin is **not** responsible for verifying the hash: the cache
/// engine does that before any byte is imported or served. Returning the
/// wrong bytes is a detectable protocol violation, not a security breach: no
/// data is trusted until it matches the content address.
///
/// ## Error classification
///
/// Adapters return [`OriginPullError::Transient`] for failures that can be
/// retried (HTTP 5xx/408/429, transient I/O), and
/// [`OriginPullError::Permanent`] for failures that won't be cured by
/// retrying (HTTP 4xx other than 404, an object shorter than the requested
/// span, a key that escapes the root, permission denied). A missing object
/// is *not* an error: each read answers its own absence. The HTTP adapter
/// reads a 403 on a ranged read as a missing object, because an origin in
/// front of a bucket without list permission answers 403 for a missing key.
/// On the prefix read, which answers presence, a 403 is a permanent fault.
pub trait Origin: std::fmt::Debug + Send + Sync + 'static {
    /// Read the first `min(max, object_len)` bytes of the object at `key`.
    ///
    /// `key` is a `/`-separated path relative to the origin root: a
    /// publisher's own source path or a `.decdn/{hh}/{H}.meta` key
    /// ([`decdn_bao_range::meta_key`]). `Ok(None)` means no such object. An
    /// object shorter than `max` comes back whole. The bytes are
    /// **untrusted**: a `.meta` header is verified against its hash by the
    /// caller. A key that escapes the root, a refused object or a transport
    /// fault surfaces as [`OriginPullError`]; the HTTP adapter faults a 403
    /// here as [`OriginPullError::Permanent`], because a `.meta` read is the
    /// presence answer.
    fn read_prefix(
        &self,
        key: &str,
        max: u64,
    ) -> Pin<Box<dyn Future<Output = Result<Option<Bytes>, OriginPullError>> + Send + '_>>;

    /// Read exactly `[req.fetch_start, req.fetch_end)` of the object at
    /// `key` (a `/`-separated path relative to the origin root). The engine
    /// reads the outboard behind a `.meta` header this way, and a source
    /// path in windows of at most [`crate::RANGE_PULL_WINDOW_BYTES`].
    ///
    /// An object shorter than the span is [`OriginPullError::Permanent`], as
    /// is a response that is not exactly the span. A missing object is
    /// [`OriginRangeFetch::NotFound`]; the HTTP adapter reads a 403 as
    /// missing. The returned `data` is **untrusted** until the engine
    /// verifies it against the root hash.
    fn read_range(
        &self,
        key: &str,
        req: OriginRangeRequest,
    ) -> Pin<Box<dyn Future<Output = Result<OriginRangeFetch, OriginPullError>> + Send + '_>>;

    /// Enumerate the hashes whose `.decdn/{hh}/{H}.meta` object this origin
    /// holds, so a node can advertise them (open answers, DHT announce)
    /// *before* any pull-through (#1130).
    ///
    /// The default returns an empty list. Only an *enumerable* backend
    /// overrides it: the local filesystem, whose `.decdn` directory listing
    /// is the hash set. HTTP has no listing endpoint, and an S3 bucket is
    /// deliberately not walked whole (its listing is unbounded), so remote origins are advertised via the operator's
    /// `pinned_hashes` instead of this method.
    ///
    /// Enumeration is *presence-only* (trust model): it reads file names,
    /// never contents. Callers verify served bytes against the content
    /// address at serve time, and a wrong or corrupt object is the
    /// publisher's error (it only hurts the publisher: an
    /// announced-but-unservable hash costs bandwidth and local reputation,
    /// nothing more).
    fn enumerate(
        &self,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<Hash>, OriginPullError>> + Send + '_>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    /// List the `.meta` objects of one shard: the hashes whose first byte is
    /// `shard`, under `.decdn/{shard:02x}/`.
    ///
    /// `Ok(None)` means the backend cannot answer: it has no listing (the
    /// default, which HTTP keeps), or the shard is longer than
    /// [`MAX_META_SHARD_PAGES`] pages. It never means an empty shard.
    ///
    /// The engine asks only when a flood of unseen hashes has spent the
    /// root's presence-read budget, to tell the published hashes from the
    /// rest. Only S3 overrides it: a filesystem read is free, so that root
    /// has no budget to spend.
    fn list_meta_shard(
        &self,
        _shard: u8,
    ) -> Pin<Box<dyn Future<Output = Result<Option<MetaShard>, OriginPullError>> + Send + '_>> {
        Box::pin(async { Ok(None) })
    }

    /// Tag identifying the backend type. Surfaced through
    /// [`crate::EvictionPreview::origin_kinds`] so admin dry-run callers
    /// can estimate origin egress cost (#439): `Filesystem` is a local
    /// read; `Http` may bill metered bandwidth.
    fn kind(&self) -> OriginKind;
}
