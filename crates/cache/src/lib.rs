//! The deCDN node's cache engine: an `iroh-blobs` store with origin
//! pull-through, range admission, and pluggable admission and eviction
//! policies.
//!
//! [`CacheEngine`] owns the store. On a cache miss it reads a configured
//! [`Origin`] by range and verifies the bytes against their BLAKE3 hash before
//! it stores or serves them. Pinned blobs, in-use holds, and the deny-sets are
//! enforced by the engine itself, whatever policy is plugged in.
//!
//! # Entry points
//!
//! | You want to | Use |
//! |---|---|
//! | Open a store | [`CacheEngine::open`] and its variants |
//! | Learn whether an origin root of a namespace holds a blob, and its proven size | [`CacheEngine::origin_presence`], [`CacheEngine::origin_namespaces_holding`], [`CacheEngine::size_proof`] |
//! | Answer the same for an unpaid request, within the root's presence-read budget | [`CacheEngine::origin_presence_for_request`] |
//! | Stream a verified sub-range from the origin, one window per draw | [`CacheEngine::origin_range_wire`] |
//! | Export a stored range as the bao wire encoding | [`CacheEngine::export_bao_range_stream`] |
//! | Admit a verified bao stream into the store | [`CacheEngine::admit_bao_stream`] |
//! | Let a paid pull fill the store, or read it back as it fills | [`CacheStore`] |
//! | Share one in-progress fill between several readers | [`FillRegistry`], [`FillSession`] |
//! | Pick an origin backend | [`FilesystemOrigin`], [`HttpOrigin`], `S3Origin` (feature `s3`), or your own [`Origin`] |
//! | Choose what to admit and what to evict | [`AdmissionPolicy`], [`EvictionPolicy`] ([ADR 040]) |
//! | Hold the store under its size ceiling | [`eviction_driver::run`] |
//! | Bound a failing origin | [`OriginBreaker`], [`RetryPolicy`] |
//!
//! # Seams
//!
//! This crate has no payment logic, so it runs on its own for local
//! development and tests. A paid node-to-node pull fills the store through
//! [`CacheStore`]: the node's pull leg pays a peer over `cdn/client/v1` and
//! the engine verifies what lands. The node's wiring layer picks the backends.
//!
//! # Features
//!
//! | Feature | Default | Builds |
//! |---|---|---|
//! | `s3` | on | `S3Origin` and the AWS SDK it links |
//!
//! With `default-features = false` the crate links no AWS SDK, so a
//! binary that only stores and serves blobs stays small.
//!
//! [ADR 040]: https://github.com/decdn/decdn/blob/main/adr/040-cache-policy.md
pub mod cache_store;
pub mod circuit_breaker;
pub mod engine;
pub mod error;
pub mod eviction_driver;
pub mod fill_session;
pub mod flights;
pub mod metrics;
pub mod origin;
mod origin_outboard;
pub mod origin_probe;
pub mod origin_range;
mod outboard_cache;
pub mod policy;
mod presence_budget;
pub mod range_pull;
pub mod ranged_store;
pub mod retry;
pub mod serve_store;
mod size_proofs;
#[cfg(any(test, feature = "test-util"))]
pub mod test_util;

pub use cache_store::{CacheStore, OnAdmitted, OnStored};
pub use circuit_breaker::{
    Admission, BreakerState, Clock, ManualClock, OriginBreaker, OriginOutcome, SystemClock,
};
/// Bao chunk-group granularity (16 KiB, ADR 038), re-exported because it is a
/// *billing-visible* property of [`CacheEngine::export_bao_range_stream`]: the
/// export snaps a requested range out to the enclosing group boundaries and the
/// serve path does not trim back, so the payer is charged for the aligned
/// superset. Any caller pricing a range before serving it must align first or it
/// under-reserves by up to two groups.
pub use decdn_bao_range::CHUNK_GROUP_BYTES;
pub use engine::{
    AdmitControl, AdmitEnd, CacheEngine, EvictionCandidates, EvictionPreview, InUse,
    OriginHeldReport, OriginPresence, OriginSwap, PresentRanges, ServeAudit,
};
pub use error::{CacheError, CacheResult, ErrorChain, OriginPullError};
pub use eviction_driver::{EvictionParams, LOW_DISK_FLOOR_BYTES, headroom_bytes};
pub use fill_session::{
    Demand, DemandSlot, DownstreamWatch, FillClaim, FillError, FillRegistry, FillSession, Frontier,
    HashOutboard, ObserverLease, SessionOutboardReader, ended_at_held_bytes_cap, ended_on_low_disk,
    is_unlanded, is_unlanded_by_siblings, unlanded,
};
pub use flights::Flights;
/// The blob-store hash: `decdn_cache::Hash` is `iroh_blobs::Hash`, the BLAKE3
/// digest the iroh-blobs store keys on. The *config-vocabulary* hash that crosses
/// operator-facing config/admin surfaces is the distinct
/// [`decdn_config_types::Hash`]; [`to_store_hash`]/[`from_store_hash`]
/// convert between the two (both are the same 32 bytes).
pub use iroh_blobs::Hash;
pub use metrics::CacheMetrics;
pub use origin::{
    ANY_NAMESPACE, FilesystemOrigin, HttpOrigin, MAX_META_SHARD_PAGES, MetaShard, NamespaceId,
    Origin, OriginRangeFetch, OriginRangeRequest, OriginRoot,
};
#[cfg(feature = "s3")]
pub use origin::{S3Credentials, S3Origin, S3OriginConfig};
pub use origin_range::{
    MAX_CONCURRENT_OUTBOARD_OPENS, MAX_CONCURRENT_RANGE_PULLS, OriginRangeWire,
    RANGE_PULL_WINDOW_BYTES,
};
pub use policy::{
    AdmissionContext, AdmissionPolicy, AlwaysAdmit, EvictionContext, EvictionPlan, EvictionPolicy,
    FrequencyEstimator, LruEviction, Segment,
};
pub use ranged_store::NodeRangedStore;
pub use serve_store::{EncodeStream, PresentRangeWatch, ServeStore};

// Config-vocabulary types live in the `decdn-config-types` leaf crate
// (no iroh-blobs / no AWS SDK) so the publisher CLI doesn't link the
// storage stack (see `adr/appendix-binaries.md`). They are re-exported here so the
// node names its cache vocabulary from one crate. `decdn_config_types::Hash`
// is NOT re-exported as `decdn_cache::Hash` — that name stays the store
// hash above.
/// The config-vocabulary hash type (`decdn_config_types::Hash`), re-exported so
/// callers can build a [`DeniedHashes`] / [`PinnedHashes`] without taking a
/// direct dependency on the leaf crate. Distinct from [`struct@Hash`], which is
/// the iroh-blobs store hash; [`to_store_hash`] and [`from_store_hash`] convert.
pub use decdn_config_types::Hash as LeafHash;
pub use decdn_config_types::{
    Bytes, CircuitBreakerPolicy, DEFAULT_USER_AGENT, DeniedHashes, HashParseError, OriginKind,
    OriginUrl, PinDiff, PinnedHashes, RetryPolicy, parse_origin_url, redact_for_log,
};

/// Convert a config-vocabulary [`decdn_config_types::Hash`] into the
/// blob-store [`struct@Hash`]. Both are 32-byte BLAKE3 digests; this is a pure
/// byte-for-byte reinterpretation. Used at the node's
/// admin boundary where `parse_hash_arg` yields the config-vocabulary
/// hash that must then index the store.
#[must_use]
pub const fn to_store_hash(h: decdn_config_types::Hash) -> Hash {
    Hash::from_bytes(h.to_bytes())
}

/// Convert a blob-store [`struct@Hash`] into a config-vocabulary
/// [`decdn_config_types::Hash`].
#[must_use]
#[allow(clippy::missing_const_for_fn)] // iroh_blobs::Hash::as_bytes is not const
pub fn from_store_hash(h: Hash) -> decdn_config_types::Hash {
    decdn_config_types::Hash::from_bytes(*h.as_bytes())
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // tests
mod hash_bridge_tests;
