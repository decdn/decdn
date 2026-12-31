//! Cache engine: local iroh-blobs store fronted by an [`Origin`](crate::origin::Origin) for misses.

use std::collections::{HashMap, HashSet};
use std::fs::OpenOptions;
use std::io::Write;
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError, Weak};
use std::time::{Duration, Instant};

use arc_swap::ArcSwap;
use bao_tree::ChunkRanges;
use bao_tree::io::BaoContentItem;
use bao_tree::io::fsm::{ResponseDecoder, ResponseDecoderNext};
use bytes::{Bytes, BytesMut};
use dashmap::DashMap;
use futures_util::StreamExt;
use iroh_blobs::api::blobs::EncodedItem;
use iroh_blobs::store::fs::FsStore;
use iroh_blobs::store::fs::options::Options as FsStoreOptions;
use iroh_blobs::store::{GcConfig, ProtectOutcome};
use iroh_blobs::{Hash, HashAndFormat};
use iroh_io::AsyncStreamReader;
use tokio::sync::broadcast;

use decdn_config_types::{CircuitBreakerPolicy, DeniedHashes, PinDiff, PinnedHashes, RetryPolicy};

use crate::circuit_breaker::{Clock, OriginBreaker, SystemClock};
use crate::error::{CacheError, CacheResult};
use crate::fill_session::{FillClaim, FillRegistry, FillSession};
use crate::flights::Flights;
use crate::metrics::CacheMetrics;
#[cfg(test)]
use crate::origin::Origin;
use crate::origin::{ANY_NAMESPACE, NamespaceId, OriginKind, OriginRoot};
use crate::origin_outboard::{OriginOutboard, OutboardFault, OutboardSource, SparseOutboard};
use crate::origin_probe::{MemoAnswer, OriginProbeMemo, OriginProbePolicy, Presence};
use crate::origin_range::{
    MAX_CONCURRENT_OUTBOARD_OPENS, MAX_CONCURRENT_RANGE_PULLS, OriginRangeCursor, OriginRangeWire,
    OriginReadBudget, RANGE_PULL_PERMIT_WARN_AFTER,
};
use crate::outboard_cache::{
    OUTBOARD_CACHE_BYTES, OUTBOARD_CACHE_ENTRIES, OUTBOARD_PAGE_BYTES, OutboardCache,
};
use crate::presence_budget::{Listed, PresenceBudget};
use crate::range_pull::{AlignedRange, align_range_clamped};
use crate::retry::{Deadline, ReadFailure, ReadGuard};
use crate::size_proofs::{SIZE_PROOF_ENTRIES, SizeProofMemo};
use crate::{from_store_hash, to_store_hash};

/// Rescan slot: no pass running, and none requested.
const RESCAN_IDLE: u8 = 0;
/// A pass owns the slot; nothing queued behind it.
const RESCAN_RUNNING: u8 = 1;
/// A pass owns the slot and a further pass is queued behind it.
const RESCAN_QUEUED: u8 = 2;

/// Releases the rescan slot if a pass leaves without a clean release CAS —
/// today, only by panicking. Without it the slot stays claimed and every later
/// rescan returns immediately, so the announce set freezes at whatever the
/// panicking pass had last published.
struct RescanSlotGuard<'a> {
    slot: &'a AtomicU8,
    armed: bool,
}

impl Drop for RescanSlotGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.slot.store(RESCAN_IDLE, Ordering::Release);
        }
    }
}

/// Per-candidate ceiling for an origin rescan's existence probes.
///
/// Deliberately not `cache.origin_probe_timeout_ms`: that knob is sized so a
/// slow origin cannot stall the probe serve path, and a rescan is a bulk walk
/// with nothing waiting on it. Borrowing the tighter budget would classify a
/// merely slow origin as faulting on every candidate, which on a cold boot —
/// where nothing can be carried forward — leaves the announce set empty for the
/// process lifetime.
const RESCAN_PROBE_TIMEOUT: Duration = Duration::from_secs(30);

/// How far before [`CacheEngine::open`] the open-time recency seed sits.
///
/// Every blob the open-time store walk finds enters `access_times` at
/// `open - COLD_SEED_AGE`. Every access after open records `Instant::now()`,
/// which is later. So both eviction policies see an unaccessed pre-open blob as
/// older than anything touched since open: [`crate::policy::LruEviction`]
/// releases it first, and [`crate::policy::TinyLfuEviction`] releases it first
/// among blobs of equal frequency. The pre-open blobs tie on recency, and both
/// policies break that tie largest first.
const COLD_SEED_AGE: Duration = Duration::from_secs(1);

/// The origin-held index and what the rescan that built it could not resolve.
///
/// One `ArcSwap` payload rather than an index plus separate counters: a reader
/// that saw a fault-truncated index alongside a later rescan's zero fault count
/// would report a short announce set as healthy, which is the failure the counts
/// exist to expose. Published together, read together.
#[derive(Debug, Default)]
struct OriginHeldIndex {
    /// Hash -> total byte size, for everything a configured origin can serve.
    held: HashMap<Hash, u64>,
    /// Candidates whose size probe faulted rather than answering. Each either
    /// kept a size carried from the previous index or is missing from `held`.
    probe_faults: u64,
    /// Origins whose `enumerate` failed. Their listings contributed nothing to
    /// this pass, so every hash discoverable only through one of them is absent
    /// from `held` — with no per-hash fault to count, since none was probed.
    enumerate_failures: u64,
}

/// What one [`CacheEngine::rescan_origins`] probe pass resolved.
#[derive(Debug, Default)]
struct RescanResolution {
    /// The rebuilt index: hash -> total byte size.
    held: HashMap<Hash, u64>,
    /// Candidates whose probe faulted rather than answering.
    faults: u64,
    /// Faulted candidates that kept an entry from the previous index. Always
    /// `<= faults`, hence the same width.
    carried: u64,
    /// Listed candidates whose `.meta` every root answered as missing: the
    /// object was removed between the listing and the read.
    unpublished: u64,
}

/// One origin root's `.meta` header for a hash: parsed, with its size proof
/// verified against the hash.
#[derive(Debug)]
struct RootMeta {
    /// The header: size, size proof and sources.
    header: decdn_bao_range::MetaHeader,
    /// Where the outboard starts in the `.meta` object.
    header_len: u64,
    /// The `.meta` object's key.
    key: String,
}

/// What one origin root answered for a hash's `.meta` object.
#[derive(Debug, Clone)]
enum RootRead {
    /// The root holds a `.meta` that parses and whose proof verifies.
    Present(Arc<RootMeta>),
    /// The root holds no `.meta` for the hash.
    Absent,
    /// The read failed, or the object does not parse or verify, or a range
    /// read of the root failed after a present answer.
    Fault {
        /// Whether a later read might answer: a retry-eligible error.
        transient: bool,
        /// The error, with its cause chain.
        cause: String,
    },
}

impl MemoAnswer for RootRead {
    fn class(&self) -> Presence {
        match self {
            Self::Present(meta) => Presence::Present(meta.header.size),
            Self::Absent => Presence::Absent,
            Self::Fault { .. } => Presence::Fault,
        }
    }
}

/// One hash an origin rescan resolves.
#[derive(Debug, Clone, Copy)]
struct RescanCandidate {
    hash: Hash,
    /// Whether an origin's listing named the hash, as opposed to only the pin
    /// set.
    listed: bool,
}

/// One walk of the origin chain by [`CacheEngine::probe_origin_chain`].
#[derive(Debug)]
struct ChainProbe {
    /// What the walk found.
    presence: OriginPresence,
    /// For a `Fault`, whether the fault is worth waiting out: at least one
    /// origin failed with a retry-eligible error, or the walk overran its
    /// ceiling. `false` for any other presence.
    transient: bool,
    /// For a `Fault`, one per-origin error with its cause chain — the first
    /// non-transient one when the walk met one (the operator-actionable cause,
    /// which a later origin's transient fault must not shadow), else the last —
    /// or the ceiling the walk overran. `None` for any other presence.
    cause: Option<String>,
    /// For a `Present(size)`, the verified proof that the blob is `size`
    /// bytes long. `None` for any other presence.
    proof: Option<Bytes>,
}

impl ChainProbe {
    /// The outcome of a walk that no root answered `Present`: `OverBudget` when
    /// a root refused for want of budget, else `Fault` when a root gave a
    /// `cause`, else `Absent`.
    const fn without_presence(cause: Option<String>, transient: bool, over_budget: bool) -> Self {
        let presence = if over_budget {
            OriginPresence::OverBudget
        } else if cause.is_some() {
            OriginPresence::Fault
        } else {
            OriginPresence::Absent
        };
        Self {
            presence,
            transient,
            cause,
            proof: None,
        }
    }
}

/// What a walk of the origin chain is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WalkFor {
    /// A rescan: it reads every root live and leaves the memo alone.
    Rescan,
    /// The node's own need, for content it already knows: it reads and writes
    /// the memo.
    Node,
    /// An unpaid request from the network: as [`Self::Node`], and a live read
    /// of a remote root spends that root's [`PresenceBudget`].
    Request,
}

impl WalkFor {
    /// Whether the walk reads and writes the per-root header memo.
    fn memoises(self) -> bool {
        self != Self::Rescan
    }
}

/// Whether a request's walk reads one root live
/// ([`CacheEngine::unproven_read`]).
#[derive(Debug, Clone, Copy)]
struct UnprovenRead {
    verdict: UnprovenVerdict,
    /// Whether the verdict waited for a listing, which took walk time. One
    /// that already stood took none.
    waited: bool,
}

/// What to do at one root for a request's hash.
#[derive(Debug, Clone, Copy)]
enum UnprovenVerdict {
    /// Read the hash's `.meta`.
    Read,
    /// The root's listing does not name the hash.
    Absent,
    /// The budget for the read is spent, and the root may hold the hash.
    Refuse,
}

/// The origin-held announce set plus what the rescan behind it could not
/// resolve, read as one consistent view — see
/// [`CacheEngine::origin_held_snapshot`].
#[derive(Debug, Default)]
pub struct OriginHeldReport {
    /// Hashes a configured origin can serve, minus anything currently refused.
    pub hashes: HashSet<Hash>,
    /// Size probes that faulted on the rescan that built this set.
    pub probe_faults: u64,
    /// Origins whose listing failed on that rescan, contributing nothing.
    pub enumerate_failures: u64,
}

/// A live origin-existence answer (#1766), distinguishing a genuine negative
/// from a backend fault ([`CacheEngine::origin_presence`]). Every variant but
/// `OverBudget`, which is never memoised, maps onto the memoised
/// `crate::origin_probe::Presence`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OriginPresence {
    /// A configured origin root holds the blob: its `.meta` header's size
    /// proof proves the total byte size it carries.
    Present(u64),
    /// No origin root the walk tried holds the blob: every one answered that
    /// it has no `.meta`, or its listing does not name the hash, or no root
    /// serves the namespace at all (a node with nothing configured genuinely
    /// holds nothing; that is not a transient condition).
    Absent,
    /// The walk could not get an authoritative answer: a transport error, a
    /// permanent fault (an HTTP 403, a symlink escape), a `.meta` that does
    /// not parse or verify, a range read that failed after a present answer,
    /// an open circuit breaker, or the walk overran
    /// `cache.origin_probe_timeout_ms`. Distinct from `Absent` on purpose: a
    /// caller that would otherwise sign an authoritative `NotFound` must not
    /// do so on a fault.
    Fault,
    /// No root answered `Present`, and at least one went unread, or its read
    /// was cut short, because a presence-read budget is spent. It outranks
    /// `Fault`. Only [`CacheEngine::origin_presence_for_request`] answers
    /// this. It says nothing about whether a root holds the hash, and a retry
    /// a moment later may be read.
    OverBudget,
}

impl From<Presence> for OriginPresence {
    fn from(presence: Presence) -> Self {
        match presence {
            Presence::Present(size) => OriginPresence::Present(size),
            Presence::Absent => OriginPresence::Absent,
            Presence::Fault => OriginPresence::Fault,
        }
    }
}

/// Identity of one origin root for as long as the engine serves it. A root
/// that [`CacheEngine::set_origins`] keeps keeps its id; a root it adds gets a
/// fresh one. Ids are never reused, so a per-root memo entry keyed by the id
/// of a removed root is never read again.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct RootId(pub(crate) u64);

/// One origin root the engine serves, with the state that follows it across
/// [`CacheEngine::set_origins`] swaps.
#[derive(Debug)]
struct LiveRoot {
    /// The root's identity, the key of its per-root memo and cache entries.
    id: RootId,
    /// The backend and the namespaces a miss reaches it in.
    root: OriginRoot,
    /// The circuit breaker of the reads a fill makes of the root: the
    /// `.meta` header, outboard and data of a range (#963).
    breaker: Arc<OriginBreaker>,
    /// The circuit breaker of the presence and rescan reads of the root.
    /// Anyone can cause a presence read for free, so its failures never stop
    /// the reads of a paid fill.
    presence_breaker: Arc<OriginBreaker>,
    /// What unpaid requests may still read of the root, and the listings that
    /// answer them past that.
    budget: Arc<PresenceBudget>,
}

impl LiveRoot {
    /// A root new to the engine, with both breakers closed.
    fn new(
        id: RootId,
        root: OriginRoot,
        policy: CircuitBreakerPolicy,
        clock: &Arc<dyn Clock>,
        metrics: Option<&Arc<CacheMetrics>>,
    ) -> Self {
        let budget = Arc::new(PresenceBudget::new(root.origin.kind(), metrics.cloned()));
        let breaker = || {
            Arc::new(OriginBreaker::new(
                policy,
                Arc::clone(clock),
                metrics.cloned(),
            ))
        };
        Self {
            id,
            root,
            breaker: breaker(),
            presence_breaker: breaker(),
            budget,
        }
    }
}

/// What one [`CacheEngine::set_origins`] call changed, counted in roots.
#[must_use]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OriginSwap {
    /// Roots whose backend the engine already served. Each keeps its id,
    /// circuit breakers, presence-read budget and memoised headers.
    pub kept: usize,
    /// Roots whose backend is new to the engine.
    pub added: usize,
    /// Roots the engine served before the swap and does not serve after it.
    pub removed: usize,
}

/// Engine bundling a filesystem-backed iroh-blobs store with an optional
/// origin backend. Lookups hit the store first; on miss and when an origin is
/// configured, bytes are pulled and BLAKE3-verified before they are stored or
/// served. [`Self::admit_bao`] commits only a verified sub-range.
#[derive(Debug, Clone)]
pub struct CacheEngine {
    inner: Arc<Inner>,
}

#[derive(Debug)]
struct Inner {
    store: FsStore,
    /// Ordered list of origin roots consulted on cache misses (#284), each
    /// with the namespaces it serves. Empty vec => no origin configured:
    /// every origin presence read answers `Absent`. A miss in a namespace
    /// tries, in operator-supplied order, the roots that list it (every root
    /// for [`ANY_NAMESPACE`]); the next root is consulted on `NotFound`, a
    /// permanent error, or retry-budget exhaustion.
    ///
    /// Each root carries two circuit breakers (#963), one for the reads of a
    /// fill ([`CacheEngine::read_guard`]) and one for its presence reads: a
    /// sustained outage on one backend fast-fails its reads without burning
    /// retry/backoff, while the chain still advances to the next root.
    ///
    /// [`CacheEngine::set_origins`] swaps the list whole. Every walk loads
    /// one snapshot and reads only it, so a walk never sees half a swap, and
    /// a fill in progress keeps the backend and breakers it opened with.
    origins: ArcSwap<Vec<Arc<LiveRoot>>>,
    /// Serialises [`CacheEngine::set_origins`] calls, each a read of
    /// `origins` followed by a store of the list built from it.
    origins_swap: Mutex<()>,
    /// The source of fresh [`RootId`]s.
    next_root_id: AtomicU64,
    /// The policy every root's circuit breaker runs under.
    breaker_policy: CircuitBreakerPolicy,
    /// The clock every root's circuit breaker reads.
    breaker_clock: Arc<dyn Clock>,
    max_blob_bytes: u64,
    /// Per-hash recency for eviction ordering: the instant of the last access,
    /// or the open-time seed.
    ///
    /// Holds every blob the open-time store walk finds, seeded at
    /// [`Inner::cold_seed_at`], plus every access since open at the instant of
    /// that access. The seed makes a
    /// blob from before a restart an eviction candidate without traffic.
    ///
    /// Sharded. A serve completion's [`CacheEngine::record_access`] takes one
    /// shard's lock, so its cost is independent of the cached-blob count and it
    /// never queues behind a full-map scan. The scans — `eviction_candidates`
    /// and `access_times_snapshot` — walk shard by shard and hold one shard at a
    /// time, so a completion contends only when it lands on the shard the scan
    /// is inside at that moment.
    ///
    /// A scan therefore reads a shard-by-shard view rather than one instant: a
    /// record that lands while the walk is in progress may or may not appear in
    /// its result. Recency is advisory input to eviction ordering, and a hash
    /// missed by one sweep is seen by the next.
    access_times: DashMap<Hash, Instant>,
    /// The single instant the open-time seed writes into `access_times`
    /// ([`COLD_SEED_AGE`] before open). An entry that still holds this value has
    /// had no access since open, so [`CacheEngine::last_accessed`] reports none
    /// for it.
    cold_seed_at: Instant,
    /// Hashes whose `decdn-partial-` protecting tag this process has already
    /// written and not observed dropped. A partial's protection only needs the
    /// tag to EXIST, and the name is deterministic per hash, so re-admitting more
    /// ranges of the same blob need not re-issue the store write — one fill can
    /// admit hundreds of ranges. [`CacheEngine::protect_partial`] short-circuits on
    /// a present entry; [`CacheEngine::drop_named_tags_for`] removes the entry
    /// before deleting the tag, so the next admit re-protects. Lock-free
    /// (`DashMap`) so it never serializes the admit hot path. Starts empty each
    /// process, so the first admit after restart harmlessly re-sets the tag once.
    partial_protected: DashMap<Hash, ()>,
    /// Present-byte count of each partial blob, shared by
    /// [`CacheEngine::size_snapshot`] and the GC callback's walk. See
    /// [`PARTIAL_SIZE_TTL`] for why the walks do not re-observe every
    /// partial every time.
    partial_sizes: Arc<PartialSizeMemo>,
    /// Operator-pinned blob hashes (#276). Pinned hashes are excluded from
    /// the eviction-candidates snapshot and therefore survive any LRU
    /// pressure. Held in [`ArcSwap`] so SIGHUP reloads can swap in a new
    /// set atomically without rebuilding the engine — the pattern mirrors
    /// the `Arc<AtomicU64>` used for `payment.rate_per_mb` (commit
    /// 166ae41); pinning sets aren't `Copy`, so `ArcSwap` is the
    /// non-blocking equivalent for `HashSet<Hash>`.
    ///
    /// Pinning interacts with the `evicted` field in one direction only:
    /// pinning prevents *LRU* eviction (issue #276) but does not protect
    /// against an explicit operator [`CacheEngine::evict`] (#279) — an
    /// operator running a DMCA takedown on a pinned hash gets the
    /// takedown, full stop. The pin just keeps the hash off the LRU
    /// candidate list.
    pinned: ArcSwap<HashSet<Hash>>,
    /// Origin-held discovery index (#1130): hashes this node can serve from a
    /// configured origin *before* any pull-through, each mapped to its total
    /// byte size. Rebuilt wholesale by [`CacheEngine::rescan_origins`] (fs
    /// directory enumeration ∪ present operator pins) and swapped atomically,
    /// mirroring `pinned`. The serve path and DHT-announce read it so cold origin
    /// content is discoverable on the first request rather than only after a
    /// warm pulls it into the store. Never includes refused/denied hashes.
    origin_held: ArcSwap<OriginHeldIndex>,
    /// Single-flight slot for [`CacheEngine::rescan_origins`], with one queued
    /// rerun. See `RESCAN_IDLE` / `RESCAN_RUNNING` / `RESCAN_QUEUED`.
    ///
    /// A rescan reads the current index (to carry a faulted candidate forward),
    /// probes every candidate, and only then publishes — a read-modify-write
    /// spanning the whole walk. Both production triggers fire detached, and a
    /// walk gets slower exactly when the origin is faulting, so overlapping
    /// passes would let the slower one publish a payload derived from a
    /// pre-empted index and drop whatever the fresher pass found.
    ///
    /// Excluding is not enough on its own: queueing every trigger behind a lock
    /// would pile up one waiter per tick for as long as a walk outruns the
    /// cadence, then run that backlog of obsolete passes back to back. The slot
    /// collapses any number of triggers into a single rerun, which is all a
    /// rerun can be worth — the next pass re-derives everything from scratch.
    rescan_slot: AtomicU8,
    /// Live-origin presence memo (#1130 pt3), keyed by hash and namespace.
    /// The `origin_held` index only covers fs enumeration ∪ pins (http/s3 do
    /// not list), so a non-pinned bucket object is absent from it.
    /// [`CacheEngine::origin_presence`] reads each routed root's `.meta`
    /// header for such hashes and memoises the answer here (positive AND
    /// negative AND fault) under the `cache.origin_probe_*` TTLs, so a probe
    /// flood costs at most one origin round-trip per key per TTL window
    /// rather than one per probe. Restart-configured; swapped in wholesale by
    /// [`CacheEngine::set_origin_probe_config`] at bring-up. Cleared by any
    /// [`CacheEngine::set_origins`] that changes the routing, and a walk over
    /// a snapshot that a swap replaced memoises nothing.
    origin_probe_memo: Mutex<OriginProbeMemo<(Hash, NamespaceId)>>,
    /// Each origin root's answer for a hash's `.meta`, keyed by hash and
    /// [`RootId`], under the same policy as `origin_probe_memo`. A present
    /// answer keeps the parsed header, so a range open after a presence answer
    /// reads no `.meta` prefix again, and walks in several namespaces read a
    /// root once. A range read that fails after a present answer replaces the
    /// root's entry with a fault ([`CacheEngine::origin_range_wire`]).
    /// [`CacheEngine::set_origins`] drops the entries of each root it removes.
    root_meta_memo: Mutex<OriginProbeMemo<(Hash, RootId), RootRead>>,
    /// Hashes this node refuses to serve, announce, or acquire because the
    /// operator's own `[content] denied_hashes` names them, and which a later
    /// config reload can UN-refuse (ADR 011 § Local Denylist). The governance
    /// half lives in [`Self::chain_denied`].
    ///
    /// Distinct from [`Self::evicted`] on exactly one axis: reversibility.
    /// Eviction is a durable, sticky operator act recorded in `evicted.log`;
    /// this set is a live policy view swapped wholesale from the current
    /// denylist. A wrongful takedown must be reversible without editing a log
    /// file and restarting, and ADR 011 § One-hour removal orders puts this
    /// mechanism on a statutory clock in both directions.
    ///
    /// It lives HERE rather than beside the origin deny-set in `decdn-node`
    /// because "will this node serve/announce/acquire `hash`" has four
    /// consumers — the serve path, the DHT republisher, the fill paths, and the
    /// per-MB in-flight re-check that terminates a stream already running when
    /// a takedown lands — and the ADR requires one answer for all of them. Keeping it next to `evicted` is what lets
    /// [`CacheEngine::refuses`] be the single predicate they all call, so the
    /// next consumer inherits the check instead of forgetting it. The in-flight
    /// one is exactly that: it was added later and needed no wiring of its own.
    denied: ArcSwap<HashSet<Hash>>,
    /// Deny tags ([`decdn_protocol::deny_tag()`]) listed by the regional notice
    /// lists this node follows: the blacklist watcher's live projection of
    /// `ContentBlacklist`. A hash is refused when its tag is in the set. Kept in
    /// its own slot beside [`Self::denied`] because the two have independent
    /// lifecycles: a config reload calling [`CacheEngine::set_denied`] must not
    /// clobber what the chain watcher learned (nor the reverse).
    ///
    /// Membership is not all that stops the serving: the watcher also
    /// [`CacheEngine::evict`]s every held hash whose tag is listed, which is
    /// sticky and durable. What this set adds is the *reason*, and the reason
    /// picks the refusal reason the node meters: a denied hash rather than
    /// `Withdrawn`, the reason the eviction arm reports without this slot. On
    /// the wire every one of these refusals is `Declined`, so a regional notice
    /// and this operator's own denylist stay indistinguishable (ADR 011
    /// §`StreamRequest` Response).
    ///
    /// It is also the earlier of the two gates: the watcher swaps the tag set
    /// in *before* it evicts, so a takedown whose durable eviction fails still
    /// stops serving on the same tick rather than waiting for the retry.
    chain_denied: ArcSwap<HashSet<[u8; 32]>>,
    /// Hashes the operator has explicitly evicted via [`CacheEngine::evict`]
    /// (issue #279). Membership is honored by [`CacheEngine::has`] and
    /// [`CacheEngine::refuses`] so an evicted blob is not served, even though
    /// the underlying iroh-blobs store may still hold the bytes —
    /// `Blobs::delete` is `pub(crate)` in iroh-blobs and reserved for the
    /// GC task. [`CacheEngine::evict`] deletes the blob's protecting named
    /// tag(s) (#860), so reclaim of disk bytes then happens on the next
    /// iroh-blobs GC sweep, configured via `cache.gc_interval_sec` (#518).
    /// Reclaim is therefore best-effort: it requires GC to be enabled *and*
    /// the tag deletion to have succeeded — a failed delete leaves the bytes
    /// GC-protected and is surfaced via `tag_drop_failures` (serving is
    /// blocked regardless). On-demand (synchronous) reclamation is tracked
    /// under #520, blocked on upstream exposing the sweep API.
    ///
    /// Persisted alongside the iroh-blobs store at `<cache_dir>/evicted.log`
    /// on every successful [`CacheEngine::evict`] call so DMCA takedowns and
    /// other operator evicts survive a process restart — an
    /// in-memory-only set would silently let evicted content resume serving
    /// after `decdn run` is restarted, which is exactly the failure mode
    /// #279 needs to prevent.
    ///
    /// Append-only, so the serve-path membership check in
    /// [`CacheEngine::is_evicted`] is a lock-free load (#1789 item 5) and
    /// readers never block on the rarer writer. Unlike [`Self::denied`] and
    /// [`Self::chain_denied`], which are replaced wholesale on a config reload,
    /// this set may only grow: an operator eviction is a takedown, and a hash
    /// that stopped being served must not start again. [`MonotoneHashSet`]
    /// carries that difference.
    evicted: MonotoneHashSet,
    /// Held hashes whose own serve export failed bao validation against the
    /// content root: the stored bytes or outboard diverged after admission
    /// (disk rot or tampering). [`CacheEngine::refuses`] honors membership, so
    /// the node stops serving, announcing, and re-acquiring the hash while the
    /// corrupt entry is on disk. The quarantine drops the protecting tags, so
    /// the next GC sweep reclaims the entry. The membership lifts on the next
    /// lookup or origin rescan that finds the store no longer holds the hash
    /// (see [`CacheEngine::is_quarantined`]). A later pull-through then admits
    /// a freshly verified copy.
    ///
    /// In memory only. A restart before the sweep forgets the entry, and the
    /// next serve of the corrupt bytes trips the validation and quarantines it
    /// again. A durable record is unnecessary: the validated export aborts
    /// every serve at the first mismatching chunk group, so no buyer pays for
    /// a corrupt group in the window.
    quarantined: DashMap<Hash, ()>,
    /// Hashes a reader or a fill is using, with how many [`InUse`] guards
    /// hold each. Eviction skips them: a release under a live reader or fill
    /// lets GC sweep the entry it is using, and a write into a swept entry
    /// is lost.
    in_use: Mutex<HashMap<Hash, usize>>,
    /// Optional shared frequency signal (ADR 040). `None` for the `lru`/`always`
    /// default — the observe call is skipped, so recency-only pays nothing.
    frequency: ArcSwap<Option<Arc<dyn crate::policy::FrequencyEstimator>>>,
    /// Admission policy consulted at store-time (ADR 040). Always present —
    /// defaults to [`crate::policy::AlwaysAdmit`] (store to
    /// [`crate::policy::Segment::Main`]), so behavior is unchanged until an
    /// operator selects a different policy. `ArcSwap<Arc<dyn Trait>>` rather
    /// than `ArcSwap<dyn Trait>`: the latter needs `RefCnt: Sized`, which
    /// `arc-swap` 1.9.2 does not give a `dyn` trait object.
    admission: ArcSwap<Arc<dyn crate::policy::AdmissionPolicy>>,
    /// Generic `hash -> Segment` membership the engine tracks with no meaning
    /// attached (ADR 040 § Signals in, decisions at the sweep). Admission stores the label it chose; the eviction
    /// policy reads and moves it at the sweep. Pure in-memory metadata — the
    /// blob's normal commit tag still provides GC protection, so no tag I/O is
    /// tied to it. Only non-default (`Probation`) entries are stored; an absent
    /// hash reads back as [`crate::policy::Segment::Main`], so under the default
    /// `AlwaysAdmit` (always `Main`) the map stays empty and inert.
    segments: Mutex<HashMap<Hash, crate::policy::Segment>>,
    /// Append-only file holding lowercase-hex evicted hashes, one per line.
    /// Loaded on [`CacheEngine::open`]; appended to (with `fsync`) on every
    /// successful [`CacheEngine::evict`]. Lives at `<cache_dir>/evicted.log`.
    /// The format is intentionally trivial so operators can grep / inspect /
    /// hand-edit it during incident response; duplicate lines are tolerated
    /// (loading deduplicates via the `HashSet`).
    evicted_log_path: PathBuf,
    /// Origin pull-through retry policy (#285). Set once at construction;
    /// changes require a restart. `RetryPolicy: Copy` so the per-fetch
    /// read is a single struct copy.
    retry_policy: RetryPolicy,
    /// Optional handle to the cache-side `OpenMetrics` counters (#285).
    /// The retry loop bumps `origin_retry_exhausted` on terminal exhaustion.
    /// `None` in tests / non-metrics builds — bumps short-circuit.
    metrics: Option<Arc<CacheMetrics>>,
    /// Broadcast channel announcing successful blob commits to interested
    /// subscribers (DHT republish per ADR 022 §STORE Flow). Producers (a
    /// verified admit that completes a block, and `insert_blob`) call `send`
    /// and ignore the
    /// "no-active-receivers" error — broadcast is fire-and-forget. The
    /// channel is bounded; lagged receivers see [`broadcast::error::RecvError::Lagged`]
    /// on the next recv and decide for themselves whether to backfill —
    /// the DHT-side subscriber treats it as "force a republish sweep on
    /// the next tick", so a brief stall in the consumer doesn't lose
    /// blobs from the republish set.
    inserts_tx: broadcast::Sender<Hash>,
    /// Strong reference to the GC callback's late-bound `FsStore`
    /// handle (#518). `Some` when `gc_interval > 0` was passed to
    /// [`CacheEngine::open_full`], `None` when GC is disabled.
    ///
    /// **Why this lives here:** iroh-blobs spawns its GC loop on its
    /// internal runtime when `Options.gc` is set. The loop's cb captures
    /// a [`Weak<OnceLock<FsStore>>`] rather than a strong `Arc`, so the
    /// cb itself contributes no strong refcount to the iroh-blobs
    /// `FsStore` handle. When this `Inner` drops, the strong `Arc` here
    /// drops with it; subsequent cb fires see `Weak::upgrade -> None`
    /// and silently no-op (no metric writes, no work) — the cb is no
    /// longer wedged in a cycle that keeps it alive.
    ///
    /// **What this does NOT do:** the iroh-blobs GC loop itself
    /// (`run_gc(store: Store, ...)`) owns its own `Store` clone for the
    /// lifetime of its `loop`, separate from anything in `Inner`. So
    /// `Inner.drop()` does not shut iroh-blobs' internal runtime down;
    /// the runtime sits resident-but-idle until the surrounding process
    /// exits (or until `gc_run_once` errors and breaks the loop). For
    /// the current single-engine, process-lifetime model this is
    /// benign. #520 tracks driving the loop ourselves once iroh-blobs
    /// exposes `gc_run_once`, at which point engine drop will be able
    /// to abort the loop directly.
    ///
    /// **Invariant:** no `Arc::clone` of this field may escape `Inner`.
    /// Cloning the strong `Arc` into a longer-lived owner would re-
    /// introduce a cb-side strong ref via the round-trip and defeat
    /// the cycle-break, leaving the cb running with a populated
    /// `Weak` past engine drop.
    ///
    /// `dead_code` is allowed because nothing *reads* this field —
    /// its only purpose is keeping the `Arc` strong-ref alive for the
    /// lifetime of `Inner`. The `Weak` captured into the cb is the
    /// reading party.
    #[allow(dead_code)]
    gc_store_handle: Option<Arc<OnceLock<FsStore>>>,
    /// Range-aware in-flight fill registry (ADR 038). Coalesces concurrent
    /// serve-misses for the same hash: a request whose range an in-flight pull
    /// already covers attaches an observer instead of opening a duplicate pull,
    /// and a partial overlap opens a pull for only its remainder. Also holds the
    /// per-hash captured outboard every serve leg reads. Purely synchronous range
    /// math; holds no blob bytes. Driven through [`CacheEngine::claim_fill`].
    fill_registry: Arc<FillRegistry>,
    /// Bounds the [`CacheEngine::origin_range_wire`] data reads that run at
    /// once (#2065); each holds a permit from its first data window to the
    /// end of its span, and about two windows of bytes, so the bound caps
    /// their sum.
    own_origin_range_pulls: Arc<tokio::sync::Semaphore>,
    /// Bounds the draw opens that read their first outboard nodes at once
    /// ([`MAX_CONCURRENT_OUTBOARD_OPENS`]). An open holds a permit only
    /// across that read.
    outboard_opens: tokio::sync::Semaphore,
    /// Origin outboard pages already read from behind a `.meta` header, keyed
    /// by hash and page, tagged with the serving root, and bounded by bytes.
    /// Every [`CacheEngine::origin_range_wire`] draw reads it and fills it.
    /// Each [`OriginRangeWire`] holds a handle and evicts the pages it used
    /// when the range fails bao verification.
    outboards: OutboardCache,
    /// In-memory cache of the verified size proofs the engine keeps
    /// ([`CacheEngine::size_proof`]), including the ones
    /// [`CacheEngine::origin_presence`] read from an origin. The store keeps
    /// the proof of a held blob under a named tag too. Evicting a blob drops
    /// its proof from both.
    size_proofs: SizeProofMemo,
    /// One async lock per hash whose origin presence a live walk is reading
    /// ([`CacheEngine::origin_presence`]), so concurrent opens of a cold hash
    /// read the origin once. The lock lives while a walk holds or waits on it.
    presence_flights: Flights<Hash, tokio::sync::Mutex<()>>,
    /// Whether the open-time recency seed walked the whole store, so the
    /// access times name every blob it holds. The orphan proof sweep runs only
    /// then ([`CacheEngine::sweep_orphan_size_proofs`]).
    recency_seeded: AtomicBool,
    /// One async lock per hash whose first outboard pages a draw open is
    /// reading, so concurrent cold opens of one hash wait for the first read
    /// and reuse its cached pages instead of each downloading them. The lock
    /// lives while an open holds or waits on it.
    outboard_flights: Flights<Hash, tokio::sync::Mutex<()>>,
    /// Head start, in milliseconds, of the time budget for one origin read of
    /// the range-pull path. `0` means no budget. Set once at bring-up by
    /// [`CacheEngine::set_origin_read_budget`].
    origin_read_head_start_ms: AtomicU64,
    /// Throughput floor, in bytes per second, that the rest of that budget
    /// scales with. `0` means no budget.
    origin_read_min_bps: AtomicU64,
    /// Whether free disk on the store's volume is low
    /// ([`CacheEngine::set_low_disk`]).
    low_disk: AtomicBool,
}

// `PinnedHashes` and `PinDiff` moved to the `decdn-config-types` leaf
// crate (#578) and are imported above. The engine holds its pinned set
// internally as `HashSet<Hash>` (the iroh-blobs store hash) and converts
// at the public boundary via `to_store_hash` / `from_store_hash`.

/// Append-only set of hashes with a lock-free read path.
///
/// Every published snapshot is a superset of its predecessor. That is the
/// property [`CacheEngine::is_evicted`] relies on: a takedown observed once is
/// observed by every later reader, so a lock-free read can never answer
/// not-evicted for a hash the operator has already evicted.
///
/// Writers serialize on `writer`, so the publish is a single uncontended
/// `Arc` clone-and-swap rather than a CAS retry loop that re-clones the whole
/// set on every lost race. The clone itself is O(n) in the set's size, which is
/// the cost this shape accepts to keep the read side free — writes are operator
/// takedowns and blacklist enforcement, reads are on every serve.
#[derive(Debug)]
struct MonotoneHashSet {
    snapshot: ArcSwap<HashSet<Hash>>,
    /// Serializes writers so the read-modify-write below is atomic: without it
    /// the cap check and the "was it already present" answer are both racy.
    writer: std::sync::Mutex<()>,
}

impl MonotoneHashSet {
    fn new(initial: HashSet<Hash>) -> Self {
        Self {
            snapshot: ArcSwap::from(Arc::new(initial)),
            writer: std::sync::Mutex::new(()),
        }
    }

    fn contains(&self, hash: Hash) -> bool {
        self.snapshot.load().contains(&hash)
    }

    /// The current snapshot, for a caller that needs several questions answered
    /// against one consistent view.
    fn snapshot(&self) -> arc_swap::Guard<Arc<HashSet<Hash>>> {
        self.snapshot.load()
    }

    /// Add `hash` unless the set already holds it or is at `cap`. Returns
    /// `false` only when `cap` would be exceeded — an already-present hash is
    /// a success, since the set already says what the caller wants it to say.
    ///
    /// Atomic with respect to other writers, so two concurrent inserts cannot
    /// both read a set one below `cap` and both land.
    fn insert_if_absent(&self, hash: Hash, cap: usize) -> bool {
        let _writer = self.writer.lock().unwrap_or_else(PoisonError::into_inner);
        let current = self.snapshot.load();
        if current.contains(&hash) {
            return true;
        }
        if current.len() >= cap {
            return false;
        }
        let mut next = HashSet::clone(&current);
        next.insert(hash);
        drop(current);
        self.snapshot.store(Arc::new(next));
        true
    }
}

/// Serve-path verdict for one hash, from a single store `status()` call.
///
/// Answers in one store contact what the delivery path asks in two —
/// [`CacheEngine::has`] for presence and [`CacheEngine::inspect`] for size
/// (#1789 item 7 part B). The variants are the delivery path's own branches,
/// so a size is reachable only where it is serveable and a refusal can never
/// be paired with a wire size.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServeAudit {
    /// The store reports the blob complete and no gate refuses it (denied /
    /// chain-denied / evicted) — the same condition [`CacheEngine::has`]
    /// reports. `size` is the whole-blob wire size, and `0` means a genuinely
    /// empty blob.
    Serveable {
        /// Whole-blob byte size to advertise on the wire.
        size: u64,
    },
    /// Nothing serveable from the local store: the blob is absent, partial, or
    /// refused by a gate.
    Unavailable {
        /// Whether this node withdrew the hash on its own authority: an
        /// operator eviction ([`CacheEngine::is_evicted`], #279) or a
        /// stored-corruption quarantine ([`CacheEngine::is_quarantined`]). The
        /// miss path must not fill a withdrawn hash: a fill of an evicted hash
        /// would undo the takedown, and a fill of a quarantined hash would land
        /// on the corrupt entry and pay for bytes it can never serve. A
        /// quarantined hash becomes fillable again only after GC reclaims the
        /// entry and the quarantine lifts; an evicted hash never does.
        withdrawn: bool,
    },
}

impl ServeAudit {
    /// Wire size for a warm hit; `None` when the delivery path must fill and
    /// then size the blob itself.
    #[must_use]
    pub const fn hit_size(&self) -> Option<u64> {
        match self {
            Self::Serveable { size } => Some(*size),
            Self::Unavailable { .. } => None,
        }
    }

    /// Whether the blob can be served from the local store right now.
    #[must_use]
    pub const fn is_serveable(&self) -> bool {
        matches!(self, Self::Serveable { .. })
    }

    /// Whether this node withdrew the hash: evicted or quarantined. `false`
    /// for a serveable hash, since both are gates that refuse a serve.
    #[must_use]
    pub const fn is_withdrawn(&self) -> bool {
        matches!(self, Self::Unavailable { withdrawn: true })
    }
}

/// Read-only snapshot of a hash's local-cache state, returned by
/// [`CacheEngine::inspect`]. Backs `decdn node evict --dry-run`
/// (issue #379): operators running DMCA takedowns want to confirm the blob's size, last-access
/// time, pin status, and already-evicted flag before mutating state.
///
/// All fields reflect the *underlying* cache state — `size_bytes` reads
/// from the iroh-blobs store directly, so a hash that has already been
/// logically evicted (and whose bytes are still on disk pending the
/// follow-up GC sweep in #518) still reports its size here. That keeps
/// dry-run honest about disk reclaim potential rather than hiding it once
/// the operator has flipped the evicted flag. For a complete blob the size
/// is its byte length; for a partial blob it is the validated total (see
/// [`Self::size_bytes`]), and [`CacheEngine::size_snapshot`] gives the bytes
/// it holds on disk.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct EvictionPreview {
    /// Bytes the iroh-blobs store reports for this hash. `None` when the
    /// blob isn't in the store; matches `BlobStatus::NotFound`. A partial
    /// blob reports `BlobStatus::Partial { size }` as is: the whole blob's
    /// size once its last chunk validates, `None` before. That is the blob's
    /// total, not the bytes it holds on disk — the delivery path signs it as
    /// the blob's total and the open answer advertises it, and
    /// [`CacheEngine::size_snapshot`] is the on-disk measure.
    pub size_bytes: Option<u64>,
    /// Microseconds elapsed since the last recorded access to the blob: a
    /// serve, a hit, or a fill. `None` when the blob has had no access since
    /// open — including a blob on disk at open that nothing has touched since
    /// (its open-time recency seed is not an access) — or when eviction or
    /// quarantine has cleared its entry.
    pub last_accessed_us_ago: Option<u64>,
    /// Whether the hash is in the operator-pinned set (#276). Pinning
    /// protects against LRU eviction but **not** against an explicit
    /// [`CacheEngine::evict`]; surfaced here so a dry-run operator can
    /// spot the case before running the takedown.
    pub pinned: bool,
    /// Whether the hash already lives in `<cache_dir>/evicted.log`.
    /// `true` means a real [`CacheEngine::evict`] would short-circuit
    /// at the idempotency guard at the top of `evict()` — the dry-run
    /// is reporting on a no-op.
    pub already_evicted: bool,
    /// Whether [`CacheEngine::has`] would currently return `true` for
    /// this hash — equivalently, `BlobStatus::Complete` *and* not
    /// already evicted. Pre-computed inside `inspect()` so the admin
    /// RPC doesn't need a second `has()` round-trip to fill the
    /// `was_present` field on its response.
    pub served: bool,
    /// Ordered list of backend kinds the engine would consult on a
    /// post-eviction miss (#439, #284). Empty when no origin is
    /// configured (cache-only mode); otherwise one [`OriginKind`] per
    /// entry of the operator-supplied fallback chain, in order.
    /// Operators running takedowns or LRU sweeps use this to estimate
    /// the worst-case origin egress cost — re-pulling from a
    /// `Filesystem` origin is a local read; re-pulling from `Http` or
    /// `S3` may consume metered bandwidth, and a chain of three S3
    /// origins multiplies the bill on a deep fallback.
    pub origin_kinds: Vec<OriginKind>,
}

/// The chunk ranges of a hash currently present in the store.
///
/// This is the presence oracle the range-aware cache API builds on: `read`
/// serves only present ranges, resume re-fetches only missing ones, and disk
/// admission accounts present bytes. Absent and logically-evicted hashes report
/// empty + not-complete, matching [`CacheEngine::has`]'s eviction masking.
#[derive(Debug, Clone)]
pub struct PresentRanges {
    ranges: ChunkRanges,
    complete: bool,
    size: u64,
}

impl PresentRanges {
    fn absent() -> Self {
        Self {
            ranges: ChunkRanges::empty(),
            complete: false,
            size: 0,
        }
    }

    /// The whole blob is present.
    #[must_use]
    pub const fn is_complete(&self) -> bool {
        self.complete
    }

    /// No range of this hash is present (absent or evicted).
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.ranges.is_empty()
    }

    /// The present ranges, in chunk units.
    #[must_use]
    pub const fn chunk_ranges(&self) -> &ChunkRanges {
        &self.ranges
    }

    /// The blob's total size in bytes, from the `observe()` bitfield.
    ///
    /// Unlike `status()`, which iroh-blobs leaves unknown for a partial blob
    /// until its LAST chunk validates, the bitfield knows the full size as
    /// soon as any chunk carries it (a front-prefix partial with no tail
    /// still reports it here). `0` for an absent/evicted/refused hash.
    #[must_use]
    pub const fn size(&self) -> u64 {
        self.size
    }

    /// The content bytes of the blob this node holds: the present ranges
    /// counted against [`Self::size`]. `0` for an absent/evicted/refused hash.
    #[must_use]
    pub fn held_bytes(&self) -> u64 {
        present_byte_count(&self.ranges, self.size)
    }
}

/// Bytes of a `size`-byte blob that `ranges` marks present.
///
/// `ranges` counts 1 KiB chunks ([`bao_tree::ChunkNum`]). An open span ends at
/// `size`: iroh-blobs gives a bitfield that holds the blob's last chunk an open
/// end ([`ChunkRanges::all`] once complete). The `.min(size)` clamp bounds every
/// other span and counts a short last chunk at its true length. iroh-blobs'
/// `Bitfield::total_bytes` computes the same sum with unchecked subtraction,
/// which underflows on a span that starts past `size`.
fn present_byte_count(ranges: &ChunkRanges, size: u64) -> u64 {
    const CHUNK_BYTES: u64 = 1024;
    let byte = |chunk: &bao_tree::ChunkNum| chunk.0.saturating_mul(CHUNK_BYTES).min(size);
    ranges.boundaries().chunks(2).fold(0u64, |acc, span| {
        let start = span.first().map_or(size, byte);
        let end = span.get(1).map_or(size, byte);
        acc.saturating_add(end.saturating_sub(start))
    })
}

/// The byte offset the last span of `ranges` ends at in a `size`-byte blob:
/// `size` for a span open to the end, and `0` for no span.
fn ranges_end_bytes(ranges: &ChunkRanges, size: u64) -> u64 {
    const CHUNK_BYTES: u64 = 1024;
    let boundaries = ranges.boundaries();
    if boundaries.len() % 2 == 1 {
        return size;
    }
    boundaries
        .last()
        .map_or(0, |chunk| chunk.0.saturating_mul(CHUNK_BYTES).min(size))
}

/// The verified proof nodes one streamed admit decoded, for a serve leg's
/// shared outboard.
type ProofPairs = Vec<(
    bao_tree::TreeNode,
    (bao_tree::blake3::Hash, bao_tree::blake3::Hash),
)>;

/// A hold on one hash against capacity eviction
/// ([`CacheEngine::hold_in_use`]), freed when the guard drops.
#[must_use = "the hold ends when the guard drops"]
pub struct InUse {
    engine: CacheEngine,
    hash: Hash,
}

impl std::fmt::Debug for InUse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InUse")
            .field("hash", &self.hash)
            .finish_non_exhaustive()
    }
}

impl Drop for InUse {
    fn drop(&mut self) {
        let mut in_use = self
            .engine
            .inner
            .in_use
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(count) = in_use.get_mut(&self.hash) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                in_use.remove(&self.hash);
            }
        }
    }
}

/// Live control over one [`CacheEngine::admit_bao_stream_until`] call.
#[derive(Clone, Copy, Default)]
pub struct AdmitControl<'a> {
    /// Called after each verified chunk group with the end of the verified
    /// prefix, as a byte offset into the blob. It runs in the decode loop, so
    /// it must not block.
    pub on_progress: Option<&'a (dyn Fn(u64) + Send + Sync)>,
    /// Called after each verified leaf that goes to the store, and not for one
    /// that goes to the session. It runs in the decode loop, so it must not
    /// block.
    pub on_stored: Option<&'a (dyn Fn() + Send + Sync)>,
    /// An end the caller can lower while the admit streams, as a byte offset
    /// into the blob. Once the verified prefix reaches it, the admit stops.
    pub stop_at: Option<&'a AtomicU64>,
    /// The content bytes this admit may store. A verified leaf that does not
    /// fit, and every leaf after it, goes to the admit's session by
    /// [`crate::FillSession::pass_leaf`] instead of the store, with no proof
    /// node of its own. `None` stores every leaf. An admit with no session
    /// stores every leaf too. While free disk is low
    /// ([`CacheEngine::set_low_disk`]) no leaf fits a budget.
    pub store_budget: Option<u64>,
}

impl AdmitControl<'_> {
    /// Refuse more than one span under a set control: the verified prefix is
    /// only a prefix over one contiguous span, and across a gap the furthest
    /// group verified says nothing about the gap.
    fn check_span(&self, ranges: &ChunkRanges) -> CacheResult<()> {
        let controlled = self.on_progress.is_some() || self.stop_at.is_some();
        if controlled && ranges.boundaries().len() > 2 {
            return Err(CacheError::Internal(anyhow::anyhow!(
                "admit_bao_stream_until: a controlled admit takes one contiguous range, \
                 got {ranges:?}"
            )));
        }
        Ok(())
    }
}

impl std::fmt::Debug for AdmitControl<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AdmitControl")
            .field("on_progress", &self.on_progress.is_some())
            .field("on_stored", &self.on_stored.is_some())
            .field("stop_at", &self.stop_at)
            .field("store_budget", &self.store_budget)
            .finish()
    }
}

/// Routes each verified item of one admit under [`AdmitControl::store_budget`]:
/// into the store while the leaves fit, else to the admit's session.
///
/// Proof nodes go to the store only with the leaf they prove, budget or not: a
/// node with no leaf makes no byte readable. An admit that ends early loses
/// nothing by it, because every pull carries the whole proof of its own range.
struct StoreRouter {
    /// The leaf bytes the admit may store; `None` stores every leaf.
    budget: Option<u64>,
    /// The proof nodes that wait for their leaf. An admit that ends before the
    /// leaf drops them.
    waiting: Vec<BaoContentItem>,
    /// The leaf bytes stored so far.
    stored: u64,
    /// A leaf missed the budget. Every later leaf passes too, so the stored part
    /// stays a prefix of the admit that verifies on its own.
    passing: bool,
}

impl StoreRouter {
    const fn new(budget: Option<u64>) -> Self {
        Self {
            budget,
            waiting: Vec::new(),
            stored: 0,
            passing: false,
        }
    }

    /// The content end of `item` when it is a leaf.
    fn leaf_end(item: &BaoContentItem) -> Option<u64> {
        match item {
            BaoContentItem::Leaf(leaf) => Some(
                leaf.offset
                    .saturating_add(u64::try_from(leaf.data.len()).unwrap_or(u64::MAX)),
            ),
            BaoContentItem::Parent(_) => None,
        }
    }

    /// Store no leaf from here on, and return whether the later leaves have a
    /// session to go to instead. They have one under a budget only.
    const fn pass_the_rest(&mut self) -> bool {
        self.passing = self.budget.is_some();
        self.passing
    }

    /// The items to send to the store for `item`. A proof node waits for its
    /// leaf. A leaf that fits goes to the store with the nodes before it. A leaf
    /// that does not goes to `session`, which already holds those nodes.
    fn route(
        &mut self,
        item: BaoContentItem,
        session: Option<&Arc<crate::FillSession>>,
    ) -> Vec<BaoContentItem> {
        match item {
            BaoContentItem::Parent(_) => {
                self.waiting.push(item);
                Vec::new()
            }
            BaoContentItem::Leaf(leaf) => {
                let len = u64::try_from(leaf.data.len()).unwrap_or(u64::MAX);
                self.passing = self.passing
                    || self
                        .budget
                        .is_some_and(|budget| self.stored.saturating_add(len) > budget);
                if self.passing {
                    self.waiting.clear();
                    if let Some(session) = session {
                        session.pass_leaf(leaf.offset, leaf.data);
                    }
                    Vec::new()
                } else {
                    self.stored = self.stored.saturating_add(len);
                    let mut items = std::mem::take(&mut self.waiting);
                    items.push(BaoContentItem::Leaf(leaf));
                    items
                }
            }
        }
    }
}

/// How a [`CacheEngine::admit_bao_stream_until`] call ended without a fault.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AdmitEnd {
    /// The decoder read the admitted ranges to their end.
    Drained,
    /// The verified prefix reached [`AdmitControl::stop_at`] before the end
    /// of the admitted ranges, and the admit stopped there.
    Stopped,
}

/// Bytes per [`bao_tree::ChunkNum`]: one bao leaf chunk.
const BAO_CHUNK_BYTES: u64 = 1024;

/// Bao leaf chunks in one discovery block: 65536 in a 64 MiB
/// [`decdn_protocol::discovery_block_bytes`] block. The block size is the same
/// accessor [`decdn_protocol::num_blocks`] reads, so the two agree when a test
/// overrides it.
#[allow(clippy::missing_const_for_fn)] // the block size is not const under `test-support`
fn chunks_per_block() -> u64 {
    decdn_protocol::discovery_block_bytes() / BAO_CHUNK_BYTES
}

/// The discovery blocks of a `size`-byte blob that `present` fully covers. A
/// block with any missing chunk is not covered.
fn covered_blocks(size: u64, present: &ChunkRanges) -> decdn_protocol::Coverage {
    let per = chunks_per_block();
    let blocks = decdn_protocol::num_blocks(size);
    let total_chunks = size.div_ceil(BAO_CHUNK_BYTES);
    // Two present ranges never touch, so a covered block lies in one of them.
    let covered = present.boundaries().chunks(2).filter_map(|bounds| {
        let start = bounds.first()?.0.div_ceil(per);
        // A range that holds the last chunk holds the last block to its end,
        // full or short.
        let end = match bounds.get(1) {
            Some(end) if end.0 < total_chunks => end.0 / per,
            _ => blocks,
        };
        Some(start..end)
    });
    decdn_protocol::Coverage::from_ranges(covered)
}

/// Bytes of `hash` present on disk, from its `observe()` bitfield.
///
/// `status()` cannot size a partial blob: iroh-blobs leaves the size unknown
/// until the last chunk validates, then reports the whole blob's size.
/// Awaiting `observe()` returns only its first item, the current bitfield,
/// which the store sends at once, so the call never waits on a later write. A
/// hash that GC removes after its `status()` reads as 0 bytes.
async fn observed_present_bytes(
    blobs: &iroh_blobs::api::blobs::Blobs,
    hash: Hash,
) -> CacheResult<u64> {
    let bitfield = blobs.observe(hash).await.map_err(|e| {
        CacheError::Store(anyhow::Error::from(e).context(format!("observe partial {hash}")))
    })?;
    Ok(present_byte_count(&bitfield.ranges, bitfield.size()))
}

/// How long a partial blob's present-byte count in [`PartialSizeMemo`] stays
/// fresh.
///
/// Each `observe()` of an idle partial loads its store entry, and the entry's
/// idle shutdown fsyncs its data, outboard and sizes files and rewrites its
/// bitfield file. The eviction driver walks the store every tick (1 s by
/// default), so the walk re-observes a partial at most once per TTL. A growing
/// fill reads up to one TTL of progress low.
const PARTIAL_SIZE_TTL: Duration = Duration::from_secs(30);

/// Present-byte count of each partial blob, with the instant the walk
/// measured it. [`snapshot_blob_sizes`] reads and refreshes it; the eviction
/// driver's walk and the GC callback's walk share one memo.
type PartialSizeMemo = Mutex<HashMap<Hash, (u64, Instant)>>;

/// Snapshot of access times for blobs that are eligible for LRU
/// eviction — i.e. **pinned hashes are already excluded**. Returned by
/// [`CacheEngine::eviction_candidates`].
///
/// The one carve-out is a deny-listed hash: it stays a candidate even when
/// pinned ("deny wins over pin"), so the space path reclaims an unservable
/// blob instead of holding it on disk.
///
/// The newtype makes "pinned-already-excluded" a *type-level* property:
/// any future eviction-policy implementation that takes
/// `EvictionCandidates` is guaranteed by the compiler not to evict
/// pinned hashes. With a raw `HashMap<Hash, Instant>` return that
/// guarantee would live only in a doc comment, and a future caller
/// could substitute [`CacheEngine::access_times_snapshot`] (which
/// includes pinned) by mistake.
#[derive(Debug, Default)]
pub struct EvictionCandidates(HashMap<Hash, Instant>);

impl EvictionCandidates {
    /// Number of eviction candidates.
    #[must_use]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Are there no eviction candidates?
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Does `hash` appear in the candidate set?
    #[must_use]
    pub fn contains_key(&self, hash: &Hash) -> bool {
        self.0.contains_key(hash)
    }

    /// Iterate `(hash, last-access)` pairs.
    pub fn iter(&self) -> std::collections::hash_map::Iter<'_, Hash, Instant> {
        self.0.iter()
    }

    /// Consume into the underlying `HashMap`. Eviction policies that
    /// need to sort by access time and pop top-K can call this once at
    /// the start of their loop. The newtype's invariant
    /// (pinned-already-excluded) is preserved by the time this returns
    /// — the caller just gets a plain map to work with.
    #[must_use]
    pub fn into_inner(self) -> HashMap<Hash, Instant> {
        self.0
    }

    /// Wrap a hand-built map so policy tests can construct a candidate set
    /// without running a real sweep.
    #[cfg(test)]
    #[must_use]
    pub const fn from_map_for_test(map: HashMap<Hash, Instant>) -> Self {
        Self(map)
    }
}

impl<'a> IntoIterator for &'a EvictionCandidates {
    type Item = (&'a Hash, &'a Instant);
    type IntoIter = std::collections::hash_map::Iter<'a, Hash, Instant>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.iter()
    }
}

/// Hard cap on the number of distinct hashes the in-memory `evicted`
/// set may hold. Bounds (a) the resident memory of the set itself and
/// (b) the unbounded growth of `<cache_dir>/evicted.log` under e.g. a
/// mass-evict automation gone wrong. At ~64 bytes per `HashSet<Hash>`
/// entry the cap is ~64 MB resident. Operators legitimately hitting
/// this are operating well outside normal DMCA-takedown caseloads and
/// should investigate before raising it. Loading from `evicted.log` on
/// `open()` is *not* gated by this cap — entries persisted by a previous
/// run always replay (silently dropping a persisted DMCA takedown to
/// stay under cap is the worst-case the cap was meant to prevent).
pub(crate) const MAX_EVICTED_ENTRIES: usize = 1_000_000;

/// Read the evicted-hash log into a [`HashSet`]. A missing file is the
/// normal "no evictions yet" case and yields an empty set; any other I/O
/// or parse error is fatal because silently dropping persisted evictions
/// would resume serving DMCA-flagged content (issue #279). Lines that
/// don't parse as a 64-character hex hash are skipped with a `warn` log
/// — operators may have hand-edited the file during incident response,
/// and one corrupt line shouldn't take the whole log down.
fn load_evicted_log(path: &Path) -> CacheResult<HashSet<Hash>> {
    let contents = match std::fs::read_to_string(path) {
        Ok(s) => s,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(HashSet::new()),
        Err(err) => {
            return Err(CacheError::Store(anyhow::Error::from(err).context(
                format!("failed to read evicted-hash log at {}", path.display()),
            )));
        }
    };
    let mut out = HashSet::new();
    for raw in contents.lines() {
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        match parse_hex_hash(line) {
            Some(h) => {
                out.insert(h);
            }
            None => {
                tracing::warn!(
                    line = %line,
                    path = %path.display(),
                    "skipping malformed entry in evicted-hash log",
                );
            }
        }
    }
    Ok(out)
}

/// Parse a 64-char hex BLAKE3 hash. Accepts either case so hand-edited
/// log entries (operators pasting a hash from access logs / takedown
/// notices, which may use either case) round-trip through the same
/// parser the admin RPC accepts. The persisted format is canonically
/// lowercase via `Hash::Display`'s `to_hex()`, so this only relaxes the
/// read path — writes remain lowercase, and load-then-save normalizes
/// silently. Strict on length: a corrupted log line surfaces as `None`
/// (logged + skipped at load time) rather than silently turning into
/// the wrong hash.
fn parse_hex_hash(s: &str) -> Option<Hash> {
    if s.len() != 64 || !s.chars().all(|c| c.is_ascii_hexdigit()) {
        return None;
    }
    let mut bytes = [0u8; 32];
    for (i, byte) in bytes.iter_mut().enumerate() {
        // First nibble is the high nibble (bits 7..4): hex `ab` decodes
        // to `0xab`, not `0xba`. Naming follows that semantic so an
        // audit-sensitive DMCA-takedown codepath isn't decoded against
        // mis-labeled variables.
        let hi = s.as_bytes().get(i * 2)?;
        let lo = s.as_bytes().get(i * 2 + 1)?;
        *byte = (hex_digit(*hi)? << 4) | hex_digit(*lo)?;
    }
    Some(Hash::from_bytes(bytes))
}

const fn hex_digit(c: u8) -> Option<u8> {
    match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        b'A'..=b'F' => Some(c - b'A' + 10),
        _ => None,
    }
}

/// `add_protected` body for [`CacheEngine::open_full`]'s GC wiring (#518).
///
/// Runs once per iroh-blobs sweep cycle, before `gc_run_once`. Snapshots
/// the current blob set, attributes "what disappeared since the last
/// snapshot" to the previous sweep's reclaim, bumps the cache metrics,
/// and saves the snapshot for the next cycle's diff. Always returns
/// without adding any hashes to `live` — the named tag a fill sets and
/// `TempTag` lifetimes are what protect cached / in-progress blobs; this
/// callback is purely instrumentation.
///
/// **Why the spawn-and-wait dance:** iroh-blobs requires the
/// `ProtectCb` future to be `Send + Sync`, but its own RPC layer
/// (`blobs().list().stream()`, `blobs().status(...)`) returns futures
/// that are only `Send`. Awaiting those directly here would leak the
/// non-Sync constraint into our outer future. Spawning the snapshot
/// work on a separate task and awaiting a [`tokio::sync::oneshot`]
/// receiver (Send + Sync as long as `T: Send`) gives the outer future
/// the auto-trait shape iroh-blobs demands.
///
/// **Errors are logged and dropped, never propagated as `Abort`.** Any
/// future refactor that wants to surface them should keep returning
/// [`ProtectOutcome::Continue`] — `Abort` would skip the sweep itself,
/// letting the disk-leak threat the GC was added to mitigate keep
/// growing. The next good snapshot diffs against the last good one, so it
/// still counts every blob that snapshot held, across every sweep in
/// between, as long as the store eventually services the list/status
/// calls. A blob that the last good snapshot did not hold, and that a
/// sweep deletes before the next good snapshot, stays uncounted.
///
/// **Engine-drop semantics:** `store_handle` is a [`Weak`] of the
/// `Arc<OnceLock<FsStore>>` that lives in `Inner.gc_store_handle`.
/// When the engine drops, that strong `Arc` drops with it, the
/// `Weak::upgrade` here returns `None`, and the cb returns silently —
/// no metric writes, no work, no contribution to the cb's surviving
/// strong-ref graph. iroh-blobs' GC loop itself owns its own `Store`
/// clone (via `run_gc(store: Store, ...)`) and keeps running for the
/// rest of the process lifetime; that's an upstream design constraint
/// tracked under #520. What this `Weak` ensures is that the cb body
/// no-ops cleanly past engine drop rather than spuriously snapshotting
/// or bumping metrics on a drained engine.
async fn gc_protect_callback(
    store_handle: Weak<OnceLock<FsStore>>,
    prev_pre_sweep: Arc<Mutex<HashMap<Hash, u64>>>,
    partial_sizes: Arc<PartialSizeMemo>,
    metrics: Option<Arc<CacheMetrics>>,
) {
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    tokio::spawn(async move {
        gc_protect_inner(store_handle, prev_pre_sweep, partial_sizes, metrics).await;
        let _ = tx.send(());
    });
    if let Err(err) = rx.await {
        // The spawned task panicked or was dropped before sending.
        // Surface it: a panic in `gc_protect_inner` would otherwise be
        // invisible (this cb just returns `Continue` either way).
        tracing::warn!(error = %err, "gc protect spawn dropped without completing; metrics may have skipped a cycle");
    }
}

async fn gc_protect_inner(
    store_handle: Weak<OnceLock<FsStore>>,
    prev_pre_sweep: Arc<Mutex<HashMap<Hash, u64>>>,
    partial_sizes: Arc<PartialSizeMemo>,
    metrics: Option<Arc<CacheMetrics>>,
) {
    // `Weak::upgrade` returning `None` is the post-engine-drop steady
    // state: `Inner.gc_store_handle` (the strong `Arc`) has dropped,
    // the iroh-blobs runtime is in the process of being aborted, and
    // any further cb fires before the abort lands have nothing to
    // measure against. Quietly skip — this is not an error.
    let Some(store_arc) = store_handle.upgrade() else {
        return;
    };
    let Some(store) = store_arc.get() else {
        // Practically unreachable: iroh-blobs' `run_gc` calls `sleep`
        // first, and we `set` the OnceLock immediately after
        // `load_with_opts` returns. A `None` here would mean a future
        // refactor enabled near-zero intervals or moved the `set`. Log
        // and skip rather than panic.
        tracing::warn!("gc protect callback fired before store handle was set");
        return;
    };

    let current = match snapshot_blob_sizes(
        store,
        &partial_sizes,
        Instant::now(),
        metrics.as_deref(),
    )
    .await
    {
        Ok(snap) => snap,
        Err(err) => {
            tracing::warn!(error = %err.display_chain(), "gc snapshot failed; skipping reclaim attribution this cycle");
            return;
        }
    };

    let reclaimed_bytes: u64 = {
        // Surface poison: this mutex guards metrics-only state, so a
        // poisoned lock means a *prior* invocation of this function
        // panicked while holding the guard (i.e., somewhere in the
        // diff/fold loop). Recover the inner state to keep metrics
        // flowing — the next cycle re-establishes a baseline — but log
        // once so the panic doesn't hide.
        //
        // Poison handling in this file is decided **per lock site**, not
        // per mutex, so the honest summary is a spectrum rather than a
        // taxonomy:
        // - `evicted` recovers silently everywhere. That is load-bearing
        //   (skipping would resume serving a DMCA-takedown hash) and written up
        //   at `evict`/`is_evicted`.
        // - `access_times` has no entry here: it is a `DashMap`, so no
        //   poisoning decision exists to make. A panic while one of its shards
        //   is locked leaves that shard usable, and every reader and writer
        //   takes one shard at a time.
        // - `origin_probe_memo` recovers silently via `probe_memo_lock`.
        // - `partial_sizes` recovers silently: it caches store reads, and the
        //   next walk re-observes any entry it lost.
        // - `prev_pre_sweep` (here) is the only metrics-only one: recover
        //   + `warn!`, since the next cycle re-establishes a baseline.
        let mut guard = match prev_pre_sweep.lock() {
            Ok(g) => g,
            Err(poisoned) => {
                tracing::warn!("gc prev_pre_sweep mutex poisoned; recovering inner state");
                poisoned.into_inner()
            }
        };
        let bytes = guard
            .iter()
            .filter(|(hash, _)| !current.contains_key(*hash))
            .fold(0u64, |acc, (_, size)| acc.saturating_add(*size));
        *guard = current;
        bytes
    };

    if let Some(m) = metrics.as_ref() {
        m.gc_runs.inc();
        m.gc_bytes_reclaimed.inc_by(reclaimed_bytes);
    }
}

/// Snapshot the iroh-blobs blob set keyed by hash, with each entry's
/// size in bytes. Used by [`gc_protect_callback`] to diff sweep cycles
/// (#518) and by [`CacheEngine::size_snapshot`]. Hashes that race the
/// snapshot (deleted between `list` and `status`) report
/// `BlobStatus::NotFound` and are dropped — they cannot have contributed
/// bytes either way.
///
/// A `Partial` blob reports the bytes its bitfield marks present
/// ([`observed_present_bytes`]), not `status()`'s size. Including
/// partials matters: the threat model that motivated #518 is exactly
/// the partial-import case (`add_stream` errored mid-flight, the
/// `TempTag` was dropped, but the bytes already on disk are what we
/// want GC to reclaim). A partial that GC removes between `status` and
/// `observe` stays in the map at 0 bytes.
///
/// `memo` holds each partial's last count. A count younger than
/// [`PARTIAL_SIZE_TTL`] at `now` is reused without an `observe()`. A failed
/// `observe()` falls back to the last count, else to `status()`'s size, and
/// the fallback is memoized for one TTL so a dead store entry is retried and
/// logged once per TTL, not every walk. Each failure ticks
/// `partial_size_observe_failures`. Only a `list` or `status` failure, which
/// is store-wide, fails the walk. The walk drops memo entries for hashes that
/// are no longer partial.
async fn snapshot_blob_sizes(
    store: &FsStore,
    memo: &PartialSizeMemo,
    now: Instant,
    metrics: Option<&CacheMetrics>,
) -> CacheResult<HashMap<Hash, u64>> {
    let blobs = store.blobs();
    let mut stream = blobs
        .list()
        .stream()
        .await
        .map_err(|e| CacheError::Store(anyhow::Error::from(e)))?;
    let mut out = HashMap::new();
    let mut partials = HashSet::new();
    while let Some(hash) = stream.next().await {
        let hash = hash.map_err(|e| CacheError::Store(anyhow::Error::from(e)))?;
        // Size-proof tags hold the empty blob, which is never a cache entry.
        if hash == Hash::EMPTY {
            continue;
        }
        let status = blobs
            .status(hash)
            .await
            .map_err(|e| CacheError::Store(anyhow::Error::from(e)))?;
        let size = match status {
            iroh_blobs::api::blobs::BlobStatus::NotFound => continue,
            iroh_blobs::api::blobs::BlobStatus::Partial { size } => {
                partials.insert(hash);
                partial_size(blobs, hash, size, memo, now, metrics).await
            }
            iroh_blobs::api::blobs::BlobStatus::Complete { size } => size,
        };
        out.insert(hash, size);
    }
    memo.lock()
        .unwrap_or_else(PoisonError::into_inner)
        .retain(|hash, _| partials.contains(hash));
    Ok(out)
}

/// One partial blob's entry in [`snapshot_blob_sizes`]: the memoized count
/// while fresh, else a new `observe()`, else a fallback. `status_size` is
/// `status()`'s size for the blob. See [`snapshot_blob_sizes`] for the rules.
async fn partial_size(
    blobs: &iroh_blobs::api::blobs::Blobs,
    hash: Hash,
    status_size: Option<u64>,
    memo: &PartialSizeMemo,
    now: Instant,
    metrics: Option<&CacheMetrics>,
) -> u64 {
    let cached = memo
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .get(&hash)
        .copied();
    if let Some((bytes, at)) = cached
        && now.saturating_duration_since(at) < PARTIAL_SIZE_TTL
    {
        return bytes;
    }
    let bytes = match observed_present_bytes(blobs, hash).await {
        Ok(bytes) => bytes,
        Err(err) => {
            let fallback = cached.map_or_else(|| status_size.unwrap_or(0), |(bytes, _)| bytes);
            tracing::warn!(
                %hash,
                error = %err.display_chain(),
                fallback,
                "partial blob size: observe failed; using the last count or the status() size"
            );
            if let Some(m) = metrics {
                m.partial_size_observe_failures.inc();
            }
            fallback
        }
    };
    memo.lock()
        .unwrap_or_else(PoisonError::into_inner)
        .insert(hash, (bytes, now));
    bytes
}

/// Append `hash` to the evicted log with `fsync` before returning. The
/// caller relies on the durability guarantee — a return-without-error
/// means a crash now will replay the eviction on the next `open`.
fn append_evicted_log(path: &Path, hash: Hash) -> std::io::Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let mut file = OpenOptions::new().create(true).append(true).open(path)?;
    // POSIX guarantees `write` calls under PIPE_BUF (typically 4 KiB) are
    // atomic on append-mode file handles. A 64-char hash + newline is
    // 65 bytes, well under the limit, so concurrent writers from a
    // misconfigured shared cache_dir won't interleave bytes mid-line.
    let line = format!("{hash}\n");
    file.write_all(line.as_bytes())?;
    file.sync_all()?;
    Ok(())
}

/// A range open that found a root serving it: everything a draw's wire needs.
struct OpenedRange {
    /// The serving root.
    root: RootId,
    /// The data source, its first window fetched and verified.
    cursor: OriginRangeCursor,
    /// The root's outboard, read page by page as the encode needs it.
    outboard: OriginOutboard,
    /// The range-pull permit the draw holds until its wire ends.
    permit: tokio::sync::OwnedSemaphorePermit,
}

/// One root's answer to a range open over the sources of its `.meta`.
enum SourceOpen {
    /// A source served the first window at the right length, and its first
    /// chunk group verifies against `H`.
    Opened(OriginRangeCursor),
    /// No source opened the range.
    Failed {
        /// The last source fault, or that no source exists. `None` when every
        /// source that answered served a first window that cannot verify.
        err: Option<CacheError>,
        /// Whether a source served a first window of the wrong length or one
        /// whose first chunk group fails verification against `H`.
        wrong: bool,
    },
}

/// Why the first window of `cursor` cannot verify against `H` through
/// `outboard`, the nodes on its first chunk group's path, or `None` when its
/// first chunk group verifies.
fn first_window_fault(
    cursor: &OriginRangeCursor,
    outboard: &SparseOutboard,
) -> Option<&'static str> {
    if cursor.first_is_wrong_length() {
        Some("the source served a wrong-length first window")
    } else if !cursor.first_window_verifies(outboard) {
        Some(
            "the first chunk group fails bao verification: the source changed since it was indexed",
        )
    } else {
        None
    }
}

/// Whether any of `roots` routes the namespace `ns`.
fn routes_any(roots: &[Arc<LiveRoot>], ns: &NamespaceId) -> bool {
    roots.iter().any(|live| live.root.routes(ns))
}

/// The origin fault for a range of `hash` no root could open, saying `why`.
fn no_range(hash: Hash, why: &str) -> CacheError {
    CacheError::OriginError {
        hash,
        source: anyhow::anyhow!("no origin root serves a range of {hash}: {why}"),
    }
}

impl CacheEngine {
    /// Open or create the store at `cache_dir`. `max_blob_mb` caps the size
    /// of any single blob pulled from the origin. Oversize payloads typically
    /// surface as [`CacheError::OriginError`] (the HTTP origin trips the cap
    /// mid-stream before the engine sees the bytes), or as
    /// [`CacheError::BlobTooLarge`] when a custom `Origin` impl returns bytes
    /// that exceed the cap without self-enforcement.
    pub async fn open(
        cache_dir: &Path,
        origins: Vec<OriginRoot>,
        max_blob_mb: u64,
    ) -> CacheResult<Self> {
        Self::open_with_pinned(cache_dir, origins, max_blob_mb, PinnedHashes::empty()).await
    }

    /// Open the cache with an initial pinning set. The set is held in an
    /// [`ArcSwap`] internally so subsequent SIGHUP reloads can call
    /// [`Self::set_pinned`] without rebuilding the engine.
    ///
    /// Defaults the retry policy to [`RetryPolicy::default`], wires no
    /// metrics handle, and disables periodic GC. Use [`Self::open_full`] to
    /// override any of those — the node crate plugs in its
    /// `Arc<CacheMetrics>`, the operator-configured retry policy, and the
    /// `cache.gc_interval_sec` through that path.
    pub async fn open_with_pinned(
        cache_dir: &Path,
        origins: Vec<OriginRoot>,
        max_blob_mb: u64,
        pinned: PinnedHashes,
    ) -> CacheResult<Self> {
        Self::open_full(
            cache_dir,
            origins,
            max_blob_mb,
            pinned,
            RetryPolicy::default(),
            CircuitBreakerPolicy::default(),
            None,
            Duration::ZERO,
        )
        .await
    }

    /// Open the cache with full control over policy, metrics, and GC wiring.
    /// The runtime's `build_cache` uses this directly; tests usually want
    /// [`Self::open`] or [`Self::open_with_pinned`] with their defaults.
    ///
    /// `gc_interval` controls iroh-blobs' built-in GC sweep loop (#518).
    /// [`Duration::ZERO`] disables periodic GC; any other value is forwarded
    /// to [`iroh_blobs::store::GcConfig`] and iroh-blobs spawns its own GC
    /// task on its internal runtime. Reclaimable bytes accumulate between
    /// sweeps — set the interval based on how much disk you're willing to
    /// lose to a hostile-origin amplification window.
    ///
    /// **Why iroh-blobs drives the loop instead of us:** the sweep
    /// function (`gc::gc_run_once`) lives in iroh-blobs 0.104's private
    /// `store::gc` module and is not re-exported, and `Blobs::delete`
    /// is `pub(crate)`. The only externally-reachable trigger is
    /// `Options::gc`. #520 tracks switching to a runtime-driven loop
    /// with manual on-demand GC (`admin_v1_cacheGc` / `decdn node gc`)
    /// once upstream exposes the sweep API.
    #[allow(clippy::too_many_arguments)]
    pub async fn open_full(
        cache_dir: &Path,
        origins: Vec<OriginRoot>,
        max_blob_mb: u64,
        pinned: PinnedHashes,
        retry_policy: RetryPolicy,
        circuit_breaker: CircuitBreakerPolicy,
        metrics: Option<Arc<CacheMetrics>>,
        gc_interval: Duration,
    ) -> CacheResult<Self> {
        Self::open_full_with_clock(
            cache_dir,
            origins,
            max_blob_mb,
            pinned,
            retry_policy,
            circuit_breaker,
            metrics,
            gc_interval,
            Arc::new(SystemClock::new()),
        )
        .await
    }

    /// [`Self::open_full`] with an injectable [`Clock`] driving the
    /// per-origin circuit-breaker cooldown (#963). Production goes
    /// through `open_full` (which supplies a [`SystemClock`]); tests use
    /// this to drive the breaker's cooldown deterministically with a
    /// [`crate::ManualClock`].
    #[allow(clippy::too_many_arguments, clippy::too_many_lines)] // one field per engine part
    pub async fn open_full_with_clock(
        cache_dir: &Path,
        origins: Vec<OriginRoot>,
        max_blob_mb: u64,
        pinned: PinnedHashes,
        retry_policy: RetryPolicy,
        circuit_breaker: CircuitBreakerPolicy,
        metrics: Option<Arc<CacheMetrics>>,
        gc_interval: Duration,
        clock: Arc<dyn Clock>,
    ) -> CacheResult<Self> {
        tokio::fs::create_dir_all(cache_dir)
            .await
            .map_err(|e| CacheError::Store(anyhow::Error::from(e)))?;

        // Late-bound store handle for the GC `add_protected` callback. The
        // callback is captured into `Options.gc` *before* `FsStore` exists,
        // but the cb needs to query `blobs().list()` to compute the
        // pre-sweep snapshot. Solution: build `Arc<OnceLock<FsStore>>` here,
        // capture a `Weak` into the cb, and `set` the OnceLock as soon as
        // the store handle is in hand. The strong `Arc` is moved into
        // `Inner.gc_store_handle` so its lifetime tracks the engine; on
        // engine drop the cb's `Weak::upgrade` returns `None`, which is
        // exactly what breaks the cb → `FsStore` clone → iroh-blobs actor
        // → GC task → cb cycle.
        //
        // `None` when GC is disabled — no cb is registered, so no late-
        // bind handle is needed.
        let gc_store_handle: Option<Arc<OnceLock<FsStore>>> = if gc_interval.is_zero() {
            None
        } else {
            Some(Arc::new(OnceLock::new()))
        };

        // Previous-cycle pre-sweep snapshot. The cb runs once per cycle
        // *before* `gc_run_once`, so the diff between the snapshot saved
        // last cycle and the snapshot taken this cycle is exactly the
        // hash set the previous sweep deleted (the cache crate has no
        // other public delete path: `Blobs::delete` is `pub(crate)` in
        // iroh-blobs 0.104). Bytes for that diff is what the previous
        // sweep reclaimed; we attribute it on the *current* cb fire.
        // First-cycle fires bump the runs counter but emit zero on
        // the reclaim counter because there is no prior snapshot.
        let prev_pre_sweep: Arc<Mutex<HashMap<Hash, u64>>> = Arc::new(Mutex::new(HashMap::new()));
        let partial_sizes: Arc<PartialSizeMemo> = Arc::new(Mutex::new(HashMap::new()));

        let mut options = FsStoreOptions::new(cache_dir);
        if let Some(strong) = gc_store_handle.as_ref() {
            let store_weak: Weak<OnceLock<FsStore>> = Arc::downgrade(strong);
            let prev_for_cb = Arc::clone(&prev_pre_sweep);
            let sizes_for_cb = Arc::clone(&partial_sizes);
            let metrics_for_cb = metrics.clone();
            options.gc = Some(GcConfig {
                interval: gc_interval,
                add_protected: Some(Arc::new(move |_live: &mut HashSet<Hash>| {
                    let store_weak = store_weak.clone();
                    let prev_for_cb = Arc::clone(&prev_for_cb);
                    let sizes_for_cb = Arc::clone(&sizes_for_cb);
                    let metrics_for_cb = metrics_for_cb.clone();
                    Box::pin(async move {
                        gc_protect_callback(store_weak, prev_for_cb, sizes_for_cb, metrics_for_cb)
                            .await;
                        ProtectOutcome::Continue
                    })
                })),
            });
        }

        let db_path = cache_dir.join("blobs.db");
        let store = FsStore::load_with_opts(db_path, options)
            .await
            .map_err(|e| CacheError::Store(anyhow::Error::from(e)))?;

        // Late-bind: the cb's `Weak<OnceLock<FsStore>>` can now upgrade
        // and `.get()` to reach the store handle. `set` only fails if
        // the OnceLock was already populated, which can't happen on
        // this code path (we just constructed it).
        if let Some(strong) = gc_store_handle.as_ref() {
            let _ = strong.set(store.clone());
        }

        // Saturate-on-overflow: an operator setting `max_blob_mb = u64::MAX`
        // as a de-facto "unlimited" value should still yield a usable byte cap
        // rather than overflow-wrap to zero.
        let max_blob_bytes = max_blob_mb.saturating_mul(1024 * 1024);

        let evicted_log_path = cache_dir.join("evicted.log");
        let evicted = load_evicted_log(&evicted_log_path)?;

        // Two breakers per root. Each shares the single injected clock and the
        // cache metrics handle so trip / recovery / short-circuit counters
        // land in the same encoder output as the rest of the cache group
        // (#963).
        let roots: Vec<Arc<LiveRoot>> = origins
            .into_iter()
            .zip(0u64..)
            .map(|(root, id)| {
                Arc::new(LiveRoot::new(
                    RootId(id),
                    root,
                    circuit_breaker,
                    &clock,
                    metrics.as_ref(),
                ))
            })
            .collect();
        let next_root_id = u64::try_from(roots.len()).unwrap_or(u64::MAX);

        // `checked_sub` fails only within `COLD_SEED_AGE` of the monotonic
        // clock's origin (near boot). Seeding at `opened` then still sorts at or
        // before every later access.
        let opened = Instant::now();
        let cold_seed_at = opened.checked_sub(COLD_SEED_AGE).unwrap_or(opened);

        let engine = Self {
            inner: Arc::new(Inner {
                store,
                origins: ArcSwap::from_pointee(roots),
                origins_swap: Mutex::new(()),
                next_root_id: AtomicU64::new(next_root_id),
                breaker_policy: circuit_breaker,
                breaker_clock: clock,
                max_blob_bytes,
                access_times: DashMap::new(),
                cold_seed_at,
                partial_protected: DashMap::new(),
                partial_sizes,
                pinned: ArcSwap::from(Arc::new(
                    pinned
                        .iter()
                        .map(|h| to_store_hash(*h))
                        .collect::<HashSet<Hash>>(),
                )),
                origin_held: ArcSwap::from(Arc::new(OriginHeldIndex::default())),
                rescan_slot: AtomicU8::new(RESCAN_IDLE),
                origin_probe_memo: Mutex::new(OriginProbeMemo::default()),
                root_meta_memo: Mutex::new(OriginProbeMemo::default()),
                denied: ArcSwap::from(Arc::new(HashSet::new())),
                chain_denied: ArcSwap::from(Arc::new(HashSet::new())),
                evicted: MonotoneHashSet::new(evicted),
                quarantined: DashMap::new(),
                in_use: Mutex::new(HashMap::new()),
                frequency: ArcSwap::from_pointee(None),
                admission: ArcSwap::from_pointee(
                    Arc::new(crate::policy::AlwaysAdmit) as Arc<dyn crate::policy::AdmissionPolicy>
                ),
                segments: Mutex::new(HashMap::new()),
                evicted_log_path,
                retry_policy,
                fill_registry: Arc::new(FillRegistry::with_metrics(metrics.clone())),
                metrics,
                // Bounded channel — slow consumers (e.g. a republish
                // scheduler under load) lag instead of backpressuring
                // the cache hot path. Cap of 1024 matches the dispatch
                // limiter's similar in-flight slot count; sized
                // generously enough that a steady-state pull rate above
                // 1000/s would have to also lose all subscribers for
                // the lag to actually fire.
                inserts_tx: broadcast::channel(1024).0,
                gc_store_handle,
                outboard_opens: tokio::sync::Semaphore::new(MAX_CONCURRENT_OUTBOARD_OPENS),
                own_origin_range_pulls: Arc::new(tokio::sync::Semaphore::new(
                    MAX_CONCURRENT_RANGE_PULLS,
                )),
                outboards: OutboardCache::new(
                    OUTBOARD_CACHE_BYTES,
                    OUTBOARD_CACHE_ENTRIES,
                    OUTBOARD_PAGE_BYTES,
                ),
                size_proofs: SizeProofMemo::new(SIZE_PROOF_ENTRIES),
                presence_flights: Flights::default(),
                recency_seeded: AtomicBool::new(false),
                low_disk: AtomicBool::new(false),
                outboard_flights: Flights::default(),
                origin_read_head_start_ms: AtomicU64::new(0),
                origin_read_min_bps: AtomicU64::new(0),
            }),
        };
        engine.seed_access_times_from_store().await;
        // A size proof kept ahead of a pull that never landed would otherwise
        // stay in the store with no blob to evict it.
        if let Err(err) = engine.sweep_orphan_size_proofs().await {
            tracing::warn!(error = %err.display_chain(), "size proof sweep failed at open");
        }
        Ok(engine)
    }

    /// Enter every blob already on disk into `access_times` at
    /// [`Inner::cold_seed_at`], so eviction can release content from before a
    /// restart without waiting for traffic to touch it.
    ///
    /// The seed runs before `open` returns the engine, so no access can land
    /// first; `or_insert` is defensive. The walk is [`Self::iter_hashes`], which
    /// skips refused hashes. At open only the durable evicted set is populated,
    /// so operator-evicted hashes stay out and every other stored blob enters
    /// the map. [`Self::eviction_candidates`] then filters pinned and in-use
    /// hashes as for any other entry.
    ///
    /// A failed walk logs a WARN, increments `recency_seed_failures`, and leaves
    /// the map unseeded. Open still succeeds and the cache still serves every
    /// blob, but until the next restart eviction sees only blobs accessed after
    /// open.
    async fn seed_access_times_from_store(&self) {
        let hashes = match self.iter_hashes().await {
            Ok(hashes) => hashes,
            Err(err) => {
                if let Some(m) = &self.inner.metrics {
                    m.recency_seed_failures.inc();
                }
                tracing::warn!(
                    error = %err.display_chain(),
                    "cache open: store walk failed; blobs from before this start are not \
                     eviction candidates until accessed, until the next restart \
                     (alert on decdn_cache_recency_seed_failures_total)"
                );
                return;
            }
        };
        let seeded = hashes.len();
        let seed = self.inner.cold_seed_at;
        for hash in hashes {
            self.inner.access_times.entry(hash).or_insert(seed);
        }
        self.inner.recency_seeded.store(true, Ordering::Release);
        tracing::info!(seeded, "cache open: seeded eviction recency from the store");
    }

    /// Peek the in-flight fill registry for a LIVE fill of `hash`, returning its
    /// blob `total_bytes` if one runs. ADVISORY: the serve-miss path uses it to skip
    /// the upstream header handshake when it will coalesce onto a live pull, but the
    /// authoritative own-vs-attach decision stays in [`Self::claim_fill`]. See
    /// [`FillRegistry::in_flight_total`].
    #[must_use]
    pub fn in_flight_total(&self, hash: Hash) -> Option<u64> {
        self.inner.fill_registry.in_flight_total(hash)
    }

    /// Atomically claim a serve-miss of `[offset, offset+len)` (`len == 0` = to end)
    /// of the `total`-byte blob `hash`: decide attach/own/mixed AND register any new
    /// owner session under one map-lock acquisition (no plan-then-register TOCTOU
    /// race). Returns [`FillClaim::Attach`] to coalesce wholly onto a live pull,
    /// [`FillClaim::Owner`] with a freshly-registered session covering the whole
    /// request, or [`FillClaim::Mixed`] to own a pull for a contiguous remainder while
    /// attaching a sibling for the overlap. `make_session` builds the session only on
    /// an owning branch (never built-and-dropped on a pure attach). See
    /// [`FillRegistry::claim`].
    pub fn claim_fill(
        &self,
        hash: Hash,
        offset: u64,
        len: u64,
        total: u64,
        make_session: impl FnOnce() -> Arc<FillSession>,
    ) -> FillClaim {
        self.inner
            .fill_registry
            .claim(hash, offset, len, total, make_session)
    }

    /// Register `session` as the exclusive owner of a serve-miss of
    /// `[offset, offset+len)` of the `total`-byte blob `hash`: no attach to a
    /// live fill, and no later attach to this one. Always [`FillClaim::Owner`].
    /// See [`FillRegistry::claim_exclusive`].
    pub fn claim_exclusive_fill(
        &self,
        hash: Hash,
        offset: u64,
        len: u64,
        total: u64,
        session: Arc<FillSession>,
    ) -> FillClaim {
        self.inner
            .fill_registry
            .claim_exclusive(hash, offset, len, total, session)
    }

    /// Subscribe to a stream of `Hash`es announcing hashes as they become
    /// advertisable in the local store: a whole blob that the private
    /// `pull_through` committed, or a ranged admit ([`Self::admit_bao`],
    /// [`Self::admit_bao_stream`]) that touched a fully present discovery
    /// block, whether the admit succeeded or failed partway. Used by the DHT republish scheduler (ADR
    /// 022 §STORE Flow — "When a node verifies its first 64 MiB block of blob
    /// H") to send the first publish-set to the K+3 closest peers.
    ///
    /// One hash can arrive more than once — a ranged fill announces once per
    /// block it completes — so a consumer dedupes against its own state.
    ///
    /// The channel is bounded and best-effort: lagged receivers see a
    /// [`broadcast::error::RecvError::Lagged`] on the next recv and
    /// MUST treat it as "force a full republish sweep" rather than try
    /// to backfill — the cache does not retain the missed hashes.
    #[must_use]
    pub fn subscribe_inserts(&self) -> broadcast::Receiver<Hash> {
        self.inner.inserts_tx.subscribe()
    }

    /// Atomically swap the pinned-hashes set. Called by the runtime's
    /// SIGHUP handler when `cache.pinned_hashes` changes — readers (the
    /// eviction-candidate snapshot) observe either the old or the new set,
    /// never a partial mix. Returns a [`PinDiff`] so callers can log
    /// "added X, removed Y" without re-walking either set.
    ///
    /// Takes `&PinnedHashes` rather than ownership: callers commonly
    /// want to compute the diff without giving up their own copy. The
    /// leaf [`PinnedHashes`] is converted to the engine-internal
    /// `HashSet<Hash>` (iroh-blobs store hash) here — the cold SIGHUP
    /// path, so the O(n) conversion is acceptable; the hot
    /// `is_pinned`/`eviction_candidates` lookups stay on the store hash.
    pub fn set_pinned(&self, new: &PinnedHashes) -> PinDiff {
        let new_arc = Arc::new(
            new.iter()
                .map(|h| to_store_hash(*h))
                .collect::<HashSet<Hash>>(),
        );
        let prev_arc = self.inner.pinned.swap(Arc::clone(&new_arc));
        // Counted over the store-hash sets: `to_store_hash` is a bijection
        // on the 32 bytes, so the counts equal those of the leaf sets.
        let added = new_arc.iter().filter(|h| !prev_arc.contains(*h)).count();
        let removed = prev_arc.iter().filter(|h| !new_arc.contains(*h)).count();
        PinDiff { added, removed }
    }

    /// Borrow a snapshot of the current pinned set, rebuilt as the leaf
    /// [`PinnedHashes`] (config-vocabulary hash) from the engine-internal
    /// store-hash set.
    ///
    /// **Cost:** O(n) — this allocates a fresh `HashSet` and converts
    /// every hash across the store↔leaf boundary. Call it off the hot
    /// path (it backs SIGHUP reload logging and admin snapshots, not
    /// per-request lookups).
    pub fn pinned_snapshot(&self) -> PinnedHashes {
        let set = self
            .inner
            .pinned
            .load()
            .iter()
            .map(|h| from_store_hash(*h))
            .collect::<HashSet<decdn_config_types::Hash>>();
        PinnedHashes::new(set)
    }

    /// Whether a `total_bytes`-byte blob is larger than the cap on bytes this
    /// node holds of one blob (`cache.max_blob_size_mb`; `0` is no cap). The
    /// node serves such a blob from its own origin by an exclusive fill that
    /// stores up to the cap and hands the rest to its serve leg
    /// ([`Self::claim_exclusive_fill`]).
    #[must_use]
    pub fn exceeds_held_cap(&self, total_bytes: u64) -> bool {
        self.inner.max_blob_bytes > 0 && total_bytes > self.inner.max_blob_bytes
    }

    /// The content bytes of `hash` this node may still store under its cap on
    /// bytes held of one blob: the cap less the bytes it holds. `None` when
    /// there is no cap (`0`).
    pub async fn held_room(&self, hash: Hash) -> Option<u64> {
        let cap = self.inner.max_blob_bytes;
        if cap == 0 {
            return None;
        }
        let held = self
            .present_ranges(hash)
            .await
            .map_or(0, |present| present.held_bytes());
        Some(cap.saturating_sub(held))
    }

    /// Record whether free disk on the store's volume is low, and return whether
    /// that is a change. While it is low, no fill stores bytes: an admit ends
    /// with [`CacheError::Store`], and an admit under a store budget hands its
    /// leaves to its session ([`AdmitControl::store_budget`]). Reads, evictions
    /// and garbage collection go on. The caller probes the disk; the engine
    /// starts with the flag off.
    pub fn set_low_disk(&self, low: bool) -> bool {
        self.inner.low_disk.swap(low, Ordering::Relaxed) != low
    }

    /// Whether free disk on the store's volume is low
    /// ([`Self::set_low_disk`]).
    #[must_use]
    pub fn is_low_disk(&self) -> bool {
        self.inner.low_disk.load(Ordering::Relaxed)
    }

    /// Is `hash` currently pinned? Cheap O(1) lookup against the live set.
    pub fn is_pinned(&self, hash: Hash) -> bool {
        self.inner.pinned.load().contains(&hash)
    }

    /// Rebuild the origin-held discovery index (#1130): the hashes this node
    /// can serve from a configured origin *before* any pull-through, so the
    /// serve path and DHT-announce can advertise them. The set is the union of
    ///
    /// - every enumerable origin's [`Origin::enumerate`](crate::origin::Origin::enumerate) listing (the local
    ///   filesystem walks its `.decdn` tree; HTTP/S3 enumerate to nothing), and
    /// - operator `pinned_hashes` the origin chain actually has (the remote
    ///   discovery path — HTTP has no listing, S3's is deliberately not walked,
    ///   so the pin list is their advertisement set),
    ///
    /// each mapped to its total byte size and filtered through [`Self::refuses`]
    /// so denied/blacklisted content is never advertised. The walk tries every
    /// root, as a miss in [`ANY_NAMESPACE`] does. Rebuilt wholesale and
    /// swapped atomically (like `pinned`): a concurrent reader sees the old or
    /// the new map, never a partial one.
    ///
    /// A candidate whose probe *faults* — a transport error, or the walk
    /// overrunning the probe timeout — keeps whatever size the previous index
    /// held for it instead of being dropped alongside the genuinely-absent. A
    /// fault is not an authoritative absence, and dropping on one shrinks the
    /// announce set for a whole rescan interval on a throttle window the origin
    /// recovers from in seconds. An origin that faults indefinitely therefore
    /// keeps a carried entry for as long as it keeps faulting; that is the
    /// intended trade, and the serve path answers from the live origin either
    /// way. Only a *retry-eligible* fault carries forward — a permanent one (a
    /// revoked ACL, a symlink escape) reads the same on every pass, so carrying
    /// it would advertise content this node can never serve until an operator
    /// intervenes. Faults are counted
    /// on `decdn_cache_origin_probe_failures_total` and reported to the DHT seed
    /// paths through [`Self::origin_held_snapshot`].
    ///
    /// An origin whose `enumerate` fails is the coarser version of the same
    /// thing: it contributes no candidates, so its hashes leave the index with
    /// no per-hash fault and nothing to carry forward. Only operator pins naming
    /// them survive. That leg counts on
    /// `decdn_cache_origin_enumerate_failures_total` and rides the same
    /// snapshot.
    ///
    /// Every adapter reserves [`Origin::read_prefix`](crate::origin::Origin::read_prefix)'s `Ok(None)` for an
    /// authoritative absence (a genuine 404): an HTTP or S3 5xx/408/429
    /// surfaces as a transient fault and carries forward, a permission decline
    /// as a permanent one, so no outage is dropped here as an absence.
    ///
    /// **Cost:** one `.meta` prefix read per root per deduped candidate, up
    /// to the first root that holds it: every listed entry and every pin,
    /// including the ones that resolve absent and never enter the index. Each
    /// read is at most [`decdn_bao_range::MAX_META_HEADER_BYTES`]. Runs off the hot path
    /// at the configured rescan cadence (startup / interval / reload), never
    /// per request.
    ///
    /// One pass at a time, with any number of triggers arriving during a pass
    /// collapsing into a single rerun. A trigger that finds a pass in flight
    /// returns immediately rather than awaiting it, so a walk that outruns the
    /// cadence cannot accumulate a backlog of waiters — and one rerun covers
    /// every trigger it coalesced, because the next pass re-derives everything
    /// from scratch.
    pub async fn rescan_origins(&self) {
        if !self.claim_rescan_slot() {
            // A pass owns the slot and will take another one for this request.
            return;
        }
        // RAII: a panic inside the walk would otherwise strand the slot and
        // disable every later rescan for the process lifetime.
        let mut guard = RescanSlotGuard {
            slot: &self.inner.rescan_slot,
            armed: true,
        };
        loop {
            self.rescan_once().await;
            if self
                .inner
                .rescan_slot
                .compare_exchange(
                    RESCAN_RUNNING,
                    RESCAN_IDLE,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .is_ok()
            {
                // Released cleanly with nothing queued. The guard must not store
                // again: a trigger may already have claimed the slot.
                guard.armed = false;
                return;
            }
            // The CAS can only fail because a trigger arrived, so consume it and
            // take another pass.
            self.inner
                .rescan_slot
                .store(RESCAN_RUNNING, Ordering::Release);
        }
    }

    /// Take the rescan slot, or register a rerun behind whoever holds it.
    ///
    /// Returns whether the caller owns the slot and must do the work. A request
    /// is never lost: it either claims the slot or moves it to `RESCAN_QUEUED`,
    /// and the running pass's release is a compare-exchange that fails if one
    /// landed first.
    fn claim_rescan_slot(&self) -> bool {
        loop {
            match self.inner.rescan_slot.compare_exchange_weak(
                RESCAN_IDLE,
                RESCAN_RUNNING,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(RESCAN_RUNNING) => {
                    if self
                        .inner
                        .rescan_slot
                        .compare_exchange_weak(
                            RESCAN_RUNNING,
                            RESCAN_QUEUED,
                            Ordering::AcqRel,
                            Ordering::Acquire,
                        )
                        .is_ok()
                    {
                        return false;
                    }
                }
                // Already queued — that pass has not taken its snapshot yet, so
                // it covers this request too.
                Err(RESCAN_QUEUED) => return false,
                // Spurious failure or a state change under us; re-read and retry.
                Err(_) => {}
            }
        }
    }

    /// One rescan pass: gather candidates, resolve them, publish the index.
    async fn rescan_once(&self) {
        self.tidy_store().await;
        let (candidates, enumerate_failures) = self.rescan_candidates().await;
        let RescanResolution {
            held,
            faults,
            carried,
            unpublished,
        } = self.resolve_candidates(candidates).await;

        let count = held.len();
        self.inner.origin_held.store(Arc::new(OriginHeldIndex {
            held,
            probe_faults: faults,
            enumerate_failures,
        }));
        self.report_rescan(count, faults, carried, enumerate_failures, unpublished);
        tracing::debug!(count, "rescan_origins: refreshed origin-held index");
    }

    /// Count and log what one rescan could not resolve: probe faults (of
    /// which `carried` kept an older entry), failed listings, and listed
    /// `.meta` objects gone by the time they were read. `count` is the size
    /// of the new index.
    fn report_rescan(
        &self,
        count: usize,
        faults: u64,
        carried: u64,
        enumerate_failures: u64,
        unpublished: u64,
    ) {
        if let Some(m) = &self.inner.metrics {
            if faults > 0 {
                m.origin_probe_failures.inc_by(faults);
            }
            if enumerate_failures > 0 {
                m.origin_enumerate_failures.inc_by(enumerate_failures);
            }
            if unpublished > 0 {
                m.size_proof_origin_missing.inc_by(unpublished);
            }
        }
        if unpublished > 0 {
            tracing::warn!(
                unpublished,
                "rescan_origins: listed `.meta` objects were gone when the rescan read them, \
                 so the node neither advertises nor serves them; run `decdn origin index` \
                 if they should be served"
            );
        }
        if faults > 0 {
            tracing::warn!(
                faults,
                carried,
                count,
                "rescan_origins: origin size probes faulted; carried the previous \
                 index entry forward where there was one. Candidates with no \
                 previous entry are absent from the announce set until a rescan \
                 resolves them"
            );
        }
    }

    /// The store upkeep each rescan runs first: lift the quarantines GC
    /// reclaimed, and delete the size proof tags of blobs the store no longer
    /// holds ([`Self::sweep_orphan_size_proofs`]).
    async fn tidy_store(&self) {
        self.lift_reclaimed_quarantines().await;
        if let Err(err) = self.sweep_orphan_size_proofs().await {
            tracing::warn!(error = %err.display_chain(), "size proof sweep failed in a rescan");
        }
    }

    /// Every hash [`Self::rescan_origins`] considers: each enumerable origin's
    /// listing plus the operator pin set. Each hash says whether a listing
    /// named it ([`RescanCandidate::listed`]).
    ///
    /// The pin set is snapshotted here rather than read inside the probe loop,
    /// so its `ArcSwap` guard is not held across a probe await.
    ///
    /// Also returns how many origins failed to enumerate. Such an origin
    /// contributes nothing this pass — its hashes are never probed, so they
    /// carry no per-hash fault and simply leave the index. Only the operator
    /// pins naming them survive.
    async fn rescan_candidates(&self) -> (Vec<RescanCandidate>, u64) {
        let mut candidates: Vec<RescanCandidate> = Vec::new();
        let mut enumerate_failures = 0u64;
        let roots = self.inner.origins.load_full();
        for live in roots.iter() {
            let origin = &live.root.origin;
            match origin.enumerate().await {
                Ok(hashes) => candidates.extend(
                    hashes
                        .into_iter()
                        .map(|hash| RescanCandidate { hash, listed: true }),
                ),
                Err(err) => {
                    enumerate_failures = enumerate_failures.saturating_add(1);
                    tracing::warn!(
                        origin = ?origin.kind(),
                        error = %format_args!("{err:#}"),
                        "rescan_origins: enumerate failed; every hash discoverable \
                         only through this origin leaves the announce set until a \
                         later rescan lists it"
                    );
                }
            }
        }
        candidates.extend(
            self.inner
                .pinned
                .load()
                .iter()
                .map(|&hash| RescanCandidate {
                    hash,
                    listed: false,
                }),
        );
        (candidates, enumerate_failures)
    }

    /// Resolve each candidate against the origin chain for
    /// [`Self::rescan_origins`], deduping so a hash is probed once.
    ///
    /// One `.meta` read per root per deduped candidate, through
    /// [`Self::probe_origin_chain`].
    ///
    /// The presence memo, the per-root header memo and the kept size-proof
    /// memo are deliberately bypassed: an enumeration is as large as the
    /// origin's listing, and the memos are bounded maps that evict a live
    /// entry once full, so walking a
    /// rescan through them would push out the serve path's warm answers. The
    /// store walk in the DHT seed does go through the presence memo, because it
    /// asks the same question the serve gate asks about the same hashes
    /// moments later.
    ///
    /// Each candidate is bounded by [`RESCAN_PROBE_TIMEOUT`], not by
    /// `cache.origin_probe_timeout_ms` — that knob exists to stop a slow origin
    /// stalling the serve hot path, and a bulk walk answering nothing on the
    /// critical path has no reason to be that impatient. A candidate that
    /// overruns is a fault like any other, so borrowing the tighter budget would
    /// turn a merely slow origin into an empty index on a cold boot.
    async fn resolve_candidates(&self, candidates: Vec<RescanCandidate>) -> RescanResolution {
        // `load_full` rather than holding the `ArcSwap` guard: the guard would
        // be held across every probe await below, which is the long-lived-guard
        // case arc-swap tells callers to avoid.
        let previous = self.inner.origin_held.load_full();
        let mut out = RescanResolution::default();
        // Dedupe on a `seen` set, not on `held`: a candidate that resolves
        // `Absent`, or faults with nothing to carry forward, never lands in
        // `held`, and every origin's listing is concatenated with the pin set —
        // so keying off `held` re-probes those hashes once per duplicate and
        // counts one fault per probe.
        let mut seen: HashSet<Hash> = HashSet::new();
        // Listings come before pins, so a hash that is both is seen as listed.
        for RescanCandidate { hash, listed } in candidates {
            if self.refuses(hash) || !seen.insert(hash) {
                continue;
            }
            let probe = self
                .probe_origin_chain(hash, ANY_NAMESPACE, RESCAN_PROBE_TIMEOUT, WalkFor::Rescan)
                .await;
            match probe.presence {
                OriginPresence::Present(size) => {
                    out.held.insert(hash, size);
                }
                // A pin can name a hash the origin does not hold. A listing
                // names a `.meta` that existed, so a listed hash that reads
                // absent was removed in between.
                OriginPresence::Absent => {
                    if listed {
                        out.unpublished = out.unpublished.saturating_add(1);
                        tracing::debug!(
                            %hash,
                            "rescan_origins: listed `.meta` was gone when read"
                        );
                    }
                }
                OriginPresence::Fault | OriginPresence::OverBudget => {
                    out.faults = out.faults.saturating_add(1);
                    // Carry forward only what a later pass might resolve. A
                    // permanent fault — a revoked ACL, a symlink escape — will
                    // read the same way on every rescan, so carrying it keeps the
                    // hash advertised for the process lifetime while the serve
                    // path refuses every request for it.
                    if !probe.transient {
                        continue;
                    }
                    if let Some(size) = previous.held.get(&hash).copied() {
                        out.held.insert(hash, size);
                        out.carried = out.carried.saturating_add(1);
                    }
                }
            }
        }
        out
    }

    /// The hashes in the origin-held index (#1130) together with what the rescan
    /// that built it could not resolve, read from one load of the index.
    ///
    /// The only way to read the announce set, deliberately: the origin-held half
    /// of a DHT seed has no other error channel. A probe fault either carries an
    /// older entry forward or leaves the candidate out of the set, a failed
    /// enumeration drops a whole origin's listing, and the seed cannot tell
    /// either from an origin that genuinely stopped holding the content.
    /// Returning the counts with the hashes — from one load, so a truncated set
    /// can never be paired with a later healthy rescan's counts — is what stops a
    /// caller from reporting a short set as a complete one.
    ///
    /// `hashes` is filtered through the **live** [`Self::refuses`] set: the index
    /// is only a per-rescan snapshot, so a hash blacklisted / evicted / denied
    /// *after* the last rescan is still in it — but must never be announced. The
    /// live filter closes that window without waiting for the next rescan.
    pub fn origin_held_snapshot(&self) -> OriginHeldReport {
        let index = self.inner.origin_held.load();
        OriginHeldReport {
            hashes: index
                .held
                .keys()
                .copied()
                .filter(|h| !self.refuses(*h))
                .collect(),
            probe_faults: index.probe_faults,
            enumerate_failures: index.enumerate_failures,
        }
    }

    /// Total byte size of `hash` if this node can serve it from a configured
    /// origin (#1130), else `None`. Backs the advertised answer for
    /// origin-held content — `Some` means "advertise and serve" — resolved
    /// from the last [`Self::rescan_origins`] with no per-request I/O.
    ///
    /// Returns `None` for a [`Self::refuses`]-listed hash even if the snapshot
    /// still holds it: the index is rebuilt only on rescan, so a hash
    /// blacklisted / evicted / denied since the last rescan would otherwise be
    /// advertised (DHT-announced) for content the serve path would
    /// refuse. The live refusal check is the authority.
    pub fn origin_held_size(&self, hash: Hash) -> Option<u64> {
        if self.refuses(hash) {
            return None;
        }
        self.inner.origin_held.load().held.get(&hash).copied()
    }

    /// Walk the origin roots that serve `ns` for `hash`, distinguishing a
    /// genuine negative from a backend fault. `walk` says what the walk is
    /// for, which decides its use of the per-root header memo and the
    /// presence-read budget ([`WalkFor`]).
    ///
    /// Each root is asked for the header of its `.meta` object
    /// ([`Self::live_root_read`]): one prefix read of at most
    /// [`decdn_bao_range::MAX_META_HEADER_BYTES`]. The header states the
    /// blob's size beside its proof, and the proof is verified against
    /// `hash` at that size.
    ///
    /// - ANY root serving a header that parses and verifies is
    ///   `Present(size)`: the first such answer wins, in root order;
    /// - failing that, ANY root answering `Err(_)` (a transport error, a
    ///   permanent fault or an open breaker), or serving a `.meta` that does
    ///   not parse or verify, or the whole walk overrunning `timeout`, is
    ///   `Fault`;
    /// - ahead of `Fault`, ANY root a request could not read for want of
    ///   presence-read budget makes the answer `OverBudget`, and so does an
    ///   overrun of a walk that waited for a listing;
    /// - only when every routed root answered `Ok(None)` or does not list the
    ///   hash, or no root serves `ns` at all (a node that genuinely holds
    ///   nothing), is the answer `Absent`. This is deliberately the
    ///   lowest-precedence outcome: if at least one root is unreachable and
    ///   none confirmed the object, the honest answer is "unknown", never an
    ///   authoritative `NotFound`.
    ///
    /// One `timeout` covers the whole walk rather than resetting per root,
    /// so a chain of slow roots cannot add up past the caller's budget.
    /// Each read runs once under its root's presence breaker, with no retry
    /// ([`Self::header_guard`]): a fault fails fast and leaves the time to
    /// the next root. Only the first root read live counts its overrun
    /// against its breaker, and none does once the walk waited for a listing;
    /// a later root had only the time the earlier ones left. A walk that
    /// overruns keeps the cause an earlier root gave.
    ///
    /// A `Fault` also says whether it is worth waiting out
    /// ([`ChainProbe::transient`]): `true` when at least one root failed with
    /// a retry-eligible error, or the walk hit its ceiling. A `Fault` built only
    /// from [`crate::OriginPullError::Permanent`] or a broken object (a symlink
    /// escape, a permission denied, an HTTP 4xx, a header that does not parse
    /// or verify) will still be there on the next pass and the one after, so a
    /// caller that would otherwise hold state open on the strength of "this
    /// might come back" must not. It also carries the walk's first
    /// operator-actionable per-root error ([`ChainProbe::cause`]) for the
    /// caller's log.
    ///
    /// Reads no data object and no outboard. Walks the roots the engine
    /// serves when it starts.
    async fn probe_origin_chain(
        &self,
        hash: Hash,
        ns: NamespaceId,
        timeout: Duration,
        walk: WalkFor,
    ) -> ChainProbe {
        let roots = self.inner.origins.load_full();
        self.probe_roots(&roots, hash, ns, timeout, walk).await
    }

    /// [`Self::probe_origin_chain`] over the snapshot `roots`.
    async fn probe_roots(
        &self,
        roots: &[Arc<LiveRoot>],
        hash: Hash,
        ns: NamespaceId,
        timeout: Duration,
        walk: WalkFor,
    ) -> ChainProbe {
        // One deadline for the whole walk. The first live read has the whole
        // budget, so its overrun counts against its breaker. A later one gets
        // only what the earlier ones left, so its overrun does not.
        let at = tokio::time::Instant::now() + timeout;
        let mut cause = None;
        let mut kept_permanent_cause = false;
        let mut any_transient = false;
        let mut first_live_read = true;
        let mut over_budget = false;
        // Whether the wait for a listing took some of the walk's time, at this
        // root or an earlier one.
        let mut waited = false;
        for live in roots {
            if !live.root.routes(&ns) {
                continue;
            }
            let origin = &live.root.origin;
            let memoised = if walk.memoises() {
                self.memoised_root(hash, live.id)
            } else {
                None
            };
            let read = if let Some(read) = memoised {
                read
            } else {
                if walk == WalkFor::Request {
                    let unproven = self.unproven_read(live, hash, at).await;
                    waited |= unproven.waited;
                    match unproven.verdict {
                        UnprovenVerdict::Read => {}
                        UnprovenVerdict::Absent => continue,
                        UnprovenVerdict::Refuse => {
                            over_budget = true;
                            continue;
                        }
                    }
                }
                let deadline = Deadline {
                    at,
                    charge: first_live_read && !waited,
                };
                first_live_read = false;
                match self
                    .live_root_read(hash, live, &live.presence_breaker, deadline)
                    .await
                {
                    Ok(read) => {
                        if walk.memoises() {
                            self.memoise_root(hash, live.id, read.clone());
                        }
                        read
                    }
                    // A ceiling the root overran says nothing about whether it
                    // would answer given longer, so it is the waitable kind.
                    // The walk ends here, and an earlier root's cause stands.
                    Err(last) => {
                        // The wait for a listing took some of the read's time,
                        // so the overrun is the budget's doing.
                        if waited {
                            over_budget = true;
                            self.count_unseen_budget_refusal();
                        }
                        any_transient = true;
                        if cause.is_none() {
                            let last = last.map_or_else(String::new, |e| format!(" ({e})"));
                            cause = Some(format!(
                                "{:?} origin: the origin chain walk overran {timeout:?}{last}",
                                origin.kind()
                            ));
                        }
                        break;
                    }
                }
            };
            let (fault, transient) = match read {
                RootRead::Present(meta) => {
                    return ChainProbe {
                        presence: OriginPresence::Present(meta.header.size),
                        transient: false,
                        cause: None,
                        proof: Some(meta.header.size_proof.clone()),
                    };
                }
                RootRead::Absent => continue,
                RootRead::Fault { transient, cause } => (cause, transient),
            };
            tracing::debug!(
                %hash,
                kind = ?origin.kind(),
                error = %fault,
                transient,
                "origin presence read faulted; checking remaining origins",
            );
            // Keep the first non-transient cause: it is the
            // operator-actionable one, and a later origin's transient
            // fault must not shadow it.
            if !kept_permanent_cause {
                kept_permanent_cause = !transient;
                cause = Some(format!("{:?} origin: {fault}", origin.kind()));
            }
            any_transient |= transient;
        }
        ChainProbe::without_presence(cause, any_transient, over_budget)
    }

    /// Read the `.meta` header of `hash` from the root `live` once, under
    /// `breaker`, one of the root's two, with no retry, within `deadline`.
    ///
    /// `Ok(Absent)` for no object; `Ok(Present)` for a header that parses and
    /// whose size proof verifies against `hash`; `Ok(Fault)` for a read error
    /// or a header that does not parse or verify. `Err(last)` when the read
    /// overran `deadline`, with the last attempt's error.
    async fn live_root_read(
        &self,
        hash: Hash,
        live: &LiveRoot,
        breaker: &Arc<OriginBreaker>,
        deadline: Deadline,
    ) -> Result<RootRead, Option<String>> {
        let key = decdn_bao_range::meta_key(&hash.to_hex());
        let max = u64::try_from(decdn_bao_range::MAX_META_HEADER_BYTES).unwrap_or(u64::MAX);
        let origin = &live.root.origin;
        let read = self
            .header_guard(breaker)
            .run(hash, Some(deadline), || origin.read_prefix(&key, max))
            .await;
        match read {
            Ok(None) => Ok(RootRead::Absent),
            Ok(Some(prefix)) => Ok(match parse_root_meta(hash, key, &prefix) {
                Ok(meta) => RootRead::Present(Arc::new(meta)),
                Err(cause) => RootRead::Fault {
                    transient: false,
                    cause,
                },
            }),
            Err(ReadFailure::Origin(e)) => Ok(RootRead::Fault {
                transient: e.is_transient(),
                cause: format!("{e:#}"),
            }),
            Err(ReadFailure::Deadline { last }) => Err(last),
        }
    }

    /// Spend both presence-read budgets of every root for the next `hold`
    /// ([`Self::origin_presence_for_request`]), so a test asserts on spent
    /// budgets without racing their refill.
    #[cfg(any(test, feature = "test-util"))]
    pub fn spend_presence_budgets(&self, hold: Duration) {
        let until = tokio::time::Instant::now() + hold;
        for live in self.inner.origins.load().iter() {
            live.budget.spend_unseen(until);
            live.budget.spend_known(until);
        }
    }

    /// Whether a request's walk may read the `.meta` of `hash` at `live`,
    /// waiting no later than `until` for a listing
    /// ([`Self::origin_presence_for_request`]).
    async fn unproven_read(
        &self,
        live: &LiveRoot,
        hash: Hash,
        until: tokio::time::Instant,
    ) -> UnprovenRead {
        let origin = &live.root.origin;
        if matches!(origin.kind(), OriginKind::Filesystem) {
            return UnprovenRead {
                verdict: UnprovenVerdict::Read,
                waited: false,
            };
        }
        // Held content first, so that demand for it leaves the unseen budget
        // to hashes the node does not know.
        if self.holds_any(hash).await {
            return UnprovenRead {
                verdict: self.known_read(live),
                waited: false,
            };
        }
        if live.budget.take_unseen(tokio::time::Instant::now()) {
            return UnprovenRead {
                verdict: UnprovenVerdict::Read,
                waited: false,
            };
        }
        let (listed, waited) = match live.budget.standing(&hash) {
            Some(listed) => (listed, false),
            None => (
                tokio::time::timeout_at(until, live.budget.listed(origin, hash))
                    .await
                    .unwrap_or(Listed::Unknown),
                true,
            ),
        };
        let verdict = match listed {
            Listed::Yes => self.known_read(live),
            Listed::No => {
                if let Some(m) = &self.inner.metrics {
                    m.origin_presence_listed_absent.inc();
                }
                UnprovenVerdict::Absent
            }
            Listed::Unknown => {
                self.count_unseen_budget_refusal();
                UnprovenVerdict::Refuse
            }
        };
        UnprovenRead { verdict, waited }
    }

    /// Whether a request's walk may read the `.meta` of a hash that the node
    /// holds or that the listing of `live` names. `Refuse` when the root's
    /// budget for such reads is spent.
    fn known_read(&self, live: &LiveRoot) -> UnprovenVerdict {
        if live.budget.take_known(tokio::time::Instant::now()) {
            UnprovenVerdict::Read
        } else {
            if let Some(m) = &self.inner.metrics {
                m.origin_presence_known_budget_refusals.inc();
            }
            UnprovenVerdict::Refuse
        }
    }

    /// Count one root that a request's walk could not read for want of budget
    /// for unseen hashes.
    fn count_unseen_budget_refusal(&self) {
        if let Some(m) = &self.inner.metrics {
            m.origin_presence_budget_refusals.inc();
        }
    }

    /// Whether this node already knows `hash` as content: a pin, an entry of
    /// the origin-held index, or any bytes in the store. A store fault counts
    /// as not held.
    async fn holds_any(&self, hash: Hash) -> bool {
        use iroh_blobs::api::blobs::BlobStatus;
        if self.is_pinned(hash) || self.origin_held_size(hash).is_some() {
            return true;
        }
        match self.inner.store.blobs().status(hash).await {
            Ok(BlobStatus::Complete { .. } | BlobStatus::Partial { .. }) => true,
            Ok(BlobStatus::NotFound) => false,
            Err(err) => {
                tracing::debug!(
                    %hash,
                    error = %err,
                    "store status failed; the hash counts as not held"
                );
                false
            }
        }
    }

    /// The memoised answer of the root `root` for `hash`, or `None` to read
    /// it live.
    fn memoised_root(&self, hash: Hash, root: RootId) -> Option<RootRead> {
        self.root_memo_lock().get((hash, root), Instant::now())
    }

    /// Lock the per-root header memo, recovering a poisoned mutex as
    /// [`Self::probe_memo_lock`] does.
    fn root_memo_lock(
        &self,
    ) -> std::sync::MutexGuard<'_, OriginProbeMemo<(Hash, RootId), RootRead>> {
        self.inner
            .root_meta_memo
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// The `.meta` header of `hash` at the root `live`, for a range open: the
    /// memoised `Present` or `Absent`, or one live read under the probe
    /// timeout. A memoised `Fault` reads live too, so a fill already running
    /// tries the root again, and the fault stays memoised for the presence
    /// walk; any other live answer is memoised. A live read that overruns is
    /// a transient fault.
    async fn root_meta_for_range(&self, hash: Hash, live: &LiveRoot) -> RootRead {
        let ix = live.id;
        let memoised = self.memoised_root(hash, ix);
        if let Some(read @ (RootRead::Present(_) | RootRead::Absent)) = memoised {
            return read;
        }
        let timeout = self.probe_memo_lock().timeout();
        let deadline = Deadline {
            at: tokio::time::Instant::now() + timeout,
            charge: true,
        };
        let read = match self
            .live_root_read(hash, live, &live.breaker, deadline)
            .await
        {
            Ok(read) => read,
            Err(last) => RootRead::Fault {
                transient: true,
                cause: format!(
                    "the `.meta` read overran {timeout:?}{}",
                    last.map_or_else(String::new, |e| format!(" ({e})"))
                ),
            },
        };
        if memoised.is_none() {
            self.memoise_root(hash, ix, read.clone());
        }
        read
    }

    /// The namespaces this node's origin roots serve: the union of every
    /// root's list, sorted and deduplicated.
    #[must_use]
    pub fn origin_namespaces(&self) -> Vec<NamespaceId> {
        let mut out: Vec<NamespaceId> = self
            .inner
            .origins
            .load()
            .iter()
            .flat_map(|live| live.root.namespaces.iter().copied())
            .collect();
        out.sort_unstable();
        out.dedup();
        out
    }

    /// Each namespace of [`Self::origin_namespaces`] in which
    /// [`Self::origin_presence`] answers `Present` for `hash`, in order.
    /// Walks share the per-root header memo, so each root is read at most
    /// once.
    pub async fn origin_namespaces_holding(&self, hash: Hash) -> Vec<NamespaceId> {
        self.namespaces_holding(hash, WalkFor::Node).await
    }

    /// [`Self::origin_namespaces_holding`] for a request from the network,
    /// whose sender has not paid: each live read of a remote root spends that
    /// root's presence-read budgets, as [`Self::origin_presence_for_request`]
    /// does. A namespace whose roots the node may not read now is left out.
    pub async fn origin_namespaces_holding_for_request(&self, hash: Hash) -> Vec<NamespaceId> {
        self.namespaces_holding(hash, WalkFor::Request).await
    }

    /// Each namespace of [`Self::origin_namespaces`] in which a walk for
    /// `walk` answers `Present` for `hash`, in order.
    async fn namespaces_holding(&self, hash: Hash, walk: WalkFor) -> Vec<NamespaceId> {
        let mut out = Vec::new();
        for ns in self.origin_namespaces() {
            if matches!(
                self.origin_presence_with_proof(hash, ns, false, walk).await,
                OriginPresence::Present(_)
            ) {
                out.push(ns);
            }
        }
        out
    }

    /// Whether an origin root that serves `ns` holds `hash`, and its proven
    /// size, distinguishing a genuine negative from a backend fault (#1766).
    /// Callers must NOT treat a fault as an authoritative absence.
    ///
    /// A non-zero `ns` walks only the roots whose namespaces list it;
    /// [`ANY_NAMESPACE`] walks every root.
    ///
    /// The `origin_held` index covers fs enumeration ∪ pins only (http/s3 do
    /// not list), so this is the answer for a non-pinned bucket object.
    /// Callers consult [`Self::origin_held_size`] first (zero I/O) and fall
    /// back here on its miss.
    ///
    /// The answer is each root's `.meta` header, which states the size beside
    /// its proof: the live walk reads at most one header prefix per root and
    /// nothing else (no data object, no outboard). A verified proof is kept
    /// in the engine's size-proof memo, so [`Self::size_proof`] then answers
    /// that size with no further origin read. A refused hash
    /// ([`Self::refuses`]) is `Absent` with no read.
    ///
    /// A memo hit returns with no I/O. On a miss one live walk runs per hash
    /// at a time (a concurrent caller waits for it and takes its memoised
    /// answer) under a `cache.origin_probe_timeout_ms` ceiling. Each root's
    /// answer is memoised per `(hash, root)` too, so a walk in another
    /// namespace reads no root twice. This layer decides what to remember:
    ///
    /// - `Present(size)` is memoised under the positive TTL;
    /// - `Fault` (a transport error, a header that does not parse or verify,
    ///   or the walk overrunning its ceiling) is memoised under the fault TTL
    ///   (#1789 item 6). The memo is keyed per hash, so this bounds repeat
    ///   reads OF THE SAME HASH to one live walk per fault TTL: the
    ///   common shape when a client retries a request against a failing
    ///   origin. It does not bound namespace-wide load: during an outage, N
    ///   distinct hashes still cost N live walks per window. The TTL is graded
    ///   against its neighbours and the config resolver enforces
    ///   `negative <= fault <= positive`: patient enough that a retried hash
    ///   is not re-read as often as an absence, eager enough that a recovered
    ///   origin is noticed soon — a memoised fault costs client-visible
    ///   availability for as long as it stands.
    /// - `Absent` (every routed root answered `Ok(None)`, or a request's walk
    ///   found the hash missing from a root's listing, or none serves the
    ///   namespace: a node with nothing configured genuinely holds nothing,
    ///   which is not transient) is memoised under the short negative TTL.
    ///   Every adapter reserves `Ok(None)` for an authoritative absence (a
    ///   genuine 404): an outage or a permission decline is an `Err`, which
    ///   reaches the `Fault` arm instead, so this arm never caches a 5xx as
    ///   an absence.
    ///
    /// A ranged read that faults after a `Present` answer (an outboard cut
    /// short, a missing or stale source) marks the root's header memo
    /// `Fault` and drops the memoised presence answers of the hash
    /// ([`Self::origin_range_wire`]), so the next walk answers `Fault` from
    /// that root with no read, and a broken publish costs one refused stream
    /// per fault TTL, not one per open.
    ///
    /// Each root's read runs once under its presence breaker, inside the
    /// ceiling. Only the first live read's overrun counts against its breaker.
    pub async fn origin_presence(&self, hash: Hash, ns: NamespaceId) -> OriginPresence {
        self.origin_presence_with_proof(hash, ns, false, WalkFor::Node)
            .await
    }

    /// [`Self::origin_presence`] for a request from the network, whose sender
    /// has not paid: a live read of a remote root spends its presence-read
    /// budget, so a flood of unseen hashes cannot run up the backend's bill.
    ///
    /// Past the budget, the root's listing answers: a hash it does not name
    /// is `Absent` with no read, and one it names is worth a read. A root
    /// with no listing refuses: the answer is `OverBudget`, since the root may
    /// hold the blob, and it is not memoised, so a retry is read as soon as
    /// the budget allows. A hash this node already holds, in its store, its
    /// pins or its origin-held index, is worth a read too. The reads of held
    /// and listed hashes spend a second, larger budget of the root, and past
    /// that one the answer is also `OverBudget`. A filesystem root has no
    /// budget, because its reads cost nothing.
    pub async fn origin_presence_for_request(&self, hash: Hash, ns: NamespaceId) -> OriginPresence {
        self.origin_presence_with_proof(hash, ns, false, WalkFor::Request)
            .await
    }

    /// [`Self::origin_presence`]. With `need_proof`, a memoised `Present`
    /// whose proof the size-proof memo no longer keeps runs the live walk
    /// again, so the caller finds the proof kept on return.
    async fn origin_presence_with_proof(
        &self,
        hash: Hash,
        ns: NamespaceId,
        need_proof: bool,
        walk: WalkFor,
    ) -> OriginPresence {
        if self.refuses(hash) {
            return OriginPresence::Absent;
        }
        // No root routes `ns`: the answer costs no read, so it is not
        // memoised either. A flood of unrouted namespaces never touches the
        // memo.
        if !routes_any(&self.inner.origins.load(), &ns) {
            return OriginPresence::Absent;
        }
        if let Some(presence) = self.memoised_presence(hash, ns, need_proof) {
            return presence;
        }
        // One live walk per hash: a concurrent caller waits here, then finds
        // the walk's answer in the memo.
        let flight = self.presence_flight(hash);
        let _walking = flight.lock().await;
        if let Some(presence) = self.memoised_presence(hash, ns, need_proof) {
            return presence;
        }
        let now = Instant::now();
        let timeout = self.probe_memo_lock().timeout();
        // Live walk off the memo lock (never hold it across the await). A
        // root's memoised `Present` carries its proof, so the walk reads the
        // header memo even when the caller needs the proof.
        let roots = self.inner.origins.load_full();
        let probe = self.probe_roots(&roots, hash, ns, timeout, walk).await;
        let presence = probe.presence;
        if let (OriginPresence::Present(size), Some(proof)) = (presence, &probe.proof) {
            // Into the memo before the presence answer, so a caller that sees
            // `Present` finds the proof.
            self.inner
                .size_proofs
                .insert(hash, size, proof.clone(), false);
        }
        let memo_presence = match presence {
            OriginPresence::Present(size) => Presence::Present(size),
            OriginPresence::Absent => Presence::Absent,
            OriginPresence::Fault => {
                self.log_presence_fault(hash, &probe);
                Presence::Fault
            }
            // It says nothing about the hash, so a retry must not meet it
            // again from the memo. A flood causes one for each of its hashes,
            // so it logs at debug, and `origin_presence_budget_refusals` and
            // `origin_presence_known_budget_refusals` carry the signal.
            OriginPresence::OverBudget => {
                tracing::debug!(
                    %hash,
                    cause = probe.cause.as_deref().unwrap_or("none"),
                    "origin presence read refused: a presence-read budget is spent"
                );
                return presence;
            }
        };
        // A swap during the walk may have changed the routing the answer was
        // read under, so only an answer over the current roots is memoised.
        // The check runs under the memo lock, and `set_origins` publishes the
        // new roots before it clears the memo under the same lock, so a stale
        // answer is either refused here or cleared there. An answer no root
        // routed is free to recompute and is not memoised.
        let mut memo = self.probe_memo_lock();
        if Arc::ptr_eq(&roots, &*self.inner.origins.load()) && routes_any(&roots, &ns) {
            memo.insert((hash, ns), memo_presence, now);
        }
        presence
    }

    /// Log the `Fault` a walk ended on.
    ///
    /// Warn rather than debug: the memo answers the repeats, so this fires at
    /// most once per hash per fault TTL — and it is the only record that this
    /// node is about to refuse serves and answer opens with "not held" for
    /// content it may well hold. It names the walk's first
    /// operator-actionable per-origin error, so a permanent fault (a symlink
    /// escape, a permission denied, a broken size proof) shows at the default
    /// level; each per-origin error also logs at debug as the walk meets it.
    fn log_presence_fault(&self, hash: Hash, probe: &ChainProbe) {
        tracing::warn!(
            %hash,
            fault_ttl_secs = self.probe_memo_lock().fault_ttl().as_secs(),
            transient = probe.transient,
            cause = probe.cause.as_deref().unwrap_or("unknown"),
            "origin presence read faulted; memoising the fault: serves for this hash \
             answer InternalError and opens answer not-held until it expires"
        );
    }

    /// The memoised presence of `hash` in `ns`, or `None` to run the live
    /// walk: no live memo entry, or (with `need_proof`) a `Present` whose
    /// proof the size-proof memo no longer keeps.
    fn memoised_presence(
        &self,
        hash: Hash,
        ns: NamespaceId,
        need_proof: bool,
    ) -> Option<OriginPresence> {
        let presence = self.probe_memo_lock().get((hash, ns), Instant::now())?;
        if need_proof
            && let Presence::Present(size) = presence
            && self
                .inner
                .size_proofs
                .get(&hash)
                .is_none_or(|kept| kept.size != size)
        {
            return None;
        }
        Some(presence.into())
    }

    /// The per-hash lock of the live presence walk
    /// ([`Inner::presence_flights`]).
    fn presence_flight(&self, hash: Hash) -> Arc<tokio::sync::Mutex<()>> {
        self.inner.presence_flights.get(hash)
    }

    /// Lock the origin-probe memo, recovering a poisoned mutex rather than
    /// panicking (the anti-panic policy) — a poisoned memo only means a prior
    /// holder panicked mid-update, and a best-effort existence cache is safe to
    /// keep using.
    fn probe_memo_lock(&self) -> std::sync::MutexGuard<'_, OriginProbeMemo<(Hash, NamespaceId)>> {
        self.inner
            .origin_probe_memo
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Install the live-origin-probe configuration at runtime bring-up (#1130
    /// pt3). The `cache.origin_probe_*` knobs are restart-required, so this is
    /// called once from the runtime wiring and swaps the presence memo and the
    /// per-root header memo wholesale (dropping any warm entries), so the
    /// value need not thread through every test constructor.
    pub fn set_origin_probe_config(&self, policy: OriginProbePolicy) {
        *self.probe_memo_lock() = OriginProbeMemo::new(policy);
        *self.root_memo_lock() = OriginProbeMemo::new(policy);
    }

    /// Serve `roots` from now on, in their order, in place of the current
    /// roots.
    ///
    /// A root whose backend (its `origin`, compared by `Arc` identity) the
    /// engine already serves is kept: it keeps its id, its circuit breakers,
    /// its presence-read budget, its memoised headers and its cached
    /// outboards, and takes the namespaces `roots` gives it. Each current
    /// root matches at most one entry of `roots`. Every other entry is added,
    /// with a fresh id, closed breakers and an unspent budget. A current root
    /// that no entry matches is removed, and its memoised headers and cached
    /// outboards are dropped. When the list changed at all (a root added,
    /// removed or moved, or given other namespaces), the presence memo is
    /// cleared, because a miss may now route to another root. A list equal to
    /// the current one changes nothing.
    ///
    /// The new list applies to every walk that starts after the call. A fill
    /// in progress keeps the root it opened on: its cursor holds that root's
    /// backend and breaker, so its outboard and data come from one root. The
    /// origin-held index stays as it is until the next
    /// [`Self::rescan_origins`], which the caller runs after the swap.
    pub fn set_origins(&self, roots: Vec<OriginRoot>) -> OriginSwap {
        let _swapping = self
            .inner
            .origins_swap
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let current = self.inner.origins.load_full();
        let mut kept = 0usize;
        let mut added = 0usize;
        let mut next: Vec<Arc<LiveRoot>> = Vec::with_capacity(roots.len());
        for root in roots {
            let same = current.iter().find(|live| {
                Arc::ptr_eq(&live.root.origin, &root.origin)
                    && !next.iter().any(|taken| taken.id == live.id)
            });
            let live = if let Some(live) = same {
                kept = kept.saturating_add(1);
                LiveRoot {
                    id: live.id,
                    root,
                    breaker: Arc::clone(&live.breaker),
                    presence_breaker: Arc::clone(&live.presence_breaker),
                    budget: Arc::clone(&live.budget),
                }
            } else {
                added = added.saturating_add(1);
                LiveRoot::new(
                    RootId(self.inner.next_root_id.fetch_add(1, Ordering::Relaxed)),
                    root,
                    self.inner.breaker_policy,
                    &self.inner.breaker_clock,
                    self.inner.metrics.as_ref(),
                )
            };
            next.push(Arc::new(live));
        }
        let removed: Vec<RootId> = current
            .iter()
            .map(|live| live.id)
            .filter(|id| !next.iter().any(|live| live.id == *id))
            .collect();
        let changed = current.len() != next.len()
            || current
                .iter()
                .zip(next.iter())
                .any(|(was, now)| was.id != now.id || was.root.namespaces != now.root.namespaces);
        if !changed {
            return OriginSwap {
                kept,
                added: 0,
                removed: 0,
            };
        }
        // Publish first, then purge under each memo's lock: a walk over the
        // old snapshot that finishes in between checks the published roots
        // under the same lock and memoises nothing for a removed root or a
        // replaced routing.
        self.inner.origins.store(Arc::new(next));
        self.root_memo_lock()
            .forget(|(_, root)| removed.contains(root));
        self.inner.outboards.purge_roots(&removed);
        self.probe_memo_lock().forget(|_| true);
        OriginSwap {
            kept,
            added,
            removed: removed.len(),
        }
    }

    /// Swap in the live *local* denied set from `[content] denied_hashes` (ADR
    /// 011 § Local Denylist). Returns the delta for the reload log line, same
    /// shape as [`Self::set_pinned`].
    ///
    /// Wholesale replacement, not a merge: removing an entry from the denylist
    /// and reloading must un-deny it. Touches only the local slot — a reload
    /// must not drop what the blacklist watcher put in the governance deny-set.
    pub fn set_denied(&self, new: &DeniedHashes) -> PinDiff {
        let new_arc = Arc::new(
            new.iter()
                .map(|h| to_store_hash(*h))
                .collect::<HashSet<Hash>>(),
        );
        let prev_arc = self.inner.denied.swap(Arc::clone(&new_arc));
        let added = new_arc.difference(&prev_arc).count();
        let removed = prev_arc.difference(&new_arc).count();
        PinDiff { added, removed }
    }

    /// Is `hash` on the live denied set? Cheap O(1) lookup.
    ///
    /// Prefer [`Self::refuses`] unless you specifically need to tell a denial
    /// apart from an eviction — the serve path does, to pick the right refusal
    /// code and metric; nothing else should care.
    pub fn is_denied(&self, hash: Hash) -> bool {
        self.inner.denied.load().contains(&hash)
    }

    /// Replace the regional deny-tag set wholesale, returning whether it
    /// changed. The blacklist watcher publishes the tags of every list it
    /// follows on each enforcement pass, so most calls change nothing.
    ///
    /// The tag set records *why* a hash is refused (a regional notice, which
    /// selects the refusal metric), a fact `evicted.log` (which records only
    /// *that* a hash was evicted) cannot express.
    pub fn set_chain_deny_tags(&self, tags: HashSet<[u8; 32]>) -> bool {
        if **self.inner.chain_denied.load() == tags {
            return false;
        }
        self.inner.chain_denied.store(Arc::new(tags));
        true
    }

    /// Number of deny tags in the followed regional lists. For telemetry and
    /// the admin surface.
    pub fn chain_deny_tag_count(&self) -> usize {
        self.inner.chain_denied.load().len()
    }

    /// Is the deny tag of `hash` listed by a followed regional list? One
    /// BLAKE3 `derive_key` over 32 bytes and a hash-set probe, skipped while no
    /// tag is listed.
    ///
    /// Prefer [`Self::refuses`] unless you specifically need to tell a
    /// regional notice apart from an eviction or a local denylist entry —
    /// the serve path does, to pick the operator-side metric; nothing else
    /// should care, and the *wire* code deliberately cannot tell this apart from
    /// [`Self::is_denied`].
    pub fn is_chain_denied(&self, hash: Hash) -> bool {
        tag_listed(&self.inner.chain_denied.load(), hash)
    }

    /// The stored hashes whose deny tag a followed regional list names and
    /// which are not yet evicted: the blobs the blacklist watcher must evict.
    /// Walks the whole store, partial blobs included, because a deny tag cannot
    /// be inverted into the hash it was computed from.
    ///
    /// # Errors
    ///
    /// A failure on the store's listing cursor.
    pub async fn chain_denied_held(&self) -> CacheResult<Vec<Hash>> {
        let tags = self.inner.chain_denied.load_full();
        if tags.is_empty() {
            return Ok(Vec::new());
        }
        let mut stream = self
            .inner
            .store
            .blobs()
            .list()
            .stream()
            .await
            .map_err(|e| CacheError::Store(anyhow::Error::from(e)))?;
        let mut out = Vec::new();
        while let Some(hash) = stream.next().await {
            let hash = hash.map_err(|e| CacheError::Store(anyhow::Error::from(e)))?;
            if tag_listed(&tags, hash) && !self.is_evicted(hash) {
                out.push(hash);
            }
        }
        Ok(out)
    }

    /// Does this node refuse to serve, announce, or acquire `hash`?
    ///
    /// The single predicate every "should I expose this blob" decision must
    /// call. `is_evicted` alone is NOT sufficient and using it directly is the
    /// bug this exists to prevent: a denied-but-still-held hash would keep
    /// being DHT-republished while the serve path refused it.
    ///
    /// A [quarantined](Self::is_quarantined) hash is refused too. Its stored
    /// bytes failed validation, so a serve or an announce only fails every
    /// buyer, and a re-acquisition only lands on the corrupt entry until GC
    /// reclaims it.
    pub fn refuses(&self, hash: Hash) -> bool {
        self.is_denied(hash)
            || self.is_chain_denied(hash)
            || self.is_evicted(hash)
            || self.is_quarantined(hash)
    }

    /// Is this blob already present in the local store?
    ///
    /// Returns `Ok(false)` when the hash has been logically evicted (issue
    /// #279) even if the underlying store still holds the bytes — operators
    /// who call `evict` expect the node to stop serving immediately, so
    /// `has` reports the blob as absent.
    pub async fn has(&self, hash: Hash) -> CacheResult<bool> {
        self.lift_reclaimed_quarantine(hash).await;
        if self.refuses(hash) {
            return Ok(false);
        }
        self.inner
            .store
            .blobs()
            .has(hash)
            .await
            .map_err(|e| CacheError::Store(anyhow::Error::from(e)))
    }

    /// Serve-path presence + size audit for `hash` in ONE store actor call.
    ///
    /// Answers from a single `BlobStatus` what the delivery path otherwise asks
    /// in two hops — [`Self::has`] for presence, then [`Self::inspect`] for size
    /// (#1789 item 7, part B) — saving one store round-trip on every cache hit.
    /// Presence matches [`Self::has`] exactly: the blob must be `Complete` and
    /// no gate may refuse it, so a logically-evicted hash is
    /// [`ServeAudit::Unavailable`] even while the store still holds its bytes.
    ///
    /// Unlike [`Self::inspect`], a partial blob reports no size here. `inspect`
    /// exists to tell an operator how much disk a partial pull occupies; this
    /// audit answers what may go on the wire, and a partial blob's byte count
    /// is not that.
    pub async fn serve_audit(&self, hash: Hash) -> CacheResult<ServeAudit> {
        self.lift_reclaimed_quarantine(hash).await;
        let withdrawn = self.is_evicted(hash) || self.is_quarantined(hash);
        let refused = self.refuses(hash);
        let status = self
            .inner
            .store
            .blobs()
            .status(hash)
            .await
            .map_err(|e| CacheError::Store(anyhow::Error::from(e)))?;
        match status {
            iroh_blobs::api::blobs::BlobStatus::Complete { size } if !refused => {
                Ok(ServeAudit::Serveable { size })
            }
            iroh_blobs::api::blobs::BlobStatus::Complete { .. }
            | iroh_blobs::api::blobs::BlobStatus::NotFound
            | iroh_blobs::api::blobs::BlobStatus::Partial { .. } => {
                Ok(ServeAudit::Unavailable { withdrawn })
            }
        }
    }

    /// Which chunk ranges of `hash` are present on disk right now.
    ///
    /// Classifies via `status()` first (so an absent hash returns immediately),
    /// then snapshots the current bitfield by awaiting `observe` directly — the
    /// FIRST `observe` item is the current state. It deliberately does NOT call
    /// `ObserveProgress::await_completion`, which blocks until the blob is
    /// *complete* and would hang forever on a partial or absent blob.
    /// Logically-evicted hashes report absent, mirroring [`Self::has`]. Pure
    /// query: does not touch access times and changes no serving behavior.
    pub async fn present_ranges(&self, hash: Hash) -> CacheResult<PresentRanges> {
        if self.refuses(hash) {
            return Ok(PresentRanges::absent());
        }
        // Resolve absence without `observe`: a hash the store has never seen has
        // no defined current bitfield to await, and a size-0 bitfield reports
        // `is_complete() == true` vacuously — both are wrong answers here.
        let status = self
            .inner
            .store
            .blobs()
            .status(hash)
            .await
            .map_err(|e| CacheError::Store(anyhow::Error::from(e)))?;
        if matches!(status, iroh_blobs::api::blobs::BlobStatus::NotFound) {
            return Ok(PresentRanges::absent());
        }
        // The blob exists (Partial or Complete): its current bitfield is the
        // first item `observe` yields, available immediately.
        let bitfield = self
            .inner
            .store
            .blobs()
            .observe(hash)
            .await
            .map_err(|e| CacheError::Store(anyhow::Error::from(e)))?;
        Ok(PresentRanges {
            complete: bitfield.is_complete(),
            size: bitfield.size(),
            ranges: bitfield.ranges,
        })
    }

    /// A live watch of which chunk ranges of `hash` are present, for progressive
    /// serve-while-filling (#1621). Yields the current bitfield's
    /// [`bao_tree::ChunkRanges`] first, then further updates as the blob fills.
    ///
    /// Mirrors [`Self::present_ranges`]'s guards (refuse an evicted/blacklisted
    /// hash, gate a never-seen hash via `status()` before observing — a hash
    /// with no defined current state has nothing to watch), but stays a live
    /// stream instead of a point-in-time snapshot. Deliberately uses
    /// `ObserveProgress::stream()`, NEVER `await_completion`, which blocks
    /// until the blob is complete and would hang forever on a partial blob.
    pub async fn observe_present_ranges(
        &self,
        hash: Hash,
    ) -> CacheResult<Pin<Box<dyn futures_util::Stream<Item = bao_tree::ChunkRanges> + Send>>> {
        use futures_util::StreamExt;
        // Same guards as `present_ranges`: never observe an evicted/blacklisted
        // hash, and gate a never-seen hash (observe has no defined current state).
        if self.refuses(hash) {
            return Err(CacheError::Store(anyhow::anyhow!(
                "observe_present_ranges: hash is evicted/blacklisted"
            )));
        }
        let status = self
            .inner
            .store
            .blobs()
            .status(hash)
            .await
            .map_err(|e| CacheError::Store(anyhow::Error::from(e)))?;
        if matches!(status, iroh_blobs::api::blobs::BlobStatus::NotFound) {
            return Err(CacheError::Store(anyhow::anyhow!(
                "observe_present_ranges: blob not present"
            )));
        }
        // `.stream()` yields the current bitfield first, then updates. NEVER
        // `.await_completion()` — it loops until complete and hangs on a partial.
        let stream = self
            .inner
            .store
            .blobs()
            .observe(hash)
            .stream()
            .await
            .map_err(|e| CacheError::Store(anyhow::Error::from(e)))?;
        Ok(Box::pin(stream.map(|bf| bf.ranges)))
    }

    /// Which [`decdn_protocol::DISCOVERY_BLOCK_BYTES`] discovery blocks of
    /// `hash` this node can serve from its own cache right now.
    ///
    /// Cached blocks only — an origin-backed node that could re-pull the
    /// whole blob on demand does NOT get every block here; that capability-aware
    /// widening is the serve handler's job (it alone knows whether `hash` has
    /// a configured origin), not this cache-only derivation's. Absent,
    /// evicted, or otherwise refused hashes report [`decdn_protocol::Coverage::empty`],
    /// mirroring [`Self::present_ranges`]'s guards.
    ///
    /// A block is covered iff every chunk in its byte span is present: this
    /// reads the blob's size from the `observe()` bitfield (via
    /// [`Self::present_ranges`]), then keeps the blocks that lie whole inside a
    /// present range — a block with any missing chunk is not covered. The
    /// bitfield knows the size as soon as any chunk carries it, so a
    /// front-prefix partial with no validated tail still reports its covered
    /// blocks (where `status()` would leave the size unknown until the last
    /// chunk). A `NotFound`, evicted, or refused hash reports no blocks.
    pub async fn coverage(&self, hash: Hash) -> CacheResult<decdn_protocol::Coverage> {
        Ok(self.coverage_sized(hash).await?.0)
    }

    /// [`Self::coverage`] plus the blob size it was derived from, so a partial
    /// holder can advertise its size alongside its blocks. The size is `None`
    /// exactly when the coverage is empty for want of a known size: an absent,
    /// evicted, or refused hash.
    ///
    /// The size comes from the same `observe()` bitfield read as the coverage,
    /// so the pair costs one read and cannot disagree.
    pub async fn coverage_sized(
        &self,
        hash: Hash,
    ) -> CacheResult<(decdn_protocol::Coverage, Option<u64>)> {
        if self.refuses(hash) {
            return Ok((decdn_protocol::Coverage::empty(), None));
        }
        // The size comes from the `observe()` bitfield (via `present_ranges`),
        // not `status()`: iroh-blobs leaves a partial blob's size unknown
        // until its LAST chunk validates, but the bitfield already knows it
        // as soon as any chunk carries it — so a front-prefix partial with no
        // tail still derives a non-empty coverage here. `present_ranges`
        // already handles the absent/evicted guards (size 0 there too).
        let present = self.present_ranges(hash).await?;
        let size = present.size();
        let coverage = covered_blocks(size, present.chunk_ranges());
        Ok((coverage, (size > 0).then_some(size)))
    }

    /// Announce `hash` on [`Self::subscribe_inserts`] when the admit of
    /// `admitted` completed at least one discovery block — a block that
    /// `admitted` touches and that is now fully present (ADR 022 §STORE Flow:
    /// a partial holder publishes once it verifies a 64 MiB block).
    ///
    /// One admit fills a window, not a block, so most admits touch no fully
    /// present block and announce nothing. A front-to-back fill announces about
    /// once per block, and the republisher publishes at once only until a peer
    /// accepts the hash.
    ///
    /// Fails open: when the coverage query faults, it announces anyway. No
    /// later event may name this hash — a blob under 64 MiB has one block, and
    /// a finished fill admits nothing more — so a dropped announcement would
    /// last until the next lag sweep or restart. The consumer reads coverage
    /// itself and publishes nothing for a hash that covers no block. With no
    /// subscriber (no DHT task) it skips the store query entirely.
    async fn announce_completed_blocks(&self, hash: Hash, admitted: &ChunkRanges) {
        if self.inner.inserts_tx.receiver_count() == 0 {
            return;
        }
        let present = match self.present_ranges(hash).await {
            Ok(present) => present,
            Err(err) => {
                tracing::warn!(
                    %hash,
                    error = %err.display_chain(),
                    "admit: coverage query failed; announcing the hash so the republisher \
                     decides from its own coverage read"
                );
                let _ = self.inner.inserts_tx.send(hash);
                return;
            }
        };
        let size = present.size();
        let per = chunks_per_block();
        let chunk = |block: u64| bao_tree::ChunkNum(block.saturating_mul(per));
        let completed = covered_blocks(size, present.chunk_ranges())
            .ranges()
            .iter()
            .any(|r| admitted.intersects(&ChunkRanges::from(chunk(r.start)..chunk(r.end))));
        if completed {
            // `Err` only means no subscriber is left; nothing to announce to.
            let _ = self.inner.inserts_tx.send(hash);
        }
    }

    /// The chunk-aligned sub-ranges of `[byte_offset, byte_offset + byte_len)`
    /// (`byte_len == 0` = to `blob_size`, an end past `blob_size` clamped to
    /// it) that are NOT present on disk.
    ///
    /// Empty ⇒ the requested span is fully present: a completeness-aware read can
    /// serve it with no fetch, and a resumed pull is a no-op. `blob_size` is
    /// caller-supplied (the signed `total_bytes`), the same contract as
    /// [`Self::export_bao_range_stream`].
    pub async fn missing_ranges(
        &self,
        hash: Hash,
        byte_offset: u64,
        byte_len: u64,
        blob_size: u64,
    ) -> CacheResult<ChunkRanges> {
        // Same align_range_clamped error mapping as `export_bao_range_stream`:
        // only a `byte_offset` at or past `blob_size` is an argument error, not an
        // origin fault; an end past `blob_size` clamps rather than erroring, so a
        // partial holder does not refuse its own already-complete partial hit.
        let aligned = align_range_clamped(byte_offset, byte_len, blob_size).map_err(|e| {
            CacheError::Store(anyhow::Error::from(e).context("missing_ranges: range alignment"))
        })?;
        let present = self.present_ranges(hash).await?;
        // requested \ present. `ChunkRanges` is a `RangeSet2`, which implements
        // `Sub` (`owned - &ref -> owned`).
        Ok(aligned.chunk_ranges().clone() - present.chunk_ranges())
    }

    /// Mark `hash` as evicted: subsequent [`Self::has`] calls return `false`
    /// and [`Self::refuses`] returns `true`. The corresponding [`Self::access_times_snapshot`] entry
    /// is cleared so future LRU sweeps don't re-surface the hash.
    ///
    /// Serving stops immediately via the logical-evicted set (`Blobs::delete`
    /// is `pub(crate)` in iroh-blobs and reserved for the GC task, so the
    /// bytes are not removed synchronously). `evict` deletes the blob's
    /// protecting named tag(s) (#860) so the bytes become GC-eligible; the
    /// disk is then reclaimed on the next iroh-blobs GC sweep — cadence
    /// `cache.gc_interval_sec`, default 5min (#518) — *when periodic GC is
    /// enabled*. With GC disabled (`gc_interval_sec == 0`) serving still stops
    /// but the bytes stay on disk until a sweep is configured. Reclaim is
    /// best-effort in the other direction too: the tag deletion is not
    /// allowed to fail the takedown, so if it errors the bytes remain
    /// GC-protected (surfaced via `tag_drop_failures`) while serving stays
    /// blocked. The operator-visible behavior — the node stops serving the
    /// blob immediately, and reclaims its disk on the next sweep when GC is
    /// enabled and the tag delete succeeded — is what `decdn node evict`
    /// (issue #279) needs for use cases like DMCA takedown. A stored hash
    /// mismatch that a serve detects does not come here: it takes the
    /// non-durable [quarantine](Self::is_quarantined), because a corrupt
    /// local copy must stay re-acquirable.
    ///
    /// Persisted: the eviction is appended (with `fsync`) to
    /// `<cache_dir>/evicted.log` before this call returns successfully, so
    /// the takedown survives a process restart. A persistence failure is
    /// surfaced as `Err` rather than silently downgrading to in-memory-only —
    /// for DMCA-driven evicts the operator must be able to tell whether
    /// the takedown is durable, otherwise a node restart could resume
    /// serving the content.
    ///
    /// Async because the durable append runs the blocking `fsync` on a
    /// `spawn_blocking` thread rather than on the async runtime (#845), so a
    /// caller on a request-serving worker does not stall on disk I/O.
    pub async fn evict(&self, hash: Hash) -> CacheResult<()> {
        // Lock-free pre-check on a single snapshot: short-circuit on
        // already-evicted (a sequential repeat-evict of the same hash returns
        // here and never re-appends) and reject on cap (DoS bound on an
        // unbounded public-ish surface). Both checks are advisory against
        // concurrency — the snapshot is read before the durable append below —
        // and `insert_if_absent` re-decides both under the write lock, so the
        // cap is exact and a race on the same new hash appends at most one
        // duplicate `evicted.log` line (harmless: replay folds the log into a
        // `HashSet`).
        let evicted = self.inner.evicted.snapshot();
        if evicted.contains(&hash) {
            return Ok(());
        }
        if evicted.len() >= MAX_EVICTED_ENTRIES {
            return Err(CacheError::EvictionLimitExceeded {
                limit: MAX_EVICTED_ENTRIES,
            });
        }
        drop(evicted);

        // Persist FIRST, then commit to the in-memory set: a crash between
        // these two steps will at worst replay a successful evict on the
        // next open, which is idempotent. The opposite ordering would
        // briefly stop serving but lose durability if the fsync failed —
        // the worst-case scenario for a takedown.
        //
        // The append's `fsync` is blocking, so run it on a `spawn_blocking`
        // thread (#845) to keep it off the async runtime — `evict` is reached
        // from the request-serving hash-mismatch path. A panic in the blocking
        // task (JoinError) and an I/O failure are both surfaced as `Err` so the
        // operator never gets an `Ok` that silently skipped durable persistence.
        let log_path = self.inner.evicted_log_path.clone();
        tokio::task::spawn_blocking(move || append_evicted_log(&log_path, hash))
            .await
            .map_err(|join_err| {
                CacheError::Store(anyhow::Error::new(join_err).context("persist eviction task"))
            })?
            .map_err(|err| {
                CacheError::Store(anyhow::Error::from(err).context("persist eviction"))
            })?;

        // Commit to the in-memory set (#1789 item 5). The publish is a single
        // atomic swap of a superset, so no reader can observe `Ok(())` here
        // with the set still excluding `hash`, and the read side never has a
        // lock that could be poisoned into a "still serving" fallback.
        if !self
            .inner
            .evicted
            .insert_if_absent(hash, MAX_EVICTED_ENTRIES)
        {
            return Err(CacheError::EvictionLimitExceeded {
                limit: MAX_EVICTED_ENTRIES,
            });
        }
        self.inner.access_times.remove(&hash);
        self.inner
            .segments
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&hash);

        // Disk reclaim (#860): serving has already stopped via the logical
        // set above, but a successfully pulled-through blob carries a named
        // tag that protects it from the iroh-blobs GC sweep forever. Delete
        // that tag so the next sweep can actually reclaim the bytes — without
        // this a DMCA evict retains the content on disk indefinitely. Two
        // caveats on the reclaim, both intentional: GC must be enabled
        // (`cache.gc_interval_sec > 0`); and a pull-through for the same hash
        // that races this evict can re-create a protecting tag *after* the
        // delete below (the commit path does not re-check `is_evicted`), in
        // which case reclaim waits until that tag is itself cleared — serving
        // still stays blocked via the logical set either way.
        //
        // Best-effort: the durable serve-blocking guarantee is already in
        // place, so a tag-delete failure only delays reclaim (it can never
        // resurrect serving) and must not turn a successful takedown into an
        // `Err`. The failure is surfaced via `tag_drop_failures` + a warn so
        // an operator can act; note nothing auto-retries it — a re-run of
        // `evict()` short-circuits at the `contains` check above, and open()
        // replay only reloads the logical set, so recovery is manual.
        match self.drop_named_tags_for(hash).await {
            Ok(deleted) => tracing::debug!(%hash, deleted, "evict: dropped protecting tags"),
            Err(err) => {
                if let Some(m) = &self.inner.metrics {
                    m.tag_drop_failures.inc();
                }
                tracing::warn!(
                    %hash,
                    error = %err.display_chain(),
                    "evict: failed to drop protecting tags; bytes stay GC-protected (not auto-retried)",
                );
            }
        }
        // Operator-evict (DMCA/corruption) counter — distinct from the LRU
        // `evictions` counter the eviction driver bumps (#1173, ADR 040). Bumped after the
        // durable append + logical-set commit succeeded above, so the count
        // tracks takedowns that actually stopped serving.
        if let Some(m) = &self.inner.metrics {
            m.evicted_operator.inc();
        }
        Ok(())
    }

    /// Protect a partial (range-admitted) blob from GC by giving its raw hash a
    /// deterministic named tag. Idempotent — `set` overwrites the same name, so
    /// re-admitting more ranges never proliferates tags. The `decdn-partial-`
    /// prefix is opaque to iroh-blobs; `drop_named_tags_for` (evict) matches by
    /// hash and removes it. A GC sweep in the sub-second window between
    /// `import_bao_bytes` and this `set` is bounded by the GC interval and
    /// self-heals on the next admit. #1607.
    ///
    /// The tag only needs to EXIST, so once this process has written it (tracked
    /// in `partial_protected`) the store write is skipped — a single fill admits
    /// many ranges, and only the first need pay the tag write. The memo is cleared
    /// whenever the tag is dropped (`drop_named_tags_for`), so a re-admit after an
    /// eviction re-protects.
    ///
    /// The memo is a best-effort optimization, not a memo↔tag invariant: the
    /// `contains_key`/`insert` here and the `remove` in `drop_named_tags_for` are
    /// not atomic against the store, so a `protect_partial` racing a concurrent
    /// evict of the same hash can leave the memo set while the tag was deleted.
    /// That never affects served correctness — served bytes are hash-verified, and
    /// an operator takedown blocks serving through the logical evicted set, not
    /// through this tag (see `evict`). Its only cost is that such a partial may go
    /// unprotected and be GC-reclaimed, which self-corrects on the next pull.
    /// Concurrent first-admits merely repeat one idempotent `set`.
    ///
    /// A [quarantined](Self::is_quarantined) hash gets no tag: the tag would
    /// protect the corrupt entry from the GC sweep that ends the quarantine. A
    /// fill already past this check when the quarantine starts can still write
    /// the tag. The origin rescan drops it again
    /// ([`Self::lift_reclaimed_quarantines`]).
    async fn protect_partial(&self, hash: Hash) -> CacheResult<()> {
        if self.is_quarantined(hash) || self.inner.partial_protected.contains_key(&hash) {
            return Ok(());
        }
        let name = format!("decdn-partial-{hash}");
        self.inner
            .store
            .tags()
            .set(name.as_bytes(), HashAndFormat::raw(hash))
            .await
            .map_err(|e| {
                CacheError::Store(anyhow::Error::from(e).context("protect_partial: tags().set"))
            })?;
        self.inner.partial_protected.insert(hash, ());
        Ok(())
    }

    /// Record recency for a partial fill of `hash`, then store the proof kept
    /// in memory for it: the store tracks the blob from here on.
    async fn record_partial_fill(&self, hash: Hash) {
        self.record_access(hash);
        self.persist_kept_size_proof(hash).await;
    }

    /// Write the proof kept in memory for `hash` to the store, once the store
    /// holds and tracks the blob. A no-op when there is none or it is stored.
    async fn persist_kept_size_proof(&self, hash: Hash) {
        if let Some(kept) = self.inner.size_proofs.get(&hash)
            && !kept.stored
            && self
                .store_size_proof_if_held(hash, kept.size, &kept.proof)
                .await
        {
            self.inner.size_proofs.mark_stored(&hash);
        }
    }

    /// Delete every named tag pointing at `hash`, making the underlying
    /// bytes eligible for the iroh-blobs GC sweep.
    ///
    /// Every fill promotes the blob it admits to a named tag
    /// (`protect_partial`); iroh-blobs GC protects any blob
    /// reachable from a tag, so the bytes are never reclaimed while a tag
    /// survives. Tag names are opaque and store-assigned, so matches are
    /// found by enumerating tags and comparing hashes. A hash can carry more
    /// than one tag, so every match is removed (in practice the engine creates
    /// one tag per cached hash — `protect_partial` memoises its tag and
    /// in-flight pulls coalesce (#305) — but the loop is robust to a future
    /// caller that tags the same hash twice). Returns the number of tags
    /// deleted.
    ///
    /// Cost scales with the *total* tag set: iroh-blobs has no hash-indexed
    /// tag lookup, so this lists every tag and filters in Rust. Fine at
    /// operator-evict / mismatch rates; not something to call on a hot path.
    async fn drop_named_tags_for(&self, hash: Hash) -> CacheResult<u64> {
        // Invalidate the partial-protection memo before touching the store, so a
        // later admit re-issues the protecting tag rather than trusting a stale
        // "already protected" entry for the tag we are removing. Clearing it up
        // front (not after the deletes) also means a delete failure mid-loop still
        // leaves the memo clear, so a re-admit re-protects. This is best-effort,
        // not atomic against a concurrent `protect_partial` of the same hash — the
        // race is benign for the reasons documented on `protect_partial`.
        self.inner.partial_protected.remove(&hash);
        // The blob goes, so its size proof goes with it: from memory, and from
        // the store by its tag name prefix, with no scan.
        self.inner.size_proofs.remove(&hash);
        let tags = self.inner.store.tags();
        tags.delete_prefix(size_proof_tag_prefix(hash))
            .await
            .map_err(|e| CacheError::Store(anyhow::Error::from(e)))?;
        // Collect matching names before deleting so the (immutable) list
        // stream is fully drained before any delete call — keeps the two
        // store interactions sequential and easy to reason about.
        let mut to_delete = Vec::new();
        {
            let mut stream = tags
                .list()
                .await
                .map_err(|e| CacheError::Store(anyhow::Error::from(e)))?;
            while let Some(info) = stream.next().await {
                let info = info.map_err(|e| CacheError::Store(anyhow::Error::from(e)))?;
                // Every size proof tag points at the empty blob, and names its
                // own blob: only the prefix delete above removes one.
                let names_a_proof = info
                    .name
                    .as_ref()
                    .starts_with(SIZE_PROOF_TAG_PREFIX.as_bytes());
                if info.hash == hash && !names_a_proof {
                    to_delete.push(info.name);
                }
            }
        }
        let mut deleted = 0u64;
        for name in to_delete {
            deleted += tags
                .delete(name)
                .await
                .map_err(|e| CacheError::Store(anyhow::Error::from(e)))?;
        }
        Ok(deleted)
    }

    /// Read-only inspection of a hash's local cache state, used by
    /// `admin_v1_evict { dry_run: true }` (issue #379) to preview what
    /// an [`Self::evict`] call would touch without mutating any state.
    ///
    /// Performs a single `BlobStatus` query against the underlying
    /// store and reuses the cheap in-memory lookups for pin / access /
    /// already-evicted flags. The returned [`EvictionPreview`] also
    /// pre-computes a `served` bool so admin can derive `was_present`
    /// without a follow-up [`Self::has`] call.
    ///
    /// The three in-memory probes are each an O(1) lookup and none of them
    /// blocks: `evicted` and `pinned` are `ArcSwap` loads and `access_times` is
    /// one `DashMap` shard. Same pattern as [`Self::eviction_candidates`].
    pub async fn inspect(&self, hash: Hash) -> CacheResult<EvictionPreview> {
        let status = self
            .inner
            .store
            .blobs()
            .status(hash)
            .await
            .map_err(|e| CacheError::Store(anyhow::Error::from(e)))?;

        // Decompose `BlobStatus` once: `complete` feeds `served`,
        // `size_bytes` feeds the wire response. Keeping the `match` here
        // (rather than splitting into two helpers) makes the mapping
        // between iroh-blobs states and our preview fields auditable in
        // one place.
        let (size_bytes, complete) = match status {
            iroh_blobs::api::blobs::BlobStatus::NotFound => (None, false),
            iroh_blobs::api::blobs::BlobStatus::Partial { size } => (size, false),
            iroh_blobs::api::blobs::BlobStatus::Complete { size } => (Some(size), true),
        };

        let already_evicted = self.is_evicted(hash);
        // `served` mirrors the `has()` semantic: complete AND not
        // evicted. Pre-computed here so admin doesn't issue a second
        // round-trip to compute `was_present`.
        let served = complete && !already_evicted;

        let last_accessed_us_ago = self.last_accessed(hash).map(|inst| {
            // Saturate-on-overflow rather than panic. `Instant::elapsed`
            // can theoretically exceed u64::MAX microseconds on a
            // process that's been up for ~580k years; defensive against
            // a future test that builds an `Instant` from a stub.
            u64::try_from(inst.elapsed().as_micros()).unwrap_or(u64::MAX)
        });

        let origin_kinds = self
            .inner
            .origins
            .load()
            .iter()
            .map(|live| live.root.origin.kind())
            .collect();

        Ok(EvictionPreview {
            size_bytes,
            last_accessed_us_ago,
            pinned: self.is_pinned(hash),
            already_evicted,
            served,
            origin_kinds,
        })
    }

    /// Has this hash been logically evicted via [`Self::evict`]?
    ///
    /// Lock-free (#1789 item 5): one `ArcSwap` load and a hash-set probe, so
    /// the serve-path gate takes no mutex and has no lock-poisoning failure
    /// mode that could answer not-evicted for a taken-down hash. The write side
    /// only ever publishes a superset, so an evicted hash is observed evicted
    /// by every reader that linearizes after the swap.
    pub fn is_evicted(&self, hash: Hash) -> bool {
        self.inner.evicted.contains(hash)
    }

    /// Is this hash quarantined because its stored bytes failed validation on
    /// a serve export?
    ///
    /// A hash mismatch or a short read over held content in
    /// [`Self::export_bao_range_stream`] or [`Self::outboard_pairs`] quarantines
    /// the hash. [`Self::refuses`] then withholds it from serving, announcing,
    /// and re-acquisition. The engine drops its protecting tags, even when the
    /// hash is pinned: the pin does not keep corrupt bytes from GC. The
    /// quarantine lifts on the next [`Self::has`], [`Self::serve_audit`], or
    /// origin rescan that finds the store no longer holds the hash. The quarantine is in memory only.
    pub fn is_quarantined(&self, hash: Hash) -> bool {
        self.inner.quarantined.contains_key(&hash)
    }

    /// Quarantine a held `hash` whose serve export failed bao validation
    /// against the content root.
    ///
    /// The store bytes or outboard diverged after admission, so every later
    /// serve fails the same way. The quarantine makes [`Self::refuses`]
    /// withhold the hash from serving, announcing, and re-acquisition. It
    /// drops the protecting named tags, so the next GC sweep reclaims the
    /// entry, and it forgets the access-time and segment entries. The tags
    /// drop for a pinned hash too: a pin protects content, and these bytes
    /// are not that content. [`Self::lift_reclaimed_quarantine`] ends the
    /// quarantine when the store no longer holds the hash.
    ///
    /// Idempotent: only the first trip per hash counts
    /// `held_corruption_quarantined` and walks the tag store. A tag-drop
    /// failure counts `tag_drop_failures` and leaves the bytes GC-protected
    /// until [`Self::lift_reclaimed_quarantines`] retries the drop on the next
    /// origin rescan. The hash stays refused regardless.
    async fn quarantine_corrupt(&self, hash: Hash) {
        if self.inner.quarantined.insert(hash, ()).is_some() {
            return;
        }
        if let Some(m) = &self.inner.metrics {
            m.held_corruption_quarantined.inc();
        }
        if self.inner.gc_store_handle.is_some() {
            tracing::warn!(
                %hash,
                "held blob failed bao validation on export; quarantined it and released it to GC"
            );
        } else {
            tracing::warn!(
                %hash,
                "held blob failed bao validation on export; quarantined it. GC is disabled \
                 (cache.gc_interval_sec = 0), so the corrupt bytes stay on disk and the hash \
                 stays withdrawn until a restart"
            );
        }
        self.inner.access_times.remove(&hash);
        self.inner
            .segments
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&hash);
        self.drop_quarantined_tags(hash).await;
    }

    /// Drop the protecting tags of quarantined `hash`. Returns how many tags
    /// were dropped; a failure counts `tag_drop_failures`, logs, and returns 0.
    async fn drop_quarantined_tags(&self, hash: Hash) -> u64 {
        match self.drop_named_tags_for(hash).await {
            Ok(dropped) => dropped,
            Err(err) => {
                if let Some(m) = &self.inner.metrics {
                    m.tag_drop_failures.inc();
                }
                tracing::warn!(
                    %hash,
                    error = %err.display_chain(),
                    "quarantine: dropping the protecting tags failed; the corrupt bytes stay on \
                     disk until the next origin rescan retries"
                );
                0
            }
        }
    }

    /// End the quarantine on `hash` when the store no longer holds it. Returns
    /// `true` when `hash` is not quarantined after the call.
    ///
    /// GC reclaims a quarantined entry because [`Self::quarantine_corrupt`]
    /// dropped its tags. After the sweep nothing corrupt remains, so a
    /// pull-through may admit a freshly verified copy. A store fault keeps the
    /// quarantine, and a later call retries.
    async fn lift_reclaimed_quarantine(&self, hash: Hash) -> bool {
        if !self.is_quarantined(hash) {
            return true;
        }
        match self.inner.store.blobs().status(hash).await {
            Ok(iroh_blobs::api::blobs::BlobStatus::NotFound) => {
                self.inner.quarantined.remove(&hash);
                tracing::info!(%hash, "quarantined blob reclaimed; lifted the quarantine");
                true
            }
            Ok(_) => false,
            Err(err) => {
                tracing::debug!(
                    %hash,
                    error = %err,
                    "quarantine: store status failed; the quarantine stays"
                );
                false
            }
        }
    }

    /// Lift every quarantine whose entry GC has reclaimed, and drop the tags
    /// again for every quarantined entry the store still holds.
    ///
    /// The periodic origin rescan calls this, so a reclaimed hash rejoins the
    /// origin-held announce set even when no request touches it. The second
    /// tag drop covers a fill or pull-through that was already past its
    /// quarantine check when the quarantine started and then protected the
    /// corrupt entry. Without it, that tag would keep the entry from GC and the
    /// quarantine would never lift.
    async fn lift_reclaimed_quarantines(&self) {
        let quarantined: Vec<Hash> = self.inner.quarantined.iter().map(|e| *e.key()).collect();
        for hash in quarantined {
            if self.lift_reclaimed_quarantine(hash).await {
                continue;
            }
            let dropped = self.drop_quarantined_tags(hash).await;
            if dropped > 0 {
                tracing::warn!(
                    %hash,
                    dropped,
                    "quarantine: a fill re-protected the corrupt entry; dropped its tags again"
                );
            }
        }
    }

    /// Quarantine `hash` when the export error `cause` proves that held content
    /// diverged from the root.
    ///
    /// Three errors can prove it:
    /// - `LeafHashMismatch` and `ParentHashMismatch` fail the hash check.
    /// - `Io` with `UnexpectedEof` means a data or outboard file is shorter
    ///   than the size the store recorded. The same kind marks an export the
    ///   store stopped sending before its last item; that one is a store fault,
    ///   not a short file, so [`export_cut_short`] leaves it out.
    ///
    /// Each counts only over content the store holds. A partial blob's data
    /// file is sparse, so an absent range reads back as zeros or ends early,
    /// and fails exactly like corruption. A complete blob holds every range,
    /// so any of the three errors quarantines it. A partial blob is
    /// quarantined only when the failing chunks lie inside its present ranges.
    /// A hash mismatch names the failing leaf or node. A short read names no
    /// location, so it counts only when the whole `requested` export range is
    /// present. Every other error is a store fault or an absent blob, not
    /// corruption.
    async fn quarantine_on_mismatch(
        &self,
        hash: Hash,
        cause: &bao_tree::io::EncodeError,
        requested: &ChunkRanges,
    ) {
        use bao_tree::ChunkNum;
        use bao_tree::io::EncodeError;

        let chunk_log = decdn_bao_range::IROH_BLOCK_SIZE.chunk_log();
        // Leaf and node ranges are in 1 KiB chunks, the unit of `ChunkRanges`.
        let failing = match cause {
            EncodeError::LeafHashMismatch(start) => {
                ChunkRanges::from(*start..ChunkNum(start.0.saturating_add(1 << chunk_log)))
            }
            EncodeError::ParentHashMismatch(node) => ChunkRanges::from(node.chunk_range()),
            EncodeError::Io(err)
                if err.kind() == std::io::ErrorKind::UnexpectedEof && !export_cut_short(err) =>
            {
                requested.clone()
            }
            _ => return,
        };
        let Ok(present) = self.present_ranges(hash).await else {
            return;
        };
        let held = present.is_complete() || {
            // Clip the failing groups to the blob end: the last group is short.
            let failing = failing & ChunkRanges::from(..ChunkNum::chunks(present.size()));
            !failing.is_empty() && (failing - present.chunk_ranges()).is_empty()
        };
        if held {
            self.quarantine_corrupt(hash).await;
        }
    }

    /// Set the time budget for each origin read of the range-pull path: one
    /// outboard fetch or one data window (ADR 037). Called once by the
    /// runtime at bring-up, from `cache.node_pull_stall_window_sec` and
    /// `cache.node_pull_min_throughput_bps`. A read of `len` bytes gets
    /// `head_start + len / min_bps`, so the budget scales with the read and
    /// never caps the blob size: the origin must only sustain `min_bps` on
    /// average after the head start. A read past its budget fails as an origin
    /// transport fault and bumps `origin_range_timeouts`, so a stuck origin ends
    /// the fill instead of parking it until the client gives up.
    ///
    /// A zero `head_start` or a zero `min_bps` leaves the reads unbounded. A
    /// whole-body read has no stream to watch for idle gaps, so there is no
    /// idle-only form of the budget. A non-zero `head_start` below one
    /// millisecond rounds up to one millisecond.
    pub fn set_origin_read_budget(&self, head_start: Duration, min_bps: u64) {
        let ms = if head_start.is_zero() {
            0
        } else {
            u64::try_from(head_start.as_millis())
                .unwrap_or(u64::MAX)
                .max(1)
        };
        self.inner
            .origin_read_head_start_ms
            .store(ms, Ordering::Relaxed);
        self.inner
            .origin_read_min_bps
            .store(min_bps, Ordering::Relaxed);
    }

    /// The budget [`Self::set_origin_read_budget`] set, or `None` for none.
    fn origin_read_budget(&self) -> Option<OriginReadBudget> {
        let ms = self.inner.origin_read_head_start_ms.load(Ordering::Relaxed);
        let min_bps = self.inner.origin_read_min_bps.load(Ordering::Relaxed);
        (ms > 0 && min_bps > 0).then(|| OriginReadBudget {
            head_start: Duration::from_millis(ms),
            min_bps,
        })
    }

    /// The cached first page of the outboard of the `total_bytes`-byte blob
    /// `hash`, whichever root served it.
    #[cfg(test)]
    fn cached_outboard_head(&self, hash: Hash, total_bytes: u64) -> Option<Bytes> {
        self.inner
            .outboards
            .peek(crate::outboard_cache::PageKey {
                hash,
                outboard_len: expected_outboard_len(total_bytes),
                page: 0,
            })
            .map(|(bytes, _)| bytes)
    }

    /// The origin read budget as `(head_start, min_bps)`, or `None` when
    /// [`Self::set_origin_read_budget`] left the reads unbounded. For the
    /// runtime's wiring tests.
    #[cfg(any(test, feature = "test-util"))]
    #[must_use]
    pub fn origin_read_budget_parts(&self) -> Option<(Duration, u64)> {
        self.origin_read_budget().map(|b| (b.head_start, b.min_bps))
    }

    /// The outboard of the `blob_size`-byte blob `hash` behind the `.meta`
    /// header `meta` of the root `live`, read page by page through the
    /// outboard cache, under the read budget. A page is cached only while
    /// the root still serves: a read that finishes after a swap removed the
    /// root caches nothing under the removed id.
    fn origin_outboard(
        &self,
        live: &LiveRoot,
        hash: Hash,
        meta: &RootMeta,
        blob_size: u64,
    ) -> OriginOutboard {
        let engine = self.clone();
        let id = live.id;
        let source = OutboardSource {
            origin: Arc::clone(&live.root.origin),
            root: id,
            key: meta.key.clone(),
            base: meta.header_len,
            guard: self.read_guard(live),
            live: Arc::new(move || {
                engine
                    .inner
                    .origins
                    .load()
                    .iter()
                    .any(|serving| serving.id == id)
            }),
        };
        OriginOutboard::new(
            source,
            hash,
            blob_size,
            self.origin_read_budget(),
            self.inner.metrics.clone(),
            self.inner.outboards.clone(),
        )
    }

    /// Read the outboard nodes on the path of the first chunk group of
    /// `aligned` from `outboard`, under `hash`'s flight lock
    /// ([`Inner::outboard_flights`]): concurrent cold opens wait for the first
    /// read and take its cached pages. The read holds a permit from
    /// [`Inner::outboard_opens`], taken after the flight lock, so opens that
    /// wait on one hash hold none. Reads `O(log n)` pages, whatever the blob
    /// size. An empty range needs no node. Logs a fault at `warn`.
    ///
    /// # Errors
    ///
    /// The [`OutboardFault`] of the first page read that failed, or an
    /// internal fault for a closed bound.
    async fn first_group_nodes(
        &self,
        outboard: &mut OriginOutboard,
        hash: Hash,
        aligned: &AlignedRange,
    ) -> Result<SparseOutboard, OutboardFault> {
        let ranges = decdn_bao_range::first_group_ranges(
            aligned.blob_size(),
            aligned.fetch_start(),
            aligned.fetch_end().saturating_sub(aligned.fetch_start()),
        )
        .unwrap_or_default();
        let flight = self.inner.outboard_flights.get(hash);
        let _reading = flight.lock().await;
        let _open = self.inner.outboard_opens.acquire().await.map_err(|e| {
            OutboardFault::Failed(CacheError::Internal(
                anyhow::Error::new(e).context("outboard open bound closed"),
            ))
        })?;
        outboard.load_nodes(&ranges).await.inspect_err(|fault| {
            tracing::warn!(
                %hash,
                error = %fault,
                "origin outboard fetch failed; trying next origin",
            );
        })
    }

    /// Install the shared frequency estimator. Called once at bring-up when a
    /// `tinylfu` policy is selected; absent otherwise.
    pub fn set_frequency_estimator(&self, est: Arc<dyn crate::policy::FrequencyEstimator>) {
        self.inner.frequency.store(Arc::new(Some(est)));
    }

    /// Whether a shared frequency estimator is installed (ADR 040 / ADR 041).
    /// Introspection for bring-up wiring tests: the estimator is shared by any
    /// consumer that needs a heat signal — `tinylfu` eviction/admission and the
    /// `margin` serve-economics policy — so this only reports whether *some*
    /// consumer requested one, not which.
    #[cfg(any(test, feature = "test-util"))]
    #[must_use]
    pub fn has_frequency_estimator(&self) -> bool {
        self.inner.frequency.load().is_some()
    }

    /// Install the admission policy consulted at store-time (ADR 040). Called
    /// once at bring-up when a non-default policy is selected; otherwise the
    /// engine keeps [`crate::policy::AlwaysAdmit`].
    pub fn set_admission_policy(&self, policy: Arc<dyn crate::policy::AdmissionPolicy>) {
        self.inner.admission.store(Arc::new(policy));
    }

    /// Consult the admission policy for the segment `ctx`'s blob is stored in.
    fn admission_segment(&self, ctx: &crate::policy::AdmissionContext) -> crate::policy::Segment {
        self.inner.admission.load().admit(ctx)
    }

    /// `admission_segment` under a test-visible name, so policy wiring can be
    /// asserted without reaching through a fill.
    #[cfg(test)]
    pub fn admission_segment_for_test(
        &self,
        ctx: &crate::policy::AdmissionContext,
    ) -> crate::policy::Segment {
        self.admission_segment(ctx)
    }

    /// Set `hash`'s generic segment membership (ADR 040 § Signals in, decisions
    /// at the sweep). Pure in-memory metadata — the blob's commit tag still protects it from GC, so this does
    /// no tag I/O. [`crate::policy::Segment::Main`] is the absent default, so
    /// setting `Main` removes any entry; under `AlwaysAdmit` (always `Main`)
    /// this is a no-op and the map stays empty.
    pub fn set_segment(&self, hash: Hash, segment: crate::policy::Segment) {
        let mut guard = self
            .inner
            .segments
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        match segment {
            crate::policy::Segment::Main => {
                guard.remove(&hash);
            }
            crate::policy::Segment::Probation => {
                guard.insert(hash, segment);
            }
        }
    }

    /// Read `hash`'s segment membership; an untracked hash is
    /// [`crate::policy::Segment::Main`].
    #[must_use]
    pub fn segment_of(&self, hash: Hash) -> crate::policy::Segment {
        self.inner
            .segments
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&hash)
            .copied()
            .unwrap_or(crate::policy::Segment::Main)
    }

    /// Sum the sizes of the members of `seg`, using `sizes` for per-hash bytes.
    /// For `Main` (the untracked default) this sums every hash in `sizes` not
    /// present in the segment map. A test hook.
    #[cfg(any(test, feature = "test-util"))]
    #[must_use]
    pub fn segment_bytes(&self, seg: crate::policy::Segment, sizes: &HashMap<Hash, u64>) -> u64 {
        let guard = self
            .inner
            .segments
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        sizes
            .iter()
            .filter(|(h, _)| {
                guard
                    .get(*h)
                    .copied()
                    .unwrap_or(crate::policy::Segment::Main)
                    == seg
            })
            .fold(0u64, |acc, (_, sz)| acc.saturating_add(*sz))
    }

    /// Snapshot the generic segment membership for the sweep's
    /// [`crate::policy::EvictionContext`]. Only non-default (`Probation`)
    /// entries are present.
    #[must_use]
    pub fn segments_snapshot(&self) -> HashMap<Hash, crate::policy::Segment> {
        self.inner
            .segments
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// A permit from the own-origin draw pool ([`MAX_CONCURRENT_RANGE_PULLS`]).
    /// A full pool bumps `range_pull_permit_waits` and waits: the ranged draw
    /// is the only way a node serves its own origin. A wait past
    /// [`RANGE_PULL_PERMIT_WARN_AFTER`] logs one warning.
    async fn range_pull_permit(&self) -> CacheResult<tokio::sync::OwnedSemaphorePermit> {
        let pool = &self.inner.own_origin_range_pulls;
        if let Ok(permit) = Arc::clone(pool).try_acquire_owned() {
            return Ok(permit);
        }
        if let Some(m) = &self.inner.metrics {
            m.range_pull_permit_waits.inc();
        }
        tracing::debug!(
            bound = MAX_CONCURRENT_RANGE_PULLS,
            "origin range-pull pool is full; waiting for a permit",
        );
        let closed =
            |e| CacheError::Internal(anyhow::Error::new(e).context("range-pull bound closed"));
        let mut acquire = std::pin::pin!(Arc::clone(pool).acquire_owned());
        if let Ok(permit) = tokio::time::timeout(RANGE_PULL_PERMIT_WARN_AFTER, &mut acquire).await {
            return permit.map_err(closed);
        }
        tracing::warn!(
            bound = MAX_CONCURRENT_RANGE_PULLS,
            waited_secs = RANGE_PULL_PERMIT_WARN_AFTER.as_secs(),
            "origin range-pull pool still full; a slow or hung origin may be holding \
             permits for whole draws, stalling this fill",
        );
        acquire.await.map_err(closed)
    }

    /// Stream the header-less interleaved bao **wire** (ADR 038) for
    /// `aligned`'s span out of the origin roots that serve `ns`, verified
    /// against the root `H`: the raw-fetch half of a range pull WITHOUT the
    /// import (the node's [`crate::CacheStore`] sink admits, fed by
    /// `decdn_client::BlobSource`).
    ///
    /// Each root serves both halves of its own attempt: the outboard behind
    /// its `.meta` header and the data at one of the source paths the header
    /// names. A root's header comes from the per-root memo a presence walk
    /// filled, or one prefix read. The draw reads only the outboard pages
    /// that hold the nodes of its span and their paths to the root, each
    /// through the exact-length gate, and caches them. So its origin egress
    /// and memory follow the span, never the blob (ADR 005). The root whose
    /// first outboard page is cached goes first and reuses its pages. The
    /// data comes from the first source whose first window the origin
    /// serves; later windows of the draw read the same path. A missing source
    /// advances to the next source, and a root with no source left, a
    /// decline or a transport fault advances to the next root. Each origin
    /// read runs under [`Self::set_origin_read_budget`]'s budget. A verify
    /// fault evicts the pages the draw used, so the next draw reads them
    /// again. The wire is produced window by window
    /// ([`crate::RANGE_PULL_WINDOW_BYTES`]) by a background encode that holds
    /// a permit from the engine-wide pool of
    /// [`crate::MAX_CONCURRENT_RANGE_PULLS`] from the first data window on,
    /// so memory stays about two windows plus the pages read, whatever the
    /// span (#2065). The `.meta` header and the first outboard nodes are read
    /// before the permit, so a slow outboard read holds no permit.
    ///
    /// Every failure here is a HARD fault: the ranged draw is the only way a
    /// node serves its own origin, and by the time this runs the node has
    /// signed a `StreamResponse` committing to serve under `H`. A missing or
    /// broken origin object is a local-origin fault to surface, not upstream
    /// corruption to route around (there is no upstream). A fault after the
    /// wire has started ends it with a terminal `Err` from
    /// [`OriginRangeWire::next_chunk`].
    ///
    /// # Errors
    ///
    /// - [`CacheError::VerifyFailed`]: no root opened the range, and a root
    ///   served a wrong-length outboard, a wrong-length first window or a
    ///   first window whose first chunk group fails verification, or its
    ///   header states another size; none can verify against `H`.
    /// - [`CacheError::OriginError`]: no root opened the range: at least one
    ///   failed with a transport fault or a timeout, or its `.meta` does not
    ///   parse or verify (the last such fault), or every routed root is
    ///   missing the `.meta`, the outboard or every source.
    pub async fn origin_range_wire(
        &self,
        hash: Hash,
        ns: NamespaceId,
        aligned: &AlignedRange,
    ) -> CacheResult<OriginRangeWire> {
        let opened = match self.open_range_cursor(hash, ns, aligned).await {
            Ok(opened) => opened,
            Err(e) => {
                self.memoise_range_fault(hash, None, &e);
                return Err(e);
            }
        };
        // The wire owns the cursor and the outboard, and with them the root's
        // backend and breaker: a `set_origins` from here on leaves this draw
        // on its root.
        let ix = opened.root;
        let wire = OriginRangeWire::spawn(opened.cursor, opened.outboard, aligned, opened.permit);
        let engine = self.clone();
        Ok(wire.on_fault(move |fault| engine.memoise_range_fault(hash, Some(ix), fault)))
    }

    /// Remember a fault that a ranged read of `hash` found in an origin
    /// root's objects after a `Present` presence answer: an outboard cut
    /// short, a missing or stale source, an origin that ignores `Range`, or a
    /// read that failed past its retries. The root at `root` (the one the
    /// draw read, when one opened) holds `Fault` in the per-root header memo
    /// for the fault TTL, and the presence answers of `hash` are dropped, so
    /// the next [`Self::origin_presence`] walk answers `Fault` from that root
    /// with no read. A later open then refuses at open and pulls through
    /// from a peer instead of answering `ok: true` and refusing after the
    /// payer's first proof. A root that failed before a draw opened is marked
    /// by the open itself. A [`CacheError::Internal`] is this process's
    /// fault, not the origin's, and changes nothing.
    fn memoise_range_fault(&self, hash: Hash, root: Option<RootId>, fault: &CacheError) {
        if !matches!(
            fault,
            CacheError::OriginError { .. } | CacheError::VerifyFailed { .. }
        ) {
            return;
        }
        if let Some(m) = &self.inner.metrics {
            m.origin_range_faults.inc();
        }
        if let Some(ix) = root {
            self.mark_root_fault(hash, ix, fault.display_chain().to_string());
        }
        let mut memo = self.probe_memo_lock();
        tracing::warn!(
            %hash,
            fault_ttl_secs = memo.fault_ttl().as_secs(),
            error = %fault.display_chain(),
            "origin range read faulted after a present `.meta`; memoising the fault: \
             opens for this hash answer not-held until it expires"
        );
        memo.forget(|(h, _)| *h == hash);
    }

    /// Hold `Fault` for the root `root` in the per-root header memo, for the
    /// fault TTL: a range read of it failed. `cause` names the failure.
    fn mark_root_fault(&self, hash: Hash, root: RootId, cause: String) {
        self.memoise_root(
            hash,
            root,
            RootRead::Fault {
                transient: false,
                cause,
            },
        );
    }

    /// Memoise `read` as the answer of the root `root` for `hash`, if the
    /// engine still serves that root. A read that finishes after
    /// [`Self::set_origins`] removed its root leaves no entry: the check runs
    /// under the memo lock, and the swap publishes the new roots before it
    /// purges the removed ones under the same lock.
    fn memoise_root(&self, hash: Hash, root: RootId, read: RootRead) {
        let mut memo = self.root_memo_lock();
        if self.inner.origins.load().iter().any(|live| live.id == root) {
            memo.insert((hash, root), read, Instant::now());
        }
    }

    /// The size proof that `hash` is `size` bytes long, or `None` when the
    /// node cannot prove that size (ADR 005 § Bounded byte ranges). A
    /// node states no size without it.
    ///
    /// The engine looks in turn at:
    ///
    /// 1. the proof it holds in memory for the hash;
    /// 2. the proof it keeps in its store;
    /// 3. the last chunk group in its own store, for a complete blob or a
    ///    partial blob that holds its tail;
    /// 4. the origin roots, through [`Self::origin_presence`] in
    ///    [`ANY_NAMESPACE`]: its walk reads each root's `.meta` header once
    ///    and keeps the verified proof in memory, so a lookup after a
    ///    presence answer reads no origin. An origin blob with no `.meta` has
    ///    no provable size here: `decdn origin index` writes it.
    ///
    /// Every proof it finds is verified against `hash` and `size` before it
    /// is kept and returned. A proof that does not verify is skipped, so a
    /// wrong `size` gives `None`. An origin fault, memoised or live, gives
    /// `None`.
    ///
    /// A proof of a blob the store holds and tracks is written to the store
    /// too ([`Self::keep_size_proof`] says how).
    pub async fn size_proof(&self, hash: Hash, size: u64) -> Option<Bytes> {
        if let Some(kept) = self.inner.size_proofs.get(&hash) {
            if kept.size != size {
                // The kept proof proves another size, so this size is wrong.
                return None;
            }
            if !kept.stored && self.store_size_proof_if_held(hash, size, &kept.proof).await {
                self.inner.size_proofs.mark_stored(&hash);
            }
            return Some(kept.proof);
        }
        if let Some(proof) = self.stored_size_proof(hash, size).await {
            self.inner
                .size_proofs
                .insert(hash, size, proof.clone(), true);
            return Some(proof);
        }
        let proof = match self.local_size_proof(hash, size).await {
            Some(proof) => proof,
            None => self.origin_size_proof(hash, size).await?,
        };
        if !decdn_bao_range::verify_size_proof(*hash.as_bytes(), size, &proof) {
            return None;
        }
        let stored = self.store_size_proof_if_held(hash, size, &proof).await;
        self.inner
            .size_proofs
            .insert(hash, size, proof.clone(), stored);
        Some(proof)
    }

    /// The proof the engine keeps for `hash` and the size it proves, with no
    /// I/O. A test hook.
    #[cfg(any(test, feature = "test-util"))]
    #[must_use]
    pub fn kept_size_proof(&self, hash: Hash) -> Option<(u64, Bytes)> {
        self.inner
            .size_proofs
            .get(&hash)
            .map(|kept| (kept.size, kept.proof))
    }

    /// Keep `proof` as the size proof of `hash` when it proves `size`. A node
    /// keeps the proof it verified from its upstream, so it serves the proof
    /// before it holds the tail of the blob. Returns whether the proof
    /// verified and was kept.
    ///
    /// The proof is kept in memory at once. It is written to the store once
    /// the store holds bytes of the blob: when the pull admits its first
    /// bytes, or at the next lookup. So a pull that lands nothing leaves no
    /// proof in the store. A stored proof is a named tag
    /// `decdn-sizeproof-{hex}/{size}/{proof}` whose value is the empty blob,
    /// so it never keeps the content blob from GC and never counts as cached
    /// content. It survives a restart. Evicting or quarantining the blob
    /// deletes it, and a rescan deletes a proof whose blob the store no
    /// longer tracks.
    pub async fn keep_size_proof(&self, hash: Hash, size: u64, proof: &[u8]) -> bool {
        if !decdn_bao_range::verify_size_proof(*hash.as_bytes(), size, proof) {
            return false;
        }
        let proof = Bytes::copy_from_slice(proof);
        let stored = self.store_size_proof_if_held(hash, size, &proof).await;
        self.inner.size_proofs.insert(hash, size, proof, stored);
        true
    }

    /// Whether the store holds bytes of `hash` and tracks it: it has an
    /// access time or a pin, so a released blob counts as gone.
    async fn tracks(&self, hash: Hash) -> bool {
        self.tracking(hash).await == Some(true)
    }

    /// [`Self::tracks`], with `None` when the store cannot answer.
    async fn tracking(&self, hash: Hash) -> Option<bool> {
        if !self.inner.access_times.contains_key(&hash) && !self.is_pinned(hash) {
            return Some(false);
        }
        match self.inner.store.blobs().status(hash).await {
            Ok(status) => Some(!matches!(
                status,
                iroh_blobs::api::blobs::BlobStatus::NotFound
            )),
            Err(_) => None,
        }
    }

    /// Write the size proof tag of `hash` when the store holds and tracks the
    /// blob. Returns whether it wrote the tag. A store fault only logs: the
    /// proof stays in memory, and a later lookup writes it.
    async fn store_size_proof_if_held(&self, hash: Hash, size: u64, proof: &[u8]) -> bool {
        if self.refuses(hash) || !self.tracks(hash).await {
            return false;
        }
        let name = size_proof_tag(hash, size, proof);
        match self
            .inner
            .store
            .tags()
            .set(name, HashAndFormat::raw(Hash::EMPTY))
            .await
        {
            Ok(()) => true,
            Err(err) => {
                tracing::warn!(%hash, error = %err, "could not keep the size proof in the store");
                false
            }
        }
    }

    /// The size proof of `size` that the store keeps for `hash`, verified.
    async fn stored_size_proof(&self, hash: Hash, size: u64) -> Option<Bytes> {
        let prefix = size_proof_tag_prefix(hash);
        let mut tags = self.inner.store.tags().list_prefix(&prefix).await.ok()?;
        while let Some(info) = tags.next().await {
            let Ok(info) = info else { continue };
            let Some((stored, proof)) = parse_size_proof_tag(info.name.as_ref(), prefix.len())
            else {
                continue;
            };
            if stored == size && decdn_bao_range::verify_size_proof(*hash.as_bytes(), size, proof) {
                return Some(Bytes::copy_from_slice(proof));
            }
        }
        None
    }

    /// Delete each size proof tag whose blob the store no longer holds or
    /// tracks (no access time and no pin). Eviction deletes the proof of a
    /// blob it removes, so this catches the rest: a blob GC reclaimed, or a
    /// proof left by a crash between a release and its tag delete. It runs at
    /// open and in every origin rescan, so the stored proofs stay bounded by
    /// the blobs the store tracks. Returns how many tags it deleted.
    ///
    /// It deletes a tag only when the blob is known gone. It keeps a tag whose
    /// blob status the store cannot answer, and it deletes nothing when the
    /// open-time recency seed failed: the access times then miss blobs the
    /// store holds.
    ///
    /// # Errors
    ///
    /// [`CacheError::Store`] when the store cannot list or delete tags.
    pub async fn sweep_orphan_size_proofs(&self) -> CacheResult<u64> {
        if !self.inner.recency_seeded.load(Ordering::Acquire) {
            return Ok(0);
        }
        let tags = self.inner.store.tags();
        let mut orphans = Vec::new();
        {
            let mut stream = tags
                .list_prefix(SIZE_PROOF_TAG_PREFIX)
                .await
                .map_err(|e| CacheError::Store(anyhow::Error::from(e)))?;
            while let Some(info) = stream.next().await {
                let info = info.map_err(|e| CacheError::Store(anyhow::Error::from(e)))?;
                let gone = match size_proof_tag_hash(info.name.as_ref()) {
                    Some(hash) => self.tracking(hash).await == Some(false),
                    None => true,
                };
                if gone {
                    orphans.push(info.name);
                }
            }
        }
        let mut deleted = 0u64;
        for name in orphans {
            deleted += tags
                .delete(name)
                .await
                .map_err(|e| CacheError::Store(anyhow::Error::from(e)))?;
        }
        Ok(deleted)
    }

    /// Build the proof from the last chunk group in the local store.
    async fn local_size_proof(&self, hash: Hash, size: u64) -> Option<Bytes> {
        if size == 0 {
            return Some(Bytes::new());
        }
        let tail_start = decdn_bao_range::size_proof_tail_start(size);
        let wire = self
            .export_bao_range(hash, tail_start, size - tail_start, size)
            .await
            .ok()?;
        decdn_bao_range::size_proof_from_tail_wire(*hash.as_bytes(), size, &wire).ok()
    }

    /// The origin's proof that `hash` is `size` bytes long, through
    /// [`Self::origin_presence`]: its walk keeps the verified proof, so this
    /// reads no origin when a presence answer already stands with its proof.
    /// `None` when no origin holds the blob at `size`, or the walk faulted.
    async fn origin_size_proof(&self, hash: Hash, size: u64) -> Option<Bytes> {
        if self.inner.origins.load().is_empty() {
            return None;
        }
        match self
            .origin_presence_with_proof(hash, ANY_NAMESPACE, true, WalkFor::Node)
            .await
        {
            OriginPresence::Present(proven) if proven == size => {}
            OriginPresence::Present(_) | OriginPresence::Fault | OriginPresence::OverBudget => {
                return None;
            }
            OriginPresence::Absent => {
                if let Some(m) = &self.inner.metrics {
                    m.size_proof_origin_missing.inc();
                }
                tracing::debug!(
                    %hash,
                    size,
                    "no origin root serves a `.meta` for this blob, so the node states \
                     no size for it and does not serve it from its origin"
                );
                return None;
            }
        }
        self.inner
            .size_proofs
            .get(&hash)
            .and_then(|kept| (kept.size == size).then_some(kept.proof))
    }

    /// Open a cursor on the first root routing `ns` that serves both the
    /// outboard nodes of the first chunk group of `aligned` and a first
    /// window of the right length, whose first chunk group verifies, from one
    /// of its sources. The walk reads one snapshot of the roots. The root
    /// whose first outboard page is cached goes first. Each root reads its
    /// own pages through the exact-length gate. A per-root miss, transport
    /// fault, `.meta` that does not parse or verify, wrong-length outboard
    /// page, or first window that cannot verify advances to the next root, so
    /// a broken root never shadows a healthy later one. A root whose `.meta`
    /// is present but serves no range is held `Fault` in the per-root header
    /// memo, and roots held `Fault` are tried after every other routed root.
    /// Each root takes the range-pull permit after its outboard nodes, just
    /// before its first data window, and the opened draw keeps it. Errors as
    /// [`Self::origin_range_wire`].
    async fn open_range_cursor(
        &self,
        hash: Hash,
        ns: NamespaceId,
        aligned: &AlignedRange,
    ) -> CacheResult<OpenedRange> {
        let roots = self.inner.origins.load_full();
        let cached = self
            .inner
            .outboards
            .cached_root(hash, expected_outboard_len(aligned.blob_size()));
        let order = self.range_order(&roots, hash, cached);
        let mut last_err: Option<CacheError> = None;
        let mut wrong_length = false;
        for live in order {
            if !live.root.routes(&ns) {
                continue;
            }
            let ix = live.id;
            let origin = &live.root.origin;
            let meta = match self.root_meta_for_range(hash, live).await {
                RootRead::Present(meta) => meta,
                RootRead::Absent => continue,
                RootRead::Fault { cause, .. } => {
                    last_err = Some(CacheError::OriginError {
                        hash,
                        source: anyhow::anyhow!("{:?} origin: {cause}", origin.kind()),
                    });
                    continue;
                }
            };
            // A verified size proof binds the size to `H`, so a header that
            // reaches here states the size `aligned` was built from; this arm
            // only guards a caller that aligned against some other size.
            if meta.header.size != aligned.blob_size() {
                tracing::warn!(
                    %hash,
                    kind = ?origin.kind(),
                    stated = meta.header.size,
                    expected = aligned.blob_size(),
                    "own origin `.meta` states another size; trying next origin",
                );
                wrong_length = true;
                continue;
            }
            let mut outboard = self.origin_outboard(live, hash, &meta, aligned.blob_size());
            let nodes = match self.first_group_nodes(&mut outboard, hash, aligned).await {
                Ok(nodes) => nodes,
                Err(fault @ OutboardFault::WrongLength { .. }) => {
                    self.mark_root_fault(hash, ix, fault.to_string());
                    wrong_length = true;
                    continue;
                }
                Err(fault) => {
                    let e = fault.into_cache_error(hash);
                    self.mark_root_fault(hash, ix, e.display_chain().to_string());
                    last_err = Some(e);
                    continue;
                }
            };
            // A root that fails here drops the permit before the next root
            // reads its outboard.
            let held = self.range_pull_permit().await?;
            match self
                .open_source_cursor(live, hash, &meta, aligned, &nodes)
                .await
            {
                SourceOpen::Opened(cursor) => {
                    return Ok(OpenedRange {
                        root: ix,
                        cursor,
                        outboard,
                        permit: held,
                    });
                }
                SourceOpen::Failed { err, wrong } => {
                    drop(held);
                    if wrong {
                        // No source verified, so the outboard may be the bad
                        // half: the next draw reads its pages again.
                        outboard.evict();
                    }
                    wrong_length |= wrong;
                    let cause = err.as_ref().map_or_else(
                        || "every source served a first window that cannot verify".to_owned(),
                        |e| e.display_chain().to_string(),
                    );
                    self.mark_root_fault(hash, ix, cause);
                    if err.is_some() {
                        last_err = err;
                    }
                }
            }
        }
        match (last_err, wrong_length) {
            (Some(e), _) => Err(e),
            (None, true) => Err(CacheError::VerifyFailed { expected: hash }),
            (None, false) => Err(no_range(
                hash,
                "no origin root in the namespace holds its `.meta`",
            )),
        }
    }

    /// The order [`Self::open_range_cursor`] tries `roots` in for `hash`: the
    /// root `cached` (whose outboard is cached) first, then the rest in
    /// configured order. Roots whose header memo holds a range fault go last:
    /// a stale root must not keep failing draws a healthy later root would
    /// serve. They stay as a last resort, read live, so a lone root still
    /// gets retried.
    fn range_order<'r>(
        &self,
        roots: &'r [Arc<LiveRoot>],
        hash: Hash,
        cached: Option<RootId>,
    ) -> Vec<&'r Arc<LiveRoot>> {
        let first = cached.and_then(|id| roots.iter().find(|live| live.id == id));
        let (mut healthy, faulted): (Vec<&Arc<LiveRoot>>, Vec<&Arc<LiveRoot>>) = first
            .into_iter()
            .chain(
                roots
                    .iter()
                    .filter(|live| first.is_none_or(|f| f.id != live.id)),
            )
            .partition(|live| {
                !matches!(
                    self.memoised_root(hash, live.id),
                    Some(RootRead::Fault { .. })
                )
            });
        healthy.extend(faulted);
        healthy
    }

    /// Open a cursor on the first source of `meta` whose first window the
    /// root `live` serves at the right length and whose first chunk group
    /// verifies against `H` through `nodes`, the outboard nodes on that
    /// group's path. A missing source, a source
    /// that faults, a wrong-length first window and a first chunk group that
    /// fails verification each advance to the next source. A source that
    /// changed only past its first chunk group opens here, and its draw
    /// faults mid-stream. The cursor holds the root's backend and breaker
    /// itself, so a later [`Self::set_origins`] leaves its draw on this root.
    async fn open_source_cursor(
        &self,
        live: &LiveRoot,
        hash: Hash,
        meta: &RootMeta,
        aligned: &AlignedRange,
        nodes: &SparseOutboard,
    ) -> SourceOpen {
        let origin = &live.root.origin;
        let budget = self.origin_read_budget();
        let mut err: Option<CacheError> = None;
        let mut wrong = false;
        for source in &meta.header.sources {
            let opened = OriginRangeCursor::open(
                Arc::clone(origin),
                hash,
                source.path.as_str().to_owned(),
                aligned,
                budget,
                self.read_guard(live),
                self.inner.metrics.clone(),
            )
            .await;
            match opened {
                Ok(Some(cursor)) => match first_window_fault(&cursor, nodes) {
                    None => return SourceOpen::Opened(cursor),
                    Some(why) => {
                        tracing::warn!(
                            %hash,
                            kind = ?origin.kind(),
                            source = %source.path,
                            why,
                            "own origin source's first range window cannot verify against \
                             H; trying next source",
                        );
                        wrong = true;
                    }
                },
                Ok(None) => {}
                Err(e) => {
                    tracing::warn!(
                        %hash,
                        kind = ?origin.kind(),
                        source = %source.path,
                        error = %e.display_chain(),
                        "own origin source range open failed; trying next source",
                    );
                    err = Some(e);
                }
            }
        }
        if err.is_none() && !wrong {
            err = Some(no_range(
                hash,
                "no source its `.meta` names exists; re-run `decdn origin index` for the object",
            ));
        }
        SourceOpen::Failed { err, wrong }
    }

    /// Import an already-encoded interleaved bao range for `hash`, verified
    /// against the root on import (iroh-blobs `import_bao_bytes`). Thin
    /// wrapper over the store call, exposed so `NodeRangedStore::admit` need
    /// not reach into the private store handle. Records recency, like every
    /// fill path, so the partial it leaves is an eviction candidate. An admit
    /// that completes a discovery block announces the hash on
    /// [`Self::subscribe_inserts`]. It stores nothing while free disk is low
    /// ([`Self::set_low_disk`]).
    pub async fn admit_bao(
        &self,
        hash: Hash,
        chunk_ranges: bao_tree::ChunkRanges,
        bao_bytes: bytes::Bytes,
    ) -> CacheResult<()> {
        if self.is_low_disk() {
            return Err(low_disk_fault());
        }
        let imported = self
            .inner
            .store
            .blobs()
            .import_bao_bytes(hash, chunk_ranges.clone(), bao_bytes)
            .await
            .map_err(|e| {
                CacheError::Store(anyhow::Error::from(e).context("admit_bao: import_bao_bytes"))
            });
        let finished = match imported {
            Ok(()) => match self.protect_partial(hash).await {
                Ok(()) => {
                    self.record_partial_fill(hash).await;
                    Ok(())
                }
                Err(e) => Err(e),
            },
            Err(e) => Err(e),
        };
        // On success and failure alike, as in `admit_bao_stream`: items the store
        // verified before a fault stay on disk.
        self.announce_completed_blocks(hash, &chunk_ranges).await;
        finished
    }

    /// Stream the header-less bao for `chunk_ranges` of `hash` (a `total_bytes`
    /// blob) off `reader` into the cache as a **partial**, O(chunk-group),
    /// verifying against the root incrementally. Returns the drained `reader`
    /// (for `BlobSource::finish`).
    ///
    /// Drives `bao_tree`'s [`ResponseDecoder`] directly over the header-less wire
    /// (ADR 038 — the size is the trusted `total_bytes`, not an in-band prefix),
    /// forwarding each leaf, with the proof nodes before it, to iroh-blobs'
    /// `import_bao` handle. The decoder pulls one chunk at a time and the import
    /// channel backpressures, so memory stays O(one leaf and its proof nodes), not
    /// O(range size).
    ///
    /// When a serve leg shares this fill (`session`), the decoder's `Parent` items
    /// ARE the outboard proof nodes, so they are captured into the shared session
    /// in the SAME decode pass — no post-admit `export_bao` read-back that would
    /// re-stream the whole range through the store actor a second time (#1790 item
    /// 4). Each leaf's run of proof nodes goes into the session in one batch just
    /// before that leaf goes to the store, so a parked serve leg encodes its first
    /// frame after the first leaf, not after the whole range, and wakes at most once
    /// per leaf. Front-to-back admits union to the whole tree.
    ///
    /// # Errors
    ///
    /// - [`CacheError::VerifyFailed`] — the decoder rejected a chunk group or
    ///   parent hash against the root `hash`: the forwarded bytes are corrupt
    ///   (a lying upstream). The leaves verified before the fault stay in the
    ///   store.
    /// - [`CacheError::Feed`] — a truncated or failed feed off `reader`, or a zero
    ///   `total_bytes` for a non-empty `hash`: the sender's fault (distinct from
    ///   corruption — see `classify_admit_decode_error`).
    /// - [`CacheError::Store`] — a fault of this node's store or its import
    ///   channel, or free disk that is low ([`Self::set_low_disk`]). A low disk
    ///   ends the admit after the leaf that landed last, and the store keeps
    ///   every leaf up to it.
    ///
    /// The `reader` is carried on BOTH result arms: `Ok(reader)` on success and
    /// `Err((reader, err))` on failure. The error arm hands it back so the
    /// caller can recover a typed peer fault the reader parked while filling
    /// (`PullStalled`/`PullTimeout`/`UpstreamRefused`/`UpstreamVoucherRejected`/
    /// buyer-side `LocalPullFault`) — that parked fault is the real reason the
    /// stream stopped, and it beats the generic truncated-feed `CacheError` the
    /// decoder sees. This crate does not read the fault itself (it must not
    /// depend on `decdn-client`); it only returns the reader so the node ingest
    /// path can.
    pub async fn admit_bao_stream<R>(
        &self,
        hash: Hash,
        chunk_ranges: ChunkRanges,
        total_bytes: u64,
        reader: R,
        session: Option<&Arc<crate::FillSession>>,
    ) -> Result<R, (R, CacheError)>
    where
        R: AsyncStreamReader + Send,
    {
        self.admit_bao_stream_until(
            hash,
            chunk_ranges,
            total_bytes,
            reader,
            session,
            AdmitControl::default(),
        )
        .await
        .map(|(reader, _)| reader)
    }

    /// [`Self::admit_bao_stream`] under `control`: it reports the verified
    /// prefix as each chunk group lands, and stops early once that prefix
    /// reaches an end the caller lowers while the admit runs.
    ///
    /// After each verified chunk group it calls
    /// [`AdmitControl::on_progress`] with the end of the verified prefix, as a
    /// byte offset into the blob, and then reads [`AdmitControl::stop_at`]
    /// with `SeqCst`. Once the prefix reaches that end, and the admitted
    /// ranges continue past it, the admit keeps what it verified, protects the
    /// partial as a whole admit does, and returns [`AdmitEnd::Stopped`]
    /// without reading further. A chunk group ends at a boundary of the
    /// pre-order bao encoding, so the stopped prefix verifies on its own.
    /// With either control set, `chunk_ranges` must be one contiguous range,
    /// so the furthest chunk group verified ends the verified prefix.
    ///
    /// The progress call follows the hand-off of the chunk group to the
    /// store's import, so a read of the present ranges right after it can
    /// still miss that group. The call returns only once the store has
    /// written every group it verified.
    ///
    /// # Errors
    ///
    /// As [`Self::admit_bao_stream`], plus [`CacheError::Internal`] for a
    /// controlled admit over more than one span, before any byte is read.
    #[allow(clippy::too_many_lines)] // one decode pass, with every way it can end
    pub async fn admit_bao_stream_until<R>(
        &self,
        hash: Hash,
        chunk_ranges: ChunkRanges,
        total_bytes: u64,
        reader: R,
        session: Option<&Arc<crate::FillSession>>,
        control: AdmitControl<'_>,
    ) -> Result<(R, AdmitEnd), (R, CacheError)>
    where
        R: AsyncStreamReader + Send,
    {
        if let Err(e) = control.check_span(&chunk_ranges) {
            return Err((reader, e));
        }
        let Some(size) = NonZeroU64::new(total_bytes) else {
            // An empty blob has no bao to decode. Mirror iroh-blobs' own
            // `import_bao_reader`: the canonical empty hash is a no-op success
            // (nothing to import, store, or protect), while a zero size under any
            // other hash is an upstream inconsistency (the signed `total_bytes`
            // disagrees with a non-empty content hash) — the sender's fault.
            if hash == Hash::EMPTY {
                return Ok((reader, AdmitEnd::Drained));
            }
            return Err((
                reader,
                CacheError::Feed(anyhow::anyhow!(
                    "admit_bao_stream: zero total_bytes for non-empty hash {hash}"
                )),
            ));
        };
        // A store budget binds only with a session to hand the leaves past it to.
        let mut router = StoreRouter::new(control.store_budget.filter(|_| session.is_some()));
        if self.is_low_disk() && !router.pass_the_rest() {
            return Err((reader, low_disk_fault()));
        }
        let tree = bao_tree::BaoTree::new(total_bytes, crate::range_pull::IROH_BLOCK_SIZE);
        let capture_into = session.cloned();
        let admitted = chunk_ranges.clone();
        let ranges_end = ranges_end_bytes(&chunk_ranges, total_bytes);

        let handle = match self
            .inner
            .store
            .blobs()
            .import_bao(hash, size, ADMIT_BAO_LOCAL_UPDATE_CAP)
            .await
        {
            Ok(handle) => handle,
            Err(e) => {
                return Err((
                    reader,
                    CacheError::Store(
                        anyhow::Error::from(e).context("admit_bao_stream: import_bao"),
                    ),
                ));
            }
        };
        // Split the handle so the decode driver owns the item sender while the store
        // result is awaited concurrently. The sender is bounded, so both halves must
        // make progress together — fully draining the driver before awaiting the
        // result would deadlock once the channel fills.
        let tx = handle.tx;
        let rx = handle.rx;

        let driver = async move {
            let mut decoder = ResponseDecoder::new(hash.into(), chunk_ranges, tree, reader);
            let mut pairs = Vec::new();
            // The end of the furthest chunk group verified so far.
            let mut verified_end = 0u64;
            loop {
                match decoder.next().await {
                    ResponseDecoderNext::More((rest, item)) => {
                        let item = match item {
                            Ok(item) => item,
                            // A decode/verify fault (corrupt bytes) or a truncated
                            // feed. Recover the reader and surface the decoder's
                            // `io::Error` for classification.
                            Err(e) => {
                                break (
                                    rest.finish(),
                                    Err(std::io::Error::from(e)),
                                    Ok(AdmitEnd::Drained),
                                );
                            }
                        };
                        let leaf_end = StoreRouter::leaf_end(&item);
                        // The `Parent` items ARE the outboard proof nodes; capture
                        // them for the serve leg here, in the one decode pass, rather
                        // than re-reading them back out of the store afterwards. The
                        // decoder yields a leaf's proof nodes, already verified, right
                        // before that leaf, so each run is published in one batch as
                        // its leaf arrives.
                        if let Some(session) = &capture_into {
                            if let BaoContentItem::Parent(parent) = &item {
                                pairs.push((parent.node, parent.pair));
                            } else if !pairs.is_empty() {
                                session.capture_many(pairs.drain(..));
                            }
                        }
                        let mut sent = true;
                        for item in router.route(item, capture_into.as_ref()) {
                            sent = sent && tx.send(item).await.is_ok();
                        }
                        if !sent {
                            // The store import ended before this item landed — its
                            // result (awaited below) explains why. Recover the reader.
                            break (rest.finish(), Ok(pairs), Ok(AdmitEnd::Drained));
                        }
                        if let Some(end) = leaf_end {
                            if !router.passing
                                && let Some(cb) = control.on_stored
                            {
                                cb();
                            }
                            verified_end = verified_end.max(end);
                            if let Some(cb) = control.on_progress {
                                cb(verified_end);
                            }
                            // A lowered end this prefix reached stops the admit
                            // here. The progress call above published the prefix
                            // before the end is read, the order a caller that
                            // lowers it relies on.
                            if verified_end < ranges_end
                                && control
                                    .stop_at
                                    .is_some_and(|stop| verified_end >= stop.load(Ordering::SeqCst))
                            {
                                break (rest.finish(), Ok(pairs), Ok(AdmitEnd::Stopped));
                            }
                            // A low disk takes no leaf after this one: hand the
                            // rest over, or stop where a lowered end would.
                            if verified_end < ranges_end
                                && self.is_low_disk()
                                && !router.pass_the_rest()
                            {
                                break (rest.finish(), Ok(pairs), Err(low_disk_fault()));
                            }
                        }
                        decoder = rest;
                    }
                    ResponseDecoderNext::Done(reader) => {
                        break (reader, Ok(pairs), Ok(AdmitEnd::Drained));
                    }
                }
            }
            // `tx` drops here, ending the fed item stream so the store finalizes.
        };
        // Await the store's result concurrently with the decode: the item channel is
        // bounded, so the store must drain it while the driver fills it.
        let ((reader, decode_res, end), store_res) = tokio::join!(driver, rx);

        let finished = self
            .settle_admit(hash, total_bytes, decode_res, store_res, session)
            .await;
        // On success and failure alike: the store keeps every verified leaf
        // within its budget, and a gap-fill retry admits only the missing ranges, so
        // a block this admit completed is announced here or not at all.
        self.announce_completed_blocks(hash, &admitted).await;
        match finished.and(end) {
            Ok(end) => Ok((reader, end)),
            Err(e) => Err((reader, e)),
        }
    }

    /// Settle one streamed admit once its decode and the store import have
    /// both ended: classify a fault, else protect the partial, label its
    /// segment, record the fill, and hand the last proof nodes to `session`.
    async fn settle_admit<E, D>(
        &self,
        hash: Hash,
        total_bytes: u64,
        decode_res: Result<ProofPairs, std::io::Error>,
        store_res: Result<Result<(), E>, D>,
        session: Option<&Arc<crate::FillSession>>,
    ) -> CacheResult<()>
    where
        anyhow::Error: From<E>,
    {
        // A decode/verify fault names the real cause (corrupt upstream vs
        // truncated feed) and wins over the store side.
        let pairs = match decode_res {
            Ok(pairs) => pairs,
            Err(io_err) => {
                if let Ok(Err(e)) = store_res {
                    let e = anyhow::Error::from(e);
                    tracing::warn!(
                        %hash,
                        error = %format_args!("{e:#}"),
                        "the store import failed too, behind a decode fault"
                    );
                }
                return Err(classify_admit_decode_error(hash, io_err));
            }
        };
        // Then the store's own result, or a dropped receiver (the store task died).
        match store_res {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                return Err(CacheError::Store(
                    anyhow::Error::from(e).context("admit_bao_stream: store import"),
                ));
            }
            Err(_recv) => {
                return Err(CacheError::Store(anyhow::anyhow!(
                    "admit_bao_stream: import result channel dropped"
                )));
            }
        }

        // ADR 040: consult the admission policy, then label the segment only
        // after `protect_partial` succeeds, so a failed protect leaves no stale
        // membership entry for an unprotected blob. Under the default
        // `AlwaysAdmit` the segment is `Main`, so `set_segment` is a no-op —
        // membership is pure in-memory metadata, no tag I/O.
        let admission_ctx = crate::policy::AdmissionContext {
            hash,
            known_size: Some(total_bytes),
        };
        let segment = self.admission_segment(&admission_ctx);
        self.protect_partial(hash).await?;
        self.set_segment(hash, segment);
        // Recency only, like every fill path: the partial becomes an eviction
        // candidate even when no serve follows (an aborted or unpaid serve leg
        // never reaches `observe_hit`), so the bytes `size_snapshot` counts can
        // be released.
        self.record_partial_fill(hash).await;
        // Capture any proof nodes left after the last leaf. `pairs` is empty
        // when no serve leg shares this fill.
        if let Some(session) = session {
            session.capture_many(pairs);
        }
        Ok(())
    }

    /// Import `bytes` into the store as one whole, tagged blob and return its
    /// hash, as a completed fill leaves it: the blob is GC-protected, carries
    /// an access time, and is announced on [`Self::subscribe_inserts`]. For
    /// seeding a store in tests.
    ///
    /// # Errors
    ///
    /// [`CacheError::Store`] when the store cannot import the bytes.
    #[cfg(any(test, feature = "test-util"))]
    pub async fn insert_blob(&self, bytes: impl Into<Bytes>) -> CacheResult<Hash> {
        let tag = self
            .inner
            .store
            .blobs()
            .add_bytes(bytes.into())
            .await
            .map_err(|e| CacheError::Store(anyhow::Error::from(e)))?;
        self.record_access(tag.hash);
        let _ = self.inner.inserts_tx.send(tag.hash);
        Ok(tag.hash)
    }

    /// Read the whole blob `hash` back out of the store. For tests.
    ///
    /// # Errors
    ///
    /// [`CacheError::Store`] when the store does not hold the whole blob.
    #[cfg(any(test, feature = "test-util"))]
    pub async fn read_blob(&self, hash: Hash) -> CacheResult<Bytes> {
        self.inner
            .store
            .blobs()
            .get_bytes(hash)
            .await
            .map_err(|e| CacheError::Store(anyhow::Error::from(e)))
    }

    /// Flush ephemeral state to disk. The iroh-blobs store does its own
    /// cleanup on drop, but only an explicit
    /// [`iroh_blobs::store::fs::FsStore`] shutdown guarantees that in-flight
    /// writes survive a crash of the surrounding process, so the runtime
    /// calls this during graceful shutdown.
    pub async fn shutdown(&self) -> CacheResult<()> {
        tracing::debug!("flushing cache engine store");
        self.inner
            .store
            .shutdown()
            .await
            .map_err(|e| CacheError::Store(anyhow::Error::from(e)))
    }

    /// Return the last access time for `hash`, or `None` if the hash has had
    /// no access since open.
    ///
    /// A blob that was on disk at open and has had no access since holds the
    /// open-time recency seed in `access_times`. The seed is not an access, so
    /// this returns `None` for it.
    pub fn last_accessed(&self, hash: Hash) -> Option<Instant> {
        self.inner
            .access_times
            .get(&hash)
            .map(|e| *e.value())
            .filter(|t| *t != self.inner.cold_seed_at)
    }

    /// Collect every recency entry. Eviction logic can sort by value to
    /// determine LRU ordering.
    ///
    /// Not a point-in-time snapshot: the map is sharded and this walks it shard
    /// by shard, so a record that lands mid-walk may or may not appear (see the
    /// `access_times` field docs). Recency is advisory input to eviction
    /// ordering, so a hash missed by one walk is seen by the next.
    ///
    /// **Note:** this snapshot is the *raw* access map. It includes the
    /// open-time recency seed of every blob on disk at open that has had no
    /// access since, and it includes pinned hashes. Eviction implementations
    /// should use [`Self::eviction_candidates`] instead, which filters pinned
    /// hashes out so they survive LRU pressure (#276). The raw snapshot is
    /// still exposed because tests and observability paths sometimes want the
    /// unfiltered view.
    pub fn access_times_snapshot(&self) -> HashMap<Hash, Instant> {
        self.inner
            .access_times
            .iter()
            .map(|e| (*e.key(), *e.value()))
            .collect()
    }

    /// Walk every blob in the local iroh-blobs store, complete or partial, and
    /// return its hash, excluding operator-evicted blobs
    /// ([ADR 011](https://github.com/decdn/decdn/blob/main/adr/011-content-takedown.md)). Consumed by the DHT
    /// republish scheduler at startup and by its lag sweep (ADR 022
    /// § Bootstrap): every held blob's first re-publish time is drawn from
    /// `uniform(0, 40 min)` per record, so the bootstrap publish rate matches
    /// steady-state by construction. The complementary
    /// [`Self::subscribe_inserts`] stream handles fresh commits and completed
    /// discovery blocks during steady state; the two together cover every blob
    /// the node may advertise.
    ///
    /// A partial is listed whether or not it covers a whole discovery block
    /// (ADR 022 §STORE Flow: a partial holder publishes once it verifies one).
    /// The walk reads only `status()`: deciding coverage here would `observe()`
    /// every partial at boot, and each `observe()` of an idle partial costs an
    /// fsync on the entry's idle shutdown. The republisher's due-time gate reads
    /// coverage instead, one hash at a time across the jittered window, and
    /// drops a partial that covers no block.
    ///
    /// This reads on-disk state. [`Self::open`] calls it to seed
    /// `access_times`, so every blob it returns at open is an eviction
    /// candidate. Boot therefore pays this walk twice: once for that seed and
    /// once for the DHT republish seed.
    ///
    /// Returns a [`Vec`] rather than an async stream because the consumer
    /// drains the input strictly into a hash set, so streaming saves nothing
    /// downstream. The transient is small: at C = 100k blobs the allocation
    /// is roughly 100k × 32 bytes = 3.2 MiB.
    ///
    /// Race semantics: a blob evicted between the iroh-blobs `list()`
    /// emission and the per-hash [`Self::is_evicted`] filter would be
    /// included, but downstream publish paths re-check the evicted set, so a
    /// stale entry in the scheduler's heap fails the membership check at
    /// publish time rather than re-advertising a takedown.
    ///
    /// Error semantics: a failure on the iroh-blobs cursor itself
    /// (`list()` or `stream.next()`) aborts the walk — we can't trust
    /// subsequent yields once the cursor is broken. But a per-blob
    /// `status()` failure logs-and-skips so a single inaccessible blob
    /// doesn't deny the seed for every other healthy blob. The
    /// republish surface is best-effort by design; partial completion
    /// strictly beats total failure.
    pub async fn iter_hashes(&self) -> CacheResult<Vec<Hash>> {
        let blobs = self.inner.store.blobs();
        let mut stream = blobs
            .list()
            .stream()
            .await
            .map_err(|e| CacheError::Store(anyhow::Error::from(e)))?;
        let mut out = Vec::new();
        while let Some(hash) = stream.next().await {
            let hash = hash.map_err(|e| CacheError::Store(anyhow::Error::from(e)))?;
            // Size-proof tags hold the empty blob, which is never a cache entry.
            if hash == Hash::EMPTY || self.refuses(hash) {
                continue;
            }
            let status = match blobs.status(hash).await {
                Ok(s) => s,
                Err(err) => {
                    tracing::warn!(
                        hash = %hash,
                        error = %err,
                        "iter_hashes: blob status() failed; skipping (seed continues with remaining blobs)"
                    );
                    continue;
                }
            };
            if !matches!(status, iroh_blobs::api::blobs::BlobStatus::NotFound) {
                out.push(hash);
            }
        }
        Ok(out)
    }

    /// Return a snapshot of access times **excluding pinned hashes**.
    /// This is the canonical input to LRU eviction (#276): a pinned hash
    /// never appears here, so any candidate-picking sort or top-K query
    /// run against the result inherently respects the pinning policy.
    ///
    /// The exception is a pinned hash that is deny-listed (local or
    /// governance deny): it stays a candidate, because deny wins over pin.
    /// The deny set itself never removes a hash from the snapshot.
    ///
    /// The return type ([`EvictionCandidates`]) is a newtype with no
    /// public constructor — callers can iterate or `into_inner` but
    /// cannot fabricate one. This makes "pinned-already-excluded" a
    /// type-level invariant rather than a documentation claim.
    ///
    /// Every blob the open-time store walk finds is a candidate from open.
    /// Until it is accessed, it ranks older than every blob accessed since
    /// open.
    ///
    /// The pinned set is loaded once at the start of the call so a
    /// concurrent `set_pinned` swap doesn't change which hashes get
    /// filtered mid-iteration — the snapshot is consistent against
    /// *some* pinned generation, just not necessarily the very latest.
    ///
    /// A third filter layer (after pinned, before the LRU sort) drops any
    /// hash a reader, a fill or an open stream holds an [`InUse`] guard on,
    /// even a deny-listed one: a release under a live reader lets GC sweep
    /// the entry it is using.
    pub fn eviction_candidates(&self) -> EvictionCandidates {
        let pinned = self.inner.pinned.load();
        // Hoisted once, like `pinned`: a deny-listed hash stays an eviction
        // candidate even when pinned, so "deny wins over pin" holds on the space
        // path too, not only the takedown `evict()` actuator — otherwise a pinned
        // + governance-denied hash would sit on disk (unservable, since `refuses`
        // blocks it) until the watcher's `evict()` happened to run. These are the
        // lock-free deny halves of `refuses`; `is_evicted` is deliberately NOT
        // consulted — it would take a mutex per candidate during the shard walk
        // below for nothing, since `evict` removes the `access_times` entry, so an
        // already-evicted hash is never in this map to begin with, and the
        // open-time seed skips evicted hashes via `iter_hashes`.
        let denied = self.inner.denied.load();
        let chain_denied = self.inner.chain_denied.load();
        let held: HashSet<Hash> = self
            .inner
            .in_use
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .keys()
            .copied()
            .collect();
        let map = self
            .inner
            .access_times
            .iter()
            .filter_map(|entry| {
                let (h, t) = (entry.key(), entry.value());
                // `held` short-circuits BEFORE the deny carve-out, so an in-use
                // hash stays excluded even when denied: the use is transient (the
                // in-flight re-check ends a stream when a takedown lands) and the
                // takedown `evict()` is the reclaim actuator for a denied hash
                // regardless, so the space path need not race the use. The
                // carve-out targets the *pin* (the hold-forever case), which is
                // the actual "worst combination".
                let deny_listed = denied.contains(h) || tag_listed(&chain_denied, *h);
                if held.contains(h) || (pinned.contains(h) && !deny_listed) {
                    None
                } else {
                    Some((*h, *t))
                }
            })
            .collect();
        EvictionCandidates(map)
    }

    /// Emit the hit signal for `hash`: bump its LRU recency AND forward one
    /// sighting to the shared frequency estimator (ADR 040 § The hit signal and
    /// its shared estimator). This is the one hit sighting a served request
    /// produces.
    ///
    /// Every client-facing serve chokepoint calls this exactly once per served
    /// request — the `node` crate's `deliver` / `serve_leg` on the paid serve
    /// paths. The fill path
    /// ([`Self::admit_bao_stream`]) deliberately does NOT emit
    /// it; it only records recency, so a miss that fills and then serves counts
    /// as ONE sighting (the serve's), never two. This also
    /// preserves the admission ordering invariant: a fill reads the frequency
    /// estimate for its admission decision before the paired serve emits this
    /// request's own `observe`.
    pub fn observe_hit(&self, hash: Hash) {
        self.record_access(hash);
        // Clone the estimator Arc out only when one is installed, dropping the
        // arc-swap guard before calling `observe`. The default (no-estimator)
        // path pays nothing — no clone, no refcount roundtrip — and the
        // estimator's own work never runs under the read guard.
        let est = (**self.inner.frequency.load()).clone();
        if let Some(est) = est {
            est.observe(hash);
        }
    }

    /// Mark `hash` as in use now — recency only, no frequency observe. A serve
    /// calls this when it starts, so a blob carrying the open-time recency seed
    /// does not rank oldest, and first in line for eviction, while its bytes are
    /// on the wire. The serve's one frequency sighting still comes from
    /// [`Self::observe_hit`] at clean completion.
    pub fn touch_recency(&self, hash: Hash) {
        self.record_access(hash);
    }

    /// Record an access for `hash` at the current instant — LRU recency only, no
    /// frequency observe. The fill paths use this so the blob becomes an eviction
    /// candidate without counting as a hit sighting; the paired serve emits the
    /// one sighting through [`Self::observe_hit`].
    fn record_access(&self, hash: Hash) {
        self.inner.access_times.insert(hash, Instant::now());
    }

    /// Snapshot every on-disk blob keyed by hash with its byte size
    /// (`Complete` and `Partial` alike; a partial counts only its present
    /// bytes), the public form of the internal
    /// `snapshot_blob_sizes` helper. This is the authoritative disk-usage
    /// input for the capacity-eviction driver (#1173): unlike
    /// [`Self::eviction_candidates`] — which drops pinned and in-use hashes
    /// and carries no sizes — this walks the store, so it counts every on-disk
    /// byte, including bytes released but not yet reclaimed by GC.
    ///
    /// Cost scales with the total blob set: one `status()` per blob, plus one
    /// `observe()` per partial blob whose memoized count is older than 30 s
    /// (each `observe()` of an idle partial fsyncs its store files). A
    /// partial's count can therefore trail its disk use by up to 30 s. Call it
    /// on the eviction sweep cadence, not per request.
    pub async fn size_snapshot(&self) -> CacheResult<HashMap<Hash, u64>> {
        snapshot_blob_sizes(
            &self.inner.store,
            &self.inner.partial_sizes,
            Instant::now(),
            self.inner.metrics.as_deref(),
        )
        .await
    }

    /// Ask the store's metadata task for an answer to an empty request. The
    /// store reaches its database only through that task, so a failure means
    /// that it cannot list, fill or evict again in this process.
    ///
    /// # Errors
    ///
    /// [`CacheError::Store`] when the task is gone.
    pub(crate) async fn check_store(&self) -> CacheResult<()> {
        self.inner.store.sync_db().await.map_err(|e| {
            CacheError::Store(
                anyhow::Error::from(e).context("the blob store's metadata task has stopped"),
            )
        })
    }

    /// Total on-disk bytes across all blobs, the sum of
    /// [`Self::size_snapshot`]. Saturating so an implausibly large store can
    /// never wrap. Drives the eviction driver's high-water comparison and the
    /// current-size cache-health reporting (#1173).
    pub async fn total_bytes(&self) -> CacheResult<u64> {
        Ok(self
            .size_snapshot()
            .await?
            .values()
            .fold(0u64, |acc, sz| acc.saturating_add(*sz)))
    }

    /// Release `hash` for capacity eviction: drop its protecting named tag(s)
    /// so the bytes become eligible for the next iroh-blobs GC sweep, and
    /// forget its [`Self::access_times_snapshot`] entry so a later LRU sweep
    /// doesn't re-surface it. Returns the number of tags dropped.
    ///
    /// This is the LRU-driver counterpart to [`Self::evict`] and is
    /// deliberately *not* the same path (#1173). `evict` is the permanent,
    /// `fsync`'d, `evicted.log`-backed DMCA takedown: it records the hash in a
    /// durable logical-evicted set that blocks serving forever and survives
    /// restart. Capacity eviction must not do that — a blob dropped only for
    /// space pressure has to be freely re-pullable, and an unbounded takedown
    /// log per LRU eviction would be a durability leak. So this method only
    /// releases GC protection; the blob keeps serving until GC actually
    /// reclaims it, after which [`Self::has`] reports it absent naturally
    /// (the bytes are gone from the store, not logically masked).
    ///
    /// Pinned hashes are refused (returns `Ok(0)` without touching state) as a
    /// defense in depth — [`Self::eviction_candidates`] already excludes them,
    /// but the caller is a background loop and the pinned set can change
    /// between candidate selection and this call.
    ///
    /// The pin exemption is itself carved out for a **deny-listed** hash
    /// ([`Self::refuses`]): "deny wins over pin" on every path, so a pinned +
    /// governance/local-denied hash is still reclaimable here rather than being
    /// held on disk (unservable) until the takedown `evict()` runs. This only
    /// drops GC protection — the durable takedown record stays `evict`'s job.
    ///
    /// A hash in use ([`Self::hold_in_use`]) is refused the same way, deny
    /// list or not: GC sweeping an entry a reader or a fill is using loses
    /// the fill's later writes, and a takedown goes through `evict` anyway.
    ///
    /// Best-effort against the GC cadence: like `evict`, actual disk reclaim
    /// only happens when periodic GC is enabled (`cache.gc_interval_sec > 0`).
    pub async fn release_for_eviction(&self, hash: Hash) -> CacheResult<u64> {
        if (self.is_pinned(hash) && !self.refuses(hash)) || self.is_in_use(hash) {
            return Ok(0);
        }
        // Drop the protecting tag(s) FIRST, and only forget the access-time
        // entry once that succeeded. The reverse order looks tempting (it would
        // stop a concurrent `eviction_candidates` re-picking the hash during the
        // slower tag walk) but it loses the blob on failure: `eviction_candidates`
        // iterates `access_times`, so a hash removed from it before an erroring
        // tag walk can never be re-selected, leaving bytes on disk *and*
        // GC-protected forever. A transient double-selection is harmless by
        // comparison — the second release is a no-op `Ok(0)`.
        let deleted = match self.drop_named_tags_for(hash).await {
            Ok(deleted) => deleted,
            Err(err) => {
                // Same observability as `evict`'s tag-drop failure: without this
                // the LRU path could burn down the candidate pool silently.
                if let Some(m) = &self.inner.metrics {
                    m.tag_drop_failures.inc();
                }
                return Err(err);
            }
        };
        self.inner.access_times.remove(&hash);
        self.inner
            .segments
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&hash);
        Ok(deleted)
    }

    /// Hold `hash` against capacity eviction while the returned guard lives:
    /// [`Self::eviction_candidates`] skips it and
    /// [`Self::release_for_eviction`] refuses it. A reader or a fill takes
    /// one for as long as it uses the entry; holds on one hash nest, and the
    /// last guard to drop frees it.
    pub fn hold_in_use(&self, hash: Hash) -> InUse {
        *self
            .inner
            .in_use
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(hash)
            .or_insert(0) += 1;
        InUse {
            engine: self.clone(),
            hash,
        }
    }

    /// Whether some [`InUse`] guard holds `hash`.
    #[must_use]
    pub fn is_in_use(&self, hash: Hash) -> bool {
        self.inner
            .in_use
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .contains_key(&hash)
    }

    /// Read `[byte_offset, byte_offset + byte_len)` of `hash` from the local
    /// store ([ADR 038 §Serve side](https://github.com/decdn/decdn/blob/main/adr/038-bao-verified-range-streaming.md)).
    /// `byte_len == 0` reads to the blob end. Works against a **partial** blob
    /// admitted by [`Self::admit_bao`] — only the bytes covered by an
    /// admitted (and thus already-verified) range are readable; asking for
    /// bytes outside the imported span surfaces a [`CacheError::Store`] from
    /// iroh-blobs rather than zero-filling.
    ///
    /// Concatenates the exported range into a contiguous [`Bytes`]; for the
    /// streaming serve path the node drives iroh-blobs' `export_ranges`
    /// directly. Provided here so the engine owns the local-read seam.
    ///
    /// # Errors
    ///
    /// [`CacheError::Store`] if the store cannot satisfy the range (blob
    /// absent, the requested bytes were never imported / verified, or a
    /// read-to-end (`byte_len == 0`) was requested against a partial blob whose
    /// size the store cannot yet report).
    pub async fn export_range(
        &self,
        hash: Hash,
        byte_offset: u64,
        byte_len: u64,
    ) -> CacheResult<Bytes> {
        // `byte_len == 0` means "to end"; iroh-blobs `export_ranges` takes a
        // half-open `Range<u64>`, so resolve the end against the store's known
        // size. A `RangeFull`-style read isn't directly expressible, so query
        // the size and build the explicit bound.
        let end = if byte_len == 0 {
            match self
                .inner
                .store
                .blobs()
                .status(hash)
                .await
                .map_err(|e| CacheError::Store(anyhow::Error::from(e)))?
            {
                iroh_blobs::api::blobs::BlobStatus::NotFound => {
                    return Err(CacheError::Store(anyhow::anyhow!(
                        "export_range: blob {hash} not present"
                    )));
                }
                // A partial blob whose size the store cannot yet report is an
                // explicit failure: silently treating `None` as "ends at
                // `byte_offset`" would return an empty range for a `byte_len ==
                // 0` ("to end") read and mask the real cause. Surface it so the
                // caller sees the real cause.
                iroh_blobs::api::blobs::BlobStatus::Partial { size: None } => {
                    return Err(CacheError::Store(anyhow::anyhow!(
                        "export_range: store cannot report size for partial blob {hash}; \
                         cannot resolve a read-to-end bound"
                    )));
                }
                iroh_blobs::api::blobs::BlobStatus::Partial { size: Some(size) }
                | iroh_blobs::api::blobs::BlobStatus::Complete { size } => size,
            }
        } else {
            byte_offset.saturating_add(byte_len)
        };
        let bytes = self
            .inner
            .store
            .blobs()
            .export_ranges(hash, byte_offset..end)
            .concatenate()
            .await
            .map_err(|e| CacheError::Store(anyhow::Error::from(e)))?;
        Ok(Bytes::from(bytes))
    }

    /// Whole-blob-in-memory form of [`Self::export_bao_range_stream`]: drains the
    /// stream into one contiguous `Bytes`. See that method for the wire format and
    /// the range semantics.
    ///
    /// **Peak memory is the whole aligned range.** The paid serve path must NOT
    /// use this — it drives the stream directly, so a large blob costs one frame
    /// of RAM rather than a copy of the blob (#1132). Every caller today is a test
    /// that needs a buffer to assert against; it is kept for them, and because the
    /// ADR 038 round-trip tests are more legible over a buffer than a stream.
    ///
    /// # Errors
    ///
    /// Everything [`Self::export_bao_range_stream`] can fail with, except that a
    /// fault discovered while exporting — including the truncation refusal —
    /// surfaces here as an `Err` return rather than as a terminal stream item,
    /// because nothing has been handed to a consumer yet.
    pub async fn export_bao_range(
        &self,
        hash: Hash,
        byte_offset: u64,
        byte_len: u64,
        blob_size: u64,
    ) -> CacheResult<Bytes> {
        let mut stream = self
            .export_bao_range_stream(hash, byte_offset, byte_len, blob_size)
            .await?;
        // Pre-size to the exact wire length (proof + data) so the buffer never
        // reallocates; `wire_len` walks the same node set the export stream emits.
        // The range re-validated cleanly inside the call above, so a re-alignment
        // fault here is unreachable — degrade to an unsized buffer rather than
        // duplicating the error mapping. `align_range_clamped` sizes the buffer
        // for an end past the blob too, rather than degrading to 0.
        let cap = align_range_clamped(byte_offset, byte_len, blob_size)
            .map_or(0, |a| usize::try_from(a.wire_len()).unwrap_or(0));
        let mut out = Vec::with_capacity(cap);
        while let Some(item) = stream.next().await {
            out.extend_from_slice(&item?);
        }
        Ok(Bytes::from(out))
    }

    /// Export `[byte_offset, byte_offset + byte_len)` of `hash` as the
    /// **header-less bao interleaved verified-stream encoding** that travels on
    /// `cdn/client/v1` ([ADR 038 §Serve side](https://github.com/decdn/decdn/blob/main/adr/038-bao-verified-range-streaming.md)),
    /// yielded incrementally as the store produces it. `byte_len == 0` exports to
    /// the blob end. This is the *only* client-facing delivery path — there is no
    /// raw-byte fallback (ADR 038 AC#4) — so a whole-blob serve passes
    /// `byte_offset == 0, byte_len == 0`.
    ///
    /// The bytes are proof nodes (64 B each) interleaved with chunk-group data in
    /// tree order, **without** the 8-byte size header: the signed
    /// `StreamResponse.body.total_bytes` is the authoritative size, so the
    /// receiver builds its own `BaoTree` and never reads a header off the wire
    /// (avoids a second, unauthenticated size source — ADR 038 §Wire format).
    ///
    /// The range widens to enclosing 16 KiB chunk-group boundaries
    /// ([`align_range_clamped`]) because a bao proof anchors whole groups; an
    /// end past the blob clamps to it rather than being refused: a request may
    /// ask past the end. The serve side does **not** trim back to the requested offset
    /// (trimming would break verification). The receiver discards the
    /// group-aligned prefix. The outboard is read from the store (built at
    /// import).
    /// Works against a **partial** blob (only imported/verified chunk groups are
    /// exportable, exactly like [`Self::export_range`]).
    ///
    /// Each item is one export item's serialization — a 64-byte proof pair or one
    /// chunk group's data — so a consumer that writes items straight to the wire
    /// holds O(chunk group) rather than O(blob). This is what the paid serve path
    /// drives (#1132), so a 708 MB blob costs O(chunk group) resident per
    /// concurrent serve, not ~708 MB.
    ///
    /// # Held content is validated as it is exported
    ///
    /// The store validates each exported item against the content root before
    /// it yields the item: every parent pair against the hash its parent
    /// expects, and every leaf's data against its parent's hash. Bytes or an
    /// outboard that diverged on disk after admission therefore never reach
    /// the stream. The export ends at the first mismatching chunk group with a
    /// terminal `Err` item, and the engine
    /// [quarantines](Self::is_quarantined) the hash.
    ///
    /// # Truncation is reported mid-stream
    ///
    /// The `!done` refusal below (the store's item channel closing without a
    /// terminal `Done`/`Error` — an actor crash or shutdown race) can only be
    /// detected at the END of the stream, by which point a streaming consumer has
    /// already put earlier bytes on the wire. It therefore surfaces as a terminal
    /// `Err` **item** rather than as a pre-flight error, and the consumer must
    /// abort the delivery on it. The billing invariant is unchanged: the client
    /// sees a short delivery, rejects it, and never pays the closing voucher — but
    /// the detection point is after the last byte, not before the first
    /// (#915 review, #1132).
    ///
    /// # Errors
    ///
    /// [`CacheError::Store`] if `byte_offset` is at or past the blob end, or
    /// (for the 0-byte case) the blob is absent. An end past the blob clamps.
    /// Faults discovered while exporting, the truncation refusal included,
    /// arrive as `Err` items in the stream.
    pub async fn export_bao_range_stream(
        &self,
        hash: Hash,
        byte_offset: u64,
        byte_len: u64,
        blob_size: u64,
    ) -> CacheResult<Pin<Box<dyn futures_util::Stream<Item = CacheResult<Bytes>> + Send>>> {
        // `blob_size` is the authoritative whole-blob size supplied by the caller
        // (the signed `total_bytes`), NOT resolved from the store. An origin-tier
        // range pull (#823) imports a *partial* blob whose `status()` size is
        // `None`, so re-deriving the size here would fail the very ranged serve the
        // partial import enabled. The BaoTree geometry (and hence the proof) is a
        // function of the whole-blob size, so the partial and the caller agree by
        // construction (#915, ADR 038).

        // Snap to chunk-group boundaries. Only a start at or past the blob end
        // is rejected; an end past the blob clamps to it instead.
        // `align_range_clamped` owns the bound check, the same one the
        // dispatch-tier gate applies before this runs.
        let aligned = align_range_clamped(byte_offset, byte_len, blob_size).map_err(|e| {
            CacheError::Store(anyhow::Error::from(e).context("export_bao_range: range alignment"))
        })?;

        // A 0-byte blob (#1054) has no chunk groups and no proof: the header-less
        // wire form is empty. Return an empty stream directly rather than driving an
        // empty `export_bao` stream, whose terminal `Done` we would otherwise depend
        // on to clear the `!done` guard. Still confirm presence first: the documented
        // contract errors on an absent blob, the non-empty path below faults on
        // `export_bao` for a missing hash, and `has` honors a logical eviction
        // (#279) — so a present-only early return keeps behavior consistent and
        // never serves an empty body for a hash this node has taken down.
        //
        // An empty stream (rather than a single empty item) is what keeps the serve
        // path's "the empty blob goes straight to `StreamEnd`" property: `ChunkData`
        // cannot hold an empty payload (#1088), so a zero-length item would be
        // unsendable.
        if blob_size == 0 {
            if !self.has(hash).await? {
                return Err(CacheError::Store(anyhow::anyhow!(
                    "export_bao_range: blob {hash} not present"
                )));
            }
            return Ok(Box::pin(futures_util::stream::empty()));
        }

        let stream = self
            .inner
            .store
            .blobs()
            .export_bao(hash, aligned.chunk_ranges().clone())
            .stream();
        // Serialize the header-less wire form: Parent → 64 bytes (left‖right
        // hashes), Leaf → its data; skip the `Size` item (the header). The stream
        // ends after the leaf that completes the requested ranges, and a store
        // that stops short of it yields a terminal `Error` instead of ending, so
        // `None` is a complete export. Mirrors iroh-blobs'
        // `ExportBaoProgress::write` minus the header.
        //
        // The `bool` in the unfold state is "this stream is finished" — set after
        // yielding a terminal error so the consumer cannot poll past it into a
        // second, spurious truncation error.
        let engine = self.clone();
        let requested = aligned.chunk_ranges().clone();
        Ok(Box::pin(futures_util::stream::unfold(
            (stream, false),
            move |(mut stream, finished)| {
                let engine = engine.clone();
                let requested = requested.clone();
                async move {
                    if finished {
                        return None;
                    }
                    loop {
                        match stream.next().await {
                            Some(EncodedItem::Size(_)) => {}
                            Some(EncodedItem::Parent(parent)) => {
                                let mut frame = BytesMut::with_capacity(64);
                                frame.extend_from_slice(parent.pair.0.as_bytes());
                                frame.extend_from_slice(parent.pair.1.as_bytes());
                                return Some((Ok(frame.freeze()), (stream, false)));
                            }
                            Some(EncodedItem::Leaf(leaf)) => {
                                return Some((Ok(leaf.data), (stream, false)));
                            }
                            Some(EncodedItem::Done) | None => return None,
                            Some(EncodedItem::Error(cause)) => {
                                engine
                                    .quarantine_on_mismatch(hash, &cause, &requested)
                                    .await;
                                let err = CacheError::Store(
                                    anyhow::Error::from(cause).context("export_bao stream failed"),
                                );
                                return Some((Err(err), (stream, true)));
                            }
                        }
                    }
                }
            },
        )))
    }

    /// Collect the outboard `(node, (left, right))` hash pairs iroh-blobs emits for
    /// `chunk_ranges` of `hash`, read from the store's outboard.
    ///
    /// The store validates each pair and each leaf of the range against the content
    /// root as it exports them, like [`Self::export_bao_range_stream`]. A stored
    /// hash mismatch returns `Err` and [quarantines](Self::is_quarantined) the
    /// hash.
    ///
    /// The serve leg's shared outboard (ADR 038) is fed from these so it can drive
    /// a coherent whole-range bao encode while the pull fills the cache
    /// incrementally. Call it for each range as it is admitted (and for the held
    /// part of the serve's range at serve start). It reads and verifies every leaf
    /// of `chunk_ranges`, so its cost grows with the held bytes it is given.
    /// `export_bao` emits every proof `Parent` on the path to the range PLUS the
    /// right-siblings covering
    /// still-absent content, so the union over a front-to-back admit sequence is the
    /// whole tree's internal nodes. Leaf data and the size header are skipped.
    ///
    /// `chunk_ranges` must be PRESENT (a just-admitted or held range): the proof
    /// nodes for absent siblings are emitted from the outboard regardless, but a
    /// range whose own leaves are absent faults `export_bao`. On a partial blob
    /// that fault can be a hash mismatch, because an absent range reads back as
    /// zeros. The quarantine ignores a mismatch outside the present ranges, so
    /// a precondition breach returns `Err` without withdrawing the hash.
    pub async fn outboard_pairs(
        &self,
        hash: Hash,
        chunk_ranges: &bao_tree::ChunkRanges,
    ) -> CacheResult<
        Vec<(
            bao_tree::TreeNode,
            (bao_tree::blake3::Hash, bao_tree::blake3::Hash),
        )>,
    > {
        let mut stream = self
            .inner
            .store
            .blobs()
            .export_bao(hash, chunk_ranges.clone())
            .stream();
        let mut out = Vec::new();
        while let Some(item) = stream.next().await {
            match item {
                EncodedItem::Parent(parent) => out.push((parent.node, parent.pair)),
                EncodedItem::Leaf(_) | EncodedItem::Size(_) => {}
                EncodedItem::Done => break,
                EncodedItem::Error(cause) => {
                    self.quarantine_on_mismatch(hash, &cause, chunk_ranges)
                        .await;
                    return Err(CacheError::Store(
                        anyhow::Error::from(cause)
                            .context("outboard_pairs: export_bao stream failed"),
                    ));
                }
            }
        }
        Ok(out)
    }

    /// The breaker and retry policy every read of the root `live` runs under
    /// ([`ReadGuard::run`]).
    fn read_guard(&self, live: &LiveRoot) -> ReadGuard {
        ReadGuard::new(
            Some(Arc::clone(&live.breaker)),
            self.inner.retry_policy,
            self.inner.metrics.clone(),
        )
    }

    /// The guard of a `.meta` header read: `breaker` with no retry. The
    /// presence memo is the retry: a fault stands for the fault TTL and the
    /// next open reads again. A read that fails fast also leaves the walk its
    /// time for the next origin.
    fn header_guard(&self, breaker: &Arc<OriginBreaker>) -> ReadGuard {
        ReadGuard::new(
            Some(Arc::clone(breaker)),
            RetryPolicy::disabled(),
            self.inner.metrics.clone(),
        )
    }
}

/// Bound on the store's `import_bao` local update queue for
/// [`CacheEngine::admit_bao_stream`]: at most this many decoded [`BaoContentItem`]s
/// may be in flight to the store before the decode driver awaits. Small enough to
/// cap resident memory (a handful of `cdn/client/v1` chunks), large enough that the
/// store import and the decode overlap rather than ping-ponging one item at a time.
const ADMIT_BAO_LOCAL_UPDATE_CAP: usize = 8;

/// The message iroh-blobs' `ExportBaoProgress::stream` gives the `UnexpectedEof`
/// it yields when the store's item channel closes before the item that
/// completes the requested ranges (an actor shutdown or a dead export task).
const EXPORT_CUT_SHORT: &str = "export bao stream ended before all requested data was sent";

/// Whether `err` is the error iroh-blobs synthesizes for an export the store
/// stopped sending, rather than one the store sent. Both have kind
/// `UnexpectedEof`, and only the message tells them apart; the
/// `a_cut_short_export_is_not_a_short_file` test pins it against the real
/// stream.
/// Whether `tags` lists the deny tag of `hash`. Skips the hashing while no
/// tag is listed, the common case.
fn tag_listed(tags: &HashSet<[u8; 32]>, hash: Hash) -> bool {
    !tags.is_empty() && tags.contains(&decdn_protocol::deny_tag(hash.as_bytes()))
}

fn export_cut_short(err: &std::io::Error) -> bool {
    err.to_string() == EXPORT_CUT_SHORT
}

/// The fault of a fill that stores no more bytes because free disk is low
/// ([`CacheEngine::set_low_disk`]).
fn low_disk_fault() -> CacheError {
    CacheError::Store(anyhow::Error::new(crate::error::LowDisk::default()))
}

/// Classify the `io::Error` [`CacheEngine::admit_bao_stream`]'s decoder surfaces. A
/// genuine bao verify rejection (chunk-group or parent hash mismatch) is an
/// `io::Error` of kind `InvalidData` (see `bao_tree::io::error::DecodeError`'s
/// `From<DecodeError> for io::Error`); a truncated/short feed instead surfaces
/// `UnexpectedEof`, and any other failure is the feed's own read or transport
/// fault. Only the mismatch is a corrupt-upstream `VerifyFailed`; everything else
/// is a `Feed` fault. Neither is this node's store.
fn classify_admit_decode_error(hash: Hash, e: std::io::Error) -> CacheError {
    if e.kind() == std::io::ErrorKind::InvalidData {
        CacheError::VerifyFailed { expected: hash }
    } else {
        CacheError::Feed(anyhow::Error::from(e).context("admit_bao_stream: decode/feed failed"))
    }
}

/// Exact byte length a correct pre-order bao outboard for a `blob_size`-byte
/// blob has, under iroh-blobs' canonical `IROH_BLOCK_SIZE` (#823). Used to
/// size the untrusted outboard read behind a `.meta` header on the
/// range-pull path and gate its length. Saturates to `u64::MAX` only if the upstream `outboard_size` ever
/// exceeds `u64` (it cannot for any real blob).
pub(crate) fn expected_outboard_len(blob_size: u64) -> u64 {
    decdn_bao_range::expected_outboard_len(blob_size)
}

/// Name prefix of every size proof tag. A tag is
/// `decdn-sizeproof-{hex}/{size}/{proof}`: the blob hash in hex, the size in
/// decimal, then the proof bytes. Its value is the empty blob, so the tag
/// keeps no content from GC.
const SIZE_PROOF_TAG_PREFIX: &str = "decdn-sizeproof-";

/// The `.meta` header at the front of `prefix`, read from `key`, when it
/// parses and its size proof verifies against `hash` at the size it states.
/// `Err` names what is wrong, for the presence fault's cause.
fn parse_root_meta(hash: Hash, key: String, prefix: &[u8]) -> Result<RootMeta, String> {
    let (header, header_len) = decdn_bao_range::MetaHeader::parse(prefix).map_err(|e| {
        format!("its `{key}` does not parse ({e}); re-run `decdn origin index` for the object")
    })?;
    if !decdn_bao_range::verify_size_proof(*hash.as_bytes(), header.size, &header.size_proof) {
        return Err(format!(
            "the size proof in its `{key}` does not verify against the hash; re-run \
             `decdn origin index` for the object"
        ));
    }
    Ok(RootMeta {
        header,
        header_len: u64::try_from(header_len).unwrap_or(u64::MAX),
        key,
    })
}

/// The blob hash a size proof tag names, from its 64 hex characters.
fn size_proof_tag_hash(name: &[u8]) -> Option<Hash> {
    let hex = name.get(SIZE_PROOF_TAG_PREFIX.len()..)?.get(..64)?;
    let mut bytes = [0u8; 32];
    let (pairs, _) = hex.as_chunks::<2>();
    for (slot, pair) in bytes.iter_mut().zip(pairs) {
        let text = std::str::from_utf8(pair).ok()?;
        *slot = u8::from_str_radix(text, 16).ok()?;
    }
    Some(Hash::from_bytes(bytes))
}

/// The tag name prefix of the size proofs of `hash`: `decdn-sizeproof-{hex}/`.
fn size_proof_tag_prefix(hash: Hash) -> Vec<u8> {
    format!("{SIZE_PROOF_TAG_PREFIX}{}/", hash.to_hex()).into_bytes()
}

/// The tag name that keeps `proof` as the proof that `hash` is `size` bytes.
fn size_proof_tag(hash: Hash, size: u64, proof: &[u8]) -> Vec<u8> {
    let mut name = size_proof_tag_prefix(hash);
    name.extend_from_slice(format!("{size}/").as_bytes());
    name.extend_from_slice(proof);
    name
}

/// The size and proof in a size proof tag name, past its `prefix_len`-byte
/// hash prefix. `None` for a name not in that shape.
fn parse_size_proof_tag(name: &[u8], prefix_len: usize) -> Option<(u64, &[u8])> {
    let rest = name.get(prefix_len..)?;
    let slash = rest.iter().position(|&b| b == b'/')?;
    let size = std::str::from_utf8(rest.get(..slash)?).ok()?.parse().ok()?;
    Some((size, rest.get(slash.saturating_add(1)..)?))
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::cast_possible_truncation
)]
mod tests;

#[cfg(test)]
#[allow(clippy::cast_possible_truncation)] // test blob bytes are `i % 251`
mod size_proof_tests;

#[cfg(test)]
mod presence_tests;

#[cfg(test)]
#[allow(
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::cast_possible_truncation
)] // tests; test blob bytes are `i % 251`
mod meta_tests;

#[cfg(test)]
mod low_disk_tests;
