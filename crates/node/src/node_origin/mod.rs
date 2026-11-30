//! `NodeOrigin` — the node-to-node cache-miss pull-through origin (#831, ADR
//! 001/022).
//!
//! A whole-blob cache miss reaches the network through the engine's origin
//! chain, so the production shape of "on a miss, discover a provider, open a
//! paid lane, pull, and populate the cache" is an [`Origin`] implementation
//! injected into that chain (appended last, so configured HTTP/FS/S3 origins
//! are tried first and the paid network pull is the final fallback). On
//! [`Origin::fetch`] this:
//!
//! 1. discovers providers for the hash (DHT [`crate::dht::find_providers`],
//!    with the origin-directory fallback),
//! 2. opens a voucher-less `cdn/client/v1` stream on each candidate, which
//!    answers with its signed quote, its proven size of the blob and its
//!    coverage, and ranks them by the quote, the path RTT and the local
//!    reputation score ([`crate::selection::rank_candidates`]),
//! 3. pins the best candidate's lane on the node's buyer pool, adopts its
//!    discovery stream as the first leg, and streams the whole blob straight
//!    into the local cache via the gap-driven
//!    [`decdn_client::drive`] loop (#1682 — resumable, so a pool that
//!    runs dry mid-blob is topped up and the pull continues at the paid frontier;
//!    no whole-blob buffer is ever held in RAM), falling back through up to
//!    [`crate::selection::MAX_PROVIDER_ATTEMPTS`] providers,
//! 4. records the per-provider [`Outcome`] into the local reputation score
//!    (ADR 008 §Local Score Calculation).
//!
//! Every chunk group of the bao verified-stream is verified against the content
//! root as it lands and admitted straight into the cache (ADR 038, via
//! `admit_bao_stream`), so a dishonest provider is detected (and scored
//! [`Outcome::Corruption`]) rather than surfaced to the caller. On the window
//! path the corruption detector is the cache TEE's verifying decoder; its
//! verdict reaches the scorer via the pull leg's post-drive `record_outcome`
//! (#915).
//!
//! # Deferred initialisation
//!
//! The engine is constructed early in runtime bring-up — before the endpoint,
//! DHT, buyer pool service, and reputation handles `NodeOrigin` depends on
//! exist — and takes its origin chain only at construction (there is no
//! `add_origin`). So `NodeOrigin` is built empty, placed in the chain, and its
//! dependencies are injected later via a write-once [`OnceLock`] (see
//! [`NodeOrigin::provision`]). Until that set lands — the feature is off, or the
//! buyer bootstrap failed — `fetch` returns [`OriginFetch::NotFound`], a clean
//! miss that leaves the handler behaving exactly as it did before pull-through.

pub(crate) mod attestation_refresh;
mod backend_source;
mod buyer_route;
pub use buyer_route::BuyerPool;
mod funder;
mod pull_leg;
mod ranged_pull;
pub(crate) use ranged_pull::planned_len;
mod timed_source;

pub(crate) use backend_source::BackendSource;
pub(crate) use decdn_cache::CacheStore;
pub(crate) use funder::NodeFunder;
use funder::{SETTLE_POLL_STEP, settle_window};
pub(crate) use pull_leg::{
    CandidateSource, PrimeLeg, PullLegMiss, PullLegTarget, PullLegTrail, run_local_pull_leg,
    run_pull_leg,
};

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use alloy::dyn_abi::Eip712Domain;
use alloy::primitives::{Address, B256, U256};
use decdn_bao_range::align_range;
use decdn_cache::origin::{Origin, OriginFetch};
use decdn_cache::{Hash, OriginKind, OriginPullError};
use decdn_client::{
    BudgetPacer, Connections, PeerSource, PrimedSource, RecoveryGate, Stepped, drive, first_leg,
};
use decdn_common::redact::sanitize_err_chain;
use decdn_protocol::client::{StreamError, VoucherRejectReason};
use iroh::{Endpoint, EndpointAddr, PublicKey};
use timed_source::{TimedSource, UpstreamUnattested, timed_open};
use tokio_util::sync::CancellationToken;
use tracing::{Instrument as _, debug, info, warn};

use decdn_reputation::{LocalReputation, Outcome};

use decdn_incentive::PoolOpenFailureReason;
use decdn_protocol::client::NO_NAMESPACE;

use crate::buyer_ledgers::BuyerLedgers;
use crate::buyer_pool::{OpenReported, PoolOpenPending, PoolOpener};
use crate::dht::negative_cache::Hash as DhtHash;
use crate::dht::routing::{NodeId as DhtNodeId, RoutingTable};
use crate::dht::{
    CachedCandidate, CandidateCache, LookupConfig, NegativeCandidateCache, NodeAddressResolver,
    OriginDirectory, StakerSet,
};
use crate::metrics::Metrics;
use crate::selection::{
    Candidate, MAX_PROVIDER_ATTEMPTS, OPEN_CEILING, OPEN_EARLY_EXIT_CANDIDATES, OPEN_TIMEOUT,
    POOL_OPEN_CALLER_BUDGET, rank_candidates,
};
use decdn_client::buyer_pool::ProgressWrite;
use decdn_client::{
    BlobTooLarge, Cumulative, HashMismatch, LegNoProgress, LocalPullFault, PoolContext, PoolLedger,
    PullDeadlines, PullStalled, PullTimeout, RateAboveCeiling, RateCeiling, ResumeOffsetPastEnd,
    UpstreamRateLimited, UpstreamRefused, UpstreamTimestampRejected, UpstreamVoucherRejected,
    VoucherProgress, sign_client_binding,
};

/// The lower of two per-MB rate ceilings, `0` meaning "unbounded" on each
/// input: the node's configured `max_rate_per_mb` and the serve-economics buy
/// cap. Returns `0` only when both are unbounded.
const fn lower_rate_ceiling(a: u64, b: u64) -> u64 {
    match (a, b) {
        (0, b) => b,
        (c, 0) => c,
        (c, b) if c < b => c,
        (_, b) => b,
    }
}

/// Throttle for the `warn!` on an upstream that refused this node's request
/// timestamp (`APP_ERR_TIMESTAMP_SKEW`). Process-wide: every pull and
/// discovery open shares one window, because a wrong local clock trips it on every
/// candidate at once. Each event also counts into
/// `decdn_node_upstream_timestamp_rejected_total`.
static UPSTREAM_TIMESTAMP_WARN: crate::warn_throttle::WarnThrottle =
    crate::warn_throttle::WarnThrottle::new(Duration::from_secs(60));

/// Meter, suppress and log (throttled) an upstream's `TIMESTAMP_SKEW` refusal
/// of a request this node sent.
///
/// No reputation outcome: the usual cause is this node's own clock, and then
/// every honest upstream refuses alike. If only one upstream refuses, that
/// upstream's clock is wrong, and its own operator sees the refusals on its
/// side. The `(peer, hash)` pair is suppressed for [`REFUSAL_SUPPRESSION_TTL`],
/// as for a rate-limit shed: the code is unsigned and any peer can send it, so
/// a peer that never serves and always refuses this way must not keep winning
/// selection on a neutral score. Takes no reputation handle, so it cannot
/// record an outcome.
fn record_upstream_timestamp_rejected(
    metrics: &Metrics,
    negative_cache: &NegativeCandidateCache,
    peer: PublicKey,
    hash_bytes: [u8; 32],
    stage: &'static str,
    err: &anyhow::Error,
) {
    metrics.node_upstream_timestamp_rejected();
    negative_cache.record_failure_with_ttl(
        DhtNodeId::from_bytes(*peer.as_bytes()),
        DhtHash::from_bytes(hash_bytes),
        REFUSAL_SUPPRESSION_TTL,
    );
    if let Some(suppressed) = UPSTREAM_TIMESTAMP_WARN.admit() {
        warn!(
            %peer,
            stage,
            suppressed,
            interval = ?UPSTREAM_TIMESTAMP_WARN.interval(),
            error = %format_args!("{err:#}"),
            "node-origin: an upstream refused this node's request timestamp as too far from \
             its clock; check this node's clock (if only one upstream refuses, that \
             upstream's clock is wrong). Suppressing the pair briefly, not scoring the upstream"
        );
    }
}

/// How a discovery round decides it has collected enough holders (#1506).
#[derive(Clone, Copy)]
pub(crate) enum OpenGather {
    /// Single-source failover: stop once [`OPEN_EARLY_EXIT_CANDIDATES`] holders
    /// answer, because the single-source pull loop tries at most that many.
    EarlyExit,
    /// Ranged assembly: stop once the admitted holders' coverage UNION spans the
    /// blob, so a set of partial holders whose fastest answers all cover the same
    /// discovery block is not mistaken for enough. A holder whose answer proves
    /// the blob size pins the block count the union must span; absent any size
    /// the round drains to the open fan-out ceiling. The empty root has no
    /// block, so its first admitted holder spans it (#2526).
    ///
    /// A round whose holders cannot span the blob is followed by a second round
    /// over the namespace's origin-directory candidates it did not open (#2195).
    /// An origin advertises every block, so its answer normally closes the union.
    /// Each round takes its own `open_fanout`, so a gather sends at most twice
    /// that many opens and stays bounded.
    CoverageUnion,
}

/// The coverage union of a set of discovered holders, and whether it spans
/// the blob (#1506).
///
/// A served answer proves the blob size, and that size pins how many blocks
/// the blob has. Such a holder's coverage bits past that count are ignored,
/// because an untrusted wire bitmap may set spurious high bits (see
/// `Coverage`). A partial holder's refusal proves no size, so its blocks join
/// the union as they stand. The union spans the blob only once some holder has
/// proved a size, and only the blocks below that size count.
///
/// A refusal that covers every block below the proven size contradicts
/// itself: a node that holds every block serves the blob. Its receiver could
/// not judge it when it arrived, because a refusal of a span to the end
/// states no end (`StreamResponseExt::consistent_with`). The union judges it
/// once a size is known and counts none of its blocks.
///
/// The empty blob ([`decdn_protocol::EMPTY_ROOT`]) spans zero blocks, so no
/// holder reports a block for the union to cover. For that hash the union
/// spans the blob once one holder is admitted (#2526). The rule keys on the
/// requested hash, never on a holder's stated size. A holder that proves a
/// size of zero for a real blob therefore closes nothing.
struct CoverageUnionTracker {
    /// Whether the requested hash is [`decdn_protocol::EMPTY_ROOT`].
    empty_root: bool,
    /// Holders admitted so far, a holder that proved no size included. Read
    /// only when `empty_root` is set.
    holders: usize,
    /// Covered discovery blocks of the holders that proved a size.
    blocks: std::collections::BTreeSet<u32>,
    /// The coverage of each holder that proved no size, judged against
    /// `target` in [`Self::spans`].
    sizeless: Vec<decdn_protocol::Coverage>,
    /// The largest block count any holder has proved for this blob.
    target: u32,
}

impl CoverageUnionTracker {
    /// An empty union over the blob `hash_bytes`.
    fn new(hash_bytes: [u8; 32]) -> Self {
        Self {
            empty_root: hash_bytes == decdn_protocol::EMPTY_ROOT,
            holders: 0,
            blocks: std::collections::BTreeSet::new(),
            sizeless: Vec::new(),
            target: 0,
        }
    }

    /// The union of `candidates`' coverage over the blob `hash_bytes`.
    fn from_candidates(hash_bytes: [u8; 32], candidates: &[Candidate]) -> Self {
        let mut union = Self::new(hash_bytes);
        for candidate in candidates {
            union.add(candidate);
        }
        union
    }

    /// Fold `candidate`'s coverage into the union.
    fn add(&mut self, candidate: &Candidate) {
        self.holders += 1;
        let Some(bytes) = candidate.total_bytes_hint else {
            self.sizeless.push(candidate.coverage.clone());
            return;
        };
        let holder_blocks = decdn_protocol::num_blocks(bytes);
        self.target = self.target.max(holder_blocks);
        self.blocks.extend(
            candidate
                .coverage
                .covered_blocks()
                .filter(|&block| block < holder_blocks),
        );
    }

    /// Every block `0..target` is in the union. False while no holder has
    /// proved a size. For the empty root, true once one holder is admitted.
    /// A holder that proved no size and covers every block counts none.
    fn spans(&self) -> bool {
        if self.empty_root {
            return self.holders > 0;
        }
        let consistent: Vec<&decdn_protocol::Coverage> = self
            .sizeless
            .iter()
            .filter(|coverage| !(0..self.target).all(|block| coverage.covers(block)))
            .collect();
        self.target > 0
            && (0..self.target).all(|block| {
                self.blocks.contains(&block) || consistent.iter().any(|c| c.covers(block))
            })
    }
}

/// Whether `candidates`' coverage union spans the blob `hash_bytes` — see
/// [`CoverageUnionTracker`].
pub(super) fn coverage_spans(hash_bytes: [u8; 32], candidates: &[Candidate]) -> bool {
    CoverageUnionTracker::from_candidates(hash_bytes, candidates).spans()
}

/// Which arm of the pool-open ladder an error falls in, decided from its typed
/// markers alone.
///
/// Separate from [`record_pool_open_failure`] so the metering invariant — one
/// failure moves `node_pull_pool_open_failures_total` exactly once — is testable
/// without standing up a whole [`NodeOriginDeps`]. That ladder is the only
/// caller; it reads this and then does the metrics and logging the arm calls for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PoolOpenArm {
    /// [`PoolOpenPending`]: the open outlived the caller's budget and continues
    /// in the background. Not a failure.
    Pending,
    /// `PoolOpenFailureReason::InsufficientDeposit`: this node's wallet cannot
    /// fund a deposit, so it can pay no provider and the fill ends "funding
    /// needed".
    FundingNeeded,
    /// [`LocalPullFault`]: node-wide — this node can pay no provider.
    LocalFault,
    /// [`OpenReported`] without [`LocalPullFault`]: the open task already logged
    /// and metered it, and it leaves this node able to pay someone else.
    Reported,
    /// Marked by nobody, so raised outside the open task and counted here.
    Residual,
}

impl PoolOpenArm {
    /// The `last_fault` value a pull-leg trail records for a handshake that
    /// ended on this arm (#2366).
    const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pool_open_pending",
            Self::FundingNeeded => "funding_needed",
            Self::LocalFault => "local_fault",
            Self::Reported => "pool_open_reported",
            Self::Residual => "pool_open_failed",
        }
    }
}

/// Read the ladder arm for `err` from its typed markers.
///
/// Order is load-bearing: [`LocalPullFault`] is checked before [`OpenReported`]
/// because the node-wide faults carry both, and letting `OpenReported` win would
/// answer a client `NotFound` from a node that cannot pay anyone (#1560). An
/// unfundable wallet carries [`LocalPullFault`] too, and is checked first: its
/// fill ends "funding needed", which the client hears as `NotFound` (ADR 005
/// §Open-time refusal classes).
fn classify_pool_open_arm(err: &anyhow::Error) -> PoolOpenArm {
    if err.downcast_ref::<PoolOpenPending>().is_some() {
        PoolOpenArm::Pending
    } else if err.downcast_ref::<PoolOpenFailureReason>()
        == Some(&PoolOpenFailureReason::InsufficientDeposit)
    {
        PoolOpenArm::FundingNeeded
    } else if err.downcast_ref::<LocalPullFault>().is_some() {
        PoolOpenArm::LocalFault
    } else if err.downcast_ref::<OpenReported>().is_some() {
        PoolOpenArm::Reported
    } else {
        PoolOpenArm::Residual
    }
}

/// Record a buyer pool open/reuse failure on `err` to the metrics in `deps`,
/// emitting a structured-log line with the failure-class `reason` (#966).
///
/// Bumps the unlabeled `node_pull_pool_open_failures` total and, when the
/// error chain carries a [`PoolOpenFailureReason`] (attached by the
/// `open_pool` kernel for the three `openPool`-tx failure classes), the
/// matching `decdn_pool_open_failures_{reason}_total` sibling counter.
///
/// **One failure moves the total once.** The metering invariant across the buyer
/// path is: a site meters the total if and only if it marks the error
/// [`OpenReported`]. Every leg of the detached open task does both, so a leg that
/// reports itself returns at the `OpenReported` arm below without being restated —
/// and the arm that meters here is reached only by a failure nobody else counted.
/// A leg that breaks the pairing doubles `node_pull_pool_open_failures_total`
/// against `node_pull_attempts_total` (#2072).
///
/// Two outcomes are NOT failures and return before that: [`PoolOpenPending`] (the
/// open outlived our budget and continues in the background), and anything the
/// buyer path has already reported ([`OpenReported`]). That covers every one of
/// `run_open`'s legs (the under-slot store re-read, the `openPool` tx, and the
/// `store.record` that persists it, plus a join fault if the task itself does not run
/// to completion) and every reuse-path leg (the store read, the lane seed, and a pool
/// opened on-chain but missing from the store). So the unlabeled arm below is
/// genuinely a *residual*: an open/reuse failure no leg reported.
///
/// Returns the [`PullMiss`] this failure is (#1560), so a pool open that failed because
/// of a fault in THIS node is not answered to the client as an absent blob. That matters
/// more than the buyer-key case #1560 was filed for: the loudest node-wide buyer faults in
/// this crate all land here, each of which would otherwise sign every client a
/// clean `NotFound` — a poisoned `opens_in_flight` mutex ("this node can no longer
/// open a buyer pool to ANY provider and must be restarted"), an unreadable buyer pool
/// store ("can neither open nor reuse a pool until the store recovers"), a store WRITE
/// that leaves a deposit untracked, an open task that does not run to completion, a lane
/// whose already-paid watermark cannot be established, and a wallet that cannot fund a
/// deposit.
///
/// **Attribution is decided at the raising site, not here.** Every one of those legs is
/// typed [`LocalPullFault`] where it is raised, and this function only reads the marker.
/// That split is not stylistic: [`OpenReported`] means "already logged and metered, do not
/// restate" — it says nothing about whose fault the failure is — and every leg of the open
/// task attaches it. So the by-reason classification below runs only for a failure
/// raised outside the task; the `openPool` legs are classified where they are raised,
/// which is also where the full error chain is still intact to log.
///
/// Consequently the `LocalPullFault`-marked legs are the node-wide ones: the store and
/// lock faults, and an `InsufficientDeposit`. The store and lock faults answer the
/// client `Declined`. A wallet that cannot fund a deposit cannot pay any provider
/// either, but its fill ends "funding needed", a funding problem of this node and
/// not of the requester, so it answers `NotFound`. The unmarked legs are the deliberate `Clean` ones: a
/// pending open and a `ContractRevert` — deterministic on-chain state that says
/// nothing about this node's ability to pay, so another candidate may still deliver.
/// Refusing `Declined` for that would steer clients off a node that is fine.
/// An `RpcError` is NOT among them: `openPool` names no provider, so a chain lane
/// that cannot carry the transaction cannot carry it for any candidate.
// The arms are a flat sentinel ladder; splitting it would scatter one decision.
#[allow(clippy::cognitive_complexity)]
fn record_pool_open_failure(
    deps: &NodeOriginDeps,
    provider: Option<Address>,
    err: &anyhow::Error,
) -> PullMiss {
    // The provider whose lane the open pinned; `None` for a discovery context,
    // which pins none.
    let provider_addr = provider.unwrap_or(Address::ZERO);
    // Not a failure at all: the open ran past our per-candidate budget and is still
    // going in the background (#1143). Meter it apart from real failures — a sustained rate
    // means this node's chain lane is too slow for `POOL_OPEN_CALLER_BUDGET`, which is a
    // very different diagnosis from a reverting or under-funded open.
    //
    // NOT `node_pull_timeout_sec`. The pool open has its OWN budget;
    // `DEFAULT_NODE_PULL_TIMEOUT_SEC`'s own doc says outright that "raising this to
    // give a slow L2 more room does nothing: that is the pool open." That knob is
    // inert for this symptom.
    let arm = classify_pool_open_arm(err);
    if arm == PoolOpenArm::Pending {
        deps.metrics.node_pull_pool_open_pending();
        debug!(%provider_addr, error = %err, "node-origin: pool open still in flight; trying the next candidate");
        return PullMiss::Clean;
    }
    // Ahead of `OpenReported`, deliberately, and this ordering is load-bearing (#1560). The
    // node-wide buyer faults are reported by the open path AND typed `LocalPullFault` there,
    // so they carry BOTH markers; `OpenReported` alone would end the walk one arm below with
    // a `debug!` and a clean miss, which is how a node that "must be restarted" kept telling
    // clients the content does not exist. `local_fault_outranks_open_reported` pins the
    // ordering so swapping these two arms fails.
    //
    // Metered here rather than at the raising site's counter alone, so the same emergency
    // reads on `node_pull_local_fault_total` whichever leg of the buyer path raised it. Note
    // this fires ONCE PER CANDIDATE, so one node-wide fault moves the counter by up to
    // `MAX_PROVIDER_ATTEMPTS` per request — the rate is the signal, not the absolute.
    //
    // It also logs despite `OpenReported`, which normally means "already reported, stay
    // quiet". Deliberate: the raising site's line says what broke, and this one says what it
    // COST — that a client was refused rather than told the blob is missing.
    if arm == PoolOpenArm::FundingNeeded {
        deps.metrics.node_pull_local_fault();
        warn!(
            %provider_addr, error = %sanitize_err_chain(err),
            "node-origin: this node's wallet cannot fund a buyer pool — it cannot pay \
             any provider; exonerating the upstream and answering a miss"
        );
        return PullMiss::FundingNeeded;
    }
    if arm == PoolOpenArm::LocalFault {
        deps.metrics.node_pull_local_fault();
        warn!(
            %provider_addr, error = %sanitize_err_chain(err),
            "node-origin: LOCAL buyer-side fault opening a pool — this node cannot pay \
             any provider; exonerating the upstream and refusing rather than reporting a miss"
        );
        return PullMiss::LocalFault;
    }
    // The detached open task already logged and metered this one (#1143). It has to
    // be the reporter, because when an open fails, every caller may already have
    // timed out and left — so if the caller were the reporter, the failure would go
    // unobserved exactly when it is least affordable. This arm keeps the caller that
    // DID happen to still be waiting from double-counting it.
    if arm == PoolOpenArm::Reported {
        debug!(%provider_addr, error = %err, "node-origin: buyer pool open failed (reported by the open task)");
        // Reported by the open path and NOT typed as ours there, so it is the leg that
        // leaves this node able to pay somebody else: a `ContractRevert`. Another
        // candidate may still deliver, and if none does, `NotFound` is a true statement about what we could
        // obtain. Everything the open path knows to be node-wide arrives marked and returned
        // one arm above — the marker is the contract, not this arm's guesswork.
        return PullMiss::Clean;
    }
    deps.metrics.node_pull_pool_open_failure();
    let reason = err.downcast_ref::<PoolOpenFailureReason>().copied();
    if let Some(reason) = reason {
        deps.metrics.pool_open_failure_by_reason(reason);
    }
    // `warn!`, not `debug!`. Every leg that reports itself is `OpenReported` and
    // returned above, so what reaches here is a leg nobody reported — which makes this
    // arm node-local faults, not peer behaviour, such as a capability-signing fault in
    // `pin_ctx`. None of those are things an operator should have to scrape debug logs to
    // see; at the default `RUST_LOG=info` a `debug!` here meant watching
    // `node_pull_pool_open_failures_total` climb with no line explaining any of it.
    //
    // The line names the store and lock state only when nothing classified the failure.
    // A reason that reaches here describes an on-chain or RPC cause, and pointing an
    // operator at local state for it sends them to the wrong host (#2072).
    if let Some(reason) = reason {
        warn!(
            %provider_addr,
            reason = reason.as_label(),
            error = %sanitize_err_chain(err),
            "node-origin: buyer pool open/reuse failed on a classified chain fault \
             raised outside the open task"
        );
    } else {
        warn!(
            %provider_addr,
            reason = "unclassified",
            error = %sanitize_err_chain(err),
            "node-origin: buyer pool open/reuse failed (raised outside the open task — \
             suspect this node's store or lock state, not the peer)"
        );
    }
    // The residual is node-local by elimination: every leg of the open task returns above
    // (marked or `OpenReported`), so what reaches here was raised outside it and points at
    // this node's own state. In practice that is a capability-signing fault in `pin_ctx`
    // or a poisoned lock.
    //
    // This is a catch-all that defaults to the LOUDER verdict, which is the opposite
    // discipline from `PullMiss::for_verdict` (deliberately catch-all-free so no future
    // variant inherits an answer). The inversion is intended and is the policy for this
    // ladder: attribution here comes from a marker the raising site attaches, so an unmarked
    // arrival is by definition a leg nobody classified — and an unclassified failure of our
    // own buyer machinery should surface, not be signed away as absent content. A future leg
    // that is genuinely per-provider must say so by returning `OpenReported` without the
    // marker, exactly as the existing ones do.
    deps.metrics.node_pull_local_fault();
    PullMiss::LocalFault
}

/// Tuning knobs for the node-to-node pull, resolved from `[cache]` config.
#[derive(Debug, Clone)]
pub struct NodeOriginConfig {
    /// How many discovered providers to open a discovery stream on before
    /// ranking.
    pub open_fanout: usize,
    /// Wall-clock bound on the STREAM-OPEN stage of a single upstream pull: connect,
    /// handshake, and the signed `StreamResponse`. Bounded work, so a slow one is a stall.
    ///
    /// It does NOT bound the buyer pool open, which is a separate, earlier stage on its
    /// own budget (`selection::POOL_OPEN_CALLER_BUDGET`, 5 s) — raising this to give a
    /// slow L2 more room does nothing. That the two are sequential stages is exactly why
    /// `outer_pull_deadline` budgets both, plus the stall window, for every candidate.
    pub pull_timeout: Duration,
    /// THROUGHPUT-FLOOR window on the STREAMING stage (#1797). Bytes are counted off the
    /// QUIC stream sub-frame, so a pull aborts only when throughput over this window falls
    /// below [`Self::min_throughput_bps`] — never on a large blob or a big frame.
    /// Deliberately not a wall clock: bounding the bytes by wall clock caps the blob size
    /// this node can pull through at `pull_timeout × link speed`, which is the bug this
    /// avoids.
    pub stall_window: Duration,
    /// Minimum sustained upstream throughput (bytes/sec) over [`Self::stall_window`]; `0`
    /// disables the throughput test and leaves idle detection (#1797).
    pub min_throughput_bps: u64,
    /// Buyer-side cap on the bytes this node holds for one blob
    /// (`cache.max_blob_size_mb` × MB), `0` = unlimited. It bounds bytes held, not
    /// offsets served: the miss-pull leg lands a range anywhere in a larger blob
    /// while the bytes held fit, and ends with `BlobTooLarge` once a missing byte
    /// could only land past the cap. Metered on the bytes that ACTUALLY arrive and
    /// are stored, never on the peer's `total_bytes` (#1895).
    pub max_blob_size_bytes: u64,
    /// Buyer-side ABSOLUTE per-MB rate ceiling (`cache.max_rate_per_mb`), `0` =
    /// unlimited (#1375). Discovery excludes a holder whose open answer quotes
    /// above it, and every pull refuses a stream quote above it (folded with the
    /// serve-economics buy cap under the `margin` policy) before paying.
    pub max_rate_per_mb: u64,
    /// How often an upstream re-reads a live pool's `getPool`
    /// (`pool_view::POOL_REFRESH_INTERVAL`), used to size the settle window
    /// after a funding recovery step's top-up (#1530). See
    /// `funder::settle_wait_budget`.
    pub upstream_pool_refresh: Duration,
    /// DHT lookup tuning.
    pub lookup: LookupConfig,
    /// This node's self-attested region (`identity.region`), or `None` when
    /// unset. Used to apply the ADR 030 latency-vs-claim penalty: a discovered
    /// peer that claims *this* region yet answers slower than the latency ceiling
    /// (`REGION_LATENCY_MAX_MS`) is a region-spoofing signal. `None` disables the
    /// penalty (nothing to compare against).
    pub own_region: Option<String>,
    /// ADR 041 buy-side profitability gate: the most this node pays upstream,
    /// per MB, on a cache-miss relay leg. `select_policy(&cfg.cache.serve_economics)`
    /// picks `OffPolicy` (no ceiling) or `MarginPolicy` at construction.
    pub serve_economics: Arc<dyn crate::serve_economics::ServeEconomicsPolicy>,
    /// Operator fee-share (basis points), the `(1 - f)` numerator the `margin`
    /// serve-economics policy amortizes over: the lowest immutable
    /// `PaymentPool.operatorBps()` of the accepted pools, read at startup.
    pub operator_shares: crate::fee_shares::OperatorShares,
    /// ADR 040 shared frequency estimator, when built (`cache.eviction_policy`
    /// / `cache.admission_policy` == `"tinylfu"`, or `cache.serve_economics.policy`
    /// == `"margin"`). Feeds the `margin` policy's heat-estimate ceiling input;
    /// `None` when no consumer needs it.
    pub frequency_estimator: Option<Arc<dyn decdn_cache::FrequencyEstimator>>,
    /// This node's configured served rate per MB (`payment.rate_per_mb`) — the
    /// sell rate `P_sell`, the serve-economics policy's other input. The same
    /// base value the client handler quotes.
    pub sell_rate_base: u64,
    /// ADR 041 per-source warming allowance: bounds the loss from speculative
    /// above-floor buys per upstream source node. The buy loop reads
    /// `available(source)` to pick the warm-at-market vs amortized-floor regime,
    /// and debits the full buy cost on a successful speculative pull. The SAME
    /// `Arc` is shared with the eviction path (which forgets a dropped hash's
    /// tag) and with the warming-credit aggregator, which applies the realized
    /// margin the serve path enqueues on each re-serve.
    pub warming: Arc<crate::warming_allowance::WarmingAllowance>,
}

/// ADR 030 default heuristic (RTT > 150ms to a same-claimed-region node). The
/// value compared against it is a discovery open's path RTT: the direct path's
/// QUIC estimate when hole punching selects one in time, else the selected
/// (relay) path's. It is never the time to the answer. An RTT with no direct
/// path behind it is compared too: the peer controls whether hole punching
/// succeeds, so exempting a relay RTT would let a region spoofer escape the
/// penalty by refusing direct paths. The cost is that an honest in-region peer
/// stuck on a distant relay can read past 150ms. The threshold is a documented
/// constant, deliberately not yet a governance knob per ADR 030 (which defers
/// threshold/sample/decay tuning to a later ADR 008 revision).
const REGION_LATENCY_MAX_MS: u32 = 150;

/// Whether the ADR 030 latency-vs-claim penalty applies to a discovered peer.
///
/// It fires only when the peer self-attests the observer's *own* region
/// (`own_region`) yet the observed open latency exceeds [`REGION_LATENCY_MAX_MS`]
/// — the canonical region-spoofing signal. An unset own region (`None`) or an
/// unknown peer region (empty) disables it: there is nothing to contradict.
fn region_latency_penalty_applies(own_region: Option<&str>, claimed: &str, rtt_ms: u32) -> bool {
    !claimed.is_empty() && own_region == Some(claimed) && rtt_ms > REGION_LATENCY_MAX_MS
}

impl NodeOriginConfig {
    /// The stage bounds for one upstream pull: a wall clock on the open, a throughput floor
    /// on the stream, no overall cap (#1797).
    ///
    /// # Errors
    ///
    /// `DeadlineError::ZeroBudget` if either duration is zero. `config`'s own validator
    /// already rejects that at startup, so this is the second lock on a door that must not
    /// open: a zero window makes the throughput floor unsatisfiable and abandons every
    /// upstream on its first read. Both call sites route the error to [`LocalPullFault`],
    /// which meters it as OUR emergency and scores no peer (#1145 review).
    fn deadlines(&self) -> anyhow::Result<PullDeadlines> {
        PullDeadlines::new(
            self.pull_timeout,
            self.stall_window,
            self.min_throughput_bps,
        )
        .map_err(|err| {
            anyhow::anyhow!(
                "node pull deadlines are unusable ({err}); \
                     check cache.node_pull_timeout_sec and cache.node_pull_stall_window_sec"
            )
            .context(LocalPullFault)
        })
    }
}

/// Dependencies the orchestration needs, injected once after runtime bring-up
/// completes (see the module docs). Built and handed to [`NodeOrigin::provision`]
/// by the runtime.
pub struct NodeOriginDeps {
    /// The node's shared iroh endpoint, whose id the client binding signs.
    pub endpoint: Endpoint,
    /// The node's pooled `cdn/client/v1` connections: one per upstream, shared
    /// by every discovery open and every pull leg. Each opens its own stream on
    /// the upstream's connection.
    ///
    /// The map dials on the node's main runtime, which outlives `endpoint`'s
    /// close. A pull leg runs on its own current-thread runtime, which drops
    /// when the leg returns. A connection dialled there would lose its QUIC
    /// driver with that runtime, never reach QUIC's draining state, and hang
    /// `Endpoint::close` at shutdown. Every upstream pull dial goes through this
    /// map, so every driver lives on the main runtime. Discovery opens run on
    /// the serve task, on the main runtime, so they dial on this map too.
    pub connections: Connections,
    /// The node's pooled `cdn/dht/v1` connections (one per peer, dialled on
    /// the main runtime), shared with the DHT background tasks.
    /// `find_providers` asks each peer on its warm connection.
    pub dht_connections: Connections,
    /// DHT routing table handle for `find_providers`.
    pub routing_table: Arc<Mutex<RoutingTable>>,
    /// Active-staker set (lookup integrity filter).
    pub staker_set: Arc<dyn StakerSet>,
    /// The origin attestations this node holds and the verifier the lookup
    /// checks providers with (ADR 022 § Origin Attestation). A pull leg keeps
    /// the attestation its upstream offers.
    pub attestations: Arc<crate::attestations::Attestations>,
    /// On-chain origin directory: the fallback when the DHT returns no providers,
    /// and the supplement when a ranged pull's discovered holders do not span the
    /// blob.
    pub origin_directory: Arc<dyn OriginDirectory>,
    /// Resolves a provider `NodeId` to its bonded operator Ethereum address.
    pub addr_resolver: Arc<dyn NodeAddressResolver>,
    /// Buyer-side payment-pool service (opens/reuses this node's pool and pins a lane per
    /// provider).
    pub buyer: Arc<dyn PoolOpener>,
    /// The `PaymentPool` the buyer pays through, and the route over this
    /// node's accepted pools that chose it (ADR 005 § Payment pool routing).
    /// An upstream is paid only when the route sends it to this pool.
    pub buyer_pool: BuyerPool,
    /// This node's DHT id, the lookup requester.
    pub self_id: DhtNodeId,
    /// EIP-712 domain verifying the delivery `operator_sig` (ADR 005 § Signer
    /// binding).
    pub stream_domain: Eip712Domain,
    /// `CapacityBond` EIP-712 bind domain (ADR 005). Used to sign the client
    /// identity binding this node attaches — over its OWN iroh `NodeId` with
    /// the buyer key — to every node→node pull, so an upstream node can prove
    /// this node signs for a known lane on the named pool and, on its own cache miss, chain a
    /// further reactive origin pull (`pull_authorized`, #1117). Built from
    /// `chain_id` + the `CapacityBond` address, identical to the domain the
    /// serving side verifies against.
    pub bind_domain: Eip712Domain,
    /// Local per-peer reputation score store (folded on each pull outcome).
    pub local_rep: Arc<LocalReputation>,
    /// Requester-side negative cache (drops known-absent providers).
    pub negative_cache: NegativeCandidateCache,
    /// Requester-side candidate cache (ADR 001 §Candidate cache): lets a repeat
    /// miss for a hash inside the TTL skip the DHT lookup and the discovery
    /// fan-out (#1165). Beside the negative cache, and by value for the same reason:
    /// `NodeOrigin` holds its deps behind `Arc<OnceLock<NodeOriginDeps>>`, so
    /// every concurrent pull already shares one instance through that `Arc`, and
    /// the cache's own `Mutex` gives it interior mutability behind `&self`. A
    /// second `Arc` here would buy nothing but a pointer chase.
    pub candidate_cache: CandidateCache,
    /// Node metrics for the paid-pull observability counters (#831).
    pub metrics: Arc<Metrics>,
    /// The `CapacityBond` registry's `NodeId → regionHint` projection (ADR 030),
    /// read on the selection/pull path to apply the region-latency penalty to a
    /// same-region peer that answers slower than the ceiling.
    pub registry_regions: Arc<std::sync::RwLock<HashMap<DhtNodeId, String>>>,
    /// Resolved pull tuning.
    pub config: NodeOriginConfig,
    /// The live voucher ledger of each provider's current lane, shared by every
    /// concurrent pull on it (#1145 review). Not a cache — see [`BuyerLedgers`] for
    /// why a per-pull ledger collides on the same cumulative amount and what that
    /// costs.
    pub ledgers: Arc<BuyerLedgers>,
    /// Providers suppressed from ranking because one rejected our voucher on a reason this
    /// lane cannot recover from — mapped to the first Unix second at which the provider is
    /// rankable again (#1145 review). The horizon is a fixed
    /// `WEDGED_PROVIDER_SUPPRESSION_SECS` window, not a lane deadline: the buyer pool is
    /// shared across every provider, so it carries no per-provider expiry to key one on.
    /// Keyed by the peer's [`DhtNodeId`], so `open_and_rank` can skip a wedged provider for
    /// ALL hashes, not just the one that wedged it. In-memory: on restart the first miss
    /// re-wedges and re-suppresses within one pull.
    pub wedged_providers: Arc<Mutex<HashMap<DhtNodeId, u64>>>,
    /// The cache engine this origin admits into. Set at `provision`, after the
    /// engine exists. The node-to-node pull streams straight into it via
    /// `admit_bao_stream`, so a whole blob never lands in RAM (#1682).
    pub engine: decdn_cache::CacheEngine,
}

impl std::fmt::Debug for NodeOriginDeps {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NodeOriginDeps")
            .field("self_id", &self.self_id)
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl NodeOriginDeps {
    /// Suppress `pk` from ranking for [`WEDGED_PROVIDER_SUPPRESSION_SECS`], so
    /// `open_and_rank` and `cached_candidates` skip the provider for ALL hashes until that
    /// window elapses (#1145 review). The window is owned here rather than passed in because
    /// it is the same for every lane-terminal reason: the pool the lane draws on has no
    /// per-provider deadline to key one on, so there is nothing for a caller to vary it by.
    ///
    /// A re-wedge RESTARTS the window rather than extending the original — the horizon a
    /// provider earns is measured from its most recent rejection, not its first.
    fn record_wedged(&self, pk: &PublicKey) {
        let node = DhtNodeId::from_bytes(*pk.as_bytes());
        record_wedged_at(
            &mut self
                .wedged_providers
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
            node,
            crate::payment_settlement::unix_now(),
        );
    }

    /// True if `peer` is wedged and still inside its suppression horizon. Prunes horizons that
    /// have passed on read: the window is a cooling-off period, not a verdict, so once it
    /// elapses the provider is worth ranking again and paying for a sweep task to say so would
    /// buy nothing a read cannot.
    fn provider_is_wedged(&self, peer: &DhtNodeId, now_secs: u64) -> bool {
        let mut wedged = self
            .wedged_providers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        prune_and_check_wedged(&mut wedged, peer, now_secs)
    }
}

/// Suppress `node` for [`WEDGED_PROVIDER_SUPPRESSION_SECS`] measured from `now_secs`.
///
/// `insert` overwrites, so re-wedging a provider already in the map restarts its window from
/// `now_secs` instead of leaving it on the older horizon. That is the intended reading of a
/// second rejection: the provider earned a fresh window, not the remainder of its first.
///
/// Free-standing for the same reason as [`prune_and_check_wedged`] — it is the write half of
/// the same policy, and pairing them is what lets one test pin the horizon end to end.
fn record_wedged_at(wedged: &mut HashMap<DhtNodeId, u64>, node: DhtNodeId, now_secs: u64) {
    wedged.insert(
        node,
        now_secs.saturating_add(WEDGED_PROVIDER_SUPPRESSION_SECS),
    );
}

/// Drop every suppression horizon `now_secs` has passed, then report whether `peer` still has
/// one. The horizon is exclusive: a provider is rankable again ON the second its window ends.
///
/// Free-standing over the map rather than a method, so the window semantics are testable
/// without a live [`NodeOriginDeps`] — which needs an iroh endpoint, and would be a fixture far
/// larger than the assertion.
fn prune_and_check_wedged(
    wedged: &mut HashMap<DhtNodeId, u64>,
    peer: &DhtNodeId,
    now_secs: u64,
) -> bool {
    wedged.retain(|_, expires_at| *expires_at > now_secs);
    wedged.contains_key(peer)
}

/// The hashes this node has a pull-leg open ([`NodeOrigin::open_pull_leg`]) in
/// progress for, each with the number of opens in flight. The buffered
/// [`Origin::fetch`] path does not mark its pulls here. A whole-blob request
/// from an active staker for one of these hashes would close a pull-through
/// loop (#2224), so the serve path refuses it (see
/// [`NodeOrigin::refuses_whole_blob`]).
#[derive(Debug, Default)]
struct PendingOpens(std::sync::Mutex<HashMap<[u8; 32], usize>>);

impl PendingOpens {
    fn contains(&self, hash: &[u8; 32]) -> bool {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains_key(hash)
    }
}

/// Marks one upstream open for a hash as in progress until it drops. Bind it
/// to a named local for the whole open: dropping it at once marks nothing.
#[derive(Debug)]
#[must_use = "an open is marked in progress only while its guard lives"]
struct PendingOpen {
    pending: Arc<PendingOpens>,
    hash: [u8; 32],
}

impl PendingOpen {
    fn enter(pending: &Arc<PendingOpens>, hash: [u8; 32]) -> Self {
        let mut opens = pending
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let count = opens.entry(hash).or_insert(0);
        *count = count.saturating_add(1);
        Self {
            pending: Arc::clone(pending),
            hash,
        }
    }
}

impl Drop for PendingOpen {
    fn drop(&mut self) {
        let mut opens = self
            .pending
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(count) = opens.get_mut(&self.hash) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                opens.remove(&self.hash);
            }
        }
    }
}

/// Node-to-node pull-through [`Origin`]. Cheap to clone via the shared inner
/// [`Arc`]; the runtime holds one and injects its dependencies once.
#[derive(Debug, Clone)]
pub struct NodeOrigin {
    deps: Arc<OnceLock<NodeOriginDeps>>,
    pending: Arc<PendingOpens>,
}

impl NodeOrigin {
    /// Build an unprovisioned origin. `fetch` is a clean miss until
    /// [`Self::provision`] supplies the dependencies.
    #[must_use]
    pub fn new() -> Self {
        Self {
            deps: Arc::new(OnceLock::new()),
            pending: Arc::new(PendingOpens::default()),
        }
    }

    /// Supply the dependencies, enabling pull-through. Idempotent-safe: a second
    /// call is ignored with a warning (the write-once `OnceLock` keeps the first
    /// set), so a misconfigured double-provision can't silently swap deps under
    /// an in-flight fetch.
    pub fn provision(&self, deps: NodeOriginDeps) {
        if self.deps.set(deps).is_err() {
            warn!("NodeOrigin provisioned more than once; keeping the first dependency set");
        }
    }

    /// A clone of the write-once dependency handle, for the off-task serve-miss pull
    /// leg (#1621): the pull runs on its OWN current-thread runtime (its
    /// `drive` is non-`Send`, which the iroh `ProtocolHandler::accept` bound forbids
    /// on the serve task), so it cannot borrow `&self`. It captures this `Arc` and
    /// reads the deps via `get()` on the pull thread — the same handle
    /// [`SettleOnDrop`] already carries across a drop.
    pub(crate) fn deps_arc(&self) -> Arc<OnceLock<NodeOriginDeps>> {
        Arc::clone(&self.deps)
    }

    /// Mark an upstream open for `hash` as in progress until the guard drops.
    fn enter_open(&self, hash: Hash) -> PendingOpen {
        PendingOpen::enter(&self.pending, *hash.as_bytes())
    }

    /// Whether the serve path refuses a whole-blob request for `hash` from
    /// `requester` (#2224). It does while this node's own upstream open for
    /// `hash` is in progress and `requester` is an active staker. A partial
    /// holder that answers such a request opens its own whole-blob pull, and
    /// three or more partial holders then pull the blob from each other in a
    /// loop. The fill is claimed only after the open, so the open is the window
    /// a loop closes through. A client is never an active staker, so a client's
    /// whole-blob request is never refused for this reason, nor is a ranged
    /// request: a loop of ranged handshakes asks each holder only for blocks it
    /// advertises, so it starts no recursive whole-blob pull. `false` on an
    /// unprovisioned origin.
    pub(crate) fn refuses_whole_blob(&self, hash: Hash, requester: [u8; 32]) -> bool {
        self.deps.get().is_some_and(|deps| {
            self.pending.contains(hash.as_bytes())
                && deps.staker_set.is_active(&DhtNodeId::from_bytes(requester))
        })
    }

    /// The buyer-side cap on bytes held for one blob
    /// ([`NodeOriginConfig::max_blob_size_bytes`]). `0` means unlimited, and an
    /// unprovisioned origin reads as unlimited.
    pub(crate) fn max_blob_size_bytes(&self) -> u64 {
        self.deps
            .get()
            .map_or(0, |deps| deps.config.max_blob_size_bytes)
    }

    /// Whether the negative cache currently suppresses `peer` for `hash`. `false`
    /// on an unprovisioned origin. Test-only: it lets a loopback test read the
    /// suppression a pull left behind.
    #[cfg(any(test, feature = "test-support"))]
    #[must_use]
    pub fn is_suppressed(&self, peer: PublicKey, hash: Hash) -> bool {
        self.deps.get().is_some_and(|deps| {
            deps.negative_cache.contains_active(
                &DhtNodeId::from_bytes(*peer.as_bytes()),
                &DhtHash::from_bytes(*hash.as_bytes()),
            )
        })
    }
}

impl Default for NodeOrigin {
    fn default() -> Self {
        Self::new()
    }
}

impl Origin for NodeOrigin {
    // One fetch: the cached walk, then discovery and the cold walk, sharing one
    // attempt budget. Splitting it would scatter the budget across helpers.
    #[allow(clippy::too_many_lines)]
    fn fetch(
        &self,
        hash: Hash,
        _max_bytes: u64,
    ) -> Pin<Box<dyn Future<Output = Result<OriginFetch, OriginPullError>> + Send + '_>> {
        let deps_lock = Arc::clone(&self.deps);
        let span = tracing::info_span!(
            "node_pull",
            %hash,
            outcome = tracing::field::Empty,
        );
        Box::pin(async move {
            let result = async move {
                let Some(deps) = deps_lock.get() else {
                    // Pull-through not provisioned (feature disabled or the buyer
                    // bootstrap failed). A clean miss — the engine surfaces NotFound
                    // to the handler, which returns it to the client. The engine
                    // enforces `max_bytes` on whatever any provisioned pull returns,
                    // so it is not consulted here.
                    return Ok(OriginFetch::NotFound);
                };
                let hash_bytes = *hash.as_bytes();
                let target = DhtHash::from_bytes(hash_bytes);
                // ONE budget for the whole fetch, spent across both phases — see
                // `PullOutcome`.
                let mut budget = MAX_PROVIDER_ATTEMPTS;
                // `node_pull_attempts` counts pull ORCHESTRATIONS ("found ≥1 candidate
                // to try"), and is the denominator for the success / corruption /
                // unreachable rates. One `fetch` is one orchestration however many
                // candidate lists it walks, so a candidate-cache hit that exhausts its
                // providers and falls through to the cold path must still meter
                // exactly once — otherwise every such fetch inflates the denominator
                // and quietly deflates every rate built on it.
                let mut attempt_metered = false;
                // Latched across BOTH walks, like `attempt_metered` — see
                // `miss_answer` for what it buys.
                let mut miss = PullMiss::Clean;
                // The fill's funding recovery state (ADR 003 § Funding recovery),
                // and the candidates of both walks that refused this node's
                // funding: the ones the step asks again.
                let gate = Arc::new(RecoveryGate::with_settle(settle_window(
                    deps.config.upstream_pool_refresh,
                )));
                // The deposit this fill starts at. A sibling fill's step that
                // lands above it serves this fill too.
                let seen = deps.buyer.pool_deposit().unwrap_or(U256::ZERO);
                let mut unfunded: Vec<Candidate> = Vec::new();

                // ADR 001 §Candidate cache: "On a cache miss the requester checks the
                // candidate cache first; if a valid entry exists, it skips DHT lookup
                // and goes straight to selection."
                if let Some(cached) = cached_candidates(deps, target).await {
                    deps.metrics.candidate_cache_hit();
                    deps.metrics.node_pull_attempt();
                    attempt_metered = true;
                    // A cache hit opened no stream: each pull opens its own.
                    let outcome = try_pull(
                        &deps_lock,
                        deps,
                        &cached,
                        hash_bytes,
                        budget,
                        &gate,
                        &mut OpenStreams::default(),
                    )
                    .await;
                    match outcome.payload {
                        Ok(()) => return Ok(OriginFetch::AlreadyAdmitted),
                        Err(failed) => miss = miss.or(failed),
                    }
                    unfunded.extend(outcome.unfunded);
                    budget = budget.saturating_sub(outcome.attempts);
                    // Every cached provider we had budget to try failed to deliver.
                    // The entry has been disproved by the only evidence that outranks
                    // an answer — actual pulls — so drop it rather than let it keep
                    // hitting for the rest of its TTL. Any untried tail beyond
                    // `budget` is forfeited with it: a fresh discovery is cheaper
                    // than trusting a list whose top-ranked members just failed.
                    deps.candidate_cache.invalidate(&target);
                    if budget == 0 {
                        // The cached candidates ate the whole fetch-wide budget.
                        // Running a fresh lookup and discovery now would either exceed the
                        // worst case `outer_pull_deadline` is sized for, or discover
                        // providers it has no attempts left to try. The entry is gone,
                        // so the next fetch goes cold.
                        //
                        // Answered through `miss_answer` like the cold-path arm below,
                        // so an exhausted budget spent on OUR faults is not signed to a
                        // client as an absent blob (#1560).
                        debug!(%hash, "node-origin: candidate-cache candidates exhausted the attempt budget");
                        return recover_unfunded(
                            &deps_lock, deps, hash_bytes, unfunded, miss, &gate, seen,
                        )
                        .await;
                    }
                } else {
                    deps.metrics.candidate_cache_miss();
                }

                // ADR 001 §Candidate cache: "if all fail, run a fresh DHT lookup and
                // discovery."
                // This is the generic `Origin::fetch` path (the buffered `populate` fill),
                // a hash-only pull with no client namespace, so it takes no on-chain
                // origin-directory fallback (`NO_NAMESPACE`), and no requester to
                // drop. The namespace-aware client-serve serve-miss path is
                // `open_pull_leg`.
                let discovered = discover(deps, hash_bytes, U256::ZERO, None).await;
                let providers = discovered.providers;
                if providers.is_empty() {
                    // `node_pull_no_providers` means "the blob is unavailable on the
                    // network, NOT a pull failure" — mutually exclusive with
                    // `node_pull_attempts` per fetch. A hit-then-fallthrough fetch
                    // already TRIED cached providers (and metered the attempt), so an
                    // empty re-discovery here is a pull story, not an availability
                    // one; metering both would break that exclusivity.
                    if !attempt_metered {
                        deps.metrics.node_pull_no_providers();
                    }
                    debug!(%hash, "node-origin: no providers discovered for cache-miss pull");
                    return recover_unfunded(
                        &deps_lock, deps, hash_bytes, unfunded, miss, &gate, seen,
                    )
                    .await;
                }
                if !attempt_metered {
                    deps.metrics.node_pull_attempt();
                }
                let ctx = match discovery_ctx(deps).await {
                    Ok(ctx) => ctx,
                    Err((failed, _)) => {
                        return recover_unfunded(
                            &deps_lock,
                            deps,
                            hash_bytes,
                            unfunded,
                            miss.or(failed),
                            &gate,
                            seen,
                        )
                        .await;
                    }
                };
                // Writes the candidate cache at its tail. The buffered fill is a
                // single-source whole-blob pull (`try_pull`), so one working holder
                // is enough, and each open asks for the whole blob: the stream a
                // holder serves is the pull's first leg.
                let spec = OpenSpec::new(ctx, NO_NAMESPACE, (0, 0));
                let assigned =
                    assigned_origins(&discovered.attested, discovered.source, &providers);
                let Discovery {
                    mut ranked,
                    mut streams,
                    cold,
                } = open_and_rank(
                    deps,
                    providers,
                    (&discovered.attested, &assigned),
                    hash_bytes,
                    OpenGather::EarlyExit,
                    U256::ZERO,
                    &spec,
                    &mut OpenTally::default(),
                )
                .await;
                // The cold tail joins when no holder the walk can buy from
                // served the span.
                let heat = heat_of(deps, hash_bytes);
                append_cold_tail(
                    &mut ranked,
                    cold,
                    |c| usable_holder(deps, heat, c),
                    hash_bytes,
                );
                let outcome = try_pull(
                    &deps_lock,
                    deps,
                    &ranked,
                    hash_bytes,
                    budget,
                    &gate,
                    &mut streams,
                )
                .await;
                match outcome.payload {
                    Ok(()) => Ok(OriginFetch::AlreadyAdmitted),
                    Err(failed) => {
                        // The exhausted candidate set: both walks and a fresh
                        // discovery delivered nothing. Funding recovery for the
                        // candidates that refused this node's funding.
                        unfunded.extend(outcome.unfunded);
                        recover_unfunded(
                            &deps_lock,
                            deps,
                            hash_bytes,
                            unfunded,
                            miss.or(failed),
                            &gate,
                            seen,
                        )
                        .await
                    }
                }
            }
            .instrument(span.clone())
            .await;
            span.record(
                "outcome",
                match &result {
                    Ok(OriginFetch::AlreadyAdmitted) => "filled",
                    Ok(OriginFetch::NotFound) => "not_found",
                    Err(_) => "failed",
                },
            );
            result
        })
    }

    fn kind(&self) -> OriginKind {
        OriginKind::Peer
    }
}

/// The buffered pull's answer for a walk that delivered nothing (#1560).
///
/// A [`PullMiss::Clean`] is a `NotFound`: no provider had it, or every one of them
/// refused, stalled, or timed out. That is a true statement about what this node
/// could obtain, and the engine surfaces it as `CacheError::NotFound`.
///
/// A [`PullMiss::LocalFault`] is not. The blob may exist on every candidate we
/// asked; what failed is US — a buyer key that cannot sign, a deadline config that
/// cannot run, a signature the upstream cannot verify, a cache store that cannot
/// take the bytes. Reported as a miss it
/// becomes a signed wire `NotFound`, a false claim about content that a broken
/// node must not make. So it surfaces as an origin error instead, and the serve
/// path's `CacheError::OriginError` → `FillOutcome::HardFault` →
/// `ServeRejectReason::InternalError` chain answers the client `Declined`.
///
/// [`OriginPullError::Permanent`] rather than `Transient`, on three counts: the
/// retry loop must not re-run a pull whose signer or store is broken; `Permanent` records
/// `OriginOutcome::Available` on the per-origin circuit breaker, so our own defect
/// does not trip a breaker that describes the PEER origin's health; and the engine's
/// chain walk lets any error outrank a `NotFound` from another origin, which is the
/// precedence this fix wants.
///
/// A [`PullMiss::BelowMargin`] answers the same `NotFound` as [`PullMiss::Clean`]:
/// this node's serve-economics buy ceiling is a local policy decision, not a fact
/// about the content, and it must never reach the wire as a distinct code — that
/// would let a client fingerprint this node's pricing floor by probing for it. A
/// [`PullMiss::FundingNeeded`] and [`PullMiss::Unfunded`] answer it too: this
/// node's own funding gap is not the requester's to recover.
fn miss_answer(miss: PullMiss) -> Result<OriginFetch, OriginPullError> {
    match miss {
        PullMiss::Clean | PullMiss::BelowMargin | PullMiss::FundingNeeded | PullMiss::Unfunded => {
            Ok(OriginFetch::NotFound)
        }
        PullMiss::LocalFault => Err(OriginPullError::Permanent(anyhow::anyhow!(
            "node-origin: a LOCAL fault hit at least one attempted candidate and none \
             delivered; this node cannot complete the pull, so it refuses rather than \
             signing a NotFound for content that may well exist (#1560)"
        ))),
    }
}

/// A discovery's answer: the providers and where they came from (#2366).
struct Discovered {
    /// The providers to open.
    providers: Vec<DhtNodeId>,
    /// The seated origins the lookup's valid attestations name, for the
    /// coverage supplement in [`open_and_rank`].
    attested: Vec<DhtNodeId>,
    /// [`CandidateSource::Dht`] for a lookup answer that is non-empty once the
    /// requester is dropped, [`CandidateSource::Directory`] for a non-empty
    /// directory fallback, [`CandidateSource::None`] when both are empty.
    source: CandidateSource,
}

/// The hash's assigned origins among what a discovery knows: the `attested`
/// origins, and `providers` too when `source` says they are the origin
/// directory's fallback. No extra directory read: a DHT answer's holders are
/// not taken as origins, and the supplement round names its own.
pub(super) fn assigned_origins(
    attested: &[DhtNodeId],
    source: CandidateSource,
    providers: &[DhtNodeId],
) -> Vec<DhtNodeId> {
    let mut assigned = attested.to_vec();
    if source == CandidateSource::Directory {
        assigned.extend(providers.iter().filter(|p| !attested.contains(p)));
    }
    assigned
}

/// Discover candidate providers for `hash`: the DHT iterative lookup first,
/// falling back to the on-chain origin directory keyed on `namespace_id` when the
/// lookup converges empty (ADR 022 §`FIND_VALUE` Flow). On the ranged pull leg
/// ([`OpenGather::CoverageUnion`]), a non-empty DHT answer whose holders cannot
/// span the blob gets the directory's origins in [`open_and_rank`] instead,
/// because only a discovery open's answer proves the blob size that decides it.
///
/// `requester` is the node the serve answers, when there is one. It is never a
/// candidate (ADR 037 § Node serving), so both lists drop it here, before the
/// fallback is judged: a DHT answer that names only the requester is an empty
/// answer, and the directory is read (#2534). A partial holder that asks for the
/// blocks it lacks is often the hash's only DHT record.
///
/// `namespace_id` is the namespace the serving node received on the client
/// `StreamRequest`. Within the pull it is consumed at the two directory reads:
/// the fallback here and the supplement in [`open_and_rank`]. A DHT-discovered
/// *holder* already has the bytes and needs no namespace, but a
/// directory-discovered *cold origin* is then reached with this same namespace so
/// its own pull-through gate resolves (#1401, threaded by the progressive
/// client-serve path). Origin backends (S3/HTTP/FS) are hash-keyed and never see
/// it. `NO_NAMESPACE` (0) resolves to no authorized origins, so a hash-only pull
/// (the buffered fill) simply gets no directory fallback (ADR 002 §Namespace 0).
async fn discover(
    deps: &NodeOriginDeps,
    hash_bytes: [u8; 32],
    namespace_id: U256,
    requester: Option<DhtNodeId>,
) -> Discovered {
    let target = DhtHash::from_bytes(hash_bytes);
    // `find_providers` carries each holder's range-keyed `Coverage` alongside
    // its `NodeId` (ADR 039-adjacent partial-holder discovery) — a STALE
    // DHT-lookup hint, not a live observation. It is dropped here rather than
    // used to prune candidates before opening them: the authoritative coverage
    // a ranked candidate carries onward comes from its fresh answer to a
    // discovery open instead (`open_candidate`, #1506). A later task may use
    // this hint to skip a candidate whose stale coverage already misses the
    // whole pull range; today every discovered candidate is still opened.
    let lookup = crate::dht::find_providers(
        &deps.dht_connections,
        &deps.routing_table,
        &deps.staker_set,
        deps.attestations.verifier(),
        &deps.negative_cache,
        deps.self_id,
        target,
        deps.config.lookup,
        Some(&deps.metrics),
    )
    .await;
    // The seated origins the answer's attestations name: the first fallback,
    // ahead of the namespace directory (ADR 022 § FIND_VALUE Flow), so a stale
    // record still routes to the origin its content came from.
    let attested = deps.origin_directory.origin_nodes(&lookup.origins);
    let providers: Vec<DhtNodeId> = lookup
        .providers
        .into_iter()
        .map(|(node, _coverage)| node)
        .filter(|node| Some(*node) != requester)
        .collect();
    if !providers.is_empty() {
        return Discovered {
            providers,
            attested,
            source: CandidateSource::Dht,
        };
    }
    let origins = fallback_origins(deps, namespace_id, &attested, requester).await;
    let source = if origins.is_empty() {
        CandidateSource::None
    } else {
        CandidateSource::Directory
    };
    Discovered {
        providers: origins,
        attested,
        source,
    }
}

/// The origin candidates of the fallback, without this node and without the
/// `requester`: the attesting origins first, then the origin directory for
/// `namespace_id`, each listed once. The DHT lookup drops this node by
/// `self_id`; the directory lists every active origin operator, this node
/// included, and the requester can be one. A node never pulls from itself or
/// from the node it answers.
async fn fallback_origins(
    deps: &NodeOriginDeps,
    namespace_id: U256,
    attested: &[DhtNodeId],
    requester: Option<DhtNodeId>,
) -> Vec<DhtNodeId> {
    let directory = deps.origin_directory.lookup_origins(namespace_id).await;
    let mut origins: Vec<DhtNodeId> = Vec::with_capacity(attested.len() + directory.len());
    for origin in attested.iter().copied().chain(directory) {
        if origin != deps.self_id && Some(origin) != requester && !origins.contains(&origin) {
            origins.push(origin);
        }
    }
    origins
}

/// Why one discovery open admitted no candidate (#2366). The side effects of
/// each arm (reputation, negative cache, metrics) run at the drop site in
/// [`open_candidate`]; this is what the round tallies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OpenDrop {
    /// The open failed: a timeout, a failed dial, a dropped connection, or
    /// the open's ceiling.
    Unreachable,
    /// The peer refused the open and holds no block of the blob.
    Absent,
    /// The peer shed the open with `APP_ERR_RATE_LIMITED`.
    RateLimited,
    /// The peer refused the open's timestamp with `APP_ERR_TIMESTAMP_SKEW`.
    TimestampRejected,
    /// The peer has no resolvable operator address, or its id does not decode.
    NoAddress,
    /// The answer failed verification: its shape, its echoed fields, its
    /// `operator_sig` recovery, its size proof, or its coverage.
    Unverifiable,
    /// The peer quoted above this node's `max_rate_per_mb`.
    OverCeiling,
    /// The peer's `payment_pools` hint does not route it to the buyer's pool,
    /// so it refuses that pool as `Declined`.
    PoolNotAccepted,
    /// The peer served the blob without a valid origin attestation, so this
    /// node could not serve what it pulls (ADR 022 § Origin Attestation).
    Unattested,
}

/// What the discovery rounds of one miss saw (#2366): the counts a
/// [`PullLegTrail`] records. Counts saturate at `u16::MAX`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
struct OpenTally {
    /// Peers skipped before opening: suppressed for the hash, or wedged.
    skipped: u16,
    /// Opens sent.
    opened: u16,
    /// Opens that failed.
    unreachable: u16,
    /// Opens refused by a peer that holds no block of the blob.
    absent: u16,
    /// Opens dropped on this node's own policy.
    dropped: u16,
    /// Candidates admitted.
    holders: u16,
    /// Whether the admitted holders' coverage union spans the blob.
    spans: bool,
}

impl OpenTally {
    /// Count one dropped open under its arm.
    const fn record(&mut self, drop: OpenDrop) {
        let slot = match drop {
            OpenDrop::Unreachable => &mut self.unreachable,
            OpenDrop::Absent => &mut self.absent,
            OpenDrop::RateLimited
            | OpenDrop::TimestampRejected
            | OpenDrop::NoAddress
            | OpenDrop::Unverifiable
            | OpenDrop::OverCeiling
            | OpenDrop::PoolNotAccepted
            | OpenDrop::Unattested => &mut self.dropped,
        };
        *slot = slot.saturating_add(1);
    }

    /// Copy the counts into `trail`.
    const fn fold_into(self, trail: &mut PullLegTrail) {
        trail.skipped = self.skipped;
        trail.opened = self.opened;
        trail.unreachable = self.unreachable;
        trail.absent = self.absent;
        trail.dropped = self.dropped;
        trail.holders = self.holders;
        trail.spans = self.spans;
    }
}

/// `len` as a saturating `u16` count.
fn count_u16(len: usize) -> u16 {
    u16::try_from(len).unwrap_or(u16::MAX)
}

/// What every discovery open of one miss asks for: the context its request
/// carries, the namespace, and the span.
#[derive(Clone)]
pub(super) struct OpenSpec {
    /// The miss's discovery context ([`discovery_ctx`]).
    ctx: PoolContext,
    /// The served client's namespace, big-endian.
    namespace_id: [u8; 32],
    /// `(byte_offset, byte_len)`, a `byte_len` of `0` running to the end.
    span: (u64, u64),
}

impl OpenSpec {
    /// Opens of `span` under `ctx`, for the namespace `namespace_id`.
    pub(super) const fn new(ctx: PoolContext, namespace_id: [u8; 32], span: (u64, u64)) -> Self {
        Self {
            ctx,
            namespace_id,
            span,
        }
    }
}

/// The live streams of one miss's discovery: each holder's voucher-less open
/// whose served answer is in hand, keyed by node id. A pull adopts its
/// candidate's stream ([`Self::take`]) instead of opening the same range again.
/// Every stream still held when this drops is cancelled, so the upstream
/// ends it at once.
#[derive(Default)]
pub(super) struct OpenStreams(HashMap<[u8; 32], decdn_client::OpenedStream>);

impl OpenStreams {
    /// Hold `stream`, the served open on `node_id`.
    fn insert(&mut self, node_id: [u8; 32], stream: decdn_client::OpenedStream) {
        if let Some(replaced) = self.0.insert(node_id, stream) {
            replaced.cancel();
        }
    }

    /// Take the served open on `node_id`, if one is held.
    pub(super) fn take(&mut self, node_id: &[u8; 32]) -> HeldOpen {
        HeldOpen(self.0.remove(node_id))
    }

    /// Whether a served open on `node_id` is held.
    fn holds(&self, node_id: &[u8; 32]) -> bool {
        self.0.contains_key(node_id)
    }

    /// Cancel every stream still held.
    pub(super) fn cancel_all(&mut self) {
        for (_, stream) in self.0.drain() {
            stream.cancel();
        }
    }
}

impl Drop for OpenStreams {
    fn drop(&mut self) {
        self.cancel_all();
    }
}

/// One candidate's discovery stream, taken for its pull to adopt. A stream
/// the pull does not adopt is cancelled when this drops.
pub(super) struct HeldOpen(Option<decdn_client::OpenedStream>);

impl HeldOpen {
    /// Take the stream, leaving nothing to cancel.
    pub(super) const fn take(&mut self) -> Option<decdn_client::OpenedStream> {
        self.0.take()
    }
}

impl Drop for HeldOpen {
    fn drop(&mut self) {
        if let Some(stream) = self.0.take() {
            stream.cancel();
        }
    }
}

/// The context every discovery open of one miss sends: this node's buyer pool,
/// its lane key and self-issued capability, and the ADR 005 client binding over
/// this node's own `NodeId` (#1117). An open carries a pool and a verified
/// binding like any stream. It pays nothing, so it names no provider: each
/// candidate's pull pins its own lane later.
///
/// Built once, before the fan-out. A failure ends the miss: no candidate can be
/// opened without it. The `&str` names the failure on the pull-leg trail.
async fn discovery_ctx(deps: &NodeOriginDeps) -> Result<PoolContext, (PullMiss, &'static str)> {
    let ctx = match deps.buyer.discovery_ctx(POOL_OPEN_CALLER_BUDGET).await {
        Ok(ctx) => ctx,
        Err(err) => {
            let why = classify_pool_open_arm(&err).as_str();
            return Err((record_pool_open_failure(deps, None, &err), why));
        }
    };
    bind_upstream_ctx(deps, ctx).map_err(|err| {
        // A binding is signed with the buyer key, so a failure is this node's
        // own signer: metered and logged as the pull path's local faults are.
        deps.metrics.node_pull_local_fault();
        warn!(
            error = %format_args!("{err:#}"),
            "node-origin: LOCAL fault signing the discovery binding — this node cannot \
             open any upstream"
        );
        (PullMiss::LocalFault, PullVerdict::OurLocalFault.as_str())
    })
}

/// What one miss's discovery found: the ranked holders, the streams of those
/// that served the span, and the cold pull-through targets.
pub(super) struct Discovery {
    /// The ranked holders, partial holders included.
    pub(super) ranked: Vec<Candidate>,
    /// The served holders' streams ([`OpenStreams`]).
    pub(super) streams: OpenStreams,
    /// Assigned origins that answered `NotFound` with no block. They hold
    /// nothing yet, so they carry no coverage and no size until a pull-through
    /// open proves the size. The caller appends them to `ranked`
    /// ([`append_cold_tail`]) once it knows no usable holder remains.
    pub(super) cold: Vec<Candidate>,
}

/// The answers one discovery's rounds collected.
#[derive(Default)]
struct Gathered {
    /// Holders, partial holders included.
    candidates: Vec<Candidate>,
    /// The streams of the holders that served the span.
    streams: OpenStreams,
    /// Assigned origins that answered `NotFound` with no block.
    cold: Vec<Candidate>,
}

/// Open up to `open_fanout` providers with voucher-less `cdn/client/v1`
/// streams of `spec`, build a [`Candidate`] for each that answers as a holder,
/// and order them as each answer arrived decides ([`lead_then_rank`]): the
/// first holder that served the span leads, because the pull pays on its
/// stream at once, and the combined reputation-weighted selection score orders
/// the rest. `tally` receives what the rounds saw.
///
/// `assigned` names the peers known to be the hash's assigned origins: the
/// attested origins and the origin directory's. An assigned origin that
/// answers `NotFound` with no block holds nothing yet but serves the blob from
/// its own backend once asked to fill it: it is a cold pull-through target,
/// not an absent peer, so it is not negative-cached. It is returned apart from
/// the holders, and joins their walk only when no usable holder remains
/// ([`append_cold_tail`]); the pull opens it with the pull-through flag.
///
/// Under [`OpenGather::CoverageUnion`], a round whose holders cannot span the
/// blob also opens the `attested` origins and the origin directory's
/// candidates for `namespace_id` that the first round did not resolve (ADR 022
/// §`FIND_VALUE` Flow, #2195). A DHT answer can hold only partial holders, and
/// the ranged assembly needs a candidate set that covers every block. An
/// origin past the first round's `open_fanout` cut is opened here even when
/// `providers` named it; an origin the first round skipped as suppressed or
/// wedged is not asked again.
#[allow(clippy::too_many_arguments)]
async fn open_and_rank(
    deps: &NodeOriginDeps,
    providers: Vec<DhtNodeId>,
    (attested, assigned): (&[DhtNodeId], &[DhtNodeId]),
    hash_bytes: [u8; 32],
    gather: OpenGather,
    namespace_id: U256,
    spec: &OpenSpec,
    tally: &mut OpenTally,
) -> Discovery {
    let target = DhtHash::from_bytes(hash_bytes);
    let mut gathered = Gathered::default();
    let resolved = open_round(
        deps,
        (&providers, assigned),
        hash_bytes,
        gather,
        spec,
        &mut gathered,
        tally,
    )
    .await;
    if matches!(gather, OpenGather::CoverageUnion)
        && !coverage_spans(hash_bytes, &gathered.candidates)
    {
        // The supplement can list the requester; the pull leg drops it from the
        // ranked list after this round.
        let directory = fallback_origins(deps, namespace_id, attested, None).await;
        let listed = directory.len();
        let origins: Vec<DhtNodeId> = directory
            .into_iter()
            .filter(|origin| !resolved.contains(origin))
            .collect();
        let hash = Hash::from_bytes(hash_bytes);
        let holders = gathered.candidates.len();
        if origins.is_empty() {
            debug!(
                %hash,
                %namespace_id,
                holders,
                listed,
                "node-origin: discovered holders do not span the blob and the origin directory \
                 adds no unopened candidate"
            );
        } else {
            // Every supplement candidate is an assigned origin.
            open_round(
                deps,
                (&origins, &origins),
                hash_bytes,
                gather,
                spec,
                &mut gathered,
                tally,
            )
            .await;
            debug!(
                %hash,
                %namespace_id,
                holders,
                origins = origins.len(),
                admitted = gathered.candidates.len().saturating_sub(holders),
                spans = coverage_spans(hash_bytes, &gathered.candidates),
                "node-origin: discovered holders did not span the blob; opened origin-directory \
                 candidates"
            );
        }
    }
    let Gathered {
        candidates,
        streams,
        cold,
    } = gathered;
    tally.holders = count_u16(candidates.len());
    tally.spans = coverage_spans(hash_bytes, &candidates);
    let ranked = lead_then_rank(candidates, |c| streams.holds(&c.node_id));
    cache_holders(deps, target, &ranked);
    Discovery {
        ranked,
        streams,
        cold,
    }
}

/// Write the ranked holders to the candidate cache (ADR 001 §Candidate cache).
fn cache_holders(deps: &NodeOriginDeps, target: DhtHash, ranked: &[Candidate]) {
    // ADR 001 §Candidate cache: retain the top 10 by selection score, so a
    // repeat miss for this hash inside the TTL skips the lookup and the
    // discovery fan-out. `insert` does the truncation; `ranked` is the first
    // served answer and then selection order, and a hit ranks the entry again
    // by score (`cached_candidates`), since it holds no stream to pay on.
    //
    // The triple plus the answer's UNSIGNED coverage and proven size is stored
    // — never the signed `StreamResponse` (its `operator_sig` is another node's
    // signed statement, and #1165's "no signature retention" is that this
    // cache holds none; coverage and size carry no such author), and never
    // `reputation`, which `cached_candidates`
    // recomputes.
    deps.candidate_cache.insert(
        target,
        ranked
            .iter()
            .map(|c| CachedCandidate {
                node_id: DhtNodeId::from_bytes(c.node_id),
                rate_per_mb: c.rate_per_mb,
                rtt_ms: c.rtt_ms,
                coverage: c.coverage.clone(),
                total_bytes_hint: c.total_bytes_hint,
            })
            .collect(),
    );
}

/// Append the `cold` targets to `ranked`, nearest first (the client's cold
/// order, #1911), when no holder in `ranked` is `usable`, and return their
/// node ids; else drop them. Call it after `ranked` has lost every candidate
/// the walk never tries (the requester), so a holder the walk would skip does
/// not hide the cold targets. The cold targets are never cached: they hold
/// nothing.
pub(super) fn append_cold_tail(
    ranked: &mut Vec<Candidate>,
    mut cold: Vec<Candidate>,
    usable: impl Fn(&Candidate) -> bool,
    hash_bytes: [u8; 32],
) -> Vec<[u8; 32]> {
    if cold.is_empty() || ranked.iter().any(usable) {
        return Vec::new();
    }
    cold.sort_by_key(|c| c.rtt_ms);
    let ids = cold.iter().map(|c| c.node_id).collect();
    debug!(
        hash = %Hash::from_bytes(hash_bytes),
        cold = cold.len(),
        "node-origin: no holder serves the blob; assigned origins that need a fill are \
         cold pull-through targets"
    );
    ranked.extend(cold);
    ids
}

/// One concurrent discovery round over `peers`, pushing each holder into
/// `gathered.candidates`, the stream of each holder that served the span into
/// `gathered.streams`, and each peer of `assigned` that needs a fill into
/// `gathered.cold`, until `gather`'s stop condition holds or the round drains.
/// Returns the peers the round resolved: those it opened, and those the
/// negative-cache and wedged filters skipped. A peer past the `open_fanout`
/// cut is in neither, so a later round can open it. `tally` counts the peers
/// the filters skipped, the opens sent, and each open that admitted no
/// candidate; an open still pending when the stop condition holds counts as
/// sent and nothing else, and is dropped unanswered.
///
/// Under [`OpenGather::CoverageUnion`] the stop condition counts the holders
/// already in `candidates`, so a second round stops as soon as its answers close
/// the union the first round left open.
async fn open_round(
    deps: &NodeOriginDeps,
    (peers, assigned): (&[DhtNodeId], &[DhtNodeId]),
    hash_bytes: [u8; 32],
    gather: OpenGather,
    spec: &OpenSpec,
    gathered: &mut Gathered,
    tally: &mut OpenTally,
) -> Vec<DhtNodeId> {
    use futures_util::stream::StreamExt;
    let mut union = CoverageUnionTracker::from_candidates(hash_bytes, &gathered.candidates);
    let now_secs = crate::payment_settlement::unix_now();
    let target = DhtHash::from_bytes(hash_bytes);
    // Open candidates CONCURRENTLY so the discovery phase is bounded by a single
    // `OPEN_CEILING` rather than `fanout × OPEN_CEILING`: a few slow or
    // unreachable peers must not burn the whole pull budget before a healthy
    // provider is even tried. `open_candidate`'s side effects (reputation
    // record, negative-cache insert) are all behind locks, so concurrent runs
    // are safe; ranking afterwards makes result order irrelevant.
    //
    // The collection window opens here: every open, dial included, starts at
    // once on the first poll.
    let collection_started = Instant::now();
    let (unsuppressed, skipped): (Vec<DhtNodeId>, Vec<DhtNodeId>) = peers
        .iter()
        .copied()
        // Drop peers already known to answer "no" for THIS hash within the TTL.
        // `find_providers` applies the same filter, but only to what the DHT lookup
        // returns — it cannot cover the origin-directory candidates (the fallback for an
        // empty lookup, and the supplement for holders that cannot span the blob), nor
        // an entry recorded AFTER discovery, which is exactly what a pull-time refusal
        // is (#1145 review). This is the one chokepoint every candidate passes through
        // regardless of how it was found.
        //
        // Filtered BEFORE `take`, so a suppressed peer does not consume an open-fanout
        // slot that a viable provider could have used.
        // Also drop WEDGED providers, for ALL hashes until the suppression window elapses
        // (#1145 review): a provider whose voucher we just failed to pay on lane-terminal terms
        // is one we cannot pay for any blob right now. Nothing else SUPPRESSES it — the
        // negative-cache entry the wedge writes alongside this one is keyed on (peer, hash), so
        // it lapses for any other blob, and the arm deliberately scores no reputation. Without
        // this the peer is re-selected on the next miss for a different hash and re-wedged —
        // burning a candidate slot each time.
        .partition(|peer| {
            !deps.negative_cache.contains_active(peer, &target)
                && !deps.provider_is_wedged(peer, now_secs)
        });
    tally.skipped = tally.skipped.saturating_add(count_u16(skipped.len()));
    let selected: Vec<DhtNodeId> = unsuppressed
        .into_iter()
        .take(deps.config.open_fanout)
        .collect();
    tally.opened = tally.opened.saturating_add(count_u16(selected.len()));
    let mut opens: futures_util::stream::FuturesUnordered<_> = selected
        .iter()
        .map(|&peer| open_candidate(deps, peer, hash_bytes, spec, assigned.contains(&peer)))
        .collect();
    // A round that sends no open has no collection window to record.
    let sent_any = !opens.is_empty();
    // Collect answers as they arrive and stop early once enough good candidates are in
    // hand: waiting on `join_all` would pace the whole round to the SLOWEST open — a dead
    // peer that only resolves at its `OPEN_CEILING` — even when the fastest few already
    // answered. `OPEN_CEILING` still bounds each open, so a sparse round that never reaches
    // the stop condition simply drains to the ceiling; a healthy round selects at the speed
    // of its fastest good answers.
    //
    // The stop condition depends on `gather`: [`OpenGather::EarlyExit`] stops at a fixed
    // count of holders (single-source failover), while [`OpenGather::CoverageUnion`] stops
    // once the admitted holders' coverage union spans the blob (ranged assembly, #1506) — a
    // set of partial holders whose fastest answers all cover the same block must not stop
    // short of the holders that cover the rest.
    while let Some(result) = opens.next().await {
        let (candidate, stream) = match result {
            Ok(Opened::Holder(candidate, stream)) => (candidate, stream),
            Ok(Opened::Cold(candidate)) => {
                // It refused the open: counted as absent, kept as a cold target.
                tally.record(OpenDrop::Absent);
                gathered.cold.push(candidate);
                continue;
            }
            Err(drop) => {
                tally.record(drop);
                continue;
            }
        };
        if let Some(stream) = stream {
            gathered.streams.insert(candidate.node_id, *stream);
        }
        let candidates = &mut gathered.candidates;
        let done = match gather {
            OpenGather::EarlyExit => {
                candidates.push(candidate);
                candidates.len() >= OPEN_EARLY_EXIT_CANDIDATES
            }
            OpenGather::CoverageUnion => {
                // `union` also carries every holder an earlier round admitted.
                union.add(&candidate);
                candidates.push(candidate);
                // With no proven size this stays false and the round drains
                // to the open-fanout ceiling.
                union.spans()
            }
        };
        if done {
            break;
        }
    }
    // Drop any open still pending: the loop has enough (or the set is drained). Their
    // reputation / negative-cache side effects simply do not run for peers we never
    // needed, and the upstream sees each such stream end unanswered.
    drop(opens);
    if sent_any {
        deps.metrics
            .open_collection_latency(collection_started.elapsed());
    }
    let mut resolved = selected;
    resolved.extend(skipped);
    resolved
}

/// Read one discovery open's path RTT as evidence about the peer's region
/// claim.
///
/// ADR 030 canonical latency-vs-claim penalty: a peer that self-attests THIS
/// node's own region yet answers slower than the latency ceiling is spoofing
/// its region. A local-only signal — folded straight into the local EWMA — so
/// it self-corrects as fast as we open and needs no new protocol surface. An
/// RTT with no direct path behind it (`direct == false`) can be the relay
/// detour. It still counts as evidence, because the peer controls whether a
/// direct path forms; the logs carry `direct` so an operator can tell a relay
/// reading from a direct one.
fn score_open_latency(deps: &NodeOriginDeps, pk: PublicKey, region: &str, rtt: u32, direct: bool) {
    if !direct {
        debug!(
            peer = %pk,
            rtt_ms = rtt,
            "node-origin: open RTT has no direct path behind it; ranking on the relay path's RTT"
        );
    }
    if region_latency_penalty_applies(deps.config.own_region.as_deref(), region, rtt) {
        // Log with the disambiguating context (the metric alone cannot tell a
        // spoofer from a mis-set local `identity.region`): peer, both regions,
        // and the observed latency vs ceiling.
        debug!(
            peer = %pk,
            own_region = deps.config.own_region.as_deref().unwrap_or(""),
            claimed_region = %region,
            rtt_ms = rtt,
            direct,
            ceiling_ms = REGION_LATENCY_MAX_MS,
            "node-origin: same-region claim contradicted by open latency; \
             applying ADR 030 latency penalty"
        );
        deps.metrics.node_region_latency_penalty();
        record_outcome(deps, pk, &Outcome::RegionLatencyMismatch);
    }
}

/// `rank_candidates` reduced to the best-first `Candidate` list both pull paths
/// consume. Shared by the cold path and the candidate-cache-hit path so a change
/// to what "ranked" means cannot apply to one and not the other.
fn rank(candidates: Vec<Candidate>) -> Vec<Candidate> {
    rank_candidates(candidates)
        .into_iter()
        .map(|r| r.candidate)
        .collect()
}

/// `candidates`, in answer order, as the order a pull takes them: the first
/// that `served` accepts (an answer whose stream the pull pays on at once)
/// leads, and the ADR 001 selection score orders the rest, which wait for
/// the lane ([`rank`]). With no served answer, the score orders them all.
pub(super) fn lead_then_rank(
    mut candidates: Vec<Candidate>,
    served: impl Fn(&Candidate) -> bool,
) -> Vec<Candidate> {
    let Some(lead) = candidates.iter().position(served) else {
        return rank(candidates);
    };
    let lead = candidates.remove(lead);
    std::iter::once(lead).chain(rank(candidates)).collect()
}

/// One discovery open of `spec` on `pk`, its answer's `operator_sig` recovering to
/// the peer's operator address `provider_addr`, the whole open under
/// [`OPEN_CEILING`]. A span the peer cannot serve as asked — past the blob's
/// end, or refused `Declined` — is asked once more as the whole blob, so a
/// holder of a shorter blob still answers as one. `None` when the ceiling
/// elapsed.
async fn discovery_answer(
    deps: &NodeOriginDeps,
    pk: PublicKey,
    provider_addr: Address,
    hash_bytes: [u8; 32],
    spec: &OpenSpec,
) -> Option<anyhow::Result<decdn_client::OpenedStream>> {
    let target = EndpointAddr::new(pk);
    let open = |span: (u64, u64)| {
        decdn_client::discovery_open(
            &deps.connections,
            &target,
            provider_addr,
            &spec.ctx,
            &deps.stream_domain,
            hash_bytes,
            spec.namespace_id,
            span,
            // A miss answers at once: discovery asks who holds the blob, and
            // starts no upstream work on any peer.
            false,
            OPEN_TIMEOUT,
        )
    };
    tokio::time::timeout(OPEN_CEILING, async {
        let first = open(spec.span).await;
        let declined = |opened: &decdn_client::OpenedStream| {
            !opened.served() && opened.ext().error() == Some(&StreamError::Declined)
        };
        let ask_whole = spec.span != (0, 0)
            && match &first {
                Ok(opened) => declined(opened),
                Err(err) => decdn_client::is_range_past_end(err),
            };
        if ask_whole {
            if let Ok(opened) = first {
                opened.cancel();
            }
            return open((0, 0)).await;
        }
        first
    })
    .await
    .ok()
}

/// What one discovery open admitted.
enum Opened {
    /// A holder, and its stream when it served the span.
    Holder(Candidate, Option<Box<decdn_client::OpenedStream>>),
    /// An assigned origin that holds nothing yet: a cold pull-through target.
    Cold(Candidate),
}

/// Open one provider for discovery: a voucher-less `cdn/client/v1` stream of
/// `spec` that asks no upstream work of it. Returns a ranked-ready
/// [`Candidate`], with the open's stream when it served the span, iff the peer
/// answers as a holder: a served answer, which proves the blob size, or a
/// `NotFound` that names the blocks the peer holds (a partial holder, with no
/// stream and no proven size). Otherwise the [`OpenDrop`] that says why not.
///
/// The answer's signed `rate_per_mb` is the candidate's quote, and a quote
/// above `max_rate_per_mb` excludes it. Its RTT is the connection's path RTT,
/// never the time to the answer.
///
/// Side effects: a failed open scores the provider [`Outcome::Unreachable`],
/// except an open the provider shed with `APP_ERR_RATE_LIMITED`, which
/// suppresses the pair for [`REFUSAL_SUPPRESSION_TTL`] and scores nothing
/// (#1986), an open the provider refused with `APP_ERR_TIMESTAMP_SKEW`, which
/// suppresses the pair the same way, scores nothing and warns about the clock
/// (throttled), and an open past its ceiling, which scores nothing because the
/// ceiling also covers this node's own wait for a discovery slot; a same-region
/// claim answered slower than [`REGION_LATENCY_MAX_MS`] scores
/// [`Outcome::RegionLatencyMismatch`] (ADR 030); a reachable peer that holds no
/// block is recorded in the negative cache, unless it is an `assigned_origin`
/// that answered `NotFound`: that answer means it needs a fill, not that the
/// blob is absent, so it is returned as [`Opened::Cold`] instead. A peer whose
/// `payment_pools` hint does not route it to the buyer pool is dropped as
/// [`OpenDrop::PoolNotAccepted`].
// Straight-line open → classify → build; the tracing macros and the sequential
// drop conditions inflate the cognitive-complexity metric past the threshold
// (same inflation noted in `chain_staker_set`), and splitting the classification
// further would obscure the flow rather than clarify it.
#[allow(clippy::cognitive_complexity, clippy::too_many_lines)]
async fn open_candidate(
    deps: &NodeOriginDeps,
    peer: DhtNodeId,
    hash_bytes: [u8; 32],
    spec: &OpenSpec,
    assigned_origin: bool,
) -> Result<Opened, OpenDrop> {
    let Ok(pk) = PublicKey::from_bytes(peer.as_bytes()) else {
        // A staker-filtered routing entry should always decode; a failure
        // implies upstream state corruption — skip rather than panic.
        return Err(OpenDrop::NoAddress);
    };
    // The answer's `operator_sig` must recover to the peer's registered operator
    // address (ADR 005 § Signer binding). Selection reads the answer's
    // quote and then PAYS the winner, so an unrecovered signature would let a
    // node win on a rate it never committed to.
    let Some(provider_addr) = deps.addr_resolver.address_of(&peer) else {
        debug!("node-origin: discovered peer has no resolvable operator address; skipping");
        return Err(OpenDrop::NoAddress);
    };
    let Some(answer) = discovery_answer(deps, pk, provider_addr, hash_bytes, spec).await else {
        debug!(
            peer = %pk,
            ceiling = ?OPEN_CEILING,
            "node-origin: discovery open passed its ceiling; dropping it unscored"
        );
        return Err(OpenDrop::Unreachable);
    };
    let opened = match answer {
        Ok(opened) => opened,
        Err(err) => {
            // A `0x10` shed is the peer ANSWERING — "not now" — not the peer being
            // unreachable (#1986). It gets what a handler-level `NotFound` refusal
            // gets in `classify_refusal`: the pair is suppressed for the short TTL so
            // a retry burst stops re-spending an open slot on it, and no reputation
            // outcome is recorded.
            if err.downcast_ref::<UpstreamRateLimited>().is_some() {
                debug!(error = %err, "node-origin: discovery open shed by the upstream's rate limiter; suppressing briefly, not scoring");
                deps.metrics.node_upstream_rate_limited();
                deps.negative_cache.record_failure_with_ttl(
                    peer,
                    DhtHash::from_bytes(hash_bytes),
                    REFUSAL_SUPPRESSION_TTL,
                );
                return Err(OpenDrop::RateLimited);
            }
            // A `0x04` refusal is the peer answering too: it refused this node's
            // timestamp. The usual cause is this node's clock, which makes every
            // honest upstream refuse alike, so scoring it `Unreachable` would tar
            // every candidate on the strength of a local fault. Suppressed like a
            // shed, so a peer that sends the code at will cannot keep a slot.
            if err.downcast_ref::<UpstreamTimestampRejected>().is_some() {
                record_upstream_timestamp_rejected(
                    &deps.metrics,
                    &deps.negative_cache,
                    pk,
                    hash_bytes,
                    "open",
                    &err,
                );
                return Err(OpenDrop::TimestampRejected);
            }
            // An answer that does not verify (shape, echoed fields, `operator_sig`
            // recovery, size proof, coverage) is requester-local policy, never an
            // attributable fault: dropped without a reputation event, because a
            // signature that does not recover attributes nothing to anyone (ADR 008).
            if err
                .downcast_ref::<decdn_client::UnverifiedAnswer>()
                .is_some()
            {
                debug!(error = %format_args!("{err:#}"), "node-origin: dropping an unverifiable discovery answer");
                return Err(OpenDrop::Unverifiable);
            }
            // A failed open is a reachability signal: the upstream could not be
            // reached for this interaction (ADR 008 §Local Score).
            debug!(
                peer = %pk,
                %provider_addr,
                error = %format_args!("{err:#}"),
                "node-origin: discovery open failed; scoring provider unreachable"
            );
            record_outcome(deps, pk, &Outcome::Unreachable);
            return Err(OpenDrop::Unreachable);
        }
    };
    // The open names the buyer's pool. A peer that does not route to it
    // refuses that pool as `Declined` and says nothing about the blob, so it
    // is dropped before its answer reads as a miss (ADR 005 § Payment pool
    // routing).
    if opened.declines_pool() || !deps.buyer_pool.pays(opened.ext().payment_pools.as_deref()) {
        opened.cancel();
        return Err(OpenDrop::PoolNotAccepted);
    }
    let served = opened.served();
    // A served answer must carry a valid origin attestation, or this node
    // could not serve what it pulls (ADR 022 § Origin Attestation). Dropped
    // before it is ranked, so no pull ever pays for it. Not a reputation
    // event: the attestation's validity is this node's own reading of the
    // seat set.
    if served
        && !deps
            .attestations
            .keep_offered(hash_bytes, opened.ext().origin_attestation.as_ref())
    {
        opened.cancel();
        debug!(peer = %pk, "node-origin: discovered holder served without a valid origin attestation; dropping it");
        return Err(OpenDrop::Unattested);
    }
    let holds_nothing = !served && opened.coverage().is_empty();
    let error = opened.ext().error().cloned();
    // An assigned origin's `NotFound` says it has not filled the blob yet: its
    // backend holds it, and a pull-through open fills it. A cold target.
    let cold = holds_nothing && assigned_origin && error == Some(StreamError::NotFound);
    if holds_nothing && !cold {
        // Reachable but holds no block. A `NotFound` is the peer having just
        // looked, so it suppresses the pair for the cache-wide TTL; so does a
        // `Declined`, which says "stop asking". Not a reputation event: no
        // delivery was attempted. Any other refusal is about this node's own
        // funding and suppresses nothing.
        opened.cancel();
        if matches!(error, Some(StreamError::NotFound | StreamError::Declined)) {
            deps.negative_cache
                .record_failure(peer, DhtHash::from_bytes(hash_bytes));
        }
        return Err(OpenDrop::Absent);
    }
    let rate_per_mb = opened.rate_per_mb();
    let max_rate = deps.config.max_rate_per_mb;
    if max_rate > 0 && rate_per_mb > max_rate {
        // Above this node's configured ceiling, so no pull to it could pay. The
        // quote is durable for this (peer, hash) — asking again gets the same
        // rate — so the pair is suppressed briefly, as a pull's `RateCeiling`
        // is. Reputation-neutral: the ceiling is our policy.
        opened.cancel();
        deps.metrics.node_pull_rate_above_ceiling();
        deps.negative_cache.record_failure_with_ttl(
            peer,
            DhtHash::from_bytes(hash_bytes),
            REFUSAL_SUPPRESSION_TTL,
        );
        debug!(%provider_addr, rate_per_mb, max_rate, "node-origin: discovered holder quotes above max_rate_per_mb; excluding it");
        return Err(OpenDrop::OverCeiling);
    }
    let Some((rtt_ms, direct)) = opened.rtt() else {
        // The connection closed before its path RTT could be read: there is
        // no path to rank, and nothing to pull on.
        opened.cancel();
        debug!(peer = %pk, "node-origin: discovered holder has no open path; dropping it unscored");
        return Err(OpenDrop::Unreachable);
    };
    let rtt = ms_to_u32(rtt_ms);
    // Peer's self-attested region (ADR 030), resolved from the on-chain
    // `CapacityBond` registry projection; empty when the registry has no
    // region hint for this peer.
    let region = crate::dht::capacity_bond_registry::region_of(
        &deps.registry_regions,
        DhtNodeId::from_bytes(*peer.as_bytes()),
    )
    .unwrap_or_default();
    score_open_latency(deps, pk, &region, rtt, direct);
    let candidate = Candidate {
        node_id: *peer.as_bytes(),
        rate_per_mb,
        rtt_ms: rtt,
        reputation: peer_reputation(deps, pk),
        // Drives the geo-diversity tie-break tier (selection.rs) and the
        // latency-vs-claim penalty in `score_open_latency`.
        region,
        // No on-chain stake lookup is wired yet (#1470 / ADR 019). `0` is a
        // placeholder here, not an observation — which is exactly why tier 2 is
        // a uniform no-op until the lookup lands. When it does, a failed read
        // must be resolved here (retry, or drop the candidate) rather than
        // passed through as `0`; see `Candidate::stake`.
        stake: 0,
        // The fresh, open-confirmed coverage (#1506) — never the stale DHT
        // hint `discover` drops. The open verified it against the signed `ok`:
        // a served answer covers the span, and a partial holder's refusal names
        // blocks that do not.
        coverage: opened.coverage().clone(),
        // The blob size a served answer proved. The coverage-union gather
        // (#1506) reads it to know how many discovery blocks the union must
        // span, and the pull leg cuts its first upstream open from it. A
        // refusal proves no size.
        total_bytes_hint: opened.proven_size().map(decdn_client::ProvenSize::get),
    };
    if served {
        Ok(Opened::Holder(candidate, Some(Box::new(opened))))
    } else if cold {
        // Not negative-cached: the next miss asks it again.
        opened.cancel();
        Ok(Opened::Cold(candidate))
    } else {
        // A partial holder: its blocks are in hand, and its pull opens its own
        // ranges asking it to fill what it lacks.
        opened.cancel();
        Ok(Opened::Holder(candidate, None))
    }
}

/// Rebuild ranked [`Candidate`]s from a candidate-cache hit (ADR 001 §Candidate
/// cache).
///
/// `None` means "no usable cached candidate", covering three cases the caller has
/// no reason to distinguish: no entry, an expired entry, and an entry whose every
/// provider is currently suppressed. All three cost a fresh lookup and discovery
/// and all three count as `candidate_cache_miss` — a hit that saves no network
/// work is not a hit in any sense a dashboard cares about. The ranged pull leg
/// treats a returned list whose coverage does not span the blob the same way
/// (#2195): it cannot complete the ranged assembly, so it costs the same fresh
/// lookup.
///
/// The cache stores the ADR triple plus the answer's unsigned `Coverage` and
/// proven size. `reputation` and `region` are rebuilt here, FRESH, and the
/// result re-ranked. That is what ADR 001's "goes straight to selection" means:
/// skip discovery — not skip the selection algorithm. Caching a `Candidate`
/// whole would have been less code and would have frozen `reputation` for the
/// TTL, letting a node that failed three pulls in the meantime keep the rank it
/// earned before them; the fields we decline to cache are the ones that MOVE.
async fn cached_candidates(deps: &NodeOriginDeps, target: DhtHash) -> Option<Vec<Candidate>> {
    let providers = deps.candidate_cache.get(&target)?;
    let now_secs = crate::payment_settlement::unix_now();
    let mut candidates = Vec::with_capacity(providers.len());
    for provider in providers {
        // An entry can be stale INSIDE its own TTL, so the same two filters
        // `open_round` applies are applied here — this is the other
        // chokepoint every candidate passes through. A pull-time refusal recorded
        // a negative for this exact (peer, hash) seconds ago
        // (`classify_pull_failure`), and a wedged provider is out of ranking for ANY hash.
        if deps
            .negative_cache
            .contains_active(&provider.node_id, &target)
            || deps.provider_is_wedged(&provider.node_id, now_secs)
        {
            continue;
        }
        // ADR 001 §Candidate cache: "verify the selected node_id is still active in
        // the local registry cache" before opening `cdn/client/v1`. The cold path
        // applies this inside `find_providers` (`filter_active_stakers`); the hit
        // path bypasses `find_providers`, so re-apply it here. `addr_resolver` is
        // NOT this guard — the address binding survives ejection and unbonding
        // (only deregistration clears it), which would otherwise let a node ejected inside the
        // TTL win a paid pull the cold path denies (#1223).
        //
        // NOTE: an origin from a populated `StaticOriginDirectory` (tests) that is
        // not a staker is skipped here and falls through to the cold path, where
        // that unfiltered fallback re-serves it — such directories get correctness,
        // not hit acceleration. Production directories are chain-backed and
        // staker-filtered, so their origins are stakers and this check is complete.
        if !deps.staker_set.is_active(&provider.node_id) {
            continue;
        }
        let Ok(pk) = PublicKey::from_bytes(provider.node_id.as_bytes()) else {
            // Matches `open_candidate`: a key that does not decode implies
            // upstream state corruption — skip rather than panic.
            continue;
        };
        let region =
            crate::dht::capacity_bond_registry::region_of(&deps.registry_regions, provider.node_id)
                .unwrap_or_default();
        // Deliberately NOT re-running the ADR 030 region-latency penalty here,
        // unlike `open_candidate`. That penalty reads an open's `rtt` as EVIDENCE
        // against a self-attested region claim, and we already scored this rtt
        // once — at open time, when it was evidence. A cache hit performs no
        // open and produces no new evidence, so re-recording would charge one
        // open's latency to the peer again on every hit inside the TTL: an EWMA
        // beaten down by a single stale sample replayed as many times as the
        // blob happens to be requested. Popularity is not guilt.
        candidates.push(Candidate {
            node_id: *provider.node_id.as_bytes(),
            rate_per_mb: provider.rate_per_mb,
            rtt_ms: provider.rtt_ms,
            reputation: peer_reputation(deps, pk),
            region,
            // See `open_candidate` above: `0` is a placeholder, not a lookup.
            stake: 0,
            // The answer's UNSIGNED coverage, stored in the cache entry alongside
            // the ADR 001 triple (#1506). At most one TTL old, so a cache-hit
            // candidate is range-planned against a real holder's blocks rather
            // than reading as covering nothing. This is not the evidence-retention
            // the cache's module doc forbids — coverage is outside the
            // `operator_sig` set, so it attributes nothing to anyone.
            coverage: provider.coverage.clone(),
            total_bytes_hint: provider.total_bytes_hint,
        });
    }
    if candidates.is_empty() {
        return None;
    }
    Some(rank(candidates))
}

/// What one walk of a ranked candidate list consumed and produced.
///
/// The `attempts` count is the load-bearing half (#1165). [`MAX_PROVIDER_ATTEMPTS`]
/// is a budget for the whole FETCH, not for each list, and a fetch that hits the
/// candidate cache walks two lists: the cached providers, then — if they all fail — a
/// freshly discovered one. Handing each list its own [`MAX_PROVIDER_ATTEMPTS`]
/// would double the worst case to six sequential pulls, silently blowing through
/// [`crate::selection::outer_pull_deadline`], which budgets for exactly three
/// (`(open + pull + stall) × MAX_PROVIDER_ATTEMPTS + slack`, 172s at defaults).
/// The deadline is enforced OUTSIDE this path, so nothing would fail loudly: the
/// fetch would just be killed mid-pull by a timeout sized for a world it no
/// longer lived in — the #859 starvation that formula exists to prevent.
///
/// So the caller carries a remaining-attempts budget across both phases and this
/// reports what was spent.
///
/// Generic over the payload so both walkers share it: [`try_pull`] returns
/// `PullOutcome<Bytes>` (the buffered blob) and the pull leg's candidate walk
/// returns the opened leg. A plain type parameter — no future is generic here,
/// only the value a successful walk hands back.
struct PullOutcome<T> {
    /// The delivered payload, or why the walk produced none.
    payload: Result<T, PullMiss>,
    /// Candidates actually TRIED — i.e. per-candidate attempts, whether or
    /// not they delivered. Never exceeds the `budget` passed in.
    attempts: usize,
    /// The tried candidates that refused this node's funding
    /// ([`PullMiss::Unfunded`]): the ones a funding recovery step asks again.
    unfunded: Vec<Candidate>,
    /// Why the last attempt failed, as the pull-leg trail names it (#2366).
    /// `None` when no attempt ran, or on a walk that does not record it.
    last_fault: Option<&'static str>,
}

/// Why an attempt — one candidate, or a whole walk of them — produced no payload
/// (#1560).
///
/// The only distinction the callers need is whether the failure was OURS, because
/// that is what decides the answer this node signs to its own client. Collapsing
/// every non-hit onto a clean `NotFound` — no providers, all refused, all stalled,
/// and a LOCAL fault alike — makes a false statement about the content in the last
/// case: the blob may well exist and be perfectly reachable; it is
/// this node that cannot sign a voucher for it. A broken node answers `Declined`
/// rather than launder its own defect into a signed claim about content.
///
/// Deliberately NOT a per-verdict taxonomy. The crate-private `PullVerdict`
/// already carries the full one, and it answers a different question ("what does
/// this failure say about the PEER?"); this answers "what may we tell the
/// client?". Only its `OurLocalFault` arm changes that answer: a wedged lane to
/// ONE provider is not node-wide degradation, and it already has its
/// own remedy (keep the row, suppress the provider).
///
/// `#[must_use]`: a classifier's verdict dropped rather than propagated silently
/// reintroduces the #1560 mis-attribution at that call site — this node's own
/// fault signed to a client as an absent blob. Dropping a `PullVerdict` is
/// legitimate at the two
/// mid-stream sites (the answer is already on the wire) and they say so with `let _ =`,
/// which satisfies this attribute; dropping a `PullMiss` never is.
#[must_use]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PullMiss {
    /// Nothing about the failure blames this node — the honest empty answer, and
    /// the one a wire `NotFound` is true of.
    Clean,
    /// The attempt failed on a fault in THIS node: a broken signer, a bad
    /// encode/range, an unusable deadline config, an upstream that could not
    /// VERIFY a signature we produced, or a cache store that could not take the
    /// bytes. Says nothing about whether the content exists.
    LocalFault,
    /// Candidates existed but every one quoted above the serve-economics buy
    /// ceiling; the node declined an unprofitable relay. Wire-identical to
    /// [`Self::Clean`].
    BelowMargin,
    /// This node's own wallet cannot fund a buyer pool, so it can pay no
    /// provider and the fill ends "funding needed". The funding problem is this
    /// node's, not the requester's, so it is wire-identical to [`Self::Clean`]
    /// (ADR 005 §Open-time refusal classes).
    FundingNeeded,
    /// The candidate refused this node's funding: an `Unfunded` refusal, a
    /// funding voucher rejection, or this node's pool short of the next
    /// voucher. The refusal scopes to that candidate; a walk that delivers
    /// nothing runs its funding recovery step for such candidates (ADR 003
    /// § Funding recovery). Wire-identical to [`Self::Clean`].
    Unfunded,
}

impl PullMiss {
    /// The `outcome` value an `upstream_stream` span records for this miss, and
    /// the `cause` a serve-miss refusal's log line records.
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Clean => "clean_miss",
            Self::LocalFault => "local_fault",
            Self::BelowMargin => "below_margin",
            Self::FundingNeeded => "funding_needed",
            Self::Unfunded => "unfunded",
        }
    }

    /// Which miss a classified failure is.
    ///
    /// Exhaustive on purpose, like [`classify_refusal`] and [`voucher_verdict`]: a
    /// new [`PullVerdict`] must DECIDE whether it is honest enough to sign a
    /// `NotFound` over, rather than inheriting [`Self::Clean`] by falling into a
    /// catch-all — which is exactly how the local-fault case went unnoticed.
    // `match_same_arms`: the `Refused(OurFault)` arm reaches `Clean` like the block above it,
    // but for an unrelated reason — node-wide-but-not-broken, rather than not-about-this-node.
    // Merging them would erase the only rationale that makes a future variant's arm
    // decidable, which is the same trade `classify_refusal` makes for the same reason.
    #[allow(clippy::match_same_arms)]
    const fn for_verdict(verdict: PullVerdict) -> Self {
        match verdict {
            PullVerdict::OurLocalFault => Self::LocalFault,
            // Every other verdict is either about the peer (`Refused` of the first three
            // kinds, `Stalled`, `RateLimited`, `Corruption`, `Unreachable`), about OUR
            // configuration of what we will accept from it (`Oversize`, `RateCeiling`,
            // `OurDeadline`), or about one lane to one provider (the two voucher arms).
            // `TimestampRejected` is usually this node's clock, but a wrong clock does not
            // make a `NotFound` false: it says nothing about the content.
            // None of them is evidence that THIS node is broken for every client and
            // every blob, so none earns a `Declined`: a node with one wedged lane
            // is still a healthy node that simply cannot serve this blob right now.
            PullVerdict::Oversize
            | PullVerdict::RateCeiling
            | PullVerdict::OurDeadline
            | PullVerdict::Stalled
            | PullVerdict::RateLimited
            | PullVerdict::TimestampRejected
            | PullVerdict::OurDeadLane(_)
            | PullVerdict::OurVoucherRetryable(_)
            | PullVerdict::Refused(RefusalVerdict::DurableMiss | RefusalVerdict::Transient)
            | PullVerdict::Corruption
            | PullVerdict::LegNoProgress
            | PullVerdict::Unreachable => Self::Clean,
            // A defensive backstop: `pull_verdict` unwraps a `VoucherRejected` to
            // `voucher_verdict` first, so this arm is not reached in practice. A
            // rejected voucher is about one lane, not this node.
            PullVerdict::Refused(RefusalVerdict::OurFault) => Self::Clean,
        }
    }

    /// Fold another attempt's miss into this one: a local fault LATCHES, and an
    /// economics refusal outranks a clean miss.
    ///
    /// A walk reports a local fault if ANY of its attempts hit one, mirroring the
    /// serve path's `fault_seen` latch — a later candidate's clean miss must not
    /// overwrite an earlier fault of ours, or the walk reports a degraded node as a
    /// merely-empty one. The fold runs on every failure, but its result only ever
    /// DECIDES anything when nothing delivered: a candidate that faults locally
    /// followed by one that succeeds is a plain success, and the walk returns the
    /// payload without consulting the latch at all.
    ///
    /// Below a local fault, a [`Self::BelowMargin`] outranks a [`Self::Clean`] the
    /// same way, for the same reason at one rung down: it preserves the "an
    /// economics refusal happened somewhere in this walk" signal so the buy loop
    /// can tell a below-margin miss apart from a genuinely empty one, rather than
    /// letting a later candidate's honest miss erase the fact that an earlier one
    /// quoted above this node's buy ceiling. A [`Self::FundingNeeded`] sits
    /// between the two: every attempt hits the same wallet, so it names the walk
    /// whatever an attempt's quote was. An [`Self::Unfunded`] candidate ranks
    /// just below it: the walk's funding recovery step decides whether it
    /// becomes funding needed.
    const fn or(self, other: Self) -> Self {
        match (self, other) {
            (Self::LocalFault, _) | (_, Self::LocalFault) => Self::LocalFault,
            (Self::FundingNeeded, _) | (_, Self::FundingNeeded) => Self::FundingNeeded,
            (Self::Unfunded, _) | (_, Self::Unfunded) => Self::Unfunded,
            (Self::BelowMargin, _) | (_, Self::BelowMargin) => Self::BelowMargin,
            (Self::Clean, Self::Clean) => Self::Clean,
        }
    }

    /// Whether this miss is a fault in this node.
    pub const fn is_local_fault(self) -> bool {
        matches!(self, Self::LocalFault)
    }
}

/// The ADR 041 buy-side economic decision for one ranked candidate.
enum EconGate {
    /// The candidate's quote is above this node's buy ceiling: skip it. The walk
    /// records the skip as a [`PullMiss::BelowMargin`], so an exhausted walk whose
    /// only failures were economic answers `NotFound` — distinct from a clean
    /// no-provider miss for observability, identical on the wire.
    Skip,
    /// The candidate is buyable. `rate_ceiling` is the per-MB ceiling to enforce
    /// on the stream (the lower of the static `max_rate_per_mb` and — under the
    /// `margin` policy — the economic buy cap, so a stream quote above the cap is
    /// refused before paying). `speculative` is true when
    /// the quote sits above the amortized profit-guaranteed floor: a successful pull
    /// then debits the source's warming allowance by the full buy cost.
    Allow {
        rate_ceiling: u64,
        speculative: bool,
    },
}

/// Whether `candidate` is a holder the walk can use: its answer served the
/// span (it proved the size), and its quote is within this node's buy cap for
/// the hash's `heat` — the decision [`economic_ceiling`] makes, with none of its
/// metrics or logs.
pub(super) fn usable_holder(deps: &NodeOriginDeps, heat: u32, candidate: &Candidate) -> bool {
    if candidate.total_bytes_hint.is_none() {
        return false;
    }
    let source = crate::warming_allowance::SourceId::from(candidate.node_id);
    let ctx = crate::serve_economics::ServeEconomicsCtx {
        sell_rate_per_mb: deps.config.sell_rate_base,
        operator_bps: deps.config.operator_shares.bps(),
        heat_estimate: heat,
        warming_available: deps.config.warming.available(source),
    };
    deps.config
        .serve_economics
        .max_buy_per_mb(&ctx)
        .is_none_or(|max_buy| candidate.rate_per_mb <= max_buy)
}

/// The ADR 041 buy ceiling for one candidate: derive this node's sell rate and the
/// policy's two-regime buy cap, fold the cap into the effective stream ceiling, and
/// decide whether to buy at all.
///
/// `source` is the candidate's node id — the warming-allowance key. `heat` is the
/// ADR 040 frequency estimate for the hash, computed once per miss. `candidate_rate`
/// is the per-MB rate the candidate signed on its discovery open's answer.
///
/// With `OffPolicy` (no economic gate) the only bound is the static
/// `max_rate_per_mb`, and no allowance is touched (never speculative). Under
/// `MarginPolicy` the cap is `max(sell, amortized)` while the source has warming
/// allowance, else the amortized floor; a quote above the cap is refused, and a
/// quote merely above the amortized floor is allowed but flagged speculative.
fn economic_ceiling(
    deps: &NodeOriginDeps,
    source: crate::warming_allowance::SourceId,
    heat: u32,
    candidate_rate: u64,
) -> EconGate {
    let sell = deps.config.sell_rate_base;
    let operator_bps = deps.config.operator_shares.bps();
    let warm = deps.config.warming.available(source);
    // A short, stable identifier for the upstream source, computed only in the
    // cold telemetry branches below (not on every candidate).
    let source_hex = || -> String {
        use std::fmt::Write as _;
        source
            .as_bytes()
            .iter()
            .take(8)
            .fold(String::with_capacity(16), |mut acc, b| {
                let _ = write!(acc, "{b:02x}");
                acc
            })
    };
    // A spent per-source allowance downgrades this source from the market-price
    // (warming) ceiling to the amortized floor. Count it only when warming is
    // configured, so a node that runs warming off does not report every source
    // as griefed down.
    if !warm && deps.config.warming.enabled() {
        deps.metrics.warming_speculative_blocked();
        debug!(
            source = %source_hex(),
            "node-origin: warming allowance spent for source; buying at amortized floor only"
        );
    }
    let mk = |warming_available| crate::serve_economics::ServeEconomicsCtx {
        sell_rate_per_mb: sell,
        operator_bps,
        heat_estimate: heat,
        warming_available,
    };
    // `ceiling` is the actual buy cap under the live warming regime; `amortized_floor`
    // is the profit-guaranteed price (the spent-allowance regime). A buy above the
    // floor is speculative and debits the source's allowance on success.
    let ceiling = deps.config.serve_economics.max_buy_per_mb(&mk(warm));
    let amortized_floor = deps.config.serve_economics.max_buy_per_mb(&mk(false));
    match ceiling {
        // No economic gate: only the static ceiling applies, no allowance interaction.
        None => EconGate::Allow {
            rate_ceiling: deps.config.max_rate_per_mb,
            speculative: false,
        },
        Some(max_buy) if candidate_rate > max_buy => {
            let regime = if warm {
                crate::metrics::ServeEconomicsRegime::Warming
            } else {
                crate::metrics::ServeEconomicsRegime::Amortized
            };
            deps.metrics.serve_economics_refused(regime);
            debug!(
                source = %source_hex(),
                candidate_rate,
                max_buy,
                ?regime,
                heat,
                "node-origin: candidate rate above serve-economics ceiling; declining relay"
            );
            EconGate::Skip
        }
        Some(max_buy) => {
            // Fold `max_buy` into the pull-commit ceiling, so a later stream that
            // quotes above the cap is refused before paying.
            let speculative = candidate_rate > amortized_floor.unwrap_or(candidate_rate);
            EconGate::Allow {
                rate_ceiling: lower_rate_ceiling(deps.config.max_rate_per_mb, max_buy),
                speculative,
            }
        }
    }
}

/// Bytes to whole MB (round up), the unit the warming allowance accounts in.
const fn mb_of(bytes: u64) -> u64 {
    bytes.div_ceil(decdn_protocol::MB_BYTES)
}

/// The ADR 040 frequency estimate for `hash_bytes` — the `margin` policy's heat
/// input. `0` (cold) when no estimator is wired.
fn heat_of(deps: &NodeOriginDeps, hash_bytes: [u8; 32]) -> u32 {
    deps.config
        .frequency_estimator
        .as_ref()
        .map_or(0, |e| e.estimate(Hash::from(hash_bytes)))
}

/// Walk the ranked candidates (best-first), pinning a lane and pulling from
/// each until one delivers, bounded by `budget` remaining attempts. Records a
/// reputation outcome for every candidate that reaches the wire;
/// candidates skipped earlier for an unresolvable operator address or a local
/// pool-open failure are intentionally not scored (neither is the provider's
/// fault). `budget` is the fetch-wide [`MAX_PROVIDER_ATTEMPTS`] remainder rather
/// than the constant itself (see [`PullOutcome`]). Every verified byte counts
/// toward the fill's funding recovery `gate`.
///
/// The first candidate the walk tries adopts its discovery stream from
/// `streams` as its pull's first leg, when it has one. Every other stream is
/// cancelled before that pull starts: a whole-blob pull can run long, and an
/// upstream holds an unpaid stream's blob pinned until the stream ends. A later
/// candidate opens its own stream.
async fn try_pull(
    deps_lock: &Arc<OnceLock<NodeOriginDeps>>,
    deps: &NodeOriginDeps,
    ranked: &[Candidate],
    hash_bytes: [u8; 32],
    budget: usize,
    gate: &Arc<RecoveryGate>,
    streams: &mut OpenStreams,
) -> PullOutcome<()> {
    let mut attempts = 0;
    let mut miss = PullMiss::Clean;
    let mut unfunded = Vec::new();
    for candidate in ranked.iter().take(budget) {
        attempts += 1;
        let stream = streams.take(&candidate.node_id);
        streams.cancel_all();
        match pull_from_candidate(deps_lock, deps, candidate, hash_bytes, gate, stream).await {
            Ok(()) => {
                return PullOutcome {
                    payload: Ok(()),
                    attempts,
                    unfunded,
                    last_fault: None,
                };
            }
            Err(failed) => {
                if failed == PullMiss::Unfunded {
                    unfunded.push(candidate.clone());
                }
                miss = miss.or(failed);
            }
        }
    }
    PullOutcome {
        payload: Err(miss),
        attempts,
        unfunded,
        last_fault: None,
    }
}

/// The end of a fill whose walks delivered nothing: when some candidates
/// refused this node's funding, run the fill's funding recovery step (ADR 003
/// § Funding recovery) and ask those candidates once more, else answer `miss`.
///
/// The first step of a fill is always allowed; a further step only after a
/// byte verified since the last one. A step that tops the pool up opens the
/// gate's settle window: a candidate that still refuses inside it holds a
/// pool read older than the new deposit, so the fill waits a
/// [`SETTLE_POLL_STEP`] and asks again instead of taking another step. A fill
/// that can take no step ends "funding needed" ([`PullMiss::FundingNeeded`]),
/// which still answers the client `NotFound`.
async fn recover_unfunded(
    deps_lock: &Arc<OnceLock<NodeOriginDeps>>,
    deps: &NodeOriginDeps,
    hash_bytes: [u8; 32],
    mut unfunded: Vec<Candidate>,
    mut miss: PullMiss,
    gate: &Arc<RecoveryGate>,
    mut seen: U256,
) -> Result<OriginFetch, OriginPullError> {
    while !unfunded.is_empty() {
        if gate.settling(tokio::time::Instant::now()) {
            tokio::time::sleep(SETTLE_POLL_STEP).await;
        } else {
            match node_step(gate, deps, seen, unfunded.len()).await {
                Ok(deposit) => seen = deposit,
                Err(end) => return miss_answer(miss.or(end)),
            }
        }
        let outcome = try_pull(
            deps_lock,
            deps,
            &unfunded,
            hash_bytes,
            unfunded.len(),
            gate,
            &mut OpenStreams::default(),
        )
        .await;
        match outcome.payload {
            Ok(()) => return Ok(OriginFetch::AlreadyAdmitted),
            Err(failed) => miss = miss.or(failed),
        }
        unfunded = outcome.unfunded;
    }
    miss_answer(miss)
}

/// The content bytes `store` holds of its `total_bytes` blob, or `None` when
/// the store cannot answer.
async fn held_bytes(store: &CacheStore, total_bytes: u64) -> Option<u64> {
    use decdn_client::RangedStore as _;
    let missing = store.missing_ranges(0, total_bytes).await.ok()?;
    let chunk = |n: bao_tree::ChunkNum| n.0.saturating_mul(1024).min(total_bytes);
    let mut bounds = missing.boundaries().iter().copied();
    let mut missing_bytes = 0u64;
    while let Some(start) = bounds.next() {
        let end = bounds.next().map_or(total_bytes, chunk);
        missing_bytes = missing_bytes.saturating_add(end.saturating_sub(chunk(start)));
    }
    Some(total_bytes.saturating_sub(missing_bytes))
}

/// Run one funding recovery step of a fill under `gate`, for `candidates`
/// candidates that refused this node's funding. `seen` is the deposit the fill
/// last saw. A pool row above it is a sibling fill's step: the gate takes it as
/// raised and runs no step of its own. `Ok` is the deposit the fill sees next;
/// `Err` names the fill's end: no step allowed or possible, or a step that
/// failed.
pub(super) async fn node_step(
    gate: &RecoveryGate,
    deps: &NodeOriginDeps,
    seen: U256,
    candidates: usize,
) -> Result<U256, PullMiss> {
    let funder = NodeFunder::new(Arc::clone(&deps.buyer), Arc::clone(&deps.metrics), seen);
    // The node's step sizes itself from its pool row, so the spend it is
    // handed is not read.
    let current = || deps.buyer.pool_deposit().unwrap_or(seen);
    // One fill runs its steps one after another, so it has seen every top-up
    // its gate took; a sibling fill's step reaches it through the pool row.
    let mut top_ups = gate.top_ups();
    match gate
        .step(&funder, seen, &mut top_ups, current, U256::ZERO)
        .await
    {
        Stepped::Raised(deposit) => Ok(deposit),
        Stepped::Replaced(replaced) => {
            info!(
                closed = %replaced.closed,
                opened = %replaced.opened,
                "node-origin: the buyer pool accepts no more funds; a new pool replaces it"
            );
            gate.start_next_pass();
            Ok(deps.buyer.pool_deposit().unwrap_or(seen))
        }
        end @ (Stepped::NoProgress | Stepped::Unavailable) => {
            info!(
                candidates,
                why = no_step_why(&end),
                "node-origin: no candidate serves at this node's funding; the fill ends funding \
                 needed"
            );
            Err(PullMiss::FundingNeeded)
        }
        Stepped::Failed(err) => {
            warn!(
                error = %sanitize_err_chain(&err),
                "node-origin: the funding recovery step failed"
            );
            Err(PullMiss::LocalFault)
        }
    }
}

/// Why a fill's funding recovery step let no candidate be asked again: the
/// progress rule allowed no step, or the step could not add funds (which the
/// funder counted as `node_pull_recovery_step_refused`).
const fn no_step_why(stepped: &Stepped) -> &'static str {
    if matches!(stepped, Stepped::NoProgress) {
        "no byte was verified since the last recovery step"
    } else {
        "the recovery step could not add funds"
    }
}

/// Attach this node's ADR 005 client identity binding to an upstream pull's
/// `PoolContext` (#1117). Signs over our OWN endpoint `NodeId` with the
/// lane's buyer key (`ctx.client_signer`) under the `CapacityBond` bind
/// domain, so the upstream can prove we sign for a known lane on the named pool and, on its own
/// cache miss, chain a further reactive origin pull (`pull_authorized`). A
/// signing failure drops the candidate rather than sending an unbound request
/// the upstream would refuse to chain — try the next provider instead.
///
/// Returns the error rather than swallowing it, so the caller can hand it to
/// [`classify_pull_failure`]. `sign_client_binding` marks it [`LocalPullFault`], and
/// that classification only means anything if the error actually reaches the classifier:
/// this signs with `ctx.client_signer` — the SAME key that signs vouchers — and runs
/// BEFORE the stream open on both pull paths. So a node with a broken buyer key fails
/// here, on every candidate, and never reaches the voucher-signing `LocalPullFault` deeper
/// in the paid-pull requester's voucher leg (`UpstreamPull::pay_one`). Swallowed here, `node_pull_local_fault` stayed at zero in
/// precisely the emergency its doc describes ("a node that cannot sign a voucher cannot
/// pay for anything"), and an operator alerting on it got a false all-clear.
fn bind_upstream_ctx(deps: &NodeOriginDeps, ctx: PoolContext) -> anyhow::Result<PoolContext> {
    let own_node_id = B256::from(*deps.endpoint.id().as_bytes());
    let binding = sign_client_binding(&ctx.client_signer, own_node_id, &deps.bind_domain)?;
    Ok(ctx.with_client_binding(binding))
}

/// The voucher ledger this pull must issue through: the LANE's, shared with every other
/// concurrent pull on it — never a fresh one per pull.
///
/// One call site per pull path, so neither can quietly go back to minting its own. Both did,
/// and the caller-owned-ledger entrypoints exist precisely
/// because that is broken: N concurrent pulls each seeded from `ctx.prior_*` all sign the
/// same next cumulative watermark and collide, the upstream accepts one and rejects the rest
/// as a regression. `ctx.prior_*` is only a SEED — it loses to a live ledger, which is at
/// least as far along as the row it was read from. See [`BuyerLedgers`].
fn lane_ledger(
    deps: &NodeOriginDeps,
    provider_addr: Address,
    ctx: &PoolContext,
) -> Arc<PoolLedger> {
    deps.ledgers.get_or_seed(
        decdn_incentive::LaneKey {
            pool_id: ctx.pool_id,
            signer: ctx.client_signer.address(),
            provider: provider_addr,
        },
        Cumulative {
            bytes: ctx.prior_bytes_delivered,
            amount: ctx.prior_amount,
        },
    )
}

/// Attempt a single paid pull from one candidate: resolve its operator address,
/// open or reuse the node's buyer pool and pin this candidate's lane, and stream the whole blob into `deps.engine` via
/// the gap-driven [`drive`] loop, recording the reputation outcome. On success
/// the blob is admitted and durable in the store — no whole-blob buffer is ever
/// held in RAM (#1682). Returns the [`PullMiss`] this failure is on a miss (try
/// the next candidate either way — a local fault latches, it does not abort the
/// walk, #1560).
///
/// Runs inside an `upstream_stream` span. Its `hash`, `pool_id`, `peer` and
/// `local_node_id` fields match the upstream's `serve_stream` span field for
/// field (with `peer` and `local_node_id` swapped), so one trace query joins
/// the two sides of the transfer across nodes. Each gap the pull opens is a
/// child `open_progressive_pull` span that adds the gap's `byte_offset` and
/// `byte_len`.
async fn pull_from_candidate(
    deps_lock: &Arc<OnceLock<NodeOriginDeps>>,
    deps: &NodeOriginDeps,
    candidate: &Candidate,
    hash_bytes: [u8; 32],
    gate: &Arc<RecoveryGate>,
    stream: HeldOpen,
) -> Result<(), PullMiss> {
    let span = tracing::info_span!(
        "upstream_stream",
        otel.kind = "client",
        direction = "outbound",
        peer = %DhtNodeId::from_bytes(candidate.node_id),
        local_node_id = %deps.endpoint.id(),
        hash = %DhtHash::from_bytes(hash_bytes),
        pool_id = tracing::field::Empty,
        outcome = tracing::field::Empty,
    );
    let opened = AtomicBool::new(false);
    let result = pull_from_candidate_in_span(
        deps_lock, deps, candidate, hash_bytes, &opened, gate, stream,
    )
    .instrument(span.clone())
    .await;
    // Only a candidate the pull opened a stream to has a stream outcome; one
    // skipped before that (no address, above the buy ceiling, a pool-open
    // failure) is not a failed stream.
    if opened.load(Ordering::Relaxed) {
        deps.metrics.outbound_stream_ended(result.is_ok());
    }
    span.record(
        "outcome",
        match result {
            Ok(()) => "filled",
            Err(miss) => miss.as_str(),
        },
    );
    result
}

/// The body of [`pull_from_candidate`], run inside its span.
// Sequential resolve → open → fetch → classify pipeline; the tracing macros and
// the success/failure classification inflate the cognitive-complexity + line
// metrics past threshold (same inflation noted in `chain_staker_set`). Splitting
// it would scatter a single linear flow across helpers.
#[allow(clippy::cognitive_complexity, clippy::too_many_lines)]
async fn pull_from_candidate_in_span(
    deps_lock: &Arc<OnceLock<NodeOriginDeps>>,
    deps: &NodeOriginDeps,
    candidate: &Candidate,
    hash_bytes: [u8; 32],
    opened: &AtomicBool,
    gate: &Arc<RecoveryGate>,
    mut stream: HeldOpen,
) -> Result<(), PullMiss> {
    let Ok(pk) = PublicKey::from_bytes(&candidate.node_id) else {
        return Err(PullMiss::Clean);
    };
    let Some(provider_addr) = deps
        .addr_resolver
        .address_of(&DhtNodeId::from_bytes(candidate.node_id))
    else {
        // No bonded address → we cannot safely open a lane to, or verify the
        // `operator_sig` of, this provider. Skip rather than guess.
        debug!("node-origin: candidate has no resolvable operator address; skipping");
        return Err(PullMiss::Clean);
    };
    // ADR 041 buy-side gate: refuse a candidate quoting above this node's buy ceiling
    // BEFORE opening or reusing the pool. A skip folds into the walk as `BelowMargin`.
    let heat = heat_of(deps, hash_bytes);
    // The lane's ceiling: the candidate's discovery quote, under the buy cap. A
    // later stream to it that quotes above is refused unpaid.
    let (rate_ceiling, speculative) =
        match economic_ceiling(deps, candidate.node_id.into(), heat, candidate.rate_per_mb) {
            EconGate::Allow {
                rate_ceiling,
                speculative,
            } => (
                RateCeiling::quoted(rate_ceiling, candidate.rate_per_mb),
                speculative,
            ),
            EconGate::Skip => return Err(PullMiss::BelowMargin),
        };
    let ctx = match deps
        .buyer
        // Same pool-open bound as the window path (#1143) — see there.
        .open_or_reuse_pool(provider_addr, crate::selection::POOL_OPEN_CALLER_BUDGET)
        .await
    {
        Ok(ctx) => ctx,
        Err(err) => {
            // A pool-open failure is OUR payment-side problem, not the
            // provider's fault — don't tar its reputation; just try the next.
            // Whether it is also a fault that must change our WIRE answer is a
            // per-reason question the classifier owns (#1560).
            return Err(record_pool_open_failure(deps, Some(provider_addr), &err));
        }
    };
    // #1117: bind the request so the upstream can chain a reactive pull.
    let ctx = match bind_upstream_ctx(deps, ctx) {
        Ok(ctx) => ctx,
        Err(err) => {
            // As on the window path: our signing fault, metered as ours, peer unscored.
            // No pool id: the bind failed before we could present a voucher on a lane.
            let verdict = classify_pull_failure(deps, pk, provider_addr, hash_bytes, None, &err);
            return Err(PullMiss::for_verdict(verdict));
        }
    };
    tracing::Span::current().record("pool_id", tracing::field::display(ctx.pool_id));
    let started = Instant::now();
    // The ledger is CALLER-owned, and the watermark is settled from it by a `Drop`
    // guard ([`SettleOnDrop`]) rather than by a copy-back after the await (#1145
    // review). Both halves of that matter.
    //
    // A `&mut VoucherProgress` out-param can only be copied back on a RETURN, and
    // this pull's defining property is that it need not return: it runs
    // with `hard_cap: None`, so nothing inside it ends a slow-but-progressing
    // transfer, and everything that does end one is external and DROPS the future —
    // the foreground `outer_pull_deadline`, or the serve future being dropped (client
    // disconnect, node shutdown). On every one of those paths the copy-back would never run
    // and the acked watermark would die with the frame, while the USDC it recorded
    // has already left the node. The next pull would then re-sign a cumulative
    // watermark the upstream has already advanced past, the upstream would reject it
    // as a regression, and the lane would wedge.
    //
    // The settle guard lives on the PULL THREAD, not here (see the `spawn_blocking`
    // block below): `drive` advances the shared lane `PoolLedger` from that thread,
    // and a cooperative cancel drops the `drive` future there, so the guard must
    // persist the FINAL watermark AFTER the drive has fully stopped advancing it.
    // Settling from this outer future instead would race the still-running thread and
    // persist a STALE cumulative, wedging the lane exactly as the copy-back did. So
    // nothing pre-`drive` on this outer future settles: the pool-open, bind, and
    // header handshake below issue no voucher.
    // As on the window path: a zero budget is our own misconfiguration, metered as ours.
    // Checked BEFORE the ledger, so a pull that cannot legally run never reaches the
    // wire and has nothing to settle.
    let deadlines = match deps.config.deadlines() {
        Ok(deadlines) => deadlines,
        Err(err) => {
            let verdict = classify_pull_failure(deps, pk, provider_addr, hash_bytes, None, &err);
            return Err(PullMiss::for_verdict(verdict));
        }
    };
    let ledger = lane_ledger(deps, provider_addr, &ctx);

    // Streaming is bounded by INACTIVITY, with no overall wall-clock cap (#1134).
    //
    // An overall `pull_timeout` around this whole fetch would quietly cap the blob
    // size a node can pull through at roughly `pull_timeout × link speed` — at
    // the 20 s default, any blob needing more than ~20 s of transfer would be
    // unfetchable on this path. The stall bound catches the thing a deadline
    // should catch (an upstream that stops delivering) without penalising size or
    // link speed.
    //
    // The FOREGROUND serve path is still bounded — the delivery handler wraps the
    // whole `discover → open → rank → pull` in `outer_pull_deadline`, so a client
    // never waits longer than that; on expiry it gets a clean miss and nothing
    // continues (#1610 removed the detached warm). So "no hard cap here" does not mean
    // "a client can wait forever".
    let _stream_guard = deps.metrics.outbound_stream_guard();
    opened.store(true, Ordering::Relaxed);

    // Header handshake: a whole-blob pull whose header carries the committed
    // `total_bytes`. The drive below pulls the whole blob, so when this node holds
    // none of it the drive's first leg is this same pull, and it adopts the pull
    // (#2063) rather than the upstream serving a throwaway open and then the same
    // range again. The candidate's discovery stream, when it served the whole
    // blob, is that pull: it is adopted on this lane, and no second stream opens.
    // Otherwise the handshake opens one. `NO_NAMESPACE`, as this hash-only
    // populate path carries no served-client namespace. `rate_ceiling` is the
    // candidate's discovery quote with the ADR 041 buy cap folded in (computed
    // above with the skip decision). Either stream
    // runs on the node's shared connection to the upstream, whose driver runs on
    // the main runtime and outlives the pull thread that adopts the pull.
    let handshake_source = PeerSource::new(
        &deps.endpoint,
        EndpointAddr::new(pk),
        Arc::new(Mutex::new(ctx.clone())),
        Arc::clone(&ledger),
        &deps.stream_domain,
        provider_addr,
        NO_NAMESPACE,
        deps.config.max_blob_size_bytes,
        rate_ceiling.clone(),
        deadlines,
        Some(deps.connections.clone()),
    );
    let adoptable = match stream.take() {
        Some(discovered) if handshake_source.can_adopt(&discovered) => Some(discovered),
        Some(discovered) => {
            discovered.cancel();
            None
        }
        None => None,
    };
    // The drive adopts the pull only while it is fresh: an adopted stream is as
    // old as its answer.
    let answered_at = adoptable
        .as_ref()
        .map(decdn_client::OpenedStream::answered_at);
    let handshake = timed_open(
        async {
            match adoptable {
                Some(discovered) => handshake_source.adopt_reader(discovered),
                None => handshake_source.open_whole(hash_bytes).await,
            }
        },
        Arc::clone(&deps.metrics),
    );
    let (header, whole) = match handshake.await {
        Ok(pair)
            if deps
                .attestations
                .keep_offered(hash_bytes, pair.0.origin_attestation.as_ref()) =>
        {
            pair
        }
        Ok(_) => {
            // Served without a valid origin attestation: this node could not
            // serve what it pulls. The stream drops unread, so no voucher is
            // paid.
            debug!(%provider_addr, "node-origin: upstream served without a valid origin attestation");
            return Err(PullMiss::Clean);
        }
        Err(err) => {
            // No bytes pulled, no voucher paid — nothing to settle.
            return Err(candidate_miss(
                deps,
                pk,
                provider_addr,
                hash_bytes,
                ctx.pool_id,
                &err,
            ));
        }
    };
    // The drive adopts the pull only while it is fresh, measured from the
    // answer of an adopted discovery stream, else from here: the thread and
    // runtime below start before the drive's first open.
    let opened_at = answered_at.unwrap_or_else(tokio::time::Instant::now);
    let total_bytes = header.total_bytes;

    // Run `drive()` on a dedicated blocking-pool thread with its own current-thread
    // runtime, exactly as the window-paced serve-miss pull leg does
    // (`node_origin::pull_leg::run_pull_leg`). `drive`'s future is non-`Send`
    // categorically — `IngestStore::ingest_stream` is a
    // return-position-impl-trait-in-trait with no `Send` bound, for any
    // `R: BaoRangeReader` (see `decdn_client::source::IngestStore`'s docs) — which
    // `Origin::fetch`'s `+ Send` trait bound forbids inline. Every axis is therefore
    // captured OWNED: no `FillSession` (no serve leg reads beside a populate) and no
    // window/leech pacer (this tier has no downstream paid frontier to pace against, so
    // it pulls the whole blob under a plain [`BudgetPacer`]).
    //
    // Cancellation, settle and the shared connection map mirror `run_pull_leg`, and
    // each is load-bearing:
    //
    // - CANCELLATION. `spawn_blocking` tasks are never aborted when their `JoinHandle`
    //   is dropped, so a bare thread would keep pulling and PAYING vouchers for a blob
    //   nobody awaits once the `fetch` future is dropped (`outer_pull_deadline` expiry,
    //   client disconnect, node shutdown — #1610). The outer future holds a
    //   `cancel.drop_guard()`, so dropping it cancels the token; the pull thread runs
    //   `drive` under a `select!` against `cancel.cancelled()` and stops.
    // - ON-THREAD SETTLE. `drive` advances the shared lane `PoolLedger` from the pull
    //   thread, so the [`SettleOnDrop`] guard lives THERE, holding the shared deps
    //   `Arc`, and persists the FINAL watermark (#852) only after `drive` has fully
    //   stopped advancing it. Settling from the outer future would race the still-running
    //   thread and persist a STALE cumulative, wedging the lane.
    // - CONNECTIONS ON THE MAIN RUNTIME. The pull thread's runtime drops when the
    //   thread returns, so every leg opens its stream on the node's shared
    //   connection to the upstream (`deps.connections`), which dials on the main
    //   runtime. Each connection's QUIC driver lives there and carries its close
    //   through to draining, so the node's `Endpoint::close()` never waits on a
    //   connection whose driver died with this runtime.
    let hash = Hash::from(hash_bytes);
    let endpoint = deps.endpoint.clone();
    let connections = deps.connections.clone();
    let stream_domain = deps.stream_domain.clone();
    let engine = deps.engine.clone();
    let metrics = Arc::clone(&deps.metrics);
    let attestations = Arc::clone(&deps.attestations);
    let ledger_for_drive = Arc::clone(&ledger);
    let deps_for_thread = Arc::clone(deps_lock);
    let max_blob_size_bytes = deps.config.max_blob_size_bytes;
    // Every newly verified byte counts toward the fill's funding recovery gate.
    let gate_for_thread = Arc::clone(gate);
    // The outer `fetch`-side future owns the drop guard: dropping this future (deadline
    // expiry / disconnect / shutdown) cancels the token, which the pull thread selects
    // on to stop the drive.
    let cancel = CancellationToken::new();
    let cancel_for_thread = cancel.clone();
    let _cancel_guard = cancel.drop_guard();
    // The pull runs on its own thread and runtime, which starts with no span.
    // Carry the caller's span across so the pull's events stay in its trace.
    let pull_span = tracing::Span::current();
    let join = tokio::task::spawn_blocking(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let _entered = pull_span.enter();
        Ok::<_, std::io::Error>(rt.block_on(async move {
            let store =
                CacheStore::new(engine, hash, total_bytes).on_admitted(counting_received(&metrics));
            // Capture the lane seed before `ctx` moves behind the mutex, so the
            // on-thread settle can tell whether this stream advanced the watermark.
            let pool_id = ctx.pool_id;
            let prior_amount = ctx.prior_amount;
            let ctx = Arc::new(std::sync::Mutex::new(ctx));
            // #852: persist the buyer watermark on EVERY exit — clean completion, a
            // terminal drive error, or a cooperative cancel — from THIS pull thread,
            // AFTER the `drive` below has fully stopped advancing the shared ledger.
            let _settle = SettleOnDrop {
                deps: Arc::clone(&deps_for_thread),
                provider_addr,
                pool_id,
                prior_amount,
                ledger: Arc::clone(&ledger_for_drive),
            };
            let source = PeerSource::new(
                &endpoint,
                EndpointAddr::new(pk),
                Arc::clone(&ctx),
                Arc::clone(&ledger_for_drive),
                &stream_domain,
                provider_addr,
                NO_NAMESPACE,
                max_blob_size_bytes,
                rate_ceiling,
                deadlines,
                // A stream on the node's shared connection to the upstream,
                // whose driver runs on the main runtime.
                Some(connections),
            );
            let source = PrimedSource::new(TimedSource::new(
                source,
                Arc::clone(&metrics),
                Some(attestations),
            ));
            // The handshake's pull is the drive's first leg only when that leg is
            // the whole blob: this node holds none of it.
            let whole_range = align_range(0, 0, total_bytes).ok();
            let first = first_leg(&store, &[(0, 0)], u64::MAX, max_blob_size_bytes)
                .await
                .ok()
                .flatten();
            match whole_range {
                Some(range) if first.as_ref() == Some(&range) => {
                    source.prime(hash_bytes, range, header, whole, opened_at);
                }
                _ => drop((header, whole)),
            }
            let pacer = BudgetPacer::new();
            // The bytes the store holds before the drive: what it holds after,
            // less these, is the newly verified bytes the fill's funding
            // recovery gate counts. Bytes a leg re-delivers to bill them are
            // already held, so they count nothing.
            let held_before = held_bytes(&store, total_bytes).await;
            // Whole blob: offset 0, len `total_bytes`. `drive` derives missing ranges
            // from the ranged store, so a later pull of the same blob resumes by
            // re-deriving gaps: no truncate, no rewind buffer. `drive` finalizes the
            // store when the whole blob is present, so the caller holds no whole-blob
            // buffer of its own on success.
            let cancelled;
            let result = tokio::select! {
                biased;
                r = drive(
                    &store,
                    &source,
                    &pacer,
                    &ctx,
                    &ledger_for_drive,
                    hash_bytes,
                    0,
                    total_bytes,
                    None,
                    None,
                    None,
                    // Single-source candidate pull: one lane is the whole pool.
                    None,
                ) => {
                    cancelled = false;
                    r
                }
                () = cancel_for_thread.cancelled() => {
                    cancelled = true;
                    Ok(())
                }
            };
            if let (Some(before), Some(after)) =
                (held_before, held_bytes(&store, total_bytes).await)
                && after > before
            {
                gate_for_thread.record_verified(after - before);
            }
            // A primed pull the drive never opened closes now.
            source.clear();
            (result, pool_id, cancelled)
        }))
    })
    .await;
    let elapsed = started.elapsed();
    // A genuine cooperative cancel (the `fetch` future was dropped) is neither a clean
    // delivery nor a fault: do not score or classify it. The two THREAD-LEVEL failure
    // shapes — the blocking task panicked (`JoinError`) or its dedicated runtime failed
    // to build (`io::Error`, resource exhaustion) — say nothing about the PROVIDER, but
    // they are OUR fault and must not launder into a clean miss (#1560), so they map to
    // [`PullMiss::LocalFault`] directly rather than falling through the transport-fault
    // classifier onto `PullMiss::Clean`.
    let (result, pool_id, cancelled) = match join {
        Ok(Ok(triple)) => triple,
        Ok(Err(err)) => {
            warn!(error = %err, "node-origin: pull-thread runtime build failed; local fault");
            return Err(PullMiss::LocalFault);
        }
        Err(join_err) => {
            warn!(%join_err, "node-origin: pull thread panicked; local fault");
            return Err(PullMiss::LocalFault);
        }
    };
    if cancelled {
        // The pull was abandoned mid-transfer; the on-thread settle already persisted
        // the watermark. Nothing to score.
        return Err(PullMiss::Clean);
    }
    match result {
        Ok(()) => {
            // Content delivered by this provider for a from-zero whole-blob pull is
            // `total_bytes`. `paid_wait` is not subtracted here, matching the
            // gap-driven `run_pull_leg` path (settle waits are rare and the driver
            // bounds them).
            // ADR 041: a clean speculative pull debits the source's warming allowance
            // by the full buy cost (whole MB at the candidate's buy rate).
            if speculative {
                deps.config.warming.debit_speculative(
                    candidate.node_id.into(),
                    Hash::from_bytes(hash_bytes),
                    candidate.rate_per_mb.saturating_mul(mb_of(total_bytes)),
                );
            }
            record_outcome(
                deps,
                pk,
                &Outcome::Delivered {
                    bytes: total_bytes,
                    elapsed,
                },
            );
            Ok(())
        }
        Err(err) => Err(candidate_miss(
            deps,
            pk,
            provider_addr,
            hash_bytes,
            pool_id,
            &err,
        )),
    }
}

/// The miss one candidate's failed pull is, after [`classify_pull_failure`]
/// scored and metered it. A failure that names no fault of this node and that
/// refused this node's funding ([`decdn_client::Fault::Unaffordable`]: an
/// `Unfunded` refusal, a funding voucher rejection, or this node's pool short
/// of the next voucher) is [`PullMiss::Unfunded`], so the walk's funding
/// recovery step can ask the candidate again (ADR 003 § Funding recovery).
fn candidate_miss(
    deps: &NodeOriginDeps,
    pk: PublicKey,
    provider_addr: Address,
    hash_bytes: [u8; 32],
    pool_id: B256,
    err: &anyhow::Error,
) -> PullMiss {
    let verdict = classify_pull_failure(deps, pk, provider_addr, hash_bytes, Some(pool_id), err);
    match PullMiss::for_verdict(verdict) {
        PullMiss::Clean if decdn_client::classify(err) == decdn_client::Fault::Unaffordable => {
            PullMiss::Unfunded
        }
        miss => miss,
    }
}

/// Settles what a pull paid — on EVERY way out of it, including a drop.
///
/// This is a `Drop` guard rather than a pair of calls after the await because the
/// pull can end without returning, and on that path the money is already gone
/// (#1145 review). See the comment at its construction in [`pull_from_candidate`]
/// for which cancellations are reachable and why each one is by design.
///
/// It settles the voucher watermark, so the next reuse of this lane signs the
/// nonce the upstream actually committed to (#852) — just as real on a cancelled
/// pull as on a returned one, since the bytes were bought either way.
///
/// It deliberately does NOT record a reputation outcome. Reputation is a judgement
/// about the peer and needs the pull's result to make it; a drop has no result, and
/// a cancelled transfer is our decision, not the provider's misconduct.
///
/// `Debug` is hand-written: `NodeOriginDeps` is not `Debug`-derivable (it is a bag of trait
/// objects), and the guard is a field of `Debug`-deriving pull state.
///
/// BOTH pull paths settle through this and only this. Settling in terminal
/// methods instead would lose the watermark: the serve loop drives a pull as a
/// future on the iroh `accept` task, and a node shutdown or a downstream reset
/// DROPS it, so no terminal method runs (#1145 review).
struct SettleOnDrop {
    /// The runtime deps, reached through the shared `OnceLock`. Holding the `Arc`
    /// (not a borrow) lets the guard cross onto a pull thread and outlive the future
    /// that spawned it — both pull paths drop it off their original stack.
    /// `get()` is `None` only if the node was never provisioned, in which case there
    /// is no store to persist to and nothing to settle.
    deps: Arc<OnceLock<NodeOriginDeps>>,
    provider_addr: Address,
    pool_id: B256,
    /// The lane's cumulative amount the pull started from, so a `Drop` can tell
    /// whether this stream advanced the watermark past its seed before persisting.
    prior_amount: U256,
    ledger: Arc<PoolLedger>,
}

impl std::fmt::Debug for SettleOnDrop {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SettleOnDrop")
            .field("provider_addr", &self.provider_addr)
            .field("pool_id", &self.pool_id)
            .finish_non_exhaustive()
    }
}

impl Drop for SettleOnDrop {
    fn drop(&mut self) {
        let Some(deps) = self.deps.get() else {
            return;
        };
        // `settlement`, not `snapshot`: a `Drop` cannot await. And not `committed`
        // either — that is the watermark of what the upstream ACKED, and the drop we are
        // handling can land inside the ack wait, where a voucher is committed upstream
        // and unacked here (ADR 003 persists before it acks). `settlement` adds back the
        // voucher still on the wire, which is what we actually owe (#1122). Settling at
        // `committed` there re-signs a spent cumulative on the next reuse, which the
        // upstream rejects as a regression — stranding lane progress.
        let progress = VoucherProgress::from_ledger(&self.ledger, self.prior_amount);
        persist_buyer_progress(deps, self.provider_addr, self.pool_id, &progress);
    }
}

/// Persist whatever the upstream acked, regardless of Ok/Err (#852): a
/// mid-stream failure or a paid-but-corrupt (hash-mismatch) delivery can still
/// have advanced the upstream's accepted-voucher watermark. Skipping this lets
/// the lane re-sign a stale voucher on its next reuse and be rejected. The
/// bytes are already paid for, so a persist failure must not fail the pull;
/// surface it loudly instead (it breaks the next reuse). Both the buffered
/// [`pull_from_candidate`] and the window-paced pull leg reach it via
/// [`SettleOnDrop`].
fn persist_buyer_progress(
    deps: &NodeOriginDeps,
    provider_addr: Address,
    pool_id: B256,
    progress: &VoucherProgress,
) {
    let Some(write) = ProgressWrite::of(progress) else {
        return;
    };
    if let Err(err) = deps.buyer.record_progress(provider_addr, pool_id, write) {
        deps.metrics.node_pull_progress_persist_failure();
        warn!(%provider_addr, error = %err, "node-origin: failed to persist buyer voucher progress");
    }
}

/// What a refusal tells us about the peer, and therefore what we should do with it
/// (#1144, refined in the #1145 review).
///
/// Deliberately an exhaustive match rather than a `matches!`: a new `StreamError` variant
/// must not silently inherit any of these — not "honest" (a future failure code would go
/// unscored), not "fault" (honest peers get tarred), and not "durable" (a transient
/// condition would suppress a healthy peer for minutes). It has to be a decision.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RefusalVerdict {
    /// A true, lasting fact about this (peer, hash) pair: the peer answered
    /// `Declined`. Suppress the pair for the full [`NegativeCandidateCache`] TTL,
    /// because asking again soon gets the same answer.
    DurableMiss,
    /// Transient, or not attributable to the peer at all. Suppress the pair only briefly
    /// ([`REFUSAL_SUPPRESSION_TTL`]) — long enough that a peer serving nothing stops
    /// burning a candidate slot on every miss in a retry burst, short enough that we do
    /// not blackhole a healthy peer over a condition that has already passed.
    Transient,
    /// OUR fault. Score nothing, suppress nothing.
    OurFault,
}

/// How long a (peer, hash) pair is suppressed after a refusal we cannot attribute to the
/// peer, or that we expect to pass on its own ([`RefusalVerdict::Transient`]).
///
/// Much shorter than the negative cache's own TTL (5 min), and the asymmetry is the
/// point. A discovery open's `NotFound` with no held block is an authoritative
/// statement about content the peer just checked. A `NotFound` refusal of a paid
/// pull is not: `ServeRejectReason::wire_error`
/// deliberately collapses several reject reasons onto the wire `NotFound` so that a probing
/// client cannot map out other clients' remaining pool balances — and some of them are ours
/// or transient: our signer's live floor at its cap on that peer, an `UnknownLane` or an
/// unconfirmed pool (while the upstream's chain watcher catches up), and a load shed. We
/// cannot tell them apart, and we must not: the collapse is a privacy property.
///
/// So the refusal is suppressed on the assumption it may be *us*. At the full TTL, a
/// pool that ran dry for one pull — or the pre-observation window right after we open
/// a pool — blackholed a perfectly healthy upstream for five minutes.
///
/// A node-origin leg does not suppress for a backpressure refusal
/// ([`record_backpressure_refusal`]). The refusal is usually the peer's per-signer
/// cap, filled by this node's own other pulls, and a suppression would take the
/// peer out of every other pull's candidate walk on the hash before that cap
/// clears. The assembly may wait and ask the same peer again. It suppresses the
/// pair only when the peer refuses past the wait budget
/// ([`record_backpressure_exhausted`]).
///
/// It is the candidate cache's TTL ([`crate::dht::DISCOVERY_ANSWER_TTL`]), so a
/// peer's positive and negative answers age on one clock.
const REFUSAL_SUPPRESSION_TTL: Duration = crate::dht::DISCOVERY_ANSWER_TTL;

// `match_same_arms`: `NotFound` and `Unfunded` both map to `Transient`, but for
// different reasons; each arm carries its own reasoning, so keep them apart.
#[allow(clippy::match_same_arms)]
const fn classify_refusal(error: &StreamError) -> RefusalVerdict {
    match error {
        // "No, and stop asking" (ADR 005 §Open-time refusal classes). Asking this
        // peer for this hash again inside the TTL gets the same answer, so don't
        // spend a candidate slot finding out.
        StreamError::Declined => RefusalVerdict::DurableMiss,
        // "Not now", and not attributable: see `REFUSAL_SUPPRESSION_TTL`.
        StreamError::NotFound => RefusalVerdict::Transient,
        // Our OWN upstream buyer pool or capability falls short at this peer
        // (ADR 003 §Funding recovery). It says nothing about the peer, so it is
        // `Transient`: the remedy is our own funding recovery.
        StreamError::Unfunded => RefusalVerdict::Transient,
        // `VoucherRejected` does not reach here: `pull_verdict` unwraps it out of
        // `UpstreamRefused` and routes it to `voucher_verdict`, which is the only place that
        // decides what a rejected voucher costs the lane (#1145 review).
        //
        // The arm stays because the match is exhaustive on purpose — a new `StreamError` must
        // break this build — and because `RefusalVerdict::OurFault` is still the right answer
        // to the question THIS function asks ("what does this refusal say about the peer?"):
        // nothing. It just is not the whole answer, and this function is not the one that can
        // give it. Routing a mid-stream rejection through here alone is what let a wedged
        // lane skip its remedy entirely and be handed back on every subsequent miss.
        StreamError::VoucherRejected { .. } => RefusalVerdict::OurFault,
    }
}

/// What a failed pull was actually caused by — the whole classification decision, as a
/// value.
///
/// Separated from the *acting* on it ([`classify_pull_failure`]) so the decision can be
/// tested without a live `NodeOriginDeps`, which needs an iroh endpoint. That matters more
/// than it sounds. The ladder below is an ORDERED chain of `downcast_ref`s whose order is
/// load-bearing and invisible to the compiler, ending in a catch-all that scores the peer
/// `Unreachable`. Every mis-attribution this module is prone to is an error falling one
/// arm further than it should and landing there: an honest `NotFound` refusal (#1144),
/// a mid-stream `StreamError`, a broken local signer. Making the decision a pure function
/// means "which arm does this error land in?" is a question a test can just ask.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PullVerdict {
    /// The pull ended at OUR cap on bytes held for one blob (#1895) — the blob may
    /// be fine for other nodes with a wider cap. The peer's `total_bytes` claim
    /// never triggers this; only bytes received and stored do.
    Oversize,
    /// The provider quoted a per-MB rate above the buyer's ceiling — our configured
    /// absolute cap, folded with the serve-economics buy cap under the `margin` policy
    /// (#1375). We refused before paying. Reputation-neutral, and metered + suppressed:
    /// the ceiling is our policy, not proof the provider is bad. The rate is durable for
    /// this (peer, hash) — asking again gets the same quote — so we suppress the pair
    /// (like [`Self::OurDeadline`]) rather than tar the peer, and count it (like
    /// [`Self::Oversize`], which meters but does not suppress).
    RateCeiling,
    /// OUR deadline fired: a possibly mis-sized local budget, not evidence about the peer.
    OurDeadline,
    /// The peer went SILENT mid-stream (#1134). Unlike [`Self::OurDeadline`] this IS about
    /// the peer: a clock that resets on every byte can only fire on one that stopped.
    Stalled,
    /// The peer shed the connection or stream at the transport with
    /// `APP_ERR_RATE_LIMITED` (ADR 013 §Application Error Codes) before any signed
    /// message existed (#1986). The transport-level twin of
    /// `Refused(Transient)` for a load-shed `StreamError::NotFound`, and it gets the same
    /// treatment: backpressure is respected, not punished. Metered and suppressed for
    /// [`REFUSAL_SUPPRESSION_TTL`], never scored — the peer answered, it just declined
    /// the work, and the `global-full` layer is not about this caller at all.
    RateLimited,
    /// The peer refused this node's request timestamp with `APP_ERR_TIMESTAMP_SKEW`
    /// (ADR 013 §Application Error Codes) before any signed message existed. The usual
    /// cause is this node's own clock, which makes every honest upstream refuse alike, so
    /// it is never scored. It is metered, logged (throttled), and suppressed for
    /// [`REFUSAL_SUPPRESSION_TTL`] like [`Self::RateLimited`], because any peer can send
    /// the unsigned code.
    TimestampRejected,
    /// The peer rejected a voucher and this lane to this provider is finished, but the
    /// shared pool deposit is NOT: it still backs every other lane and is refundable through
    /// the pool's own grace-window close and reclaim.
    ///
    /// Split from [`Self::OurVoucherRetryable`] because the two want opposite actions, and
    /// collapsing them makes a drained lane invisible. `UpstreamVoucherRejected` carries a
    /// `VoucherRejectReason` whose variants prescribe *different* remedies — resend, top
    /// up, suppress, stop — so discarding the reason with a bare `.is_some()` would collapse
    /// every one of them to "skip this candidate, say nothing".
    ///
    /// The pool row is the node's handle on the deposit, and the recovery sweeps enumerate
    /// the store (`load_all`), so it is KEPT rather than deleted. The provider is SUPPRESSED
    /// for a bounded window instead: the pool has no per-provider deadline to key a horizon
    /// on — the shared deposit fans out across every provider — so a lane-terminal rejection
    /// takes the provider out of ranking for a fixed window while the pool's deposit stays
    /// intact and available to every other lane.
    OurDeadLane(VoucherRejectReason),
    /// The peer rejected a voucher we presented, but the peer is FINE — the fault is in
    /// OUR buyer pool. `PoolExhausted` lands here: the pool WE fund the upstream from can
    /// no longer cover further credit (ADR 003 §Pool solvency). The remedy is a top-up of
    /// our pool and a retry, keeping the healthy peer rather than suppressing it.
    OurVoucherRetryable(VoucherRejectReason),
    /// The peer refused delivery, carrying the wire code's own verdict (#1144).
    Refused(RefusalVerdict),
    /// A fault in THIS node — a broken signer, a bad encode, a bad range, or its own
    /// cache store failing under the pull (a full or read-only disk, a cache code bug).
    /// It says nothing about the peer, and a node in this state would otherwise tar
    /// every honest provider it meets.
    OurLocalFault,
    /// Reachable, paid, and served the wrong bytes.
    Corruption,
    /// A leg finished cleanly but moved neither the paid nor the delivered frontier
    /// ([`LegNoProgress`], #2194): this node's store did not keep the bytes, its ledger
    /// did not record the payment, or the upstream ended the stream without taking the
    /// final proof. Metered, logged and suppressed for the pair, never scored: the
    /// likelier cause is on this node, and the pair would only repeat the paid leg.
    LegNoProgress,
    /// Everything else: a failed dial, a dropped connection, a bad stream signature, an
    /// unexpected frame. The residual — and the arm that actually scores a dead node.
    Unreachable,
}

impl PullVerdict {
    /// The `last_fault` value a pull-leg trail records for a handshake that
    /// ended on this verdict (#2366).
    const fn as_str(self) -> &'static str {
        match self {
            Self::Oversize => "oversize",
            Self::RateCeiling => "rate_ceiling",
            Self::OurDeadline => "our_deadline",
            Self::Stalled => "stalled",
            Self::RateLimited => "rate_limited",
            Self::TimestampRejected => "timestamp_rejected",
            Self::OurDeadLane(_) => "dead_lane",
            Self::OurVoucherRetryable(_) => "voucher_retryable",
            Self::Refused(RefusalVerdict::DurableMiss) => "declined",
            Self::Refused(RefusalVerdict::Transient) => "refused",
            Self::Refused(RefusalVerdict::OurFault) => "refused_our_fault",
            Self::OurLocalFault => "local_fault",
            Self::Corruption => "corruption",
            Self::LegNoProgress => "no_progress",
            Self::Unreachable => "unreachable",
        }
    }
}

/// A buyer lane that can no longer pay but whose shared pool DEPOSIT is still escrowed.
/// Keep the pool row, stop using the provider, and say so loudly.
///
/// The pool row is not bookkeeping — it is the node's handle on the money. The pool's
/// grace-window close and reclaim refund the deposit and need the `pool_id`; the recovery
/// sweeps find their work by enumerating the store (`load_all`). A row this function deleted
/// would therefore be a deposit that nothing in this codebase can ever see again.
///
/// So this deliberately does NOT retire the pool. What it does instead:
///
/// - **Suppress the PROVIDER, for all hashes, for a bounded window.** The pool row survives
///   and backs every other lane, so a lane-terminal rejection must not take the pool down —
///   only this provider. Two suppressions cover it: a short per-`(peer, hash)` negative-cache
///   entry ([`REFUSAL_SUPPRESSION_TTL`]) for the immediate same-blob retry, and a
///   provider-wide entry in `wedged_providers` keyed by the peer and held for
///   [`WEDGED_PROVIDER_SUPPRESSION_SECS`], so `open_and_rank` drops the provider from
///   ranking for every hash until then. The pool has no per-provider deadline to key the
///   horizon on — the shared deposit fans out across every provider — so the window is fixed.
/// - **Score nothing.** The peer behaved correctly; our accounting is what broke.
///
/// The cost is this provider for the suppression window; the pool's deposit is untouched and
/// stays available to every other lane.
fn wedged_lane(
    deps: &NodeOriginDeps,
    pk: PublicKey,
    provider_addr: Address,
    hash_bytes: [u8; 32],
    reason: VoucherRejectReason,
    pool_id: Option<B256>,
) {
    deps.metrics.node_pull_pool_wedged();
    // Immediate cover: suppress this (peer, hash) for the short refusal TTL so a retry for the
    // SAME blob does not re-present the same voucher before the provider-wide horizon lands.
    deps.negative_cache.record_failure_with_ttl(
        DhtNodeId::from_bytes(*pk.as_bytes()),
        DhtHash::from_bytes(hash_bytes),
        REFUSAL_SUPPRESSION_TTL,
    );
    // Provider-wide: a provider whose voucher this lane cannot pay is one we cannot pay for any
    // hash right now, so take it out of ranking for a bounded window. The horizon itself belongs
    // to `record_wedged` — the pool has no per-provider deadline to key one on (the deposit fans
    // out across every provider), so there is nothing for this call site to choose.
    deps.record_wedged(&pk);
    warn!(
        %provider_addr, ?pool_id, ?reason,
        "node-origin: upstream rejected our voucher on terms this lane cannot recover from; \
         suppressing the provider for a bounded window while the pool's own deposit is \
         unaffected (#1122)"
    );
}

/// How long a provider that rejected a voucher on a lane-terminal reason is kept out of
/// ranking (seconds — a duration, not an epoch stamp; the map VALUE is the epoch second).
/// Bounded because the pool has no per-provider deadline to key the horizon on — the shared
/// deposit outlives any single lane.
const WEDGED_PROVIDER_SUPPRESSION_SECS: u64 = 3600;

// The provider-wide window outlives the per-`(peer, hash)` negative-cache entry
// the same wedge writes. At or below it, `wedged_providers` buys nothing the
// negative cache does not already give for the blob that wedged it.
const _: () = assert!(WEDGED_PROVIDER_SUPPRESSION_SECS > REFUSAL_SUPPRESSION_TTL.as_secs());

/// What a voucher rejection tells us, and therefore what to do about it.
///
/// Exhaustive on purpose, like [`classify_refusal`]: a new `VoucherRejectReason` must break
/// this build rather than silently inherit a verdict. The reasons are not variations on one
/// theme — three genuinely different things arrive on this wire code:
///
/// - **Our signer is broken.** `BadSignature`/`WrongSigner` mean the upstream could not
///   verify a signature WE produced. That is not a payment problem, it is a defect in this
///   node, and it hits every candidate we try — so it belongs in the loud
///   [`PullVerdict::OurLocalFault`] arm, which exists for exactly this. Routing it to the
///   payment bucket also *hides* it: the ladder checks `UpstreamVoucherRejected` before
///   `LocalPullFault`, so a broken buyer key produces a `debug!` about payments instead of
///   the `warn!` about a node that cannot pay anyone.
/// - **This lane to this provider is finished, but the pool's DEPOSIT is not gone.** The
///   signer's spending cap is exhausted (`SpendingCapExhausted`) or its capability expired
///   (`CapabilityExpired`), our accounting drifted (`AmountRegression`/`BytesRegression`/
///   `UnderFold`), or the voucher was addressed to the wrong pool or a different provider
///   (`WrongPool`/`WrongProvider`). No further voucher on this lane is accepted, but the
///   pool row still holds a deposit worth keeping — so the provider is suppressed for a
///   bounded window and the pool row is KEPT rather than deleted.
/// - **Try again.** `PoolExhausted` — the pool WE fund the upstream from can no longer
///   cover further credit (ADR 003 §Pool solvency). Every upstream returns it, so it is a
///   statement about us, not the peer. The fill's funding recovery step tops our pool up
///   (ADR 003 § Funding recovery) and asks again, rather than suppress a healthy peer.
///
/// Wallet-less resume: this classifier does NOT special-case a bundled
/// `SpendingCapExhausted`/`AmountRegression`/`BytesRegression`/`UnderFold`/`Underpaid`, and it does
/// not need to. The gap-driven `decdn_client::drive` loop (this node's own cache-miss buyer leg)
/// already retries a resumable rejection in its own loop before it can ever surface here: it
/// reseeds the pool's ledger and reopens the pull, transparently, and this classifier sees only the
/// FINAL outcome. So by the time `pull_verdict` downcasts an
/// error to `UpstreamVoucherRejected` and reaches this function, the rejection is genuinely
/// terminal: either the reason was never gated, it carried no bundle, the bundle failed shape
/// validation or authentication, the bundle did not advance our ledger (an echo, or a bytes-only
/// `UnderFold`), or the bounded resume attempts were exhausted. `OurDeadLane` remains the correct
/// verdict for every lane-terminal reason in that case — the lane really is unusable, and the
/// deposit worth keeping the pool row for is not what needs reclaiming.
const fn voucher_verdict(reason: VoucherRejectReason, has_bundle: bool) -> PullVerdict {
    match reason {
        // An `Underpaid` with no watermark comes from a lane that has accepted no
        // voucher yet, so no watermark can have diverged: our own pricing is below
        // the quote, and every candidate refuses it the same way. Suppressing the
        // peer would blame the wrong party.
        VoucherRejectReason::Underpaid if !has_bundle => PullVerdict::OurLocalFault,

        // Our own signing or metering is broken, and it hits every candidate.
        // `BadPreimage` and `ChainIndexZero` belong here for the same reason
        // a bad signature does: both mean this node released a proof no upstream
        // can accept — a wrong seed, a wrong chain, or an index that never
        // travels the wire — so suppressing the peer would blame the wrong party
        // and hide a buyer-side bug. `ChunkPriceMismatch` is the same shape: we
        // signed a price that is not the rate this node was quoted.
        VoucherRejectReason::BadSignature
        | VoucherRejectReason::WrongSigner
        | VoucherRejectReason::BadPreimage
        | VoucherRejectReason::ChainIndexZero
        | VoucherRejectReason::ChunkPriceMismatch => PullVerdict::OurLocalFault,

        // Our OWN buyer pool, not the upstream — retry, do not suppress the peer.
        // `PoolExhausted` says the pool WE fund the upstream from can no longer cover
        // further credit; it is a statement about us, so every upstream returns it and
        // routing it to `OurDeadLane` would walk the candidate list suppressing each
        // healthy peer for an hour, outliving any top-up. The remedy is the fill's
        // funding recovery step on our pool and one more ask, so keep the peer.
        // Not fatal, and not the peer's fault: this stream had not carried the
        // current epoch's `chain_root` voucher before its first reveal. The fix
        // is to re-anchor and resend, which is what a retry does — and the
        // resend costs nothing, because a metering voucher at or below the
        // watermark is already-satisfied and pays no whole chunk.
        VoucherRejectReason::PoolExhausted | VoucherRejectReason::UnanchoredPreimage => {
            PullVerdict::OurVoucherRetryable(reason)
        }
        // Terminal for THIS lane while the pool row is still worth keeping. The signer's
        // cap is spent — either the upstream's voucher-amount check
        // (`SpendingCapExhausted`) or its mid-stream cross-provider cap-headroom
        // re-check (`SignerCapExhausted`) — or its capability expired
        // (`CapabilityExpired`), our accounting drifted and no resync healed it
        // (`AmountRegression`/`BytesRegression`/`UnderFold`/a bundled `Underpaid`), or
        // the voucher named the wrong pool or a different provider
        // (`WrongPool`/`WrongProvider`). None of these has surrendered
        // the pool row's value outright — a mis-addressed or drifted voucher spends
        // nothing, and an exhausted cap or expired capability means too little for THIS
        // signer right now — so the provider is suppressed and the pool row is KEPT.
        VoucherRejectReason::WrongPool
        | VoucherRejectReason::WrongProvider
        | VoucherRejectReason::AmountRegression
        | VoucherRejectReason::BytesRegression
        | VoucherRejectReason::UnderFold
        | VoucherRejectReason::Underpaid
        | VoucherRejectReason::SpendingCapExhausted
        | VoucherRejectReason::SignerCapExhausted
        | VoucherRejectReason::CapabilityExpired => PullVerdict::OurDeadLane(reason),
    }
}

/// The ordered sentinel ladder. Pure: no metrics, no reputation, no I/O.
fn pull_verdict(err: &anyhow::Error) -> PullVerdict {
    if err.downcast_ref::<BlobTooLarge>().is_some() {
        return PullVerdict::Oversize;
    }
    if err.downcast_ref::<RateAboveCeiling>().is_some() {
        return PullVerdict::RateCeiling;
    }
    // Above the peer-blaming arms, alongside the other local faults: the upstream
    // answered honestly ("the blob is only N bytes"), and the offset it refused is one
    // WE computed — a resume frontier that overran the blob (#1530). Without an arm of
    // its own it falls through to `Unreachable`, which marks an honest peer down with a
    // local EWMA hit (ADR 008 scoring is local-only) on the strength of our own
    // arithmetic. `ResumeOffsetPastEnd`'s own doc says it: "this is a statement about
    // the offset, not about the peer".
    if err.downcast_ref::<ResumeOffsetPastEnd>().is_some() {
        return PullVerdict::OurLocalFault;
    }
    // Ahead of the catch-all, which would score an honest upstream `Unreachable` for a
    // leg it served and was paid for.
    if err.downcast_ref::<LegNoProgress>().is_some() {
        return PullVerdict::LegNoProgress;
    }
    if err.downcast_ref::<PullTimeout>().is_some() {
        return PullVerdict::OurDeadline;
    }
    if err.downcast_ref::<PullStalled>().is_some() {
        return PullVerdict::Stalled;
    }
    // Ahead of the catch-all, deliberately: a `0x10` close is the ONE transport failure
    // that is a statement by the peer rather than an absence of one (#1986). Left to the
    // residual it scores `Unreachable` for exactly the condition a handler-level
    // load-shed `NotFound` is exonerated for, and a `global-full` shed scores every
    // concurrent requester at once.
    if err.downcast_ref::<UpstreamRateLimited>().is_some() {
        return PullVerdict::RateLimited;
    }
    // Ahead of the catch-all for the same reason: a `0x04` close or reset is the peer
    // refusing this node's timestamp. The usual cause is this node's clock, so the
    // residual would score every honest upstream `Unreachable` at once.
    if err.downcast_ref::<UpstreamTimestampRejected>().is_some() {
        return PullVerdict::TimestampRejected;
    }
    if let Some(rejected) = err.downcast_ref::<UpstreamVoucherRejected>() {
        return voucher_verdict(rejected.reason, rejected.bundle.is_some());
    }
    // This node's own pool cannot cover the next voucher (the pacer refused the
    // leg): a statement about us, never the peer, exactly like an upstream's
    // `PoolExhausted`. Ahead of the catch-all, which would score the peer.
    if err.downcast_ref::<decdn_client::PoolExhausted>().is_some() {
        return PullVerdict::OurVoucherRetryable(VoucherRejectReason::PoolExhausted);
    }
    // Ahead of `UpstreamRefused` and the catch-all, deliberately: a local signing or encode
    // fault surfaces while we are talking to a peer, and every arm below this one blames
    // the peer to some degree. A node with a broken buyer key hits this on EVERY candidate,
    // so getting the order wrong here does not mis-score one provider — it tars the whole
    // candidate list with a local `Unreachable` EWMA hit (ADR 008 scoring is local-only,
    // no cross-node propagation) on the strength of our own defect.
    if err.downcast_ref::<LocalPullFault>().is_some() {
        return PullVerdict::OurLocalFault;
    }
    // Ahead of the catch-all: the peer answered, and this node refused the
    // attestation it offered by its own reading of the seat set. That is no
    // evidence the peer is down, so it is a transient refusal, never scored.
    if err.downcast_ref::<UpstreamUnattested>().is_some() {
        return PullVerdict::Refused(RefusalVerdict::Transient);
    }
    if let Some(refused) = err.downcast_ref::<UpstreamRefused>() {
        // A `VoucherRejected` arriving as a mid-stream refusal is the SAME event as one
        // arriving in reply to a voucher, and must get the same remedy (#1145 review).
        //
        // The client's `resolve_voucher_slot` types a `VoucherRejected` into
        // `UpstreamVoucherRejected` wherever it lands, so this unwrap is a defensive backstop
        // for any `VoucherRejected` that still reaches here inside `UpstreamRefused`: were it
        // left folded into the refusal ladder it would be ruled `OurFault` — score nothing,
        // suppress nothing, do nothing — and skip the whole lane remedy above, leaving a
        // wedged or settled lane in the store to be handed straight back on the next miss,
        // forever, on a `debug!` line invisible at the project's default `RUST_LOG=info`.
        //
        // Unwrap it here rather than in `classify_refusal`, because the answer is not a
        // refusal verdict at all: it is a statement about our LANE, and `voucher_verdict`
        // is the one place that decides what a rejected voucher costs.
        if let StreamError::VoucherRejected { reason, bundle } = refused.error() {
            return voucher_verdict(*reason, bundle.is_some());
        }
        return PullVerdict::Refused(classify_refusal(refused.error()));
    }
    if err.downcast_ref::<HashMismatch>().is_some() {
        return PullVerdict::Corruption;
    }
    // Ahead of the catch-all: this node's own store failed under the pull (#2286).
    // A stream the peer ended early is `CacheError::Feed`, not a store fault, so it
    // still falls through and scores `Unreachable`.
    if is_local_store_fault(err) {
        return PullVerdict::OurLocalFault;
    }
    PullVerdict::Unreachable
}

/// Whether `err`'s chain holds a fault of this node's own cache store: a
/// [`decdn_cache::CacheError::Store`] (a full, read-only or broken disk, a store
/// actor fault) or a [`decdn_cache::CacheError::Internal`] (a cache code bug).
///
/// It walks the chain because a store query fails with the `CacheError` boxed
/// under a `RangedStoreError::Backend`. It does not rest on the `io::ErrorKind`
/// under the `CacheError`: iroh-blobs reports a failed data-file write as a
/// kind-less `Other`, so a full disk does not say so.
fn is_local_store_fault(err: &anyhow::Error) -> bool {
    err.chain().any(|cause| {
        matches!(
            cause.downcast_ref::<decdn_cache::CacheError>(),
            Some(decdn_cache::CacheError::Store(_) | decdn_cache::CacheError::Internal(_))
        )
    })
}

/// Meter a backpressure refusal on a node-origin leg — a first-leg or header
/// handshake, or a ranged run — and return its verdict, or `None` when `err` is
/// not backpressure (#2178).
///
/// Backpressure is a refusal to admit a stream that usually clears with time: a
/// transport rate-limit ([`PullVerdict::RateLimited`]), or a `NotFound` before
/// any delivered byte. That `NotFound` is the signed answer to the stream open, or
/// the frame that answers the stream's first proof: an upstream admits a stream
/// it serves at once (a hit, a covering partial, its own origin) only at that
/// proof, and its load shed and per-signer cap refuse there
/// ([`UpstreamRefused::before_delivery`]). The leg goes only to a source whose
/// discovery answer named the blob, so a `NotFound` from it is rarely an honest miss. It
/// is one of the refusals the seller's `ServeRejectReason::wire_error` collapses
/// onto `NotFound`, and the common ones are a load shed and the seller's
/// pull-loop guard while its own upstream open for the blob is in progress
/// (#2224). The collapse also carries refusals that do not
/// clear by waiting (an unconfirmed pool, a chain-stale seller); the assembly's
/// wait budget bounds what those cost.
///
/// Two refusals stay out. `Unfunded`: another provider may reserve a smaller
/// floor and admit the pool, so the caller moves on. A `NotFound` after delivered
/// bytes: the per-signer cap refuses only at admission, and a source that serves
/// some bytes and then refuses must not reset the wait budget on every round.
///
/// On `Some`, this meters the refusal exactly as [`classify_pull_failure`] does but
/// records no `(peer, hash)` suppression (see [`REFUSAL_SUPPRESSION_TTL`]). On
/// `None`, it does nothing, and the caller classifies the failure as usual.
fn record_backpressure_refusal(
    deps: &NodeOriginDeps,
    provider_addr: Address,
    err: &anyhow::Error,
) -> Option<PullVerdict> {
    let verdict = backpressure_verdict(err)?;
    if verdict == PullVerdict::RateLimited {
        deps.metrics.node_upstream_rate_limited();
    } else {
        deps.metrics.node_pull_refused();
        deps.metrics.node_pull_refused_unattributable();
    }
    debug!(%provider_addr, error = %err, "node-origin: upstream refused a leg for backpressure; not suppressing it, as the refusal usually clears with time");
    Some(verdict)
}

/// The pure half of [`record_backpressure_refusal`]: the backpressure verdict
/// `err` carries, or `None` when it is not backpressure.
fn backpressure_verdict(err: &anyhow::Error) -> Option<PullVerdict> {
    let verdict = pull_verdict(err);
    match verdict {
        PullVerdict::RateLimited => Some(verdict),
        PullVerdict::Refused(RefusalVerdict::Transient) => {
            let at_admission = err.downcast_ref::<UpstreamRefused>().is_some_and(|r| {
                r.before_delivery() && !matches!(r.error(), StreamError::Unfunded)
            });
            at_admission.then_some(verdict)
        }
        _ => None,
    }
}

/// Record that a ranged assembly dropped `pk`, the only holder of a
/// still-missing range, after it refused `waits` backpressure waits in a row with
/// no gap progress (#2178).
///
/// By this point the refusal has outlasted the time this node's own other pulls
/// need to pay and release the holder's per-signer cap, so it is probably not
/// ours. Suppress the `(peer, hash)` pair for [`REFUSAL_SUPPRESSION_TTL`], so the
/// next miss on the hash does not spend the whole wait budget on it again. Score
/// nothing: a refusal is still an answer.
fn record_backpressure_exhausted(
    deps: &NodeOriginDeps,
    pk: PublicKey,
    hash_bytes: [u8; 32],
    waits: u32,
) {
    deps.metrics.node_pull_backpressure_exhausted();
    deps.negative_cache.record_failure_with_ttl(
        DhtNodeId::from_bytes(*pk.as_bytes()),
        DhtHash::from_bytes(hash_bytes),
        REFUSAL_SUPPRESSION_TTL,
    );
    warn!(
        peer = %pk,
        hash = %Hash::from(hash_bytes),
        waits,
        "node-origin: the only holder of a still-missing range kept refusing for \
         backpressure; dropping it and ending the assembly short"
    );
}

/// Classify a failed pull and fold the appropriate (or no) reputation outcome,
/// shared by the buffered and window-paced paths (#856). Buyer-side faults are
/// exonerated (don't tar the provider); a refusal is exonerated too (#1144 — a
/// peer that answers is reachable, whatever it answers); a transport-level
/// rate-limit shed is exonerated the same way (#1986); a hash mismatch is
/// `Corruption`; everything else is `Unreachable`.
///
/// [`pull_verdict`] makes the decision; this acts on it, and RETURNS it so the
/// caller can act on it too (#1560). The two consumers want different halves of the
/// same answer: this function asks "what does this failure say about the PEER?" and
/// spends the reputation/suppression/lane remedies accordingly, while the caller
/// asks "what may we tell our own client?" and folds the verdict into a
/// [`PullMiss`]. Returning it is what stops the second question being answered by
/// silence: without it every non-hit looks identical to the serve path, and a fault in
/// this node is signed to a client as a clean `NotFound` about the content.
///
/// A caller that has already answered on the wire may drop the verdict: by then
/// the `StreamResponse` is signed `ok: true` and sent, so the failure is an abort, not a
/// refusal code, and there is no answer left to pick. A caller that has NOT yet answered
/// owes the verdict a [`PullMiss`]; dropping it there signs this node's own fault to a
/// client as an absent blob (#1560).
///
/// `pool_id` names the buyer pool the pull was paying from, or `None` for the failures that
/// happen before there is one to pay from (a pool open that never completed, a local
/// binding-signature fault). It is `Option` rather than plumbed unconditionally because the
/// distinction is real: only a pull that presented a voucher can have one rejected, so only
/// those sites can reach [`PullVerdict::OurDeadLane`] and name the pool to suppress against.
// The tracing macros inflate the cognitive-complexity metric past threshold.
#[allow(clippy::cognitive_complexity)]
fn classify_pull_failure(
    deps: &NodeOriginDeps,
    pk: PublicKey,
    provider_addr: Address,
    hash_bytes: [u8; 32],
    pool_id: Option<B256>,
    err: &anyhow::Error,
) -> PullVerdict {
    let suppress = |ttl: Option<Duration>| {
        let node = DhtNodeId::from_bytes(*pk.as_bytes());
        let hash = DhtHash::from_bytes(hash_bytes);
        match ttl {
            Some(ttl) => deps.negative_cache.record_failure_with_ttl(node, hash, ttl),
            None => deps.negative_cache.record_failure(node, hash),
        }
    };

    let verdict = pull_verdict(err);
    match verdict {
        // OUR ceiling, not the provider's fault — it may legitimately serve larger blobs to
        // nodes configured with a higher `max_blob_size`. Metered, not scored (#1895). The
        // pull ends once no room is left under the cap on bytes held, so we paid the
        // upstream for about the cap's worth (each leg widens to whole chunk groups and
        // carries its proof), never for the peer's claim.
        PullVerdict::Oversize => {
            deps.metrics.node_pull_too_large();
            debug!(%provider_addr, error = %err, "node-origin: pull ended at our cap on bytes held for the blob");
        }
        // The provider quoted above our rate ceiling (#1375). We refused before paying.
        // Metered like `Oversize` so the refusal is operator-visible, then suppressed (as
        // `OurDeadline` does, NOT `Oversize`, which only meters): the quote is a lasting
        // fact about this (peer, hash) — asking again gets the same rate.
        // Reputation-neutral: the ceiling is our policy, so we do not tar the peer.
        PullVerdict::RateCeiling => {
            deps.metrics.node_pull_rate_above_ceiling();
            suppress(Some(REFUSAL_SUPPRESSION_TTL));
            debug!(%provider_addr, error = %err, "node-origin: upstream quoted above our rate ceiling; refused before paying, suppressing the pair");
        }
        // A possibly mis-sized local budget, not evidence the provider is unreachable
        // (#857). Unscored — but NOT ignored (#1145 review).
        //
        // Exonerating and doing nothing are different things, and collapsing them left the
        // cheapest griefer in the protocol unanswered. A peer that answers discovery
        // honestly (a holder, low rate, low RTT → ranks #1), accepts the stream, signs a
        // valid `StreamResponse`, and then sends NOTHING lands here — our deadline fired, so
        // it is `OurDeadline`. It was then neither scored nor suppressed, so it stayed
        // top-ranked and burned a full budget on EVERY subsequent miss, for every hash,
        // forever, at zero cost to itself. Refusal suppression above closes exactly that hole
        // for refusals ("a peer that advertises everything and serves nothing burned a candidate
        // slot on every miss forever"), left open one stage over for a peer that does not
        // even bother to answer.
        //
        // Suppression is the instrument that fits: scoped to (peer, hash), TTL'd, and
        // reputation-neutral — so it costs an honest-but-slow peer one TTL and costs a
        // silent one its permanent free lunch, without broadcasting a judgement about either.
        // That neutrality is what lets it be applied to a verdict we cannot attribute: we
        // are not saying the peer is bad, only that we will not keep waiting on it.
        PullVerdict::OurDeadline => {
            deps.metrics.node_pull_timeout();
            suppress(Some(REFUSAL_SUPPRESSION_TTL));
            debug!(%provider_addr, error = %err, "node-origin: pull hit our local deadline; suppressing briefly, not tarring upstream reputation");
        }
        // A throughput-floor abort is non-attributable (#1797), the same class as
        // `OurDeadline`: a stream that falls below the floor may be slow because of the link,
        // congestion, or our own slow consumption, none of which the peer can be blamed for,
        // and a throughput signal is spoofable in both directions (ADR 005 §Non-empty, ADR
        // 008). So it is metered and the `(peer, hash)` pair is suppressed — which stops a
        // peer that accepts a stream and then stalls from burning a candidate slot on every
        // miss — but no `Outcome` is recorded and reputation is untouched. `PullStalled` and
        // `PullTimeout` stay distinct metrics; the only difference from `OurDeadline` here is
        // the counter.
        PullVerdict::Stalled => {
            deps.metrics.node_pull_stalled();
            suppress(Some(REFUSAL_SUPPRESSION_TTL));
            debug!(%provider_addr, error = %err, "node-origin: upstream fell below the throughput floor; suppressing briefly, not tarring upstream reputation");
        }
        // The peer shed us at the transport with `APP_ERR_RATE_LIMITED` (#1986): the same
        // event as a handler-level load-shed `NotFound`, one layer down, and it earns the
        // same remedy. Suppressing the `(peer, hash)` pair briefly stops a shedding peer
        // from burning a candidate slot on every retry of this miss; scoring it would tar
        // a peer for honestly saying "not now" — and, for the node-wide `global-full`
        // layer, tar every peer probing it in that window at once.
        PullVerdict::RateLimited => {
            deps.metrics.node_upstream_rate_limited();
            suppress(Some(REFUSAL_SUPPRESSION_TTL));
            debug!(%provider_addr, error = %err, ttl = ?REFUSAL_SUPPRESSION_TTL, "node-origin: upstream shed the pull at the transport (rate-limited); suppressing briefly, not tarring upstream reputation");
        }
        // The peer refused this node's request timestamp. Not scored: the usual cause is
        // this node's clock, and then every upstream refuses alike. Suppressed briefly, as
        // for a shed: the code is unsigned, so a peer that never serves could otherwise
        // send it at will and keep winning selection on a neutral score.
        PullVerdict::TimestampRejected => {
            record_upstream_timestamp_rejected(
                &deps.metrics,
                &deps.negative_cache,
                pk,
                hash_bytes,
                "pull",
                err,
            );
        }
        // Our payment-side fault — the provider is not scored (#857). What separates this arm
        // from the retryable one below is what it costs the LANE.
        //
        // This lane can no longer pay, but the shared pool DEPOSIT is still escrowed: a
        // desync, a drained-cap balance, a mis-addressed voucher. The pool row is the handle
        // on that money (the recovery sweeps enumerate the store), so it is KEPT and the
        // provider is suppressed instead of the row being deleted. `warn!`, not `debug!`, for
        // the same reason the local-fault arm is: at the default `RUST_LOG=info` a `debug!`
        // is invisible, and money is at stake.
        PullVerdict::OurDeadLane(reason) => {
            deps.metrics.node_pull_voucher_rejected();
            wedged_lane(deps, pk, provider_addr, hash_bytes, reason, pool_id);
        }
        // The peer is fine, the fault is our buyer pool: `PoolExhausted` means the deposit we
        // fund the upstream from can no longer cover further credit, cleared by a top-up and a
        // retry. Skip the candidate this once and leave the peer alone — suppressing here would
        // throw away a healthy provider over our own funding gap.
        PullVerdict::OurVoucherRetryable(reason) => {
            deps.metrics.node_pull_voucher_rejected();
            debug!(
                %provider_addr, ?reason, error = %err,
                "node-origin: upstream rejected the voucher but the lane is healthy; \
                 left intact for a retry"
            );
        }
        // A refusal proves the peer is reachable and answering, so it is not `Unreachable`
        // on its own; scoring it `Unreachable` would tar a node exactly as hard for honestly
        // saying it lacks a blob as for being dead (#1144).
        //
        // Exonerating it is not the same as ignoring it, though. Every candidate that got
        // this far answered discovery as a holder, so a refusal is a peer contradicting
        // itself, and recording nothing would let a peer that advertises everything and serves
        // nothing keep winning the ranker and burn a `MAX_PROVIDER_ATTEMPTS` slot on every
        // miss, forever. The negative cache is the right instrument — scoped to (peer, hash),
        // TTL'd, reputation-neutral — and `RefusalVerdict` decides what the suppression is
        // worth: five minutes for a peer that truthfully says the blob is gone, far less for
        // a `NotFound`, which can be a load shed, a stale chain, or a pool the peer has not
        // confirmed yet.
        PullVerdict::Refused(verdict) => {
            deps.metrics.node_pull_refused();
            match verdict {
                RefusalVerdict::DurableMiss => {
                    suppress(None);
                    debug!(%provider_addr, error = %err, "node-origin: upstream declined this blob; negative-caching this (peer, hash) for the full TTL without tarring reputation");
                }
                RefusalVerdict::Transient => {
                    // Metered (#1520). This arm is where a *buyer-side* problem
                    // lands: a seller refusing our pool or signer answers
                    // `Unfunded`, or `NotFound` when the state is one it collapses,
                    // so without a counter here a node whose own deposit cannot
                    // buy anything sees every pull refused with nothing in its
                    // telemetry saying why.
                    deps.metrics.node_pull_refused_unattributable();
                    suppress(Some(REFUSAL_SUPPRESSION_TTL));
                    debug!(%provider_addr, error = %err, ttl = ?REFUSAL_SUPPRESSION_TTL, "node-origin: upstream refused for a reason we cannot attribute to it; briefly suppressing this (peer, hash) without tarring reputation");
                }
                RefusalVerdict::OurFault => {
                    debug!(%provider_addr, error = %err, "node-origin: upstream refused on OUR payment fault; exonerating and leaving it selectable");
                }
            }
        }
        // A broken signer, a bad encode, a bad range, a failed cache store — none of it
        // says anything about the peer, and a node in this state walks the whole candidate
        // list tarring every honest provider it meets with an `Unreachable` (a local EWMA
        // hit; ADR 008 scoring is local-only, with no cross-node propagation) on the
        // strength of its own defect. `warn!`, not `debug!`: a node that cannot sign or
        // store cannot complete a pull, so this is operator-actionable — and it is about US.
        PullVerdict::OurLocalFault => {
            deps.metrics.node_pull_local_fault();
            warn!(
                %provider_addr, error = %format_args!("{err:#}"),
                "node-origin: LOCAL fault during a pull (signer/encode/range/store) — not the \
                 upstream's; exonerating it"
            );
        }
        PullVerdict::LegNoProgress => {
            if let Some(stuck) = err.downcast_ref::<LegNoProgress>() {
                warn_leg_no_progress(&deps.metrics, hash_bytes, Some((pk, provider_addr)), stuck);
            }
            suppress(Some(REFUSAL_SUPPRESSION_TTL));
        }
        PullVerdict::Corruption => {
            debug!(peer = %pk, %provider_addr, error = %err, "node-origin: upstream served corrupt bytes; scoring corruption");
            record_outcome(deps, pk, &Outcome::Corruption);
        }
        PullVerdict::Unreachable => {
            debug!(peer = %pk, %provider_addr, error = %format_args!("{err:#}"), "node-origin: upstream pull failed; scoring unreachable");
            record_outcome(deps, pk, &Outcome::Unreachable);
        }
    }
    verdict
}

/// Meter and log a [`LegNoProgress`] (#2194): a leg that finished cleanly but moved
/// neither frontier. `provider` is the upstream's key and operator address, or
/// `None` for an own-origin leg. The log carries the range, both frontiers and the
/// lane's paid wire, which tell a store fault from a ledger fault.
pub(super) fn warn_leg_no_progress(
    metrics: &crate::metrics::Metrics,
    hash_bytes: [u8; 32],
    provider: Option<(PublicKey, Address)>,
    stuck: &LegNoProgress,
) {
    metrics.node_pull_leg_no_progress();
    warn!(
        hash = %DhtHash::from_bytes(hash_bytes),
        provider = ?provider.map(|(pk, _)| pk),
        provider_addr = ?provider.map(|(_, addr)| addr),
        offset = stuck.offset,
        len = stuck.len,
        paid_frontier = stuck.paid_frontier,
        delivered_frontier = stuck.delivered_frontier,
        paid_wire = stuck.paid_wire,
        "node-origin: a clean leg advanced neither the paid nor the delivered frontier; \
         ending the gap instead of re-paying the range",
    );
}

/// The local reputation for `pk`, as the `f32` the selection score consumes.
/// Reputation is local-only (ADR 008): each node ranks peers from its own
/// observations, with no network aggregation. An unseen peer scores neutral
/// (local `initial_score`), so a cold provider ranks neither favoured nor
/// excluded (ADR 008 §Cold-Start).
#[allow(clippy::cast_possible_truncation)] // reputation ∈ [0,1]; f32 has ample precision for a ranking weight.
fn peer_reputation(deps: &NodeOriginDeps, pk: PublicKey) -> f32 {
    deps.local_rep.score(pk) as f32
}

/// Tracing target of the per-peer reputation event [`record_outcome`] emits on
/// every recorded outcome. The `decdn_node_pull_{success,unreachable,corruption}_total`
/// counters are aggregates; this event names the peer and outcome behind each fold,
/// including ADR 030 region penalties, which have no counter, and the score the peer
/// now holds. Idle decay moves scores without an event. It logs at `debug!`, because
/// a dead peer is opened again on every cache miss. Enable it alone with
/// `RUST_LOG=info,decdn::reputation=debug`. `RUST_LOG` applies at startup only: a
/// config reload replaces the filter with `observability.log_level` and drops the
/// per-target setting.
const REPUTATION_LOG_TARGET: &str = "decdn::reputation";

/// Fold a pull or discovery-open outcome into the local EWMA reputation score (ADR 008
/// §Local Score Calculation) and bump the matching delivery metric.
fn record_outcome(deps: &NodeOriginDeps, pk: PublicKey, outcome: &Outcome) {
    fold_outcome(&deps.local_rep, &deps.metrics, pk, outcome);
}

/// The body of [`record_outcome`], taking the reputation table and the metrics
/// directly so the fold, the metric, and the attribution event are testable
/// without a full [`NodeOriginDeps`].
fn fold_outcome(local_rep: &LocalReputation, metrics: &Metrics, pk: PublicKey, outcome: &Outcome) {
    let score = local_rep.record(pk, *outcome);
    debug!(
        target: REPUTATION_LOG_TARGET,
        peer = %pk, ?outcome, score,
        "node-origin: reputation outcome recorded"
    );
    match *outcome {
        Outcome::Delivered { .. } => metrics.node_pull_success(),
        Outcome::Corruption => metrics.node_pull_corruption(),
        Outcome::Unreachable => metrics.node_pull_unreachable(),
        // Region-latency mismatch (ADR 030) folds into the local score above but
        // has no delivery metric; `Outcome` is `#[non_exhaustive]`, so any future
        // variant likewise records into the score without a metric until an
        // explicit arm lands.
        _ => {}
    }
}

/// Round-trip-time milliseconds as a saturating `u32` for the selection score.
/// A sub-millisecond RTT truncates to 0; the score applies its 1 ms floor.
#[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)] // RTT ≥ 0; saturated below u32::MAX.
fn ms_to_u32(rtt_ms: f64) -> u32 {
    if rtt_ms >= f64::from(u32::MAX) {
        u32::MAX
    } else if rtt_ms <= 0.0 {
        0
    } else {
        rtt_ms as u32
    }
}

/// Count each admitted leg's content into `decdn_bytes_received_total`. For
/// the paid node-to-node pulls only, so an operator's own-origin fill through
/// the same store is not counted as bytes received from peers.
pub(crate) fn counting_received(metrics: &Arc<Metrics>) -> decdn_cache::OnAdmitted {
    let metrics = Arc::clone(metrics);
    Arc::new(move |bytes| metrics.bytes_received(bytes))
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests;

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::cast_possible_truncation
)]
mod store_fault_tests;
