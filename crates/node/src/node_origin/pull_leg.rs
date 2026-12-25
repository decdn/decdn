//! The **pull leg** of the node serve-miss (ADR 037): its discovery and
//! handshake, and the own-origin twin of its pull.
//!
//! The pull leg is the buyer half of the two concurrent legs the orchestration
//! (`serve_via_window_pull_through`) runs on the one serve task; the seller half
//! is [`super::super::handlers::client`]'s `serve_leg`.
//!
//! - [`NodeOrigin::open_pull_leg`] — discovery by voucher-less opens + rank + a
//!   header handshake. Returns the ranked [`PullLegTarget`] (the upstream
//!   `total_bytes` plus the ranked candidates, each with the range-keyed coverage
//!   its open answered), so the orchestration can sign its `StreamResponse` before
//!   either leg streams a byte. Any holder — partial or whole — proves the same
//!   `total_bytes`, so the handshake walks candidates until one answers. Each
//!   discovery open asks for the pull leg's own first leg, so the first holder's
//!   open is that leg, and the target carries it for the pull to adopt (#2063).
//!   The pull itself ([`super::miss_pull::run_pull_leg`]) runs on the client's
//!   acquire loop.
//! - [`run_local_pull_leg`] — the pull from this node's own origin, a single
//!   [`decdn_client::drive`] over an unpaid [`BackendSource`].

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use alloy::primitives::{Address, B256, U256};
use alloy::signers::local::PrivateKeySigner;
use bao_tree::ChunkRanges;
use decdn_bao_range::{AlignedRange, CHUNK_GROUP_BYTES, align_range};
use decdn_cache::{CacheEngine, CacheError, DownstreamWatch, FillError, FillSession, Hash};
use decdn_client::sink::PullReader;
use decdn_client::source::BlobSource as _;
use decdn_client::{
    Cause, CreditPacer, DownstreamFrontier, LegNoProgress, PacingWait, PeerSource, PoolLedger,
    PrimedSource, UpstreamPullHeader, WaitReason, drive,
};

use iroh::{EndpointAddr, PublicKey};
use tokio_util::sync::CancellationToken;
#[cfg(any(test, feature = "test-support"))]
use tracing::Instrument as _;
use tracing::{debug, warn};

use super::CacheStore;
use super::backend_source::BackendSource;
#[cfg(any(test, feature = "test-support"))]
use super::miss_pull::run_pull_leg;
use super::timed_source::{TimedReader, timed_open};
use super::{
    Discovery, EconGate, HeldOpen, NodeOrigin, NodeOriginDeps, OpenSpec, OpenStreams, OpenTally,
    PullMiss, PullOutcome, bind_upstream_ctx, cached_candidates, classify_pool_open_arm,
    classify_pull_failure, count_u16, coverage_spans, discover, discovery_ctx, economic_ceiling,
    heat_of, lane_ledger, open_and_rank, record_backpressure_refusal, record_pool_open_failure,
};
use crate::dht::negative_cache::Hash as DhtHash;
use crate::dht::routing::NodeId as DhtNodeId;
use crate::handlers::client::PROOF_WAIT_CEILING;
use crate::runtime::QUIC_MAX_IDLE_TIMEOUT;
use crate::selection::{Candidate, MAX_PROVIDER_ATTEMPTS, POOL_OPEN_CALLER_BUDGET};
use decdn_client::PoolContext;

/// What a header handshake learns: the proven size, its proof, and the pull it
/// opened for the first leg, if it kept one.
type Handshake = (
    u64,
    Option<decdn_protocol::SizeProof>,
    Option<PrimedHandshake>,
);

/// A discovered, ranked pull plan for one serve-miss: the `total_bytes` the caller
/// needs to sign its `StreamResponse`, plus the RANKED candidate list (each
/// carrying the range-keyed `coverage` its open answered, #1506) the pull
/// assembles the blob from. Discovery + rank happen here, and the result is
/// handed to [`super::miss_pull::run_pull_leg`], which pulls each holder's covered blocks on a
/// lane of its own.
pub(crate) struct PullLegTarget {
    /// The content length, from the header handshake against the first openable
    /// candidate and proven by [`Self::size_proof`]. Only the true size proves,
    /// so it is the same whichever holder answered.
    pub(crate) total_bytes: u64,
    /// The upstream's proof of `total_bytes`, verified by the handshake's open.
    /// The serving node keeps it and serves it on its own response before it
    /// holds the tail.
    pub(crate) size_proof: Option<decdn_protocol::SizeProof>,
    /// The served client's namespace, threaded onto every lane (ADR 005), big-endian.
    namespace_id: [u8; 32],
    /// The node the serve answers. It is never a candidate, in the first walk
    /// or in the miss pull's rediscovery round.
    requester: [u8; 32],
    /// The ranked candidates (best-first), each with its open-confirmed
    /// `coverage`. The pull plans the missing range across these and opens
    /// one payment lane per holder.
    candidates: Vec<Candidate>,
    /// The handshake's pull, opened at the first leg the pull leg is expected to
    /// open, for that leg to adopt (#2063). `None` when the handshake kept no
    /// first-leg pull: no prime or proven size, or no predictable leg.
    primed: Option<PrimedHandshake>,
}

impl PullLegTarget {
    /// How many ranked candidates the pull plans over.
    pub(crate) const fn candidate_count(&self) -> usize {
        self.candidates.len()
    }

    /// The part of `gap` no candidate covers ([`super::miss_pull::uncovered`]),
    /// judged against the handshake's proven `total_bytes`.
    pub(crate) fn uncovered(&self, gap: &ChunkRanges) -> ChunkRanges {
        let coverages: Vec<decdn_protocol::Coverage> =
            self.candidates.iter().map(|c| c.coverage.clone()).collect();
        super::miss_pull::uncovered(gap, self.total_bytes, &coverages)
    }

    /// The target's parts for the pull, and the handshake's primed pull.
    pub(super) fn into_parts(self) -> (PullLegParts, Option<PrimedHandshake>) {
        let Self {
            total_bytes,
            size_proof,
            namespace_id,
            requester,
            candidates,
            primed,
        } = self;
        (
            PullLegParts {
                total_bytes,
                size_proof,
                namespace_id,
                requester,
                candidates,
            },
            primed,
        )
    }

    /// Keep the handshake's primed pull only when this serve drives the pull it
    /// was cut for: an owning claim over exactly `prime`'s range. Any other claim
    /// (an attach, or a mixed remainder) starts its pull elsewhere, so the pull
    /// is closed now rather than left idle on the upstream.
    pub(crate) fn keep_prime_for(&mut self, owns: bool, pull_range: Option<(u64, u64)>) {
        let keep = self.primed.as_ref().is_some_and(|primed| {
            owns && pull_range == Some((primed.prime.offset, primed.prime.len))
        });
        if !keep && self.primed.take().is_some() {
            debug!("node-origin: the serve does not own the primed pull's range; closing it");
        }
    }
}

/// A [`PullLegTarget`] without its primed pull: what the pull needs from it.
pub(super) struct PullLegParts {
    /// The proven content length.
    pub(super) total_bytes: u64,
    /// Its proof.
    pub(super) size_proof: Option<decdn_protocol::SizeProof>,
    /// The served client's namespace, big-endian.
    pub(super) namespace_id: [u8; 32],
    /// The node the serve answers, never a holder.
    pub(super) requester: [u8; 32],
    /// The ranked candidates, best first.
    pub(super) candidates: Vec<Candidate>,
}

/// What the pull leg is expected to open first, known before the upstream
/// handshake: the request it pulls and the first pacing window. The handshake
/// opens exactly that leg rather than a whole-blob open it drops (#2063). The
/// upstream treats every open as real (it signs, claims a fill, and on a miss
/// starts its own origin draw), so a dropped handshake open costs it a
/// throwaway fill and delays the real one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PrimeLeg {
    /// The pull's content offset.
    pub(crate) offset: u64,
    /// The pull's content length; `0` is to the blob's end.
    pub(crate) len: u64,
}

impl PrimeLeg {
    /// The prime for a pull of `[offset, +len)` paced by a [`CreditPacer`].
    pub(crate) const fn new(offset: u64, len: u64) -> Self {
        Self { offset, len }
    }

    /// The first draw [`CreditPacer`] allows once the downstream stream holds the
    /// credit of a payer's first payment, one chunk: the content that one chunk of
    /// wire covers from `start`, floored to a chunk group, plus
    /// [`decdn_client::PULL_AHEAD_BYTES`]. A payer that pays more than one chunk at
    /// first draws a larger leg, and the drive then opens its own leg instead of
    /// adopting the primed pull.
    fn first_draw(start: u64, total_bytes: u64) -> u64 {
        let paid = decdn_client::sink::content_paid_frontier(
            start,
            total_bytes,
            decdn_protocol::client::CHUNK_BYTES,
        );
        paid.saturating_sub(start)
            .saturating_add(decdn_client::PULL_AHEAD_BYTES)
    }

    /// The first leg the pull leg's first run opens on a node holding none of
    /// the range, if that run goes to a source with `coverage` and the blob is
    /// `total_bytes` long, or `None` when the source does not cover the pull's
    /// first block. The run is the source's contiguous covered span from that
    /// block, cut to the request; the leg is the run cut to the window and to
    /// the cap on held bytes `max_blob_size_bytes` (`0` = none), as
    /// [`decdn_client::first_leg`] cuts it for a store holding none of the blob.
    /// A node that holds other parts of the blob has less room under the cap,
    /// so its first leg can be shorter than this one; the drive then does not
    /// adopt the primed pull and opens its own leg.
    fn predicted_leg(
        &self,
        total_bytes: u64,
        coverage: &decdn_protocol::Coverage,
        max_blob_size_bytes: u64,
    ) -> Option<AlignedRange> {
        let block_bytes = decdn_protocol::discovery_block_bytes();
        let start = self.offset - self.offset % CHUNK_GROUP_BYTES;
        let request_end = if self.len == 0 {
            total_bytes
        } else {
            // `saturating_add`, not `checked_add`: an overflowing end (a request
            // may ask for a `self.len` near `u64::MAX`) primes a first leg too;
            // the `.min(total_bytes)` below clamps it back down regardless of
            // how far the raw sum overshot.
            self.offset
                .saturating_add(self.len)
                .div_ceil(CHUNK_GROUP_BYTES)
                .saturating_mul(CHUNK_GROUP_BYTES)
                .min(total_bytes)
        };
        let first_block = u32::try_from(start / block_bytes).ok()?;
        if start >= request_end || !coverage.covers(first_block) {
            return None;
        }
        let blocks = decdn_protocol::num_blocks(total_bytes);
        let mut last_block = first_block;
        while last_block.saturating_add(1) < blocks && coverage.covers(last_block + 1) {
            last_block += 1;
        }
        let span_end = (u64::from(last_block) + 1)
            .saturating_mul(block_bytes)
            .min(request_end);
        let mut draw = (span_end - start).min(Self::first_draw(start, total_bytes));
        if max_blob_size_bytes > 0 {
            // Predicted for a store holding none of the blob, so the cap's whole
            // worth is room.
            draw = draw.min(max_blob_size_bytes);
        }
        align_range(start, draw, total_bytes).ok()
    }

    /// The span every discovery open of this pull asks for, as
    /// `(byte_offset, byte_len)`: the pull's own range, from the chunk group
    /// its offset falls in, cut to the cap on held bytes `max_blob_size_bytes`
    /// (`0` = none) so a holder's served stream fits under the cap. The open
    /// needs no blob size: a holder clamps a range that runs past the blob's
    /// end. A served stream of this span starts where
    /// [`Self::predicted_leg`] starts and runs at least to its end, so the
    /// first run adopts it, narrowed to its leg. The empty blob is asked for
    /// whole, as a holder serves it only whole.
    pub(crate) fn open_span(&self, hash: [u8; 32], max_blob_size_bytes: u64) -> (u64, u64) {
        if hash == decdn_protocol::EMPTY_ROOT {
            return (0, 0);
        }
        let start = self.offset - self.offset % CHUNK_GROUP_BYTES;
        let len = if self.len == 0 {
            0
        } else {
            self.offset
                .saturating_add(self.len)
                .div_ceil(CHUNK_GROUP_BYTES)
                .saturating_mul(CHUNK_GROUP_BYTES)
                - start
        };
        let len = match (len, max_blob_size_bytes) {
            (len, 0) => len,
            (0, cap) => cap,
            (len, cap) => len.min(cap),
        };
        (start, len)
    }

    /// The index into `coverages` of the best-ranked candidate that covers the
    /// pull's first block, or `None` when none does. The pull starts that
    /// holder first, so its first leg is the pull's own first leg.
    fn first_run_source(&self, coverages: &[decdn_protocol::Coverage]) -> Option<usize> {
        let block = u32::try_from(self.offset / decdn_protocol::discovery_block_bytes()).ok()?;
        coverages.iter().position(|coverage| coverage.covers(block))
    }
}

/// The order the header handshake visits the ranked candidates, as indices
/// into them: with a `prime`, the candidate the pull starts first
/// ([`PrimeLeg::first_run_source`]) comes first, so the handshake's primed pull
/// is the one its first leg adopts; the rest follow in rank order. Without a
/// prime, or a candidate covering the prime's first block, the order is the
/// rank order.
fn handshake_order(coverages: &[decdn_protocol::Coverage], prime: Option<PrimeLeg>) -> Vec<usize> {
    let mut order: Vec<usize> = (0..coverages.len()).collect();
    let first = prime.and_then(|prime| prime.first_run_source(coverages));
    if let Some(first) = first {
        order.retain(|&ix| ix != first);
        order.insert(0, first);
    }
    order
}

/// The header handshake's range for a candidate advertising `coverage` of a
/// blob of `total_bytes`, when its size is proven: the first chunk group of the
/// first discovery block it covers, as `(offset, len)`, or `None` when it covers
/// none of the blob. A partial holder's refusal proves no size; its range is then
/// the first chunk group of the first block it names, and the holder clamps a
/// group that runs past the blob's end.
fn covered_handshake_range(
    coverage: &decdn_protocol::Coverage,
    total_bytes: Option<u64>,
) -> Option<(u64, u64)> {
    let blocks = total_bytes.map_or(u32::MAX, decdn_protocol::num_blocks);
    let first = coverage.covered_blocks().find(|&block| block < blocks)?;
    let start = u64::from(first).checked_mul(decdn_protocol::discovery_block_bytes())?;
    match total_bytes {
        Some(total) => (start < total).then(|| (start, CHUNK_GROUP_BYTES.min(total - start))),
        None => Some((start, CHUNK_GROUP_BYTES)),
    }
}

/// The lane a primed pull is paid through, apart from the pull itself: the
/// facts the pull checks before it parks the pull on that holder's lane.
#[derive(Debug, Clone)]
struct PrimeKey {
    /// The index, in the ranked candidates, of the source the pull is open to.
    candidate_ix: usize,
    /// The pool the pull pays from.
    pool_id: B256,
    /// The lane ledger the pull pays through.
    ledger: Arc<PoolLedger>,
    /// The predicted first leg the pull serves ([`PrimeLeg::predicted_leg`]).
    range: AlignedRange,
    /// When the pull opened. [`PrimedSource`] measures the pull's age from it.
    opened_at: tokio::time::Instant,
}

impl PrimeKey {
    /// Whether the pull pays from `pool_id` through `ledger`. A pull parked on
    /// another lane would be paid against a watermark that lane does not read,
    /// so it would pay twice.
    fn paid_through(&self, pool_id: B256, ledger: &Arc<PoolLedger>) -> bool {
        self.pool_id == pool_id && Arc::ptr_eq(&self.ledger, ledger)
    }
}

/// The handshake's live pull of the pull leg's predicted first leg, parked on
/// its holder's lane for the first leg to adopt: the candidate's discovery
/// stream, adopted on its lane, or the handshake's own open.
pub(crate) struct PrimedHandshake {
    /// The lane the pull is paid through.
    key: PrimeKey,
    /// The pull leg the pull was cut for.
    prime: PrimeLeg,
    /// The range the live pull serves: the predicted first leg, or a longer
    /// range from the same start, which the adopting open narrows to the leg.
    pull_range: AlignedRange,
    /// The pull's signed response header.
    header: UpstreamPullHeader,
    /// The live pull, timed from the start of the handshake open.
    reader: TimedReader<PullReader>,
}

impl PrimedHandshake {
    /// The index, in the ranked candidates, of the holder the pull is open to.
    pub(super) const fn candidate_ix(&self) -> usize {
        self.key.candidate_ix
    }

    /// Whether the pull pays from `pool_id` through `ledger`
    /// ([`PrimeKey::paid_through`]).
    pub(super) fn paid_through(&self, pool_id: B256, ledger: &Arc<PoolLedger>) -> bool {
        self.key.paid_through(pool_id, ledger)
    }

    /// Whether the pull's first leg over `ranges` of `store` is the leg the
    /// handshake predicted, for a blob of `total_bytes` under the cap on held
    /// bytes `max_blob_size_bytes`. The prediction assumes the store holds none
    /// of the range; a store that holds part of it cuts another first leg, and
    /// the pull is then closed rather than adopted.
    pub(super) async fn opens_first(
        &self,
        store: &CacheStore,
        ranges: &[(u64, u64)],
        total_bytes: u64,
        max_blob_size_bytes: u64,
    ) -> bool {
        let start = self.prime.offset - self.prime.offset % CHUNK_GROUP_BYTES;
        match decdn_client::first_leg(
            store,
            ranges,
            PrimeLeg::first_draw(start, total_bytes),
            max_blob_size_bytes,
        )
        .await
        {
            Ok(leg) => leg.as_ref() == Some(&self.key.range),
            Err(err) => {
                warn!(
                    error = %format!("{err:#}"),
                    "node-origin: the store read to match the primed handshake leg failed; \
                     closing it"
                );
                false
            }
        }
    }

    /// Park the pull on `source` for the first open of its range of `hash`
    /// ([`PrimedSource::prime`]); an open of any other range closes it.
    pub(super) fn park_on<S>(self, source: &PrimedSource<S>, hash: [u8; 32])
    where
        S: decdn_client::BlobSource<Reader = TimedReader<PullReader>>,
    {
        source.prime(
            hash,
            self.pull_range,
            self.header,
            self.reader,
            self.key.opened_at,
        );
    }
}

/// The injected wait for [`CreditPacer`]'s `Wait` and `WaitForMinDraw`: resolve once the serve leg's paid
/// frontier moves past, or the nearest serve demand differs from, what the decision read
/// ([`DownstreamWatch::past`], which owns the #1673 arm-then-recheck). Also the
/// reader `drive` paces against, so the decision and the wait always read the same
/// frontiers.
pub(super) struct DownstreamWait {
    /// The blob the pull fills, for the long-pause warning.
    hash: Hash,
    /// The session's downstream frontiers.
    watch: DownstreamWatch,
    /// Bumps `node_pull_through_window_paused` on each window-full pause — the pull
    /// hit its ADR 037 window and is waiting for the downstream frontier to advance
    /// (payment, or delivery for an exclusive fill) or a serve leg to park at its
    /// frontier — and `node_pull_through_min_draw_waits` on
    /// each pause for the minimum draw. Records each pause's length in
    /// `node_pull_through_wait_seconds`, a cancelled pause included.
    metrics: Arc<crate::metrics::Metrics>,
    /// The pull's no-progress clock, held for each pause: a pull that waits on
    /// its downstream payer waits on no source.
    clock: Option<Arc<decdn_client::ProgressClock>>,
    /// The fill is exclusive, so the pull also waits for its client to read.
    exclusive: bool,
}

/// How long one window-paced pause runs before [`DownstreamWait`] logs a warning.
/// The pause keeps waiting after the warning: a payer that stalls is the serve
/// leg's to end, not the pull's.
///
/// An exclusive fill logs at debug level instead. Its frontier moves once per
/// origin read delivered, so a healthy client that paid ahead and reads slowly
/// holds the pull this long.
///
/// The threshold exceeds the time a serve leg needs to notice a vanished payer.
/// The serve leg of a payer that vanishes without a `CONNECTION_CLOSE` ends at the
/// QUIC idle timeout ([`QUIC_MAX_IDLE_TIMEOUT`]) or at the proof-wait ceiling
/// ([`PROOF_WAIT_CEILING`]). The end of the last serve leg then cancels the pull.
/// So a pause that reaches the warning means a live serve leg holds the pull.
const PULL_WAIT_WARN_AFTER: Duration = Duration::from_secs(45);

/// The least time [`PULL_WAIT_WARN_AFTER`] keeps above each of its two ceilings: the
/// QUIC idle timeout and the proof-wait ceiling. A serve leg ends a few seconds after
/// its ceiling passes, and its end must then reach the pull.
const PULL_WAIT_WARN_MARGIN: Duration = Duration::from_secs(10);

const _: () = assert!(
    PULL_WAIT_WARN_AFTER.as_secs()
        >= QUIC_MAX_IDLE_TIMEOUT.as_secs() + PULL_WAIT_WARN_MARGIN.as_secs()
        && PULL_WAIT_WARN_AFTER.as_secs()
            >= PROOF_WAIT_CEILING.as_secs() + PULL_WAIT_WARN_MARGIN.as_secs(),
    "PULL_WAIT_WARN_AFTER must exceed the QUIC idle timeout and the proof-wait ceiling \
     by PULL_WAIT_WARN_MARGIN, or a vanished payer trips the warning"
);

impl DownstreamWait {
    /// A wait over `session`'s downstream frontiers, for a pull of `hash`.
    pub(super) fn for_session(
        session: &FillSession,
        hash: Hash,
        metrics: Arc<crate::metrics::Metrics>,
    ) -> Self {
        Self {
            hash,
            watch: session.downstream_watch(),
            metrics,
            clock: None,
            exclusive: session.is_exclusive(),
        }
    }

    /// The same wait, holding `clock` for each pause.
    #[must_use]
    pub(super) fn holding(mut self, clock: Arc<decdn_client::ProgressClock>) -> Self {
        self.clock = Some(clock);
        self
    }

    /// The live downstream frontiers, as the pacer reads them.
    pub(super) fn frontier(&self) -> DownstreamFrontier {
        DownstreamFrontier {
            served_paid: self.watch.served_paid(),
            serve_demand: self.watch.serve_demand(),
        }
    }
}

impl PacingWait for DownstreamWait {
    fn wait(
        &self,
        observed: DownstreamFrontier,
        reason: WaitReason,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        // Count the pause by its reason, independent of whether we then park or
        // short-circuit on a raced advance.
        match reason {
            WaitReason::WindowFull => self.metrics.node_pull_through_window_paused(),
            WaitReason::MinDraw => self.metrics.node_pull_through_min_draw_waits(),
        }
        Box::pin(async move {
            // Records on drop, so a pause its leg cancels is observed too.
            let _timer = PauseTimer {
                started: tokio::time::Instant::now(),
                metrics: &self.metrics,
            };
            let _hold = self.clock.as_deref().map(decdn_client::ProgressClock::hold);
            let mut past =
                std::pin::pin!(self.watch.past(observed.served_paid, observed.serve_demand));
            if tokio::time::timeout(PULL_WAIT_WARN_AFTER, &mut past)
                .await
                .is_err()
            {
                if self.exclusive {
                    debug!(
                        hash = %self.hash,
                        ?reason,
                        frontier = observed.served_paid,
                        serve_demand = observed.serve_demand,
                        waited_secs = PULL_WAIT_WARN_AFTER.as_secs(),
                        "pull still paused on its delivery window; its client reads slowly \
                         or stopped",
                    );
                } else {
                    warn!(
                        hash = %self.hash,
                        ?reason,
                        served_paid = observed.served_paid,
                        serve_demand = observed.serve_demand,
                        waited_secs = PULL_WAIT_WARN_AFTER.as_secs(),
                        "pull still paused on its downstream frontiers; a stalled payer or a \
                         pacing regression holds it",
                    );
                }
                past.await;
            }
        })
    }
}

/// Records one pause's length in `node_pull_through_wait_seconds` when it drops:
/// at the end of the wait, or when the leg cancels the wait.
struct PauseTimer<'a> {
    /// When the pause started.
    started: tokio::time::Instant,
    /// The histogram's home.
    metrics: &'a crate::metrics::Metrics,
}

impl Drop for PauseTimer<'_> {
    fn drop(&mut self) {
        self.metrics.node_pull_through_wait(self.started.elapsed());
    }
}

/// Whether an own-origin leg's terminal error is a code bug
/// ([`CacheError::Internal`] anywhere in its chain): an encode panic or a broken
/// reader invariant. A store fault ([`CacheError::Store`], such as a full disk)
/// is not one.
fn is_internal_fault(err: &anyhow::Error) -> bool {
    err.chain().any(|cause| {
        matches!(
            cause.downcast_ref::<CacheError>(),
            Some(CacheError::Internal(_))
        )
    })
}

/// The candidate-cache candidates for `target`, when their coverage spans the
/// blob.
///
/// A cached list that cannot span the blob is no hit for the miss pull: a
/// partial holder can win the handshake, and the blocks no cached holder covers
/// would then stay unfilled (#2195). The caller's cold path re-runs discovery, and
/// its open round adds the directory's origins when the discovered holders do not
/// span the blob. The entry is not invalidated here: that open round overwrites
/// it.
async fn spanning_cached_candidates(
    deps: &NodeOriginDeps,
    target: DhtHash,
    hash: Hash,
    requester: [u8; 32],
) -> Option<Vec<Candidate>> {
    let mut cached = cached_candidates(deps, target).await?;
    cached.retain(|candidate| candidate.node_id != requester);
    if coverage_spans(*hash.as_bytes(), &cached) {
        return Some(cached);
    }
    debug!(
        %hash,
        cached = cached.len(),
        "node-origin: candidate-cache entry does not span the blob; running a fresh lookup"
    );
    None
}

/// Where the pull leg's last candidate list came from (#2366).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum CandidateSource {
    /// No list: pull-through is not provisioned, or discovery named nobody.
    #[default]
    None,
    /// A candidate-cache entry whose coverage spans the blob.
    Cache,
    /// The DHT lookup's answer.
    Dht,
    /// The origin directory, as the fallback for a DHT answer that is empty
    /// once the requester is dropped.
    Directory,
}

impl CandidateSource {
    /// The `source` value a serve-miss refusal's log line records.
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Cache => "cache",
            Self::Dht => "dht",
            Self::Directory => "directory",
        }
    }
}

/// What the pull leg's walk saw before it ended without a target (#2366).
///
/// A serve-miss refusal on the `pull_leg_miss` path records every field, so
/// the fleet's info-level log says which stage left the walk empty: nobody
/// discovered, every candidate skipped or unreachable, holders that do not
/// span the blob, or handshakes that all failed. Counts saturate at
/// `u16::MAX`; the open fan-out and the attempt budget keep them far below it.
///
/// `source` and `discovered` describe the last candidate list the walk built.
/// A candidate-cache hit that fails its handshakes and falls through to a fresh
/// lookup reports that lookup's source; `handshakes` counts both walks.
/// `skipped` and `opened` also count the origin-directory supplement round,
/// whose peers are not in `discovered`, so they can exceed it. An open the
/// round drops at its early stop counts in `opened` only. `holders` and
/// `spans` describe the candidates the handshake walk has, after the
/// requester drop.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) struct PullLegTrail {
    /// Where the last candidate list came from.
    pub(crate) source: CandidateSource,
    /// Providers in that list after the requester drop. A DHT answer is also
    /// negative-cache filtered by the lookup; a directory list is not, so its
    /// suppressed peers count here and in `skipped`.
    pub(crate) discovered: u16,
    /// Peers the discovery rounds skipped before opening: suppressed for the
    /// hash in the negative cache, or wedged as a provider.
    pub(crate) skipped: u16,
    /// Discovery opens the rounds sent.
    pub(crate) opened: u16,
    /// Opens that failed: a timeout, a failed dial, a dropped connection, or
    /// the open's ceiling.
    pub(crate) unreachable: u16,
    /// Opens refused by a peer that holds no block of the blob.
    pub(crate) absent: u16,
    /// Opens dropped on this node's own policy: shed by the peer's rate
    /// limiter, a refused timestamp, an answer that does not verify, a quote
    /// above `max_rate_per_mb`, or a peer with no operator address.
    pub(crate) dropped: u16,
    /// Candidates the handshake walk has: admitted by the rounds, less the
    /// requester.
    pub(crate) holders: u16,
    /// Whether those candidates' coverage union spans the blob.
    pub(crate) spans: bool,
    /// Candidates the handshake walks tried.
    pub(crate) handshakes: u16,
    /// Why the last handshake failed, or `None` when none ran.
    pub(crate) last_fault: Option<&'static str>,
}

impl PullLegTrail {
    /// The trail of a walk that saw nothing.
    pub(crate) const EMPTY: Self = Self {
        source: CandidateSource::None,
        discovered: 0,
        skipped: 0,
        opened: 0,
        unreachable: 0,
        absent: 0,
        dropped: 0,
        holders: 0,
        spans: false,
        handshakes: 0,
        last_fault: None,
    };
}

/// A pull leg open that ended without a target: the [`PullMiss`] the serve
/// answers with, and the [`PullLegTrail`] its refusal line records.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PullLegMiss {
    /// The miss the walk is, which decides the wire answer.
    pub(crate) miss: PullMiss,
    /// What the walk saw.
    pub(crate) trail: PullLegTrail,
}

/// How a [`NodeOrigin::pull_for_test`] ended.
#[cfg(any(test, feature = "test-support"))]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TestPull {
    /// The pull leg filled the whole blob into the cache.
    Filled,
    /// The pull leg open ended without a target. The string names the
    /// [`PullMiss`] the serve answers with (`clean_miss`, `below_margin`,
    /// `local_fault`, `funding_needed` or `unfunded`).
    Refused(&'static str),
    /// The pull leg opened, then ended before the blob was whole.
    Ended(String),
}

impl NodeOrigin {
    /// Run the live pull leg for the whole blob `hash` into this node's cache,
    /// as a serve miss runs it, with the downstream frontier already paid to
    /// the blob's end. Test-only: it drives the open, the ranked candidate walk,
    /// the paid miss pull and its funding recovery with no downstream client.
    /// Dropping the returned future cancels the pull, as a finished serve does.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn pull_for_test(&self, hash: Hash) -> TestPull {
        // The span a serve miss runs its pull under, on both runtimes.
        let pull_span = tracing::info_span!("serve_miss_pull", tier = "node", %hash);
        let open = self
            .open_pull_leg(hash, U256::ZERO, Some(PrimeLeg::new(0, 0)), [0u8; 32])
            .instrument(pull_span.clone())
            .await;
        let target = match open {
            Ok(target) => target,
            Err(leg) => return TestPull::Refused(leg.miss.as_str()),
        };
        let Some(deps) = self.deps.get() else {
            return TestPull::Refused(PullMiss::Clean.as_str());
        };
        let total = target.total_bytes;
        let root = bao_tree::blake3::Hash::from(*hash.as_bytes());
        let session = FillSession::new(root, total);
        session.advance_served(total);
        let deps_lock = self.deps_arc();
        let engine = deps.engine.clone();
        let cancel = session.cancel_token().clone();
        let _cancel_on_drop = cancel.clone().drop_guard();
        let thread_session = Arc::clone(&session);
        let joined = tokio::task::spawn_blocking(move || {
            let _entered = pull_span.enter();
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?;
            rt.block_on(run_pull_leg(
                deps_lock,
                target,
                engine,
                hash,
                0,
                total,
                thread_session,
                cancel,
            ));
            Ok::<(), std::io::Error>(())
        })
        .await;
        match (joined, session.outcome()) {
            (Ok(Ok(())), Some(Ok(()))) => TestPull::Filled,
            (Ok(Ok(())), Some(Err(err))) => TestPull::Ended(err.to_string()),
            (Ok(Ok(())), None) => TestPull::Ended("the pull leg recorded no outcome".to_string()),
            (Ok(Err(err)), _) => TestPull::Ended(err.to_string()),
            (Err(err), _) => TestPull::Ended(err.to_string()),
        }
    }
}

impl NodeOrigin {
    /// Discover, rank, and open a lane to the best available provider for
    /// `hash`, returning the bound [`PullLegTarget`] (with the upstream `total_bytes`)
    /// the orchestration hands to [`super::miss_pull::run_pull_leg`].
    ///
    /// Discovery opens a voucher-less `cdn/client/v1` stream on each candidate
    /// that asks for the pull leg's own first span ([`PrimeLeg::open_span`]) and
    /// no upstream work: a holder answers with its signed quote, its proven size
    /// and its coverage, and holds the stream until a voucher or a cancel. The
    /// first run's holder's stream is then that run's first leg, so the
    /// handshake adopts it and parks it in the target for the run (#2063): no
    /// second stream opens. A holder whose stream is not that leg answers the
    /// handshake from its open's proven size, and its stream is cancelled. Every
    /// other stream is cancelled when this returns.
    ///
    /// A candidate with no served stream (a partial holder that does not hold
    /// the span, or a candidate-cache hit) runs the header handshake as a real
    /// open on the upstream that asks it to fill what it lacks: it signs, claims
    /// a fill, and on a miss starts its own origin draw. With a `prime` and a
    /// proven size for the candidate, the handshake opens the pull leg's own
    /// first leg and parks it. Otherwise it opens one chunk group of a block the
    /// candidate advertised, reads the header, and drops the pull; only a
    /// candidate that names no block is asked for the whole blob.
    ///
    /// `requester` is the node the serve answers. It is never a candidate: pulling
    /// from it would hand it back its own bytes, and two nodes that each lack part
    /// of the blob would pull from each other in a loop. An upstream runs no miss
    /// path for this node, a participating operator ([`NodeOrigin::is_participating`]),
    /// so no longer loop forms either.
    ///
    /// The walk is cached-first: a candidate-cache entry that spans the blob is
    /// tried before discovery, and both share one attempt budget. It stops at
    /// the header instead of pulling any bytes.
    ///
    /// # Errors
    ///
    /// The [`PullMiss`] this failure is — unprovisioned, no reachable provider, or
    /// every candidate declined — with the [`PullLegTrail`] of the walk. A
    /// [`PullMiss::LocalFault`] must not be signed to the client as a clean
    /// `NotFound` about the content (#1560).
    #[allow(clippy::too_many_lines)] // one walk: cached candidates, then discovery
    pub(crate) async fn open_pull_leg(
        &self,
        hash: Hash,
        namespace_id: U256,
        prime: Option<PrimeLeg>,
        requester: [u8; 32],
    ) -> Result<PullLegTarget, PullLegMiss> {
        let mut trail = PullLegTrail::EMPTY;
        let Some(deps) = self.deps.get() else {
            return Err(PullLegMiss {
                miss: PullMiss::Clean,
                trail,
            });
        };
        let hash_bytes = *hash.as_bytes();
        let target = DhtHash::from_bytes(hash_bytes);
        let namespace_bytes = namespace_id.to_be_bytes::<32>();
        let mut budget = MAX_PROVIDER_ATTEMPTS;
        let mut attempt_metered = false;
        let mut miss = PullMiss::Clean;
        // Every discovery open asks for the pull leg's first span, so a holder's
        // served stream can be that leg.
        let open_span = prime.map_or((0, 0), |prime| {
            prime.open_span(hash_bytes, deps.config.max_blob_size_bytes)
        });

        if let Some(cached) = spanning_cached_candidates(deps, target, hash, requester).await {
            deps.metrics.candidate_cache_hit();
            deps.metrics.node_pull_attempt();
            attempt_metered = true;
            // A cached list is admitted as it stands, and it spans the blob by
            // construction (`spanning_cached_candidates`).
            trail.source = CandidateSource::Cache;
            trail.discovered = count_u16(cached.len());
            trail.holders = trail.discovered;
            trail.spans = true;
            // A cache hit opened no stream: each handshake opens its own.
            let outcome = self
                .handshake_from_candidates(
                    deps,
                    &cached,
                    hash_bytes,
                    namespace_id,
                    budget,
                    prime,
                    (&mut OpenStreams::default(), open_span),
                )
                .await;
            trail.handshakes = count_u16(outcome.attempts);
            trail.last_fault = outcome.last_fault;
            match outcome.payload {
                Ok((total_bytes, size_proof, primed)) => {
                    return Ok(PullLegTarget {
                        total_bytes,
                        size_proof,
                        namespace_id: namespace_bytes,
                        requester,
                        candidates: cached,
                        primed,
                    });
                }
                Err(failed) => miss = miss.or(failed),
            }
            budget = budget.saturating_sub(outcome.attempts);
            deps.candidate_cache.invalidate(&target);
            if budget == 0 {
                debug!(%hash, "node-origin: candidate-cache candidates exhausted the pull-leg budget");
                return Err(PullLegMiss { miss, trail });
            }
        } else {
            deps.metrics.candidate_cache_miss();
        }

        // `discover` drops the requester before it judges the directory fallback.
        let requester_id = Some(DhtNodeId::from_bytes(requester));
        let discovered = discover(deps, hash_bytes, namespace_id, requester_id).await;
        let attested = discovered.attested;
        let providers = discovered.providers;
        // The trail now describes this list; the cached walk keeps only its
        // handshake count and fault.
        trail.source = discovered.source;
        trail.discovered = count_u16(providers.len());
        let mut tally = OpenTally::default();
        tally.fold_into(&mut trail);
        if providers.is_empty() {
            if !attempt_metered {
                deps.metrics.node_pull_no_providers();
            }
            debug!(%hash, "node-origin: no providers discovered for the pull leg");
            return Err(PullLegMiss { miss, trail });
        }
        if !attempt_metered {
            deps.metrics.node_pull_attempt();
        }
        let ctx = match discovery_ctx(deps).await {
            Ok(ctx) => ctx,
            Err((failed, why)) => {
                trail.last_fault = Some(why);
                return Err(PullLegMiss {
                    miss: miss.or(failed),
                    trail,
                });
            }
        };
        // The pull (#1506) plans over the coverage UNION of these
        // candidates, so the open round must gather holders until their union spans
        // the blob — not stop at a fixed count that could miss the holders of the
        // still-uncovered blocks — and adds the origin-directory candidates when the
        // discovered holders cannot span it (#2195).
        // The origin-directory supplement inside the open round can list the
        // requester too.
        let spec = OpenSpec::new(ctx, namespace_bytes, open_span);
        let Discovery {
            mut ranked,
            mut streams,
        } = open_and_rank(
            deps,
            providers,
            &attested,
            hash_bytes,
            namespace_id,
            &spec,
            &mut tally,
        )
        .await;
        tally.fold_into(&mut trail);
        ranked.retain(|candidate| candidate.node_id != requester);
        // The requester can answer the directory supplement's open as a
        // holder; the walk drops it, so the trail counts what the walk has.
        trail.holders = count_u16(ranked.len());
        trail.spans = coverage_spans(hash_bytes, &ranked);
        let outcome = self
            .handshake_from_candidates(
                deps,
                &ranked,
                hash_bytes,
                namespace_id,
                budget,
                prime,
                (&mut streams, open_span),
            )
            .await;
        // Every stream the handshake did not adopt is cancelled here.
        drop(streams);
        trail.handshakes = trail.handshakes.saturating_add(count_u16(outcome.attempts));
        if outcome.last_fault.is_some() {
            trail.last_fault = outcome.last_fault;
        }
        match outcome.payload {
            Ok((total_bytes, size_proof, primed)) => Ok(PullLegTarget {
                total_bytes,
                size_proof,
                namespace_id: namespace_bytes,
                requester,
                candidates: ranked,
                primed,
            }),
            Err(failed) => Err(PullLegMiss {
                miss: miss.or(failed),
                trail,
            }),
        }
    }

    /// Walk `ranked` (bounded by `budget`), running the header handshake against
    /// each until one reports `total_bytes`, and return it with the handshake's
    /// primed pull, if any. Discovery already ranked the candidates; this learns
    /// the blob geometry the serve response commits to. The ranged pull opens its
    /// own per-run lanes later, and its first run may adopt the primed pull.
    ///
    /// `streams` holds the discovery streams that served `open_span`, keyed by
    /// node id; each visited candidate's handshake takes its own
    /// ([`Self::handshake_total_bytes`]).
    ///
    /// The walk visits first the candidate the pull's first run uses for
    /// `prime`, then the rest in rank order ([`handshake_order`]), so a
    /// top-ranked holder that lacks the request's first block does not take the
    /// handshake from the holder whose primed pull that run adopts. Each
    /// candidate keeps its index into `ranked` as its `candidate_ix`.
    #[allow(clippy::too_many_arguments)]
    async fn handshake_from_candidates(
        &self,
        deps: &NodeOriginDeps,
        ranked: &[Candidate],
        hash_bytes: [u8; 32],
        namespace_id: U256,
        budget: usize,
        prime: Option<PrimeLeg>,
        (streams, open_span): (&mut OpenStreams, (u64, u64)),
    ) -> PullOutcome<Handshake> {
        let mut attempts = 0;
        let mut miss = PullMiss::Clean;
        let mut last_fault = None;
        let coverages: Vec<decdn_protocol::Coverage> =
            ranked.iter().map(|c| c.coverage.clone()).collect();
        let visits = handshake_order(&coverages, prime)
            .into_iter()
            .filter_map(|ix| ranked.get(ix).map(|candidate| (ix, candidate)));
        for (candidate_ix, candidate) in visits.take(budget) {
            attempts += 1;
            let discovered = (streams.take(&candidate.node_id), open_span);
            match self
                .handshake_total_bytes(
                    deps,
                    candidate,
                    candidate_ix,
                    hash_bytes,
                    namespace_id,
                    prime,
                    discovered,
                )
                .await
            {
                Ok(answer) => {
                    return PullOutcome {
                        payload: Ok(answer),
                        attempts,
                        last_fault: None,
                    };
                }
                Err(fault) => {
                    miss = miss.or(fault.miss);
                    last_fault = Some(fault.why);
                }
            }
        }
        // The handshake pays nothing, so it runs no funding recovery step; the
        // miss pull that follows runs its own (`miss_pull::run_pull_leg`).
        PullOutcome {
            payload: Err(miss),
            attempts,
            last_fault,
        }
    }

    /// Resolve, open/reuse a lane, bind (#1117), and run the header handshake
    /// against one candidate, the `candidate_ix`-th ranked; return the committed
    /// `total_bytes` and, when the handshake holds the pull leg's first leg, that
    /// live pull. Any holder — partial or whole — proves the same whole-blob
    /// size, so the caller can commit its `StreamResponse` from whichever
    /// candidate answers first. Classifies every failure into the [`PullMiss`] it
    /// is. The pool it opens is cached by `open_or_reuse_pool`, so the ranged
    /// pull's first lane to this provider reuses it.
    ///
    /// `discovered` is the candidate's discovery stream, when it served
    /// `open_span`, the span every discovery open of this pull asked for. With
    /// a `prime`, a stream whose span starts at
    /// [`PrimeLeg::predicted_leg`] and runs at least to its end is that leg: it
    /// is adopted on this lane and parked, and no second stream opens. A stream
    /// that is not the leg answers the handshake from its proven size, and is
    /// cancelled. Either way the handshake opens nothing.
    ///
    /// With no stream, the handshake opens one, asking the candidate to fill
    /// what it lacks. With a `prime` and the candidate's proven size, it opens
    /// [`PrimeLeg::predicted_leg`]; the size passed its proof, so the header
    /// proves the same size. A failure of that open is the candidate's
    /// handshake outcome, classified as the whole-blob open's would be.
    // Straight-line resolve → gate → open → bind → handshake; the bounded first
    // attempt adds one branch to a flow that reads best in one piece.
    #[allow(clippy::too_many_lines, clippy::too_many_arguments)]
    async fn handshake_total_bytes(
        &self,
        deps: &NodeOriginDeps,
        candidate: &Candidate,
        candidate_ix: usize,
        hash_bytes: [u8; 32],
        namespace_id: U256,
        prime: Option<PrimeLeg>,
        (mut discovered, open_span): (HeldOpen, (u64, u64)),
    ) -> Result<Handshake, HandshakeFault> {
        let Ok(pk) = PublicKey::from_bytes(&candidate.node_id) else {
            return Err(HandshakeFault::clean("no_address"));
        };
        // The lane pays the operator the candidate's signed answer recovered
        // to; the paid open re-verifies it before any voucher.
        let provider_addr = candidate.operator;
        if provider_addr == Address::ZERO {
            debug!("node-origin: pull-leg candidate has no answered operator; skipping");
            return Err(HandshakeFault::clean("no_address"));
        }
        // ADR 041 buy-side gate: refuse a candidate quoting above this node's buy
        // ceiling BEFORE opening or reusing the pool. A skip folds into the walk as
        // `BelowMargin`.
        let heat = heat_of(deps, hash_bytes);
        // The lane's ceiling: the candidate's discovery quote, under the buy cap.
        let rate_ceiling =
            match economic_ceiling(deps, candidate.node_id.into(), heat, candidate.rate_per_mb) {
                EconGate::Allow { rate_ceiling, .. } => {
                    decdn_client::RateCeiling::quoted(rate_ceiling, candidate.rate_per_mb)
                }
                EconGate::Skip => {
                    return Err(HandshakeFault {
                        miss: PullMiss::BelowMargin,
                        why: "below_margin",
                    });
                }
            };
        let ctx = match deps
            .buyer
            .open_or_reuse_pool(provider_addr, POOL_OPEN_CALLER_BUDGET)
            .await
        {
            Ok(ctx) => ctx,
            Err(err) => {
                let why = classify_pool_open_arm(&err).as_str();
                return Err(HandshakeFault {
                    miss: record_pool_open_failure(deps, Some(provider_addr), &err),
                    why,
                });
            }
        };
        // Every setup fault from here to the header handshake classifies the
        // same way: it is ours, not the candidate's, so it folds into the walk
        // as a miss without scoring the peer. Deriving this lane's chain master
        // is one of them — it is a signing operation, so a remote or hardware
        // signer can refuse it.
        let local_miss = |err: &anyhow::Error| {
            HandshakeFault::for_cause(handshake_cause(
                deps,
                pk,
                provider_addr,
                hash_bytes,
                None,
                err,
            ))
        };
        let ctx = bind_upstream_ctx(deps, ctx).map_err(|err| local_miss(&err))?;
        let deadlines = deps.config.deadlines().map_err(|err| local_miss(&err))?;
        let ledger = lane_ledger(deps, provider_addr, &ctx);
        let namespace_bytes = namespace_id.to_be_bytes::<32>();
        let stream_guard = deps.metrics.outbound_stream_guard();
        // Every handshake leg opens or adopts its stream on the node's shared
        // connection to the upstream, whose driver runs on the main runtime and
        // outlives the pull thread that adopts the pull.
        let source = PeerSource::new(
            &deps.endpoint,
            EndpointAddr::new(pk),
            Arc::new(std::sync::Mutex::new(ctx.clone())),
            Arc::clone(&ledger),
            &deps.stream_domain,
            namespace_bytes,
            deps.config.max_blob_size_bytes,
            rate_ceiling,
            deadlines,
            Some(deps.connections.clone()),
        );

        // The candidate's discovery stream served the span every open asked for.
        if let Some(opened) = discovered.take() {
            // A served answer proves its size; one that does not is no
            // handshake, and the walk moves to the next candidate rather than
            // commit a size nobody proved.
            let Some(total_bytes) = opened.proven_size().map(decdn_client::ProvenSize::get) else {
                drop(stream_guard);
                opened.cancel();
                debug!(%provider_addr, "node-origin: a served discovery answer proved no size");
                return Err(HandshakeFault::clean("unproven_size"));
            };
            let leg = prime.and_then(|prime| {
                prime
                    .predicted_leg(
                        total_bytes,
                        &candidate.coverage,
                        deps.config.max_blob_size_bytes,
                    )
                    .map(|leg| (prime, leg))
            });
            let pull_range = served_range(open_span, total_bytes);
            let adoptable = match (leg, pull_range) {
                (Some((prime, leg)), Some(pull_range))
                    if pull_serves_leg(&pull_range, &leg) && source.can_adopt(&opened) =>
                {
                    Some((prime, leg, pull_range))
                }
                _ => None,
            };
            let Some((prime, leg, pull_range)) = adoptable else {
                // Not the first leg: the answer's proven size is the handshake,
                // and nothing opens. The stream is cancelled, so the upstream
                // releases its pin at once.
                drop(stream_guard);
                let size_proof = opened.ext().size_proof().cloned();
                let attested = deps
                    .attestations
                    .keep_offered(hash_bytes, opened.ext().origin_attestation.as_ref());
                opened.cancel();
                if !attested {
                    return Err(HandshakeFault::clean("unattested"));
                }
                return Ok((total_bytes, size_proof, None));
            };
            let answered_at = opened.answered_at();
            let adopted = timed_open(
                std::future::ready(source.adopt_reader(opened)),
                Arc::clone(&deps.metrics),
            )
            .await;
            drop(stream_guard);
            return match adopted {
                Ok((header, reader)) => {
                    if !deps
                        .attestations
                        .keep_offered(hash_bytes, header.origin_attestation.as_ref())
                    {
                        drop(reader);
                        return Err(HandshakeFault::clean("unattested"));
                    }
                    let size_proof = header.size_proof.clone();
                    let primed = PrimedHandshake {
                        key: PrimeKey {
                            candidate_ix,
                            pool_id: ctx.pool_id,
                            ledger,
                            range: leg,
                            // The pull's age runs from its answer.
                            opened_at: answered_at,
                        },
                        prime,
                        pull_range,
                        header,
                        reader,
                    };
                    Ok((total_bytes, size_proof, Some(primed)))
                }
                // The lane refused the stream before paying (a quote above its
                // ceiling, a stream past the cap): the handshake's own outcome.
                Err(err) => Err(HandshakeFault::for_cause(handshake_cause(
                    deps,
                    pk,
                    provider_addr,
                    hash_bytes,
                    Some(ctx.pool_id),
                    &err,
                ))),
            };
        }

        // The pull leg's own first leg, when the candidate's proven size cuts it.
        // The size passed its proof, so it is the size the header proves too.
        let hint = candidate.total_bytes_hint;
        let predicted = prime.zip(hint).and_then(|(prime, total)| {
            prime
                .predicted_leg(total, &candidate.coverage, deps.config.max_blob_size_bytes)
                .map(|range| (prime, range))
        });
        if let Some((prime, range)) = predicted {
            let handshake = timed_open(
                source.open(hash_bytes, range.clone()),
                Arc::clone(&deps.metrics),
            );
            match handshake.await {
                Ok((header, reader)) => {
                    drop(stream_guard);
                    if !deps
                        .attestations
                        .keep_offered(hash_bytes, header.origin_attestation.as_ref())
                    {
                        drop(reader);
                        return Err(HandshakeFault::clean("unattested"));
                    }
                    let total_bytes = header.total_bytes;
                    let size_proof = header.size_proof.clone();
                    let primed = PrimedHandshake {
                        key: PrimeKey {
                            candidate_ix,
                            pool_id: ctx.pool_id,
                            ledger,
                            range: range.clone(),
                            opened_at: tokio::time::Instant::now(),
                        },
                        prime,
                        pull_range: range,
                        header,
                        reader,
                    };
                    return Ok((total_bytes, size_proof, Some(primed)));
                }
                // A failure is the handshake's own outcome, classified as the
                // whole-blob open's would be.
                Err(err) => {
                    drop(stream_guard);
                    let cause = handshake_cause(
                        deps,
                        pk,
                        provider_addr,
                        hash_bytes,
                        Some(ctx.pool_id),
                        &err,
                    );
                    return Err(HandshakeFault::for_cause(cause));
                }
            }
        }

        // The header handshake: open a range to read the committed `total_bytes`,
        // then abort: no `next_chunk`, so no bytes are pulled and no voucher is
        // paid, and the ledger watermark is unchanged. The actual range-minimized
        // pull re-opens per gap via `PeerSource` on this same (now cached) lane.
        // The range lies in a block the candidate advertised, so a partial holder
        // answers from what it holds; asked for bytes it lacks, a holder that pulls
        // through starts its own pull for them, and partial holders asking each
        // other form a loop. Only a candidate that names no block is asked for the
        // whole blob (`byte_offset == 0`, `byte_len == 0`).
        let (byte_offset, byte_len) =
            covered_handshake_range(&candidate.coverage, hint).unwrap_or((0, 0));
        let (header, header_pull) = match source.open_span(hash_bytes, byte_offset, byte_len).await
        {
            Ok(pair) => pair,
            Err(err) => {
                drop(stream_guard);
                let cause =
                    handshake_cause(deps, pk, provider_addr, hash_bytes, Some(ctx.pool_id), &err);
                return Err(HandshakeFault::for_cause(cause));
            }
        };
        let total_bytes = header.total_bytes;
        let size_proof = header.size_proof.clone();
        let attested = deps
            .attestations
            .keep_offered(hash_bytes, header.origin_attestation.as_ref());
        let _ = header_pull.abort();
        drop(stream_guard);
        if !attested {
            return Err(HandshakeFault::clean("unattested"));
        }
        Ok((total_bytes, size_proof, None))
    }
}

/// The range a holder serves for a request of `(byte_offset, byte_len)` on a
/// blob of `total_bytes`: the span cut at the blob's end, as a holder clamps
/// it. `None` for a span that starts at or past the end of a non-empty blob.
fn served_range((byte_offset, byte_len): (u64, u64), total_bytes: u64) -> Option<AlignedRange> {
    let len = match byte_len {
        0 => 0,
        len => len.min(total_bytes.checked_sub(byte_offset)?),
    };
    align_range(byte_offset, len, total_bytes).ok()
}

/// Whether a pull of `pull_range` is the first leg `leg`: it starts where the
/// leg starts and runs at least to its end. A longer pull is narrowed to the
/// leg when the leg's open adopts it, and pays only up to the leg's end.
const fn pull_serves_leg(pull_range: &AlignedRange, leg: &AlignedRange) -> bool {
    pull_range.fetch_start() == leg.fetch_start() && pull_range.fetch_end() >= leg.fetch_end()
}

/// Why one handshake failed: the miss it folds into the walk, and the
/// `last_fault` the pull-leg trail records (#2366).
#[derive(Debug, Clone, Copy)]
struct HandshakeFault {
    /// The miss this failure is.
    miss: PullMiss,
    /// The fault's name on the refusal line.
    why: &'static str,
}

impl HandshakeFault {
    /// A clean miss named `why`.
    const fn clean(why: &'static str) -> Self {
        Self {
            miss: PullMiss::Clean,
            why,
        }
    }

    /// The fault a classified cause is.
    const fn for_cause(cause: Cause) -> Self {
        Self {
            miss: PullMiss::for_cause(cause),
            why: cause.as_str(),
        }
    }
}

/// The cause of a failed first-leg or header handshake. A backpressure
/// refusal is metered without the `(peer, hash)` suppression (#2178): the
/// handshake is a real admission at the seller, so this node's other pulls on
/// the hash can fill the seller's per-signer cap and refuse it, and suppressing
/// the peer would take it out of those pulls' candidate walks while the cap
/// clears. Every other failure is classified as usual.
fn handshake_cause(
    deps: &NodeOriginDeps,
    pk: PublicKey,
    provider_addr: Address,
    hash_bytes: [u8; 32],
    pool_id: Option<B256>,
    err: &anyhow::Error,
) -> Cause {
    let cause = decdn_client::verdict(err).cause;
    record_backpressure_refusal(deps, provider_addr, err, cause).unwrap_or_else(|| {
        classify_pull_failure(deps, pk, provider_addr, hash_bytes, pool_id, err, cause)
    })
}

// ===========================================================================
// The UNPAID own-origin twin of the pull leg.
// ===========================================================================

/// Build the benign LOCAL [`PoolContext`] the driver carries as pure
/// bookkeeping for the unpaid leg (THE CRUX).
///
/// It signs NOTHING: the [`BackendSource`] quotes rate 0, so `drive` never prices,
/// issues, or sends a voucher, and the throwaway signer is never touched. The
/// large `deposit` keeps the pacer's `remaining_deposit` (`deposit −
/// committed.amount`, and `committed.amount` stays 0 at rate 0) permanently above
/// `next_voucher_cost` (also 0), so [`crate::pacer` `BudgetPacer`] never reaches
/// its refuse arm. Fresh priors: there is no prior pool state to
/// resume. `U256::MAX` is used, not a merely-large value, so no blob size can ever
/// bring the gap headroom below the (zero) voucher cost.
fn local_bookkeeping_ctx() -> PoolContext {
    // No provider is paid: rate 0 means no voucher is ever signed, so the
    // ZERO-provider signing guard is never reached on this local leg. Chain 0 /
    // zero contract: the domain is never used to sign either. It exists only to
    // build the context.
    PoolContext::new(
        B256::ZERO,
        U256::MAX,
        Arc::new(PrivateKeySigner::random()),
        decdn_incentive::voucher_domain(0, Address::ZERO),
    )
}

/// Run the range-minimized OWN-ORIGIN pull for `[offset, offset + len)` of `hash`
/// into `engine`'s cache via [`drive`] over an UNPAID [`BackendSource`], pacing the
/// pull with the same [`CreditPacer`] the paid leg uses (ADR 003 § Credit Window /
/// ADR 037). Records the terminal outcome via the shared [`FillSession::mark_ended`]. The
/// local twin of [`super::miss_pull::run_pull_leg`].
///
/// # What drops out relative to the paid [`super::miss_pull::run_pull_leg`]
///
/// This leg pulls from THIS node's own configured origin, reached through
/// [`CacheEngine::origin_range_wire`] behind the [`BackendSource`]. There is no
/// counterparty, so every paid-path axis is absent — and each absence is load-bearing,
/// not an omission:
///
/// - **No discovery / pool open / [`PeerSource`] / [`super::funder::NodeFunder`].** The bytes
///   are already reachable locally, so there is nothing to dial, no pool to open,
///   and nothing to pay. The source is handed in by the orchestration, already built.
/// - **No provider scoring.** There is no provider: a fault here is OUR own
///   origin, never a peer to score. On a [`drive`] error we meter it as a LOCAL
///   fault ([`crate::metrics::Metrics::node_pull_local_fault`]) and NEVER touch
///   reputation.
/// - **No [`super::SettleOnDrop`].** That guard persists a BUYER voucher watermark (#852);
///   this leg issues no vouchers, so there is nothing to settle.
///
/// # Why the driver still needs a "ledger" — THE CRUX
///
/// [`drive`]'s per-gap completion is paid-frontier gated: a gap is `Done` only once
/// the ledger's committed `bytes` reach the gap end. An unpaid source that never
/// advanced a ledger would leave that frontier at zero and the gap loop would
/// re-draw forever. So the [`BackendSource`] carries a LOCAL bookkeeping
/// [`PoolLedger`] and, on `finish`, advances its `bytes` by exactly the leg's
/// drained wire (at amount 0). We hand `drive` that SAME ledger ([`BackendSource::ledger`])
/// plus a benign [`local_bookkeeping_ctx`], so the completion
/// counter the source moves is the one the gap loop reads. This is NOT payment — no
/// lane, no voucher, no chain, no counterparty; see the [`BackendSource`] module
/// docs.
///
/// The downstream [`CreditPacer`] is KEPT (bound on `served_paid`): the pull still
/// never runs further ahead of the credit the real downstream client's stream holds
/// than [`decdn_client::PULL_AHEAD_BYTES`] (#1610 — ingest only behind a waiting,
/// paying client — and the storage/egress exposure bound).
///
/// # Off the accept task, on its own runtime
///
/// Like [`super::miss_pull::run_pull_leg`], `drive`'s future is non-`Send`, so the orchestration
/// `block_on`s this on a dedicated current-thread runtime. All inputs are
/// therefore owned + `'static`; the shared coordination state
/// (the shared [`FillSession`]'s [`DownstreamWatch`]) crosses runtimes safely.
#[allow(
    clippy::too_many_arguments,
    reason = "the pull leg's inputs are all owned so it can run on its own runtime"
)]
pub(crate) async fn run_local_pull_leg(
    metrics: Arc<crate::metrics::Metrics>,
    engine: CacheEngine,
    source: BackendSource,
    hash: Hash,
    offset: u64,
    len: u64,
    total_bytes: u64,
    session: Arc<FillSession>,
    cancel: CancellationToken,
) {
    let hash_bytes = *hash.as_bytes();

    let admit_store =
        CacheStore::new(engine, hash, total_bytes).with_session(Some(Arc::clone(&session)));

    // The LOCAL bookkeeping axes (THE CRUX). The `ledger` is the SAME `Arc` the
    // source advances on `finish`, so the paid-frontier the gap loop reads for
    // completion tracks the wire this leg actually drained. The `ctx` is a benign
    // large-deposit / throwaway-signer context (never used to sign, rate 0).
    let ledger = source.ledger();
    let ctx = Arc::new(std::sync::Mutex::new(local_bookkeeping_ctx()));

    // The credit pacer (ADR 003 § Credit Window / ADR 037), IDENTICAL to the paid
    // leg's: bound on `served_paid` (#1610 + storage/egress exposure), so the
    // unpaid pull is still throttled to the real client's credit frontier.
    let pacer = CreditPacer {
        paid_base: session.served_start(),
    };
    let pacing_wait = DownstreamWait::for_session(&session, hash, Arc::clone(&metrics));
    let downstream_reader = || pacing_wait.frontier();

    // Cooperative cancellation exactly as the paid leg: the serve leg finishing
    // cancels the token, dropping the `drive` future. There is no provider to score
    // and no watermark to persist, so a cancel simply stops the local pull.
    let cancelled;
    let result = tokio::select! {
        biased;
        r = drive(
            &admit_store,
            &source,
            &pacer,
            &ctx,
            &ledger,
            hash_bytes,
            offset,
            len,
            None,
            Some(&pacing_wait),
            Some(&downstream_reader),
            // Single-source leg: one lane IS the pool, so no shared view.
            None,
        ) => {
            cancelled = false;
            r
        }
        () = cancel.cancelled() => {
            cancelled = true;
            Ok(())
        }
    };

    // Classify a terminal error. There is no upstream, so a fault is ALWAYS local
    // (our own origin is corrupt/misconfigured, or a transport fault reaching it):
    // meter it as a local fault and NEVER score a provider or a bao-corruption against
    // an upstream that does not exist. Skipped on cancel (nobody waits).
    // An internal fault (an encode panic or a broken invariant) is a code bug, not
    // the origin's: say so, so the operator does not audit a healthy origin. A
    // clean leg that moved neither frontier gets its own counter and log for the
    // same reason, and a leg that a low disk ended gets its own log.
    let low_disk = result
        .as_ref()
        .is_err_and(|err| err.chain().any(decdn_cache::ended_on_low_disk));
    if !cancelled && let Err(err) = &result {
        if let Some(stuck) = err.downcast_ref::<LegNoProgress>() {
            // Not the origin's fault: the store or the bookkeeping ledger did not
            // record a leg that finished cleanly (#2194).
            super::warn_leg_no_progress(&metrics, *hash.as_bytes(), None, stuck);
        } else if is_internal_fault(err) {
            metrics.node_pull_local_fault();
            tracing::error!(
                %hash,
                error = %format_args!("{err:#}"),
                "own-origin pull leg failed on an internal fault (code bug), not the origin"
            );
        } else if low_disk {
            metrics.node_pull_local_fault();
            tracing::info!(
                %hash,
                "own-origin pull leg ended: free disk on the cache volume is low"
            );
        } else {
            metrics.node_pull_local_fault();
            tracing::warn!(
                %hash,
                error = %format_args!("{err:#}"),
                "own-origin pull leg failed; local-origin fault (no upstream to score)"
            );
        }
    }

    // Record the terminal outcome so the serve leg can decide a gap it is waiting on
    // (`mark_ended` sets the outcome then wakes waiters). `anyhow::Error` is not
    // `Clone`, so flatten it into a `FillError` message.
    session.mark_ended(result.map_err(|e| {
        let msg = format!("{e:#}");
        if low_disk {
            FillError::low_disk(msg)
        } else {
            FillError::new(msg)
        }
    }));
}

#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::cast_possible_truncation,
    reason = "tests"
)]
#[cfg(test)]
mod local_pull_leg_tests;

/// Regression coverage for the window-pause lost-wakeup that wedged
/// [`super::miss_pull::run_pull_leg`] / [`run_local_pull_leg`] under CI scheduling gaps (#1673).
/// [`DownstreamWait`] parks on an edge-triggered wakeup that stores no permit, so a
/// serve-leg advance that races the pacer's `Wait` decision must be caught by
/// re-reading the frontiers AFTER arming the waiter — not waited on forever.
#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // tests
mod downstream_wait_tests;

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // tests
mod prime_tests;
