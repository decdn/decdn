//! The node's cache-miss pull on the client's acquire loop (#3072, ADR 039).
//!
//! [`run_pull_leg`] fills `[offset, offset + len)` of a blob into this node's
//! cache from the holders [`super::NodeOrigin::open_pull_leg`] discovered,
//! ranked and handshook, through [`decdn_client::acquire`]: the same loop the
//! CLI and the gateway pull with. It verifies every chunk group as it lands,
//! pays each lane per voucher, moves a faulted range to another holder, runs
//! the funding recovery step when every holder refuses this node's funding,
//! and discovers more holders when none is left.
//!
//! [`NodeSources`] is the node's part of that loop:
//!
//! - **Holders.** The handshake's ranked candidates, in rank order (price,
//!   RTT and local reputation, [`crate::selection::rank_candidates`]), with
//!   the handshake's holder first. The requester is never one, and a holder
//!   whose quote is above this node's buy ceiling (ADR 041) is left out.
//! - **Lanes.** Each lane pins a lane on this node's buyer pool, binds the
//!   request to this node's id (#1117), and opens its streams on the node's
//!   shared connections, which dial on the main runtime (#1675). The
//!   handshake's primed pull is its holder's first leg (#2063).
//! - **Outcomes.** Each lane outcome folds into the local reputation, the
//!   negative cache and the wedged-provider list (ADR 008). A holder whose
//!   source fault is not backpressure leaves the pull. A backpressure refusal
//!   holds its holder off for a short wait instead, up to
//!   [`MAX_BACKPRESSURE_RETRIES`] waits with no leg that delivers (#2178).
//! - **Funding.** [`NodeFunder`] tops this node's buyer pool up when every
//!   holder refuses its funding, and the pull continues at the paid frontier
//!   (#1682).
//!
//! The pull runs covered-only ([`decdn_client::SourceSet::covered_only`]): a
//! partial holder asked for a block it lacks runs a miss pull of its own, and
//! two partial holders could then pull the blob from each other (#2227). It
//! paces every lane on the serve leg's credit and nearest demand
//! ([`super::pull_leg::DownstreamWait`], #2219), and it runs only while the
//! serve that started it waits (#1610).

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Duration;

use alloy::primitives::{Address, B256, U256};
use decdn_cache::{CacheEngine, FillError, FillSession, Hash};
use decdn_client::source::SourceFuture;
use decdn_client::{
    AcquireEnv, AcquireTarget, Cause, ConsumptionPacing, CreditPacer, Fault, Holder, LaneOutcome,
    LegNoProgress, LocalPullFault, OutcomeAction, PeerSource, PrimedSource, RecoveryGate,
    SourceProvider, SourceSet, StopPolicy, StreamCandidate, acquire,
};
use decdn_reputation::Outcome;
use iroh::{EndpointAddr, PublicKey};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use super::funder::{NodeFunder, settle_window};
use super::pull_leg::{DownstreamWait, PrimedHandshake, PullLegTarget};
use super::timed_source::TimedSource;
use super::{
    CacheStore, EconGate, NodeOriginDeps, OpenSpec, OpenTally, PullMiss, SettleOnDrop,
    bind_upstream_ctx, classify_pull_failure, discover, discovery_ctx, economic_ceiling, heat_of,
    lane_ledger, mb_of, open_and_rank, record_backpressure_exhausted, record_backpressure_refusal,
    record_outcome, record_pool_open_failure,
};
use crate::dht::negative_cache::Hash as DhtHash;
use crate::dht::routing::NodeId as DhtNodeId;
use crate::selection::{Candidate, POOL_OPEN_CALLER_BUDGET, outer_pull_deadline};

/// How many lanes one miss pull runs at once. The pull draws only what the
/// downstream stream has paid for, so a second lane adds no byte the credit
/// window allows, and one lane keeps one voucher stream per miss.
const MAX_LANES: usize = 1;

/// Bytes per [`bao_tree::ChunkNum`]: a 1 KiB bao chunk.
const CHUNK_BYTES: u64 = 1024;

/// How many passes one pull runs: a funding recovery step that replaces this
/// node's buyer pool ends a pass, and the next pass runs against the new pool.
const MAX_POOL_PASSES: usize = 2;

/// Upper bound on backpressure waits with no leg that delivers (#2178).
///
/// A holder that refuses for backpressure is held off for
/// [`backpressure_backoff`] and asked again. The count is kept across the pull
/// and resets when a leg delivers bytes and ends without a fault, so a long pull
/// survives separate cap events. A holder that refuses again after this many
/// waits leaves the pull, suppressed for the hash: the refusal has outlasted the
/// time this node's other pulls need to pay and release the cap, so it is
/// probably not one that clears by waiting.
const MAX_BACKPRESSURE_RETRIES: u32 = 6;

/// The first backpressure wait (#2178). Each later wait doubles, up to
/// [`BACKPRESSURE_BACKOFF_MAX`].
const BACKPRESSURE_BACKOFF_BASE: Duration = Duration::from_millis(250);

/// The longest single backpressure wait (#2178). With the base and
/// [`MAX_BACKPRESSURE_RETRIES`], a holder that refuses every retry holds the
/// pull for 11.75 s before the pull drops it: long enough for this node's
/// other pulls on that holder to pay their first window and release its
/// per-signer cap.
const BACKPRESSURE_BACKOFF_MAX: Duration = Duration::from_secs(4);

/// The wait before the `attempt`-th (1-based) backpressure retry.
fn backpressure_backoff(attempt: u32) -> Duration {
    let doublings = attempt.saturating_sub(1).min(8);
    BACKPRESSURE_BACKOFF_BASE
        .saturating_mul(1 << doublings)
        .min(BACKPRESSURE_BACKOFF_MAX)
}

/// A lane's source: a peer's paid pull, timed and attestation-checked, with
/// room for the handshake's primed pull.
type NodeSource<'a> = PrimedSource<TimedSource<PeerSource<'a>>>;

/// The length of a pull of `len` bytes (`0`: to the end) the pull plans, cut
/// to the bytes a node holds for one blob, `max_blob_size_bytes` (`0`: no
/// cap). A whole-blob request of a blob larger than the cap plans no block
/// past the cap's reach from the pull's offset. The reach runs one chunk
/// group past the cap, so a pull that would hold more than the cap still
/// meets the held-bytes meter and ends with `BlobTooLarge`. The result is
/// never `0` for a nonzero cap, so it never reads as "to the end".
pub(crate) const fn planned_len(len: u64, max_blob_size_bytes: u64) -> u64 {
    if max_blob_size_bytes == 0 {
        return len;
    }
    let reach = max_blob_size_bytes.saturating_add(decdn_bao_range::CHUNK_GROUP_BYTES);
    if len == 0 || len > reach { reach } else { len }
}

/// The chunks of `gap` that no coverage in `coverages` holds, for a blob of
/// `total_bytes`. The serve leg checks it before `ok: true`, so a gap no
/// candidate can fill is refused rather than committed and truncated.
pub(crate) fn uncovered(
    gap: &bao_tree::ChunkRanges,
    total_bytes: u64,
    coverages: &[decdn_protocol::Coverage],
) -> bao_tree::ChunkRanges {
    let block_chunks = decdn_protocol::discovery_block_bytes() / CHUNK_BYTES;
    let mut covered = bao_tree::ChunkRanges::empty();
    for block in 0..decdn_protocol::num_blocks(total_bytes) {
        if coverages.iter().any(|c| c.covers(block)) {
            let start = u64::from(block).saturating_mul(block_chunks);
            covered |= bao_tree::ChunkRanges::from(
                bao_tree::ChunkNum(start)..bao_tree::ChunkNum(start.saturating_add(block_chunks)),
            );
        }
    }
    gap.difference(&covered)
}

/// One holder's terms for its lanes, fixed when the pull admits it.
struct Terms {
    /// The holder's iroh key.
    pk: PublicKey,
    /// The candidate discovery ranked.
    candidate: Candidate,
    /// Its admission order: the handshake's holder first, then the
    /// handshake's rank order, then each holder a rediscovery found.
    rank: usize,
    /// The lane's rate ceiling: the holder's discovery quote, under the buy
    /// cap (ADR 041).
    rate_ceiling: decdn_client::RateCeiling,
    /// Whether a buy from it is speculative, so a delivery spends its warming
    /// allowance.
    speculative: bool,
    /// The `upstream_stream` span of its lane: the pull from this holder,
    /// joined with the holder's `serve_stream` span by `hash`, `pool_id` and
    /// the swapped peer keys.
    span: tracing::Span,
}

impl Terms {
    /// The acquire loop's [`Holder`] for `provider`, admitted on these terms.
    fn holder(&self, provider: Address) -> Holder {
        #[allow(clippy::cast_precision_loss)] // a rank position, far below 2^52
        let rank = self.rank as f64;
        Holder {
            provider,
            coverage: Some(self.candidate.coverage.clone()),
            rank,
            discovered_holder: true,
            standby: false,
        }
    }
}

/// The node's [`SourceProvider`] for one miss pull (see the module docs).
struct NodeSources<'a> {
    deps: &'a NodeOriginDeps,
    /// For the lane's [`SettleOnDrop`], which holds the deps `Arc` so it can
    /// persist the watermark after the pull ends.
    deps_lock: &'a Arc<OnceLock<NodeOriginDeps>>,
    hash_bytes: [u8; 32],
    namespace_id: [u8; 32],
    /// The node the serve answers, never a holder.
    requester: [u8; 32],
    deadlines: decdn_client::PullDeadlines,
    /// The serve's end: no lane builds after it.
    cancel: &'a CancellationToken,
    /// Each admitted holder's terms, by operator address.
    holders: Mutex<HashMap<Address, Terms>>,
    /// Every candidate [`Self::admit`] was offered, admitted or not, so a
    /// rediscovery opens none of them again.
    seen: Mutex<HashSet<[u8; 32]>>,
    /// Backpressure waits since a leg of the pull last delivered, bounded by
    /// [`MAX_BACKPRESSURE_RETRIES`].
    backpressure_waits: AtomicU32,
    /// The handshake's lane, for its holder's first start.
    primed: Mutex<Option<(Address, StreamCandidate<NodeSource<'a>>)>>,
    /// The buyer pool the latest lane pinned.
    pool: Arc<Mutex<Option<B256>>>,
    /// One watermark settle per built lane (#852), run as the pull ends.
    settles: Mutex<Vec<SettleOnDrop>>,
}

impl<'a> NodeSources<'a> {
    fn lock_holders(&self) -> std::sync::MutexGuard<'_, HashMap<Address, Terms>> {
        self.holders.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The buyer pool the latest lane pinned.
    fn pool_id(&self) -> Option<B256> {
        *self.pool.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Admit `candidates` as holders, ranked after the holders already
    /// admitted, and return the [`Holder`] of each one admitted. Holders are
    /// keyed by the operator each answer recovered to, so two nodes of one
    /// operator make one holder. A candidate with no answered operator, the
    /// requester, a provider already admitted, and one quoting above this
    /// node's buy ceiling (ADR 041) are left out.
    fn admit(&self, candidates: impl IntoIterator<Item = Candidate>) -> Vec<Holder> {
        let heat = heat_of(self.deps, self.hash_bytes);
        let mut holders = self.lock_holders();
        let mut seen = self.seen.lock().unwrap_or_else(PoisonError::into_inner);
        let mut admitted = Vec::new();
        for candidate in candidates {
            seen.insert(candidate.node_id);
            if candidate.node_id == self.requester {
                continue;
            }
            let Ok(pk) = PublicKey::from_bytes(&candidate.node_id) else {
                continue;
            };
            let provider = candidate.operator;
            if provider == Address::ZERO {
                debug!(peer = %pk, "node-origin: a pull holder has no answered operator");
                continue;
            }
            if holders.contains_key(&provider) {
                continue;
            }
            let (rate_ceiling, speculative) = match economic_ceiling(
                self.deps,
                candidate.node_id.into(),
                heat,
                candidate.rate_per_mb,
            ) {
                EconGate::Allow {
                    rate_ceiling,
                    speculative,
                } => (
                    decdn_client::RateCeiling::quoted(rate_ceiling, candidate.rate_per_mb),
                    speculative,
                ),
                EconGate::Skip => continue,
            };
            let span = tracing::info_span!(
                "upstream_stream",
                otel.kind = "client",
                direction = "outbound",
                peer = %DhtNodeId::from_bytes(candidate.node_id),
                local_node_id = %self.deps.endpoint.id(),
                hash = %DhtHash::from_bytes(self.hash_bytes),
                pool_id = tracing::field::Empty,
                outcome = tracing::field::Empty,
            );
            let terms = Terms {
                pk,
                candidate,
                rank: holders.len(),
                rate_ceiling,
                speculative,
                span,
            };
            admitted.push(terms.holder(provider));
            holders.insert(provider, terms);
        }
        admitted
    }

    /// Every holder admitted so far, in admission order: the holders a pass
    /// of the pull starts from, the ones a rediscovery found included.
    fn admitted(&self) -> Vec<Holder> {
        let holders = self.lock_holders();
        let mut ranked: Vec<(&Address, &Terms)> = holders.iter().collect();
        ranked.sort_by_key(|(_, terms)| terms.rank);
        ranked
            .into_iter()
            .map(|(provider, terms)| terms.holder(*provider))
            .collect()
    }

    /// Build the paid lane to `provider`: pin its lane on this node's buyer
    /// pool, bind the request (#1117), and open its streams on the node's
    /// shared connections.
    ///
    /// A pool open that fails on this node (a broken buyer key or store, a
    /// wallet that cannot fund a deposit) carries [`LocalPullFault`], which
    /// ends the pull; any other open failure is the acquire loop's to retry.
    async fn build_lane(
        &self,
        provider: Address,
    ) -> anyhow::Result<StreamCandidate<NodeSource<'a>>> {
        anyhow::ensure!(
            !self.cancel.is_cancelled(),
            "the serve the pull fills has ended"
        );
        let (pk, rate_ceiling, coverage, span) = {
            let holders = self.lock_holders();
            let terms = holders
                .get(&provider)
                .ok_or_else(|| anyhow::anyhow!("no admitted holder {provider}"))?;
            (
                terms.pk,
                terms.rate_ceiling.clone(),
                terms.candidate.coverage.clone(),
                terms.span.clone(),
            )
        };
        let ctx = match self
            .deps
            .buyer
            .open_or_reuse_pool(provider, POOL_OPEN_CALLER_BUDGET)
            .await
        {
            Ok(ctx) => ctx,
            Err(err) => {
                return Err(
                    match record_pool_open_failure(self.deps, Some(provider), &err) {
                        PullMiss::LocalFault | PullMiss::FundingNeeded => {
                            err.context(LocalPullFault)
                        }
                        PullMiss::Clean | PullMiss::BelowMargin | PullMiss::Unfunded => err,
                    },
                );
            }
        };
        // A binding is signed with the buyer key, so its failure carries
        // `LocalPullFault` and ends the pull.
        let ctx = bind_upstream_ctx(self.deps, ctx)?;
        let pool_id = ctx.pool_id;
        span.record("pool_id", tracing::field::display(pool_id));
        *self.pool.lock().unwrap_or_else(PoisonError::into_inner) = Some(pool_id);
        let ledger = lane_ledger(self.deps, provider, &ctx);
        {
            // One settle per lane ledger: a lane rebuilt on the same ledger
            // keeps the settle it has.
            let mut settles = self.settles.lock().unwrap_or_else(PoisonError::into_inner);
            if !settles
                .iter()
                .any(|settle| settle.pool_id == pool_id && Arc::ptr_eq(&settle.ledger, &ledger))
            {
                settles.push(SettleOnDrop {
                    deps: Arc::clone(self.deps_lock),
                    provider_addr: provider,
                    pool_id,
                    prior_amount: ctx.prior_amount,
                    ledger: Arc::clone(&ledger),
                    persisted: Mutex::new(None),
                });
            }
        }
        let ctx = Arc::new(std::sync::Mutex::new(ctx));
        let source = PeerSource::new(
            &self.deps.endpoint,
            EndpointAddr::new(pk),
            Arc::clone(&ctx),
            Arc::clone(&ledger),
            &self.deps.stream_domain,
            self.namespace_id,
            self.deps.config.max_blob_size_bytes,
            rate_ceiling,
            self.deadlines,
            // A stream on the node's shared connection to the upstream, whose
            // driver runs on the main runtime.
            Some(self.deps.connections.clone()),
        );
        let source = PrimedSource::new(
            TimedSource::new(
                source,
                Arc::clone(&self.deps.metrics),
                Some(Arc::clone(&self.deps.attestations)),
            )
            .in_span(span),
        );
        let mut lane = StreamCandidate::new(source, ctx, ledger);
        lane.coverage = Some(coverage);
        Ok(lane)
    }

    /// Build the handshake holder's lane and park the handshake's pull on it,
    /// for the pull's first start of that holder (#2063). The pull is parked
    /// only on the lane it was paid through: the same pool and the same lane
    /// ledger. Otherwise it is closed.
    async fn prime(&self, primed: PrimedHandshake, provider: Address) {
        let lane = match self.build_lane(provider).await {
            Ok(lane) => lane,
            Err(err) => {
                debug!(error = %format_args!("{err:#}"), "node-origin: the primed holder's lane did not build; closing the primed pull");
                return;
            }
        };
        let pool_id = lane
            .ctx
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pool_id;
        if primed.paid_through(pool_id, &lane.ledger) {
            primed.park_on(&lane.source, self.hash_bytes);
        } else {
            debug!("node-origin: the primed pull is not on its holder's lane; closing it");
        }
        *self.primed.lock().unwrap_or_else(PoisonError::into_inner) = Some((provider, lane));
    }

    /// A fresh discovery and open round over the providers this pull has not
    /// admitted. The handshake's round stopped at the first holders whose
    /// coverage spans the blob, so the providers it did not open, and any the
    /// lookup names now, may hold a range the admitted holders left. Every
    /// stream the round opens is cancelled: each lane opens its own. Returns
    /// the holders it admitted.
    async fn rediscover(&self) -> Vec<Holder> {
        let known = self
            .seen
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let fresh = |id: &DhtNodeId| !known.contains(id.as_bytes());
        let namespace_id = U256::from_be_bytes(self.namespace_id);
        let discovered = discover(
            self.deps,
            self.hash_bytes,
            namespace_id,
            Some(DhtNodeId::from_bytes(self.requester)),
        )
        .await;
        let providers: Vec<DhtNodeId> = discovered.providers.into_iter().filter(fresh).collect();
        let attested: Vec<DhtNodeId> = discovered.attested.into_iter().filter(fresh).collect();
        let mut admitted = Vec::new();
        if (!providers.is_empty() || !attested.is_empty())
            && let Ok(ctx) = discovery_ctx(self.deps).await
        {
            let spec = OpenSpec::new(ctx, self.namespace_id, (0, 0));
            let found = open_and_rank(
                self.deps,
                providers,
                &attested,
                self.hash_bytes,
                namespace_id,
                &spec,
                &mut OpenTally::default(),
            )
            .await;
            drop(found.streams);
            admitted = self.admit(found.ranked);
            debug!(
                hash = %DhtHash::from_bytes(self.hash_bytes),
                found = admitted.len(),
                "node-origin: rediscovered holders for the pull"
            );
        }
        admitted
    }
}

impl<'a> SourceProvider for NodeSources<'a> {
    type Source = NodeSource<'a>;

    fn discover(&self, _hash: [u8; 32]) -> SourceFuture<'_, Vec<Holder>> {
        Box::pin(async move { Ok(self.rediscover().await) })
    }

    fn connect<'b>(
        &'b self,
        holder: &'b Holder,
        _ended: &'b CancellationToken,
    ) -> SourceFuture<'b, StreamCandidate<Self::Source>> {
        Box::pin(self.build_lane(holder.provider))
    }

    fn built(&self, provider: Address) -> Option<StreamCandidate<Self::Source>> {
        let mut primed = self.primed.lock().unwrap_or_else(PoisonError::into_inner);
        if primed.as_ref().is_some_and(|(p, _)| *p == provider) {
            return primed.take().map(|(_, lane)| lane);
        }
        None
    }

    /// Score and suppress as the outcome says. A holder whose source fault is
    /// not backpressure leaves the pull (the set reads the action only for a
    /// source fault that is not a decline). A backpressure refusal usually
    /// clears with time, so that holder is held off for
    /// [`backpressure_backoff`] and asked again, until the pull has waited
    /// [`MAX_BACKPRESSURE_RETRIES`] times with no leg that delivers (#2178).
    fn on_outcome(&self, holder: &Holder, outcome: LaneOutcome<'_>) -> OutcomeAction {
        let (pk, rate_per_mb, speculative, span) = {
            let holders = self.lock_holders();
            let Some(terms) = holders.get(&holder.provider) else {
                return OutcomeAction::Keep;
            };
            (
                terms.pk,
                terms.candidate.rate_per_mb,
                terms.speculative,
                terms.span.clone(),
            )
        };
        for settle in self
            .settles
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .filter(|settle| settle.provider_addr == holder.provider)
        {
            settle.settle();
        }
        let debit = |bytes: u64| {
            // ADR 041: a speculative buy debits the source's warming allowance
            // by the full buy cost of the bytes it pulled, in whole MB.
            if speculative {
                self.deps.config.warming.debit_speculative(
                    (*pk.as_bytes()).into(),
                    Hash::from_bytes(self.hash_bytes),
                    rate_per_mb.saturating_mul(mb_of(bytes)),
                );
            }
        };
        match outcome {
            LaneOutcome::Delivered { bytes, elapsed } => {
                // Progress restores the whole backpressure budget: the budget
                // bounds a holder that refuses every retry, not a long pull
                // that meets several separate cap events.
                if bytes > 0 {
                    self.backpressure_waits.store(0, Ordering::Relaxed);
                }
                span.record("outcome", "filled");
                debit(bytes);
                record_outcome(
                    self.deps,
                    holder.provider,
                    &Outcome::Delivered { bytes, elapsed },
                );
                OutcomeAction::Keep
            }
            LaneOutcome::Failed { err, verdict } => {
                let cause = verdict.cause;
                // A clean leg that moved neither frontier (#2194) was served
                // and paid for, so a speculative buy spends its allowance on
                // it as on a delivery.
                if let Some(stuck) = err.downcast_ref::<LegNoProgress>() {
                    debit(stuck.len);
                }
                if cause == Cause::Corruption {
                    warn!(
                        provider = %pk, provider_addr = %holder.provider,
                        "node-origin: upstream served bao-corrupt bytes; scoring Corruption"
                    );
                    self.deps.metrics.node_pull_through_upstream_verify_failed();
                }
                if record_backpressure_refusal(self.deps, holder.provider, err, cause).is_some() {
                    let waits = self.backpressure_waits.load(Ordering::Relaxed);
                    if waits >= MAX_BACKPRESSURE_RETRIES {
                        span.record("outcome", "backpressure_exhausted");
                        record_backpressure_exhausted(self.deps, pk, self.hash_bytes, waits);
                        return OutcomeAction::Drop;
                    }
                    let attempt = waits.saturating_add(1);
                    self.backpressure_waits.store(attempt, Ordering::Relaxed);
                    span.record("outcome", "backpressure");
                    self.deps.metrics.node_pull_backpressure_backoffs();
                    return OutcomeAction::Hold(backpressure_backoff(attempt));
                }
                span.record(
                    "outcome",
                    match verdict.fault {
                        Fault::Source => "reassigned",
                        Fault::Unaffordable => "unfunded",
                        Fault::Fatal(_) => "terminal",
                        Fault::Transient => cause.as_str(),
                    },
                );
                // The pull ends at this node's cap on bytes held, and
                // `run_pull_leg` meters it once.
                if cause != Cause::Oversize {
                    let _ = classify_pull_failure(
                        self.deps,
                        pk,
                        holder.provider,
                        self.hash_bytes,
                        self.pool_id(),
                        err,
                        cause,
                    );
                }
                OutcomeAction::Drop
            }
        }
    }
}

/// Fill `[offset, offset + len)` of `hash` into `engine`'s cache from the
/// holders in `target`, through [`decdn_client::acquire`], and record the
/// fill's end on `session` ([`FillSession::mark_ended`]).
///
/// The pull paces every lane with a [`CreditPacer`] on the serve leg's credit
/// and nearest demand ([`DownstreamWait`], ADR 003 § Credit Window, ADR 037):
/// it never runs further ahead of the serve leg's credit frontier than
/// [`decdn_client::PULL_AHEAD_BYTES`], and it draws nothing while the stream
/// holds no credit. A pull that verifies no byte for
/// [`outer_pull_deadline`], other than while it waits on its payer, gives up.
///
/// It runs after the serve leg signed and sent `ok: true`, so a failure
/// reaches the client as a truncated stream, never as a signed `NotFound`.
/// The serve's end cancels it (`cancel`, #1610): the pull stops, and each
/// lane's [`SettleOnDrop`] persists its buyer watermark (#852).
///
/// # Off the accept task, on its own runtime
///
/// The acquire future is non-`Send` (its store fill is non-`Send`), which the
/// iroh `ProtocolHandler::accept` bound forbids on the serve task. So the
/// orchestration spawns a dedicated OS thread with its OWN current-thread
/// tokio runtime and `block_on`s this. All inputs are therefore OWNED +
/// `'static`: `deps_lock` is a clone of [`super::NodeOrigin::deps_arc`], read
/// via `get()` here so the deps are borrowed only within this runtime's scope.
/// The shared [`FillSession`]'s downstream watch crosses runtimes safely, and
/// the [`CacheEngine`] store actor is reached through its own channel. Every
/// lane opens its streams on the shared [`NodeOriginDeps::connections`] map,
/// which dials on the main runtime, because a connection's QUIC driver runs on
/// the runtime that dials it and this runtime drops when the pull returns.
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
pub(crate) async fn run_pull_leg(
    deps_lock: Arc<OnceLock<NodeOriginDeps>>,
    target: PullLegTarget,
    engine: CacheEngine,
    hash: Hash,
    offset: u64,
    len: u64,
    session: Arc<FillSession>,
    cancel: CancellationToken,
) {
    let hash_bytes = *hash.as_bytes();
    let Some(deps) = deps_lock.get() else {
        session.mark_ended(Err(FillError::new(
            "node-origin pull lost its dependencies mid-serve",
        )));
        return;
    };
    // A zero/unusable deadline config is OUR fault (metered as such where it is
    // raised); fail the serve rather than open a lane that cannot legally run.
    let deadlines = match deps.config.deadlines() {
        Ok(deadlines) => deadlines,
        Err(err) => {
            session.mark_ended(Err(FillError::new(format!(
                "node-origin pull has unusable deadlines: {err:#}"
            ))));
            return;
        }
    };
    let (parts, primed) = target.into_parts();
    let proven = match parts
        .size_proof
        .as_ref()
        .map(|proof| decdn_client::check_size_proof(hash_bytes, proof))
    {
        Some(Ok(proven)) if proven.get() == parts.total_bytes => proven,
        _ => {
            session.mark_ended(Err(FillError::new(
                "node-origin pull: the target's size carries no proof",
            )));
            return;
        }
    };
    let total_bytes = proven.get();

    let admit_store = CacheStore::new(engine, hash, total_bytes)
        .with_session(Some(Arc::clone(&session)))
        .on_admitted(super::counting_received(&deps.metrics));
    let pacer = CreditPacer {
        paid_base: session.served_start(),
    };
    let stop = StopPolicy::new(
        false,
        Some(outer_pull_deadline(
            deps.config.pull_timeout,
            deps.config.stall_window,
        )),
        Arc::default(),
    );
    let pacing_wait = DownstreamWait::for_session(&session, hash, Arc::clone(&deps.metrics))
        .holding(Arc::clone(&stop.clock));
    let downstream = || pacing_wait.frontier();
    let pacing = ConsumptionPacing {
        downstream: &downstream,
        pacing_wait: &pacing_wait,
    };
    let gate = RecoveryGate::with_settle(settle_window(deps.config.upstream_pool_refresh));

    let sources = NodeSources {
        deps,
        deps_lock: &deps_lock,
        hash_bytes,
        namespace_id: parts.namespace_id,
        requester: parts.requester,
        deadlines,
        cancel: &cancel,
        holders: Mutex::new(HashMap::new()),
        seen: Mutex::new(HashSet::new()),
        backpressure_waits: AtomicU32::new(0),
        primed: Mutex::new(None),
        pool: Arc::new(Mutex::new(None)),
        settles: Mutex::new(Vec::new()),
    };
    let pool = Arc::clone(&sources.pool);
    let ledgers = Arc::clone(&deps.ledgers);
    let funder = NodeFunder::new(
        Arc::clone(&deps.buyer),
        Arc::clone(&deps.metrics),
        deps.buyer.pool_deposit().unwrap_or(U256::ZERO),
    )
    .with_pool_spent(Box::new(move || {
        let pool_id = *pool.lock().unwrap_or_else(PoisonError::into_inner);
        pool_id.map(|pool_id| ledgers.pool_committed(pool_id))
    }));

    // The handshake's holder starts first, so its first leg adopts the primed
    // pull; the rest follow in rank order.
    let mut candidates = parts.candidates;
    let primed_holder = primed
        .as_ref()
        .map(PrimedHandshake::candidate_ix)
        .filter(|&ix| ix < candidates.len());
    if let Some(ix) = primed_holder {
        let first = candidates.remove(ix);
        candidates.insert(0, first);
    }
    let primed_operator = primed_holder.and(candidates.first().map(|c| c.operator));
    let holders = sources.admit(candidates);

    // The plan never reaches past the request's end, past the bytes the node
    // holds for one blob, or past the blob's own end. A plan of `0` is to the
    // end, which the empty blob's plan always is.
    let len =
        planned_len(len, deps.config.max_blob_size_bytes).min(total_bytes.saturating_sub(offset));
    let ranges = [(offset, len)];

    // The handshake's pull is parked only when it is the pull's own first leg:
    // a store that holds part of the range cuts another one.
    if let (Some(primed), Some(operator)) = (primed, primed_operator) {
        let provider = Some(operator).filter(|provider| {
            *provider != Address::ZERO && holders.iter().any(|h| h.provider == *provider)
        });
        let first = primed
            .opens_first(
                &admit_store,
                &ranges,
                total_bytes,
                deps.config.max_blob_size_bytes,
            )
            .await;
        if let Some(provider) = provider.filter(|_| first) {
            sources.prime(primed, provider).await;
        }
    }
    // The first verified bytes that land move the hash's attestation to the
    // persistent store (ADR 022 § Origin Attestation). A pull reports position
    // 0 before anything landed.
    let landed = |position: u64, _bound: u64| {
        if position > 0 {
            deps.attestations.landed(&hash_bytes);
        }
    };
    let env = AcquireEnv {
        pacer: &pacer,
        funder: &funder,
        recovery: &gate,
        credentials: None,
        max_lanes: MAX_LANES,
        stop: &stop,
        on_progress: Some(&landed),
        ledgers: None,
        pacing: Some(&pacing),
        // Each lane's source holds the cap on bytes held, so a pull lands the
        // cap's worth and the serve leg delivers what landed (#1895).
        max_blob_bytes: 0,
        run: None,
    };

    let mut ended = None;
    for _ in 0..MAX_POOL_PASSES {
        // Each pass starts from every holder admitted so far, so a holder a
        // rediscovery found in an earlier pass stays in the pull.
        let mut set =
            SourceSet::new(&sources, hash_bytes, Arc::default(), sources.admitted()).covered_only();
        let pass = acquire(
            AcquireTarget {
                store: &admit_store,
                hash: hash_bytes,
                total_bytes: proven,
                ranges: &ranges,
            },
            &mut set,
            &env,
        );
        let outcome = tokio::select! {
            biased;
            () = cancel.cancelled() => None,
            result = pass => Some(result),
        };
        let replaced = matches!(
            &outcome,
            Some(Err(err)) if err.downcast_ref::<decdn_client::PoolReplaced>().is_some()
        );
        ended = outcome;
        if !replaced {
            break;
        }
        gate.start_next_pass();
    }
    let holder_count = sources.lock_holders().len();
    if ended.is_none() {
        for terms in sources.lock_holders().values() {
            terms.span.record("outcome", "cancelled");
        }
    }
    // Every lane's watermark settles before the fill's end is recorded.
    drop(sources);
    let result = match ended {
        // The serve ended first, so nobody reads the fill's end.
        None => Ok(()),
        Some(Ok(())) => {
            deps.metrics.outbound_stream_ended(true);
            Ok(())
        }
        Some(Err(err)) => {
            deps.metrics.outbound_stream_ended(false);
            if err.downcast_ref::<decdn_client::BlobTooLarge>().is_some() {
                deps.metrics.node_pull_too_large();
            }
            Err(fill_error(&err, hash, offset, len, holder_count))
        }
    };
    session.mark_ended(result);
}

/// The fill error for a pull of `[offset, offset + len)` of `hash` that ended
/// with `err`. A pull that ended at this node's cap on bytes held, or because
/// free disk is low, has its own fill error, so the serve leg delivers what
/// landed and refuses the rest.
fn fill_error(err: &anyhow::Error, hash: Hash, offset: u64, len: u64, holders: usize) -> FillError {
    if err.downcast_ref::<decdn_client::BlobTooLarge>().is_some() {
        return FillError::held_bytes_cap(format!("{err:#}"));
    }
    if err.chain().any(decdn_cache::ended_on_low_disk) {
        info!(
            %hash, offset, len,
            "node-origin pull ended before the range was filled: free disk is low"
        );
        return FillError::low_disk(format!("node-origin pull: {err:#}"));
    }
    if err
        .downcast_ref::<decdn_client::NoAffordableSource>()
        .is_some()
    {
        warn!(
            %hash, offset, len,
            "node-origin pull ended funding needed: the holders of a still-missing range \
             refuse this node's funding and no recovery step can raise it"
        );
        return FillError::new("node-origin pull: funding needed (this node's buyer pool)");
    }
    warn!(
        %hash, offset, len, holders,
        error = %decdn_common::redact::sanitize_err_chain(err),
        "node-origin pull ended before the range was filled"
    );
    FillError::new(format!("node-origin pull: {err:#}"))
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]
mod tests;
