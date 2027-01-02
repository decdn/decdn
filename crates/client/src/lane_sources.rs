//! The [`SourceProvider`] a paid fetch runs its acquire loop over: where
//! a blob `decdn get` and every entry of a bundle pull find a blob's holders and
//! build their paid lanes.
//!
//! Discovery is [`resolve_target_node`]; a lane is one provider's pool lane
//! (`build_multi_lane`). The first lane adopts the stream discovery opened on
//! its node, so the fetch's first leg costs no second round trip. The provider
//! records each built lane's watermark handle, so the command persists what every lane paid once the fetch ends,
//! and files each delivery fault in the peer store the next run's fast path
//! reads.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};

use alloy::dyn_abi::Eip712Domain;
use alloy::primitives::Address;
use decdn_bao_range::AlignedRange;
use decdn_incentive::{LaneKey, PoolId};
use iroh::RelayUrl;
use tokio_util::sync::CancellationToken;

use crate::buyer_pool::WatermarkRow;
use crate::discovery::NodeCandidate;
use crate::driver::streamed_first_leg;
use crate::funding::PoolFunder;
use crate::lanes::{
    FaceLaneHandle, LaneDeps, LanePayer, build_multi_lane, lane_target, queue_face_watermarks,
};
use crate::origins::{OriginOutcome, OriginsNote, ask_origins};
use crate::session::{DiscoveryOptions, ProxyWarmingParams};
use crate::sink::PullReader;
use crate::source::{PrimedSource, SourceFuture, SourceStream};
use crate::stream_cap::LaneStreamCap;
use crate::streamer::stream_pacer;
use crate::targets::{
    Answer, Dropouts, LateOpens, NoServeTarget, OpenOpts, OpenOutcome, OpenSpec, OpenedSlot,
    OverLimit, ResolvedTargets, cancel_all, now_secs, open_pinned, pull_through_node,
    resolve_target_node, spawn_harvest,
};
use crate::{
    CredentialSlot, Holder, LaneLease, LaneLedgers, OpenedStream, PeerHealth, PeerSource,
    PoolContext, RateCeiling, RecoveryGate, SourceProvider, SourceRole, SourceSet, StopPolicy,
    StreamCandidate, UpstreamPullHeader, first_open, is_range_past_end,
};

/// The first leg the drive after a [`LaneSources::first_claim`] opens, so the
/// size open pulls that leg and the drive adopts the pull.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FirstLeg {
    /// A download under a [`crate::BudgetPacer`]: the whole blob.
    Whole,
    /// A streamed drive ([`crate::Streamer`]) of a byte window under its
    /// read-ahead: its first leg is cut to the read-ahead window.
    Streamed {
        /// The byte window, `(offset, len)`; a `len` of `0` runs to the end.
        window: (u64, u64),
        /// The streamer's read-ahead ([`crate::PullConfig::read_ahead_bytes`]).
        read_ahead: u64,
    },
    /// A size lookup: the blob's first byte, read for the size alone. It
    /// never adopts a discovery stream, and takes a size an answer proved
    /// with no lane and no open.
    Size,
}

impl FirstLeg {
    /// The streamed window and read-ahead this leg pulls: a size lookup's
    /// is the first byte with no read-ahead. `None` for a download.
    const fn streamed(self) -> Option<((u64, u64), u64)> {
        match self {
            Self::Whole => None,
            Self::Streamed { window, read_ahead } => Some((window, read_ahead)),
            Self::Size => Some(((0, 1), 0)),
        }
    }
}

/// A size no blob reaches, for the leg a streamed size open pulls before it
/// knows the size: a leg that ends inside the blob ends at the same byte for
/// every larger size, and a node clamps a pull that runs past the end.
const UNBOUNDED_SIZE: u64 = 1 << 62;

/// A fetch's first size ([`LaneSources::first_claim`]): a size a holder
/// proved in its answer to an open.
#[derive(Debug)]
pub struct FirstClaim {
    /// The proven size.
    pub total_bytes: crate::ProvenSize,
    /// Every holder known when the size was proven.
    pub holders: Vec<Holder>,
}

/// `hint` (a size proven before the fetch) as the first size over `holders`,
/// or, with none, what `open` learns from the proven header of an open. A
/// size proven before the fetch needs no open.
///
/// # Errors
///
/// The error `open` ends with.
async fn first_claim_or_open<F, Fut>(
    hint: Option<crate::ProvenSize>,
    holders: Vec<Holder>,
    open: F,
) -> anyhow::Result<FirstClaim>
where
    F: FnOnce(Vec<Holder>) -> Fut,
    Fut: std::future::Future<Output = anyhow::Result<FirstClaim>>,
{
    match hint {
        Some(total_bytes) => Ok(FirstClaim {
            total_bytes,
            holders,
        }),
        None => open(holders).await,
    }
}

/// The span a size open of `first_leg` pulls for `hash`, or `None` when the
/// size comes from a whole open: a download, the empty blob, or a window that
/// holds no byte.
///
/// A streamed drive's first leg is cut to its read-ahead window
/// ([`streamed_first_leg`]). Its end does not depend on the size while the
/// blob runs past it, so the span is the leg of an unbounded blob. A node
/// clamps a pull that runs past the end, so on a shorter blob the pull is the
/// clamped leg. A holder serves the empty blob only as a whole, and refuses
/// any other range of it.
pub(crate) fn size_open_span(
    hash: [u8; 32],
    first_leg: FirstLeg,
    max_blob_bytes: u64,
) -> Option<AlignedRange> {
    let (window, read_ahead) = first_leg.streamed()?;
    if hash == decdn_protocol::EMPTY_ROOT {
        return None;
    }
    streamed_first_leg(
        &stream_pacer(read_ahead),
        window,
        max_blob_bytes,
        UNBOUNDED_SIZE,
    )
}

/// The span a fetch's discovery opens ask for, `(byte_offset, byte_len)`: the
/// span of its first leg (`size_open_span`), or the whole blob, `(0, 0)`. The
/// winner's stream is then the first leg, and the fetch adopts it
/// ([`LaneSources::first_claim`]).
#[must_use]
pub fn discovery_span(hash: [u8; 32], first_leg: FirstLeg, max_blob_bytes: u64) -> (u64, u64) {
    size_open_span(hash, first_leg, max_blob_bytes)
        .map_or((0, 0), |span| (span.fetch_start(), span.fetch_len()))
}

/// The range the streamed drive's first leg asks for, when the pull of `span`
/// at the proven `total_bytes` is that leg; `None` otherwise.
///
/// The streamer sizes its store at the proven size, and the leg's range
/// carries that size, so the range is built against it. The pull is the leg
/// only when the node served exactly the leg's span: the span clamped to the
/// proven size.
pub(crate) fn primed_first_leg(
    first_leg: FirstLeg,
    max_blob_bytes: u64,
    span: &AlignedRange,
    total_bytes: u64,
) -> Option<AlignedRange> {
    let (window, read_ahead) = first_leg.streamed()?;
    streamed_first_leg(
        &stream_pacer(read_ahead),
        window,
        max_blob_bytes,
        total_bytes,
    )
    .filter(|leg| {
        leg.fetch_start() == span.fetch_start()
            && leg.fetch_end() == span.fetch_end().min(total_bytes)
    })
}

/// Open the whole blob for its signed header: a download's first leg, primed
/// at `align_range(0, 0, n)`, which holds for every `n`.
///
/// # Errors
///
/// The open's fault.
async fn open_whole_primed(
    source: &PeerSource<'_>,
    hash: [u8; 32],
) -> anyhow::Result<(UpstreamPullHeader, PullReader, Option<AlignedRange>)> {
    let (header, whole) = source.open_whole(hash).await?;
    let range = decdn_bao_range::align_range(0, 0, header.total_bytes).ok();
    Ok((header, whole, range))
}

/// A lane's adoption of a discovery stream as its first leg
/// ([`LaneSources::first_claim`]): the header, the pull, the range the drive's
/// first leg asks for when the pull is that leg, and when the stream answered.
type AdoptedLeg = anyhow::Result<(
    UpstreamPullHeader,
    PullReader,
    Option<AlignedRange>,
    tokio::time::Instant,
)>;

/// What a failed fetch's lanes saw, for explaining the failure to the user
/// ([`LaneSources::fault_context`]).
#[derive(Debug, Clone)]
pub struct FaultContext {
    /// The context of the first lane built; `None` before any lane is built.
    pub first_lane: Option<Arc<Mutex<PoolContext>>>,
    /// The pool the run's lanes pay from, once a lane is built.
    pub pool_id: Option<PoolId>,
    /// Whether the fetch pays from a delegated pool under a capability.
    pub delegated: bool,
}

/// The [`SourceProvider`] a paid fetch runs its acquire loop over.
pub struct LaneSources<'a, P> {
    deps: &'a LaneDeps<'a, P>,
    discovery: &'a DiscoveryOptions,
    relays: &'a [RelayUrl],
    /// What every lane signs under: the owned payer's lane key, or the
    /// delegated slot it reads at each lane build.
    payer: LanePayer<'a>,
    voucher_dom: &'a Eip712Domain,
    /// The slot generation whose key's earlier spend was last recorded in the
    /// slot ([`Self::seed_spend`]); `u64::MAX` before the first record.
    seeded: AtomicU64,
    /// Serializes each lane's pool open-or-reuse: across one fetch's
    /// concurrently built lanes, which all open or reuse the one pool, and
    /// across sibling fetches on that pool (a bundle pull).
    open_lock: Option<&'a tokio::sync::Mutex<()>>,
    /// The run's shared voucher-ledger registry (a bundle pull); `None` for a
    /// solo fetch.
    ledgers: Option<&'a LaneLedgers>,
    /// The run's per-provider stream cap (a bundle pull): a lane, the first
    /// open's included, holds one of its provider's permits while its own
    /// worker runs, and takes a free one again to start again.
    lane_cap: Option<&'a LaneStreamCap>,
    /// The fetch's funding recovery gate: the first open and the acquire loop
    /// share it, and so does every entry of a bundle pull and a pass that runs
    /// again against a replaced pool.
    recovery: &'a Arc<RecoveryGate>,
    /// Every source's node.
    nodes: Mutex<Nodes>,
    /// The streams discovery left open on the holders, keyed by node
    /// ([`ResolvedTargets::opened`]), until [`Self::first_claim`] adopts one
    /// and cancels the rest. A stream still held when the sources drop is
    /// cancelled.
    opened: OpenedSlot,
    peer_store: crate::PeerStore,
    /// Every built lane's watermark handle, in build order.
    handles: Mutex<Vec<FaceLaneHandle>>,
    /// The lane that answered the first open, handed to the fetch's first
    /// start of its provider ([`SourceProvider::built`]), or to the first
    /// `connect` for it.
    parked: Mutex<HashMap<Address, StreamCandidate<PrimedSource<PeerSource<'a>>>>>,
    /// The proven size of the last resolve that gave one
    /// ([`ResolvedTargets::size_hint`]): the fetch's first size.
    size_hint: Mutex<Option<crate::ProvenSize>>,
    /// The pending opens of the latest round the holders came from
    /// ([`ResolvedTargets::late`]), until [`SourceProvider::arrivals`] has
    /// read the last answer.
    late: Mutex<Option<LateOpens>>,
    /// Every verified answer of the fetch's rounds, with the connection it
    /// came on, until the fetch files them in the peer store once its lanes
    /// have run ([`Self::file_answers`]).
    answers: Mutex<Vec<Answer>>,
    /// Each provider's rate ceiling in this fetch, keyed by its on-chain
    /// address: its first verified quote, under the fetch's
    /// `max_rate_per_mb`. Every lane built for the provider holds a clone.
    ceilings: Mutex<HashMap<Address, RateCeiling>>,
    /// What the last origin round found
    /// ([`SourceProvider::origins_note`]).
    origins_note: Mutex<Option<OriginsNote>>,
    /// An answer came from a source that another payment pool pays
    /// ([`SourceProvider::routed_elsewhere`]).
    routed_away: AtomicBool,
    /// The last round left a node or an origin unheard
    /// ([`SourceProvider::unheard`]).
    unheard: AtomicBool,
    /// How the nodes of the last round that asked nodes dropped out
    /// ([`SourceProvider::round_note`]). An origin round leaves it as it is.
    dropouts: Mutex<Dropouts>,
}

impl<P> std::fmt::Debug for LaneSources<'_, P> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LaneSources")
            .field("payer", &self.payer)
            .field("relays", &self.relays.len())
            .finish_non_exhaustive()
    }
}

impl<'a, P> LaneSources<'a, P>
where
    P: alloy::providers::Provider + Clone + 'static,
{
    /// A provider over the fetch's shared `deps`.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        deps: &'a LaneDeps<'a, P>,
        discovery: &'a DiscoveryOptions,
        relays: &'a [RelayUrl],
        payer: LanePayer<'a>,
        voucher_dom: &'a Eip712Domain,
        open_lock: Option<&'a tokio::sync::Mutex<()>>,
        ledgers: Option<&'a LaneLedgers>,
        lane_cap: Option<&'a LaneStreamCap>,
        recovery: &'a Arc<RecoveryGate>,
    ) -> Self {
        Self {
            deps,
            discovery,
            relays,
            payer,
            voucher_dom,
            seeded: AtomicU64::new(u64::MAX),
            open_lock,
            ledgers,
            lane_cap,
            recovery,
            nodes: Mutex::default(),
            opened: OpenedSlot::default(),
            peer_store: crate::PeerStore::open(&deps.site.data_dir),
            handles: Mutex::new(Vec::new()),
            parked: Mutex::new(HashMap::new()),
            size_hint: Mutex::new(None),
            late: Mutex::new(None),
            answers: Mutex::new(Vec::new()),
            ceilings: Mutex::new(HashMap::new()),
            origins_note: Mutex::new(None),
            routed_away: AtomicBool::new(false),
            unheard: AtomicBool::new(false),
            dropouts: Mutex::default(),
        }
    }

    /// `provider`'s rate ceiling in this fetch ([`RateCeiling`]).
    fn rate_ceiling(&self, provider: Address) -> RateCeiling {
        self.ceilings
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(provider)
            .or_insert_with(|| RateCeiling::new(self.deps.max_rate_per_mb))
            .clone()
    }

    /// The holders `targets` names, indexing each one's node for `connect`.
    /// A proven size is kept for [`Self::first_claim`], the served holders'
    /// open streams for the first claim to pay on, the round's pending opens
    /// for [`SourceProvider::arrivals`], and its answers for the peer store
    /// ([`Self::file_answers`]). Each holder's verified quote in `targets` is
    /// its first quote in the fetch, unless it has one ([`RateCeiling`]).
    /// Each registry row an answer refuted gets a failure in the peer store.
    /// An origin round's answers ([`ResolvedTargets::last_resort`]) never go
    /// there: the store's fast path would then pick an origin before a node.
    /// The nodes that stand by come next ([`SourceRole::Standby`]), and those
    /// above the price limit last ([`Holder::over_limit`]).
    pub fn holders_from(&self, targets: &ResolvedTargets) -> Vec<Holder> {
        self.unheard
            .store(targets.dropouts.unheard(), Ordering::Relaxed);
        if !targets.last_resort {
            *self.lock_dropouts() = targets.dropouts;
        }
        if let Some(hint) = targets.size_hint {
            *self
                .size_hint
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = Some(hint);
        }
        if let Some(late) = targets.late.take() {
            *self.lock_late() = Some(late);
        }
        self.answers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .extend(targets.answers.iter().cloned());
        for &operator in &targets.refuted {
            self.file(PeerEvent::Failure {
                operator,
                at_secs: now_secs(),
            });
        }
        let opened = targets.opened.take();
        let served: std::collections::HashSet<iroh::PublicKey> = opened.keys().copied().collect();
        if !opened.is_empty() {
            self.opened.replace(opened);
        }
        let holders: Vec<Holder> = {
            let mut nodes = self.lock_nodes();
            holders_from(targets, &served, &mut nodes)
                .into_iter()
                .filter(|holder| {
                    // No pass pays it, so none waits for another to.
                    if holder.over_limit.is_some() {
                        return true;
                    }
                    let hint = nodes
                        .get(&holder.provider)
                        .and_then(|node| targets.pool_hints.get(&node.node_id));
                    self.pays(holder, hint.map(Vec::as_slice))
                })
                .collect()
        };
        for holder in &holders {
            let Some(node_id) = self.lock_nodes().get(&holder.provider).map(|n| n.node_id) else {
                continue;
            };
            if let Some(&(_, _, rate_per_mb, _)) =
                targets.samples.iter().find(|(id, _, _, _)| *id == node_id)
            {
                self.rate_ceiling(holder.provider).note_quote(rate_per_mb);
            }
        }
        holders
    }

    /// Whether the fetch asks origins at all ([`ChainConfig::asks_origins`]).
    ///
    /// [`ChainConfig::asks_origins`]: crate::session::ChainConfig::asks_origins
    fn asks_origins(&self) -> bool {
        self.deps
            .chain
            .asks_origins(self.deps.namespace_id, self.discovery)
    }

    /// Ask the origins of the fetch's namespace ([`ask_origins`]) and name the
    /// ones that answer and that this pass pays. Each answer, and each reason
    /// for none, is kept for [`SourceProvider::origins_note`].
    ///
    /// # Errors
    ///
    /// The origins could not be asked, and a later try may be able to: the
    /// payer's context or the origin read failed.
    async fn ask_origins(&self, hash: [u8; 32]) -> anyhow::Result<Vec<Holder>> {
        let Some(origin_assignment) = self.deps.chain.governance.origin_assignment else {
            return Ok(Vec::new());
        };
        let note = |said: String| {
            *self
                .origins_note
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = Some(OriginsNote::Round(said));
        };
        let ctx = self.discovery_ctx().await.inspect_err(|err| {
            note(format!(
                "the namespace's origins were not asked: {}",
                decdn_common::redact::sanitize_err_chain(err)
            ));
        })?;
        let spec = OpenSpec {
            conns: self.deps.connections,
            ctx: &ctx,
            namespace_id: self.deps.namespace_id,
            span: (0, 0),
            max_rate_per_mb: self.deps.max_rate_per_mb,
        };
        let round = ask_origins(
            self.deps.chain,
            origin_assignment,
            self.relays.first(),
            hash,
            spec,
        )
        .await;
        note(round.note);
        match round.outcome {
            OriginOutcome::Targets(targets) => {
                // As after a rediscovery: each lane opens its own legs.
                cancel_all(targets.opened.take());
                Ok(self.holders_from(&targets))
            }
            OriginOutcome::NoneWill
            | OriginOutcome::NoneCan
            | OriginOutcome::Unread { permanent: true } => {
                self.unheard.store(round.unheard, Ordering::Relaxed);
                Ok(over_limit_holders(
                    &round.over_limit,
                    &mut self.lock_nodes(),
                ))
            }
            OriginOutcome::Unread { permanent: false } => {
                anyhow::bail!("could not read the namespace's origins")
            }
        }
    }

    /// The context and span a discovery open of this fetch sends: the payer's
    /// pool, key, binding and capability ([`crate::funding::discovery_ctx`]),
    /// on the pool a built lane of the run already pays from when there is
    /// one, for the whole blob.
    ///
    /// # Errors
    ///
    /// Any error [`crate::funding::discovery_ctx`] returns.
    pub async fn discovery_ctx(&self) -> anyhow::Result<PoolContext> {
        crate::funding::discovery_ctx(
            self.deps.store.as_ref(),
            self.deps.contract,
            self.payer,
            (&self.deps.chain.governance, self.deps.pool.deployment),
            self.deps.endpoint,
            self.voucher_dom,
            self.deps.funding.pool_id(),
        )
        .await
    }

    /// Whether this pass pays `holder`, whose discovery answer gave `hint`
    /// ([`crate::pool_route::PoolPasses::admits`], or
    /// [`crate::pool_route::PoolPasses::admits_origin`] for an origin). A standby routed to another
    /// pool is left out and asks for no pass of its own.
    fn pays(&self, holder: &Holder, hint: Option<&[decdn_protocol::PoolAccount]>) -> bool {
        let (passes, pass) = (self.deps.passes, self.deps.pool.deployment);
        if holder.role == SourceRole::Standby {
            return passes.route().choose(hint) == Some(pass);
        }
        let paid = match holder.role {
            SourceRole::Origin => passes.admits_origin(pass, holder.provider, hint),
            SourceRole::Node | SourceRole::Standby => passes.admits(pass, holder.provider, hint),
        };
        if !paid {
            self.routed_away.store(true, Ordering::Relaxed);
        }
        paid
    }

    /// The [`Holder`] for a late `join` ([`admit_late`]) whose answer signed
    /// `quote`, its first quote in the fetch unless it has one
    /// ([`RateCeiling`]). Each one but a standby counts as joined. `None` when
    /// the join's operator is already in the set, or when this pass does not
    /// pay it. `last_resort` marks an origin round's answer.
    fn register_late(
        &self,
        join: LateJoin,
        quote: Option<u64>,
        last_resort: bool,
    ) -> Option<Holder> {
        let hint = match &join {
            LateJoin::Holder(holder) => holder.payment_pools.clone(),
            LateJoin::Proxy(node) | LateJoin::Standby(node) => node.payment_pools.clone(),
        };
        let holder = admit_late(&mut self.lock_nodes(), join, last_resort)?;
        if !self.pays(&holder, hint.as_deref()) {
            return None;
        }
        if let Some(rate_per_mb) = quote {
            self.rate_ceiling(holder.provider).note_quote(rate_per_mb);
        }
        if let Some(marks) = self.deps.marks
            && holder.role != SourceRole::Standby
        {
            marks.holder_joined();
        }
        Some(holder)
    }

    /// The funder a fetch over these sources runs its funding recovery step
    /// through: the pool the run's first built lane pays from. A delegated fetch has
    /// a zero working deposit, so its step has no funding path.
    pub fn funder(&self) -> PoolFunder<'_, P> {
        PoolFunder {
            contract: self.deps.contract,
            rpc: self.deps.rpc,
            store: self.deps.store.as_ref(),
            // The owner key of an owned run, read from the payer the lanes sign
            // under. A delegated run has nothing to fund, and names its key.
            owner: match self.payer {
                LanePayer::Owned(payer) => payer.owner().address(),
                LanePayer::Delegated(_) => self.deps.self_address,
            },
            deployment: self.deps.pool.deployment,
            token: self.deps.token,
            payment_pool_addr: self.deps.pool.deployment.payment_pool,
            working_deposit: self.deps.deposit.working_deposit,
            max_approve: self.deps.deposit.max_approve,
            open: self.deps.deposit.open,
            funding: self.deps.funding,
        }
    }

    /// A delegated fetch's credential slot, shared by every lane the fetch
    /// builds, with its current key's earlier spend recorded
    /// ([`Self::seed_spend`]). `None` for a fetch that pays from its own pool.
    pub fn credentials(&self) -> Option<CredentialSlot> {
        let LanePayer::Delegated(slot) = self.payer else {
            return None;
        };
        self.seed_spend(slot);
        Some(slot.clone())
    }

    /// Record in `slot` what earlier fetches signed under its current key: the
    /// delegate lanes this data dir records for the key in the capability's
    /// pool on the fetch's deployment, at every provider. Read once per slot
    /// generation, so a swapped-in key is counted from its own records; a
    /// failed read is tried again at the next lane build.
    ///
    /// A lane the run's registry already holds counts only the prior it was
    /// built with. The run's spend past that prior is counted from the
    /// registry ([`LaneLedgers::signed_by`]), and a sibling entry of a bundle
    /// may already have written it to the store, so the record would count it
    /// twice.
    fn seed_spend(&self, slot: &CredentialSlot) {
        let generation = slot.generation();
        if self.seeded.load(Ordering::Relaxed) == generation {
            return;
        }
        let signer = slot.current().signer.address();
        let pool_id = slot.pool_id();
        let deployment = self.deps.pool.deployment;
        let lanes = match self.deps.store.delegate_lanes(deployment, pool_id, signer) {
            Ok(lanes) => lanes,
            Err(error) => {
                // The headroom reads high until a read succeeds, so a spent cap
                // can read as the publisher's pool needing funds.
                tracing::warn!(
                    %pool_id,
                    %signer,
                    chain_id = deployment.chain_id,
                    payment_pool = %deployment.payment_pool,
                    %error,
                    "could not read this key's delegate lanes from the buyer store; its \
                     earlier spend is not counted against the capability until a read succeeds"
                );
                return;
            }
        };
        let recorded = lanes.iter().fold(
            alloy::primitives::U256::ZERO,
            |acc, (provider, progress)| {
                let lane = LaneKey {
                    pool_id,
                    signer,
                    provider: *provider,
                };
                let earlier = self
                    .ledgers
                    .and_then(|ledgers| ledgers.prior_amount(lane))
                    .unwrap_or(progress.last_amount);
                acc.saturating_add(earlier)
            },
        );
        slot.record_spend(signer, recorded);
        self.seeded.store(generation, Ordering::Relaxed);
    }

    /// The fetch's funding recovery gate.
    pub const fn recovery(&self) -> &Arc<RecoveryGate> {
        self.recovery
    }

    /// The fetch's first size (#2218), and the adoption of the stream
    /// discovery opened on the winning holder.
    ///
    /// With holders' streams open ([`Self::holders_from`]) and a first leg
    /// that is not a size lookup ([`FirstLeg::Size`]), an open of
    /// `first_leg` on one of `holders` learns the size one holder signs, with
    /// the acquire loop's recovery ([`first_open`]): a holder that faults cools
    /// and another is tried until one answers, a fault only the user can fix
    /// ends it, and `stop` gives up. A lane whose node discovery opened adopts
    /// that stream ([`PeerSource`]'s `adopt`) when the stream asked for the
    /// first leg's span and the lane pays from the stream's pool under its key
    /// and capability, so the answer costs no second round trip; any other
    /// lane opens its own. Every stream no lane adopted is cancelled once the
    /// claim ends.
    ///
    /// Otherwise every open stream is cancelled, and the size proven before
    /// the fetch (the winner's answer's, or an earlier fetch's) is the first
    /// size when there is one, with no open at all. Without one (the peer-store
    /// fast path, or a pinned `--node-id` whose open gave no size), the open
    /// above runs with no stream to adopt.
    ///
    /// The open's pull is primed on the lane for its next open alone
    /// ([`PrimedSource::prime_next`]) once its header is read. The lane that
    /// answered is parked for the fetch, which starts it with no build
    /// ([`SourceProvider::built`]) and plans the first legs for it and for
    /// every lane it starts building in the same pass. The parked lane's
    /// first leg adopts the pull within two seconds of the answer: the leg the
    /// open pulled, or the start of it, narrowed to the leg's own range. Any
    /// other first leg, and any after the lane's capability changes, closes the
    /// pull before it opens its own, so the node never holds the floor it
    /// reserved for the pull beside the leg's. A lane that opens nothing closes
    /// it when it drops. Every other lane the open built drops, and with it any
    /// stream permit it held. Returns the size and every holder known, those
    /// the open's discovery found included.
    ///
    /// # Errors
    ///
    /// Any error [`first_open`] returns.
    pub async fn first_claim(
        &self,
        hash: [u8; 32],
        holders: Vec<Holder>,
        first_leg: FirstLeg,
        health: &Arc<PeerHealth>,
        stop: &StopPolicy,
    ) -> anyhow::Result<FirstClaim> {
        let hint = *self
            .size_hint
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        // A size lookup never adopts: it wants the size alone, which an
        // answer proves with no lane and no open.
        let adopting = self.opened.len() > 0 && first_leg != FirstLeg::Size;
        let claim = if adopting {
            self.open_for_header(hash, holders, first_leg, health, stop)
                .await
        } else {
            first_claim_or_open(hint, holders, |holders| {
                self.open_for_header(hash, holders, first_leg, health, stop)
            })
            .await
        };
        // A stream no lane adopted is a loser: it holds a stream slot on
        // the node until it is reset.
        cancel_all(self.opened.take());
        claim
    }

    /// The size one of `holders` signs, from the header of an open of
    /// `first_leg` whose pull stays primed on its lane ([`Self::first_claim`]).
    async fn open_for_header(
        &self,
        hash: [u8; 32],
        holders: Vec<Holder>,
        first_leg: FirstLeg,
        health: &Arc<PeerHealth>,
        stop: &StopPolicy,
    ) -> anyhow::Result<FirstClaim> {
        let mut set = SourceSet::new(self, hash, Arc::clone(health), holders);
        let funder = self.funder();
        let credentials = self.credentials();
        let opened = first_open(
            &mut set,
            stop,
            &funder,
            self.recovery,
            credentials.as_ref(),
            self.ledgers,
            |lane| async move {
                let provider = lane
                    .ctx
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .provider;
                let source = lane.source.inner();
                let adopted = self
                    .take_opened(provider)
                    .and_then(|stream| self.adopt_first_leg(source, stream, hash, first_leg));
                let (header, pull, range, opened_at) = if let Some(adopted) = adopted {
                    adopted?
                } else {
                    let opened_at = tokio::time::Instant::now();
                    let (header, pull, range) =
                        self.open_first_leg(source, hash, first_leg).await?;
                    (header, pull, range, opened_at)
                };
                self.record_open(provider, header.rate_per_mb);
                // The open checked the header's proof; a header without one
                // is that source's fault.
                let total_bytes = header.proven_size(hash).ok_or(crate::UnprovenSize {
                    total_bytes: header.total_bytes,
                })?;
                // The node has already written into the pull, so it is parked
                // for the drive's first leg to adopt instead of dropped unread;
                // another first leg closes it first. A pull with no range to
                // prime closes here, and the drive opens its own.
                if let Some(range) = range {
                    lane.source.prime_next(hash, range, header, pull, opened_at);
                } else {
                    tracing::debug!(
                        total_bytes = total_bytes.get(),
                        "the size open's pull is not the drive's first leg; not primed"
                    );
                    drop((header, pull));
                }
                Ok(total_bytes)
            },
        )
        .await;
        let answered = opened.as_ref().ok().map(|&(provider, _)| provider);
        if let Some((provider, lane)) = keep_answering(set.take_lanes(), answered) {
            self.parked
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(provider, lane);
        }
        let holders = set.holders().to_vec();
        opened.map(|(_signer, total_bytes)| FirstClaim {
            total_bytes,
            holders,
        })
    }

    /// The stream discovery left open on `provider`'s node, taken.
    fn take_opened(&self, provider: Address) -> Option<OpenedStream> {
        let node_id = self.lock_nodes().get(&provider).map(|n| n.node_id)?;
        self.opened.remove(&node_id)
    }

    /// Adopt `stream` as the pull of `first_leg` of `hash` on `source`: the
    /// header, the pull, the range the drive's first leg asks for when the
    /// pull is that leg, and when the stream answered. `None`, with the stream
    /// cancelled, when `source` cannot adopt it: the stream asked for another
    /// span than the first leg's ([`discovery_span`]), or the lane pays from
    /// another pool, or under another key or capability, than the stream's.
    fn adopt_first_leg(
        &self,
        source: &PeerSource<'a>,
        stream: OpenedStream,
        hash: [u8; 32],
        first_leg: FirstLeg,
    ) -> Option<AdoptedLeg> {
        let max_blob_bytes = self.deps.max_blob_bytes;
        let span = size_open_span(hash, first_leg, max_blob_bytes);
        let want = discovery_span(hash, first_leg, max_blob_bytes);
        if stream.span() != want || !source.can_adopt(&stream) {
            tracing::debug!(
                peer = %stream.peer(),
                span = ?stream.span(),
                want = ?want,
                "the lane cannot adopt the discovery stream; it opens its own"
            );
            stream.cancel();
            return None;
        }
        let answered_at = stream.answered_at();
        let (header, pull) = match source.adopt(stream) {
            Ok(adopted) => adopted,
            Err(err) => return Some(Err(err)),
        };
        let range = match &span {
            Some(span) => primed_first_leg(first_leg, max_blob_bytes, span, header.total_bytes),
            None => decdn_bao_range::align_range(0, 0, header.total_bytes).ok(),
        };
        Some(Ok((header, PullReader::new(pull), range, answered_at)))
    }

    /// Open `first_leg` of `hash` on `source` for its signed header. Returns the
    /// header, the pull, and the range the drive's first leg asks for when the
    /// pull is that leg.
    ///
    /// The span comes from [`size_open_span`], and the range to prime from
    /// [`primed_first_leg`]. A window that starts past the end serves nothing
    /// ([`is_range_past_end`]), and the size comes from a whole open instead.
    ///
    /// # Errors
    ///
    /// The open's fault.
    async fn open_first_leg(
        &self,
        source: &PeerSource<'a>,
        hash: [u8; 32],
        first_leg: FirstLeg,
    ) -> anyhow::Result<(UpstreamPullHeader, PullReader, Option<AlignedRange>)> {
        let max_blob_bytes = self.deps.max_blob_bytes;
        let Some(span) = size_open_span(hash, first_leg, max_blob_bytes) else {
            return open_whole_primed(source, hash).await;
        };
        let (header, pull) = match source
            .open_span(hash, span.fetch_start(), span.fetch_len())
            .await
        {
            Ok(opened) => opened,
            Err(e) if is_range_past_end(&e) => return open_whole_primed(source, hash).await,
            Err(e) => return Err(e),
        };
        let range = primed_first_leg(first_leg, max_blob_bytes, &span, header.total_bytes);
        Ok((header, PullReader::new(pull), range))
    }

    /// File every answer of the fetch's rounds in the peer store, off the
    /// fetch's path ([`spawn_harvest`]). The fetch's lanes have run by now,
    /// so each answer's RTT is its connection's path RTT read now, when the
    /// paid traffic has had time to select the direct path. An answer whose
    /// connection has no open path keeps the RTT it arrived with. Each answer
    /// is filed once. A drop outside a runtime files nothing.
    fn file_answers(&self) {
        if tokio::runtime::Handle::try_current().is_err() {
            return;
        }
        let answers =
            std::mem::take(&mut *self.answers.lock().unwrap_or_else(PoisonError::into_inner));
        if answers.is_empty() {
            return;
        }
        let samples = answers
            .into_iter()
            .map(|((node_id, rtt_ms, rate_per_mb, operator), conn)| {
                let rtt_ms = conn
                    .as_ref()
                    .and_then(crate::opened::path_rtt_ms)
                    .unwrap_or(rtt_ms);
                (node_id, rtt_ms, rate_per_mb, operator)
            })
            .collect();
        drop(spawn_harvest(
            &self.deps.site.data_dir,
            Vec::new(),
            samples,
            Vec::new(),
        ));
    }

    /// Persist every built lane's voucher watermark, and return once the
    /// writes land ([`queue_face_watermarks`]). The fetch's answers go to the
    /// peer store too ([`Self::file_answers`]).
    pub async fn persist_watermarks(&self) {
        self.file_answers();
        if self.queue_watermarks().await.is_ok() {
            return;
        }
        let (pools, providers): (Vec<_>, Vec<_>) = self
            .handles
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .map(|h| (h.pool_id.to_string(), h.provider.to_string()))
            .unzip();
        tracing::warn!(
            lanes = providers.len(),
            pools = %pools.join(","),
            providers = %providers.join(","),
            "the voucher watermark write for {} lane(s) did not finish: it panicked or the \
             runtime cancelled it; the next reuse may re-sign a stale watermark, which its \
             provider rejects",
            providers.len()
        );
    }

    /// Persist every built lane's voucher watermark without waiting for the
    /// writes: the settle a dropped fetch runs from its drop guard. The
    /// fetch's answers go to the peer store too ([`Self::file_answers`]).
    pub fn persist_watermarks_detached(&self) {
        self.file_answers();
        drop(self.queue_watermarks());
    }

    /// The buyer-store record every lane's watermark goes to: the owner's
    /// pool row, or the delegate lanes on the fetch's deployment.
    fn watermark_row(&self) -> WatermarkRow {
        match self.payer {
            LanePayer::Owned(payer) => WatermarkRow::Owned {
                deployment: self.deps.pool.deployment,
                owner: payer.owner().address(),
            },
            LanePayer::Delegated(_) => WatermarkRow::Delegated(self.deps.pool.deployment),
        }
    }

    /// Read every built lane's watermark from its ledger now, and queue the
    /// writes in that order ([`queue_face_watermarks`]).
    fn queue_watermarks(&self) -> tokio::sync::oneshot::Receiver<()> {
        let handles = self.handles.lock().unwrap_or_else(PoisonError::into_inner);
        queue_face_watermarks(
            self.deps.writes,
            self.deps.store,
            self.watermark_row(),
            &handles,
        )
    }

    /// What the fetch's lanes saw, for a caller that explains a failure.
    pub fn fault_context(&self) -> FaultContext {
        FaultContext {
            first_lane: self
                .handles
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .first()
                .map(|h| Arc::clone(&h.ctx)),
            pool_id: self.deps.funding.pool_id(),
            delegated: matches!(self.payer, LanePayer::Delegated(_)),
        }
    }

    /// File a lane's first answer in the peer store: its quoted rate, with the
    /// failure stamp cleared.
    fn record_open(&self, provider: Address, rate_per_mb: u64) {
        self.file(PeerEvent::Open {
            operator: provider,
            rate_per_mb,
        });
    }

    /// Queue `event` on the command's ordered writes: off the runtime thread,
    /// and behind every record any entry of the command filed before it
    /// ([`PeerEvent::write`]).
    fn file(&self, event: PeerEvent) {
        let store = self.peer_store.clone();
        self.deps.writes.queue(move || event.write(&store));
    }

    fn lock_late(&self) -> std::sync::MutexGuard<'_, Option<LateOpens>> {
        self.late.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The next holder among the late answers ([`SourceProvider::arrivals`]).
    /// The pending opens stay in [`Self::late`] until the last one has
    /// answered, so a reader that stops early leaves the rest for the next. One
    /// that gives no answer leaves the round with a node unheard
    /// ([`SourceProvider::unheard`]). An origin round's answers never go to the
    /// peer store, as in [`Self::holders_from`].
    fn poll_late(&self, cx: &mut Context<'_>) -> Poll<Option<Holder>> {
        let mut slot = self.lock_late();
        while let Some(late) = slot.as_mut() {
            let Some((outcome, conn)) = std::task::ready!(late.tail.as_mut().poll_next(cx)) else {
                *slot = None;
                break;
            };
            if outcome.unheard() {
                self.unheard.store(true, Ordering::Relaxed);
            }
            if !late.last_resort {
                self.lock_dropouts().count(&outcome);
            }
            if let Some(operator) = outcome.refuted() {
                self.file(PeerEvent::Failure {
                    operator,
                    at_secs: now_secs(),
                });
            }
            if let OpenOutcome::OverCeiling(node) = &outcome {
                let joined = over_limit_holders(&[*node], &mut self.lock_nodes()).pop();
                if let Some(mut holder) = joined {
                    if late.last_resort {
                        holder.role = SourceRole::Origin;
                    }
                    return Poll::Ready(Some(holder));
                }
                continue;
            }
            let sample = outcome.sample();
            let last_resort = late.last_resort;
            if let Some(sample) = sample
                && !last_resort
            {
                self.answers
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push((sample, conn));
            }
            let joined =
                late_join(outcome, &mut late.best_holder_rtt_ms, late.warming).and_then(|join| {
                    self.register_late(join, sample.map(|(_, _, rate, _)| rate), last_resort)
                });
            if joined.is_some() {
                return Poll::Ready(joined);
            }
        }
        Poll::Ready(None)
    }

    /// The error `err` of a rediscovery, with only those of its nodes above the
    /// price limit that speak for their operator ([`over_limit_holders`]). How
    /// its nodes dropped out is kept ([`SourceProvider::round_note`]). A failure
    /// that asked no node keeps the counts of the round before.
    fn keep_own_prices(&self, err: anyhow::Error) -> anyhow::Error {
        if let Some(round) = err.downcast_ref::<NoServeTarget>() {
            *self.lock_dropouts() = round.dropouts;
        }
        let mut found = NoServeTarget::over_limit_of(&err);
        let mut nodes = self.lock_nodes();
        nodes.mark_over_limit(&found);
        found.retain(|node| nodes.speaks_for(node));
        NoServeTarget::with_over_limit(err, found)
    }

    fn lock_dropouts(&self) -> std::sync::MutexGuard<'_, Dropouts> {
        self.dropouts.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn lock_nodes(&self) -> std::sync::MutexGuard<'_, Nodes> {
        self.nodes.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Take `provider`'s lane that the first open parked, if it is still
    /// parked. The first open built it through [`Self::build`], so it already
    /// holds what `build` gives every lane.
    fn take_parked(
        &self,
        provider: Address,
    ) -> Option<StreamCandidate<PrimedSource<PeerSource<'a>>>> {
        self.parked
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&provider)
    }

    /// `holder`'s lane: the one the first open parked, with the permit it
    /// already holds, or a fresh build. When the run caps streams per
    /// provider, a fresh lane holds one of its provider's permits
    /// ([`lane_lease`]), taken before the build and never waited for. Every
    /// lane it returns, the parked one included, takes an extra stream, or
    /// the stream it starts again on after its lease is given back, only
    /// from the provider's permits that are free; at a cap of 3 or more an
    /// extra stream leaves the last free one for a sibling entry, and a lane
    /// refused a stream claims the next permit that frees
    /// ([`LaneStreamCap::widen`]).
    async fn build(
        &self,
        holder: &Holder,
        ended: &CancellationToken,
    ) -> anyhow::Result<StreamCandidate<PrimedSource<PeerSource<'a>>>> {
        let mut lane = if let Some(lane) = self.take_parked(holder.provider) {
            lane
        } else {
            let lease = lane_lease(self.lane_cap, holder.provider).await?;
            let mut lane = self.build_fresh(holder, ended).await?;
            lane.lease = lease;
            lane
        };
        if lane.widen.is_none()
            && let Some(cap) = self.lane_cap
        {
            lane.widen = Some(cap.widen(holder.provider).await);
        }
        Ok(lane)
    }

    /// Build `holder`'s lane and record its watermark handle. `ended` fires
    /// once the fetch the lane serves has ended ([`SourceProvider::connect`]).
    async fn build_fresh(
        &self,
        holder: &Holder,
        ended: &CancellationToken,
    ) -> anyhow::Result<StreamCandidate<PrimedSource<PeerSource<'a>>>> {
        let candidate = self
            .lock_nodes()
            .get(&holder.provider)
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("no known node for provider {}", holder.provider))?;
        let addr = self.discovery.pinned.and_then(|pinned| pinned.addr);
        let target = lane_target(&candidate, addr, self.relays);
        // The lane seeds its ledger and its key's earlier spend from the
        // store, so it waits for the watermark writes queued before it. A
        // fetch dropped mid-stream queues its own without waiting, and a lane
        // that read past it would sign below the voucher the node holds.
        self.deps.writes.landed().await;
        // A lane built after a swap records the new key's earlier spend first.
        if let LanePayer::Delegated(slot) = self.payer {
            self.seed_spend(slot);
        }
        let lane = build_multi_lane(
            self.deps,
            self.payer,
            self.voucher_dom,
            holder.provider,
            target,
            self.rate_ceiling(holder.provider),
            self.open_lock,
            self.ledgers,
            ended,
        )
        .await?;
        self.deps.funding.note_pool(lane.pool_id);
        self.handles
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(FaceLaneHandle {
                pool_id: lane.pool_id,
                provider: lane.provider,
                signer: lane.signer,
                prior_amount: lane.prior_amount,
                ledger: Arc::clone(&lane.ledger),
                ctx: Arc::clone(&lane.ctx),
            });
        let source = PrimedSource::new(lane.source);
        let mut candidate = StreamCandidate::new(source, lane.ctx, lane.ledger);
        candidate.coverage.clone_from(&holder.coverage);
        Ok(candidate)
    }
}

/// What a lane holds for its provider under the run's stream cap: one of the
/// provider's permits, or nothing without a cap.
///
/// It never waits. A lane that waited for one provider's permit while its
/// fetch held another's could deadlock against a sibling entry doing the
/// reverse. With every permit taken it fails instead, and the source set backs
/// the build off and retries it, holding nothing meanwhile.
///
/// # Errors
///
/// Every permit for `provider` is taken.
async fn lane_lease(cap: Option<&LaneStreamCap>, provider: Address) -> anyhow::Result<LaneLease> {
    let Some(cap) = cap else {
        return Ok(LaneLease::default());
    };
    cap.try_permit(provider)
        .await
        .map(LaneLease::new)
        .ok_or_else(|| {
            anyhow::anyhow!(
                "every stream permit for provider {provider} is taken; the lane builds once \
                 one frees"
            )
        })
}

/// Of the lanes a first open built, the one whose provider `answered`, owned.
/// Every other lane drops here, and with it its lease, so a provider that
/// faulted the first open does not keep its stream permit from sibling
/// entries.
fn keep_answering<L>(
    lanes: Vec<(Address, Arc<L>)>,
    answered: Option<Address>,
) -> Option<(Address, L)> {
    let answered = answered?;
    lanes
        .into_iter()
        .find(|(provider, _)| *provider == answered)
        .and_then(|(provider, lane)| Arc::try_unwrap(lane).ok().map(|lane| (provider, lane)))
}

impl<'a, P> SourceProvider for LaneSources<'a, P>
where
    P: alloy::providers::Provider + Clone + 'static,
{
    type Source = PrimedSource<PeerSource<'a>>;

    fn discover(&self, hash: [u8; 32]) -> SourceFuture<'_, Vec<Holder>> {
        Box::pin(async move {
            // A pinned node is the only holder a rediscovery can find. It is
            // asked again: its answer names the operator its lane pays. A
            // re-open that does not verify keeps the operator an earlier
            // answer named, so the node stays the holder.
            if let Some(pinned) = self.discovery.pinned {
                let known = self
                    .lock_nodes()
                    .operator_of(pinned.node_id)
                    .unwrap_or(Address::ZERO);
                let ctx = self.discovery_ctx().await?;
                let open = OpenOpts {
                    marks: None,
                    known_size: None,
                    spec: OpenSpec {
                        conns: self.deps.connections,
                        ctx: &ctx,
                        namespace_id: self.deps.namespace_id,
                        span: (0, 0),
                        max_rate_per_mb: self.deps.max_rate_per_mb,
                    },
                };
                let targets = open_pinned(
                    self.deps.chain,
                    self.relays.first().cloned(),
                    pinned,
                    known,
                    hash,
                    open,
                )
                .await;
                return Ok(self.holders_from(&targets));
            }
            // A fresh look: skip the peer store's fast path. The round
            // returns at its first holder that serves the blob, and its
            // pending opens join the fetch as they answer
            // ([`SourceProvider::arrivals`]).
            let mut opts = self.discovery.clone();
            opts.rediscover = true;
            let ctx = self.discovery_ctx().await?;
            let open = OpenOpts {
                marks: None,
                known_size: None,
                spec: OpenSpec {
                    conns: self.deps.connections,
                    ctx: &ctx,
                    namespace_id: self.deps.namespace_id,
                    span: (0, 0),
                    max_rate_per_mb: self.deps.max_rate_per_mb,
                },
            };
            let targets = resolve_target_node(
                &opts,
                (self.deps.chain, self.deps.site),
                self.relays,
                hash,
                open,
            )
            .await
            .map_err(|err| self.keep_own_prices(err))?;
            // A rediscovery adopts no stream: each lane opens its own legs.
            cancel_all(targets.opened.take());
            Ok(self.holders_from(&targets))
        })
    }

    /// A node routed to another payment pool is served in that pool's pass, so
    /// only the last pass asks the origins.
    fn has_origins(&self) -> bool {
        self.asks_origins() && self.deps.passes.next().is_none()
    }

    fn discover_origins(&self, hash: [u8; 32]) -> SourceFuture<'_, Vec<Holder>> {
        Box::pin(self.ask_origins(hash))
    }

    fn origins_note(&self) -> Option<OriginsNote> {
        let asked = self
            .origins_note
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        asked.or_else(|| {
            (crate::origins::wanted(self.deps.namespace_id, self.discovery.pinned.is_some())
                && !self.asks_origins())
            .then_some(OriginsNote::NotConfigured)
        })
    }

    fn unheard(&self) -> bool {
        self.unheard.load(Ordering::Relaxed)
    }

    fn round_note(&self) -> Option<String> {
        self.lock_dropouts().note()
    }

    fn routed_elsewhere(&self) -> bool {
        self.routed_away.load(Ordering::Relaxed) && self.deps.passes.next().is_some()
    }

    /// The late answers of the latest round the holders came from, each
    /// decided as it arrives: each holder, and each non-holder, as a warming
    /// proxy or as a standby ([`late_join`]). Every verified answer is kept
    /// for the peer store ([`Self::file_answers`]), except an origin round's,
    /// and a refuted registry row gets a failure there.
    fn arrivals(&self) -> Option<SourceStream<'_, Holder>> {
        self.lock_late().as_ref()?;
        Some(Box::pin(futures_util::stream::poll_fn(|cx| {
            self.poll_late(cx)
        })))
    }

    fn connect<'b>(
        &'b self,
        holder: &'b Holder,
        ended: &'b CancellationToken,
    ) -> SourceFuture<'b, StreamCandidate<Self::Source>> {
        Box::pin(self.build(holder, ended))
    }

    /// The lane the first open parked for `provider`: the acquire loop
    /// starts it before any other lane builds, so the drive plans its first
    /// leg for it alone and that leg adopts the primed pull.
    fn built(&self, provider: Address) -> Option<StreamCandidate<Self::Source>> {
        self.take_parked(provider)
    }

    /// A fault whose cause blames the source stamps a failure in its
    /// peer-store record. This side's own faults, policy refusals and a
    /// source's refusals stamp nothing. A stream signed by another operator
    /// than the lane pays ([`crate::OperatorMismatch`]) refutes the
    /// provider's claim on the node: the provider gets a failure, leaves the
    /// fetch with its node, and the set rediscovers.
    fn on_outcome(
        &self,
        holder: &Holder,
        outcome: crate::source_set::LaneOutcome<'_>,
    ) -> crate::source_set::OutcomeAction {
        let keep = crate::source_set::OutcomeAction::Keep;
        let crate::source_set::LaneOutcome::Failed { err, verdict } = outcome else {
            return keep;
        };
        if err.downcast_ref::<crate::OperatorMismatch>().is_some() {
            self.lock_nodes().remove(&holder.provider);
            self.file(PeerEvent::Failure {
                operator: holder.provider,
                at_secs: now_secs(),
            });
            return crate::source_set::OutcomeAction::Drop;
        }
        if verdict.fault != crate::Fault::Source || !verdict.cause.blames_source() {
            return keep;
        }
        self.file(PeerEvent::Failure {
            operator: holder.provider,
            at_secs: now_secs(),
        });
        keep
    }
}

/// One peer-store record a fetch files about an operator's node.
#[derive(Debug, Clone, Copy)]
enum PeerEvent {
    /// The operator's node answered a lane's first open at `rate_per_mb`.
    Open { operator: Address, rate_per_mb: u64 },
    /// The operator's node faulted a lane, or answered for another operator,
    /// at `at_secs`.
    Failure { operator: Address, at_secs: u64 },
}

impl PeerEvent {
    /// Write this record to `store`. A refused write is logged at debug: the
    /// peer store is a hint for the next run's selection, not this fetch's.
    fn write(self, store: &crate::PeerStore) {
        match self {
            Self::Open {
                operator,
                rate_per_mb,
            } => {
                if let Err(e) = store.record_open(&operator, rate_per_mb) {
                    tracing::debug!(
                        %operator,
                        "could not record a first open in the peer store: {e:#}"
                    );
                }
            }
            Self::Failure { operator, at_secs } => {
                if let Err(e) = store.record_failure(&operator, at_secs) {
                    tracing::debug!(
                        %operator,
                        "could not record a source fault in the peer store: {e:#}"
                    );
                }
            }
        }
    }
}

/// The nodes of a fetch's sources, keyed by the on-chain provider address each
/// one's answer recovered to: one node per operator.
#[derive(Debug, Default)]
pub(crate) struct Nodes {
    /// The ordinary sources' nodes.
    sources: HashMap<Address, NodeCandidate>,
    /// The standbys' nodes ([`SourceRole::Standby`]). An operator in `sources`
    /// has none.
    standbys: HashMap<Address, NodeCandidate>,
    /// The nodes whose last answer is above the price limit.
    over_limit: std::collections::HashSet<iroh::PublicKey>,
}

impl Nodes {
    /// `provider`'s node.
    pub(crate) fn get(&self, provider: &Address) -> Option<&NodeCandidate> {
        self.sources
            .get(provider)
            .or_else(|| self.standbys.get(provider))
    }

    /// The operator the node `node_id` answered for, or `None` when its last
    /// answer is above the price limit: a later open that gets no answer does
    /// not bring the node back within it.
    fn operator_of(&self, node_id: iroh::PublicKey) -> Option<Address> {
        if self.over_limit.contains(&node_id) {
            return None;
        }
        self.sources
            .values()
            .chain(self.standbys.values())
            .find(|n| n.node_id == node_id)
            .map(|n| n.operator)
    }

    /// Keep that the last answer of each of `found` is above the price limit.
    fn mark_over_limit(&mut self, found: &[OverLimit]) {
        self.over_limit
            .extend(found.iter().map(|node| node.node_id));
    }

    /// Whether `role_nodes`, one of the two maps, has a node of `provider` whose
    /// last answer is not above the price limit. An answer within the limit
    /// takes the place of a node above it.
    fn has_within_limit(
        &self,
        role_nodes: &HashMap<Address, NodeCandidate>,
        provider: &Address,
    ) -> bool {
        role_nodes
            .get(provider)
            .is_some_and(|node| !self.over_limit.contains(&node.node_id))
    }

    /// Whether `node`'s price is its operator's: no other node of the operator
    /// is a source. Another one may sell within the limit.
    fn speaks_for(&self, node: &OverLimit) -> bool {
        self.get(&node.operator)
            .is_none_or(|known| known.node_id == node.node_id)
    }

    /// Index `node` as its operator's ordinary source, in place of the
    /// operator's earlier node, standby or not.
    pub(crate) fn insert(&mut self, node: NodeCandidate) {
        self.over_limit.remove(&node.node_id);
        self.standbys.remove(&node.operator);
        self.sources.insert(node.operator, node);
    }

    /// Index `node` as its operator's standby, unless the operator has an
    /// ordinary source within the price limit. Returns whether it is one.
    fn insert_standby(&mut self, node: NodeCandidate) -> bool {
        let stands_by = !self.has_within_limit(&self.sources, &node.operator);
        if stands_by {
            self.sources.remove(&node.operator);
            self.over_limit.remove(&node.node_id);
            self.standbys.insert(node.operator, node);
        }
        stands_by
    }

    /// Forget `provider`'s node.
    fn remove(&mut self, provider: &Address) {
        self.sources.remove(provider);
        self.standbys.remove(provider);
    }
}

/// A late answer that joins the running fetch.
pub(crate) enum LateJoin {
    /// A verified holder.
    Holder(crate::discovery::DiscoveredHolder),
    /// A verified non-holder the warming rule picks as a proxy.
    Proxy(crate::discovery::WarmingCandidate),
    /// Any other verified non-holder.
    Standby(crate::discovery::WarmingCandidate),
}

/// Whether a late `outcome` joins the running fetch. A verified holder
/// always joins and lowers `best_holder_rtt_ms`. A verified non-holder joins
/// as a proxy when the warming rule
/// ([`crate::discovery::proxy_warming_order`]) picks it against the best
/// holder known so far, and as a standby otherwise. Nothing else joins.
pub(crate) fn late_join(
    outcome: OpenOutcome,
    best_holder_rtt_ms: &mut f64,
    warming: ProxyWarmingParams,
) -> Option<LateJoin> {
    match outcome {
        OpenOutcome::Holder(holder, _) => {
            *best_holder_rtt_ms = best_holder_rtt_ms.min(holder.rtt_ms);
            Some(LateJoin::Holder(holder))
        }
        OpenOutcome::NonHolder(candidate, _) | OpenOutcome::Unfunded(candidate, _) => {
            let picked = warming.enabled
                && !crate::discovery::proxy_warming_order(
                    *best_holder_rtt_ms,
                    warming.rtt_threshold_ms,
                    warming.margin_ms,
                    std::slice::from_ref(&candidate),
                )
                .is_empty();
            Some(if picked {
                LateJoin::Proxy(candidate)
            } else {
                LateJoin::Standby(candidate)
            })
        }
        OpenOutcome::Unreachable
        | OpenOutcome::RateLimited
        | OpenOutcome::ClockSkewed
        | OpenOutcome::Unverifiable
        | OpenOutcome::Refuted(_)
        | OpenOutcome::Unusable
        | OpenOutcome::Declined
        | OpenOutcome::OverCeiling(_) => None,
    }
}

/// The [`Holder`] for a late `join`, its node indexed in `nodes` for
/// `connect`, or `None` when `nodes` already has a node of the operator the
/// join's answer recovered to: one node per operator, and the node the set
/// already has answered first, as in [`holders_from`]. A node above the price
/// limit gives way to any join of its operator, and a standby's node to a holder
/// or a proxy. A holder carries its answered
/// coverage; a warming proxy and a standby carry none and are not discovered
/// holders. `last_resort` says the answer is an origin round's
/// ([`SourceRole::Origin`]); a round's origins that lack the blob beside one
/// that holds it do not join.
pub(crate) fn admit_late(nodes: &mut Nodes, join: LateJoin, last_resort: bool) -> Option<Holder> {
    let standby = matches!(join, LateJoin::Standby(_));
    if standby && last_resort {
        return None;
    }
    let (candidate, coverage, rank) = match join {
        LateJoin::Holder(holder) => (holder.candidate, Some(holder.coverage), holder.rtt_ms),
        LateJoin::Proxy(node) | LateJoin::Standby(node) => {
            (pull_through_node(&node), None, node.rtt_ms)
        }
    };
    let holder = Holder {
        provider: candidate.operator,
        discovered_holder: coverage.is_some(),
        coverage,
        rank,
        role: match (standby, last_resort) {
            (true, _) => SourceRole::Standby,
            (false, true) => SourceRole::Origin,
            (false, false) => SourceRole::Node,
        },
        over_limit: None,
    };
    let known = nodes.has_within_limit(&nodes.sources, &holder.provider)
        || (standby && nodes.has_within_limit(&nodes.standbys, &holder.provider));
    if known {
        return None;
    }
    if standby {
        nodes.insert_standby(candidate);
    } else {
        nodes.insert(candidate);
    }
    Some(holder)
}

/// The holders `targets` names, in its order, one per operator: a candidate
/// whose answer recovered to an operator that already has a holder is
/// skipped, so the higher ranked node wins (the rule of
/// [`crate::discovery::admit_sources`]). A pinned candidate that no answer
/// has named an operator for (`Address::ZERO`) is no holder. A lane pays only
/// the operator its stream's verified answer recovers to.
/// Each holder carries its answered coverage (`None`, a full holder, when
/// nothing was measured) and its measured RTT, or its rank in the order when
/// it was not asked. A candidate with measured coverage, and a pinned
/// `--node-id`, is a discovered holder ([`Holder::discovered_holder`]); a
/// pull-through or proxy-warming target and a peer-store fast-path candidate
/// are not. Each holder's node goes into `nodes`, keyed by provider, and
/// replaces the node a rediscovery found for that operator before, so the next
/// lane build dials the node the latest round ranked. A lane already built
/// keeps its node.
///
/// The acquire loop gives each free lane to the waiting holder with the
/// lowest RTT. A holder in `served` answered with a stream open on the span,
/// which its lane pays on at once, so it starts before every other discovered
/// holder: the RTT of a discovered holder with no stream is raised above the
/// highest RTT in `served`. A proxy-warming target keeps its RTT, so the
/// nearer proxy still leads (ADR 037). That is the only ranking a holder gets.
///
/// The nodes that stand by follow, each a [`SourceRole::Standby`] at its RTT. An
/// operator with a holder, from this resolve or an earlier one, has no
/// standby. The nodes above the price limit come last ([`Holder::over_limit`]).
pub(crate) fn holders_from(
    targets: &ResolvedTargets,
    served: &std::collections::HashSet<iroh::PublicKey>,
    nodes: &mut Nodes,
) -> Vec<Holder> {
    let rtt: HashMap<_, f64> = targets
        .samples
        .iter()
        .map(|&(node_id, rtt_ms, _, _)| (node_id, rtt_ms))
        .collect();
    let rtt_of = |rank: usize, candidate: &NodeCandidate| {
        rtt.get(&candidate.node_id)
            .copied()
            .unwrap_or_else(|| f64::from(u32::try_from(rank).unwrap_or(u32::MAX)))
    };
    // Just above the highest served RTT, so a tie never hands the first lane
    // to a holder with no stream.
    let served_floor = targets
        .candidates
        .iter()
        .enumerate()
        .filter(|(_, candidate)| served.contains(&candidate.node_id))
        .map(|(rank, candidate)| rtt_of(rank, candidate))
        .fold(0.0_f64, f64::max)
        .next_up();
    let mut holders: Vec<Holder> = Vec::with_capacity(targets.candidates.len());
    for (rank, candidate) in targets.candidates.iter().enumerate() {
        if candidate.operator.is_zero() || holders.iter().any(|h| h.provider == candidate.operator)
        {
            continue;
        }
        let coverage = targets.coverage_by_node.get(&candidate.node_id).cloned();
        let rtt_ms =
            if served.is_empty() || served.contains(&candidate.node_id) || coverage.is_none() {
                rtt_of(rank, candidate)
            } else {
                rtt_of(rank, candidate).max(served_floor)
            };
        holders.push(Holder {
            provider: candidate.operator,
            discovered_holder: targets.pinned || coverage.is_some(),
            coverage,
            rank: rtt_ms,
            role: if targets.last_resort {
                SourceRole::Origin
            } else {
                SourceRole::Node
            },
            over_limit: None,
        });
        nodes.insert(candidate.clone());
    }
    for (rank, node) in targets.standbys.iter().enumerate() {
        if holders.iter().all(|h| h.provider != node.operator) && nodes.insert_standby(node.clone())
        {
            holders.push(Holder {
                provider: node.operator,
                coverage: None,
                rank: rtt_of(rank, node),
                discovered_holder: false,
                role: SourceRole::Standby,
                over_limit: None,
            });
        }
    }
    for holder in over_limit_holders(&targets.over_limit, nodes) {
        if holders.iter().all(|h| h.provider != holder.provider) {
            holders.push(holder);
        }
    }
    holders
}

/// Each of `found`, nodes above the price limit, as a source the fetch never
/// pays ([`Holder::over_limit`]), but for one whose operator has another node
/// in `nodes` ([`Nodes::speaks_for`]). `nodes` keeps which ones they are.
fn over_limit_holders(found: &[OverLimit], nodes: &mut Nodes) -> Vec<Holder> {
    nodes.mark_over_limit(found);
    found
        .iter()
        .filter(|node| nodes.speaks_for(node))
        .map(OverLimit::holder)
        .collect()
}

#[cfg(test)]
mod tests;
