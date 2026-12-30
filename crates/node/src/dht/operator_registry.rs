//! One `OperatorRegistry` snapshot feeding four registry projections.
//!
//! [`ChainParticipatingSet`] (membership: `NodeId → active?`), the region map
//! (`operator address → regionHint`), the operator reverse map (`operator address → NodeId`), and the
//! [`DialAddrDirectory`] (`NodeId → registry multiaddrs`, as iroh direct-dial
//! addresses) all derive from one paginated `getParticipatingNodes` read at a
//! pinned block, beside the per-operator participation history
//! ([`Participation`]). That list holds the operators with a run only, because
//! a registration costs just gas and an unbounded list of them would let anyone
//! slow every node's read. An origin registers with no deposit and has no run,
//! so the snapshot also reads, by address, the registration of each seated
//! origin ([`SeatedOriginSet`]) and of the node's own operator when the list
//! does not hold them. The node re-reads that snapshot every
//! `REGISTRY_REFRESH_INTERVAL` and at each epoch boundary. It reads no event
//! log.
//!
//! A run starts, and a lapse takes effect, only at an epoch boundary (`epoch =
//! block.timestamp / EPOCH_LENGTH_SECS`, chain time). A run that its operator
//! ends within an epoch (`deregisterNode`, `migrate`, or a `withdraw` that
//! leaves the deposit short) leaves the set at the next periodic re-read. An epoch watch reads the
//! head block, sleeps until just after the next boundary, and re-reads the
//! snapshot at the first head block of the new epoch, so the participating set
//! switches within seconds of the boundary. The watch re-reads the head at
//! least every `EPOCH_WATCH_MAX_SLEEP`, so a chain clock that runs ahead of
//! the wall clock (a local chain whose time is warped) also switches the set.
//! A snapshot never replaces one pinned at a later block, so a periodic re-read
//! at the lagged snapshot block cannot undo the switch.
//!
//! Each re-read also checks the node's own operator ([`OwnOperator`]): it
//! reads `projectedDeposit`, `effectiveMbps` and `currentRate`, publishes
//! `decdn_operator_deposit_epochs_remaining` and
//! `decdn_operator_participating`, and warns when the deposit covers fewer
//! epochs than `blockchain.deposit_warn_epochs` or when the operator is
//! registered but has no run.
//!
//! A newly seated origin pulls the next re-read forward, at most once per
//! `EARLY_REFRESH_GAP`, so the node learns its `NodeId` without waiting
//! out the interval. A re-read that installs nothing asks for the next one the
//! same way, so a failed read does not lose the origin that asked for it.
//!
//! The selection geo-diversity tie-break reads the region map, the chain-backed origin
//! directory resolves operators locally through the reverse map with no
//! `nodeIdOf` RPC, and every node dial (DHT included) resolves direct addresses
//! through the dial-address directory. No projection names a payee: a
//! node-to-node pull pays the operator its node's signed answer recovers to.
//!
//! `active` takes the per-entry `active[i]` that `getParticipatingNodes` computes
//! on-chain (`isActive(operator)`: registered AND a deposit that covers this
//! epoch's burn). `regions`, the reverse map, the participation history and
//! the dial-address directory are not filtered by participation: they also hold
//! an unsettled lapsed run, a run that starts next epoch, a registered seated
//! origin and the node's own operator. A registered operator with no run and no
//! seat is in none of them. Participation is applied at read time via the
//! shared `ParticipatingSet`.
//!
//! # Shared claims
//!
//! A `NodeId` is its operator address's claim, and several addresses may
//! claim one `NodeId` (ADR 016 § `NodeId` claims). Every projection keyed by
//! `NodeId` therefore folds the rows of all its claimants in the snapshot. A `NodeId` is
//! active when any claimant participates. Its dial addresses are the union of
//! its claimants' addresses, capped per node by `DialClaims`, which keeps
//! those of participating and earliest-bound claimants first: iroh
//! authenticates the key on every dial, so an address a claimant publishes for
//! a node it does not run only loses the path race. Projections keyed by operator address (the region map, the reverse
//! map, participation) hold one row per address: a region is informative, and
//! it belongs to the operator that publishes it, so a candidate takes the
//! region of the operator its answer recovered to.
//!
//! # Fatality
//!
//! The boot snapshot is fatal: the participating set requires it. A transient RPC failure
//! retries on the shared boot budget; a deterministic fault or an exhausted
//! budget propagates. A failed re-read later keeps the previous projections
//! (build-then-swap) and counts
//! `decdn_operator_registry_resync_failures_total`.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use std::time::Duration;

use alloy::eips::{BlockId, BlockNumberOrTag};
use alloy::primitives::{Address, U256};
use alloy::providers::Provider;
use anyhow::{Context, Result};
use decdn_incentive::node_register::decode_dial_addrs;
use decdn_protocol::Region;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::chain_events::boot_retry::{BootFault, BootRetry};
use crate::chain_events::refresh::{RefreshTrigger, run_refresh_loop};
use crate::chain_events::snapshot::snapshot_block;
use crate::chain_events::timed;
use crate::dht::chain_participating_set::ChainParticipatingSet;
use crate::dht::chain_projection::{with_read, with_write};
use crate::dht::dial_addrs::{DialAddrDirectory, DialClaims};
use crate::dht::participating_set::ParticipatingSet;
use crate::dht::routing::NodeId;
use crate::dht::seated_origins::{SeatedOriginSet, SeatedOrigins};
use crate::metrics::Metrics;
use decdn_common::redact::sanitize_err_chain;
use decdn_incentive::operator_registry::OperatorRegistry;

/// Page size for the paginated `getParticipatingNodes` read, and the addresses
/// one `getNodesByAddress` call names. Matches the `limit=100` read in ADR 019
/// § Step 3.2 — Build initial node view from on-chain registry.
/// `contracts/test/OperatorRegistry.t.sol` measures the gas of a full batch.
const PAGE_SIZE: usize = 100;

/// How often the registry snapshot is re-read. Five minutes keeps a deposit,
/// lapse or region change visible within one DHT republish cycle, at one
/// paginated read per interval plus one call for each `PAGE_SIZE` seated
/// origins with no run.
pub(crate) const REGISTRY_REFRESH_INTERVAL: Duration = Duration::from_mins(5);

/// The least time between two registry reads when a newly seated origin, or a
/// re-read that installed nothing, pulls one forward.
pub(crate) const EARLY_REFRESH_GAP: Duration = Duration::from_mins(1);

/// Seconds in one `OperatorRegistry` epoch, the contract's `EPOCH_LENGTH`
/// (7 days). The contract numbers epochs `block.timestamp / EPOCH_LENGTH_SECS`.
pub(crate) const EPOCH_LENGTH_SECS: u64 = 7 * 24 * 60 * 60;

/// How long past a chain-time epoch boundary the epoch watch wakes, so the
/// head it reads then carries a timestamp in the new epoch.
const EPOCH_BOUNDARY_SLACK: Duration = Duration::from_secs(2);

/// The longest the epoch watch sleeps between two head reads. Chain time can
/// run ahead of the wall clock (a local chain whose time is warped), so the
/// watch does not trust one wall-clock sleep to the boundary.
const EPOCH_WATCH_MAX_SLEEP: Duration = Duration::from_mins(1);

/// How long the epoch watch waits after a failed read before it tries again.
const EPOCH_WATCH_RETRY: Duration = Duration::from_secs(10);

/// A refresh loop ready to spawn: it re-reads its snapshot until the shutdown
/// token it was built with is cancelled.
pub(crate) type RefreshTask = Pin<Box<dyn Future<Output = ()> + Send>>;

/// The registry projections, plus the refresh loop that keeps them current.
pub struct RegistryHandles {
    /// The participating-operator set the DHT admits records from.
    pub participating_set: Arc<dyn ParticipatingSet>,
    /// `operator address → regionHint`, as the canonical
    /// [`decdn_protocol::Region`] code; an empty or invalid hint has no entry.
    /// Read by the selection geo-diversity tie-break.
    pub regions: Arc<RwLock<HashMap<Address, String>>>,
    /// `operator address → bound NodeId`, so the chain-backed origin directory
    /// can resolve operators locally with no `nodeIdOf` RPC.
    pub operator_to_node: Arc<RwLock<HashMap<Address, NodeId>>>,
    /// `NodeId → registry-published direct dial addresses`, always built. The
    /// runtime adds its [`DialAddrDirectory::lookup`] to the node's endpoint.
    pub dial_addrs: DialAddrDirectory,
    /// `operator address → participation history` for every operator with a
    /// run, every registered seated origin and the node's own operator, always
    /// built. Node-side admission policy reads it; the
    /// protocol sets no wait.
    pub participation: Arc<RwLock<HashMap<Address, Participation>>>,
    /// The refresh loop and the epoch watch. The runtime stops them after
    /// `router.shutdown`, because the participating set gates DHT admission during
    /// drain.
    pub(crate) refresh: RefreshTask,
}

/// A registered operator's participation, from the parallel `active[]`,
/// `since[]` and `boundEpoch[]` arrays of `getParticipatingNodes`. An operator
/// outside that list has no run.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Participation {
    /// `isActive(operator)`: registered, with a deposit that covers this
    /// epoch's burn.
    pub active: bool,
    /// `participatingSince(operator)`: the first epoch of the operator's
    /// current run, or `0` while it has none (never funded, lapsed, left, or
    /// an origin). An epoch after the current one names a run that starts
    /// then.
    pub since: u64,
    /// `nodeIdBoundEpoch(operator)`: the epoch the operator claimed its
    /// current `NodeId`.
    pub bound_epoch: u64,
}

/// The node's own operator, whose deposit each registry read checks.
#[derive(Clone)]
pub struct OwnOperator {
    /// The operator address: the node's Ethereum signer.
    pub address: Address,
    /// Warn when the deposit covers fewer epochs than this
    /// (`blockchain.deposit_warn_epochs`).
    pub warn_epochs: u64,
    /// The seated-origin set. An origin registers with no deposit and never
    /// participates, so the check does not warn that a seated operator has no
    /// run.
    pub seats: Arc<dyn SeatedOrigins>,
}

impl std::fmt::Debug for OwnOperator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OwnOperator")
            .field("address", &self.address)
            .field("warn_epochs", &self.warn_epochs)
            .finish_non_exhaustive()
    }
}

/// The head block: its number and its chain-time timestamp.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ChainHead {
    pub(crate) number: u64,
    pub(crate) timestamp: u64,
}

/// The own operator's deposit reads at one block.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DepositReading {
    /// `projectedDeposit(operator)`, TOKEN base units.
    pub(crate) projected: U256,
    /// `effectiveMbps(operator)`.
    pub(crate) effective_mbps: U256,
    /// `currentRate()`: the burn per Mbps for the current epoch.
    pub(crate) rate: U256,
}

impl DepositReading {
    /// Whole epochs the projected deposit pays at the current rate and
    /// capacity, or `None` when an epoch burns nothing.
    pub(crate) fn epochs_covered(&self) -> Option<u64> {
        let burn = self.effective_mbps.saturating_mul(self.rate);
        if burn.is_zero() {
            return None;
        }
        Some(u64::try_from(self.projected / burn).unwrap_or(u64::MAX))
    }
}

/// What the own-operator check reports.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DepositAlert {
    /// Nothing to report.
    None,
    /// The operator has a run and the deposit covers fewer epochs than the
    /// warning threshold.
    Low { epochs: u64 },
    /// The operator is registered, holds no origin seat and has no run: it
    /// lapsed, left, or never funded a deposit.
    NoRun,
}

/// Classify the own operator's state. `since` is its `participatingSince`;
/// `epochs` is [`DepositReading::epochs_covered`].
pub(crate) const fn deposit_alert(
    participating: bool,
    since: u64,
    epochs: Option<u64>,
    warn_epochs: u64,
    origin: bool,
) -> DepositAlert {
    if participating || since != 0 {
        return match epochs {
            Some(epochs) if epochs < warn_epochs => DepositAlert::Low { epochs },
            _ => DepositAlert::None,
        };
    }
    if origin {
        DepositAlert::None
    } else {
        DepositAlert::NoRun
    }
}

/// How long the epoch watch sleeps when the head reads `now` (chain time):
/// until just past the next boundary, capped at [`EPOCH_WATCH_MAX_SLEEP`].
pub(crate) fn until_next_epoch(now: u64) -> Duration {
    let next = (now / EPOCH_LENGTH_SECS)
        .saturating_add(1)
        .saturating_mul(EPOCH_LENGTH_SECS);
    Duration::from_secs(next.saturating_sub(now))
        .saturating_add(EPOCH_BOUNDARY_SLACK)
        .min(EPOCH_WATCH_MAX_SLEEP)
}

impl std::fmt::Debug for RegistryHandles {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RegistryHandles").finish_non_exhaustive()
    }
}

/// The chain reads the registry makes, behind a trait so the refresh is
/// unit-testable without a provider.
pub(crate) trait RegistryChainReads: Send + Sync {
    /// The block a snapshot pins its pages to (`snapshot::snapshot_block`).
    fn snapshot_block(&self) -> impl Future<Output = Result<u64>> + Send;

    /// Read the projections from chain state at block `at`.
    fn full_snapshot(&self, at: u64) -> impl Future<Output = Result<RegistrySnapshot>> + Send;

    /// The latest block's number and timestamp.
    fn head(&self) -> impl Future<Output = Result<ChainHead>> + Send;

    /// The timestamp of block `at`.
    fn block_timestamp(&self, at: u64) -> impl Future<Output = Result<u64>> + Send;

    /// `operator`'s deposit reads at block `at`.
    fn deposit(
        &self,
        operator: Address,
        at: u64,
    ) -> impl Future<Output = Result<DepositReading>> + Send;
}

/// The registry projections one snapshot derives.
#[derive(Debug, Clone, Default)]
pub(crate) struct RegistrySnapshot {
    /// `NodeId`s with at least one `isActive` claimant.
    pub(crate) active: HashSet<NodeId>,
    /// `operator address → participation`, unfiltered.
    pub(crate) participation: HashMap<Address, Participation>,
    /// `operator address → NodeId`, unfiltered.
    pub(crate) operator_to_node: HashMap<Address, NodeId>,
    /// `operator address → canonical regionHint`, unfiltered; an empty or
    /// invalid hint has no entry.
    pub(crate) regions: HashMap<Address, String>,
    /// `NodeId → decoded registry multiaddrs`, merged over its claimants by
    /// [`DialClaims`]; a node with none has no entry.
    pub(crate) dial_addrs: HashMap<NodeId, Vec<SocketAddr>>,
}

impl RegistrySnapshot {
    /// Fold one registry row into every projection (see the
    /// module's § Shared claims).
    fn add_row(&mut self, node: &OperatorRegistry::NodeInfo, participation: Participation) {
        let node_id = NodeId::from_bytes(node.nodeId.0);
        self.participation.insert(node.ethAddress, participation);
        self.operator_to_node.insert(node.ethAddress, node_id);
        if let Some(region) = canonical_region(&node.regionHint) {
            self.regions.insert(node.ethAddress, region);
        }
        if participation.active {
            self.active.insert(node_id);
        }
    }
}

/// Production [`RegistryChainReads`] over the live contract.
struct ContractReads<P: Provider + Clone> {
    registry: OperatorRegistry::OperatorRegistryInstance<P>,
    metrics: Arc<Metrics>,
    /// The seated origins, whose rows a snapshot reads by address.
    seats: Arc<SeatedOriginSet>,
    /// The node's own operator, whose row a snapshot reads by address.
    own: Option<Address>,
}

impl<P: Provider + Clone> RegistryChainReads for ContractReads<P> {
    async fn snapshot_block(&self) -> Result<u64> {
        snapshot_block(
            self.registry.provider(),
            *self.registry.address(),
            &self.metrics,
        )
        .await
    }

    async fn full_snapshot(&self, at: u64) -> Result<RegistrySnapshot> {
        let mut by_address = self.seats.operators();
        by_address.extend(self.own);
        let snap = bootstrap_registry(&self.registry, &by_address, BlockId::number(at)).await?;
        // The seat loop runs beside this read. An origin seated since the read
        // began is not in this snapshot, which may replace one that has it.
        self.seats.request_if_seated_since(&by_address);
        Ok(snap)
    }

    async fn head(&self) -> Result<ChainHead> {
        let block = timed(
            None,
            "eth_getBlockByNumber(latest)",
            self.registry
                .provider()
                .get_block_by_number(BlockNumberOrTag::Latest),
        )
        .await?
        .context("the RPC returned no latest block")?;
        Ok(ChainHead {
            number: block.header.number,
            timestamp: block.header.timestamp,
        })
    }

    async fn block_timestamp(&self, at: u64) -> Result<u64> {
        let block = timed(
            None,
            "eth_getBlockByNumber",
            self.registry
                .provider()
                .get_block_by_number(BlockNumberOrTag::Number(at)),
        )
        .await?
        .with_context(|| format!("the RPC returned no block {at}"))?;
        Ok(block.header.timestamp)
    }

    async fn deposit(&self, operator: Address, at: u64) -> Result<DepositReading> {
        let at = BlockId::number(at);
        let projected = self.registry.projectedDeposit(operator).block(at);
        let effective_mbps = self.registry.effectiveMbps(operator).block(at);
        let rate = self.registry.currentRate().block(at);
        let (projected, effective_mbps, rate) = tokio::try_join!(
            timed(None, "projectedDeposit", projected.call()),
            timed(None, "effectiveMbps", effective_mbps.call()),
            timed(None, "currentRate", rate.call()),
        )?;
        Ok(DepositReading {
            projected,
            effective_mbps,
            rate,
        })
    }
}

/// The block the installed projections were read at, and its epoch once
/// known.
#[derive(Debug, Clone, Copy, Default)]
struct Installed {
    block: u64,
    epoch: Option<u64>,
}

/// The projections the registry writes, and the reads that refresh them.
pub(crate) struct RegistrySync<R> {
    pub(crate) reads: R,
    pub(crate) active: Arc<RwLock<HashSet<NodeId>>>,
    pub(crate) regions: Arc<RwLock<HashMap<Address, String>>>,
    pub(crate) operator_to_node: Arc<RwLock<HashMap<Address, NodeId>>>,
    pub(crate) participation: Arc<RwLock<HashMap<Address, Participation>>>,
    pub(crate) dial_addrs: DialAddrDirectory,
    pub(crate) metrics: Arc<Metrics>,
    /// The node's own operator, checked on each read; `None` checks nothing.
    pub(crate) own: Option<OwnOperator>,
    installed: Mutex<Installed>,
}

impl<R: RegistryChainReads> RegistrySync<R> {
    /// The installed snapshot's block and, once known, its epoch.
    fn installed(&self) -> Installed {
        *self
            .installed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Swap a snapshot read at block `at` into every projection and publish
    /// the gauges. A snapshot read at an earlier block than the installed one
    /// is dropped, so the projections never move back in chain time. Returns
    /// whether it was installed.
    fn install(&self, at: u64, epoch: Option<u64>, snap: RegistrySnapshot) -> bool {
        let mut installed = self
            .installed
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if at < installed.block {
            return false;
        }
        let epoch = if at == installed.block {
            epoch.or(installed.epoch)
        } else {
            epoch
        };
        *installed = Installed { block: at, epoch };
        let RegistrySnapshot {
            active,
            participation,
            operator_to_node,
            regions,
            dial_addrs,
        } = snap;
        let active_len = active.len();
        with_write(&self.active, "chain participating set", |set| *set = active);
        self.metrics.participating_set_count(active_len);
        with_write(&self.participation, "chain participation map", |m| {
            *m = participation;
        });
        with_write(&self.operator_to_node, "chain operator reverse map", |m| {
            *m = operator_to_node;
        });
        with_write(&self.regions, "chain region directory", |map| {
            *map = regions;
        });
        self.dial_addrs.replace_all(dial_addrs);
        publish_region_counts(&self.participation, &self.regions, &self.metrics);
        self.metrics.operator_registry_resync();
        true
    }

    /// Read the snapshot at block `at`, swap it in, and check the own
    /// operator. `epoch` is the epoch of block `at` when the caller knows it.
    /// Returns whether the snapshot was installed.
    async fn read_at(&self, at: u64, epoch: Option<u64>) -> Result<bool> {
        let snap = self.reads.full_snapshot(at).await?;
        let active = snap.active.len();
        let installed = self.install(at, epoch, snap);
        if installed {
            debug!(active, at, "operator registry re-read");
            self.check_own_operator(at).await;
        }
        Ok(installed)
    }

    /// Re-read the snapshot and swap it in. Build-then-swap: a failed read
    /// leaves the previous projections intact, because an empty participating set
    /// would make the node treat every peer as non-participating. The read pins the
    /// lagged snapshot block, or the installed block when that is later, so a
    /// re-read never moves the projections back in chain time. A failure
    /// counts `decdn_operator_registry_resync_failures_total`; a success
    /// stamps `decdn_operator_registry_last_resync_timestamp_seconds`. Returns
    /// whether a snapshot was installed: a failed read installs none, and
    /// neither does one that the epoch watch overtook.
    pub(crate) async fn refresh(&self) -> bool {
        let read = async {
            let at = self.reads.snapshot_block().await?;
            self.read_at(at.max(self.installed().block), None).await
        };
        read.await.unwrap_or_else(|err| {
            self.metrics.operator_registry_resync_failure();
            warn!(
                error = %sanitize_err_chain(&err),
                "operator registry re-read failed; keeping current projections"
            );
            false
        })
    }

    /// The installed snapshot's epoch, read from its block's timestamp the
    /// first time it is needed.
    async fn installed_epoch(&self) -> Result<u64> {
        let Installed { block, epoch } = self.installed();
        if let Some(epoch) = epoch {
            return Ok(epoch);
        }
        let epoch = self.reads.block_timestamp(block).await? / EPOCH_LENGTH_SECS;
        let mut installed = self
            .installed
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if installed.block == block {
            installed.epoch = Some(epoch);
        }
        Ok(epoch)
    }

    /// One step of the epoch watch: read the head, re-read the snapshot at
    /// the head when the head is in a later epoch than the installed
    /// snapshot, and return how long to sleep before the next step.
    pub(crate) async fn epoch_step(&self) -> Result<Duration> {
        let head = self.reads.head().await?;
        let head_epoch = head.timestamp / EPOCH_LENGTH_SECS;
        if head_epoch > self.installed_epoch().await? {
            self.read_at(head.number, Some(head_epoch)).await?;
            info!(
                epoch = head_epoch,
                block = head.number,
                "operator registry re-read at an epoch boundary"
            );
        }
        Ok(until_next_epoch(head.timestamp))
    }

    /// Publish the own operator's deposit gauges and warn on a low deposit
    /// or a missing run. A failed deposit read keeps the previous gauges.
    pub(crate) async fn check_own_operator(&self, at: u64) {
        let Some(own) = &self.own else {
            return;
        };
        // Read by address, not by `NodeId`: another address may claim this
        // node's `NodeId`, and its run is not this operator's.
        let Some(own_run) = with_read(&self.participation, "chain participation map", |m| {
            m.get(&own.address).copied()
        }) else {
            self.metrics.operator_participating(false);
            return;
        };
        let participating = own_run.active;
        self.metrics.operator_participating(participating);
        let since = own_run.since;
        let reading = match self.reads.deposit(own.address, at).await {
            Ok(reading) => reading,
            Err(err) => {
                warn!(
                    error = %sanitize_err_chain(&err),
                    operator = %own.address,
                    "operator deposit read failed; keeping the previous deposit gauges"
                );
                return;
            }
        };
        let origin = own.seats.holds_seat(&own.address);
        // Participation is optional for an origin. With no run it pays no
        // burn, so no epoch drains its deposit.
        let epochs = if origin && !participating && since == 0 {
            None
        } else {
            reading.epochs_covered()
        };
        self.metrics.operator_deposit_epochs_remaining(epochs);
        match deposit_alert(participating, since, epochs, own.warn_epochs, origin) {
            DepositAlert::None => {}
            DepositAlert::Low { epochs } => warn!(
                operator = %own.address,
                epochs,
                warn_epochs = own.warn_epochs,
                projected_deposit = %reading.projected,
                effective_mbps = %reading.effective_mbps,
                rate = %reading.rate,
                "operator deposit covers fewer epochs than blockchain.deposit_warn_epochs; \
                 top it up with `decdn node deposit fund`"
            ),
            DepositAlert::NoRun => warn!(
                operator = %own.address,
                projected_deposit = %reading.projected,
                "operator is registered but has no run, so peers do not admit this node \
                 to the DHT; run `decdn node deposit rejoin` when the deposit covers an \
                 epoch, or fund it with `decdn node deposit fund`"
            ),
        }
    }
}

/// Run [`RegistrySync::epoch_step`] until `shutdown` is cancelled. A failed
/// step retries after [`EPOCH_WATCH_RETRY`]; the periodic re-read covers a
/// longer outage.
pub(crate) async fn run_epoch_watch<R: RegistryChainReads>(
    sync: Arc<RegistrySync<R>>,
    shutdown: CancellationToken,
) {
    loop {
        let wait = tokio::select! {
            biased;
            () = shutdown.cancelled() => return,
            step = sync.epoch_step() => step.unwrap_or_else(|err| {
                debug!(
                    error = %sanitize_err_chain(&err),
                    "operator registry epoch watch read failed; retrying"
                );
                EPOCH_WATCH_RETRY
            }),
        };
        tokio::select! {
            biased;
            () = shutdown.cancelled() => return,
            () = tokio::time::sleep(wait) => {}
        }
    }
}

/// One registry snapshot feeding all five projections: every operator with a
/// run, plus the registration of each `by_address` operator that has none.
///
/// `getParticipatingNodes` computes `isActive` per entry on-chain and returns it
/// as a parallel `active[]`, so a single call per page derives every
/// projection with no per-entry round-trip. Every read is at `at`, so the
/// pages agree with each other, with the count and with the by-address rows: a
/// load-balanced provider cannot answer one read from a lagging upstream and
/// the next from a current one.
///
/// The pages must reach the registry's own count. An empty page below it is a
/// bad answer, not the end of the list: taken as the end, it would drop the
/// rest of the network from every projection.
async fn bootstrap_registry<P>(
    registry: &OperatorRegistry::OperatorRegistryInstance<P>,
    by_address: &[Address],
    at: BlockId,
) -> Result<RegistrySnapshot>
where
    P: Provider + Clone,
{
    let mut snap = RegistrySnapshot::default();
    let mut claims = DialClaims::default();
    let mut add = |snap: &mut RegistrySnapshot, node: &OperatorRegistry::NodeInfo, run| {
        let Participation {
            active,
            bound_epoch,
            ..
        } = run;
        snap.add_row(node, run);
        claims.add(
            NodeId::from_bytes(node.nodeId.0),
            node.ethAddress,
            active,
            bound_epoch,
            decode_dial_addrs(&node.multiaddrs),
        );
    };
    let count = timed(
        None,
        "getParticipatingNodeCount",
        registry.getParticipatingNodeCount().block(at).call(),
    )
    .await
    .context("getParticipatingNodeCount")?;
    let count = u64::try_from(count).context("getParticipatingNodeCount exceeds u64")?;
    let mut offset = 0u64;
    while offset < count {
        let resp = timed(
            None,
            "getParticipatingNodes",
            registry
                .getParticipatingNodes(U256::from(offset), U256::from(PAGE_SIZE))
                .block(at)
                .call(),
        )
        .await
        .with_context(|| format!("getParticipatingNodes(offset={offset}, limit={PAGE_SIZE})"))?;
        // `page` and the parallel arrays are equal-length by construction (the
        // contract fills them in one loop). A divergence is an ABI/decoder
        // fault; the `zip` below would silently truncate and drop
        // participants, so fail loudly. It is a `BootFault`, so a boot read
        // does not retry it.
        let len = resp.page.len();
        if resp.active.len() != len || resp.since.len() != len || resp.boundEpoch.len() != len {
            return Err(BootFault(format!(
                "getParticipatingNodes(offset={offset}) returned mismatched page/active/since/\
                 boundEpoch lengths ({len} vs {} vs {} vs {}): ABI or decoder fault",
                resp.active.len(),
                resp.since.len(),
                resp.boundEpoch.len()
            ))
            .into());
        }
        if resp.page.is_empty() {
            anyhow::bail!(
                "getParticipatingNodes(offset={offset}) returned an empty page below the count \
                 {count} at block {at}"
            );
        }
        let page_len = len as u64;
        let rows = resp
            .page
            .iter()
            .zip(resp.active.iter())
            .zip(resp.since.iter().zip(resp.boundEpoch.iter()));
        for ((node, &active), (&since, &bound_epoch)) in rows {
            let run = Participation {
                active,
                since,
                bound_epoch,
            };
            add(&mut snap, node, run);
        }
        offset = offset.saturating_add(page_len);
    }

    let without_run: HashSet<Address> = by_address
        .iter()
        .copied()
        .filter(|op| !snap.participation.contains_key(op))
        .collect();
    let without_run: Vec<Address> = without_run.into_iter().collect();
    for operators in without_run.chunks(PAGE_SIZE) {
        for (node, bound_epoch) in registrations(registry, operators, at).await? {
            // The pages hold every run at `at`, so this operator has none.
            let run = Participation {
                active: false,
                since: 0,
                bound_epoch,
            };
            add(&mut snap, &node, run);
        }
    }
    snap.dial_addrs = claims.merge();
    Ok(snap)
}

/// The registration of each of `operators` that has one, with the epoch its
/// `NodeId` was bound. A seat outlives its operator's registration, so an
/// operator with none is left out.
async fn registrations<P>(
    registry: &OperatorRegistry::OperatorRegistryInstance<P>,
    operators: &[Address],
    at: BlockId,
) -> Result<Vec<(OperatorRegistry::NodeInfo, u64)>>
where
    P: Provider + Clone,
{
    let asked = operators.len();
    let resp = timed(
        None,
        "getNodesByAddress",
        registry
            .getNodesByAddress(operators.to_vec())
            .block(at)
            .call(),
    )
    .await
    .with_context(|| format!("read the registrations of {asked} operators"))?;
    // The contract answers one row per address. The `zip` below would drop the
    // operators past a shorter answer, so fail loudly, as for the pages.
    if resp.nodes.len() != asked || resp.boundEpoch.len() != asked {
        return Err(BootFault(format!(
            "getNodesByAddress answered {} nodes and {} boundEpoch rows for {asked} operators: \
             ABI or decoder fault",
            resp.nodes.len(),
            resp.boundEpoch.len()
        ))
        .into());
    }
    let rows = resp.nodes.into_iter().zip(resp.boundEpoch);
    Ok(operators
        .iter()
        .zip(rows)
        .filter_map(|(operator, (node, bound_epoch))| {
            if !node.active {
                debug!(%operator, "operator has no registration; left out of the registry snapshot");
                return None;
            }
            Some((node, bound_epoch))
        })
        .collect())
}

/// Read `OperatorRegistry` once at a pinned block and return the projections with
/// the refresh loop that keeps them current until `shutdown` is cancelled.
///
/// The snapshot-block read and the snapshot retry transient failures on
/// `boot`'s budget; a deterministic fault or an exhausted budget fails the
/// bootstrap. `seats` names the origins whose registrations the snapshot reads
/// by address, so it must hold its own boot snapshot already. `own` names the
/// operator whose deposit each read checks; the first check runs when the
/// refresh task starts, so the boot read makes no deposit read.
///
/// # Errors
///
/// The boot snapshot's error once the boot budget is spent, or at once on a
/// deterministic fault.
pub async fn bootstrap<P>(
    provider: P,
    registry_addr: Address,
    seats: Arc<SeatedOriginSet>,
    own: Option<OwnOperator>,
    metrics: Arc<Metrics>,
    boot: &BootRetry,
    shutdown: CancellationToken,
) -> Result<RegistryHandles>
where
    P: Provider + Clone + 'static,
{
    let new_origin = seats.new_origin_trigger();
    let reads = ContractReads {
        registry: OperatorRegistry::new(registry_addr, provider),
        metrics: Arc::clone(&metrics),
        seats,
        own: own.as_ref().map(|own| own.address),
    };
    let (snapshot_block, snapshot) = boot
        .run("OperatorRegistrysnapshot", || async {
            let snapshot_block = reads
                .snapshot_block()
                .await
                .context("read the OperatorRegistrysnapshot block")?;
            let snapshot = reads
                .full_snapshot(snapshot_block)
                .await
                .with_context(|| format!("snapshot of OperatorRegistry at {registry_addr}"))?;
            Ok((snapshot_block, snapshot))
        })
        .await?;
    info!(
        active_count = snapshot.active.len(),
        operator_count = snapshot.operator_to_node.len(),
        dial_addr_count = snapshot.dial_addrs.len(),
        snapshot_block,
        %registry_addr,
        "OperatorRegistrybootstrap complete"
    );
    let (handles, sync) = assemble(reads, own, metrics, snapshot_block, snapshot);
    let refresh = refresh_task(Arc::new(sync), snapshot_block, new_origin, shutdown);
    Ok(RegistryHandles { refresh, ..handles })
}

/// The task that keeps the projections current until `shutdown` is cancelled:
/// it checks the own operator's deposit at `boot_block`, then runs the periodic
/// re-read and the epoch watch side by side. `early` pulls a re-read forward:
/// a newly seated origin requests it, and so does a re-read that installed
/// nothing, because that read may have been the one an origin asked for.
fn refresh_task<R: RegistryChainReads + 'static>(
    sync: Arc<RegistrySync<R>>,
    boot_block: u64,
    early: RefreshTrigger,
    shutdown: CancellationToken,
) -> RefreshTask {
    let refresh_sync = Arc::clone(&sync);
    let refresh_loop = run_refresh_loop(
        REGISTRY_REFRESH_INTERVAL,
        EARLY_REFRESH_GAP,
        Some(early.clone()),
        shutdown.clone(),
        move || {
            let sync = Arc::clone(&refresh_sync);
            let early = early.clone();
            async move {
                if !sync.refresh().await {
                    early.request();
                }
            }
        },
    );
    Box::pin(async move {
        tokio::select! {
            biased;
            () = shutdown.cancelled() => return,
            () = sync.check_own_operator(boot_block) => {}
        }
        tokio::join!(refresh_loop, run_epoch_watch(sync, shutdown));
    })
}

/// Build the projections from a boot snapshot read at `boot_block`. Returns
/// the handles (with an idle refresh task) and the sync that refreshes them.
fn assemble<R: RegistryChainReads>(
    reads: R,
    own: Option<OwnOperator>,
    metrics: Arc<Metrics>,
    boot_block: u64,
    snapshot: RegistrySnapshot,
) -> (RegistryHandles, RegistrySync<R>) {
    let sync = RegistrySync {
        reads,
        active: Arc::new(RwLock::new(HashSet::new())),
        operator_to_node: Arc::new(RwLock::new(HashMap::new())),
        participation: Arc::new(RwLock::new(HashMap::new())),
        regions: Arc::new(RwLock::new(HashMap::new())),
        dial_addrs: DialAddrDirectory::default(),
        metrics,
        own,
        installed: Mutex::new(Installed::default()),
    };
    // The boot snapshot is a successful re-read: installing it stamps the
    // liveness gauge, which the staleness alert's `> 0` guard needs.
    sync.install(boot_block, None, snapshot);
    let participating_set: Arc<dyn ParticipatingSet> = Arc::new(ChainParticipatingSet::from_parts(
        Arc::clone(&sync.active),
        Arc::clone(&sync.participation),
        Arc::clone(&sync.operator_to_node),
    ));
    let handles = RegistryHandles {
        participating_set,
        regions: Arc::clone(&sync.regions),
        operator_to_node: Arc::clone(&sync.operator_to_node),
        dial_addrs: sync.dial_addrs.clone(),
        participation: Arc::clone(&sync.participation),
        refresh: Box::pin(std::future::ready(())),
    };
    (handles, sync)
}

/// The canonical form of an on-chain `regionHint`, or `None` when it is empty
/// or not an accepted code.
///
/// The contract only length-checks `regionHint`, so `" de "` can land on
/// chain. The selection tie-break compares codes as strings, so the map stores
/// the [`Region::parse`] form and nothing else.
fn canonical_region(raw: &str) -> Option<String> {
    Region::parse(raw).map(|r| r.as_str().to_owned())
}

/// Publish the participating operators per declared region (ADR 001 § Node Region Metadata) to
/// `decdn_participating_set_by_region`.
///
/// `regions` is unfiltered, so the count walks `participation` and looks each
/// active operator up. An active operator with no region-map entry counts as
/// unknown. The map holds canonical codes only ([`canonical_region`]); parsing
/// again yields the typed key, and keeps an unparsed string from ever becoming
/// a metric label.
fn publish_region_counts(
    participation: &RwLock<HashMap<Address, Participation>>,
    regions: &RwLock<HashMap<Address, String>>,
    metrics: &Metrics,
) {
    let (counts, unknown) = with_read(participation, "chain participation map", |rows| {
        with_read(regions, "chain region directory", |regions| {
            let mut counts: BTreeMap<Region, usize> = BTreeMap::new();
            let mut unknown = 0usize;
            for operator in rows.iter().filter(|(_, p)| p.active).map(|(a, _)| a) {
                match regions.get(operator).and_then(|raw| Region::parse(raw)) {
                    Some(region) => *counts.entry(region).or_default() += 1,
                    None => unknown += 1,
                }
            }
            (counts, unknown)
        })
    });
    metrics.participating_set_by_region(&counts, unknown);
}

/// Read an operator's self-attested region (ADR 001 § Node Region Metadata) straight from the
/// registry's `operator address → regionHint` projection, or `None` when the
/// registry holds no region for it. Poison-tolerant via [`with_read`]: a writer
/// that panicked left the map structurally intact, so recover it and log once
/// rather than let a prior panic permanently suppress region reads.
pub(crate) fn region_of(
    regions: &Arc<RwLock<HashMap<Address, String>>>,
    operator: Address,
) -> Option<String> {
    with_read(regions, "registry regions", |m| m.get(&operator).cloned())
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]
mod tests;
