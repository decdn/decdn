//! One `OperatorRegistry` snapshot feeding five registry projections.
//!
//! [`ChainParticipatingSet`] (membership: `NodeId → active?`), [`ChainNodeAddressDirectory`]
//! (bindings: `NodeId → operator address`), the region map (`NodeId → regionHint`),
//! the operator reverse map (`operator address → NodeId`), and the
//! [`DialAddrDirectory`] (`NodeId → registry multiaddrs`, as iroh direct-dial
//! addresses) all derive from one paginated `getRegisteredNodes` read at a
//! pinned block, beside the per-node participation history
//! ([`Participation`]). The node re-reads that snapshot every
//! `REGISTRY_REFRESH_INTERVAL`, and early when the participating set or the
//! attestation check meets a node or operator it does not hold, at most once
//! per `UNKNOWN_NODE_REFRESH_GAP`. It reads no event log.
//!
//! Participation changes only at an epoch boundary (`epoch =
//! block.timestamp / EPOCH_LENGTH_SECS`, chain time). An epoch watch reads the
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
//! `decdn_operator_participating` on every read. It warns when the deposit
//! covers fewer epochs than `blockchain.deposit_warn_epochs` or when the
//! operator is registered but has no run. A warning repeats when the alert
//! changes (a `Low` count included) and otherwise once per epoch.
//!
//! Bindings is gated on `cache.node_to_node_pull_through_enabled`: when
//! pull-through is off, the bindings projection is not built at all. Regions,
//! the operator reverse map, and the dial-address directory are always built,
//! regardless of pull-through — the ADR-030 selection penalty needs the region
//! map unconditionally, the chain-backed origin directory needs the reverse map
//! to resolve operators locally with no `nodeIdOf` RPC, and every node dial
//! (DHT included) resolves direct addresses through the dial-address directory.
//!
//! `active` takes the per-entry `active[i]` that `getRegisteredNodes` computes
//! on-chain (`isActive(operator)`: registered AND a deposit that covers this
//! epoch's burn). `bindings`, `regions`, the reverse map, the participation
//! history and the dial-address directory are unfiltered: a lapsed operator
//! or an origin does not participate but is still registered and payable,
//! and participation is applied at read time via the shared `ParticipatingSet`.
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
use std::sync::atomic::{AtomicU64, Ordering};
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
use crate::dht::dial_addrs::DialAddrDirectory;
use crate::dht::node_address::{ChainNodeAddressDirectory, NodeAddressResolver};
use crate::dht::participating_set::ParticipatingSet;
use crate::dht::routing::NodeId;
use crate::dht::seated_origins::SeatedOrigins;
use crate::metrics::Metrics;
use decdn_common::redact::sanitize_err_chain;
use decdn_incentive::operator_registry::OperatorRegistry;

/// Page size for the paginated `getRegisteredNodes` read. Matches ADR 019 § Step
/// 3.3's worked-example limit.
const PAGE_SIZE: u64 = 100;

/// How often the registry snapshot is re-read. Five minutes keeps a deposit,
/// lapse or region change visible within one DHT republish cycle, at one
/// paginated read per interval.
pub(crate) const REGISTRY_REFRESH_INTERVAL: Duration = Duration::from_mins(5);

/// The least time between two registry reads that a lookup miss pulls forward.
/// One minute lets a newly registered node in quickly while a flood of unknown
/// `NodeId`s costs at most one snapshot a minute.
pub(crate) const UNKNOWN_NODE_REFRESH_GAP: Duration = Duration::from_mins(1);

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
///
/// `node_addresses` is `None` when `cache.node_to_node_pull_through_enabled` is
/// off: the bindings projection is not built at all, so nothing ever moves
/// `node_address_directory_size` off `0`. The gauge is still exported in that
/// state, so any alert on it must be scoped to nodes with pull-through on
/// (#1231).
pub struct RegistryHandles {
    /// The participating-operator set the DHT admits records from.
    pub participating_set: Arc<dyn ParticipatingSet>,
    /// `NodeId` → dial address, present only where pull-through is on.
    pub node_addresses: Option<Arc<dyn NodeAddressResolver>>,
    /// `NodeId → regionHint`, as the canonical [`decdn_protocol::Region`] code;
    /// an empty or invalid hint has no entry. Read by the ADR-030
    /// region-latency penalty on the selection/pull path. Always present,
    /// unlike `node_addresses`.
    pub regions: Arc<RwLock<HashMap<NodeId, String>>>,
    /// `operator address → bound NodeId`, always built (like `regions`, unlike
    /// the pull-through-gated `bindings`) so the chain-backed origin directory
    /// can resolve operators locally with no `nodeIdOf` RPC.
    pub operator_to_node: Arc<RwLock<HashMap<Address, NodeId>>>,
    /// `NodeId → registry-published direct dial addresses`, always built. The
    /// runtime adds its [`DialAddrDirectory::lookup`] to the node's endpoint.
    pub dial_addrs: DialAddrDirectory,
    /// `NodeId → participation history` for every registered node, always
    /// built. Node-side admission policy reads it; the protocol sets no wait.
    pub participation: Arc<RwLock<HashMap<NodeId, Participation>>>,
    /// Asks the refresh loop for an early re-read, rate limited like a
    /// participating-set miss. The attestation check pulls it when a seated
    /// signer has no binding, at most once per operator per installed
    /// snapshot ([`RegisteredOperators::with_refresh`]).
    ///
    /// [`RegisteredOperators::with_refresh`]: crate::dht::attestation::RegisteredOperators::with_refresh
    pub(crate) unknown_operator: RefreshTrigger,
    /// How many registry snapshots are installed; each install adds one.
    pub(crate) installs: Arc<AtomicU64>,
    /// The refresh loop and the epoch watch. The runtime stops them after
    /// `router.shutdown`, because the participating set gates DHT admission during
    /// drain.
    pub(crate) refresh: RefreshTask,
}

/// A registered node's participation history, from the parallel `since[]`
/// and `boundEpoch[]` arrays of `getRegisteredNodes`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Participation {
    /// `participatingSince(operator)`: the first epoch of the operator's
    /// current run, or `0` while it has none (never funded, lapsed, left, or
    /// an origin). An epoch after the current one names a run that starts
    /// then.
    pub since: u64,
    /// `nodeIdBoundEpoch(operator)`: the epoch the operator's current
    /// `NodeId` was bound to it.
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

/// Whether the own-operator check logs `alert`, read in `epoch`. `last` is
/// the alert it last logged and that alert's epoch, or `None` when the
/// previous read raised none. A new or changed alert logs at once; an
/// unchanged one logs again in a later epoch.
pub(crate) fn warns(last: Option<(DepositAlert, u64)>, alert: DepositAlert, epoch: u64) -> bool {
    if alert == DepositAlert::None {
        return false;
    }
    last.is_none_or(|(prev, prev_epoch)| prev != alert || epoch > prev_epoch)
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

/// The registry projections one `getRegisteredNodes` read derives.
#[derive(Debug, Clone, Default)]
pub(crate) struct RegistrySnapshot {
    /// `isActive`-filtered membership.
    pub(crate) active: HashSet<NodeId>,
    /// `NodeId → participation history`, unfiltered.
    pub(crate) participation: HashMap<NodeId, Participation>,
    /// `NodeId → operator address`, unfiltered.
    pub(crate) bindings: HashMap<NodeId, Address>,
    /// `operator address → NodeId`, the inverse of `bindings`.
    pub(crate) operator_to_node: HashMap<Address, NodeId>,
    /// `NodeId → canonical regionHint`; an empty or invalid hint has no entry.
    pub(crate) regions: HashMap<NodeId, String>,
    /// `NodeId → decoded registry multiaddrs`; a node with none has no entry.
    pub(crate) dial_addrs: HashMap<NodeId, Vec<SocketAddr>>,
}

/// Production [`RegistryChainReads`] over the live contract.
struct ContractReads<P: Provider + Clone> {
    registry: OperatorRegistry::OperatorRegistryInstance<P>,
    metrics: Arc<Metrics>,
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
        bootstrap_registry(&self.registry, BlockId::number(at)).await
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
    /// `None` when pull-through is off — see [`RegistryHandles::node_addresses`].
    pub(crate) bindings: Option<Arc<RwLock<HashMap<NodeId, Address>>>>,
    pub(crate) regions: Arc<RwLock<HashMap<NodeId, String>>>,
    pub(crate) operator_to_node: Arc<RwLock<HashMap<Address, NodeId>>>,
    pub(crate) participation: Arc<RwLock<HashMap<NodeId, Participation>>>,
    pub(crate) dial_addrs: DialAddrDirectory,
    pub(crate) metrics: Arc<Metrics>,
    /// The node's own operator, checked on each read; `None` checks nothing.
    pub(crate) own: Option<OwnOperator>,
    installed: Mutex<Installed>,
    /// How many snapshots are installed. The attestation check reads it to
    /// ask for an early re-read at most once per operator per snapshot.
    installs: Arc<AtomicU64>,
    /// The deposit alert the own-operator check last logged and its epoch;
    /// `None` when the last check raised none.
    alerted: Mutex<Option<(DepositAlert, u64)>>,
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
            bindings,
            operator_to_node,
            regions,
            dial_addrs,
        } = snap;
        let active_len = active.len();
        let binding_len = bindings.len();
        with_write(&self.active, "chain participating set", |set| *set = active);
        self.metrics.participating_set_count(active_len);
        with_write(&self.participation, "chain participation map", |m| {
            *m = participation;
        });
        if let Some(slot) = &self.bindings {
            with_write(slot, "chain node-address directory", |map| *map = bindings);
            self.metrics.node_address_directory_size(binding_len);
        }
        with_write(&self.operator_to_node, "chain operator reverse map", |m| {
            *m = operator_to_node;
        });
        with_write(&self.regions, "chain region directory", |map| {
            *map = regions;
        });
        self.dial_addrs.replace_all(dial_addrs);
        publish_region_counts(&self.active, &self.regions, &self.metrics);
        self.metrics.operator_registry_resync();
        self.installs.fetch_add(1, Ordering::Release);
        true
    }

    /// Read the snapshot at block `at`, swap it in, and check the own
    /// operator. `epoch` is the epoch of block `at` when the caller knows it.
    async fn read_at(&self, at: u64, epoch: Option<u64>) -> Result<()> {
        let snap = self.reads.full_snapshot(at).await?;
        let active = snap.active.len();
        if self.install(at, epoch, snap) {
            debug!(active, at, "operator registry re-read");
            self.check_own_operator(at).await;
        }
        Ok(())
    }

    /// Re-read the snapshot and swap it in. Build-then-swap: a failed read
    /// leaves the previous projections intact, because an empty participating set
    /// would make the node treat every peer as non-participating. The read pins the
    /// lagged snapshot block, or the installed block when that is later, so a
    /// re-read never moves the projections back in chain time. A failure
    /// counts `decdn_operator_registry_resync_failures_total`; a success
    /// stamps `decdn_operator_registry_last_resync_timestamp_seconds`.
    pub(crate) async fn refresh(&self) {
        let read = async {
            let at = self.reads.snapshot_block().await?;
            self.read_at(at.max(self.installed().block), None).await
        };
        if let Err(err) = read.await {
            self.metrics.operator_registry_resync_failure();
            warn!(
                error = %sanitize_err_chain(&err),
                "operator registry re-read failed; keeping current projections"
            );
        }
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

    /// Record `alert`, read in `epoch`, and return whether the check logs it
    /// ([`warns`]). An unknown epoch counts as the last logged one, so only a
    /// change logs then.
    fn record_alert(&self, alert: DepositAlert, epoch: Option<u64>) -> bool {
        let mut alerted = self.alerted.lock().unwrap_or_else(PoisonError::into_inner);
        let last = *alerted;
        let epoch = epoch.or(last.map(|(_, e)| e)).unwrap_or(0);
        let log = warns(last, alert, epoch);
        if log {
            *alerted = Some((alert, epoch));
        }
        log
    }

    /// Publish the own operator's deposit gauges and warn on a low deposit
    /// or a missing run. A failed deposit read keeps the previous gauges.
    /// The warning follows [`warns`]: on a new or changed alert, else once
    /// per epoch.
    pub(crate) async fn check_own_operator(&self, at: u64) {
        let Some(own) = &self.own else {
            return;
        };
        let Some(node) = with_read(&self.operator_to_node, "chain operator reverse map", |m| {
            m.get(&own.address).copied()
        }) else {
            self.metrics.operator_participating(false);
            return;
        };
        let participating = with_read(&self.active, "chain participating set", |s| {
            s.contains(&node)
        });
        self.metrics.operator_participating(participating);
        let since = with_read(&self.participation, "chain participation map", |m| {
            m.get(&node).map_or(0, |p| p.since)
        });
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
        let epochs = reading.epochs_covered();
        self.metrics.operator_deposit_epochs_remaining(epochs);
        let origin = own.seats.holds_seat(&own.address);
        let alert = deposit_alert(participating, since, epochs, own.warn_epochs, origin);
        if alert == DepositAlert::None {
            *self.alerted.lock().unwrap_or_else(PoisonError::into_inner) = None;
            return;
        }
        let epoch = self.installed_epoch().await.ok();
        if self.record_alert(alert, epoch) {
            log_deposit_alert(own, alert, &reading);
        }
    }
}

/// Log the own-operator check's `alert` at `WARN`.
fn log_deposit_alert(own: &OwnOperator, alert: DepositAlert, reading: &DepositReading) {
    match alert {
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
            "operator is registered but does not participate: the deposit pays no \
             epoch, so peers do not admit this node to the DHT; fund it with \
             `decdn node deposit fund`"
        ),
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

/// One paginated `getRegisteredNodes` read feeding all five projections.
///
/// `getRegisteredNodes` computes `isActive` per entry on-chain and returns it
/// as a parallel `active[]`, so a single call per page derives every
/// projection with no per-entry round-trip. Every page reads at `at`, so the
/// pages agree with each other: a load-balanced provider cannot answer one page
/// from a lagging upstream and the next from a current one.
async fn bootstrap_registry<P>(
    registry: &OperatorRegistry::OperatorRegistryInstance<P>,
    at: BlockId,
) -> Result<RegistrySnapshot>
where
    P: Provider + Clone,
{
    let mut snap = RegistrySnapshot::default();
    let mut offset = 0u64;
    loop {
        let resp = timed(
            None,
            "getRegisteredNodes",
            registry
                .getRegisteredNodes(U256::from(offset), U256::from(PAGE_SIZE))
                .block(at)
                .call(),
        )
        .await
        .with_context(|| format!("getRegisteredNodes(offset={offset}, limit={PAGE_SIZE})"))?;
        // `page` and the parallel arrays are equal-length by construction (the
        // contract fills them in one loop). A divergence is an ABI/decoder
        // fault; the `zip` below would silently truncate and drop
        // participants/bindings, so fail loudly. It is a `BootFault`, so a boot read
        // does not retry it.
        let len = resp.page.len();
        if resp.active.len() != len || resp.since.len() != len || resp.boundEpoch.len() != len {
            return Err(BootFault(format!(
                "getRegisteredNodes(offset={offset}) returned mismatched page/active/since/\
                 boundEpoch lengths ({len} vs {} vs {} vs {}): ABI or decoder fault",
                resp.active.len(),
                resp.since.len(),
                resp.boundEpoch.len()
            ))
            .into());
        }
        if resp.page.is_empty() {
            break;
        }
        let page_len = len as u64;
        let rows = resp
            .page
            .iter()
            .zip(resp.active.iter())
            .zip(resp.since.iter().zip(resp.boundEpoch.iter()));
        for ((node, &is_active), (&since, &bound_epoch)) in rows {
            let node_id = NodeId::from_bytes(node.nodeId.0);
            snap.participation
                .insert(node_id, Participation { since, bound_epoch });
            snap.bindings.insert(node_id, node.ethAddress);
            snap.operator_to_node.insert(node.ethAddress, node_id);
            if let Some(region) = canonical_region(&node.regionHint) {
                snap.regions.insert(node_id, region);
            }
            let dial = decode_dial_addrs(&node.multiaddrs);
            if !dial.is_empty() {
                snap.dial_addrs.insert(node_id, dial);
            }
            if is_active {
                snap.active.insert(node_id);
            }
        }
        offset = offset.saturating_add(page_len);
    }
    Ok(snap)
}

/// Read `OperatorRegistry` once at a pinned block and return the projections with
/// the refresh loop that keeps them current until `shutdown` is cancelled.
///
/// The snapshot-block read and the snapshot retry transient failures on
/// `boot`'s budget; a deterministic fault or an exhausted budget fails the
/// bootstrap. `track_node_addresses` mirrors
/// `cache.node_to_node_pull_through_enabled`. `own` names the operator whose
/// deposit each read checks; the first check runs when the refresh task
/// starts, so the boot read makes no deposit read.
///
/// # Errors
///
/// The boot snapshot's error once the boot budget is spent, or at once on a
/// deterministic fault.
pub async fn bootstrap<P>(
    provider: P,
    registry_addr: Address,
    track_node_addresses: bool,
    own: Option<OwnOperator>,
    metrics: Arc<Metrics>,
    boot: &BootRetry,
    shutdown: CancellationToken,
) -> Result<RegistryHandles>
where
    P: Provider + Clone + 'static,
{
    let reads = ContractReads {
        registry: OperatorRegistry::new(registry_addr, provider),
        metrics: Arc::clone(&metrics),
    };
    let (snapshot_block, snapshot) = boot
        .run("OperatorRegistry snapshot", || async {
            let snapshot_block = reads
                .snapshot_block()
                .await
                .context("read the OperatorRegistry snapshot block")?;
            let snapshot = reads.full_snapshot(snapshot_block).await.with_context(|| {
                format!("paginated getRegisteredNodes from OperatorRegistry at {registry_addr}")
            })?;
            Ok((snapshot_block, snapshot))
        })
        .await?;
    info!(
        active_count = snapshot.active.len(),
        binding_count = snapshot.bindings.len(),
        dial_addr_count = snapshot.dial_addrs.len(),
        track_node_addresses,
        snapshot_block,
        %registry_addr,
        "OperatorRegistry bootstrap complete"
    );
    let (handles, sync, trigger) = assemble(
        reads,
        track_node_addresses,
        own,
        metrics,
        snapshot_block,
        snapshot,
    );
    let sync = Arc::new(sync);
    let refresh_sync = Arc::clone(&sync);
    let refresh_loop = run_refresh_loop(
        REGISTRY_REFRESH_INTERVAL,
        UNKNOWN_NODE_REFRESH_GAP,
        Some(trigger),
        shutdown.clone(),
        move || {
            let sync = Arc::clone(&refresh_sync);
            async move { sync.refresh().await }
        },
    );
    let refresh: RefreshTask = Box::pin(async move {
        tokio::select! {
            biased;
            () = shutdown.cancelled() => return,
            () = sync.check_own_operator(snapshot_block) => {}
        }
        tokio::join!(refresh_loop, run_epoch_watch(sync, shutdown));
    });
    Ok(RegistryHandles { refresh, ..handles })
}

/// Build the projections from a boot snapshot read at `boot_block`. Returns
/// the handles (with an idle refresh task), the sync that refreshes them and
/// the trigger the participating set and the attestation check pull on a miss.
fn assemble<R: RegistryChainReads>(
    reads: R,
    track_node_addresses: bool,
    own: Option<OwnOperator>,
    metrics: Arc<Metrics>,
    boot_block: u64,
    snapshot: RegistrySnapshot,
) -> (RegistryHandles, RegistrySync<R>, RefreshTrigger) {
    let sync = RegistrySync {
        reads,
        active: Arc::new(RwLock::new(HashSet::new())),
        bindings: track_node_addresses.then(|| Arc::new(RwLock::new(HashMap::new()))),
        operator_to_node: Arc::new(RwLock::new(HashMap::new())),
        participation: Arc::new(RwLock::new(HashMap::new())),
        regions: Arc::new(RwLock::new(HashMap::new())),
        dial_addrs: DialAddrDirectory::default(),
        metrics,
        own,
        installed: Mutex::new(Installed::default()),
        installs: Arc::new(AtomicU64::new(0)),
        alerted: Mutex::new(None),
    };
    // The boot snapshot is a successful re-read: installing it stamps the
    // liveness gauge, which the staleness alert's `> 0` guard needs.
    sync.install(boot_block, None, snapshot);
    let trigger = RefreshTrigger::new();
    let participating_set: Arc<dyn ParticipatingSet> = Arc::new(ChainParticipatingSet::from_parts(
        Arc::clone(&sync.active),
        trigger.clone(),
    ));
    let node_addresses = sync.bindings.clone().map(|b| {
        Arc::new(ChainNodeAddressDirectory::from_parts(b)) as Arc<dyn NodeAddressResolver>
    });
    let handles = RegistryHandles {
        participating_set,
        node_addresses,
        regions: Arc::clone(&sync.regions),
        operator_to_node: Arc::clone(&sync.operator_to_node),
        dial_addrs: sync.dial_addrs.clone(),
        participation: Arc::clone(&sync.participation),
        unknown_operator: trigger.clone(),
        installs: Arc::clone(&sync.installs),
        refresh: Box::pin(std::future::ready(())),
    };
    (handles, sync, trigger)
}

/// The canonical form of an on-chain `regionHint`, or `None` when it is empty
/// or not an accepted code.
///
/// The contract only length-checks `regionHint`, so `" de "` can land on
/// chain. Every region-map consumer compares codes as strings — the ADR-030
/// penalty against the node's own normalized `identity.region` — so the map
/// stores the [`Region::parse`] form and nothing else.
fn canonical_region(raw: &str) -> Option<String> {
    Region::parse(raw).map(|r| r.as_str().to_owned())
}

/// Publish the participating set size per declared region (ADR 030) to
/// `decdn_participating_set_by_region`.
///
/// `regions` is unfiltered, so the count walks `active` and looks each node up.
/// An active node with no region-map entry counts as unknown. The map holds
/// canonical codes only ([`canonical_region`]); parsing again yields the typed
/// key, and keeps an unparsed string from ever becoming a metric label.
fn publish_region_counts(
    active: &RwLock<HashSet<NodeId>>,
    regions: &RwLock<HashMap<NodeId, String>>,
    metrics: &Metrics,
) {
    let (counts, unknown) = with_read(active, "chain participating set", |active| {
        with_read(regions, "chain region directory", |regions| {
            let mut counts: BTreeMap<Region, usize> = BTreeMap::new();
            let mut unknown = 0usize;
            for id in active {
                match regions.get(id).and_then(|raw| Region::parse(raw)) {
                    Some(region) => *counts.entry(region).or_default() += 1,
                    None => unknown += 1,
                }
            }
            (counts, unknown)
        })
    });
    metrics.participating_set_by_region(&counts, unknown);
}

/// Read a node's operator-attested region (ADR 030) straight from the registry's
/// `NodeId → regionHint` projection, or `None` when the registry holds no region
/// for it. Poison-tolerant via [`with_read`]: a writer that panicked left the map
/// structurally intact, so recover it and log once rather than let a prior panic
/// permanently suppress region reads (and with them the ADR-030 selection penalty).
pub(crate) fn region_of(
    regions: &Arc<RwLock<HashMap<NodeId, String>>>,
    id: NodeId,
) -> Option<String> {
    with_read(regions, "registry regions", |m| m.get(&id).cloned())
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]
mod tests;
