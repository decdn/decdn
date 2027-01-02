//! On-chain `PaymentPool` seller-settlement service (ADR 003).
//!
//! The node is the *provider* (payee) on its voucher lanes. This service closes
//! the on-chain half of the paid-delivery loop that the off-chain voucher layer
//! ([`decdn_incentive`]) and the `cdn/client/v1` handler leave open. A pool is
//! owner-owned and owner-closed: the node NEVER closes, disputes, or settles a
//! pool. Its only settlement primitive is `redeemMany`, which also registers a
//! lane's capability or raises the signer's registered terms.
//!
//! The node reads every `PaymentPool` quantity by `eth_call`; it reads no event
//! log (ADR 003 § `PaymentPool`).
//!
//! - **Paid watermarks.** The paid side of every lane comes from the node's own
//!   `redeemMany` receipts: each `PoolRedeemed` the receipt carries for this
//!   provider sets the lane's paid cumulative to `newPaidCumulative` and mirrors
//!   it onto the durable `LaneState::paid_cumulative` row, from which bootstrap
//!   rehydrates the cache (#2052). Before every submit a `getWatermarks` read
//!   (`reconcile_onchain_watermarks`) raises the cache to the chain's value,
//!   so a receipt the node missed or another redeemer's landing never costs a
//!   no-op `redeemMany`.
//! - **Pool reads.** The serve path's `{owner, remaining, lifecycle}` comes from
//!   pool reads held in a [`PoolProjection`]: one on an admission that holds
//!   no fresh read, batched with the other admissions' reads into one
//!   `getPoolsByIds` call, and a batched refresh every
//!   [`crate::pool_view::POOL_REFRESH_INTERVAL`] of every
//!   pool with a live lane, with a `getAuthorizations` read of that pool's live
//!   signers. The redeemer reads a pool it holds no fresh read of before a
//!   submit, in the same batches. A read that finds a pool `Closed` forgets its lanes.
//! - **Redemption (chunk and idle floors + on-shutdown).** On a redeem hint (a
//!   [`LaneKey`]) emitted by the voucher-accept path, the node reads the lane's
//!   owed voucher and its cached paid watermark and plans the lane for
//!   redemption — with no chain read. A lane whose capability the chain is not
//!   known to hold attaches a `CapabilityReg` from its held `owner_sig`; on-chain
//!   registration is idempotent, and the first landed redemption records the
//!   registered terms so later passes attach nothing until the lane adopts a
//!   raised capability. A low-frequency
//!   self-tick sweeps every persisted lane, packs the planned lanes into
//!   chunks, and submits a chunk — one `redeemMany` — only once the aggregate
//!   unredeemed value across that chunk's lanes clears a configurable floor,
//!   so a dropped hint never strands a lane whose chunk has cleared the floor.
//!   The same sweep also runs when a lane turns idle: no voucher accepted for
//!   half a redeem interval. An idle lane redeems at the lower
//!   idle floor, alone when its chunk stays below the chunk floor, so a lane
//!   whose whole value sits below the chunk floor is redeemed soon after its
//!   payer stops (ADR 003 § Pool solvency and the refundable floor `M`). When
//!   a lane redeems depends
//!   only on its value and its activity, never on its capability's terms.
//!   The node flushes the lane store durable after planning a chunk and before
//!   submitting it, so post-crash on-disk `owed ≥ submitted`.
//! - **Redeem before reclaim.** A pool is owner-owned and owner-closed; the node
//!   never closes, disputes, or settles. An owner's `closePool` only starts the
//!   grace window (ADR 003 § Owner reclaims before a node redeems). The node runs
//!   no force-redeem on close: the self-tick sweep runs far inside the 48h grace
//!   floor (`redeem_interval_secs` is capped well below it at config load), so it
//!   redeems every lane worth the gas before the owner can `reclaim`. A lane below
//!   the redemption floors is left for the owner to reclaim — spending more gas than
//!   it recovers is not worth it — or dropped by the cap on dust lanes. A node
//!   offline for the whole grace window forfeits its unredeemed vouchers, a node-ops failure, not a protocol gap.
//!   The pre-submit pool read gives the redeemer the pool's lifecycle, so it
//!   drops a drained lane, or one whose deadline falls within the landing
//!   slack, instead of submitting a claim `redeemMany` rejects as `PoolClosed`.
//!
//! Buyer-side `openPool`/`topUp`/`reclaim` (node→node cache-miss pulls) is out of
//! scope here. The service owns the redeemer and the pool refresh as
//! [`JoinHandle`]s, aborted on shutdown or drop.

use std::cmp::Reverse;
use std::collections::{HashMap, HashSet, VecDeque};
use std::hash::Hash;
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use alloy::contract::Error as ContractError;
use alloy::primitives::{Address, B256, Signature, TxHash, U256};
use alloy::providers::Provider;
use alloy::rpc::types::TransactionReceipt;
use anyhow::{Context, Result};
use decdn_common::config::REDEEM_LANDING_SLACK_SECS;
use decdn_common::redact::{sanitize_err_chain, sanitize_error_sources};
use decdn_incentive::payment_pool::{
    PaymentPool, pack_terms, to_pool_u64, unpack_settled_lane, unpack_terms,
};
use decdn_incentive::sig_canon::is_high_s;
use decdn_incentive::{Deployment, LaneKey, LaneState, PoolId, PoolStateStore, SettlementLedger};
use futures_util::StreamExt as _;
use futures_util::future::join_all;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;

use crate::warn_throttle::WarnThrottle;
use tokio::time::Instant;
use tracing::{Instrument as _, debug, error, info, warn};

use crate::chain_events::boot_retry::BootRetry;
use crate::chain_events::timed;
use crate::handlers::client::{ClientHandler, LaneActivityClock, LaneId, RefusedDrops};
use crate::metrics::Metrics;
use crate::onchain_tx::{TxOutcome, send_and_await_receipt};
use crate::pool_view::{
    Lifecycle, POOL_REFRESH_INTERVAL, PoolProjection, PoolStatus, ReadPriority,
};
use crate::settlement_ledger::SettlementRecorder;
use decdn_incentive::payment_pool::SignerAuthorization;

/// Capacity of the redeem-hint channel. Hints are advisory (a missed hint only
/// delays a redemption until the next voucher or self-tick sweep), so a bounded
/// channel that drops on overflow is acceptable — sized for a burst of concurrent
/// lanes without backpressuring the voucher-accept path.
pub const REDEEM_HINT_CAPACITY: usize = 256;

/// How long the admit path suppresses a repeat `getPool` for a pool it just
/// found not-servable (nonexistent / `Closed`). The projection holds no read of a
/// not-servable pool, so its `snapshot` stays `None`; without this a client
/// re-sending its capability on every request would drive one `getPool` per
/// request against the same dead pool. On expiry the pool is re-checked once
/// — the window is short enough that a pool opened after a negative result still
/// becomes servable within it, long enough to collapse a request flood to ~one
/// call per pool per window.
const RESOLVE_VERDICT_TTL: Duration = Duration::from_mins(1);

/// How long the admit path suppresses a repeat `getPool` for a pool whose read
/// faulted (an RPC error or a `timed` timeout). A fault says nothing about the
/// pool, so the window is far shorter than [`RESOLVE_VERDICT_TTL`]: a live pool
/// is admitted again a few seconds after the RPC recovers. It is not zero: in an
/// outage a request inside the window refuses at once instead of waiting out a
/// read of its own. The window starts when the read ends; while a read is in
/// flight, other requests wait for the next round ([`admit_read_worker`]), so
/// an outage costs one round of reads at a time.
const RESOLVE_FAULT_TTL: Duration = Duration::from_secs(5);

/// Why a pool sits in the admit-path negative cache. The reason picks the
/// suppression window.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NegativeReason {
    /// `getPool` answered: the pool is absent or `Closed`.
    Verdict,
    /// `getPool` failed or timed out; nothing is known about the pool.
    Fault,
}

impl NegativeReason {
    /// How long an entry with this reason suppresses a repeat `getPool`.
    const fn ttl(self) -> Duration {
        match self {
            Self::Verdict => RESOLVE_VERDICT_TTL,
            Self::Fault => RESOLVE_FAULT_TTL,
        }
    }
}

/// Cap on the admit-path negative cache, bounding its memory against a flood of
/// distinct nonexistent pool ids. At the cap an insert first prunes lapsed
/// entries; if the cache is still full it skips the insert, so a flood of
/// distinct in-window negatives past the cap pays one batched read per admit
/// rather than growing the cache without limit.
const RESOLVE_NEGATIVE_CACHE_MAX: usize = 4096;

/// Cap on the admit-path signer-auth cache, bounding its memory against a flood of
/// distinct `(pool, signer)` pairs. At the cap an insert first prunes lapsed
/// reads, then evicts the oldest read, so the map never grows without bound and
/// an evicted signer pays one batched read on its next admit.
const AUTH_CACHE_MAX: usize = 4096;

/// Most calls of one kind (pools, signers or issuers) in one round of admit
/// reads ([`admit_read_worker`]), so a round sends at most three times this
/// many. It bounds what a flood of unseen keys costs the endpoint at once. The
/// calls run together, so a round lasts as long as its slowest call. On the
/// public Arbitrum Sepolia endpoint a full round of any kind takes about as
/// long as one full call, 1 s.
const ADMIT_ROUND_CALLS: usize = 4;

/// Keys of one kind in one round of admit reads.
const ADMIT_ROUND_KEYS: usize = ADMIT_ROUND_CALLS * WATERMARK_READ_BATCH_MAX;

/// How long an admit-path read waits for a round to take it
/// ([`admit_read_worker`]) before the node refuses the request. A wait that
/// runs out says this node is busy, not that the pool, signer or issuer
/// faulted, so it is not negative-cached: the next request reads again. Shorter
/// than the 10 s read timeout, so a refused request waits less than one read
/// could.
const ADMIT_CHAIN_READ_SLOT_WAIT: Duration = Duration::from_secs(5);

/// Minimum gap between `warn!` lines for a failed admit-path read. A
/// remote peer drives a read with each fresh pool id or signer, so a failing
/// endpoint would otherwise log once per call.
const ADMIT_READ_FAULT_WARN_INTERVAL: Duration = Duration::from_mins(1);

/// One `(pool, address)` read held in an admit-path cache: a signer's
/// authorization in the signer-auth cache, or an issuer's `issuerValidUntil`
/// in the issuer cache.
///
/// A registered signer's `cap`, `expiry` and `spent` grow as providers land
/// capabilities and redemptions, an unregistered signer may register on any
/// provider's next redemption, and an owner may set or revoke an issuer at
/// any time. So a read answers admission for [`POOL_REFRESH_INTERVAL`] only;
/// the settlement service re-reads every live signer at that cadence.
#[derive(Clone, Copy, Debug)]
pub(crate) struct AuthRead<T = SignerAuthorization> {
    /// What the chain answered.
    pub(crate) auth: T,
    /// When the read landed.
    at: Instant,
}

impl<T> AuthRead<T> {
    /// `auth` as a read that landed now.
    pub(crate) fn landed(auth: T) -> Self {
        Self {
            auth,
            at: Instant::now(),
        }
    }
}

/// What the signer-auth cache holds for one `(pool, signer)` at an admit.
#[derive(Debug, PartialEq, Eq)]
enum CachedAuth {
    /// A read younger than [`POOL_REFRESH_INTERVAL`].
    Fresh(SignerAuthorization),
    /// An older read: the signer's terms may have moved since.
    Lapsed,
    /// No read is held for the pair.
    Absent,
}

/// Classify a held read by its age. Pure, so the freshness rule is
/// unit-testable without a provider.
fn cached_auth(read: Option<&AuthRead>) -> CachedAuth {
    match read {
        None => CachedAuth::Absent,
        Some(read) if read.at.elapsed() < POOL_REFRESH_INTERVAL => CachedAuth::Fresh(read.auth),
        Some(_) => CachedAuth::Lapsed,
    }
}

/// Store `read` for `key`. At [`AUTH_CACHE_MAX`], prune lapsed reads first; if
/// the cache is still full, evict the oldest read. Pure, so the bound is
/// unit-testable.
pub(crate) fn remember_auth<T>(
    cache: &mut HashMap<(B256, Address), AuthRead<T>>,
    key: (B256, Address),
    read: AuthRead<T>,
) {
    if cache.len() >= AUTH_CACHE_MAX && !cache.contains_key(&key) {
        cache.retain(|_, r| r.at.elapsed() < POOL_REFRESH_INTERVAL);
        if cache.len() >= AUTH_CACHE_MAX
            && let Some(oldest) = cache.iter().min_by_key(|(_, r)| r.at).map(|(k, _)| *k)
        {
            cache.remove(&oldest);
        }
    }
    cache.insert(key, read);
}

/// Bounded receipt wait for a redemption transaction. A stuck/dropped/replaced tx
/// must not wedge a background tick. A lapse first fetches the receipt by hash,
/// which adds at most 37 s (`RESOLVE_*` in `onchain_tx`); when that finds nothing
/// it yields [`TxOutcome::Timeout`], a non-fatal outcome (the tx may still mine
/// later; the claim is at worst deferred, never double-spent, because the
/// on-chain lane watermark is monotone).
const REDEEM_RECEIPT_TIMEOUT: Duration = Duration::from_mins(3);

/// Bound on the reactive halve-and-retry when a chunk fails to send oversized
/// ([`submit_chunk`]). A default-sized chunk (300) sits far under the
/// block-gas ceiling, so a real oversize needs at most one or two halvings;
/// this caps the worst-case fan-out of a transient error mis-flagged as
/// oversize at 2^6 doomed sub-sends.
const MAX_SPLIT_DEPTH: u32 = 6;

/// Lanes per pre-redeem `getWatermarks` read ([`reconcile_onchain_watermarks`]).
/// [`plan_lanes`] plans every persisted lane owed more than it is paid, so the
/// count is bounded by nothing the redeemer controls — the per-transaction
/// voucher cap chunks the *submit*, after this read. 512 triples is ~49 KB of
/// calldata and ~32 KB of return, and under 3M gas — `test_getWatermarks_fullSizeBatch`
/// measures a batch this size and the gas snapshot tracks it, so a change that
/// makes the read too expensive shows up as a snapshot diff. That is well inside
/// the `eth_call` ceilings providers commonly set. An endpoint that rejects a
/// batch anyway surfaces as `redemption_reconcile_failures`, not as a wrong
/// answer. A plain const, not a config knob: no operator knowledge makes a
/// better choice here, and reusing the per-tx voucher cap would refragment the
/// read whenever an operator lowered it.
const WATERMARK_READ_BATCH_MAX: usize = 512;

/// Current Unix time in seconds. A broken system clock
/// (time before the epoch) yields `0`, so any capability with a non-zero expiry
/// looks live. This is benign: if the capability has actually
/// expired on-chain, the redemption simply no-ops as transient-empty at the
/// contract, which stays the authoritative backstop.
pub(crate) fn unix_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// The redeemer's sweep schedule, published for `admin_v1_earnings` (#2598):
/// when the last sweep ran and when the next is due. One shared cell, cloned
/// into the redeemer task and the admin surface. The redeemer publishes after
/// its skipped first tick, after every sweep, and after every hint; only a
/// sweep sets `swept_at`.
#[derive(Clone, Debug, Default)]
pub struct RedeemSchedule {
    inner: Arc<Mutex<ScheduleState>>,
}

#[derive(Clone, Copy, Debug, Default)]
struct ScheduleState {
    swept_at: Option<u64>,
    next_sweep_at: Option<u64>,
}

impl RedeemSchedule {
    /// When the next sweep is due, Unix seconds: the earlier of the next
    /// interval tick and the next idle wake. `None` until the redeemer has
    /// published once, which it does when its first interval starts.
    #[must_use]
    pub fn next_sweep_at(&self) -> Option<u64> {
        self.read().next_sweep_at
    }

    /// When the last sweep scanned the lanes, Unix seconds. `None` before the
    /// first sweep of this process.
    #[must_use]
    pub fn swept_at(&self) -> Option<u64> {
        self.read().swept_at
    }

    fn read(&self) -> ScheduleState {
        *self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn publish(&self, swept_at: Option<u64>, next_sweep_at: u64) {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.swept_at = swept_at.or(guard.swept_at);
        guard.next_sweep_at = Some(next_sweep_at);
    }
}

/// When the redeemer next sweeps: the earlier of its next interval tick and
/// the next idle wake, if one is scheduled.
fn next_sweep_at(next_tick_at: u64, next_wake: Option<u64>) -> u64 {
    next_wake.map_or(next_tick_at, |wake| wake.min(next_tick_at))
}

/// The claims `PaymentPool` rejected as caller error in a landed `redeemMany`
/// (`ClaimsRejected`: a bad capability or voucher signature, or a malformed
/// chain), held out of later redemptions. Each entry maps a lane to the claim
/// (`owed`) the pool rejected. A rejection is deterministic for its claim, so
/// sending the same claim again only spends gas. A lane whose claim grows past
/// the rejected one, on a later voucher, redeems again. The set lives in
/// memory, so a restart sends each rejected claim once more.
///
/// It also holds the claims a landed `redeemMany` paid nothing for and did not
/// report ([`hold_unpayable`]). A dead lane, one whose capability the pool
/// will not register, is held at `U256::MAX`, which no claim passes, until the
/// settlement service forgets the lane ([`Self::take_dead`]).
#[derive(Clone, Default)]
struct RejectedClaims(Arc<std::sync::Mutex<HashMap<LaneKey, U256>>>);

impl RejectedClaims {
    /// Hold `key`'s claim `owed` out of later redemptions.
    fn hold(&self, key: LaneKey, owed: U256) {
        self.lock().insert(key, owed);
    }

    /// Whether `key`'s claim `owed` is held out.
    fn holds(&self, key: &LaneKey, owed: U256) -> bool {
        self.lock().get(key).is_some_and(|held| owed <= *held)
    }

    /// Stop holding `key`, whose lane is gone.
    fn release(&self, key: &LaneKey) {
        self.lock().remove(key);
    }

    /// Release and return the dead lanes.
    fn take_dead(&self) -> Vec<LaneKey> {
        let mut held = self.lock();
        let dead: Vec<LaneKey> = held
            .iter()
            .filter(|(_, owed)| **owed == U256::MAX)
            .map(|(key, _)| *key)
            .collect();
        for key in &dead {
            held.remove(key);
        }
        dead
    }

    /// Drop every plan whose claim the pool already rejected, counting each
    /// into `redemption_skipped_rejected`. A plan whose claim grew past the
    /// rejected one is kept, and its entry is released.
    fn hold_out(&self, plans: Vec<PlannedLane>, metrics: &Metrics) -> Vec<PlannedLane> {
        let mut held = self.lock();
        if held.is_empty() {
            return plans;
        }
        let before = plans.len();
        let kept: Vec<PlannedLane> = plans
            .into_iter()
            .filter(|plan| match held.get(&plan.key) {
                Some(rejected) if plan.owed <= *rejected => false,
                Some(_) => {
                    held.remove(&plan.key);
                    true
                }
                None => true,
            })
            .collect();
        metrics.redemption_skipped_rejected_by(
            u64::try_from(before.saturating_sub(kept.len())).unwrap_or(u64::MAX),
        );
        kept
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<LaneKey, U256>> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// In-memory index of every lane's paid-cumulative watermark, keyed by
/// [`LaneKey`], read by the redeemer to compute `unredeemed = owed − paid`
/// (ADR 003 § `PaymentPool`), through `lane_paid`, which takes the
/// higher of this cache and the lane row. The node's own `redeemMany` receipts
/// and each pre-submit `getWatermarks` read raise the row (`record_paid`);
/// bootstrap rehydrates this cache from the rows
/// ([`PoolSettlementService::bootstrap`]) so a restart does not re-plan lanes
/// already redeemed (#2052).
///
/// A `std::sync::Mutex`: the guard is only ever held to read/insert a single
/// entry, never across an `.await`.
#[derive(Clone, Default)]
pub struct PaidWatermarks {
    inner: Arc<Mutex<HashMap<LaneKey, U256>>>,
}

impl std::fmt::Debug for PaidWatermarks {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let len = self
            .inner
            .lock()
            .map_or_else(|p| p.into_inner().len(), |m| m.len());
        f.debug_struct("PaidWatermarks")
            .field("lanes", &len)
            .finish()
    }
}

impl PaidWatermarks {
    /// Set a lane's paid cumulative in the cache.
    fn set(&self, key: LaneKey, paid: U256) {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(key, paid);
    }

    /// A lane's paid cumulative, or `U256::ZERO` if none is cached — no
    /// redemption has landed for it this run and the bootstrap rehydration
    /// found no durable watermark (a never-redeemed lane). `ZERO` is the safe
    /// over-estimate of `unredeemed`: the pre-submit `getWatermarks` read
    /// corrects it before any gas is spent.
    fn get(&self, key: &LaneKey) -> U256 {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(key)
            .copied()
            .unwrap_or(U256::ZERO)
    }

    /// Drop a closed pool's lane from the cache.
    fn forget(&self, key: &LaneKey) {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(key);
    }
}

/// Raise a lane's paid watermark on its lane row
/// (`LaneState::paid_cumulative`, monotone). The write is buffered like
/// `record`, and the periodic lane flush fsyncs it; planning reads it at once
/// ([`lane_paid`]). A refused write is logged: the next pre-submit
/// `getWatermarks` read restores the value.
fn record_paid(store: &dyn PoolStateStore, key: LaneKey, value: U256) {
    if let Err(err) = store.set_paid_cumulative(key, value) {
        warn!(
            error = %err,
            pool_id = %key.pool_id,
            signer = %key.signer,
            "failed to record a lane paid watermark"
        );
    }
}

/// A lane's paid cumulative: the higher of the boot cache and the lane row,
/// which the node's own receipts and the pre-submit `getWatermarks` read raise.
fn lane_paid(paid: &PaidWatermarks, st: &LaneState) -> U256 {
    paid.get(&st.key()).max(st.paid_cumulative)
}

/// Raise the paid watermark of every own lane a landed `redeemMany` paid, from
/// the `PoolRedeemed` logs `pool` emitted in its receipt. A log of another
/// contract or provider, or one that does not decode, is skipped. Returns the
/// lanes it paid.
fn record_receipt_paid(
    store: &dyn PoolStateStore,
    pool: Address,
    self_address: Address,
    receipt: &TransactionReceipt,
) -> HashSet<LaneKey> {
    let mut paid = HashSet::new();
    for log in receipt.logs() {
        if log.address() != pool {
            continue;
        }
        let Ok(event) = log.log_decode::<PaymentPool::PoolRedeemed>() else {
            continue;
        };
        let event = event.inner.data;
        if event.provider != self_address {
            continue;
        }
        for &entry in &event.lanes {
            let (signer, paid_cumulative) = unpack_settled_lane(entry);
            let key = LaneKey {
                pool_id: event.poolId,
                signer,
                provider: event.provider,
            };
            record_paid(store, key, paid_cumulative);
            paid.insert(key);
        }
    }
    paid
}

/// Read the `ClaimsRejected` log `pool` emitted for `self_address` in a landed
/// `redeemMany` receipt. Each rejected item counts into
/// `redemption_claims_rejected` and warns with its lane and reason. A rejected
/// capability or voucher holds its lane's submitted claim out of later
/// redemptions ([`RejectedClaims`]). An item names its lane by position in the
/// pool's batch, so `lanes` is the submitted order ([`batch_order`]). A
/// `PoolClosed` item names a whole batch and holds nothing: the pool projection
/// drops a closed pool's lanes once it reads the pool. A log of another
/// contract or provider, or one that does not decode, is skipped. Returns the
/// lanes of `lanes` the log names.
fn record_receipt_rejected(
    pool: Address,
    self_address: Address,
    receipt: &TransactionReceipt,
    lanes: &[PlannedLane],
    rejected: &RejectedClaims,
    metrics: &Metrics,
) -> HashSet<LaneKey> {
    let tx = receipt.transaction_hash;
    let mut named: HashSet<LaneKey> = HashSet::new();
    for log in receipt.logs() {
        if log.address() != pool {
            continue;
        }
        let Ok(event) = log.log_decode::<PaymentPool::ClaimsRejected>() else {
            continue;
        };
        let event = event.inner.data;
        if event.provider != self_address {
            continue;
        }
        metrics.redemption_claims_rejected_by(u64::try_from(event.items.len()).unwrap_or(u64::MAX));
        for item in &event.items {
            let pool_id = item.poolId;
            let mut in_pool = lanes.iter().filter(|lane| lane.pool_id == pool_id);
            let reason = reject_reason_label(item.reason);
            if matches!(item.reason, PaymentPool::RejectReason::PoolClosed) {
                named.extend(in_pool.map(|lane| lane.key));
                warn!(%pool_id, reason, %tx, "redeemMany rejected a closed pool's lanes; the pool projection drops them once it reads the pool");
                continue;
            }
            let index = usize::try_from(item.index).unwrap_or(usize::MAX);
            let Some(lane) = in_pool.nth(index) else {
                warn!(%pool_id, index, reason, %tx, "redeemMany rejected a claim at a position this node did not send");
                continue;
            };
            rejected.hold(lane.key, lane.owed);
            named.insert(lane.key);
            warn!(%pool_id, lane_signer = %lane.key.signer, reason, %tx, "redeemMany rejected a claim; holding the lane's claim out until a later voucher raises it");
        }
    }
    named
}

/// The `ClaimsRejected` reason as a log field value.
const fn reject_reason_label(reason: PaymentPool::RejectReason) -> &'static str {
    match reason {
        PaymentPool::RejectReason::PoolClosed => "pool_closed",
        PaymentPool::RejectReason::InvalidCapabilitySignature => "invalid_capability_signature",
        PaymentPool::RejectReason::InvalidVoucherSignature => "invalid_voucher_signature",
        PaymentPool::RejectReason::__Invalid => "unknown",
    }
}

/// Seller-side `PaymentPool` settlement service. Generic over the alloy
/// [`Provider`] (a wallet-filled provider is required for the `redeem` /
/// `redeemMany` write path). Cheap to construct; owns its background tasks.
pub struct PoolSettlementService<P: Provider + Clone + 'static> {
    contract: PaymentPool::PaymentPoolInstance<P>,
    /// A sender on the redeemer's hint channel, held so the channel stays open
    /// while the service lives.
    _redeem_tx: mpsc::Sender<LaneKey>,
    store: Arc<dyn PoolStateStore>,
    paid: PaidWatermarks,
    self_address: Address,
    floors: RedeemFloors,
    redeem_max_vouchers_per_tx: usize,
    metrics: Arc<Metrics>,
    pool_view: PoolProjection,
    /// Writes the settlement ledger row for every `redeemMany` that lands
    /// (#2598); shared with the redeemer task.
    recorder: SettlementRecorder,
    /// The claims the pool rejected, held out of later redemptions; shared
    /// with the redeemer task.
    rejected: RejectedClaims,
    /// The redeemer's published sweep schedule, read by `admin_v1_earnings`.
    schedule: RedeemSchedule,
    /// The redemption task handle. Held so shutdown can abort+await it before a
    /// final redeem sweep. `take()`n by [`Self::quiesce_redeemer`]; the [`Drop`]
    /// impl aborts whatever remains. A `std::sync::Mutex` (not `tokio`): the guard
    /// is only ever held to `take()` the handle, never across an `.await`.
    redeemer: std::sync::Mutex<Option<JoinHandle<()>>>,
    /// The live-pool refresh task ([`pool_refresh_loop`]), aborted on shutdown
    /// or drop.
    refresher: JoinHandle<()>,
}

/// Startup self-check: a cheap immutable view confirms the configured address
/// actually hosts the `PaymentPool` contract. Transient errors retry on
/// `boot`'s budget; no contract at the address decodes as `ZeroData`, which is
/// permanent and fails at once.
async fn usdc_self_check<P: Provider + Clone>(
    contract: &PaymentPool::PaymentPoolInstance<P>,
    boot: &BootRetry,
) -> Result<Address> {
    let payment_pool_addr = *contract.address();
    boot.run("PaymentPool.usdc() self-check", || async {
        timed(None, "PaymentPool.usdc()", contract.usdc().call())
            .await
            .with_context(|| format!("PaymentPool.usdc() self-check at {payment_pool_addr}"))
    })
    .await
}

impl<P: Provider + Clone + 'static> PoolSettlementService<P> {
    /// Bootstrap the service: self-check the contract, recover the receipts of
    /// `redeemMany`s sent before a crash, forget the lanes of pools closed while
    /// the node was down, and spawn the redemption and live-pool refresh tasks.
    ///
    /// # Errors
    ///
    /// Returns an error if the `usdc()` self-check fails deterministically — a
    /// bad payment pool address is fatal at bring-up — or if `boot`'s budget
    /// runs out on transient RPC failures.
    #[allow(clippy::too_many_arguments)]
    pub async fn bootstrap(
        provider: P,
        deployment: Deployment,
        self_address: Address,
        store: Arc<dyn PoolStateStore>,
        ledger: Arc<dyn SettlementLedger>,
        handler: Arc<ClientHandler>,
        floors: RedeemFloors,
        redeem_max_vouchers_per_tx: usize,
        redeem_interval: Duration,
        metrics: Arc<Metrics>,
        boot: &BootRetry,
        view: Arc<ResolvingPoolView<P>>,
        redeem_tx: mpsc::Sender<LaneKey>,
        redeem_rx: mpsc::Receiver<LaneKey>,
        operator_bps: u16,
    ) -> Result<Self> {
        let payment_pool_addr = deployment.payment_pool;
        let contract = PaymentPool::new(payment_pool_addr, provider);
        let schedule = RedeemSchedule::default();
        let pool_view = view.projection().clone();

        let usdc_token = usdc_self_check(&contract, boot).await?;
        // It reads the operator's income as the pool's `usdc()` transfer to it.
        let recorder = SettlementRecorder::new(
            ledger,
            self_address,
            crate::settlement_ledger::LedgerSource {
                deployment,
                usdc: usdc_token,
                operator_bps,
            },
            Arc::clone(&metrics),
        );
        info!(
            %payment_pool_addr,
            %usdc_token,
            %self_address,
            "PaymentPool settlement service bootstrap complete"
        );

        // Rehydrate the cache from the durable lane records BEFORE the redeemer
        // starts, so a restart does not re-plan lanes already redeemed (#2052).
        let paid = rehydrate_paid_watermarks(store.as_ref(), self_address);

        // A `redeemMany` sent before a crash or a timed-out wait still owes
        // its ledger row and its paid watermarks.
        recorder.recover_sent(contract.provider()).await;

        // Forget the lanes of every pool an owner reclaimed while the node was
        // down; a lane on a pool it holds no fresh read of is read here once.
        let rejected = RejectedClaims::default();
        let closed = ClosedPools {
            deployment,
            self_address,
            handler: Arc::clone(&handler),
            store: Arc::clone(&store),
            paid: paid.clone(),
            rejected: rejected.clone(),
            metrics: Arc::clone(&metrics),
        };
        if let Some(states) = load_lanes(store.as_ref()) {
            let pools: Vec<PoolId> = states
                .iter()
                .filter(|st| st.provider == self_address)
                .map(|st| st.pool_id)
                .collect::<HashSet<_>>()
                .into_iter()
                .collect();
            let _faulted = read_pools(&contract, &pools, &pool_view).await;
            closed.drain(&pool_view).await;
        }

        let activity = LaneActivity {
            clock: handler.lane_activity_clock(),
            deployment,
            idle_secs: idle_secs(redeem_interval.as_secs()),
        };
        let refresher = tokio::spawn(pool_refresh_loop(
            view,
            Arc::clone(&handler),
            deployment,
            closed,
        ));

        let redeemer = tokio::spawn(redeemer_loop(
            contract.clone(),
            Arc::clone(&store),
            paid.clone(),
            self_address,
            floors,
            redeem_max_vouchers_per_tx,
            redeem_interval,
            activity,
            redeem_rx,
            Arc::clone(&metrics),
            pool_view.clone(),
            recorder.clone(),
            rejected.clone(),
            schedule.clone(),
            DustCap {
                handler: Arc::downgrade(&handler),
                keep: MAX_DUST_LANES,
            },
        ));

        Ok(Self {
            contract,
            _redeem_tx: redeem_tx,
            store,
            paid,
            self_address,
            floors,
            redeem_max_vouchers_per_tx,
            metrics,
            pool_view,
            recorder,
            rejected,
            schedule,
            redeemer: std::sync::Mutex::new(Some(redeemer)),
            refresher,
        })
    }

    /// The redeemer's sweep schedule, for `admin_v1_earnings`'s "next sweep
    /// in" figure (#2598). A clone of the cell the redeemer publishes into.
    #[must_use]
    pub fn redeem_schedule(&self) -> RedeemSchedule {
        self.schedule.clone()
    }

    /// Graceful shutdown: stop the pool refresh, quiesce the redeemer, and run
    /// one final best-effort redeem sweep bounded by `deadline` so a lane whose
    /// chunk has cleared the floor is not left un-redeemed across the stop. A
    /// pool is owner-closed only, so there is nothing to close here — only
    /// redeem.
    pub async fn shutdown(&self, deadline: Duration) {
        self.refresher.abort();
        self.quiesce_redeemer().await;
        if tokio::time::timeout(deadline, self.final_redeem_sweep())
            .await
            .is_err()
        {
            warn!(
                deadline_secs = deadline.as_secs(),
                "shutdown redeem deadline elapsed; some lanes left un-redeemed (redeem later)"
            );
        }
    }

    /// One last pass of `redeemMany` chunks over every lane whose chunk clears the
    /// floor, so shutdown secures earnings the next boot would otherwise wait a
    /// hint/sweep to collect. The node serves nothing after it, so every lane
    /// is idle and redeems on the idle floor.
    async fn final_redeem_sweep(&self) {
        // Shutdown redeems regardless of a flush failure (`strict_flush` false):
        // forfeiting the claim across the stop is worse than a bounded re-serve
        // risk. It still applies the redemption floors, so sub-floor dust
        // stays unredeemed across the stop.
        let Some(states) = load_lanes(self.store.as_ref()) else {
            return;
        };
        // No later sweep follows and no lane is parked, so the chain-fault flag
        // has no use here.
        let _chain_fault = redeem_sweep(
            &self.contract,
            &self.store,
            states,
            &self.paid,
            self.self_address,
            self.floors,
            self.redeem_max_vouchers_per_tx,
            &|_| true,
            false,
            &self.metrics,
            &self.pool_view,
            &self.recorder,
            &self.rejected,
        )
        .await;
    }

    /// Abort and await the redemption task so it issues no *further* `redeem` into
    /// the shutdown sweep. Idempotent: once the handle is taken, later calls — and
    /// the [`Drop`] safety net — find `None` and no-op.
    async fn quiesce_redeemer(&self) {
        let handle = self
            .redeemer
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        if let Some(handle) = handle {
            handle.abort();
            let _ = handle.await;
        }
    }
}

impl<P: Provider + Clone + 'static> std::fmt::Debug for PoolSettlementService<P> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PoolSettlementService")
            .field("address", self.contract.address())
            .finish_non_exhaustive()
    }
}

impl<P: Provider + Clone + 'static> Drop for PoolSettlementService<P> {
    fn drop(&mut self) {
        self.refresher.abort();
        if let Some(handle) = self
            .redeemer
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
        {
            handle.abort();
        }
    }
}

/// Fold a stored voucher or capability signature (`r‖s‖v`, 65 bytes) into the
/// EIP-2098 compact pair `(r, vs)` the contract's `LaneVoucher` and
/// `CapabilityReg` carry: `vs` is `s` with the recovery bit in its top bit.
/// Halving the signature is what makes both static ABI structs, with no
/// offset, length or padding words in their calldata.
///
/// # Errors
///
/// Errors on a signature that is not 65 bytes, on a malformed `r`/`s`/`v`, or
/// on a non-canonical high-`s` signature.
///
/// The canonicality check is [`is_high_s`], not "is the top bit of `s` free".
/// Those are not the same test: `secp256k1n / 2` sits below `2^255`, so about
/// `2^128` values have a clear top bit and are still high-`s`. Compaction would
/// happily fold the recovery bit into such a signature and the contract's
/// `ECDSA.tryRecover` would then reject it as `InvalidVoucherSignature` or
/// `InvalidCapabilitySignature`, so the lane would spend gas on every sweep
/// and never pay. The node's voucher-accept path and the capability intake
/// already refuse high-`s` (#836), so this is the second gate on a value that
/// should never have been stored; a lane it rejects is dropped from the batch
/// before it spends gas.
fn compact_signature(sig: &[u8]) -> Result<(B256, B256)> {
    let raw: [u8; 65] = sig
        .try_into()
        .map_err(|_| anyhow::anyhow!("signature is not 65 bytes (r‖s‖v)"))?;
    let parsed = Signature::from_raw(&raw).context("signature is malformed")?;
    if is_high_s(&parsed) {
        anyhow::bail!("signature is non-canonical (high `s`) and the pool would reject it");
    }

    let r = B256::from(parsed.r().to_be_bytes::<32>());
    let mut vs = parsed.s().to_be_bytes::<32>();
    // Canonical `s` is at most `n / 2`, which is below `2^255`, so the top bit
    // is free for the recovery bit. The `is_high_s` gate above is what
    // guarantees that.
    let Some(top) = vs.first_mut() else {
        anyhow::bail!("signature `s` is empty");
    };
    *top |= u8::from(parsed.v()) << 7;

    Ok((r, B256::from(vs)))
}

/// How many pre-redeem and refresh `getPoolsByIds` calls run at once.
const POOL_READ_CONCURRENCY: usize = 8;

/// Bound on each pre-redeem and refresh `getPoolsByIds` call. A hung endpoint
/// costs one wave of calls, whose first fault stops the reads.
const POOL_READ_TIMEOUT: Duration = Duration::from_secs(3);

/// The lanes of a pool a read found `Closed` (the owner reclaimed it), the dead
/// lanes ([`RejectedClaims`]), and the handler state that tracks them.
/// Forgetting them keeps the lane store from growing with every pool this node
/// ever served.
struct ClosedPools {
    deployment: Deployment,
    self_address: Address,
    handler: Arc<ClientHandler>,
    store: Arc<dyn PoolStateStore>,
    paid: PaidWatermarks,
    rejected: RejectedClaims,
    metrics: Arc<Metrics>,
}

impl ClosedPools {
    /// Forget every lane of `pool_id` this node provides — the pool is
    /// `Closed`, so no further voucher can be redeemed against it.
    #[allow(clippy::cognitive_complexity)]
    async fn forget(&self, pool_id: PoolId) {
        let states = match self.store.load_all() {
            Ok(s) => s,
            Err(err) => {
                warn!(error = %err, %pool_id, "closed-pool cleanup: failed to load lane state");
                return;
            }
        };
        for st in states {
            if st.pool_id != pool_id || st.provider != self.self_address {
                continue;
            }
            self.forget_lane(st.key(), "pool closed").await;
        }
    }

    /// Forget the lane `key`: no further voucher on it can be redeemed, for the
    /// reason `cause` names in the log. Returns whether the lane is gone.
    async fn forget_lane(&self, key: LaneKey, cause: &'static str) -> bool {
        let lane = LaneId {
            deployment: self.deployment,
            key,
        };
        if let Err(err) = self.handler.forget_lane(lane).await {
            warn!(error = %err, pool_id = %key.pool_id, signer = %key.signer, cause, "failed to forget an unredeemable lane");
            return false;
        }
        self.paid.forget(&key);
        info!(pool_id = %key.pool_id, signer = %key.signer, cause, "lane unredeemable; dropped tracked lane");
        true
    }

    /// Forget the lanes of every pool a read found `Closed` since the last
    /// call, and every lane the redeemer found dead
    /// ([`RejectedClaims::take_dead`]).
    async fn drain(&self, projection: &PoolProjection) {
        for pool_id in projection.take_closed() {
            self.forget(pool_id).await;
        }
        for key in self.rejected.take_dead() {
            if self.forget_lane(key, "capability not registrable").await {
                self.metrics.lane_dropped_dead();
            }
        }
    }
}

/// A [`PoolView`](crate::pool_view::PoolView) that confirms a pool on-chain
/// before a serve is admitted.
///
/// [`status`](crate::pool_view::PoolView::status) answers from a `getPool` read
/// younger than [`POOL_REFRESH_INTERVAL`] and otherwise reads the pool once at
/// admission — a read the admission path tolerates (it may block) — holds a
/// servable pool's read in the projection, and refuses an absent, closed, or
/// faulted pool. Every admit-path chain read (`getPoolsByIds`, the signer's
/// `getAuthorizations`, the issuer's `getIssuers` and an unrecorded lane's
/// `getWatermarks`) runs under
/// `chain_events::timed`'s default bound, so a hung read times out and takes the
/// fault path instead of stalling admission.
/// The settlement service re-reads every pool and signer with a live lane each
/// [`POOL_REFRESH_INTERVAL`] ([`Self::refresh_live`]).
///
/// The mid-stream re-check calls [`cached_status`](crate::pool_view::PoolView::cached_status), which reads the
/// projection ONLY and never blocks on a `getPool` — a chain read at a voucher
/// boundary would stall delivery. A pool the projection no longer holds has
/// closed, so the re-check stops the stream.
///
/// A short-TTL negative cache suppresses a repeat `getPool` for a pool just
/// found not-servable (`RESOLVE_VERDICT_TTL`) or whose read faulted (the far
/// shorter `RESOLVE_FAULT_TTL`), so a client re-requesting the same dead pool
/// every request cannot drive one `getPool` per request, and one failed read does
/// not refuse a live pool for the full verdict window.
///
/// The signer confirm reads a `(pool, signer)` once and keeps the answer for
/// [`POOL_REFRESH_INTERVAL`] (see `AuthRead`).
///
/// Every admit read, of any kind, goes to one `admit_read_worker`, which
/// has one round of calls in flight at a time. The misses that arrive while a
/// round runs gather into the next one, so a flood of unseen pools, signers or
/// issuers costs one call per `WATERMARK_READ_BATCH_MAX` keys, not one call per
/// key. A round holds a bounded number of keys and takes the reads of paying
/// clients first ([`ReadPriority`]), so such a read waits for at most the round
/// in flight, unless paying clients alone fill the next one. A request that no round takes within
/// `ADMIT_CHAIN_READ_SLOT_WAIT` is refused and nothing is cached.
pub struct ResolvingPoolView<P: Provider + Clone> {
    /// The wallet/RPC-backed `PaymentPool` binding for the live refresh.
    contract: PaymentPool::PaymentPoolInstance<P>,
    /// The queue of the admit-read worker, which owns its own binding.
    admit_reads: mpsc::UnboundedSender<AdmitRead>,
    /// The held pool and signer reads this view answers from and writes. Shared
    /// with the redeemer. [`cached_auth`] decides whether a signer read still
    /// answers an admission.
    projection: PoolProjection,
    /// Pool id → (why, when) for pools recently found not-servable or whose read
    /// faulted. The reason picks the entry's window ([`NegativeReason::ttl`]).
    /// The guard is held only to read/insert one entry, never across the
    /// `getPool` await.
    negative: Mutex<HashMap<B256, (NegativeReason, Instant)>>,
    /// `(pool_id, issuer)` → the last `issuerValidUntil` read of that pair,
    /// for capability intake. Bounded like the signer reads, so a flood of
    /// capabilities signed by random keys costs one batched read per batch
    /// and a bounded map.
    issuer_cache: Mutex<HashMap<(B256, Address), AuthRead<u64>>>,
    /// Counts each signer confirm by what the cache held for it.
    metrics: Arc<Metrics>,
}

impl<P: Provider + Clone> std::fmt::Debug for ResolvingPoolView<P> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResolvingPoolView")
            .field("address", self.contract.address())
            .field("projection", &self.projection)
            .finish_non_exhaustive()
    }
}

impl<P: Provider + Clone + 'static> ResolvingPoolView<P> {
    /// Wrap `projection` with admit-path pool, signer and issuer reads against
    /// `contract`, and spawn their `admit_read_worker`. The worker ends
    /// when the view drops.
    #[must_use]
    pub fn new(
        contract: PaymentPool::PaymentPoolInstance<P>,
        projection: PoolProjection,
        metrics: Arc<Metrics>,
    ) -> Self {
        let (admit_reads, queue) = mpsc::unbounded_channel();
        tokio::spawn(admit_read_worker(contract.clone(), queue));
        Self {
            contract,
            admit_reads,
            projection,
            negative: Mutex::new(HashMap::new()),
            issuer_cache: Mutex::new(HashMap::new()),
            metrics,
        }
    }
}

impl<P: Provider + Clone> ResolvingPoolView<P> {
    /// Queue `key` for an admit round and wait for its answer. A request
    /// that no round takes within [`ADMIT_CHAIN_READ_SLOT_WAIT`] is
    /// [`AdmitAnswer::Busy`] and counts on `serve_admit_read_slot_timeouts`,
    /// so an operator can tell a busy node from pools that fail to resolve.
    async fn admit_read<K, V>(
        &self,
        key: K,
        priority: ReadPriority,
        wrap: fn(AdmitRequest<K, V>) -> AdmitRead,
    ) -> AdmitAnswer<V> {
        let (started, taken) = oneshot::channel();
        let (answer, read) = oneshot::channel();
        let queued = self.admit_reads.send(wrap(AdmitRequest {
            key,
            priority,
            started,
            answer,
        }));
        if queued.is_err() {
            return AdmitAnswer::Fault;
        }
        match tokio::time::timeout(ADMIT_CHAIN_READ_SLOT_WAIT, taken).await {
            Ok(Ok(())) => {}
            Ok(Err(_)) => return AdmitAnswer::Fault,
            Err(_) => {
                self.metrics.serve_admit_read_slot_timeout();
                return AdmitAnswer::Busy;
            }
        }
        read.await.map_or(AdmitAnswer::Fault, AdmitAnswer::Read)
    }

    /// The held `getPool` reads this view answers from.
    #[must_use]
    pub const fn projection(&self) -> &PoolProjection {
        &self.projection
    }

    /// What the held signer reads say of `(pool_id, signer)` now.
    fn lookup_auth(&self, pool_id: B256, signer: Address) -> CachedAuth {
        cached_auth(self.projection.signers().get(&(pool_id, signer)))
    }
}

impl<P: Provider + Clone + 'static> ResolvingPoolView<P> {
    /// Re-read every pool and signer with a live lane
    /// (ADR 003 § Pool solvency and the refundable floor `M`): one `getPoolsByIds` call for each batch of live pools and one
    /// `getAuthorizations` call for each batch of live `(pool, signer)` pairs. A pool found `Closed` is dropped and
    /// queued for lane cleanup; an absent one is dropped. Then drop the old
    /// reads of every pool with no live lane. A failed read keeps the held one,
    /// which the mid-stream re-check keeps reading.
    pub async fn refresh_live(&self, live: &HashMap<PoolId, HashSet<Address>>) {
        let pools: Vec<PoolId> = live.keys().copied().collect();
        let _faulted = read_pools(&self.contract, &pools, &self.projection).await;
        let pairs: Vec<(PoolId, Address)> = live
            .iter()
            .flat_map(|(pool, signers)| signers.iter().map(move |signer| (*pool, *signer)))
            .collect();
        for chunk in pairs.chunks(WATERMARK_READ_BATCH_MAX) {
            let pool_ids = chunk.iter().map(|(pool, _)| *pool).collect();
            let signers = chunk.iter().map(|(_, signer)| *signer).collect();
            let call = self.contract.getAuthorizations(pool_ids, signers);
            match timed(None, "refresh getAuthorizations", call.call()).await {
                Ok(auths) => {
                    for ((pool, signer), auth) in chunk.iter().zip(&auths) {
                        self.projection.hold_auth(
                            *pool,
                            *signer,
                            SignerAuthorization::from_onchain(auth),
                        );
                    }
                }
                Err(err) => {
                    warn!(
                        error = %sanitize_err_chain(&err),
                        signers = chunk.len(),
                        "live signer refresh failed; keeping the held reads"
                    );
                    break;
                }
            }
        }
        self.projection.prune_idle(&live.keys().copied().collect());
    }
}

impl<P: Provider + Clone> ResolvingPoolView<P> {
    /// Read `pool_id` on-chain in an admit round and record the result:
    /// hold a servable pool's read in the projection
    /// ([`PoolProjection::record_read`]), or negative-cache an absent /
    /// `Closed` pool as a [`NegativeReason::Verdict`] and a failed read as a
    /// [`NegativeReason::Fault`]. A request that no round takes in time caches
    /// nothing and answers `None`.
    async fn resolve(&self, pool_id: B256, priority: ReadPriority) -> Option<PoolStatus> {
        let pool = match self.admit_read(pool_id, priority, AdmitRead::Pool).await {
            AdmitAnswer::Read(pool) => pool,
            AdmitAnswer::Fault => {
                remember_negative(&mut self.negative_cache(), pool_id, NegativeReason::Fault);
                return None;
            }
            AdmitAnswer::Busy => {
                debug!(%pool_id, "admit pool read: no round took it in time; refusing uncached");
                return None;
            }
        };
        let Some(status) = status_of(&pool) else {
            self.record_unservable(pool_id, &pool);
            return None;
        };
        self.projection.record_read(pool_id, status);
        // The pool resolved: drop its lapsed negative entry. The projection
        // answers for it from here on.
        self.negative_cache().remove(&pool_id);
        Some(status)
    }
}

impl<P: Provider + Clone> ResolvingPoolView<P> {
    /// The negative cache, recovered from a poisoned lock.
    fn negative_cache(
        &self,
    ) -> std::sync::MutexGuard<'_, HashMap<B256, (NegativeReason, Instant)>> {
        self.negative
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Record an admit read that found the pool absent or closed: queue a
    /// `Closed` pool for lane cleanup, drop any other from the projection, and
    /// negative-cache the verdict.
    fn record_unservable(&self, pool_id: B256, pool: &PaymentPool::Pool) {
        debug!(%pool_id, "admit getPool: pool absent or closed; refusing");
        if matches!(pool.status, PaymentPool::Status::Closed) {
            self.projection.mark_closed(pool_id);
        } else {
            self.projection.forget(pool_id);
        }
        remember_negative(&mut self.negative_cache(), pool_id, NegativeReason::Verdict);
    }
}

#[async_trait::async_trait]
impl<P: Provider + Clone + 'static> crate::pool_view::PoolView for ResolvingPoolView<P> {
    async fn status(&self, pool_id: B256, priority: ReadPriority) -> Option<PoolStatus> {
        // Fast path: a read younger than the refresh interval — no chain call.
        if let Some(status) = self.projection.fresh(pool_id) {
            return Some(status);
        }
        // A pool recently found not-servable, or whose read faulted, is
        // suppressed for its reason's window, so a re-request flood cannot
        // storm the chain.
        if let Some(reason) = negative_cache_hit(&self.negative_cache(), pool_id) {
            debug!(
                %pool_id,
                ?reason,
                "admit pool read suppressed by the negative cache; refusing"
            );
            return None;
        }
        self.resolve(pool_id, priority).await
    }

    async fn cached_status(&self, pool_id: B256) -> Option<PoolStatus> {
        // MUST NOT block: read the projection only, never a `getPool`.
        self.projection.snapshot(pool_id)
    }

    async fn signer_spent_cached(&self, pool_id: B256, signer: Address) -> Option<u64> {
        // The mid-stream signer cap-headroom re-check: the held read, whatever
        // its age, never a fresh `getAuthorization`. The settlement service
        // re-reads every live signer each refresh interval, so the drain at
        // other nodes reaches this number within one interval.
        match self.projection.held_auth(pool_id, signer) {
            Some(SignerAuthorization::Registered { spent, .. }) => Some(spent),
            _ => Some(0),
        }
    }

    async fn signer_authorization(
        &self,
        pool_id: B256,
        signer: Address,
        priority: ReadPriority,
    ) -> Option<SignerAuthorization> {
        match self.lookup_auth(pool_id, signer) {
            CachedAuth::Fresh(auth) => {
                self.metrics.serve_signer_auth_cached();
                return Some(auth);
            }
            CachedAuth::Absent => self.metrics.serve_signer_auth_first_read(),
            CachedAuth::Lapsed => self.metrics.serve_signer_auth_reread(),
        }
        // A fault or a busy refusal caches nothing and answers `None`, which
        // refuses the signer as unconfirmed.
        match self
            .admit_read((pool_id, signer), priority, AdmitRead::Signer)
            .await
        {
            AdmitAnswer::Read(auth) => {
                self.projection.hold_auth(pool_id, signer, auth);
                Some(auth)
            }
            AdmitAnswer::Fault | AdmitAnswer::Busy => None,
        }
    }

    async fn issuer_valid_until(
        &self,
        pool_id: B256,
        issuer: Address,
        priority: ReadPriority,
    ) -> Option<u64> {
        let key = (pool_id, issuer);
        let held = self
            .issuer_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&key)
            .filter(|read| read.at.elapsed() < POOL_REFRESH_INTERVAL)
            .map(|read| read.auth);
        if held.is_some() {
            return held;
        }
        // A fault or a busy refusal caches nothing and answers `None`, which
        // drops the capability.
        match self.admit_read(key, priority, AdmitRead::Issuer).await {
            AdmitAnswer::Read(valid_until) => {
                remember_auth(
                    &mut self
                        .issuer_cache
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner),
                    key,
                    AuthRead {
                        auth: valid_until,
                        at: Instant::now(),
                    },
                );
                Some(valid_until)
            }
            AdmitAnswer::Fault | AdmitAnswer::Busy => None,
        }
    }

    async fn lane_paid(&self, lane: LaneKey, priority: ReadPriority) -> Option<u64> {
        // A fault or a busy refusal answers `None`, which refuses the lane as
        // unconfirmed.
        match self.admit_read(lane, priority, AdmitRead::Paid).await {
            AdmitAnswer::Read(paid) => Some(paid),
            AdmitAnswer::Fault | AdmitAnswer::Busy => None,
        }
    }
}

/// Why `pool_id` is suppressed, when its negative-cache entry is still inside its
/// reason's window — the admit path then skips the `getPool`. `None` for an
/// absent or lapsed entry. Provider-free, so the TTL gate is unit-testable.
fn negative_cache_hit(
    cache: &HashMap<B256, (NegativeReason, Instant)>,
    pool_id: B256,
) -> Option<NegativeReason> {
    cache
        .get(&pool_id)
        .filter(|(reason, at)| at.elapsed() < reason.ttl())
        .map(|(reason, _)| *reason)
}

/// Remember `pool_id` as recently not-servable or faulted, per `reason`. At the
/// cache cap, prune lapsed entries first; if the cache is still full, skip the
/// insert, so a flood of distinct ids cannot grow the map past
/// [`RESOLVE_NEGATIVE_CACHE_MAX`]. Provider-free, so the cap-prune is
/// unit-testable.
fn remember_negative(
    cache: &mut HashMap<B256, (NegativeReason, Instant)>,
    pool_id: B256,
    reason: NegativeReason,
) {
    if cache.len() >= RESOLVE_NEGATIVE_CACHE_MAX {
        cache.retain(|_, (reason, at)| at.elapsed() < reason.ttl());
    }
    if cache.len() < RESOLVE_NEGATIVE_CACHE_MAX || cache.contains_key(&pool_id) {
        cache.insert(pool_id, (reason, Instant::now()));
    }
}

/// One admission miss queued for the [`admit_read_worker`].
struct AdmitRequest<K, V> {
    /// The pool id, `(pool, signer)`, `(pool, issuer)` or lane to read.
    key: K,
    /// Which of the two queues the request waits in.
    priority: ReadPriority,
    /// Fires when a round takes the request. A request whose waiter has gone
    /// is dropped unread.
    started: oneshot::Sender<()>,
    /// Carries the read's answer. A fault drops it unanswered.
    answer: oneshot::Sender<V>,
}

/// An admit read of any kind.
enum AdmitRead {
    /// A pool, read with `getPoolsByIds`.
    Pool(AdmitRequest<B256, PaymentPool::Pool>),
    /// A signer, read with `getAuthorizations`.
    Signer(AdmitRequest<(B256, Address), SignerAuthorization>),
    /// A capability issuer, read with `getIssuers`.
    Issuer(AdmitRequest<(B256, Address), u64>),
    /// What the chain paid on a lane, read with `getWatermarks`.
    Paid(AdmitRequest<LaneKey, u64>),
}

/// What an admit read answers its waiter.
enum AdmitAnswer<V> {
    /// The chain's answer.
    Read(V),
    /// The read failed or timed out.
    Fault,
    /// No round took the request within [`ADMIT_CHAIN_READ_SLOT_WAIT`].
    Busy,
}

/// The keys of one call, each with the requests that wait on it.
type AdmitChunk<K, V> = Vec<(K, Vec<oneshot::Sender<V>>)>;

/// The queued admit reads of one kind, oldest first within each priority.
///
/// It has no cap of its own: a waiter gives up after
/// [`ADMIT_CHAIN_READ_SLOT_WAIT`], and a round drops the requests of gone
/// waiters on its way to a live one.
struct AdmitQueue<K, V> {
    /// [`ReadPriority::Paying`] requests.
    paying: VecDeque<AdmitRequest<K, V>>,
    /// [`ReadPriority::Other`] requests.
    other: VecDeque<AdmitRequest<K, V>>,
}

impl<K: Copy + Eq + Hash, V> AdmitQueue<K, V> {
    const fn new() -> Self {
        Self {
            paying: VecDeque::new(),
            other: VecDeque::new(),
        }
    }

    fn is_empty(&self) -> bool {
        self.paying.is_empty() && self.other.is_empty()
    }

    fn push(&mut self, request: AdmitRequest<K, V>) {
        match request.priority {
            ReadPriority::Paying => self.paying.push_back(request),
            ReadPriority::Other => self.other.push_back(request),
        }
    }

    /// Take the next round: at most [`ADMIT_ROUND_KEYS`] keys, those of paying
    /// clients first, split into one chunk per call. Each key goes out once,
    /// however many requests wait on it. Tells each taken request that its
    /// round started.
    fn take_round(&mut self) -> Vec<AdmitChunk<K, V>> {
        let mut keys: Vec<K> = Vec::new();
        let mut waiters: HashMap<K, Vec<oneshot::Sender<V>>> = HashMap::new();
        for queue in [&mut self.paying, &mut self.other] {
            while let Some(request) = queue.pop_front() {
                if request.started.is_closed() {
                    continue;
                }
                let unread = !waiters.contains_key(&request.key);
                if unread && keys.len() >= ADMIT_ROUND_KEYS {
                    queue.push_front(request);
                    break;
                }
                if request.started.send(()).is_err() {
                    continue;
                }
                if unread {
                    keys.push(request.key);
                }
                waiters.entry(request.key).or_default().push(request.answer);
            }
        }
        keys.chunks(WATERMARK_READ_BATCH_MAX)
            .map(|chunk| {
                chunk
                    .iter()
                    .map(|key| (*key, waiters.remove(key).unwrap_or_default()))
                    .collect()
            })
            .collect()
    }
}

/// A failed call of an admit round.
struct AdmitFault {
    /// How many keys the call carried. Their waiters take the fault path.
    keys: usize,
    /// Why it failed.
    err: anyhow::Error,
}

/// Hand each key of `chunk` its answer from `read`, which is in the order of
/// `chunk`. A failed read, or one with more or fewer answers than keys, answers
/// no waiter: the order of such an answer says nothing about which key each
/// entry is for.
fn settle_chunk<K, V: Clone>(
    what: &str,
    chunk: AdmitChunk<K, V>,
    read: Result<Vec<V>>,
) -> Result<(), AdmitFault> {
    let keys = chunk.len();
    let answers = read
        .and_then(|answers| {
            anyhow::ensure!(
                answers.len() == keys,
                "{what} returned {} answers for {keys} keys",
                answers.len()
            );
            Ok(answers)
        })
        .map_err(|err| AdmitFault { keys, err })?;
    for ((_, waiters), answer) in chunk.into_iter().zip(answers) {
        for waiter in waiters {
            let _gone = waiter.send(answer.clone());
        }
    }
    Ok(())
}

/// Log one line for the failed calls of a round, if it has any. Each kind's
/// count is the keys of its failed calls.
fn warn_round_faults(
    warn: &WarnThrottle,
    pools: &[Result<(), AdmitFault>],
    signers: &[Result<(), AdmitFault>],
    issuers: &[Result<(), AdmitFault>],
    lanes: &[Result<(), AdmitFault>],
) {
    let kinds = [pools, signers, issuers, lanes];
    let mut faults = kinds
        .iter()
        .flat_map(|calls| calls.iter())
        .filter_map(|call| call.as_ref().err());
    let Some(first) = faults.next() else {
        return;
    };
    let failed_calls = 1 + faults.count();
    let Some(suppressed_rounds) = warn.admit() else {
        return;
    };
    let refused = |calls: &[Result<(), AdmitFault>]| -> usize {
        calls
            .iter()
            .filter_map(|call| call.as_ref().err())
            .map(|fault| fault.keys)
            .sum()
    };
    warn!(
        error = %sanitize_err_chain(&first.err),
        failed_calls,
        calls = kinds.iter().map(|calls| calls.len()).sum::<usize>(),
        pools = refused(pools),
        signers = refused(signers),
        issuers = refused(issuers),
        lanes = refused(lanes),
        pools_suppressed_for = ?RESOLVE_FAULT_TTL,
        suppressed_rounds,
        interval = ?warn.interval(),
        "admit reads failed; refusing the pools, signers, issuers and lanes of the failed calls"
    );
}

/// Serve the admit reads of one `PaymentPool` deployment, one round at a time.
/// A round takes up to [`ADMIT_ROUND_KEYS`] queued keys of each kind, those of
/// paying clients first ([`AdmitQueue::take_round`]); the rest, and the requests
/// that arrive while it runs, wait for the next round. Pools go out in
/// `getPoolsByIds` calls, signers in `getAuthorizations` calls, issuers in
/// `getIssuers` calls and lanes in `getWatermarks` calls, at most
/// [`WATERMARK_READ_BATCH_MAX`] keys per call, all at once. Each call answers
/// its own waiters as it lands, and a fault sends only its own waiters down the
/// fault path. A round with a fault logs one throttled line. An RPC outage costs
/// one round of timeouts at a time. Ends when the view drops its queue.
async fn admit_read_worker<P: Provider + Clone>(
    contract: PaymentPool::PaymentPoolInstance<P>,
    mut queue: mpsc::UnboundedReceiver<AdmitRead>,
) {
    // One window for every kind: they share one remedy, the chain endpoint.
    // A failed call also counts on `decdn_rpc_requests_total`; an answer of the
    // wrong length counts there as `ok`.
    let fault_warn = WarnThrottle::new(ADMIT_READ_FAULT_WARN_INTERVAL);
    let mut pools: AdmitQueue<B256, PaymentPool::Pool> = AdmitQueue::new();
    let mut signers: AdmitQueue<(B256, Address), SignerAuthorization> = AdmitQueue::new();
    let mut issuers: AdmitQueue<(B256, Address), u64> = AdmitQueue::new();
    let mut lanes: AdmitQueue<LaneKey, u64> = AdmitQueue::new();
    loop {
        let idle = pools.is_empty() && signers.is_empty() && issuers.is_empty() && lanes.is_empty();
        let mut next = if idle {
            let Some(first) = queue.recv().await else {
                return;
            };
            Some(first)
        } else {
            queue.try_recv().ok()
        };
        while let Some(read) = next {
            match read {
                AdmitRead::Pool(request) => pools.push(request),
                AdmitRead::Signer(request) => signers.push(request),
                AdmitRead::Issuer(request) => issuers.push(request),
                AdmitRead::Paid(request) => lanes.push(request),
            }
            next = queue.try_recv().ok();
        }
        let (pool_calls, signer_calls, issuer_calls, lane_calls) = tokio::join!(
            join_all(
                pools
                    .take_round()
                    .into_iter()
                    .map(|chunk| read_admit_pools(&contract, chunk))
            ),
            join_all(
                signers
                    .take_round()
                    .into_iter()
                    .map(|chunk| read_admit_signers(&contract, chunk))
            ),
            join_all(
                issuers
                    .take_round()
                    .into_iter()
                    .map(|chunk| read_admit_issuers(&contract, chunk))
            ),
            join_all(
                lanes
                    .take_round()
                    .into_iter()
                    .map(|chunk| read_admit_paid(&contract, chunk))
            ),
        );
        warn_round_faults(
            &fault_warn,
            &pool_calls,
            &signer_calls,
            &issuer_calls,
            &lane_calls,
        );
    }
}

/// Read one chunk of issuers and answer its waiters.
async fn read_admit_issuers<P: Provider + Clone>(
    contract: &PaymentPool::PaymentPoolInstance<P>,
    chunk: AdmitChunk<(B256, Address), u64>,
) -> Result<(), AdmitFault> {
    let what = "admit getIssuers";
    let (pool_ids, addrs) = chunk.iter().map(|(pair, _)| *pair).unzip();
    let call = contract.getIssuers(pool_ids, addrs);
    settle_chunk(what, chunk, timed(None, what, call.call()).await)
}

/// Read what the chain paid on one chunk of lanes and answer its waiters.
async fn read_admit_paid<P: Provider + Clone>(
    contract: &PaymentPool::PaymentPoolInstance<P>,
    chunk: AdmitChunk<LaneKey, u64>,
) -> Result<(), AdmitFault> {
    let what = "admit getWatermarks";
    let lanes = || chunk.iter().map(|(lane, _)| lane);
    let call = contract.getWatermarks(
        lanes().map(|lane| lane.pool_id).collect(),
        lanes().map(|lane| lane.signer).collect(),
        lanes().map(|lane| lane.provider).collect(),
    );
    settle_chunk(what, chunk, timed(None, what, call.call()).await)
}

/// Read one chunk of pools and answer its waiters.
async fn read_admit_pools<P: Provider + Clone>(
    contract: &PaymentPool::PaymentPoolInstance<P>,
    chunk: AdmitChunk<B256, PaymentPool::Pool>,
) -> Result<(), AdmitFault> {
    let what = "admit getPoolsByIds";
    let call = contract.getPoolsByIds(chunk.iter().map(|(pool_id, _)| *pool_id).collect());
    settle_chunk(what, chunk, timed(None, what, call.call()).await)
}

/// Read one chunk of signers and answer its waiters.
async fn read_admit_signers<P: Provider + Clone>(
    contract: &PaymentPool::PaymentPoolInstance<P>,
    chunk: AdmitChunk<(B256, Address), SignerAuthorization>,
) -> Result<(), AdmitFault> {
    let what = "admit getAuthorizations";
    let (pool_ids, addrs) = chunk.iter().map(|(pair, _)| *pair).unzip();
    let call = contract.getAuthorizations(pool_ids, addrs);
    let read = timed(None, what, call.call()).await;
    settle_chunk(
        what,
        chunk,
        read.map(|auths| {
            auths
                .iter()
                .map(SignerAuthorization::from_onchain)
                .collect()
        }),
    )
}

/// The serve-path serve status a resolved `getPool` snapshot maps to, or `None`
/// when the pool is not worth seeding: a zero owner (the pool does not exist, or
/// a reorg unwound it) or a `Closed` (reclaimed / terminal) pool. Both leave the
/// serve gate fail-open `None` rather than register a lane against a pool that
/// can no longer be redeemed. Pure, so the mapping is unit-testable without a
/// provider.
fn resolved_lifecycle(pool: &PaymentPool::Pool) -> Option<Lifecycle> {
    if pool.owner == Address::ZERO {
        return None;
    }
    match pool.status {
        PaymentPool::Status::Open => Some(Lifecycle::Open),
        PaymentPool::Status::Closing => Some(Lifecycle::Closing {
            deadline: pool.disputeDeadline,
        }),
        _ => None,
    }
}

/// The serve status a `getPool` read maps to, or `None` for an absent or
/// `Closed` pool ([`resolved_lifecycle`]).
fn status_of(pool: &PaymentPool::Pool) -> Option<PoolStatus> {
    resolved_lifecycle(pool).map(|lifecycle| PoolStatus {
        owner: pool.owner,
        remaining: U256::from(pool.deposit.saturating_sub(pool.totalRedeemed)),
        lifecycle,
    })
}

/// Read `pools` with `getPoolsByIds`, at most [`WATERMARK_READ_BATCH_MAX`] a
/// call and [`POOL_READ_CONCURRENCY`] calls at once, and
/// hold each answer in `projection`: a servable pool's read, a `Closed` pool
/// dropped and queued for lane cleanup, an absent pool dropped. The first
/// fault stops the reads, so an RPC outage costs one wave of read timeouts. An
/// answer of the wrong length is a fault: its order says nothing about which
/// pool each entry is for.
/// Returns whether a read faulted.
async fn read_pools<P: Provider + Clone>(
    contract: &PaymentPool::PaymentPoolInstance<P>,
    pools: &[PoolId],
    projection: &PoolProjection,
) -> bool {
    let chunks: Vec<Vec<PoolId>> = pools
        .chunks(WATERMARK_READ_BATCH_MAX)
        .map(<[PoolId]>::to_vec)
        .collect();
    let mut reads = futures_util::stream::iter(chunks)
        .map(|chunk| async move {
            let call = contract.getPoolsByIds(chunk.clone());
            let read = timed(Some(POOL_READ_TIMEOUT), "getPoolsByIds", call.call())
                .await
                .and_then(|answers| {
                    anyhow::ensure!(
                        answers.len() == chunk.len(),
                        "getPoolsByIds returned {} answers for {} pools",
                        answers.len(),
                        chunk.len()
                    );
                    Ok(answers)
                });
            (chunk, read)
        })
        .buffer_unordered(POOL_READ_CONCURRENCY);
    while let Some((chunk, read)) = reads.next().await {
        let answers = match read {
            Ok(answers) => answers,
            Err(err) => {
                warn!(
                    error = %sanitize_err_chain(&err),
                    pools = chunk.len(),
                    "getPoolsByIds failed; the unread pools wait for the next attempt"
                );
                return true;
            }
        };
        for (pool_id, pool) in chunk.into_iter().zip(&answers) {
            match status_of(pool) {
                Some(status) => projection.record_read(pool_id, status),
                None if matches!(pool.status, PaymentPool::Status::Closed) => {
                    projection.mark_closed(pool_id);
                }
                None => projection.forget(pool_id),
            }
        }
    }
    false
}

/// How recently a lane must have accepted a voucher to count as live for the
/// pool refresh: two refresh intervals, so a lane paying at the voucher cadence
/// never drops out between two refreshes. Also the age, counted from
/// registration, at which the refresh drops a lane that has never paid.
const LIVE_LANE_WINDOW: Duration = Duration::from_secs(2 * POOL_REFRESH_INTERVAL.as_secs());

/// Re-read every pool and signer with a live lane on `deployment` each
/// [`POOL_REFRESH_INTERVAL`], forget the lanes of pools a read found
/// `Closed` and the dead lanes ([`ClosedPools::drain`]), and drop each lane
/// that has never paid and was registered at least [`LIVE_LANE_WINDOW`] ago, or
/// loaded from disk
/// ([`ClientHandler::forget_unpaid_lanes`]). The loop exists because the
/// serve path's mid-stream solvency and
/// signer-cap re-checks read only held reads, so a live stream's reads must
/// stay at most one interval old.
async fn pool_refresh_loop<P: Provider + Clone + 'static>(
    view: Arc<ResolvingPoolView<P>>,
    handler: Arc<ClientHandler>,
    deployment: Deployment,
    closed: ClosedPools,
) {
    let mut ticker = tokio::time::interval(POOL_REFRESH_INTERVAL);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    ticker.tick().await;
    loop {
        ticker.tick().await;
        let live = handler.live_lanes(deployment, LIVE_LANE_WINDOW).await;
        view.refresh_live(&live).await;
        closed.drain(view.projection()).await;
        handler
            .forget_unpaid_lanes(deployment, LIVE_LANE_WINDOW)
            .await;
    }
}

/// How many dust lanes ([`DustLane`]) the node keeps per payment pool contract.
/// The redeemer deals lanes over chunks ([`chunk_redemptions`]), and a dust
/// claim redeems only in a chunk that clears the chunk floor. At the default 300
/// lanes a chunk, this many dust lanes fill 55 chunks. At the default 0.05 USDC
/// chunk floor, all of them clear once the other claims add about 2.75 USDC,
/// spread evenly over the chunks.
const MAX_DUST_LANES: usize = 16_384;

/// A dust lane, as a sweep loads it: an idle lane of this node that owes more
/// than zero and less than the idle floor, and that has no recorded redemption.
struct DustLane {
    key: LaneKey,
    owed: U256,
    expiry: u64,
}

/// The dust lanes among `states`, where `idle` names the idle lanes.
fn dust_lanes(
    states: &[LaneState],
    paid: &PaidWatermarks,
    self_address: Address,
    idle_floor: U256,
    idle: impl Fn(&LaneKey) -> bool,
) -> Vec<DustLane> {
    states
        .iter()
        .filter(|st| st.provider == self_address && lane_paid(paid, st).is_zero())
        .filter(|st| idle(&st.key()))
        .map(|st| DustLane {
            key: st.key(),
            owed: st.owed(),
            expiry: st.expiry,
        })
        .filter(|lane| !lane.owed.is_zero() && lane.owed < idle_floor)
        .collect()
}

/// The cap on the dust lanes the node keeps (#3277).
///
/// A pool owner can sign a new signer for every request, and a dust claim
/// redeems only in a chunk that clears the chunk floor. Without a cap such lanes
/// grow without bound, and they dilute the chunks the small honest claims
/// redeem in.
struct DustCap {
    /// The handler that drops the lanes. Weak, because the handler holds a hint
    /// sender, and the redeemer ends once every hint sender is gone.
    handler: Weak<ClientHandler>,
    /// How many dust lanes to keep: [`MAX_DUST_LANES`].
    keep: usize,
}

impl DustCap {
    /// Drop the lowest lanes of `dust` until `keep` are left, and give up their
    /// claims. `dust` holds the dust lanes a sweep loaded
    /// ([`dust_lanes`]), and the sweep must have finished without a chain fault:
    /// each lane then had its chance to redeem, and no `redeemMany` of the sweep
    /// is in flight. The one exception is a failed store flush, which skips the
    /// submit and is no chain fault.
    ///
    /// A claim the node cannot collect goes first: its capability has expired,
    /// its pool cannot pay, or the pool refused it ([`RejectedClaims`]). Then the
    /// lowest claim goes first: to outrank an honest lane a payer must owe more,
    /// and a chunk that owes enough redeems.
    ///
    /// A lane with a recorded redemption is kept, because the pool pays nothing
    /// for a replay of its vouchers. A lane whose claim grew since the sweep, or
    /// that a stream holds, is kept, and the next lowest goes in its place.
    #[allow(clippy::too_many_arguments)]
    async fn trim(
        &self,
        deployment: Deployment,
        dust: Vec<DustLane>,
        idle_floor: U256,
        store: &dyn PoolStateStore,
        paid: &PaidWatermarks,
        pool_view: &PoolProjection,
        rejected: &RejectedClaims,
        metrics: &Metrics,
    ) {
        if dust.len() <= self.keep {
            return;
        }
        let Some(handler) = self.handler.upgrade() else {
            return;
        };
        let now = unix_now();
        // The sweep records what it redeemed on the store row. A row that does
        // not read keeps its lane.
        let mut ranked: Vec<(bool, U256, LaneKey)> = Vec::with_capacity(dust.len());
        for lane in dust {
            tokio::task::consume_budget().await;
            let unpaid = matches!(
                store.get(lane.key),
                Ok(Some(row)) if lane_paid(paid, &row).is_zero()
            );
            if unpaid {
                let collectable = !capability_expired(lane.expiry, now)
                    && pool_is_redeemable(pool_view.snapshot(lane.key.pool_id), now)
                    && !rejected.holds(&lane.key, lane.owed);
                ranked.push((collectable, lane.owed, lane.key));
            }
        }
        let excess = ranked.len().saturating_sub(self.keep);
        if excess == 0 {
            return;
        }
        ranked.sort_unstable_by_key(|(collectable, owed, _)| (*collectable, *owed));
        let (mut dropped, mut uncollectable) = (0usize, 0usize);
        let mut forfeited = U256::ZERO;
        let mut refused = RefusedDrops::default();
        for (collectable, owed, key) in ranked {
            if dropped == excess {
                break;
            }
            match handler
                .forget_dust_lane(LaneId { deployment, key }, owed)
                .await
            {
                Ok(true) => {
                    rejected.release(&key);
                    dropped = dropped.saturating_add(1);
                    if collectable {
                        forfeited = forfeited.saturating_add(owed);
                    } else {
                        uncollectable = uncollectable.saturating_add(1);
                    }
                }
                Ok(false) => {}
                Err(e) => refused.add(e),
            }
        }
        refused.warn(deployment, "dust");
        metrics.lanes_dropped_dust_by(u64::try_from(dropped).unwrap_or(u64::MAX));
        info!(
            chain_id = deployment.chain_id,
            payment_pool = %deployment.payment_pool,
            idle_floor_micro_usdc = %idle_floor,
            keep = self.keep,
            dropped,
            uncollectable,
            forfeited_micro_usdc = %forfeited,
            still_above_cap = excess.saturating_sub(dropped),
            "dropped the lowest dust lanes above the cap"
        );
    }
}

/// Redemption task: chunk lanes' accrued claims and `redeemMany` a chunk once
/// its aggregate unredeemed value clears the floor, driven by three sources —
/// advisory hints ([`LaneKey`]) from the voucher-accept path, a low-frequency
/// self-tick that sweeps every lane into chunked `redeemMany` transactions so a
/// dropped hint can never strand a lane whose chunk has cleared the floor, and a
/// sweep when the earliest owed lane turns idle ([`next_idle_wake`]). Ends
/// cleanly when every hint sender is dropped.
///
/// The idle sweep is what redeems a lane whose value stays below the chunk
/// floor. A lane is idle once it accepts no voucher for [`idle_secs`]; it then
/// redeems on the idle floor, batched or alone ([`chunk_redemptions`]). Each
/// hint moves the next idle wake to one idle period after it, so a lane is
/// swept about one idle period after its payer stops. A lane that accepted no
/// voucher since this process started counts as idle, and the loop schedules
/// one idle wake after start for the lanes it loads, so a lane whose payer
/// stopped while the node was down is swept soon after start.
///
/// A lane whose hint-path redemption hits a chain fault (an RPC fault or a
/// revert) is parked: each later hint for it is dropped and counted into
/// `redeem_hints_parked`. Each tick or idle sweep retries the parked lanes
/// with every other lane. Only a sweep that runs and reports no chain fault
/// clears the parked set. A failed lane load runs no sweep and keeps the set,
/// and a sweep with any chain fault keeps the whole set. So during an RPC
/// outage each lane costs one failed attempt per interval: the sweep's batched
/// retry. Hints for a parked lane stay dropped until a sweep finishes without a
/// chain fault. Parking delays only the hint path: the sweep retries every lane
/// each interval, and an idle lane still wakes a sweep, so no claim strands.
///
/// A sweep without a chain fault then trims the dust lanes to the cap
/// ([`DustCap::trim`]).
#[allow(clippy::too_many_arguments)]
async fn redeemer_loop<P: Provider + Clone>(
    contract: PaymentPool::PaymentPoolInstance<P>,
    store: Arc<dyn PoolStateStore>,
    paid: PaidWatermarks,
    self_address: Address,
    floors: RedeemFloors,
    max_vouchers: usize,
    redeem_interval: Duration,
    activity: LaneActivity,
    mut redeem_rx: mpsc::Receiver<LaneKey>,
    metrics: Arc<Metrics>,
    pool_view: PoolProjection,
    recorder: SettlementRecorder,
    rejected: RejectedClaims,
    schedule: RedeemSchedule,
    dust_cap: DustCap,
) {
    let mut ticker = tokio::time::interval(redeem_interval);
    let interval_secs = redeem_interval.as_secs();
    let idle = activity.idle_secs;
    // Skip the immediate first tick: new vouchers hint anyway, and the first
    // sweep waits one interval. The lanes loaded at start get one idle wake
    // instead, so a lane whose payer stopped while the node was down is swept
    // one idle period after start.
    ticker.tick().await;
    // When the ticker fires next, for the published schedule. The ticker runs
    // on its own clock, so an idle sweep between ticks does not move it.
    let mut next_tick_at = unix_now().saturating_add(interval_secs);
    let mut swept_at = 0;
    let mut parked: HashSet<LaneKey> = HashSet::new();
    let mut next_wake = load_lanes(store.as_ref())
        .filter(|states| has_owed_lane(states, &paid, self_address))
        .map(|_| idle_wake_after(unix_now(), idle));
    schedule.publish(None, next_sweep_at(next_tick_at, next_wake));
    loop {
        tokio::select! {
            hint = redeem_rx.recv() => match hint {
                Some(key) => {
                    // The hint marks a voucher just accepted on `key`: the lane
                    // turns idle one idle period from now unless another comes.
                    next_wake = next_wake.into_iter().chain([idle_wake_after(unix_now(), idle)]).min();
                    if parked.contains(&key) {
                        metrics.redeem_hint_parked();
                    } else if redeem_one(
                        &contract, &store, &paid, self_address, floors, max_vouchers, key,
                        &metrics, &pool_view, &recorder, &rejected,
                    )
                    .await
                    {
                        park_lane(&mut parked, key);
                    }
                    // A hint can pull the next sweep forward; the published
                    // schedule follows it. Not a sweep, so `swept_at` stays.
                    schedule.publish(None, next_sweep_at(next_tick_at, next_wake));
                    continue;
                }
                // All hint senders dropped — the service is going away.
                None => break,
            },
            _ = ticker.tick() => {
                next_tick_at = unix_now().saturating_add(interval_secs);
                // A receipt a timed-out wait missed lands its ledger row here.
                recorder.recover_sent(contract.provider()).await;
            }
            () = sleep_until_unix(next_wake) => {}
        }
        // A tick or an idle wake: sweep every lane, and schedule the next idle
        // wake from the same scan. A failed load keeps a wake still ahead and
        // drops one that has passed, so the loop does not re-fire it at once;
        // the next tick retries the scan. The sweep retries the parked lanes
        // with every other lane. A failed load runs no sweep, so the parked set
        // stays.
        let Some(states) = load_lanes(store.as_ref()) else {
            next_wake = next_wake.filter(|wake| *wake > unix_now());
            schedule.publish(
                (swept_at > 0).then_some(swept_at),
                next_sweep_at(next_tick_at, next_wake),
            );
            continue;
        };
        swept_at = unix_now();
        let ages = activity.ages().await;
        next_wake = next_idle_wake(&states, &paid, self_address, &ages, idle, swept_at);
        schedule.publish(Some(swept_at), next_sweep_at(next_tick_at, next_wake));
        let dust = dust_lanes(&states, &paid, self_address, floors.idle, |key| {
            is_idle(&ages, key, idle)
        });
        let chain_fault = redeem_sweep(
            &contract,
            &store,
            states,
            &paid,
            self_address,
            floors,
            max_vouchers,
            &|key| is_idle(&ages, key, idle),
            true,
            &metrics,
            &pool_view,
            &recorder,
            &rejected,
        )
        .await;
        // Release the parked lanes only after a sweep without a chain fault. A
        // sweep with a fault keeps the whole set: one failed attempt per lane
        // per interval, the sweep's own batched retry. The dust cap waits for a
        // clean sweep too: a claim in a chunk that did not land may still redeem.
        if !chain_fault {
            parked.clear();
            dust_cap
                .trim(
                    activity.deployment,
                    dust,
                    floors.idle,
                    store.as_ref(),
                    &paid,
                    &pool_view,
                    &rejected,
                    &metrics,
                )
                .await;
        }
    }
    debug!("PaymentPool redeemer loop ended (all hint senders dropped)");
}

/// One lane planned for redemption: its pool, its persistence key (so a landed
/// registration can be written back to its record), its full claim value
/// and its unredeemed value (for the redemption floors), whether the lane is
/// idle, the highest voucher to submit, and — while the chain is not known to
/// hold the lane's terms — the owner-signed capability to register.
struct PlannedLane {
    pool_id: PoolId,
    key: LaneKey,
    /// The claim's full on-chain-comparable value (`amount + verified frontier`).
    /// The contract pays `owed − w.amount`, so the pre-submit reconciliation
    /// ([`reconcile_onchain_watermarks`]) drops a lane whose on-chain watermark
    /// already reaches this, and recomputes `unredeemed` from the fresh read.
    owed: U256,
    /// The part of the claim the chain has not paid. Before the lanes are dealt
    /// into chunks, [`cap_to_payable`] lowers it to what the lane's signer and
    /// pool can still pay, so the redemption floors measure the payout.
    unredeemed: U256,
    /// The lane accepted no voucher for [`idle_secs`] ([`is_idle`]), so it
    /// redeems on the idle floor ([`RedeemFloors::idle`]).
    idle: bool,
    voucher: PaymentPool::LaneVoucher,
    register: Option<PaymentPool::CapabilityReg>,
}

/// Sum the unredeemed value across planned lanes — the raw USDC the node holds
/// in accepted vouchers it has not yet cashed on-chain. Saturating so a
/// pathological total can never wrap; in practice pool deposits bound it far
/// below `U256::MAX`. Feeds the `decdn_unredeemed_usdc` gauge once per sweep.
fn sum_unredeemed(plans: &[PlannedLane]) -> U256 {
    plans
        .iter()
        .fold(U256::ZERO, |acc, plan| acc.saturating_add(plan.unredeemed))
}

/// Sum the value still recoverable from the distinct pools behind `plans` —
/// `Σ (deposit − totalRedeemed)`, the ceiling those pools can still pay this
/// node. Feeds the `decdn_pool_deposit_usdc` gauge once per sweep.
///
/// `remaining`, not the raw deposit: already-redeemed funds have left the pool
/// and are not recoverable from it, so counting them would overstate what the
/// node can still collect. A pool the projection holds no read of contributes
/// nothing rather than a guess — the same fail-quiet direction the planner
/// takes on an unknown pool.
///
/// Scoped to planned lanes, so it reads "pools that currently owe this node":
/// the projection also holds reads of pools this node admitted but is owed
/// nothing by, such as a pool whose lane is fully redeemed. A lane settles out
/// of the planned set once it is fully redeemed. The caller skips the publish
/// on an empty plan set so that settling out does not read as the escrow
/// disappearing.
///
/// The gauge under-reports while the projection holds no read of a planned
/// pool, as after a restart, where the planner deliberately fails open on an
/// unknown pool.
fn sum_recoverable_deposit(plans: &[PlannedLane], pool_view: &PoolProjection) -> U256 {
    let mut seen: HashSet<PoolId> = HashSet::new();
    plans
        .iter()
        .filter(|plan| seen.insert(plan.pool_id))
        .filter_map(|plan| pool_view.snapshot(plan.pool_id))
        .fold(U256::ZERO, |acc, status| {
            acc.saturating_add(status.remaining)
        })
}

/// The order a chunk is submitted in: the lanes that carry a registration
/// first. The contract registers the signer of a batch's voucher `i` from its
/// capability `i`, so in this order each capability lands beside its own
/// voucher.
fn batch_order(mut lanes: Vec<PlannedLane>) -> Vec<PlannedLane> {
    lanes.sort_by_key(|lane| lane.register.is_none());
    lanes
}

/// Group planned lanes, in [`batch_order`], into one `PoolBatch` per distinct
/// pool, in first-seen order, so the contract amortizes each pool's status read
/// and `totalRedeemed` write across its lanes. A lane's capability registration
/// (present while the chain is not known to hold the lane's terms) rides in its
/// pool's batch; each `(pool, signer)` lane is distinct, so no capability is
/// ever duplicated within a batch.
fn group_by_pool(lanes: &[PlannedLane]) -> Vec<PaymentPool::PoolBatch> {
    let mut order: Vec<PoolId> = Vec::new();
    let mut by_pool: HashMap<PoolId, PaymentPool::PoolBatch> = HashMap::new();
    for lane in lanes {
        let batch = by_pool.entry(lane.pool_id).or_insert_with(|| {
            order.push(lane.pool_id);
            PaymentPool::PoolBatch {
                poolId: lane.pool_id,
                capabilities: Vec::new(),
                vouchers: Vec::new(),
            }
        });
        if let Some(reg) = &lane.register {
            batch.capabilities.push(reg.clone());
        }
        batch.vouchers.push(lane.voucher.clone());
    }
    order
        .into_iter()
        .filter_map(|pool_id| by_pool.remove(&pool_id))
        .collect()
}

/// The redeemer's two floors, in USDC base units, for one pool's payment chain
/// (ADR 003 § Pool solvency and the refundable floor `M`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RedeemFloors {
    /// A chunk redeems whole once its aggregate unredeemed value reaches this
    /// (`blockchain.redeem_threshold_micro_usdc`).
    chunk: U256,
    /// An idle lane redeems once its unredeemed value reaches this, alone when
    /// its chunk stays below [`Self::chunk`]
    /// (`blockchain.payment_chains[].redeem_idle_floor_micro_usdc`). Never
    /// above [`Self::chunk`]. An idle lane below it that was never redeemed is
    /// dust, which the node caps ([`DustCap`]).
    idle: U256,
}

impl RedeemFloors {
    /// The floors for chunk floor `chunk` and idle floor `idle`. The idle floor
    /// is capped at the chunk floor: an idle lane at the chunk floor already
    /// clears its chunk.
    #[must_use]
    pub fn new(chunk: U256, idle: U256) -> Self {
        Self {
            chunk,
            idle: idle.min(chunk),
        }
    }

    /// Whether `plan` is an idle lane that clears the idle floor.
    fn idle_clears(&self, plan: &PlannedLane) -> bool {
        plan.idle && plan.unredeemed >= self.idle
    }
}

/// The idle period for a redeem interval of `redeem_interval_secs`: half of
/// it, and at least one second. A lane that accepts no voucher for this long is
/// idle. Half an interval leaves the redeemer half an interval to redeem a
/// lane after its last voucher before a capability whose expiry margin starts
/// at that voucher stops paying.
const fn idle_secs(redeem_interval_secs: u64) -> u64 {
    let half = redeem_interval_secs / 2;
    if half == 0 { 1 } else { half }
}

/// The voucher-accept clock of one pool's lanes: when each lane last accepted
/// a voucher in this process, the signal that tells an idle lane.
#[derive(Debug, Clone)]
pub(crate) struct LaneActivity {
    /// The client handler's lane registry clock.
    pub(crate) clock: LaneActivityClock,
    /// The pool whose lanes this redeemer settles.
    pub(crate) deployment: Deployment,
    /// How long a lane goes without a voucher before it is idle
    /// ([`idle_secs`] of the redeem interval).
    pub(crate) idle_secs: u64,
}

impl LaneActivity {
    /// Whole seconds since each lane of this pool last accepted a voucher. A
    /// lane with no voucher since this process started is absent.
    async fn ages(&self) -> HashMap<LaneKey, u64> {
        self.clock
            .ages()
            .await
            .into_iter()
            .filter(|(lane, _)| lane.deployment == self.deployment)
            .map(|(lane, age)| (lane.key, age))
            .collect()
    }
}

/// Whether lane `key` is idle: it accepted no voucher for `idle` seconds, or
/// none since this process started.
fn is_idle(ages: &HashMap<LaneKey, u64>, key: &LaneKey, idle: u64) -> bool {
    ages.get(key).is_none_or(|age| *age >= idle)
}

/// The wake one idle period after `now`, one second late so the whole-second
/// age the wake reads has reached the idle period.
const fn idle_wake_after(now: u64, idle: u64) -> u64 {
    now.saturating_add(idle).saturating_add(1)
}

/// Whether `states` holds a lane this node provides with value owed beyond its
/// cached paid watermark.
fn has_owed_lane(states: &[LaneState], paid: &PaidWatermarks, self_address: Address) -> bool {
    states
        .iter()
        .any(|st| st.provider == self_address && st.owed() > lane_paid(paid, st))
}

/// When the next owed lane turns idle, scanned at `now`: the earliest
/// [`idle_wake_after`] of the last voucher of a lane this node provides that
/// has value owed and is not yet idle. `None` when every owed lane is already
/// idle: the sweep at `now` handles those.
fn next_idle_wake(
    states: &[LaneState],
    paid: &PaidWatermarks,
    self_address: Address,
    ages: &HashMap<LaneKey, u64>,
    idle: u64,
    now: u64,
) -> Option<u64> {
    states
        .iter()
        .filter(|st| st.provider == self_address && st.owed() > lane_paid(paid, st))
        .filter_map(|st| ages.get(&st.key()))
        .filter(|age| **age < idle)
        .map(|age| idle_wake_after(now.saturating_sub(*age), idle))
        .min()
}

/// Partition planned lanes into gas-bounded redemption chunks (each an
/// independent `redeemMany`). Every returned chunk has at most `max_vouchers`
/// lanes. A chunk whose aggregate unredeemed value reaches the chunk floor
/// redeems whole. A chunk below it redeems only its idle lanes that clear the
/// idle floor; its other lanes defer to a later sweep (a zero floor keeps
/// every chunk). The chunk count is the minimum that respects `max_vouchers`,
/// and high-value lanes are dealt round-robin across the chunks so dust rides
/// alongside real value instead of segregating into a below-floor chunk.
fn chunk_redemptions(
    mut plans: Vec<PlannedLane>,
    floors: RedeemFloors,
    max_vouchers: usize,
) -> Vec<Vec<PlannedLane>> {
    if plans.is_empty() {
        return Vec::new();
    }
    let cap = max_vouchers.max(1);
    let k = plans.len().div_ceil(cap);
    // Sort by unredeemed descending so round-robin dealing balances value across
    // chunks (largest lanes land in distinct buckets first).
    plans.sort_by_key(|plan| Reverse(plan.unredeemed));
    let mut buckets: Vec<Vec<PlannedLane>> = (0..k).map(|_| Vec::new()).collect();
    for (i, plan) in plans.into_iter().enumerate() {
        if let Some(bucket) = buckets.get_mut(i % k) {
            bucket.push(plan);
        }
    }
    buckets
        .into_iter()
        .filter_map(|bucket| {
            if sum_unredeemed(&bucket) >= floors.chunk {
                return Some(bucket);
            }
            let idle: Vec<PlannedLane> = bucket
                .into_iter()
                .filter(|plan| floors.idle_clears(plan))
                .collect();
            (!idle.is_empty()).then_some(idle)
        })
        .collect()
}

/// Redemption policy: whether a lane whose pool has this `status` is worth
/// submitting now. An unknown pool (`None`) passes planning: a projection gap
/// (cold start, a pruned idle read, a faulted `getPool`) must never hold a lane and strand real
/// money, and [`resolve_unknown_pools`] reads the pool before any submit. Only a
/// positive zero-`remaining` holds. A drained `Open` pool is held
/// (a top-up re-drives it); a drained `Closing` pool is dropped (it cannot be
/// topped up, so `remaining == 0` is irreversible); a funded `Closing` pool is
/// redeemable only while its deadline lies more than [`REDEEM_LANDING_SLACK_SECS`]
/// ahead. Past the deadline `redeemMany` skips the pool's whole group as
/// `PoolClosed`, and the lanes' gas buys nothing.
fn pool_is_redeemable(status: Option<PoolStatus>, now: u64) -> bool {
    match status {
        None => true,
        Some(s) => {
            if s.remaining.is_zero() {
                return false;
            }
            match s.lifecycle {
                Lifecycle::Open => true,
                Lifecycle::Closing { deadline } => {
                    now.saturating_add(REDEEM_LANDING_SLACK_SECS) < deadline
                }
            }
        }
    }
}

/// Split candidate lanes into the ones whose pool can pay now and a count of the
/// ones held/dropped by [`pool_is_redeemable`]. A pool absent from `snapshot` is
/// `None` and passes, for [`resolve_unknown_pools`] to read before a submit.
fn partition_redeemable(
    states: Vec<LaneState>,
    snapshot: &HashMap<PoolId, Option<PoolStatus>>,
    now: u64,
) -> (Vec<LaneState>, usize) {
    let mut kept = Vec::with_capacity(states.len());
    let mut skipped = 0usize;
    for st in states {
        let pool_status = snapshot.get(&st.pool_id).copied().flatten();
        if pool_is_redeemable(pool_status, now) {
            kept.push(st);
        } else {
            skipped += 1;
        }
    }
    (kept, skipped)
}

/// Whether a capability `expiry` has passed, or falls within
/// [`REDEEM_LANDING_SLACK_SECS`] of `now`, so a redemption planned now would land
/// on an expired capability and pay 0. An `expiry` of `0` is expired: the
/// contract reads it as already past (`block.timestamp >= expiry`), intake
/// refuses it, and a persisted lane that still holds one is never swept.
pub(crate) const fn capability_expired(expiry: u64, now: u64) -> bool {
    expiry == 0 || now.saturating_add(REDEEM_LANDING_SLACK_SECS) >= expiry
}

/// Sleep until the Unix second `wake`, or forever when there is none.
async fn sleep_until_unix(wake: Option<u64>) {
    match wake {
        Some(wake) => {
            let wait = Duration::from_secs(wake.saturating_sub(unix_now()));
            tokio::time::sleep(wait).await;
        }
        None => std::future::pending().await,
    }
}

/// Whether this node has confirmed the chain holds a lane's terms, resolved from
/// the lane record alone ([`LaneState::terms_registered`]) — no chain read.
enum RegistrationStatus {
    /// The chain read back at or above the lane's cap and expiry: attach no
    /// `CapabilityReg`.
    Registered,
    /// Not yet confirmed at the lane's terms, as for a signer this node has not
    /// registered or a lane that has since adopted a raised capability: attach a
    /// `CapabilityReg` built from the lane's held `owner_sig`. On-chain, a
    /// capability that raises no registered term is a no-op, so this is safe even
    /// when another provider already registered the signer; the first landed
    /// redemption records the registered terms and every later one skips the reg.
    Unregistered,
}

/// Seed a fresh paid-watermark cache from the durable lane rows this node
/// provides. Bootstrap calls this before the redeemer starts so a restart carries
/// forward redemptions that landed before it, instead of re-planning those
/// already-redeemed lanes into a `redeemMany` the contract silently no-ops
/// (#2052).
///
/// A `load_all` failure is not fatal: the pre-redeem `getWatermarks` read still
/// skips a settled lane, so the failure is surfaced loudly rather than aborting
/// bring-up.
fn rehydrate_paid_watermarks(store: &dyn PoolStateStore, self_address: Address) -> PaidWatermarks {
    let paid = PaidWatermarks::default();
    match store.load_all() {
        Ok(states) => {
            let mut restored = 0usize;
            for st in &states {
                if st.provider == self_address && !st.paid_cumulative.is_zero() {
                    paid.set(st.key(), st.paid_cumulative);
                    restored += 1;
                }
            }
            if restored > 0 {
                info!(
                    restored,
                    "rehydrated paid-watermark cache from durable lane store"
                );
            }
        }
        Err(err) => warn!(
            error = %err,
            "failed to rehydrate paid-watermark cache from lane store; the \
             pre-redeem watermark read has to catch earlier redemptions"
        ),
    }
    paid
}

/// Plan one lane for redemption from its already-loaded state and a resolved
/// registration status. Pure and I/O-free — the caller ([`plan_lanes`]) resolves
/// the status from the lane record alone, with no chain
/// read. Returns `Ok(None)` when the lane is not this node's, has no signed
/// voucher, has nothing unredeemed, or — a node-durability fault that should not
/// occur — is a lane whose terms are not confirmed registered and that has lost
/// its `owner_sig`.
fn plan_lane(
    st: &LaneState,
    paid: &PaidWatermarks,
    self_address: Address,
    status: &RegistrationStatus,
) -> Result<Option<PlannedLane>> {
    if st.provider != self_address {
        return Ok(None);
    }
    let key = st.key();
    // The lane's claim: its latest signature PLUS the frontier the chain has
    // proved on top of it.
    //
    // That sum is a real choice rather than a formality. A lane's worth is
    // `amount + verified_index × chunk_price`, so counting only the signed
    // cumulative would understate it by up to one whole chain — a lane sitting
    // on 200 unredeemed reveals and no fresh signature would look worthless to
    // the redemption floor and never be swept.
    //
    // There is only ever one claim to weigh. A rollover that folded less than
    // the frontier it retires is refused outright (ADR 003 § Chain length and rollover), so the
    // lane never holds a retired voucher worth more than its live one.
    //
    // In the cooperative case the strongest claim is always a signed voucher at
    // index 0 — every rollover and every close emits one whose `amount` already
    // folds the chain it retires — so a finalized delivery submits a zero index,
    // a zero preimage, and walks nothing on-chain.
    let Some(claim) = st.live_claim() else {
        return Ok(None);
    };
    let owed = claim.value();
    if owed.is_zero() {
        return Ok(None);
    }
    let unredeemed = owed.saturating_sub(lane_paid(paid, st));
    if unredeemed.is_zero() {
        return Ok(None);
    }

    let register = match status {
        RegistrationStatus::Registered => None,
        RegistrationStatus::Unregistered => {
            let Some(owner_sig) = st.owner_sig else {
                // `owner_sig` is written in the SAME fsynced row as the frontier
                // (#1906), so a crash loses the value and its `owner_sig` together —
                // a lane with redeemable value always carries the material to
                // register its signer. Reaching here means the durable row kept the
                // value but lost the `owner_sig`, a node-side durability fault. The
                // client already sent its capability once; it is not asked to
                // re-send. Skip the lane and surface the invariant break.
                error!(
                    pool_id = %key.pool_id,
                    signer = %key.signer,
                    "BUG: redeemable lane has no owner_sig, so its signer cannot be \
                     registered; skipping (node durability fault, not a client re-send)"
                );
                return Ok(None);
            };
            // Every field of the registration payload comes off the lane record
            // itself — the same durable row as the frontier being redeemed (#1906).
            // A capability that raises no registered term is a no-op on-chain, so
            // attaching this when the signer is already registered elsewhere is
            // harmless; the first landed redemption records the registered terms and
            // every later one omits it.
            // `cap` recovers the `u64` spending cap the intake path zero-extended
            // into the lane's `U256`.
            //
            // The signature goes on-chain as the EIP-2098 compact pair, folded
            // from whatever recovery-byte form the row holds (canonical 27/28,
            // raw parity 0/1, or EIP-155), so every form recovers the same key.
            // A row that does not parse, or holds a high-`s` signature the
            // contract's `tryRecover` refuses, is the same class of durability
            // fault as a missing one: skip it and surface the break rather
            // than spend gas on a claim the contract rejects.
            let Ok((r, vs)) = compact_signature(&owner_sig) else {
                error!(
                    pool_id = %key.pool_id,
                    signer = %key.signer,
                    "BUG: redeemable lane holds an unusable owner_sig, so its signer cannot \
                     be registered; skipping (node durability fault, not a client re-send)"
                );
                return Ok(None);
            };
            Some(PaymentPool::CapabilityReg {
                terms: pack_terms(to_pool_u64(st.cap, "capability spending cap")?, st.expiry),
                r,
                vs,
            })
        }
    };

    let (r, vs) =
        compact_signature(&claim.signature).context("compact the lane's voucher signature")?;
    let voucher = PaymentPool::LaneVoucher {
        claim: claim.claim_word().context("pack the lane's claim word")?,
        r,
        vs,
        // The deepest preimage this node has verified, which the contract hashes
        // forward to the signed root. At index 0 the root is its own preimage,
        // so a settlement voucher needs no chain state at all.
        preimage: claim.chain.tip,
    };
    Ok(Some(PlannedLane {
        pool_id: key.pool_id,
        key,
        owed,
        unredeemed,
        idle: false,
        voucher,
        register,
    }))
}

/// Plan a set of candidate lanes for redemption. The only on-chain-derived gate
/// is pool solvency (the event-fed [`PoolProjection`], read below); a lane's
/// signer-registration status is resolved locally from its own record
/// ([`LaneState::terms_registered`]) — no `getAuthorization` read. A lane not yet
/// confirmed registered at its terms attaches a `CapabilityReg` from its held `owner_sig`
/// ([`plan_lane`]); on-chain registration is idempotent, so this is safe even for
/// a signer another provider already registered, and the first landed redemption
/// records the registered terms so later passes skip the reg.
///
/// A lane with value owed whose capability expires within
/// [`REDEEM_LANDING_SLACK_SECS`] of `now` is skipped and metered: the contract
/// pays 0 for an expired capability, so its redemption would only spend gas. A
/// lane with nothing owed is dropped silently, expired or not.
#[allow(clippy::cognitive_complexity, clippy::too_many_arguments)]
fn plan_lanes(
    paid: &PaidWatermarks,
    self_address: Address,
    states: Vec<LaneState>,
    metrics: &Arc<Metrics>,
    pool_view: &PoolProjection,
    now: u64,
) -> Vec<PlannedLane> {
    // Hold/drop lanes whose pool cannot pay, read from the event-fed projection.
    // An unknown pool passes here; the pre-submit `resolve_unknown_pools` reads it
    // once the candidate lanes together clear the redemption floor. A lane's signer-registration status is
    // resolved locally below — no chain read.
    let mut snapshot: HashMap<PoolId, Option<PoolStatus>> = HashMap::new();
    for st in &states {
        snapshot
            .entry(st.pool_id)
            .or_insert_with(|| pool_view.snapshot(st.pool_id));
    }
    let (states, skipped) = partition_redeemable(states, &snapshot, now);
    if skipped > 0 {
        metrics.redemption_skipped_insolvent_by(skipped as u64);
    }
    let mut plans: Vec<PlannedLane> = Vec::new();
    for st in &states {
        if st.provider != self_address {
            continue;
        }
        // Registered iff the chain holds at least the lane's own terms;
        // otherwise attach a `CapabilityReg` from the held `owner_sig`
        // ([`plan_lane`]). Comparing terms lands a capability the lane adopted
        // after its signer registered, whatever lands in between.
        let reg_status = if st.terms_registered() {
            RegistrationStatus::Registered
        } else {
            RegistrationStatus::Unregistered
        };
        match plan_lane(st, paid, self_address, &reg_status) {
            // The expiry check follows `plan_lane`, which drops a lane with
            // nothing unredeemed. A fully redeemed lane stays in the store until
            // its pool is reclaimed, so only a skip that strands value is metered.
            Ok(Some(_)) if capability_expired(st.expiry, now) => {
                metrics.redemption_skipped_expired();
                debug!(
                    pool_id = %st.pool_id,
                    signer = %st.signer,
                    expiry = st.expiry,
                    "redeemer: skipping a lane with value owed whose capability has expired"
                );
            }
            Ok(Some(lane)) => plans.push(lane),
            Ok(None) => {}
            Err(err) => {
                metrics.redemption_failure();
                warn!(error = %sanitize_err_chain(&err), pool_id = %st.pool_id, "redemption planning failed");
            }
        }
    }
    plans
}

/// Park `key` after a chain fault on its hint path, until a sweep finishes
/// without a chain fault ([`redeemer_loop`]).
fn park_lane(parked: &mut HashSet<LaneKey>, key: LaneKey) {
    debug!(
        pool_id = %key.pool_id,
        signer = %key.signer,
        provider = %key.provider,
        "lane parked after a chain fault until a sweep finishes without one"
    );
    parked.insert(key);
}

/// Hint-path redemption: plan one lane and, if it clears the chunk floor,
/// submit it as a one-lane `redeemMany`. The hint marks a voucher just
/// accepted, so the lane is not idle. A sub-floor hint defers to the next
/// sweep, which packs it with other lanes, and reads nothing from the chain.
/// Returns whether the redemption hit a chain fault. A lane the store cannot
/// load is a local fault, not a chain fault.
#[allow(clippy::too_many_arguments)]
async fn redeem_one<P: Provider + Clone>(
    contract: &PaymentPool::PaymentPoolInstance<P>,
    store: &Arc<dyn PoolStateStore>,
    paid: &PaidWatermarks,
    self_address: Address,
    floors: RedeemFloors,
    max_vouchers: usize,
    key: LaneKey,
    metrics: &Arc<Metrics>,
    pool_view: &PoolProjection,
    recorder: &SettlementRecorder,
    rejected: &RejectedClaims,
) -> bool {
    let st = match store.get(key) {
        Ok(Some(st)) => st,
        Ok(None) => return false,
        Err(err) => {
            metrics.redemption_failure();
            warn!(error = %err, pool_id = %key.pool_id, "redemption planning failed to load lane");
            return false;
        }
    };
    let plans = plan_lanes(paid, self_address, vec![st], metrics, pool_view, unix_now());
    // Hint path: require the durability floor and skip the submit on a failed
    // flush (`strict_flush`); the lane defers to the next sweep.
    redeem_planned_lanes(
        contract,
        store,
        plans,
        self_address,
        floors,
        max_vouchers,
        true,
        metrics,
        pool_view,
        recorder,
        rejected,
    )
    .await
}

/// Load every persisted lane for a sweep or for idle scheduling. A load
/// failure is logged and returns `None`.
fn load_lanes(store: &dyn PoolStateStore) -> Option<Vec<LaneState>> {
    store
        .load_all()
        .inspect_err(|err| warn!(error = %err, "redeemer sweep: failed to load lane state"))
        .ok()
}

/// Sweep: plan every lane in `states` (per-lane error isolation through the
/// planning phase), then chunk the survivors under the redemption floors +
/// voucher-count cap and submit each chunk as its own `redeemMany`. Value is
/// spread across chunks so dust settles alongside real value; a chunk that
/// cannot clear the floors defers to a later sweep. `idle` names the idle
/// lanes, which redeem on the idle floor.
///
/// Returns whether the sweep hit a chain fault, as [`redeem_planned_lanes`]
/// reports it. The periodic sweep in [`redeemer_loop`] releases the parked
/// lanes only when it returns `false`.
#[allow(clippy::too_many_arguments)]
async fn redeem_sweep<P: Provider + Clone>(
    contract: &PaymentPool::PaymentPoolInstance<P>,
    store: &Arc<dyn PoolStateStore>,
    states: Vec<LaneState>,
    paid: &PaidWatermarks,
    self_address: Address,
    floors: RedeemFloors,
    max_vouchers: usize,
    idle: &(dyn Fn(&LaneKey) -> bool + Sync),
    strict_flush: bool,
    metrics: &Arc<Metrics>,
    pool_view: &PoolProjection,
    recorder: &SettlementRecorder,
    rejected: &RejectedClaims,
) -> bool {
    let mut plans = plan_lanes(paid, self_address, states, metrics, pool_view, unix_now());
    for plan in &mut plans {
        plan.idle = idle(&plan.key);
    }
    // Publish the pending-redemption total once per sweep. This is the whole
    // planned set, before the floors defer any dust — a lane below the
    // floor is still owed and rides a later sweep, unless the dust cap drops it
    // first, so counting it here is what
    // makes the gauge "USDC waiting to be redeemed" rather than "redeeming now".
    metrics.set_unredeemed_usdc(sum_unredeemed(&plans));
    // Only when there is something to measure. An empty plan set is the HEALTHY
    // steady state — everything owed has been redeemed — and publishing zero for
    // it would sawtooth the gauge to 0 after every successful sweep, which reads
    // exactly like insolvent counterparties. Leaving the last value standing is
    // the same discipline the buyer-wallet read takes.
    if !plans.is_empty() {
        metrics.set_pool_deposit_usdc(sum_recoverable_deposit(&plans, pool_view));
    }
    // A sweep is the retry for every lane, so it parks nothing itself. The
    // caller decides from the chain-fault flag whether parked lanes go free.
    redeem_planned_lanes(
        contract,
        store,
        plans,
        self_address,
        floors,
        max_vouchers,
        strict_flush,
        metrics,
        pool_view,
        recorder,
        rejected,
    )
    .await
}

/// Submit one chunk of planned lanes as a single `redeemMany`, sent by
/// `signer`. A landed chunk raises the paid watermarks from its
/// `PoolRedeemed` logs and holds out every claim its `ClaimsRejected` log
/// names ([`record_receipt_rejected`]): the pool skips a bad claim and pays
/// the rest, so a rejection is not a fault. A multi-lane chunk whose send is
/// oversize ([`is_oversize_send`]), refused or possibly broadcast, halves and
/// retries each half, bounded by `MAX_SPLIT_DEPTH`. The halved send still
/// counts into its `onchain_tx_*` bucket (`send_failed` or
/// `maybe_broadcast`), but not into `redemption_failure`. A revert, mined or
/// at the gas estimate ([`is_revert_send`]), is batch-wide: no single claim
/// causes it, so the chunk is not split, and its claims wait for the next
/// sweep. A revert, a refused send, and an oversize send that cannot be
/// halved further each record one `redemption_failure`. An unconfirmed receipt (a failed or
/// lapsed wait that the by-hash fetch in `send_and_await_receipt` could not
/// resolve) and any other send that may have broadcast are not failures: the
/// tx may have mined, and each counts only into its `onchain_tx_*` bucket.
/// Every non-landed outcome leaves the claims for the next sweep (cumulative,
/// monotone, retry-safe): a lane a mined `redeemMany` paid drops out of that
/// sweep's plan, and a re-send of a still-pending one is an on-chain no-op.
/// Does NOT seed the paid cache — each paid voucher emits its own
/// `PoolRedeemed`.
///
/// Returns whether the chunk hit a chain fault: any outcome other than
/// `Landed`, the unconfirmed ones included, in the chunk itself or in either
/// half of a split. The hint path parks the lane on a fault ([`redeemer_loop`]).
///
/// Runs inside an `onchain_tx` span that records the transaction hash (`tx`)
/// and the `outcome`. A halved retry nests its two halves as child spans.
/// Every warning of a chunk that did not land names `signer`: a send with no
/// tx hash resolves only through that account's pending and latest nonce.
#[allow(
    clippy::cognitive_complexity,
    clippy::too_many_lines,
    clippy::too_many_arguments
)] // one linear arm per TxOutcome.
#[tracing::instrument(
    name = "onchain_tx",
    skip_all,
    fields(
        op = "redeemMany",
        depth = depth,
        voucher_count = lanes.len(),
        tx = tracing::field::Empty,
        outcome = tracing::field::Empty,
        otel.status_code = tracing::field::Empty,
    )
)]
async fn submit_chunk<P: Provider + Clone>(
    contract: &PaymentPool::PaymentPoolInstance<P>,
    store: &Arc<dyn PoolStateStore>,
    lanes: Vec<PlannedLane>,
    signer: Address,
    metrics: &Arc<Metrics>,
    recorder: &SettlementRecorder,
    rejected: &RejectedClaims,
    pool_view: &PoolProjection,
    depth: u32,
) -> bool {
    if lanes.is_empty() {
        return false;
    }
    let span = tracing::Span::current();
    let lanes = batch_order(lanes);
    let batches = group_by_pool(&lanes);
    let cap_count: usize = batches.iter().map(|b| b.capabilities.len()).sum();
    let voucher_count = lanes.len();
    let pool_count = batches.len();
    let sent = contract.redeemMany(batches).send().await;
    // Recorded before the receipt wait, so a wait that times out or a crash
    // before the receipt still finds its ledger row later.
    let sent_hash = sent.as_ref().ok().map(|pending| *pending.tx_hash());
    if let Some(tx_hash) = sent_hash {
        recorder.record_sent(tx_hash).await;
    }
    let outcome = send_and_await_receipt(sent, Some(REDEEM_RECEIPT_TIMEOUT), metrics).await;
    if let (Some(tx_hash), TxOutcome::Landed(_) | TxOutcome::Reverted(_)) = (sent_hash, &outcome) {
        recorder.forget_sent(tx_hash).await;
    }
    let failed = is_redemption_failure(&outcome);
    let chain_fault = is_chain_fault(&outcome);
    let send_outcome = match &outcome {
        TxOutcome::MaybeBroadcast(_) => "maybe_broadcast",
        _ => "send_failed",
    };
    match outcome {
        TxOutcome::Landed(receipt) => {
            span.record("tx", tracing::field::display(receipt.transaction_hash));
            span.record("outcome", "landed");
            info!(
                pool_count,
                cap_count,
                voucher_count,
                tx = %receipt.transaction_hash,
                "batched lane redemption landed (redeemMany)"
            );
            let mut settled =
                record_receipt_paid(store.as_ref(), *contract.address(), signer, &receipt);
            let named = record_receipt_rejected(
                *contract.address(),
                signer,
                &receipt,
                &lanes,
                rejected,
                metrics,
            );
            let rejected_lanes = named.len();
            settled.extend(named);
            record_landed_chunk(
                contract,
                store,
                &lanes,
                &settled,
                rejected_lanes,
                rejected,
                pool_view,
                metrics,
            )
            .await;
            // The ledger row for `decdn node earnings` (#2598): the receipt
            // carries the operator's USDC transfer.
            recorder.record_landed(contract.provider(), &receipt).await;
            return false;
        }
        // The chunk may have broadcast, and re-sending its lanes in halves is
        // still safe: redemption is cumulative, so `PaymentPool` skips a
        // voucher at or below its lane's watermark.
        TxOutcome::SendErr(err) | TxOutcome::MaybeBroadcast(err)
            if lanes.len() >= 2 && depth < MAX_SPLIT_DEPTH && is_oversize_send(&err) =>
        {
            span.record("outcome", "split");
            warn!(
                error = %sanitize_error_sources(&err),
                send_outcome,
                voucher_count,
                depth,
                %signer,
                "redeemMany send rejected oversized; halving chunk and retrying; lower \
                 blockchain.redeem_max_vouchers_per_tx if this repeats every sweep"
            );
            return submit_halves(
                contract,
                store,
                lanes,
                signer,
                metrics,
                recorder,
                rejected,
                pool_view,
                depth + 1,
            )
            .await;
        }
        // The pool rejects a bad claim and pays the rest, so a revert is
        // batch-wide: splitting the chunk would revert every half alike.
        TxOutcome::Reverted(receipt) => {
            record_tx_failure(&span, "reverted", Some(receipt.transaction_hash));
            warn!(voucher_count, %signer, tx = %receipt.transaction_hash, "redeemMany reverted on-chain for the whole batch; leaving claims for the next sweep");
        }
        TxOutcome::SendErr(err) | TxOutcome::MaybeBroadcast(err) if is_oversize_send(&err) => {
            record_tx_failure(&span, send_outcome, None);
            warn!(error = %sanitize_error_sources(&err), send_outcome, voucher_count, depth, %signer, "redeemMany send rejected oversized and cannot be halved further; lower blockchain.redeem_max_vouchers_per_tx; leaving claims for retry");
        }
        TxOutcome::SendErr(err) if is_revert_send(&err) => {
            record_tx_failure(&span, "send_failed", None);
            warn!(error = %sanitize_error_sources(&err), voucher_count, %signer, "redeemMany gas estimate reverted for the whole batch; leaving claims for the next sweep");
        }
        TxOutcome::SendErr(err) => {
            record_tx_failure(&span, "send_failed", None);
            warn!(error = %sanitize_error_sources(&err), voucher_count, %signer, "redeemMany send failed; leaving claims for retry");
        }
        TxOutcome::MaybeBroadcast(err) => {
            record_tx_failure(&span, "maybe_broadcast", None);
            warn!(error = %sanitize_error_sources(&err), voucher_count, %signer, "redeemMany send failed with no tx hash, but the transaction may be in a mempool; leaving claims for retry");
        }
        TxOutcome::ReceiptErr {
            error,
            tx_hash,
            last_lookup,
        } => {
            record_tx_failure(&span, "receipt_failed", Some(tx_hash));
            warn!(error = %sanitize_error_sources(&error), %last_lookup, voucher_count, %signer, tx = %tx_hash, "redeemMany receipt wait failed and the by-hash lookup missed; unconfirmed, leaving claims for retry");
        }
        TxOutcome::Timeout {
            tx_hash,
            last_lookup,
        } => {
            record_tx_failure(&span, "timeout", Some(tx_hash));
            warn!(%last_lookup, voucher_count, %signer, tx = %tx_hash, timeout = ?REDEEM_RECEIPT_TIMEOUT, "redeemMany receipt timed out and the by-hash lookup missed; unconfirmed, leaving claims for retry");
        }
    }
    if failed {
        metrics.redemption_failure();
    }
    chain_fault
}

/// Submit the two halves of an oversize chunk, each as its own
/// [`submit_chunk`] at `depth`. Each half counts its own outcome; the split
/// itself is not a failure. Returns whether either half hit a chain fault.
/// The right half is sent whatever the left half's outcome.
#[allow(clippy::too_many_arguments)]
async fn submit_halves<P: Provider + Clone>(
    contract: &PaymentPool::PaymentPoolInstance<P>,
    store: &Arc<dyn PoolStateStore>,
    mut lanes: Vec<PlannedLane>,
    signer: Address,
    metrics: &Arc<Metrics>,
    recorder: &SettlementRecorder,
    rejected: &RejectedClaims,
    pool_view: &PoolProjection,
    depth: u32,
) -> bool {
    let right = lanes.split_off(lanes.len() / 2);
    let left_faulted = Box::pin(submit_chunk(
        contract, store, lanes, signer, metrics, recorder, rejected, pool_view, depth,
    ))
    .await;
    let right_faulted = Box::pin(submit_chunk(
        contract, store, right, signer, metrics, recorder, rejected, pool_view, depth,
    ))
    .await;
    left_faulted || right_faulted
}

/// Whether a `redeemMany` outcome is a chain fault that parks a hinted lane
/// ([`redeemer_loop`]). Every outcome but `Landed` is one, the unconfirmed ones
/// included: the lane's claim stays unsettled either way, so a hint that retries
/// it at once meets the same fault. A landed chunk whose `ClaimsRejected` names
/// a claim is not one. An oversize chunk that `submit_chunk` halves, refused
/// or possibly broadcast, takes the outcome of its halves instead.
const fn is_chain_fault(outcome: &TxOutcome) -> bool {
    match outcome {
        TxOutcome::Landed(_) => false,
        TxOutcome::Reverted(_)
        | TxOutcome::SendErr(_)
        | TxOutcome::MaybeBroadcast(_)
        | TxOutcome::ReceiptErr { .. }
        | TxOutcome::Timeout { .. } => true,
    }
}

/// Whether a `redeemMany` outcome counts into `decdn_redemption_failures_total`.
/// A revert, a refused send, and an oversize send that may have broadcast
/// ([`is_oversize_send`]) are failures: a body too big to accept is refused,
/// whatever the transport status. A landed chunk is not, and neither
/// is an unconfirmed one (`ReceiptErr` / `Timeout`): the by-hash lookup already
/// resolves every transaction the RPC can see mined, so what stays unconfirmed
/// counts into `decdn_onchain_tx_receipt_failed_total` /
/// `decdn_onchain_tx_timeout_total`, which `DecdnOnchainTxUnconfirmed` alerts
/// on. Any other send that may have broadcast (`MaybeBroadcast`) may also mine,
/// so it counts only into `decdn_onchain_tx_maybe_broadcast_total`. An
/// oversize chunk that `submit_chunk` halves never reaches this count: each
/// half counts its own outcome.
fn is_redemption_failure(outcome: &TxOutcome) -> bool {
    match outcome {
        TxOutcome::Reverted(_) | TxOutcome::SendErr(_) => true,
        TxOutcome::MaybeBroadcast(err) => is_oversize_send(err),
        TxOutcome::Landed(_) | TxOutcome::ReceiptErr { .. } | TxOutcome::Timeout { .. } => false,
    }
}

/// Record a landed `redeemMany` chunk: count its vouchers, less the
/// `rejected` ones its `ClaimsRejected` named, into `pool_redemptions`, then
/// record the registered terms of every lane whose `CapabilityReg` rode in the
/// chunk, so the next sweep does not register it again.
///
/// The recorded values are the cap and expiry the chain registered, read back
/// with one batched `getAuthorizations`, not the attached `CapabilityReg`'s.
/// On-chain registration keeps the larger value of each field, so the chain's
/// are at least the attached ones and can be larger when another capability
/// for the signer landed too. A failed or short read persists nothing for
/// the unread lanes; the next sweep attaches their `CapabilityReg` again (a
/// no-op on-chain) and re-reads.
///
/// The same read covers every lane the chunk neither paid nor rejected
/// (`settled` holds the ones it did). The pool pays such a lane nothing and
/// says nothing, so its authorization tells why
/// ([`hold_unpayable`]). `pool_view` holds each answer, so the next admission of
/// a signer this chunk registered finds its registration.
#[allow(clippy::too_many_arguments)]
async fn record_landed_chunk<P: Provider + Clone>(
    contract: &PaymentPool::PaymentPoolInstance<P>,
    store: &Arc<dyn PoolStateStore>,
    lanes: &[PlannedLane],
    settled: &HashSet<LaneKey>,
    rejected_lanes: usize,
    rejected: &RejectedClaims,
    pool_view: &PoolProjection,
    metrics: &Metrics,
) {
    metrics.pool_redemptions(
        u64::try_from(lanes.len().saturating_sub(rejected_lanes)).unwrap_or(u64::MAX),
    );
    let read: Vec<&PlannedLane> = lanes
        .iter()
        .filter(|lane| lane.register.is_some() || !settled.contains(&lane.key))
        .collect();
    for chunk in read.chunks(WATERMARK_READ_BATCH_MAX) {
        let keys: Vec<LaneKey> = chunk.iter().map(|lane| lane.key).collect();
        let pool_ids = keys.iter().map(|key| key.pool_id).collect();
        let signers = keys.iter().map(|key| key.signer).collect();
        let builder = contract.getAuthorizations(pool_ids, signers);
        match timed(None, "post-redeem getAuthorizations", builder.call()).await {
            Ok(auths) => {
                record_registered_terms(store, &keys, &auths);
                for (lane, auth) in chunk.iter().zip(&auths) {
                    pool_view.hold_auth(
                        lane.pool_id,
                        lane.key.signer,
                        SignerAuthorization::from_onchain(auth),
                    );
                    if !settled.contains(&lane.key) {
                        hold_unpayable(lane, auth, rejected);
                    }
                }
            }
            Err(err) => {
                warn!(
                    error = %sanitize_err_chain(&err),
                    lanes = chunk.len(),
                    "post-redeem registration read failed; the next sweep re-registers and re-reads"
                );
                break;
            }
        }
    }
}

/// Hold out a lane that a landed `redeemMany` neither paid nor rejected, when
/// its on-chain authorization `auth` cannot pay. A signer the pool holds no
/// registration for, after the lane's capability rode in a landed chunk, is
/// one the pool will not register (an issuer past its revocation deadline, or
/// an expired capability): the lane is marked dead, and the settlement service
/// forgets it ([`RejectedClaims::take_dead`]). A registration with its cap
/// spent, or past its expiry, holds the claim out until a later voucher raises
/// it. Any other lane (a drained pool, a watermark another transaction raised)
/// stays in the next sweep.
fn hold_unpayable(
    lane: &PlannedLane,
    auth: &PaymentPool::Authorization,
    rejected: &RejectedClaims,
) {
    let key = lane.key;
    match SignerAuthorization::from_onchain(auth) {
        SignerAuthorization::Unregistered => {
            warn!(pool_id = %key.pool_id, signer = %key.signer, owed = %lane.owed, "redeemMany landed and the pool registered no capability for the lane's signer; forgetting the lane and giving up its claim");
            rejected.hold(key, U256::MAX);
        }
        SignerAuthorization::Registered { cap, expiry, spent }
            if spent >= cap || expiry <= unix_now() =>
        {
            debug!(pool_id = %key.pool_id, signer = %key.signer, cap, spent, expiry, "redeemMany landed and the signer's registration cannot pay; holding the lane's claim out until a later voucher raises it");
            rejected.hold(key, lane.owed);
        }
        SignerAuthorization::Registered { .. } => {}
    }
}

/// Record each lane's registered cap and expiry. `auths` is
/// the `getAuthorizations` result for `keys`, in the same order; a short result
/// is a positionally sound prefix and the unread tail is skipped. A signer the
/// chain still reports unregistered persists nothing.
fn record_registered_terms(
    store: &Arc<dyn PoolStateStore>,
    keys: &[LaneKey],
    auths: &[PaymentPool::Authorization],
) {
    if auths.len() != keys.len() {
        warn!(
            expected = keys.len(),
            got = auths.len(),
            "post-redeem registration read returned a mismatched count"
        );
    }
    for (key, auth) in keys.iter().zip(auths) {
        let SignerAuthorization::Registered { cap, expiry, .. } =
            SignerAuthorization::from_onchain(auth)
        else {
            continue;
        };
        if let Err(err) = store.set_registered(*key, cap, expiry) {
            warn!(error = %err, pool_id = %key.pool_id, signer = %key.signer,
                "failed to record the registered terms after a landed registration");
        }
    }
}

/// How long the shutdown sweep waits for its lane store flush before it redeems
/// without it. A disk that does not answer would otherwise take the whole
/// shutdown deadline, and no lane would redeem.
const SHUTDOWN_FLUSH_LIMIT: Duration = Duration::from_secs(3);

/// Flush the lane store durable off the async worker (the fsync must not block a
/// runtime worker). One flush lands the lane frontier AND the buffered
/// capability rows, so it is the durability floor for both. Returns `true` on
/// success; a failure is metered and logged.
///
/// `strict` says what the caller does with a `false`, and is carried here only
/// so the log reports the outcome the caller actually takes: the periodic sweep
/// and hint paths defer their submit, while the shutdown sweep redeems anyway —
/// with the residual that a `CapabilityReg` can go on-chain against material
/// that never reached disk. The shutdown sweep also waits for at most
/// [`SHUTDOWN_FLUSH_LIMIT`], and the flush goes on behind it.
async fn flush_store_durable(
    store: &Arc<dyn PoolStateStore>,
    metrics: &Arc<Metrics>,
    strict: bool,
) -> bool {
    let store = Arc::clone(store);
    let flush = async move {
        match tokio::task::spawn_blocking(move || store.flush()).await {
            Ok(flushed) => flushed.map_err(|err| err.to_string()),
            Err(join_err) => Err(join_err.to_string()),
        }
    };
    let flushed = if strict {
        flush.await
    } else {
        tokio::time::timeout(SHUTDOWN_FLUSH_LIMIT, flush)
            .await
            .unwrap_or_else(|_| Err(format!("no end after {SHUTDOWN_FLUSH_LIMIT:?}")))
    };
    let Err(error) = flushed else {
        return true;
    };
    metrics.lane_flush_failure();
    if strict {
        warn!(%error, "pre-redeem lane store flush failed; deferring redeem");
    } else {
        warn!(
            %error,
            "pre-redeem lane store flush failed; the shutdown sweep proceeds \
             with un-flushed lane and capability state"
        );
    }
    false
}

/// Read the on-chain paid watermark for every planned lane and drop any lane the
/// chain already shows settled to its claim value — the last check before
/// spending gas on a `redeemMany` the contract would silently no-op (its own
/// `claimed <= w.amount` guard, `PaymentPool.redeem`). A surviving lane's
/// `unredeemed` is recomputed from the fresh on-chain paid, so the per-chunk
/// floor gates on the true delta.
///
/// This is the freshest possible signal and complements the durable paid cache:
/// the event-fed cache can lag the chain between poll ticks, and another actor
/// could have redeemed the same lane. The read is the contract's own
/// `getWatermarks` batch view: one `eth_call` per batch of at most
/// [`WATERMARK_READ_BATCH_MAX`] lanes, no per-lane fan-out and no dependency on
/// a contract outside the protocol's own deployment.
///
/// **Fail-open.** An RPC error, a timeout or a mismatched return length submits
/// the lanes it could not read unchanged: the contract's own no-op guard is the
/// backstop, and the only cost of a stale read is the gas this check saves. It
/// never holds up a redemption on a read it could not make. A failed batch stops
/// the read there, so later batches are not issued; the batches already read
/// still reconcile and keep their savings. Each batch meters itself through
/// `redemption_reconcile_ok` / `redemption_reconcile_failure`, because a zero
/// `redemption_reconciled_skip` alone cannot separate a healthy sweep with
/// nothing to drop from a read that never landed.
///
/// Returns the kept lanes and whether a batch failed: an RPC error, a timeout or
/// a mismatched return length, each also metered as a reconcile failure. The
/// hint path parks the lane on a failed read ([`redeemer_loop`]).
async fn reconcile_onchain_watermarks<P: Provider + Clone>(
    contract: &PaymentPool::PaymentPoolInstance<P>,
    plans: Vec<PlannedLane>,
    metrics: &Arc<Metrics>,
) -> (Vec<PlannedLane>, bool) {
    // An empty plan set is the healthy steady state, so short-circuit rather than
    // issue an `eth_call` with three empty arrays on every idle sweep.
    if plans.is_empty() {
        return (plans, false);
    }
    let mut read_failed = false;
    let mut onchain_paid: Vec<U256> = Vec::with_capacity(plans.len());
    for chunk in plans.chunks(WATERMARK_READ_BATCH_MAX) {
        let mut pool_ids = Vec::with_capacity(chunk.len());
        let mut signers = Vec::with_capacity(chunk.len());
        let mut providers = Vec::with_capacity(chunk.len());
        for plan in chunk {
            pool_ids.push(plan.pool_id);
            signers.push(plan.key.signer);
            providers.push(plan.key.provider);
        }
        // Bound the read: the alloy HTTP provider has no request timeout, so a hung
        // RPC would wedge the redeemer loop forever — the opposite of fail-open. A
        // timeout folds into the error arm and submits the unread tail unchanged
        // (degrade-and-continue, per `timed`); the default bound
        // (`DEFAULT_RPC_CALL_TIMEOUT`) applies.
        let builder = contract.getWatermarks(pool_ids, signers, providers);
        let paid = match timed(None, "pre-redeem getWatermarks", builder.call()).await {
            Ok(paid) => paid,
            Err(err) => {
                warn!(
                    stage = "reconcile",
                    error = %sanitize_err_chain(&err),
                    lanes = chunk.len(),
                    "pre-redeem watermark reconciliation failed; submitting on the contract's own no-op guard"
                );
                metrics.redemption_reconcile_failure();
                read_failed = true;
                break;
            }
        };
        // A well-behaved contract returns one amount per input triple, in input
        // order. Any other length means the decoder and the chain disagree about
        // the return shape, so the batch's values cannot be trusted to pair with
        // this chunk's plans — a long return may be offset, and dropping a lane
        // on a mis-paired watermark could forfeit real claim value at the next
        // shutdown sweep.
        // Keep only a short return's prefix, which is still positionally sound,
        // and stop either way; `reconcile_plans` keeps the untouched tail.
        if paid.len() != chunk.len() {
            warn!(
                stage = "reconcile",
                expected = chunk.len(),
                got = paid.len(),
                "watermark reconciliation returned a mismatched count; submitting the \
                 unreconciled lanes unchanged"
            );
            metrics.redemption_reconcile_failure();
            read_failed = true;
            if paid.len() < chunk.len() {
                onchain_paid.extend(paid.into_iter().map(U256::from));
            }
            break;
        }
        metrics.redemption_reconcile_ok();
        onchain_paid.extend(paid.into_iter().map(U256::from));
    }
    let (kept, skipped) = reconcile_plans(plans, &onchain_paid);
    if skipped > 0 {
        metrics.redemption_reconciled_skip_by(skipped);
    }
    (kept, read_failed)
}

/// Raise the lane rows to what a clean pre-submit `getWatermarks` read showed:
/// a kept lane's paid is `owed − unredeemed`, and a dropped lane is paid at
/// least its `owed`. A failed read records nothing, because its unread tail is
/// kept unchanged.
fn record_reconciled_paid(
    store: &dyn PoolStateStore,
    owed: &[(LaneKey, U256)],
    kept: &[PlannedLane],
    read_failed: bool,
) {
    if read_failed {
        return;
    }
    let kept: HashMap<LaneKey, &PlannedLane> = kept.iter().map(|plan| (plan.key, plan)).collect();
    for (key, owed) in owed {
        let paid = kept
            .get(key)
            .map_or(*owed, |plan| plan.owed.saturating_sub(plan.unredeemed));
        if !paid.is_zero() {
            record_paid(store, *key, paid);
        }
    }
}

/// Pure core of [`reconcile_onchain_watermarks`]: given each plan's freshly-read
/// on-chain paid watermark (parallel to `plans`, same order), drop every lane the
/// chain already shows settled to its claim value and recompute `unredeemed` for
/// the survivors from that fresh paid. Returns the kept lanes and the count
/// dropped. `onchain_paid` is a prefix of `plans`, in the same order: the caller
/// supplies a shorter slice when a batch errors or under-returns, and the
/// untouched tail is conservatively kept.
fn reconcile_plans(plans: Vec<PlannedLane>, onchain_paid: &[U256]) -> (Vec<PlannedLane>, u64) {
    let mut kept = Vec::with_capacity(plans.len());
    let mut skipped = 0u64;
    for (idx, mut plan) in plans.into_iter().enumerate() {
        let Some(&onchain) = onchain_paid.get(idx) else {
            // No reading for this lane (short slice): keep it unchanged — the
            // contract's own no-op guard remains the backstop.
            kept.push(plan);
            continue;
        };
        if onchain >= plan.owed {
            skipped += 1;
            debug!(
                pool_id = %plan.pool_id,
                signer = %plan.key.signer,
                onchain_paid = %onchain,
                owed = %plan.owed,
                "reconciliation: lane already settled on-chain, dropping from redeem batch"
            );
            continue;
        }
        // Recompute against the fresh on-chain paid so a lagging cache cannot push
        // this lane over the per-chunk floor on value the chain has already paid.
        plan.unredeemed = plan.owed.saturating_sub(onchain);
        kept.push(plan);
    }
    (kept, skipped)
}

/// Record a failed transaction's `outcome`, its hash when one was issued, and
/// an error status on its `onchain_tx` span.
fn record_tx_failure(span: &tracing::Span, outcome: &'static str, tx: Option<TxHash>) {
    if let Some(tx) = tx {
        span.record("tx", tracing::field::display(tx));
    }
    span.record("outcome", outcome);
    span.record("otel.status_code", "ERROR");
}

/// Read every pool of `plans` the projection holds no fresh read
/// of ([`PoolProjection::fresh`], [`read_pools`]), and drop each lane whose pool cannot pay now
/// ([`pool_is_redeemable`]). A lane on a pool that is closed or closing past its
/// deadline is rejected as `PoolClosed`, and would be rejected again on every
/// sweep. A live pool's read is at most one refresh interval
/// old, so a submit on it costs no read.
///
/// Fails closed: a lane whose pool is unknown after the reads (the read
/// faulted, was not sent, or the chain shows the pool absent or `Closed`) stays
/// out of this cycle and counts on `redemption_skipped_pool_unresolved`. A lane
/// whose pool resolved but cannot pay counts on `redemption_skipped_insolvent`.
/// A `Closed` pool is queued for lane cleanup. Returns the kept lanes, what
/// each of their pools has remaining by its last held read, and whether a read
/// faulted. A held read answers whatever its age, so after a fault the balance
/// can be old.
async fn resolve_unknown_pools<P: Provider + Clone>(
    contract: &PaymentPool::PaymentPoolInstance<P>,
    plans: Vec<PlannedLane>,
    pool_view: &PoolProjection,
    metrics: &Arc<Metrics>,
) -> (Vec<PlannedLane>, HashMap<PoolId, U256>, bool) {
    let unknown: Vec<PoolId> = plans
        .iter()
        .map(|plan| plan.pool_id)
        .filter(|pool_id| pool_view.fresh(*pool_id).is_none())
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    let read_failed = read_pools(contract, &unknown, pool_view).await;
    let now = unix_now();
    let mut kept = Vec::with_capacity(plans.len());
    let mut remaining = HashMap::new();
    let (mut unresolved, mut insolvent) = (0u64, 0u64);
    for plan in plans {
        match pool_view.snapshot(plan.pool_id) {
            None => unresolved = unresolved.saturating_add(1),
            Some(status) if !pool_is_redeemable(Some(status), now) => {
                insolvent = insolvent.saturating_add(1);
            }
            Some(status) => {
                remaining.insert(plan.pool_id, status.remaining);
                kept.push(plan);
            }
        }
    }
    if unresolved > 0 {
        metrics.redemption_skipped_pool_unresolved_by(unresolved);
    }
    if insolvent > 0 {
        metrics.redemption_skipped_insolvent_by(insolvent);
    }
    (kept, remaining, read_failed)
}

/// What the signer of `plan` can still be paid from its cap, once the
/// capability in the plan lands. The held read decides ([`PoolProjection`]):
/// `spent` only grows, so an older read can only state too much room, but a cap
/// that another node raised since shows on the next refresh. A signer with no
/// held read or no registration has no known limit.
fn cap_room(plan: &PlannedLane, pool_view: &PoolProjection, now: u64) -> U256 {
    let Some(mut auth) = pool_view.held_auth(plan.pool_id, plan.key.signer) else {
        return U256::MAX;
    };
    if let Some(reg) = &plan.register {
        let (cap, expiry) = unpack_terms(reg.terms);
        auth = auth.raised_by(cap, expiry);
    }
    match auth {
        SignerAuthorization::Unregistered => U256::MAX,
        SignerAuthorization::Registered { expiry, .. } if now >= expiry => U256::ZERO,
        SignerAuthorization::Registered { cap, spent, .. } => U256::from(cap.saturating_sub(spent)),
    }
}

/// Lower each lane's `unredeemed` to what a redemption can pay it now. The
/// contract pays `min(desired, cap − spent, remaining)`, so a lane is worth at
/// most its signer's [`cap_room`], and each pool's `remaining` goes to its lanes
/// from the largest such value down. A lane left with nothing drops until its
/// signer or its pool can pay it. Returns the kept lanes and the count dropped.
///
/// Call it after [`record_reconciled_paid`], which reads the paid watermark off
/// the uncapped `unredeemed`: a capped value there would record unpaid money as
/// paid.
fn cap_to_payable(
    mut plans: Vec<PlannedLane>,
    mut remaining: HashMap<PoolId, U256>,
    pool_view: &PoolProjection,
    now: u64,
) -> (Vec<PlannedLane>, u64) {
    let planned = plans.len();
    for plan in &mut plans {
        plan.unredeemed = plan.unredeemed.min(cap_room(plan, pool_view, now));
    }
    plans.sort_by_key(|plan| Reverse(plan.unredeemed));
    plans.retain_mut(|plan| {
        let Some(left) = remaining.get_mut(&plan.pool_id) else {
            return false;
        };
        plan.unredeemed = plan.unredeemed.min(*left);
        *left = left.saturating_sub(plan.unredeemed);
        !plan.unredeemed.is_zero()
    });
    let dropped = planned.saturating_sub(plans.len());
    (plans, dropped as u64)
}

/// Chunk planned lanes under the redemption floors + voucher-count cap and
/// submit each chunk ([`chunk_redemptions`]). Every caller passes the
/// configured floors, which config keeps above zero, so a sub-floor chunk
/// defers on every path — the hint, the self-tick and idle sweeps, and the
/// graceful-shutdown sweep alike. The chunk floor is per CHUNK, and value is
/// spread so dust rides alongside larger lanes: a sub-floor lane stays
/// unredeemed until its chunk's aggregate clears the chunk floor, until the
/// lane is idle and clears the idle floor, or until the pool owner reclaims it.
///
/// The floors gate the on-chain read too: unless an idle lane clears the idle
/// floor, it returns before [`reconcile_onchain_watermarks`] when the whole
/// set's cached `unredeemed` is below the chunk floor. The cached paid
/// watermark can only lag the chain, so a fresh read can only lower
/// `unredeemed`, and so can the signer's cap room and the pool's remaining
/// balance ([`cap_to_payable`]). No chunk after the reads can hold more than the
/// whole set.
/// The gate is on the total, not per chunk, because a lane the read drops can
/// shrink the chunk count and re-pack lanes from a failing chunk into one that
/// clears. A sub-floor hint therefore costs no `eth_call`. At a zero chunk
/// floor the gate always passes.
///
/// Floors the redeemed watermark first: flushes the lane store durable AFTER the
/// lanes were planned (their cumulative amounts already read) and BEFORE any
/// chunk goes on-chain, so a crash right after a submit still finds on-disk
/// `owed ≥ submitted` (`record` is monotone, so the flush persists at least every
/// value in the batch). The periodic sweep and hint path require this floor and
/// skip their submit on a failed flush (`strict_flush`); the shutdown sweep
/// redeems regardless, since forfeiting the claim across the stop is worse than
/// a bounded re-serve risk.
///
/// Returns whether the cycle hit a chain fault: a failed watermark read or a
/// chunk that did not land. A floor deferral, an empty chunk set and a failed
/// strict flush add no fault of their own; the flush is local to this node.
///
/// `signer` is the account that sends each `redeemMany`, the node's operator
/// key; the warnings of a chunk that did not land name it. A plan whose claim
/// the pool already rejected stays out of the cycle ([`RejectedClaims`]).
#[allow(clippy::too_many_arguments)]
async fn redeem_planned_lanes<P: Provider + Clone>(
    contract: &PaymentPool::PaymentPoolInstance<P>,
    store: &Arc<dyn PoolStateStore>,
    plans: Vec<PlannedLane>,
    signer: Address,
    floors: RedeemFloors,
    max_vouchers: usize,
    strict_flush: bool,
    metrics: &Arc<Metrics>,
    pool_view: &PoolProjection,
    recorder: &SettlementRecorder,
    rejected: &RejectedClaims,
) -> bool {
    let plans = rejected.hold_out(plans, metrics);
    // Apply the floors on the cached values before any chain read.
    if plans.is_empty()
        || (sum_unredeemed(&plans) < floors.chunk
            && !plans.iter().any(|plan| floors.idle_clears(plan)))
    {
        return false;
    }
    // Every submitted lane's pool must be known to the projection and able to
    // pay: a lane on a pool that is closed, or closing past its deadline, is
    // rejected as `PoolClosed` and spends gas for nothing.
    let (plans, remaining, resolve_failed) =
        resolve_unknown_pools(contract, plans, pool_view, metrics).await;
    // Last check before spending gas: reconcile against the on-chain watermark
    // and drop lanes the chain already shows settled, so a missed receipt or a
    // concurrent redeemer can never cost a no-op `redeemMany`.
    let owed: Vec<(LaneKey, U256)> = plans.iter().map(|plan| (plan.key, plan.owed)).collect();
    let (plans, read_failed) = reconcile_onchain_watermarks(contract, plans, metrics).await;
    record_reconciled_paid(store.as_ref(), &owed, &plans, read_failed);
    let read_failed = read_failed || resolve_failed;
    let (plans, unpayable) = cap_to_payable(plans, remaining, pool_view, unix_now());
    if unpayable > 0 {
        metrics.redemption_skipped_insolvent_by(unpayable);
    }
    let chunks = chunk_redemptions(plans, floors, max_vouchers);
    if chunks.is_empty() {
        return read_failed;
    }
    let span = tracing::info_span!("redeem_cycle", chunks = chunks.len(), strict_flush);
    async move {
        if !flush_store_durable(store, metrics, strict_flush).await && strict_flush {
            return read_failed;
        }
        let mut faulted = read_failed;
        for chunk in chunks {
            faulted |= submit_chunk(
                contract, store, chunk, signer, metrics, recorder, rejected, pool_view, 0,
            )
            .await;
        }
        faulted
    }
    .instrument(span)
    .await
}

/// Whether a failed `redeemMany` send was too big to accept: the transport
/// answered HTTP 413 (a gateway's body-size cap, often with an empty body), or
/// the error text names an oversize cause ([`is_oversize_send_err`]). The check
/// reads through the send-leg marker, so a marked and an unmarked failure
/// classify alike. A 5xx whose body says `request entity too large` (a proxy
/// that rewrote an upstream 413) matches on its text. A connection reset during
/// the upload carries no size signal and does not match.
fn is_oversize_send(err: &ContractError) -> bool {
    use alloy::transports::RpcError;

    let ContractError::TransportError(transport) = err else {
        return is_oversize_send_err(&err.to_string());
    };
    let inner = decdn_incentive::tx::SendLegFailure::from_transport_error(transport)
        .map_or(transport, decdn_incentive::tx::SendLegFailure::inner);
    let http_413 = matches!(
        inner,
        RpcError::Transport(kind) if kind.as_http_error().is_some_and(|http| http.status == 413)
    );
    http_413 || is_oversize_send_err(&err.to_string())
}

/// Whether a `redeemMany` send error text looks like "the transaction is too big
/// to include" — exceeding the block gas limit or the node/mempool
/// transaction-size cap — rather than a revert or a transient RPC fault: the text
/// half of [`is_oversize_send`]. Matched case-insensitively against a small set
/// of client markers. A false negative re-sends the chunk at full size on every
/// sweep, and its lanes stay unredeemed until
/// `blockchain.redeem_max_vouchers_per_tx` drops; the caller bounds retry depth,
/// so a false positive costs at most a bounded number of doomed smaller sends.
/// Whether a JSON-RPC error message carries the standard revert text: the
/// text half of [`is_revert_send`]. Matched case-insensitively.
fn is_revert_send_marker(msg: &str) -> bool {
    msg.to_ascii_lowercase().contains("execution reverted")
}

/// Whether a `redeemMany` send error is the pre-flight gas estimate
/// reverting. The node's wallet provider fills gas through
/// [`decdn_incentive::tx::GasHeadroomFiller`], which estimates before every
/// send, so a batch-wide revert fails here, with nothing broadcast and no gas
/// spent. Matched on the JSON-RPC answer only: revert data attached, the
/// standard revert code `3`, or the `execution reverted` text. It picks only
/// the warning a refused send logs.
fn is_revert_send(err: &ContractError) -> bool {
    use alloy::transports::RpcError;

    let ContractError::TransportError(RpcError::ErrorResp(resp)) = err else {
        return false;
    };
    resp.as_revert_data().is_some() || resp.code == 3 || is_revert_send_marker(&resp.message)
}

fn is_oversize_send_err(msg: &str) -> bool {
    const MARKERS: [&str; 5] = [
        "gas required exceeds",
        "exceeds block gas limit",
        "oversized data",
        "transaction too large",
        "request entity too large",
    ];
    let m = msg.to_ascii_lowercase();
    MARKERS.iter().any(|marker| m.contains(marker))
}

#[cfg(test)]
mod tests;
