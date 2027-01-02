//! On-chain `PaymentPool` buyer-side service (#744).
//!
//! The node is the *buyer* when it pulls content from an upstream provider on a
//! cache miss (ADR 003 § Node-to-node redemptions). It owns one `PaymentPool` and signs vouchers
//! against per-`(signer, provider)` lanes of that single pool: the deposit fans
//! out across every upstream it pays. This service owns the on-chain half of that
//! path that the off-chain voucher signer in [`decdn_client`] leaves
//! open:
//!
//! - **One-time USDC approval.** `openPool` escrows the deposit via
//!   `safeTransferFrom`, so the node holds a standing ERC-20 allowance for the
//!   `PaymentPool` contract. At bootstrap it reads the allowance and, if
//!   insufficient, issues a single unlimited `approve` (ADR 003 § Deposit
//!   Economics one-time-approval design).
//! - **Lazy open + reuse.** [`BuyerPoolService::open_or_reuse_pool`] returns a
//!   [`PoolContext`] pinned to the upstream provider (`with_provider`) and
//!   carrying the node's own self-issued capability (`with_capability`), for the
//!   requester to sign vouchers against. It reuses the single pool the node owns,
//!   or opens one on the first miss (lazy-on-first-miss). One pool amortizes the
//!   deposit + gas across many pulls to many providers.
//! - **Abandonment reclaim.** A background sweep completes the grace-window
//!   `reclaim` of the pool the store tracks once it is closed, refunding the
//!   residual and dropping the local record. It reads no other pool.
//!
//! Structurally this mirrors [`crate::payment_settlement::PoolSettlementService`]:
//! a generic-over-`Provider` struct that owns a background task and aborts it on drop.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use alloy::dyn_abi::Eip712Domain;
use alloy::eips::BlockId;
use alloy::primitives::{Address, TxHash, U256};
use alloy::providers::Provider;
use alloy::signers::local::PrivateKeySigner;
use anyhow::{Context, Result};
use decdn_incentive::erc20::Erc20;
use decdn_incentive::payment_pool::{PaymentPool, enumerate_owned_pools_at};
use decdn_incentive::tx::RECEIPT_TIMEOUT;
use decdn_incentive::{
    AdvanceOutcome, BuyerPoolState, BuyerPoolStore, Deployment, LaneKey, PoolId,
    PoolOpenFailureReason,
};
use futures_util::FutureExt;
use tokio_util::task::AbortOnDropHandle;
use tracing::{debug, error, info, warn};

use crate::metrics::Metrics;
use decdn_client::buyer_pool::{
    LOW_WATER_DIVISOR, NonceFloor, OpenUnconfirmed, OpenedPool, OwnedPayer, PoolNotOpen,
    ProgressWrite, TopUpUnconfirmed, WatermarkRow, ensure_allowance, open_pool,
    opened_from_receipt, recovery_amount, refill_amount, self_owned_lane_ctx, send_open_pool,
    send_top_up_at, top_up as pool_top_up, topped_up_effect, topped_up_from_receipt,
};
use decdn_client::{LocalPullFault, PoolContext, PoolReplaced, Recovery};
use decdn_common::redact::{sanitize_err_chain, sanitize_error_sources};

/// How often the reclaim sweep scans the node's pool for a completed close.
/// Pool lifetimes are long, so an hourly scan is ample — it matches the seller
/// expiry-sweep cadence.
const RECLAIM_SWEEP_INTERVAL: Duration = Duration::from_hours(1);

/// Bound on one lane's `getWatermark` read when the lane seeds from chain. The
/// read runs under that lane's seed lock and ahead of the pull's own budget,
/// so a hung RPC must not hold the lane's first pull open indefinitely.
const WATERMARK_READ_TIMEOUT: Duration = Duration::from_secs(10);

/// How often the open task re-reads the chain for an `openPool` whose outcome
/// it did not see ([`settle_unconfirmed_open`]). A tick reads each known
/// transaction's receipt, the block number, and one or two nonces. Once the
/// nonce is spent, a tick also reconciles, which reads `getPools` and one
/// `getPool` per owned pool. A reconciliation that cannot answer backs the
/// next one off, up to [`OPEN_RECONCILE_MAX_BACKOFF`]. The task holds the open
/// slot until a tick resolves the open.
const OPEN_RESOLVE_INTERVAL: Duration = Duration::from_secs(5);

/// The longest wait between two reconciliations of an unconfirmed `openPool`
/// whose nonce is spent ([`Settling`]). A reconciliation reads `getPools` and
/// one `getPool` per pool the owner has ever opened, so each one that cannot
/// answer doubles the wait before the next, from [`OPEN_RESOLVE_INTERVAL`] up
/// to this.
const OPEN_RECONCILE_MAX_BACKOFF: Duration = Duration::from_mins(5);

/// How often the open task repeats its warning while it holds the open slot
/// for an unconfirmed `openPool`.
const OPEN_UNRESOLVED_WARN_INTERVAL: Duration = Duration::from_mins(1);

/// The most `openPool` transactions at one nonce whose receipts the open task
/// reads. A re-send past it forgets the oldest; a forgotten one that mines
/// still resolves through its spent nonce and `getPools`.
const MAX_OPEN_TXS: usize = 4;

/// How often the funding task re-reads the chain for a `topUp` whose outcome
/// it did not see ([`settle_unconfirmed_top_up`]). A tick reads each known
/// transaction's receipt, the block number, and one or two nonces. Once the
/// nonce is spent, a tick reads the receipts again and `getPool` once.
const TOPUP_RESOLVE_INTERVAL: Duration = Duration::from_secs(5);

/// How often the funding task repeats its warning while it holds the top-up
/// slot for an unconfirmed `topUp`.
const TOPUP_UNRESOLVED_WARN_INTERVAL: Duration = Duration::from_mins(1);

/// The most `topUp` transactions at one nonce whose receipts the funding task
/// reads. A re-send past it forgets the oldest; a forgotten one that mines
/// still resolves through its spent nonce and the pool's deposit.
const MAX_TOPUP_TXS: usize = 4;

/// How many fresh `topUp`s one funding call sends after a `topUp` whose nonce
/// was spent with nothing escrowed ([`TopUpNonceLost`]). The node's redeemer
/// signs with the same key, so a fresh `topUp` can lose its nonce again; the
/// bound keeps a busy redeemer from holding the top-up slot without end.
const MAX_TOPUP_NONCE_LOST_RETRIES: u32 = 2;

/// How long the funding task waits before it sends a fresh `topUp` after one
/// lost its nonce, so a redemption sent beside it can reach the chain first.
const TOPUP_NONCE_LOST_BACKOFF: Duration = Duration::from_millis(250);

/// Bound on one try of the `getPool` read that precedes every `topUp`
/// ([`read_pool_before_top_up`]). The funding task holds the top-up slot while
/// it reads, so this read must not hang without end. It bounds only this read:
/// the allowance read, the send and the settle hold the slot too.
const TOPUP_POOL_READ_TIMEOUT: Duration = Duration::from_secs(10);

/// How long [`level_row_with_chain`] waits before it reads a pool the chain
/// holds no record of a second time. A lagging RPC catches up on a pool opened
/// moments ago within this wait.
const UNKNOWN_POOL_REREAD: Duration = Duration::from_secs(3);

/// A lane's seed queue: the lock the streams seeding one lane take in turn, and
/// the watermark read the first of them made, for the lane it read. The rest
/// reuse that read, so the chain is asked once per queue.
type SeedSlot = Arc<tokio::sync::Mutex<Option<(LaneKey, u64)>>>;

/// One stream's hold on a lane's [`SeedSlot`]. Dropping it removes the slot
/// from the map when no other stream holds the slot, so a lane that has
/// finished seeding, or whose pull was cancelled while it waited, leaves
/// nothing behind.
struct SeedTurn<'a> {
    slots: &'a Mutex<HashMap<LaneKey, SeedSlot>>,
    lane: LaneKey,
    slot: SeedSlot,
}

impl Drop for SeedTurn<'_> {
    fn drop(&mut self) {
        let mut slots = self
            .slots
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // Every holder clones the slot under this map lock, so the count read
        // here is exact: the map's handle plus this one means nobody waits.
        let last = Arc::strong_count(&self.slot) <= 2;
        if last
            && slots
                .get(&self.lane)
                .is_some_and(|held| Arc::ptr_eq(held, &self.slot))
        {
            slots.remove(&self.lane);
        }
    }
}

/// Typed sentinel: the caller's `open_or_reuse_pool` budget elapsed while the
/// pool open is still in flight. The open **keeps going** in a detached task; the
/// caller retries the next candidate and a later miss reuses the pool once it
/// lands (#1143).
#[derive(Debug)]
pub struct PoolOpenPending {
    /// How long the caller waited before giving up on the answer.
    pub waited: Duration,
}

impl std::fmt::Display for PoolOpenPending {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "buyer pool open still in flight after {:?}; retry",
            self.waited
        )
    }
}

impl std::error::Error for PoolOpenPending {}

/// Typed marker: an open failure this layer has already logged and metered, so
/// the caller-side classification ladder does not restate it.
#[derive(Debug)]
pub struct OpenReported;

impl std::fmt::Display for OpenReported {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "buyer pool open failure (already reported)")
    }
}

impl std::error::Error for OpenReported {}

/// The pools this process knows as this node's own: it opened or adopted them,
/// or read them from the chain under this node's address. Kept in memory only,
/// so a row from an earlier process stays unconfirmed until a read shows it.
///
/// A pool's record never leaves the chain, so an RPC that shows no record of a
/// pool in this set lags. Neither such a read ([`level_row_with_chain`]) nor a
/// `topUp` that reverts `PoolNotOpen` ([`recheck_refused_pool`]) opens a second
/// pool beside it: only a read that shows the pool closing or closed replaces
/// it.
///
/// A chain that lost the pool, after a reorg or a reset, looks the same. The
/// node does not recover from that by itself, and a restart, which clears this
/// set, does not change it. Bootstrap keeps the row
/// ([`OwnedPools::tracked_status`]), and only a funding recovery step replaces
/// its pool. That step needs an upstream that refuses `Unfunded`, and upstreams
/// answer `NotFound` for a pool with no record. The runbook says how an operator
/// moves the buyer store aside.
#[derive(Debug, Clone, Default)]
struct LivePools(Arc<Mutex<HashSet<PoolId>>>);

impl LivePools {
    /// Remember `pool_id` as this node's own.
    fn note(&self, pool_id: PoolId) {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(pool_id);
    }

    /// Whether this process knows `pool_id` as this node's own.
    fn saw(&self, pool_id: PoolId) -> bool {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains(&pool_id)
    }
}

type OpenOutcome = Result<(), Arc<anyhow::Error>>;
type SharedOpen = futures_util::future::Shared<BoxFuture<'static, OpenOutcome>>;
type TopUpOutcome = Result<TopUpLanded, Arc<anyhow::Error>>;
type SharedTopUp = futures_util::future::Shared<BoxFuture<'static, TopUpOutcome>>;
type BoxFuture<'a, T> = std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;

/// The result of a pool top-up: the pool's new total deposit, and how much the
/// top-up raised the local pool row's deposit.
///
/// `added` holds what the top-up escrowed and what the chain already held above
/// the row, because both are headroom the row did not have. It is zero when no
/// `topUp` was sent and the row already held the chain's deposit, or the pool did
/// not read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TopUpLanded {
    /// The pool's total deposit after the top-up, as the local pool row records it.
    pub new_deposit: U256,
    /// How much the row's deposit rose.
    pub added: U256,
    /// Whether the top-up sent a `topUp`. Without one, the row was credited at
    /// most with a deposit the chain already held.
    pub sent: bool,
}

/// Typed marker: a `topUp` mined, or may have mined, and its deposit is not credited
/// to the local pool row. The deposit is escrowed and untracked, so no caller that
/// waited on that `topUp` funds again on top of it. The next funding task reads the
/// pool first and credits the deposit ([`level_row_with_chain`]), once the store
/// takes writes and as long as it still tracks that pool. Once it tracks another
/// pool, or none, no funding task credits it: an operator closes and reclaims the
/// pool by its id.
#[derive(Debug)]
struct EscrowedUntracked;

impl std::fmt::Display for EscrowedUntracked {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "topUp escrowed, or may have escrowed, but not credited to the local pool row"
        )
    }
}

impl std::error::Error for EscrowedUntracked {}

/// Typed error: a `topUp`'s nonce is spent with no receipt in hand, and the
/// pool's deposit where it is spent shows that the `topUp` escrowed nothing.
/// Another transaction of the node key took the nonce, or the `topUp` mined and
/// reverted. Every copy of the `topUp` was signed at `nonce`, and `nonce` is
/// spent at `block`, so no copy can mine later. A fresh `topUp` at a later
/// nonce therefore cannot escrow twice, and [`fund_pool`] sends one.
///
/// The node's seller redeemer and its buyer `topUp` sign with one key, so a
/// `redeemMany` sent at the same moment as a `topUp` can take its nonce.
#[derive(Debug)]
struct TopUpNonceLost {
    /// The nonce the `topUp` was sent at.
    nonce: u64,
    /// The block where the nonce is spent and the deposit did not grow.
    block: u64,
    /// The pool's deposit at `block`.
    on_chain: U256,
    /// The row's deposit when the `topUp` was sized.
    baseline: U256,
    /// The error that left the `topUp` unconfirmed, sanitized.
    original: String,
}

impl std::fmt::Display for TopUpNonceLost {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "the topUp nonce {} is spent at block {} and the pool's deposit there ({}) is not \
             above the row's ({}), so the topUp escrowed nothing: {}",
            self.nonce, self.block, self.on_chain, self.baseline, self.original
        )
    }
}

impl std::error::Error for TopUpNonceLost {}

/// Typed marker: the pool did not read before a `topUp`, on both tries
/// ([`read_pool_before_top_up`]). Nothing is known about its chain state.
#[derive(Debug)]
struct PoolUnread;

impl std::fmt::Display for PoolUnread {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "could not read the pool before a topUp; no topUp is sent"
        )
    }
}

impl std::error::Error for PoolUnread {}

/// Who starts a funding `topUp`. The two size it by different rules
/// ([`top_up_size`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TopUpFunder {
    /// The proactive low-water refill. While it settles an unconfirmed
    /// `topUp`, a recovery top-up fails instead of joining it
    /// ([`BuyerPoolService::held_topup_error`]).
    Refill,
    /// A funding recovery step's top-up. A sibling fill's step waits for it
    /// ([`BuyerPoolService::recovery_in_flight`]).
    Recovery,
}

/// What a funding call gets from the `topUp` slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TopUpClaim {
    /// The call started a funding task.
    Spawned,
    /// The call joined the funding task this funder started.
    Joined(TopUpFunder),
}

impl TopUpClaim {
    /// Whether the claimed task decides by a recovery step's own rule: the
    /// recovery the caller spawned, or a sibling fill's. Its result is then
    /// final for the caller. A refill acts only below its low-water mark, so
    /// it can leave a pool short of what a recovery step tops up.
    const fn is_recovery(self) -> bool {
        matches!(self, Self::Spawned | Self::Joined(TopUpFunder::Recovery))
    }
}

/// The single in-flight funding `topUp`.
///
/// It records no amount. Every fill pays from one pool, and a recovery `topUp`
/// restores its whole working deposit. A refill's does too, less what an
/// overdrawn pool owes. So a caller that waited on a task that sent one sends
/// none of its own ([`recovery_top_up`]).
struct InFlightTopUp {
    fut: SharedTopUp,
    /// The pool this `topUp` escrows into. Only a caller for the same pool
    /// joins it or waits on it: its headroom cannot fund any other pool.
    pool_id: PoolId,
    /// Who started it.
    funder: TopUpFunder,
}

/// How many funding calls one recovery top-up makes before it gives up. A joined
/// refill that sends no `topUp`, or that fails, is followed by another call.
/// That call normally spawns, because the joined task frees the slot before its
/// result reaches any waiter. This bound stops a caller that keeps losing the
/// slot to other funders from looping without end.
const MAX_TOPUP_CALLS: u32 = 3;

/// Run one recovery top-up on `pool_id`.
///
/// `join_or_spawn()` joins the in-flight `topUp` or spawns a recovery one, or
/// fails without either.
///
/// - A recovery's result is final, whether this call spawned it or joined a
///   sibling fill's: it decides by the rule this caller would use. That holds
///   also when it adds nothing, because the pool then needs nothing.
/// - A joined refill that sent a `topUp` is final too. The `topUp` was sized
///   from the chain to restore the working deposit, less what an overdrawn pool
///   owes ([`top_up_size`]).
/// - A joined refill that sent no `topUp` decides nothing for this caller. It
///   found the pool above its low-water mark, and such a pool can still lack
///   enough for a recovery top-up, also after the refill credited a deposit the
///   row had missed. This asks again.
/// - A joined refill that failed is another funder's. This warns and asks
///   again ([`retryable_join_error`]).
///
/// # Errors
///
/// Propagates the error of a recovery, of any `topUp` whose deposit is escrowed
/// but untracked, and of a `join_or_spawn` call. Errors when
/// [`MAX_TOPUP_CALLS`] calls each joined a refill that failed or sent no
/// `topUp`: with the last one's failure, if it failed.
async fn recovery_top_up<F, Fut>(pool_id: PoolId, mut join_or_spawn: F) -> Result<TopUpLanded>
where
    F: FnMut() -> Result<(Fut, TopUpClaim)>,
    Fut: std::future::Future<Output = TopUpOutcome>,
{
    let mut last_err = None;
    for _ in 0..MAX_TOPUP_CALLS {
        let (fut, claim) = join_or_spawn()?;
        match fut.await {
            Ok(landed) if claim.is_recovery() || landed.sent => return Ok(landed),
            Ok(_) => {
                // This refill ended without an error, so it outdates an earlier
                // failure.
                last_err = None;
                debug!(%pool_id, "the joined refill sent no topUp; asking again");
            }
            Err(err) => last_err = Some(retryable_join_error(pool_id, err, claim)?),
        }
    }
    let Some(err) = last_err else {
        anyhow::bail!(
            "recovery top-up failed: other funders kept the top-up slot for {MAX_TOPUP_CALLS} calls"
        );
    };
    let failed = anyhow::anyhow!("recovery top-up failed: no joined topUp landed, last: {err:#}");
    // The recovery step answers a pool that accepts no more funds with a new
    // pool, so the marker rides out.
    Err(if err.downcast_ref::<PoolNotOpen>().is_some() {
        failed.context(PoolNotOpen)
    } else {
        failed
    })
}

/// Decide whether a failed `topUp` lets the recovery top-up try again. A joined
/// refill's failure is another funder's, so the caller funds with its own
/// `topUp` and gets the error back to report if every call fails.
///
/// # Errors
///
/// A recovery's failure is final, the caller's own and a sibling fill's alike.
/// So is an escrowed-but-untracked failure: the store did not take the credit,
/// so the write before a second `topUp` would fail too. `fund_pool` has already
/// graded that case into the error, tx and all, so there is nothing to
/// re-diagnose. So is a [`TopUpUnconfirmed`] failure: that `topUp` may still
/// mine, and a second one beside it escrows twice. `fund_pool` settles every
/// `TopUpUnconfirmed` before it returns, so this check guards any path that lets
/// one escape.
fn retryable_join_error(
    pool_id: PoolId,
    err: Arc<anyhow::Error>,
    claim: TopUpClaim,
) -> Result<Arc<anyhow::Error>> {
    if claim.is_recovery()
        || err.downcast_ref::<EscrowedUntracked>().is_some()
        || err.downcast_ref::<TopUpUnconfirmed>().is_some()
    {
        let failed = anyhow::anyhow!("recovery top-up failed: {err:#}");
        // A pool that accepts no more funds is what the recovery step answers
        // with a new pool, so the marker rides out of the shared future.
        return Err(if err.downcast_ref::<PoolNotOpen>().is_some() {
            failed.context(PoolNotOpen)
        } else {
            failed
        });
    }
    warn!(
        %pool_id,
        error = %sanitize_err_chain(&err),
        "recovery top-up: the joined topUp failed; funding with our own topUp"
    );
    Ok(err)
}

/// Un-`Arc` a shared open error into a fresh chain for one waiter, preserving the
/// typed markers ([`OpenReported`], [`LocalPullFault`], `PoolOpenFailureReason`)
/// the classifier downcasts on. A `Shared` future hands every waiter the same
/// `Arc<anyhow::Error>`; a waiter that needs an owned `anyhow::Error` rebuilds one
/// that keeps the markers rather than the concrete source.
fn rehydrate_open_error(err: &Arc<anyhow::Error>) -> anyhow::Error {
    let mut rebuilt = anyhow::anyhow!("{err:#}");
    if err.downcast_ref::<OpenReported>().is_some() {
        rebuilt = rebuilt.context(OpenReported);
    }
    if err.downcast_ref::<LocalPullFault>().is_some() {
        rebuilt = rebuilt.context(LocalPullFault);
    }
    if let Some(reason) = err.downcast_ref::<decdn_incentive::PoolOpenFailureReason>() {
        rebuilt = rebuilt.context(*reason);
    }
    rebuilt
}

/// RAII claim on the single-pool open (or top-up) slot: clears it when the task
/// that holds it ends (any path, including a panic unwind), so a wedged task can
/// never pin the slot shut. A poisoned lock is recovered into its inner value —
/// releasing the slot always wins over propagating the poison.
struct SlotGuard<T> {
    slot: Arc<Mutex<Option<T>>>,
}

impl<T> Drop for SlotGuard<T> {
    fn drop(&mut self) {
        *self
            .slot
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
    }
}

/// The `'static` slice of [`BuyerPoolService`] a detached funding task needs,
/// lifted off `&self` so the task can outlive any single caller.
struct FundingHandles<P: Provider + Clone + 'static> {
    contract: PaymentPool::PaymentPoolInstance<P>,
    store: Arc<dyn BuyerPoolStore>,
    rpc: P,
    token: Address,
    owner: Address,
    /// The chain and `PaymentPool` the pool row lives on.
    deployment: Deployment,
    payment_pool_addr: Address,
    /// The deposit every `topUp` restores the pool toward ([`top_up_size`]).
    working_deposit: U256,
    /// The pools no missing record replaces ([`level_row_with_chain`]).
    live_pools: LivePools,
    metrics: Arc<Metrics>,
    /// The top-up slot's hold, which [`settle_unconfirmed_top_up`] sets for as
    /// long as it runs.
    hold: SlotHold,
}

/// The pool's row, brought level with the chain before a `topUp`
/// ([`level_row_with_chain`]).
struct LeveledRow {
    /// The row as committed, with the chain's `totalRedeemed` folded into this
    /// copy only. It sizes the `topUp`.
    row: BuyerPoolState,
    /// How much the committed deposit rose to reach the chain's.
    growth: U256,
}

/// Read `pool_id` with `getPool`, and once more if the first try fails. Each try
/// is bounded by [`TOPUP_POOL_READ_TIMEOUT`].
///
/// # Errors
///
/// Both tries failed or ran past the bound, marked [`PoolUnread`].
async fn read_pool_before_top_up<P: Provider + Clone + 'static>(
    handles: &FundingHandles<P>,
    pool_id: PoolId,
) -> Result<PaymentPool::Pool> {
    let read = || async {
        tokio::time::timeout(
            TOPUP_POOL_READ_TIMEOUT,
            handles.contract.getPool(pool_id).call(),
        )
        .await
        .with_context(|| format!("getPool gave no answer within {TOPUP_POOL_READ_TIMEOUT:?}"))?
        .context("read the pool")
    };
    match read().await {
        Ok(pool) => Ok(pool),
        Err(err) => {
            debug!(
                %pool_id,
                error = %sanitize_err_chain(&err),
                "the pool read before a topUp failed; reading again"
            );
            read().await.context(PoolUnread)
        }
    }
}

/// Read `pool_id` from the chain and commit its deposit to the row, before a
/// `topUp` is sized or sent.
///
/// The write does two jobs. It credits a deposit the chain holds and the row
/// does not: a `topUp` that mined while the store refused the credit, or while
/// the node stopped. It also proves that the store can record the `topUp` that
/// follows, so it runs even when the row already holds the chain's deposit.
///
/// Only the funding task calls this, and only while none of its `topUp`s is
/// outstanding. The top-up slot admits one funding task, and only that task
/// raises a tracked row's deposit. So the growth never holds a `topUp` that
/// this process still has to credit, and nothing is credited twice. A read
/// from a lagging RPC backend shows less than the row holds and adds nothing.
///
/// The chain's `totalRedeemed` is not written. [`BuyerPoolState`] stores what
/// it holds above the lanes' recorded spend as spend of other lanes. When the
/// row's own lanes are behind, they catch up later, and the stored part would
/// then count twice and oversize every later `topUp`.
///
/// A pool the chain holds no record of is read once more after
/// [`UNKNOWN_POOL_REREAD`], because a lagging RPC can miss a pool opened
/// moments ago. Only a pool this process has not confirmed ([`LivePools`]) is
/// then replaced. A confirmed one exists, however far the RPC lags, so a
/// replacement would escrow a second working deposit beside it.
///
/// # Errors
///
/// Nothing may be sent after any of these:
///
/// - The pool did not read, marked [`PoolUnread`].
/// - The pool reads as another owner's, or both reads found no record of a pool
///   this process knows as its own.
/// - The pool is closing or closed, or both reads found no record of a pool
///   this process has not confirmed, marked [`PoolNotOpen`]: a new pool
///   replaces it.
/// - The store no longer tracks `pool_id`, or it refused the write.
async fn level_row_with_chain<P: Provider + Clone + 'static>(
    handles: &FundingHandles<P>,
    pool_id: PoolId,
) -> Result<LeveledRow> {
    let mut pool = read_pool_before_top_up(handles, pool_id).await?;
    // A pool the chain does not hold reads as zeroes, whose status is `Open`.
    if pool.owner == Address::ZERO {
        tokio::time::sleep(UNKNOWN_POOL_REREAD).await;
        pool = read_pool_before_top_up(handles, pool_id).await?;
    }
    if pool.owner == Address::ZERO {
        anyhow::ensure!(
            !handles.live_pools.saw(pool_id),
            "the chain shows no record of pool {pool_id}, which this node knows as its own, so \
             the RPC lags; no topUp is sent and no pool is opened. If the chain lost the pool, \
             after a reorg or a reset, a restart does not replace it: move the buyer store \
             aside as the runbook says"
        );
        return Err(anyhow::anyhow!(
            "the chain holds no record of pool {pool_id}; no topUp is sent"
        )
        .context(PoolNotOpen));
    }
    anyhow::ensure!(
        pool.owner == handles.owner,
        "getPool names {} as the owner of pool {pool_id}, not {}; no topUp is sent",
        pool.owner,
        handles.owner
    );
    handles.live_pools.note(pool_id);
    match pool.status {
        PaymentPool::Status::Open => {}
        PaymentPool::Status::Closing | PaymentPool::Status::Closed => {
            return Err(
                anyhow::anyhow!("pool {pool_id} is closing or closed; no topUp is sent")
                    .context(PoolNotOpen),
            );
        }
        PaymentPool::Status::__Invalid => {
            anyhow::bail!("getPool gives pool {pool_id} an unknown status; no topUp is sent");
        }
    }
    let on_chain = U256::from(pool.deposit);

    let mut row = handles
        .store
        .get_by_owner(handles.deployment, handles.owner)
        .context("read the pool row before a topUp; no topUp is sent")?
        .filter(|row| row.pool_id == pool_id)
        .with_context(|| {
            format!("the buyer store no longer tracks pool {pool_id}; no topUp is sent")
        })?;
    let growth = on_chain.saturating_sub(row.deposit);
    match handles
        .store
        .add_deposit(handles.deployment, handles.owner, pool_id, growth)
        .context(
            "the buyer store refused a write, so no topUp is sent; fix the store's disk and \
             restart the node",
        )? {
        decdn_incentive::DepositOutcome::Added(_) => {}
        other => anyhow::bail!(
            "the buyer store no longer tracks pool {pool_id} ({other:?}); no topUp is sent"
        ),
    }
    if !growth.is_zero() {
        info!(
            %pool_id, %on_chain, row = %row.deposit, %growth,
            "the chain held more than the pool row; credited the difference"
        );
    }
    row.reconcile_with_chain(on_chain, U256::from(pool.totalRedeemed));
    Ok(LeveledRow { row, growth })
}

/// How much a `topUp` for `funder` adds to the pool `row` describes: what the
/// funder's own rule finds missing. `row` is level with the chain
/// ([`level_row_with_chain`]), so no figure a caller read from the stored row
/// alone bounds it. Zero sends nothing.
fn top_up_size(row: &BuyerPoolState, working_deposit: U256, funder: TopUpFunder) -> U256 {
    match funder {
        TopUpFunder::Refill => refill_decision(row.deposit, row.pool_spend(), working_deposit),
        TopUpFunder::Recovery => recovery_decision(row.deposit, row.pool_spend(), working_deposit),
    }
}

/// Top the buyer pool `pool_id` up on-chain by what `funder`'s rule finds
/// missing, then credit the escrowed amount into the persisted
/// [`BuyerPoolState`] and return the new deposit. The shared funding kernel
/// behind both the proactive low-water refill and the funding recovery top-up
/// (#1146/#1530), so the allowance posture, the deposit-credit grading, and the
/// metering cannot drift apart.
///
/// Every `topUp` at a new nonce follows a fresh read of the pool and a
/// committed write of the row ([`level_row_with_chain`]), and is sized from the
/// two ([`top_up_size`]). A failed read or write sends nothing. So a store that
/// stops taking writes costs at most the one `topUp` whose credit it refused.
///
/// A pool that does not read ([`PoolUnread`]) ends the call as one that needs
/// nothing when the stored row shows nothing missing by `funder`'s rule. A fill
/// whose refusals are the upstreams' stale view then asks them again, rather
/// than ending on one RPC fault. Once the pool read in this call, the chain
/// decides, and a later failed read is an error whatever the row shows.
///
/// A `topUp` whose outcome this task did not see ([`TopUpUnconfirmed`]) keeps
/// the task, and so the top-up slot, until the chain resolves it
/// ([`settle_unconfirmed_top_up`]). Releasing the slot earlier lets the next
/// refill send a second `topUp` beside one that may still mine (#2489). A
/// process that stops while a `topUp` is pending forgets it, and the next
/// process can send one more beside it: the pool's deposit does not show a
/// `topUp` that has not mined.
///
/// Daemon posture: the `topUp` is sent against the standing unlimited allowance
/// granted at bootstrap, so the happy path issues no allowance read. Only a
/// `topUp` that reverts with an
/// [`AllowanceShortfall`](decdn_client::buyer_pool::AllowanceShortfall) (the
/// approval was revoked or never granted) is followed by an `approve` and a
/// second `topUp`, once per call. That `topUp` pins no nonce below the
/// [`NonceFloor`] the `approve` set, so a lagging RPC backend cannot make it
/// reuse the spent nonce.
///
/// A settle that finds the `topUp`'s nonce spent with nothing escrowed
/// ([`TopUpNonceLost`]) sends a fresh `topUp`, up to
/// [`MAX_TOPUP_NONCE_LOST_RETRIES`] times. No copy of the lost `topUp` can
/// mine, so the fresh one cannot escrow twice. The task keeps the top-up slot
/// across the retries, so a recovery step that joined it gets the retried
/// outcome and meters one recovery step.
///
/// # Errors
///
/// - The pool did not read and the row shows a shortfall, or the row write
///   before the `topUp` failed: nothing was sent. A deposit the row was
///   credited with by then stays credited.
/// - The allowance or `topUp` failed, or the settle found that the `topUp`
///   escrowed nothing on every try: the funds did not move.
/// - The pool no longer accepts funds, marked [`PoolNotOpen`]. A `topUp` that
///   reverts so is not enough: the chain is asked again, and a pool it shows
///   open, or a confirmed one it shows no record of, fails without the marker
///   ([`recheck_refused_pool`]).
/// - The `topUp` escrowed, or may have escrowed, and the local row is not
///   credited: marked [`EscrowedUntracked`]. The error names the tx, or the
///   nonce and block the escrow was read at when no receipt was read.
async fn fund_pool<P: Provider + Clone + 'static>(
    handles: &FundingHandles<P>,
    pool_id: PoolId,
    funder: TopUpFunder,
) -> Result<TopUpLanded> {
    // What the chain held above the row, over every read of this call.
    let mut grown = U256::ZERO;
    let mut chain_read = false;
    let mut retries = 0;
    let mut approved = false;
    let mut nonce_floor = None;
    loop {
        let row = match level_row_with_chain(handles, pool_id).await {
            Ok(LeveledRow { row, growth }) => {
                chain_read = true;
                grown = grown.saturating_add(growth);
                row
            }
            Err(err) => {
                // Once the pool read in this call, the row alone settles nothing.
                let settled = if chain_read {
                    None
                } else {
                    settle_unread(handles, pool_id, funder, &err)
                };
                return settled.ok_or_else(|| report_top_up_failure(handles, pool_id, None, err));
            }
        };
        let additional = top_up_size(&row, handles.working_deposit, funder);
        if additional.is_zero() {
            info!(
                %pool_id, ?funder, credited = %grown, deposit = %row.deposit,
                "buyer top-up: the pool needs no topUp; sent nothing"
            );
            return Ok(TopUpLanded {
                new_deposit: row.deposit,
                added: grown,
                sent: false,
            });
        }
        let sent = top_up_and_settle(handles, pool_id, additional, row.deposit, nonce_floor);
        let err = match sent.await {
            Ok(settled) => {
                return credit_settled_top_up(handles, pool_id, settled).map(|landed| {
                    TopUpLanded {
                        added: landed.added.saturating_add(grown),
                        ..landed
                    }
                });
            }
            Err(err) => err,
        };
        if !approved
            && err
                .downcast_ref::<decdn_client::buyer_pool::AllowanceShortfall>()
                .is_some()
        {
            approved = true;
            nonce_floor = ensure_allowance(
                &handles.rpc,
                handles.token,
                handles.owner,
                handles.payment_pool_addr,
                None,
            )
            .await
            .map_err(|err| report_top_up_failure(handles, pool_id, Some(additional), err))?;
            continue;
        }
        match err.downcast_ref::<TopUpNonceLost>() {
            Some(lost) if retries < MAX_TOPUP_NONCE_LOST_RETRIES => {
                retries += 1;
                handles.metrics.buyer_topup_nonce_lost();
                warn!(
                    %pool_id,
                    %additional,
                    nonce = lost.nonce,
                    block = lost.block,
                    retry = retries,
                    "buyer top-up: the topUp's nonce is spent and the topUp escrowed nothing, \
                     most often because a redemption took the nonce; sending a fresh topUp"
                );
                tokio::time::sleep(TOPUP_NONCE_LOST_BACKOFF).await;
            }
            _ => {
                let err = if err.downcast_ref::<PoolNotOpen>().is_some() {
                    recheck_refused_pool(handles, pool_id, &err).await
                } else {
                    err
                };
                return Err(report_top_up_failure(
                    handles,
                    pool_id,
                    Some(additional),
                    err,
                ));
            }
        }
    }
}

/// The error of a `topUp` that failed [`PoolNotOpen`] (`refused`), once the
/// chain is asked about the pool again. The contract gives that revert for a
/// pool it has no record of too, and an RPC that lags behind the pool's opening
/// has none. So the revert alone replaces no pool: the marker survives only
/// when [`level_row_with_chain`] gives it. Sends nothing.
async fn recheck_refused_pool<P: Provider + Clone + 'static>(
    handles: &FundingHandles<P>,
    pool_id: PoolId,
    refused: &anyhow::Error,
) -> anyhow::Error {
    let refusal = format!(
        "the topUp was refused because the pool is not open ({})",
        refused.root_cause()
    );
    match level_row_with_chain(handles, pool_id).await {
        Ok(_) => anyhow::anyhow!(
            "{refusal}, but the chain shows the pool open, so no other pool replaces it"
        ),
        Err(err) => err.context(refusal),
    }
}

/// The result of a funding call whose pool did not read (`err` is
/// [`PoolUnread`]), if `funder`'s rule finds nothing missing in the stored row
/// ([`top_up_size`]): the row's deposit, with nothing sent or added. `None` when
/// `err` is another error, or when the row lacks something, does not read, or
/// tracks another pool.
fn settle_unread<P: Provider + Clone + 'static>(
    handles: &FundingHandles<P>,
    pool_id: PoolId,
    funder: TopUpFunder,
    err: &anyhow::Error,
) -> Option<TopUpLanded> {
    err.downcast_ref::<PoolUnread>()?;
    let row = handles
        .store
        .get_by_owner(handles.deployment, handles.owner)
        .ok()
        .flatten()
        .filter(|row| {
            row.pool_id == pool_id && top_up_size(row, handles.working_deposit, funder).is_zero()
        })?;
    warn!(
        %pool_id, ?funder, deposit = %row.deposit,
        error = %sanitize_err_chain(err),
        "buyer top-up: the pool does not read, and its row shows nothing missing; sent nothing"
    );
    Some(TopUpLanded {
        new_deposit: row.deposit,
        added: U256::ZERO,
        sent: false,
    })
}

/// Send one `topUp` of `additional` on `pool_id` and learn what it escrowed:
/// from its receipt, or, when its outcome is unknown, from what the chain holds
/// above `baseline`, the row's deposit ([`settle_unconfirmed_top_up`]). Credits
/// nothing and meters nothing. The `topUp` pins no nonce below `nonce_floor`.
///
/// # Errors
///
/// As [`fund_pool`], before any credit. A spent nonce with nothing escrowed is
/// a [`TopUpNonceLost`], and a revert on the allowance an
/// [`AllowanceShortfall`](decdn_client::buyer_pool::AllowanceShortfall).
async fn top_up_and_settle<P: Provider + Clone + 'static>(
    handles: &FundingHandles<P>,
    pool_id: PoolId,
    additional: U256,
    baseline: U256,
    nonce_floor: Option<NonceFloor>,
) -> Result<SettledTopUp> {
    let topped_up = pool_top_up(
        &handles.contract,
        handles.owner,
        pool_id,
        additional,
        // The top-up slot, not a handle, holds an unconfirmed `topUp` until
        // `settle_unconfirmed_top_up` resolves it.
        None,
        // Bounded: a lapse is a `TopUpUnconfirmed` like a failed read, so
        // `settle_unconfirmed_top_up` takes over and keeps the top-up slot
        // until the chain resolves the `topUp`. That is also how a `topUp`
        // dropped from the mempool reaches the settle loop's re-send.
        Some(RECEIPT_TIMEOUT),
        nonce_floor,
    )
    .await
    // With no handle, nothing reads the pending entry the guard holds.
    .map(|(topped_up, _unrecorded)| SettledTopUp {
        credited: topped_up.credited,
        proof: TopUpProof::Receipt(topped_up.tx),
    });
    match topped_up {
        Err(err) => match err.downcast_ref::<TopUpUnconfirmed>().copied() {
            Some(unconfirmed) => {
                settle_unconfirmed_top_up(handles, pool_id, additional, baseline, unconfirmed, &err)
                    .await
            }
            None => Err(err),
        },
        settled => settled,
    }
}

/// Log and meter a funding task that escrowed nothing, and return its error.
/// `additional` is the `topUp`'s amount, or `None` when none was sized.
fn report_top_up_failure<P: Provider + Clone + 'static>(
    handles: &FundingHandles<P>,
    pool_id: PoolId,
    additional: Option<U256>,
    err: anyhow::Error,
) -> anyhow::Error {
    warn!(
        %pool_id,
        ?additional,
        error = %sanitize_err_chain(&err),
        "buyer top-up: topUp failed; pool not topped up"
    );
    handles.metrics.buyer_topup_failure();
    err
}

/// Credit what a funding `topUp` escrowed into the local pool row, and meter
/// the outcome.
///
/// # Errors
///
/// The row could not be credited: the deposit is escrowed and untracked,
/// marked [`EscrowedUntracked`], and the error names the tx, or the nonce and
/// block the escrow was read at, and says how to recover the deposit
/// ([`grade_top_up_credit`]).
fn credit_settled_top_up<P: Provider + Clone + 'static>(
    handles: &FundingHandles<P>,
    pool_id: PoolId,
    SettledTopUp { credited, proof }: SettledTopUp,
) -> Result<TopUpLanded> {
    // Credit the CHAIN-measured delta into the committed row inside one write txn,
    // so a concurrent settle cannot clobber the deposit or lose the top-up.
    // `add_deposit` splits its failures across two channels — a backend fault is
    // the `Err`, a committed-row mismatch (the row vanished or was replaced
    // during the RPC) is a non-`Added` `Ok`. Both mean the topUp landed and the
    // funds are escrowed-but-untracked, so both meter as a failure rather than
    // `buyer_topup_ok`, or an operator watching the failure metric would miss
    // stranded deposits (#1146 review). Grading both here is also what puts the
    // tx in the propagated error: `DepositOutcome` has nowhere to carry it.
    let outcome = handles
        .store
        .add_deposit(handles.deployment, handles.owner, pool_id, credited);
    match grade_top_up_credit(outcome, pool_id, credited, &proof) {
        Ok(new_deposit) => {
            handles.metrics.buyer_topup_ok();
            Ok(TopUpLanded {
                new_deposit,
                added: credited,
                sent: true,
            })
        }
        Err(err) => {
            error!(
                %pool_id,
                %credited,
                %proof,
                error = %format_args!("{err:#}"),
                "buyer top-up: topUp landed on-chain but the local pool row could not be \
                 credited; the deposit is ESCROWED AND UNTRACKED"
            );
            handles.metrics.buyer_topup_failure();
            Err(err.context(EscrowedUntracked))
        }
    }
}

/// Grade the local credit of what a funding `topUp` escrowed.
///
/// # Errors
///
/// Any outcome other than [`decdn_incentive::DepositOutcome::Added`]. The error
/// names `proof`, the handle an operator reconciles against, and how to recover
/// the deposit. A store that refused the write takes none until the node opens it
/// again. The next funding step then credits the deposit from the chain, as long
/// as the store still tracks the pool. No funding step credits a pool that the
/// store no longer tracks.
fn grade_top_up_credit(
    outcome: std::result::Result<
        decdn_incentive::DepositOutcome,
        decdn_incentive::store::StoreError,
    >,
    pool_id: PoolId,
    credited: U256,
    proof: &TopUpProof,
) -> Result<U256> {
    let by_id = format!(
        "recover it with `decdn pool close --pool-id {pool_id}` and, after the dispute window, \
         `decdn pool reclaim --pool-id {pool_id}`"
    );
    let cause = match outcome {
        Ok(decdn_incentive::DepositOutcome::Added(new_deposit)) => return Ok(new_deposit),
        Ok(other) => format!("the store no longer tracks the pool ({other:?}); {by_id}"),
        Err(err) => format!(
            "{err}; fix the store's disk and restart the node. The next funding step credits the \
             deposit while the store still tracks the pool; otherwise {by_id}"
        ),
    };
    Err(anyhow::anyhow!(
        "{} on-chain ({proof}) but the local record did not survive; the deposit is escrowed but \
         untracked: {cause}",
        topped_up_effect(pool_id, credited)
    ))
}

/// What a funding `topUp` escrowed into its pool.
struct SettledTopUp {
    /// The amount the pool's deposit grew by.
    credited: U256,
    /// How `credited` was established.
    proof: TopUpProof,
}

/// How a funding `topUp`'s escrow was established: what an operator reconciles
/// against if the local credit fails.
#[derive(Debug)]
enum TopUpProof {
    /// A `topUp` receipt was read, and its `PoolToppedUp` event names the amount.
    Receipt(TxHash),
    /// The `topUp`'s nonce was spent with no receipt in hand, and the pool's
    /// deposit at `block` stood above the row's. This happens when the
    /// `topUp`'s hash was never returned (a submit whose broadcast is unknown),
    /// was forgotten past [`MAX_TOPUP_TXS`], or its receipt was not yet
    /// readable on the RPC backend that answered.
    DepositGrowth {
        /// The nonce the `topUp` was sent at.
        nonce: u64,
        /// The block the nonce and the pool's deposit were read at.
        block: u64,
        /// The `topUp` transactions known at `nonce`, oldest first.
        known: Vec<TxHash>,
    },
}

impl std::fmt::Display for TopUpProof {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Receipt(tx) => write!(f, "tx {tx}"),
            Self::DepositGrowth {
                nonce,
                block,
                known,
            } => write!(
                f,
                "topUp nonce {nonce} spent at block {block} with no receipt read; known txs \
                 {known:?}"
            ),
        }
    }
}

/// Hold the top-up slot until the chain resolves `unconfirmed`, then report
/// what the `topUp` escrowed. `baseline` is the row's deposit as committed
/// before the send. The funding task runs this, so its
/// [`SlotGuard`] keeps the slot for as long as this waits, and no `topUp` at
/// another nonce is sent meanwhile. `handles.hold` marks the slot held and
/// publishes it on `decdn_buyer_topup_unresolved`. A refill for the same pool
/// joins this `topUp` and claims nothing, and a refill for another pool does
/// nothing. A funding recovery
/// step that finds the hold set fails at once
/// ([`BuyerPoolService::held_topup_error`]). A recovery step that joined before
/// this began waits for its outcome.
///
/// The slot is released only once a receipt is in hand, the nonce is spent, or
/// one block shows the nonce unspent and the pool closing or closed. A timer
/// never decides:
///
/// - A receipt for any known `topUp` sent at the nonce is its own record
///   ([`topped_up_from_receipt`]).
/// - A nonce the chain shows spent at block `B`, with no receipt in hand, means
///   the `topUp` has mined or never will. The pool's `deposit` at `B` then
///   answers. On-chain `deposit` only grows, and the row was level with it just
///   before the send ([`level_row_with_chain`]), so what the chain holds above
///   `baseline` is what escrowed. The settle reads no row, so a row replaced or
///   dropped meanwhile hides no escrow: its credit then fails as untracked
///   ([`credit_settled_top_up`]). Anything else that escrowed into the pool
///   since, such as a `topUp` sent from outside the node, is credited with it.
///   A load-balanced RPC backend that has not reached `B` fails the read, and
///   the next tick asks again.
/// - A pending transaction at the nonce may still mine, so the task waits. An
///   earlier nonce that is not confirmed makes it wait the same way: nothing at
///   the nonce can mine before it.
/// - A nonce that the account has reached and no transaction holds gets a
///   fresh `topUp` at that same nonce ([`send_top_up_at`]). Two transactions at
///   one nonce cannot both mine. A re-send that reverts [`PoolNotOpen`] ends
///   the settle once one block shows the nonce unspent and the pool not open:
///   no `topUp` can escrow into a pool that is not open, and a pool never
///   reopens. A re-send that reverts on the allowance sends an `approve` at
///   the nonce instead, which restores the allowance and fills the nonce.
///
/// A failed read and any other failed re-send wait for the next tick. A
/// warning repeats every [`TOPUP_UNRESOLVED_WARN_INTERVAL`] with the elapsed
/// time and the last thing the chain said.
///
/// # Errors
///
/// - A mined `topUp` reverted, or the nonce is spent and the pool's deposit
///   shows nothing escrowed. Neither carries the [`TopUpUnconfirmed`] marker,
///   because the outcome is known.
/// - A re-send reverted `PoolNotOpen`, and one block shows the nonce unspent
///   and the pool closing or closed: nothing escrowed, marked [`PoolNotOpen`].
///   [`fund_pool`] then reads the pool again, and only that read keeps the
///   marker that replaces the pool.
async fn settle_unconfirmed_top_up<P: Provider + Clone + 'static>(
    handles: &FundingHandles<P>,
    pool_id: PoolId,
    additional: U256,
    baseline: U256,
    unconfirmed: TopUpUnconfirmed,
    err: &anyhow::Error,
) -> Result<SettledTopUp> {
    let _held = handles.hold.hold(&handles.metrics);
    let started = tokio::time::Instant::now();
    let mut settling = TopUpSettling {
        pool_id,
        additional,
        baseline,
        nonce: unconfirmed.nonce,
        txs: unconfirmed.tx.into_iter().collect(),
        original: sanitize_err_chain(err),
    };
    warn!(
        %pool_id,
        nonce = settling.nonce,
        txs = ?settling.txs,
        error = %settling.original,
        "topUp outcome unknown; holding the top-up slot until the chain resolves it, so no \
         second topUp escrows beside it"
    );
    let mut ticker = tokio::time::interval(TOPUP_RESOLVE_INTERVAL);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut last_warned = started;
    let mut last_seen = String::from("no chain read has answered yet");
    loop {
        ticker.tick().await;
        if last_warned.elapsed() >= TOPUP_UNRESOLVED_WARN_INTERVAL {
            last_warned = tokio::time::Instant::now();
            warn!(
                %pool_id,
                nonce = settling.nonce,
                txs = ?settling.txs,
                elapsed = ?started.elapsed(),
                last = %last_seen,
                "still holding the top-up slot for an unconfirmed topUp; this node funds no \
                 buyer pool until the chain resolves it"
            );
        }
        match settling.tick(handles).await {
            Tick::Wait(seen) => last_seen = seen,
            Tick::Done(settled) => {
                let outcome = settle_outcome(&settled);
                info!(
                    %pool_id,
                    nonce = settling.nonce,
                    elapsed = ?started.elapsed(),
                    %outcome,
                    "unconfirmed topUp resolved"
                );
                return settled;
            }
        }
    }
}

/// What a settle's result says escrowed, for its log line.
fn settle_outcome(settled: &Result<SettledTopUp>) -> String {
    match settled {
        Ok(settled) => format!("escrowed {} ({})", settled.credited, settled.proof),
        Err(err) => format!("escrowed nothing: {}", sanitize_err_chain(err)),
    }
}

/// The funding task's state while it settles an unconfirmed `topUp`.
struct TopUpSettling {
    pool_id: PoolId,
    /// The amount every `topUp` of this settle requests.
    additional: U256,
    /// The row's deposit as committed before the `topUp` was sent.
    baseline: U256,
    /// The nonce every `topUp` of this settle is sent at.
    nonce: u64,
    /// The `topUp` transactions known at `nonce`, oldest first, at most
    /// [`MAX_TOPUP_TXS`].
    txs: Vec<TxHash>,
    /// The error that left the `topUp` unconfirmed, sanitized for logs and for
    /// the settle's own errors.
    original: String,
}

impl TopUpSettling {
    /// Read the chain once and act on what it says.
    async fn tick<P: Provider + Clone + 'static>(
        &mut self,
        handles: &FundingHandles<P>,
    ) -> Tick<SettledTopUp> {
        let resolution = match resolve_unconfirmed_tx(
            &handles.contract,
            handles.owner,
            self.nonce,
            &self.txs,
        )
        .await
        {
            Ok(resolution) => resolution,
            Err(err) => {
                let seen = format!("a chain read failed: {}", sanitize_err_chain(&err));
                debug!(nonce = self.nonce, last = %seen, "could not read the unconfirmed topUp's state");
                return Tick::Wait(seen);
            }
        };
        match resolution {
            NonceResolution::Pending => Tick::Wait("a pending transaction holds the nonce".into()),
            NonceResolution::Queued => {
                Tick::Wait("an earlier nonce of this account is not confirmed".into())
            }
            NonceResolution::Vacant => self.resend(handles).await,
            NonceResolution::Mined(receipt) => {
                let tx = receipt.transaction_hash;
                info!(nonce = self.nonce, %tx, "a topUp at the unconfirmed nonce mined");
                Tick::Done(
                    topped_up_from_receipt(
                        &receipt,
                        *handles.contract.address(),
                        self.pool_id,
                        self.additional,
                    )
                    .map(|topped_up| SettledTopUp {
                        credited: topped_up.credited,
                        proof: TopUpProof::Receipt(tx),
                    }),
                )
            }
            NonceResolution::NonceSpent { block } => self.spent(handles, block).await,
        }
    }

    /// Send a fresh `topUp` at the nonce no transaction holds.
    ///
    /// A re-send that reverts at gas estimation says the `topUp` cannot escrow
    /// now, but the original may still mine. Two reverts are acted on:
    ///
    /// - [`PoolNotOpen`]: the pool is confirmed closed at one block
    ///   ([`Self::confirm_closed`]) before the settle ends.
    /// - [`AllowanceShortfall`](decdn_client::buyer_pool::AllowanceShortfall):
    ///   an `approve` at the nonce restores the allowance
    ///   ([`Self::approve_at_nonce`]). A `topUp` at the nonce would revert on
    ///   the allowance anyway, so the `approve` ends the wait for the nonce
    ///   without letting a second `topUp` escrow.
    async fn resend<P: Provider + Clone + 'static>(
        &mut self,
        handles: &FundingHandles<P>,
    ) -> Tick<SettledTopUp> {
        match send_top_up_at(
            &handles.contract,
            handles.owner,
            self.pool_id,
            self.additional,
            self.nonce,
        )
        .await
        {
            Ok(tx) => {
                info!(
                    nonce = self.nonce,
                    %tx,
                    "no transaction holds the unconfirmed topUp's nonce; re-sent topUp at that \
                     nonce"
                );
                if self.txs.len() >= MAX_TOPUP_TXS {
                    self.txs.remove(0);
                }
                self.txs.push(tx);
                Tick::Wait(format!("re-sent topUp at the nonce as {tx}"))
            }
            Err(err) if err.downcast_ref::<PoolNotOpen>().is_some() => {
                self.confirm_closed(handles).await
            }
            Err(err)
                if err
                    .downcast_ref::<decdn_client::buyer_pool::AllowanceShortfall>()
                    .is_some() =>
            {
                self.approve_at_nonce(handles).await
            }
            Err(err) => {
                let seen = format!(
                    "no transaction holds the nonce, and the re-send failed: {}",
                    sanitize_err_chain(&err)
                );
                debug!(nonce = self.nonce, last = %seen, "could not re-send the topUp");
                Tick::Wait(seen)
            }
        }
    }

    /// End the settle once one block shows the nonce unspent and the pool not
    /// open, after a re-send reverted `PoolNotOpen`.
    ///
    /// The revert reads the head, and the nonce was read at an earlier block,
    /// so the original `topUp` may have mined between the two while the pool
    /// was still open. Reading both at one block `B` closes that gap: an
    /// unspent nonce at `B` means nothing at it mined by `B`, and anything
    /// that mines after `B` reverts, because a pool never reopens. A nonce
    /// spent at `B` waits for the next tick to resolve it, and a pool still
    /// open at `B` (a lagging RPC backend) waits too.
    async fn confirm_closed<P: Provider + Clone + 'static>(
        &self,
        handles: &FundingHandles<P>,
    ) -> Tick<SettledTopUp> {
        let nonce = self.nonce;
        let provider = handles.contract.provider();
        let read = async {
            let block = provider
                .get_block_number()
                .await
                .context("read the block number")?;
            let confirmed = provider
                .get_transaction_count(handles.owner)
                .number(block)
                .await
                .context("read the confirmed nonce")?;
            let pool = handles
                .contract
                .getPool(self.pool_id)
                .call()
                .block(BlockId::Number(block.into()))
                .await
                .context("read the pool's status")?;
            anyhow::Ok((block, confirmed, pool.status))
        };
        match read.await {
            Err(err) => {
                let seen = format!(
                    "a re-send reverts PoolNotOpen, and confirming it failed: {}",
                    sanitize_err_chain(&err)
                );
                debug!(nonce, last = %seen, "could not confirm the pool is closed");
                Tick::Wait(seen)
            }
            Ok((block, confirmed, _)) if confirmed > nonce => Tick::Wait(format!(
                "a re-send reverts PoolNotOpen, and the nonce is spent at block {block}"
            )),
            Ok((block, _, PaymentPool::Status::Closing | PaymentPool::Status::Closed)) => {
                Tick::Done(Err(anyhow::anyhow!(
                    "the topUp nonce {nonce} is unspent at block {block}, where the pool is no \
                     longer open, so the topUp escrowed nothing: {}",
                    self.original
                )
                .context(PoolNotOpen)))
            }
            Ok((block, ..)) => Tick::Wait(format!(
                "a re-send reverts PoolNotOpen, but the pool reads open at block {block}"
            )),
        }
    }

    /// Send an unlimited USDC `approve` at the nonce, after a re-send reverted
    /// on the allowance. It restores the daemon's standing allowance, and it
    /// fills the nonce, so the chain then resolves it and the deposit shows
    /// whether the original `topUp` escrowed.
    async fn approve_at_nonce<P: Provider + Clone + 'static>(
        &self,
        handles: &FundingHandles<P>,
    ) -> Tick<SettledTopUp> {
        let nonce = self.nonce;
        match Erc20::new(handles.token, handles.contract.provider().clone())
            .approve(handles.payment_pool_addr, U256::MAX)
            .from(handles.owner)
            .nonce(nonce)
            .send()
            .await
        {
            Ok(pending) => {
                let tx = *pending.tx_hash();
                info!(
                    nonce,
                    %tx,
                    "a topUp re-send reverts on the allowance; sent approve at the unconfirmed \
                     topUp's nonce"
                );
                Tick::Wait(format!(
                    "a re-send reverts on the allowance; sent approve {tx} at the nonce"
                ))
            }
            Err(err) => {
                let seen = format!(
                    "a re-send reverts on the allowance, and the approve at the nonce failed: {}",
                    sanitize_error_sources(&err)
                );
                debug!(nonce, last = %seen, "could not send the approve");
                Tick::Wait(seen)
            }
        }
    }

    /// Compare the pool's deposit at `block`, where the nonce is spent, with
    /// the row's deposit before the `topUp` was sent: what the chain holds above
    /// it is what escrowed.
    async fn spent<P: Provider + Clone + 'static>(
        &self,
        handles: &FundingHandles<P>,
        block: u64,
    ) -> Tick<SettledTopUp> {
        let nonce = self.nonce;
        let baseline = self.baseline;
        let pool = match handles
            .contract
            .getPool(self.pool_id)
            .call()
            .block(BlockId::Number(block.into()))
            .await
        {
            Ok(pool) => pool,
            Err(err) => {
                let seen = format!(
                    "the nonce is spent at block {block}, but getPool there failed: {}",
                    sanitize_error_sources(&err)
                );
                debug!(nonce, last = %seen, "could not read the pool's deposit");
                return Tick::Wait(seen);
            }
        };
        let on_chain = U256::from(pool.deposit);
        let escrowed = on_chain.saturating_sub(baseline);
        if escrowed.is_zero() {
            return Tick::Done(Err(anyhow::Error::new(TopUpNonceLost {
                nonce,
                block,
                on_chain,
                baseline,
                original: self.original.clone(),
            })));
        }
        if escrowed == self.additional {
            info!(
                pool_id = %self.pool_id, nonce, block, %on_chain, row = %baseline, %escrowed,
                "an unconfirmed topUp escrowed, read from the pool's deposit growth"
            );
        } else {
            warn!(
                pool_id = %self.pool_id, nonce, block, %on_chain, row = %baseline, %escrowed,
                requested = %self.additional,
                "the pool's deposit grew by other than the topUp's request; crediting the \
                 growth, which brings the row level with the chain"
            );
        }
        Tick::Done(Ok(SettledTopUp {
            credited: escrowed,
            proof: TopUpProof::DepositGrowth {
                nonce,
                block,
                known: self.txs.clone(),
            },
        }))
    }
}

/// The proactive low-water top-up amount for a reused pool (#1146, #1103):
/// `U256::ZERO` when the remaining deposit still has headroom, else the amount
/// that restores it to the `working_deposit` target — the deposit a proven-good
/// pool refills toward — with the trigger at `working_deposit / LOW_WATER_DIVISOR`
/// (20% remaining). `spent` is the pool's spend as its row knows it
/// ([`BuyerPoolState::pool_spend`]), so the remaining spendable is
/// `deposit - spent`. Pure so the policy is unit-testable; the shared
/// [`refill_amount`] kernel is the same one the CLI fetch auto-refill uses.
fn refill_decision(deposit: U256, spent: U256, working_deposit: U256) -> U256 {
    let low_water = working_deposit / U256::from(LOW_WATER_DIVISOR);
    refill_amount(deposit, spent, working_deposit, low_water)
}

/// The funding recovery step's top-up amount for a pool (ADR 003 § Funding
/// recovery): what `deposit` less `spent` lacks of `working_deposit`, plus the
/// overdraft, or `U256::ZERO` when that is less than a fifth of
/// `working_deposit`. The shared [`recovery_amount`] kernel is the one the
/// client's recovery step uses.
fn recovery_decision(deposit: U256, spent: U256, working_deposit: U256) -> U256 {
    recovery_amount(
        deposit.saturating_sub(spent),
        spent.saturating_sub(deposit),
        working_deposit,
    )
}

/// Build the [`PoolContext`] paying `provider_addr` from this pool's state,
/// resuming the lane at its recorded cumulative totals ([`self_owned_lane_ctx`]).
/// The node key both owns the pool and signs its lanes ([`OwnedPayer::sole`]):
/// one daemon runs per node data dir, so its lanes have one signer.
///
/// # Errors
///
/// Propagates a signing error from the owner signer while issuing the capability.
fn pin_ctx(
    state: &BuyerPoolState,
    signer: &Arc<PrivateKeySigner>,
    voucher_domain: &Eip712Domain,
    provider_addr: Address,
) -> Result<PoolContext> {
    let lane = LaneKey {
        pool_id: state.pool_id,
        signer: signer.address(),
        provider: provider_addr,
    };
    let (prior_bytes, prior_amount) = state
        .lane_progress(lane)
        .map_or((U256::ZERO, U256::ZERO), |p| (p.last_bytes, p.last_amount));
    self_owned_lane_ctx(
        state,
        &OwnedPayer::sole(Arc::clone(signer)),
        voucher_domain,
        provider_addr,
        prior_bytes,
        prior_amount,
    )
}

/// Buyer-side `PaymentPool` service. Generic over the alloy [`Provider`] (a
/// wallet-filled provider is required for the `approve` / `openPool` / `topUp` /
/// `closePool` / `reclaim` write paths). Cheap to construct; owns its background
/// reclaim task.
pub struct BuyerPoolService<P: Provider + Clone + 'static> {
    contract: PaymentPool::PaymentPoolInstance<P>,
    store: Arc<dyn BuyerPoolStore>,
    signer: Arc<PrivateKeySigner>,
    /// The chain and `PaymentPool` this service buys on. Every buyer row it opens
    /// or adopts carries it, and every row it reuses must match it.
    deployment: Deployment,
    /// The voucher EIP-712 domain of [`Self::deployment`].
    voucher_domain: Eip712Domain,
    token: Address,
    owner: Address,
    /// The deposit a fresh `openPool` escrows, and the target a reused pool's
    /// low-water refill tops up toward (see [`refill_decision`]). The shared pool
    /// is fully withdrawable, so the open escrows the working deposit directly.
    working_deposit: U256,
    /// The single in-flight `openPool`, if one is running (#1143). A concurrent
    /// [`Self::open_or_reuse_pool`] that arrives mid-open JOINS it rather than
    /// escrowing a second deposit. `None` when no open is running. The open
    /// counts as running until its outcome is known, including while
    /// [`settle_unconfirmed_open`] waits on an unconfirmed `openPool` (#2415).
    open_in_flight: Arc<Mutex<Option<SharedOpen>>>,
    /// Whether the running open waits on an unconfirmed `openPool`, so callers
    /// fail fast instead of joining it.
    open_hold: SlotHold,
    /// The single in-flight funding `topUp`, if one is running (#1146/#1530). Both
    /// the proactive low-water refill and the funding recovery top-up dedup here,
    /// so the two legs racing on the one pool cannot double-escrow one shortfall. The
    /// slot records its pool, so a caller for another pool neither joins nor spawns.
    topup_in_flight: Arc<Mutex<Option<InFlightTopUp>>>,
    /// Whether the funding task settles its unconfirmed `topUp`
    /// ([`settle_unconfirmed_top_up`]), so a funding recovery step fails fast
    /// instead of joining it or waiting for it.
    topup_hold: SlotHold,
    /// One [`SeedSlot`] per lane that a stream is seeding from chain
    /// ([`Self::reseed_lane_from_chain`]), so the streams that find one lane
    /// missing at the same time read its watermark once. A lane's slot never
    /// blocks another lane's seed, which matters after a buyer-table schema
    /// bump, when every lane seeds at once. A slot leaves the map with the last
    /// stream queued on it ([`SeedTurn`]), so the map holds only lanes being
    /// seeded now.
    seed_slots: Mutex<HashMap<LaneKey, SeedSlot>>,
    /// The pools this process knows as its own. A funding recovery step
    /// replaces none of them for a missing chain record.
    live_pools: LivePools,
    metrics: Arc<Metrics>,
    _reclaimer: AbortOnDropHandle<()>,
}

impl<P: Provider + Clone + 'static> BuyerPoolService<P> {
    /// Bootstrap the service: self-check the contract, read the immutable USDC
    /// token, issue the one-time USDC approval if requested, and spawn the
    /// reclaim sweep.
    ///
    /// `deployment` is the chain and `PaymentPool` the service buys on; the
    /// voucher EIP-712 domain derives from it. `working_deposit` is the deposit a
    /// fresh open escrows and the target a reused pool's low-water refill tops it
    /// up toward.
    ///
    /// # Errors
    ///
    /// Returns an error if the `usdc()` self-check call fails (a bad
    /// `payment_pools` entry or an unreachable RPC), if the persisted buyer
    /// pools cannot be loaded, or if the one-time approval transaction fails.
    /// The runtime treats the error as non-fatal: the node serves, and only its
    /// paid node-to-node cache-miss leg is off.
    #[allow(clippy::too_many_arguments)]
    pub async fn bootstrap(
        provider: P,
        deployment: Deployment,
        owner: Address,
        store: Arc<dyn BuyerPoolStore>,
        signer: Arc<PrivateKeySigner>,
        working_deposit: U256,
        ensure_max_approval: bool,
        metrics: Arc<Metrics>,
        wallet: Arc<BuyerWallet>,
    ) -> Result<Self> {
        let payment_pool_addr = deployment.payment_pool;
        let contract = PaymentPool::new(payment_pool_addr, provider.clone());

        let token = contract
            .usdc()
            .call()
            .await
            .with_context(|| format!("PaymentPool.usdc() self-check at {payment_pool_addr}"))?;

        if ensure_max_approval {
            // Daemon posture: an unlimited (`None`) standing approval for a
            // long-lived node, avoiding re-approve churn across many miss pulls.
            ensure_allowance(&provider, token, owner, payment_pool_addr, None).await?;
        }

        let load = store.load_all().context("hydrate persisted buyer pools")?;
        metrics.buyer_pool_store_skipped_undecodable_records(load.skipped.len());

        let reconciled = reconcile_with_chain(
            &contract,
            deployment,
            &store,
            owner,
            token,
            ReconcileRun::Bootstrap,
            &metrics,
        )
        .await;
        let live_pools = LivePools::default();
        if let Reconciled::Adopted(pool_id) | Reconciled::KeptTracked(pool_id) = reconciled {
            live_pools.note(pool_id);
        }
        info!(
            %payment_pool_addr,
            chain_id = deployment.chain_id,
            %token,
            %owner,
            tracked = load.pools.len(),
            ?reconciled,
            "BuyerPoolService bootstrap complete"
        );

        publish_buyer_wallet_usdc(&provider, token, owner, &metrics, &wallet).await;

        let reclaimer = tokio::spawn(reclaim_loop(
            contract.clone(),
            Arc::clone(&store),
            deployment,
            owner,
            token,
            live_pools.clone(),
            Arc::clone(&metrics),
            wallet,
        ));

        Ok(Self {
            contract,
            store,
            signer,
            deployment,
            voucher_domain: deployment.voucher_domain(),
            token,
            owner,
            working_deposit,
            open_in_flight: Arc::new(Mutex::new(None)),
            open_hold: SlotHold::open(),
            topup_in_flight: Arc::new(Mutex::new(None)),
            topup_hold: SlotHold::top_up(),
            seed_slots: Mutex::new(HashMap::new()),
            live_pools,
            metrics,
            _reclaimer: AbortOnDropHandle::new(reclaimer),
        })
    }

    /// Load the node's pool, reporting a store fault at the severity it deserves —
    /// a node that cannot read its pool store can pay no one, so the fault is
    /// metered and marked [`OpenReported`] + [`LocalPullFault`] (node-wide, ours),
    /// not restated as an ordinary skipped candidate.
    ///
    /// The read names the service's deployment, so a row on another
    /// `PaymentPool` deployment is another key and reads as no row, which sends
    /// the caller down the lazy-open path.
    fn reuse_or_report(&self) -> Result<Option<BuyerPoolState>> {
        self.store
            .get_by_owner(self.deployment, self.owner)
            .map_err(|err| {
                self.metrics.node_pull_pool_open_failure();
                error!(
                    error = %format_args!("{err:#}"),
                    "buyer pool store read failed; this node can neither open nor reuse its \
                     payment pool until the store recovers"
                );
                anyhow::Error::new(err)
                    .context("look up the node's buyer pool")
                    .context(OpenReported)
                    .context(LocalPullFault)
            })
    }

    /// Return a [`PoolContext`] for paying `provider_addr`, pinned to that
    /// provider and carrying the node's self-issued capability: reuse the single
    /// pool the node owns, or lazily open one.
    ///
    /// A freshly-opened pool escrows the service's `working_deposit`; on reuse
    /// that deposit is ignored (a low-water refill tops a live pool up instead).
    ///
    /// # Bounding (#1143)
    ///
    /// `budget` bounds how long the CALLER waits — not how long the open runs. When
    /// it expires this returns [`PoolOpenPending`] and the open **keeps going** in
    /// a detached task: a broadcast `openPool` tx that is dropped mid-flight would
    /// escrow a deposit against a pool nobody tracks, so the open is never
    /// cancelled, only stopped-waiting-on. The next miss reuses it once it lands.
    ///
    /// # Unconfirmed opens (#2415)
    ///
    /// An `openPool` whose submit or receipt failed may still mine, so the open
    /// task holds the slot until the chain resolves it. That can take as long
    /// as the chain takes, and no pool opens meanwhile, so a caller that finds
    /// the slot held, or sees it become held while it waits, fails at once
    /// instead of waiting out `budget`.
    ///
    /// # Errors
    ///
    /// [`PoolOpenPending`] when `budget` expires with the open still running.
    /// A node-wide [`LocalPullFault`] while the open slot is held for an
    /// unconfirmed `openPool`. Otherwise: store errors, any failure of the
    /// `openPool` transaction (submit or revert — carrying a
    /// [`decdn_incentive::PoolOpenFailureReason`] the caller can `downcast_ref`
    /// — or, for an unconfirmed one, the chain's answer that it escrowed
    /// nothing), or a capability-signing fault.
    pub async fn open_or_reuse_pool(
        &self,
        provider_addr: Address,
        budget: Duration,
    ) -> Result<PoolContext> {
        let (state, reused) = self.live_pool(budget).await?;
        // A fresh pool has no lane to seed; a reused one may hold this lane's
        // watermark only on chain.
        let state = if reused {
            self.reseed_lane_from_chain(state, provider_addr).await?
        } else {
            state
        };
        pin_ctx(&state, &self.signer, &self.voucher_domain, provider_addr)
    }

    /// Return the [`PoolContext`] a discovery open sends: the node's pool, its
    /// lane key and its self-issued capability, pinned to no provider. Opens or
    /// reuses the pool exactly as [`Self::open_or_reuse_pool`] does, and seeds
    /// no lane: a discovery open pays nothing, and the pull that adopts its
    /// stream pays through the lane the provider's own context seeds.
    ///
    /// # Errors
    ///
    /// The pool-open errors of [`Self::open_or_reuse_pool`], or a
    /// capability-signing fault.
    pub async fn discovery_ctx(&self, budget: Duration) -> Result<PoolContext> {
        let (state, _) = self.live_pool(budget).await?;
        pin_ctx(&state, &self.signer, &self.voucher_domain, Address::ZERO)
    }

    /// The live pool row: reused (`true`), or opened under `budget` (`false`).
    /// The bounds and errors are [`Self::open_or_reuse_pool`]'s.
    async fn live_pool(&self, budget: Duration) -> Result<(BuyerPoolState, bool)> {
        // Fast path: reuse the live pool. A below-low-water pool kicks off a
        // detached refill (#1146) and hands THIS pull the current deposit
        // immediately — the refill must not sit in the hot path behind an on-chain
        // `topUp`.
        if let Some(state) = self.reuse_or_report()? {
            self.spawn_refill_if_low(&state);
            return Ok((state, true));
        }

        let open = self.unless_held(self.join_or_spawn_open(None));

        match tokio::time::timeout(budget, open).await {
            // Still running. The task owns the tx; hand the caller a typed "not
            // yet" so it can move to the next candidate.
            Err(_) => Err(anyhow::Error::new(PoolOpenPending { waited: budget })),
            Ok(None) => Err(self.held_open_error()),
            Ok(Some(Err(err))) => Err(rehydrate_open_error(&err)),
            // The task persisted the pool before it signalled, so re-reading the
            // store is how we collect the result — the same read a later reuse does.
            Ok(Some(Ok(()))) => {
                let state = self.reuse_or_report()?.ok_or_else(|| {
                    self.metrics.node_pull_pool_open_failure();
                    error!(
                        "buyer pool opened on-chain but is not present in the store; its deposit \
                         is ESCROWED AND UNTRACKED"
                    );
                    anyhow::anyhow!(
                        "buyer pool opened but is not present in the store (store/chain disagree?)"
                    )
                    .context(OpenReported)
                    .context(LocalPullFault)
                })?;
                Ok((state, false))
            }
        }
    }

    /// Seed a lane's committed progress from the chain when this node has no
    /// local record of it, returning the state `pin_ctx` should pin.
    ///
    /// `PoolLedger` treats the pinned priors as an *offset*: it signs
    /// `prior + accrued`. A lane the node has paid on before therefore has to
    /// resume from what that lane was already paid, and the buyer store is the
    /// only thing that remembers it. Resuming a known lane from zero signs
    /// cumulatives at or below the contract's watermark, which `redeemMany`
    /// treats as transient-empty and pays nothing for — the node would stream
    /// real bytes and buy none of them.
    ///
    /// Reached whenever the local record is missing and the chain's is not: a
    /// buyer-table schema bump, which renames the table, so bootstrap adopts the
    /// on-chain pool with no lanes, or a deleted or partially-restored store. A
    /// lane seeds on its first use, which can come long after the restart.
    /// `seed_progress` is monotone, so a lane the node is already ahead of keeps
    /// its local watermark, and a lane new to an adopted row takes its watermark
    /// out of the row's redeemed spend ([`BuyerPoolState::seed_lane`]).
    /// Concurrent streams that find one lane missing seed it once
    /// ([`Self::seed_slots`]). They share one watermark read, a zero read
    /// included, so a burst of first pulls costs one `getWatermark`.
    ///
    /// The chain's watermark counts *redeemed* vouchers only. A provider that
    /// holds a later voucher is ahead of the seed by at most its own redemption
    /// threshold. Its rejections of this node's vouchers below that anchor carry
    /// the anchor. The pull moves the lane's ledger to that anchor and resumes
    /// (ADR 005, `AmountRegression`). The anchor is a voucher this node signed,
    /// so the move never pays more than the node signed for. The chain holds no
    /// byte count, so the lane's own byte statistic starts at zero.
    ///
    /// **A failed read refuses the pull.** Resuming the lane from zero is not a
    /// recoverable degradation: the first pull persists its own progress on every
    /// exit path (`SettleOnDrop`), so a zero-resumed lane gains a local row, the
    /// `lane_progress` guard above then matches, and this reseed never runs for
    /// that provider again. One transient RPC blip would strand the lane below
    /// the chain watermark until it climbed back organically — one rejected
    /// voucher at a time. A node that cannot read a lane's watermark cannot price
    /// that lane, so it refuses rather than delivering bytes it cannot buy. A
    /// read that runs past [`WATERMARK_READ_TIMEOUT`] fails the same way.
    ///
    /// The refusal is [`LocalPullFault`]: the failure is this node's chain lane,
    /// not the upstream's, so the classifier exonerates the peer and refuses
    /// instead of reporting the blob absent.
    ///
    /// # Errors
    ///
    /// The buyer row could not be re-read or has gone, the `getWatermark` read
    /// failed or timed out, or the seed could not be persisted.
    async fn reseed_lane_from_chain(
        &self,
        state: BuyerPoolState,
        provider_addr: Address,
    ) -> Result<BuyerPoolState> {
        let lane = LaneKey {
            pool_id: state.pool_id,
            signer: self.signer.address(),
            provider: provider_addr,
        };
        if state.lane_progress(lane).is_some() {
            return Ok(state);
        }
        let turn = self.seed_turn(lane);
        let mut shared_read = turn.slot.lock().await;
        // A sibling stream may have seeded the lane while this one waited for
        // the slot, so re-read the row before going to the chain.
        let state = self.reread_before_seed(lane.pool_id)?;
        let lane = LaneKey {
            pool_id: state.pool_id,
            ..lane
        };
        if state.lane_progress(lane).is_some() {
            return Ok(state);
        }
        // A zero read persists nothing, so the row cannot tell the next stream
        // in the queue that the chain was already asked; the slot does.
        let paid = if let Some((_, paid)) = shared_read
            .as_ref()
            .filter(|(read_for, _)| *read_for == lane)
        {
            *paid
        } else {
            let paid = self.read_watermark(lane).await?;
            *shared_read = Some((lane, paid));
            paid
        };
        if paid == 0 {
            // The chain has never paid this lane, so zero is the right resume
            // point. A provider holding vouchers below its own redemption
            // threshold also reads zero here; its rejections carry its anchor,
            // and the pull moves the ledger to it (see the doc above).
            debug!(
                pool_id = %state.pool_id, %provider_addr,
                "lane has no on-chain watermark; resuming it from zero"
            );
            return Ok(state);
        }
        self.persist_lane_seed(lane, paid)?;
        Ok(self.pin_seeded_state(state, lane, paid))
    }

    /// This stream's place in `lane`'s seed queue: the lane's [`SeedSlot`],
    /// created on first use.
    fn seed_turn(&self, lane: LaneKey) -> SeedTurn<'_> {
        let mut slots = self
            .seed_slots
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        SeedTurn {
            slots: &self.seed_slots,
            lane,
            slot: Arc::clone(slots.entry(lane).or_default()),
        }
    }

    /// Read `lane`'s on-chain watermark, bounded by [`WATERMARK_READ_TIMEOUT`].
    ///
    /// # Errors
    ///
    /// The read failed or timed out; see [`Self::unread_watermark`].
    async fn read_watermark(&self, lane: LaneKey) -> Result<u64> {
        let call = self
            .contract
            .getWatermark(lane.pool_id, lane.signer, lane.provider);
        match tokio::time::timeout(WATERMARK_READ_TIMEOUT, call.call()).await {
            Ok(Ok(paid)) => Ok(paid),
            Ok(Err(err)) => {
                let shown = sanitize_error_sources(&err);
                Err(self.unread_watermark(lane, &shown, anyhow::Error::new(err)))
            }
            Err(elapsed) => {
                let shown = format!("no answer within {WATERMARK_READ_TIMEOUT:?}");
                Err(self.unread_watermark(lane, &shown, anyhow::Error::new(elapsed)))
            }
        }
    }

    /// The node's buyer row, read again under a lane's seed lock. A row that a
    /// newer pool replaced is the one to seed, because it is the one the pull
    /// pays from now. A row that has gone refuses the pull: seeding or pinning
    /// a pool the store no longer tracks pays against a pool nothing records.
    fn reread_before_seed(&self, pool_id: PoolId) -> Result<BuyerPoolState> {
        // `reuse_or_report` meters the open-failure total for a store fault; the
        // refused seed is this counter's share of it.
        let row = self
            .reuse_or_report()
            .inspect_err(|_| self.metrics.buyer_lane_seed_failure())
            .context("re-read the buyer pool before seeding a lane")?;
        row.ok_or_else(|| {
            warn!(
                %pool_id,
                "the buyer pool row vanished while a lane waited to seed; refusing the pull"
            );
            self.refuse_seed(anyhow::anyhow!(
                "buyer pool {pool_id} vanished before its lane could be seeded"
            ))
        })
    }

    /// Meter a lane-seed refusal and mark it as this node's own, already-reported
    /// fault. Every seed leg that refuses a pull ends here, so each refusal moves
    /// the lane-seed counter and the open-failure total exactly once.
    fn refuse_seed(&self, err: anyhow::Error) -> anyhow::Error {
        self.metrics.buyer_lane_seed_failure();
        self.metrics.node_pull_pool_open_failure();
        err.context(OpenReported).context(LocalPullFault)
    }

    /// Meter and log a `getWatermark` read that failed or timed out, and build
    /// the refusal [`Self::reseed_lane_from_chain`] returns for it.
    fn unread_watermark(&self, lane: LaneKey, shown: &str, err: anyhow::Error) -> anyhow::Error {
        error!(
            pool_id = %lane.pool_id, provider_addr = %lane.provider, error = %shown,
            "could not read this lane's on-chain watermark; refusing the pull rather than \
             resuming the lane from zero, which would strand it below the watermark \
             permanently"
        );
        self.refuse_seed(err.context("read the lane's on-chain watermark"))
    }

    /// The state to pin once a lane seed is committed: the freshly-read row when
    /// the store can be read, and the snapshot with the seed applied when it
    /// cannot.
    ///
    /// Never the unseeded snapshot. The store has just committed the seed, so
    /// pinning zero priors against a committed watermark would sign cumulatives
    /// the contract pays nothing for — and then persist that regression on the
    /// way out, where it reads as ordinary shared-ledger race noise.
    fn pin_seeded_state(&self, state: BuyerPoolState, lane: LaneKey, paid: u64) -> BuyerPoolState {
        match self.store.get_by_owner(self.deployment, self.owner) {
            Ok(Some(seeded)) => seeded,
            Ok(None) => {
                warn!(
                    pool_id = %lane.pool_id,
                    "the buyer pool row vanished between persisting a lane seed and \
                     re-reading it; pinning the seed from memory"
                );
                Self::apply_seed_in_memory(state, lane, paid)
            }
            Err(err) => {
                warn!(
                    pool_id = %lane.pool_id,
                    error = %format_args!("{err:#}"),
                    "could not re-read the buyer pool after seeding a lane; pinning the \
                     seed from memory"
                );
                Self::apply_seed_in_memory(state, lane, paid)
            }
        }
    }

    /// Apply a committed lane seed to an in-memory snapshot, so a pinned context
    /// carries it even when the store cannot be re-read. Monotone via
    /// [`BuyerPoolState::seed_lane`]; a snapshot already ahead keeps its own
    /// watermark.
    fn apply_seed_in_memory(mut state: BuyerPoolState, lane: LaneKey, paid: u64) -> BuyerPoolState {
        if let Err(err) = state.seed_lane(lane, U256::ZERO, U256::from(paid)) {
            debug!(error = %err, "in-memory lane seed did not advance the snapshot");
        }
        state
    }

    /// Commit one lane seed read from the chain. Split from
    /// [`Self::reseed_lane_from_chain`] so the read, the decision and the write
    /// each stay legible on their own.
    ///
    /// `Regressed` is not an error: `seed_progress` is monotone, so a committed
    /// row already at or beyond the seed is the answer the caller wanted.
    /// `PoolMismatch` is not an error either: a newer pool replaced the row, and
    /// the caller pins the replacement. A store fault fails, because it leaves
    /// the lane unpriced. `UnknownPool` fails too, for the reason
    /// [`Self::reread_before_seed`] refuses a vanished row: the pull would pay
    /// against a pool the store no longer records.
    ///
    /// # Errors
    ///
    /// The buyer store could not commit the seed, or the row is gone.
    // One flat arm per store outcome, each with its own log line; splitting the
    // match would scatter one decision.
    #[allow(clippy::cognitive_complexity)]
    fn persist_lane_seed(&self, lane: LaneKey, paid: u64) -> Result<()> {
        match self.store.seed_progress(
            self.deployment,
            self.owner,
            lane.pool_id,
            lane,
            U256::ZERO,
            U256::from(paid),
        ) {
            Ok(AdvanceOutcome::Advanced) => {
                info!(
                    pool_id = %lane.pool_id,
                    provider_addr = %lane.provider,
                    amount = paid,
                    "seeded a lane from its on-chain watermark; this node had no local record \
                     of having paid on it"
                );
                Ok(())
            }
            Ok(AdvanceOutcome::Regressed(err)) => {
                debug!(
                    pool_id = %lane.pool_id, provider_addr = %lane.provider, error = %err,
                    "the committed lane is already at or beyond the chain watermark"
                );
                Ok(())
            }
            Ok(AdvanceOutcome::PoolMismatch) => {
                info!(
                    pool_id = %lane.pool_id, provider_addr = %lane.provider,
                    "a newer pool replaced the buyer row while a lane seeded; pinning the \
                     replacement"
                );
                Ok(())
            }
            Ok(AdvanceOutcome::UnknownPool) => {
                warn!(
                    pool_id = %lane.pool_id, provider_addr = %lane.provider,
                    "the buyer pool row vanished while a lane seed was persisted; refusing \
                     the pull"
                );
                Err(self.refuse_seed(anyhow::anyhow!(
                    "buyer pool {} vanished before its lane seed could be persisted",
                    lane.pool_id
                )))
            }
            Err(err) => {
                error!(
                    pool_id = %lane.pool_id, provider_addr = %lane.provider,
                    error = %format_args!("{err:#}"),
                    "could not persist a lane seed; refusing the pull rather than resuming \
                     the lane from zero"
                );
                Err(self.refuse_seed(
                    anyhow::Error::new(err).context("persist the lane's on-chain watermark"),
                ))
            }
        }
    }

    /// Best-effort background top-up of a reused pool that has run below its
    /// low-water mark (#1146). Spawns a detached task and returns immediately — it
    /// NEVER blocks the pull. Deduped via [`Self::topup_in_flight`], so many
    /// concurrent reuse pulls fire at most one `topUp`. An in-flight refill, an
    /// allowance failure, or a reverted `topUp` all just skip it (logged /
    /// metered), and so does a `topUp` in flight for another pool (logged at
    /// `debug`), leaving the pool un-topped-up — strictly no worse. So does a
    /// store that refuses a write: the task writes before it sends
    /// ([`fund_pool`]). The one leg that IS worse is a `topUp` that escrows, or
    /// may have escrowed, and cannot be credited locally: the deposit is then
    /// escrowed and untracked until a later funding task credits it, which it
    /// does only while the store still tracks that pool, and
    /// because this handle is dropped, `fund_pool`'s "ESCROWED AND UNTRACKED"
    /// `error!` and `buyer_topup_failure()` are all the operator gets.
    ///
    /// The row alone decides whether to start the task, so a reuse costs no
    /// chain read. A row that missed its lanes' last progress writes knows too
    /// little spend, and starts the refill late or not at all. The upstreams
    /// then refuse the pool, and the funding recovery step, which reads the
    /// chain first, tops it up ([`Self::recover_pool`]).
    fn spawn_refill_if_low(&self, state: &BuyerPoolState) {
        if refill_decision(state.deposit, state.pool_spend(), self.working_deposit).is_zero() {
            return; // still above the low-water mark
        }
        // Detached: the handle is DROPPED, not awaited — the task self-reports, and
        // a recovery top-up for the same pool arriving while it runs JOINS the
        // same future, unless the task settles an unconfirmed `topUp`. A `topUp`
        // in flight for another pool skips this refill; `join_or_spawn_topup`
        // logs it.
        let Ok((_, claim)) = self.join_or_spawn_topup(state.pool_id, TopUpFunder::Refill) else {
            return;
        };
        if claim == TopUpClaim::Spawned {
            info!(
                pool_id = %state.pool_id,
                "buyer refill: reused pool below its low-water mark; funding toward the \
                 working deposit (#1146)"
            );
        }
    }

    /// Everything the detached funding task needs, lifted off `&self` so the task
    /// can be `'static`.
    fn funding_handles(&self) -> FundingHandles<P> {
        FundingHandles {
            contract: self.contract.clone(),
            store: Arc::clone(&self.store),
            rpc: self.contract.provider().clone(),
            token: self.token,
            owner: self.owner,
            deployment: self.deployment,
            payment_pool_addr: *self.contract.address(),
            working_deposit: self.working_deposit,
            live_pools: self.live_pools.clone(),
            metrics: Arc::clone(&self.metrics),
            hold: self.topup_hold.clone(),
        }
    }

    /// Join the in-flight funding `topUp` for `pool_id`, or spawn a task that
    /// sizes one from the chain and sends it ([`fund_pool`]).
    /// Reservation and spawn are one indivisible step under the slot lock, so two
    /// callers cannot both decide to spawn; the task holds a [`SlotGuard`] that
    /// frees the slot when it ends (any path). The returned [`TopUpClaim`] says
    /// which.
    ///
    /// # Errors
    ///
    /// The slot holds a `topUp` for a pool other than `pool_id`: a
    /// [`TopUpForOtherPool`] error marked [`LocalPullFault`]. That `topUp`
    /// escrows into the other pool, so none of it funds `pool_id`. The two
    /// differ when the store replaced one of them while the `topUp` was in
    /// flight. One wallet sends every `topUp`, so a second one could not mine
    /// before the first one's nonce is spent.
    fn join_or_spawn_topup(
        &self,
        pool_id: PoolId,
        funder: TopUpFunder,
    ) -> Result<(SharedTopUp, TopUpClaim)> {
        // Recover the slot on poison rather than treat a prior holder's panic as
        // node-fatal (as [`SlotGuard`]'s own Drop does): the guarded value is a
        // single `Option<Shared…>` move that cannot tear, so the worst a panic
        // leaves is a stale slot this call overwrites. Refusing here would wedge
        // ALL funding node-wide for one unrelated panic.
        let mut slot = self
            .topup_in_flight
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);

        if let Some(existing) = slot.as_ref() {
            if existing.pool_id != pool_id {
                debug!(
                    %pool_id,
                    in_flight = %existing.pool_id,
                    "the top-up slot holds a topUp for another pool; refusing at once"
                );
                return Err(anyhow::Error::new(TopUpForOtherPool {
                    pool_id,
                    in_flight: existing.pool_id,
                })
                .context(LocalPullFault));
            }
            debug!(%pool_id, "joining a pool topUp already in flight");
            return Ok((existing.fut.clone(), TopUpClaim::Joined(existing.funder)));
        }

        let handles = self.funding_handles();
        let guard = SlotGuard {
            slot: Arc::clone(&self.topup_in_flight),
        };
        let task = tokio::spawn(async move {
            // Frees the slot when the task ends (including a panic unwind), never
            // before — a wedged funding task cannot pin the slot shut.
            let _guard = guard;
            fund_pool(&handles, pool_id, funder).await.map_err(Arc::new)
        });
        let join_metrics = Arc::clone(&self.metrics);
        let fut: BoxFuture<'static, TopUpOutcome> = Box::pin(async move {
            task.await.unwrap_or_else(|join_err| {
                // The task may have died mid-settle, with a `topUp` that may
                // still mine, so no joiner may fund again on top of it.
                join_metrics.buyer_topup_failure();
                error!(
                    %pool_id,
                    %join_err,
                    "buyer pool topUp task did not run to completion; a topUp it sent may have \
                     escrowed, and its deposit is then ESCROWED AND UNTRACKED. The next funding \
                     step credits it while the store still tracks the pool; otherwise close and \
                     reclaim the pool by its id"
                );
                Err(Arc::new(
                    anyhow::anyhow!("buyer pool topUp task failed: {join_err}")
                        .context(EscrowedUntracked),
                ))
            })
        });
        let shared = fut.shared();
        *slot = Some(InFlightTopUp {
            fut: shared.clone(),
            pool_id,
            funder,
        });
        Ok((shared, TopUpClaim::Spawned))
    }

    /// The error a funding recovery step gets while the funding task settles
    /// its unconfirmed `topUp`: no other `topUp` is sent until the chain
    /// resolves it, so it is node-wide ([`LocalPullFault`]). The funding task's
    /// own warning says what it waits on, and `decdn_buyer_topup_unresolved`
    /// reads 1, so this logs at `debug`.
    fn held_topup_error() -> anyhow::Error {
        debug!("the top-up slot is held for an unconfirmed topUp; refusing at once");
        anyhow::Error::new(TopUpHeld).context(LocalPullFault)
    }

    /// The error a caller gets while the open slot is held for an unconfirmed
    /// `openPool`: no provider can be paid from a new pool until the chain
    /// resolves it, so it is node-wide ([`LocalPullFault`]). Metered and marked
    /// [`OpenReported`] here; the open task's own warning says what it waits on,
    /// so this logs at `debug`.
    fn held_open_error(&self) -> anyhow::Error {
        self.metrics.node_pull_pool_open_failure();
        debug!("the buyer pool open is held for an unconfirmed openPool; refusing at once");
        anyhow::Error::new(OpenHeld)
            .context(OpenReported)
            .context(LocalPullFault)
    }

    /// `open`'s outcome, or `None` once the open slot is held for an
    /// unconfirmed `openPool` ([`SlotHold`]); the caller then fails with
    /// [`Self::held_open_error`].
    async fn unless_held(&self, open: SharedOpen) -> Option<OpenOutcome> {
        tokio::select! {
            biased;
            outcome = open => Some(outcome),
            () = self.open_hold.wait_held() => None,
        }
    }

    /// Join the in-flight `openPool`, or spawn one. The one pool the node owns is
    /// opened at most once; concurrent misses join the single running open.
    /// `replacing` names a tracked pool that no longer accepts funds: the open
    /// then runs although the store tracks it.
    fn join_or_spawn_open(&self, replacing: Option<PoolId>) -> SharedOpen {
        // Recover on poison rather than treat one panic as node-fatal — see
        // [`Self::join_or_spawn_topup`] for why the slot is safe to recover.
        let mut slot = self
            .open_in_flight
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);

        if let Some(existing) = slot.as_ref() {
            debug!("joining an openPool already in flight");
            return existing.clone();
        }

        let contract = self.contract.clone();
        let store = Arc::clone(&self.store);
        let open = OpenRequest {
            deployment: self.deployment,
            token: self.token,
            owner: self.owner,
            // The shared pool is fully withdrawable, so open at the working deposit.
            deposit: self.working_deposit,
        };
        let hold = self.open_hold.clone();
        let live_pools = self.live_pools.clone();
        let metrics = Arc::clone(&self.metrics);
        let guard = SlotGuard {
            slot: Arc::clone(&self.open_in_flight),
        };
        let task = tokio::spawn(async move {
            let _guard = guard;
            run_open(
                &contract,
                &store,
                open,
                replacing,
                &live_pools,
                &hold,
                &metrics,
            )
            .await
            .map_err(Arc::new)
        });
        let join_metrics = Arc::clone(&self.metrics);
        let fut: BoxFuture<'static, OpenOutcome> = Box::pin(async move {
            task.await.unwrap_or_else(|join_err| {
                // Meters here to hold the invariant the classifier relies on: a site
                // marks `OpenReported` if and only if it meters the total. Without
                // this the open task could panic and move no counter at all.
                //
                // `LocalPullFault` too, and for the same reason the store legs carry
                // it: the open task dying is this node's machinery failing, not the
                // upstream's, so the client is refused rather than told the blob does
                // not exist. A cancellation at shutdown takes the same path, where
                // "do not retry this node" is if anything the more useful answer.
                join_metrics.node_pull_pool_open_failure();
                error!(%join_err, "buyer pool open task did not run to completion");
                Err(Arc::new(
                    anyhow::anyhow!("buyer pool open task failed: {join_err}")
                        .context(OpenReported)
                        .context(LocalPullFault),
                ))
            })
        });
        let shared = fut.shared();
        *slot = Some(shared.clone());
        shared
    }

    /// Persist one lane's voucher progress after a delivery exchange so a later
    /// reuse (or a restart) resumes the `(signer, provider)` lane at the right
    /// cumulative `bytes` / `amount`. The buyer prices `cumulative = bytes × rate`
    /// from its own BLAKE3-verified bytes, so there is no nonce to track.
    ///
    /// # Errors
    ///
    /// Errors on a store write fault. A stale write (the owner's pool was replaced
    /// by a newer open) or a superseded watermark (a concurrent settle wrote a
    /// higher value first) is metered and returns `Ok(())` — neither loses a
    /// voucher and neither must fail the already-paid pull.
    pub fn record_progress(
        &self,
        provider_addr: Address,
        pool_id: PoolId,
        write: ProgressWrite,
    ) -> Result<()> {
        let lane = LaneKey {
            pool_id,
            signer: self.signer.address(),
            provider: provider_addr,
        };
        let totals = write.totals();
        let outcome = write
            .apply(
                self.store.as_ref(),
                WatermarkRow::Owned {
                    deployment: self.deployment,
                    owner: self.owner,
                },
                lane,
            )
            .with_context(|| {
                format!(
                    "advance buyer pool lane progress to (amount {}, bytes {})",
                    totals.last_amount, totals.last_bytes
                )
            });
        match outcome? {
            AdvanceOutcome::Advanced => Ok(()),
            AdvanceOutcome::UnknownPool => {
                anyhow::bail!("record_progress for unknown pool {pool_id}")
            }
            // The owner's pool was replaced by a newer open between the delivery and
            // this write. Recording stale progress onto the new pool would be wrong;
            // real USDC was paid but its watermark is dropped, so it is METERED, not
            // just logged — a sustained rate would mean a pool-id plumbing bug rather
            // than the rare benign mid-pull replacement (#1145 review).
            AdvanceOutcome::PoolMismatch => {
                self.metrics.node_pull_progress_dropped();
                warn!(
                    provider = %provider_addr,
                    %pool_id,
                    "record_progress: the owner's pool was replaced by a newer open; \
                     skipping stale progress write"
                );
                Ok(())
            }
            // A CONCURRENT pull on this shared lane already persisted a higher
            // watermark, and the store is monotonic, so it kept the correct value and
            // rejected ours. No voucher is lost — the routine outcome of two settles
            // racing under `BuyerLedgers`, metered as benign (#1145 review).
            AdvanceOutcome::Regressed(_err) => {
                self.metrics.node_pull_progress_superseded();
                debug!(
                    provider = %provider_addr,
                    %pool_id,
                    "record_progress: a concurrent settle persisted a higher watermark first; \
                     ours superseded (benign under the shared ledger)"
                );
                Ok(())
            }
        }
    }

    /// Run this node's funding recovery step (ADR 003 § Funding recovery): top the
    /// current pool up to the working deposit, or, when the chain shows the pool
    /// `Closing` or `Closed`, or holds no record of a pool this process has not
    /// confirmed (`LivePools`), open a new pool at the working deposit and make it
    /// the current pool in the store. Nothing in the node reclaims the replaced
    /// pool: the reclaim sweep reads only the pool the store tracks, and bootstrap
    /// names only untracked pools that are still open. The operator recovers what
    /// is left in it with `decdn pool reclaim --pool-id <id>` once its dispute
    /// window ends.
    ///
    /// Concurrent fills share one pool, so one step funds them all.
    /// `seen_deposit` is the deposit the calling fill saw. Three cases end
    /// without a chain read of this call's own:
    ///
    /// - The row already holds more: a sibling's step landed, or a funding task
    ///   credited a deposit the row had missed. The call returns the row's
    ///   deposit and escrows nothing, also when the pool still lacks more.
    /// - A recovery top-up is in flight for the same pool: a sibling's step. The
    ///   call waits for it and returns its deposit. When that top-up finds the
    ///   pool takes no more funds, the call joins the replacement open. When the
    ///   funding task settles an unconfirmed `topUp`, the call fails at once
    ///   instead of waiting (see Errors).
    /// - The working deposit is zero: the node's funding is off.
    ///
    /// Otherwise the step shares a refill that sends a `topUp`, or reads the pool
    /// on chain before it decides anything (`fund_pool`). The row can know less
    /// spend than the chain paid out, because a lane's progress write can fail
    /// while its pulls go on. A pool that reads is never judged by the row alone. A
    /// shortfall below a fifth of the working deposit adds nothing
    /// (`recovery_decision`), as on a client. The refusals are then the upstreams'
    /// stale view of a deposit they have not seen yet: the step settles and returns
    /// the pool's deposit, so the fill's settle window asks them again. A pool that
    /// fails to read twice gets no funds: the step settles the same way when the
    /// row shows no such shortfall, and fails when it does.
    ///
    /// # Errors
    ///
    /// - No pool is tracked, or the store does not read.
    /// - This call's funding task, or a sibling's recovery top-up that it waits for,
    ///   fails: the pool does not read while its row shows a shortfall, it reads as
    ///   another owner's, the chain shows no record of a pool this process knows as
    ///   its own, the store refuses the write before the `topUp` or no longer tracks
    ///   the pool, or the `topUp` fails. A `topUp` refused as into a closed pool
    ///   fails too, unless the chain then shows the pool closing or closed.
    /// - A `topUp` of any funder escrowed, or may have escrowed, and the row is not
    ///   credited.
    /// - Every funding call joined a refill that failed or sent no `topUp`. One
    ///   failed refill is not an error: this call then funds on its own.
    /// - The replacement `openPool` fails, or its pool cannot be recorded.
    /// - The top-up slot is held for an unconfirmed `topUp` (a `TopUpHeld` error
    ///   marked [`LocalPullFault`]), or holds a `topUp` for another pool (a
    ///   `TopUpForOtherPool` error marked [`LocalPullFault`]).
    pub async fn recover_pool(&self, seen_deposit: U256) -> Result<Recovery> {
        let state = self
            .reuse_or_report()?
            .with_context(|| "no buyer pool tracked to recover")?;
        if state.deposit > seen_deposit {
            return Ok(Recovery::ToppedUp(state.deposit));
        }
        if let Some(in_flight) = self.recovery_in_flight(state.pool_id)? {
            return match in_flight.await {
                Ok(landed) => Ok(Recovery::ToppedUp(landed.new_deposit)),
                // The sibling's step replaces the pool; this fill joins that
                // open.
                Err(err) if err.downcast_ref::<PoolNotOpen>().is_some() => {
                    self.replace_pool(state.pool_id).await
                }
                Err(err) => Err(anyhow::anyhow!(
                    "a sibling's recovery top-up failed: {err:#}"
                )),
            };
        }
        // A zero working deposit turns the node's funding off.
        if self.working_deposit.is_zero() {
            return Ok(Recovery::Unavailable);
        }
        match self.top_up_pool().await {
            Ok(landed) => {
                if landed.added.is_zero() {
                    info!(
                        pool_id = %state.pool_id,
                        deposit = %landed.new_deposit,
                        "buyer funding recovery added nothing to the pool; asking the upstreams \
                         again at this deposit"
                    );
                }
                Ok(Recovery::ToppedUp(landed.new_deposit))
            }
            Err(err) if err.downcast_ref::<PoolNotOpen>().is_some() => {
                self.replace_pool(state.pool_id).await
            }
            Err(err) => Err(err),
        }
    }

    /// The recovery step for pool `closed`, which takes no more funds
    /// ([`PoolNotOpen`]): open a new pool in its place. Concurrent fills join one
    /// open ([`Self::open_replacement`]).
    ///
    /// # Errors
    ///
    /// The replacement open fails.
    async fn replace_pool(&self, closed: PoolId) -> Result<Recovery> {
        info!(
            pool_id = %closed,
            "buyer pool no longer accepts funds; opening a new pool"
        );
        let opened = self.open_replacement(closed).await?;
        Ok(Recovery::Replaced(PoolReplaced { closed, opened }))
    }

    /// The recovery top-up in flight for `pool_id`, if one is: a sibling fill's
    /// step, which this fill waits for instead of funding its own. A recovery
    /// top-up for another pool is not this fill's to wait for.
    ///
    /// # Errors
    ///
    /// The funding task settles the sibling's unconfirmed `topUp`
    /// ([`Self::held_topup_error`]).
    fn recovery_in_flight(&self, pool_id: PoolId) -> Result<Option<SharedTopUp>> {
        let slot = self
            .topup_in_flight
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(in_flight) = slot.as_ref().filter(|in_flight| {
            in_flight.funder == TopUpFunder::Recovery && in_flight.pool_id == pool_id
        }) else {
            return Ok(None);
        };
        if self.topup_hold.is_held() {
            return Err(Self::held_topup_error());
        }
        Ok(Some(in_flight.fut.clone()))
    }

    /// The deposit the store's pool row records, or `None` with no pool
    /// tracked: the deposit a fill sees.
    pub fn pool_deposit(&self) -> Option<U256> {
        self.store
            .get_by_owner(self.deployment, self.owner)
            .ok()
            .flatten()
            .map(|state| state.deposit)
    }

    /// Open a new pool in place of `closed`, the pool the store tracks now, and
    /// return its id. The open runs on the shared open slot, like a first open.
    ///
    /// # Errors
    ///
    /// The open fails, the open slot is held for an unconfirmed `openPool`
    /// ([`Self::held_open_error`]), or the store still tracks `closed` after it.
    async fn open_replacement(&self, closed: PoolId) -> Result<PoolId> {
        let Some(outcome) = self
            .unless_held(self.join_or_spawn_open(Some(closed)))
            .await
        else {
            return Err(self.held_open_error());
        };
        outcome.map_err(|err| rehydrate_open_error(&err))?;
        let state = self
            .reuse_or_report()?
            .with_context(|| "the replacement buyer pool is not in the store")?;
        if state.pool_id == closed {
            anyhow::bail!("no replacement opened for closed buyer pool {closed}");
        }
        Ok(state.pool_id)
    }

    /// Top the node's pool up to the working deposit and return the pool's NEW
    /// total deposit with the amount added (#1530): the top-up behind
    /// [`Self::recover_pool`].
    ///
    /// The funding task sizes the `topUp` from the chain (`fund_pool`). It adds
    /// the pool's whole shortfall, or nothing when that is below a fifth of the
    /// working deposit.
    ///
    /// A `topUp` already in flight is JOINED, not duplicated, unless the funding
    /// task settles it as unconfirmed or it funds another pool (see Errors). It
    /// restores the working deposit of the one pool every fill pays from, less what
    /// an overdrawn pool owes when a refill sent it, so this call shares it. A sibling fill's recovery is final for this call in any
    /// case. After a refill that sends no `topUp` or fails, this call runs its
    /// own (`recovery_top_up`).
    ///
    /// Routes through the detached, join-or-spawn funding task (never an inline
    /// `.await`): the task holds the top-up slot until the chain resolves its
    /// `topUp` (`settle_unconfirmed_top_up`), and this runs inside the
    /// miss-pull future the foreground serve path DROPS on its deadline — an
    /// inline await cancelled mid-receipt would leave the deposit escrowed and
    /// untracked. On the spawned task, a dropped caller loses only the answer.
    ///
    /// # Errors
    ///
    /// Errors if no pool is tracked, if our own allowance/`topUp` fails or
    /// settles as having escrowed nothing, if a `topUp` escrowed or may have
    /// escrowed but the local row is not credited (terminal — the deposit is
    /// escrowed and untracked until a later funding task credits it, which it does
    /// only while the store still tracks that pool), or if the
    /// pool read before a `topUp` fails while the row shows a shortfall, if the
    /// row write before a `topUp` fails, or if every funding call joined a refill
    /// that failed or sent no `topUp`. Fails at once, sending no `topUp`,
    /// while the funding task settles its unconfirmed `topUp` (a `TopUpHeld`
    /// error marked [`LocalPullFault`]): that settle can last as long as the
    /// chain takes. A call that joined before the settle began waits for its
    /// outcome, or until the caller drops it. Also fails at once, sending no
    /// `topUp`, while the slot holds a `topUp` for another pool (a
    /// `TopUpForOtherPool` error marked [`LocalPullFault`]): its headroom
    /// cannot fund this pool. This method meters nothing itself; the funding
    /// recovery step that calls it meters the refusal.
    pub async fn top_up_pool(&self) -> Result<TopUpLanded> {
        let state = self
            .reuse_or_report()?
            .with_context(|| "no buyer pool tracked to top up")?;
        let landed = recovery_top_up(state.pool_id, || {
            // The hold is set only while the funding task runs, so a set hold
            // means the slot holds that task: refuse rather than join it.
            if self.topup_hold.is_held() {
                return Err(Self::held_topup_error());
            }
            self.join_or_spawn_topup(state.pool_id, TopUpFunder::Recovery)
        })
        .await?;
        info!(
            pool_id = %state.pool_id,
            added = %landed.added,
            new_deposit = %landed.new_deposit,
            "recovery top-up: done (#1530)"
        );
        Ok(landed)
    }

    /// Run one reclaim-sweep pass synchronously: complete the grace-window
    /// `reclaim` of the node's pool if it has been closed and its dispute window
    /// has elapsed. Best-effort — errors are logged, never propagated. A test
    /// hook for an immediate pass.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn sweep_reclaimable_once(&self) {
        reclaim_once(
            &self.contract,
            &self.store,
            self.deployment,
            self.owner,
            &self.live_pools,
            &self.metrics,
        )
        .await;
    }
}

impl<P: Provider + Clone + 'static> std::fmt::Debug for BuyerPoolService<P> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BuyerPoolService")
            .field("address", self.contract.address())
            .field("owner", &self.owner)
            .finish_non_exhaustive()
    }
}

/// Object-safe seam over [`BuyerPoolService`] (#831).
///
/// `BuyerPoolService` is generic over the alloy [`Provider`], but the
/// node-to-node pull origin ([`crate::node_origin::NodeOrigin`]) is stored as an
/// `Arc<dyn Origin>` and cannot itself be generic. This trait erases the provider
/// type so the origin holds the bootstrapped service behind an `Arc<dyn
/// PoolOpener>` and opens (or reuses) the node's buyer pool on a cache-miss pull.
#[async_trait::async_trait]
pub trait PoolOpener: Send + Sync + std::fmt::Debug {
    /// Open or reuse the node's buyer pool and return a [`PoolContext`] pinned to
    /// `provider_addr` (with the self-issued capability attached). See
    /// [`BuyerPoolService::open_or_reuse_pool`] for the full contract.
    async fn open_or_reuse_pool(
        &self,
        provider_addr: Address,
        budget: Duration,
    ) -> Result<PoolContext>;

    /// Open or reuse the node's buyer pool and return the [`PoolContext`] a
    /// voucher-less discovery open sends, pinned to no provider. See
    /// [`BuyerPoolService::discovery_ctx`].
    ///
    /// Defaults to [`Self::open_or_reuse_pool`] for the zero address, so a test
    /// double need not override it.
    ///
    /// # Errors
    ///
    /// As [`Self::open_or_reuse_pool`].
    async fn discovery_ctx(&self, budget: Duration) -> Result<PoolContext> {
        self.open_or_reuse_pool(Address::ZERO, budget).await
    }

    /// Persist one lane's voucher progress on the `(signer, provider)` lane of
    /// `pool_id`. See [`BuyerPoolService::record_progress`].
    ///
    /// # Errors
    ///
    /// On store write failure.
    fn record_progress(
        &self,
        provider_addr: Address,
        pool_id: PoolId,
        write: ProgressWrite,
    ) -> Result<()>;

    /// Run the node's funding recovery step on its buyer pool, for a fill that
    /// saw `seen_deposit`. See [`BuyerPoolService::recover_pool`].
    ///
    /// Defaults to "funding not supported", so a read-only or test double need
    /// not override it: [`Recovery::Unavailable`].
    ///
    /// # Errors
    ///
    /// Implementations error when no pool is tracked, when the allowance,
    /// `topUp` or replacement `openPool` fails, when a transaction lands but
    /// the local row can no longer record it, or when the top-up or open slot
    /// is held for an unconfirmed transaction (marked [`LocalPullFault`]).
    async fn recover_pool(&self, _seen_deposit: U256) -> Result<Recovery> {
        Ok(Recovery::Unavailable)
    }

    /// The deposit the node's pool row records now, or `None` with no pool
    /// tracked. See [`BuyerPoolService::pool_deposit`].
    fn pool_deposit(&self) -> Option<U256> {
        None
    }
}

#[async_trait::async_trait]
impl<P: Provider + Clone + 'static> PoolOpener for BuyerPoolService<P> {
    async fn open_or_reuse_pool(
        &self,
        provider_addr: Address,
        budget: Duration,
    ) -> Result<PoolContext> {
        BuyerPoolService::open_or_reuse_pool(self, provider_addr, budget).await
    }

    async fn discovery_ctx(&self, budget: Duration) -> Result<PoolContext> {
        BuyerPoolService::discovery_ctx(self, budget).await
    }

    fn record_progress(
        &self,
        provider_addr: Address,
        pool_id: PoolId,
        write: ProgressWrite,
    ) -> Result<()> {
        BuyerPoolService::record_progress(self, provider_addr, pool_id, write)
    }

    async fn recover_pool(&self, seen_deposit: U256) -> Result<Recovery> {
        BuyerPoolService::recover_pool(self, seen_deposit).await
    }

    fn pool_deposit(&self) -> Option<U256> {
        BuyerPoolService::pool_deposit(self)
    }
}

/// Log at `warn` on a bootstrap reconciliation and at `debug` inside the open
/// task's settle loop, which retries every tick and reports the wait itself.
macro_rules! warn_at_bootstrap {
    ($run:expr, $($arg:tt)+) => {
        if $run.is_bootstrap() {
            warn!($($arg)+);
        } else {
            debug!($($arg)+);
        }
    };
}

/// Where a reconciliation runs. It decides the block the chain is read at and
/// how a failure is reported.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReconcileRun {
    /// Bootstrap, once per process, at the latest block. A failure leaves the
    /// first miss to the lazy open, so it meters
    /// `decdn_buyer_pool_adoption_failures_total` and warns.
    Bootstrap,
    /// The open task, for an unconfirmed `openPool` whose nonce the chain shows
    /// spent at `block` ([`settle_unconfirmed_open`]). Every pool read is
    /// pinned to `block`. A failure retries on the next tick and opens nothing,
    /// so it meters nothing and logs at `debug`; the open task's own warning
    /// reports the wait.
    Settle {
        /// The block at which the open's nonce reads as spent.
        block: u64,
    },
}

impl ReconcileRun {
    /// The block every pool read of this run uses.
    const fn at(self) -> BlockId {
        match self {
            Self::Bootstrap => BlockId::latest(),
            Self::Settle { block } => BlockId::number(block),
        }
    }

    /// Whether this is the bootstrap run.
    const fn is_bootstrap(self) -> bool {
        matches!(self, Self::Bootstrap)
    }
}

/// What [`reconcile_with_chain`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Reconciled {
    /// The owner's newest solvent open pool was adopted and its row recorded.
    Adopted(PoolId),
    /// The store's tracked pool reads `Open`, so it stays in use and nothing
    /// is adopted. This says nothing about any other pool the owner holds.
    KeptTracked(PoolId),
    /// Both the store and the chain answered: no tracked pool is open, and the
    /// owner holds no solvent open pool to adopt.
    NoneHeld,
    /// The store or the chain could not answer. A pool may exist that this
    /// pass did not see.
    Unknown,
    /// A pool to adopt exists, but its row could not be recorded. Its deposit
    /// is escrowed and this node does not track it.
    Unrecorded(PoolId),
}

/// Adopt the pool this `owner` already holds on-chain when the local store
/// tracks no open pool on this deployment, after dropping a tracked row that
/// belongs to another deployment or reads as no longer open.
///
/// The buyer store is the node's only record that it owns a pool, and
/// ADR 003 § Deposit Economics is unambiguous about what that record is for:
/// "A pool is opened once and reused. There is no per-node, per-fetch, or
/// per-client open". A store that is reset (a moved data dir, a redeployed
/// host) breaks that, and strands owner funds. The node forgets a funded pool,
/// `openPool`s a second deposit beside it, forgets that one too, and once the
/// wallet is drained every pull fails `ERC20: transfer amount exceeds balance`
/// with its own escrow sitting idle on-chain (#2072).
///
/// `getPools` is the chain's answer to the question the store could not, so ask
/// it before opening anything, and after an open whose outcome was not seen.
/// The newest solvent `Open` pool wins: pools are
/// enumerated oldest-first and a later one is the one a previous adoption cycle
/// would have been using.
///
/// The enumeration runs whether or not anything is adopted, and that is the
/// second half of the job: every open pool beside the one in use is a deposit
/// this node is not spending, and [`report_stranded_pools`] is the only thing
/// that names them. Reporting them solely after an adoption would leave the
/// steady state — an intact store and a deposit the store does not track —
/// permanently silent.
///
/// Adopting is deliberately softer than the rest of bootstrap. A failure here
/// adopts nothing and returns [`Reconciled::Unknown`] (a stale or foreign row
/// it already dropped stays dropped), so the first miss falls through to the
/// ordinary lazy open — an RPC blip while enumerating must not disable buying
/// for the life of the process the way a failed approval does.
///
/// The open task runs this too, when an `openPool` whose outcome it did not
/// see has spent its nonce ([`settle_unconfirmed_open`]). `run` pins every pool
/// read to the block where the nonce reads as spent, so "no pool appeared"
/// ([`Reconciled::NoneHeld`]) is an answer about the same chain state.
async fn reconcile_with_chain<P: Provider + Clone>(
    contract: &PaymentPool::PaymentPoolInstance<P>,
    deployment: Deployment,
    store: &Arc<dyn BuyerPoolStore>,
    owner: Address,
    token: Address,
    run: ReconcileRun,
    metrics: &Arc<Metrics>,
) -> Reconciled {
    // Resolve every verdict here, at the one point that can act on each, so the
    // rest of the function carries only an `Option<PoolId>`. Leaving an
    // unreadable store alive downstream would let a future edit turn "could not
    // read" into "the store is empty, go open a pool" — the duplicate-deposit
    // bug — without a compile error.
    let tracked: Option<PoolId> = match adoption_applies(store, owner, deployment, run) {
        AdoptionCheck::Unknown => {
            if run.is_bootstrap() {
                metrics.buyer_pool_adoption_failure();
            }
            return Reconciled::Unknown;
        }
        AdoptionCheck::Applies => None,
        AdoptionCheck::AlreadyTracked(pool_id) => Some(pool_id),
    };

    let Some(pools) = enumerate_open_pools(contract, owner, tracked.is_none(), run, metrics).await
    else {
        return Reconciled::Unknown;
    };

    let candidate = match tracked {
        Some(pool_id) => match reconcile_tracked(&pools, store, deployment, owner, pool_id, run) {
            TrackedOutcome::Keep => return Reconciled::KeptTracked(pool_id),
            TrackedOutcome::Undecided => return Reconciled::Unknown,
            TrackedOutcome::Replace(candidate) => candidate,
        },
        None => pools.newest_solvent(),
    };

    let Some((pool_id, pool)) = candidate else {
        // A pool whose read faulted may be the one an adoption would take.
        return if pools.unreadable.is_empty() {
            Reconciled::NoneHeld
        } else {
            Reconciled::Unknown
        };
    };
    // The row has no lanes to account for what the pool already paid out, so it
    // keeps `totalRedeemed` until the lanes it seeds from chain take it over.
    let state = BuyerPoolState::adopt(
        pool_id,
        deployment,
        owner,
        token,
        U256::from(pool.deposit),
        U256::from(pool.totalRedeemed),
    );
    if let Err(err) = store.record(&state) {
        if run.is_bootstrap() {
            metrics.buyer_pool_adoption_failure();
        }
        warn!(
            %pool_id,
            error = %format_args!("{err:#}"),
            "could not persist the adopted pool; this node does not track it, so its deposit \
             is ESCROWED AND UNTRACKED. Fix the store's disk and restart the node, which adopts \
             the pool again"
        );
        return Reconciled::Unrecorded(pool_id);
    }
    report_stranded_pools(&pools.recoverable_beside(pool_id), pools.unreadable.len());
    info!(
        %pool_id,
        deposit = pool.deposit,
        remaining = pool.deposit.saturating_sub(pool.totalRedeemed),
        "adopted this node's existing on-chain payment pool; not opening a second one"
    );
    Reconciled::Adopted(pool_id)
}

/// Every pool this `owner` holds on chain with its state, or `None` when the
/// chain could not be asked at all.
///
/// Runs on BOTH reconciliation paths, not only when adopting. A node whose
/// store is intact is the steady state, and it is exactly the state in which a
/// deposit the store does not track sits unnoticed: nothing else ever asks the
/// chain what this owner holds, so nothing ever names it (#2078).
///
/// `adopting` decides how a bootstrap failure is reported, and the distinction
/// matters: `decdn_buyer_pool_adoption_failures_total` means "could not tell
/// whether it already owned a pool and is about to open a second one", which is
/// what the runbook reads it as. A sweep that could not run beside an
/// already-tracked pool was never going to adopt anything, so it warns instead
/// of counting. A settle run opens nothing on a failure, so it never counts.
// Each `warn_at_bootstrap!` arm expands to two tracing calls, which is all the
// complexity the lint counts here.
#[allow(clippy::cognitive_complexity)]
async fn enumerate_open_pools<P: Provider + Clone>(
    contract: &PaymentPool::PaymentPoolInstance<P>,
    owner: Address,
    adopting: bool,
    run: ReconcileRun,
    metrics: &Arc<Metrics>,
) -> Option<OwnedPools> {
    let ids = match enumerate_owned_pools_at(contract, owner, run.at()).await {
        Ok(ids) => ids,
        Err(err) if adopting => {
            if run.is_bootstrap() {
                metrics.buyer_pool_adoption_failure();
            }
            warn_at_bootstrap!(
                run,
                error = %sanitize_err_chain(&err),
                "could not enumerate this node's on-chain pools; a pool it already owns \
                 stays unadopted and the next miss opens a fresh one"
            );
            return None;
        }
        Err(err) => {
            warn_at_bootstrap!(
                run,
                error = %sanitize_err_chain(&err),
                "could not enumerate this node's on-chain pools; a deposit stranded beside \
                 the pool it is using would go unreported this pass"
            );
            return None;
        }
    };
    Some(OwnedPools::walk(contract, ids, run).await)
}

/// What reconciliation should do about the pool the store already tracks.
enum TrackedOutcome {
    /// Keep the row and adopt nothing this pass: the chain lists it as open.
    Keep,
    /// Keep the row and adopt nothing this pass, without knowing whether the
    /// pool is still open: its read faulted, or its stale row would not drop.
    Undecided,
    /// The row is gone; adopt this candidate, if any.
    Replace(Option<(PoolId, PaymentPool::Pool)>),
}

/// Decide the fate of the pool the store tracks, against what the chain said.
///
/// The three answers are deliberately not two. Only a pool read successfully
/// and found not `Open` justifies deleting the node's sole record that it owns
/// a funded deposit; a read that faulted leaves the row exactly where it is.
/// Collapsing those two would turn one transient RPC error at bootstrap into a
/// forgotten pool plus a second escrow — the #2072 failure, self-inflicted.
fn reconcile_tracked(
    pools: &OwnedPools,
    store: &Arc<dyn BuyerPoolStore>,
    deployment: Deployment,
    owner: Address,
    pool_id: PoolId,
    run: ReconcileRun,
) -> TrackedOutcome {
    match pools.tracked_status(pool_id) {
        // In use. Everything else this owner holds open is stranded, including
        // pools this node never chose and would never have selected.
        TrackedStatus::Open => {
            report_stranded_pools(&pools.recoverable_beside(pool_id), pools.unreadable.len());
            TrackedOutcome::Keep
        }
        TrackedStatus::Unknown => {
            warn_at_bootstrap!(
                run,
                %pool_id,
                "could not read the tracked buyer pool's on-chain status; keeping the row. A \
                 pool this node owns must not be dropped because one read failed — the next \
                 reconciliation asks again"
            );
            TrackedOutcome::Undecided
        }
        TrackedStatus::NotOpen => {
            if drop_stale_row(store, deployment, owner, pool_id) {
                TrackedOutcome::Replace(pools.newest_solvent())
            } else {
                TrackedOutcome::Undecided
            }
        }
    }
}

/// Forget a tracked row whose pool the chain no longer lists as open, so the
/// caller may adopt or open a replacement. Returns whether the row is gone.
///
/// `redeemMany` rejects a voucher on a `Closed` pool outright, and on a
/// `Closing` one once `block.timestamp >= disputeDeadline`. Inside the dispute
/// window a `Closing` pool still redeems, so the wedge is not immediate — it
/// becomes total when the window elapses, and the residual is refunded to the
/// owner at `reclaim` regardless. [`BuyerPoolService::reuse_or_report`] reads
/// the tracked row without a status check, so a node that kept this row would
/// pin every pull to that pool and, past the deadline, stream bytes it cannot
/// pay for. This is the state `decdn pool close --pool-id` run from a node host
/// leaves behind: it lands the close on chain but cannot write the daemon's
/// store.
///
/// A failed forget does NOT count as an adoption failure. That counter means
/// "could not tell whether it already owns a pool, and is about to open a
/// second one", which the runbook reads it as; a node whose forget failed
/// keeps reusing the pool it already has and opens nothing. It is stuck, not
/// duplicating, so it warns instead.
fn drop_stale_row(
    store: &Arc<dyn BuyerPoolStore>,
    deployment: Deployment,
    owner: Address,
    pool_id: PoolId,
) -> bool {
    warn!(
        %pool_id,
        "the tracked buyer pool is no longer open on chain; dropping the stale row so this \
         node stops pinning its pulls to a pool that can fund no voucher"
    );
    if let Err(err) = store.forget_if_pool(deployment, owner, pool_id) {
        warn!(
            %pool_id,
            error = %format_args!("{err:#}"),
            "could not drop the stale buyer pool row; this node keeps reusing a pool whose \
             vouchers stop redeeming at its dispute deadline, until the store recovers"
        );
        return false;
    }
    true
}

/// What bootstrap knows about whether `owner` already has a tracked pool.
///
/// Distinguishes "no pool tracked on this deployment", "a pool tracked on
/// it", and "the store could not be read". "There is no pool" and "the store
/// could not be read" want the same action for opposite reasons, and only the
/// former justifies adopting while only the latter is a fault worth counting.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AdoptionCheck {
    /// The store holds no pool for this owner on this deployment, so adoption
    /// applies.
    Applies,
    /// The store already tracks this pool; there is nothing to adopt. The id
    /// rides along because the stranded set is "every other open pool", and
    /// the tracked pool is not necessarily the one an adoption would pick.
    AlreadyTracked(PoolId),
    /// The store could not be read, so what it holds is unknown.
    Unknown,
}

/// Decide whether adoption applies to `owner`.
///
/// An unreadable store answers [`AdoptionCheck::Unknown`], never `Applies`:
/// writing an adopted row into a store whose contents are unknown risks a second
/// row beside one already there, which is the failure adoption exists to prevent.
fn adoption_applies(
    store: &Arc<dyn BuyerPoolStore>,
    owner: Address,
    deployment: Deployment,
    run: ReconcileRun,
) -> AdoptionCheck {
    match store.get_by_owner(deployment, owner) {
        Ok(None) => AdoptionCheck::Applies,
        Ok(Some(state)) => AdoptionCheck::AlreadyTracked(state.pool_id),
        Err(err) => {
            warn_at_bootstrap!(
                run,
                error = %format_args!("{err:#}"),
                "buyer pool store read failed before on-chain reconciliation; \
                 skipping adoption and leaving the open path to report it"
            );
            AdoptionCheck::Unknown
        }
    }
}

/// Name the open pools this node holds and is not using, so their deposits are
/// recoverable. `unreadable` is how many pools could not be read this pass;
/// a non-zero count means the list below may be short.
///
/// Nothing else reports which ids they are: adoption takes one pool and the rest
/// are invisible, which is how a deposit stays stranded indefinitely.
///
/// The remedy names each pool explicitly. `--all` is refused on a node's data
/// dir precisely because it enumerates from chain and would close the pool this
/// node is paying from (#2078).
fn report_stranded_pools(stranded: &[PoolId], unreadable: usize) {
    if stranded.is_empty() {
        if unreadable > 0 {
            warn!(
                unreadable,
                "could not read every pool this node owns, so this pass cannot say whether it \
                 holds a stranded deposit; the absence of a stranded-pool warning is not \
                 evidence there is none"
            );
        }
        return;
    }
    warn!(
        count = stranded.len(),
        pools = ?stranded,
        unreadable,
        "this node owns further open payment pools it is not using; their deposits are \
         recoverable with `decdn pool close --pool-id <id>` then, after the dispute window, \
         `decdn pool reclaim --pool-id <id>`. Name each id: `--all` would close the pool this \
         node is using, and is refused on a node's data dir. Neither command clears this \
         node's own record — restart it afterwards if you closed the pool it is using"
    );
}

/// What a walk of this owner's on-chain pools learned, newest first.
///
/// The two fields are kept apart because their absence means opposite things.
/// A pool missing from [`Self::read`] because its `getPool` call faulted is
/// **not** known to be closed, and reading it as closed is what would let one
/// transient RPC error delete a live pool's row.
struct OwnedPools {
    /// Every pool whose state was read successfully, with that state, newest
    /// first. Includes pools of every status, not only `Open`.
    read: Vec<(PoolId, PaymentPool::Pool)>,
    /// Ids whose `getPool` call faulted. Nothing is known about these.
    unreadable: Vec<PoolId>,
}

/// What the chain says about the pool the store tracks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TrackedStatus {
    /// Read successfully and `Open`: this is the pool in use.
    Open,
    /// Read successfully and not `Open`: the row may be dropped.
    NotOpen,
    /// Nothing is known — the read faulted, or `getPools` did not list it at
    /// all. Either way the row stays.
    Unknown,
}

impl OwnedPools {
    /// Walk `ids`, reading each pool's on-chain state.
    ///
    /// `ids` arrives oldest-first from `getPools`, and this walks it in
    /// reverse: a later pool is the one a previous adoption cycle would have
    /// been using, and the earlier ones are what the cycle stranded. A pool
    /// whose state cannot be read is recorded as unreadable rather than
    /// failing the walk — one unreadable pool must not hide a live one behind
    /// it, and must not be mistaken for a closed one either. Every read uses
    /// `run`'s block.
    async fn walk<P: Provider + Clone>(
        contract: &PaymentPool::PaymentPoolInstance<P>,
        ids: Vec<PoolId>,
        run: ReconcileRun,
    ) -> Self {
        let mut read = Vec::new();
        let mut unreadable = Vec::new();
        for pool_id in ids.into_iter().rev() {
            match contract.getPool(pool_id).call().block(run.at()).await {
                Ok(pool) => read.push((pool_id, pool)),
                Err(err) => {
                    warn_at_bootstrap!(
                        run,
                        %pool_id,
                        error = %sanitize_error_sources(&err),
                        "could not read an owned pool's state; this pass cannot say whether it \
                         is open, so it is neither adopted nor reported as stranded"
                    );
                    unreadable.push(pool_id);
                }
            }
        }
        Self { read, unreadable }
    }

    /// What the chain says about `pool_id`.
    ///
    /// Answers [`TrackedStatus::Unknown`] for anything not read successfully,
    /// including an id `getPools` never listed. `getPools` is append-only —
    /// it derives ids from `ownerPoolNonce`, and `closePool`/`reclaim` only
    /// change a pool's status — so a tracked id it does not list is an
    /// anomaly, not evidence the pool is gone. Destroying a row on that
    /// evidence is exactly the mistake this type exists to prevent.
    fn tracked_status(&self, pool_id: PoolId) -> TrackedStatus {
        self.read.iter().find(|(id, _)| *id == pool_id).map_or(
            TrackedStatus::Unknown,
            |(_, pool)| {
                if matches!(pool.status, PaymentPool::Status::Open) {
                    TrackedStatus::Open
                } else {
                    TrackedStatus::NotOpen
                }
            },
        )
    }

    /// Every pool read as `Open`, newest first.
    fn open(&self) -> impl Iterator<Item = &(PoolId, PaymentPool::Pool)> {
        self.read
            .iter()
            .filter(|(_, pool)| matches!(pool.status, PaymentPool::Status::Open))
    }

    /// The newest `Open` pool that still has something to spend.
    ///
    /// A fully-redeemed pool is still `Open` on chain, and adopting one would
    /// wedge the node: `reuse_or_report` would answer `Some` forever, so no
    /// fresh pool would ever open, against a deposit that can fund no voucher.
    fn newest_solvent(&self) -> Option<(PoolId, PaymentPool::Pool)> {
        self.open()
            .find(|(_, pool)| pool.deposit > pool.totalRedeemed)
            .map(|(id, pool)| (*id, pool.clone()))
    }

    /// Every open pool other than `in_use` that still holds something to
    /// recover — the set [`report_stranded_pools`] names.
    ///
    /// Solvency is the filter because the warning promises the deposits are
    /// recoverable, and a fully-redeemed pool refunds nothing: `reclaim`
    /// returns `deposit - totalRedeemed`. It is the same test that decides
    /// adoptability, so a pool this node would refuse to adopt is also one it
    /// will not ask an operator to chase.
    ///
    /// Pools whose read faulted are absent, so this list can under-report. The
    /// per-pool warning in [`Self::walk`] is what says the answer is partial.
    fn recoverable_beside(&self, in_use: PoolId) -> Vec<PoolId> {
        self.open()
            .filter(|(id, pool)| *id != in_use && pool.deposit > pool.totalRedeemed)
            .map(|(id, _)| *id)
            .collect()
    }
}

/// Open the node's buyer pool and persist it, unless a concurrent open already
/// landed one for this owner (the fast-path miss that spawned this task read the
/// store BEFORE the slot lock, so a previous open could have persisted in the
/// gap). A tracked pool named `replacing` no longer accepts funds, so it does not
/// count as that landed pool. Detached, so every failure leg reports for itself:
/// by the time it fails there may be nobody waiting to observe the `Err`.
///
/// The store must commit a write before the `openPool` is sent
/// ([`BuyerPoolStore::confirm_writable`]), so a store that refuses writes opens
/// no pool it could not record.
///
/// An `openPool` whose outcome the task did not see ([`OpenUnconfirmed`]) keeps
/// the task, and so the open slot, until the chain resolves it
/// ([`settle_unconfirmed_open`]). Releasing the slot earlier lets the next miss
/// escrow a second deposit beside one that may still mine (#2415).
#[allow(clippy::cognitive_complexity)]
async fn run_open<P: Provider + Clone>(
    contract: &PaymentPool::PaymentPoolInstance<P>,
    store: &Arc<dyn BuyerPoolStore>,
    open: OpenRequest,
    replacing: Option<PoolId>,
    live_pools: &LivePools,
    hold: &SlotHold,
    metrics: &Arc<Metrics>,
) -> Result<()> {
    // Re-check under the slot: a previous open for this owner may have persisted
    // between the caller's fast-path miss and our claiming the slot.
    match store.get_by_owner(open.deployment, open.owner) {
        Ok(Some(state)) if Some(state.pool_id) != replacing => {
            debug!("a live buyer pool appeared while claiming the open slot; not opening a second");
            return Ok(());
        }
        Ok(_) => {}
        Err(err) => {
            error!(error = %err, "buyer pool store read failed under the open slot; cannot open a pool");
            metrics.node_pull_pool_open_failure();
            return Err(anyhow::Error::new(err))
                .context("look up the node's buyer pool under the open slot")
                .context(OpenReported)
                .context(LocalPullFault);
        }
    }

    // The row to write exists only once the open mines, so the store proves that
    // it takes writes before the deposit leaves the wallet.
    if let Err(err) = store.confirm_writable() {
        error!(
            error = %err,
            "the buyer pool store refuses writes, so this node opens no pool: it could not \
             record one. Fix the store's disk and restart the node"
        );
        metrics.node_pull_pool_open_failure();
        return Err(anyhow::Error::new(err))
            .context("confirm that the buyer store takes writes before an openPool")
            .context(OpenReported)
            .context(LocalPullFault);
    }

    // The open task is the reporter for every one of its legs, so this one meters
    // and logs here and marks the error `OpenReported` — a caller still waiting on
    // the shared open must not restate it. Metering the by-reason sibling here too
    // is what keeps the unlabeled total and the family reconcilable: the classifier's
    // residual arm never sees a leg that reports itself.
    //
    // `InsufficientDeposit` and `RpcError` are additionally `LocalPullFault`, because
    // neither can be answered by trying a different provider. `openPool(uint64 deposit)`
    // names no provider: every candidate re-runs the identical call against the identical
    // contract through the identical RPC. A wallet that cannot fund a deposit cannot pay
    // anyone, and a chain lane that cannot carry the transaction cannot carry it for
    // anyone — so walking the candidate list burns `MAX_PROVIDER_ATTEMPTS` futile opens.
    // The marker stops that walk at the first failure. What the client
    // hears is the pool-open classifier's call, not the marker's: a wallet that cannot
    // fund a deposit answers `NotFound`, because the funding problem is this node's, not
    // the requester's (ADR 005 §Open-time refusal classes) (#1560).
    //
    // `ContractRevert` stays unmarked: it is deterministic on-chain state (a paused
    // contract, a future revert reason), it is metered by reason, and it does not say
    // this node is unable to pay — another candidate may still deliver.
    let landed = match open_pool(
        contract,
        open.deployment,
        open.token,
        open.owner,
        open.deposit,
        // The open runs in a detached task, so no pull's cancellation drops
        // this wait, and an error names its tx. Only shutdown drops it, and
        // the `info` broadcast line names the tx then (#2415).
        None,
        // Bounded: a lapse is an `OpenUnconfirmed` like a failed read, so
        // `settle_unconfirmed_open` takes over and keeps the open slot until the
        // chain resolves the open. That is also how an `openPool` dropped from
        // the mempool reaches the settle loop's re-send.
        Some(RECEIPT_TIMEOUT),
        // No `approve` runs just before the open: the bootstrap grants the
        // standing allowance.
        None,
    )
    .await
    {
        // With no handle, nothing reads the pending entry the guard holds.
        Ok((opened, _unrecorded)) => Ok(Landed::Opened(Box::new(opened))),
        Err(err) => match err.downcast_ref::<OpenUnconfirmed>().copied() {
            Some(unconfirmed) => {
                settle_unconfirmed_open(contract, store, &open, unconfirmed, err, hold, metrics)
                    .await
            }
            None => Err(err),
        },
    };
    let opened = match landed {
        Ok(Landed::Opened(opened)) => opened,
        Ok(Landed::Adopted(pool_id)) => {
            live_pools.note(pool_id);
            return Ok(());
        }
        Err(err) => {
            error!(error = %sanitize_err_chain(&err), "buyer pool open failed");
            metrics.node_pull_pool_open_failure();
            let reason = err.downcast_ref::<PoolOpenFailureReason>().copied();
            if let Some(reason) = reason {
                metrics.pool_open_failure_by_reason(reason);
            }
            let node_wide = matches!(
                reason,
                Some(PoolOpenFailureReason::InsufficientDeposit | PoolOpenFailureReason::RpcError)
            );
            let err = err.context(OpenReported);
            return Err(if node_wide {
                err.context(LocalPullFault)
            } else {
                err
            });
        }
    };

    live_pools.note(opened.state.pool_id);
    if let Err(err) = store.record(&opened.state) {
        // The deposit is escrowed on-chain (`openPool` mined) but the row could not
        // be persisted — escrowed-but-untracked. Log the tx so an operator can
        // reconcile; the funds are safe on-chain, and re-persisting is idempotent.
        error!(
            tx = %opened.tx,
            pool_id = %opened.state.pool_id,
            error = %err,
            "buyer pool opened on-chain but its row could not be persisted; the deposit is \
             ESCROWED AND UNTRACKED — fix the store and restart the node, which adopts the pool \
             if the store tracks none or one the chain shows closing or closed"
        );
        metrics.node_pull_pool_open_failure();
        return Err(anyhow::Error::new(err))
            .context("persist opened buyer pool")
            .context(OpenReported)
            .context(LocalPullFault);
    }
    info!(pool_id = %opened.state.pool_id, deposit = %open.deposit, "opened buyer payment pool");
    Ok(())
}

/// The `openPool` an open task sends: what [`open_pool`] sends, and what
/// [`opened_from_receipt`] needs to rebuild its result from a receipt read later.
struct OpenRequest {
    deployment: Deployment,
    token: Address,
    owner: Address,
    deposit: U256,
}

/// What an open task's `openPool` produced, split by who records the row.
#[derive(Debug)]
enum Landed {
    /// A pool for [`run_open`] to record: a fresh open, or an unconfirmed one
    /// whose receipt arrived later.
    Opened(Box<OpenedPool>),
    /// Reconciliation adopted the owner's newest solvent pool and recorded its
    /// row. It is this open's pool if the open escrowed.
    Adopted(PoolId),
}

/// Whether a task holds its slot (the open slot or the top-up slot) for a
/// transaction whose outcome it has not seen ([`settle_unconfirmed_open`],
/// [`settle_unconfirmed_top_up`]).
///
/// That wait can last as long as the chain takes to resolve the transaction,
/// so a caller that needs the outcome fails at once as this node's own fault
/// instead of waiting out its budget: a miss that needs a pool
/// ([`BuyerPoolService::held_open_error`]), or a funding recovery step
/// ([`BuyerPoolService::held_topup_error`]). A refill for the same pool that
/// finds the top-up slot held joins it and claims nothing; a refill for
/// another pool does nothing. [`Self::wait_held`] serves the open
/// slot only: an open joiner abandons its wait once the hold begins, but a
/// recovery step that joined a `topUp` before its settle began waits for the
/// outcome. `publish` exports the state on the slot's gauge.
///
/// A hold has one holder at a time: the slot's single task.
#[derive(Clone)]
struct SlotHold {
    held: Arc<tokio::sync::watch::Sender<bool>>,
    publish: fn(&Metrics, bool),
}

impl SlotHold {
    /// The open slot's hold, published on `decdn_buyer_pool_open_unresolved`.
    fn open() -> Self {
        Self::new(Metrics::set_buyer_pool_open_unresolved)
    }

    /// The top-up slot's hold, published on `decdn_buyer_topup_unresolved`.
    fn top_up() -> Self {
        Self::new(Metrics::set_buyer_topup_unresolved)
    }

    /// A hold that is not held, and publishes on `publish`.
    fn new(publish: fn(&Metrics, bool)) -> Self {
        Self {
            held: Arc::new(tokio::sync::watch::channel(false).0),
            publish,
        }
    }

    /// Mark the slot held until the returned guard drops, and publish it.
    fn hold(&self, metrics: &Arc<Metrics>) -> HeldGuard {
        let was_held = self.held.send_replace(true);
        debug_assert!(
            !was_held,
            "a slot hold has one holder: the slot's single task"
        );
        (self.publish)(metrics, true);
        HeldGuard {
            held: Arc::clone(&self.held),
            publish: self.publish,
            metrics: Arc::clone(metrics),
        }
    }

    /// Whether the slot is held now.
    fn is_held(&self) -> bool {
        *self.held.borrow()
    }

    /// Resolve once the slot is held, at once if it is held now.
    async fn wait_held(&self) {
        let mut held = self.held.subscribe();
        if held.wait_for(|held| *held).await.is_err() {
            // `self` keeps the sender alive, so this is unreachable; never
            // resolving is the answer that cannot fail a caller by mistake.
            std::future::pending::<()>().await;
        }
    }
}

/// Clears a [`SlotHold`] when the settle loop ends on any path, including an
/// abort of the task that runs it.
struct HeldGuard {
    held: Arc<tokio::sync::watch::Sender<bool>>,
    publish: fn(&Metrics, bool),
    metrics: Arc<Metrics>,
}

impl Drop for HeldGuard {
    fn drop(&mut self) {
        self.held.send_replace(false);
        (self.publish)(&self.metrics, false);
    }
}

/// Typed marker: the open slot is held for an `openPool` whose outcome the
/// chain has not resolved, so this node opens no pool until it does.
#[derive(Debug)]
struct OpenHeld;

impl std::fmt::Display for OpenHeld {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(
            "the buyer pool open is held for an unconfirmed openPool; this node opens no pool \
             until the chain resolves it",
        )
    }
}

impl std::error::Error for OpenHeld {}

/// Typed marker: the top-up slot is held for a `topUp` whose outcome the chain
/// has not resolved, so this node sends no other `topUp` until it does.
#[derive(Debug)]
struct TopUpHeld;

impl std::fmt::Display for TopUpHeld {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(
            "the top-up slot is held for an unconfirmed topUp; this node sends no other topUp \
             until the chain resolves it",
        )
    }
}

impl std::error::Error for TopUpHeld {}

/// Typed marker: the top-up slot holds a `topUp` for a pool other than the one
/// the caller funds. That `topUp` escrows into the other pool, so the caller
/// neither joins it nor sends a second `topUp` beside it.
#[derive(Debug)]
struct TopUpForOtherPool {
    /// The pool the caller funds.
    pool_id: PoolId,
    /// The pool the slot's `topUp` escrows into.
    in_flight: PoolId,
}

impl std::fmt::Display for TopUpForOtherPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "the top-up slot holds a topUp for pool {}, not {}; this node sends no topUp for \
             {} until that topUp's task ends",
            self.in_flight, self.pool_id, self.pool_id
        )
    }
}

impl std::error::Error for TopUpForOtherPool {}

/// What one chain read says about a transaction (an `openPool` or a `topUp`)
/// whose outcome the task that sent it did not see.
#[derive(Debug)]
enum NonceResolution {
    /// A known transaction sent at the nonce mined; this is its receipt, which
    /// may record a revert.
    Mined(Box<alloy::rpc::types::TransactionReceipt>),
    /// The account's nonce at `block` has passed the transaction's, and no
    /// receipt is in hand. The transaction has mined or never will, so pool
    /// state read at `block` answers whether it escrowed.
    NonceSpent {
        /// The block the nonce was read at.
        block: u64,
    },
    /// A pending transaction holds the nonce, so the transaction may still mine.
    Pending,
    /// An earlier nonce of this account is not confirmed, so nothing at the
    /// transaction's nonce can mine yet. The pending count stops at the first
    /// gap, so it cannot say whether a transaction waits at the nonce behind it.
    Queued,
    /// The account's confirmed nonce is the transaction's, and this RPC sees no
    /// transaction at it. The task re-sends at that nonce, so the re-send and
    /// the first transaction cannot both mine.
    Vacant,
}

/// Hold the open slot until the chain resolves `unconfirmed`, then report what
/// the open produced.
///
/// The slot is released only once a receipt is in hand or the open's nonce is
/// spent. A timer never decides:
///
/// - A receipt for any `openPool` sent at the nonce is the open's own record.
/// - A nonce the chain shows spent at block `B`, with no receipt in hand, means
///   the open has mined or never will. [`reconcile_with_chain`] then reads
///   `getPools` at `B`, so "adopted" and "holds no pool" are answers about the
///   same chain state as the nonce. A load-balanced RPC backend that has not
///   reached `B` fails the read, and the next tick asks again.
/// - A pending transaction at the nonce may still mine, so the task waits,
///   however long that takes. An earlier nonce that is not confirmed makes it
///   wait the same way: nothing at the open's nonce can mine before it.
/// - A nonce that the account has reached and no transaction holds gets a
///   fresh `openPool` at that same nonce ([`send_open_pool`]). Two transactions at one nonce cannot both
///   mine, so the re-send and a first open that resurfaces escrow at most one
///   deposit between them. Releasing the slot instead would let the next open
///   read a later pending nonce, and then both could mine.
///
/// A failed read, a failed re-send, and a reconciliation that cannot answer
/// all wait for the next tick. A reconciliation that cannot answer also
/// doubles the wait before the next one, up to [`OPEN_RECONCILE_MAX_BACKOFF`],
/// because each one walks every pool the owner has opened. While the task waits, `hold` makes callers fail
/// fast, and a warning repeats every [`OPEN_UNRESOLVED_WARN_INTERVAL`] with the
/// elapsed time and the last thing the chain said.
///
/// # Errors
///
/// - The open escrowed nothing: its nonce is spent and the owner holds no
///   open pool. The error is a fresh [`PoolOpenFailureReason::RpcError`]
///   without the [`OpenUnconfirmed`] marker, because the outcome is known.
/// - A pool to adopt exists but its row could not be recorded: the deposit is
///   escrowed and untracked, marked [`LocalPullFault`].
/// - The [`opened_from_receipt`] error for a mined receipt: a revert, a
///   missing `PoolOpened` event (escrowed but untracked), or a signing fault.
async fn settle_unconfirmed_open<P: Provider + Clone>(
    contract: &PaymentPool::PaymentPoolInstance<P>,
    store: &Arc<dyn BuyerPoolStore>,
    open: &OpenRequest,
    unconfirmed: OpenUnconfirmed,
    err: anyhow::Error,
    hold: &SlotHold,
    metrics: &Arc<Metrics>,
) -> Result<Landed> {
    let _held = hold.hold(metrics);
    let started = tokio::time::Instant::now();
    let mut settling = Settling {
        nonce: unconfirmed.nonce,
        txs: unconfirmed.tx.into_iter().collect(),
        original: sanitize_err_chain(&err),
        started,
        next_reconcile: started,
        reconcile_backoff: OPEN_RESOLVE_INTERVAL,
    };
    warn!(
        nonce = settling.nonce,
        txs = ?settling.txs,
        error = %settling.original,
        "openPool outcome unknown; holding the open slot until the chain resolves it, so \
         no second deposit escrows beside it"
    );
    let mut ticker = tokio::time::interval(OPEN_RESOLVE_INTERVAL);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut last_warned = settling.started;
    let mut last_seen = String::from("no chain read has answered yet");
    loop {
        ticker.tick().await;
        if last_warned.elapsed() >= OPEN_UNRESOLVED_WARN_INTERVAL {
            last_warned = tokio::time::Instant::now();
            warn!(
                nonce = settling.nonce,
                txs = ?settling.txs,
                elapsed = ?settling.started.elapsed(),
                last = %last_seen,
                "still holding the open slot for an unconfirmed openPool; this node opens no \
                 buyer pool until the chain resolves it"
            );
        }
        match settling.tick(contract, store, open, metrics).await {
            Tick::Wait(seen) => last_seen = seen,
            Tick::Done(landed) => return landed,
        }
    }
}

/// The open task's state while it settles an unconfirmed `openPool`.
struct Settling {
    /// The nonce every `openPool` of this open is sent at.
    nonce: u64,
    /// The `openPool` transactions known at `nonce`, oldest first, at most
    /// [`MAX_OPEN_TXS`].
    txs: Vec<TxHash>,
    /// The error that left the open unconfirmed, sanitized for logs.
    original: String,
    /// When the settle loop began.
    started: tokio::time::Instant,
    /// The earliest time the next reconciliation may run.
    next_reconcile: tokio::time::Instant,
    /// How long the wait before the next reconciliation grows to after one that
    /// cannot answer, at most [`OPEN_RECONCILE_MAX_BACKOFF`].
    reconcile_backoff: Duration,
}

/// What one settle tick decided, for an open (`T` = [`Landed`]) or a top-up
/// (`T` = [`SettledTopUp`]).
enum Tick<T> {
    /// Keep waiting; this is what the chain, the store or a re-send said.
    Wait(String),
    /// The transaction is resolved.
    Done(Result<T>),
}

impl Settling {
    /// Read the chain once and act on what it says.
    async fn tick<P: Provider + Clone>(
        &mut self,
        contract: &PaymentPool::PaymentPoolInstance<P>,
        store: &Arc<dyn BuyerPoolStore>,
        open: &OpenRequest,
        metrics: &Arc<Metrics>,
    ) -> Tick<Landed> {
        let resolution = match resolve_unconfirmed_tx(contract, open.owner, self.nonce, &self.txs)
            .await
        {
            Ok(resolution) => resolution,
            Err(err) => {
                let seen = format!("a chain read failed: {}", sanitize_err_chain(&err));
                debug!(nonce = self.nonce, last = %seen, "could not read the unconfirmed openPool's state");
                return Tick::Wait(seen);
            }
        };
        match resolution {
            NonceResolution::Pending => Tick::Wait("a pending transaction holds the nonce".into()),
            NonceResolution::Queued => {
                Tick::Wait("an earlier nonce of this account is not confirmed".into())
            }
            NonceResolution::Vacant => Tick::Wait(self.resend(contract, open).await),
            NonceResolution::Mined(receipt) => {
                let tx = receipt.transaction_hash;
                info!(
                    nonce = self.nonce,
                    %tx,
                    elapsed = ?self.started.elapsed(),
                    "unconfirmed openPool resolved: a transaction at its nonce mined"
                );
                Tick::Done(
                    opened_from_receipt(
                        &receipt,
                        tx,
                        open.deployment,
                        open.token,
                        open.owner,
                        open.deposit,
                    )
                    .map(|opened| Landed::Opened(Box::new(opened))),
                )
            }
            NonceResolution::NonceSpent { block } => {
                let now = tokio::time::Instant::now();
                if now < self.next_reconcile {
                    return Tick::Wait(format!(
                        "the nonce is spent at block {block}; the next reconciliation is due in \
                         {:?}",
                        self.next_reconcile - now
                    ));
                }
                let run = ReconcileRun::Settle { block };
                let reconciled = reconcile_with_chain(
                    contract,
                    open.deployment,
                    store,
                    open.owner,
                    open.token,
                    run,
                    metrics,
                )
                .await;
                self.spent(block, reconciled)
            }
        }
    }

    /// Send a fresh `openPool` at the nonce no transaction holds, and say what
    /// happened.
    async fn resend<P: Provider + Clone>(
        &mut self,
        contract: &PaymentPool::PaymentPoolInstance<P>,
        open: &OpenRequest,
    ) -> String {
        match send_open_pool(contract, open.owner, open.deposit, self.nonce).await {
            Ok(tx) => {
                info!(
                    nonce = self.nonce,
                    %tx,
                    "no transaction holds the unconfirmed openPool's nonce; re-sent openPool \
                     at that nonce"
                );
                if self.txs.len() >= MAX_OPEN_TXS {
                    self.txs.remove(0);
                }
                self.txs.push(tx);
                format!("re-sent openPool at the nonce as {tx}")
            }
            Err(err) => {
                let seen = format!(
                    "no transaction holds the nonce, and the re-send failed: {}",
                    sanitize_err_chain(&err)
                );
                debug!(nonce = self.nonce, last = %seen, "could not re-send the openPool");
                seen
            }
        }
    }

    /// Act on what reconciliation found once the nonce is spent at `block`.
    fn spent(&mut self, block: u64, reconciled: Reconciled) -> Tick<Landed> {
        let nonce = self.nonce;
        match reconciled {
            Reconciled::Adopted(pool_id) => {
                info!(
                    nonce,
                    block,
                    %pool_id,
                    elapsed = ?self.started.elapsed(),
                    "unconfirmed openPool resolved: its nonce is spent, and the owner's newest \
                     solvent pool is adopted"
                );
                Tick::Done(Ok(Landed::Adopted(pool_id)))
            }
            Reconciled::NoneHeld => {
                info!(
                    nonce,
                    block,
                    elapsed = ?self.started.elapsed(),
                    "unconfirmed openPool resolved: its nonce is spent and the owner holds no \
                     open pool, so it escrowed nothing"
                );
                Tick::Done(Err(anyhow::anyhow!(
                    "the openPool nonce {nonce} is spent at block {block} and this owner holds \
                     no open pool there, so the open escrowed nothing: {}",
                    self.original
                )
                .context(PoolOpenFailureReason::RpcError)))
            }
            Reconciled::Unrecorded(pool_id) => {
                error!(
                    nonce,
                    %pool_id,
                    "the pool an unconfirmed openPool resolved to could not be recorded; the \
                     deposit is ESCROWED AND UNTRACKED"
                );
                Tick::Done(Err(anyhow::anyhow!(
                    "buyer pool {pool_id} could not be recorded after an unconfirmed openPool; \
                     the deposit is escrowed but untracked"
                )
                .context(LocalPullFault)))
            }
            Reconciled::KeptTracked(_) | Reconciled::Unknown => {
                self.next_reconcile = tokio::time::Instant::now() + self.reconcile_backoff;
                self.reconcile_backoff = self
                    .reconcile_backoff
                    .saturating_mul(2)
                    .min(OPEN_RECONCILE_MAX_BACKOFF);
                Tick::Wait(format!(
                    "the nonce is spent at block {block}, but reconciliation could not answer"
                ))
            }
        }
    }
}

/// One read of the chain for an unconfirmed transaction of `owner` at `nonce`,
/// whose known hashes are `txs`.
///
/// # Errors
///
/// An RPC read failed.
async fn resolve_unconfirmed_tx<P: Provider + Clone>(
    contract: &PaymentPool::PaymentPoolInstance<P>,
    owner: Address,
    nonce: u64,
    txs: &[TxHash],
) -> Result<NonceResolution> {
    let provider = contract.provider();
    if let Some(receipt) = first_receipt(provider, txs).await? {
        return Ok(NonceResolution::Mined(receipt));
    }
    let block = provider
        .get_block_number()
        .await
        .context("read the block number")?;
    let confirmed = provider
        .get_transaction_count(owner)
        .number(block)
        .await
        .context("read the confirmed nonce")?;
    if confirmed > nonce {
        // A transaction may have mined between the first receipt read and the
        // nonce read, so read the receipts again before reading pool state.
        if let Some(receipt) = first_receipt(provider, txs).await? {
            return Ok(NonceResolution::Mined(receipt));
        }
        return Ok(NonceResolution::NonceSpent { block });
    }
    if confirmed < nonce {
        return Ok(NonceResolution::Queued);
    }
    let pending = provider
        .get_transaction_count(owner)
        .pending()
        .await
        .context("read the pending nonce")?;
    Ok(if pending > nonce {
        NonceResolution::Pending
    } else {
        NonceResolution::Vacant
    })
}

/// The first receipt found among `txs`, which share one nonce, so at most one
/// of them can have mined.
///
/// # Errors
///
/// A receipt read failed.
async fn first_receipt<P: Provider>(
    provider: &P,
    txs: &[TxHash],
) -> Result<Option<Box<alloy::rpc::types::TransactionReceipt>>> {
    for &tx in txs {
        if let Some(receipt) = provider
            .get_transaction_receipt(tx)
            .await
            .context("read a receipt")?
        {
            return Ok(Some(Box::new(receipt)));
        }
    }
    Ok(None)
}

/// Background reclaim sweep: complete the grace-window `reclaim` of the node's
/// pool once it has been closed and its grace window has elapsed, refunding the
/// residual and dropping the local row. It reads only the pool the store tracks,
/// so a closing pool that another one replaced is the operator's to reclaim.
/// Best-effort — errors are logged, never
/// fatal. The node does not auto-close its pool (it is long-lived and reused); a
/// close is initiated on shutdown/operator action, and this sweep finishes the
/// refund permissionlessly (ADR 003 § Redemption and Close).
#[allow(clippy::too_many_arguments)] // the task owns each of these for its lifetime.
async fn reclaim_loop<P: Provider + Clone>(
    contract: PaymentPool::PaymentPoolInstance<P>,
    store: Arc<dyn BuyerPoolStore>,
    deployment: Deployment,
    owner: Address,
    token: Address,
    live_pools: LivePools,
    metrics: Arc<Metrics>,
    wallet: Arc<BuyerWallet>,
) {
    let mut ticker = tokio::time::interval(RECLAIM_SWEEP_INTERVAL);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        ticker.tick().await;
        reclaim_once(&contract, &store, deployment, owner, &live_pools, &metrics).await;
        publish_buyer_wallet_usdc(contract.provider(), token, owner, &metrics, &wallet).await;
    }
}

/// What the buyer leg knows about its own wallet, shared with
/// `admin_v1_status` (#2603): whether node-to-node pull-through is on, and
/// the wallet's USDC as last read (`publish_buyer_wallet_usdc`).
#[derive(Debug, Default)]
pub struct BuyerWallet {
    pull_through: bool,
    usdc: Mutex<Option<U256>>,
}

impl BuyerWallet {
    /// A wallet not read yet, on a node whose pull-through is `pull_through`.
    #[must_use]
    pub const fn new(pull_through: bool) -> Self {
        Self {
            pull_through,
            usdc: Mutex::new(None),
        }
    }

    /// Whether `cache.node_to_node_pull_through_enabled` resolved on.
    #[must_use]
    pub const fn pull_through(&self) -> bool {
        self.pull_through
    }

    /// The wallet's USDC balance in base units as last read, or `None` before
    /// the first read succeeds.
    #[must_use]
    pub fn usdc(&self) -> Option<U256> {
        *self
            .usdc
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Record a balance read.
    pub(crate) fn record(&self, balance: U256) {
        *self
            .usdc
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(balance);
    }
}

/// Read the buyer wallet's USDC balance and publish `decdn_buyer_wallet_usdc`.
///
/// Rides the reclaim sweep rather than a task of its own: the balance moves
/// only when this node opens or tops up a pool, so a sweep-cadence read is
/// ample, and it costs one `eth_call` an hour. Published at bootstrap too, so
/// the gauge is true from the first scrape instead of reading zero until the
/// first sweep — which is the exact reading the gauge exists to distinguish.
///
/// Best-effort: a failed read leaves the previous value standing rather than
/// publishing a zero the operator would read as an empty wallet.
///
/// A node with pull-through on and an empty wallet warns at each read, so
/// once an hour: the node cannot open or top up the pool its cache-miss pulls
/// pay from, and those misses end `NotFound` once the pool it holds runs dry.
async fn publish_buyer_wallet_usdc<P: Provider>(
    provider: &P,
    token: Address,
    owner: Address,
    metrics: &Arc<Metrics>,
    wallet: &BuyerWallet,
) {
    match Erc20::new(token, provider).balanceOf(owner).call().await {
        Ok(balance) => {
            metrics.set_buyer_wallet_usdc(balance);
            wallet.record(balance);
            if wallet.pull_through() && balance.is_zero() {
                warn!(
                    %owner,
                    %token,
                    "node-to-node pull-through is on, but the buyer wallet holds no USDC: the \
                     node cannot open or top up the pool its cache-miss pulls pay from. Fund \
                     the wallet with at least blockchain.buyer_working_deposit_micro_usdc"
                );
            }
        }
        Err(err) => {
            debug!(%token, %owner, error = %sanitize_error_sources(&err), "could not read the buyer wallet's USDC balance");
        }
    }
}

/// Chain head block timestamp. The grace-window pre-check compares against
/// `disputeDeadline`, which the contract set from `block.timestamp`, so it reads
/// the same clock the contract's `reclaim` gate uses rather than the node's wall
/// clock.
async fn head_timestamp<P: Provider>(provider: &P) -> Result<u64> {
    let block = provider
        .get_block(BlockId::latest())
        .await
        .context("read the latest block for the reclaim grace-window pre-check")?
        .ok_or_else(|| anyhow::anyhow!("no latest block"))?;
    Ok(block.header.timestamp)
}

/// One reclaim pass. Reads the node's tracked pool; if the on-chain pool has been
/// closed (`disputeDeadline > 0`) and its grace window has elapsed, submits
/// `reclaim` and forgets the row on success. `owner` must be the account the
/// contract's provider signs with: every warning of a reclaim that did not
/// land names it as `signer`, and a send with no tx hash resolves only through
/// that account's nonce.
#[allow(clippy::cognitive_complexity)]
async fn reclaim_once<P: Provider + Clone>(
    contract: &PaymentPool::PaymentPoolInstance<P>,
    store: &Arc<dyn BuyerPoolStore>,
    deployment: Deployment,
    owner: Address,
    live_pools: &LivePools,
    metrics: &Arc<Metrics>,
) {
    let Some(state) = (match store.get_by_owner(deployment, owner) {
        Ok(state) => state,
        Err(err) => {
            warn!(error = %err, "reclaim sweep: buyer pool store read failed");
            metrics.buyer_reclaim_failure();
            return;
        }
    }) else {
        return; // no pool tracked
    };

    let pool = match contract.getPool(state.pool_id).call().await {
        Ok(pool) => pool,
        Err(err) => {
            warn!(pool_id = %state.pool_id, error = %sanitize_error_sources(&err), "reclaim sweep: getPool failed");
            metrics.buyer_reclaim_failure();
            return;
        }
    };

    if pool.owner == owner {
        live_pools.note(state.pool_id);
    }

    // Reclaim is permissionless, so another caller may have reclaimed the pool
    // first. Nothing is left to reclaim, and a row that survives sends every later
    // fill to a pool that nodes answer `NotFound`, which no funding recovery step
    // replaces. Drop the row, so the next fill opens a new pool.
    if matches!(pool.status, PaymentPool::Status::Closed) {
        match store.forget_if_pool(deployment, owner, state.pool_id) {
            Ok(_) => info!(
                pool_id = %state.pool_id,
                "the buyer pool was already reclaimed; dropped the row"
            ),
            Err(err) => {
                warn!(pool_id = %state.pool_id, error = %err, "reclaim sweep: forget of a reclaimed pool failed");
                metrics.buyer_reclaim_failure();
            }
        }
        return;
    }

    // Not closed: nothing to reclaim yet.
    if pool.disputeDeadline == 0 {
        return;
    }

    // Still inside the grace window: skip the doomed submit. The deadline is
    // chain time (`closePool` set it from `block.timestamp`), so this pre-check
    // reads the chain head — not the node's wall clock — to match the
    // `block.timestamp >= disputeDeadline` gate the contract enforces on
    // `reclaim`. A head-read failure leaves the check optimistic (attempt the
    // reclaim; the contract is the authoritative backstop).
    match head_timestamp(contract.provider()).await {
        Ok(now) if now < pool.disputeDeadline => return,
        Ok(_) => {}
        Err(err) => {
            debug!(pool_id = %state.pool_id, error = %sanitize_err_chain(&err), "reclaim sweep: chain head read failed; attempting reclaim anyway");
        }
    }

    match contract.reclaim(state.pool_id).send().await {
        Ok(pending) => {
            let tx = *pending.tx_hash();
            // Bounded: a lapse only defers the reclaim. If it mined, the next
            // sweep finds the pool `Closed` and drops the row; if not, the
            // next sweep sends it again.
            match decdn_incentive::tx::await_receipt(pending, Some(RECEIPT_TIMEOUT)).await {
                Ok(receipt) if receipt.status() => {
                    // Only the `Err` leaves the row's fate unknown — `Ok(false)`
                    // means the compare-and-delete found no row for this pool, so
                    // nothing maps the owner to it. A surviving row would send a
                    // later reuse back to a `Closed` pool whose `deposit` field
                    // still reads healthy, so meter it like the sibling arms
                    // instead of dropping out of the sweep silently.
                    if let Err(err) = store.forget_if_pool(deployment, owner, state.pool_id) {
                        warn!(pool_id = %state.pool_id, %tx, error = %err, "reclaim sweep: forget after reclaim failed");
                        metrics.buyer_reclaim_failure();
                        return;
                    }
                    info!(pool_id = %state.pool_id, %tx, "reclaimed the buyer pool residual and dropped the row");
                }
                Ok(_) => {
                    warn!(pool_id = %state.pool_id, signer = %owner, %tx, "reclaim sweep: reclaim reverted");
                    metrics.buyer_reclaim_failure();
                }
                Err(err) => {
                    warn!(pool_id = %state.pool_id, signer = %owner, %tx, error = %sanitize_err_chain(&err), "reclaim sweep: reclaim receipt not read; the next sweep retries");
                    metrics.buyer_reclaim_failure();
                }
            }
        }
        // A send whose fate is unknown (no answer, or an answer that an earlier
        // copy may hold the nonce) may have mined. Either way the row stays: if
        // it mined, the next sweep finds the pool `Closed` and drops the row;
        // if not, the next sweep sends it again.
        Err(err) if decdn_incentive::tx::send_broadcast_unknown(&err) => {
            warn!(pool_id = %state.pool_id, signer = %owner, error = %sanitize_error_sources(&err), "reclaim sweep: reclaim send failed with no tx hash, but the transaction may be in a mempool; the next sweep retries");
            metrics.buyer_reclaim_failure();
        }
        Err(err) => {
            warn!(pool_id = %state.pool_id, signer = %owner, error = %sanitize_error_sources(&err), "reclaim sweep: reclaim submit failed");
            metrics.buyer_reclaim_failure();
        }
    }
}

#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    reason = "workspace anti-panic policy targets runtime code"
)]
#[cfg(test)]
mod tests;
