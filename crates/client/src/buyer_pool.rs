//! Buyer-side `PaymentPool` open kernel, shared by the node's node-to-node
//! cache-miss buyer (#744) and the CLI (`decdn get`, #940).
//!
//! The genuinely duplication-prone part — the `openPool` transaction, the
//! authoritative `PoolOpened`-from-receipt decode, the self-owned capability the
//! owner key signs for its lane key
//! ([`OwnedPayer`](crate::buyer_pool::OwnedPayer)), and the [`BuyerPoolState`] /
//! [`PoolContext`] construction for a self-owned lane
//! ([`self_owned_lane_ctx`](crate::buyer_pool::self_owned_lane_ctx)) —
//! lives here, with the rule that picks a lane's progress write
//! ([`ProgressWrite`](crate::buyer_pool::ProgressWrite)). Pool *reuse* is a thin
//! composition over [`decdn_incentive::BuyerPoolStore::get_by_owner`] that each
//! caller does directly: a one-shot CLI fetch needs neither the node service's
//! per-owner concurrency guard nor its background reclaim/reconcile machinery.

use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use alloy::dyn_abi::Eip712Domain;
use alloy::network::Ethereum;
use alloy::primitives::{Address, B256, TxHash, U256};
use alloy::providers::{PendingTransactionBuilder, Provider};
use alloy::signers::local::PrivateKeySigner;
use anyhow::{Context, Result};
use decdn_incentive::erc20::Erc20;
use decdn_incentive::lane_signer::derive_lane_signer;
use decdn_incentive::payment_pool::{PaymentPool, to_pool_u64};
use decdn_incentive::tx::{RECEIPT_TIMEOUT, await_receipt};
use decdn_incentive::{
    AdvanceOutcome, BuyerLaneProgress, BuyerPoolState, BuyerPoolStore, Capability, Deployment,
    DepositOutcome, LaneKey, PoolId, PoolOpenFailureReason, SignedCapability, StoreError,
};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

use crate::{PoolContext, VoucherProgress};

/// Re-approve the `PaymentPool` spender for the *unlimited* case when the
/// standing USDC allowance has fallen below this floor. Half of `U256::MAX` so
/// one max approval covers effectively unlimited deposits and a re-run with the
/// approval already in place skips the redundant `approve`, while a
/// never-approved wallet (allowance `0`) trips it. Only consulted for the
/// unlimited mode; the exact mode compares against the requested amount instead
/// (see [`approve_decision`]).
fn approval_floor() -> U256 {
    U256::MAX >> 1
}

/// Decide, purely, what `approve` value (if any) to issue given the wallet's
/// `current` standing allowance and the requested approval `amount`:
///
/// - `amount == None` (unlimited): skip when `current >= approval_floor()`,
///   otherwise approve `U256::MAX` — the node/operator posture that avoids
///   re-approve churn.
/// - `amount == Some(needed)` (exact, the client default): skip when
///   `current >= needed`, otherwise approve exactly `needed`. Because the skip
///   threshold *is* `needed`, a wallet that previously granted an unlimited
///   (`U256::MAX`) allowance always skips — switching a client to exact never
///   re-approves the allowance *downward*.
fn approve_decision(current: U256, amount: Option<U256>) -> Option<U256> {
    let (threshold, approve_value) = match amount {
        None => (approval_floor(), U256::MAX),
        Some(needed) => (needed, needed),
    };
    if current >= threshold {
        None
    } else {
        Some(approve_value)
    }
}

/// A freshly opened buyer pool: the persistable [`BuyerPoolState`] and the open
/// transaction hash. A lane on it signs under [`self_owned_lane_ctx`]. The
/// deposit is on-chain the moment `openPool` mines, so a caller whose subsequent
/// `store.record` fails names that tx for manual reconciliation — an error in the
/// CLI, an `error!` in the daemon.
#[derive(Debug)]
#[non_exhaustive]
#[must_use = "the open tx is the only handle to an escrowed-but-untracked deposit"]
pub struct OpenedPool {
    /// Persist this via `BuyerPoolStore::record`. A lane on the new pool
    /// signs under [`self_owned_lane_ctx`].
    pub state: BuyerPoolState,
    /// The `openPool` transaction hash.
    pub tx: TxHash,
}

/// The outcome of a mined [`top_up`]: what the contract actually credited, and
/// the transaction that credited it.
///
/// The tx hash rides along for the same reason [`OpenedPool::tx`] does. The
/// funds are escrowed the moment this returns, so a caller whose local credit
/// then fails has to name the transaction an operator reconciles against — see
/// [`escrowed_but_untracked`].
#[derive(Debug, Clone, Copy)]
#[non_exhaustive]
#[must_use = "the top-up tx is the only handle to an escrowed-but-untracked deposit"]
pub struct ToppedUpPool {
    /// The amount the contract credited, read back from the receipt.
    pub credited: U256,
    /// The `topUp` transaction hash.
    pub tx: TxHash,
}

/// Build the error for "the on-chain effect landed, the local record did not".
///
/// The funds have already moved when this is reached, so a non-zero exit is the
/// only outcome that guarantees anyone reconciles: a caller that logs and
/// returns success is indistinguishable from one that did the work, and a shell
/// wrapper (`if decdn pool top-up …; then mark_funded; fi`) records the money as
/// tracked when it is not.
///
/// `effect` names what landed on-chain in the operator's vocabulary, as a
/// past-tense clause that reads correctly with ` on-chain` appended
/// (`buyer pool opened`, `pool 0x… topped up by 5 µUSDC`). `tx` is the handle to
/// reconcile against, and `cause` is the local failure.
///
/// The message steers the operator away from the obvious response to a non-zero
/// exit: re-running an escrow that already landed escrows a second time.
#[must_use]
pub fn escrowed_but_untracked(
    effect: &str,
    tx: TxHash,
    cause: impl std::fmt::Display,
) -> anyhow::Error {
    anyhow::Error::new(EscrowUntracked {
        tx,
        text: format!(
            "{effect} on-chain (tx {tx}) but the local record did not survive; the deposit is \
             escrowed but untracked — reconcile against the tx before retrying, because a retry \
             escrows again: {cause}"
        ),
    })
}

/// The error [`escrowed_but_untracked`] builds, or an [`UnconfirmedEscrows`]
/// rebuilds from the escrow it holds: USDC moved on-chain and the local record
/// does not account for it. A retry escrows again, so the acquire
/// loop classifies it as fatal to the command ([`crate::Fault::Fatal`]) instead
/// of retrying the lane build.
#[derive(Debug, thiserror::Error)]
#[error("{text}")]
pub struct EscrowUntracked {
    /// The `openPool` or `topUp` transaction that escrowed.
    tx: TxHash,
    /// What landed, the tx, and the local failure.
    text: String,
}

impl EscrowUntracked {
    /// The `openPool` or `topUp` transaction that escrowed.
    #[must_use]
    pub const fn tx(&self) -> TxHash {
        self.tx
    }
}

/// The `effect` clause for a landed `topUp`, in the past-tense shape
/// [`escrowed_but_untracked`] expects.
///
/// Every caller that grades a top-up credit names the same effect, and the
/// amount and pool are what an operator reconciles the escrow against — so the
/// wording lives here rather than being written out per call site.
#[must_use]
pub fn topped_up_effect(pool_id: B256, credited: U256) -> String {
    format!("pool {pool_id} topped up by {credited} µUSDC")
}

/// Grade the local credit that follows a mined [`top_up`], turning every
/// not-credited outcome into an [`escrowed_but_untracked`] error.
///
/// [`decdn_incentive::BuyerPoolStore::add_deposit`] splits its failures across two channels by
/// design: a backend or codec fault is the `Err`, while a committed-row
/// mismatch (the row vanished, or now tracks a different pool) is a non-`Added`
/// `Ok`. For a caller standing over freshly escrowed USDC the distinction does
/// not change the disposition — either way the deposit moved on-chain and the
/// local row is short by `credited` — so both collapse here. `DepositOutcome`
/// is `#[must_use]` for exactly this reason: a dropped `PoolMismatch` looks
/// identical to a successful credit.
///
/// Returns the new committed deposit on success.
///
/// # Errors
///
/// Errors on any outcome other than [`DepositOutcome::Added`].
pub fn grade_deposit_credit(
    outcome: Result<DepositOutcome, StoreError>,
    effect: &str,
    tx: TxHash,
) -> Result<U256> {
    match outcome {
        Ok(DepositOutcome::Added(new_deposit)) => Ok(new_deposit),
        Ok(other) => Err(escrowed_but_untracked(
            effect,
            tx,
            format!("the local record was not updated: {other:?}"),
        )),
        Err(e) => Err(escrowed_but_untracked(effect, tx, e)),
    }
}

/// The two keys a buyer pays its own pool with.
///
/// - The **owner** key owns the pool. It sends `openPool`, `topUp` and the
///   USDC approval, keys the buyer-store row, and signs the capability that
///   authorizes the lane key.
/// - The **lane** key signs the vouchers and the client identity binding, so
///   every lane of this payer is `(pool, lane key, provider)`.
///
/// A client data dir uses [`OwnedPayer::for_store`]: its lane key is derived
/// from the owner key and the store's salt ([`decdn_incentive::lane_signer`]),
/// so two data dirs on one wallet sign on disjoint lanes of one pool (ADR 003
/// § Capability delegation, ADR 012 § Ethereum Key). The node's upstream buyer
/// uses [`OwnedPayer::sole`]: one process per node data dir, so the node key
/// signs both roles.
#[derive(Clone)]
pub struct OwnedPayer {
    owner: Arc<PrivateKeySigner>,
    lane: Arc<PrivateKeySigner>,
}

impl OwnedPayer {
    /// The payer for `store`'s data dir: `owner` owns the pool, and the lane
    /// key derives from `owner` and the store's lane salt.
    ///
    /// # Errors
    ///
    /// The store cannot read or record its salt, marked [`crate::LocalPullFault`]
    /// because only a repair of the store clears it, or the derivation gives an
    /// invalid key.
    pub fn for_store(owner: Arc<PrivateKeySigner>, store: &dyn BuyerPoolStore) -> Result<Self> {
        let salt = store.lane_salt().map_err(|e| {
            anyhow::anyhow!(
                "read or record this data dir's lane salt in the buyer store: {e}; the store \
                 needs repair before a fetch on the wallet's own pool can run"
            )
            .context(crate::LocalPullFault)
        })?;
        let lane = derive_lane_signer(owner.as_ref(), &salt)?;
        Ok(Self {
            owner,
            lane: Arc::new(lane),
        })
    }

    /// The payer whose one key both owns the pool and signs its lanes. Use it
    /// only when one process ever signs for this owner, as the node does. Two
    /// processes on one sole key share every lane and fold over each other's
    /// watermarks, so a client data dir uses [`Self::for_store`].
    #[must_use]
    pub fn sole(owner: Arc<PrivateKeySigner>) -> Self {
        Self {
            lane: Arc::clone(&owner),
            owner,
        }
    }

    /// The key that owns the pool.
    #[must_use]
    pub const fn owner(&self) -> &Arc<PrivateKeySigner> {
        &self.owner
    }

    /// The key that signs this payer's vouchers.
    #[must_use]
    pub const fn lane(&self) -> &Arc<PrivateKeySigner> {
        &self.lane
    }
}

// Addresses only: the keys never reach a log.
impl std::fmt::Debug for OwnedPayer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OwnedPayer")
            .field("owner", &self.owner.address())
            .field("lane", &self.lane.address())
            .finish()
    }
}

/// Sign a self-owned [`SignedCapability`]: the pool owner delegates spend on
/// `pool_id` to the payer's lane key, up to `spending_cap`, until `expiry`.
/// The lane key derives from the owner key or is the owner key, so the
/// capability is regenerated per connection and never stored.
///
/// The serving node registers it on the buyer's first on-chain redemption
/// (`redeemMany`'s `CapabilityReg`), then accepts vouchers from the lane key up
/// to the cap (ADR 003 §Capability delegation).
///
/// # Errors
///
/// Propagates a signing error from the owner signer.
#[doc(hidden)]
pub fn issue_self_capability(
    payer: &OwnedPayer,
    pool_id: B256,
    spending_cap: u64,
    expiry: u64,
    voucher_domain: &Eip712Domain,
) -> Result<SignedCapability> {
    Capability {
        signer: payer.lane().address(),
        spending_cap,
        pool_id,
        expiry,
    }
    .sign(payer.owner().as_ref(), voucher_domain)
    .map_err(|e| anyhow::anyhow!("sign self capability: {e}"))
}

/// The [`PoolContext`] one lane of a self-owned pool signs under: `payer`'s
/// lane key pays `provider` from `state`'s pool, resuming at the lane's prior
/// cumulative `(prior_bytes, prior_amount)`.
///
/// The context carries a freshly issued self-owned capability. The capability
/// is node-agnostic (valid at every provider this pool pays) and cheap to
/// regenerate, so a fresh open and a reused pool both present one without a
/// stored copy. An upstream registers the lane key from it on the first
/// on-chain redemption.
///
/// The cap is [`SELF_CAPABILITY_CAP`], not the deposit. The lane key is the
/// owner key or derives from it, so the pool deposit is the real spending
/// bound. A cap at the deposit would need a raised capability at every upstream
/// after each `topUp`. It is not `U256::MAX` either: the pool's `spendingCap` is
/// a `uint64`, so a wider cap hashes to a word the contract cannot reconstruct,
/// and no voucher on the lane redeems.
///
/// The provider pin is mandatory: a voucher signed with `provider ==
/// Address::ZERO` fails at signing, so a context left at
/// [`PoolContext::for_pool`]'s zero provider cannot pay.
///
/// # Errors
///
/// Propagates a signing error from the owner key while issuing the capability.
pub fn self_owned_lane_ctx(
    state: &BuyerPoolState,
    payer: &OwnedPayer,
    voucher_domain: &Eip712Domain,
    provider: Address,
    prior_bytes: U256,
    prior_amount: U256,
) -> Result<PoolContext> {
    let capability = issue_self_capability(
        payer,
        state.pool_id,
        SELF_CAPABILITY_CAP,
        SELF_CAPABILITY_EXPIRY,
        voucher_domain,
    )?;
    Ok(
        PoolContext::for_pool(state, Arc::clone(payer.lane()), voucher_domain.clone())
            .with_provider(provider, prior_bytes, prior_amount)
            .with_capability(capability),
    )
}

/// The [`PoolContext`] `payer`'s lane key opens a stream under on `pool_id`
/// before any lane is built: a discovery open. It pays no provider yet and
/// carries a freshly issued self-owned capability, as
/// [`self_owned_lane_ctx`] does, so the node takes the capability at the open.
///
/// # Errors
///
/// Propagates a signing error from the owner key while issuing the capability.
pub(crate) fn self_owned_open_ctx(
    pool_id: B256,
    payer: &OwnedPayer,
    voucher_domain: &Eip712Domain,
) -> Result<PoolContext> {
    let capability = issue_self_capability(
        payer,
        pool_id,
        SELF_CAPABILITY_CAP,
        SELF_CAPABILITY_EXPIRY,
        voucher_domain,
    )?;
    Ok(PoolContext::new(
        pool_id,
        U256::ZERO,
        Arc::clone(payer.lane()),
        voucher_domain.clone(),
    )
    .with_capability(capability))
}

/// The buyer-store write that records one lane's [`VoucherProgress`], so a later
/// reuse or a restart resumes the lane at the right cumulative `bytes` /
/// `amount`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ProgressWrite {
    /// The lane's ledger rebased to the upstream's authenticated watermark
    /// `anchor`, behind the record on `amount` (`PoolLedger::rebase`), and no write has recorded it yet. The
    /// record is overwritten with `anchor` and then advanced to `totals`. A
    /// monotone advance refuses a lower total, and the next reuse would then sign
    /// from the anchor the upstream already refused.
    Rebase {
        /// The upstream watermark the ledger rebased to.
        anchor: BuyerLaneProgress,
        /// The lane's cumulative totals after the rebase.
        totals: BuyerLaneProgress,
    },
    /// A monotone advance to `totals`.
    Advance {
        /// The lane's new cumulative totals.
        totals: BuyerLaneProgress,
    },
}

impl ProgressWrite {
    /// The write `progress` calls for, or `None` when it neither advanced past
    /// its seed nor carries a rebase anchor. A pending anchor is written even
    /// when the totals did not advance: the write exists to move the record
    /// down.
    #[must_use]
    pub fn of(progress: &VoucherProgress) -> Option<Self> {
        let (last_bytes, last_amount) = progress.totals();
        let totals = BuyerLaneProgress {
            last_amount,
            last_bytes,
        };
        match progress.rebase_anchor() {
            Some(anchor) => Some(Self::Rebase {
                anchor: BuyerLaneProgress {
                    last_amount: anchor.amount,
                    last_bytes: anchor.bytes,
                },
                totals,
            }),
            None => progress.advanced().map(|_| Self::Advance { totals }),
        }
    }

    /// The lane's cumulative totals after this write.
    #[must_use]
    pub const fn totals(&self) -> BuyerLaneProgress {
        match self {
            Self::Rebase { totals, .. } | Self::Advance { totals } => *totals,
        }
    }

    /// Apply this write to `lane` in the record `row` names. A
    /// [`WatermarkRow::Owned`] write goes to the owner's pool row for
    /// `lane.pool_id`; a [`WatermarkRow::Delegated`] write goes to the delegate
    /// lane `lane` on the row's deployment.
    ///
    /// # Errors
    ///
    /// Returns a [`StoreError`] only on a backend or codec fault. A write the
    /// store declines (an unknown or replaced pool, a regression) is the `Ok`
    /// [`AdvanceOutcome`].
    pub fn apply<S: BuyerPoolStore + ?Sized>(
        &self,
        store: &S,
        row: WatermarkRow,
        lane: LaneKey,
    ) -> Result<AdvanceOutcome, StoreError> {
        match (row, *self) {
            (WatermarkRow::Owned { deployment, owner }, Self::Rebase { anchor, totals }) => {
                store.rebase_progress(deployment, owner, lane.pool_id, lane, anchor, totals)
            }
            (WatermarkRow::Owned { deployment, owner }, Self::Advance { totals }) => store
                .advance_progress(
                    deployment,
                    owner,
                    lane.pool_id,
                    lane,
                    totals.last_bytes,
                    totals.last_amount,
                ),
            (WatermarkRow::Delegated(deployment), Self::Rebase { anchor, totals }) => {
                store.rebase_delegate_progress(deployment, lane, anchor, totals)
            }
            (WatermarkRow::Delegated(deployment), Self::Advance { totals }) => {
                store.advance_delegate_progress(deployment, lane, totals)
            }
        }
    }
}

/// Which buyer-store record holds a lane's watermark.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum WatermarkRow {
    /// The pool row of this owner on this deployment: a lane on the buyer's
    /// own pool.
    Owned {
        /// The `PaymentPool` deployment the pool lives on.
        deployment: Deployment,
        /// The pool owner the row is indexed under.
        owner: Address,
    },
    /// The delegate lanes on this deployment: a lane a key signs under an
    /// capability on a pool another owner funds
    /// ([`BuyerPoolStore::delegate_lanes`]).
    Delegated(Deployment),
}

/// The lowest nonce the next transaction from one owner may pin, set by a
/// transaction of that owner that mined at the nonce below it.
///
/// A mined transaction at nonce `n` proves the chain nonce is at least `n + 1`.
/// A load-balanced RPC whose backend lags can still answer the pending count
/// `n`. A send that pins that answer reuses the spent nonce, and the node
/// rejects it as `nonce too low`. [`ensure_allowance`] returns the floor of the
/// `approve` it mined. [`open_pool`] and [`top_up`] pin no nonce below it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NonceFloor(u64);

impl NonceFloor {
    /// The floor a transaction that mined at `nonce` sets: `nonce + 1`.
    /// `None` when `nonce` has no successor.
    #[must_use]
    pub const fn after_mined(nonce: u64) -> Option<Self> {
        match nonce.checked_add(1) {
            Some(floor) => Some(Self(floor)),
            None => None,
        }
    }

    /// The lowest nonce the next send may pin.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }
}

/// Ensure `owner` holds a sufficient USDC allowance for the `PaymentPool`
/// `spender`, issuing at most one `approve` when the current allowance is below
/// what `amount` requires. `amount == None` grants an unlimited (`U256::MAX`)
/// allowance — the node/operator posture that avoids re-approve churn;
/// `amount == Some(deposit)` grants exactly `deposit` — the client default that
/// keeps the standing spend authority scoped to the deposit being escrowed. See
/// `approve_decision` for the skip logic. Idempotent across runs — a wallet
/// already at or above the required allowance skips the tx.
///
/// The `approve` pins `owner`'s pending nonce. So `provider` must sign for
/// `owner` and read the pending nonce on every send (alloy's
/// `with_simple_nonce_management`), as for [`open_pool`].
///
/// It returns `Some` [`NonceFloor`] when it sent an `approve` at nonce `n`
/// that mined and succeeded: the floor is `n + 1`. It returns `None` when the
/// allowance is already sufficient. A caller that sends an `openPool` or a
/// `topUp` next passes the floor to [`open_pool`] or [`top_up`].
///
/// # Errors
///
/// Fails on the allowance read, the pending-nonce read, the `approve`
/// submission, a receipt that is not read (a failed read, or none within
/// [`RECEIPT_TIMEOUT`]; the error names the tx, which may still mine), or a
/// reverted approve. A submission whose broadcast is unknown
/// ([`decdn_incentive::tx::send_broadcast_unknown`]: the send request failed
/// in transport, or the node answered `already known`, `nonce too low` or
/// `replacement transaction underpriced`) says the `approve` may be pending;
/// one whose chain reads failed before the send does not, since nothing was
/// signed.
pub async fn ensure_allowance<P: Provider + Clone>(
    provider: &P,
    token: Address,
    owner: Address,
    spender: Address,
    amount: Option<U256>,
) -> Result<Option<NonceFloor>> {
    let erc20 = Erc20::new(token, provider.clone());
    let current = erc20
        .allowance(owner, spender)
        .call()
        .await
        .context("read USDC allowance")?;
    let Some(approve_value) = approve_decision(current, amount) else {
        debug!(%current, "USDC allowance already sufficient; skipping approve");
        return Ok(None);
    };
    let nonce = provider
        .get_transaction_count(owner)
        .pending()
        .await
        .context("read the pending nonce for the USDC approve")?;
    let pending = match erc20
        .approve(spender, approve_value)
        .from(owner)
        .nonce(nonce)
        .send()
        .await
    {
        Ok(pending) => pending,
        Err(err) => {
            // A send request that failed in transport may have reached the
            // node and broadcast the `approve` before the response was lost,
            // and an answer that the node holds the tx, or that another
            // backend's copy holds or spent its nonce, means an earlier copy
            // may have. None returns a hash. A chain read that failed before
            // the send signed nothing.
            let note = if decdn_incentive::tx::send_broadcast_unknown(&err) {
                ": the transaction may already be pending with no hash returned; a \
                 re-approve to the same value is harmless"
            } else {
                ""
            };
            return Err(anyhow::Error::new(err).context(format!("submit USDC approve{note}")));
        }
    };
    // Capture the hash before the wait consumes `pending`, so a timeout error
    // names the broadcast tx an operator needs to look up: it stays in the
    // mempool and may still mine after the wait ends. The wait is bounded, so a
    // stuck or underpriced tx cannot wedge the buyer path, in the CLI or the
    // node (#1109). Ending the wait is safe: the allowance read at the top of
    // the next run makes the re-approve idempotent, so no funds are stranded.
    let approve_tx = *pending.tx_hash();
    let receipt = await_receipt(pending, Some(RECEIPT_TIMEOUT))
        .await
        .with_context(|| {
            format!("await USDC approve receipt (tx {approve_tx:#x}; it may still mine later)")
        })?;
    if !receipt.status() {
        anyhow::bail!("USDC approve transaction reverted (tx {approve_tx:#x})");
    }
    info!(
        %token,
        %spender,
        %approve_value,
        unlimited = amount.is_none(),
        nonce,
        "issued USDC approval for PaymentPool deposits"
    );
    NonceFloor::after_mined(nonce)
        .context("the approve nonce has no successor")
        .map(Some)
}

/// The nonce a send pins: `owner`'s `pending` count, raised to `floor` when
/// that is higher. A pending count below the floor comes from a backend that
/// has not seen the transaction that set the floor, and is logged.
fn floored_nonce(pending: u64, floor: Option<NonceFloor>) -> u64 {
    match floor {
        Some(floor) if pending < floor.get() => {
            warn!(
                pending,
                floor = floor.get(),
                "the RPC answered a pending nonce below the mined approve's floor; \
                 sending at the floor"
            );
            floor.get()
        }
        _ => pending,
    }
}

/// Open a fresh `PaymentPool` deposit for `owner`, escrowing `deposit` USDC, and
/// decode the authoritative `poolId` from the receipt's own `PoolOpened` event.
///
/// `deployment` is the chain and `PaymentPool` that `contract` talks to. It tags
/// the returned row and derives the voucher EIP-712 domain, so the row and every
/// voucher signed on it name the same deployment. A `deployment` whose address
/// is not `contract`'s is an error, before any transaction.
///
/// `openPool` names no provider and no signer — a pool is bound to no payee at
/// open, and fans out to many `(signer, provider)` lanes off-chain (ADR 003).
/// Build a lane on the new pool with [`self_owned_lane_ctx`], which signs the
/// self-owned capability the serving node registers on the first redemption.
///
/// Decoding from the receipt (rather than a follow-up `getPool`) is atomic with
/// the open: a mined tx guarantees the event, so the caller can always persist —
/// a transient read failure can never leave the deposit orphaned. The event is
/// filtered on `owner == owner` to confirm we decoded our own open.
///
/// `deposit` is the final escrow amount — the caller applies any
/// `max(hint, default)` clamping before calling. The returned [`OpenedPool`] is
/// **not yet persisted**: the caller records [`OpenedPool::state`] in its
/// `BuyerPoolStore`, and on a record failure names [`OpenedPool::tx`]
/// ([`escrowed_but_untracked`]). It then resolves the [`UnrecordedEscrow`]
/// returned beside it.
///
/// # Errors
///
/// Fails on the pending-nonce read (nothing sent, so no [`OpenUnconfirmed`]),
/// `openPool` submit/receipt, a reverted tx, a missing `PoolOpened`
/// event in the receipt logs, or a capability-signing error. The classified
/// failure legs attach a [`PoolOpenFailureReason`] into the `anyhow` error chain
/// (recover it with `err.downcast_ref::<PoolOpenFailureReason>()`) so a caller
/// can bump the matching `decdn_pool_open_failures_{reason}_total` counter: a
/// deterministic revert (with ABI revert data, decoded against the
/// insufficient-deposit error selectors) is split from a transport/RPC fault (no
/// revert data) and a mined on-chain revert. The missing-`PoolOpened` leg carries
/// no reason: the deposit is escrowed but untracked, so it surfaces as
/// [`EscrowUntracked`] for manual reconciliation, which the acquire loop
/// classifies as fatal to the command.
///
/// # The caller picks the receipt bound
///
/// `receipt_timeout` bounds the receipt wait when it is `Some`. `openPool`
/// **escrows funds**, and giving up on the receipt does not cancel the tx. A
/// caller that then believes no open is in flight would escrow a second deposit
/// against a pool the first tx is still going to mine. So a caller that bounds
/// the wait must resolve the unconfirmed open before it sends another one.
/// Both binaries pass [`RECEIPT_TIMEOUT`]. In the CLI a lapse ends the command
/// and names the tx (#2433). The node calls this inside a detached task that
/// holds the owner's open slot while this future runs, and after it while the
/// open is unconfirmed (#1143, #2415). That task settles an unconfirmed open
/// against the chain and re-sends one dropped from the mempool.
///
/// The wait ends without a receipt when the receipt read fails or the bound
/// lapses. That error names the broadcast tx, which may still mine and escrow the deposit.
/// The error is classified [`PoolOpenFailureReason::RpcError`] and carries an
/// [`OpenUnconfirmed`] with the hash and nonce. A submit whose broadcast is
/// unknown ([`decdn_incentive::tx::send_broadcast_unknown`]: the send request
/// failed in transport, or the node answered `already known`, `nonce too low`
/// or `replacement transaction underpriced`) carries one too, with the nonce
/// and no hash. A gateway that retried the signed bytes on a second backend
/// gets `nonce too low` once the first copy is sequenced, or `replacement
/// transaction underpriced` while a same-key transaction holds the nonce there
/// and the first copy can still win it, so neither answer says the open
/// escrowed nothing. A submit whose chain reads failed before the send carries
/// none, since nothing was signed. The caller must resolve that transaction before
/// it sends another `openPool`, and hands a receipt it reads later to
/// [`opened_from_receipt`].
///
/// A caller can also drop this future: a Ctrl-C, or a fault that ends the
/// command. No error is returned then, and a caller can also drop an error a
/// sibling task returned. So `escrows` holds the `openPool` from before its
/// submit until the caller resolves the returned [`UnrecordedEscrow`]: with no
/// hash while the submit is in flight or its broadcast is unknown, with the
/// hash after. A caller that may drop the future or its error passes `Some` and
/// reads [`UnconfirmedEscrows::pending`] when it ends, so it can still name the
/// tx. An open whose receipt holds no `PoolOpened` event is held as untracked
/// ([`UnconfirmedEscrows::untracked`]) instead.
///
/// An `escrows` that already holds an unconfirmed open refuses a new one: the
/// call fails with that [`OpenUnconfirmed`] before any chain read, because the
/// earlier tx may still mine and a second open would escrow a second deposit.
/// A held `topUp` does not refuse an open.
/// A caller that serializes its opens sees this only after an earlier open
/// ended without a receipt, or left its [`UnrecordedEscrow`] unresolved.
///
/// # The nonce is explicit
///
/// `open_pool` reads `owner`'s pending nonce and sends the `openPool` with it,
/// so an unconfirmed open names the nonce it holds. The provider's own nonce
/// manager does not see that nonce, so `contract`'s provider must read the
/// pending nonce on every send (alloy's `with_simple_nonce_management`), as for
/// [`top_up`]. It must also carry [`decdn_incentive::tx::SendLegLayer`], as
/// [`crate::provider::build_provider`] does.
///
/// `open_pool` pins no nonce below `nonce_floor`. A caller that sends an
/// `approve` first passes the [`NonceFloor`] that [`ensure_allowance`]
/// returned, so a lagging RPC backend that answers the pending count from
/// before the `approve` mined cannot make the open reuse the spent nonce.
/// `None` pins the pending count.
#[allow(clippy::too_many_arguments)]
pub async fn open_pool<P: Provider + Clone>(
    contract: &PaymentPool::PaymentPoolInstance<P>,
    deployment: Deployment,
    token: Address,
    owner: Address,
    deposit: U256,
    escrows: Option<&UnconfirmedEscrows>,
    receipt_timeout: Option<Duration>,
    nonce_floor: Option<NonceFloor>,
) -> Result<(OpenedPool, UnrecordedEscrow)> {
    anyhow::ensure!(
        *contract.address() == deployment.payment_pool,
        "openPool: contract {} is not the deployment's PaymentPool {}",
        contract.address(),
        deployment.payment_pool
    );
    let amount = to_pool_u64(deposit, "deposit")?;
    if let Some(earlier) = escrows.and_then(|escrows| escrows.opens().first().copied()) {
        return Err(anyhow::Error::new(earlier)
            .context("refusing a second openPool while an earlier one is unconfirmed"));
    }
    let pending_count = contract
        .provider()
        .get_transaction_count(owner)
        .pending()
        .await
        .context("read the pending nonce for openPool")
        .context(PoolOpenFailureReason::RpcError)?;
    let nonce = floored_nonce(pending_count, nonce_floor);
    // A caller with no handle holds the entries in one nobody reads.
    let escrows = escrows.cloned().unwrap_or_default();
    let submitted = OpenUnconfirmed { tx: None, nonce };
    // Held across the submit: a drop while it is in flight leaves an
    // `openPool` the RPC node may have broadcast with no hash returned.
    escrows.insert(submitted);
    let sent = contract
        .openPool(amount)
        .from(owner)
        .nonce(nonce)
        .send()
        .await;
    let pending = match sent {
        Ok(pending) => pending,
        Err(err) => {
            // A deterministic revert (a zero deposit, USDC balance/allowance too
            // low) is caught at gas estimation, so it surfaces here with ABI
            // revert data attached; a send error *without* revert data is a
            // transport/RPC fault.
            let reason = PoolOpenFailureReason::classify_revert_data(err.as_revert_data().as_ref());
            // A send request that failed in transport may have reached the
            // node and broadcast the `openPool` before the response was lost,
            // an `already known` answer means an earlier copy already did, and
            // a `nonce too low` or `replacement transaction underpriced`
            // answer may mean an earlier copy of the send, retried by a
            // gateway on a second backend, spent or holds the nonce there. A
            // chain read that failed before the send signed nothing.
            let broadcast_unknown = decdn_incentive::tx::send_broadcast_unknown(&err);
            let mut err = anyhow::Error::new(err).context("submit openPool");
            if broadcast_unknown {
                err = err.context(submitted);
            } else {
                escrows.remove(submitted);
            }
            return Err(err.context(reason));
        }
    };
    // Capture the hash before `get_receipt` consumes `pending`: past this point
    // the deposit may escrow, so a receipt failure names the tx to reconcile.
    let tx = *pending.tx_hash();
    info!(%tx, %owner, %deposit, "openPool broadcast; awaiting its receipt");
    let unconfirmed = OpenUnconfirmed {
        tx: Some(tx),
        nonce,
    };
    escrows.replace(submitted, unconfirmed);

    // Bounded only when the caller asks — see `# The caller picks the receipt
    // bound` above. A drop here, a failed read or a lapse leaves the entry,
    // which is the point.
    let receipt = await_receipt(pending, receipt_timeout)
        .await
        .map_err(|err| {
            err.context(format!(
                "await openPool receipt (tx {tx:#x}; it may still mine and escrow the deposit)"
            ))
            .context(unconfirmed)
            .context(PoolOpenFailureReason::RpcError)
        })?;
    let unrecorded = UnrecordedEscrow {
        escrows,
        entry: unconfirmed.into(),
    };
    match opened_from_receipt(&receipt, tx, deployment, token, owner, deposit) {
        Ok(opened) => {
            unrecorded.escrows.note_live(opened.state.pool_id);
            Ok((opened, unrecorded))
        }
        // An open with no `PoolOpened` event is held untracked before its
        // entry is released.
        Err(err) if err.downcast_ref::<EscrowUntracked>().is_some() => {
            Err(unrecorded.untracked(err))
        }
        // A revert escrowed nothing.
        Err(err) => {
            unrecorded.release();
            Err(err)
        }
    }
}

/// Build the [`OpenedPool`] an `openPool` tx bought, from its mined `receipt`.
///
/// [`open_pool`] calls this once its receipt arrives. A caller that holds an
/// [`OpenUnconfirmed`] calls it with the receipt it read later, so a pool
/// whose first receipt read failed is tracked like any other. `deposit` is the
/// amount the open requested; the returned state records what the contract
/// credited.
///
/// # Errors
///
/// The tx reverted ([`PoolOpenFailureReason::ContractRevert`]), or the receipt
/// holds no `PoolOpened` event for `owner`: the deposit is escrowed but
/// untracked ([`EscrowUntracked`], logged here), so a retry escrows again.
pub fn opened_from_receipt(
    receipt: &alloy::rpc::types::TransactionReceipt,
    tx: TxHash,
    deployment: Deployment,
    token: Address,
    owner: Address,
    deposit: U256,
) -> Result<OpenedPool> {
    if !receipt.status() {
        // A mined revert: the reason is not recoverable from the receipt (no
        // trace), so it folds into `ContractRevert`.
        return Err(anyhow::anyhow!(
            "openPool reverted (tx {tx:#x}, owner {owner}, deposit {deposit}); check USDC \
             balance/allowance"
        )
        .context(PoolOpenFailureReason::ContractRevert));
    }

    let Some(opened) = receipt
        .inner
        .logs()
        .iter()
        .filter_map(|log| log.log_decode::<PaymentPool::PoolOpened>().ok())
        .map(|decoded| decoded.inner.data)
        .find(|ev| ev.owner == owner)
    else {
        // The deposit is escrowed on-chain and we cannot name the pool it bought.
        // Log it HERE rather than leaving it to the caller: the node's caller is a
        // detached task whose `Err` nobody may be waiting on (#1143).
        error!(
            %tx,
            %owner,
            %deposit,
            "openPool mined but its PoolOpened event is missing from the receipt logs; \
             the deposit is escrowed on-chain but UNTRACKED — reconcile manually against the tx"
        );
        return Err(escrowed_but_untracked(
            "buyer pool opened",
            tx,
            format!("its receipt holds no PoolOpened event for owner {owner}"),
        ));
    };
    let pool_id = opened.poolId;
    // Record what the contract CREDITED, not what we asked it to transfer.
    // `openPool` sets the pool deposit to the measured balance delta and emits
    // that in `PoolOpened.deposit`, precisely so a fee-on-transfer token cannot
    // over-state a pool against the shared USDC balance.
    let credited = opened.deposit;
    let state = BuyerPoolState::new(pool_id, deployment, owner, token, credited);
    info!(
        %owner,
        %pool_id,
        requested = %deposit,
        credited = %credited,
        "opened buyer payment pool"
    );
    Ok(OpenedPool { state, tx })
}

/// Expiry stamped on the self-owned capability [`self_owned_lane_ctx`] signs.
/// The buyer holds the owner key, and the lane key is that key or derives from
/// it, so there is no delegation to time-box: `u64::MAX` means "never expires",
/// and the pool's own grace-window close is the only lifecycle gate (there is
/// no pool expiry, ADR 003).
const SELF_CAPABILITY_EXPIRY: u64 = u64::MAX;

/// Cap stamped on a self-owned capability — the widest value the pool's
/// `uint64 spendingCap` can hold, which is the effective "no
/// delegated ceiling" for an owner spending against its own pool. The real
/// bound is the deposit: redemption pays `min(desired, cap - spent, remaining)`.
/// A `u64` by type, matching the contract field exactly, so it can never sign a
/// cap the narrower on-chain field cannot reconstruct.
#[doc(hidden)]
pub const SELF_CAPABILITY_CAP: u64 = u64::MAX;

/// Typed marker on an [`open_pool`] error raised when the `openPool` may have
/// been broadcast but is not known to have mined: its submit failed in
/// transport, the RPC node gave an answer
/// [`decdn_incentive::tx::send_broadcast_unknown`] reads as uncertain, or it
/// was broadcast and its receipt was not read (a failed read, or none within
/// the caller's bound). An [`UnconfirmedEscrows`] entry also
/// stands for one that mined while its record has not committed. The
/// transaction may still mine and escrow the deposit, so a caller must
/// resolve it before it sends another `openPool`. Recover it with
/// `err.downcast_ref::<OpenUnconfirmed>()`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub struct OpenUnconfirmed {
    /// The broadcast `openPool` transaction. `None` when the submit returned
    /// no hash (its send request failed in transport, the RPC node gave an
    /// answer [`decdn_incentive::tx::send_broadcast_unknown`] reads as
    /// uncertain, or it was dropped in flight): the transaction may be in a
    /// mempool without its hash known here.
    pub tx: Option<TxHash>,
    /// The nonce the `openPool` was sent with. Once the account's confirmed
    /// nonce passes it, the `openPool` has either mined or can never mine.
    pub nonce: u64,
}

impl std::fmt::Display for OpenUnconfirmed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.tx {
            Some(tx) => write!(
                f,
                "openPool tx {tx} (nonce {n}) was broadcast and no local record credits it, so \
                 it may have mined and escrowed the deposit. An open sent before the tx confirms \
                 or the account's nonce passes {n} escrows a second deposit; once it mines, \
                 `decdn pool list --all` shows its pool on chain",
                n = self.nonce
            ),
            None => write!(
                f,
                "openPool submit (nonce {n}) returned no tx hash, so the RPC node may have \
                 broadcast it and it may mine. An open sent before the account's nonce passes \
                 {n} escrows a second deposit; once it mines, `decdn pool list --all` shows its \
                 pool on chain",
                n = self.nonce
            ),
        }
    }
}

/// An `openPool` or `topUp` a command submitted that no local record credits
/// yet: its receipt was not read, or it mined and its record has not
/// resolved ([`UnrecordedEscrow`]). One entry of [`UnconfirmedEscrows`].
/// Either may still mine and escrow USDC.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EscrowUnconfirmed {
    /// An `openPool`, which may escrow a new pool's deposit.
    Open(OpenUnconfirmed),
    /// A `topUp`, which may add to a pool's deposit.
    TopUp(TopUpUnconfirmed),
}

impl From<OpenUnconfirmed> for EscrowUnconfirmed {
    fn from(open: OpenUnconfirmed) -> Self {
        Self::Open(open)
    }
}

impl From<TopUpUnconfirmed> for EscrowUnconfirmed {
    fn from(top_up: TopUpUnconfirmed) -> Self {
        Self::TopUp(top_up)
    }
}

impl EscrowUnconfirmed {
    /// The pending escrow as the error that reports it ([`OpenUnconfirmed`]
    /// or [`TopUpUnconfirmed`]).
    pub(crate) fn into_error(self) -> anyhow::Error {
        match self {
            Self::Open(open) => anyhow::Error::new(open),
            Self::TopUp(top_up) => anyhow::Error::new(top_up),
        }
    }
}

impl std::fmt::Display for EscrowUnconfirmed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Open(open) => open.fmt(f),
            Self::TopUp(top_up) => top_up.fmt(f),
        }
    }
}

/// The `openPool` and `topUp` transactions a command submitted that no local
/// record credits yet, and those that mined with no local record crediting
/// them.
///
/// [`open_pool`] and [`top_up`] add an entry before their submit. A submit
/// rejected without a broadcast or a reverted receipt removes it. A mined one
/// keeps it until the caller's record or credit resolves the
/// [`UnrecordedEscrow`] the call returns. A future dropped mid-submit or
/// mid-wait, or a receipt read that fails, leaves its entry. A command that
/// ends while an entry remains names it, because the transaction may escrow
/// after the command exits and a re-run before it confirms escrows again.
///
/// The handle also holds every `openPool` and `topUp` that mined with no local
/// record crediting it ([`UnconfirmedEscrows::untracked`]): a record that
/// failed ([`UnrecordedEscrow::untracked`]), or an `openPool` whose receipt
/// holds no `PoolOpened` event. Each is held before its pending entry is
/// released, so the handle names the transaction at every moment, and a
/// command that ends while the handle holds one names it too: a re-run reads
/// the uncredited row and escrows again.
///
/// The handle also names every pool a run on it saw live (`saw_live`): a pool
/// it opened or topped up, or read on chain as this wallet's. A later read that shows no
/// record of such a pool is a lagging RPC, not a pool that is gone.
///
/// A clone shares the same lists, so one handle can outlive the per-pass state
/// that the transactions run under.
///
/// A pool id is unique only inside one `PaymentPool` contract, so a handle
/// for one contract ([`Self::for_pool`]) keeps its own pending `openPool` and
/// `topUp` guards and its own live pools on the shared lists. A pending
/// `topUp` on one contract refuses no `topUp` on another.
/// [`Self::pending`] and [`Self::untracked`] list the entries of every
/// contract.
#[derive(Debug, Default, Clone)]
pub struct UnconfirmedEscrows {
    shared: Arc<Shared>,
    /// The contract this handle's transactions go to; `None` for a handle
    /// that names no contract.
    pool: Option<Deployment>,
}

/// What every clone of one [`UnconfirmedEscrows`] shares. Each pending entry
/// and live pool carries the contract of the handle that added it.
#[derive(Debug, Default)]
struct Shared {
    pending: Mutex<Vec<(Option<Deployment>, EscrowUnconfirmed)>>,
    /// Oldest first, one per tx. An entry is never removed.
    untracked: Mutex<Vec<UntrackedEscrow>>,
    /// One entry per pool. An entry is never removed.
    live: Mutex<Vec<(Option<Deployment>, PoolId)>>,
}

/// An `openPool` or `topUp` that mined and escrowed USDC that no local record
/// credits ([`EscrowUntracked`]), as an [`UnconfirmedEscrows`] holds it for
/// its command to name when it ends. Displays its error chain.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct UntrackedEscrow {
    /// The transaction that escrowed.
    pub tx: TxHash,
    /// The sanitized error chain that reported it, which names the tx.
    pub text: String,
}

impl std::fmt::Display for UntrackedEscrow {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.text)
    }
}

impl UntrackedEscrow {
    /// The held escrow as the error that reported it ([`EscrowUntracked`]).
    pub(crate) fn into_error(self) -> anyhow::Error {
        anyhow::Error::new(EscrowUntracked {
            tx: self.tx,
            text: self.text,
        })
    }
}

/// A mined `openPool` or `topUp` whose escrow no local record credits yet:
/// [`open_pool`] and [`top_up`] return it beside the outcome, and their
/// [`UnconfirmedEscrows`] keeps the transaction pending until the caller
/// resolves it. The caller writes its record or credit, then calls
/// [`UnrecordedEscrow::recorded`] once the write commits, or
/// [`UnrecordedEscrow::untracked`] with the error once it fails.
///
/// A command that ends during the write, such as a process exit on a second
/// Ctrl-C, still finds the transaction on the handle and names it. One that is
/// dropped unresolved leaves the transaction pending, which is the safe side
/// of a lost record: the command names it, a later [`open_pool`] on the handle
/// refuses while it holds an `openPool`, and a run's later `topUp`
/// ([`crate::funding::RunFunding`]) refuses while it holds a `topUp`.
#[derive(Debug)]
#[must_use = "the escrow stays pending until its record is resolved"]
pub struct UnrecordedEscrow {
    escrows: UnconfirmedEscrows,
    entry: EscrowUnconfirmed,
}

impl UnrecordedEscrow {
    /// The record or credit committed: release the transaction from the
    /// handle.
    pub fn recorded(self) {
        self.release();
    }

    /// The record or credit failed with `err`: hold `err` as untracked, then
    /// release the transaction, and return `err`. The handle names the
    /// transaction at every moment between the two, so a command that ends
    /// there still names it. An `err` that is not an [`EscrowUntracked`]
    /// ([`escrowed_but_untracked`]) names no tx the handle can hold, so the
    /// transaction stays pending instead.
    pub fn untracked(self, err: anyhow::Error) -> anyhow::Error {
        if self.escrows.hold_untracked(&err) {
            self.release();
        }
        err
    }

    /// Release the transaction from the handle: its record committed, or its
    /// receipt shows a revert that escrowed nothing.
    fn release(self) {
        self.escrows.remove(self.entry);
    }
}

impl UnconfirmedEscrows {
    /// A handle on the same lists for the transactions a run sends to the
    /// `PaymentPool` contract `deployment`. The pending `openPool` and `topUp`
    /// transactions that refuse a later one on this handle, and the pools it
    /// saw live, are those of `deployment` only. [`Self::pending`] and
    /// [`Self::untracked`] still list every contract.
    #[must_use]
    pub fn for_pool(&self, deployment: Deployment) -> Self {
        Self {
            shared: Arc::clone(&self.shared),
            pool: Some(deployment),
        }
    }

    /// The `openPool` and `topUp` transactions that escrowed USDC no local
    /// record credits, oldest first.
    #[must_use]
    pub fn untracked(&self) -> Vec<UntrackedEscrow> {
        self.shared
            .untracked
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Hold `err` when it is an untracked escrow ([`EscrowUntracked`]) whose
    /// tx the handle does not hold yet. Returns whether the handle holds
    /// `err`'s escrow now.
    pub(crate) fn hold_untracked(&self, err: &anyhow::Error) -> bool {
        let Some(escrow) = err.downcast_ref::<EscrowUntracked>() else {
            return false;
        };
        let mut held = self
            .shared
            .untracked
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if !held.iter().any(|known| known.tx == escrow.tx) {
            held.push(UntrackedEscrow {
                tx: escrow.tx,
                text: decdn_common::redact::sanitize_err_chain(err),
            });
        }
        true
    }

    /// Hold `err` as a run on the handle holds it when it is an untracked
    /// escrow, for a test that builds the error with
    /// [`escrowed_but_untracked`].
    #[cfg(any(test, feature = "test-util"))]
    pub fn hold_untracked_for_test(&self, err: &anyhow::Error) {
        self.hold_untracked(err);
    }

    /// The transactions no local record credits yet, on every contract,
    /// oldest first: each receipt that was not read, and each mined one whose
    /// record has not resolved ([`UnrecordedEscrow`]).
    #[must_use]
    pub fn pending(&self) -> Vec<EscrowUnconfirmed> {
        self.shared
            .pending
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .map(|(_, held)| *held)
            .collect()
    }

    /// The pending transactions of this handle's contract, oldest first.
    fn own_pending(&self) -> Vec<EscrowUnconfirmed> {
        self.shared
            .pending
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .filter(|(pool, _)| *pool == self.pool)
            .map(|(_, held)| *held)
            .collect()
    }

    /// The pending `openPool` transactions of this handle's contract, oldest
    /// first.
    #[must_use]
    pub(crate) fn opens(&self) -> Vec<OpenUnconfirmed> {
        self.own_pending()
            .into_iter()
            .filter_map(|held| match held {
                EscrowUnconfirmed::Open(open) => Some(open),
                EscrowUnconfirmed::TopUp(_) => None,
            })
            .collect()
    }

    /// The pending `topUp` transactions of this handle's contract, oldest
    /// first.
    #[must_use]
    pub(crate) fn top_ups(&self) -> Vec<TopUpUnconfirmed> {
        self.own_pending()
            .into_iter()
            .filter_map(|held| match held {
                EscrowUnconfirmed::TopUp(top_up) => Some(top_up),
                EscrowUnconfirmed::Open(_) => None,
            })
            .collect()
    }

    /// Record that a run on the handle saw `pool_id` of this handle's
    /// contract live: it opened or topped up the pool, or read it on chain as
    /// this wallet's.
    pub(crate) fn note_live(&self, pool_id: PoolId) {
        let key = (self.pool, pool_id);
        let mut live = self
            .shared
            .live
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if !live.contains(&key) {
            live.push(key);
        }
    }

    /// Whether a run on the handle saw `pool_id` of this handle's contract
    /// live ([`Self::note_live`]).
    pub(crate) fn saw_live(&self, pool_id: PoolId) -> bool {
        self.shared
            .live
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .contains(&(self.pool, pool_id))
    }

    /// Hold `escrow` as a submitted transaction no record credits yet, for a
    /// test of a step that a pending escrow refuses.
    #[cfg(test)]
    pub(crate) fn hold_pending_for_test(&self, escrow: impl Into<EscrowUnconfirmed>) {
        self.insert(escrow);
    }

    /// Hold `escrow` from its submit.
    fn insert(&self, escrow: impl Into<EscrowUnconfirmed>) {
        self.shared
            .pending
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((self.pool, escrow.into()));
    }

    /// Release `escrow` once its record resolves, its receipt shows a revert,
    /// or its submit was rejected.
    /// Releases one entry: two calls that hold equal entries each release
    /// their own.
    fn remove(&self, escrow: impl Into<EscrowUnconfirmed>) {
        let entry = (self.pool, escrow.into());
        let mut held = self
            .shared
            .pending
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(at) = held.iter().position(|held| *held == entry) {
            held.remove(at);
        }
    }

    /// Swap `submitted` for `broadcast` under one lock, once the submit
    /// returns a hash, so a reader never sees the transaction held as
    /// neither.
    fn replace(
        &self,
        submitted: impl Into<EscrowUnconfirmed>,
        broadcast: impl Into<EscrowUnconfirmed>,
    ) {
        let submitted = (self.pool, submitted.into());
        let broadcast = (self.pool, broadcast.into());
        let mut held = self
            .shared
            .pending
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        match held.iter_mut().find(|entry| **entry == submitted) {
            Some(entry) => *entry = broadcast,
            None => held.push(broadcast),
        }
    }
}

/// Send `openPool(deposit)` from `owner` at exactly `nonce`, and return its
/// hash without waiting for a receipt.
///
/// A caller resolving an [`OpenUnconfirmed`] whose nonce no transaction holds
/// re-sends with that same nonce. Two transactions at one nonce cannot both
/// mine, so the re-send and a first open that resurfaces escrow at most one
/// deposit between them. A receipt wait here would never end if the other
/// transaction took the nonce, so the caller reads receipts itself.
///
/// # Errors
///
/// The deposit overflows `uint64`, or the send fails. A send failure carries a
/// [`PoolOpenFailureReason`] classified from its revert data. A send whose
/// broadcast is unknown ([`decdn_incentive::tx::send_broadcast_unknown`]) is
/// not marked [`OpenUnconfirmed`]: the caller already holds the nonce, and
/// reads it again to learn the outcome.
pub async fn send_open_pool<P: Provider + Clone>(
    contract: &PaymentPool::PaymentPoolInstance<P>,
    owner: Address,
    deposit: U256,
    nonce: u64,
) -> Result<TxHash> {
    let amount = to_pool_u64(deposit, "deposit")?;
    match contract
        .openPool(amount)
        .from(owner)
        .nonce(nonce)
        .send()
        .await
    {
        Ok(pending) => Ok(*pending.tx_hash()),
        Err(err) => {
            let reason = PoolOpenFailureReason::classify_revert_data(err.as_revert_data().as_ref());
            Err(anyhow::Error::new(err)
                .context(format!("re-send openPool at nonce {nonce}"))
                .context(reason))
        }
    }
}

/// Typed marker attached to a `top_up` submit error whose revert is an
/// `ERC20InsufficientAllowance` shortfall: the `PaymentPool`'s standing USDC
/// allowance is below the transfer amount. The node's `fund_pool` downcasts
/// on it to run a just-in-time `approve` and retry once; every other revert
/// stays terminal. CLI callers never downcast it, so it is invisible to them.
#[derive(Debug, Clone, Copy, thiserror::Error)]
#[error("topUp reverted: PaymentPool USDC allowance is below the transfer amount")]
pub struct AllowanceShortfall;

/// Typed marker on a [`top_up`] error raised when the `topUp` may have been
/// broadcast but is not known to have mined: its send request failed in
/// transport (a timeout, a reset, an HTTP 5xx), the RPC node gave an answer
/// [`decdn_incentive::tx::send_broadcast_unknown`] reads as uncertain, or it
/// was broadcast and its receipt was not read (a failed read, or none within
/// the caller's bound). An
/// [`UnconfirmedEscrows`] entry has the same meaning, and also holds a `topUp`
/// whose future was dropped before either. The transaction may still mine, so
/// the escrow may have moved while no local record credits it. A caller must
/// not treat it as "nothing escrowed"; the acquire loop classifies it as fatal
/// to the command ([`crate::Fault::Fatal`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub struct TopUpUnconfirmed {
    /// The broadcast `topUp` transaction, which an operator reconciles
    /// against. `None` when the submit returned no hash (it failed in
    /// transport, the RPC node gave an answer
    /// [`decdn_incentive::tx::send_broadcast_unknown`] reads as uncertain, or
    /// it was dropped in flight): the transaction may be in a mempool without
    /// its hash known here.
    pub tx: Option<TxHash>,
    /// The nonce the `topUp` was sent with. Once the account's confirmed nonce
    /// passes it, the `topUp` has either mined or can never mine.
    pub nonce: u64,
}

impl std::fmt::Display for TopUpUnconfirmed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.tx {
            Some(tx) => write!(
                f,
                "topUp tx {tx} (nonce {}) was broadcast and no local record credits it, so it \
                 may have mined; reconcile against the tx before retrying, because a retry \
                 escrows again",
                self.nonce
            ),
            None => write!(
                f,
                "topUp submit (nonce {}) returned no tx hash, so the RPC node may have \
                 broadcast it and it may mine; reconcile against the account's nonce before \
                 retrying, because a retry escrows again",
                self.nonce
            ),
        }
    }
}

/// Typed marker on a failed top-up whose funder found the buyer's wallet
/// holding too little USDC for it. No retry fixes that, so the acquire loop
/// classifies it [`crate::Fault::Unaffordable`], and a funding recovery step
/// that fails with it ends the fetch "funding needed".
#[derive(Debug, Clone, Copy, thiserror::Error)]
#[error("the wallet holds too little USDC to top up the pool")]
pub struct WalletShortfall;

/// Typed marker on a [`top_up`] error whose gas estimate reverted
/// `PoolNotOpen`: the pool is `Closing` or `Closed`, so it accepts no funds and
/// is never reopened. The funding recovery step opens a new pool instead (ADR
/// 003 § Funding recovery).
#[derive(Debug, Clone, Copy, thiserror::Error)]
#[error("topUp reverted PoolNotOpen: the pool is closing or closed")]
pub struct PoolNotOpen;

/// Whether `pool_id` still accepts funds: the gas estimate of a one-unit
/// `topUp` from `owner`, with no transaction sent. A `PoolNotOpen` revert says
/// no. Any other estimate failure (an allowance or balance short of one unit,
/// a transport fault, a revert the decoder cannot read) says nothing about the
/// pool, so the pool's status is read instead: `Closing` or `Closed` says no.
/// When that read fails too, the pool reads as open, and the warning names
/// both failures.
///
/// The funding recovery step checks this when it adds nothing to the pool: a
/// pool that needs no top-up but is `Closing` or `Closed` still needs a
/// replacement.
pub async fn pool_accepts_funds<P: Provider + Clone>(
    contract: &PaymentPool::PaymentPoolInstance<P>,
    owner: Address,
    pool_id: B256,
) -> bool {
    let estimate = match contract.topUp(pool_id, 1).from(owner).estimate_gas().await {
        Ok(_) => return true,
        Err(err) if decdn_incentive::is_pool_not_open(err.as_revert_data().as_ref()) => {
            return false;
        }
        Err(err) => err,
    };
    match contract.getPool(pool_id).call().await {
        Ok(pool) => !matches!(
            pool.status,
            PaymentPool::Status::Closing | PaymentPool::Status::Closed
        ),
        Err(read) => {
            tracing::warn!(
                %pool_id,
                error = %format_args!("topUp estimate: {estimate}; getPool: {read}"),
                "could not tell whether the buyer pool still accepts funds; treating it as open"
            );
            true
        }
    }
}

/// Send `topUp(pool_id, amount)` from `owner` at its pending nonce, raised to
/// `nonce_floor` when that is higher ([`NonceFloor`]), and return the
/// pending transaction with the nonce it holds. The errors are
/// [`top_up`]'s submit errors, and [`FetchEnded`](crate::funding::FetchEnded)
/// once `ended` fires before the send.
///
/// `escrows` holds the submit while it is in flight, and keeps one whose
/// broadcast is unknown (the send request failed in transport, or the node
/// answered `already known`, `nonce too low` or `replacement transaction
/// underpriced`): each may have been broadcast with no hash returned.
/// A submit that returns a hash stays held for [`top_up`] to swap for the
/// broadcast `topUp`; a rejected one is released.
async fn send_top_up<P: Provider + Clone>(
    contract: &PaymentPool::PaymentPoolInstance<P>,
    owner: Address,
    pool_id: B256,
    amount: u64,
    escrows: &UnconfirmedEscrows,
    ended: Option<&CancellationToken>,
    nonce_floor: Option<NonceFloor>,
) -> Result<(PendingTransactionBuilder<Ethereum>, u64)> {
    // Refuse the send once the fetch ended: its lane would never run.
    crate::funding::refuse_after_end(ended)?;
    let pending_count = contract
        .provider()
        .get_transaction_count(owner)
        .pending()
        .await
        .context("read the pending nonce for topUp")?;
    let nonce = floored_nonce(pending_count, nonce_floor);
    let call = contract.topUp(pool_id, amount).from(owner).nonce(nonce);
    let submitted = TopUpUnconfirmed { tx: None, nonce };
    // Held across the submit: a drop while it is in flight leaves a
    // `topUp` the RPC node may have broadcast with no hash returned.
    escrows.insert(submitted);
    let err = match call.send().await {
        Ok(pending) => return Ok((pending, nonce)),
        Err(err) => err,
    };
    // A send request that failed in transport may have reached the node and
    // broadcast the `topUp` before the response was lost, an `already known`
    // answer means an earlier copy already did, and a `nonce too low` or
    // `replacement transaction underpriced` answer may mean an earlier copy
    // of the send, retried by a gateway on a second backend, spent or holds
    // the nonce there. A second `topUp` at a fresh nonce could escrow twice,
    // so the caller settles or reports the entry instead. A chain read that
    // failed before the send signed nothing, so the entry is released below.
    if decdn_incentive::tx::send_broadcast_unknown(&err) {
        return Err(anyhow::Error::new(err)
            .context("submit topUp")
            .context(submitted));
    }
    escrows.remove(submitted);
    Err(top_up_submit_error(err, "submit topUp"))
}

/// Wrap a failed `topUp` submit in `context`, marked by its revert.
///
/// A deterministic allowance shortfall is caught at gas estimation and
/// surfaces with ABI revert data attached. It is marked [`AllowanceShortfall`]
/// so the node can re-`approve` and retry once; every other revert stays
/// terminal (an `approve` cannot fix a balance shortfall or a paused pool). A
/// pool that is no longer open reverts `PoolNotOpen` the same way and is marked
/// [`PoolNotOpen`], which the funding recovery step answers with a new pool.
fn top_up_submit_error(err: alloy::contract::Error, context: impl Into<String>) -> anyhow::Error {
    let revert_data = err.as_revert_data();
    let allowance_short = decdn_incentive::is_erc20_allowance_shortfall(revert_data.as_ref());
    let not_open = decdn_incentive::is_pool_not_open(revert_data.as_ref());
    let submit_err = anyhow::Error::new(err).context(context.into());
    if allowance_short {
        submit_err.context(AllowanceShortfall)
    } else if not_open {
        submit_err.context(PoolNotOpen)
    } else {
        submit_err
    }
}

/// Send `topUp(pool_id, additional)` from `owner` at exactly `nonce`, and
/// return its hash without waiting for a receipt.
///
/// A caller resolving a [`TopUpUnconfirmed`] whose nonce no transaction holds
/// re-sends with that same nonce. Two transactions at one nonce cannot both
/// mine, so the re-send and a first `topUp` that resurfaces escrow at most one
/// top-up between them. A receipt wait here would never end if the other
/// transaction took the nonce, so the caller reads receipts itself
/// ([`topped_up_from_receipt`]).
///
/// # Errors
///
/// The amount overflows `uint64`, or the send fails. A revert carries the
/// markers [`top_up`]'s submit errors carry ([`AllowanceShortfall`],
/// [`PoolNotOpen`]). A send whose broadcast is unknown
/// ([`decdn_incentive::tx::send_broadcast_unknown`]) is not marked
/// [`TopUpUnconfirmed`]: the caller already holds the nonce, and reads it
/// again to learn the outcome.
pub async fn send_top_up_at<P: Provider + Clone>(
    contract: &PaymentPool::PaymentPoolInstance<P>,
    owner: Address,
    pool_id: B256,
    additional: U256,
    nonce: u64,
) -> Result<TxHash> {
    let amount = to_pool_u64(additional, "top-up")?;
    match contract
        .topUp(pool_id, amount)
        .from(owner)
        .nonce(nonce)
        .send()
        .await
    {
        Ok(pending) => Ok(*pending.tx_hash()),
        Err(err) => Err(top_up_submit_error(
            err,
            format!("re-send topUp at nonce {nonce}"),
        )),
    }
}

/// Add `additional` USDC to the buyer pool `pool_id` on-chain and return the
/// credited amount and the mining transaction as a [`ToppedUpPool`] — the shared
/// mechanism behind the node's cache-miss buyer (#744) and the CLI fetch buyer's
/// auto-refill (#1103). `topUp` does not extend any lifecycle deadline; the caller
/// credits `credited` into its local [`BuyerPoolState`] via `add_deposit`, and
/// names `tx` if that credit fails — see [`escrowed_but_untracked`]. It then
/// resolves the [`UnrecordedEscrow`] returned beside it.
///
/// The amount credited is read back from `PoolToppedUp.additionalDeposit`, not
/// assumed to equal `additional`: the contract credits a measured balance delta,
/// so the two differ under a fee-on-transfer token and the local row must not
/// over-state the on-chain deposit. If the event is absent (an ABI skew), the
/// requested `additional` is returned as the best available estimate and the
/// fallback is logged — an over-stated local row is the mirror of the hazard
/// [`escrowed_but_untracked`] guards, so it must not be reached silently.
///
/// `owner` is the pool owner, which signs the `topUp` (`topUp` is owner-only
/// on-chain). `top_up` reads `owner`'s pending nonce and sends the `topUp` with
/// it, so an unconfirmed `topUp` names the nonce it holds. The provider's own
/// nonce manager does not see that nonce, so `contract`'s provider must read
/// the pending nonce on every send (alloy's `with_simple_nonce_management`),
/// and carry [`decdn_incentive::tx::SendLegLayer`], as
/// [`crate::provider::build_provider`] does.
///
/// `top_up` pins no nonce below `nonce_floor`. A caller that sends an
/// `approve` first passes the [`NonceFloor`] that [`ensure_allowance`]
/// returned, so a lagging RPC backend that answers the pending count from
/// before the `approve` mined cannot make the `topUp` reuse the spent nonce.
/// `None` pins the pending count.
///
/// `top_up` sends one `topUp` at one nonce and never a second at another. A
/// submit answered `nonce too low` or `replacement transaction underpriced`
/// fails with [`TopUpUnconfirmed`] at that nonce, as a transport failure does:
/// a gateway that retried its signed bytes on a second backend gets either
/// answer while the first copy can still hold or spend the nonce, so a second
/// `topUp` at a fresh nonce could escrow twice. The node settles the nonce
/// against the chain; `decdn get` reports it. The crate's lane builds use a
/// variant that sends nothing once their fetch ends.
///
/// A node signs its sellers' redemptions and its buyer top-ups with one key, so
/// a top-up can lose its nonce to a redemption sent at the same moment. The
/// node's settle then finds the nonce spent with no deposit growth. No copy of
/// the `topUp` can mine after that, so the node's funding task sends a fresh
/// `topUp` at a later nonce, a bounded number of times, while it keeps the
/// top-up slot.
///
/// `receipt_timeout` bounds the receipt wait when it is `Some`, as for
/// [`open_pool`]. A caller that bounds the wait must not send another `topUp`
/// on the pool while this one is unconfirmed. The run funding of `decdn get`
/// refuses the rest while its `escrows` holds one
/// ([`crate::funding::RunFunding`]). The node keeps its top-up slot and settles
/// the unconfirmed `topUp` against the chain ([`send_top_up_at`],
/// [`topped_up_from_receipt`]).
///
/// `escrows` holds the `topUp` from before its submit until the caller
/// resolves the returned [`UnrecordedEscrow`], as [`open_pool`] holds an
/// `openPool`: with no hash while the submit is in flight or its broadcast is
/// unknown, with the hash after. A drop, a failed read or a lapse leaves the
/// entry, so a caller that may drop the future or its error passes `Some` and
/// reads [`UnconfirmedEscrows::pending`] when it ends. `top_up` itself refuses
/// nothing on what `escrows` holds.
///
/// # Errors
///
/// Errors if the nonce read or the `topUp` transaction fails (submit, revert, or
/// receipt). A submit whose broadcast is unknown
/// ([`decdn_incentive::tx::send_broadcast_unknown`]: the send request failed
/// in transport, or the node answered `already known`, `nonce too low` or
/// `replacement transaction underpriced`) and
/// a receipt that is not read (a failed read, or none within
/// `receipt_timeout`) both carry [`TopUpUnconfirmed`], because the `topUp` may
/// still mine. A submit whose chain reads failed before the send carries none:
/// nothing was signed.
pub async fn top_up<P: Provider + Clone>(
    contract: &PaymentPool::PaymentPoolInstance<P>,
    owner: Address,
    pool_id: B256,
    additional: U256,
    escrows: Option<&UnconfirmedEscrows>,
    receipt_timeout: Option<Duration>,
    nonce_floor: Option<NonceFloor>,
) -> Result<(ToppedUpPool, UnrecordedEscrow)> {
    top_up_unless_ended(
        contract,
        owner,
        pool_id,
        additional,
        escrows,
        receipt_timeout,
        None,
        nonce_floor,
    )
    .await
}

/// [`top_up`] for a lane build, which sends no `topUp` once `ended` fires
/// ([`crate::funding::FetchEnded`]). A `topUp` already sent runs to its
/// receipt. `None` refuses nothing, as for [`top_up`].
///
/// # Errors
///
/// As [`top_up`], and [`crate::funding::FetchEnded`] once `ended` fires
/// before a send.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn top_up_unless_ended<P: Provider + Clone>(
    contract: &PaymentPool::PaymentPoolInstance<P>,
    owner: Address,
    pool_id: B256,
    additional: U256,
    escrows: Option<&UnconfirmedEscrows>,
    receipt_timeout: Option<Duration>,
    ended: Option<&CancellationToken>,
    nonce_floor: Option<NonceFloor>,
) -> Result<(ToppedUpPool, UnrecordedEscrow)> {
    let amount = to_pool_u64(additional, "top-up")?;
    // A caller with no handle holds the entries in one nobody reads.
    let escrows = escrows.cloned().unwrap_or_default();
    let (pending, nonce) = send_top_up(
        contract,
        owner,
        pool_id,
        amount,
        &escrows,
        ended,
        nonce_floor,
    )
    .await?;
    // Capture the hash before the wait consumes `pending`: past this point the
    // transaction is broadcast and may mine, so every receipt failure names it
    // (see [`TopUpUnconfirmed`]). A lapse does not cancel the transaction.
    let tx = *pending.tx_hash();
    info!(%tx, %owner, %pool_id, %additional, nonce, "topUp broadcast; awaiting its receipt");
    let unconfirmed = TopUpUnconfirmed {
        tx: Some(tx),
        nonce,
    };
    escrows.replace(TopUpUnconfirmed { tx: None, nonce }, unconfirmed);
    // A drop here, a failed read or a lapse leaves the entry.
    let receipt = await_receipt(pending, receipt_timeout)
        .await
        .map_err(|err| err.context("await topUp receipt").context(unconfirmed))?;
    let unrecorded = UnrecordedEscrow {
        escrows,
        entry: unconfirmed.into(),
    };
    match topped_up_from_receipt(&receipt, *contract.address(), pool_id, additional) {
        // The contract credited this owner's pool, so the chain knows it.
        Ok(topped_up) => {
            unrecorded.escrows.note_live(pool_id);
            Ok((topped_up, unrecorded))
        }
        // A revert escrowed nothing.
        Err(err) => {
            unrecorded.release();
            Err(err)
        }
    }
}

/// Build the [`ToppedUpPool`] a `topUp` tx bought, from its mined `receipt`.
///
/// [`top_up`] calls this once its receipt arrives. A caller that holds a
/// [`TopUpUnconfirmed`] calls it with the receipt it read later, so a `topUp`
/// whose first receipt read failed is credited like any other. `payment_pool`
/// is the `PaymentPool` the `topUp` was sent to, and `additional` the amount it
/// requested. See [`top_up`] for how the credited amount is read.
///
/// # Errors
///
/// The tx reverted: nothing was escrowed.
pub fn topped_up_from_receipt(
    receipt: &alloy::rpc::types::TransactionReceipt,
    payment_pool: Address,
    pool_id: B256,
    additional: U256,
) -> Result<ToppedUpPool> {
    let tx = receipt.transaction_hash;
    if !receipt.status() {
        anyhow::bail!("topUp reverted for pool {pool_id} (tx {tx:#x})");
    }
    // Filtered on the emitting address, not just the topic: `topUp` transfers
    // BEFORE it emits, so a token with a transfer hook could plant a forged
    // `PoolToppedUp` earlier in the same receipt and `find` would prefer it.
    let credited = receipt
        .inner
        .logs()
        .iter()
        .filter(|log| log.address() == payment_pool)
        .filter_map(|log| log.log_decode::<PaymentPool::PoolToppedUp>().ok())
        .map(|decoded| decoded.inner.data)
        .find(|ev| ev.poolId == pool_id)
        .map_or_else(
            || {
                warn!(
                    %pool_id,
                    requested = %additional,
                    "topUp mined without a PoolToppedUp event (ABI skew); crediting the \
                     requested amount, which may over-state the on-chain deposit"
                );
                additional
            },
            |ev| ev.additionalDeposit,
        );
    info!(%pool_id, %credited, %tx, "topped up buyer payment pool");
    Ok(ToppedUpPool { credited, tx })
}

/// Refill a reused buyer pool to `target_deposit` once its remaining spendable
/// deposit falls below `1/N` of the configured working deposit.
/// `5` → refill triggers below 20% remaining, then restores to a full deposit.
///
/// Shared by the CLI fetch auto-refill (#1103) and the node's node-to-node reuse
/// path (#1146), so the refill policy has a single source of truth. The same
/// fraction is the smallest top-up a client's funding recovery step sends
/// (`recovery_amount`).
#[doc(hidden)]
pub const LOW_WATER_DIVISOR: u64 = 5;

/// Decide how much USDC to add to a reused pool so a sustained series of fetches
/// isn't stranded by a spent-down deposit (#1103).
///
/// Pure decision (no I/O) so the policy is unit-testable. `deposit` is the pool's
/// current on-chain deposit and `prior_amount` the pool-wide cumulative amount
/// already vouchered — the sum across all its lanes, not the lane being built —
/// so the remaining spendable is
/// `deposit - prior_amount`. When that remaining balance has fallen below
/// `low_water`, return the top-up that restores it to `target_deposit`; otherwise
/// return `U256::ZERO` (no refill). Hysteresis (`low_water < target_deposit`)
/// keeps a busy pool from topping up on every reuse.
///
/// The exact cost of the *next* fetch is not known at refill time (the per-MB
/// `rate` is only learned from the provider's signed `StreamResponse`), so this
/// uses a rate-independent low-water refill: keep at least `low_water` of headroom,
/// and refill to a full `target_deposit` when it runs low.
#[must_use]
#[doc(hidden)]
pub fn refill_amount(
    deposit: U256,
    prior_amount: U256,
    target_deposit: U256,
    low_water: U256,
) -> U256 {
    let remaining = deposit.saturating_sub(prior_amount);
    if remaining >= low_water {
        return U256::ZERO;
    }
    target_deposit.saturating_sub(remaining)
}

/// Decide how much USDC a client's funding recovery step adds to a pool that has
/// `remaining` of its deposit left and is overdrawn by `overdraft` (ADR 003 §
/// Funding recovery).
///
/// Pure decision (no I/O), like [`refill_amount`]. The shortfall is what the
/// pool lacks of `working_deposit`, plus the overdraft. A shortfall of at least
/// `1/`[`LOW_WATER_DIVISOR`] of `working_deposit` is topped up whole. A smaller
/// one returns `U256::ZERO`, and the step sends no transaction. So a pool that
/// a step topped up is topped up again only once a fifth of the working deposit
/// is spent. An overdrawn pool has nothing left, so its shortfall is always
/// above the minimum. The minimum rounds down, so a `working_deposit` below
/// [`LOW_WATER_DIVISOR`] base units has none.
///
/// A step that adds nothing leaves more than four fifths of `working_deposit`
/// in the pool. That covers what a seller needs to serve, its refundable floor
/// `M` and the price of one chunk, when `working_deposit` is at least 1.25
/// times that need
/// ([`DepositPolicy::working_deposit`](crate::session::DepositPolicy::working_deposit)).
pub(crate) fn recovery_amount(remaining: U256, overdraft: U256, working_deposit: U256) -> U256 {
    let shortfall = working_deposit
        .saturating_sub(remaining)
        .saturating_add(overdraft);
    if shortfall < working_deposit / U256::from(LOW_WATER_DIVISOR) {
        return U256::ZERO;
    }
    shortfall
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic
)]
mod tests;
