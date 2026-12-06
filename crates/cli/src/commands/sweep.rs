//! `decdn node sweep` and `decdn node receive-sweeps`: move the operator's
//! protocol share from the payment chains to the governance chain (ADR 003 §
//! Redemption-path interface, ADR 016 § Bridge adapters).
//!
//! Each `redeemMany` leaves the protocol share of its payout in the pool, as
//! `pending(operator)`. `sweep` sends a batch of shares: the operator's own,
//! plus any `--with` operators that agree to share the governance-chain
//! receive. The pool burns the batch total over CCTP V2 to the governance
//! chain's `CctpSweepReceiver` when it is non-zero, with one `SweepShare`
//! (operator, served bytes, amount) per swept operator as the hook data. The
//! pool sets no floor, and this command sends whenever the batch total is
//! non-zero. CCTP then needs an attestation from Circle's attestation service
//! (Iris). `receive-sweeps` finds every batch that carried the operator's
//! share, fetches its message and attestation once, waits while the
//! attestation is pending, and calls `CctpSweepReceiver.receiveSweep`
//! once per message, which mints the USDC and deposits each entry's share
//! into `FeeRouter`. The deposits earn vote weight only if governance lists
//! the pool as a known pool in `FeeRouter`; `receive-sweeps` reads that list
//! before it sends and reports each operator's credit. `sweep` and
//! `receiveSweep` are both permissionless; the operator runs them by hand, and
//! no daemon task does.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use alloy::primitives::{Address, B256, Bytes, U256};
use alloy::providers::Provider;
use alloy::rpc::types::{Filter, TransactionReceipt};
use alloy::sol_types::{SolEvent, SolValue};
use anyhow::Context as _;
use decdn_client::session::PaymentPoolChain;
use decdn_common::cli;
use decdn_common::config::FileConfig;
use decdn_incentive::log_scan::scan_logs;
use decdn_incentive::payment_pool::{
    CctpSweepReceiver, FeeRouter, MessageTransmitterV2, PaymentPool,
};
use decdn_incentive::tx::{SendOutcome, send_for_receipt};
use serde::{Deserialize, Serialize};

use super::chain_ctx;
use super::node::earnings_chain::{
    RPC_CALL_TIMEOUT, bounded, scan_failed, scan_progress, scan_span, scan_targets,
};
use super::node::format_usdc;

mod iris;

pub(crate) use iris::{IrisWait, MessageStatus, fetch_messages};

/// One operator's pending protocol share in a pool, read before a sweep.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub(crate) struct PendingShare {
    /// The operator.
    pub(crate) operator: Address,
    /// Its pending share, micro-USDC.
    pub(crate) micro_usdc: u64,
}

/// What `sweep` does with one pool, from the batch's pending shares.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SweepPlan {
    /// The batch total is non-zero: send `sweep(operators)`.
    Send {
        /// The operators with a share, in input order.
        operators: Vec<Address>,
        /// The batch total, micro-USDC.
        total: u64,
    },
    /// No listed operator has a share: the pool would revert
    /// `NothingToSweep`, so nothing is sent.
    Empty,
}

/// The plan for the shares `shares`. The batch keeps each operator with a
/// share once, in input order, and leaves out the rest, as the pool does. The
/// pool sends any non-zero total and never an empty batch.
///
/// # Errors
///
/// The batch holds more than `max_batch` operators: the pool reverts
/// `BadSweepBatch`.
pub(crate) fn plan_sweep(shares: &[PendingShare], max_batch: usize) -> anyhow::Result<SweepPlan> {
    let mut operators: Vec<Address> = Vec::with_capacity(shares.len());
    let mut total = 0u64;
    for share in shares {
        if share.micro_usdc == 0 || operators.contains(&share.operator) {
            continue;
        }
        operators.push(share.operator);
        total = total.saturating_add(share.micro_usdc);
    }
    anyhow::ensure!(
        operators.len() <= max_batch,
        "{} operators have a share, but one sweep carries at most {max_batch}; pass fewer --with",
        operators.len()
    );
    Ok(if total == 0 {
        SweepPlan::Empty
    } else {
        SweepPlan::Send { operators, total }
    })
}

/// The `Swept` events `pool` emitted in `receipt`, one per swept operator in
/// batch order.
pub(crate) fn swept_from_receipt(
    receipt: &TransactionReceipt,
    pool: Address,
) -> Vec<PaymentPool::Swept> {
    receipt
        .inner
        .logs()
        .iter()
        .filter(|log| log.address() == pool)
        .filter_map(|log| PaymentPool::Swept::decode_log(&log.inner).ok())
        .map(|log| log.data)
        .collect()
}

/// The `SweepSent` event `pool` emitted in `receipt`: the batch total and
/// the bridge fee it allowed.
pub(crate) fn sweep_sent_from_receipt(
    receipt: &TransactionReceipt,
    pool: Address,
) -> Option<PaymentPool::SweepSent> {
    receipt.inner.logs().iter().find_map(|log| {
        (log.address() == pool)
            .then(|| PaymentPool::SweepSent::decode_log(&log.inner).ok())
            .flatten()
            .map(|log| log.data)
    })
}

/// The CCTP message the first `MessageSent` log of `receipt` carries.
pub(crate) fn message_sent(receipt: &TransactionReceipt) -> Option<Bytes> {
    receipt.inner.logs().iter().find_map(|log| {
        (log.topic0() == Some(&MessageTransmitterV2::MessageSent::SIGNATURE_HASH))
            .then(|| MessageTransmitterV2::MessageSent::decode_log_data(&log.inner.data).ok())
            .flatten()
            .map(|sent| sent.message)
    })
}

/// Byte offsets of the CCTP V2 message header fields read here
/// (circlefin/evm-cctp-contracts `MessageV2`).
const SOURCE_DOMAIN: std::ops::Range<usize> = 4..8;
const NONCE: std::ops::Range<usize> = 12..44;
const DESTINATION_CALLER: std::ops::Range<usize> = 108..140;
/// The burn body's `messageSender` word: the `MessageV2` body offset (148)
/// plus the `BurnMessageV2` `messageSender` offset (100). For a sweep it is the
/// `PaymentPool` deployment that burned.
const MESSAGE_SENDER: std::ops::Range<usize> = 148 + 100..148 + 132;
/// Where the burn body's hook data starts: the `MessageV2` body offset (148)
/// plus the `BurnMessageV2` hook-data offset (228).
const HOOK_DATA: usize = 148 + 228;

/// The `SweepShare[]` a sweep message's hook data carries: one entry per
/// swept operator, in batch order. `None` when the message is too short or
/// its hook data does not decode.
pub(crate) fn sweep_shares(message: &[u8]) -> Option<Vec<PaymentPool::SweepShare>> {
    let hook = message.get(HOOK_DATA..)?;
    <Vec<PaymentPool::SweepShare>>::abi_decode(hook).ok()
}

/// The source domain in a CCTP message header.
pub(crate) fn source_domain(message: &[u8]) -> Option<u32> {
    let bytes: [u8; 4] = message.get(SOURCE_DOMAIN)?.try_into().ok()?;
    Some(u32::from_be_bytes(bytes))
}

/// The nonce in a CCTP message header: the key `usedNonces` marks once the
/// message is received.
pub(crate) fn message_nonce(message: &[u8]) -> Option<B256> {
    message.get(NONCE).map(B256::from_slice)
}

/// The destination caller in a CCTP message header: the only address that
/// may receive it.
pub(crate) fn destination_caller(message: &[u8]) -> Option<Address> {
    let word = message.get(DESTINATION_CALLER)?;
    Some(Address::from_slice(word.get(12..)?))
}

/// The burn body's `messageSender` in a CCTP burn message: the contract that
/// burned, which `CctpSweepReceiver` passes to `FeeRouter` as the pool.
pub(crate) fn message_sender(message: &[u8]) -> Option<Address> {
    let word = message.get(MESSAGE_SENDER)?;
    Some(Address::from_slice(word.get(12..)?))
}

/// The operator key, data dir and config file of a sweep command.
struct Operator {
    file: FileConfig,
    keystore: PathBuf,
    password_file: Option<PathBuf>,
}

/// Resolve the operator's keystore: flag > `blockchain.eth_keystore` > under
/// the data dir.
fn resolve_operator(
    args: &cli::OperatorKeyArgs,
    global_config: Option<&Path>,
) -> anyhow::Result<Operator> {
    let file = chain_ctx::load_config(args.config.as_deref().or(global_config))?.file;
    let (data_dir, _) =
        chain_ctx::resolve_data_dir(args.data_dir.as_deref(), &file, cli::default_data_dir)?;
    let keystore = chain_ctx::resolve_keystore(args.keystore.as_deref(), &file, &data_dir);
    Ok(Operator {
        file,
        keystore,
        password_file: args.keystore_password_file.clone(),
    })
}

/// One swept operator's share, from the pool's `Swept` event.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct SweptShare {
    /// The operator.
    pub(crate) operator: Address,
    /// The share sent, micro-USDC.
    pub(crate) micro_usdc: u64,
    /// The served bytes sent with it.
    pub(crate) served_bytes: u64,
}

/// What `decdn node sweep` did with one pool.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum SweepOutcome {
    /// The sweep confirmed with its `SweepSent` event.
    Swept,
    /// No listed operator has a share: nothing is sent.
    NothingPending,
    /// A dry run whose simulated sweep passes: nothing is sent.
    DryRun,
    /// A dry run whose simulated sweep reverts: nothing is sent.
    WouldRevert,
    /// The sweep was sent and failed, or its outcome is unknown.
    Failed,
    /// The pool has a share, but an earlier pool's sweep failed, so the run
    /// stops before this pool's sweep.
    NotSent,
}

/// One pool's line of `decdn node sweep` output.
#[derive(Debug, Serialize)]
struct SweepLine {
    /// The pool, as a CAIP-10 account.
    pool: String,
    /// What the run did with the pool.
    outcome: SweepOutcome,
    /// Each listed operator's pending share before the sweep: this operator
    /// first, then each `--with` operator.
    pending: Vec<PendingShare>,
    /// The operators the sweep carries: each listed operator with a share,
    /// once, in listed order. Empty when nothing is pending.
    batch: Vec<Address>,
    /// The batch total before the sweep, micro-USDC.
    total_micro_usdc: u64,
    /// The sweep transaction, once one is broadcast: a sweep that confirms, a
    /// sweep that reverts, or a sweep whose receipt is not read and that can
    /// still confirm. `error` says which of the last two.
    tx: Option<String>,
    /// Each swept operator's share, from the `Swept` events.
    swept: Vec<SweptShare>,
    /// The batch total the `SweepSent` event says was burned, micro-USDC.
    sent_micro_usdc: Option<u64>,
    /// The bridge fee the `SweepSent` event says the sweep allowed,
    /// micro-USDC.
    max_fee_micro_usdc: Option<u64>,
    /// Why the sweep failed or would revert, with RPC URLs removed.
    error: Option<String>,
}

impl SweepLine {
    /// A line for `pool` with nothing read: nothing pending, nothing sent.
    const fn new(pool: String) -> Self {
        Self {
            pool,
            outcome: SweepOutcome::NothingPending,
            pending: Vec::new(),
            batch: Vec::new(),
            total_micro_usdc: 0,
            tx: None,
            swept: Vec::new(),
            sent_micro_usdc: None,
            max_fee_micro_usdc: None,
            error: None,
        }
    }

    /// End the line as `outcome` with the reason `err`, its whole cause chain
    /// with RPC URLs removed. What the line already holds, such as a
    /// broadcast sweep's transaction, stays.
    fn fail(&mut self, outcome: SweepOutcome, err: &anyhow::Error) {
        self.outcome = outcome;
        self.error = Some(decdn_common::redact::sanitize_err_chain(err));
    }

    /// The listed operators the batch leaves out, each once: the operators
    /// with nothing pending.
    fn skipped(&self) -> Vec<Address> {
        let mut skipped: Vec<Address> = Vec::new();
        for share in &self.pending {
            if !self.batch.contains(&share.operator) && !skipped.contains(&share.operator) {
                skipped.push(share.operator);
            }
        }
        skipped
    }

    /// The human-readable form: one line for the pool, then one per swept
    /// operator.
    fn text(&self) -> String {
        let batch = if self.batch.is_empty() {
            String::new()
        } else {
            format!(
                " total_usdc={} operators={}",
                format_usdc(self.total_micro_usdc),
                self.batch.len()
            )
        };
        let skipped = self.skipped();
        let skipped = if self.batch.is_empty() || skipped.is_empty() {
            String::new()
        } else {
            let skipped: Vec<String> = skipped.iter().map(ToString::to_string).collect();
            format!(" skipped={}", skipped.join(","))
        };
        let tx = self
            .tx
            .as_deref()
            .map(|tx| format!(" tx={tx}"))
            .unwrap_or_default();
        let error = self.error.as_deref().unwrap_or("unknown error");
        let base = format!("pool={}{batch}{skipped}{tx}", self.pool);
        let head = match self.outcome {
            SweepOutcome::Swept => format!(
                "{base} sent_usdc={} max_fee_usdc={}",
                format_usdc(self.sent_micro_usdc.unwrap_or(0)),
                format_usdc(self.max_fee_micro_usdc.unwrap_or(0))
            ),
            SweepOutcome::NothingPending => format!("{base} (nothing pending; nothing sent)"),
            SweepOutcome::DryRun => {
                format!("{base} (dry run: the simulated sweep passes; nothing sent)")
            }
            SweepOutcome::WouldRevert => {
                format!("{base} (dry run: the sweep would revert: {error}; nothing sent)")
            }
            SweepOutcome::Failed => format!("{base} (failed: {error})"),
            SweepOutcome::NotSent => format!("{base} (not sent: an earlier pool's sweep failed)"),
        };
        std::iter::once(head)
            .chain(self.swept.iter().map(|share| {
                format!(
                    "  operator={} swept_usdc={} served_bytes={}",
                    share.operator,
                    format_usdc(share.micro_usdc),
                    share.served_bytes
                )
            }))
            .collect::<Vec<_>>()
            .join("\n")
    }
}

/// `decdn node sweep`.
///
/// The command reads and plans every pool before it sends anything, so a
/// failed read sends no transaction. It then sends each pool's sweep in
/// turn and stops at the first sweep that fails. It prints every pool's
/// line, including each broadcast sweep's transaction, before it returns
/// the error. A dry run simulates each sweep and sends nothing.
///
/// # Errors
///
/// A pool, keystore or `--with` address that does not resolve, an RPC on
/// another chain, a failed read, a batch over `MAX_SWEEP_BATCH()`, a
/// simulation that fails other than by a revert, or a pool whose line is
/// `failed` or `would_revert`.
pub async fn sweep(args: &cli::SweepArgs, global_config: Option<&Path>) -> anyhow::Result<()> {
    let op = resolve_operator(&args.operator, global_config)?;
    let pools = chain_pools(&args.payment, &op.file)?;
    let others = args
        .with
        .iter()
        .map(|raw| chain_ctx::parse_nonzero_address(raw, "--with"))
        .collect::<anyhow::Result<Vec<_>>>()?;
    let signer =
        chain_ctx::load_signer_with_password_file(op.password_file.as_deref(), &op.keystore)
            .await?;
    let operators: Vec<Address> = std::iter::once(signer.address()).chain(others).collect();
    let mut planned = Vec::with_capacity(pools.len());
    for pool in &pools {
        let account = pool.deployment.pool_account().to_string();
        let chain_id = pool.deployment.chain_id;
        decdn_client::provider::ensure_chain_id(&pool.rpc_url, chain_id, &account).await?;
        let provider = decdn_client::provider::build_provider(&pool.rpc_url, chain_id, &signer)?;
        let contract = PaymentPool::new(pool.deployment.payment_pool, provider);
        let line = plan_on(&contract, account.clone(), &operators)
            .await
            .with_context(|| format!("reading {account}; no sweep was sent"))?;
        planned.push((contract, line));
    }
    let lines = run_planned(planned, args.operator.dry_run).await?;
    print_lines(&lines, args.operator.json, SweepLine::text)?;
    refused_pools(&lines)
}

/// An error naming each pool whose line is `failed` or `would_revert`, and
/// each pool the run did not send, or `Ok` when every pool's line is clean.
fn refused_pools(lines: &[SweepLine]) -> anyhow::Result<()> {
    let named = |outcomes: &[SweepOutcome]| -> Vec<&str> {
        lines
            .iter()
            .filter(|line| outcomes.contains(&line.outcome))
            .map(|line| line.pool.as_str())
            .collect()
    };
    let failed = named(&[SweepOutcome::Failed, SweepOutcome::WouldRevert]);
    let not_sent = named(&[SweepOutcome::NotSent]);
    if failed.is_empty() {
        return Ok(());
    }
    let rest = if not_sent.is_empty() {
        String::new()
    } else {
        format!("; not sent: {}", not_sent.join(", "))
    };
    anyhow::bail!(
        "the sweep failed on {}{rest}; each pool's line gives its error",
        failed.join(", ")
    )
}

/// Read the listed operators' shares in the pool `contract`, named `pool`,
/// and plan its batch.
///
/// # Errors
///
/// A failed read, or a batch over `MAX_SWEEP_BATCH()`.
async fn plan_on<P: Provider>(
    contract: &PaymentPool::PaymentPoolInstance<P>,
    pool: String,
    operators: &[Address],
) -> anyhow::Result<SweepLine> {
    let mut line = SweepLine::new(pool);
    for &operator in operators {
        let share = bounded(
            &format!("PaymentPool.pending({operator})"),
            contract.pending(operator).call(),
        )
        .await?;
        line.pending.push(PendingShare {
            operator,
            micro_usdc: u64::try_from(share.usdcAmount).unwrap_or(u64::MAX),
        });
    }
    let max_batch = bounded(
        "PaymentPool.MAX_SWEEP_BATCH()",
        contract.MAX_SWEEP_BATCH().call(),
    )
    .await?;
    if let SweepPlan::Send { operators, total } = plan_sweep(
        &line.pending,
        usize::try_from(max_batch).unwrap_or(usize::MAX),
    )? {
        line.batch = operators;
        line.total_micro_usdc = total;
    }
    Ok(line)
}

/// Simulate or send each planned pool's sweep, in order. A live run stops
/// at the first sweep that fails: each pool after it with a batch reads
/// `not_sent`. A dry run simulates every pool.
///
/// # Errors
///
/// A simulation that fails other than by a revert. Nothing is sent in a dry
/// run, so this ends the run before any line is printed.
async fn run_planned<P: Provider>(
    planned: Vec<(PaymentPool::PaymentPoolInstance<P>, SweepLine)>,
    dry_run: bool,
) -> anyhow::Result<Vec<SweepLine>> {
    let mut lines = Vec::with_capacity(planned.len());
    let mut stopped = false;
    for (contract, mut line) in planned {
        if line.batch.is_empty() {
            // Nothing pending: the line stays `nothing_pending`.
        } else if dry_run {
            simulate_on(&contract, &mut line)
                .await
                .with_context(|| format!("simulating the sweep of {}", line.pool))?;
        } else if stopped {
            line.outcome = SweepOutcome::NotSent;
        } else if let Err(err) = send_on(&contract, &mut line).await {
            line.fail(SweepOutcome::Failed, &err);
            stopped = true;
        }
        lines.push(line);
    }
    Ok(lines)
}

/// Run the planned sweep of `line` as an `eth_call`. A pass makes the line
/// `dry_run`. A revert makes it `would_revert`, with or without revert data.
/// The line names the pool's error when it is one of the pool's own, and
/// otherwise decodes an `Error(string)` or `Panic(uint256)` reason.
///
/// # Errors
///
/// The call fails other than by a revert: a timeout or a transport error.
async fn simulate_on<P: Provider>(
    contract: &PaymentPool::PaymentPoolInstance<P>,
    line: &mut SweepLine,
) -> anyhow::Result<()> {
    let sweep = contract.sweep(line.batch.clone());
    let err = match tokio::time::timeout(RPC_CALL_TIMEOUT, sweep.call().into_future()).await {
        Ok(Ok(_)) => {
            line.outcome = SweepOutcome::DryRun;
            return Ok(());
        }
        Ok(Err(err)) => err,
        Err(_) => anyhow::bail!(
            "PaymentPool.sweep did not answer within {}s",
            RPC_CALL_TIMEOUT.as_secs()
        ),
    };
    if !is_revert(&err) {
        return Err(anyhow::Error::new(err).context("PaymentPool.sweep"));
    }
    let reason = err.as_revert_data().and_then(|data| revert_reason(&data));
    let err = anyhow::Error::new(err);
    line.fail(
        SweepOutcome::WouldRevert,
        &match reason {
            Some(reason) => err.context(reason),
            None => err,
        },
    );
    Ok(())
}

/// Whether `err` is the node's answer that the call reverts. A revert answer
/// can carry no revert data, as a bare `revert()` does.
fn is_revert(err: &alloy::contract::Error) -> bool {
    let alloy::contract::Error::TransportError(err) = err else {
        return false;
    };
    err.as_error_resp()
        .is_some_and(|resp| resp.message.contains("revert"))
}

/// The reason in the revert data `data`: one of the pool's own errors by
/// name, else a decoded `Error(string)` or `Panic(uint256)`.
fn revert_reason(data: &[u8]) -> Option<String> {
    let selector = <[u8; 4]>::try_from(data.get(..4)?).ok()?;
    PaymentPool::PaymentPoolErrors::signature_by_selector(selector)
        .map(|named| format!("the pool reverts {named}"))
        .or_else(|| alloy::sol_types::decode_revert_reason(data))
}

/// Send the planned sweep of `line` and fill the line from its receipt.
///
/// # Errors
///
/// The sweep is not sent, reverts, or does not confirm, or its receipt
/// carries no `SweepSent` event. The line keeps the transaction of any
/// sweep that was broadcast.
async fn send_on<P: Provider>(
    contract: &PaymentPool::PaymentPoolInstance<P>,
    line: &mut SweepLine,
) -> anyhow::Result<()> {
    let pool = *contract.address();
    let mut outcome = SendOutcome::NotSent;
    let sent = send_for_receipt(
        contract.sweep(line.batch.clone()),
        &format!("PaymentPool.sweep on {}", line.pool),
        Some(
            "check the transaction before re-running `decdn node sweep`: a share already \
             swept reads as nothing pending",
        ),
        &mut outcome,
    )
    .await;
    line.tx = outcome.tx().map(|tx| format!("{tx:#x}"));
    let receipt = sent?;
    line.swept = swept_from_receipt(&receipt, pool)
        .into_iter()
        .map(|swept| SweptShare {
            operator: swept.operator,
            micro_usdc: u64::try_from(swept.amount).unwrap_or(u64::MAX),
            served_bytes: u64::try_from(swept.servedBytes).unwrap_or(u64::MAX),
        })
        .collect();
    let sent = sweep_sent_from_receipt(&receipt, pool)
        .context("the sweep landed but its receipt carries no SweepSent event")?;
    line.outcome = SweepOutcome::Swept;
    line.sent_micro_usdc = Some(u64::try_from(sent.amount).unwrap_or(u64::MAX));
    line.max_fee_micro_usdc = Some(u64::try_from(sent.maxFee).unwrap_or(u64::MAX));
    Ok(())
}

/// The pools a sweep command acts on: `--pool`, else every configured pool,
/// else the known target's.
fn chain_pools(
    select: &cli::PoolSelectArgs,
    file: &FileConfig,
) -> anyhow::Result<Vec<PaymentPoolChain>> {
    // The first block only matters to a scan; `0` keeps a pool whose chain
    // has no known first block.
    Ok(scan_targets(select, Some(0), file)?
        .into_iter()
        .map(|target| target.pool)
        .collect())
}

/// Print `lines` as one JSON array, or one text line each.
fn print_lines<T: Serialize>(
    lines: &[T],
    json: bool,
    text: impl Fn(&T) -> String,
) -> anyhow::Result<()> {
    if json {
        println!(
            "{}",
            serde_json::to_string_pretty(lines).context("encode the result as JSON")?
        );
    } else {
        for line in lines {
            println!("{}", text(line));
        }
    }
    Ok(())
}

/// One sweep transaction to complete on the governance chain.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SweepTx {
    /// The pool that sent it.
    pub(crate) pool: PaymentPoolChain,
    /// The sweep transaction on the pool's payment chain.
    pub(crate) tx: B256,
}

/// One sweep's line of `decdn node receive-sweeps` output.
#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct ReceiveLine {
    /// The pool that sent the sweep, as a CAIP-10 account.
    pub(crate) pool: String,
    /// The sweep transaction on the payment chain.
    pub(crate) sweep_tx: String,
    /// `received`, `already_received`, `pending`, `dry_run` or
    /// `not_for_receiver`.
    pub(crate) outcome: String,
    /// How many operators the sweep message carries, from its hook data.
    pub(crate) batch_operators: Option<usize>,
    /// This operator's entry in the message's hook data, micro-USDC, before
    /// any bridge fee.
    pub(crate) share_micro_usdc: Option<u64>,
    /// The `receiveSweep` transaction, when one was sent.
    pub(crate) receive_tx: Option<String>,
    /// Whether `FeeRouter` lists the sweep's `PaymentPool` deployment as a
    /// known pool of the receiver for the sweep's source domain, read before
    /// a dry run or a send. A sweep from any other deployment pays the fee
    /// recipient and earns no vote weight.
    pub(crate) known_pool: Option<bool>,
    /// The vote-weight bytes `FeeRouter` credited to this operator in the
    /// `receiveSweep` transaction, from its `Deposited` logs.
    pub(crate) credit_bytes: Option<u64>,
}

/// `decdn node receive-sweeps`.
///
/// # Errors
///
/// A pool, keystore, receiver or attestation service that does not resolve, an
/// RPC on another chain, a failed scan or read, an Iris answer that does not
/// decode, or a `receiveSweep` that reverts for a reason other than an
/// already-used nonce.
pub async fn receive_sweeps(
    args: &cli::ReceiveSweepsArgs,
    global_config: Option<&Path>,
) -> anyhow::Result<()> {
    let op = resolve_operator(&args.operator, global_config)?;
    let governance_chain_id =
        chain_ctx::resolve_chain_id(args.governance.governance_chain_id, &op.file);
    let known = crate::known_chains::by_chain_id(governance_chain_id);
    let bc = op.file.blockchain.as_ref();
    let governance_rpc = args
        .governance
        .governance_rpc_url
        .clone()
        .or_else(|| bc.and_then(|b| b.rpc_url.clone()))
        .or_else(|| known.map(|k| k.public_rpc.to_owned()))
        .context(
            "governance rpc_url not set (--governance-rpc-url or blockchain.rpc_url): sweeps \
             are received on the governance chain",
        )?;
    let receiver_raw = match args
        .cctp_sweep_receiver_address
        .clone()
        .or_else(|| bc.and_then(|b| b.cctp_sweep_receiver_address.clone()))
    {
        Some(raw) => raw,
        None => known
            .map(|k| k.addresses().map(|a| a.cctp_sweep_receiver))
            .transpose()?
            .context(
                "cctp_sweep_receiver_address not set (--cctp-sweep-receiver-address or \
                 blockchain.cctp_sweep_receiver_address)",
            )?,
    };
    let receiver = chain_ctx::parse_nonzero_address(&receiver_raw, "cctp_sweep_receiver_address")?;
    let iris = args
        .iris
        .clone()
        .or_else(|| bc.and_then(|b| b.cctp_iris_url.clone()))
        .or_else(|| known.map(|k| k.cctp_iris_url.to_owned()))
        .context(
            "the CCTP attestation service is not set (--iris or blockchain.cctp_iris_url), such \
             as https://iris-api-sandbox.circle.com for a testnet",
        )?;

    let signer =
        chain_ctx::load_signer_with_password_file(op.password_file.as_deref(), &op.keystore)
            .await?;
    let operator = signer.address();
    let sweeps = if args.txs.is_empty() {
        find_sweeps(&args.payment, args.from_block, &op.file, operator).await?
    } else {
        let pool = chain_pools(&args.payment, &op.file)?
            .into_iter()
            .next()
            .context("--tx needs the pool that sent it (--pool)")?;
        args.txs
            .iter()
            .map(|raw| {
                Ok(SweepTx {
                    pool: pool.clone(),
                    tx: raw
                        .parse()
                        .map_err(|e| anyhow::anyhow!("invalid --tx {raw:?}: {e}"))?,
                })
            })
            .collect::<anyhow::Result<Vec<_>>>()?
    };
    let sweeps = distinct(sweeps);
    if sweeps.is_empty() {
        println!("no sweep transactions found for {operator}");
        return Ok(());
    }

    decdn_client::provider::ensure_chain_id(
        &governance_rpc,
        governance_chain_id,
        "the governance chain",
    )
    .await?;
    let governance =
        decdn_client::provider::build_provider(&governance_rpc, governance_chain_id, &signer)?;
    let client = iris::client()?;
    let lines = receive_all(
        &sweeps,
        &Receiving {
            governance: &governance,
            operator,
            receiver,
            iris: &iris,
            client: &client,
            wait: &IrisWait::default(),
            dry_run: args.operator.dry_run,
        },
    )
    .await?;
    print_lines(&lines, args.operator.json, ReceiveLine::text)
}

impl ReceiveLine {
    /// The human-readable form.
    fn text(&self) -> String {
        let tx = self
            .receive_tx
            .as_deref()
            .map(|tx| format!(" receive_tx={tx}"))
            .unwrap_or_default();
        let batch = self
            .batch_operators
            .map(|n| format!(" batch_operators={n}"))
            .unwrap_or_default();
        let share = self
            .share_micro_usdc
            .map(|micro| format!(" share_usdc={}", format_usdc(micro)))
            .unwrap_or_default();
        let known = self
            .known_pool
            .map(|known| format!(" known_pool={known}"))
            .unwrap_or_default();
        let credit = self
            .credit_bytes
            .map(|bytes| format!(" credit_bytes={bytes}"))
            .unwrap_or_default();
        format!(
            "pool={} sweep_tx={} outcome={}{batch}{share}{known}{credit}{tx}",
            self.pool, self.sweep_tx, self.outcome
        )
    }
}

/// `sweeps` with each `(pool, tx)` kept once, in first-seen order. A batch
/// transaction is one CCTP message whatever the operators it carries, so it
/// is received once.
pub(crate) fn distinct(sweeps: Vec<SweepTx>) -> Vec<SweepTx> {
    let mut out: Vec<SweepTx> = Vec::with_capacity(sweeps.len());
    for sweep in sweeps {
        if !out.contains(&sweep) {
            out.push(sweep);
        }
    }
    out
}

/// Scan every pool for the operator's `Swept` events and return their
/// transactions in chain order, pool by pool. A batch that carried the
/// operator's share is found whoever sent it, since `Swept` indexes the
/// operator.
async fn find_sweeps(
    select: &cli::PoolSelectArgs,
    from_block: Option<u64>,
    file: &FileConfig,
    operator: Address,
) -> anyhow::Result<Vec<SweepTx>> {
    let span = scan_span(file)?;
    let mut sweeps = Vec::new();
    for target in scan_targets(select, from_block, file)? {
        let deployment = target.pool.deployment;
        let pool = deployment.pool_account().to_string();
        decdn_client::provider::ensure_chain_id(&target.pool.rpc_url, deployment.chain_id, &pool)
            .await?;
        let provider = decdn_client::provider::build_read_provider(&target.pool.rpc_url)?;
        let head = bounded("eth_blockNumber", provider.get_block_number()).await?;
        eprintln!(
            "scanning pool {} on chain {} for {operator}'s Swept events over blocks {}..={head}",
            deployment.payment_pool, deployment.chain_id, target.from_block
        );
        let filter = Filter::new()
            .address(deployment.payment_pool)
            .event_signature(PaymentPool::Swept::SIGNATURE_HASH)
            .topic1(operator.into_word());
        let logs = scan_logs(
            &provider,
            &filter,
            target.from_block,
            head,
            span,
            scan_progress(),
        )
        .await
        .with_context(|| scan_failed("PaymentPool.Swept", span))?;
        for log in logs {
            let tx = log
                .transaction_hash
                .context("a Swept log carries no transaction hash")?;
            sweeps.push(SweepTx {
                pool: target.pool.clone(),
                tx,
            });
        }
    }
    Ok(sweeps)
}

/// The governance-chain side of `receive-sweeps`.
pub(crate) struct Receiving<'a, P> {
    /// Wallet provider on the governance chain.
    pub(crate) governance: &'a P,
    /// The operator whose share each line reports.
    pub(crate) operator: Address,
    /// The `CctpSweepReceiver`.
    pub(crate) receiver: Address,
    /// The Iris base URL.
    pub(crate) iris: &'a str,
    /// The HTTP client Iris is read with.
    pub(crate) client: &'a reqwest::Client,
    /// How long to wait on a pending attestation.
    pub(crate) wait: &'a IrisWait,
    /// Read and report, but send nothing.
    pub(crate) dry_run: bool,
}

/// Complete every sweep in `sweeps`, one line each.
///
/// # Errors
///
/// A failed read, an Iris answer that does not decode, or a `receiveSweep`
/// that fails for a reason other than an already-used nonce.
pub(crate) async fn receive_all<P: Provider + Clone>(
    sweeps: &[SweepTx],
    on: &Receiving<'_, P>,
) -> anyhow::Result<Vec<ReceiveLine>> {
    let contracts = GovernanceContracts {
        transmitter: bounded(
            "CctpSweepReceiver.messageTransmitter()",
            CctpSweepReceiver::new(on.receiver, on.governance)
                .messageTransmitter()
                .call(),
        )
        .await?,
        fee_router: bounded(
            "CctpSweepReceiver.feeRouter()",
            CctpSweepReceiver::new(on.receiver, on.governance)
                .feeRouter()
                .call(),
        )
        .await?,
    };
    let mut lines = Vec::new();
    for sweep in sweeps {
        let account = sweep.pool.deployment.pool_account().to_string();
        let payment = decdn_client::provider::build_read_provider(&sweep.pool.rpc_url)?;
        let receipt = bounded(
            &format!("the receipt of sweep {:#x}", sweep.tx),
            payment.get_transaction_receipt(sweep.tx),
        )
        .await?
        .with_context(|| format!("sweep {:#x} has no receipt on {account}", sweep.tx))?;
        lines.extend(receive_one(sweep, &receipt, contracts, on).await?);
    }
    Ok(lines)
}

/// The governance-chain contracts the receiver names.
#[derive(Debug, Clone, Copy)]
pub(crate) struct GovernanceContracts {
    /// The receiver's `MessageTransmitterV2`.
    pub(crate) transmitter: Address,
    /// The `FeeRouter` the receiver deposits into.
    pub(crate) fee_router: Address,
}

/// The vote-weight bytes the `Deposited` logs of `receipt` credit to
/// `operator` in `fee_router`, saturating at `u64::MAX`.
pub(crate) fn credited_bytes(
    receipt: &TransactionReceipt,
    fee_router: Address,
    operator: Address,
) -> u64 {
    let total = receipt
        .logs()
        .iter()
        .filter(|log| log.address() == fee_router)
        .filter_map(|log| log.log_decode::<FeeRouter::Deposited>().ok())
        .map(|log| log.inner.data)
        .filter(|deposit| deposit.operator == operator)
        .fold(U256::ZERO, |sum, deposit| {
            sum.saturating_add(deposit.credit)
        });
    u64::try_from(total).unwrap_or(u64::MAX)
}

/// `operator`'s entry in a sweep's `shares`, micro-USDC, saturating at
/// `u64::MAX`.
fn operator_share(shares: Option<&[PaymentPool::SweepShare]>, operator: Address) -> Option<u64> {
    shares?
        .iter()
        .find(|share| share.operator == operator)
        .map(|share| u64::try_from(share.amount).unwrap_or(u64::MAX))
}

/// Whether the burn sender and source domain of `message` are a known pool of
/// the receiver, read once per pair into `known`.
///
/// # Errors
///
/// A message with no burn sender, or a failed read.
async fn known_pool_of<P: Provider + Clone>(
    on: &Receiving<'_, P>,
    contracts: &GovernanceContracts,
    known: &mut HashMap<(u32, Address), bool>,
    message: &[u8],
) -> anyhow::Result<bool> {
    let source = source_domain(message)
        .zip(message_sender(message))
        .context("the CCTP message has no burn sender")?;
    if let Some(&is_known) = known.get(&source) {
        return Ok(is_known);
    }
    let is_known = read_known_pool(on, contracts, source.0, source.1).await?;
    known.insert(source, is_known);
    Ok(is_known)
}

/// Read whether `FeeRouter` lists the burn sender `pool` on CCTP domain
/// `domain` as a known pool of the receiver, and warn when it does not: such a
/// sweep pays the fee recipient and earns no vote weight.
///
/// # Errors
///
/// A failed or timed-out read.
async fn read_known_pool<P: Provider + Clone>(
    on: &Receiving<'_, P>,
    contracts: &GovernanceContracts,
    domain: u32,
    pool: Address,
) -> anyhow::Result<bool> {
    let fee_router = contracts.fee_router;
    let is_known = bounded(
        "FeeRouter.isKnownPool",
        FeeRouter::new(fee_router, on.governance)
            .isKnownPool(on.receiver, domain, pool)
            .call(),
    )
    .await?;
    if !is_known {
        eprintln!(
            "warning: PaymentPool {pool:#x} on CCTP domain {domain} is not a known pool of receiver \
             {receiver:#x} in FeeRouter {fee_router:#x}: its sweeps pay the fee recipient and \
             earn no vote weight; governance lists it with setKnownPool({receiver:#x}, \
             {domain}, {pool:#x}, true)",
            receiver = on.receiver,
        );
    }
    Ok(is_known)
}

/// The operator's credit in a `receiveSweep` receipt. When the sweep's
/// `shares` carry the operator's entry from a known pool and the credit is 0,
/// say why it can be.
fn report_credit(
    receipt: &TransactionReceipt,
    contracts: &GovernanceContracts,
    operator: Address,
    shares: Option<&[PaymentPool::SweepShare]>,
    is_known: bool,
) -> u64 {
    let credit = credited_bytes(receipt, contracts.fee_router, operator);
    let ours = shares.is_some_and(|shares| shares.iter().any(|share| share.operator == operator));
    if credit == 0 && ours && is_known {
        eprintln!(
            "sweep received in {:#x}: FeeRouter credited no vote weight to {operator:#x}: it \
             does not participate in the arrival epoch, or its capacity room for the epoch is \
             full",
            receipt.transaction_hash
        );
    }
    credit
}

/// Complete the sweep `sweep`, whose payment-chain receipt is `receipt`:
/// one line per CCTP message of the transaction. `contracts` are the
/// receiver's transmitter and `FeeRouter`.
///
/// # Errors
///
/// The receipt carries no CCTP message, a failed read, an Iris answer that
/// does not decode, or a `receiveSweep` that fails for a reason other than an
/// already-used nonce.
pub(crate) async fn receive_one<P: Provider + Clone>(
    sweep: &SweepTx,
    receipt: &TransactionReceipt,
    contracts: GovernanceContracts,
    on: &Receiving<'_, P>,
) -> anyhow::Result<Vec<ReceiveLine>> {
    let account = sweep.pool.deployment.pool_account().to_string();
    let domain = message_sent(receipt)
        .and_then(|message| source_domain(&message))
        .with_context(|| {
            format!(
                "sweep {:#x} carries no CCTP MessageSent; is it a sweep of {account}?",
                sweep.tx
            )
        })?;
    let shares = message_sent(receipt).and_then(|message| sweep_shares(&message));
    let line = |outcome: &str, receive_tx: Option<String>| ReceiveLine {
        pool: account.clone(),
        sweep_tx: format!("{:#x}", sweep.tx),
        outcome: outcome.to_owned(),
        batch_operators: shares.as_ref().map(Vec::len),
        share_micro_usdc: operator_share(shares.as_deref(), on.operator),
        receive_tx,
        known_pool: None,
        credit_bytes: None,
    };
    let messages = match fetch_messages(on.client, on.iris, domain, sweep.tx, on.wait).await? {
        MessageStatus::Complete(messages) => messages,
        MessageStatus::Pending => {
            eprintln!(
                "sweep {:#x}: the attestation is still pending; re-run later",
                sweep.tx
            );
            return Ok(vec![line("pending", None)]);
        }
    };
    let used = |nonce: B256| async move {
        bounded(
            "MessageTransmitterV2.usedNonces",
            MessageTransmitterV2::new(contracts.transmitter, on.governance)
                .usedNonces(nonce)
                .call(),
        )
        .await
        .map(|used| used != U256::ZERO)
    };
    // Read before a dry run or send, once per burn sender and source domain:
    // whether the message can earn vote weight at all. Each message names its
    // own sender, so one transaction that sweeps two deployments is read twice.
    let mut known: HashMap<(u32, Address), bool> = HashMap::new();
    let mut lines = Vec::with_capacity(messages.len());
    for attested in messages {
        if destination_caller(&attested.message) != Some(on.receiver) {
            lines.push(line("not_for_receiver", None));
            continue;
        }
        let nonce = message_nonce(&attested.message).context("the CCTP message has no nonce")?;
        if used(nonce).await? {
            lines.push(line("already_received", None));
            continue;
        }
        let is_known = known_pool_of(on, &contracts, &mut known, &attested.message).await?;
        if on.dry_run {
            lines.push(ReceiveLine {
                known_pool: Some(is_known),
                ..line("dry_run", None)
            });
            continue;
        }
        let mut outcome = SendOutcome::NotSent;
        let sent = send_for_receipt(
            CctpSweepReceiver::new(on.receiver, on.governance)
                .receiveSweep(attested.message, attested.attestation),
            "CctpSweepReceiver.receiveSweep",
            Some("re-run `decdn node receive-sweeps`: a received sweep is skipped"),
            &mut outcome,
        )
        .await;
        match sent {
            Ok(receipt) => {
                let credit = report_credit(
                    &receipt,
                    &contracts,
                    on.operator,
                    shares.as_deref(),
                    is_known,
                );
                lines.push(ReceiveLine {
                    known_pool: Some(is_known),
                    credit_bytes: Some(credit),
                    ..line("received", Some(format!("{:#x}", receipt.transaction_hash)))
                });
            }
            // Another caller may have received it between the `usedNonces`
            // read and the send: receiving is permissionless.
            Err(_) if used(nonce).await.unwrap_or(false) => {
                lines.push(line("already_received", None));
            }
            Err(err) => {
                return Err(err.context(format!("receiving sweep {:#x} of {account}", sweep.tx)));
            }
        }
    }
    Ok(lines)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]
mod tests;
