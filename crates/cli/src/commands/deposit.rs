//! `decdn node deposit {fund, withdraw}` — the operator's TOKEN deposit in the
//! operator registry (ADR 042).
//!
//! The deposit pays a per-epoch burn of `effectiveMbps × rate`. An operator
//! participates in an epoch while its deposit covers that epoch, and joins
//! from the next epoch once registered with a deposit that covers one.
//!
//! - `fund` adds TOKEN to any operator's deposit. The signer pays, so a
//!   cold wallet can top up a hot operator with `--for`. The default amount is
//!   [`cli::DEFAULT_DEPOSIT_EPOCHS`] epochs of burn at the operator's
//!   effective capacity and the current rate, both read on chain.
//! - `withdraw` sends TOKEN from the signer's own deposit to `--to` (default:
//!   the operator). With no `--amount` it withdraws everything: the call
//!   carries `type(uint256).max`, which the contract reads as "all of it".
//!
//! - `rejoin` starts a new run from the next epoch for a registered operator
//!   whose run lapsed. It checks first that the signer is registered, holds no
//!   run, and holds a deposit that covers one epoch at the current rate.
//!
//! Each command prints the same `key=value` / `--json` report on success, on
//! failure and under `--dry-run`, so the hashes of any transaction that may
//! have landed always reach the operator.

use std::io;
use std::path::Path;

use alloy::primitives::{Address, B256, U256};
use alloy::providers::Provider;
use anyhow::Context;
use decdn_common::cli;
use decdn_incentive::Erc20;
use decdn_incentive::operator_registry::OperatorRegistry;

use crate::commands::chain_ctx;
use crate::commands::seat::{self, Seat, format_token};

/// Decimals of the deposit TOKEN: 1 TOKEN is `10^18` base units.
pub(crate) const TOKEN_DECIMALS: usize = 18;

/// Entry point for `decdn node deposit`.
pub async fn run(args: &cli::DepositArgs, global_config: Option<&Path>) -> anyhow::Result<()> {
    match &args.command {
        cli::DepositCommand::Fund(fund) => run_fund(fund, global_config).await,
        cli::DepositCommand::Withdraw(withdraw) => run_withdraw(withdraw, global_config).await,
        cli::DepositCommand::Rejoin(rejoin) => run_rejoin(rejoin, global_config).await,
    }
}

/// Parse a whole-TOKEN amount with up to [`TOKEN_DECIMALS`] decimals, such as
/// `150.5`, into base units. Rejects zero, signs, exponents, separators and
/// more than 18 decimals.
pub(crate) fn parse_token_amount(raw: &str) -> anyhow::Result<U256> {
    let s = raw.trim();
    let (whole, frac) = s.split_once('.').unwrap_or((s, ""));
    let digits = |part: &str| part.bytes().all(|b| b.is_ascii_digit());
    anyhow::ensure!(
        !(whole.is_empty() && frac.is_empty()) && digits(whole) && digits(frac),
        "`{raw}` is not a TOKEN amount: write whole TOKEN with up to {TOKEN_DECIMALS} \
         decimals, e.g. `150.5`"
    );
    anyhow::ensure!(
        frac.len() <= TOKEN_DECIMALS,
        "`{raw}` has {} decimals; TOKEN has {TOKEN_DECIMALS}",
        frac.len()
    );
    let ten = U256::from(10u64);
    let parse = |part: &str| {
        if part.is_empty() {
            Ok(U256::ZERO)
        } else {
            U256::from_str_radix(part, 10)
                .with_context(|| format!("`{raw}` is out of range for a TOKEN amount"))
        }
    };
    let whole_units = parse(whole)?
        .checked_mul(ten.pow(U256::from(TOKEN_DECIMALS)))
        .with_context(|| format!("`{raw}` is out of range for a TOKEN amount"))?;
    let frac_units = parse(frac)?
        .checked_mul(ten.pow(U256::from(TOKEN_DECIMALS - frac.len())))
        .with_context(|| format!("`{raw}` is out of range for a TOKEN amount"))?;
    let total = whole_units
        .checked_add(frac_units)
        .with_context(|| format!("`{raw}` is out of range for a TOKEN amount"))?;
    anyhow::ensure!(total > U256::ZERO, "the amount must be greater than zero");
    Ok(total)
}

/// `epochs × effective_mbps × rate`: the burn of `epochs` epochs at the
/// current rate, in base units. `None` on overflow.
pub(crate) fn epochs_burn(epochs: u64, effective_mbps: U256, rate: U256) -> Option<U256> {
    U256::from(epochs)
        .checked_mul(effective_mbps)?
        .checked_mul(rate)
}

/// What `fund` was asked to add.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FundAmount {
    /// This many epochs of burn at the effective capacity and current rate.
    Epochs(u64),
    /// Exactly this many base units.
    Exact(U256),
}

impl FundAmount {
    /// The request from the flags: `--amount` when given, else `--epochs`,
    /// else the default epoch count.
    fn from_args(args: &cli::DepositFundArgs) -> anyhow::Result<Self> {
        match (&args.amount, args.epochs) {
            (Some(raw), None) => Ok(Self::Exact(parse_token_amount(raw)?)),
            (None, epochs) => {
                let epochs = epochs.unwrap_or(cli::DEFAULT_DEPOSIT_EPOCHS);
                anyhow::ensure!(epochs > 0, "--epochs must be greater than zero");
                Ok(Self::Epochs(epochs))
            }
            // Clap's `conflicts_with` rejects this before `run`.
            (Some(_), Some(_)) => anyhow::bail!("pass either --epochs or --amount, not both"),
        }
    }

    /// The base units to fund, given the operator's effective capacity and
    /// the current rate.
    pub(crate) fn resolve(self, effective_mbps: U256, rate: U256) -> anyhow::Result<U256> {
        let amount = match self {
            Self::Exact(amount) => amount,
            Self::Epochs(epochs) => {
                epochs_burn(epochs, effective_mbps, rate).with_context(|| {
                    format!("{epochs} epochs × {effective_mbps} Mbps × {rate} overflows")
                })?
            }
        };
        anyhow::ensure!(
            amount > U256::ZERO,
            "the amount to fund is zero (effective capacity {effective_mbps} Mbps at rate \
             {rate} base units per Mbps); pass --amount"
        );
        Ok(amount)
    }

    /// The epoch count, when the amount came from one.
    const fn epochs(self) -> Option<u64> {
        match self {
            Self::Epochs(epochs) => Some(epochs),
            Self::Exact(_) => None,
        }
    }
}

/// The operator's deposit state, read from the registry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct DepositState {
    /// The deposit TOKEN.
    pub(crate) token: Address,
    /// The burn per Mbps for the current epoch, in base units.
    pub(crate) rate: U256,
    /// The capacity the operator pays for each epoch, in Mbps.
    pub(crate) effective_mbps: U256,
    /// The deposit after the charges due through the current epoch.
    pub(crate) deposit: U256,
}

/// Read [`DepositState`] for `operator`.
pub(crate) async fn read_state<P: Provider + Clone>(
    registry: &OperatorRegistry::OperatorRegistryInstance<P>,
    operator: Address,
) -> anyhow::Result<DepositState> {
    let ctx = || {
        format!(
            "failed to read deposit state from the registry at {}",
            registry.address()
        )
    };
    Ok(DepositState {
        token: registry.token().call().await.with_context(ctx)?,
        rate: registry.currentRate().call().await.with_context(ctx)?,
        effective_mbps: registry
            .effectiveMbps(operator)
            .call()
            .await
            .with_context(ctx)?,
        deposit: registry
            .projectedDeposit(operator)
            .call()
            .await
            .with_context(ctx)?,
    })
}

/// What `fund` intends to do, computed from chain state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct FundPlan {
    /// The operator whose deposit grows.
    pub(crate) operator: Address,
    /// The signer that pays.
    pub(crate) payer: Address,
    /// The operator registry.
    pub(crate) registry: Address,
    /// Base units to fund.
    pub(crate) amount: U256,
    /// Epochs of burn the amount buys, when it came from `--epochs`.
    pub(crate) epochs: Option<u64>,
    /// Chain state the amount was computed from.
    pub(crate) state: DepositState,
}

impl FundPlan {
    /// The projected deposit once the funding lands.
    pub(crate) const fn deposit_after(&self) -> U256 {
        self.state.deposit.saturating_add(self.amount)
    }
}

/// Transaction hashes from a non-dry `fund`; `None` for a step that was
/// skipped (allowance already sufficient) or is not recorded as applied.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct FundOutcome {
    pub(crate) approve: Option<B256>,
    pub(crate) fund: Option<B256>,
}

impl FundOutcome {
    /// Whether any transaction may have taken effect.
    pub(crate) const fn submitted(&self) -> bool {
        self.approve.is_some() || self.fund.is_some()
    }
}

async fn run_fund(args: &cli::DepositFundArgs, global_config: Option<&Path>) -> anyhow::Result<()> {
    let config_path = args.chain.common.config.as_deref().or(global_config);
    let file = chain_ctx::load_optional_config(config_path)?;
    let resolved = chain_ctx::resolve(&args.chain, &file)?;
    let registry_addr = resolved.operator_registry_address;
    let request = FundAmount::from_args(args)?;

    let signer = chain_ctx::load_operator_signer(&args.chain.common, &resolved.keystore).await?;
    let payer = signer.address();
    let operator = match &args.for_operator {
        Some(raw) => chain_ctx::parse_nonzero_address(raw, "--for")?,
        None => payer,
    };
    let provider =
        decdn_client::provider::build_provider(&resolved.rpc_url, resolved.chain_id, &signer)?;
    let registry = OperatorRegistry::new(registry_addr, &provider);

    let migrated = registry
        .migratedAway(operator)
        .call()
        .await
        .with_context(|| format!("failed to read migratedAway from {registry_addr}"))?;
    anyhow::ensure!(
        !migrated,
        "{operator:#x} migrated its registration to another address and takes no deposit"
    );
    let state = read_state(&registry, operator).await?;
    let plan = FundPlan {
        operator,
        payer,
        registry: registry_addr,
        amount: request.resolve(state.effective_mbps, state.rate)?,
        epochs: request.epochs(),
        state,
    };

    let json = args.chain.common.json;
    if args.chain.common.dry_run {
        let mut out = io::stdout().lock();
        write_fund_plan(&mut out, &plan, json, &FundOutcome::default(), true)
            .context("failed to write dry-run output")?;
        return Ok(());
    }

    let mut outcome = FundOutcome::default();
    let result = execute_fund(&registry, &provider, &plan, &mut outcome).await;

    let mut out = io::stdout().lock();
    let write_result = write_fund_plan(&mut out, &plan, json, &outcome, false);
    drop(out);
    // A failed stdout write (EPIPE under `| head`) must never displace the
    // chain error, which carries the resume guidance.
    if let Err(err) = &write_result {
        eprintln!("warning: failed to write the fund result to stdout: {err}");
    }
    result.with_context(|| fund_resume_hint(&outcome))?;
    write_result.context("failed to write result")?;
    Ok(())
}

/// Submit `approve` (when the payer's allowance is short of the amount) and
/// then `fund(operator, amount)`.
///
/// `outcome` is caller-owned so a partial sequence survives the error and the
/// caller reports what may have landed.
pub(crate) async fn execute_fund<P: Provider + Clone>(
    registry: &OperatorRegistry::OperatorRegistryInstance<P>,
    provider: P,
    plan: &FundPlan,
    outcome: &mut FundOutcome,
) -> anyhow::Result<()> {
    let token = Erc20::new(plan.state.token, provider);
    // Balance check before any send so a doomed run fails clean.
    let balance = token
        .balanceOf(plan.payer)
        .call()
        .await
        .with_context(|| format!("failed to read TOKEN balance from {}", plan.state.token))?;
    anyhow::ensure!(
        balance >= plan.amount,
        "insufficient TOKEN: funding needs {} base units, {:#x} holds {balance}",
        plan.amount,
        plan.payer,
    );
    let allowance = token
        .allowance(plan.payer, plan.registry)
        .call()
        .await
        .with_context(|| format!("failed to read TOKEN allowance from {}", plan.state.token))?;
    if allowance < plan.amount {
        chain_ctx::send(
            token.approve(plan.registry, plan.amount),
            "approve",
            None,
            &mut outcome.approve,
        )
        .await?;
    }
    chain_ctx::send(
        registry.fund(plan.operator, plan.amount),
        "fund",
        Some("an address that migrated away takes no deposit"),
        &mut outcome.fund,
    )
    .await?;
    Ok(())
}

/// Guidance attached to a failed [`execute_fund`], naming the latest step that
/// may have taken effect.
///
/// `Some` in [`FundOutcome`] means "may have taken effect": confirmed, or
/// broadcast with an unreadable receipt. A re-run while a `fund` is still
/// pending takes the next nonce and funds a second time, because `fund` adds
/// rather than tops up to a target.
pub(crate) fn fund_resume_hint(outcome: &FundOutcome) -> String {
    match (outcome.fund, outcome.approve) {
        (Some(tx), _) => format!(
            "fund tx {tx:#x} may have taken effect: it was submitted, and if the error below is \
             a receipt-fetch timeout rather than a revert its outcome is still unknown. Check \
             `projectedDeposit` and {tx:#x} before re-running. Do NOT re-run until {tx:#x} has \
             settled: `fund` adds to the deposit, so a re-run funds again."
        ),
        (None, Some(tx)) => format!(
            "approve tx {tx:#x} may have taken effect: it only grants an allowance, and no \
             TOKEN moves until `fund` lands. Do NOT re-run until {tx:#x} has settled. If the \
             cause below says a send's outcome is unknown, a `fund` may have been broadcast: \
             check this signer's pending and mined transactions and `projectedDeposit` first."
        ),
        (None, None) => "no transaction is recorded as having taken effect: either nothing \
             was broadcast (a pre-flight check or gas estimate rejected the call), or one was \
             broadcast and confirmed reverted. If the cause below says a send's outcome is \
             unknown, a `fund` may have been broadcast: check this signer's pending and mined \
             transactions and `projectedDeposit` before re-running, because a re-run funds \
             again."
            .to_string(),
    }
}

/// Write the fund plan and outcome as JSON or `key=value` lines. Pure so the
/// output shape is unit-testable without a chain. Base units are decimal
/// strings in JSON: 1e18-scaled values overflow a JSON number.
pub(crate) fn write_fund_plan(
    w: &mut impl io::Write,
    p: &FundPlan,
    json: bool,
    o: &FundOutcome,
    dry_run: bool,
) -> io::Result<()> {
    let submitted = o.submitted();
    if json {
        let value = serde_json::json!({
            "operator": format!("{:#x}", p.operator),
            "token": format!("{:#x}", p.state.token),
            "registry": format!("{:#x}", p.registry),
            "amount_base": p.amount.to_string(),
            "epochs": p.epochs,
            "rate_base": p.state.rate.to_string(),
            "effective_mbps": p.state.effective_mbps.to_string(),
            "deposit_before_base": p.state.deposit.to_string(),
            "deposit_after_base": p.deposit_after().to_string(),
            "approve_tx": tx_hex(o.approve),
            "fund_tx": tx_hex(o.fund),
            "submitted": submitted,
            "dry_run": dry_run,
        });
        return writeln!(w, "{value}");
    }
    writeln!(w, "operator={:#x}", p.operator)?;
    writeln!(w, "token={:#x}", p.state.token)?;
    writeln!(w, "registry={:#x}", p.registry)?;
    writeln!(w, "amount_base={}", p.amount)?;
    match p.epochs {
        Some(epochs) => writeln!(w, "epochs={epochs}")?,
        None => writeln!(w, "epochs=none")?,
    }
    writeln!(w, "rate_base={}", p.state.rate)?;
    writeln!(w, "effective_mbps={}", p.state.effective_mbps)?;
    writeln!(w, "deposit_before_base={}", p.state.deposit)?;
    writeln!(w, "deposit_after_base={}", p.deposit_after())?;
    write_tx_line(w, "approve_tx", o.approve)?;
    write_tx_line(w, "fund_tx", o.fund)?;
    writeln!(w, "submitted={submitted} dry_run={dry_run}")
}

/// What `withdraw` intends to do, computed from chain state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct WithdrawPlan {
    /// The operator withdrawing from its own deposit.
    pub(crate) operator: Address,
    /// The operator registry.
    pub(crate) registry: Address,
    /// Where the TOKEN goes.
    pub(crate) to: Address,
    /// The projected deposit before the withdrawal.
    pub(crate) deposit_before: U256,
    /// Base units withdrawn: the whole projected deposit when `all`.
    pub(crate) amount: U256,
    /// Withdraw everything (`type(uint256).max` on the wire).
    pub(crate) all: bool,
}

impl WithdrawPlan {
    /// Plan a withdrawal of `requested` (`None` = everything) from a projected
    /// deposit of `deposit_before`, refusing what the contract would revert.
    pub(crate) fn new(
        operator: Address,
        registry: Address,
        to: Address,
        deposit_before: U256,
        requested: Option<U256>,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            deposit_before > U256::ZERO,
            "{operator:#x} holds no deposit to withdraw"
        );
        let amount = requested.unwrap_or(deposit_before);
        anyhow::ensure!(
            amount <= deposit_before,
            "--amount {amount} base units exceeds the deposit ({deposit_before} base units)"
        );
        Ok(Self {
            operator,
            registry,
            to,
            deposit_before,
            amount,
            all: requested.is_none(),
        })
    }

    /// The value the `withdraw` call carries.
    pub(crate) const fn call_amount(&self) -> U256 {
        if self.all { U256::MAX } else { self.amount }
    }

    /// The projected deposit left after the withdrawal.
    pub(crate) const fn deposit_after(&self) -> U256 {
        self.deposit_before.saturating_sub(self.amount)
    }
}

async fn run_withdraw(
    args: &cli::DepositWithdrawArgs,
    global_config: Option<&Path>,
) -> anyhow::Result<()> {
    let config_path = args.chain.common.config.as_deref().or(global_config);
    let file = chain_ctx::load_optional_config(config_path)?;
    let resolved = chain_ctx::resolve(&args.chain, &file)?;
    let registry_addr = resolved.operator_registry_address;
    let requested = args.amount.as_deref().map(parse_token_amount).transpose()?;

    let signer = chain_ctx::load_operator_signer(&args.chain.common, &resolved.keystore).await?;
    let operator = signer.address();
    let to = match &args.to {
        Some(raw) => chain_ctx::parse_nonzero_address(raw, "--to")?,
        None => operator,
    };
    let provider =
        decdn_client::provider::build_provider(&resolved.rpc_url, resolved.chain_id, &signer)?;
    let registry = OperatorRegistry::new(registry_addr, &provider);

    let state = read_state(&registry, operator).await?;
    let plan = WithdrawPlan::new(operator, registry_addr, to, state.deposit, requested)?;
    let participating = registry
        .isActive(operator)
        .call()
        .await
        .with_context(|| format!("failed to read isActive from {registry_addr}"))?;
    if let Some(note) = lapse_note(&plan, participating, state.effective_mbps, state.rate) {
        eprintln!("{note}");
    }

    let json = args.chain.common.json;
    if args.chain.common.dry_run {
        let mut out = io::stdout().lock();
        write_withdraw_plan(&mut out, &plan, json, None, true)
            .context("failed to write dry-run output")?;
        return Ok(());
    }

    let mut tx = None;
    let result = chain_ctx::send(
        registry.withdraw(plan.call_amount(), plan.to),
        "withdraw",
        Some("the amount must not exceed the deposit after this epoch's charge"),
        &mut tx,
    )
    .await;

    let mut out = io::stdout().lock();
    let write_result = write_withdraw_plan(&mut out, &plan, json, tx, false);
    drop(out);
    if let Err(err) = &write_result {
        eprintln!("warning: failed to write the withdraw result to stdout: {err}");
    }
    result.with_context(|| withdraw_resume_hint(&plan, tx))?;
    write_result.context("failed to write result")?;
    Ok(())
}

/// A note for an operator that participates now and whose withdrawal leaves
/// less than one epoch of burn: it stops participating at the next epoch.
pub(crate) fn lapse_note(
    plan: &WithdrawPlan,
    participating: bool,
    effective_mbps: U256,
    rate: U256,
) -> Option<String> {
    let epoch_burn = effective_mbps.saturating_mul(rate);
    (participating && plan.deposit_after() < epoch_burn).then(|| {
        format!(
            "note: the deposit left ({} base units) is short of one epoch's burn ({epoch_burn} \
             base units), so this node stops participating at the next epoch. \
             `decdn node deposit fund` restores it.",
            plan.deposit_after()
        )
    })
}

/// Guidance attached to a failed `withdraw`.
fn withdraw_resume_hint(plan: &WithdrawPlan, tx: Option<B256>) -> String {
    match tx {
        Some(tx) => format!(
            "withdraw tx {tx:#x} may have taken effect: it was submitted, and if the error \
             below is a receipt-fetch timeout rather than a revert its outcome is still \
             unknown. Check `projectedDeposit` and {tx:#x} before re-running.{}",
            if plan.all {
                ""
            } else {
                " A re-run of the same --amount withdraws that amount again."
            }
        ),
        None => "no withdraw is recorded as having taken effect; if the cause below says a \
             send's outcome is unknown, check this signer's pending and mined transactions and \
             `projectedDeposit` before re-running"
            .to_string(),
    }
}

/// Write the withdraw plan and outcome as JSON or `key=value` lines. Pure so
/// the output shape is unit-testable without a chain.
pub(crate) fn write_withdraw_plan(
    w: &mut impl io::Write,
    p: &WithdrawPlan,
    json: bool,
    tx: Option<B256>,
    dry_run: bool,
) -> io::Result<()> {
    let submitted = tx.is_some();
    if json {
        let value = serde_json::json!({
            "operator": format!("{:#x}", p.operator),
            "registry": format!("{:#x}", p.registry),
            "to": format!("{:#x}", p.to),
            "amount_base": p.amount.to_string(),
            "all": p.all,
            "deposit_before_base": p.deposit_before.to_string(),
            "deposit_after_base": p.deposit_after().to_string(),
            "withdraw_tx": tx_hex(tx),
            "submitted": submitted,
            "dry_run": dry_run,
        });
        return writeln!(w, "{value}");
    }
    writeln!(w, "operator={:#x}", p.operator)?;
    writeln!(w, "registry={:#x}", p.registry)?;
    writeln!(w, "to={:#x}", p.to)?;
    writeln!(w, "amount_base={}", p.amount)?;
    writeln!(w, "all={}", p.all)?;
    writeln!(w, "deposit_before_base={}", p.deposit_before)?;
    writeln!(w, "deposit_after_base={}", p.deposit_after())?;
    write_tx_line(w, "withdraw_tx", tx)?;
    writeln!(w, "submitted={submitted} dry_run={dry_run}")
}

/// What `rejoin` intends to do, computed from chain state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct RejoinPlan {
    /// The operator registry.
    pub(crate) registry: Address,
    /// The signer's seat before the rejoin.
    pub(crate) seat: Seat,
}

impl RejoinPlan {
    /// Plan a rejoin of `seat`, refusing what the contract would revert:
    /// an unregistered operator, a run in progress or starting at the next
    /// epoch, and a deposit short of one epoch's burn.
    pub(crate) fn new(registry: Address, seat: Seat) -> anyhow::Result<Self> {
        let operator = seat.operator;
        anyhow::ensure!(
            seat.registered,
            "{operator:#x} holds no registered node, so it has no run to rejoin. Register it \
             with `decdn node register`; a deposit that covers one epoch then joins it."
        );
        anyhow::ensure!(
            seat.participating_since == 0,
            "{operator:#x} already holds a run from epoch {}, so there is nothing to rejoin. \
             `decdn node status` shows the seat.",
            seat.participating_since
        );
        anyhow::ensure!(
            seat.covers_one_epoch(),
            "the deposit ({} TOKEN) is short of one epoch's burn ({} TOKEN at {} Mbps). Top it \
             up with `decdn node deposit fund` first; a deposit that covers one epoch joins on \
             its own.",
            format_token(seat.deposit),
            format_token(seat.burn_per_epoch()),
            seat.effective_mbps,
        );
        Ok(Self { registry, seat })
    }
}

async fn run_rejoin(
    args: &cli::DepositRejoinArgs,
    global_config: Option<&Path>,
) -> anyhow::Result<()> {
    let config_path = args.chain.common.config.as_deref().or(global_config);
    let file = chain_ctx::load_optional_config(config_path)?;
    let resolved = chain_ctx::resolve(&args.chain, &file)?;
    let registry_addr = resolved.operator_registry_address;

    let signer = chain_ctx::load_operator_signer(&args.chain.common, &resolved.keystore).await?;
    let operator = signer.address();
    let provider =
        decdn_client::provider::build_provider(&resolved.rpc_url, resolved.chain_id, &signer)?;
    let registry = OperatorRegistry::new(registry_addr, &provider);

    let seat = seat::read(&registry, operator).await?;
    let plan = RejoinPlan::new(registry_addr, seat)?;

    let json = args.chain.common.json;
    if args.chain.common.dry_run {
        let mut out = io::stdout().lock();
        write_rejoin_plan(&mut out, &plan, json, None, true)
            .context("failed to write dry-run output")?;
        return Ok(());
    }

    let mut tx = None;
    let result = chain_ctx::send(
        registry.rejoin(),
        "rejoin",
        Some(
            "the operator must be registered, hold no run, and hold a deposit that covers one \
             epoch at the current rate",
        ),
        &mut tx,
    )
    .await;

    let mut out = io::stdout().lock();
    let write_result = write_rejoin_plan(&mut out, &plan, json, tx, false);
    drop(out);
    if let Err(err) = &write_result {
        eprintln!("warning: failed to write the rejoin result to stdout: {err}");
    }
    result.with_context(|| rejoin_resume_hint(tx))?;
    write_result.context("failed to write result")?;
    Ok(())
}

/// Guidance attached to a failed `rejoin`.
pub(crate) fn rejoin_resume_hint(tx: Option<B256>) -> String {
    match tx {
        Some(tx) => format!(
            "rejoin tx {tx:#x} may have taken effect: it was submitted, and if the error below \
             is a receipt-fetch timeout rather than a revert its outcome is still unknown. \
             `decdn node status` shows the seat; once {tx:#x} lands, a re-run refuses because \
             the run already exists."
        ),
        None => "no rejoin is recorded as having taken effect; if the cause below says a \
             send's outcome is unknown, check this signer's pending and mined transactions and \
             `decdn node status` before re-running"
            .to_string(),
    }
}

/// Write the rejoin plan and outcome as JSON or `key=value` lines. Pure so
/// the output shape is unit-testable without a chain. `effective=next_epoch`
/// states when the new run starts.
pub(crate) fn write_rejoin_plan(
    w: &mut impl io::Write,
    p: &RejoinPlan,
    json: bool,
    tx: Option<B256>,
    dry_run: bool,
) -> io::Result<()> {
    let submitted = tx.is_some();
    let s = &p.seat;
    if json {
        let value = serde_json::json!({
            "operator": format!("{:#x}", s.operator),
            "registry": format!("{:#x}", p.registry),
            "deposit_base": s.deposit.to_string(),
            "rate_base": s.rate.to_string(),
            "effective_mbps": s.effective_mbps.to_string(),
            "burn_per_epoch_base": s.burn_per_epoch().to_string(),
            "epochs_left": s.epochs_left(),
            "effective": "next_epoch",
            "rejoin_tx": tx_hex(tx),
            "submitted": submitted,
            "dry_run": dry_run,
        });
        return writeln!(w, "{value}");
    }
    writeln!(w, "operator={:#x}", s.operator)?;
    writeln!(w, "registry={:#x}", p.registry)?;
    writeln!(w, "deposit_base={}", s.deposit)?;
    writeln!(w, "rate_base={}", s.rate)?;
    writeln!(w, "effective_mbps={}", s.effective_mbps)?;
    writeln!(w, "burn_per_epoch_base={}", s.burn_per_epoch())?;
    match s.epochs_left() {
        Some(left) => writeln!(w, "epochs_left={left}")?,
        None => writeln!(w, "epochs_left=unbounded")?,
    }
    writeln!(w, "effective=next_epoch")?;
    write_tx_line(w, "rejoin_tx", tx)?;
    writeln!(w, "submitted={submitted} dry_run={dry_run}")
}

/// `0x`-prefixed hex for a recorded transaction hash.
pub(crate) fn tx_hex(tx: Option<B256>) -> Option<String> {
    tx.map(|h| format!("{h:#x}"))
}

/// One `<key>=<tx|skipped>` line. `skipped` means "no hash recorded": the step
/// was a no-op, or the run failed at or before it; the exit status says which.
pub(crate) fn write_tx_line(w: &mut impl io::Write, key: &str, tx: Option<B256>) -> io::Result<()> {
    match tx {
        Some(h) => writeln!(w, "{key}={h:#x}"),
        None => writeln!(w, "{key}=skipped"),
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]
mod tests;
