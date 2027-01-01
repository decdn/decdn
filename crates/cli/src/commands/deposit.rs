//! `decdn node deposit {fund, withdraw}` — the operator's TOKEN deposit in the
//! operator registry (ADR 042).
//!
//! The deposit pays a per-epoch burn of `effectiveMbps × rate`. An operator
//! participates in an epoch while its deposit covers that epoch, and joins
//! from the next epoch once registered with a deposit that covers one.
//!
//! - `fund` adds TOKEN to any operator's deposit. The signer pays, so a
//!   cold wallet can top up a hot operator with `--for`. Only the operator's
//!   own fund starts a run: a top-up from another wallet only adds to the
//!   deposit, and a registered operator with no run then starts one with
//!   `rejoin` from its own key. A top-up from another wallet must pay at
//!   least one epoch, or the registry reverts it, so the command refuses a
//!   smaller one before any send. `--for` takes an explicit `--amount`:
//!   the payer names what it pays. For the signer's own deposit the default amount is
//!   [`cli::DEFAULT_DEPOSIT_EPOCHS`] epochs of burn at its effective capacity
//!   and the live rate (`k × totalSupply / 1e18`), the rate the next epoch and
//!   a join are priced at. After the send it reads
//!   the operator's run back, so the signer learns why a registered operator
//!   has no run and what starts one.
//! - `withdraw` sends TOKEN from the signer's own deposit to `--to` (default:
//!   the operator). With no `--amount` it withdraws everything: the call
//!   carries `type(uint256).max`, which the contract reads as "all of it".
//!
//! - `rejoin` starts a new run from the next epoch for a registered operator
//!   with no run: one whose run lapsed, one whose withdrawal ended a run
//!   before it started, or one whose deposit came from another wallet. It
//!   checks first that the signer is registered, holds no run, and holds a
//!   deposit that covers one epoch at the current rate.
//!
//! Each command prints the same `key=value` / `--json` report on success, on
//! failure and under `--dry-run`, so the hashes of any transaction that may
//! have landed always reach the operator.

use std::io;
use std::num::NonZeroU64;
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

/// `epochs × effective_mbps × rate`: the burn of `epochs` epochs at `rate`,
/// in base units. `None` on overflow.
pub(crate) fn epochs_burn(epochs: u64, effective_mbps: U256, rate: U256) -> Option<U256> {
    U256::from(epochs)
        .checked_mul(effective_mbps)?
        .checked_mul(rate)
}

/// What `fund` was asked to add.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FundAmount {
    /// This many epochs of burn at the effective capacity and live rate.
    Epochs(u64),
    /// Exactly this many base units.
    Exact(U256),
}

impl FundAmount {
    /// The request from the flags: `--amount` when given, else `--epochs`,
    /// else the default epoch count.
    fn from_args(args: &cli::DepositFundArgs) -> anyhow::Result<Self> {
        Self::from_flags(args.amount.as_deref(), args.epochs)
    }

    /// [`Self::from_args`] over the two flag values.
    pub(crate) fn from_flags(
        amount: Option<&str>,
        epochs: Option<NonZeroU64>,
    ) -> anyhow::Result<Self> {
        match (amount, epochs) {
            (Some(raw), None) => Ok(Self::Exact(parse_token_amount(raw)?)),
            (None, epochs) => Ok(Self::Epochs(
                epochs.map_or(cli::DEFAULT_DEPOSIT_EPOCHS, NonZeroU64::get),
            )),
            // Clap's `conflicts_with` rejects this before `run`.
            (Some(_), Some(_)) => anyhow::bail!("pass either --epochs or --amount, not both"),
        }
    }

    /// The base units to fund, given the operator's effective capacity and
    /// the live rate.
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
    /// The live burn per Mbps, `k × totalSupply / 1e18`, in base units: the
    /// rate the next epoch is appended at and a join is checked against,
    /// unless `k` or the supply moves first. The current epoch is already
    /// charged at its own stored rate.
    pub(crate) rate: U256,
    /// The capacity the operator pays for each epoch, in Mbps: its live
    /// run's, or the one a join would take when it has no live run.
    pub(crate) effective_mbps: U256,
    /// The deposit after the charges due through the current epoch.
    pub(crate) deposit: U256,
    /// The first epoch of the operator's live run (`participatingSince`), or
    /// 0 with no live run (never joined, lapsed, or left).
    pub(crate) since: u64,
    /// The operator holds a registration, so a deposit that covers one epoch
    /// joins it.
    pub(crate) registered: bool,
}

impl DepositState {
    /// The burn of one epoch at the effective capacity and the live rate.
    pub(crate) const fn epoch_burn(&self) -> U256 {
        self.effective_mbps.saturating_mul(self.rate)
    }
}

/// `k × total_supply / 1e18`, the registry's `_rate()`. `None` on overflow.
pub(crate) fn live_rate(k: U256, total_supply: U256) -> Option<U256> {
    k.checked_mul(total_supply)?
        .checked_div(U256::from(10u64).pow(U256::from(TOKEN_DECIMALS)))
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
    let token = registry.token().call().await.with_context(ctx)?;
    let k = registry.k().call().await.with_context(ctx)?;
    let total_supply = Erc20::new(token, registry.provider())
        .totalSupply()
        .call()
        .await
        .with_context(|| format!("failed to read totalSupply from {token}"))?;
    let rate = live_rate(k, total_supply)
        .with_context(|| format!("k {k} × totalSupply {total_supply} overflows"))?;
    let since = registry
        .participatingSince(operator)
        .call()
        .await
        .with_context(ctx)?;
    // `effectiveMbps` reads a lapsed run's floor until the operator settles,
    // and the settle inside `fund` or `declareMbps` ends that run: with no
    // live run, the capacity is the one a join takes.
    let effective_mbps = if since == 0 {
        let declared = registry
            .declaredMbps(operator)
            .call()
            .await
            .with_context(ctx)?;
        let min_declared = registry.minDeclaredMbps().call().await.with_context(ctx)?;
        declared.max(min_declared)
    } else {
        registry
            .effectiveMbps(operator)
            .call()
            .await
            .with_context(ctx)?
    };
    Ok(DepositState {
        token,
        rate,
        effective_mbps,
        deposit: registry
            .projectedDeposit(operator)
            .call()
            .await
            .with_context(ctx)?,
        since,
        registered: registry
            .isRegistered(operator)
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
    /// The `approve` transaction, when one was sent.
    pub(crate) approve: Option<B256>,
    /// The `fund` transaction, when one was sent.
    pub(crate) fund: Option<B256>,
    /// `participatingSince` read back after a landed `fund` (0: no live
    /// run); `None` when nothing landed or the read failed.
    pub(crate) since_after: Option<u64>,
}

impl FundOutcome {
    /// Whether any transaction may have taken effect.
    pub(crate) const fn submitted(&self) -> bool {
        self.approve.is_some() || self.fund.is_some()
    }
}

async fn run_fund(args: &cli::DepositFundArgs, global_config: Option<&Path>) -> anyhow::Result<()> {
    let (session, (request, for_operator)) =
        chain_ctx::operator_session(&args.chain, global_config, |_| {
            let request = FundAmount::from_args(args)?;
            let for_operator = args
                .for_operator
                .as_deref()
                .map(|raw| chain_ctx::parse_nonzero_address(raw, "--for"))
                .transpose()?;
            Ok((request, for_operator))
        })
        .await?;
    let (payer, registry_addr) = (session.operator, session.resolved.operator_registry_address);
    let operator = for_operator.unwrap_or(payer);
    let registry = session.operator_registry();

    let migrated = registry
        .migratedTo(operator)
        .call()
        .await
        .with_context(|| format!("failed to read migratedTo from {registry_addr}"))?
        != Address::ZERO;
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
    if let Some(note) = unregistered_target_note(&plan) {
        eprintln!("{note}");
    }

    let json = args.chain.common.json;
    if args.chain.common.dry_run {
        // The same checks the live run makes, so a dry run that passes is one
        // the live run does not refuse for the amount or for funds.
        let checked = check_fund(&session.provider, &plan).await;
        let mut out = io::stdout().lock();
        let written = write_fund_plan(&mut out, &plan, json, &FundOutcome::default(), true);
        drop(out);
        // A refusal outranks a failed stdout write (EPIPE under `| head`).
        checked?;
        return written.context("failed to write dry-run output");
    }

    let mut outcome = FundOutcome::default();
    let result = execute_fund(&registry, &session.provider, &plan, &mut outcome).await;
    if result.is_ok() {
        // A read failure keeps the outcome unknown: the transaction landed,
        // and its receipt still prints.
        match registry.participatingSince(operator).call().await {
            Ok(since) => outcome.since_after = Some(since),
            Err(err) => eprintln!(
                "warning: fund landed, but participatingSince could not be read back: {err}"
            ),
        }
        if let Some(note) = no_join_note(&plan, &outcome) {
            eprintln!("{note}");
        }
    }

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

/// A note for `--for` naming an address with no registration: only that
/// address can ever withdraw the deposit, so a mistyped address strands the
/// payer's TOKEN.
pub(crate) fn unregistered_target_note(plan: &FundPlan) -> Option<String> {
    (plan.operator != plan.payer && !plan.state.registered).then(|| {
        format!(
            "note: {:#x} holds no registration, and only it can withdraw this deposit. Check \
             the --for address; `--dry-run` sends nothing.",
            plan.operator
        )
    })
}

/// A note for a registered operator that a landed `fund` left with no live
/// run. A fund from another wallet never starts a run, so that note points at
/// `decdn node deposit rejoin` from the operator's key. A self-fund starts a
/// run unless the deposit is short of one epoch at the rate the join was
/// checked against, so that note asks for more TOKEN.
pub(crate) fn no_join_note(plan: &FundPlan, outcome: &FundOutcome) -> Option<String> {
    if !plan.state.registered || outcome.since_after != Some(0) {
        return None;
    }
    if plan.payer != plan.operator {
        return Some(format!(
            "note: {:#x} has no live run, and a fund from another wallet never starts one. \
             With the operator's key, run `decdn node deposit rejoin` to participate from the \
             next epoch (the deposit must cover one epoch's burn at the live rate, about {} \
             base units).",
            plan.operator,
            plan.state.epoch_burn(),
        ));
    }
    Some(format!(
        "note: {:#x} has no live run: its deposit does not cover one epoch's burn at the live \
         rate (about {} base units), so it does not participate. Fund more with `decdn node \
         deposit fund`.",
        plan.operator,
        plan.state.epoch_burn(),
    ))
}

/// Refuse a top-up of another operator's deposit that pays less than one
/// epoch, which the registry reverts with `TopUpBelowOneEpoch`.
fn check_top_up_minimum(plan: &FundPlan) -> anyhow::Result<()> {
    let minimum = plan.state.epoch_burn();
    anyhow::ensure!(
        plan.payer == plan.operator || plan.amount >= minimum,
        "{} TOKEN is too small a top-up: a fund from another wallet must pay at least one epoch \
         of {:#x}'s burn, {} Mbps at {} TOKEN per Mbps. Pass `--amount {}` or more, or fund from \
         the operator's own key, which has no minimum",
        format_token(plan.amount),
        plan.operator,
        plan.state.effective_mbps,
        format_token(plan.state.rate),
        format_token(minimum),
    );
    Ok(())
}

/// What a reverted `fund` most likely means: the pre-flight checks passed, so
/// the chain changed after they read it.
fn fund_revert_hint(plan: &FundPlan) -> &'static str {
    if plan.payer == plan.operator {
        "an address that migrated away takes no deposit"
    } else {
        "an address that migrated away takes no deposit, and a top-up from another wallet must \
         pay at least one epoch at the live rate, else the registry reverts `TopUpBelowOneEpoch`"
    }
}

/// The checks a live run makes before any send, and a dry run makes too: the
/// registry takes the amount, and the payer holds it.
async fn check_fund<P: Provider>(provider: P, plan: &FundPlan) -> anyhow::Result<()> {
    check_top_up_minimum(plan)?;
    check_balance(provider, plan).await
}

/// Refuse a payer whose TOKEN balance is short of the amount.
async fn check_balance<P: Provider>(provider: P, plan: &FundPlan) -> anyhow::Result<()> {
    let balance = Erc20::new(plan.state.token, provider)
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
    // Checked before any send so a doomed run fails clean.
    check_fund(provider.clone(), plan).await?;
    let token = Erc20::new(plan.state.token, provider);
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
        Some(fund_revert_hint(plan)),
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
            "participating_since": o.since_after.unwrap_or(p.state.since),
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
    writeln!(
        w,
        "participating_since={}",
        o.since_after.unwrap_or(p.state.since)
    )?;
    write_tx_line(w, "approve_tx", o.approve)?;
    write_tx_line(w, "fund_tx", o.fund)?;
    writeln!(w, "submitted={submitted} dry_run={dry_run}")
}

/// What `withdraw` was asked to take.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum WithdrawAmount {
    /// Everything: `type(uint256).max` on the wire, which the contract reads
    /// as the deposit left after its own settle.
    All,
    /// Exactly this many base units.
    Exact(U256),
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
    /// What the withdrawal takes.
    pub(crate) request: WithdrawAmount,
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
        let request = match requested {
            None => WithdrawAmount::All,
            Some(amount) => {
                anyhow::ensure!(
                    amount <= deposit_before,
                    "--amount {amount} base units exceeds the deposit ({deposit_before} base \
                     units)"
                );
                WithdrawAmount::Exact(amount)
            }
        };
        Ok(Self {
            operator,
            registry,
            to,
            deposit_before,
            request,
        })
    }

    /// Whether the withdrawal takes everything.
    pub(crate) const fn all(&self) -> bool {
        matches!(self.request, WithdrawAmount::All)
    }

    /// Base units withdrawn: the whole projected deposit for
    /// [`WithdrawAmount::All`]. An epoch boundary between this read and the
    /// send makes the contract take the deposit left after that epoch's
    /// charge instead.
    pub(crate) const fn amount(&self) -> U256 {
        match self.request {
            WithdrawAmount::All => self.deposit_before,
            WithdrawAmount::Exact(amount) => amount,
        }
    }

    /// The value the `withdraw` call carries.
    pub(crate) const fn call_amount(&self) -> U256 {
        match self.request {
            WithdrawAmount::All => U256::MAX,
            WithdrawAmount::Exact(amount) => amount,
        }
    }

    /// The projected deposit left after the withdrawal.
    pub(crate) const fn deposit_after(&self) -> U256 {
        self.deposit_before.saturating_sub(self.amount())
    }
}

async fn run_withdraw(
    args: &cli::DepositWithdrawArgs,
    global_config: Option<&Path>,
) -> anyhow::Result<()> {
    let (session, (requested, to)) =
        chain_ctx::operator_session(&args.chain, global_config, |_| {
            let requested = args.amount.as_deref().map(parse_token_amount).transpose()?;
            let to = args
                .to
                .as_deref()
                .map(|raw| chain_ctx::parse_nonzero_address(raw, "--to"))
                .transpose()?;
            Ok((requested, to))
        })
        .await?;
    let (operator, registry_addr) = (session.operator, session.resolved.operator_registry_address);
    let to = to.unwrap_or(operator);
    let registry = session.operator_registry();

    let state = read_state(&registry, operator).await?;
    let plan = WithdrawPlan::new(operator, registry_addr, to, state.deposit, requested)?;
    if leaves_run_short(&plan, state.since, state.epoch_burn()) {
        // The answer only words the note, so a failed read never stops the
        // withdrawal.
        let started = registry.isActive(operator).call().await.ok();
        eprintln!("{}", short_deposit_note(&plan, started, state.epoch_burn()));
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

/// Whether the withdrawal leaves an operator with a live run (`since` is its
/// `participatingSince`) less than `epoch_burn`, one epoch's burn at the live
/// rate.
pub(crate) fn leaves_run_short(plan: &WithdrawPlan, since: u64, epoch_burn: U256) -> bool {
    since != 0 && plan.deposit_after() < epoch_burn
}

/// The note for a withdrawal that [`leaves_run_short`]. `started` is the
/// operator's `isActive`, or `None` when it could not be read. The withdrawal
/// ends the run in the same call either way: a started run lapses, and one
/// that has not started never begins.
pub(crate) fn short_deposit_note(
    plan: &WithdrawPlan,
    started: Option<bool>,
    epoch_burn: U256,
) -> String {
    let outcome = match started {
        Some(true) => {
            "so the withdrawal ends the run now: it lapses, its weight ends at once, and its \
             capacity leaves the network total from the next epoch."
        }
        Some(false) => "so the withdrawal ends the run that was due to start at the next epoch.",
        None => {
            "so the withdrawal ends the run now. Whether the run has started could not be read."
        }
    };
    format!(
        "note: the deposit left ({} base units) is short of one epoch's burn ({epoch_burn} base \
         units), {outcome} Once the deposit covers an epoch again, a \
         `decdn node deposit fund` from this key or `decdn node deposit rejoin` starts a new one.",
        plan.deposit_after()
    )
}

/// Guidance attached to a failed `withdraw`.
fn withdraw_resume_hint(plan: &WithdrawPlan, tx: Option<B256>) -> String {
    match tx {
        Some(tx) => format!(
            "withdraw tx {tx:#x} may have taken effect: it was submitted, and if the error \
             below is a receipt-fetch timeout rather than a revert its outcome is still \
             unknown. Check `projectedDeposit` and {tx:#x} before re-running.{}",
            if plan.all() {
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
            "amount_base": p.amount().to_string(),
            "all": p.all(),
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
    writeln!(w, "amount_base={}", p.amount())?;
    writeln!(w, "all={}", p.all())?;
    writeln!(w, "deposit_before_base={}", p.deposit_before)?;
    writeln!(w, "deposit_after_base={}", p.deposit_after())?;
    write_tx_line(w, "withdraw_tx", tx)?;
    writeln!(w, "submitted={submitted} dry_run={dry_run}")
}

/// What `rejoin` intends to do, computed from chain state.
#[derive(Clone, Debug, PartialEq, Eq)]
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
             up with `decdn node deposit fund` from this key first, which joins once the \
             deposit covers one epoch.",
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
    let (session, ()) = chain_ctx::operator_session(&args.chain, global_config, |_| Ok(())).await?;
    let (operator, registry_addr) = (session.operator, session.resolved.operator_registry_address);
    let registry = session.operator_registry();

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
