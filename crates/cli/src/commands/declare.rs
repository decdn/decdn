//! `decdn node declare --mbps N` — declare serving capacity (ADR 042).
//!
//! `declareMbps(N)` sets the capacity the operator pays for:
//! `max(N, floor)` Mbps each epoch, where the floor is the `minDeclaredMbps`
//! in force when the operator's current run began. During a run the call
//! also lowers that floor to a lower live `minDeclaredMbps`, so after
//! governance cuts the minimum an unchanged figure under the old floor still
//! declares. The new figure takes effect from the next epoch; the current
//! epoch is already paid. During a run, a raise needs a deposit that covers
//! one epoch of the new capacity at the live rate, or the registry reverts
//! it; the command checks that first and refuses. An invocation with nothing
//! to change submits nothing, so a re-run converges.

use std::io;
use std::path::Path;

use alloy::primitives::{Address, B256, U256};
use alloy::providers::Provider;
use anyhow::Context;
use decdn_common::cli;
use decdn_incentive::operator_registry::OperatorRegistry;

use crate::commands::chain_ctx;
use crate::commands::deposit::{self, tx_hex, write_tx_line};
use crate::commands::seat::format_token;

/// Entry point for `decdn node declare`.
pub async fn run(args: &cli::DeclareArgs, global_config: Option<&Path>) -> anyhow::Result<()> {
    let (session, ()) = chain_ctx::operator_session(&args.chain, global_config, |_| Ok(())).await?;
    let operator = session.operator;
    let registry = session.operator_registry();

    let plan = build_plan(&registry, operator, args.mbps).await?;
    // A pause rejects any raise of the declared figure, run or not.
    if plan.new_mbps > plan.old_mbps
        && registry.paused().call().await.with_context(|| {
            format!(
                "failed to read paused from the registry at {}",
                registry.address()
            )
        })?
    {
        anyhow::bail!(
            "the registry is paused, and a pause rejects a raise of the declared capacity; \
             a cut or the same figure still goes through"
        );
    }
    if plan.raises_run() {
        let state = deposit::read_state(&registry, operator).await?;
        if let Some(err) = uncovered_raise(&plan, state.deposit, state.rate) {
            anyhow::bail!(err);
        }
    }
    let json = args.chain.common.json;
    if args.chain.common.dry_run {
        let mut out = io::stdout().lock();
        write_plan(&mut out, &plan, json, None, true).context("failed to write dry-run output")?;
        return Ok(());
    }

    let mut tx = None;
    let result = execute(&registry, &plan, &mut tx).await;
    let mut out = io::stdout().lock();
    let write_result = write_plan(&mut out, &plan, json, tx, false);
    drop(out);
    if let Err(err) = &write_result {
        eprintln!("warning: failed to write the declare result to stdout: {err}");
    }
    result?;
    write_result.context("failed to write result")?;
    Ok(())
}

/// What `declare` intends to do.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Plan {
    /// The declaring operator.
    pub(crate) operator: Address,
    /// The operator registry.
    pub(crate) registry: Address,
    /// The capacity declared before this command (Mbps).
    pub(crate) old_mbps: U256,
    /// The capacity to declare (Mbps).
    pub(crate) new_mbps: U256,
    /// The floor of the operator's live run (Mbps), or 0 when it has no run
    /// (never joined, or lapsed).
    pub(crate) run_floor: U256,
    /// The live `minDeclaredMbps`: the floor a join takes, and the floor a
    /// declaration lowers a run's floor to.
    pub(crate) min_declared: U256,
}

impl Plan {
    /// Whether a declaration lowers the run's floor to a lower live minimum
    /// and so lowers the capacity the operator pays for.
    pub(crate) fn floor_cut(&self) -> bool {
        self.min_declared < self.run_floor && self.new_mbps < self.run_floor
    }

    /// Whether `declareMbps` has to be sent: the figure changes, or the
    /// declaration takes a floor cut.
    pub(crate) fn needs_declare(&self) -> bool {
        self.old_mbps != self.new_mbps || self.floor_cut()
    }

    /// Whether the plan raises the capacity a live run pays for, which the
    /// registry accepts only when the deposit covers one epoch of it.
    pub(crate) fn raises_run(&self) -> bool {
        !self.run_floor.is_zero()
            && self.needs_declare()
            && self.effective_mbps() > self.old_mbps.max(self.run_floor)
    }

    /// The capacity the operator pays for once this plan runs: the
    /// contract's `max(declared, floor)`. With no run, the floor is the one a
    /// join takes. During a run, a sent declaration lowers the floor to a
    /// lower live minimum, and no declaration keeps it.
    pub(crate) fn effective_mbps(&self) -> U256 {
        let floor = if self.run_floor.is_zero() {
            self.min_declared
        } else if self.needs_declare() {
            self.run_floor.min(self.min_declared)
        } else {
            self.run_floor
        };
        self.new_mbps.max(floor)
    }
}

/// Read the operator's declared capacity, its run's floor and the live
/// minimum.
pub(crate) async fn build_plan<P: Provider + Clone>(
    registry: &OperatorRegistry::OperatorRegistryInstance<P>,
    operator: Address,
    mbps: u64,
) -> anyhow::Result<Plan> {
    let ctx = |what: &str| format!("failed to read {what} from {}", registry.address());
    let old_mbps = registry
        .declaredMbps(operator)
        .call()
        .await
        .with_context(|| ctx("declaredMbps"))?;
    // `floorMbps` keeps a lapsed run's floor until the operator settles, and
    // the settle inside `declareMbps` ends that run: only a live run's floor
    // counts.
    let since = registry
        .participatingSince(operator)
        .call()
        .await
        .with_context(|| ctx("participatingSince"))?;
    let run_floor = if since == 0 {
        U256::ZERO
    } else {
        registry
            .floorMbps(operator)
            .call()
            .await
            .with_context(|| ctx("floorMbps"))?
    };
    let min_declared = registry
        .minDeclaredMbps()
        .call()
        .await
        .with_context(|| ctx("minDeclaredMbps"))?;
    Ok(Plan {
        operator,
        registry: *registry.address(),
        old_mbps,
        new_mbps: U256::from(mbps),
        run_floor,
        min_declared,
    })
}

/// The refusal for a raise during a run that `deposit`, the deposit after
/// this epoch's charge, does not cover for one epoch at `rate`; `None` when
/// it does, or when the plan raises no run.
pub(crate) fn uncovered_raise(plan: &Plan, deposit: U256, rate: U256) -> Option<String> {
    let mbps = plan.effective_mbps();
    let burn = mbps.saturating_mul(rate);
    (plan.raises_run() && deposit < burn).then(|| {
        format!(
            "the deposit ({deposit} base units) does not cover one epoch at {mbps} Mbps \
             ({burn} base units), so the registry refuses this raise during a run. Top it up \
             with `decdn node deposit fund --amount {}` first, then declare again.",
            format_token(burn.saturating_sub(deposit))
        )
    })
}

/// Send `declareMbps` when the capacity differs or a floor cut is due. `tx` is caller-owned so a
/// hash survives an error.
pub(crate) async fn execute<P: Provider + Clone>(
    registry: &OperatorRegistry::OperatorRegistryInstance<P>,
    plan: &Plan,
    tx: &mut Option<B256>,
) -> anyhow::Result<()> {
    if plan.needs_declare() {
        chain_ctx::send(
            registry.declareMbps(plan.new_mbps),
            "declareMbps",
            Some(
                "the registry may be paused, the figure may be above its maximum, the address \
                 may have migrated its registration away, or, during a run, the deposit may not \
                 cover one epoch of the raised capacity (InsufficientDeposit)",
            ),
            tx,
        )
        .await?;
    }
    Ok(())
}

/// Write the plan and outcome as JSON or `key=value` lines. Pure so the
/// output shape is unit-testable without a chain. `effective=next_epoch`
/// states when a declaration takes effect.
pub(crate) fn write_plan(
    w: &mut impl io::Write,
    p: &Plan,
    json: bool,
    tx: Option<B256>,
    dry_run: bool,
) -> io::Result<()> {
    let submitted = tx.is_some();
    if json {
        let value = serde_json::json!({
            "operator": format!("{:#x}", p.operator),
            "registry": format!("{:#x}", p.registry),
            "old_mbps": p.old_mbps.to_string(),
            "new_mbps": p.new_mbps.to_string(),
            "needs_declare": p.needs_declare(),
            "floor_cut": p.floor_cut(),
            "effective_mbps": p.effective_mbps().to_string(),
            "effective": "next_epoch",
            "declare_tx": tx_hex(tx),
            "submitted": submitted,
            "dry_run": dry_run,
        });
        return writeln!(w, "{value}");
    }
    writeln!(w, "operator={:#x}", p.operator)?;
    writeln!(w, "registry={:#x}", p.registry)?;
    writeln!(w, "old_mbps={}", p.old_mbps)?;
    writeln!(w, "new_mbps={}", p.new_mbps)?;
    writeln!(w, "needs_declare={}", p.needs_declare())?;
    writeln!(w, "floor_cut={}", p.floor_cut())?;
    writeln!(w, "effective_mbps={}", p.effective_mbps())?;
    writeln!(w, "effective=next_epoch")?;
    write_tx_line(w, "declare_tx", tx)?;
    writeln!(w, "submitted={submitted} dry_run={dry_run}")
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]
mod tests;
