//! `decdn node poke ADDR...` — settle lapsed operators (ADR 042).
//!
//! A lapse is lazy: an operator whose deposit ran out stays in the network
//! capacity sum, which quorum reads, until something settles it.
//! `poke(address[])` settles the named operators. The command reads each
//! named operator and sends one `poke` for those whose run has lapsed but
//! is not yet settled, so a re-run with nothing to settle submits nothing.

use std::io;
use std::path::Path;

use alloy::primitives::{Address, B256, U256};
use alloy::providers::Provider;
use anyhow::Context;
use decdn_common::cli;
use decdn_incentive::operator_registry::OperatorRegistry;

use crate::commands::chain_ctx;
use crate::commands::deposit::{tx_hex, write_tx_line};

/// Entry point for `decdn node poke`.
pub async fn run(args: &cli::PokeArgs, global_config: Option<&Path>) -> anyhow::Result<()> {
    let (session, operators) = chain_ctx::operator_session(&args.chain, global_config, |_| {
        parse_operators(&args.operators)
    })
    .await?;
    let registry = session.operator_registry();

    let plan = build_plan(&registry, &operators).await?;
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
        eprintln!("warning: failed to write the poke result to stdout: {err}");
    }
    result?;
    write_result.context("failed to write result")?;
    Ok(())
}

/// Parse the named operators, dropping repeats and keeping first-seen order.
pub(crate) fn parse_operators(raw: &[String]) -> anyhow::Result<Vec<Address>> {
    let mut out: Vec<Address> = Vec::with_capacity(raw.len());
    for r in raw {
        let addr = chain_ctx::parse_nonzero_address(r, "ADDR")?;
        if !out.contains(&addr) {
            out.push(addr);
        }
    }
    Ok(out)
}

/// One named operator's run state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RunState {
    /// The run is live (or starts next epoch). `poke` would settle charges
    /// but change no capacity.
    Participating,
    /// The run has lapsed and is not yet settled: it still counts in the
    /// network capacity sum. `poke` ends it.
    Lapsed,
    /// No run: never joined, settled after a lapse, or left.
    NoRun,
}

impl RunState {
    /// Classify from `participatingSince` and `floorMbps`. The registry keeps
    /// a lapsed run's floor until the run is settled, and every run has a
    /// non-zero floor, so a zero `participatingSince` with a floor is a
    /// lapsed run that is not yet settled.
    pub(crate) fn classify(since: u64, floor: U256) -> Self {
        if since != 0 {
            Self::Participating
        } else if floor.is_zero() {
            Self::NoRun
        } else {
            Self::Lapsed
        }
    }

    const fn as_str(self) -> &'static str {
        match self {
            Self::Participating => "participating",
            Self::Lapsed => "lapsed",
            Self::NoRun => "no_run",
        }
    }
}

/// What `poke` intends to do.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Plan {
    /// The operator registry.
    pub(crate) registry: Address,
    /// Each named operator and its run state, in the order given.
    pub(crate) operators: Vec<(Address, RunState)>,
}

impl Plan {
    /// The named operators `poke` settles: the lapsed ones.
    pub(crate) fn to_poke(&self) -> Vec<Address> {
        self.operators
            .iter()
            .filter(|(_, s)| *s == RunState::Lapsed)
            .map(|(a, _)| *a)
            .collect()
    }
}

/// Read each named operator's run state.
pub(crate) async fn build_plan<P: Provider + Clone>(
    registry: &OperatorRegistry::OperatorRegistryInstance<P>,
    operators: &[Address],
) -> anyhow::Result<Plan> {
    let ctx = |what: &str, op: &Address| {
        format!("failed to read {what}({op:#x}) from {}", registry.address())
    };
    let mut states = Vec::with_capacity(operators.len());
    for op in operators {
        let since = registry
            .participatingSince(*op)
            .call()
            .await
            .with_context(|| ctx("participatingSince", op))?;
        let floor = registry
            .floorMbps(*op)
            .call()
            .await
            .with_context(|| ctx("floorMbps", op))?;
        states.push((*op, RunState::classify(since, floor)));
    }
    Ok(Plan {
        registry: *registry.address(),
        operators: states,
    })
}

/// Send one `poke` for the lapsed operators, if any. `tx` is caller-owned so
/// a hash survives an error.
pub(crate) async fn execute<P: Provider + Clone>(
    registry: &OperatorRegistry::OperatorRegistryInstance<P>,
    plan: &Plan,
    tx: &mut Option<B256>,
) -> anyhow::Result<()> {
    let targets = plan.to_poke();
    if targets.is_empty() {
        return Ok(());
    }
    chain_ctx::send(registry.poke(targets), "poke", None, tx).await?;
    Ok(())
}

/// Write the plan and outcome as JSON or `key=value` lines. Pure so the
/// output shape is unit-testable without a chain.
pub(crate) fn write_plan(
    w: &mut impl io::Write,
    p: &Plan,
    json: bool,
    tx: Option<B256>,
    dry_run: bool,
) -> io::Result<()> {
    let submitted = tx.is_some();
    let poked: Vec<String> = p.to_poke().iter().map(|a| format!("{a:#x}")).collect();
    if json {
        let operators: Vec<_> = p
            .operators
            .iter()
            .map(|(a, s)| serde_json::json!({ "operator": format!("{a:#x}"), "state": s.as_str() }))
            .collect();
        let value = serde_json::json!({
            "registry": format!("{:#x}", p.registry),
            "operators": operators,
            "poke": poked,
            "poke_tx": tx_hex(tx),
            "submitted": submitted,
            "dry_run": dry_run,
        });
        return writeln!(w, "{value}");
    }
    writeln!(w, "registry={:#x}", p.registry)?;
    for (a, s) in &p.operators {
        writeln!(w, "operator={a:#x} state={}", s.as_str())?;
    }
    writeln!(w, "poke={}", poked.len())?;
    write_tx_line(w, "poke_tx", tx)?;
    writeln!(w, "submitted={submitted} dry_run={dry_run}")
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]
mod tests;
