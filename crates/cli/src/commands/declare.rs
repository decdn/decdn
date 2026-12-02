//! `decdn node declare --mbps N` — declare serving capacity (ADR 042).
//!
//! `declareMbps(N)` sets the capacity the operator pays for:
//! `max(N, floor)` Mbps each epoch, where the floor is the `minDeclaredMbps`
//! in force when the operator's current run began. The new figure takes
//! effect from the next epoch; the current epoch is already paid. A run whose
//! capacity is already declared submits nothing, so a re-run converges.

use std::io;
use std::path::Path;

use alloy::primitives::{Address, B256, U256};
use alloy::providers::Provider;
use anyhow::Context;
use decdn_common::cli;
use decdn_incentive::operator_registry::OperatorRegistry;

use crate::commands::chain_ctx;
use crate::commands::deposit::{tx_hex, write_tx_line};

/// Entry point for `decdn node declare`.
pub async fn run(args: &cli::DeclareArgs, global_config: Option<&Path>) -> anyhow::Result<()> {
    let config_path = args.chain.common.config.as_deref().or(global_config);
    let file = chain_ctx::load_optional_config(config_path)?;
    let resolved = chain_ctx::resolve(&args.chain, &file)?;
    let registry_addr = resolved.operator_registry_address;

    let signer = chain_ctx::load_operator_signer(&args.chain.common, &resolved.keystore).await?;
    let operator = signer.address();
    let provider =
        decdn_client::provider::build_provider(&resolved.rpc_url, resolved.chain_id, &signer)?;
    let registry = OperatorRegistry::new(registry_addr, &provider);

    let plan = build_plan(&registry, operator, args.mbps).await?;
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
}

impl Plan {
    /// Whether `declareMbps` has to be sent.
    pub(crate) fn needs_declare(&self) -> bool {
        self.old_mbps != self.new_mbps
    }
}

/// Read the operator's declared capacity.
pub(crate) async fn build_plan<P: Provider + Clone>(
    registry: &OperatorRegistry::OperatorRegistryInstance<P>,
    operator: Address,
    mbps: u64,
) -> anyhow::Result<Plan> {
    let old_mbps = registry
        .declaredMbps(operator)
        .call()
        .await
        .with_context(|| format!("failed to read declaredMbps from {}", registry.address()))?;
    Ok(Plan {
        operator,
        registry: *registry.address(),
        old_mbps,
        new_mbps: U256::from(mbps),
    })
}

/// Send `declareMbps` when the capacity differs. `tx` is caller-owned so a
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
            Some("the registry may be paused, or the figure may be above its maximum"),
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
    writeln!(w, "effective=next_epoch")?;
    write_tx_line(w, "declare_tx", tx)?;
    writeln!(w, "submitted={submitted} dry_run={dry_run}")
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]
mod tests;
