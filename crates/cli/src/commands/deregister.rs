//! `decdn node deregister` — leave the registry (ADR 003 § Node Registry).
//!
//! The reverse of `decdn node register`. `deregisterNode()` ends the
//! operator's run and removes the node from the registered set. The deposit
//! stays in the registry, withdrawable, so a full exit is
//!
//! ```text
//! decdn node deregister  ->  decdn node deposit withdraw
//! ```
//!
//! The call also bumps `registrationNonce[nodeId]`, which invalidates any
//! registration signature already signed against the old nonce. Re-entry is a
//! fresh `decdn node register`; a deposit that covers one epoch joins again
//! from the next epoch.
//!
//! The pre-flight read is registry membership (`getNodeByAddress`), the flag
//! `deregisterNode` gates on, so an operator that is not registered hears so
//! up front instead of a bare `NodeNotActive` revert. After the transaction
//! the command reads the projected deposit back and names the withdrawal.

use std::io;
use std::path::Path;

use alloy::primitives::{Address, B256, U256};
use anyhow::Context;
use decdn_common::cli;
use decdn_incentive::operator_registry::OperatorRegistry;

use crate::commands::chain_ctx;
use crate::commands::deposit::tx_hex;
use crate::commands::rotate_key::confirm_or_bail;

/// Entry point for `decdn node deregister`.
pub async fn run(args: &cli::DeregisterArgs, global_config: Option<&Path>) -> anyhow::Result<()> {
    let (session, ()) = chain_ctx::operator_session(&args.chain, global_config, |_| Ok(())).await?;
    let (operator, registry_addr) = (session.operator, session.resolved.operator_registry_address);
    let registry = session.operator_registry();

    let mut plan = build_plan(&registry, operator, registry_addr).await?;

    let json = args.chain.common.json;
    if args.chain.common.dry_run {
        let mut out = io::stdout().lock();
        write_plan(&mut out, &plan, json, None, true).context("failed to write dry-run output")?;
        drop(out);
        // The same gate the live run applies, so a dry run that passes is one
        // the live run does not refuse.
        return ensure_registered(&plan);
    }

    ensure_registered(&plan)?;
    confirm_or_bail(|w| write_disclosure(w, &plan), "deregistration", args.yes)?;

    // Caller-owned slot (#1355): from the send onward the transaction is
    // broadcast and may take effect, so an unreadable receipt must still print
    // the hash rather than read as "nothing happened".
    let mut tx = None;
    let result = chain_ctx::send(
        registry.deregisterNode(),
        "deregisterNode",
        Some("the node must be registered: a second deregistration reverts NodeNotActive"),
        &mut tx,
    )
    .await;

    if result.is_ok() {
        // The deposit after the run ends. A failed read keeps the pre-flight
        // figure: the transaction landed, and its receipt still prints.
        match registry.projectedDeposit(operator).call().await {
            Ok(deposit) => plan.deposit_after = Some(deposit),
            Err(err) => eprintln!(
                "warning: failed to read the deposit back after deregistering ({err}); \
                 deposit_after_base is unknown"
            ),
        }
    }

    let mut out = io::stdout().lock();
    let write_result = write_plan(&mut out, &plan, json, tx, false);
    drop(out);
    // A failed stdout write (EPIPE under `| head`) must never displace the
    // chain error or lose the hash of a transaction that may have landed.
    if let Err(err) = &write_result {
        eprintln!("warning: failed to write the deregister result to stdout: {err}");
        if let Some(h) = tx {
            eprintln!("deregister_tx={h:#x}");
        }
    }
    result?;
    write_result.context("failed to write result")?;
    if let Some(hint) = withdraw_hint(&plan) {
        eprintln!("{hint}");
    }
    Ok(())
}

/// What `deregisterNode` will do, read from the chain before anything is sent.
/// Owned so [`write_plan`] and [`confirm_or_bail`] are testable without one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Plan {
    /// The operator registry.
    pub(crate) registry: Address,
    /// Whether the node is in the registered set: the gate `deregisterNode`
    /// enforces.
    pub(crate) registered: bool,
    /// Whether the address migrated its registration away: it can never
    /// register again.
    pub(crate) migrated: bool,
    /// The operator's declared capacity (Mbps). It stays recorded.
    pub(crate) declared_mbps: u64,
    /// The projected deposit before the transaction, in base units.
    pub(crate) deposit_before: U256,
    /// The projected deposit read back after the transaction lands; `None`
    /// before a send, or when the read-back failed.
    pub(crate) deposit_after: Option<U256>,
}

/// Read the operator's registry state.
async fn build_plan<P: alloy::providers::Provider + Clone>(
    registry: &OperatorRegistry::OperatorRegistryInstance<P>,
    operator: Address,
    registry_addr: Address,
) -> anyhow::Result<Plan> {
    let ctx = |what: &str| format!("failed to read {what} from the registry at {registry_addr}");

    let info = registry
        .getNodeByAddress(operator)
        .call()
        .await
        .with_context(|| ctx("getNodeByAddress"))?;
    let declared = registry
        .declaredMbps(operator)
        .call()
        .await
        .with_context(|| ctx("declaredMbps"))?;
    let deposit = registry
        .projectedDeposit(operator)
        .call()
        .await
        .with_context(|| ctx("projectedDeposit"))?;
    let migrated = registry
        .migratedTo(operator)
        .call()
        .await
        .with_context(|| ctx("migratedTo"))?
        != Address::ZERO;

    Ok(Plan {
        registry: registry_addr,
        registered: info.active,
        migrated,
        // The contract stores the declaration as a `uint32`, so it fits.
        declared_mbps: declared.saturating_to(),
        deposit_before: deposit,
        deposit_after: None,
    })
}

/// Refuse a run that the contract would revert, naming the exits. Split from
/// `run` so both branches are testable without a chain.
fn ensure_registered(plan: &Plan) -> anyhow::Result<()> {
    if plan.registered {
        return Ok(());
    }
    if plan.migrated {
        anyhow::bail!(
            "this address migrated its registration to another address and can never register \
             again; run `decdn node deregister` from the address it migrated to"
        );
    }
    anyhow::bail!(
        "this operator is not registered: either it never registered, or it is already \
         deregistered. `decdn node register` re-enters; `decdn node deposit withdraw` takes \
         out the deposit."
    )
}

/// The consequence disclosure, pure so its wording is pinned by a test.
pub(crate) fn write_disclosure(w: &mut dyn io::Write, plan: &Plan) -> io::Result<()> {
    writeln!(
        w,
        "About to deregister this node. Its run ends now, and it stops being selected for \
         delivery."
    )?;
    writeln!(
        w,
        "The deposit of {} base units stays in the registry and is withdrawable: follow with \
         `decdn node deposit withdraw`.",
        plan.deposit_before,
    )?;
    writeln!(
        w,
        "Re-entry is a fresh `decdn node register`: this bumps the registration nonce, \
         invalidating any registration signature already produced."
    )
}

/// The post-deregistration pointer to the withdrawal, or `None` when no
/// deposit is left to withdraw. It names the read-back deposit, else the
/// figure from before the transaction.
pub(crate) fn withdraw_hint(plan: &Plan) -> Option<String> {
    let deposit = plan.deposit_after.unwrap_or(plan.deposit_before);
    (deposit > U256::ZERO).then(|| {
        format!(
            "the deposit of {deposit} base units stays withdrawable: run `decdn node deposit \
             withdraw`"
        )
    })
}

/// Write the plan + outcome as JSON or grep-friendly `key=value` lines. Pure
/// (`&mut impl Write`) so the output shape is unit-testable without a chain.
///
/// `dry_run` is carried explicitly rather than inferred from `tx.is_none()`:
/// a real run whose send failed also has no tx, so the absence alone cannot
/// mean "preview".
pub(crate) fn write_plan(
    w: &mut impl io::Write,
    p: &Plan,
    json: bool,
    tx: Option<B256>,
    dry_run: bool,
) -> io::Result<()> {
    if json {
        let value = serde_json::json!({
            "submitted": tx.is_some(),
            "dry_run": dry_run,
            "registry": format!("{:#x}", p.registry),
            "registered": p.registered,
            "declared_mbps": p.declared_mbps,
            "deposit_before_base": p.deposit_before.to_string(),
            "deposit_after_base": p.deposit_after.map(|d| d.to_string()),
            "deregister_tx": tx_hex(tx),
        });
        return writeln!(w, "{value}");
    }
    // Base units: 1 TOKEN = 1e18 base units.
    writeln!(w, "registry={:#x}", p.registry)?;
    writeln!(w, "registered={}", p.registered)?;
    writeln!(w, "declared_mbps={}", p.declared_mbps)?;
    writeln!(w, "deposit_before_base={}", p.deposit_before)?;
    match p.deposit_after {
        Some(d) => writeln!(w, "deposit_after_base={d}")?,
        None => writeln!(w, "deposit_after_base=unknown")?,
    }
    match tx {
        Some(h) => writeln!(w, "deregister_tx={h:#x}")?,
        None => writeln!(w, "deregister_tx=skipped")?,
    }
    writeln!(w, "submitted={} dry_run={dry_run}", tx.is_some())
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]
mod tests;
