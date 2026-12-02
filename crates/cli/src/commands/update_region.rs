//! `decdn node update-region` — (re)attest the operator's region on-chain
//! (ADR 030).
//!
//! An operator who ran `decdn node register` with the wrong `--region`, or whose
//! node has physically relocated, needs to correct the on-chain `regionHint`
//! every downstream reader (`getRegisteredNodes`, off-chain DHT locality
//! ranking, the regional notice list the node follows) keys on. `register`
//! cannot fix it (a second call reverts `NodeAlreadyRegistered`), and the only
//! other route is a hand-encoded `cast send … updateRegion(string)`. This
//! command is the one-command fix: it validates the code as ISO 3166-1 alpha-2,
//! normalizes it, and submits `OperatorRegistry.updateRegion` from the operator
//! Ethereum key.
//!
//! The region is validated CLI-side because the contract only length-checks the
//! string — an unvalidated code would be stored verbatim and read back as "no
//! locality information" by every consumer that parses it with
//! [`Region::parse`]. The value fully REPLACES the on-chain `regionHint`.
//!
//! The contract's one state guardrail, `NodeNotActive` (the operator must be
//! registered), is read and checked before the send so it surfaces as a named
//! error rather than a bare `execution reverted`. (The `MAX_REGION_HINT_BYTES`
//! length ceiling needs no pre-check: a validated two-letter code never nears
//! it.)

use std::io;
use std::path::Path;

use alloy::primitives::{Address, B256};
use alloy::providers::Provider;
use anyhow::Context;
use decdn_common::cli;
use decdn_incentive::operator_registry::OperatorRegistry;
use decdn_protocol::Region;

use crate::commands::chain_ctx;

/// Entry point for `decdn node update-region`.
pub async fn run(args: &cli::UpdateRegionArgs, global_config: Option<&Path>) -> anyhow::Result<()> {
    let config_path = args.chain.common.config.as_deref().or(global_config);
    let file = chain_ctx::load_optional_config(config_path)?;
    let resolved = chain_ctx::resolve(&args.chain, &file)?;
    let registry_addr = resolved.operator_registry_address;

    // Validate + normalize before any keystore decrypt or chain read: an invalid
    // code is a local error, and the contract only length-checks, so a garbage
    // string would be stored verbatim and read back as "no locality" by every
    // downstream consumer.
    let region = validate_region(&args.region)?;
    let new_region = region.as_str().to_string();

    let signer = chain_ctx::load_operator_signer(&args.chain.common, &resolved.keystore).await?;
    let operator = signer.address();
    let provider =
        decdn_client::provider::build_provider(&resolved.rpc_url, resolved.chain_id, &signer)?;
    let registry = OperatorRegistry::new(registry_addr, &provider);

    let plan = build_plan(&registry, operator, registry_addr, new_region.clone()).await?;

    let json = args.chain.common.json;
    if args.chain.common.dry_run {
        let mut out = io::stdout().lock();
        write_plan(&mut out, &plan, json, None, true).context("failed to write dry-run output")?;
        return Ok(());
    }

    // Pre-flight rather than a bare revert: name the guardrail that would trip.
    ensure_submittable(&plan)?;

    // Caller-owned slot (#1355): from the send onward the transaction is
    // broadcast and may take effect, so an unreadable receipt must still print
    // the hash rather than read as "nothing happened".
    let mut tx = None;
    let result = chain_ctx::send(
        registry.updateRegion(new_region),
        "updateRegion",
        Some("the node must be active"),
        &mut tx,
    )
    .await;

    let mut out = io::stdout().lock();
    write_plan(&mut out, &plan, json, tx.as_ref(), false).context("failed to write result")?;
    drop(out);

    result.map(|_| ())
}

/// What `updateRegion` will attest and the guardrail it must clear, read from
/// the chain before anything is sent. Owned so [`write_plan`] and
/// [`ensure_submittable`] are testable without a chain.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Plan {
    /// The `OperatorRegistry` the transaction targets.
    pub(crate) operator_registry: Address,
    /// The operator Ethereum address signing the update.
    pub(crate) operator: Address,
    /// The node id whose region is being (re)attested. Zero when the operator
    /// has no registration (which also makes `active` false).
    pub(crate) node_id: B256,
    /// Whether the operator is in the active set — the gate `updateRegion`
    /// enforces after the length check.
    pub(crate) active: bool,
    /// The operator's current on-chain region (`regionHint`); empty when never
    /// set.
    pub(crate) current_region: String,
    /// The normalized ISO 3166-1 alpha-2 code being attested.
    pub(crate) new_region: String,
}

/// Read the operator's registry state and current region.
async fn build_plan<P: Provider + Clone>(
    registry: &OperatorRegistry::OperatorRegistryInstance<P>,
    operator: Address,
    operator_registry: Address,
    new_region: String,
) -> anyhow::Result<Plan> {
    let info = registry
        .getNodeByAddress(operator)
        .call()
        .await
        .with_context(|| {
            format!("failed to read getNodeByAddress from OperatorRegistry at {operator_registry}")
        })?;

    Ok(Plan {
        operator_registry,
        operator,
        node_id: info.nodeId,
        active: info.active,
        current_region: info.regionHint,
        new_region,
    })
}

/// Validate a region string as an ISO 3166-1 alpha-2 code and return the
/// normalized [`Region`]. Pure so the guard is testable without a chain; runs
/// before any keystore decrypt so an invalid code never reaches the wire. The
/// same allowlist [`decdn node register --region`] and the `--region` discovery
/// filter apply, so a code accepted here is one the network recognizes.
pub(crate) fn validate_region(raw: &str) -> anyhow::Result<Region> {
    Region::parse(raw).ok_or_else(|| {
        anyhow::anyhow!(
            "invalid --region {raw:?}: not an accepted ISO 3166-1 alpha-2 code (e.g. `DE`, `US`)",
        )
    })
}

/// Refuse a run the contract would revert, naming the guardrail. Split from
/// `run` so it is testable without a chain. (The `RegionHintTooLong` length
/// ceiling is not checked here: [`validate_region`] guarantees a two-byte code,
/// which never exceeds the ceiling.)
pub(crate) fn ensure_submittable(plan: &Plan) -> anyhow::Result<()> {
    anyhow::ensure!(
        plan.active,
        "this operator is not registered, so `updateRegion` would revert NodeNotActive. \
         Re-enter with `decdn node register`, or take out the deposit with \
         `decdn node deposit withdraw`."
    );
    Ok(())
}

/// Write the plan + outcome as JSON or grep-friendly `key=value` lines. Pure
/// (`&mut impl Write`) so the output shape is unit-testable without a chain.
///
/// `dry_run` is carried explicitly rather than inferred from `tx.is_none()`, for
/// the reason `update_multiaddrs::write_plan` carries it: a real run whose send
/// failed also has no tx, so the absence alone cannot mean "preview".
pub(crate) fn write_plan(
    w: &mut impl io::Write,
    p: &Plan,
    json: bool,
    tx: Option<&B256>,
    dry_run: bool,
) -> io::Result<()> {
    let tx_hex = tx.map(|v| format!("{v:#x}"));
    if json {
        let value = serde_json::json!({
            "submitted": tx.is_some(),
            "dry_run": dry_run,
            "operator_registry": format!("{:#x}", p.operator_registry),
            "operator": format!("{:#x}", p.operator),
            "node_id": format!("{:#x}", p.node_id),
            "active": p.active,
            "current_region": p.current_region,
            "new_region": p.new_region,
            "update_tx": tx_hex,
        });
        return writeln!(w, "{value}");
    }
    writeln!(w, "operator_registry={:#x}", p.operator_registry)?;
    writeln!(w, "operator={:#x}", p.operator)?;
    writeln!(w, "node_id={:#x}", p.node_id)?;
    writeln!(w, "active={}", p.active)?;
    // Empty when the operator never had a region set; render a sentinel rather
    // than a blank value so the line is always present for scripts.
    let current = if p.current_region.is_empty() {
        "(unset)"
    } else {
        &p.current_region
    };
    writeln!(w, "current_region={current}")?;
    writeln!(w, "new_region={}", p.new_region)?;
    match tx_hex {
        Some(h) => writeln!(w, "update_tx={h}")?,
        None => writeln!(w, "update_tx=skipped")?,
    }
    writeln!(w, "submitted={} dry_run={dry_run}", tx.is_some())
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests;
