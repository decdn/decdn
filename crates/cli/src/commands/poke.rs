//! `decdn node poke (ADDR... | --all)` — settle lapsed operators (ADR 042).
//!
//! A lapse is lazy: an operator whose deposit ran out stays in the network
//! capacity sum, which the quorum and the vote caps read, until something
//! settles it.
//! `poke(address[])` settles the operators it names. The command reads the
//! named operators, or with `--all` every operator with a run, and sends
//! `poke` for those whose run has lapsed but is not yet settled, in batches
//! of `POKE_BATCH`. A re-run with nothing to settle submits nothing.

use std::io;
use std::path::Path;

use alloy::eips::BlockId;
use alloy::primitives::{Address, B256, U256};
use alloy::providers::Provider;
use anyhow::Context;
use decdn_common::cli;
use decdn_incentive::operator_registry::OperatorRegistry;

use crate::commands::chain_ctx;

/// Most operators one `poke` transaction settles, so a large lapse set never
/// builds a transaction near the block gas limit.
pub(crate) const POKE_BATCH: usize = 100;

/// Page size of the `getParticipatingNodes` scan behind `--all`.
const SCAN_PAGE: u64 = 100;

/// Entry point for `decdn node poke`.
pub async fn run(args: &cli::PokeArgs, global_config: Option<&Path>) -> anyhow::Result<()> {
    let (session, operators) = chain_ctx::operator_session(&args.chain, global_config, |_| {
        parse_operators(&args.operators)
    })
    .await?;
    let registry = session.operator_registry();

    let plan = if args.all {
        scan_plan(&registry).await?
    } else {
        build_plan(&registry, &operators).await?
    };
    let json = args.chain.common.json;
    if args.chain.common.dry_run {
        let mut out = io::stdout().lock();
        write_plan(&mut out, &plan, json, &[], true).context("failed to write dry-run output")?;
        return Ok(());
    }

    let mut txs = Vec::new();
    let result = execute(&registry, &plan, &mut txs).await;
    let mut out = io::stdout().lock();
    let write_result = write_plan(&mut out, &plan, json, &txs, false);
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

/// One operator's run state.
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
    /// With `--all`, how many operators with a run the scan read; `None`
    /// for named operators.
    pub(crate) scanned: Option<u64>,
    /// The operators to report and their run states. Named operators all
    /// appear, in the order given. A scan lists only the lapsed ones.
    pub(crate) operators: Vec<(Address, RunState)>,
}

impl Plan {
    /// The operators `poke` settles: the lapsed ones.
    pub(crate) fn to_poke(&self) -> Vec<Address> {
        self.operators
            .iter()
            .filter(|(_, s)| *s == RunState::Lapsed)
            .map(|(a, _)| *a)
            .collect()
    }
}

/// Read one operator's run state: `floorMbps` only matters, and is only
/// read, when `participatingSince` is 0.
async fn run_state<P: Provider + Clone>(
    registry: &OperatorRegistry::OperatorRegistryInstance<P>,
    op: Address,
    since: u64,
    at: BlockId,
) -> anyhow::Result<RunState> {
    if since != 0 {
        return Ok(RunState::Participating);
    }
    let floor = registry
        .floorMbps(op)
        .block(at)
        .call()
        .await
        .with_context(|| {
            format!(
                "failed to read floorMbps({op:#x}) from {}",
                registry.address()
            )
        })?;
    Ok(RunState::classify(0, floor))
}

/// Read each named operator's run state.
pub(crate) async fn build_plan<P: Provider + Clone>(
    registry: &OperatorRegistry::OperatorRegistryInstance<P>,
    operators: &[Address],
) -> anyhow::Result<Plan> {
    let mut states = Vec::with_capacity(operators.len());
    for op in operators {
        let since = registry
            .participatingSince(*op)
            .call()
            .await
            .with_context(|| {
                format!(
                    "failed to read participatingSince({op:#x}) from {}",
                    registry.address()
                )
            })?;
        states.push((
            *op,
            run_state(registry, *op, since, BlockId::latest()).await?,
        ));
    }
    Ok(Plan {
        registry: *registry.address(),
        scanned: None,
        operators: states,
    })
}

/// Read every operator with a run through `getParticipatingNodes` and keep the
/// lapsed ones. A lapsed run stays in that list until a settlement ends it, so
/// the list holds every run `poke` can settle. Every page reads at one block,
/// since a settlement that removes a row reorders the list.
pub(crate) async fn scan_plan<P: Provider + Clone>(
    registry: &OperatorRegistry::OperatorRegistryInstance<P>,
) -> anyhow::Result<Plan> {
    let at = BlockId::number(
        registry
            .provider()
            .get_block_number()
            .await
            .context("failed to read the block number for the scan")?,
    );
    let mut lapsed = Vec::new();
    let mut scanned: u64 = 0;
    loop {
        let resp = registry
            .getParticipatingNodes(U256::from(scanned), U256::from(SCAN_PAGE))
            .block(at)
            .call()
            .await
            .with_context(|| {
                format!(
                    "failed to read getParticipatingNodes(offset={scanned}) from {}",
                    registry.address()
                )
            })?;
        anyhow::ensure!(
            resp.page.len() == resp.since.len(),
            "getParticipatingNodes(offset={scanned}) returned mismatched page/since lengths ({} vs {})",
            resp.page.len(),
            resp.since.len()
        );
        let page_len = resp.page.len() as u64;
        for (info, &since) in resp.page.iter().zip(resp.since.iter()) {
            let state = run_state(registry, info.ethAddress, since, at).await?;
            if state == RunState::Lapsed {
                lapsed.push((info.ethAddress, state));
            }
        }
        scanned += page_len;
        // A short page is the last page.
        if page_len < SCAN_PAGE {
            break;
        }
    }
    Ok(Plan {
        registry: *registry.address(),
        scanned: Some(scanned),
        operators: lapsed,
    })
}

/// Send one `poke` per [`POKE_BATCH`] lapsed operators. `txs` is
/// caller-owned so the hashes of landed batches survive a later error.
pub(crate) async fn execute<P: Provider + Clone>(
    registry: &OperatorRegistry::OperatorRegistryInstance<P>,
    plan: &Plan,
    txs: &mut Vec<B256>,
) -> anyhow::Result<()> {
    for batch in plan.to_poke().chunks(POKE_BATCH) {
        let mut landed = None;
        let sent = chain_ctx::send(registry.poke(batch.to_vec()), "poke", None, &mut landed).await;
        if let Some(h) = landed {
            txs.push(h);
        }
        sent?;
    }
    Ok(())
}

/// Write the plan and outcome as JSON or `key=value` lines. Pure so the
/// output shape is unit-testable without a chain.
pub(crate) fn write_plan(
    w: &mut impl io::Write,
    p: &Plan,
    json: bool,
    txs: &[B256],
    dry_run: bool,
) -> io::Result<()> {
    let submitted = !txs.is_empty();
    let poked: Vec<String> = p.to_poke().iter().map(|a| format!("{a:#x}")).collect();
    let tx_hexes: Vec<String> = txs.iter().map(|h| format!("{h:#x}")).collect();
    if json {
        let operators: Vec<_> = p
            .operators
            .iter()
            .map(|(a, s)| serde_json::json!({ "operator": format!("{a:#x}"), "state": s.as_str() }))
            .collect();
        let value = serde_json::json!({
            "registry": format!("{:#x}", p.registry),
            "scanned": p.scanned,
            "operators": operators,
            "poke": poked,
            "poke_txs": tx_hexes,
            "submitted": submitted,
            "dry_run": dry_run,
        });
        return writeln!(w, "{value}");
    }
    writeln!(w, "registry={:#x}", p.registry)?;
    if let Some(n) = p.scanned {
        writeln!(w, "scanned={n}")?;
    }
    for (a, s) in &p.operators {
        writeln!(w, "operator={a:#x} state={}", s.as_str())?;
    }
    writeln!(w, "poke={}", poked.len())?;
    if tx_hexes.is_empty() {
        writeln!(w, "poke_tx=skipped")?;
    }
    for h in &tx_hexes {
        writeln!(w, "poke_tx={h}")?;
    }
    writeln!(w, "submitted={submitted} dry_run={dry_run}")
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]
mod tests;
