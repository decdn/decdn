//! `decdn node rotate-key --key eth` — move the operator's on-chain identity
//! to a new Ethereum address (`appendix-operator-key-rotation.md` § EOA → EOA
//! migration).
//!
//! One transaction. The current address calls `migrate(newAddress,
//! acceptance)`, and the registry moves the registration, the node id, the
//! deposit and the declared capacity to `newAddress`. The capacity applies
//! from the next epoch: `newAddress` holds none in the epoch of the move. The
//! old address never participates again, so a share swept for it after the
//! move credits no vote weight. `acceptance` is the new key's EIP-191
//! signature over `migrationDigest(old, new)`, which commits to the chain, the
//! registry, both addresses and the current operator terms hash. The new
//! keystore therefore signs, and the current keystore sends.
//!
//! What moves and what does not:
//!
//! - The node id stays, so the node key on disk keeps serving under the same
//!   wire identity. Only the daemon's Ethereum keystore changes.
//! - A run in progress carries over, but tenure restarts at the current
//!   epoch, so the governance age-ramp rebuilds from there.
//! - The old address is marked migrated and can never register again.
//! - An origin seat moves too. After the migration the command reads every
//!   `OriginAssignment` namespace that still seats the old address and sends
//!   one `pruneInactiveOrigin(namespace, old)` for each. The contract moves
//!   each seat to the new address. This needs
//!   `blockchain.origin_assignment_address` in the config. A suspended
//!   namespace shows no seats, so its seat stays until any caller prunes it
//!   after the suspension.
//!
//! The registry accepts only a fresh target: one that never registered, holds
//! no node id, and did not migrate before. The command checks each of these
//! before it asks for confirmation, so a used target fails with the reason
//! instead of a bare `MigrationTargetUsed` revert. A deposit the target
//! already holds is no bar: it joins the moved deposit, so funding the target
//! cannot block the move, and the confirmation names it. A re-run after a
//! landed migration reads the old address as migrated and the new one as
//! registered, and reports `phase=complete`. It sends no `migrate`, but it
//! moves any origin seat the old address still holds, so a re-run finishes an
//! interrupted seat move.

use std::io;
use std::path::Path;

use alloy::primitives::{Address, B256, Bytes, U256};
use alloy::providers::Provider;
use alloy::signers::Signer;
use anyhow::Context;
use decdn_common::cli;
use decdn_incentive::operator_registry::OperatorRegistry;
use decdn_incentive::origin_assignment::OriginAssignment;

use crate::commands::deposit::tx_hex;
use crate::commands::rotate_key::confirm_or_bail;
use crate::commands::seat::{format_namespaces, read_seated};
use crate::commands::{chain_ctx, terms};

/// Entry point for `decdn node rotate-key --key eth`.
pub(crate) async fn run(
    args: &cli::RotateKeyArgs,
    global_config: Option<&Path>,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        !args.bind_existing,
        "--bind-existing applies to `--key iroh` only. `--key eth` keeps the node id: it moves \
         the registration to a new Ethereum address."
    );
    let new_keystore = args.new_keystore.as_deref().context(
        "`--key eth` needs `--new-keystore <PATH>`: the keystore of the address to migrate \
         onto. Generate one with `decdn key-gen --output-dir <dir>`.",
    )?;

    let config_path = args.chain.common.config.as_deref().or(global_config);
    let file = chain_ctx::load_config(config_path)?.file;
    let resolved = chain_ctx::resolve(&args.chain, &file)?;
    let registry_addr = resolved.operator_registry_address;

    let old_signer =
        chain_ctx::load_operator_signer(&args.chain.common, &resolved.keystore).await?;
    let old_operator = old_signer.address();
    let new_signer = chain_ctx::load_signer_with_password_file(
        args.chain.common.keystore_password_file.as_deref(),
        new_keystore,
    )
    .await
    .context("failed to load the new keystore")?;
    let new_operator = new_signer.address();
    ensure_distinct_operator(old_operator, new_operator)?;

    let provider =
        decdn_client::provider::build_provider(&resolved.rpc_url, resolved.chain_id, &old_signer)?;
    let registry = OperatorRegistry::new(registry_addr, &provider);
    let plan = build_plan(&registry, old_operator, new_operator).await?;
    let json = args.chain.common.json;
    let assignment = file
        .blockchain
        .as_ref()
        .and_then(|b| b.origin_assignment_address.as_deref())
        .map(|raw| chain_ctx::parse_nonzero_address(raw, "origin_assignment_address"))
        .transpose()?
        .map(|at| OriginAssignment::new(at, &provider));
    let mut seats = SeatMoves {
        assignment: assignment.as_ref().map(|a| *a.address()),
        ..SeatMoves::default()
    };

    if args.chain.common.dry_run {
        if let Some(assignment) = &assignment {
            seats.namespaces = read_seated(assignment, old_operator).await?;
        }
        let mut out = io::stdout().lock();
        return write_plan(&mut out, &plan, &seats, json, None, true)
            .context("failed to write dry-run output");
    }

    if plan.phase == Phase::Migrate {
        confirm_or_bail(|w| write_disclosure(w, &plan), "migration", args.yes)?;
    }

    // Caller-owned slot (#1355): a hash whose receipt was lost must still be
    // reported, because the migration may have landed.
    let mut tx = None;
    let result = match plan.phase {
        Phase::Migrate => migrate(&registry, &plan, &new_signer, args.accept_terms, &mut tx).await,
        Phase::Complete => Ok(()),
    };
    let result = match (result, &assignment) {
        (Ok(()), Some(assignment)) => move_seats(assignment, old_operator, &mut seats).await,
        (result, _) => result,
    };

    let mut out = io::stdout().lock();
    let written = write_plan(&mut out, &plan, &seats, json, tx, false);
    drop(out);
    settle_receipt(result, written, &mut io::stderr().lock())
}

/// Combine the operation result with the receipt write. A failed operation
/// outranks a failed receipt: piping into `head` must not replace
/// "migrate reverted (tx …)" with "Broken pipe".
fn settle_receipt(
    result: anyhow::Result<()>,
    written: io::Result<()>,
    stderr: &mut dyn io::Write,
) -> anyhow::Result<()> {
    match (result, written) {
        (Err(op), written) => {
            if let Err(err) = written {
                // Best effort: stderr is the last place left to report to.
                let _ = writeln!(
                    stderr,
                    "failed to write the result receipt to stdout: {err}"
                );
            }
            Err(op)
        }
        // The receipt IS the output, so a lost one must not exit 0.
        (Ok(()), Err(err)) => Err(err).context(
            "the migration step completed but its receipt could not be written; re-run to \
             re-read the state from the chain",
        ),
        (Ok(()), Ok(())) => Ok(()),
    }
}

/// What this invocation does, read from the chain.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Phase {
    /// The old address is registered: send `migrate`.
    Migrate,
    /// The old address already migrated to the new one: nothing to send.
    Complete,
}

impl Phase {
    /// Wire label, and the key a machine consumer switches on.
    const fn label(self) -> &'static str {
        match self {
            Self::Migrate => "migrate",
            Self::Complete => "complete",
        }
    }
}

/// The migration's state, read from the chain before anything is sent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Plan {
    /// The operator registry.
    pub(crate) registry: Address,
    /// The address being migrated away from.
    pub(crate) old_operator: Address,
    /// The address being migrated onto.
    pub(crate) new_operator: Address,
    /// The next step.
    pub(crate) phase: Phase,
    /// The node id that moves with the registration.
    pub(crate) node_id: B256,
    /// The projected deposit that moves, in base units.
    pub(crate) deposit: U256,
    /// The deposit the target already holds, in base units. It joins the
    /// moved deposit.
    pub(crate) target_deposit: U256,
    /// The declared capacity that moves (Mbps).
    pub(crate) declared_mbps: u64,
}

/// The origin seats that follow the migration: the namespaces whose
/// `OriginAssignment` set seats the old address, and the prunes that move
/// each seat to the new address.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct SeatMoves {
    /// The `OriginAssignment` contract, or `None` when the config sets no
    /// `blockchain.origin_assignment_address`. Then no seat is read or moved.
    pub(crate) assignment: Option<Address>,
    /// The namespaces that seat the old address, ascending.
    pub(crate) namespaces: Vec<u64>,
    /// One `pruneInactiveOrigin` per namespace, in the order of
    /// `namespaces`. Shorter than `namespaces` when a prune failed.
    pub(crate) txs: Vec<B256>,
}

/// Move every origin seat of `old_operator` to the address it migrated to.
/// The contract does the move: a prune of a migrated operator seats the
/// registered end of its `migratedTo` chain. A failed prune stops the loop,
/// and a re-run reads the seats again and moves the rest.
async fn move_seats<P: Provider + Clone>(
    assignment: &OriginAssignment::OriginAssignmentInstance<P>,
    old_operator: Address,
    seats: &mut SeatMoves,
) -> anyhow::Result<()> {
    seats.namespaces = read_seated(assignment, old_operator).await?;
    for &namespace in &seats.namespaces {
        let mut landed = None;
        let sent = send_prune(assignment, namespace, old_operator, &mut landed).await;
        seats.txs.extend(landed);
        sent.with_context(|| {
            format!(
                "the registration moved, but the origin seat in namespace {namespace} did not; \
                 re-run this command to move the remaining seats"
            )
        })?;
    }
    Ok(())
}

/// One `pruneInactiveOrigin(namespace, old_operator)`.
pub(crate) async fn send_prune<P: Provider + Clone>(
    assignment: &OriginAssignment::OriginAssignmentInstance<P>,
    namespace: u64,
    old_operator: Address,
    tx: &mut Option<B256>,
) -> anyhow::Result<()> {
    chain_ctx::send(
        assignment.pruneInactiveOrigin(U256::from(namespace), old_operator),
        "pruneInactiveOrigin",
        Some(
            "the old address must be unregistered and seated in the namespace; another caller \
             may have moved the seat first, so re-run this command to re-read the seats",
        ),
        tx,
    )
    .await?;
    Ok(())
}

/// What the registry holds for the migration target. `migrate` reverts
/// `MigrationTargetUsed` unless every field is empty. A deposit the target
/// holds is not here: `migrate` folds it into the moved deposit.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct TargetState {
    /// The target has a registration record (`getNodeByAddress.ethAddress`).
    pub(crate) has_record: bool,
    /// The target migrated its own registration away before.
    pub(crate) migrated: bool,
    /// The target holds a node id binding.
    pub(crate) has_node_id: bool,
}

impl TargetState {
    /// Why `migrate` would refuse this target, or `None` when it is fresh.
    pub(crate) const fn problem(self) -> Option<&'static str> {
        if self.has_record {
            Some("it has registered before")
        } else if self.migrated {
            Some("it migrated its own registration away before")
        } else if self.has_node_id {
            Some("it holds a node id binding")
        } else {
            None
        }
    }
}

/// The complete phase's check, for an old address with no registration: it
/// migrated, to `new_operator`, which holds the registration now. Any other
/// state is an error that names it, so a re-run never reports a migration
/// onto an unrelated address as done.
pub(crate) fn ensure_migrated_here(
    old_operator: Address,
    migrated_to: Address,
    new_operator: Address,
    new_registered: bool,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        !migrated_to.is_zero(),
        "{old_operator:#x} is not registered, so there is no registration to migrate. \
         Register it with `decdn node register`, or point `--keystore` at the address that \
         holds the registration."
    );
    anyhow::ensure!(
        migrated_to == new_operator,
        "{old_operator:#x} migrated its registration to {migrated_to:#x}, not to \
         {new_operator:#x}. Point `--new-keystore` at {migrated_to:#x}'s keystore to check that \
         migration."
    );
    anyhow::ensure!(
        new_registered,
        "{old_operator:#x} migrated its registration to {new_operator:#x}, which is no longer \
         registered: it deregistered after the migration."
    );
    Ok(())
}

/// Read registry state for both addresses and pick the phase.
async fn build_plan<P: Provider + Clone>(
    registry: &OperatorRegistry::OperatorRegistryInstance<P>,
    old_operator: Address,
    new_operator: Address,
) -> anyhow::Result<Plan> {
    let registry_addr = *registry.address();
    let ctx = |what: &str| format!("failed to read {what} from the registry at {registry_addr}");

    let old_info = registry
        .getNodeByAddress(old_operator)
        .call()
        .await
        .with_context(|| ctx("getNodeByAddress"))?;
    let new_info = registry
        .getNodeByAddress(new_operator)
        .call()
        .await
        .with_context(|| ctx("getNodeByAddress"))?;

    if !old_info.active {
        let migrated_to = registry
            .migratedTo(old_operator)
            .call()
            .await
            .with_context(|| ctx("migratedTo"))?;
        ensure_migrated_here(old_operator, migrated_to, new_operator, new_info.active)?;
        let deposit = registry
            .projectedDeposit(new_operator)
            .call()
            .await
            .with_context(|| ctx("projectedDeposit"))?;
        let declared = registry
            .declaredMbps(new_operator)
            .call()
            .await
            .with_context(|| ctx("declaredMbps"))?;
        return Ok(Plan {
            registry: registry_addr,
            old_operator,
            new_operator,
            phase: Phase::Complete,
            node_id: new_info.nodeId,
            deposit,
            target_deposit: U256::ZERO,
            declared_mbps: declared.saturating_to(),
        });
    }

    let target = TargetState {
        has_record: !new_info.ethAddress.is_zero(),
        migrated: registry
            .migratedTo(new_operator)
            .call()
            .await
            .with_context(|| ctx("migratedTo"))?
            != Address::ZERO,
        has_node_id: !registry
            .addressToNodeId(new_operator)
            .call()
            .await
            .with_context(|| ctx("addressToNodeId"))?
            .is_zero(),
    };
    if let Some(problem) = target.problem() {
        anyhow::bail!(
            "{new_operator:#x} cannot take the migration: {problem}. `migrate` accepts only an \
             address that never registered, holds no node id, and never migrated. Generate a \
             fresh keystore with `decdn key-gen --output-dir <dir>`."
        );
    }

    let deposit = registry
        .projectedDeposit(old_operator)
        .call()
        .await
        .with_context(|| ctx("projectedDeposit"))?;
    let target_deposit = registry
        .depositOf(new_operator)
        .call()
        .await
        .with_context(|| ctx("depositOf"))?
        .deposit;
    let declared = registry
        .declaredMbps(old_operator)
        .call()
        .await
        .with_context(|| ctx("declaredMbps"))?;
    Ok(Plan {
        registry: registry_addr,
        old_operator,
        new_operator,
        phase: Phase::Migrate,
        node_id: old_info.nodeId,
        deposit,
        target_deposit,
        // The contract stores the declaration as a `uint32`, so it fits.
        declared_mbps: declared.saturating_to(),
    })
}

/// Accept the current terms, sign the acceptance with the new key, and send
/// `migrate` from the old address.
async fn migrate<P: Provider + Clone, S: Signer + Sync>(
    registry: &OperatorRegistry::OperatorRegistryInstance<P>,
    plan: &Plan,
    new_signer: &S,
    accept_terms: bool,
    tx: &mut Option<B256>,
) -> anyhow::Result<()> {
    let registry_addr = plan.registry;
    // ADR 019 § Terms Acceptance: the acceptance digest commits to the current
    // terms hash, so the operator accepts those terms here.
    let terms_hash = registry
        .currentTermsHash()
        .call()
        .await
        .with_context(|| format!("failed to read currentTermsHash from {registry_addr}"))?;
    terms::ensure_accepted_async(terms_hash, accept_terms).await?;

    let digest = registry
        .migrationDigest(plan.old_operator, plan.new_operator)
        .call()
        .await
        .with_context(|| format!("failed to read migrationDigest from {registry_addr}"))?;
    let acceptance = sign_acceptance(new_signer, digest).await?;
    send_migrate(registry, plan.new_operator, acceptance, tx).await
}

/// Sign `digest` with the new key. The registry returns the EIP-191
/// eth-signed-message hash already, so the raw 32 bytes are signed as they
/// are (`sign_hash`), never wrapped a second time.
pub(crate) async fn sign_acceptance<S: Signer + Sync>(
    signer: &S,
    digest: B256,
) -> anyhow::Result<Bytes> {
    let signature = signer
        .sign_hash(&digest)
        .await
        .context("failed to sign the migration acceptance with the new key")?;
    Ok(Bytes::from(signature.as_bytes().to_vec()))
}

/// The `migrate` transaction itself.
pub(crate) async fn send_migrate<P: Provider + Clone>(
    registry: &OperatorRegistry::OperatorRegistryInstance<P>,
    new_operator: Address,
    acceptance: Bytes,
    tx: &mut Option<B256>,
) -> anyhow::Result<()> {
    chain_ctx::send(
        registry.migrate(new_operator, acceptance),
        "migrate",
        Some(
            "the old address must be registered, the new one never registered, bound or \
             migrated, the acceptance signed by \
             the new key, and the registry not paused; re-run this command to re-read the state",
        ),
        tx,
    )
    .await?;
    Ok(())
}

/// Refuse a `--new-keystore` that resolves to the SAME address this
/// Ethereum-key migration is leaving. The registry reverts it too; refusing
/// here names the mistake. Pure so the guard is testable without a chain.
fn ensure_distinct_operator(old_operator: Address, new_operator: Address) -> anyhow::Result<()> {
    anyhow::ensure!(
        new_operator != old_operator,
        "--new-keystore resolves to {new_operator:#x}, the SAME address this Ethereum-key \
         migration is leaving. Point it at a genuinely different keystore, and generate one \
         with `decdn key-gen --output-dir <dir>` if you have not yet."
    );
    Ok(())
}

/// The consequence disclosure, pure so its wording is pinned by a test.
pub(crate) fn write_disclosure(w: &mut dyn io::Write, p: &Plan) -> io::Result<()> {
    writeln!(
        w,
        "About to migrate node {:#x} from {:#x} to {:#x} in one transaction.",
        p.node_id, p.old_operator, p.new_operator,
    )?;
    writeln!(
        w,
        "The registration, the deposit ({} base units) and the declared capacity ({} Mbps) \
         move to the new address. The node id stays, so the node key on disk keeps serving.",
        p.deposit, p.declared_mbps,
    )?;
    writeln!(
        w,
        "The capacity applies from the next epoch. Sweep and receive the old address's \
         pending shares first: a share swept for it after the move credits no vote weight.",
    )?;
    if !p.target_deposit.is_zero() {
        writeln!(
            w,
            "{:#x} already holds {} base units; that deposit joins the moved deposit.",
            p.new_operator, p.target_deposit,
        )?;
    }
    writeln!(
        w,
        "Tenure restarts at the current epoch: the new address's governance age-ramp rebuilds \
         from there. {:#x} can never register again.",
        p.old_operator,
    )?;
    writeln!(
        w,
        "Each namespace that seats the old address as an origin then moves the seat to the \
         new address, one `pruneInactiveOrigin` each, when the config sets \
         `blockchain.origin_assignment_address`."
    )?;
    writeln!(
        w,
        "Before restarting the node, point its Ethereum keystore (`identity.eth_keystore`) at \
         the new keystore: the daemon signs as the registered operator."
    )?;
    writeln!(
        w,
        "Keep the OLD Ethereum keystore reachable until every capability that pinned it as \
         voucherSigner has expired: it is the only key that can sign a further voucher on \
         those lanes."
    )
}

/// Write the plan + outcome as JSON or grep-friendly `key=value` lines. Pure
/// (`&mut impl Write`) so the output shape is unit-testable without a chain.
pub(crate) fn write_plan(
    w: &mut impl io::Write,
    p: &Plan,
    seats: &SeatMoves,
    json: bool,
    tx: Option<B256>,
    dry_run: bool,
) -> io::Result<()> {
    let submitted = tx.is_some();
    let phase = p.phase.label();
    if json {
        let value = serde_json::json!({
            "submitted": submitted,
            "dry_run": dry_run,
            "key": "eth",
            "phase": phase,
            "registry": format!("{:#x}", p.registry),
            "old_operator": format!("{:#x}", p.old_operator),
            "new_operator": format!("{:#x}", p.new_operator),
            "node_id": format!("{:#x}", p.node_id),
            "deposit_base": p.deposit.to_string(),
            "declared_mbps": p.declared_mbps,
            "migrate_tx": tx_hex(tx),
            "origin_assignment": seats.assignment.map(|a| format!("{a:#x}")),
            "seat_namespaces": seats.namespaces,
            "seat_txs": seats.txs.iter().map(|h| format!("{h:#x}")).collect::<Vec<_>>(),
        });
        return writeln!(w, "{value}");
    }
    writeln!(w, "key=eth")?;
    writeln!(w, "phase={phase}")?;
    writeln!(w, "registry={:#x}", p.registry)?;
    writeln!(w, "old_operator={:#x}", p.old_operator)?;
    writeln!(w, "new_operator={:#x}", p.new_operator)?;
    writeln!(w, "node_id={:#x}", p.node_id)?;
    writeln!(w, "deposit_base={}", p.deposit)?;
    writeln!(w, "declared_mbps={}", p.declared_mbps)?;
    match tx {
        Some(h) => writeln!(w, "migrate_tx={h:#x}")?,
        None => writeln!(w, "migrate_tx=skipped")?,
    }
    match seats.assignment {
        Some(a) => writeln!(w, "origin_assignment={a:#x}")?,
        None => writeln!(w, "origin_assignment=none")?,
    }
    writeln!(
        w,
        "seat_namespaces={}",
        format_namespaces(&seats.namespaces)
    )?;
    let seat_txs = if seats.txs.is_empty() {
        "none".to_owned()
    } else {
        seats
            .txs
            .iter()
            .map(|h| format!("{h:#x}"))
            .collect::<Vec<_>>()
            .join(",")
    };
    writeln!(w, "seat_txs={seat_txs}")?;
    writeln!(w, "submitted={submitted} dry_run={dry_run}")
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]
mod tests;
