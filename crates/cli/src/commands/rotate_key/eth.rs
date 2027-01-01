//! `decdn node rotate-key --key eth` — move the operator's on-chain identity
//! to a new Ethereum address (`docs/runbook.md` § Rotating operator keys,
//! Ethereum key).
//!
//! One `migrate` transaction moves the identity. The current address calls
//! `migrate(newAddress, acceptance)`, and the registry moves the registration,
//! the node id, the deposit and the declared capacity to `newAddress`. The capacity applies
//! from the next epoch: `newAddress` holds none in the epoch of the move. The
//! old address never participates again, so a share swept for it after the
//! move credits no vote weight. `acceptance` is the new key's EIP-191
//! signature over a message that commits to the chain, the registry, both
//! addresses and the current operator terms hash. The command computes that
//! message from its own values: the configured chain id and registry address,
//! the two keystore addresses, and the terms embedded in the binary. The new
//! keystore therefore signs, and the current keystore sends.
//!
//! What moves and what does not:
//!
//! - The node id stays, so the node key on disk keeps serving under the same
//!   wire identity. Only the daemon's Ethereum keystore changes.
//! - A run in progress carries over, but tenure restarts at the current
//!   epoch, and the new address's governance weight builds up from the next
//!   one.
//! - The old address is marked migrated and can never register again.
//! - Each origin seat moves at a prune. After the migration the command reads
//!   every `OriginAssignment` namespace that still seats the old address and
//!   sends one `pruneInactiveOrigin(namespace, old)` for each. It also reads
//!   them before the migration, and sends nothing when that read fails, so it
//!   never moves the registration away from seats it cannot see. The contract
//!   moves each seat to the new address. The receipt gives one `state` per
//!   namespace. The command needs an `OriginAssignment` address
//!   (`--origin-assignment-address` or `blockchain.origin_assignment_address`).
//!   Without one it moves no seat and warns on stderr.
//! - The command finds seats through `getOrigins`, which is empty while a
//!   namespace is suspended. So the command skips a suspended namespace, and
//!   its seat stays on the old address until a prune. A re-run after the
//!   suspension sends one, and any caller can send one at any time.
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

use alloy::primitives::{Address, B256, Bytes, U256, keccak256};
use alloy::providers::Provider;
use alloy::signers::Signer;
use alloy::sol_types::SolValue;
use anyhow::Context;
use decdn_common::cli;
use decdn_common::config::FileConfig;
use decdn_incentive::operator_registry::OperatorRegistry;
use decdn_incentive::origin_assignment::OriginAssignment;
use decdn_incentive::tx::SendOutcome;

use crate::commands::deposit::tx_hex;
use crate::commands::rotate_key::confirm_or_bail;
use crate::commands::seat::{VersionMismatch, format_namespaces, read_seated};
use crate::commands::{chain_ctx, terms};

/// The preimage of the registry's `MIGRATE_TAG`, the domain tag of the
/// acceptance message.
const MIGRATE_TAG: &str = "decdn.OperatorRegistry.migrate";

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
    // The acceptance commits to the configured chain id, so an endpoint of
    // another chain is refused here, in a dry run too, and before any password
    // prompt.
    decdn_client::provider::ensure_chain_id(
        &resolved.rpc_url,
        resolved.chain_id,
        "--chain-id/config (--rpc-url)",
    )
    .await?;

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
    let assignment = resolve_assignment(args.origin_assignment_address.as_deref(), &file)?
        .map(|at| OriginAssignment::new(at, &provider));
    let mut seats = SeatMoves {
        assignment: assignment.as_ref().map(|a| *a.address()),
        ..SeatMoves::default()
    };

    if args.chain.common.dry_run {
        if let Some(assignment) = &assignment {
            seats.seats = Some(read_seats(assignment, old_operator).await?);
        }
        let mut out = io::stdout().lock();
        let written = write_plan(&mut out, &plan, &seats, json, None, true)
            .context("failed to write dry-run output");
        drop(out);
        write_seat_warning(&mut io::stderr().lock(), &seats);
        return written;
    }

    if plan.phase == Phase::Migrate {
        // The seats are read again after the migration, because they can change
        // while it confirms. This read proves that they can be read at all.
        if let Some(assignment) = &assignment
            && let Err(err) = read_seats(assignment, old_operator).await
        {
            let advice = if err.is::<VersionMismatch>() {
                "use a `decdn` release that matches the deployed contracts, or correct the \
                 OriginAssignment address"
            } else {
                "check the RPC endpoint, then re-run this command"
            };
            return Err(err.context(format!(
                "the origin seats of the old address could not be read, so this command sent \
                 nothing: {advice}"
            )));
        }
        confirm_or_bail(
            |w| write_disclosure(w, &plan, seats.assignment),
            "migration",
            args.yes,
        )?;
    }

    // Caller-owned slot (#1355): a hash whose receipt was lost must still be
    // reported, because the migration may have landed.
    let mut tx = None;
    let result = match plan.phase {
        Phase::Migrate => {
            migrate(
                &registry,
                resolved.chain_id,
                &plan,
                &new_signer,
                args.accept_terms,
                &mut tx,
            )
            .await
        }
        Phase::Complete => Ok(()),
    };
    let result = match (result, &assignment) {
        (Ok(()), Some(assignment)) => move_seats(assignment, old_operator, &mut seats).await,
        (result, _) => result,
    };

    let mut out = io::stdout().lock();
    let written = write_plan(&mut out, &plan, &seats, json, tx, false);
    drop(out);
    let mut stderr = io::stderr().lock();
    write_seat_warning(&mut stderr, &seats);
    settle_receipt(result, written, &mut stderr)
}

/// The `OriginAssignment` address: `--origin-assignment-address` (or its env
/// var), else `blockchain.origin_assignment_address`. An empty value counts as
/// unset, as it does for the node.
fn resolve_assignment(flag: Option<&str>, file: &FileConfig) -> anyhow::Result<Option<Address>> {
    flag.or_else(|| {
        file.blockchain
            .as_ref()
            .and_then(|b| b.origin_assignment_address.as_deref())
    })
    .filter(|raw| !raw.is_empty())
    .map(|raw| chain_ctx::parse_nonzero_address(raw, "origin_assignment_address"))
    .transpose()
}

/// Tell the operator, on stderr, that the command moved no origin seat
/// because no `OriginAssignment` address is set. A seat left on the old
/// address does not count for routing, so an origin node loses its seats in
/// silence otherwise. Best effort: stderr is the last place left to report to.
pub(crate) fn write_seat_warning(w: &mut dyn io::Write, seats: &SeatMoves) {
    if seats.assignment.is_none() {
        let _ = writeln!(
            w,
            "warning: no OriginAssignment address is set, so this command did not read or move \
             the old address's origin seats. If this node is an origin, its namespaces lose it \
             until the seats move: re-run with --origin-assignment-address <ADDR> or set \
             blockchain.origin_assignment_address."
        );
    }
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

/// What happened to one origin seat of the old address.
///
/// The seat move is one `pruneInactiveOrigin` per namespace, so a run that
/// stops part-way leaves some seats moved and some not. The receipt says which,
/// and keeps the two uncertain shapes apart from a clean failure, because a
/// prune that may still land must not be sent again blindly.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PruneOutcome {
    /// The prune confirmed. The namespace seats the new address.
    Confirmed(B256),
    /// The prune was broadcast, but its receipt could not be read. It may
    /// still confirm.
    InFlight(B256),
    /// The prune mined and reverted. The seat did not move.
    Reverted(B256),
    /// The send failed in a way that may have broadcast it, and no hash was
    /// captured. The outcome is unknown.
    MaybeBroadcast,
    /// The node rejected the prune. Nothing was broadcast.
    Failed,
    /// The prune failed because the namespace no longer seats the old
    /// address: another caller pruned it, or the publisher removed it, after
    /// the seat read.
    Gone,
    /// The command did not send this prune: a dry run, or an earlier prune
    /// stopped the loop.
    NotAttempted,
}

impl PruneOutcome {
    /// Derive the outcome from the `send_for_receipt` result and the
    /// [`SendOutcome`] it recorded.
    const fn from_send(
        sent: &anyhow::Result<alloy::rpc::types::TransactionReceipt>,
        recorded: SendOutcome,
    ) -> Self {
        match sent {
            Ok(receipt) => Self::Confirmed(receipt.transaction_hash),
            Err(_) => match recorded {
                SendOutcome::InFlight(h) => Self::InFlight(h),
                SendOutcome::Reverted(h) => Self::Reverted(h),
                SendOutcome::MaybeBroadcast => Self::MaybeBroadcast,
                SendOutcome::Rejected | SendOutcome::Confirmed(_) | SendOutcome::NotSent => {
                    Self::Failed
                }
            },
        }
    }

    /// The transaction hash, for any outcome that captured one.
    pub(crate) const fn tx(self) -> Option<B256> {
        match self {
            Self::Confirmed(h) | Self::InFlight(h) | Self::Reverted(h) => Some(h),
            Self::MaybeBroadcast | Self::Failed | Self::Gone | Self::NotAttempted => None,
        }
    }

    /// Whether the prune may have taken effect on-chain.
    const fn may_have_landed(self) -> bool {
        matches!(
            self,
            Self::Confirmed(_) | Self::InFlight(_) | Self::MaybeBroadcast
        )
    }

    /// Whether the prune failed with no effect, so a fresh seat read can say
    /// whether the seat is still there.
    const fn is_clean_failure(self) -> bool {
        matches!(self, Self::Failed | Self::Reverted(_))
    }

    /// The `state` token in the receipt.
    pub(crate) const fn label(self) -> &'static str {
        match self {
            Self::Confirmed(_) => "confirmed",
            Self::InFlight(_) => "in_flight",
            Self::Reverted(_) => "reverted",
            Self::MaybeBroadcast => "maybe_broadcast",
            Self::Failed => "failed",
            Self::Gone => "gone",
            Self::NotAttempted => "not_attempted",
        }
    }
}

/// The origin seats that follow the migration: the namespaces whose
/// `OriginAssignment` set seats the old address, and what happened to the
/// prune that moves each seat to the new address.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct SeatMoves {
    /// The `OriginAssignment` contract, or `None` when neither
    /// `--origin-assignment-address` nor `blockchain.origin_assignment_address`
    /// names one. Then no seat is read or moved.
    pub(crate) assignment: Option<Address>,
    /// Each namespace that seats the old address, ascending, with the outcome
    /// of its prune. `None` while the seats are unread: there is no contract,
    /// the migration failed, or the seat read failed.
    pub(crate) seats: Option<Vec<(u64, PruneOutcome)>>,
}

impl SeatMoves {
    /// Whether any prune may have taken effect on-chain.
    fn any_landed(&self) -> bool {
        self.seats
            .iter()
            .flatten()
            .any(|(_, outcome)| outcome.may_have_landed())
    }
}

/// Read the namespaces that seat `old_operator`, each not yet attempted.
async fn read_seats<P: Provider + Clone>(
    assignment: &OriginAssignment::OriginAssignmentInstance<P>,
    old_operator: Address,
) -> anyhow::Result<Vec<(u64, PruneOutcome)>> {
    Ok(read_seated(assignment, old_operator)
        .await?
        .into_iter()
        .map(|namespace| (namespace, PruneOutcome::NotAttempted))
        .collect())
}

/// Move every origin seat of `old_operator` to the address it migrated to.
/// The contract does the move: a prune of a migrated operator seats the
/// registered end of its `migratedTo` chain.
async fn move_seats<P: Provider + Clone>(
    assignment: &OriginAssignment::OriginAssignmentInstance<P>,
    old_operator: Address,
    seats: &mut SeatMoves,
) -> anyhow::Result<()> {
    let read = read_seats(assignment, old_operator).await.map_err(|err| {
        let advice = if err.is::<VersionMismatch>() {
            "to move them, run this command from a `decdn` release that matches the deployed \
             contracts, or correct the OriginAssignment address"
        } else {
            "re-run this command to move them"
        };
        err.context(format!(
            "the registration moved, but the origin seats could not be read; {advice}"
        ))
    })?;
    prune_each(assignment, old_operator, seats.seats.insert(read)).await
}

/// Send one prune per seat, in order. A prune that fails with no effect
/// re-reads the namespace: when the old address is no longer seated there,
/// another caller moved or removed the seat, so the seat is `Gone` and the
/// loop goes on. Any other failure stops the loop. The seats after it stay
/// `NotAttempted`, and a re-run reads the seats again and moves the rest.
pub(crate) async fn prune_each<P: Provider + Clone>(
    assignment: &OriginAssignment::OriginAssignmentInstance<P>,
    old_operator: Address,
    seats: &mut [(u64, PruneOutcome)],
) -> anyhow::Result<()> {
    for (namespace, outcome) in seats.iter_mut() {
        let namespace = *namespace;
        let mut recorded = SendOutcome::NotSent;
        let sent = decdn_incentive::tx::send_for_receipt(
            assignment.pruneInactiveOrigin(U256::from(namespace), old_operator),
            "pruneInactiveOrigin",
            Some(PRUNE_HINT),
            &mut recorded,
        )
        .await;
        *outcome = PruneOutcome::from_send(&sent, recorded);
        let Err(err) = sent else { continue };
        if outcome.is_clean_failure()
            && matches!(
                still_seated(assignment, namespace, old_operator).await,
                Ok(false)
            )
        {
            *outcome = PruneOutcome::Gone;
            continue;
        }
        let state = outcome.label();
        return Err(err).with_context(|| {
            if outcome.may_have_landed() {
                format!(
                    "the registration moved, and the seat move in namespace {namespace} may \
                     still land (state={state}); check its transaction before you re-run this \
                     command"
                )
            } else {
                format!(
                    "the registration moved, but the origin seat in namespace {namespace} did \
                     not (state={state}); re-run this command to re-read the seats and move the \
                     rest"
                )
            }
        });
    }
    Ok(())
}

/// Whether `namespace` still seats `operator`. A suspended namespace hides its
/// seats from `getOrigins`, so it counts as still seated: the read cannot say
/// otherwise.
async fn still_seated<P: Provider + Clone>(
    assignment: &OriginAssignment::OriginAssignmentInstance<P>,
    namespace: u64,
    operator: Address,
) -> anyhow::Result<bool> {
    let namespace = U256::from(namespace);
    if assignment.isSuspended(namespace).call().await? {
        return Ok(true);
    }
    Ok(assignment
        .getOrigins(namespace)
        .call()
        .await?
        .contains(&operator))
}

/// The diagnostic both failure arms of a prune carry.
const PRUNE_HINT: &str = "the old address must be unregistered and seated in the namespace, \
     and the registry must record where it migrated";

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
/// `migrate` from the old address. `chain_id` is the configured chain id, the
/// one the provider binds the transaction to.
async fn migrate<P: Provider + Clone, S: Signer + Sync>(
    registry: &OperatorRegistry::OperatorRegistryInstance<P>,
    chain_id: u64,
    plan: &Plan,
    new_signer: &S,
    accept_terms: bool,
    tx: &mut Option<B256>,
) -> anyhow::Result<()> {
    let registry_addr = plan.registry;
    // ADR 016 § Operator-terms acceptance: the acceptance commits to the current terms
    // hash, so the operator accepts those terms here. The gate passes only when the
    // embedded terms are the current ones, so the embedded hash is the one to sign.
    let terms_hash = registry
        .currentTermsHash()
        .call()
        .await
        .with_context(|| format!("failed to read currentTermsHash from {registry_addr}"))?;
    terms::ensure_accepted_async(terms_hash, accept_terms).await?;

    let message = acceptance_message(
        chain_id,
        registry_addr,
        plan.old_operator,
        plan.new_operator,
        terms::terms_hash(),
    );
    let acceptance = sign_acceptance(new_signer, message).await?;
    send_migrate(registry, plan.new_operator, acceptance, tx).await
}

/// The message the new address signs to accept the migration:
/// `keccak256(abi.encode(tag, chainId, registry, from, newAddress,
/// currentTermsHash))`, where `tag` is `keccak256(MIGRATE_TAG)`. It is the hash
/// `OperatorRegistry.migrationDigest` wraps ([ADR 042 § Migrate]).
///
/// [ADR 042 § Migrate]: https://github.com/decdn/decdn/blob/main/adr/042-participation-and-capacity-burn.md#migrate
fn acceptance_message(
    chain_id: u64,
    registry: Address,
    old_operator: Address,
    new_operator: Address,
    terms_hash: B256,
) -> B256 {
    let tag = keccak256(MIGRATE_TAG);
    keccak256(
        (
            tag,
            U256::from(chain_id),
            registry,
            old_operator,
            new_operator,
            terms_hash,
        )
            .abi_encode_params(),
    )
}

/// Sign `message`, an [`acceptance_message`], with the new key as an EIP-191
/// personal message. `sign_message` adds the wrap that the registry checks
/// the signature against.
async fn sign_acceptance<S: Signer + Sync>(signer: &S, message: B256) -> anyhow::Result<Bytes> {
    let signature = signer
        .sign_message(message.as_slice())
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
             migrated, and the registry not paused; the acceptance must name the registry's \
             chain (`--chain-id` or `blockchain.chain_id`) and its current operator terms. \
             Re-run this command to re-read the state: it names what no longer fits, such as a \
             `decdn` build whose terms are out of date",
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
pub(crate) fn write_disclosure(
    w: &mut dyn io::Write,
    p: &Plan,
    assignment: Option<Address>,
) -> io::Result<()> {
    writeln!(
        w,
        "About to migrate node {:#x} from {:#x} to {:#x} in one `migrate` transaction.",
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
        "Tenure restarts at the current epoch, and the new address's governance weight builds up \
         from the next one. {:#x} can never register again.",
        p.old_operator,
    )?;
    match assignment {
        Some(at) => writeln!(
            w,
            "Then each namespace that seats the old address as an origin moves the seat to the \
             new address: one `pruneInactiveOrigin` each, through OriginAssignment {at:#x}."
        )?,
        None => writeln!(
            w,
            "No OriginAssignment address is set, so no origin seat moves. If this node is an \
             origin, its namespaces lose it until the seats move: pass \
             --origin-assignment-address <ADDR> or set blockchain.origin_assignment_address."
        )?,
    }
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
    // Any transaction this run sent that may have taken effect: the `migrate`,
    // or a prune on a re-run that only moves seats.
    let submitted = tx.is_some() || seats.any_landed();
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
            "seats": seats.seats.as_ref().map(|list| {
                list.iter()
                    .map(|(namespace, outcome)| {
                        serde_json::json!({
                            "namespace": namespace,
                            "state": outcome.label(),
                            "tx": outcome.tx().map(|h| format!("{h:#x}")),
                        })
                    })
                    .collect::<Vec<_>>()
            }),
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
    match &seats.seats {
        None => writeln!(w, "seat_namespaces=unread")?,
        Some(list) => {
            let namespaces: Vec<u64> = list.iter().map(|(namespace, _)| *namespace).collect();
            writeln!(w, "seat_namespaces={}", format_namespaces(&namespaces))?;
            for (namespace, outcome) in list {
                match outcome.tx() {
                    Some(h) => writeln!(
                        w,
                        "  namespace={namespace} state={} tx={h:#x}",
                        outcome.label()
                    )?,
                    None => writeln!(w, "  namespace={namespace} state={}", outcome.label())?,
                }
            }
        }
    }
    writeln!(w, "submitted={submitted} dry_run={dry_run}")
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]
mod tests;
