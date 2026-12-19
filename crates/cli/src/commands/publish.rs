//! `decdn publish` — origin-publisher control plane (issues #1029 / #1491).
//!
//! Submits the `PublisherRegistry` / `OriginAssignment` writes that create
//! namespaces and then seat or unseat a publisher's authorized origins. A
//! `VETTER_ROLE` holder on the installed vetting policy (an operator, a sign-up
//! service, a multisig, or governance) decides off-chain whether to vet the
//! wallet and gives the publisher a signed approval, which `vet` submits. After
//! that, `assign` and `revoke` take effect in the transaction that carries them
//! (ADR 011 § Origin Assignment Authority).
//! Content is bound to a namespace off-chain by the requester at fetch time
//! (ADR 002 § Hash-to-namespace association), so there is no per-hash on-chain
//! claim. Mirrors the
//! on-chain-write pattern of `super::register`: resolve chain coordinates and
//! parse the target contract address, then — on the submit path only — load
//! the keystore signer, build a wallet-filled provider, submit, and print a
//! JSON or `key=value` receipt. `--dry-run` stops after resolution: it loads
//! no keystore and sends no transaction, printing just the resolved parameters.
//! `point` touches no chain: it signs a namespace pointer
//! (`super::gateway::pointer`) under the resolved chain id and registry and
//! `PUT`s it to a public gateway, which reads the namespace's owner on-chain
//! itself.

use std::io;
// For `flush` on the stdout lock: a `LineWriter` can buffer a partial write and
// fail at drop, where the error is unobservable.
use std::io::Write as _;
use std::path::Path;

use alloy::primitives::{Address, B256, Bytes, U256};
use alloy::providers::Provider;
use alloy::signers::local::PrivateKeySigner;
use alloy::sol_types::SolEvent;
use anyhow::Context;
use decdn_client::uri::{DecdnUri, UriTarget};
use decdn_common::cli;
use decdn_incentive::origin_assignment::{ManualVettingPolicy, OriginAssignment};
use decdn_incentive::publisher_registry::PublisherRegistry;
use decdn_incentive::tx::SendOutcome;

use crate::commands::chain_ctx;
use crate::commands::chain_ctx::ResolvedPublish;
use crate::commands::gateway::pointer::{SignedPointer, pointer_domain};

/// Entry point for `decdn publish`.
pub async fn publish_dispatch(
    args: &cli::PublishArgs,
    global_config: Option<&Path>,
) -> anyhow::Result<()> {
    match &args.command {
        cli::PublishCommand::Namespace(ns) => match &ns.command {
            cli::NamespaceCommand::Create(a) => namespace_create(a, global_config).await,
        },
        cli::PublishCommand::Vet(a) => vet(a, global_config).await,
        cli::PublishCommand::Assign(a) => assign(a, global_config).await,
        cli::PublishCommand::Revoke(a) => revoke(a, global_config).await,
        cli::PublishCommand::Point(a) => point(a, global_config).await,
    }
}

/// Resolve the publisher coordinates and parse the `PublisherRegistry`
/// address. Used by `namespace create`; the signer and provider are built on
/// the submit path by [`signer_and_provider`].
fn registry_ctx(
    chain: &cli::PublishChainArgs,
    global_config: Option<&Path>,
) -> anyhow::Result<(ResolvedPublish, Address)> {
    let config_path = chain.common.config.as_deref().or(global_config);
    let file = chain_ctx::load_config(config_path)?.file;
    let resolved = chain_ctx::resolve_publish(chain, &file)?;
    let registry = resolved.publisher_registry_address.ok_or_else(|| {
        anyhow::anyhow!(
            "publisher_registry_address not set (pass \
             --publisher-registry-address or set \
             blockchain.publisher_registry_address)"
        )
    })?;
    Ok((resolved, registry))
}

/// Resolve the publisher coordinates and parse the `OriginAssignment` address.
/// The `assign` parallel of [`registry_ctx`]; the signer and provider are built
/// on the submit path by [`signer_and_provider`].
fn assignment_ctx(
    chain: &cli::PublishChainArgs,
    global_config: Option<&Path>,
) -> anyhow::Result<(ResolvedPublish, Address)> {
    let config_path = chain.common.config.as_deref().or(global_config);
    let file = chain_ctx::load_config(config_path)?.file;
    let resolved = chain_ctx::resolve_publish(chain, &file)?;
    let origin_assignment = resolved.origin_assignment_address.ok_or_else(|| {
        anyhow::anyhow!(
            "origin_assignment_address not set (pass --origin-assignment-address \
             or set blockchain.origin_assignment_address)"
        )
    })?;
    Ok((resolved, origin_assignment))
}

/// Preflight the RPC network, decrypt the keystore signer, and build the
/// wallet-filled provider — the byte-identical submit preamble shared by every
/// submitting subcommand. Called only on the submit path
/// (never a dry run), so it always decrypts. The network is verified *before*
/// touching secrets, so a wrong `--rpc-url` fails here rather than after an
/// interactive password prompt + scrypt KDF.
///
/// Returns owned `(signer, provider)`: `build_provider` clones the signer into
/// the wallet (`+ use<>`), so the provider borrows nothing and the caller can
/// hold both as independent locals.
async fn signer_and_provider(
    resolved: &ResolvedPublish,
    chain: &cli::PublishChainArgs,
) -> anyhow::Result<(PrivateKeySigner, impl Provider + Clone)> {
    decdn_client::provider::ensure_chain_id(
        &resolved.rpc_url,
        resolved.chain_id,
        "--chain-id/config (--rpc-url)",
    )
    .await?;
    let signer = chain_ctx::load_operator_signer(&chain.common, &resolved.keystore).await?;
    let provider =
        decdn_client::provider::build_provider(&resolved.rpc_url, resolved.chain_id, &signer)?;
    Ok((signer, provider))
}

/// Reject duplicate operator addresses before submitting — the contract
/// reverts `DuplicateOperator` (`OriginAssignment.addOrigin`) on an operator
/// that is already seated, so failing fast on the client saves the gas of a
/// doomed transaction *and* stops a duplicate from stranding the run half-way
/// through the per-operator loop.
fn ensure_unique_operators(ops: &[Address]) -> anyhow::Result<()> {
    let mut seen = std::collections::HashSet::with_capacity(ops.len());
    for op in ops {
        if !seen.insert(*op) {
            anyhow::bail!("duplicate operator address: {op:#x}");
        }
    }
    Ok(())
}

// -------------------------------------------------------------------------
// namespace create
// -------------------------------------------------------------------------

/// The outcome of `namespace create`'s single transaction — the five mutually
/// exclusive states as one value, so text and JSON rendering derive from one
/// source of truth and cannot contradict each other. Modeled
/// on [`SeatOutcome`]: an illegal combination (a hash on a dry run, a `created`
/// with no hash) is unrepresentable rather than merely unreached.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NamespaceStatus {
    /// `--dry-run`: nothing was sent, and no keystore was loaded.
    DryRun,
    /// Nothing was minted: the node rejected the send before broadcast. Distinct
    /// from `Reverted` (which mined) and `MaybeBroadcast` (whose fate is unknown).
    Failed,
    /// A send whose broadcast is unknown: the send request itself failed in
    /// transport (timeout, reset, 5xx), or the node gave an answer
    /// [`decdn_incentive::tx::send_broadcast_unknown`] reads as uncertain.
    /// The transaction may have
    /// minted a namespace, but no hash was captured, so the outcome is unknown
    /// and a blind retry can mint a second namespace (#1577).
    MaybeBroadcast,
    /// The transaction was broadcast but its receipt was unreadable, so a
    /// namespace may or may not exist. Keeps the hash — the only handle on it.
    InFlight(B256),
    /// Mined, but the call reverted: it burned gas and minted nothing. Keeps its
    /// hash as a permanent handle, so a gas-reconciling consumer can find it —
    /// distinct from `Failed`, which never broadcast (#1550).
    Reverted(B256),
    /// `createNamespace` confirmed. `id` is `None` only when the receipt carried
    /// no decodable `NamespaceCreated` log; the tx hash is then the sole handle
    /// on the live namespace, so it is never dropped.
    Created { tx: B256, id: Option<u64> },
}

impl NamespaceStatus {
    /// The transaction hash, for any state that has one.
    const fn tx(self) -> Option<B256> {
        match self {
            Self::InFlight(hash) | Self::Reverted(hash) | Self::Created { tx: hash, .. } => {
                Some(hash)
            }
            Self::DryRun | Self::Failed | Self::MaybeBroadcast => None,
        }
    }

    /// The minted namespace id, known only when the create confirmed and its
    /// `NamespaceCreated` log decoded. `Some` therefore implies `status ==
    /// "created"`, which is the invariant a `--json` consumer relies on.
    const fn namespace_id(self) -> Option<u64> {
        match self {
            Self::Created { id, .. } => id,
            Self::DryRun
            | Self::Failed
            | Self::MaybeBroadcast
            | Self::InFlight(_)
            | Self::Reverted(_) => None,
        }
    }

    /// Whether the transaction was broadcast, for the `submitted` field:
    /// `Some(true)`/`Some(false)` when it is known, and `None` for
    /// `MaybeBroadcast`, where it is exactly what cannot be answered. A flat
    /// `false` there is the #1577 lie.
    const fn submitted(self) -> Option<bool> {
        match self {
            Self::MaybeBroadcast => None,
            Self::InFlight(_) | Self::Reverted(_) | Self::Created { .. } => Some(true),
            Self::DryRun | Self::Failed => Some(false),
        }
    }

    /// The `status=` token in the receipt.
    const fn label(self) -> &'static str {
        match self {
            Self::DryRun => "dry_run",
            Self::Failed => "failed",
            Self::MaybeBroadcast => "maybe_broadcast",
            Self::InFlight(_) => "unknown",
            Self::Reverted(_) => "reverted",
            Self::Created { .. } => "created",
        }
    }
}

/// The `submitted=` token for a single-tx text receipt whose transaction has no
/// hash: a definite `true`/`false`, or `unknown` for a send failure whose
/// broadcast cannot be determined.
const fn submitted_token(submitted: Option<bool>) -> &'static str {
    match submitted {
        Some(true) => "true",
        Some(false) => "false",
        None => "unknown",
    }
}

/// Result of `namespace create`. `operator` is `None` on a dry run (which loads
/// no keystore, so the signer address is unknown).
pub(crate) struct NamespaceOutcome {
    pub(crate) operator: Option<Address>,
    pub(crate) registry: Address,
    pub(crate) status: NamespaceStatus,
}

pub(crate) fn write_namespace_outcome(
    w: &mut impl io::Write,
    o: &NamespaceOutcome,
    json: bool,
) -> io::Result<()> {
    let tx = o.status.tx();
    let namespace_id = o.status.namespace_id();
    if json {
        let value = serde_json::json!({
            "submitted": o.status.submitted(),
            "tx": tx.map(|h| format!("{h:#x}")),
            "operator": o.operator.map(|a| format!("{a:#x}")),
            "publisher_registry": format!("{:#x}", o.registry),
            "namespace_id": namespace_id,
            "status": o.status.label(),
        });
        return writeln!(w, "{value}");
    }
    if let Some(op) = o.operator {
        writeln!(w, "operator={op:#x}")?;
    }
    writeln!(w, "publisher_registry={:#x}", o.registry)?;
    // Its own line, like `ready_at`: the id is absent whenever it could not be
    // decoded, and `status` + `tx` still have to print without it.
    if let Some(id) = namespace_id {
        writeln!(w, "namespace_id={id}")?;
    }
    match tx {
        Some(h) => writeln!(w, "status={} tx={h:#x}", o.status.label()),
        None => writeln!(
            w,
            "status={} submitted={}",
            o.status.label(),
            submitted_token(o.status.submitted())
        ),
    }
}

async fn namespace_create(
    args: &cli::NamespaceCreateArgs,
    global_config: Option<&Path>,
) -> anyhow::Result<()> {
    let (resolved, registry) = registry_ctx(&args.chain, global_config)?;
    let dry_run = args.chain.common.dry_run;
    let mut operator = None;
    let mut status = NamespaceStatus::DryRun;
    // `Ok` on the dry-run path: nothing was sent, so there is nothing to decode
    // and nothing to report as failed. The 0 is never read — only `created.err()`
    // is — which matters because 0 is the registry's reserved "no namespace" id,
    // so it would be a plausible-looking lie if it ever reached the receipt.
    let mut created: anyhow::Result<u64> = Ok(0);

    if !dry_run {
        // The keystore is decrypted only when actually submitting — a dry run
        // needs no secrets.
        let (signer, provider) = signer_and_provider(&resolved, &args.chain).await?;
        operator = Some(signer.address());
        let contract = PublisherRegistry::new(registry, &provider);
        let mut recorded = SendOutcome::NotSent;
        let sent = decdn_incentive::tx::send_for_receipt(
            contract.createNamespace(),
            "createNamespace",
            Some("check the RPC, gas, and the registry address"),
            &mut recorded,
        )
        .await;

        status = match sent {
            // Every decode failure below happens AFTER the namespace exists
            // on-chain, so it must not short-circuit the receipt — the tx hash is
            // the only handle the publisher has on a namespace whose id was lost,
            // and a blind retry mints a second one. The receipt's hash always exists on a
            // confirmed create, so `Created` carries it unconditionally.
            Ok(receipt) => {
                created = decode_created_namespace(&receipt);
                NamespaceStatus::Created {
                    tx: receipt.transaction_hash,
                    id: created.as_ref().ok().copied(),
                }
            }
            Err(err) => {
                created = Err(err);
                // `recorded` already distinguishes the failure shapes: a broadcast
                // whose receipt was unreadable (`InFlight`, keeps its hash), a
                // send whose broadcast is unknown and may still have minted
                // (`MaybeBroadcast`), a confirmed revert (`Reverted`, minted
                // nothing but kept its hash), or a clean rejection (`Rejected` →
                // `Failed`).
                match recorded {
                    SendOutcome::InFlight(hash) => NamespaceStatus::InFlight(hash),
                    SendOutcome::Reverted(hash) => NamespaceStatus::Reverted(hash),
                    SendOutcome::MaybeBroadcast => NamespaceStatus::MaybeBroadcast,
                    SendOutcome::Rejected | SendOutcome::Confirmed(_) | SendOutcome::NotSent => {
                        NamespaceStatus::Failed
                    }
                }
            }
        };
    }

    let outcome = NamespaceOutcome {
        operator,
        registry,
        status,
    };
    let mut out = io::stdout().lock();
    // `flush` explicitly: `Stdout` is a `LineWriter`, so a partial write can
    // buffer the tail and fail at `drop`, where the result is unobservable — a
    // truncated receipt reported as a clean one.
    let write_err = write_namespace_outcome(&mut out, &outcome, args.chain.common.json)
        .and_then(|()| out.flush())
        .err();
    drop(out);
    let context = namespace_failure_context(outcome.status);
    propagate(
        created.err().map(|err| match context {
            Some(note) => err.context(note),
            None => err,
        }),
        write_err,
        "failed to write namespace-create output",
        &single_tx_receipt(
            outcome
                .status
                .namespace_id()
                .map(|id| format!("namespace_id={id}")),
            outcome.status.tx(),
        ),
    )
}

/// Extra guidance to attach to a `namespace create` failure, or `None` when the
/// underlying error already says everything true.
///
/// A namespace cannot be un-created, so an operator who retries blind mints a
/// second one while the first stays owned with its id still unrecovered. That
/// warning is only honest once something reached the chain: a rejected send
/// minted nothing and has no hash to point at.
const fn namespace_failure_context(status: NamespaceStatus) -> Option<&'static str> {
    match status {
        NamespaceStatus::InFlight(_) => Some(
            "the transaction was broadcast — check the tx above before re-running, since a \
             create that landed already minted a namespace",
        ),
        // A send whose broadcast is unknown may have minted too, but has no hash
        // to point at, so the note sends the operator to this signer's own
        // transactions.
        NamespaceStatus::MaybeBroadcast => Some(
            "the send returned no tx hash, but the transaction may be in a mempool — check \
             this signer's pending and mined transactions before re-running, since a create that \
             landed already minted a namespace",
        ),
        // Names a log query rather than the receipt's own log, and deliberately
        // not `ownerOf`. `ownerOf` maps id → owner, so it needs the very id that
        // was lost — it can confirm a guess, never produce one. An owner-filtered
        // `eth_getLogs` can: `createNamespace` emits `NamespaceCreated`
        // unconditionally and indexes both parameters, so the id arrives in a
        // topic with no data decode. That holds for every failure this note rides
        // along with, including a receipt that came back without the log — the
        // log is still on-chain, it just was not in what the RPC returned.
        NamespaceStatus::Created { .. } => Some(
            "the namespace exists and is owned by the signer — recover its id by filtering the \
             registry's NamespaceCreated logs for this signer rather than re-running, which \
             mints a second namespace",
        ),
        // A rejected send or a confirmed revert minted nothing.
        NamespaceStatus::DryRun | NamespaceStatus::Failed | NamespaceStatus::Reverted(_) => None,
    }
}

/// Pull the minted id out of a confirmed `createNamespace` receipt.
///
/// The id comes from the emitted event: the return value is not in a receipt,
/// and a static pre-call would race a concurrent create (`_nextNamespaceId` is
/// global across publishers).
///
/// Match on `topic0` first, then decode, so a log that IS `NamespaceCreated` but
/// whose payload does not match reports a decode failure instead of vanishing
/// into "no such log". That covers an `indexed` change, which leaves the
/// signature hash untouched; a drift that renames the event or changes a
/// parameter type changes the hash itself and lands in the missing-log arm
/// below, which says so.
///
/// Split out so the caller can print its receipt before propagating any of these
/// failures, all of which happen after the namespace has already been minted.
fn decode_created_namespace(
    receipt: &alloy::rpc::types::TransactionReceipt,
) -> anyhow::Result<u64> {
    let created = receipt
        .inner
        .logs()
        .iter()
        .find(|log| log.topic0() == Some(&PublisherRegistry::NamespaceCreated::SIGNATURE_HASH))
        .context(
            "createNamespace succeeded on-chain but its receipt carried no NamespaceCreated \
             log — either the RPC returned an incomplete receipt, or an ABI drift changed the \
             event signature (the namespace id could not be recovered; check the tx on a block \
             explorer)",
        )?
        .log_decode::<PublisherRegistry::NamespaceCreated>()
        .context(
            "createNamespace emitted a NamespaceCreated log that failed to decode (ABI \
             mismatch between this CLI and the deployed PublisherRegistry?)",
        )?;
    u64::try_from(created.inner.data.namespaceId)
        .context("namespace id exceeds u64 (unexpected on this chain)")
}

/// Return the on-chain failure if there was one, otherwise the stdout-write
/// failure, otherwise success.
///
/// The order is the point: a broken pipe must never outrank — and so hide — a
/// chain error the operator has to act on. Printing the receipt first is what
/// makes a partial or ambiguous on-chain effect recoverable, and that guarantee
/// is worthless if the write's own `?` returns before the real error is built.
///
/// `receipt` carries that same guarantee across the one case where printing
/// first is not enough: the write itself failed, so whatever the command learned
/// on-chain never reached stdout. It rides in the error context instead, which
/// goes to stderr — a different descriptor, still writable when stdout is a
/// closed pipe or a full disk. Without it, `cmd | head -1` can mint a namespace
/// and report only that the output could not be written.
fn propagate(
    chain_err: Option<anyhow::Error>,
    write_err: Option<io::Error>,
    write_context: &'static str,
    receipt: &str,
) -> anyhow::Result<()> {
    match (chain_err, write_err) {
        (Some(err), None) => Err(err),
        // `anyhow` renders the outermost context first, so this wording has to
        // lead with the chain failure — the write error is the aside, not the
        // headline.
        (Some(err), Some(w)) => Err(err.context(format!(
            "the command failed on-chain (cause below), and its receipt could not be written \
             to stdout ({receipt}): {w}"
        ))),
        (None, Some(w)) => {
            Err(anyhow::Error::from(w).context(format!("{write_context} ({receipt})")))
        }
        (None, None) => Ok(()),
    }
}

/// The receipt facts for a command that submits exactly ONE transaction, in the
/// shape [`propagate`] needs them: what landed, and the hash that is its handle.
///
/// `decoded` is the command's own decoded value (`namespace_id=9`,
/// `ready_at=…`), already rendered, or `None` when there was nothing to decode
/// or the decode is what failed.
fn single_tx_receipt(decoded: Option<String>, tx: Option<B256>) -> String {
    match (decoded, tx) {
        (Some(d), Some(h)) => format!("{d} tx={h:#x}"),
        (None, Some(h)) => format!("tx={h:#x}"),
        (Some(d), None) => d,
        (None, None) => "nothing was sent".to_string(),
    }
}

// -------------------------------------------------------------------------
// assign (instant, one addOrigin per operator)
// -------------------------------------------------------------------------

/// The `addOrigin` failure hint: every guard the contract applies, led by the one
/// a publisher hits first. `removeOrigin` has its own, since none of the operator
/// guards below apply to unseating.
const ADD_ORIGIN_HINT: &str = "the signer must be a vetted publisher (see `decdn publish vet`) \
     and own the namespace; the operator must \
     be a registered node, not blacklisted, not already seated, and must fit under \
     the per-namespace origin cap";

/// What happened to one operator in the seating loop.
///
/// Seating is one transaction per operator, so a run that stops half-way leaves
/// the namespace genuinely part-seated. The receipt has to say which operators
/// are live, which definitely are not, and — the case that matters most — which
/// one was broadcast without a readable outcome, because that one must not be
/// blindly re-sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SeatOutcome {
    /// The `addOrigin` transaction confirmed. The operator is authorized.
    Seated(B256),
    /// The transaction was broadcast but its outcome could not be read (the
    /// receipt fetch failed, or no receipt arrived within
    /// `decdn_incentive::tx::RECEIPT_TIMEOUT`). It may still confirm. `send_for_receipt` records
    /// the hash before awaiting the receipt precisely so this case can carry it.
    InFlight(B256),
    /// Mined, but the transaction reverted: it burned gas and did not seat the
    /// operator. Keeps its hash as a permanent handle — distinct from `Failed`,
    /// which never broadcast (#1550).
    Reverted(B256),
    /// The send request itself failed in transport, or the node gave an
    /// answer [`decdn_incentive::tx::send_broadcast_unknown`] reads as
    /// uncertain, so whether it broadcast is unknown and no hash was captured.
    /// Re-sending can double-submit, so this is distinct from `Failed` (#1577).
    MaybeBroadcast,
    /// The node rejected the send — nothing was ever broadcast. The usual shape,
    /// since the `addOrigin` guards surface from the pre-flight gas estimate.
    Failed,
    /// The loop stopped before this operator was tried.
    NotAttempted,
}

impl SeatOutcome {
    /// Derive a seat's outcome from the `send_for_receipt` result and the
    /// [`SendOutcome`] it recorded. `Ok` always carries the confirmed hash from
    /// the receipt; the `Err` arms map straight across from `send`.
    const fn from_send(
        sent: &anyhow::Result<alloy::rpc::types::TransactionReceipt>,
        recorded: SendOutcome,
    ) -> Self {
        match sent {
            Ok(receipt) => Self::Seated(receipt.transaction_hash),
            Err(_) => match recorded {
                SendOutcome::InFlight(h) => Self::InFlight(h),
                SendOutcome::Reverted(h) => Self::Reverted(h),
                SendOutcome::MaybeBroadcast => Self::MaybeBroadcast,
                // A rejected send, or the unreachable `Confirmed`/`NotSent` on an
                // `Err`: nothing the operator can chase, so `Failed`.
                SendOutcome::Rejected | SendOutcome::Confirmed(_) | SendOutcome::NotSent => {
                    Self::Failed
                }
            },
        }
    }

    /// The transaction hash, for any state that captured one.
    const fn tx(self) -> Option<B256> {
        match self {
            Self::Seated(hash) | Self::InFlight(hash) | Self::Reverted(hash) => Some(hash),
            Self::MaybeBroadcast | Self::Failed | Self::NotAttempted => None,
        }
    }

    /// The `state=` token in the receipt.
    const fn label(self) -> &'static str {
        match self {
            Self::Seated(_) => "seated",
            Self::InFlight(_) => "in_flight",
            Self::Reverted(_) => "reverted",
            Self::MaybeBroadcast => "maybe_broadcast",
            Self::Failed => "failed",
            Self::NotAttempted => "not_attempted",
        }
    }

    /// Whether this seat's outcome is uncertain — a broadcast whose receipt could
    /// not be read, or a send whose broadcast is unknown. Either is a state the
    /// operator must resolve before re-running, so it outranks every other status
    /// in [`AssignOutcome::status`].
    const fn is_uncertain(self) -> bool {
        matches!(self, Self::InFlight(_) | Self::MaybeBroadcast)
    }
}

/// Receipt for `publish assign`.
///
/// `seats` carries every requested operator in the order given, each paired with
/// what happened to it — one entry per operator, always, so the receipt cannot
/// misattribute a transaction or silently omit an operator. `dry_run` is a field
/// rather than inferred from the absence of transactions because "nothing was
/// sent" and "the first send failed" are different answers that both leave zero
/// seats — the same reason `RevokeOutcome` carries it too.
pub(crate) struct AssignOutcome {
    pub(crate) operator: Option<Address>,
    pub(crate) origin_assignment: Address,
    pub(crate) namespace_id: u64,
    pub(crate) seats: Vec<(Address, SeatOutcome)>,
    pub(crate) dry_run: bool,
}

impl AssignOutcome {
    fn seated_count(&self) -> usize {
        self.seats
            .iter()
            .filter(|(_, s)| matches!(s, SeatOutcome::Seated(_)))
            .count()
    }

    /// `dry_run` before anything is sent; `unknown` whenever a transaction was
    /// broadcast without a readable outcome (it outranks everything else — it is
    /// the state the operator must resolve before re-running); then `seated`,
    /// `failed`, or `partial` by how many seats landed.
    fn status(&self) -> &'static str {
        if self.dry_run {
            return "dry_run";
        }
        if self.seats.iter().any(|(_, s)| s.is_uncertain()) {
            return "unknown";
        }
        // `0` first: an empty `seats` would otherwise satisfy `n == len` and
        // report every operator seated when none were.
        match self.seated_count() {
            0 => "failed",
            n if n == self.seats.len() => "seated",
            _ => "partial",
        }
    }
}

pub(crate) fn write_assign_outcome(
    w: &mut impl io::Write,
    o: &AssignOutcome,
    json: bool,
) -> io::Result<()> {
    if json {
        let value = serde_json::json!({
            "submitted": o.seats.iter().any(|(_, s)| s.tx().is_some()),
            "operator": o.operator.map(|a| format!("{a:#x}")),
            "origin_assignment": format!("{:#x}", o.origin_assignment),
            "namespace_id": o.namespace_id,
            "operators": o.seats.iter().map(|(a, _)| format!("{a:#x}")).collect::<Vec<_>>(),
            "origins": o.seats.iter().map(|(a, s)| serde_json::json!({
                "operator": format!("{a:#x}"),
                "tx": s.tx().map(|h| format!("{h:#x}")),
                "state": s.label(),
            })).collect::<Vec<_>>(),
            "status": o.status(),
        });
        return writeln!(w, "{value}");
    }
    if let Some(op) = o.operator {
        writeln!(w, "operator={op:#x}")?;
    }
    writeln!(w, "origin_assignment={:#x}", o.origin_assignment)?;
    writeln!(w, "namespace_id={}", o.namespace_id)?;
    writeln!(w, "operators={}", o.seats.len())?;
    for (a, seat) in &o.seats {
        match seat.tx() {
            Some(tx) => writeln!(w, "  operator={a:#x} tx={tx:#x} state={}", seat.label())?,
            None => writeln!(w, "  operator={a:#x} state={}", seat.label())?,
        }
    }
    if o.dry_run {
        writeln!(w, "status=dry_run submitted=false")
    } else {
        writeln!(w, "status={} seated={}", o.status(), o.seated_count())
    }
}

async fn assign(args: &cli::AssignArgs, global_config: Option<&Path>) -> anyhow::Result<()> {
    let (resolved, oa_addr) = assignment_ctx(&args.chain, global_config)?;
    let operators = args
        .operators
        .iter()
        .map(|s| chain_ctx::parse_address(s, "operator"))
        .collect::<anyhow::Result<Vec<Address>>>()?;
    ensure_unique_operators(&operators)?;

    let mut outcome = AssignOutcome {
        operator: None,
        origin_assignment: oa_addr,
        namespace_id: args.namespace,
        seats: Vec::with_capacity(operators.len()),
        dry_run: args.chain.common.dry_run,
    };

    // Seed one slot per requested operator up front, so "one entry per operator,
    // in order" is a property of this line rather than of the loop's bookkeeping.
    // The loop only ever OVERWRITES a slot — it cannot drop, duplicate, or
    // reorder an operator, and everything it never reaches stays `NotAttempted`.
    outcome.seats = operators
        .iter()
        .map(|a| (*a, SeatOutcome::NotAttempted))
        .collect();

    // Seating is a per-operator delta, so a set of N operators is N
    // transactions. They run in the order given and stop at the first failure:
    // the remaining operators are usually doomed for the same reason (an
    // unvetted signer, a namespace the signer does not own), and continuing
    // would burn gas to collect the identical error N times.
    let mut failure = None;
    if !outcome.dry_run {
        let (signer, provider) = signer_and_provider(&resolved, &args.chain).await?;
        outcome.operator = Some(signer.address());
        let contract = OriginAssignment::new(oa_addr, &provider);
        for (operator, seat) in &mut outcome.seats {
            let mut recorded = SendOutcome::NotSent;
            let sent = decdn_incentive::tx::send_for_receipt(
                contract.addOrigin(U256::from(args.namespace), *operator),
                "addOrigin",
                Some(ADD_ORIGIN_HINT),
                &mut recorded,
            )
            .await;
            // `from_send` keeps the two uncertain shapes (`in_flight`,
            // `maybe_broadcast`) and the mined revert distinct from a clean
            // rejection, so the receipt never tells an operator to blindly
            // re-send a transaction that may still be pending (#1550, #1577).
            *seat = SeatOutcome::from_send(&sent, recorded);
            if let Err(err) = sent {
                failure = Some((*operator, err));
                break;
            }
        }
    }

    // Print BEFORE propagating: the seats that already landed are on-chain, and
    // an operator who only sees the error has no way to tell which.
    let mut out = io::stdout().lock();
    let write_err = write_assign_outcome(&mut out, &outcome, args.chain.common.json)
        .and_then(|()| out.flush())
        .err();
    drop(out);

    // Every seat that reached the chain, so a lost receipt still names them: this
    // command's whole hazard is not knowing which operators are already live.
    let seats = outcome
        .seats
        .iter()
        .filter_map(|(operator, seat)| seat.tx().map(|h| format!("{operator:#x}={h:#x}")))
        .collect::<Vec<_>>()
        .join(" ");
    let receipt = if seats.is_empty() {
        "nothing was sent".to_string()
    } else {
        seats
    };

    let chain_err = failure.map(|(operator, err)| {
        err.context(format!(
            "addOrigin failed for operator {operator:#x} after seating {} of {} (the seated \
             operators are live; once the cause is fixed, re-run with the operators marked \
             failed or not_attempted, and check any marked in_flight or maybe_broadcast — the \
             first on a block explorer, the second among this signer's own pending and mined \
             transactions — before re-sending them)",
            outcome.seated_count(),
            outcome.seats.len(),
        ))
    });
    propagate(
        chain_err,
        write_err,
        "failed to write assign output",
        &receipt,
    )
}

// -------------------------------------------------------------------------
// vet
// -------------------------------------------------------------------------

/// The length of an ECDSA signature as `r || s || v`.
const SIGNATURE_LEN: usize = 65;

/// Parse a `Vetting` signature: `0x`-prefixed hex of exactly
/// [`SIGNATURE_LEN`] bytes. Failing here saves the gas of a claim that is
/// certain to revert.
pub(crate) fn parse_vetting_signature(s: &str) -> anyhow::Result<Bytes> {
    let sig: Bytes = s
        .parse()
        .with_context(|| format!("invalid --signature {s:?}: expected 0x-prefixed hex"))?;
    anyhow::ensure!(
        sig.len() == SIGNATURE_LEN,
        "invalid --signature: expected {SIGNATURE_LEN} bytes, got {}",
        sig.len()
    );
    Ok(sig)
}

/// The outcome of `publish vet`'s single `claimVetting` transaction. Same
/// states as [`RevokeStatus`], plus [`Self::AlreadyVetted`]. No state needs a
/// retry warning: a re-run reads `isVetted` first and sends nothing once the
/// signer is vetted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum VetStatus {
    /// `--dry-run`: nothing was sent, and no keystore was loaded.
    DryRun,
    /// The installed policy's `isVetted` already returns true for the signer,
    /// so nothing was sent.
    AlreadyVetted,
    /// Nothing was sent: a vetting policy read failed, or the node rejected
    /// the send before broadcast.
    Failed,
    /// The send failed in transport, so the transaction may or may not have
    /// been broadcast, and no hash was captured.
    MaybeBroadcast,
    /// Broadcast, but the receipt was unreadable.
    InFlight(B256),
    /// Mined, but the call reverted: the signer is not vetted.
    Reverted(B256),
    /// `claimVetting` confirmed. The signer is vetted.
    Vetted(B256),
}

impl VetStatus {
    /// The transaction hash, for any state that has one.
    const fn tx(self) -> Option<B256> {
        match self {
            Self::InFlight(hash) | Self::Reverted(hash) | Self::Vetted(hash) => Some(hash),
            Self::DryRun | Self::AlreadyVetted | Self::Failed | Self::MaybeBroadcast => None,
        }
    }

    /// Whether the transaction was broadcast; `None` when that is unknown.
    const fn submitted(self) -> Option<bool> {
        match self {
            Self::MaybeBroadcast => None,
            Self::InFlight(_) | Self::Reverted(_) | Self::Vetted(_) => Some(true),
            Self::DryRun | Self::AlreadyVetted | Self::Failed => Some(false),
        }
    }

    /// The `status=` token in the receipt.
    const fn label(self) -> &'static str {
        match self {
            Self::DryRun => "dry_run",
            Self::Failed => "failed",
            Self::MaybeBroadcast => "maybe_broadcast",
            Self::InFlight(_) => "unknown",
            Self::Reverted(_) => "reverted",
            Self::AlreadyVetted | Self::Vetted(_) => "vetted",
        }
    }
}

/// Receipt for `publish vet`.
pub(crate) struct VetOutcome {
    /// The signer, which the approval vets. `None` on a dry run.
    pub(crate) publisher: Option<Address>,
    pub(crate) origin_assignment: Address,
    /// The installed vetting policy the claim went to. `None` on a dry run or
    /// when the lookup failed.
    pub(crate) vetting_policy: Option<Address>,
    pub(crate) status: VetStatus,
}

pub(crate) fn write_vet_outcome(
    w: &mut impl io::Write,
    o: &VetOutcome,
    json: bool,
) -> io::Result<()> {
    let tx = o.status.tx();
    if json {
        let value = serde_json::json!({
            "submitted": o.status.submitted(),
            "tx": tx.map(|h| format!("{h:#x}")),
            "publisher": o.publisher.map(|a| format!("{a:#x}")),
            "origin_assignment": format!("{:#x}", o.origin_assignment),
            "vetting_policy": o.vetting_policy.map(|a| format!("{a:#x}")),
            "status": o.status.label(),
        });
        return writeln!(w, "{value}");
    }
    if let Some(p) = o.publisher {
        writeln!(w, "publisher={p:#x}")?;
    }
    writeln!(w, "origin_assignment={:#x}", o.origin_assignment)?;
    if let Some(p) = o.vetting_policy {
        writeln!(w, "vetting_policy={p:#x}")?;
    }
    match tx {
        Some(h) => writeln!(w, "status={} tx={h:#x}", o.status.label()),
        None => writeln!(
            w,
            "status={} submitted={}",
            o.status.label(),
            submitted_token(o.status.submitted())
        ),
    }
}

async fn vet(args: &cli::VetArgs, global_config: Option<&Path>) -> anyhow::Result<()> {
    let (resolved, oa_addr) = assignment_ctx(&args.chain, global_config)?;
    let signature = parse_vetting_signature(&args.signature)?;

    let mut publisher = None;
    let mut vetting_policy = None;
    let mut status = VetStatus::DryRun;
    let mut chain_err = None;
    if !args.chain.common.dry_run {
        let (signer, provider) = signer_and_provider(&resolved, &args.chain).await?;
        publisher = Some(signer.address());
        status = VetStatus::Failed;
        match OriginAssignment::new(oa_addr, &provider)
            .vettingPolicy()
            .call()
            .await
            .context("read OriginAssignment.vettingPolicy")
        {
            Err(err) => chain_err = Some(err),
            Ok(policy_addr) => {
                vetting_policy = Some(policy_addr);
                let policy = ManualVettingPolicy::new(policy_addr, &provider);
                // `isVetted` is on every `IVettingPolicy`, so this read works
                // whatever policy is installed. A vetted signer needs no claim,
                // and a claim against a policy without `claimVetting` reverts.
                match policy
                    .isVetted(signer.address())
                    .call()
                    .await
                    .context("read isVetted on the vetting policy")
                {
                    Err(err) => chain_err = Some(err),
                    Ok(true) => status = VetStatus::AlreadyVetted,
                    Ok(false) => {
                        (status, chain_err) =
                            claim_vetting(&policy, signer.address(), signature).await;
                    }
                }
            }
        }
    }

    let outcome = VetOutcome {
        publisher,
        origin_assignment: oa_addr,
        vetting_policy,
        status,
    };
    let mut out = io::stdout().lock();
    let write_err = write_vet_outcome(&mut out, &outcome, args.chain.common.json)
        .and_then(|()| out.flush())
        .err();
    drop(out);
    propagate(
        chain_err,
        write_err,
        "failed to write vet output",
        &single_tx_receipt(None, outcome.status.tx()),
    )
}

/// The `claimVetting` failure hint.
const CLAIM_VETTING_HINT: &str = "the signature must be a live Vetting approval for this \
     signer's address from a current VETTER_ROLE holder on the installed vetting policy; an \
     un-vet voids earlier approvals, so ask the vetter for a new one";

/// Send `claimVetting` and map the send to a [`VetStatus`], with the error
/// when it did not confirm.
async fn claim_vetting<P: alloy::providers::Provider>(
    policy: &ManualVettingPolicy::ManualVettingPolicyInstance<P>,
    publisher: Address,
    signature: Bytes,
) -> (VetStatus, Option<anyhow::Error>) {
    let mut send = SendOutcome::NotSent;
    match decdn_incentive::tx::send_for_receipt(
        policy.claimVetting(publisher, signature),
        "claimVetting",
        Some(CLAIM_VETTING_HINT),
        &mut send,
    )
    .await
    {
        Ok(receipt) => (VetStatus::Vetted(receipt.transaction_hash), None),
        Err(err) => {
            let status = match send {
                SendOutcome::InFlight(hash) => VetStatus::InFlight(hash),
                SendOutcome::Reverted(hash) => VetStatus::Reverted(hash),
                SendOutcome::MaybeBroadcast => VetStatus::MaybeBroadcast,
                SendOutcome::Rejected | SendOutcome::Confirmed(_) | SendOutcome::NotSent => {
                    VetStatus::Failed
                }
            };
            (status, Some(err))
        }
    }
}
// -------------------------------------------------------------------------
// revoke
// -------------------------------------------------------------------------

/// The outcome of `publish revoke`'s single transaction — the four mutually
/// exclusive states as one value, the `removeOrigin` parallel of
/// [`NamespaceStatus`]. `Revoked` carries the address the receipt's
/// `OriginRemoved` log names, as `Created` carries the namespace id.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RevokeStatus {
    /// `--dry-run`: nothing was sent, and no keystore was loaded.
    DryRun,
    /// Nothing was unseated: the node rejected the send before broadcast.
    /// Distinct from `Reverted` (mined) and `MaybeBroadcast` (fate unknown).
    Failed,
    /// A send whose broadcast is unknown: the send request itself failed in
    /// transport (timeout, reset, 5xx), or the node gave an answer
    /// [`decdn_incentive::tx::send_broadcast_unknown`] reads as uncertain.
    /// The transaction may have
    /// unseated the named operator or a later address on its `migratedTo`
    /// chain, but no hash was captured, so the outcome is unknown and
    /// re-running can double-submit (#1577).
    MaybeBroadcast,
    /// The transaction was broadcast but its receipt was unreadable, so a seat
    /// on the named operator's chain may or may not remain. Keeps the hash — the only handle
    /// on it.
    InFlight(B256),
    /// Mined, but the call reverted: it burned gas and unseated nothing. Keeps
    /// its hash — distinct from `Failed`, which never broadcast (#1550).
    Reverted(B256),
    /// `removeOrigin` confirmed. The address that held the seat is unseated:
    /// the named operator, or a later address on its `migratedTo` chain.
    /// `unseated` is that address. It is `None` only when the receipt carried
    /// no decodable `OriginRemoved` log; the tx hash is then the handle on the
    /// removal, so it is never dropped.
    Revoked { tx: B256, unseated: Option<Address> },
}

impl RevokeStatus {
    /// The transaction hash, for any state that has one.
    const fn tx(self) -> Option<B256> {
        match self {
            Self::InFlight(hash) | Self::Reverted(hash) | Self::Revoked { tx: hash, .. } => {
                Some(hash)
            }
            Self::DryRun | Self::Failed | Self::MaybeBroadcast => None,
        }
    }

    /// The address that lost the seat, known only when the removal confirmed
    /// and its `OriginRemoved` log decoded. `Some` therefore implies
    /// `status == "revoked"`.
    const fn unseated(self) -> Option<Address> {
        match self {
            Self::Revoked { unseated, .. } => unseated,
            Self::DryRun
            | Self::Failed
            | Self::MaybeBroadcast
            | Self::InFlight(_)
            | Self::Reverted(_) => None,
        }
    }

    /// Whether the transaction was broadcast, for the `submitted` field. `None`
    /// for `MaybeBroadcast`, where it cannot be answered — a flat `false` there
    /// is the #1577 lie.
    const fn submitted(self) -> Option<bool> {
        match self {
            Self::MaybeBroadcast => None,
            Self::InFlight(_) | Self::Reverted(_) | Self::Revoked { .. } => Some(true),
            Self::DryRun | Self::Failed => Some(false),
        }
    }

    /// The `status=` token in the receipt.
    const fn label(self) -> &'static str {
        match self {
            Self::DryRun => "dry_run",
            Self::Failed => "failed",
            Self::MaybeBroadcast => "maybe_broadcast",
            Self::InFlight(_) => "unknown",
            Self::Reverted(_) => "reverted",
            Self::Revoked { .. } => "revoked",
        }
    }
}

/// Receipt for `publish revoke`. One transaction, so the shape is simpler than
/// [`AssignOutcome`] — but it needs the same honesty about a broadcast whose
/// outcome could not be read.
pub(crate) struct RevokeOutcome {
    pub(crate) operator: Option<Address>,
    pub(crate) origin_assignment: Address,
    pub(crate) namespace_id: u64,
    /// The operator the caller named. The address that lost the seat is in
    /// [`RevokeStatus::Revoked`]. It differs from this one when the seat had
    /// moved along this operator's `migratedTo` chain.
    pub(crate) named: Address,
    pub(crate) status: RevokeStatus,
}

pub(crate) fn write_revoke_outcome(
    w: &mut impl io::Write,
    o: &RevokeOutcome,
    json: bool,
) -> io::Result<()> {
    let tx = o.status.tx();
    if json {
        let value = serde_json::json!({
            "submitted": o.status.submitted(),
            "tx": tx.map(|h| format!("{h:#x}")),
            "operator": o.operator.map(|a| format!("{a:#x}")),
            "origin_assignment": format!("{:#x}", o.origin_assignment),
            "namespace_id": o.namespace_id,
            "named_operator": format!("{:#x}", o.named),
            "unseated_operator": o.status.unseated().map(|a| format!("{a:#x}")),
            "status": o.status.label(),
        });
        return writeln!(w, "{value}");
    }
    if let Some(op) = o.operator {
        writeln!(w, "operator={op:#x}")?;
    }
    writeln!(w, "origin_assignment={:#x}", o.origin_assignment)?;
    writeln!(w, "namespace_id={}", o.namespace_id)?;
    writeln!(w, "named_operator={:#x}", o.named)?;
    match o.status {
        RevokeStatus::Revoked {
            unseated: Some(a), ..
        } => writeln!(w, "unseated_operator={a:#x}")?,
        // Confirmed, but the log did not decode: say so rather than let the
        // reader take `named_operator` as the address that lost the seat.
        RevokeStatus::Revoked { unseated: None, .. } => writeln!(w, "unseated_operator=unknown")?,
        RevokeStatus::DryRun
        | RevokeStatus::Failed
        | RevokeStatus::MaybeBroadcast
        | RevokeStatus::InFlight(_)
        | RevokeStatus::Reverted(_) => {}
    }
    match tx {
        Some(h) => writeln!(w, "status={} tx={h:#x}", o.status.label()),
        None => writeln!(
            w,
            "status={} submitted={}",
            o.status.label(),
            submitted_token(o.status.submitted())
        ),
    }
}

async fn revoke(args: &cli::RevokeArgs, global_config: Option<&Path>) -> anyhow::Result<()> {
    let (resolved, oa_addr) = assignment_ctx(&args.chain, global_config)?;
    let named = chain_ctx::parse_address(&args.operator, "operator")?;

    let dry_run = args.chain.common.dry_run;
    let mut operator = None;
    let mut status = RevokeStatus::DryRun;

    // Print before propagating, for the same reason `assign` does: a broadcast
    // whose receipt could not be read leaves the hash set, and a `--json`
    // consumer that only sees the error loses its one handle on the removal.
    let mut chain_err = None;
    if !dry_run {
        let (signer, provider) = signer_and_provider(&resolved, &args.chain).await?;
        operator = Some(signer.address());
        let contract = OriginAssignment::new(oa_addr, &provider);
        let mut send = SendOutcome::NotSent;
        match decdn_incentive::tx::send_for_receipt(
            contract.removeOrigin(U256::from(args.namespace), named),
            "removeOrigin",
            Some(
                "the signer must own the namespace (or hold FOUNDATION_ROLE), and the operator \
                 or an address on its migratedTo chain must currently hold a seat in it",
            ),
            &mut send,
        )
        .await
        {
            Ok(receipt) => {
                let decoded = decode_unseated_operator(&receipt);
                status = RevokeStatus::Revoked {
                    tx: receipt.transaction_hash,
                    unseated: decoded.as_ref().ok().copied(),
                };
                chain_err = decoded.err();
            }
            Err(err) => {
                // `send` distinguishes a broadcast whose receipt was unreadable
                // (`InFlight`), a send whose broadcast is unknown and may have
                // unseated (`MaybeBroadcast`), a confirmed revert (`Reverted`, unseated
                // nothing), and a clean rejection (`Rejected` → `Failed`).
                status = match send {
                    SendOutcome::InFlight(hash) => RevokeStatus::InFlight(hash),
                    SendOutcome::Reverted(hash) => RevokeStatus::Reverted(hash),
                    SendOutcome::MaybeBroadcast => RevokeStatus::MaybeBroadcast,
                    SendOutcome::Rejected | SendOutcome::Confirmed(_) | SendOutcome::NotSent => {
                        RevokeStatus::Failed
                    }
                };
                chain_err = Some(err);
            }
        }
    }

    let outcome = RevokeOutcome {
        operator,
        origin_assignment: oa_addr,
        namespace_id: args.namespace,
        named,
        status,
    };
    let mut out = io::stdout().lock();
    let write_err = write_revoke_outcome(&mut out, &outcome, args.chain.common.json)
        .and_then(|()| out.flush())
        .err();
    drop(out);
    let context = revoke_failure_context(outcome.status);
    propagate(
        chain_err.map(|err| match context {
            Some(note) => err.context(note),
            None => err,
        }),
        write_err,
        "failed to write revoke output",
        &single_tx_receipt(
            outcome
                .status
                .unseated()
                .map(|a| format!("unseated_operator={a:#x}")),
            outcome.status.tx(),
        ),
    )
}

/// The address that lost the seat, from the `OriginAssignment::OriginRemoved`
/// log of a confirmed `removeOrigin` receipt.
///
/// `removeOrigin` follows the named operator's `migratedTo` chain, so this
/// address can differ from the one the caller named. Match on `topic0` first,
/// then decode, for the reason [`decode_created_namespace`] gives.
fn decode_unseated_operator(
    receipt: &alloy::rpc::types::TransactionReceipt,
) -> anyhow::Result<Address> {
    let removed = receipt
        .inner
        .logs()
        .iter()
        .find(|log| log.topic0() == Some(&OriginAssignment::OriginRemoved::SIGNATURE_HASH))
        .context(
            "removeOrigin succeeded on-chain but its receipt carried no OriginRemoved log — \
             either the RPC returned an incomplete receipt, or an ABI drift changed the event \
             signature (the unseated address could not be recovered; check the tx on a block \
             explorer)",
        )?
        .log_decode::<OriginAssignment::OriginRemoved>()
        .context(
            "removeOrigin emitted an OriginRemoved log that failed to decode (ABI mismatch \
             between this CLI and the deployed OriginAssignment?)",
        )?;
    Ok(removed.inner.data.operator)
}

/// Extra guidance to attach to a `revoke` failure, or `None` when the underlying
/// error already says everything true. The parallel of
/// [`namespace_failure_context`].
///
/// A removal that landed changes what a retry does. The retry walks the named
/// operator's `migratedTo` chain again. It reverts `NotAuthorizedOrigin`, which
/// reads like a permissions problem rather than "this already worked", or it
/// unseats a second, later address on the chain. A rejected send or a confirmed
/// revert unseated nothing, so `send_for_receipt`'s own error is complete.
const fn revoke_failure_context(status: RevokeStatus) -> Option<&'static str> {
    match status {
        RevokeStatus::InFlight(_) => Some(
            "the transaction was broadcast — check the tx above before re-running: if the \
             removal landed, a retry reverts NotAuthorizedOrigin or unseats a later address on \
             the operator's migratedTo chain",
        ),
        // A send whose broadcast is unknown may have unseated too, but has no
        // hash to cite.
        RevokeStatus::MaybeBroadcast => Some(
            "the send returned no tx hash, but the transaction may be in a mempool — check \
             this signer's pending and mined transactions before re-running: if the removal \
             landed, a retry reverts NotAuthorizedOrigin or unseats a later address on the \
             operator's migratedTo chain",
        ),
        // The removal landed, and only its log failed to decode.
        RevokeStatus::Revoked { .. } => Some(
            "removeOrigin confirmed and the seat is removed — recover the unseated address from \
             the OriginRemoved log of the tx above rather than re-running, which reverts \
             NotAuthorizedOrigin or unseats a later address on the operator's migratedTo chain",
        ),
        RevokeStatus::DryRun | RevokeStatus::Failed | RevokeStatus::Reverted(_) => None,
    }
}

// -------------------------------------------------------------------------
// point (no transaction: a signed pointer handed to a public gateway)
// -------------------------------------------------------------------------

/// What `publish point` did with the pointer it signed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PointStatus {
    /// `--dry-run`: nothing was signed or sent, and no keystore was loaded.
    DryRun,
    /// The gateway stored the pointer and serves the bundle at `url`.
    Pointed {
        /// The namespace's URL on the gateway.
        url: String,
    },
}

impl PointStatus {
    const fn label(&self) -> &'static str {
        match self {
            Self::DryRun => "dry_run",
            Self::Pointed { .. } => "pointed",
        }
    }

    const fn url(&self) -> Option<&String> {
        match self {
            Self::DryRun => None,
            Self::Pointed { url } => Some(url),
        }
    }
}

/// Receipt for `publish point`. `publisher` is `None` on a dry run, which
/// loads no keystore.
pub(crate) struct PointOutcome {
    pub(crate) publisher: Option<Address>,
    /// The registry the pointer is signed for.
    pub(crate) registry: Address,
    pub(crate) namespace_id: u64,
    /// The bundle's manifest hash.
    pub(crate) root: [u8; 32],
    pub(crate) seq: u64,
    pub(crate) gateway: url::Url,
    pub(crate) status: PointStatus,
}

pub(crate) fn write_point_outcome(
    w: &mut impl io::Write,
    o: &PointOutcome,
    json: bool,
) -> io::Result<()> {
    let submitted = o.status.url().is_some();
    if json {
        let value = serde_json::json!({
            "submitted": submitted,
            "publisher": o.publisher.map(|a| format!("{a:#x}")),
            "publisher_registry": format!("{:#x}", o.registry),
            "namespace_id": o.namespace_id,
            "root": alloy::hex::encode(o.root),
            "seq": o.seq,
            "gateway": o.gateway.as_str(),
            "url": o.status.url(),
            "status": o.status.label(),
        });
        return writeln!(w, "{value}");
    }
    if let Some(publisher) = o.publisher {
        writeln!(w, "publisher={publisher:#x}")?;
    }
    writeln!(w, "publisher_registry={:#x}", o.registry)?;
    writeln!(w, "namespace_id={}", o.namespace_id)?;
    writeln!(w, "root={}", alloy::hex::encode(o.root))?;
    writeln!(w, "seq={}", o.seq)?;
    writeln!(w, "gateway={}", o.gateway)?;
    match o.status.url() {
        Some(url) => writeln!(w, "status={} url={url}", o.status.label()),
        None => writeln!(w, "status={} submitted=false", o.status.label()),
    }
}

/// How long `publish point` waits on the gateway, so a gateway that never
/// answers does not hang a CI job.
const GATEWAY_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// `PUT /_pointer` on `gateway`, which is an origin: a path, query or
/// fragment is refused instead of joined into a URL the gateway does not
/// answer.
///
/// # Errors
///
/// `gateway` is not a bare `http(s)` origin.
fn pointer_endpoint(gateway: &url::Url) -> anyhow::Result<url::Url> {
    anyhow::ensure!(
        matches!(gateway.scheme(), "http" | "https")
            && gateway.host_str().is_some()
            && gateway.path() == "/"
            && gateway.query().is_none()
            && gateway.fragment().is_none(),
        "--gateway must be an http(s) origin with no path, such as https://decdn.link"
    );
    gateway
        .join("_pointer")
        .context("the gateway URL takes no path")
}

/// Sign a pointer from a namespace to a bundle and hand it to a public
/// gateway. The chain id and the `PublisherRegistry` address come from the
/// usual resolution and bind the signature to one deployment; no RPC call is
/// made, the gateway reads the owner itself.
async fn point(args: &cli::PointArgs, global_config: Option<&Path>) -> anyhow::Result<()> {
    let (resolved, registry) = registry_ctx(&args.chain, global_config)?;
    let uri: DecdnUri = args
        .uri
        .parse()
        .with_context(|| format!("{:?} is not a decdn: URI", args.uri))?;
    anyhow::ensure!(
        matches!(uri.target, UriTarget::Bundle),
        "a pointer names a bundle: pass `decdn:<hash>/`, the manifest hash with its trailing slash"
    );
    let seq = args.seq.unwrap_or_else(|| {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_secs())
    });
    let mut outcome = PointOutcome {
        publisher: None,
        registry,
        namespace_id: args.namespace,
        root: uri.hash,
        seq,
        gateway: args.gateway.clone(),
        status: PointStatus::DryRun,
    };
    if !args.chain.common.dry_run {
        let signer =
            chain_ctx::load_operator_signer(&args.chain.common, &resolved.keystore).await?;
        let domain = pointer_domain(resolved.chain_id, registry);
        let pointer = SignedPointer::sign(&signer, args.namespace, uri.hash, seq, &domain)
            .context("sign the pointer")?;
        let endpoint = pointer_endpoint(&args.gateway)?;
        let response = reqwest::Client::builder()
            .timeout(GATEWAY_TIMEOUT)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .context("build the HTTP client")?
            .put(endpoint)
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(serde_json::to_vec(&pointer).context("encode the pointer")?)
            .send()
            .await
            .with_context(|| format!("reach the gateway at {}", args.gateway))?;
        let status = response.status();
        if status.is_redirection() {
            let location = response
                .headers()
                .get(reqwest::header::LOCATION)
                .and_then(|l| l.to_str().ok())
                .unwrap_or("elsewhere");
            anyhow::bail!(
                "the gateway redirected the pointer to {location}: pass the origin it serves \
                 as --gateway"
            );
        }
        let body = response.text().await.unwrap_or_default();
        anyhow::ensure!(
            status == reqwest::StatusCode::CREATED,
            "the gateway refused the pointer: {status} {}",
            body.trim_end()
        );
        let stored: serde_json::Value =
            serde_json::from_str(&body).context("the gateway's answer is not JSON")?;
        let url = stored
            .get("url")
            .and_then(serde_json::Value::as_str)
            .context("the gateway's answer names no url")?
            .to_owned();
        outcome.publisher = Some(signer.address());
        outcome.status = PointStatus::Pointed { url };
    }
    let mut out = io::stdout().lock();
    let write_err = write_point_outcome(&mut out, &outcome, args.chain.common.json)
        .and_then(|()| out.flush())
        .err();
    drop(out);
    propagate(
        None,
        write_err,
        "failed to write point output",
        &format!("namespace_id={} seq={seq}", args.namespace),
    )
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::indexing_slicing)]
mod tests;
