//! G-NODE-07: `decdn node rotate-key --key iroh` — operator key rotation end to
//! end against a real `OperatorRegistry` and a live daemon (#1034).
//!
//! Drives the production CLI binary through the runbook's § iroh node-key
//! rotation only, and asserts the three properties that make rotation safe to
//! perform on a node that is earning:
//!
//! 1. **The binding moves atomically.** `bindNodeId` deletes the old
//!    `nodeId → address` mapping and writes the new one in one transaction, so
//!    the new id is bound the instant the old one stops being. Both directions
//!    are asserted on the raw `addressToNodeId` / `nodeIdToAddress` mappings
//!    rather than on `isActiveNode`, which folds in a liveness flag that has
//!    nothing to do with the binding.
//! 2. **The retired key stops serving and the new one starts.** iroh
//!    authenticates the peer key in the QUIC handshake, so this is checked by
//!    dialing both ids at the same socket.
//! 3. **Money is untouched.** The deposit, declared capacity, tenure
//!    (`participatingSince`), and the open
//!    payment pool all key on the Ethereum address, which does not change — and a
//!    delivery paid for before the rotation still settles on-chain after it.
//!
//! **What the settlement leg does and does not pin.** The node redeems on its
//! own schedule once a claim passes `redeem_threshold_micro_usdc`, so whether
//! the pre-rotation voucher settles before or after the rebinding is a race this
//! journey does not try to win. The journey stops the daemon before the real
//! rotation, as the runbook's "Stop" step does, so the graceful shutdown's final
//! redeem sweep settles whatever the hint path has not sent yet. Asserting the
//! *outcome* after the rotation and restart is what is meaningful and what is
//! stable: the operator can still redeem vouchers signed against the old
//! identity. A second paid fetch after the restart covers the other half — the
//! new identity can be paid at all.
//!
//! Two more tests sit on the same fixtures. The second covers the negative the
//! issue names: a key swapped without a matching `bindNodeId` leaves the node
//! **unroutable**, which must be flagged rather than silently tolerated, and
//! must be repairable. The third walks `--key eth`, the other half of the
//! runbook: one `migrate` moves the registration, node id, deposit and declared
//! capacity to a new address, bars the old address for good, and restarts
//! tenure at the migration epoch. A prune per namespace then moves each origin
//! seat to the new address: a run with the seat move turned off leaves them
//! on the old address, and a re-run moves them.

#![cfg(feature = "anvil-e2e")]
// Test scaffolding legitimately uses unwrap/expect/panic; the workspace
// anti-panic policy targets runtime code.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::duration_suboptimal_units
)]

use std::process::Output;
use std::time::Duration;

use alloy::primitives::{Address, B256, U256};
use anyhow::Context;
use decdn_common::admin::BindingStatus;
use decdn_common::identity;
use decdn_e2e::chain::ChainFixture;
use decdn_e2e::cli::decdn_command;
use decdn_e2e::client::ClientFixture;
use decdn_e2e::node::{KEYSTORE_PASSWORD, NodeFixture};
use decdn_e2e::poll;
use tokio::process::Command;

const MIB: usize = 1024 * 1024;

/// Standard journey tier (see [`decdn_e2e::timeout`] for the tier rule) for the
/// iroh-rotation and unbound-key legs; anvil launch + forge deploy dominate.
const OVERALL_TIMEOUT: Duration = decdn_e2e::timeout::STANDARD;

/// Bound on the daemon's graceful stop before the real rotation: generous
/// enough for the final redeem sweep against anvil, the lane and receipt
/// flushes, and the cache close on a loaded runner.
const STOP_BUDGET: Duration = Duration::from_secs(60);

/// Payload size for the paid leg. 2 MiB at the fixture's 10 micro-USDC/MiB is
/// a 20 micro-USDC claim, above the fixture's 10 micro-USDC redeem threshold, so
/// the seller really does redeem and on-chain served-bytes really do advance —
/// the same sizing `g_node_01_onboarding.rs` relies on.
const PAYLOAD_LEN: usize = 2 * MIB;

/// The Ethereum leg runs several sequential CLI invocations and an epoch warp,
/// so it takes the heavy journey tier rather than the standard one (see
/// [`decdn_e2e::timeout`] for the tier rule).
const ETH_TIMEOUT: Duration = decdn_e2e::timeout::HEAVY;

#[tokio::test(flavor = "multi_thread")]
async fn rotate_key_rebinds_the_node_id_and_preserves_in_flight_vouchers() -> anyhow::Result<()> {
    tokio::time::timeout(OVERALL_TIMEOUT, Box::pin(run_rotation()))
        .await
        .context("G-NODE-07 rotation leg exceeded the overall timeout")??;
    Ok(())
}

#[allow(
    clippy::cognitive_complexity,
    clippy::too_many_lines,
    reason = "sequential on-chain journey: each step depends on the previous step's chain state, \
              so decomposing it would thread a state bundle through helpers without reducing the \
              journey's length or making it easier to follow"
)]
async fn run_rotation() -> anyhow::Result<()> {
    let _ = tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .try_init();

    let chain = ChainFixture::launch().await?;
    let payload = vec![0x5Au8; PAYLOAD_LEN];
    let (node, hash) = NodeFixture::launch(&chain, "US", &payload).await?;
    let operator = node.operator_addr();
    let old_node_id = node.node_id();
    let old_id_b256 = B256::from_slice(old_node_id.as_bytes());

    // ---- 0. Baseline: the daemon agrees with the chain about who it is.
    assert_eq!(
        node.binding_status().await?,
        BindingStatus::Bound,
        "a freshly onboarded node must report its key as the bound one"
    );
    assert_eq!(chain.node_id_of(operator).await?, old_id_b256);

    // Economic state captured BEFORE the rotation, so the carry-over assertions
    // below compare against what was actually there rather than a re-read.
    let deposit_before = chain.projected_deposit(operator).await?;
    let mbps_before = chain.declared_mbps(operator).await?;
    let since_before = chain.participating_since(operator).await?;
    assert!(
        deposit_before > U256::ZERO && since_before > 0,
        "fixture must have a real deposit and run to prove rotation preserves them"
    );

    // ---- 1. Pay for a delivery under the OLD identity, so there is a voucher
    // in flight across the rotation.
    let client = ClientFixture::new(&chain).await?;
    let paid = client.fetch(&chain, &node, hash, U256::ZERO).await?;
    assert_eq!(paid.bytes, payload, "delivered bytes must match the blob");
    let pre_rotation_pool = paid.pool_id;

    // ---- 2a. `--dry-run` previews the rebinding and writes nothing. The branch
    // sits above the confirmation gate and the send, so a regression that moved
    // it below either would rebind for real on what the operator asked to
    // preview — and would replace `node.secret` while the daemon holds the old
    // key. Note the absent `--yes`: a dry run must not gate on confirmation.
    let key_path = identity::key_path(node.data_dir());
    let key_before = std::fs::read(&key_path).context("read node.secret before the dry run")?;
    let preview = run_node_cli(
        &node,
        &["rotate-key", "--key", "iroh", "--dry-run", "--json"],
    )
    .await?;
    let receipt = last_json_line(&preview)?;
    assert_eq!(json_str(&receipt, "key"), Some("iroh"));
    assert_eq!(json_bool(&receipt, "submitted"), Some(false));
    assert_eq!(json_bool(&receipt, "dry_run"), Some(true));
    assert_eq!(
        json_bool(&receipt, "preview_key"),
        Some(true),
        "a previewed generated key is discarded, and the receipt must say so"
    );
    assert!(
        json_str(&receipt, "ed25519_sig").is_some_and(|s| s.len() > 2),
        "a preview must produce a REAL ownership proof, not a placeholder: {receipt}"
    );
    assert_eq!(
        std::fs::read(&key_path).context("read node.secret after the dry run")?,
        key_before,
        "a preview must not touch the node key"
    );
    assert_eq!(
        chain.node_id_of(operator).await?,
        old_id_b256,
        "a preview must not move the on-chain binding"
    );

    // ---- 2b. The real rotation, with the daemon stopped as the runbook's "Stop"
    // step says (adr/appendix-operator-key-rotation.md). SIGTERM runs the final
    // redeem sweep, so the step-1 voucher settles even if the hint path had not
    // sent it yet. A SIGKILL skips that sweep, and the restarted daemon redeems
    // only at its next full interval, well past step 7's poll. A stopped daemon
    // also sends nothing from the operator key while the CLI sends `bindNodeId`.
    let (status, took) = node.terminate(STOP_BUDGET).await?;
    anyhow::ensure!(
        status.success(),
        "the node must exit successfully on SIGTERM, got {status} after {took:?}"
    );
    let rotated = run_node_cli(&node, &["rotate-key", "--key", "iroh", "--yes", "--json"]).await?;
    let receipt = last_json_line(&rotated)?;
    assert_eq!(json_bool(&receipt, "submitted"), Some(true));
    assert_eq!(json_bool(&receipt, "dry_run"), Some(false));
    assert_eq!(
        json_str(&receipt, "old_node_id"),
        Some(format!("{old_id_b256:#x}").as_str()),
        "the receipt must name the id being retired"
    );
    let new_id_b256: B256 = json_str(&receipt, "new_node_id")
        .context("receipt carried no new_node_id")?
        .parse()
        .context("parse new_node_id")?;
    assert_ne!(new_id_b256, old_id_b256);
    assert!(
        json_str(&receipt, "bind_tx").is_some(),
        "a submitted rotation must name its transaction: {receipt}"
    );
    assert!(
        json_str(&receipt, "archived_key").is_some(),
        "the replaced key must be archived, not destroyed: {receipt}"
    );

    // ---- 3. The binding moved, and moved completely: the new id now resolves
    // to the operator, and the old id to nobody.
    assert_eq!(
        chain.node_id_of(operator).await?,
        new_id_b256,
        "the operator must now be bound to the new id — this is what makes it routable"
    );
    assert_eq!(
        chain.operator_of_node_id(new_id_b256).await?,
        operator,
        "the new id must resolve back to the operator"
    );
    assert_eq!(
        chain.operator_of_node_id(old_id_b256).await?,
        Address::ZERO,
        "the retired id must resolve to nobody — otherwise responses signed under a key the \
         operator no longer controls still read as theirs"
    );

    // ---- 4. Nothing economic moved. This is the runbook's carry-over table,
    // asserted rather than trusted.
    assert_eq!(
        chain.projected_deposit(operator).await?,
        deposit_before,
        "the deposit keys on the Ethereum address and must survive rotation"
    );
    assert_eq!(chain.declared_mbps(operator).await?, mbps_before);
    assert_eq!(
        chain.participating_since(operator).await?,
        since_before,
        "participatingSince anchors the governance tenure ramp; an iroh rotation must not \
         restart it"
    );

    // ---- 5. The daemon, stopped in step 2b, picks up the new identity on
    // restart (the node key is not hot-reloadable, so this is the only way it
    // can), and agrees with the chain about it again.
    node.restart().await?;
    let live_id = node.current_node_id().await?;
    assert_eq!(
        B256::from_slice(live_id.as_bytes()),
        new_id_b256,
        "the restarted daemon must serve under the newly bound key"
    );
    assert_eq!(
        node.binding_status().await?,
        BindingStatus::Bound,
        "after a completed rotation the daemon must report itself bound again"
    );

    // ---- 6. The retired key cannot serve; the new one can. iroh authenticates
    // the peer key during the handshake, so dialing the old id at the same
    // socket does not reach whoever is listening — it fails to connect.
    let opened = client
        .discovery_open_at(&chain, &node, live_id, hash)
        .await?;
    let served = opened.served();
    opened.cancel();
    assert!(
        served,
        "the rotated node must still serve the blob it held under its old identity"
    );
    assert!(
        client
            .discovery_open_at(&chain, &node, old_node_id, hash)
            .await
            .is_err(),
        "the retired node id must no longer be reachable at this socket"
    );

    // ---- 7. Money still works across the rotation, in both directions.
    //
    // Backwards: the delivery paid for under the OLD identity settles. Paid
    // bytes are WIRE bytes (content plus interleaved bao proof nodes, ADR 038
    // § Payment metering), and the closing partial-group voucher may or may not
    // have landed by read time — so bound it on both sides the way
    // `g_node_01_onboarding.rs` does rather than asserting an exact figure (#1381).
    let content_bytes = U256::from(payload.len());
    let wire_bytes = U256::from(
        decdn_bao_range::align_range(0, 0, u64::try_from(payload.len())?)
            .context("align whole-blob payload for its wire length")?
            .wire_len(),
    );
    let served = poll(Duration::from_secs(90), || async {
        let b = chain
            .served_bytes(operator)
            .await
            .context("read served bytes")?;
        Ok((b >= content_bytes).then_some(b))
    })
    .await?
    .context(
        "vouchers signed against the pre-rotation identity never settled on-chain — rotation \
         must not strand a lane the operator already earned on",
    )?;
    assert!(
        served >= content_bytes && served <= wire_bytes,
        "settled bytes {served} must land in [{content_bytes}, {wire_bytes}]"
    );
    let lane = decdn_e2e::assert::read_watermark(
        chain.admin(),
        chain.addrs().payment_pool,
        pre_rotation_pool,
        client.address(),
        operator,
    )
    .await?;
    assert!(
        lane.bytesDelivered > 0,
        "the pre-rotation pool's lane to this operator still carries the settled watermark — the \
         lane keys on the operator's Ethereum address, which rotation does not change"
    );

    // Forwards: a fresh pool against the NEW identity is payable, so the
    // rotated node is earning again and not merely reachable.
    let after = client.fetch(&chain, &node, hash, U256::ZERO).await?;
    assert_eq!(
        after.bytes, payload,
        "the rotated node must deliver over a freshly paid pool"
    );
    assert_ne!(
        after.pool_id, pre_rotation_pool,
        "the post-rotation fetch must be a genuinely new pool, not a replay of the old one"
    );

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn unbound_local_key_is_flagged_and_repairable() -> anyhow::Result<()> {
    tokio::time::timeout(OVERALL_TIMEOUT, Box::pin(run_unbound()))
        .await
        .context("G-NODE-07 unbound leg exceeded the overall timeout")??;
    Ok(())
}

/// The negative case: a node key replaced WITHOUT the matching `bindNodeId`.
///
/// Peers and clients resolve a serving node to its operator through the
/// binding, so a node serving under an unbound key gets no routed traffic and
/// no client accepts its responses — while it looks healthy.
/// The state is unreachable *through* `decdn node rotate-key` (the key file is
/// committed only after the bind confirms), but reachable *around* it, by an
/// operator copying a key file or restoring the wrong backup. So the daemon has
/// to say so, and the command has to be able to repair it.
#[allow(
    clippy::cognitive_complexity,
    reason = "same sequential-journey shape as `run_rotation`: the steps are ordered by chain \
              state, not by branching, so splitting them would only move assertions away from \
              the state they describe"
)]
async fn run_unbound() -> anyhow::Result<()> {
    let _ = tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .try_init();

    let chain = ChainFixture::launch().await?;
    let (node, hash) = NodeFixture::launch(&chain, "US", b"g-node-07 unbound fixture").await?;
    let operator = node.operator_addr();
    let bound_id = chain.node_id_of(operator).await?;
    assert_eq!(bound_id, B256::from_slice(node.node_id().as_bytes()));

    // ---- 1. Swap the key on disk with no on-chain rebinding — exactly what an
    // operator who ran `decdn key-gen --force` in a registered data dir does.
    // Staged-then-committed so the replaced key is archived, matching what the
    // real path leaves behind.
    let mut staged =
        identity::stage_node_key(node.data_dir()).context("stage a hand-swapped node key")?;
    let orphan_id = B256::from_slice(staged.public().as_bytes());
    staged.commit().context("commit the hand-swapped key")?;
    assert_ne!(orphan_id, bound_id);

    // ---- 2. Restart, and the daemon must call it out. The chain has not moved:
    // the operator is still bound to the old id, so the key now being served is
    // bound to nobody.
    node.restart().await?;
    assert_eq!(
        B256::from_slice(node.current_node_id().await?.as_bytes()),
        orphan_id,
        "the restarted daemon picked up the hand-swapped key"
    );
    assert_eq!(
        node.binding_status().await?,
        BindingStatus::Mismatch,
        "a node serving an unbound key is UNROUTABLE and must be flagged, not tolerated"
    );
    assert_eq!(
        chain.operator_of_node_id(orphan_id).await?,
        Address::ZERO,
        "the key being served resolves to no operator"
    );
    assert_eq!(
        chain.node_id_of(operator).await?,
        bound_id,
        "the chain still points at the key the operator no longer has loaded"
    );

    // ---- 3. Repair. `--bind-existing` binds whatever is on disk rather than
    // generating a third key — the runbook's rollback lever, and the only one
    // that converges here. Nothing is archived, because nothing is replaced.
    let repaired = run_node_cli(
        &node,
        &[
            "rotate-key",
            "--key",
            "iroh",
            "--bind-existing",
            "--yes",
            "--json",
        ],
    )
    .await?;
    let receipt = last_json_line(&repaired)?;
    assert_eq!(json_bool(&receipt, "submitted"), Some(true));
    assert_eq!(
        json_bool(&receipt, "generated_key"),
        Some(false),
        "--bind-existing must bind the key on disk, not mint another one"
    );
    assert_eq!(
        json_str(&receipt, "new_node_id"),
        Some(format!("{orphan_id:#x}").as_str())
    );

    assert_eq!(
        chain.node_id_of(operator).await?,
        orphan_id,
        "the binding now names the key the daemon is actually serving"
    );
    node.restart().await?;
    assert_eq!(
        node.binding_status().await?,
        BindingStatus::Bound,
        "the repair must clear the flag"
    );

    // ---- 4. A second `--bind-existing` is refused rather than sending a
    // no-op transaction. The state is already correct, and a command that
    // reported success here would teach an operator that re-running is a way to
    // "make sure".
    let noop = run_node_cli_raw(
        &node,
        &[
            "rotate-key",
            "--key",
            "iroh",
            "--bind-existing",
            "--yes",
            "--json",
        ],
    )
    .await?;
    assert!(
        !noop.status.success(),
        "binding the already-bound key must fail, not silently succeed"
    );
    assert!(
        String::from_utf8_lossy(&noop.stderr).contains("already the one bound"),
        "the refusal must say why: {}",
        String::from_utf8_lossy(&noop.stderr)
    );

    // ---- 5. The repaired node serves under the key it is now bound to.
    assert!(
        client_open_served(&chain, &node, hash).await?,
        "the repaired node must serve normally under its now-bound identity"
    );

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn eth_rotation_moves_the_whole_identity() -> anyhow::Result<()> {
    tokio::time::timeout(ETH_TIMEOUT, Box::pin(run_eth_rotation()))
        .await
        .context("G-NODE-07 eth leg exceeded the overall timeout")??;
    Ok(())
}

/// The Ethereum-key path: one `migrate` moves the registration, node id,
/// deposit and declared capacity from the old address to a new one. The new
/// keystore signs its acceptance; the old keystore sends the transaction.
///
/// What is asserted is what the operator keeps (node id, deposit, declared
/// capacity, participation), what it gives up (the old address can never
/// register again), and the one cost the runbook names: tenure restarts at the
/// migration epoch.
#[allow(
    clippy::cognitive_complexity,
    clippy::too_many_lines,
    reason = "same sequential-journey shape as the other legs: the steps are ordered by chain \
              state, so splitting them would only move assertions away from the state they \
              describe"
)]
async fn run_eth_rotation() -> anyhow::Result<()> {
    let _ = tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .try_init();

    let chain = ChainFixture::launch().await?;
    let (node, _hash) = NodeFixture::launch(&chain, "DE", b"g-node-07 eth fixture").await?;
    let old_operator = node.operator_addr();
    let old_node_id = chain.node_id_of(old_operator).await?;
    let mbps_before = chain.declared_mbps(old_operator).await?;
    let since_before = chain.participating_since(old_operator).await?;
    assert!(since_before > 0, "the fixture operator participates");

    // The new address, with gas only. Its keystore lives outside
    // the node's data dir so the two are never confusable — the migration reads
    // one and writes the other.
    let new_home = tempfile::tempdir().context("new keystore dir")?;
    // The keystore writer enforces the same `0o700` data-dir policy as
    // `node.secret`, and a umask of 022 leaves a fresh tempdir at 0o755 —
    // the same chmod `NodeFixture::launch_configured` does for its own dir.
    #[cfg(unix)]
    std::fs::set_permissions(
        new_home.path(),
        std::os::unix::fs::PermissionsExt::from_mode(0o700),
    )
    .context("chmod new keystore dir 0o700")?;
    let new_operator = decdn_incentive::eth_identity::generate_and_persist(
        new_home.path(),
        KEYSTORE_PASSWORD,
        false,
    )
    .context("generate the new eth keystore")?;
    let new_keystore = decdn_incentive::eth_identity::keystore_path(new_home.path());
    chain.fund_eth(new_operator, 100).await?;

    let new_keystore_arg = new_keystore.display().to_string();

    // ---- 0. A same-address `--new-keystore` is refused before anything is
    // submitted: the old address stays registered with its deposit.
    let own_keystore = decdn_incentive::eth_identity::keystore_path(node.data_dir());
    let same_address = run_eth_cli_raw(
        &node,
        &[
            "--new-keystore",
            &own_keystore.display().to_string(),
            "--accept-terms",
        ],
    )
    .await?;
    assert!(
        !same_address.status.success(),
        "migrating to the address being migrated away from must be refused"
    );
    assert!(
        chain.is_registered(old_operator).await?,
        "the refusal must come before `migrate`: nothing may have been submitted"
    );

    // ---- 1. Step one epoch on, so the tenure restart below is observable:
    // a migration in the run's first epoch keeps the same `participatingSince`.
    chain.warp_to_next_epoch().await?;
    let migration_epoch = chain.current_epoch().await?;
    assert!(migration_epoch > since_before);
    let deposit_before = chain.projected_deposit(old_operator).await?;
    assert!(deposit_before > U256::ZERO, "a real deposit to carry over");

    // ---- 2. The fixture seats its operator in one fresh namespace. A
    // second namespace makes the seat move a loop.
    let publisher = alloy::signers::local::PrivateKeySigner::random();
    chain.vet_publisher(publisher.address()).await?;
    let second = chain.create_namespace(&publisher).await?;
    chain.add_origin(&publisher, second, old_operator).await?;

    // `--dry-run` previews without submitting.
    let preview = run_eth_cli(
        &node,
        &[
            "--new-keystore",
            &new_keystore_arg,
            "--accept-terms",
            "--dry-run",
        ],
    )
    .await?;
    let receipt = last_json_line(&preview)?;
    assert_eq!(json_str(&receipt, "key"), Some("eth"), "{receipt}");
    assert_eq!(json_bool(&receipt, "submitted"), Some(false), "{receipt}");
    assert!(
        chain.is_registered(old_operator).await?,
        "a preview must not migrate"
    );
    // The preview names both seats the migration moves, and sends no prune.
    let preview_seats = seats(&receipt)?;
    let namespaces: Vec<U256> = preview_seats.iter().map(|(n, _)| U256::from(*n)).collect();
    assert_eq!(namespaces.len(), 2, "{receipt}");
    assert!(namespaces.contains(&second), "{receipt}");
    assert!(
        preview_seats
            .iter()
            .all(|(_, state)| state == "not_attempted"),
        "{receipt}"
    );
    for namespace in &namespaces {
        assert_eq!(chain.origins(*namespace).await?, vec![old_operator]);
    }

    // ---- 3. The migration: one transaction, sent by the old address and
    // accepted by the new one. An empty `--origin-assignment-address` turns
    // the seat move off, which stands in for a run that stops after
    // `migrate`: the seats stay on the old address, and stderr says so.
    let out = run_eth_cli(
        &node,
        &[
            "--new-keystore",
            &new_keystore_arg,
            "--accept-terms",
            "--origin-assignment-address",
            "",
        ],
    )
    .await?;
    let receipt = last_json_line(&out)?;
    assert_eq!(json_str(&receipt, "key"), Some("eth"), "{receipt}");
    assert_eq!(json_bool(&receipt, "submitted"), Some(true), "{receipt}");
    assert!(
        receipt.get("seats").is_some_and(serde_json::Value::is_null),
        "no seat is read without a contract: {receipt}"
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("warning: no OriginAssignment address"),
        "the skipped seat move is named: {stderr}"
    );
    for namespace in &namespaces {
        assert_eq!(chain.origins(*namespace).await?, vec![old_operator]);
    }

    // ---- 3b. A re-run sends no `migrate` but moves both seats (issue
    // #3120): each namespace keeps an origin at the new address.
    let out = run_eth_cli(
        &node,
        &["--new-keystore", &new_keystore_arg, "--accept-terms"],
    )
    .await?;
    let receipt = last_json_line(&out)?;
    assert_eq!(json_str(&receipt, "phase"), Some("complete"), "{receipt}");
    assert_eq!(
        json_bool(&receipt, "submitted"),
        Some(true),
        "a prune is a submitted transaction: {receipt}"
    );
    let moved = seats(&receipt)?;
    assert_eq!(
        moved
            .iter()
            .map(|(n, _)| U256::from(*n))
            .collect::<Vec<_>>(),
        namespaces,
        "{receipt}"
    );
    assert!(
        moved.iter().all(|(_, state)| state == "confirmed"),
        "{receipt}"
    );
    for namespace in &namespaces {
        assert_eq!(
            chain.origins(*namespace).await?,
            vec![new_operator],
            "the seat moves to the new address"
        );
    }

    // ---- 4. What moved: registration, node id, deposit, declared capacity
    // and participation, all onto the new address.
    assert!(
        chain.is_registered(new_operator).await?,
        "the new address holds the registration"
    );
    assert!(
        chain.is_active(new_operator).await?,
        "a run in progress carries over, so the new address participates at once"
    );
    assert_eq!(
        chain.node_id_of(new_operator).await?,
        old_node_id,
        "the node id stays: the daemon's iroh key needs no rebinding"
    );
    assert_eq!(
        chain.operator_of_node_id(old_node_id).await?,
        new_operator,
        "and resolves to the new address"
    );
    assert_eq!(
        chain.projected_deposit(new_operator).await?,
        deposit_before,
        "the deposit moves whole"
    );
    assert_eq!(chain.declared_mbps(new_operator).await?, mbps_before);

    // ---- 5. What the old address gives up: everything, for good.
    assert!(
        !chain.is_registered(old_operator).await?,
        "the old address leaves the registry"
    );
    assert_eq!(chain.projected_deposit(old_operator).await?, U256::ZERO);
    assert_eq!(chain.node_id_of(old_operator).await?, B256::ZERO);
    assert_eq!(chain.migrated_to(old_operator).await?, new_operator);
    let err = chain
        .register_node_raw(
            node.operator(),
            &iroh::SecretKey::generate(),
            "DE",
            "/ip4/127.0.0.1/udp/1/quic-v1",
        )
        .await
        .err()
        .context("a migrated-away address must never register again")?;
    decdn_e2e::assert::expect_revert_anyhow::<
        decdn_e2e::bindings::OperatorRegistry::AddressMigrated,
    >(&err, "registerNode from a migrated-away address")?;

    // ---- 6. The cost the runbook names: tenure restarts at the migration
    // epoch, so the governance age ramp starts over.
    assert_eq!(
        chain.participating_since(new_operator).await?,
        migration_epoch,
        "tenure restarts at the migration epoch (was {since_before})"
    );

    // ---- 7. Re-running submits nothing: the old address holds no
    // registration and no seat to move.
    let again = run_eth_cli(
        &node,
        &["--new-keystore", &new_keystore_arg, "--accept-terms"],
    )
    .await?;
    let receipt = last_json_line(&again)?;
    assert_eq!(json_bool(&receipt, "submitted"), Some(false), "{receipt}");
    assert!(
        seats(&receipt)?.is_empty(),
        "no seat is left to move: {receipt}"
    );
    assert_eq!(
        chain.projected_deposit(new_operator).await?,
        deposit_before,
        "a re-run moves nothing"
    );

    Ok(())
}

/// The `seats` of a `--key eth` receipt: each namespace and its prune state.
fn seats(receipt: &serde_json::Value) -> anyhow::Result<Vec<(u64, String)>> {
    receipt
        .get("seats")
        .and_then(serde_json::Value::as_array)
        .context("the receipt carries the seats it read")?
        .iter()
        .map(|seat| {
            let namespace = seat
                .get("namespace")
                .and_then(serde_json::Value::as_u64)
                .context("a seat names its namespace")?;
            let state = seat
                .get("state")
                .and_then(serde_json::Value::as_str)
                .context("a seat carries its state")?;
            Ok((namespace, state.to_owned()))
        })
        .collect()
}

/// Run `decdn node rotate-key --key eth --yes --json` with `extra` flags.
async fn run_eth_cli(node: &NodeFixture, extra: &[&str]) -> anyhow::Result<Output> {
    let out = run_eth_cli_raw(node, extra).await?;
    anyhow::ensure!(
        out.status.success(),
        "`decdn node rotate-key --key eth {}` exited non-zero: {}\nstdout: {}\nstderr: {}",
        extra.join(" "),
        out.status,
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr),
    );
    Ok(out)
}

/// [`run_eth_cli`] without the success assertion, for the refusals that exit
/// non-zero by design.
async fn run_eth_cli_raw(node: &NodeFixture, extra: &[&str]) -> anyhow::Result<Output> {
    let mut args = vec!["rotate-key", "--key", "eth", "--yes", "--json"];
    args.extend_from_slice(extra);
    run_node_cli_raw(node, &args).await
}

/// Whether `node`, at its live identity, answers a discovery open of `hash`
/// from a throwaway client with `ok`.
async fn client_open_served(
    chain: &ChainFixture,
    node: &NodeFixture,
    hash: decdn_cache::Hash,
) -> anyhow::Result<bool> {
    let client = ClientFixture::new(chain).await?;
    let opened = client
        .discovery_open_at(chain, node, node.current_node_id().await?, hash)
        .await?;
    let served = opened.served();
    opened.cancel();
    Ok(served)
}

/// Run `decdn node <args…>` against the fixture's config + keystore, asserting
/// a clean exit. Mirrors `g_node_06_withdraw.rs::run_node_cli`.
async fn run_node_cli(node: &NodeFixture, args: &[&str]) -> anyhow::Result<Output> {
    let out = run_node_cli_raw(node, args).await?;
    anyhow::ensure!(
        out.status.success(),
        "`decdn node {}` exited non-zero: {}\nstdout: {}\nstderr: {}",
        args.join(" "),
        out.status,
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr),
    );
    Ok(out)
}

/// [`run_node_cli`] without the success assertion, for the cases whose whole
/// point is a non-zero exit.
async fn run_node_cli_raw(node: &NodeFixture, args: &[&str]) -> anyhow::Result<Output> {
    Command::from(decdn_command(node.data_dir(), KEYSTORE_PASSWORD)?)
        .arg("node")
        .args(args)
        .arg("--config")
        .arg(node.config_path())
        // Keep the outer timeout authoritative if the CLI wedges on a receipt.
        .kill_on_drop(true)
        .output()
        .await
        .context("spawn decdn node")
}

/// Parse the last non-empty stdout line as JSON — the `--json` receipt shape
/// the other CLI journeys assert on.
fn last_json_line(out: &Output) -> anyhow::Result<serde_json::Value> {
    let text = String::from_utf8_lossy(&out.stdout);
    let line = text
        .lines()
        .rev()
        .find(|l| !l.trim().is_empty())
        .context("command produced no stdout")?;
    serde_json::from_str(line).with_context(|| format!("parse JSON receipt: {line}"))
}

fn json_str<'a>(v: &'a serde_json::Value, key: &str) -> Option<&'a str> {
    v.get(key).and_then(serde_json::Value::as_str)
}

/// The `--json` receipt's flags are real booleans, not strings, so they need
/// their own accessor — `json_str` returns `None` for them and an
/// `assert_eq!(…, Some("true"))` against it would be vacuously wrong.
fn json_bool(v: &serde_json::Value, key: &str) -> Option<bool> {
    v.get(key).and_then(serde_json::Value::as_bool)
}
