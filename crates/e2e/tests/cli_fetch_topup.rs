//! Live anvil-backed e2e for the CLI `decdn get` buyer auto-`topUp` path
//! (issue #1103). The mirror of `crates/node/tests/anvil_settlement_e2e.rs:937`
//! (which asserts the *node* buyer's `top_up` raises the on-chain deposit and
//! persists it) but for the CLI fetch buyer's stack: the shared
//! [`decdn_client::buyer_pool::top_up`] kernel driving the same
//! persistent [`RedbBuyerPoolStore`] the CLI fetch path uses.
//!
//! Shape: deploy the protocol, have a buyer open a pool and record it in a redb
//! store, advance the persisted lane watermark so the pool's remaining deposit
//! runs low (the sustained-fetch scenario that strands a small pool today), then
//! `top_up` on-chain, credit the returned amount into the local record, and
//! assert BOTH the on-chain `getPool().deposit` and the persisted record's
//! deposit rose by the added amount.
//!
//! Gated behind the `anvil-e2e` feature (off by default). Requires `anvil` +
//! `forge` on `PATH`:
//!
//! ```bash
//! cargo nextest run -p decdn-e2e --features anvil-e2e cli_fetch_topup
//! ```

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

use std::time::Duration;

use alloy::primitives::{Address, B256, U256};
use alloy::signers::local::PrivateKeySigner;
use anyhow::Context;
use decdn_bao_range::align_range;
use decdn_cache::Hash;
use decdn_client::buyer_pool::{ensure_allowance, open_pool, top_up};
use decdn_e2e::chain::ChainFixture;
use decdn_e2e::cli::{CLIENT_DEBUG_LOG, decdn_command, ensure_decdn_cli_built};
use decdn_e2e::node::NodeFixture;
use decdn_incentive::buyer_pool::BuyerPoolStore;
use decdn_incentive::buyer_pool_redb::RedbBuyerPoolStore;
use decdn_incentive::eth_identity;
use decdn_incentive::lane_signer::derive_lane_signer;
use decdn_incentive::payment_pool::PaymentPool;
use decdn_incentive::{Deployment, LaneKey};
// The denominator of `next_voucher`'s `ceil(bytes * rate / MB)` pricing, taken
// from the protocol rather than re-spelled locally: a hand-copied 1024 * 1024
// would keep passing if the protocol constant ever moved.
use decdn_protocol::MB_BYTES;

/// The lane `decdn get` pays `provider` on from `store`'s data dir: signed by
/// the key derived from the wallet and the store's salt, not by the wallet key
/// itself (#2468).
fn cli_lane(
    store: &RedbBuyerPoolStore,
    wallet: &PrivateKeySigner,
    pool_id: B256,
    provider: Address,
) -> anyhow::Result<LaneKey> {
    let signer = derive_lane_signer(wallet, &store.lane_salt()?)?;
    Ok(LaneKey {
        pool_id,
        signer: signer.address(),
        provider,
    })
}

const DEPOSIT_MICRO_USDC: u64 = 10_000_000; // 10 USDC (ADR 003 recommended minimum)
/// Standard journey tier (see [`decdn_e2e::timeout`] for the tier rule).
const OVERALL_TIMEOUT: Duration = decdn_e2e::timeout::STANDARD;

#[tokio::test(flavor = "multi_thread")]
async fn cli_fetch_auto_topup_raises_and_persists_deposit() -> anyhow::Result<()> {
    tokio::time::timeout(OVERALL_TIMEOUT, Box::pin(run()))
        .await
        .context("cli fetch top-up e2e exceeded the overall timeout")??;
    Ok(())
}

#[allow(
    clippy::too_many_lines,
    reason = "one sequential end-to-end journey: each step depends on the previous step's pool/\
              deposit state, so decomposing it would thread state through helpers without reducing \
              the journey's length or making it easier to follow"
)]
async fn run() -> anyhow::Result<()> {
    let _ = tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .try_init();

    let chain = ChainFixture::launch().await?;

    // The provider node the lane pays. A pool names no provider at open, so the
    // provider address only labels the `(signer, provider)` voucher lane here;
    // no onboarding is needed for the buyer to open and top up its own pool.
    let provider_signer =
        PrivateKeySigner::from_bytes(&B256::repeat_byte(0x11)).context("build provider signer")?;
    let provider_addr = provider_signer.address();

    // Buyer/client account: gas + enough USDC for the deposit and a full refill.
    let buyer_signer =
        PrivateKeySigner::from_bytes(&B256::repeat_byte(0x22)).context("build buyer signer")?;
    let buyer_addr = buyer_signer.address();
    chain.fund_eth(buyer_addr, 100).await?;
    chain
        .mint_usdc(
            buyer_addr,
            U256::from(DEPOSIT_MICRO_USDC) * U256::from(4u64),
        )
        .await?;

    let buyer_provider = chain.provider_for(&buyer_signer);
    let pool = PaymentPool::new(chain.addrs().payment_pool, buyer_provider.clone());
    // Unlimited standing allowance: covers both the initial `openPool` deposit
    // and the later refill `topUp` without re-approving (a `--max-approve`
    // buyer). Passing `None` selects the max-approval path.
    let nonce_floor = ensure_allowance(
        &buyer_provider,
        chain.usdc(),
        buyer_addr,
        chain.addrs().payment_pool,
        None,
    )
    .await
    .context("approve PaymentPool")?;

    let deposit = U256::from(DEPOSIT_MICRO_USDC);
    let deployment = Deployment {
        chain_id: chain.chain_id(),
        payment_pool: chain.addrs().payment_pool,
    };

    let (opened, _unrecorded) = open_pool(
        &pool,
        deployment,
        chain.usdc(),
        buyer_addr,
        deposit,
        None,
        None,
        nonce_floor,
    )
    .await
    .context("open buyer pool")?;
    let pool_id = opened.state.pool_id;
    // A synthetic lane signed by the wallet key: this scenario drives the top-up
    // kernel only, and any recorded lane counts as pool spend. The provider is
    // the node the lane pays.
    let lane = LaneKey {
        pool_id,
        signer: buyer_addr,
        provider: provider_addr,
    };

    // The persistent store the CLI fetch path uses. The store enforces a
    // `0o700` data dir; `tempdir()` defaults to `0o755`, so tighten it first.
    // Unix-only (the `0o700` mode and the store's enforcement are POSIX); the
    // rest of the journey is platform-independent.
    let dir = tempfile::tempdir().context("tempdir")?;
    #[cfg(unix)]
    std::fs::set_permissions(
        dir.path(),
        std::os::unix::fs::PermissionsExt::from_mode(0o700),
    )
    .context("chmod data dir 0o700")?;
    let store = RedbBuyerPoolStore::open(dir.path()).context("open redb buyer store")?;
    store.record(&opened.state).context("record pool")?;

    // Simulate a sustained series of fetches that spends the pool down to a
    // remaining deposit of 1 µUSDC — well below the CLI's low-water mark — by
    // advancing the persisted lane watermark.
    let prior_amount = deposit - U256::from(1u64);
    let outcome = store
        .advance_progress(
            deployment,
            buyer_addr,
            pool_id,
            lane,
            U256::from(1u64),
            prior_amount,
        )
        .context("advance watermark")?;
    anyhow::ensure!(
        matches!(
            outcome,
            decdn_incentive::buyer_pool::AdvanceOutcome::Advanced
        ),
        "watermark advance failed: {outcome:?}"
    );

    // The CLI's refill policy tops up by the shortfall that restores the
    // remaining deposit to the configured target (here: `deposit - remaining`,
    // remaining == 1). Drive the shared kernel with that amount, then credit the
    // measured on-chain amount into the local record via `add_deposit`.
    let remaining = deposit - prior_amount; // == 1
    let additional = deposit - remaining; // restore to a full `deposit`
    let (topped_up, _unrecorded) = top_up(&pool, buyer_addr, pool_id, additional, None, None, None)
        .await
        .context("top_up")?;
    // The tx is the only handle an operator has to reconcile an escrow whose
    // local credit failed, so pin that a real mined hash comes back — every
    // unit-level test of that path feeds it a synthetic one.
    anyhow::ensure!(
        !topped_up.tx.is_zero(),
        "top_up must return the mining transaction, not a default hash"
    );
    let credited = topped_up.credited;
    let deposit_outcome = store
        .add_deposit(deployment, buyer_addr, pool_id, credited)
        .context("credit top-up into the local record")?;
    anyhow::ensure!(
        matches!(
            deposit_outcome,
            decdn_incentive::buyer_pool::DepositOutcome::Added(_)
        ),
        "add_deposit did not credit the pool: {deposit_outcome:?}"
    );

    let expected = deposit + credited;
    let onchain = pool
        .getPool(pool_id)
        .call()
        .await
        .context("getPool")?
        .deposit;
    anyhow::ensure!(
        U256::from(onchain) == expected,
        "topUp must raise the on-chain deposit to {expected}, got {onchain}"
    );
    let persisted = store
        .get_by_pool_id(deployment, pool_id)
        .context("re-read persisted pool")?
        .ok_or_else(|| anyhow::anyhow!("buyer pool vanished after top_up"))?
        .deposit;
    anyhow::ensure!(
        persisted == expected,
        "top_up must persist the raised deposit ({expected} µUSDC), got {persisted}"
    );

    // The lane watermark must be untouched by the top-up (a reused pool resumes
    // from the same cumulative bytes/amount, only with more headroom).
    let after = store
        .get_by_pool_id(deployment, pool_id)
        .context("re-read watermark")?
        .ok_or_else(|| anyhow::anyhow!("buyer pool vanished"))?;
    let progress = after
        .lane_progress(lane)
        .ok_or_else(|| anyhow::anyhow!("lane watermark vanished"))?;
    anyhow::ensure!(
        progress.last_amount == prior_amount && progress.last_bytes == U256::from(1u64),
        "top_up must not disturb the lane's cumulative voucher watermark"
    );

    Ok(())
}

const TOPUP_KEYSTORE_PASSWORD: &str = "topup-e2e-password";

/// Cumulative bytes billed to `provider` on the persisted pool's lane, or `0`
/// before any pool has been recorded. Mirrors `cli_fetch_resume.rs`'s helper of
/// the same shape: one buyer signs one pool, so the highest lane watermark naming
/// `provider` is the cumulative bytes billed to it.
fn billed_bytes(data_dir: &std::path::Path, provider: Address) -> anyhow::Result<u64> {
    let Ok(store) = RedbBuyerPoolStore::open(data_dir) else {
        return Ok(0);
    };
    let mut billed = U256::ZERO;
    for pool in store.load_all().context("load buyer pools")?.pools {
        for (lane, progress) in pool.lanes() {
            if lane.provider == provider {
                billed = billed.max(progress.last_bytes);
            }
        }
    }
    Ok(u64::try_from(billed).unwrap_or(u64::MAX))
}

/// The `decdn get` argv (after the `get` subcommand) for a recovery top-up
/// journey, with the pool's single `--working-deposit-micro-usdc` as a parameter.
/// The pool opens at this deposit and every recovery top-up restores it back
/// toward it, so a blob whose cost exceeds it exhausts the deposit mid-stream and
/// the funding recovery step tops up. `--operator-registry-address` is required: it is the
/// EIP-712 `verifyingContract` the buyer signs its ADR 005 client identity
/// binding against, and the node refuses to serve a paid request that carries no
/// verified binding — even for a blob it already holds.
fn topup_fetch_argv_with_deposits(
    chain: &ChainFixture,
    node: &NodeFixture,
    hash: &Hash,
    data_dir: &std::path::Path,
    keystore: &std::path::Path,
    out: &std::path::Path,
    working_deposit_micro_usdc: u64,
) -> Vec<String> {
    vec![
        format!("decdn:{}", hash.to_hex()),
        "-o".into(),
        out.display().to_string(),
        "--node-id".into(),
        node.node_id().to_string(),
        "--addr".into(),
        format!("127.0.0.1:{}", node.bind_port()),
        "--provider-address".into(),
        format!("{}", node.operator_addr()),
        "--governance-rpc-url".into(),
        chain.rpc_url(),
        "--governance-chain-id".into(),
        chain.chain_id().to_string(),
        "--pool".into(),
        format!(
            "eip155:{}:{:#x}",
            chain.chain_id(),
            chain.addrs().payment_pool
        ),
        "--pool-rpc-url".into(),
        chain.rpc_url(),
        "--operator-registry-address".into(),
        format!("{}", chain.addrs().operator_registry),
        "--data-dir".into(),
        data_dir.display().to_string(),
        "--keystore".into(),
        keystore.display().to_string(),
        "--working-deposit-micro-usdc".into(),
        working_deposit_micro_usdc.to_string(),
    ]
}

// ---- Multi-interval recovery top-up: no double-pay, no under-pay ----
//
// The test above bakes the pool's very FIRST voucher into an `Unfunded` refusal
// on a fresh pool — no prior accepted voucher exists, so this is the shallowest
// possible exercise of the funding recovery step. This test drives the deeper
// case: several whole chunks get delivered AND ACCEPTED first, and only the
// NEXT one exhausts the deposit.
//
// Once any voucher has been accepted, the node attaches a `WatermarkBundle` to
// every subsequent watermark-gated rejection it can
// (`watermark_bundle_for_reject`), including an ordinary exhaustion. The driver
// heals the lane ledger only from a bundle that moves it; a bundle that echoes
// the already-committed watermark heals nothing, so the rejection stays a
// funding refusal and reaches the recovery step instead of the resync path,
// which cannot fix a short deposit.
//
// This also exercises the resume offset: the resume lands at the CONTENT paid
// frontier — `content_paid_frontier(fetch_start_offset, total_bytes,
// committed.bytes_now - committed.bytes_at_start)` — rather than the raw on-disk
// length OR the naive `fetch_start + wire_delta`. Vouchers pay for WIRE bytes
// (bao content plus interleaved proof, ADR 038), so `committed.bytes` is a WIRE
// watermark; mapping it back through the bao tree lands the resume on the largest
// content chunk-group boundary provably inside the paid wire. The resume must
// re-fetch and pay for exactly the delivered-but-unpaid tail — no more
// (double-pay), no less (under-pay). Treating the wire watermark as a content
// offset (`fetch_start + wire_delta`) would overshoot by the proof overhead,
// silently skipping ~one proof's worth of delivered content from billing — a
// sub-1% under-pay that a content-only cost floor cannot see (the paid proof
// inflates any honest settle above it), which is why the floor below is the
// whole-blob WIRE cost.

// The pool's single working deposit — the amount it opens at and every reactive
// top-up restores its remaining balance back toward. Sized against two competing
// bounds of the shared-pool serve path:
//
//   * The node's pre-serve floor-M reserve (`pool_remaining_covers_window`,
//     #1516) refuses to open a stream unless the pool's remaining minus the
//     refundable floor `M` (set to `MULTI_POOL_MIN_REMAINING_MICRO_USDC` here via
//     [`NodeFixture::set_pool_min_remaining_deposit`]) covers the reserved CREDIT
//     WINDOW. The gate prices a cold, unbounded request at `paid = 0` (ADR 003
//     §Credit window, #1669), which the ramp collapses to its floor — exactly
//     ONE chunk (`decdn_protocol::client::CHUNK_BYTES`, 1 MiB); at
//     `MULTI_RATE_PER_MB` that floor costs 1 * 1000 = 1000 µUSDC, so the
//     deposit must clear 1000 + M = 1500 µUSDC just to open. 9000 µUSDC clears
//     this with room to spare.
//   * Yet it must stay below the whole ~9 MiB blob's cost (~9500 µUSDC) so a later
//     voucher exhausts it mid-stream and the recovery top-up fires.
//
// 9000 µUSDC threads both: the stream opens (9000 − 500 = 8500 ≥ 1000), nine whole
// chunks are delivered and metered (cumulative 9000 µUSDC), and the partial tail —
// the blob is just over nine chunks — is the one that genuinely exhausts the
// deposit. It also stays clear of the reuse-time
// low-water auto-refill (#1103): this test pre-opens and pre-records the pool,
// and on the CLI's one invocation the pool's full 9000 µUSDC remaining sits above
// the low-water trigger (working / LOW_WATER_DIVISOR = 1800 µUSDC), so no
// low-water refill pre-empts the recovery top-up under test.
//
// The rate, the refundable floor `M`, and the working deposit are sized together
// under `MAX_RATE_PER_MB` (1000) so the open-gate and exhaust-mid-blob
// inequalities above hold, giving the nine-chunks-then-exhaust structure.
//
// A daemon restart between the pool's on-chain open and this test's later
// on-chain `topUp` was observed to make the daemon's settlement watcher stop
// applying `PoolToppedUp` events to its tracked pool state — the admin API
// kept reporting the pre-top-up deposit indefinitely, well past any poll
// interval, causing the resumed voucher to be rejected forever. That looks
// like a real, separate bug in the watcher/restart interaction, out of scope
// for this fix; avoiding any daemon restart in this test sidesteps it entirely.
const MULTI_WORKING_DEPOSIT_MICRO_USDC: u64 = 9000;
const MULTI_RATE_PER_MB: u64 = 1000; // 0.001 USDC/MB — at the wire cap MAX_RATE_PER_MB
/// The node's refundable floor `M` for this journey, sized with the rate and
/// deposit so the open-gate headroom (`working − M ≥ one chunk`) holds:
/// 9000 − 500 = 8500 ≥ 1000.
const MULTI_POOL_MIN_REMAINING_MICRO_USDC: u64 = 500;

// A single-invocation recovery top-up extends a fetch past its
// opening deposit: `cli/src/commands/fetch.rs::open_or_reuse_pool` signs the
// self-capability with `spending_cap = SELF_CAPABILITY_CAP` (`u64::MAX`), so the on-chain cap
// `PaymentPool._registerCapability` fixes at first redemption never binds. The
// pool deposit — not the capability cap — is the real spending bound, and
// `redeem` pays `min(desired, cap-spent, remaining)` against whatever the
// deposit is at redemption time, including a `topUp` that lands mid-stream.
// This exercises the multi-interval case: several intervals deliver against
// the opening deposit before a top-up-funded voucher crosses it.
#[tokio::test(flavor = "multi_thread")]
async fn fetch_topup_after_several_delivered_intervals_does_not_double_pay() -> anyhow::Result<()> {
    tokio::time::timeout(OVERALL_TIMEOUT, Box::pin(run_multi_interval_topup()))
        .await
        .context("multi-interval recovery top-up e2e exceeded the overall timeout")??;
    Ok(())
}

/// A deterministic blob spanning just over nine whole `CHUNK_BYTES` chunks, so
/// nine full chunks are delivered and metered before a small partial tail
/// exhausts `MULTI_WORKING_DEPOSIT_MICRO_USDC`.
fn make_multi_interval_blob() -> Vec<u8> {
    let mut v = vec![0u8; 9 * 1024 * 1024 + 777];
    let mut x: u32 = 0x2468_ac13;
    for b in &mut v {
        x ^= x << 13;
        x ^= x >> 17;
        x ^= x << 5;
        *b = x.to_le_bytes().first().copied().unwrap_or(0);
    }
    v
}

#[allow(
    clippy::too_many_lines,
    reason = "one sequential end-to-end journey: each step depends on the previous step's pool/\
              deposit state, so decomposing it would thread state through helpers without reducing \
              the journey's length or making it easier to follow"
)]
async fn run_multi_interval_topup() -> anyhow::Result<()> {
    let _ = tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .try_init();

    ensure_decdn_cli_built()?;
    let chain = ChainFixture::launch().await?;

    // A blob spanning just over nine whole chunks, so nine full chunks get
    // delivered and metered before a small partial tail exhausts the deposit.
    let blob = make_multi_interval_blob();
    let blob_hash = Hash::new(&blob);
    let (node, hash) = NodeFixture::launch(&chain, "US", &blob).await?;
    anyhow::ensure!(
        hash == blob_hash,
        "seeded blob hash mismatch: {hash} vs {blob_hash}"
    );
    node.set_rate_per_mb(MULTI_RATE_PER_MB).await?;
    // Scale the node's refundable floor `M` down by the same factor as the rate so
    // the deposit-exhaustion structure survives the lowered `MAX_RATE_PER_MB`: at
    // the default `M` (1 USDC) a 9000 µUSDC deposit could never clear the open gate.
    node.set_pool_min_remaining_deposit(MULTI_POOL_MIN_REMAINING_MICRO_USDC)
        .await?;

    let client_dir = tempfile::tempdir().context("client tempdir")?;
    #[cfg(unix)]
    std::fs::set_permissions(
        client_dir.path(),
        std::os::unix::fs::PermissionsExt::from_mode(0o700),
    )
    .context("chmod client dir 0o700")?;
    eth_identity::generate_and_persist(client_dir.path(), TOPUP_KEYSTORE_PASSWORD, false)
        .context("generate buyer keystore")?;
    let keystore = eth_identity::keystore_path(client_dir.path());
    let buyer =
        eth_identity::load_signer(&keystore, TOPUP_KEYSTORE_PASSWORD).context("load buyer")?;
    let buyer_addr = buyer.address();
    chain.fund_eth(buyer_addr, 100).await?;
    chain
        .mint_usdc(
            buyer_addr,
            U256::from(MULTI_WORKING_DEPOSIT_MICRO_USDC) * U256::from(4u64),
        )
        .await
        .context("mint buyer USDC")?;

    // Pre-open the pool ourselves and wait for the node to observe it, rather
    // than letting the CLI's own `open_or_reuse` race the node's chain watcher.
    // A blind retry loop that re-invokes the WHOLE `decdn get` process on ANY
    // failure — including ones unrelated to the race — would let a second
    // invocation resume from whatever the first one flushed via the
    // function-ENTRY `resume_offset(existing_partial_len(...))` path (unrelated
    // to this fix, and pre-existing), which would corrupt the very cost
    // measurement this test exists to take. Pre-clearing the race keeps this
    // test to exactly ONE `decdn get` invocation, so the recovery top-up
    // branch is the only thing that can move the byte offset.
    let deployment = Deployment {
        chain_id: chain.chain_id(),
        payment_pool: chain.addrs().payment_pool,
    };
    let nonce_floor = ensure_allowance(
        &chain.provider_for(&buyer),
        chain.usdc(),
        buyer_addr,
        chain.addrs().payment_pool,
        None,
    )
    .await
    .context("approve PaymentPool")?;
    let pool = PaymentPool::new(chain.addrs().payment_pool, chain.provider_for(&buyer));
    // Escrowed as configured — no on-chain floor to clamp up to, only a
    // non-zero requirement (`openPool` reverts `ZeroAmount`).
    let working_deposit = U256::from(MULTI_WORKING_DEPOSIT_MICRO_USDC);
    let (opened, _unrecorded) = open_pool(
        &pool,
        deployment,
        chain.usdc(),
        buyer_addr,
        working_deposit,
        None,
        None,
        nonce_floor,
    )
    .await
    .context("open buyer pool")?;
    let lane = {
        // Scoped: the CLI subprocess below opens its OWN handle on the same
        // redb file, and the store enforces single-writer access — this
        // handle must be dropped before spawning `decdn get`.
        let store = RedbBuyerPoolStore::open(client_dir.path()).context("open buyer store")?;
        store.record(&opened.state).context("record pool")?;
        cli_lane(&store, &buyer, opened.state.pool_id, node.operator_addr())?
    };
    // No node-side readiness wait: a pool has no on-chain-observed lane until its
    // first voucher lands, and the node serves it as soon as its `getPool` view
    // resolves the deposit — which is already on-chain (the `open_pool` receipt is
    // awaited above). So the single fetch below can proceed straight away.

    let out = client_dir.path().join("blob.bin");
    let args = topup_fetch_argv_with_deposits(
        &chain,
        &node,
        &blob_hash,
        client_dir.path(),
        &keystore,
        &out,
        MULTI_WORKING_DEPOSIT_MICRO_USDC,
    );

    let before = billed_bytes(client_dir.path(), node.operator_addr())?;
    anyhow::ensure!(
        before == 0,
        "no bytes should be billed before the first fetch"
    );

    // Exactly one *delivering* invocation — see the comment above on why this
    // test avoids a blind cross-invocation retry.
    // The one exception is the node's serve-path readiness race: right after
    // `openPool` mines, the node can still answer `NotFound` for the brief window
    // before its `getPool` view resolves the new pool (there is no pool-open event
    // to wait on). A
    // pure readiness `NotFound` delivers no byte and writes no data, so
    // re-invoking is safe and cannot double-pay; the moment any byte lands we stop
    // retrying, so the recovery top-up branch remains the only thing that can move
    // the byte offset within the one delivering run.
    let partial = client_dir.path().join("blob.bin.decdn");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    loop {
        let output = tokio::process::Command::from(decdn_command(
            client_dir.path(),
            TOPUP_KEYSTORE_PASSWORD,
        )?)
        .arg("get")
        .args(&args)
        .output()
        .await
        .context("spawn decdn get")?;
        if output.status.success() {
            break;
        }
        // Any data in the store means the run began delivering; a re-invocation
        // would resume from that prefix and corrupt the cost measurement, so
        // surface the failure rather than retry. A run that delivered nothing
        // leaves at most an empty store.
        let progressed = out.exists()
            || std::fs::read_dir(partial.join("data")).is_ok_and(|dir| {
                dir.flatten()
                    .any(|e| e.metadata().is_ok_and(|m| m.len() > 0))
            });
        anyhow::ensure!(
            !progressed && tokio::time::Instant::now() < deadline,
            "decdn get failed (delivered bytes on disk = {progressed}): {}",
            String::from_utf8_lossy(&output.stderr)
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }

    let got = std::fs::read(&out).context("read output")?;
    anyhow::ensure!(
        got == blob,
        "the fetch must still complete successfully after the recovery top-up: got {} bytes, \
         expected {}",
        got.len(),
        blob.len()
    );
    anyhow::ensure!(
        !partial.exists(),
        "the store must be removed, not left beside --output: {}",
        partial.display()
    );

    // The money-correctness assertion: the lane's persisted cumulative voucher
    // watermark (`last_amount` — the off-chain figure a `redeem` would later
    // claim on-chain; the pool is never closed in this test, so there is no
    // on-chain redeemed amount to read yet) must be the blob's real WIRE cost —
    // delivered ONCE — never `blob_cost + already_delivered_prefix` (double-pay)
    // and never below the whole-blob wire cost (under-pay).
    //
    // Two reference costs, both via the node's/`next_voucher`'s `ceil(bytes *
    // rate / MB)` voucher-pricing formula:
    //
    //  * `true_cost` — over the blob's CONTENT bytes. This is the spec figure and
    //    an absolute floor, but NOT a tight one: vouchers actually pay for WIRE
    //    bytes (content + interleaved bao proof, ADR 038), so every honest settle
    //    sits ABOVE `true_cost` by the paid proof. A content-only floor therefore
    //    cannot see the wire-vs-content under-pay this test guards — the skipped
    //    sliver (~one proof's worth) is smaller than the proof overhead that
    //    inflates the settle above `true_cost`. It is kept only for context.
    //  * `wire_floor` — over the blob's exact bao WIRE bytes (`bao_encoded_size`,
    //    the identical tree walk the serve encoder and the pull's
    //    `expected_wire_bytes` use). A correct fetch pays for every one of these
    //    bytes at least once, so `wire_floor` is the TIGHT no-under-pay gate: a
    //    content-offset resume skips delivered content and settles strictly below it.
    let blob_len = u64::try_from(blob.len()).context("blob length as u64")?;
    let ceil_cost = |bytes: u64| {
        U256::from(bytes)
            .saturating_mul(U256::from(MULTI_RATE_PER_MB))
            .div_ceil(U256::from(MB_BYTES))
    };
    let true_cost = ceil_cost(blob_len);
    // Exact whole-blob wire size: content + every 64-byte bao proof node, in
    // pre-order (ADR 038). `align_range(0, 0, blob_len)` is the whole-blob range;
    // its `wire_len()` is `bao_encoded_size` over the real block-size tree.
    let whole_wire = align_range(0, 0, blob_len)
        .context("align whole blob")?
        .wire_len();
    let wire_floor = ceil_cost(whole_wire);
    // One 16 KiB chunk group's cost. The conservative resume snaps the paid
    // frontier DOWN to a group boundary, so the resumed leg re-fetches STRICTLY
    // LESS than one group of already-paid content; two groups of headroom above
    // `wire_floor` also covers the resumed leg's own left-boundary proof hashes
    // (~log2(groups) × 64 B) and the handful of per-voucher `ceil` roundings —
    // and is still far below a single re-paid chunk, which is what a genuine
    // double-pay would add.
    let one_group_cost = ceil_cost(decdn_bao_range::CHUNK_GROUP_BYTES);
    let ceiling = wire_floor.saturating_add(one_group_cost.saturating_mul(U256::from(2u64)));

    let store = RedbBuyerPoolStore::open(client_dir.path()).context("open buyer store")?;
    let persisted = store
        .get_by_owner(deployment, buyer_addr)
        .context("read persisted pool")?
        .ok_or_else(|| anyhow::anyhow!("buyer pool not recorded after fetch"))?;
    let settled_amount = persisted
        .lane_progress(lane)
        .ok_or_else(|| anyhow::anyhow!("lane watermark not recorded after fetch"))?
        .last_amount;

    // Upper bound: no double-pay. At most one chunk group of re-fetched paid
    // content plus small proof/rounding slack above the whole-blob wire cost.
    anyhow::ensure!(
        settled_amount <= ceiling,
        "the lane must not have double-paid the prefix delivered before the top-up: \
         settled {settled_amount} µUSDC, but the whole-blob WIRE cost at {MULTI_RATE_PER_MB} µUSDC/MB is \
         {wire_floor} µUSDC (content-only cost {true_cost}); tight ceiling {ceiling} allows \
         under one re-fetched chunk group — a double-pay would settle a full interval higher"
    );
    // Lower bound: no under-pay. The whole blob's wire bytes were paid at least
    // once. The wire-vs-content bug skipped ~one proof's worth of delivered
    // content and would settle BELOW `wire_floor` (yet still above the coarse
    // content-only `true_cost`, which is why the floor must be `wire_floor`).
    anyhow::ensure!(
        settled_amount >= wire_floor,
        "the lane under-paid: settled {settled_amount} µUSDC, below the whole-blob WIRE cost of \
         {wire_floor} µUSDC (content-only {true_cost}) — resuming past the true content paid \
         frontier would skip billing the delivered-but-unpaid tail exactly like this"
    );

    drop(node);
    Ok(())
}

// ---- A blob whose wire cost far exceeds the opening deposit still settles once ----
//
// The multi-interval test above sizes its blob to land just over the working
// deposit. This test drives the opposite extreme: a blob whose whole-blob WIRE
// cost is ~2.5x the pool's opening deposit. The buyer opens one self-owned pool at
// `DEPOSIT_SHORT_WORKING_MICRO_USDC`, and the single `decdn get` streams the
// whole blob against it — proving the gap-driven driver's paid-frontier accounting
// stays exact when the deposit is far short of the blob: the lane settles the
// whole-blob wire cost delivered ONCE, never below it (under-pay) and never a
// re-paid prefix above it (double-pay).
//
// Delivery outruns the pool-solvency re-check on localhost, so this is one leg.
// The node's mid-stream pool-solvency gate reads `remaining = deposit −
// totalRedeemed` from an in-memory projection the settlement watcher folds from
// `PoolRedeemed` logs on its event-poll cadence, and re-reads it only every
// `POOL_RECHECK_INTERVAL`. On an instant-block anvil over loopback the whole blob
// delivers before `remaining` folds below the refundable floor `M`, so the gate
// never trips: the node delivers the full blob in one leg, and the on-chain
// `redeem` (`min(desired, remaining)`) caps its recovery at the deposit while the
// buyer still records the full wire cost. Because a mid-stream recovery top-up
// cannot be forced deterministically here, this test asserts no top-up count. The
// per-leg `content_paid_frontier` re-anchoring invariant — that a second delivery
// leg prices its paid frontier against its own leg's wire spend, not the fetch's
// summed spend — is unit-tested directly in `decdn-client`'s `sink.rs`
// (`summed_multi_leg_wire_over_maps_which_is_why_baselines_are_per_leg`).

const DEPOSIT_SHORT_RATE_PER_MB: u64 = 1000; // 0.001 USDC/MB — at the wire cap MAX_RATE_PER_MB
// Clears the pre-serve credit-window gate to OPEN the pool: a cold request's ramp
// floor is one chunk, `1 * 1000` µUSDC at the rate above, and the deposit must
// cover that floor plus the refundable floor `M`. 8000 µUSDC clears it with headroom,
// and stays far below the blob's ~20000 µUSDC wire cost so the fetch runs
// deposit-short (~2.5x). Rate, `M`, and deposit are sized together under
// `MAX_RATE_PER_MB`.
const DEPOSIT_SHORT_WORKING_MICRO_USDC: u64 = 8000;
/// The node's refundable floor `M`, sized with the rate and deposit so the
/// open-gate headroom holds: 8000 − 500 = 7500 ≥ 1000.
const DEPOSIT_SHORT_POOL_MIN_REMAINING_MICRO_USDC: u64 = 500;
/// Just over 20 MiB: its whole-blob wire cost (~0.02 USDC) is ~2.5x the opening
/// deposit, so the fetch spends well past the deposit in one leg.
const DEPOSIT_SHORT_BLOB_BYTES: usize = 20 * 1024 * 1024 + 4113;

#[tokio::test(flavor = "multi_thread")]
async fn fetch_of_blob_far_exceeding_deposit_settles_whole_wire_cost_once() -> anyhow::Result<()> {
    tokio::time::timeout(OVERALL_TIMEOUT, Box::pin(run_deposit_short_fetch()))
        .await
        .context("deposit-short reactive e2e exceeded the overall timeout")??;
    Ok(())
}

fn make_deposit_short_blob() -> Vec<u8> {
    let mut v = vec![0u8; DEPOSIT_SHORT_BLOB_BYTES];
    let mut x: u32 = 0x1357_9bdf;
    for b in &mut v {
        x ^= x << 13;
        x ^= x >> 17;
        x ^= x << 5;
        *b = x.to_le_bytes().first().copied().unwrap_or(0);
    }
    v
}

#[allow(
    clippy::too_many_lines,
    reason = "one sequential end-to-end journey: each step depends on the previous step's pool/\
              deposit state, so decomposing it would thread state through helpers without reducing \
              the journey's length or making it easier to follow"
)]
async fn run_deposit_short_fetch() -> anyhow::Result<()> {
    let _ = tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .try_init();

    ensure_decdn_cli_built()?;
    let chain = ChainFixture::launch().await?;

    let blob = make_deposit_short_blob();
    let blob_hash = Hash::new(&blob);
    let (node, hash) = NodeFixture::launch(&chain, "US", &blob).await?;
    anyhow::ensure!(
        hash == blob_hash,
        "seeded blob hash mismatch: {hash} vs {blob_hash}"
    );
    node.set_rate_per_mb(DEPOSIT_SHORT_RATE_PER_MB).await?;
    // Scale the node's refundable floor `M` down by the same factor as the rate so
    // the deposit-short structure survives the lowered `MAX_RATE_PER_MB`: at the
    // default `M` (1 USDC) an 8000 µUSDC deposit could never clear the open gate.
    node.set_pool_min_remaining_deposit(DEPOSIT_SHORT_POOL_MIN_REMAINING_MICRO_USDC)
        .await?;

    let client_dir = tempfile::tempdir().context("client tempdir")?;
    #[cfg(unix)]
    std::fs::set_permissions(
        client_dir.path(),
        std::os::unix::fs::PermissionsExt::from_mode(0o700),
    )
    .context("chmod client dir 0o700")?;
    eth_identity::generate_and_persist(client_dir.path(), TOPUP_KEYSTORE_PASSWORD, false)
        .context("generate buyer keystore")?;
    let keystore = eth_identity::keystore_path(client_dir.path());
    let buyer =
        eth_identity::load_signer(&keystore, TOPUP_KEYSTORE_PASSWORD).context("load buyer")?;
    let buyer_addr = buyer.address();
    chain.fund_eth(buyer_addr, 100).await?;
    // Well above the opening deposit: covers the open and any recovery top-up a
    // slower host might drive, with headroom. The test does not depend on a count.
    chain
        .mint_usdc(buyer_addr, U256::from(5 * DEPOSIT_SHORT_WORKING_MICRO_USDC))
        .await
        .context("mint buyer USDC")?;

    // Pre-open and pre-record the pool, and never restart the daemon — same
    // reasoning as the multi-interval test above: this keeps the journey to
    // exactly ONE `decdn get` invocation, so the recovery top-up branch is the
    // only thing that can move the byte offset, and the settle measurement below
    // is not corrupted by a cross-invocation resume.
    let deployment = Deployment {
        chain_id: chain.chain_id(),
        payment_pool: chain.addrs().payment_pool,
    };
    let nonce_floor = ensure_allowance(
        &chain.provider_for(&buyer),
        chain.usdc(),
        buyer_addr,
        chain.addrs().payment_pool,
        None,
    )
    .await
    .context("approve PaymentPool")?;
    let pool = PaymentPool::new(chain.addrs().payment_pool, chain.provider_for(&buyer));
    let (opened, _unrecorded) = open_pool(
        &pool,
        deployment,
        chain.usdc(),
        buyer_addr,
        U256::from(DEPOSIT_SHORT_WORKING_MICRO_USDC),
        None,
        None,
        nonce_floor,
    )
    .await
    .context("open buyer pool")?;
    let lane = {
        // Scoped: the CLI subprocess opens its own handle on the same redb file
        // and the store is single-writer.
        let store = RedbBuyerPoolStore::open(client_dir.path()).context("open buyer store")?;
        store.record(&opened.state).context("record pool")?;
        cli_lane(&store, &buyer, opened.state.pool_id, node.operator_addr())?
    };
    // No node-side readiness wait: the node serves the pool as soon as its
    // `getPool` view resolves the on-chain deposit (the `open_pool` receipt is
    // awaited above); a lane only appears in the node's store on the first voucher.

    let out = client_dir.path().join("blob.bin");
    let args = topup_fetch_argv_with_deposits(
        &chain,
        &node,
        &blob_hash,
        client_dir.path(),
        &keystore,
        &out,
        DEPOSIT_SHORT_WORKING_MICRO_USDC,
    );

    // Exactly one *delivering* invocation — same reasoning as the multi-interval
    // test: a blind cross-invocation retry would let a second run resume from
    // whatever the first flushed, corrupting the whole-blob cost measurement below.
    // The one exception is the node's serve-path readiness race: right after
    // `openPool` mines, the node can answer `NotFound` for the brief window before
    // its `getPool` view resolves the new pool (there is no pool-open event to wait
    // on). A pure readiness `NotFound` delivers no byte and writes no data, so
    // re-invoking is safe and cannot corrupt the measurement; the moment any byte
    // lands the loop stops retrying.
    let partial = client_dir.path().join("blob.bin.decdn");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    // The delivering run's stderr, at `CLIENT_DEBUG_LOG`: every money assertion
    // below prints it, so a load-dependent miss arrives with its leg trail.
    let cli_stderr = loop {
        let output = tokio::process::Command::from({
            let mut cmd = decdn_command(client_dir.path(), TOPUP_KEYSTORE_PASSWORD)?;
            cmd.env("RUST_LOG", CLIENT_DEBUG_LOG);
            cmd
        })
        .arg("get")
        .args(&args)
        .output()
        .await
        .context("spawn decdn get")?;
        if output.status.success() {
            break String::from_utf8_lossy(&output.stderr).into_owned();
        }
        // Retry ONLY the serve-path readiness race, and only before any byte lands.
        // The race surfaces as a `NotFound` — the node's collapsed pre-serve refusal
        // while its `getPool` view is still resolving the freshly-opened pool. Any
        // other pre-delivery failure (a transport fault, a CLI error) is a real
        // regression and must fail fast, never be masked by a later attempt's
        // success. Anything already on disk means delivery began: re-invoking would
        // resume from that flushed prefix and corrupt the cost measurement.
        let stderr = String::from_utf8_lossy(&output.stderr);
        let readiness_race = stderr.contains("NotFound");
        let progressed = out.exists()
            || std::fs::read_dir(partial.join("data")).is_ok_and(|dir| {
                dir.flatten()
                    .any(|e| e.metadata().is_ok_and(|m| m.len() > 0))
            });
        anyhow::ensure!(
            readiness_race && !progressed && tokio::time::Instant::now() < deadline,
            "decdn get failed (readiness race = {readiness_race}, delivered bytes on disk = \
             {progressed}): {stderr}"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    };

    // Byte-exact delivery. A paid frontier that ever ran PAST the true one shows up
    // here: the store would hold no verified bytes over the skipped span, and
    // the blob would never complete.
    let got = std::fs::read(&out).context("read output")?;
    anyhow::ensure!(
        got == blob,
        "the deposit-short blob must be byte-exact: got {} bytes, expected {}",
        got.len(),
        blob.len()
    );
    anyhow::ensure!(
        !partial.exists(),
        "the store must be removed, not left beside --output: {}",
        partial.display()
    );

    // The money bound, two-sided over WIRE bytes — see the multi-interval test
    // above for why the floor must be the wire cost and not the content-only one.
    let blob_len = u64::try_from(blob.len()).context("blob length as u64")?;
    let ceil_cost = |bytes: u64| {
        U256::from(bytes)
            .saturating_mul(U256::from(DEPOSIT_SHORT_RATE_PER_MB))
            .div_ceil(U256::from(MB_BYTES))
    };
    let whole_wire = align_range(0, 0, blob_len)
        .context("align whole blob")?
        .wire_len();
    let wire_floor = ceil_cost(whole_wire);
    // Delivery outruns the solvency re-check here, so the blob normally settles in
    // one leg at `wire_floor` plus the per-voucher `ceil` roundings. Four chunk
    // groups of headroom absorbs those roundings and — should a slower host let the
    // re-check trip and drive a group-snapped reactive resume — each resumed leg's
    // sub-group re-fetch and left-boundary proof path, while staying far below the
    // 1000 a genuine re-paid chunk would add.
    let one_group_cost = ceil_cost(decdn_bao_range::CHUNK_GROUP_BYTES);
    let ceiling = wire_floor.saturating_add(one_group_cost.saturating_mul(U256::from(4u64)));

    let store = RedbBuyerPoolStore::open(client_dir.path()).context("open buyer store")?;
    let persisted = store
        .get_by_owner(deployment, buyer_addr)
        .context("read persisted pool")?
        .ok_or_else(|| anyhow::anyhow!("buyer pool not recorded after fetch"))?;
    let settled_amount = persisted
        .lane_progress(lane)
        .ok_or_else(|| anyhow::anyhow!("lane watermark not recorded after fetch"))?
        .last_amount;

    anyhow::ensure!(
        settled_amount >= wire_floor,
        "under-pay: settled {settled_amount} µUSDC, below the whole-blob WIRE cost of \
         {wire_floor} µUSDC. A paid frontier derived from a stale per-leg baseline \
         overshoots the true one and skips billing exactly this way. decdn get stderr:\n\
         {cli_stderr}"
    );
    anyhow::ensure!(
        settled_amount <= ceiling,
        "double-pay: settled {settled_amount} µUSDC against a whole-blob WIRE cost of \
         {wire_floor} µUSDC (ceiling {ceiling}); a re-paid chunk would add 1000. decdn get \
         stderr:\n{cli_stderr}"
    );

    // The buyer's local record mirrors the chain: whatever the escrow ended at —
    // the opening deposit if no recovery top-up fired, or a raised deposit if a
    // slower host let one land — the persisted deposit equals the on-chain deposit.
    let onchain = pool
        .getPool(opened.state.pool_id)
        .call()
        .await
        .context("read on-chain pool")?
        .deposit;
    anyhow::ensure!(
        U256::from(onchain) == persisted.deposit,
        "the persisted deposit must match the chain: local {} vs chain {onchain}",
        persisted.deposit
    );

    drop(node);
    Ok(())
}
