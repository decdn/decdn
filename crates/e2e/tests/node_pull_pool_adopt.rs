//! Live anvil-backed e2e for the recovery of a paid pool whose records one side,
//! or both, have lost (#2072).
//!
//! The buyer store (`buyer.redb`, under `identity.data_dir`) is the node's only
//! local record that it owns a funded `PaymentPool` deposit. A reset data dir —
//! a moved volume, a re-provisioned host — loses it. A node that cannot recover
//! from that opens a *second* deposit beside the first, forgets that one too,
//! and once its wallet is drained every cache-miss pull fails
//! `ERC20: transfer amount exceeds balance` with its own escrow sitting idle
//! on-chain — against ADR 003 § Deposit Economics, which says a pool is opened once,
//! reused and fully refundable.
//!
//! The unit tests in `crates/node/src/buyer_pool.rs` cover the adoption
//! DECISION (newest `Open` wins, a `Closing` pool is skipped, an unreachable
//! chain adopts nothing) against a mocked transport. Three things only exist
//! against a real chain and a real upstream daemon, and this is what pins them:
//!
//!   1. **The `getPools` / `getPool` / `getWatermark` bindings decode.** They are
//!      hand-written `sol!` declarations; a wrong type or field order
//!      mis-decodes silently everywhere except here.
//!   2. **No second `openPool` lands.** The owner's on-chain pool count is read
//!      back after the restart, which is the only place the "escrow a second
//!      deposit" bug was ever observable.
//!   3. **The lane still buys bytes at their price.** A buyer with no record of
//!      a lane starts it at zero, and a voucher at or below the contract's
//!      watermark redeems nothing. The provider rejects it: with the buyer's own
//!      voucher when it holds the lane, and with no proof when it lost its store
//!      too, where the buyer reads the contract. Only a real provider redeeming
//!      real vouchers shows that the lane then pays the exact price.
//!   4. **An operator can read any of it.** `redb` holds an exclusive lock on
//!      `buyer.redb` for the daemon's lifetime, so the read has to cross the
//!      admin RPC — a mocked store proves nothing about that. An operator who
//!      runs `decdn pool list` against a healthy node must not read its output
//!      as corroboration of the forgotten-pool bug, which is what a silently
//!      opened second store produces (#2078).
//!
//! Topology mirrors `node_pull_topup.rs`: a cold pull-through SERVER that holds
//! nothing, satisfying a client miss only by a paid pull from a PROVIDER that
//! holds the blob.
//!
//! Run the daemons with `DECDN_NODE_LOG="warn,decdn_node=debug"` to see their
//! debug logs through the harness.

#![cfg(feature = "anvil-e2e")]

use std::time::Duration;

use alloy::primitives::U256;
use alloy::signers::local::PrivateKeySigner;
use anyhow::Context;
use decdn_e2e::chain::ChainFixture;
use decdn_e2e::cli::{decdn_command, ensure_decdn_cli_built};
use decdn_e2e::client::ClientFixture;
use decdn_e2e::node::{KEYSTORE_PASSWORD, NodeFixture};
use decdn_incentive::payment_pool::{PaymentPool, enumerate_owned_pools};

/// Overall ceiling so an unbounded await fails fast. This journey stands up two
/// daemons plus a chain, drives two paid pulls and restarts a daemon in between,
/// so it needs the full standard tier.
const OVERALL_TIMEOUT: Duration = Duration::from_mins(5);

/// Bytes per bao chunk group (matches `decdn_bao_range::IROH_BLOCK_SIZE`).
const CHUNK_GROUP: usize = 16 * 1024;

/// 0.001 USDC/MB, at the wire cap `MAX_RATE_PER_MB`, priced identically on both
/// hops so the quote is at the SERVER's ADR 041 buy ceiling, its own sell rate.
const RATE_PER_MB: u64 = 1000;

/// The SERVER's buyer working deposit. Sized generously relative to both blobs
/// so neither pull exhausts it: this journey is about losing the record of the
/// pool, not about running it down, and a recovery top-up would add a second
/// on-chain write to reason about.
const SERVER_WORKING_DEPOSIT: u64 = 1_000_000;

/// The refundable floor `M`, set on both nodes so the seller-side pre-serve gate
/// (#1518) and the buyer's pacer estimate agree. Well under the working deposit
/// so the open gate clears with room.
const POOL_MIN_REMAINING: u64 = 2_000;

/// USDC minted to the SERVER operator. Deliberately generous: an under-funded
/// wallet is its own failure mode, and this journey must fail only if adoption
/// fails.
const SERVER_BUYER_USDC: u64 = 1_000_000_000;

/// Deterministic pseudo-random blob spanning many chunk groups.
fn make_blob(len: usize) -> Vec<u8> {
    let mut v = vec![0u8; len];
    let mut x: u32 = 0x51ED_270B;
    for b in &mut v {
        x ^= x << 13;
        x ^= x >> 17;
        x ^= x << 5;
        *b = x.to_le_bytes().first().copied().unwrap_or(0);
    }
    v
}

/// Which side of the SERVER's lane to the PROVIDER loses its record of it, after
/// the PROVIDER redeemed the first pull.
#[derive(Clone, Copy)]
struct Lost {
    buyer: bool,
    seller: bool,
    /// The SERVER restarts after the loss. One that runs on keeps its lane in
    /// memory, with the chain it metered on.
    server_restarts: bool,
}

/// A node that has lost its buyer store adopts the pool it already owns on
/// chain, resumes its lane from the voucher the provider still holds, and keeps
/// buying, without escrowing a second deposit.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_lost_its_buyer_store_adopts_its_pool_instead_of_opening_a_second()
-> anyhow::Result<()> {
    journey(Lost {
        buyer: true,
        seller: false,
        server_restarts: true,
    })
    .await
}

/// A provider that has lost its store after a redemption starts the lane at what
/// the chain paid. The buyer, which still holds its record, pays on from there.
#[tokio::test(flavor = "multi_thread")]
async fn a_provider_that_lost_its_store_resumes_the_lane_the_buyer_holds() -> anyhow::Result<()> {
    journey(Lost {
        buyer: false,
        seller: true,
        server_restarts: true,
    })
    .await
}

/// The same loss while the buyer runs on: it joins the live chain of its lane,
/// and the provider, which starts at what the chain paid, takes it from there.
#[tokio::test(flavor = "multi_thread")]
async fn a_running_buyer_pays_on_after_its_provider_lost_its_store() -> anyhow::Result<()> {
    journey(Lost {
        buyer: false,
        seller: true,
        server_restarts: false,
    })
    .await
}

/// With both records lost, the provider rejects the buyer's first voucher and has
/// no signature to prove it. The buyer reads what the chain paid, and resumes.
#[tokio::test(flavor = "multi_thread")]
async fn a_lane_that_both_sides_lost_resumes_at_what_the_chain_paid() -> anyhow::Result<()> {
    journey(Lost {
        buyer: true,
        seller: true,
        server_restarts: true,
    })
    .await
}

async fn journey(lost: Lost) -> anyhow::Result<()> {
    // Fail before the chain and two daemons come up, not five minutes in.
    ensure_decdn_cli_built()?;
    tokio::time::timeout(OVERALL_TIMEOUT, Box::pin(run(lost)))
        .await
        .context("buyer-pool adoption e2e exceeded the overall timeout")??;
    Ok(())
}

#[allow(
    clippy::too_many_lines,
    reason = "one sequential end-to-end journey: each step depends on the previous step's \
              on-chain/daemon state, so decomposing it would thread state through helpers \
              without reducing the journey's length or making it easier to follow"
)]
async fn run(lost: Lost) -> anyhow::Result<()> {
    let _ = tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .try_init();

    let chain = ChainFixture::launch().await?;

    // Two blobs, both only on the PROVIDER. The first drives the pull that opens
    // the SERVER's pool and advances a lane; the second is fetched after the
    // store loss, so it can only be served if the adopted pool still buys.
    // `second` is deliberately SMALLER than `first`. A lane that restarts at zero
    // signs a cumulative priced on `second` alone, which is below the watermark
    // the first pull left — a stale cumulative `redeemMany` pays nothing for.
    // Sizing `second` larger would let a from-zero cumulative clear the watermark
    // by accident.
    let first = make_blob(6 * CHUNK_GROUP + 37);
    let second = make_blob(2 * CHUNK_GROUP + 11);

    // The namespace the SERVER requests in. It exists before the provider
    // launches, so the provider's origin root lists it: a miss in a non-zero
    // namespace reads only the roots that list it (#3038).
    let publisher = PrivateKeySigner::random();
    chain.vet_publisher(publisher.address()).await?;
    let namespace = chain.create_namespace(&publisher).await?;

    let (provider, hashes) =
        NodeFixture::launch_with_blobs_serving(&chain, "US", &[&first, &second], &[namespace])
            .await?;
    let (first_hash, second_hash) = {
        let mut it = hashes.into_iter();
        let a = it.next().context("provider missing first hash")?;
        let b = it.next().context("provider missing second hash")?;
        (a, b)
    };
    provider.set_rate_per_mb(RATE_PER_MB).await?;
    provider
        .set_pool_min_remaining_deposit(POOL_MIN_REMAINING)
        .await?;

    // Seat the provider as an authorized origin so the SERVER's on-chain
    // `OriginAssignment` directory resolves it on a miss. Before the server
    // launches, so the server enumerates it at directory bring-up.
    chain
        .add_origin(&publisher, namespace, provider.operator_addr())
        .await?;

    let server = NodeFixture::launch_pull_through_cache(&chain, "US", &[&provider]).await?;
    server.set_rate_per_mb(RATE_PER_MB).await?;
    server
        .set_buyer_working_deposit(SERVER_WORKING_DEPOSIT)
        .await?;
    server
        .set_pool_min_remaining_deposit(POOL_MIN_REMAINING)
        .await?;
    chain
        .fund_node_as_buyer(server.operator_addr(), U256::from(SERVER_BUYER_USDC))
        .await?;

    let client = ClientFixture::new(&chain).await?;

    // First fetch: the SERVER misses, opens its buyer pool, pulls from the
    // provider and pays it. On return the pool exists on chain and its lane to the
    // provider carries a non-zero cumulative.
    let (mut session, got_first) = client
        .open_session_in_namespace(&chain, &server, first_hash, namespace)
        .await
        .context("client session set-up (first node-to-node pull)")?;
    anyhow::ensure!(
        got_first == first,
        "the first pull delivered the wrong bytes"
    );
    anyhow::ensure!(
        second.len() < first.len(),
        "this journey needs `second` smaller than `first`, so a lane resumed from zero \
         regresses below the watermark the first pull left (got {} vs {})",
        second.len(),
        first.len()
    );

    let pool_contract = PaymentPool::new(chain.addrs().payment_pool, chain.admin().clone());
    let owner = server.operator_addr();

    let before = enumerate_owned_pools(&pool_contract, owner).await?;
    anyhow::ensure!(
        before.len() == 1,
        "the first pull must open exactly one pool, found {}",
        before.len()
    );
    let original_pool = *before.first().context("pool id")?;

    // The provider must have redeemed the whole first pull before a store is
    // destroyed: with less, what the lost record held would be unpaid value, and
    // the lane would not be one the chain shows paid in full.
    let first_price = price_micro_usdc(first.len());
    let watermark = decdn_e2e::poll(Duration::from_mins(1), || async {
        let w = pool_contract
            .getWatermark(original_pool, owner, provider.operator_addr())
            .call()
            .await
            .context("read the SERVER's lane watermark")?;
        Ok((w >= first_price).then_some(w))
    })
    .await?
    .context("the provider never redeemed the SERVER's first pull")?;

    lose_records(lost, &provider, &server).await?;
    let rejected = "decdn_serve_stream_voucher_rejected_total";
    let rejected_before = provider.scrape_metric(rejected).await?;

    // (1) Nothing was opened at bootstrap. The node opens lazily on a miss, so
    // this alone cannot catch a reverted adoption — assertion (4) is where a
    // second deposit would appear.
    let at_boot = enumerate_owned_pools(&pool_contract, owner).await?;
    anyhow::ensure!(
        at_boot == before,
        "bootstrap must not open a pool (before {before:?}, at_boot {at_boot:?})"
    );

    // (2) The second fetch completes. It can only do so if the SERVER pays the
    // provider above the contract's watermark: the provider rejects a voucher at or
    // below it, whether it holds the lane or read that amount from the chain.
    let got_second = fetch_when_ready(&client, &mut session, second_hash, namespace)
        .await
        .context("node-to-node fetch after a store was lost")?;
    anyhow::ensure!(
        got_second == second,
        "the fetch after the loss must complete byte-exact: got {} bytes, expected {}",
        got_second.len(),
        second.len()
    );
    // Only a buyer that lost its record starts below what the provider knows.
    let rejections = provider.scrape_metric(rejected).await? - rejected_before;
    anyhow::ensure!(
        rejections == u64::from(lost.buyer),
        "the provider rejects the SERVER's first voucher exactly when the SERVER lost the \
         record of its lane, got {rejections} rejection(s)"
    );

    // (3) The lane's on-chain watermark advanced past where it stood before the
    // store was lost — the node really bought those bytes rather than delivering
    // them against vouchers that pay nothing.
    let advanced = decdn_e2e::poll(Duration::from_mins(1), || async {
        let w = pool_contract
            .getWatermark(original_pool, owner, provider.operator_addr())
            .call()
            .await
            .context("re-read the SERVER's lane watermark")?;
        Ok((w > watermark).then_some(w))
    })
    .await?
    .with_context(|| {
        format!(
            "the lane watermark never advanced past {watermark} after the loss — the resumed \
             lane signed cumulatives the contract pays nothing for"
        )
    })?;
    // The delta is the SECOND blob's own price, not some smaller remainder. A
    // lane resumed from zero could only ever move the watermark by less, because
    // the contract pays the increment over what it already holds.
    let paid = advanced - watermark;
    let expected = price_micro_usdc(second.len());
    anyhow::ensure!(
        paid == expected,
        "the resumed lane must pay the second blob's full price: expected {expected}, \
         paid {paid} (watermark {watermark} -> {advanced})"
    );

    // (4) Still exactly one pool. A node that failed to adopt would have opened a
    // second one to serve the fetch above, which is the bug's only on-chain trace.
    let after = enumerate_owned_pools(&pool_contract, owner).await?;
    anyhow::ensure!(
        after == before,
        "a node that lost its buyer store must adopt the pool it owns, not open a second \
         (before {before:?}, after {after:?})"
    );

    // (5) The operator can SEE all of the above from the CLI (#2078). Everything
    // up to here is invisible without a `cast` call, and a `pool list` that
    // silently reads a different store reports `pools=0` on this healthy node —
    // which an operator reads as corroboration of the forgotten-pool bug.
    assert_operator_can_read_the_adopted_pool(&server, original_pool).await?;

    Ok(())
}

/// Fetch `hash` from a node when it or its provider has just restarted. Until it
/// has an open path to its provider, its miss is a refusal that reached no voucher, so the fetch asks
/// again.
async fn fetch_when_ready(
    client: &ClientFixture,
    session: &mut decdn_e2e::client::PoolSession,
    hash: decdn_cache::Hash,
    namespace: U256,
) -> anyhow::Result<Vec<u8>> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        match client.fetch_once(session, hash, 0, namespace).await {
            Err(err)
                if err.is::<decdn_client::UpstreamRefused>()
                    && tokio::time::Instant::now() < deadline =>
            {
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
            end => return end,
        }
    }
}

/// Destroy the records `lost` names, and restart their nodes.
async fn lose_records(
    lost: Lost,
    provider: &NodeFixture,
    server: &NodeFixture,
) -> anyhow::Result<()> {
    if lost.seller {
        lose_stores(provider, &["lanes.redb", "settle.redb"]).await?;
    }
    if !lost.server_restarts {
        return Ok(());
    }
    // A SERVER that restarts holds no connection to the process that the PROVIDER
    // replaced.
    let buyer: &[&str] = if lost.buyer { &["buyer.redb"] } else { &[] };
    lose_stores(server, buyer).await
}

/// Destroy `files` in `node`'s data dir, as a reset data dir would, and restart
/// it. Everything else — keystore, on-chain registration, cache — survives.
async fn lose_stores(node: &NodeFixture, files: &[&str]) -> anyhow::Result<()> {
    node.stop()?;
    for file in files {
        let path = node.data_dir().join(file);
        std::fs::remove_file(&path).with_context(|| format!("remove {}", path.display()))?;
    }
    node.restart().await
}

/// Drive the real `decdn` binary against the live daemon and pin the operator's
/// view of its buyer pool (#2078).
///
/// Only reachable against a real daemon: `redb` holds an exclusive lock on
/// `buyer.redb` for the node's lifetime, so the read has to go over the admin
/// RPC, and a unit test with a mocked store proves nothing about that.
async fn assert_operator_can_read_the_adopted_pool(
    server: &NodeFixture,
    adopted: alloy::primitives::B256,
) -> anyhow::Result<()> {
    let adopted_hex = format!("{adopted:#x}");
    let client_store = server.data_dir().join("buyer-pools.redb");

    // `decdn pool list` against the node's config asks the daemon, reports the
    // pool it actually adopted, names `buyer.redb`, and — the regression —
    // leaves no client store behind.
    let out = tokio::process::Command::from(decdn_command(server.data_dir(), KEYSTORE_PASSWORD)?)
        .args(["pool", "list", "--config"])
        .arg(server.config_path())
        .kill_on_drop(true)
        .output()
        .await
        .context("spawn decdn pool list")?;
    anyhow::ensure!(
        out.status.success(),
        "decdn pool list failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    anyhow::ensure!(
        stdout.contains("buyer.redb") && stdout.contains("pools=1"),
        "pool list must name the daemon's store and report its pool, got: {stdout}"
    );
    anyhow::ensure!(
        stdout.contains(&adopted_hex[..12]),
        "pool list must show the adopted pool id {adopted_hex}, got: {stdout}"
    );
    anyhow::ensure!(
        !client_store.exists(),
        "pool list must not create {} inside a node data dir",
        client_store.display()
    );

    // `decdn pool open` is refused rather than escrowing a second deposit into
    // a store the daemon never reads. Every other required argument is supplied,
    // so a clap rejection cannot be mistaken for the guard firing.
    let out = tokio::process::Command::from(decdn_command(server.data_dir(), KEYSTORE_PASSWORD)?)
        .args([
            "pool",
            "open",
            "--deposit-micro-usdc",
            "1000000",
            "--config",
        ])
        .arg(server.config_path())
        .kill_on_drop(true)
        .output()
        .await
        .context("spawn decdn pool open")?;
    anyhow::ensure!(
        !out.status.success(),
        "decdn pool open must be refused on a node data dir, but it succeeded: {}",
        String::from_utf8_lossy(&out.stdout)
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    anyhow::ensure!(
        stderr.contains("buyer.redb"),
        "the refusal must name the daemon's store, got: {stderr}"
    );
    anyhow::ensure!(
        !client_store.exists(),
        "a refused pool open must not create {}",
        client_store.display()
    );

    Ok(())
}

/// The whole-blob wire price at [`RATE_PER_MB`], rounded up the way the contract
/// and the ledger both round: a partial megabyte is charged.
fn price_micro_usdc(bytes: usize) -> u64 {
    const MB: u128 = 1024 * 1024;
    let cost = (bytes as u128 * u128::from(RATE_PER_MB)).div_ceil(MB);
    u64::try_from(cost).unwrap_or(u64::MAX)
}
