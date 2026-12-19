//! A registration costs only gas, so it must not grow the list every node and
//! client pages (#3247), and an origin that registers with no deposit must
//! still be reachable without that list (ADR 042 § Origins).
//!
//! 1. Gas-only registrations, and one deposit cycled through an operator that
//!    joins and withdraws in the same epoch, leave `getParticipatingNodes`
//!    empty.
//! 2. A cache node boots. Its list and its participating set hold itself only.
//! 3. A vetted publisher seats an origin with no deposit while the cache runs.
//!    The cache learns the seat on an early seat re-read, which pulls its
//!    registry snapshot forward, which reads the origin's registration by
//!    address. A client then fetches the origin's blob through the cache. The
//!    fetch budget is shorter than the registry's five-minute interval, so the
//!    periodic re-read alone cannot pass it.
//! 4. A second cache boots with the seat already in place and fetches the blob
//!    at once: its boot registry snapshot reads the origin, so the seats load
//!    first.
//!
//! Gated behind the `anvil-e2e` feature. Requires `anvil` + `forge` on `PATH`
//! and the `decdn-node` binary built:
//!
//! ```bash
//! cargo build -p decdn-node
//! cargo nextest run -p decdn-e2e --features anvil-e2e -E 'binary(registry_free_registrations)'
//! ```

#![cfg(feature = "anvil-e2e")]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::duration_suboptimal_units
)]

use std::time::Duration;

use alloy::primitives::{Address, U256};
use alloy::signers::local::PrivateKeySigner;
use anyhow::Context;
use decdn_e2e::chain::ChainFixture;
use decdn_e2e::client::ClientFixture;
use decdn_e2e::node::NodeFixture;

/// The journey waits out an early seat re-read, which runs at most once a
/// minute.
const OVERALL_TIMEOUT: Duration = decdn_e2e::timeout::HEAVY;

/// How long the cache gets to learn the origin and deliver: a seat re-read and
/// a registry re-read, each held back at most a minute, and well inside the
/// registry's five-minute interval.
const FETCH_BUDGET: Duration = Duration::from_secs(200);

/// How long the second cache gets. No seat is new to it, so nothing pulls its
/// registry snapshot forward, and only the boot read can have the origin.
const BOOTED_FETCH_BUDGET: Duration = Duration::from_secs(45);

/// Gas-only registrations to send.
const JUNK: usize = 8;

/// USDC (base units) the cache pays the origin from.
const CACHE_BUYER_USDC: u64 = 1_000_000_000;

#[tokio::test(flavor = "multi_thread")]
async fn free_registrations_stay_off_the_list_and_an_origin_still_serves() -> anyhow::Result<()> {
    tokio::time::timeout(OVERALL_TIMEOUT, Box::pin(run()))
        .await
        .context("the free-registrations journey exceeded the overall timeout")??;
    Ok(())
}

#[allow(
    clippy::cognitive_complexity,
    reason = "sequential on-chain journey: each step depends on the previous step's chain state"
)]
async fn run() -> anyhow::Result<()> {
    let _ = tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .try_init();

    let chain = ChainFixture::launch().await?;

    // The origin's backend serves namespace 1, so its publisher takes the
    // first namespace.
    let publisher = PrivateKeySigner::random();
    chain.vet_publisher(publisher.address()).await?;
    let namespace = chain.create_namespace(&publisher).await?;
    anyhow::ensure!(namespace == U256::from(1), "first namespace: {namespace}");
    let payload = vec![0x42u8; 300 * 1024];
    let (origin, hash) = NodeFixture::launch_bare(&chain, "DE", &payload).await?;

    // ---- 1. Registrations that cost only gas.
    for _ in 0..JUNK {
        register(&chain, &PrivateKeySigner::random()).await?;
    }
    let cycler = PrivateKeySigner::random();
    let one_epoch = chain.deposit_for_epochs(cycler.address(), 1).await?;
    chain.fund_deposit(&cycler, one_epoch).await?;
    register(&chain, &cycler).await?;
    assert_eq!(chain.listed_operators().await?, vec![cycler.address()]);
    chain
        .withdraw_deposit(&cycler, U256::MAX, cycler.address())
        .await?;
    assert!(chain.is_registered(cycler.address()).await?);

    let origin_secret =
        decdn_common::identity::load(origin.data_dir()).context("origin node key")?;
    let origin_addr = format!("/ip4/127.0.0.1/udp/{}/quic-v1", origin.bind_port());
    chain
        .register_node_raw(origin.operator(), &origin_secret, "DE", &origin_addr)
        .await?;
    assert!(chain.is_registered(origin.operator_addr()).await?);
    assert_eq!(
        chain.listed_operators().await?,
        Vec::<Address>::new(),
        "no registration without a run is listed"
    );

    // ---- 2. The cache sees itself only.
    let cache = NodeFixture::launch_pull_through_cache(&chain, "US", &[&origin]).await?;
    chain
        .fund_node_as_buyer(cache.operator_addr(), U256::from(CACHE_BUYER_USDC))
        .await?;
    assert_eq!(chain.listed_operators().await?, vec![cache.operator_addr()]);
    assert_eq!(
        cache.scrape_metric("decdn_participating_set_count").await?,
        1
    );

    // ---- 3. Seat the origin while both daemons run, then fetch through the
    // cache.
    chain
        .add_origin(&publisher, namespace, origin.operator_addr())
        .await?;
    decdn_e2e::time::mine_past_snapshot_margin(chain.admin()).await?;
    let client = ClientFixture::new(&chain).await?;
    let outcome = client
        .fetch_with_deadline(&chain, &cache, hash, namespace, FETCH_BUDGET)
        .await
        .context("the cache never reached the deposit-free origin")?;
    assert_eq!(outcome.bytes, payload);
    assert!(
        cache.scrape_metric("decdn_node_pull_success_total").await? >= 1,
        "the cache pulled the blob from the origin"
    );
    assert!(
        !chain.is_active(origin.operator_addr()).await?,
        "the origin never participates"
    );
    assert_eq!(
        cache.scrape_metric("decdn_participating_set_count").await?,
        1,
        "an origin the snapshot reads by address stays out of the participating set"
    );

    // ---- 4. A cache that boots after the seat knows the origin from boot.
    let booted = NodeFixture::launch_pull_through_cache(&chain, "US", &[&origin]).await?;
    chain
        .fund_node_as_buyer(booted.operator_addr(), U256::from(CACHE_BUYER_USDC))
        .await?;
    let outcome = client
        .fetch_with_deadline(&chain, &booted, hash, namespace, BOOTED_FETCH_BUDGET)
        .await
        .context("a cache that booted after the seat does not know the origin")?;
    assert_eq!(outcome.bytes, payload);
    Ok(())
}

/// Register `operator` under a fresh node id, with gas and no deposit of its
/// own.
async fn register(chain: &ChainFixture, operator: &PrivateKeySigner) -> anyhow::Result<()> {
    chain.fund_eth(operator.address(), 1).await?;
    chain
        .register_node_raw(
            operator,
            &iroh::SecretKey::generate(),
            "US",
            "/ip4/127.0.0.1/udp/1/quic-v1",
        )
        .await
}
