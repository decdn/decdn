//! Cross-layer proof of the service-fee path: a paid delivery's redemption
//! leaves the protocol share in the `PaymentPool`, a sweep burns the whole fee
//! total over CCTP, the receive mints it to `FeeRouter`, and a forward pays the
//! router's balance to the fee recipient.
//!
//! The admin account makes all three calls. It is no operator and holds no role
//! on either contract. Before the first redemption the fee total is zero, so
//! the same sweep reverts on the pool's minimum.
//!
//! Gated behind the `anvil-e2e` feature (off by default). Requires `anvil` +
//! `forge` on `PATH` and a built `decdn-node` binary:
//!
//! ```bash
//! cargo build -p decdn-node
//! cargo nextest run -p decdn-e2e --features anvil-e2e -E 'binary(sweep_fees)'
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

use alloy::primitives::U256;
use anyhow::Context;
use decdn_e2e::assert::expect_revert_anyhow;
use decdn_e2e::bindings::PaymentPool;
use decdn_e2e::chain::{ChainFixture, FEE_RECIPIENT, MIN_SWEEP};
use decdn_e2e::client::ClientFixture;
use decdn_e2e::node::NodeFixture;
use decdn_e2e::poll;

const MIB: usize = 1024 * 1024;

/// Overall ceiling: the standard journey tier. Cleanup (anvil kill, daemon kill)
/// runs on drop even on timeout.
const OVERALL_TIMEOUT: Duration = decdn_e2e::timeout::STANDARD;

#[tokio::test(flavor = "multi_thread")]
async fn a_swept_fee_reaches_the_fee_recipient() -> anyhow::Result<()> {
    tokio::time::timeout(OVERALL_TIMEOUT, Box::pin(run()))
        .await
        .context("sweep e2e exceeded the overall timeout")??;
    Ok(())
}

async fn run() -> anyhow::Result<()> {
    let _ = tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .try_init();

    let chain = ChainFixture::launch().await?;
    let router = chain.addrs().fee_router;

    // ---- No redemption yet: the fee total is under the pool's minimum.
    assert_eq!(chain.unswept_fees().await?, U256::ZERO);
    let err = chain
        .sweep()
        .await
        .expect_err("a sweep with no fees must revert");
    expect_revert_anyhow::<PaymentPool::BelowMinSweep>(&err, "sweep below the minimum")?;

    // ---- Pay for 8 MiB (~80 micro-USDC). The protocol share of the
    // redemption is a tenth of it, above the fixture's minimum.
    let payload = vec![0xFEu8; 8 * MIB];
    let (node, hashes) =
        NodeFixture::launch_with_blobs(&chain, "US", &[payload.as_slice()]).await?;
    let hash = hashes.first().copied().context("no hash for the blob")?;
    let client = ClientFixture::new(&chain).await?;
    let (_session, got) = client.open_session(&chain, &node, hash).await?;
    anyhow::ensure!(got == payload, "the delivery must be byte-exact");
    poll(Duration::from_secs(90), || async {
        let fees = chain.unswept_fees().await?;
        Ok((fees >= U256::from(MIN_SWEEP)).then_some(()))
    })
    .await?
    .context("the pool's fee total never reached the minimum sweep")?;

    // ---- Sweep. The amount is read from the event: a later redemption of the
    // same lane can land at any time and start the next total.
    let (sweep_tx, swept) = chain.sweep().await.context("sweep the fee total")?;
    anyhow::ensure!(swept >= U256::from(MIN_SWEEP), "swept {swept}");
    assert_eq!(
        chain.usdc_balance(router).await?,
        U256::ZERO,
        "the burn alone mints nothing"
    );

    // ---- Receive: CCTP mints the whole total to the router.
    chain.receive_sweep(sweep_tx).await?;
    assert_eq!(chain.usdc_balance(router).await?, swept);
    assert_eq!(chain.usdc_balance(FEE_RECIPIENT).await?, U256::ZERO);

    // ---- Forward: the router's whole balance goes to the fee recipient.
    let forwarded = chain.forward_fees().await?;
    assert_eq!(
        (forwarded.recipient, forwarded.amount),
        (FEE_RECIPIENT, swept)
    );
    assert_eq!(chain.usdc_balance(router).await?, U256::ZERO);
    assert_eq!(chain.usdc_balance(FEE_RECIPIENT).await?, swept);

    Ok(())
}
