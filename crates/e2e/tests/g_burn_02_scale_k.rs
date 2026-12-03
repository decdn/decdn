//! G-BURN-02: a `scaleK` step changes only the next epoch's charge (ADR 042
//! § k, § The rate index and the lazy charge; #3061).
//!
//! Governance scales `k` with `scaleK(bps, epoch)`, sent here as the Timelock
//! the way an executed proposal sends it. The step appends the current epoch
//! at the old `k` first, so:
//!
//! - the current epoch's rate, its cumulative index and every participating
//!   operator's projected deposit stay exactly as they were;
//! - the next epoch is projected, and then charged, at the new `k`.
//!
//! The journey also covers the guards: a step that names any epoch but the
//! current one reverts `WrongEpoch`, and steps in one epoch share one limit
//! (50%-120% of `k` at the start of the epoch), so a second cut that takes
//! `k` below half reverts `KStepOutOfBounds`.
//!
//! Gated behind the `anvil-e2e` feature. Requires `anvil` + `forge` on `PATH`:
//!
//! ```bash
//! cargo nextest run -p decdn-e2e --features anvil-e2e -E 'binary(g_burn_02_scale_k)'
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

use alloy::primitives::U256;
use alloy::signers::local::PrivateKeySigner;
use anyhow::Context;
use decdn_e2e::assert::expect_revert_anyhow;
use decdn_e2e::bindings::OperatorRegistry;
use decdn_e2e::chain::ChainFixture;

/// No daemon and no poll: anvil launch and the deploy dominate. Standard
/// tier (see [`decdn_e2e::timeout`]).
const OVERALL_TIMEOUT: Duration = decdn_e2e::timeout::STANDARD;

/// The step under test: `k` to 80%.
const STEP_BPS: u64 = 8_000;

/// A second cut in the same epoch: 80% × 60% = 48% of `k` at the start of
/// the epoch, below the 50% limit.
const SECOND_STEP_BPS: u64 = 6_000;

/// `k` and the rate are 18-decimal fixed point.
const WAD: u128 = 1_000_000_000_000_000_000;

#[tokio::test(flavor = "multi_thread")]
async fn scale_k_changes_only_the_next_epoch_charge() -> anyhow::Result<()> {
    tokio::time::timeout(OVERALL_TIMEOUT, Box::pin(run()))
        .await
        .context("G-BURN-02 exceeded the overall timeout")??;
    Ok(())
}

#[allow(
    clippy::cognitive_complexity,
    clippy::too_many_lines,
    reason = "sequential on-chain journey: each step depends on the previous step's chain state"
)]
async fn run() -> anyhow::Result<()> {
    let _ = tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .try_init();

    let chain = ChainFixture::launch().await?;
    let operator = PrivateKeySigner::random();
    chain
        .onboard_operator(
            &operator,
            &iroh::SecretKey::generate(),
            "US",
            "/ip4/127.0.0.1/udp/9/quic-v1",
        )
        .await?;
    let op = operator.address();
    let mbps = chain.effective_mbps(op).await?;

    // ---- 1. The epoch's charge before the step.
    let epoch = chain.current_epoch().await?;
    let k_before = chain.k().await?;
    let rate_before = chain.current_rate().await?;
    let index_before = chain.cumulative_rate(epoch).await?;
    let deposit_before = chain.projected_deposit(op).await?;
    assert!(chain.is_active(op).await?);
    assert_eq!(
        rate_before,
        index_before - chain.cumulative_rate(epoch - 1).await?,
        "the current rate is the index step into this epoch"
    );

    // ---- 2. The guards: only the current epoch can be named.
    let err = chain
        .scale_k(STEP_BPS, epoch + 1)
        .await
        .expect_err("a step for the next epoch must revert");
    expect_revert_anyhow::<OperatorRegistry::WrongEpoch>(&err, "scaleK for the next epoch")?;
    let err = chain
        .scale_k(STEP_BPS, epoch - 1)
        .await
        .expect_err("a step for a past epoch must revert");
    expect_revert_anyhow::<OperatorRegistry::WrongEpoch>(&err, "scaleK for a past epoch")?;

    // ---- 3. The step.
    chain.scale_k(STEP_BPS, epoch).await?;
    let k_after = chain.k().await?;
    assert_eq!(
        k_after,
        k_before * U256::from(STEP_BPS) / U256::from(10_000u64),
        "k moves by exactly the step"
    );

    // The current epoch keeps the old k: its rate, its index entry and the
    // operator's projected deposit are unchanged.
    assert_eq!(chain.current_rate().await?, rate_before);
    assert_eq!(chain.cumulative_rate(epoch).await?, index_before);
    assert_eq!(chain.projected_deposit(op).await?, deposit_before);

    // The next epoch is projected at the new k.
    let supply = chain.token_total_supply().await?;
    let rate_next = k_after * supply / U256::from(WAD);
    assert_eq!(
        chain.cumulative_rate(epoch + 1).await? - index_before,
        rate_next,
        "the next epoch's rate is k_after × totalSupply / 1e18"
    );
    assert!(rate_next < rate_before);

    // ---- 4. A second step in the same epoch shares the epoch's limit.
    let err = chain
        .scale_k(SECOND_STEP_BPS, epoch)
        .await
        .expect_err("a second cut below half the epoch-start k must revert");
    expect_revert_anyhow::<OperatorRegistry::KStepOutOfBounds>(&err, "a second cut too far")?;
    assert_eq!(chain.k().await?, k_after);

    // ---- 5. One epoch on, the operator is charged at the new k: its
    // projected deposit falls by exactly one epoch at the new rate.
    chain.warp_to_next_epoch().await?;
    assert_eq!(chain.current_epoch().await?, epoch + 1);
    assert!(chain.is_active(op).await?);
    assert_eq!(chain.current_rate().await?, rate_next);
    assert_eq!(
        chain.cumulative_rate(epoch).await?,
        index_before,
        "the epoch before the step stays at the old k"
    );
    assert_eq!(
        deposit_before - chain.projected_deposit(op).await?,
        mbps * rate_next,
        "the new epoch's charge is d × the new rate"
    );
    Ok(())
}
