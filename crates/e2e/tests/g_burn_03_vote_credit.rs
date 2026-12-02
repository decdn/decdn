//! G-BURN-03: a paid fetch and its sweep credit vote weight while the
//! operator participates, and none once it lapses (ADR 042 § What
//! participation gates; ADR 036; #3061).
//!
//! The whole payment path runs: a client pays a node for a fetch, the node
//! redeems, the `PaymentPool` sweeps the protocol share through the loopback
//! CCTP, and `CctpSweepReceiver` deposits it into `FeeRouter`. The journey
//! asserts what `FeeRouter.deposit` promises:
//!
//! - The fee recipient (the Timelock on this deploy) receives the whole
//!   protocol share, and the router keeps no USDC.
//! - While the operator participates, `bytesPerEpoch` grows by
//!   `min(servedBytes, amount × 1 MiB / deliveryFloor)`, clamped to the
//!   capacity the operator pays for in the epoch
//!   (`declaredMbpsAtEpoch × epochLength × 125 000` bytes). One small fetch
//!   cannot reach that capacity clamp (7.56 TB at 100 Mbps), so the journey
//!   raises `deliveryFloor` until the USDC-backed bound is the one that
//!   binds.
//! - After the operator withdraws its deposit and lapses, a second sweep
//!   credits nothing, and the fee still reaches the recipient in full.
//!
//! The snapshot `PaymentPool` sweeps no less than 1 USDC, far above the
//! protocol share of a test fetch, so the node and the client use a pool
//! deployed beside it with a minimum sweep of one base unit.
//!
//! Gated behind the `anvil-e2e` feature. Requires `anvil` + `forge` on `PATH`
//! and the `decdn-node` binary built:
//!
//! ```bash
//! cargo build -p decdn-node
//! cargo nextest run -p decdn-e2e --features anvil-e2e -E 'binary(g_burn_03_vote_credit)'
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
use anyhow::Context;
use decdn_e2e::bindings::{FeeRouter, PaymentPool};
use decdn_e2e::chain::{ChainFixture, EPOCH_LENGTH_SECS};
use decdn_e2e::client::ClientFixture;
use decdn_e2e::node::NodeFixture;
use decdn_e2e::poll;

/// Two fetches and two redemption polls of up to 90s each, a ladder past
/// half the standard tier (see [`decdn_e2e::timeout`]).
const OVERALL_TIMEOUT: Duration = decdn_e2e::timeout::HEAVY;

/// How long the node gets to redeem a fetch's vouchers into the pool.
const REDEEM_TIMEOUT: Duration = Duration::from_secs(90);

const MIB: usize = 1024 * 1024;

/// 2 MiB at the fixture's `rate_per_mb = 10` is a claim above the node's
/// `redeem_threshold_micro_usdc = 10`, so the node redeems it.
const BLOB_LEN: usize = 2 * MIB;

/// The weight-credit price the journey sets: 1000 USDC base units per
/// credited MiB, the governable ceiling. A protocol share of a few base
/// units then backs a few KiB, well below the bytes served.
const DELIVERY_FLOOR: u64 = 1_000;

/// Bytes one Mbps carries in one second.
const BYTES_PER_MBPS_SECOND: u64 = 125_000;

#[tokio::test(flavor = "multi_thread")]
async fn sweep_credits_votes_while_participating_and_none_when_lapsed() -> anyhow::Result<()> {
    tokio::time::timeout(OVERALL_TIMEOUT, Box::pin(run()))
        .await
        .context("G-BURN-03 exceeded the overall timeout")??;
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
    let pool = chain.redeploy_payment_pool_with_min_sweep(1).await?;
    let first = vec![0xB1u8; BLOB_LEN];
    let second = vec![0xB2u8; BLOB_LEN];
    let (node, hashes) =
        NodeFixture::launch_with_blobs_on_payment_pool(&chain, pool, "US", &[&first, &second], &[])
            .await?;
    let operator = node.operator_addr();
    let client = ClientFixture::new_on_payment_pool(&chain, pool).await?;
    let recipient = chain.fee_recipient().await?;
    assert_eq!(
        recipient,
        chain.addrs().timelock,
        "the deploy routes fees to the Timelock"
    );
    chain.set_delivery_floor(DELIVERY_FLOOR).await?;
    assert_eq!(chain.delivery_floor().await?, U256::from(DELIVERY_FLOOR));

    // ---- 1. A paid fetch while the operator participates, then a sweep.
    client
        .fetch(&chain, &node, hashes[0], U256::ZERO)
        .await
        .context("first paid fetch")?;
    let share = wait_for_redeemed(&chain, pool, operator, "the first fetch").await?;
    let epoch = chain.current_epoch().await?;
    assert!(chain.is_participating(operator, epoch).await?);
    let credited_before = chain.bytes_per_epoch(operator, epoch).await?;
    let recipient_before = chain.usdc_balance(recipient).await?;

    let deposits = chain.sweep_pool(pool, &[operator]).await?;
    let deposit = only_deposit(&deposits, operator)?;
    assert_eq!(deposit.epoch, epoch, "the deposit lands in this epoch");
    // The running node may redeem a last voucher between the read and the
    // sweep, so the sweep carries at least what was read.
    assert!(
        deposit.amount >= share.usdcAmount && deposit.servedBytes >= share.servedBytes,
        "the whole protocol share reaches FeeRouter: deposited {} USDC for {} bytes, read {} \
         USDC for {} bytes",
        deposit.amount,
        deposit.servedBytes,
        share.usdcAmount,
        share.servedBytes
    );
    assert_eq!(
        chain.usdc_balance(recipient).await? - recipient_before,
        deposit.amount,
        "FeeRouter pays the whole deposit to the fee recipient"
    );
    assert_eq!(
        chain.usdc_balance(chain.addrs().fee_router).await?,
        U256::ZERO,
        "the router holds no USDC"
    );

    // The credit is the USDC-backed bound, below the bytes served, and
    // inside the capacity clamp.
    let backed = deposit.amount * U256::from(MIB) / U256::from(DELIVERY_FLOOR);
    let capacity = chain.declared_mbps_at_epoch(operator, epoch).await?
        * U256::from(EPOCH_LENGTH_SECS)
        * U256::from(BYTES_PER_MBPS_SECOND);
    assert!(deposit.amount > U256::ZERO);
    assert!(
        backed < deposit.servedBytes,
        "the raised floor makes the USDC backing the binding bound"
    );
    assert_eq!(
        deposit.credit,
        backed
            .min(deposit.servedBytes)
            .min(capacity - credited_before),
        "credit = min(servedBytes, amount × MiB / deliveryFloor, room under the clamp)"
    );
    assert_eq!(
        chain.bytes_per_epoch(operator, epoch).await? - credited_before,
        deposit.credit,
        "bytesPerEpoch grows by the credit"
    );

    // ---- 2. A second paid fetch, then the operator takes its deposit back.
    // The current epoch is paid, so it still participates in it.
    client
        .fetch(&chain, &node, hashes[1], U256::ZERO)
        .await
        .context("second paid fetch")?;
    wait_for_redeemed(&chain, pool, operator, "the second fetch").await?;
    // Stop the daemon, so the withdrawal does not race its nonce and the
    // pending share stops moving.
    node.stop()?;
    let share = wait_for_redeemed(&chain, pool, operator, "the second fetch").await?;
    chain
        .withdraw_deposit(node.operator(), U256::MAX, operator)
        .await?;
    assert_eq!(chain.projected_deposit(operator).await?, U256::ZERO);
    assert!(chain.is_active(operator).await?);

    // ---- 3. The next epoch is not paid: the operator lapses, and a sweep
    // that lands now credits nothing while the fee still arrives in full.
    chain.warp_to_next_epoch().await?;
    let lapsed = chain.current_epoch().await?;
    assert!(!chain.is_participating(operator, lapsed).await?);
    let recipient_before = chain.usdc_balance(recipient).await?;

    let deposits = chain.sweep_pool(pool, &[operator]).await?;
    let deposit = only_deposit(&deposits, operator)?;
    assert_eq!(deposit.epoch, lapsed);
    assert_eq!(deposit.amount, share.usdcAmount);
    assert!(deposit.servedBytes > U256::ZERO);
    assert_eq!(
        deposit.credit,
        U256::ZERO,
        "a lapsed operator earns no credit"
    );
    assert_eq!(
        chain.bytes_per_epoch(operator, lapsed).await?,
        U256::ZERO,
        "and its epoch counter stays empty"
    );
    assert_eq!(
        chain.usdc_balance(recipient).await? - recipient_before,
        deposit.amount,
        "the fee recipient still receives the whole deposit"
    );
    Ok(())
}

/// Wait until the node has redeemed vouchers into `pool`, and return the
/// operator's unswept share and served bytes.
async fn wait_for_redeemed(
    chain: &ChainFixture,
    pool: Address,
    operator: Address,
    what: &str,
) -> anyhow::Result<PaymentPool::pendingReturn> {
    let contract = PaymentPool::new(pool, chain.admin());
    poll(REDEEM_TIMEOUT, || async {
        let pending = contract
            .pending(operator)
            .call()
            .await
            .context("read PaymentPool.pending")?;
        Ok((pending.usdcAmount > U256::ZERO).then_some(pending))
    })
    .await?
    .with_context(|| format!("the node never redeemed {what} into the pool"))
}

/// The one `Deposited` event for `operator` in a sweep's delivery.
fn only_deposit(
    deposits: &[FeeRouter::Deposited],
    operator: Address,
) -> anyhow::Result<FeeRouter::Deposited> {
    anyhow::ensure!(
        deposits.len() == 1,
        "one swept operator makes one deposit, got {}",
        deposits.len()
    );
    let deposit = deposits.first().context("one deposit")?.clone();
    anyhow::ensure!(
        deposit.operator == operator,
        "the deposit names the operator"
    );
    Ok(deposit)
}
