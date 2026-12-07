//! G-BURN-03: an operator's vote weight is the capacity it pays for, scaled
//! by its tenure, and zero for an account that does not participate
//! (ADR 042 § What participation gates; ADR 036 § Formula; #3061).
//!
//! The deployed `DecdnGovernor` reads the deployed `OperatorRegistry`. Four
//! operators register with a deposit and declare the same capacity. The
//! journey asserts what `DecdnGovernor.getVotes` promises:
//!
//! - Before any epoch has elapsed with the operator participating, the
//!   weight is zero.
//! - Once an epoch has elapsed, the weight is
//!   `min(capacity, voteCapBps × others / (10_000 − voteCapBps)) × ramp`,
//!   with the capacity in bit/s (`declaredMbpsAtEpoch × 1_000_000`) and
//!   `ramp` the linear tenure ramp since `participatingSince`.
//! - Past the tenure ramp the weight equals the share cap.
//! - An account that never registered has no weight.
//!
//! Gated behind the `anvil-e2e` feature. Requires `anvil` + `forge` on `PATH`:
//!
//! ```bash
//! cargo nextest run -p decdn-e2e --features anvil-e2e -E 'binary(g_burn_03_capacity_weight)'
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
use decdn_e2e::bindings::DecdnGovernor;
use decdn_e2e::chain::{ChainFixture, EPOCH_LENGTH_SECS};

/// No daemon and no poll: anvil launch and the deploy dominate. Standard
/// tier (see [`decdn_e2e::timeout`]).
const OVERALL_TIMEOUT: Duration = decdn_e2e::timeout::STANDARD;

/// Operators with vote weight. Four make each one's share cap `3 / 9` of its
/// own capacity at the launch `voteCapBps`.
const OPERATORS: usize = 4;

/// Bits per second in one Mbps.
const BITS_PER_MBPS: u64 = 1_000_000;

/// `voteCapBps` at launch: 10%.
const VOTE_CAP_BPS: u64 = 1_000;

/// The Governor's tenure ramp unit: 30 days.
const SECONDS_PER_MONTH: u64 = 30 * 24 * 60 * 60;

/// `1.0` in the Governor's ramp fixed point.
const RAMP_SCALE: u64 = 1_000_000_000_000_000_000;

#[tokio::test(flavor = "multi_thread")]
async fn vote_weight_is_capacity_times_tenure_ramp() -> anyhow::Result<()> {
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
    let governor = DecdnGovernor::new(chain.addrs().governor, chain.admin());

    // ---- 1. Four operators register in one epoch and join from the next.
    let operators: Vec<PrivateKeySigner> =
        (0..OPERATORS).map(|_| PrivateKeySigner::random()).collect();
    for (i, operator) in operators.iter().enumerate() {
        chain
            .enrol_operator(
                operator,
                &iroh::SecretKey::generate(),
                "US",
                &format!("/ip4/127.0.0.1/udp/{}/quic-v1", 9_100 + i),
            )
            .await?;
    }
    let account = operators[0].address();
    chain.warp_to_next_epoch().await?;

    // ---- 2. No epoch has elapsed with the operators participating, so the
    // weight is zero.
    let now = U256::from(chain.head_timestamp().await?);
    assert_eq!(governor.getVotes(account, now).call().await?, U256::ZERO);

    // ---- 3. One epoch later the capacity of the first participating epoch
    // is in the vote window, scaled by the tenure ramp.
    chain.warp_to_next_epoch().await?;
    let epoch = chain.current_epoch().await?;
    let capacity = chain.declared_mbps_at_epoch(account, epoch - 1).await?;
    assert!(capacity > U256::ZERO, "the operator declared capacity");
    let now = U256::from(chain.head_timestamp().await?);
    let expected = expected_weight(&chain, &governor, account, capacity, now).await?;
    let weight = governor.getVotes(account, now).call().await?;
    assert!(weight > U256::ZERO, "a participating operator has weight");
    assert_eq!(weight, expected, "weight = capped capacity × tenure ramp");
    assert!(
        weight < share_cap(capacity),
        "the ramp has not reached full tenure"
    );

    // ---- 4. Past the tenure ramp the weight is the share cap.
    let ramp_months = governor.ageRampMonths().call().await?;
    let ramp_secs = u64::try_from(ramp_months)? * SECONDS_PER_MONTH;
    chain
        .advance_time(ramp_secs.div_ceil(EPOCH_LENGTH_SECS) * EPOCH_LENGTH_SECS)
        .await?;
    let epoch = chain.current_epoch().await?;
    for operator in &operators {
        assert!(
            chain
                .is_participating(operator.address(), epoch - 1)
                .await?,
            "the deposit still pays the last elapsed epoch"
        );
    }
    let now = U256::from(chain.head_timestamp().await?);
    assert_eq!(
        governor.getVotes(account, now).call().await?,
        share_cap(capacity),
        "full tenure: weight at the per-operator cap"
    );

    // ---- 5. An account that never registered has no weight.
    assert_eq!(
        governor
            .getVotes(Address::repeat_byte(0xAB), now)
            .call()
            .await?,
        U256::ZERO
    );
    Ok(())
}

/// The share cap of one of [`OPERATORS`] equal operators, in bit/s: the
/// others' capacity times `voteCapBps / (10_000 − voteCapBps)`.
fn share_cap(capacity: U256) -> U256 {
    let others = capacity * U256::from(BITS_PER_MBPS) * U256::from(OPERATORS - 1);
    others * U256::from(VOTE_CAP_BPS) / U256::from(10_000 - VOTE_CAP_BPS)
}

/// The weight the Governor's formula gives `account` at `timepoint`:
/// `min(own, cap) × ramp / 1e18`, with the ramp linear in the time since
/// the operator's `participatingSince` epoch.
async fn expected_weight(
    chain: &ChainFixture,
    governor: &DecdnGovernor::DecdnGovernorInstance<&alloy::providers::DynProvider>,
    account: Address,
    capacity: U256,
    timepoint: U256,
) -> anyhow::Result<U256> {
    let own = capacity * U256::from(BITS_PER_MBPS);
    let capped = own.min(share_cap(capacity));
    let start = U256::from(chain.participating_since(account).await? * EPOCH_LENGTH_SECS);
    let horizon = governor.ageRampMonths().call().await? * U256::from(SECONDS_PER_MONTH);
    let ramp = if timepoint <= start {
        U256::ZERO
    } else if timepoint - start >= horizon {
        U256::from(RAMP_SCALE)
    } else {
        (timepoint - start) * U256::from(RAMP_SCALE) / horizon
    };
    Ok(capped * ramp / U256::from(RAMP_SCALE))
}
