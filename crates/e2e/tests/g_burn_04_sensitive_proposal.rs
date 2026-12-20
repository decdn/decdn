//! G-BURN-04: a sensitive proposal waits 7 days in the Timelock; an
//! ordinary one waits the 48-hour minimum (ADR 009 § Sensitive proposals,
//! ADR 036; #3061).
//!
//! The deploy seats `DecdnGovernor` as the Timelock's proposer, so the DAO
//! governs from the first block. The journey builds real vote weight the
//! way the network does:
//!
//! - Four operators register with a deposit and participate from the next
//!   epoch. The chain then runs 26 epochs forward, past the 6-month tenure
//!   ramp, so each operator votes at full weight.
//! - Each operator's weight is the capacity it pays for in the last elapsed
//!   epoch, in bit/s, capped at 10% of the total weight, which the cap sizes
//!   from the other three operators' capacity: `3 × capacity × 1000 / 9000`.
//!
//! Three proposals go through the full Governor lifecycle:
//!
//! - `FeeRouter.setFeeRecipient` with every operator voting for: sensitive,
//!   passes the 20% bar, and queues with a 7-day eta. It cannot execute
//!   after 48 hours and executes after 7 days.
//! - `OperatorRegistry.setMinDeclaredMbps` with every operator voting for:
//!   ordinary, queues with the 48-hour Timelock minimum and executes after it.
//! - `FeeRouter.setFeeRecipient` with one operator voting for: the same
//!   weight passes an ordinary proposal's 4% quorum but not the 20% a
//!   sensitive one needs, so it is defeated.
//!
//! Gated behind the `anvil-e2e` feature. Requires `anvil` + `forge` on `PATH`:
//!
//! ```bash
//! cargo nextest run -p decdn-e2e --features anvil-e2e -E 'binary(g_burn_04_sensitive_proposal)'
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

use alloy::primitives::{Address, B256, Bytes, U256, keccak256};
use alloy::providers::DynProvider;
use alloy::signers::local::PrivateKeySigner;
use alloy::sol_types::SolCall;
use anyhow::Context;
use decdn_e2e::assert::expect_revert_anyhow;
use decdn_e2e::bindings::{DecdnGovernor, FeeRouter, OperatorRegistry, Timelock};
use decdn_e2e::chain::{ChainFixture, EPOCH_LENGTH_SECS, FEE_RECIPIENT};

/// No daemon and no poll: anvil launch and the deploy dominate. Standard
/// tier (see [`decdn_e2e::timeout`]).
const OVERALL_TIMEOUT: Duration = decdn_e2e::timeout::STANDARD;

/// Operators with vote weight. Each one's weight is capped at
/// `(N − 1) × capacity / 9`; four make the full vote one third of the window
/// total, above the sensitive 20% bar, while one operator alone is 8%.
const OPERATORS: usize = 4;

/// Epochs the chain runs forward after the operators join: 182 days, past
/// the Governor's 6-month (180-day) tenure ramp.
const TENURE_EPOCHS: u64 = 26;

/// Bits per second in one Mbps.
const BITS_PER_MBPS: u64 = 1_000_000;

/// `voteCapBps` at launch: 10%.
const VOTE_CAP_BPS: u64 = 1_000;

/// The joining floor the ordinary proposal sets, in Mbps.
const NEW_MIN_DECLARED_MBPS: u64 = 200;

/// `GovernorCountingSimple` support value for a vote in favour.
const FOR: u8 = 1;

/// `ProposalState` values the journey reads.
const PENDING: u8 = 0;
const ACTIVE: u8 = 1;
const DEFEATED: u8 = 3;
const SUCCEEDED: u8 = 4;
const QUEUED: u8 = 5;
const EXECUTED: u8 = 7;

#[tokio::test(flavor = "multi_thread")]
async fn sensitive_proposal_waits_seven_days() -> anyhow::Result<()> {
    tokio::time::timeout(OVERALL_TIMEOUT, Box::pin(run()))
        .await
        .context("G-BURN-04 exceeded the overall timeout")??;
    Ok(())
}

/// One proposal's calls and description, as the Governor hashes them.
struct Proposal {
    targets: Vec<Address>,
    values: Vec<U256>,
    calldatas: Vec<Bytes>,
    description: String,
}

impl Proposal {
    /// A proposal with one call to `target`, from `proposer`. The
    /// description ends with `#proposer=<proposer>`, which
    /// `DecdnGovernor.propose` requires (ADR 009).
    fn single(target: Address, calldata: Vec<u8>, description: &str, proposer: Address) -> Self {
        Self {
            targets: vec![target],
            values: vec![U256::ZERO],
            calldatas: vec![Bytes::from(calldata)],
            description: format!("{description}#proposer={proposer}"),
        }
    }

    fn description_hash(&self) -> B256 {
        keccak256(self.description.as_bytes())
    }

    /// Propose from `proposer` and return the proposal id.
    async fn propose(&self, governor: Address, proposer: &DynProvider) -> anyhow::Result<U256> {
        let gov = DecdnGovernor::new(governor, proposer);
        let receipt = gov
            .propose(
                self.targets.clone(),
                self.values.clone(),
                self.calldatas.clone(),
                self.description.clone(),
            )
            .send()
            .await
            .with_context(|| format!("propose {:?}", self.description))?
            .get_receipt()
            .await
            .context("propose receipt")?;
        decdn_e2e::ensure_mined(&receipt, "propose")?;
        gov.hashProposal(
            self.targets.clone(),
            self.values.clone(),
            self.calldatas.clone(),
            self.description_hash(),
        )
        .call()
        .await
        .context("hashProposal")
    }

    async fn queue(&self, governor: Address, sender: &DynProvider) -> anyhow::Result<()> {
        let receipt = DecdnGovernor::new(governor, sender)
            .queue(
                self.targets.clone(),
                self.values.clone(),
                self.calldatas.clone(),
                self.description_hash(),
            )
            .send()
            .await
            .with_context(|| format!("queue {:?}", self.description))?
            .get_receipt()
            .await
            .context("queue receipt")?;
        decdn_e2e::ensure_mined(&receipt, "queue")
    }

    /// Execute through the Governor. The error is the `anyhow`-wrapped
    /// `alloy::contract::Error`, so a revert can be matched.
    async fn execute(&self, governor: Address, sender: &DynProvider) -> anyhow::Result<()> {
        let receipt = DecdnGovernor::new(governor, sender)
            .execute(
                self.targets.clone(),
                self.values.clone(),
                self.calldatas.clone(),
                self.description_hash(),
            )
            .send()
            .await
            .with_context(|| format!("execute {:?}", self.description))?
            .get_receipt()
            .await
            .context("execute receipt")?;
        decdn_e2e::ensure_mined(&receipt, "execute")
    }
}

#[allow(
    clippy::cognitive_complexity,
    clippy::too_many_lines,
    reason = "sequential governance journey: each step depends on the previous step's chain state"
)]
async fn run() -> anyhow::Result<()> {
    let _ = tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .try_init();

    let chain = ChainFixture::launch().await?;
    let addrs = chain.addrs();
    let governor = DecdnGovernor::new(addrs.governor, chain.admin());

    // ---- 1. Four operators join, then hold their run past the tenure ramp.
    let operators: Vec<PrivateKeySigner> =
        (0..OPERATORS).map(|_| PrivateKeySigner::random()).collect();
    for (i, operator) in operators.iter().enumerate() {
        chain
            .enrol_operator(
                operator,
                &iroh::SecretKey::generate(),
                "US",
                &format!("/ip4/127.0.0.1/udp/{}/quic-v1", 9_000 + i),
            )
            .await?;
    }
    chain.warp_to_next_epoch().await?;
    chain
        .advance_time(TENURE_EPOCHS * EPOCH_LENGTH_SECS)
        .await?;

    // ---- 2. Every operator still participates, with the capacity it paid for.
    let epoch = chain.current_epoch().await?;
    let mut capacity = U256::ZERO;
    for operator in &operators {
        let op = operator.address();
        assert!(
            chain.is_participating(op, epoch - 1).await?,
            "the deposit still pays the last elapsed epoch"
        );
        let mbps = chain.declared_mbps_at_epoch(op, epoch - 1).await?;
        assert!(mbps > U256::ZERO);
        if capacity == U256::ZERO {
            capacity = mbps;
        }
        assert_eq!(mbps, capacity, "every operator declares the same capacity");
    }

    // ---- 3. Propose. The Governor classifies each proposal from its calls.
    let proposer_key = operators.first().context("no operator")?;
    let proposer = chain.provider_for(proposer_key);
    let new_recipient = Address::repeat_byte(0xFE);
    let sensitive = Proposal::single(
        addrs.fee_router,
        FeeRouter::setFeeRecipientCall {
            newAddr: new_recipient,
        }
        .abi_encode(),
        "g-burn-04: pay fees to a new recipient",
        proposer_key.address(),
    );
    let ordinary = Proposal::single(
        addrs.operator_registry,
        OperatorRegistry::setMinDeclaredMbpsCall {
            newMin: U256::from(NEW_MIN_DECLARED_MBPS),
        }
        .abi_encode(),
        "g-burn-04: raise the joining floor",
        proposer_key.address(),
    );
    let under_voted = Proposal::single(
        addrs.fee_router,
        FeeRouter::setFeeRecipientCall {
            newAddr: Address::repeat_byte(0xFD),
        }
        .abi_encode(),
        "g-burn-04: pay fees elsewhere, one vote",
        proposer_key.address(),
    );
    let sensitive_id = sensitive.propose(addrs.governor, &proposer).await?;
    let ordinary_id = ordinary.propose(addrs.governor, &proposer).await?;
    let under_voted_id = under_voted.propose(addrs.governor, &proposer).await?;
    assert!(governor.isSensitive(sensitive_id).call().await?);
    assert!(governor.isSensitive(under_voted_id).call().await?);
    assert!(!governor.isSensitive(ordinary_id).call().await?);
    assert_eq!(governor.state(sensitive_id).call().await?, PENDING);

    // ---- 4. Vote. Each operator's weight is its capacity in bit/s, capped at
    // 10% of the total weight, sized from the other operators' capacity.
    let voting_delay = governor.votingDelay().call().await?;
    chain.advance_time(u64::try_from(voting_delay)? + 1).await?;
    assert_eq!(governor.state(sensitive_id).call().await?, ACTIVE);
    let snapshot = governor.proposalSnapshot(sensitive_id).call().await?;
    let others = capacity * U256::from(BITS_PER_MBPS) * U256::from(OPERATORS - 1);
    let capped_weight = others * U256::from(VOTE_CAP_BPS) / U256::from(10_000 - VOTE_CAP_BPS);
    for operator in &operators {
        assert_eq!(
            governor
                .getVotes(operator.address(), snapshot)
                .call()
                .await?,
            capped_weight,
            "full tenure, weight at the per-operator cap"
        );
    }
    for (i, operator) in operators.iter().enumerate() {
        let voter = chain.provider_for(operator);
        let mut ids = vec![sensitive_id, ordinary_id];
        if i == 0 {
            ids.push(under_voted_id);
        }
        for id in ids {
            let receipt = DecdnGovernor::new(addrs.governor, &voter)
                .castVote(id, FOR)
                .send()
                .await
                .context("castVote send")?
                .get_receipt()
                .await
                .context("castVote receipt")?;
            decdn_e2e::ensure_mined(&receipt, "castVote")?;
        }
    }
    let voting_period = governor.votingPeriod().call().await?;
    chain
        .advance_time(u64::try_from(voting_period)? + 1)
        .await?;
    assert_eq!(governor.state(sensitive_id).call().await?, SUCCEEDED);
    assert_eq!(governor.state(ordinary_id).call().await?, SUCCEEDED);
    assert_eq!(
        governor.state(under_voted_id).call().await?,
        DEFEATED,
        "one operator's weight is below the 20% a sensitive proposal needs"
    );

    // ---- 5. Queue. The sensitive proposal gets the 7-day delay, the
    // ordinary one the Timelock minimum.
    let min_delay = Timelock::new(addrs.timelock, chain.admin())
        .getMinDelay()
        .call()
        .await?;
    let sensitive_delay = governor.SENSITIVE_DELAY().call().await?;
    assert_eq!(min_delay, U256::from(48 * 60 * 60));
    assert_eq!(sensitive_delay, U256::from(7 * 24 * 60 * 60));

    sensitive.queue(addrs.governor, &proposer).await?;
    let queued_at = U256::from(chain.head_timestamp().await?);
    assert_eq!(
        governor.proposalEta(sensitive_id).call().await?,
        queued_at + sensitive_delay
    );
    ordinary.queue(addrs.governor, &proposer).await?;
    let queued_at = U256::from(chain.head_timestamp().await?);
    assert_eq!(
        governor.proposalEta(ordinary_id).call().await?,
        queued_at + min_delay
    );
    assert_eq!(governor.state(sensitive_id).call().await?, QUEUED);

    // ---- 6. After 48 hours the ordinary proposal executes and the sensitive
    // one does not.
    chain.advance_time(u64::try_from(min_delay)? + 1).await?;
    ordinary.execute(addrs.governor, &proposer).await?;
    assert_eq!(governor.state(ordinary_id).call().await?, EXECUTED);
    assert_eq!(
        OperatorRegistry::new(addrs.operator_registry, chain.admin())
            .minDeclaredMbps()
            .call()
            .await?,
        U256::from(NEW_MIN_DECLARED_MBPS)
    );

    let err = sensitive
        .execute(addrs.governor, &proposer)
        .await
        .expect_err("a sensitive proposal must not execute after 48 hours");
    expect_revert_anyhow::<Timelock::TimelockUnexpectedOperationState>(
        &err,
        "a sensitive proposal executed after 48 hours",
    )?;
    assert_eq!(governor.state(sensitive_id).call().await?, QUEUED);
    assert_eq!(chain.fee_recipient().await?, FEE_RECIPIENT);

    // ---- 7. At its 7-day eta the sensitive proposal executes.
    let eta = governor.proposalEta(sensitive_id).call().await?;
    let now = U256::from(chain.head_timestamp().await?);
    chain.advance_time(u64::try_from(eta - now)? + 1).await?;
    sensitive.execute(addrs.governor, &proposer).await?;
    assert_eq!(governor.state(sensitive_id).call().await?, EXECUTED);
    assert_eq!(chain.fee_recipient().await?, new_recipient);
    Ok(())
}
