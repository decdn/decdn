use std::sync::Arc;
use std::time::Duration;

use alloy::primitives::{Address, B256, U256};
use alloy::signers::local::PrivateKeySigner;
use alloy::sol_types::Eip712Domain;
use decdn_protocol::client::StreamError;
use iroh::endpoint::presets;
use iroh::{Endpoint, RelayMode};

use super::fake_node::{Answer, FakeNode, Seen};
use super::{OpenedStream, UnverifiedAnswer, discovery_open};
use crate::{Connections, PoolContext, PullDeadlines, RateAboveCeiling, UpstreamRefused};

const OPEN: Duration = Duration::from_secs(5);

fn domain() -> Eip712Domain {
    decdn_incentive::operator_registry_domain(31_337, Address::repeat_byte(0x11))
}

fn blob() -> Vec<u8> {
    (0..70_000u32).map(|i| (i % 251) as u8).collect()
}

fn hash_of(blob: &[u8]) -> [u8; 32] {
    *blake3::hash(blob).as_bytes()
}

/// The operator key every node in these tests signs its answers with.
fn operator() -> PrivateKeySigner {
    PrivateKeySigner::from_bytes(&B256::repeat_byte(0x77))
        .unwrap_or_else(|_| unreachable!("0x77.. is a valid secp256k1 scalar"))
}

/// A node that answers with `answer` under `domain`, signed by [`operator`].
async fn spawn_node(answer: Answer, domain: Eip712Domain) -> anyhow::Result<FakeNode> {
    FakeNode::spawn_as(answer, domain, operator()).await
}

/// A payer context of pool `pool` on the lane of [`operator`].
fn ctx(pool: u8) -> PoolContext {
    PoolContext::new(
        B256::repeat_byte(pool),
        U256::ZERO,
        Arc::new(PrivateKeySigner::random()),
        domain(),
    )
    .with_provider(operator().address(), U256::ZERO, U256::ZERO)
}

async fn client() -> anyhow::Result<(Endpoint, Connections)> {
    let ep = Endpoint::builder(presets::Minimal)
        .relay_mode(RelayMode::Disabled)
        .bind()
        .await?;
    let conns = Connections::new(ep.clone());
    Ok((ep, conns))
}

async fn open_on(
    node: &FakeNode,
    conns: &Connections,
    ctx: &PoolContext,
    hash: [u8; 32],
) -> anyhow::Result<OpenedStream> {
    open_on_at(node, conns, ctx, hash, 0).await
}

/// [`open_on`] for the blob's tail from `offset`.
async fn open_on_at(
    node: &FakeNode,
    conns: &Connections,
    ctx: &PoolContext,
    hash: [u8; 32],
    offset: u64,
) -> anyhow::Result<OpenedStream> {
    discovery_open(
        conns,
        &node.addr,
        ctx,
        &domain(),
        hash,
        decdn_protocol::client::NO_NAMESPACE,
        (offset, 0),
        OPEN,
    )
    .await
}

/// Wait until `cond` holds, for at most two seconds.
async fn eventually(what: &str, cond: impl Fn() -> bool) -> anyhow::Result<()> {
    for _ in 0..200 {
        if cond() {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    anyhow::bail!("timed out waiting for {what}")
}

/// A discovery open of a held blob returns its verified answer: the quote,
/// the proven size, the coverage and the path RTT. The request names the
/// payer's pool and asks for no pull-through, and no voucher follows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_discovery_open_returns_the_verified_answer() -> anyhow::Result<()> {
    let blob = blob();
    let node = spawn_node(
        Answer::Serve {
            blob: blob.clone(),
            rate: 7,
        },
        domain(),
    )
    .await?;
    let (ep, conns) = client().await?;
    let ctx = ctx(1);
    let opened = open_on(&node, &conns, &ctx, hash_of(&blob)).await?;
    anyhow::ensure!(opened.served());
    anyhow::ensure!(opened.rate_per_mb() == 7);
    anyhow::ensure!(
        opened.proven_size().map(crate::ProvenSize::get) == Some(u64::try_from(blob.len())?)
    );
    anyhow::ensure!(!opened.coverage().is_empty());
    anyhow::ensure!(opened.rtt().is_some(), "a discovery open measures the RTT");
    anyhow::ensure!(opened.paid_by(&ctx));
    anyhow::ensure!(!opened.paid_by(&self::ctx(2)));
    let requests = node
        .seen
        .requests
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone();
    let [(req, _)] = requests.as_slice() else {
        anyhow::bail!("one request, got {}", requests.len());
    };
    anyhow::ensure!(req.pool_id == ctx.pool_id.0);
    opened.cancel();
    ep.close().await;
    Ok(())
}

/// Cancelling a stream resets it at the node, and the shared connection stays
/// open: the next open on the node takes a new stream on it, with no dial.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cancel_resets_the_stream_and_keeps_the_connection() -> anyhow::Result<()> {
    let blob = blob();
    let node = spawn_node(
        Answer::Serve {
            blob: blob.clone(),
            rate: 7,
        },
        domain(),
    )
    .await?;
    let (ep, conns) = client().await?;
    let ctx = ctx(1);
    let first = open_on(&node, &conns, &ctx, hash_of(&blob)).await?;
    first.cancel();
    eventually("the node to see the reset", || {
        Seen::count(&node.seen.resets) == 1
    })
    .await?;
    anyhow::ensure!(node.connections_open(), "the cancel keeps the connection");
    let second = open_on(&node, &conns, &ctx, hash_of(&blob)).await?;
    anyhow::ensure!(second.served());
    anyhow::ensure!(conns.dials() == 1, "one dial for both opens");
    anyhow::ensure!(
        node.seen
            .conns
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len()
            == 1
    );
    second.cancel();
    ep.close().await;
    Ok(())
}

/// An answer whose coverage disagrees with its signed `ok` does not verify,
/// and a discovery open says so ([`UnverifiedAnswer`]).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_coverage_inconsistent_answer_is_unverified() -> anyhow::Result<()> {
    let blob = blob();
    let node = spawn_node(Answer::Inconsistent { blob: blob.clone() }, domain()).await?;
    let (ep, conns) = client().await?;
    let err = open_on(&node, &conns, &ctx(1), hash_of(&blob))
        .await
        .err()
        .ok_or_else(|| anyhow::anyhow!("an inconsistent answer must not open"))?;
    anyhow::ensure!(
        err.downcast_ref::<UnverifiedAnswer>().is_some(),
        "tagged unverified: {err:#}"
    );
    anyhow::ensure!(format!("{err:#}").contains("coverage disagrees"), "{err:#}");
    ep.close().await;
    Ok(())
}

/// The adopting lane pays the stream: the pull's header carries the proven
/// size and quote, with no second open at the node. A context of another pool,
/// or of another provider than the operator that signed the answer, cannot
/// adopt it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn into_pull_adopts_the_stream_for_its_own_lane_only() -> anyhow::Result<()> {
    let blob = blob();
    let node = spawn_node(
        Answer::Serve {
            blob: blob.clone(),
            rate: 7,
        },
        domain(),
    )
    .await?;
    let (ep, conns) = client().await?;
    let ctx = ctx(1);
    let deadlines = PullDeadlines::new(OPEN, OPEN, 0)?;

    let other = open_on(&node, &conns, &ctx, hash_of(&blob)).await?;
    let wrong = self::ctx(2);
    let err = other
        .into_pull(
            &wrong,
            Arc::new(wrong.new_ledger()),
            0,
            decdn_protocol::MAX_RATE_PER_MB,
            deadlines,
        )
        .err()
        .ok_or_else(|| anyhow::anyhow!("another pool's context must not adopt"))?;
    anyhow::ensure!(err.to_string().contains("not the lane's pool"), "{err:#}");

    // A lane of another provider cannot adopt it: the lane pays only the
    // operator that signed the answer.
    let unsigned = open_on(&node, &conns, &ctx, hash_of(&blob)).await?;
    anyhow::ensure!(unsigned.operator() == operator().address());
    let elsewhere = ctx
        .clone()
        .with_provider(Address::repeat_byte(0x99), U256::ZERO, U256::ZERO);
    anyhow::ensure!(!unsigned.paid_by(&elsewhere));
    let err = unsigned
        .into_pull(
            &elsewhere,
            Arc::new(elsewhere.new_ledger()),
            0,
            decdn_protocol::MAX_RATE_PER_MB,
            deadlines,
        )
        .err()
        .ok_or_else(|| anyhow::anyhow!("another provider's lane must not adopt"))?;
    anyhow::ensure!(
        err.downcast_ref::<super::OperatorMismatch>()
            .is_some_and(|m| {
                m.lane == Address::repeat_byte(0x99) && m.signed == operator().address()
            }),
        "{err:#}"
    );

    let opened = open_on(&node, &conns, &ctx, hash_of(&blob)).await?;
    let (header, pull) = opened.into_pull(
        &ctx,
        Arc::new(ctx.new_ledger()),
        0,
        decdn_protocol::MAX_RATE_PER_MB,
        deadlines,
    )?;
    anyhow::ensure!(header.total_bytes == u64::try_from(blob.len())?);
    anyhow::ensure!(header.rate_per_mb == 7);
    anyhow::ensure!(Seen::count(&node.seen.opens) == 3, "no further open");
    drop(pull);
    ep.close().await;
    Ok(())
}

/// A stream pays only under the capability its open presented: the node judges
/// the stream by that one, so a lane that holds another opens its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stream_is_not_paid_under_another_capability() -> anyhow::Result<()> {
    let blob = blob();
    let node = spawn_node(
        Answer::Serve {
            blob: blob.clone(),
            rate: 7,
        },
        domain(),
    )
    .await?;
    let (ep, conns) = client().await?;
    let base = ctx(1);
    let capped = |spending_cap| {
        let capability = decdn_incentive::Capability {
            signer: base.client_signer.address(),
            spending_cap,
            pool_id: base.pool_id,
            expiry: u64::MAX,
        }
        .sign(base.client_signer.as_ref(), &domain())?;
        anyhow::Ok(base.clone().with_capability(capability))
    };
    let (old, new) = (capped(1_000)?, capped(2_000)?);

    let opened = open_on(&node, &conns, &old, hash_of(&blob)).await?;
    anyhow::ensure!(opened.paid_by(&old) && opened.paid_by(&capped(1_000)?));
    anyhow::ensure!(!opened.paid_by(&new) && !opened.paid_by(&base));
    let deadlines = PullDeadlines::new(OPEN, OPEN, 0)?;
    let err = opened
        .into_pull(
            &new,
            Arc::new(new.new_ledger()),
            0,
            decdn_protocol::MAX_RATE_PER_MB,
            deadlines,
        )
        .err()
        .ok_or_else(|| anyhow::anyhow!("another capability must not adopt"))?;
    anyhow::ensure!(err.to_string().contains("capability"), "{err:#}");
    ep.close().await;
    Ok(())
}

/// The payer's checks run at adoption: a refusal is the typed refusal, and a
/// quote above the ceiling is refused before any voucher.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn into_pull_refuses_a_refusal_and_an_over_ceiling_quote() -> anyhow::Result<()> {
    let blob = blob();
    let deadlines = PullDeadlines::new(OPEN, OPEN, 0)?;
    let ctx = ctx(1);

    let refusing = spawn_node(
        Answer::Refuse {
            error: StreamError::NotFound,
            rate: 7,
        },
        domain(),
    )
    .await?;
    let (ep, conns) = client().await?;
    let refused = open_on(&refusing, &conns, &ctx, hash_of(&blob)).await?;
    anyhow::ensure!(!refused.served());
    let err = refused
        .into_pull(
            &ctx,
            Arc::new(ctx.new_ledger()),
            0,
            decdn_protocol::MAX_RATE_PER_MB,
            deadlines,
        )
        .err()
        .ok_or_else(|| anyhow::anyhow!("a refusal is no pull"))?;
    anyhow::ensure!(
        err.downcast_ref::<UpstreamRefused>()
            .is_some_and(|r| matches!(r.error(), StreamError::NotFound)),
        "{err:#}"
    );

    let dear = spawn_node(
        Answer::Serve {
            blob: blob.clone(),
            rate: 50,
        },
        domain(),
    )
    .await?;
    let opened = open_on(&dear, &conns, &ctx, hash_of(&blob)).await?;
    let err = opened
        .into_pull(&ctx, Arc::new(ctx.new_ledger()), 0, 10, deadlines)
        .err()
        .ok_or_else(|| anyhow::anyhow!("an over-ceiling quote is no pull"))?;
    let over = err
        .downcast_ref::<RateAboveCeiling>()
        .ok_or_else(|| anyhow::anyhow!("typed: {err:#}"))?;
    anyhow::ensure!(over.quoted_rate_per_mb() == 50 && over.ceiling_rate_per_mb() == 10);
    anyhow::ensure!(Seen::count(&dear.seen.paid) == 0, "nothing paid");
    ep.close().await;
    Ok(())
}

/// A node that asks for funds at a price above the limit is refused for the
/// price: a top-up would not make the payer buy from it. Within the limit its
/// refusal stands, and so does a `Declined` at any price.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_funding_refusal_above_the_limit_is_a_price_refusal() -> anyhow::Result<()> {
    let deadlines = PullDeadlines::new(OPEN, OPEN, 0)?;
    let ctx = ctx(1);
    let (ep, conns) = client().await?;
    for (error, limit, over) in [
        (StreamError::Unfunded, 29, true),
        (StreamError::Unfunded, 30, false),
        (StreamError::Declined, 29, false),
    ] {
        let refuse = Answer::Refuse {
            error: error.clone(),
            rate: 30,
        };
        let node = spawn_node(refuse, domain()).await?;
        let refused = open_on(&node, &conns, &ctx, [7; 32]).await?;
        let err = refused
            .into_pull(&ctx, Arc::new(ctx.new_ledger()), 0, limit, deadlines)
            .err()
            .ok_or_else(|| anyhow::anyhow!("a refusal is no pull"))?;
        let price = err.downcast_ref::<RateAboveCeiling>();
        anyhow::ensure!(
            price.is_some_and(RateAboveCeiling::is_above_limit) == over,
            "{error:?} under {limit}: {err:#}"
        );
        let class = err
            .downcast_ref::<UpstreamRefused>()
            .map(UpstreamRefused::error);
        anyhow::ensure!((class == Some(&error)) != over, "{err:#}");
    }
    ep.close().await;
    Ok(())
}

/// A one-shot dial to a node beside the map's pooled connection to it opens
/// and answers: two connections from one endpoint to one node do not block
/// each other.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_one_shot_dial_beside_a_pooled_connection_answers() -> anyhow::Result<()> {
    let blob = blob();
    let node = spawn_node(
        Answer::Serve {
            blob: blob.clone(),
            rate: 7,
        },
        domain(),
    )
    .await?;
    let (ep, conns) = client().await?;
    let ctx = ctx(1);
    let pooled = open_on(&node, &conns, &ctx, hash_of(&blob)).await?;
    let one_shot = tokio::time::timeout(
        OPEN,
        crate::open_progressive_pull(
            &ep,
            node.addr.clone(),
            &ctx,
            Arc::new(ctx.new_ledger()),
            &domain(),
            hash_of(&blob),
            decdn_protocol::client::NO_NAMESPACE,
            0,
            crate::targets::micros_now(),
            0,
            decdn_protocol::MAX_RATE_PER_MB,
            PullDeadlines::new(OPEN, OPEN, 0)?,
            0,
        ),
    )
    .await
    .map_err(|_| anyhow::anyhow!("the one-shot open hung beside the pooled connection"))??;
    anyhow::ensure!(one_shot.0.total_bytes == u64::try_from(blob.len())?);
    anyhow::ensure!(
        node.seen
            .conns
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len()
            == 2,
        "the one-shot open took a connection of its own"
    );
    drop(one_shot);
    pooled.cancel();
    ep.close().await;
    Ok(())
}

/// A pull whose end a steal lowers asks to pay ahead only up to the split.
/// Near the split, with less than one chunk group held, it pays up to two
/// groups past the bytes it received, so the node can always cut a frame and
/// a leg that received up to or past the split reads the item in flight. It
/// never pays past the stream's own end.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stolen_pull_pays_only_up_to_the_split() -> anyhow::Result<()> {
    use std::sync::atomic::{AtomicU64, Ordering};

    let blob = blob();
    let total = u64::try_from(blob.len())?;
    let group = decdn_bao_range::CHUNK_GROUP_BYTES;
    let node = spawn_node(
        Answer::Serve {
            blob: blob.clone(),
            rate: 7,
        },
        domain(),
    )
    .await?;
    let (ep, conns) = client().await?;
    let ctx = ctx(1);
    let deadlines = PullDeadlines::new(OPEN, OPEN, 0)?;
    let paid = |due: (u64, u64)| {
        due.0
            .saturating_mul(decdn_protocol::CHUNK_BYTES)
            .saturating_add(due.1)
    };
    let range = decdn_bao_range::align_range(0, 0, total)?;
    let wire_to = |end: u64| -> anyhow::Result<u64> {
        Ok(decdn_bao_range::align_range(0, end, total)?.wire_len())
    };

    let end = Arc::new(AtomicU64::new(u64::MAX));
    let opened = open_on(&node, &conns, &ctx, hash_of(&blob)).await?;
    let (_, mut pull) = opened.into_pull(
        &ctx,
        Arc::new(ctx.new_ledger()),
        0,
        decdn_protocol::MAX_RATE_PER_MB,
        deadlines,
    )?;
    pull.stop_at(Arc::clone(&end), &range, total);
    anyhow::ensure!(
        paid(pull.pay_ahead_due()) == range.wire_len(),
        "a pull no steal has lowered pays for its whole range: {:?}",
        pull.pay_ahead_due()
    );

    end.fetch_min(3 * group, Ordering::SeqCst);
    anyhow::ensure!(
        paid(pull.pay_ahead_due()) == wire_to(3 * group)?,
        "a stolen pull pays up to the split alone: {:?} for {}",
        pull.pay_ahead_due(),
        wire_to(3 * group)?
    );

    end.fetch_min(2 * group, Ordering::SeqCst);
    anyhow::ensure!(
        paid(pull.pay_ahead_due()) == wire_to(2 * group)?,
        "the cap follows a lower split: {:?} for {}",
        pull.pay_ahead_due(),
        wire_to(2 * group)?
    );

    // Less than one group short of the split: two groups of credit, so the
    // node can cut a frame.
    pull.cumulative = wire_to(2 * group)? - 1024;
    anyhow::ensure!(
        paid(pull.pay_ahead_due()) == 2 * group,
        "a leg near the split keeps credit for a frame: {:?}",
        pull.pay_ahead_due()
    );

    // Received exactly up to the split: the ingest may read one more item.
    pull.cumulative = wire_to(2 * group)?;
    anyhow::ensure!(
        paid(pull.pay_ahead_due()) == 2 * group,
        "a leg at the split pays for one more frame: {:?}",
        pull.pay_ahead_due()
    );

    // Credit of one group or more already lets the node cut a frame: the
    // pull signs nothing more.
    pull.paid = pull.cumulative + group;
    anyhow::ensure!(
        pull.pay_ahead_due() == (0, 0),
        "a leg holding one group pays nothing more: {:?}",
        pull.pay_ahead_due()
    );
    pull.paid = 0;

    // Received past a split lowered below its frontier.
    end.fetch_min(group, Ordering::SeqCst);
    anyhow::ensure!(
        paid(pull.pay_ahead_due()) == 2 * group,
        "a leg past the split pays for one more frame: {:?}",
        pull.pay_ahead_due()
    );

    // The floor never pays past the stream's own end.
    pull.cumulative = range.wire_len() - 1024;
    anyhow::ensure!(
        paid(pull.pay_ahead_due()) == 1024,
        "the floor stops at the stream's end: {:?}",
        pull.pay_ahead_due()
    );
    drop(pull);
    ep.close().await;
    Ok(())
}

/// A split at the range's start still lets the leg read its first item, and a
/// range that starts past the blob's start maps a split from its own start.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stolen_pull_maps_the_split_from_its_own_start() -> anyhow::Result<()> {
    use std::sync::atomic::{AtomicU64, Ordering};

    let blob = blob();
    let total = u64::try_from(blob.len())?;
    let group = decdn_bao_range::CHUNK_GROUP_BYTES;
    let node = spawn_node(
        Answer::Serve {
            blob: blob.clone(),
            rate: 7,
        },
        domain(),
    )
    .await?;
    let (ep, conns) = client().await?;
    let ctx = ctx(1);
    let deadlines = PullDeadlines::new(OPEN, OPEN, 0)?;
    let paid = |due: (u64, u64)| {
        due.0
            .saturating_mul(decdn_protocol::CHUNK_BYTES)
            .saturating_add(due.1)
    };

    let tail = decdn_bao_range::align_range(group, 0, total)?;
    let tail_wire_to = |end: u64| -> anyhow::Result<u64> {
        Ok(decdn_bao_range::align_range(group, end - group, total)?.wire_len())
    };
    let end = Arc::new(AtomicU64::new(group));
    let opened = open_on_at(&node, &conns, &ctx, hash_of(&blob), group).await?;
    let (_, mut pull) = opened.into_pull(
        &ctx,
        Arc::new(ctx.new_ledger()),
        0,
        decdn_protocol::MAX_RATE_PER_MB,
        deadlines,
    )?;
    pull.stop_at(Arc::clone(&end), &tail, total);
    anyhow::ensure!(
        paid(pull.pay_ahead_due()) == 2 * group,
        "a split at the start pays for the first frame: {:?}",
        pull.pay_ahead_due()
    );
    end.store(3 * group, Ordering::SeqCst);
    anyhow::ensure!(
        paid(pull.pay_ahead_due()) == tail_wire_to(3 * group)?,
        "a split past a later start pays for that start's wire: {:?} for {}",
        pull.pay_ahead_due(),
        tail_wire_to(3 * group)?
    );
    drop(pull);
    ep.close().await;
    Ok(())
}

/// A narrowed pull pays ahead only up to the end of the prefix it serves: the
/// node, which sends only what payment covers, then sends nothing past it.
/// The pull it narrows would pay for its whole range.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_narrowed_pull_pays_only_up_to_its_prefix() -> anyhow::Result<()> {
    let blob = blob();
    let total = u64::try_from(blob.len())?;
    let node = spawn_node(
        Answer::Serve {
            blob: blob.clone(),
            rate: 7,
        },
        domain(),
    )
    .await?;
    let (ep, conns) = client().await?;
    let ctx = ctx(1);
    let deadlines = PullDeadlines::new(OPEN, OPEN, 0)?;
    let paid = |due: (u64, u64)| {
        due.0
            .saturating_mul(decdn_protocol::CHUNK_BYTES)
            .saturating_add(due.1)
    };

    let whole = decdn_bao_range::align_range(0, 0, total)?.wire_len();
    let opened = open_on(&node, &conns, &ctx, hash_of(&blob)).await?;
    let (_, pull) = opened.into_pull(
        &ctx,
        Arc::new(ctx.new_ledger()),
        0,
        decdn_protocol::MAX_RATE_PER_MB,
        deadlines,
    )?;
    anyhow::ensure!(
        paid(pull.pay_ahead_due()) == whole,
        "a whole pull pays for its whole range: {:?}",
        pull.pay_ahead_due()
    );
    drop(pull);

    let stripe = decdn_bao_range::align_range(0, 2 * 16 * 1024, total)?;
    let opened = open_on(&node, &conns, &ctx, hash_of(&blob)).await?;
    let (_, mut pull) = opened.into_pull(
        &ctx,
        Arc::new(ctx.new_ledger()),
        0,
        decdn_protocol::MAX_RATE_PER_MB,
        deadlines,
    )?;
    pull.narrow(stripe.wire_len());
    anyhow::ensure!(stripe.wire_len() < whole);
    anyhow::ensure!(
        paid(pull.pay_ahead_due()) == stripe.wire_len(),
        "a narrowed pull pays for the stripe's wire alone: {:?} for {}",
        pull.pay_ahead_due(),
        stripe.wire_len()
    );
    drop(pull);
    ep.close().await;
    Ok(())
}
