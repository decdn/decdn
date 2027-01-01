use super::{PeerEvent, holders_from, lane_lease};
use crate::ProvenSize;
use crate::stream_cap::LaneStreamCap;
use alloy::primitives::Address;

/// Two entries of one command file records for the same node through the
/// command's ordered writes: entry A's first open, then entry B's fault.
/// The fault stays stamped, even with both queued behind a slow write.
#[tokio::test]
async fn an_open_and_a_later_fault_from_two_entries_land_in_order() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let node_id = iroh::SecretKey::from_bytes(&[3; 32]).public();
    let operator = Address::repeat_byte(3);
    crate::PeerStore::open(dir.path()).upsert_identity(
        &crate::discovery::NodeCandidate {
            node_id,
            operator,
            region_hint: None,
            multiaddrs: alloy::primitives::Bytes::new(),
        },
        1_000,
    )?;
    let writes = crate::ordered_writes::OrderedWrites::default();
    let (release, hold) = std::sync::mpsc::channel::<()>();
    writes.queue(move || {
        let _ = hold.recv();
    });
    // Each entry opens its own store handle, as each entry's sources do.
    let entry_a = crate::PeerStore::open(dir.path());
    let entry_b = crate::PeerStore::open(dir.path());
    writes.queue(move || {
        PeerEvent::Open {
            operator,
            rate_per_mb: 4,
        }
        .write(&entry_a);
    });
    writes.queue(move || {
        PeerEvent::Failure {
            operator,
            at_secs: 2_000,
        }
        .write(&entry_b);
    });
    release.send(())?;
    tokio::time::timeout(
        std::time::Duration::from_secs(10),
        writes.queue_awaitable(|| ()),
    )
    .await??;
    let landed = crate::PeerStore::open(dir.path())
        .get(&operator)
        .ok_or_else(|| anyhow::anyhow!("the record is missing"))?;
    assert_eq!(landed.rate_per_mb, Some(4));
    assert_eq!(landed.last_failure_at_secs, Some(2_000));
    Ok(())
}

/// Two entries with crossed providers under a cap of one stream each: X
/// holds A and wants B while Y holds B and wants A. Neither waits: each
/// build fails at once and backs off holding nothing new, and once X
/// finishes and frees A, Y takes it.
#[tokio::test]
async fn crossed_entries_never_wait_for_a_lane_permit() -> anyhow::Result<()> {
    let (a, b) = (Address::repeat_byte(0xA1), Address::repeat_byte(0xB2));
    let cap = LaneStreamCap::new(1);
    let x_holds_a = lane_lease(Some(&cap), a).await?;
    let y_holds_b = lane_lease(Some(&cap), b).await?;

    let crossed = tokio::time::timeout(std::time::Duration::from_secs(1), async {
        (
            lane_lease(Some(&cap), b).await,
            lane_lease(Some(&cap), a).await,
        )
    })
    .await
    .map_err(|_| anyhow::anyhow!("a lane build waited for a permit"))?;
    assert!(
        crossed.0.is_err() && crossed.1.is_err(),
        "both permits are held"
    );

    drop(x_holds_a);
    let y_takes_a = lane_lease(Some(&cap), a).await?;
    drop((y_takes_a, y_holds_b));
    assert!(lane_lease(None, a).await.is_ok(), "no cap, no permit");
    Ok(())
}

/// Only the lane that answered the first open is kept; every other lane's
/// lease drops, so its provider's permit frees for sibling entries.
#[tokio::test]
async fn only_the_answering_lane_keeps_its_permit() -> anyhow::Result<()> {
    let (a, b) = (Address::repeat_byte(0xA1), Address::repeat_byte(0xB2));
    let cap = LaneStreamCap::new(1);
    let lanes = vec![
        (a, std::sync::Arc::new(lane_lease(Some(&cap), a).await?)),
        (b, std::sync::Arc::new(lane_lease(Some(&cap), b).await?)),
    ];
    let kept = super::keep_answering(lanes, Some(b));
    assert_eq!(kept.as_ref().map(|(p, _)| *p), Some(b));
    assert!(
        lane_lease(Some(&cap), a).await.is_ok(),
        "A's permit is free"
    );
    assert!(
        lane_lease(Some(&cap), b).await.is_err(),
        "B's lane holds its own"
    );
    drop(kept);
    assert!(super::keep_answering::<()>(Vec::new(), None).is_none());
    Ok(())
}

/// No holder answered with a stream open.
fn no_stream() -> std::collections::HashSet<iroh::PublicKey> {
    std::collections::HashSet::new()
}

/// A node that has not answered names no operator, so it makes no holder:
/// a lane pays only an operator a verified answer recovered to.
#[test]
fn a_node_with_no_answered_operator_is_no_holder() {
    let node = |seed: u8, operator: Address| crate::discovery::NodeCandidate {
        node_id: iroh::SecretKey::from_bytes(&[seed; 32]).public(),
        operator,
        region_hint: None,
        multiaddrs: alloy::primitives::Bytes::new(),
    };
    let targets = crate::targets::ResolvedTargets {
        candidates: vec![node(1, Address::ZERO), node(2, Address::repeat_byte(2))],
        standbys: Vec::new(),
        coverage_by_node: std::collections::HashMap::new(),
        samples: Vec::new(),
        answers: Vec::new(),
        pinned: true,
        size_hint: None,
        late: crate::targets::LateSlot::default(),
        opened: crate::targets::OpenedSlot::default(),
        pool_hints: std::collections::HashMap::new(),
        refuted: Vec::new(),
        holds_none: false,
        last_resort: false,
    };
    let mut nodes = super::Nodes::default();
    let holders = holders_from(&targets, &no_stream(), &mut nodes);
    let providers: Vec<_> = holders.iter().map(|h| h.provider).collect();
    assert_eq!(providers, vec![Address::repeat_byte(2)]);
    assert!(nodes.get(&Address::ZERO).is_none());
}

/// Two nodes of one operator yield one holder: the nearer one by rank.
#[test]
fn one_operator_yields_one_holder_the_nearer_by_rank() {
    let node = |seed: u8| crate::discovery::NodeCandidate {
        node_id: iroh::SecretKey::from_bytes(&[seed; 32]).public(),
        operator: Address::repeat_byte(0xAA),
        region_hint: None,
        multiaddrs: alloy::primitives::Bytes::new(),
    };
    let (near, far) = (node(1), node(2));
    let targets = crate::targets::ResolvedTargets {
        candidates: vec![near.clone(), far],
        standbys: Vec::new(),
        coverage_by_node: std::collections::HashMap::new(),
        samples: Vec::new(),
        answers: Vec::new(),
        pinned: false,
        size_hint: None,
        late: crate::targets::LateSlot::default(),
        opened: crate::targets::OpenedSlot::default(),
        pool_hints: std::collections::HashMap::new(),
        refuted: Vec::new(),
        holds_none: false,
        last_resort: false,
    };
    let mut nodes = super::Nodes::default();
    let holders = holders_from(&targets, &no_stream(), &mut nodes);
    assert_eq!(holders.len(), 1, "one holder per operator");
    assert!(
        holders.iter().all(|h| !h.discovered_holder),
        "no discovery answer reported the blob"
    );
    assert_eq!(
        nodes.get(&Address::repeat_byte(0xAA)).map(|n| n.node_id),
        Some(near.node_id),
        "the nearer node by rank is the operator's holder"
    );
}

#[test]
fn holders_carry_coverage_and_rtt_and_index_their_nodes() {
    let (targets, a, b) = crate::targets::tests_support::two_holder_targets();
    let mut nodes = super::Nodes::default();
    let holders = holders_from(&targets, &no_stream(), &mut nodes);
    assert_eq!(holders.len(), 2);
    assert!(
        holders
            .iter()
            .any(|h| h.provider == a.operator && h.rank > 0.0)
    );
    assert!(nodes.get(&b.operator).is_some());
    let a_holder = holders
        .iter()
        .find(|h| h.provider == a.operator)
        .map(|h| h.coverage.clone());
    assert_eq!(
        a_holder,
        Some(targets.coverage_by_node.get(&a.node_id).cloned()),
        "a discovered holder carries its measured coverage"
    );
    assert!(holders.iter().all(|h| h.discovered_holder));
}

/// Holders carry their measured RTT, with no upfront ranking. A discovered
/// holder that answered with a stream open starts before every discovered
/// holder with none, so the fetch pays first on the stream it holds; a node
/// with no measured coverage (a warming proxy) keeps its RTT.
#[test]
fn a_holder_with_a_stream_starts_first() {
    let node = |seed: u8| crate::discovery::NodeCandidate {
        node_id: iroh::SecretKey::from_bytes(&[seed; 32]).public(),
        operator: Address::repeat_byte(seed),
        region_hint: None,
        multiaddrs: alloy::primitives::Bytes::new(),
    };
    let (served, partial, proxy) = (node(1), node(2), node(3));
    let covered = decdn_protocol::Coverage::full(4);
    let targets = crate::targets::ResolvedTargets {
        samples: vec![
            (served.node_id, 15.0, 1, served.operator),
            (partial.node_id, 5.0, 9, partial.operator),
            (proxy.node_id, 2.0, 9, proxy.operator),
        ],
        candidates: vec![proxy.clone(), partial.clone(), served.clone()],
        standbys: Vec::new(),
        coverage_by_node: std::collections::HashMap::from([
            (served.node_id, covered.clone()),
            (partial.node_id, covered),
        ]),
        answers: Vec::new(),
        pinned: false,
        size_hint: None,
        late: crate::targets::LateSlot::default(),
        opened: crate::targets::OpenedSlot::default(),
        pool_hints: std::collections::HashMap::new(),
        refuted: Vec::new(),
        holds_none: false,
        last_resort: false,
    };
    let rtt_of = |holders: &[crate::Holder], who: &crate::discovery::NodeCandidate| {
        holders
            .iter()
            .find(|h| h.provider == who.operator)
            .map(|h| h.rank)
    };
    let holders = holders_from(&targets, &no_stream(), &mut super::Nodes::default());
    assert_eq!(
        rtt_of(&holders, &partial),
        Some(5.0),
        "measured RTT, no rank"
    );
    assert_eq!(rtt_of(&holders, &served), Some(15.0));

    let with_stream = std::collections::HashSet::from([served.node_id]);
    let holders = holders_from(&targets, &with_stream, &mut super::Nodes::default());
    let (served_rtt, partial_rtt) = (rtt_of(&holders, &served), rtt_of(&holders, &partial));
    assert_eq!(served_rtt, Some(15.0));
    assert!(
        partial_rtt.zip(served_rtt).is_some_and(|(p, s)| p > s),
        "the holder with no stream starts after the one with a stream"
    );
    assert_eq!(rtt_of(&holders, &proxy), Some(2.0), "a proxy keeps its RTT");
}

fn warming(enabled: bool) -> crate::session::ProxyWarmingParams {
    crate::session::ProxyWarmingParams {
        enabled,
        rtt_threshold_ms: 150.0,
        margin_ms: 30.0,
    }
}

fn late_non_holder(seed: u8, rtt_ms: f64) -> crate::targets::OpenOutcome {
    let node_id = iroh::SecretKey::from_bytes(&[seed; 32]).public();
    crate::targets::OpenOutcome::NonHolder(
        crate::discovery::WarmingCandidate {
            node_id,
            operator: Address::repeat_byte(seed),
            rtt_ms,
            multiaddrs: alloy::primitives::Bytes::new(),
            payment_pools: None,
        },
        (node_id, rtt_ms, 1, Address::repeat_byte(seed)),
    )
}

fn late_holder(seed: u8, rtt_ms: f64) -> crate::targets::OpenOutcome {
    let node_id = iroh::SecretKey::from_bytes(&[seed; 32]).public();
    crate::targets::OpenOutcome::Holder(
        crate::discovery::DiscoveredHolder {
            candidate: crate::discovery::NodeCandidate {
                node_id,
                operator: Address::repeat_byte(seed),
                region_hint: None,
                multiaddrs: alloy::primitives::Bytes::new(),
            },
            rtt_ms,
            rate_per_mb: 1,
            total_bytes: None,
            coverage: decdn_protocol::Coverage::full(4),
            payment_pools: None,
        },
        (node_id, rtt_ms, 1, Address::repeat_byte(seed)),
    )
}

/// A late non-holder joins as a warming proxy when the rule picks it against
/// the best holder known so far, and as a standby otherwise. A late holder
/// lowers that best.
#[test]
fn late_join_applies_the_warming_rule() {
    use super::{LateJoin, late_join};
    let mut best = 200.0_f64;
    assert!(matches!(
        late_join(late_non_holder(1, 120.0), &mut best, warming(true)),
        Some(LateJoin::Proxy(_))
    ));
    assert!(matches!(
        late_join(late_non_holder(2, 190.0), &mut best, warming(true)),
        Some(LateJoin::Standby(_))
    ));
    assert!(matches!(
        late_join(late_non_holder(3, 120.0), &mut best, warming(false)),
        Some(LateJoin::Standby(_))
    ));
    assert!(matches!(
        late_join(late_holder(4, 100.0), &mut best, warming(true)),
        Some(LateJoin::Holder(_))
    ));
    assert!((best - 100.0).abs() < f64::EPSILON);
    assert!(matches!(
        late_join(late_non_holder(5, 120.0), &mut best, warming(true)),
        Some(LateJoin::Standby(_))
    ));
}

/// A late non-holder of a new operator stands by at its measured RTT. A late
/// holder of the same operator takes its place, node included, and a later
/// non-holder of that operator changes nothing.
#[test]
fn a_late_holder_takes_its_operators_standby_place() -> anyhow::Result<()> {
    let mut nodes = super::Nodes::default();
    let mut best = 200.0_f64;
    let mut answer = |nodes: &mut super::Nodes, outcome| {
        super::late_join(outcome, &mut best, warming(false))
            .and_then(|join| super::admit_late(nodes, join, false))
    };
    let standby = answer(&mut nodes, late_non_holder(4, 120.0))
        .ok_or_else(|| anyhow::anyhow!("a non-holder stands by"))?;
    assert!(
        (standby.role == crate::SourceRole::Standby)
            && !standby.discovered_holder
            && standby.coverage.is_none()
    );
    assert!((standby.rank - 120.0).abs() < f64::EPSILON);
    assert!(nodes.get(&standby.provider).is_some(), "connect finds it");
    assert!(
        answer(&mut nodes, late_non_holder(4, 90.0)).is_none(),
        "one node per operator"
    );

    let holder = answer(&mut nodes, late_holder(4, 180.0))
        .ok_or_else(|| anyhow::anyhow!("the holder joins"))?;
    assert!(!(holder.role == crate::SourceRole::Standby) && holder.discovered_holder);
    assert!(answer(&mut nodes, late_non_holder(4, 90.0)).is_none());
    assert!(nodes.standbys.is_empty());
    Ok(())
}

/// The nodes that stand by follow the holders, one per operator, each at its
/// RTT. An operator with a holder has no standby, and a standby never
/// replaces the node its holder's lane dials.
#[test]
fn standbys_follow_the_holders_one_per_operator() {
    let node = |seed: u8, operator: u8| crate::discovery::NodeCandidate {
        node_id: iroh::SecretKey::from_bytes(&[seed; 32]).public(),
        operator: Address::repeat_byte(operator),
        region_hint: None,
        multiaddrs: alloy::primitives::Bytes::new(),
    };
    let (mut targets, near, far) = crate::targets::tests_support::two_holder_targets();
    let stands_by = node(0x51, 0x51);
    let same_operator = crate::discovery::NodeCandidate {
        operator: near.operator,
        ..node(0x52, 0x52)
    };
    targets
        .samples
        .push((stands_by.node_id, 7.0, 1, stands_by.operator));
    targets.standbys = vec![same_operator, stands_by.clone(), node(0x53, 0x51)];
    let mut nodes = super::Nodes::default();
    let holders = holders_from(&targets, &no_stream(), &mut nodes);
    let seen: Vec<_> = holders
        .iter()
        .map(|h| (h.provider, (h.role == crate::SourceRole::Standby)))
        .collect();
    assert_eq!(
        seen,
        vec![
            (near.operator, false),
            (far.operator, false),
            (stands_by.operator, true)
        ]
    );
    assert!(
        holders
            .iter()
            .filter(|h| h.role == crate::SourceRole::Standby)
            .all(|h| !h.discovered_holder
                && h.coverage.is_none()
                && (h.rank - 7.0).abs() < f64::EPSILON)
    );
    assert_eq!(nodes.get(&near.operator), Some(&near));
    assert_eq!(nodes.get(&stands_by.operator), Some(&stands_by));

    // A later answer names the standby's node as a holder, and a third one
    // names it as a non-holder again.
    targets.candidates = vec![stands_by.clone()];
    targets.standbys = Vec::new();
    holders_from(&targets, &no_stream(), &mut nodes);
    targets.candidates = Vec::new();
    targets.standbys = vec![node(0x53, 0x51)];
    assert!(holders_from(&targets, &no_stream(), &mut nodes).is_empty());
    assert_eq!(nodes.get(&stands_by.operator), Some(&stands_by));
}

/// A late node of an operator the set already has never replaces the
/// earlier node; a new operator's node joins and is indexed for
/// `connect`.
#[test]
fn a_late_node_joins_only_for_a_new_operator() -> anyhow::Result<()> {
    use super::{LateJoin, admit_late};
    let near = crate::discovery::NodeCandidate {
        node_id: iroh::SecretKey::from_bytes(&[9; 32]).public(),
        operator: Address::repeat_byte(4),
        region_hint: None,
        multiaddrs: alloy::primitives::Bytes::new(),
    };
    let mut nodes = super::Nodes::default();
    nodes.insert(near.clone());
    let mut best = 200.0_f64;

    let Some(LateJoin::Holder(same_operator)) =
        super::late_join(late_holder(4, 180.0), &mut best, warming(true))
    else {
        anyhow::bail!("a late holder joins");
    };
    assert!(admit_late(&mut nodes, LateJoin::Holder(same_operator), false).is_none());
    assert_eq!(nodes.get(&near.operator), Some(&near));

    let Some(LateJoin::Holder(other)) =
        super::late_join(late_holder(6, 180.0), &mut best, warming(true))
    else {
        anyhow::bail!("a late holder joins");
    };
    let holder = admit_late(&mut nodes, LateJoin::Holder(other), false);
    assert!(holder.as_ref().is_some_and(|h| h.discovered_holder));
    assert!(nodes.get(&Address::repeat_byte(6)).is_some());
    Ok(())
}

/// Failed outcomes never join.
#[test]
fn late_join_ignores_failed_outcomes() {
    use super::late_join;
    use crate::targets::OpenOutcome;
    let mut best = 400.0;
    for outcome in [
        OpenOutcome::Unreachable,
        OpenOutcome::RateLimited,
        OpenOutcome::ClockSkewed,
        OpenOutcome::Unverifiable,
        OpenOutcome::Unusable,
        OpenOutcome::Declined,
        OpenOutcome::OverCeiling,
    ] {
        assert!(late_join(outcome, &mut best, warming(true)).is_none());
    }
}

/// A rediscovery that ranks another node of an operator first replaces
/// the node the operator's next lane build dials.
#[test]
fn a_rediscovery_refreshes_an_operators_node() {
    let node = |seed: u8| crate::discovery::NodeCandidate {
        node_id: iroh::SecretKey::from_bytes(&[seed; 32]).public(),
        operator: Address::repeat_byte(0xAA),
        region_hint: None,
        multiaddrs: alloy::primitives::Bytes::new(),
    };
    let targets = |n: crate::discovery::NodeCandidate| crate::targets::ResolvedTargets {
        samples: vec![(n.node_id, 1.0, 4, n.operator)],
        candidates: vec![n],
        standbys: Vec::new(),
        coverage_by_node: std::collections::HashMap::new(),
        answers: Vec::new(),
        pinned: false,
        size_hint: None,
        late: crate::targets::LateSlot::default(),
        opened: crate::targets::OpenedSlot::default(),
        pool_hints: std::collections::HashMap::new(),
        refuted: Vec::new(),
        holds_none: false,
        last_resort: false,
    };
    let mut nodes = super::Nodes::default();
    holders_from(&targets(node(1)), &no_stream(), &mut nodes);
    holders_from(&targets(node(2)), &no_stream(), &mut nodes);
    assert_eq!(
        nodes.get(&Address::repeat_byte(0xAA)).map(|n| n.node_id),
        Some(node(2).node_id)
    );
}

/// The first claim of `targets`, counting the header-only opens it makes.
async fn claim_of(targets: &crate::targets::ResolvedTargets) -> anyhow::Result<(u64, usize)> {
    let opens = std::sync::atomic::AtomicUsize::new(0);
    let mut nodes = super::Nodes::default();
    let holders = holders_from(targets, &no_stream(), &mut nodes);
    let claim = super::first_claim_or_open(targets.size_hint, holders, |holders| {
        opens.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        async move {
            Ok(super::FirstClaim {
                total_bytes: ProvenSize::assume_for_tests(7),
                holders,
            })
        }
    })
    .await?;
    Ok((
        claim.total_bytes.get(),
        opens.load(std::sync::atomic::Ordering::SeqCst),
    ))
}

/// Holders whose discovery answer gave a size hint take it as the first claim, with
/// no whole-blob open for the header (#2218).
#[tokio::test]
async fn the_first_claim_comes_from_the_discovery_hint_without_a_whole_blob_open()
-> anyhow::Result<()> {
    let (targets, _, _) = crate::targets::tests_support::two_holder_targets();
    let hint = targets
        .size_hint
        .ok_or_else(|| anyhow::anyhow!("the fixture's discovery answer gives a hint"))?;
    assert_eq!(claim_of(&targets).await?, (hint.get(), 0));
    Ok(())
}

/// A pinned `--node-id` whose discovery answer gave no size, or a pinned bundle entry with
/// a size from neither its manifest nor a discovery answer, opens one pull for the
/// header's size.
#[tokio::test]
async fn a_pinned_node_without_a_hint_opens_for_the_header() -> anyhow::Result<()> {
    let (mut targets, _, _) = crate::targets::tests_support::two_holder_targets();
    targets.pinned = true;
    targets.size_hint = None;
    assert_eq!(claim_of(&targets).await?, (7, 1));
    Ok(())
}

/// A pinned `--node-id` counts as a holder: its `NotFound` never marks it
/// absent.
#[test]
fn a_pinned_node_is_a_discovered_holder() {
    let (mut targets, _, _) = crate::targets::tests_support::two_holder_targets();
    targets.coverage_by_node.clear();
    let mut nodes = super::Nodes::default();
    assert!(
        holders_from(&targets, &no_stream(), &mut nodes)
            .iter()
            .all(|h| !h.discovered_holder)
    );
    targets.pinned = true;
    assert!(
        holders_from(&targets, &no_stream(), &mut nodes)
            .iter()
            .all(|h| h.discovered_holder)
    );
}

/// A delegated fetch's slot starts from what earlier fetches signed under its
/// key: every provider's delegate lane in the capability's pool on this
/// deployment, and nothing another key, pool or deployment signed. A swapped-in
/// key counts its own records. The fetch's watermarks go to the delegate lanes.
#[allow(
    clippy::too_many_lines,
    reason = "one fixture: the lane deps, the seeded records, two generations"
)]
#[tokio::test]
async fn a_delegated_slot_counts_its_keys_earlier_spend_from_the_delegate_lanes()
-> anyhow::Result<()> {
    use alloy::primitives::{B256, U256};
    use alloy::signers::local::PrivateKeySigner;
    use decdn_incentive::buyer_pool::BuyerPoolStore;
    use decdn_incentive::buyer_pool_redb::RedbBuyerPoolStore;
    use decdn_incentive::payment_pool::PaymentPool;
    use decdn_incentive::{AdvanceOutcome, Deployment, LaneKey};
    use std::sync::Arc;
    use std::time::Duration;

    use crate::buyer_pool::WatermarkRow;
    use crate::lanes::{LaneDeps, LanePayer};
    use crate::session::{
        ChainAdoption, ChainConfig, DepositPolicy, DiscoveryOptions, PoolOpen, PullSite,
    };

    let credential = |signer: &PrivateKeySigner| -> anyhow::Result<crate::Credential> {
        let capability = decdn_incentive::Capability {
            signer: signer.address(),
            spending_cap: 1_000,
            pool_id: B256::repeat_byte(0x11),
            expiry: u64::MAX,
        }
        .sign(
            &PrivateKeySigner::random(),
            &decdn_incentive::operator_registry_domain(1, Address::ZERO),
        )?;
        Ok(crate::Credential {
            signer: Arc::new(signer.clone()),
            capability,
        })
    };
    let first = PrivateKeySigner::random();
    let second = PrivateKeySigner::random();
    let slot = {
        let c = credential(&first)?;
        crate::CredentialSlot::new(c.signer, c.capability)?
    };

    let chain: ChainConfig = crate::session::test_support::one_chain(
        "http://config:8545".to_string(),
        1,
        Address::repeat_byte(0x33),
        Address::repeat_byte(0x44),
    );
    let (pool, passes) = crate::session::test_support::first_pass(&chain)?;
    let deployment = pool.deployment;
    let dir = tempfile::tempdir()?;
    let store: Arc<dyn BuyerPoolStore> =
        Arc::new(RedbBuyerPoolStore::open(&dir.path().join("data"))?);
    let lane = |signer: Address, provider: u8, pool: u8| LaneKey {
        pool_id: B256::repeat_byte(pool),
        signer,
        provider: Address::repeat_byte(provider),
    };
    for (on, key, amount) in [
        (deployment, lane(first.address(), 0xa1, 0x11), 7u64),
        (deployment, lane(first.address(), 0xa2, 0x11), 5),
        (deployment, lane(first.address(), 0xa1, 0x12), 100),
        (
            Deployment {
                chain_id: 2,
                ..deployment
            },
            lane(first.address(), 0xa1, 0x11),
            1_000,
        ),
        (deployment, lane(second.address(), 0xa1, 0x11), 3),
    ] {
        let outcome = store.advance_delegate_progress(
            on,
            key,
            decdn_incentive::BuyerLaneProgress {
                last_amount: U256::from(amount),
                last_bytes: U256::ZERO,
            },
        )?;
        anyhow::ensure!(outcome == AdvanceOutcome::Advanced);
    }

    let ep = iroh::Endpoint::builder(iroh::endpoint::presets::Minimal)
        .relay_mode(iroh::RelayMode::Disabled)
        .bind()
        .await?;
    let rpc = alloy::providers::ProviderBuilder::new()
        .connect_mocked_client(alloy::providers::mock::Asserter::new());
    let contract = PaymentPool::new(pool.deployment.payment_pool, rpc.clone());
    let site = PullSite {
        data_dir: dir.path().to_path_buf(),
        region: None,
        region_allowlist: Vec::new(),
    };
    let stream_dom =
        decdn_incentive::operator_registry_domain(1, chain.governance.operator_registry);
    let connections = crate::Connections::new(ep.clone());
    let writes = crate::ordered_writes::OrderedWrites::default();
    let funding = crate::funding::RunFunding::default();
    let recovery = Arc::new(crate::RecoveryGate::new());
    let deps = LaneDeps {
        marks: None,
        evidence: None,
        endpoint: &ep,
        store: &store,
        contract: &contract,
        rpc: &rpc,
        stream_dom: &stream_dom,
        self_address: first.address(),
        token: Address::repeat_byte(0x22),
        chain: &chain,
        pool: &pool,
        passes: &passes,
        site: &site,
        deposit: DepositPolicy {
            working_deposit: U256::ZERO,
            max_approve: false,
            adoption: ChainAdoption::Refused,
            open: PoolOpen::Allowed,
        },
        namespace_id: decdn_protocol::client::NO_NAMESPACE,
        max_rate_per_mb: 0,
        max_blob_bytes: 0,
        deadlines: crate::PullDeadlines::new(Duration::from_secs(5), Duration::from_secs(5), 0)?,
        connections: &connections,
        writes: &writes,
        funding: &funding,
        recovery: &recovery,
    };
    let discovery = DiscoveryOptions::default();
    let voucher_dom = deployment.voucher_domain();
    let sources = super::LaneSources::new(
        &deps,
        &discovery,
        &[],
        LanePayer::Delegated(&slot),
        &voucher_dom,
        None,
        None,
        None,
        &recovery,
    );

    anyhow::ensure!(sources.watermark_row() == WatermarkRow::Delegated(deployment));
    let _ = sources.credentials();
    anyhow::ensure!(
        slot.recorded_spend(first.address()) == U256::from(12u64),
        "first key recorded {}",
        slot.recorded_spend(first.address())
    );

    let c = credential(&second)?;
    slot.swap(c.signer, c.capability)?;
    let _ = sources.credentials();
    anyhow::ensure!(
        slot.recorded_spend(second.address()) == U256::from(3u64),
        "second key recorded {}",
        slot.recorded_spend(second.address())
    );
    drop(sources);

    // A bundle entry seeds after a sibling entry wrote its lane: the run built
    // the second key's lane at 0xa1 from a prior of 1 and signed it to 3, and
    // the sibling wrote that 3 to the store. The registry counts the 2 past the
    // prior, so the record counts the prior alone, plus the lane at 0xa2 the
    // run holds no ledger for.
    let outcome = store.advance_delegate_progress(
        deployment,
        lane(second.address(), 0xa2, 0x11),
        decdn_incentive::BuyerLaneProgress {
            last_amount: U256::from(4u64),
            last_bytes: U256::ZERO,
        },
    )?;
    anyhow::ensure!(outcome == AdvanceOutcome::Advanced);
    let registry = crate::LaneLedgers::new();
    let built = lane(second.address(), 0xa1, 0x11);
    let _ = registry.get_or_insert(built, || crate::LaneHandle {
        ledger: Arc::new(crate::PoolLedger::new(crate::Cumulative {
            bytes: U256::ZERO,
            amount: U256::from(3u64),
        })),
        ctx: Arc::new(std::sync::Mutex::new(crate::PoolContext {
            pool_id: built.pool_id,
            provider: built.provider,
            deposit: U256::from(1_000u64),
            client_signer: Arc::new(second.clone()),
            voucher_domain: voucher_dom.clone(),
            prior_bytes_delivered: U256::ZERO,
            prior_amount: U256::from(1u64),
            client_binding: None,
            capability: None,
        })),
    });
    let entry = super::LaneSources::new(
        &deps,
        &discovery,
        &[],
        LanePayer::Delegated(&slot),
        &voucher_dom,
        None,
        Some(&registry),
        None,
        &recovery,
    );
    let _ = entry.credentials();
    let recorded = slot.recorded_spend(second.address());
    anyhow::ensure!(
        recorded == U256::from(5u64),
        "a sibling's write counted again: recorded {recorded}"
    );
    anyhow::ensure!(
        recorded + registry.signed_by(second.address()) == U256::from(7u64),
        "the key's spend is every lane's latest amount once"
    );
    drop(entry);

    // A fetch that pays from its own pool writes to the pool row of the payer's
    // owner key: not the lane key its vouchers sign under (#2468), and read
    // from the payer the lanes sign under rather than from the deps.
    let owner = crate::buyer_pool::OwnedPayer::for_store(
        Arc::new(alloy::signers::local::PrivateKeySigner::random()),
        store.as_ref(),
    )?;
    let self_owned = super::LaneSources::new(
        &deps,
        &discovery,
        &[],
        LanePayer::Owned(&owner),
        &voucher_dom,
        None,
        None,
        None,
        &recovery,
    );
    let row = WatermarkRow::Owned {
        deployment: deps.pool.deployment,
        owner: owner.owner().address(),
    };
    anyhow::ensure!(owner.lane().address() != owner.owner().address());
    anyhow::ensure!(self_owned.watermark_row() == row);
    anyhow::ensure!(self_owned.funder().owner == owner.owner().address());
    drop(self_owned);
    ep.close().await;
    Ok(())
}

/// A download, and the empty blob, which a holder serves only whole, take
/// their size from a whole open; a streamed fetch of any other blob opens its
/// first leg (#2644).
#[test]
fn a_size_open_pulls_the_streamed_first_leg_except_for_the_empty_blob() -> anyhow::Result<()> {
    use super::{FirstLeg, size_open_span};
    let streamed = FirstLeg::Streamed {
        window: (0, 0),
        read_ahead: 0,
    };
    anyhow::ensure!(size_open_span([7; 32], FirstLeg::Whole, 0).is_none());
    anyhow::ensure!(
        size_open_span(decdn_protocol::EMPTY_ROOT, streamed, 0).is_none(),
        "a holder refuses any range of the empty blob but the whole"
    );
    let span = size_open_span([7; 32], streamed, 0).ok_or_else(|| anyhow::anyhow!("no span"))?;
    anyhow::ensure!(span.fetch_start() == 0 && span.fetch_len() > 0, "{span:?}");
    Ok(())
}

/// A size lookup streams the blob's first byte, so its open asks for one
/// chunk group however large the blob is.
#[test]
fn a_first_byte_size_open_asks_for_one_chunk_group() -> anyhow::Result<()> {
    use super::{FirstLeg, size_open_span};
    let lookup = FirstLeg::Streamed {
        window: (0, 1),
        read_ahead: 0,
    };
    let span = size_open_span([7; 32], lookup, 0).ok_or_else(|| anyhow::anyhow!("no span"))?;
    anyhow::ensure!(
        span.fetch_start() == 0 && span.fetch_end() == decdn_bao_range::CHUNK_GROUP_BYTES,
        "{span:?}"
    );
    Ok(())
}

/// The primed leg carries the proven size the streamer sizes its store at
/// (#2644).
#[test]
fn the_primed_first_leg_carries_the_streamers_store_size() -> anyhow::Result<()> {
    use super::{FirstLeg, primed_first_leg, size_open_span};
    let window = crate::pacer::PULL_WINDOW_FLOOR;
    let streamed = FirstLeg::Streamed {
        window: (0, 0),
        read_ahead: 0,
    };
    let total = 3 * window + 1234;
    let span = size_open_span([7; 32], streamed, 0).ok_or_else(|| anyhow::anyhow!("no span"))?;
    let leg = primed_first_leg(streamed, 0, &span, total)
        .ok_or_else(|| anyhow::anyhow!("the pull is not the leg"))?;
    anyhow::ensure!(leg.blob_size() == total, "{leg:?}");
    anyhow::ensure!(
        (leg.fetch_start(), leg.fetch_end()) == (span.fetch_start(), span.fetch_end()),
        "{leg:?} vs {span:?}"
    );
    // A blob shorter than the window: the node clamps the pull, which is then
    // the whole blob.
    let short = window / 2;
    let span = size_open_span([7; 32], streamed, 0).ok_or_else(|| anyhow::anyhow!("no span"))?;
    let leg = primed_first_leg(streamed, 0, &span, short)
        .ok_or_else(|| anyhow::anyhow!("the clamped pull is not the leg"))?;
    anyhow::ensure!(leg == decdn_bao_range::align_range(0, 0, short)?, "{leg:?}");
    Ok(())
}

/// Each pass pays only the holders routed to its pool, and a holder that
/// refuses a pool and names another is paid in that pool's pass.
#[expect(
    clippy::too_many_lines,
    reason = "one fixture: the lane deps a real LaneSources needs"
)]
#[tokio::test]
async fn each_pass_pays_the_holders_routed_to_its_pool() -> anyhow::Result<()> {
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::time::Duration;

    use decdn_incentive::Deployment;
    use decdn_incentive::buyer_pool::BuyerPoolStore;
    use decdn_incentive::buyer_pool_redb::RedbBuyerPoolStore;
    use decdn_incentive::payment_pool::PaymentPool;

    use crate::lanes::{LaneDeps, LanePayer};
    use crate::pool_route::{PoolPasses, PoolRoute};
    use crate::session::{
        ChainAdoption, ChainConfig, DepositPolicy, DiscoveryOptions, GovernanceChain,
        PaymentPoolChain, PoolOpen, PullSite,
    };

    let pool_on = |chain_id: u64, byte: u8| PaymentPoolChain {
        rpc_url: format!("http://pay-{chain_id}:8545"),
        deployment: Deployment {
            chain_id,
            payment_pool: Address::repeat_byte(byte),
        },
    };
    let (pool_a, pool_b) = (pool_on(42_161, 0xa1), pool_on(8_453, 0xb1));
    let chain = ChainConfig::new(
        GovernanceChain {
            rpc_url: "http://gov:8545".to_string(),
            chain_id: 1,
            operator_registry: Address::repeat_byte(0x44),
            origin_assignment: Some(Address::repeat_byte(0x55)),
        },
        vec![pool_a.clone(), pool_b.clone()],
    )?;
    let passes = PoolPasses::new(
        PoolRoute::new(&chain.deployments(), |_| false)
            .ok_or_else(|| anyhow::anyhow!("a route"))?,
    );
    let dir = tempfile::tempdir()?;
    let store: Arc<dyn BuyerPoolStore> =
        Arc::new(RedbBuyerPoolStore::open(&dir.path().join("data"))?);
    let ep = iroh::Endpoint::builder(iroh::endpoint::presets::Minimal)
        .relay_mode(iroh::RelayMode::Disabled)
        .bind()
        .await?;
    let rpc = alloy::providers::ProviderBuilder::new()
        .connect_mocked_client(alloy::providers::mock::Asserter::new());
    let site = PullSite {
        data_dir: dir.path().to_path_buf(),
        region: None,
        region_allowlist: Vec::new(),
    };
    let stream_dom =
        decdn_incentive::operator_registry_domain(1, chain.governance.operator_registry);
    let connections = crate::Connections::new(ep.clone());
    let writes = crate::ordered_writes::OrderedWrites::default();
    let funding = crate::funding::RunFunding::default();
    let payer = crate::buyer_pool::OwnedPayer::for_store(
        Arc::new(alloy::signers::local::PrivateKeySigner::random()),
        store.as_ref(),
    )?;
    let discovery = DiscoveryOptions::default();
    let recovery = Arc::new(crate::RecoveryGate::new());

    let node = |seed: u8| crate::discovery::NodeCandidate {
        node_id: iroh::SecretKey::from_bytes(&[seed; 32]).public(),
        operator: Address::repeat_byte(seed),
        region_hint: None,
        multiaddrs: alloy::primitives::Bytes::new(),
    };
    let (on_a, on_b, no_hint) = (node(1), node(2), node(3));
    let targets = crate::targets::ResolvedTargets {
        candidates: vec![on_a.clone(), on_b.clone(), no_hint.clone()],
        standbys: vec![node(5)],
        coverage_by_node: HashMap::new(),
        samples: Vec::new(),
        answers: Vec::new(),
        pinned: false,
        size_hint: None,
        late: crate::targets::LateSlot::default(),
        opened: crate::targets::OpenedSlot::default(),
        pool_hints: HashMap::from([
            (on_a.node_id, vec![pool_a.deployment.pool_account()]),
            (on_b.node_id, vec![pool_b.deployment.pool_account()]),
            (node(5).node_id, vec![pool_b.deployment.pool_account()]),
        ]),
        refuted: Vec::new(),
        holds_none: false,
        last_resort: false,
    };
    // A standby paid through pool B alone.
    let standby_on_b = crate::Holder {
        provider: Address::repeat_byte(4),
        coverage: None,
        rank: 1.0,
        discovered_holder: false,
        role: crate::SourceRole::Standby,
    };
    let b_hint = [pool_b.deployment.pool_account()];
    assert_eq!(targets.first_pass(&passes), pool_a.deployment);

    // The holders the pass on `pool` pays, and whether it may ask origins.
    let providers_in_pass = |pool: &PaymentPoolChain| -> anyhow::Result<(Vec<Address>, bool)> {
        use crate::SourceProvider as _;
        let contract = PaymentPool::new(pool.deployment.payment_pool, rpc.clone());
        let deps = LaneDeps {
            marks: None,
            evidence: None,
            endpoint: &ep,
            store: &store,
            contract: &contract,
            rpc: &rpc,
            stream_dom: &stream_dom,
            self_address: payer.owner().address(),
            token: Address::repeat_byte(0x22),
            chain: &chain,
            pool,
            passes: &passes,
            site: &site,
            deposit: DepositPolicy {
                working_deposit: alloy::primitives::U256::ZERO,
                max_approve: false,
                adoption: ChainAdoption::Refused,
                open: PoolOpen::Allowed,
            },
            namespace_id: alloy::primitives::U256::from(NAMESPACE).to_be_bytes(),
            max_rate_per_mb: 0,
            max_blob_bytes: 0,
            deadlines: crate::PullDeadlines::new(
                Duration::from_secs(5),
                Duration::from_secs(5),
                0,
            )?,
            connections: &connections,
            writes: &writes,
            funding: &funding,
            recovery: &recovery,
        };
        let voucher_dom = pool.deployment.voucher_domain();
        let sources = super::LaneSources::new(
            &deps,
            &discovery,
            &[],
            LanePayer::Owned(&payer),
            &voucher_dom,
            None,
            None,
            None,
            &recovery,
        );
        passes.start(pool.deployment);
        assert_eq!(
            sources.pays(&standby_on_b, Some(&b_hint)),
            pool.deployment == pool_b.deployment,
            "a standby is paid in its own pool's pass"
        );
        assert_eq!(passes.next(), None, "and asks for no pass");
        let holders = sources.holders_from(&targets);
        let late = sources.register_late(
            super::LateJoin::Standby(crate::discovery::WarmingCandidate {
                node_id: node(6).node_id,
                operator: Address::repeat_byte(6),
                rtt_ms: 1.0,
                multiaddrs: alloy::primitives::Bytes::new(),
                payment_pools: Some(b_hint.to_vec()),
            }),
            None,
            false,
        );
        assert_eq!(
            late.is_some(),
            pool.deployment == pool_b.deployment,
            "late standby"
        );
        let asks_origins = sources.has_origins();
        // In the last pass, an origin that takes its pool is paid, and one that
        // takes only pool A sends the fetch back there.
        if asks_origins {
            let origin = crate::Holder {
                role: crate::SourceRole::Origin,
                ..standby_on_b.clone()
            };
            let a_hint = [pool_a.deployment.pool_account()];
            let both = [a_hint.as_slice(), b_hint.as_slice()].concat();
            assert!(sources.pays(&origin, Some(&both)));
            assert!(!sources.routed_elsewhere());
            assert!(!sources.pays(&origin, Some(&a_hint)));
            assert!(sources.routed_elsewhere());
        }
        Ok((holders.iter().map(|h| h.provider).collect(), asks_origins))
    };

    // Pass A: the holder routed to A, and the one with no hint, which takes
    // the first configured pool. A node waits for B, so A asks no origins.
    assert_eq!(
        providers_in_pass(&pool_a)?,
        (vec![on_a.operator, no_hint.operator], false)
    );
    // Pass B: the holder routed to B alone, and the last pass.
    assert_eq!(passes.next(), Some(pool_b.deployment));
    assert_eq!(
        providers_in_pass(&pool_b)?,
        (vec![on_b.operator, Address::repeat_byte(5)], true)
    );
    assert_eq!(passes.next(), Some(pool_a.deployment));
    ep.close().await;
    Ok(())
}

/// The parts a delegated [`super::LaneSources`] borrows, with a mocked chain
/// that answers each lane build's `getPool` and `usdc()` reads.
struct LaneFixture {
    _dir: tempfile::TempDir,
    store: std::sync::Arc<dyn decdn_incentive::buyer_pool::BuyerPoolStore>,
    ep: iroh::Endpoint,
    rpc: alloy::providers::RootProvider,
    contract: decdn_incentive::payment_pool::PaymentPool::PaymentPoolInstance<
        alloy::providers::RootProvider,
    >,
    chain: crate::session::ChainConfig,
    pool: crate::session::PaymentPoolChain,
    passes: crate::pool_route::PoolPasses,
    site: crate::session::PullSite,
    stream_dom: alloy::sol_types::Eip712Domain,
    connections: crate::Connections,
    writes: crate::ordered_writes::OrderedWrites,
    funding: crate::funding::RunFunding,
    slot: crate::CredentialSlot,
    voucher_dom: alloy::sol_types::Eip712Domain,
    recovery: std::sync::Arc<crate::RecoveryGate>,
    discovery: crate::session::DiscoveryOptions,
}

impl LaneFixture {
    /// A delegated payer on pool `0x11..`, whose chain answers `lane_builds`
    /// lane builds.
    async fn delegated(lane_builds: usize) -> anyhow::Result<Self> {
        use std::sync::Arc;

        use alloy::primitives::B256;
        use alloy::signers::local::PrivateKeySigner;
        use alloy::sol_types::SolValue as _;
        use decdn_incentive::buyer_pool_redb::RedbBuyerPoolStore;
        use decdn_incentive::payment_pool::PaymentPool;

        let delegate = PrivateKeySigner::random();
        let capability = decdn_incentive::Capability {
            signer: delegate.address(),
            spending_cap: 1_000,
            pool_id: B256::repeat_byte(0x11),
            expiry: u64::MAX,
        }
        .sign(
            &PrivateKeySigner::random(),
            &decdn_incentive::operator_registry_domain(1, Address::ZERO),
        )?;
        let slot = crate::CredentialSlot::new(Arc::new(delegate), capability)?;
        let chain = crate::session::test_support::one_chain(
            "http://config:8545".to_string(),
            1,
            Address::repeat_byte(0x33),
            Address::repeat_byte(0x44),
        );
        let (pool, passes) = crate::session::test_support::first_pass(&chain)?;
        let dir = tempfile::tempdir()?;
        let store: Arc<dyn decdn_incentive::buyer_pool::BuyerPoolStore> =
            Arc::new(RedbBuyerPoolStore::open(&dir.path().join("data"))?);
        let ep = iroh::Endpoint::builder(iroh::endpoint::presets::Minimal)
            .relay_mode(iroh::RelayMode::Disabled)
            .bind()
            .await?;
        // The on-chain reads each delegated lane build makes: `getPool`, then
        // the contract's `usdc()`.
        let asserter = alloy::providers::mock::Asserter::new();
        for _ in 0..lane_builds {
            asserter.push_success::<alloy::primitives::Bytes>(
                &PaymentPool::Pool {
                    owner: Address::repeat_byte(0x0C),
                    status: PaymentPool::Status::Open,
                    disputeDeadline: 0,
                    deposit: 1_000_000,
                    totalRedeemed: 0,
                }
                .abi_encode()
                .into(),
            );
            asserter.push_success::<alloy::primitives::Bytes>(
                &Address::repeat_byte(0x22).abi_encode().into(),
            );
        }
        let rpc = alloy::providers::ProviderBuilder::default().connect_mocked_client(asserter);
        let contract = PaymentPool::new(pool.deployment.payment_pool, rpc.clone());
        let site = crate::session::PullSite {
            data_dir: dir.path().to_path_buf(),
            region: None,
            region_allowlist: Vec::new(),
        };
        let stream_dom =
            decdn_incentive::operator_registry_domain(1, chain.governance.operator_registry);
        let voucher_dom = pool.deployment.voucher_domain();
        Ok(Self {
            _dir: dir,
            store,
            connections: crate::Connections::new(ep.clone()),
            ep,
            rpc,
            contract,
            chain,
            pool,
            passes,
            site,
            stream_dom,
            writes: crate::ordered_writes::OrderedWrites::default(),
            funding: crate::funding::RunFunding::default(),
            slot,
            voucher_dom,
            recovery: Arc::new(crate::RecoveryGate::new()),
            discovery: crate::session::DiscoveryOptions::default(),
        })
    }

    /// The lane deps over the fixture, with `max_rate_per_mb` as the fetch's
    /// rate ceiling.
    fn deps(
        &self,
        max_rate_per_mb: u64,
    ) -> anyhow::Result<crate::lanes::LaneDeps<'_, alloy::providers::RootProvider>> {
        use std::time::Duration;
        Ok(crate::lanes::LaneDeps {
            marks: None,
            evidence: None,
            endpoint: &self.ep,
            store: &self.store,
            contract: &self.contract,
            rpc: &self.rpc,
            stream_dom: &self.stream_dom,
            self_address: Address::repeat_byte(0x0A),
            token: Address::repeat_byte(0x22),
            chain: &self.chain,
            pool: &self.pool,
            passes: &self.passes,
            site: &self.site,
            deposit: crate::session::DepositPolicy {
                working_deposit: alloy::primitives::U256::ZERO,
                max_approve: false,
                adoption: crate::session::ChainAdoption::Refused,
                open: crate::session::PoolOpen::Allowed,
            },
            namespace_id: decdn_protocol::client::NO_NAMESPACE,
            max_rate_per_mb,
            max_blob_bytes: 0,
            deadlines: crate::PullDeadlines::new(
                Duration::from_secs(5),
                Duration::from_secs(5),
                0,
            )?,
            connections: &self.connections,
            writes: &self.writes,
            funding: &self.funding,
            recovery: &self.recovery,
        })
    }

    /// The fixture's delegated lane sources over `deps`.
    fn sources<'a>(
        &'a self,
        deps: &'a crate::lanes::LaneDeps<'a, alloy::providers::RootProvider>,
    ) -> super::LaneSources<'a, alloy::providers::RootProvider> {
        super::LaneSources::new(
            deps,
            &self.discovery,
            &[],
            crate::lanes::LanePayer::Delegated(&self.slot),
            &self.voucher_dom,
            None,
            None,
            None,
            &self.recovery,
        )
    }
}

/// A blob for the loopback nodes to serve.
fn served_blob() -> Vec<u8> {
    (0..70_000u32).map(|i| (i % 251) as u8).collect()
}

/// A stop policy that gives up after a minute without progress.
fn minute_stop() -> crate::StopPolicy {
    crate::StopPolicy::new(
        false,
        Some(std::time::Duration::from_secs(60)),
        std::sync::Arc::new(crate::ProgressClock::new()),
    )
}

/// Resolve `nodes` for `hash` as the fixture's fetch does: one discovery
/// open per node, with the payer's own context, for `first_leg`'s span.
async fn discover_on<'a>(
    sources: &super::LaneSources<'a, alloy::providers::RootProvider>,
    fx: &'a LaneFixture,
    nodes: &[&crate::opened::fake_node::FakeNode],
    hash: [u8; 32],
    first_leg: super::FirstLeg,
) -> anyhow::Result<crate::targets::ResolvedTargets> {
    let ctx = sources.discovery_ctx().await?;
    let candidates = nodes
        .iter()
        .map(|n| n.candidate())
        .collect::<anyhow::Result<Vec<_>>>()?;
    crate::targets::open_and_order(
        &candidates,
        None,
        hash,
        crate::targets::OpenSpec {
            conns: &fx.connections,
            ctx: &ctx,
            namespace_id: decdn_protocol::client::NO_NAMESPACE,
            span: super::discovery_span(hash, first_leg, 0),
            max_rate_per_mb: 0,
        },
        warming(false),
        &fx.stream_dom,
    )
    .await
}

/// Wait until `cond` holds, for at most two seconds.
async fn eventually(what: &str, cond: impl Fn() -> bool) -> anyhow::Result<()> {
    for _ in 0..200 {
        if cond() {
            return Ok(());
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    anyhow::bail!("timed out waiting for {what}")
}

/// The first claim adopts the stream discovery opened on the winning holder:
/// the size is the one its answer proved, the node sees one open and no
/// second one, and the lane that answered is parked with the primed pull.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_first_claim_adopts_the_winners_stream_with_no_second_open() -> anyhow::Result<()> {
    use crate::SourceProvider as _;
    use crate::opened::fake_node::{Answer, FakeNode, Seen};

    let fx = LaneFixture::delegated(1).await?;
    let deps = fx.deps(0)?;
    let sources = fx.sources(&deps);
    let blob = served_blob();
    let hash = *blake3::hash(&blob).as_bytes();
    let node = FakeNode::spawn(
        Answer::Serve {
            blob: blob.clone(),
            rate: 5,
        },
        fx.stream_dom.clone(),
    )
    .await?;
    let targets = discover_on(&sources, &fx, &[&node], hash, super::FirstLeg::Whole).await?;
    let holders = sources.holders_from(&targets);
    let health = std::sync::Arc::new(crate::PeerHealth::default());
    let claim = sources
        .first_claim(
            hash,
            holders,
            super::FirstLeg::Whole,
            &health,
            &minute_stop(),
        )
        .await?;
    anyhow::ensure!(claim.total_bytes.get() == u64::try_from(blob.len())?);
    anyhow::ensure!(Seen::count(&node.seen.opens) == 1, "one open, adopted");
    anyhow::ensure!(
        Seen::count(&node.seen.resets) == 0,
        "the winner is not reset"
    );
    anyhow::ensure!(
        sources.built(node.operator_address()).is_some(),
        "the lane that adopted the stream is parked for the fetch"
    );
    drop(sources);
    fx.ep.close().await;
    Ok(())
}

/// Swap into `fx`'s slot a capability of twice the cap, for the key it holds.
fn double_cap(fx: &LaneFixture) -> anyhow::Result<u64> {
    let held = fx.slot.current();
    let mut raised = held.capability.capability;
    raised.spending_cap = raised.spending_cap.saturating_mul(2);
    let cap = raised.spending_cap;
    let raised = raised.sign(
        &alloy::signers::local::PrivateKeySigner::random(),
        &decdn_incentive::operator_registry_domain(1, Address::ZERO),
    )?;
    fx.slot.swap(held.signer, raised)?;
    Ok(cap)
}

/// The spending cap each request to `node` presented, in order.
fn presented_caps(node: &crate::opened::fake_node::FakeNode) -> Vec<Option<u64>> {
    node.seen
        .requests
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .iter()
        .map(|(_, ext)| ext.capability.as_ref().map(|c| c.spending_cap))
        .collect()
}

/// A stream opened before the credential was swapped for a larger one on the
/// same key is never paid: its node would judge it by the old capability. A
/// swap before the first claim cancels discovery's stream, and a swap after it
/// closes the parked pull. Either way the next open presents the new one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stream_opened_before_a_swap_is_not_adopted_after_it() -> anyhow::Result<()> {
    use crate::opened::fake_node::{Answer, FakeNode, Seen};
    use crate::{BlobSource as _, SourceProvider as _};

    for (before_claim, after_claim) in [(false, false), (true, false), (false, true)] {
        let fx = LaneFixture::delegated(1).await?;
        let deps = fx.deps(0)?;
        let sources = fx.sources(&deps);
        let blob = served_blob();
        let hash = *blake3::hash(&blob).as_bytes();
        let total = u64::try_from(blob.len())?;
        let node = FakeNode::spawn(Answer::Serve { blob, rate: 5 }, fx.stream_dom.clone()).await?;
        let leg = super::FirstLeg::Whole;
        let targets = discover_on(&sources, &fx, &[&node], hash, leg).await?;
        let old = fx.slot.current().capability.capability.spending_cap;
        let mut want = vec![Some(old)];
        if before_claim {
            want.push(Some(double_cap(&fx)?));
        }
        let holders = sources.holders_from(&targets);
        let health = std::sync::Arc::new(crate::PeerHealth::default());
        sources
            .first_claim(hash, holders, leg, &health, &minute_stop())
            .await?;
        if after_claim {
            want.push(Some(double_cap(&fx)?));
        }
        // The fetch's worker starts the parked lane: it renews it, then opens.
        let lane = sources
            .built(node.operator_address())
            .ok_or_else(|| anyhow::anyhow!("the lane is parked"))?;
        fx.slot.renew(&lane.ctx);
        let range = decdn_bao_range::align_range(0, 0, total)?;
        let pull = lane.source.open(hash, range).await?;
        anyhow::ensure!(
            presented_caps(&node) == want,
            "swap before the claim {before_claim}, after it {after_claim}: {:?}, want {want:?}",
            presented_caps(&node)
        );
        if before_claim {
            eventually("the old stream's reset", || {
                Seen::count(&node.seen.resets) == 1
            })
            .await?;
        }
        drop(pull);
        drop(sources);
        fx.ep.close().await;
    }
    Ok(())
}

/// The two serving nodes, the one whose lane the first claim parked (the
/// winner) first. Whichever answered first, or the nearer of two that
/// answered together, wins; its quote plays no part.
fn winner_first<'n, P>(
    sources: &super::LaneSources<'_, P>,
    a: &'n crate::opened::fake_node::FakeNode,
    b: &'n crate::opened::fake_node::FakeNode,
) -> anyhow::Result<(
    &'n crate::opened::fake_node::FakeNode,
    &'n crate::opened::fake_node::FakeNode,
)>
where
    P: alloy::providers::Provider + Clone,
{
    let parked = |n: &crate::opened::fake_node::FakeNode| {
        sources
            .parked
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains_key(&n.operator_address())
    };
    match (parked(a), parked(b)) {
        (true, false) => Ok((a, b)),
        (false, true) => Ok((b, a)),
        _ => anyhow::bail!("exactly one lane is parked"),
    }
}

/// A streamed fetch's first claim pays on the stream of the holder that
/// answered first, whatever it quotes, and cancels every other: the loser's
/// node sees its stream reset, and its connection stays open in the
/// command's map.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn losers_are_cancelled_with_their_connections_kept() -> anyhow::Result<()> {
    use crate::opened::fake_node::{Answer, FakeNode, Seen};

    let fx = LaneFixture::delegated(1).await?;
    let deps = fx.deps(0)?;
    let sources = fx.sources(&deps);
    let blob = served_blob();
    let hash = *blake3::hash(&blob).as_bytes();
    let leg = super::FirstLeg::Streamed {
        window: (0, 0),
        read_ahead: 16 * 1024,
    };
    let cheap = FakeNode::spawn(
        Answer::Serve {
            blob: blob.clone(),
            rate: 5,
        },
        fx.stream_dom.clone(),
    )
    .await?;
    let dear = FakeNode::spawn(
        Answer::Serve {
            blob: blob.clone(),
            rate: 9,
        },
        fx.stream_dom.clone(),
    )
    .await?;
    let targets = discover_on(&sources, &fx, &[&dear, &cheap], hash, leg).await?;
    let holders = sources.holders_from(&targets);
    let health = std::sync::Arc::new(crate::PeerHealth::default());
    sources
        .first_claim(hash, holders, leg, &health, &minute_stop())
        .await?;
    let (winner, loser) = winner_first(&sources, &cheap, &dear)?;
    anyhow::ensure!(Seen::count(&winner.seen.opens) == 1, "no second open");
    anyhow::ensure!(
        Seen::count(&winner.seen.resets) == 0,
        "the winner is adopted"
    );
    eventually("the loser's stream reset", || {
        Seen::count(&loser.seen.resets) == 1
    })
    .await?;
    anyhow::ensure!(
        loser.connections_open(),
        "the loser's connection stays open"
    );
    anyhow::ensure!(
        fx.connections.get_or_dial(&loser.addr).await?.is_pinned(),
        "the loser's connection stays pinned in the map"
    );
    drop(sources);
    fx.ep.close().await;
    Ok(())
}

/// A download with two holders pays on the whole-blob stream of the holder
/// that answered first as its first leg, with no second open, and resets the
/// other: the claim keeps every holder it was given for the drive and parks
/// the winner's lane with its primed pull.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_multi_holder_download_adopts_the_winners_stream() -> anyhow::Result<()> {
    use crate::SourceProvider as _;
    use crate::opened::fake_node::{Answer, FakeNode, Seen};

    let fx = LaneFixture::delegated(1).await?;
    let deps = fx.deps(0)?;
    let sources = fx.sources(&deps);
    let blob = served_blob();
    let hash = *blake3::hash(&blob).as_bytes();
    let serve = |rate| Answer::Serve {
        blob: blob.clone(),
        rate,
    };
    let cheap = FakeNode::spawn(serve(5), fx.stream_dom.clone()).await?;
    let dear = FakeNode::spawn(serve(9), fx.stream_dom.clone()).await?;
    let targets = discover_on(
        &sources,
        &fx,
        &[&dear, &cheap],
        hash,
        super::FirstLeg::Whole,
    )
    .await?;
    let holders = sources.holders_from(&targets);
    let given = holders.len();
    let health = std::sync::Arc::new(crate::PeerHealth::default());
    let claim = sources
        .first_claim(
            hash,
            holders,
            super::FirstLeg::Whole,
            &health,
            &minute_stop(),
        )
        .await?;
    let (winner, loser) = winner_first(&sources, &cheap, &dear)?;
    anyhow::ensure!(claim.total_bytes.get() == u64::try_from(blob.len())?);
    anyhow::ensure!(
        claim.holders.len() == given,
        "every holder stays for the drive"
    );
    anyhow::ensure!(Seen::count(&winner.seen.opens) == 1, "no second open");
    anyhow::ensure!(
        Seen::count(&winner.seen.resets) == 0,
        "the winner is adopted"
    );
    eventually("the loser's stream reset", || {
        Seen::count(&loser.seen.resets) == 1
    })
    .await?;
    anyhow::ensure!(
        sources.built(winner.operator_address()).is_some(),
        "the winner's lane is parked with the primed pull"
    );
    drop(sources);
    fx.ep.close().await;
    Ok(())
}

/// Record `err` from `faulted` in `set`, then list the providers it starts an
/// hour later, one at a time, with each started one still running.
fn fault_and_next<P: crate::SourceProvider>(
    set: &mut crate::SourceSet<'_, P>,
    faulted: Address,
    err: &anyhow::Error,
) -> Vec<Address> {
    let now = tokio::time::Instant::now();
    set.record_fault(faulted, err, None, now, alloy::primitives::U256::ZERO);
    let later = now + std::time::Duration::from_secs(3600);
    let mut running = std::collections::HashSet::new();
    while let Some(next) = set
        .next_to_start(later, alloy::primitives::U256::ZERO, &running)
        .map(|h| h.provider)
    {
        running.insert(next);
    }
    running.into_iter().collect()
}

/// A node wins the fetch at its discovery quote, then raises its rate on its
/// lane's next leg. The lane refuses that leg unpaid: the node sees no frame
/// on it, and the lane's ledger pays nothing. The node leaves the fetch, so
/// the other holder starts next (ADR 005 § Rate self-enforcement).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_leg_quoted_above_the_first_quote_is_refused_unpaid_and_fails_over() -> anyhow::Result<()>
{
    use crate::SourceProvider as _;
    use crate::opened::fake_node::{Answer, FakeNode, Seen};

    let fx = LaneFixture::delegated(1).await?;
    let deps = fx.deps(0)?;
    let sources = fx.sources(&deps);
    let blob = served_blob();
    let hash = *blake3::hash(&blob).as_bytes();
    let raiser = FakeNode::spawn(
        Answer::Reprice {
            blob: blob.clone(),
            first: 5,
            then: 50,
        },
        fx.stream_dom.clone(),
    )
    .await?;
    let honest = FakeNode::spawn(
        Answer::Serve {
            blob: blob.clone(),
            rate: 9,
        },
        fx.stream_dom.clone(),
    )
    .await?;
    // The raiser answers alone, so it wins; the honest node is the holder the
    // fetch fails over to.
    let targets = discover_on(&sources, &fx, &[&raiser], hash, super::FirstLeg::Whole).await?;
    let holders = sources.holders_from(&targets);
    let health = std::sync::Arc::new(crate::PeerHealth::default());
    let mut claim = sources
        .first_claim(
            hash,
            holders,
            super::FirstLeg::Whole,
            &health,
            &minute_stop(),
        )
        .await?;
    let lane = sources
        .built(raiser.operator_address())
        .ok_or_else(|| anyhow::anyhow!("the first answer wins, and its lane is parked"))?;
    let other = discover_on(&sources, &fx, &[&honest], hash, super::FirstLeg::Whole).await?;
    crate::targets::cancel_all(other.opened.take());
    claim.holders.extend(sources.holders_from(&other));
    anyhow::ensure!(lane.source.inner().rate_ceiling().bound() == Some(5));

    // The lane's next leg: the node now quotes 50.
    let err = lane
        .source
        .inner()
        .open_span(hash, 0, 0)
        .await
        .err()
        .ok_or_else(|| anyhow::anyhow!("a leg quoted above the first quote is refused"))?;
    let refused = err
        .downcast_ref::<crate::RateAboveCeiling>()
        .ok_or_else(|| anyhow::anyhow!("expected RateAboveCeiling, got {err:#}"))?;
    anyhow::ensure!(refused.quoted_rate_per_mb() == 50 && refused.ceiling_rate_per_mb() == 5);
    anyhow::ensure!(Seen::count(&raiser.seen.opens) == 2, "the leg was answered");
    anyhow::ensure!(
        lane.ledger.committed().amount.is_zero(),
        "the lane paid nothing"
    );

    // The node leaves the fetch: the other holder starts, now and later.
    let mut set = crate::SourceSet::new(&sources, hash, health, claim.holders);
    let next = fault_and_next(&mut set, raiser.operator_address(), &err);
    anyhow::ensure!(next == vec![honest.operator_address()], "{next:?}");
    drop(lane);
    eventually("both of the node's streams end", || {
        Seen::count(&raiser.seen.ended) == 2
    })
    .await?;
    anyhow::ensure!(
        Seen::count(&raiser.seen.paid) == 0,
        "no frame followed either answer"
    );
    drop(set);
    drop(sources);
    fx.ep.close().await;
    Ok(())
}

/// A size lookup takes the size the winner's answer proves with no lane and
/// no open: the chain sees no read, and every stream is reset.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_size_lookup_takes_the_answers_size_with_no_lane() -> anyhow::Result<()> {
    use crate::SourceProvider as _;
    use crate::opened::fake_node::{Answer, FakeNode, Seen};

    // No lane build: the mocked chain answers no read.
    let fx = LaneFixture::delegated(0).await?;
    let deps = fx.deps(0)?;
    let sources = fx.sources(&deps);
    let blob = served_blob();
    let hash = *blake3::hash(&blob).as_bytes();
    let node = FakeNode::spawn(
        Answer::Serve {
            blob: blob.clone(),
            rate: 5,
        },
        fx.stream_dom.clone(),
    )
    .await?;
    let targets = discover_on(&sources, &fx, &[&node], hash, super::FirstLeg::Size).await?;
    let holders = sources.holders_from(&targets);
    let health = std::sync::Arc::new(crate::PeerHealth::default());
    let claim = sources
        .first_claim(
            hash,
            holders,
            super::FirstLeg::Size,
            &health,
            &minute_stop(),
        )
        .await?;
    anyhow::ensure!(claim.total_bytes.get() == u64::try_from(blob.len())?);
    anyhow::ensure!(
        sources.built(node.operator_address()).is_none(),
        "a size lookup builds no lane"
    );
    eventually("the stream reset", || Seen::count(&node.seen.resets) == 1).await?;
    anyhow::ensure!(Seen::count(&node.seen.opens) == 1, "no second open");
    drop(sources);
    fx.ep.close().await;
    Ok(())
}

/// A late holder joins the running fetch as a discovered holder with its
/// answered coverage.
#[tokio::test]
async fn a_late_holder_joins_with_its_answered_coverage() -> anyhow::Result<()> {
    use futures_util::StreamExt as _;

    use crate::SourceProvider as _;

    let fx = LaneFixture::delegated(0).await?;
    let deps = fx.deps(0)?;
    let sources = fx.sources(&deps);
    *sources
        .late
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(crate::targets::LateOpens {
        tail: Box::pin(futures_util::stream::iter(vec![(
            late_holder(6, 100.0),
            None,
        )])),
        best_holder_rtt_ms: 200.0,
        warming: warming(true),
        last_resort: false,
    });
    let mut arrivals = sources
        .arrivals()
        .ok_or_else(|| anyhow::anyhow!("the late slot holds a round"))?;
    let joined = arrivals
        .next()
        .await
        .ok_or_else(|| anyhow::anyhow!("the late holder joins"))?;
    anyhow::ensure!(joined.provider == Address::repeat_byte(6));
    anyhow::ensure!(joined.discovered_holder);
    anyhow::ensure!(joined.coverage == Some(decdn_protocol::Coverage::full(4)));
    drop(arrivals);
    drop(sources);
    fx.ep.close().await;
    Ok(())
}

/// A first open that ends before every answer is in leaves the rest: the
/// acquire loop that follows it takes them.
#[tokio::test]
async fn answers_left_by_one_reader_reach_the_next() -> anyhow::Result<()> {
    use futures_util::StreamExt as _;

    use crate::SourceProvider as _;

    let fx = LaneFixture::delegated(0).await?;
    let deps = fx.deps(0)?;
    let sources = fx.sources(&deps);
    *sources
        .late
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(crate::targets::LateOpens {
        tail: Box::pin(futures_util::stream::iter(vec![
            (late_holder(6, 100.0), None),
            (late_holder(7, 90.0), None),
        ])),
        best_holder_rtt_ms: 200.0,
        last_resort: false,
        warming: warming(true),
    });
    let mut joined = Vec::new();
    for _reader in 0..2 {
        let mut arrivals = sources
            .arrivals()
            .ok_or_else(|| anyhow::anyhow!("the round has answers left"))?;
        let next = tokio::time::timeout(std::time::Duration::from_secs(10), arrivals.next());
        joined.extend(next.await?.map(|holder| holder.provider));
    }
    anyhow::ensure!(
        joined == vec![Address::repeat_byte(6), Address::repeat_byte(7)],
        "{joined:?}"
    );
    let mut last = sources
        .arrivals()
        .ok_or_else(|| anyhow::anyhow!("the round's end is still to read"))?;
    let end = tokio::time::timeout(std::time::Duration::from_secs(10), last.next());
    anyhow::ensure!(end.await?.is_none());
    drop(last);
    anyhow::ensure!(sources.arrivals().is_none(), "the round is over");
    drop(sources);
    fx.ep.close().await;
    Ok(())
}

/// A built lane's ceiling is its node's discovery quote under the fetch's
/// `--max-rate-per-mb`: the splice from the deps and the answer through
/// `build_fresh` and `lane_source` into the [`crate::PeerSource`] the lane
/// pays on.
#[tokio::test]
async fn a_built_lane_carries_the_fetch_rate_ceiling() -> anyhow::Result<()> {
    use crate::SourceProvider as _;

    let fx = LaneFixture::delegated(1).await?;
    let deps = fx.deps(25)?;
    let sources = fx.sources(&deps);
    let candidate = crate::discovery::NodeCandidate {
        node_id: iroh::SecretKey::from_bytes(&[5; 32]).public(),
        operator: Address::repeat_byte(5),
        region_hint: None,
        multiaddrs: alloy::primitives::Bytes::new(),
    };
    let targets = crate::targets::ResolvedTargets {
        candidates: vec![candidate.clone()],
        standbys: Vec::new(),
        coverage_by_node: std::collections::HashMap::new(),
        samples: vec![(candidate.node_id, 10.0, 7, candidate.operator)],
        answers: Vec::new(),
        pinned: false,
        size_hint: None,
        late: crate::targets::LateSlot::default(),
        opened: crate::targets::OpenedSlot::default(),
        pool_hints: std::collections::HashMap::new(),
        refuted: Vec::new(),
        holds_none: false,
        last_resort: false,
    };
    let holders = sources.holders_from(&targets);
    let holder = holders
        .first()
        .ok_or_else(|| anyhow::anyhow!("the candidate is a holder"))?;
    let ended = tokio_util::sync::CancellationToken::new();
    let lane = sources.connect(holder, &ended).await?;
    let ceiling = lane.source.inner().rate_ceiling();
    anyhow::ensure!(
        ceiling.max_rate_per_mb() == 25 && ceiling.bound() == Some(7),
        "the lane's ceiling is the discovery quote under the fetch's cap: {ceiling:?}"
    );
    drop(lane);
    drop(sources);
    fx.ep.close().await;
    Ok(())
}

/// A lane built while an earlier fetch's watermark write for it is still
/// queued seeds its ledger from that write (#3046). A dropped fetch queues
/// its watermark without waiting for it; a lane that read the store first
/// would sign below the voucher the node holds, and the node refuses it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_built_lane_seeds_from_the_watermark_writes_queued_before_it() -> anyhow::Result<()> {
    use crate::SourceProvider as _;

    let fx = LaneFixture::delegated(1).await?;
    let provider = Address::repeat_byte(5);
    let lane_key = decdn_incentive::lane::LaneKey {
        pool_id: fx.slot.pool_id(),
        signer: fx.slot.current().signer.address(),
        provider,
    };
    let written = decdn_incentive::buyer_pool::BuyerLaneProgress {
        last_amount: alloy::primitives::U256::from(41u64),
        last_bytes: alloy::primitives::U256::from(4_100u64),
    };
    // An earlier fetch's watermark write, queued and held until released.
    let (release, held) = std::sync::mpsc::channel::<()>();
    let store = std::sync::Arc::clone(&fx.store);
    let deployment = fx.pool.deployment;
    fx.writes.queue(move || {
        let _ = held.recv();
        let _ = store.advance_delegate_progress(deployment, lane_key, written);
    });

    let deps = fx.deps(0)?;
    let sources = fx.sources(&deps);
    let candidate = crate::discovery::NodeCandidate {
        node_id: iroh::SecretKey::from_bytes(&[5; 32]).public(),
        operator: provider,
        region_hint: None,
        multiaddrs: alloy::primitives::Bytes::new(),
    };
    let targets = crate::targets::ResolvedTargets {
        candidates: vec![candidate.clone()],
        standbys: Vec::new(),
        coverage_by_node: std::collections::HashMap::new(),
        samples: vec![(candidate.node_id, 10.0, 7, candidate.operator)],
        answers: Vec::new(),
        pinned: false,
        size_hint: None,
        late: crate::targets::LateSlot::default(),
        opened: crate::targets::OpenedSlot::default(),
        pool_hints: std::collections::HashMap::new(),
        refuted: Vec::new(),
        holds_none: false,
        last_resort: false,
    };
    let holders = sources.holders_from(&targets);
    let holder = holders
        .first()
        .ok_or_else(|| anyhow::anyhow!("the candidate is a holder"))?;
    let ended = tokio_util::sync::CancellationToken::new();
    let releaser = async {
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        let _ = release.send(());
    };
    let (lane, ()) = tokio::join!(sources.connect(holder, &ended), releaser);
    let lane = lane?;
    let seed = lane.ledger.committed();
    anyhow::ensure!(
        seed.amount == written.last_amount && seed.bytes == written.last_bytes,
        "the lane seeds from the queued write: {seed:?}"
    );
    drop(lane);
    drop(sources);
    fx.ep.close().await;
    Ok(())
}

/// A cap the run spent at a node this fetch never asks counts as spent at its
/// first open. An `Unfunded` refusal does not say whether the cap or the pool
/// ran out, and alone reads as the publisher's pool being empty.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_first_claim_counts_what_the_run_spent_at_other_nodes() -> anyhow::Result<()> {
    use std::sync::{Arc, Mutex};

    use alloy::primitives::U256;

    use crate::opened::fake_node::{Answer, FakeNode};
    use crate::{Cumulative, FundingNeeded, LaneHandle, LaneLedgers, PoolLedger};

    let mut fx = LaneFixture::delegated(1).await?;
    let node = FakeNode::spawn(
        Answer::Refuse {
            error: decdn_protocol::client::StreamError::Unfunded,
            rate: 5,
        },
        fx.stream_dom.clone(),
    )
    .await?;
    // The fetch knows this one node, and looks for no other.
    fx.discovery.pinned = Some(crate::session::PinnedNode {
        node_id: node.addr.id,
        addr: None,
    });
    let slot = fx.slot.clone().with_swap_wait(std::time::Duration::ZERO);
    let credential = slot.current();
    let cap = U256::from(credential.capability.capability.spending_cap);
    let mut spent = crate::source::ctx_with(0xB2, cap);
    spent.pool_id = slot.pool_id();
    spent.client_signer = Arc::clone(&credential.signer);
    let run = LaneLedgers::new();
    run.get_or_insert(
        decdn_incentive::LaneKey {
            pool_id: slot.pool_id(),
            signer: credential.signer.address(),
            provider: Address::repeat_byte(0xB2),
        },
        || LaneHandle {
            ledger: Arc::new(PoolLedger::new(Cumulative {
                bytes: U256::from(1u32),
                amount: cap,
            })),
            ctx: Arc::new(Mutex::new(spent)),
        },
    );
    let deps = fx.deps(0)?;
    let sources = super::LaneSources::new(
        &deps,
        &fx.discovery,
        &[],
        crate::lanes::LanePayer::Delegated(&slot),
        &fx.voucher_dom,
        None,
        Some(&run),
        None,
        &fx.recovery,
    );
    let hash = *blake3::hash(&served_blob()).as_bytes();
    let mut targets = discover_on(&sources, &fx, &[&node], hash, super::FirstLeg::Whole).await?;
    targets.pinned = true;
    let claim = sources
        .first_claim(
            hash,
            sources.holders_from(&targets),
            super::FirstLeg::Whole,
            &Arc::new(crate::PeerHealth::default()),
            &minute_stop(),
        )
        .await;
    let Err(err) = claim else {
        anyhow::bail!("a spent capability opened a stream");
    };
    anyhow::ensure!(
        err.downcast_ref::<FundingNeeded>()
            == Some(&FundingNeeded::NewCapability {
                pool: slot.pool_id(),
                cause: crate::CapabilityCause::CapSpent,
            }),
        "{err:#}"
    );
    drop(sources);
    fx.ep.close().await;
    Ok(())
}

/// A lane built on a run's shared context after a swap to the same key presents
/// the new capability: the registry's context holds the one the run started on.
#[tokio::test]
async fn a_lane_built_on_the_runs_context_presents_the_swapped_capability() -> anyhow::Result<()> {
    use std::sync::{Arc, Mutex};

    use crate::SourceProvider as _;
    use crate::{Cumulative, LaneHandle, LaneLedgers, PoolLedger};

    let fx = LaneFixture::delegated(1).await?;
    let provider = Address::repeat_byte(5);
    let held = fx.slot.current();
    let mut ctx = crate::source::ctx_with(5, alloy::primitives::U256::ZERO);
    ctx.pool_id = fx.slot.pool_id();
    ctx.client_signer = Arc::clone(&held.signer);
    ctx.capability = Some(held.capability.clone());
    let shared = Arc::new(Mutex::new(ctx));
    let run = LaneLedgers::new();
    run.get_or_insert(
        decdn_incentive::LaneKey {
            pool_id: fx.slot.pool_id(),
            signer: held.signer.address(),
            provider,
        },
        || LaneHandle {
            ledger: Arc::new(PoolLedger::new(Cumulative::default())),
            ctx: Arc::clone(&shared),
        },
    );
    let raised = decdn_incentive::Capability {
        spending_cap: 2_000,
        ..held.capability.capability.clone()
    }
    .sign(
        &*held.signer,
        &decdn_incentive::operator_registry_domain(1, Address::ZERO),
    )?;
    fx.slot.swap(Arc::clone(&held.signer), raised)?;

    let deps = fx.deps(0)?;
    let sources = super::LaneSources::new(
        &deps,
        &fx.discovery,
        &[],
        crate::lanes::LanePayer::Delegated(&fx.slot),
        &fx.voucher_dom,
        None,
        Some(&run),
        None,
        &fx.recovery,
    );
    let candidate = crate::discovery::NodeCandidate {
        node_id: iroh::SecretKey::from_bytes(&[5; 32]).public(),
        operator: provider,
        region_hint: None,
        multiaddrs: alloy::primitives::Bytes::new(),
    };
    let targets = crate::targets::ResolvedTargets {
        candidates: vec![candidate.clone()],
        standbys: Vec::new(),
        coverage_by_node: std::collections::HashMap::new(),
        samples: vec![(candidate.node_id, 10.0, 7, candidate.operator)],
        answers: Vec::new(),
        pinned: false,
        size_hint: None,
        late: crate::targets::LateSlot::default(),
        opened: crate::targets::OpenedSlot::default(),
        pool_hints: std::collections::HashMap::new(),
        refuted: Vec::new(),
        holds_none: false,
        last_resort: false,
    };
    let holders = sources.holders_from(&targets);
    let holder = holders
        .first()
        .ok_or_else(|| anyhow::anyhow!("the candidate is a holder"))?;
    let ended = tokio_util::sync::CancellationToken::new();
    let lane = sources.connect(holder, &ended).await?;
    anyhow::ensure!(Arc::ptr_eq(&lane.ctx, &shared), "the run's shared context");
    let cap = lane
        .ctx
        .lock()
        .map_err(|_| anyhow::anyhow!("poisoned"))?
        .capability
        .as_ref()
        .map(|signed| signed.capability.spending_cap);
    anyhow::ensure!(cap == Some(2_000), "the swapped capability, not {cap:?}");
    drop(lane);
    drop(sources);
    fx.ep.close().await;
    Ok(())
}

/// The namespace the origin tests fetch in.
const NAMESPACE: u64 = 7;

/// A fixture whose chain names an `OriginAssignment` that seats `origins` in
/// [`NAMESPACE`].
async fn seating(
    origins: &[&crate::opened::fake_node::FakeNode],
    fx: &mut LaneFixture,
) -> anyhow::Result<()> {
    fx.chain.governance.origin_assignment = Some(Address::repeat_byte(0x55));
    let rows = origins
        .iter()
        .map(|node| node.candidate())
        .collect::<anyhow::Result<Vec<_>>>()?;
    fx.chain
        .origins
        .keep(alloy::primitives::U256::from(NAMESPACE), rows)
        .await
}

/// An origin that answers joins as a last resort, and nothing about it is kept
/// for the peer store: the store's fast path would otherwise pick it before
/// any node on the next fetch.
#[tokio::test]
async fn an_origin_joins_last_and_stays_out_of_the_peer_store() -> anyhow::Result<()> {
    use crate::SourceProvider as _;
    let mut fx = LaneFixture::delegated(0).await?;
    let blob = served_blob();
    let hash = *blake3::hash(&blob).as_bytes();
    let node = crate::opened::fake_node::FakeNode::spawn(
        crate::opened::fake_node::Answer::Serve { blob, rate: 5 },
        fx.stream_dom.clone(),
    )
    .await?;
    seating(&[&node], &mut fx).await?;
    let mut deps = fx.deps(0)?;
    deps.namespace_id = alloy::primitives::U256::from(NAMESPACE).to_be_bytes();
    let sources = fx.sources(&deps);
    anyhow::ensure!(sources.has_origins());
    anyhow::ensure!(sources.origins_note().is_none(), "no round ran yet");
    let holders = sources.discover_origins(hash).await?;
    anyhow::ensure!(
        holders
            .iter()
            .map(|h| (h.provider, (h.role == crate::SourceRole::Origin)))
            .eq([(node.operator_address(), true)]),
        "{holders:?}"
    );
    anyhow::ensure!(
        sources.answers.lock().is_ok_and(|a| a.is_empty()),
        "no answer waits for the peer store"
    );
    sources.persist_watermarks().await;
    anyhow::ensure!(
        crate::PeerStore::open(&fx.site.data_dir)
            .load_all()
            .is_empty()
    );
    let said = sources.origins_note().map_or_default(|n| n.to_string());
    anyhow::ensure!(said.contains("1 origin(s) of namespace 7"), "{said}");
    drop(sources);
    fx.ep.close().await;
    Ok(())
}

/// An origin that answers after its round ended joins as a last resort too,
/// with no peer-store sample. One that lacks the blob does not join: it would
/// otherwise be a standby, which comes before every origin.
#[tokio::test]
async fn a_late_origin_joins_last() -> anyhow::Result<()> {
    use crate::SourceProvider as _;
    use futures_util::StreamExt as _;
    let fx = LaneFixture::delegated(0).await?;
    let deps = fx.deps(0)?;
    let sources = fx.sources(&deps);
    let round = crate::targets::ResolvedTargets {
        late: crate::targets::LateSlot::new(crate::targets::LateOpens {
            tail: Box::pin(futures_util::stream::iter(vec![
                (late_non_holder(7, 90.0), None),
                (late_holder(6, 100.0), None),
            ])),
            best_holder_rtt_ms: 200.0,
            warming: warming(false),
            last_resort: false,
        }),
        standbys: vec![crate::discovery::NodeCandidate {
            node_id: iroh::SecretKey::from_bytes(&[8; 32]).public(),
            operator: Address::repeat_byte(8),
            region_hint: None,
            multiaddrs: alloy::primitives::Bytes::new(),
        }],
        ..crate::targets::ResolvedTargets::none()
    }
    .into_last_resort();
    anyhow::ensure!(sources.holders_from(&round).is_empty());
    let joined: Vec<_> = sources
        .arrivals()
        .ok_or_else(|| anyhow::anyhow!("the late slot holds a round"))?
        .map(|h| {
            (
                h.provider,
                (h.role == crate::SourceRole::Origin),
                (h.role == crate::SourceRole::Standby),
            )
        })
        .collect()
        .await;
    anyhow::ensure!(
        joined == [(Address::repeat_byte(6), true, false)],
        "{joined:?}"
    );
    anyhow::ensure!(sources.answers.lock().is_ok_and(|a| a.is_empty()));
    drop(sources);
    fx.ep.close().await;
    Ok(())
}

/// The nodes' answers did not verify and no origin serves: the fault ends the
/// fetch. An origin that serves keeps it going.
#[tokio::test]
async fn a_held_config_fault_ends_only_a_fetch_no_origin_serves() -> anyhow::Result<()> {
    use crate::SourceProvider as _;
    use crate::opened::fake_node::{Answer, FakeNode};
    use crate::targets::{ResolveConfigFault, ResolvedTargets, holders_or_none};
    let blob = served_blob();
    let hash = *blake3::hash(&blob).as_bytes();
    let answers = [
        Answer::Refuse {
            error: decdn_protocol::client::StreamError::Declined,
            rate: 5,
        },
        Answer::Serve { blob, rate: 5 },
    ];
    for (answer, serves) in answers.into_iter().zip([false, true]) {
        let mut fx = LaneFixture::delegated(0).await?;
        let node = FakeNode::spawn(answer, fx.stream_dom.clone()).await?;
        seating(&[&node], &mut fx).await?;
        let mut deps = fx.deps(0)?;
        deps.namespace_id = alloy::primitives::U256::from(NAMESPACE).to_be_bytes();
        let sources = fx.sources(&deps);
        let fault = || -> anyhow::Result<ResolvedTargets> {
            Err(anyhow::Error::new(ResolveConfigFault(
                "bad registry".into(),
            )))
        };
        anyhow::ensure!(
            holders_or_none(fault(), false).is_err(),
            "with no origins to ask, the fault ends the command"
        );
        let start = holders_or_none(fault(), sources.has_origins())?;
        anyhow::ensure!(sources.holders_from(&start).is_empty());
        let asked = sources.discover_origins(hash).await?;
        anyhow::ensure!(asked.len() == usize::from(serves), "{asked:?}");
        let said = sources
            .origins_note()
            .map_or_default(|note| note.to_string());
        let answered = if serves {
            "1 hold the blob"
        } else {
            "1 declined the blob"
        };
        anyhow::ensure!(said.contains(answered), "{said}");
        let (now, deposit) = (tokio::time::Instant::now(), alloy::primitives::U256::ZERO);
        let mut set = crate::SourceSet::new(&sources, hash, std::sync::Arc::default(), Vec::new());
        set.discovery_done(fault().map(|_| Vec::new()), now, deposit);
        set.origins_done(Ok(asked));
        let faulted = set
            .exhausted(deposit, false)
            .is_some_and(|e| e.downcast_ref::<ResolveConfigFault>().is_some());
        anyhow::ensure!(faulted != serves, "serves {serves}");
        drop(set);
        drop(sources);
        fx.ep.close().await;
    }
    Ok(())
}

/// A fetch in namespace 0 or with a pinned node has no origins and says
/// nothing of them. One that names a namespace with no contract configured
/// says so.
#[tokio::test]
async fn a_fetch_with_no_origins_to_ask_says_why() -> anyhow::Result<()> {
    use crate::SourceProvider as _;
    let mut fx = LaneFixture::delegated(0).await?;
    let ns = alloy::primitives::U256::from(NAMESPACE).to_be_bytes();
    {
        let mut deps = fx.deps(0)?;
        deps.namespace_id = ns;
        let sources = fx.sources(&deps);
        anyhow::ensure!(!sources.has_origins());
        let said = sources.origins_note().map_or_default(|n| n.to_string());
        anyhow::ensure!(
            said.contains("no OriginAssignment address is set"),
            "{said}"
        );
    }
    seating(&[], &mut fx).await?;
    {
        let deps = fx.deps(0)?;
        let sources = fx.sources(&deps);
        anyhow::ensure!(!sources.has_origins() && sources.origins_note().is_none());
    }
    fx.discovery.pinned = Some(crate::session::PinnedNode {
        node_id: iroh::SecretKey::from_bytes(&[9; 32]).public(),
        addr: None,
    });
    let mut deps = fx.deps(0)?;
    deps.namespace_id = ns;
    let sources = fx.sources(&deps);
    anyhow::ensure!(!sources.has_origins() && sources.origins_note().is_none());
    drop(sources);
    fx.ep.close().await;
    Ok(())
}

/// An answer that joins nobody does not end the round: the answers after it
/// are still read.
#[tokio::test]
async fn an_unreachable_node_does_not_end_the_round() -> anyhow::Result<()> {
    use futures_util::StreamExt as _;

    use crate::SourceProvider as _;

    let fx = LaneFixture::delegated(0).await?;
    let deps = fx.deps(0)?;
    let sources = fx.sources(&deps);
    *sources.lock_late() = Some(crate::targets::LateOpens {
        tail: Box::pin(futures_util::stream::iter(vec![
            (crate::targets::OpenOutcome::Unreachable, None),
            (late_holder(7, 90.0), None),
        ])),
        best_holder_rtt_ms: 200.0,
        warming: warming(false),
        last_resort: false,
    });
    let mut arrivals = sources
        .arrivals()
        .ok_or_else(|| anyhow::anyhow!("a round"))?;
    let joined = arrivals.next().await.map(|holder| holder.provider);
    anyhow::ensure!(joined == Some(Address::repeat_byte(7)), "{joined:?}");
    drop(arrivals);
    drop(sources);
    fx.ep.close().await;
    Ok(())
}

/// A late standby and a late warming proxy are held to the quote of their
/// discovery answer, as a node that answered inside the round is.
#[tokio::test]
async fn a_late_non_holders_quote_is_its_ceiling() -> anyhow::Result<()> {
    use futures_util::StreamExt as _;

    use crate::SourceProvider as _;

    let fx = LaneFixture::delegated(0).await?;
    let deps = fx.deps(0)?;
    let sources = fx.sources(&deps);
    *sources.lock_late() = Some(crate::targets::LateOpens {
        tail: Box::pin(futures_util::stream::iter(vec![
            (late_non_holder(6, 100.0), None),
            (late_non_holder(7, 190.0), None),
        ])),
        best_holder_rtt_ms: 200.0,
        warming: warming(true),
        last_resort: false,
    });
    let joined: Vec<_> = sources
        .arrivals()
        .ok_or_else(|| anyhow::anyhow!("a round"))?
        .map(|holder| (holder.provider, (holder.role == crate::SourceRole::Standby)))
        .collect()
        .await;
    let (proxy, standby) = (Address::repeat_byte(6), Address::repeat_byte(7));
    anyhow::ensure!(joined == [(proxy, false), (standby, true)], "{joined:?}");
    for provider in [proxy, standby] {
        let quoted = sources.rate_ceiling(provider).first_quote();
        anyhow::ensure!(quoted == Some(1), "{provider}: {quoted:?}");
    }
    drop(sources);
    fx.ep.close().await;
    Ok(())
}

/// No node is known, and the one origin's answer does not verify. The fault is
/// the origin's, so the fetch keeps looking.
#[tokio::test]
async fn an_origins_bad_answer_is_no_config_fault() -> anyhow::Result<()> {
    use crate::SourceProvider as _;
    use crate::opened::fake_node::{Answer, FakeNode};
    let blob = served_blob();
    let hash = *blake3::hash(&blob).as_bytes();
    let mut fx = LaneFixture::delegated(0).await?;
    let node = FakeNode::spawn(Answer::Inconsistent { blob }, fx.stream_dom.clone()).await?;
    seating(&[&node], &mut fx).await?;
    let mut deps = fx.deps(0)?;
    deps.namespace_id = alloy::primitives::U256::from(NAMESPACE).to_be_bytes();
    let sources = fx.sources(&deps);
    let (now, deposit) = (tokio::time::Instant::now(), alloy::primitives::U256::ZERO);
    let mut set = crate::SourceSet::new(&sources, hash, std::sync::Arc::default(), Vec::new());
    set.discovery_done(Ok(Vec::new()), now, deposit);
    set.origins_done(sources.discover_origins(hash).await);
    let ended = set.exhausted(deposit, false);
    anyhow::ensure!(ended.is_none(), "{ended:?}");
    drop(set);
    drop(sources);
    fx.ep.close().await;
    Ok(())
}

/// Origins that could not be read were not asked, and the note says so. A read
/// that cannot succeed later counts as asked, so the fetch can end.
#[tokio::test]
async fn a_failed_origin_read_is_no_answer() -> anyhow::Result<()> {
    use crate::SourceProvider as _;
    for permanent in [false, true] {
        let mut fx = LaneFixture::delegated(0).await?;
        fx.chain.governance.origin_assignment = Some(Address::repeat_byte(0x55));
        fx.chain
            .origins
            .keep_failure(alloy::primitives::U256::from(NAMESPACE), permanent)
            .await;
        let mut deps = fx.deps(0)?;
        deps.namespace_id = alloy::primitives::U256::from(NAMESPACE).to_be_bytes();
        let sources = fx.sources(&deps);
        let asked = sources.discover_origins([7; 32]).await;
        anyhow::ensure!(
            asked.is_ok() == permanent,
            "permanent {permanent}: {asked:?}"
        );
        let said = sources
            .origins_note()
            .map_or_default(|note| note.to_string());
        anyhow::ensure!(said.contains("could not be read: rpc down"), "{said}");
        drop(sources);
        fx.ep.close().await;
    }
    Ok(())
}
