use std::sync::atomic::{AtomicU32, Ordering};

use alloy::primitives::{Address, B256, Bytes, U256};
use alloy::providers::ProviderBuilder;
use alloy::providers::mock::Asserter;
use alloy::sol_types::SolCall as _;
use decdn_incentive::operator_registry::OperatorRegistry;
use decdn_incentive::origin_assignment::OriginAssignment;

use super::{ORIGINS_KEPT, ORIGINS_TTL, OriginLookup, read_origins, wanted};
use crate::discovery::NodeCandidate;
use crate::session::GovernanceChain;

fn origin(seed: u8) -> NodeCandidate {
    NodeCandidate {
        node_id: iroh::SecretKey::from_bytes(&[seed; 32]).public(),
        operator: Address::repeat_byte(seed),
        region_hint: None,
        multiaddrs: Bytes::new(),
    }
}

/// What [`read_origins`] makes of a chain that seats `seats` and answers the
/// registry read with `rows`, and how many answers it left unread.
async fn read_with(
    seats: Vec<Address>,
    rows: Vec<OperatorRegistry::NodeInfo>,
) -> (anyhow::Result<Vec<NodeCandidate>>, usize) {
    let asserter = Asserter::new();
    asserter.push_success(&Bytes::from(
        OriginAssignment::getOriginsCall::abi_encode_returns(&seats),
    ));
    let bound = vec![0u64; rows.len()];
    asserter.push_success(&Bytes::from(
        OperatorRegistry::getNodesByAddressCall::abi_encode_returns_tuple(&(rows, bound)),
    ));
    let provider = ProviderBuilder::new().connect_mocked_client(asserter.clone());
    let governance = GovernanceChain {
        rpc_url: "http://unused".to_owned(),
        chain_id: 1,
        operator_registry: Address::repeat_byte(0x44),
        origin_assignment: None,
    };
    let read = read_origins(
        &provider,
        &governance,
        Address::repeat_byte(0x55),
        U256::from(7),
    )
    .await
    .map_err(|fault| fault.err);
    (read, asserter.read_q().len())
}

/// `origin(seed)`'s registry row.
fn row(seed: u8, registered: bool) -> OperatorRegistry::NodeInfo {
    let node = origin(seed);
    OperatorRegistry::NodeInfo {
        nodeId: B256::from(*node.node_id.as_bytes()),
        ethAddress: node.operator,
        active: registered,
        multiaddrs: node.multiaddrs,
        regionHint: String::new(),
    }
}

/// One registry call reads every seat. A seat with no registered node is left
/// out, and a namespace with no seat asks the registry nothing.
#[tokio::test]
async fn the_registered_seats_are_read_in_one_call() {
    let seats: Vec<_> = (1..=3).map(|seed| origin(seed).operator).collect();
    let rows = vec![row(1, true), row(2, false), row(3, true)];
    let (read, unread) = read_with(seats, rows).await;
    assert_eq!(read.unwrap(), vec![origin(1), origin(3)]);
    assert_eq!(unread, 0);

    let (read, unread) = read_with(Vec::new(), Vec::new()).await;
    assert!(read.unwrap().is_empty());
    assert_eq!(unread, 1, "the registry is not asked");
}

/// An answer with another number of rows than seats is an error, not a
/// namespace with fewer origins.
#[tokio::test]
async fn a_short_registry_answer_is_an_error() {
    let seats = vec![origin(1).operator, origin(2).operator];
    let (read, _) = read_with(seats, vec![row(1, true)]).await;
    let err = read.unwrap_err();
    assert!(err.to_string().contains("1 rows for 2 operators"), "{err}");
}

/// Namespace 0 has no origins, and a pinned node is the user's only choice.
#[test]
fn a_fetch_with_no_namespace_or_a_pinned_node_wants_no_origins() {
    let namespace = U256::from(7).to_be_bytes();
    assert!(wanted(namespace, false));
    assert!(!wanted(namespace, true));
    assert!(!wanted(decdn_protocol::client::NO_NAMESPACE, false));
}

/// One read serves every fetch of a namespace until it is too old. Another
/// namespace has its own.
#[tokio::test(start_paused = true)]
async fn origins_are_read_once_until_they_expire() {
    let lookup = OriginLookup::default();
    let reads = AtomicU32::new(0);
    let read = || async {
        reads.fetch_add(1, Ordering::Relaxed);
        Ok(vec![origin(1)])
    };
    // A clone shares the kept rows, as the clones of a `ChainConfig` do.
    let clone = lookup.clone();
    assert_eq!(lookup.get(U256::from(7), read).await.unwrap().len(), 1);
    assert_eq!(clone.get(U256::from(7), read).await.unwrap().len(), 1);
    assert_eq!(reads.load(Ordering::Relaxed), 1);
    lookup.get(U256::from(8), read).await.unwrap();
    assert_eq!(reads.load(Ordering::Relaxed), 2);
    tokio::time::advance(ORIGINS_TTL).await;
    lookup.get(U256::from(7), read).await.unwrap();
    assert_eq!(reads.load(Ordering::Relaxed), 3);
}

/// A failed read is not kept: the next fetch reads again.
#[tokio::test]
async fn a_failed_read_is_not_kept() {
    let lookup = OriginLookup::default();
    let failed = lookup
        .get(U256::from(7), || async { anyhow::bail!("rpc down") })
        .await;
    assert!(failed.is_err());
    let read = lookup
        .get(U256::from(7), || async { Ok(vec![origin(1)]) })
        .await;
    assert_eq!(read.unwrap().len(), 1);
}

/// A caller that names many namespaces cannot grow the lookup without bound.
#[tokio::test]
async fn the_lookup_is_bounded() {
    let lookup = OriginLookup::default();
    for ns in 0..=ORIGINS_KEPT * 2 {
        lookup
            .get(U256::from(ns), || async { Ok(Vec::new()) })
            .await
            .unwrap();
        assert!(lookup.0.lock().unwrap().len() <= ORIGINS_KEPT);
    }
}
