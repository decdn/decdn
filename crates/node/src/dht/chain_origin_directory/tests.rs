use std::collections::HashMap;
use std::sync::RwLock;

use super::*;
use crate::dht::seated_origins::SeatedOriginSet;

fn nid(b: u8) -> NodeId {
    NodeId::from_bytes([b; 32])
}
fn addr(b: u8) -> Address {
    Address::from([b; 20])
}
fn ns(n: u64) -> U256 {
    U256::from(n)
}

fn directory(
    seated: Arc<SeatedOriginSet>,
    operator_to_node: Arc<RwLock<HashMap<Address, NodeId>>>,
) -> ChainOriginDirectory {
    ChainOriginDirectory::new(seated, RegisteredOperators::new(operator_to_node))
}

fn bindings(pairs: &[(u8, u8)]) -> Arc<RwLock<HashMap<Address, NodeId>>> {
    Arc::new(RwLock::new(
        pairs.iter().map(|&(a, n)| (addr(a), nid(n))).collect(),
    ))
}

#[tokio::test]
async fn resolves_the_seated_operators_of_a_namespace() {
    let seated = Arc::new(SeatedOriginSet::from_seats([
        (ns(7), addr(0xA)),
        (ns(7), addr(0xB)),
        (ns(8), addr(0xC)),
    ]));
    let dir = directory(seated, bindings(&[(0xA, 0xA), (0xB, 0xB), (0xC, 0xC)]));
    assert_eq!(dir.lookup_origins(ns(7)).await, vec![nid(0xA), nid(0xB)]);
    assert_eq!(dir.lookup_origins(ns(8)).await, vec![nid(0xC)]);
}

#[tokio::test]
async fn unseated_namespace_resolves_no_origins() {
    let seated = Arc::new(SeatedOriginSet::from_seats([(ns(7), addr(0xA))]));
    let dir = directory(seated, bindings(&[(0xA, 0xA)]));
    assert!(dir.lookup_origins(ns(9)).await.is_empty());
    assert!(dir.lookup_origins(ns(0)).await.is_empty());
}

#[tokio::test]
async fn seat_changes_take_effect_on_the_next_lookup() {
    let seated = Arc::new(SeatedOriginSet::new());
    let dir = directory(Arc::clone(&seated), bindings(&[(0xA, 0xA)]));
    assert!(dir.lookup_origins(ns(7)).await.is_empty());
    seated.replace([(ns(7), addr(0xA))]);
    assert_eq!(dir.lookup_origins(ns(7)).await, vec![nid(0xA)]);
    seated.replace([]);
    assert!(dir.lookup_origins(ns(7)).await.is_empty());
}

/// Registration is read live: an operator that leaves the registry drops out
/// of the next lookup.
#[tokio::test]
async fn registration_is_applied_live() {
    let seated = Arc::new(SeatedOriginSet::from_seats([
        (ns(7), addr(0xA)),
        (ns(7), addr(0xB)),
    ]));
    let registry = bindings(&[(0xA, 0xA), (0xB, 0xB)]);
    let dir = directory(seated, Arc::clone(&registry));
    assert_eq!(dir.lookup_origins(ns(7)).await, vec![nid(0xA), nid(0xB)]);
    registry.write().unwrap().remove(&addr(0xB));
    assert_eq!(dir.lookup_origins(ns(7)).await, vec![nid(0xA)]);
}

/// An origin registers with no deposit and never participates, so a
/// registered seated operator resolves whatever the participating set says;
/// an operator with no reverse binding does not.
#[tokio::test]
async fn registered_origins_resolve_and_unbound_operators_are_filtered() {
    // B is registered but does not participate; C has no reverse binding.
    let seated = Arc::new(SeatedOriginSet::from_seats([
        (ns(7), addr(0xA)),
        (ns(7), addr(0xB)),
        (ns(7), addr(0xC)),
    ]));
    let dir = directory(seated, bindings(&[(0xA, 0xA), (0xB, 0xB)]));
    assert_eq!(dir.lookup_origins(ns(7)).await, vec![nid(0xA), nid(0xB)]);
}
