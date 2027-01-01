use super::*;

fn nid(byte: u8) -> NodeId {
    NodeId::from_bytes([byte; 32])
}

#[test]
fn reads_the_shared_active_set() {
    let active = Arc::new(RwLock::new(HashSet::from([nid(1)])));
    let set =
        ChainParticipatingSet::from_parts(Arc::clone(&active), Arc::default(), Arc::default());
    assert!(set.is_active(&nid(1)));
    assert!(!set.is_active(&nid(2)), "an unknown node is inactive");
    assert_eq!(set.len(), 1);
    active.write().unwrap().insert(nid(2));
    assert!(set.is_active(&nid(2)));
    assert_eq!(set.active_nodes().len(), 2);
}

/// A `NodeId` is an operator's node only when that operator participates and
/// claims it. Another operator's claim, or a registration with no run, does not
/// make it one, though the first keeps the `NodeId` in the active set.
#[test]
fn an_operator_node_needs_its_own_participating_claim() {
    let op = Address::repeat_byte;
    let run = |active| Participation {
        active,
        ..Participation::default()
    };
    let set = ChainParticipatingSet::from_parts(
        Arc::new(RwLock::new(HashSet::from([nid(1)]))),
        Arc::new(RwLock::new(HashMap::from([
            (op(1), run(true)),
            (op(2), run(false)),
        ]))),
        Arc::new(RwLock::new(HashMap::from([
            (op(1), nid(1)),
            (op(2), nid(2)),
        ]))),
    );
    for (operator, node, expected, case) in [
        (1, 1, true, "a participating operator's claim"),
        (1, 2, false, "a participating operator on another NodeId"),
        (2, 2, false, "a registered operator with no run"),
        (3, 1, false, "an unknown address on a claimed NodeId"),
    ] {
        assert_eq!(
            set.is_operator_node(&op(operator), &nid(node)),
            expected,
            "{case}"
        );
    }
}
