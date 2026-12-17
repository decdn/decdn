use super::*;

fn nid(byte: u8) -> NodeId {
    NodeId::from_bytes([byte; 32])
}

#[test]
fn reads_the_shared_active_set() {
    let active = Arc::new(RwLock::new(HashSet::from([nid(1)])));
    let set = ChainParticipatingSet::from_parts(Arc::clone(&active));
    assert!(set.is_active(&nid(1)));
    assert!(!set.is_active(&nid(2)), "an unknown node is inactive");
    assert_eq!(set.len(), 1);
    active.write().unwrap().insert(nid(2));
    assert!(set.is_active(&nid(2)));
    assert_eq!(set.active_nodes().len(), 2);
}
