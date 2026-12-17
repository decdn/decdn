use super::*;
use crate::load_shed::RequestClass;
use alloy::primitives::B256;
use decdn_common::config::{LoadShedPolicyKind, ResolvedLoadShed};

fn cfg(kind: LoadShedPolicyKind) -> ResolvedLoadShed {
    ResolvedLoadShed {
        policy: kind,
        egress_budget_mbps: 0,
        max_concurrent_serves_high: 2,
        max_concurrent_serves_low: 1,
        per_client_serve_cap: 0,
    }
}
fn client(n: u8) -> B256 {
    B256::from([n; 32])
}

#[test]
fn resource_pressure_sheds_miss_when_node_full() {
    let c = LoadShedController::from_config(&cfg(LoadShedPolicyKind::ResourcePressure));
    assert_eq!(c.node_in_flight(), 0);
    // Hold two slots to reach the high-water mark of 2.
    let _s1 = c.acquire(client(1));
    let _s2 = c.acquire(client(1));
    // The gauge accessor reflects the two held slots.
    assert_eq!(c.node_in_flight(), 2);
    // A new miss is shed; a new hit is still admitted.
    assert_eq!(
        c.check(RequestClass::CacheMiss, client(2)).err(),
        Some(ShedReason::NodeAtCapacity)
    );
    assert!(c.check(RequestClass::CacheHit, client(2)).is_ok());
    assert!(c.pressure_active());
}

#[test]
fn always_admit_never_sheds() {
    let c = LoadShedController::from_config(&cfg(LoadShedPolicyKind::AlwaysAdmit));
    let mut held = Vec::new();
    for _ in 0..50 {
        c.check(RequestClass::CacheMiss, client(1))
            .expect("always admit");
        held.push(c.acquire(client(1)));
    }
    assert!(!c.pressure_active());
}

#[test]
fn reload_swaps_policy_live() {
    let c = LoadShedController::from_config(&cfg(LoadShedPolicyKind::ResourcePressure));
    c.reload(&cfg(LoadShedPolicyKind::AlwaysAdmit));
    let _held = [(); 3].map(|()| c.acquire(client(1)));
    c.check(RequestClass::CacheMiss, client(1))
        .expect("always-admit ignores the high-water mark");
}

#[test]
fn egress_meter_feeds_snapshot() {
    let c = LoadShedController::from_config(&ResolvedLoadShed {
        policy: LoadShedPolicyKind::ResourcePressure,
        egress_budget_mbps: 1, // 1 Mbps = 125_000 B/s ceiling
        max_concurrent_serves_high: 1_000,
        max_concurrent_serves_low: 900,
        per_client_serve_cap: 0,
    });
    c.record_egress(200_000);
    c.sample_egress(1); // instant 200_000 B/s > 125_000 ceiling
    assert_eq!(
        c.check(RequestClass::CacheHit, client(1)).err(),
        Some(ShedReason::EgressSaturated)
    );
}

#[test]
fn a_check_takes_no_slot_and_an_acquire_ignores_pressure() {
    let c = LoadShedController::from_config(&cfg(LoadShedPolicyKind::ResourcePressure));
    for _ in 0..10 {
        c.check(RequestClass::CacheMiss, client(1))
            .expect("checks alone never pressure the node");
    }
    assert_eq!(c.node_in_flight(), 0);

    let _s1 = c.acquire(client(1));
    let _s2 = c.acquire(client(1));
    assert_eq!(
        c.check(RequestClass::CacheMiss, client(2)).err(),
        Some(ShedReason::NodeAtCapacity)
    );
    let paid = c.acquire(client(2));
    assert_eq!(c.node_in_flight(), 3);
    drop(paid);
    assert_eq!(c.node_in_flight(), 2);
}
