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

/// Under pressure a miss passes while a stalled stream exists, and the stream
/// that then takes a slot ends it. An unpressured node ends nothing, and
/// neither does `always-admit`.
#[tokio::test(start_paused = true)]
async fn a_pressured_node_trades_a_stalled_stream_for_a_new_one() {
    let c = LoadShedController::from_config(&cfg(LoadShedPolicyKind::ResourcePressure));
    let always = LoadShedController::from_config(&cfg(LoadShedPolicyKind::AlwaysAdmit));
    let mut stalled = c.acquire(client(1));
    let mut kept = always.acquire(client(1));
    let (stalled, kept) = (stalled.wait_on_client(), kept.wait_on_client());
    tokio::time::advance(crate::load_shed::STALL_GRACE).await;

    c.check(RequestClass::CacheMiss, client(2))
        .expect("below the high-water mark");
    c.relieve();
    assert!(c.state.has_stalled(), "an unpressured node ends nothing");
    always.relieve();
    assert!(always.state.has_stalled(), "always-admit ends nothing");

    let _busy = c.acquire(client(2));
    c.check(RequestClass::CacheMiss, client(3))
        .expect("a stalled stream can make room");
    assert!(c.pressure_active());
    assert!(c.state.has_stalled(), "the decision alone ends nothing");
    let _new = c.acquire(client(3));
    c.relieve();
    stalled.ended().await;
    assert_eq!(
        c.check(RequestClass::CacheMiss, client(4)).err(),
        Some(ShedReason::NodeAtCapacity),
        "no stalled stream is left to make room"
    );
    drop(kept);
}

/// The node judges its pressure when the newcomer takes its slot, not from the
/// newcomer's admission, which can be long past.
#[tokio::test(start_paused = true)]
async fn relief_follows_the_load_of_the_moment() {
    let c = LoadShedController::from_config(&ResolvedLoadShed {
        max_concurrent_serves_high: 4,
        max_concurrent_serves_low: 2,
        ..cfg(LoadShedPolicyKind::ResourcePressure)
    });
    let mut stalled = c.acquire(client(1));
    let wait = stalled.wait_on_client();
    let busy = [2, 3].map(|n| c.acquire(client(n)));
    c.check(RequestClass::CacheMiss, client(4))
        .expect("below the high-water mark");

    // The load drains after an admission that found the node pressured.
    let full = c.acquire(client(4));
    assert!(c.check(RequestClass::CacheHit, client(5)).is_ok());
    assert!(c.pressure_active());
    drop((busy, full));
    let newcomer = c.acquire(client(5));
    c.relieve();
    assert!(c.state.has_stalled(), "a drained node ends nothing");
    assert!(!c.pressure_active());

    // Streams admitted below the mark cross it as they take their slots.
    let _more = [6, 7].map(|n| c.acquire(client(n)));
    c.relieve();
    wait.ended().await;
    drop(newcomer);
}
