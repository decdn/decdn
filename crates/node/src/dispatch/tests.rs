use std::net::{IpAddr, Ipv4Addr};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use super::{Closer, ConnectionLimiter, PREEMPT_GRACE, Permit, RejectReason};
use crate::metrics::Metrics;
use decdn_common::config::ResolvedSecurity;

/// A closer that records whether the limiter preempted its connection.
fn closer() -> (Arc<AtomicBool>, Closer) {
    let closed = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&closed);
    (closed, Arc::new(move || flag.store(true, Ordering::SeqCst)))
}

/// Admit a connection and return its permit with its preemption flag.
fn admit(limiter: &ConnectionLimiter) -> (Permit, Arc<AtomicBool>) {
    let (closed, close) = closer();
    let permit = limiter.admit(None, close).expect("admitted");
    (permit, closed)
}

fn preempted(closed: &AtomicBool) -> bool {
    closed.load(Ordering::SeqCst)
}

fn security(max: u32) -> ResolvedSecurity {
    ResolvedSecurity {
        max_concurrent_handlers: max,
        ..Default::default()
    }
}

fn ip(a: u8, b: u8, c: u8, d: u8) -> IpAddr {
    IpAddr::V4(Ipv4Addr::new(a, b, c, d))
}

/// Every inbound connection counts once by arrival path, rejected ones
/// included: a direct IP path or the relay.
#[test]
fn acquire_counts_inbound_connections_by_path() {
    let metrics = Arc::new(Metrics::new());
    let limiter = ConnectionLimiter::new(&security(1), Arc::clone(&metrics));
    let _held = limiter
        .acquire_inner(Some(ip(192, 0, 2, 1)))
        .expect("direct");
    limiter
        .acquire_inner(None)
        .expect_err("work pool rejects the relayed one");

    let text = metrics.encode().expect("encode");
    assert!(
        text.contains("decdn_inbound_connections_direct_total 1"),
        "{text}"
    );
    assert!(
        text.contains("decdn_inbound_connections_relayed_total 1"),
        "{text}"
    );
}

#[test]
fn acquire_global_full_rejects_when_semaphore_exhausted() {
    let metrics = Arc::new(Metrics::new());
    let limiter = ConnectionLimiter::new(&security(1), Arc::clone(&metrics));
    let permit = limiter
        .acquire_inner(Some(ip(127, 0, 0, 1)))
        .expect("first acquire");
    let err = limiter
        .acquire_inner(Some(ip(10, 0, 0, 1)))
        .expect_err("second acquire should be rejected");
    assert_eq!(err, RejectReason::GlobalFull);
    // After dropping the first permit the slot frees and a third acquire
    // succeeds — proves the OwnedSemaphorePermit drop releases the slot.
    drop(permit);
    let _p = limiter
        .acquire_inner(Some(ip(10, 0, 0, 2)))
        .expect("acquire after drop should succeed");
}

#[test]
fn permit_drop_decrements_in_flight_metric() {
    // Dropping a permit lowers the in-flight gauge and frees its slot in a
    // strictly-bounded work pool.
    let metrics = Arc::new(Metrics::new());
    let limiter = ConnectionLimiter::new(&security(2), Arc::clone(&metrics));
    let p1 = limiter.acquire_inner(Some(ip(10, 0, 0, 1))).unwrap();
    let p2 = limiter.acquire_inner(Some(ip(10, 0, 0, 2))).unwrap();
    assert_eq!(metrics.dispatch_in_flight_value(), 2);
    // Global is full. Drop one and re-acquire.
    drop(p1);
    assert_eq!(metrics.dispatch_in_flight_value(), 1);
    let _p3 = limiter
        .acquire_inner(Some(ip(10, 0, 0, 3)))
        .expect("slot should be free after dropping p1");
    drop(p2);
}

#[test]
fn connection_limiter_disabled_global_skips_semaphore() {
    // max_concurrent_handlers=0 disables both pools. Drop-test verifies
    // all permits live until the explicit drop at the end.
    let metrics = Arc::new(Metrics::new());
    let limiter = ConnectionLimiter::new(&security(0), Arc::clone(&metrics));
    let mut held = Vec::with_capacity(256);
    for i in 0..256 {
        let octet = u8::try_from(i % 200).unwrap_or(0);
        let p = limiter
            .acquire_inner(Some(ip(10, 0, 0, octet)))
            .expect("disabled cap must accept all acquires");
        held.push(p);
    }
    assert_eq!(held.len(), 256);
    drop(held);
}

// --- ConnectionLimiter::reload --------------------------------------------

#[tokio::test]
async fn connection_limiter_reload_grows_semaphore() {
    // Whole-Arc swap: a reload to cap=5 installs a fresh semaphore
    // with 5 permits. Already-held permits drain into the *previous*
    // semaphore on drop and don't count against the new cap. Five
    // fresh acquires must succeed; the sixth rejects.
    let metrics = Arc::new(Metrics::new());
    let limiter = ConnectionLimiter::new(&security(2), Arc::clone(&metrics));
    let _p1 = limiter.acquire_inner(Some(ip(10, 0, 0, 1))).unwrap();
    let _p2 = limiter.acquire_inner(Some(ip(10, 0, 0, 2))).unwrap();
    assert!(limiter.acquire_inner(Some(ip(10, 0, 0, 3))).is_err());

    limiter.reload(&security(5));

    let mut held = Vec::with_capacity(5);
    for i in 3..8u8 {
        held.push(
            limiter
                .acquire_inner(Some(ip(10, 0, 0, i)))
                .expect("under new cap=5"),
        );
    }
    assert!(
        limiter.acquire_inner(Some(ip(10, 0, 0, 99))).is_err(),
        "6th acquire against the new sem must reject at cap=5"
    );
}

#[tokio::test]
async fn connection_limiter_reload_shrinks_caps_new_acquires() {
    // Whole-Arc swap: a reload to a smaller cap installs a fresh
    // semaphore at that size. New acquires hit the new sem; the
    // (new+1)th rejects. Already-held permits hold the previous
    // semaphore alive until they drop — they don't count against
    // the new cap.
    let metrics = Arc::new(Metrics::new());
    let limiter = ConnectionLimiter::new(&security(4), Arc::clone(&metrics));
    let _p1 = limiter.acquire_inner(Some(ip(10, 0, 0, 1))).unwrap();
    let _p2 = limiter.acquire_inner(Some(ip(10, 0, 0, 2))).unwrap();

    limiter.reload(&security(3));

    // Three acquires must succeed against the new (cap=3) sem.
    let _p3 = limiter.acquire_inner(Some(ip(10, 0, 0, 3))).unwrap();
    let _p4 = limiter.acquire_inner(Some(ip(10, 0, 0, 4))).unwrap();
    let _p5 = limiter.acquire_inner(Some(ip(10, 0, 0, 5))).unwrap();
    assert!(
        limiter.acquire_inner(Some(ip(10, 0, 0, 6))).is_err(),
        "4th acquire against the new cap=3 sem must reject"
    );
}

#[tokio::test]
async fn connection_limiter_reload_disable_then_re_enable_caps_correctly() {
    // Start cap=4, disable (max_concurrent_handlers=0), acquire
    // freely (semaphore skipped), re-enable to cap=3 — fresh
    // semaphore with 3 permits installed; new acquires up to 3
    // succeed, 4th rejects.
    let metrics = Arc::new(Metrics::new());
    let limiter = ConnectionLimiter::new(&security(4), Arc::clone(&metrics));

    limiter.reload(&security(0));

    // While disabled, hold many permits — the acquire path skips the
    // semaphore entirely.
    let bulk: Vec<_> = (0..16u8)
        .map(|i| {
            limiter
                .acquire_inner(Some(ip(10, 0, 0, i)))
                .expect("disabled cap accepts all")
        })
        .collect();
    drop(bulk);

    limiter.reload(&security(3));

    let _p1 = limiter.acquire_inner(Some(ip(10, 0, 0, 1))).unwrap();
    let _p2 = limiter.acquire_inner(Some(ip(10, 0, 0, 2))).unwrap();
    let _p3 = limiter.acquire_inner(Some(ip(10, 0, 0, 3))).unwrap();
    assert!(
        limiter.acquire_inner(Some(ip(10, 0, 0, 4))).is_err(),
        "after re-enable to 3, 4th must reject"
    );
}

/// A global-cap rejection shows in the encoded scrape. Metrics must keep
/// flowing after a hot reload, which reuses the shared `Arc<Metrics>`.
#[tokio::test]
async fn rejection_counter_global_visible_in_scrape_after_reload() {
    let metrics = Arc::new(Metrics::new());
    let limiter = ConnectionLimiter::new(&security(u32::MAX), Arc::clone(&metrics));
    limiter.reload(&security(1));
    let _p = limiter.acquire_inner(Some(ip(10, 0, 0, 1))).unwrap();
    let _err = limiter
        .acquire_inner(Some(ip(10, 0, 0, 2)))
        .expect_err("work pool exhausted");
    let text = metrics.encode().unwrap();
    assert!(
        text.contains("decdn_dispatch_rejected_global_total 1"),
        "global reject must increment its counter; got:\n{text}"
    );
}

// --- Permit::park / Permit::wake (#2541) ----------------------------------

/// A parked connection gives back its work slot: at cap 1, a second
/// connection is admitted while the first waits idle.
#[test]
fn parked_connection_frees_its_work_slot() {
    let metrics = Arc::new(Metrics::new());
    let limiter = ConnectionLimiter::new(&security(1), Arc::clone(&metrics));
    let mut idle = limiter.acquire_inner(None).expect("first");
    idle.park(&limiter).expect("idle pool has room");
    assert!(idle.is_parked());
    assert_eq!(metrics.dispatch_in_flight_value(), 0);
    assert_eq!(metrics.dispatch_parked_value(), 1);

    let _work = limiter
        .acquire_inner(None)
        .expect("the parked connection holds no work slot");
    assert_eq!(metrics.dispatch_in_flight_value(), 1);
}

/// A refused park keeps the work permit, so the connection never holds
/// neither slot.
#[test]
fn park_refused_keeps_work_permit() {
    let metrics = Arc::new(Metrics::new());
    let limiter = ConnectionLimiter::new(&security(1), Arc::clone(&metrics));
    let mut first = limiter.acquire_inner(None).unwrap();
    first.park(&limiter).unwrap();
    let mut second = limiter.acquire_inner(None).unwrap();

    assert_eq!(second.park(&limiter), Err(RejectReason::IdleFull));
    assert!(!second.is_parked());
    assert_eq!(metrics.dispatch_in_flight_value(), 1);
    assert_eq!(metrics.dispatch_parked_value(), 1);
    assert!(
        limiter.acquire_inner(None).is_err(),
        "the refused parker still holds the only work slot"
    );
    let text = metrics.encode().unwrap();
    assert!(
        text.contains("decdn_dispatch_park_refused_total 1"),
        "{text}"
    );
}

/// A refused wake keeps the idle permit; once a work slot frees, the wake
/// succeeds and gives the idle slot back.
#[test]
fn wake_refused_keeps_idle_permit() {
    let metrics = Arc::new(Metrics::new());
    let limiter = ConnectionLimiter::new(&security(1), Arc::clone(&metrics));
    let mut parked = limiter.acquire_inner(None).unwrap();
    parked.park(&limiter).unwrap();
    let worker = limiter.acquire_inner(None).unwrap();

    assert_eq!(parked.wake(&limiter), Err(RejectReason::GlobalFull));
    assert!(parked.is_parked());
    assert_eq!(metrics.dispatch_parked_value(), 1);
    let text = metrics.encode().unwrap();
    assert!(
        text.contains("decdn_dispatch_wake_refused_total 1"),
        "{text}"
    );
    assert!(
        text.contains("decdn_dispatch_rejected_global_total 0"),
        "a refused wake is not a refused connection: {text}"
    );

    drop(worker);
    parked.wake(&limiter).expect("work slot free");
    assert!(!parked.is_parked());
    assert_eq!(metrics.dispatch_in_flight_value(), 1);
    assert_eq!(metrics.dispatch_parked_value(), 0);

    // The woken permit gave its idle slot back: it can park again.
    parked
        .park(&limiter)
        .expect("idle slot released by the wake");
}

/// Park and wake are no-ops in the state they ask for.
#[test]
fn park_and_wake_are_idempotent() {
    let metrics = Arc::new(Metrics::new());
    let limiter = ConnectionLimiter::new(&security(1), Arc::clone(&metrics));
    let mut p = limiter.acquire_inner(None).unwrap();
    p.wake(&limiter).expect("already working");
    p.park(&limiter).unwrap();
    p.park(&limiter).expect("already parked");
    assert_eq!(metrics.dispatch_parked_value(), 1);
    assert_eq!(metrics.dispatch_in_flight_value(), 0);
}

/// Dropping a parked permit lowers the parked gauge, not the in-flight one.
#[test]
fn drop_of_parked_permit_decrements_parked_gauge() {
    let metrics = Arc::new(Metrics::new());
    let limiter = ConnectionLimiter::new(&security(2), Arc::clone(&metrics));
    let working = limiter.acquire_inner(None).unwrap();
    let mut parked = limiter.acquire_inner(None).unwrap();
    parked.park(&limiter).unwrap();
    drop(parked);
    assert_eq!(metrics.dispatch_parked_value(), 0);
    assert_eq!(metrics.dispatch_in_flight_value(), 1);
    drop(working);
    assert_eq!(metrics.dispatch_in_flight_value(), 0);
}

/// A connection counts once by arrival path, however often it parks and
/// wakes.
#[test]
fn park_wake_do_not_count_inbound_connections() {
    let metrics = Arc::new(Metrics::new());
    let limiter = ConnectionLimiter::new(&security(2), Arc::clone(&metrics));
    let mut p = limiter.acquire_inner(None).unwrap();
    for _ in 0..3 {
        p.park(&limiter).unwrap();
        p.wake(&limiter).unwrap();
    }
    let text = metrics.encode().unwrap();
    assert!(
        text.contains("decdn_inbound_connections_relayed_total 1"),
        "{text}"
    );
}

/// With the cap disabled, park and wake always succeed and still move the
/// gauges.
#[test]
fn disabled_cap_parks_and_wakes_freely() {
    let metrics = Arc::new(Metrics::new());
    let limiter = ConnectionLimiter::new(&security(0), Arc::clone(&metrics));
    let mut held: Vec<_> = (0..16)
        .map(|_| limiter.acquire_inner(None).unwrap())
        .collect();
    for p in &mut held {
        p.park(&limiter).unwrap();
    }
    assert_eq!(metrics.dispatch_parked_value(), 16);
    for p in &mut held {
        p.wake(&limiter).unwrap();
    }
    assert_eq!(metrics.dispatch_in_flight_value(), 16);
    assert_eq!(metrics.dispatch_parked_value(), 0);
}

/// Live connections never exceed twice the cap: `cap` working and `cap`
/// parked. Past that, a new connection and a new park are both refused.
#[test]
fn live_connections_bounded_by_twice_cap() {
    let metrics = Arc::new(Metrics::new());
    let limiter = ConnectionLimiter::new(&security(2), Arc::clone(&metrics));
    let mut parked: Vec<_> = (0..2)
        .map(|_| limiter.acquire_inner(None).unwrap())
        .collect();
    for p in &mut parked {
        p.park(&limiter).unwrap();
    }
    let mut working: Vec<_> = (0..2)
        .map(|_| limiter.acquire_inner(None).unwrap())
        .collect();
    assert!(limiter.acquire_inner(None).is_err());
    for p in &mut working {
        assert_eq!(p.park(&limiter), Err(RejectReason::IdleFull));
    }
    assert_eq!(metrics.dispatch_in_flight_value(), 2);
    assert_eq!(metrics.dispatch_parked_value(), 2);
}

/// A reload that changes the cap swaps both pools. A permit parked before
/// the reload wakes into the new work pool, and its old idle slot releases
/// into the old pool.
#[test]
fn reload_with_a_new_cap_swaps_both_pools() {
    let metrics = Arc::new(Metrics::new());
    let limiter = ConnectionLimiter::new(&security(1), Arc::clone(&metrics));
    let mut parked = limiter.acquire_inner(None).unwrap();
    parked.park(&limiter).unwrap();

    limiter.reload(&security(2));

    // The new idle pool is empty: two fresh connections park even though
    // the old one still holds an old idle slot.
    let mut fresh: Vec<_> = (0..2)
        .map(|_| limiter.acquire_inner(None).unwrap())
        .collect();
    for p in &mut fresh {
        p.park(&limiter).expect("new idle pool");
    }
    parked
        .wake(&limiter)
        .expect("new work pool has a free slot");
    assert_eq!(metrics.dispatch_in_flight_value(), 1);
    assert_eq!(metrics.dispatch_parked_value(), 2);
    let _second = limiter.acquire_inner(None).expect("second new work slot");
    assert!(
        limiter.acquire_inner(None).is_err(),
        "the woken permit holds a new work slot"
    );
}

/// A reload that keeps the cap keeps the pools, so held slots keep counting:
/// a reload of another config section never lets live connections grow past
/// twice the cap.
#[test]
fn reload_with_the_same_cap_keeps_the_pools() {
    let metrics = Arc::new(Metrics::new());
    let limiter = ConnectionLimiter::new(&security(1), Arc::clone(&metrics));
    let mut parked = limiter.acquire_inner(None).unwrap();
    parked.park(&limiter).unwrap();
    let working = limiter.acquire_inner(None).unwrap();

    limiter.reload(&security(1));

    assert!(
        limiter.acquire_inner(None).is_err(),
        "the work slot held before the reload still counts"
    );
    let mut fresh = {
        drop(working);
        limiter.acquire_inner(None).unwrap()
    };
    assert_eq!(
        fresh.park(&limiter),
        Err(RejectReason::IdleFull),
        "the idle slot held before the reload still counts"
    );
}

// --- Preemption (#3206) ----------------------------------------------------

/// With the work pool full, a newcomer takes the slot of the oldest
/// unshielded connection past the grace and closes it; younger holders keep
/// theirs. The gauge moves with the slot, and the preempted permit's drop
/// lowers nothing.
#[tokio::test(start_paused = true)]
async fn full_pool_preempts_the_oldest_unshielded_holder() {
    let metrics = Arc::new(Metrics::new());
    let limiter = ConnectionLimiter::new(&security(2), Arc::clone(&metrics));
    let (mut oldest, oldest_closed) = admit(&limiter);
    tokio::time::advance(Duration::from_secs(1)).await;
    let (_younger, younger_closed) = admit(&limiter);
    tokio::time::advance(PREEMPT_GRACE).await;

    let (_newcomer, newcomer_closed) = admit(&limiter);
    assert!(preempted(&oldest_closed), "the oldest holder is closed");
    assert!(!preempted(&younger_closed), "only one slot is taken");
    assert!(!preempted(&newcomer_closed));
    assert_eq!(metrics.dispatch_in_flight_value(), 2);

    assert_eq!(oldest.park(&limiter), Err(RejectReason::Preempted));
    drop(oldest);
    assert_eq!(
        metrics.dispatch_in_flight_value(),
        2,
        "the preemption already lowered the preempted connection's gauge"
    );

    // The second preemption takes the next oldest, `younger`.
    let (_next, _) = admit(&limiter);
    assert!(preempted(&younger_closed));

    let text = metrics.encode().unwrap();
    assert!(text.contains("decdn_dispatch_preempted_total 2"), "{text}");
    assert!(
        text.contains("decdn_dispatch_rejected_global_total 0"),
        "a preemption is not a refusal: {text}"
    );
}

/// A holder inside the grace keeps its slot: the newcomer is refused
/// `global-full` until the holder ages past it.
#[tokio::test(start_paused = true)]
async fn holder_within_the_grace_is_not_preempted() {
    let metrics = Arc::new(Metrics::new());
    let limiter = ConnectionLimiter::new(&security(1), Arc::clone(&metrics));
    let (_holder, holder_closed) = admit(&limiter);
    tokio::time::advance(PREEMPT_GRACE.saturating_sub(Duration::from_millis(1))).await;

    let (_, close) = closer();
    assert_eq!(
        limiter.admit(None, close).map(drop),
        Err(RejectReason::GlobalFull)
    );
    assert!(!preempted(&holder_closed));

    tokio::time::advance(Duration::from_millis(1)).await;
    let (_newcomer, _) = admit(&limiter);
    assert!(
        preempted(&holder_closed),
        "past the grace the slot is taken"
    );
}

/// A shielded connection is never preempted, however old: the newcomer
/// takes the slot of an unshielded one, or is refused.
#[tokio::test(start_paused = true)]
async fn shielded_holder_is_never_preempted() {
    let metrics = Arc::new(Metrics::new());
    let limiter = ConnectionLimiter::new(&security(2), Arc::clone(&metrics));
    let (paid, paid_closed) = admit(&limiter);
    paid.shield().raise();
    let (_unpaid, unpaid_closed) = admit(&limiter);
    tokio::time::advance(PREEMPT_GRACE * 10).await;

    let (_newcomer, _) = admit(&limiter);
    assert!(
        preempted(&unpaid_closed),
        "the unpaid holder loses its slot"
    );
    assert!(!preempted(&paid_closed));

    // Left: the shielded holder and the newcomer, inside its grace.
    let (_, close) = closer();
    assert_eq!(
        limiter.admit(None, close).map(drop),
        Err(RejectReason::GlobalFull)
    );

    tokio::time::advance(PREEMPT_GRACE * 10).await;
    let (_, _) = admit(&limiter);
    assert!(
        !preempted(&paid_closed),
        "the shielded holder outlives every newcomer"
    );
}

/// A parked connection holds no work slot, so it is never preempted; when
/// it wakes into a full work pool it preempts like a newcomer.
#[tokio::test(start_paused = true)]
async fn wake_preempts_and_parked_holders_are_safe() {
    let metrics = Arc::new(Metrics::new());
    let limiter = ConnectionLimiter::new(&security(1), Arc::clone(&metrics));
    let (mut parked, parked_closed) = admit(&limiter);
    parked.park(&limiter).unwrap();
    let (_worker, worker_closed) = admit(&limiter);
    tokio::time::advance(PREEMPT_GRACE).await;

    parked
        .wake(&limiter)
        .expect("the wake preempts the unpaid worker");
    assert!(preempted(&worker_closed));
    assert!(!preempted(&parked_closed));
    assert_eq!(metrics.dispatch_in_flight_value(), 1);
    assert_eq!(metrics.dispatch_parked_value(), 0);
}

/// Only holders of the current pool generation can be preempted: a slot of
/// an older pool frees nothing in the new one.
#[tokio::test(start_paused = true)]
async fn holder_of_an_older_pool_is_not_preempted() {
    let metrics = Arc::new(Metrics::new());
    let limiter = ConnectionLimiter::new(&security(1), Arc::clone(&metrics));
    let (_old, old_closed) = admit(&limiter);
    limiter.reload(&security(2));
    let (_a, a_closed) = admit(&limiter);
    let (_b, _) = admit(&limiter);
    tokio::time::advance(PREEMPT_GRACE).await;

    let (_c, _) = admit(&limiter);
    assert!(!preempted(&old_closed));
    assert!(preempted(&a_closed), "the oldest holder of the new pool");
}

/// A holder that released its slot is gone from the list: a newcomer finds
/// the free slot and preempts no one.
#[tokio::test(start_paused = true)]
async fn released_holder_frees_its_slot_without_preemption() {
    let metrics = Arc::new(Metrics::new());
    let limiter = ConnectionLimiter::new(&security(2), Arc::clone(&metrics));
    let (gone, _) = admit(&limiter);
    let (_stays, stays_closed) = admit(&limiter);
    tokio::time::advance(PREEMPT_GRACE).await;
    drop(gone);

    let (_newcomer, _) = admit(&limiter);
    assert!(!preempted(&stays_closed));
    assert_eq!(metrics.dispatch_in_flight_value(), 2);
}

/// A paid connection keeps its slot while the node works on one of its
/// streams, and loses the shield once its last such stream has stalled.
#[tokio::test(start_paused = true)]
async fn a_stalled_paid_holder_is_preempted() {
    let metrics = Arc::new(Metrics::new());
    let limiter = ConnectionLimiter::new(&security(1), Arc::clone(&metrics));
    let (paid, paid_closed) = admit(&limiter);
    let shield = paid.shield();
    let (mut first, mut second) = (shield.earn(), shield.earn());
    tokio::time::advance(PREEMPT_GRACE * 10).await;

    let first_wait = first.wait_on_client(tokio::time::Instant::now() + PREEMPT_GRACE);
    tokio::time::advance(PREEMPT_GRACE * 10).await;
    assert!(shield.is_raised(), "the second stream is in service");

    let second_wait = second.wait_on_client(tokio::time::Instant::now() + PREEMPT_GRACE);
    tokio::time::advance(PREEMPT_GRACE.saturating_sub(Duration::from_millis(1))).await;
    let (_, close) = closer();
    assert_eq!(
        limiter.admit(None, close).map(drop),
        Err(RejectReason::GlobalFull),
        "the second stream is inside its grace"
    );
    tokio::time::advance(Duration::from_millis(1)).await;
    assert!(!shield.is_raised(), "every stream is stalled");

    drop(second_wait);
    assert!(shield.is_raised(), "a stream that moves again shields it");
    let second_wait = second.wait_on_client(tokio::time::Instant::now());
    let (_newcomer, _) = admit(&limiter);
    assert!(preempted(&paid_closed), "the stalled holder loses its slot");
    drop((first_wait, second_wait));
    assert!(first.is_preempted() && second.is_preempted());
}

/// The shield outlasts a paid stream by the waiting that the stream still had
/// paid for. The end of a stalled stream leaves no shield behind, however many
/// of them end.
#[tokio::test(start_paused = true)]
async fn the_shield_lasts_for_the_waits_a_stream_paid_for() {
    let shield = super::Shield::default();
    assert!(!shield.is_raised(), "an unpaid connection has none");
    let mut stream = shield.earn();
    drop(stream.wait_on_client(tokio::time::Instant::now() + PREEMPT_GRACE));
    drop(stream);
    tokio::time::advance(PREEMPT_GRACE.saturating_sub(Duration::from_millis(1))).await;
    assert!(shield.is_raised());
    tokio::time::advance(Duration::from_millis(1)).await;
    assert!(!shield.is_raised());

    for _ in 0..3 {
        let mut stalled = shield.earn();
        let wait = stalled.wait_on_client(tokio::time::Instant::now());
        assert!(!shield.is_raised(), "a stalled stream shields nothing");
        drop(wait);
        drop(stalled);
        assert!(!shield.is_raised(), "nor does its end");
    }

    // A stream with no time left does not cut a sibling's short.
    let (mut paid, mut spent) = (shield.earn(), shield.earn());
    let waits = (
        paid.wait_on_client(tokio::time::Instant::now() + PREEMPT_GRACE),
        spent.wait_on_client(tokio::time::Instant::now()),
    );
    assert!(shield.is_raised());
    tokio::time::advance(PREEMPT_GRACE).await;
    assert!(!shield.is_raised());
    drop(waits);

    shield.raise();
    tokio::time::advance(PREEMPT_GRACE * 10).await;
    assert!(shield.is_raised(), "a free connection keeps it for good");
}

/// A paid connection is unshielded for a moment between two streams. However old
/// it is, it goes after an unpaid connection that has outstayed the grace, so a
/// flood of unpaid connections does not push it out.
#[tokio::test(start_paused = true)]
async fn a_lapsed_paid_holder_goes_after_an_unpaid_one() {
    let metrics = Arc::new(Metrics::new());
    let limiter = ConnectionLimiter::new(&security(2), Arc::clone(&metrics));
    let (paid, paid_closed) = admit(&limiter);
    let stream = paid.shield().earn();
    tokio::time::advance(PREEMPT_GRACE * 10).await;
    let (_unpaid, unpaid_closed) = admit(&limiter);
    tokio::time::advance(PREEMPT_GRACE + Duration::from_millis(1)).await;
    drop(stream);
    assert!(!paid.shield().is_raised());

    let (_first, _) = admit(&limiter);
    assert!(preempted(&unpaid_closed), "the unpaid holder goes first");
    assert!(!preempted(&paid_closed));
    let (_second, _) = admit(&limiter);
    assert!(preempted(&paid_closed), "then the lapsed one");
}
