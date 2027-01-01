use super::*;
use crate::dht::participating_set::AllParticipating;

fn h(b: u8) -> ContentHash {
    ContentHash::from_bytes([b; 32])
}

fn nid(b: u8) -> NodeId {
    NodeId::from_bytes([b; 32])
}

/// A routing table holding `peers`, behind the lock `plan_cycle` takes.
fn table_of(peers: &[u8]) -> Mutex<RoutingTable> {
    let mut table = RoutingTable::new(nid(0x01));
    for &b in peers {
        table.insert(nid(b));
    }
    Mutex::new(table)
}

fn micros(d: Duration) -> u64 {
    u64::try_from(d.as_micros()).unwrap()
}

#[test]
fn a_planned_cycle_groups_every_hash_under_each_of_its_closest_peers() {
    // A table with fewer than REPUBLISH_FANOUT (23) peers means every
    // peer is within the K+3 closest set of every hash, so each peer's
    // set must carry every drained hash exactly once — the grouping the
    // tick path hands to `Publisher::publish`.
    let routing = table_of(&[0x10, 0x20, 0x30]);
    let s = RepublishScheduler::new();
    let now: u64 = 1_000_000_000;
    place(&s, h(0xA0), now);
    place(&s, h(0xB0), now + 1);
    let (drained, budget) = plan_cycle(&s, &routing, &AllParticipating, now, &mut None);
    assert_eq!(drained, vec![h(0xA0), h(0xB0)]);
    let groups = budget.into_groups(&drained.iter().copied().collect());
    assert_eq!(
        groups.len(),
        3,
        "all three peers are closest to both hashes"
    );
    for b in [0x10, 0x20, 0x30] {
        assert_eq!(
            groups.get(&nid(b)),
            Some(&drained),
            "peer {b:#x} must receive every drained hash once"
        );
    }
}

#[test]
fn a_planned_cycle_on_an_empty_table_groups_nothing() {
    // No routing-table peers (e.g. boot before bootstrap): the due record
    // drains, nothing is pulled forward, and there is no batch to send.
    let routing = table_of(&[]);
    let s = RepublishScheduler::new();
    let now: u64 = 1_000_000_000;
    place(&s, h(0xA0), now);
    place(&s, h(0xB0), now + 1);
    let (drained, budget) = plan_cycle(&s, &routing, &AllParticipating, now, &mut None);
    assert_eq!(drained, vec![h(0xA0)]);
    assert!(
        budget
            .into_groups(&drained.into_iter().collect())
            .is_empty()
    );
}

#[test]
fn a_planned_cycle_reaches_exactly_the_lookahead_window() {
    let routing = table_of(&[0x10]);
    let s = RepublishScheduler::new();
    let now: u64 = 1_000_000_000;
    let window = micros(REPUBLISH_LOOKAHEAD);
    place(&s, h(1), now);
    place(&s, h(2), now + window - 1);
    place(&s, h(3), now + window + 1);
    let (drained, _) = plan_cycle(&s, &routing, &AllParticipating, now, &mut None);
    assert_eq!(drained, vec![h(1), h(2)]);
    assert_eq!(s.len(), 1, "the record past the window stays scheduled");
}

#[test]
fn a_planned_cycle_waits_out_the_spacing_after_another_cycle() {
    // The cap bounds one cycle, not two a second apart: a batch right behind
    // one that emptied a receiver's bucket would have its tail refused.
    let routing = table_of(&[0x10]);
    let s = RepublishScheduler::new();
    let t0: u64 = 1_000_000_000;
    let second = 1_000_000;
    let mut last = None;
    let cycle =
        |at: u64, last: &mut Option<u64>| plan_cycle(&s, &routing, &AllParticipating, at, last).0;
    assert!(cycle(t0, &mut last).is_empty());
    assert_eq!(last, None, "an empty cycle holds back no later one");

    place(&s, h(1), t0);
    place(&s, h(2), t0 + second);
    assert_eq!(cycle(t0 + second, &mut last), vec![h(1), h(2)]);
    assert_eq!(last, Some(t0 + second));

    place(&s, h(3), t0);
    assert!(
        cycle(t0 + 2 * second, &mut last).is_empty(),
        "1 s after a cycle, an overdue record waits"
    );
    assert_eq!(
        last,
        Some(t0 + second),
        "a held-back tick does not move the mark"
    );
    assert_eq!(
        cycle(t0 + 3 * second - 20_000, &mut last),
        vec![h(3)],
        "a tick 20 ms short of 2 s runs the cycle"
    );
}

#[test]
fn a_clock_that_steps_back_does_not_hold_the_next_cycle() {
    let routing = table_of(&[0x10]);
    let s = RepublishScheduler::new();
    let now: u64 = 1_000_000_000;
    place(&s, h(1), now);
    // The previous cycle ran before the wall clock stepped back an hour.
    let mut last = Some(now + 3_600_000_000);
    assert_eq!(
        plan_cycle(&s, &routing, &AllParticipating, now, &mut last).0,
        vec![h(1)]
    );
    assert_eq!(last, Some(now), "the spacing counts from the new clock");
}

#[test]
fn a_due_set_of_only_tombstones_does_not_unlock_the_lookahead() {
    let s = RepublishScheduler::new();
    let now: u64 = 1_000_000_000;
    place(&s, h(1), now);
    s.unschedule(&h(1));
    place(&s, h(2), now + 1);
    assert!(s.drain_cycle(now, now + 10, |_, _| true).is_empty());
    assert_eq!(s.len(), 1);
}

#[test]
fn a_full_cycle_fits_the_default_per_peer_limit() {
    // On the ADR 022 defaults, a full batch fits the burst a receiver grants
    // one publisher, and the refill between two cycles covers the next one.
    let limit = crate::dht::rate_limit::DhtRateLimitConfig::default();
    assert!(RECEIVER_CYCLE_CAP < usize::try_from(limit.per_peer_burst).unwrap());
    let gap = CYCLE_MIN_SPACING.saturating_sub(CYCLE_SPACING_TOLERANCE);
    let cap = f64::from(u32::try_from(RECEIVER_CYCLE_CAP).unwrap());
    assert!(limit.per_peer_rate_per_sec * gap.as_secs_f64() >= cap);
}

/// A hash put first drains before every overdue record, whatever its hash
/// order, and goes back to a normal due time afterwards.
#[test]
fn schedule_first_drains_ahead_of_an_overdue_record() {
    let s = RepublishScheduler::new();
    let now = now_us();
    place(&s, h(1), now - 3_600_000_000);
    s.schedule_steady(h(9));
    s.schedule_first(h(9));
    assert_eq!(s.len(), 2, "the first slot supersedes the steady due time");
    assert_eq!(s.drain_due(now), vec![h(9), h(1)]);
    assert!(s.is_empty());
}

/// A ranged fill names its hash once per completed block. The hash holds one
/// entry until a cycle takes it.
#[test]
fn schedule_first_of_a_waiting_hash_adds_no_entry() {
    let s = RepublishScheduler::new();
    s.schedule_first(h(1));
    s.schedule_first(h(1));
    assert_eq!(s.queue.lock().unwrap().new.len(), 1);
    assert_eq!(s.drain_due(now_us()), vec![h(1)]);
    s.schedule_first(h(1));
    assert_eq!(s.drain_due(now_us()), vec![h(1)], "a later event counts");
}

/// The due time `hash` has now.
fn due_of(s: &RepublishScheduler, hash: ContentHash) -> Option<u64> {
    s.scheduled.lock().unwrap().get(&hash).copied()
}

/// While refreshes are overdue, new hashes take half of a receiver's cycle and
/// the refreshes the rest, so a steady stream of new hashes starves neither.
#[test]
fn new_hashes_and_overdue_records_share_a_cycle() {
    let routing = table_of(&[0x10]);
    let s = RepublishScheduler::new();
    let now = now_us();
    let new: Vec<_> = (0u8..40).rev().map(h).collect();
    let overdue: Vec<_> = (100u8..140).map(h).collect();
    for hash in &new {
        s.schedule_first(*hash);
    }
    for (i, hash) in (0u64..).zip(&overdue) {
        place(&s, *hash, now - 1_000 + i);
    }
    let mut last = None;
    let mut at = now;
    let mut cycle = || {
        let drained = plan_cycle(&s, &routing, &AllParticipating, at, &mut last).0;
        at += micros(CYCLE_MIN_SPACING);
        drained
    };
    assert_eq!(
        cycle(),
        [&new[..NEW_HASH_SHARE], &overdue[..16]].concat(),
        "each kind in its own order, new hashes as they arrived"
    );
    assert_eq!(cycle(), [&new[16..32], &overdue[16..32]].concat());
    assert_eq!(cycle(), [&new[32..], &overdue[32..]].concat());
}

/// With no refresh overdue, new hashes fill the whole cycle, and they come
/// before the look-ahead.
#[test]
fn new_hashes_take_the_room_overdue_records_leave() {
    let routing = table_of(&[0x10]);
    let s = RepublishScheduler::new();
    let now = now_us();
    for b in 0u8..40 {
        s.schedule_first(h(b));
    }
    place(&s, h(100), now);
    place(&s, h(101), now + 1);
    let (drained, _) = plan_cycle(&s, &routing, &AllParticipating, now, &mut None);
    let want: Vec<_> = (0u8..16)
        .chain(std::iter::once(100))
        .chain(16..31)
        .map(h)
        .collect();
    assert_eq!(drained, want);
    assert_eq!(due_of(&s, h(101)), Some(now + 1), "not pulled forward");
}

/// The lag is the wait of the record that waits longest, new or overdue.
#[test]
fn the_lag_is_the_longest_wait() {
    let s = RepublishScheduler::new();
    let now = now_us();
    assert_eq!(s.lag(now), Duration::ZERO, "an empty schedule");
    place(&s, h(1), now + 5_000_000);
    assert_eq!(s.lag(now), Duration::ZERO, "nothing is due");
    place(&s, h(2), now - 7_000_000);
    assert_eq!(s.lag(now), Duration::from_secs(7));
    s.queue
        .lock()
        .unwrap()
        .new
        .push_back((h(3), now - 9_000_000));
    assert_eq!(s.lag(now), Duration::from_secs(7), "h(3) is a tombstone");
    s.scheduled.lock().unwrap().insert(h(3), NEW_DUE_US);
    s.queue
        .lock()
        .unwrap()
        .new
        .push_back((h(3), now - 9_000_000));
    assert_eq!(s.lag(now), Duration::from_secs(9));
    assert_eq!(s.drain_due(now), vec![h(3), h(2)]);
    assert_eq!(s.lag(now), Duration::ZERO);
}

/// The value of the unlabeled metric `name` in the scrape text.
fn metric(metrics: &crate::metrics::Metrics, name: &str) -> String {
    let text = metrics.encode().unwrap();
    text.lines()
        .find_map(|line| line.strip_prefix(name)?.strip_prefix(' '))
        .unwrap_or_else(|| panic!("{name} is not exported"))
        .to_owned()
}

/// The metric carries the lag in seconds.
#[test]
fn the_reported_lag_reaches_the_metric() {
    let metrics = crate::metrics::Metrics::new();
    report_lag(Duration::from_millis(42_900), 1, &metrics);
    assert_eq!(metric(&metrics, "decdn_dht_republish_lag_seconds"), "42");
}

/// Each refusal in a row doubles the wait, and after [`MAX_RETRIES`] retries a
/// hash keeps its ordinary due time. An accepted record starts over.
#[test]
fn a_refused_hash_backs_off_and_then_waits_for_its_republish() {
    let s = RepublishScheduler::new();
    let far = now_us() + 100 * micros(STEADY_STATE_MAX);
    let retry = || {
        place(&s, h(1), far);
        let before = now_us();
        s.schedule_retry(h(1));
        due_of(&s, h(1)).unwrap() - before
    };
    let slack = 1_000_000;
    let check_backoff = || {
        for n in 0..MAX_RETRIES {
            let base = micros(RETRY_BASE) << n;
            let wait = retry();
            assert!(
                (base..=2 * base + slack).contains(&wait),
                "retry {n}: {wait}"
            );
        }
    };
    check_backoff();
    place(&s, h(1), far);
    s.schedule_retry(h(1));
    assert_eq!(due_of(&s, h(1)), Some(far), "the retries are used up");
    s.mark_announced(h(1));
    check_backoff();
    s.unschedule(&h(1));
    check_backoff();
}

/// A retry only brings a hash forward: one that left the schedule stays out,
/// and one that a cache event put first stays first.
#[test]
fn a_retry_neither_revives_nor_delays_a_hash() {
    let s = RepublishScheduler::new();
    s.schedule_retry(h(1));
    assert!(s.is_empty());
    s.schedule_first(h(2));
    s.schedule_retry(h(2));
    assert_eq!(due_of(&s, h(2)), Some(NEW_DUE_US));
    assert_eq!(s.drain_due(now_us()), vec![h(2)]);
}

/// Cycles that become ready together leave one at a time.
#[tokio::test(start_paused = true)]
async fn the_send_gate_spaces_cycles_that_are_ready_together() {
    let gate = SendGate::default();
    let start = Instant::now();
    let pass = || async {
        gate.pass().await;
        start.elapsed()
    };
    let (a, b, c) = tokio::join!(pass(), pass(), pass());
    let spacing = CYCLE_MIN_SPACING.saturating_sub(CYCLE_SPACING_TOLERANCE);
    assert_eq!(a, Duration::ZERO, "the first cycle does not wait");
    assert!(b >= spacing && b < 2 * spacing, "{b:?}");
    assert!(c >= 2 * spacing && c < 3 * spacing, "{c:?}");
    tokio::time::advance(Duration::from_mins(1)).await;
    let before = start.elapsed();
    assert_eq!(pass().await, before, "nor does one after a quiet minute");
}

#[test]
fn schedule_steady_adds_one_entry() {
    let s = RepublishScheduler::new();
    assert!(s.is_empty());
    s.schedule_steady(h(1));
    assert_eq!(s.len(), 1);
}

#[test]
fn unschedule_removes_from_set() {
    let s = RepublishScheduler::new();
    s.schedule_steady(h(1));
    s.unschedule(&h(1));
    assert!(s.is_empty());
}

#[test]
fn drain_due_returns_only_past_entries() {
    let s = RepublishScheduler::new();
    // Steady-state min is 30 min — schedule one steady-state and
    // one explicit "now" entry; the explicit one should drain,
    // the steady-state one should not.
    s.schedule_with_offset(h(1), 0); // due immediately
    s.schedule_steady(h(2));
    let drained = s.drain_due(now_us());
    assert_eq!(drained, vec![h(1)]);
    // h(2) still scheduled.
    assert_eq!(s.len(), 1);
}

#[test]
fn drain_due_filters_via_scheduled_set() {
    // Schedule h(1), then unschedule before drain — the queue entry
    // should be dropped silently rather than republished.
    let s = RepublishScheduler::new();
    s.schedule_with_offset(h(1), 0);
    s.unschedule(&h(1));
    let drained = s.drain_due(now_us());
    assert!(drained.is_empty());
}

/// Place `hash` at an exact `due_us`, so a look-ahead test controls the
/// order and spacing of due times rather than drawing them from jitter.
fn place(s: &RepublishScheduler, hash: ContentHash, due_us: u64) {
    let (mut queue, mut scheduled) = (s.queue.lock().unwrap(), s.scheduled.lock().unwrap());
    scheduled.insert(hash, due_us);
    queue.push(hash, due_us);
}

/// A budget where every hash has the one receiver `nid(0x99)` — the
/// N ≤ K+3 shape, where every hash goes to every peer.
fn one_receiver(budget: &mut ReceiverBudget) -> impl FnMut(&ContentHash, Turn) -> bool + '_ {
    |hash, turn| budget.admit(*hash, &[nid(0x99)], turn)
}

#[test]
fn lookahead_does_not_run_on_a_tick_with_nothing_due() {
    // Pulling records forward on an idle tick would only shift the whole
    // schedule earlier and batch nothing.
    let s = RepublishScheduler::new();
    let now: u64 = 1_000_000_000;
    place(&s, h(1), now + 1);
    place(&s, h(2), now + 2);
    let mut budget = ReceiverBudget::default();
    assert!(
        s.drain_cycle(now, now + 10, one_receiver(&mut budget))
            .is_empty()
    );
    assert_eq!(s.len(), 2);
}

#[test]
fn lookahead_takes_records_due_by_the_horizon_in_due_order() {
    let s = RepublishScheduler::new();
    let now: u64 = 1_000_000_000;
    place(&s, h(3), now + 5);
    place(&s, h(1), now);
    place(&s, h(2), now + 3);
    place(&s, h(4), now + 11); // past the horizon
    let mut budget = ReceiverBudget::default();
    assert_eq!(
        s.drain_cycle(now, now + 10, one_receiver(&mut budget)),
        vec![h(1), h(2), h(3)]
    );
    assert_eq!(s.len(), 1, "the record past the horizon stays scheduled");
}

#[test]
fn lookahead_stops_at_the_receiver_cap_and_leaves_the_rest_scheduled() {
    let s = RepublishScheduler::new();
    let now: u64 = 1_000_000_000;
    place(&s, h(0), now);
    for b in 1u8..=40 {
        place(&s, h(b), now + u64::from(b));
    }
    let mut budget = ReceiverBudget::default();
    let drained = s.drain_cycle(now, now + 100, one_receiver(&mut budget));
    let want: Vec<ContentHash> = (0u8..32).map(h).collect();
    assert_eq!(drained, want, "the due record plus 31 pulled forward");
    assert_eq!(s.len(), 9, "the refused record and every later one stay");

    // They still drain at their own due times.
    let mut budget = ReceiverBudget::default();
    assert_eq!(
        s.drain_cycle(now + 40, now + 40, one_receiver(&mut budget)),
        (32u8..=40).map(h).collect::<Vec<_>>()
    );
}

#[test]
fn due_records_past_the_cap_wait_for_the_next_cycle() {
    let routing = table_of(&[0x10]);
    let s = RepublishScheduler::new();
    let now: u64 = 1_000_000_000;
    for b in 0u8..40 {
        place(&s, h(b), now - 100 + u64::from(b));
    }
    let mut last = None;
    let (first, budget) = plan_cycle(&s, &routing, &AllParticipating, now, &mut last);
    assert_eq!(first, (0u8..32).map(h).collect::<Vec<_>>());
    let groups = budget.into_groups(&first.iter().copied().collect());
    assert_eq!(groups[&nid(0x10)], first, "the batch is what drained");
    assert_eq!(s.len(), 8, "the rest stay scheduled");

    let next = now + micros(CYCLE_MIN_SPACING);
    let (second, _) = plan_cycle(&s, &routing, &AllParticipating, next, &mut last);
    assert_eq!(second, (32u8..40).map(h).collect::<Vec<_>>());
}

/// The first refusal ends the cycle, so a later record for a receiver with
/// room does not overtake the refused one.
#[test]
fn a_refused_due_record_ends_the_cycle_and_heads_the_next_one() {
    let s = RepublishScheduler::new();
    let now: u64 = 1_000_000_000;
    for b in 0u8..=40 {
        place(&s, h(b), now - 100 + u64::from(b));
    }
    // Every record goes to one receiver, but the last goes to another.
    let receiver = |hash: &ContentHash| nid(if *hash == h(40) { 0xB } else { 0xA });
    let mut budget = ReceiverBudget::default();
    let first = s.drain_cycle(now, now, |hash, turn| {
        budget.admit(*hash, &[receiver(hash)], turn)
    });
    assert_eq!(first, (0u8..32).map(h).collect::<Vec<_>>());
    let mut budget = ReceiverBudget::default();
    let second = s.drain_cycle(now, now, |hash, turn| {
        budget.admit(*hash, &[receiver(hash)], turn)
    });
    assert_eq!(second, (32u8..=40).map(h).collect::<Vec<_>>());
}

#[test]
fn a_tombstone_in_the_lookahead_window_is_skipped_and_not_charged() {
    let s = RepublishScheduler::new();
    let now: u64 = 1_000_000_000;
    place(&s, h(1), now);
    place(&s, h(2), now + 1);
    s.unschedule(&h(2));
    place(&s, h(3), now + 2);
    let mut charged = Vec::new();
    let drained = s.drain_cycle(now, now + 10, |hash, _| {
        charged.push(*hash);
        true
    });
    assert_eq!(drained, vec![h(1), h(3)]);
    assert_eq!(charged, vec![h(1), h(3)]);
}

#[test]
fn receiver_budget_caps_each_receiver_independently() {
    let mut budget = ReceiverBudget::default();
    for b in 0..RECEIVER_CYCLE_CAP {
        assert!(budget.admit(h(u8::try_from(b).unwrap()), &[nid(0xA)], Turn::Ahead));
    }
    assert!(
        !budget.admit(h(0xE0), &[nid(0xA)], Turn::Ahead),
        "A is full"
    );
    assert!(
        !budget.admit(h(0xE1), &[nid(0xA), nid(0xB)], Turn::Ahead),
        "one full receiver refuses the hash"
    );
    assert!(
        budget.admit(h(0xE2), &[nid(0xB)], Turn::Ahead),
        "B still has room"
    );
    assert!(
        !budget.admit(h(0xE3), &[nid(0xA)], Turn::Due),
        "the cap holds for a due record too"
    );
    let groups = budget.into_groups(&(0u8..=0xFF).map(h).collect());
    assert_eq!(groups[&nid(0xA)].len(), RECEIVER_CYCLE_CAP);
    assert_eq!(
        groups[&nid(0xB)],
        vec![h(0xE2)],
        "a refused hash joins no set, not even a receiver with room"
    );
}

#[test]
fn receiver_budget_admits_only_a_due_hash_with_no_receivers() {
    let mut budget = ReceiverBudget::default();
    assert!(!budget.admit(h(1), &[], Turn::Ahead));
    assert!(budget.admit(h(2), &[], Turn::Due));
    assert!(
        budget
            .into_groups(&[h(1), h(2)].into_iter().collect())
            .is_empty()
    );
}

#[test]
fn receiver_budget_groups_drop_hashes_the_due_time_gate_removed() {
    // An evicted or faulted hash leaves every set, and a receiver whose
    // set empties gets no batch.
    let mut budget = ReceiverBudget::default();
    assert!(budget.admit(h(1), &[nid(0xA), nid(0xB)], Turn::Due));
    assert!(budget.admit(h(2), &[nid(0xB)], Turn::Due));
    let groups = budget.into_groups(&std::iter::once(h(2)).collect());
    assert_eq!(groups.len(), 1);
    assert_eq!(groups[&nid(0xB)], vec![h(2)]);
}

#[test]
fn cold_start_jitter_bounded_by_window() {
    // Drawing 100 cold-start offsets must all land in [0, COLD_START_MAX].
    for _ in 0..100 {
        let j = jitter_us(Duration::ZERO, COLD_START_MAX);
        assert!(j <= u64::try_from(COLD_START_MAX.as_micros()).unwrap());
    }
}

#[test]
fn seed_cold_start_schedules_every_hash_within_cold_start_window() {
    // Seeding N hashes returns N, and every hash drains within the
    // cold-start window plus a small slack. Behavioural check via
    // `drain_due` rather than peeking at the heap so the test
    // survives a future switch to a different scheduling primitive.
    let s = RepublishScheduler::new();
    let hashes: Vec<ContentHash> = (1u8..=5).map(h).collect();
    let n = s.seed_cold_start(hashes.iter().copied());
    assert_eq!(n, 5);
    assert_eq!(s.len(), 5);
    let deadline_us = now_us()
        .saturating_add(u64::try_from(COLD_START_MAX.as_micros()).unwrap())
        .saturating_add(1_000); // 1 ms slack for drift between seed and check
    let drained: HashSet<ContentHash> = s.drain_due(deadline_us).into_iter().collect();
    let expected: HashSet<ContentHash> = hashes.into_iter().collect();
    assert_eq!(drained, expected);
    assert!(
        s.is_empty(),
        "drain_due at deadline should empty the scheduler"
    );
}

/// Single-blob stub origin.
///
/// Independent axes, because the real backends differ on exactly these:
/// the `.meta` read is what `origin_presence` asks (the ownership test);
/// `enumerate` plus that read is what puts it in the origin-held index. A
/// filesystem origin does both; a remote S3/R2/HTTP origin serves the
/// `.meta` but deliberately does not enumerate. Tests put a hash in
/// the store with `CacheEngine::insert_blob`.
#[derive(Debug)]
struct StubOrigin {
    data: bytes::Bytes,
    hash: decdn_cache::Hash,
    axes: StubAxes,
}

/// The four axes real backends differ on, as one value so a constructor
/// cannot set three of them and forget the fourth.
///
/// Four independent booleans is what the fixture is: each axis is a distinct
/// thing a real backend does or does not do, and every combination models a
/// backend that exists. `Default` is "holds nothing, lists nothing, fails
/// nothing", so each constructor names only what it varies.
#[allow(clippy::struct_excessive_bools)]
#[derive(Debug, Default, Clone, Copy)]
struct StubAxes {
    /// `enumerate` lists the blob, which is what puts it in the origin-held
    /// index.
    enumerable: bool,
    /// The `.meta` read serves the blob's verifying header: the ownership
    /// test.
    answers_size: bool,
    /// The `.meta` read returns a transport error instead of an answer, because a
    /// backend that is merely unreachable must not read as one that does not
    /// hold the object.
    faults_size: bool,
    /// `enumerate` fails, so the rescan gets no candidates from this origin
    /// at all — the coarser half of the same outage.
    faults_enumerate: bool,
}

impl decdn_cache::Origin for StubOrigin {
    fn kind(&self) -> decdn_cache::OriginKind {
        decdn_cache::OriginKind::Filesystem
    }

    fn read_prefix(
        &self,
        key: &str,
        max: u64,
    ) -> std::pin::Pin<
        Box<
            dyn Future<Output = Result<Option<bytes::Bytes>, decdn_cache::OriginPullError>>
                + Send
                + '_,
        >,
    > {
        if self.axes.faults_size {
            return Box::pin(async {
                Err(decdn_cache::OriginPullError::Transient(anyhow::anyhow!(
                    "synthetic `.meta` outage"
                )))
            });
        }
        let meta = meta_object_of(&self.data);
        let object = (self.axes.answers_size && key == meta.key)
            .then(|| decdn_cache::test_util::object_prefix(&meta.bytes, max));
        Box::pin(async move { Ok(object) })
    }

    fn read_range(
        &self,
        _key: &str,
        _req: decdn_cache::OriginRangeRequest,
    ) -> std::pin::Pin<
        Box<
            dyn Future<Output = Result<decdn_cache::OriginRangeFetch, decdn_cache::OriginPullError>>
                + Send
                + '_,
        >,
    > {
        Box::pin(async { Ok(decdn_cache::OriginRangeFetch::NotFound) })
    }

    fn enumerate(
        &self,
    ) -> std::pin::Pin<
        Box<
            dyn Future<Output = Result<Vec<decdn_cache::Hash>, decdn_cache::OriginPullError>>
                + Send
                + '_,
        >,
    > {
        if self.axes.faults_enumerate {
            return Box::pin(async {
                Err(decdn_cache::OriginPullError::Transient(anyhow::anyhow!(
                    "synthetic listing outage"
                )))
            });
        }
        let out = if self.axes.enumerable {
            vec![self.hash]
        } else {
            Vec::new()
        };
        Box::pin(async move { Ok(out) })
    }
}

/// The `.meta` object `decdn origin index` writes for `data`.
fn meta_object_of(data: &[u8]) -> decdn_cache::test_util::MetaObject {
    decdn_cache::test_util::meta_object(data, &["blob"]).expect("index the blob")
}

/// A root over a [`StubOrigin`] holding `payload` on `axes`.
fn stub_root(payload: &'static [u8], axes: StubAxes) -> decdn_cache::OriginRoot {
    decdn_cache::test_util::root(Arc::new(StubOrigin {
        data: bytes::Bytes::from_static(payload),
        hash: decdn_cache::Hash::new(payload),
        axes,
    }))
}

/// A filesystem-shaped origin: enumerates and serves its `.meta`, so its blob
/// lands in the origin-held index.
fn stub_origin(payload: &'static [u8], enumerable: bool) -> decdn_cache::OriginRoot {
    stub_root(
        payload,
        StubAxes {
            enumerable,
            answers_size: enumerable,
            ..StubAxes::default()
        },
    )
}

/// A remote-shaped origin: answers `size` (so it is this node's own
/// content) but never enumerates, so nothing puts it in the origin-held
/// index. Unpinned objects on S3/R2/HTTP have exactly this shape.
fn remote_stub_origin(payload: &'static [u8]) -> decdn_cache::OriginRoot {
    stub_root(
        payload,
        StubAxes {
            answers_size: true,
            ..StubAxes::default()
        },
    )
}

/// An origin that cannot be listed and cannot answer `size`: a backend that
/// has gone away entirely, so the rescan reports both of its legs.
fn enumerating_faulting_stub_origin(payload: &'static [u8]) -> decdn_cache::OriginRoot {
    stub_root(
        payload,
        StubAxes {
            enumerable: true,
            answers_size: true,
            faults_size: true,
            faults_enumerate: true,
        },
    )
}

/// A remote-shaped origin that has gone unreachable: `size` returns a
/// transport error, so the ownership test can neither confirm nor deny.
fn faulting_stub_origin(payload: &'static [u8]) -> decdn_cache::OriginRoot {
    stub_root(
        payload,
        StubAxes {
            answers_size: true,
            faults_size: true,
            ..StubAxes::default()
        },
    )
}

/// An origin that holds nothing: no enumerate, no size. Content fetched
/// through it is foreign relay traffic, not this node's own.
fn foreign_stub_origin(payload: &'static [u8]) -> decdn_cache::OriginRoot {
    stub_root(payload, StubAxes::default())
}

/// With relay on, the snapshot is the union of both halves — and a hash
/// present in both appears once, so it draws one jitter offset rather
/// than two.
#[tokio::test]
async fn holder_snapshot_unions_store_and_origin_held() -> anyhow::Result<()> {
    let tmp = tempfile::tempdir()?;
    // `stored` is fetchable but not enumerable (store half only);
    // `origin` is enumerable and also fetched below, so it lands in both.
    let stored = decdn_cache::Hash::new(b"holder-stored");
    let origin_held = decdn_cache::Hash::new(b"holder-origin");
    let cache = decdn_cache::CacheEngine::open(
        tmp.path(),
        vec![
            foreign_stub_origin(b"holder-stored"),
            stub_origin(b"holder-origin", true),
        ],
        16,
    )
    .await?;
    cache.insert_blob(b"holder-stored".to_vec()).await?;
    cache.insert_blob(b"holder-origin".to_vec()).await?;
    cache.rescan_origins().await;

    let snap = holder_snapshot(&cache, true).await;

    assert!(snap.store_error.is_none(), "the store walk must succeed");
    assert!(snap.hashes.contains(&stored), "store half missing");
    assert!(
        snap.hashes.contains(&origin_held),
        "origin-held half missing"
    );
    assert_eq!(snap.hashes.len(), 2, "the overlap must dedupe: {snap:?}");
    Ok(())
}

/// Origin-only nodes must not announce foreign store content: the store can
/// hold what was relayed before the toggle was set, and the serve gate now
/// declines it.
#[tokio::test]
async fn holder_snapshot_skips_foreign_store_content_under_origin_only() -> anyhow::Result<()> {
    let tmp = tempfile::tempdir()?;
    let foreign = decdn_cache::Hash::new(b"holder-foreign");
    let own = decdn_cache::Hash::new(b"holder-own");
    let cache = decdn_cache::CacheEngine::open(
        tmp.path(),
        vec![
            foreign_stub_origin(b"holder-foreign"),
            stub_origin(b"holder-own", true),
        ],
        16,
    )
    .await?;
    cache.insert_blob(b"holder-foreign".to_vec()).await?;
    cache.insert_blob(b"holder-own".to_vec()).await?;
    cache.rescan_origins().await;

    let snap = holder_snapshot(&cache, false).await;

    assert!(
        !snap.hashes.contains(&foreign),
        "an origin-only node must not announce store-only content"
    );
    assert!(
        snap.hashes.contains(&own),
        "own (origin-held) content is announced regardless of the toggle"
    );
    assert!(
        snap.store_error.is_none(),
        "a skipped store walk is not a failed one"
    );
    Ok(())
}

/// ...but it MUST still announce its own store-only content.
///
/// The origin-held index covers enumerable origins plus present pins, and a
/// remote origin does not enumerate. An unpinned object this node owns,
/// committed to the store with its insert event dropped, is in neither half
/// unless the ownership probe puts it back — which is the whole recovery
/// this sweep promises for an origin-only node.
#[tokio::test]
async fn holder_snapshot_recovers_own_store_only_content_under_origin_only() -> anyhow::Result<()> {
    let tmp = tempfile::tempdir()?;
    let mine = decdn_cache::Hash::new(b"policy-remote-own");
    let theirs = decdn_cache::Hash::new(b"policy-relayed");
    let cache = decdn_cache::CacheEngine::open(
        tmp.path(),
        vec![
            remote_stub_origin(b"policy-remote-own"),
            foreign_stub_origin(b"policy-relayed"),
        ],
        16,
    )
    .await?;
    cache.insert_blob(b"policy-remote-own".to_vec()).await?;
    cache.insert_blob(b"policy-relayed".to_vec()).await?;
    cache.rescan_origins().await;

    // Neither hash is in the origin-held index: the remote origin does not
    // enumerate, and neither is pinned. Without the ownership probe the
    // snapshot would be empty.
    assert!(
        cache.origin_held_snapshot().hashes.is_empty(),
        "fixture precondition: nothing is enumerable or pinned"
    );

    let snap = holder_snapshot(&cache, false).await;

    assert!(
        snap.hashes.contains(&mine),
        "an origin-only node must recover its own store-only content"
    );
    assert!(
        !snap.hashes.contains(&theirs),
        "relayed content is not this node's to announce"
    );
    Ok(())
}

/// An ownership probe that faults must be reported, not silently skipped.
///
/// Under the origin-only policy every stored hash is put to the origin to
/// decide whether it is this node's to announce. A transport blip answers
/// neither way, and admitting it would advertise content the serve gate
/// might then refuse — so the hash is left out. Left out and unreported, an
/// unreachable remote origin silently shrinks the announce set of a node
/// that holds the content, which is the same failure the rescan half fixes.
#[tokio::test]
async fn holder_snapshot_reports_a_faulted_ownership_probe() -> anyhow::Result<()> {
    let tmp = tempfile::tempdir()?;
    let unreachable = decdn_cache::Hash::new(b"policy-probe-fault");
    let cache = decdn_cache::CacheEngine::open(
        tmp.path(),
        vec![faulting_stub_origin(b"policy-probe-fault")],
        16,
    )
    .await?;
    cache.insert_blob(b"policy-probe-fault".to_vec()).await?;

    let snap = holder_snapshot(&cache, false).await;

    assert!(
        !snap.hashes.contains(&unreachable),
        "a fault is not a confirmation; announcing on one risks advertising \
         content the serve gate refuses"
    );
    assert_eq!(
        snap.ownership_probe_faults, 1,
        "the skipped hash must be reported, or the snapshot reads healthy \
         while the node holds content it does not announce"
    );

    // The sweep's completion line must name it as degraded, same as a
    // store-walk failure.
    let scheduler = RepublishScheduler::new();
    let metrics = crate::metrics::Metrics::new();
    let outcome = lag_sweep(&cache, false, &scheduler, &metrics).await;
    assert!(
        outcome.degraded,
        "a sweep that could not resolve everything it holds is degraded"
    );
    Ok(())
}

/// The rescan's own unresolved counts must reach the seed, not just the
/// walk's.
///
/// `holder_snapshot` seeds both counters from the cache's report and then
/// adds its own ownership-probe faults on top. Without this, replacing
/// either initializer with a literal `0` passes every other test while
/// silently disabling the rescan half of the degradation signal end to end —
/// including the cold-start warn and `SweepOutcome::degraded`.
#[tokio::test]
async fn holder_snapshot_carries_the_rescans_own_failures() -> anyhow::Result<()> {
    let tmp = tempfile::tempdir()?;
    // Enumerable, so the rescan asks about it — and faulting, so it cannot
    // answer. The listing itself fails too, which is the other leg.
    let cache = decdn_cache::CacheEngine::open(
        tmp.path(),
        vec![enumerating_faulting_stub_origin(b"rescan-wiring")],
        16,
    )
    .await?;
    cache.rescan_origins().await;

    let snap = holder_snapshot(&cache, true).await;
    assert_eq!(
        snap.rescan_enumerate_failures, 1,
        "the rescan's failed listing must reach the seed"
    );

    let scheduler = RepublishScheduler::new();
    let metrics = crate::metrics::Metrics::new();
    let outcome = lag_sweep(&cache, true, &scheduler, &metrics).await;
    assert!(
        outcome.degraded,
        "a seed built on a rescan that could not list its origin is degraded"
    );
    Ok(())
}

/// [`holding`] gates every due entry. Origin-held content is never
/// imported into the iroh-blobs store, so a store-only check would drop it
/// at its first due time — advertised at probe time, never published.
#[tokio::test]
async fn holding_announces_origin_held_content() -> anyhow::Result<()> {
    let tmp = tempfile::tempdir()?;
    let origin_only = decdn_cache::Hash::new(b"held-origin-only");
    let cache = decdn_cache::CacheEngine::open(
        tmp.path(),
        vec![stub_origin(b"held-origin-only", true)],
        16,
    )
    .await?;
    // Deliberately no `get`: the blob stays out of the store.
    cache.rescan_origins().await;
    assert!(
        !cache.has(origin_only).await?,
        "fixture precondition: the blob is not in the store"
    );

    assert_eq!(
        holding(&cache, origin_only).await,
        Holding::Blocks,
        "origin-held content must survive the due-time gate"
    );

    assert_eq!(
        holding(&cache, decdn_cache::Hash::new(b"held-nowhere")).await,
        Holding::Nothing,
        "content held nowhere must still be dropped"
    );
    Ok(())
}

/// Deterministic pseudo-random plaintext plus its bao pre-order outboard,
/// mirroring `decdn_cache::engine::tests::synth_blob` — that helper is
/// private to the `cache` crate, so this is a from-scratch build over
/// the same public `bao_tree` primitive.
fn synth_blob(len: usize) -> ([u8; 32], Vec<u8>, bytes::Bytes) {
    let mut plaintext = vec![0u8; len];
    let mut x: u32 = 0x9e37_79b9;
    for b in &mut plaintext {
        x ^= x << 13;
        x ^= x >> 17;
        x ^= x << 5;
        *b = x.to_le_bytes()[0];
    }
    let ob = bao_tree::io::outboard::PreOrderMemOutboard::create(
        &plaintext,
        decdn_bao_range::IROH_BLOCK_SIZE,
    );
    (*ob.root.as_bytes(), plaintext, bytes::Bytes::from(ob.data))
}

/// A verified, ready-to-`admit_bao` bao encoding of `[off, off+len)` of a
/// `total`-byte blob rooted at `root`, using the public
/// `decdn_bao_range::{align_range, encode_verified_range}` seam — the same
/// verification path a real ranged pull goes through, just fed synthetic
/// content instead of a network origin. Mirrors
/// `decdn_cache::engine::tests::bao_for` (also private to `cache`).
fn bao_for(
    root: [u8; 32],
    plaintext: &[u8],
    outboard: bytes::Bytes,
    off: u64,
    len: u64,
    total: u64,
) -> (decdn_cache::Hash, bao_tree::ChunkRanges, bytes::Bytes) {
    let aligned = decdn_bao_range::align_range(off, len, total).expect("range within blob");
    let s = usize::try_from(aligned.fetch_start()).expect("fetch_start fits usize");
    let e = usize::try_from(aligned.fetch_end()).expect("fetch_end fits usize");
    let encoded = decdn_bao_range::encode_verified_range(
        root,
        &aligned,
        plaintext.get(s..e).expect("aligned range within plaintext"),
        outboard,
    )
    .expect("synthetic range verifies against its own root");
    (
        decdn_cache::Hash::from(root),
        aligned.chunk_ranges().clone(),
        encoded,
    )
}

/// The due-time gate (#1506) admits a PARTIAL holder — one that has verified
/// at least one [`decdn_protocol::DISCOVERY_BLOCK_BYTES`] discovery block but
/// is neither `Complete` nor origin-held — into the announce set. The blob
/// spans two discovery blocks and only the first is admitted.
#[tokio::test]
async fn holding_announces_a_partial_holder_with_at_least_one_verified_block() -> anyhow::Result<()>
{
    let tmp = tempfile::tempdir()?;
    let cache = decdn_cache::CacheEngine::open(tmp.path(), vec![], 16).await?;

    // Two discovery blocks: block 0 is admitted whole, block 1's middle
    // group is left missing — a genuine partial, not a rounding
    // artifact. The trailing group is admitted too, so block 1's middle
    // group is its only gap.
    let group = decdn_bao_range::CHUNK_GROUP_BYTES;
    let total = decdn_protocol::DISCOVERY_BLOCK_BYTES + 3 * group;
    let (root, plaintext, outboard) =
        synth_blob(usize::try_from(total).expect("test blob size fits usize"));
    let (hash, block0_ranges, block0_bao) = bao_for(
        root,
        &plaintext,
        outboard.clone(),
        0,
        decdn_protocol::DISCOVERY_BLOCK_BYTES,
        total,
    );
    cache.admit_bao(hash, block0_ranges, block0_bao).await?;
    let (_, tail_ranges, tail_bao) =
        bao_for(root, &plaintext, outboard, total - group, group, total);
    cache.admit_bao(hash, tail_ranges, tail_bao).await?;

    assert!(
        !cache.present_ranges(hash).await?.is_complete(),
        "fixture precondition: block 1's middle group was never admitted, \
         so this is a genuine partial"
    );
    let cov = cache.coverage(hash).await?;
    assert!(!cov.is_empty(), "fixture precondition: block 0 is covered");
    assert!(
        !cov.covers(1),
        "fixture precondition: block 1 must NOT be covered"
    );
    // `cache.has()` is `Complete`-only, so it does not answer for this holder.
    assert!(
        !cache.has(hash).await?,
        "fixture precondition: this holder is NOT Complete"
    );

    assert_eq!(
        holding(&cache, hash).await,
        Holding::Blocks,
        "a partial holder with >=1 verified block must be in the announce set"
    );
    Ok(())
}

/// A front-only partial — block 0 admitted, no tail, so `status()` does not
/// know the size yet — still counts as held. `CacheEngine::coverage` reads
/// the size from the `observe()` bitfield, so the due-time gate keeps a
/// front-to-back fill from its first block.
#[tokio::test]
async fn holding_announces_a_front_only_partial() -> anyhow::Result<()> {
    let tmp = tempfile::tempdir()?;
    let cache = decdn_cache::CacheEngine::open(tmp.path(), vec![], 16).await?;
    let group = decdn_bao_range::CHUNK_GROUP_BYTES;
    let total = decdn_protocol::DISCOVERY_BLOCK_BYTES + 3 * group;
    let (root, plaintext, outboard) =
        synth_blob(usize::try_from(total).expect("test blob size fits usize"));
    let (hash, block0_ranges, block0_bao) = bao_for(
        root,
        &plaintext,
        outboard,
        0,
        decdn_protocol::DISCOVERY_BLOCK_BYTES,
        total,
    );
    cache.admit_bao(hash, block0_ranges, block0_bao).await?;
    assert!(
        !cache.present_ranges(hash).await?.is_complete(),
        "fixture precondition: the tail was never admitted"
    );

    assert_eq!(holding(&cache, hash).await, Holding::Blocks);
    Ok(())
}

/// A partial with no whole discovery block has nothing to announce, and is
/// still held. The bulk seeds schedule such partials without reading their
/// coverage, and this answer is what drops them at their due time.
#[tokio::test]
async fn holding_tells_a_partial_with_no_whole_block_from_nothing() -> anyhow::Result<()> {
    let tmp = tempfile::tempdir()?;
    let cache = decdn_cache::CacheEngine::open(tmp.path(), vec![], 16).await?;
    let group = decdn_bao_range::CHUNK_GROUP_BYTES;
    let total = 4 * group;
    let (root, plaintext, outboard) =
        synth_blob(usize::try_from(total).expect("test blob size fits usize"));
    let (hash, ranges, bao) = bao_for(root, &plaintext, outboard, group, group, total);
    cache.admit_bao(hash, ranges, bao).await?;

    assert_eq!(holding(&cache, hash).await, Holding::Bytes);
    cache.evict(hash).await?;
    assert_eq!(holding(&cache, hash).await, Holding::Refused);
    Ok(())
}

/// The cold-start seed and the lag sweep must reach a partial that ranged
/// fills left behind: without it, a node that fills only through ranged
/// pulls seeds nothing at boot (#2186).
#[tokio::test]
async fn holder_snapshot_includes_a_partial_blob() -> anyhow::Result<()> {
    let tmp = tempfile::tempdir()?;
    let cache = decdn_cache::CacheEngine::open(tmp.path(), vec![], 16).await?;
    let group = decdn_bao_range::CHUNK_GROUP_BYTES;
    let total = 4 * group;
    let (root, plaintext, outboard) =
        synth_blob(usize::try_from(total).expect("test blob size fits usize"));
    let (hash, ranges, bao) = bao_for(root, &plaintext, outboard, 0, 2 * group, total);
    cache.admit_bao(hash, ranges, bao).await?;

    let snap = holder_snapshot(&cache, true).await;

    assert!(snap.hashes.contains(&hash), "{snap:?}");
    Ok(())
}

/// A store fault at the due-time gate answers neither way (#1815): folding
/// it into [`Holding::Nothing`] would have the tick path `unschedule` the hash —
/// dropping it from the announce set for the process lifetime on a
/// transient store blip.
#[tokio::test]
async fn holding_reports_a_store_fault_as_unknown() -> anyhow::Result<()> {
    let tmp = tempfile::tempdir()?;
    let held = decdn_cache::Hash::new(b"held-store-fault");
    let cache = decdn_cache::CacheEngine::open(
        tmp.path(),
        vec![foreign_stub_origin(b"held-store-fault")],
        16,
    )
    .await?;
    cache.insert_blob(b"held-store-fault".to_vec()).await?;
    // Close the store under the gate: the next `has` query faults.
    cache.shutdown().await?;

    assert_eq!(
        holding(&cache, held).await,
        Holding::Unknown,
        "a store fault is not eviction evidence"
    );
    Ok(())
}

/// An empty node yields an empty snapshot rather than an error — the
/// sweep's no-op case.
#[tokio::test]
async fn holder_snapshot_on_an_empty_cache_is_empty() -> anyhow::Result<()> {
    let tmp = tempfile::tempdir()?;
    let cache = decdn_cache::CacheEngine::open(tmp.path(), vec![], 16).await?;

    let snap = holder_snapshot(&cache, true).await;

    assert!(snap.hashes.is_empty(), "{snap:?}");
    assert!(snap.store_error.is_none());
    Ok(())
}

/// A repeated cache event keeps the due time the hash already has: a
/// ranged fill announces once per block it completes, and each must not
/// push the next republish back.
#[test]
fn schedule_steady_if_absent_schedules_a_hash_once() {
    let s = RepublishScheduler::new();
    assert!(s.schedule_steady_if_absent(h(1)), "a new hash is scheduled");
    assert!(
        !s.schedule_steady_if_absent(h(1)),
        "a scheduled hash is left alone"
    );
    assert_eq!(s.queue.lock().map_or(usize::MAX, |q| q.timed.len()), 1);

    let deadline_us = now_us()
        .saturating_add(u64::try_from(STEADY_STATE_MAX.as_micros()).unwrap())
        .saturating_add(1_000);
    let early_us = now_us()
        .saturating_add(u64::try_from(STEADY_STATE_MIN.as_micros()).unwrap())
        .saturating_sub(1_000_000);
    assert!(
        s.drain_due(early_us).is_empty(),
        "the draw is the steady-state window, not the cold-start one"
    );
    assert_eq!(s.drain_due(deadline_us), vec![h(1)]);
    assert!(
        s.schedule_steady_if_absent(h(1)),
        "a drained hash is absent again"
    );
}

/// A seed schedules without announcing, so the hash's first completed block
/// still publishes at once. `unschedule` clears the mark, so a
/// hash that is dropped and later refilled announces again.
#[test]
fn announced_mark_is_independent_of_scheduling() {
    let s = RepublishScheduler::new();
    assert_eq!(s.seed_cold_start([h(1)]), 1);
    assert!(!s.is_announced(&h(1)), "a seed announces nothing");

    s.mark_announced(h(1));
    assert!(s.is_announced(&h(1)));

    s.unschedule(&h(1));
    assert!(!s.is_announced(&h(1)), "unschedule clears the mark");
}

/// A peer accepts a hash only where its ack answers `true`: a refused hash, and
/// one the ack does not answer, are not accepted.
#[test]
fn accepted_in_batch_keeps_only_the_accepted_hashes() {
    let accepted = accepted_in_batch(vec![h(1), h(2), h(3), h(4)], &[true, false, true]);
    assert_eq!(accepted, vec![h(1), h(3)]);
}

#[test]
fn seed_cold_start_skips_already_scheduled_hashes() {
    // The lag sweep and the periodic origin rescan both seed a
    // scheduler that is already populated. A second entry for an
    // already-scheduled hash would drain twice — once at the earlier
    // due time and again on a later tick, once the tick path has
    // re-added the hash — buying a spurious republish per re-seed.
    let s = RepublishScheduler::new();
    let hashes: Vec<ContentHash> = (1u8..=5).map(h).collect();
    assert_eq!(s.seed_cold_start(hashes.iter().copied()), 5);

    assert_eq!(
        s.seed_cold_start(hashes.iter().copied()),
        0,
        "re-seeding an unchanged held set must schedule nothing new"
    );
    assert_eq!(s.len(), 5, "and must not grow the scheduled set");

    // Assert the heap directly. `len()` / `is_empty()` read the
    // `scheduled` set, which a duplicate entry does not grow, and a
    // single `drain_due` past every due time swallows duplicates via
    // its own `seen` filter — so neither can observe the invariant
    // that actually matters here.
    assert_eq!(
        s.queue.lock().map_or(usize::MAX, |q| q.timed.len()),
        5,
        "a re-seed must push no second heap entry"
    );

    let deadline_us = now_us()
        .saturating_add(u64::try_from(COLD_START_MAX.as_micros()).unwrap())
        .saturating_add(1_000);
    let drained = s.drain_due(deadline_us);
    assert_eq!(drained.len(), 5, "each hash drains once: {drained:?}");
    assert!(s.is_empty());

    // A hash the tick path just drained is absent again, so the next
    // seed re-adds it — "already scheduled" must mean "has a live
    // entry", not "was ever scheduled".
    assert_eq!(
        s.seed_cold_start(hashes.iter().copied()),
        5,
        "a drained hash must be re-seedable"
    );
}

#[test]
fn seed_cold_start_returns_only_newly_scheduled() {
    // Partial overlap is the sweep's real shape: some hashes were
    // committed inside the lag window and are missing, the rest are
    // already scheduled. The count is what the operator log reports,
    // so it must name the repair, not the walk.
    let s = RepublishScheduler::new();
    assert_eq!(s.seed_cold_start((1u8..=3).map(h)), 3);

    assert_eq!(
        s.seed_cold_start((1u8..=5).map(h)),
        2,
        "only the two hashes not already scheduled count"
    );
    assert_eq!(s.len(), 5);
    assert_eq!(
        s.queue.lock().map_or(usize::MAX, |q| q.timed.len()),
        5,
        "the three overlapping hashes must not gain a second heap entry"
    );
}

/// The sweep reports the repair, not the walk: a scheduler that already
/// holds some of the swept hashes counts only what it added. The
/// `reseeded` count is what the operator log and
/// `decdn_dht_republish_sweep_reseeded_total` report, so the distinction
/// is load-bearing.
#[tokio::test]
async fn lag_sweep_counts_only_newly_scheduled_hashes() -> anyhow::Result<()> {
    let tmp = tempfile::tempdir()?;
    let already = decdn_cache::Hash::new(b"sweep-already");
    let cache = decdn_cache::CacheEngine::open(
        tmp.path(),
        vec![
            foreign_stub_origin(b"sweep-already"),
            foreign_stub_origin(b"sweep-missing"),
        ],
        16,
    )
    .await?;
    cache.insert_blob(b"sweep-already".to_vec()).await?;
    cache.insert_blob(b"sweep-missing".to_vec()).await?;

    let scheduler = RepublishScheduler::new();
    scheduler.schedule_steady(ContentHash::from_bytes(*already.as_bytes()));
    let metrics = crate::metrics::Metrics::new();

    let outcome = lag_sweep(&cache, true, &scheduler, &metrics).await;

    assert_eq!(outcome.reseeded, 1, "only the unscheduled hash is a repair");
    assert!(!outcome.degraded, "a healthy store walk is not degraded");
    assert_eq!(scheduler.len(), 2);
    let text = metrics.encode()?;
    assert!(
        text.lines()
            .any(|l| l == "decdn_dht_republish_sweep_reseeded_total 1"),
        "the counter must report the repair, not the walk:\n{text}"
    );
    Ok(())
}

/// A lag that lands while a sweep owns the slot folds into that sweep and
/// bumps the coalesced sibling, so `lag_sweeps_total` stays readable: the
/// difference between the two is the number of lags that claimed an idle
/// slot. Not the number of walks — a folded lag earns the running worker a
/// further pass, which the difference never counts.
///
/// Drives the slot protocol directly with the state pre-claimed. A
/// concurrency-observing variant would have to win a race against a real
/// worker's store walk to assert the same two arms.
#[tokio::test]
async fn a_lag_arriving_mid_sweep_coalesces_and_counts() -> anyhow::Result<()> {
    use std::sync::atomic::Ordering;

    let tmp = tempfile::tempdir()?;
    let cache =
        decdn_cache::CacheEngine::open(tmp.path(), vec![foreign_stub_origin(b"coalesce")], 16)
            .await?;
    // Commit a blob, so "no walk happened" is distinguishable from "a walk
    // happened and found nothing".
    cache.insert_blob(b"coalesce".to_vec()).await?;
    let scheduler = Arc::new(RepublishScheduler::new());
    let metrics = Arc::new(crate::metrics::Metrics::new());
    // Pre-claimed: stand in for a worker mid-walk without racing one.
    let state = Arc::new(std::sync::atomic::AtomicU8::new(SWEEP_RUNNING));
    let shutdown = CancellationToken::new();
    let slot = SweepSlot {
        state: &state,
        cache: &cache,
        scheduler: &scheduler,
        metrics: &metrics,
        shutdown: &shutdown,
        relay_foreign_namespaces: true,
    };

    // First lag: claims the queue slot behind the running worker.
    spawn_lag_sweep(&slot);
    assert_eq!(state.load(Ordering::Acquire), SWEEP_QUEUED);
    // Second lag: the queued pass already covers it.
    spawn_lag_sweep(&slot);
    assert_eq!(state.load(Ordering::Acquire), SWEEP_QUEUED);

    let text = metrics.encode()?;
    assert!(
        text.lines()
            .any(|l| l == "decdn_dht_republish_lag_sweeps_coalesced_total 2"),
        "both folded lags must count, so a slot that never releases is \
         visible as a coalesced rate tracking the lag rate:\n{text}"
    );
    assert!(
        text.lines()
            .any(|l| l == "decdn_dht_republish_sweep_reseeded_total 0"),
        "coalescing must not walk the store:\n{text}"
    );
    Ok(())
}

/// A sweep must abandon its walk once shutdown starts.
///
/// The runtime signals the republisher and then flushes and closes the
/// cache store. A walk that keeps going sees the store disappear, takes the
/// store-walk failure arm, and fires an alertable counter plus a
/// degradation warning on an ordinary restart.
#[tokio::test]
async fn a_sweep_abandons_its_walk_once_shutdown_starts() -> anyhow::Result<()> {
    use std::sync::atomic::Ordering;

    let tmp = tempfile::tempdir()?;
    let cache = decdn_cache::CacheEngine::open(
        tmp.path(),
        vec![foreign_stub_origin(b"shutdown-sweep")],
        16,
    )
    .await?;
    cache.insert_blob(b"shutdown-sweep".to_vec()).await?;

    let scheduler = Arc::new(RepublishScheduler::new());
    let metrics = Arc::new(crate::metrics::Metrics::new());
    let state = Arc::new(std::sync::atomic::AtomicU8::new(SWEEP_IDLE));
    let shutdown = CancellationToken::new();
    shutdown.cancel();

    spawn_lag_sweep(&SweepSlot {
        state: &state,
        cache: &cache,
        scheduler: &scheduler,
        metrics: &metrics,
        shutdown: &shutdown,
        relay_foreign_namespaces: true,
    });

    // The worker is detached; poll for its guard releasing the slot.
    for _ in 0..40 {
        tokio::time::sleep(Duration::from_millis(25)).await;
        if state.load(Ordering::Acquire) == SWEEP_IDLE {
            break;
        }
    }
    assert_eq!(
        state.load(Ordering::Acquire),
        SWEEP_IDLE,
        "the slot guard must release on the cancellation path"
    );
    assert_eq!(
        scheduler.len(),
        0,
        "a cancelled sweep must not have walked the store"
    );
    let text = metrics.encode()?;
    assert!(
        text.lines()
            .any(|l| l == "decdn_dht_republish_seed_store_walk_failures_total 0"),
        "a shutdown is not a store-walk degradation:\n{text}"
    );
    Ok(())
}

/// The `.meta` read blocks on `gate`, then panics: the injection point for
/// the walk-panic path. Under the origin-only policy the ownership probe is
/// the only origin call a sweep makes, and the `.meta` read is that probe;
/// the gate makes the panic's timing deterministic so a test can queue a
/// second pass behind the first before either fires.
#[derive(Debug)]
struct PanickingSizeOrigin {
    gate: Arc<tokio::sync::Semaphore>,
}

impl decdn_cache::Origin for PanickingSizeOrigin {
    fn kind(&self) -> decdn_cache::OriginKind {
        decdn_cache::OriginKind::Filesystem
    }

    fn read_prefix(
        &self,
        _key: &str,
        _max: u64,
    ) -> std::pin::Pin<
        Box<
            dyn Future<Output = Result<Option<bytes::Bytes>, decdn_cache::OriginPullError>>
                + Send
                + '_,
        >,
    > {
        let gate = Arc::clone(&self.gate);
        Box::pin(async move {
            let _permit = gate.acquire().await;
            panic!("synthetic walk panic");
        })
    }

    fn read_range(
        &self,
        _key: &str,
        _req: decdn_cache::OriginRangeRequest,
    ) -> std::pin::Pin<
        Box<
            dyn Future<Output = Result<decdn_cache::OriginRangeFetch, decdn_cache::OriginPullError>>
                + Send
                + '_,
        >,
    > {
        Box::pin(async { Ok(decdn_cache::OriginRangeFetch::NotFound) })
    }
}

/// A panic inside the walk must not discard a queued pass (#1814): the
/// worker observes it as a failed join, meters it, and takes its normal
/// release path — so the queued request still runs, and the slot ends
/// idle rather than stranded.
#[tokio::test]
async fn a_panicking_walk_consumes_the_queued_pass_and_releases_the_slot() -> anyhow::Result<()> {
    use std::sync::atomic::Ordering;

    let tmp = tempfile::tempdir()?;
    let payload: &[u8] = b"panic-sweep";
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let cache = decdn_cache::CacheEngine::open(
        tmp.path(),
        vec![decdn_cache::test_util::root(Arc::new(
            PanickingSizeOrigin {
                gate: Arc::clone(&gate),
            },
        ))],
        16,
    )
    .await?;
    cache.insert_blob(payload.to_vec()).await?;

    let scheduler = Arc::new(RepublishScheduler::new());
    let metrics = Arc::new(crate::metrics::Metrics::new());
    let state = Arc::new(std::sync::atomic::AtomicU8::new(SWEEP_IDLE));
    let shutdown = CancellationToken::new();
    let slot = SweepSlot {
        state: &state,
        cache: &cache,
        scheduler: &scheduler,
        metrics: &metrics,
        shutdown: &shutdown,
        // Origin-only, so the walk puts the stored hash to `size` — the
        // gate-then-panic injection point.
        relay_foreign_namespaces: false,
    };

    // First lag claims the slot synchronously; its walk blocks on the
    // gate inside `size`. Second lag queues behind it — deterministic,
    // because the walk cannot finish until the gate opens.
    spawn_lag_sweep(&slot);
    assert_eq!(state.load(Ordering::Acquire), SWEEP_RUNNING);
    spawn_lag_sweep(&slot);
    assert_eq!(state.load(Ordering::Acquire), SWEEP_QUEUED);

    // Open the gate for both passes. The first panics; the worker must
    // consume the queued request and run the second, which panics too —
    // two metered panics prove the queued pass ran rather than being
    // discarded.
    gate.add_permits(2);
    for _ in 0..80 {
        tokio::time::sleep(Duration::from_millis(25)).await;
        if state.load(Ordering::Acquire) == SWEEP_IDLE {
            break;
        }
    }
    assert_eq!(
        state.load(Ordering::Acquire),
        SWEEP_IDLE,
        "the slot must recover after a panicking walk"
    );
    let text = metrics.encode()?;
    assert!(
        text.lines()
            .any(|l| l == "decdn_dht_republish_lag_sweep_panics_total 2"),
        "both passes must run and both panics must count:\n{text}"
    );
    Ok(())
}

#[test]
fn superseded_entry_does_not_drain_twice() {
    // The sweep-vs-eager and sweep-vs-tick races both end in this shape:
    // one hash, two queue entries, the superseded one already overdue. Only
    // the authoritative due time may drain; resurrecting the stale entry
    // buys a spurious republish.
    //
    // The state is built directly rather than through
    // seed-then-reschedule: both due times are drawn from jitter, so the
    // natural path cannot guarantee the stale entry is the overdue one,
    // and a test that only sometimes reaches the check proves nothing.
    let s = RepublishScheduler::new();
    let hash = h(1);
    let now = now_us();
    let stale_due = now.saturating_sub(1_000_000);
    let live_due = now.saturating_add(3_600_000_000);
    {
        let (mut queue, mut scheduled) = (s.queue.lock().unwrap(), s.scheduled.lock().unwrap());
        scheduled.insert(hash, live_due);
        queue.push(hash, stale_due);
        queue.push(hash, live_due);
    }

    assert!(
        s.drain_due(now).is_empty(),
        "the superseded entry must not drain"
    );
    assert_eq!(s.len(), 1, "and must not clear the live entry either");
    assert_eq!(
        s.drain_due(live_due),
        vec![hash],
        "the live entry still drains at its own due time"
    );
    assert!(s.is_empty());
}

#[test]
fn unscheduled_tombstone_is_not_resurrected_by_a_later_seed() {
    // Evict-then-re-cache. `unschedule` cannot remove the queue entry, so
    // the tombstone must not drain the freshly scheduled hash ahead of its
    // own due time.
    let s = RepublishScheduler::new();
    let hash = h(2);
    s.seed_cold_start(std::iter::once(hash));
    let tombstone_due = s
        .scheduled
        .lock()
        .unwrap()
        .get(&hash)
        .copied()
        .expect("seeded hash has a due time");
    s.unschedule(&hash);
    assert!(s.is_empty(), "unschedule clears the live entry");

    // Re-cached, scheduled strictly later than the tombstone.
    let fresh_due = tombstone_due.saturating_add(1);
    {
        let (mut queue, mut scheduled) = (s.queue.lock().unwrap(), s.scheduled.lock().unwrap());
        scheduled.insert(hash, fresh_due);
        queue.push(hash, fresh_due);
    }

    assert!(
        s.drain_due(tombstone_due).is_empty(),
        "the tombstone must not drain the re-scheduled hash early"
    );
    assert_eq!(s.len(), 1);
}

#[test]
fn seed_cold_start_empty_input_is_noop() {
    let s = RepublishScheduler::new();
    let n = s.seed_cold_start(std::iter::empty::<ContentHash>());
    assert_eq!(n, 0);
    assert!(s.is_empty());
}

#[test]
fn steady_state_jitter_in_window() {
    // Drawing 100 steady-state offsets must all land in
    // [STEADY_STATE_MIN, STEADY_STATE_MAX].
    let lo = u64::try_from(STEADY_STATE_MIN.as_micros()).unwrap();
    let hi = u64::try_from(STEADY_STATE_MAX.as_micros()).unwrap();
    for _ in 0..100 {
        let j = jitter_us(STEADY_STATE_MIN, STEADY_STATE_MAX);
        assert!((lo..=hi).contains(&j), "offset {j} outside [{lo}, {hi}]");
    }
}

/// A panic under either scheduler guard poisons a sticky `Mutex`. The
/// scheduler must keep scheduling and draining afterwards: an inert
/// scheduler stops advertising every hash the node holds while every
/// liveness signal stays green.
#[test]
fn a_poisoned_lock_does_not_wedge_the_scheduler() {
    use std::panic::{AssertUnwindSafe, catch_unwind};

    let s = RepublishScheduler::new();
    let poisoned = catch_unwind(AssertUnwindSafe(|| {
        let _queue = s.queue.lock().unwrap();
        let _scheduled = s.scheduled.lock().unwrap();
        panic!("poison both scheduler locks while holding the guards");
    }));
    assert!(poisoned.is_err());
    assert!(s.queue.is_poisoned());
    assert!(s.scheduled.is_poisoned());

    // Schedule in the past so the drain is deterministic.
    s.schedule_with_offset(h(1), 0);
    assert_eq!(s.len(), 1);
    assert!(!s.is_empty());
    assert_eq!(s.drain_due(now_us().saturating_add(1)), vec![h(1)]);
    assert_eq!(s.len(), 0);

    // Unschedule still reaches the map through the poisoned guard.
    s.schedule_with_offset(h(2), 0);
    s.unschedule(&h(2));
    assert!(s.drain_due(now_us().saturating_add(1)).is_empty());
}

#[test]
fn entry_ordering_is_due_us_first() {
    // BinaryHeap with Reverse wrapper should yield earliest due_us
    // first. Verify the underlying Ord directly.
    let a = Entry {
        due_us: 100,
        hash: h(2),
    };
    let b = Entry {
        due_us: 50,
        hash: h(1),
    };
    assert!(b < a);
}

/// A partial holder of more runs of blocks than a record names publishes its
/// largest runs, in a record that decodes. Every run it names is one it holds.
#[tokio::test]
async fn a_fragmented_holders_record_names_its_largest_runs() -> anyhow::Result<()> {
    let group = decdn_bao_range::CHUNK_GROUP_BYTES;
    let _blocks = decdn_protocol::override_discovery_block_bytes_for_test(group);
    // Runs of one block, then as many of two as a record names, each with a
    // hole after it.
    let max = u64::try_from(decdn_protocol::coverage::MAX_COVERAGE_RANGES)?;
    let small = (0..4).map(|i| 2 * i..2 * i + 1);
    let large = (0..max).map(|i| 8 + 3 * i..10 + 3 * i);
    let held: Vec<std::ops::Range<u64>> = small.chain(large.clone()).collect();
    let total = (8 + 3 * max) * group;
    let (root, plaintext, outboard) = synth_blob(usize::try_from(total)?);
    let hash = decdn_cache::Hash::from(root);

    let tmp = tempfile::tempdir()?;
    let cache = decdn_cache::CacheEngine::open(tmp.path(), vec![], 16).await?;
    for run in &held {
        let (off, len) = (run.start * group, (run.end - run.start) * group);
        let (_, ranges, bao) = bao_for(root, &plaintext, outboard.clone(), off, len, total);
        cache.admit_bao(hash, ranges, bao).await?;
    }
    let proof = decdn_bao_range::encode_outboard(plaintext.as_slice(), total)?.size_proof;
    anyhow::ensure!(cache.keep_size_proof(hash, total, &proof).await);
    assert_eq!(cache.coverage(hash).await?.ranges(), held);

    let coverage = fetch_coverage(&cache, ContentHash::from_bytes(root)).await;
    assert_eq!(coverage.ranges(), large.collect::<Vec<_>>());
    let wire = postcard::to_allocvec(&coverage)?;
    let decoded: Coverage = postcard::from_bytes(&wire)?;
    assert_eq!(decoded, coverage, "the record's coverage decodes");
    Ok(())
}

/// A participating set that holds every id but this node's own, until
/// [`Joinable::join`].
#[derive(Debug)]
struct Joinable {
    own: NodeId,
    joined: std::sync::atomic::AtomicBool,
}

impl ParticipatingSet for Joinable {
    fn is_active(&self, node_id: &NodeId) -> bool {
        *node_id != self.own || self.joined.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn is_operator_node(&self, _: &alloy::primitives::Address, _: &NodeId) -> bool {
        false
    }

    // The drain path reads only `is_active`.
    fn active_nodes(&self) -> Vec<NodeId> {
        Vec::new()
    }
}

/// A loopback endpoint with no relay and no discovery.
async fn loopback_endpoint(
    secret: iroh::SecretKey,
    alpns: Vec<Vec<u8>>,
) -> anyhow::Result<(iroh::Endpoint, std::net::SocketAddr)> {
    use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
    let ep = iroh::Endpoint::builder(iroh::endpoint::presets::Minimal)
        .secret_key(secret)
        .alpns(alpns)
        .relay_mode(iroh::RelayMode::Disabled)
        .bind_addr(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0))
        .map_err(|e| anyhow::anyhow!("bind_addr: {e}"))?
        .bind()
        .await
        .map_err(|e| anyhow::anyhow!("bind: {e}"))?;
    let addr = ep
        .bound_sockets()
        .into_iter()
        .find(SocketAddr::is_ipv4)
        .ok_or_else(|| anyhow::anyhow!("no IPv4 bound socket"))?;
    Ok((ep, addr))
}

/// A bare `cdn/dht/v1` endpoint that counts the connections it accepts.
async fn counting_peer() -> anyhow::Result<(
    iroh::Endpoint,
    std::net::SocketAddr,
    Arc<std::sync::atomic::AtomicUsize>,
    tokio::task::JoinHandle<()>,
)> {
    let (ep, addr) = loopback_endpoint(
        iroh::SecretKey::generate(),
        vec![decdn_protocol::ALPN_DHT.to_vec()],
    )
    .await?;
    let accepted = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let task = {
        let (ep, accepted) = (ep.clone(), Arc::clone(&accepted));
        tokio::spawn(async move {
            while let Some(incoming) = ep.accept().await {
                if let Ok(connecting) = incoming.accept()
                    && connecting.await.is_ok()
                {
                    accepted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                }
            }
        })
    };
    Ok((ep, addr, accepted, task))
}

/// #3212: a drain cycle of a node that does not participate sends no batch
/// and still reschedules each held hash. After the node joins, the next due
/// cycle sends.
#[tokio::test(flavor = "multi_thread")]
async fn a_drain_cycle_of_a_non_participant_sends_no_batch() -> anyhow::Result<()> {
    use std::sync::atomic::Ordering;

    // The routing peer counts the connections it accepts: any batch to it
    // opens one.
    let (peer_ep, peer_addr, accepted, accept_task) = counting_peer().await?;
    let await_accepted = |want: usize| {
        let accepted = Arc::clone(&accepted);
        async move {
            for _ in 0..200 {
                if accepted.load(Ordering::SeqCst) >= want {
                    return true;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            false
        }
    };

    let secret = iroh::SecretKey::generate();
    let self_id = secret.public();
    let own = NodeId::from_bytes(*self_id.as_bytes());
    let (ep, _) = loopback_endpoint(secret, vec![]).await?;
    // Loopback has no discovery: one direct dial teaches the endpoint the
    // peer's path, so a dial by id alone resolves.
    let _path = ep
        .connect(
            EndpointAddr::new(peer_ep.id()).with_ip_addr(peer_addr),
            decdn_protocol::ALPN_DHT,
        )
        .await?;
    assert!(await_accepted(1).await);

    let mut table = RoutingTable::new(own);
    table.insert(NodeId::from_bytes(*peer_ep.id().as_bytes()));
    let routing = Arc::new(Mutex::new(table));
    let cache_dir = tempfile::tempdir()?;
    let cache = decdn_cache::CacheEngine::open(cache_dir.path(), vec![], 16).await?;
    let blob = cache.insert_blob(b"tick-batch".to_vec()).await?;
    let hash = ContentHash::from_bytes(*blob.as_bytes());
    let attestations = crate::dht::attestation::test_support::self_signing();
    assert!(attestations.keep(
        *hash.as_bytes(),
        crate::dht::attestation::test_support::attest(*hash.as_bytes())
    ));
    let set = Arc::new(Joinable {
        own,
        joined: std::sync::atomic::AtomicBool::new(false),
    });
    let scheduler = Arc::new(RepublishScheduler::new());
    scheduler.schedule_with_offset(hash, 0);
    // The cache's own sender stays open: the test sends no insert event.
    let (_inserts_tx, inserts_rx) = broadcast::channel::<iroh_blobs::Hash>(1);
    let stop = CancellationToken::new();
    let task = tokio::spawn(run_republish(
        Connections::with_options(ep.clone(), decdn_protocol::ALPN_DHT, None, None),
        self_id,
        Arc::clone(&routing),
        Arc::clone(&set) as Arc<dyn ParticipatingSet>,
        Arc::clone(&scheduler),
        cache,
        attestations,
        true,
        Arc::new(crate::metrics::Metrics::new()),
        inserts_rx,
        stop.clone(),
    ));

    // The due hash drains on the first tick and goes back to a steady-state
    // due time: a drained hash is no longer due now.
    let rescheduled = async {
        for _ in 0..200 {
            if scheduler.len() == 1 && plan_now_is_empty(&scheduler) {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        false
    };
    assert!(rescheduled.await, "the cycle reschedules the held hash");
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        accepted.load(Ordering::SeqCst),
        1,
        "a non-participant sends no batch"
    );

    set.joined.store(true, std::sync::atomic::Ordering::SeqCst);
    scheduler.schedule_with_offset(hash, 0);
    assert!(
        await_accepted(2).await,
        "after the join, the next due cycle sends its batch"
    );

    stop.cancel();
    let _ = task.await;
    accept_task.abort();
    ep.close().await;
    peer_ep.close().await;
    Ok(())
}

/// Whether no hash in `s` is due now.
fn plan_now_is_empty(s: &RepublishScheduler) -> bool {
    let now = now_us();
    s.scheduled
        .lock()
        .unwrap()
        .values()
        .all(|&due_us| due_us > now)
}

/// The `(hash, coverage)` pairs of one `BatchStore`.
type Batch = Vec<(ContentHash, Coverage)>;

/// What a [`RecordingPeer`] answers a `BatchStore` with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Answer {
    /// It accepts every record.
    Accept,
    /// It rejects every record.
    Reject,
    /// It reads the request and never replies.
    Never,
}

/// A bare `cdn/dht/v1` peer that keeps every record a `BatchStore` carries, in
/// arrival order, and when each batch arrived.
struct RecordingPeer {
    ep: iroh::Endpoint,
    addr: std::net::SocketAddr,
    /// Streams the peer accepted.
    streams: Arc<std::sync::atomic::AtomicUsize>,
    batches: Arc<Mutex<Vec<(std::time::Instant, Batch)>>>,
    task: tokio::task::JoinHandle<()>,
}

impl RecordingPeer {
    async fn start(answer: Answer) -> anyhow::Result<Self> {
        let (ep, addr) = loopback_endpoint(
            iroh::SecretKey::generate(),
            vec![decdn_protocol::ALPN_DHT.to_vec()],
        )
        .await?;
        let streams = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let batches = Arc::new(Mutex::new(Vec::new()));
        let task = {
            let (ep, streams, batches) = (ep.clone(), Arc::clone(&streams), Arc::clone(&batches));
            tokio::spawn(async move {
                while let Some(incoming) = ep.accept().await {
                    let Ok(conn) = incoming.await else { continue };
                    let (streams, batches) = (Arc::clone(&streams), Arc::clone(&batches));
                    tokio::spawn(async move {
                        while let Ok((send, recv)) = conn.accept_bi().await {
                            streams.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                            tokio::spawn(Self::serve(send, recv, answer, Arc::clone(&batches)));
                        }
                    });
                }
            })
        };
        Ok(Self {
            ep,
            addr,
            streams,
            batches,
            task,
        })
    }

    async fn serve(
        mut send: iroh::endpoint::SendStream,
        mut recv: iroh::endpoint::RecvStream,
        answer: Answer,
        batches: Arc<Mutex<Vec<(std::time::Instant, Batch)>>>,
    ) {
        let frame = decdn_protocol::read_frame(&mut recv, decdn_protocol::MAX_DHT_FRAME)
            .await
            .unwrap();
        let (msg, _) =
            decdn_protocol::decode_message::<decdn_protocol::DhtMessage>(&frame).unwrap();
        if let decdn_protocol::DhtMessage::BatchStore(req) = msg {
            let results = vec![answer == Answer::Accept; req.entries.len()];
            let batch = req.entries.into_iter().map(|(h, c, _)| (h, c)).collect();
            batches
                .lock()
                .unwrap()
                .push((std::time::Instant::now(), batch));
            if answer != Answer::Never {
                let ack =
                    decdn_protocol::DhtMessage::BatchStoreAck(decdn_protocol::BatchStoreAck {
                        results,
                    });
                let payload = decdn_protocol::encode_message(&ack).unwrap();
                decdn_protocol::write_frame(&mut send, &payload)
                    .await
                    .unwrap();
                send.finish().unwrap();
                return;
            }
        }
        // Hold the stream open, so the requester waits out its own timeout.
        std::future::pending::<()>().await;
    }

    fn id(&self) -> NodeId {
        NodeId::from_bytes(*self.ep.id().as_bytes())
    }

    fn batches(&self) -> Vec<Batch> {
        let batches = self.batches.lock().unwrap();
        batches.iter().map(|(_, batch)| batch.clone()).collect()
    }

    /// The time between one batch and the next, in arrival order.
    fn gaps(&self) -> Vec<Duration> {
        let batches = self.batches.lock().unwrap();
        batches.windows(2).map(|w| w[1].0 - w[0].0).collect()
    }

    /// The coverage this peer holds for `hash`, once a batch carried it.
    fn coverage_of(&self, hash: &ContentHash) -> Option<Coverage> {
        self.batches()
            .into_iter()
            .flatten()
            .find(|(h, _)| h == hash)
            .map(|(_, coverage)| coverage)
    }

    async fn stop(self) {
        self.task.abort();
        self.ep.close().await;
    }
}

/// A publisher's endpoint that knows the path of each of `peers`, so a dial by
/// id alone resolves: loopback has no discovery.
async fn publisher_endpoint(peers: &[&RecordingPeer]) -> anyhow::Result<iroh::Endpoint> {
    let (ep, _) = loopback_endpoint(iroh::SecretKey::generate(), vec![]).await?;
    for peer in peers {
        let addr = EndpointAddr::new(peer.ep.id()).with_ip_addr(peer.addr);
        ep.connect(addr, decdn_protocol::ALPN_DHT)
            .await?
            .close(0u32.into(), b"path learned");
    }
    Ok(ep)
}

fn dht_conns(ep: &iroh::Endpoint) -> Connections {
    Connections::with_options(ep.clone(), decdn_protocol::ALPN_DHT, None, None)
}

/// An attestation store with a live attestation for each of `hashes`.
fn attesting(hashes: &[ContentHash]) -> Arc<Attestations> {
    let attestations = crate::dht::attestation::test_support::self_signing();
    for hash in hashes {
        let attestation = crate::dht::attestation::test_support::attest(*hash.as_bytes());
        assert!(attestations.keep(*hash.as_bytes(), attestation));
    }
    attestations
}

/// The real [`run_republish`] loop of a participating node over `cache`, with
/// `peers` as its whole routing table.
struct Loop {
    ep: iroh::Endpoint,
    /// Kept open: a closed channel ends the loop.
    _inserts: broadcast::Sender<iroh_blobs::Hash>,
    scheduler: Arc<RepublishScheduler>,
    attestations: Arc<Attestations>,
    metrics: Arc<crate::metrics::Metrics>,
    stop: CancellationToken,
    task: tokio::task::JoinHandle<()>,
}

impl Loop {
    /// Start the loop once `seed` has filled the scheduler and queued insert
    /// events. Every hash of `attested` has a live attestation.
    async fn start(
        cache: &decdn_cache::CacheEngine,
        peers: &[&RecordingPeer],
        attested: &[ContentHash],
        seed: impl FnOnce(&RepublishScheduler, &broadcast::Sender<iroh_blobs::Hash>),
    ) -> anyhow::Result<Self> {
        let ep = publisher_endpoint(peers).await?;
        let self_id = ep.id();
        let mut table = RoutingTable::new(NodeId::from_bytes(*self_id.as_bytes()));
        for peer in peers {
            table.insert(peer.id());
        }
        let attestations = attesting(attested);
        let scheduler = Arc::new(RepublishScheduler::new());
        let (inserts, inserts_rx) = broadcast::channel(1024);
        seed(&scheduler, &inserts);
        let stop = CancellationToken::new();
        let metrics = Arc::new(crate::metrics::Metrics::new());
        let task = tokio::spawn(run_republish(
            dht_conns(&ep),
            self_id,
            Arc::new(Mutex::new(table)),
            Arc::new(AllParticipating),
            Arc::clone(&scheduler),
            cache.clone(),
            Arc::clone(&attestations),
            true,
            Arc::clone(&metrics),
            inserts_rx,
            stop.clone(),
        ));
        Ok(Self {
            ep,
            _inserts: inserts,
            scheduler,
            attestations,
            metrics,
            stop,
            task,
        })
    }

    async fn stop(self) {
        self.stop.cancel();
        let _ = self.task.await;
        self.ep.close().await;
    }
}

/// Poll `done` for up to 30 s.
async fn eventually(done: impl Fn() -> bool) -> bool {
    for _ in 0..600 {
        if done() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    false
}

/// Insert `n` distinct blobs into `cache`, and return their hashes.
async fn insert_blobs(
    cache: &decdn_cache::CacheEngine,
    n: usize,
) -> anyhow::Result<Vec<ContentHash>> {
    let mut hashes = Vec::with_capacity(n);
    for i in 0..n {
        let hash = cache.insert_blob(format!("blob-{i}").into_bytes()).await?;
        hashes.push(ContentHash::from_bytes(*hash.as_bytes()));
    }
    Ok(hashes)
}

/// A receiver that accepts each stream and never answers holds a request for
/// the whole [`client::DHT_CLIENT_TIMEOUT`]. The loop does not wait for it: the
/// second cycle of a backlog reaches a live receiver before that timeout ends
/// the first one.
#[tokio::test(flavor = "multi_thread")]
async fn a_silent_receiver_does_not_delay_the_next_cycle() -> anyhow::Result<()> {
    let silent = RecordingPeer::start(Answer::Never).await?;
    let live = RecordingPeer::start(Answer::Accept).await?;
    let cache_dir = tempfile::tempdir()?;
    let cache = decdn_cache::CacheEngine::open(cache_dir.path(), vec![], 16).await?;
    let hashes = insert_blobs(&cache, RECEIVER_CYCLE_CAP + 1).await?;

    let publisher = Loop::start(&cache, &[&silent, &live], &hashes, |scheduler, _| {
        for hash in &hashes {
            place(scheduler, *hash, now_us() - micros(COLD_START_MAX));
        }
    })
    .await?;

    assert!(eventually(|| live.batches().len() == 2).await);
    let gaps = live.gaps();
    assert!(gaps[0] < client::DHT_CLIENT_TIMEOUT * 3 / 4, "{gaps:?}");
    assert!(
        silent.streams.load(std::sync::atomic::Ordering::SeqCst) > 0,
        "the silent receiver was asked too"
    );
    let sizes: Vec<usize> = live.batches().iter().map(Vec::len).collect();
    assert_eq!(sizes, [RECEIVER_CYCLE_CAP, 1]);

    publisher.stop().await;
    silent.stop().await;
    live.stop().await;
    Ok(())
}

/// A backlog of two full batches reaches a receiver a cycle apart, not one
/// tick apart, and the metric says how late the loop runs until it caught up.
#[tokio::test(flavor = "multi_thread")]
async fn the_loop_waits_out_the_spacing_between_cycles() -> anyhow::Result<()> {
    let live = RecordingPeer::start(Answer::Accept).await?;
    let cache_dir = tempfile::tempdir()?;
    let cache = decdn_cache::CacheEngine::open(cache_dir.path(), vec![], 16).await?;
    let hashes = insert_blobs(&cache, 2 * RECEIVER_CYCLE_CAP).await?;
    let publisher = Loop::start(&cache, &[&live], &hashes, |scheduler, _| {
        for hash in &hashes {
            place(scheduler, *hash, now_us() - micros(COLD_START_MAX));
        }
    })
    .await?;

    // The drain itself waits, not only the sending: the second half stays
    // overdue for a cycle. Watch the backlog shrink rather than the batches,
    // which arrive a dial and a build later.
    let backlog_at_most = async |n: usize| {
        while overdue_in(&publisher.scheduler) > n {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        std::time::Instant::now()
    };
    let lag = || -> u64 {
        metric(&publisher.metrics, "decdn_dht_republish_lag_seconds")
            .parse()
            .unwrap()
    };
    let first = backlog_at_most(RECEIVER_CYCLE_CAP).await;
    assert!(eventually(|| lag() >= COLD_START_MAX.as_secs()).await);
    let second = backlog_at_most(0).await;
    assert!(second - first >= Duration::from_millis(1_400));
    assert!(eventually(|| lag() == 0).await);

    assert!(eventually(|| live.batches().len() >= 2).await);
    let gaps = live.gaps();
    assert!(gaps[0] >= Duration::from_millis(1_500), "{gaps:?}");

    publisher.stop().await;
    live.stop().await;
    Ok(())
}

/// How many hashes of `s` are due.
fn overdue_in(s: &RepublishScheduler) -> usize {
    let now = now_us();
    let scheduled = s.scheduled.lock().unwrap();
    scheduled.values().filter(|&&due_us| due_us <= now).count()
}

/// A new hash that its only receiver rejects comes back within minutes. It
/// does not wait for an ordinary republish.
#[tokio::test(flavor = "multi_thread")]
async fn a_new_hash_no_receiver_accepts_is_due_again_soon() -> anyhow::Result<()> {
    let refusing = RecordingPeer::start(Answer::Reject).await?;
    let cache_dir = tempfile::tempdir()?;
    let cache = decdn_cache::CacheEngine::open(cache_dir.path(), vec![], 16).await?;
    let hash = insert_blobs(&cache, 1).await?[0];
    let publisher = Loop::start(&cache, &[&refusing], &[hash], |_, inserts| {
        inserts
            .send(iroh_blobs::Hash::from_bytes(*hash.as_bytes()))
            .unwrap();
    })
    .await?;

    assert!(eventually(|| !refusing.batches().is_empty()).await);
    let retry_by = now_us() + 3 * micros(RETRY_BASE);
    let scheduler = Arc::clone(&publisher.scheduler);
    assert!(
        eventually(|| due_of(&scheduler, hash).is_some_and(|due| due < retry_by)).await,
        "due {:?}, now {}",
        due_of(&scheduler, hash),
        now_us()
    );
    assert!(!scheduler.is_announced(&hash));

    publisher.stop().await;
    refusing.stop().await;
    Ok(())
}

/// A new hash does not wait behind a backlog of overdue records: it is in the
/// first batch a receiver gets.
#[tokio::test(flavor = "multi_thread")]
async fn an_inserted_hash_goes_ahead_of_an_overdue_backlog() -> anyhow::Result<()> {
    let live = RecordingPeer::start(Answer::Accept).await?;
    let cache_dir = tempfile::tempdir()?;
    let cache = decdn_cache::CacheEngine::open(cache_dir.path(), vec![], 16).await?;
    let hashes = insert_blobs(&cache, RECEIVER_CYCLE_CAP + 2).await?;
    let (inserted, overdue) = hashes.split_first().unwrap();

    let publisher = Loop::start(&cache, &[&live], &hashes, |scheduler, inserts| {
        for hash in overdue {
            place(scheduler, *hash, now_us() - micros(COLD_START_MAX));
        }
        inserts
            .send(iroh_blobs::Hash::from_bytes(*inserted.as_bytes()))
            .unwrap();
    })
    .await?;

    assert!(eventually(|| !live.batches().is_empty()).await);
    let first = live.batches().swap_remove(0);
    assert_eq!(first.len(), RECEIVER_CYCLE_CAP);
    assert!(
        first.iter().any(|(hash, _)| hash == inserted),
        "the new hash is in the first batch"
    );

    publisher.stop().await;
    live.stop().await;
    Ok(())
}

/// A [`Publisher`] over `ep` and `cache` that holds a live attestation for
/// each of `attested`.
fn publisher_over(
    ep: &iroh::Endpoint,
    cache: &decdn_cache::CacheEngine,
    attested: &[ContentHash],
) -> Publisher {
    Publisher {
        conns: dht_conns(ep),
        self_node_id: NodeId::from_bytes(*ep.id().as_bytes()),
        cache: cache.clone(),
        attestations: attesting(attested),
        scheduler: Arc::new(RepublishScheduler::new()),
        metrics: Arc::new(crate::metrics::Metrics::new()),
        gate: SendGate::default(),
    }
}

/// Publish `hashes` to each of `peers`, each hash scheduled a steady-state gap
/// away as [`run_republish`] leaves it.
async fn publish_to(p: &Publisher, peers: &[&RecordingPeer], hashes: &[ContentHash]) {
    for hash in hashes {
        p.scheduler.schedule_steady(*hash);
    }
    let groups = peers.iter().map(|p| (p.id(), hashes.to_vec())).collect();
    p.publish(hashes.to_vec(), groups).await;
}

/// Whether `hash` waits for a retry rather than for an ordinary republish.
fn retries(p: &Publisher, hash: ContentHash) -> bool {
    due_of(&p.scheduler, hash).unwrap() < now_us() + micros(STEADY_STATE_MIN) / 2
}

/// A hash the node serves no block of leaves the batch, and a set of only such
/// hashes sends nothing: the record would advertise nothing a requester can
/// fetch. No receiver refused it, so it is not retried.
#[tokio::test(flavor = "multi_thread")]
async fn a_batch_leaves_out_a_hash_with_empty_coverage() -> anyhow::Result<()> {
    let live = RecordingPeer::start(Answer::Accept).await?;
    let ep = publisher_endpoint(&[&live]).await?;
    let cache_dir = tempfile::tempdir()?;
    let cache = decdn_cache::CacheEngine::open(cache_dir.path(), vec![], 16).await?;
    let held = insert_blobs(&cache, 1).await?[0];
    let absent = h(0xA5);
    let p = publisher_over(&ep, &cache, &[held, absent]);

    publish_to(&p, &[&live], &[absent]).await;
    assert!(live.batches().is_empty(), "no block to advertise, no batch");

    publish_to(&p, &[&live], &[absent, held]).await;
    assert_eq!(live.batches(), vec![vec![(held, Coverage::full(1))]]);
    assert!(p.scheduler.is_announced(&held));
    assert!(!p.scheduler.is_announced(&absent));
    assert!(!retries(&p, held));
    assert!(!retries(&p, absent));

    ep.close().await;
    live.stop().await;
    Ok(())
}

/// One receiver that accepts a record is enough: the hash is announced and
/// waits for its republish, and the metric counts the accepted record alone.
/// Without one, or with an empty routing table, the hash is retried.
#[tokio::test(flavor = "multi_thread")]
async fn a_hash_is_retried_only_when_no_receiver_accepts_it() -> anyhow::Result<()> {
    let live = RecordingPeer::start(Answer::Accept).await?;
    let refusing = RecordingPeer::start(Answer::Reject).await?;
    let ep = publisher_endpoint(&[&live, &refusing]).await?;
    let cache_dir = tempfile::tempdir()?;
    let cache = decdn_cache::CacheEngine::open(cache_dir.path(), vec![], 16).await?;
    let hashes = insert_blobs(&cache, 3).await?;
    let (both, refused, unsent) = (hashes[0], hashes[1], hashes[2]);
    let p = publisher_over(&ep, &cache, &hashes);

    publish_to(&p, &[&live, &refusing], &[both]).await;
    assert!(p.scheduler.is_announced(&both));
    assert!(!retries(&p, both));
    assert_eq!(metric(&p.metrics, "decdn_dht_store_published_total"), "1");

    publish_to(&p, &[&refusing], &[refused]).await;
    assert!(!p.scheduler.is_announced(&refused));
    assert!(retries(&p, refused));

    publish_to(&p, &[], &[unsent]).await;
    assert!(retries(&p, unsent));
    assert_eq!(metric(&p.metrics, "decdn_dht_store_published_total"), "1");

    ep.close().await;
    live.stop().await;
    refusing.stop().await;
    Ok(())
}

/// Two cycles whose records are ready at the same moment do not reach a
/// receiver together: that would pass its per-peer burst.
#[tokio::test(flavor = "multi_thread")]
async fn cycles_that_are_ready_together_send_apart() -> anyhow::Result<()> {
    let live = RecordingPeer::start(Answer::Accept).await?;
    let ep = publisher_endpoint(&[&live]).await?;
    let cache_dir = tempfile::tempdir()?;
    let cache = decdn_cache::CacheEngine::open(cache_dir.path(), vec![], 16).await?;
    let hashes = insert_blobs(&cache, 2).await?;
    let p = publisher_over(&ep, &cache, &hashes);

    let peers = [&live];
    tokio::join!(
        publish_to(&p, &peers, &hashes[..1]),
        publish_to(&p, &peers, &hashes[1..]),
    );

    let gaps = live.gaps();
    assert_eq!(gaps.len(), 1);
    assert!(gaps[0] >= Duration::from_millis(1_500), "{gaps:?}");

    ep.close().await;
    live.stop().await;
    Ok(())
}

/// Content the node's own origin holds is advertised without a cached copy:
/// the node serves every block of it, so its record covers every block. Tiny
/// blocks stand in for a large blob.
#[tokio::test]
async fn an_origin_held_hash_publishes_full_coverage() -> anyhow::Result<()> {
    let _blocks = decdn_protocol::override_discovery_block_bytes_for_test(1024);
    let payload: &'static [u8] = &[0x5A; 3 * 1024];
    let live = RecordingPeer::start(Answer::Accept).await?;
    let ep = publisher_endpoint(&[&live]).await?;
    let cache_dir = tempfile::tempdir()?;
    let cache =
        decdn_cache::CacheEngine::open(cache_dir.path(), vec![stub_origin(payload, true)], 16)
            .await?;
    cache.rescan_origins().await;
    let origin_only = decdn_cache::Hash::new(payload);
    assert!(!cache.has(origin_only).await?, "not in the store");
    let hash = ContentHash::from_bytes(*origin_only.as_bytes());

    publish_to(&publisher_over(&ep, &cache, &[hash]), &[&live], &[hash]).await;

    assert_eq!(live.coverage_of(&hash), Some(Coverage::full(3)));

    ep.close().await;
    live.stop().await;
    Ok(())
}

/// A due hash whose partial covers no whole discovery block leaves the
/// schedule, since there is nothing to announce, and keeps its attestation,
/// since the node still serves its bytes.
#[tokio::test(flavor = "multi_thread")]
async fn a_small_partial_leaves_the_schedule_and_keeps_its_attestation() -> anyhow::Result<()> {
    let cache_dir = tempfile::tempdir()?;
    let cache = decdn_cache::CacheEngine::open(cache_dir.path(), vec![], 16).await?;
    let group = decdn_bao_range::CHUNK_GROUP_BYTES;
    let total = 4 * group;
    let (root, plaintext, outboard) = synth_blob(usize::try_from(total)?);
    let (hash, ranges, bao) = bao_for(root, &plaintext, outboard, 0, group, total);
    cache.admit_bao(hash, ranges, bao).await?;
    let partial = ContentHash::from_bytes(root);

    let publisher = Loop::start(&cache, &[], &[partial], |scheduler, _| {
        place(scheduler, partial, now_us() - micros(COLD_START_MAX));
    })
    .await?;
    assert!(eventually(|| publisher.scheduler.is_empty()).await);
    // The loop drops the hash from the schedule before it settles its
    // attestation, so wait for the loop to end.
    let attestations = Arc::clone(&publisher.attestations);
    publisher.stop().await;
    let live = attestations
        .live(&root, decdn_cache::ANY_NAMESPACE)
        .expect("still attested");
    // Only a hash in the persistent store comes due.
    assert_eq!(attestations.refresh_due(live.expires_at_us()), vec![root]);
    Ok(())
}

/// A held blob whose attestation is lost asks for a refresh as its publish
/// finds none, with no client request.
#[tokio::test(flavor = "multi_thread")]
async fn a_held_blob_without_an_attestation_asks_for_one() -> anyhow::Result<()> {
    let cache_dir = tempfile::tempdir()?;
    let cache = decdn_cache::CacheEngine::open(cache_dir.path(), vec![], 16).await?;
    let hashes = insert_blobs(&cache, 1).await?;
    let hash = *hashes.first().expect("one blob");
    let attestations =
        Attestations::in_memory(crate::dht::attestation::test_support::verifier(), None);
    assert_eq!(attestation_for(&cache, &attestations, hash).await, None);
    let due = attestations
        .claim_requested(now_us())
        .expect("the hash is queued");
    assert_eq!(due.hash, *hash.as_bytes());
    Ok(())
}

/// Run the loop over one due hash that has a live attestation, until the hash
/// leaves the schedule. Returns the attestations and when the live one expires.
async fn after_a_due_turn(
    cache: &decdn_cache::CacheEngine,
    hash: ContentHash,
) -> anyhow::Result<(Arc<Attestations>, u64)> {
    let publisher = Loop::start(cache, &[], &[hash], |scheduler, _| {
        place(scheduler, hash, now_us() - micros(COLD_START_MAX));
    })
    .await?;
    let attestations = Arc::clone(&publisher.attestations);
    let expiry = attestations
        .live(hash.as_bytes(), decdn_cache::ANY_NAMESPACE)
        .expect("attested")
        .expires_at_us();
    assert!(eventually(|| publisher.scheduler.is_empty()).await);
    // The loop drops the hash from the schedule before it settles its
    // attestation, so wait for the loop to end.
    publisher.stop().await;
    Ok((attestations, expiry))
}

/// A due hash the node holds no byte of leaves the persistent store, and stays
/// live, since garbage collection can still run behind it.
#[tokio::test(flavor = "multi_thread")]
async fn a_due_hash_the_node_lacks_leaves_the_persistent_store() -> anyhow::Result<()> {
    let cache_dir = tempfile::tempdir()?;
    let cache = decdn_cache::CacheEngine::open(cache_dir.path(), vec![], 16).await?;
    let hash = ContentHash::from_bytes([5; 32]);
    let (attestations, expiry) = after_a_due_turn(&cache, hash).await?;
    assert!(attestations.refresh_due(expiry).is_empty());
    assert!(
        attestations
            .live(hash.as_bytes(), decdn_cache::ANY_NAMESPACE)
            .is_some()
    );
    Ok(())
}

/// A due hash the node refuses loses its attestation.
#[tokio::test(flavor = "multi_thread")]
async fn a_due_hash_the_node_refuses_loses_its_attestation() -> anyhow::Result<()> {
    let cache_dir = tempfile::tempdir()?;
    let cache = decdn_cache::CacheEngine::open(cache_dir.path(), vec![], 16).await?;
    let hash = *insert_blobs(&cache, 1).await?.first().expect("one blob");
    cache
        .evict(iroh_blobs::Hash::from_bytes(*hash.as_bytes()))
        .await?;
    let (attestations, _) = after_a_due_turn(&cache, hash).await?;
    assert_eq!(
        attestations.live(hash.as_bytes(), decdn_cache::ANY_NAMESPACE),
        None
    );
    Ok(())
}

/// A store fault at the due time is no proof that the blob is gone: the hash
/// stays scheduled and its attestation stays in the persistent store.
#[tokio::test(flavor = "multi_thread")]
async fn a_store_fault_at_the_due_time_keeps_the_attestation() -> anyhow::Result<()> {
    let cache_dir = tempfile::tempdir()?;
    let cache = decdn_cache::CacheEngine::open(cache_dir.path(), vec![], 16).await?;
    let hash = *insert_blobs(&cache, 1).await?.first().expect("one blob");
    cache.shutdown().await?;
    let publisher = Loop::start(&cache, &[], &[hash], |scheduler, _| {
        place(scheduler, hash, now_us() - micros(COLD_START_MAX));
    })
    .await?;
    // The hash is in no queue while the loop looks at it, so wait until it is
    // back with a later due time.
    let scheduler = &publisher.scheduler;
    let scheduled_again = || scheduler.lag(now_us()) == Duration::ZERO && !scheduler.is_empty();
    assert!(eventually(scheduled_again).await);
    let attestations = Arc::clone(&publisher.attestations);
    publisher.stop().await;
    let live = attestations
        .live(hash.as_bytes(), decdn_cache::ANY_NAMESPACE)
        .expect("still attested");
    assert_eq!(
        attestations.refresh_due(live.expires_at_us()),
        vec![*hash.as_bytes()]
    );
    Ok(())
}
