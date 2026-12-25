use super::*;
use alloy::primitives::B256;

fn client(n: u8) -> B256 {
    B256::from([n; 32])
}

#[test]
fn acquire_increments_and_drop_decrements_both_counters() {
    let state = ShedState::new();
    assert_eq!(state.counts(client(1)), (0, 0));
    assert_eq!(state.node_in_flight(), 0);
    let a = state.acquire(client(1));
    let b = state.acquire(client(1));
    let c = state.acquire(client(2));
    assert_eq!(state.counts(client(1)), (3, 2)); // node=3, client(1)=2
    assert_eq!(state.counts(client(2)), (3, 1));
    // The node-wide accessor matches the first element of `counts`, without
    // needing a client key (it feeds the load-shed in-flight gauge).
    assert_eq!(state.node_in_flight(), 3);
    drop(b);
    assert_eq!(state.counts(client(1)), (2, 1));
    assert_eq!(state.node_in_flight(), 2);
    drop(a);
    drop(c);
    assert_eq!(state.counts(client(1)), (0, 0));
    assert_eq!(state.counts(client(2)), (0, 0));
    assert_eq!(state.node_in_flight(), 0);
}

#[test]
fn reacquire_after_prune_counts_the_new_slot_only() {
    let state = ShedState::new();
    let a = state.acquire(client(7));
    assert_eq!(state.counts(client(7)), (1, 1));
    assert_eq!(state.per_client.len(), 1);
    drop(a);
    assert_eq!(state.counts(client(7)), (0, 0));
    assert_eq!(state.per_client.len(), 0, "entry must be pruned after drop");

    // Reacquire for the same client: gets a fresh entry, counts only the new slot.
    let b = state.acquire(client(7));
    assert_eq!(state.counts(client(7)), (1, 1));
    assert_eq!(state.per_client.len(), 1);
    drop(b);
    assert_eq!(state.counts(client(7)), (0, 0));
    assert_eq!(state.per_client.len(), 0);
}

#[test]
fn a_reserved_slot_counts_against_its_client_until_promoted() {
    let state = ShedState::new();
    let mut slot = state.reserve(client(3));
    assert_eq!(state.counts(client(3)), (0, 1));
    slot.promote();
    slot.promote();
    assert_eq!(state.counts(client(3)), (1, 1));
    drop(slot);
    assert_eq!(state.counts(client(3)), (0, 0));
    let unpromoted = state.reserve(client(3));
    drop(unpromoted);
    assert_eq!(state.counts(client(3)), (0, 0));
    assert_eq!(state.per_client.len(), 0);
}

/// A slot of `client(n)` whose first credit was a whole chunk.
fn credited(state: &Arc<ShedState>, n: u8) -> ShedSlot {
    let mut slot = state.acquire(client(n));
    slot.pay(CHUNK_BYTES);
    slot
}

/// Whether the stream that waits in `wait` was told to end.
fn told_to_end(wait: &SlotWait<'_>) -> bool {
    wait.slot.signal.initialized()
}

#[tokio::test(start_paused = true)]
async fn the_longest_stalled_stream_ends_first() {
    let state = ShedState::new();
    let (mut old, mut young) = (credited(&state, 1), credited(&state, 2));
    let old = old.wait_on_client();
    tokio::time::advance(Duration::from_secs(1)).await;
    let young = young.wait_on_client();

    tokio::time::advance(STALL_GRACE.saturating_sub(Duration::from_millis(1_001))).await;
    assert!(!state.has_stalled(), "both streams are inside their grace");
    assert!(!state.end_longest_stalled());

    tokio::time::advance(Duration::from_millis(1)).await;
    assert!(state.has_stalled());
    assert!(state.end_longest_stalled());
    assert!(told_to_end(&old) && !told_to_end(&young));
    old.ended().await;
    assert!(!state.end_longest_stalled(), "one call ends one stream");

    tokio::time::advance(Duration::from_secs(1)).await;
    assert!(state.end_longest_stalled(), "the next stalled stream");
    assert!(told_to_end(&young));
}

#[tokio::test(start_paused = true)]
async fn time_away_from_the_client_never_stalls_a_stream() {
    let state = ShedState::new();
    let mut slot = credited(&state, 1);
    tokio::time::advance(STALL_GRACE * 10).await;
    assert!(!state.has_stalled(), "the stream waits on the node");
    let _wait = slot.wait_on_client();
    assert!(
        !state.has_stalled(),
        "a new wait starts with its whole grace"
    );
}

#[tokio::test(start_paused = true)]
async fn an_unpaid_stream_never_stalls() {
    let state = ShedState::new();
    let mut slot = state.reserve(client(1));
    let _wait = slot.wait_on_client();
    tokio::time::advance(STALL_GRACE * 10).await;
    assert!(!state.has_stalled());
}

/// Splitting a wait buys no time: only bytes do, in proportion.
#[tokio::test(start_paused = true)]
async fn only_bytes_pay_for_more_waiting() {
    let state = ShedState::new();
    let mut slot = credited(&state, 1);
    for _ in 0..2 {
        let wait = slot.wait_on_client();
        tokio::time::advance(STALL_GRACE / 2).await;
        drop(wait);
    }
    let wait = slot.wait_on_client();
    assert!(state.has_stalled(), "two halves make the whole grace");
    drop(wait);

    // A tenth of a chunk pays for a tenth of the grace.
    slot.pay(CHUNK_BYTES / 10);
    let wait = slot.wait_on_client();
    assert!(!state.has_stalled());
    tokio::time::advance(STALL_GRACE / 10).await;
    assert!(state.has_stalled());

    // However long the wait was, one chunk clears it.
    tokio::time::advance(STALL_GRACE * 10).await;
    drop(wait);
    slot.pay(CHUNK_BYTES);
    let _wait = slot.wait_on_client();
    tokio::time::advance(STALL_GRACE.saturating_sub(Duration::from_millis(1))).await;
    assert!(!state.has_stalled());
    tokio::time::advance(Duration::from_millis(1)).await;
    assert!(state.has_stalled());
}

#[tokio::test(start_paused = true)]
async fn an_ended_wait_leaves_no_stalled_stream() {
    let state = ShedState::new();
    let mut slot = credited(&state, 1);
    let wait = slot.wait_on_client();
    tokio::time::advance(STALL_GRACE).await;
    assert!(state.has_stalled());
    drop(wait);
    assert!(!state.end_longest_stalled(), "the stream waits no more");

    // Told to end between two waits' polls, it is taken once only.
    let wait = slot.wait_on_client();
    assert!(state.end_longest_stalled());
    drop(wait);
    let wait = slot.wait_on_client();
    assert!(!state.has_stalled(), "a stream told to end is not counted");
    wait.ended().await;
}

/// A stream ends for the cause that told it first.
#[tokio::test(start_paused = true)]
async fn the_first_cause_of_an_end_stays() {
    for for_disk in [true, false] {
        let state = ShedState::new();
        let mut slot = credited(&state, 1);
        let wait = slot.wait_on_client();
        tokio::time::advance(STALL_GRACE).await;
        let end = |for_disk| {
            if for_disk {
                state.end_longest_stalled_for_disk()
            } else {
                state.end_longest_stalled()
            }
        };
        assert!(end(for_disk) && !end(!for_disk));
        drop(wait);
        assert_eq!(slot.ended_for_disk(), for_disk);
        let wait = slot.wait_on_client();
        assert!(!end(!for_disk), "a new wait does not enter it again");
        drop(wait);
        assert_eq!(slot.ended_for_disk(), for_disk);
    }
}

/// A new stream has no free time: a byte of credit buys a byte's worth, however
/// many streams it is spread over.
#[tokio::test(start_paused = true)]
async fn a_one_byte_credit_pays_for_no_grace() {
    let state = ShedState::new();
    for n in 0..3 {
        let mut slot = state.acquire(client(n));
        slot.pay(1);
        let _wait = slot.wait_on_client();
        assert!(!state.has_stalled());
        tokio::time::advance(Duration::from_millis(1)).await;
        assert!(state.has_stalled());
    }
}

/// Bytes that the node returns pay for no wait, so one payment cannot buy a wait
/// on each of many streams.
#[tokio::test(start_paused = true)]
async fn a_returned_credit_pays_for_no_wait() {
    let state = ShedState::new();
    let mut slot = credited(&state, 1);
    slot.forfeit();
    let _wait = slot.wait_on_client();
    assert!(state.has_stalled());
}
