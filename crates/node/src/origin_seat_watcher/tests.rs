use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use alloy::primitives::{Bytes, U64};
use alloy::providers::ProviderBuilder;
use alloy::providers::mock::Asserter;
use alloy::sol_types::SolCall;
use decdn_incentive::test_rpc::ScriptedRpc;

use super::*;
use crate::chain_events::boot_retry::{BOOT_CHAIN_RETRY_BUDGET, is_permanent_boot_error};
use crate::chain_events::test_support::bounded;

struct Stub {
    seats: Mutex<Vec<(U256, Address)>>,
    reads: AtomicUsize,
    fail: Option<Fail>,
}

/// The read a failing [`Stub`] fails.
#[derive(Clone, Copy)]
enum Fail {
    SnapshotBlock,
    Seats,
}

impl Stub {
    fn new(seats: Vec<(U256, Address)>) -> Self {
        Self {
            seats: Mutex::new(seats),
            reads: AtomicUsize::new(0),
            fail: None,
        }
    }

    fn failing(at: Fail) -> Self {
        Self {
            fail: Some(at),
            ..Self::new(Vec::new())
        }
    }
}

/// The value `decdn_origin_seat_reseed_failures_total` exports.
fn reseed_failures(metrics: &Metrics) -> u64 {
    let text = metrics.encode().unwrap();
    text.lines()
        .find_map(|l| l.strip_prefix("decdn_origin_seat_reseed_failures_total "))
        .unwrap()
        .parse()
        .unwrap()
}

/// The value `decdn_origin_seat_last_reseed_timestamp_seconds` exports.
fn last_reseed(metrics: &Metrics) -> u64 {
    let text = metrics.encode().unwrap();
    text.lines()
        .find_map(|l| l.strip_prefix("decdn_origin_seat_last_reseed_timestamp_seconds "))
        .unwrap()
        .parse()
        .unwrap()
}

/// The wall clock in whole seconds, as the liveness gauge stamps it.
fn now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

impl SeatReads for Arc<Stub> {
    async fn snapshot_block(&self) -> Result<u64> {
        if matches!(self.fail, Some(Fail::SnapshotBlock)) {
            anyhow::bail!("snapshot block read failed");
        }
        Ok(7)
    }

    async fn seats_at(&self, _at: u64) -> Result<Vec<(U256, Address)>> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        if matches!(self.fail, Some(Fail::Seats)) {
            anyhow::bail!("seat read failed");
        }
        Ok(self.seats.lock().unwrap().clone())
    }
}

#[tokio::test]
async fn a_reseed_replaces_the_set() {
    let seated = SeatedOriginSet::from_seats([(U256::from(1), Address::repeat_byte(1))]);
    let stub = Arc::new(Stub::new(vec![(U256::from(2), Address::repeat_byte(2))]));
    let metrics = Metrics::new();
    let before = now_secs();
    reseed(&stub, &seated, &metrics).await;
    assert!(!seated.is_seated_in(U256::from(1), &Address::repeat_byte(1)));
    assert!(seated.is_seated_in(U256::from(2), &Address::repeat_byte(2)));
    assert_eq!(reseed_failures(&metrics), 0);
    assert!(last_reseed(&metrics) >= before);
}

/// A failed re-read keeps the current set, counts the failure and leaves the
/// liveness gauge unstamped, whether the snapshot-block read or the seat read
/// fails.
#[tokio::test]
async fn a_failed_reseed_keeps_the_set_and_counts() {
    for at in [Fail::SnapshotBlock, Fail::Seats] {
        let seated = SeatedOriginSet::from_seats([(U256::from(1), Address::repeat_byte(1))]);
        let stub = Arc::new(Stub::failing(at));
        let metrics = Metrics::new();
        reseed(&stub, &seated, &metrics).await;
        assert!(seated.is_seated_in(U256::from(1), &Address::repeat_byte(1)));
        assert_eq!(reseed_failures(&metrics), 1);
        assert_eq!(last_reseed(&metrics), 0);
    }
}

/// A re-read that finds a newly seated operator asks the registry snapshot for
/// an early re-read. One that finds only known operators, or drops one, does
/// not.
#[tokio::test(start_paused = true)]
async fn a_newly_seated_operator_pulls_the_registry_forward() {
    let seated = SeatedOriginSet::from_seats([(U256::from(1), Address::repeat_byte(1))]);
    let metrics = Metrics::new();
    let pulled = Arc::new(AtomicUsize::new(0));
    let shutdown = CancellationToken::new();
    let count = Arc::clone(&pulled);
    tokio::spawn(run_refresh_loop(
        Duration::from_hours(1),
        Duration::ZERO,
        Some(seated.new_origin_trigger()),
        shutdown.clone(),
        move || {
            count.fetch_add(1, Ordering::SeqCst);
            std::future::ready(())
        },
    ));
    let both = vec![
        (U256::from(1), Address::repeat_byte(1)),
        (U256::from(1), Address::repeat_byte(2)),
    ];
    for (seats, expected) in [
        // The known operator in another namespace.
        (vec![(U256::from(3), Address::repeat_byte(1))], 0),
        (both.clone(), 1),
        (both, 1),
        (vec![(U256::from(1), Address::repeat_byte(2))], 1),
        (Vec::new(), 1),
    ] {
        reseed(&Arc::new(Stub::new(seats)), &seated, &metrics).await;
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(pulled.load(Ordering::SeqCst), expected);
    }

    // A registry read that began before a seat arrived asks again; one that
    // covered every seated operator does not.
    seated.seat(U256::from(1), Address::repeat_byte(3));
    for (read, expected) in [
        (vec![Address::repeat_byte(3), Address::repeat_byte(4)], 1),
        (vec![Address::repeat_byte(4)], 2),
    ] {
        seated.request_if_seated_since(&read);
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(pulled.load(Ordering::SeqCst), expected);
    }
    shutdown.cancel();
}

fn mocked() -> (Asserter, impl Provider + Clone + 'static) {
    let asserter = Asserter::new();
    let provider = ProviderBuilder::new().connect_mocked_client(asserter.clone());
    (asserter, provider)
}

/// The production reads over `provider`.
fn contract_reads<P: Provider + Clone>(provider: P) -> ContractReads<P> {
    ContractReads {
        origin: OriginAssignment::new(Address::repeat_byte(0x22), provider),
        metrics: Arc::new(Metrics::new()),
    }
}

/// Push the answer to one `assignedNamespaceCount` read.
fn push_count(asserter: &Asserter, count: u64) {
    asserter.push_success(&Bytes::from(
        OriginAssignment::assignedNamespaceCountCall::abi_encode_returns(&U256::from(count)),
    ));
}

/// Push the answer to one `assignedOrigins` read.
fn push_page(asserter: &Asserter, namespaces: Vec<u64>, origins: Vec<Vec<Address>>) {
    let ids: Vec<U256> = namespaces.into_iter().map(U256::from).collect();
    asserter.push_success(&Bytes::from(
        OriginAssignment::assignedOriginsCall::abi_encode_returns_tuple(&(ids, origins)),
    ));
}

/// An empty `assignedOrigins` page below the count read at the same block
/// fails the read instead of returning a short seat list.
#[tokio::test]
async fn an_empty_page_below_the_count_fails_the_seat_read() {
    let (asserter, provider) = mocked();
    push_count(&asserter, 2);
    push_page(&asserter, Vec::new(), Vec::new());

    let err = contract_reads(provider).seats_at(7).await.unwrap_err();

    assert!(
        format!("{err:#}").contains("empty page below the count 2"),
        "{err:#}"
    );
    assert!(asserter.read_q().is_empty());
}

/// A read over two pages asks for one page per call, all at one block, and
/// keeps each origin under its own namespace. A namespace with no counted
/// origin, such as a suspended one, adds no seat.
#[tokio::test]
async fn a_read_over_two_pages_takes_one_call_a_page_at_one_block() {
    let op = Address::repeat_byte;
    let (asserter, provider) = mocked();
    push_count(&asserter, 3);
    push_page(&asserter, vec![5, 6], vec![vec![op(1), op(2)], Vec::new()]);
    push_page(&asserter, vec![9], vec![vec![op(1)]]);

    let seats = contract_reads(provider).seats_at(0x2a).await.unwrap();

    assert_eq!(
        seats,
        vec![
            (U256::from(5), op(1)),
            (U256::from(5), op(2)),
            (U256::from(9), op(1)),
        ]
    );
    let calls: Vec<String> = asserter
        .take_requests()
        .iter()
        .map(|r| format!("{r:?}"))
        .collect();
    assert_eq!(calls.len(), 3, "the count, then one call a page");
    for call in &calls {
        assert!(call.contains("0x2a"), "{call}");
    }
    let page_call = |offset: u64| {
        let input = OriginAssignment::assignedOriginsCall {
            offset: U256::from(offset),
            limit: U256::from(ASSIGNED_ORIGINS_PAGE),
        };
        alloy::hex::encode(input.abi_encode())
    };
    for (call, offset) in calls.iter().skip(1).zip([0, 2]) {
        assert!(call.contains(&page_call(offset)), "offset {offset}: {call}");
    }
}

/// A page with fewer origin lists than namespaces fails the read instead of
/// dropping the last namespace's seats, and a boot read does not retry it.
#[tokio::test]
async fn a_page_with_a_missing_origin_list_fails_the_seat_read() {
    let (asserter, provider) = mocked();
    push_count(&asserter, 2);
    push_page(&asserter, vec![5, 6], vec![vec![Address::repeat_byte(1)]]);

    let err = contract_reads(provider).seats_at(7).await.unwrap_err();

    assert!(format!("{err:#}").contains("(2 vs 1)"), "{err:#}");
    assert!(is_permanent_boot_error(&err), "{err:#}");
}

/// A page call that gets no answer fails the read at the per-call bound.
#[tokio::test(start_paused = true)]
async fn a_page_call_with_no_answer_times_out() {
    let count = OriginAssignment::assignedNamespaceCountCall::abi_encode_returns(&U256::from(2));
    let rpc = ScriptedRpc::parked_send().answering_calls([Bytes::from(count)]);
    let read = contract_reads(rpc.provider());
    let err = bounded("the seat read", read.seats_at(7))
        .await
        .unwrap_err();
    assert!(
        format!("{err:#}").contains("assignedOrigins timed out"),
        "{err:#}"
    );
}

/// The boot read passes the node's metrics to the snapshot block, so a head
/// fallback there counts on the metrics `/metrics` serves. The boot read also
/// stamps the liveness gauge.
#[tokio::test]
async fn a_boot_read_counts_fallbacks_and_stamps_the_gauge() {
    let (asserter, provider) = mocked();
    asserter.push_success(&U64::from(1_000));
    asserter.push_failure(
        serde_json::from_value(serde_json::json!({
            "code": 27,
            "message": "Unknown state. First available state is 1",
        }))
        .unwrap(),
    );
    asserter.push_success(&Bytes::from_static(&[0x60]));
    push_count(&asserter, 0);
    let metrics = Arc::new(Metrics::new());
    let before = now_secs();

    let _refresh = bootstrap(
        provider,
        Address::repeat_byte(0x22),
        Arc::new(SeatedOriginSet::new()),
        Arc::clone(&metrics),
        &BootRetry::new(BOOT_CHAIN_RETRY_BUDGET, Arc::clone(&metrics)),
        CancellationToken::new(),
    )
    .await
    .unwrap();

    assert!(asserter.read_q().is_empty());
    let text = metrics.encode().unwrap();
    assert!(
        text.lines()
            .any(|l| l == "decdn_chain_snapshot_head_fallbacks_total 1"),
        "{text}"
    );
    assert!(last_reseed(&metrics) >= before);
}

/// An attestation naming an operator the set does not hold pulls the next
/// re-read forward, at most once per gap; without one, the set waits out the
/// full interval.
#[tokio::test(start_paused = true)]
async fn an_unknown_origin_pulls_a_rate_limited_reseed() {
    let seated = Arc::new(SeatedOriginSet::new());
    let stub = Arc::new(Stub::new(vec![(U256::from(4), Address::repeat_byte(4))]));
    let shutdown = CancellationToken::new();
    tokio::spawn(refresh_task(
        Arc::clone(&stub),
        Arc::clone(&seated),
        Arc::new(Metrics::new()),
        shutdown.clone(),
    ));
    tokio::task::yield_now().await;
    for _ in 0..10 {
        assert!(!seated.is_seated_in(U256::from(4), &Address::repeat_byte(4)));
    }
    tokio::time::sleep(UNKNOWN_SEAT_REFRESH_GAP.saturating_sub(Duration::from_secs(1))).await;
    assert_eq!(stub.reads.load(Ordering::SeqCst), 0);
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(stub.reads.load(Ordering::SeqCst), 1);
    assert!(seated.is_seated_in(U256::from(4), &Address::repeat_byte(4)));
    tokio::time::sleep(SEAT_REFRESH_INTERVAL).await;
    assert_eq!(stub.reads.load(Ordering::SeqCst), 2);
    shutdown.cancel();
}
