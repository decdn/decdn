use super::*;
use alloy::primitives::{B256, Bytes, U64};
use alloy::providers::ProviderBuilder;
use alloy::providers::mock::Asserter;
use alloy::sol_types::SolCall;
use decdn_incentive::test_rpc::ScriptedRpc;

use crate::chain_events::boot_retry::{BOOT_CHAIN_RETRY_BUDGET, is_permanent_boot_error};
use crate::chain_events::test_support::bounded;

fn nid(byte: u8) -> NodeId {
    NodeId::from_bytes([byte; 32])
}

fn addr(byte: u8) -> Address {
    Address::from([byte; 20])
}

/// A transient provider error on the registry snapshot is retried on the
/// boot budget, not fatal.
#[tokio::test(start_paused = true)]
async fn a_transient_boot_snapshot_error_is_retried() {
    let asserter = Asserter::new();
    // The first read of an attempt is the head; it fails.
    asserter.push_failure(
        serde_json::from_value(serde_json::json!({
            "code": 1,
            "message": "no available upstreams to process the request",
        }))
        .unwrap(),
    );
    // The retry: the head, the code-presence `eth_getCode`, then an empty list.
    asserter.push_success(&U64::from(1_000));
    asserter.push_success(&Bytes::from_static(&[0x60]));
    push_node_count(&asserter, 0);
    let metrics = Arc::new(Metrics::new());

    let handles = bootstrap(
        ProviderBuilder::new().connect_mocked_client(asserter.clone()),
        Address::repeat_byte(0x11),
        Arc::new(SeatedOriginSet::new()),
        None,
        Arc::clone(&metrics),
        &BootRetry::new(BOOT_CHAIN_RETRY_BUDGET, Arc::clone(&metrics)),
        CancellationToken::new(),
    )
    .await
    .unwrap();

    assert!(handles.operator_to_node.read().unwrap().is_empty());
    assert!(asserter.read_q().is_empty(), "both attempts ran");
    let text = metrics.encode().unwrap();
    assert!(
        text.lines()
            .any(|l| l == "decdn_chain_boot_read_retries_total 1"),
        "{text}"
    );
}

/// The boot read passes the node's metrics to the snapshot block, so a head
/// fallback there counts on the metrics `/metrics` serves.
#[tokio::test]
async fn a_boot_head_fallback_counts_on_the_shared_metrics() {
    let asserter = Asserter::new();
    asserter.push_success(&U64::from(1_000));
    asserter.push_failure(
        serde_json::from_value(serde_json::json!({
            "code": 27,
            "message": "Unknown state. First available state is 1",
        }))
        .unwrap(),
    );
    asserter.push_success(&Bytes::from_static(&[0x60]));
    push_node_count(&asserter, 0);
    let metrics = Arc::new(Metrics::new());

    bootstrap(
        ProviderBuilder::new().connect_mocked_client(asserter.clone()),
        Address::repeat_byte(0x11),
        Arc::new(SeatedOriginSet::new()),
        None,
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
}

/// A stalled provider cannot wedge the snapshot: the count read and each page
/// read are bounded by the per-call timeout.
#[tokio::test(start_paused = true)]
async fn a_stalled_provider_fails_the_snapshot_read() {
    use crate::chain_events::test_support::hanging_provider;

    let registry = OperatorRegistry::new(Address::repeat_byte(0x11), hanging_provider());
    let err = bounded(
        "registry snapshot",
        bootstrap_registry(&registry, &[], BlockId::latest()),
    )
    .await
    .err()
    .map(|e| format!("{e:#}"))
    .unwrap();

    assert!(
        err.contains("getParticipatingNodeCount timed out after"),
        "{err}"
    );

    let rpc = ScriptedRpc::parked_send().answering_calls([node_count(1)]);
    let registry = OperatorRegistry::new(Address::repeat_byte(0x11), rpc.provider());
    let read = bootstrap_registry(&registry, &[], BlockId::latest());
    let err = bounded("the page read", read).await.unwrap_err();
    assert!(
        format!("{err:#}").contains("getParticipatingNodes timed out after"),
        "{err:#}"
    );
}

/// The pages must reach the count the registry reports at the same block. A
/// provider that answers a later page as empty fails the snapshot, so the
/// caller keeps the projections it has, and a boot read retries it.
#[tokio::test]
async fn pages_that_end_below_the_count_fail_the_snapshot() {
    let asserter = Asserter::new();
    push_node_count(&asserter, 3);
    asserter.push_success(&page_of(&[1, 2]));
    asserter.push_success(&page_of(&[]));
    let provider = ProviderBuilder::new().connect_mocked_client(asserter);
    let err = bootstrap_registry(
        &OperatorRegistry::new(Address::repeat_byte(0x11), provider),
        &[],
        BlockId::latest(),
    )
    .await
    .unwrap_err();
    let text = format!("{err:#}");
    assert!(
        text.contains("getParticipatingNodes(offset=2) returned an empty page below the count 3"),
        "{text}"
    );
    assert!(!is_permanent_boot_error(&err), "{text}");
}

/// A registry that fills a page short still reads whole: the next read starts
/// at the row after the last one returned, until the pages reach the count.
#[tokio::test]
async fn the_pages_are_read_until_they_reach_the_count() {
    let asserter = Asserter::new();
    push_node_count(&asserter, 3);
    asserter.push_success(&page_of(&[1, 2]));
    asserter.push_success(&page_of(&[3]));
    let provider = ProviderBuilder::new().connect_mocked_client(asserter.clone());
    let snap = bootstrap_registry(
        &OperatorRegistry::new(Address::repeat_byte(0x11), provider),
        &[],
        BlockId::latest(),
    )
    .await
    .unwrap();
    assert_eq!(snap.active, HashSet::from([nid(1), nid(2), nid(3)]));
    let requests = asserter.take_requests();
    assert_eq!(requests.len(), 3, "no read past the count");
    let second_page = OperatorRegistry::getParticipatingNodesCall {
        offset: U256::from(2),
        limit: U256::from(PAGE_SIZE),
    };
    let call = format!("{:?}", requests[2]).to_lowercase();
    assert!(
        call.contains(&alloy::hex::encode(second_page.abi_encode())),
        "{call}"
    );
}

/// A page whose `active[]` length differs from its `page` length is a
/// decoder fault, and a boot read must not retry it.
#[tokio::test]
async fn a_page_length_mismatch_is_a_permanent_boot_fault() {
    let asserter = Asserter::new();
    let page = vec![OperatorRegistry::NodeInfo {
        nodeId: B256::repeat_byte(0x01),
        ethAddress: Address::repeat_byte(0x02),
        active: true,
        multiaddrs: Bytes::new(),
        regionHint: String::new(),
    }];
    let active: Vec<bool> = Vec::new();
    let since: Vec<u64> = Vec::new();
    let bound: Vec<u64> = Vec::new();
    push_node_count(&asserter, 1);
    asserter.push_success(&Bytes::from(
        OperatorRegistry::getParticipatingNodesCall::abi_encode_returns_tuple(&(
            page, active, since, bound,
        )),
    ));
    let provider = ProviderBuilder::new().connect_mocked_client(asserter);

    let err = bootstrap_registry(
        &OperatorRegistry::new(Address::repeat_byte(0x11), provider),
        &[],
        BlockId::latest(),
    )
    .await
    .unwrap_err();

    assert!(
        format!("{err:#}").contains("mismatched page/active"),
        "{err:#}"
    );
    assert!(
        err.chain().any(<dyn std::error::Error>::is::<BootFault>),
        "{err:#}"
    );
}

/// Scripted [`RegistryChainReads`]: no provider, no chain.
struct StubReads {
    snapshot: std::result::Result<RegistrySnapshot, &'static str>,
    /// The block each `full_snapshot` read pinned, in order.
    pinned: std::sync::Mutex<Vec<u64>>,
    /// What `snapshot_block` returns.
    lagged: std::sync::atomic::AtomicU64,
    head: std::sync::Mutex<std::result::Result<ChainHead, &'static str>>,
    /// Block number → timestamp for `block_timestamp`.
    timestamps: std::sync::Mutex<HashMap<u64, u64>>,
    deposit: std::sync::Mutex<std::result::Result<DepositReading, &'static str>>,
    /// Held back by a test to park a `full_snapshot` read.
    gate: tokio::sync::Semaphore,
}

impl StubReads {
    fn new(snapshot: std::result::Result<RegistrySnapshot, &'static str>) -> Self {
        Self {
            snapshot,
            pinned: std::sync::Mutex::new(Vec::new()),
            lagged: std::sync::atomic::AtomicU64::new(7),
            head: std::sync::Mutex::new(Err("no head")),
            timestamps: std::sync::Mutex::new(HashMap::new()),
            deposit: std::sync::Mutex::new(Err("no deposit")),
            gate: tokio::sync::Semaphore::new(1),
        }
    }

    fn set_head(&self, number: u64, timestamp: u64) {
        *self.head.lock().unwrap() = Ok(ChainHead { number, timestamp });
        self.timestamps.lock().unwrap().insert(number, timestamp);
    }

    fn set_deposit(&self, projected: u64, effective_mbps: u64, rate: u64) {
        *self.deposit.lock().unwrap() = Ok(DepositReading {
            projected: U256::from(projected),
            effective_mbps: U256::from(effective_mbps),
            rate: U256::from(rate),
        });
    }

    fn pinned(&self) -> Vec<u64> {
        self.pinned.lock().unwrap().clone()
    }
}

impl RegistryChainReads for StubReads {
    async fn snapshot_block(&self) -> Result<u64> {
        Ok(self.lagged.load(std::sync::atomic::Ordering::SeqCst))
    }

    async fn full_snapshot(&self, at: u64) -> Result<RegistrySnapshot> {
        self.pinned.lock().unwrap().push(at);
        let _open = self.gate.acquire().await?;
        match &self.snapshot {
            Ok(v) => Ok(v.clone()),
            Err(msg) => Err(anyhow::anyhow!(*msg)),
        }
    }

    async fn head(&self) -> Result<ChainHead> {
        (*self.head.lock().unwrap()).map_err(|msg| anyhow::anyhow!(msg))
    }

    async fn block_timestamp(&self, at: u64) -> Result<u64> {
        self.timestamps
            .lock()
            .unwrap()
            .get(&at)
            .copied()
            .ok_or_else(|| anyhow::anyhow!("no block {at}"))
    }

    async fn deposit(&self, _operator: Address, _at: u64) -> Result<DepositReading> {
        (*self.deposit.lock().unwrap()).map_err(|msg| anyhow::anyhow!(msg))
    }
}

/// [`assemble`] over stub reads, with the boot snapshot pinned at block 7
/// and no own operator.
fn assemble_stub(
    reads: StubReads,
    metrics: Arc<Metrics>,
    snapshot: RegistrySnapshot,
) -> (RegistryHandles, RegistrySync<StubReads>) {
    assemble(reads, None, metrics, 7, snapshot)
}

fn snapshot_of(ids: &[u8]) -> RegistrySnapshot {
    let mut snap = RegistrySnapshot::default();
    for &id in ids {
        snap.active.insert(nid(id));
        snap.operator_to_node.insert(addr(id), nid(id));
        snap.regions.insert(addr(id), "DE".to_owned());
        snap.participation.insert(
            addr(id),
            Participation {
                active: true,
                since: u64::from(id),
                bound_epoch: u64::from(id) + 100,
            },
        );
    }
    snap
}

#[tokio::test]
async fn the_boot_snapshot_seeds_every_projection() {
    let metrics = Arc::new(Metrics::new());
    let (handles, _sync) = assemble_stub(
        StubReads::new(Err("unused")),
        Arc::clone(&metrics),
        snapshot_of(&[1, 2]),
    );
    assert!(handles.participating_set.is_active(&nid(1)));
    assert_eq!(
        handles.operator_to_node.read().unwrap().get(&addr(1)),
        Some(&nid(1))
    );
    assert_eq!(region_of(&handles.regions, addr(1)).as_deref(), Some("DE"));
    let text = metrics.encode().unwrap();
    assert!(
        text.lines().any(|l| l == "decdn_participating_set_count 2"),
        "{text}"
    );
    assert!(
        text.lines()
            .any(|l| l == r#"decdn_participating_set_by_region{node_region="DE"} 2"#),
        "{text}"
    );
}

/// A re-read replaces every projection wholesale.
#[tokio::test]
async fn a_refresh_replaces_every_projection() {
    let (handles, sync) = assemble_stub(
        StubReads::new(Ok(snapshot_of(&[3]))),
        Arc::new(Metrics::new()),
        snapshot_of(&[1, 2]),
    );
    sync.refresh().await;
    assert!(!handles.participating_set.is_active(&nid(1)));
    assert!(handles.participating_set.is_active(&nid(3)));
    let is_node = |id| {
        handles
            .participating_set
            .is_operator_node(&addr(id), &nid(id))
    };
    assert!(!is_node(1));
    assert!(is_node(3));
    assert_eq!(handles.operator_to_node.read().unwrap().len(), 1);
    assert_eq!(
        handles.operator_to_node.read().unwrap().get(&addr(3)),
        Some(&nid(3))
    );
}

/// A failed re-read keeps the previous projections and counts the failure.
#[tokio::test]
async fn a_failed_refresh_keeps_the_previous_projections() {
    let metrics = Arc::new(Metrics::new());
    let (handles, sync) = assemble_stub(
        StubReads::new(Err("upstream down")),
        Arc::clone(&metrics),
        snapshot_of(&[1]),
    );
    sync.refresh().await;
    assert!(handles.participating_set.is_active(&nid(1)));
    let text = metrics.encode().unwrap();
    assert!(
        text.lines()
            .any(|l| l == "decdn_operator_registry_resync_failures_total 1"),
        "{text}"
    );
}

/// The refresh task re-reads the registry once per
/// [`REGISTRY_REFRESH_INTERVAL`], so a node that joins after the boot snapshot
/// becomes active on that read and a lookup miss does not bring it forward.
/// The stub has no head, so the epoch watch makes no snapshot read here.
#[tokio::test(start_paused = true)]
async fn the_refresh_task_re_reads_every_interval() {
    let (handles, sync) = assemble_stub(
        StubReads::new(Ok(snapshot_of(&[1, 9]))),
        Arc::new(Metrics::new()),
        snapshot_of(&[1]),
    );
    let sync = Arc::new(sync);
    let shutdown = CancellationToken::new();
    let task = tokio::spawn(refresh_task(
        Arc::clone(&sync),
        7,
        RefreshTrigger::new(),
        shutdown.clone(),
    ));

    assert!(!handles.participating_set.is_active(&nid(9)));
    tokio::time::sleep(Duration::from_secs(299)).await;
    assert!(!handles.participating_set.is_active(&nid(9)));
    assert!(
        sync.reads.pinned().is_empty(),
        "no read before the interval"
    );

    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(sync.reads.pinned(), vec![7]);
    assert!(handles.participating_set.is_active(&nid(9)));

    tokio::time::sleep(Duration::from_secs(300)).await;
    assert_eq!(sync.reads.pinned(), vec![7, 7]);

    shutdown.cancel();
    task.await.unwrap();
}

/// A newly seated origin pulls the next re-read forward, and a flood of them
/// costs one read per [`EARLY_REFRESH_GAP`].
#[tokio::test(start_paused = true)]
async fn a_new_origin_pulls_a_rate_limited_re_read() {
    let (_handles, sync) = assemble_stub(
        StubReads::new(Ok(snapshot_of(&[1]))),
        Arc::new(Metrics::new()),
        snapshot_of(&[1]),
    );
    let sync = Arc::new(sync);
    let shutdown = CancellationToken::new();
    let new_origin = RefreshTrigger::new();
    let task = tokio::spawn(refresh_task(
        Arc::clone(&sync),
        7,
        new_origin.clone(),
        shutdown.clone(),
    ));
    tokio::task::yield_now().await;
    for _ in 0..10 {
        new_origin.request();
    }
    tokio::time::sleep(EARLY_REFRESH_GAP.saturating_sub(Duration::from_secs(1))).await;
    assert!(sync.reads.pinned().is_empty(), "held back by the gap");
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(sync.reads.pinned(), vec![7]);
    // A request can outlive the wake it coalesced into, so one more read may
    // follow a gap later, and nothing after that until the interval.
    tokio::time::sleep(EARLY_REFRESH_GAP * 3).await;
    assert!(sync.reads.pinned().len() <= 2, "ten requests, few reads");

    shutdown.cancel();
    task.await.unwrap();
}

/// A re-read that fails retries after [`EARLY_REFRESH_GAP`], not after the
/// interval, so the newly seated origin that asked for it is not lost.
#[tokio::test(start_paused = true)]
async fn a_failed_re_read_retries_after_the_gap() {
    let (_handles, sync) = assemble_stub(
        StubReads::new(Err("upstream down")),
        Arc::new(Metrics::new()),
        snapshot_of(&[1]),
    );
    let sync = Arc::new(sync);
    let shutdown = CancellationToken::new();
    let early = RefreshTrigger::new();
    let task = tokio::spawn(refresh_task(
        Arc::clone(&sync),
        7,
        early.clone(),
        shutdown.clone(),
    ));
    early.request();
    tokio::time::sleep(EARLY_REFRESH_GAP + Duration::from_secs(1)).await;
    assert_eq!(sync.reads.pinned().len(), 1);
    tokio::time::sleep(EARLY_REFRESH_GAP).await;
    assert_eq!(sync.reads.pinned().len(), 2, "the failed read is retried");
    tokio::time::sleep(EARLY_REFRESH_GAP).await;
    assert_eq!(sync.reads.pinned().len(), 3, "one attempt per gap");

    shutdown.cancel();
    task.await.unwrap();
}

const W: u64 = EPOCH_LENGTH_SECS;

/// One registry row: `operator` claims `node`, with an optional region hint
/// and packed multiaddrs.
fn row(node: u8, operator: u8, region: &str, multiaddrs: Bytes) -> OperatorRegistry::NodeInfo {
    OperatorRegistry::NodeInfo {
        nodeId: B256::repeat_byte(node),
        ethAddress: Address::repeat_byte(operator),
        active: true,
        multiaddrs,
        regionHint: region.to_owned(),
    }
}

/// Read one page of `rows` (with its parallel `active[]`, `since[]` and
/// `boundEpoch[]`) through [`bootstrap_registry`] over a mocked provider.
async fn snapshot_from_page(
    rows: Vec<OperatorRegistry::NodeInfo>,
    active: Vec<bool>,
    since: Vec<u64>,
    bound: Vec<u64>,
) -> RegistrySnapshot {
    let asserter = Asserter::new();
    push_node_count(&asserter, rows.len());
    asserter.push_success(&Bytes::from(
        OperatorRegistry::getParticipatingNodesCall::abi_encode_returns_tuple(&(
            rows, active, since, bound,
        )),
    ));
    let provider = ProviderBuilder::new().connect_mocked_client(asserter);
    bootstrap_registry(
        &OperatorRegistry::new(Address::repeat_byte(0x11), provider),
        &[],
        BlockId::latest(),
    )
    .await
    .unwrap()
}

/// The page's parallel `active[]`, `since[]` and `boundEpoch[]` land in the
/// participation map for every listed operator, participating or not.
#[tokio::test]
async fn a_page_fills_the_participation_map() {
    let snap = snapshot_from_page(
        vec![row(1, 1, "", Bytes::new()), row(2, 2, "", Bytes::new())],
        vec![true, false],
        vec![5, 0],
        vec![3, 4],
    )
    .await;

    assert_eq!(snap.active, HashSet::from([nid(1)]));
    assert_eq!(
        snap.participation.get(&addr(1)),
        Some(&Participation {
            active: true,
            since: 5,
            bound_epoch: 3
        })
    );
    assert_eq!(
        snap.participation.get(&addr(2)),
        Some(&Participation {
            active: false,
            since: 0,
            bound_epoch: 4
        })
    );
    assert_eq!(snap.operator_to_node.len(), 2);
}

/// The answer to a node-count read.
fn node_count(count: usize) -> Bytes {
    OperatorRegistry::getParticipatingNodeCountCall::abi_encode_returns(&U256::from(count)).into()
}

/// Push the [`node_count`] a snapshot reads first. With `0` it reads no page.
fn push_node_count(asserter: &Asserter, count: usize) {
    asserter.push_success(&node_count(count));
}

/// The answer to one page read: operator `id` with a run for each of `ids`.
fn page_of(ids: &[u8]) -> Bytes {
    let n = ids.len();
    OperatorRegistry::getParticipatingNodesCall::abi_encode_returns_tuple(&(
        ids.iter()
            .map(|&id| row(id, id, "", Bytes::new()))
            .collect::<Vec<_>>(),
        vec![true; n],
        vec![5; n],
        vec![3; n],
    ))
    .into()
}

/// Push the answer to one by-address batch read.
fn push_registrations(
    asserter: &Asserter,
    nodes: Vec<OperatorRegistry::NodeInfo>,
    bound_epoch: Vec<u64>,
) {
    asserter.push_success(&Bytes::from(
        OperatorRegistry::getNodesByAddressCall::abi_encode_returns_tuple(&(nodes, bound_epoch)),
    ));
}

/// Read a snapshot that lists operator 1 with a run and reads `by_address` by
/// address, answered by `registration`. Returns it with the calls left over.
async fn snapshot_with_by_address(
    by_address: &[Address],
    registration: Option<(OperatorRegistry::NodeInfo, u64)>,
) -> (RegistrySnapshot, usize) {
    let asserter = Asserter::new();
    push_node_count(&asserter, 1);
    asserter.push_success(&page_of(&[1]));
    if let Some((node, bound_epoch)) = registration {
        push_registrations(&asserter, vec![node], vec![bound_epoch]);
    }
    let provider = ProviderBuilder::new().connect_mocked_client(asserter.clone());
    let snap = bootstrap_registry(
        &OperatorRegistry::new(Address::repeat_byte(0x11), provider),
        by_address,
        BlockId::latest(),
    )
    .await
    .unwrap();
    let left = asserter.read_q().len();
    (snap, left)
}

/// A seated origin has no run, so the pages do not list it. Its by-address row
/// feeds every projection but the participating set.
#[tokio::test]
async fn a_seated_origin_with_no_run_is_read_by_address() {
    let sock: std::net::SocketAddr = "192.0.2.9:4433".parse().unwrap();
    let packed = Bytes::from(
        decdn_incentive::node_register::pack_multiaddrs(&[
            "/ip4/192.0.2.9/udp/4433/quic-v1".to_owned()
        ])
        .unwrap(),
    );
    let (snap, left) =
        snapshot_with_by_address(&[addr(9)], Some((row(9, 9, "DE", packed), 4))).await;

    assert_eq!(left, 0);
    assert_eq!(snap.operator_to_node.get(&addr(9)), Some(&nid(9)));
    assert_eq!(snap.regions.get(&addr(9)).map(String::as_str), Some("DE"));
    assert_eq!(snap.dial_addrs.get(&nid(9)), Some(&vec![sock]));
    assert_eq!(
        snap.participation.get(&addr(9)),
        Some(&Participation {
            active: false,
            since: 0,
            bound_epoch: 4
        })
    );
    assert_eq!(snap.active, HashSet::from([nid(1)]));
}

/// A seat outlives its operator's registration, so a by-address row that is
/// not registered lands in no projection.
#[tokio::test]
async fn a_seated_origin_that_left_the_registry_is_dropped() {
    let mut gone = row(9, 9, "DE", Bytes::new());
    gone.active = false;
    let (snap, left) = snapshot_with_by_address(&[addr(9)], Some((gone, 4))).await;

    assert_eq!(left, 0);
    assert_eq!(snap.operator_to_node, HashMap::from([(addr(1), nid(1))]));
    assert!(!snap.participation.contains_key(&addr(9)));
    assert!(!snap.regions.contains_key(&addr(9)));
}

/// The count, the pages and the by-address reads all pin the snapshot's block:
/// one read at another block can contradict the rest.
#[tokio::test]
async fn every_snapshot_read_pins_one_block() {
    let asserter = Asserter::new();
    push_node_count(&asserter, 1);
    asserter.push_success(&page_of(&[1]));
    push_registrations(&asserter, vec![row(9, 9, "", Bytes::new())], vec![4]);
    let provider = ProviderBuilder::new().connect_mocked_client(asserter.clone());
    bootstrap_registry(
        &OperatorRegistry::new(Address::repeat_byte(0x11), provider),
        &[addr(9)],
        BlockId::number(0x2a),
    )
    .await
    .unwrap();
    let calls: Vec<String> = asserter
        .take_requests()
        .iter()
        .map(|r| format!("{r:?}"))
        .collect();
    assert_eq!(calls.len(), 3);
    for call in calls {
        assert!(call.contains("0x2a"), "{call}");
    }
}

/// A batch read names its operators, and each bound epoch in the answer stays
/// with its own row.
#[tokio::test]
async fn a_batch_names_its_operators_and_keeps_each_epoch_with_its_row() {
    let asserter = Asserter::new();
    push_node_count(&asserter, 0);
    push_registrations(
        &asserter,
        vec![row(8, 8, "", Bytes::new()), row(9, 9, "", Bytes::new())],
        vec![3, 4],
    );
    let provider = ProviderBuilder::new().connect_mocked_client(asserter.clone());
    let snap = bootstrap_registry(
        &OperatorRegistry::new(Address::repeat_byte(0x11), provider),
        &[addr(8), addr(9)],
        BlockId::latest(),
    )
    .await
    .unwrap();
    assert_eq!(snap.participation[&addr(8)].bound_epoch, 3);
    assert_eq!(snap.participation[&addr(9)].bound_epoch, 4);
    let requests = asserter.take_requests();
    let call = format!("{:?}", requests[1]).to_lowercase();
    for operator in [addr(8), addr(9)] {
        assert!(
            call.contains(&alloy::hex::encode(operator)),
            "{operator} in {call}"
        );
    }
}

/// A by-address read that fails fails the snapshot, so the caller keeps the
/// projections it has and retries. Skipping the row would drop a seated origin
/// behind a read that counts as a success.
#[tokio::test]
async fn a_failed_by_address_read_fails_the_snapshot() {
    let asserter = Asserter::new();
    push_node_count(&asserter, 0);
    asserter.push_failure_msg("upstream down");
    let provider = ProviderBuilder::new().connect_mocked_client(asserter);
    let err = bootstrap_registry(
        &OperatorRegistry::new(Address::repeat_byte(0x11), provider),
        &[addr(9)],
        BlockId::latest(),
    )
    .await
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("read the registrations of 1 operators"),
        "{err:#}"
    );
}

/// A by-address read that gets no answer fails the snapshot at the per-call
/// bound.
#[tokio::test(start_paused = true)]
async fn a_by_address_read_with_no_answer_times_out() {
    let rpc = ScriptedRpc::parked_send().answering_calls([node_count(0)]);
    let registry = OperatorRegistry::new(Address::repeat_byte(0x11), rpc.provider());
    let by_address = [addr(9)];
    let read = bootstrap_registry(&registry, &by_address, BlockId::latest());
    let err = bounded("the by-address read", read).await.unwrap_err();
    assert!(
        format!("{err:#}").contains("getNodesByAddress timed out"),
        "{err:#}"
    );
}

/// A by-address answer shorter than the batch, in either array, fails the
/// snapshot instead of dropping a seated origin, and a boot read does not
/// retry it.
#[tokio::test]
async fn a_short_by_address_answer_fails_the_snapshot() {
    let node = || row(9, 9, "", Bytes::new());
    for (nodes, bound) in [(vec![node()], vec![4, 4]), (vec![node(), node()], vec![4])] {
        let asserter = Asserter::new();
        push_node_count(&asserter, 0);
        push_registrations(&asserter, nodes, bound);
        let provider = ProviderBuilder::new().connect_mocked_client(asserter);
        let err = bootstrap_registry(
            &OperatorRegistry::new(Address::repeat_byte(0x11), provider),
            &[addr(8), addr(9)],
            BlockId::latest(),
        )
        .await
        .unwrap_err();
        assert!(format!("{err:#}").contains("for 2 operators"), "{err:#}");
        assert!(is_permanent_boot_error(&err), "{err:#}");
    }
}

/// The by-address reads go out in batches of at most [`PAGE_SIZE`] operators,
/// and every batch lands in the snapshot.
#[tokio::test]
async fn the_by_address_reads_go_out_in_batches() {
    let operators: Vec<Address> = (0..=PAGE_SIZE)
        .map(|i| Address::left_padding_from(&(i + 1).to_be_bytes()))
        .collect();
    let rows: Vec<_> = operators
        .iter()
        .map(|&op| OperatorRegistry::NodeInfo {
            ethAddress: op,
            ..row(9, 9, "", Bytes::new())
        })
        .collect();
    let asserter = Asserter::new();
    push_node_count(&asserter, 0);
    for batch in rows.chunks(PAGE_SIZE) {
        push_registrations(&asserter, batch.to_vec(), vec![4; batch.len()]);
    }
    let provider = ProviderBuilder::new().connect_mocked_client(asserter.clone());
    let snap = bootstrap_registry(
        &OperatorRegistry::new(Address::repeat_byte(0x11), provider),
        &operators,
        BlockId::latest(),
    )
    .await
    .unwrap();
    assert_eq!(asserter.take_requests().len(), 3);
    assert_eq!(snap.participation.len(), PAGE_SIZE + 1);
}

/// An origin that also has a run is in the pages, so it costs no second read,
/// and its run stands.
#[tokio::test]
async fn a_listed_origin_is_not_read_again() {
    let (snap, _) = snapshot_with_by_address(&[addr(1), addr(1)], None).await;
    assert_eq!(
        snap.participation.get(&addr(1)),
        Some(&Participation {
            active: true,
            since: 5,
            bound_epoch: 3
        })
    );
}

/// The boot snapshot reads the node's own operator by address: one with no run
/// must stay known, or the check that warns about it sees an unregistered one.
#[tokio::test]
async fn the_boot_snapshot_reads_the_own_operator_with_no_run() {
    let asserter = Asserter::new();
    asserter.push_success(&U64::from(1_000));
    asserter.push_success(&Bytes::from_static(&[0x60]));
    push_node_count(&asserter, 0);
    push_registrations(&asserter, vec![row(2, 2, "", Bytes::new())], vec![6]);
    let metrics = Arc::new(Metrics::new());
    // It holds no seat, so only the own-operator read can bring it in.
    let seats = Arc::new(SeatedOriginSet::new());

    let handles = bootstrap(
        ProviderBuilder::new().connect_mocked_client(asserter.clone()),
        Address::repeat_byte(0x11),
        Arc::clone(&seats),
        Some(own(addr(2), seats)),
        Arc::clone(&metrics),
        &BootRetry::new(BOOT_CHAIN_RETRY_BUDGET, metrics),
        CancellationToken::new(),
    )
    .await
    .unwrap();

    assert!(asserter.read_q().is_empty());
    assert_eq!(
        handles.participation.read().unwrap().get(&addr(2)),
        Some(&Participation {
            active: false,
            since: 0,
            bound_epoch: 6
        })
    );
    assert!(!handles.participating_set.is_active(&nid(2)));
}

/// Two addresses claim one `NodeId` and only the second participates: the
/// `NodeId` is active, each address keeps its own participation and reverse
/// entry, and neither row hides the other.
#[tokio::test]
async fn a_node_id_two_addresses_claim_is_active_when_either_participates() {
    let snap = snapshot_from_page(
        vec![row(7, 1, "", Bytes::new()), row(7, 2, "", Bytes::new())],
        vec![false, true],
        vec![0, 4],
        vec![2, 3],
    )
    .await;

    assert_eq!(snap.active, HashSet::from([nid(7)]));
    assert_eq!(
        snap.participation.get(&addr(1)).map(|p| p.active),
        Some(false)
    );
    assert_eq!(
        snap.participation.get(&addr(2)).map(|p| p.active),
        Some(true)
    );
    assert_eq!(snap.operator_to_node.get(&addr(1)), Some(&nid(7)));
    assert_eq!(snap.operator_to_node.get(&addr(2)), Some(&nid(7)));

    // The order of the rows does not matter.
    let swapped = snapshot_from_page(
        vec![row(7, 2, "", Bytes::new()), row(7, 1, "", Bytes::new())],
        vec![true, false],
        vec![4, 0],
        vec![3, 2],
    )
    .await;
    assert_eq!(swapped.active, HashSet::from([nid(7)]));
}

/// A `NodeId` with more claimants than dial places keeps the addresses of the
/// participating claimant and of the earliest-bound others.
#[tokio::test]
async fn a_crowded_node_id_dials_on_capped_ranked_addresses() {
    use crate::dht::dial_addrs::MAX_DIAL_ADDRS_PER_NODE;
    let sock = |op: u8| -> std::net::SocketAddr { format!("192.0.2.{op}:4433").parse().unwrap() };
    let claimants: Vec<u8> = (1..=20).collect();
    let rows = claimants
        .iter()
        .map(|&op| {
            let packed = decdn_incentive::node_register::pack_multiaddrs(&[format!(
                "/ip4/192.0.2.{op}/udp/4433/quic-v1"
            )])
            .unwrap();
            row(7, op, "", Bytes::from(packed))
        })
        .collect();
    // Operator 20 participates; the rest bind in reverse order, so 19 is the
    // earliest-bound of them.
    let active = claimants.iter().map(|&op| op == 20).collect();
    let bound = claimants.iter().map(|&op| 100 - u64::from(op)).collect();
    let snap = snapshot_from_page(rows, active, vec![1; 20], bound).await;

    let expected: Vec<std::net::SocketAddr> = std::iter::once(20)
        .chain((1..=19).rev())
        .take(MAX_DIAL_ADDRS_PER_NODE)
        .map(sock)
        .collect();
    assert_eq!(snap.dial_addrs.get(&nid(7)), Some(&expected));
}

/// A shared `NodeId` dials on the union of its claimants' addresses, and each
/// claimant keeps its own region. The region count is per active operator.
#[tokio::test]
async fn a_shared_node_id_unions_dial_addrs_and_keeps_regions_per_operator() {
    let a: std::net::SocketAddr = "192.0.2.1:4433".parse().unwrap();
    let b: std::net::SocketAddr = "192.0.2.2:4433".parse().unwrap();
    let packed = |socks: &[std::net::SocketAddr]| {
        let addrs: Vec<String> = socks
            .iter()
            .map(|s| format!("/ip4/{}/udp/{}/quic-v1", s.ip(), s.port()))
            .collect();
        Bytes::from(decdn_incentive::node_register::pack_multiaddrs(&addrs).unwrap())
    };
    let snap = snapshot_from_page(
        vec![
            row(7, 1, "DE", packed(&[a])),
            row(7, 2, "DE", packed(&[a, b])),
            row(8, 3, "DE", Bytes::new()),
            row(8, 4, "US", Bytes::new()),
            row(8, 5, "DE", Bytes::new()),
        ],
        vec![true, true, true, true, false],
        vec![1; 5],
        vec![1; 5],
    )
    .await;

    assert_eq!(snap.dial_addrs.get(&nid(7)), Some(&vec![a, b]));
    let region = |op: u8| snap.regions.get(&addr(op)).map(String::as_str);
    assert_eq!(region(3), Some("DE"));
    assert_eq!(
        region(4),
        Some("US"),
        "claimants of one NodeId keep their own"
    );
    assert_eq!(
        region(5),
        Some("DE"),
        "an inactive operator keeps its region"
    );

    let metrics = Metrics::new();
    publish_region_counts(
        &RwLock::new(snap.participation.clone()),
        &RwLock::new(snap.regions.clone()),
        &metrics,
    );
    let text = metrics.encode().unwrap();
    for line in [
        r#"decdn_participating_set_by_region{node_region="DE"} 3"#,
        r#"decdn_participating_set_by_region{node_region="US"} 1"#,
        "decdn_participating_set_unknown_region 0",
    ] {
        assert!(text.lines().any(|l| l == line), "{line} missing:\n{text}");
    }
}

/// The handles expose the participation map, and a re-read replaces it.
#[tokio::test]
async fn the_participation_map_follows_each_read() {
    let (handles, sync) = assemble_stub(
        StubReads::new(Ok(snapshot_of(&[3]))),
        Arc::new(Metrics::new()),
        snapshot_of(&[1, 2]),
    );
    assert_eq!(
        handles.participation.read().unwrap().get(&addr(2)),
        Some(&Participation {
            active: true,
            since: 2,
            bound_epoch: 102
        })
    );
    sync.refresh().await;
    let map = handles.participation.read().unwrap();
    assert_eq!(map.len(), 1);
    assert_eq!(map.get(&addr(3)).map(|p| p.since), Some(3));
}

#[test]
fn the_epoch_watch_wakes_just_after_the_next_boundary() {
    assert_eq!(
        until_next_epoch(10 * W - 10),
        Duration::from_secs(10) + EPOCH_BOUNDARY_SLACK
    );
    assert_eq!(until_next_epoch(10 * W), EPOCH_WATCH_MAX_SLEEP);
    assert_eq!(until_next_epoch(10 * W + 5), EPOCH_WATCH_MAX_SLEEP);
}

/// The epoch watch re-reads at the first head block of a new epoch, so the
/// participating set switches at the boundary. A later periodic re-read
/// pins at that block, not at the lagged one before the boundary.
#[tokio::test]
async fn an_epoch_boundary_re_reads_at_the_head() {
    let reads = StubReads::new(Ok(snapshot_of(&[2])));
    reads.timestamps.lock().unwrap().insert(7, 10 * W + 100);
    reads.set_head(500, 10 * W + 200);
    let (handles, sync) = assemble_stub(reads, Arc::new(Metrics::new()), snapshot_of(&[1]));

    // Same epoch: no read.
    let wait = sync.epoch_step().await.unwrap();
    assert_eq!(wait, EPOCH_WATCH_MAX_SLEEP);
    assert!(sync.reads.pinned().is_empty());
    assert!(handles.participating_set.is_active(&nid(1)));

    // The head crosses the boundary: read at the head.
    sync.reads.set_head(600, 11 * W + 1);
    sync.epoch_step().await.unwrap();
    assert_eq!(sync.reads.pinned(), vec![600]);
    assert!(handles.participating_set.is_active(&nid(2)));
    assert!(!handles.participating_set.is_active(&nid(1)));

    // A second step in the same epoch reads nothing more.
    sync.epoch_step().await.unwrap();
    assert_eq!(sync.reads.pinned(), vec![600]);

    // The periodic re-read pins the installed block, not the lagged one.
    sync.refresh().await;
    assert_eq!(sync.reads.pinned(), vec![600, 600]);
}

/// A chain clock ahead of the wall clock (a warped local chain) switches the
/// set at the next head read, however many epochs it skipped.
#[tokio::test]
async fn a_warped_chain_clock_switches_the_set() {
    let reads = StubReads::new(Ok(snapshot_of(&[2])));
    reads.timestamps.lock().unwrap().insert(7, 10 * W);
    reads.set_head(9, 13 * W + 5);
    let (handles, sync) = assemble_stub(reads, Arc::new(Metrics::new()), snapshot_of(&[1]));
    sync.epoch_step().await.unwrap();
    assert_eq!(sync.reads.pinned(), vec![9]);
    assert!(handles.participating_set.is_active(&nid(2)));
}

/// A snapshot read at an earlier block than the installed one is dropped.
#[tokio::test]
async fn an_older_snapshot_never_replaces_a_newer_one() {
    let (handles, sync) = assemble_stub(
        StubReads::new(Err("unused")),
        Arc::new(Metrics::new()),
        snapshot_of(&[1]),
    );
    assert!(!sync.install(5, None, snapshot_of(&[2])));
    assert!(handles.participating_set.is_active(&nid(1)));
    assert!(sync.install(8, None, snapshot_of(&[2])));
    assert!(handles.participating_set.is_active(&nid(2)));
}

/// A re-read that a later snapshot overtakes installs nothing and says so,
/// which is what makes the refresh loop ask again.
#[tokio::test]
async fn an_overtaken_refresh_reports_that_it_installed_nothing() {
    let (handles, sync) = assemble_stub(
        StubReads::new(Ok(snapshot_of(&[1]))),
        Arc::new(Metrics::new()),
        snapshot_of(&[1]),
    );
    let closed = sync.reads.gate.acquire().await.unwrap();
    let overtake = async {
        while sync.reads.pinned().is_empty() {
            tokio::task::yield_now().await;
        }
        assert!(sync.install(500, None, snapshot_of(&[2])));
        drop(closed);
    };
    let (installed, ()) = tokio::join!(sync.refresh(), overtake);
    assert!(!installed);
    assert!(handles.participating_set.is_active(&nid(2)));

    assert!(sync.refresh().await, "nothing overtakes this one");
    assert_eq!(sync.reads.pinned(), vec![7, 500]);
}

/// The spawned watch re-reads within seconds of a chain-time boundary.
#[tokio::test(start_paused = true)]
async fn the_epoch_watch_loop_re_reads_after_the_boundary() {
    let reads = StubReads::new(Ok(snapshot_of(&[2])));
    reads.timestamps.lock().unwrap().insert(7, 10 * W);
    reads.set_head(8, 11 * W - 30);
    let (handles, sync) = assemble_stub(reads, Arc::new(Metrics::new()), snapshot_of(&[1]));
    let sync = Arc::new(sync);
    let shutdown = CancellationToken::new();
    tokio::spawn(run_epoch_watch(Arc::clone(&sync), shutdown.clone()));
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(sync.reads.pinned().is_empty());
    // Chain time follows the wall clock past the boundary.
    sync.reads.set_head(20, 11 * W + 1);
    tokio::time::sleep(Duration::from_secs(35)).await;
    assert_eq!(sync.reads.pinned(), vec![20]);
    assert!(handles.participating_set.is_active(&nid(2)));
    shutdown.cancel();
}

#[test]
fn epochs_covered_divides_the_deposit_by_the_burn() {
    let reading = |projected: u64, mbps: u64, rate: u64| DepositReading {
        projected: U256::from(projected),
        effective_mbps: U256::from(mbps),
        rate: U256::from(rate),
    };
    assert_eq!(reading(1_000, 10, 30).epochs_covered(), Some(3));
    assert_eq!(reading(299, 10, 30).epochs_covered(), Some(0));
    assert_eq!(reading(1_000, 0, 30).epochs_covered(), None);
    assert_eq!(reading(1_000, 10, 0).epochs_covered(), None);
    let huge = DepositReading {
        projected: U256::MAX,
        effective_mbps: U256::from(1),
        rate: U256::from(1),
    };
    assert_eq!(huge.epochs_covered(), Some(u64::MAX));
}

#[test]
fn deposit_alert_classifies_the_own_operator() {
    // A run with a low deposit warns; enough deposit or no burn does not.
    assert_eq!(
        deposit_alert(true, 3, Some(2), 4, false),
        DepositAlert::Low { epochs: 2 }
    );
    assert_eq!(
        deposit_alert(true, 3, Some(4), 4, false),
        DepositAlert::None
    );
    assert_eq!(deposit_alert(true, 3, None, 4, false), DepositAlert::None);
    // A threshold of 0 turns the low-deposit warning off.
    assert_eq!(
        deposit_alert(true, 3, Some(0), 0, false),
        DepositAlert::None
    );
    // A run that starts next epoch is not a lapse, but a low deposit warns.
    assert_eq!(
        deposit_alert(false, 9, Some(5), 4, false),
        DepositAlert::None
    );
    assert_eq!(
        deposit_alert(false, 9, Some(1), 4, false),
        DepositAlert::Low { epochs: 1 }
    );
    // No run: lapsed, left or never funded, unless the operator is an origin.
    assert_eq!(
        deposit_alert(false, 0, Some(0), 4, false),
        DepositAlert::NoRun
    );
    assert_eq!(
        deposit_alert(false, 0, Some(0), 4, true),
        DepositAlert::None
    );
}

fn own(address: Address, seats: Arc<crate::dht::SeatedOriginSet>) -> OwnOperator {
    OwnOperator {
        address,
        warn_epochs: 4,
        seats,
    }
}

fn gauge(metrics: &Metrics, name: &str) -> Option<String> {
    let text = metrics.encode().unwrap();
    text.lines()
        .find_map(|l| l.strip_prefix(&format!("{name} ")).map(str::to_owned))
}

/// The own operator's participation is its own address's run, not that of
/// another address claiming the same `NodeId`.
#[tokio::test]
async fn the_own_operator_check_reads_its_own_run_on_a_shared_node_id() {
    let metrics = Arc::new(Metrics::new());
    let reads = StubReads::new(Err("unused"));
    reads.set_deposit(0, 10, 30);
    let mut shared = snapshot_of(&[1]);
    // addr(2) claims nid(1) and participates; addr(1), the own operator, does not.
    shared.operator_to_node.insert(addr(2), nid(1));
    shared.participation.insert(
        addr(1),
        Participation {
            active: false,
            since: 0,
            bound_epoch: 1,
        },
    );
    shared.participation.insert(
        addr(2),
        Participation {
            active: true,
            since: 1,
            bound_epoch: 1,
        },
    );
    let (_handles, sync) = assemble(
        reads,
        Some(own(addr(1), Arc::new(crate::dht::SeatedOriginSet::new()))),
        Arc::clone(&metrics),
        7,
        shared,
    );
    sync.check_own_operator(7).await;
    assert_eq!(
        gauge(&metrics, "decdn_operator_participating").as_deref(),
        Some("0")
    );
}

/// Each read publishes the own operator's epochs and participation.
#[tokio::test]
async fn the_own_operator_check_publishes_its_gauges() {
    let metrics = Arc::new(Metrics::new());
    let reads = StubReads::new(Err("unused"));
    reads.set_deposit(1_000, 10, 30);
    let (_handles, sync) = assemble(
        reads,
        Some(own(addr(1), Arc::new(crate::dht::SeatedOriginSet::new()))),
        Arc::clone(&metrics),
        7,
        snapshot_of(&[1]),
    );
    sync.check_own_operator(7).await;
    assert_eq!(
        gauge(&metrics, "decdn_operator_deposit_epochs_remaining").as_deref(),
        Some("3")
    );
    assert_eq!(
        gauge(&metrics, "decdn_operator_participating").as_deref(),
        Some("1")
    );

    // The operator stays registered but leaves the participating set.
    let mut lapsed = snapshot_of(&[1]);
    lapsed.active.clear();
    if let Some(run) = lapsed.participation.get_mut(&addr(1)) {
        run.active = false;
    }
    assert!(sync.install(8, None, lapsed));
    sync.reads.set_deposit(100, 10, 30);
    sync.check_own_operator(8).await;
    assert_eq!(
        gauge(&metrics, "decdn_operator_participating").as_deref(),
        Some("0")
    );
    assert_eq!(
        gauge(&metrics, "decdn_operator_deposit_epochs_remaining").as_deref(),
        Some("0")
    );
}

/// A seated origin with no run pays no burn: its deposit gauge reads
/// unbounded, so a fleet alert on a low value does not fire for it. The same
/// operator with a run reads its real runway.
#[tokio::test]
async fn an_origin_with_no_run_reads_an_unbounded_deposit() {
    let metrics = Arc::new(Metrics::new());
    let reads = StubReads::new(Err("unused"));
    reads.set_deposit(0, 10, 30);
    let seats = Arc::new(crate::dht::SeatedOriginSet::from_seats([(
        U256::from(7u64),
        addr(1),
    )]));
    let mut no_run = snapshot_of(&[1]);
    no_run.active.clear();
    no_run
        .participation
        .insert(addr(1), Participation::default());
    let (_handles, sync) = assemble(
        reads,
        Some(own(addr(1), seats)),
        Arc::clone(&metrics),
        7,
        no_run,
    );
    sync.check_own_operator(7).await;
    assert_eq!(
        gauge(&metrics, "decdn_operator_participating").as_deref(),
        Some("0")
    );
    let unbounded = i64::MAX.to_string();
    assert_eq!(
        gauge(&metrics, "decdn_operator_deposit_epochs_remaining").as_deref(),
        Some(unbounded.as_str())
    );

    assert!(sync.install(8, None, snapshot_of(&[1])));
    sync.check_own_operator(8).await;
    assert_eq!(
        gauge(&metrics, "decdn_operator_deposit_epochs_remaining").as_deref(),
        Some("0")
    );
}

/// An unregistered own operator reads as not participating and makes no
/// deposit read.
#[tokio::test]
async fn an_unregistered_own_operator_reads_not_participating() {
    let metrics = Arc::new(Metrics::new());
    let reads = StubReads::new(Err("unused"));
    reads.set_deposit(1_000, 10, 30);
    let (_handles, sync) = assemble(
        reads,
        Some(own(addr(9), Arc::new(crate::dht::SeatedOriginSet::new()))),
        Arc::clone(&metrics),
        7,
        snapshot_of(&[1]),
    );
    sync.check_own_operator(7).await;
    assert_eq!(
        gauge(&metrics, "decdn_operator_participating").as_deref(),
        Some("0")
    );
    assert_eq!(
        gauge(&metrics, "decdn_operator_deposit_epochs_remaining").as_deref(),
        Some("0")
    );
}
