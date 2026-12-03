use super::*;
use alloy::primitives::{B256, Bytes, U64};
use alloy::providers::ProviderBuilder;
use alloy::providers::mock::Asserter;
use alloy::sol_types::SolCall;

use crate::chain_events::boot_retry::BOOT_CHAIN_RETRY_BUDGET;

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
    // The retry: the head, the code-presence `eth_getCode`, then one empty page.
    asserter.push_success(&U64::from(1_000));
    asserter.push_success(&Bytes::from_static(&[0x60]));
    let empty: (
        Vec<OperatorRegistry::NodeInfo>,
        Vec<bool>,
        Vec<u64>,
        Vec<u64>,
    ) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    asserter.push_success(&Bytes::from(
        OperatorRegistry::getRegisteredNodesCall::abi_encode_returns_tuple(&empty),
    ));
    let metrics = Arc::new(Metrics::new());

    let handles = bootstrap(
        ProviderBuilder::new().connect_mocked_client(asserter.clone()),
        Address::repeat_byte(0x11),
        false,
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
    let empty: (
        Vec<OperatorRegistry::NodeInfo>,
        Vec<bool>,
        Vec<u64>,
        Vec<u64>,
    ) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    asserter.push_success(&Bytes::from(
        OperatorRegistry::getRegisteredNodesCall::abi_encode_returns_tuple(&empty),
    ));
    let metrics = Arc::new(Metrics::new());

    bootstrap(
        ProviderBuilder::new().connect_mocked_client(asserter.clone()),
        Address::repeat_byte(0x11),
        false,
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

/// A stalled provider cannot wedge the snapshot: each page read is bounded
/// by the per-call timeout.
#[tokio::test(start_paused = true)]
async fn a_stalled_provider_fails_the_snapshot_read() {
    use crate::chain_events::test_support::{bounded, hanging_provider};

    let registry = OperatorRegistry::new(Address::repeat_byte(0x11), hanging_provider());
    let err = bounded(
        "registry snapshot",
        bootstrap_registry(&registry, BlockId::latest()),
    )
    .await
    .err()
    .map(|e| format!("{e:#}"))
    .unwrap();

    assert!(err.contains("getRegisteredNodes timed out after"), "{err}");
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
        lastMultiaddrUpdate: 0,
        multiaddrs: Bytes::new(),
        regionHint: String::new(),
    }];
    let active: Vec<bool> = Vec::new();
    let since: Vec<u64> = Vec::new();
    let bound: Vec<u64> = Vec::new();
    asserter.push_success(&Bytes::from(
        OperatorRegistry::getRegisteredNodesCall::abi_encode_returns_tuple(&(
            page, active, since, bound,
        )),
    ));
    let provider = ProviderBuilder::new().connect_mocked_client(asserter);

    let err = bootstrap_registry(
        &OperatorRegistry::new(Address::repeat_byte(0x11), provider),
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
    snapshot: std::sync::Mutex<std::result::Result<RegistrySnapshot, &'static str>>,
    reads: std::sync::atomic::AtomicUsize,
    /// The block each `full_snapshot` read pinned, in order.
    pinned: std::sync::Mutex<Vec<u64>>,
    /// What `snapshot_block` returns.
    lagged: std::sync::atomic::AtomicU64,
    head: std::sync::Mutex<std::result::Result<ChainHead, &'static str>>,
    /// Block number → timestamp for `block_timestamp`.
    timestamps: std::sync::Mutex<HashMap<u64, u64>>,
    deposit: std::sync::Mutex<std::result::Result<DepositReading, &'static str>>,
}

impl StubReads {
    fn new(snapshot: std::result::Result<RegistrySnapshot, &'static str>) -> Self {
        Self {
            snapshot: std::sync::Mutex::new(snapshot),
            reads: std::sync::atomic::AtomicUsize::new(0),
            pinned: std::sync::Mutex::new(Vec::new()),
            lagged: std::sync::atomic::AtomicU64::new(7),
            head: std::sync::Mutex::new(Err("no head")),
            timestamps: std::sync::Mutex::new(HashMap::new()),
            deposit: std::sync::Mutex::new(Err("no deposit")),
        }
    }

    fn set(&self, snapshot: std::result::Result<RegistrySnapshot, &'static str>) {
        *self.snapshot.lock().unwrap() = snapshot;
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
        self.reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.pinned.lock().unwrap().push(at);
        match &*self.snapshot.lock().unwrap() {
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
    track_node_addresses: bool,
    metrics: Arc<Metrics>,
    snapshot: RegistrySnapshot,
) -> (RegistryHandles, RegistrySync<StubReads>, RefreshTrigger) {
    assemble(reads, track_node_addresses, None, metrics, 7, snapshot)
}

fn snapshot_of(ids: &[u8]) -> RegistrySnapshot {
    let mut snap = RegistrySnapshot::default();
    for &id in ids {
        snap.active.insert(nid(id));
        snap.bindings.insert(nid(id), addr(id));
        snap.operator_to_node.insert(addr(id), nid(id));
        snap.regions.insert(nid(id), "DE".to_owned());
        snap.participation.insert(
            nid(id),
            Participation {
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
    let (handles, _sync, _trigger) = assemble_stub(
        StubReads::new(Err("unused")),
        true,
        Arc::clone(&metrics),
        snapshot_of(&[1, 2]),
    );
    assert!(handles.participating_set.is_active(&nid(1)));
    assert_eq!(
        handles.node_addresses.as_ref().unwrap().address_of(&nid(2)),
        Some(addr(2))
    );
    assert_eq!(
        handles.operator_to_node.read().unwrap().get(&addr(1)),
        Some(&nid(1))
    );
    assert_eq!(region_of(&handles.regions, nid(1)).as_deref(), Some("DE"));
    let text = metrics.encode().unwrap();
    assert!(
        text.lines().any(|l| l == "decdn_participating_set_count 2"),
        "{text}"
    );
}

#[tokio::test]
async fn bindings_are_not_built_with_pull_through_off() {
    let (handles, _sync, _trigger) = assemble_stub(
        StubReads::new(Err("unused")),
        false,
        Arc::new(Metrics::new()),
        snapshot_of(&[1]),
    );
    assert!(handles.node_addresses.is_none());
    assert!(!handles.operator_to_node.read().unwrap().is_empty());
}

/// A re-read replaces every projection wholesale.
#[tokio::test]
async fn a_refresh_replaces_every_projection() {
    let (handles, sync, _trigger) = assemble_stub(
        StubReads::new(Ok(snapshot_of(&[3]))),
        true,
        Arc::new(Metrics::new()),
        snapshot_of(&[1, 2]),
    );
    sync.refresh().await;
    assert!(!handles.participating_set.is_active(&nid(1)));
    assert!(handles.participating_set.is_active(&nid(3)));
    assert_eq!(handles.operator_to_node.read().unwrap().len(), 1);
    assert_eq!(
        handles.node_addresses.as_ref().unwrap().address_of(&nid(3)),
        Some(addr(3))
    );
}

/// A failed re-read keeps the previous projections and counts the failure.
#[tokio::test]
async fn a_failed_refresh_keeps_the_previous_projections() {
    let metrics = Arc::new(Metrics::new());
    let (handles, sync, _trigger) = assemble_stub(
        StubReads::new(Err("upstream down")),
        true,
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

/// A lookup for an unknown `NodeId` pulls the next re-read forward, rate
/// limited to one per [`UNKNOWN_NODE_REFRESH_GAP`]; a node registered since the
/// boot snapshot becomes active on that re-read.
#[tokio::test(start_paused = true)]
async fn an_unknown_node_pulls_a_rate_limited_refresh() {
    let (handles, sync, trigger) = assemble_stub(
        StubReads::new(Ok(snapshot_of(&[1]))),
        false,
        Arc::new(Metrics::new()),
        snapshot_of(&[1]),
    );
    let sync = Arc::new(sync);
    let shutdown = CancellationToken::new();
    let looped = Arc::clone(&sync);
    tokio::spawn({
        let shutdown = shutdown.clone();
        async move {
            run_refresh_loop(
                REGISTRY_REFRESH_INTERVAL,
                UNKNOWN_NODE_REFRESH_GAP,
                Some(trigger),
                shutdown,
                move || {
                    let looped = Arc::clone(&looped);
                    async move { looped.refresh().await }
                },
            )
            .await;
        }
    });
    sync.reads.set(Ok(snapshot_of(&[1, 9])));

    // Many lookups for the new node inside one gap cost one re-read.
    for _ in 0..20 {
        assert!(!handles.participating_set.is_active(&nid(9)));
    }
    tokio::time::sleep(UNKNOWN_NODE_REFRESH_GAP.saturating_sub(Duration::from_secs(1))).await;
    assert_eq!(
        sync.reads.reads.load(std::sync::atomic::Ordering::SeqCst),
        0
    );
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(
        sync.reads.reads.load(std::sync::atomic::Ordering::SeqCst),
        1
    );
    assert!(handles.participating_set.is_active(&nid(9)));

    // Without a miss, the next read waits out the full interval.
    tokio::time::sleep(REGISTRY_REFRESH_INTERVAL.saturating_sub(Duration::from_secs(5))).await;
    assert_eq!(
        sync.reads.reads.load(std::sync::atomic::Ordering::SeqCst),
        1
    );
    tokio::time::sleep(Duration::from_secs(10)).await;
    assert_eq!(
        sync.reads.reads.load(std::sync::atomic::Ordering::SeqCst),
        2
    );
    shutdown.cancel();
}

const W: u64 = EPOCH_LENGTH_SECS;

/// The page's parallel `since[]` and `boundEpoch[]` land in the participation
/// map for every registered node, participating or not.
#[tokio::test]
async fn a_page_fills_the_participation_map() {
    let asserter = Asserter::new();
    let info = |byte: u8| OperatorRegistry::NodeInfo {
        nodeId: B256::repeat_byte(byte),
        ethAddress: Address::repeat_byte(byte),
        active: true,
        lastMultiaddrUpdate: 0,
        multiaddrs: Bytes::new(),
        regionHint: String::new(),
    };
    let page = vec![info(1), info(2)];
    let active = vec![true, false];
    let since: Vec<u64> = vec![5, 0];
    let bound: Vec<u64> = vec![3, 4];
    asserter.push_success(&Bytes::from(
        OperatorRegistry::getRegisteredNodesCall::abi_encode_returns_tuple(&(
            page, active, since, bound,
        )),
    ));
    let empty: (
        Vec<OperatorRegistry::NodeInfo>,
        Vec<bool>,
        Vec<u64>,
        Vec<u64>,
    ) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    asserter.push_success(&Bytes::from(
        OperatorRegistry::getRegisteredNodesCall::abi_encode_returns_tuple(&empty),
    ));
    let provider = ProviderBuilder::new().connect_mocked_client(asserter);

    let snap = bootstrap_registry(
        &OperatorRegistry::new(Address::repeat_byte(0x11), provider),
        BlockId::latest(),
    )
    .await
    .unwrap();

    assert_eq!(snap.active, HashSet::from([nid(1)]));
    assert_eq!(
        snap.participation.get(&nid(1)),
        Some(&Participation {
            since: 5,
            bound_epoch: 3
        })
    );
    assert_eq!(
        snap.participation.get(&nid(2)),
        Some(&Participation {
            since: 0,
            bound_epoch: 4
        })
    );
    assert_eq!(snap.operator_to_node.len(), 2);
}

/// The handles expose the participation map, and a re-read replaces it.
#[tokio::test]
async fn the_participation_map_follows_each_read() {
    let (handles, sync, _trigger) = assemble_stub(
        StubReads::new(Ok(snapshot_of(&[3]))),
        false,
        Arc::new(Metrics::new()),
        snapshot_of(&[1, 2]),
    );
    assert_eq!(
        handles.participation.read().unwrap().get(&nid(2)),
        Some(&Participation {
            since: 2,
            bound_epoch: 102
        })
    );
    sync.refresh().await;
    let map = handles.participation.read().unwrap();
    assert_eq!(map.len(), 1);
    assert_eq!(map.get(&nid(3)).map(|p| p.since), Some(3));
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
    let (handles, sync, _trigger) =
        assemble_stub(reads, false, Arc::new(Metrics::new()), snapshot_of(&[1]));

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
    let (handles, sync, _trigger) =
        assemble_stub(reads, false, Arc::new(Metrics::new()), snapshot_of(&[1]));
    sync.epoch_step().await.unwrap();
    assert_eq!(sync.reads.pinned(), vec![9]);
    assert!(handles.participating_set.is_active(&nid(2)));
}

/// A snapshot read at an earlier block than the installed one is dropped.
#[tokio::test]
async fn an_older_snapshot_never_replaces_a_newer_one() {
    let (handles, sync, _trigger) = assemble_stub(
        StubReads::new(Err("unused")),
        false,
        Arc::new(Metrics::new()),
        snapshot_of(&[1]),
    );
    assert!(!sync.install(5, None, snapshot_of(&[2])));
    assert!(handles.participating_set.is_active(&nid(1)));
    assert!(sync.install(8, None, snapshot_of(&[2])));
    assert!(handles.participating_set.is_active(&nid(2)));
}

/// The spawned watch re-reads within seconds of a chain-time boundary.
#[tokio::test(start_paused = true)]
async fn the_epoch_watch_loop_re_reads_after_the_boundary() {
    let reads = StubReads::new(Ok(snapshot_of(&[2])));
    reads.timestamps.lock().unwrap().insert(7, 10 * W);
    reads.set_head(8, 11 * W - 30);
    let (handles, sync, _trigger) =
        assemble_stub(reads, false, Arc::new(Metrics::new()), snapshot_of(&[1]));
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

#[test]
fn the_first_alert_warns() {
    assert!(warns(None, DepositAlert::Low { epochs: 2 }, 5));
    assert!(warns(None, DepositAlert::NoRun, 5));
    assert!(!warns(None, DepositAlert::None, 5), "no alert, no warning");
}

#[test]
fn a_repeat_in_the_same_epoch_is_silent() {
    let low = DepositAlert::Low { epochs: 2 };
    assert!(!warns(Some((low, 5)), low, 5));
    assert!(!warns(
        Some((DepositAlert::NoRun, 5)),
        DepositAlert::NoRun,
        5
    ));
}

#[test]
fn a_changed_alert_warns() {
    let low = DepositAlert::Low { epochs: 2 };
    assert!(warns(Some((low, 5)), DepositAlert::Low { epochs: 1 }, 5));
    assert!(warns(Some((low, 5)), DepositAlert::NoRun, 5));
    assert!(warns(Some((DepositAlert::NoRun, 5)), low, 5));
}

#[test]
fn a_new_epoch_warns_again() {
    let low = DepositAlert::Low { epochs: 2 };
    assert!(warns(Some((low, 5)), low, 6));
    assert!(warns(
        Some((DepositAlert::NoRun, 5)),
        DepositAlert::NoRun,
        6
    ));
}

/// The check records the alert it logged with its epoch, keeps it through a
/// silent repeat, and clears it once the alert goes away.
#[tokio::test]
async fn the_own_operator_check_remembers_its_last_warning() {
    let metrics = Arc::new(Metrics::new());
    let reads = StubReads::new(Err("unused"));
    reads.set_deposit(1_000, 10, 30);
    reads.set_head(7, 5 * EPOCH_LENGTH_SECS);
    let (_handles, sync, _trigger) = assemble(
        reads,
        false,
        Some(own(addr(1), Arc::new(crate::dht::SeatedOriginSet::new()))),
        Arc::clone(&metrics),
        7,
        snapshot_of(&[1]),
    );
    let low = Some((DepositAlert::Low { epochs: 3 }, 5));
    sync.check_own_operator(7).await;
    assert_eq!(*sync.alerted.lock().unwrap(), low);
    sync.check_own_operator(7).await;
    assert_eq!(
        *sync.alerted.lock().unwrap(),
        low,
        "a repeat keeps the record"
    );

    sync.reads.set_deposit(1_000_000, 10, 30);
    sync.check_own_operator(7).await;
    assert_eq!(*sync.alerted.lock().unwrap(), None, "no alert clears it");
    assert_eq!(
        gauge(&metrics, "decdn_operator_deposit_epochs_remaining").as_deref(),
        Some("3333"),
        "the gauge moves on every read"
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

/// Each read publishes the own operator's epochs and participation.
#[tokio::test]
async fn the_own_operator_check_publishes_its_gauges() {
    let metrics = Arc::new(Metrics::new());
    let reads = StubReads::new(Err("unused"));
    reads.set_deposit(1_000, 10, 30);
    let (_handles, sync, _trigger) = assemble(
        reads,
        false,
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

/// An unregistered own operator reads as not participating and makes no
/// deposit read.
#[tokio::test]
async fn an_unregistered_own_operator_reads_not_participating() {
    let metrics = Arc::new(Metrics::new());
    let reads = StubReads::new(Err("unused"));
    reads.set_deposit(1_000, 10, 30);
    let (_handles, sync, _trigger) = assemble(
        reads,
        false,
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
