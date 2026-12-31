use super::super::*;
use super::*;

use decdn_incentive::{LaneKey, LaneState, MemoryPoolStateStore, StoreError};

/// Fail a test that hangs on a dead store.
const DEADLINE: Duration = Duration::from_secs(20);

/// A lane store whose every flush fails with the given error.
struct FlushFails(MemoryPoolStateStore, fn() -> StoreError);

impl PoolStateStore for FlushFails {
    fn load_all(&self) -> Result<Vec<LaneState>, StoreError> {
        self.0.load_all()
    }
    fn record(&self, state: &LaneState) -> Result<(), StoreError> {
        self.0.record(state)
    }
    fn forget(&self, key: LaneKey) -> Result<(), StoreError> {
        self.0.forget(key)
    }
    fn get(&self, key: LaneKey) -> Result<Option<LaneState>, StoreError> {
        self.0.get(key)
    }
    fn flush(&self) -> Result<(), StoreError> {
        Err((self.1)())
    }
}

fn store(fails_with: fn() -> StoreError) -> Arc<dyn PoolStateStore> {
    Arc::new(FlushFails(MemoryPoolStateStore::new(), fails_with))
}

fn codec() -> StoreError {
    StoreError::Codec("a row".into())
}

fn storage() -> StoreError {
    StoreError::Backend("commit".into())
}

fn flush_failures(metrics: &metrics::Metrics) -> anyhow::Result<u64> {
    let text = metrics.encode()?;
    text.lines()
        .find_map(|l| l.strip_prefix("decdn_lane_flush_failures_total "))
        .context("no flush failure counter")?
        .parse()
        .context("counter value")
}

/// A storage fault of one pool counts over the codec error of another, in
/// either order.
#[test]
fn a_storage_fault_goes_before_a_codec_error() {
    for stores in [
        [store(codec), store(storage)],
        [store(storage), store(codec)],
    ] {
        assert!(flush_all(&stores).is_err_and(|err| err.is_storage_fault()));
    }
}

/// The first flush that fails in the storage reports the lane store dead.
#[tokio::test]
async fn a_storage_fault_of_a_flush_reports_the_lane_store() -> anyhow::Result<()> {
    let metrics = Arc::new(metrics::Metrics::new());
    let failure = StoreFailure::default();

    tokio::time::timeout(
        DEADLINE,
        flush_lanes(
            vec![store(codec), store(storage)],
            Duration::from_millis(1),
            Arc::clone(&metrics),
            failure.clone(),
        ),
    )
    .await
    .context("the flush timer goes on over a dead store")?;

    let cause = failure.cause().context("nothing was reported")?;
    anyhow::ensure!(cause.contains("lane store"), "{cause}");
    anyhow::ensure!(flush_failures(&metrics)? == 1);
    Ok(())
}

/// A record that does not encode is no fault of the storage: the timer counts
/// it and flushes again.
#[tokio::test]
async fn a_codec_error_of_a_flush_reports_nothing() -> anyhow::Result<()> {
    let metrics = Arc::new(metrics::Metrics::new());
    let failure = StoreFailure::default();
    let timer = tokio::spawn(flush_lanes(
        vec![store(codec)],
        Duration::from_millis(1),
        Arc::clone(&metrics),
        failure.clone(),
    ));

    tokio::time::timeout(DEADLINE, async {
        while flush_failures(&metrics).is_ok_and(|n| n < 3) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .context("the timer stopped")?;

    anyhow::ensure!(!timer.is_finished() && failure.cause().is_none());
    timer.abort();
    Ok(())
}

/// A step ends by itself while every store works, and at the limit once one is
/// dead, also when the report comes during the step.
#[tokio::test(start_paused = true)]
async fn only_a_dead_store_bounds_a_step() -> anyhow::Result<()> {
    let failure = StoreFailure::default();
    let limit = Duration::from_secs(1);
    let slow = tokio::time::sleep(limit * 10);
    anyhow::ensure!(failure.bound("slow", limit, slow).await.is_some());

    let hung = failure.bound("hung", limit, std::future::pending::<()>());
    let report = async {
        tokio::time::sleep(limit * 10).await;
        failure.report("cache store", &"gone");
        failure.report("lane store", &"a later report");
    };
    let (ended, ()) = tokio::join!(hung, report);
    anyhow::ensure!(ended.is_none());
    anyhow::ensure!(failure.cause() == Some("the cache store is dead: gone"));

    let quick = failure.bound("quick", limit, std::future::ready(7)).await;
    anyhow::ensure!(quick == Some(7), "a step that ends is not cut");
    Ok(())
}

/// The handles of a node with `stores`, nothing to redeem and no other task.
fn handles(
    stores: Vec<Arc<dyn PoolStateStore>>,
    store_failure: StoreFailure,
) -> ShutdownHandles<alloy::providers::RootProvider> {
    let stop = || oneshot::channel().0;
    ShutdownHandles {
        metrics_stop_tx: stop(),
        egress_ewma_stop_tx: stop(),
        low_disk_stop_tx: stop(),
        buyer_bootstrap_stop_tx: stop(),
        origin_rescan_stop_tx: None,
        record_store_gc_stop_tx: stop(),
        eviction_stop_tx: stop(),
        dht_rate_limit_gc_stop_tx: stop(),
        serve_rate_limit_gc_stop_tx: stop(),
        reputation_evict_stop_tx: stop(),
        republish_stop: CancellationToken::new(),
        bucket_refresh_stop_tx: stop(),
        admin_stop_tx: None,
        rpc_watchdog: None,
        chain_sync_stop: CancellationToken::new(),
        chain_sync_tasks: Vec::new(),
        payment_services: Vec::new(),
        warming_creditor: StopHandle::spawn(|_| async {}),
        lane_flush_task: tokio::spawn(async {}),
        store_failure,
        deadline: SHUTDOWN_DEADLINE,
        pool_state_stores: stores,
        attestations: crate::dht::attestation::test_support::self_signing(),
        node_metrics: Arc::new(metrics::Metrics::new()),
        tasks: JoinSet::new(),
    }
}

/// A lane store whose flush waits until the test drops the sender, as a write
/// to a disk that does not answer.
struct FlushHangs(std::sync::Mutex<std::sync::mpsc::Receiver<()>>);

impl PoolStateStore for FlushHangs {
    fn load_all(&self) -> Result<Vec<LaneState>, StoreError> {
        Ok(Vec::new())
    }
    fn record(&self, _: &LaneState) -> Result<(), StoreError> {
        Ok(())
    }
    fn forget(&self, _: LaneKey) -> Result<(), StoreError> {
        Ok(())
    }
    fn get(&self, _: LaneKey) -> Result<Option<LaneState>, StoreError> {
        Ok(None)
    }
    fn flush(&self) -> Result<(), StoreError> {
        let _ = self.0.lock().map(|hung| hung.recv());
        Ok(())
    }
}

/// Steps that hang once a store is dead do not hold the shutdown: a chain task
/// that never ends, a flush that never returns, and a background task that is
/// stuck in a system call.
// One worker sits in the stuck task, so the test needs a second one on any host.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn steps_that_hang_do_not_hold_the_shutdown() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let cache = CacheEngine::open(dir.path(), Vec::new(), 16).await?;
    let failure = StoreFailure::default();
    failure.report("lane store", &"gone");
    let (flush_ends, hung) = std::sync::mpsc::channel();
    let (task_ends, stuck) = std::sync::mpsc::channel::<()>();
    let mut handles = handles(
        vec![Arc::new(FlushHangs(std::sync::Mutex::new(hung)))],
        failure,
    );
    let metrics = Arc::clone(&handles.node_metrics);
    handles.deadline = Duration::from_millis(100);
    handles
        .chain_sync_tasks
        .push(tokio::spawn(std::future::pending()));
    handles.tasks.spawn(async move {
        let _ = stuck.recv();
    });

    let ended = end_node(cache, handles, ShutdownSignal::StoreFailed).await;
    drop((flush_ends, task_ends));

    let err = ended.err().context("the node exits with success")?;
    anyhow::ensure!(err.to_string().contains("lane store is dead"), "{err}");
    anyhow::ensure!(
        flush_failures(&metrics)? == 1,
        "the final flush did not end"
    );
    Ok(())
}

/// The final flush is the first to meet a dead lane store: the node exits with
/// an error. A record that does not encode is no reason for one.
#[tokio::test(flavor = "multi_thread")]
async fn a_storage_fault_of_the_final_flush_is_an_error_of_the_node() -> anyhow::Result<()> {
    for (fails_with, message) in [
        (storage as fn() -> StoreError, Some("lane store is dead")),
        (codec, None),
    ] {
        let dir = tempfile::tempdir()?;
        let cache = CacheEngine::open(dir.path(), Vec::new(), 16).await?;
        let handles = handles(vec![store(fails_with)], StoreFailure::default());
        let ended = end_node(cache, handles, ShutdownSignal::Sigint).await;
        match (ended, message) {
            (Ok(()), None) => {}
            (Err(err), Some(message)) => {
                anyhow::ensure!(err.to_string().contains(message), "{err}");
            }
            (ended, _) => anyhow::bail!("the node ends with {ended:?}"),
        }
    }
    Ok(())
}

/// The shutdown waits for the attestation files still queued, also while
/// another task holds the attestations.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn the_shutdown_writes_the_queued_attestation_files() -> anyhow::Result<()> {
    use crate::attestations::{ATTESTATIONS_DIR, Attestations};
    use crate::dht::attestation::test_support::{attest, open_pipe, verifier};

    let dir = tempfile::tempdir()?;
    let attestations = Arc::new(Attestations::open(verifier(), dir.path(), None));
    let path = |hash: [u8; 32]| {
        let ns = attest(hash).namespace_id;
        let name = format!("{}-{}", alloy::hex::encode(hash), alloy::hex::encode(ns));
        dir.path().join(ATTESTATIONS_DIR).join(name)
    };
    // The temporary file of the first hash is a pipe, so the writer stops
    // there until the test opens it.
    let pipe = path([1; 32]).with_extension("tmp");
    nix::unistd::mkfifo(&pipe, nix::sys::stat::Mode::S_IRWXU)?;
    for hash in [[1; 32], [2; 32]] {
        anyhow::ensure!(attestations.keep(hash, attest(hash)));
    }
    let cache_dir = tempfile::tempdir()?;
    let cache = CacheEngine::open(cache_dir.path(), Vec::new(), 16).await?;
    let mut handles = handles(Vec::new(), StoreFailure::default());
    handles.attestations = Arc::clone(&attestations);
    let reader = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_secs(1));
        open_pipe(&pipe)
    });
    end_node(cache, handles, ShutdownSignal::Sigint).await?;
    let written = path([2; 32]).exists();
    let opened = reader.join();
    anyhow::ensure!(opened.is_ok_and(|pipe| pipe.is_ok()));
    anyhow::ensure!(written, "the node ended before the second file was written");
    Ok(())
}

/// Once a store is dead, an attestation file that cannot be written does not
/// hold the shutdown past the deadline.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_dead_store_bounds_the_attestation_flush() -> anyhow::Result<()> {
    use crate::attestations::{ATTESTATIONS_DIR, Attestations};
    use crate::dht::attestation::test_support::{attest, open_pipe, verifier};

    let dir = tempfile::tempdir()?;
    let attestations = Arc::new(Attestations::open(verifier(), dir.path(), None));
    let hash = [1; 32];
    let ns = attest(hash).namespace_id;
    let name = format!("{}-{}", alloy::hex::encode(hash), alloy::hex::encode(ns));
    // The temporary file is a pipe, so the writer stops there until the test
    // opens it.
    let pipe = dir
        .path()
        .join(ATTESTATIONS_DIR)
        .join(name)
        .with_extension("tmp");
    nix::unistd::mkfifo(&pipe, nix::sys::stat::Mode::S_IRWXU)?;
    anyhow::ensure!(attestations.keep(hash, attest(hash)));

    let cache_dir = tempfile::tempdir()?;
    let cache = CacheEngine::open(cache_dir.path(), Vec::new(), 16).await?;
    let failure = StoreFailure::default();
    failure.report("lane store", &"gone");
    let mut handles = handles(Vec::new(), failure);
    handles.attestations = Arc::clone(&attestations);
    handles.deadline = Duration::from_millis(100);
    let ended = end_node(cache, handles, ShutdownSignal::StoreFailed).await;
    // Let the blocked flush end, so the test's runtime can.
    let _reader = open_pipe(&pipe)?;
    attestations.flush();
    let err = ended.err().context("the node exits with success")?;
    anyhow::ensure!(err.to_string().contains("lane store is dead"), "{err}");
    Ok(())
}

/// The close of the cache store takes as long as it needs while every store
/// works. A close that hangs on a dead store ends at the deadline.
#[tokio::test(start_paused = true)]
async fn a_dead_store_bounds_the_close_of_the_cache_store() -> anyhow::Result<()> {
    let failure = StoreFailure::default();
    let limit = Duration::from_secs(1);
    let fails_late = async {
        tokio::time::sleep(limit * 10).await;
        Err(decdn_cache::CacheError::Store(anyhow::anyhow!("late")))
    };
    let closed = close_cache(&failure, limit, fails_late).await;
    anyhow::ensure!(closed.is_some(), "a slow close is not cut");

    failure.report("cache store", &"gone");
    let closed = tokio::time::timeout(
        limit * 2,
        close_cache(&failure, limit, std::future::pending()),
    )
    .await
    .context("the close hangs")?;
    anyhow::ensure!(closed.is_none());
    Ok(())
}

/// Shut a node down over `cache`, and fail if that hangs.
async fn end_node(
    cache: CacheEngine,
    handles: ShutdownHandles<alloy::providers::RootProvider>,
    signal: ShutdownSignal,
) -> anyhow::Result<()> {
    let end = async {
        let (ep, _) = super::super::tests::loopback_endpoint(Vec::new()).await;
        let router = Router::spawn(
            ep,
            Vec::new(),
            HandshakeLimits::default(),
            Arc::new(metrics::Metrics::new()),
        );
        let drain = Arc::new(admin::DrainTrigger::default());
        shutdown(handles, router, signal, &drain, cache).await
    };
    tokio::time::timeout(DEADLINE, end)
        .await
        .context("the shutdown hangs on the dead store")?
}

/// Run the end of a node over `cache`: wait for the signal that `failure`
/// gives, then shut down.
async fn stop_node(cache: CacheEngine, failure: StoreFailure) -> anyhow::Result<()> {
    let (_dir, cfg) = super::super::tests::cfg_with_origins(Vec::new());
    let reload_state = super::super::tests::reload_state(&cfg);
    let drain = Arc::new(admin::DrainTrigger::default());
    let signal = tokio::time::timeout(
        DEADLINE,
        wait_for_shutdown(&reload_state, None, &drain, &failure),
    )
    .await
    .context("a dead store does not stop the node")?;
    assert_eq!(signal.to_string(), "store-failed");

    end_node(cache, handles(vec![store(storage)], failure), signal).await
}

/// The metadata task of the cache store is gone. The eviction driver finds
/// that out, the node stops by itself, the shutdown ends, and the node exits
/// with the store as the cause.
#[tokio::test(flavor = "multi_thread")]
async fn a_dead_cache_store_stops_the_node_with_an_error() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let cache = CacheEngine::open(dir.path(), Vec::new(), 16).await?;
    cache.shutdown().await?;
    let failure = StoreFailure::default();
    let (_stop_tx, stop_rx) = oneshot::channel();
    let driver = decdn_cache::eviction_driver::run(
        cache.clone(),
        Arc::new(decdn_cache::CacheMetrics::default()),
        decdn_cache::EvictionParams {
            cache_size_mb: 1024,
            disk_headroom_mb: 0,
            high_water_pct: 90,
            target_pct: 80,
            per_sweep_budget: 16,
            tick: Duration::from_millis(5),
        },
        Arc::new(decdn_cache::LruEviction),
        || Ok(u64::MAX),
        |_| {},
        stop_rx,
    );
    tokio::spawn(report_dead_cache(driver, failure.clone()));

    let exit = stop_node(cache, failure).await;

    let err = exit.err().context("the node exits with success")?;
    anyhow::ensure!(
        err.to_string().starts_with("the cache store is dead"),
        "{err}"
    );
    Ok(())
}

/// A dead lane store stops the node the same way, over a cache that works.
#[tokio::test(flavor = "multi_thread")]
async fn a_dead_lane_store_stops_the_node_with_an_error() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let cache = CacheEngine::open(dir.path(), Vec::new(), 16).await?;
    let failure = StoreFailure::default();
    tokio::spawn(flush_lanes(
        vec![store(storage)],
        Duration::from_millis(1),
        Arc::new(metrics::Metrics::new()),
        failure.clone(),
    ));

    let exit = stop_node(cache.clone(), failure).await;

    let err = exit.err().context("the node exits with success")?;
    anyhow::ensure!(
        err.to_string().starts_with("the lane store is dead"),
        "{err}"
    );
    anyhow::ensure!(
        cache.size_snapshot().await.is_err(),
        "the shutdown closed the cache store"
    );
    Ok(())
}
