use super::*;

use std::cell::RefCell;
use std::collections::VecDeque;

use alloy::primitives::B256;
use anyhow::Context as _;
use decdn_common::config::{LoadShedPolicyKind, ResolvedLoadShed};

use crate::load_shed::STALL_GRACE;

async fn cache() -> anyhow::Result<(CacheEngine, tempfile::TempDir)> {
    let dir = tempfile::tempdir()?;
    let cache = CacheEngine::open(dir.path(), Vec::new(), 16).await?;
    Ok((cache, dir))
}

fn ensure_line(metrics: &Metrics, line: &str) -> anyhow::Result<()> {
    let text = metrics.encode()?;
    anyhow::ensure!(text.lines().any(|l| l == line), "no `{line}` in\n{text}");
    Ok(())
}

/// The flag and the gauge follow each probe: set below the floor, clear at it,
/// and clear when the probe fails.
#[tokio::test]
async fn the_flag_follows_the_free_disk() -> anyhow::Result<()> {
    let (cache, _dir) = cache().await?;
    let metrics = Arc::new(Metrics::new());
    let probes = RefCell::new(VecDeque::new());
    let mut watch = LowDiskWatch::new(cache.clone(), Arc::clone(&metrics), || {
        probes
            .borrow_mut()
            .pop_front()
            .unwrap_or_else(|| Err(anyhow::anyhow!("no such volume")))
    });
    let floor = LOW_DISK_FLOOR_BYTES;
    for (probe, low) in [
        (Some(floor), false),
        (Some(floor - 1), true),
        (Some(0), true),
        (Some(floor), false),
        (Some(0), true),
        (None, false),
    ] {
        probes.borrow_mut().extend(probe.map(Ok));
        watch.check();
        anyhow::ensure!(cache.is_low_disk() == low, "{probe:?} bytes free");
        ensure_line(&metrics, &format!("decdn_disk_low {}", i32::from(low)))?;
    }
    Ok(())
}

/// The watch knows the disk before it returns, and follows it from then on.
#[tokio::test]
async fn the_watch_probes_before_it_returns_and_goes_on() -> anyhow::Result<()> {
    let (cache, _dir) = cache().await?;
    let mut tasks = JoinSet::new();
    let free = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let probed = Arc::clone(&free);
    let stop = start(
        &mut tasks,
        Duration::from_millis(1),
        cache.clone(),
        Arc::new(Metrics::new()),
        move || Ok(probed.load(std::sync::atomic::Ordering::SeqCst)),
    );
    anyhow::ensure!(cache.is_low_disk(), "the first probe runs in the call");

    free.store(LOW_DISK_FLOOR_BYTES, std::sync::atomic::Ordering::SeqCst);
    tokio::time::timeout(Duration::from_secs(20), async {
        while cache.is_low_disk() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .context("the watch stopped after its first probe")?;

    drop(stop);
    tokio::time::timeout(Duration::from_secs(20), tasks.join_all()).await?;
    Ok(())
}

/// A probe that keeps failing logs its fault once, and so does its end. It clears
/// a low disk without the claim that space returned.
#[tokio::test]
async fn a_failing_probe_is_logged_once() -> anyhow::Result<()> {
    let (cache, _dir) = cache().await?;
    let logs = tempfile::NamedTempFile::new()?;
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(std::sync::Mutex::new(logs.reopen()?))
        .finish();
    let mut answers = VecDeque::from([
        Ok(0),
        Err(anyhow::anyhow!("gone")),
        Err(anyhow::anyhow!("gone")),
        Ok(u64::MAX),
        Ok(u64::MAX),
    ]);
    let mut watch = LowDiskWatch::new(cache, Arc::new(Metrics::new()), || {
        answers.pop_front().unwrap_or(Ok(u64::MAX))
    });
    tracing::subscriber::with_default(subscriber, || {
        for _ in 0..5 {
            watch.check();
        }
    });
    let logs = std::fs::read_to_string(logs.path())?;
    for line in [
        "free-disk probe of the cache volume failed",
        "free-disk probe of the cache volume works again",
    ] {
        anyhow::ensure!(logs.matches(line).count() == 1, "`{line}` in\n{logs}");
    }
    anyhow::ensure!(!logs.contains("no longer low"), "{logs}");
    Ok(())
}

/// While the disk is low, each run ends the one stream stalled the longest on a
/// node without pressure. A stream inside the time it paid for keeps going, and
/// so does every stream once space returns.
#[tokio::test(start_paused = true)]
async fn a_low_disk_ends_a_stalled_stream_without_pressure() -> anyhow::Result<()> {
    let (cache, _dir) = cache().await?;
    let shed = LoadShedController::from_config(&ResolvedLoadShed {
        policy: LoadShedPolicyKind::AlwaysAdmit,
        egress_budget_mbps: 0,
        max_concurrent_serves_high: 0,
        max_concurrent_serves_low: 0,
        per_client_serve_cap: 0,
    });
    let [mut first, mut second, mut moving] = [1, 2, 3].map(|n| shed.acquire(B256::repeat_byte(n)));
    let first_wait = first.wait_on_client();
    tokio::time::advance(std::time::Duration::from_millis(1)).await;
    let second_wait = second.wait_on_client();
    tokio::time::advance(STALL_GRACE).await;
    moving.pay(decdn_protocol::CHUNK_BYTES);
    let moving_wait = moving.wait_on_client();
    let told_to_end = async |wait: &crate::load_shed::SlotWait<'_>| {
        tokio::time::timeout(std::time::Duration::ZERO, wait.ended())
            .await
            .is_ok()
    };

    relieve(&cache, &shed);
    anyhow::ensure!(!told_to_end(&first_wait).await, "the disk is not low");

    cache.set_low_disk(true);
    // The sampler of the runtime relieves the disk on each of its runs.
    super::super::sample_load(
        &shed,
        &crate::warming_allowance::WarmingAllowance::new(1, 1),
        &Metrics::new(),
        &cache,
    );
    anyhow::ensure!(told_to_end(&first_wait).await, "stalled the longest");
    anyhow::ensure!(!told_to_end(&second_wait).await, "one run ends one stream");
    relieve(&cache, &shed);
    anyhow::ensure!(told_to_end(&second_wait).await, "the next run");
    relieve(&cache, &shed);
    anyhow::ensure!(!told_to_end(&moving_wait).await, "a moving stream stays");

    drop((first_wait, second_wait, moving_wait));
    anyhow::ensure!(first.ended_for_disk(), "it ends for the disk");
    anyhow::ensure!(!moving.ended_for_disk());

    cache.set_low_disk(false);
    let kept = moving.wait_on_client();
    tokio::time::advance(STALL_GRACE * 2).await;
    relieve(&cache, &shed);
    anyhow::ensure!(!told_to_end(&kept).await, "space has returned");
    Ok(())
}
