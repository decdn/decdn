//! [`run`] over a store that fails, and over a disk that is nearly full.

use super::tests::seeded_cache;
use super::*;
use anyhow::Context as _;

/// Fail a test whose driver does not end, rather than hang it.
const DEADLINE: Duration = Duration::from_secs(20);

/// Driver parameters under which only free disk can start a sweep.
const fn params(disk_headroom_mb: u64) -> EvictionParams {
    EvictionParams {
        cache_size_mb: 1024,
        disk_headroom_mb,
        high_water_pct: 90,
        target_pct: 80,
        per_sweep_budget: 16,
        tick: Duration::from_millis(5),
    }
}

/// Four small blobs in a fresh cache.
async fn four_blobs(dir: &std::path::Path) -> anyhow::Result<(CacheEngine, Vec<Hash>)> {
    let payloads: Vec<Vec<u8>> = (0..4u8).map(|i| vec![i; 100]).collect();
    seeded_cache(dir, &payloads).await
}

/// Run the driver over `cache` until `free_space` has answered `ticks` times or
/// the driver ends by itself. `free_space` answers `free` bytes.
async fn run_for(
    cache: &CacheEngine,
    metrics: &Arc<CacheMetrics>,
    params: EvictionParams,
    free: u64,
    ticks: u32,
) -> anyhow::Result<CacheResult<()>> {
    let (stop, stopped) = oneshot::channel();
    let mut stop = Some(stop);
    let mut probes = 0u32;
    let free_space = move || {
        // The driver reads the stop after the tick this answer belongs to.
        probes += 1;
        if probes >= ticks {
            stop.take();
        }
        Ok(free)
    };
    Ok(tokio::time::timeout(
        DEADLINE,
        run(
            cache.clone(),
            Arc::clone(metrics),
            params,
            Arc::new(crate::LruEviction),
            free_space,
            |_| {},
            stopped,
        ),
    )
    .await?)
}

/// The store's metadata task is gone, so no store call can work again: the
/// driver ends with the error instead of skipping every tick.
#[tokio::test]
async fn a_dead_store_ends_the_driver_with_its_error() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let (cache, _) = four_blobs(dir.path()).await?;
    cache.shutdown().await?;
    let metrics = Arc::new(CacheMetrics::default());

    let ended = run_for(&cache, &metrics, params(0), u64::MAX, u32::MAX).await?;

    anyhow::ensure!(
        matches!(ended, Err(crate::CacheError::Store(_))),
        "a dead store ends the driver, got {ended:?}"
    );
    anyhow::ensure!(
        metrics.size_measure_failures.get() == 1,
        "the first failed tick ends it"
    );
    Ok(())
}

/// A shutdown closes the store behind a driver that is still in its tick. The
/// stop came first, so the tick's failure is no fault of the store.
#[tokio::test]
async fn a_stopped_driver_reports_no_dead_store() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let (cache, _) = four_blobs(dir.path()).await?;
    cache.shutdown().await?;
    let metrics = Arc::new(CacheMetrics::default());

    let ended = run_for(&cache, &metrics, params(0), u64::MAX, 1).await?;

    anyhow::ensure!(ended.is_ok(), "a stopped driver ends clean, got {ended:?}");
    anyhow::ensure!(metrics.size_measure_failures.get() == 1, "its tick failed");
    Ok(())
}

/// Bytes in every blob of [`many_blobs`], so that a page of their inline data
/// tells itself apart from a page of the entry table.
const MARK: &[u8] = b"a blob the store keeps inline";

/// The start of each tag name the store makes for those blobs, to tell a page
/// of the tag table apart the same way.
const TAG: &[u8] = b"auto-";

/// Enough small blobs in a fresh cache for its entry table to span many pages.
async fn many_blobs(dir: &std::path::Path) -> anyhow::Result<Vec<Hash>> {
    let payloads: Vec<Vec<u8>> = (0..400u32)
        .map(|i| [MARK, &i.to_le_bytes()].concat())
        .collect();
    let (cache, hashes) = seeded_cache(dir, &payloads).await?;
    cache.shutdown().await?;
    Ok(hashes)
}

/// Damage each leaf page of the entry table that holds `hash`, in the closed
/// store under `dir`: its entry count points past the page. The page of the
/// empty blob stays, which an open writes to. This reads redb's file format: a
/// leaf page starts with its type byte, a spare byte and its entry count. After a
/// format change it finds no page and fails.
fn damage_entry(dir: &std::path::Path, hash: Hash) -> anyhow::Result<()> {
    const PAGE: usize = 4096;
    /// The type byte of a leaf page.
    const LEAF: u8 = 1;
    let path = dir.join("blobs.db");
    let mut db = std::fs::read(&path)?;
    let mut damaged = 0;
    for page in db.chunks_mut(PAGE) {
        let holds = |bytes: &[u8]| page.windows(bytes.len()).any(|at| at == bytes);
        if holds(hash.as_bytes())
            && !holds(Hash::EMPTY.as_bytes())
            && !holds(MARK)
            && !holds(TAG)
            && let [LEAF, _, count @ ..] = page
            && let Some(count) = count.first_chunk_mut::<2>()
        {
            *count = u16::MAX.to_le_bytes();
            damaged += 1;
        }
    }
    anyhow::ensure!(damaged > 0, "no leaf page of the store holds the entry");
    std::fs::write(path, db)?;
    Ok(())
}

/// One entry the store cannot read fails the listing on every tick. The store
/// still answers, so the driver counts, skips the tick and goes on: a restart
/// would meet the same entry.
#[tokio::test]
async fn an_unreadable_entry_does_not_end_the_driver() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let hashes = many_blobs(dir.path()).await?;
    // The first in the table's order, so the empty blob is on another page.
    let first = hashes.iter().min().context("the cache holds blobs")?;
    damage_entry(dir.path(), *first)?;
    let cache = CacheEngine::open(dir.path(), Vec::new(), 16).await?;
    anyhow::ensure!(cache.size_snapshot().await.is_err(), "the listing fails");
    let metrics = Arc::new(CacheMetrics::default());

    let ended = run_for(&cache, &metrics, params(0), u64::MAX, 3).await?;

    anyhow::ensure!(ended.is_ok(), "the driver goes on, got {ended:?}");
    anyhow::ensure!(
        metrics.size_measure_failures.get() == 3,
        "each tick counts its failure, got {}",
        metrics.size_measure_failures.get()
    );
    Ok(())
}

/// The driver keeps the larger of `disk_headroom_mb` and the 2 GiB floor free:
/// below that it evicts, above it only the configured size binds.
#[tokio::test]
async fn the_driver_keeps_the_headroom_and_at_least_the_floor_free() -> anyhow::Result<()> {
    for (headroom_mb, free, evicts) in [
        (0, LOW_DISK_FLOOR_BYTES - 1, true),
        (0, 2 * LOW_DISK_FLOOR_BYTES, false),
        (8192, 2 * LOW_DISK_FLOOR_BYTES, true),
        (8192, 8 * LOW_DISK_FLOOR_BYTES, false),
    ] {
        let dir = tempfile::tempdir()?;
        let (cache, hashes) = four_blobs(dir.path()).await?;
        let metrics = Arc::new(CacheMetrics::default());

        run_for(&cache, &metrics, params(headroom_mb), free, 2).await??;

        anyhow::ensure!(
            (cache.eviction_candidates().len() < hashes.len()) == evicts,
            "{free} bytes free, {headroom_mb} MiB kept: eviction must be {evicts}, {} evicted",
            metrics.evictions.get()
        );
    }
    Ok(())
}
