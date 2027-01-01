//! [`CacheEngine::set_low_disk`]: a fill stops storing bytes while free disk is
//! low, keeps what it verified, and finishes once space returns.

use super::tests::{bao_for, synth_blob};
use super::*;
use crate::{AdmitControl, AdmitEnd, CHUNK_GROUP_BYTES as GROUP, FillSession};

/// An empty cache in its own directory.
async fn empty_cache() -> anyhow::Result<(CacheEngine, tempfile::TempDir)> {
    let dir = tempfile::tempdir()?;
    Ok((CacheEngine::open(dir.path(), vec![], 16).await?, dir))
}

/// The bytes of `hash` that `engine` holds.
async fn held(engine: &CacheEngine, hash: Hash) -> anyhow::Result<u64> {
    Ok(engine.present_ranges(hash).await?.held_bytes())
}

/// Fail unless `result` is the local store fault of a full disk.
fn ensure_low_disk_fault<R, T>(result: Result<T, (R, CacheError)>) -> anyhow::Result<()> {
    let Err((_, CacheError::Store(cause))) = result else {
        anyhow::bail!("the admit must end with a store fault");
    };
    anyhow::ensure!(
        cause.chain().any(|c| c
            .downcast_ref::<std::io::Error>()
            .is_some_and(|io| io.kind() == std::io::ErrorKind::StorageFull)),
        "the fault says that this machine's disk is short: {cause:#}"
    );
    Ok(())
}

/// A fill that runs when the disk becomes low stops there. The groups it
/// verified stay, protected and announced, and the rest lands once space
/// returns.
#[tokio::test]
async fn a_running_fill_stops_and_the_blob_completes_later() -> anyhow::Result<()> {
    let (engine, _dir) = empty_cache().await?;
    let mut inserts = engine.subscribe_inserts();
    let block = decdn_protocol::DISCOVERY_BLOCK_BYTES;
    let total = block + 8 * GROUP;
    let (root, data, outboard) = synth_blob(usize::try_from(total)?);
    let (hash, ranges, bao) = bao_for(root, &data, outboard.clone(), 0, total, total);

    // The disk becomes low as the second group past the first block lands.
    let low_at = block + 2 * GROUP;
    let on_progress = |end: u64| {
        if end >= low_at {
            engine.set_low_disk(true);
        }
    };
    let stopped = engine
        .admit_bao_stream_until(
            hash,
            ranges,
            total,
            bao.slice(8..),
            None,
            AdmitControl {
                on_progress: Some(&on_progress),
                ..AdmitControl::default()
            },
        )
        .await;

    ensure_low_disk_fault(stopped)?;
    anyhow::ensure!(
        held(&engine, hash).await? == low_at,
        "the store keeps the verified groups and takes no more"
    );
    anyhow::ensure!(
        inserts.try_recv().ok() == Some(hash),
        "the block that landed is announced"
    );
    anyhow::ensure!(
        engine.inner.partial_protected.contains_key(&hash),
        "the partial is protected from garbage collection"
    );
    anyhow::ensure!(
        engine.eviction_candidates().contains_key(&hash),
        "eviction can release the partial"
    );

    // Space returns: the missing tail lands and the blob is whole.
    anyhow::ensure!(engine.set_low_disk(false), "the flag changes back");
    let (_, tail, tail_bao) = bao_for(root, &data, outboard, low_at, total - low_at, total);
    engine
        .admit_bao_stream(hash, tail, total, tail_bao.slice(8..), None)
        .await
        .map_err(|(_, e)| e)?;
    anyhow::ensure!(engine.read_blob(hash).await? == data, "the blob is whole");
    Ok(())
}

/// The disk becomes low as the last leaf lands: nothing is left to store, so the
/// fill ends as a whole one.
#[tokio::test]
async fn a_fill_that_is_done_when_the_disk_gets_low_succeeds() -> anyhow::Result<()> {
    let (engine, _dir) = empty_cache().await?;
    let total = 3 * GROUP;
    let (root, data, outboard) = synth_blob(usize::try_from(total)?);
    let (hash, ranges, bao) = bao_for(root, &data, outboard, 0, total, total);
    let on_progress = |end: u64| {
        if end == total {
            engine.set_low_disk(true);
        }
    };
    let (_, end) = engine
        .admit_bao_stream_until(
            hash,
            ranges,
            total,
            bao.slice(8..),
            None,
            AdmitControl {
                on_progress: Some(&on_progress),
                ..AdmitControl::default()
            },
        )
        .await
        .map_err(|(_, e)| e)?;
    anyhow::ensure!(engine.is_low_disk() && end == AdmitEnd::Drained);
    anyhow::ensure!(engine.read_blob(hash).await? == data, "the blob is whole");
    Ok(())
}

/// A store budget with no serve leg to take the leaves does not bind, so a low
/// disk ends that fill as any other: no leaf is dropped in silence.
#[tokio::test]
async fn a_store_budget_without_a_session_ends_on_a_low_disk() -> anyhow::Result<()> {
    let (engine, _dir) = empty_cache().await?;
    let total = 4 * GROUP;
    let (root, data, outboard) = synth_blob(usize::try_from(total)?);
    let (hash, ranges, bao) = bao_for(root, &data, outboard, 0, total, total);
    engine.set_low_disk(true);
    let ended = engine
        .admit_bao_stream_until(
            hash,
            ranges,
            total,
            bao.slice(8..),
            None,
            AdmitControl {
                store_budget: Some(total),
                ..AdmitControl::default()
            },
        )
        .await;
    ensure_low_disk_fault(ended)
}

/// A fill that starts on a low disk stores nothing, by either admit.
#[tokio::test]
async fn a_fill_that_starts_on_a_low_disk_stores_nothing() -> anyhow::Result<()> {
    let (engine, _dir) = empty_cache().await?;
    let total = 4 * GROUP;
    let (root, data, outboard) = synth_blob(usize::try_from(total)?);
    let (hash, ranges, bao) = bao_for(root, &data, outboard, 0, total, total);
    engine.set_low_disk(true);

    let streamed = engine
        .admit_bao_stream(hash, ranges.clone(), total, bao.slice(8..), None)
        .await;
    ensure_low_disk_fault(streamed)?;
    let whole = engine.admit_bao(hash, ranges, bao).await;
    ensure_low_disk_fault(whole.map_err(|e| ((), e)))?;

    anyhow::ensure!(
        engine.iter_hashes().await?.is_empty(),
        "no entry is left behind"
    );
    Ok(())
}

/// An admit under a store budget has a serve leg to hand its leaves to. While
/// the disk is low it hands them all over, whatever budget is left, so its
/// stream goes on and the store grows no more.
#[tokio::test]
async fn an_admit_under_a_store_budget_passes_its_leaves_on() -> anyhow::Result<()> {
    let total = 6 * GROUP;
    let (root, data, outboard) = synth_blob(usize::try_from(total)?);
    let (hash, ranges, bao) = bao_for(root, &data, outboard, 0, total, total);
    // Low from the start, and low once two groups have landed.
    for stored in [0, 2 * GROUP] {
        let (engine, _dir) = empty_cache().await?;
        engine.set_low_disk(stored == 0);
        let session = FillSession::new(bao_tree::blake3::Hash::from(root), total);
        session.mark_exclusive();
        let on_progress = |end: u64| {
            if end >= stored {
                engine.set_low_disk(true);
            }
        };
        let (_, end) = engine
            .admit_bao_stream_until(
                hash,
                ranges.clone(),
                total,
                bao.slice(8..),
                Some(&session),
                AdmitControl {
                    on_progress: Some(&on_progress),
                    store_budget: Some(total),
                    ..AdmitControl::default()
                },
            )
            .await
            .map_err(|(_, e)| e)?;

        anyhow::ensure!(end == AdmitEnd::Drained, "the admit reads its whole range");
        anyhow::ensure!(
            held(&engine, hash).await? == stored,
            "{stored}: the store grows no more"
        );
        anyhow::ensure!(
            session.passed_bytes() == total - stored,
            "{stored}: every later leaf goes to the serve leg"
        );
    }
    Ok(())
}
