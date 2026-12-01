//! Integration tests for [`decdn_cache::CacheEngine`]'s store: GC reclaim of
//! evicted blobs, flush on shutdown, the ranged origin draw, and the bao
//! export of a held blob.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use decdn_cache::{
    CacheEngine, CacheError, CacheMetrics, Hash, Origin, OriginKind, OriginPullError,
    OriginRangeRequest, PinnedHashes, RetryPolicy,
};

fn err_of<T: std::fmt::Debug, E>(r: Result<T, E>) -> anyhow::Result<E> {
    r.err()
        .ok_or_else(|| anyhow::anyhow!("expected error, got Ok"))
}

/// Deterministic pseudo-random blob.
fn make_blob(len: usize, seed: u32) -> Vec<u8> {
    let mut payload = vec![0u8; len];
    let mut x = seed;
    for b in &mut payload {
        x ^= x << 13;
        x ^= x >> 17;
        x ^= x << 5;
        *b = x.to_le_bytes().first().copied().unwrap_or(0);
    }
    payload
}

/// Bound on a GC wait. It only catches a hung GC task: the waits count
/// sweeps, so a loaded host makes them slower but does not fail them.
const GC_HANG_BOUND: Duration = Duration::from_secs(30);

/// Waits until the GC loop has run `target` sweeps (`gc_runs >= target`).
async fn wait_for_gc_runs(metrics: &CacheMetrics, target: u64) -> anyhow::Result<()> {
    let deadline = std::time::Instant::now() + GC_HANG_BOUND;
    while metrics.gc_runs.get() < target {
        anyhow::ensure!(
            std::time::Instant::now() < deadline,
            "GC hung: gc_runs = {} after {GC_HANG_BOUND:?}, want {target}",
            metrics.gc_runs.get()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    Ok(())
}

/// Waits until GC deletes bytes whose last tag is gone before this call, and
/// counts them in `gc_bytes_reclaimed`.
///
/// Attribution lags one sweep: each sweep's protect callback diffs its
/// pre-sweep snapshot against the previous one. Let `r` be `gc_runs` on entry.
/// Sweep `r + 1` marks after the tag is gone, so it deletes the bytes at the
/// latest. The snapshot of sweep `r + 2` does not hold them, so its callback
/// counts them. The callback bumps `gc_runs` before `gc_bytes_reclaimed`, so
/// the wait runs to sweep `r + 3`, which starts after both bumps of sweep
/// `r + 2`.
async fn wait_for_gc_reclaim(metrics: &CacheMetrics) -> anyhow::Result<()> {
    let start = metrics.gc_runs.get();
    wait_for_gc_runs(metrics, start + 3).await
}

/// An engine with no origins, a metrics handle and a GC sweep every
/// `gc_interval` (`ZERO` disables GC).
async fn gc_engine(
    gc_interval: Duration,
) -> anyhow::Result<(CacheEngine, Arc<CacheMetrics>, tempfile::TempDir)> {
    let tmp = tempfile::tempdir()?;
    let metrics = Arc::new(CacheMetrics::default());
    let engine = CacheEngine::open_full(
        tmp.path(),
        Vec::new(),
        16,
        PinnedHashes::empty(),
        RetryPolicy::default(),
        decdn_cache::CircuitBreakerPolicy::default(),
        Some(Arc::clone(&metrics)),
        gc_interval,
    )
    .await?;
    Ok((engine, metrics, tmp))
}

/// #860 regression: a logically-evicted blob keeps its protecting named
/// tag, so iroh-blobs GC can never reclaim its disk — contradicting the
/// "reclaimed on the next GC sweep" guarantee. `evict()` must delete the
/// tag so the sweep frees the bytes while serving stops immediately.
#[tokio::test]
async fn evict_makes_blob_gc_eligible() -> anyhow::Result<()> {
    let payload: &[u8] = b"content to evict and reclaim";
    let (engine, metrics, _tmp) = gc_engine(Duration::from_millis(200)).await?;

    // Cache the blob (creates the protecting named tag), then evict it.
    let hash = engine.insert_blob(payload.to_vec()).await?;
    anyhow::ensure!(
        engine.inspect(hash).await?.size_bytes.is_some(),
        "blob must be on disk after caching"
    );
    engine.evict(hash).await?;
    anyhow::ensure!(
        engine.inspect(hash).await?.already_evicted,
        "evict must logically stop serving"
    );

    wait_for_gc_reclaim(&metrics).await?;

    anyhow::ensure!(
        engine.inspect(hash).await?.size_bytes.is_none(),
        "evicted blob's bytes must be GC-reclaimed once its tag is deleted (#860)"
    );
    anyhow::ensure!(
        metrics.gc_bytes_reclaimed.get() > 0,
        "gc_bytes_reclaimed must be nonzero after reclaiming the evicted blob; got {}",
        metrics.gc_bytes_reclaimed.get()
    );
    Ok(())
}

/// Locks in the **lagged-by-one-cycle attribution** documented in the
/// `gc_bytes_reclaimed_total` metric: the first sweep records a baseline
/// and reports zero reclaim, and each later sweep counts the bytes the
/// previous sweep deleted. The check is that the total equals the payload
/// exactly. A first sweep that counted the whole blob set would add the
/// payload twice, which inflates `gc_bytes_reclaimed_total` by the entire
/// blob set on every restart — the exact alert signal
/// `gc_bytes_reclaimed_total` exists for. A post-sweep snapshot never sees
/// the deleted blob and counts zero.
#[tokio::test]
async fn gc_attribution_lags_one_cycle() -> anyhow::Result<()> {
    let payload: &[u8] = b"a body evicted to become GC-eligible";
    let (engine, metrics, _tmp) = gc_engine(Duration::from_millis(200)).await?;
    let hash = engine.insert_blob(payload.to_vec()).await?;
    engine.evict(hash).await?;

    // The store holds only the evicted blob. One sweep deletes it and the
    // next one counts it; every later snapshot lacks it, so later sweeps add
    // nothing.
    wait_for_gc_reclaim(&metrics).await?;
    anyhow::ensure!(
        metrics.gc_bytes_reclaimed.get() == payload.len() as u64,
        "gc_bytes_reclaimed_total must count the deleted blob exactly once \
         ({} bytes): the first sweep has no baseline and counts nothing; got {}",
        payload.len(),
        metrics.gc_bytes_reclaimed.get()
    );
    Ok(())
}

/// With `gc_interval = Duration::ZERO`, iroh-blobs must NOT spawn a GC loop:
/// an evicted blob's untagged bytes stay on disk, and the GC metrics stay at
/// zero. Locks in the `if gc_interval.is_zero() { None } else { Some(...) }`
/// polarity at `engine.rs::open_full` — a regression that swapped it would
/// silently re-enable GC for every operator who set `gc_interval_sec = 0` (or
/// silently disable it for everyone else).
#[tokio::test]
async fn gc_disabled_does_not_reclaim_or_emit_metrics() -> anyhow::Result<()> {
    let payload: &[u8] = b"a body that stays on disk with GC disabled";
    let (engine, metrics, _tmp) = gc_engine(Duration::ZERO).await?;
    let hash = engine.insert_blob(payload.to_vec()).await?;
    engine.evict(hash).await?;

    // Sleep long enough that a 200ms-interval GC loop would have fired
    // multiple times if it had been spawned. With GC disabled, nothing
    // should change.
    tokio::time::sleep(Duration::from_millis(800)).await;

    anyhow::ensure!(
        engine.inspect(hash).await?.size_bytes.is_some(),
        "evicted bytes must remain on disk when GC is disabled; got size_bytes = None"
    );
    anyhow::ensure!(
        metrics.gc_runs.get() == 0,
        "gc_runs_total must stay at 0 when GC is disabled; got {}",
        metrics.gc_runs.get()
    );
    anyhow::ensure!(
        metrics.gc_bytes_reclaimed.get() == 0,
        "gc_bytes_reclaimed_total must stay at 0 when GC is disabled; got {}",
        metrics.gc_bytes_reclaimed.get()
    );
    Ok(())
}

#[tokio::test]
async fn shutdown_flushes_without_drop() -> anyhow::Result<()> {
    // Prove that `shutdown()` — not `Drop` — is what flushes pending state
    // to disk. `FsStore::Drop` also flushes, so a naive "shutdown, drop,
    // reopen" test passes even if `shutdown()` is a no-op. Using
    // `std::mem::forget` to skip `Drop` isolates the flush-on-shutdown
    // contract.
    let payload: &[u8] = b"persisted via shutdown, not drop";

    let tmp = tempfile::tempdir()?;
    let hash = {
        let engine = CacheEngine::open(tmp.path(), Vec::new(), 16).await?;
        let hash = engine.insert_blob(payload.to_vec()).await?;
        engine.shutdown().await?;
        // Skip Drop so this test fails if shutdown() stopped flushing.
        std::mem::forget(engine);
        hash
    };

    let engine = CacheEngine::open(tmp.path(), Vec::new(), 16).await?;
    anyhow::ensure!(
        engine.has(hash).await?,
        "reopened engine should see the blob flushed by shutdown()"
    );
    let got = engine.read_blob(hash).await?;
    anyhow::ensure!(
        &got[..] == payload,
        "reopened engine should hold the cached payload"
    );
    Ok(())
}

#[tokio::test]
async fn open_on_file_path_yields_store_error() -> anyhow::Result<()> {
    // `CacheEngine::open` calls `create_dir_all`; pointing at an existing
    // regular file means that fails, which must surface as
    // `CacheError::Store` (the only variant reserved for store I/O issues).
    let tmp = tempfile::NamedTempFile::new()?;
    let err = CacheEngine::open(tmp.path(), Vec::new(), 16)
        .await
        .err()
        .ok_or_else(|| anyhow::anyhow!("expected open to fail on a file path"))?;
    anyhow::ensure!(
        matches!(err, CacheError::Store(_)),
        "expected Store variant, got: {err:?}"
    );
    Ok(())
}

#[tokio::test]
async fn origin_range_request_len_and_empty() {
    let r = OriginRangeRequest {
        fetch_start: 16,
        fetch_end: 48,
    };
    assert_eq!(r.len(), 32);
    assert!(!r.is_empty());
    let z = OriginRangeRequest {
        fetch_start: 10,
        fetch_end: 10,
    };
    assert!(z.is_empty());
    assert_eq!(z.len(), 0);
}

/// An origin that serves the blob's `.meta` header, a fixed outboard behind
/// it whatever span is asked, and the blob's bytes at every other key.
#[derive(Debug)]
struct RangeServingOrigin {
    meta: decdn_cache::test_util::MetaObject,
    outboard: bytes::Bytes,
    data: bytes::Bytes,
}

impl Origin for RangeServingOrigin {
    fn kind(&self) -> OriginKind {
        OriginKind::Http
    }

    fn read_prefix(
        &self,
        key: &str,
        max: u64,
    ) -> Pin<Box<dyn Future<Output = Result<Option<bytes::Bytes>, OriginPullError>> + Send + '_>>
    {
        let header = (key == self.meta.key).then(|| {
            decdn_cache::test_util::object_prefix(&self.meta.cut(self.meta.header_len), max)
        });
        Box::pin(async move { Ok(header) })
    }

    fn read_range(
        &self,
        key: &str,
        req: OriginRangeRequest,
    ) -> Pin<
        Box<
            dyn Future<Output = Result<decdn_cache::OriginRangeFetch, OriginPullError>> + Send + '_,
        >,
    > {
        if key == self.meta.key {
            let data = self.outboard.clone();
            return Box::pin(async move { Ok(decdn_cache::OriginRangeFetch::Ranged { data }) });
        }
        let span = usize::try_from(req.fetch_start)
            .ok()
            .zip(usize::try_from(req.fetch_end).ok())
            .and_then(|(s, e)| self.data.get(s..e))
            .map(bytes::Bytes::copy_from_slice);
        Box::pin(async move {
            Ok(
                span.map_or(decdn_cache::OriginRangeFetch::NotFound, |data| {
                    decdn_cache::OriginRangeFetch::Ranged { data }
                }),
            )
        })
    }
}

#[tokio::test]
async fn range_draw_rejects_a_wrong_length_outboard_and_advances_the_chain() -> anyhow::Result<()> {
    // A wrong-length outboard (an origin that ignores `Range`) can never
    // verify against `H`, and a broken origin 1 must not shadow a healthy
    // origin 2. The draw treats a wrong length as a decline that advances the
    // origin chain.
    use decdn_cache::range_pull::align_range;
    use decdn_cache::test_util::{meta_object, roots};
    let payload: Vec<u8> = (0..200 * 1024u32)
        .map(|i| u8::try_from(i % 251).unwrap_or(0))
        .collect();
    let meta = meta_object(&payload, &["blob"])?;
    let hash = meta.hash;
    let total = u64::try_from(payload.len())?;
    let aligned = align_range(0, 0, total)?;
    let data = bytes::Bytes::from(payload);
    let correct = meta.outboard.clone();
    anyhow::ensure!(correct.len() > 8, "test premise: non-trivial outboard");
    let short = correct.slice(..correct.len() - 7);
    let origin = |outboard: &bytes::Bytes| {
        Arc::new(RangeServingOrigin {
            meta: meta.clone(),
            outboard: outboard.clone(),
            data: data.clone(),
        }) as Arc<dyn Origin>
    };
    let any = decdn_cache::ANY_NAMESPACE;

    // Chain: broken origin first, healthy origin second → the healthy one serves.
    let tmp = tempfile::tempdir()?;
    let engine =
        CacheEngine::open(tmp.path(), roots([origin(&short), origin(&correct)]), 16).await?;
    let mut wire = engine.origin_range_wire(hash, any, &aligned).await?;
    let mut drawn = 0usize;
    while let Some(chunk) = wire.next_chunk().await {
        drawn += chunk?.len();
    }
    anyhow::ensure!(drawn > 0, "the healthy origin's draw streams the wire");

    // Only the broken origin configured → a hard verify fault, never a wire.
    let tmp2 = tempfile::tempdir()?;
    let engine2 = CacheEngine::open(tmp2.path(), roots([origin(&short)]), 16).await?;
    let err = err_of(engine2.origin_range_wire(hash, any, &aligned).await)?;
    anyhow::ensure!(
        matches!(err, CacheError::VerifyFailed { expected } if expected == hash),
        "a wrong-length outboard must fail the draw, got {err:?}"
    );
    Ok(())
}

/// An engine with no origins whose store holds `payload` whole.
async fn engine_holding(payload: &[u8]) -> anyhow::Result<(CacheEngine, Hash, tempfile::TempDir)> {
    let tmp = tempfile::tempdir()?;
    let engine = CacheEngine::open(tmp.path(), Vec::new(), 16).await?;
    let hash = engine.insert_blob(payload.to_vec()).await?;
    Ok((engine, hash, tmp))
}

/// `export_bao_range` (#915, ADR 038 §Serve side) must emit the header-less bao
/// interleaved encoding that verifies against the content root. Round-trip: hold
/// a multi-group blob, export an interior range as bao, then reconstruct the
/// combined encoding (prepend the 8-byte size header) and import it into a
/// fresh store — `import_bao_bytes` verifies every group against the root, so a
/// clean import proves the export is honest bao for `hash`, and the decoded
/// content equals the original aligned span byte-for-byte.
#[tokio::test]
async fn export_bao_range_round_trips_and_verifies_against_root() -> anyhow::Result<()> {
    use bytes::Bytes;
    use decdn_cache::range_pull::align_range;
    use iroh_blobs::store::mem::MemStore;

    // Several 16 KiB groups, with a partial final group (not a group
    // multiple) to exercise the right edge.
    let payload = make_blob(200 * 1024 + 1234, 0x1234_5678);
    let (engine, hash, _tmp) = engine_holding(&payload).await?;

    let blob_size = u64::try_from(payload.len())?;
    let offset = 64 * 1024u64;
    let len = 32 * 1024u64;
    let wire = engine
        .export_bao_range(hash, offset, len, blob_size)
        .await?;
    anyhow::ensure!(!wire.is_empty(), "bao export must be non-empty");

    let aligned = align_range(offset, len, blob_size)?;
    let mut combined = blob_size.to_le_bytes().to_vec();
    combined.extend_from_slice(&wire);
    let store = MemStore::new();
    store
        .blobs()
        .import_bao_bytes(hash, aligned.chunk_ranges().clone(), Bytes::from(combined))
        .await?;

    let got = store
        .blobs()
        .export_ranges(hash, aligned.fetch_start()..aligned.fetch_end())
        .concatenate()
        .await?;
    let start = usize::try_from(aligned.fetch_start())?;
    let end = usize::try_from(aligned.fetch_end())?;
    let want = payload
        .get(start..end)
        .ok_or_else(|| anyhow::anyhow!("aligned span out of bounds"))?;
    anyhow::ensure!(got == want, "exported bao decodes to the wrong bytes");
    Ok(())
}

/// A whole-blob `export_bao_range(hash, 0, 0)` must cover the entire blob and
/// verify. This is the buffered drain of `export_bao_range_stream`, not the serve
/// path itself (the node streams — #1132); it covers the shared wire format both
/// forms produce (ADR 038 AC#3), and the whole-blob offset-0 byte-identity of
/// AC#7.
#[tokio::test]
async fn export_bao_range_whole_blob_offset_zero() -> anyhow::Result<()> {
    use bytes::Bytes;
    use decdn_cache::range_pull::align_range;
    use iroh_blobs::store::mem::MemStore;

    let payload = b"the whole blob, served bao from offset zero with no raw path".to_vec();
    let (engine, hash, _tmp) = engine_holding(&payload).await?;

    let blob_size = u64::try_from(payload.len())?;
    let wire = engine.export_bao_range(hash, 0, 0, blob_size).await?;
    let aligned = align_range(0, 0, blob_size)?;
    let mut combined = blob_size.to_le_bytes().to_vec();
    combined.extend_from_slice(&wire);
    let store = MemStore::new();
    store
        .blobs()
        .import_bao_bytes(hash, aligned.chunk_ranges().clone(), Bytes::from(combined))
        .await?;
    let got = store.blobs().get_bytes(hash).await?;
    anyhow::ensure!(
        got.as_ref() == payload.as_slice(),
        "whole-blob bao decodes to original"
    );
    Ok(())
}

/// A 0-byte blob served whole (`export_bao_range(hash, 0, 0, 0)`) must emit an
/// empty header-less wire form, and re-importing it round-trips to empty bytes
/// under the same content hash (#1054). The empty root is `Hash::new(&[])`.
#[tokio::test]
async fn export_bao_range_empty_blob_round_trips() -> anyhow::Result<()> {
    use bytes::Bytes;
    use decdn_cache::range_pull::align_range;
    use iroh_blobs::store::mem::MemStore;

    let (engine, hash, _tmp) = engine_holding(&[]).await?;
    anyhow::ensure!(hash == Hash::new([]), "the empty blob's root");

    let wire = engine.export_bao_range(hash, 0, 0, 0).await?;
    anyhow::ensure!(wire.is_empty(), "0-byte blob has an empty bao wire form");

    let aligned = align_range(0, 0, 0)?;
    // The combined encoding is the 8-byte LE size header (0) plus the (empty) wire.
    let mut combined = 0u64.to_le_bytes().to_vec();
    combined.extend_from_slice(&wire);
    let store = MemStore::new();
    store
        .blobs()
        .import_bao_bytes(hash, aligned.chunk_ranges().clone(), Bytes::from(combined))
        .await?;
    let got = store.blobs().get_bytes(hash).await?;
    anyhow::ensure!(got.as_ref().is_empty(), "empty blob decodes to empty bytes");
    Ok(())
}

/// `export_bao_range` on a 0-byte blob must honor a logical eviction (#279):
/// after `evict`, the empty early-return must surface a `Store` error rather
/// than keep serving an empty body (#1054 review). The empty blob is trivially
/// "present" in the store, so — unlike a non-empty blob, which can be genuinely
/// absent — eviction (not absence) is the only state that stops the empty serve,
/// and only the `has()` check (which honors the logical-eviction set) enforces
/// it here.
#[tokio::test]
async fn export_bao_range_empty_blob_evicted_errors() -> anyhow::Result<()> {
    let tmp = tempfile::tempdir()?;
    let engine = CacheEngine::open(tmp.path(), Vec::new(), 16).await?;
    let hash = Hash::new([]);
    // The empty blob is trivially present; a whole serve succeeds.
    anyhow::ensure!(engine.has(hash).await?, "empty blob is trivially present");
    anyhow::ensure!(
        engine.export_bao_range(hash, 0, 0, 0).await?.is_empty(),
        "present empty blob serves empty"
    );

    // After eviction the node must stop serving it — including the empty body.
    engine.evict(hash).await?;
    anyhow::ensure!(!engine.has(hash).await?, "evicted blob reads as absent");
    let err = engine
        .export_bao_range(hash, 0, 0, 0)
        .await
        .err()
        .ok_or_else(|| anyhow::anyhow!("expected an error for an evicted empty blob"))?;
    anyhow::ensure!(
        matches!(err, CacheError::Store(_)),
        "evicted empty blob must surface a Store error, got {err:?}"
    );
    Ok(())
}

/// The streaming export (#1132) and the buffered one must produce the SAME wire
/// bytes — the buffered form is a drain of the stream, and the ADR 038
/// round-trip tests above exercise only the buffered form. This is what keeps
/// those tests meaningful proof for the path the node actually serves from.
///
/// It also asserts the stream really is chunked: a multi-group blob must arrive
/// as MANY items, not one. A regression that collected internally and yielded a
/// single item would pass a bytes-equality check alone while reintroducing a
/// whole-blob allocation.
#[tokio::test]
async fn export_bao_range_stream_matches_the_buffered_form_and_is_chunked() -> anyhow::Result<()> {
    use futures_util::StreamExt;

    // Several 16 KiB groups with a partial final group, matching the round-trip
    // test above.
    let payload = make_blob(200 * 1024 + 1234, 0x1234_5678);
    let (engine, hash, _tmp) = engine_holding(&payload).await?;

    let blob_size = u64::try_from(payload.len())?;
    // Both a whole-blob serve and an interior range: the offset-0 case is what
    // every client fetch takes, the interior case is the resume path.
    for (offset, len) in [(0u64, 0u64), (64 * 1024, 32 * 1024)] {
        let buffered = engine
            .export_bao_range(hash, offset, len, blob_size)
            .await?;

        let mut stream = engine
            .export_bao_range_stream(hash, offset, len, blob_size)
            .await?;
        let mut streamed = Vec::new();
        let mut items = 0usize;
        let mut largest = 0usize;
        while let Some(item) = stream.next().await {
            let bytes = item?;
            anyhow::ensure!(
                !bytes.is_empty(),
                "export stream must never yield an empty item at ({offset}, {len})"
            );
            largest = largest.max(bytes.len());
            items += 1;
            streamed.extend_from_slice(&bytes);
        }

        anyhow::ensure!(
            streamed == buffered.as_ref(),
            "streamed export differs from the buffered export at ({offset}, {len})"
        );
        anyhow::ensure!(
            items > 1,
            "export stream collapsed to {items} item(s) at ({offset}, {len}) — it must yield \
             per-bao-item so the serve path holds O(chunk group), not O(blob)"
        );
        // A leaf is one 16 KiB chunk group; nothing may exceed that.
        anyhow::ensure!(
            largest <= 16 * 1024,
            "export stream yielded a {largest}-byte item at ({offset}, {len}); items must stay \
             bounded by one chunk group"
        );
    }
    Ok(())
}

/// The 0-byte blob (#1054) must yield NO items, not one empty item: `ChunkData`
/// cannot carry an empty payload (#1088), so a zero-length item would be
/// unsendable and the serve path must go straight to `StreamEnd`.
#[tokio::test]
async fn export_bao_range_stream_empty_blob_yields_no_items() -> anyhow::Result<()> {
    use futures_util::StreamExt;

    let (engine, hash, _tmp) = engine_holding(&[]).await?;

    let mut stream = engine.export_bao_range_stream(hash, 0, 0, 0).await?;
    let mut items = 0usize;
    while let Some(item) = stream.next().await {
        item?;
        items += 1;
    }
    anyhow::ensure!(items == 0, "empty blob must yield no items, got {items}");
    Ok(())
}
