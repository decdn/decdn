use std::assert_matches;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use bao_tree::{ChunkNum, ChunkRanges};
use bytes::Bytes;
use decdn_bao_range::{
    AlignedRange, CHUNK_GROUP_BYTES, IROH_BLOCK_SIZE, RangedStore, RangedStoreError,
};

use super::{BlobDir, ClientRangedStore, WriteGate, last_group, store_dir_for, whole};
#[cfg(unix)]
use super::{check_store_dir, clear_export_name};
use crate::ProvenSize;
use crate::source::IngestEnd;

const GROUP: u64 = CHUNK_GROUP_BYTES;
const KIB: u64 = 1024;

/// Deterministic `len`-byte blob (xorshift fill), its bao root and full
/// pre-order outboard.
fn synth_blob(len: usize) -> ([u8; 32], Vec<u8>, Bytes) {
    let plaintext = blob(len);
    let ob = bao_tree::io::outboard::PreOrderMemOutboard::create(&plaintext, IROH_BLOCK_SIZE);
    (*ob.root.as_bytes(), plaintext, Bytes::from(ob.data))
}

fn blob(len: usize) -> Vec<u8> {
    let mut v = vec![0u8; len];
    let mut x: u32 = 0x2545_f491;
    for b in &mut v {
        x ^= x << 13;
        x ^= x >> 17;
        x ^= x << 5;
        *b = x.to_le_bytes().first().copied().unwrap_or(0);
    }
    v
}

/// Interleaved bao (combined format: 8-byte header + body) for `aligned`.
fn bao_for(root: [u8; 32], plaintext: &[u8], outboard: Bytes, aligned: &AlignedRange) -> Bytes {
    let s = usize::try_from(aligned.fetch_start()).expect("fits usize");
    let e = usize::try_from(aligned.fetch_end()).expect("fits usize");
    decdn_bao_range::encode_verified_range(root, aligned, &plaintext[s..e], outboard)
        .expect("verifies")
}

fn fresh_store(root: [u8; 32], total: u64) -> ClientRangedStore {
    ClientRangedStore::in_memory(root, total)
}

/// Total bytes a [`ChunkRanges`] covers (`ChunkNum` counts 1 KiB chunks).
fn ranges_byte_len(ranges: &ChunkRanges) -> u64 {
    let boundaries = ranges.boundaries();
    let mut sum = 0u64;
    let mut it = boundaries.iter();
    while let (Some(a), Some(b)) = (it.next(), it.next()) {
        sum += (b.0 - a.0) * 1024;
    }
    sum
}

/// Open `source` for `range`: the size its header signs, and the reader of
/// its wire.
async fn open_leg(
    source: &crate::source::ScriptedSource,
    range: &AlignedRange,
) -> anyhow::Result<(u64, crate::source::ScriptedReader)> {
    use crate::source::BlobSource;
    let (header, reader) = source.open(source.root(), range.clone()).await?;
    Ok((header.total_bytes, reader))
}

// --- helpers ---

#[test]
fn whole_and_last_group_cover_the_blob_end() {
    let group_chunks = GROUP / 1024;
    assert_eq!(whole(0), ChunkRanges::empty());
    assert_eq!(last_group(0), ChunkRanges::empty());
    assert_eq!(whole(500), ChunkRanges::from(ChunkNum(0)..ChunkNum(1)));
    assert_eq!(last_group(500), ChunkRanges::from(ChunkNum(0)..ChunkNum(1)));
    let size = 3 * GROUP + 7;
    assert_eq!(
        last_group(size),
        ChunkRanges::from(ChunkNum(3 * group_chunks)..ChunkNum(3 * group_chunks + 1))
    );
    assert_eq!(
        last_group(4 * GROUP),
        ChunkRanges::from(ChunkNum(3 * group_chunks)..ChunkNum(4 * group_chunks))
    );
}

#[test]
fn the_store_dir_sits_beside_the_destination() {
    assert_eq!(
        store_dir_for(std::path::Path::new("/out/model.bin")).expect("dir"),
        std::path::PathBuf::from("/out/model.bin.decdn")
    );
    assert!(store_dir_for(std::path::Path::new("/")).is_err());
}

// --- queries ---

#[tokio::test]
async fn total_bytes_reports_the_bound_until_a_size_is_proven() {
    let store = fresh_store([1; 32], 10_000);
    assert_eq!(store.total_bytes(), 10_000);
    store.prove_size(ProvenSize::assume_for_tests(15_000));
    assert_eq!(store.total_bytes(), 15_000);
}

#[tokio::test]
async fn admit_prefix_range_is_readable_and_present() -> anyhow::Result<()> {
    let total = 3 * GROUP;
    let (root, plaintext, outboard) = synth_blob(usize::try_from(total)?);
    let store = fresh_store(root, total);

    let aligned = decdn_bao_range::align_range(0, GROUP, total)?;
    store
        .admit(
            aligned.clone(),
            bao_for(root, &plaintext, outboard, &aligned),
        )
        .await?;

    assert_eq!(&store.present_ranges().await?, aligned.chunk_ranges());
    assert_eq!(
        store.read(0, GROUP).await?.as_ref(),
        &plaintext[..usize::try_from(GROUP)?]
    );
    assert_eq!(
        store.missing_ranges(0, 0).await?,
        whole(total) - aligned.chunk_ranges(),
        "everything past the prefix is missing"
    );
    Ok(())
}

#[tokio::test]
async fn read_of_an_absent_span_is_an_error() -> anyhow::Result<()> {
    let total = 3 * GROUP;
    let (root, plaintext, outboard) = synth_blob(usize::try_from(total)?);
    let store = fresh_store(root, total);
    let aligned = decdn_bao_range::align_range(0, GROUP, total)?;
    store
        .admit(
            aligned.clone(),
            bao_for(root, &plaintext, outboard, &aligned),
        )
        .await?;
    assert_matches!(
        store.read(GROUP, GROUP).await,
        Err(RangedStoreError::Backend(_))
    );
    assert!(
        store.read(total, GROUP).await.is_err(),
        "a start past the bound"
    );
    Ok(())
}

#[tokio::test]
async fn admit_corrupt_payload_is_an_error_and_marks_nothing() -> anyhow::Result<()> {
    let total = 2 * GROUP;
    let (root, plaintext, outboard) = synth_blob(usize::try_from(total)?);
    let store = fresh_store(root, total);
    let aligned = decdn_bao_range::align_range(0, 0, total)?;
    let mut bad = bao_for(root, &plaintext, outboard, &aligned).to_vec();
    let last = bad.len() - 1;
    bad[last] ^= 0xFF;
    assert!(store.admit(aligned, Bytes::from(bad)).await.is_err());
    assert!(
        !store.is_complete().await?,
        "a corrupt payload never completes the store"
    );
    assert_eq!(store.proven(), None);
    Ok(())
}

// --- ingest_stream ---

/// An ingest whose end is lowered stops once its verified prefix reaches
/// it: the prefix is present, nothing past it is, and the wire it read is
/// exactly the encoding of the shorter range. An end at or past the range's
/// end drains the range as usual.
#[tokio::test]
async fn ingest_stream_until_stops_at_a_lowered_end() -> anyhow::Result<()> {
    let total = 11 * GROUP + 321;
    let (root, plaintext, outboard) = synth_blob(usize::try_from(total)?);
    let range = decdn_bao_range::align_range(GROUP, 9 * GROUP, total)?;
    let body = bao_for(root, &plaintext, outboard, &range).slice(8..);
    for stop in 2..10 {
        let store = fresh_store(root, total);
        let end = AtomicU64::new(stop * GROUP);
        let (rest, ended) = store
            .ingest_stream_until(&range, body.clone(), None, total, Some(&end))
            .await?;
        let kept = decdn_bao_range::align_range(GROUP, (stop - 1) * GROUP, total)?;
        assert_eq!(ended, IngestEnd::Stopped, "stop at group {stop}");
        assert_eq!(&store.present_ranges().await?, kept.chunk_ranges());
        assert_eq!(
            (body.len() - rest.len()) as u64,
            kept.wire_len(),
            "the wire read up to group {stop} is the shorter range's encoding"
        );
    }

    let store = fresh_store(root, total);
    let end = AtomicU64::new(10 * GROUP);
    let (rest, ended) = store
        .ingest_stream_until(&range, body.clone(), None, total, Some(&end))
        .await?;
    assert_eq!(ended, IngestEnd::Drained);
    assert!(rest.is_empty());
    assert_eq!(&store.present_ranges().await?, range.chunk_ranges());
    Ok(())
}

/// A prefix proves no size; the tail does, and the blob then finalizes.
#[tokio::test]
async fn ingest_stream_lands_present_bytes_and_the_tail_proves_the_size() -> anyhow::Result<()> {
    let total = 3 * GROUP + 123;
    let (root, plaintext, outboard) = synth_blob(usize::try_from(total)?);
    let dir = tempfile::tempdir()?;
    let dest = dir.path().join("out");
    let store = fresh_store(root, total).exporting_to(dest.clone());

    let head = decdn_bao_range::align_range(0, 2 * GROUP, total)?;
    let body = bao_for(root, &plaintext, outboard.clone(), &head).slice(8..);
    store.ingest_stream(&head, body, None, total).await?;
    assert_eq!(store.proven(), None, "a prefix proves no size");
    assert_eq!(&store.present_ranges().await?, head.chunk_ranges());
    assert_matches!(store.finalize().await, Err(RangedStoreError::Incomplete));

    let tail = decdn_bao_range::align_range(2 * GROUP, 0, total)?;
    let body = bao_for(root, &plaintext, outboard, &tail).slice(8..);
    store.ingest_stream(&tail, body, None, total).await?;
    assert_eq!(store.proven(), Some(total), "the tail proves the size");
    store.finalize().await?;
    assert_eq!(std::fs::read(&dest)?, plaintext);
    Ok(())
}

/// A fault after a range's first parents and before its first leaf marks
/// nothing present.
#[tokio::test]
async fn ingest_stream_fault_before_the_first_leaf_marks_nothing_present() -> anyhow::Result<()> {
    let total: u64 = 32 * GROUP;
    let source = crate::source::ScriptedSource::new(blob(usize::try_from(total)?))?
        .with_fault_after(64, || anyhow::anyhow!("scripted reset"));
    let store = fresh_store(source.root(), total);
    let aligned = decdn_bao_range::align_range(4 * GROUP, 4 * GROUP, total)?;
    let (_claim, reader) = open_leg(&source, &aligned).await?;

    let err = store
        .ingest_stream(&aligned, reader, None, total)
        .await
        .err()
        .ok_or_else(|| anyhow::anyhow!("the fault must surface as an error"))?;
    assert!(format!("{err:#}").contains("scripted reset"), "{err:#}");
    assert!(store.present_ranges().await?.is_empty());
    Ok(())
}

/// The tail of a blob of `1 << levels` chunk groups whose last group is zeroed,
/// for a test that needs a large size without its bytes: the root, the size,
/// and the header-less wire of that group, which is `levels` proof nodes and
/// then the group. The proof names a placeholder hash for each subtree the tail
/// does not touch, so only the tail verifies.
fn sparse_tail(levels: u32) -> anyhow::Result<([u8; 32], u64, Bytes)> {
    use bao_tree::blake3::{Hasher, hazmat};
    let total = GROUP << levels;
    let leaf = vec![0u8; usize::try_from(GROUP)?];
    let mut right = hazmat::HasherExt::finalize_non_root(
        hazmat::HasherExt::set_input_offset(&mut Hasher::new(), total - GROUP).update(&leaf),
    );
    let mut root = right;
    let mut path = Vec::new();
    for _ in 0..levels {
        let left = [7u8; 32];
        path.push([left, right].concat());
        root = *hazmat::merge_subtrees_root(&left, &right, hazmat::Mode::Hash).as_bytes();
        right = hazmat::merge_subtrees_non_root(&left, &right, hazmat::Mode::Hash);
    }
    path.reverse();
    let mut wire = path.concat();
    wire.extend_from_slice(&leaf);
    Ok((root, total, Bytes::from(wire)))
}

/// Proof nodes reach the store only with the leaf they prove. A leg that ends
/// between the two leaves no entry behind, and a later leg over the same range
/// still lands it.
#[tokio::test]
async fn a_leg_that_ends_before_its_leaf_stores_nothing() -> anyhow::Result<()> {
    // The last chunk group of a 16 GiB blob.
    let (root, total, wire) = sparse_tail(20)?;
    let range = decdn_bao_range::align_range(total - GROUP, GROUP, total)?;
    let proof_len = 20 * 64;
    let mut corrupt = wire.to_vec();
    if let Some(last) = corrupt.last_mut() {
        *last ^= 0xff;
    }

    for (what, body) in [
        ("after the proof", wire.slice(..proof_len)),
        ("inside the leaf", wire.slice(..proof_len + 1024)),
        ("at a bad leaf", Bytes::from(corrupt)),
    ] {
        let dir = tempfile::tempdir()?;
        let store = ClientRangedStore::on_disk(dir.path(), root, total).await?;
        let ended = store.ingest_stream(&range, body, None, total).await;
        assert!(ended.is_err(), "{what}: the leg did not deliver its range");
        let status = store.store.blobs().status(store.hash).await?;
        assert_matches!(
            status,
            iroh_blobs::api::blobs::BlobStatus::NotFound,
            "{what}: a proof with no leaf must not reach the store"
        );

        store
            .ingest_stream(&range, wire.clone(), None, total)
            .await?;
        assert_eq!(&store.present_ranges().await?, range.chunk_ranges());
        assert_eq!(store.proven(), Some(total));
        store.close().await?;
    }
    Ok(())
}

/// A leg that ends on proof nodes keeps the leaves it verified before them.
#[tokio::test]
async fn a_leg_that_ends_on_proof_nodes_keeps_its_verified_prefix() -> anyhow::Result<()> {
    let total = 8 * GROUP;
    let (root, plaintext, outboard) = synth_blob(usize::try_from(total)?);
    let range = decdn_bao_range::align_range(0, 0, total)?;
    // Six groups and the six nodes over them, then the node over the seventh.
    // The first batch lands four groups, so the last one holds two and that
    // node.
    let cut = usize::try_from(6 * GROUP + 7 * 64)?;
    let body = bao_for(root, &plaintext, outboard, &range)
        .slice(8..)
        .slice(..cut);
    let store = fresh_store(root, total);

    assert!(
        store
            .ingest_stream(&range, body, None, total)
            .await
            .is_err()
    );
    assert_eq!(store.present_byte_ranges(), vec![(0, 6 * GROUP)]);
    let kept = usize::try_from(6 * GROUP)?;
    assert_eq!(store.read(0, 6 * GROUP).await?, plaintext[..kept]);
    Ok(())
}

/// A mid-range fault keeps every verified group before it: the store lands
/// every batch it holds before it returns, and claims nothing past the fault.
#[tokio::test]
async fn ingest_stream_mid_range_fault_keeps_the_verified_prefix() -> anyhow::Result<()> {
    let total: u64 = 8 * 1024 * KIB;
    let data = blob(usize::try_from(total)?);
    let source = crate::source::ScriptedSource::new(data.clone())?
        .with_fault_after(5 * 1024 * 1024, || {
            anyhow::anyhow!("scripted mid-range stall")
        });
    let store = fresh_store(source.root(), total);
    let aligned = decdn_bao_range::align_range(0, 0, total)?;
    let (_claim, reader) = open_leg(&source, &aligned).await?;

    let err = store
        .ingest_stream(&aligned, reader, None, total)
        .await
        .err()
        .ok_or_else(|| anyhow::anyhow!("the fault must surface as an error"))?;
    assert!(
        format!("{err:#}").contains("scripted mid-range stall"),
        "the parked typed fault must survive: {err:#}"
    );
    let present = ranges_byte_len(&store.present_ranges().await?);
    assert!(
        present > ClientRangedStore::INGEST_CHECKPOINT_BYTES,
        "the batch held at the fault is kept: {present}"
    );
    assert!(
        present < total,
        "nothing past the fault is claimed: {present}"
    );
    assert_eq!(
        store.read(0, present).await?.as_ref(),
        &data[..usize::try_from(present)?]
    );
    Ok(())
}

/// A fault lands the batch being written and the batch filling behind it.
/// The gate holds the seventh batch's write, `[4032, 8128)` KiB, while the
/// decode reads on to the fault, so both batches are in hand when it
/// arrives; once the call returns, `present` reaches exactly the last
/// verified leaf.
#[tokio::test(start_paused = true)]
async fn a_fault_lands_the_batch_being_written_and_the_one_filling() -> anyhow::Result<()> {
    let total: u64 = 16 * 1024 * KIB;
    let data = blob(usize::try_from(total)?);
    let source = crate::source::ScriptedSource::new(data.clone())?
        .with_fault_after(11 * 1024 * 1024 + 4321, || {
            anyhow::anyhow!("scripted reset")
        });
    let store = fresh_store(source.root(), total);
    let gate = WriteGate::closed();
    // The ramp's first six batches pass: 64 KiB doubling to 2 MiB.
    gate.permits.add_permits(6);
    store.gate_writes(Arc::clone(&gate));
    let aligned = decdn_bao_range::align_range(0, 0, total)?;
    let (_claim, reader) = open_leg(&source, &aligned).await?;
    let verified = AtomicU64::new(0);
    let on_progress = |received: u64| verified.store(received, Ordering::SeqCst);

    // The scripted reader yields on every read, so the clock moves only once
    // the ingest idles: on the held write.
    let watch = async {
        for _ in 0..3600 {
            tokio::time::sleep(Duration::from_secs(1)).await;
            if verified.load(Ordering::SeqCst) > 10 * 1024 * KIB {
                let held = store.present_byte_ranges();
                gate.permits.add_permits(64);
                return Ok(held);
            }
        }
        // Let the ingest end, so the join reports this.
        gate.permits.add_permits(64);
        anyhow::bail!(
            "the decode stopped at {} behind the held write",
            verified.load(Ordering::SeqCst)
        )
    };
    let (ingested, held) = tokio::join!(
        store.ingest_stream(&aligned, reader, Some(&on_progress), total),
        watch
    );
    assert_eq!(
        held?,
        vec![(0, 4032 * KIB)],
        "the fault arrives while the seventh batch is written"
    );
    let err = ingested
        .err()
        .ok_or_else(|| anyhow::anyhow!("the fault must surface as an error"))?;
    assert!(format!("{err:#}").contains("scripted reset"), "{err:#}");
    let verified = verified.load(Ordering::SeqCst);
    assert_eq!(
        store.present_byte_ranges(),
        vec![(0, verified)],
        "every verified byte is present, and nothing past them"
    );
    assert_eq!(
        store.read(0, verified).await?.as_ref(),
        &data[..usize::try_from(verified)?]
    );
    Ok(())
}

/// The decode reads on while a batch is written: with the first batch's
/// write held, it fills the second batch, and waits only when that one is
/// handed off. Nothing joins `present` until the write lands.
#[tokio::test(start_paused = true)]
async fn the_decode_reads_on_while_a_batch_is_written() -> anyhow::Result<()> {
    let total = 1024 * KIB;
    let (root, plaintext, outboard) = synth_blob(usize::try_from(total)?);
    let store = fresh_store(root, total);
    let gate = WriteGate::closed();
    store.gate_writes(Arc::clone(&gate));
    let range = decdn_bao_range::align_range(0, 0, total)?;
    let body = bao_for(root, &plaintext, outboard, &range).slice(8..);
    let verified = AtomicU64::new(0);
    let on_progress = |received: u64| verified.store(received, Ordering::SeqCst);
    let mut ingest = std::pin::pin!(store.ingest_stream(&range, body, Some(&on_progress), total));

    // An in-memory body never waits, so the clock moves only once the ingest
    // waits on the held write.
    assert!(
        tokio::time::timeout(Duration::from_secs(1), &mut ingest)
            .await
            .is_err(),
        "the ingest waits on the held write"
    );
    let first = ClientRangedStore::INGEST_FIRST_CHECKPOINT_BYTES;
    let second_end = first + ClientRangedStore::next_checkpoint_bytes(first);
    assert!(
        verified.load(Ordering::SeqCst) >= second_end,
        "the decode filled the second batch beside the first one's write: {}",
        verified.load(Ordering::SeqCst)
    );
    assert!(
        store.present_byte_ranges().is_empty(),
        "a held write marks nothing present"
    );
    gate.permits.add_permits(64);
    ingest.await?;
    assert_eq!(store.present_byte_ranges(), vec![(0, total)]);
    Ok(())
}

/// A store write that fails on a sound stream is the ingest's error, judged
/// as this side's fault, and its batch stays missing.
#[tokio::test]
async fn a_failed_write_ends_the_ingest() -> anyhow::Result<()> {
    let total = 1024 * KIB;
    let (root, plaintext, outboard) = synth_blob(usize::try_from(total)?);
    let store = fresh_store(root, total);
    let gate = WriteGate::closed();
    gate.fail.store(true, Ordering::SeqCst);
    gate.permits.add_permits(64);
    store.gate_writes(gate);
    let range = decdn_bao_range::align_range(0, 0, total)?;
    let body = bao_for(root, &plaintext, outboard, &range).slice(8..);
    let err = store
        .ingest_stream(&range, body, None, total)
        .await
        .err()
        .ok_or_else(|| anyhow::anyhow!("the failed write must surface"))?;
    assert!(
        format!("{err:#}").contains("fails the store write"),
        "{err:#}"
    );
    assert_local_fault(&err);
    assert!(store.present_byte_ranges().is_empty());
    Ok(())
}

/// Assert `err` judges as this side's fault, which ends the command and
/// blames no source.
pub(crate) fn assert_local_fault(err: &anyhow::Error) {
    assert_local_fault_of(err, crate::fault::FatalScope::Command);
}

/// Assert `err` judges as this side's fault of `scope`, which blames no
/// source.
fn assert_local_fault_of(err: &anyhow::Error, scope: crate::fault::FatalScope) {
    use crate::fault::{Cause, Fault};
    let judged = crate::fault::verdict(err);
    assert_eq!(
        (judged.fault, judged.cause),
        (Fault::Fatal(scope), Cause::OurFault),
        "{err:#}"
    );
}

/// A directory made read-only until the guard drops, which restores it.
#[cfg(unix)]
pub(crate) struct ReadOnlyDir(std::path::PathBuf);

#[cfg(unix)]
impl ReadOnlyDir {
    /// Make `dir` read-only. `None` when this process still writes into it,
    /// as root does: a test of a refused write has nothing to test then. Any
    /// other process must see the write refused.
    pub(crate) fn new(dir: &std::path::Path) -> anyhow::Result<Option<Self>> {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o555))?;
        let guard = Self(dir.to_path_buf());
        let probe = dir.join(".write-probe");
        if std::fs::write(&probe, b"").is_ok() {
            std::fs::remove_file(&probe)?;
            return Ok(None);
        }
        Ok(Some(guard))
    }
}

#[cfg(unix)]
impl Drop for ReadOnlyDir {
    fn drop(&mut self) {
        use std::os::unix::fs::PermissionsExt;
        let restored = std::fs::set_permissions(&self.0, std::fs::Permissions::from_mode(0o755));
        debug_assert!(restored.is_ok(), "{restored:?}");
    }
}

/// Whether `err`'s chain holds a `PermissionDenied` I/O error.
#[cfg(unix)]
fn denies_permission(err: &anyhow::Error) -> bool {
    err.chain()
        .filter_map(|cause| cause.downcast_ref::<io::Error>())
        .any(|e| e.kind() == io::ErrorKind::PermissionDenied)
}

/// A store whose data directory refuses writes fails the ingest with the
/// `PermissionDenied` I/O error still in its chain, and the fault judges as
/// this side's.
#[cfg(unix)]
#[tokio::test]
async fn a_read_only_store_dir_fails_the_ingest_as_a_local_disk_fault() -> anyhow::Result<()> {
    let total = 1024 * KIB;
    let (root, plaintext, outboard) = synth_blob(usize::try_from(total)?);
    let tmp = tempfile::tempdir()?;
    let store = ClientRangedStore::on_disk(tmp.path(), root, total).await?;
    let data = tmp.path().join("data");
    std::fs::create_dir_all(&data)?;
    let Some(read_only) = ReadOnlyDir::new(&data)? else {
        return store.close().await;
    };
    let range = decdn_bao_range::align_range(0, 0, total)?;
    let body = bao_for(root, &plaintext, outboard, &range).slice(8..);
    let ingested = store.ingest_stream(&range, body, None, total).await;
    drop(read_only);
    store.close().await?;
    let err = ingested
        .err()
        .ok_or_else(|| anyhow::anyhow!("the ingest must fail on a read-only store dir"))?;
    assert!(
        denies_permission(&err),
        "the chain keeps the store's I/O error: {err:#}"
    );
    assert_local_fault(&err);
    Ok(())
}

/// An export into a directory that refuses writes fails `finalize` with the
/// `PermissionDenied` I/O error under its backend error, judged as this
/// side's fault that ends only this blob's fetch: the empty blob, which the
/// call writes itself, and a blob the store exports.
#[cfg(unix)]
#[tokio::test]
async fn a_read_only_export_dir_fails_finalize_as_a_local_disk_fault() -> anyhow::Result<()> {
    let tmp = tempfile::tempdir()?;
    let out = tmp.path().join("out");
    std::fs::create_dir(&out)?;

    let empty = fresh_store(decdn_protocol::EMPTY_ROOT, 0).exporting_to(out.join("empty"));
    let total = 1024 * KIB;
    let (root, plaintext, _) = synth_blob(usize::try_from(total)?);
    let whole = fresh_store(root, total).exporting_to(out.join("whole"));
    whole.admit_prefix(&plaintext, total).await?;

    let Some(read_only) = ReadOnlyDir::new(&out)? else {
        return Ok(());
    };
    let finalized = [empty.finalize().await, whole.finalize().await];
    drop(read_only);
    for finalized in finalized {
        let err = finalized
            .err()
            .ok_or_else(|| anyhow::anyhow!("finalize must fail on a read-only export dir"))?;
        assert_matches!(err, RangedStoreError::Backend(_));
        let err = anyhow::Error::from(err);
        assert!(
            denies_permission(&err),
            "the backend error keeps its I/O source: {err:#}"
        );
        assert_local_fault_of(&err, crate::fault::FatalScope::Item);
    }
    Ok(())
}

/// Only what an export would write through goes before it: a link, a file with
/// another name, and an earlier export that the store reads. Any other file
/// stays for the export to replace, and a directory for it to fail on.
#[cfg(unix)]
#[tokio::test]
async fn an_export_clears_only_what_it_would_write_through() -> anyhow::Result<()> {
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("dest");
    let other = tmp.path().join("other");
    std::fs::write(&other, b"mine")?;

    clear_export_name(&path, false).await?;
    std::fs::write(&path, b"old")?;
    clear_export_name(&path, false).await?;
    anyhow::ensure!(path.exists(), "a file with one name stays");
    clear_export_name(&path, true).await?;
    anyhow::ensure!(!path.exists(), "an earlier export goes");

    std::fs::hard_link(&other, &path)?;
    clear_export_name(&path, false).await?;
    anyhow::ensure!(!path.exists(), "a file with another name goes");
    for target in [other.as_path(), tmp.path()] {
        std::os::unix::fs::symlink(target, &path)?;
        clear_export_name(&path, false).await?;
        anyhow::ensure!(path.symlink_metadata().is_err(), "a link goes");
    }
    anyhow::ensure!(std::fs::read(&other)? == b"mine");

    std::fs::create_dir(&path)?;
    clear_export_name(&path, true).await?;
    anyhow::ensure!(path.is_dir(), "a directory stays");
    Ok(())
}

/// The check a download runs before it pays looks at the store beside its
/// destination: a link there is refused, and an ordinary store or none is not.
#[cfg(unix)]
#[tokio::test]
async fn the_check_before_a_download_refuses_a_linked_store() -> anyhow::Result<()> {
    let tmp = tempfile::tempdir()?;
    let dest = tmp.path().join("model.bin");
    check_store_dir(&dest).await?;
    let store = store_dir_for(&dest)?;
    BlobDir::open(&store).await?.shutdown().await?;
    check_store_dir(&dest).await?;

    std::fs::remove_dir_all(&store)?;
    std::os::unix::fs::symlink(tmp.path(), &store)?;
    let err = check_store_dir(&dest)
        .await
        .err()
        .ok_or_else(|| anyhow::anyhow!("a linked store must be refused"))?;
    assert_local_fault(&err);
    anyhow::ensure!(
        err.to_string()
            .contains(&format!("{} is a link", store.display())),
        "{err}"
    );
    Ok(())
}

/// A link at the destination that cannot be removed stops the export, so a blob
/// that is written in place does not go through it.
#[cfg(unix)]
#[tokio::test]
async fn a_link_that_cannot_be_removed_stops_the_export() -> anyhow::Result<()> {
    for len in [0, 1000] {
        let tmp = tempfile::tempdir()?;
        let out = tmp.path().join("out");
        std::fs::create_dir(&out)?;
        let victim = tmp.path().join("victim");
        std::fs::write(&victim, b"mine")?;
        let dest = out.join("dest");
        std::os::unix::fs::symlink(&victim, &dest)?;
        let (root, plaintext, _) = synth_blob(len);
        let total = u64::try_from(len)?;
        let blob = fresh_store(root, total).exporting_to(dest.clone());
        if len > 0 {
            blob.admit_prefix(&plaintext, total).await?;
        }

        let Some(read_only) = ReadOnlyDir::new(&out)? else {
            return Ok(());
        };
        let finalized = blob.finalize().await;
        drop(read_only);
        let err = finalized
            .err()
            .ok_or_else(|| anyhow::anyhow!("{len} bytes: the export must fail"))?;
        let err = anyhow::Error::from(err);
        anyhow::ensure!(denies_permission(&err), "{len} bytes: {err:#}");
        assert_local_fault_of(&err, crate::fault::FatalScope::Item);
        anyhow::ensure!(
            format!("{err:#}").contains(&dest.display().to_string()),
            "the error names the link: {err:#}"
        );
        anyhow::ensure!(std::fs::read(&victim)? == b"mine", "{len} bytes");
    }
    Ok(())
}

/// A file at the destination stays until the blob is complete.
#[tokio::test]
async fn an_incomplete_blob_leaves_the_file_at_its_destination() -> anyhow::Result<()> {
    let tmp = tempfile::tempdir()?;
    let dest = tmp.path().join("dest");
    std::fs::write(&dest, b"old")?;
    let total = 1024 * KIB;
    let (root, plaintext, _) = synth_blob(usize::try_from(total)?);
    let blob = fresh_store(root, total).exporting_to(dest.clone());
    blob.admit_prefix(&plaintext, 64 * KIB).await?;
    assert_matches!(blob.finalize().await, Err(RangedStoreError::Incomplete));
    anyhow::ensure!(std::fs::read(&dest)? == b"old");
    Ok(())
}

/// An export replaces what sits at its destination and never writes through
/// it: the file a link names keeps its content, also when the link dangles, and
/// so does the other name of a hard link. The sizes take the three ways a blob
/// is written: empty, from the store's database, and from its own file.
#[cfg(unix)]
#[tokio::test]
async fn an_export_replaces_a_link_at_its_destination() -> anyhow::Result<()> {
    for len in [0, 1000, 1024 * 1024] {
        let tmp = tempfile::tempdir()?;
        let store = BlobDir::open(&tmp.path().join("store")).await?;
        let (root, plaintext, _) = synth_blob(len);
        let total = u64::try_from(len)?;
        let victim = tmp.path().join("victim");
        std::fs::write(&victim, b"mine")?;
        let missing = tmp.path().join("missing");

        for kind in ["symlink", "dangling", "hard link", "file"] {
            let dest = tmp.path().join(kind);
            match kind {
                "symlink" => std::os::unix::fs::symlink(&victim, &dest)?,
                "dangling" => std::os::unix::fs::symlink(&missing, &dest)?,
                "hard link" => std::fs::hard_link(&victim, &dest)?,
                _ => std::fs::write(&dest, b"old")?,
            }
            let blob = store.blob(root, total, Some(dest.clone())).await?;
            if len > 0 {
                blob.admit_prefix(&plaintext, total).await?;
            }
            blob.finalize().await?;

            let case = format!("{kind}, {len} bytes");
            anyhow::ensure!(
                std::fs::symlink_metadata(&dest)?.is_file(),
                "{case}: a file"
            );
            anyhow::ensure!(std::fs::read(&dest)? == plaintext, "{case}: the blob");
            anyhow::ensure!(std::fs::read(&victim)? == b"mine", "{case}: the other file");
            anyhow::ensure!(!missing.exists(), "{case}: nothing at the link's target");
        }
        store.shutdown().await?;
    }
    Ok(())
}

/// A store directory opens only when it is the download's own: a link at the
/// directory, at a directory or the database in it, or at a data file is
/// refused, and what the link names keeps every file.
#[cfg(unix)]
#[tokio::test]
async fn a_store_with_a_link_in_it_does_not_open() -> anyhow::Result<()> {
    use std::os::unix::fs::symlink;

    let entry = |file: &str| format!("data/{}.{file}", "ab".repeat(32));
    let files = ["data", "obao4", "sizes4", "bitfield"].map(entry);
    let store_paths = ["", "data", "temp", "blobs.db"].into_iter();
    for link in store_paths.chain(files.iter().map(String::as_str)) {
        let tmp = tempfile::tempdir()?;
        let other = tmp.path().join("other");
        std::fs::create_dir(&other)?;
        std::fs::write(other.join("mine"), b"mine")?;
        let to_file = matches!(link, "blobs.db") || link.starts_with("data/");
        let victim = if to_file {
            other.join("mine")
        } else {
            other.clone()
        };

        let store = tmp.path().join("store");
        let at = if link.is_empty() {
            store.clone()
        } else {
            store.join(link)
        };
        std::fs::create_dir_all(at.parent().expect("a parent"))?;
        symlink(&victim, &at)?;

        let err = match BlobDir::open(&store).await {
            Ok(dir) => {
                dir.shutdown().await?;
                anyhow::bail!("a link at store/{link} must be refused");
            }
            Err(err) => err,
        };
        anyhow::ensure!(
            format!("{err:#}").contains(&format!("{} is a link", at.display())),
            "store/{link}: {err:#}"
        );
        assert_local_fault(&err);
        let kept: Vec<_> = std::fs::read_dir(&other)?
            .map(|e| e.map(|e| e.file_name()))
            .collect::<Result<_, _>>()?;
        anyhow::ensure!(kept == ["mine"], "store/{link}: {kept:?}");
        anyhow::ensure!(
            std::fs::read(other.join("mine"))? == b"mine",
            "store/{link}"
        );
    }
    Ok(())
}

/// A store directory whose parent refuses writes fails the open with the
/// `PermissionDenied` I/O error in its chain, judged as this side's fault.
#[cfg(unix)]
#[tokio::test]
async fn a_store_dir_under_a_read_only_parent_fails_the_open() -> anyhow::Result<()> {
    let tmp = tempfile::tempdir()?;
    let parent = tmp.path().join("parent");
    std::fs::create_dir(&parent)?;
    let Some(read_only) = ReadOnlyDir::new(&parent)? else {
        return Ok(());
    };
    let opened = BlobDir::open(&parent.join("store")).await;
    drop(read_only);
    let err = match opened {
        Ok(dir) => {
            dir.shutdown().await?;
            anyhow::bail!("the open must fail under a read-only parent");
        }
        Err(err) => err,
    };
    assert!(denies_permission(&err), "{err:#}");
    assert_local_fault(&err);
    Ok(())
}

/// An import of more items than the store's channel holds, into a data
/// directory that refuses writes, fails with the store's own I/O error: the
/// store stops reading once its first write fails, and its answer, not the
/// closed channel, is the error.
#[cfg(unix)]
#[tokio::test]
async fn an_import_past_the_channel_fails_with_the_stores_error() -> anyhow::Result<()> {
    use bao_tree::io::fsm::{ResponseDecoder, ResponseDecoderNext};
    let total = 1024 * KIB;
    let (root, plaintext, outboard) = synth_blob(usize::try_from(total)?);
    let range = decdn_bao_range::align_range(0, 0, total)?;
    let body = bao_for(root, &plaintext, outboard, &range).slice(8..);
    let mut items = Vec::new();
    let mut decoder = ResponseDecoder::new(
        root.into(),
        range.chunk_ranges().clone(),
        bao_tree::BaoTree::new(total, IROH_BLOCK_SIZE),
        body,
    );
    while let ResponseDecoderNext::More((rest, item)) = decoder.next().await {
        items.push(item?);
        decoder = rest;
    }
    assert!(items.len() > 2 * super::IMPORT_CAP, "{} items", items.len());

    let tmp = tempfile::tempdir()?;
    let store = ClientRangedStore::on_disk(tmp.path(), root, total).await?;
    let data = tmp.path().join("data");
    std::fs::create_dir_all(&data)?;
    let Some(read_only) = ReadOnlyDir::new(&data)? else {
        return store.close().await;
    };
    let imported = store
        .import(
            std::num::NonZeroU64::new(total).ok_or_else(|| anyhow::anyhow!("zero"))?,
            items,
        )
        .await;
    drop(read_only);
    store.close().await?;
    let err = imported
        .err()
        .ok_or_else(|| anyhow::anyhow!("the import must fail on a read-only store dir"))?;
    assert!(
        denies_permission(&err),
        "the store's own error, not the closed channel: {err:#}"
    );
    Ok(())
}

/// A wire that, `fault_at` bytes in, fails the gate's held write and parks
/// a fault, then yields once before it fails the read: the failed write and
/// the fault are ready to the ingest at once.
struct FaultBesideFailedWrite {
    body: Bytes,
    fault_at: usize,
    gate: Arc<WriteGate>,
    yielded: bool,
    fault: Option<anyhow::Error>,
}

impl FaultBesideFailedWrite {
    async fn take(&mut self, len: usize) -> io::Result<Bytes> {
        if self.fault_at < len {
            if !self.yielded {
                self.yielded = true;
                self.gate.fail.store(true, Ordering::SeqCst);
                self.gate.permits.add_permits(1);
                tokio::task::yield_now().await;
            }
            self.fault = Some(anyhow::anyhow!("scripted reset beside a failed write"));
            return Err(io::Error::other("reset"));
        }
        self.fault_at -= len;
        let head = self.body.split_to(len.min(self.body.len()));
        Ok(head)
    }
}

impl iroh_io::AsyncStreamReader for FaultBesideFailedWrite {
    async fn read_bytes(&mut self, len: usize) -> io::Result<Bytes> {
        self.take(len).await
    }

    async fn read<const L: usize>(&mut self) -> io::Result<[u8; L]> {
        let bytes = self.take(L).await?;
        <[u8; L]>::try_from(bytes.as_ref()).map_err(|_| io::ErrorKind::UnexpectedEof.into())
    }
}

impl crate::sink::StashedFault for FaultBesideFailedWrite {
    fn take_fault(&mut self) -> Option<anyhow::Error> {
        self.fault.take()
    }
}

/// A fault that arrives with a failed store write outranks it: the peer's
/// fault decides retry and blame. The ingest picks between the two at
/// random, so the test runs the race many times.
#[tokio::test]
async fn a_fault_outranks_a_write_that_fails_with_it() -> anyhow::Result<()> {
    let total = 1024 * KIB;
    let (root, plaintext, outboard) = synth_blob(usize::try_from(total)?);
    let range = decdn_bao_range::align_range(0, 0, total)?;
    let body = bao_for(root, &plaintext, outboard, &range).slice(8..);
    for round in 0..32 {
        let store = fresh_store(root, total);
        let gate = WriteGate::closed();
        store.gate_writes(Arc::clone(&gate));
        // Inside the second batch, while the first one's write is held.
        let reader = FaultBesideFailedWrite {
            body: body.clone(),
            fault_at: usize::try_from(150 * KIB)?,
            gate,
            yielded: false,
            fault: None,
        };
        let err = store
            .ingest_stream(&range, reader, None, total)
            .await
            .err()
            .ok_or_else(|| anyhow::anyhow!("the fault must surface"))?;
        assert!(
            format!("{err:#}").contains("scripted reset beside a failed write"),
            "round {round}: {err:#}"
        );
        assert!(
            err.downcast_ref::<decdn_bao_range::StoreFault>().is_none(),
            "round {round}: the peer's fault carries no store-fault mark: {err:#}"
        );
        assert_ne!(
            crate::fault::verdict(&err).cause,
            crate::fault::Cause::OurFault,
            "round {round}: {err:#}"
        );
        assert!(store.present_byte_ranges().is_empty(), "round {round}");
    }
    Ok(())
}

/// Two disjoint ranges ingested concurrently both land.
#[tokio::test]
async fn concurrent_ingest_lands_both_ranges() -> anyhow::Result<()> {
    let total = 8 * 1024 * KIB;
    let (root, data, outboard) = synth_blob(usize::try_from(total)?);
    let store = fresh_store(root, total);
    let lo = decdn_bao_range::align_range(0, 4 * 1024 * KIB, total)?;
    let hi = decdn_bao_range::align_range(4 * 1024 * KIB, 4 * 1024 * KIB, total)?;
    let lo_body = bao_for(root, &data, outboard.clone(), &lo).slice(8..);
    let hi_body = bao_for(root, &data, outboard, &hi).slice(8..);
    let (a, b) = tokio::join!(
        store.ingest_stream(&lo, lo_body, None, total),
        store.ingest_stream(&hi, hi_body, None, total)
    );
    a?;
    b?;
    assert_eq!(
        store.present_ranges().await?,
        lo.chunk_ranges().clone() | hi.chunk_ranges().clone()
    );
    assert_eq!(store.proven(), Some(total), "the high half holds the tail");
    assert!(store.is_complete().await?);
    Ok(())
}

/// The batch ramp: a stalled ingest has made present exactly the whole
/// batches it received.
#[tokio::test]
async fn ingest_stream_marks_present_in_whole_batches() -> anyhow::Result<()> {
    let total: u64 = 8 * 1024 * KIB;
    let stall = 3 * 1024 * KIB;
    let source = crate::source::ScriptedSource::new(blob(usize::try_from(total)?))?
        .stall_after(stall, Duration::from_hours(1));
    let store = fresh_store(source.root(), total);
    let aligned = decdn_bao_range::align_range(0, 0, total)?;
    let (_claim, reader) = open_leg(&source, &aligned).await?;
    let _ = tokio::time::timeout(
        Duration::from_secs(2),
        store.ingest_stream(&aligned, reader, None, total),
    )
    .await;
    assert_eq!(
        ranges_byte_len(&store.present_ranges().await?),
        ClientRangedStore::checkpointed_len(stall)
    );
    Ok(())
}

/// A waiter on `present_grew` wakes when a batch extends `present`.
#[tokio::test]
async fn a_batch_wakes_present_waiters() -> anyhow::Result<()> {
    let total = 256 * KIB;
    let (root, data, outboard) = synth_blob(usize::try_from(total)?);
    let store = fresh_store(root, total);
    let aligned = decdn_bao_range::align_range(0, 0, total)?;
    let wire = bao_for(root, &data, outboard, &aligned).slice(8..);

    let grew = store.present_grew().notified();
    tokio::pin!(grew);
    grew.as_mut().enable();
    store.ingest_stream(&aligned, wire, None, total).await?;
    tokio::time::timeout(Duration::from_secs(1), grew)
        .await
        .map_err(|_| anyhow::anyhow!("no wakeup when present grew"))?;
    Ok(())
}

// --- sizes ---

/// A hint below the true size: the leg that covers the true tail verifies
/// under its own claim, proves that size, and moves the bound to it.
#[tokio::test]
async fn a_leg_proves_its_claimed_size_and_sets_the_bound() -> anyhow::Result<()> {
    let truth = 1200 * KIB;
    let source = crate::source::ScriptedSource::new(blob(usize::try_from(truth)?))?;
    let store = fresh_store(source.root(), 1000 * KIB);
    let tail = decdn_bao_range::align_range(1000 * KIB, 200 * KIB, truth)?;
    let (claim, reader) = open_leg(&source, &tail).await?;
    assert_eq!(claim, truth);
    store.ingest_stream(&tail, reader, None, claim).await?;

    assert_eq!(store.proven(), Some(truth));
    assert_eq!(store.bound(), truth);
    assert_eq!(&store.present_ranges().await?, tail.chunk_ranges());
    Ok(())
}

/// A hint above the true size: the leg verifies under the node's claim,
/// lands genuine bytes and proves the smaller size.
#[tokio::test]
async fn a_leg_under_a_different_claim_lands_genuine_bytes() -> anyhow::Result<()> {
    let truth = 1024 * KIB;
    let data = blob(usize::try_from(truth)?);
    let source = crate::source::ScriptedSource::new(data.clone())?;
    let store = fresh_store(source.root(), 2048 * KIB);
    let leg = decdn_bao_range::align_range(0, truth, 2048 * KIB)?;
    let (claim, reader) = open_leg(&source, &leg).await?;
    store.ingest_stream(&leg, reader, None, claim).await?;

    assert_eq!(store.proven(), Some(truth));
    assert!(store.is_complete().await?);
    assert_eq!(store.read(0, 0).await?.as_ref(), data.as_slice());
    Ok(())
}

/// A fresh proof replaces another proven size.
#[tokio::test]
async fn a_fresh_proof_replaces_another_proven_size() {
    let store = fresh_store([3; 32], 1000);
    store.prove_size(ProvenSize::assume_for_tests(2000));
    store.prove_size(ProvenSize::assume_for_tests(1500));
    assert_eq!(store.proven(), Some(1500));
    assert_eq!(store.bound(), 1500);
}

/// The empty blob is proven only against the empty root.
#[tokio::test]
async fn an_empty_blob_is_proven_only_against_the_empty_root() -> anyhow::Result<()> {
    let empty = decdn_bao_range::align_range(0, 0, 0)?;
    let dir = tempfile::tempdir()?;
    let dest = dir.path().join("empty");
    let good = fresh_store(decdn_protocol::EMPTY_ROOT, 0).exporting_to(dest.clone());
    good.ingest_stream(&empty, Bytes::new(), None, 0).await?;
    assert_eq!(good.proven(), Some(0));
    assert!(good.is_complete().await?);
    good.finalize().await?;
    assert_eq!(std::fs::read(&dest)?, b"");

    let bad = fresh_store([7u8; 32], 0);
    assert!(
        bad.ingest_stream(&empty, Bytes::new(), None, 0)
            .await
            .is_err()
    );
    assert_eq!(bad.proven(), None);
    assert_matches!(bad.finalize().await, Err(RangedStoreError::Incomplete));
    Ok(())
}

/// A blob of less than one chunk is proven by its only leaf and finalizes.
#[tokio::test]
async fn a_one_chunk_blob_is_proven_and_finalizes() -> anyhow::Result<()> {
    let data = blob(500);
    let source = crate::source::ScriptedSource::new(data.clone())?;
    let store = fresh_store(source.root(), 500);
    let leg = decdn_bao_range::align_range(0, 0, 500)?;
    let (claim, reader) = open_leg(&source, &leg).await?;
    store.ingest_stream(&leg, reader, None, claim).await?;
    assert_eq!(store.proven(), Some(500));
    store.finalize().await?;
    assert_eq!(store.read(0, 0).await?.as_ref(), data.as_slice());
    Ok(())
}

/// A destination relative to the working directory exports like an absolute
/// one: the store takes only absolute paths, so `finalize` resolves it.
#[cfg(unix)]
#[tokio::test]
async fn finalize_exports_to_a_relative_destination() -> anyhow::Result<()> {
    let total = 2 * GROUP + 5;
    let (root, plaintext, outboard) = synth_blob(usize::try_from(total)?);
    let dir = tempfile::tempdir()?;
    let dest = dir.path().join("out.bin");
    // The same file, named from the working directory: one `..` per
    // component below the root, then the absolute path without its root.
    let cwd = std::env::current_dir()?;
    let mut relative = std::path::PathBuf::new();
    for _ in cwd.components().skip(1) {
        relative.push("..");
    }
    relative.push(dest.strip_prefix("/")?);
    assert!(relative.is_relative());

    let store = fresh_store(root, total).exporting_to(relative);
    let whole = decdn_bao_range::align_range(0, total, total)?;
    store
        .admit(whole.clone(), bao_for(root, &plaintext, outboard, &whole))
        .await?;
    store.finalize().await?;
    assert_eq!(std::fs::read(&dest)?, plaintext);
    Ok(())
}

/// An exported blob whose file then moves away is a lost export: the entry
/// still reads complete, and its bytes cannot be read. One whose file stays
/// is not. The file moves while the store is shut, as between two runs of a
/// download: a store that stays open can still read a moved file through
/// the handle it holds from an earlier read.
#[tokio::test]
async fn an_export_whose_file_moves_is_a_lost_export() -> anyhow::Result<()> {
    let total = 4 * GROUP;
    let (root, plaintext, outboard) = synth_blob(usize::try_from(total)?);
    let tmp = tempfile::tempdir()?;
    let dest = tmp.path().join("out.bin");
    let store_dir = tmp.path().join("store");
    let dir = BlobDir::open(&store_dir).await?;
    let store = dir.blob(root, total, Some(dest.clone())).await?;
    let whole = decdn_bao_range::align_range(0, total, total)?;
    store
        .admit(whole.clone(), bao_for(root, &plaintext, outboard, &whole))
        .await?;
    store.finalize().await?;
    assert!(
        !dir.blob(root, total, Some(dest.clone()))
            .await?
            .is_lost_export()
            .await?
    );
    drop(store);
    dir.shutdown().await?;

    std::fs::rename(&dest, tmp.path().join("moved.bin"))?;
    let dir = BlobDir::open(&store_dir).await?;
    let reopened = dir.blob(root, total, Some(dest)).await?;
    assert!(
        reopened.is_complete().await?,
        "the entry still reads complete"
    );
    assert!(reopened.is_lost_export().await?);
    dir.shutdown().await
}

/// A complete entry exported to `dest`, in a store at `store_dir` that is
/// shut once the export lands.
async fn exported_entry(
    store_dir: &std::path::Path,
    dest: &std::path::Path,
    total: u64,
) -> anyhow::Result<[u8; 32]> {
    let (root, plaintext, outboard) = synth_blob(usize::try_from(total)?);
    let dir = BlobDir::open(store_dir).await?;
    let store = dir.blob(root, total, Some(dest.to_path_buf())).await?;
    let whole = decdn_bao_range::align_range(0, total, total)?;
    store
        .admit(whole.clone(), bao_for(root, &plaintext, outboard, &whole))
        .await?;
    store.finalize().await?;
    drop(store);
    dir.shutdown().await?;
    Ok(root)
}

/// An export path that something still holds, but that cannot be read, is a
/// store fault, not a lost export. The error names the path and keeps its I/O
/// cause, so fault classification judges it. A directory in place of the
/// file fails the read for any user, root included.
#[tokio::test]
async fn an_unreadable_export_that_is_there_is_an_error() -> anyhow::Result<()> {
    let total = 4 * GROUP;
    let tmp = tempfile::tempdir()?;
    let dest = tmp.path().join("out.bin");
    let store_dir = tmp.path().join("store");
    let root = exported_entry(&store_dir, &dest, total).await?;
    std::fs::remove_file(&dest)?;
    std::fs::create_dir(&dest)?;

    let dir = BlobDir::open(&store_dir).await?;
    let reopened = dir.blob(root, total, Some(dest)).await?;
    let err = reopened
        .is_lost_export()
        .await
        .expect_err("a file that is there is not a lost export");
    assert!(
        err.chain()
            .filter_map(|cause| cause.downcast_ref::<io::Error>())
            .any(|io| io.kind() == io::ErrorKind::IsADirectory),
        "the read's I/O cause stays in the chain: {err:#}"
    );
    assert!(
        err.downcast_ref::<decdn_bao_range::StoreFault>().is_some(),
        "{err:#}"
    );
    assert!(
        format!("{err:#}").contains("is there but cannot be read"),
        "the error names what to move: {err:#}"
    );
    dir.shutdown().await
}

/// A complete entry that was never exported reads the store's own data file,
/// and no file is at its export path. A read that fails for a reason other
/// than a missing file is a store fault, not a lost export: a transient read
/// error must not cost the store. A directory in place of the data file fails
/// the read for any user, root included.
#[tokio::test]
async fn an_unexported_entry_that_cannot_be_read_is_not_a_lost_export() -> anyhow::Result<()> {
    let total = 4 * GROUP;
    let (root, plaintext, outboard) = synth_blob(usize::try_from(total)?);
    let tmp = tempfile::tempdir()?;
    let dest = tmp.path().join("out.bin");
    let store_dir = tmp.path().join("store");
    let dir = BlobDir::open(&store_dir).await?;
    let store = dir.blob(root, total, Some(dest.clone())).await?;
    let whole = decdn_bao_range::align_range(0, total, total)?;
    store
        .admit(whole.clone(), bao_for(root, &plaintext, outboard, &whole))
        .await?;
    drop(store);
    dir.shutdown().await?;
    let data_dir = store_dir.join("data");
    let data_file = std::fs::read_dir(&data_dir)?
        .flatten()
        .map(|e| e.path())
        .find(|p| p.extension().is_some_and(|x| x == "data"))
        .ok_or_else(|| anyhow::anyhow!("no data file in {}", data_dir.display()))?;
    std::fs::remove_file(&data_file)?;
    std::fs::create_dir(&data_file)?;

    let dir = BlobDir::open(&store_dir).await?;
    let reopened = dir.blob(root, total, Some(dest.clone())).await?;
    assert!(!dest.exists(), "nothing is at the export path");
    let err = reopened
        .is_lost_export()
        .await
        .expect_err("a read error that is not a missing file is not a lost export");
    assert!(
        err.downcast_ref::<decdn_bao_range::StoreFault>().is_some(),
        "{err:#}"
    );
    assert!(format!("{err:#}").contains("store read of"), "{err:#}");
    dir.shutdown().await
}

/// An export path that cannot be checked, under a directory this process
/// cannot search, is a store fault with the read's `PermissionDenied` cause,
/// not a lost export.
#[cfg(unix)]
#[tokio::test]
async fn an_export_path_that_cannot_be_checked_is_an_error() -> anyhow::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    let total = 4 * GROUP;
    let tmp = tempfile::tempdir()?;
    let parent = tmp.path().join("out");
    std::fs::create_dir(&parent)?;
    let dest = parent.join("out.bin");
    let store_dir = tmp.path().join("store");
    let root = exported_entry(&store_dir, &dest, total).await?;

    let dir = BlobDir::open(&store_dir).await?;
    let reopened = dir.blob(root, total, Some(dest.clone())).await?;
    std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o000))?;
    // Root searches the directory anyway: there is nothing to test then.
    let checked = if std::fs::metadata(&dest).is_err() {
        Some(reopened.is_lost_export().await)
    } else {
        None
    };
    std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o755))?;
    dir.shutdown().await?;
    let Some(checked) = checked else {
        return Ok(());
    };
    let err = checked.expect_err("an export path that cannot be checked is not a lost export");
    assert!(denies_permission(&err), "{err:#}");
    assert!(
        err.downcast_ref::<decdn_bao_range::StoreFault>().is_some(),
        "{err:#}"
    );
    Ok(())
}

/// A store that cannot answer for the entry is an error, not "no lost
/// export".
#[tokio::test]
async fn a_stopped_stores_status_error_is_an_error() -> anyhow::Result<()> {
    let total = 4 * GROUP;
    let tmp = tempfile::tempdir()?;
    let dest = tmp.path().join("out.bin");
    let store_dir = tmp.path().join("store");
    let root = exported_entry(&store_dir, &dest, total).await?;
    std::fs::remove_file(&dest)?;

    let dir = BlobDir::open(&store_dir).await?;
    let reopened = dir.blob(root, total, Some(dest)).await?;
    dir.shutdown().await?;
    let err = reopened
        .is_lost_export()
        .await
        .expect_err("a stopped store cannot say");
    assert!(format!("{err:#}").contains("store status of"), "{err:#}");
    assert!(
        err.downcast_ref::<decdn_bao_range::StoreFault>().is_some(),
        "{err:#}"
    );
    Ok(())
}

/// A write whose ingest was dropped still runs against the store, so removing
/// the store waits for it: no write of the blob runs once the directory goes.
#[tokio::test]
async fn removing_a_store_waits_for_a_write_its_ingest_dropped() -> anyhow::Result<()> {
    let total = 4 * GROUP;
    let (root, plaintext, outboard) = synth_blob(usize::try_from(total)?);
    let tmp = tempfile::tempdir()?;
    let store_dir = tmp.path().join("store");
    let dir = BlobDir::open(&store_dir).await?;
    let store = dir.blob(root, total, None).await?;
    let gate = WriteGate::closed();
    store.gate_writes(Arc::clone(&gate));
    let range = decdn_bao_range::align_range(0, total, total)?;
    let body = bao_for(root, &plaintext, outboard, &range).slice(8..);

    // Drop the ingest once its write runs, held at the gate.
    let started = async {
        while dir.tasks.is_empty() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    };
    tokio::select! {
        ingested = store.ingest_stream(&range, body, None, total) => {
            anyhow::bail!("the held write cannot land: {ingested:?}");
        }
        () = started => {}
    }
    assert_eq!(dir.tasks.len(), 1, "the dropped ingest's write still runs");

    let removing = dir.clone().remove();
    tokio::pin!(removing);
    assert!(
        tokio::time::timeout(Duration::from_millis(200), removing.as_mut())
            .await
            .is_err(),
        "the store is removed while a write of it runs"
    );
    assert!(store_dir.exists());
    gate.permits.add_permits(1);
    removing.await?;
    assert!(dir.tasks.is_empty());
    assert!(!store_dir.exists());
    Ok(())
}

/// Many ingests into one blob at once all land: the file store queues at most
/// 32 commands per blob and refuses the next one as busy, so the store holds
/// the rest back until earlier commands are answered.
#[tokio::test]
async fn many_ingests_into_one_blob_at_once_all_land() -> anyhow::Result<()> {
    const LEGS: u64 = 128;
    let total = LEGS * GROUP;
    let (root, plaintext, outboard) = synth_blob(usize::try_from(total)?);
    let tmp = tempfile::tempdir()?;
    let dest = tmp.path().join("out.bin");
    let dir = BlobDir::open(&tmp.path().join("store")).await?;
    let store = dir.blob(root, total, Some(dest.clone())).await?;
    let legs = (0..LEGS)
        .map(|i| {
            let range = decdn_bao_range::align_range(i * GROUP, GROUP, total)?;
            let body = bao_for(root, &plaintext, outboard.clone(), &range).slice(8..);
            Ok((range, body))
        })
        .collect::<anyhow::Result<Vec<_>>>()?;
    let ingests = legs
        .iter()
        .map(|(range, body)| store.ingest_stream(range, body.clone(), None, total));
    for landed in futures_util::future::join_all(ingests).await {
        landed?;
    }
    store.finalize().await?;
    assert_eq!(std::fs::read(&dest)?, plaintext);
    dir.shutdown().await
}
