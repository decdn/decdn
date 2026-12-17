//! The origin read path through one `.decdn/{hh}/{H}.meta` per hash: presence
//! from the header, ranges from the outboard behind it and the data at a
//! source path, and the namespace filter on origin roots.

use super::*;
use crate::CHUNK_GROUP_BYTES;
use crate::RANGE_PULL_WINDOW_BYTES;
use crate::error::OriginPullError;
use crate::origin::{FilesystemOrigin, OriginRangeFetch, OriginRangeRequest};
use crate::test_util::{MetaObject, meta_object, namespace};

/// A filesystem origin that records the key of every read.
#[derive(Debug)]
struct Counting {
    inner: FilesystemOrigin,
    prefixes: Mutex<Vec<String>>,
    ranges: Mutex<Vec<String>>,
}

impl Counting {
    async fn over(dir: &Path) -> anyhow::Result<Arc<Self>> {
        Ok(Arc::new(Self {
            inner: FilesystemOrigin::new(dir).await?,
            prefixes: Mutex::new(Vec::new()),
            ranges: Mutex::new(Vec::new()),
        }))
    }

    fn prefix_reads(&self) -> Vec<String> {
        self.prefixes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn range_reads(&self) -> Vec<String> {
        self.ranges
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn reads(&self) -> usize {
        self.prefix_reads().len() + self.range_reads().len()
    }
}

impl Origin for Counting {
    fn read_prefix(
        &self,
        key: &str,
        max: u64,
    ) -> Pin<Box<dyn Future<Output = Result<Option<Bytes>, OriginPullError>> + Send + '_>> {
        self.prefixes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(key.to_owned());
        self.inner.read_prefix(key, max)
    }

    fn read_range(
        &self,
        key: &str,
        req: OriginRangeRequest,
    ) -> Pin<Box<dyn Future<Output = Result<OriginRangeFetch, OriginPullError>> + Send + '_>> {
        self.ranges
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(key.to_owned());
        self.inner.read_range(key, req)
    }

    fn enumerate(
        &self,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<Hash>, OriginPullError>> + Send + '_>> {
        self.inner.enumerate()
    }

    fn kind(&self) -> OriginKind {
        OriginKind::Filesystem
    }
}

/// A blob of `len` bytes derived from `seed`.
fn blob(seed: u8, len: u64) -> Vec<u8> {
    (0..len)
        .map(|i| ((i % 251) as u8).wrapping_add(seed))
        .collect()
}

/// A blob over several chunk groups, so its outboard is not empty.
fn multi_group_blob(seed: u8) -> Vec<u8> {
    blob(seed, 5 * CHUNK_GROUP_BYTES + 777)
}

/// Write `object` at its `.meta` key under `root`, and `data` at each of
/// `write`.
fn seed(root: &Path, object: &MetaObject, meta: &[u8], data: &[u8], write: &[&str]) {
    let meta_path = root.join(&object.key);
    std::fs::create_dir_all(meta_path.parent().expect("meta has a parent")).expect("mkdir");
    std::fs::write(&meta_path, meta).expect("write meta");
    for path in write {
        let target = root.join(path);
        if let Some(parent) = target.parent() {
            std::fs::create_dir_all(parent).expect("mkdir");
        }
        std::fs::write(target, data).expect("write source");
    }
}

/// A root over `origin` that lists `namespaces`.
fn root(origin: Arc<dyn Origin>, namespaces: Vec<NamespaceId>) -> OriginRoot {
    OriginRoot { origin, namespaces }
}

async fn engine_over(roots: Vec<OriginRoot>) -> anyhow::Result<(CacheEngine, tempfile::TempDir)> {
    let tmp = tempfile::tempdir()?;
    let engine = CacheEngine::open(tmp.path(), roots, 64).await?;
    Ok((engine, tmp))
}

/// Drain a wire: the bytes, and the fault it ended on.
async fn drain(mut wire: OriginRangeWire) -> (Vec<u8>, Option<CacheError>) {
    let mut out = Vec::new();
    while let Some(item) = wire.next_chunk().await {
        match item {
            Ok(chunk) => out.extend_from_slice(&chunk),
            Err(fault) => return (out, Some(fault)),
        }
    }
    (out, None)
}

/// Admit the header-less `wire` of `aligned` and read the blob back.
async fn admit_and_read(
    engine: &CacheEngine,
    object: &MetaObject,
    aligned: &AlignedRange,
    wire: Vec<u8>,
) -> anyhow::Result<Bytes> {
    engine
        .admit_bao_stream(
            object.hash,
            aligned.chunk_ranges().clone(),
            object.size,
            Bytes::from(wire),
            None,
        )
        .await
        .map_err(|(_reader, e)| e)?;
    Ok(engine.read_blob(object.hash).await?)
}

/// The whole-blob aligned range of a `size`-byte blob.
fn whole(size: u64) -> AlignedRange {
    crate::range_pull::align_range(0, 0, size).expect("aligns")
}

/// Presence reads the `.meta` header and nothing else: no data object.
#[tokio::test]
async fn presence_reads_meta_header() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let data = multi_group_blob(1);
    let object = meta_object(&data, &["blob.bin"])?;
    seed(dir.path(), &object, &object.bytes, &data, &["blob.bin"]);
    let origin = Counting::over(dir.path()).await?;
    let (engine, _tmp) = engine_over(vec![root(origin.clone(), vec![namespace(1)])]).await?;

    anyhow::ensure!(
        engine.origin_presence(object.hash, ANY_NAMESPACE).await
            == OriginPresence::Present(object.size)
    );
    anyhow::ensure!(
        origin.prefix_reads() == vec![object.key.clone()],
        "one `.meta` prefix read: {:?}",
        origin.prefix_reads()
    );
    anyhow::ensure!(
        origin.range_reads().is_empty(),
        "presence opens no data object: {:?}",
        origin.range_reads()
    );
    anyhow::ensure!(engine.size_proof(object.hash, object.size).await.is_some());
    Ok(())
}

/// A range reads the data at the source path the `.meta` names.
#[tokio::test]
async fn range_reads_data_at_source_path() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let data = multi_group_blob(2);
    let object = meta_object(&data, &["media/video.bin"])?;
    seed(
        dir.path(),
        &object,
        &object.bytes,
        &data,
        &["media/video.bin"],
    );
    let origin = Counting::over(dir.path()).await?;
    let (engine, _tmp) = engine_over(vec![root(origin.clone(), vec![namespace(1)])]).await?;

    let aligned = whole(object.size);
    let wire = engine
        .origin_range_wire(object.hash, ANY_NAMESPACE, &aligned)
        .await?;
    let (bytes, fault) = drain(wire).await;
    anyhow::ensure!(fault.is_none(), "clean wire, got {fault:?}");
    let read = admit_and_read(&engine, &object, &aligned, bytes).await?;
    anyhow::ensure!(read.as_ref() == data.as_slice());
    anyhow::ensure!(
        origin
            .range_reads()
            .iter()
            .any(|key| key == "media/video.bin"),
        "the data came from the source path: {:?}",
        origin.range_reads()
    );
    Ok(())
}

/// A source that is missing is skipped for the next one the `.meta` names.
#[tokio::test]
async fn range_falls_to_second_source_when_first_missing() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let data = multi_group_blob(3);
    let object = meta_object(&data, &["a/first.bin", "b/second.bin"])?;
    seed(dir.path(), &object, &object.bytes, &data, &["b/second.bin"]);
    let origin = Arc::new(FilesystemOrigin::new(dir.path()).await?) as Arc<dyn Origin>;
    let (engine, _tmp) = engine_over(vec![root(origin, vec![namespace(1)])]).await?;

    let aligned = whole(object.size);
    let wire = engine
        .origin_range_wire(object.hash, ANY_NAMESPACE, &aligned)
        .await?;
    let (bytes, fault) = drain(wire).await;
    anyhow::ensure!(fault.is_none(), "clean wire, got {fault:?}");
    let read = admit_and_read(&engine, &object, &aligned, bytes).await?;
    anyhow::ensure!(read.as_ref() == data.as_slice());
    Ok(())
}

/// A source rewritten with other bytes of the same length is skipped for an
/// intact source the same `.meta` names, and the root is not held `Fault`.
#[tokio::test]
async fn range_skips_stale_source_for_intact_sibling() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let data = multi_group_blob(5);
    let object = meta_object(&data, &["releases/latest/app.iso", "releases/v2/app.iso"])?;
    seed(
        dir.path(),
        &object,
        &object.bytes,
        &data,
        &["releases/latest/app.iso", "releases/v2/app.iso"],
    );
    let stale: Vec<u8> = data.iter().map(|b| b.wrapping_add(1)).collect();
    std::fs::write(dir.path().join("releases/latest/app.iso"), &stale)?;
    let origin = Arc::new(FilesystemOrigin::new(dir.path()).await?) as Arc<dyn Origin>;
    let (engine, _tmp) = engine_over(vec![root(origin, vec![namespace(1)])]).await?;

    let aligned = whole(object.size);
    let wire = engine
        .origin_range_wire(object.hash, ANY_NAMESPACE, &aligned)
        .await?;
    let (bytes, fault) = drain(wire).await;
    anyhow::ensure!(fault.is_none(), "clean wire, got {fault:?}");
    let read = admit_and_read(&engine, &object, &aligned, bytes).await?;
    anyhow::ensure!(read.as_ref() == data.as_slice());
    anyhow::ensure!(
        !matches!(
            engine.memoised_root(object.hash, RootId(0)),
            Some(RootRead::Fault { .. })
        ),
        "the root with an intact source is not held Fault"
    );
    anyhow::ensure!(
        engine.origin_presence(object.hash, ANY_NAMESPACE).await
            == OriginPresence::Present(object.size)
    );
    Ok(())
}

/// A source rewritten with other bytes of the same length fails
/// verification instead of serving, and the presence answer turns `Fault`.
#[tokio::test]
async fn stale_source_faults_not_serves() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let data = multi_group_blob(4);
    let object = meta_object(&data, &["blob.bin"])?;
    seed(dir.path(), &object, &object.bytes, &data, &["blob.bin"]);
    let origin = Arc::new(FilesystemOrigin::new(dir.path()).await?) as Arc<dyn Origin>;
    let (engine, _tmp) = engine_over(vec![root(origin, vec![namespace(1)])]).await?;
    anyhow::ensure!(
        engine.origin_presence(object.hash, ANY_NAMESPACE).await
            == OriginPresence::Present(object.size)
    );

    let stale: Vec<u8> = data.iter().map(|b| b.wrapping_add(1)).collect();
    std::fs::write(dir.path().join("blob.bin"), &stale)?;

    let aligned = whole(object.size);
    let fault = match engine
        .origin_range_wire(object.hash, ANY_NAMESPACE, &aligned)
        .await
    {
        Ok(wire) => drain(wire).await.1,
        Err(e) => Some(e),
    };
    anyhow::ensure!(
        matches!(
            fault,
            Some(CacheError::VerifyFailed { .. } | CacheError::OriginError { .. })
        ),
        "a stale source must fault, got {fault:?}"
    );
    anyhow::ensure!(
        engine.origin_presence(object.hash, ANY_NAMESPACE).await == OriginPresence::Fault,
        "the range fault turns presence to Fault"
    );
    Ok(())
}

/// A root whose source went stale does not fail the draw: its first chunk
/// group fails verification at open, the root is held `Fault`, and the draw
/// opens on a healthy later root in the namespace.
#[tokio::test]
async fn a_stale_first_root_yields_to_a_healthy_second_root() -> anyhow::Result<()> {
    let stale_dir = tempfile::tempdir()?;
    let healthy_dir = tempfile::tempdir()?;
    let data = multi_group_blob(9);
    let object = meta_object(&data, &["blob.bin"])?;
    let stale: Vec<u8> = data.iter().map(|b| b.wrapping_add(1)).collect();
    seed(
        stale_dir.path(),
        &object,
        &object.bytes,
        &stale,
        &["blob.bin"],
    );
    seed(
        healthy_dir.path(),
        &object,
        &object.bytes,
        &data,
        &["blob.bin"],
    );
    let first = Arc::new(FilesystemOrigin::new(stale_dir.path()).await?) as Arc<dyn Origin>;
    let second = Counting::over(healthy_dir.path()).await?;
    let ns = namespace(1);
    let (engine, _tmp) =
        engine_over(vec![root(first, vec![ns]), root(second.clone(), vec![ns])]).await?;

    let aligned = whole(object.size);
    let wire = engine.origin_range_wire(object.hash, ns, &aligned).await?;
    let (bytes, fault) = drain(wire).await;
    anyhow::ensure!(fault.is_none(), "the healthy root serves, got {fault:?}");
    let read = admit_and_read(&engine, &object, &aligned, bytes).await?;
    anyhow::ensure!(read.as_ref() == data.as_slice());
    anyhow::ensure!(
        second.range_reads().iter().any(|key| key == "blob.bin"),
        "the draw read the healthy root's source"
    );
    anyhow::ensure!(
        matches!(
            engine.memoised_root(object.hash, RootId(0)),
            Some(RootRead::Fault { .. })
        ),
        "the stale root is held Fault"
    );
    anyhow::ensure!(
        engine.origin_presence(object.hash, ns).await == OriginPresence::Present(object.size),
        "the healthy root still answers present"
    );
    Ok(())
}

/// A root whose source changed past its first chunk group opens, so the draw
/// faults mid-stream. The root is then held `Fault` and tried last, so the
/// next draw opens on a healthy later root in the namespace.
#[tokio::test]
async fn a_root_stale_past_its_first_group_yields_on_the_next_draw() -> anyhow::Result<()> {
    let stale_dir = tempfile::tempdir()?;
    let healthy_dir = tempfile::tempdir()?;
    let data = multi_group_blob(11);
    let object = meta_object(&data, &["blob.bin"])?;
    let mut stale = data.clone();
    let at = usize::try_from(2 * CHUNK_GROUP_BYTES + 5)?;
    anyhow::ensure!(
        at < stale.len(),
        "the blob holds a byte past its first groups"
    );
    stale[at] = stale[at].wrapping_add(1);
    seed(
        stale_dir.path(),
        &object,
        &object.bytes,
        &stale,
        &["blob.bin"],
    );
    seed(
        healthy_dir.path(),
        &object,
        &object.bytes,
        &data,
        &["blob.bin"],
    );
    let first = Arc::new(FilesystemOrigin::new(stale_dir.path()).await?) as Arc<dyn Origin>;
    let second = Counting::over(healthy_dir.path()).await?;
    let ns = namespace(1);
    let (engine, _tmp) =
        engine_over(vec![root(first, vec![ns]), root(second.clone(), vec![ns])]).await?;

    let aligned = whole(object.size);
    let fault = match engine.origin_range_wire(object.hash, ns, &aligned).await {
        Ok(wire) => drain(wire).await.1,
        Err(e) => Some(e),
    };
    anyhow::ensure!(
        fault.is_some(),
        "the stale first root faults the first draw"
    );
    anyhow::ensure!(
        second.range_reads().is_empty(),
        "the first draw opened on the first root"
    );
    anyhow::ensure!(
        matches!(
            engine.memoised_root(object.hash, RootId(0)),
            Some(RootRead::Fault { .. })
        ),
        "the stale root is held Fault"
    );
    anyhow::ensure!(
        engine.origin_presence(object.hash, ns).await == OriginPresence::Present(object.size),
        "the healthy root still answers present"
    );

    let wire = engine.origin_range_wire(object.hash, ns, &aligned).await?;
    let (bytes, fault) = drain(wire).await;
    anyhow::ensure!(fault.is_none(), "the healthy root serves, got {fault:?}");
    let read = admit_and_read(&engine, &object, &aligned, bytes).await?;
    anyhow::ensure!(read.as_ref() == data.as_slice());
    anyhow::ensure!(
        second.range_reads().iter().any(|key| key == "blob.bin"),
        "the second draw read the healthy root's source"
    );
    Ok(())
}

/// A `.meta` cut short of its outboard fails the range and turns presence
/// to `Fault`; one cut inside its header is a `Fault` at once.
#[tokio::test]
async fn truncated_meta_is_fault() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let data = multi_group_blob(5);
    let object = meta_object(&data, &["blob.bin"])?;
    anyhow::ensure!(
        object.outboard.len() > 3,
        "the outboard is longer than the cut"
    );
    seed(
        dir.path(),
        &object,
        &object.cut(object.header_len + 3),
        &data,
        &["blob.bin"],
    );
    let other = blob(6, 3 * CHUNK_GROUP_BYTES);
    let cut_header = meta_object(&other, &["other.bin"])?;
    seed(
        dir.path(),
        &cut_header,
        &cut_header.cut(cut_header.header_len - 5),
        &other,
        &["other.bin"],
    );
    let origin = Arc::new(FilesystemOrigin::new(dir.path()).await?) as Arc<dyn Origin>;
    let (engine, _tmp) = engine_over(vec![root(origin, vec![namespace(1)])]).await?;

    let aligned = whole(object.size);
    anyhow::ensure!(
        engine
            .origin_range_wire(object.hash, ANY_NAMESPACE, &aligned)
            .await
            .is_err(),
        "a `.meta` with a short outboard cannot open a range"
    );
    anyhow::ensure!(
        engine.origin_presence(object.hash, ANY_NAMESPACE).await == OriginPresence::Fault
    );
    anyhow::ensure!(
        engine.origin_presence(cut_header.hash, ANY_NAMESPACE).await == OriginPresence::Fault,
        "a header cut short does not parse"
    );
    Ok(())
}

/// A namespace walks only the roots that list it; the zero namespace walks
/// every root.
#[tokio::test]
async fn namespace_filters_roots() -> anyhow::Result<()> {
    let dir_a = tempfile::tempdir()?;
    let dir_b = tempfile::tempdir()?;
    let data = multi_group_blob(7);
    let object = meta_object(&data, &["blob.bin"])?;
    seed(dir_a.path(), &object, &object.bytes, &data, &["blob.bin"]);
    let a = Counting::over(dir_a.path()).await?;
    let b = Arc::new(FilesystemOrigin::new(dir_b.path()).await?) as Arc<dyn Origin>;
    let (ns7, ns9) = (namespace(7), namespace(9));
    let (engine, _tmp) = engine_over(vec![root(a.clone(), vec![ns7]), root(b, vec![ns9])]).await?;

    anyhow::ensure!(engine.origin_namespaces() == vec![ns7, ns9]);
    anyhow::ensure!(engine.origin_presence(object.hash, ns9).await == OriginPresence::Absent);
    anyhow::ensure!(a.reads() == 0, "a root outside the namespace is never read");
    anyhow::ensure!(
        engine.origin_presence(object.hash, ns7).await == OriginPresence::Present(object.size)
    );
    anyhow::ensure!(
        engine.origin_presence(object.hash, ANY_NAMESPACE).await
            == OriginPresence::Present(object.size)
    );
    anyhow::ensure!(engine.origin_namespaces_holding(object.hash).await == vec![ns7]);
    Ok(())
}

/// A namespace no root routes answers `Absent` with no read and memoises
/// nothing, so a flood of random namespaces never touches the presence memo
/// or flushes its `Present` answers (#3209).
#[tokio::test]
async fn an_unrouted_namespace_is_not_memoised() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let data = multi_group_blob(8);
    let object = meta_object(&data, &["blob.bin"])?;
    seed(dir.path(), &object, &object.bytes, &data, &["blob.bin"]);
    let a = Counting::over(dir.path()).await?;
    let ns7 = namespace(7);
    let (engine, _tmp) = engine_over(vec![root(a.clone(), vec![ns7])]).await?;

    anyhow::ensure!(
        engine.origin_presence(object.hash, ns7).await == OriginPresence::Present(object.size)
    );
    for seed in 100..200 {
        let unrouted = namespace(seed);
        anyhow::ensure!(
            engine.origin_presence(object.hash, unrouted).await == OriginPresence::Absent
        );
    }
    anyhow::ensure!(
        engine.probe_memo_lock().len() == 1,
        "only the routed answer is memoised, got {}",
        engine.probe_memo_lock().len()
    );
    let reads = a.reads();
    anyhow::ensure!(
        engine.origin_presence(object.hash, ns7).await == OriginPresence::Present(object.size)
    );
    anyhow::ensure!(
        a.reads() == reads,
        "the routed answer still comes from the memo"
    );
    Ok(())
}

/// A `.meta` whose source escapes the root is a fault, and nothing outside
/// the root is opened.
#[tokio::test]
async fn hostile_source_is_fault() -> anyhow::Result<()> {
    let parent = tempfile::tempdir()?;
    let dir = parent.path().join("root");
    std::fs::create_dir_all(&dir)?;
    let data = multi_group_blob(8);
    std::fs::write(parent.path().join("outside"), &data)?;
    let object = meta_object(&data, &["aa/outside"])?;
    // Forge the path past `SourcePath::new`: same length, so the header
    // framing still holds.
    let mut forged = object.bytes.to_vec();
    let at = forged
        .windows(b"aa/outside".len())
        .position(|w| w == b"aa/outside")
        .expect("the path is in the header");
    forged
        .get_mut(at..at + b"../outside".len())
        .expect("in bounds")
        .copy_from_slice(b"../outside");
    seed(&dir, &object, &forged, &data, &[]);
    let origin = Counting::over(&dir).await?;
    let (engine, _tmp) = engine_over(vec![root(origin.clone(), vec![namespace(1)])]).await?;

    anyhow::ensure!(
        engine.origin_presence(object.hash, ANY_NAMESPACE).await == OriginPresence::Fault
    );
    let aligned = whole(object.size);
    anyhow::ensure!(
        engine
            .origin_range_wire(object.hash, ANY_NAMESPACE, &aligned)
            .await
            .is_err()
    );
    anyhow::ensure!(
        origin.range_reads().is_empty(),
        "no source is opened: {:?}",
        origin.range_reads()
    );
    Ok(())
}

/// The breaker of the root at `ix` in the engine's current roots.
fn breaker_at(engine: &CacheEngine, ix: usize) -> Option<Arc<OriginBreaker>> {
    engine
        .inner
        .origins
        .load()
        .get(ix)
        .map(|live| Arc::clone(&live.breaker))
}

/// The id of the root at `ix` in the engine's current roots.
fn root_id_at(engine: &CacheEngine, ix: usize) -> Option<RootId> {
    engine.inner.origins.load().get(ix).map(|live| live.id)
}

/// A filesystem origin over a fresh directory that holds `object`'s `.meta`
/// and its data at `blob.bin`.
async fn holding(
    object: &MetaObject,
    data: &[u8],
) -> anyhow::Result<(Arc<dyn Origin>, tempfile::TempDir)> {
    let dir = tempfile::tempdir()?;
    seed(dir.path(), object, &object.bytes, data, &["blob.bin"]);
    let origin = Arc::new(FilesystemOrigin::new(dir.path()).await?) as Arc<dyn Origin>;
    Ok((origin, dir))
}

/// A root added by a swap serves a hash no earlier root held, and the absent
/// answer memoised before the swap does not stand.
#[tokio::test]
async fn swapping_in_a_new_root_serves_from_it() -> anyhow::Result<()> {
    let data = multi_group_blob(11);
    let object = meta_object(&data, &["blob.bin"])?;
    let empty = tempfile::tempdir()?;
    let a = Arc::new(FilesystemOrigin::new(empty.path()).await?) as Arc<dyn Origin>;
    let (b, _b_dir) = holding(&object, &data).await?;
    let ns = vec![namespace(1)];
    let (engine, _tmp) = engine_over(vec![root(a.clone(), ns.clone())]).await?;
    anyhow::ensure!(
        engine.origin_presence(object.hash, ANY_NAMESPACE).await == OriginPresence::Absent
    );

    let swap = engine.set_origins(vec![root(a, ns.clone()), root(b, ns)]);
    anyhow::ensure!(
        swap == OriginSwap {
            kept: 1,
            added: 1,
            removed: 0
        },
        "{swap:?}"
    );
    anyhow::ensure!(
        engine.origin_presence(object.hash, ANY_NAMESPACE).await
            == OriginPresence::Present(object.size)
    );
    Ok(())
}

/// A root the swap keeps keeps its circuit breaker; an added root gets its
/// own.
#[tokio::test]
async fn an_unchanged_root_keeps_its_breaker() -> anyhow::Result<()> {
    let a_dir = tempfile::tempdir()?;
    let b_dir = tempfile::tempdir()?;
    let a = Arc::new(FilesystemOrigin::new(a_dir.path()).await?) as Arc<dyn Origin>;
    let b = Arc::new(FilesystemOrigin::new(b_dir.path()).await?) as Arc<dyn Origin>;
    let ns = vec![namespace(1)];
    let (engine, _tmp) = engine_over(vec![root(a.clone(), ns.clone())]).await?;
    let before = breaker_at(&engine, 0).expect("root A");
    let id_before = root_id_at(&engine, 0);

    let _swap = engine.set_origins(vec![root(a, ns.clone()), root(b, ns)]);
    let kept = breaker_at(&engine, 0).expect("root A");
    let added = breaker_at(&engine, 1).expect("root B");
    anyhow::ensure!(Arc::ptr_eq(&before, &kept), "A keeps its breaker");
    anyhow::ensure!(!Arc::ptr_eq(&before, &added), "B has a breaker of its own");
    anyhow::ensure!(root_id_at(&engine, 0) == id_before, "A keeps its id");
    anyhow::ensure!(root_id_at(&engine, 1) != id_before);
    Ok(())
}

/// A swap that removes a root drops the headers memoised for it.
#[tokio::test]
async fn a_removed_root_drops_its_memoised_headers() -> anyhow::Result<()> {
    let data = multi_group_blob(12);
    let object = meta_object(&data, &["blob.bin"])?;
    let (a, _a_dir) = holding(&object, &data).await?;
    let (engine, _tmp) = engine_over(vec![root(a, vec![namespace(1)])]).await?;
    anyhow::ensure!(
        engine.origin_presence(object.hash, ANY_NAMESPACE).await
            == OriginPresence::Present(object.size)
    );
    let id = root_id_at(&engine, 0).expect("root A");
    anyhow::ensure!(engine.root_memo_lock().count_where(|(_, root)| *root == id) == 1);

    let swap = engine.set_origins(Vec::new());
    anyhow::ensure!(
        swap == OriginSwap {
            kept: 0,
            added: 0,
            removed: 1
        },
        "{swap:?}"
    );
    anyhow::ensure!(
        engine.origin_presence(object.hash, ANY_NAMESPACE).await == OriginPresence::Absent
    );
    anyhow::ensure!(
        engine.root_memo_lock().count_where(|(_, root)| *root == id) == 0,
        "the removed root's headers are dropped"
    );
    Ok(())
}

/// A swap that removes a root leaves a fill already open on it to finish
/// from it, and drops the outboard it cached.
#[tokio::test]
async fn a_fill_in_progress_keeps_its_origin() -> anyhow::Result<()> {
    // Three windows, so the draw reads the origin after the swap.
    let data = blob(13, 2 * RANGE_PULL_WINDOW_BYTES + 3 * CHUNK_GROUP_BYTES + 5);
    let object = meta_object(&data, &["blob.bin"])?;
    let (a, _a_dir) = holding(&object, &data).await?;
    let (engine, _tmp) = engine_over(vec![root(a, vec![namespace(1)])]).await?;
    let aligned = whole(object.size);
    let wire = engine
        .origin_range_wire(object.hash, ANY_NAMESPACE, &aligned)
        .await?;
    anyhow::ensure!(
        engine
            .cached_outboard_head(object.hash, object.size)
            .is_some()
    );

    let _swap = engine.set_origins(Vec::new());
    anyhow::ensure!(
        engine
            .cached_outboard_head(object.hash, object.size)
            .is_none(),
        "the removed root's outboard is dropped"
    );
    let (bytes, fault) = drain(wire).await;
    anyhow::ensure!(fault.is_none(), "clean wire, got {fault:?}");
    let read = admit_and_read(&engine, &object, &aligned, bytes).await?;
    anyhow::ensure!(read.as_ref() == data.as_slice());
    Ok(())
}

/// A filesystem origin that holds its first `.meta` prefix read, or its first
/// `.meta` range read (the outboard fetch), until the test releases it.
#[derive(Debug)]
struct Gated {
    inner: FilesystemOrigin,
    gate_prefix: std::sync::atomic::AtomicBool,
    gate_outboard: std::sync::atomic::AtomicBool,
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

impl Gated {
    async fn over(dir: &Path, prefix: bool, outboard: bool) -> anyhow::Result<Arc<Self>> {
        Ok(Arc::new(Self {
            inner: FilesystemOrigin::new(dir).await?,
            gate_prefix: std::sync::atomic::AtomicBool::new(prefix),
            gate_outboard: std::sync::atomic::AtomicBool::new(outboard),
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
        }))
    }

    /// Hold the read once if `gate` is armed: say so, then wait for release.
    async fn pass(&self, gate: &std::sync::atomic::AtomicBool) {
        if gate.swap(false, Ordering::AcqRel) {
            self.entered.notify_one();
            self.release.notified().await;
        }
    }
}

/// Whether `key` names a `.meta` header object.
fn is_meta(key: &str) -> bool {
    Path::new(key).extension().is_some_and(|ext| ext == "meta")
}

impl Origin for Gated {
    fn read_prefix(
        &self,
        key: &str,
        max: u64,
    ) -> Pin<Box<dyn Future<Output = Result<Option<Bytes>, OriginPullError>> + Send + '_>> {
        let key = key.to_owned();
        Box::pin(async move {
            if is_meta(&key) {
                self.pass(&self.gate_prefix).await;
            }
            self.inner.read_prefix(&key, max).await
        })
    }

    fn read_range(
        &self,
        key: &str,
        req: OriginRangeRequest,
    ) -> Pin<Box<dyn Future<Output = Result<OriginRangeFetch, OriginPullError>> + Send + '_>> {
        let key = key.to_owned();
        Box::pin(async move {
            if is_meta(&key) {
                self.pass(&self.gate_outboard).await;
            }
            self.inner.read_range(&key, req).await
        })
    }

    fn enumerate(
        &self,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<Hash>, OriginPullError>> + Send + '_>> {
        self.inner.enumerate()
    }

    fn kind(&self) -> OriginKind {
        OriginKind::Filesystem
    }
}

/// A presence walk that finishes after a swap removed its root memoises
/// nothing: no presence answer for the hash, no header for the removed root.
#[tokio::test]
async fn a_walk_that_outlives_a_swap_memoises_nothing() -> anyhow::Result<()> {
    let data = multi_group_blob(16);
    let object = meta_object(&data, &["blob.bin"])?;
    let dir = tempfile::tempdir()?;
    seed(dir.path(), &object, &object.bytes, &data, &["blob.bin"]);
    let gated = Gated::over(dir.path(), true, false).await?;
    let (engine, _tmp) = engine_over(vec![root(gated.clone(), vec![namespace(1)])]).await?;
    let id = root_id_at(&engine, 0).expect("root A");

    let walk = tokio::spawn({
        let engine = engine.clone();
        async move { engine.origin_presence(object.hash, ANY_NAMESPACE).await }
    });
    gated.entered.notified().await;
    let _swap = engine.set_origins(Vec::new());
    gated.release.notify_one();
    let _presence = walk.await?;

    anyhow::ensure!(
        engine
            .probe_memo_lock()
            .count_where(|(hash, _)| *hash == object.hash)
            == 0,
        "no presence answer memoised over the old roots"
    );
    anyhow::ensure!(
        engine.root_memo_lock().count_where(|(_, root)| *root == id) == 0,
        "no header memoised for the removed root"
    );
    Ok(())
}

/// An outboard fetch that finishes after a swap removed its root caches
/// nothing under the removed root.
#[tokio::test]
async fn an_outboard_fetch_that_outlives_a_swap_caches_nothing() -> anyhow::Result<()> {
    let data = multi_group_blob(17);
    let object = meta_object(&data, &["blob.bin"])?;
    let dir = tempfile::tempdir()?;
    seed(dir.path(), &object, &object.bytes, &data, &["blob.bin"]);
    let gated = Gated::over(dir.path(), false, true).await?;
    let (engine, _tmp) = engine_over(vec![root(gated.clone(), vec![namespace(1)])]).await?;
    let aligned = whole(object.size);

    let fetch = tokio::spawn({
        let engine = engine.clone();
        async move {
            // The wire itself is not under test: only what the fetch cached.
            drop(
                engine
                    .origin_range_wire(object.hash, ANY_NAMESPACE, &aligned)
                    .await,
            );
        }
    });
    gated.entered.notified().await;
    let _swap = engine.set_origins(Vec::new());
    gated.release.notify_one();
    fetch.await?;

    anyhow::ensure!(
        engine
            .cached_outboard_head(object.hash, object.size)
            .is_none(),
        "no outboard cached under the removed root"
    );
    Ok(())
}

/// A swap that gives a kept root other namespaces routes misses by the new
/// namespaces, whatever the presence memo held before.
#[tokio::test]
async fn a_namespace_change_reroutes() -> anyhow::Result<()> {
    let data = multi_group_blob(14);
    let object = meta_object(&data, &["blob.bin"])?;
    let (a, _a_dir) = holding(&object, &data).await?;
    let (ns7, ns9) = (namespace(7), namespace(9));
    let (engine, _tmp) = engine_over(vec![root(a.clone(), vec![ns7])]).await?;
    anyhow::ensure!(
        engine.origin_presence(object.hash, ns7).await == OriginPresence::Present(object.size)
    );
    anyhow::ensure!(engine.origin_presence(object.hash, ns9).await == OriginPresence::Absent);

    let swap = engine.set_origins(vec![root(a, vec![ns9])]);
    anyhow::ensure!(
        swap == OriginSwap {
            kept: 1,
            added: 0,
            removed: 0
        },
        "{swap:?}"
    );
    anyhow::ensure!(engine.origin_presence(object.hash, ns7).await == OriginPresence::Absent);
    anyhow::ensure!(
        engine.origin_presence(object.hash, ns9).await == OriginPresence::Present(object.size)
    );
    anyhow::ensure!(engine.origin_namespaces() == vec![ns9]);
    Ok(())
}

/// A swap to the list the engine already serves changes nothing: the memoised
/// presence answers stand.
#[tokio::test]
async fn an_unchanged_list_changes_nothing() -> anyhow::Result<()> {
    let data = multi_group_blob(15);
    let object = meta_object(&data, &["blob.bin"])?;
    let (a, _a_dir) = holding(&object, &data).await?;
    let ns = vec![namespace(1)];
    let (engine, _tmp) = engine_over(vec![root(a.clone(), ns.clone())]).await?;
    anyhow::ensure!(
        engine.origin_presence(object.hash, ANY_NAMESPACE).await
            == OriginPresence::Present(object.size)
    );
    let memoised = engine.probe_memo_lock().len();

    let swap = engine.set_origins(vec![root(a, ns)]);
    anyhow::ensure!(
        swap == OriginSwap {
            kept: 1,
            added: 0,
            removed: 0
        },
        "{swap:?}"
    );
    anyhow::ensure!(engine.probe_memo_lock().len() == memoised && memoised > 0);
    Ok(())
}
