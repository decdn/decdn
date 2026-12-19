//! What an unpaid presence read can cost an origin root: the breaker it
//! counts against, and the budget and listings that answer a flood of unseen
//! hashes ([`crate::presence_budget`]).

use super::*;
use crate::circuit_breaker::BreakerState;
use crate::error::OriginPullError;
use crate::origin::{MetaShard, OriginRangeFetch, OriginRangeRequest};
use crate::test_util::{MetaObject, meta_object, object_prefix, object_range, root};

/// An in-memory bucket that counts its reads.
#[derive(Debug)]
struct Bucket {
    kind: OriginKind,
    objects: Mutex<HashMap<String, Bytes>>,
    /// Whether a read of a missing `.meta` is a transport fault.
    missing_faults: bool,
    /// How long a prefix read takes.
    read_delay: Duration,
    prefix_reads: AtomicU64,
    /// How long a listing takes; `None` when the bucket refuses to list.
    list_delay: Option<Duration>,
    lists: AtomicU64,
}

impl Bucket {
    fn new(kind: OriginKind) -> Self {
        Self {
            kind,
            objects: Mutex::new(HashMap::new()),
            missing_faults: false,
            read_delay: Duration::ZERO,
            prefix_reads: AtomicU64::new(0),
            list_delay: (kind == OriginKind::S3).then_some(Duration::ZERO),
            lists: AtomicU64::new(0),
        }
    }

    /// Publish `data`: its bytes at `path` and its `.meta`.
    fn publish(&self, path: &str, data: &[u8]) -> anyhow::Result<MetaObject> {
        let object = meta_object(data, &[path])?;
        let mut objects = self.objects.lock().unwrap_or_else(PoisonError::into_inner);
        objects.insert(object.key.clone(), object.bytes.clone());
        objects.insert(path.to_owned(), Bytes::copy_from_slice(data));
        Ok(object)
    }

    fn object(&self, key: &str) -> Option<Bytes> {
        self.objects
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(key)
            .cloned()
    }

    fn reads(&self) -> u64 {
        self.prefix_reads.load(Ordering::SeqCst)
    }

    fn lists(&self) -> u64 {
        self.lists.load(Ordering::SeqCst)
    }
}

impl Origin for Bucket {
    fn read_prefix(
        &self,
        key: &str,
        max: u64,
    ) -> Pin<Box<dyn Future<Output = Result<Option<Bytes>, OriginPullError>> + Send + '_>> {
        self.prefix_reads.fetch_add(1, Ordering::SeqCst);
        let found = self.object(key);
        Box::pin(async move {
            if !self.read_delay.is_zero() {
                tokio::time::sleep(self.read_delay).await;
            }
            match found {
                Some(object) => Ok(Some(object_prefix(&object, max))),
                None if self.missing_faults => {
                    Err(OriginPullError::Transient(anyhow::anyhow!("throttled")))
                }
                None => Ok(None),
            }
        })
    }

    fn read_range(
        &self,
        key: &str,
        req: OriginRangeRequest,
    ) -> Pin<Box<dyn Future<Output = Result<OriginRangeFetch, OriginPullError>> + Send + '_>> {
        let found = self.object(key);
        Box::pin(async move {
            match found {
                Some(object) => object_range(&object, req),
                None => Ok(OriginRangeFetch::NotFound),
            }
        })
    }

    fn list_meta_shard(
        &self,
        shard: u8,
    ) -> Pin<Box<dyn Future<Output = Result<Option<MetaShard>, OriginPullError>> + Send + '_>> {
        self.lists.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            let Some(delay) = self.list_delay else {
                return Ok(None);
            };
            tokio::time::sleep(delay).await;
            let dir = format!(".decdn/{shard:02x}/");
            let hashes = self
                .objects
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .keys()
                .filter_map(|key| key.strip_prefix(&dir))
                .filter_map(decdn_bao_range::hash_from_meta_name)
                .map(Hash::from_bytes)
                .collect();
            Ok(Some(MetaShard { hashes, pages: 1 }))
        })
    }

    fn kind(&self) -> OriginKind {
        self.kind
    }
}

/// A hash no bucket holds.
fn unseen(n: u32) -> Hash {
    Hash::new(n.to_le_bytes())
}

async fn engine_over(origin: Arc<Bucket>) -> anyhow::Result<(CacheEngine, tempfile::TempDir)> {
    let (engine, _metrics, tmp) = metered_engine_over(origin).await?;
    Ok((engine, tmp))
}

async fn metered_engine_over(
    origin: Arc<Bucket>,
) -> anyhow::Result<(CacheEngine, Arc<CacheMetrics>, tempfile::TempDir)> {
    let tmp = tempfile::tempdir()?;
    let metrics = Arc::new(CacheMetrics::default());
    let engine = CacheEngine::open_full(
        tmp.path(),
        vec![root(origin)],
        64,
        PinnedHashes::empty(),
        RetryPolicy::default(),
        CircuitBreakerPolicy::default(),
        Some(Arc::clone(&metrics)),
        Duration::ZERO,
    )
    .await?;
    Ok((engine, metrics, tmp))
}

/// Ask for `count` unseen hashes as a client would, from `first` up, and
/// return the last answer.
async fn flood(engine: &CacheEngine, first: u32, count: u32) -> Option<OriginPresence> {
    let mut last = None;
    for n in first..first.saturating_add(count) {
        last = Some(
            engine
                .origin_presence_for_request(unseen(n), ANY_NAMESPACE)
                .await,
        );
    }
    last
}

/// Long enough that no budget refills inside a test.
const HOUR: Duration = Duration::from_secs(3600);

/// The most reads the budget allows a root over `elapsed`, from idle.
fn allowed(elapsed: Duration) -> u64 {
    200 + 20 * (elapsed.as_secs() + 1)
}

/// The presence and range breakers of the one root.
fn breakers(engine: &CacheEngine) -> Option<(BreakerState, BreakerState)> {
    engine
        .inner
        .origins
        .load()
        .first()
        .map(|live| (live.presence_breaker.state(), live.breaker.state()))
}

/// Unpaid reads that fail open the presence breaker alone, so a paid range of
/// published content still draws.
#[tokio::test]
async fn failed_presence_reads_leave_the_range_breaker_closed() -> anyhow::Result<()> {
    let mut bucket = Bucket::new(OriginKind::S3);
    bucket.missing_faults = true;
    let data = vec![7u8; 200_000];
    let object = bucket.publish("blob.bin", &data)?;
    let (engine, _tmp) = engine_over(Arc::new(bucket)).await?;

    for n in 0..5 {
        anyhow::ensure!(
            engine.origin_presence(unseen(n), ANY_NAMESPACE).await == OriginPresence::Fault
        );
    }
    anyhow::ensure!(
        breakers(&engine) == Some((BreakerState::Open, BreakerState::Closed)),
        "{:?}",
        breakers(&engine)
    );

    let aligned = crate::range_pull::align_range(0, 0, object.size)?;
    let mut wire = engine
        .origin_range_wire(object.hash, ANY_NAMESPACE, &aligned)
        .await?;
    while let Some(chunk) = wire.next_chunk().await {
        chunk?;
    }
    Ok(())
}

/// The `.meta` read of a range open is a paid read: its failure opens the
/// range breaker, and an open presence breaker does not stop it.
#[tokio::test]
async fn a_range_open_reads_its_header_under_the_range_breaker() -> anyhow::Result<()> {
    let mut bucket = Bucket::new(OriginKind::S3);
    bucket.missing_faults = true;
    let (engine, _tmp) = engine_over(Arc::new(bucket)).await?;
    let aligned = crate::range_pull::align_range(0, 0, 200_000)?;
    for n in 0..5 {
        anyhow::ensure!(
            engine
                .origin_range_wire(unseen(n), ANY_NAMESPACE, &aligned)
                .await
                .is_err()
        );
    }
    anyhow::ensure!(
        breakers(&engine) == Some((BreakerState::Closed, BreakerState::Open)),
        "{:?}",
        breakers(&engine)
    );
    Ok(())
}

/// A flood of unseen hashes costs an S3 root its read budget and one listing
/// per shard, and every answer stays an authoritative absence.
#[tokio::test]
async fn a_flood_costs_the_budget_and_one_listing_a_shard() -> anyhow::Result<()> {
    let bucket = Arc::new(Bucket::new(OriginKind::S3));
    let (engine, metrics, _tmp) = metered_engine_over(Arc::clone(&bucket)).await?;
    let start = Instant::now();
    for n in 0..5000 {
        anyhow::ensure!(
            engine
                .origin_presence_for_request(unseen(n), ANY_NAMESPACE)
                .await
                == OriginPresence::Absent
        );
    }
    let allowed = allowed(start.elapsed());
    anyhow::ensure!(
        bucket.reads() <= allowed,
        "{} reads, {allowed} allowed",
        bucket.reads()
    );
    anyhow::ensure!(bucket.lists() <= 256, "{} listings", bucket.lists());
    anyhow::ensure!(metrics.origin_presence_listed_absent.get() == 5000 - bucket.reads());
    anyhow::ensure!(metrics.origin_presence_budget_refusals.get() == 0);
    Ok(())
}

/// Published content the node has never read still answers during a flood.
#[tokio::test]
async fn a_published_hash_answers_during_a_flood() -> anyhow::Result<()> {
    let bucket = Arc::new(Bucket::new(OriginKind::S3));
    let object = bucket.publish("blob.bin", &[7u8; 10_000])?;
    let (engine, _tmp) = engine_over(Arc::clone(&bucket)).await?;
    engine.spend_presence_budget(HOUR);
    flood(&engine, 0, 1000).await;
    anyhow::ensure!(bucket.reads() == 0, "{} reads", bucket.reads());
    anyhow::ensure!(
        engine
            .origin_presence_for_request(object.hash, ANY_NAMESPACE)
            .await
            == OriginPresence::Present(object.size)
    );
    Ok(())
}

/// With no flood, a hash published a moment ago answers from its own `.meta`
/// and the bucket is never listed.
#[tokio::test]
async fn new_content_answers_at_once_within_the_budget() -> anyhow::Result<()> {
    let bucket = Arc::new(Bucket::new(OriginKind::S3));
    let (engine, _tmp) = engine_over(Arc::clone(&bucket)).await?;
    flood(&engine, 0, 100).await;
    let object = bucket.publish("blob.bin", &[7u8; 10_000])?;
    anyhow::ensure!(
        engine
            .origin_presence_for_request(object.hash, ANY_NAMESPACE)
            .await
            == OriginPresence::Present(object.size)
    );
    anyhow::ensure!(bucket.lists() == 0, "{} listings", bucket.lists());
    Ok(())
}

/// A root with no listing refuses past the budget with no read. The refusal
/// is not an absence, opens no breaker, and does not outlast the shortage.
#[tokio::test]
async fn a_root_that_cannot_list_refuses_past_the_budget() -> anyhow::Result<()> {
    let bucket = Arc::new(Bucket::new(OriginKind::Http));
    let (engine, metrics, _tmp) = metered_engine_over(Arc::clone(&bucket)).await?;
    let start = Instant::now();
    let mut refused = None;
    for n in 0..1000 {
        match engine
            .origin_presence_for_request(unseen(n), ANY_NAMESPACE)
            .await
        {
            OriginPresence::Absent => {}
            OriginPresence::OverBudget => refused = Some(unseen(n)),
            other => anyhow::bail!("{other:?}"),
        }
    }
    let refused = refused.ok_or_else(|| anyhow::anyhow!("nothing was refused"))?;
    let allowed = allowed(start.elapsed());
    anyhow::ensure!(
        bucket.reads() <= allowed,
        "{} reads, {allowed} allowed",
        bucket.reads()
    );
    anyhow::ensure!(metrics.origin_presence_budget_refusals.get() == 1000 - bucket.reads());
    anyhow::ensure!(breakers(&engine) == Some((BreakerState::Closed, BreakerState::Closed)));

    // Well inside the fault TTL, so a memoised refusal would still stand.
    tokio::time::sleep(Duration::from_millis(200)).await;
    anyhow::ensure!(
        engine
            .origin_presence_for_request(refused, ANY_NAMESPACE)
            .await
            == OriginPresence::Absent,
        "the refused hash is read once the budget allows"
    );
    Ok(())
}

/// A hash the node holds, in its store or its origin-held index, is worth a
/// read even when the budget is spent and the root cannot list.
#[tokio::test]
async fn held_content_answers_past_the_budget() -> anyhow::Result<()> {
    let bucket = Arc::new(Bucket::new(OriginKind::Http));
    let stored = [7u8; 10_000];
    let in_store = bucket.publish("stored.bin", &stored)?;
    let pinned = bucket.publish("pinned.bin", &[8u8; 10_000])?;
    let stranger = bucket.publish("stranger.bin", &[9u8; 10_000])?;
    let (engine, _tmp) = engine_over(Arc::clone(&bucket)).await?;
    engine.insert_blob(Bytes::copy_from_slice(&stored)).await?;
    engine.set_pinned(&PinnedHashes::new([from_store_hash(pinned.hash)].into()));
    engine.rescan_origins().await;
    engine.spend_presence_budget(HOUR);

    for object in [&in_store, &pinned] {
        anyhow::ensure!(
            engine
                .origin_presence_for_request(object.hash, ANY_NAMESPACE)
                .await
                == OriginPresence::Present(object.size)
        );
    }
    anyhow::ensure!(
        engine
            .origin_presence_for_request(stranger.hash, ANY_NAMESPACE)
            .await
            == OriginPresence::OverBudget,
        "a hash the node does not know is refused"
    );
    Ok(())
}

/// Held content does not wait for a listing, so one that hangs refuses only
/// hashes the node does not know.
#[tokio::test]
async fn held_content_does_not_wait_for_a_listing() -> anyhow::Result<()> {
    let mut bucket = Bucket::new(OriginKind::S3);
    bucket.list_delay = Some(Duration::from_secs(60));
    let data = [7u8; 10_000];
    let object = bucket.publish("stored.bin", &data)?;
    let (engine, _tmp) = engine_over(Arc::new(bucket)).await?;
    engine.insert_blob(Bytes::copy_from_slice(&data)).await?;
    engine.spend_presence_budget(HOUR);
    engine.set_origin_probe_config(OriginProbePolicy {
        timeout: Duration::from_millis(500),
        ..OriginProbePolicy::default()
    });
    anyhow::ensure!(
        engine
            .origin_presence_for_request(object.hash, ANY_NAMESPACE)
            .await
            == OriginPresence::Present(object.size)
    );
    Ok(())
}

/// The node's own reads take nothing from the budget and are never refused.
#[tokio::test]
async fn the_nodes_own_reads_are_not_budgeted() -> anyhow::Result<()> {
    let bucket = Arc::new(Bucket::new(OriginKind::Http));
    let (engine, _tmp) = engine_over(Arc::clone(&bucket)).await?;
    for n in 0..500 {
        anyhow::ensure!(
            engine.origin_presence(unseen(n), ANY_NAMESPACE).await == OriginPresence::Absent
        );
    }
    anyhow::ensure!(bucket.reads() == 500);
    flood(&engine, 1000, 150).await;
    anyhow::ensure!(bucket.reads() == 650, "{} reads", bucket.reads());
    Ok(())
}

/// A filesystem read costs nothing, so a filesystem root has no budget.
#[tokio::test]
async fn a_filesystem_root_is_not_budgeted() -> anyhow::Result<()> {
    let bucket = Arc::new(Bucket::new(OriginKind::Filesystem));
    let (engine, _tmp) = engine_over(Arc::clone(&bucket)).await?;
    anyhow::ensure!(flood(&engine, 0, 500).await == Some(OriginPresence::Absent));
    anyhow::ensure!(bucket.reads() == 500, "{} reads", bucket.reads());
    Ok(())
}

/// A walk that waits out its ceiling on a listing refuses, and neither the
/// wait nor the read it left no time for counts against a breaker.
#[tokio::test]
async fn a_slow_listing_refuses_and_charges_no_breaker() -> anyhow::Result<()> {
    let mut bucket = Bucket::new(OriginKind::S3);
    bucket.list_delay = Some(Duration::from_secs(5));
    let (engine, metrics, _tmp) = metered_engine_over(Arc::new(bucket)).await?;
    engine.spend_presence_budget(HOUR);
    engine.set_origin_probe_config(OriginProbePolicy {
        timeout: Duration::from_millis(5),
        ..OriginProbePolicy::default()
    });
    anyhow::ensure!(flood(&engine, 0, 20).await == Some(OriginPresence::OverBudget));
    anyhow::ensure!(metrics.origin_presence_budget_refusals.get() == 20);
    anyhow::ensure!(breakers(&engine) == Some((BreakerState::Closed, BreakerState::Closed)));
    Ok(())
}

/// A root a reload keeps keeps its spent budget.
#[tokio::test]
async fn a_kept_root_keeps_its_budget() -> anyhow::Result<()> {
    let bucket = Arc::new(Bucket::new(OriginKind::Http));
    let (engine, _tmp) = engine_over(Arc::clone(&bucket)).await?;
    engine.spend_presence_budget(HOUR);
    let mut kept = root(bucket as Arc<dyn Origin>);
    kept.namespaces.push(crate::test_util::namespace(9));
    let swap = engine.set_origins(vec![kept]);
    anyhow::ensure!(swap.kept == 1, "{swap:?}");
    anyhow::ensure!(flood(&engine, 0, 1).await == Some(OriginPresence::OverBudget));
    Ok(())
}

/// A read that had to wait for a listing had less than the whole ceiling, so
/// its overrun does not count against the breaker.
#[tokio::test]
async fn a_read_after_a_listing_is_not_charged() -> anyhow::Result<()> {
    let mut bucket = Bucket::new(OriginKind::S3);
    bucket.list_delay = Some(Duration::from_millis(50));
    bucket.read_delay = Duration::from_millis(400);
    let object = bucket.publish("blob.bin", &[7u8; 10_000])?;
    let tmp = tempfile::tempdir()?;
    let engine = CacheEngine::open_full(
        tmp.path(),
        vec![root(Arc::new(bucket))],
        64,
        PinnedHashes::empty(),
        RetryPolicy::default(),
        CircuitBreakerPolicy {
            enabled: true,
            failure_threshold: 1,
            cooldown_ms: 600_000,
            half_open_max_calls: 1,
        },
        None,
        Duration::ZERO,
    )
    .await?;
    engine.spend_presence_budget(HOUR);
    engine.set_origin_probe_config(OriginProbePolicy {
        timeout: Duration::from_millis(200),
        ..OriginProbePolicy::default()
    });
    anyhow::ensure!(
        engine
            .origin_presence_for_request(object.hash, ANY_NAMESPACE)
            .await
            == OriginPresence::OverBudget,
        "the listing took the read's time, which says nothing about the origin"
    );
    anyhow::ensure!(breakers(&engine) == Some((BreakerState::Closed, BreakerState::Closed)));
    anyhow::ensure!(
        engine
            .memoised_presence(object.hash, ANY_NAMESPACE, false)
            .is_none()
    );
    Ok(())
}
