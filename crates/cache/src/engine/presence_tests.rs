//! What an unpaid presence read can cost an origin root: the breaker it
//! counts against, and the budget and listings that answer a flood of unseen
//! hashes ([`crate::presence_budget`]).

use super::*;
use crate::circuit_breaker::BreakerState;
use crate::error::OriginPullError;
use crate::origin::{MetaShard, OriginRangeFetch, OriginRangeRequest};
use crate::test_util::{MetaObject, meta_object, namespace, object_prefix, object_range, root};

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
    engine_with(vec![root(origin)], CircuitBreakerPolicy::default()).await
}

async fn engine_with(
    roots: Vec<OriginRoot>,
    breaker: CircuitBreakerPolicy,
) -> anyhow::Result<(CacheEngine, Arc<CacheMetrics>, tempfile::TempDir)> {
    let tmp = tempfile::tempdir()?;
    let metrics = Arc::new(CacheMetrics::default());
    let engine = CacheEngine::open_full(
        tmp.path(),
        roots,
        64,
        PinnedHashes::empty(),
        RetryPolicy::default(),
        breaker,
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

/// A breaker that one failure opens for good.
const ONE_STRIKE: CircuitBreakerPolicy = CircuitBreakerPolicy {
    enabled: true,
    failure_threshold: 1,
    cooldown_ms: 600_000,
    half_open_max_calls: 1,
};

/// Set the ceiling on a whole walk.
fn set_ceiling(engine: &CacheEngine, timeout: Duration) {
    engine.set_origin_probe_config(OriginProbePolicy {
        timeout,
        ..OriginProbePolicy::default()
    });
}

/// `bucket` as a root of the namespaces `ids`.
fn root_of(bucket: &Arc<Bucket>, ids: &[u64]) -> OriginRoot {
    let mut root = root(Arc::clone(bucket) as Arc<dyn Origin>);
    root.namespaces = ids
        .iter()
        .map(|n| crate::test_util::namespace(*n))
        .collect();
    root
}

/// The presence breaker of each root, in order.
fn presence_breakers(engine: &CacheEngine) -> Vec<BreakerState> {
    let roots = engine.inner.origins.load();
    roots.iter().map(|l| l.presence_breaker.state()).collect()
}

/// Long enough that no budget refills inside a test.
const HOUR: Duration = Duration::from_secs(3600);

/// The most reads a root that earns `rate` a second allows over `elapsed`,
/// from idle.
fn allowed(rate: u64, elapsed: Duration) -> u64 {
    200 + rate * (elapsed.as_secs() + 1)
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
    let allowed = allowed(20, start.elapsed());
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
    spend_unseen_budget(&engine);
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

/// Spend the one root's budget for unseen hashes.
fn spend_unseen_budget(engine: &CacheEngine) {
    for live in engine.inner.origins.load().iter() {
        live.budget.spend_unseen(tokio::time::Instant::now() + HOUR);
    }
}

/// Spend the one root's budget for hashes the node holds or a listing names.
fn spend_known_budget(engine: &CacheEngine) {
    for live in engine.inner.origins.load().iter() {
        live.budget.spend_known(tokio::time::Instant::now() + HOUR);
    }
}

/// A hash the listing names spends the known budget: past it the root refuses
/// with no read, and the refusal is neither an absence nor memoised.
#[tokio::test]
async fn listed_hashes_stop_at_the_known_budget() -> anyhow::Result<()> {
    let bucket = Arc::new(Bucket::new(OriginKind::S3));
    let object = bucket.publish("blob.bin", &[7u8; 10_000])?;
    let (engine, metrics, _tmp) = metered_engine_over(Arc::clone(&bucket)).await?;
    spend_unseen_budget(&engine);
    spend_known_budget(&engine);
    let ask = || engine.origin_presence_for_request(object.hash, ANY_NAMESPACE);
    anyhow::ensure!(ask().await == OriginPresence::OverBudget);
    anyhow::ensure!(bucket.reads() == 0, "{} reads", bucket.reads());
    anyhow::ensure!(metrics.origin_presence_known_budget_refusals.get() == 1);
    anyhow::ensure!(metrics.origin_presence_budget_refusals.get() == 0);
    anyhow::ensure!(
        engine
            .memoised_presence(object.hash, ANY_NAMESPACE, false)
            .is_none()
    );
    // An unlisted hash needs no read, so it still answers.
    anyhow::ensure!(flood(&engine, 0, 1).await == Some(OriginPresence::Absent));
    Ok(())
}

/// Held hashes stop at the known budget too, and leave unseen hashes their own
/// budget. Once the memo keeps an answer, a spent budget does not matter.
#[tokio::test]
async fn held_hashes_stop_at_the_known_budget() -> anyhow::Result<()> {
    let bucket = Arc::new(Bucket::new(OriginKind::S3));
    let read = bucket.publish("read.bin", &[7u8; 10_000])?;
    let unread = bucket.publish("unread.bin", &[8u8; 10_000])?;
    let (engine, metrics, _tmp) = metered_engine_over(Arc::clone(&bucket)).await?;
    let held = [read.hash, unread.hash].map(from_store_hash);
    engine.set_pinned(&PinnedHashes::new(held.into_iter().collect()));
    let ask = |hash| engine.origin_presence_for_request(hash, ANY_NAMESPACE);
    anyhow::ensure!(ask(read.hash).await == OriginPresence::Present(read.size));

    spend_known_budget(&engine);
    anyhow::ensure!(ask(read.hash).await == OriginPresence::Present(read.size));
    anyhow::ensure!(ask(unread.hash).await == OriginPresence::OverBudget);
    anyhow::ensure!(bucket.reads() == 1, "{} reads", bucket.reads());
    anyhow::ensure!(metrics.origin_presence_known_budget_refusals.get() == 1);
    anyhow::ensure!(metrics.origin_presence_budget_refusals.get() == 0);
    flood(&engine, 0, 100).await;
    anyhow::ensure!(bucket.reads() == 101, "{} reads", bucket.reads());
    anyhow::ensure!(bucket.lists() == 0, "{} listings", bucket.lists());
    Ok(())
}

/// The walk that finds the namespaces to attest a held hash in spends the
/// known budget when it runs for a request, and nothing when the node runs it
/// for itself.
#[tokio::test]
async fn a_requests_namespace_walk_spends_the_known_budget() -> anyhow::Result<()> {
    let bucket = Arc::new(Bucket::new(OriginKind::S3));
    let object = bucket.publish("blob.bin", &[7u8; 10_000])?;
    let (engine, metrics, _tmp) = metered_engine_over(Arc::clone(&bucket)).await?;
    engine.set_pinned(&PinnedHashes::new(
        std::iter::once(from_store_hash(object.hash)).collect(),
    ));
    spend_known_budget(&engine);
    let asked = engine
        .origin_namespaces_holding_for_request(object.hash)
        .await;
    anyhow::ensure!(asked.is_empty(), "{asked:?}");
    anyhow::ensure!(bucket.reads() == 0, "{} reads", bucket.reads());
    anyhow::ensure!(metrics.origin_presence_known_budget_refusals.get() == 1);
    anyhow::ensure!(engine.origin_namespaces_holding(object.hash).await == vec![namespace(1)]);
    anyhow::ensure!(bucket.reads() == 1, "{} reads", bucket.reads());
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
    let allowed = allowed(200, start.elapsed());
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
    spend_unseen_budget(&engine);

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
    spend_unseen_budget(&engine);
    // Far under the listing's delay, far over what the read takes.
    set_ceiling(&engine, Duration::from_secs(10));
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

/// A filesystem read costs nothing, so a filesystem root has no budget for
/// held or unseen hashes.
#[tokio::test]
async fn a_filesystem_root_is_not_budgeted() -> anyhow::Result<()> {
    let bucket = Arc::new(Bucket::new(OriginKind::Filesystem));
    let (engine, _tmp) = engine_over(Arc::clone(&bucket)).await?;
    engine.set_pinned(&PinnedHashes::new(
        [from_store_hash(unseen(0))].into_iter().collect(),
    ));
    spend_unseen_budget(&engine);
    spend_known_budget(&engine);
    anyhow::ensure!(flood(&engine, 0, 500).await == Some(OriginPresence::Absent));
    anyhow::ensure!(bucket.reads() == 500, "{} reads", bucket.reads());
    Ok(())
}

/// A walk that waits out its ceiling on a listing refuses with no read, and
/// the wait counts against no breaker.
#[tokio::test]
async fn a_slow_listing_refuses_and_charges_no_breaker() -> anyhow::Result<()> {
    let mut bucket = Bucket::new(OriginKind::S3);
    bucket.list_delay = Some(Duration::from_secs(5));
    let (engine, metrics, _tmp) = metered_engine_over(Arc::new(bucket)).await?;
    spend_unseen_budget(&engine);
    set_ceiling(&engine, Duration::from_millis(5));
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
    spend_unseen_budget(&engine);
    let mut kept = root(bucket as Arc<dyn Origin>);
    kept.namespaces.push(crate::test_util::namespace(9));
    let swap = engine.set_origins(vec![kept]);
    anyhow::ensure!(swap.kept == 1, "{swap:?}");
    anyhow::ensure!(flood(&engine, 0, 1).await == Some(OriginPresence::OverBudget));
    Ok(())
}

/// A read that had to wait for a listing had less than the whole ceiling, so
/// its overrun does not count against the breaker. It counts as a refusal,
/// and is not memoised.
#[tokio::test]
async fn a_read_after_a_listing_is_not_charged() -> anyhow::Result<()> {
    let mut bucket = Bucket::new(OriginKind::S3);
    bucket.list_delay = Some(Duration::from_millis(50));
    bucket.read_delay = Duration::from_secs(60);
    let object = bucket.publish("blob.bin", &[7u8; 10_000])?;
    let bucket = Arc::new(bucket);
    let roots = vec![root(Arc::clone(&bucket) as Arc<dyn Origin>)];
    let (engine, metrics, _tmp) = engine_with(roots, ONE_STRIKE).await?;
    spend_unseen_budget(&engine);
    set_ceiling(&engine, Duration::from_secs(1));
    anyhow::ensure!(
        engine
            .origin_presence_for_request(object.hash, ANY_NAMESPACE)
            .await
            == OriginPresence::OverBudget,
        "the listing took the read's time, which says nothing about the origin"
    );
    anyhow::ensure!(bucket.reads() == 1, "the walk never reached the read");
    anyhow::ensure!(metrics.origin_presence_budget_refusals.get() == 1);
    anyhow::ensure!(breakers(&engine) == Some((BreakerState::Closed, BreakerState::Closed)));
    anyhow::ensure!(
        engine
            .memoised_presence(object.hash, ANY_NAMESPACE, false)
            .is_none()
    );
    Ok(())
}

/// A listing that already stands takes no time, so a read that stalls behind
/// it is the origin's fault: charged to the breaker and memoised.
#[tokio::test]
async fn a_stall_behind_a_standing_listing_is_a_fault() -> anyhow::Result<()> {
    let mut bucket = Bucket::new(OriginKind::S3);
    bucket.read_delay = Duration::from_secs(60);
    let object = bucket.publish("blob.bin", &[7u8; 10_000])?;
    let roots = vec![root(Arc::new(bucket) as Arc<dyn Origin>)];
    let (engine, metrics, _tmp) = engine_with(roots, ONE_STRIKE).await?;
    spend_unseen_budget(&engine);
    set_ceiling(&engine, Duration::from_millis(500));
    let same_shard = (0..10_000)
        .map(unseen)
        .find(|h| h.as_bytes().first() == object.hash.as_bytes().first())
        .ok_or_else(|| anyhow::anyhow!("no hash in the shard"))?;
    anyhow::ensure!(
        engine
            .origin_presence_for_request(same_shard, ANY_NAMESPACE)
            .await
            == OriginPresence::Absent
    );
    let got = engine
        .origin_presence_for_request(object.hash, ANY_NAMESPACE)
        .await;
    anyhow::ensure!(got == OriginPresence::Fault, "{got:?}");
    anyhow::ensure!(breakers(&engine) == Some((BreakerState::Open, BreakerState::Closed)));
    anyhow::ensure!(metrics.origin_presence_budget_refusals.get() == 0);
    Ok(())
}

/// The time one root's listing took is gone for every later root, so an
/// overrun there is not that root's fault either.
#[tokio::test]
async fn a_listing_wait_excuses_the_roots_after_it() -> anyhow::Result<()> {
    let mut slow_to_list = Bucket::new(OriginKind::S3);
    slow_to_list.list_delay = Some(Duration::from_millis(50));
    let mut cut_short = Bucket::new(OriginKind::Filesystem);
    cut_short.read_delay = Duration::from_secs(60);
    let cut_short = Arc::new(cut_short);
    let roots = vec![
        root(Arc::new(slow_to_list) as Arc<dyn Origin>),
        root(Arc::clone(&cut_short) as Arc<dyn Origin>),
    ];
    let (engine, _metrics, _tmp) = engine_with(roots, ONE_STRIKE).await?;
    spend_unseen_budget(&engine);
    set_ceiling(&engine, Duration::from_secs(1));
    let got = engine
        .origin_presence_for_request(unseen(1), ANY_NAMESPACE)
        .await;
    anyhow::ensure!(got == OriginPresence::OverBudget, "{got:?}");
    anyhow::ensure!(cut_short.reads() == 1);
    anyhow::ensure!(presence_breakers(&engine) == [BreakerState::Closed, BreakerState::Closed]);
    anyhow::ensure!(
        engine
            .memoised_presence(unseen(1), ANY_NAMESPACE, false)
            .is_none()
    );
    Ok(())
}

/// Reads of content the node holds take nothing from the unseen budget, so
/// steady demand for cached blobs never costs an unseen one its read.
#[tokio::test]
async fn held_content_spends_no_unseen_budget() -> anyhow::Result<()> {
    let bucket = Arc::new(Bucket::new(OriginKind::S3));
    let (engine, _tmp) = engine_over(Arc::clone(&bucket)).await?;
    let held: HashSet<_> = (0..1000).map(|n| from_store_hash(unseen(n))).collect();
    engine.set_pinned(&PinnedHashes::new(held));
    flood(&engine, 0, 1000).await;
    flood(&engine, 1000, 150).await;
    anyhow::ensure!(bucket.reads() == 1150, "{} reads", bucket.reads());
    anyhow::ensure!(bucket.lists() == 0, "{} listings", bucket.lists());
    Ok(())
}

/// Each sign that the node holds a hash is enough alone: a pin, an entry of
/// the origin-held index, or part of the blob in the store.
#[tokio::test]
async fn each_sign_of_held_content_is_enough() -> anyhow::Result<()> {
    let group = crate::CHUNK_GROUP_BYTES;
    let total = 4 * group;
    let (blob_root, plaintext, outboard) = super::tests::synth_blob(usize::try_from(total)?);
    let bucket = Arc::new(Bucket::new(OriginKind::Http));
    let pinned = bucket.publish("pinned.bin", &[1u8; 10_000])?;
    let indexed = bucket.publish("indexed.bin", &[2u8; 10_000])?;
    let partial = bucket.publish("partial.bin", &plaintext)?;
    let (engine, _tmp) = engine_over(Arc::clone(&bucket)).await?;

    engine.set_pinned(&PinnedHashes::new([from_store_hash(indexed.hash)].into()));
    engine.rescan_origins().await;
    engine.set_pinned(&PinnedHashes::new([from_store_hash(pinned.hash)].into()));
    anyhow::ensure!(engine.origin_held_size(pinned.hash).is_none());
    anyhow::ensure!(engine.origin_held_size(indexed.hash).is_some());
    let (hash, ranges, bao) =
        super::tests::bao_for(blob_root, &plaintext, outboard, 0, group, total);
    anyhow::ensure!(hash == partial.hash);
    engine
        .admit_bao_stream(hash, ranges, total, bao.slice(8..), None)
        .await
        .map_err(|(_, e)| e)?;
    anyhow::ensure!(!engine.has(hash).await?, "only part of the blob is stored");
    spend_unseen_budget(&engine);

    for (sign, object) in [("pin", &pinned), ("index", &indexed), ("partial", &partial)] {
        let got = engine
            .origin_presence_for_request(object.hash, ANY_NAMESPACE)
            .await;
        anyhow::ensure!(
            got == OriginPresence::Present(object.size),
            "{sign}: {got:?}"
        );
    }
    Ok(())
}

/// A root past its budget hides nothing another root holds, and the walk is
/// an absence only when every root says so. The order of the roots does not
/// matter.
#[tokio::test]
async fn a_root_over_budget_does_not_speak_for_the_others() -> anyhow::Result<()> {
    let data = [7u8; 10_000];
    let hash = Hash::new(data);
    // The spent root either cannot list, or lists and does not name the hash.
    for (spent, holds, faults, want) in [
        (
            OriginKind::Http,
            true,
            false,
            OriginPresence::Present(10_000),
        ),
        (OriginKind::Http, false, false, OriginPresence::OverBudget),
        (OriginKind::Http, false, true, OriginPresence::OverBudget),
        (OriginKind::S3, true, false, OriginPresence::Present(10_000)),
        (OriginKind::S3, false, false, OriginPresence::Absent),
        (OriginKind::S3, false, true, OriginPresence::Fault),
    ] {
        for spent_first in [true, false] {
            // A filesystem root has no budget to spend.
            let mut other = Bucket::new(OriginKind::Filesystem);
            other.missing_faults = faults;
            if holds {
                other.publish("blob.bin", &data)?;
            }
            let mut roots = vec![
                root(Arc::new(Bucket::new(spent)) as Arc<dyn Origin>),
                root(Arc::new(other) as Arc<dyn Origin>),
            ];
            if !spent_first {
                roots.reverse();
            }
            let (engine, _metrics, _tmp) =
                engine_with(roots, CircuitBreakerPolicy::default()).await?;
            spend_unseen_budget(&engine);
            let got = engine
                .origin_presence_for_request(hash, ANY_NAMESPACE)
                .await;
            let case = format!("{spent:?} holds={holds} faults={faults} first={spent_first}");
            anyhow::ensure!(got == want, "{case}: {got:?}");
            anyhow::ensure!(
                engine
                    .memoised_presence(hash, ANY_NAMESPACE, false)
                    .is_none()
                    == (want == OriginPresence::OverBudget),
                "{case}: only a refusal is not memoised"
            );
        }
    }
    Ok(())
}

/// A flood in one namespace spends only the budgets of the roots that serve
/// it.
#[tokio::test]
async fn a_flood_spends_only_the_roots_it_reaches() -> anyhow::Result<()> {
    let flooded = Arc::new(Bucket::new(OriginKind::S3));
    let quiet = Arc::new(Bucket::new(OriginKind::S3));
    let roots = vec![root_of(&flooded, &[7]), root_of(&quiet, &[9])];
    let (engine, _metrics, _tmp) = engine_with(roots, CircuitBreakerPolicy::default()).await?;
    for n in 0..1000 {
        engine
            .origin_presence_for_request(unseen(n), crate::test_util::namespace(7))
            .await;
    }
    anyhow::ensure!(flooded.lists() > 0, "the flood spent the budget");
    for n in 0..150 {
        engine
            .origin_presence_for_request(unseen(n), crate::test_util::namespace(9))
            .await;
    }
    anyhow::ensure!((quiet.reads(), quiet.lists()) == (150, 0));
    Ok(())
}

/// A root's memoised header answers under another namespace with no read, so
/// it needs no budget.
#[tokio::test]
async fn a_memoised_header_needs_no_budget() -> anyhow::Result<()> {
    let bucket = Arc::new(Bucket::new(OriginKind::Http));
    let object = bucket.publish("blob.bin", &[7u8; 10_000])?;
    let roots = vec![root_of(&bucket, &[7, 9])];
    let (engine, _metrics, _tmp) = engine_with(roots, CircuitBreakerPolicy::default()).await?;
    for (ns, spend) in [(7, true), (9, false)] {
        let ns = crate::test_util::namespace(ns);
        let got = engine.origin_presence_for_request(object.hash, ns).await;
        anyhow::ensure!(got == OriginPresence::Present(object.size), "{got:?}");
        if spend {
            spend_unseen_budget(&engine);
        }
    }
    anyhow::ensure!(bucket.reads() == 1, "{} reads", bucket.reads());
    Ok(())
}
