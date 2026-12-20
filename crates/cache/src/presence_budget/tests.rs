use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU32, Ordering};

use bytes::Bytes;

use super::*;
use crate::error::OriginPullError;
use crate::origin::{MetaShard, OriginKind, OriginRangeFetch, OriginRangeRequest};

/// What a [`Lister`] answers.
#[derive(Debug, Clone)]
enum Answer {
    Shard(MetaShard),
    Unsupported,
    Fails,
    Panics,
}

/// An origin that only lists: `answer`, after `delay`.
#[derive(Debug)]
struct Lister {
    answer: Mutex<Answer>,
    delay: Duration,
    calls: AtomicU32,
}

impl Lister {
    fn new(answer: Answer, delay: Duration) -> Arc<Self> {
        Arc::new(Self {
            answer: Mutex::new(answer),
            delay,
            calls: AtomicU32::new(0),
        })
    }

    fn set_answer(&self, answer: Answer) {
        *self.answer.lock().unwrap_or_else(PoisonError::into_inner) = answer;
    }

    fn calls(&self) -> u32 {
        self.calls.load(Ordering::SeqCst)
    }
}

impl Origin for Lister {
    fn read_prefix(
        &self,
        _key: &str,
        _max: u64,
    ) -> Pin<Box<dyn Future<Output = Result<Option<Bytes>, OriginPullError>> + Send + '_>> {
        Box::pin(async { Ok(None) })
    }

    fn read_range(
        &self,
        _key: &str,
        _req: OriginRangeRequest,
    ) -> Pin<Box<dyn Future<Output = Result<OriginRangeFetch, OriginPullError>> + Send + '_>> {
        Box::pin(async { Ok(OriginRangeFetch::NotFound) })
    }

    fn list_meta_shard(
        &self,
        _shard: u8,
    ) -> Pin<Box<dyn Future<Output = Result<Option<MetaShard>, OriginPullError>> + Send + '_>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            tokio::time::sleep(self.delay).await;
            let answer = self
                .answer
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone();
            match answer {
                Answer::Shard(shard) => Ok(Some(shard)),
                Answer::Unsupported => Ok(None),
                Answer::Fails => Err(OriginPullError::Permanent(anyhow::anyhow!("refused"))),
                Answer::Panics => std::panic::resume_unwind(Box::new("lister")),
            }
        })
    }

    fn kind(&self) -> OriginKind {
        OriginKind::S3
    }
}

/// The `n`th hash of shard `shard`.
fn hash(shard: u8, n: u8) -> Hash {
    let mut bytes = [n; 32];
    if let Some(first) = bytes.first_mut() {
        *first = shard;
    }
    Hash::from_bytes(bytes)
}

fn shard_with(hashes: &[Hash], pages: u32) -> Answer {
    Answer::Shard(MetaShard {
        hashes: hashes.to_vec(),
        pages,
    })
}

fn s3_budget() -> PresenceBudget {
    PresenceBudget::new(OriginKind::S3, None)
}

fn as_origin(lister: &Arc<Lister>) -> Arc<dyn Origin> {
    Arc::clone(lister) as Arc<dyn Origin>
}

/// An idle root takes the burst at once, then one read per interval, and
/// idle time never buys more than the burst.
#[tokio::test(start_paused = true)]
async fn the_budget_is_a_burst_then_a_rate() {
    let budget = s3_budget();
    let take = |at| (0..1000).filter(|_| budget.take_unseen(at)).count();
    let start = Instant::now();
    assert_eq!(take(start), 200);
    assert_eq!(take(start + Duration::from_millis(49)), 0);
    assert_eq!(take(start + Duration::from_secs(1)), 20);
    assert_eq!(take(start + Duration::from_secs(3600)), 200);
}

/// An HTTP root has no listing to fall back on, so it earns reads ten times
/// as fast, from the same burst.
#[tokio::test(start_paused = true)]
async fn an_http_root_earns_reads_faster() {
    let budget = PresenceBudget::new(OriginKind::Http, None);
    let take = |at| (0..1000).filter(|_| budget.take_unseen(at)).count();
    let start = Instant::now();
    assert_eq!(take(start), 200);
    assert_eq!(take(start + Duration::from_millis(500)), 100);
    assert_eq!(take(start + Duration::from_secs(3600)), 200);
}

/// Reads of known hashes have their own budget, the same for a root of any
/// kind, and neither budget spends the other.
#[tokio::test(start_paused = true)]
async fn known_hashes_have_a_larger_budget_of_their_own() {
    for kind in [OriginKind::S3, OriginKind::Http] {
        let budget = PresenceBudget::new(kind, None);
        let take = |at| (0..10_000).filter(|_| budget.take_known(at)).count();
        let start = Instant::now();
        assert_eq!(take(start), 5000);
        assert_eq!(
            (0..1000).filter(|_| budget.take_unseen(start)).count(),
            200,
            "spent known reads leave the unseen budget whole"
        );
        assert_eq!(take(start + Duration::from_secs(1)), 2000);
        budget.spend_unseen(start + Duration::from_secs(7200));
        assert_eq!(take(start + Duration::from_secs(3600)), 5000);
    }
}

/// Only a listing that already stands answers without a wait.
#[tokio::test(start_paused = true)]
async fn a_standing_listing_answers_at_once() {
    let lister = Lister::new(shard_with(&[hash(1, 1)], 1), Duration::ZERO);
    let origin = as_origin(&lister);
    let budget = s3_budget();
    assert_eq!(budget.standing(&hash(1, 1)), None);
    budget.listed(&origin, hash(1, 1)).await;
    assert_eq!(budget.standing(&hash(1, 1)), Some(Listed::Yes));
    assert_eq!(budget.standing(&hash(1, 2)), Some(Listed::No));
    assert_eq!(budget.standing(&hash(2, 1)), None);
    tokio::time::advance(Duration::from_secs(61)).await;
    assert_eq!(budget.standing(&hash(1, 1)), None);
}

/// Every failed listing counts, and a flood over every shard warns once a
/// minute with the number it swallowed.
#[tokio::test(start_paused = true)]
async fn failed_listings_all_count_and_warn_once_a_minute() {
    let metrics = Arc::new(CacheMetrics::default());
    let lister = Lister::new(Answer::Fails, Duration::ZERO);
    let origin = as_origin(&lister);
    let budget = PresenceBudget::new(OriginKind::S3, Some(Arc::clone(&metrics)));
    for shard in 0..=255 {
        budget.listed(&origin, hash(shard, 1)).await;
    }
    assert_eq!(metrics.origin_presence_listing_failures.get(), 256);
    assert_eq!(budget.report.failed.admit(), None, "inside the minute");
    tokio::time::advance(Duration::from_secs(61)).await;
    assert_eq!(budget.report.failed.admit(), Some(256));
}

/// A backend that panics stands as no listing, like one that fails, so it is
/// not asked again on every request.
#[tokio::test(start_paused = true)]
async fn a_listing_that_panics_stands_as_none() {
    let lister = Lister::new(Answer::Panics, Duration::ZERO);
    let origin = as_origin(&lister);
    let budget = s3_budget();
    for n in 0..20 {
        assert_eq!(budget.listed(&origin, hash(1, n)).await, Listed::Unknown);
    }
    assert_eq!(lister.calls(), 1);
}

/// A listing answers every hash of its shard, and only its shard.
#[tokio::test(start_paused = true)]
async fn one_listing_answers_its_whole_shard() {
    let lister = Lister::new(shard_with(&[hash(1, 1)], 1), Duration::ZERO);
    let origin = as_origin(&lister);
    let budget = s3_budget();
    assert_eq!(budget.listed(&origin, hash(1, 1)).await, Listed::Yes);
    for n in 2..50 {
        assert_eq!(budget.listed(&origin, hash(1, n)).await, Listed::No);
    }
    assert_eq!(lister.calls(), 1);
    budget.listed(&origin, hash(2, 1)).await;
    assert_eq!(lister.calls(), 2, "another shard is another listing");
}

/// A backend lists in any order, and every hash it names is found.
#[tokio::test(start_paused = true)]
async fn a_listing_in_any_order_finds_every_hash() {
    let hashes = [5, 1, 4, 2, 3].map(|n| hash(1, n));
    let lister = Lister::new(shard_with(&hashes, 1), Duration::ZERO);
    let origin = as_origin(&lister);
    let budget = s3_budget();
    for hash in hashes {
        assert_eq!(budget.listed(&origin, hash).await, Listed::Yes);
    }
}

/// A listing of three pages stands for three minutes, then is read again and
/// shows what was published since.
#[tokio::test(start_paused = true)]
async fn a_listing_stands_for_a_minute_a_page() {
    let lister = Lister::new(shard_with(&[], 3), Duration::ZERO);
    let origin = as_origin(&lister);
    let budget = s3_budget();
    assert_eq!(budget.listed(&origin, hash(1, 1)).await, Listed::No);
    lister.set_answer(shard_with(&[hash(1, 1)], 3));
    tokio::time::advance(Duration::from_secs(179)).await;
    assert_eq!(budget.listed(&origin, hash(1, 1)).await, Listed::No);
    tokio::time::advance(Duration::from_secs(2)).await;
    assert_eq!(budget.listed(&origin, hash(1, 1)).await, Listed::Yes);
    assert_eq!(lister.calls(), 2);
}

/// A backend that refuses to list is asked once a minute.
#[tokio::test(start_paused = true)]
async fn a_failed_listing_is_unknown_and_stands_for_a_minute() {
    let lister = Lister::new(Answer::Fails, Duration::ZERO);
    let origin = as_origin(&lister);
    let budget = s3_budget();
    for n in 0..20 {
        assert_eq!(budget.listed(&origin, hash(1, n)).await, Listed::Unknown);
    }
    assert_eq!(lister.calls(), 1);
    tokio::time::advance(Duration::from_secs(61)).await;
    assert_eq!(budget.listed(&origin, hash(1, 1)).await, Listed::Unknown);
    assert_eq!(lister.calls(), 2);
}

/// A shard too long to list costs a full set of pages to find out, so that
/// answer stands as long as a listing of that many pages.
#[tokio::test(start_paused = true)]
async fn a_shard_too_long_to_list_is_not_listed_every_minute() {
    let lister = Lister::new(Answer::Unsupported, Duration::ZERO);
    let origin = as_origin(&lister);
    let budget = s3_budget();
    assert_eq!(budget.listed(&origin, hash(1, 1)).await, Listed::Unknown);
    tokio::time::advance(Duration::from_secs(479)).await;
    assert_eq!(budget.listed(&origin, hash(1, 1)).await, Listed::Unknown);
    assert_eq!(lister.calls(), 1);
    tokio::time::advance(Duration::from_secs(2)).await;
    budget.listed(&origin, hash(1, 1)).await;
    assert_eq!(lister.calls(), 2);
}

/// A refresh that fails keeps the listing it was to replace, and tries again
/// a minute later.
#[tokio::test(start_paused = true)]
async fn a_failed_refresh_keeps_the_last_listing() {
    let lister = Lister::new(shard_with(&[hash(1, 1)], 1), Duration::ZERO);
    let origin = as_origin(&lister);
    let budget = s3_budget();
    assert_eq!(budget.listed(&origin, hash(1, 1)).await, Listed::Yes);
    lister.set_answer(Answer::Fails);
    tokio::time::advance(Duration::from_secs(61)).await;
    assert_eq!(budget.listed(&origin, hash(1, 1)).await, Listed::Yes);
    assert_eq!(budget.listed(&origin, hash(1, 2)).await, Listed::No);
    assert_eq!(lister.calls(), 2);
    lister.set_answer(shard_with(&[hash(1, 2)], 1));
    tokio::time::advance(Duration::from_secs(61)).await;
    assert_eq!(budget.listed(&origin, hash(1, 2)).await, Listed::Yes);
}

/// Refreshes that keep failing do not keep an old listing for ever: past its
/// maximum age it says nothing about what the root holds now.
#[tokio::test(start_paused = true)]
async fn a_failing_refresh_does_not_keep_an_old_listing() {
    let lister = Lister::new(shard_with(&[hash(1, 1)], 1), Duration::ZERO);
    let origin = as_origin(&lister);
    let budget = s3_budget();
    assert_eq!(budget.listed(&origin, hash(1, 2)).await, Listed::No);
    lister.set_answer(Answer::Fails);
    for _ in 0..14 {
        tokio::time::advance(Duration::from_secs(61)).await;
        assert_eq!(budget.listed(&origin, hash(1, 2)).await, Listed::No);
    }
    tokio::time::advance(Duration::from_secs(61)).await;
    assert_eq!(budget.listed(&origin, hash(1, 2)).await, Listed::Unknown);
}

/// Concurrent callers share one listing, and one that gives up early does not
/// stop it.
#[tokio::test(start_paused = true)]
async fn a_listing_outlives_the_caller_that_started_it() {
    let lister = Lister::new(shard_with(&[hash(1, 1)], 1), Duration::from_secs(5));
    let origin = as_origin(&lister);
    let budget = s3_budget();
    let gave_up =
        tokio::time::timeout(Duration::from_secs(2), budget.listed(&origin, hash(1, 1))).await;
    assert!(gave_up.is_err());
    let (a, b) = tokio::join!(
        budget.listed(&origin, hash(1, 1)),
        budget.listed(&origin, hash(1, 2)),
    );
    assert_eq!((a, b), (Listed::Yes, Listed::No));
    assert_eq!(lister.calls(), 1);
}

/// A listing that never ends is cut off and stands as no listing.
#[tokio::test(start_paused = true)]
async fn a_stuck_listing_is_cut_off() {
    let lister = Lister::new(shard_with(&[], 1), Duration::from_secs(3600));
    let origin = as_origin(&lister);
    let budget = s3_budget();
    let before = Instant::now();
    assert_eq!(budget.listed(&origin, hash(1, 1)).await, Listed::Unknown);
    assert!(before.elapsed() <= Duration::from_secs(11));
}
