//! What a flood of unpaid requests can cost one remote origin root.
//!
//! Anyone can ask a node for a hash for free, and the answer for a hash the
//! presence memo does not keep is a billed read of the root's `.meta` object.
//! [`PresenceBudget`] caps those reads per root, with two budgets that spend
//! nothing of each other.
//!
//! The unseen budget is for hashes nothing says the root holds. While it
//! lasts, each unseen hash costs one read and nothing else. Once it is spent,
//! the root's listing of the hash's `.decdn/{hh}/` shard tells a published
//! hash, which is worth a read, from an unpublished one, which is absent.
//!
//! The known budget is for hashes the node holds or a listing names. It is
//! far larger, because a requester has to know real hashes to spend it, and
//! the memo answers a repeated hash. It bounds the bill of a root with more
//! blobs than the memo keeps.
//!
//! Listings are not the first resort because a store bills a list request at
//! about twelve reads, and because a listing hides content published after
//! it. So a listing stands for a time that grows with its page count, which
//! holds the rate of list requests flat for a root of any size whose listings
//! complete. One that fails part way stands for one minute, whatever it read.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use tokio::time::Instant;

use crate::Hash;
use crate::error::OriginPullError;
use crate::metrics::CacheMetrics;
use crate::origin::{MAX_META_SHARD_PAGES, Origin, OriginKind};

/// Time between two reads of unseen hashes at a root that can list, once the
/// burst is spent: 20 a second.
const READ_INTERVAL: Duration = Duration::from_millis(50);
/// The same for an HTTP root: 200 a second. It has no listing to fall back
/// on, so past its budget it refuses content it may hold.
const HTTP_READ_INTERVAL: Duration = Duration::from_millis(5);
/// Reads of unseen hashes a root that has been idle takes at once.
const READ_BURST: u32 = 200;
/// Time between two reads of hashes the node holds or a listing names, once
/// the burst is spent: 2000 a second.
const KNOWN_READ_INTERVAL: Duration = Duration::from_micros(500);
/// Reads of such hashes a root that has been idle takes at once.
const KNOWN_READ_BURST: u32 = 5000;
/// How long a listing stands for each page it took. 256 shards at one list
/// request a minute are about four requests a second for a root of any size
/// whose listings complete.
const LISTING_TTL_PER_PAGE: Duration = Duration::from_secs(60);
/// Ceiling on one listing, across all its pages.
const LISTING_TIMEOUT: Duration = Duration::from_secs(10);
/// How old a listing may be and still stand in for a refresh that failed.
/// Past it, the hashes it does not name are unknown rather than absent.
const LISTING_MAX_AGE: Duration = Duration::from_mins(15);
/// Time between two warnings of one kind about a root's listings. A flood
/// tries each of the 256 shards once a minute.
const WARN_INTERVAL: Duration = Duration::from_secs(60);

/// What a root's listing says about a hash.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Listed {
    /// The listing names the hash.
    Yes,
    /// The listing does not name the hash.
    No,
    /// There is no listing: the backend has none, the shard is too long, or
    /// the request failed.
    Unknown,
}

/// One shard's listing, or the fact that it has none, until `expires_at`.
#[derive(Debug)]
struct Listing {
    /// Sorted; `None` when the root has no listing for the shard.
    hashes: Option<Vec<Hash>>,
    /// When the request for `hashes` went out.
    listed_at: Instant,
    expires_at: Instant,
}

impl Listing {
    /// A listing that stands from now for as long as one of `pages` pages.
    fn standing(hashes: Option<Vec<Hash>>, listed_at: Instant, pages: u32) -> Self {
        Self {
            hashes,
            listed_at,
            expires_at: Instant::now() + LISTING_TTL_PER_PAGE * pages,
        }
    }

    fn has_expired(&self) -> bool {
        self.expires_at <= Instant::now()
    }

    fn answer(&self, hash: &Hash) -> Listed {
        match &self.hashes {
            Some(hashes) if hashes.binary_search(hash).is_ok() => Listed::Yes,
            Some(_) => Listed::No,
            None => Listed::Unknown,
        }
    }
}

/// Admits one warning per [`WARN_INTERVAL`] and counts the ones between.
#[derive(Debug, Default)]
struct WarnGate(Mutex<Option<(Instant, u64)>>);

impl WarnGate {
    /// The number of warnings swallowed since the last one, when this one is
    /// due.
    fn admit(&self) -> Option<u64> {
        let now = Instant::now();
        let mut last = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        match last.as_mut() {
            Some((at, swallowed)) if now.duration_since(*at) < WARN_INTERVAL => {
                *swallowed = swallowed.saturating_add(1);
                None
            }
            _ => Some(last.replace((now, 0)).map_or(0, |(_, swallowed)| swallowed)),
        }
    }
}

/// How one root's listings are reported. Each listing that fails counts, and
/// each cause has its own gate, so neither silences the other.
#[derive(Debug, Default)]
struct ListingReport {
    metrics: Option<Arc<CacheMetrics>>,
    failed: WarnGate,
    too_long: WarnGate,
}

impl ListingReport {
    /// A listing of `shard` failed with `err`. `kept_age` is the age of the
    /// listing that stands in for it.
    fn failed(
        &self,
        kind: OriginKind,
        shard: u8,
        kept_age: Option<Duration>,
        err: &OriginPullError,
    ) {
        if let Some(m) = &self.metrics {
            m.origin_presence_listing_failures.inc();
        }
        if let Some(suppressed) = self.failed.admit() {
            tracing::warn!(
                ?kind,
                shard = %format_args!("{shard:02x}"),
                ?kept_age,
                suppressed,
                error = %format_args!("{err:#}"),
                "origin `.meta` listing failed; until one succeeds, a request past the \
                 budget for unseen hashes is answered from the last listing, which hides newer \
                 content, or refused when there is none that is recent"
            );
        }
    }

    /// `shard` has no listing. An HTTP origin never lists, which is no news
    /// to its operator.
    fn too_long(&self, kind: OriginKind, shard: u8) {
        if kind == OriginKind::Http {
            return;
        }
        if let Some(suppressed) = self.too_long.admit() {
            tracing::warn!(
                ?kind,
                shard = %format_args!("{shard:02x}"),
                suppressed,
                "an origin `.meta` shard is too long to list; a request for an unseen hash past \
                 the budget for them is refused"
            );
        }
    }
}

/// The listing of one shard. A listing in progress holds the lock.
type Slot = Arc<tokio::sync::Mutex<Option<Listing>>>;

/// A budget of reads: a burst, then a rate.
#[derive(Debug)]
struct ReadBucket {
    /// Time that pays off one read.
    interval: Duration,
    /// Reads an idle bucket gives at once.
    burst: u32,
    /// When the reads taken so far are paid off at `interval` each. `None`
    /// before the first.
    paid_off_at: Mutex<Option<Instant>>,
}

impl ReadBucket {
    fn new(interval: Duration, burst: u32) -> Self {
        Self {
            interval,
            burst,
            paid_off_at: Mutex::default(),
        }
    }

    /// Take one read at `now`, or `false` when the bucket is spent.
    fn try_take(&self, now: Instant) -> bool {
        let mut paid_off_at = self
            .paid_off_at
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let from = paid_off_at.map_or(now, |at| at.max(now));
        let next = from + self.interval;
        if next.duration_since(now) > self.interval * self.burst {
            return false;
        }
        *paid_off_at = Some(next);
        true
    }

    /// Leave no read to take before `until`.
    #[cfg(any(test, feature = "test-util"))]
    fn spend(&self, until: Instant) {
        *self
            .paid_off_at
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(until + self.interval * self.burst);
    }
}

/// One root's budgets of `.meta` reads for unpaid requests, and its shard
/// listings.
#[derive(Debug)]
pub(crate) struct PresenceBudget {
    /// Reads of hashes nothing says the root holds.
    unseen: ReadBucket,
    /// Reads of hashes the node holds or a listing names.
    known: ReadBucket,
    slots: Mutex<HashMap<u8, Slot>>,
    report: Arc<ListingReport>,
}

impl PresenceBudget {
    /// The unspent budget of a root of kind `kind`.
    pub(crate) fn new(kind: OriginKind, metrics: Option<Arc<CacheMetrics>>) -> Self {
        Self {
            unseen: ReadBucket::new(
                if kind == OriginKind::Http {
                    HTTP_READ_INTERVAL
                } else {
                    READ_INTERVAL
                },
                READ_BURST,
            ),
            known: ReadBucket::new(KNOWN_READ_INTERVAL, KNOWN_READ_BURST),
            slots: Mutex::default(),
            report: Arc::new(ListingReport {
                metrics,
                ..ListingReport::default()
            }),
        }
    }

    /// Take one read of an unseen hash at `now`, or `false` when that budget
    /// is spent.
    pub(crate) fn take_unseen(&self, now: Instant) -> bool {
        self.unseen.try_take(now)
    }

    /// Take one read of a hash the node holds or a listing names at `now`, or
    /// `false` when that budget is spent.
    pub(crate) fn take_known(&self, now: Instant) -> bool {
        self.known.try_take(now)
    }

    /// Leave no read of an unseen hash to take before `until`.
    #[cfg(any(test, feature = "test-util"))]
    pub(crate) fn spend_unseen(&self, until: Instant) {
        self.unseen.spend(until);
    }

    /// Leave no read of a known hash to take before `until`.
    #[cfg(any(test, feature = "test-util"))]
    pub(crate) fn spend_known(&self, until: Instant) {
        self.known.spend(until);
    }

    /// What the standing listing of `hash`'s shard says, or `None` when
    /// there is none and [`Self::listed`] would have to wait for one.
    pub(crate) fn standing(&self, hash: &Hash) -> Option<Listed> {
        let slot = self.slot(shard_of(hash));
        let held = slot.try_lock().ok()?;
        let listing = held.as_ref().filter(|l| !l.has_expired())?;
        Some(listing.answer(hash))
    }

    /// Whether `origin`'s listing names `hash`, from the standing listing of
    /// its shard or a fresh one.
    ///
    /// One listing of a shard runs at a time, and concurrent callers wait for
    /// it. It runs as its own task, so a caller that stops waiting does not
    /// throw away the pages already read.
    pub(crate) async fn listed(&self, origin: &Arc<dyn Origin>, hash: Hash) -> Listed {
        let shard = shard_of(&hash);
        let mut held = self.slot(shard).lock_owned().await;
        if held.as_ref().is_none_or(Listing::has_expired) {
            let origin = Arc::clone(origin);
            let report = Arc::clone(&self.report);
            // The task owns the lock until the listing stands. Should the
            // backend panic, the slot already holds "no listing" for a
            // minute, so the panic is not repeated on every request.
            let listing = tokio::spawn(async move {
                let last = held.replace(Listing::standing(None, Instant::now(), 1));
                *held = Some(list(&*origin, shard, last, &report).await);
                held
            });
            match listing.await {
                Ok(done) => held = done,
                Err(err) => {
                    if err.is_panic() {
                        tracing::error!(
                            shard = %format_args!("{shard:02x}"),
                            error = %err,
                            "the task listing an origin's `.meta` shard panicked"
                        );
                    }
                    return Listed::Unknown;
                }
            }
        }
        held.as_ref()
            .map_or(Listed::Unknown, |listing| listing.answer(&hash))
    }

    fn slot(&self, shard: u8) -> Slot {
        let mut slots = self.slots.lock().unwrap_or_else(PoisonError::into_inner);
        Arc::clone(slots.entry(shard).or_default())
    }
}

/// The shard of `hash`: its first byte, the `{hh}` of its `.meta` key.
fn shard_of(hash: &Hash) -> u8 {
    hash.as_bytes().first().copied().unwrap_or_default()
}

/// List `shard` of `origin`, in place of the expired listing `last`.
///
/// A listing that fails leaves `last` standing for one page's time, up to
/// [`LISTING_MAX_AGE`]: it misses only what was published since, where no
/// listing refuses the whole shard. The same time keeps a backend that
/// refuses list requests from being asked on every request. A shard too long
/// to list costs a full set of pages to find out, so that answer stands as
/// long as they would.
async fn list(
    origin: &dyn Origin,
    shard: u8,
    last: Option<Listing>,
    report: &ListingReport,
) -> Listing {
    let start = Instant::now();
    let listed = tokio::time::timeout(LISTING_TIMEOUT, origin.list_meta_shard(shard))
        .await
        .unwrap_or_else(|_| {
            Err(OriginPullError::Transient(anyhow::anyhow!(
                "the listing overran {LISTING_TIMEOUT:?}"
            )))
        });
    let kind = origin.kind();
    match listed {
        Ok(Some(found)) => {
            let mut hashes = found.hashes;
            hashes.sort_unstable();
            tracing::debug!(
                ?kind,
                shard = %format_args!("{shard:02x}"),
                pages = found.pages,
                hashes = hashes.len(),
                elapsed = ?start.elapsed(),
                "listed an origin .meta shard"
            );
            Listing::standing(Some(hashes), start, found.pages.max(1))
        }
        Ok(None) => {
            report.too_long(kind, shard);
            Listing::standing(None, start, MAX_META_SHARD_PAGES)
        }
        Err(err) => {
            let age = |l: &Listing| start.duration_since(l.listed_at);
            let kept = last.filter(|l| l.hashes.is_some() && age(l) < LISTING_MAX_AGE);
            report.failed(kind, shard, kept.as_ref().map(age), &err);
            match kept {
                Some(l) => Listing::standing(l.hashes, l.listed_at, 1),
                None => Listing::standing(None, start, 1),
            }
        }
    }
}

#[cfg(test)]
mod tests;
