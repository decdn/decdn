//! What a flood of unseen hashes can cost one remote origin root.
//!
//! Anyone can ask a node for a hash for free, and the answer for a hash the
//! presence memo has not seen is a billed read of the root's `.meta` object.
//! [`PresenceBudget`] caps those reads per root. While the budget lasts, each
//! unseen hash costs one read and nothing else. Once it is spent, the root's
//! listing of the hash's `.decdn/{hh}/` shard tells a published hash, which
//! is worth a read, from an unpublished one, which is absent.
//!
//! Listings are not the first resort because a store bills a list request at
//! about twelve reads, and because a listing hides content published after
//! it. So a listing stands for a time that grows with its page count, which
//! holds the rate of list requests flat for a root of any size.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use tokio::time::Instant;

use crate::Hash;
use crate::error::OriginPullError;
use crate::origin::{MAX_META_SHARD_PAGES, Origin};

/// Time between two unproven reads once the burst is spent: 20 a second.
const READ_INTERVAL: Duration = Duration::from_millis(50);
/// Unproven reads a root that has been idle takes at once.
const READ_BURST: u32 = 200;
/// How long a listing stands for each page it took. 256 shards at one list
/// request a minute are about four requests a second for a root of any size.
const LISTING_TTL_PER_PAGE: Duration = Duration::from_secs(60);
/// Ceiling on one listing, across all its pages.
const LISTING_TIMEOUT: Duration = Duration::from_secs(10);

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
    expires_at: Instant,
}

/// The listing of one shard. A listing in progress holds the lock.
type Slot = Arc<tokio::sync::Mutex<Option<Listing>>>;

/// One root's budget of unproven `.meta` reads, and its shard listings.
#[derive(Debug, Default)]
pub(crate) struct PresenceBudget {
    /// When the reads taken so far are paid off at [`READ_INTERVAL`] each.
    /// `None` before the first.
    paid_off_at: Mutex<Option<Instant>>,
    slots: Mutex<HashMap<u8, Slot>>,
}

impl PresenceBudget {
    /// Take one unproven read at `now`, or `false` when the budget is spent.
    pub(crate) fn try_take(&self, now: Instant) -> bool {
        let mut paid_off_at = self
            .paid_off_at
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let from = paid_off_at.map_or(now, |at| at.max(now));
        let next = from + READ_INTERVAL;
        if next.duration_since(now) > READ_INTERVAL * READ_BURST {
            return false;
        }
        *paid_off_at = Some(next);
        true
    }

    /// Leave no read to take before `until`.
    #[cfg(any(test, feature = "test-util"))]
    pub(crate) fn spend(&self, until: Instant) {
        *self
            .paid_off_at
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(until + READ_INTERVAL * READ_BURST);
    }

    /// Whether `origin`'s listing names `hash`, from the standing listing of
    /// its shard or a fresh one.
    ///
    /// One listing of a shard runs at a time, and concurrent callers wait for
    /// it. It runs as its own task, so a caller that stops waiting does not
    /// throw away the pages already read.
    pub(crate) async fn listed(&self, origin: &Arc<dyn Origin>, hash: Hash) -> Listed {
        let shard = hash.as_bytes().first().copied().unwrap_or_default();
        let slot = Arc::clone(
            self.slots
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .entry(shard)
                .or_default(),
        );
        let mut held = Arc::clone(&slot).lock_owned().await;
        if held.as_ref().is_none_or(|l| l.expires_at <= Instant::now()) {
            let origin = Arc::clone(origin);
            // The task owns the lock until the listing stands. It fails only
            // when the runtime shuts down or the backend panics, and leaves
            // the slot empty.
            let listing = tokio::spawn(async move {
                let last = held.take().and_then(|l| l.hashes);
                *held = Some(list(&*origin, shard, last).await);
                held
            });
            match listing.await {
                Ok(done) => held = done,
                Err(_) => return Listed::Unknown,
            }
        }
        match held.as_ref().and_then(|l| l.hashes.as_ref()) {
            Some(hashes) if hashes.binary_search(&hash).is_ok() => Listed::Yes,
            Some(_) => Listed::No,
            None => Listed::Unknown,
        }
    }
}

/// List `shard` of `origin`, in place of the expired listing `last`.
///
/// A listing that fails leaves `last` standing for one page's time: it misses
/// only what was published since, where no listing refuses the whole shard.
/// The same time keeps a backend that refuses list requests from being asked
/// on every request. A shard too long to list costs a full set of pages to
/// find out, so that answer stands as long as they would.
async fn list(origin: &dyn Origin, shard: u8, last: Option<Vec<Hash>>) -> Listing {
    let listed = tokio::time::timeout(LISTING_TIMEOUT, origin.list_meta_shard(shard))
        .await
        .unwrap_or_else(|_| {
            Err(OriginPullError::Transient(anyhow::anyhow!(
                "the listing overran {LISTING_TIMEOUT:?}"
            )))
        });
    let (hashes, pages) = match listed {
        Ok(Some(found)) => {
            let mut hashes = found.hashes;
            hashes.sort_unstable();
            (Some(hashes), found.pages.max(1))
        }
        Ok(None) => {
            tracing::debug!(
                kind = ?origin.kind(),
                shard = %format_args!("{shard:02x}"),
                "the origin has no `.meta` listing for this shard"
            );
            (None, MAX_META_SHARD_PAGES)
        }
        Err(err) => {
            tracing::warn!(
                kind = ?origin.kind(),
                shard = %format_args!("{shard:02x}"),
                kept_last = last.is_some(),
                error = %format_args!("{err:#}"),
                "origin `.meta` listing failed; until it is tried again, a request past the \
                 presence-read budget is answered from the last listing, or refused when there \
                 is none"
            );
            (last, 1)
        }
    };
    Listing {
        hashes,
        expires_at: Instant::now() + LISTING_TTL_PER_PAGE * pages,
    }
}

#[cfg(test)]
mod tests;
