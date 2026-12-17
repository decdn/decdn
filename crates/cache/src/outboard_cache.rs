//! A byte-bounded, least-recently-used memory cache of origin outboard pages,
//! each read from behind a blob's `.meta` header (ADR 037 § Origin-tier
//! pull-through: ranged fetch + external outboard).
//!
//! An outboard is content-derived and `blob / 256` bytes. A draw reads only
//! the pages that hold the nodes its range needs
//! ([`crate::origin_outboard::OriginOutboard`]): about `span / 256` bytes plus
//! the pages of the range's ancestors. The pages near the tree's root serve
//! every draw of a blob, so they stay hot across draws, and the origin serves
//! each page once per hash while it stays cached.
//!
//! The cache holds only pages of the exact length, each tagged with the
//! origin root that served it. A verify fault evicts the copies of the pages
//! the failed draw used ([`OutboardCache::evict_if_same`]), so a bad copy is
//! read again, not reused.
//!
//! [`OutboardCache`] is a cheap, cloneable handle. Every method takes the lock
//! for one synchronous map operation and returns, so no caller can hold it
//! across an await.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, PoisonError};

use bytes::Bytes;
use iroh_blobs::Hash;

use crate::engine::RootId;
use crate::flights::Flights;

/// The length of one outboard page, a whole number of 64-byte hash pairs. One
/// page holds the nodes of about 16 MiB of blob.
pub(crate) const OUTBOARD_PAGE_BYTES: u64 = 64 * 1024;

/// Total outboard bytes the cache holds: 4096 full pages, the nodes of about
/// 64 GiB of blob.
pub(crate) const OUTBOARD_CACHE_BYTES: u64 = 256 * 1024 * 1024;

/// Pages the cache holds, whatever their bytes. A small blob's outboard is one
/// short page, so the byte budget alone would let the page count grow very
/// large.
pub(crate) const OUTBOARD_CACHE_ENTRIES: usize = 8192;

/// One page of one blob's outboard.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct PageKey {
    /// The blob.
    pub(crate) hash: Hash,
    /// The whole outboard's length, from the blob size the reader was gated
    /// against.
    pub(crate) outboard_len: u64,
    /// The page index: the page starts at `page * page_bytes`.
    pub(crate) page: u64,
}

/// A cached page, the root that served it, and the tick of its last use.
#[derive(Debug)]
struct Entry {
    bytes: Bytes,
    root: RootId,
    used: u64,
}

/// Cloneable handle to the shared cache state.
#[derive(Debug, Clone)]
pub(crate) struct OutboardCache {
    state: Arc<Mutex<State>>,
    /// One async lock per page an origin read is fetching
    /// ([`Self::flight`]).
    flights: Arc<Flights<PageKey, tokio::sync::Mutex<()>>>,
}

/// The cache state behind the handle's mutex.
#[derive(Debug)]
struct State {
    entries: HashMap<PageKey, Entry>,
    /// Every entry by the tick of its last use; the first is the least recent.
    by_use: BTreeMap<u64, PageKey>,
    /// Sum of the entries' lengths.
    bytes: u64,
    /// Largest `bytes` the cache holds.
    budget: u64,
    /// Largest entry count the cache holds.
    max_entries: usize,
    /// The page length readers split outboards into.
    page_bytes: u64,
    /// Use counter. A larger tick is a more recent use.
    tick: u64,
}

/// A `Bytes` length as `u64`. A `usize` always fits on supported targets.
fn len64(bytes: &Bytes) -> u64 {
    u64::try_from(bytes.len()).unwrap_or(u64::MAX)
}

impl State {
    fn remove(&mut self, key: &PageKey) {
        if let Some(entry) = self.entries.remove(key) {
            self.by_use.remove(&entry.used);
            self.bytes = self.bytes.saturating_sub(len64(&entry.bytes));
        }
    }

    const fn next_tick(&mut self) -> u64 {
        self.tick = self.tick.saturating_add(1);
        self.tick
    }

    fn remove_where(&mut self, gone: impl Fn(&PageKey, &Entry) -> bool) {
        let keys: Vec<PageKey> = self
            .entries
            .iter()
            .filter(|(key, entry)| gone(key, entry))
            .map(|(key, _)| *key)
            .collect();
        for key in &keys {
            self.remove(key);
        }
    }
}

impl OutboardCache {
    /// An empty cache that holds at most `budget` bytes in at most
    /// `max_entries` pages of `page_bytes` each.
    pub(crate) fn new(budget: u64, max_entries: usize, page_bytes: u64) -> Self {
        Self {
            state: Arc::new(Mutex::new(State {
                entries: HashMap::new(),
                by_use: BTreeMap::new(),
                bytes: 0,
                budget,
                max_entries,
                page_bytes,
                tick: 0,
            })),
            flights: Arc::new(Flights::default()),
        }
    }

    /// The async lock that serializes origin reads of the page `key`. A
    /// reader that misses locks it, checks the cache again, and only then
    /// reads from the origin, so concurrent draws of one cold page read it
    /// once.
    pub(crate) fn flight(&self, key: PageKey) -> Arc<tokio::sync::Mutex<()>> {
        self.flights.get(key)
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The page length readers split outboards into.
    pub(crate) fn page_bytes(&self) -> u64 {
        self.lock().page_bytes
    }

    /// Set the page length and drop every page, for tests that need an
    /// outboard of many pages from a small blob.
    #[cfg(test)]
    pub(crate) fn set_page_bytes(&self, page_bytes: u64) {
        let mut state = self.lock();
        state.entries.clear();
        state.by_use.clear();
        state.bytes = 0;
        state.page_bytes = page_bytes;
    }

    /// The page `key` if the root `root` served it, marked as the most recent
    /// use. A page another root served reads as a miss and stays cached.
    pub(crate) fn get(&self, key: PageKey, root: RootId) -> Option<Bytes> {
        let mut state = self.lock();
        let used = state
            .entries
            .get(&key)
            .filter(|entry| entry.root == root)?
            .used;
        let tick = state.next_tick();
        state.by_use.remove(&used);
        state.by_use.insert(tick, key);
        state.entries.get_mut(&key).map(|entry| {
            entry.used = tick;
            entry.bytes.clone()
        })
    }

    /// The root that served the first page of `hash`'s `outboard_len`-byte
    /// outboard, if that page is cached. A peek: it does not mark a use.
    pub(crate) fn cached_root(&self, hash: Hash, outboard_len: u64) -> Option<RootId> {
        let key = PageKey {
            hash,
            outboard_len,
            page: 0,
        };
        self.lock().entries.get(&key).map(|entry| entry.root)
    }

    /// The cached page `key` and the root that served it, without marking a
    /// use.
    #[cfg(test)]
    pub(crate) fn peek(&self, key: PageKey) -> Option<(Bytes, RootId)> {
        self.lock()
            .entries
            .get(&key)
            .map(|entry| (entry.bytes.clone(), entry.root))
    }

    /// [`Self::insert_if_live`] for a root that always serves.
    #[cfg(test)]
    pub(crate) fn insert(&self, key: PageKey, bytes: Bytes, root: RootId) -> bool {
        self.insert_if_live(key, bytes, root, || true)
    }

    /// Cache `bytes` as the page `key` served by the root `root`, evicting
    /// the least recently used pages until it fits in both the byte budget
    /// and the page count. Replaces any copy of the page another root served.
    /// Returns `false`, caching nothing, for a page larger than the whole
    /// budget. An empty page caches nothing and returns `true`.
    ///
    /// `live` says whether `root` still serves, checked under the cache's
    /// lock. A root a swap removed caches nothing, and this returns `true`.
    /// The swap purges under the same lock after it publishes the new roots,
    /// so a read that finishes around the swap leaves no page for a removed
    /// root.
    pub(crate) fn insert_if_live(
        &self,
        key: PageKey,
        bytes: Bytes,
        root: RootId,
        live: impl FnOnce() -> bool,
    ) -> bool {
        let len = len64(&bytes);
        if len == 0 {
            return true;
        }
        let mut state = self.lock();
        if !live() {
            return true;
        }
        if len > state.budget || state.max_entries == 0 {
            return false;
        }
        state.remove(&key);
        while state.bytes.saturating_add(len) > state.budget
            || state.entries.len() >= state.max_entries
        {
            let Some((_, oldest)) = state.by_use.pop_first() else {
                break;
            };
            if let Some(entry) = state.entries.remove(&oldest) {
                state.bytes = state.bytes.saturating_sub(len64(&entry.bytes));
            }
        }
        let tick = state.next_tick();
        state.bytes = state.bytes.saturating_add(len);
        state.by_use.insert(tick, key);
        state.entries.insert(
            key,
            Entry {
                bytes,
                root,
                used: tick,
            },
        );
        true
    }

    /// Drop every page that one of `roots` served.
    pub(crate) fn purge_roots(&self, roots: &[RootId]) {
        if roots.is_empty() {
            return;
        }
        self.lock()
            .remove_where(|_, entry| roots.contains(&entry.root));
    }

    /// Drop the page `key` only if the cached copy is the one at `addr`
    /// (`Bytes::as_ptr`), the copy a failed draw used. A newer copy another
    /// draw read since stays cached.
    pub(crate) fn evict_if_same(&self, key: PageKey, addr: usize) {
        let mut state = self.lock();
        if state
            .entries
            .get(&key)
            .is_some_and(|entry| entry.bytes.as_ptr().addr() == addr)
        {
            state.remove(&key);
        }
    }

    /// Sum of the cached pages' lengths.
    #[cfg(test)]
    pub(crate) fn bytes(&self) -> u64 {
        self.lock().bytes
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // tests
mod tests;
