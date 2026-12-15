//! A byte-bounded, least-recently-used memory cache of origin outboards, each
//! read from behind a blob's `.meta` header (ADR 037 § Origin-tier
//! pull-through: ranged fetch + external outboard).
//!
//! An outboard is content-derived and `blob / 256` bytes. Every draw of a fill
//! reads it from this cache, so the origin serves it once per hash while the
//! entry stays cached.
//!
//! The cache holds only outboards that passed the engine's exact-length gate
//! on the outboard read, each tagged with the origin that served it. A verify
//! fault evicts the copy the failed draw used
//! ([`OutboardCache::evict_if_same`]), so a bad copy is read again, not reused.
//!
//! [`OutboardCache`] is a cheap, cloneable handle. Every method takes the lock
//! for one synchronous map operation and returns, so no caller can hold it
//! across an await.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};

use bytes::Bytes;
use iroh_blobs::Hash;

use crate::engine::RootId;

/// Total outboard bytes the cache holds. An outboard is about 0.4% of its blob,
/// so this holds the outboards of about five 13 GB blobs at once. An outboard
/// larger than this (a blob over 64 GiB) is never cached, and each draw of that
/// blob reads it from the origin.
pub(crate) const OUTBOARD_CACHE_BYTES: u64 = 256 * 1024 * 1024;

/// Entries the cache holds, whatever their bytes. Small blobs have tiny
/// outboards, so the byte budget alone would let the entry count, and the
/// `O(n)` eviction scan, grow very large.
pub(crate) const OUTBOARD_CACHE_ENTRIES: usize = 4096;

/// A cached outboard and the id of the origin root that served it.
#[derive(Debug, Clone)]
pub(crate) struct CachedOutboard {
    /// The outboard bytes, of the exact length for the blob size they were
    /// gated against.
    pub(crate) bytes: Bytes,
    /// The serving root.
    pub(crate) root: RootId,
}

/// Cloneable handle to the shared cache state.
#[derive(Debug, Clone)]
pub(crate) struct OutboardCache {
    state: Arc<Mutex<State>>,
}

/// The cache state behind the handle's mutex.
///
/// Eviction scans every entry for the least recent one. That is `O(n)` under
/// the lock, and `n` is at most `max_entries`.
#[derive(Debug)]
struct State {
    /// Each entry is the outboard and the tick of its last use.
    entries: HashMap<Hash, (CachedOutboard, u64)>,
    /// Sum of the entries' lengths.
    bytes: u64,
    /// Largest `bytes` the cache holds.
    budget: u64,
    /// Largest entry count the cache holds.
    max_entries: usize,
    /// Use counter. A larger tick is a more recent use.
    tick: u64,
}

/// A `Bytes` length as `u64`. A `usize` always fits on supported targets.
fn len64(bytes: &Bytes) -> u64 {
    u64::try_from(bytes.len()).unwrap_or(u64::MAX)
}

impl State {
    fn remove(&mut self, hash: Hash) {
        if let Some((entry, _)) = self.entries.remove(&hash) {
            self.bytes = self.bytes.saturating_sub(len64(&entry.bytes));
        }
    }
}

impl OutboardCache {
    /// An empty cache that holds at most `budget` outboard bytes in at most
    /// `max_entries` entries.
    pub(crate) fn new(budget: u64, max_entries: usize) -> Self {
        Self {
            state: Arc::new(Mutex::new(State {
                entries: HashMap::new(),
                bytes: 0,
                budget,
                max_entries,
                tick: 0,
            })),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The cached outboard for `hash` if its length is `expected_len`, marked
    /// as the most recent use. An entry of another length was gated against a
    /// different probed blob size; it is dropped and reads as a miss.
    pub(crate) fn get(&self, hash: Hash, expected_len: u64) -> Option<CachedOutboard> {
        let mut state = self.lock();
        let len = len64(&state.entries.get(&hash)?.0.bytes);
        if len != expected_len {
            state.remove(hash);
            return None;
        }
        state.tick = state.tick.saturating_add(1);
        let tick = state.tick;
        state.entries.get_mut(&hash).map(|(entry, used)| {
            *used = tick;
            entry.clone()
        })
    }

    /// [`Self::insert_if_live`] for a root that always serves.
    #[cfg(test)]
    pub(crate) fn insert(&self, hash: Hash, bytes: Bytes, root: RootId) -> bool {
        self.insert_if_live(hash, bytes, root, || true)
    }

    /// Cache `bytes` for `hash` as served by the root `root`, evicting the
    /// least recently used entries until it fits in both the byte budget and
    /// the entry count. Returns `false`, caching nothing, for an outboard
    /// larger than the whole budget. An empty outboard (a blob of one chunk
    /// group has no interior nodes) costs no origin read to repeat, so it is
    /// not cached and returns `true`.
    ///
    /// `live` says whether `root` still serves, checked under the cache's
    /// lock. A root a swap removed caches nothing, and this returns `true`.
    /// The swap purges under the same lock after it publishes the new roots,
    /// so a fetch that finishes around the swap leaves no entry for a removed
    /// root.
    pub(crate) fn insert_if_live(
        &self,
        hash: Hash,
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
        state.remove(hash);
        while state.bytes.saturating_add(len) > state.budget
            || state.entries.len() >= state.max_entries
        {
            let Some(oldest) = state
                .entries
                .iter()
                .min_by_key(|(_, (_, used))| *used)
                .map(|(h, _)| *h)
            else {
                break;
            };
            state.remove(oldest);
        }
        state.tick = state.tick.saturating_add(1);
        let tick = state.tick;
        state.bytes = state.bytes.saturating_add(len);
        state
            .entries
            .insert(hash, (CachedOutboard { bytes, root }, tick));
        true
    }

    /// Drop every outboard that one of `roots` served.
    pub(crate) fn purge_roots(&self, roots: &[RootId]) {
        if roots.is_empty() {
            return;
        }
        let mut state = self.lock();
        let gone: Vec<Hash> = state
            .entries
            .iter()
            .filter(|(_, (entry, _))| roots.contains(&entry.root))
            .map(|(hash, _)| *hash)
            .collect();
        for hash in gone {
            state.remove(hash);
        }
    }

    /// Drop the cached outboard for `hash` only if it is `used`, the copy a
    /// failed draw verified against. A newer copy that another draw read after
    /// the failure stays cached.
    pub(crate) fn evict_if_same(&self, hash: Hash, used: &Bytes) {
        let mut state = self.lock();
        let same = state.entries.get(&hash).is_some_and(|(entry, _)| {
            entry.bytes.as_ptr() == used.as_ptr() && entry.bytes.len() == used.len()
        });
        if same {
            state.remove(hash);
        }
    }

    /// Sum of the cached outboards' lengths.
    #[cfg(test)]
    pub(crate) fn bytes(&self) -> u64 {
        self.lock().bytes
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // tests
mod tests;
