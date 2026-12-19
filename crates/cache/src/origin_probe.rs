//! Live-origin presence memo (#1130 pt3): a bounded, TTL'd cache of origin
//! existence answers, each read from an origin root's `.meta` header, so a
//! per-request origin existence check does not hammer the backend.
//!
//! `rescan_origins` (#1130) builds the zero-I/O `origin_held` index from
//! `enumerate()` ∪ pins, which for http/s3 covers pinned hashes ONLY (neither
//! backend lists). A non-pinned bucket object is therefore invisible to the
//! index. This memo backs the per-request fallback that consults the origin
//! directly (`CacheEngine::origin_presence`): it caches BOTH a positive answer
//! (`Present(size)`) under a long positive TTL and a negative one (`Absent`)
//! under a short negative TTL, so repeated probes for one hash cost at most one
//! origin read per TTL window, while a stale `Absent` read cannot hide
//! newly-available own content for more than the short negative window. A flood
//! of distinct hashes never repeats a key; the presence-read budget bounds that
//! (`crate::presence_budget`), and while a root's budget is spent its listing
//! can hide new content for longer.
//!
//! The memo is generic over its key and its answer: the engine keys presence
//! answers by `(hash, namespace)` and each root's parsed `.meta` header by
//! `(hash, root)`, both under the same policy.
//!
//! The memo is deliberately a plain data structure with an injected clock
//! (`now: Instant`) so its expiry and capacity behaviour are unit-testable
//! without sleeping or a background sweeper. Expiry is lazy (on lookup); the
//! capacity bound is enforced on insert.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use crate::Hash;

/// Default TTL for a memoised positive origin-probe answer
/// (`cache.origin_probe_ttl_sec`). Canonical seconds value from
/// `decdn-config-types`, wrapped as a `Duration`.
pub const DEFAULT_ORIGIN_PROBE_TTL: Duration =
    Duration::from_secs(decdn_config_types::DEFAULT_ORIGIN_PROBE_TTL_SEC);
/// Default negative TTL (`cache.origin_probe_negative_ttl_sec`). Short on
/// purpose: it bounds how long a stale `Absent` read can hide newly-available
/// own content. A random-hash flood never repeats a hash within any window, so a
/// short negative TTL barely changes the flood cost while capping the
/// fresh-content dark window.
pub const DEFAULT_ORIGIN_PROBE_NEGATIVE_TTL: Duration =
    Duration::from_secs(decdn_config_types::DEFAULT_ORIGIN_PROBE_NEGATIVE_TTL_SEC);
/// Default fault TTL (`cache.origin_probe_fault_ttl_sec`). Longer than the
/// negative TTL because a client retrying one hash against a failing origin is
/// the common shape, and this memo is keyed per hash: it collapses the repeats
/// of a hash, not the namespace — during an outage, N distinct hashes still
/// cost N live reads per window. Shorter than the positive TTL because a
/// memoised fault costs client-visible availability until it expires, so a
/// recovered origin must be re-probed promptly.
pub const DEFAULT_ORIGIN_PROBE_FAULT_TTL: Duration =
    Duration::from_secs(decdn_config_types::DEFAULT_ORIGIN_PROBE_FAULT_TTL_SEC);
/// Default per-probe live-read ceiling (`cache.origin_probe_timeout_ms`) — a
/// slow origin must never stall the probe hot path.
pub const DEFAULT_ORIGIN_PROBE_TIMEOUT: Duration =
    Duration::from_millis(decdn_config_types::DEFAULT_ORIGIN_PROBE_TIMEOUT_MS);
/// Default cap on distinct memoised hashes (`cache.origin_probe_memo_capacity`).
/// Bounds memory under a random-hash probe flood.
#[allow(clippy::cast_possible_truncation)] // 4096 fits usize on every supported target.
pub const DEFAULT_ORIGIN_PROBE_MEMO_CAPACITY: usize =
    decdn_config_types::DEFAULT_ORIGIN_PROBE_MEMO_CAPACITY as usize;

/// The shortest time between two sweeps of one full memo map. Between
/// sweeps, a full map evicts one arbitrary entry per insert.
pub const SWEEP_INTERVAL: Duration = Duration::from_secs(1);

/// A memoised existence answer for a hash against the configured origins.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Presence {
    /// The origin holds the blob; carries the total byte size for the probe's
    /// `total_bytes`.
    Present(u64),
    /// No configured origin holds the blob (a `.meta` 404, or no origin: an
    /// authoritative "don't advertise").
    Absent,
    /// The probe could not get an authoritative answer: a transport error or
    /// a timeout, or a `.meta` that does not parse or verify. Distinct from `Absent` on purpose: a
    /// caller that would otherwise sign an authoritative `NotFound` must not
    /// do so on a fault, and a fault is worth memoising under its own TTL so
    /// a failing origin is not re-probed on every request for its namespace.
    Fault,
}

impl Presence {
    /// The size this presence advertises: `Some(size)` advertises the blob,
    /// `None` does not.
    pub const fn size(self) -> Option<u64> {
        match self {
            Presence::Present(size) => Some(size),
            Presence::Absent | Presence::Fault => None,
        }
    }
}

/// An answer an [`OriginProbeMemo`] holds. Its class picks the TTL it stands
/// for.
pub trait MemoAnswer: Clone {
    /// The presence class of this answer. Only the variant counts: a
    /// `Present` answer of any size takes the positive TTL.
    fn class(&self) -> Presence;
}

impl MemoAnswer for Presence {
    fn class(&self) -> Presence {
        *self
    }
}

/// Bounded, lazily-expiring memo of origin-probe answers, keyed by `K`.
///
/// `Present` answers live in their own map, and `Absent` and `Fault` answers
/// in another, each bounded by the capacity. So a flood of negative or fault
/// answers, which costs a requester nothing to cause, never evicts a positive
/// one. A key sits in one map at a time.
///
/// A full map sweeps its expired entries at most once per
/// [`SWEEP_INTERVAL`], so an insert under a flood costs `O(1)` amortized
/// instead of a scan of the whole map each time.
#[derive(Debug)]
pub struct OriginProbeMemo<K = Hash, V = Presence> {
    positive: HashMap<K, Entry<V>>,
    negative: HashMap<K, Entry<V>>,
    /// When the positive map last swept its expired entries.
    positive_swept: Option<Instant>,
    /// When the negative map last swept its expired entries.
    negative_swept: Option<Instant>,
    positive_ttl: Duration,
    negative_ttl: Duration,
    fault_ttl: Duration,
    timeout: Duration,
    capacity: usize,
}

#[derive(Debug, Clone)]
struct Entry<V> {
    answer: V,
    /// Instant at which this entry stops being valid.
    expires_at: Instant,
}

/// Live-origin probe policy: the three answer TTLs, the per-probe read
/// ceiling, and the memo's capacity, resolved from the `cache.origin_probe_*`
/// knobs.
///
/// Passed as one value rather than five positional arguments because four of
/// them are `Duration`: any transposition of the TTLs and the timeout would
/// compile and pass every test, while quietly changing how long a fault or an
/// absence stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OriginProbePolicy {
    /// TTL for a memoised `Present` answer (`cache.origin_probe_ttl_sec`).
    pub positive_ttl: Duration,
    /// TTL for a memoised `Absent` answer
    /// (`cache.origin_probe_negative_ttl_sec`).
    pub negative_ttl: Duration,
    /// TTL for a memoised `Fault` answer
    /// (`cache.origin_probe_fault_ttl_sec`).
    pub fault_ttl: Duration,
    /// Per-probe ceiling on the live origin walk
    /// (`cache.origin_probe_timeout_ms`).
    pub timeout: Duration,
    /// Max distinct keys held per answer class: up to this many `Present`
    /// answers, and as many `Absent` and `Fault` answers besides
    /// (`cache.origin_probe_memo_capacity`).
    pub capacity: usize,
}

impl Default for OriginProbePolicy {
    fn default() -> Self {
        Self {
            positive_ttl: DEFAULT_ORIGIN_PROBE_TTL,
            negative_ttl: DEFAULT_ORIGIN_PROBE_NEGATIVE_TTL,
            fault_ttl: DEFAULT_ORIGIN_PROBE_FAULT_TTL,
            timeout: DEFAULT_ORIGIN_PROBE_TIMEOUT,
            capacity: DEFAULT_ORIGIN_PROBE_MEMO_CAPACITY,
        }
    }
}

impl<K, V> OriginProbeMemo<K, V>
where
    K: Eq + std::hash::Hash + Copy,
    V: MemoAnswer,
{
    /// A memo under `policy`. A `capacity` of 0 is treated as 1 so the map can
    /// always hold the entry it just resolved.
    #[must_use]
    pub fn new(policy: OriginProbePolicy) -> Self {
        Self {
            positive: HashMap::new(),
            negative: HashMap::new(),
            positive_swept: None,
            negative_swept: None,
            positive_ttl: policy.positive_ttl,
            negative_ttl: policy.negative_ttl,
            fault_ttl: policy.fault_ttl,
            timeout: policy.timeout,
            capacity: policy.capacity.max(1),
        }
    }

    /// How long a memoised `Fault` answer stands before the origin is
    /// re-probed.
    #[must_use]
    pub const fn fault_ttl(&self) -> Duration {
        self.fault_ttl
    }

    /// The per-probe live-walk ceiling this memo was configured with.
    pub const fn timeout(&self) -> Duration {
        self.timeout
    }

    /// A live (non-expired) memoised answer for `key`, or `None` on a miss.
    /// Expired entries are swept in passing so a stale answer is never returned
    /// and the map does not accrete dead entries on the read path.
    pub fn get(&mut self, key: K, now: Instant) -> Option<V> {
        for map in [&mut self.positive, &mut self.negative] {
            match map.get(&key) {
                Some(entry) if entry.expires_at > now => return Some(entry.answer.clone()),
                Some(_) => {
                    map.remove(&key);
                    return None;
                }
                None => {}
            }
        }
        None
    }

    /// Record `answer` for `key`, valid for one TTL from `now`, in the map
    /// of its class, and drop any answer for `key` from the other map.
    /// Enforces the capacity bound per map: a full map sweeps its expired
    /// entries first, at most once per [`SWEEP_INTERVAL`], and if it is still
    /// at capacity one arbitrary entry of the same map is dropped to make
    /// room. So neither map ever exceeds `capacity` distinct keys, and a
    /// negative or fault answer never evicts a positive one.
    pub fn insert(&mut self, key: K, answer: V, now: Instant) {
        let (ttl, positive) = match answer.class() {
            Presence::Present(_) => (self.positive_ttl, true),
            Presence::Absent => (self.negative_ttl, false),
            Presence::Fault => (self.fault_ttl, false),
        };
        let expires_at = now + ttl;
        let capacity = self.capacity;
        let (map, swept, other) = if positive {
            (
                &mut self.positive,
                &mut self.positive_swept,
                &mut self.negative,
            )
        } else {
            (
                &mut self.negative,
                &mut self.negative_swept,
                &mut self.positive,
            )
        };
        other.remove(&key);
        // Refreshing an existing key never grows the map.
        if let std::collections::hash_map::Entry::Occupied(mut occupied) = map.entry(key) {
            occupied.insert(Entry { answer, expires_at });
            return;
        }
        if map.len() >= capacity
            && swept.is_none_or(|at| now.saturating_duration_since(at) >= SWEEP_INTERVAL)
        {
            map.retain(|_, e| e.expires_at > now);
            *swept = Some(now);
        }
        if map.len() >= capacity {
            // Still full of live entries: evict one arbitrary key. HashMap
            // iteration order is unspecified, which is an acceptable eviction
            // policy for a best-effort existence cache (no LRU dependency).
            if let Some(&victim) = map.keys().next() {
                map.remove(&victim);
            }
        }
        map.insert(key, Entry { answer, expires_at });
    }

    /// Drop every entry whose key matches `pred`.
    pub fn forget(&mut self, pred: impl Fn(&K) -> bool) {
        self.positive.retain(|k, _| !pred(k));
        self.negative.retain(|k, _| !pred(k));
    }

    /// Number of entries, live or expired, whose key matches `pred`.
    #[cfg(test)]
    pub(crate) fn count_where(&self, pred: impl Fn(&K) -> bool) -> usize {
        self.positive
            .keys()
            .chain(self.negative.keys())
            .filter(|k| pred(k))
            .count()
    }

    /// Number of memoised entries (test/introspection aid).
    #[must_use]
    pub fn len(&self) -> usize {
        self.positive.len() + self.negative.len()
    }

    /// Whether the memo holds no entries.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.positive.is_empty() && self.negative.is_empty()
    }
}

impl<K, V> Default for OriginProbeMemo<K, V>
where
    K: Eq + std::hash::Hash + Copy,
    V: MemoAnswer,
{
    fn default() -> Self {
        Self::new(OriginProbePolicy::default())
    }
}

#[cfg(test)]
mod tests;
