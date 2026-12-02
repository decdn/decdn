//! Kademlia k-bucket routing table for `cdn/dht/v1` (ADR 022 §Routing Table).
//!
//! 256 buckets indexed by the XOR-distance prefix length to the node's own
//! `NodeId`; each bucket holds up to `K = 20` peers ordered most-recently-seen
//! last. The table is in-memory and rebuilt from the on-chain registry +
//! `FindNode` self-lookup on restart (ADR 022 §Bootstrap).
//!
//! # Self-NodeId handling
//!
//! Inserting the node's own `NodeId` is a no-op: XOR distance is zero, the
//! bucket index would underflow, and a node listing itself as a peer would
//! cause iterative lookup to terminate on its own routing table without ever
//! contacting the network.
//!
//! # Participating peers only
//!
//! ADR 022 restricts the routing pool to participating operators. Every production
//! write goes through [`RoutingTable::insert_active`], which refuses a peer
//! the participating set does not hold. Every `closer_nodes` answer, lookup seed and
//! publish fan-out goes through [`RoutingTable::closest_active`] or
//! [`RoutingTable::closest_active_unbounded`], and bucket refresh asks a
//! bucket's most-recently-seen participating entry, so an entry that has lapsed
//! since it was inserted is neither dialed nor named. A `NodeId` costs nothing, so an unchecked
//! write would let a stream of fresh ids displace every participating entry.
//!
//! # Eviction policy
//!
//! On bucket overflow [`RoutingTable::insert_active`] evicts the
//! least-recently-seen entry that has lapsed or whose dial is cooling, and
//! otherwise the least-recently-seen entry, and appends the new `NodeId` at
//! the tail. Standard Kademlia would ping the LRU first and evict only if it
//! does not respond; ADR 022 §Routing Table does not mandate the
//! ping-then-evict variant and we do not implement it. Only a participating peer
//! can enter, so a newcomer that displaces an entry costs its operator a
//! deposit that covers the epoch's burn.
//! The LRU is the entry least recently confirmed to be live, so evicting it
//! is the safest bet among entries already in the bucket.
//!
//! # Unreachable peers
//!
//! A peer whose DHT dial timed out ([`crate::dht::client::DHT_DIAL_TIMEOUT`])
//! stays in the table. The lookup marks it with [`RoutingTable::mark_unreachable`],
//! and this node's lookups skip it for [`DIAL_FAILURE_COOLDOWN`]. A peer the
//! lookup reached through a `closer_nodes` referral, and that is in no bucket,
//! is marked the same way. [`RoutingTable::closest_active`] and
//! [`RoutingTable::closest_active_unbounded`] still return a marked peer, so
//! `closer_nodes` answers to other nodes and the republish fan-out are
//! unchanged; the skip is this node's own, and the lookup takes its seed
//! from the nearest peers that are not skipped. The skip ends when the
//! cooldown lapses or when the table inserts or refreshes the peer again,
//! which an inbound request from it does (#2532). The registry seeds every
//! participating peer into every table, and participation does not say whether
//! the node behind it is up.

use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use decdn_protocol::MAX_CLOSER_NODES;
pub use decdn_protocol::NodeId;

use super::ParticipatingSet;

/// How long this node's lookups skip a peer after a dial of it timed out. Long
/// enough that a dead participating peer costs about one dial budget per node per
/// window instead of one per lookup; short enough that a peer that comes back
/// is dialed again within minutes even if it never contacts this node first.
pub const DIAL_FAILURE_COOLDOWN: Duration = Duration::from_secs(300);

/// Number of bytes in an iroh `NodeId` (32-byte Ed25519 public key).
/// Matches the `[u8; 32]` representation used on the wire in
/// [`decdn_protocol::dht`].
pub const NODE_ID_LEN: usize = 32;

/// Number of bits in the keyspace — equals `NODE_ID_LEN * 8`. The routing
/// table holds one bucket per possible XOR-prefix length.
pub const KEYSPACE_BITS: usize = NODE_ID_LEN * 8;

/// Kademlia bucket size (ADR 022 §Routing Table). Equal to
/// `MAX_CLOSER_NODES` so a fully-populated bucket can be serialised straight
/// into a `closer_nodes` field without re-truncation.
pub const K_BUCKET_SIZE: usize = MAX_CLOSER_NODES;

/// Bytewise XOR distance between two 32-byte keyspace points. Cheap (one AVX
/// register on 64-bit) and the only function the bucket index depends on.
///
/// Operates on raw bytes so it serves the cross-domain case ADR 022 relies on:
/// a [`NodeId`] and a `ContentHash` share the same 256-bit XOR keyspace, so the
/// `FindValue` path measures a content hash's distance to candidate node ids
/// with this primitive. [`xor_distance`] is the `NodeId`-vs-`NodeId` wrapper.
#[must_use]
pub fn xor_distance_bytes(a: &[u8; NODE_ID_LEN], b: &[u8; NODE_ID_LEN]) -> [u8; NODE_ID_LEN] {
    let mut out = [0u8; NODE_ID_LEN];
    for i in 0..NODE_ID_LEN {
        // Indexing is bounded by the loop range; safe and the alternative
        // (`zip` + collect) materialises a temporary.
        if let (Some(o), Some(x), Some(y)) = (out.get_mut(i), a.get(i), b.get(i)) {
            *o = x ^ y;
        }
    }
    out
}

/// Bytewise XOR distance between two `NodeId`s. Thin wrapper over
/// [`xor_distance_bytes`] for the common same-domain case.
#[must_use]
pub fn xor_distance(a: &NodeId, b: &NodeId) -> [u8; NODE_ID_LEN] {
    xor_distance_bytes(a.as_bytes(), b.as_bytes())
}

/// Index of the bucket that holds peers at XOR distance `d` from the
/// routing-table's own node id. The bucket index is the position of the
/// most-significant set bit in `d` (counted from the high end), so peers
/// that share a long prefix with the local node land in low-index buckets
/// (close in keyspace) and peers with no shared prefix land in bucket 255.
///
/// Returns `None` when `d == 0` — the all-zero distance corresponds to the
/// node's own identity, which is never stored in the table.
#[must_use]
pub(crate) fn bucket_index(d: &[u8; NODE_ID_LEN]) -> Option<usize> {
    for (i, byte) in d.iter().enumerate() {
        if *byte != 0 {
            // Leading-zero count within the byte. `byte.leading_zeros()`
            // returns 0..=8; combined with the byte index, the resulting
            // bit position is unique to one bucket.
            let bit_within = byte.leading_zeros() as usize;
            // KEYSPACE_BITS - 1 - bit_from_msb. The inversion lines up the
            // bucket index with shared-prefix length: bucket 255 holds the
            // most-distant peers (high bit set in `d` => zero shared prefix
            // bits => `bit_from_msb == 0`) and bucket 0 holds the closest
            // peers (only the lowest bit of `d` differs => `bit_from_msb ==
            // 255`).
            let bit_from_msb = i * 8 + bit_within;
            return Some(KEYSPACE_BITS - 1 - bit_from_msb);
        }
    }
    None
}

/// In-memory k-bucket routing table (ADR 022 §Routing Table).
///
/// Not internally synchronised — the runtime owns it behind whatever mutex /
/// `RwLock` the handler chooses. A bare `&mut self` interface keeps the
/// happy-path hot loop (one `Vec::iter` + LRU bump) cache-friendly and lets
/// callers compose with their own concurrency strategy.
#[derive(Debug)]
pub struct RoutingTable {
    self_id: NodeId,
    /// 256 buckets, each at most `K_BUCKET_SIZE` entries. Boxed so the
    /// table itself stays a thin pointer on the stack — 256 × 20 × 32B is
    /// 160 KiB and lives on the heap once.
    buckets: Box<[Vec<NodeId>; KEYSPACE_BITS]>,
    /// Peers whose dial timed out, keyed to the instant their skip ends. A
    /// peer need not be in a bucket: a referral from a `closer_nodes` answer
    /// is marked too. An insert, a refresh or a removal of the peer clears its
    /// entry, and a lapsed entry is swept on the next read.
    cooling: HashMap<NodeId, Instant>,
}

impl RoutingTable {
    /// Construct an empty routing table anchored at `self_id`.
    #[must_use]
    pub fn new(self_id: NodeId) -> Self {
        // `std::array::from_fn` builds the fixed-size array in place, so
        // there is no intermediate `Vec` and no fallible length conversion
        // — the type system guarantees we end up with exactly
        // `KEYSPACE_BITS` empty buckets. We `Box` after the fact so the
        // 160 KiB live on the heap rather than the stack.
        let buckets: Box<[Vec<NodeId>; KEYSPACE_BITS]> =
            Box::new(std::array::from_fn(|_| Vec::new()));
        Self {
            self_id,
            buckets,
            cooling: HashMap::new(),
        }
    }

    /// Own `NodeId` (the routing-table anchor).
    #[must_use]
    pub const fn self_id(&self) -> &NodeId {
        &self.self_id
    }

    /// Total entries across all buckets. O(`KEYSPACE_BITS`).
    #[must_use]
    pub fn len(&self) -> usize {
        self.buckets.iter().map(Vec::len).sum()
    }

    /// True iff the table has zero entries.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.buckets.iter().all(Vec::is_empty)
    }

    /// Insert or refresh `peer` with no participation check. Returns `true` on a fresh
    /// insert, `false` on a refresh (peer already present — its LRU position
    /// is moved to the tail) or a self-insert (silently ignored). Production
    /// writes use [`Self::insert_active`]; this unchecked form serves tests and
    /// operator tooling.
    ///
    /// On bucket overflow the least-recently-seen entry is evicted to make
    /// room. See the module docs for the LRU rationale vs. classic
    /// ping-then-evict.
    ///
    /// An insert or a refresh ends the peer's dial-failure skip: the table has
    /// a fresh reason to hold the peer.
    pub fn insert(&mut self, peer: NodeId) -> bool {
        self.insert_evicting(peer, 0)
    }

    /// Insert `peer` if `participants` holds it as a participating operator, as
    /// [`Self::insert`] does; refuse it otherwise and return `false`.
    ///
    /// On bucket overflow, evict the least-recently-seen entry that `participants`
    /// no longer holds or whose dial is cooling at `now`, and otherwise the
    /// least-recently-seen entry. Every production write uses this method; see
    /// the module docs.
    pub fn insert_active(
        &mut self,
        peer: NodeId,
        participants: &dyn ParticipatingSet,
        now: Instant,
    ) -> bool {
        if !participants.is_active(&peer) {
            return false;
        }
        let victim = self
            .bucket_of(&peer)
            .and_then(|bucket| {
                bucket
                    .iter()
                    .position(|p| !participants.is_active(p) || self.is_cooling(p, now))
            })
            .unwrap_or(0);
        self.insert_evicting(peer, victim)
    }

    /// The bucket `peer` belongs in, or `None` for this node's own id.
    fn bucket_of(&self, peer: &NodeId) -> Option<&Vec<NodeId>> {
        if *peer == self.self_id {
            return None;
        }
        bucket_index(&xor_distance(&self.self_id, peer)).and_then(|idx| self.buckets.get(idx))
    }

    /// [`Self::insert`], evicting the entry at position `victim` of a full
    /// bucket, or the least-recently-seen entry when `victim` is out of range.
    fn insert_evicting(&mut self, peer: NodeId, victim: usize) -> bool {
        if peer == self.self_id {
            return false;
        }
        let d = xor_distance(&self.self_id, &peer);
        let Some(idx) = bucket_index(&d) else {
            return false;
        };
        let Some(bucket) = self.buckets.get_mut(idx) else {
            // bucket_index returns < KEYSPACE_BITS by construction.
            return false;
        };
        self.cooling.remove(&peer);
        if let Some(pos) = bucket.iter().position(|p| p == &peer) {
            // Already present — move to tail (most-recently-seen).
            let entry = bucket.remove(pos);
            bucket.push(entry);
            return false;
        }
        if bucket.len() >= K_BUCKET_SIZE {
            bucket.remove(if victim < bucket.len() { victim } else { 0 });
        }
        bucket.push(peer);
        true
    }

    /// Remove `peer` if present. Returns `true` if a removal occurred.
    pub fn remove(&mut self, peer: &NodeId) -> bool {
        if *peer == self.self_id {
            return false;
        }
        let d = xor_distance(&self.self_id, peer);
        let Some(idx) = bucket_index(&d) else {
            return false;
        };
        let Some(bucket) = self.buckets.get_mut(idx) else {
            return false;
        };
        self.cooling.remove(peer);
        if let Some(pos) = bucket.iter().position(|p| p == peer) {
            bucket.remove(pos);
            return true;
        }
        false
    }

    /// Record that a dial of `peer` timed out at `now`: this node's lookups
    /// skip `peer` until `now + DIAL_FAILURE_COOLDOWN`. The peer need not be
    /// in a bucket: a lookup also dials peers that a `closer_nodes` answer
    /// named, and a referral to a dead peer is worth skipping too. The map
    /// stays bounded because every dialed peer is a participating operator and a
    /// lapsed entry is swept on the next read. Returns `false` only for this
    /// node's own id. A second timeout inside the window extends the skip
    /// from its own `now`.
    pub fn mark_unreachable(&mut self, peer: NodeId, now: Instant) -> bool {
        if peer == self.self_id {
            return false;
        }
        self.cooling.insert(peer, now + DIAL_FAILURE_COOLDOWN);
        true
    }

    /// True while this node's lookups skip `peer`: a dial of it timed out less
    /// than [`DIAL_FAILURE_COOLDOWN`] before `now` and nothing has refreshed it
    /// since.
    #[must_use]
    pub fn is_cooling(&self, peer: &NodeId, now: Instant) -> bool {
        self.cooling.get(peer).is_some_and(|until| now < *until)
    }

    /// The peers this node's lookups skip at `now`, and sweep the entries whose
    /// skip has lapsed. One snapshot per lookup, taken under the same lock as
    /// the seed.
    pub fn cooling_peers(&mut self, now: Instant) -> HashSet<NodeId> {
        self.cooling.retain(|_, until| now < *until);
        self.cooling.keys().copied().collect()
    }

    /// True if `peer` is currently in the table.
    #[must_use]
    pub fn contains(&self, peer: &NodeId) -> bool {
        if *peer == self.self_id {
            return false;
        }
        let d = xor_distance(&self.self_id, peer);
        let Some(idx) = bucket_index(&d) else {
            return false;
        };
        self.buckets
            .get(idx)
            .is_some_and(|b| b.iter().any(|p| p == peer))
    }

    /// [`Self::closest_active`] with no participation filter: up to `n` peers of any
    /// standing, closest to `target` first, capped at [`K_BUCKET_SIZE`].
    #[cfg(test)]
    #[must_use]
    pub fn closest(&self, target: &[u8; NODE_ID_LEN], n: usize) -> Vec<NodeId> {
        self.closest_unbounded(target, n.min(K_BUCKET_SIZE))
    }

    /// [`Self::closest_active_unbounded`] with no participation filter.
    #[cfg(test)]
    #[must_use]
    pub fn closest_unbounded(&self, target: &[u8; NODE_ID_LEN], n: usize) -> Vec<NodeId> {
        self.closest_where(target, n, |_| true)
    }

    /// Return up to `n` peers that `participants` holds as participating
    /// operators, sorted by XOR distance to `target` (closest first). Serves
    /// the wire `closer_nodes` answers.
    ///
    /// The result is capped at [`K_BUCKET_SIZE`] (= [`MAX_CLOSER_NODES`])
    /// so it can be serialised directly into a wire `closer_nodes` field.
    /// Callers needing more than K candidates use
    /// [`Self::closest_active_unbounded`].
    ///
    /// Walks every bucket; with 256 × 20 entries the worst case is 5120
    /// XOR computes (once each, cached) + a sort over those cached distances —
    /// well under a microsecond on modern hardware and dwarfed by the QUIC
    /// round-trip cost.
    #[must_use]
    pub fn closest_active(
        &self,
        target: &[u8; NODE_ID_LEN],
        n: usize,
        participants: &dyn ParticipatingSet,
    ) -> Vec<NodeId> {
        self.closest_active_unbounded(target, n.min(K_BUCKET_SIZE), participants)
    }

    /// Like [`Self::closest_active`] but without the wire-cap clamp at
    /// [`K_BUCKET_SIZE`]. Serves the lookup seed and the republish fan-out.
    /// The republish path fans out to the K+3 closest participating peers per
    /// ADR 022 §STORE Flow ("three positions beyond K are overflow targets —
    /// publishing to a wider set than the minimum required by the routing
    /// geometry means an attacker forcing record expiry by suppressing
    /// receivers must take down K+3 hosts rather than K").
    ///
    /// MUST NOT be used to populate wire responses — those are bound at
    /// [`MAX_CLOSER_NODES`] and a larger result would violate the
    /// ADR 022 wire-cost ceiling. Use [`Self::closest_active`] for that path.
    #[must_use]
    pub fn closest_active_unbounded(
        &self,
        target: &[u8; NODE_ID_LEN],
        n: usize,
        participants: &dyn ParticipatingSet,
    ) -> Vec<NodeId> {
        self.closest_where(target, n, |p| participants.is_active(p))
    }

    /// Up to `n` entries that `keep` accepts, closest to `target` first.
    fn closest_where(
        &self,
        target: &[u8; NODE_ID_LEN],
        n: usize,
        keep: impl Fn(&NodeId) -> bool,
    ) -> Vec<NodeId> {
        // Schwartzian transform: compute `xor_distance_bytes` exactly once per
        // candidate, then sort on the cached distance. `sort_unstable_by_key`
        // does NOT cache its key (that is what `sort_by_cached_key` is for), so
        // sorting directly on the closure would recompute the distance
        // `O(n log n)` times on this hot path. `target` is a raw keyspace point,
        // so a `ContentHash` (FindValue) or a `NodeId` (FindNode) both fit.
        let mut scored: Vec<(NodeId, [u8; NODE_ID_LEN])> = self
            .buckets
            .iter()
            .flatten()
            .filter(|p| keep(p))
            .map(|p| (*p, xor_distance_bytes(p.as_bytes(), target)))
            .collect();
        // Sorting on the already-computed distance only re-copies the cached
        // 32-byte key during comparisons — `xor_distance_bytes` itself still
        // runs exactly once per element above.
        scored.sort_unstable_by_key(|&(_, dist)| dist);
        scored.truncate(n);
        scored.into_iter().map(|(p, _)| p).collect()
    }

    /// Iterator over every peer currently held. Order is bucket-major,
    /// recency within bucket — useful for republish scans and bootstrap
    /// snapshots, but **not** distance-sorted (callers wanting closeness
    /// must use [`Self::closest_active`]).
    pub fn iter_peers(&self) -> impl Iterator<Item = &NodeId> + '_ {
        self.buckets.iter().flatten()
    }

    /// Per-bucket fill counts for the **non-empty** buckets only, as
    /// `(index, fill)` pairs ordered by bucket index ascending. Read-only
    /// snapshot for the `admin_v1_status` routing-table health view (issue
    /// #741); empty buckets (the vast majority of the 256-bucket keyspace
    /// on a small network) are omitted so the snapshot stays compact. The
    /// per-bucket capacity is the fixed Kademlia [`K_BUCKET_SIZE`].
    #[must_use]
    pub fn non_empty_bucket_fills(&self) -> Vec<(usize, usize)> {
        self.buckets
            .iter()
            .enumerate()
            .filter(|(_, bucket)| !bucket.is_empty())
            .map(|(idx, bucket)| (idx, bucket.len()))
            .collect()
    }
}

/// Construct a `NodeId` that lands in bucket `bucket_idx` relative to
/// `self_id`, varied within the bucket by `salt`. Shared by both test modules
/// below.
///
/// Flips the single distance bit that selects `bucket_idx` and buries `salt`
/// in the last byte to vary peers within a bucket without changing the leading
/// prefix. Note that for the lowest eight buckets the selecting bit lives in
/// the last byte too, so a non-zero `salt` there can perturb the bucket;
/// callers wanting a guaranteed bucket across all salts use `bucket_idx >= 8`
/// (the selecting bit then sits in byte 30, which `salt` never touches).
#[cfg(test)]
fn id_in_bucket(self_id: &NodeId, bucket_idx: usize, salt: u8) -> NodeId {
    // bucket_idx = KEYSPACE_BITS - 1 - bit_from_msb  =>  bit_from_msb = 255 - bucket_idx
    let bit_from_msb = KEYSPACE_BITS - 1 - bucket_idx;
    let byte_idx = bit_from_msb / 8;
    let bit_within = bit_from_msb % 8;
    let mut out = *self_id.as_bytes();
    if let Some(b) = out.get_mut(byte_idx) {
        *b ^= 1u8 << (7 - bit_within);
    }
    if let Some(last) = out.last_mut() {
        *last ^= salt;
    }
    NodeId::from_bytes(out)
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]
mod tests;

/// Property-based tests (issue #748).
///
/// The example-based `tests` module above pins specific scenarios; this module
/// asserts the *invariants* hold under random `NodeId` insertion/removal
/// sequences and arbitrary keyspace points — the class of structural bug
/// (a bucket overflowing K, a peer in the wrong bucket, a mis-ordered
/// `closest()`) that silently degrades lookup correctness but is easy to miss
/// with hand-picked cases.
///
/// Note on terminology: issue #748 refers to a "k-bucket *split* invariant",
/// but this table is the fixed-256-bucket variant (see the module docs) that
/// **never splits**. The corresponding invariants tested here are deterministic
/// bucket *placement* by XOR-prefix length and per-bucket fill `<= K_BUCKET_SIZE`
/// enforced by LRU eviction.
#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]
mod prop_tests;
