//! DHT republish scheduler (ADR 022 §STORE Flow & §Bootstrap).
//!
//! When a hash becomes advertisable — a whole-blob commit, or a ranged
//! admit that completes a discovery block
//! ([`decdn_cache::CacheEngine::subscribe_inserts`]) — and has not announced
//! yet, the scheduler puts it ahead of every due record
//! ([`RepublishScheduler::schedule_first`]), so the next drain cycle publishes
//! it. A hash that has announced waits for its own due time, and that cycle
//! carries its widened coverage.
//!
//! It sends only while this node participates (see [`run_republish`]).
//!
//! On a 1 s tick, and at least [`CYCLE_MIN_SPACING`] after the previous
//! cycle, the scheduler runs one drain cycle (ADR 022 §STORE Flow "Drain
//! cycle"):
//!
//!  1. Takes the due records in due order, and then the records due within
//!     [`REPUBLISH_LOOKAHEAD`], while no receiver's set passes
//!     [`RECEIVER_CYCLE_CAP`]. It keeps those still held in the cache.
//!     Per-record jitter spreads due times so thinly that a 1 s tick alone
//!     holds about one hash; the look-ahead is what gives a steady-state
//!     batch more than one.
//!  2. Groups the drained hashes by receiver — each hash's K+3 closest
//!     peers — so all hashes bound for one receiver ride a single
//!     `BatchStoreRequest { entries, holder: self }`: one RPC per
//!     publisher-receiver pair per cycle (ADR 022 §STORE Flow Batched
//!     STORE).
//!  3. Schedules the next republish at `now + uniform(30 min, 50 min)`
//!     per ADR 022 §STORE Flow step 3. Jitter is drawn independently
//!     per record so the next republish window for a given hash is
//!     not predictable from outside the publisher. Taking a record early
//!     only shortens its refresh gap: the draw keeps it at or below
//!     50 min, and [`REPUBLISH_LOOKAHEAD`] keeps it at or above 25 min.
//!     A backlog lengthens the gap by the time the record waits for its
//!     turn (`RepublishScheduler::lag`).
//!  4. Sends the batches of one cycle at least [`CYCLE_MIN_SPACING`] after
//!     those of another, and retries a record that no receiver accepted
//!     after a short, growing delay ([`RETRY_BASE`]).
//!
//! Cold-start (ADR 022 §Bootstrap "Cold-start re-publish scheduling"):
//! a node booting with C cached blobs draws the first republish offset
//! from `uniform(0, 40 min)` per blob, NOT `uniform(30, 50)`. The
//! single-tick "republish everything on the next scheduler tick"
//! pattern is explicitly non-conforming — it saturates the per-peer
//! rate limit at every receiver. The cold-start uniform-0-40-min
//! window matches the steady-state mean cycle so bootstrap rate equals
//! steady-state rate by construction.
//!
//! Lag sweep (ADR 022 §Bootstrap "Re-seed after a lost commit
//! window"): the commit-event channel is bounded and best-effort, and
//! the cache retains nothing it drops, so a `Lagged` receiver cannot
//! backfill. The scheduler instead re-derives the held set
//! (`holder_snapshot`) and seeds whatever is missing. Seeding is
//! idempotent and uses the same `uniform(0, 40 min)` window as cold
//! start, so a sweep costs one cold-start window rather than a burst —
//! the immediate bulk republish is non-conforming here for the same
//! reason it is at boot.
//!
//! Implementation: a single tokio task drives all records via a
//! `BinaryHeap<(due_at, hash)>`, a queue of new hashes and a 1 s ticker. Both
//! are small (one live entry per cached blob, capped by the cache's blob
//! count). Sending does not hold their mutex; a drain cycle's batches go out
//! in a spawned task so a slow receiver doesn't stall the rest of the
//! schedule.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use decdn_client::Connections;
use iroh::{EndpointAddr, PublicKey};
use rand::RngExt;
use tokio::sync::broadcast;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::attestations::Attestations;
use crate::dht::chain_projection::with_lock;
use crate::dht::client;
use crate::dht::participating_set::ParticipatingSet;
use crate::dht::routing::{NodeId, RoutingTable};
use crate::warn_throttle::WarnThrottle;
use decdn_protocol::ContentHash;
use decdn_protocol::Coverage;
use decdn_protocol::OriginAttestation;
use decdn_protocol::dht::MAX_BATCH_STORE_HASHES;

/// Number of receivers per republish (ADR 022 §STORE Flow step 1:
/// "K+3 closest nodes to H"). Three slots beyond `K=20` give the
/// record headroom against an attacker who suppresses up to K
/// receivers.
pub const REPUBLISH_FANOUT: usize = 23;

/// Steady-state minimum republish gap. ADR 022 §STORE Flow step 3.
pub const STEADY_STATE_MIN: Duration = Duration::from_mins(30);

/// Steady-state maximum republish gap. ADR 022 §STORE Flow step 3.
pub const STEADY_STATE_MAX: Duration = Duration::from_mins(50);

/// Cold-start jitter window upper bound (ADR 022 §Bootstrap "Cold-
/// start re-publish scheduling"). The lower bound is 0 — a record
/// drawn at 0 fires on the next tick.
pub const COLD_START_MAX: Duration = Duration::from_mins(40);

/// How far ahead a drain cycle reaches for records not yet due (ADR 022
/// §STORE Flow "Drain cycle"). Sending early only shortens a record's refresh
/// gap, which the [`STEADY_STATE_MAX`] draw bound keeps inside the
/// receiver-anchored 1 h TTL. This bound keeps the gap at or above 25 min,
/// which caps the extra refresh load the look-ahead adds.
pub const REPUBLISH_LOOKAHEAD: Duration = Duration::from_mins(5);

/// The most hashes one drain cycle sends one receiver (ADR 022 §STORE Flow
/// "Drain cycle"). A full batch fits the 40-token per-peer burst of ADR 022
/// §DHT Rate Limiting with 8 tokens to spare for the same publisher's lookups.
pub const RECEIVER_CYCLE_CAP: usize = 32;

/// The most new hashes one drain cycle sends one receiver while a refresh is
/// overdue (ADR 022 §STORE Flow "Drain cycle"). New hashes go first, so
/// without this bound a steady stream of them would hold every refresh back
/// until the records expire.
pub const NEW_HASH_SHARE: usize = RECEIVER_CYCLE_CAP / 2;

/// The time between two drain cycles (ADR 022 §STORE Flow "Drain cycle"). The
/// per-receiver cap bounds one cycle, not two a second apart: a receiver
/// refuses the tail of a batch its per-peer bucket does not cover. At the
/// 20-token/s per-peer refill, 2 s return more than the [`RECEIVER_CYCLE_CAP`]
/// tokens a cycle takes. It spaces both the planning of cycles
/// (`plan_cycle`) and the sending of their batches (`SendGate`).
pub const CYCLE_MIN_SPACING: Duration = Duration::from_secs(2);

/// How far below [`CYCLE_MIN_SPACING`] two cycles may lie. The 1 s ticker
/// fires a few milliseconds early or late, so the second tick after a cycle
/// can measure just under 2 s; without a tolerance that cycle waits a third
/// second.
const CYCLE_SPACING_TOLERANCE: Duration = Duration::from_millis(200);

/// The delay before the first retry of a record that no receiver accepted (ADR
/// 022 §STORE Flow "Retry"). Each retry waits twice as long as the one before
/// it, plus a jitter of up to the same length again.
pub const RETRY_BASE: Duration = Duration::from_mins(1);

/// The retries a record gets before it waits for its ordinary republish. The
/// fifth waits 16 to 32 minutes, so a sixth would come no earlier than that
/// republish.
pub const MAX_RETRIES: u32 = 5;

/// How late the publisher may run before records expire at their receivers:
/// the 1 h record TTL less the longest drawn republish gap.
const LAG_WARN: Duration = Duration::from_mins(10);

/// One line per window while the publisher runs later than [`LAG_WARN`].
static LAG_WARN_THROTTLE: WarnThrottle = WarnThrottle::new(Duration::from_mins(10));

// A record rescheduled at `now + STEADY_STATE_MIN` must fall outside the
// look-ahead, or every cycle would pull it forward again.
const _: () = assert!(REPUBLISH_LOOKAHEAD.as_secs() < STEADY_STATE_MIN.as_secs());
// A receiver's set fits in one `BatchStore`.
const _: () = assert!(RECEIVER_CYCLE_CAP <= MAX_BATCH_STORE_HASHES);
// New hashes and refreshes each keep a share of a cycle.
const _: () = assert!(0 < NEW_HASH_SHARE && NEW_HASH_SHARE < RECEIVER_CYCLE_CAP);

/// The authoritative due time of a new hash
/// ([`RepublishScheduler::schedule_first`]): no wall-clock due time is this
/// early.
const NEW_DUE_US: u64 = 0;

/// The turn in which a drain cycle offers a hash to its admission rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Turn {
    /// A new hash, inside the share new hashes get ahead of the refreshes.
    New,
    /// A record whose due time has passed, or a new hash that takes the room
    /// the due records left.
    Due,
    /// A record pulled forward from the look-ahead window.
    Ahead,
}

impl Turn {
    /// How many hashes a receiver's set may hold for this turn to add one.
    /// New hashes come first, so their bound counts new hashes alone.
    const fn receiver_cap(self) -> usize {
        match self {
            Self::New => NEW_HASH_SHARE,
            Self::Due | Self::Ahead => RECEIVER_CYCLE_CAP,
        }
    }
}

/// Per-record scheduler entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Entry {
    /// Wall-clock-anchored due time in microseconds since `UNIX_EPOCH`.
    due_us: u64,
    /// Hash being republished.
    hash: ContentHash,
}

impl PartialOrd for Entry {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Entry {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        // Default `BinaryHeap` is a max-heap; we want the *earliest*
        // due time at the top. The driver wraps with `Reverse` so
        // this `Ord` is just the natural `(due_us, hash)` order.
        self.due_us
            .cmp(&other.due_us)
            .then_with(|| self.hash.cmp(&other.hash))
    }
}

/// The hashes that wait for a drain cycle. An entry in either queue counts
/// only while the scheduler's authoritative due time agrees with it; any other
/// is a tombstone.
#[derive(Debug, Default)]
struct Queue {
    /// Hashes with a wall-clock due time, the earliest on top.
    timed: BinaryHeap<Reverse<Entry>>,
    /// New hashes in arrival order, each with its arrival time in
    /// microseconds since `UNIX_EPOCH`.
    new: VecDeque<(ContentHash, u64)>,
}

impl Queue {
    /// Queue `hash` for `due_us`.
    fn push(&mut self, hash: ContentHash, due_us: u64) {
        self.timed.push(Reverse(Entry { due_us, hash }));
    }

    /// The new hash that has waited longest, and its arrival time.
    fn first_new(&mut self, scheduled: &HashMap<ContentHash, u64>) -> Option<(ContentHash, u64)> {
        while let Some(&(hash, since_us)) = self.new.front() {
            if scheduled.get(&hash) == Some(&NEW_DUE_US) {
                return Some((hash, since_us));
            }
            self.new.pop_front();
        }
        None
    }

    /// The live entry with the earliest due time.
    fn first_timed(&mut self, scheduled: &HashMap<ContentHash, u64>) -> Option<Entry> {
        while let Some(&Reverse(entry)) = self.timed.peek() {
            if scheduled.get(&entry.hash) == Some(&entry.due_us) {
                return Some(entry);
            }
            self.timed.pop();
        }
        None
    }

    /// Move new hashes into `cycle` until `admit` refuses one. Returns whether
    /// it refused none.
    fn take_new(
        &mut self,
        scheduled: &mut HashMap<ContentHash, u64>,
        turn: Turn,
        admit: &mut impl FnMut(&ContentHash, Turn) -> bool,
        cycle: &mut Vec<ContentHash>,
    ) -> bool {
        while let Some((hash, _)) = self.first_new(scheduled) {
            if !admit(&hash, turn) {
                return false;
            }
            self.new.pop_front();
            scheduled.remove(&hash);
            cycle.push(hash);
        }
        true
    }

    /// Move the hashes due by `until_us` into `cycle`, in due order, until
    /// `admit` refuses one. Returns whether it refused none.
    fn take_timed(
        &mut self,
        scheduled: &mut HashMap<ContentHash, u64>,
        until_us: u64,
        turn: Turn,
        admit: &mut impl FnMut(&ContentHash, Turn) -> bool,
        cycle: &mut Vec<ContentHash>,
    ) -> bool {
        while let Some(Entry { due_us, hash }) = self.first_timed(scheduled) {
            if due_us > until_us {
                break;
            }
            if !admit(&hash, turn) {
                return false;
            }
            self.timed.pop();
            scheduled.remove(&hash);
            cycle.push(hash);
        }
        true
    }
}

/// Wall-clock now in microseconds since `UNIX_EPOCH`. Matches the
/// `now_us` helper in [`crate::handlers::dht`] — falls back to 0 if
/// the host clock is mis-set. The handler-side helper additionally
/// logs the fallback at error level; the scheduler only needs the
/// numeric value so we don't re-log here.
fn now_us() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_micros()).unwrap_or(u64::MAX))
}

/// Draw a uniform jitter offset (in microseconds) in `[lo, hi]`.
fn jitter_us(lo: Duration, hi: Duration) -> u64 {
    let lo_us = u64::try_from(lo.as_micros()).unwrap_or(u64::MAX);
    let hi_us = u64::try_from(hi.as_micros()).unwrap_or(u64::MAX);
    let mut rng = rand::rng();
    if hi_us <= lo_us {
        return lo_us;
    }
    rng.random_range(lo_us..=hi_us)
}

/// Republish-scheduler handle. Owns the per-hash queues.
///
/// # The authoritative-due invariant
///
/// A `Queue` cannot remove or reschedule an interior entry, so any
/// rescheduling leaves the old entry behind as a tombstone. `scheduled` is
/// therefore the authority: it maps each live hash to the ONE `due_us` that
/// counts, and `drain_cycle` discards a popped entry whose `due_us`
/// disagrees. Without that check a tombstone is resurrected the moment its
/// hash is scheduled again — it pops already-overdue, passes a
/// membership-only test, and buys a spurious republish. Two call patterns hit
/// that: a re-seed racing the tick path's drain-then-reschedule, and
/// [`Self::unschedule`] followed by a later re-seed.
#[allow(missing_debug_implementations)]
pub struct RepublishScheduler {
    queue: Arc<Mutex<Queue>>,
    /// Live hash -> its authoritative `due_us`. A hash absent here has no
    /// live entry, whatever the queues still hold.
    scheduled: Arc<Mutex<HashMap<ContentHash, u64>>>,
    /// Hashes a peer accepted a record for. This, not `scheduled`, is what
    /// dedupes the first publish on cache events. A bulk seed schedules hashes
    /// that have published nothing yet — a partial that covered no block when
    /// the seed walked it — and the block it completes before its due time must
    /// still publish at once. [`Self::unschedule`] clears the mark.
    announced: Arc<Mutex<HashSet<ContentHash>>>,
    /// How many times in a row no peer accepted a record for a hash.
    /// [`Self::mark_announced`] and [`Self::unschedule`] clear the count.
    refusals: Arc<Mutex<HashMap<ContentHash, u32>>>,
}

impl RepublishScheduler {
    /// Construct an empty scheduler.
    #[must_use]
    pub fn new() -> Self {
        Self {
            queue: Arc::new(Mutex::new(Queue::default())),
            scheduled: Arc::new(Mutex::new(HashMap::new())),
            announced: Arc::new(Mutex::new(HashSet::new())),
            refusals: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Number of hashes currently scheduled.
    #[must_use]
    pub fn len(&self) -> usize {
        with_lock(&self.scheduled, "dht republish scheduled set", |s| s.len())
    }

    /// Whether the scheduler is empty.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        with_lock(&self.scheduled, "dht republish scheduled set", |s| {
            s.is_empty()
        })
    }

    /// Schedule `hash` with the steady-state jitter window (30–50 min),
    /// superseding any due time it already has.
    ///
    /// A fresh draw per cycle is ADR 022 §STORE Flow step 3. Superseding is
    /// safe because the displaced queue entry no longer matches the
    /// authoritative due time and `drain_cycle` discards it.
    pub fn schedule_steady(&self, hash: ContentHash) {
        let offset = jitter_us(STEADY_STATE_MIN, STEADY_STATE_MAX);
        self.schedule_with_offset(hash, offset);
    }

    /// Schedule `hash` as a new hash: ahead of the due records, within the
    /// share new hashes get ([`NEW_HASH_SHARE`]). It supersedes any due time
    /// the hash has. A hash that already waits as new keeps its place.
    ///
    /// The cache-event path uses this for a hash that has not announced. Due
    /// now is not enough: a cycle drains in due order, so during a backlog a
    /// hash due now waits behind every overdue record.
    pub fn schedule_first(&self, hash: ContentHash) {
        self.with_slots(|queue, scheduled| {
            if scheduled.insert(hash, NEW_DUE_US) != Some(NEW_DUE_US) {
                queue.new.push_back((hash, now_us()));
            }
        });
    }

    /// Bring `hash` forward after a cycle in which no peer accepted its
    /// record: to [`RETRY_BASE`] from now after the first refusal in a row,
    /// twice that after the second, and so on, each plus a jitter of up to the
    /// same length again. After [`MAX_RETRIES`] retries it keeps its ordinary
    /// due time, so peers that refuse every record are not asked at the retry
    /// rate for ever.
    ///
    /// A hash that left the schedule stays out, and one that is due sooner
    /// keeps its due time: a cache event may have named it since the cycle.
    fn schedule_retry(&self, hash: ContentHash) {
        let earlier = with_lock(&self.refusals, "dht republish refusals", |refusals| {
            let count = refusals.entry(hash).or_insert(0);
            let earlier = *count;
            *count = count.saturating_add(1);
            earlier
        });
        if earlier >= MAX_RETRIES {
            return;
        }
        let delay = RETRY_BASE.saturating_mul(1 << earlier);
        let offset = jitter_us(delay, delay.saturating_mul(2));
        self.with_slots(|queue, scheduled| {
            let due_us = now_us().saturating_add(offset);
            if let Some(current) = scheduled.get_mut(&hash)
                && *current > due_us
            {
                *current = due_us;
                queue.push(hash, due_us);
            }
        });
    }

    /// Schedule `hash` with the steady-state jitter window (30–50 min) only if
    /// it has no live entry. Returns whether it was added.
    ///
    /// The cache-event path uses this so that a repeated event (a ranged fill
    /// announces once per completed block) keeps the due time the hash already
    /// has rather than pushing it back.
    pub fn schedule_steady_if_absent(&self, hash: ContentHash) -> bool {
        let offset = jitter_us(STEADY_STATE_MIN, STEADY_STATE_MAX);
        self.schedule_if_absent(hash, offset)
    }

    /// Record that a peer accepted a record for `hash`.
    pub fn mark_announced(&self, hash: ContentHash) {
        with_lock(&self.announced, "dht republish announced set", |a| {
            a.insert(hash);
        });
        self.clear_refusals(&hash);
    }

    fn clear_refusals(&self, hash: &ContentHash) {
        with_lock(&self.refusals, "dht republish refusals", |r| {
            r.remove(hash);
        });
    }

    /// Whether a peer accepted a record for `hash` since it was last
    /// unscheduled.
    #[must_use]
    pub fn is_announced(&self, hash: &ContentHash) -> bool {
        with_lock(&self.announced, "dht republish announced set", |a| {
            a.contains(hash)
        })
    }

    /// Batch-schedule every hash in `iter` with an independent
    /// cold-start jitter draw (uniform(0, 40 min) per hash, NOT a
    /// shared timestamp). Callers pass a `holder_snapshot` result,
    /// or `origin_held_snapshot` for the origin-only rescan — never
    /// `access_times_snapshot`, which is eviction-recency state rather
    /// than the on-disk set; see the `iter_hashes` rustdoc.
    ///
    /// Seeding leaves an already-scheduled hash alone: it keeps its existing
    /// due time rather than being pulled earlier by a re-seed. The lag sweep
    /// in [`run_republish`] and the periodic origin rescan both run against a
    /// populated scheduler, so without this a burst of re-seeds would keep
    /// dragging every due time toward the present.
    ///
    /// Returns the number of hashes *newly* scheduled — useful for
    /// the startup log line so operators can see how big the
    /// cold-start queue is, and for the sweep so a no-op sweep is
    /// distinguishable from a repair.
    pub fn seed_cold_start<I>(&self, iter: I) -> usize
    where
        I: IntoIterator<Item = ContentHash>,
    {
        let mut count = 0usize;
        for hash in iter {
            let offset = jitter_us(Duration::ZERO, COLD_START_MAX);
            if self.schedule_if_absent(hash, offset) {
                count = count.saturating_add(1);
            }
        }
        count
    }

    /// Set `hash`'s authoritative due time to `now + offset_us`, replacing any
    /// existing one.
    fn schedule_with_offset(&self, hash: ContentHash, offset_us: u64) {
        self.with_slots(|queue, scheduled| {
            let due_us = now_us().saturating_add(offset_us);
            scheduled.insert(hash, due_us);
            queue.push(hash, due_us);
        });
    }

    /// Schedule `hash` at `now + offset_us` only if it has no live entry.
    /// Returns whether it was added.
    ///
    /// "Already scheduled" means "has a live entry that will drain", never
    /// "was ever scheduled" — a hash the tick path just drained is absent
    /// again and re-seeds normally.
    fn schedule_if_absent(&self, hash: ContentHash, offset_us: u64) -> bool {
        self.with_slots(|queue, scheduled| {
            if scheduled.contains_key(&hash) {
                return false;
            }
            let due_us = now_us().saturating_add(offset_us);
            scheduled.insert(hash, due_us);
            queue.push(hash, due_us);
            true
        })
    }

    /// Run `f` under both locks.
    ///
    /// Both guards are held across the read-and-push so a concurrent
    /// `drain_cycle` cannot act on a half-applied change. Acquired
    /// queue-then-scheduled to match `drain_cycle`'s order — the reverse would
    /// risk deadlocking against it, which is why the [`with_lock`] calls nest
    /// in that order rather than running side by side.
    fn with_slots<F, R>(&self, f: F) -> R
    where
        F: FnOnce(&mut Queue, &mut HashMap<ContentHash, u64>) -> R,
    {
        with_lock(&self.queue, "dht republish queue", |queue| {
            with_lock(
                &self.scheduled,
                "dht republish scheduled set",
                |scheduled| f(queue, scheduled),
            )
        })
    }

    /// Drain one republish cycle in four turns, while `admit` accepts:
    ///
    /// 1. new hashes, in arrival order, as [`Turn::New`];
    /// 2. hashes whose due time has passed, in due order, as [`Turn::Due`];
    /// 3. more new hashes, as [`Turn::Due`], once no hash is overdue;
    /// 4. hashes due by `horizon_us`, in due order, as [`Turn::Ahead`], if the
    ///    cycle holds a hash already.
    ///
    /// A refusal in turn 1 ends that turn alone: the new hashes used their
    /// share. A refusal in a later turn ends the cycle. The refused hash and
    /// every later one stay scheduled, so the refused hash heads its queue in
    /// the next cycle and no hash overtakes it. The look-ahead never runs on
    /// its own: pulling hashes forward on a tick with nothing due would only
    /// shift the whole schedule earlier and batch nothing. A `horizon_us` at
    /// or below `now_us` turns it off.
    ///
    /// A tombstone left by a supersede or an unschedule is dropped without
    /// reaching `admit`.
    fn drain_cycle<F>(&self, now_us: u64, horizon_us: u64, mut admit: F) -> Vec<ContentHash>
    where
        F: FnMut(&ContentHash, Turn) -> bool,
    {
        let mut cycle = Vec::new();
        self.with_slots(|queue, scheduled| {
            queue.take_new(scheduled, Turn::New, &mut admit, &mut cycle);
            let room = queue.take_timed(scheduled, now_us, Turn::Due, &mut admit, &mut cycle)
                && queue.take_new(scheduled, Turn::Due, &mut admit, &mut cycle);
            if room && !cycle.is_empty() {
                queue.take_timed(scheduled, horizon_us, Turn::Ahead, &mut admit, &mut cycle);
            }
        });
        cycle
    }

    /// How long the hash that waits longest for its turn has waited at
    /// `now_us`: since its due time, or since its arrival for a new hash. Zero
    /// when no hash waits.
    ///
    /// Every receiver expires a record one TTL after it arrived, so a lag past
    /// [`LAG_WARN`] means records expire before their refresh.
    fn lag(&self, now_us: u64) -> Duration {
        let oldest = self.with_slots(|queue, scheduled| {
            let new = queue.first_new(scheduled).map(|(_, since_us)| since_us);
            let timed = queue.first_timed(scheduled).map(|entry| entry.due_us);
            new.into_iter().chain(timed).min()
        });
        oldest.map_or(Duration::ZERO, |since_us| {
            Duration::from_micros(now_us.saturating_sub(since_us))
        })
    }

    /// Drain every hash whose authoritative due time has passed, with no
    /// look-ahead.
    #[cfg(test)]
    fn drain_due(&self, now_us: u64) -> Vec<ContentHash> {
        self.drain_cycle(now_us, now_us, |_, _| true)
    }

    /// Unschedule `hash` — used when the cache evicts the blob, or holds no
    /// whole block of it. Clears its announced mark, so the next cache event
    /// for it goes ahead of the due records again.
    pub fn unschedule(&self, hash: &ContentHash) {
        with_lock(&self.scheduled, "dht republish scheduled set", |s| {
            s.remove(hash);
        });
        with_lock(&self.announced, "dht republish announced set", |a| {
            a.remove(hash);
        });
        self.clear_refusals(hash);
        // The queue entry is left in place; `drain_cycle` discards it, and a
        // later re-schedule cannot resurrect it because its `due_us` will no
        // longer match the authoritative one.
    }
}

impl Default for RepublishScheduler {
    fn default() -> Self {
        Self::new()
    }
}

/// Every hash this node holds and may advertise, as one snapshot.
///
/// The union of the origin-held index and — when the node relays foreign
/// namespaces — the blobs in the local store, complete or partial. The set is
/// a superset of what gets announced: the due-time gate ([`holding`])
/// drops a partial that covers no discovery block. This is the input to both
/// *full* seeds of the republish scheduler: bring-up cold start and the
/// lag sweep in [`run_republish`] need the same set, and computing it in one
/// place is what keeps them from drifting apart. The periodic origin rescan is
/// not one of them — it seeds the origin-held half alone and deliberately does
/// not walk the store.
#[derive(Debug)]
pub(crate) struct HolderSnapshot {
    /// The union. Deduplicated, so a hash that is both stored and origin-held
    /// draws one jitter offset rather than two.
    pub(crate) hashes: HashSet<decdn_cache::Hash>,
    /// `Some` when the store walk failed. The origin-held half is still in
    /// `hashes`; the caller decides how loudly to report the degradation, since
    /// bring-up and the sweep phrase it differently.
    pub(crate) store_error: Option<decdn_cache::CacheError>,
    /// Size probes that faulted on the rescan the origin-held half comes from.
    ///
    /// Carried from the index rather than measured here, so it describes a pass
    /// that may be as old as the rescan cadence — kept separate from
    /// `ownership_probe_faults` for that reason, and because it is already
    /// metered on the cache's own counter.
    pub(crate) rescan_probe_faults: u64,
    /// Origins whose listing failed on that rescan. More severe than a probe
    /// fault: no candidate was produced, so nothing could be carried forward.
    pub(crate) rescan_enumerate_failures: u64,
    /// Stored hashes this walk could not put to the origin — the ownership test
    /// applied under the origin-only policy, answered neither way.
    ///
    /// Measured by this snapshot, so it describes right now. Zero when the node
    /// relays foreign namespaces, which asks the origin nothing.
    pub(crate) ownership_probe_faults: u64,
}

impl HolderSnapshot {
    /// Whether this snapshot is short of what the node actually holds.
    pub(crate) const fn is_degraded(&self) -> bool {
        self.store_error.is_some()
            || self.rescan_probe_faults > 0
            || self.rescan_enumerate_failures > 0
            || self.ownership_probe_faults > 0
    }

    /// Meter and log every way this snapshot came up short, returning
    /// [`Self::is_degraded`].
    ///
    /// One place, because both full seeds — bring-up cold start and the lag
    /// sweep — degrade identically and differ only in what they call themselves.
    /// `context` names the caller in each line.
    pub(crate) fn report_degradation(
        &self,
        metrics: &crate::metrics::Metrics,
        context: &str,
    ) -> bool {
        if let Some(err) = &self.store_error {
            metrics.dht_republish_seed_store_walk_failure();
            tracing::warn!(
                context,
                error = %err.display_chain(),
                "dht republish: seed could not walk the store and covered the \
                 origin-held half only. Blobs held only in the store stay \
                 un-republished until a later seed walks it successfully"
            );
        }
        // Only this walk's own faults. The rescan's are already on
        // `decdn_cache_origin_probe_failures_total`, and re-counting them here
        // would move the seed's counter on a node that asks the origin nothing.
        if self.ownership_probe_faults > 0 {
            metrics.dht_republish_seed_origin_probe_failures(self.ownership_probe_faults);
            tracing::warn!(
                context,
                faults = self.ownership_probe_faults,
                "dht republish: seed could not put every stored hash to its \
                 origin; each one it could not confirm is left out of the \
                 announce set rather than advertised"
            );
        }
        if self.rescan_probe_faults > 0 || self.rescan_enumerate_failures > 0 {
            tracing::warn!(
                context,
                faults = self.rescan_probe_faults,
                enumerate_failures = self.rescan_enumerate_failures,
                "dht republish: the origin-held half of this seed comes from a \
                 rescan that could not resolve everything; entries it carried \
                 forward may name content the origin has dropped, and an origin \
                 it could not list contributed nothing at all"
            );
        }
        self.is_degraded()
    }
}

/// Collect the [`HolderSnapshot`] for `cache`.
///
/// The store half is every blob the store holds, complete or partial
/// ([`decdn_cache::CacheEngine::iter_hashes`]); the due-time gate
/// ([`holding`]) later drops a partial that covers no discovery block.
///
/// Under the origin-only policy (`relay_foreign_namespaces == false`) the store
/// half is not taken wholesale — the store may hold leftover foreign content
/// from before the toggle was set, and announcing it would advertise blobs the
/// serve gate now declines. Each stored hash is instead put to
/// `origin_presence`, the same question the origin-only serve gate asks,
/// so the snapshot advertises exactly what this node would serve.
///
/// That check is what recovers a node's *own* store-only content. The
/// origin-held index covers enumerable origins plus present pins, and a remote
/// origin (S3/R2/HTTP) deliberately does not enumerate — so an unpinned object
/// this node owns, committed but with its insert event dropped, is in neither
/// half without it. `Fault` is skipped rather than admitted: a transport blip
/// must not turn into an advertisement for content the serve path might then
/// refuse. A fault is memoised for `cache.origin_probe_fault_ttl_sec`, so a
/// sweep landing inside that window re-reads the same fault rather than
/// re-probing — the hash stays out of the announce set until the memo expires,
/// which bounds how long a blip suppresses it and is why the fault TTL is
/// capped below the positive TTL. Skipping is still a hash this node holds and
/// does not announce, so each one counts toward `ownership_probe_faults` —
/// otherwise an origin-only node drops its own store-only content on a blip and
/// reports a healthy snapshot.
///
/// Never fails: a store-walk error degrades to the origin-held half rather than
/// yielding nothing, because a partial announce strictly beats none. Every way
/// the set can come up short reports itself: `store_error` when the walk failed
/// outright, `rescan_probe_faults` and `ownership_probe_faults` for questions
/// the origin would not answer — the last rescan's and this walk's own
/// ownership tests — and `rescan_enumerate_failures` for an origin that could
/// not be listed at all.
pub(crate) async fn holder_snapshot(
    cache: &decdn_cache::CacheEngine,
    relay_foreign_namespaces: bool,
) -> HolderSnapshot {
    let report = cache.origin_held_snapshot();
    let mut hashes = report.hashes;
    let mut ownership_probe_faults = 0u64;
    let mut store_error = None;
    match cache.iter_hashes().await {
        Ok(stored) => {
            for hash in stored {
                if hashes.contains(&hash) {
                    continue;
                }
                if relay_foreign_namespaces {
                    hashes.insert(hash);
                    continue;
                }
                match cache
                    .origin_presence(hash, decdn_cache::ANY_NAMESPACE)
                    .await
                {
                    decdn_cache::OriginPresence::Present(_) => {
                        hashes.insert(hash);
                    }
                    decdn_cache::OriginPresence::Absent => {}
                    decdn_cache::OriginPresence::Fault
                    | decdn_cache::OriginPresence::OverBudget => {
                        ownership_probe_faults = ownership_probe_faults.saturating_add(1);
                    }
                }
            }
        }
        Err(err) => store_error = Some(err),
    }
    HolderSnapshot {
        hashes,
        store_error,
        rescan_probe_faults: report.probe_faults,
        rescan_enumerate_failures: report.enumerate_failures,
        ownership_probe_faults,
    }
}

/// What one lag sweep did, for the completion log.
///
/// `degraded` rides along so the completion line names the outcome: the warnings
/// come from inside [`lag_sweep`], several frames away, and an unqualified
/// "complete" would read as a clean run to anyone grepping for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SweepOutcome {
    /// Hashes this sweep newly scheduled.
    reseeded: usize,
    /// Whether this sweep could not resolve everything the node holds — a failed
    /// store walk, a faulted origin probe, or an origin that could not be listed.
    degraded: bool,
}

/// Re-seed the republish scheduler from local state after the cache-commit
/// event window was lost.
///
/// Seeding draws `uniform(0, 40 min)` per record, so a sweep of C blobs spreads
/// over the steady-state mean cycle instead of firing as one burst — ADR 022
/// §Bootstrap makes the single-tick bulk republish non-conforming for exactly
/// this reason, which is why the sweep goes through the scheduler and never
/// calls [`Publisher::publish`] directly.
async fn lag_sweep(
    cache: &decdn_cache::CacheEngine,
    relay_foreign_namespaces: bool,
    scheduler: &RepublishScheduler,
    metrics: &crate::metrics::Metrics,
) -> SweepOutcome {
    let snapshot = holder_snapshot(cache, relay_foreign_namespaces).await;
    let degraded = snapshot.report_degradation(metrics, "lag sweep");
    let reseeded = scheduler.seed_cold_start(
        snapshot
            .hashes
            .into_iter()
            .map(|h| ContentHash::from_bytes(*h.as_bytes())),
    );
    metrics.dht_republish_sweep_reseeded(u64::try_from(reseeded).unwrap_or(u64::MAX));
    SweepOutcome { reseeded, degraded }
}

/// Sweep slot: no worker, and none requested.
const SWEEP_IDLE: u8 = 0;
/// A worker owns the slot; nothing queued behind it.
const SWEEP_RUNNING: u8 = 1;
/// A worker owns the slot and a further sweep is queued behind it.
const SWEEP_QUEUED: u8 = 2;

/// RAII release for the sweep slot, for the abandon paths only.
///
/// The clean path releases through a `SWEEP_RUNNING -> SWEEP_IDLE`
/// compare-exchange and then disarms this, because releasing and re-checking
/// the queue MUST be one atomic step — a plain store would clobber a request
/// published between the check and the release. On the abandon paths —
/// shutdown, and a walk task cancelled under the worker at runtime teardown —
/// there is nothing to re-check: no worker survives them, so an unconditional
/// release is right.
struct SweepSlotGuard<'a> {
    state: &'a std::sync::atomic::AtomicU8,
    armed: bool,
}

impl Drop for SweepSlotGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.state
                .store(SWEEP_IDLE, std::sync::atomic::Ordering::Release);
        }
    }
}

/// Everything one lag-sweep worker borrows from [`run_republish`].
///
/// A struct rather than six positional parameters because four of the six
/// are `&Arc<_>` / `&_` and would otherwise be transposable at the call site.
#[derive(Clone, Copy)]
struct SweepSlot<'a> {
    /// Three-state slot: see `SWEEP_IDLE` / `SWEEP_RUNNING` / `SWEEP_QUEUED`.
    state: &'a Arc<std::sync::atomic::AtomicU8>,
    cache: &'a decdn_cache::CacheEngine,
    scheduler: &'a Arc<RepublishScheduler>,
    metrics: &'a Arc<crate::metrics::Metrics>,
    /// Cancelled by [`run_republish`] on its way out, so a walk in flight at
    /// shutdown is abandoned rather than classified as a degradation.
    shutdown: &'a CancellationToken,
    relay_foreign_namespaces: bool,
}

/// Request a lag sweep, starting a worker if the slot is free.
///
/// Detached, like the batch publish: the store walk costs one `status()` per
/// blob, and running it on the `select!` loop would stall shutdown and the
/// drain cycles. Cancelled on shutdown — the next lag, or the next boot,
/// re-seeds.
///
/// The cancellation is what keeps a clean restart quiet. The runtime cancels
/// before it flushes the store, and the `select!` below is `biased` with
/// cancellation first, so a worker polled any time after the flush takes the
/// cancel arm rather than observing the store it was walking disappear and
/// reporting that as a degradation. Nothing joins the worker, so it may outlive
/// the flush by a poll — it just cannot report anything once cancelled.
///
/// Coalescing re-runs rather than drops. Each pass re-derives the advertised
/// set once, at its start, so a lag observed mid-walk concerns commits that
/// snapshot cannot contain; skipping it would strand exactly the blobs the
/// sweep exists to recover. A request therefore survives every ordinary
/// outcome: it either starts a worker or moves the slot to `SWEEP_QUEUED`, and
/// the running worker's release is a compare-exchange that fails if a request
/// landed first.
///
/// Only shutdown discards a queued request instead of running it, and does so
/// deliberately — the next boot re-seeds. A panic inside the walk does not:
/// the walk runs in its own task, so the worker observes the panic as a failed
/// join rather than unwinding through it, takes its normal release path, and a
/// queued request earns its further pass.
fn spawn_lag_sweep(slot: &SweepSlot<'_>) {
    use std::sync::atomic::Ordering;
    loop {
        match slot.state.compare_exchange_weak(
            SWEEP_IDLE,
            SWEEP_RUNNING,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) => break,
            // A worker is mid-walk: queue behind it. Its release CAS will fail
            // and it will take another pass.
            Err(SWEEP_RUNNING) => {
                if slot
                    .state
                    .compare_exchange_weak(
                        SWEEP_RUNNING,
                        SWEEP_QUEUED,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    )
                    .is_ok()
                {
                    slot.metrics.dht_republish_lag_sweep_coalesced();
                    tracing::debug!(
                        "dht republish: lag sweep already running; queued a further pass"
                    );
                    return;
                }
            }
            // Already queued — one further pass covers this lag too, because
            // that pass has not taken its snapshot yet.
            Err(SWEEP_QUEUED) => {
                slot.metrics.dht_republish_lag_sweep_coalesced();
                tracing::debug!("dht republish: lag sweep already queued");
                return;
            }
            // Spurious failure or a state change under us; re-read and retry.
            Err(_) => {}
        }
    }

    let cache = slot.cache.clone();
    let scheduler = Arc::clone(slot.scheduler);
    let metrics = Arc::clone(slot.metrics);
    let state = Arc::clone(slot.state);
    let shutdown = slot.shutdown.clone();
    let relay_foreign_namespaces = slot.relay_foreign_namespaces;
    tokio::spawn(run_sweep_worker(
        state,
        cache,
        scheduler,
        metrics,
        shutdown,
        relay_foreign_namespaces,
    ));
}

/// One sweep worker: walk passes until a clean release or an abandon path.
/// Owns the `SWEEP_RUNNING` slot its spawner claimed; split from
/// [`spawn_lag_sweep`] so the slot-claim protocol and the worker loop each
/// stay readable on their own.
//
// Linear "spawn walk → join → release-or-repeat" loop. Splitting further
// would scatter the slot protocol's release invariant across helpers; the
// function body is one state machine.
#[allow(clippy::cognitive_complexity)]
async fn run_sweep_worker(
    state: Arc<std::sync::atomic::AtomicU8>,
    cache: decdn_cache::CacheEngine,
    scheduler: Arc<RepublishScheduler>,
    metrics: Arc<crate::metrics::Metrics>,
    shutdown: CancellationToken,
    relay_foreign_namespaces: bool,
) {
    use std::sync::atomic::Ordering;
    // RAII for the paths that leave without a successful release CAS:
    // shutdown, and a walk task cancelled under this worker at runtime
    // teardown. Either would otherwise strand the slot and disable every
    // later sweep for the process lifetime, while `lag_sweeps_total` kept
    // climbing — a wedge that reads as health.
    let mut guard = SweepSlotGuard {
        state: &state,
        armed: true,
    };
    loop {
        // The walk runs in its own task so a panic inside it (`iter_hashes`
        // goes through iroh-blobs, which sits outside the workspace
        // anti-panic lints) surfaces below as `JoinError::is_panic` rather
        // than unwinding through this worker. The worker then takes its
        // normal release path, which consumes a queued request instead of
        // discarding it. Same join-and-branch pattern as the runtime,
        // admin, and buyer pool layers (`Cargo.toml`'s
        // `panic = "unwind"` note).
        let mut walk = tokio::spawn({
            let cache = cache.clone();
            let scheduler = Arc::clone(&scheduler);
            let metrics = Arc::clone(&metrics);
            async move { lag_sweep(&cache, relay_foreign_namespaces, &scheduler, &metrics).await }
        });
        let joined = tokio::select! {
            biased;
            // Shutdown wins: the store is about to be flushed and closed,
            // so a walk that continues here reports its own teardown as a
            // store-walk failure. Abort it — nothing awaits it after this
            // — and let the slot guard release on the way out.
            () = shutdown.cancelled() => {
                walk.abort();
                tracing::debug!(
                    "dht republish: shutdown during a lag sweep; abandoning the walk"
                );
                return;
            }
            joined = &mut walk => joined,
        };
        match joined {
            Ok(outcome) => {
                tracing::info!(
                    reseeded = outcome.reseeded,
                    degraded = outcome.degraded,
                    "dht republish: lag sweep complete"
                );
            }
            Err(err) if err.is_panic() => {
                metrics.dht_republish_lag_sweep_panicked();
                tracing::error!(
                    error = %err,
                    "dht republish: lag sweep panicked; whatever the walk \
                     seeded before it died stays scheduled, and a queued \
                     request still runs"
                );
            }
            // Cancelled without this worker aborting it: the runtime is
            // tearing down. Leave through the guard, as on shutdown.
            Err(err) => {
                tracing::debug!(
                    error = %err,
                    "dht republish: lag sweep walk cancelled; abandoning"
                );
                return;
            }
        }
        if state
            .compare_exchange(
                SWEEP_RUNNING,
                SWEEP_IDLE,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok()
        {
            // Released cleanly with nothing queued. The guard must not
            // store again: a producer may already have claimed the slot.
            guard.armed = false;
            return;
        }
        // The CAS can only fail because a request arrived, so consume it
        // and take another pass.
        state.store(SWEEP_RUNNING, Ordering::Release);
    }
}

/// Long-running task: consumes a [`broadcast::Receiver<Hash>`] from
/// the cache, drives the scheduler, and publishes each drain cycle with
/// one `BatchStore` per receiver. A cache event only schedules: a hash that
/// has not announced goes ahead of the due records. Exits on `stop`, or on a
/// closed cache subscribe channel — which this task's own `CacheEngine` clone
/// makes unreachable in practice.
///
/// `stop` is owned by the runtime, which cancels it before flushing the cache
/// store. That ordering is what a detached lag sweep needs: the sweep selects
/// against this same token, so its walk is abandoned ahead of the flush rather
/// than on whatever tick this task next happens to be polled — a signal this
/// task had to forward would give no such guarantee.
///
/// Returns on shutdown so the runtime's `JoinSet` can drain it.
///
/// It sends only while this node participates: every receiver refuses a
/// record from a node outside the participating set. A node that does not
/// participate still schedules each inserted hash, and each tick still drops
/// evicted hashes and reschedules held ones, so after a join each held hash
/// publishes at its next due time.
//
// Linear "shutdown? new commit? tick?" select loop. Splitting would
// scatter the three-way priority across helpers; the function body
// is a flat dispatcher.
#[allow(
    clippy::cognitive_complexity,
    clippy::too_many_arguments,
    clippy::too_many_lines
)]
pub async fn run_republish(
    conns: Connections,
    self_id: PublicKey,
    routing: Arc<Mutex<RoutingTable>>,
    participating_set: Arc<dyn ParticipatingSet>,
    scheduler: Arc<RepublishScheduler>,
    cache: decdn_cache::CacheEngine,
    attestations: Arc<Attestations>,
    relay_foreign_namespaces: bool,
    metrics: Arc<crate::metrics::Metrics>,
    mut cache_inserts: broadcast::Receiver<iroh_blobs::Hash>,
    stop: CancellationToken,
) {
    let self_node_id = NodeId::from_bytes(*self_id.as_bytes());
    let publisher = Arc::new(Publisher {
        conns,
        self_node_id,
        cache: cache.clone(),
        attestations: Arc::clone(&attestations),
        scheduler: Arc::clone(&scheduler),
        metrics: Arc::clone(&metrics),
        gate: SendGate::default(),
    });
    // One sweep at a time, with a queued re-run rather than a dropped request.
    // A lag is a symptom of sustained commit pressure, so `Lagged` commonly
    // repeats; see `spawn_lag_sweep` for the slot protocol.
    let sweep_state = Arc::new(std::sync::atomic::AtomicU8::new(SWEEP_IDLE));
    // Use a relatively short polling interval — the driver wakes on
    // cache-insert events, on the scheduler ticking, OR on the
    // shutdown signal. A 1-second poll keeps the worst-case latency
    // between "hash became due" and its drain cycle bounded.
    let mut ticker = tokio::time::interval(Duration::from_secs(1));
    let mut last_cycle_us = None;
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    ticker.tick().await; // burn first tick

    loop {
        tokio::select! {
            biased;
            () = stop.cancelled() => {
                tracing::debug!("dht republish: shutdown signal received");
                return;
            }
            insert = cache_inserts.recv() => {
                match insert {
                    Ok(hash) => {
                        let hash_bytes = ContentHash::from_bytes(*hash.as_bytes());
                        // ADR 022 §STORE Flow "Drain cycle": a hash that has
                        // not announced goes ahead of the due records, or a
                        // freshly cached blob isn't discoverable for up to 50
                        // minutes. This arm only schedules, so a slow receiver
                        // holds back neither the next event nor the next cycle.
                        //
                        // A ranged fill announces once per completed block, and
                        // an announced hash's coverage widens on its next
                        // cycle (ADR 022 §Content Records and TTL). A hash
                        // whose publish reached no peer stays unannounced, so
                        // its next event puts it ahead again.
                        //
                        // A node that does not participate sends nothing: the
                        // hash waits for a steady-state due time.
                        if !scheduler.is_announced(&hash_bytes)
                            && participating_set.is_active(&self_node_id)
                        {
                            scheduler.schedule_first(hash_bytes);
                        } else {
                            scheduler.schedule_steady_if_absent(hash_bytes);
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(n)) => {
                        // ADR 022 §STORE Flow & the `subscribe_inserts`
                        // contract: the cache does not retain the missed
                        // hashes, so a lagged consumer MUST re-derive the
                        // held set rather than try to backfill. Without the
                        // sweep a hash announced inside the lag window stays
                        // undiscoverable until an operator restarts.
                        tracing::warn!(
                            missed = n,
                            "dht republish: cache-insert channel lagged; \
                             re-seeding the scheduler from local state"
                        );
                        metrics.dht_republish_lag_sweep();
                        spawn_lag_sweep(&SweepSlot {
                            state: &sweep_state,
                            cache: &cache,
                            scheduler: &scheduler,
                            metrics: &metrics,
                            shutdown: &stop,
                            relay_foreign_namespaces,
                        });
                    }
                    Err(broadcast::error::RecvError::Closed) => {
                        // Unreachable while this task holds a `CacheEngine`
                        // clone, which owns the sender. Terminal rather than
                        // `continue` because `recv` on a closed channel
                        // resolves instantly and forever: re-polling it in
                        // this biased `select!` starves the ticker and spins
                        // a core.
                        tracing::error!(
                            "dht republish: cache insert channel closed; stopping the republisher"
                        );
                        return;
                    }
                }
            }
            _ = ticker.tick() => {
                let (due, budget) =
                    plan_cycle(&scheduler, &routing, &*participating_set, now_us(), &mut last_cycle_us);
                report_lag(scheduler.lag(now_us()), scheduler.len(), &metrics);
                // ADR 022 §Content Records and TTL: "A node
                // stops re-publishing when it evicts the blob." Keep only
                // the still-held hashes; drop evicted ones from the
                // scheduler instead of re-adding them.
                let mut held = Vec::with_capacity(due.len());
                let mut store_faults = 0usize;
                for hash in due {
                    match holding(&cache, iroh_blobs::Hash::from_bytes(*hash.as_bytes())).await {
                        Holding::Blocks => held.push(hash),
                        // Nothing to announce until a block completes, whose
                        // event schedules the hash again. The node still
                        // serves the bytes, so their attestation stays.
                        Holding::Bytes => scheduler.unschedule(&hash),
                        Holding::Nothing => {
                            scheduler.unschedule(&hash);
                            attestations.release(hash.as_bytes());
                        }
                        Holding::Refused => {
                            scheduler.unschedule(&hash);
                            attestations.forget(hash.as_bytes());
                        }
                        // A store fault is not eviction evidence: keep the
                        // hash scheduled with a fresh steady-state draw and
                        // skip this cycle's publish, rather than advertising
                        // content the serve path cannot confirm — or worse,
                        // unscheduling it for the process lifetime.
                        Holding::Unknown => {
                            store_faults = store_faults.saturating_add(1);
                            scheduler.schedule_steady(hash);
                        }
                    }
                }
                if store_faults > 0 {
                    tracing::warn!(
                        faults = store_faults,
                        "dht republish: store queries faulted at the due-time \
                         gate; the affected hashes stay scheduled and retry on \
                         their next cycle"
                    );
                }
                if !held.is_empty() {
                    // Re-schedule with the steady-state jitter window first
                    // (ADR 022 §STORE Flow step 3 — fresh jitter draw per record per
                    // cycle). Doing it before the publish lets the publish run
                    // detached below, and an abandoned one still has its next
                    // turn. A hash that no peer accepts comes forward again
                    // once the publish ends.
                    for hash in &held {
                        scheduler.schedule_steady(*hash);
                    }
                    // A node that does not participate sends no batch; each
                    // held hash waits for its next cycle.
                    if !participating_set.is_active(&self_node_id) {
                        continue;
                    }
                    // One BatchStore per receiver (ADR 022 §STORE Flow
                    // Batched STORE) rather than a per-hash fan-out — the
                    // cycle's hashes share receiver sets, which is exactly
                    // what batching folds into a single RPC. The sets are the
                    // ones the drain admitted, so each batch stays within the
                    // cap. Fire it off the select loop: a slow or unreachable
                    // receiver would otherwise hold the loop for up to
                    // DHT_CLIENT_TIMEOUT, delaying the shutdown signal and
                    // every later cycle. The sweep is best-effort — abandoned
                    // on shutdown.
                    let groups = budget.into_groups(&held.iter().copied().collect());
                    let publisher = Arc::clone(&publisher);
                    tokio::spawn(async move { publisher.publish(held, groups).await });
                }
            }
        }
    }
}

/// Publish how late the publisher runs, and warn once it is late enough for
/// records to expire before their refresh.
fn report_lag(lag: Duration, scheduled: usize, metrics: &crate::metrics::Metrics) {
    metrics.dht_republish_lag(lag);
    if lag >= LAG_WARN
        && let Some(suppressed) = LAG_WARN_THROTTLE.admit()
    {
        tracing::warn!(
            lag_secs = lag.as_secs(),
            scheduled,
            suppressed,
            "dht republish: records wait too long for their turn and expire at the \
             receivers before their refresh; this node holds more blobs than it can \
             keep announced (ADR 022, STORE Flow)"
        );
    }
}

/// Plan one drain cycle at `now_us`: drain it from `scheduler` and group it by
/// receiver (ADR 022 §STORE Flow "Drain cycle").
///
/// The cycle takes new hashes, the records due now and the ones due within
/// [`REPUBLISH_LOOKAHEAD`] ([`RepublishScheduler::drain_cycle`]), until a
/// receiver's set would pass [`RECEIVER_CYCLE_CAP`]. New hashes take at most
/// [`NEW_HASH_SHARE`] of it while a record is overdue. Per-record jitter
/// spreads due times so thinly that a tick alone holds about one hash per
/// receiver. The cycle is empty when the previous non-empty cycle, recorded in
/// `last_cycle_us`, is less than [`CYCLE_MIN_SPACING`] old, less
/// [`CYCLE_SPACING_TOLERANCE`]. A `last_cycle_us` ahead of `now_us` means the
/// wall clock stepped back, and does not hold the cycle.
///
/// Lock order is queue → scheduled → routing: nothing takes a scheduler lock
/// while it holds the routing table.
fn plan_cycle(
    scheduler: &RepublishScheduler,
    routing: &Mutex<RoutingTable>,
    participating_set: &dyn ParticipatingSet,
    now_us: u64,
    last_cycle_us: &mut Option<u64>,
) -> (Vec<ContentHash>, ReceiverBudget) {
    let micros = |d: Duration| u64::try_from(d.as_micros()).unwrap_or(u64::MAX);
    let spacing_us = micros(CYCLE_MIN_SPACING.saturating_sub(CYCLE_SPACING_TOLERANCE));
    let mut budget = ReceiverBudget::default();
    if let Some(age_us) = last_cycle_us.and_then(|last| now_us.checked_sub(last))
        && age_us < spacing_us
    {
        return (Vec::new(), budget);
    }
    let horizon_us = now_us.saturating_add(micros(REPUBLISH_LOOKAHEAD));
    let drained = scheduler.drain_cycle(now_us, horizon_us, |hash, turn| {
        let receivers = with_lock(routing, "dht routing table", |table| {
            table.closest_active_unbounded(hash.as_bytes(), REPUBLISH_FANOUT, participating_set)
        });
        budget.admit(*hash, &receivers, turn)
    });
    if !drained.is_empty() {
        *last_cycle_us = Some(now_us);
    }
    (drained, budget)
}

/// What this node holds of a blob ([`holding`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Holding {
    /// The node refuses the hash ([`decdn_cache::CacheEngine::refuses`]): an
    /// operator or a notice list took it down, or the node keeps a corrupt blob
    /// out.
    Refused,
    /// No byte of the blob in the cache, and no entry in the list of what the
    /// node's own origin holds ([`decdn_cache::CacheEngine::origin_held_size`]).
    Nothing,
    /// Some verified bytes, and no whole discovery block: the node serves them
    /// and announces nothing.
    Bytes,
    /// At least one whole discovery block, or an entry in the list of what the
    /// node's own origin holds: the node announces the hash. A partial holder counts, not only
    /// a complete one.
    Blocks,
    /// The store query faulted, so the question has no answer.
    Unknown,
}

/// What this node holds of `hash` now. The republisher asks it at each due
/// time, so it stops announcing content that left the node, and the
/// attestation refresh asks it before it works for a blob.
///
/// Origin-held counts, not just the local store. `CacheEngine::coverage`
/// derives its bitmap from cached blocks only, but a discovery open answers
/// origin-held content as held (the serve path's own-origin tier) — so a
/// filesystem or pinned-origin hash that was never imported would be
/// answered as held at open time and yet dropped here at its first due time,
/// publishing no record at all. Both bulk seeds feed exactly that content
/// in, so a cache-only check silently discards what they schedule.
///
/// A store error is [`Holding::Unknown`], never [`Holding::Nothing`]: an
/// unreadable store is no evidence that the blob is gone. Folding it into "no
/// longer held" would have the republisher drop the hash from the announce set
/// for the process lifetime, and drop its attestation's file, on a transient
/// store blip.
///
/// Every read is in-memory or local; the live origin probe is deliberately not
/// used, because this runs per hash per republish cycle.
///
/// This gate is also what drops a partial the bulk seeds scheduled without
/// reading its coverage ([`decdn_cache::CacheEngine::iter_hashes`]): one that
/// covers no discovery block leaves the schedule until a later completed block
/// announces it or a later seed re-adds it.
pub(crate) async fn holding(cache: &decdn_cache::CacheEngine, hash: iroh_blobs::Hash) -> Holding {
    if cache.refuses(hash) {
        return Holding::Refused;
    }
    // `origin_held_size` applies the live refusal filter itself, so a
    // blacklisted or operator-evicted hash cannot re-enter through it. It is
    // an in-memory index read that cannot fault, so it answers first.
    if cache.origin_held_size(hash).is_some() {
        return Holding::Blocks;
    }
    let held = match cache.coverage(hash).await {
        Ok(coverage) if !coverage.is_empty() => return Holding::Blocks,
        Ok(_) => cache.present_ranges(hash).await,
        Err(err) => Err(err),
    };
    match held {
        Ok(present) if present.is_empty() => Holding::Nothing,
        Ok(_) => Holding::Bytes,
        Err(err) => {
            tracing::debug!(
                %hash,
                error = %err.display_chain(),
                "store query faulted; whether the node holds the blob is unknown"
            );
            Holding::Unknown
        }
    }
}

/// Derive `hash`'s current [`Coverage`] from the cache, folding any store
/// fault into [`Coverage::empty`] — a republish that can't answer the
/// coverage question advertises nothing for this cycle rather than
/// blocking on it; the hash stays scheduled and retries next cycle via the
/// [`holding`] due-time gate. Coverage the node cannot size under a
/// size proof is no coverage: the node serves no blob it cannot prove the
/// size of (ADR 005 § Bounded byte ranges), so it advertises none. The
/// coverage is cut for the wire ([`Coverage::for_wire`]), so the record of a
/// blob past `MAX_DISCOVERABLE_BLOB_BYTES` still decodes.
///
/// A hash in the origin-held index covers every block, cached or not: the node
/// serves any block of it from its own origin (ADR 005 § Coverage
/// consistency).
async fn fetch_coverage(cache: &decdn_cache::CacheEngine, hash: ContentHash) -> Coverage {
    let h = iroh_blobs::Hash::from_bytes(*hash.as_bytes());
    if let Some(size) = cache.origin_held_size(h) {
        let blocks = decdn_protocol::num_blocks(size);
        return Coverage::for_wire(blocks, 0..blocks);
    }
    match cache.coverage_sized(h).await {
        Ok((coverage, Some(size))) => {
            if cache.size_proof(h, size).await.is_none() {
                tracing::debug!(
                    hash = ?hash,
                    size,
                    "dht republish: no size proof held; not advertising this cycle"
                );
                return Coverage::empty();
            }
            Coverage::for_wire(decdn_protocol::num_blocks(size), coverage.covered_blocks())
        }
        Ok(_) => Coverage::empty(),
        Err(err) => {
            tracing::debug!(
                hash = ?hash,
                error = %err.display_chain(),
                "dht republish: coverage query faulted; not advertising this cycle"
            );
            Coverage::empty()
        }
    }
}

/// The origin attestation to publish `hash` with (ADR 022 § Origin
/// Attestation): the live one the node holds that expires last, else its own
/// when its operator holds an origin seat, signed in the namespaces whose
/// origin roots hold the hash ([`Attestations::attest_own`]). `None` when it
/// has neither, which asks for a refresh of the hash ([`Attestations::want`]).
async fn attestation_for(
    cache: &decdn_cache::CacheEngine,
    attestations: &Attestations,
    hash: ContentHash,
) -> Option<OriginAttestation> {
    let mut attestation = attestations.live(hash.as_bytes(), decdn_cache::ANY_NAMESPACE);
    if attestation.is_none() && attestations.can_attest_own() {
        let holding = cache
            .origin_namespaces_holding(iroh_blobs::Hash::from_bytes(*hash.as_bytes()))
            .await;
        attestation = attestations.attest_own(*hash.as_bytes(), &holding);
    }
    if attestation.is_none() {
        attestations.want(*hash.as_bytes(), decdn_cache::ANY_NAMESPACE);
        tracing::debug!(
            hash = ?hash,
            "dht republish: no live origin attestation held; not advertising this cycle"
        );
    }
    attestation
}

/// One drain cycle's `receiver → hashes` grouping, which is also the
/// admission rule of [`RepublishScheduler::drain_cycle`].
///
/// The grouping that admits a hash is the grouping that publishes it:
/// [`Publisher::publish`] sends exactly these sets rather than asking the routing
/// table again. A peer that joins the table between the two steps cannot then
/// collect uncharged hashes and push its batch past the cap.
#[derive(Debug, Default)]
struct ReceiverBudget {
    groups: HashMap<NodeId, Vec<ContentHash>>,
}

impl ReceiverBudget {
    /// Add `hash` to the set of each of `receivers` — its K+3 closest peers
    /// (ADR 022 §STORE Flow step 1) — unless one of those sets is already at
    /// the cap of `turn` ([`Turn::receiver_cap`]); then nothing is added and
    /// the answer is `false`.
    ///
    /// A hash with no receivers (boot before bootstrap) publishes nothing. A
    /// new or a due one is admitted all the same, so the due-time gate still
    /// drops it once it is evicted. A look-ahead hash is refused: pulling it
    /// forward would only spend its refresh.
    fn admit(&mut self, hash: ContentHash, receivers: &[NodeId], turn: Turn) -> bool {
        if receivers.is_empty() {
            return turn != Turn::Ahead;
        }
        let cap = turn.receiver_cap();
        let full = |peer: &NodeId| self.groups.get(peer).map_or(0, Vec::len) >= cap;
        if receivers.iter().any(full) {
            return false;
        }
        for peer in receivers {
            self.groups.entry(*peer).or_default().push(hash);
        }
        true
    }

    /// The per-receiver sets, keeping only the hashes in `held`. A hash the
    /// due-time gate dropped (evicted, or a store fault) leaves every set, and
    /// a receiver left with nothing gets no batch.
    fn into_groups(self, held: &HashSet<ContentHash>) -> HashMap<NodeId, Vec<ContentHash>> {
        self.groups
            .into_iter()
            .filter_map(|(peer, mut hashes)| {
                hashes.retain(|h| held.contains(h));
                (!hashes.is_empty()).then_some((peer, hashes))
            })
            .collect()
    }
}

/// Lets one cycle's batches out at a time, [`CYCLE_MIN_SPACING`] apart less
/// [`CYCLE_SPACING_TOLERANCE`].
///
/// [`plan_cycle`] spaces the planning. The sending needs its own spacing: a
/// cycle builds its records first, which can read the node's origin, so a slow
/// cycle would otherwise send together with the one planned after it and pass
/// the receivers' per-peer burst.
#[derive(Debug, Default)]
struct SendGate {
    /// When the last cycle passed. The lock is fair, so cycles pass in the
    /// order they are ready.
    last: tokio::sync::Mutex<Option<Instant>>,
}

impl SendGate {
    /// Wait for this cycle's turn to send.
    async fn pass(&self) {
        let mut last = self.last.lock().await;
        if let Some(at) = *last {
            let spacing = CYCLE_MIN_SPACING.saturating_sub(CYCLE_SPACING_TOLERANCE);
            tokio::time::sleep_until(at + spacing).await;
        }
        *last = Some(Instant::now());
    }
}

/// What [`run_republish`] needs to publish a planned cycle, shared by the
/// detached task of every cycle.
struct Publisher {
    conns: Connections,
    self_node_id: NodeId,
    cache: decdn_cache::CacheEngine,
    attestations: Arc<Attestations>,
    scheduler: Arc<RepublishScheduler>,
    metrics: Arc<crate::metrics::Metrics>,
    gate: SendGate,
}

impl Publisher {
    /// Publish a cycle: `held` is every hash it drained and still holds, and
    /// `groups` the `receiver → hashes` sets ([`ReceiverBudget::into_groups`]).
    /// Each receiver gets one `BatchStore` (ADR 022 §STORE Flow Batched STORE)
    /// from its own task, so a slow peer doesn't stall the rest of the cycle.
    ///
    /// A hash counts as announced as soon as one peer accepts it. One that no
    /// peer accepted — every receiver refused or failed, or the routing table
    /// is still empty — is retried ([`RepublishScheduler::schedule_retry`]). A
    /// record that only some receivers refused waits for its next republish.
    ///
    /// A hash with no record to send leaves every batch and is not retried
    /// ([`Self::records`]).
    async fn publish(&self, held: Vec<ContentHash>, groups: HashMap<NodeId, Vec<ContentHash>>) {
        let addressed: HashSet<ContentHash> = groups.values().flatten().copied().collect();
        // Derive each record once, up front, and share it across every
        // receiver's batch, so every receiver of a hash sees the same one.
        let records = Arc::new(self.records(&addressed).await);
        let mut unaccepted: HashSet<ContentHash> = held
            .into_iter()
            .filter(|h| records.contains_key(h) || !addressed.contains(h))
            .collect();
        if !records.is_empty() {
            self.gate.pass().await;
        }
        let mut batches = tokio::task::JoinSet::new();
        for (peer, mut hashes) in groups {
            hashes.retain(|h| records.contains_key(h));
            if !hashes.is_empty() {
                let (conns, records) = (self.conns.clone(), Arc::clone(&records));
                batches.spawn(send_batch(conns, self.self_node_id, peer, hashes, records));
            }
        }
        while let Some(batch) = batches.join_next().await {
            let accepted = batch.unwrap_or_default();
            self.metrics
                .dht_store_published(u64::try_from(accepted.len()).unwrap_or(u64::MAX));
            for hash in accepted {
                if unaccepted.remove(&hash) {
                    self.scheduler.mark_announced(hash);
                }
            }
        }
        if !unaccepted.is_empty() {
            tracing::debug!(
                hashes = unaccepted.len(),
                "dht republish: no peer accepted these records; retrying them after a delay"
            );
        }
        for hash in unaccepted {
            self.scheduler.schedule_retry(hash);
        }
    }

    /// The record of each of `hashes` that has one.
    ///
    /// A hash with empty coverage has none: its record would advertise no
    /// block a requester can fetch. That covers a partial with no whole block,
    /// a coverage query that faulted, and the empty blob, which spans no block
    /// and is discoverable by a stream open alone (ADR 005 § Coverage
    /// consistency). A hash with no live origin attestation has none either
    /// (ADR 022 § Origin Attestation): it stays scheduled, and publishes once
    /// the node pulls it from an attested upstream, or its operator takes an
    /// origin seat and its own backend holds the hash.
    async fn records(&self, hashes: &HashSet<ContentHash>) -> Records {
        let mut records = HashMap::with_capacity(hashes.len());
        for &hash in hashes {
            let coverage = fetch_coverage(&self.cache, hash).await;
            if coverage.is_empty() {
                continue;
            }
            if let Some(attestation) = attestation_for(&self.cache, &self.attestations, hash).await
            {
                records.insert(hash, (coverage, attestation));
            }
        }
        records
    }
}

/// What a cycle publishes for each of its hashes.
type Records = HashMap<ContentHash, (Coverage, OriginAttestation)>;

/// Send `peer` the records of `hashes` as one `BatchStore`, and return the
/// hashes it accepted. The cycle cap holds the set to one batch.
async fn send_batch(
    conns: Connections,
    self_node_id: NodeId,
    peer: NodeId,
    hashes: Vec<ContentHash>,
    records: Arc<Records>,
) -> Vec<ContentHash> {
    let target_pk = match PublicKey::from_bytes(peer.as_bytes()) {
        Ok(k) => k,
        Err(e) => {
            tracing::warn!(
                peer = %peer,
                error = %e,
                "dht republish: routing-table peer not a valid public key"
            );
            return Vec::new();
        }
    };
    let entries: Vec<(ContentHash, Coverage, OriginAttestation)> = hashes
        .iter()
        .filter_map(|h| {
            records
                .get(h)
                .map(|(coverage, attestation)| (*h, coverage.clone(), attestation.clone()))
        })
        .collect();
    let batch = hashes.len();
    match client::batch_store(&conns, EndpointAddr::new(target_pk), entries, self_node_id).await {
        Ok(ack) => {
            let accepted = accepted_in_batch(hashes, &ack.results);
            let rejected = batch.saturating_sub(accepted.len());
            if rejected > 0 {
                tracing::debug!(
                    peer = %peer,
                    rejected,
                    batch,
                    "dht republish: peer rejected some records (rate limit, origin attestation \
                     not valid there, this node not participating there, or over quota)"
                );
            }
            accepted
        }
        Err(e) => {
            tracing::debug!(
                peer = %peer,
                batch,
                error = %e,
                "dht republish: BatchStore request failed"
            );
            Vec::new()
        }
    }
}

/// The hashes of a batch that a `BatchStoreAck` accepted. `results` answers
/// `hashes` in request order; a hash it does not answer is not accepted.
fn accepted_in_batch(hashes: Vec<ContentHash>, results: &[bool]) -> Vec<ContentHash> {
    hashes
        .into_iter()
        .zip(results)
        .filter_map(|(hash, accepted)| accepted.then_some(hash))
        .collect()
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]
mod tests;
