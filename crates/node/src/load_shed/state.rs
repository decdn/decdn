//! Live in-flight serve counters: one node-wide count and one per client,
//! generalizing the per-lane atomic-count admission technique to a node-wide
//! resource gate. A [`ShedSlot`] holds one admitted stream's place and releases
//! it on every exit — success, error, `?`, disconnect, panic — via `Drop`.
//!
//! A slot counts against its client from admission, and against the node only
//! once [`ShedSlot::promote`] runs at the stream's first credit. So an unpaid
//! stream sheds no other client, and a client cannot pass its own cap by
//! opening streams before it pays for any of them.
//!
//! # Stalled streams
//!
//! A paid stream that waits on its client (for a proof, or for the client to
//! read) keeps its slot and its blob pin. [`ShedSlot::wait_on_client`] times
//! those waits. The stream pays for them in bytes ([`ShedSlot::pay`]), at
//! [`STALL_GRACE`] for each chunk: the bytes of its first credit, then the paid
//! bytes that the node sends it. A stream whose waits pass what it paid for is
//! **stalled** while it waits. The state keeps the waiting streams ordered by
//! the instant each one stalls, so [`ShedState::end_longest_stalled`] takes the
//! first. Time the stream spends on this node's own work, such as a store read
//! or a fill, never counts.
//!
//! A proof can credit a single byte, so no proof buys a fixed time: neither the
//! first proof of a new stream nor a later one holds a slot for the price of a
//! byte.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use alloy::primitives::B256;
use dashmap::DashMap;
use decdn_protocol::CHUNK_BYTES;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

/// How long a paid stream may wait on its client for each chunk of bytes it
/// pays with, before it counts as stalled (ADR 005 § Stalled streams). It is
/// also the longest wait a stream can have paid for. It equals
/// [`PREEMPT_GRACE`](crate::dispatch::PREEMPT_GRACE), the grace an unpaid
/// connection has on its work slot.
pub const STALL_GRACE: Duration = crate::dispatch::PREEMPT_GRACE;

/// A stream that waits on its client: the instant it stalls, then its slot's
/// id, which keeps two streams of one instant apart.
type WaitKey = (Instant, u64);

/// Tells one stream to end, and why.
#[derive(Debug, Default)]
struct EndSignal {
    /// Set once the stream must end.
    ended: CancellationToken,
    /// Whether the stream ends because the node's free disk is low, and not to
    /// make room for another stream. Written before [`Self::ended`] is set.
    low_disk: AtomicBool,
}

impl EndSignal {
    /// Tell the stream to end. Always `true`.
    fn end(&self, low_disk: bool) -> bool {
        self.low_disk.store(low_disk, Ordering::Release);
        self.ended.cancel();
        true
    }
}

/// Node-wide and per-client in-flight serve counts. Held in an `Arc` so a
/// [`ShedSlot`] can outlive the borrow that created it.
#[derive(Debug, Default)]
pub struct ShedState {
    node_active: AtomicU32,
    per_client: DashMap<B256, Arc<AtomicU32>>,
    /// The id the next slot gets.
    next_slot: AtomicU64,
    /// The end signals of the streams that wait on their client now, the one
    /// that stalls first in front.
    waiting: Mutex<BTreeMap<WaitKey, Arc<EndSignal>>>,
}

impl ShedState {
    /// A counter with nothing in flight, already wrapped so [`ShedSlot`]s can
    /// hold it.
    #[must_use]
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// `(node_in_flight, client_in_flight)`. A client with no entry counts 0.
    #[must_use]
    pub fn counts(&self, client: B256) -> (u32, u32) {
        let node = self.node_active.load(Ordering::Relaxed);
        let per = self
            .per_client
            .get(&client)
            .map_or(0, |c| c.load(Ordering::Relaxed));
        (node, per)
    }

    /// Node-wide serves in flight across all clients — the same count
    /// [`Self::counts`] returns as its first element, without needing a client
    /// key. Sampled onto the `decdn_load_shed_streams_in_flight` gauge so an
    /// operator can read live concurrency against the shed high-water mark.
    #[must_use]
    pub fn node_in_flight(&self) -> u32 {
        self.node_active.load(Ordering::Relaxed)
    }

    /// The streams that wait on their client now.
    fn waiting(&self) -> MutexGuard<'_, BTreeMap<WaitKey, Arc<EndSignal>>> {
        self.waiting.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether a paid stream is stalled now, so a newcomer can take its place.
    #[must_use]
    pub fn has_stalled(&self) -> bool {
        let now = Instant::now();
        self.waiting()
            .first_key_value()
            .is_some_and(|((stalls_at, _), _)| *stalls_at <= now)
    }

    /// Tell the stream that has been stalled the longest to end
    /// ([`SlotWait::ended`]). Returns whether there was one. Each call takes
    /// another stream.
    pub fn end_longest_stalled(&self) -> bool {
        self.take_longest_stalled()
            .is_some_and(|signal| signal.end(false))
    }

    /// [`Self::end_longest_stalled`] on a node whose free disk is low, for the
    /// blob that the stream pins ([`ShedSlot::ended_for_disk`]).
    pub fn end_longest_stalled_for_disk(&self) -> bool {
        self.take_longest_stalled()
            .is_some_and(|signal| signal.end(true))
    }

    /// Take the stream that has been stalled the longest out of the waiting
    /// ones.
    fn take_longest_stalled(&self) -> Option<Arc<EndSignal>> {
        let now = Instant::now();
        let mut waiting = self.waiting();
        let first = waiting.first_entry()?;
        (first.key().0 <= now).then(|| first.remove())
    }

    /// Increment both counters and hand back the RAII slot.
    #[must_use]
    pub fn acquire(self: &Arc<Self>, client: B256) -> ShedSlot {
        let mut slot = self.reserve(client);
        slot.promote();
        slot
    }

    /// Increment the per-client counter alone and hand back the RAII slot. The
    /// slot counts against the node once [`ShedSlot::promote`] runs.
    #[must_use]
    pub fn reserve(self: &Arc<Self>, client: B256) -> ShedSlot {
        let counter = self
            .per_client
            .entry(client)
            .or_insert_with(|| Arc::new(AtomicU32::new(0)))
            .clone();
        counter.fetch_add(1, Ordering::Relaxed);
        ShedSlot {
            state: Arc::clone(self),
            client,
            counter,
            node_wide: false,
            id: self.next_slot.fetch_add(1, Ordering::Relaxed),
            left: Duration::ZERO,
            signal: Arc::default(),
        }
    }
}

/// RAII place for one admitted serve. `Drop` releases the node-wide and
/// per-client counts on every exit path, so a finished stream always frees its
/// slot; the count is owned here, never decremented by hand.
#[derive(Debug)]
pub struct ShedSlot {
    state: Arc<ShedState>,
    client: B256,
    counter: Arc<AtomicU32>,
    /// Whether the slot counts against the node as well as its client.
    node_wide: bool,
    /// The slot's id, unique in its [`ShedState`].
    id: u64,
    /// How long the stream may still wait on its client before it stalls, at
    /// most [`STALL_GRACE`].
    left: Duration,
    /// Set once the stream must end.
    signal: Arc<EndSignal>,
}

impl ShedSlot {
    /// Count the slot against the node too. A second call does nothing.
    pub fn promote(&mut self) {
        if !self.node_wide {
            self.node_wide = true;
            self.state.node_active.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Start a wait on the stream's client. It ends when the guard drops. A
    /// slot that does not count against the node frees nothing, so its waits
    /// never stall. The caller times no wait of a free stream, which keeps its
    /// place.
    pub fn wait_on_client(&mut self) -> SlotWait<'_> {
        let stalls_at = Instant::now() + self.left;
        if self.node_wide && !self.signal.ended.is_cancelled() {
            self.state
                .waiting()
                .insert((stalls_at, self.id), Arc::clone(&self.signal));
        }
        SlotWait {
            slot: self,
            stalls_at,
        }
    }

    /// Pay for the stream's next waits with `bytes`, at [`STALL_GRACE`] for each
    /// chunk. Unused time does not add up past one grace.
    pub fn pay(&mut self, bytes: u64) {
        let paid_for =
            STALL_GRACE.as_nanos().saturating_mul(u128::from(bytes)) / u128::from(CHUNK_BYTES);
        let paid_for = Duration::from_nanos(u64::try_from(paid_for).unwrap_or(u64::MAX));
        self.left = self.left.saturating_add(paid_for).min(STALL_GRACE);
    }

    /// Give up the waits the stream has paid for, because the node returned the
    /// bytes that paid for them.
    pub const fn forfeit(&mut self) {
        self.left = Duration::ZERO;
    }

    /// Whether the stream was told to end because the node's free disk is low
    /// ([`ShedState::end_longest_stalled_for_disk`]).
    #[must_use]
    pub fn ended_for_disk(&self) -> bool {
        self.signal.low_disk.load(Ordering::Acquire)
    }
}

/// One wait of a stream on its client, from [`ShedSlot::wait_on_client`].
#[derive(Debug)]
#[must_use = "the wait ends when this drops"]
pub struct SlotWait<'a> {
    slot: &'a mut ShedSlot,
    /// When the stream stalls, if the wait lasts that long.
    stalls_at: Instant,
}

impl SlotWait<'_> {
    /// When the stream stalls, if the wait lasts that long.
    #[must_use]
    pub const fn stalls_at(&self) -> Instant {
        self.stalls_at
    }

    /// Resolve once the stream must end.
    pub async fn ended(&self) {
        self.slot.signal.ended.cancelled().await;
    }
}

impl Drop for SlotWait<'_> {
    fn drop(&mut self) {
        self.slot
            .state
            .waiting()
            .remove(&(self.stalls_at, self.slot.id));
        // Never below zero, so that the next chunk sent pays for a whole grace:
        // a client that was slow once is not held to it for the rest of the
        // stream.
        self.slot.left = self.stalls_at.saturating_duration_since(Instant::now());
    }
}

impl Drop for ShedSlot {
    fn drop(&mut self) {
        if self.node_wide {
            self.state
                .node_active
                .update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                    n.saturating_sub(1)
                });
        }
        self.counter
            .update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                n.saturating_sub(1)
            });
        // Best-effort prune: only removes if whatever is currently mapped for
        // this key is zero; a concurrently-recreated live entry is left intact
        // (remove_if re-checks under the shard lock).
        self.state
            .per_client
            .remove_if(&self.client, |_, c| c.load(Ordering::Relaxed) == 0);
    }
}

#[cfg(test)]
mod tests;
