//! The client's acquire loop (ADR 039 § Dynamic segmentation and
//! tail-stealing): fill a list of byte ranges of one
//! blob from the paid sources a [`SourceSet`] holds, all writing into ONE shared
//! [`IngestStore`], until every byte is present, a fault only the human can fix
//! arrives, the sources agree the blob cannot be had, or the [`StopPolicy`]
//! gives up.
//!
//! # Lanes
//!
//! A lane is one source's paid delivery: a worker future that drives
//! [`fill_gap`] over one range at a time. The loop starts lanes up to
//! [`AcquireEnv::max_lanes`], nearest source first, and only for a source that
//! covers work still to do. A lane ends when it faults or finds nothing to
//! take; the loop reports the fault to the [`SourceSet`], which cools the
//! source, parks it until the deposit rises, or excludes it, and starts
//! another. With no lane running or building and none to start, one standby
//! ([`crate::SourceRole::Standby`]) starts. A cooled source comes back on its
//! cached lane. Lane builds and
//! discovery run as futures inside the loop's one `select!`, so a slow RPC never
//! pauses a streaming lane.
//!
//! # Work
//!
//! The ranges' missing bytes are spread once across the first lanes that start,
//! by discovery-block coverage ([`crate::coverage_plan::spread_segments`]): each
//! block goes to one covering lane, rarest-cover-first, and a run several lanes
//! hold whole is split evenly across them (`split_evenly`). Coverage is a
//! preference (#2225): a lane takes what it covers first, and a block no
//! running lane covers goes to any lane, whose node serves it by pull-through,
//! while discovery keeps looking for a node that covers it. A lane with nothing
//! queued first relieves a slow source ([below](#slow-sources)), and else
//! *steals* from a range in flight ([`steal_split`]). It steals
//! inside the range's covered suffix: the blocks it covers, from the range's
//! end back to, but not including, the nearest block it does not cover. Of
//! the ranges in flight, it picks the one whose covered suffix misses the
//! most, and takes the aligned tail of that range's missing remainder. So a
//! fast source keeps helping a slow one, and a lane that joins late starts by
//! stealing. The split weighs the remainder by the two lanes' observed rates,
//! so at steady rates one steal leaves both finishing together, unless the
//! covered suffix starts past that split: then the split moves to the
//! suffix's start and the victim keeps more than its share. The split
//! lies past the bytes the victim has already received, and the victim keeps
//! the front of the rest, so it still has work after the steal. It keeps its
//! open stream: the steal lowers the victim's end to the split
//! ([`Work::pick`]), and the victim stops there.
//!
//! # Slow sources
//!
//! A source's speed is that of its streams together, ended ones included, over
//! the trailing [`PACE_WINDOW`] in which one of them streamed. The time before
//! the first byte of a range and a wait for the consumer do not count. The
//! speed stays with the source for the whole acquire, so a slow one that starts
//! again is known to be slow. Only a speed measured over a whole window counts
//! against a source, and only while the source needs longer than
//! [`RELIEF_GRACE`] for what it has left.
//!
//! - **Beside a faster one.** A source that runs at no more than a
//!   quarter of the speed of a lane with nothing to take
//!   ([`SLOW_SOURCE_FACTOR`]) loses its whole remainder to that lane, past its
//!   verified frontier and with no size floor, before any healthy steal. Where
//!   the faster node does not cover the remainder, it serves it by
//!   pull-through, unless the lane is barred from that. Under consumption
//!   pacing, a lane parked on the consumer takes over a slow lane ahead of it
//!   too. A lane's own worker parked with nothing to take looks for such a lane
//!   every [`STEAL_RECHECK`]. The slow source cools as a stalled one does. A
//!   source whose last range ended in a fault of its own takes nothing over
//!   until it serves again ([`Work::is_broken`]).
//! - **Alone below the target.** With [`AcquireEnv::min_throughput_bps`], the
//!   only source that runs gives its work back while it is below the target, no
//!   other source starts beside it, and another one can take over at once: a
//!   lane that waits, or a source that the loop would start then, such as a
//!   standby, an origin or a node over the lane cap, unless it is known to be no
//!   faster or its last start failed. A standby or an origin takes over only
//!   once the slow source ran alone for a whole window. The source is held for
//!   the base cooldown, without blame, and rests until no other source takes the
//!   work, the one that has it gives way at a lower speed, or that one is so slow
//!   that this source can start beside it and relieve it by the first rule. Each
//!   source gives way like this at most once, so a slow link of this side moves
//!   the work at most once per source.
//!
//! # Lane correctness: one unit per worker, one worker per lane by default
//!
//! Each worker holds EXACTLY ONE outstanding range at a time (structural: the
//! worker loop drives one `fill_gap` to completion before it picks the next
//! range), and each source has at most one lane. A lane runs one worker, so
//! parallelism comes from having many sources. The one exception (#2231,
//! #2230, #2252): a queued range no idle worker takes, such as a faulted
//! lane's remainder or one of a queue of runs, goes to a busy lane on an
//! extra worker, granted by the lane's [`LaneWiden`], so the range does not
//! wait behind the busy lane's whole range. A lane runs as many extra
//! workers as its `LaneWiden` grants, one per range. The busy lane covers part of the range; or, when part of the range
//! has no running lane that covers it, it is any busy lane not barred from
//! pull-through, and its node serves that part by pull-through. The loop asks
//! as workers end and lanes build, and again after `GROWTH_RETRY` while a
//! `grow` grants nothing, or while a range has no lane to ask and a running
//! lane has a [`LaneWiden`]: a worker that takes its next range wakes no
//! pass (#2252). A lane whose node refuses its extra stream waits,
//! from `GROWTH_RETRY` and doubling, before it is asked again. A lane with a
//! [`LaneWiden`] gives its [`LaneLease`] back when its own worker ends, and
//! starts again only on a stream `grow` grants. The extra worker shares the
//! lane's `(ctx, ledger)`: several streams on one `(signer, provider)` lane
//! share its one voucher ledger, which serializes their issuance (ADR 003 §
//! Concurrent Streams). It takes one piece, never steals, and gives its grant
//! back when it stops. A fault on it stops only that stream and does not cool
//! the node while the lane's own worker runs; once that worker has stopped,
//! the extra is the lane's last live worker and its fault is the lane's,
//! charged once per outage: a node already charged with no verified byte
//! since is not charged again.
//!
//! # Stopping a lane: closing the double-pay
//!
//! A worker's `fill_gap` runs under a [`tokio::select!`] against a
//! progress-relative watchdog and the lane's yield and retire signals, so it
//! can be interrupted mid-fetch. Because [`crate::ClientRangedStore::ingest_stream`] durably
//! checkpoints verified groups every `INGEST_CHECKPOINT_BYTES` as it streams,
//! dropping the `fill_gap` future keeps every checkpointed prefix in the store:
//! [`RangedStore::missing_ranges`](decdn_bao_range::RangedStore::missing_ranges)
//! then reports only the un-checkpointed remainder. A cancel re-fetches at most
//! the batch being written and the batch filling (two `INGEST_CHECKPOINT_BYTES`
//! intervals), never a byte an earlier checkpoint made present. A cancel
//! re-queues the remainder, and a later pick opens a new stream for it. Four
//! events end a lane's leg before its range ends, and only a steal and a slow
//! source's handover keep the open stream:
//!
//! - **Steal.** When a freed worker steals a busy victim's tail `[split, end)`,
//!   `Work::pick` trims the victim's assignment to `[start, split)` and lowers
//!   the victim's end to `split`, both under the `Work` lock. The split lies at
//!   least `MIN_VICTIM_KEEP` past the victim's verified frontier, durable or
//!   not. From then on the victim's pull pays ahead no further than `split`,
//!   apart from up to two chunk groups past the bytes it received. Its leg
//!   stops on its open stream once its verified prefix reaches `split`
//!   ([`fill_gap`]), closes the stream with no further voucher, and ends its
//!   unit as complete, with nothing to re-queue. So the stolen tail is
//!   fetched (and paid for) by ONE source, apart from the credit the victim
//!   paid before the steal and those two chunk groups, and the victim opens
//!   no new stream for the part it keeps.
//! - **Handover of a slow source.** As a steal, with the split at the
//!   victim's verified frontier. The lane then ends as faulted. Its stream is
//!   dropped when it does not stop within [`RELIEF_GRACE`], with or without a
//!   watchdog, so the bytes it verified and did not checkpoint are fetched
//!   again, as after a stall.
//! - **Yield.** Under consumption pacing, a lane parked on the consumer gives
//!   its range back when an earlier range is queued, or when a slow lane holds
//!   one ([`yield_to_front`]). It re-queues the remainder and picks the earlier
//!   range.
//! - **Stall / fault.** A lane with no verified progress for the lane watchdog
//!   ([`LANE_WATCHDOG`]), or whose `fill_gap` returns an `Err`, re-queues the
//!   UN-fetched remainder of its range to `pending` and ends. The loop
//!   classifies the fault ([`crate::classify`]): a fatal one ends the acquire
//!   with that typed error, anything else is the [`SourceSet`]'s to act on.
//!   Verified bytes already stored are never refetched.

use std::collections::{HashMap, HashSet, VecDeque};
use std::num::NonZeroU64;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use alloy::primitives::{Address, U256};
use bao_tree::ChunkRanges;
use decdn_bao_range::{AlignedRange, align_range};
use decdn_protocol::{Coverage, num_blocks};
use futures_util::FutureExt as _;
use futures_util::StreamExt as _;
use futures_util::stream::FuturesUnordered;
use tokio::sync::{Mutex as AsyncMutex, Notify, SetOnce};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::coverage_plan::{
    SourceCoverage, covered_part, covered_suffix_start, covers_byte_range, spread_segments,
};
use crate::credential::{
    CredentialSlot, CredentialView, FundingNeeded, QuoteMax, RunDemand, unix_now,
};
use crate::driver::{
    ACQUIRE_WAKE_INTERVAL, DriveCounters, PacingWait, SharedPool, UnitProgress, WaitReason,
    contiguous_byte_ranges, fill_gap, ranges_content_len,
};
use crate::fault::{Fault, LaneBuildFault, SourceTooSlow, escrow_untracked};
use crate::health::PeerHealth;
use crate::ledgers::LaneLedgers;
use crate::pace::{PACE_SAMPLE, PACE_WINDOW, Pace, PaceTrail};
use crate::pacer::DownstreamFrontier;
use crate::recovery::{RecoveryGate, SwapStep, after_step};
use crate::segment::{MIN_STOLEN, split_evenly, steal_split, without_runs};
use crate::source::{BlobSource, Funder, IngestStore, SourceFuture, SourceStream};
use crate::source_set::{Holder, NoAffordableSource, SourceProvider, SourceRole, SourceSet};
use crate::stop::StopPolicy;
use crate::streamer::StreamCandidate;
use crate::{Pacer, PoolContext, PoolLedger};

/// How long a lane may go without a verified byte, with bytes of its range
/// still missing, before its range moves to other lanes and its source cools.
/// A leg's first byte gets a 30 s grace before this window applies.
/// Off under consumption pacing, where a lane parked on the consumer's cursor
/// is waiting, not stalled.
pub const LANE_WATCHDOG: Duration = Duration::from_secs(10);

/// How long a leg may wait for its first verified byte before the lane
/// watchdog applies. A cold miss makes the node pull from its own upstream
/// first, so its first byte can take longer than [`LANE_WATCHDOG`]. It equals
/// the per-stream idle window a paid leg allows before its first byte.
const FIRST_BYTE_GRACE: Duration = Duration::from_secs(30);

/// How long [`acquire`] waits to ask for growth again after a lane's
/// [`LaneWiden`] granted nothing while a queued range had no taker. A stream
/// that a sibling fetch gives back wakes nothing in the loop, so the loop
/// looks again on this clock until the range has a taker. It is also the
/// wait after a pass that found no lane to ask for a queued range while a
/// running lane has a [`LaneWiden`]: an own worker that takes its next range
/// wakes nothing, so the loop looks again on this clock. It is also the
/// first wait, which doubles up to a cap, before a lane is asked again after
/// a node refused its extra stream. And it is the wait before a lane that
/// found no free stream tries to start again.
pub const GROWTH_RETRY: Duration = Duration::from_secs(1);

/// The longest wait before a lane is asked for an extra stream again after
/// its node refused extra streams in a row. The wait starts at
/// [`GROWTH_RETRY`] and doubles with each refusal; a verified byte on an
/// extra stream of the lane ends it.
const EXTRA_RETRY_CAP: Duration = Duration::from_secs(30);

/// How many times slower than another source a lane must run before that
/// source takes its whole remainder. A pull-through adds an upstream
/// hop and its own payment ramp, so the faster source's measured speed can
/// overstate what it fetches by pull-through: at a gap of four, even at half
/// that speed it finishes the remainder in half the time. The gap is
/// set well above the spread of healthy lanes (5–11 MiB/s) and well below that
/// of a lane behind a slow path (10–24 times slower).
const SLOW_SOURCE_FACTOR: u64 = 4;

/// How long a lane that lost its remainder for its speed may take to stop on
/// its open stream. A lane that verifies one more chunk group stops at once; a
/// silent one reads nothing, so its stream is dropped after this wait.
const RELIEF_GRACE: Duration = LANE_WATCHDOG;

/// How often a lane's own worker, parked with nothing to take, plans a steal
/// again while a range is in flight, and how often a worker parked on the
/// consumer looks for a slow lane ahead of it. A takeover turns due as the slow
/// lane's rate gathers evidence, and its progress wakes no parked worker. A
/// check that finds nothing due takes no stream.
const STEAL_RECHECK: Duration = Duration::from_secs(5);

/// The refusals in a row of a lane's extra streams at which the loop logs
/// them at info, once per run of refusals.
const EXTRA_REFUSALS_LOGGED: u32 = 3;

/// How often the loop logs, at info, that queued ranges still wait for a
/// stream. A change between those lines logs at debug.
const WAITING_RELOG: Duration = Duration::from_secs(30);

/// The chunks of `[start, start+len)` the store misses, clipped to its
/// bound ([`crate::driver::missing_below_bound`]): a range at or past the
/// bound misses nothing. A store error is this process's fault ([`crate::LocalPullFault`]),
/// never a source's.
///
/// # Errors
///
/// The store's error, marked [`crate::LocalPullFault`].
async fn store_missing<St>(store: &St, start: u64, len: u64) -> anyhow::Result<ChunkRanges>
where
    St: IngestStore,
{
    crate::driver::missing_below_bound(store, start, len)
        .await
        .map(|(missing, _bound)| missing)
}

/// Resolve once worker `i`, parked with nothing to take, has a steal due
/// ([`Work::steal_due`]), looking every [`STEAL_RECHECK`] (#2348). Each look
/// reads its inputs the way the pick does, so the two disagree only when the
/// work state moves in between. A look takes no stream.
///
/// # Errors
///
/// A store error ([`store_missing`]): this process's fault, not the source's.
/// Or the plan's alignment error ([`Work::steal_due`]), which the pick would
/// raise too.
async fn steal_recheck<St>(
    store: &St,
    work: &AsyncMutex<Work>,
    i: usize,
    coverage: &Coverage,
) -> anyhow::Result<()>
where
    St: IngestStore,
{
    loop {
        tokio::time::sleep(STEAL_RECHECK).await;
        let total_bytes = store.total_bytes();
        let missing =
            contiguous_byte_ranges(&store_missing(store, 0, total_bytes).await?, total_bytes);
        if work
            .lock()
            .await
            .steal_due(i, total_bytes, coverage, &missing)?
        {
            return Ok(());
        }
    }
}

/// What one [`acquire`] fills: byte ranges of one blob, in one store.
pub struct AcquireTarget<'a, St> {
    /// The ranged store every lane writes into, keyed by `hash`. Its bound is
    /// the size the planner works to.
    pub store: &'a St,
    /// The blob's BLAKE3 root.
    pub hash: [u8; 32],
    /// The blob's proven size: a discovery answer's or a header's. The store
    /// records it as proven before the first leg opens.
    pub total_bytes: crate::ProvenSize,
    /// The `(offset, len)` byte ranges to fill. A range with a zero length is
    /// a tail: it runs to the end of the blob and follows the bound. Every
    /// other range is exact, and is clipped to the bound. Bytes outside the
    /// ranges are never fetched.
    pub ranges: &'a [(u64, u64)],
}

impl<St> std::fmt::Debug for AcquireTarget<'_, St> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AcquireTarget")
            .field("total_bytes", &self.total_bytes)
            .field("ranges", &self.ranges)
            .finish_non_exhaustive()
    }
}

/// How one [`acquire`] runs: pacing, payment, the lane cap and the stop.
pub struct AcquireEnv<'a, Pc, F> {
    /// Decides each leg's draw against the pool's budget (or, under
    /// consumption pacing, against the consumer's window).
    pub pacer: &'a Pc,
    /// Runs the funding recovery step when the candidate set is exhausted with
    /// a source priced out (ADR 003 § Funding recovery).
    pub funder: &'a F,
    /// The fetch's funding recovery state: the progress rule and the settle
    /// window after a top-up. Shared by every entry of a bundle pull and by a
    /// pass that runs again against a replaced pool.
    pub recovery: &'a RecoveryGate,
    /// A delegated fetch's voucher credential, or `None` for a fetch that pays
    /// from its own pool. With a slot, the loop retires the lanes on a swapped
    /// key, publishes the running-low signal, and at the exhausted candidate
    /// set waits for a swap instead of topping up ([`CredentialSlot`]).
    pub credentials: Option<&'a CredentialSlot>,
    /// The most lanes that stream at once.
    pub max_lanes: usize,
    /// When the acquire gives up for lack of progress. Every verified byte
    /// ticks its clock.
    pub stop: &'a StopPolicy,
    /// Called with `(position, total)` as verified bytes land: one monotonic
    /// whole-blob position across every lane.
    pub on_progress: Option<&'a (dyn Fn(u64, u64) + Send + Sync + 'a)>,
    /// The run registry whose lanes share this acquire's pool deposit, or
    /// `None` to gate on this acquire's own lanes. See [`acquire`].
    pub ledgers: Option<&'a LaneLedgers>,
    /// Bounds every lane to a read-ahead window ahead of a live consumer, or
    /// `None` for the eager fetch. See [`ConsumptionPacing`].
    pub pacing: Option<&'a ConsumptionPacing<'a>>,
    /// The most bytes of the blob the caller holds, or `0` for no cap. The cap
    /// bounds the bytes the store holds, not the offsets fetched: a range
    /// anywhere in a larger blob is fetched while the bytes held fit. Ranges that would
    /// hold more than the cap end the acquire with [`crate::BlobTooLarge`]:
    /// at once when the store's proven size shows it, else once the bytes
    /// held reach the cap. Work that could pass the cap runs on one stream
    /// at a time, whatever [`Self::max_lanes`] allows, so no two legs in
    /// flight each take the same room under it.
    pub max_blob_bytes: u64,
    /// What the caller's run still needs, or `None` when this acquire is
    /// the whole run. A delegated fetch prices the running-low signal on the
    /// larger of the run's planned work and its own missing bytes, at the
    /// highest quote any lane of the run got, so every entry of a bundle pull
    /// reports one bundle-wide need. Its lanes' quotes fold into the run's.
    pub run: Option<&'a RunDemand>,
    /// The speed, in content bytes per second, below which the only source
    /// that runs gives its work to another one, or `None` to keep it however
    /// slow it is. It counts over 30 s, without the time the fetch waits for
    /// its consumer, and only while the caller's run ([`Self::run`]) is below
    /// it too: the entries of a bundle share one link. Each source gives way at
    /// most once per acquire, only to a source that can take over at once, and
    /// only while no other source starts beside it. A standby or an origin takes
    /// over only once the slow source ran alone for 30 s.
    pub min_throughput_bps: Option<NonZeroU64>,
}

impl<Pc, F> std::fmt::Debug for AcquireEnv<'_, Pc, F> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AcquireEnv")
            .field("max_lanes", &self.max_lanes)
            .field("stop", &self.stop)
            .field("paced", &self.pacing.is_some())
            .finish_non_exhaustive()
    }
}

/// A resource one source lane holds while it takes part in an acquire, such as
/// the caller's stream permit for the lane's provider. For a lane with a
/// [`LaneWiden`], [`acquire`] releases it when the lane's own worker ends, and
/// the lane starts again in that acquire only on a stream `grow` grants. For
/// any lane, [`acquire`] releases it at the latest when it returns or is
/// dropped, including for a lane that cooled mid-fetch. A lease is released
/// once: a lane that takes part in a later acquire holds nothing.
#[derive(Default)]
pub struct LaneLease(Mutex<Option<Box<dyn Send + Sync>>>);

impl LaneLease {
    /// A lease that holds `held` until the acquire it takes part in releases
    /// it: when the lane's own worker ends, for a lane with a [`LaneWiden`],
    /// and at the latest when the acquire returns.
    pub fn new(held: impl Send + Sync + 'static) -> Self {
        Self(Mutex::new(Some(Box::new(held))))
    }

    /// Whether the lease still holds what it was given.
    pub(crate) fn is_held(&self) -> bool {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_some()
    }

    /// Drop what the lease holds. A later call does nothing.
    pub(crate) fn release(&self) {
        let held = self.0.lock().unwrap_or_else(PoisonError::into_inner).take();
        drop(held);
    }
}

impl std::fmt::Debug for LaneLease {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let held = self.0.lock().is_ok_and(|held| held.is_some());
        f.debug_struct("LaneLease").field("held", &held).finish()
    }
}

/// What a [`LaneWiden`] `grow` asks a stream for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GrowFor {
    /// The stream a lane starts again on after its own worker ended and gave
    /// its [`LaneLease`] back. It stands in for the lane's first stream.
    Restart,
    /// An extra stream beside the lane's own, for a queued range no idle lane
    /// takes. A caller may refuse it a stream that a sibling fetch's first
    /// stream still needs, such as a provider's last free permit.
    Extra,
}

/// How one lane adds a concurrent stream while an [`acquire`] runs
/// ([`StreamCandidate::widen`]): a `grow` hook that grants streams and a
/// `release` hook that gives one back. `grow` grants a lane's extra streams,
/// and the stream a lane starts again on after its own worker ended and gave
/// its [`LaneLease`] back; its [`GrowFor`] says which.
///
/// The acquire relies on two rules. `grow` never waits: it grants a stream
/// only when it can grant one now, such as a stream permit that is free. And
/// `release` is called exactly once for each stream `grow` granted, when that
/// stream's worker stops for any reason.
///
/// In turn, the acquire asks a `grow` that refused again within
/// [`GROWTH_RETRY`] while it still wants that stream, unless the lane's node
/// refused its extra streams and the lane waits out that refusal. So a
/// caller can hold a freed stream for a lane that waits, and let the hold
/// lapse once the lane stops asking.
pub struct LaneWiden {
    /// Grants one stream of the given [`GrowFor`] now, without waiting, and
    /// returns whether it did.
    grow: Box<dyn Fn(GrowFor) -> bool + Send + Sync>,
    /// Gives back one granted stream's hold.
    release: Box<dyn Fn() + Send + Sync>,
}

impl LaneWiden {
    /// A pair of `grow`, which grants one stream of the given [`GrowFor`]
    /// now (an extra stream, or the stream a lane starts again on) and returns
    /// whether it did, and `release`, which gives one back. See the type's
    /// rules for both.
    pub fn new(
        grow: impl Fn(GrowFor) -> bool + Send + Sync + 'static,
        release: impl Fn() + Send + Sync + 'static,
    ) -> Self {
        Self {
            grow: Box::new(grow),
            release: Box::new(release),
        }
    }

    /// Ask for one stream of kind `kind`: a restart's stream, or an extra
    /// stream. Returns whether it was granted.
    pub(crate) fn grow(&self, kind: GrowFor) -> bool {
        (self.grow)(kind)
    }

    /// Give back one granted stream's hold.
    pub(crate) fn release(&self) {
        (self.release)();
    }
}

impl std::fmt::Debug for LaneWiden {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("LaneWiden")
    }
}

/// Gives back one stream's grant ([`LaneWiden::release`]) when its worker's
/// future ends or is dropped unfinished: an extra worker's stream, or the
/// stream a lane's own worker starts again on.
struct ReleaseGrant<S>(Arc<StreamCandidate<S>>);

impl<S> Drop for ReleaseGrant<S> {
    fn drop(&mut self) {
        if let Some(widen) = &self.0.widen {
            widen.release();
        }
    }
}

/// Releases a lane's [`LaneLease`] when its own worker's future ends or is
/// dropped unfinished, for a lane with a [`LaneWiden`]: such a lane takes a
/// stream again through `grow` to start again. A lane without one keeps its
/// lease until [`acquire`] returns.
struct ReleaseLease<S>(Arc<StreamCandidate<S>>);

impl<S> Drop for ReleaseLease<S> {
    fn drop(&mut self) {
        if self.0.widen.is_some() {
            self.0.lease.release();
        }
    }
}

/// What a worker's stream holds. It moves into the worker's future when the
/// future is built, so it is given back when the worker ends, and also when
/// the future is dropped, polled or not.
#[expect(
    dead_code,
    reason = "an extra worker's grant is never read: it acts only when the worker's future \
              drops it"
)]
enum Hold<S> {
    /// A lane's own worker: the lane's lease, and the grant the lane started
    /// again on, if it started on one.
    Own {
        /// Releases the lane's lease as the worker ends.
        lease: ReleaseLease<S>,
        /// The restart's grant.
        grant: Option<ReleaseGrant<S>>,
    },
    /// An extra worker ([`Work::add_extra`]) and its grant.
    Extra(ReleaseGrant<S>),
}

impl<S> Hold<S> {
    /// Give back the stream of a lane's own worker as it parks with nothing
    /// to take, when the lane has a [`LaneWiden`]: the lane's lease, or the
    /// grant it started again on. A parked worker fetches nothing, so a
    /// sibling fetch can use the stream meanwhile (#2252). Other holds keep
    /// their stream.
    fn park(&mut self) {
        if let Self::Own { lease, grant } = self
            && lease.0.widen.is_some()
        {
            lease.0.lease.release();
            *grant = None;
        }
    }

    /// Whether the worker holds a stream to fetch on: an extra worker's
    /// grant, a lane's lease or restart grant, or a stream a parked own
    /// worker takes back now through its lane's `grow`, as a restart.
    fn stream(&mut self) -> bool {
        match self {
            Self::Extra(_) => true,
            Self::Own { lease, grant } => {
                let lane = &lease.0;
                if lane.widen.is_none() || lane.lease.is_held() || grant.is_some() {
                    return true;
                }
                let granted = lane
                    .widen
                    .as_ref()
                    .is_some_and(|widen| widen.grow(GrowFor::Restart));
                if granted {
                    *grant = Some(ReleaseGrant(Arc::clone(lane)));
                }
                granted
            }
        }
    }
}

/// A range [`Work::pick`] handed to a worker. `uncovered` is set when the
/// range holds a chunk outside the worker's coverage, for its node to serve by
/// pull-through: a pending chunk no running lane covers, or a slow-victim
/// steal's tail. `unit` is the unit's own live state ([`Work::live`]).
struct Picked {
    range: AlignedRange,
    uncovered: bool,
    unit: Arc<Unit>,
}

/// One unit's live state: its worker writes it as it fetches, and a steal
/// reads it and lowers its end. [`Work::pick`] gives every unit a fresh one,
/// so a steal can only touch the unit it trims.
#[derive(Debug)]
struct Unit {
    /// The unit's verified bytes, verified frontier and first-byte time,
    /// which [`fill_gap`] writes.
    progress: UnitProgress,
    /// The unit's end: `u64::MAX` until a steal or a handover lowers it, or a
    /// credential swap retires the unit ([`WorkerCredential`]). The unit's leg
    /// then pays ahead no further than it, apart from up to two chunk groups
    /// past the bytes it received, and stops there on its open stream
    /// ([`fill_gap`]). Shared with the leg's pull, which reads it as it pays.
    stop_at: Arc<AtomicU64>,
    /// The unit's rate clock.
    clock: Mutex<UnitClock>,
    /// Why the unit's remainder moved to another source, once it did.
    relief: SetOnce<SourceTooSlow>,
}

/// A unit's rate clock. It counts from the unit's first verified byte and
/// stops while the unit waits for the consumer and once the unit ends, so a
/// unit's first open, a cold first byte and the consumer's pace stay out of
/// the unit's rate. A later open of the unit counts.
#[derive(Debug, Default)]
struct UnitClock {
    /// The stops that ended since the unit's first byte.
    paused: Duration,
    /// When the stop in progress began.
    stopped: Option<Instant>,
}

impl Unit {
    fn new() -> Self {
        Self {
            progress: UnitProgress::default(),
            stop_at: Arc::new(AtomicU64::new(u64::MAX)),
            clock: Mutex::default(),
            relief: SetOnce::new(),
        }
    }

    fn clock(&self) -> std::sync::MutexGuard<'_, UnitClock> {
        self.clock.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The time on the unit's rate clock and the bytes it verified by now.
    fn reading(&self) -> (Duration, u64) {
        let active = self
            .progress
            .first_byte
            .get()
            .map_or(Duration::ZERO, |&first| {
                let clock = self.clock();
                clock
                    .stopped
                    .unwrap_or_else(Instant::now)
                    .saturating_duration_since(first)
                    .saturating_sub(clock.paused)
            });
        (active, self.progress.verified.load(Ordering::Relaxed))
    }

    /// The unit's rate so far, in bytes per second: what a steal splits a
    /// range by. `None` before its first verified byte.
    fn rate(&self) -> Option<u64> {
        let (active, verified) = self.reading();
        let millis = active.as_millis();
        if verified == 0 || millis == 0 {
            return None;
        }
        u64::try_from(u128::from(verified).saturating_mul(1000) / millis).ok()
    }

    /// Stop the unit's clock, if it runs.
    fn stop_clock(&self) {
        self.clock().stopped.get_or_insert_with(Instant::now);
    }

    /// Stop the unit's clock until the guard drops: the unit waits for the
    /// consumer.
    fn pause(&self) -> Paused<'_> {
        self.stop_clock();
        Paused(self)
    }

    /// Whether the unit streams now: it neither waits for the consumer nor
    /// has ended.
    fn is_running(&self) -> bool {
        self.clock().stopped.is_none()
    }

    /// Why a worker whose unit lost its remainder drops its stream: it did not
    /// stop within [`RELIEF_GRACE`], so its source stalled.
    async fn relief_expired(&self) -> crate::PullStalled {
        self.relief.wait().await;
        tokio::time::sleep(RELIEF_GRACE).await;
        crate::PullStalled {
            after: RELIEF_GRACE,
            floor_bps: 0,
        }
    }
}

/// Runs a unit's clock again when its wait for the consumer ends or is
/// dropped.
struct Paused<'a>(&'a Unit);

impl Drop for Paused<'_> {
    fn drop(&mut self) {
        let mut clock = self.0.clock();
        // A wait before the unit's first byte is no part of its rate clock.
        if let Some(since) = clock.stopped.take()
            && self.0.progress.first_byte.get().is_some()
        {
            clock.paused = clock.paused.saturating_add(since.elapsed());
        }
    }
}

/// How fast a lane's source delivers: the bytes of all its streams, ended ones
/// included, on a clock that runs while one of them streams
/// ([`Work::count_lane`]). It outlives the lane's workers, so a source that
/// starts again in the same acquire goes on with the speed it had.
#[derive(Debug, Default)]
struct LanePace {
    time: Duration,
    bytes: u64,
    trail: PaceTrail,
    /// `time` as another source last ended a range: the source runs alone since
    /// then, at most. A source that is broken ([`Work::is_broken`]) is no
    /// company, however often it tries.
    shared_until: Duration,
    /// `bytes` as the source's last range ended in a fault of its own, until
    /// it completes a range ([`Work::is_broken`]).
    broke_at: Option<u64>,
}

/// Which rule a steal took its tail by ([`Work::plan_steal`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StealKind {
    /// The tail lies in the victim range's covered suffix
    /// ([`covered_suffix_start`], #2303).
    CoveredSuffix,
    /// The victim's source runs at a small fraction of the speed of the
    /// stealer's ([`SLOW_SOURCE_FACTOR`]), as the two speeds here show. The
    /// tail is the victim's whole remainder, the stealer's node serves the
    /// part of it outside its coverage by pull-through, and the victim's
    /// source cools.
    SlowVictim(SourceTooSlow),
}

impl StealKind {
    /// The kind's name in a steal's log line.
    const fn as_str(self) -> &'static str {
        match self {
            Self::CoveredSuffix => "covered_suffix",
            Self::SlowVictim(_) => "slow_victim",
        }
    }
}

/// A steal [`Work::plan_steal`] would make: the victim's worker slot, the
/// aligned tail the stealer takes, and the rule it takes it by.
#[derive(Debug)]
struct PlannedSteal {
    /// The victim's worker slot.
    victim: usize,
    /// The aligned tail of the victim's range.
    tail: AlignedRange,
    /// The rule the steal takes the tail by.
    kind: StealKind,
}

/// The one source that runs, and its work ([`Work::sole_runner`]).
struct SoleRunner {
    /// Its lane's slot.
    lane: usize,
    /// Its speed, in bytes per second.
    rate: u64,
    /// Whether it ran alone for a whole [`PACE_WINDOW`], so that no other
    /// source had a part in its speed.
    long_alone: bool,
    /// Each of its streams' worker slot and what that has left past its
    /// verified frontier.
    left: Vec<(usize, AlignedRange)>,
}

/// One planned run staged for seeding into `pending`, with the piece count it
/// will split into. `max_pieces` bounds the split to what is useful for THIS run
/// (the number of lanes that hold it whole), while the seeding loop's global
/// budget (one span per lane) decides how much of that headroom each run
/// actually uses. `pieces` starts at one contiguous span and only grows to reach
/// otherwise-idle lanes.
struct RunSeed {
    offset: u64,
    len: u64,
    max_pieces: usize,
    pieces: usize,
}

/// Bytes of `[start, start+len)` the store still misses. This worker's range is
/// disjoint from every peer's, so this reflects only its own delivery frontier.
///
/// # Errors
///
/// A store error ([`store_missing`]): this process's fault, not the source's.
async fn missing_bytes<St>(store: &St, start: u64, len: u64) -> anyhow::Result<u64>
where
    St: IngestStore,
{
    let ranges = store_missing(store, start, len).await?;
    Ok(contiguous_byte_ranges(&ranges, store.total_bytes())
        .iter()
        .map(|(_, l)| *l)
        .fold(0, u64::saturating_add))
}

/// The chunks of `ranges` the store still misses, each clipped to its bound.
async fn missing_chunks<St>(store: &St, ranges: &[(u64, u64)]) -> anyhow::Result<ChunkRanges>
where
    St: IngestStore,
{
    let mut missing = ChunkRanges::empty();
    for &(start, len) in ranges {
        missing |= store_missing(store, start, len).await?;
    }
    Ok(missing)
}

/// Progress-relative stall watchdog: resolve (trip) once a full `deadline`
/// window passes with `verified` unchanged while the store still misses bytes
/// of `[start, len)`, i.e. no verified progress and not yet done. `verified`
/// is the unit's verified-byte counter, which every bao-verified leaf advances
/// as it lands, before the store's 4 MiB checkpoint makes it durable. The
/// watchdog samples the counter once per window, so a source that verifies at
/// least one byte in every window, however slowly or in however small paced
/// draws, never trips; a range the store holds in full (missing == 0) is left
/// to `fill_gap`'s own completion, never tripped. A zero deadline disables the
/// watchdog.
///
/// The first window of each gap is [`FIRST_BYTE_GRACE`] (or `deadline`, if
/// longer), so a cold miss whose first byte waits on the node's own upstream
/// is not a stall. After it, a gap between verified bytes shorter than the
/// deadline never trips; a source that stops trips it within one to two
/// deadlines.
///
/// It resolves with `None` on a trip. A store error while it checks resolves
/// with that error ([`store_missing`]), which is this process's fault.
async fn watchdog<St>(
    store: &St,
    start: u64,
    len: u64,
    deadline: Duration,
    verified: &AtomicU64,
) -> Option<anyhow::Error>
where
    St: IngestStore,
{
    if deadline.is_zero() {
        return std::future::pending().await;
    }
    let mut prev = verified.load(Ordering::Relaxed);
    let mut window = deadline.max(FIRST_BYTE_GRACE);
    loop {
        tokio::time::sleep(window).await;
        window = deadline;
        let now = verified.load(Ordering::Relaxed);
        if now != prev {
            prev = now;
            continue;
        }
        match missing_bytes(store, start, len).await {
            // Delivered in full; `fill_gap` will finish paying and return
            // `Completed`. Keep waiting rather than tripping a done range.
            Ok(0) => {}
            // A whole window with no verified byte and bytes still missing: a
            // stall.
            Ok(_) => return None,
            Err(err) => return Some(err),
        }
    }
}

/// How one unit of work ended, so the worker loop knows what to do next.
enum UnitOutcome {
    /// `fill_gap` filled the range: free the lane and pick again.
    Completed,
    /// A consumption-paced lane gave its range back for an earlier one, or a
    /// credential swap retired the lane: re-queue the remainder and stay live
    /// (pick again).
    Cancelled,
    /// The lane stalled or `fill_gap` failed: re-queue the remainder and end
    /// the lane. `Some(e)` carries the `fill_gap` error; `None` is a watchdog
    /// trip, which has no error by construction.
    Faulted(Option<anyhow::Error>),
}

/// How one worker's run ended.
enum LaneEnd {
    /// The worker found nothing it could take: for a lane's own worker, with
    /// no peer holding work; for an extra worker, once its one piece ended.
    Idle,
    /// The worker faulted on `range`, in the piece that starts at `piece_at`,
    /// at `at`: `err` is `Some(e)` for a `fill_gap` error, `None` for a
    /// watchdog trip. The loop records the fault at `at`, not at the time it
    /// takes the end, so a sibling's byte verified in between orders after it.
    Faulted {
        err: Option<anyhow::Error>,
        range: crate::source_set::LaneRange,
        piece_at: u64,
        at: Instant,
    },
    /// The lane signs under a key the credential slot no longer holds. The
    /// worker paid for what it received, ended at that voucher boundary, and
    /// re-queued the rest. The loop drops the lane and builds a new one under
    /// the current credential.
    Retired,
}

/// What [`run_worker`] hands back to the loop.
struct WorkerEnd {
    /// The lane's payee.
    provider: Address,
    /// How the worker ended.
    end: LaneEnd,
    /// The bytes the worker verified, a byte delivered again counted each
    /// time. Not zero means the source delivered.
    delivered: u64,
    /// When the worker started.
    started: Instant,
    /// When the worker last verified a byte of a range that holds a chunk
    /// outside its coverage: its node serves that part by pull-through.
    pulled_through: Option<Instant>,
    /// The `(offset, len)` pieces of ranges wholly inside its coverage in
    /// which the worker verified bytes: its node holds those blocks
    /// ([`SourceSet::record_covered_served`]).
    covered_served: Vec<(u64, u64)>,
    /// Whether it was an extra worker ([`Work::add_extra`]): its end touches
    /// neither the lane's running state nor its source's health.
    extra: bool,
}

/// Shared work-state, guarded by one [`AsyncMutex`]. `pending` holds the
/// ranges no lane owns; `in_flight[i]` is lane `i`'s currently-owned range as
/// `(start, len)` (`None` = idle), which is both the tail-steal remaining-set
/// and the "at most one lane owns any range" ledger. Every per-lane `Vec` is
/// indexed by the lane's stable slot ([`Work::add_lane`]).
struct Work {
    /// Ranges no lane owns (drains as workers pick). A worker takes an entry
    /// its own [`Coverage`] includes first (#1506), and [`Work::pick`] skips
    /// past an entry another running lane covers. An entry no running lane
    /// covers goes to any worker, whose node serves it by pull-through (#2225),
    /// while discovery keeps looking for a node that covers it.
    pending: VecDeque<AlignedRange>,
    /// Per-lane current range, `None` when the lane holds nothing.
    in_flight: Vec<Option<(u64, u64)>>,
    /// Per-slot live state of the unit in flight. A steal reads the victim's
    /// rate and frontier off it, and lowers its end to the split under the
    /// same lock as its trim: the victim stops its open stream there
    /// ([`fill_gap`]), with no new stream for the part it keeps.
    live: Vec<Arc<Unit>>,
    /// Per-slot rate over the worker's last unit that verified a byte, in
    /// bytes per second: the stealer's side of a steal's split.
    rates: Vec<Option<u64>>,
    /// `paces[lane]` is how fast the lane's source delivers over all its
    /// streams: what a slow source is judged on ([`Work::lane_pace`]).
    paces: Vec<LanePace>,
    /// Per-slot reading of the unit in `live` ([`Unit::reading`]) that its
    /// lane's `paces` entry already counts.
    counted: Vec<(Duration, u64)>,
    /// `alive[i]` is `true` while lane `i`'s worker runs. [`Work::park`]
    /// clears it when the worker ends; [`Work::revive`] sets it when the loop
    /// starts the lane again.
    alive: Vec<bool>,
    /// Per-lane block coverage: what a lane prefers to pick, and the only
    /// ranges it steals from ([`Work::pick`]).
    coverage: Vec<Coverage>,
    /// `measured[i]` is `true` when lane `i`'s coverage is an answered one.
    /// A lane without one holds the whole blob, so a later answer
    /// ([`Work::set_coverage`]) leaves its coverage whole.
    measured: Vec<bool>,
    /// `lane_of[i]` is the lane slot worker slot `i` fetches for: `i` itself
    /// for a lane's own worker, the lane's slot for an extra worker
    /// ([`Work::add_extra`]).
    lane_of: Vec<usize>,
    /// `extra[i]` is `true` when slot `i` is an extra worker: one more stream
    /// a lane's [`LaneWiden`] granted for a queued range no idle worker takes.
    extra: Vec<bool>,
    /// `providers[i]` is the payee worker slot `i` fetches from: set by
    /// [`Work::set_provider`] when the loop starts a lane, and copied from
    /// the lane for an extra worker. Steal logs name both sides with it.
    providers: Vec<Option<Address>>,
    /// `no_uncovered[lane]` is `true` while the lane's source is barred from
    /// pull-through ([`SourceSet::no_pull_through`]): its workers take only
    /// what the lane covers. The loop sets it ([`Work::set_no_uncovered`]).
    no_uncovered: Vec<bool>,
    /// `last_resort[lane]` is `true` while the lane's source is an origin the
    /// fetch asked as a last resort ([`SourceRole::Origin`]): its workers
    /// take nothing while a node's lane can ([`Work::stands_aside`]). The loop
    /// sets it ([`Work::set_last_resort`]).
    last_resort: Vec<bool>,
    /// `held[lane]` is `true` while the lane's source gave its work away for
    /// its speed and another source has it: its workers take nothing
    /// ([`Work::stands_aside`]). The loop sets it ([`Work::set_held`]).
    held: Vec<bool>,
    /// Pick the lowest-offset pending segment first, not the oldest. Set for a
    /// consumption-paced fetch ([`ConsumptionPacing`]): the consumer reads in
    /// offset order, so the earliest missing range is always the one it waits
    /// on.
    front_first: bool,
    /// The blob the work fetches. Steal logs name it.
    hash: [u8; 32],
}

impl Work {
    /// A work-state for blob `hash` with no lanes and `pending` queued.
    const fn new(pending: VecDeque<AlignedRange>, hash: [u8; 32], front_first: bool) -> Self {
        Self {
            pending,
            in_flight: Vec::new(),
            live: Vec::new(),
            rates: Vec::new(),
            paces: Vec::new(),
            counted: Vec::new(),
            alive: Vec::new(),
            coverage: Vec::new(),
            measured: Vec::new(),
            lane_of: Vec::new(),
            extra: Vec::new(),
            providers: Vec::new(),
            no_uncovered: Vec::new(),
            last_resort: Vec::new(),
            held: Vec::new(),
            front_first,
            hash,
        }
    }

    /// Record `provider` as the payee worker slot `slot` fetches from.
    fn set_provider(&mut self, slot: usize, provider: Address) {
        if let Some(named) = self.providers.get_mut(slot) {
            *named = Some(provider);
        }
    }

    /// Bar lane `lane`'s workers from ranges outside its coverage, or lift
    /// the bar.
    fn set_no_uncovered(&mut self, lane: usize, barred: bool) {
        if let Some(flag) = self.no_uncovered.get_mut(lane) {
            *flag = barred;
        }
    }

    /// Mark lane `lane`'s source as an origin of last resort, or not.
    fn set_last_resort(&mut self, lane: usize, last_resort: bool) {
        if let Some(flag) = self.last_resort.get_mut(lane) {
            *flag = last_resort;
        }
    }

    /// Hold lane `lane`'s workers off all work, or let them take it again.
    fn set_held(&mut self, lane: usize, held: bool) {
        if let Some(flag) = self.held.get_mut(lane) {
            *flag = held;
        }
    }

    /// Whether worker slot `i` takes nothing more because its source was too
    /// slow: its remainder moved away and it stops and then ends
    /// ([`Unit::relief`]), or its lane is held ([`Work::set_held`]).
    fn gave_way(&self, i: usize) -> bool {
        let held = self.lane_of.get(i).and_then(|&lane| self.held.get(lane));
        held == Some(&true)
            || (self.in_flight.get(i).is_some_and(Option::is_some)
                && self
                    .live
                    .get(i)
                    .is_some_and(|unit| unit.relief.initialized()))
    }

    /// Whether worker slot `i`'s lane is an origin of last resort.
    fn is_last_resort(&self, i: usize) -> bool {
        self.lane_of
            .get(i)
            .and_then(|&lane| self.last_resort.get(lane))
            .copied()
            .unwrap_or(false)
    }

    /// Whether worker slot `i` takes nothing now: its source gave way for its
    /// speed ([`Work::gave_way`]), or its lane is an origin of last resort, and
    /// a node's lane runs that may take any range (it did not give way and is
    /// not barred from pull-through). The origin finishes the range it holds,
    /// and the rest goes to the node.
    fn stands_aside(&self, i: usize) -> bool {
        self.gave_way(i) || self.node_first(i, None)
    }

    /// Whether worker slot `i`'s lane is an origin of last resort that leaves
    /// the work to a node's lane other than `except`.
    fn node_first(&self, i: usize, except: Option<usize>) -> bool {
        self.is_last_resort(i)
            && (0..self.alive.len()).any(|lane| {
                Some(lane) != except
                    && self.extra.get(lane) == Some(&false)
                    && self.alive.get(lane) == Some(&true)
                    && !self.is_last_resort(lane)
                    && !self.gave_way(lane)
                    && !self.barred(lane)
            })
    }

    /// Set lane `lane`'s answered coverage, and its extra workers', to
    /// `coverage`. A lane that holds the whole blob keeps its coverage.
    fn set_coverage(&mut self, lane: usize, coverage: &Coverage) {
        for i in 0..self.coverage.len() {
            if self.lane_of.get(i) == Some(&lane)
                && self.measured.get(i) == Some(&true)
                && let Some(c) = self.coverage.get_mut(i)
                && c != coverage
            {
                c.clone_from(coverage);
            }
        }
    }

    /// Whether worker slot `i`'s lane is barred from ranges outside its
    /// coverage.
    fn barred(&self, i: usize) -> bool {
        self.lane_of
            .get(i)
            .and_then(|&lane| self.no_uncovered.get(lane))
            .copied()
            .unwrap_or(false)
    }

    /// Give a new lane a stable slot, alive and holding nothing. Returns the
    /// slot. `coverage` is the lane's answered one, or `None` for a lane that
    /// holds the whole blob of `total_bytes`.
    fn add_lane(&mut self, coverage: Option<Coverage>, total_bytes: u64) -> usize {
        let slot = self.in_flight.len();
        self.in_flight.push(None);
        self.push_unit_state();
        self.alive.push(true);
        self.measured.push(coverage.is_some());
        let coverage = coverage.unwrap_or_else(|| Coverage::full(num_blocks(total_bytes)));
        self.coverage.push(coverage);
        self.lane_of.push(slot);
        self.extra.push(false);
        self.providers.push(None);
        self.no_uncovered.push(false);
        self.last_resort.push(false);
        self.held.push(false);
        slot
    }

    /// Give lane `lane` an extra worker's slot, alive and holding nothing.
    /// Returns the slot. A slot of an extra worker of the lane that has ended
    /// is used again, so a lane holds only as many extra slots as it ran extra
    /// workers at once. Its unit count carries on, so a cancel made against
    /// an earlier unit cannot cancel it.
    fn add_extra(&mut self, lane: usize) -> usize {
        let ended = (0..self.in_flight.len()).find(|&i| {
            self.extra.get(i) == Some(&true)
                && self.lane_of.get(i) == Some(&lane)
                && self.alive.get(i) == Some(&false)
        });
        if let Some(slot) = ended {
            let coverage = self
                .coverage
                .get(lane)
                .cloned()
                .unwrap_or_else(Coverage::empty);
            let measured = self.measured.get(lane).copied().unwrap_or(true);
            let provider = self.providers.get(lane).copied().flatten();
            if let Some(held) = self.in_flight.get_mut(slot) {
                *held = None;
            }
            if let Some(rate) = self.rates.get_mut(slot) {
                *rate = None;
            }
            if let Some(alive) = self.alive.get_mut(slot) {
                *alive = true;
            }
            if let Some(m) = self.measured.get_mut(slot) {
                *m = measured;
            }
            if let Some(c) = self.coverage.get_mut(slot) {
                *c = coverage;
            }
            if let Some(p) = self.providers.get_mut(slot) {
                *p = provider;
            }
            return slot;
        }
        let slot = self.in_flight.len();
        self.in_flight.push(None);
        self.push_unit_state();
        self.alive.push(true);
        self.measured
            .push(self.measured.get(lane).copied().unwrap_or(true));
        self.coverage.push(
            self.coverage
                .get(lane)
                .cloned()
                .unwrap_or_else(Coverage::empty),
        );
        self.lane_of.push(lane);
        self.extra.push(true);
        self.providers
            .push(self.providers.get(lane).copied().flatten());
        // An extra worker reads its lane's flags through `lane_of`.
        self.no_uncovered.push(false);
        self.last_resort.push(false);
        self.held.push(false);
        slot
    }

    /// Give a new slot its unit state: an idle unit and no rate yet.
    fn push_unit_state(&mut self) {
        self.live.push(Arc::new(Unit::new()));
        self.rates.push(None);
        self.paces.push(LanePace::default());
        self.counted.push((Duration::ZERO, 0));
    }

    /// Record `rate`, worker `i`'s rate over the unit it just ended.
    fn record_rate(&mut self, i: usize, rate: Option<u64>) {
        if let (Some(slot), Some(rate)) = (self.rates.get_mut(i), rate) {
            *slot = Some(rate);
        }
    }

    /// Worker `i`'s unit ended: stop its clock, and keep what it delivered in
    /// its rate and in its lane's speed.
    fn end_unit(&mut self, i: usize) {
        let Some(unit) = self.live.get(i).map(Arc::clone) else {
            return;
        };
        unit.stop_clock();
        self.count_lane(i);
        if !self.is_broken(i) {
            self.end_company(i);
        }
        // A source that slowed down within the unit goes on at the speed it
        // has now, not at the unit's average.
        let now = self.settled_rate(i).unwrap_or(u64::MAX);
        self.record_rate(i, unit.rate().map(|rate| rate.min(now)));
    }

    /// The reading now ([`Unit::reading`]) of the unit in each of lane `lane`'s
    /// worker slots.
    fn lane_units(&self, lane: usize) -> Vec<(usize, (Duration, u64))> {
        let slots = self.live.iter().zip(&self.lane_of).enumerate();
        slots
            .filter(|&(_, (_, &of))| of == lane)
            .map(|(i, (unit, _))| (i, unit.reading()))
            .collect()
    }

    /// The reading of lane `lane`'s speed clock at `units` ([`LanePace`]).
    /// Streams that run side by side share the time: since the last count, the
    /// longest that one of them ran.
    fn lane_reading(&self, lane: usize, units: &[(usize, (Duration, u64))]) -> (Duration, u64) {
        let (mut time, mut bytes) = (Duration::ZERO, 0_u64);
        for &(i, (unit_time, unit_bytes)) in units {
            let (counted_time, counted_bytes) = self.counted.get(i).copied().unwrap_or_default();
            time = time.max(unit_time.saturating_sub(counted_time));
            bytes = bytes.saturating_add(unit_bytes.saturating_sub(counted_bytes));
        }
        let pace = self.paces.get(lane);
        pace.map_or((time, bytes), |pace| {
            (
                pace.time.saturating_add(time),
                pace.bytes.saturating_add(bytes),
            )
        })
    }

    /// Count what worker `i`'s lane delivered until now into its speed, and
    /// sample it. Each running worker asks for it every [`PACE_SAMPLE`].
    fn count_lane(&mut self, i: usize) {
        let Some(&lane) = self.lane_of.get(i) else {
            return;
        };
        let units = self.lane_units(lane);
        let (time, bytes) = self.lane_reading(lane, &units);
        for (slot, reading) in units {
            if let Some(counted) = self.counted.get_mut(slot) {
                *counted = reading;
            }
        }
        if let Some(pace) = self.paces.get_mut(lane) {
            (pace.time, pace.bytes) = (time, bytes);
            pace.trail.sample(time, bytes);
        }
    }

    /// Record that every lane but worker `i`'s had another source beside it
    /// until now ([`LanePace::shared_until`]).
    fn end_company(&mut self, i: usize) {
        let own = self.lane_of.get(i).copied();
        for lane in 0..self.paces.len() {
            let (time, _) = self.lane_reading(lane, &self.lane_units(lane));
            if Some(lane) != own
                && let Some(pace) = self.paces.get_mut(lane)
            {
                pace.shared_until = time;
            }
        }
    }

    /// Record whether the last range of worker `i`'s source ended in a fault
    /// of its own ([`Work::is_broken`]).
    fn set_broke(&mut self, i: usize, broke: bool) {
        let lane = self.lane_of.get(i).copied();
        if let Some(pace) = lane.and_then(|lane| self.paces.get_mut(lane)) {
            pace.broke_at = broke.then_some(pace.bytes);
        }
    }

    /// Whether worker `i`'s source had a fault of its own and has not served
    /// since: it completed no range and delivered less than [`MIN_STOLEN`]. Its
    /// speed counts only the time it streams, so a source that breaks again and
    /// again keeps a high one. The bytes count for a lane that waits for the
    /// consumer in the middle of its range.
    fn is_broken(&self, i: usize) -> bool {
        let lane = self.lane_of.get(i).copied();
        lane.is_some_and(|lane| {
            let (_, bytes) = self.lane_reading(lane, &self.lane_units(lane));
            let broke_at = self.paces.get(lane).and_then(|pace| pace.broke_at);
            broke_at.is_some_and(|at| bytes < at.saturating_add(MIN_STOLEN))
        })
    }

    /// The speed of lane `lane`'s source over the trailing window
    /// ([`PaceTrail::pace`]), its streams together, since they share the node
    /// and the path. `None` before its first verified byte in this acquire.
    fn lane_pace(&self, lane: usize) -> Option<Pace> {
        let (time, bytes) = self.lane_reading(lane, &self.lane_units(lane));
        self.paces.get(lane)?.trail.pace(time, bytes)
    }

    /// The speed of worker `i`'s source ([`Work::lane_pace`]), in bytes per
    /// second.
    fn source_rate(&self, i: usize) -> Option<u64> {
        let lane = *self.lane_of.get(i)?;
        self.lane_pace(lane).map(|pace| pace.bytes_per_sec)
    }

    /// [`Work::source_rate`] once it covers a second. A shorter time counts as
    /// a whole second ([`PaceTrail::pace`]), which reads too low for a split.
    fn settled_rate(&self, i: usize) -> Option<u64> {
        let lane = *self.lane_of.get(i)?;
        let pace = self.lane_pace(lane);
        pace.filter(|pace| pace.over >= Duration::from_secs(1))
            .map(|pace| pace.bytes_per_sec)
    }

    /// The slot of `provider`'s lane, once it started.
    fn slot_of(&self, provider: Address) -> Option<usize> {
        let of = self.providers.iter().zip(&self.extra);
        of.into_iter()
            .position(|(&payee, &extra)| payee == Some(provider) && !extra)
    }

    /// The speed of `provider` while it delivered in this acquire, or `None`
    /// when it delivered nothing ([`Work::source_rate`]).
    fn known_rate(&self, provider: Address) -> Option<u64> {
        self.source_rate(self.slot_of(provider)?)
    }

    /// End extra worker slot `i`: it is gone for good, and
    /// [`Work::add_extra`] may use the slot again.
    fn end_extra(&mut self, i: usize) {
        self.park(i);
    }

    /// Who can grow for each pending range no idle worker will take: per such
    /// range, the range and the running lanes that may be asked for an extra
    /// worker for it, in lane order (#2231).
    ///
    /// Ranges are matched to idle workers one to one, in queue order: an idle
    /// worker is an alive slot that holds no range, and it takes a range it
    /// covers, or one that holds a chunk no running lane covers (#2225) unless
    /// its lane is barred from those ([`Work::barred`]), on its next pick. A
    /// lane may be asked for a range only while its own worker runs a range of
    /// its own and `can_grow` allows it; its `LaneWiden` bounds how many extra
    /// workers it runs. It must
    /// also cover part of that range, or, for a range that holds a chunk no
    /// running lane covers, not be barred from pull-through: the same rule as
    /// for an idle worker, so a remainder only the faulted lane covered still
    /// finds a taker (#2230).
    fn growth_wanted(
        &self,
        total_bytes: u64,
        can_grow: impl Fn(usize) -> bool,
    ) -> Vec<(AlignedRange, Vec<usize>)> {
        let covers = |slot: usize, seg: &AlignedRange| {
            self.coverage
                .get(slot)
                .is_some_and(|c| !covered_part(c, seg.chunk_ranges(), total_bytes).is_empty())
        };
        let mut idle: Vec<usize> = (0..self.in_flight.len())
            .filter(|&i| {
                self.alive.get(i) == Some(&true)
                    && self.in_flight.get(i).is_some_and(Option::is_none)
                    && !self.stands_aside(i)
            })
            .collect();
        let mut wanted = Vec::new();
        for seg in &self.pending {
            let orphan = !self.uncovered_part(seg, total_bytes).is_empty();
            if let Some(pos) = idle
                .iter()
                .position(|&i| (orphan && !self.barred(i)) || covers(i, seg))
            {
                idle.swap_remove(pos);
                continue;
            }
            let candidates = (0..self.in_flight.len())
                .filter(|&lane| {
                    self.extra.get(lane) == Some(&false)
                        && self.alive.get(lane) == Some(&true)
                        && self.in_flight.get(lane).is_some_and(Option::is_some)
                        && !self.stands_aside(lane)
                        && can_grow(lane)
                        && ((orphan && !self.barred(lane)) || covers(lane, seg))
                })
                .collect();
            wanted.push((seg.clone(), candidates));
        }
        wanted
    }

    /// Mark lane `i`'s worker ended. Every `pending` entry stays: a cooling
    /// lane may return, and a rediscovered holder may cover what no live lane
    /// does.
    fn park(&mut self, i: usize) {
        if let Some(alive) = self.alive.get_mut(i) {
            *alive = false;
        }
    }

    /// Mark lane `i`'s worker running again.
    fn revive(&mut self, i: usize) {
        if let Some(alive) = self.alive.get_mut(i) {
            *alive = true;
        }
    }

    /// Whether some lane holds a range in flight. A worker with nothing to
    /// pick parks while this holds, since a peer's range may yet be re-queued
    /// or become splittable.
    fn busy(&self) -> bool {
        self.in_flight.iter().any(Option::is_some)
    }

    /// Whether a lane over `coverage` has anything to take: a pending entry it
    /// covers at least in part, a pending chunk no running lane covers (any
    /// lane may take that one, #2225, when `take_uncovered` allows it), or a
    /// range in flight it would steal from now ([`Work::plan_split`], #2303).
    /// That check counts every byte in flight past its victim's received
    /// frontier as missing. `slot` is the lane's slot when it ran before in
    /// this acquire: it steals at the speed it had, so it has no work when its
    /// share is too small, and it has some when it would relieve a slow source
    /// of a range it covers (#2348). Only a running lane's own worker takes
    /// over bytes outside its coverage, so the loop starts no lane for those.
    /// Without a slot, the lane has no rate, and the check declines only a
    /// steal that the size floors or the lane's coverage rule out.
    fn has_work_for(
        &self,
        slot: Option<usize>,
        coverage: &Coverage,
        total_bytes: u64,
        take_uncovered: bool,
    ) -> bool {
        if self
            .pending
            .iter()
            .any(|seg| !covered_part(coverage, seg.chunk_ranges(), total_bytes).is_empty())
            || (take_uncovered && self.uncovered(total_bytes))
        {
            return true;
        }
        let mut in_flight: Vec<(u64, u64)> = self.in_flight.iter().flatten().copied().collect();
        in_flight.sort_unstable();
        // The ranges in flight are valid ranges of the blob, so the plans
        // raise no alignment error; an error reads as no work.
        let takeover = slot.map(|i| self.plan_takeover(i, total_bytes, coverage));
        let relieves = takeover.is_some_and(|plan| {
            matches!(plan, Ok(Some(plan)) if covers_byte_range(
                coverage,
                plan.tail.fetch_start(),
                plan.tail.fetch_len(),
                total_bytes,
            ))
        });
        relieves
            || matches!(
                self.plan_split(total_bytes, coverage, &in_flight, slot),
                Ok(Some(_))
            )
    }

    /// Whether worker `i`, parked with nothing to take, has a steal due now
    /// ([`Work::plan_steal`]) at its rate over its last units. `missing` is
    /// the store's missing byte runs. Changes nothing.
    ///
    /// # Errors
    ///
    /// As [`steal_split`]: the error [`Work::pick`] would raise on the same
    /// plan.
    fn steal_due(
        &self,
        i: usize,
        total_bytes: u64,
        coverage: &Coverage,
        missing: &[(u64, u64)],
    ) -> anyhow::Result<bool> {
        if self.stands_aside(i) {
            return Ok(false);
        }
        Ok(self
            .plan_steal(total_bytes, coverage, missing, i)?
            .is_some())
    }

    /// What lane `lane` has left to verify on its streams, those that gave way
    /// aside.
    fn lane_left(&self, lane: usize, total_bytes: u64) -> u64 {
        (0..self.in_flight.len())
            .filter(|&i| self.lane_of.get(i) == Some(&lane) && !self.gave_way(i))
            .filter_map(|i| {
                let (start, len) = self.in_flight.get(i).copied().flatten()?;
                let frontier = &self.live.get(i)?.progress.frontier;
                let reached = frontier.load(Ordering::SeqCst).max(start);
                let end = start.saturating_add(len).min(total_bytes);
                Some(end.saturating_sub(reached))
            })
            .fold(0, u64::saturating_add)
    }

    /// The speed of lane `lane`'s source, when it may count against the
    /// source: it is measured over a whole window ([`Pace::is_evidence`]), and
    /// at that speed `left` bytes take longer than [`RELIEF_GRACE`]. A handover
    /// may take as long as that to end, and it can cost credit paid ahead.
    fn judged_rate(&self, lane: usize, left: u64) -> Option<u64> {
        let pace = self.lane_pace(lane).filter(|pace| pace.is_evidence())?;
        let soon = pace.bytes_per_sec.saturating_mul(RELIEF_GRACE.as_secs());
        (left > soon).then_some(pace.bytes_per_sec)
    }

    /// The bytes queued for no lane yet.
    fn queued(&self) -> u64 {
        let lens = self.pending.iter().map(AlignedRange::fetch_len);
        lens.fold(0, u64::saturating_add)
    }

    /// Why worker `owner`'s source is too slow beside one that delivers
    /// `faster` bytes per second and that worker `i` fetches from: `owner`
    /// fetches for another lane, it streams now and did not give way yet, and
    /// [`SLOW_SOURCE_FACTOR`] times its source's speed
    /// ([`Work::judged_rate`]) is at most `faster`.
    fn slow_beside(
        &self,
        owner: usize,
        i: usize,
        faster: u64,
        total_bytes: u64,
    ) -> Option<SourceTooSlow> {
        let (lane, own_lane) = (*self.lane_of.get(owner)?, *self.lane_of.get(i)?);
        if lane == own_lane || self.gave_way(owner) || !self.live.get(owner)?.is_running() {
            return None;
        }
        let rate = self.judged_rate(lane, self.lane_left(lane, total_bytes))?;
        (rate.saturating_mul(SLOW_SOURCE_FACTOR) <= faster)
            .then_some(SourceTooSlow::BesideFaster { rate, faster })
    }

    /// The takeover worker `i` over `coverage` would make now: everything a
    /// slow lane ([`Work::slow_beside`]) has left past its verified frontier,
    /// from the next chunk group on. No size floor applies, so a slow source
    /// keeps nothing. Of several slow lanes, the one with the most left, or
    /// the earliest one under `front_first`. A lane barred from pull-through
    /// takes a remainder only when it covers all of it.
    ///
    /// # Errors
    ///
    /// An alignment error (never on the ranges this scheduler holds).
    fn plan_takeover(
        &self,
        i: usize,
        total_bytes: u64,
        coverage: &Coverage,
    ) -> anyhow::Result<Option<PlannedSteal>> {
        let Some(faster) = self.source_rate(i).filter(|_| !self.is_broken(i)) else {
            return Ok(None);
        };
        let best = (0..self.in_flight.len())
            .filter_map(|owner| {
                let (from, len) = self.past_frontier(owner, total_bytes)?;
                let why = self.slow_beside(owner, i, faster, total_bytes)?;
                (!self.barred(i) || covers_byte_range(coverage, from, len, total_bytes))
                    .then_some((owner, from, len, why))
            })
            .min_by_key(|&(_, from, len, _)| {
                if self.front_first {
                    from
                } else {
                    u64::MAX - len
                }
            });
        let Some((victim, from, len, why)) = best else {
            return Ok(None);
        };
        Ok(Some(PlannedSteal {
            victim,
            tail: align_range(from, len, total_bytes)?,
            kind: StealKind::SlowVictim(why),
        }))
    }

    /// What worker `owner` holds past its verified frontier, from the next
    /// chunk group on, as `(start, len)`. `None` when it holds nothing there,
    /// or has verified nothing of its range: a takeover leaves its victim the
    /// bytes it verified.
    fn past_frontier(&self, owner: usize, total_bytes: u64) -> Option<(u64, u64)> {
        let (start, len) = self.in_flight.get(owner).copied().flatten()?;
        let end = start.saturating_add(len).min(total_bytes);
        let progress = &self.live.get(owner)?.progress;
        let group = decdn_bao_range::CHUNK_GROUP_BYTES;
        let from = progress
            .frontier
            .load(Ordering::SeqCst)
            .div_ceil(group)
            .saturating_mul(group);
        (start < from && from < end).then(|| (from, end - from))
    }

    /// Whether worker `i`, parked on the consumer, would take over a slow lane
    /// ahead of the range it holds ([`Work::plan_takeover`]). The consumer
    /// waits for that lane, so the worker gives its own range back for it.
    ///
    /// # Errors
    ///
    /// As [`Work::plan_takeover`].
    fn takeover_ahead(
        &self,
        i: usize,
        coverage: &Coverage,
        total_bytes: u64,
    ) -> anyhow::Result<bool> {
        let Some((start, _)) = self.in_flight.get(i).copied().flatten() else {
            return Ok(false);
        };
        Ok(self
            .plan_takeover(i, total_bytes, coverage)?
            .is_some_and(|plan| plan.tail.fetch_start() < start))
    }

    /// The one lane whose source runs now, its speed, and what it has left
    /// past its frontier, per stream. `None` while another source runs, while
    /// its speed does not count against it ([`Work::judged_rate`]), and while
    /// one of its streams has verified nothing of its range. A worker that
    /// waits for the consumer does not run.
    fn sole_runner(&self, total_bytes: u64) -> Option<SoleRunner> {
        let running: Vec<usize> = (0..self.in_flight.len())
            .filter(|&i| self.in_flight.get(i).is_some_and(Option::is_some))
            .filter(|&i| !self.gave_way(i))
            .filter(|&i| self.live.get(i).is_some_and(|unit| unit.is_running()))
            .collect();
        let lane = *self.lane_of.get(*running.first()?)?;
        if running.iter().any(|&i| self.lane_of.get(i) != Some(&lane)) {
            return None;
        }
        // The queue is this lane's too, while it runs alone.
        let work = self
            .lane_left(lane, total_bytes)
            .saturating_add(self.queued());
        let rate = self.judged_rate(lane, work)?;
        let left = running
            .iter()
            .map(|&i| {
                let (from, len) = self.past_frontier(i, total_bytes)?;
                Some((i, align_range(from, len, total_bytes).ok()?))
            })
            .collect::<Option<Vec<_>>>()?;
        let (time, _) = self.lane_reading(lane, &self.lane_units(lane));
        let alone = time.saturating_sub(self.paces.get(lane)?.shared_until);
        Some(SoleRunner {
            lane,
            rate,
            long_alone: alone >= PACE_WINDOW,
            left,
        })
    }

    /// Whether a lane that waits would take over from `slow`: it has nothing
    /// to do and may take a part of every range `slow` has left, or it is
    /// parked on the consumer and would give its range back for each of them
    /// ([`Work::earlier_pending`]). A lane known to be no faster does not, nor
    /// does an origin that leaves the work to another node's lane.
    fn has_waiting_taker(&self, slow: &SoleRunner, total_bytes: u64) -> bool {
        (0..self.in_flight.len()).any(|i| {
            self.extra.get(i) == Some(&false)
                && self.alive.get(i) == Some(&true)
                && self.lane_of.get(i) != Some(&slow.lane)
                && !self.gave_way(i)
                && !self.node_first(i, Some(slow.lane))
                && self.source_rate(i).is_none_or(|rate| rate > slow.rate)
                && slow.left.iter().all(|(_, left)| {
                    let held = self.in_flight.get(i).copied().flatten();
                    held.is_none_or(|(start, _)| left.fetch_start() < start)
                        && self.may_take(i, left, total_bytes)
                })
        })
    }

    /// Whether worker `i` would take `seg`, or a part of it, from `pending`. A
    /// worker that holds a range under `front_first` gives it back only for a
    /// range it covers whole ([`Work::earlier_pending`]).
    fn may_take(&self, i: usize, seg: &AlignedRange, total_bytes: u64) -> bool {
        let Some(coverage) = self.coverage.get(i) else {
            return false;
        };
        if self.front_first && self.in_flight.get(i).is_some_and(Option::is_some) {
            return covers_byte_range(coverage, seg.fetch_start(), seg.fetch_len(), total_bytes);
        }
        !self.barred(i) || !covered_part(coverage, seg.chunk_ranges(), total_bytes).is_empty()
    }

    /// Whether a pending entry waits that no running lane would take.
    fn stranded(&self, total_bytes: u64) -> bool {
        self.pending.iter().any(|seg| {
            !(0..self.in_flight.len()).any(|i| {
                self.extra.get(i) == Some(&false)
                    && self.alive.get(i) == Some(&true)
                    && !self.stands_aside(i)
                    && self.may_take(i, seg, total_bytes)
            })
        })
    }

    /// Put everything `slow` has left back in `pending` for another source,
    /// and end its workers ([`Unit::relief`]) for `why`. Returns the bytes
    /// that moved.
    ///
    /// # Errors
    ///
    /// As [`Work::trim`].
    fn give_way(
        &mut self,
        slow: SoleRunner,
        why: SourceTooSlow,
        total_bytes: u64,
    ) -> anyhow::Result<u64> {
        let mut moved = 0_u64;
        for (i, tail) in slow.left {
            if let Some((tail, unit, _)) = self.trim(i, tail, total_bytes)? {
                moved = moved.saturating_add(tail.fetch_len());
                self.pending.push_back(tail);
                // A unit gives way once; a later reason adds nothing.
                let _ = unit.relief.set(why);
            }
        }
        Ok(moved)
    }

    /// The chunks of `seg` no running lane covers. A lane that stands aside
    /// ([`Work::stands_aside`]) covers nothing.
    fn uncovered_part(&self, seg: &AlignedRange, total_bytes: u64) -> ChunkRanges {
        let mut held = ChunkRanges::empty();
        for (_, coverage) in self
            .coverage
            .iter()
            .enumerate()
            .filter(|&(i, _)| self.alive.get(i) == Some(&true) && !self.stands_aside(i))
        {
            held |= covered_part(coverage, seg.chunk_ranges(), total_bytes);
        }
        seg.chunk_ranges().clone() - held
    }

    /// Whether a pending entry holds a chunk no running lane covers. Such a
    /// chunk goes to any lane, which serves it by pull-through.
    fn uncovered(&self, total_bytes: u64) -> bool {
        self.uncovered_beside(total_bytes, &[])
    }

    /// Whether a pending entry holds a chunk that no running lane covers and
    /// no coverage in `building` covers: the lanes still connecting or
    /// building, each over its holder's coverage. Such a chunk has no known
    /// holder on its way to serve it, so it keeps discovery looking for a node
    /// that covers it. A chunk a building lane covers already has its holder.
    fn uncovered_beside(&self, total_bytes: u64, building: &[Coverage]) -> bool {
        self.pending.iter().any(|seg| {
            let left = self.uncovered_part(seg, total_bytes);
            let mut held = ChunkRanges::empty();
            for coverage in building {
                held |= covered_part(coverage, &left, total_bytes);
            }
            !(left - held).is_empty()
        })
    }

    /// Plan the first batch of lanes: give every lane a slot, and replace
    /// `pending` with `missing` spread across the lanes' `coverages` (`None`
    /// for a lane that holds the whole blob). Returns the lanes' slots, in
    /// order.
    ///
    /// # Errors
    ///
    /// A segmentation alignment error.
    fn seed(
        &mut self,
        missing: &ChunkRanges,
        total_bytes: u64,
        coverages: &[Option<Coverage>],
    ) -> anyhow::Result<Vec<usize>> {
        let slots: Vec<usize> = coverages
            .iter()
            .map(|coverage| self.add_lane(coverage.clone(), total_bytes))
            .collect();
        let planned: Vec<Coverage> = slots
            .iter()
            .filter_map(|&slot| self.coverage.get(slot).cloned())
            .collect();
        self.pending = plan_pending(missing, total_bytes, &planned)?;
        Ok(slots)
    }

    /// Worker `i`'s in-flight slot. An out-of-range `i` is a wiring bug, not a
    /// condition to absorb: silently no-op'ing it would let the worker fetch
    /// (and pay for) a range `in_flight` never records, which a peer then reads
    /// as unowned and steals, so both pay for it.
    fn slot_mut(&mut self, i: usize) -> anyhow::Result<&mut Option<(u64, u64)>> {
        match self.in_flight.get_mut(i) {
            Some(slot) => Ok(slot),
            None => anyhow::bail!("worker index {i} out of range for in-flight slots"),
        }
    }

    /// Under the caller's lock, choose worker `i`'s next range. Pop the FIRST
    /// pending segment `coverage` includes (a worker prefers what it covers,
    /// #1506), else the first covered run of a pending entry, else the first
    /// run of pending chunks no running lane covers (#2225), unless the
    /// worker's lane is barred from those ([`Work::barred`]). When none remain,
    /// take everything a slow lane has left ([`Work::plan_takeover`]), or,
    /// with no slow lane, steal the aligned tail of the missing remainder of
    /// the range in flight whose covered suffix ([`covered_suffix_start`])
    /// misses the most, split by the two lanes' rates ([`steal_split`]). Under
    /// `front_first`, a slow lane's remainder comes before a pending entry
    /// that starts past it, and after one that starts before it. The split
    /// lies past the victim's received frontier. The steal trims the victim to
    /// end at that split, so no other freed worker can re-steal the same tail,
    /// and lowers the victim's end
    /// (`Unit::stop_at`, [`Work::live`]) to the split, so the victim stops its
    /// open stream there. `missing` is the store's missing byte runs, read
    /// just before the pick; it only overstates what is missing, since bytes
    /// that land after the read are never taken away. Records the choice in
    /// `in_flight[i]`, and gives the unit fresh live state.
    /// `Ok(None)` means there is nothing this worker can start right now: it
    /// parks while [`Work::busy`] holds, and ends otherwise.
    ///
    /// With `steal` off, the pick stops before the steal: an extra worker
    /// takes one queued piece and never steals, so it adds at most one stream
    /// beside its lane's own.
    ///
    /// # Errors
    ///
    /// An out-of-range worker index; or the alignment error [`steal_split`]
    /// raises on an out-of-bounds range (never on the ranges this scheduler
    /// feeds it).
    fn pick(
        &mut self,
        i: usize,
        total_bytes: u64,
        coverage: &Coverage,
        steal: bool,
        missing: &[(u64, u64)],
    ) -> anyhow::Result<Option<Picked>> {
        // A fresh live state for the unit, so a steal can only lower the end
        // of the unit it trims.
        let unit = Arc::new(Unit::new());
        match (self.live.get_mut(i), self.counted.get_mut(i)) {
            (Some(live), Some(counted)) => {
                *live = Arc::clone(&unit);
                *counted = (Duration::ZERO, 0);
            }
            _ => anyhow::bail!("worker index {i} out of range for unit state"),
        }
        if self.stands_aside(i) {
            *self.slot_mut(i)? = None;
            return Ok(None);
        }
        // Under consumption pacing, a slow lane's remainder comes before the
        // entries behind it: with none in front of it that this worker may
        // take, the steal below takes it over.
        let takeover = if steal && self.front_first {
            self.plan_takeover(i, total_bytes, coverage)?
        } else {
            None
        };
        let before = takeover.map_or(u64::MAX, |plan| plan.tail.fetch_start());
        let covered = |seg: &AlignedRange| {
            seg.fetch_start() < before
                && covers_byte_range(coverage, seg.fetch_start(), seg.fetch_len(), total_bytes)
        };
        let coverable = if self.front_first {
            self.pending
                .iter()
                .enumerate()
                .filter(|(_, seg)| covered(seg))
                .min_by_key(|(_, seg)| seg.fetch_start())
                .map(|(pos, _)| pos)
        } else {
            self.pending.iter().position(covered)
        };
        if let Some(pos) = coverable {
            // `pos` came from this same deque's `position`, so it is always
            // in range; `VecDeque::remove` returns `Option`, never panics.
            if let Some(seg) = self.pending.remove(pos) {
                *self.slot_mut(i)? = Some((seg.fetch_start(), seg.fetch_len()));
                return Ok(Some(Picked {
                    range: seg,
                    uncovered: false,
                    unit,
                }));
            }
        }
        // An entry this worker covers only in part (queued before any lane's
        // coverage split it): take its first covered run and leave the rest
        // queued in its place.
        // Coverage is a preference (#2225): a pending chunk no running lane
        // covers goes to this worker, whose node serves it by pull-through,
        // rather than waiting for a covering node to join. No pending entry
        // holds a chunk this worker covers by then, so such a part lies wholly
        // outside its coverage. A lane barred from pull-through takes none.
        let taken = match self.take_part(total_bytes, before, |_, seg| {
            covered_part(coverage, seg.chunk_ranges(), total_bytes)
        })? {
            Some(part) => Some((part, false)),
            None if self.barred(i) => None,
            None => self
                .take_part(total_bytes, before, |w, seg| {
                    w.uncovered_part(seg, total_bytes)
                })?
                .map(|part| (part, true)),
        };
        if let Some((picked, uncovered)) = taken {
            *self.slot_mut(i)? = Some((picked.fetch_start(), picked.fetch_len()));
            return Ok(Some(Picked {
                range: picked,
                uncovered,
                unit,
            }));
        }
        if !steal {
            *self.slot_mut(i)? = None;
            return Ok(None);
        }
        let Some(plan) = self.plan_steal(total_bytes, coverage, missing, i)? else {
            *self.slot_mut(i)? = None;
            return Ok(None);
        };
        self.take_tail(i, total_bytes, coverage, plan, unit)
    }

    /// The steal worker `stealer` over `coverage` would make now
    /// ([`PlannedSteal`]): its victim's slot in `in_flight`, the aligned tail
    /// it takes, and the rule it takes it by. `None` when no range in flight
    /// has a tail worth a fresh stream. Changes nothing.
    ///
    /// A slow lane comes first ([`Work::plan_takeover`]): a healthy
    /// steal would leave it a share by rate, and the size floors could leave
    /// it everything. With no slow lane, the stealer steals inside a range's
    /// covered suffix ([`steal_split`]).
    ///
    /// Each candidate victim's received prefix reads as delivered, not
    /// missing: its checkpoints may not be durable yet, but its open stream
    /// already carried those bytes, and a split behind them would hand them
    /// to the stealer too. `steal_split` returns WHICH remaining range it
    /// split, so the caller trims that exact victim: no second argmax to agree
    /// with. The split declines a steal that would leave the victim no missing
    /// byte: that steal takes the victim's whole remaining work, and the
    /// victim, with nothing left, would steal it straight back.
    ///
    /// # Errors
    ///
    /// As [`steal_split`].
    fn plan_steal(
        &self,
        total_bytes: u64,
        coverage: &Coverage,
        missing: &[(u64, u64)],
        stealer: usize,
    ) -> anyhow::Result<Option<PlannedSteal>> {
        if let Some(plan) = self.plan_takeover(stealer, total_bytes, coverage)? {
            return Ok(Some(plan));
        }
        self.plan_split(total_bytes, coverage, missing, Some(stealer))
    }

    /// The healthy steal of [`Work::plan_steal`]: a share by rate of a range's
    /// covered suffix. Each side counts at the rate of its own range, and a
    /// victim with no verified byte in its range yet at the speed its source
    /// has shown.
    ///
    /// # Errors
    ///
    /// As [`steal_split`].
    fn plan_split(
        &self,
        total_bytes: u64,
        coverage: &Coverage,
        missing: &[(u64, u64)],
        stealer: Option<usize>,
    ) -> anyhow::Result<Option<PlannedSteal>> {
        let (owners, remaining): (Vec<usize>, Vec<(u64, u64)>) = self
            .in_flight
            .iter()
            .enumerate()
            .filter_map(|(idx, slot)| slot.map(|r| (idx, r)))
            .unzip();
        let received: Vec<(u64, u64)> = owners
            .iter()
            .zip(&remaining)
            .filter_map(|(&owner, &(start, _))| {
                let frontier = self
                    .live
                    .get(owner)?
                    .progress
                    .frontier
                    .load(Ordering::SeqCst);
                (frontier > start).then(|| (start, frontier - start))
            })
            .collect();
        let missing = without_runs(missing, &received);
        let victim_rate = |k: usize| {
            owners
                .get(k)
                .and_then(|&owner| self.live.get(owner)?.rate().or(self.settled_rate(owner)))
        };
        let covered = steal_split(
            &remaining,
            &missing,
            total_bytes,
            |s, l| covered_suffix_start(coverage, s, l, total_bytes),
            stealer.and_then(|i| self.rates.get(i).copied().flatten()),
            victim_rate,
        )?;
        Ok(covered.and_then(|(k, tail)| {
            Some(PlannedSteal {
                victim: *owners.get(k)?,
                tail,
                kind: StealKind::CoveredSuffix,
            })
        }))
    }

    /// Carry out `plan` for worker `i`, which holds nothing: move the tail
    /// from its victim to `i`, with `unit`, the unit's own live state. A
    /// takeover ends its victim ([`Unit::relief`]).
    ///
    /// # Errors
    ///
    /// As [`Work::pick`].
    fn take_tail(
        &mut self,
        i: usize,
        total_bytes: u64,
        coverage: &Coverage,
        plan: PlannedSteal,
        unit: Arc<Unit>,
    ) -> anyhow::Result<Option<Picked>> {
        let PlannedSteal { victim, tail, kind } = plan;
        let Some((tail, victim_unit, frontier)) = self.trim(victim, tail, total_bytes)? else {
            *self.slot_mut(i)? = None;
            return Ok(None);
        };
        let stealer = self.providers.get(i).copied().flatten();
        let victim_provider = self.providers.get(victim).copied().flatten();
        let victim_range = self.in_flight.get(victim).copied().flatten();
        let hash = blake3::Hash::from_bytes(self.hash).to_hex();
        match kind {
            StealKind::CoveredSuffix => tracing::debug!(
                stealer = ?stealer,
                victim = ?victim_provider,
                %hash,
                kind = kind.as_str(),
                split = tail.fetch_start(),
                stolen = tail.fetch_len(),
                victim_range = ?victim_range,
                victim_frontier = frontier,
                stealer_rate = self.rates.get(i).copied().flatten(),
                victim_rate = victim_unit.rate(),
                "stole the tail of a lane's missing remainder"
            ),
            // Rare, and the cure for a tail one slow lane would set alone:
            // visible without debug logs.
            StealKind::SlowVictim(why) => {
                // A unit gives way once; a later reason adds nothing.
                let _ = victim_unit.relief.set(why);
                tracing::info!(
                    stealer = ?stealer,
                    victim = ?victim_provider,
                    %hash,
                    kind = kind.as_str(),
                    split = tail.fetch_start(),
                    stolen = tail.fetch_len(),
                    victim_range = ?victim_range,
                    victim_frontier = frontier,
                    reason = %why,
                    "a faster source took over what a slow one had left"
                );
            }
        }

        // A covered-suffix tail lies inside the stealer's coverage; a
        // slow-victim tail may not, and its node serves that part by
        // pull-through.
        let uncovered =
            !covers_byte_range(coverage, tail.fetch_start(), tail.fetch_len(), total_bytes);
        *self.slot_mut(i)? = Some((tail.fetch_start(), tail.fetch_len()));
        Ok(Some(Picked {
            range: tail,
            uncovered,
            unit,
        }))
    }

    /// Move `tail` off worker `victim`'s range: trim the range to end at the
    /// split, and lower the victim's end to it. Returns the tail to hand on,
    /// the victim's live state and its verified frontier, or `None` when the
    /// tail cannot move. At most one lane owns any range, by construction, in
    /// the work-state.
    ///
    /// Both changes are made under the caller's one lock: the victim's leg
    /// stops at the split on its open stream, and the victim opens no new
    /// stream for the part it keeps. A caller that gets `None` must hand out
    /// nothing: two workers would own overlapping ranges, and both would pay
    /// for the overlap.
    ///
    /// # Errors
    ///
    /// An alignment error (never on the ranges this scheduler holds).
    fn trim(
        &mut self,
        victim: usize,
        tail: AlignedRange,
        total_bytes: u64,
    ) -> anyhow::Result<Option<(AlignedRange, Arc<Unit>, u64)>> {
        let Some(unit) = self.live.get(victim).map(Arc::clone) else {
            return Ok(None);
        };
        let Some(Some((start, len))) = self.in_flight.get_mut(victim) else {
            return Ok(None);
        };
        if tail.fetch_start() <= *start {
            return Ok(None);
        }
        // Lower the end, then read the victim's frontier again. Both sides
        // order their two accesses `SeqCst`: the victim publishes each
        // verified group's end, then reads its own end (`fill_gap`). So
        // either the victim sees the lowered end before it verifies past the
        // split, or this read sees a frontier at or past the split.
        unit.stop_at.fetch_min(tail.fetch_start(), Ordering::SeqCst);
        let frontier = unit.progress.frontier.load(Ordering::SeqCst);
        if frontier >= tail.fetch_end() {
            // The victim received its whole range before it saw the lowered
            // end, and its leg drains to the end: nothing is left to take.
            return Ok(None);
        }
        // A victim that verified up to or past the split before it saw the
        // lowered end stops at the frontier read here, or one chunk group past
        // it. The tail starts at that frontier, so the two overlap by at most
        // one group and leave no byte unowned.
        let split = frontier.max(tail.fetch_start());
        *len = split - *start;
        let tail = if split == tail.fetch_start() {
            tail
        } else {
            align_range(split, tail.fetch_end() - split, total_bytes)?
        };
        Ok(Some((tail, unit, frontier)))
    }

    /// Take the first run of `part_of` of the first pending entry that starts
    /// under `before` and where it is not empty (the lowest-offset one under
    /// `front_first`), and queue the entry's other pieces where it stood.
    ///
    /// # Errors
    ///
    /// An alignment error on a piece (never on the ranges this scheduler
    /// queues).
    fn take_part(
        &mut self,
        total_bytes: u64,
        before: u64,
        part_of: impl Fn(&Self, &AlignedRange) -> ChunkRanges,
    ) -> anyhow::Result<Option<AlignedRange>> {
        let mut parts = self.pending.iter().enumerate().filter_map(|(pos, seg)| {
            if seg.fetch_start() >= before {
                return None;
            }
            let part = part_of(self, seg);
            let &(start, len) = contiguous_byte_ranges(&part, total_bytes).first()?;
            Some((pos, start, len))
        });
        let found = if self.front_first {
            parts.min_by_key(|&(_, start, _)| start)
        } else {
            parts.next()
        };
        let Some((pos, start, len)) = found else {
            return Ok(None);
        };
        let take = align_range(start, len, total_bytes)?;
        let Some(seg) = self.pending.remove(pos) else {
            return Ok(None);
        };
        let rest = seg.chunk_ranges().clone() - take.chunk_ranges();
        for (k, (s, l)) in contiguous_byte_ranges(&rest, total_bytes)
            .into_iter()
            .enumerate()
        {
            self.pending
                .insert(pos.saturating_add(k), align_range(s, l, total_bytes)?);
        }
        Ok(Some(take))
    }

    /// Whether a pending segment worker `i` can serve starts before the range
    /// `i` holds now. A consumption-paced worker parked on its window checks
    /// this to hand its range back and take the earlier one (see
    /// [`yield_to_front`]).
    fn earlier_pending(&self, i: usize, coverage: &Coverage, total_bytes: u64) -> bool {
        let Some(Some((start, _))) = self.in_flight.get(i) else {
            return false;
        };
        self.pending.iter().any(|seg| {
            seg.fetch_start() < *start
                && covers_byte_range(coverage, seg.fetch_start(), seg.fetch_len(), total_bytes)
        })
    }

    /// Release worker `i`'s range once its `fill_gap` returns, so a peer's steal
    /// computation stops counting the finished range and this lane can be
    /// re-picked for more work.
    ///
    /// # Errors
    ///
    /// An out-of-range worker index (see [`Work::slot_mut`]).
    fn clear(&mut self, i: usize) -> anyhow::Result<()> {
        *self.slot_mut(i)? = None;
        Ok(())
    }
}

/// `coverage`'s covered discovery blocks as inclusive runs, `0-22,42-66`, for
/// a log line; `none` when it covers no block.
pub(crate) fn block_runs(coverage: &Coverage) -> String {
    if coverage.is_empty() {
        return "none".to_owned();
    }
    coverage
        .ranges()
        .iter()
        .map(|run| {
            let (start, last) = (run.start, run.end.saturating_sub(1));
            if start == last {
                start.to_string()
            } else {
                format!("{start}-{last}")
            }
        })
        .collect::<Vec<_>>()
        .join(",")
}

/// Byte ranges as `offset+len` runs, `0+1543503872,2818572288+872415232`, for
/// a log line.
fn byte_runs(ranges: impl Iterator<Item = (u64, u64)>) -> String {
    ranges
        .map(|(start, len)| format!("{start}+{len}"))
        .collect::<Vec<_>>()
        .join(",")
}

/// Spread `missing` across lanes of `coverage` (client planner, #1506): each
/// discovery block goes to one covering lane, rarest-cover-first, in lane order
/// as rank. The runs are then split further ONLY to reach otherwise-idle lanes:
/// the eager fan-out is a GLOBAL budget of at most one contiguous span per lane,
/// not a per-run multiplier. A run is split at most as many ways as lanes hold it
/// WHOLE, so every piece stays inside its holders' coverage; `split_evenly` keeps
/// each piece chunk-group aligned, below `steal_split`'s `MIN_SPLIT_SIZE` if need
/// be, so a small blob still engages every full holder from the start. A block
/// no lane covers is queued whole; any lane takes it and serves it by
/// pull-through (#2225), while discovery keeps looking for a node that covers
/// it.
///
/// # Errors
///
/// A segmentation alignment error.
fn plan_pending(
    missing: &ChunkRanges,
    total_bytes: u64,
    coverage: &[Coverage],
) -> anyhow::Result<VecDeque<AlignedRange>> {
    let sources: Vec<SourceCoverage> = coverage
        .iter()
        .enumerate()
        .map(|(source_ix, coverage)| SourceCoverage {
            source_ix,
            coverage: coverage.clone(),
        })
        .collect();
    let rank: Vec<usize> = (0..coverage.len()).collect();
    let (runs, uncovered) = spread_segments(missing, total_bytes, &sources, &rank);
    // A run spans its blocks' missing extent, which holds the holes between
    // separate requested ranges: keep only its missing pieces.
    let mut pieces = Vec::with_capacity(runs.len());
    for run in &runs {
        let span = align_range(run.offset, run.len, total_bytes)?;
        let run_missing = span.chunk_ranges() & missing;
        pieces.extend(contiguous_byte_ranges(&run_missing, total_bytes));
    }
    let mut seeds: Vec<RunSeed> = pieces
        .iter()
        .map(|&(offset, len)| {
            let holders = coverage
                .iter()
                .filter(|c| covers_byte_range(c, offset, len, total_bytes))
                .count()
                .max(1);
            RunSeed {
                offset,
                len,
                max_pieces: holders,
                pieces: 1,
            }
        })
        .collect();
    let mut spare = coverage.len().saturating_sub(seeds.len());
    while spare > 0 {
        // The still-splittable run whose next split yields the largest piece.
        let Some(seed) = seeds
            .iter_mut()
            .filter(|s| s.pieces < s.max_pieces)
            .max_by_key(|s| s.len / u64::try_from(s.pieces + 1).unwrap_or(u64::MAX))
        else {
            break;
        };
        seed.pieces += 1;
        spare -= 1;
    }
    let mut pending: VecDeque<AlignedRange> = VecDeque::with_capacity(seeds.len());
    for seed in &seeds {
        for seg in split_evenly(seed.offset, seed.len, seed.pieces, total_bytes)? {
            pending.push_back(seg);
        }
    }
    for (start, len) in contiguous_byte_ranges(&uncovered, total_bytes) {
        pending.push_back(align_range(start, len, total_bytes)?);
    }
    Ok(pending)
}

/// Re-queue worker `i`'s still-missing tail so another worker (or, after a
/// steal, this one) covers it. Takes the assignment out of `in_flight` FIRST,
/// under the lock, so no peer can steal it while the remainder is computed
/// off-lock; then pushes only the bytes `missing_ranges` still reports
/// missing. Verified bytes already stored are excluded, so nothing is
/// refetched. Returns what it put back, or `None` when worker `i` held
/// nothing.
async fn requeue_missing<St>(
    store: &St,
    work: &AsyncMutex<Work>,
    i: usize,
) -> anyhow::Result<Option<Requeued>>
where
    St: IngestStore,
{
    let assigned = {
        let mut w = work.lock().await;
        w.in_flight.get_mut(i).and_then(Option::take)
    };
    let Some(held) = assigned else {
        return Ok(None);
    };
    let total_bytes = store.total_bytes();
    let missing = store_missing(store, held.0, held.1).await?;
    let remainder = contiguous_byte_ranges(&missing, total_bytes);
    let sum = |runs: &[(u64, u64)]| runs.iter().map(|&(_, l)| l).fold(0, u64::saturating_add);
    let missing_bytes = sum(&remainder);
    let bytes = missing_bytes;
    if !remainder.is_empty() {
        let mut w = work.lock().await;
        for (s, l) in remainder {
            w.pending.push_back(align_range(s, l, total_bytes)?);
        }
    }
    Ok(Some(Requeued {
        held,
        bytes,
        missing: missing_bytes,
    }))
}

/// The bytes of `(start, len)` that a unit made present: those in
/// `pick_missing`, the runs the store missed when the unit picked its range,
/// less `still_missing`, the bytes of `(start, len)` the store misses now. A
/// byte never leaves the store, so each byte the unit landed counts once,
/// however many legs delivered it.
fn landed_within(pick_missing: &[(u64, u64)], start: u64, len: u64, still_missing: u64) -> u64 {
    let end = start.saturating_add(len);
    pick_missing
        .iter()
        .map(|&(s, l)| s.saturating_add(l).min(end).saturating_sub(s.max(start)))
        .fold(0, u64::saturating_add)
        .saturating_sub(still_missing)
}

/// What [`requeue_missing`] put back.
struct Requeued {
    /// The `(start, len)` range the worker held, trimmed by any steal.
    held: (u64, u64),
    /// The bytes re-queued to `pending`: the missing bytes of `held`.
    bytes: u64,
    /// The missing bytes of `held`: what another leg still fetches.
    missing: u64,
}

/// A worker's [`PacingWait`] under consumption pacing: the shared consumer wait,
/// plus a flag that says this worker is parked on it. [`yield_to_front`] reads
/// the flag, because a parked worker holds no open leg and can drop its range
/// without losing a paid byte.
struct ParkedWait<'a> {
    /// The consumer wait every lane shares.
    inner: &'a dyn PacingWait,
    /// `true` while this worker is parked in `inner`.
    parked: &'a AtomicBool,
    /// Woken when this worker parks.
    parked_wake: &'a Notify,
    /// The unit in flight, whose rate leaves out the time parked here.
    unit: &'a Unit,
}

/// Clears a worker's parked flag when its wait ends or is dropped.
struct Unpark<'a>(&'a AtomicBool);

impl Drop for Unpark<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

impl PacingWait for ParkedWait<'_> {
    fn wait(
        &self,
        observed: DownstreamFrontier,
        reason: WaitReason,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
        Box::pin(async move {
            self.parked.store(true, Ordering::Release);
            let _unpark = Unpark(self.parked);
            self.parked_wake.notify_waiters();
            // A parked worker holds no open leg, so it verifies nothing while
            // parked: the whole wait stays out of the unit's rate, both while
            // it lasts and after it ends.
            let _paused = self.unit.pause();
            self.inner.wait(observed, reason).await;
        })
    }
}

/// Resolve once worker `i` is parked on the consumer AND a range it can serve
/// waits ahead of its own: one in `pending`, or the remainder of a slow lane
/// ([`Work::takeover_ahead`]). The first happens when a lane nearer the
/// consumer faults and its remainder is re-queued: the consumer cannot read
/// past that gap, so this worker's own wait never ends, and unless it gives its
/// range back to take the earlier one, the fetch hangs. A slow lane's rate
/// gathers evidence without a wake, so a parked worker looks for one every
/// [`STEAL_RECHECK`].
///
/// # Errors
///
/// As [`Work::plan_takeover`].
async fn yield_to_front(
    work: &AsyncMutex<Work>,
    i: usize,
    coverage: &Coverage,
    total_bytes: u64,
    parked: &AtomicBool,
    parked_wake: &Notify,
    progress_wake: &Notify,
) -> anyhow::Result<()> {
    loop {
        // Register for both wakeups BEFORE the check, so a park or a re-queue
        // between the check and the await is not lost.
        let on_park = parked_wake.notified();
        let on_work = progress_wake.notified();
        tokio::pin!(on_park);
        tokio::pin!(on_work);
        on_park.as_mut().enable();
        on_work.as_mut().enable();
        let is_parked = parked.load(Ordering::Acquire);
        if is_parked {
            let w = work.lock().await;
            if w.earlier_pending(i, coverage, total_bytes)
                || w.takeover_ahead(i, coverage, total_bytes)?
            {
                return Ok(());
            }
        }
        tokio::select! {
            () = on_park => {}
            () = on_work => {}
            () = tokio::time::sleep(STEAL_RECHECK), if is_parked => {}
        }
    }
}

/// How a unit that ended as `end` ends its lane, when `relief` says that its
/// remainder moved to another source: as too slow, however its leg ended. A
/// fault of its own stays. The caller passes no `relief` for a lane that a
/// credential swap retires.
fn ended_too_slow(end: Option<UnitOutcome>, relief: Option<SourceTooSlow>) -> Option<UnitOutcome> {
    match (end, relief) {
        (None | Some(UnitOutcome::Completed | UnitOutcome::Cancelled), Some(why)) => {
            Some(UnitOutcome::Faulted(Some(anyhow::Error::new(why))))
        }
        (end, _) => end,
    }
}

/// Sample the speed of worker `i`'s source every [`PACE_SAMPLE`], for as long
/// as its unit runs ([`Work::count_lane`]).
async fn sample_pace(work: &AsyncMutex<Work>, i: usize) -> std::convert::Infallible {
    loop {
        tokio::time::sleep(PACE_SAMPLE).await;
        work.lock().await.count_lane(i);
    }
}

/// Everything a worker shares with the loop and its peers, borrowed from
/// [`acquire`]'s frame.
struct Engine<'a, St, Pc> {
    /// The store every lane writes. Its bound is the planner's size, read
    /// fresh at each use: the proven size.
    store: &'a St,
    hash: [u8; 32],
    pacer: &'a Pc,
    work: &'a AsyncMutex<Work>,
    /// Wakes workers parked because nothing was pickable, whenever a peer
    /// frees, re-queues, or ends.
    progress_wake: &'a Notify,
    /// ONE monotonic whole-blob delivered-byte counter behind the progress
    /// bar, which every lane folds its leg deltas into.
    progress_agg: &'a AtomicU64,
    /// The caller's progress callback, wrapped to tick the stop clock.
    on_progress: &'a (dyn Fn(u64, u64) + Send + Sync + 'a),
    pool: &'a SharedPool<'a>,
    /// The lane watchdog's window; zero turns it off.
    watchdog: Duration,
    pacing: Option<&'a ConsumptionPacing<'a>>,
    /// The delegated fetch's credential: a worker on a lane whose key it no
    /// longer holds ends at its next voucher boundary.
    credentials: Option<&'a CredentialSlot>,
}

/// One lane's worker: loop picking a range and driving `fill_gap` over it,
/// under a cancel/stall [`tokio::select!`], until the lane finds nothing to
/// take or faults. Exactly one outstanding range at a time (the loop drives one
/// `fill_gap` to a terminal outcome before the next pick): the
/// one-unit-per-source lane invariant, structurally.
///
/// A worker that cannot pick PARKS on `progress_wake` while a peer holds work,
/// because a peer's range may yet be re-queued or become splittable. It ends
/// [`LaneEnd::Idle`] once no lane holds work, and [`LaneEnd::Faulted`] on a
/// fault, after re-queueing its remainder. Either way it parks its slot
/// ([`Work::park`]) before it returns.
///
/// An `extra` worker (#2231) is one more stream of a busy lane, granted for a
/// faulted lane's remainder: it takes one queued piece, never steals, and ends
/// when that piece ends, when it finds none, or when its lane's own worker
/// has stopped.
///
/// # Errors
///
/// A store I/O failure or an out-of-range slot: faults of this process, not of
/// the source.
#[allow(clippy::too_many_lines, clippy::cognitive_complexity)]
// One pick -> drive -> outcome loop. The three unit outcomes each justify a
// money-relevant decision against the loop state they act on, and an extra
// worker's one-piece exits sit beside them; splitting them out would separate
// the decisions from that state.
async fn run_worker<St, S, Pc>(
    engine: &Engine<'_, St, Pc>,
    i: usize,
    lane: Arc<StreamCandidate<S>>,
    provider: Address,
    health: &PeerHealth,
    hold: &mut Hold<S>,
) -> anyhow::Result<WorkerEnd>
where
    St: IngestStore,
    S: BlobSource,
    Pc: Pacer,
{
    let extra = matches!(hold, Hold::Extra(_));
    let credential = WorkerCredential::start(engine.credentials, &lane);
    let Engine {
        store,
        hash,
        work,
        progress_wake,
        ..
    } = *engine;
    // This lane's coverage, cloned once so the worker reads it outside the
    // `Work` lock.
    let my_coverage = {
        let w = work.lock().await;
        match w.coverage.get(i).cloned() {
            Some(c) => c,
            None => anyhow::bail!("worker index {i} out of range for lane slots"),
        }
    };
    let started = Instant::now();
    let mut delivered = 0_u64;
    let mut pulled_through = None;
    let covered_served: Mutex<Vec<(u64, u64)>> = Mutex::new(Vec::new());
    let take_served = || {
        std::mem::take(
            &mut *covered_served
                .lock()
                .unwrap_or_else(PoisonError::into_inner),
        )
    };
    // Per-worker resume/quote state. The pool's spend is NOT in here: it is a
    // property of the one shared pool and lives in `pool`.
    let mut counters = DriveCounters::new();
    // Wake every parked peer: this worker changed the work state.
    let wake = || progress_wake.notify_waiters();
    // Under consumption pacing, this worker's wait records when it is parked, so
    // `yield_to_front` can move it to an earlier re-queued range.
    let lane_parked = AtomicBool::new(false);
    let lane_parked_wake = Notify::new();
    loop {
        // A swapped credential retires this worker: its last unit stopped at a
        // voucher boundary, paid for what it received. The rest goes back to
        // the queue, and the loop starts a lane under the new credential.
        if credential.retired(&lane) {
            requeue_missing(store, work, i).await?;
            {
                let mut w = work.lock().await;
                if extra {
                    w.end_extra(i);
                } else {
                    w.park(i);
                }
            }
            wake();
            return Ok(WorkerEnd {
                provider,
                end: LaneEnd::Retired,
                delivered,
                started,
                pulled_through,
                covered_served: take_served(),
                extra,
            });
        }
        // Register for the peer-progress wakeup BEFORE reading the work state, so
        // a peer that changes it between this read and the park below cannot slip
        // between the two and leave this worker asleep on work it could take.
        let parked = progress_wake.notified();
        tokio::pin!(parked);
        parked.as_mut().enable();

        // Tiny critical section: pick a range, then DROP the guard before the
        // `fill_gap` await (the guard does not cross the await point).
        let total_bytes = store.total_bytes();
        let idle = || WorkerEnd {
            provider,
            end: LaneEnd::Idle,
            delivered,
            started,
            pulled_through,
            covered_served: take_served(),
            extra,
        };
        // The store's missing runs, which a steal splits by. Read off the
        // lock and before the pick, so it only overstates what is missing.
        let missing = if extra {
            Vec::new()
        } else {
            contiguous_byte_ranges(&store_missing(store, 0, total_bytes).await?, total_bytes)
        };
        let picked = {
            let mut w = work.lock().await;
            // An extra worker whose lane's own worker stopped takes nothing.
            let lane_stopped = extra
                && w.lane_of
                    .get(i)
                    .and_then(|&l| w.alive.get(l))
                    .is_none_or(|alive| !alive);
            if lane_stopped {
                None
            } else if !hold.stream() {
                // A parked own worker gave its stream back and finds none
                // free now. It ends when no lane holds work; otherwise it
                // tries again on a peer's progress or after `GROWTH_RETRY`.
                if !w.busy() {
                    w.park(i);
                    drop(w);
                    wake();
                    return Ok(idle());
                }
                drop(w);
                tokio::select! {
                    () = parked.as_mut() => {}
                    () = tokio::time::sleep(GROWTH_RETRY) => {}
                }
                continue;
            } else {
                let picked = w.pick(i, total_bytes, &my_coverage, !extra, &missing)?;
                if picked.is_none() {
                    // Nothing to take: the stream goes back while the worker
                    // parks or ends.
                    hold.park();
                }
                picked
            }
        };
        let Some(Picked {
            range,
            uncovered,
            unit,
        }) = picked
        else {
            // Nothing to start right now. An extra worker ends here. A lane's
            // own worker ends only when no lane holds work; otherwise it
            // parks: a peer's range is still draining toward a requeue or a
            // splittable size. It wakes on a peer's change to the work state,
            // or once a steal turns due on the `STEAL_RECHECK` clock (#2348):
            // a slow victim's rate gathers evidence as it streams, and its
            // progress wakes nothing.
            {
                let mut w = work.lock().await;
                if extra {
                    w.end_extra(i);
                    drop(w);
                    wake();
                    return Ok(idle());
                }
                // A source that gave way waits in the loop, not here.
                if !w.busy() || w.gave_way(i) {
                    w.park(i);
                    drop(w);
                    wake();
                    return Ok(idle());
                }
            }
            tokio::select! {
                () = parked.as_mut() => {}
                res = steal_recheck(store, work, i, &my_coverage) => res?,
            }
            continue;
        };
        let (r_start, r_len) = (range.fetch_start(), range.fetch_len());

        // Present-bytes backstop (scheduling-independent invariant: "never fetch
        // or pay for bytes already present"). Between a peer's `fill_gap`
        // returning `Ok` and its `clear(i)`, that peer's `in_flight` still
        // advertises its just-COMPLETED, already-PAID range as steal-eligible; on
        // a multi-thread runtime this worker can `pick`/steal it in that window.
        // Re-deriving the still-missing sub-ranges OFF-lock and driving ONLY
        // those closes that window structurally: a stolen already-present range
        // yields an empty set and is skipped, so `fill_gap` (which resumes from
        // its paid frontier and would re-pull the whole span) never re-pays for a
        // present byte. Interior holes never arise (a picked range is contiguous
        // and delivered front-to-back), so this is normally one suffix gap or
        // (for a stolen completed range) none.
        let missing_gaps = contiguous_byte_ranges(
            &store_missing(store, r_start, r_len).await?,
            store.total_bytes(),
        );
        let gaps = crate::ledger::merge_spans(
            missing_gaps
                .iter()
                .copied()
                .map(|(start, len)| (start, start.saturating_add(len)))
                .collect(),
        );
        if gaps.is_empty() {
            let mut w = work.lock().await;
            w.clear(i)?;
            if extra {
                w.end_extra(i);
                drop(w);
                wake();
                return Ok(idle());
            }
            drop(w);
            wake();
            continue;
        }
        // Drive each still-missing gap OUTSIDE the lock, racing it against a
        // cancel and the stall watchdog. Dropping the `fill_gap` future on either
        // leaves the store's checkpointed prefix intact. `in_flight[i]` stays the
        // whole picked range, trimmed only by a peer's steal, so the steal's
        // split (read from the store's missing runs) and this worker's
        // `requeue_missing` (the missing bytes of that trimmed range) agree. A
        // steal also lowers `stop_at`, and the gap in flight ends at the split.
        let mut terminal: Option<UnitOutcome> = None;
        // The start of the gap the unit ended on, for an overshoot check.
        let mut piece_at = r_start;
        let lane_wait = engine.pacing.map(|p| ParkedWait {
            inner: p.pacing_wait,
            parked: &lane_parked,
            parked_wake: &lane_parked_wake,
            unit: &unit,
        });
        for (g_start, g_len) in gaps {
            // A retired lane opens no new leg.
            if credential.retired(&lane) {
                break;
            }
            piece_at = g_start;
            let verified = &unit.progress.verified;
            let before = verified.load(Ordering::Relaxed);
            // No anchor from an earlier gap: a cancel that drops `fill_gap`
            // before its first pass prices this gap from its own start.
            counters.leg_anchor = None;
            let outcome = {
                let fill = fill_gap(
                    store,
                    &lane.source,
                    engine.pacer,
                    &lane.ctx,
                    &lane.ledger,
                    hash,
                    g_start,
                    g_len,
                    &mut counters,
                    Some(engine.on_progress),
                    // The shared whole-blob delivered counter: every lane folds its
                    // own leg deltas in, so the bar reads one monotonic position.
                    Some(engine.progress_agg),
                    // This unit's progress: the watchdog judges its verified
                    // bytes, and a steal splits past its frontier.
                    Some(&unit.progress),
                    // Consumption pacing (#1848): with a `WindowPacer`, gate this
                    // lane against the shared consumer cursor so it never runs more
                    // than one read-ahead window ahead of what the consumer read.
                    // `None` keeps the eager, unbounded fan-out.
                    lane_wait.as_ref().map(|w| w as &dyn PacingWait),
                    engine.pacing.map(|p| p.downstream),
                    // The aggregate spend the deposit gate subtracts, which
                    // this lane must not treat as its own.
                    Some(engine.pool),
                    // The end a peer's steal lowers to its split.
                    Some(&unit.stop_at),
                );
                tokio::select! {
                    biased;
                    res = fill => match res {
                        Ok(()) => UnitOutcome::Completed,
                        // The loop classifies the fault once the lane ends.
                        Err(e) => UnitOutcome::Faulted(Some(e)),
                    },
                    // Parked on the consumer with an earlier range waiting: give
                    // this range back (it re-queues like a cancel) and take that
                    // one. Only under consumption pacing.
                    yielded = yield_to_front(
                        work,
                        i,
                        &my_coverage,
                        total_bytes,
                        &lane_parked,
                        &lane_parked_wake,
                        progress_wake,
                    ), if engine.pacing.is_some() => {
                        yielded?;
                        UnitOutcome::Cancelled
                    }
                    // The source was too slow and then silent: its leg did not
                    // stop at the lowered end in time.
                    stalled = unit.relief_expired() => {
                        UnitOutcome::Faulted(Some(anyhow::Error::new(stalled)))
                    }
                    never = sample_pace(work, i) => match never {},
                    // A watchdog trip carries no error by construction: the
                    // source simply stopped making verified progress. A store
                    // error while it checks is ours (#2213).
                    err = watchdog(store, g_start, g_len, engine.watchdog, verified) => {
                        UnitOutcome::Faulted(err)
                    }
                    // Never ends: on a swap it lowers the unit's end, and the
                    // leg stops at its next voucher boundary.
                    () = credential.retire_on_swap(&lane, &unit, g_start) => {
                        UnitOutcome::Cancelled
                    }
                }
            };
            let gap_landed = verified.load(Ordering::Relaxed).saturating_sub(before);
            if gap_landed > 0 {
                delivered = delivered.saturating_add(gap_landed);
                if uncovered {
                    pulled_through = Some(Instant::now());
                } else {
                    covered_served
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .push((g_start, gap_landed));
                }
                // A source that gave way for its speed rests: these bytes do
                // not make it usable again.
                if !unit.relief.initialized() {
                    health.record_progress(provider);
                }
            }
            match outcome {
                UnitOutcome::Completed => {}
                other => {
                    terminal = Some(other);
                    break;
                }
            }
        }

        // The unit's verified bytes across its gaps, a byte delivered again
        // counted each time.
        let landed = unit.progress.verified.load(Ordering::Relaxed);
        // The work lock orders this with a handover, which lowers the unit's
        // end and then names the reason under it.
        work.lock().await.end_unit(i);
        let relief = unit.relief.get().filter(|_| !credential.retired(&lane));
        let terminal = ended_too_slow(terminal, relief.copied());
        match terminal {
            // Every gap filled, up to a peer's split if one stole the tail:
            // free the lane and pick again.
            None | Some(UnitOutcome::Completed) => {
                let split = unit.stop_at.load(Ordering::Acquire);
                let end = r_start.saturating_add(r_len);
                // The extent ends at the verified prefix, not at `stop_at`: a
                // steal that finds the victim past its split keeps the victim's
                // end where the victim reached, and a declined one lets it
                // reach `end`.
                let reached = unit.progress.frontier.load(Ordering::Acquire).min(end);
                // A retired lane lowers its own end, with no steal.
                let is_retired = credential.retired(&lane);
                if split < end && reached < end && !is_retired {
                    tracing::debug!(
                        %provider,
                        start = r_start,
                        split,
                        reached,
                        "a lane stopped its stream at a steal split"
                    );
                }
                // Info, so who served each completed range shows without debug
                // logs (#2332). A range that verified no byte served nothing,
                // so it logs nothing.
                if landed > 0 {
                    tracing::info!(
                        %provider,
                        hash = %blake3::Hash::from_bytes(hash).to_hex(),
                        offset = r_start,
                        len = reached.saturating_sub(r_start),
                        landed,
                        "a lane completed its range"
                    );
                }
                // A retired lane keeps its range for the loop top, which
                // re-queues what it did not receive.
                if !is_retired {
                    let mut w = work.lock().await;
                    w.set_broke(i, false);
                    w.clear(i)?;
                }
            }
            // Cancelled: re-queue the missing bytes and stay live. The payer
            // paid ahead only within its window, so the credit its leg left on
            // the lane serves the next leg that opens.
            Some(UnitOutcome::Cancelled) => {
                if let Some(Requeued { held, bytes, .. }) = requeue_missing(store, work, i).await? {
                    tracing::debug!(
                        %provider,
                        held_start = held.0,
                        held_len = held.1,
                        requeued_bytes = bytes,
                        "cancelled leg re-queued the missing bytes of its trimmed range"
                    );
                }
            }
            // A node refused the funding of a credential a swap has replaced.
            // That says nothing about the new one, so the node is not charged:
            // the loop top retires the worker.
            Some(UnitOutcome::Faulted(Some(err)))
                if credential.retired(&lane)
                    && crate::fault::classify(&err) == Fault::Unaffordable =>
            {
                tracing::debug!(
                    %provider,
                    error = %decdn_common::redact::sanitize_err_chain(&err),
                    "a node refused a credential that a swap has replaced"
                );
            }
            // Stalled/faulted: re-queue the missing bytes, as for a cancel, and
            // end the worker.
            Some(UnitOutcome::Faulted(err)) => {
                let faulted_at = Instant::now();
                // The range the lane held when it faulted: a peer's steal can
                // have trimmed the picked range, and the stolen tail is the
                // stealer's. A worker that held nothing re-queued nothing, and
                // reports its pick and what the store still misses of it.
                let ((offset, len), requeued, still_missing) =
                    match requeue_missing(store, work, i).await? {
                        Some(Requeued { held, missing, .. }) => (held, missing, missing),
                        None => (
                            (r_start, r_len),
                            0,
                            missing_bytes(store, r_start, r_len).await?,
                        ),
                    };
                // What the lane made present in that range, each byte once.
                let distinct = landed_within(&missing_gaps, offset, len, still_missing);
                {
                    let mut w = work.lock().await;
                    if extra {
                        w.end_extra(i);
                    } else {
                        w.park(i);
                    }
                }
                wake();
                let range = crate::source_set::LaneRange {
                    offset,
                    len,
                    picked_offset: r_start,
                    picked_len: r_len,
                    landed: distinct,
                    verified: landed,
                    requeued,
                    // The loop knows the proven size; it sets this.
                    past_end: false,
                    uncovered,
                };
                return Ok(WorkerEnd {
                    provider,
                    end: LaneEnd::Faulted {
                        err,
                        range,
                        piece_at,
                        at: faulted_at,
                    },
                    delivered,
                    started,
                    pulled_through,
                    covered_served: take_served(),
                    extra,
                });
            }
        }
        // An extra worker takes one piece, then gives its stream back. A
        // retired one first re-queues what it did not receive (loop top).
        if extra && !credential.retired(&lane) {
            work.lock().await.end_extra(i);
            wake();
            return Ok(WorkerEnd {
                provider,
                end: LaneEnd::Idle,
                delivered,
                started,
                pulled_through,
                covered_served: take_served(),
                extra,
            });
        }
        wake();
    }
}

/// The credential one worker pays under: the slot, and the generation it held
/// when the worker started.
///
/// A worker retires on any later swap, one to the same key included. It judges
/// a swap by its own generation, not by the capability in the lane's context:
/// the lane's streams, and a sibling entry's, share that context, so a worker
/// that has started under the new credential renews it for all of them. A worker
/// whose verdict could turn back that way would clear a range it has not
/// finished.
#[derive(Clone, Copy)]
struct WorkerCredential<'a> {
    slot: Option<&'a CredentialSlot>,
    generation: u64,
}

impl<'a> WorkerCredential<'a> {
    /// Start a worker of `lane` under `slot`'s current credential. A lane on
    /// the credential's key presents its capability from here on.
    fn start<S>(slot: Option<&'a CredentialSlot>, lane: &StreamCandidate<S>) -> Self {
        // The generation first: a swap between the two retires the worker.
        let generation = slot.map_or(0, CredentialSlot::generation);
        if let Some(slot) = slot {
            slot.renew(&lane.ctx);
        }
        Self { slot, generation }
    }

    /// Whether the slot has taken a swap since the worker started, or already
    /// held another key or pool than `lane`'s then. Once `true`, it stays `true`.
    fn retired<S>(self, lane: &StreamCandidate<S>) -> bool {
        self.slot
            .is_some_and(|slot| slot.generation() != self.generation || slot.is_stale(&lane.ctx))
    }

    /// Retire `unit` at its next voucher boundary once the worker is
    /// [`Self::retired`]: lower its end to the chunk group its frontier reaches, at or
    /// past `start`. The leg in flight pays ahead no further than that end,
    /// apart from up to two chunk groups past the bytes it received, and
    /// stops there on its open stream ([`crate::BlobSource::stop_at`],
    /// [`crate::BlobSource::stop`]).
    /// Never completes.
    async fn retire_on_swap<S>(self, lane: &StreamCandidate<S>, unit: &Unit, start: u64) {
        if let Some(slot) = self.slot {
            if !self.retired(lane) {
                slot.swapped_since(self.generation).await;
            }
            // `SeqCst`, as a steal orders its end against the frontier.
            let frontier = unit.progress.frontier.load(Ordering::SeqCst).max(start);
            let group = decdn_bao_range::CHUNK_GROUP_BYTES;
            let end = frontier.div_ceil(group).saturating_mul(group);
            unit.stop_at.fetch_min(end, Ordering::SeqCst);
        }
        std::future::pending::<()>().await;
    }
}

/// One worker's future: [`run_worker`], holding `hold`, what its stream
/// holds ([`Hold`]): a lane's own worker releases the lane's lease as it
/// ends, and every grant a [`LaneWiden`] made for it is given back.
async fn worker<St, S, Pc>(
    engine: &Engine<'_, St, Pc>,
    i: usize,
    lane: Arc<StreamCandidate<S>>,
    provider: Address,
    health: &PeerHealth,
    hold: Hold<S>,
) -> anyhow::Result<WorkerEnd>
where
    St: IngestStore,
    S: BlobSource,
    Pc: Pacer,
{
    let mut hold = hold;
    run_worker(engine, i, lane, provider, health, &mut hold).await
}

/// Log, where it happens, that an extra worker's stream faulted on `range`
/// while the lane's own worker runs, or while the node is already charged
/// for this outage. Such a fault is most often a refusal of the additional
/// stream, which is routine, so the line is at debug when nothing landed.
/// Otherwise it is at warn when [`Fault::warns`] holds and at info for a
/// deposit wait or a chain-side retry. Such a fault does not cool the node.
fn log_extra_fault(
    provider: Address,
    hash: [u8; 32],
    range: crate::source_set::LaneRange,
    err: &anyhow::Error,
) {
    let hash = blake3::Hash::from_bytes(hash).to_hex();
    let crate::source_set::LaneRange {
        offset,
        len,
        picked_offset,
        picked_len,
        landed,
        verified,
        requeued,
        past_end: _,
        uncovered,
    } = range;
    let error = decdn_common::redact::sanitize_err_chain(err);
    if verified > 0 {
        let fault = crate::fault::classify(err);
        crate::fault::warn_or_info!(
            fault.warns(),
            %provider,
            %hash,
            offset,
            len,
            landed,
            requeued,
            picked_offset,
            picked_len,
            uncovered,
            ?fault,
            %error,
            "an extra stream of a lane faulted; its remainder goes back to the queue"
        );
    } else {
        tracing::debug!(
            %provider,
            %hash,
            offset,
            len,
            requeued,
            picked_offset,
            picked_len,
            uncovered,
            %error,
            "an extra stream of a lane faulted before any verified byte; its range goes back \
             to the queue"
        );
    }
}

/// The consumption-pacing seam for a bounded, consumer-driven fetch (#1848): the
/// downstream read cursor every lane's [`WindowPacer`] gates against, and the
/// wait hook a lane parks on when its read-ahead window is full.
///
/// `None` (every non-streaming caller) is the eager, unbounded fetch: the pacer
/// caps only on budget, and a lane never parks on the consumer. `Some` (the
/// `Streamer`) bounds each lane to one read-ahead window ahead of the consumer's
/// cursor: a lane whose own delivered frontier runs a window past `downstream`
/// waits until the consumer reads more. Pass a [`WindowPacer`] as the fetch's
/// `pacer` to make the bound bite; a [`BudgetPacer`] ignores `downstream`, so the
/// seam is inert without one.
///
/// [`WindowPacer`]: crate::pacer::WindowPacer
/// [`BudgetPacer`]: crate::pacer::BudgetPacer
pub struct ConsumptionPacing<'a> {
    /// The downstream frontier (for the `Streamer`, the consumer's read cursor
    /// as `served_paid`) each lane's `WindowPacer` measures its outstanding
    /// bytes against.
    pub downstream: &'a (dyn Fn() -> DownstreamFrontier + Send + Sync),
    /// The wait hook a lane parks on when its read-ahead window is full, resolved
    /// once the consumer's cursor advances.
    pub pacing_wait: &'a dyn PacingWait,
}

impl std::fmt::Debug for ConsumptionPacing<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConsumptionPacing").finish_non_exhaustive()
    }
}

/// The byte ranges one [`acquire`] fills, fitted to the blob's proven size
/// (ADR 039 § Dynamic segmentation and tail-stealing).
struct Want {
    /// The `(offset, len)` ranges to fill, each clipped to the proven size.
    ranges: Vec<(u64, u64)>,
}

impl Want {
    /// `ranges` fitted to a proven size of `bound`. Only a zero-length range
    /// is a tail that runs to `bound` (#2865): a range with a length keeps
    /// its requested end, clipped to `bound`. A range that starts at or past
    /// `bound` is dropped.
    fn new(ranges: &[(u64, u64)], bound: u64) -> Self {
        let ranges = ranges
            .iter()
            .filter(|&&(start, _)| start < bound)
            .map(|&(start, len)| {
                let room = bound - start;
                (start, if len == 0 { room } else { len.min(room) })
            })
            .collect();
        Self { ranges }
    }
}

/// Releases every started lane's [`LaneLease`] when [`acquire`] returns or is
/// dropped: the lease of a lane without a [`LaneWiden`], and any lease a
/// lane's own worker did not release ([`ReleaseLease`]).
struct ReleaseLeases<S>(Vec<Arc<StreamCandidate<S>>>);

impl<S> Drop for ReleaseLeases<S> {
    fn drop(&mut self) {
        for lane in &self.0 {
            lane.lease.release();
        }
    }
}

/// Every started lane's `(ctx, ledger)`: the pool-wide view of an acquire
/// with no run registry.
type PoolLanes = Vec<(Arc<Mutex<PoolContext>>, Arc<PoolLedger>)>;

/// Each lane slot's provider and lane, keyed by the lane's slot in [`Work`].
type LaneAt<S> = HashMap<usize, (Address, Arc<StreamCandidate<S>>)>;

/// Add a lane that starts for the first time to the pool view. A lane that
/// joins late adopts a top-up credited before it did, so it never gates on a
/// stale deposit.
fn join_pool<S>(lane: &StreamCandidate<S>, deposit: U256, pool_lanes: &Mutex<PoolLanes>) {
    if let Ok(mut ctx) = lane.ctx.lock()
        && ctx.deposit < deposit
    {
        ctx.deposit = deposit;
    }
    pool_lanes
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push((Arc::clone(&lane.ctx), Arc::clone(&lane.ledger)));
}

/// The holders to start now, nearest first, beside the `busy` ones and without
/// the `held` ones: usable at `now` and `deposit`, and with work still to do
/// that each may take ([`has_work`]).
///
/// At most `lane_cap` lanes of nodes run, beside those of origins. An origin
/// ([`SourceRole::Origin`]) starts only while no node can take the work
/// ([`SourceSet::nodes_in_play`]) and, with nothing busy, no standby can start
/// ([`standby_to_start`]). Its lane keeps no ordinary node from starting,
/// unless `one_stream` allows one lane in all.
#[allow(clippy::too_many_arguments)]
fn lanes_to_start<P: SourceProvider>(
    sources: &SourceSet<'_, P>,
    work: &Work,
    total_bytes: u64,
    now: Instant,
    deposit: U256,
    busy: &HashSet<Address>,
    held: &HashSet<Address>,
    lane_cap: usize,
    one_stream: bool,
) -> Vec<Holder> {
    let mut out = Vec::new();
    let mut active = busy.clone();
    let mut busy: HashSet<Address> = busy.union(held).copied().collect();
    while let Some(holder) = sources.next_to_start(now, deposit, &busy) {
        let lanes = if (holder.role == SourceRole::Origin) || one_stream {
            active.len()
        } else {
            active
                .iter()
                .filter(|&&p| !sources.is_last_resort(p))
                .count()
        };
        let node_first = || {
            sources.nodes_in_play(now, deposit, &active)
                || (active.is_empty()
                    && standby_to_start(sources, work, total_bytes, now, deposit, held).is_some())
        };
        // Nodes come before origins, so nothing after this one fits either.
        if lanes >= lane_cap || ((holder.role == SourceRole::Origin) && node_first()) {
            break;
        }
        busy.insert(holder.provider);
        if has_work(sources, work, &holder, total_bytes) {
            active.insert(holder.provider);
            out.push(holder);
        }
    }
    out
}

/// The standby to start now ([`SourceSet::next_standby`]), in a pass in which
/// no source runs, builds or starts. A source `held` off neither starts nor
/// comes first.
fn standby_to_start<P: SourceProvider>(
    sources: &SourceSet<'_, P>,
    work: &Work,
    total_bytes: u64,
    now: Instant,
    deposit: U256,
    held: &HashSet<Address>,
) -> Option<Holder> {
    sources.next_standby(now, deposit, held, held, |holder| {
        has_work(sources, work, holder, total_bytes)
    })
}

/// Log that `provider`, which gave its work away below the speed target, may
/// take it again.
fn log_takes_back(hash: [u8; 32], provider: &Address) {
    tracing::info!(
        %provider,
        hash = %blake3::Hash::from_bytes(hash).to_hex(),
        "a source that gave its work away may take it again"
    );
}

/// Whether another source takes over from `slow` once its lane stops: one that
/// waits ([`Work::has_waiting_taker`]), or one that the loop starts then, by
/// the order of [`lanes_to_start`]. `busy` names the sources that run or build,
/// the slow one included, and `held` the ones that rest then. A source known
/// to be no faster is no gain, and one whose last start failed
/// ([`SourceSet::retries_start`]) may fail again. One that is barred from
/// pull-through and covers no part of one of the ranges cannot take it.
///
/// A standby or an origin is the last choice, so it takes over only from a
/// source that ran alone for a whole window ([`SoleRunner::long_alone`]): the
/// sources that just left it may return in seconds. An ordinary node that the
/// lane cap or a small remainder keeps out needs no such wait, as a lane that
/// waits needs none: the fetch uses it beside the others anyway.
fn has_taker<P: SourceProvider>(
    sources: &SourceSet<'_, P>,
    work: &Work,
    slow: &SoleRunner,
    (busy, held): (&HashSet<Address>, &HashSet<Address>),
    (now, deposit, total_bytes): (Instant, U256, u64),
) -> bool {
    if work.has_waiting_taker(slow, total_bytes) {
        return true;
    }
    let may_take = |holder: &Holder| {
        let coverage = holder_coverage(holder, total_bytes);
        !sources.no_pull_through(holder.provider)
            || slow.left.iter().all(|(_, left)| {
                !covered_part(&coverage, left.chunk_ranges(), total_bytes).is_empty()
            })
    };
    let gains = |holder: &Holder| {
        let known = work.known_rate(holder.provider);
        known.is_none_or(|rate| rate > slow.rate) && !sources.retries_start(holder.provider)
    };
    let free = |role: SourceRole| {
        sources
            .startable(now, deposit, busy)
            .filter(move |h| h.role == role && !held.contains(&h.provider) && may_take(h))
    };
    if free(SourceRole::Node).next().is_some() {
        return free(SourceRole::Node).any(gains);
    }
    // A standby or an origin starts only beside no other source.
    if !slow.long_alone || busy.iter().any(|provider| !held.contains(provider)) {
        return false;
    }
    match sources.next_standby(now, deposit, held, held, may_take) {
        Some(standby) => may_take(&standby) && gains(&standby),
        None => {
            !sources.nodes_in_play(now, deposit, &HashSet::new())
                && free(SourceRole::Origin).any(gains)
        }
    }
}

/// Whether work is left that `holder` may take. A holder barred from
/// pull-through ([`SourceSet::no_pull_through`]) may take only what it covers.
fn has_work<P: SourceProvider>(
    sources: &SourceSet<'_, P>,
    work: &Work,
    holder: &Holder,
    total_bytes: u64,
) -> bool {
    work.has_work_for(
        work.slot_of(holder.provider),
        &holder_coverage(holder, total_bytes),
        total_bytes,
        !sources.no_pull_through(holder.provider),
    )
}

/// `holder`'s coverage, or every block for a holder of the whole blob of
/// `total_bytes`.
fn holder_coverage(holder: &Holder, total_bytes: u64) -> Coverage {
    holder
        .coverage
        .clone()
        .unwrap_or_else(|| Coverage::full(num_blocks(total_bytes)))
}

/// Whether no work left lies inside the coverage of a holder barred from
/// pull-through ([`SourceSet::no_pull_through`]): each such holder can serve
/// none of it, so the item ends once the other sources can serve none of it
/// either ([`SourceSet::exhausted`]). A holder that left the fetch
/// ([`SourceSet::left_fetch`]) covers nothing: the work in its coverage is
/// work no source left in the fetch covers.
fn only_uncovered_left<P: SourceProvider>(
    sources: &SourceSet<'_, P>,
    work: &Work,
    total_bytes: u64,
) -> bool {
    sources
        .holders()
        .iter()
        .filter(|h| sources.no_pull_through(h.provider) && !sources.left_fetch(h.provider))
        .all(|h| !work.has_work_for(None, &holder_coverage(h, total_bytes), total_bytes, false))
}

/// Whether every byte of `ranges` is present. With no lane running nothing is
/// in flight, so an empty queue while bytes are missing is refilled from the
/// store.
///
/// # Errors
///
/// A store read or alignment error.
async fn all_present<St>(
    store: &St,
    ranges: &[(u64, u64)],
    work: &AsyncMutex<Work>,
) -> anyhow::Result<bool>
where
    St: IngestStore,
{
    let total_bytes = store.total_bytes();
    let gaps = contiguous_byte_ranges(&missing_chunks(store, ranges).await?, total_bytes);
    if gaps.is_empty() {
        return Ok(true);
    }
    let mut w = work.lock().await;
    if w.pending.is_empty() && !w.busy() {
        for (start, len) in gaps {
            w.pending.push_back(align_range(start, len, total_bytes)?);
        }
    }
    Ok(false)
}

/// A lane build in flight: the provider it builds for, and the result.
pub(crate) type Connecting<'p, S> = std::pin::Pin<
    Box<dyn Future<Output = (Address, anyhow::Result<StreamCandidate<S>>)> + Send + 'p>,
>;

/// Build `holder`'s lane through `provider` for the fetch that `ended`
/// marks the end of ([`SourceProvider::connect`]).
pub(crate) fn connect_future<'p, P: SourceProvider>(
    provider: &'p P,
    holder: Holder,
    ended: &CancellationToken,
) -> Connecting<'p, P::Source> {
    let ended = ended.clone();
    Box::pin(async move {
        let built = provider.connect(&holder, &ended).await;
        (holder.provider, built)
    })
}

/// Await the boxed future in `slot` in place, without taking it, so a
/// cancelled `select!` branch leaves it to be polled again. An empty slot
/// never resolves.
async fn poll_opt<T>(slot: &mut Option<SourceFuture<'_, T>>) -> anyhow::Result<T> {
    match slot.as_mut() {
        Some(fut) => fut.await,
        None => std::future::pending().await,
    }
}

/// The next item of `slot`'s stream, or wait forever without one.
pub(crate) async fn next_opt<T>(slot: &mut Option<SourceStream<'_, T>>) -> Option<T> {
    use futures_util::StreamExt as _;
    match slot.as_mut() {
        Some(stream) => stream.next().await,
        None => std::future::pending().await,
    }
}

/// Sleep until `wake`, or forever without one.
pub(crate) async fn sleep_until_opt(wake: Option<Instant>) {
    match wake {
        Some(at) => tokio::time::sleep_until(at).await,
        None => std::future::pending().await,
    }
}

/// When [`acquire`] asks its busy lanes for an extra stream (#2231, #2230),
/// and what it last found.
struct Growth {
    /// A worker end or a lane build asks for a growth pass.
    wanted: bool,
    /// When to run a pass with no other trigger.
    retry_at: Option<Instant>,
    /// Each lane slot's wait after its node refused its extra streams.
    extra_backoff: HashMap<usize, crate::source_set::Backoff>,
    /// The queued ranges the last pass left without a taker, as
    /// `(start, len)`.
    waiting: Vec<(u64, u64)>,
    /// When `waiting` last changed.
    waiting_since: Instant,
    /// When `waiting` was last logged at info, or `None` before the first
    /// such line.
    logged_at: Option<Instant>,
}

/// What one growth pass left waiting.
struct GrowthPass {
    /// Each queued range without a taker, as `(start, len)`.
    waiting: Vec<(u64, u64)>,
    /// How many of them had candidate lanes that all refused a stream in
    /// this pass.
    refused: usize,
    /// How many of them had no candidate lane at all.
    no_candidate: usize,
    /// Whether a running lane has a [`LaneWiden`]. A range with no lane to
    /// ask now can find one once such a lane's own worker holds a range, and
    /// that pick wakes no pass.
    growable: bool,
}

impl Growth {
    fn new(now: Instant) -> Self {
        Self {
            wanted: false,
            retry_at: None,
            extra_backoff: HashMap::new(),
            waiting: Vec::new(),
            waiting_since: now,
            logged_at: None,
        }
    }

    /// Whether a pass runs now: a trigger asked for one, or the retry is due.
    fn due(&mut self, now: Instant) -> bool {
        std::mem::take(&mut self.wanted) || self.retry_at.is_some_and(|at| now >= at)
    }

    /// Whether lane `lane` may be asked for an extra stream at `now`: its
    /// node refused no extra stream, or the wait after the refusals ended.
    fn may_ask(&self, lane: usize, now: Instant) -> bool {
        self.extra_backoff
            .get(&lane)
            .is_none_or(|backoff| now >= backoff.next_at)
    }

    /// Run a pass no later than `at`.
    fn retry_by(&mut self, at: Instant) {
        self.retry_at = Some(self.retry_at.map_or(at, |retry| retry.min(at)));
    }

    /// A node refused lane `lane`'s extra stream at `now`: the lane waits
    /// before it is asked again, and a pass runs when the wait ends. Returns
    /// the refusals in a row.
    fn extra_refused(&mut self, lane: usize, now: Instant) -> u32 {
        let backoff = self
            .extra_backoff
            .get(&lane)
            .copied()
            .unwrap_or(crate::source_set::Backoff::new(now))
            .fail(now, GROWTH_RETRY, EXTRA_RETRY_CAP);
        self.extra_backoff.insert(lane, backoff);
        self.retry_by(backoff.next_at);
        backoff.attempts
    }

    /// An extra stream of lane `lane` verified a byte: its node serves extra
    /// streams, so the lane may be asked again at once.
    fn extra_served(&mut self, lane: usize) {
        self.extra_backoff.remove(&lane);
    }

    /// Record what the pass at `now` left waiting, and when to run the next
    /// pass with no other trigger: after [`GROWTH_RETRY`] when a `grow`
    /// granted nothing or a range had no lane to ask while a running lane has
    /// a [`LaneWiden`], and when a lane's wait after a refused extra stream
    /// ends. Log the waiting ranges at info on the first wait and then at most
    /// every [`WAITING_RELOG`] while ranges wait, and at debug when they
    /// change between those lines.
    fn passed(&mut self, now: Instant, hash: [u8; 32], pass: GrowthPass) {
        self.retry_at = None;
        if pass.waiting.is_empty() {
            self.waiting.clear();
            return;
        }
        if pass.refused > 0 || (pass.no_candidate > 0 && pass.growable) {
            self.retry_by(now + GROWTH_RETRY);
        }
        if let Some(ends) = self
            .extra_backoff
            .values()
            .map(|backoff| backoff.next_at)
            .filter(|at| *at > now)
            .min()
        {
            self.retry_by(ends);
        }
        let changed = pass.waiting != self.waiting;
        if changed {
            self.waiting = pass.waiting;
            self.waiting_since = now;
        }
        let ranges = byte_runs(self.waiting.iter().copied());
        let waited_secs = now.saturating_duration_since(self.waiting_since).as_secs();
        if self
            .logged_at
            .is_none_or(|at| now.saturating_duration_since(at) >= WAITING_RELOG)
        {
            self.logged_at = Some(now);
            tracing::info!(
                hash = %blake3::Hash::from_bytes(hash).to_hex(),
                %ranges,
                refused = pass.refused,
                no_candidate = pass.no_candidate,
                waited_secs,
                "a queued range waits for a stream: no idle lane takes it, and no busy lane \
                 could take one more stream for it"
            );
        } else if changed {
            tracing::debug!(
                hash = %blake3::Hash::from_bytes(hash).to_hex(),
                %ranges,
                refused = pass.refused,
                no_candidate = pass.no_candidate,
                waited_secs,
                "a queued range waits for a stream: no idle lane takes it, and no busy lane \
                 could take one more stream for it"
            );
        }
    }
}

/// The pool deposit as the loop sees it: the larger of the deposit watch and
/// every started lane's context. A bundle entry's lanes share their contexts
/// with sibling entries through the run's `LaneLedgers`, so a top-up a
/// sibling credits reaches this loop through them.
fn pool_deposit<S>(
    watch: &tokio::sync::watch::Receiver<U256>,
    lanes: &[Arc<StreamCandidate<S>>],
) -> U256 {
    lanes
        .iter()
        .filter_map(|lane| lane.ctx.lock().ok().map(|ctx| ctx.deposit))
        .fold(*watch.borrow(), U256::max)
}

/// Raise the pool's deposit to `lane`'s, which a lane that just built reads
/// from its row: the first lane names the deposit, and a later one carries any
/// refill its build made. `raise` lifts the watch and every lane context the
/// acquire shares (the run registry's, or its own started lanes'), so a lane
/// built before the refill stops gating on the old deposit.
fn raise_to_lane<S>(raise: &dyn Fn(U256), lane: &StreamCandidate<S>) {
    let seen = lane
        .ctx
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .deposit;
    raise(seen);
}

/// Wait until `slot` takes a swap past `generation`; never, without a slot.
async fn swap_after(slot: Option<&CredentialSlot>, generation: u64) {
    match slot {
        Some(slot) => slot.swapped_since(generation).await,
        None => std::future::pending().await,
    }
}

/// Everything signed under `slot`'s current key: what earlier fetches signed,
/// from the application's local lane records ([`CredentialSlot::record_spend`]),
/// plus what this fetch's lanes signed past their recorded priors, from the
/// run registry's lanes when there is one and from `lanes` otherwise.
pub(crate) fn key_spend<S>(
    slot: &CredentialSlot,
    lanes: &[Arc<StreamCandidate<S>>],
    ledgers: Option<&LaneLedgers>,
) -> U256 {
    let signer = slot.current().signer.address();
    let this_fetch = match ledgers {
        Some(reg) => reg.signed_by(signer),
        None => lanes
            .iter()
            .filter(|lane| {
                lane.ctx
                    .lock()
                    .is_ok_and(|ctx| ctx.client_signer.address() == signer)
            })
            .map(|lane| crate::credential::signed_past_prior(&lane.ctx, &lane.ledger))
            .fold(U256::ZERO, U256::saturating_add),
    };
    slot.recorded_spend(signer).saturating_add(this_fetch)
}

/// The local view of `slot`'s current capability against the work left
/// ([`CredentialView`]): everything signed under its key ([`key_spend`]),
/// and the missing bytes of `ranges` at the highest quote, or the run's
/// `run`'s planned work when that is larger.
///
/// # Errors
///
/// A store query failure.
async fn credential_view<St, S>(
    slot: &CredentialSlot,
    store: &St,
    ranges: &[(u64, u64)],
    lanes: &[Arc<StreamCandidate<S>>],
    (ledgers, run): (Option<&LaneLedgers>, Option<&RunDemand>),
    quotes: &QuoteMax,
) -> anyhow::Result<CredentialView>
where
    St: IngestStore,
{
    let credential = slot.current();
    let spent_by_key = key_spend(slot, lanes, ledgers);
    let own = ranges_content_len(&missing_chunks(store, ranges).await?, store.total_bytes());
    // A bundle prices the work of the whole run, not of this entry alone.
    let remaining = run.map_or(own, |run| own.max(run.outstanding()));
    Ok(CredentialView::of(
        &credential,
        spent_by_key,
        remaining,
        quotes,
        unix_now(),
    ))
}

/// Clear an extra-worker count that no running worker accounts for.
///
/// Every extra worker is a future in `workers`, so the count is zero whenever
/// `workers` is empty. A count left over then means an end path skipped its
/// decrement, which would hold [`acquire`]'s completion check shut: the fetch
/// could never complete, and would end only in an error such as
/// [`crate::GaveUp`], or never. A debug build asserts on the mismatch first; a
/// release build logs it here and clears the count.
fn settle_lost_extras(extras_running: &mut usize, workers_empty: bool, hash: [u8; 32]) {
    if workers_empty && *extras_running != 0 {
        tracing::error!(
            hash = %blake3::Hash::from_bytes(hash).to_hex(),
            extras_running = *extras_running,
            "extra workers counted with no worker running; clearing the count"
        );
        *extras_running = 0;
    }
}

/// Fill `target.ranges` of one blob from `sources` (ADR 039 § Dynamic
/// segmentation and tail-stealing).
///
/// Lanes start nearest-first up to [`AcquireEnv::max_lanes`], each driving
/// `fill_gap` over one range at a time and stealing from the largest range in
/// flight when nothing is queued. A lane that faults re-queues its remainder
/// and ends; [`SourceSet::record_fault`] decides what the fault means for its
/// source, and the loop starts another lane from whatever is usable. When no
/// lane can run, the loop sleeps until a source cools down, a lane build or a
/// discovery may retry, or the deposit rises. It never runs out of lanes: it
/// waits, and [`AcquireEnv::stop`] decides how long.
///
/// The lane watchdog ([`LANE_WATCHDOG`]) is on for an eager fetch and off
/// under consumption pacing.
///
/// # The size is proven
///
/// `target.total_bytes` is the first size, `C0`: a size a node proved (a
/// discovery answer or a header). The loop records it as proven
/// ([`IngestStore::prove_size`]) before any leg opens, so a resumed record
/// with another size takes `C0`. Every paid leg's header carries the size its
/// proof proves, which for the same hash is `C0`.
///
/// The target completes once every byte of its ranges below the bound is
/// present. A fetch that opened no leg (its bytes came from a donor or an
/// earlier run) completes at the bound it has, and finalizing the blob checks
/// its whole BLAKE3 hash, which a wrong size fails.
///
/// # Per-source payment (ADR 039 § Payment)
///
/// Each lane pays with its OWN `(ctx, ledger)`: a voucher is scoped to one
/// on-chain provider and one `(signer, provider)` watermark. One shared pool
/// DEPOSIT backs every lane, and every lane draws through one shared view of it.
/// `ledgers` picks which view: `None` subtracts the committed amount of every
/// lane this acquire has started; `Some(reg)` subtracts `reg.total_committed()`,
/// the sum over every lane a bundle pull has registered. Either way the
/// funder's view of the whole pool ([`crate::Funder::pool_spent`]) wins when it
/// is larger. The gate is evaluated at each `fill_gap` leg boundary; the hard
/// backstop against a node redeeming past the deposit stays on-chain.
///
/// # Funding recovery (ADR 003 § Funding recovery)
///
/// A lane never adds funds. A source whose next voucher the deposit cannot
/// cover, or that refuses the pool `Unfunded`, is priced out at the current
/// deposit while other sources keep serving. Only when the candidate set is
/// exhausted with a source priced out does the loop run one step through
/// [`AcquireEnv::funder`], under [`AcquireEnv::recovery`]'s progress rule. A
/// step that raises the deposit credits it to every lane the view covers, and
/// the priced-out sources become usable again for one more pass. During the
/// settle window after a top-up, a source's funding refusal holds it briefly
/// instead of pricing it out again.
///
/// Finalization is the caller's job; the store's own database keeps the
/// verified bytes for a resume. A lane with a [`LaneWiden`] releases its [`LaneLease`] when its
/// own worker ends, and starts again only on a stream its `grow` grants.
/// Every started lane's lease is released at the latest when it returns or
/// is dropped. Before it returns, it stops every lane and awaits each lane
/// build still in flight, for at most 30 s: a build can be in the middle of an
/// on-chain top-up. A lane built there never starts, so the fetch ends for
/// its builds first: one that reaches its `openPool` or `topUp` after that
/// sends none, and one queued on the open or `topUp` lock ends at once
/// ([`SourceProvider::connect`]). One already inside a send (its nonce read,
/// its submit) or past it runs to its receipt. A build that ends there with a
/// `topUp` or `openPool` that may have escrowed USDC no record credits fails
/// the acquire. A caller that drops the acquire skips this drain, and a build
/// there drops mid top-up.
///
/// # Errors
///
/// - a fatal fault ([`crate::Fault::Fatal`]) a lane ended with, verbatim;
/// - a fatal lane build, wrapped in [`crate::LaneBuildFault`]: one that may
///   have escrowed USDC no record credits, which a retry would escrow again.
///   A build that ends so in the drain before the acquire returns, or beside
///   the fatal build that ends the fetch, overrides every other outcome: it
///   fails a completed fetch, and any error listed here survives on it only
///   as text;
/// - [`crate::GaveUp`] once the stop policy's limit passes without a verified
///   byte;
/// - a halt, once a sibling bundle entry ends the pull: the acquire returns
///   it after its drain, and the pull ends with the sibling's error instead;
/// - [`crate::NoAffordableSource`], [`crate::NoSourceHasBlob`] or
///   [`crate::PriceAboveLimit`] on a
///   unanimous verdict of the sources, the first once no recovery step can
///   raise the deposit;
/// - [`crate::PoolReplaced`] when the recovery step opened a new pool: the
///   caller runs the remaining work again against it;
/// - a store I/O failure or a segmentation alignment error.
pub async fn acquire<St, P, Pc, F>(
    target: AcquireTarget<'_, St>,
    sources: &mut SourceSet<'_, P>,
    env: &AcquireEnv<'_, Pc, F>,
) -> anyhow::Result<()>
where
    St: IngestStore,
    P: SourceProvider,
    Pc: Pacer,
    F: Funder,
{
    let watchdog = if env.pacing.is_none() {
        LANE_WATCHDOG
    } else {
        Duration::ZERO
    };
    acquire_with_watchdog(target, sources, env, watchdog).await
}

/// [`acquire`] with an explicit lane watchdog window; zero turns it off.
#[allow(clippy::too_many_lines, clippy::cognitive_complexity)]
// The loop's setup (the shared pool view, the progress base) and its one
// `select!` over workers, lane builds, discovery and timers. Each arm acts on
// the same loop state, so splitting them apart would scatter that state; the
// `select!` expansion is most of the complexity score.
async fn acquire_with_watchdog<'p, St, P, Pc, F>(
    target: AcquireTarget<'_, St>,
    sources: &mut SourceSet<'p, P>,
    env: &AcquireEnv<'_, Pc, F>,
    watchdog: Duration,
) -> anyhow::Result<()>
where
    St: IngestStore,
    P: SourceProvider,
    Pc: Pacer,
    F: Funder,
{
    let AcquireTarget {
        store,
        hash,
        total_bytes: c0,
        ranges,
    } = target;
    let health = Arc::clone(sources.health());
    let cap = env.max_blob_bytes;
    // `c0` is proven: the store records it, and a resumed record that names
    // another size gives way to it.
    store.prove_size(c0);
    let bound = store.total_bytes();
    sources.clip_coverage(num_blocks(bound));
    let want = Want::new(ranges, bound);
    let missing = missing_chunks(store, &want.ranges).await?;
    let mut pending = VecDeque::new();
    for (start, len) in contiguous_byte_ranges(&missing, bound) {
        pending.push_back(align_range(start, len, bound)?);
    }
    // Seeded with the bytes already present, so a resumed fetch's bar starts
    // where the last run left off; each lane folds in its own leg deltas.
    let base_present = ranges_content_len(&store.present_ranges().await?, bound);
    let needs = base_present.saturating_add(ranges_content_len(&missing, bound));
    // A proven size is verified, so ranges that need more than the cap under
    // it can never complete: end before any leg opens.
    if cap > 0 && store.proven().is_some() && needs > cap {
        return Err(anyhow::Error::new(crate::BlobTooLarge {
            reached: needs,
            ceiling: cap,
        }));
    }
    // Each leg's room is what the store's held bytes leave under the cap, and
    // a leg in flight on another stream is not yet held. Work that could pass
    // the cap therefore runs one stream at a time: one lane, no extra streams.
    let one_stream = cap > 0 && needs > cap;
    let work = AsyncMutex::new(Work::new(pending, hash, env.pacing.is_some()));
    let progress_wake = Notify::new();

    // The pool deposit every lane draws on, as the loop last saw it. Each built
    // lane raises it to the deposit its row read (the first names it, a later
    // one carries any refill its build made); a funding recovery step
    // publishes the new value.
    let (deposit_tx, mut deposit_rx) = tokio::sync::watch::channel(U256::ZERO);
    // The recovery steps that topped up or settled, as this loop last saw
    // them: a later one a sibling entry takes answers this loop's exhausted
    // set too.
    let mut top_ups_seen = env.recovery.top_ups();
    // Every started lane's `(ctx, ledger)`: the pool-wide view when there is no
    // run registry.
    let pool_lanes: Mutex<PoolLanes> = Mutex::new(Vec::new());
    // The pool's spend: what the loop's own lanes committed, or the funder's
    // view of the whole pool when that is larger (it also counts lanes the
    // loop does not drive).
    let funder = env.funder;
    let lanes = &pool_lanes;
    let own: Box<dyn Fn() -> U256 + Send + Sync + '_> = match env.ledgers {
        Some(reg) => Box::new(move || reg.total_committed()),
        None => Box::new(move || {
            lanes
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .iter()
                .map(|(_, ledger)| ledger.committed().amount)
                .fold(U256::ZERO, U256::saturating_add)
        }),
    };
    let spent = move || own().max(funder.pool_spent().unwrap_or(U256::ZERO));
    let credit: Box<dyn Fn(U256) -> anyhow::Result<()> + Send + Sync + '_> = match env.ledgers {
        Some(reg) => Box::new(|new_deposit| {
            reg.credit_all(new_deposit);
            deposit_tx.send_replace(new_deposit);
            Ok(())
        }),
        None => Box::new(|new_deposit| {
            for (ctx, _) in pool_lanes
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .iter()
            {
                ctx.lock()
                    .map_err(|_| anyhow::anyhow!("pool context lock poisoned"))?
                    .deposit = new_deposit;
            }
            deposit_tx.send_replace(new_deposit);
            Ok(())
        }),
    };
    // Lift the pool's deposit to at least a value a lane build read: never
    // lowers one a concurrent top-up credited above it.
    let raise = |seen: U256| {
        match env.ledgers {
            Some(reg) => reg.raise_all(seen),
            None => {
                for (ctx, _) in pool_lanes
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .iter()
                {
                    let mut ctx = ctx.lock().unwrap_or_else(PoisonError::into_inner);
                    ctx.deposit = ctx.deposit.max(seen);
                }
            }
        }
        deposit_tx.send_if_modified(|current| {
            let raised = seen > *current;
            if raised {
                *current = seen;
            }
            raised
        });
    };
    // The highest rate and voucher interval any lane was quoted: the price of
    // the work left, for a delegated fetch's running-low signal.
    // A run's fetches share the run's quotes.
    let local_quotes = QuoteMax::default();
    let quotes = env.run.map_or(&local_quotes, |run| &run.quotes);
    let pool = SharedPool {
        spent: &spent,
        quotes: Some(quotes),
    };
    // The credential generation the loop's lanes were built under, and
    // whether a node refused the capability itself since then.
    let mut generation_seen = env.credentials.map_or(0, CredentialSlot::generation);
    let mut capability_refused = false;

    let progress_agg = AtomicU64::new(base_present);
    // Surface the resume base on the bar before any lane opens a leg.
    if let Some(cb) = env.on_progress {
        cb(base_present, bound);
    }
    // The highest position reported so far: each rise is newly verified bytes
    // for the recovery gate's progress rule.
    let verified_seen = AtomicU64::new(base_present);
    // Every verified byte ticks the stop clock and the recovery gate, then
    // reaches the caller.
    let on_progress = |position: u64, total: u64| {
        let before = verified_seen.fetch_max(position, Ordering::AcqRel);
        if position > before {
            env.recovery.record_verified(position - before);
            if let Some(run) = env.run {
                run.speed.record(position - before);
            }
        }
        env.stop.clock.tick();
        if let Some(cb) = env.on_progress {
            cb(position, total);
        }
    };
    let engine = Engine {
        store,
        hash,
        pacer: env.pacer,
        work: &work,
        progress_wake: &progress_wake,
        progress_agg: &progress_agg,
        on_progress: &on_progress,
        pool: &pool,
        watchdog,
        pacing: env.pacing,
        credentials: env.credentials,
    };

    let max_lanes = env.max_lanes.max(1);
    let mut started = ReleaseLeases(Vec::new());
    let mut workers = FuturesUnordered::new();
    let mut connecting: FuturesUnordered<Connecting<'p, P::Source>> = FuturesUnordered::new();
    let mut connecting_set: HashSet<Address> = HashSet::new();
    let mut discovering: Option<SourceFuture<'p, Vec<Holder>>> = None;
    // Whether `discovering` is an origin round rather than a discovery.
    let mut asking_origins = false;
    // Holders the provider pushes after the start, and after each discovery:
    // the answers its round had not yet received. While the stream is open
    // the loop asks for no discovery, and the candidate set is not exhausted:
    // the pushed holders are the answer a discovery would wait for.
    let mut arrivals: Option<SourceStream<'p, Holder>> = sources.provider().arrivals();
    let mut running: HashSet<Address> = HashSet::new();
    let mut slots: HashMap<Address, usize> = HashMap::new();
    // Each lane slot's provider and lane, for a growth request (#2231).
    let mut lane_at: LaneAt<P::Source> = HashMap::new();
    // Extra workers still running, and when to ask busy lanes for one more
    // stream (#2230).
    let mut extras_running = 0usize;
    let mut growth = Growth::new(Instant::now());
    // Providers charged a fault since their last verified byte: a lane's
    // outage is charged once, however many of its workers fault in it.
    let mut charged: HashSet<Address> = HashSet::new();
    let mut ready: Vec<(Address, Arc<StreamCandidate<P::Source>>)> = Vec::new();
    // The sources that gave way below the speed target, each at most once, and
    // the ones of them that rest while another source has the work.
    let mut moved_once: HashSet<Address> = HashSet::new();
    let mut resting: HashSet<Address> = HashSet::new();
    let mut seeded = false;
    let mut acquire_wake = tokio::time::interval_at(
        Instant::now() + ACQUIRE_WAKE_INTERVAL,
        ACQUIRE_WAKE_INTERVAL,
    );
    // Fires as the fetch ends: a lane build that reaches its `openPool` or
    // `topUp` after it sends none.
    let ended = CancellationToken::new();
    // The possible untracked escrows of the builds that end beside the fatal
    // one that ends the fetch ([`fold_late_build`]).
    let mut batch_late: Option<anyhow::Error> = None;
    let result: anyhow::Result<()> = async {
        loop {
            // A lost extra-worker count: asserted in debug, settled in
            // release ([`settle_lost_extras`]).
            debug_assert!(
                !workers.is_empty() || extras_running == 0,
                "{extras_running} extra workers counted with no worker running"
            );
            settle_lost_extras(&mut extras_running, workers.is_empty(), hash);
            if running.is_empty()
                && ready.is_empty()
                && extras_running == 0
                && all_present(store, &want.ranges, &work).await?
            {
                // The bytes the store holds for the blob. A leg widens to whole
                // chunk groups, so a cap off the grid can be passed by up to
                // one group.
                let held = if cap > 0 {
                    ranges_content_len(&store.present_ranges().await?, bound)
                } else {
                    0
                };
                if cap > 0 && held > cap {
                    let too_large = crate::BlobTooLarge {
                        reached: held,
                        ceiling: cap,
                    };
                    return Err(anyhow::Error::new(too_large));
                }
                return Ok(());
            }
            // A sibling entry ended the pull: start nothing more. A build
            // that starts after the halt only lengthens the drain below.
            env.stop.ensure_running()?;
            let total_bytes = bound;
            let now = Instant::now();
            let deposit = pool_deposit(&deposit_rx, &started.0);

            // A swapped credential: every built lane on another key drops, so
            // each provider's next start builds a lane under the new one. A
            // lane on the same key stays, with its voucher totals, and its
            // next worker presents the new capability. The running workers
            // retire themselves at their next voucher boundary.
            // What the sources refused under the old credential says nothing
            // about the new one.
            if let Some(slot) = env.credentials
                && slot.generation() != generation_seen
            {
                generation_seen = slot.generation();
                sources.drop_lanes(|lane| slot.is_stale(&lane.ctx));
                ready.retain(|(_, lane)| !slot.is_stale(&lane.ctx));
                health.clear_unaffordable();
                capability_refused = false;
                let view = credential_view(
                    slot,
                    store,
                    &want.ranges,
                    &started.0,
                    (env.ledgers, env.run),
                    quotes,
                )
                    .await?;
                slot.report(view.event());
            }

            // Start lanes up to the cap, nearest first, for sources that cover work
            // still to do: cached lanes at once, the rest through `connect`. With
            // no source running or building and no ordinary node to start, one
            // standby starts, and an origin only when no standby can.
            let busy: HashSet<Address> = running
                .iter()
                .chain(&connecting_set)
                .copied()
                .chain(ready.iter().map(|(p, _)| *p))
                .collect();
            let lane_cap = if one_stream { 1 } else { max_lanes };
            let idle = busy.is_empty() && workers.is_empty();
            let starts = {
                let mut w = work.lock().await;
                // A fault, a delivery, a discovery or the end of a bar's time
                // may have set or lifted a source's bar from pull-through, or
                // dropped a block a source refused from its coverage, since
                // the last pass.
                sources.expire_pull_through_bars(now);
                for (&provider, &slot) in &slots {
                    w.set_no_uncovered(slot, sources.no_pull_through(provider));
                    w.set_last_resort(slot, sources.is_last_resort(provider));
                    w.set_held(slot, resting.contains(&provider));
                    if let Some(coverage) =
                        sources.holder(provider).and_then(|h| h.coverage.as_ref())
                    {
                        w.set_coverage(slot, coverage);
                    }
                }
                // The only source that runs stays below the target, and so does
                // the whole run: its work goes to another source that can take
                // it now. The source rests while another has the work. A source
                // that starts beside it, now or once its lane is built, takes a
                // share instead.
                let joined = |w: &Work, resting: &HashSet<Address>| {
                    lanes_to_start(
                        sources,
                        w,
                        total_bytes,
                        now,
                        deposit,
                        &busy,
                        resting,
                        lane_cap,
                        one_stream,
                    )
                };
                // A source that rests is let go once the only one that runs is
                // as slow beside it as a slow source is, and it starts now: it
                // then relieves it.
                if !resting.is_empty()
                    && let Some(slow) = w.sole_runner(total_bytes)
                {
                    let enough = slow.rate.saturating_mul(SLOW_SOURCE_FACTOR);
                    for other in resting.clone() {
                        let mut rests = resting.clone();
                        rests.remove(&other);
                        let starts = || joined(&w, &rests).iter().any(|h| h.provider == other);
                        if w.known_rate(other) >= Some(enough) && starts() {
                            log_takes_back(hash, &other);
                            resting = rests;
                        }
                    }
                    for (provider, &slot) in &slots {
                        w.set_held(slot, resting.contains(provider));
                    }
                }
                let starting = !connecting_set.is_empty() || !ready.is_empty();
                if let Some(target) = env.min_throughput_bps.map(NonZeroU64::get)
                    && env.run.is_none_or(|run| run.speed.sample() < target)
                    && let Some(slow) = w.sole_runner(total_bytes)
                    && slow.rate < target
                    && let Some(&(provider, _)) = lane_at.get(&slow.lane)
                    && !moved_once.contains(&provider)
                    && !starting
                    && joined(&w, &resting).is_empty()
                {
                    let rate = slow.rate;
                    // A source that gave way at a higher speed than this one
                    // has may take the work back.
                    let mut rests = resting.clone();
                    rests.retain(|&other| w.known_rate(other) <= Some(rate));
                    rests.insert(provider);
                    let at = (now, deposit, total_bytes);
                    if has_taker(sources, &w, &slow, (&busy, &rests), at) {
                        let why = SourceTooSlow::BelowTarget { rate, target };
                        let moved = w.give_way(slow, why, total_bytes)?;
                        tracing::info!(
                            %provider,
                            hash = %blake3::Hash::from_bytes(hash).to_hex(),
                            rate,
                            target,
                            moved,
                            "a source below the speed target gives its work to another source"
                        );
                        for other in resting.difference(&rests) {
                            log_takes_back(hash, other);
                        }
                        moved_once.insert(provider);
                        resting = rests;
                        for (provider, &slot) in &slots {
                            w.set_held(slot, resting.contains(provider));
                        }
                        growth.wanted = true;
                        progress_wake.notify_waiters();
                    }
                }
                let to_start = |resting: &HashSet<Address>| {
                    let mut starts = joined(&w, resting);
                    if idle && starts.is_empty() {
                        starts.extend(standby_to_start(
                            sources,
                            &w,
                            total_bytes,
                            now,
                            deposit,
                            resting,
                        ));
                        for standby in &starts {
                            sources.log_standby(standby);
                        }
                    }
                    starts
                };
                let mut starts = to_start(&resting);
                // No other source takes the work after all: a source that gave
                // way may take it again. While the last streams of a source
                // stop, a standby cannot start yet, so that is not known.
                if starts.is_empty()
                    && !resting.is_empty()
                    && resting.is_disjoint(&running)
                    && (idle || !running.is_empty())
                    && connecting_set.is_empty()
                    && ready.is_empty()
                    && w.stranded(total_bytes)
                {
                    for provider in resting.drain() {
                        log_takes_back(hash, &provider);
                    }
                    starts = to_start(&resting);
                    for &slot in slots.values() {
                        w.set_held(slot, false);
                    }
                    progress_wake.notify_waiters();
                }
                starts
            };
            // The holders this pass starts building, with their coverage: a
            // first plan beside a built lane plans their ranges too.
            let mut building: Vec<(Address, Option<Coverage>)> = Vec::new();
            let mut built_started = false;
            for holder in starts {
                if let Some(lane) = sources.cached_lane(holder.provider) {
                    ready.push((holder.provider, lane));
                } else if let Some(lane) = sources.take_built(holder.provider) {
                    // Started in this pass, before any build below is polled,
                    // so its lane takes the first leg its pull is primed for,
                    // narrowed to the range the plan gives it.
                    raise_to_lane(&raise, &lane);
                    ready.push((holder.provider, lane));
                    growth.wanted = true;
                    built_started = true;
                } else {
                    building.push((holder.provider, holder.coverage.clone()));
                    connecting_set.insert(holder.provider);
                    connecting.push(connect_future(sources.provider(), holder, &ended));
                }
            }

            // Start every ready lane. The first batch plans the work.
            if !ready.is_empty() {
                let batch = std::mem::take(&mut ready);
                let mut w = work.lock().await;
                if !seeded {
                    seeded = true;
                    // A built lane starts before the lanes this pass builds,
                    // so the plan reserves a range for each of those as well:
                    // the built lane's primed pull narrows to its own range,
                    // and the blob stripes across every holder from the start.
                    // A reserved lane stays parked until its build lands.
                    let reserved = if built_started {
                        std::mem::take(&mut building)
                    } else {
                        Vec::new()
                    };
                    let coverages: Vec<Option<Coverage>> = batch
                        .iter()
                        .map(|(_, lane)| lane.coverage.clone())
                        .chain(reserved.iter().map(|(_, coverage)| coverage.clone()))
                        .collect();
                    let missing = missing_chunks(store, &want.ranges).await?;
                    let planned = w.seed(&missing, total_bytes, &coverages)?;
                    let providers = batch
                        .iter()
                        .map(|(provider, _)| *provider)
                        .chain(reserved.iter().map(|(provider, _)| *provider));
                    for (at, (provider, slot)) in providers.zip(planned).enumerate() {
                        if at >= batch.len() {
                            w.park(slot);
                        }
                        slots.insert(provider, slot);
                    }
                    tracing::debug!(
                        hash = %blake3::Hash::from_bytes(hash).to_hex(),
                        total_bytes,
                        lanes = batch.len(),
                        min_throughput_bps = env.min_throughput_bps.map(NonZeroU64::get),
                        pending = %byte_runs(w.pending.iter().map(|s| (s.fetch_start(), s.fetch_len()))),
                        "planned the missing ranges across the first lanes"
                    );
                }
                for (provider, lane) in batch {
                    // A lane with a `LaneWiden` gave its lease back when its
                    // own worker ended, so it starts again only on a stream
                    // `grow` grants now. When `grow` grants none, its start
                    // waits `GROWTH_RETRY` and tries again (#2230). A lane that
                    // still holds its lease starts on it.
                    let restart = started.0.iter().any(|l| Arc::ptr_eq(l, &lane));
                    let grant = match lane.widen.as_ref() {
                        Some(widen) if restart && !lane.lease.is_held() => {
                            let at = Instant::now();
                            if !widen.grow(GrowFor::Restart) {
                                if sources.start_refused(provider, at + GROWTH_RETRY) {
                                    tracing::info!(
                                        %provider,
                                        hash = %blake3::Hash::from_bytes(hash).to_hex(),
                                        "a lane cannot start again: its provider has no free \
                                         stream; it tries again each second"
                                    );
                                }
                                continue;
                            }
                            sources.start_taken(provider);
                            Some(ReleaseGrant(Arc::clone(&lane)))
                        }
                        _ => None,
                    };
                    let slot = if let Some(&slot) = slots.get(&provider) {
                        w.revive(slot);
                        slot
                    } else {
                        let slot = w.add_lane(lane.coverage.clone(), total_bytes);
                        slots.insert(provider, slot);
                        slot
                    };
                    tracing::debug!(
                        hash = %blake3::Hash::from_bytes(hash).to_hex(),
                        %provider,
                        slot,
                        coverage = %lane.coverage.as_ref().map_or_else(
                            || "whole blob".to_owned(),
                            block_runs,
                        ),
                        "lane starts"
                    );
                    if !started.0.iter().any(|l| Arc::ptr_eq(l, &lane)) {
                        join_pool(&lane, deposit, &pool_lanes);
                        started.0.push(Arc::clone(&lane));
                    }
                    running.insert(provider);
                    w.set_provider(slot, provider);
                    w.set_last_resort(slot, sources.is_last_resort(provider));
                    lane_at.insert(slot, (provider, Arc::clone(&lane)));
                    let hold = Hold::Own {
                        lease: ReleaseLease(Arc::clone(&lane)),
                        grant,
                    };
                    workers.push(worker(&engine, slot, lane, provider, &health, hold));
                }
            }

            // A queued range no idle worker takes, such as a faulted lane's
            // remainder, goes to a busy lane on an extra stream, so it does
            // not wait for that lane's whole range (#2231, #2252). The lane covers
            // part of the range, or, when part of the range has no running
            // lane that covers it, is not barred from pull-through. Asked
            // after this pass started its lanes, so a lane that just started
            // counts as a taker. A lane whose node refused its extra stream
            // waits before it is asked again; a pass that a `grow` refused
            // runs again after `GROWTH_RETRY` (#2230). So does a pass that
            // found no lane to ask while a running lane has a `LaneWiden`: a
            // worker that takes its next range wakes no pass, and an own
            // worker drains a whole queue without ending (#2252).
            if !one_stream && growth.due(now) {
                let mut w = work.lock().await;
                let wanted = w.growth_wanted(total_bytes, |lane| {
                    growth.may_ask(lane, now)
                        && lane_at.get(&lane).is_some_and(|(_, l)| l.widen.is_some())
                });
                let mut refused_lanes: HashSet<usize> = HashSet::new();
                let mut pass = GrowthPass {
                    waiting: Vec::new(),
                    refused: 0,
                    no_candidate: 0,
                    growable: lane_at
                        .values()
                        .any(|(provider, l)| running.contains(provider) && l.widen.is_some()),
                };
                for (range, candidates) in wanted {
                    let had_candidates = !candidates.is_empty();
                    // Ask the candidate lanes in lane order until one grants a
                    // stream. `grow` never waits. A lane that grants may be
                    // asked again for the next range, so one pass fills every
                    // stream the lanes grant; a lane that refuses is not asked
                    // again in this pass.
                    let taker = candidates.into_iter().find_map(|lane| {
                        if refused_lanes.contains(&lane) {
                            return None;
                        }
                        let (provider, l) = lane_at.get(&lane)?;
                        let granted = l
                            .widen
                            .as_ref()
                            .is_some_and(|widen| widen.grow(GrowFor::Extra));
                        if !granted {
                            refused_lanes.insert(lane);
                        }
                        granted.then(|| (lane, *provider, Arc::clone(l)))
                    });
                    let Some((lane, provider, l)) = taker else {
                        pass.waiting.push((range.fetch_start(), range.fetch_len()));
                        if had_candidates {
                            pass.refused = pass.refused.saturating_add(1);
                        } else {
                            pass.no_candidate = pass.no_candidate.saturating_add(1);
                        }
                        continue;
                    };
                    // The grant is built before the future and moves into it,
                    // so it is given back however the worker ends.
                    let hold = Hold::Extra(ReleaseGrant(Arc::clone(&l)));
                    let slot = w.add_extra(lane);
                    workers.push(worker(&engine, slot, l, provider, &health, hold));
                    extras_running = extras_running.saturating_add(1);
                    tracing::debug!(
                        %provider,
                        offset = range.fetch_start(),
                        len = range.fetch_len(),
                        "a busy lane takes one extra stream for a queued range"
                    );
                }
                growth.passed(now, hash, pass);
            }

            // The exhausted candidate set: no lane runs or builds, no answer
            // is pending, and a fresh discovery found nothing new. With a
            // source priced out, this is the one place the loop adds funds
            // (ADR 003 § Funding recovery). A raised deposit makes the
            // priced-out sources usable for one more pass. Before any of that,
            // a set no source can serve asks the namespace's origins (ADR 012
            // § Origin fallback).
            if !running.is_empty() || !connecting.is_empty() {
                sources.origins_not_due();
            } else if discovering.is_none() && arrivals.is_none() {
                let (only_uncovered, no_work) = {
                    let w = work.lock().await;
                    let idle = sources
                        .holders()
                        .iter()
                        .filter(|h| !has_work(sources, &w, h, total_bytes));
                    (
                        only_uncovered_left(sources, &w, total_bytes),
                        idle.map(|h| h.provider).collect(),
                    )
                };
                if sources.wants_origins(now, deposit, only_uncovered, &no_work) {
                    asking_origins = true;
                    discovering = Some(sources.provider().discover_origins(sources.hash()));
                } else if let Some(err) = sources.exhausted(deposit, only_uncovered) {
                    if err.downcast_ref::<NoAffordableSource>().is_none() {
                        return Err(err);
                    }
                    // A delegated fetch cannot add funds. When its capability
                    // no longer pays, it waits for the application to swap
                    // in a new one; when the capability still pays, only the
                    // pool owner can help.
                    if let Some(slot) = env.credentials {
                        let view = credential_view(
                            slot,
                            store,
                            &want.ranges,
                            &started.0,
                            (env.ledgers, env.run),
                            quotes,
                        )
                        .await?;
                        let cause = view.funding_cause(capability_refused);
                        slot.report(view.wait_event(cause));
                        let pool = slot.pool_id();
                        let Some(cause) = cause else {
                            return Err(err.context(FundingNeeded::PublisherPool { pool }));
                        };
                        // The wait sends nothing on-chain, so a halt ends it.
                        let swap = tokio::select! {
                            swap = env.recovery.swap_step(slot, generation_seen) => swap,
                            halted = env.stop.halted() => {
                                return Err(anyhow::Error::new(halted));
                            }
                        };
                        match swap {
                            // The loop top rebuilds the lanes under it.
                            SwapStep::Swapped => continue,
                            SwapStep::NoProgress | SwapStep::TimedOut => {
                                return Err(
                                    err.context(FundingNeeded::NewCapability { pool, cause })
                                );
                            }
                        }
                    }
                    // The awaits since the loop top let a sibling end the
                    // pull: a halted fetch sends no `topUp` or `openPool`.
                    env.stop.ensure_running()?;
                    // A sibling entry may have priced a shared source out
                    // at a deposit above this loop's view of it.
                    let seen = sources.priced_out_at(deposit);
                    let stepped = env
                        .recovery
                        .step(
                            env.funder,
                            seen,
                            &mut top_ups_seen,
                            || pool_deposit(&deposit_rx, &started.0),
                            spent(),
                        )
                        .await;
                    let raised = after_step(stepped, err)?;
                    if raised > deposit {
                        credit(raised)?;
                    }
                    if raised <= seen {
                        // A step that settles leaves the deposit where it is:
                        // the pool already held it, and the sources' refusals
                        // were their stale view of it. Ask them again; the
                        // settle window holds a refusal that comes back
                        // before their chain watchers catch up.
                        health.clear_unaffordable();
                    }
                    continue;
                }
            }
            // A range a lane still connecting or building covers is not
            // uncovered: its holder is known, and the lane serves it once
            // built. So a store-routed fetch whose first lanes are still
            // building asks for no discovery round (ADR 039 § Source set and
            // selection).
            if discovering.is_none() && arrivals.is_none() {
                let w = work.lock().await;
                let building: Vec<Coverage> = connecting_set
                    .iter()
                    .filter_map(|&provider| sources.holder(provider))
                    .map(|holder| holder_coverage(holder, total_bytes))
                    .collect();
                let uncovered = w.uncovered_beside(total_bytes, &building);
                drop(w);
                if sources.wants_discovery(now, deposit, running.len(), uncovered) {
                    discovering = Some(sources.provider().discover(sources.hash()));
                }
            }
            let wake = match (sources.next_wake(now), growth.retry_at) {
                (Some(at), Some(retry)) => Some(at.min(retry)),
                (at, retry) => at.or(retry),
            };

            tokio::select! {
                biased;
                Some(end) = workers.next(), if !workers.is_empty() => {
                    // `Err` here is this process's fault (store I/O, a slot bug).
                    let WorkerEnd { provider, end, delivered, started: worker_started, pulled_through, covered_served, extra } = match end {
                        Ok(end) => end,
                        Err(err) => return Err(err),
                    };
                    // The own worker's lease went with its future
                    // (`ReleaseLease`).
                    let lane_slot = slots.get(&provider).copied();
                    debug_assert!(lane_slot.is_some(), "a worker ended for an unstarted lane");
                    if extra {
                        debug_assert!(extras_running > 0, "an extra worker ended with none counted");
                        extras_running = extras_running.saturating_sub(1);
                        if delivered > 0 && let Some(lane) = lane_slot {
                            growth.extra_served(lane);
                        }
                    } else {
                        running.remove(&provider);
                    }
                    // Every end can free a stream or a taker for a queued
                    // range, so growth is asked for again; a fault on an
                    // extra stream that the lane outlives is the exception
                    // below.
                    growth.wanted = true;
                    if delivered > 0 && !matches!(end, LaneEnd::Faulted { .. }) {
                        sources.record_delivered(provider, delivered, worker_started.elapsed());
                    }
                    let too_slow = matches!(
                        &end,
                        LaneEnd::Faulted { err: Some(err), .. } if err.is::<SourceTooSlow>()
                    );
                    if delivered > 0 {
                        // A source that was too slow is charged as its own
                        // worker ends. The bytes of its extra streams end
                        // neither its cooldown nor its charge, so a handover of
                        // several streams is recorded once.
                        if too_slow && extra {
                            sources.record_holds(provider);
                        } else {
                            sources.record_progress(provider);
                            charged.remove(&provider);
                        }
                        sources.record_covered_served(provider, &covered_served);
                    }
                    if let Some(at) = pulled_through {
                        sources.record_pull_through(provider, at);
                    }
                    // A retired lane on another key drops; its provider's next
                    // start builds a lane under the current credential.
                    if let (LaneEnd::Retired, Some(slot)) = (&end, env.credentials) {
                        sources.drop_lanes(|lane| slot.is_stale(&lane.ctx));
                    }
                    if let LaneEnd::Faulted { err: Some(err), .. } = &end
                        && crate::fault::refuses_capability(err)
                    {
                        capability_refused = true;
                    }
                    if let LaneEnd::Faulted {
                        err,
                        range,
                        piece_at,
                        at,
                    } = end
                    {
                        let err = err.unwrap_or_else(|| {
                            anyhow::anyhow!("no verified progress for {watchdog:?}")
                        });
                        let range = crate::source_set::LaneRange {
                            past_end: piece_at >= store.total_bytes(),
                            ..range
                        };
                        // A fault on an extra stream stops only that stream: it
                        // is most often a refusal of the additional stream, so
                        // it does not cool the node while the lane's own worker
                        // still runs, and it asks for no growth at once: the
                        // lane waits, from `GROWTH_RETRY` and doubling up to
                        // `EXTRA_RETRY_CAP`, before it is asked again. A
                        // `NotFound` or held-bytes cap refusal of a range outside
                        // the lane's coverage counts toward barring it from
                        // pull-through, as on its own stream. A lane's last
                        // live worker faults for the lane, so once the own
                        // worker has stopped, the extra's fault is recorded
                        // like the lane's own, unless the node is already
                        // charged for this outage (no verified byte since its
                        // last recorded fault). A fatal fault is the pool's or
                        // ours, not the stream's, and always ends the acquire.
                        if extra
                            && (running.contains(&provider) || charged.contains(&provider))
                        {
                            if too_slow {
                                // No refusal of the stream: the lane may be
                                // asked for another one.
                                tracing::debug!(
                                    %provider,
                                    hash = %blake3::Hash::from_bytes(hash).to_hex(),
                                    error = %decdn_common::redact::sanitize_err_chain(&err),
                                    "an extra stream stopped after its work moved to another source"
                                );
                                progress_wake.notify_waiters();
                                continue;
                            }
                            if let Fault::Fatal(_) = crate::fault::classify(&err) {
                                return Err(err);
                            }
                            log_extra_fault(provider, hash, range, &err);
                            // Only an uncovered range: a load shed refuses an
                            // extra stream as a plain `NotFound` too, and inside
                            // the coverage that says nothing about the blocks
                            // the node holds.
                            if range.uncovered {
                                sources.record_extra_refusal(provider, &err, range, at);
                            }
                            growth.wanted = false;
                            if let Some(lane) = lane_slot {
                                let refusals = growth.extra_refused(lane, Instant::now());
                                if refusals == EXTRA_REFUSALS_LOGGED {
                                    tracing::info!(
                                        %provider,
                                        hash = %blake3::Hash::from_bytes(hash).to_hex(),
                                        offset = range.offset,
                                        len = range.len,
                                        uncovered = range.uncovered,
                                        refusals,
                                        error = %decdn_common::redact::sanitize_err_chain(&err),
                                        "a node refuses a lane's extra streams; the lane is \
                                         asked less often until one serves"
                                    );
                                }
                            }
                        } else if !(env.recovery.settling(at)
                            && sources.hold_while_settling(provider, &err, at))
                        {
                            let deposit = pool_deposit(&deposit_rx, &started.0);
                            charged.insert(provider);
                            if let Some(lane) = lane_slot
                                && !too_slow
                            {
                                work.lock().await.set_broke(lane, true);
                            }
                            if let Fault::Fatal(_) =
                                sources.record_fault(provider, &err, Some(range), at, deposit)
                            {
                                return Err(err);
                            }
                        }
                    }
                    progress_wake.notify_waiters();
                }
                Some((provider, built)) = connecting.next(), if !connecting.is_empty() => {
                    // Every other build that already finished lands in this batch
                    // too, so lanes that build together are planned together.
                    let mut builds = vec![(provider, built)];
                    while let Some(Some(more)) = connecting.next().now_or_never() {
                        builds.push(more);
                    }
                    let mut builds = builds.into_iter();
                    while let Some((provider, built)) = builds.next() {
                        connecting_set.remove(&provider);
                        match sources.lane_built(provider, built, Instant::now()) {
                            Ok(lane) => {
                                raise_to_lane(&raise, &lane);
                                ready.push((provider, lane));
                                // A new lane changes who takes a queued range.
                                growth.wanted = true;
                            }
                            // A build fault is chain-side and retries with
                            // backoff, unless it may have escrowed USDC no
                            // record credits: a retry escrows again.
                            Err(err) => {
                                if let Fault::Fatal(_) = crate::fault::classify(&err) {
                                    // The rest of the batch is out of
                                    // `connecting`, so the drain never sees
                                    // it: name each escrow in it here.
                                    for (provider, built) in builds.by_ref() {
                                        if let Err(err) = built {
                                            batch_late =
                                                fold_late_build(batch_late.take(), provider, err);
                                        }
                                    }
                                    return Err(err);
                                }
                            }
                        }
                    }
                }
                found = poll_opt(&mut discovering), if discovering.is_some() => {
                    discovering = None;
                    if std::mem::take(&mut asking_origins) {
                        sources.origins_done(found);
                    } else {
                        let deposit = pool_deposit(&deposit_rx, &started.0);
                        sources.discovery_done(found, Instant::now(), deposit);
                    }
                    if arrivals.is_none() {
                        arrivals = sources.provider().arrivals();
                    }
                }
                arrived = next_opt(&mut arrivals), if arrivals.is_some() => {
                    if let Some(holder) = arrived {
                        tracing::debug!(
                            provider = %holder.provider,
                            rank = holder.rank,
                            discovered_holder = holder.discovered_holder,
                            role = ?holder.role,
                            "a late answer joined"
                        );
                        sources.holders_arrived(vec![holder]);
                        growth.wanted = true;
                    } else {
                        arrivals = None;
                        sources.arrivals_ended();
                    }
                }
                () = sleep_until_opt(wake) => {}
                Ok(()) = deposit_rx.changed() => {}
                // A swapped credential: the loop top rebuilds the lanes.
                () = swap_after(env.credentials, generation_seen) => {}
                _ = acquire_wake.tick() => {
                    if let Some(slot) = env.credentials {
                        let view = credential_view(
                            slot,
                            store,
                            &want.ranges,
                            &started.0,
                            (env.ledgers, env.run),
                            quotes,
                        )
                        .await?;
                        slot.report(view.event());
                    }
                }
                gave_up = env.stop.expired() => {
                    return Err(sources.gave_up(gave_up));
                }
                halted = env.stop.halted() => {
                    return Err(anyhow::Error::new(halted));
                }
            }
        }
    }
    .await;
    ended.cancel();
    // Stop every lane first, so no paid leg sits open while the builds drain.
    drop(workers);
    drop(discovering);
    drop(arrivals);
    let late = drain_builds(&mut connecting, batch_late).await;
    fold_late_escrow(result, late)
}

/// How long [`drain_builds`] waits for lane builds still in flight as
/// [`acquire`] or [`crate::first_open()`] returns.
pub(crate) const BUILD_DRAIN: Duration = Duration::from_secs(30);

/// Await every lane build still in `connecting`, for at most [`BUILD_DRAIN`].
/// A build can be in the middle of an on-chain top-up; dropping it there
/// would escrow funds its caller never records. A lane that builds here never
/// starts and drops at once.
///
/// `late` holds the escrows already found as the fetch ended
/// ([`fold_late_build`]); each build that ends here is folded into it the
/// same way. Returns one error that names every build that ended with a
/// `topUp` or `openPool` that may have escrowed USDC no record credits.
/// `None` when no build ended so.
pub(crate) async fn drain_builds<S>(
    connecting: &mut FuturesUnordered<Connecting<'_, S>>,
    mut late: Option<anyhow::Error>,
) -> Option<anyhow::Error> {
    if connecting.is_empty() {
        return late;
    }
    let drained = tokio::time::timeout(BUILD_DRAIN, async {
        while let Some((provider, built)) = connecting.next().await {
            if let Err(err) = built {
                late = fold_late_build(late.take(), provider, err);
            }
        }
    })
    .await;
    if drained.is_err() {
        tracing::warn!(
            builds = connecting.len(),
            "lane builds still running {BUILD_DRAIN:?} after the fetch ended are dropped"
        );
    }
    late
}

/// Fold `err`, the error of a lane build that ended as the fetch ended, into
/// `late`. A `topUp` or `openPool` that may have escrowed USDC no record
/// credits ([`escrow_untracked`]) is kept: the first, wrapped in
/// [`LaneBuildFault`], is the error a caller downcasts, and each later one is
/// added to it as text context ([`crate::fault::fold_escrow`]). Any other
/// build error is logged at `debug`: the fetch no longer needs the lane.
fn fold_late_build(
    late: Option<anyhow::Error>,
    provider: Address,
    err: anyhow::Error,
) -> Option<anyhow::Error> {
    if !escrow_untracked(&err) {
        tracing::debug!(
            %provider,
            error = %decdn_common::redact::sanitize_err_chain(&err),
            "a lane build failed as the fetch ended"
        );
        return late;
    }
    Some(crate::fault::fold_escrow(
        late,
        anyhow::Error::new(LaneBuildFault(err)),
        "another lane build may also have escrowed USDC no record credits as the fetch ended",
    ))
}

/// Fold the untracked escrows of the lane builds that ended with or after the
/// fetch ([`fold_late_build`], [`drain_builds`]) into the
/// fetch's `result`. The escrow wins over any outcome: a fetch that completed
/// fails, and a failed fetch's error survives only as text, so a retryable
/// [`crate::GaveUp`] or a [`crate::PoolReplaced`] cannot send the caller into a
/// retry that escrows again.
pub(crate) fn fold_late_escrow<T>(
    result: anyhow::Result<T>,
    late: Option<anyhow::Error>,
) -> anyhow::Result<T> {
    match (result, late) {
        (result, None) => result,
        (Ok(_), Some(late)) => Err(late),
        (Err(err), Some(late)) => Err(late.context(format!(
            "the fetch failed ({}), and a lane build that ended with or after it may have escrowed \
             USDC no record credits",
            decdn_common::redact::sanitize_err_chain(&err)
        ))),
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::cast_possible_truncation
)] // tests
mod tests;
