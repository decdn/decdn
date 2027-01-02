//! Work moves off a source that is too slow: beside a faster one, and below
//! the caller's speed target.

use super::*;
use crate::driver::{PacingWait, WaitReason};
use crate::fault::Cause;
use crate::pacer::{DownstreamFrontier, WindowPacer};
use decdn_bao_range::CHUNK_GROUP_BYTES;
use std::collections::HashSet;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::time::Instant;

/// The delay before each 16 KiB read of a source at 200 KiB/s.
const SLOW: Duration = Duration::from_millis(80);
/// The delay before each 16 KiB read of a source at 16 MiB/s.
const FAST: Duration = Duration::from_millis(1);

/// One source of a scenario, with the ledger it is paid on.
struct Node {
    source: ScriptedSource,
    ledger: Arc<PoolLedger>,
    byte: u8,
    coverage: Option<Coverage>,
}

impl Node {
    fn new(
        data: &[u8],
        byte: u8,
        shape: impl FnOnce(ScriptedSource) -> ScriptedSource,
    ) -> anyhow::Result<Self> {
        let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
        let source = shape(ScriptedSource::new(data.to_vec())?).paying(Arc::clone(&ledger));
        Ok(Self {
            source,
            ledger,
            byte,
            coverage: None,
        })
    }

    fn covering(mut self, coverage: Coverage) -> Self {
        self.coverage = Some(coverage);
        self
    }

    fn lane(&self) -> StreamCandidate<ScriptedSource> {
        candidate(
            self.source.clone(),
            Arc::clone(&self.ledger),
            self.byte,
            self.coverage.clone(),
        )
    }
}

fn lanes_of(nodes: &[&Node]) -> anyhow::Result<StaticSources<ScriptedSource>> {
    StaticSources::new(nodes.iter().map(|node| node.lane()).collect())
}

/// Static lanes that record every source fault: who, why, and when.
struct Watched<'a> {
    inner: &'a StaticSources<ScriptedSource>,
    faults: Mutex<Vec<(u8, Cause, Instant)>>,
    /// The node whose lane build ends after 20 s with an error, if any.
    dead: Option<u8>,
    /// The origin that a round finds, if any.
    origin: Option<crate::Holder>,
    /// A node that discovery finds after a time, if any.
    late: Mutex<Option<(Duration, crate::Holder)>>,
}

impl<'a> Watched<'a> {
    fn new(inner: &'a StaticSources<ScriptedSource>) -> Self {
        Self {
            inner,
            faults: Mutex::default(),
            dead: None,
            origin: None,
            late: Mutex::default(),
        }
    }

    fn with_origin(mut self, origin: crate::Holder) -> Self {
        self.origin = Some(origin);
        self
    }

    fn with_late(mut self, after: Duration, holder: crate::Holder) -> Self {
        self.late = Mutex::new(Some((after, holder)));
        self
    }

    const fn with_dead(mut self, byte: u8) -> Self {
        self.dead = Some(byte);
        self
    }

    fn faults(&self) -> Vec<(u8, Cause, Instant)> {
        self.faults.lock().map_or_default(|faults| faults.clone())
    }

    /// The causes recorded against the node `byte` names, in order.
    fn causes(&self, byte: u8) -> Vec<Cause> {
        let faults = self.faults();
        let own = faults.iter().filter(|(who, ..)| *who == byte);
        own.map(|&(_, cause, _)| cause).collect()
    }
}

impl crate::SourceProvider for Watched<'_> {
    type Source = ScriptedSource;

    fn discover(&self, _hash: [u8; 32]) -> crate::SourceFuture<'_, Vec<crate::Holder>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn arrivals(&self) -> Option<crate::SourceStream<'_, crate::Holder>> {
        use futures_util::StreamExt as _;
        let (after, holder) = self.late.lock().ok()?.take()?;
        let late = async move {
            tokio::time::sleep(after).await;
            holder
        };
        Some(futures_util::stream::once(late).boxed())
    }

    fn has_origins(&self) -> bool {
        self.origin.is_some()
    }

    fn discover_origins(&self, _hash: [u8; 32]) -> crate::SourceFuture<'_, Vec<crate::Holder>> {
        Box::pin(async { Ok(self.origin.iter().cloned().collect()) })
    }

    fn connect<'b>(
        &'b self,
        holder: &'b crate::Holder,
        ended: &'b tokio_util::sync::CancellationToken,
    ) -> crate::SourceFuture<'b, StreamCandidate<ScriptedSource>> {
        if self.dead.is_some() && holder.provider.0.first().copied() == self.dead {
            return Box::pin(async {
                tokio::time::sleep(Duration::from_secs(20)).await;
                anyhow::bail!("scripted dial failure")
            });
        }
        self.inner.connect(holder, ended)
    }

    fn on_outcome(
        &self,
        holder: &crate::Holder,
        outcome: crate::source_set::LaneOutcome<'_>,
    ) -> crate::OutcomeAction {
        if let crate::source_set::LaneOutcome::Failed { verdict, .. } = outcome
            && let Ok(mut faults) = self.faults.lock()
        {
            let who = holder.provider.0.first().copied().unwrap_or_default();
            faults.push((who, verdict.cause, Instant::now()));
        }
        crate::OutcomeAction::Keep
    }
}

/// How a scenario runs.
struct Run<'a> {
    holders: Vec<crate::Holder>,
    lanes: usize,
    watchdog: Duration,
    pacing: Option<(WindowPacer, &'a ConsumptionPacing<'a>)>,
    /// The speed target, in bytes per second.
    target: Option<u64>,
    /// The run the fetch is one entry of.
    demand: Option<&'a crate::RunDemand>,
    /// Whether every holder is barred from pull-through.
    covered_only: bool,
    health: Arc<PeerHealth>,
    /// The credential of a delegated fetch.
    credentials: Option<&'a crate::CredentialSlot>,
}

impl Run<'_> {
    fn over(holders: Vec<crate::Holder>, lanes: usize) -> Self {
        Self {
            holders,
            lanes,
            watchdog: LANE_WATCHDOG,
            pacing: None,
            target: None,
            demand: None,
            covered_only: false,
            health: Arc::default(),
            credentials: None,
        }
    }

    /// [`Self::over`] with a speed target of `target` bytes per second.
    fn below(target: u64, holders: Vec<crate::Holder>, lanes: usize) -> Self {
        Self {
            target: Some(target),
            ..Self::over(holders, lanes)
        }
    }
}

/// Acquire the whole blob and check it, returning how long it took.
async fn fetch(data: &[u8], provider: &Watched<'_>, run: Run<'_>) -> anyhow::Result<Duration> {
    let root = *blake3::hash(data).as_bytes();
    let (store, _dir) = fresh_store(root, data.len() as u64);
    fetch_into(&store, data, provider, run).await
}

async fn fetch_into(
    store: &ClientRangedStore,
    data: &[u8],
    provider: &Watched<'_>,
    run: Run<'_>,
) -> anyhow::Result<Duration> {
    let (root, total) = (*blake3::hash(data).as_bytes(), data.len() as u64);
    let mut set = SourceSet::new(provider, root, run.health, run.holders);
    if run.covered_only {
        set = set.covered_only();
    }
    let stop = StopPolicy::new(false, Some(Duration::from_hours(1)), Arc::default());
    let (gate, funder) = (recovery_gate(), no_funding());
    let eager = WindowPacer::new(u64::MAX);
    let started = Instant::now();
    super::super::acquire_with_watchdog(
        AcquireTarget {
            store,
            hash: root,
            total_bytes: ProvenSize::assume_for_tests(total),
            ranges: &[(0, 0)],
        },
        &mut set,
        &AcquireEnv {
            pacer: run.pacing.as_ref().map_or(&eager, |(pacer, _)| pacer),
            funder: &funder,
            recovery: &gate,
            credentials: run.credentials,
            max_lanes: run.lanes,
            stop: &stop,
            on_progress: None,
            ledgers: None,
            pacing: run.pacing.as_ref().map(|&(_, pacing)| pacing),
            max_blob_bytes: 0,
            run: run.demand,
            min_throughput_bps: run.target.and_then(std::num::NonZeroU64::new),
        },
        run.watchdog,
    )
    .await?;
    let took = started.elapsed();
    let got = store.read(0, total).await?;
    assert!(got == data, "the assembled bytes match the blob");
    Ok(took)
}

/// What one handover may deliver twice.
const OVERLAP: u64 = CHUNK_GROUP_BYTES;

/// Two holders of the whole blob, one at 1/80 of the other's speed. What the
/// slow one has left is below the smallest range a healthy steal splits, and
/// the faster one still takes all of it. The slow one cools as a stalled source
/// does, and the handover costs at most one chunk group twice.
#[tokio::test(start_paused = true)]
async fn a_slow_lanes_whole_remainder_moves_to_a_faster_one() -> anyhow::Result<()> {
    let data = blob(24 * MIB as usize);
    let fast = Node::new(&data, 0xA1, |s| s.throttled(FAST))?;
    let slow = Node::new(&data, 0xB2, |s| s.throttled(SLOW))?;
    let lanes = lanes_of(&[&fast, &slow])?;
    let provider = Watched::new(&lanes);
    let took = fetch(&data, &provider, Run::over(lanes.holders(), 2)).await?;
    // At its own speed the slow source needs 61 s for its half.
    assert!(took < Duration::from_secs(40), "the fetch took {took:?}");
    assert_eq!(provider.causes(0xB2), [Cause::Stalled]);
    assert!(provider.causes(0xA1).is_empty());
    assert_eq!(fast.source.opened_ranges().len(), 2, "one takeover");
    assert_eq!(slow.source.opened_ranges().len(), 1);
    assert_eq!(slow.source.stopped_pulls(), 1, "it stops on its stream");
    let delivered = fast.source.delivered_bytes() + slow.source.delivered_bytes();
    assert!(
        delivered <= data.len() as u64 + OVERLAP,
        "delivered {delivered}"
    );
    Ok(())
}

/// A source is judged on its last 30 s alone, not on its average since its
/// first byte.
#[tokio::test(start_paused = true)]
async fn a_source_that_slows_down_is_judged_on_the_last_window() -> anyhow::Result<()> {
    let total = 3 * DISCOVERY_BLOCK_BYTES;
    let data = blob(total as usize);
    let steady = Node::new(&data, 0xA1, |s| s.throttled(4 * FAST))?.covering(cov(3, &[0]));
    let slows = Node::new(&data, 0xB2, |s| {
        s.throttled(FAST)
            .slowing_after(DISCOVERY_BLOCK_BYTES, Duration::from_millis(500))
    })?
    .covering(cov(3, &[1, 2]));
    let lanes = lanes_of(&[&steady, &slows])?;
    let provider = Watched::new(&lanes);
    fetch(&data, &provider, Run::over(lanes.holders(), 2)).await?;
    assert_eq!(provider.causes(0xB2), [Cause::Stalled]);
    assert!(provider.causes(0xA1).is_empty());
    let moved = provider.faults().first().map(|&(_, _, at)| at);
    let first = slows
        .source
        .timeline()
        .first()
        .map(|&(_, opened, _)| opened);
    let after = moved
        .zip(first)
        .map(|(moved, first)| moved.duration_since(first));
    assert!(
        after.is_some_and(|after| after < Duration::from_secs(45)),
        "moved after {after:?}"
    );
    Ok(())
}

/// A slow source that goes silent never reads the lowered end of its range.
/// It is dropped after the grace, with the lane watchdog off, and ends as a
/// stalled one whichever rule moved its work. The other source fetches the
/// bytes again that the silent one verified and did not store.
#[tokio::test(start_paused = true)]
async fn a_slow_source_that_goes_silent_still_ends() -> anyhow::Result<()> {
    let data = blob(16 * MIB as usize);
    for target in [None, Some(TARGET)] {
        let fast = Node::new(&data, 0xA1, |s| s.throttled(FAST))?;
        let silent = Node::new(&data, 0xB2, |s| {
            s.throttled(SLOW)
                .slowing_after(3 * MIB, Duration::from_hours(2))
        })?;
        let lanes = lanes_of(&[&fast, &silent])?;
        let provider = Watched::new(&lanes);
        // Below the target the fast one waits as a standby.
        let holders = match target {
            None => lanes.holders(),
            Some(_) => vec![standby_of(&lanes, 0xA1)?, holder_of(&lanes, 0xB2)?],
        };
        let run = Run {
            watchdog: Duration::ZERO,
            target,
            ..Run::over(holders, 2)
        };
        let took = fetch(&data, &provider, run).await?;
        assert!(took < Duration::from_mins(1), "the fetch took {took:?}");
        assert_eq!(provider.causes(0xB2), [Cause::Stalled], "{target:?}");
        let delivered = fast.source.delivered_bytes() + silent.source.delivered_bytes();
        assert!(
            delivered <= data.len() as u64 + 3 * MIB + OVERLAP,
            "delivered {delivered}"
        );
    }
    Ok(())
}

/// A slow source that would finish what it has left within the grace keeps
/// it: it ends as soon as a handover would.
#[tokio::test(start_paused = true)]
async fn a_slow_source_that_is_nearly_done_keeps_its_range() -> anyhow::Result<()> {
    // Alone at 200 KiB/s, 7 MiB need 36 s: 6 s are left at 30 s.
    for target in [None, Some(TARGET)] {
        let share = 7 * MIB;
        let data = blob(if target.is_some() { share } else { 2 * share } as usize);
        let fast = Node::new(&data, 0xA1, |s| s.throttled(FAST))?;
        let slow = Node::new(&data, 0xB2, |s| s.throttled(SLOW))?;
        let lanes = lanes_of(&[&fast, &slow])?;
        let provider = Watched::new(&lanes);
        let holders = match target {
            None => lanes.holders(),
            Some(_) => vec![standby_of(&lanes, 0xA1)?, holder_of(&lanes, 0xB2)?],
        };
        let run = Run {
            target,
            ..Run::over(holders, 2)
        };
        fetch(&data, &provider, run).await?;
        assert!(provider.faults().is_empty(), "{:?}", provider.faults());
        assert_eq!(slow.source.opened_ranges().len(), 1);
        let fast_opens = usize::from(target.is_none());
        assert_eq!(fast.source.opened_ranges().len(), fast_opens);
    }
    Ok(())
}

/// A slow source that received its whole range and only ends its stream slowly
/// has nothing to hand over.
#[tokio::test(start_paused = true)]
async fn a_slow_end_of_a_stream_is_no_slow_source() -> anyhow::Result<()> {
    let data = blob(10 * MIB as usize);
    let fast = Node::new(&data, 0xA1, |s| s.throttled(FAST))?;
    let slow = Node::new(&data, 0xB2, |s| {
        s.throttled(SLOW).slow_finish(Duration::from_secs(30))
    })?;
    let lanes = lanes_of(&[&fast, &slow])?;
    let provider = Watched::new(&lanes);
    let run = Run {
        target: Some(TARGET),
        ..Run::over(lanes.holders(), 2)
    };
    fetch(&data, &provider, run).await?;
    assert!(provider.faults().is_empty(), "{:?}", provider.faults());
    assert_eq!(slow.source.opened_ranges().len(), 1);
    assert_eq!(fast.source.opened_ranges().len(), 1);
    Ok(())
}

/// Two sources at the same slow speed: neither is slow beside the other, so
/// neither cools and no range changes hands.
#[tokio::test(start_paused = true)]
async fn two_equally_slow_sources_keep_their_ranges() -> anyhow::Result<()> {
    let data = blob(24 * MIB as usize);
    let one = Node::new(&data, 0xA1, |s| s.throttled(SLOW))?;
    let other = Node::new(&data, 0xB2, |s| s.throttled(SLOW))?;
    let lanes = lanes_of(&[&one, &other])?;
    let provider = Watched::new(&lanes);
    fetch(&data, &provider, Run::over(lanes.holders(), 2)).await?;
    assert!(provider.faults().is_empty(), "{:?}", provider.faults());
    assert_eq!(one.source.opened_ranges().len(), 1);
    assert_eq!(other.source.opened_ranges().len(), 1);
    Ok(())
}

/// A consumer of a paced fetch: it reads the contiguous front of the store
/// at most at `per_tick` bytes each 50 ms.
struct Consumer<'a> {
    store: &'a ClientRangedStore,
    cursor: AtomicU64,
    moved: tokio::sync::Notify,
    per_tick: u64,
}

impl<'a> Consumer<'a> {
    fn new(store: &'a ClientRangedStore, per_tick: u64) -> Self {
        Self {
            store,
            cursor: AtomicU64::new(0),
            moved: tokio::sync::Notify::new(),
            per_tick,
        }
    }

    fn cursor(&self) -> DownstreamFrontier {
        DownstreamFrontier {
            served_paid: self.cursor.load(Ordering::SeqCst),
            serve_demand: 0,
        }
    }

    /// Read until the fetch beside it ends.
    async fn read(&self) -> anyhow::Result<std::convert::Infallible> {
        let total = self.store.total_bytes();
        loop {
            tokio::time::sleep(Duration::from_millis(50)).await;
            let at = self.cursor.load(Ordering::SeqCst);
            let missing = self.store.missing_ranges(0, total).await?;
            let front = crate::driver::contiguous_byte_ranges(&missing, total)
                .first()
                .map_or(total, |&(start, _)| start);
            let next = front.min(at.saturating_add(self.per_tick));
            if next > at {
                self.cursor.store(next, Ordering::SeqCst);
                self.moved.notify_waiters();
            }
        }
    }
}

impl PacingWait for Consumer<'_> {
    fn wait(
        &self,
        observed: DownstreamFrontier,
        _reason: WaitReason,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
        Box::pin(async move {
            loop {
                let moved = self.moved.notified();
                tokio::pin!(moved);
                moved.as_mut().enable();
                if self.cursor().served_paid > observed.served_paid {
                    return;
                }
                moved.await;
            }
        })
    }
}

/// Fetch for a consumer that reads `per_tick` bytes each 50 ms, `window`
/// bytes ahead of it.
async fn paced(
    data: &[u8],
    provider: &Watched<'_>,
    run: Run<'_>,
    window: u64,
    per_tick: u64,
) -> anyhow::Result<Duration> {
    let (store, _dir) = fresh_store(*blake3::hash(data).as_bytes(), data.len() as u64);
    let consumer = Consumer::new(&store, per_tick);
    let downstream = || consumer.cursor();
    let pacing = ConsumptionPacing {
        downstream: &downstream,
        pacing_wait: &consumer,
    };
    let run = Run {
        holders: run.holders,
        lanes: run.lanes,
        watchdog: Duration::ZERO,
        pacing: Some((WindowPacer::new(window), &pacing)),
        target: run.target,
        demand: run.demand,
        covered_only: run.covered_only,
        health: run.health,
        credentials: run.credentials,
    };
    tokio::select! {
        took = fetch_into(&store, data, provider, run) => took,
        never = consumer.read() => match never? {},
    }
}

/// Under pacing, the fast lane fills its window and parks on the consumer,
/// which waits for the slow lane at the front. The parked lane gives its
/// later range back and takes the slow lane's remainder.
#[tokio::test(start_paused = true)]
async fn a_lane_parked_on_the_consumer_relieves_a_slow_front_lane() -> anyhow::Result<()> {
    let data = blob(32 * MIB as usize);
    let slow = Node::new(&data, 0xB2, |s| s.throttled(SLOW))?;
    let fast = Node::new(&data, 0xA1, |s| s.throttled(FAST))?;
    // The first lane takes the front half.
    let lanes = lanes_of(&[&slow, &fast])?;
    let provider = Watched::new(&lanes);
    let run = Run::over(lanes.holders(), 2);
    let took = paced(&data, &provider, run, 24 * MIB, u64::MAX).await?;
    assert_eq!(slow.source.opened_ranges().first().map(|r| r.0), Some(0));
    // At its own speed the slow source needs 82 s for the front half.
    assert!(took < Duration::from_secs(45), "the fetch took {took:?}");
    assert_eq!(provider.causes(0xB2), [Cause::Stalled]);
    Ok(())
}

/// The front lane goes silent before its speed is measured over a whole
/// window. Nothing moves after that, so nothing wakes the lane parked on the
/// consumer: it looks for a slow lane by itself. The watchdog is off.
#[tokio::test(start_paused = true)]
async fn a_lane_parked_on_the_consumer_relieves_a_silent_front_lane() -> anyhow::Result<()> {
    const B: u64 = DISCOVERY_BLOCK_BYTES;
    let data = blob(3 * B as usize);
    let silent = Node::new(&data, 0xB2, |s| {
        s.throttled(SLOW)
            .slowing_after(3 * MIB, Duration::from_hours(2))
            .refusing_opens_from(1, || anyhow::anyhow!("scripted refusal"))
    })?
    .covering(cov(3, &[0]));
    let fast = Node::new(&data, 0xA1, |s| s.throttled(FAST))?;
    let lanes = lanes_of(&[&silent, &fast])?;
    let provider = Watched::new(&lanes);
    let run = Run::over(lanes.holders(), 2);
    let took = paced(&data, &provider, run, 2 * B, u64::MAX).await?;
    // The fast lane filled the window past the silent one's block and parked.
    assert_eq!(silent.source.opened_ranges().first(), Some(&(0, B)));
    assert_eq!(fast.source.opened_ranges().first().map(|r| r.0), Some(B));
    assert!(took < Duration::from_mins(1), "the fetch took {took:?}");
    assert_eq!(provider.causes(0xB2), [Cause::Stalled]);
    Ok(())
}

/// A slow reader holds every lane at its window. The time the lanes wait for
/// it counts against none of them.
#[tokio::test(start_paused = true)]
async fn a_slow_reader_never_counts_against_a_source() -> anyhow::Result<()> {
    let data = blob(8 * MIB as usize);
    let one = Node::new(&data, 0xA1, |s| s.throttled(FAST))?;
    let other = Node::new(&data, 0xB2, |s| s.throttled(3 * FAST))?;
    let lanes = lanes_of(&[&other, &one])?;
    let provider = Watched::new(&lanes);
    let run = Run::over(lanes.holders(), 2);
    // 20 KiB/s, and 3 MiB past the window to read.
    let took = paced(&data, &provider, run, 5 * MIB, 1024).await?;
    assert!(took > Duration::from_secs(100), "the reader sets the pace");
    assert!(provider.faults().is_empty(), "{:?}", provider.faults());
    Ok(())
}

// ---- below the speed target ----

/// 1 MiB/s: above the speed of a [`SLOW`] source.
const TARGET: u64 = MIB;

/// The only holder runs below the target and a standby waits: the standby
/// takes over what is left after 30 s. The slow source cools without blame,
/// since this side's link may be the slow part, and it is not asked again
/// while the standby serves.
#[tokio::test(start_paused = true)]
async fn a_standby_takes_over_from_a_source_below_the_target() -> anyhow::Result<()> {
    let data = blob(24 * MIB as usize);
    let slow = Node::new(&data, 0xA1, |s| s.throttled(SLOW))?;
    let standby = Node::new(&data, 0xB2, |s| s.throttled(FAST * 8))?;
    let lanes = lanes_of(&[&slow, &standby])?;
    let holders = vec![holder_of(&lanes, 0xA1)?, standby_of(&lanes, 0xB2)?];
    let provider = Watched::new(&lanes);
    let took = fetch(&data, &provider, Run::below(TARGET, holders, 4)).await?;
    // At its own speed the slow source needs 123 s.
    assert!(took < Duration::from_secs(50), "the fetch took {took:?}");
    assert_eq!(provider.causes(0xA1), [Cause::BelowTarget]);
    assert!(!Cause::BelowTarget.blames_source());
    assert_eq!(slow.source.opened_ranges().len(), 1);
    assert_eq!(slow.source.stopped_pulls(), 1);
    assert_eq!(standby.source.opened_ranges().len(), 1);
    let delivered = slow.source.delivered_bytes() + standby.source.delivered_bytes();
    assert!(
        delivered <= data.len() as u64 + OVERLAP,
        "delivered {delivered}"
    );
    Ok(())
}

/// A source that gave way rests while another one has the work, though its
/// cooldown ends long before and a healthy steal would give it a share. The
/// standby is below the target too, and keeps the work.
#[tokio::test(start_paused = true)]
async fn a_source_that_gave_way_rests_while_another_has_the_work() -> anyhow::Result<()> {
    let data = blob(64 * MIB as usize);
    let slow = Node::new(&data, 0xA1, |s| s.throttled(SLOW))?;
    let standby = Node::new(&data, 0xB2, |s| s.throttled(SLOW / 2))?;
    let lanes = lanes_of(&[&slow, &standby])?;
    let holders = vec![holder_of(&lanes, 0xA1)?, standby_of(&lanes, 0xB2)?];
    let provider = Watched::new(&lanes);
    fetch(&data, &provider, Run::below(TARGET, holders, 4)).await?;
    assert_eq!(provider.causes(0xA1), [Cause::BelowTarget]);
    assert!(provider.causes(0xB2).is_empty());
    assert_eq!(slow.source.opened_ranges().len(), 1);
    assert_eq!(standby.source.opened_ranges().len(), 1);
    Ok(())
}

/// An origin of last resort that the fetch knows takes over as a standby does.
#[tokio::test(start_paused = true)]
async fn a_known_origin_takes_over_from_a_source_below_the_target() -> anyhow::Result<()> {
    let data = blob(24 * MIB as usize);
    let slow = Node::new(&data, 0xA1, |s| s.throttled(SLOW))?;
    let origin = Node::new(&data, 0xB2, |s| s.throttled(FAST * 8))?;
    let lanes = lanes_of(&[&slow, &origin])?;
    let last = crate::Holder {
        role: crate::SourceRole::Origin,
        ..holder_of(&lanes, 0xB2)?
    };
    let provider = Watched::new(&lanes);
    let holders = vec![holder_of(&lanes, 0xA1)?, last];
    let took = fetch(&data, &provider, Run::below(TARGET, holders, 4)).await?;
    assert!(took < Duration::from_secs(50), "the fetch took {took:?}");
    assert_eq!(provider.causes(0xA1), [Cause::BelowTarget]);
    assert_eq!(slow.source.opened_ranges().len(), 1);
    Ok(())
}

/// Without a target the same holder keeps its work, however slow it is.
#[tokio::test(start_paused = true)]
async fn without_a_target_a_lone_slow_source_keeps_its_work() -> anyhow::Result<()> {
    let data = blob(8 * MIB as usize);
    let slow = Node::new(&data, 0xA1, |s| s.throttled(SLOW))?;
    let standby = Node::new(&data, 0xB2, |s| s.throttled(FAST))?;
    let lanes = lanes_of(&[&slow, &standby])?;
    let holders = vec![holder_of(&lanes, 0xA1)?, standby_of(&lanes, 0xB2)?];
    let provider = Watched::new(&lanes);
    fetch(&data, &provider, Run::over(holders, 4)).await?;
    assert!(provider.faults().is_empty());
    assert!(standby.source.opened_ranges().is_empty());
    Ok(())
}

/// With no other source, a source below the target keeps its stream and does
/// not cool.
#[tokio::test(start_paused = true)]
async fn a_source_below_the_target_stays_with_nobody_to_take_over() -> anyhow::Result<()> {
    let data = blob(8 * MIB as usize);
    let slow = Node::new(&data, 0xA1, |s| s.throttled(SLOW))?;
    let lanes = lanes_of(&[&slow])?;
    let provider = Watched::new(&lanes);
    fetch(&data, &provider, Run::below(TARGET, lanes.holders(), 4)).await?;
    assert!(provider.faults().is_empty());
    assert_eq!(slow.source.opened_ranges().len(), 1);
    Ok(())
}

/// Every source is below the target, as with a slow client link. Each gives
/// way at most once, the last one keeps the work, and no byte but one chunk
/// group per handover comes twice.
#[tokio::test(start_paused = true)]
async fn each_source_gives_way_below_the_target_at_most_once() -> anyhow::Result<()> {
    let data = blob(40 * MIB as usize);
    let nodes = [0xA1, 0xB2, 0xC3]
        .into_iter()
        .map(|byte| Node::new(&data, byte, |s| s.throttled(SLOW)))
        .collect::<anyhow::Result<Vec<_>>>()?;
    let lanes = lanes_of(&nodes.iter().collect::<Vec<_>>())?;
    let provider = Watched::new(&lanes);
    // One lane at a time: the other holders wait as reserves.
    fetch(&data, &provider, Run::below(TARGET, lanes.holders(), 1)).await?;
    let who: Vec<u8> = provider.faults().iter().map(|&(who, ..)| who).collect();
    assert_eq!(who.len(), 2, "two handovers: {who:?}");
    assert_ne!(who.first(), who.last(), "each source gives way once");
    let opened: usize = nodes.iter().map(|n| n.source.opened_ranges().len()).sum();
    assert_eq!(opened, 3, "one stream per source");
    let delivered: u64 = nodes.iter().map(|n| n.source.delivered_bytes()).sum();
    assert!(
        delivered <= data.len() as u64 + 2 * OVERLAP,
        "delivered {delivered}"
    );
    Ok(())
}

/// Two sources below the target run side by side: neither is alone, so a
/// standby takes over from neither.
#[tokio::test(start_paused = true)]
async fn two_sources_below_the_target_keep_their_work() -> anyhow::Result<()> {
    let data = blob(24 * MIB as usize);
    let one = Node::new(&data, 0xA1, |s| s.throttled(SLOW))?;
    let other = Node::new(&data, 0xB2, |s| s.throttled(SLOW))?;
    let standby = Node::new(&data, 0xC3, |s| s.throttled(FAST))?;
    let lanes = lanes_of(&[&one, &other, &standby])?;
    let holders = vec![
        holder_of(&lanes, 0xA1)?,
        holder_of(&lanes, 0xB2)?,
        standby_of(&lanes, 0xC3)?,
    ];
    let provider = Watched::new(&lanes);
    let start = Instant::now();
    fetch(&data, &provider, Run::below(TARGET, holders, 4)).await?;
    // Each needs 61 s for its half. The last one to end is alone at the end.
    let early = provider
        .faults()
        .iter()
        .any(|&(.., at)| at.duration_since(start) < Duration::from_mins(1));
    assert!(!early, "{:?}", provider.faults());
    Ok(())
}

/// The standby that took over dies: the source that gave way takes the work
/// back, and keeps it.
#[tokio::test(start_paused = true)]
async fn a_source_that_gave_way_resumes_when_the_other_fails() -> anyhow::Result<()> {
    let data = blob(16 * MIB as usize);
    let slow = Node::new(&data, 0xA1, |s| s.throttled(SLOW))?;
    let dies = Node::new(&data, 0xB2, |s| {
        s.throttled(FAST)
            .with_fault_after(MIB as usize, || anyhow::anyhow!("scripted reset"))
            .refusing_opens_from(1, || anyhow::anyhow!("scripted refusal"))
    })?;
    let lanes = lanes_of(&[&slow, &dies])?;
    let holders = vec![holder_of(&lanes, 0xA1)?, standby_of(&lanes, 0xB2)?];
    let provider = Watched::new(&lanes);
    let took = fetch(&data, &provider, Run::below(TARGET, holders, 4)).await?;
    assert!(took < Duration::from_secs(90), "the fetch took {took:?}");
    assert_eq!(provider.causes(0xA1), [Cause::BelowTarget], "only once");
    assert_eq!(slow.source.opened_ranges().len(), 2, "it resumes once");
    Ok(())
}

/// A lane that waits with nothing to do takes over, not only a standby: the
/// slow lane's remainder is too small for a healthy steal, and the other
/// source is less than four times as fast.
#[tokio::test(start_paused = true)]
async fn a_waiting_lane_takes_over_from_a_source_below_the_target() -> anyhow::Result<()> {
    let data = blob(24 * MIB as usize);
    let slow = Node::new(&data, 0xA1, |s| s.throttled(SLOW))?;
    let other = Node::new(&data, 0xB2, |s| s.throttled(SLOW / 3))?;
    let lanes = lanes_of(&[&slow, &other])?;
    let provider = Watched::new(&lanes);
    fetch(&data, &provider, Run::below(TARGET, lanes.holders(), 2)).await?;
    assert_eq!(provider.causes(0xA1), [Cause::BelowTarget]);
    assert!(provider.causes(0xB2).is_empty());
    assert_eq!(slow.source.opened_ranges().len(), 1);
    assert_eq!(other.source.opened_ranges().len(), 2);
    Ok(())
}

/// A waiting lane that is known to be no faster is no one to take over. A
/// standby does not start beside it, so it is no one to take over either.
#[tokio::test(start_paused = true)]
async fn a_slower_waiting_lane_does_not_take_over() -> anyhow::Result<()> {
    let data = blob(128 * MIB as usize);
    let slow = Node::new(&data, 0xA1, |s| s.throttled(SLOW / 2))?.covering(cov(2, &[0]));
    // It ends its own 1 MiB at a lower speed, long before the other.
    let slower = Node::new(&data, 0xB2, |s| s.throttled(SLOW))?;
    let standby = Node::new(&data, 0xC3, |s| s.throttled(FAST))?;
    let lanes = lanes_of(&[&slow, &slower, &standby])?;
    let holders = vec![
        holder_of(&lanes, 0xA1)?,
        holder_of(&lanes, 0xB2)?,
        standby_of(&lanes, 0xC3)?,
    ];
    let provider = Watched::new(&lanes);
    let (root, total) = (*blake3::hash(&data).as_bytes(), data.len() as u64);
    let (store, _dir) = fresh_store(root, total);
    admit_prefix(&store, &data, 20 * MIB, total - 21 * MIB).await?;
    let run = Run::below(TARGET, holders, 2);
    fetch_into(&store, &data, &provider, run).await?;
    assert!(provider.faults().is_empty(), "{:?}", provider.faults());
    assert!(standby.source.opened_ranges().is_empty());
    Ok(())
}

/// In a run of several fetches, a source below the target keeps its work
/// while the run as a whole reaches the target: the fetches share one link.
#[tokio::test(start_paused = true)]
async fn a_source_is_judged_only_while_the_whole_run_is_below_the_target() -> anyhow::Result<()> {
    let data = blob(12 * MIB as usize);
    for (siblings_bps, gives_way) in [(TARGET * 9 / 10, false), (TARGET / 2, true)] {
        let slow = Node::new(&data, 0xA1, |s| s.throttled(SLOW))?;
        let standby = Node::new(&data, 0xB2, |s| s.throttled(FAST))?;
        let lanes = lanes_of(&[&slow, &standby])?;
        let holders = vec![holder_of(&lanes, 0xA1)?, standby_of(&lanes, 0xB2)?];
        let provider = Watched::new(&lanes);
        let demand = crate::RunDemand::default();
        let run = Run {
            demand: Some(&demand),
            ..Run::below(TARGET, holders, 4)
        };
        let siblings = async {
            loop {
                tokio::time::sleep(Duration::from_secs(1)).await;
                demand.speed.record(siblings_bps);
            }
        };
        tokio::select! {
            took = fetch(&data, &provider, run) => took.map(drop)?,
            () = siblings => {}
        }
        let expected: &[Cause] = if gives_way {
            &[Cause::BelowTarget]
        } else {
            &[]
        };
        assert_eq!(provider.causes(0xA1), expected, "{siblings_bps} B/s");
    }
    Ok(())
}

/// Under pacing, a lane parked on the consumer takes over from the front lane
/// below the target, though it is less than four times as fast.
#[tokio::test(start_paused = true)]
async fn a_lane_parked_on_the_consumer_takes_over_below_the_target() -> anyhow::Result<()> {
    let data = blob(32 * MIB as usize);
    let slow = Node::new(&data, 0xA1, |s| s.throttled(SLOW))?;
    let other = Node::new(&data, 0xB2, |s| s.throttled(SLOW / 3))?;
    let lanes = lanes_of(&[&slow, &other])?;
    let provider = Watched::new(&lanes);
    let run = Run::below(TARGET, lanes.holders(), 2);
    paced(&data, &provider, run, 18 * MIB, u64::MAX).await?;
    assert_eq!(slow.source.opened_ranges().first().map(|r| r.0), Some(0));
    assert_eq!(provider.causes(0xA1), [Cause::BelowTarget]);
    assert!(provider.causes(0xB2).is_empty());
    Ok(())
}

/// A reader slower than the target sets the pace: the lanes' waits for it
/// keep the source, though the fetch as a whole stays below the target.
#[tokio::test(start_paused = true)]
async fn a_slow_reader_never_counts_against_the_target() -> anyhow::Result<()> {
    let data = blob(8 * MIB as usize);
    let source = Node::new(&data, 0xA1, |s| s.throttled(FAST))?;
    let standby = Node::new(&data, 0xB2, |s| s.throttled(FAST))?;
    let lanes = lanes_of(&[&source, &standby])?;
    let holders = vec![holder_of(&lanes, 0xA1)?, standby_of(&lanes, 0xB2)?];
    let provider = Watched::new(&lanes);
    let run = Run::below(TARGET, holders, 2);
    paced(&data, &provider, run, 2 * MIB, 1024).await?;
    assert!(provider.faults().is_empty(), "{:?}", provider.faults());
    Ok(())
}

/// A priced-out node waits for a top-up, and a slow source runs: an origin,
/// which started while the standby cooled, or a node. The standby takes over,
/// and nobody asks for funds: the source that gave way can serve.
#[tokio::test(start_paused = true)]
async fn no_funding_step_runs_while_a_source_that_gave_way_can_serve() -> anyhow::Result<()> {
    let data = blob(24 * MIB as usize);
    for from_origin in [true, false] {
        let unfunded = || {
            anyhow::Error::new(crate::UpstreamRefused::mid_stream(
                decdn_protocol::client::StreamError::Unfunded,
            ))
        };
        let priced_out = Node::new(&data, 0xC3, |s| s.refusing_opens_from(0, unfunded))?;
        let slow = Node::new(&data, 0xA1, |s| s.throttled(SLOW))?;
        let standby = Node::new(&data, 0xB2, |s| {
            let s = s.throttled(FAST);
            if from_origin {
                s.refusing_open(0, || anyhow::anyhow!("scripted refusal"))
            } else {
                s
            }
        })?;
        let lanes = lanes_of(&[&priced_out, &slow, &standby])?;
        let mut holders = vec![holder_of(&lanes, 0xC3)?, standby_of(&lanes, 0xB2)?];
        let mut provider = Watched::new(&lanes);
        if from_origin {
            provider = provider.with_origin(holder_of(&lanes, 0xA1)?);
        } else {
            holders.push(holder_of(&lanes, 0xA1)?);
        }
        // A funding recovery step ends the fetch: there is no funding.
        let took = fetch(&data, &provider, Run::below(TARGET, holders, 4)).await?;
        assert!(took < Duration::from_secs(50), "{from_origin}: {took:?}");
        assert_eq!(provider.causes(0xA1), [Cause::BelowTarget]);
        assert_eq!(slow.source.opened_ranges().len(), 1, "{from_origin}");
    }
    Ok(())
}

/// The source that took over is slower still: the one that gave way takes the
/// work back, and keeps it.
#[tokio::test(start_paused = true)]
async fn a_source_takes_its_work_back_from_a_slower_one() -> anyhow::Result<()> {
    let data = blob(16 * MIB as usize);
    let slow = Node::new(&data, 0xA1, |s| s.throttled(SLOW))?;
    let slower = Node::new(&data, 0xB2, |s| s.throttled(4 * SLOW))?;
    let lanes = lanes_of(&[&slow, &slower])?;
    let holders = vec![holder_of(&lanes, 0xA1)?, standby_of(&lanes, 0xB2)?];
    let provider = Watched::new(&lanes);
    let took = fetch(&data, &provider, Run::below(TARGET, holders, 4)).await?;
    // The slower one alone needs 205 s for what the first one left.
    assert!(took < Duration::from_secs(120), "the fetch took {took:?}");
    assert_eq!(provider.causes(0xA1), [Cause::BelowTarget]);
    assert_eq!(provider.causes(0xB2), [Cause::BelowTarget]);
    assert_eq!(slow.source.opened_ranges().len(), 2);
    assert_eq!(slower.source.opened_ranges().len(), 1);
    Ok(())
}

/// A standby barred from pull-through that covers none of the work left cannot
/// take it over.
#[tokio::test(start_paused = true)]
async fn a_barred_standby_takes_nothing_over() -> anyhow::Result<()> {
    let data = blob(DISCOVERY_BLOCK_BYTES as usize + 16 * MIB as usize);
    let slow = Node::new(&data, 0xA1, |s| s.throttled(SLOW))?;
    let standby = Node::new(&data, 0xB2, |s| s.throttled(FAST))?.covering(cov(2, &[0]));
    let lanes = lanes_of(&[&slow, &standby])?;
    let (root, total) = (*blake3::hash(&data).as_bytes(), data.len() as u64);
    let (store, _dir) = fresh_store(root, total);
    admit_prefix(&store, &data, 0, DISCOVERY_BLOCK_BYTES).await?;
    let holders = vec![
        holder_of(&lanes, 0xA1)?,
        crate::Holder {
            discovered_holder: true,
            ..standby_of(&lanes, 0xB2)?
        },
    ];
    let provider = Watched::new(&lanes);
    let run = Run {
        covered_only: true,
        ..Run::below(TARGET, holders, 4)
    };
    fetch_into(&store, &data, &provider, run).await?;
    assert!(provider.faults().is_empty(), "{:?}", provider.faults());
    assert!(standby.source.opened_ranges().is_empty());
    Ok(())
}

/// A source that fetches many short ranges is judged on all of them together.
#[tokio::test(start_paused = true)]
async fn short_ranges_make_one_speed() -> anyhow::Result<()> {
    let data = blob(40 * MIB as usize);
    let (root, total) = (*blake3::hash(&data).as_bytes(), data.len() as u64);
    let (store, _dir) = fresh_store(root, total);
    // Ten holes of 2 MiB, each 10 s of work at the slow source's speed.
    for hole in 0..10 {
        admit_prefix(&store, &data, (4 * hole + 2) * MIB, 2 * MIB).await?;
    }
    let slow = Node::new(&data, 0xA1, |s| s.throttled(SLOW))?;
    let standby = Node::new(&data, 0xB2, |s| s.throttled(FAST))?;
    let lanes = lanes_of(&[&slow, &standby])?;
    let holders = vec![holder_of(&lanes, 0xA1)?, standby_of(&lanes, 0xB2)?];
    let provider = Watched::new(&lanes);
    let run = Run::below(TARGET, holders, 4);
    let took = fetch_into(&store, &data, &provider, run).await?;
    assert!(took < Duration::from_mins(1), "the fetch took {took:?}");
    assert_eq!(provider.causes(0xA1), [Cause::BelowTarget]);
    Ok(())
}

/// The source that should take over cannot be reached: the one that gave way
/// goes on, and gives way no second time.
#[tokio::test(start_paused = true)]
async fn a_source_that_gave_way_resumes_when_the_other_cannot_start() -> anyhow::Result<()> {
    let data = blob(16 * MIB as usize);
    let slow = Node::new(&data, 0xA1, |s| s.throttled(SLOW))?;
    let dead = Node::new(&data, 0xB2, |s| s)?;
    let lanes = lanes_of(&[&slow, &dead])?;
    let holders = vec![holder_of(&lanes, 0xA1)?, standby_of(&lanes, 0xB2)?];
    let provider = Watched::new(&lanes).with_dead(0xB2);
    fetch(&data, &provider, Run::below(TARGET, holders, 4)).await?;
    assert_eq!(slow.source.opened_ranges().len(), 2);
    assert_eq!(provider.causes(0xA1), [Cause::BelowTarget]);
    Ok(())
}

/// What is logged at info and above until the guard drops.
fn info_logged() -> (CapturedLog, tracing::subscriber::DefaultGuard) {
    let log = CapturedLog::default();
    let sink = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::INFO)
        .with_ansi(false)
        .with_writer(move || sink.clone())
        .finish();
    (log, tracing::subscriber::set_default(subscriber))
}

/// Run `fetch` and return what it logs at info and above.
async fn info_log(fetch: impl Future<Output = anyhow::Result<Duration>>) -> anyhow::Result<String> {
    let (log, _guard) = info_logged();
    fetch.await?;
    Ok(log.text())
}

/// The lines of `log` that hold `message`.
fn count(log: &str, message: &str) -> usize {
    log.lines().filter(|line| line.contains(message)).count()
}

/// The log of a fetch names each move below the target once, at info, and
/// warns of none: the source is not at fault.
#[tokio::test(start_paused = true)]
async fn a_move_below_the_target_is_logged_at_info() -> anyhow::Result<()> {
    let data = blob(16 * MIB as usize);
    let slow = Node::new(&data, 0xA1, |s| s.throttled(SLOW))?;
    let slower = Node::new(&data, 0xB2, |s| s.throttled(4 * SLOW))?;
    let lanes = lanes_of(&[&slow, &slower])?;
    let holders = vec![holder_of(&lanes, 0xA1)?, standby_of(&lanes, 0xB2)?];
    let provider = Watched::new(&lanes);
    let log = info_log(fetch(&data, &provider, Run::below(TARGET, holders, 4))).await?;
    assert_eq!(count(&log, "gives its work to another source"), 2, "{log}");
    assert_eq!(count(&log, "may take it again"), 1, "{log}");
    assert_eq!(count(&log, " WARN "), 0, "{log}");
    Ok(())
}

/// A source with two streams gives way as one: both stop, the move is
/// recorded and logged once, and no log line calls it a fault.
#[tokio::test(start_paused = true)]
async fn a_source_with_two_streams_gives_way_once() -> anyhow::Result<()> {
    let data = blob(24 * MIB as usize);
    let (root, total) = (*blake3::hash(&data).as_bytes(), data.len() as u64);
    // The pace sets which of the two streams ends first.
    for millis in [71, 80, 89, 97] {
        let (store, _dir) = fresh_store(root, total);
        admit_prefix(&store, &data, 10 * MIB, 4 * MIB).await?;
        let pace = Duration::from_millis(millis);
        let slow = Node::new(&data, 0xA1, |s| s.throttled(pace))?;
        let standby = Node::new(&data, 0xB2, |s| s.throttled(FAST))?;
        let (widen, _granted) = counting_widen(1);
        let mut wide = slow.lane();
        wide.widen = Some(widen);
        let lanes = StaticSources::new(vec![wide, standby.lane()])?;
        let holders = vec![holder_of(&lanes, 0xA1)?, standby_of(&lanes, 0xB2)?];
        let provider = Watched::new(&lanes);
        let run = Run::below(TARGET, holders, 1);
        let log = info_log(fetch_into(&store, &data, &provider, run)).await?;
        assert_eq!(slow.source.opened_ranges().len(), 2, "one stream per hole");
        assert_eq!(slow.source.stopped_pulls(), 2);
        assert_eq!(provider.causes(0xA1), [Cause::BelowTarget], "{millis} ms");
        assert_eq!(count(&log, "gives its work to another source"), 1, "{log}");
        assert_eq!(count(&log, "fault"), 0, "{log}");
    }
    Ok(())
}

/// A source that could start counts as a taker only when the loop would start
/// it: a standby beside no other source, and unless it is known to be no
/// faster than the slow one.
#[tokio::test(start_paused = true)]
async fn a_standby_counts_as_a_taker_only_when_it_would_start() -> anyhow::Result<()> {
    const HALF: u64 = MIB / 2;
    let total = 3 * decdn_protocol::DISCOVERY_BLOCK_BYTES;
    let data = blob(1);
    let nodes = [0xA1, 0xB2, 0xC3].map(|byte| Node::new(&data, byte, |s| s));
    let [slow, origin, standby] = nodes;
    let lanes = lanes_of(&[&slow?, &origin?, &standby?])?;
    let origin = crate::Holder {
        role: crate::SourceRole::Origin,
        ..holder_of(&lanes, 0xB2)?
    };
    let holders = vec![holder_of(&lanes, 0xA1)?, origin, standby_of(&lanes, 0xC3)?];
    let sources = SourceSet::new(&lanes, [0; 32], Arc::default(), holders);
    let [a, b, c] = [0xA1, 0xB2, 0xC3].map(Address::repeat_byte);
    // Whether the slower origin waits beside the slow node, the standby's speed
    // when it is known, and whether the standby can take over.
    for (beside, speed, takes) in [
        (false, None, true),
        (false, Some(2 * MIB), true),
        (false, Some(HALF), false),
        (true, None, false),
    ] {
        let (mut work, ..) = slow_victim_work(1, Duration::from_secs(40), None).await;
        work.alive = vec![true, beside, false];
        work.last_resort = vec![false, true, false];
        work.providers = [a, b, c].map(Some).to_vec();
        for (lane, speed) in [(1, Some(HALF)), (2, speed)] {
            if let (Some(pace), Some(speed)) = (work.paces.get_mut(lane), speed) {
                (pace.time, pace.bytes) = (Duration::from_secs(1), speed);
            }
        }
        let runner = work
            .sole_runner(total)
            .ok_or_else(|| anyhow::anyhow!("the slow node runs alone"))?;
        let mut busy = HashSet::from([a]);
        if beside {
            busy.insert(b);
        }
        let found = super::super::has_taker(
            &sources,
            &work,
            &runner,
            (&busy, &HashSet::from([a])),
            (Instant::now(), U256::ZERO, total),
        );
        assert_eq!(found, takes, "beside {beside}, speed {speed:?}");
    }
    Ok(())
}

/// An origin that waits takes nothing while a node other than the slow one
/// could, so it is no taker then, even when that node is known to be slower.
#[tokio::test(start_paused = true)]
async fn a_waiting_origin_is_no_taker_beside_another_node() -> anyhow::Result<()> {
    let total = 3 * decdn_protocol::DISCOVERY_BLOCK_BYTES;
    for node_waits in [true, false] {
        let (mut work, ..) = slow_victim_work(1, Duration::from_secs(40), None).await;
        work.alive = vec![true, node_waits, true];
        work.last_resort = vec![false, false, true];
        if let Some(pace) = work.paces.get_mut(1) {
            (pace.time, pace.bytes) = (Duration::from_secs(1), MIB / 2);
        }
        let runner = work
            .sole_runner(total)
            .ok_or_else(|| anyhow::anyhow!("the slow node runs alone"))?;
        assert_eq!(work.has_waiting_taker(&runner, total), !node_waits);
    }
    Ok(())
}

/// A source that can join a slow one takes no work from it: the two together
/// are faster than either. So a node that returns from a cooldown, one that
/// arrives late, one that waits for a stream, and one whose lane is being built
/// while the lane cap is full, all leave the slow source its work.
#[tokio::test(start_paused = true)]
async fn a_source_that_can_join_takes_no_work_over() -> anyhow::Result<()> {
    let data = blob(32 * MIB as usize);
    let start = |after| Instant::now() + Duration::from_secs(after);
    let mut slower = Vec::new();
    for case in ["cooled", "late", "no stream", "build"] {
        let slow = Node::new(&data, 0xA1, |s| s.throttled(SLOW))?;
        let other = Node::new(&data, 0xB2, |s| {
            // As fast as the other, so neither is a gain to take over from.
            let s = s.throttled(SLOW);
            if case == "no stream" {
                s.refusing_open(0, || anyhow::anyhow!("scripted refusal"))
            } else {
                s
            }
        })?;
        let dead = Node::new(&data, 0xD4, |s| s)?;
        let free_at = start(45);
        let mut lane = other.lane();
        if case == "no stream" {
            let grow = move |_| Instant::now() >= free_at;
            lane.widen = Some(super::super::LaneWiden::new(grow, || ()));
        }
        let lanes = StaticSources::new(vec![slow.lane(), lane, dead.lane()])?;
        let (a, b) = (holder_of(&lanes, 0xA1)?, holder_of(&lanes, 0xB2)?);
        let mut provider = Watched::new(&lanes);
        let mut run = Run::below(TARGET, vec![a], 4);
        match case {
            "cooled" => run.health.hold(b.provider, start(45)),
            "build" => {
                // It starts to build before the other node is back.
                let dead = holder_of(&lanes, 0xD4)?;
                run.health.hold(dead.provider, start(25));
                run.health.hold(b.provider, start(28));
                run.holders.push(dead);
                run.lanes = 2;
                provider = provider.with_dead(0xD4);
            }
            _ => {}
        }
        if case == "late" {
            provider = provider.with_late(Duration::from_secs(45), b);
        } else {
            run.holders.push(b);
        }
        let started = Instant::now();
        let took = fetch(&data, &provider, run).await?;
        // Each alone needs 164 s for the whole blob. Once one of them has
        // nothing left to take, it may take the other's last bytes.
        let early = |&(who, _, at): &(u8, Cause, Instant)| {
            who == 0xA1 && at.duration_since(started) < Duration::from_secs(75)
        };
        if provider.faults().iter().any(early) || took > Duration::from_secs(130) {
            slower.push((case, provider.causes(0xA1), took));
        }
    }
    assert!(slower.is_empty(), "{slower:?}");
    Ok(())
}

/// A source that rests is let go once the one that has the work runs at no more
/// than a quarter of its speed, though the whole run reaches the target: the
/// faster one then relieves the slow one. Each rests at most once, so this
/// ends.
#[tokio::test(start_paused = true)]
async fn a_source_that_rests_relieves_a_much_slower_one() -> anyhow::Result<()> {
    let data = blob(64 * MIB as usize);
    // 800 KiB/s and 100 KiB/s.
    let first = Node::new(&data, 0xA1, |s| s.throttled(SLOW / 4))?;
    let standby = Node::new(&data, 0xB2, |s| s.throttled(SLOW * 2))?;
    let lanes = lanes_of(&[&first, &standby])?;
    let holders = vec![holder_of(&lanes, 0xA1)?, standby_of(&lanes, 0xB2)?];
    let provider = Watched::new(&lanes);
    let demand = crate::RunDemand::default();
    let run = Run {
        demand: Some(&demand),
        ..Run::below(TARGET, holders, 4)
    };
    let siblings = async {
        loop {
            tokio::time::sleep(Duration::from_secs(1)).await;
            if !provider.faults().is_empty() {
                demand.speed.record(2 * TARGET);
            }
        }
    };
    let took = tokio::select! {
        took = fetch(&data, &provider, run) => took?,
        never = siblings => never,
    };
    assert_eq!(provider.causes(0xA1), [Cause::BelowTarget]);
    assert_eq!(provider.causes(0xB2), [Cause::Stalled]);
    assert_eq!(first.source.opened_ranges().len(), 2);
    assert_eq!(standby.source.opened_ranges().len(), 1);
    assert!(took < Duration::from_secs(140), "the fetch took {took:?}");
    Ok(())
}

/// A source whose last start failed is no taker, even when the lane cap is all
/// that keeps it from starting: nothing says that its next start works, and the
/// slow source gives way only once.
#[tokio::test(start_paused = true)]
async fn a_source_whose_last_start_failed_is_no_taker() -> anyhow::Result<()> {
    let total = 3 * decdn_protocol::DISCOVERY_BLOCK_BYTES;
    let data = blob(1);
    let (slow, other) = (
        Node::new(&data, 0xA1, |s| s)?,
        Node::new(&data, 0xB2, |s| s)?,
    );
    let lanes = lanes_of(&[&slow, &other])?;
    let mut sources = SourceSet::new(&lanes, [0; 32], Arc::default(), lanes.holders());
    let [a, b] = [0xA1, 0xB2].map(Address::repeat_byte);
    let (mut work, ..) = slow_victim_work(1, Duration::from_secs(40), None).await;
    work.alive = vec![true, false, false];
    let runner = work
        .sole_runner(total)
        .ok_or_else(|| anyhow::anyhow!("the slow node runs alone"))?;
    let slow = HashSet::from([a]);
    let now = Instant::now();
    let found = |sources: &SourceSet<'_, _>| {
        super::super::has_taker(
            sources,
            &work,
            &runner,
            (&slow, &slow),
            (now, U256::ZERO, total),
        )
    };
    assert!(found(&sources));
    sources.start_refused(b, now);
    assert!(!found(&sources), "it may be refused again");
    sources.start_taken(b);
    assert!(found(&sources));
    Ok(())
}

/// A lane that a credential swap retires as it gives way ends as retired, not
/// as too slow: it goes on under the new capability.
#[tokio::test(start_paused = true)]
async fn a_swap_during_a_handover_retires_the_lane() -> anyhow::Result<()> {
    let data = blob(24 * MIB as usize);
    let slow = Node::new(&data, 0xA1, |s| s.throttled(SLOW))?;
    let standby = Node::new(&data, 0xB2, |s| s.throttled(FAST))?;
    let (old, key) = {
        let key = alloy::signers::local::PrivateKeySigner::random();
        (delegate_key(key.clone(), 1 << 40), key)
    };
    let credentials = slot_for(&old, Duration::ZERO);
    let lanes = [&slow, &standby].map(|node| {
        let lane = node.lane();
        if let Ok(mut ctx) = lane.ctx.lock() {
            ctx.pool_id = old.capability.capability.pool_id;
            ctx.client_signer = Arc::clone(&old.signer);
            ctx.capability = Some(old.capability.clone());
        }
        lane
    });
    let lanes = StaticSources::new(lanes.into())?;
    let holders = vec![holder_of(&lanes, 0xA1)?, standby_of(&lanes, 0xB2)?];
    let provider = Watched::new(&lanes);
    let run = Run {
        credentials: Some(&credentials),
        ..Run::below(TARGET, holders, 4)
    };
    let (log, _guard) = info_logged();
    let started = Instant::now();
    let swap = async {
        while count(&log.text(), "gives its work to another source") == 0 {
            anyhow::ensure!(started.elapsed() < Duration::from_secs(200), "no handover");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let new = delegate_key(key, 1 << 41);
        credentials.swap(new.signer, new.capability)?;
        Ok(())
    };
    let (fetched, swapped) = tokio::join!(fetch(&data, &provider, run), swap);
    fetched?;
    swapped?;
    assert!(provider.faults().is_empty(), "{:?}", provider.faults());
    assert_eq!(slow.source.stopped_pulls(), 1);
    assert_eq!(standby.source.opened_ranges().len(), 1);
    Ok(())
}

/// A fast source serves its first range and then resets every stream after a
/// few bytes. It keeps its speed, but takes nothing over from the steady slower
/// one, which so never cools: the fetch takes no longer than that one needs
/// alone.
#[tokio::test(start_paused = true)]
async fn a_source_that_keeps_failing_takes_nothing_over() -> anyhow::Result<()> {
    let data = blob(40 * MIB as usize);
    let steady = Node::new(&data, 0xA1, |s| s.throttled(SLOW))?;
    let breaks = Node::new(&data, 0xB2, |s| {
        s.throttled(FAST)
            .with_fault_after(128 * 1024, || anyhow::anyhow!("scripted reset"))
            .faulting_from(1)
    })?;
    let lanes = lanes_of(&[&steady, &breaks])?;
    let provider = Watched::new(&lanes);
    let took = fetch(&data, &provider, Run::over(lanes.holders(), 2)).await?;
    assert!(
        provider.causes(0xA1).is_empty(),
        "{:?}",
        provider.causes(0xA1)
    );
    assert!(provider.causes(0xB2).len() > 3);
    // The steady one alone needs 103 s for its half.
    assert!(took < Duration::from_secs(105), "the fetch took {took:?}");
    Ok(())
}

/// One reset does not count for long: the fast source completes its next
/// range, however short, and then takes over from the slow one.
#[tokio::test(start_paused = true)]
async fn a_source_that_served_since_its_fault_takes_over() -> anyhow::Result<()> {
    let data = blob(24 * MIB as usize);
    let (root, total) = (*blake3::hash(&data).as_bytes(), data.len() as u64);
    let (store, _dir) = fresh_store(root, total);
    // The slow source takes the first 12 MiB, and the fast one two short ranges.
    admit_prefix(&store, &data, 12 * MIB, 4 * MIB).await?;
    admit_prefix(&store, &data, 18 * MIB, 4 * MIB).await?;
    let slow = Node::new(&data, 0xA1, |s| s.throttled(4 * SLOW))?;
    let fast = Node::new(&data, 0xB2, |s| {
        s.throttled(FAST)
            .fault_once_after(128 * 1024, || anyhow::anyhow!("scripted reset"))
            .faulting_from(1)
    })?;
    let lanes = lanes_of(&[&slow, &fast])?;
    let provider = Watched::new(&lanes);
    let run = Run::over(lanes.holders(), 2);
    let took = fetch_into(&store, &data, &provider, run).await?;
    assert_eq!(provider.causes(0xB2).len(), 1);
    assert_eq!(provider.causes(0xA1), [Cause::Stalled]);
    assert!(took < Duration::from_secs(45), "the fetch took {took:?}");
    Ok(())
}

/// Two sources reach the target together. One breaks for a moment, and the
/// other, below the target by itself, is no lone source yet: no standby and no
/// origin starts for it.
#[tokio::test(start_paused = true)]
async fn a_short_fault_of_one_source_starts_no_standby_for_the_other() -> anyhow::Result<()> {
    let data = blob(64 * MIB as usize);
    for role in [crate::SourceRole::Standby, crate::SourceRole::Origin] {
        // About 600 KiB/s each.
        let pace = SLOW / 3;
        let one = Node::new(&data, 0xA1, |s| s.throttled(pace))?;
        let breaks = Node::new(&data, 0xB2, |s| {
            s.throttled(pace)
                .fault_once_after(22 * MIB as usize, || anyhow::anyhow!("scripted reset"))
        })?;
        let last = Node::new(&data, 0xC3, |s| s.throttled(FAST))?;
        let lanes = lanes_of(&[&one, &breaks, &last])?;
        let holders = vec![
            holder_of(&lanes, 0xA1)?,
            holder_of(&lanes, 0xB2)?,
            crate::Holder {
                role,
                ..holder_of(&lanes, 0xC3)?
            },
        ];
        let provider = Watched::new(&lanes);
        fetch(&data, &provider, Run::below(TARGET, holders, 4)).await?;
        assert!(last.source.opened_ranges().is_empty(), "{role:?} started");
        assert!(provider.causes(0xA1).is_empty(), "{role:?}");
        assert_eq!(provider.causes(0xB2).len(), 1, "{role:?}");
    }
    Ok(())
}

/// Once the other source is gone for good, the lone one below the target has
/// 30 s before a standby takes over. What the lost one tries in vain
/// meanwhile does not count as company, nor do the few bytes it serves before
/// each further reset.
#[tokio::test(start_paused = true)]
async fn a_standby_waits_until_the_slow_source_was_alone_for_a_while() -> anyhow::Result<()> {
    let data = blob(96 * MIB as usize);
    let pace = SLOW / 3;
    for refuses in [true, false] {
        let one = Node::new(&data, 0xA1, |s| s.throttled(pace))?;
        let lost = Node::new(&data, 0xB2, |s| {
            if refuses {
                s.throttled(pace)
                    .with_fault_after(22 * MIB as usize, || anyhow::anyhow!("scripted reset"))
                    .refusing_opens_from(1, || anyhow::anyhow!("scripted refusal"))
            } else {
                s.throttled(FAST)
                    .with_fault_after(128 * 1024, || anyhow::anyhow!("scripted reset"))
                    .faulting_from(1)
            }
        })?;
        let standby = Node::new(&data, 0xC3, |s| s.throttled(FAST))?;
        let lanes = lanes_of(&[&one, &lost, &standby])?;
        let holders = vec![
            holder_of(&lanes, 0xA1)?,
            holder_of(&lanes, 0xB2)?,
            standby_of(&lanes, 0xC3)?,
        ];
        let provider = Watched::new(&lanes);
        fetch(&data, &provider, Run::below(TARGET, holders, 4)).await?;
        let first = |who| {
            let faults = provider.faults();
            faults.iter().find(|f| f.0 == who).map(|&(.., at)| at)
        };
        let alone = first(0xA1)
            .zip(first(0xB2))
            .map(|(a, b)| a.duration_since(b));
        assert!(
            alone.is_some_and(|alone| (30..36).contains(&alone.as_secs())),
            "gave way after {alone:?}, {refuses}"
        );
        assert_eq!(provider.causes(0xA1), [Cause::BelowTarget]);
        assert!(!standby.source.opened_ranges().is_empty());
    }
    Ok(())
}

/// A source that rests cannot start beside the one that runs when that one has
/// the only lane: it is not let go, and no log line says that it may start.
#[tokio::test(start_paused = true)]
async fn a_source_that_rests_waits_for_a_free_lane() -> anyhow::Result<()> {
    let data = blob(48 * MIB as usize);
    for (role, lanes_allowed, back) in [
        (crate::SourceRole::Node, 1, 0),
        (crate::SourceRole::Standby, 4, 0),
        (crate::SourceRole::Node, 4, 1),
    ] {
        let first = Node::new(&data, 0xA1, |s| s.throttled(SLOW / 4))?;
        let second = Node::new(&data, 0xB2, |s| s.throttled(SLOW * 2))?;
        let lanes = lanes_of(&[&first, &second])?;
        let holders = vec![
            crate::Holder {
                role,
                rank: -1.0,
                ..holder_of(&lanes, 0xA1)?
            },
            standby_of(&lanes, 0xB2)?,
        ];
        let provider = Watched::new(&lanes);
        let demand = crate::RunDemand::default();
        let run = Run {
            demand: Some(&demand),
            ..Run::below(TARGET, holders, lanes_allowed)
        };
        // The whole run reaches the target once the first source gave way.
        let siblings = async {
            loop {
                tokio::time::sleep(Duration::from_secs(1)).await;
                if !provider.faults().is_empty() {
                    demand.speed.record(2 * TARGET);
                }
            }
        };
        let fetched = async {
            tokio::select! {
                took = fetch(&data, &provider, run) => took,
                never = siblings => never,
            }
        };
        let log = info_log(fetched).await?;
        assert_eq!(provider.causes(0xA1), [Cause::BelowTarget], "{role:?}");
        let case = format!("{role:?} with {lanes_allowed} lanes");
        assert_eq!(count(&log, "may take it again"), back, "{case}");
        assert_eq!(first.source.opened_ranges().len(), 1 + back, "{case}");
    }
    Ok(())
}

/// A source that delivered before it gave way cools for the shortest time
/// however often that happened, as one that stalls does: another blob may have
/// no other source.
#[tokio::test(start_paused = true)]
async fn a_slow_source_never_cools_for_longer() -> anyhow::Result<()> {
    let data = blob(24 * MIB as usize);
    let health = Arc::new(PeerHealth::default());
    for round in 0..3 {
        let fast = Node::new(&data, 0xA1, |s| s.throttled(FAST))?;
        let slow = Node::new(&data, 0xB2, |s| s.throttled(SLOW))?;
        let lanes = lanes_of(&[&fast, &slow])?;
        let provider = Watched::new(&lanes);
        let run = Run {
            health: Arc::clone(&health),
            ..Run::over(lanes.holders(), 2)
        };
        fetch(&data, &provider, run).await?;
        assert_eq!(provider.causes(0xB2), [Cause::Stalled], "{round}");
        let cools = health.health(Address::repeat_byte(0xB2));
        assert!(
            matches!(cools, Health::Cooling { streak: 1, .. }),
            "{round}: {cools:?}"
        );
        tokio::time::sleep(Duration::from_mins(2)).await;
    }
    Ok(())
}

/// A slow source that was alone for only a moment keeps its work from a standby
/// and from an origin, but not from an ordinary node that no free lane is left
/// for: the fetch uses that one beside the others anyway.
#[tokio::test(start_paused = true)]
async fn only_a_last_choice_waits_until_the_slow_source_was_alone() -> anyhow::Result<()> {
    let total = 3 * DISCOVERY_BLOCK_BYTES;
    let data = blob(1);
    let (slow, other) = (
        Node::new(&data, 0xA1, |s| s)?,
        Node::new(&data, 0xB2, |s| s)?,
    );
    let lanes = lanes_of(&[&slow, &other])?;
    let (mut work, ..) = slow_victim_work(1, Duration::from_secs(40), None).await;
    work.alive = vec![true, false, false];
    let mut runner = work
        .sole_runner(total)
        .ok_or_else(|| anyhow::anyhow!("the slow node runs alone"))?;
    assert!(runner.long_alone);
    let busy = HashSet::from([Address::repeat_byte(0xA1)]);
    for (role, waits) in [
        (crate::SourceRole::Node, false),
        (crate::SourceRole::Standby, true),
        (crate::SourceRole::Origin, true),
    ] {
        let other = crate::Holder {
            role,
            ..holder_of(&lanes, 0xB2)?
        };
        let holders = vec![holder_of(&lanes, 0xA1)?, other];
        let sources = SourceSet::new(&lanes, [0; 32], Arc::default(), holders);
        for long_alone in [true, false] {
            runner.long_alone = long_alone;
            let at = (Instant::now(), U256::ZERO, total);
            let found = super::super::has_taker(&sources, &work, &runner, (&busy, &busy), at);
            assert_eq!(found, long_alone || !waits, "{role:?}, {long_alone}");
        }
    }
    Ok(())
}
