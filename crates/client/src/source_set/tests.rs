use super::{DISCOVERY_BASE, Holder, NoAffordableSource, SourceProvider, SourceSet};
use crate::fault::{Fault, LaneBuildFault};
use crate::health::{COOL_BASE, PeerHealth};
use crate::source::{ScriptedSource, SourceFuture, ctx_with};
use crate::streamer::StreamCandidate;
use crate::{Cumulative, LaneLease, PoolLedger};
use alloy::primitives::{Address, U256};
use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use tokio::time::{Duration, Instant};

const A: Address = Address::repeat_byte(0xA1);
const B: Address = Address::repeat_byte(0xB2);

fn holder(provider: Address, rtt_ms: f64) -> Holder {
    Holder {
        provider,
        coverage: None,
        rank: rtt_ms,
        discovered_holder: true,
        role: crate::SourceRole::Node,
    }
}

/// A provider discovery did not report as a holder: a pull-through target.
fn non_holder(provider: Address, rtt_ms: f64) -> Holder {
    Holder {
        discovered_holder: false,
        ..holder(provider, rtt_ms)
    }
}

struct FakeProvider {
    discover: Mutex<Vec<anyhow::Result<Vec<Holder>>>>,
    faults: Mutex<Vec<Address>>,
    /// What `on_outcome` answers a fault with.
    action: super::OutcomeAction,
}

impl SourceProvider for FakeProvider {
    type Source = ScriptedSource;
    fn discover(&self, _hash: [u8; 32]) -> SourceFuture<'_, Vec<Holder>> {
        let next = self
            .discover
            .lock()
            .ok()
            .and_then(|mut d| d.pop())
            .unwrap_or_else(|| Ok(Vec::new()));
        Box::pin(async move { next })
    }
    fn connect<'a>(
        &'a self,
        _holder: &'a Holder,
        _ended: &'a tokio_util::sync::CancellationToken,
    ) -> SourceFuture<'a, StreamCandidate<ScriptedSource>> {
        Box::pin(async { anyhow::bail!("tests call lane_built directly") })
    }
    fn on_outcome(&self, holder: &Holder, outcome: super::LaneOutcome<'_>) -> super::OutcomeAction {
        if let super::LaneOutcome::Failed { verdict, .. } = outcome
            && verdict.cause.blames_source()
            && let Ok(mut f) = self.faults.lock()
        {
            f.push(holder.provider);
        }
        self.action
    }
}

fn provider(discover: Vec<anyhow::Result<Vec<Holder>>>) -> FakeProvider {
    FakeProvider {
        discover: Mutex::new(discover),
        faults: Mutex::new(Vec::new()),
        action: super::OutcomeAction::Keep,
    }
}

/// A provider that drops a faulted source takes it out of the fetch at once,
/// instead of cooling it for another try. A fetch whose every source was
/// dropped looks for others first, and ends `NoSourceHasBlob` once a
/// discovery finds none. A non-source fault (a funding refusal) keeps the
/// source whatever the provider answers.
#[test]
fn a_dropped_source_leaves_the_fetch() -> anyhow::Result<()> {
    let p = FakeProvider {
        action: super::OutcomeAction::Drop,
        ..provider(vec![])
    };
    let mut set = SourceSet::new(
        &p,
        [0; 32],
        Arc::default(),
        vec![holder(A, 10.0), holder(B, 20.0)],
    );
    let now = Instant::now();
    let dead = anyhow::anyhow!("connection lost");
    assert_eq!(
        set.record_fault(A, &dead, None, now, U256::ZERO),
        Fault::Source
    );
    assert!(set.dropped.contains(&A));
    // Long past any cooldown, so only the drop keeps A out.
    let later = now + Duration::from_secs(3600);
    assert!(
        set.next_to_start(later, U256::ZERO, &HashSet::new())
            .is_some_and(|h| h.provider == B),
        "a dropped source never starts again"
    );
    let unfunded = anyhow::Error::new(crate::UpstreamRefused::mid_stream(
        decdn_protocol::client::StreamError::Unfunded,
    ));
    assert_eq!(
        set.record_fault(B, &unfunded, None, now, U256::ZERO),
        Fault::Unaffordable
    );
    assert!(
        !set.dropped.contains(&B),
        "only a source fault drops a source"
    );
    set.record_fault(B, &dead, None, now, U256::ZERO);
    assert!(
        set.exhausted(U256::ZERO, false).is_none(),
        "the fetch looks for other sources before it ends"
    );
    set.discovery_done(Ok(Vec::new()), now, U256::ZERO);
    let err = set
        .exhausted(U256::ZERO, false)
        .ok_or_else(|| anyhow::anyhow!("every source was dropped"))?;
    anyhow::ensure!(
        err.downcast_ref::<super::NoSourceHasBlob>().is_some(),
        "{err:#}"
    );
    Ok(())
}

/// A decline takes the set's own handling whatever the provider asks: a
/// provider that drops every faulted source still sees a fetch that every
/// node refused on this machine's clock end naming the clock, not
/// `NoSourceHasBlob`.
#[test]
fn a_decline_wins_over_a_providers_drop() -> anyhow::Result<()> {
    let p = FakeProvider {
        action: super::OutcomeAction::Drop,
        ..provider(vec![])
    };
    let mut set = SourceSet::new(
        &p,
        [0; 32],
        Arc::default(),
        vec![holder(A, 10.0), holder(B, 20.0)],
    );
    let skewed = || anyhow::Error::new(crate::UpstreamTimestampRejected { label: None });
    let now = Instant::now();
    set.record_fault(A, &skewed(), None, now, U256::ZERO);
    set.record_fault(B, &skewed(), None, now, U256::ZERO);
    assert!(set.dropped.is_empty(), "a decline drops nothing");
    let err = set
        .exhausted(U256::ZERO, false)
        .ok_or_else(|| anyhow::anyhow!("every source declined"))?;
    assert_eq!(
        err.downcast_ref::<super::NoNodeWillServe>()
            .map(|stop| stop.reasons.clone()),
        Some(vec![super::DeclineReason::ClockSkew]),
        "{err:#}"
    );
    Ok(())
}

/// A provider that holds a faulted source keeps it in the fetch, off for
/// exactly the wait it set, with no fault counted: its cooldown streak stays
/// at zero, so the next fault it raises cools it from the base again.
#[test]
fn a_held_source_waits_its_providers_hold_with_no_fault_counted() {
    let wait = Duration::from_millis(250);
    let p = FakeProvider {
        action: super::OutcomeAction::Hold(wait),
        ..provider(vec![])
    };
    let health = Arc::new(PeerHealth::default());
    let mut set = SourceSet::new(&p, [0; 32], Arc::clone(&health), vec![holder(A, 10.0)]);
    let now = Instant::now();
    let refused = anyhow::Error::new(crate::UpstreamRefused::at_admission(
        decdn_protocol::client::StreamError::NotFound,
    ));
    assert_eq!(
        set.record_fault(A, &refused, None, now, U256::ZERO),
        Fault::Source
    );
    assert!(!set.dropped.contains(&A));
    assert_eq!(health.cooling_until(A, now), Some(now + wait));
    assert_eq!(
        health.health(A),
        crate::health::Health::Held {
            until: now + wait,
            streak: 0
        }
    );
    assert!(
        set.next_to_start(now + wait, U256::ZERO, &HashSet::new())
            .is_some_and(|h| h.provider == A),
        "the held source starts again once its hold ends"
    );
}

/// In a covered-only set no holder pulls through, so a partial holder can
/// serve none of the work its coverage leaves out. Once only such work is
/// left and a discovery found no other source, the fetch ends
/// `NoSourceHasBlob` rather than waiting for a pull-through bar to lapse.
#[test]
fn a_covered_only_set_ends_when_no_holder_covers_the_rest() -> anyhow::Result<()> {
    let p = provider(vec![]);
    let mut set =
        SourceSet::new(&p, [0; 32], Arc::default(), vec![partial(A, 10.0, &[0])]).covered_only();
    let now = Instant::now();
    assert!(
        set.exhausted(U256::ZERO, true).is_none(),
        "the fetch looks for other sources first"
    );
    set.discovery_done(Ok(Vec::new()), now, U256::ZERO);
    let err = set
        .exhausted(U256::ZERO, true)
        .ok_or_else(|| anyhow::anyhow!("no holder covers the work left"))?;
    anyhow::ensure!(
        err.downcast_ref::<super::NoSourceHasBlob>().is_some(),
        "{err:#}"
    );
    Ok(())
}

fn candidate() -> anyhow::Result<StreamCandidate<ScriptedSource>> {
    let src = ScriptedSource::new(vec![7u8; 1024])?;
    Ok(StreamCandidate {
        source: src,
        ctx: Arc::new(Mutex::new(ctx_with(0xA1, U256::ZERO))),
        ledger: Arc::new(PoolLedger::new(Cumulative::default())),
        coverage: None,
        lease: LaneLease::new(()),
        widen: None,
    })
}

/// A pushed holder joins the set and leaves the discovery backoff alone.
#[test]
fn holders_arrived_adds_a_holder_without_touching_discovery() {
    let provider = provider(Vec::new());
    let mut set = SourceSet::new(&provider, [0; 32], Arc::default(), vec![holder(A, 10.0)]);
    set.discovery_done(Ok(Vec::new()), Instant::now(), U256::ZERO);
    let backoff = set.discovery.map(|b| b.next_at);
    let looked = set.looked_at;
    let discovered = set.discovered_at;

    set.holders_arrived(vec![holder(B, 20.0)]);

    assert_eq!(set.holders().len(), 2);
    assert!(set.holder(B).is_some());
    assert_eq!(set.discovery.map(|b| b.next_at), backoff);
    assert_eq!(set.looked_at, looked);
    assert_eq!(set.discovered_at, discovered);
}

/// A pushed holder the set already knows updates in place.
#[test]
fn holders_arrived_updates_a_known_holder_in_place() {
    let provider = provider(Vec::new());
    let mut set = SourceSet::new(&provider, [0; 32], Arc::default(), vec![holder(A, 10.0)]);
    set.holders_arrived(vec![holder(A, 4.0)]);
    assert_eq!(set.holders().len(), 1);
    assert_eq!(set.holder(A).map(|h| h.rank), Some(4.0));
}

/// Two lanes on one provider would run two concurrent voucher streams on
/// one `(signer, provider)` watermark, so the static set refuses them.
#[test]
fn two_candidates_for_one_provider_are_refused() -> anyhow::Result<()> {
    let result = super::StaticSources::new(vec![candidate()?, candidate()?]);
    assert!(result.is_err());
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn the_nearest_usable_source_starts_first() {
    let p = provider(vec![]);
    let set = SourceSet::new(
        &p,
        [0; 32],
        Arc::default(),
        vec![holder(B, 30.0), holder(A, 10.0)],
    );
    let now = Instant::now();
    let first = set.next_to_start(now, U256::ZERO, &HashSet::new());
    assert_eq!(first.map(|h| h.provider), Some(A));
    let running = HashSet::from([A]);
    let second = set.next_to_start(now, U256::ZERO, &running);
    assert_eq!(second.map(|h| h.provider), Some(B));
}

#[tokio::test(start_paused = true)]
async fn a_source_fault_cools_the_source_and_reports_it() {
    let p = provider(vec![]);
    let mut set = SourceSet::new(&p, [0; 32], Arc::default(), vec![holder(A, 10.0)]);
    let now = Instant::now();
    let fault = set.record_fault(A, &anyhow::anyhow!("reset"), None, now, U256::ZERO);
    assert_eq!(fault, Fault::Source);
    assert!(
        set.next_to_start(now, U256::ZERO, &HashSet::new())
            .is_none()
    );
    assert_eq!(set.next_wake(now), Some(now + COOL_BASE));
    assert!(
        set.next_to_start(now + COOL_BASE, U256::ZERO, &HashSet::new())
            .is_some()
    );
    assert_eq!(p.faults.lock().map_or_default(|f| f.clone()), vec![A]);
}

#[tokio::test(start_paused = true)]
async fn a_lane_build_error_retries_later_without_cooling_the_source() -> anyhow::Result<()> {
    let p = provider(vec![]);
    let health: Arc<PeerHealth> = Arc::default();
    let mut set = SourceSet::new(&p, [0; 32], Arc::clone(&health), vec![holder(A, 10.0)]);
    let now = Instant::now();
    let err = set
        .lane_built(A, Err(anyhow::anyhow!("rpc timed out")), now)
        .err()
        .ok_or_else(|| anyhow::anyhow!("a failed build must be an error"))?;
    assert!(err.downcast_ref::<LaneBuildFault>().is_some());
    assert!(health.usable(A, now, U256::ZERO));
    assert!(
        set.next_to_start(now, U256::ZERO, &HashSet::new())
            .is_none()
    );
    assert_eq!(set.next_wake(now), Some(now + super::BUILD_RETRY_BASE));
    let later = now + super::BUILD_RETRY_BASE;
    assert!(
        set.next_to_start(later, U256::ZERO, &HashSet::new())
            .is_some()
    );
    let lane = set.lane_built(A, candidate(), later)?;
    assert!(Arc::ptr_eq(
        &lane,
        &set.cached_lane(A)
            .ok_or_else(|| anyhow::anyhow!("cached"))?
    ));
    Ok(())
}

/// The warn threshold is the failure count whose retry wait first reaches
/// the cap, so a build logs at warn exactly once its backoff stops growing.
#[test]
fn the_build_warn_threshold_is_where_the_backoff_reaches_its_cap() {
    let now = Instant::now();
    let mut backoff = super::Backoff::new(now);
    for _ in 1..super::BUILD_RETRY_WARN_AT {
        backoff = backoff.fail(now, super::BUILD_RETRY_BASE, super::BUILD_RETRY_CAP);
    }
    assert!(backoff.next_at - now < super::BUILD_RETRY_CAP);
    backoff = backoff.fail(now, super::BUILD_RETRY_BASE, super::BUILD_RETRY_CAP);
    assert_eq!(backoff.attempts, super::BUILD_RETRY_WARN_AT);
    assert_eq!(backoff.next_at - now, super::BUILD_RETRY_CAP);
}

/// A `tracing_subscriber::fmt` writer that keeps every line it is handed.
#[derive(Clone, Default)]
struct CapturedLog(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for CapturedLog {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// A lane build that keeps failing logs at debug below the backoff cap and
/// at warn from the failure that reaches it, naming the provider, the
/// failures in a row and the fault (#2371).
#[tokio::test(start_paused = true)]
async fn a_lane_build_logs_warn_once_its_backoff_reaches_the_cap() -> anyhow::Result<()> {
    let p = provider(vec![]);
    let mut set = SourceSet::new(&p, [0; 32], Arc::default(), vec![holder(A, 10.0)]);
    let log = CapturedLog::default();
    let sink = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .with_ansi(false)
        .with_writer(move || sink.clone())
        .finish();
    tracing::subscriber::with_default(subscriber, || {
        for _ in 0..super::BUILD_RETRY_WARN_AT {
            let _ = set.lane_built(A, Err(anyhow::anyhow!("rpc timed out")), Instant::now());
        }
    });
    let text = String::from_utf8_lossy(
        &log.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner),
    )
    .into_owned();
    let lines: Vec<&str> = text
        .lines()
        .filter(|l| l.contains("lane build failed"))
        .collect();
    let warn_at = usize::try_from(super::BUILD_RETRY_WARN_AT)?;
    assert_eq!(lines.len(), warn_at, "one line per failure: {text}");
    for (i, line) in lines.iter().enumerate() {
        let failures = i + 1;
        let level = if failures >= warn_at {
            " WARN "
        } else {
            " DEBUG "
        };
        assert!(line.contains(level), "line {i} logs at{level}: {line}");
        assert!(line.contains(&format!("failures={failures}")), "{line}");
        assert!(line.contains(&A.to_string()), "names the provider: {line}");
        assert!(line.contains("rpc timed out"), "names the fault: {line}");
    }
    Ok(())
}

/// A built lane that finds no free stream waits until the time its
/// caller names, and no longer however often it is refused: the wait
/// does not grow like a build's. Only the first refusal since the lane
/// last started reports itself, and a start clears the wait.
#[tokio::test(start_paused = true)]
async fn a_lane_refused_a_stream_waits_a_flat_retry() {
    let p = provider(vec![]);
    let mut set = SourceSet::new(&p, [0; 32], Arc::default(), vec![holder(A, 10.0)]);
    let none_running = HashSet::new();
    let retry = Duration::from_secs(1);
    let mut now = Instant::now();
    for refusal in 0..4 {
        assert_eq!(set.start_refused(A, now + retry), refusal == 0);
        assert!(set.next_to_start(now, U256::ZERO, &none_running).is_none());
        assert_eq!(set.next_wake(now), Some(now + retry));
        now += retry;
        assert!(set.next_to_start(now, U256::ZERO, &none_running).is_some());
    }
    set.start_taken(A);
    assert_eq!(set.next_wake(now), None);
    assert!(
        set.start_refused(A, now + retry),
        "a refusal after a start is the first of a new run"
    );
}

#[tokio::test(start_paused = true)]
async fn a_discovery_error_backs_off_and_keeps_the_known_sources() {
    let p = provider(vec![]);
    let mut set = SourceSet::new(&p, [0; 32], Arc::default(), vec![holder(A, 10.0)]);
    let now = Instant::now();
    set.record_fault(A, &anyhow::anyhow!("reset"), None, now, U256::ZERO);
    assert!(
        set.wants_discovery(now, U256::ZERO, 0, false),
        "starved: A is cooling"
    );
    set.discovery_done(Err(anyhow::anyhow!("registry rpc down")), now, U256::ZERO);
    assert!(set.holder(A).is_some());
    // `uncovered = true` keeps the want alive after A's 2 s cooldown ends,
    // so these two lines test the 5 s discovery backoff alone.
    assert!(!set.wants_discovery(now, U256::ZERO, 0, true));
    assert!(set.wants_discovery(now + DISCOVERY_BASE, U256::ZERO, 0, true));
}

#[tokio::test(start_paused = true)]
async fn discovery_merges_new_holders() {
    let p = provider(vec![]);
    let mut set = SourceSet::new(&p, [0; 32], Arc::default(), vec![holder(A, 10.0)]);
    let now = Instant::now();
    set.discovery_done(Ok(vec![holder(A, 12.0), holder(B, 5.0)]), now, U256::ZERO);
    assert_eq!(
        set.next_to_start(now, U256::ZERO, &HashSet::new())
            .map(|h| h.provider),
        Some(B)
    );
    assert!(set.holder(A).is_some());
}

#[tokio::test(start_paused = true)]
async fn every_source_unaffordable_stops_only_after_a_fresh_discovery() {
    let p = provider(vec![]);
    let mut set = SourceSet::new(
        &p,
        [0; 32],
        Arc::default(),
        vec![holder(A, 10.0), holder(B, 20.0)],
    );
    let now = Instant::now();
    let dep = U256::from(100u64);
    let dry = || {
        anyhow::Error::new(crate::driver::PoolExhausted {
            gap_start: 0,
            gap_len: 1,
        })
    };
    set.record_fault(A, &dry(), None, now, dep);
    set.record_fault(B, &dry(), None, now, dep);
    assert!(
        set.exhausted(dep, false).is_none(),
        "no discovery at this deposit yet"
    );
    assert!(set.wants_discovery(now, dep, 0, false));
    set.discovery_done(Ok(vec![]), now, dep);
    let err = set.exhausted(dep, false);
    assert!(err.is_some_and(|e| e.downcast_ref::<NoAffordableSource>().is_some()));
    assert!(
        set.exhausted(dep + U256::from(1u64), false).is_none(),
        "a top-up revives"
    );
}

fn not_found() -> anyhow::Error {
    anyhow::Error::new(crate::UpstreamRefused::mid_stream(
        decdn_protocol::client::StreamError::NotFound,
    ))
}

/// Record `times` `NotFound` answers from `provider`.
fn say_not_found<P: SourceProvider>(
    set: &mut SourceSet<'_, P>,
    provider: Address,
    times: u32,
    now: Instant,
) {
    for _ in 0..times {
        set.record_fault(provider, &not_found(), None, now, U256::ZERO);
    }
}

#[tokio::test(start_paused = true)]
async fn every_source_saying_not_found_ends_the_item() {
    let p = provider(vec![]);
    let mut set = SourceSet::new(
        &p,
        [0; 32],
        Arc::default(),
        vec![non_holder(A, 10.0), non_holder(B, 20.0)],
    );
    let now = Instant::now();
    say_not_found(&mut set, A, super::ABSENT_AFTER_NOT_FOUND, now);
    assert!(
        set.exhausted(U256::ZERO, false).is_none(),
        "B has not answered"
    );
    say_not_found(&mut set, B, super::ABSENT_AFTER_NOT_FOUND, now);
    assert!(
        set.exhausted(U256::ZERO, false).is_none(),
        "no discovery since the last mark"
    );
    assert!(
        set.wants_discovery(now, U256::ZERO, 0, false),
        "unanimity skips the backoff"
    );
    set.discovery_done(Ok(vec![]), now, U256::ZERO);
    let err = set.exhausted(U256::ZERO, false);
    assert!(err.is_some_and(|e| e.downcast_ref::<super::NoSourceHasBlob>().is_some()));
}

/// An unhealed voucher rejection with no funding reason.
fn rejected(reason: decdn_protocol::client::VoucherRejectReason) -> anyhow::Error {
    anyhow::Error::new(crate::UpstreamVoucherRejected {
        reason,
        bundle: None,
    })
}

/// A holder that rejects this client's vouchers declines the fetch: it is
/// barred for the blob with no peer-store failure stamp, while another
/// holder still starts. Once every holder declined, the item ends at once,
/// with no fresh discovery, naming the reasons collected (ADR 039 §Failure
/// handling).
#[tokio::test(start_paused = true)]
async fn every_holder_declining_ends_the_item_with_its_reasons() -> anyhow::Result<()> {
    use decdn_protocol::client::VoucherRejectReason;
    let p = provider(vec![]);
    let mut set = SourceSet::new(
        &p,
        [0; 32],
        Arc::default(),
        vec![holder(A, 10.0), holder(B, 20.0)],
    );
    let now = Instant::now();
    let fault = set.record_fault(
        A,
        &rejected(VoucherRejectReason::BadSignature),
        None,
        now,
        U256::ZERO,
    );
    assert_eq!(fault, Fault::Source);
    assert!(
        p.faults.lock().is_ok_and(|f| f.is_empty()),
        "no failure stamp"
    );
    let later = now + Duration::from_hours(1);
    assert_eq!(
        set.next_to_start(later, U256::ZERO, &HashSet::new())
            .map(|h| h.provider),
        Some(B),
        "the declining holder never starts again"
    );
    assert!(set.exhausted(U256::ZERO, false).is_none(), "B is left");

    set.record_fault(
        B,
        &rejected(VoucherRejectReason::BadSignature),
        None,
        now,
        U256::ZERO,
    );
    let err = set
        .exhausted(U256::ZERO, false)
        .ok_or_else(|| anyhow::anyhow!("every holder declined"))?;
    let stop = err
        .downcast_ref::<super::NoNodeWillServe>()
        .ok_or_else(|| anyhow::anyhow!("expected NoNodeWillServe, got {err:#}"))?;
    assert_eq!(
        stop.reasons,
        vec![super::DeclineReason::Voucher(
            VoucherRejectReason::BadSignature
        )]
    );
    assert_eq!(
        err.to_string(),
        "no node will serve this: every node rejected this client's vouchers (BadSignature)"
    );
    assert_eq!(crate::classify(&err), Fault::Fatal(crate::FatalScope::Item));
    Ok(())
}

/// A stream quoted above its node's rate ceiling is refused unpaid, and the
/// node leaves the fetch with no failure stamp, as a decline does. Once every
/// holder did, the item ends naming the ceiling.
#[tokio::test(start_paused = true)]
async fn a_rate_above_the_ceiling_leaves_the_fetch() -> anyhow::Result<()> {
    let p = provider(vec![]);
    let mut set = SourceSet::new(
        &p,
        [0; 32],
        Arc::default(),
        vec![holder(A, 10.0), holder(B, 20.0)],
    );
    let now = Instant::now();
    let above = || {
        let ceiling = crate::RateCeiling::quoted(0, 5);
        ceiling
            .admit(6)
            .err()
            .ok_or_else(|| anyhow::anyhow!("6 is above 5"))
    };
    let fault = set.record_fault(A, &above()?, None, now, U256::ZERO);
    assert_eq!(fault, Fault::Source);
    assert!(
        p.faults.lock().is_ok_and(|f| f.is_empty()),
        "no failure stamp"
    );
    let later = now + Duration::from_hours(1);
    assert_eq!(
        set.next_to_start(later, U256::ZERO, &HashSet::new())
            .map(|h| h.provider),
        Some(B)
    );
    set.record_fault(B, &above()?, None, now, U256::ZERO);
    let err = set
        .exhausted(U256::ZERO, false)
        .ok_or_else(|| anyhow::anyhow!("every holder left"))?;
    let stop = err
        .downcast_ref::<super::NoNodeWillServe>()
        .ok_or_else(|| anyhow::anyhow!("expected NoNodeWillServe, got {err:#}"))?;
    assert_eq!(stop.reasons, vec![super::DeclineReason::RateAboveCeiling]);
    assert!(err.to_string().contains("above its rate ceiling"), "{err}");
    Ok(())
}

/// A `Declined` refusal from one holder and a funding refusal from the
/// other: the set is not all-declined, so the funding rule decides.
#[tokio::test(start_paused = true)]
async fn a_funding_refusal_outranks_a_decline() {
    use crate::UpstreamRefused;
    use decdn_protocol::client::StreamError;
    let p = provider(vec![]);
    let mut set = SourceSet::new(
        &p,
        [0; 32],
        Arc::default(),
        vec![holder(A, 10.0), holder(B, 20.0)],
    );
    let now = Instant::now();
    let declined = anyhow::Error::new(UpstreamRefused::mid_stream(StreamError::Declined));
    set.record_fault(A, &declined, None, now, U256::ZERO);
    let unfunded = anyhow::Error::new(UpstreamRefused::mid_stream(StreamError::Unfunded));
    assert_eq!(
        set.record_fault(B, &unfunded, None, now, U256::ZERO),
        Fault::Unaffordable
    );
    assert!(
        set.exhausted(U256::ZERO, false).is_none(),
        "funding needs a fresh discovery first"
    );
    set.discovery_done(Ok(vec![]), now, U256::ZERO);
    let err = set.exhausted(U256::ZERO, false);
    assert!(err.is_some_and(|e| e.downcast_ref::<super::NoAffordableSource>().is_some()));
}

/// A discovered holder's `NotFound` is a delivery fault only: it may mean load
/// shed or a per-signer cap, so it never marks the holder absent.
#[tokio::test(start_paused = true)]
async fn a_discovered_holder_saying_not_found_is_never_absent() {
    let p = provider(vec![]);
    let mut set = SourceSet::new(&p, [0; 32], Arc::default(), vec![holder(A, 10.0)]);
    let now = Instant::now();
    say_not_found(&mut set, A, 10, now);
    set.discovery_done(Ok(vec![]), now, U256::ZERO);
    assert!(set.exhausted(U256::ZERO, false).is_none());
    let cooled = set.health().cooling_until(A, now).is_some_and(|until| {
        set.next_to_start(until, U256::ZERO, &HashSet::new())
            .is_some()
    });
    assert!(cooled, "the holder cools and comes back");
}

/// A discovered holder of `blocks` of a four-block blob only.
fn partial(provider: Address, rtt_ms: f64, blocks: &[u64]) -> Holder {
    Holder {
        coverage: Some(decdn_protocol::Coverage::from_ranges(
            blocks.iter().map(|&b| b..b + 1),
        )),
        ..holder(provider, rtt_ms)
    }
}

/// Record `times` `NotFound` answers from `provider` for `range`.
fn say_not_found_in<P: SourceProvider>(
    set: &mut SourceSet<'_, P>,
    provider: Address,
    range: super::LaneRange,
    times: u32,
    now: Instant,
) {
    for _ in 0..times {
        set.record_fault(provider, &not_found(), Some(range), now, U256::ZERO);
    }
}

/// A range in discovery block 1, inside or outside the lane's coverage.
const fn block1(uncovered: bool) -> super::LaneRange {
    super::LaneRange {
        offset: 64 << 20,
        len: 64 << 20,
        picked_offset: 64 << 20,
        picked_len: 64 << 20,
        landed: 0,
        verified: 0,
        requeued: 0,
        past_end: false,
        uncovered,
    }
}

/// A range in discovery block 0, inside the lane's coverage.
const fn block0() -> super::LaneRange {
    super::LaneRange {
        offset: 0,
        len: 64 << 20,
        picked_offset: 0,
        picked_len: 64 << 20,
        landed: 0,
        verified: 0,
        requeued: 0,
        past_end: false,
        uncovered: false,
    }
}

/// A partial holder that says `NotFound` three times to ranges outside
/// its coverage is barred from pull-through. Refusals inside its coverage
/// never bar it, a verified byte inside its coverage keeps the bar, and a
/// verified byte outside it lifts the bar.
#[tokio::test(start_paused = true)]
async fn three_uncovered_refusals_bar_a_partial_holder_from_pull_through() {
    let p = provider(vec![]);
    let mut set = SourceSet::new(&p, [0; 32], Arc::default(), vec![partial(A, 10.0, &[0])]);
    let now = Instant::now();
    say_not_found_in(&mut set, A, block0(), 10, now);
    assert!(!set.no_pull_through(A), "refusals inside its coverage");
    say_not_found_in(
        &mut set,
        A,
        block1(true),
        super::ABSENT_AFTER_NOT_FOUND - 1,
        now,
    );
    assert!(!set.no_pull_through(A), "two answers are not enough");
    say_not_found_in(&mut set, A, block1(true), 1, now);
    assert!(set.no_pull_through(A));
    set.record_progress(A);
    assert!(set.no_pull_through(A), "a covered byte keeps the bar");
    set.record_pull_through(A, now + Duration::from_millis(1));
    assert!(!set.no_pull_through(A), "an uncovered byte lifts the bar");
}

/// #2281: a partial holder that refuses a block its coverage claims, three
/// times, loses that block from its coverage and keeps the others. It is
/// not barred from pull-through, a discovery answer that reports the stale claim
/// again does not bring the block back, and the drop ends with its time.
#[tokio::test(start_paused = true)]
async fn three_covered_refusals_drop_the_block_from_a_partial_holders_coverage() {
    let p = provider(vec![]);
    let mut set = SourceSet::new(
        &p,
        [0; 32],
        Arc::default(),
        vec![partial(A, 10.0, &[0, 1]), holder(B, 20.0)],
    );
    let now = Instant::now();
    let at = say_covered_not_found(
        &mut set,
        A,
        block1(false),
        super::ABSENT_AFTER_NOT_FOUND - 1,
        now,
    );
    assert!(covers(&set, A, 1), "two answers are not enough");
    let at = say_covered_not_found(&mut set, A, block1(false), 1, at + crate::health::COOL_BASE);
    assert!(!covers(&set, A, 1), "the refused block leaves the coverage");
    assert!(covers(&set, A, 0), "the block it serves stays");
    assert!(
        !set.no_pull_through(A),
        "a covered refusal is not a pull-through bar"
    );
    assert!(
        set.holder(B).is_some_and(|h| h.coverage.is_none()),
        "the whole holder is untouched"
    );

    set.merge(vec![partial(A, 10.0, &[0, 1])]);
    assert!(
        !covers(&set, A, 1),
        "a discovery answer repeating the stale claim"
    );
    assert!(covers(&set, A, 0));

    // A `NotFound` may be transient, so the drop ends with the bar's time,
    // and the count starts again.
    let later = at + super::PULL_THROUGH_BAR;
    set.expire_pull_through_bars(later);
    assert!(covers(&set, A, 1), "the drop ended");
    say_covered_not_found(&mut set, A, block1(false), 2, later);
    assert!(covers(&set, A, 1), "the count restarted with the drop");
}

/// An answer's coverage may name blocks past the blob's end. Once the size is
/// proven, every coverage in the set ends there, known and joining later, so a
/// claim past the end never reads as a wider one that lifts a bar.
#[tokio::test(start_paused = true)]
async fn a_coverage_past_the_blobs_end_is_cut_at_the_proven_size() {
    let p = provider(vec![]);
    let past_end = |end: u64| Holder {
        coverage: Some(decdn_protocol::Coverage::from_ranges([0..1, 3..end])),
        ..holder(A, 10.0)
    };
    let mut set = SourceSet::new(&p, [0; 32], Arc::default(), vec![past_end(1 << 38)]);
    set.clip_coverage(4);
    let ranges = |set: &SourceSet<'_, FakeProvider>| {
        set.holder(A)
            .and_then(|h| h.coverage.as_ref())
            .map(|c| c.ranges().to_vec())
    };
    assert_eq!(ranges(&set), Some(vec![0..1, 3..4]));

    say_not_found_in(
        &mut set,
        A,
        block1(true),
        super::ABSENT_AFTER_NOT_FOUND,
        Instant::now(),
    );
    assert!(set.no_pull_through(A));
    set.merge(vec![past_end(1 << 30)]);
    assert_eq!(ranges(&set), Some(vec![0..1, 3..4]));
    assert!(set.no_pull_through(A), "no block of the blob is new");
}

/// Whether `provider`'s coverage in `set` holds `block`.
fn covers<P: SourceProvider>(set: &SourceSet<'_, P>, provider: Address, block: u64) -> bool {
    set.holder(provider)
        .and_then(|h| h.coverage.as_ref())
        .is_some_and(|c| c.covers(block))
}

/// Record `times` covered `NotFound` answers from `provider` for `range`,
/// a cooldown apart from `start`, as a lane that retries after each gives
/// them. Returns the time of the last one.
fn say_covered_not_found<P: SourceProvider>(
    set: &mut SourceSet<'_, P>,
    provider: Address,
    range: super::LaneRange,
    times: u32,
    start: Instant,
) -> Instant {
    let mut at = start;
    for n in 0..times {
        if n > 0 {
            at += crate::health::COOL_BASE;
        }
        say_not_found_in(set, provider, range, 1, at);
    }
    at
}

/// #2281: covered refusals spread out more than [`PULL_THROUGH_BAR`] apart,
/// as sparse load shedding gives, never add up to a drop.
///
/// [`PULL_THROUGH_BAR`]: super::PULL_THROUGH_BAR
#[tokio::test(start_paused = true)]
async fn sparse_covered_refusals_never_drop_a_block() {
    let p = provider(vec![]);
    let mut set = SourceSet::new(&p, [0; 32], Arc::default(), vec![partial(A, 10.0, &[0, 1])]);
    let mut at = Instant::now();
    for _ in 0..5 {
        say_not_found_in(&mut set, A, block1(false), 1, at);
        at += super::PULL_THROUGH_BAR;
    }
    assert!(covers(&set, A, 1));
}

/// #2281: one burst of covered refusals (the own stream and its extras
/// refused at one load-shed moment) counts once, and a verified byte in the
/// block clears its count.
#[tokio::test(start_paused = true)]
async fn a_burst_counts_once_and_a_served_byte_clears_the_count() {
    let p = provider(vec![]);
    let mut set = SourceSet::new(&p, [0; 32], Arc::default(), vec![partial(A, 10.0, &[0, 1])]);
    let now = Instant::now();
    say_not_found_in(&mut set, A, block1(false), 10, now);
    let at = say_covered_not_found(
        &mut set,
        A,
        block1(false),
        1,
        now + crate::health::COOL_BASE,
    );
    assert!(covers(&set, A, 1), "a burst and one more answer are two");

    set.record_covered_served(A, &[(64 << 20, 1024)]);
    say_covered_not_found(&mut set, A, block1(false), 2, at + crate::health::COOL_BASE);
    assert!(covers(&set, A, 1), "the served byte restarted the count");
}

/// #2281: a refusal mid-range counts only toward the blocks after the bytes
/// that landed: the node served the ones before.
#[tokio::test(start_paused = true)]
async fn a_mid_range_refusal_counts_only_the_blocks_after_what_landed() {
    let p = provider(vec![]);
    let mut set = SourceSet::new(&p, [0; 32], Arc::default(), vec![partial(A, 10.0, &[0, 1])]);
    let spanning = super::LaneRange {
        offset: 0,
        len: 128 << 20,
        picked_offset: 0,
        picked_len: 128 << 20,
        landed: 64 << 20,
        verified: 64 << 20,
        requeued: 0,
        past_end: false,
        uncovered: false,
    };
    say_covered_not_found(
        &mut set,
        A,
        spanning,
        super::ABSENT_AFTER_NOT_FOUND,
        Instant::now(),
    );
    assert!(covers(&set, A, 0), "block 0 landed");
    assert!(!covers(&set, A, 1));
}

/// #2281: a discovery answer that reports a holder with a dropped block as whole ends
/// the drop, so its end does not turn the holder partial again.
#[tokio::test(start_paused = true)]
async fn a_holder_reported_whole_keeps_the_whole_blob_when_a_drop_ends() {
    let p = provider(vec![]);
    let mut set = SourceSet::new(&p, [0; 32], Arc::default(), vec![partial(A, 10.0, &[0, 1])]);
    let now = Instant::now();
    let at = say_covered_not_found(
        &mut set,
        A,
        block1(false),
        super::ABSENT_AFTER_NOT_FOUND,
        now,
    );
    assert!(!covers(&set, A, 1));

    set.merge(vec![holder(A, 10.0)]);
    set.expire_pull_through_bars(at + super::PULL_THROUGH_BAR);
    assert!(
        set.holder(A).is_some_and(|h| h.coverage.is_none()),
        "the whole holder stays whole"
    );
}

/// An uncovered byte verified before the refusal that set the bar is
/// stale: a sibling worker that ends after the bar does not lift it.
#[tokio::test(start_paused = true)]
async fn an_uncovered_byte_from_before_the_bar_keeps_it() {
    let p = provider(vec![]);
    let mut set = SourceSet::new(&p, [0; 32], Arc::default(), vec![partial(A, 10.0, &[0])]);
    let served_at = Instant::now();
    let refused_at = served_at + Duration::from_millis(5);
    say_not_found_in(
        &mut set,
        A,
        block1(true),
        super::ABSENT_AFTER_NOT_FOUND,
        refused_at,
    );
    assert!(set.no_pull_through(A));
    set.record_pull_through(A, served_at);
    assert!(set.no_pull_through(A), "a byte from before the bar");
    set.record_pull_through(A, refused_at);
    assert!(set.no_pull_through(A), "a byte at the same instant");
    set.record_pull_through(A, refused_at + Duration::from_millis(1));
    assert!(!set.no_pull_through(A), "a byte after the bar");
}

/// The loop can take a worker's end after a sibling's: a refusal older
/// than an uncovered byte the loop already took is stale and does not
/// count, so the bar does not depend on which end the loop takes first.
#[tokio::test(start_paused = true)]
async fn a_refusal_older_than_a_taken_byte_does_not_count() {
    let p = provider(vec![]);
    let mut set = SourceSet::new(&p, [0; 32], Arc::default(), vec![partial(A, 10.0, &[0])]);
    let refused_at = Instant::now();
    let served_at = refused_at + Duration::from_millis(5);
    set.record_pull_through(A, served_at);
    say_not_found_in(
        &mut set,
        A,
        block1(true),
        super::ABSENT_AFTER_NOT_FOUND,
        refused_at,
    );
    assert!(
        !set.no_pull_through(A),
        "refusals before the byte are stale"
    );
    say_not_found_in(
        &mut set,
        A,
        block1(true),
        super::ABSENT_AFTER_NOT_FOUND,
        served_at + Duration::from_millis(1),
    );
    assert!(set.no_pull_through(A), "refusals after the byte count");
}

/// A `NotFound` bar ends [`super::PULL_THROUGH_BAR`] after the refusal
/// that set it, and the count restarts: the holder takes an uncovered
/// range again, and [`super::ABSENT_AFTER_NOT_FOUND`] more refusals bar it
/// again. The loop wakes when a bar ends.
#[tokio::test(start_paused = true)]
async fn a_not_found_bar_ends_after_its_time_and_the_count_restarts() {
    let p = provider(vec![]);
    let mut set = SourceSet::new(&p, [0; 32], Arc::default(), vec![partial(A, 10.0, &[0])]);
    let now = Instant::now();
    say_not_found_in(
        &mut set,
        A,
        block1(true),
        super::ABSENT_AFTER_NOT_FOUND,
        now,
    );
    let ends = now + super::PULL_THROUGH_BAR;
    let just_before = now + super::PULL_THROUGH_BAR.saturating_sub(Duration::from_millis(1));
    assert_eq!(
        set.next_wake(just_before),
        Some(ends),
        "once its cooldown passes, the loop wakes when the bar ends"
    );
    set.expire_pull_through_bars(just_before);
    assert!(set.no_pull_through(A), "not yet");
    set.expire_pull_through_bars(ends);
    assert!(!set.no_pull_through(A), "the bar ends");
    say_not_found_in(
        &mut set,
        A,
        block1(true),
        super::ABSENT_AFTER_NOT_FOUND - 1,
        ends,
    );
    assert!(!set.no_pull_through(A), "the count restarted");
    say_not_found_in(&mut set, A, block1(true), 1, ends);
    assert!(set.no_pull_through(A), "barred again");
}

/// A held-bytes cap bar on a partial holder stays for the blob: neither an
/// uncovered byte nor a rediscovery with wider coverage lifts it. Wider
/// coverage means the holder holds more of the blob, never less.
#[tokio::test(start_paused = true)]
async fn a_size_ceiling_bar_survives_pull_through_and_wider_coverage() {
    let p = provider(vec![]);
    let mut set = SourceSet::new(&p, [0; 32], Arc::default(), vec![partial(A, 10.0, &[0])]);
    let now = Instant::now();
    set.record_fault(A, &too_large(), Some(block1(true)), now, U256::ZERO);
    assert!(set.no_pull_through(A));
    set.record_pull_through(A, now + Duration::from_millis(1));
    assert!(set.no_pull_through(A), "an uncovered byte keeps it");
    set.discovery_done(Ok(vec![partial(A, 10.0, &[0, 1])]), now, U256::ZERO);
    assert!(set.no_pull_through(A), "wider coverage keeps it");
    set.expire_pull_through_bars(now + super::PULL_THROUGH_BAR * 10);
    assert!(set.no_pull_through(A), "time does not end it");
}

/// A holder of the whole blob is never barred: no range lies outside its
/// coverage.
#[tokio::test(start_paused = true)]
async fn a_whole_holder_is_never_barred_from_pull_through() {
    let p = provider(vec![]);
    let mut set = SourceSet::new(&p, [0; 32], Arc::default(), vec![holder(A, 10.0)]);
    let now = Instant::now();
    say_not_found_in(&mut set, A, block1(true), 10, now);
    assert!(!set.no_pull_through(A));
}

/// A discovery that reports a block the barred holder did not cover
/// before lifts the bar. One that reports the same coverage keeps it.
#[tokio::test(start_paused = true)]
async fn wider_coverage_from_discovery_lifts_the_bar() {
    let p = provider(vec![]);
    let mut set = SourceSet::new(&p, [0; 32], Arc::default(), vec![partial(A, 10.0, &[0])]);
    let now = Instant::now();
    say_not_found_in(
        &mut set,
        A,
        block1(true),
        super::ABSENT_AFTER_NOT_FOUND,
        now,
    );
    set.discovery_done(Ok(vec![partial(A, 10.0, &[0])]), now, U256::ZERO);
    assert!(set.no_pull_through(A), "the same coverage keeps the bar");
    set.discovery_done(Ok(vec![partial(A, 10.0, &[0, 1])]), now, U256::ZERO);
    assert!(!set.no_pull_through(A), "block 1 is new");
    say_not_found_in(
        &mut set,
        A,
        block1(true),
        super::ABSENT_AFTER_NOT_FOUND - 1,
        now,
    );
    assert!(!set.no_pull_through(A), "the count starts again");
}

/// A barred holder ends the item, with the refusal that barred it, only
/// once no work left lies inside its coverage and a discovery found no
/// one else.
#[tokio::test(start_paused = true)]
async fn a_barred_holder_with_only_uncovered_work_left_ends_the_item() -> anyhow::Result<()> {
    let p = provider(vec![]);
    let mut set = SourceSet::new(&p, [0; 32], Arc::default(), vec![partial(A, 10.0, &[0])]);
    let now = Instant::now();
    say_not_found_in(
        &mut set,
        A,
        block1(true),
        super::ABSENT_AFTER_NOT_FOUND,
        now,
    );
    assert!(
        set.exhausted(U256::ZERO, true).is_none(),
        "no discovery since the bar"
    );
    set.discovery_done(Ok(vec![]), now, U256::ZERO);
    assert!(
        set.exhausted(U256::ZERO, true).is_none(),
        "a first bar may come from load shed: the holder gets its trial"
    );
    let later = now + super::PULL_THROUGH_BAR;
    set.expire_pull_through_bars(later);
    assert!(!set.no_pull_through(A), "the bar ends");
    say_not_found_in(
        &mut set,
        A,
        block1(true),
        super::ABSENT_AFTER_NOT_FOUND,
        later,
    );
    set.discovery_done(Ok(vec![]), later, U256::ZERO);
    assert!(
        set.exhausted(U256::ZERO, false).is_none(),
        "work inside its coverage is left"
    );
    let err = set
        .exhausted(U256::ZERO, true)
        .ok_or_else(|| anyhow::anyhow!("only uncovered work is left"))?;
    assert!(
        err.downcast_ref::<super::NoSourceHasBlob>().is_some(),
        "{err:#}"
    );
    assert!(
        err.downcast_ref::<crate::UpstreamRefused>().is_some(),
        "{err:#}"
    );
    Ok(())
}

/// A decline scopes to its hash. Bundle entries share one health, so a node
/// that declines one entry's blob must not cool for another's: entry two
/// starts it at once. A delivery fault on the same node still cools it for
/// every entry.
#[tokio::test(start_paused = true)]
async fn a_decline_does_not_cool_the_node_for_a_sibling_entry() {
    use crate::UpstreamRefused;
    use decdn_protocol::client::StreamError;
    let p = provider(vec![]);
    let health: Arc<crate::PeerHealth> = Arc::default();
    let mut first = SourceSet::new(&p, [1; 32], Arc::clone(&health), vec![holder(A, 10.0)]);
    let second = SourceSet::new(&p, [2; 32], Arc::clone(&health), vec![holder(A, 10.0)]);
    let now = Instant::now();
    let declined = anyhow::Error::new(UpstreamRefused::mid_stream(StreamError::Declined));
    assert_eq!(
        first.record_fault(A, &declined, None, now, U256::ZERO),
        Fault::Source
    );
    assert!(
        first
            .next_to_start(now, U256::ZERO, &HashSet::new())
            .is_none(),
        "the node left the first entry's blob"
    );
    assert_eq!(
        second
            .next_to_start(now, U256::ZERO, &HashSet::new())
            .map(|h| h.provider),
        Some(A),
        "the sibling entry starts it at once"
    );

    let stalled = anyhow::anyhow!("the lane stalled");
    first.record_fault(A, &stalled, None, now, U256::ZERO);
    assert!(
        second
            .next_to_start(now, U256::ZERO, &HashSet::new())
            .is_none(),
        "a delivery fault cools the node for every entry"
    );
}

/// A source that declined this blob and is also priced out (two lanes, two
/// refusals) cannot serve at any deposit. With the other source absent, the
/// set ends not-found, not "funding needed": no funding step can help.
#[tokio::test(start_paused = true)]
async fn a_declined_source_priced_out_too_takes_no_funding_step() -> anyhow::Result<()> {
    use crate::UpstreamRefused;
    use decdn_protocol::client::StreamError;
    let p = provider(vec![]);
    let mut set = SourceSet::new(
        &p,
        [0; 32],
        Arc::default(),
        vec![holder(A, 10.0), non_holder(B, 20.0)],
    );
    let now = Instant::now();
    let unfunded = anyhow::Error::new(UpstreamRefused::mid_stream(StreamError::Unfunded));
    set.record_fault(A, &unfunded, None, now, U256::ZERO);
    let declined = anyhow::Error::new(UpstreamRefused::mid_stream(StreamError::Declined));
    set.record_fault(A, &declined, None, now, U256::ZERO);
    let absent = anyhow::Error::new(UpstreamRefused::mid_stream(StreamError::NotFound));
    for _ in 0..super::ABSENT_AFTER_NOT_FOUND {
        set.record_fault(B, &absent, None, now, U256::ZERO);
    }
    set.discovery_done(Ok(vec![]), now, U256::ZERO);
    let err = set
        .exhausted(U256::ZERO, false)
        .ok_or_else(|| anyhow::anyhow!("every source is out"))?;
    assert!(
        err.downcast_ref::<crate::NoAffordableSource>().is_none(),
        "{err:#}"
    );
    Ok(())
}

fn too_large() -> anyhow::Error {
    anyhow::Error::new(crate::UpstreamRefused::mid_stream(
        decdn_protocol::client::StreamError::Declined,
    ))
}

/// A proxy that refuses `Declined` never starts again for this blob, even
/// once its cooldown ends and a discovery reports it again, while the
/// holder still starts. A set where every source declined ends the item
/// with "no node will serve this".
#[tokio::test(start_paused = true)]
async fn a_proxy_refusing_the_blob_as_too_large_is_excluded() -> anyhow::Result<()> {
    let p = provider(vec![]);
    let mut set = SourceSet::new(
        &p,
        [0; 32],
        Arc::default(),
        vec![non_holder(A, 10.0), holder(B, 20.0)],
    );
    let now = Instant::now();
    let fault = set.record_fault(A, &too_large(), None, now, U256::ZERO);
    assert_eq!(fault, Fault::Source);
    set.discovery_done(
        Ok(vec![non_holder(A, 10.0), holder(B, 20.0)]),
        now,
        U256::ZERO,
    );
    let later = now + super::DISCOVERY_CAP;
    assert_eq!(
        set.next_to_start(later, U256::ZERO, &HashSet::new())
            .map(|h| h.provider),
        Some(B),
        "the holder starts and the proxy does not"
    );
    assert!(
        set.next_to_start(later, U256::ZERO, &HashSet::from([B]))
            .is_none(),
        "the proxy never starts again"
    );
    assert!(set.exhausted(U256::ZERO, false).is_none(), "B is left");

    set.record_fault(B, &too_large(), None, later, U256::ZERO);
    let err = set
        .exhausted(U256::ZERO, false)
        .ok_or_else(|| anyhow::anyhow!("every source declined"))?;
    assert_eq!(
        err.downcast_ref::<super::NoNodeWillServe>()
            .map(|stop| stop.reasons.clone()),
        Some(vec![super::DeclineReason::Refused]),
        "{err:#}"
    );
    Ok(())
}

/// A node applies its cap on bytes held only to a pull-through. So a partial
/// holder that refuses the blob as too large is barred from pull-through
/// only: once its cooldown ends it starts again for the blocks it covers.
/// A whole holder that refuses it never starts again.
#[tokio::test(start_paused = true)]
async fn a_partial_holder_refusing_the_blob_as_too_large_loses_only_pull_through() {
    let p = provider(vec![]);
    let mut set = SourceSet::new(
        &p,
        [0; 32],
        Arc::default(),
        vec![partial(A, 10.0, &[0]), holder(B, 20.0)],
    );
    let now = Instant::now();
    let fault = set.record_fault(A, &too_large(), Some(block1(true)), now, U256::ZERO);
    assert_eq!(fault, Fault::Source);
    assert!(set.no_pull_through(A), "one refusal bars its pull-through");

    let later = now + crate::health::COOL_CAP;
    assert_eq!(
        set.next_to_start(later, U256::ZERO, &HashSet::new())
            .map(|h| h.provider),
        Some(A),
        "the partial holder still starts for the blocks it covers"
    );
    set.discovery_done(Ok(vec![]), later, U256::ZERO);
    assert!(
        set.exhausted(U256::ZERO, false).is_none(),
        "work inside its coverage is left"
    );

    set.record_fault(B, &too_large(), None, later, U256::ZERO);
    assert!(!set.no_pull_through(B), "a whole holder has no bar");
    let latest = later + crate::health::COOL_CAP;
    assert!(
        set.next_to_start(latest, U256::ZERO, &HashSet::from([A]))
            .is_none(),
        "the whole holder never starts again"
    );
}

/// The lane-fault line names the provider's record, because
/// `uncovered=false` alone does not say that the node holds the range: a
/// non-holder's lane covers the whole blob (#2339). Its level follows the
/// fault's class: warn for a source fault, info for a chain-side retry
/// (#2331). It names the held range, the bytes it re-queued and the range
/// as the lane picked it (#2376).
#[tokio::test(start_paused = true)]
async fn the_lane_fault_line_names_the_holder_record() {
    #[derive(Clone, Default)]
    struct CapturedLog(Arc<Mutex<Vec<u8>>>);
    impl std::io::Write for CapturedLog {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let p = provider(vec![]);
    let mut set = SourceSet::new(
        &p,
        [0; 32],
        Arc::default(),
        vec![non_holder(A, 10.0), partial(B, 20.0, &[0, 2, 3])],
    );
    let now = Instant::now();
    // A steal trimmed the lane's 64 MiB pick to 24 MiB, of which 8 MiB landed.
    let trimmed = super::LaneRange {
        len: 24 << 20,
        landed: 8 << 20,
        verified: 8 << 20,
        requeued: 16 << 20,
        ..block0()
    };
    let log = CapturedLog::default();
    let sink = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::INFO)
        .with_ansi(false)
        .with_writer(move || sink.clone())
        .finish();
    tracing::subscriber::with_default(subscriber, || {
        set.record_fault(A, &not_found(), Some(trimmed), now, U256::ZERO);
        set.record_fault(B, &not_found(), Some(block0()), now, U256::ZERO);
        set.record_fault(B, &anyhow::anyhow!("reset"), None, now, U256::ZERO);
        // A lane build's chain error names the RPC URL, whose path may carry a key.
        let retry = anyhow::Error::new(crate::fault::LaneBuildFault(anyhow::anyhow!(
            "error sending request for url (https://rpc.example/v3/secret)"
        )));
        set.record_fault(A, &retry, None, now, U256::ZERO);
        set.record_fault(A, &retry, Some(block0()), now, U256::ZERO);
    });
    let text = String::from_utf8_lossy(
        &log.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner),
    )
    .into_owned();
    let mut lines = text.lines();
    let a_line = lines.next().unwrap_or_default();
    let b_line = lines.next().unwrap_or_default();
    let b_source_line = lines.next().unwrap_or_default();
    let a_retry_line = lines.next().unwrap_or_default();
    let a_retry_lane_line = lines.next().unwrap_or_default();
    assert!(lines.next().is_none(), "five fault lines: {text}");
    // A source fault is what an operator watches for (#2331); a chain-side
    // retry is not the source's fault.
    for line in [a_line, b_line, b_source_line] {
        assert!(line.contains(" WARN "), "{text}");
    }
    assert!(a_retry_line.contains(" INFO "), "{text}");
    assert!(a_retry_line.contains("fault=Transient"), "{text}");
    assert!(a_retry_lane_line.contains("a lane faulted"), "{text}");
    assert!(a_retry_lane_line.contains(" INFO "), "{text}");
    // Both line shapes strip the URL (#2331 moves these lines towards WARN).
    assert!(!text.contains("secret"), "the RPC URL is stripped: {text}");
    assert!(
        !text.contains("rpc.example"),
        "the RPC URL is stripped: {text}"
    );
    assert!(a_line.contains("a lane faulted"), "{text}");
    assert!(a_line.contains(&format!("provider={A}")), "{text}");
    assert!(
        a_line.contains(
            "offset=0 len=25165824 landed=8388608 requeued=16777216 picked_offset=0 \
             picked_len=67108864"
        ),
        "the held range, what it re-queued, and the pick: {text}"
    );
    assert!(a_line.contains("uncovered=false"), "{text}");
    assert!(a_line.contains("discovered_holder=false"), "{text}");
    assert!(a_line.contains("coverage=whole blob"), "{text}");
    assert!(b_line.contains("a lane faulted"), "{text}");
    assert!(b_line.contains(&format!("provider={B}")), "{text}");
    assert!(b_line.contains("discovered_holder=true"), "{text}");
    assert!(b_line.contains("coverage=0,2-3"), "{text}");
    assert!(b_source_line.contains("a source faulted"), "{text}");
    assert!(b_source_line.contains("coverage=0,2-3"), "{text}");
}

/// A bound that overshoots the blob sends pieces past its true end, and an
/// honest node refuses them with `NotFound`. Such overshoot refusals from a
/// non-holder cool it but never mark it absent, so the item does not end
/// with a wrong "check the hash".
#[tokio::test(start_paused = true)]
async fn overshoot_refusals_never_mark_a_non_holder_absent() {
    let p = provider(vec![]);
    let mut set = SourceSet::new(&p, [0; 32], Arc::default(), vec![non_holder(A, 10.0)]);
    let now = Instant::now();
    let overshoot = super::LaneRange {
        offset: 64 << 20,
        len: 64 << 20,
        picked_offset: 64 << 20,
        picked_len: 64 << 20,
        landed: 0,
        verified: 0,
        requeued: 0,
        past_end: true,
        uncovered: false,
    };
    for _ in 0..10 {
        let fault = set.record_fault(A, &not_found(), Some(overshoot), now, U256::ZERO);
        assert_eq!(fault, Fault::Source);
    }
    set.discovery_done(Ok(vec![]), now, U256::ZERO);
    assert!(
        set.exhausted(U256::ZERO, false).is_none(),
        "overshoot refusals never mark the node absent"
    );
    assert!(
        set.health().cooling_until(A, now).is_some(),
        "the node cools"
    );
}

/// A non-holder that says `NotFound` three times ends the item, and the
/// stop names the refusal: it downcasts to both the stop and the refusal.
#[tokio::test(start_paused = true)]
async fn a_non_holder_saying_not_found_three_times_ends_the_item() -> anyhow::Result<()> {
    let p = provider(vec![]);
    let mut set = SourceSet::new(&p, [0; 32], Arc::default(), vec![non_holder(A, 10.0)]);
    let now = Instant::now();
    say_not_found(&mut set, A, super::ABSENT_AFTER_NOT_FOUND - 1, now);
    set.discovery_done(Ok(vec![]), now, U256::ZERO);
    assert!(
        set.exhausted(U256::ZERO, false).is_none(),
        "two answers are not enough"
    );
    say_not_found(&mut set, A, 1, now);
    set.discovery_done(Ok(vec![]), now, U256::ZERO);
    let err = set
        .exhausted(U256::ZERO, false)
        .ok_or_else(|| anyhow::anyhow!("three answers end the item"))?;
    assert!(
        err.downcast_ref::<super::NoSourceHasBlob>().is_some(),
        "{err:#}"
    );
    assert!(
        err.downcast_ref::<crate::UpstreamRefused>().is_some(),
        "{err:#}"
    );
    assert_eq!(
        crate::fault::classify(&err),
        Fault::Fatal(crate::fault::FatalScope::Item)
    );
    Ok(())
}

/// A verified byte resets a non-holder's `NotFound` count.
#[tokio::test(start_paused = true)]
async fn a_byte_between_not_found_answers_resets_the_count() {
    let p = provider(vec![]);
    let mut set = SourceSet::new(&p, [0; 32], Arc::default(), vec![non_holder(A, 10.0)]);
    let now = Instant::now();
    say_not_found(&mut set, A, 2, now);
    set.record_progress(A);
    say_not_found(&mut set, A, 2, now);
    set.discovery_done(Ok(vec![]), now, U256::ZERO);
    assert!(set.exhausted(U256::ZERO, false).is_none());
}

#[tokio::test(start_paused = true)]
async fn a_new_holder_from_discovery_keeps_the_item_alive() {
    let p = provider(vec![]);
    let mut set = SourceSet::new(&p, [0; 32], Arc::default(), vec![non_holder(A, 10.0)]);
    let now = Instant::now();
    say_not_found(&mut set, A, super::ABSENT_AFTER_NOT_FOUND, now);
    set.discovery_done(Ok(vec![holder(B, 5.0)]), now, U256::ZERO);
    assert!(set.exhausted(U256::ZERO, false).is_none());
}

/// A discovery whose answer now reports an absent provider as a holder
/// clears its absent mark.
#[tokio::test(start_paused = true)]
async fn a_discovery_answer_that_reports_the_blob_clears_an_absent_mark() {
    let p = provider(vec![]);
    let mut set = SourceSet::new(&p, [0; 32], Arc::default(), vec![non_holder(A, 10.0)]);
    let now = Instant::now();
    say_not_found(&mut set, A, super::ABSENT_AFTER_NOT_FOUND, now);
    set.discovery_done(Ok(vec![holder(A, 10.0)]), now, U256::ZERO);
    assert!(set.exhausted(U256::ZERO, false).is_none());
}

#[tokio::test(start_paused = true)]
async fn progress_clears_a_not_found_mark() {
    let p = provider(vec![]);
    let mut set = SourceSet::new(&p, [0; 32], Arc::default(), vec![non_holder(A, 10.0)]);
    let now = Instant::now();
    say_not_found(&mut set, A, super::ABSENT_AFTER_NOT_FOUND, now);
    set.record_progress(A);
    set.discovery_done(Ok(vec![]), now, U256::ZERO);
    assert!(set.exhausted(U256::ZERO, false).is_none());
}

/// A discovery that fails while the set is unanimous must still back off:
/// it must not spin every tick just because every source is marked absent.
#[tokio::test(start_paused = true)]
async fn a_failed_discovery_backs_off_even_while_unanimous() {
    let p = provider(vec![]);
    let mut set = SourceSet::new(
        &p,
        [0; 32],
        Arc::default(),
        vec![non_holder(A, 10.0), non_holder(B, 20.0)],
    );
    let now = Instant::now();
    say_not_found(&mut set, A, super::ABSENT_AFTER_NOT_FOUND, now);
    say_not_found(&mut set, B, super::ABSENT_AFTER_NOT_FOUND, now);
    set.discovery_done(Err(anyhow::anyhow!("registry rpc down")), now, U256::ZERO);
    assert!(!set.wants_discovery(now, U256::ZERO, 0, false));
    assert!(!set.wants_discovery(
        now + DISCOVERY_BASE - Duration::from_millis(1),
        U256::ZERO,
        0,
        false
    ));
    assert!(set.wants_discovery(now + DISCOVERY_BASE, U256::ZERO, 0, false));
}

/// A unanimously stuck set keeps wanting a fresh discovery even once an
/// individual source's delivery cooldown clears and it looks startable
/// again: the `starved` gate must not mask the unanimous verdict.
#[tokio::test(start_paused = true)]
async fn a_unanimous_absent_set_still_wants_discovery_once_cooldowns_clear() {
    let p = provider(vec![]);
    let mut set = SourceSet::new(&p, [0; 32], Arc::default(), vec![non_holder(A, 10.0)]);
    let now = Instant::now();
    say_not_found(&mut set, A, super::ABSENT_AFTER_NOT_FOUND, now);
    set.discovery_done(Err(anyhow::anyhow!("registry rpc down")), now, U256::ZERO);
    // Three faults in a row cool A until 8 s after `now`.
    let later = now + super::DISCOVERY_CAP;
    // A's delivery cooldown is long over by `later`, so it is
    // startable again and `running == 0` no longer implies "starved".
    assert!(
        set.next_to_start(later, U256::ZERO, &HashSet::new())
            .is_some(),
        "the source itself is startable again"
    );
    assert!(
        set.wants_discovery(later, U256::ZERO, 1, false),
        "but the set is still unanimously absent, so discovery must still be wanted"
    );
}

/// A mixed set (one source priced out, another saying it does not hold
/// the blob) reaches the funding verdict: an absent source is excluded from
/// the affordability verdict too, and at least one source being priced out
/// is what makes it `NoAffordableSource` (the funding recovery point) rather
/// than the pure "nobody has it" case.
#[tokio::test(start_paused = true)]
async fn a_mixed_unaffordable_and_absent_set_reaches_the_funding_verdict() {
    let p = provider(vec![]);
    let mut set = SourceSet::new(
        &p,
        [0; 32],
        Arc::default(),
        vec![holder(A, 10.0), non_holder(B, 20.0)],
    );
    let now = Instant::now();
    let dep = U256::from(100u64);
    let dry = anyhow::Error::new(crate::driver::PoolExhausted {
        gap_start: 0,
        gap_len: 1,
    });
    set.record_fault(A, &dry, None, now, dep);
    for _ in 0..super::ABSENT_AFTER_NOT_FOUND {
        set.record_fault(B, &not_found(), None, now, dep);
    }
    set.discovery_done(Ok(vec![]), now, dep);
    let err = set.exhausted(dep, false);
    assert!(err.is_some_and(|e| e.downcast_ref::<NoAffordableSource>().is_some()));
}

/// A discovery that brings in a genuinely new provider resets the backoff,
/// so the set looks again soon rather than waiting out the doubled wait.
#[tokio::test(start_paused = true)]
async fn discovering_a_new_holder_resets_the_backoff() {
    let p = provider(vec![]);
    let mut set = SourceSet::new(&p, [0; 32], Arc::default(), vec![holder(A, 10.0)]);
    let now = Instant::now();
    set.discovery_done(Err(anyhow::anyhow!("registry rpc down")), now, U256::ZERO);
    assert_eq!(set.next_wake(now), Some(now + DISCOVERY_BASE));
    set.discovery_done(Ok(vec![holder(B, 5.0)]), now, U256::ZERO);
    assert_eq!(
        set.next_wake(now),
        None,
        "a fresh holder resets the discovery timer"
    );
}

/// A node that refuses this client's timestamp declines this hash and keeps no
/// failure stamp in the peer store: the usual cause is this machine's clock,
/// which makes every honest node refuse alike. A set where every node refused
/// that way ends the item with an error that names the clock.
#[tokio::test(start_paused = true)]
async fn a_timestamp_refusal_declines_without_a_failure_stamp() -> anyhow::Result<()> {
    let p = provider(vec![]);
    let mut set = SourceSet::new(
        &p,
        [0; 32],
        Arc::default(),
        vec![holder(A, 10.0), holder(B, 20.0)],
    );
    let skewed = || {
        anyhow::Error::new(crate::UpstreamTimestampRejected { label: None })
            .context("read stream response")
    };
    let now = Instant::now();
    assert_eq!(
        set.record_fault(A, &skewed(), None, now, U256::ZERO),
        Fault::Source
    );
    assert!(set.exhausted(U256::ZERO, false).is_none(), "B is left");
    set.record_fault(B, &skewed(), None, now, U256::ZERO);
    assert!(
        p.faults.lock().is_ok_and(|f| f.is_empty()),
        "a clock refusal stamps no peer-store failure"
    );
    let err = set
        .exhausted(U256::ZERO, false)
        .ok_or_else(|| anyhow::anyhow!("every source declined"))?;
    assert_eq!(
        err.downcast_ref::<super::NoNodeWillServe>()
            .map(|stop| stop.reasons.clone()),
        Some(vec![super::DeclineReason::ClockSkew]),
        "{err:#}"
    );
    assert!(
        err.to_string().contains("check this machine's clock"),
        "{err:#}"
    );
    Ok(())
}

/// A node sends `TIMESTAMP_SKEW` only at admission, before any byte. A 0x04
/// after verified bytes of the range landed is a peer forging the code to
/// dodge attribution: it stays an ordinary source fault, with a peer-store
/// failure stamp, and no clock-skew decline.
#[tokio::test(start_paused = true)]
async fn a_timestamp_refusal_after_bytes_landed_is_an_ordinary_source_fault() {
    let p = provider(vec![]);
    let mut set = SourceSet::new(
        &p,
        [0; 32],
        Arc::default(),
        vec![holder(A, 10.0), holder(B, 20.0)],
    );
    let skewed =
        anyhow::Error::new(crate::UpstreamTimestampRejected { label: None }).context("read chunk");
    // Verified bytes arrived, all of them bytes the store held: the guard
    // reads what the provider sent, not what was new.
    let mid_range = super::LaneRange {
        verified: 1024,
        ..block0()
    };
    let now = Instant::now();
    assert_eq!(
        set.record_fault(A, &skewed, Some(mid_range), now, U256::ZERO),
        Fault::Source
    );
    assert_eq!(
        p.faults.lock().map_or_default(|f| f.clone()),
        vec![A],
        "a forged mid-range 0x04 stamps the source failed"
    );
    // At admission (nothing landed) the same code is a decline: no stamp.
    set.record_fault(B, &skewed, Some(block0()), now, U256::ZERO);
    assert_eq!(
        p.faults.lock().map_or_default(|f| f.clone()),
        vec![A],
        "an admission-time 0x04 declines without a stamp"
    );
}

const O: Address = Address::repeat_byte(0x0F);
const NOTE: &str = "1 origin(s) of namespace 7 were asked too";

/// An origin the fetch asked as a last resort.
fn origin(provider: Address, rtt_ms: f64) -> Holder {
    Holder {
        role: crate::SourceRole::Origin,
        ..holder(provider, rtt_ms)
    }
}

/// A provider whose fetch may ask origins.
struct WithOrigins;

impl SourceProvider for WithOrigins {
    type Source = ScriptedSource;
    fn discover(&self, _hash: [u8; 32]) -> SourceFuture<'_, Vec<Holder>> {
        Box::pin(async { Ok(Vec::new()) })
    }
    fn has_origins(&self) -> bool {
        true
    }
    fn origins_note(&self) -> Option<crate::OriginsNote> {
        Some(crate::OriginsNote::Round(NOTE.to_owned()))
    }
    fn connect<'a>(
        &'a self,
        _holder: &'a Holder,
        _ended: &'a tokio_util::sync::CancellationToken,
    ) -> SourceFuture<'a, StreamCandidate<ScriptedSource>> {
        Box::pin(async { anyhow::bail!("tests call lane_built directly") })
    }
}

fn refused(error: decdn_protocol::client::StreamError) -> anyhow::Error {
    anyhow::Error::new(crate::UpstreamRefused::mid_stream(error))
}

/// No refusal class blocks the origins, and neither does a stall or a dead
/// node: each says only that this node will not serve. The set looks for
/// other nodes first, and never ends before the origins were asked.
#[test]
fn every_way_a_node_fails_reaches_the_origins() {
    use decdn_protocol::client::{StreamError, VoucherRejectReason};
    let faults: Vec<(&str, anyhow::Error)> = vec![
        ("not found", refused(StreamError::NotFound)),
        (
            "declined, as for a takedown",
            refused(StreamError::Declined),
        ),
        ("unfunded", refused(StreamError::Unfunded)),
        ("bad signature", rejected(VoucherRejectReason::BadSignature)),
        (
            "pool exhausted",
            rejected(VoucherRejectReason::PoolExhausted),
        ),
        (
            "clock skew",
            anyhow::Error::new(crate::UpstreamTimestampRejected { label: None }),
        ),
        (
            "over the ceiling",
            crate::RateAboveCeiling::over_ceiling(9, 1),
        ),
        (
            "rate limited",
            anyhow::Error::new(crate::UpstreamRateLimited { label: None }),
        ),
        (
            "another operator",
            anyhow::Error::new(crate::OperatorMismatch { lane: A, signed: B }),
        ),
        ("unverified", anyhow::Error::new(crate::UnverifiedAnswer)),
        (
            "stalled",
            anyhow::Error::new(crate::PullStalled {
                after: Duration::from_secs(10),
                floor_bps: 1,
            }),
        ),
        ("unreachable", anyhow::anyhow!("connection lost")),
    ];
    for (class, fault) in faults {
        let mut set = SourceSet::new(&WithOrigins, [0; 32], Arc::default(), vec![holder(A, 1.0)]);
        let now = Instant::now();
        set.record_fault(A, &fault, None, now, U256::ZERO);
        assert!(
            !set.wants_origins(now, U256::ZERO, false, &HashSet::new()),
            "{class}: a fresh discovery comes first"
        );
        assert!(
            set.exhausted(U256::ZERO, false).is_none(),
            "{class}: the fetch goes on"
        );
        assert!(
            set.wants_discovery(now, U256::ZERO, 0, false),
            "{class}: the set looks for other nodes"
        );
        set.discovery_done(Ok(vec![holder(A, 1.0)]), now, U256::ZERO);
        assert!(
            set.wants_origins(now, U256::ZERO, false, &HashSet::new()),
            "{class}"
        );
        assert!(set.exhausted(U256::ZERO, false).is_none(), "{class}");
        set.origins_done(Ok(vec![origin(O, 90.0)]));
        assert!(
            set.next_to_start(now, U256::ZERO, &HashSet::new())
                .is_some_and(|h| h.provider == O),
            "{class}: the origin starts"
        );
    }
}

/// Nobody answered at all: the set has no holder, and the origins are asked
/// after the discovery, whether it failed or found nothing.
#[test]
fn a_set_with_no_holder_asks_the_origins_after_a_discovery() {
    for found in [Ok(Vec::new()), Err(anyhow::anyhow!("no node answered"))] {
        let mut set = SourceSet::new(&WithOrigins, [0; 32], Arc::default(), Vec::new());
        let now = Instant::now();
        assert!(!set.wants_origins(now, U256::ZERO, false, &HashSet::new()));
        set.discovery_done(found, now, U256::ZERO);
        assert!(set.wants_origins(now, U256::ZERO, false, &HashSet::new()));
        // One round for each discovery: the next waits for its backoff.
        set.origins_done(Ok(Vec::new()));
        assert!(!set.wants_origins(now, U256::ZERO, false, &HashSet::new()));
        assert!(!set.wants_discovery(now, U256::ZERO, 0, false));
    }
}

/// A provider with no origins (no namespace, a pinned node, no contract
/// address) never asks, and its exhausted set ends as it always does.
#[test]
fn a_provider_with_no_origins_ends_without_them() {
    let p = provider(vec![]);
    let mut set = SourceSet::new(&p, [0; 32], Arc::default(), vec![holder(A, 1.0)]);
    let now = Instant::now();
    let declined = refused(decdn_protocol::client::StreamError::Declined);
    set.record_fault(A, &declined, None, now, U256::ZERO);
    set.discovery_done(Ok(Vec::new()), now, U256::ZERO);
    assert!(!set.wants_origins(now, U256::ZERO, false, &HashSet::new()));
    assert!(
        set.exhausted(U256::ZERO, false)
            .is_some_and(|e| e.downcast_ref::<super::NoNodeWillServe>().is_some())
    );
}

/// A node that can start keeps the origins out, and so does one that waits
/// only on this side: a failed lane build says nothing of the node.
#[test]
fn a_usable_node_keeps_the_origins_out() {
    let mut set = SourceSet::new(&WithOrigins, [0; 32], Arc::default(), vec![holder(A, 1.0)]);
    let now = Instant::now();
    set.discovery_done(Ok(Vec::new()), now, U256::ZERO);
    assert!(!set.wants_origins(now, U256::ZERO, false, &HashSet::new()));
    let _ = set.lane_built(A, Err(anyhow::anyhow!("rpc timed out")), now);
    assert!(
        set.next_to_start(now, U256::ZERO, &HashSet::new())
            .is_none()
    );
    set.discovery_done(Ok(Vec::new()), now, U256::ZERO);
    assert!(!set.wants_origins(now, U256::ZERO, false, &HashSet::new()));
    // A known origin waits for that node too.
    set.origins_done(Ok(vec![origin(O, 1.0)]));
    assert!(set.nodes_in_play(now, U256::ZERO, &HashSet::new()));
}

/// A node starts before any origin, however near the origin is. An operator
/// the fetch knows as a node stays one when the origin round names it too.
#[test]
fn nodes_start_before_origins() {
    let mut set = SourceSet::new(
        &WithOrigins,
        [0; 32],
        Arc::default(),
        vec![origin(O, 1.0), holder(A, 200.0)],
    );
    let now = Instant::now();
    let first = set.next_to_start(now, U256::ZERO, &HashSet::new());
    assert_eq!(first.map(|h| h.provider), Some(A));
    set.origins_done(Ok(vec![origin(A, 5.0)]));
    assert!(!set.is_last_resort(A));
    // An origin a later discovery reports as a node becomes one.
    set.discovery_done(Ok(vec![holder(O, 1.0)]), now, U256::ZERO);
    assert!(!set.is_last_resort(O));
}

/// The origins refuse too: the fetch ends at once, naming the refusals and
/// that the origins were asked.
#[test]
fn a_fetch_the_origins_refuse_too_says_so() -> anyhow::Result<()> {
    let mut set = SourceSet::new(&WithOrigins, [0; 32], Arc::default(), vec![holder(A, 1.0)]);
    let now = Instant::now();
    let declined = refused(decdn_protocol::client::StreamError::Declined);
    set.record_fault(A, &declined, None, now, U256::ZERO);
    set.discovery_done(Ok(Vec::new()), now, U256::ZERO);
    set.origins_done(Ok(vec![origin(O, 1.0)]));
    assert!(set.exhausted(U256::ZERO, false).is_none());
    set.record_fault(O, &declined, None, now, U256::ZERO);
    let err = set
        .exhausted(U256::ZERO, false)
        .ok_or_else(|| anyhow::anyhow!("every source declined"))?;
    anyhow::ensure!(
        err.downcast_ref::<super::NoNodeWillServe>().is_some(),
        "{err:#}"
    );
    anyhow::ensure!(format!("{err:#}").starts_with(NOTE), "{err:#}");
    Ok(())
}

/// With every node priced out, the origins are asked before the set reports
/// it: the recovery step that follows sends a transaction.
#[test]
fn the_origins_are_asked_before_a_funding_step() {
    let mut set = SourceSet::new(&WithOrigins, [0; 32], Arc::default(), vec![holder(A, 1.0)]);
    let now = Instant::now();
    // The discovery ran while the node still served.
    set.discovery_done(Ok(Vec::new()), now, U256::ZERO);
    set.origins_not_due();
    let unfunded = refused(decdn_protocol::client::StreamError::Unfunded);
    set.record_fault(A, &unfunded, None, now, U256::ZERO);
    assert!(set.exhausted(U256::ZERO, false).is_none());
    assert!(set.wants_origins(now, U256::ZERO, false, &HashSet::new()));
    set.origins_done(Ok(Vec::new()));
    assert!(
        set.exhausted(U256::ZERO, false)
            .is_some_and(|e| e.downcast_ref::<NoAffordableSource>().is_some())
    );
}

/// A configuration fault of the last discovery ends a set with no holder once
/// the origins were asked and none serves, and no other set.
#[test]
fn a_config_fault_ends_only_a_set_with_no_holder() {
    use crate::targets::ResolveConfigFault;
    let fault = || {
        Err(anyhow::Error::new(ResolveConfigFault(
            "bad registry".into(),
        )))
    };
    let ends = |set: &SourceSet<'_, WithOrigins>| {
        set.exhausted(U256::ZERO, false)
            .is_some_and(|e| e.downcast_ref::<ResolveConfigFault>().is_some())
    };
    let now = Instant::now();
    let empty = || SourceSet::new(&WithOrigins, [0; 32], Arc::default(), Vec::new());
    let mut set = empty();
    set.discovery_done(fault(), now, U256::ZERO);
    assert!(!ends(&set), "the origins come first");
    set.origins_done(Err(anyhow::anyhow!("rpc down")));
    assert!(!ends(&set), "the origins were not asked");
    set.discovery_done(fault(), now, U256::ZERO);
    set.origins_done(Ok(Vec::new()));
    assert!(ends(&set));
    // A later discovery without the fault clears it.
    set.discovery_done(Ok(Vec::new()), now, U256::ZERO);
    set.origins_done(Ok(Vec::new()));
    assert!(!ends(&set));

    let mut held = SourceSet::new(&WithOrigins, [0; 32], Arc::default(), vec![holder(A, 1.0)]);
    held.discovery_done(fault(), now, U256::ZERO);
    held.origins_done(Ok(Vec::new()));
    assert!(held.exhausted(U256::ZERO, false).is_none());
    let mut served = empty();
    served.discovery_done(fault(), now, U256::ZERO);
    served.origins_done(Ok(vec![origin(O, 1.0)]));
    assert!(served.exhausted(U256::ZERO, false).is_none());
}

/// A node declined, and the one origin lacks the blob: the fetch ends with why
/// the node declined, and does not claim that nobody holds the blob.
#[test]
fn an_origin_that_lacks_the_blob_keeps_why_the_nodes_declined() -> anyhow::Result<()> {
    let mut set = SourceSet::new(&WithOrigins, [0; 32], Arc::default(), vec![holder(A, 1.0)]);
    let now = Instant::now();
    let declined = refused(decdn_protocol::client::StreamError::Declined);
    set.record_fault(A, &declined, None, now, U256::ZERO);
    set.discovery_done(Ok(Vec::new()), now, U256::ZERO);
    set.origins_done(Ok(vec![Holder {
        discovered_holder: false,
        ..origin(O, 1.0)
    }]));
    let absent = refused(decdn_protocol::client::StreamError::NotFound);
    for _ in 0..super::ABSENT_AFTER_NOT_FOUND {
        set.record_fault(O, &absent, None, now, U256::ZERO);
    }
    // The absence mark asks for a fresh discovery, and an origin round after it.
    set.discovery_done(Ok(Vec::new()), now, U256::ZERO);
    set.origins_done(Ok(Vec::new()));
    let err = set
        .exhausted(U256::ZERO, false)
        .ok_or_else(|| anyhow::anyhow!("no source serves"))?;
    anyhow::ensure!(
        err.downcast_ref::<super::NoNodeWillServe>().is_some(),
        "{err:#}"
    );
    Ok(())
}

/// The node is priced out, and the origin answered and then stalled: the
/// funding step that brings the node back runs. An origin that can serve holds
/// the step back.
#[test]
fn a_cooling_origin_holds_no_funding_step_back() {
    let mut set = SourceSet::new(&WithOrigins, [0; 32], Arc::default(), vec![holder(A, 1.0)]);
    let now = Instant::now();
    let unfunded = refused(decdn_protocol::client::StreamError::Unfunded);
    set.record_fault(A, &unfunded, None, now, U256::ZERO);
    set.discovery_done(Ok(Vec::new()), now, U256::ZERO);
    set.origins_done(Ok(vec![origin(O, 1.0)]));
    assert!(set.exhausted(U256::ZERO, false).is_none(), "O can serve");
    let stalled = anyhow::Error::new(crate::PullStalled {
        after: Duration::from_secs(10),
        floor_bps: 1,
    });
    set.record_fault(O, &stalled, None, now, U256::ZERO);
    set.discovery_done(Ok(Vec::new()), now, U256::ZERO);
    set.origins_done(Ok(Vec::new()));
    assert!(
        set.exhausted(U256::ZERO, false)
            .is_some_and(|e| e.downcast_ref::<NoAffordableSource>().is_some())
    );
}

/// A round that could not ask the origins does not count: the fetch goes on,
/// and asks them after its next discovery.
#[test]
fn origins_that_could_not_be_asked_are_asked_again() {
    use decdn_protocol::client::StreamError;
    let now = Instant::now();
    for fault in [
        None,
        Some(StreamError::Declined),
        Some(StreamError::Unfunded),
    ] {
        let holders = fault.iter().map(|_| holder(A, 1.0)).collect();
        let mut set = SourceSet::new(&WithOrigins, [0; 32], Arc::default(), holders);
        if let Some(error) = fault.clone() {
            set.record_fault(A, &refused(error), None, now, U256::ZERO);
        }
        set.discovery_done(Ok(Vec::new()), now, U256::ZERO);
        assert!(set.wants_origins(now, U256::ZERO, false, &HashSet::new()));
        set.origins_done(Err(anyhow::anyhow!("rpc down")));
        assert!(
            !set.wants_origins(now, U256::ZERO, false, &HashSet::new()),
            "{fault:?}: not before the next discovery"
        );
        assert!(set.exhausted(U256::ZERO, false).is_none(), "{fault:?}");
        let later = now + Duration::from_mins(10);
        assert!(
            set.wants_discovery(later, U256::ZERO, 0, false),
            "{fault:?}"
        );
        set.discovery_done(Ok(Vec::new()), later, U256::ZERO);
        assert!(
            set.wants_origins(later, U256::ZERO, false, &HashSet::new()),
            "{fault:?}"
        );
    }
}

/// The origins answered once. A later round that could not ask them leaves open
/// whether one has the blob since, so the fetch does not end as missing.
#[test]
fn an_unread_later_round_does_not_end_the_fetch_as_missing() {
    let missing = |set: &SourceSet<'_, WithOrigins>| {
        set.exhausted(U256::ZERO, false)
            .is_some_and(|e| e.downcast_ref::<crate::NoSourceHasBlob>().is_some())
    };
    let now = Instant::now();
    let node = non_holder(A, 1.0);
    let mut set = SourceSet::new(&WithOrigins, [0; 32], Arc::default(), vec![node]);
    let absent = refused(decdn_protocol::client::StreamError::NotFound);
    for _ in 0..super::ABSENT_AFTER_NOT_FOUND {
        set.record_fault(A, &absent, None, now, U256::ZERO);
    }
    set.discovery_done(Ok(Vec::new()), now, U256::ZERO);
    set.origins_done(Ok(Vec::new()));
    assert!(missing(&set));
    set.discovery_done(Ok(Vec::new()), now, U256::ZERO);
    set.origins_done(Err(anyhow::anyhow!("rpc down")));
    assert!(!missing(&set));
}

/// A usable node that may take none of the work left keeps no origin out.
#[test]
fn a_node_with_no_work_left_keeps_no_origin_out() {
    let mut set = SourceSet::new(&WithOrigins, [0; 32], Arc::default(), vec![holder(A, 1.0)]);
    let now = Instant::now();
    set.discovery_done(Ok(Vec::new()), now, U256::ZERO);
    assert!(!set.wants_origins(now, U256::ZERO, false, &HashSet::new()));
    set.discovery_done(Ok(Vec::new()), now, U256::ZERO);
    assert!(set.wants_origins(now, U256::ZERO, false, &HashSet::from([A])));
}

/// A provider whose every other source is paid through another pool, in a pass
/// still to come.
struct RoutedAway;

impl SourceProvider for RoutedAway {
    type Source = ScriptedSource;
    fn discover(&self, _hash: [u8; 32]) -> SourceFuture<'_, Vec<Holder>> {
        Box::pin(async { Ok(Vec::new()) })
    }
    fn routed_elsewhere(&self) -> bool {
        true
    }
    fn connect<'a>(
        &'a self,
        _holder: &'a Holder,
        _ended: &'a tokio_util::sync::CancellationToken,
    ) -> SourceFuture<'a, StreamCandidate<ScriptedSource>> {
        Box::pin(async { anyhow::bail!("tests call lane_built directly") })
    }
}

/// A set that no source of this pool serves ends once a discovery looked, so
/// the pass of the other pool starts at once. One that a source of this pool
/// can serve, or that a top-up can bring back, goes on.
#[test]
fn a_set_paid_only_through_another_pool_ends_its_pass() {
    let now = Instant::now();
    let set = |holders| SourceSet::new(&RoutedAway, [0; 32], Arc::default(), holders);
    let mut empty = set(Vec::new());
    assert!(empty.exhausted(U256::ZERO, false).is_none());
    empty.discovery_done(Ok(Vec::new()), now, U256::ZERO);
    assert!(
        empty
            .exhausted(U256::ZERO, false)
            .is_some_and(|e| e.to_string().contains("another pool"))
    );

    let mut asked = set(vec![holder(A, 1.0)]);
    asked.discovery_done(Ok(Vec::new()), now, U256::ZERO);
    asked.origins_done(Ok(Vec::new()));
    assert!(asked.exhausted(U256::ZERO, false).is_none(), "A can serve");
    asked.record_fault(A, &anyhow::anyhow!("reset"), None, now, U256::ZERO);
    assert!(
        asked
            .exhausted(U256::ZERO, false)
            .is_some_and(|e| e.to_string().contains("another pool"))
    );

    let mut priced_out = set(vec![holder(A, 1.0)]);
    priced_out.record_fault(A, &unfunded(), None, now, U256::ZERO);
    priced_out.discovery_done(Ok(Vec::new()), now, U256::ZERO);
    priced_out.origins_done(Ok(Vec::new()));
    assert!(
        priced_out
            .exhausted(U256::ZERO, false)
            .is_some_and(|e| e.downcast_ref::<NoAffordableSource>().is_some())
    );
}

/// A standby is a node: one that can serve keeps the origins out, one that
/// waits for a lane build holds back a known origin, and a known origin never
/// holds a standby back.
#[test]
fn a_standby_comes_before_every_origin() {
    let mut set = SourceSet::new(
        &WithOrigins,
        [0; 32],
        Arc::default(),
        vec![holder(A, 1.0), standby(B, 90.0)],
    );
    let now = Instant::now();
    let none = HashSet::new();
    let next_standby = |set: &SourceSet<'_, WithOrigins>, at| {
        set.next_standby(at, U256::ZERO, &HashSet::new(), |_| true)
            .map(|h| h.provider)
    };
    let declined = refused(decdn_protocol::client::StreamError::Declined);
    set.record_fault(A, &declined, None, now, U256::ZERO);
    set.discovery_done(Ok(Vec::new()), now, U256::ZERO);
    assert!(
        !set.wants_origins(now, U256::ZERO, false, &HashSet::new()),
        "B can serve"
    );
    assert_eq!(next_standby(&set, now), Some(B));

    set.record_fault(B, &anyhow::anyhow!("reset"), None, now, U256::ZERO);
    set.discovery_done(Ok(Vec::new()), now, U256::ZERO);
    assert!(
        set.wants_origins(now, U256::ZERO, false, &HashSet::new()),
        "B cools"
    );
    set.origins_done(Ok(vec![origin(O, 1.0)]));
    assert_eq!(next_standby(&set, now), None);
    assert!(!set.nodes_in_play(now, U256::ZERO, &none));

    let cooled = now + COOL_BASE;
    assert_eq!(next_standby(&set, cooled), Some(B), "O holds B back never");
    let _ = set.lane_built(B, Err(anyhow::anyhow!("rpc down")), cooled);
    assert!(set.nodes_in_play(cooled, U256::ZERO, &none), "O waits");
}

/// The funding step waits for the origins, so before they are asked a
/// priced-out holder holds no standby back: the fetch would otherwise wait for
/// a step that cannot come. Once they were asked and none serves, the step
/// comes before the standby again.
#[test]
fn a_priced_out_holder_lets_a_standby_start_before_the_origins_are_asked() {
    let mut set = SourceSet::new(
        &WithOrigins,
        [0; 32],
        Arc::default(),
        vec![holder(A, 1.0), standby(B, 90.0)],
    );
    let now = Instant::now();
    let next_standby = |set: &SourceSet<'_, WithOrigins>| {
        set.next_standby(now, U256::ZERO, &HashSet::new(), |_| true)
            .map(|h| h.provider)
    };
    set.record_fault(A, &unfunded(), None, now, U256::ZERO);
    set.discovery_done(Ok(Vec::new()), now, U256::ZERO);
    assert!(!set.wants_origins(now, U256::ZERO, false, &HashSet::new()));
    assert!(set.exhausted(U256::ZERO, false).is_none());
    assert_eq!(next_standby(&set), Some(B));

    set.origins_done(Ok(vec![origin(O, 1.0)]));
    assert_eq!(next_standby(&set), Some(B), "O can serve: no step comes");
    let declined = refused(decdn_protocol::client::StreamError::Declined);
    set.record_fault(O, &declined, None, now, U256::ZERO);
    set.discovery_done(Ok(Vec::new()), now, U256::ZERO);
    assert!(
        !set.wants_origins(now, U256::ZERO, false, &HashSet::new()),
        "B can serve"
    );
    assert_eq!(next_standby(&set), None);
    assert!(
        set.exhausted(U256::ZERO, false)
            .is_some_and(|e| e.downcast_ref::<NoAffordableSource>().is_some())
    );
}

/// The origin round names an operator the fetch knows as a standby: it stays a
/// node, and a standby until an answer says it holds the blob.
#[test]
fn a_standby_the_origin_round_names_stays_a_node() {
    let mut set = SourceSet::new(
        &WithOrigins,
        [0; 32],
        Arc::default(),
        vec![standby(A, 1.0), standby(B, 1.0)],
    );
    set.origins_done(Ok(vec![
        origin(A, 5.0),
        Holder {
            role: crate::SourceRole::Origin,
            ..non_holder(B, 5.0)
        },
    ]));
    let tier = |p| {
        set.holder(p).map(|h| {
            (
                (h.role == crate::SourceRole::Origin),
                (h.role == crate::SourceRole::Standby),
            )
        })
    };
    assert_eq!(tier(A), Some((false, false)));
    assert_eq!(tier(B), Some((false, true)));
}

/// A give-up names both why nodes declined and what the origins did.
#[test]
fn a_give_up_names_the_declines_and_the_origins() {
    let mut set = SourceSet::new(&WithOrigins, [0; 32], Arc::default(), vec![holder(A, 1.0)]);
    let declined = refused(decdn_protocol::client::StreamError::Declined);
    set.record_fault(A, &declined, None, Instant::now(), U256::ZERO);
    let err = set.gave_up(crate::GaveUp {
        idle: Duration::from_mins(10),
    });
    assert!(err.downcast_ref::<crate::GaveUp>().is_some());
    assert!(err.downcast_ref::<super::SourcesDeclined>().is_some());
    assert!(err.downcast_ref::<crate::OriginsNote>().is_some());
}

/// A node that lacks the blob, known beside a holder.
fn standby(provider: Address, rtt_ms: f64) -> Holder {
    Holder {
        role: crate::SourceRole::Standby,
        ..non_holder(provider, rtt_ms)
    }
}

const C: Address = Address::repeat_byte(0xC3);

/// The provider of the standby `set` starts at `now`, when every source has
/// work left.
fn next_standby(set: &SourceSet<'_, FakeProvider>, now: Instant, deposit: U256) -> Option<Address> {
    set.next_standby(now, deposit, &HashSet::new(), |_| true)
        .map(|h| h.provider)
}

/// A pool that does not pay a source's rate.
fn unfunded() -> anyhow::Error {
    anyhow::Error::new(crate::UpstreamRefused::mid_stream(
        decdn_protocol::client::StreamError::Unfunded,
    ))
}

/// A standby is never an ordinary start, and starts only once the holder
/// cools after a fault: the nearest standby first.
#[test]
fn a_standby_starts_only_while_no_holder_can() {
    let p = provider(vec![]);
    let mut set = SourceSet::new(
        &p,
        [0; 32],
        Arc::default(),
        vec![holder(A, 90.0), standby(C, 2.0), standby(B, 1.0)],
    );
    let now = Instant::now();
    let nearest = set.next_to_start(now, U256::ZERO, &HashSet::new());
    assert_eq!(nearest.map(|h| h.provider), Some(A));
    let busy = HashSet::from([A]);
    assert!(set.next_to_start(now, U256::ZERO, &busy).is_none());
    assert_eq!(next_standby(&set, now, U256::ZERO), None, "A can start");

    set.record_fault(A, &anyhow::anyhow!("reset"), None, now, U256::ZERO);
    assert_eq!(next_standby(&set, now, U256::ZERO), Some(B));
    assert_eq!(
        next_standby(&set, now + COOL_BASE, U256::ZERO),
        None,
        "A has cooled"
    );
}

/// A holder that waits for a stream permit or for its next lane build comes
/// before every standby, and so does one held off while a top-up settles or
/// one that waits for a top-up.
#[test]
fn a_waiting_holder_comes_before_every_standby() {
    let p = provider(vec![]);
    let now = Instant::now();
    let fresh = || {
        SourceSet::new(
            &p,
            [0; 32],
            Arc::new(PeerHealth::default()),
            vec![holder(A, 90.0), standby(B, 1.0)],
        )
    };

    let mut permit = fresh();
    permit.start_refused(A, now + Duration::from_secs(1));
    assert!(
        permit
            .next_to_start(now, U256::ZERO, &HashSet::new())
            .is_none()
    );
    assert_eq!(next_standby(&permit, now, U256::ZERO), None, "permit");

    let mut build = fresh();
    let failed = build.lane_built(A, Err(anyhow::anyhow!("rpc down")), now);
    assert!(failed.is_err());
    assert!(
        build
            .next_to_start(now, U256::ZERO, &HashSet::new())
            .is_none()
    );
    assert_eq!(next_standby(&build, now, U256::ZERO), None, "build");

    let settling = fresh();
    settling.health.hold(A, now + Duration::from_secs(1));
    assert!(
        settling
            .next_to_start(now, U256::ZERO, &HashSet::new())
            .is_none()
    );
    assert_eq!(next_standby(&settling, now, U256::ZERO), None, "settling");

    let mut priced_out = fresh();
    priced_out.record_fault(A, &unfunded(), None, now, U256::ZERO);
    assert!(
        priced_out
            .next_to_start(now, U256::ZERO, &HashSet::new())
            .is_none()
    );
    assert_eq!(next_standby(&priced_out, now, U256::ZERO), None, "unfunded");
}

/// A holder with no work left that it may take does not hold a standby back.
#[test]
fn a_holder_with_no_work_left_lets_a_standby_start() {
    let p = provider(vec![]);
    let set = SourceSet::new(
        &p,
        [0; 32],
        Arc::default(),
        vec![holder(A, 90.0), standby(B, 1.0)],
    );
    let next = set.next_standby(Instant::now(), U256::ZERO, &HashSet::new(), |h| {
        h.provider != A
    });
    assert_eq!(next.map(|h| h.provider), Some(B));
}

/// With the only holder priced out, the set looks for others once and then
/// asks for funds, although a standby could start. A standby left beside a
/// holder that declined asks for neither.
#[test]
fn a_top_up_comes_before_a_standby() -> anyhow::Result<()> {
    let p = provider(vec![]);
    let now = Instant::now();
    let holders = || vec![holder(A, 10.0), standby(B, 20.0)];
    let mut set = SourceSet::new(&p, [0; 32], Arc::default(), holders());
    set.record_fault(A, &unfunded(), None, now, U256::ZERO);
    assert!(set.wants_discovery(now, U256::ZERO, 0, false));
    set.discovery_done(Ok(vec![]), now, U256::ZERO);
    let err = set
        .exhausted(U256::ZERO, false)
        .ok_or_else(|| anyhow::anyhow!("the holder waits for funds"))?;
    assert!(
        err.downcast_ref::<NoAffordableSource>().is_some(),
        "{err:#}"
    );
    // Refused again at a raised deposit: the set looks again at once, before
    // its backoff ends, so the next step does not wait.
    let raised = U256::from(1);
    set.record_fault(A, &unfunded(), None, now, raised);
    assert!(set.wants_discovery(now, raised, 0, false));

    let mut set = SourceSet::new(&p, [0; 32], Arc::default(), holders());
    set.record_fault(
        A,
        &rejected(decdn_protocol::client::VoucherRejectReason::BadSignature),
        None,
        now,
        U256::ZERO,
    );
    assert!(!set.wants_discovery(now, U256::ZERO, 0, false));
    assert!(set.exhausted(U256::ZERO, false).is_none(), "B is left");
    assert_eq!(next_standby(&set, now, U256::ZERO), Some(B));
    Ok(())
}

/// A standby record never replaces a holder's, and a holder's replaces a
/// standby's.
#[test]
fn a_holder_answer_replaces_a_standby_and_not_the_reverse() {
    let p = provider(vec![]);
    let mut set = SourceSet::new(
        &p,
        [0; 32],
        Arc::default(),
        vec![holder(A, 10.0), standby(B, 20.0)],
    );
    set.holders_arrived(vec![standby(A, 1.0), holder(B, 5.0)]);
    let rank = |provider| {
        set.holder(provider)
            .map(|h| ((h.role == crate::SourceRole::Standby), h.rank))
    };
    assert_eq!(rank(A), Some((false, 10.0)));
    assert_eq!(rank(B), Some((false, 5.0)));
    assert_eq!(set.holders().len(), 2);
}

/// A discovery that finds nothing new but standbys doubles the wait before
/// the next one. One that turns a standby into a holder resets it.
#[test]
fn new_standbys_do_not_reset_the_discovery_backoff() {
    let p = provider(vec![]);
    let mut set = SourceSet::new(&p, [0; 32], Arc::default(), vec![holder(A, 10.0)]);
    let now = Instant::now();
    set.discovery_done(Ok(vec![]), now, U256::ZERO);
    set.discovery_done(Ok(vec![standby(B, 20.0)]), now, U256::ZERO);
    assert_eq!(set.next_wake(now), Some(now + 2 * DISCOVERY_BASE));
    set.discovery_done(Ok(vec![holder(B, 20.0)]), now, U256::ZERO);
    assert_eq!(set.next_wake(now), None, "the set looks again at once");
}

/// A cooling standby wakes the loop when it may be asked again.
#[test]
fn a_cooling_standby_wakes_the_loop() {
    let p = provider(vec![]);
    let mut set = SourceSet::new(&p, [0; 32], Arc::default(), vec![standby(B, 1.0)]);
    let now = Instant::now();
    set.record_fault(B, &anyhow::anyhow!("reset"), None, now, U256::ZERO);
    assert_eq!(set.next_wake(now), Some(now + COOL_BASE));
}

/// A standby that said `NotFound` until it counted as absent is asked again
/// once an answer reports that it holds the blob.
#[test]
fn an_upgraded_standby_is_no_longer_absent() {
    let p = provider(vec![]);
    let mut set = SourceSet::new(&p, [0; 32], Arc::default(), vec![standby(B, 1.0)]);
    let mut now = Instant::now();
    for _ in 0..super::ABSENT_AFTER_NOT_FOUND {
        set.record_fault(B, &not_found(), None, now, U256::ZERO);
        now += Duration::from_mins(5);
    }
    set.discovery_done(Ok(vec![]), now, U256::ZERO);
    assert!(set.exhausted(U256::ZERO, false).is_some(), "absent");
    set.holders_arrived(vec![holder(B, 1.0)]);
    assert!(set.exhausted(U256::ZERO, false).is_none(), "B holds it now");
}

/// While a standby streams, a priced-out holder asks for no discovery.
#[test]
fn a_running_standby_needs_no_discovery() {
    let p = provider(vec![]);
    let now = Instant::now();
    let mut set = SourceSet::new(
        &p,
        [0; 32],
        Arc::default(),
        vec![holder(A, 10.0), standby(B, 20.0)],
    );
    set.record_fault(A, &unfunded(), None, now, U256::ZERO);
    assert!(!set.wants_discovery(now, U256::ZERO, 1, false));
}

/// A holder priced out holds a standby back only while the funding step can
/// come: beside a holder that cools after a fault it cannot, so the standby
/// starts. Once the other holder left the fetch, the step comes first again.
#[test]
fn a_priced_out_holder_beside_a_cooling_one_lets_a_standby_start() {
    let p = provider(vec![]);
    let now = Instant::now();
    let mut set = SourceSet::new(
        &p,
        [0; 32],
        Arc::default(),
        vec![holder(A, 10.0), holder(B, 20.0), standby(C, 30.0)],
    );
    set.record_fault(B, &unfunded(), None, now, U256::ZERO);
    assert_eq!(next_standby(&set, now, U256::ZERO), None, "A can start");
    set.record_fault(A, &anyhow::anyhow!("reset"), None, now, U256::ZERO);
    assert_eq!(next_standby(&set, now, U256::ZERO), Some(C));
    let idle = set.next_standby(now, U256::ZERO, &HashSet::new(), |h| h.provider != A);
    assert!(idle.is_none(), "A has no work left, so the top-up is next");

    let bad = rejected(decdn_protocol::client::VoucherRejectReason::BadSignature);
    set.record_fault(A, &bad, None, now, U256::ZERO);
    assert_eq!(next_standby(&set, now, U256::ZERO), None, "the top-up");
}

/// Once every holder declined, a standby's `NotFound` does not turn the end
/// into not-found: the error keeps why the holders declined. A holder that
/// lacks the blob itself still does.
#[test]
fn a_standbys_miss_keeps_why_the_holders_declined() -> anyhow::Result<()> {
    let end = |second: Holder| -> anyhow::Result<anyhow::Error> {
        let p = provider(vec![]);
        let mut now = Instant::now();
        let mut set = SourceSet::new(&p, [0; 32], Arc::default(), vec![holder(A, 10.0), second]);
        let bad = rejected(decdn_protocol::client::VoucherRejectReason::BadSignature);
        set.record_fault(A, &bad, None, now, U256::ZERO);
        for _ in 0..super::ABSENT_AFTER_NOT_FOUND {
            set.record_fault(B, &not_found(), None, now, U256::ZERO);
            now += Duration::from_mins(5);
        }
        assert!(
            set.exhausted(U256::ZERO, false).is_none(),
            "looks once more"
        );
        set.discovery_done(Ok(vec![]), now, U256::ZERO);
        set.exhausted(U256::ZERO, false)
            .ok_or_else(|| anyhow::anyhow!("no source is left"))
    };
    let err = end(standby(B, 20.0))?;
    let declined = err
        .downcast_ref::<super::NoNodeWillServe>()
        .ok_or_else(|| anyhow::anyhow!("not the holders' reason: {err:#}"))?;
    assert_eq!(
        declined.reasons,
        vec![super::DeclineReason::Voucher(
            decdn_protocol::client::VoucherRejectReason::BadSignature
        )]
    );
    let err = end(non_holder(B, 20.0))?;
    assert!(
        err.downcast_ref::<super::NoSourceHasBlob>().is_some(),
        "{err:#}"
    );
    Ok(())
}

/// The context of a give-up names each reason a source declined for.
#[test]
fn sources_declined_names_every_reason() {
    use super::DeclineReason;
    let declined = super::SourcesDeclined {
        reasons: vec![
            DeclineReason::Voucher(decdn_protocol::client::VoucherRejectReason::BadSignature),
            DeclineReason::Refused,
            DeclineReason::RateAboveCeiling,
        ],
    };
    assert_eq!(
        declined.to_string(),
        "nodes left this fetch: one rejected this client's vouchers (BadSignature); one declined \
         the blob; one quoted a stream above its rate ceiling"
    );
}
