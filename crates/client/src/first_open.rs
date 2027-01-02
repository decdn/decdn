//! The first open of a blob: learn a size one source signs before
//! [`crate::acquire`] runs, with the same recovery as [`crate::acquire`].
//!
//! A caller with no proven size for a blob opens one source's pull for its
//! header, and the size its proof proves is the fetch's size. That open is a
//! delivery
//! like any other: a source that faults cools and another is tried, a lane
//! build that fails backs off, a pull-through target that keeps saying it
//! lacks the blob is marked absent ([`crate::Holder::discovered_holder`]), and
//! discovery runs when nothing can start. The open ends on a
//! header, a fatal fault, a unanimous verdict of the sources, or the stop
//! policy. A lane build still in flight when the open ends is awaited for a
//! bounded time, as [`crate::acquire`] awaits its own. The lane it builds stays cached in the
//! [`SourceSet`].

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::Arc;

use alloy::primitives::{Address, U256};
use futures_util::StreamExt as _;
use futures_util::stream::FuturesUnordered;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::credential::{CredentialSlot, CredentialView, FundingNeeded, QuoteMax, unix_now};
use crate::fault::{Fault, classify};
use crate::ledgers::LaneLedgers;
use crate::recovery::{RecoveryGate, SwapStep, after_step};
use crate::scheduler::{
    Connecting, connect_future, drain_builds, fold_late_escrow, key_spend, next_opt,
    sleep_until_opt,
};
use crate::source::{Funder, SourceFuture, SourceStream};
use crate::source_set::{
    BUILD_RETRY_BASE, Holder, NoAffordableSource, SourceProvider, SourceRole, SourceSet,
};
use crate::stop::StopPolicy;
use crate::streamer::StreamCandidate;

/// Run `open` on one source of `sources` at a time, nearest first, until one
/// answers, and return that source's provider and answer. A standby
/// ([`SourceRole::Standby`]) is tried only when no other source can be, and it
/// holds none back: another source that can start meanwhile is tried beside
/// it, and the first answer wins.
///
/// Each source's lane is built through [`SourceProvider::connect`] on first
/// use and stays cached in `sources`. A build error is chain-side: it backs
/// off and never blames the source. An `open` error is classified
/// ([`crate::classify`]) and recorded on the source: a fatal fault ends the
/// open with that error, any other fault moves on to the next source. A
/// transient `open` error holds that source off for the first lane-build
/// retry wait (`BUILD_RETRY_BASE`).
/// When no source can start, discovery runs, with backoff, beside the open: a
/// source whose cooldown ends while a discovery is in flight is tried at once.
/// A set that starts with no holder at all discovers until one appears. A
/// holder the provider pushes ([`SourceProvider::arrivals`]) joins the set as
/// it comes. While more can come, no discovery runs and the set is not
/// exhausted. An answer counts as progress: it clears the source's absent mark and ticks
/// the stop policy's clock.
///
/// A source refusing the open for the deposit (`Unfunded`) is parked until
/// the deposit rises. When every source but a standby is parked or cannot
/// serve and a fresh
/// discovery finds nothing new, the open reaches the fetch's one funding
/// recovery point: it runs a step through `funder` under the fetch's `gate`,
/// the same step [`crate::acquire`] runs, and asks the parked sources again
/// at the raised deposit, or at the same deposit after a step that settles.
/// A delegated fetch passes its `credentials`: the step is then the bounded
/// wait for a swapped credential, and the open ends with a typed
/// [`crate::FundingNeeded`], as [`crate::acquire`] does. `ledgers` is the
/// registry of a run whose fetches share lanes: every voucher the run signed
/// under the capability's key counts against its cap, at whichever node.
///
/// The stop never interrupts a funding step: a give-up or a halt takes
/// effect once the step returns. A halt does end the wait for a swapped
/// credential, which sends nothing on-chain. A lane build still in flight when the stop
/// fires is awaited for at most 30 s, so the stop does not drop it in the
/// middle of an on-chain `topUp` or `openPool` unless it outlasts that bound.
/// A caller that drops the open skips this wait.
///
/// # Errors
///
/// - a fatal fault ([`crate::Fault::Fatal`]) `open` returned, verbatim;
/// - a fatal lane build, wrapped in [`crate::LaneBuildFault`]: one that may
///   have escrowed USDC no record credits, which a retry would escrow again.
///   A build that ends so after the stop overrides the stop, which survives
///   on it only as text;
/// - [`crate::NoAffordableSource`], [`crate::NoSourceHasBlob`] or
///   [`crate::PriceAboveLimit`] on a
///   unanimous verdict of the sources, or [`crate::PoolReplaced`] when the
///   recovery step opened a new pool;
/// - [`crate::GaveUp`] once the stop policy's limit passes without an answer;
/// - a halt once a sibling bundle entry ends the pull: the pull ends with the
///   sibling's error instead.
pub async fn first_open<'p, P, F, T, O, Fut>(
    sources: &mut SourceSet<'p, P>,
    stop: &StopPolicy,
    funder: &F,
    gate: &RecoveryGate,
    credentials: Option<&CredentialSlot>,
    ledgers: Option<&LaneLedgers>,
    open: O,
) -> anyhow::Result<(Address, T)>
where
    P: SourceProvider,
    F: Funder,
    O: Fn(Arc<StreamCandidate<P::Source>>) -> Fut,
    Fut: Future<Output = anyhow::Result<T>>,
{
    let mut connecting: FuturesUnordered<Connecting<'p, P::Source>> = FuturesUnordered::new();
    let ended = CancellationToken::new();
    let opened = open_loop(
        sources,
        stop,
        funder,
        gate,
        credentials,
        ledgers,
        &open,
        &mut connecting,
        &ended,
    )
    .await;
    // A build still in flight here serves an open that ended on a stop or an
    // error: one that reaches its `openPool` or `topUp` from now on sends
    // none, and one queued on the open or `topUp` lock ends at once.
    ended.cancel();
    if opened.is_ok() {
        stop.clock.tick();
    }
    // A lane build in flight as the open ends may be in the middle of an
    // on-chain top-up: await it before returning.
    let late = drain_builds(&mut connecting, None).await;
    fold_late_escrow(opened, late)
}

/// Await `fut`, or never resolve without one. The future stays in its slot, so
/// a `select!` branch that loses leaves it to be polled again.
async fn poll_some<F: Future + Unpin>(fut: Option<&mut F>) -> F::Output {
    match fut {
        Some(fut) => fut.await,
        None => std::future::pending().await,
    }
}

/// The body of [`first_open`].
///
/// An attempt is a lane build, then the `open` on that lane. One attempt runs
/// at a time, or two when one of them is a standby's ([`next_source`]).
/// Discovery runs beside it in the same `select!`, so a slow discovery never
/// holds back a source whose cooldown ended. The stop is a branch of the same
/// `select!`: it leaves the loop with the lane build in flight still in
/// `connecting`, for [`first_open`] to drain ([`drain_builds`]). Each build
/// gets `ended`, which fires once the open has ended.
// One loop over the attempts in flight, a discovery and the late answers,
// whose select arms share its state.
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
async fn open_loop<'p, P, F, T, O, Fut>(
    sources: &mut SourceSet<'p, P>,
    stop: &StopPolicy,
    funder: &F,
    gate: &RecoveryGate,
    credentials: Option<&CredentialSlot>,
    ledgers: Option<&LaneLedgers>,
    open: &O,
    connecting: &mut FuturesUnordered<Connecting<'p, P::Source>>,
    ended: &CancellationToken,
) -> anyhow::Result<(Address, T)>
where
    P: SourceProvider,
    F: Funder,
    O: Fn(Arc<StreamCandidate<P::Source>>) -> Fut,
    Fut: Future<Output = anyhow::Result<T>>,
{
    // The pool deposit the built lanes report, ZERO before any lane exists.
    let mut deposit = U256::ZERO;
    // The recovery steps that topped up or settled, as this open last saw
    // them ([`RecoveryGate::step`]).
    let mut top_ups_seen = gate.top_ups();
    let mut delegate = Delegate::new(credentials, ledgers);
    // Sources a transient `open` error holds off, until the instant given.
    let mut held_off: HashMap<Address, Instant> = HashMap::new();
    // The opens in flight, each with its source and the credential generation
    // it started under.
    let mut opening = FuturesUnordered::new();
    let attempt = |provider: Address, generation: u64, lane| {
        let answer = open(lane);
        async move { (provider, generation, answer.await) }
    };
    // The sources in `connecting` or `opening`.
    let mut in_flight: HashSet<Address> = HashSet::new();
    let mut discovering: Option<SourceFuture<'p, Vec<Holder>>> = None;
    // Whether `discovering` is an origin round rather than a discovery.
    let mut asking_origins = false;
    let mut arrivals: Option<SourceStream<'p, Holder>> = sources.provider().arrivals();
    loop {
        // A halt starts nothing more, so no lane build starts after it.
        stop.ensure_running()?;
        let now = Instant::now();
        held_off.retain(|_, until| *until > now);
        // Before the pick: a swap clears what the sources refused, and nothing
        // else wakes the loop to pick them again.
        delegate.follow_swap(sources);
        if let Some(holder) = next_source(sources, now, deposit, &held_off, &in_flight) {
            if holder.role == SourceRole::Standby {
                sources.log_standby(&holder);
            }
            in_flight.insert(holder.provider);
            match sources.cached_lane(holder.provider) {
                Some(lane) => {
                    deposit = deposit.max(lane_deposit(&lane));
                    opening.push(attempt(holder.provider, delegate.generation_seen, lane));
                }
                None => connecting.push(connect_future(sources.provider(), holder, ended)),
            }
        }
        let attempting = !in_flight.is_empty();
        // While answers can still arrive, they are what a discovery or an
        // origin round would wait for.
        let mut all_answered = discovering.is_none() && arrivals.is_none();
        if attempting {
            sources.origins_not_due();
        } else if all_answered && sources.wants_origins(now, deposit, false, &HashSet::new()) {
            asking_origins = true;
            discovering = Some(sources.provider().discover_origins(sources.hash()));
            all_answered = false;
        }
        if !attempting
            && all_answered
            && let Some(err) = sources.exhausted(deposit, false)
        {
            if err.downcast_ref::<NoAffordableSource>().is_none() {
                return Err(err);
            }
            // A delegated fetch waits for a swapped credential, as
            // [`crate::acquire`] does.
            if let Some(err) = delegate.step(sources, gate, stop, err).await? {
                deposit =
                    owner_step(sources, funder, gate, deposit, &mut top_ups_seen, err).await?;
            }
            continue;
        }
        if all_answered && sources.wants_discovery(now, deposit, in_flight.len(), false) {
            discovering = Some(sources.provider().discover(sources.hash()));
        }
        let holds = held_off.values().copied();
        let wake = sources.next_wake(now).into_iter().chain(holds).min();

        tokio::select! {
            biased;
            Some((provider, built)) = connecting.next(), if !connecting.is_empty() => {
                match sources.lane_built(provider, built, Instant::now()) {
                    Ok(lane) => {
                        deposit = deposit.max(lane_deposit(&lane));
                        opening.push(attempt(provider, delegate.generation_seen, lane));
                    }
                    // A build fault is chain-side and retries with backoff,
                    // unless it may have escrowed USDC no record credits: a
                    // retry escrows again.
                    Err(err) if matches!(classify(&err), Fault::Fatal(_)) => return Err(err),
                    Err(_) => {
                        in_flight.remove(&provider);
                    }
                }
            }
            Some((provider, generation, answer)) = opening.next(), if !opening.is_empty() => {
                in_flight.remove(&provider);
                match answer {
                    Ok(answer) => {
                        sources.record_progress(provider);
                        return Ok((provider, answer));
                    }
                    // The source is asked again under the new credential.
                    Err(err) if delegate.refused_before_swap(generation, &err) => {}
                    Err(err) => {
                        let at = Instant::now();
                        delegate.saw(&err);
                        if gate.settling(at) && sources.hold_while_settling(provider, &err, at) {
                            continue;
                        }
                        match sources.record_fault(provider, &err, None, at, deposit) {
                            Fault::Fatal(_) => return Err(err),
                            Fault::Transient => {
                                held_off.insert(provider, at + BUILD_RETRY_BASE);
                            }
                            Fault::Source | Fault::Unaffordable => {}
                        }
                    }
                }
            }
            found = poll_some(discovering.as_mut()), if discovering.is_some() => {
                discovering = None;
                if std::mem::take(&mut asking_origins) {
                    sources.origins_done(found);
                } else {
                    sources.discovery_done(found, Instant::now(), deposit);
                }
                arrivals = sources.provider().arrivals();
            }
            arrived = next_opt(&mut arrivals), if arrivals.is_some() => {
                if let Some(holder) = arrived {
                    sources.holders_arrived(vec![holder]);
                } else {
                    arrivals = None;
                    sources.arrivals_ended();
                }
            }
            () = sleep_until_opt(wake) => {}
            gave_up = stop.expired() => return Err(sources.gave_up(gave_up)),
            halted = stop.halted() => return Err(anyhow::Error::new(halted)),
        }
    }
}

/// The source to try next beside those `in_flight`. With none in flight: the
/// nearest ordinary node that can start and is not in `held_off`, a standby
/// when no ordinary node is left to wait for ([`SourceSet::next_standby`]), or
/// an origin of last resort when no node, a held-off one included, can serve
/// ([`SourceSet::nodes_in_play`]). Beside a standby: only an ordinary node.
/// Beside any other source: none.
fn next_source<P: SourceProvider>(
    sources: &SourceSet<'_, P>,
    now: Instant,
    deposit: U256,
    held_off: &HashMap<Address, Instant>,
    in_flight: &HashSet<Address>,
) -> Option<Holder> {
    let stands_by = |p: &Address| {
        sources
            .holder(*p)
            .is_some_and(|h| h.role == SourceRole::Standby)
    };
    if !in_flight.iter().all(stands_by) {
        return None;
    }
    let busy: HashSet<Address> = held_off.keys().chain(in_flight).copied().collect();
    let (origin, node) = match sources.next_to_start(now, deposit, &busy) {
        Some(next) if next.role == SourceRole::Origin => (Some(next), None),
        next => (None, next),
    };
    if !in_flight.is_empty() {
        return node;
    }
    node.or_else(|| sources.next_standby(now, deposit, &busy, &HashSet::new(), |_| true))
        .or_else(|| origin.filter(|_| !sources.nodes_in_play(now, deposit, &busy)))
}

/// The first open's recovery step for a pool owner at the exhausted set
/// `exhausted`: a top-up, a replacement, or a settle, through `funder` under
/// `gate`. `top_ups_seen` is the open's count of the gate's top-ups, which
/// the step brings up to date. Returns the deposit the open asks the sources
/// again at.
///
/// # Errors
///
/// Every end [`after_step`] names.
async fn owner_step<P, F>(
    sources: &SourceSet<'_, P>,
    funder: &F,
    gate: &RecoveryGate,
    deposit: U256,
    top_ups_seen: &mut u64,
    exhausted: anyhow::Error,
) -> anyhow::Result<U256>
where
    P: SourceProvider,
    F: Funder,
{
    let spent = sources
        .lanes_spent()
        .max(funder.pool_spent().unwrap_or(U256::ZERO));
    // The deposit now, as the lane contexts hold it: a sibling bundle entry's
    // step reaches them through the run's lane registry.
    let current = || sources.lanes_deposit();
    // A sibling entry may have priced a shared source out at a deposit above
    // this open's view of it.
    let seen = sources.priced_out_at(deposit);
    let raised = after_step(
        gate.step(funder, seen, top_ups_seen, current, spent).await,
        exhausted,
    )?;
    if raised > deposit {
        sources.credit_lanes(raised);
    }
    if raised <= seen {
        // A settling step: ask the priced-out sources again.
        sources.health().clear_unaffordable();
    }
    Ok(raised.max(deposit))
}

/// A first open's delegated credential: the slot, the run's lane registry, the
/// generation its built lanes sign under, and whether a node refused the
/// capability itself since.
struct Delegate<'a> {
    slot: Option<&'a CredentialSlot>,
    ledgers: Option<&'a LaneLedgers>,
    generation_seen: u64,
    capability_refused: bool,
}

impl<'a> Delegate<'a> {
    fn new(slot: Option<&'a CredentialSlot>, ledgers: Option<&'a LaneLedgers>) -> Self {
        Self {
            slot,
            ledgers,
            generation_seen: slot.map_or(0, CredentialSlot::generation),
            capability_refused: false,
        }
    }

    /// Note a source's open error.
    fn saw(&mut self, err: &anyhow::Error) {
        if crate::fault::refuses_capability(err) {
            self.capability_refused = true;
        }
    }

    /// Whether `err`, the end of an open that started at `generation`, is a
    /// node refusing the funding of a credential a swap has since replaced. It
    /// says nothing about the new credential.
    fn refused_before_swap(&self, generation: u64, err: &anyhow::Error) -> bool {
        let refused = self
            .slot
            .is_some_and(|slot| slot.generation() != generation)
            && classify(err) == Fault::Unaffordable;
        if refused {
            tracing::debug!(
                error = %decdn_common::redact::sanitize_err_chain(err),
                "a node refused a credential that a swap has replaced"
            );
        }
        refused
    }

    /// After a swap, drop the built lanes on another key, and renew those on
    /// the same one. What the sources refused under the old credential says
    /// nothing about the new one.
    fn follow_swap<P: SourceProvider>(&mut self, sources: &mut SourceSet<'_, P>) {
        let Some(slot) = self.slot else { return };
        if slot.generation() == self.generation_seen {
            return;
        }
        self.generation_seen = slot.generation();
        sources.drop_lanes(|lane| slot.is_stale(&lane.ctx));
        for lane in sources.built_lanes() {
            slot.renew(&lane.ctx);
        }
        sources.health().clear_unaffordable();
        self.capability_refused = false;
    }

    /// The recovery step at the exhausted set `exhausted` for a delegate: the
    /// bounded wait for a swapped credential. `Ok(None)` after a swap. A
    /// fetch with no slot gets `exhausted` back, for the owner's step.
    ///
    /// # Errors
    ///
    /// [`FundingNeeded::PublisherPool`] when the capability still covers the
    /// work, and [`FundingNeeded::NewCapability`] when no swap comes. A halt of
    /// `stop` ends the wait.
    async fn step<P: SourceProvider>(
        &self,
        sources: &SourceSet<'_, P>,
        gate: &RecoveryGate,
        stop: &StopPolicy,
        exhausted: anyhow::Error,
    ) -> anyhow::Result<Option<anyhow::Error>> {
        let Some(slot) = self.slot else {
            return Ok(Some(exhausted));
        };
        let view = CredentialView::of(
            &slot.current(),
            key_spend(slot, &sources.built_lanes(), self.ledgers),
            0,
            &QuoteMax::default(),
            unix_now(),
        );
        let cause = view.funding_cause(self.capability_refused);
        slot.report(view.wait_event(cause));
        let pool = slot.pool_id();
        let Some(cause) = cause else {
            return Err(exhausted.context(FundingNeeded::PublisherPool { pool }));
        };
        // The wait sends nothing on-chain, so a halt ends it.
        let swap = tokio::select! {
            swap = gate.swap_step(slot, self.generation_seen) => swap,
            halted = stop.halted() => return Err(anyhow::Error::new(halted)),
        };
        match swap {
            SwapStep::Swapped => Ok(None),
            SwapStep::NoProgress | SwapStep::TimedOut => {
                Err(exhausted.context(FundingNeeded::NewCapability { pool, cause }))
            }
        }
    }
}

/// The pool deposit `lane`'s context reports.
fn lane_deposit<S>(lane: &StreamCandidate<S>) -> U256 {
    lane.ctx.lock().map_or(U256::ZERO, |ctx| ctx.deposit)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // tests
mod tests;
