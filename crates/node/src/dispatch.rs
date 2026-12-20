//! Connection concurrency cap for all deCDN QUIC protocol handlers.
//!
//! # Problem
//!
//! The node's `Router` (`crate::router`) spawns one task per accepted QUIC
//! connection. It bounds the unfinished handshakes, not the connections. A
//! single attacker can exhaust the node's task capacity by flooding connections
//! faster than the idle timeout reaps them.
//!
//! # Solution
//!
//! [`ConnectionLimiter`] holds two pools of `security.max_concurrent_handlers`
//! slots each. Every deCDN-authored `ProtocolHandler::accept` implementation
//! takes a work slot first thing:
//!
//! - the **work** pool: a connection holds a work slot while it has work (its
//!   first-stream window, a stream in service) and for the short idle before
//!   a close (an unpaid `cdn/client/v1` connection, or one the idle pool
//!   refused);
//! - the **idle** pool: a handler that keeps a connection open between streams
//!   parks it there ([`Permit::park`]) and takes a work slot back when the next
//!   stream arrives ([`Permit::wake`]).
//!
//! A live connection always holds at least one slot, and two only for the
//! instant it moves between pools, so at most twice the cap of connections
//! are live (ADR 005 § Frame ceilings). The bound is per pool generation: a
//! reload that changes the cap builds new pools, and a connection from before
//! it keeps its old slot until it closes or next parks or wakes, which takes
//! the new slot from the new pools. A warm connection that waits in the idle
//! pool takes no work slot from a paying client (#2541). A full idle pool
//! costs only warmth: the handler closes the connection soon after its last
//! answer and the requester redials.
//!
//! # Preemption
//!
//! A full work pool does not refuse a newcomer while an unshielded connection
//! has held its work slot for [`PREEMPT_GRACE`]. The limiter gives the newcomer
//! the slot that has been up for grabs the longest, and closes its holder with
//! `preempted` (#3206). So a paid connection between two streams goes after the
//! unpaid ones that have outstayed the grace, however old it is.
//!
//! A connection's [`Shield`] is up while a stream that a payment proof credited
//! is in service and not stalled (ADR 005 § Stalled streams). It outlasts the
//! stream by the waiting that the stream still had paid for, at most
//! [`PREEMPT_GRACE`]. It stays up for good once the node serves the connection
//! free (ADR 005 § Quote rules). A shielded connection is never preempted.
//!
//! This is priority, not refusal: a flood of unpaid connections cannot lock
//! honest clients out, because each unpaid slot is up for grabs after the
//! grace, and an attacker keeps the pool only by dialing faster than the grace,
//! at the cost of a QUIC handshake per slot per grace, or by paying for half a
//! chunk per slot per grace. A connection that holds no work slot (parked) is
//! never preempted, and a parked connection that wakes into a full pool
//! preempts like a newcomer.
//!
//! The limiter keeps no per-source state. A source-address key binds no
//! attacker: a relay-routed connection carries no client address, so an
//! attacker that dials through a relay skips it for free, while honest peers
//! behind one NAT share its bucket (#2505).

use std::collections::BTreeMap;
use std::net::IpAddr;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use arc_swap::ArcSwapOption;
use decdn_protocol::APP_ERR_RATE_LIMITED;
use iroh::TransportAddr;
use iroh::endpoint::{Connection, VarInt};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError};
use tokio::time::Instant;

use crate::geo_filter::GeoFilter;
use crate::metrics::Metrics;
use decdn_common::config::ResolvedSecurity;

/// How long a connection that no payment shields keeps its work slot safe from
/// preemption, from the moment it took the slot. It covers an honest
/// requester's first answer and first proof (ADR 005 § Unpaid streams: the
/// node waits 2 s for the first voucher), and it equals the unpaid idle close,
/// so a connection that opens no stream closes before anyone can preempt it.
pub const PREEMPT_GRACE: Duration = Duration::from_secs(3);

/// A connection's exemption from preemption. A connection earns it with the
/// streams that a payment proof credited ([`Shield::earn`]), and keeps it for
/// good once the node serves the peer free ([`Shield::raise`]). Clones share
/// one state.
#[derive(Debug, Clone, Default)]
pub struct Shield(Arc<Mutex<ShieldState>>);

/// What a [`Shield`] rests on.
#[derive(Debug, Default)]
struct ShieldState {
    /// The node serves the connection free.
    free: bool,
    /// Credited streams in service that do not wait on their client.
    on_node: usize,
    /// Until when the connection's other credited streams keep the shield up, or
    /// kept it up: the latest instant that one of them stalls, would have stalled
    /// had it not ended, or ended.
    until: Option<Instant>,
    /// A newcomer took the connection's work slot over.
    preempted: bool,
}

impl Shield {
    fn state(&self) -> MutexGuard<'_, ShieldState> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Exempt the connection from preemption for the rest of its life.
    pub fn raise(&self) {
        self.state().free = true;
    }

    /// Shield the connection for one stream that a payment proof credited,
    /// until the stream stalls or ends.
    pub fn earn(&self) -> Earned {
        self.state().on_node += 1;
        Earned(self.clone())
    }

    /// Whether the connection is exempt from preemption.
    #[must_use]
    pub fn is_raised(&self) -> bool {
        let now = Instant::now();
        self.unprotected_since(now, now).is_none()
    }

    /// Since when nothing has protected a connection whose first grace ended at
    /// `grace_end`, or `None` while something does at `now`.
    fn unprotected_since(&self, grace_end: Instant, now: Instant) -> Option<Instant> {
        let state = self.state();
        if state.free || state.on_node > 0 {
            return None;
        }
        let since = state.until.map_or(grace_end, |until| until.max(grace_end));
        (since <= now).then_some(since)
    }
}

/// One credited stream's part in its connection's [`Shield`]. Its end adds no
/// time: the shield stays up until the stream's last wait would have stalled,
/// so a stream that had stalled leaves no shield behind.
#[derive(Debug)]
#[must_use = "the stream shields its connection until this drops"]
pub struct Earned(Shield);

impl Earned {
    /// Start a wait of the stream on its client. From `stalls_at` on, the
    /// stream shields nothing, until the guard drops.
    pub fn wait_on_client(&mut self, stalls_at: Instant) -> EarnedWait<'_> {
        let mut state = self.0.state();
        state.on_node = state.on_node.saturating_sub(1);
        state.until = state.until.max(Some(stalls_at));
        drop(state);
        EarnedWait(self)
    }

    /// Whether a newcomer took the connection's work slot over, which closes
    /// the connection.
    #[must_use]
    pub fn is_preempted(&self) -> bool {
        self.0.state().preempted
    }
}

impl Drop for Earned {
    fn drop(&mut self) {
        let mut state = self.0.state();
        state.on_node = state.on_node.saturating_sub(1);
        state.until = state.until.max(Some(Instant::now()));
    }
}

/// One wait of a credited stream on its client, from
/// [`Earned::wait_on_client`].
#[derive(Debug)]
#[must_use = "the wait ends when this drops"]
pub struct EarnedWait<'a>(&'a Earned);

impl Drop for EarnedWait<'_> {
    fn drop(&mut self) {
        self.0.0.state().on_node += 1;
    }
}

/// Closes a connection the limiter preempted.
type Closer = Arc<dyn Fn() + Send + Sync>;

/// One connection's hold on a work slot. The permit and its pool's holder
/// list share it, so a newcomer can take the slot over ([`Pools::preempt`]).
struct WorkHold {
    /// The key of the hold in [`Pools::holders`], increasing with `since`.
    seq: u64,
    /// When the connection took the slot.
    since: Instant,
    shield: Shield,
    close: Closer,
    /// The semaphore slot, or `None` once released or preempted. Whoever
    /// takes it out owns the in-flight gauge decrement.
    slot: Mutex<Option<OwnedSemaphorePermit>>,
}

impl WorkHold {
    /// Take the semaphore slot out, or `None` when it is already gone.
    fn take_slot(&self) -> Option<OwnedSemaphorePermit> {
        self.slot
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
    }

    /// Whether a newcomer took the slot over.
    fn is_preempted(&self) -> bool {
        self.slot
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_none()
    }
}

/// The slot a capped [`Permit`] holds.
enum Held {
    /// A work slot of `pools`.
    Work {
        pools: Arc<Pools>,
        hold: Arc<WorkHold>,
    },
    /// An idle slot, released when the variant drops.
    Idle { _slot: OwnedSemaphorePermit },
}

/// Reason the limiter refused a slot.
///
/// Each refusal increments one unlabeled sibling counter, per the convention
/// settled in #1475: `decdn_dispatch_rejected_global_total` for a new
/// connection ([`ConnectionLimiter::acquire`]),
/// `decdn_dispatch_wake_refused_total` for a parked connection
/// ([`Permit::wake`]), and `decdn_dispatch_park_refused_total` for a park
/// ([`Permit::park`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RejectReason {
    /// The work pool is exhausted.
    GlobalFull,
    /// The idle pool is exhausted.
    IdleFull,
    /// A newcomer took the connection's work slot over (#3206). The limiter
    /// closes the connection with this reason; a park of its permit returns
    /// it.
    Preempted,
}

impl RejectReason {
    /// Short, stable label suitable for log fields and the QUIC close-frame
    /// reason bytes. Peers receiving the close can disambiguate the layer
    /// (and pick an appropriate backoff strategy) without parsing free text.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::GlobalFull => "global-full",
            Self::IdleFull => "idle-full",
            Self::Preempted => "preempted",
        }
    }
}

/// RAII permit that holds one connection's slot for the lifetime of its
/// handler task: a work slot, or an idle slot while the connection is parked.
///
/// The gauges follow the slot. On the success path of
/// [`ConnectionLimiter::acquire`] (`acquire_inner`), the limiter calls
/// `Metrics::dispatch_permit_acquired()` immediately before constructing this
/// struct. [`Self::park`] and [`Self::wake`] move the count between
/// `decdn_dispatch_in_flight` and `decdn_dispatch_parked`, and `Drop` lowers
/// the gauge of the slot it holds. So `decdn_dispatch_in_flight` counts working
/// connections and `decdn_dispatch_parked` counts parked ones. A preemption
/// lowers `decdn_dispatch_in_flight` for the connection it closes, as the
/// newcomer raises it, and the preempted permit's `Drop` lowers nothing.
///
/// `held` is `Option` so the `max_concurrent_handlers = 0` disabled-cap mode
/// can return a `Permit` without holding a semaphore slot — the gauges still
/// track the handler, and `Drop` releases nothing.
///
/// `#[must_use]`: dropping the permit immediately (`let _ = limiter.acquire(&conn);`)
/// would defeat the purpose of acquiring it — the slot is freed before the
/// handler runs, so the cap fails to bound concurrency.
#[must_use = "drop the Permit at end of handler scope; otherwise the work slot is released immediately"]
pub struct Permit {
    held: Option<Held>,
    /// `true` while `held` is an idle-pool slot (or, with the cap disabled,
    /// while the connection counts as parked).
    parked: bool,
    shield: Shield,
    close: Closer,
    metrics: Arc<Metrics>,
}

impl std::fmt::Debug for Permit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Permit")
            .field("parked", &self.parked)
            .finish_non_exhaustive()
    }
}

impl Permit {
    /// Whether the connection waits in the idle pool.
    #[must_use]
    pub const fn is_parked(&self) -> bool {
        self.parked
    }

    /// The connection's exemption from preemption. The handler earns or raises
    /// it ([`Shield`]).
    #[must_use]
    pub fn shield(&self) -> Shield {
        self.shield.clone()
    }

    /// Whether a newcomer took this working connection's slot over.
    fn is_preempted(&self) -> bool {
        !self.parked && matches!(&self.held, Some(Held::Work { hold, .. }) if hold.is_preempted())
    }

    /// Move the connection from its work slot to an idle slot: the handler
    /// keeps it open between streams and it holds no work slot meanwhile.
    /// A no-op when already parked.
    ///
    /// # Errors
    ///
    /// [`RejectReason::IdleFull`] when the idle pool has no free slot. The
    /// permit keeps its work slot, so the handler must not hold the connection
    /// for the long idle: the DHT handler closes it once the peer acknowledges
    /// its answer, and the client handler closes it after the unpaid idle
    /// unless a stream arrives first.
    ///
    /// [`RejectReason::Preempted`] when a newcomer took the work slot over.
    /// The limiter has closed the connection already.
    pub fn park(&mut self, limiter: &ConnectionLimiter) -> Result<(), RejectReason> {
        if self.parked {
            return Ok(());
        }
        if self.is_preempted() {
            return Err(RejectReason::Preempted);
        }
        let idle = limiter.take_idle().map_err(|Exhausted| {
            self.metrics.dispatch_park_refused();
            tracing::debug!(
                reason = RejectReason::IdleFull.as_str(),
                "dispatch park refused: idle pool exhausted"
            );
            RejectReason::IdleFull
        })?;
        // New slot first, then release the old one: the connection always
        // holds at least one slot, which keeps the live-connection bound.
        self.metrics.dispatch_parked_inc();
        self.replace(idle, true);
        Ok(())
    }

    /// Move a parked connection back to a work slot when its next stream
    /// arrives. A no-op when already working. With the work pool full, the
    /// connection preempts like a newcomer ([`ConnectionLimiter::acquire`]).
    ///
    /// # Errors
    ///
    /// [`RejectReason::GlobalFull`] when the work pool has no free slot and
    /// no slot to preempt. The permit keeps its idle slot; the handler closes
    /// the connection with the same `global-full` signal a fresh dial gets.
    pub fn wake(&mut self, limiter: &ConnectionLimiter) -> Result<(), RejectReason> {
        if !self.parked {
            return Ok(());
        }
        let work = limiter
            .take_work(&self.shield, &self.close)
            .map_err(|Exhausted| {
                self.metrics.dispatch_wake_refused();
                tracing::debug!(
                    reason = RejectReason::GlobalFull.as_str(),
                    "dispatch wake refused: work pool exhausted"
                );
                RejectReason::GlobalFull
            })?;
        self.metrics.dispatch_permit_acquired();
        self.replace(work, false);
        Ok(())
    }

    /// Hold `next` from now on, in the pool `parked` names, and release the
    /// old slot. The caller has already raised the gauge of `next`.
    fn replace(&mut self, next: Option<Held>, parked: bool) {
        let old = std::mem::replace(&mut self.held, next);
        let was_parked = std::mem::replace(&mut self.parked, parked);
        release(&self.metrics, old, was_parked);
    }
}

/// Release `old`, a slot of the idle pool when `was_parked`, and lower its
/// gauge. A work slot a newcomer took over is gone already: the preemption
/// lowered its gauge.
fn release(metrics: &Metrics, old: Option<Held>, was_parked: bool) {
    if was_parked {
        metrics.dispatch_parked_dec();
        drop(old);
        return;
    }
    match old {
        Some(Held::Work { pools, hold }) => {
            if let Some(slot) = hold.take_slot() {
                pools.forget(hold.seq);
                metrics.dispatch_permit_released();
                drop(slot);
            }
        }
        // The cap was disabled when the connection took its work slot.
        Some(Held::Idle { .. }) | None => metrics.dispatch_permit_released(),
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        release(&self.metrics, self.held.take(), self.parked);
    }
}

/// The pool asked has no free slot.
struct Exhausted;

/// The work-slot holders of one pool generation, oldest first.
#[derive(Default)]
struct Holders {
    /// The key the next hold gets.
    next_seq: u64,
    map: BTreeMap<u64, Arc<WorkHold>>,
}

/// The two slot pools of one `max_concurrent_handlers` value. Reload swaps
/// the pair wholesale.
struct Pools {
    /// The `max_concurrent_handlers` the pools were built for.
    cap: u32,
    work: Arc<Semaphore>,
    idle: Arc<Semaphore>,
    /// Who holds a slot of `work`. Only a hold in this list can be preempted,
    /// so a connection from an older pool generation never is.
    holders: Mutex<Holders>,
}

impl Pools {
    /// Record `slot` as a new work hold, taken now.
    fn register(&self, shield: Shield, close: Closer, slot: OwnedSemaphorePermit) -> Arc<WorkHold> {
        let mut holders = self.holders.lock().unwrap_or_else(PoisonError::into_inner);
        let seq = holders.next_seq;
        holders.next_seq = seq.wrapping_add(1);
        // `since` is read under the lock, so it never decreases with `seq`.
        let hold = Arc::new(WorkHold {
            seq,
            since: Instant::now(),
            shield,
            close,
            slot: Mutex::new(Some(slot)),
        });
        holders.map.insert(seq, Arc::clone(&hold));
        hold
    }

    /// Drop the hold `seq` from the list once its owner released the slot.
    fn forget(&self, seq: u64) {
        self.holders
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .map
            .remove(&seq);
    }

    /// Take the slot of the hold that nothing has protected for the longest time
    /// ([`Shield::unprotected_since`]) out of its owner's hands, or `None` when
    /// no hold qualifies. Returns the slot and the closer of the connection that
    /// lost it.
    fn preempt(&self) -> Option<(OwnedSemaphorePermit, Closer)> {
        let mut holders = self.holders.lock().unwrap_or_else(PoisonError::into_inner);
        let now = Instant::now();
        let mut candidates: Vec<(Instant, u64)> = holders
            .map
            .iter()
            .map(|(&seq, hold)| (seq, hold, hold.since + PREEMPT_GRACE))
            // `since` grows with `seq`: once one hold is in its grace, every
            // later one is too.
            .take_while(|&(_, _, grace_end)| grace_end <= now)
            .filter_map(|(seq, hold, grace_end)| {
                let since = hold.shield.unprotected_since(grace_end, now)?;
                Some((since, seq))
            })
            .collect();
        candidates.sort_unstable();
        for (_, seq) in candidates {
            // `take_slot` gives `None` when the owner released the slot and
            // forgets it next.
            if let Some(hold) = holders.map.get(&seq)
                && let Some(slot) = hold.take_slot()
            {
                hold.shield.state().preempted = true;
                let close = Arc::clone(&hold.close);
                holders.map.remove(&seq);
                return Some((slot, close));
            }
        }
        None
    }
}

/// Build both pools of `cap` slots, or `None` when the cap is disabled
/// (`cap == 0`). Used both at construction and on every reload — the `Arc`
/// is swapped wholesale so already-held permits keep the previous semaphores
/// alive until they drop.
fn build_pools(cap: u32) -> Option<Arc<Pools>> {
    if cap == 0 {
        return None;
    }
    let size = usize::try_from(cap).unwrap_or(usize::MAX);
    Some(Arc::new(Pools {
        cap,
        work: Arc::new(Semaphore::new(size)),
        idle: Arc::new(Semaphore::new(size)),
        holders: Mutex::new(Holders::default()),
    }))
}

/// Take one slot of `sem`.
fn try_take(sem: &Arc<Semaphore>) -> Result<OwnedSemaphorePermit, Exhausted> {
    Arc::clone(sem).try_acquire_owned().map_err(|e| match e {
        TryAcquireError::NoPermits => Exhausted,
        // No code path closes a pool. Refuse the slot, but say why: a
        // full-pool refusal would blame capacity.
        TryAcquireError::Closed => {
            tracing::error!("dispatch pool semaphore is closed; refusing the slot");
            Exhausted
        }
    })
}

/// Shared connection limiter used by all deCDN-authored `ProtocolHandler`
/// implementations.
///
/// `reload(&self, &ResolvedSecurity)` applies a new resolved-security
/// snapshot in place. A reload that keeps the cap keeps the pools. A reload
/// that changes it builds fresh work and idle pools of the new capacity and
/// atomically swaps them into the [`ArcSwapOption`] cell, so the next acquire,
/// park or wake hits the new pools. Already-held `OwnedSemaphorePermit`s hold a
/// clone of an old semaphore and drain into it on `Drop` — they're dropped
/// harmlessly once the last permit goes away. A permit's next park or wake
/// takes its new slot from the new pools; until then its old slot does not
/// count against them. So after a cap change, live connections can exceed
/// twice the new cap by the connections that still hold an old slot.
///
/// `pools = None` encodes "cap disabled" (`max_concurrent_handlers == 0`):
/// acquire, park and wake skip the semaphores entirely.
#[allow(missing_debug_implementations)]
pub struct ConnectionLimiter {
    /// `None` when the layer is disabled (`max_concurrent_handlers ==
    /// 0`), `Some(arc)` otherwise. Reload swaps the whole `Arc` in;
    /// every take loads it lock-free.
    pools: ArcSwapOption<Pools>,
    /// The operator's region deny list, `None` when no region is denied.
    /// Reload swaps it, and every stream reads it lock-free.
    geo: ArcSwapOption<GeoFilter>,
    metrics: Arc<Metrics>,
}

impl ConnectionLimiter {
    /// Construct a limiter from the resolved security configuration. It
    /// denies no region until [`Self::set_geo_filter`] installs a filter.
    pub fn new(cfg: &ResolvedSecurity, metrics: Arc<Metrics>) -> Self {
        Self {
            pools: ArcSwapOption::from(build_pools(cfg.max_concurrent_handlers)),
            geo: ArcSwapOption::empty(),
            metrics,
        }
    }

    /// Install the region deny list, or remove it with `None`. Startup calls
    /// it once and every config reload calls it again, which is how a replaced
    /// database file takes effect.
    pub fn set_geo_filter(&self, filter: Option<Arc<GeoFilter>>) {
        self.geo.store(filter);
    }

    /// Whether `conn` comes from a country or subdivision on the operator's
    /// deny list.
    ///
    /// A relay-routed connection shows no client address, so it is not
    /// denied. The lookup reads the live path on every call, so a connection
    /// that moves from the relay to a direct path is judged on its new address.
    #[must_use]
    pub fn region_denied(&self, conn: &Connection) -> bool {
        let guard = self.geo.load();
        let Some(filter) = guard.as_ref() else {
            return false;
        };
        peer_ip(conn).is_some_and(|ip| filter.denies(ip))
    }

    /// Apply a new `ResolvedSecurity` to the live limiter. When
    /// `max_concurrent_handlers` is unchanged this is a no-op, so a reload of
    /// any other config section keeps every held slot counted. Otherwise build
    /// fresh work and idle pools (or `None` when `max_concurrent_handlers ==
    /// 0`) and atomically swap them into the [`ArcSwapOption`] cell.
    /// Already-held permits hold a clone of a previous semaphore and drop it
    /// harmlessly on release; new acquires, parks and wakes hit the new pools.
    ///
    /// Infallible. Caller (`RuntimeReloadState::reload`) has already
    /// validated the values via `resolve_security`.
    pub fn reload(&self, cfg: &ResolvedSecurity) {
        let cap = cfg.max_concurrent_handlers;
        let current = self.pools.load().as_ref().map_or(0, |pools| pools.cap);
        if current == cap {
            return;
        }
        self.pools.store(build_pools(cap));
    }

    /// Take one idle slot: `Ok(None)` when the cap is disabled (no semaphore
    /// to hold).
    fn take_idle(&self) -> Result<Option<Held>, Exhausted> {
        match self.pools.load_full() {
            Some(pools) => try_take(&pools.idle).map(|slot| Some(Held::Idle { _slot: slot })),
            None => Ok(None),
        }
    }

    /// Take one work slot for a connection with `shield` and `close`: a free
    /// slot, or else one preempted from an unshielded connection past
    /// [`PREEMPT_GRACE`], which this closes. `Ok(None)` when the cap is
    /// disabled.
    fn take_work(&self, shield: &Shield, close: &Closer) -> Result<Option<Held>, Exhausted> {
        let Some(pools) = self.pools.load_full() else {
            return Ok(None);
        };
        let slot = try_take(&pools.work).or_else(|Exhausted| {
            let (slot, close_preempted) = pools.preempt().ok_or(Exhausted)?;
            // The preempted connection's gauge moves to the newcomer, which
            // raises it again.
            self.metrics.dispatch_permit_released();
            self.metrics.dispatch_preempted();
            close_preempted();
            Ok(slot)
        })?;
        let hold = pools.register(shield.clone(), Arc::clone(close), slot);
        Ok(Some(Held::Work { pools, hold }))
    }

    /// Try to acquire a work permit for `conn`.
    ///
    /// On success returns a [`Permit`] that holds a work slot and updates the
    /// in-flight gauge. With the work pool full, the slot is preempted from
    /// the connection longest without protection past [`PREEMPT_GRACE`], which
    /// the limiter closes with `RATE_LIMITED` and the reason `preempted`. On
    /// failure returns the [`RejectReason`], records the appropriate metric
    /// counter, and emits a `tracing::debug!` breadcrumb with `reason`/`ip`
    /// so operators investigating a counter spike have something to grep for.
    ///
    /// This method is synchronous and completes in microseconds — it never
    /// awaits I/O.
    pub fn acquire(&self, conn: &Connection) -> Result<Permit, RejectReason> {
        let preempted = conn.clone();
        self.admit(
            peer_ip(conn),
            Arc::new(move || {
                tracing::debug!(
                    reason = RejectReason::Preempted.as_str(),
                    peer = %preempted.remote_id(),
                    "dispatch work pool full: preempted the longest-unprotected connection"
                );
                preempted.close(
                    VarInt::from_u32(APP_ERR_RATE_LIMITED),
                    RejectReason::Preempted.as_str().as_bytes(),
                );
            }),
        )
    }

    /// Cross-module test hook with the same behavior as `acquire`,
    /// minus the iroh `Connection` argument. Exposed as `pub` so unit
    /// tests in other modules and integration tests under `tests/` can
    /// drive the limiter directly. Non-test callers must not invoke this
    /// — `Self::acquire` is the only supported entry point.
    /// `#[doc(hidden)]` keeps it out of the rendered public API surface.
    #[doc(hidden)]
    pub fn acquire_for_test(&self, peer_ip: Option<IpAddr>) -> Result<Permit, RejectReason> {
        self.acquire_inner(peer_ip)
    }

    /// [`Self::acquire_for_test`]: a preemption of the permit closes nothing.
    fn acquire_inner(&self, peer_ip: Option<IpAddr>) -> Result<Permit, RejectReason> {
        self.admit(peer_ip, Arc::new(|| {}))
    }

    /// Shared implementation behind [`Self::acquire`] and
    /// [`Self::acquire_for_test`]. `close` closes the connection if a later
    /// newcomer preempts it.
    fn admit(&self, peer_ip: Option<IpAddr>, close: Closer) -> Result<Permit, RejectReason> {
        // Every inbound connection passes here once, admitted or not, so this
        // is where its arrival path is counted (ADR 001 § Node Discovery).
        if peer_ip.is_some() {
            self.metrics.inbound_connection_direct();
        } else {
            self.metrics.inbound_connection_relayed();
        }

        let shield = Shield::default();
        let held = self.take_work(&shield, &close).map_err(|Exhausted| {
            self.metrics.dispatch_rejected_global();
            tracing::debug!(
                reason = RejectReason::GlobalFull.as_str(),
                ip = ?peer_ip,
                "dispatch rejected: work pool exhausted"
            );
            RejectReason::GlobalFull
        })?;

        // Increment the in-flight gauge before constructing the Permit, so
        // every working Permit that exists has been counted. `park`, `wake`
        // and `Drop` then keep the count with the slot.
        self.metrics.dispatch_permit_acquired();
        Ok(Permit {
            held,
            parked: false,
            shield,
            close,
            metrics: Arc::clone(&self.metrics),
        })
    }
}

/// Extract the remote IP from a connection's currently-selected network path.
///
/// Returns `None` for relay-only connections that have no direct IP path.
/// Path selection may not have completed at the moment `accept` returns, so
/// the lookup falls back to *any* IP path. The dispatch limiter reads it to
/// count each inbound connection as direct or relayed, and to name the source
/// in its debug breadcrumb.
fn peer_ip(conn: &Connection) -> Option<IpAddr> {
    // `paths()` returns a snapshot of the *currently open* paths (closed paths
    // are not retained), so no explicit open-path filter is needed.
    let paths = conn.paths();
    paths
        .iter()
        .find(iroh::endpoint::Path::is_selected)
        .and_then(|p| match p.remote_addr() {
            TransportAddr::Ip(addr) => Some(addr.ip()),
            _ => None,
        })
        .or_else(|| {
            paths.iter().find_map(|p| match p.remote_addr() {
                TransportAddr::Ip(addr) => Some(addr.ip()),
                _ => None,
            })
        })
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests;
