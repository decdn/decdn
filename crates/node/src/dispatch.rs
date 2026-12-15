//! Connection concurrency cap for all deCDN QUIC protocol handlers.
//!
//! # Problem
//!
//! iroh's `Router` spawns one task per accepted QUIC connection with no
//! concurrency cap. A single attacker can exhaust the node's task capacity by
//! flooding connections faster than the idle timeout reaps them.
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
//! The limiter keeps no per-source state. A source-address key binds no
//! attacker: a relay-routed connection carries no client address, so an
//! attacker that dials through a relay skips it for free, while honest peers
//! behind one NAT share its bucket (#2505).

use std::net::IpAddr;
use std::sync::Arc;

use arc_swap::ArcSwapOption;
use iroh::TransportAddr;
use iroh::endpoint::Connection;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError};

use crate::geo_filter::GeoFilter;
use crate::metrics::Metrics;
use decdn_common::config::ResolvedSecurity;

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
/// connections and `decdn_dispatch_parked` counts parked ones.
///
/// `sem` is `Option` so the `max_concurrent_handlers = 0` disabled-cap mode
/// can return a `Permit` without holding a semaphore slot — the gauges still
/// track the handler, and `Drop` releases nothing (the
/// `OwnedSemaphorePermit` is `None`).
///
/// `#[must_use]`: dropping the permit immediately (`let _ = limiter.acquire(&conn);`)
/// would defeat the purpose of acquiring it — the slot is freed before the
/// handler runs, so the cap fails to bound concurrency.
#[must_use = "drop the Permit at end of handler scope; otherwise the work slot is released immediately"]
pub struct Permit {
    sem: Option<OwnedSemaphorePermit>,
    /// `true` while `sem` is an idle-pool slot.
    parked: bool,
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
    pub fn park(&mut self, limiter: &ConnectionLimiter) -> Result<(), RejectReason> {
        if self.parked {
            return Ok(());
        }
        let idle = limiter.take(|pools| &pools.idle).map_err(|Exhausted| {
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
        let work = std::mem::replace(&mut self.sem, idle);
        self.parked = true;
        self.metrics.dispatch_permit_released();
        drop(work);
        Ok(())
    }

    /// Move a parked connection back to a work slot when its next stream
    /// arrives. A no-op when already working.
    ///
    /// # Errors
    ///
    /// [`RejectReason::GlobalFull`] when the work pool has no free slot. The
    /// permit keeps its idle slot; the handler closes the connection with the
    /// same `global-full` signal a fresh dial gets.
    pub fn wake(&mut self, limiter: &ConnectionLimiter) -> Result<(), RejectReason> {
        if !self.parked {
            return Ok(());
        }
        let work = limiter.take(|pools| &pools.work).map_err(|Exhausted| {
            self.metrics.dispatch_wake_refused();
            tracing::debug!(
                reason = RejectReason::GlobalFull.as_str(),
                "dispatch wake refused: work pool exhausted"
            );
            RejectReason::GlobalFull
        })?;
        self.metrics.dispatch_permit_acquired();
        let idle = std::mem::replace(&mut self.sem, work);
        self.parked = false;
        self.metrics.dispatch_parked_dec();
        drop(idle);
        Ok(())
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        if self.parked {
            self.metrics.dispatch_parked_dec();
        } else {
            self.metrics.dispatch_permit_released();
        }
    }
}

/// The pool [`ConnectionLimiter::take`] asked has no free slot.
struct Exhausted;

/// The two slot pools of one `max_concurrent_handlers` value. Reload swaps
/// the pair wholesale.
struct Pools {
    /// The `max_concurrent_handlers` the pools were built for.
    cap: u32,
    work: Arc<Semaphore>,
    idle: Arc<Semaphore>,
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
    }))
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

    /// Take one slot from the pool `pick` names: `Ok(None)` when the cap is
    /// disabled (no semaphore to hold).
    fn take(
        &self,
        pick: fn(&Pools) -> &Arc<Semaphore>,
    ) -> Result<Option<OwnedSemaphorePermit>, Exhausted> {
        match self.pools.load_full() {
            Some(pools) => Arc::clone(pick(&pools))
                .try_acquire_owned()
                .map(Some)
                .map_err(|e| match e {
                    TryAcquireError::NoPermits => Exhausted,
                    // No code path closes a pool. Refuse the slot, but say
                    // why: a full-pool refusal would blame capacity.
                    TryAcquireError::Closed => {
                        tracing::error!("dispatch pool semaphore is closed; refusing the slot");
                        Exhausted
                    }
                }),
            None => Ok(None),
        }
    }

    /// Try to acquire a work permit for `conn`.
    ///
    /// On success returns a [`Permit`] that holds a work slot and updates the
    /// in-flight gauge. On failure returns the [`RejectReason`],
    /// records the appropriate metric counter, and emits a `tracing::debug!`
    /// breadcrumb with `reason`/`ip` so operators investigating a counter
    /// spike have something to grep for.
    ///
    /// This method is synchronous and completes in microseconds — it never
    /// awaits I/O.
    pub fn acquire(&self, conn: &Connection) -> Result<Permit, RejectReason> {
        self.acquire_inner(peer_ip(conn))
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

    /// Shared implementation behind [`Self::acquire`] and
    /// [`Self::acquire_for_test`].
    fn acquire_inner(&self, peer_ip: Option<IpAddr>) -> Result<Permit, RejectReason> {
        // Every inbound connection passes here once, admitted or not, so this
        // is where its arrival path is counted (ADR 001 § Node Discovery).
        if peer_ip.is_some() {
            self.metrics.inbound_connection_direct();
        } else {
            self.metrics.inbound_connection_relayed();
        }

        let sem_permit = self.take(|pools| &pools.work).map_err(|Exhausted| {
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
            sem: sem_permit,
            parked: false,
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
