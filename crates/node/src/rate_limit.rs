//! Shared per-peer token-bucket rate limiter for per-request inbound traffic
//! on authenticated QUIC handlers.
//!
//! This is the engine behind the `cdn/dht/v1` limiter (ADR 022 §DHT Rate
//! Limiting, via [`crate::dht::rate_limit::DhtRateLimiter`]) and the
//! `cdn/client/v1` limiter (ADR 005 §Request rate limiting, via
//! [`crate::handlers::serve_rate_limit::ServeRateLimiter`]). The two differ in
//! their default parameters and their operator-visible metric names, and the
//! DHT path additionally drives the engine's batch-token accounting
//! ([`PeerRateLimiter::admit_batch_extra`]) while the serve path issues
//! exactly one [`PeerRateLimiter::check`] per stream. So the mechanism lives
//! here once and each path supplies its own [`RateLimitMetricsSink`].
//!
//! Distinct from the connection-level [`crate::dispatch::ConnectionLimiter`]:
//! that limiter caps how many connection handlers run at once; this one caps
//! the per-request work done on each accepted connection (many requests per
//! connection on both paths). Together they bound the connections in service
//! and the rate of each peer, but not the total rate: a fresh `NodeId` brings a
//! fresh burst.
//!
//! # One bucket per peer, and no shared one
//!
//! Each `NodeId` spends only its own bucket, so a peer that floods slows only
//! itself. No bucket is shared between peers: a `NodeId` is free, so a few
//! peers could drain a shared bucket with empty streams and have every honest
//! request refused, for less effort than the work the bucket would save. The
//! work that costs more than CPU has its own bound where it happens: origin
//! presence reads, admission chain reads, fills and pins (ADR 005 §Request rate
//! limiting).
//!
//! The limiter keys on the `NodeId` and on nothing else. A source-address key
//! binds no attacker: a relay-routed connection carries no client address, so
//! an attacker that dials through a relay skips it for free, while honest peers
//! behind one NAT share its bucket (#2505).
//!
//! A flood of fresh `NodeId`s grows the keyed map. `max_tracked_per_peer` and
//! the prune sweeps bound that growth.

use std::num::NonZeroU32;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use governor::{DefaultKeyedRateLimiter, Quota};

use crate::dht::routing::NodeId;
use crate::prune_guard::PruneGuard;

/// Resolved per-peer rate-limit configuration.
///
/// The limiter is disabled (its `Option<_>` is `None`) when its quota is
/// not buildable — see `make_quota`: that is `per_peer_rate_per_sec <= 0.0`, a
/// non-finite rate, **or** `per_peer_burst == 0`. The config resolver
/// (`resolve_{dht,serve}_into`) rejects `rate > 0, burst == 0` as a
/// deny-all, so in production the limiter is disabled by a `0.0` rate, whatever
/// its burst. A `RateLimitConfig` built directly (bypassing the resolver) with
/// `rate > 0, burst == 0` will silently disable the limiter rather than error —
/// construct via the `From<&Resolved{Dht,Serve}>` impls or the resolver
/// to keep that invariant.
///
/// [`Default`] returns the ADR 022 DHT values. The serve path supplies
/// its own ADR 005 defaults through the config resolver and never relies on
/// `Default` here.
#[derive(Debug, Clone)]
pub struct RateLimitConfig {
    /// Per-peer (source `NodeId`) sustained rate (requests/second).
    pub per_peer_rate_per_sec: f64,
    /// Per-peer burst capacity.
    pub per_peer_burst: u32,
    /// Hard cap on the per-peer keyed-limiter map (#645). `0` => unbounded
    /// (operator opt-in, the resolver warns).
    pub max_tracked_per_peer: usize,
}

impl Default for RateLimitConfig {
    fn default() -> Self {
        Self {
            per_peer_rate_per_sec: 20.0,
            per_peer_burst: 40,
            max_tracked_per_peer: 4096,
        }
    }
}

// The resolved DHT/serve config (in `decdn-common`) and this engine config
// hold the identical three fields, but `common` can't depend on `node`, so the
// engine config lives here. These `From` impls are the single mapping point
// the runtime uses to build a limiter from resolved config, so a field added
// on one side has exactly one place to be threaded through on the other.
//
// Two failure modes, two different guards (#1457):
//
// - **Arity** — the compiler, but from two places, not one. The literals below
//   are exhaustive (no `..Default::default()`), which covers three of the four
//   quadrants: a field added to or dropped from `RateLimitConfig` fails here,
//   and so does a field dropped from a `Resolved*`. A field *added* to a
//   `Resolved*` does not — reading `r.field` carries no exhaustiveness
//   requirement, so these impls simply never mention it. That quadrant is
//   caught by the exhaustive `Resolved*` literals in the tests (and by each
//   type's own `Default` impl over in `common`), which is why those fixtures
//   must never be relaxed to `..Default::default()`.
// - **Wiring** — `{Serve,Dht}RateLimiter::from_resolved`, which take the
//   `Resolved*` type rather than the mapped config. Both limiter configs are
//   aliases of `RateLimitConfig`, so a limiter built from the *other*
//   protocol's section type-checks fine; going through `from_resolved` at the
//   wiring sites makes that pairing a type error instead.
//
// One more duplication sits outside the mapping itself:
// `RateLimitConfig::default()` above restates `ResolvedDht::default()`
// value-for-value across a crate boundary, with no shared constant.
// `dht_default_matches_engine_default` in the tests is the only thing holding
// those two in step.
impl From<&decdn_common::config::ResolvedDht> for RateLimitConfig {
    fn from(r: &decdn_common::config::ResolvedDht) -> Self {
        Self {
            per_peer_rate_per_sec: r.per_peer_rate_per_sec,
            per_peer_burst: r.per_peer_burst,
            max_tracked_per_peer: r.max_tracked_per_peer,
        }
    }
}

impl From<&decdn_common::config::ResolvedServe> for RateLimitConfig {
    fn from(r: &decdn_common::config::ResolvedServe) -> Self {
        Self {
            per_peer_rate_per_sec: r.per_peer_rate_per_sec,
            per_peer_burst: r.per_peer_burst,
            max_tracked_per_peer: r.max_tracked_per_peer,
        }
    }
}

/// The refusal of a request whose peer has no token left.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RateLimited;

/// Metrics fan-out for a [`PeerRateLimiter`]. Each protocol path
/// (`cdn/dht/v1`, `cdn/client/v1`) supplies an implementation
/// that routes to its own operator-visible counters/gauges, so the limiter core
/// stays backend-agnostic. Implementations must be cheap and lock-free on the
/// hot `rejected` path.
pub trait RateLimitMetricsSink: Send + Sync {
    /// Record a rejected request. Called at most once per rejected request.
    fn rejected(&self);
    /// Record a `retain_recent` sweep of the per-peer keyed-limiter map (#645).
    fn prune_sweep_per_peer(&self);
    /// Publish the per-peer keyed-limiter map size after a prune (#645).
    fn set_tracked_per_peer(&self, n: usize);
}

/// Per-peer rate limiter for inbound authenticated per-request traffic.
///
/// Methods are `&self` — concurrent admission decisions don't take a write
/// lock.
///
/// **Keyspace bound (#645).** The keyed map carries a `cap_per_peer` and a
/// single-flight `pruning_per_peer` flag.
#[allow(missing_debug_implementations)]
pub struct PeerRateLimiter {
    /// Keyed by source `NodeId`. `None` when disabled. Built once at
    /// construction; not hot-reloadable (operators restart to change it).
    per_peer: Option<DefaultKeyedRateLimiter<NodeId>>,
    /// Hard cap on the per-peer keyed-limiter map (#645). `0` => unbounded
    /// (no lazy prune from `check`; periodic `gc_per_peer` still runs but
    /// only releases buckets that have refilled to their baseline).
    cap_per_peer: usize,
    /// Single-flight guard for `retain_recent` on the per-peer keyed map.
    pruning_per_peer: AtomicBool,
    metrics: Arc<dyn RateLimitMetricsSink>,
}

impl PeerRateLimiter {
    /// Build a limiter from the resolved config snapshot and a metrics sink.
    #[must_use]
    pub fn new(cfg: &RateLimitConfig, metrics: Arc<dyn RateLimitMetricsSink>) -> Self {
        Self {
            per_peer: make_quota(cfg.per_peer_rate_per_sec, cfg.per_peer_burst)
                .map(DefaultKeyedRateLimiter::keyed),
            cap_per_peer: cfg.max_tracked_per_peer,
            pruning_per_peer: AtomicBool::new(false),
            metrics,
        }
    }

    /// Try to admit one inbound request from `peer_node_id`, for one token of
    /// its bucket.
    ///
    /// On rejection, calls [`RateLimitMetricsSink::rejected`]. No sink call on
    /// the success path.
    ///
    /// # Errors
    ///
    /// [`RateLimited`] when the peer's bucket is empty.
    pub fn check(&self, peer_node_id: &NodeId) -> Result<(), RateLimited> {
        let Some(limiter) = self.per_peer.as_ref() else {
            return Ok(());
        };
        let admitted = limiter.check_key(peer_node_id).is_ok();
        // A fresh inbound frame may have inserted a new keyed-map entry, so run
        // the opportunistic keyspace prune.
        self.maybe_prune_per_peer(limiter);
        if admitted {
            Ok(())
        } else {
            self.metrics.rejected();
            Err(RateLimited)
        }
    }

    /// Stage 2 of the two-stage batch admission (ADR 022 § DHT Rate
    /// Limiting). After [`Self::check`] has charged the stage-1 frame token,
    /// this consumes up to `extra` (= `n - 1` for a batch of `n` hashes) more
    /// tokens of the peer's bucket, each identical to what one separate
    /// `StoreRequest` admission would charge — so the per-second work ceiling
    /// is the same whether the publisher sends `n` separate `Store`s or one
    /// `BatchStore` of size `n` (ADR 022 AC 17).
    ///
    /// Returns the number of extra tokens granted; the first `1 + returned`
    /// hashes of the batch pass through per-hash processing, the remainder are
    /// acked `false`. Returns `0` when `extra == 0` or the bucket is already
    /// empty.
    ///
    /// No rejection counter is bumped: the inbound frame was already admitted
    /// at stage 1, and the over-budget tail is deferred work the publisher
    /// retries, not a rejected request. No prune runs either: stage 1 inserted
    /// the peer's key, so these charges cannot grow the keyed map.
    #[must_use]
    pub fn admit_batch_extra(&self, peer_node_id: &NodeId, extra: usize) -> usize {
        let Some(limiter) = self.per_peer.as_ref() else {
            return extra;
        };
        (0..extra)
            .take_while(|_| limiter.check_key(peer_node_id).is_ok())
            .count()
    }

    /// Opportunistic prune of the per-peer keyed map when it exceeds
    /// `cap + cap/10`. Single-flighted via `pruning_per_peer`; a contended
    /// observer skips and the next over-cap observer picks up the work once the
    /// prior sweep releases the guard. Hot-path cost on the no-flood path: one
    /// `usize` compare, one relaxed CAS.
    fn maybe_prune_per_peer(&self, limiter: &DefaultKeyedRateLimiter<NodeId>) {
        if self.cap_per_peer > 0
            && limiter.len() > self.cap_per_peer.saturating_add(self.cap_per_peer / 10)
            && self
                .pruning_per_peer
                .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
                .is_ok()
        {
            let _guard = PruneGuard(&self.pruning_per_peer);
            limiter.retain_recent();
            self.metrics.prune_sweep_per_peer();
            self.metrics.set_tracked_per_peer(limiter.len());
        }
    }

    /// Periodic GC sweep for the per-peer keyed map (#645). Returns
    /// `Some((before, after))` on a sweep that actually ran, or `None` when the
    /// limiter is disabled or the single-flight CAS was lost to a
    /// concurrent prune (lazy or another GC tick).
    #[must_use]
    pub fn gc_per_peer(&self) -> Option<(usize, usize)> {
        // Borrow, don't clone: `len`/`retain_recent` take `&self`, and the
        // `pruning_per_peer`/`metrics` accesses below touch disjoint fields.
        let limiter = self.per_peer.as_ref()?;
        if self
            .pruning_per_peer
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .is_ok()
        {
            let _guard = PruneGuard(&self.pruning_per_peer);
            let before = limiter.len();
            limiter.retain_recent();
            let after = limiter.len();
            self.metrics.prune_sweep_per_peer();
            self.metrics.set_tracked_per_peer(after);
            Some((before, after))
        } else {
            None
        }
    }

    /// Current tracked-key count for the per-peer keyed map (#645).
    #[must_use]
    pub fn per_peer_tracked(&self) -> usize {
        self.per_peer
            .as_ref()
            .map_or(0, DefaultKeyedRateLimiter::len)
    }
}

fn make_quota(rate_per_sec: f64, burst: u32) -> Option<Quota> {
    if rate_per_sec <= 0.0 || burst == 0 || !rate_per_sec.is_finite() {
        return None;
    }
    let period_secs = 1.0_f64 / rate_per_sec;
    // Saturate to at least 1ns: a positive but extremely high rate would
    // otherwise round to 0ns and `Quota::with_period(0)` returns None.
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    let period_ns = (period_secs * 1_000_000_000.0).max(1.0) as u64;
    let period = Duration::from_nanos(period_ns);
    let burst_nz = NonZeroU32::new(burst)?;
    Some(Quota::with_period(period)?.allow_burst(burst_nz))
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    // float_cmp: the mapped `f64` slots are copied literals, never computed, so
    // exact equality is the property being pinned — an epsilon compare here
    // would be strictly laxer than the mapping guarantee.
    clippy::float_cmp
)]
mod tests;
