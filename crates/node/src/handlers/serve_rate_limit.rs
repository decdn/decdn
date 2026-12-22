//! Per-peer token-bucket rate limiter for inbound `cdn/client/v1` requests
//! (ADR 005 §Request rate limiting).
//!
//! A thin serve-flavoured wrapper over the shared
//! [`crate::rate_limit::PeerRateLimiter`] engine, like
//! [`crate::dht::rate_limit`]: it pins the serve-specific operator-visible
//! metric names (via a private metrics sink). The buckets live in the shared
//! engine.
//!
//! The client handler charges one token per stream, before it reads the
//! request. A refused stream is reset with `RATE_LIMITED` and gets no signed
//! response, so what a peer sends past its rate reaches neither a signature, an
//! origin `HEAD` nor a chain read.

use std::sync::Arc;

use crate::metrics::Metrics;
use crate::rate_limit::{PeerRateLimiter, RateLimitConfig, RateLimitMetricsSink, RateLimited};

/// Routes shared-limiter metric events to the serve operator-visible counters
/// (`decdn_serve_rate_limit_*`), like the DHT sink, with one
/// difference: a refusal is not counted here. A refused stream is an inbound
/// failure, and the client handler's dispatch sink counts every failed end on
/// exactly one reason ([`crate::metrics::INBOUND_FAILURE_REASONS`]), so it
/// counts the refusal on `decdn_serve_rate_limit_rejected_per_peer_total` when
/// the stream ends.
struct ServeRateLimitMetrics(Arc<Metrics>);

impl RateLimitMetricsSink for ServeRateLimitMetrics {
    fn rejected(&self) {}

    fn prune_sweep_per_peer(&self) {
        self.0.serve_rate_limit_prune_sweep_per_peer();
    }

    fn set_tracked_per_peer(&self, n: usize) {
        self.0.serve_rate_limit_tracked_per_peer_set(n);
    }
}

/// Per-peer rate limiter for inbound `cdn/client/v1` requests. Newtype over
/// the shared [`PeerRateLimiter`] that injects the serve metrics sink.
#[allow(missing_debug_implementations)]
pub struct ServeRateLimiter(PeerRateLimiter);

impl ServeRateLimiter {
    /// Build a limiter straight from the resolved `[serve.rate_limit]` section.
    /// Taking `&ResolvedServe` keeps another protocol's section from being
    /// passed in by mistake (#1457).
    #[must_use]
    pub fn from_resolved(
        resolved: &decdn_common::config::ResolvedServe,
        metrics: Arc<Metrics>,
    ) -> Self {
        Self(PeerRateLimiter::new(
            &RateLimitConfig::from(resolved),
            Arc::new(ServeRateLimitMetrics(metrics)),
        ))
    }

    /// Try to admit one inbound request. See [`PeerRateLimiter::check`].
    ///
    /// The limiter counts no refusal itself: a caller that is refused must end
    /// the stream as `ResetCause::RateLimited`, which the client handler's
    /// dispatch sink counts on `serve_rate_limit_rejected_per_peer`.
    ///
    /// # Errors
    ///
    /// [`RateLimited`] when the peer's bucket is empty.
    pub fn check(&self, peer_node_id: &crate::dht::routing::NodeId) -> Result<(), RateLimited> {
        self.0.check(peer_node_id)
    }

    /// Periodic GC sweep for the per-peer keyed map.
    #[must_use]
    pub fn gc_per_peer(&self) -> Option<(usize, usize)> {
        self.0.gc_per_peer()
    }
}
