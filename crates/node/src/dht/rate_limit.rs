//! Per-peer token-bucket rate limiter for `cdn/dht/v1` inbound traffic
//! (ADR 022 §DHT Rate Limiting).
//!
//! This is a thin DHT-flavoured wrapper over the shared
//! [`crate::rate_limit::PeerRateLimiter`] engine: it pins the
//! DHT-specific operator-visible metric names (via a private metrics sink)
//! and re-exports the config type under a DHT name. The buckets, the keyspace
//! bound and the batch-token accounting all live in the shared engine — see
//! its module docs.

use std::sync::Arc;

use crate::metrics::Metrics;
use crate::rate_limit::{PeerRateLimiter, RateLimitConfig, RateLimitMetricsSink, RateLimited};

#[cfg(test)]
use std::time::Duration;

#[cfg(test)]
use crate::dht::routing::NodeId;

/// Resolved DHT rate-limit configuration. See ADR 022 §DHT Rate Limiting.
/// [`Default`] returns the ADR 022 values (20/40).
pub type DhtRateLimitConfig = RateLimitConfig;

/// Routes shared-limiter metric events to the DHT operator-visible counters
/// (`decdn_dht_rate_limit_*`).
struct DhtRateLimitMetrics(Arc<Metrics>);

impl RateLimitMetricsSink for DhtRateLimitMetrics {
    fn rejected(&self) {
        self.0.dht_rate_limit_rejected_per_peer();
    }

    fn prune_sweep_per_peer(&self) {
        self.0.dht_rate_limit_prune_sweep_per_peer();
    }

    fn set_tracked_per_peer(&self, n: usize) {
        self.0.dht_rate_limit_tracked_per_peer_set(n);
    }
}

/// Per-peer rate limiter for inbound `cdn/dht/v1` requests. Newtype over the
/// shared [`PeerRateLimiter`] that injects the DHT metrics sink.
#[allow(missing_debug_implementations)]
pub struct DhtRateLimiter(PeerRateLimiter);

impl DhtRateLimiter {
    /// Build a limiter from the resolved DHT config snapshot.
    #[must_use]
    pub fn new(cfg: &DhtRateLimitConfig, metrics: Arc<Metrics>) -> Self {
        Self(PeerRateLimiter::new(
            cfg,
            Arc::new(DhtRateLimitMetrics(metrics)),
        ))
    }

    /// Build a limiter straight from the resolved `[dht.rate_limit]` section.
    ///
    /// Prefer this over [`Self::new`] at wiring sites: `DhtRateLimitConfig` is
    /// an alias of the shared [`RateLimitConfig`], so `new` cannot tell a config
    /// mapped from `[dht.rate_limit]` from one mapped out of
    /// `[serve.rate_limit]`. Taking `&ResolvedDht` makes the wrong pairing a
    /// type error (#1457).
    #[must_use]
    pub fn from_resolved(
        resolved: &decdn_common::config::ResolvedDht,
        metrics: Arc<Metrics>,
    ) -> Self {
        Self::new(&RateLimitConfig::from(resolved), metrics)
    }

    /// Try to admit one inbound DHT request. See
    /// [`PeerRateLimiter::check`].
    ///
    /// # Errors
    ///
    /// [`RateLimited`] when the peer's bucket is empty.
    pub fn check(&self, peer_node_id: &crate::dht::routing::NodeId) -> Result<(), RateLimited> {
        self.0.check(peer_node_id)
    }

    /// Stage 2 of batch admission. See
    /// [`PeerRateLimiter::admit_batch_extra`].
    #[must_use]
    pub fn admit_batch_extra(
        &self,
        peer_node_id: &crate::dht::routing::NodeId,
        extra: usize,
    ) -> usize {
        self.0.admit_batch_extra(peer_node_id, extra)
    }

    /// Periodic GC sweep for the per-peer keyed map (#645).
    #[must_use]
    pub fn gc_per_peer(&self) -> Option<(usize, usize)> {
        self.0.gc_per_peer()
    }

    /// Current tracked-key count for the per-peer keyed map (#645).
    #[must_use]
    pub fn per_peer_tracked(&self) -> usize {
        self.0.per_peer_tracked()
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests;
