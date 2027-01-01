//! `NodeFunder`: the node's [`Funder`] adapter over [`PoolOpener::recover_pool`].
//!
//! The node's upstream cache-miss pull adds funds only through the funding
//! recovery step (ADR 003 § Funding recovery): when a fill's candidate walk is
//! exhausted and at least one candidate refused this node's funding, the fill
//! runs one step under its [`decdn_client::RecoveryGate`]. `NodeFunder` is the
//! bridge from that step to the node's buyer pool service, which reads the pool
//! on chain, sizes the top-up from that read and its own pool row, and opens a
//! replacement pool when the current one no longer accepts funds.
//!
//! The node's own low-water refill of its buyer pool is a separate, proactive
//! node policy ([`crate::buyer_pool`]); it reacts to no upstream.

use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use alloy::primitives::U256;
use decdn_client::source::SourceFuture;
use decdn_client::{Funder, LocalPullFault, Recovery};

use crate::buyer_pool::PoolOpener;

/// One step of the settle wait after a funding recovery step's top-up. Small
/// enough that the common case (the upstream was already close to its next
/// pool read) costs little.
pub(crate) const SETTLE_POLL_STEP: Duration = Duration::from_millis(500);

/// How many [`SETTLE_POLL_STEP`]s a fill waits, after its funding recovery
/// step topped the pool up, for the UPSTREAM to read the new deposit before
/// treating its refusal as real.
///
/// The upstream gates serving on the deposit it has read, so between our
/// receipt and its next `getPool` it correctly refuses a stream for a pool it
/// still believes is short. Waiting that out is money-safe: an open sends no
/// voucher. An upstream re-reads a pool with a live lane once per
/// `upstream_pool_refresh` and an idle pool on the next admission, so one
/// interval covers the worst case.
///
/// Then capped at [`MAX_SETTLE_WAITS`], so a foreground client's pull never
/// spends more than that waiting.
pub(crate) fn settle_wait_budget(upstream_pool_refresh: Duration) -> u32 {
    let budget = upstream_pool_refresh.as_millis();
    let step = SETTLE_POLL_STEP.as_millis().max(1);
    u32::try_from(budget / step)
        .unwrap_or(u32::MAX)
        .min(MAX_SETTLE_WAITS)
}

/// The settle window ([`decdn_client::RecoveryGate::with_settle`]) a fill's
/// funding recovery gate keeps after a top-up: [`settle_wait_budget`] steps of
/// [`SETTLE_POLL_STEP`].
pub(crate) fn settle_window(upstream_pool_refresh: Duration) -> Duration {
    SETTLE_POLL_STEP.saturating_mul(settle_wait_budget(upstream_pool_refresh))
}

/// Hard ceiling on the settle wait: 30 s of waits. Past this the top-up is better treated as not-yet-visible and the
/// fill ended, than kept alive on a client's clock.
const MAX_SETTLE_WAITS: u32 = 60;

/// The whole buyer pool's spend, read by [`Funder::pool_spent`].
pub(crate) type PoolSpent = Box<dyn Fn() -> Option<U256> + Send + Sync>;

/// The node's [`Funder`]: runs the funding recovery step on ITS OWN buyer pool
/// through an injected [`PoolOpener`].
///
/// The opener sizes the step from the pool on chain and its own pool row, so the
/// `remaining` deposit [`Funder::recover`] receives is not read. `seen` is the
/// deposit the fill last saw: a row above it was raised since, and this fill
/// goes on at that deposit instead of funding its own step
/// ([`PoolOpener::recover_pool`]).
/// A step that raises the deposit moves `seen` to it. It records
/// `node_pull_recovery_step` on a step that funds or settles and
/// `node_pull_recovery_step_refused` on a step that cannot, or fails.
pub(crate) struct NodeFunder {
    opener: Arc<dyn PoolOpener>,
    metrics: Arc<crate::metrics::Metrics>,
    seen: Mutex<U256>,
    /// The pool's spend across every lane of this node, sibling pulls
    /// included. The closure answers `None` before this fill pinned a lane.
    spent: Option<PoolSpent>,
}

impl std::fmt::Debug for NodeFunder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NodeFunder")
            .field("seen", &self.seen())
            .finish_non_exhaustive()
    }
}

impl NodeFunder {
    pub(crate) fn new(
        opener: Arc<dyn PoolOpener>,
        metrics: Arc<crate::metrics::Metrics>,
        seen: U256,
    ) -> Self {
        Self {
            opener,
            metrics,
            seen: Mutex::new(seen),
            spent: None,
        }
    }

    /// The same funder, reading the pool's whole spend through `spent`.
    #[must_use]
    pub(crate) fn with_pool_spent(mut self, spent: PoolSpent) -> Self {
        self.spent = Some(spent);
        self
    }

    /// The deposit the fill last saw.
    fn seen(&self) -> U256 {
        *self.seen.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Funder for NodeFunder {
    fn recover(&self, _remaining: U256) -> SourceFuture<'_, Recovery> {
        Box::pin(async move {
            match self.opener.recover_pool(self.seen()).await {
                Ok(Recovery::ToppedUp(deposit)) => {
                    self.metrics.node_pull_recovery_step();
                    *self.seen.lock().unwrap_or_else(PoisonError::into_inner) = deposit;
                    Ok(Recovery::ToppedUp(deposit))
                }
                Ok(Recovery::Replaced(replaced)) => {
                    self.metrics.node_pull_recovery_step();
                    Ok(Recovery::Replaced(replaced))
                }
                Ok(other) => {
                    self.metrics.node_pull_recovery_step_refused();
                    Ok(other)
                }
                // A funding failure is ours (allowance, RPC, a row we cannot
                // credit), never the upstream's. Typed `LocalPullFault` so the
                // fill does not score an honest provider for it.
                Err(err) => {
                    self.metrics.node_pull_recovery_step_refused();
                    Err(err.context(LocalPullFault))
                }
            }
        })
    }

    fn pool_spent(&self) -> Option<U256> {
        self.spent.as_ref().and_then(|spent| spent())
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::duration_suboptimal_units,
    reason = "workspace anti-panic policy targets runtime code; the settle-cadence \
              test asserts against the raw config unit, not the most readable one"
)]
mod tests;
