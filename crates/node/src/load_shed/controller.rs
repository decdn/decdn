//! `LoadShedController` ties the swappable policy, the live counters, and the
//! egress meter into one handle the serve path holds. It mirrors
//! `ConnectionLimiter`: the handler owns an `Arc<LoadShedController>`, and a
//! hot-reload swaps the policy in place under an `ArcSwap`.

use std::sync::Arc;

use alloy::primitives::B256;
use arc_swap::ArcSwap;
use decdn_common::config::{LoadShedPolicyKind, ResolvedLoadShed};

use super::{
    AlwaysAdmit, EgressMeter, LoadShedPolicy, PressureSnapshot, RequestClass, ResourcePressure,
    ResourcePressureParams, ShedDecision, ShedReason, ShedSlot, ShedState,
};

/// Bytes/sec for a megabit/sec budget: `Mbps * 1_000_000 / 8`.
#[must_use]
const fn egress_budget_bps(mbps: u64) -> u64 {
    mbps.saturating_mul(125_000)
}

/// Build the policy object a resolved config selects.
fn build_policy(cfg: &ResolvedLoadShed) -> Arc<dyn LoadShedPolicy> {
    match cfg.policy {
        LoadShedPolicyKind::AlwaysAdmit => Arc::new(AlwaysAdmit),
        LoadShedPolicyKind::ResourcePressure => {
            Arc::new(ResourcePressure::new(ResourcePressureParams {
                egress_budget_bps: egress_budget_bps(cfg.egress_budget_mbps),
                max_serves_high: cfg.max_concurrent_serves_high,
                max_serves_low: cfg.max_concurrent_serves_low,
                per_client_cap: cfg.per_client_serve_cap,
            }))
        }
    }
}

/// The serve path's load-shed handle: a swappable policy over live meters.
#[allow(missing_debug_implementations)]
pub struct LoadShedController {
    // `ArcSwap<Arc<dyn LoadShedPolicy>>` (not `ArcSwap<dyn LoadShedPolicy>`): arc-swap's
    // `RefCnt` blanket impl `impl<T> RefCnt for Arc<T>` bounds `T: Sized`, so
    // `Arc<dyn LoadShedPolicy>` does not implement `RefCnt`. Storing the trait object
    // as the sized `Arc<dyn ...>` pointee is the supported form; `.load()` derefs
    // through both `Arc`s to the trait object.
    policy: ArcSwap<Arc<dyn LoadShedPolicy>>,
    state: Arc<ShedState>,
    egress: Arc<EgressMeter>,
}

impl LoadShedController {
    /// Build a controller with the policy `cfg` selects, a fresh in-flight
    /// counter, and an unseeded egress meter.
    #[must_use]
    pub fn from_config(cfg: &ResolvedLoadShed) -> Arc<Self> {
        Arc::new(Self {
            policy: ArcSwap::from_pointee(build_policy(cfg)),
            state: ShedState::new(),
            egress: Arc::new(EgressMeter::new()),
        })
    }

    /// Decide whether the node takes one more stream of `class` from `client`
    /// now. It takes no slot. On shed returns the reason; the caller maps it to
    /// the `NotFound`-shaped refusal.
    pub fn check(&self, class: RequestClass, client: B256) -> Result<(), ShedReason> {
        let (node, per) = self.state.counts(client);
        let snap = PressureSnapshot {
            streams_in_flight: node,
            client_streams_in_flight: per,
            egress_bps: self.egress.current_bps(),
            has_stalled_stream: self.state.has_stalled(),
        };
        let policy = self.policy.load();
        match policy.decide(class, &snap) {
            ShedDecision::Admit => Ok(()),
            ShedDecision::Shed(reason) => Err(reason),
        }
    }

    /// Take a slot for `client`, whatever the pressure. The caller passed
    /// [`Self::check`] first.
    #[must_use]
    pub fn acquire(&self, client: B256) -> ShedSlot {
        self.state.acquire(client)
    }

    /// Take a slot for `client` that counts against the client alone, whatever
    /// the pressure. The caller passed [`Self::check`] first. A paid stream
    /// reserves at admission and promotes the slot at its first credit
    /// ([`ShedSlot::promote`]).
    #[must_use]
    pub fn reserve(&self, client: B256) -> ShedSlot {
        self.state.reserve(client)
    }

    /// Make room for a stream that has just taken its node-wide slot: on a
    /// pressured node, end the stream that has been stalled the longest. It
    /// judges the pressure now, because the newcomer's admission can be long
    /// past. The caller runs it when a paid stream gets its first credit, or
    /// when a free stream is admitted, so a proof that pays nothing ends no
    /// stream.
    pub fn relieve(&self) {
        let pressured = self
            .policy
            .load()
            .update_pressure(self.state.node_in_flight());
        if pressured {
            self.state.end_longest_stalled();
        }
    }

    /// On a node whose free disk is low, end the stream that has been stalled
    /// the longest, whatever the pressure and the policy: the blob it pins can
    /// then be evicted. Returns whether there was one.
    pub fn relieve_disk(&self) -> bool {
        self.state.end_longest_stalled_for_disk()
    }

    /// Feed delivered bytes into the egress meter (delivery hot path). `bytes`
    /// is the per-chunk length also added to the billed `delivered` counter —
    /// the bao-stream content plus interleaved proof, not the full QUIC frame.
    pub fn record_egress(&self, bytes: u64) {
        self.egress.record(bytes);
    }

    /// Fold the interval's bytes into the egress EWMA; returns the new bytes/sec
    /// (for the gauge).
    pub fn sample_egress(&self, interval_secs: u64) -> u64 {
        self.egress.sample(interval_secs)
    }

    /// Whether the active policy currently considers the node pressured (gauge).
    #[must_use]
    pub fn pressure_active(&self) -> bool {
        self.policy.load().pressure_active()
    }

    /// Node-wide serves in flight, for the `decdn_load_shed_streams_in_flight`
    /// gauge. Reads the same live counter [`Self::check`] feeds into the pressure
    /// snapshot, so the gauge tracks exactly what the policy decides against.
    #[must_use]
    pub fn node_in_flight(&self) -> u32 {
        self.state.node_in_flight()
    }

    /// Swap in a policy rebuilt from a new resolved config. Live counters and
    /// the egress meter are preserved; only the decision policy changes.
    pub fn reload(&self, cfg: &ResolvedLoadShed) {
        self.policy.store(Arc::new(build_policy(cfg)));
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests;
