//! Load-shedding: content-agnostic overload protection for the paid serve path.
//!
//! When the node is saturated it refuses NEW serves — regardless of blob or
//! price — so in-flight streams stay fast. A refusal reuses the delivery
//! path's `NotFound`-shaped reject, so the client re-routes (ADR 037 / #1174)
//! at only a latency cost; it carries no reputation penalty. A paid stream's
//! slot counts against its client from the decision, and against the node only
//! once the stream has paid. So streams of different clients that pass the
//! decision together can overshoot the high-water mark, but no client passes
//! its own cap.
//!
//! A pressured node also ends stalled streams: paid streams whose client has
//! stopped paying or reading ([`STALL_GRACE`]). Each stream that takes a
//! node-wide slot ends the one that has been stalled the longest, so clients
//! that pay once and then stop cannot hold the node against clients that pay.
//! A miss passes the decision on a pressured node while a stalled stream
//! exists, so one stalled stream can let several misses past it. The decision
//! itself ends no stream, because the proof it runs on is not checked yet.
//! While the node's free disk is low, it also ends one stalled stream each
//! second, pressured or not, because the blob that the stream pins cannot be
//! evicted.
//!
//! The decision is a pluggable [`LoadShedPolicy`]; the node wiring layer selects
//! the implementation from config, mirroring the ADR 040 eviction/admission
//! policy split.

mod controller;
mod egress;
mod resource_pressure;
mod state;

pub use controller::LoadShedController;
pub use egress::EgressMeter;
pub use resource_pressure::{Params as ResourcePressureParams, ResourcePressure};
pub use state::{STALL_GRACE, ShedSlot, ShedState, SlotWait};

/// Which serve tier a request falls into, resolved where `cache.has` is known.
/// A hit is local — zero upstream cost, pure margin — so it is shed last; a
/// miss fronts origin egress / upstream USDC and stresses disk and CPU, so it
/// is shed first. A seated origin serves its own backend in the hit tier:
/// that is its main job, not a cost it can shed to another node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequestClass {
    /// The blob is already local, or this node holds an origin seat in the
    /// request's namespace and its own backend has the blob: it sheds last.
    CacheHit,
    /// The blob must be pulled: origin egress plus upstream USDC, so it
    /// sheds first.
    CacheMiss,
}

/// One immutable read of live node pressure, sampled per admission. New
/// signals are added as fields; a policy ignores fields it does not read, so
/// the seam is additive.
#[derive(Debug, Clone, Copy)]
pub struct PressureSnapshot {
    /// Serve streams in flight across all clients.
    pub streams_in_flight: u32,
    /// Serve streams in flight for THIS client (fairness axis).
    pub client_streams_in_flight: u32,
    /// Rolling measured egress, bytes/sec.
    pub egress_bps: u64,
    /// Whether a paid stream is stalled, so that this one can take its place.
    pub has_stalled_stream: bool,
}

/// Why a request was shed. Metrics/observability granularity only — every
/// reason is `NotFound` on the wire.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShedReason {
    /// The node is pressured and no stream is stalled (sheds the miss tier).
    NodeAtCapacity,
    /// Measured egress has reached the configured budget (sheds any class).
    EgressSaturated,
    /// This client already holds its fair share while the node is pressured.
    ClientAtCapacity,
}

/// What a policy decided about one request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShedDecision {
    /// Serve it.
    Admit,
    /// Refuse it, for this reason. The wire answer is `NotFound` regardless.
    Shed(ShedReason),
}

/// A pluggable overload-protection policy. `decide` is pure over the snapshot
/// so it is unit-testable without a running node; the node wiring layer selects
/// the implementation from config.
pub trait LoadShedPolicy: Send + Sync {
    /// Judge one request against a single pressure sample.
    fn decide(&self, class: RequestClass, snap: &PressureSnapshot) -> ShedDecision;

    /// Judge the pressure anew from the live count of node-wide streams, and
    /// return whether the node is pressured. Defaults to `false` for policies
    /// with no pressure notion.
    fn update_pressure(&self, _streams_in_flight: u32) -> bool {
        false
    }

    /// Whether the policy currently considers the node pressured. Drives the
    /// `load_shed_pressure_active` gauge; defaults to `false` for policies with
    /// no pressure notion (e.g. [`AlwaysAdmit`]).
    fn pressure_active(&self) -> bool {
        false
    }
}

/// The no-op policy: never sheds. A valid operator choice for a node that wants
/// no heuristic shedding. It is UNWISE under a real flood — the OS OOM-killer
/// becomes the only backstop — but physical limits bind regardless, and the
/// `ConnectionLimiter` task caps still apply beneath it, so the choice stays
/// available.
#[derive(Debug, Default, Clone, Copy)]
pub struct AlwaysAdmit;

impl LoadShedPolicy for AlwaysAdmit {
    fn decide(&self, _class: RequestClass, _snap: &PressureSnapshot) -> ShedDecision {
        ShedDecision::Admit
    }
}

#[cfg(test)]
mod tests;
