//! Participating-set abstraction (ADR 022 §STORE Flow, §FIND\_VALUE Flow).
//!
//! The DHT handler consults the participating set on every `BatchStore` admission
//! (reject records from publishers outside the set per ADR 022 §STORE Flow)
//! and the requester-side iterative lookup consults it on every response
//! (lookup-integrity invariant 2 in ADR 022 § `FIND_VALUE` Flow (Cache Miss →
//! DHT Lookup): drop non-participating `NodeId`s from `providers` and
//! `closer_nodes`). This module owns the
//! trait + an in-memory implementation suitable for tests / the no-op
//! runtime default; the chain-backed `ChainParticipatingSet` lives next to it
//! in [`super::chain_participating_set`] and is wired by the runtime once the
//! alloy `Provider` is available.

#[cfg(any(test, feature = "test-support"))]
use std::collections::{HashMap, HashSet};

use alloy::primitives::Address;

use crate::dht::routing::NodeId;

/// Read-only view of the cached participating set.
///
/// Implementations MUST be cheap to clone (typically `Arc<inner>`); the
/// handler holds a long-lived `Arc<dyn ParticipatingSet>` and every admitted
/// `BatchStore` / responded-`FindValue` request consults it on the hot path.
///
/// `is_active` is the only call the handler makes per request.
/// `active_nodes` is exposed for the bootstrap path (seed the routing
/// table from it) and for operator tooling.
///
/// There is deliberately no change-subscription seam. Consumers read the
/// cached set directly; add a subscription only alongside the code that
/// needs it.
pub trait ParticipatingSet: Send + Sync + std::fmt::Debug {
    /// Whether `node_id` is in the participating set.
    fn is_active(&self, node_id: &NodeId) -> bool;

    /// Whether `operator` participates and claims `node_id` as its node. Any
    /// operator can claim any `NodeId`, so [`Self::is_active`] alone does not
    /// tell whose node a `NodeId` is.
    fn is_operator_node(&self, operator: &Address, node_id: &NodeId) -> bool;

    /// Snapshot of the participating set. Order is unspecified; the caller
    /// MUST randomize before any selection step that an attacker could
    /// influence (e.g. bootstrap target picking).
    fn active_nodes(&self) -> Vec<NodeId>;

    /// Cardinality of the active set. Default implementation walks
    /// [`Self::active_nodes`]; production impls (chain-backed cache, etc.)
    /// SHOULD override with an O(1) counter.
    fn len(&self) -> usize {
        self.active_nodes().len()
    }

    /// Convenience over [`Self::len`].
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// In-memory [`ParticipatingSet`] over a fixed `NodeId` set: a test double.
///
/// The runtime wires the chain-backed `ChainParticipatingSet` (reads
/// `OperatorRegistry.getParticipatingNodes()` at startup, then again on each registry
/// refresh) — see `operator_registry::bootstrap`.
#[cfg(any(test, feature = "test-support"))]
#[derive(Debug)]
pub struct ConfigParticipatingSet {
    active: HashSet<NodeId>,
    operators: HashMap<Address, NodeId>,
}

#[cfg(any(test, feature = "test-support"))]
impl ConfigParticipatingSet {
    /// Build from a known `NodeId` set that no operator address claims.
    #[must_use]
    pub fn new(active: HashSet<NodeId>) -> Self {
        Self {
            active,
            operators: HashMap::new(),
        }
    }

    /// The `NodeId` each participating operator address claims.
    #[must_use]
    pub fn with_operators(self, operators: HashMap<Address, NodeId>) -> Self {
        Self { operators, ..self }
    }

    /// Empty set. An empty participating set rejects every record.
    #[must_use]
    pub fn empty() -> Self {
        Self::new(HashSet::new())
    }
}

#[cfg(any(test, feature = "test-support"))]
impl ParticipatingSet for ConfigParticipatingSet {
    fn is_active(&self, node_id: &NodeId) -> bool {
        self.active.contains(node_id)
    }

    fn is_operator_node(&self, operator: &Address, node_id: &NodeId) -> bool {
        self.operators.get(operator) == Some(node_id)
    }

    fn active_nodes(&self) -> Vec<NodeId> {
        self.active.iter().copied().collect()
    }

    fn len(&self) -> usize {
        self.active.len()
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]
mod tests;

/// A participating set that holds every id, for unit tests that read the
/// whole routing table.
#[cfg(test)]
#[derive(Debug)]
pub(crate) struct AllParticipating;

#[cfg(test)]
impl ParticipatingSet for AllParticipating {
    fn is_active(&self, _: &NodeId) -> bool {
        true
    }

    fn is_operator_node(&self, _: &Address, _: &NodeId) -> bool {
        true
    }

    fn active_nodes(&self) -> Vec<NodeId> {
        Vec::new()
    }
}
