//! Chain-backed [`ParticipatingSet`] implementation.
//!
//! This module owns the **projection** only: the cached `NodeId → active?` set,
//! the per-operator participation and `NodeId` claims, and their accessors. The
//! `OperatorRegistry` snapshot that keeps it current lives in
//! [`crate::dht::operator_registry`], which builds this via
//! `ChainParticipatingSet::from_parts` and shares one `getParticipatingNodes` read with
//! the other registry projections.
//!
//! The cached set is the parallel `active[]` that
//! `OperatorRegistry.getParticipatingNodes()` computes per entry — the full `isActive`
//! predicate: registered, with a deposit that covers this epoch's burn. The
//! registry re-reads it every five minutes and at each epoch boundary. A lookup
//! is a plain set read: a `NodeId` is a free key, so a miss costs no chain read.
//!
//! # Spec mapping
//!
//! - ADR 022 §STORE Flow: the receiver checks `holder` is in the cached
//!   participating set populated from `OperatorRegistry.getParticipatingNodes()`.
//! - ADR 019 § Step 3.2: the registry snapshot pattern.
//!
//! # Failure model
//!
//! Bootstrap RPC failure → the registry bootstrap propagates the error (the
//! runtime treats it as fatal; the DHT cannot function without a participating set).
//! A failed re-read keeps the previous set and counts
//! `decdn_operator_registry_resync_failures_total`;
//! `decdn_operator_registry_last_resync_timestamp_seconds` reports when
//! the last one succeeded, and `decdn_participating_set_count` the set size.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, RwLock};

use alloy::primitives::Address;

use crate::dht::chain_projection::{ChainProjection, with_read};
use crate::dht::operator_registry::Participation;
use crate::dht::participating_set::ParticipatingSet;
use crate::dht::routing::NodeId;

/// Names the projection in the poison-recovery `warn!`.
const LABEL: &str = "ChainParticipatingSet active set";

/// Chain-backed participating set. The runtime holds one `Arc<dyn ParticipatingSet>` and
/// consumers read the cached set through it.
#[derive(Debug)]
pub struct ChainParticipatingSet {
    proj: ChainProjection<HashSet<NodeId>>,
    participation: Arc<RwLock<HashMap<Address, Participation>>>,
    operator_to_node: Arc<RwLock<HashMap<Address, NodeId>>>,
}

impl ChainParticipatingSet {
    /// Assemble from the state owned by `operator_registry`.
    pub(super) const fn from_parts(
        active: Arc<RwLock<HashSet<NodeId>>>,
        participation: Arc<RwLock<HashMap<Address, Participation>>>,
        operator_to_node: Arc<RwLock<HashMap<Address, NodeId>>>,
    ) -> Self {
        Self {
            proj: ChainProjection::from_parts(active, LABEL),
            participation,
            operator_to_node,
        }
    }
}

impl ParticipatingSet for ChainParticipatingSet {
    fn is_active(&self, node_id: &NodeId) -> bool {
        self.proj.read(|s| s.contains(node_id))
    }

    fn is_operator_node(&self, operator: &Address, node_id: &NodeId) -> bool {
        with_read(&self.participation, "chain participation map", |m| {
            m.get(operator).is_some_and(|p| p.active)
        }) && with_read(&self.operator_to_node, "chain operator reverse map", |m| {
            m.get(operator) == Some(node_id)
        })
    }

    fn active_nodes(&self) -> Vec<NodeId> {
        self.proj.read(|s| s.iter().copied().collect())
    }

    fn len(&self) -> usize {
        self.proj.read(HashSet::len)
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
