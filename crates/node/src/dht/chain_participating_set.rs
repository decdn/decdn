//! Chain-backed [`ParticipatingSet`] implementation.
//!
//! This module owns the **projection** only: the cached `NodeId → active?` set
//! and its accessors. The `OperatorRegistry` snapshot that keeps it current lives in
//! [`crate::dht::operator_registry`], which builds this via
//! `ChainParticipatingSet::from_parts` and shares one `getRegisteredNodes` read with
//! the other registry projections.
//!
//! The cached set is the parallel `active[]` that
//! `OperatorRegistry.getRegisteredNodes()` computes per entry — the full `isActive`
//! predicate: registered, with a deposit that covers this epoch's burn. The
//! registry re-reads it every five minutes, and early when a lookup here misses
//! (a node that registered since the last read), at most once per minute.
//!
//! # Spec mapping
//!
//! - ADR 022 §STORE Flow: the receiver checks `holder` is in the cached
//!   participating set populated from `OperatorRegistry.getRegisteredNodes()`.
//! - ADR 019 § Step 3.3: the registry snapshot pattern.
//!
//! # Failure model
//!
//! Bootstrap RPC failure → the registry bootstrap propagates the error (the
//! runtime treats it as fatal; the DHT cannot function without a participating set).
//! A failed re-read keeps the previous set and counts
//! `decdn_operator_registry_resync_failures_total`;
//! `decdn_operator_registry_last_resync_timestamp_seconds` reports when
//! the last one succeeded, and `decdn_participating_set_count` the set size.

use std::collections::HashSet;
use std::sync::{Arc, RwLock};

use crate::chain_events::refresh::RefreshTrigger;
use crate::dht::chain_projection::ChainProjection;
use crate::dht::participating_set::ParticipatingSet;
use crate::dht::routing::NodeId;

/// Names the projection in the poison-recovery `warn!`.
const LABEL: &str = "ChainParticipatingSet active set";

/// Chain-backed participating set. The runtime holds one `Arc<dyn ParticipatingSet>` and
/// consumers read the cached set through it.
#[derive(Debug)]
pub struct ChainParticipatingSet {
    proj: ChainProjection<HashSet<NodeId>>,
    /// Asks the registry for an early re-read when a lookup misses.
    on_miss: RefreshTrigger,
}

impl ChainParticipatingSet {
    /// Assemble from the active-set state owned by `operator_registry`.
    pub(super) const fn from_parts(
        active: Arc<RwLock<HashSet<NodeId>>>,
        on_miss: RefreshTrigger,
    ) -> Self {
        Self {
            proj: ChainProjection::from_parts(active, LABEL),
            on_miss,
        }
    }
}

impl ParticipatingSet for ChainParticipatingSet {
    fn is_active(&self, node_id: &NodeId) -> bool {
        let active = self.proj.read(|s| s.contains(node_id));
        if !active {
            // A node registered since the last snapshot reads inactive until
            // the next one; the request pulls that read forward. An inactive
            // node asks too, and the registry's rate limit bounds the cost.
            self.on_miss.request();
        }
        active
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
