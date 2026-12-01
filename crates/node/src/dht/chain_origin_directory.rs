//! Chain-backed [`OriginDirectory`] implementation.
//!
//! Resolves a request's **namespace** to the set of currently-active operator
//! `NodeId`s authorised as origins for it. The resolution chain (ADR 022 §
//! FIND\_VALUE Flow "Origin discovery", ADR 011 § Origin Assignment
//! Authority) is:
//!
//!   seated-origin set (`OriginAssignment.getOrigins(namespaceId)`) → `[operator...]`
//!     → capacity-bond reverse projection (`operator → NodeId`, binding only)
//!     → keep operators the shared [`StakerSet`] reports `active`
//!
//! The bare hash carries no origin information (ADR 002 § Retrieval by
//! namespace): the request supplies the namespace its content is published
//! under. `namespaceId == 0` names no namespace, so it resolves to no origins.
//!
//! The operator set comes from the shared [`SeatedOrigins`] snapshot, which
//! holds every seat in every namespace and is kept current by
//! [`crate::origin_seat_watcher`]. A lookup makes no chain read: a namespace
//! the snapshot does not list resolves to no origins and asks the snapshot for
//! an early re-read, which the snapshot's refresh loop rate-limits.
//!
//! Every stage after the seat set reads live state: the `operator → NodeId`
//! binding and staker liveness, so a liveness change takes effect on the next
//! lookup.

use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use alloy::primitives::{Address, U256};

use crate::dht::attestation::RegisteredOperators;
use crate::dht::origin::OriginDirectory;
use crate::dht::routing::NodeId;
use crate::dht::seated_origins::SeatedOrigins;
use crate::dht::staker_set::StakerSet;

/// Chain-backed origin directory: resolves a namespace from the seated-origin
/// snapshot to active `NodeId`s against the shared capacity-bond reverse
/// projection.
pub struct ChainOriginDirectory {
    seated: Arc<dyn SeatedOrigins>,
    /// The registered set: the capacity-bond reverse projection and staker
    /// liveness, the same rule the attestation verifier applies.
    registered: RegisteredOperators,
}

impl std::fmt::Debug for ChainOriginDirectory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChainOriginDirectory")
            .finish_non_exhaustive()
    }
}

impl ChainOriginDirectory {
    /// Build a directory over the shared seated-origin snapshot and chain
    /// projections. No RPC.
    #[must_use]
    pub fn new(
        seated: Arc<dyn SeatedOrigins>,
        operator_to_node: Arc<RwLock<HashMap<Address, NodeId>>>,
        staker_set: Arc<dyn StakerSet>,
    ) -> Self {
        Self {
            seated,
            registered: RegisteredOperators::new(operator_to_node, staker_set),
        }
    }

    /// Resolve an operator address set to active origin `NodeId`s: keep each
    /// operator in the
    /// registered set ([`RegisteredOperators::active_node`]) as its `NodeId`,
    /// and sort + dedup for a deterministic order. An operator with no reverse
    /// binding is dropped: the registry has not observed its node
    /// registration.
    fn resolve(&self, operators: &[Address]) -> Vec<NodeId> {
        let mut nodes: Vec<NodeId> = operators
            .iter()
            .filter_map(|op| self.registered.active_node(op))
            .collect();
        nodes.sort_unstable();
        nodes.dedup();
        nodes
    }
}

#[async_trait::async_trait]
impl OriginDirectory for ChainOriginDirectory {
    async fn lookup_origins(&self, namespace_id: U256) -> Vec<NodeId> {
        // Namespace 0 (NO_NAMESPACE) authorizes nothing by construction
        // (ADR 002 §Namespace 0).
        if namespace_id == U256::ZERO {
            return Vec::new();
        }
        self.resolve(&self.seated.origins_in(namespace_id))
    }

    fn origin_nodes(&self, operators: &[Address]) -> Vec<NodeId> {
        self.resolve(operators)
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
