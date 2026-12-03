//! Origin attestation checks (ADR 022 § Origin Attestation).
//!
//! An attestation is a seated origin's signed statement that it serves a hash
//! in a namespace for a bounded time. It is valid when all of these hold:
//!
//! - its namespace is not 0, and its signature recovers to an operator that
//!   holds an origin seat in that namespace now;
//! - the operator is in the node's current registered set: the
//!   `OperatorRegistry` snapshot binds it to a `NodeId`. Registration is the
//!   whole test. An origin registers with no deposit and never participates,
//!   so the participating set does not gate an attestation. A seat outlives
//!   its operator's registration until someone prunes it, so the seat alone
//!   does not admit;
//! - this node's deny-set does not name the operator;
//! - its lifetime lies in `[MIN_ATTESTATION_TTL_SEC, MAX_ATTESTATION_TTL_SEC]`;
//! - it is live: `now − ttl < timestamp ≤ now + MAX_ATTESTATION_FUTURE_SKEW_US`.
//!
//! So an attestation expires on its own, and unseating its signer from its
//! namespace, or its leaving the registered set, cancels it at the next check.
//!
//! [`AttestationVerifier`] is the one check every caller shares: the DHT
//! receiver before it stores a record and before it answers with one, the
//! lookup before it opens a provider, the pull leg before it keeps an
//! upstream's attestation, and the serve gate before it serves a hash.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock};

use alloy::dyn_abi::Eip712Domain;
use alloy::primitives::{Address, U256};
use decdn_protocol::OriginAttestation;

use crate::chain_events::refresh::RefreshTrigger;
use crate::dht::routing::NodeId;
use crate::dht::seated_origins::SeatedOrigins;

/// The node's current registered set, read per operator from the registry
/// snapshot's `operator → NodeId` binding. The snapshot holds every registered
/// node, origins and lapsed operators included, and the binding is live, so a
/// registry refresh takes effect at the next check.
#[derive(Clone)]
pub struct RegisteredOperators {
    operator_to_node: Arc<RwLock<HashMap<Address, NodeId>>>,
    on_miss: Option<MissRefresh>,
}

/// The early re-read a binding miss asks for, and the asks already made.
#[derive(Clone)]
struct MissRefresh {
    trigger: RefreshTrigger,
    /// How many registry snapshots are installed.
    installs: Arc<AtomicU64>,
    /// Operator → the install count when the check last asked for it.
    asked: Arc<Mutex<HashMap<Address, u64>>>,
}

/// Whether a binding miss for an operator asks for an early re-read now.
/// `asked_at` is the install count when the check last asked for it, and
/// `installs` the count now. The check asks once, then stays quiet through
/// the snapshot that answers the ask: an operator still absent from that
/// fresh snapshot asks again only after one more install.
pub(crate) const fn asks_for_refresh(asked_at: Option<u64>, installs: u64) -> bool {
    match asked_at {
        Some(asked_at) => installs > asked_at.saturating_add(1),
        None => true,
    }
}

impl std::fmt::Debug for RegisteredOperators {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let registered = crate::dht::chain_projection::with_read(
            &self.operator_to_node,
            "chain operator reverse map",
            HashMap::len,
        );
        f.debug_struct("RegisteredOperators")
            .field("registered", &registered)
            .finish_non_exhaustive()
    }
}

impl RegisteredOperators {
    /// The registered set over the registry snapshot's reverse projection.
    #[must_use]
    pub const fn new(operator_to_node: Arc<RwLock<HashMap<Address, NodeId>>>) -> Self {
        Self {
            operator_to_node,
            on_miss: None,
        }
    }

    /// Ask `trigger` for an early registry re-read when a lookup finds no
    /// binding: the operator may have registered since the last snapshot.
    /// `installs` counts installed snapshots; an operator asks at most once
    /// per snapshot ([`asks_for_refresh`]), so a seat whose operator left
    /// the registry does not pull a re-read on every check.
    #[must_use]
    pub(crate) fn with_refresh(
        mut self,
        trigger: RefreshTrigger,
        installs: Arc<AtomicU64>,
    ) -> Self {
        self.on_miss = Some(MissRefresh {
            trigger,
            installs,
            asked: Arc::new(Mutex::new(HashMap::new())),
        });
        self
    }

    /// Whether the registry snapshot binds `operator` to a `NodeId`.
    #[must_use]
    pub fn is_registered(&self, operator: &Address) -> bool {
        self.node_of(operator).is_some()
    }

    /// The `NodeId` the registry snapshot binds `operator` to, or `None` when
    /// it holds no binding for it.
    #[must_use]
    pub fn node_of(&self, operator: &Address) -> Option<NodeId> {
        let node = crate::dht::chain_projection::with_read(
            &self.operator_to_node,
            "chain operator reverse map",
            |rev| rev.get(operator).copied(),
        );
        if node.is_none()
            && let Some(miss) = &self.on_miss
        {
            miss.on_miss(operator);
        }
        node
    }
}

impl MissRefresh {
    /// Ask for an early re-read for `operator` unless [`asks_for_refresh`]
    /// holds it back. Entries that no longer hold an ask back are dropped.
    fn on_miss(&self, operator: &Address) {
        let installs = self.installs.load(Ordering::Acquire);
        let mut asked = self.asked.lock().unwrap_or_else(PoisonError::into_inner);
        if !asks_for_refresh(asked.get(operator).copied(), installs) {
            return;
        }
        asked.retain(|_, at| !asks_for_refresh(Some(*at), installs));
        asked.insert(*operator, installs);
        drop(asked);
        self.trigger.request();
    }
}

/// Verifies origin attestations against the seated-origin set and the
/// registered set.
#[derive(Clone)]
pub struct AttestationVerifier {
    seated: Arc<dyn SeatedOrigins>,
    registered: RegisteredOperators,
    domain: Eip712Domain,
}

impl std::fmt::Debug for AttestationVerifier {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AttestationVerifier")
            .field("seated", &self.seated.len())
            .field("registered", &self.registered)
            .finish_non_exhaustive()
    }
}

impl AttestationVerifier {
    /// Build a verifier over the seated-origin set, the registered set and
    /// the `OperatorRegistry` EIP-712 domain the signatures use.
    #[must_use]
    pub fn new(
        seated: Arc<dyn SeatedOrigins>,
        registered: RegisteredOperators,
        domain: Eip712Domain,
    ) -> Self {
        Self {
            seated,
            registered,
            domain,
        }
    }

    /// The EIP-712 domain attestations are signed under.
    #[must_use]
    pub const fn domain(&self) -> &Eip712Domain {
        &self.domain
    }

    /// Whether `operator` may sign its own attestations in `namespace` now:
    /// it holds a seat there and [`Self::admits`] it. A seated node signs one
    /// in each such namespace whose origin roots hold the hash.
    #[must_use]
    pub fn may_attest(&self, namespace: U256, operator: &Address) -> bool {
        self.admits(namespace, operator)
    }

    /// Whether `operator` may attest in at least one namespace now: it holds
    /// a seat in some non-zero namespace and it is in the registered set.
    #[must_use]
    pub fn may_attest_any(&self, operator: &Address) -> bool {
        self.seated.holds_seat(operator) && self.registered.is_registered(operator)
    }

    /// Ask the seat set for an early re-read, rate-limited by the seat
    /// snapshot. A node whose own backend holds a hash it cannot attest calls
    /// this, so a newly seated origin attests its content within a minute.
    pub fn request_seat_refresh(&self) {
        self.seated.request_refresh();
    }

    /// The operator whose signature `attestation` carries for `hash`, or
    /// `None` when the signature does not recover. Says nothing about
    /// validity; see [`Self::verify`].
    #[must_use]
    pub fn recover(&self, hash: [u8; 32], attestation: &OriginAttestation) -> Option<Address> {
        decdn_incentive::recover_origin_attestation_signer(hash, attestation, &self.domain).ok()
    }

    /// Whether `signer` may attest in `namespace` now: the namespace is not
    /// 0, `signer` holds a seat in it, and `signer` is in the registered set.
    #[must_use]
    pub fn admits(&self, namespace: U256, signer: &Address) -> bool {
        !namespace.is_zero()
            && self.seated.is_seated_in(namespace, signer)
            && self.registered.is_registered(signer)
    }

    /// The signer of `attestation` for `hash` when it is valid at `now_us`,
    /// else `None`.
    #[must_use]
    pub fn verify_at(
        &self,
        hash: [u8; 32],
        attestation: &OriginAttestation,
        now_us: u64,
    ) -> Option<Address> {
        if !attestation.ttl_in_bounds() || !attestation.is_live_at(now_us) {
            return None;
        }
        self.recover(hash, attestation)
            .filter(|signer| self.still_valid(attestation, signer, now_us))
    }

    /// Whether `attestation`, whose signature already recovered to `signer`,
    /// is valid at `now_us`. A caller that cached the signer skips the
    /// recovery with this.
    #[must_use]
    pub fn still_valid(
        &self,
        attestation: &OriginAttestation,
        signer: &Address,
        now_us: u64,
    ) -> bool {
        attestation.ttl_in_bounds()
            && attestation.is_live_at(now_us)
            && self.admits(U256::from_be_bytes(attestation.namespace_id), signer)
    }

    /// The signer of `attestation` for `hash` when it is valid now, else
    /// `None`.
    #[must_use]
    pub fn verify(&self, hash: [u8; 32], attestation: &OriginAttestation) -> Option<Address> {
        self.verify_at(hash, attestation, crate::handlers::timestamp_skew::now_us())
    }
}

/// Sign an origin attestation for `hash` in `namespace` as `signer`, stamped
/// `timestamp_us` with a lifetime of `ttl_sec`. A seated origin signs its own
/// this way; tests use it to build valid records.
///
/// # Errors
///
/// Propagates a signer failure.
pub fn sign_attestation<S: alloy::signers::SignerSync>(
    signer: &S,
    domain: &Eip712Domain,
    hash: [u8; 32],
    namespace: U256,
    timestamp_us: u64,
    ttl_sec: u32,
) -> anyhow::Result<OriginAttestation> {
    decdn_incentive::sign_origin_attestation(
        signer,
        domain,
        hash,
        namespace.to_be_bytes(),
        timestamp_us,
        ttl_sec,
    )
    .map_err(|e| anyhow::anyhow!("sign origin attestation: {e}"))
}

/// Fixtures for tests that need valid attestations: one seated origin key, a
/// verifier that admits it, and a signer for any hash.
#[cfg(any(test, feature = "test-support"))]
pub mod test_support;

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests;
