//! Funding admission for one serve stream (ADR 003 § Pool solvency, ADR 005
//! § Open-time refusal classes).
//!
//! The funding gates read the pool, the signer's registration and the lane:
//! pool status, signer authorization, capability intake, the lane, a closing
//! pool, an expiring capability, and the pool deposit gate. Each runs once per stream, at one point: when the
//! payer's first proof is on the stream
//! ([`ClientHandler::admit_on_first_proof`]).
//!
//! Every open answers before admission: a hit, a partial that covers the
//! span, the node's own origin with a proven size, and a miss that answers
//! with its upstream's proven size. An open the payer does not take costs no
//! chain read and starts no fill, and a refusal rides in a `StreamError` frame
//! before any `ChunkData`.
//!
//! Admission takes only the stream's place against its own client's cap.
//! The funding gates can wait on a chain read, and the proof that started
//! them can be junk, so the stream takes the rest of its [`ServeHold`], its
//! node-wide slot and the blob pin (`InUse`), when a proof first credits it
//! ([`ClientHandler::acquire_credit`]). So an unpaid stream can neither shed
//! another client's serves nor hold a blob against capacity eviction, and a
//! client cannot pass its own cap with streams it has not paid yet. No
//! load-shed gate runs at the first credit: the node has taken the payer's
//! proof, so it serves the stream. On a pressured node the stream takes the
//! place of a stalled one there ([`ClientHandler::take_hold`]).
//!
//! The empty blob sells no byte and skips admission. A free stream, one this
//! node quoted zero, admits at once with its hold and no funding gate.

use std::sync::atomic::{AtomicBool, Ordering};

use decdn_incentive::payment_pool::SignerAuthorization;

use super::credit::SendGuards;
use super::outcome::ServeEnd;
use super::{
    Address, Arc, B256, BufferedProofReader, CHUNK_BYTES, CapabilityDrop, ClientHandler,
    Connection, Deployment, Hash, LaneDeliveryState, LaneId, Mutex, PublicKey, RecvStream,
    SendStream, ServeRejectReason, StreamRequest, StreamRequestExt,
};
use crate::dispatch::{Earned, Shield};
use crate::load_shed::{RequestClass, ShedSlot};
use crate::pool_view::{Lifecycle, PoolStatus, ReadPriority};

/// What the funding gates read and resolved for a request.
pub(super) struct Funding {
    /// The pool's status, or `None` when no pool view is wired.
    pub(super) pool_status: Option<PoolStatus>,
    /// The request's lane, after capability intake, or `None` when the request
    /// names no lane this node holds.
    pub(super) known_lane: Option<Arc<Mutex<LaneDeliveryState>>>,
}

/// An open that answered before admission: what its load-shed and funding
/// gates need when the payer's first proof arrives.
pub(super) struct DeferredAdmission {
    /// The stream's request. Boxed: its pool account makes it the largest
    /// part of the admission.
    req: Box<StreamRequest>,
    /// The request's extension, for its capability.
    ext: StreamRequestExt,
    /// The `PaymentPool` contract the request names, or `None` when this
    /// node does not accept it: admission refuses that request.
    deployment: Option<Deployment>,
    /// The verified client binding the request resolved, if any.
    verified_client: Option<Address>,
    /// The lane the request names, or `None` when it carries no binding.
    lane_key: Option<LaneId>,
    /// The requesting peer, for the refusal logs.
    peer: PublicKey,
    /// The quoted price.
    rate_per_mb: u64,
    /// The blob size the answer states, for the deposit gate's price.
    total_bytes: u64,
    /// The serve tier the load-shed gate admits the stream under.
    class: RequestClass,
    /// The requesting peer's node id, the load-shed gate's per-client key.
    client_node_id: B256,
    /// The connection's paid mark, which the stream's send guards set when a
    /// proof commits.
    proof_accepted: ProofAccepted,
}

impl DeferredAdmission {
    /// The admission an open that answered before admission runs at its first
    /// proof.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn new(
        req: StreamRequest,
        ext: StreamRequestExt,
        deployment: Option<Deployment>,
        verified_client: Option<Address>,
        lane_key: Option<LaneId>,
        peer: PublicKey,
        rate_per_mb: u64,
        total_bytes: u64,
        class: RequestClass,
        client_node_id: B256,
        proof_accepted: ProofAccepted,
    ) -> Self {
        Self {
            req: Box::new(req),
            ext,
            deployment,
            verified_client,
            lane_key,
            peer,
            rate_per_mb,
            total_bytes,
            class,
            client_node_id,
            proof_accepted,
        }
    }

    /// Set the blob size the answer states, for an open that learns it after
    /// the admission is built: a miss learns it from its upstream.
    pub(super) const fn set_total_bytes(&mut self, total_bytes: u64) {
        self.total_bytes = total_bytes;
    }

    /// Whether the stream is free: this node quoted it zero, which it does
    /// only to a peer in `payment.free_peers` (ADR 005 § Quote rules). A free
    /// stream sends no proof, so it skips the first-proof wait, the funding
    /// gates and the credit window.
    pub(super) const fn is_free(&self) -> bool {
        self.rate_per_mb == 0
    }
}

/// The lane a paying stream pays on.
pub(super) struct Payer {
    /// The lane's key.
    pub(super) lane_key: LaneId,
    /// The lane.
    pub(super) lane: Arc<Mutex<LaneDeliveryState>>,
    /// The rate the stream was quoted, which prices the credit it claims.
    pub(super) rate_per_mb: u64,
}

/// A stream that passed admission: the lane it pays on and the checks that run
/// before each send.
pub(super) struct Admitted {
    /// The lane the stream pays on, or `None` for a free stream
    /// ([`DeferredAdmission::is_free`]).
    pub(super) payer: Option<Payer>,
    /// The takedown, pool and signer checks that run before each send, and the
    /// stream's hold once it has one.
    pub(super) guards: SendGuards,
}

/// What a stream holds from its admission to its end. Until a proof credits a
/// paid stream, the hold is its place against its client's cap alone. A free
/// stream holds all of it from its admission.
#[derive(Debug)]
#[must_use = "dropping the hold releases the stream's slot and pin"]
pub(super) struct ServeHold {
    /// The stream's load-shed slot: per-client from admission, node-wide too
    /// from the first credit.
    pub(super) shed: ShedSlot,
    /// The pin that keeps capacity eviction away from the stream's blob, from
    /// the first credit.
    pin: Option<decdn_cache::InUse>,
}

/// Whether the node has accepted a payment proof on a connection: set when a
/// voucher or a preimage reveal on any of its streams credits the lane. A
/// proof the node rejects, or accepts but that credits nothing (a replayed
/// reveal, a voucher with nothing left to claim), does not set it. The accept loop reads
/// it to decide whether the connection may wait in the dispatch idle pool
/// with the paid idle close (ADR 005 § Unpaid streams, § Connection lifetime).
/// Every stream on the connection shares one mark.
///
/// It also carries the connection's dispatch [`Shield`]: a credited stream
/// exempts the connection from work-slot preemption until it stalls, and a
/// free stream exempts it for good.
#[derive(Debug, Clone, Default)]
pub(super) struct ProofAccepted {
    paid: Arc<AtomicBool>,
    shield: Shield,
}

impl ProofAccepted {
    /// The mark of a connection whose dispatch permit holds `shield`.
    pub(super) fn new(shield: Shield) -> Self {
        Self {
            paid: Arc::default(),
            shield,
        }
    }

    /// Mark the connection as one that has paid, and shield it for the stream
    /// that a proof just credited.
    pub(super) fn mark(&self) -> Earned {
        self.paid.store(true, Ordering::Release);
        self.shield.earn()
    }

    /// Shield a connection the node serves free (ADR 005 § Quote rules). It
    /// does not count as paid: it keeps the unpaid idle close.
    pub(super) fn mark_free(&self) {
        self.shield.raise();
    }

    /// Whether a proof has credited the lane on the connection.
    pub(super) fn get(&self) -> bool {
        self.paid.load(Ordering::Acquire)
    }
}

impl ClientHandler {
    /// Where this request's chain reads go in the admission read queue:
    /// [`ReadPriority::Paying`] when the requester's own lane has paid this
    /// node. A registered lane, or one whose only voucher opened a chain at
    /// zero, does not count: the owner of one pool can make any number of those
    /// for free.
    async fn read_priority(&self, lane_key: Option<LaneId>) -> ReadPriority {
        let lane = lane_key.and_then(|key| self.lanes.get(&key).map(|e| Arc::clone(e.value())));
        match lane {
            Some(lane) if !lane.lock().await.state.owed().is_zero() => ReadPriority::Paying,
            _ => ReadPriority::Other,
        }
    }

    /// The funding gates up to the deposit gate, for a request that names
    /// `lane_key` on the accepted pool `deployment` (ADR 003 § Pool solvency,
    /// § Capability delegation): the pool status, capability verification,
    /// the signer's authorization for a requester that holds a lane or a
    /// verified grant, a closing pool, then the grant's lane registration, at
    /// what the chain paid on a lane this node holds no record of, the lane, and
    /// the expiry margin of the lane or, with no lane, of the grant. A refused
    /// request registers no lane and raises no lane's terms.
    /// Returns what they read, or the refusal.
    ///
    /// With no pool view wired for `deployment` (dev/test) the pool gates pass
    /// and no lane registers from a capability.
    // Linear sequence of gates, each one refusal.
    #[allow(clippy::cognitive_complexity, clippy::too_many_lines)]
    pub(super) async fn funding_gates(
        &self,
        req: &StreamRequest,
        ext: &StreamRequestExt,
        deployment: Deployment,
        verified_client: Option<Address>,
        lane_key: Option<LaneId>,
        rate_per_mb: u64,
    ) -> Result<Funding, ServeRejectReason> {
        let pool_id = B256::from(req.pool_id);
        let pool_view = self.pool_view(deployment);
        let priority = self.read_priority(lane_key).await;
        // The pool's `getPool` view (owner, remaining, lifecycle), read once and
        // reused by every gate below. The wired view answers from its projection
        // and confirms a pool it has not folded with one batched read. `None` with a
        // view wired means the pool does not exist, is closed, or the read
        // faulted or found no round in time, so the node refuses rather than
        // serve a pool it cannot confirm.
        let pool_status = match pool_view {
            Some(view) => view.status(pool_id, priority).await,
            None => None,
        };
        if pool_view.is_some() && pool_status.is_none() {
            return Err(ServeRejectReason::PoolUnconfirmed);
        }

        // Capability intake (ADR 003 § Capability delegation): a capability
        // signed by the pool owner or one of its issuers authorizes a lane. It
        // runs only with a confirmed pool, so the owner is known. The grant
        // registers its lane only after the closing and expiry gates below, so
        // a refused request leaves no lane behind.
        let intake = match (verified_client, ext.capability.as_ref(), pool_status) {
            (Some(signer), Some(capability), Some(status)) => {
                self.verify_capability(
                    deployment,
                    pool_id,
                    signer,
                    status.owner,
                    capability,
                    priority,
                )
                .await
            }
            _ => Err(CapabilityDrop::Unusable),
        };
        // Why no capability can register the signer. A verified grant clears it,
        // also one the lane does not take below.
        let mut unbacked = intake.as_ref().err().copied();
        let mut grant = intake.ok();
        let held_lane =
            lane_key.and_then(|key| self.lanes.get(&key).map(|e| Arc::clone(e.value())));
        let proven = held_lane.is_some() || grant.is_some();

        // This node lands the capability its lane holds, so a grant counts
        // below only if the lane will hold it. A grant inside the expiry margin
        // cannot pay for a voucher, so no lane takes it, and a lane this node
        // already holds takes only a grant that lowers neither of its terms.
        // The request still runs on that lane, under the lane's own terms, and
        // an unregistered signer then rests on the lane's own capability.
        let expiring_grant = grant
            .as_ref()
            .is_some_and(|grant| self.inside_expiry_margin(grant.expiry));
        if let (Some(offered), Some(lane)) = (&grant, &held_lane) {
            let lane = lane.lock().await;
            let held = &lane.state;
            if !held.accepts_terms(offered.cap, offered.expiry) {
                tracing::debug!(
                    %pool_id,
                    signer = %offered.signer,
                    held_cap = %held.cap,
                    held_expiry = held.expiry,
                    offered_cap = %offered.cap,
                    offered_expiry = offered.expiry,
                    "a capability lowers the cap or expiry its lane holds; the lane keeps its own"
                );
                grant = None;
            }
        }
        if expiring_grant {
            grant = None;
        }

        // Refuse a registered signer whose registration expired or whose
        // `cap - spent` cannot pay one chunk. The grant this node lands with its
        // next redemption raises the registration, so it counts here: the
        // signer pays up to the larger of each term. Only a proven requester
        // costs a signer read: one that holds a lane or presents a verified grant.
        // Any other request reads nothing here and refuses as an unknown lane
        // below. A read fault with no earlier registered read refuses as
        // unconfirmed, never as an exhausted cap.
        let mut unregistered = false;
        let mut signer_has_spent = false;
        if let (Some(view), Some(signer)) = (pool_view, verified_client)
            && proven
        {
            let floor_micro = decdn_incentive::min_payment(CHUNK_BYTES, rate_per_mb);
            let mut auth = view.signer_authorization(pool_id, signer, priority).await;
            if let Some(grant) = &grant {
                auth = auth.map(|auth| auth.raised_by(grant.cap.saturating_to(), grant.expiry));
            }
            let now = self.coarse_clock.unix_seconds();
            if let Some(reason) = super::dispatch::signer_refusal(auth, floor_micro, now) {
                return Err(reason);
            }
            unregistered = matches!(auth, Some(SignerAuthorization::Unregistered));
            signer_has_spent =
                matches!(auth, Some(SignerAuthorization::Registered { spent, .. }) if spent > 0);
        }
        // The lane keeps its own capability, so this node lands that one, and
        // its issuer can be revoked since the lane took it.
        if unregistered
            && unbacked.is_none()
            && grant.is_none()
            && let (Some(lane), Some(signer), Some(status)) =
                (&held_lane, verified_client, pool_status)
        {
            unbacked = self
                .held_capability_drop(deployment, pool_id, signer, status.owner, lane, priority)
                .await;
        }

        // A `Closing` pool takes no top-up, and its redemption ends at the
        // dispute deadline, so this node does not serve on it. A requester that
        // holds a lane, or presents a verified grant for one, hears `Unfunded`;
        // anyone else `NotFound`.
        if let Some(status) = pool_status
            && matches!(status.lifecycle, Lifecycle::Closing { .. })
        {
            return Err(ServeRejectReason::PoolClosing { proven });
        }

        // An unregistered signer pays only through a capability this node can
        // still register, so the request must present one, also on a lane this
        // node holds: the issuer of the lane's own capability can be revoked
        // since the lane took it.
        if let Some(mut grant) = grant {
            // A lane this node holds no record of starts at what the chain paid
            // on it, so that amount is no credit here. The pool has paid no
            // lane of a signer that has spent nothing. The
            // signer read can be one refresh interval old, and it cannot hide a
            // payment: only this node redeems its lanes, and while the pool is
            // open it drops no lane whose voucher it redeemed.
            if held_lane.is_none()
                && signer_has_spent
                && let Some(view) = pool_view
            {
                let paid = view
                    .lane_paid(grant.key(), priority)
                    .await
                    .ok_or(ServeRejectReason::PoolUnconfirmed)?;
                grant.start_at_paid(alloy::primitives::U256::from(paid));
            }
            self.register_grant(deployment, grant).await;
        }

        // The request's one lane read, after intake, so a lane its own
        // capability just registered is visible. Every later decision for this
        // stream uses this answer.
        let known_lane = match lane_key {
            Some(key) => self.lanes.get(&key).map(|e| Arc::clone(e.value())),
            None => None,
        };
        #[cfg(any(test, feature = "test-support"))]
        self.fire_lane_after_resolution();

        // A lane whose capability is inside the expiry margin cannot pay for a
        // voucher, so admitting it would only stop at the first one. With no
        // lane, a request whose grant is inside the margin refuses the same way.
        match known_lane.as_ref() {
            Some(lane) => {
                let expiry = lane.lock().await.state.expiry;
                if self.inside_expiry_margin(expiry) {
                    return Err(ServeRejectReason::CapabilityExpired);
                }
                match unbacked.filter(|_| unregistered) {
                    Some(CapabilityDrop::IssuerUnconfirmed) => {
                        return Err(ServeRejectReason::PoolUnconfirmed);
                    }
                    Some(CapabilityDrop::Unusable) => {
                        return Err(ServeRejectReason::SignerUnregistered);
                    }
                    None => {}
                }
            }
            None if expiring_grant => return Err(ServeRejectReason::CapabilityExpired),
            None => {}
        }
        Ok(Funding {
            pool_status,
            known_lane,
        })
    }

    /// Admit an open that answered before admission, once its payer's first
    /// proof is on the stream: the load-shed gate, the funding gates, then the
    /// lane the stream pays on, then the deposit gate. Returns the admitted
    /// lane and the stream's send checks, or the refusal. The stream holds only
    /// its place against its client's cap: it takes the rest of its
    /// [`ServeHold`] at its first credit.
    ///
    /// A request that names a pool this node does not accept refuses
    /// `UnacceptedPool` first, with no chain read. The load-shed
    /// gate runs next, so a loaded node reads no chain state for a stream it
    /// sheds. It refuses `LoadShedHit` or `LoadShedMiss` by the
    /// open's tier; both sign `NotFound`. A request with no verified binding
    /// names no lane and refuses `OwnerMismatch`; a bound request with no lane
    /// refuses `UnknownLane`. Both sign `NotFound`, so a requester cannot map
    /// lane existence.
    ///
    /// A free stream ([`DeferredAdmission::is_free`]) admits with no proof:
    /// it takes its hold here, and no funding gate runs.
    pub(super) async fn admit_on_first_proof(
        &self,
        adm: DeferredAdmission,
    ) -> Result<Admitted, ServeRejectReason> {
        if adm.is_free() {
            adm.proof_accepted.mark_free();
            let mut hold = self.reserve_hold(&adm)?;
            self.take_hold(&mut hold, Hash::from_bytes(adm.req.hash));
            return Ok(Admitted {
                payer: None,
                guards: SendGuards::free(adm.req.namespace_id, adm.proof_accepted, hold),
            });
        }
        // The payer's first proof starts admission. It is unchecked here, so
        // the stream takes the rest of its hold, and the connection counts as
        // paid, only once a proof credits the stream (`acquire_credit`).
        let Some(deployment) = adm.deployment else {
            return Err(ServeRejectReason::UnacceptedPool);
        };
        let hold = self.reserve_hold(&adm)?;
        let funding = self
            .funding_gates(
                &adm.req,
                &adm.ext,
                deployment,
                adm.verified_client,
                adm.lane_key,
                adm.rate_per_mb,
            )
            .await?;
        let Some(lane_key) = adm.lane_key else {
            self.warn_unbound_request(&adm.peer);
            return Err(ServeRejectReason::OwnerMismatch);
        };
        let Some(lane) = funding.known_lane else {
            if let Some(suppressed) = self.unknown_lane_warn.admit() {
                tracing::warn!(
                    peer = %adm.peer,
                    ?lane_key,
                    suppressed,
                    interval = ?self.unknown_lane_warn.interval(),
                    "stream request on unknown lane; refusing at admission"
                );
            }
            return Err(ServeRejectReason::UnknownLane);
        };
        // The pool's `remaining − M` must cover the request's chunk-group-aligned
        // span at this node's rate, capped at one chunk. The pull-through tiers in
        // `window.rs` run the same gate.
        let guard_bytes =
            super::dispatch::aligned_span(adm.req.byte_offset, adm.req.byte_len, adm.total_bytes)
                .min(CHUNK_BYTES);
        if let Some(status) = funding.pool_status
            && !self.pool_remaining_covers_window(status.remaining, guard_bytes, adm.rate_per_mb)
        {
            self.log_deposit_refusal(
                B256::from(adm.req.pool_id),
                Hash::from_bytes(adm.req.hash),
                status
                    .remaining
                    .saturating_sub(self.pool_min_remaining_deposit),
                decdn_incentive::min_payment(guard_bytes, adm.rate_per_mb),
            );
            return Err(ServeRejectReason::InsufficientDeposit);
        }
        let guards = self
            .send_guards(&lane, adm.req.namespace_id, adm.proof_accepted, hold)
            .await;
        Ok(Admitted {
            payer: Some(Payer {
                lane_key,
                lane,
                rate_per_mb: adm.rate_per_mb,
            }),
            guards,
        })
    }

    /// Take the rest of a stream's hold of `hash`: count its slot against the
    /// node, which on a pressured node ends the longest-stalled stream, and pin
    /// the blob. A stream takes it once: a free one at admission, a paid one at
    /// its first credit.
    pub(super) fn take_hold(&self, hold: &mut ServeHold, hash: Hash) {
        hold.shed.promote();
        self.shed.relieve();
        hold.pin = Some(self.cache.hold_in_use(hash));
    }

    /// The load-shed gate: whether the node takes one more stream of the open's
    /// tier. It refuses `LoadShedHit` or `LoadShedMiss` by the tier. A stream it
    /// admits takes its place against its client's cap, and nothing more.
    fn reserve_hold(&self, adm: &DeferredAdmission) -> Result<ServeHold, ServeRejectReason> {
        self.shed
            .check(adm.class, adm.client_node_id)
            .map(|()| ServeHold {
                shed: self.shed.reserve(adm.client_node_id),
                pin: None,
            })
            .map_err(|reason| {
                self.metrics.load_shed_refused(reason);
                tracing::debug!(
                    ?reason,
                    hash = %Hash::from_bytes(adm.req.hash),
                    class = ?adm.class,
                    "load-shed refusing a stream at admission"
                );
                match adm.class {
                    RequestClass::CacheHit => ServeRejectReason::LoadShedHit,
                    RequestClass::CacheMiss => ServeRejectReason::LoadShedMiss,
                }
            })
    }

    /// Wait until the payer's first proof is buffered on `reader`, under the
    /// fixed first-proof deadline
    /// ([`await_first_proof`](super::proof_wait::await_first_proof)), which
    /// traffic on sibling streams does not extend. The proof stays buffered
    /// for the serve loop.
    ///
    /// # Errors
    ///
    /// The proof wait's faults and the reader's, all peer-attributable.
    pub(super) async fn await_first_proof(
        &self,
        conn: &Connection,
        recv: &mut RecvStream,
        reader: &mut BufferedProofReader,
    ) -> anyhow::Result<()> {
        Box::pin(super::proof_wait::await_first_proof(
            reader.fill_one(recv),
            conn,
        ))
        .await
        .map_err(|e| e.context("waiting for the payer's first proof"))
    }

    /// End a stream whose admission refused at its first proof: write the
    /// refusal's wire class as a `StreamError` before any `ChunkData` and
    /// finish the stream cleanly. The stream ends as `Refused(reason)`, so it
    /// counts on its reason's counter.
    ///
    /// # Errors
    ///
    /// An encoding fault or a write to a stream this node already closed.
    pub(super) async fn refuse_admission(
        &self,
        send: &mut SendStream,
        reason: ServeRejectReason,
    ) -> anyhow::Result<ServeEnd> {
        self.write_midstream_refusal(send, reason).await?;
        Ok(ServeEnd::Refused(reason))
    }
}
