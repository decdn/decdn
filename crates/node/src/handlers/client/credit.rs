//! Stream credit on the serve path (ADR 003 § Credit Window).
//!
//! A node sends a frame only when the stream's confirmed payment covers it.
//! Credit belongs to the stream: each proof on it claims a share of the lane's
//! payment for it ([`super::LaneDeliveryState::covers`]), and nothing carries
//! between streams. Both serve loops call [`ClientHandler::acquire_credit`]
//! before each send. It reads the payer's proofs while the stream's credit
//! falls short of the frame. It also runs the checks that must hold before each
//! send: the takedown check and the pool, lane and signer re-checks.
//!
//! The loops also time every wait on the client here
//! ([`SendGuards::wait_on_client`]): a proof read, a write, the last message of
//! a stream, and the drain after it. A stream that stalls in one can be told to
//! end, so that another stream takes its place, or so that a node whose free
//! disk is low can evict its blob (ADR 005 § Stalled streams). A last
//! `StreamError` ends at [`FINAL_WRITE_TIMEOUT`](super::FINAL_WRITE_TIMEOUT)
//! instead.

use std::future::Future;
use std::time::{Duration, Instant};

use super::admission::{Payer, ProofAccepted, ServeHold};
use super::outcome::ServeStop;
use super::proof_wait::ChunkProofs;
use super::serve_waits::{ServeWaits, Wait};
use super::voucher::StreamAnchor;
use super::{
    Arc, BufferedProofReader, ClientHandler, Connection, Hash, LaneDeliveryState, LaneId,
    MAX_PROOFS_PER_CHUNK, Mutex, RecvStream, SendStream, U256, VoucherRejectReason, VoucherStop,
};
use crate::dispatch::{Earned, EarnedWait};
use crate::load_shed::SlotWait;

/// What a stream holds for the checks that run before each send: the request's
/// namespace for the attestation check, the lane for the lane re-check, the
/// signer's held cap for the signer re-check, the clock of the wall-clock
/// re-checks, and the stream's [`ServeHold`].
#[derive(Debug)]
pub(super) struct SendGuards {
    /// The namespace the stream's request names, which the attestation check
    /// prefers ([`crate::attestations::Attestations::live`]).
    namespace: [u8; 32],
    /// The cap the lane held at admission, or `None` when no re-check applies.
    held_signer_cap: Option<U256>,
    /// The lane the stream pays on, which the lane re-check looks for in the
    /// live map. `None` for a free stream.
    lane: Option<Arc<Mutex<LaneDeliveryState>>>,
    /// When the pool, lane and signer re-checks last ran.
    last_pool_check: Instant,
    /// How often they run.
    interval: Duration,
    /// The connection's paid mark, set when a proof on this stream commits.
    proof_accepted: ProofAccepted,
    /// The stream's load-shed slot and blob pin. Until a proof credits the
    /// stream, its slot counts against its client alone and it pins nothing.
    hold: ServeHold,
    /// The stream's part in its connection's shield, from its first credit.
    /// A stream without one never stalls: an unpaid stream holds nothing that
    /// another could take, and a free stream keeps its place.
    earned: Option<Earned>,
}

/// One wait of a stream on its client, from [`SendGuards::wait_on_client`].
#[must_use = "the wait ends when this drops"]
pub(super) struct ClientWait<'a>(Option<(SlotWait<'a>, EarnedWait<'a>)>);

impl ClientWait<'_> {
    /// Resolve once the stream must end because it stalled. Never resolves for a
    /// stream that cannot stall.
    pub(super) async fn ended(&self) {
        match &self.0 {
            Some((slot, _)) => slot.ended().await,
            None => std::future::pending().await,
        }
    }
}

impl SendGuards {
    /// Start a wait on the stream's client. It ends when the guard drops.
    pub(super) fn wait_on_client(&mut self) -> ClientWait<'_> {
        ClientWait(self.earned.as_mut().map(|earned| {
            let slot = self.hold.shed.wait_on_client();
            let conn = earned.wait_on_client(slot.stalls_at());
            (slot, conn)
        }))
    }

    /// Record a sent frame of `bytes` paid bytes, which pays for the stream's
    /// next waits on its client.
    pub(super) fn sent(&mut self, bytes: u64) {
        self.hold.shed.pay(bytes);
    }

    /// Give up the waits the stream has paid for, because its credit returned to
    /// its lane.
    pub(super) const fn forfeit(&mut self) {
        self.hold.shed.forfeit();
    }

    /// The stop of a stream that was told to end because it stalled.
    pub(super) fn stalled(&self) -> ServeStop {
        if self.hold.shed.ended_for_disk() {
            ServeStop::LowDiskStalled
        } else {
            ServeStop::Stalled
        }
    }

    /// Whether `fault`, an error of the stream, follows from a lost work slot
    /// ([`Self::is_preempted`]). Such an error counts as a stall, so this logs it.
    pub(super) fn explained_by_preemption(&self, fault: &anyhow::Error) -> bool {
        let preempted = self.is_preempted();
        if preempted {
            tracing::debug!(
                error = %format_args!("{fault:#}"),
                "a fault on a preempted connection counts as a stall"
            );
        }
        preempted
    }

    /// Whether a newcomer took the work slot of the stream's connection over,
    /// because every credited stream on it had stalled. The node has closed the
    /// connection, so a fault of the stream is this node's doing and not a
    /// client that left.
    pub(super) fn is_preempted(&self) -> bool {
        self.earned.as_ref().is_some_and(Earned::is_preempted)
    }

    /// Run `wait`, which only the client can end, until it ends or the stream
    /// must end because it stalled.
    pub(super) async fn until_ended(&mut self, wait: impl Future<Output = ()>) {
        let client = self.wait_on_client();
        tokio::select! {
            biased;
            () = wait => {}
            () = client.ended() => {}
        }
    }

    /// Run `write`, a write to the stream, as a wait on its client. Returns
    /// whether it finished: `false` when the stream ended because it stalled, or
    /// when its connection did ([`Self::is_preempted`]). Part of the message can
    /// be on the wire then, so the caller resets the stream
    /// ([`ClientHandler::end_stalled_write`]).
    ///
    /// # Errors
    ///
    /// The error of `write`.
    pub(super) async fn write(
        &mut self,
        write: impl Future<Output = anyhow::Result<()>>,
    ) -> anyhow::Result<bool> {
        let wait = self.wait_on_client();
        let written = tokio::select! {
            biased;
            written = write => written.map(|()| true),
            () = wait.ended() => Ok(false),
        };
        drop(wait);
        match written {
            Err(e) if self.explained_by_preemption(&e) => Ok(false),
            written => written,
        }
    }

    /// The checks state for a free stream: the takedown and attestation
    /// checks alone run before each send, since the stream reads no pool and
    /// holds no cap. It has its whole `hold` from admission, because no proof
    /// comes.
    pub(super) fn free(
        namespace: [u8; 32],
        proof_accepted: ProofAccepted,
        hold: ServeHold,
    ) -> Self {
        Self {
            namespace,
            held_signer_cap: None,
            lane: None,
            last_pool_check: Instant::now(),
            interval: Duration::MAX,
            proof_accepted,
            hold,
            earned: None,
        }
    }
}

/// How a wait for credit ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Acquired {
    /// The stream's credit covers the frame.
    Ready,
    /// The stream ended before the frame could go out. The caller returns the stop
    /// as the stream's end.
    Stopped(ServeStop),
}

impl ClientHandler {
    /// The checks state for one stream. `namespace` is the request's
    /// namespace, and `hold` the stream's place against its client's cap. The
    /// clock starts now, because admission already verified solvency once.
    pub(super) async fn send_guards(
        &self,
        lane: &Arc<Mutex<LaneDeliveryState>>,
        namespace: [u8; 32],
        proof_accepted: ProofAccepted,
        hold: ServeHold,
    ) -> SendGuards {
        SendGuards {
            namespace,
            held_signer_cap: Some(lane.lock().await.state.cap),
            lane: Some(Arc::clone(lane)),
            last_pool_check: Instant::now(),
            interval: self.pool_recheck_interval(),
            proof_accepted,
            hold,
            earned: None,
        }
    }

    /// The checks that run before each send (ADR 003 § Credit Window, Takedown
    /// latency; § Pool solvency, re-checks).
    ///
    /// - The takedown check runs before every frame. A takedown that lands
    ///   mid-stream stops delivery at the next frame (ADR 011 § Enforcement).
    ///   It resets the stream, and a client that resumes gets the signed
    ///   refusal from the open-time gate.
    /// - The attestation check runs before every frame too. A node serves a
    ///   hash only while it holds a live origin attestation for it (ADR 005
    ///   § Serving rule), so a delivery stops at the next frame once the
    ///   attestation expires with no fresher one kept, or its signer loses its
    ///   seat or lands on the origin deny-set. It resets the stream the same
    ///   way.
    /// - The pool, lane and signer re-checks run on a wall-clock cadence, not on
    ///   every frame. The pool view refreshes only as the node folds on-chain
    ///   redemptions, so reading it faster returns the same value. Each stop is
    ///   in-band, with a clean `PoolExhausted` or `SignerCapExhausted`, so the
    ///   owner learns to fund a pool, raise a cap or issue a fresh capability.
    ///
    /// A free stream (`lane_key` `None`) runs the takedown and attestation
    /// checks alone.
    ///
    /// Returns the stop, or `None` when the stream may send.
    pub(super) async fn pre_send_checks(
        &self,
        send: &mut SendStream,
        recv: &mut RecvStream,
        hash: Hash,
        lane_key: Option<&LaneId>,
        rate_per_mb: u64,
        guards: &mut SendGuards,
    ) -> anyhow::Result<Option<ServeStop>> {
        if self.takedown_landed(hash) {
            Self::terminate_for_takedown(send, recv, hash);
            return Ok(Some(ServeStop::Takedown));
        }
        if !self.attested_now(hash, guards.namespace) {
            Self::terminate_unattested(send, recv, hash);
            return Ok(Some(ServeStop::Unattested));
        }
        let Some(lane_key) = lane_key else {
            return Ok(None);
        };
        if guards.last_pool_check.elapsed() < guards.interval {
            return Ok(None);
        }
        guards.last_pool_check = Instant::now();
        // The pool check runs before the lane check: the settlement service
        // forgets the lanes of a `Closed` pool too, and such a stream stops as
        // a pool close.
        if let Some(stop) = self.stop_on_pool(send, lane_key, hash, guards).await? {
            return Ok(Some(stop));
        }
        if let Some(lane) = &guards.lane
            && !self.lane_is_live(*lane_key, lane)
        {
            return self
                .stop_on_dropped_lane(send, lane_key, hash, guards)
                .await
                .map(Some);
        }
        if let Some(held) = guards.held_signer_cap
            && self
                .signer_cap_drained_midstream(lane_key.pool(), lane_key.signer, held, rate_per_mb)
                .await
        {
            let _wait = guards.wait_on_client();
            self.write_reject(send, VoucherRejectReason::SignerCapExhausted, None)
                .await?;
            tracing::warn!(
                pool_id = %lane_key.pool_id, stopped_signer = %lane_key.signer, %hash,
                "mid-stream SignerCapExhausted: this signer drained its shared cap at other nodes since admission, so its cap−spent headroom no longer covers a chunk; owner should raise the signer's cap or delegate a fresh capability. This is the SIGNER level, distinct from PoolExhausted — the pool may still be solvent on other signers' budgets"
            );
            return Ok(Some(ServeStop::SignerCapExhausted));
        }
        Ok(None)
    }

    /// Stop the stream with `PoolExhausted` when its pool re-check fails
    /// ([`Self::pool_recheck_stop`]). Returns the stop, or `None` when the pool
    /// still funds the stream.
    async fn stop_on_pool(
        &self,
        send: &mut SendStream,
        lane_key: &LaneId,
        hash: Hash,
        guards: &mut SendGuards,
    ) -> anyhow::Result<Option<ServeStop>> {
        let Some(stop) = self.pool_recheck_stop(lane_key, &hash).await else {
            return Ok(None);
        };
        let _wait = guards.wait_on_client();
        self.write_reject(send, VoucherRejectReason::PoolExhausted, None)
            .await?;
        Ok(Some(stop))
    }

    /// Stop the stream with `SignerCapExhausted`, because the node dropped its
    /// lane ([`ClientHandler::forget_lane`]): no voucher on it redeems.
    async fn stop_on_dropped_lane(
        &self,
        send: &mut SendStream,
        lane_key: &LaneId,
        hash: Hash,
        guards: &mut SendGuards,
    ) -> anyhow::Result<ServeStop> {
        tracing::warn!(
            pool_id = %lane_key.pool_id, stopped_signer = %lane_key.signer, %hash,
            "mid-stream lane dropped: the node dropped this stream's lane, because no voucher on it can redeem, so it stops serving it. The client needs a capability that the pool registers, signed by the owner or an active issuer"
        );
        let _wait = guards.wait_on_client();
        self.write_reject(send, VoucherRejectReason::SignerCapExhausted, None)
            .await?;
        Ok(ServeStop::LaneDropped)
    }

    /// Wait until the stream's credit covers a `len`-byte frame, reading the
    /// payer's proofs while it falls short (ADR 003 § Credit Window).
    ///
    /// The stream's credit is `paid − delivered`: `paid` counts the bytes the
    /// proofs on this stream claimed for it, and `delivered` the bytes it has
    /// already sent. The caller adds the frame to `delivered` once it is on the
    /// wire. When the
    /// credit falls short, the node reads one proof at a time and checks again
    /// after each. A proof the node has not read yet costs nothing: whenever it
    /// is read, it claims its share for this stream.
    ///
    /// The wait is bounded. [`MAX_PROOFS_PER_CHUNK`] proofs that leave the credit
    /// short end the stream as [`ServeStop::ProofBudgetExhausted`], because a payer
    /// that sends proofs that credit nothing is at fault, not this node. The
    /// per-frame proof-wait ceiling and the no-progress timeout of
    /// [`super::proof_wait`] end a payer that sends nothing. A stalled stream ends
    /// sooner: on a pressured node when a new one takes its place
    /// ([`ServeStop::Stalled`]), and on a low disk
    /// ([`ServeStop::LowDiskStalled`]).
    ///
    /// The first proof that credits the stream takes the rest of the stream's
    /// [`ServeHold`]. Load pressure does not refuse it: the node has taken the
    /// payer's proof, and admission already ran the load-shed gate.
    ///
    /// A free stream (`payer` `None`) owes nothing, so it waits for no credit:
    /// it runs the checks before each send and is ready.
    ///
    /// # Errors
    ///
    /// A proof read that faults (a transport drop, a stalled or over-ceiling wait),
    /// a lane-store failure, or a broken accounting invariant. A peer-attributable
    /// error carries its marker.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn acquire_credit(
        &self,
        conn: &Connection,
        send: &mut SendStream,
        recv: &mut RecvStream,
        reader: &mut BufferedProofReader,
        anchor: &mut StreamAnchor,
        waits: &mut ServeWaits,
        guards: &mut SendGuards,
        hash: Hash,
        payer: Option<&Payer>,
        rate_per_mb: u64,
        len: u64,
        delivered: u64,
        paid: &mut u64,
    ) -> anyhow::Result<Acquired> {
        let Some(Payer { lane_key, lane, .. }) = payer else {
            return Ok(
                match self
                    .pre_send_checks(send, recv, hash, None, rate_per_mb, guards)
                    .await?
                {
                    Some(stop) => Acquired::Stopped(stop),
                    None => Acquired::Ready,
                },
            );
        };
        let lane_key = *lane_key;
        // One proof budget and one proof-wait ceiling for the whole wait.
        let mut proofs = ChunkProofs::start();
        loop {
            if let Some(stop) = self
                .pre_send_checks(send, recv, hash, Some(&lane_key), rate_per_mb, guards)
                .await?
            {
                return Ok(Acquired::Stopped(stop));
            }
            let credit = paid.saturating_sub(delivered);
            if credit >= len {
                return Ok(Acquired::Ready);
            }
            if proofs.exhausted() {
                let _wait = guards.wait_on_client();
                self.reject_spent_budget(send, lane, proofs.attempts(), len, credit)
                    .await?;
                return Ok(Acquired::Stopped(ServeStop::ProofBudgetExhausted));
            }
            let attempt = proofs.next_attempt();
            // Timed by hand, not through `ServeWaits::time`: nesting this large
            // future in another trips `large_futures`. The wait ends before `?`, so
            // a proof that times out still counts, and a cancel counts it on the
            // guard's drop.
            waits.begin(Wait::Proof);
            let committed = self
                .commit_one_proof(
                    conn,
                    send,
                    recv,
                    reader,
                    anchor,
                    lane_key,
                    Some(lane),
                    rate_per_mb,
                    &proofs,
                    guards,
                )
                .await;
            waits.end();
            let stop = committed.map_err(|e| {
                e.context(format!(
                    "proof {attempt} of at most {MAX_PROOFS_PER_CHUNK} while the stream's \
                     {credit} bytes of credit fell short of a {len}-byte frame"
                ))
            })?;
            match stop {
                VoucherStop::Continue { credited_bytes } => {
                    // Only a proof that credits the lane marks the connection
                    // paid: a replayed reveal or a voucher with nothing left
                    // to claim buys no idle slot.
                    if credited_bytes > 0 && guards.earned.is_none() {
                        guards.earned = Some(guards.proof_accepted.mark());
                        guards.hold.shed.pay(credited_bytes);
                        self.take_hold(&mut guards.hold, hash);
                    }
                    *paid = paid.saturating_add(credited_bytes);
                }
                VoucherStop::Rejected => {
                    return Ok(Acquired::Stopped(ServeStop::VoucherRejected));
                }
                VoucherStop::LaneDropped => {
                    let stop = match self.stop_on_pool(send, &lane_key, hash, guards).await? {
                        Some(stop) => stop,
                        None => {
                            self.stop_on_dropped_lane(send, &lane_key, hash, guards)
                                .await?
                        }
                    };
                    return Ok(Acquired::Stopped(stop));
                }
                VoucherStop::Stalled => {
                    let preempted = guards.is_preempted();
                    tracing::debug!(
                        %hash,
                        delivered,
                        preempted,
                        "ended a stalled stream that waited for a proof"
                    );
                    if !preempted {
                        let _wait = guards.wait_on_client();
                        self.write_stalled(send).await?;
                    }
                    return Ok(Acquired::Stopped(guards.stalled()));
                }
            }
        }
    }

    /// End a stream whose proof budget is spent while its credit does not
    /// cover its next frame: reject it `AmountRegression` with the lane's
    /// watermark bundle, so a payer whose ledger trails the node's — a
    /// restarted payer re-proving a chain the lane already folded — reseeds
    /// from the lane's signed state and resumes, instead of retrying the stale
    /// chain against the budget forever.
    ///
    /// The bundle gate holds by invariant: a timed-out proof wait ends the
    /// stream as an error before the budget check, so every attempt the budget
    /// counted committed a proof — a signer-verified voucher, or a reveal
    /// placed against an anchor such a voucher set on this stream.
    async fn reject_spent_budget(
        &self,
        send: &mut SendStream,
        lane: &Arc<Mutex<LaneDeliveryState>>,
        attempts: u32,
        len: u64,
        credit: u64,
    ) -> anyhow::Result<()> {
        super::wire::record_stream_error(format_args!(
            "payer sent {attempts} proofs without covering a {len}-byte frame \
             ({credit} bytes of credit)"
        ));
        let bundle = {
            let guard = lane.lock().await;
            Self::watermark_bundle_for_reject(VoucherRejectReason::AmountRegression, &guard.state)
        };
        tracing::debug!(
            attempts,
            frame_bytes = len,
            credit_bytes = credit,
            with_watermark = bundle.is_some(),
            "payer spent its proof budget without covering a frame"
        );
        self.write_reject(send, VoucherRejectReason::AmountRegression, bundle)
            .await
    }
}
