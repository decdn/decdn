//! Window-paced pull-through serve path (#856, ADR 037).

use alloy::primitives::U256;
use bao_tree::ChunkRanges;

use super::admission::{Admitted, DeferredAdmission};
use super::credit::SendGuards;
use super::dispatch::range_out_of_bounds;
use super::outcome::{ServeEnd, ServeStop};
use super::serve_encoder::{encoded_ranges, serve_end};
use super::serve_leg::MissStream;

use crate::metrics::FirstByteClock;
use crate::node_origin::{PrimeLeg, PullLegTarget};

use super::{
    Arc, B256, BufferedProofReader, ClientHandler, Connection, CoverageShortfall, Hash, MissPath,
    MissRefusal, NodeOrigin, RecvStream, SendStream, ServeRejectReason, StreamRequest,
    WINDOW_PULL_FALLBACK_DEADLINE,
};

/// The held chunk ranges whose proof a serve-miss for `[offset, +len)` seeds:
/// `present` clipped to the chunk-group-aligned ranges the serve leg encodes.
///
/// The coherent encoder loads only the proof nodes whose spans meet those
/// ranges. A held range outside them needs no seed, and `outboard_pairs` reads
/// and verifies every leaf it exports, so an unclipped seed re-hashes every byte
/// the node holds of the blob at each stream start. The ranges come from the
/// same [`serve_end`] and [`encoded_ranges`] the serve leg and its encoder use,
/// so the seed and the encode cannot disagree about the span. A span with no
/// bytes (an offset at or past the end) seeds nothing.
fn held_seed_ranges(present: &ChunkRanges, offset: u64, len: u64, total_bytes: u64) -> ChunkRanges {
    let end = serve_end(offset, len, total_bytes);
    match encoded_ranges(offset, end, total_bytes) {
        Ok(ranges) => present & &ranges,
        // The encoder fails this same span with the same error before it loads
        // any proof, so a seed for it would go unread.
        Err(_) => ChunkRanges::empty(),
    }
}

/// Release every lease of a serve-miss. A last-out release cancels the pull, if
/// one still runs, and hands back the session's parked pull-thread handle for
/// this caller to join: never under the map lock, never by cancelling the token
/// directly. A release that is not the last returns at once and leaves the pull
/// filling for the remaining observers. At most one handle comes back per lease:
/// this stream's own pull, and an attached sibling's pull when this stream is
/// its last observer. Each thread is joined off the async worker, once its
/// settlement has persisted the buyer watermark (#852).
async fn release_leases(leases: Vec<decdn_cache::ObserverLease>) {
    let mut to_join = Vec::new();
    for lease in leases {
        if let Some(handle) = lease.release() {
            to_join.push(handle);
        }
    }
    for handle in to_join {
        let _ = tokio::task::spawn_blocking(move || {
            let _ = handle.join();
        })
        .await;
    }
}

impl ClientHandler {
    /// End an owning serve-miss for a hash the engine refuses once its held-range
    /// seeding is done, as any other in-flight takedown ends
    /// ([`Self::terminate_for_takedown`]).
    ///
    /// `seed_held_outboard` validates the held ranges inside the request. When they
    /// fail, the engine quarantines the hash. A takedown can also land between
    /// dispatch and this point. Either way the serve leg can never deliver the hash
    /// (`covers_locally` refuses it). Spawning the pull would pay upstream or origin
    /// egress for bytes that never go on the wire, so the owner skips it.
    async fn end_withdrawn_fill(
        send: &mut SendStream,
        recv: &mut RecvStream,
        hash: Hash,
        session: &decdn_cache::FillSession,
        leases: Vec<decdn_cache::ObserverLease>,
    ) -> ServeEnd {
        session.mark_ended(Err(decdn_cache::FillError::new(
            "the hash is refused: withdrawn or denied during the serve-miss",
        )));
        Self::terminate_for_takedown(send, recv, hash);
        release_leases(leases).await;
        ServeEnd::Stopped {
            stop: ServeStop::Takedown,
            bytes: 0,
        }
    }

    /// Refuse an owning serve-miss whose pull this node could not start, for the
    /// local fault `reason`: the stream's credit returns to its lane, and the
    /// requester reads a `StreamError` before any `ChunkData` and asks another
    /// node.
    ///
    /// # Errors
    ///
    /// As [`Self::refuse_admission`].
    #[allow(clippy::too_many_arguments)]
    async fn refuse_unspawned_fill(
        &self,
        send: &mut SendStream,
        stream: &mut MissStream,
        guards: &mut SendGuards,
        hash: Hash,
        session: &decdn_cache::FillSession,
        leases: Vec<decdn_cache::ObserverLease>,
        reason: String,
    ) -> anyhow::Result<ServeEnd> {
        tracing::error!(%hash, reason, "serve-miss: cannot start the pull; refusing the stream");
        session.mark_ended(Err(decdn_cache::FillError::new(reason)));
        stream.return_credit(guards).await;
        let wait = guards.wait_on_client();
        let end = self
            .refuse_admission(send, ServeRejectReason::InternalError)
            .await;
        drop(wait);
        release_leases(leases).await;
        end
    }

    /// Refuse an owning serve-miss that found no upstream to fill from, after it
    /// claimed the fill. A stream that attached to the claim in the meantime
    /// waits for a pull that never starts, so the session ends here and refuses
    /// it too. No upstream was paid, so the stream's credit returns to its lane.
    ///
    /// # Errors
    ///
    /// As [`Self::refuse_after_answer`].
    #[allow(clippy::too_many_arguments)]
    async fn refuse_claimed_fill(
        &self,
        send: &mut SendStream,
        req: &StreamRequest,
        stream: &mut MissStream,
        guards: &mut SendGuards,
        session: &decdn_cache::FillSession,
        leases: Vec<decdn_cache::ObserverLease>,
        refusal: MissRefusal,
    ) -> anyhow::Result<ServeEnd> {
        session.mark_ended(Err(decdn_cache::FillError::new(
            "no upstream can fill the claimed range",
        )));
        stream.return_credit(guards).await;
        let wait = guards.wait_on_client();
        let end = self.refuse_after_answer(send, req, refusal).await;
        drop(wait);
        release_leases(leases).await;
        end
    }

    /// Serve a cache miss by running the two decoupled serve-miss legs (#856, ADR
    /// 037): the pull leg fills the cache from upstream for only the missing ranges
    /// while the serve leg streams the filling cache to the paying client, pacing the
    /// upstream spend by the credit the downstream lane holds, so the node pays its
    /// upstream only for bytes the lane has paid for. The request may
    /// be whole-blob, bounded, or resumed: the serve leg clamps delivery to
    /// `[byte_offset, end)` and the pull leg fills only that span's missing chunk
    /// groups.
    ///
    /// Before the payer's first proof the node only looks upstream: discovery
    /// and unpaid opens, for the size proof the answer carries. The first proof
    /// starts admission (`adm`, [`Self::admit_on_first_proof`]), and the first
    /// proof that credits the stream takes the pin and the node-wide load-shed
    /// slot and starts the fill ([`Self::acquire_first_credit`]), so an open
    /// the payer does not pay fills nothing. This path claims the fill itself
    /// (`CacheEngine::claim_fill`) after that credit, so two concurrent
    /// same-hash misses share ONE upstream pull (the owner drives it; the second
    /// attaches as an observer). A refusal after the answer rides in a
    /// `StreamError` before any `ChunkData`. One that comes before the pull starts
    /// returns the stream's credit to its lane. Terminal: consumes `send`/`recv`.
    ///
    /// `fault_seen` carries whether the own-origin probe hit a backend fault
    /// for this request (#1129). This path
    /// is the last tier, so its MISS exits — no openable provider, the open
    /// deadline, and the coverage gate — refuse with a [`MissRefusal`],
    /// reporting `InternalError` when this node is degraded rather than merely
    /// empty.
    ///
    /// The no-openable-provider exit adds a SECOND source of that fault: the pull's
    /// own [`PullMiss`](crate::node_origin::PullMiss), which says whether the
    /// candidate walk failed on a fault in THIS node — a buyer key that cannot
    /// sign, a deadline config that cannot run, a pool store it cannot read
    /// (#1560). The two are OR'd, because they are the same claim from different
    /// tiers: this node, not the content, is why the request cannot be answered.
    ///
    /// The open-deadline exit is the one hole left. `tokio::time::timeout` DROPS the
    /// walk, so any miss it had latched dies with the cancelled future and that
    /// arm can only report `fault_seen`. A deadline expiry is not a fault on its
    /// own, and closing the hole needs a latch the caller owns rather than one
    /// living inside the future.
    ///
    /// The lane- and pool-class refusals (`UnknownLane`, `InsufficientDeposit`) keep
    /// their own reasons: they are client-attributable and would have refused
    /// regardless of origin health. `UnknownLane` collapses to `NotFound` so a
    /// prober cannot map out lanes, and `InsufficientDeposit` reaches only a
    /// proven requester as `Unfunded` ([`ServeRejectReason::wire_error`]).
    // The numbered steps are one ordered sequence: the refusals before the
    // answer, the answer, admission, then the fill. Splitting a step out would
    // hide that order.
    #[allow(
        clippy::too_many_arguments,
        clippy::too_many_lines,
        clippy::cognitive_complexity
    )]
    pub(super) async fn serve_via_window_pull_through(
        &self,
        conn: &Connection,
        mut send: SendStream,
        mut recv: RecvStream,
        req: &StreamRequest,
        hash: Hash,
        client_node_id: B256,
        mut adm: DeferredAdmission,
        origin: Arc<NodeOrigin>,
        fault_seen: bool,
        rate_per_mb: u64,
        mut first_byte: FirstByteClock,
    ) -> anyhow::Result<ServeEnd> {
        // The ADR 011 OPEN-TIME deny gates are discharged on the only path
        // that reaches here: `serve_stream` refuses a denylisted hash before the
        // availability check, and admission refuses a blacklisted funder (the
        // funder check) before the fill is claimed. Keep it that way: if this
        // function ever gains a second caller, that caller owes both checks,
        // because this is a spend-and-serve path.
        //
        // They cover the request, not the stream: a takedown landing after this
        // point is caught before each frame inside the serve leg (`serve_leg`, ADR
        // 011 § Enforcement, in-flight termination), which matters most here
        // because this path is simultaneously *acquiring* the blob upstream.

        // Held-bytes gate (ADR 005 § Error Handling and Retry Semantics). The cap bounds
        // the bytes this node holds for one blob, not the offsets it serves. This
        // path runs only for a range with a byte the node lacks, so a node that
        // already holds the cap's worth of the blob cannot land it: it refuses
        // before discovery and the upstream handshake. The gate reads only this
        // node's own store, never the upstream's size. A store
        // that cannot answer leaves the gate open; the pull's own meter on the
        // bytes it stores still binds. `0` is unlimited.
        let cap = origin.max_blob_size_bytes();
        if cap > 0
            && self
                .cache
                .present_ranges(hash)
                .await
                .inspect_err(|e| {
                    tracing::warn!(
                        %hash,
                        error = %decdn_cache::ErrorChain::new(e),
                        "held-bytes gate: the store read failed; the gate stays open"
                    );
                })
                .is_ok_and(|present| present.held_bytes() >= cap)
        {
            return self
                .respond_error(&mut send, req, ServeRejectReason::BlobTooLarge, rate_per_mb)
                .await;
        }

        // (3) Learn the blob geometry. PEEK the in-flight fill registry first: if a
        // live pull for this hash already runs, it already knows `total_bytes` from
        // its own header handshake, so this miss can coalesce onto it and SKIP the
        // expensive discovery + pool-open + header handshake (`open_pull_leg`)
        // entirely. The peek is ADVISORY — the authoritative own-vs-attach decision
        // stays in the atomic `claim_fill` below. A concurrent last observer can
        // retire the peeked session between the peek and the claim, so `claim_fill`
        // can still return `Owner`; that branch opens the pull leg LATE (step 6b) —
        // it alone needs a `target`. The namespace (ADR 005 §Namespace routing)
        // drives the origin-directory reads — the fallback inside `discover` on a
        // total DHT miss, and the supplement in `open_and_rank` when the discovered
        // holders do not span the blob — and is threaded onto the node-to-node leg so
        // a directory-discovered cold origin's own pull-through gate resolves (#1401);
        // big-endian to the on-chain `uint256` shape.
        let deadline = self.pull_through.unwrap_or(WINDOW_PULL_FALLBACK_DEADLINE);
        let namespace_id = U256::from_be_bytes(req.namespace_id);
        // The first leg a pull of `[offset, +len)` opens, so the handshake can
        // open that leg instead of a whole-blob open it drops (#2063).
        let prime_for = PrimeLeg::new;
        let mut target: Option<PullLegTarget> = None;
        let in_flight = self.cache.in_flight_total(hash);
        let total_bytes = match in_flight {
            Some(total) => total,
            None => {
                // No live fill to coalesce onto — handshake upstream to learn the
                // geometry and secure the pull target this miss will own. ONE discovery
                // shared by both legs, open-time candidate fallback preserved. The
                // claim is not made yet; with no live fill it expects to own the whole
                // request, so the handshake is cut for that pull (step 6a closes the
                // prime when the claim does not own it).
                match self
                    .open_pull_leg_bounded(
                        origin.as_ref(),
                        hash,
                        namespace_id,
                        deadline,
                        fault_seen,
                        Some(prime_for(req.byte_offset, req.byte_len)),
                        client_node_id,
                    )
                    .await
                {
                    Ok(opened) => {
                        let total = opened.total_bytes;
                        // Keep the upstream's proof, which its open verified, so
                        // this node serves it before it holds the tail (ADR 005 §
                        // Bounded byte ranges).
                        let kept = match opened.size_proof.as_ref() {
                            Some(proof) => {
                                let kept = self
                                    .cache
                                    .keep_size_proof(hash, total, proof.as_bytes())
                                    .await;
                                if !kept && !self.cache.refuses(hash) {
                                    // The open verified this proof, so the cache
                                    // refusing it is a bug, not a peer fault.
                                    tracing::error!(
                                        %hash,
                                        total,
                                        "the cache refused a size proof the upstream open verified"
                                    );
                                    debug_assert!(kept, "a verified proof is kept");
                                }
                                kept
                            }
                            None => false,
                        };
                        if !kept {
                            return self
                                .respond_miss(
                                    &mut send,
                                    req,
                                    MissRefusal::new(fault_seen, MissPath::UnprovenSize),
                                    rate_per_mb,
                                )
                                .await;
                        }
                        target = Some(opened);
                        total
                    }
                    Err(refusal) => {
                        return self
                            .respond_miss(&mut send, req, refusal, rate_per_mb)
                            .await;
                    }
                }
            }
        };

        // The response states `total_bytes`, so its proof must be at hand before
        // the fill is claimed: a coalescing request reads the proof the live
        // fill kept. With none, refuse now with a signed miss rather than let the
        // signing fail after the claim (ADR 005 § Bounded byte ranges).
        if self.cache.size_proof(hash, total_bytes).await.is_none() {
            return self
                .respond_miss(
                    &mut send,
                    req,
                    MissRefusal::new(fault_seen, MissPath::UnprovenSize),
                    rate_per_mb,
                )
                .await;
        }
        // (4) `total_bytes` is proven (the upstream's size proof, or the live fill's
        // kept proof). A request whose start has no byte of the blob refuses
        // `RangeNotSatisfiable` before the response is signed, as on every other
        // serve tier. An end past the blob is served clamped to the blob's end.
        if super::dispatch::range_out_of_bounds(req.byte_offset, req.byte_len, total_bytes) {
            return self
                .respond_error(
                    &mut send,
                    req,
                    ServeRejectReason::RangeNotSatisfiable,
                    rate_per_mb,
                )
                .await;
        }
        // The `max_blob_size_bytes` cap binds on the bytes the pull leg stores for
        // the blob (`decdn_client::drive`), which cuts each leg to the room left
        // under the cap and ends the fill once no room is left: a node serves a
        // range at any offset of a larger blob while the bytes it holds stay within
        // the cap. A request with more missing bytes than the cap leaves room for
        // commits: the serve leg delivers what the pull lands, then stops the
        // stream with a `Declined` refusal once the pull ends at the cap.

        // (5) Sign + send the response: it states `total_bytes` by its proof,
        // known from the peek or the header handshake.
        let super::wire::Served::Signed(resp, resp_ext) = self
            .sign_served(
                req,
                rate_per_mb,
                total_bytes,
                super::fill::full_coverage(total_bytes),
            )
            .await?
        else {
            return self
                .respond_error(&mut send, req, ServeRejectReason::Unattested, rate_per_mb)
                .await;
        };
        self.write_stream_response(&mut send, &resp, &resp_ext)
            .await?;
        first_byte.mark_responded();

        // (5a) Admission at the payer's first proof (`super::admission`): the
        // load-shed gate, the funding gates and the deposit gate, priced on the
        // proven total.
        adm.set_total_bytes(total_bytes);
        let mut reader = BufferedProofReader::default();
        if !adm.is_free() {
            if let Err(e) = self.await_first_proof(conn, &mut recv, &mut reader).await {
                return Err(super::wire::tag_frame_seen(e, &reader));
            }
            first_byte.mark_first_proof();
        }
        let Admitted { payer, mut guards } = match self.admit_on_first_proof(adm).await {
            Ok(admitted) => admitted,
            Err(reason) => return self.refuse_admission(&mut send, reason).await,
        };

        // (5b) Coverage gate, before the payer's proof is taken: refuse when the
        // candidates this miss already opened cannot cover the part of the request
        // this node does not hold. The lane does not move, so the payer's proof is
        // as good on its next stream as it was on this one. A live fill can cover
        // what the candidates lack, so with one the gate at (6c) judges what the
        // claim leaves to pull.
        let request = self
            .cache
            .in_flight_total(hash)
            .is_none()
            .then_some((req.byte_offset, req.byte_len));
        let max_blob_size_bytes = origin.max_blob_size_bytes();
        if let Some(shortfall) = self
            .pull_range_uncovered(
                hash,
                total_bytes,
                request,
                target.as_ref(),
                max_blob_size_bytes,
            )
            .await
        {
            let refusal = MissRefusal::new(fault_seen, MissPath::CoverageGate(shortfall));
            return self.refuse_after_answer(&mut send, req, refusal).await;
        }

        // (5c) Wait for the first credit, which takes the stream's hold and lets
        // the fill start ([`Self::acquire_first_credit`]). So an open the payer
        // does not pay claims no fill and pulls nothing, and the upstream open the
        // handshake kept ends unpaid with it. `guards` keeps the hold until this
        // function returns.
        let mut stream = MissStream::new(conn, reader, payer);
        if let Some(end) = self
            .acquire_first_credit(
                conn,
                &mut send,
                &mut recv,
                &mut stream,
                &mut guards,
                hash,
                rate_per_mb,
            )
            .await?
        {
            return Ok(end);
        }

        // (6) The two decoupled legs (ADR 037). The SERVE
        // leg runs HERE on the accept task — it MUST be `Send` (the iroh
        // `ProtocolHandler::accept` bound), and it is (its cache streams are `Send`).
        // The PULL leg's `drive` is non-`Send`, so it runs OFF this task on a dedicated
        // current-thread runtime, coordinating only through the `Send + Sync`
        // `FillSession`: the shared PAID content frontier the pull's `CreditPacer` reads,
        // the captured-outboard the serve leg's coherent encoder reads, and the pull's
        // terminal signal the serve leg races so a pull that cannot fill a gap fails the
        // serve (no hang). `Notify` wakers + atomics are runtime-agnostic.
        // Admission already priced one chunk against the pool's remaining
        // deposit before any leg spends.

        // (6a) Atomically claim the fill (ADR 038): under one registry lock,
        // decide whether this miss OWNS a fresh pull for `hash` or ATTACHES as an
        // observer to a live one. Two concurrent same-hash misses whose starts sit
        // at or behind the live fill's paid frontier therefore share ONE upstream
        // pull (no double spend, #305) while each keeps its own per-lane voucher
        // stream; a request AHEAD of that frontier owns its own pull instead
        // (#2062 — attaching would starve it behind the other client's payments),
        // at the cost of fetching the overlap not yet in the store twice
        // (`fill_not_coalesced`). `make_session` builds the shared `FillSession` only on an
        // owning branch (`Owner` or `Mixed`), with its PAID content frontier at the
        // request's ABSOLUTE content start (`req.byte_offset`), so a non-zero-offset
        // request does not show a window of phantom lead and immediately `Wait`.
        let byte_offset = req.byte_offset;
        let byte_len = req.byte_len;
        let root = bao_tree::blake3::Hash::from(*hash.as_bytes());
        let claim = self
            .cache
            .claim_fill(hash, byte_offset, byte_len, total_bytes, || {
                decdn_cache::FillSession::starting_at(root, total_bytes, byte_offset)
            });

        // Resolve the claim into a uniform shape: the session to serve from, the
        // optional local pull to drive for it (byte range), the sibling frontiers to
        // also pace, and the leases to hold for the serve's lifetime.
        // `Owner` drives a pull for the whole request; `Mixed` drives one for only the
        // remainder and attaches a sibling for the overlap; `Attach` drives none.
        let (serve_session, pull_range, also_pace, leases) = plan_serve(claim, req);
        // Only an owning claim pulls from a fresh frontier at its range's start; a
        // mixed claim's remainder paces behind the attached overlap, so its first
        // leg is not the one the handshake could predict.
        let owns = also_pace.is_empty();
        if let Some(target) = target.as_mut() {
            target.keep_prime_for(owns, pull_range);
        }

        // (6b) Owning-race repair: the advisory step-3 peek planned to ATTACH and
        // secured no `target`, but the peeked session retired before this claim, so the
        // atomic decision drives a fresh pull (`Owner`, or a `Mixed` remainder). Open the
        // pull leg now. A no-provider or deadline miss refuses in a `StreamError`
        // before any `ChunkData`, so the requester fails over.
        if pull_range.is_some() && target.is_none() {
            let prime = pull_range
                .filter(|_| owns)
                .map(|(offset, len)| prime_for(offset, len));
            match self
                .open_pull_leg_bounded(
                    origin.as_ref(),
                    hash,
                    namespace_id,
                    deadline,
                    fault_seen,
                    prime,
                    client_node_id,
                )
                .await
            {
                Ok(opened) => target = Some(opened),
                Err(refusal) => {
                    return self
                        .refuse_claimed_fill(
                            &mut send,
                            req,
                            &mut stream,
                            &mut guards,
                            &serve_session,
                            leases,
                            refusal,
                        )
                        .await;
                }
            }
        }

        // (6c) Coverage gate (#2195) over the range this claim pulls: refuse in a
        // `StreamError` the client can fail over on, instead of a truncated stream,
        // when the ranked candidates cannot cover the part of it this node does not
        // hold. It judges the candidates (6b) opened, and a held range that
        // capacity eviction took while the stream was unpaid.
        if let Some(shortfall) = self
            .pull_range_uncovered(
                hash,
                total_bytes,
                pull_range,
                target.as_ref(),
                max_blob_size_bytes,
            )
            .await
        {
            let refusal = MissRefusal::new(fault_seen, MissPath::CoverageGate(shortfall));
            return self
                .refuse_claimed_fill(
                    &mut send,
                    req,
                    &mut stream,
                    &mut guards,
                    &serve_session,
                    leases,
                    refusal,
                )
                .await;
        }

        // Seed the shared per-hash outboard with proof for the held ranges inside
        // this serve's range, which no pull admits (`seed_held_outboard`;
        // idempotent). OUTSIDE the claim lock, so awaits are safe. Every serve leg
        // seeds, so its encoder is self-sufficient regardless of owner/attach
        // ordering.
        self.seed_held_outboard(hash, &serve_session, req, total_bytes)
            .await;
        if pull_range.is_some() && self.cache.refuses(hash) {
            return Ok(Self::end_withdrawn_fill(
                &mut send,
                &mut recv,
                hash,
                &serve_session,
                leases,
            )
            .await);
        }
        // The serve leg reads the cache the pull leg fills — same engine, same hash.
        let serve_store = decdn_cache::NodeRangedStore::new(self.cache.clone(), hash, total_bytes);

        // Spawn the off-task pull leg iff this claim owns one, on its own
        // current-thread runtime. All inputs are owned + `'static`; it shares only the
        // session Arc. Its cancel token is the SERVE session's — lease-driven, not a
        // fresh local token. The handle is PARKED on the session (`set_pull_handle`) so
        // whichever observer leaves LAST joins it (the owner-join hand-off, #1664),
        // freeing an owner whose own client finishes first from parking in the join.
        if let Some((pull_offset, pull_len)) = pull_range {
            let Some(target) = target else {
                // Unreachable: step 6b secures a `target` for every owning claim (Owner
                // or Mixed remainder). Refuse the serve rather than panic
                // (anti-panic policy).
                let reason = format!(
                    "serve-miss owning claim without a pull target (namespace {namespace_id})"
                );
                return self
                    .refuse_unspawned_fill(
                        &mut send,
                        &mut stream,
                        &mut guards,
                        hash,
                        &serve_session,
                        leases,
                        reason,
                    )
                    .await;
            };
            let deps_lock = origin.deps_arc();
            let engine = self.cache.clone();
            let session = Arc::clone(&serve_session);
            let cancel = serve_session.cancel_token().clone();
            // The pull runs on its own thread and runtime, which starts with no
            // span: open its span here, under the serve stream's, and enter it
            // there so the pull's spans and events stay in this trace.
            let pull_span = tracing::info_span!("serve_miss_pull", tier = "node", %hash);
            let spawned = std::thread::Builder::new()
                .name("serve-miss-pull".to_string())
                .spawn(move || {
                    let _entered = pull_span.enter();
                    match tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                    {
                        Ok(rt) => rt.block_on(crate::node_origin::run_pull_leg(
                            deps_lock,
                            target,
                            engine,
                            hash,
                            pull_offset,
                            pull_len,
                            Arc::clone(&session),
                            cancel,
                        )),
                        Err(e) => {
                            // The pull could not start: record a terminal error and
                            // wake the serve leg so it fails a gap rather than hanging.
                            session.mark_ended(Err(decdn_cache::FillError::new(format!(
                                "serve-miss pull runtime build failed: {e}"
                            ))));
                        }
                    }
                });
            match spawned {
                Ok(handle) => serve_session.set_pull_handle(handle),
                Err(e) => {
                    let reason = format!("could not spawn serve-miss pull thread: {e}");
                    return self
                        .refuse_unspawned_fill(
                            &mut send,
                            &mut stream,
                            &mut guards,
                            hash,
                            &serve_session,
                            leases,
                            reason,
                        )
                        .await;
                }
            }
        }

        // Run the serve leg on THIS (accept) task and await it. It owns termination.
        // It mints its outboard reader from the shared per-hash outboard and reads the
        // registry-wide fill liveness for the no-hang guarantee, pacing every pull it
        // draws from (its own plus any attached sibling).
        let serve_result = self
            .serve_leg(
                conn,
                &mut send,
                &mut recv,
                serve_store,
                Arc::clone(&serve_session),
                &also_pace,
                hash,
                rate_per_mb,
                req.byte_offset,
                req.byte_len,
                total_bytes,
                stream,
                &mut guards,
                first_byte,
            )
            .await;

        // Teardown (LEASE-driven, #1610).
        release_leases(leases).await;
        serve_result
    }

    /// Serve a cache miss from the node's OWN configured fs/http/s3 origin by
    /// running the two decoupled serve-miss legs — the LOCAL twin
    /// of [`Self::serve_via_window_pull_through`] with every paid-upstream axis
    /// stripped. The local pull leg fetches + verifies + stores each missing range
    /// straight out of this node's origin ([`decdn_cache::CacheEngine::origin_range_wire`]
    /// behind a [`crate::node_origin::BackendSource`]) while the serve leg streams
    /// the filling cache to the paying client; there is no counterparty, no lane,
    /// and no payment on the ingest side, so no discovery, no `PeerSource`, no
    /// `NodeFunder`, and no upstream counterparty.
    ///
    /// `total_bytes` is the size an origin root's `.meta` header proves, read
    /// by the caller through [`decdn_cache::CacheEngine::origin_presence`] in
    /// the request's namespace. The
    /// request may be whole-blob, bounded, or resumed: the serve leg clamps delivery
    /// to `[byte_offset, end)` and the local pull leg fills only that span's missing
    /// chunk groups, so a bounded request pulls exactly its aligned span from
    /// origin. The open answers before admission: once the response is out,
    /// this waits for the payer's first proof and runs `adm`
    /// ([`Self::admit_on_first_proof`]), then waits for the stream's first
    /// credit ([`Self::acquire_first_credit`]) before it claims the fill, so an
    /// open the payer does not pay starts no origin pull. Terminal: consumes
    /// `send`/`recv`.
    ///
    /// Like the peer twin, this claims the fill itself (`CacheEngine::claim_fill`)
    /// after signing the response: it either OWNS a fresh local pull for `hash` or
    /// ATTACHES as an observer to a live same-hash fill (any source). Two concurrent
    /// own-origin misses for overlapping spans therefore drive ONE origin fetch for
    /// the overlap — the owner pulls from origin while the attaching observer streams
    /// the same filling cache to its own client — so the node eats the S3 egress
    /// once, not twice (a real dollar saving).
    ///
    /// The ADR 011 deny gates are discharged before the fill: a denylisted hash
    /// is refused before the availability check, and a blacklisted funder by
    /// the admission at the first proof, which precedes the claim. A takedown
    /// that lands mid-stream is caught before each frame inside
    /// [`Self::serve_leg`].
    ///
    /// Faults are scored LOCAL (never against a provider — there is none): the serve
    /// leg and `run_local_pull_leg` own their own scoring, so this orchestration
    /// signs nothing about providers.
    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    pub(super) async fn serve_via_backend_origin(
        &self,
        conn: &Connection,
        mut send: SendStream,
        mut recv: RecvStream,
        req: &StreamRequest,
        hash: Hash,
        adm: DeferredAdmission,
        total_bytes: u64,
        rate_per_mb: u64,
        mut first_byte: FirstByteClock,
    ) -> anyhow::Result<ServeEnd> {
        // Mark that the own-origin serve-miss tier fired for this request, before
        // any admission guard below — the tier-selection signal (#1130), not a
        // success signal; an early reject still counts as
        // this tier having been entered.
        self.metrics.local_outboard_serve();

        // (2) Bounds gate first, on the probed geometry, BEFORE the signature:
        // an offset at or past the end is `RangeNotSatisfiable` here exactly as
        // on the direct-serve path, never a signed `ok: true` that turns a bad
        // range into a stream failure. An end past the blob is NOT out of
        // bounds: it is served clamped to the blob's end. This total is the
        // node's OWN origin probe, so no counterparty steers the gate (#1895).
        if range_out_of_bounds(req.byte_offset, req.byte_len, total_bytes) {
            return self
                .respond_error(
                    &mut send,
                    req,
                    ServeRejectReason::RangeNotSatisfiable,
                    rate_per_mb,
                )
                .await;
        }

        // (3) No size gate and no held-bytes gate: own origin serves every range of
        // a blob, whatever its size. The node keeps at most its cap on bytes of the
        // blob (`cache.max_blob_size_mb`); past it, the exclusive fill claimed below
        // hands the verified bytes to the serve leg without storing them.

        // (4) Sign + send the response up front: it states `total_bytes` by
        // its proof, a size the caller already proved for the origin object.
        let super::wire::Served::Signed(resp, resp_ext) = self
            .sign_served(
                req,
                rate_per_mb,
                total_bytes,
                super::fill::full_coverage(total_bytes),
            )
            .await?
        else {
            return self
                .respond_error(&mut send, req, ServeRejectReason::Unattested, rate_per_mb)
                .await;
        };
        self.write_stream_response(&mut send, &resp, &resp_ext)
            .await?;
        first_byte.mark_responded();

        // (4a) Admission at the payer's first proof (`super::admission`). The
        // admission's deposit gate prices the request's aligned span against
        // the PROBED total, capped at one chunk: the own-origin leg fronts no
        // upstream USDC, but delivery is billed per chunk. A refusal rides in a
        // `StreamError` before any `ChunkData`.
        let mut reader = BufferedProofReader::default();
        if !adm.is_free() {
            if let Err(e) = self.await_first_proof(conn, &mut recv, &mut reader).await {
                return Err(super::wire::tag_frame_seen(e, &reader));
            }
            // The wait for the proof is the payer's: the first-byte clock leaves
            // it out.
            first_byte.mark_first_proof();
        }
        let Admitted { payer, mut guards } = match self.admit_on_first_proof(adm).await {
            Ok(admitted) => admitted,
            Err(reason) => return self.refuse_admission(&mut send, reason).await,
        };

        // (4b) Wait for the first credit, which takes the stream's hold and lets
        // the fill start ([`Self::acquire_first_credit`]). So an open the payer
        // does not pay spawns no pull leg. `guards` keeps the hold until this
        // function returns.
        let mut stream = MissStream::new(conn, reader, payer);
        if let Some(end) = self
            .acquire_first_credit(
                conn,
                &mut send,
                &mut recv,
                &mut stream,
                &mut guards,
                hash,
                rate_per_mb,
            )
            .await?
        {
            return Ok(end);
        }

        // (5) The two decoupled legs (ADR 037). Identical coordination
        // shape to the peer twin: the SERVE leg runs HERE on the accept task (it must
        // be `Send`, the iroh `ProtocolHandler::accept` bound, and it is); the LOCAL
        // pull leg's `drive` is non-`Send`, so it runs OFF this task on a dedicated
        // current-thread runtime, coordinating only through the `Send + Sync`
        // `FillSession` (the shared PAID frontier, the captured outboard, the pull's
        // terminal signal). #1610 — ingest only behind a waiting, paying client.

        // (5a) Atomically claim the fill (ADR 038): under one registry lock,
        // OWN a fresh local pull for `hash` or ATTACH as an observer to a live same-hash
        // fill (any source — a peer pull and an own-origin pull for the same hash
        // coalesce, the byte fetched once). Two concurrent own-origin misses for
        // overlapping spans therefore drive ONE origin fetch for the overlap. `make_session` builds the session only on an
        // owning branch (`Owner` or `Mixed`), with its PAID frontier at the request's
        // ABSOLUTE content start (`req.byte_offset`) so it shows no phantom lead.
        let byte_offset = req.byte_offset;
        let byte_len = req.byte_len;
        let root = bao_tree::blake3::Hash::from(*hash.as_bytes());
        // A blob larger than the node's cap on bytes held gets an exclusive fill: it
        // stores the blob up to the cap and hands every later verified leaf to this
        // serve leg alone, so own origin serves a blob of any size (ADR 005
        // § Error Handling and Retry Semantics). It attaches to no live fill, and no other
        // serve attaches to it.
        let claim = if self.cache.exceeds_held_cap(total_bytes) {
            self.cache.claim_exclusive_fill(
                hash,
                byte_offset,
                byte_len,
                total_bytes,
                decdn_cache::FillSession::starting_at(root, total_bytes, byte_offset),
            )
        } else {
            self.cache
                .claim_fill(hash, byte_offset, byte_len, total_bytes, || {
                    decdn_cache::FillSession::starting_at(root, total_bytes, byte_offset)
                })
        };

        // Resolve the claim into the uniform serve shape (twin of the peer path,
        // `plan_serve`): the session to serve from, the optional local pull range, the
        // sibling frontiers to also pace, and the leases to hold. `Owner` drives a
        // local origin pull for the whole request; `Mixed` for only the remainder,
        // attaching a sibling for the overlap; `Attach` drives none — the S3-egress
        // saving, since the origin is fetched once and the observer streams the cache
        // the owner fills.
        let (serve_session, pull_range, also_pace, leases) = plan_serve(claim, req);
        if pull_range.is_some() && also_pace.is_empty() {
            stream.fills_from_own_origin();
        }

        // Seed the shared per-hash outboard with proof for the held ranges inside
        // this serve's range, which no pull admits. OUTSIDE the claim lock;
        // idempotent, so every serve leg is self-sufficient.
        self.seed_held_outboard(hash, &serve_session, req, total_bytes)
            .await;
        if pull_range.is_some() && self.cache.refuses(hash) {
            return Ok(Self::end_withdrawn_fill(
                &mut send,
                &mut recv,
                hash,
                &serve_session,
                leases,
            )
            .await);
        }
        // The serve leg reads the cache the pull leg fills — same engine, same hash.
        let serve_store = decdn_cache::NodeRangedStore::new(self.cache.clone(), hash, total_bytes);

        // Spawn the off-task local pull leg iff this claim owns one, on its own
        // current-thread runtime. All inputs are owned + `'static`; it shares only the
        // session Arc. Its cancel token is the SERVE session's — lease-driven. The
        // `BackendSource` carries a FRESH local bookkeeping `PoolLedger` (seed ZERO)
        // that `run_local_pull_leg` reads back via `source.ledger()` and hands to
        // `drive` as the completion frontier (THE CRUX — a completion counter, never
        // payment).
        if let Some((pull_offset, pull_len)) = pull_range {
            let engine = self.cache.clone();
            let metrics = Arc::clone(&self.metrics);
            let session = Arc::clone(&serve_session);
            let cancel = serve_session.cancel_token().clone();
            // The unpaid local-origin leg: a throwaway ledger that never signs
            // and never meters, because `BackendSource` quotes rate 0.
            let ledger = Arc::new(decdn_client::PoolLedger::new(
                decdn_client::Cumulative::default(),
            ));
            // The pull reads the roots of the owning request's namespace; a
            // serve that attaches to this fill streams what it lands.
            let source = crate::node_origin::BackendSource::new(
                engine.clone(),
                *hash.as_bytes(),
                total_bytes,
                req.namespace_id,
                ledger,
            );
            // The pull runs on its own thread and runtime, which starts with no
            // span: open its span here, under the serve stream's, and enter it
            // there so the pull's spans and events stay in this trace.
            let pull_span = tracing::info_span!("serve_miss_pull", tier = "local", %hash);
            let spawned = std::thread::Builder::new()
                .name("serve-miss-local-pull".to_string())
                .spawn(move || {
                    let _entered = pull_span.enter();
                    match tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                    {
                        Ok(rt) => rt.block_on(crate::node_origin::run_local_pull_leg(
                            metrics,
                            engine,
                            source,
                            hash,
                            pull_offset,
                            pull_len,
                            total_bytes,
                            Arc::clone(&session),
                            cancel,
                        )),
                        Err(e) => {
                            // The pull could not start: record a terminal error and
                            // wake the serve leg so it fails a gap rather than hanging.
                            session.mark_ended(Err(decdn_cache::FillError::new(format!(
                                "serve-miss local pull runtime build failed: {e}"
                            ))));
                        }
                    }
                });
            match spawned {
                // Park the handle so whichever observer leaves LAST joins it (#1664).
                Ok(handle) => serve_session.set_pull_handle(handle),
                Err(e) => {
                    let reason = format!("could not spawn serve-miss local pull thread: {e}");
                    return self
                        .refuse_unspawned_fill(
                            &mut send,
                            &mut stream,
                            &mut guards,
                            hash,
                            &serve_session,
                            leases,
                            reason,
                        )
                        .await;
                }
            }
        }

        // Run the serve leg on THIS (accept) task and await it. It owns termination —
        // mid-stream takedown and client-disconnect are both handled inside it — and
        // paces every pull it draws from (its own plus any attached sibling).
        let serve_result = self
            .serve_leg(
                conn,
                &mut send,
                &mut recv,
                serve_store,
                Arc::clone(&serve_session),
                &also_pace,
                hash,
                rate_per_mb,
                req.byte_offset,
                req.byte_len,
                total_bytes,
                stream,
                &mut guards,
                first_byte,
            )
            .await;

        self.report_passthrough(hash, total_bytes, &serve_session);

        // Teardown (LEASE-driven, #1610).
        release_leases(leases).await;
        serve_result
    }

    /// Meter and log the origin pass-through of one own-origin serve: the bytes
    /// its fill handed to the serve leg past this node's cap on bytes held, or
    /// while free disk was low. The operator's view of a node that streams bytes
    /// it does not keep.
    fn report_passthrough(&self, hash: Hash, total_bytes: u64, session: &decdn_cache::FillSession) {
        let passed = session.passed_bytes();
        if passed == 0 {
            return;
        }
        self.metrics.serve_origin_passthrough_stream();
        self.metrics.serve_origin_passthrough_bytes_by(passed);
        tracing::info!(
            %hash,
            total_bytes,
            passed,
            "own-origin stream passed bytes through from the origin without storing them: \
             the node holds its cap of the blob (cache.max_blob_size_mb), or free disk is low"
        );
    }

    /// Discover + open a bounded upstream pull leg for `hash`, classifying every
    /// failure into the miss refusal the caller must respond with. Factored out
    /// so [`Self::serve_via_window_pull_through`] can open the leg from TWO points —
    /// up front on a cold miss (step 3), or late when a peeked fill retired between
    /// the advisory peek and the atomic `claim_fill` (step 6b) — without duplicating
    /// the timeout + [`crate::node_origin::PullMiss`] classification.
    ///
    /// `Ok(target)` is the bound leg (its `total_bytes` is the header-handshaked blob
    /// length). `Err(refusal)` is:
    /// - a clean miss on THIS tier, or a latched earlier-tier / local fault honored
    ///   per #1129 / #1560 (a walk that failed on our own broken buyer key is not
    ///   evidence the blob is absent) — [`MissPath::PullLegMiss`] carrying the miss,
    ///   its [`MissRefusal`] built from `fault_seen || miss.is_local_fault()`;
    /// - the open deadline elapsing (a slow/absent upstream must not pin the
    ///   stream) — the timeout metric fires and the refusal is
    ///   [`MissPath::PullLegTimeout`], built from `fault_seen`.
    ///
    /// `prime` is the pull this miss expects to own, when it can say: the handshake
    /// then opens that pull's first leg for the pull leg to adopt (#2063).
    /// `requester` is the node this serve answers, never a candidate upstream.
    #[allow(clippy::too_many_arguments)]
    async fn open_pull_leg_bounded(
        &self,
        origin: &NodeOrigin,
        hash: Hash,
        namespace_id: U256,
        deadline: std::time::Duration,
        fault_seen: bool,
        prime: Option<PrimeLeg>,
        requester: B256,
    ) -> Result<PullLegTarget, MissRefusal> {
        let open = origin.open_pull_leg(hash, namespace_id, prime, requester.0);
        match tokio::time::timeout(deadline, open).await {
            Ok(Ok(target)) => Ok(target),
            Ok(Err(leg)) => Err(MissRefusal::new(
                fault_seen || leg.miss.is_local_fault(),
                MissPath::PullLegMiss(leg),
            )),
            Err(_elapsed) => {
                self.metrics.node_pull_through_timeout();
                Err(MissRefusal::new(fault_seen, MissPath::PullLegTimeout))
            }
        }
    }

    /// The part of `pull_range` that `target`'s candidates leave uncovered,
    /// counting only the chunks this node does not already hold (#2195). `None`
    /// when this serve drives no pull or the candidates cover the whole gap.
    ///
    /// It applies the coverage rule the covered-only miss pull runs on (#2227),
    /// judged against the signed `total_bytes`, so `Some` means the pull cannot
    /// fill the range and the serve must refuse before `ok: true`. A store read
    /// fault fails open (`None`): the miss pull's own read raises and classifies
    /// it.
    async fn pull_range_uncovered(
        &self,
        hash: Hash,
        total_bytes: u64,
        pull_range: Option<(u64, u64)>,
        target: Option<&PullLegTarget>,
        max_blob_size_bytes: u64,
    ) -> Option<CoverageShortfall> {
        use decdn_bao_range::RangedStore as _;
        let (Some((pull_offset, pull_len)), Some(target)) = (pull_range, target) else {
            return None;
        };
        let store = decdn_cache::NodeRangedStore::new(self.cache.clone(), hash, total_bytes);
        // The gap the pull plans: never past the bytes the node holds for one
        // blob ([`crate::node_origin::planned_len`]), as the pull leg plans it.
        let planned = crate::node_origin::planned_len(pull_len, max_blob_size_bytes);
        let gap = match store.missing_ranges(pull_offset, planned).await {
            Ok(gap) => gap,
            Err(err) => {
                tracing::warn!(
                    %hash,
                    error = %decdn_cache::ErrorChain::new(&err),
                    "serve-miss: cannot read the missing range for the coverage gate; \
                     committing without it"
                );
                return None;
            }
        };
        let uncovered = target.uncovered(&gap);
        if uncovered.is_empty() {
            return None;
        }
        Some(CoverageShortfall {
            pull_offset,
            pull_len,
            candidates: target.candidate_count(),
            first_uncovered_chunk: uncovered.boundaries().first().map(|c| c.0),
        })
    }

    /// Seed the shared fill session's outboard with proof nodes for ranges this
    /// node ALREADY holds. The pull leg captures only ranges it ADMITS, but a
    /// range-minimized serve-miss can start with held ranges, which it reads
    /// locally (ADR 037 § Node serving: window-paced pull-through); their proof nodes are never admitted, so a coherent encoder
    /// that `load`s a held span's node would otherwise park until the pull ends and
    /// then fail "outboard node never captured". `outboard_pairs` over the held
    /// part of this serve's range ([`held_seed_ranges`]) emits exactly the proof
    /// nodes the encoder loads for those spans, and its cost is bounded by the held
    /// part of the request, not by everything the node holds of the blob.
    /// Idempotent (capture overwrites with the same pair), so EVERY serve leg — the
    /// owner AND each attached observer — seeds the held-range proof its own
    /// encoder reads, rather than an observer depending on the owner's
    /// seed-before-spawn ordering.
    ///
    /// Best-effort: a store fault skips the seed and logs it, because the encoder
    /// then fails later on a proof node it cannot load, and that error names
    /// neither the seed nor its cause.
    async fn seed_held_outboard(
        &self,
        hash: Hash,
        session: &Arc<decdn_cache::FillSession>,
        req: &StreamRequest,
        total_bytes: u64,
    ) {
        let present = match self.cache.present_ranges(hash).await {
            Ok(present) => present,
            Err(err) => {
                tracing::warn!(
                    %hash,
                    error = %err.display_chain(),
                    "serve-miss: cannot read the held ranges; the serve may park on \
                     held-span proof"
                );
                return;
            }
        };
        let held = held_seed_ranges(
            present.chunk_ranges(),
            req.byte_offset,
            req.byte_len,
            total_bytes,
        );
        if held.is_empty() {
            return;
        }
        match self.cache.outboard_pairs(hash, &held).await {
            // Seed the whole held-range proof under one wake, not one per node.
            Ok(pairs) => session.capture_many(pairs),
            Err(err) => tracing::warn!(
                %hash,
                error = %err.display_chain(),
                "serve-miss: held-range outboard seed failed; the serve may park on \
                 held-span proof"
            ),
        }
    }
}

/// The uniform serve shape [`plan_serve`] resolves a [`decdn_cache::FillClaim`] into:
/// the session to serve `R` from, the byte range of the local pull to drive for it
/// (`None` when purely attaching), the sibling fill frontiers to also pace (the
/// pull paces on the furthest paid frontier), and the observer leases to hold
/// for the serve leg's lifetime.
type ServePlan = (
    Arc<decdn_cache::FillSession>,
    Option<(u64, u64)>,
    Vec<Arc<decdn_cache::FillSession>>,
    Vec<decdn_cache::ObserverLease>,
);

/// Resolve a [`decdn_cache::FillClaim`] into the uniform [`ServePlan`] both serve-miss
/// orchestrations execute.
///
/// - [`Owner`](decdn_cache::FillClaim::Owner) → serve from the owner, drive a pull for
///   the WHOLE request (`req.byte_offset, req.byte_len`), pace nothing else, hold the
///   owner lease.
/// - [`Mixed`](decdn_cache::FillClaim::Mixed) → serve from the remainder owner, drive
///   a pull for only the contiguous remainder, pace the attached sibling too (its pull
///   produces the overlap this serve leg also bills), hold both leases.
/// - [`Attach`](decdn_cache::FillClaim::Attach) → serve from the sibling, drive NO
///   pull, pace nothing else, hold the attach lease.
fn plan_serve(claim: decdn_cache::FillClaim, req: &StreamRequest) -> ServePlan {
    match claim {
        decdn_cache::FillClaim::Owner { session, lease } => (
            session,
            Some((req.byte_offset, req.byte_len)),
            Vec::new(),
            vec![lease],
        ),
        decdn_cache::FillClaim::Mixed {
            owner,
            owner_lease,
            attach,
            attach_lease,
            remainder_offset,
            remainder_len,
        } => (
            owner,
            Some((remainder_offset, remainder_len)),
            vec![attach],
            vec![owner_lease, attach_lease],
        ),
        decdn_cache::FillClaim::Attach { session, lease } => {
            (session, None, Vec::new(), vec![lease])
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // tests
mod tests;
