//! `cdn/dht/v1` handler (ADR 022) — Kademlia content discovery.
//!
//! Request handling:
//!
//! - `FindNode` honored against the in-memory routing table.
//! - `Store` admission runs the full ADR 022 pipeline: holder ==
//!   authenticated `NodeId`, participating-set filter, origin attestation
//!   (ADR 022 § Origin Attestation), per-publisher quota (200), global LRU
//!   (100k), per-hash provider cap (50), receiver-anchored TTL (1 h).
//! - `FindValue` consults the record store + the routing table. Its
//!   `providers` leave out a record whose attestation expired or whose
//!   attesting origin lost its seat in the attested namespace;
//!   its `closer_nodes` name only participating peers (ADR 022 §Routing Table); per
//!   ADR 022 § `FIND_VALUE` Flow (Cache Miss → DHT Lookup) the requester-side
//!   lookup-integrity filters (XOR-distance,
//!   participating set, negative-cache, randomisation) stay the
//!   requester's job and live in the iterative-lookup module
//!   ([`crate::dht::lookup`]).
//! - `BatchStore` admission (ADR 022 § STORE Flow (Cache Event → DHT Publish)
//!   and § DHT Rate Limiting, #648):
//!   one batch-level `holder == authenticated NodeId` check (mismatch
//!   closes the stream with `MALFORMED_MESSAGE`), two-stage rate-limit
//!   accounting (stage 1 charged the inbound frame in `serve`; stage 2
//!   charges up to `n-1` more, partially admitting the batch under
//!   budget), then per-hash insert sharing one receiver-anchored
//!   `receive_us`. The reply is a `BatchStoreAck` with one bool per
//!   request hash, in request order. An oversize batch
//!   (> `MAX_BATCH_STORE_HASHES`) is rejected at wire decode with
//!   `MALFORMED_MESSAGE`.
//! - Response variants arriving on a server-accepted stream are
//!   rejected with `APP_ERR_UNSUPPORTED_MESSAGE`.

use std::sync::Arc;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use decdn_protocol::{
    ALPN_DHT, APP_ERR_RATE_LIMITED, FrameError, MAX_CLOSER_NODES, decode_message, dht as wire,
    encode_message, is_unknown_variant, read_frame, write_frame,
};
use iroh::PublicKey;
use iroh::endpoint::{Connection, RecvStream, SendStream, VarInt};
use iroh::protocol::{AcceptError, ProtocolHandler};

use crate::dht::chain_projection::with_lock;
use crate::dht::{
    AttestationVerifier, AttestedBy, AuthenticatedNodeId, DhtRateLimiter, DhtRejectLayer, NodeId,
    ParticipatingSet, RecordStore, RoutingTable,
};
use crate::dispatch::ConnectionLimiter;
use crate::metrics::Metrics;

/// How long a fresh connection may sit before its first stream. The
/// connection holds a dispatch work slot for this window, so a peer that dials
/// and sends nothing frees it quickly.
const FIRST_STREAM_TIMEOUT: Duration = Duration::from_secs(5);
/// How long a connection that has served a request stays open for the next
/// one. The requester pools one `cdn/dht/v1` connection per peer, so bursty
/// lookups and republish drains reuse it instead of redialling. The
/// connection waits in the dispatch idle pool, not on a work slot
/// ([`crate::dispatch::Permit::park`]). It equals the `cdn/client/v1` idle
/// reaper (`handlers::client::APP_IDLE_TIMEOUT`), so a parked DHT peer holds
/// its idle slot no longer than an idle client.
const IDLE_BETWEEN_STREAMS: Duration = Duration::from_secs(30);
const READ_TIMEOUT: Duration = Duration::from_secs(5);
const CLOSE_TIMEOUT: Duration = Duration::from_secs(3);

/// Per-connection request cap (#845, ADR 022 §DHT Rate Limiting). The
/// per-stream rate limiter throttles request *rate*, but a peer holding
/// under the rate can still open streams forever and pin its dispatch slot
/// (a work or idle slot, held from accept to close in `serve`) for the whole
/// process lifetime. Cap total served streams so the slot is recycled. Mirrors
/// the hardcoded-constant precedent in `handlers::client` (`MAX_CLIENT_STREAMS`).
const MAX_DHT_REQUESTS_PER_CONN: u32 = 256;
/// Per-connection age deadline (#845, ADR 022 §DHT Rate Limiting). Bounds
/// dispatch-slot hold time independent of the request count: a peer that
/// dribbles requests just under the cap still releases its slot once the
/// connection reaches this age. The serve loop stops accepting new streams
/// past it; the existing post-loop `conn.closed()` flush then releases.
const MAX_DHT_CONN_AGE: Duration = Duration::from_mins(5);

// Both bounds are finite and positive: a zero count cap would serve nothing,
// `u32::MAX` would reopen the unbounded-permit hole #845 closes, and a zero age
// deadline would close every connection before its first stream.
const _: () = assert!(MAX_DHT_REQUESTS_PER_CONN > 0 && MAX_DHT_REQUESTS_PER_CONN < u32::MAX);
const _: () = assert!(MAX_DHT_CONN_AGE.as_secs() > 0);

/// Whether the per-connection accept loop has reached its budget (#845): the
/// served-stream count cap or the connection-age deadline. Factored out of the
/// `serve` loop so the unit test exercises the real gate the loop checks rather
/// than a re-implementation of it.
fn accept_budget_reached(served: u32, conn_age: Duration) -> bool {
    served >= MAX_DHT_REQUESTS_PER_CONN || conn_age >= MAX_DHT_CONN_AGE
}

/// How long the accept loop waits for the next stream after serving
/// `served` of them: [`FIRST_STREAM_TIMEOUT`] for the first,
/// [`IDLE_BETWEEN_STREAMS`] for every later one.
const fn accept_timeout(served: u32) -> Duration {
    if served == 0 {
        FIRST_STREAM_TIMEOUT
    } else {
        IDLE_BETWEEN_STREAMS
    }
}

// ADR 005 application error codes (protocol-wide constants, not per-ALPN
// values).
const APP_ERR_UNSUPPORTED_MESSAGE: u32 = 0x01;
const APP_ERR_MESSAGE_TOO_LARGE: u32 = 0x02;
const APP_ERR_MALFORMED_MESSAGE: u32 = 0x03;

/// How [`DhtHandler::handle_one`] ended a stream it served.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Handled {
    /// A response frame went out and the stream finished.
    Answered,
    /// The stream was reset with no response frame (a deliberate protocol
    /// rejection).
    Refused,
}

/// Serves `cdn/dht/v1`. Owns the routing table + the per-request rate
/// limiter; `accept()` is reentrant — many concurrent streams from
/// different peers all share the same `Arc<DhtHandler>`.
///
/// Routing-table updates take a short `Mutex` — the table is touched once
/// per request to refresh the requester's recency and once again to
/// produce the `closer_nodes` snapshot. We use `std::sync::Mutex` rather
/// than `tokio::sync::Mutex` since the critical section is microseconds
/// long (no awaits) and the lock would just add scheduler overhead.
pub struct DhtHandler {
    self_id: PublicKey,
    routing: Arc<Mutex<RoutingTable>>,
    /// Receiver-side record store (ADR 022 §Content Records and TTL).
    /// `std::sync::Mutex` for the same reason as `routing`: the
    /// critical section is microseconds long (one `HashMap` mutation +
    /// two index updates) with no awaits.
    records: Arc<Mutex<RecordStore>>,
    /// Cached participating set consulted on every `Store` admission
    /// (ADR 022 §STORE Flow line 140). `Arc<dyn ParticipatingSet>` so the
    /// handler is indifferent to the source: the daemon injects the
    /// chain-backed projection of `OperatorRegistry`, tests inject an
    /// in-memory set.
    participating_set: Arc<dyn ParticipatingSet>,
    /// Checks each record's origin attestation on `Store` admission and
    /// re-checks its liveness and the signer's seat on every `FindValue`
    /// answer (ADR 022
    /// § Origin Attestation).
    verifier: AttestationVerifier,
    rate_limiter: Arc<DhtRateLimiter>,
    dispatch_limiter: Arc<ConnectionLimiter>,
    metrics: Arc<Metrics>,
}

impl std::fmt::Debug for DhtHandler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DhtHandler")
            .field("self_id", &self.self_id)
            .finish_non_exhaustive()
    }
}

impl DhtHandler {
    /// The ALPN this handler answers on: `cdn/dht/v1`, the content-discovery
    /// protocol (ADR 022).
    pub const ALPN: &'static [u8] = ALPN_DHT;

    /// Construct a handler. The routing table is empty at construction; the
    /// runtime's DHT bootstrap fills it from the on-chain participating set, and the
    /// handler additionally updates the table from every incoming
    /// request's authenticated `NodeId` once it knows the peer is
    /// rate-limit admitted.
    #[must_use]
    pub fn new(
        self_id: PublicKey,
        rate_limiter: Arc<DhtRateLimiter>,
        dispatch_limiter: Arc<ConnectionLimiter>,
        metrics: Arc<Metrics>,
        participating_set: Arc<dyn ParticipatingSet>,
        verifier: AttestationVerifier,
        records: Arc<Mutex<RecordStore>>,
    ) -> Self {
        let routing = Arc::new(Mutex::new(RoutingTable::new(NodeId::from_bytes(
            *self_id.as_bytes(),
        ))));
        Self {
            self_id,
            routing,
            records,
            participating_set,
            verifier,
            rate_limiter,
            dispatch_limiter,
            metrics,
        }
    }

    /// Construct with a pre-built routing table, for a test that seeds the
    /// table before the handler goes live.
    #[cfg(any(test, feature = "test-support"))]
    #[must_use]
    #[allow(clippy::too_many_arguments)] // wiring struct; each arg is distinct runtime state.
    pub const fn with_routing(
        self_id: PublicKey,
        routing: Arc<Mutex<RoutingTable>>,
        rate_limiter: Arc<DhtRateLimiter>,
        dispatch_limiter: Arc<ConnectionLimiter>,
        metrics: Arc<Metrics>,
        participating_set: Arc<dyn ParticipatingSet>,
        verifier: AttestationVerifier,
        records: Arc<Mutex<RecordStore>>,
    ) -> Self {
        Self {
            self_id,
            routing,
            records,
            participating_set,
            verifier,
            rate_limiter,
            dispatch_limiter,
            metrics,
        }
    }

    /// Shared handle to the routing table — exposed so the runtime's bootstrap
    /// and bucket-refresh tasks drive the same table without re-allocating the
    /// `Arc<Mutex<RoutingTable>>` from outside.
    #[must_use]
    pub fn routing_table(&self) -> Arc<Mutex<RoutingTable>> {
        Arc::clone(&self.routing)
    }

    // Linear protocol sequence: keeps the ADR 005 error-code mapping and the
    // ADR 022 admission order in one auditable function.
    #[allow(clippy::cognitive_complexity, clippy::too_many_lines)]
    async fn serve(&self, conn: Connection) -> anyhow::Result<()> {
        // Layer 1: dispatch limiter (connection-level cap). The connection
        // holds a work slot while it serves and parks in the idle pool
        // between streams.
        let mut permit = match self.dispatch_limiter.acquire(&conn) {
            Ok(p) => p,
            Err(reason) => {
                conn.close(
                    VarInt::from_u32(APP_ERR_RATE_LIMITED),
                    reason.as_str().as_bytes(),
                );
                return Ok(());
            }
        };
        let _guard = self.metrics.connection_guard();

        // Resolve the peer's NodeId once (it's the authenticated QUIC
        // identity and cannot change for the lifetime of the connection).
        // Lift the handshake-bound identity into the trust boundary. From here
        // on the only `NodeId` the handler treats as "who is actually on the
        // other end" flows through this `AuthenticatedNodeId`; wire-provided
        // ids (`holder`, `requester`) are a distinct type and cannot reach the
        // routing-table-insert path without an explicit `.node_id()`.
        let peer = AuthenticatedNodeId::from_connection(&conn);

        // ADR 022 §DHT Rate Limiting check fires before any deserialization
        // of the per-stream frame body — we do it per stream below since
        // each DHT request is one stream. The check on the *connection*
        // here would be redundant; we run it inside the per-stream loop
        // because a single connection may carry multiple requests.

        // Each DHT request is one stream, and a requester keeps one
        // connection per peer and sends every request on it. Accept streams
        // in a loop until the peer closes, the accept window elapses, or the
        // per-connection budget is spent.
        //
        // Slot hygiene (#845): the connection holds a dispatch slot (work or
        // idle) for the whole `serve` call, so an unbounded accept loop lets a
        // peer staying under the per-stream rate limit pin a slot
        // indefinitely. Bound both the total served streams
        // (`MAX_DHT_REQUESTS_PER_CONN`) and the connection age
        // (`MAX_DHT_CONN_AGE`) so the slot is always recycled; the loop is
        // sequential (`handle_one` is awaited, not spawned), so a count + age
        // cap — not a concurrency semaphore — is the right tool.
        let conn_start = std::time::Instant::now();
        let mut served: u32 = 0;
        loop {
            // Stop accepting once this connection has consumed its per-conn
            // request budget or outlived the age deadline. Checked at the top
            // so the previously-accepted stream is always served in full.
            // Unlike the peer-close / idle-timeout break below (which the peer
            // initiated), this is a resource-exhaustion close *we* initiate, so
            // — mirroring `close_stream_with_rate_limit` and the client
            // handler's permit-exhaustion close — signal the peer with
            // `APP_ERR_RATE_LIMITED` and log which bound tripped rather than
            // dropping further requests silently; the post-loop `conn.closed()`
            // flush then returns and releases the dispatch slot.
            if accept_budget_reached(served, conn_start.elapsed()) {
                tracing::debug!(
                    served,
                    age_secs = conn_start.elapsed().as_secs(),
                    "dht per-connection budget reached; closing to recycle the dispatch slot (#845)"
                );
                conn.close(
                    VarInt::from_u32(APP_ERR_RATE_LIMITED),
                    b"dht per-connection budget",
                );
                break;
            }
            // The accept window is short before the first stream and the
            // client idle window after it (`accept_timeout`), so a
            // requester's pooled connection stays warm between requests
            // while an idle one still releases its idle slot within
            // `handlers::client::APP_IDLE_TIMEOUT`. The requester keeps the
            // connection open on its side, so an elapsed window closes it
            // here: the requester's next call then meets a closed pin and
            // redials at once, rather than opening a stream nobody accepts
            // and reading until the close lands.
            let (mut send, recv) =
                match tokio::time::timeout(accept_timeout(served), conn.accept_bi()).await {
                    Ok(Ok(streams)) => streams,
                    Ok(Err(e)) => {
                        tracing::debug!(
                            served,
                            error = %e,
                            "dht connection ended by the peer or the transport"
                        );
                        break;
                    }
                    Err(_) => {
                        tracing::debug!(
                            served,
                            window_secs = accept_timeout(served).as_secs(),
                            "dht connection idle past its accept window; closing"
                        );
                        conn.close(0u32.into(), b"dht-idle");
                        break;
                    }
                };
            // A parked connection takes a work slot back for this stream (a
            // no-op on the first stream, which still holds its work slot).
            // With the work pool full it closes with the `global-full` signal
            // a fresh dial would get; the close ends the stream with it.
            if let Err(reason) = permit.wake(&self.dispatch_limiter) {
                tracing::debug!(
                    peer = %peer.node_id(),
                    reason = reason.as_str(),
                    "dht parked connection found no work slot; closing"
                );
                conn.close(
                    VarInt::from_u32(APP_ERR_RATE_LIMITED),
                    reason.as_str().as_bytes(),
                );
                break;
            }
            served = served.saturating_add(1);
            // `Some` when a response frame went out on this stream.
            let answered = if let Err(layer) = self.rate_limiter.check(&peer.node_id()) {
                // Rate-limit per request (ADR 022 §DHT Rate Limiting).
                Self::close_stream_with_rate_limit(send, recv, layer);
                None
            } else {
                // The requester authenticated its NodeId via QUIC and spent a
                // rate-limit token; `note_peer_seen` adds or refreshes it only
                // if the participating set holds it as participating (ADR 022
                // §Routing Table).
                self.note_peer_seen(peer);
                match self.handle_one(peer, &mut send, recv).await {
                    Ok(Handled::Answered) => Some(send),
                    Ok(Handled::Refused) => None,
                    Err(e) => {
                        // The per-request error already carries the ADR 005
                        // app error code via the stream reset inside
                        // `handle_one` / `read_dht_request`; here we surface
                        // the failure to operators via a debug log AND a
                        // counter bump so a node running at default
                        // `RUST_LOG=info` still reflects "DHT requests are
                        // failing" in scrapes without needing log verbosity
                        // changes. The connection keeps accepting; the peer
                        // may succeed on the next request.
                        self.metrics.dht_request_failed();
                        tracing::debug!(error = %e, "dht request handling failed");
                        None
                    }
                }
            };
            // Between streams the connection waits in the idle pool, so a
            // warm connection holds no work slot (#2541). With the idle pool
            // full it closes instead, once the peer has acknowledged the
            // answer or `CLOSE_TIMEOUT` passes (`conn.close` would drop unsent
            // stream data); the requester redials on its next call.
            if let Err(reason) = permit.park(&self.dispatch_limiter) {
                if let Some(send) = answered {
                    match tokio::time::timeout(CLOSE_TIMEOUT, send.stopped()).await {
                        Ok(Ok(_)) => {}
                        Ok(Err(e)) => tracing::debug!(
                            error = %e,
                            "dht answer acknowledgement wait failed before an idle-full close"
                        ),
                        Err(_) => tracing::debug!(
                            "dht answer not acknowledged within CLOSE_TIMEOUT; closing idle-full anyway"
                        ),
                    }
                }
                tracing::debug!(
                    peer = %peer.node_id(),
                    reason = reason.as_str(),
                    "dht idle pool full; closing the kept connection"
                );
                conn.close(0u32.into(), reason.as_str().as_bytes());
                break;
            }
        }
        // Best-effort flush of any in-flight stream-finish bytes.
        let _ = tokio::time::timeout(CLOSE_TIMEOUT, conn.closed()).await;
        Ok(())
    }

    // No `self` needed — kept as an inherent fn so the rate-limit close
    // path lives next to the only call site (the per-stream loop in
    // `serve`).
    fn close_stream_with_rate_limit(
        mut send: SendStream,
        mut recv: RecvStream,
        layer: DhtRejectLayer,
    ) {
        let code = VarInt::from_u32(APP_ERR_RATE_LIMITED);
        let _ = send.reset(code);
        let _ = recv.stop(code);
        tracing::debug!(
            layer = layer.as_str(),
            "dht request rejected by rate limiter",
        );
    }

    /// Insert or refresh the peer in the routing table if it participates.
    /// Takes an [`AuthenticatedNodeId`] — only the QUIC-bound identity may seed the
    /// table, never a wire-provided `requester`/`holder` (the
    /// routing-table-poisoning guard, ADR 022 § Routing Table). Silently
    /// ignores the node's own id (the table itself enforces that, but
    /// skipping the lock-acquire is cheap).
    fn note_peer_seen(&self, peer: AuthenticatedNodeId) {
        if peer.node_id() == NodeId::from_bytes(*self.self_id.as_bytes()) {
            return;
        }
        // Poison-tolerant like every other acquisition of this table
        // (`with_lock` clears the poison as it recovers, so the warn is one
        // line per panic, not one per admitted request). A silent skip here
        // would drop every learned peer for the process lifetime after a
        // single panic elsewhere.
        // Only a participating peer enters the table (ADR 022 §Routing
        // Table): a NodeId costs nothing, so admitting every inbound peer would
        // let a stream of fresh ids displace the participating entries.
        with_lock(&self.routing, "dht routing table", |table| {
            table.insert_active(
                peer.node_id(),
                self.participating_set.as_ref(),
                Instant::now(),
            );
        });
    }

    /// Read one framed `DhtMessage`, dispatch on variant, write the
    /// response frame back. Each stream carries exactly one
    /// request/response pair. The authenticated `peer_node_id` is
    /// threaded in so `Store` / `BatchStore` admission can compare the
    /// wire-level `holder` against the QUIC-bound identity, and the
    /// `BatchStore` stage-2 rate-limit accounting keys on it. Returns whether
    /// a response frame went out.
    async fn handle_one(
        &self,
        peer: AuthenticatedNodeId,
        send: &mut SendStream,
        mut recv: RecvStream,
    ) -> anyhow::Result<Handled> {
        let req = match read_dht_request(send, &mut recv).await {
            Ok(req) => req,
            Err(DhtReadError { err, app_code }) => {
                let _ = send.reset(VarInt::from_u32(app_code));
                let _ = recv.stop(VarInt::from_u32(app_code));
                return Err(err);
            }
        };

        // Most variants produce a response frame. `BatchStore` may
        // instead reject the whole batch with a stream-close-without-ack
        // (holder mismatch → `MALFORMED_MESSAGE`, ADR 022 § STORE Flow (Cache
        // Event → DHT Publish)) — `dispatch` signals that with `Err(code)`.
        // That is a *deliberate* protocol rejection already counted by its
        // specific counter (`dht_store_rejected_holder_mismatch`), so we
        // close the stream and return `Ok(Refused)`: returning `Err` would make
        // `serve` bump `dht_requests_failed`, which is reserved for
        // post-admission internal failures (decode/write/timeout), not
        // intentional rejections.
        let resp = match self.dispatch(peer, req) {
            Ok(resp) => resp,
            Err(app_code) => {
                let _ = send.reset(VarInt::from_u32(app_code));
                let _ = recv.stop(VarInt::from_u32(app_code));
                tracing::debug!(app_code, "dht request rejected (stream-close-without-ack)");
                return Ok(Handled::Refused);
            }
        };
        // `FindValueResponse` carries an extension (ADR 005 § Wire framing), so it
        // is encoded as two values; every other variant is a single postcard value.
        let payload = match &resp {
            wire::DhtMessage::FindValueResponse(r) => {
                wire::encode_find_value_response(r, Some(&wire::FindValueResponseExt::default()))
                    .map_err(|e| anyhow::anyhow!("dht response encode failed: {e}"))?
            }
            other => encode_message(other)
                .map_err(|e| anyhow::anyhow!("dht response encode failed: {e}"))?,
        };
        write_frame(send, &payload)
            .await
            .map_err(|e| anyhow::anyhow!("dht response write failed: {e}"))?;
        send.finish()
            .map_err(|e| anyhow::anyhow!("dht stream finish failed: {e}"))?;
        Ok(Handled::Answered)
    }

    /// Convert a decoded request into a response. The argument's enum
    /// shape encodes the precondition that this is one of the request
    /// variants the handler implements — `read_dht_request` filters out
    /// responses-on-server-stream before producing a
    /// [`DhtServerRequest`], so this match is exhaustive over the request
    /// set without needing a panic or echo fallback.
    ///
    /// Returns `Err(app_code)` when the variant must be answered with a
    /// stream-close-without-ack rather than a response frame — the only
    /// such case today is a `BatchStore` whose batch-level `holder` does
    /// not match the authenticated `NodeId` (ADR 022 § STORE Flow (Cache Event
    /// → DHT Publish): reject the whole batch with `MALFORMED_MESSAGE`).
    //
    // `msg` is moved-in so the `BatchStore` arm can take ownership of
    // `BatchStoreRequest::hashes` without re-allocating. The `Copy`
    // request variants are a no-op at the ABI level under the by-value
    // signature.
    #[allow(clippy::needless_pass_by_value)]
    fn dispatch(
        &self,
        peer: AuthenticatedNodeId,
        msg: DhtServerRequest,
    ) -> Result<wire::DhtMessage, u32> {
        Ok(match msg {
            DhtServerRequest::FindNode(req) => {
                wire::DhtMessage::FindNodeResponse(self.handle_find_node(req))
            }
            DhtServerRequest::FindValue(req) => {
                wire::DhtMessage::FindValueResponse(self.handle_find_value(req))
            }
            DhtServerRequest::Store(req) => {
                wire::DhtMessage::StoreAck(self.handle_store(peer, req))
            }
            DhtServerRequest::BatchStore(req) => {
                wire::DhtMessage::BatchStoreAck(self.handle_batch_store(peer, req)?)
            }
        })
    }

    /// `BatchStore` admission (ADR 022 § STORE Flow (Cache Event → DHT Publish)
    /// and § DHT Rate Limiting, #648). A single batch-level decision followed by
    /// per-hash admission identical to `n` separate `Store`s:
    ///
    /// 1. **Holder check (once).** `holder == authenticated NodeId`. On
    ///    mismatch the whole batch is rejected with `MALFORMED_MESSAGE`
    ///    (`Err(0x03)`) — a stream-close-without-ack — because a batch
    ///    claiming an identity the connection can't prove is malformed
    ///    (this is stricter than the per-hash `Store` path, which acks
    ///    `accepted: false`; see ADR 022 § STORE Flow (Cache Event → DHT
    ///    Publish)).
    /// 2. **Stage-2 rate limit.** Stage 1 already charged the inbound
    ///    frame in [`Self::serve`]; here we charge up to `n - 1` more
    ///    tokens via [`DhtRateLimiter::admit_batch_extra`]. The first
    ///    `k = 1 + granted` hashes proceed; the `n - k` tail is acked
    ///    `false` without per-hash processing.
    /// 3. **Per-hash admission.** For each of the first `k` hashes: the
    ///    participating-set filter (batch-level holder, so the result is the
    ///    same for all hashes) then a receiver-anchored
    ///    [`RecordStore::insert_at`] sharing one `receive_us` for the
    ///    whole batch (ADR 022 §Content Records and TTL — a batch must
    ///    not have internally inconsistent TTLs).
    //
    // Linear admission sequence; same cognitive-complexity rationale as
    // `handle_store`.
    #[allow(clippy::cognitive_complexity)]
    fn handle_batch_store(
        &self,
        peer: AuthenticatedNodeId,
        req: wire::BatchStoreRequest,
    ) -> Result<wire::BatchStoreAck, u32> {
        // Step 1: batch-level holder check. AC 19's size cap (≤ 256) is
        // already enforced at wire decode (`deserialize_batch_hashes` →
        // `MALFORMED_MESSAGE`), so by the time we're here `hashes.len()`
        // is in range. `peer.node_id()` is the explicit assertion that we are
        // comparing the wire `holder` against the authenticated identity.
        if req.holder != peer.node_id() {
            self.metrics.dht_store_rejected_holder_mismatch();
            tracing::debug!(
                holder = ?req.holder,
                peer = %peer.node_id(),
                "dht BatchStore rejected: holder != authenticated NodeId"
            );
            return Err(APP_ERR_MALFORMED_MESSAGE);
        }
        self.metrics.dht_batch_store_received();

        let n = req.entries.len();
        // Step 2: stage-2 token accounting. `k` hashes get per-hash
        // processing; the rest are deferred (`false`) by the rate limit.
        let extra = n.saturating_sub(1);
        let granted = self.rate_limiter.admit_batch_extra(&peer.node_id(), extra);
        let k = granted.saturating_add(1).min(n);
        let deferred = n.saturating_sub(k);
        if deferred > 0 {
            self.metrics.dht_batch_store_hashes_deferred_rate_limit(
                u64::try_from(deferred).unwrap_or(u64::MAX),
            );
        }

        // Step 3: per-hash admission. The participating-set filter keys on
        // the batch-level holder, so its verdict is identical for every
        // hash — evaluate once. `receive_us` is anchored to a single
        // arrival timestamp for the whole batch.
        let active = self.participating_set.is_active(&req.holder);
        if !active {
            // Mirrors `handle_store` step 2's counter, once per rejected
            // hash so the per-hash dashboards see the same volume a
            // non-participating publisher's `n` separate `Store`s would produce.
            for _ in 0..k {
                self.metrics.dht_store_rejected_non_participating();
            }
            tracing::debug!(
                holder = ?req.holder,
                "dht BatchStore: holder not in participating set; all admitted hashes rejected"
            );
        }
        let now_us = now_us();
        let mut entries = req.entries;
        entries.truncate(k);
        // Origin attestations, outside the record-store lock: a re-publish
        // reuses the stored signer, and only a new attestation pays a
        // signature recovery, so a full batch never holds the lock through
        // `k` recoveries.
        let attested: Vec<Option<AttestedBy>> = if active {
            let known = self.known_signers(req.holder, &entries);
            entries
                .iter()
                .zip(known)
                .map(|((hash, _, attestation), known)| self.attested_by(*hash, attestation, known))
                .collect()
        } else {
            Vec::new()
        };
        // Lock the record store once for the whole batch: the loop has no
        // `.await`, so per-hash locking would just add 192× lock/unlock
        // churn and, on a poisoned mutex, log the error once per hash.
        // Only the active path inserts, so don't acquire the lock at all
        // when the participation filter already rejected the batch. A poisoned
        // mutex → `None` → every admitted hash is acked `false`.
        let mut store_guard = if active && k > 0 {
            if let Ok(guard) = self.records.lock() {
                Some(guard)
            } else {
                tracing::error!(
                    "dht BatchStore: record-store mutex poisoned; rejecting all hashes"
                );
                None
            }
        } else {
            None
        };
        let mut results = Vec::with_capacity(n);
        for ((hash, coverage, _), attested) in entries
            .into_iter()
            .zip(attested.into_iter().chain(std::iter::repeat(None)))
        {
            let accepted = match (store_guard.as_mut(), attested) {
                (Some(store), Some(attested)) => {
                    let outcome =
                        store.insert_at(req.holder, hash, coverage, attested, now_us, |a, s| {
                            self.verifier.still_valid(a, s, now_us)
                        });
                    if outcome.accepted() {
                        self.metrics.dht_store_accepted();
                        true
                    } else {
                        self.metrics.dht_store_rejected_quota();
                        false
                    }
                }
                (Some(_), None) => {
                    self.metrics.dht_store_rejected_unattested();
                    false
                }
                // Either the participation filter rejected the batch (`!active`)
                // or the record-store mutex is poisoned — both ack `false`.
                (None, _) => false,
            };
            results.push(accepted);
        }
        // Tail beyond the rate-limit budget: deferred, no processing.
        results.resize(n, false);
        Ok(wire::BatchStoreAck { results })
    }

    /// The signer each stored record of `holder` carries for an entry whose
    /// attestation it already holds, in entry order; `None` where the entry's
    /// attestation is new to this store.
    fn known_signers(
        &self,
        holder: NodeId,
        entries: &[(
            decdn_protocol::ContentHash,
            decdn_protocol::Coverage,
            wire::OriginAttestation,
        )],
    ) -> Vec<Option<alloy::primitives::Address>> {
        let Ok(store) = self.records.lock() else {
            return vec![None; entries.len()];
        };
        entries
            .iter()
            .map(|(hash, _, attestation)| store.stored_signer(&holder, hash, attestation))
            .collect()
    }

    /// Admit `attestation` for `hash` when it is valid now: live, and signed
    /// by an origin seated in its namespace. `known` is the signer a stored
    /// record already recovered for the same attestation bytes; without it
    /// the signature is recovered here.
    fn attested_by(
        &self,
        hash: decdn_protocol::ContentHash,
        attestation: &wire::OriginAttestation,
        known: Option<alloy::primitives::Address>,
    ) -> Option<AttestedBy> {
        let now_us = now_us();
        if !attestation.ttl_in_bounds() || !attestation.is_live_at(now_us) {
            return None;
        }
        let signer = known.or_else(|| self.verifier.recover(*hash.as_bytes(), attestation))?;
        self.verifier
            .still_valid(attestation, &signer, now_us)
            .then(|| AttestedBy {
                attestation: attestation.clone(),
                signer,
            })
    }

    /// `Store` admission (ADR 022 §STORE Flow):
    /// 1. `holder == authenticated NodeId` (caller invariant; rejects with
    ///    `accepted: false` on mismatch, never inserts).
    /// 2. `ParticipatingSet::is_active(holder)` (caller's cached set).
    /// 3. The origin attestation is live and recovers to an origin seated in
    ///    its namespace (ADR 022 § Origin Attestation); a re-publish of the
    ///    same attestation reuses the stored signer.
    /// 4. Record-store insert under per-publisher quota + global LRU +
    ///    per-hash provider cap. The store returns whether the record
    ///    was newly inserted, refreshed, or hard-rejected at the
    ///    publisher cap — all of which map to `accepted` (refresh +
    ///    new) or `not accepted` (cap) on the wire.
    // Linear admission sequence (auth check → participation filter → insert →
    // counter bump per outcome). Splitting would scatter the ADR 022
    // §STORE Flow rule order across helpers.
    #[allow(clippy::cognitive_complexity)]
    fn handle_store(&self, peer: AuthenticatedNodeId, req: wire::StoreRequest) -> wire::StoreAck {
        // Step 1: holder must equal the QUIC-bound peer NodeId.
        // ADR 022 §STORE Flow line 140: "The receiving node MUST reject
        // any record whose `holder` does not equal the authenticated
        // NodeId of the inbound QUIC connection." Bump a dedicated
        // counter so the lying-`holder` attack rate is visible on the
        // scrape without `RUST_LOG=debug`. `peer.node_id()` is the explicit
        // assertion that the comparison is against the authenticated identity.
        if req.holder != peer.node_id() {
            self.metrics.dht_store_rejected_holder_mismatch();
            tracing::debug!(
                holder = ?req.holder,
                peer = %peer.node_id(),
                "dht Store rejected: holder != authenticated NodeId"
            );
            return wire::StoreAck {
                hash: req.hash,
                accepted: false,
            };
        }

        // Step 2: participating-set filter. A sustained non-zero rate on
        // this counter without matching `dht_store_accepted` growth
        // signals a Sybil-attempt — an attacker rotating fresh NodeIds
        // to spam records.
        if !self.participating_set.is_active(&req.holder) {
            self.metrics.dht_store_rejected_non_participating();
            tracing::debug!(
                holder = ?req.holder,
                "dht Store rejected: holder not in participating set"
            );
            return wire::StoreAck {
                hash: req.hash,
                accepted: false,
            };
        }

        // Step 3: origin attestation (ADR 022 § Origin Attestation). The
        // record must carry a live attestation from an origin that holds a
        // seat in the attested namespace now.
        let known = self
            .known_signers(
                req.holder,
                &[(req.hash, req.coverage.clone(), req.attestation.clone())],
            )
            .pop()
            .flatten();
        let Some(attested) = self.attested_by(req.hash, &req.attestation, known) else {
            self.metrics.dht_store_rejected_unattested();
            tracing::debug!(
                holder = ?req.holder,
                hash = %req.hash,
                "dht Store rejected: origin attestation is not valid"
            );
            return wire::StoreAck {
                hash: req.hash,
                accepted: false,
            };
        };

        // Step 4: receiver-anchored insert with all the cap rules.
        let now_us = now_us();
        let outcome = if let Ok(mut store) = self.records.lock() {
            Some(store.insert_at(
                req.holder,
                req.hash,
                req.coverage,
                attested,
                now_us,
                |a, s| self.verifier.still_valid(a, s, now_us),
            ))
        } else {
            // Poisoned record-store mutex: respond `accepted: false`
            // so the publisher backs off rather than retrying into a
            // node whose admission path is broken.
            tracing::error!("dht Store: record-store mutex poisoned; rejecting publish");
            None
        };
        let accepted = match outcome {
            Some(o) if o.accepted() => {
                self.metrics.dht_store_accepted();
                true
            }
            Some(crate::dht::InsertOutcome::RejectedQuotaExceeded) => {
                self.metrics.dht_store_rejected_quota();
                false
            }
            // None = poisoned mutex; already logged above. No counter
            // for this path — it should fire 0 times in a healthy node
            // and the error log is the operator-actionable signal.
            _ => false,
        };
        wire::StoreAck {
            hash: req.hash,
            accepted,
        }
    }

    /// `FindValue` flow (ADR 022 §FIND\_VALUE Flow, responder side):
    /// the responder returns its known holders for `hash` plus the
    /// K-closest participating peers from the routing table. Per the
    /// lookup-integrity rules in the same section, requester-side filtering (XOR-distance check, active-
    /// participation filter, negative-cache consultation, randomisation)
    /// stays the requester's job: this node filters only its own
    /// `closer_nodes` against its participating set, and does not filter `providers`.
    fn handle_find_value(&self, req: wire::FindValueRequest) -> wire::FindValueResponse {
        let now_us = now_us();
        let providers = if let Ok(mut store) = self.records.lock() {
            store.providers_at(&req.hash, now_us, |attestation, signer| {
                self.verifier.still_valid(attestation, signer, now_us)
            })
        } else {
            tracing::error!("dht FindValue: record-store mutex poisoned; returning empty");
            Vec::new()
        };
        wire::FindValueResponse {
            hash: req.hash,
            providers,
            // A content hash and a NodeId share the 256-bit XOR keyspace
            // (ADR 022 §Routing Table), so the hash is the keyspace point we
            // measure routing-table peers against.
            closer_nodes: self.closest_to(req.hash.as_bytes()),
        }
    }

    fn handle_find_node(&self, req: wire::FindNodeRequest) -> wire::FindNodeResponse {
        // NB: do NOT insert `req.requester` here. It is an attacker-
        // controlled field on the wire — letting it through would allow
        // an authenticated peer to inject arbitrary (potentially
        // unreachable) NodeIds into the routing table without owning the
        // matching keys (routing-table poisoning). The authenticated peer
        // NodeId from the QUIC handshake is already refreshed once per
        // admitted request in `serve()`, which is the only honest signal
        // we have about who is on the other end.
        let closer_nodes = self.closest_to(req.target.as_bytes());
        wire::FindNodeResponse {
            target: req.target,
            closer_nodes,
        }
    }

    /// The up-to-`MAX_CLOSER_NODES` participating routing-table peers closest to
    /// `target` in XOR keyspace, ready to drop into a wire `closer_nodes` field. `target`
    /// is a raw keyspace point so both a `NodeId` (`FindNode`) and a
    /// `ContentHash` (`FindValue`) fit.
    fn closest_to(&self, target: &[u8; 32]) -> wire::CloserNodes {
        // Poison-tolerant: an empty answer from a poisoned guard would be an
        // assertion about the table's contents this code cannot make, served
        // to every inbound `FindNode`/`FindValue` for the process lifetime
        // while the republisher (which recovers) keeps working — a node that
        // looks healthy and answers every lookup with nothing.
        with_lock(&self.routing, "dht routing table", |table| {
            // `closest_active` already caps at `K_BUCKET_SIZE == MAX_CLOSER_NODES`,
            // so the `CloserNodes` invariant always holds; `unwrap_or_default` is
            // a belt-and-braces fallback that can't actually fire. It skips an
            // entry that lapsed or left after it entered the table.
            wire::CloserNodes::try_new(table.closest_active(
                target,
                MAX_CLOSER_NODES,
                self.participating_set.as_ref(),
            ))
            .unwrap_or_default()
        })
    }
}

impl ProtocolHandler for DhtHandler {
    async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
        self.serve(connection)
            .await
            .map_err(|e| AcceptError::from_boxed(e.into()))
    }
}

const fn frame_err_code(e: &FrameError) -> u32 {
    match e {
        FrameError::TooLarge { .. } => APP_ERR_MESSAGE_TOO_LARGE,
        FrameError::Io(_) | FrameError::Varint | FrameError::Decode(_) => APP_ERR_MALFORMED_MESSAGE,
    }
}

struct DhtReadError {
    err: anyhow::Error,
    app_code: u32,
}

/// Request variants the DHT handler accepts on a server stream.
///
/// The enum is the narrowed shape produced by [`read_dht_request`] — it
/// excludes the response variants (responses belong on the client side of
/// the stream). Carrying the narrowing in a type, rather than a runtime
/// match-all fallback inside `dispatch`, keeps the dispatcher exhaustive
/// over the request set and prevents an accidentally-silent "I echoed a
/// bogus `FindNodeResponse`" failure mode if the wire enum grows new
/// response variants.
enum DhtServerRequest {
    FindNode(wire::FindNodeRequest),
    FindValue(wire::FindValueRequest),
    Store(wire::StoreRequest),
    BatchStore(wire::BatchStoreRequest),
}

async fn read_dht_request(
    send: &mut SendStream,
    recv: &mut RecvStream,
) -> Result<DhtServerRequest, DhtReadError> {
    let reset = |send: &mut SendStream, recv: &mut RecvStream, code: u32| {
        let v = VarInt::from_u32(code);
        let _ = send.reset(v);
        let _ = recv.stop(v);
    };

    // The largest request is a full `BatchStore`; the ceiling refuses a larger
    // frame before it is buffered (ADR 005 § Frame ceilings).
    let frame = match tokio::time::timeout(
        READ_TIMEOUT,
        read_frame(recv, decdn_protocol::MAX_DHT_FRAME),
    )
    .await
    {
        Err(_) => {
            reset(send, recv, 0);
            return Err(DhtReadError {
                err: anyhow::anyhow!("dht request read timed out after {READ_TIMEOUT:?}"),
                app_code: 0,
            });
        }
        Ok(Err(e)) => {
            let app_code = frame_err_code(&e);
            reset(send, recv, app_code);
            return Err(DhtReadError {
                err: anyhow::anyhow!("dht frame read failed: {e}"),
                app_code,
            });
        }
        Ok(Ok(frame)) => frame,
    };

    match decode_message::<wire::DhtMessage>(&frame) {
        Err(e) => {
            // ADR 005: an unknown enum discriminant closes with
            // UNSUPPORTED_MESSAGE (0x01), not MALFORMED_MESSAGE (0x03). A
            // genuine parse fault (in-range discriminant, bad payload — e.g.
            // an over-cap `BatchStore` rejected by `deserialize_batch_hashes`)
            // stays MALFORMED.
            let app_code = if is_unknown_variant::<wire::DhtMessage>(&frame) {
                APP_ERR_UNSUPPORTED_MESSAGE
            } else {
                APP_ERR_MALFORMED_MESSAGE
            };
            reset(send, recv, app_code);
            Err(DhtReadError {
                err: anyhow::anyhow!("dht decode failed: {e}"),
                app_code,
            })
        }
        Ok((msg, tail)) => {
            // A `Store` carries an extension; parsing it here is what makes the
            // seam real rather than a reserved name. Every other request leaves an
            // empty remainder, which reads back as the default.
            if matches!(msg, wire::DhtMessage::Store(_))
                && let Err(e) = wire::parse_store_request_ext(tail)
            {
                reset(send, recv, APP_ERR_MALFORMED_MESSAGE);
                return Err(DhtReadError {
                    err: anyhow::anyhow!("dht store extension decode failed: {e}"),
                    app_code: APP_ERR_MALFORMED_MESSAGE,
                });
            }
            // Narrow the full wire enum down to the handler-supported
            // request set. Response variants on a server-accepted stream
            // close with `APP_ERR_UNSUPPORTED_MESSAGE`: the handler is a
            // request-only endpoint; responses belong on the client side.
            // `BatchStore` is a request the handler now implements (#648)
            // — it routes through `handle_batch_store`. Note an oversize
            // `BatchStore` (> `MAX_BATCH_STORE_HASHES`) never reaches this
            // match: `deserialize_batch_hashes` rejects it at the
            // `decode_message` step above, which maps to
            // `APP_ERR_MALFORMED_MESSAGE` (AC 19).
            match msg {
                wire::DhtMessage::FindNode(req) => Ok(DhtServerRequest::FindNode(req)),
                wire::DhtMessage::FindValue(req) => Ok(DhtServerRequest::FindValue(req)),
                wire::DhtMessage::Store(req) => Ok(DhtServerRequest::Store(req)),
                wire::DhtMessage::BatchStore(req) => Ok(DhtServerRequest::BatchStore(req)),
                wire::DhtMessage::FindNodeResponse(_)
                | wire::DhtMessage::FindValueResponse(_)
                | wire::DhtMessage::StoreAck(_)
                | wire::DhtMessage::BatchStoreAck(_) => {
                    reset(send, recv, APP_ERR_UNSUPPORTED_MESSAGE);
                    Err(DhtReadError {
                        err: anyhow::anyhow!("peer sent dht response on server stream"),
                        app_code: APP_ERR_UNSUPPORTED_MESSAGE,
                    })
                }
            }
        }
    }
}

/// Receiver-side wall-clock at microsecond resolution (ADR 022 §Content
/// Records and TTL: `expiry_us = receive_us + record_ttl_us` is anchored
/// on the receiver's wall-clock). `SystemTime::UNIX_EPOCH.elapsed()` is
/// used rather than `Instant::now()` because the value is stored in
/// records that survive process restarts (in a future persistence
/// extension) and a monotonic clock would not be comparable across
/// reboots.
///
/// On a wall-clock before-epoch (unset hardware clock) this returns 0;
/// the `RecordStore` then folds in its monotonic counter so subsequent
/// inserts still produce strictly-increasing keys.
fn now_us() -> u64 {
    // A wall-clock before UNIX_EPOCH means the operator's hardware
    // clock is mis-set — every record inserted while this is true
    // collapses to `receive_us = 0` and they all expire on the same
    // tick when the clock recovers. Surface it as an operator-visible
    // error (not a debug-level swallow) so the failure mode is
    // diagnosable from logs. The 0 fallback keeps the store
    // functional in the degraded state — `next_sequence` still
    // disambiguates LRU keys so admission never panics.
    match std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH) {
        Ok(d) => u64::try_from(d.as_micros()).unwrap_or(u64::MAX),
        Err(err) => {
            tracing::error!(
                error = %err,
                "wall-clock before UNIX_EPOCH; falling back to receive_us=0 — \
                 DHT records will expire en masse when the clock recovers. Set the host clock."
            );
            0
        }
    }
}

#[cfg(test)]
mod tests;
