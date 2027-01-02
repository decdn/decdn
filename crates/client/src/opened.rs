//! An open `cdn/client/v1` stream whose verified answer is in hand and whose
//! first voucher is not yet sent ([`OpenedStream`]).
//!
//! Every paid pull starts as one: the open sends the [`StreamRequest`],
//! reads the signed [`StreamResponse`] and verifies it, and the pull then
//! adopts the stream ([`OpenedStream::into_pull`]). Discovery stops after the
//! answer ([`discovery_open`]): an answer costs the node nothing before the
//! first voucher, so an open is how a fetch learns a node's quote, its proven
//! size of the blob, and its coverage. The fetch adopts the winner's stream
//! and cancels the others ([`OpenedStream::cancel`]).
//!
//! [`StreamRequest`]: decdn_protocol::client::StreamRequest
//! [`StreamResponse`]: decdn_protocol::client::StreamResponse

use std::sync::Arc;
use std::time::Duration;

use alloy::dyn_abi::Eip712Domain;
use alloy::primitives::{Address, B256};
use anyhow::Context as _;
use decdn_incentive::SignedCapability;
use decdn_protocol::client::{StreamResponse, StreamResponseExt};
use decdn_protocol::{CHUNK_BYTES, Coverage, PoolAccount};
use iroh::EndpointAddr;
use iroh::endpoint::{Connection, RecvStream, SendStream};

use crate::connection::ConnOwner;
use crate::path_rtt::{PathRtt, path_rtt};
use crate::{
    BlobTooLarge, ConnSource, Connections, PoolContext, PoolLedger, ProvenSize, PullDeadlines,
    PullTimeout, RateCeiling, StreamMeter, UpstreamPull, UpstreamPullHeader, UpstreamRefused,
    aligned_wire_len, exchange, progress, served_wire_len, stall_sample_period, verify_response,
};

/// A node's verified answer that did not verify: its signature, its echoed
/// fields, its size proof, or its coverage. A discovery open tags its
/// verification fault with this, so the caller can tell a node that answered
/// wrongly from one that did not answer.
#[derive(Debug, Clone, Copy, thiserror::Error)]
#[error("the node's answer did not verify")]
pub struct UnverifiedAnswer;

/// A stream whose answer another operator signed than the one its lane pays.
/// A lane binds the operator a node's earlier answer recovered to; a node
/// whose operator changed since answers under the new one, and its stream is
/// not adopted on the old lane.
#[derive(Debug, Clone, Copy, thiserror::Error)]
#[error("the answer is signed by operator {signed}, not by the lane's provider {lane}")]
pub struct OperatorMismatch {
    /// The provider the lane pays.
    pub lane: Address,
    /// The operator the answer's `operator_sig` recovers to.
    pub signed: Address,
}

/// One `cdn/client/v1` stream with its verified answer and no voucher sent.
///
/// The node holds the stream open until its first-voucher deadline. It reads no
/// pool before the first voucher, and takes no pin and starts no fill before a
/// proof credits the stream, so a stream the caller drops costs the node
/// nothing. Exactly one
/// of three things ends it: [`Self::into_pull`] adopts it as a paid pull,
/// [`Self::cancel`] resets it, or a drop finishes it. None of them closes a
/// shared connection.
pub struct OpenedStream {
    pub(crate) conn: Connection,
    pub(crate) owner: ConnOwner,
    pub(crate) send: SendStream,
    pub(crate) recv: RecvStream,
    pub(crate) resp: StreamResponse,
    pub(crate) resp_ext: StreamResponseExt,
    /// The blob size the answer proves; `None` for a refusal.
    pub(crate) proven_size: Option<ProvenSize>,
    /// The address the answer's `operator_sig` recovers to: the only provider
    /// a lane may pay on this stream.
    pub(crate) operator: Address,
    pub(crate) hash: [u8; 32],
    pub(crate) byte_offset: u64,
    pub(crate) byte_len: u64,
    /// The `PaymentPool` contract the request named (ADR 005 § Payment pool
    /// routing).
    pub(crate) payment_pool: PoolAccount,
    /// The pool the request named.
    pub(crate) pool_id: B256,
    /// The key the request bound: the lane signer every voucher on the
    /// stream must sign under.
    pub(crate) signer: Address,
    /// The capability the request presented: the one the node judges the
    /// stream's first voucher by.
    pub(crate) capability: Option<SignedCapability>,
    /// The connection's path RTT as the answer arrived, read by a discovery
    /// open; `None` for a pull's open, which does not read it.
    pub(crate) rtt: Option<PathRtt>,
    /// When the answer arrived.
    pub(crate) answered_at: tokio::time::Instant,
}

impl std::fmt::Debug for OpenedStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OpenedStream")
            .field("peer", &self.conn.remote_id())
            .field("hash", &blake3::Hash::from_bytes(self.hash))
            .field("ok", &self.resp.body.ok)
            .field("rate_per_mb", &self.resp.body.rate_per_mb)
            .field("proven_size", &self.proven_size)
            .finish_non_exhaustive()
    }
}

impl OpenedStream {
    /// The node that answered.
    #[must_use]
    pub fn peer(&self) -> iroh::PublicKey {
        self.conn.remote_id()
    }

    /// The node's signed answer, its signer recovered as [`Self::operator`].
    #[must_use]
    pub const fn response(&self) -> &StreamResponse {
        &self.resp
    }

    /// The operator address the answer's `operator_sig` recovers to, on the
    /// connection whose handshake authenticated [`Self::peer`]. A lane that
    /// adopts the stream pays this address (ADR 005 § Signer binding).
    #[must_use]
    pub const fn operator(&self) -> Address {
        self.operator
    }

    /// The answer's unsigned extension: the size proof, the refusal class,
    /// the coverage hint.
    #[must_use]
    pub const fn ext(&self) -> &StreamResponseExt {
        &self.resp_ext
    }

    /// Whether the node serves the span: a signed `ok`.
    #[must_use]
    pub const fn served(&self) -> bool {
        self.resp.body.ok
    }

    /// The per-MiB rate the node signed.
    #[must_use]
    pub const fn rate_per_mb(&self) -> u64 {
        self.resp.body.rate_per_mb
    }

    /// The blob size the answer proves; `None` for a refusal.
    #[must_use]
    pub const fn proven_size(&self) -> Option<ProvenSize> {
        self.proven_size
    }

    /// The discovery blocks the node says it holds or can serve. A hint:
    /// unsigned, and checked only against the signed `ok` for the span.
    #[must_use]
    pub const fn coverage(&self) -> &Coverage {
        &self.resp_ext.coverage
    }

    /// The span the request asked for: `(byte_offset, byte_len)`, a `byte_len`
    /// of `0` running to the end.
    #[must_use]
    pub const fn span(&self) -> (u64, u64) {
        (self.byte_offset, self.byte_len)
    }

    /// The connection's path RTT in milliseconds, and whether a direct path
    /// reported it; `None` when the open did not measure it.
    #[must_use]
    pub fn rtt(&self) -> Option<(f64, bool)> {
        self.rtt.map(|rtt| (rtt.ms(), rtt.direct))
    }

    /// The connection the stream runs on, kept after the stream ends so a
    /// caller can read its path RTT later ([`path_rtt_ms`]).
    pub(crate) fn connection(&self) -> Connection {
        self.conn.clone()
    }

    /// When the answer arrived. A node drops a stream that sees no voucher
    /// for a while, so an adopter reads the stream's age from here.
    #[must_use]
    pub const fn answered_at(&self) -> tokio::time::Instant {
        self.answered_at
    }

    /// Whether `ctx` can pay this stream: `ctx`'s provider is the operator
    /// that signed the answer, the request named `ctx`'s pool on `ctx`'s
    /// `PaymentPool` contract, bound `ctx`'s signer and presented `ctx`'s
    /// capability, and the node holds the stream for that lane alone.
    #[must_use]
    pub fn paid_by(&self, ctx: &PoolContext) -> bool {
        self.operator == ctx.provider
            && self.pool_id == ctx.pool_id
            && self.signer == ctx.client_signer.address()
            && self.capability == ctx.capability
            && crate::payment_pool(&ctx.voucher_domain).is_ok_and(|pool| pool == self.payment_pool)
    }

    /// Reset the stream: `send.reset(0)` and `recv.stop(0)`. The node ends it
    /// unclaimed and frees its stream slot. A one-shot connection closes with it;
    /// a shared one stays open for its other streams.
    pub fn cancel(mut self) {
        if self.owner.owns() {
            self.conn.close(0u32.into(), b"open-cancelled");
        } else {
            let _ = self.send.reset(0u32.into());
            let _ = self.recv.stop(0u32.into());
        }
    }

    /// Adopt the stream as a paid pull on `ctx`'s lane, paying through
    /// `ledger`. The answer was verified when the stream opened; this checks
    /// what the payer decides: the refusal, the rate ceiling
    /// `max_rate_per_mb`, and the cap `max_blob_size_bytes`
    /// (`0` for none) on the stream's wire. Nothing is paid before the checks
    /// pass. `deadlines` sets the pull's throughput floor.
    ///
    /// # Errors
    ///
    /// - [`UpstreamRefused`] for a signed refusal;
    /// - [`crate::RateAboveCeiling`] for a quote above `max_rate_per_mb`, in an
    ///   answer that serves or in an `Unfunded` refusal;
    /// - [`crate::ResumeOffsetPastEnd`] or a range-alignment fault for a span
    ///   past the proven size;
    /// - [`BlobTooLarge`] for a stream whose wire runs past the cap;
    /// - a plain error when `ctx` cannot pay the stream ([`Self::paid_by`]).
    pub fn into_pull(
        self,
        ctx: &PoolContext,
        ledger: Arc<PoolLedger>,
        max_blob_size_bytes: u64,
        max_rate_per_mb: u64,
        deadlines: PullDeadlines,
    ) -> anyhow::Result<(UpstreamPullHeader, UpstreamPull)> {
        self.into_pull_under(
            ctx,
            ledger,
            max_blob_size_bytes,
            &RateCeiling::new(max_rate_per_mb),
            deadlines,
        )
    }

    /// [`Self::into_pull`] under a lane's `rate_ceiling`: a quote above the
    /// ceiling in force is refused unpaid, and the first quote the ceiling
    /// admits becomes its first quote when it has none.
    ///
    /// # Errors
    ///
    /// The errors [`Self::into_pull`] lists, with [`crate::RateAboveCeiling`] for a
    /// quote above `rate_ceiling`.
    pub(crate) fn into_pull_under(
        self,
        ctx: &PoolContext,
        ledger: Arc<PoolLedger>,
        max_blob_size_bytes: u64,
        rate_ceiling: &RateCeiling,
        deadlines: PullDeadlines,
    ) -> anyhow::Result<(UpstreamPullHeader, UpstreamPull)> {
        // A lane pays only the operator that signed the answer.
        if self.operator != ctx.provider {
            return Err(anyhow::Error::new(OperatorMismatch {
                lane: ctx.provider,
                signed: self.operator,
            }));
        }
        anyhow::ensure!(
            self.paid_by(ctx),
            "the stream was opened for pool {}, signer {} and capability {:?}, not the lane's \
             pool {}, signer {} and capability {:?}",
            self.pool_id,
            self.signer,
            self.capability.as_ref().map(|c| &c.capability),
            ctx.pool_id,
            ctx.client_signer.address(),
            ctx.capability.as_ref().map(|c| &c.capability)
        );
        let Self {
            conn,
            owner,
            send,
            recv,
            resp,
            resp_ext,
            proven_size,
            hash,
            byte_offset,
            byte_len,
            ..
        } = self;
        let Some(proven) = proven_size.filter(|_| resp.body.ok) else {
            // No top-up makes the payer buy above its limit, so the price comes
            // before the node's request for funds.
            if matches!(
                resp_ext.error(),
                Some(decdn_protocol::client::StreamError::Unfunded)
            ) {
                rate_ceiling.within_limit(resp.body.rate_per_mb)?;
            }
            return Err(UpstreamRefused::open(resp, &resp_ext));
        };
        // A quote above the lane's ceiling is refused unpaid.
        rate_ceiling.admit(resp.body.rate_per_mb)?;
        // The node accepted at a rate this pull pays: its signed answer is
        // receipt evidence for the lane (#2599).
        if let Some(evidence) = ledger.evidence() {
            evidence.note_response(&resp);
        }
        let rate_per_mb = resp.body.rate_per_mb;
        // Wire-byte bound (bao-encoded size of the aligned range), not content
        // bytes: the window path forwards this stream verbatim and pays the
        // upstream in wire bytes (ADR 038 §Payment metering).
        let total_bytes = proven.get();
        let expected_wire_bytes = served_wire_len(byte_offset, byte_len, total_bytes)?;
        // Per-stream bound on received bytes (#1895), as WIRE so `next_chunk`
        // can enforce it without decoding: the wire size of the cap's worth of
        // content from this offset. The cap bounds the bytes held for one blob,
        // so one stream never carries more content than the cap, wherever in
        // the blob it starts. The caller's driver meters the bytes the store
        // holds across streams (`driver::fill_gap`). `0` = unlimited. The empty
        // blob carries no content, so a cap has nothing to bound.
        let max_received_wire = if max_blob_size_bytes == 0 || total_bytes == 0 {
            0
        } else {
            aligned_wire_len(byte_offset, max_blob_size_bytes, total_bytes)?
        };
        // The size is proven, so a stream whose wire runs past the cap can
        // never complete. Refuse it before paying anything.
        if max_received_wire > 0 && expected_wire_bytes > max_received_wire {
            return Err(anyhow::Error::new(BlobTooLarge {
                reached: expected_wire_bytes,
                ceiling: max_received_wire,
            }));
        }
        let header = UpstreamPullHeader {
            total_bytes,
            size_proof: resp_ext.size_proof().cloned(),
            rate_per_mb,
            interval_bytes: CHUNK_BYTES,
            origin_attestation: resp_ext.origin_attestation.clone(),
        };
        let window = deadlines.window;
        let (progress_counter, floor, sampler) = throughput_floor(deadlines);
        let pull = UpstreamPull {
            window,
            progress_counter,
            floor,
            sampler,
            conn,
            owner,
            send,
            recv,
            ctx: ctx.clone(),
            ledger,
            hash,
            byte_offset,
            byte_len,
            rate_per_mb,
            meter: StreamMeter::default(),
            expected_wire_bytes,
            max_received_wire,
            cumulative: 0,
            verified: 0,
            paid: 0,
            node_failed: false,
            settled: false,
            ended: false,
            returned_at: None,
            opened_at: tokio::time::Instant::now(),
            narrowed: false,
            pay_end: expected_wire_bytes,
            stop: None,
        };
        Ok((header, pull))
    }
}

/// The byte counter, throughput floor and sampling tick a pull's streaming
/// reads run under ([`PullDeadlines::window`], [`PullDeadlines::floor_bps`]).
fn throughput_floor(
    deadlines: PullDeadlines,
) -> (
    Arc<std::sync::atomic::AtomicU64>,
    progress::ThroughputFloor,
    tokio::time::Interval,
) {
    let progress_counter = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let floor = progress::ThroughputFloor::new(
        progress::FloorConfig {
            window: deadlines.window,
            floor_bps: deadlines.floor_bps,
        },
        Arc::clone(&progress_counter),
        tokio::time::Instant::now(),
    );
    let mut sampler = tokio::time::interval(stall_sample_period(deadlines.window));
    sampler.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    (progress_counter, floor, sampler)
}

/// What one open asks for: the blob, the span, the payer, and how long the
/// open may take.
#[derive(Clone, Copy)]
pub(crate) struct OpenArgs<'a> {
    pub(crate) ctx: &'a PoolContext,
    pub(crate) stream_domain: &'a Eip712Domain,
    pub(crate) hash: [u8; 32],
    pub(crate) namespace_id: [u8; 32],
    pub(crate) byte_offset: u64,
    pub(crate) byte_len: u64,
    pub(crate) timestamp_us: u64,
    /// The wall-clock bound on the connect and the exchange.
    pub(crate) open: Duration,
}

/// `conn`'s path RTT in milliseconds now ([`path_rtt`]); `None` for a
/// connection with no open path.
pub(crate) fn path_rtt_ms(conn: &Connection) -> Option<f64> {
    path_rtt(conn).map(PathRtt::ms)
}

/// Open one stream on `source` and verify its answer ([`verify_response`]).
/// A verification fault is tagged [`UnverifiedAnswer`] when `tag_unverified`
/// is set. `measure_rtt` reads the connection's path RTT as the answer
/// arrives ([`path_rtt`]), with no wait.
pub(crate) async fn open_answer(
    source: ConnSource<'_>,
    owner: ConnOwner,
    args: OpenArgs<'_>,
    tag_unverified: bool,
    measure_rtt: bool,
) -> anyhow::Result<OpenedStream> {
    let (conn, send, recv, resp, resp_ext) = exchange(source, &args).await?;
    let verified = verify_response(
        &resp,
        &resp_ext,
        args.stream_domain,
        args.hash,
        args.timestamp_us,
        args.byte_offset,
        args.byte_len,
    );
    let (proven_size, operator) = match verified {
        Ok(proven) => proven,
        Err(err) if tag_unverified && !crate::is_range_past_end(&err) => {
            return Err(err.context(UnverifiedAnswer));
        }
        Err(err) => return Err(err),
    };
    let payment_pool = crate::payment_pool(&args.ctx.voucher_domain)
        .map_err(|e| e.context(crate::LocalPullFault))?;
    let answered_at = tokio::time::Instant::now();
    let rtt = if measure_rtt { path_rtt(&conn) } else { None };
    Ok(OpenedStream {
        conn,
        owner,
        send,
        recv,
        resp,
        resp_ext,
        proven_size,
        operator,
        hash: args.hash,
        byte_offset: args.byte_offset,
        byte_len: args.byte_len,
        payment_pool,
        pool_id: args.ctx.pool_id,
        signer: args.ctx.client_signer.address(),
        capability: args.ctx.capability.clone(),
        rtt,
        answered_at,
    })
}

/// Open one stream on `target`'s connection in `conns`, dialling one when the
/// target has none. `args.open` bounds the dial, and again the exchange that
/// follows it.
///
/// The stream holds the connection while it lives. A transport fault on the
/// open (a connection reset, a closed connection, an idle timeout, an open
/// that falls under its deadline) unpins the connection from the map, so the
/// next open dials again. Any other failure (a refusal, a bad answer) leaves
/// it pinned.
///
/// A connection that was pinned before this open and is closed under it is a
/// stale pin: the target reaped it idle, or its budget ran out. The open then
/// redials once and opens again. Nothing is paid before the answer, so the
/// retry costs nothing. A connection this open dialled itself that fails is
/// the target's failure, and is not retried.
pub(crate) async fn open_shared(
    conns: &Connections,
    target: &EndpointAddr,
    args: OpenArgs<'_>,
    tag_unverified: bool,
    measure_rtt: bool,
) -> anyhow::Result<OpenedStream> {
    debug_assert_eq!(
        conns.alpn(),
        decdn_protocol::ALPN_CLIENT,
        "a stream opens on a cdn/client/v1 map"
    );
    let lease = lease_conn(conns, target, args.open).await?;
    let pinned = lease.is_pinned();
    let warm = lease.into_warm();
    let err = match open_on_warm(conns, &warm, args, tag_unverified, measure_rtt).await {
        Ok(opened) => return Ok(opened),
        Err(err) => err,
    };
    if !(pinned && warm.is_closed()) {
        return Err(err);
    }
    tracing::debug!(
        peer = %target.id,
        close = ?warm.connection().close_reason(),
        error = %err,
        "pooled connection closed under the open; redialling once"
    );
    let fresh = lease_conn(conns, target, args.open).await?.into_warm();
    open_on_warm(conns, &fresh, args, tag_unverified, measure_rtt)
        .await
        .with_context(|| format!("after a redial; the pinned connection failed: {err:#}"))
}

/// `target`'s connection in `conns`, dialled when it has none, under `open`.
async fn lease_conn(
    conns: &Connections,
    target: &EndpointAddr,
    open: Duration,
) -> anyhow::Result<crate::connection::Lease> {
    tokio::time::timeout(open, conns.get_or_dial(target))
        .await
        .map_err(|_| anyhow::Error::new(PullTimeout { after: open }))?
}

/// Open one stream on `warm`, which the stream holds and unpins from `conns`
/// on a transport fault.
async fn open_on_warm(
    conns: &Connections,
    warm: &Arc<crate::WarmConnection>,
    args: OpenArgs<'_>,
    tag_unverified: bool,
    measure_rtt: bool,
) -> anyhow::Result<OpenedStream> {
    let owner = ConnOwner::Shared {
        warm: Arc::clone(warm),
        map: conns.clone(),
    };
    let opened = open_answer(
        ConnSource::Reuse(warm.connection()),
        owner.clone(),
        args,
        tag_unverified,
        measure_rtt,
    )
    .await;
    if let Err(err) = &opened {
        owner.unpin_on_fault(err).await;
    }
    opened
}

/// Open `hash` on `target` for discovery: one stream on the target's shared
/// connection in `conns`, its answer verified, and the connection's path RTT
/// read as it arrives. No voucher is sent: the caller adopts the stream
/// ([`OpenedStream::into_pull`]) or cancels it ([`OpenedStream::cancel`]).
///
/// The request carries `ctx`'s pool, binding and capability like any open,
/// and asks for `span` (`(byte_offset, byte_len)`, a `byte_len` of `0` to the
/// end). It is the same request a pull sends. A node that misses the blob runs
/// its miss path before it answers only for a requester that is not a
/// participating operator, and fills only once a proof credits the stream.
///
/// The RTT is the estimate of the path the connection sends on as the answer
/// arrives, direct or relayed: the answer counts at once. It is the
/// transport's estimate, never the time to the answer, which includes any work
/// the node did before it answered.
///
/// `open` bounds the dial, and again the exchange. The node ends the stream
/// when no voucher follows the answer within its first-voucher deadline
/// (about 2 s), so the caller adopts or cancels it soon after the answer.
///
/// # Errors
///
/// A transport fault or a timeout ([`PullTimeout`]); a rate-limit shed
/// ([`crate::UpstreamRateLimited`]) or a timestamp refusal
/// ([`crate::UpstreamTimestampRejected`]); an answer that does not verify,
/// tagged [`UnverifiedAnswer`]; or a span past the proven size
/// ([`crate::ResumeOffsetPastEnd`]).
#[allow(clippy::too_many_arguments)]
#[tracing::instrument(
    name = "discovery_open",
    skip_all,
    fields(
        otel.kind = "client",
        peer = %target.id,
        hash = %decdn_protocol::ContentHash::from_bytes(hash),
        pool_id = %ctx.pool_id,
        byte_offset = span.0,
        byte_len = span.1,
    )
)]
pub async fn discovery_open(
    conns: &Connections,
    target: &EndpointAddr,
    ctx: &PoolContext,
    stream_domain: &Eip712Domain,
    hash: [u8; 32],
    namespace_id: [u8; 32],
    span: (u64, u64),
    open: Duration,
) -> anyhow::Result<OpenedStream> {
    let args = OpenArgs {
        ctx,
        stream_domain,
        hash,
        namespace_id,
        byte_offset: span.0,
        byte_len: span.1,
        timestamp_us: crate::targets::micros_now(),
        open,
    };
    open_shared(conns, target, args, true, true).await
}

#[cfg(test)]
pub(crate) mod fake_node;

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]
mod tests;
