//! The sourcing and funding seams of a fetch (#1608): [`BlobSource`], a dumb
//! producer of raw interleaved bao bytes for a contiguous range, and
//! [`Funder`], the injected funding recovery seam.
//!
//! # Why "dumb"
//!
//! A [`BlobSource`] never decodes and never verifies. It opens a pull over the
//! raw bao encoding of one [`decdn_bao_range::AlignedRange`] and yields the wire
//! bytes on demand; the STORE's ingest decoder (rooted at the blob hash `H`)
//! verifies each chunk group exactly once, as the bytes arrive. This keeps a
//! source — `PeerSource` (paid `cdn/client/v1`) or a
//! future `BackendSource` (origin re-encode) — free of bao logic, and matches the
//! "admit verifies once" contract of [`decdn_bao_range::RangedStore`].
//!
//! The reader a source yields is a [`BaoRangeReader`]: an
//! [`iroh_io::AsyncStreamReader`] that also preserves the pull's typed faults via
//! [`crate::sink::StashedFault`], so a stalled or refusing peer is surfaced to the
//! reputation layer rather than collapsed into an anonymous decode error.
//!
//! # The `Funder` seam
//!
//! The funding recovery step (ADR 003 § Funding recovery) goes through the
//! injected [`Funder`] trait so the acquire loop and `PeerSource` stay
//! chain-handle-agnostic: each deployment supplies its own implementation (the
//! self-owned pool's `PoolFunder`, the node's `NodeFunder`) rather than the loop naming a
//! contract instance directly.

use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use alloy::dyn_abi::Eip712Domain;
use alloy::primitives::U256;
use decdn_bao_range::AlignedRange;
use decdn_incentive::PoolId;
use iroh::{Endpoint, EndpointAddr};

use crate::sink::PullReader;
use crate::{
    Connections, OpenedStream, PoolContext, PoolLedger, PullDeadlines, RateCeiling, UpstreamPull,
    UpstreamPullHeader, VoucherProgress,
};

/// A boxed, `Send` future returned by the async trait methods in this module,
/// so a [`Funder`] can be held as `&dyn Funder`.
pub use decdn_bao_range::SourceFuture;
/// The pull-side store contract, defined beside [`decdn_bao_range::RangedStore`]
/// so a store need not depend on this crate to be filled by it.
#[doc(hidden)]
pub use decdn_bao_range::{BaoRangeReader, IngestEnd, IngestFuture, IngestStore};

/// A boxed, `Send` stream returned by the streaming methods in this module,
/// the stream sibling of [`SourceFuture`].
#[doc(hidden)]
pub type SourceStream<'a, T> = core::pin::Pin<Box<dyn futures_util::Stream<Item = T> + Send + 'a>>;

/// A source of raw, unverified interleaved bao bytes for contiguous ranges of one
/// blob. Dumb: it produces bytes (and, for paid sources, pays) — it never decodes
/// or verifies.
///
/// One `BlobSource` serves one gap-driven fetch. The driver calls [`open`] once
/// per gap (a contiguous [`AlignedRange`] from
/// [`missing_ranges`](decdn_bao_range::RangedStore::missing_ranges)), streams the
/// reader into the store's ingest decoder, then calls [`finish`] to drain the
/// pull to completion and recover the acked voucher watermark to persist.
///
/// [`open`]: BlobSource::open
/// [`finish`]: BlobSource::finish
#[doc(hidden)]
pub trait BlobSource: Send + Sync {
    /// The reader this source yields — raw bao bytes plus preserved typed faults.
    type Reader: BaoRangeReader;

    /// Open a pull over the raw bao encoding of `range` of the blob `hash`.
    ///
    /// Returns the upstream [`UpstreamPullHeader`] (the committed `total_bytes`
    /// and the quoted `rate_per_mb` / `interval_bytes` the driver prices the next
    /// voucher from) alongside the live [`Self::Reader`]. An unpaid source reports
    /// a zero rate/interval; `total_bytes` is always authoritative.
    ///
    /// # Errors
    ///
    /// The handshake/response faults of the underlying pull (connect/transport, a
    /// refused or invalid response, an over-ceiling rate or size, a resume
    /// offset past the blob end) — the same set `open_progressive_pull` raises.
    fn open(
        &self,
        hash: [u8; 32],
        range: AlignedRange,
    ) -> SourceFuture<'_, (UpstreamPullHeader, Self::Reader)>;

    /// Consume a fully-decoded gap's reader: drain the pull to its stream end,
    /// enforce wire-byte completeness, and return the acked voucher watermark for
    /// the driver to persist. An unpaid source returns
    /// [`VoucherProgress::default`].
    ///
    /// # Errors
    ///
    /// A short delivery (fewer wire bytes than promised before the stream end) or
    /// a transport/protocol error while draining — the faults
    /// [`crate::UpstreamPull::finish`] raises.
    fn finish(&self, reader: Self::Reader) -> SourceFuture<'_, VoucherProgress>;

    /// Consume a reader whose ingest stopped before the end of its range
    /// ([`IngestEnd::Stopped`]): close the pull's transport (its stream, or
    /// its one-shot connection) with no further voucher, and return the
    /// voucher watermark for the driver to persist. A steal that takes the
    /// tail of the range stops the pull this way at the split, where its
    /// pay-ahead ends ([`Self::stop_at`]). An unpaid source returns
    /// [`VoucherProgress::default`].
    ///
    /// # Errors
    ///
    /// A rejection the source already sent ([`crate::UpstreamPull::stop`]).
    fn stop(&self, reader: Self::Reader) -> SourceFuture<'_, VoucherProgress>;

    /// The buyer's cap on bytes held for one blob (#1895). The driver cuts each
    /// leg to the room the store's BLAKE3-verified bytes leave under it, and ends
    /// with [`crate::BlobTooLarge`] once a missing byte could only land past it.
    /// The cap bounds bytes held, never the offsets read, and never reads the
    /// peer's `total_bytes`. `0` = unlimited — the default, and
    /// correct for an own-origin source, whose store keeps the cap itself and
    /// hands the bytes past it to the serve leg.
    fn max_blob_size_bytes(&self) -> u64 {
        0
    }

    /// Let `reader`, opened for a range that starts where `range` starts and
    /// runs past it, serve `range` alone. `range`'s encoding is a prefix of the
    /// longer range's, so the decoder reads it from the same stream. The pull
    /// pays ahead only up to `range`'s end, so the source sends nothing past
    /// it, and once the decoder has read `range`, [`Self::finish`] stops the
    /// pull as [`Self::stop`] does instead of draining it to its own end.
    /// `false` when the reader cannot, and the caller closes it.
    fn narrow(&self, _reader: &mut Self::Reader, _range: &AlignedRange) -> bool {
        false
    }

    /// Cap `reader`'s pay-ahead at `end`, a content offset a steal or a
    /// credential swap lowers while the leg streams. `range` is the range
    /// `reader` was opened for and `total_bytes` the blob size its header
    /// signs. Once the end is lowered, a paid pull pays nothing new past it,
    /// apart from up to two chunk groups past the bytes it received
    /// ([`crate::UpstreamPull::stop_at`]), so a stealer does not pay a second
    /// time for the tail. Credit the pull paid before the end was lowered
    /// stays paid. An unpaid source pays nothing ahead and ignores the call.
    /// A wrapper forwards it to the source it wraps.
    fn stop_at(
        &self,
        reader: &mut Self::Reader,
        end: Arc<AtomicU64>,
        range: &AlignedRange,
        total_bytes: u64,
    );

    /// Whether `reader`, opened ahead of its drive, still pays as a fresh open
    /// would. `false` when the lane's capability has changed since: the peer
    /// judges the stream by the capability its open presented, so the caller
    /// closes it and opens another.
    fn is_current(&self, _reader: &Self::Reader) -> bool {
        true
    }
}

/// The current pool no longer accepts funds, and the funding recovery step
/// opened a new pool and made it the current pool in the buyer's local pool
/// store (ADR 003 § Funding recovery).
///
/// Lanes key on the pool, so no lane of the fetch can pay from the new pool.
/// The caller runs the remaining work again against it, resuming the partial
/// data it holds, so the second pass pays only for missing bytes. The closed
/// pool keeps whatever balance it held until its owner reclaims it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error(
    "pool {closed} no longer accepts funds, so new pool {opened} replaces it; the remaining \
     work runs again against the new pool"
)]
pub struct PoolReplaced {
    /// The pool that refused the top-up (`Closing` or `Closed`). It may still
    /// hold a balance to reclaim.
    pub closed: PoolId,
    /// The new pool, now the current pool in the local pool store.
    pub opened: PoolId,
}

/// A funding recovery step that sent no transaction ([`Recovery::Settled`]).
/// Its `Display` is the clause that a fetch's end appends to say why.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Settled {
    /// The current pool's deposit, in micro-USDC.
    pub deposit: U256,
    /// What the pool still holds of it, in micro-USDC.
    pub remaining: U256,
    /// The deposit a step tops the pool up toward, in micro-USDC.
    pub working_deposit: U256,
    /// Why the pool could not be read from the chain, or `None` when it was
    /// read. The step then goes by the fetch's own count of `remaining`, which
    /// cannot see what other signers of the pool spent.
    pub unread: Option<String>,
}

impl std::fmt::Display for Settled {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self {
            remaining,
            working_deposit,
            unread,
            ..
        } = self;
        write!(
            f,
            "the step sent no top-up, because the pool holds {remaining} micro-USDC against a \
             working deposit of {working_deposit}, and it is topped up only once a fifth of that \
             is missing"
        )?;
        if let Some(error) = unread {
            write!(
                f,
                " (this is the fetch's own count: the pool could not be read from the chain: \
                 {error})"
            )?;
        }
        Ok(())
    }
}

/// What one funding recovery step did ([`Funder::recover`]).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Recovery {
    /// The current pool's deposit is this total, in micro-USDC: the step, or a
    /// sibling's, topped it up, or the step settles at it as
    /// [`Self::Settled`] does.
    ToppedUp(U256),
    /// The current pool still accepts funds and needs no top-up, so the step
    /// sent no transaction. The caller asks the nodes again at its deposit
    /// while their views catch up.
    Settled(Settled),
    /// The current pool no longer accepts funds, and a new pool replaces it.
    Replaced(PoolReplaced),
    /// The buyer has no way to add funds: it is a delegated signer with no
    /// funder to ask, its funding is turned off, or its top-up added nothing.
    /// The fetch ends "funding needed".
    Unavailable,
}

/// The injected funding recovery seam (ADR 003 § Funding recovery). Wraps the
/// deployment's funding path (a self-owned pool's `PoolFunder` and the node's
/// `NodeFunder`, each over its own chain handle), so the acquire loop and
/// [`BlobSource`] never name a contract instance.
///
/// The acquire loop calls [`recover`](Funder::recover) only when its candidate
/// set is exhausted with at least one source priced out, and only when the
/// progress rule allows a step: the first step of a fetch always, a further
/// step only after a newly verified byte. That rule bounds how often one fetch
/// asks for a step. A funder can also decline to add a small amount, so not
/// every step sends a transaction.
pub trait Funder: Send + Sync {
    /// Run one funding recovery step. `remaining` is the pool's spendable
    /// deposit as the caller sees it (deposit less every lane's spend).
    ///
    /// A self-funded owner tops its current pool up toward its sized deposit.
    /// A pool that is `Closing` or `Closed` refuses the top-up, and the owner
    /// opens a new pool at its normal deposit and makes it current instead
    /// ([`Recovery::Replaced`]). A pool that already holds its sized deposit and
    /// still accepts funds needs no top-up: the step settles at its deposit
    /// ([`Recovery::Settled`]), so the caller asks the nodes again. Both funders
    /// also send nothing when the pool lacks less than a fifth of its sized
    /// deposit. The node's funder answers either case with
    /// [`Recovery::ToppedUp`] at the pool's deposit. A buyer with no way to add funds returns
    /// [`Recovery::Unavailable`].
    ///
    /// # Errors
    ///
    /// If the on-chain `topUp` or `openPool` is rejected at submit or reverts:
    /// the funds did not move. If a submit's broadcast is unknown
    /// ([`decdn_incentive::tx::send_broadcast_unknown`]) or its receipt is not
    /// obtained,
    /// the funds may have moved, and the error carries
    /// [`crate::buyer_pool::TopUpUnconfirmed`] for a `topUp` or
    /// [`crate::buyer_pool::OpenUnconfirmed`] for an `openPool`. If a mined
    /// transaction cannot be credited locally, the funds **are** escrowed and
    /// the error names the tx ([`crate::buyer_pool::escrowed_but_untracked`]).
    /// A step refused because an earlier `topUp` of the run is unconfirmed
    /// carries that [`crate::buyer_pool::TopUpUnconfirmed`] too.
    fn recover(&self, remaining: U256) -> SourceFuture<'_, Recovery>;

    /// The funder's own view of what the pool has spent across every lane,
    /// including lanes the acquire loop does not drive: vouchers to providers
    /// outside the fetch (or the run). The deposit gate takes the larger of
    /// this and the committed amounts of the loop's own lanes, so a pool shared
    /// across many providers gates on its true remaining deposit.
    ///
    /// `None` by default: the funder has no view beyond the loop's lanes.
    fn pool_spent(&self) -> Option<U256> {
        None
    }
}

/// Current unix time in microseconds (the requester-echoed
/// [`decdn_protocol::client::StreamRequest::timestamp_us`]).
fn micros_now() -> u64 {
    u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_micros()),
    )
    .unwrap_or(u64::MAX)
}

/// The paid `BlobSource` (#1608): wraps
/// the crate's dial-and-open pull behind [`BlobSource`], scoping every
/// [`open`](BlobSource::open) to exactly the requested [`AlignedRange`] via the
/// `byte_len`-bounded pull: the wire `StreamRequest` carries the field and the
/// OPEN-side plumbing scopes each pull to the requested range.
///
/// One `PeerSource` serves one gap-driven fetch against one upstream peer — it
/// holds the pull context (`endpoint`, `target`, `ctx`, `ledger`, …) but not a
/// [`Funder`]: funding recovery is the acquire loop's concern, not the source's.
///
/// Borrows its `endpoint`/`stream_domain` (the driver, which owns these for the
/// whole fetch, outlives every `open`/`finish` call), but holds the pool
/// context behind a SHARED `Arc<Mutex<PoolContext>>` rather than a `&'a`
/// borrow. That shared handle is what resolves the #1608 borrow conflict: the
/// acquire loop mutates the context (crediting a funding recovery step's new
/// deposit) while this source also reads it to open each pull. A
/// `&'a PoolContext` borrow would freeze it for the whole fetch and forbid that
/// write; the `Arc<Mutex<..>>` lets both see one state. `open` locks it only to
/// CLONE the context out, then drops the guard before awaiting, so no lock is
/// ever held across an `.await`. An open's snapshot can predate a deposit that
/// is about to land: it under-states the deposit, never over-states it.
///
/// With a [`Connections`] map, every open takes a new stream on the target's
/// shared connection. Without one, every open dials its own connection.
pub struct PeerSource<'a> {
    endpoint: &'a Endpoint,
    target: EndpointAddr,
    ctx: Arc<Mutex<PoolContext>>,
    ledger: Arc<PoolLedger>,
    stream_domain: &'a Eip712Domain,
    namespace_id: [u8; 32],
    max_blob_size_bytes: u64,
    /// The most each stream to the target may quote: the node's first quote
    /// in the fetch, under the payer's absolute ceiling.
    rate_ceiling: RateCeiling,
    deadlines: PullDeadlines,
    /// The command's shared connection per node, or `None` to dial per open.
    connections: Option<Connections>,
}

impl std::fmt::Debug for PeerSource<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // `PoolContext` (a signing key) and `Eip712Domain` are not `Debug`,
        // so this prints only the non-sensitive routing/policy fields.
        f.debug_struct("PeerSource")
            .field("target", &self.target)
            .field("namespace_id", &self.namespace_id)
            .field("max_blob_size_bytes", &self.max_blob_size_bytes)
            .field("rate_ceiling", &self.rate_ceiling)
            .field("deadlines", &self.deadlines)
            .finish_non_exhaustive()
    }
}

impl<'a> PeerSource<'a> {
    /// Build a source for one gap-driven fetch against `target`, paid out of
    /// `ledger` over `ctx`'s lane. `ctx.provider` is the operator an earlier
    /// answer of `target` recovered to: a stream whose answer another operator
    /// signed is not adopted ([`crate::OperatorMismatch`]). `namespace_id` and `deadlines` are the same
    /// buyer-side policy knobs every paid pull's open takes. `rate_ceiling` is
    /// the target's ceiling in this fetch: every stream that quotes above it is
    /// refused unpaid, and a clone of it held by another source of the same
    /// node shares its first quote.
    /// `max_blob_size_bytes` is the cap on bytes held for one blob (#1895): each
    /// stream carries at most that much content, and the driver reads it back via
    /// [`BlobSource::max_blob_size_bytes`] to end a fill that would hold more;
    /// `0` = unlimited.
    ///
    /// `connections` is the command's map of one connection per node: with
    /// `Some`, every open takes a new stream on `target`'s shared connection
    /// and dials only when `target` has no live one, on the map's dial
    /// runtime (see [`Connections`]). With `None`, every open dials its own
    /// connection on the caller's runtime, so the caller's runtime must
    /// outlive the endpoint's close.
    #[must_use]
    #[allow(clippy::too_many_arguments)]
    pub const fn new(
        endpoint: &'a Endpoint,
        target: EndpointAddr,
        ctx: Arc<Mutex<PoolContext>>,
        ledger: Arc<PoolLedger>,
        stream_domain: &'a Eip712Domain,
        namespace_id: [u8; 32],
        max_blob_size_bytes: u64,
        rate_ceiling: RateCeiling,
        deadlines: PullDeadlines,
        connections: Option<Connections>,
    ) -> Self {
        Self {
            endpoint,
            target,
            ctx,
            ledger,
            stream_domain,
            namespace_id,
            max_blob_size_bytes,
            rate_ceiling,
            deadlines,
            connections,
        }
    }

    /// The stream-rate ceiling this source refuses a quote above.
    #[cfg(test)]
    pub(crate) const fn rate_ceiling(&self) -> &RateCeiling {
        &self.rate_ceiling
    }

    /// Open `[byte_offset, +byte_len)` of `hash` (`byte_len == 0` = to end)
    /// as a raw pull, unaligned, for a caller that reads only the signed
    /// header and then aborts the pull.
    ///
    /// # Errors
    ///
    /// The same faults as [`BlobSource::open`].
    #[doc(hidden)]
    pub fn open_span(
        &self,
        hash: [u8; 32],
        byte_offset: u64,
        byte_len: u64,
    ) -> SourceFuture<'_, (UpstreamPullHeader, UpstreamPull)> {
        Box::pin(self.open_pull(hash, byte_offset, byte_len))
    }

    /// Open the whole blob (`byte_len == 0`, "to end") from offset 0.
    ///
    /// For a caller that must read the signed `total_bytes` before it can size
    /// the store a drive fills. Hand the result to a [`PrimedSource`] primed at
    /// `align_range(0, 0, total_bytes)` and the drive's first leg adopts this
    /// pull rather than opening the same range a second time (#2063).
    ///
    /// # Errors
    ///
    /// The same faults as [`BlobSource::open`].
    #[doc(hidden)]
    pub fn open_whole(&self, hash: [u8; 32]) -> SourceFuture<'_, (UpstreamPullHeader, PullReader)> {
        Box::pin(async move {
            let pull = self.open_pull(hash, 0, 0).await?;
            Ok((pull.0, PullReader::new(pull.1)))
        })
    }

    /// Open `[byte_offset, +byte_len)` of `hash` (`byte_len == 0` = to end):
    /// on the target's shared connection when the source has a
    /// [`Connections`] map, else on a connection of its own.
    async fn open_pull(
        &self,
        hash: [u8; 32],
        byte_offset: u64,
        byte_len: u64,
    ) -> anyhow::Result<(UpstreamPullHeader, UpstreamPull)> {
        // Snapshot the shared context, then drop the guard before the await —
        // `open_progressive_pull` needs `&PoolContext` for its whole call, and no
        // std `Mutex` guard may be held across an `.await`.
        let ctx = {
            self.ctx
                .lock()
                .map_err(|_| anyhow::anyhow!("pool context lock poisoned"))?
                .clone()
        };
        if let Some(connections) = &self.connections {
            self.open_shared(connections, &ctx, hash, byte_offset, byte_len)
                .await
        } else {
            crate::open_dialled_pull(
                self.endpoint,
                self.target.clone(),
                &ctx,
                Arc::clone(&self.ledger),
                self.stream_domain,
                hash,
                self.namespace_id,
                byte_offset,
                micros_now(),
                self.max_blob_size_bytes,
                &self.rate_ceiling,
                self.deadlines,
                byte_len,
            )
            .await
        }
    }

    /// Open the pull on the target's connection in `connections`, dialling
    /// one when the target has none ([`crate::opened::open_shared`]), and adopt
    /// it ([`Self::adopt`]). `deadlines.open` bounds the dial, and again the
    /// stream open that follows it. A pinned connection closed under the open
    /// is redialled once; a transport fault unpins the connection.
    #[tracing::instrument(
        name = "open_progressive_pull",
        skip_all,
        fields(
            error = tracing::field::Empty,
            otel.status_code = tracing::field::Empty,
            otel.kind = "client",
            peer = %self.target.id,
            hash = %decdn_protocol::ContentHash::from_bytes(hash),
            pool_id = %ctx.pool_id,
            byte_offset = byte_offset,
            byte_len = byte_len,
        )
    )]
    async fn open_shared(
        &self,
        connections: &Connections,
        ctx: &PoolContext,
        hash: [u8; 32],
        byte_offset: u64,
        byte_len: u64,
    ) -> anyhow::Result<(UpstreamPullHeader, UpstreamPull)> {
        let result = self
            .open_shared_inner(connections, ctx, hash, byte_offset, byte_len)
            .await;
        crate::record_open_result(&tracing::Span::current(), &result);
        result
    }

    /// The body of [`Self::open_shared`].
    async fn open_shared_inner(
        &self,
        connections: &Connections,
        ctx: &PoolContext,
        hash: [u8; 32],
        byte_offset: u64,
        byte_len: u64,
    ) -> anyhow::Result<(UpstreamPullHeader, UpstreamPull)> {
        let args = crate::opened::OpenArgs {
            ctx,
            stream_domain: self.stream_domain,
            hash,
            namespace_id: self.namespace_id,
            byte_offset,
            byte_len,
            timestamp_us: micros_now(),
            open: self.deadlines.open,
        };
        let opened =
            crate::opened::open_shared(connections, &self.target, args, false, false).await?;
        self.adopt_with(ctx, opened)
    }

    /// Adopt `opened`, a stream a discovery opened on this source's node, as
    /// a pull on this source's lane: its context, ledger, cap, rate ceiling and
    /// deadlines ([`OpenedStream::into_pull`]).
    ///
    /// # Errors
    ///
    /// The stream's node is not this source's target, the lane cannot pay the
    /// stream ([`OpenedStream::paid_by`]), or any error
    /// [`OpenedStream::into_pull`] returns.
    pub(crate) fn adopt(
        &self,
        opened: OpenedStream,
    ) -> anyhow::Result<(UpstreamPullHeader, UpstreamPull)> {
        let ctx = {
            self.ctx
                .lock()
                .map_err(|_| anyhow::anyhow!("pool context lock poisoned"))?
                .clone()
        };
        anyhow::ensure!(
            opened.peer() == self.target.id,
            "a stream opened on {} cannot be adopted by the lane to {}",
            opened.peer(),
            self.target.id
        );
        self.adopt_with(&ctx, opened)
    }

    /// [`Self::adopt`] under the context snapshot `ctx`.
    fn adopt_with(
        &self,
        ctx: &PoolContext,
        opened: OpenedStream,
    ) -> anyhow::Result<(UpstreamPullHeader, UpstreamPull)> {
        opened.into_pull_under(
            ctx,
            Arc::clone(&self.ledger),
            self.max_blob_size_bytes,
            &self.rate_ceiling,
            self.deadlines,
        )
    }

    /// [`Self::adopt`], with the pull wrapped as the reader a drive reads: for
    /// a caller outside this crate that parks the pull for its drive
    /// ([`PrimedSource::prime`]).
    ///
    /// # Errors
    ///
    /// Any error [`Self::adopt`] returns.
    #[doc(hidden)]
    pub fn adopt_reader(
        &self,
        opened: OpenedStream,
    ) -> anyhow::Result<(UpstreamPullHeader, PullReader)> {
        let (header, pull) = self.adopt(opened)?;
        Ok((header, PullReader::new(pull)))
    }

    /// Whether this source's lane can pay `opened` ([`OpenedStream::paid_by`]).
    #[doc(hidden)]
    pub fn can_adopt(&self, opened: &OpenedStream) -> bool {
        opened.peer() == self.target.id && self.ctx.lock().is_ok_and(|ctx| opened.paid_by(&ctx))
    }
}

impl BlobSource for PeerSource<'_> {
    type Reader = PullReader;

    fn open(
        &self,
        hash: [u8; 32],
        range: AlignedRange,
    ) -> SourceFuture<'_, (UpstreamPullHeader, Self::Reader)> {
        Box::pin(async move {
            // One line per paid leg, so a stalled leg can be matched to the
            // node's own serve of the same range (#2211).
            tracing::debug!(
                peer = %self.target.id,
                hash = %blake3::Hash::from_bytes(hash).to_hex(),
                byte_offset = range.fetch_start(),
                byte_len = range.fetch_len(),
                "opening a paid leg"
            );
            let (header, pull) = self
                .open_pull(hash, range.fetch_start(), range.fetch_len())
                .await?;
            Ok((header, PullReader::new(pull)))
        })
    }

    fn finish(&self, reader: Self::Reader) -> SourceFuture<'_, VoucherProgress> {
        Box::pin(async move { reader.into_inner().finish().await })
    }

    fn stop(&self, reader: Self::Reader) -> SourceFuture<'_, VoucherProgress> {
        Box::pin(async move { reader.into_inner().stop().await })
    }

    fn max_blob_size_bytes(&self) -> u64 {
        self.max_blob_size_bytes
    }

    fn narrow(&self, reader: &mut Self::Reader, range: &AlignedRange) -> bool {
        reader.narrow(range.wire_len());
        true
    }

    fn stop_at(
        &self,
        reader: &mut Self::Reader,
        end: Arc<AtomicU64>,
        range: &AlignedRange,
        total_bytes: u64,
    ) {
        reader.stop_at(end, range, total_bytes);
    }

    fn is_current(&self, reader: &Self::Reader) -> bool {
        self.ctx.lock().is_ok_and(|ctx| reader.presented(&ctx))
    }
}

/// How long a primed pull may wait for its adopting open. A pull opened ahead of
/// its drive is only worth adopting straight away: an idle one is a stream the
/// peer is holding bytes on, and a peer that sees no voucher for long enough
/// drops it. A primed pull older than this is dropped and the open goes to the
/// wrapped source. The age runs from when the pull opened, which the caller
/// passes to [`PrimedSource::prime`].
pub(crate) const PRIMED_MAX_IDLE: Duration = Duration::from_secs(2);

/// A pull opened ahead of the drive, waiting for the open it answers.
struct Primed<R> {
    hash: [u8; 32],
    range: AlignedRange,
    header: UpstreamPullHeader,
    reader: R,
    at: tokio::time::Instant,
    /// Only the next open may take it: an open of another range closes it
    /// first ([`PrimedSource::prime_next`]).
    next_only: bool,
}

/// A [`BlobSource`] that hands one already-open pull to the drive (#2063).
///
/// A caller that opens a pull before the drive (to read the signed
/// `total_bytes` the store is sized from, or to learn whether the peer serves
/// at all) would otherwise drop it and let the drive open the same range again.
/// The node treats every open as real: it signs, claims a fill, and starts an
/// origin draw, so the thrown-away open costs a duplicate draw and delays the
/// real one. [`prime`](Self::prime) parks the live pull here instead, and the
/// drive's first [`open`](BlobSource::open) of exactly that hash and range takes
/// it. Any other open, and an open that finds the primed pull opened longer than
/// [`PRIMED_MAX_IDLE`] ago, goes to the wrapped source.
///
/// Adoption is by exact [`AlignedRange`] equality, or by a pull of a longer
/// range from the same start that the wrapped source narrows to the open's
/// range ([`BlobSource::narrow`]): a narrowed pull pays only up to the open's
/// end and stops there instead of draining to its own. A source that cannot
/// narrow adopts by equality alone. Call [`clear`](Self::clear) once the drive
/// returns, so a pull no open took is closed at once rather than left idle. A
/// pull parked with [`prime_next`](Self::prime_next) is the next open's alone:
/// an open of another range closes it before the wrapped source opens, so the
/// peer never holds it beside the leg that replaces it.
#[doc(hidden)]
pub struct PrimedSource<S: BlobSource> {
    inner: S,
    primed: Mutex<Option<Primed<S::Reader>>>,
}

impl<S: BlobSource> std::fmt::Debug for PrimedSource<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let primed = self.slot().is_some();
        f.debug_struct("PrimedSource")
            .field("primed", &primed)
            .finish_non_exhaustive()
    }
}

impl<S: BlobSource> PrimedSource<S> {
    /// The parked-pull slot. The slot is a plain swap with no invariant a panic
    /// could break, so a poisoned lock is used as is.
    fn slot(&self) -> std::sync::MutexGuard<'_, Option<Primed<S::Reader>>> {
        self.primed
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Wrap `inner` with nothing primed.
    #[must_use]
    pub const fn new(inner: S) -> Self {
        Self {
            inner,
            primed: Mutex::new(None),
        }
    }

    /// Park a live pull of `range` of `hash`, opened at `opened_at`, for the next
    /// open of exactly that range. Replaces (and so closes) any pull still
    /// parked. The pull's age runs from `opened_at`, not from this call, so a
    /// caller that holds the pull a while before parking it cannot hand the
    /// drive a pull the peer has stopped holding.
    pub fn prime(
        &self,
        hash: [u8; 32],
        range: AlignedRange,
        header: UpstreamPullHeader,
        reader: S::Reader,
        opened_at: tokio::time::Instant,
    ) {
        self.park(Primed {
            hash,
            range,
            header,
            reader,
            at: opened_at,
            next_only: false,
        });
    }

    /// [`prime`](Self::prime) for the next open alone: an open of exactly
    /// `range` of `hash` adopts the pull, and any other open closes it before
    /// it reaches the wrapped source. For a pull whose stream the peer holds
    /// funds against: a leg that does not adopt it then never opens beside it,
    /// so the peer releases what the pull held before it admits the leg.
    pub fn prime_next(
        &self,
        hash: [u8; 32],
        range: AlignedRange,
        header: UpstreamPullHeader,
        reader: S::Reader,
        opened_at: tokio::time::Instant,
    ) {
        self.park(Primed {
            hash,
            range,
            header,
            reader,
            at: opened_at,
            next_only: true,
        });
    }

    /// Park `parked`, closing any pull still parked.
    fn park(&self, parked: Primed<S::Reader>) {
        let replaced = self.slot().replace(parked);
        if replaced.is_some() {
            tracing::debug!("a primed pull no open took is replaced and closed");
        }
    }

    /// Close a parked pull that no open took.
    pub fn clear(&self) {
        if self.slot().take().is_some() {
            tracing::debug!("a primed pull no open took is closed");
        }
    }

    /// The wrapped source.
    pub const fn inner(&self) -> &S {
        &self.inner
    }

    /// Take the parked pull if it answers an open of `range` of `hash`. A stale
    /// parked pull, or one the source no longer calls current
    /// ([`BlobSource::is_current`]), is dropped here whatever the open asks for; a fresh one for
    /// another range stays parked, unless it was parked for the next open
    /// alone ([`prime_next`](Self::prime_next)), which drops it.
    fn take(
        &self,
        hash: [u8; 32],
        range: &AlignedRange,
    ) -> Option<(UpstreamPullHeader, S::Reader)> {
        let mut slot = self.slot();
        let parked = slot.take()?;
        if parked.at.elapsed() > PRIMED_MAX_IDLE || !self.inner.is_current(&parked.reader) {
            tracing::debug!("a primed pull went stale before its open and is closed");
            return None;
        }
        if parked.hash == hash && parked.range == *range {
            return Some((parked.header, parked.reader));
        }
        // A pull of a longer range from the same start serves the open's
        // range as its prefix, narrowed to end there.
        if parked.hash == hash
            && parked.range.fetch_start() == range.fetch_start()
            && parked.range.fetch_end() >= range.fetch_end()
        {
            let Primed {
                header, mut reader, ..
            } = parked;
            if self.inner.narrow(&mut reader, range) {
                tracing::debug!(
                    byte_offset = range.fetch_start(),
                    byte_len = range.fetch_len(),
                    "a primed pull of a longer range is narrowed to the open's range"
                );
                return Some((header, reader));
            }
            return None;
        }
        if parked.next_only {
            tracing::debug!("a primed pull the next open did not take is closed");
            return None;
        }
        *slot = Some(parked);
        None
    }
}

impl<S: BlobSource> BlobSource for PrimedSource<S> {
    type Reader = S::Reader;

    fn open(
        &self,
        hash: [u8; 32],
        range: AlignedRange,
    ) -> SourceFuture<'_, (UpstreamPullHeader, Self::Reader)> {
        match self.take(hash, &range) {
            Some(adopted) => Box::pin(async move { Ok(adopted) }),
            None => self.inner.open(hash, range),
        }
    }

    fn finish(&self, reader: Self::Reader) -> SourceFuture<'_, VoucherProgress> {
        self.inner.finish(reader)
    }

    fn stop(&self, reader: Self::Reader) -> SourceFuture<'_, VoucherProgress> {
        self.inner.stop(reader)
    }

    fn max_blob_size_bytes(&self) -> u64 {
        self.inner.max_blob_size_bytes()
    }

    fn narrow(&self, reader: &mut Self::Reader, range: &AlignedRange) -> bool {
        self.inner.narrow(reader, range)
    }

    fn stop_at(
        &self,
        reader: &mut Self::Reader,
        end: Arc<AtomicU64>,
        range: &AlignedRange,
        total_bytes: u64,
    ) {
        self.inner.stop_at(reader, end, range, total_bytes);
    }

    fn is_current(&self, reader: &Self::Reader) -> bool {
        self.inner.is_current(reader)
    }
}

// ---------------------------------------------------------------------------
// Test doubles: a scripted BlobSource + a fake Funder for the driver tests.
// Feature-gated so a production caller cannot name them, but compiled outside
// `cfg(test)` under `test-util`, so they must stay anti-panic clean.
// ---------------------------------------------------------------------------

#[cfg(any(test, feature = "test-util"))]
mod doubles {
    use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use super::{Recovery, SourceFuture};
    use crate::sink::StashedFault;
    use crate::{UpstreamPullHeader, VoucherProgress};
    use alloy::primitives::U256;
    use bao_tree::io::outboard::PreOrderMemOutboard;
    use bytes::Bytes;
    use decdn_bao_range::{AlignedRange, IROH_BLOCK_SIZE, encode_verified_range};

    /// Fixed quote a [`ScriptedSource`] reports so the driver can price vouchers
    /// deterministically in tests.
    const SCRIPTED_RATE_PER_MB: u64 = 1;
    const SCRIPTED_INTERVAL_BYTES: u64 = 1024 * 1024;

    /// A healthy buyer context paying `provider`, with `deposit` on the pool.
    #[cfg(test)]
    pub(crate) fn ctx_with(provider: u8, deposit: U256) -> crate::PoolContext {
        use alloy::primitives::{Address, B256};
        use alloy::signers::local::PrivateKeySigner;

        let signer = PrivateKeySigner::random();
        crate::PoolContext {
            pool_id: B256::ZERO,
            provider: Address::repeat_byte(provider),
            deposit,
            client_signer: Arc::new(signer),
            voucher_domain: decdn_incentive::operator_registry_domain(1, Address::ZERO),
            prior_bytes_delivered: U256::ZERO,
            prior_amount: U256::ZERO,
            client_binding: None,
            capability: None,
            paid_reader: None,
        }
    }

    /// Builds a typed fault to park mid-range. Boxed so a source can be re-opened
    /// (an `anyhow::Error` is not `Clone`, so it is regenerated per open).
    type FaultFn = Arc<dyn Fn() -> anyhow::Error + Send + Sync>;

    /// One leg's `(fetch_start, opened_at, finished_at)` on the runtime's
    /// clock; `finished_at` is `None` for a leg that faulted or was dropped.
    type LegTimes = (u64, tokio::time::Instant, Option<tokio::time::Instant>);

    /// A scripted [`BlobSource`](super::BlobSource) that yields the real bao wire
    /// for any requested range of a fixed blob, and can truncate a range's wire
    /// and park a typed fault to simulate a mid-range peer failure.
    #[derive(Clone)]
    pub struct ScriptedSource {
        root: [u8; 32],
        blob: Bytes,
        outboard: Bytes,
        fault: Option<(usize, FaultFn)>,
        /// When set, `fault` fires on the readers that reach it while this
        /// count is above zero, and never again. Shared by clones.
        faults_left: Option<Arc<AtomicU32>>,
        /// The 0-based index (in call order) of the first open that `fault`
        /// fires on.
        fault_from: usize,
        /// When set, the size every header signs in place of the blob's own.
        signed_size: Option<u64>,
        /// Refuse every open whose 0-based index (in call order) lies in the
        /// range, with the fault its `FaultFn` produces, before any byte flows:
        /// a node that refuses one more stream while it serves the others. A
        /// refused open is still recorded in `opened`.
        refuse_open: Option<(std::ops::Range<usize>, FaultFn)>,
        /// Refuse every open whose range touches one of these discovery
        /// blocks, with the fault its `FaultFn` produces, before any byte
        /// flows: a partial holder asked for a block it does not hold. A
        /// refused open is still recorded in `opened`.
        refuse_blocks: Option<(Vec<u32>, FaultFn)>,
        /// Hold the fault of the open with each 0-based index (in call order)
        /// until its gate reads `true`: a refusal waits inside `open`, and a
        /// parked mid-range fault waits once the reader has delivered every
        /// byte before it. A test orders one leg's fault after another event
        /// this way, whatever the machine's speed.
        fault_gates: Vec<(usize, tokio::sync::watch::Receiver<bool>)>,
        /// When each `open` started and each clean `finish` ended, on the
        /// runtime's clock, as `(fetch_start, opened_at, finished_at)`. A leg
        /// that faulted or was dropped has no `finished_at`. Shared by clones.
        timeline: Arc<Mutex<Vec<LegTimes>>>,
        /// Every range this source was `open`ed for, in call order, as
        /// `(fetch_start, fetch_len)`. Shared behind an `Arc<Mutex<..>>` so a
        /// clone handed to the driver records into the same log the test
        /// inspects — the ledger the #1608 money assertion reads to prove the
        /// driver pulled ONLY the gaps of `missing_ranges` and never a held
        /// range.
        opened: Arc<Mutex<Vec<(u64, u64)>>>,
        /// Every [`super::BlobSource::stop_at`] call, in call order, as
        /// `(fetch_start, fetch_end, total_bytes, end)`, so a test can check the
        /// driver hands each leg the unit's own end.
        stop_ats: Arc<Mutex<Vec<StopAtCall>>>,
        /// Total WIRE bytes this source's readers actually delivered (summed
        /// across every reader). Unlike [`opened`](Self::opened) — which records
        /// the requested `fetch_len` at `open` time, before a byte streams —
        /// this counts bytes that truly left the source, so it is the honest
        /// proxy for "bytes fetched and paid for". A leg stopped or dropped
        /// mid-stream stops incrementing this the instant it stops reading,
        /// which is exactly what lets the multi-source no-double-pay assertion
        /// see that a stolen tail was fetched by ONE source, not two.
        delivered: Arc<AtomicU64>,
        /// When set, every reader waits on its first read until the gate reads
        /// `true`: a source held back until the test releases it.
        gate: Option<tokio::sync::watch::Receiver<bool>>,
        /// One-time stall injected on the FIRST read of every reader this source
        /// yields. Models a slow-to-start peer; a fast peer (no stall) then
        /// reliably finishes its own segment and steals the slow peer's tail,
        /// forcing the steal path deterministically without wall-clock racing on
        /// per-byte timing.
        first_read_stall: Option<Duration>,
        /// Delay injected inside `finish`, AFTER the range's bytes are fully
        /// delivered but BEFORE `fill_gap` returns. Holds the completed range in
        /// the scheduler's `in_flight` (delivered, not yet cleared) so a peer's
        /// steal of an already-present range is deterministic — the exact
        /// completed-but-uncleared window the present-bytes backstop must close.
        finish_stall: Option<Duration>,
        /// Wedge every reader after it has delivered `n` wire bytes: it sleeps
        /// for the given duration instead of yielding the next chunk. Models a
        /// source that opens, delivers a prefix, then stops making progress
        /// WITHOUT erroring — the only shape that reaches the scheduler's stall
        /// watchdog. A source that returns `Err` takes the fault path instead,
        /// so `with_fault_after` cannot stand in for this.
        stall_after: Option<(u64, Duration)>,
        /// Optional ledger to advance on a clean `finish`, modelling payment: a
        /// real pull pays vouchers for the WIRE bytes it drains, and the driver's
        /// completion is PAID-frontier based (`content_paid_frontier`), so a double
        /// that never advanced `committed` would leave the driver's paid frontier at
        /// zero and it would never complete. `None` keeps the pre-payment "unpaid
        /// double" behaviour for tests that do not drive `fill_gap` to completion.
        ledger: Option<Arc<crate::PoolLedger>>,
        /// How many pulls were stopped before the end of their range. Shared
        /// by clones.
        stops: Arc<AtomicU32>,
        /// A delay before every `read_bytes` of every reader: a source with a
        /// steady delivery rate, on the runtime's clock.
        read_delay: Option<Duration>,
        /// Once the source has delivered this many wire bytes in all, the
        /// delay before every read, in place of `read_delay`.
        slows: Option<(u64, Duration)>,
        /// The cap on bytes held for the blob this source reports to the
        /// driver ([`super::BlobSource::max_blob_size_bytes`]); `0` is none.
        max_blob_size: u64,
    }

    impl std::fmt::Debug for ScriptedSource {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("ScriptedSource")
                .field("root", &blake3::Hash::from_bytes(self.root))
                .field("total_bytes", &self.total_bytes())
                .field("fault_after", &self.fault.as_ref().map(|(after, _)| *after))
                .field("opened_ranges", &self.opened_ranges())
                .finish_non_exhaustive()
        }
    }

    impl ScriptedSource {
        /// Build a source over `blob`, computing its root and outboard once.
        ///
        /// # Errors
        ///
        /// If the blob length does not fit the bao tree math (only on absurdly
        /// large inputs a test never uses).
        pub fn new(blob: impl Into<Bytes>) -> anyhow::Result<Self> {
            let blob = blob.into();
            let ob = PreOrderMemOutboard::create(&blob, IROH_BLOCK_SIZE);
            Ok(Self {
                root: *ob.root.as_bytes(),
                blob,
                outboard: ob.data.into(),
                fault: None,
                faults_left: None,
                fault_from: 0,
                signed_size: None,
                refuse_open: None,
                refuse_blocks: None,
                fault_gates: Vec::new(),
                timeline: Arc::new(Mutex::new(Vec::new())),
                opened: Arc::new(Mutex::new(Vec::new())),
                stop_ats: Arc::new(Mutex::new(Vec::new())),
                delivered: Arc::new(AtomicU64::new(0)),
                gate: None,
                first_read_stall: None,
                finish_stall: None,
                stall_after: None,
                ledger: None,
                stops: Arc::new(AtomicU32::new(0)),
                read_delay: None,
                slows: None,
                max_blob_size: 0,
            })
        }

        #[cfg(test)]
        /// Report a cap of `bytes` held for the blob to the driver, as a
        /// buyer's `max_blob_size_bytes` does.
        #[must_use]
        pub(crate) const fn capped(mut self, bytes: u64) -> Self {
            self.max_blob_size = bytes;
            self
        }

        #[cfg(test)]
        /// Delay every `finish` by `stall` after its range is fully delivered,
        /// holding the completed range in the scheduler's `in_flight` so a peer's
        /// steal of an already-present range fires deterministically (see
        /// `finish_stall`).
        #[must_use]
        pub(crate) const fn slow_finish(mut self, stall: Duration) -> Self {
            self.finish_stall = Some(stall);
            self
        }

        #[cfg(test)]
        /// Wedge every reader once it has delivered `after_bytes`: the next read
        /// sleeps for `stall` rather than returning bytes, so the source stops
        /// making verified progress without ever erroring (see
        /// [`stall_after`](Self::stall_after)). Pair a `stall` well above the
        /// scheduler's lane watchdog (`LANE_WATCHDOG`) with a nonzero
        /// `after_bytes` to trip the watchdog deterministically.
        #[must_use]
        pub(crate) const fn stall_after(mut self, after_bytes: u64, stall: Duration) -> Self {
            self.stall_after = Some((after_bytes, stall));
            self
        }

        #[cfg(test)]
        /// Sleep `per_read` before every `read_bytes` of every reader, so the
        /// source delivers at a steady rate a test sets.
        #[must_use]
        pub(crate) const fn throttled(mut self, per_read: Duration) -> Self {
            self.read_delay = Some(per_read);
            self
        }

        #[cfg(test)]
        /// Sleep `per_read` before every read once the source has delivered
        /// `after_bytes` in all: a source that starts at one speed and goes on
        /// at another.
        #[must_use]
        pub(crate) const fn slowing_after(mut self, after_bytes: u64, per_read: Duration) -> Self {
            self.slows = Some((after_bytes, per_read));
            self
        }

        #[cfg(test)]
        /// Hold every reader's first read until `gate` reads `true`, so a test
        /// decides when this source starts to deliver.
        #[must_use]
        pub(crate) fn gated_on(mut self, gate: tokio::sync::watch::Receiver<bool>) -> Self {
            self.gate = Some(gate);
            self
        }

        #[cfg(test)]
        /// Inject a one-time `stall` on the first read of every reader this
        /// source yields, so a competing fast source finishes first and steals
        /// this one's tail — the deterministic trigger the no-double-pay test
        /// needs.
        #[must_use]
        pub(crate) const fn slow_to_start(mut self, stall: Duration) -> Self {
            self.first_read_stall = Some(stall);
            self
        }

        #[cfg(test)]
        /// Total WIRE bytes actually delivered across every reader (see
        /// `delivered`). The honest "fetched and paid" proxy
        /// the no-double-pay assertion reads.
        #[must_use]
        pub(crate) fn delivered_bytes(&self) -> u64 {
            self.delivered.load(Ordering::SeqCst)
        }

        /// Model payment: on every clean `finish`, advance `ledger`'s committed
        /// watermark by the leg's drained WIRE bytes (at `SCRIPTED_RATE_PER_MB`),
        /// exactly as a real pull's acked vouchers do. Required by any test that
        /// drives a gap to completion, since the driver's `Done` is paid-frontier
        /// based. Pass the SAME `Arc<PoolLedger>` the driver is handed.
        #[must_use]
        pub fn paying(mut self, ledger: Arc<crate::PoolLedger>) -> Self {
            self.ledger = Some(ledger);
            self
        }

        /// Stamp `reader`'s leg finished and, on a paying double, commit one
        /// voucher for `wire` bytes: a successful issue commits optimistically
        /// (implicit acceptance, ADR 005), advancing `committed.bytes` by the
        /// paid WIRE bytes so the driver's paid frontier tracks payment.
        async fn settle(
            &self,
            reader: &ScriptedReader,
            wire: u64,
        ) -> anyhow::Result<VoucherProgress> {
            if let Some(leg) = reader.leg
                && let Ok(mut timeline) = self.timeline.lock()
                && let Some(entry) = timeline.get_mut(leg)
            {
                entry.2 = Some(tokio::time::Instant::now());
            }
            let Some(ledger) = &self.ledger else {
                // Unpaid double: no lane, nothing to drain, no watermark.
                return Ok(VoucherProgress::default());
            };
            if wire > 0 {
                ledger
                    .issue(
                        wire,
                        SCRIPTED_RATE_PER_MB,
                        crate::EpochAction::Keep,
                        |_next, _chain| async { Ok(()) },
                    )
                    .await?;
            }
            Ok(VoucherProgress::from_cumulative(
                ledger.committed(),
                U256::ZERO,
            ))
        }

        #[cfg(test)]
        /// How many pulls this source stopped before the end of their range
        /// ([`BlobSource::stop`](crate::BlobSource::stop)).
        #[must_use]
        pub(crate) fn stopped_pulls(&self) -> u32 {
            self.stops.load(Ordering::SeqCst)
        }

        /// The blob's BLAKE3 root — the `hash` the driver opens against.
        #[must_use]
        pub const fn root(&self) -> [u8; 32] {
            self.root
        }

        /// Total blob length.
        #[must_use]
        pub const fn total_bytes(&self) -> u64 {
            self.blob.len() as u64
        }

        /// Every range `open` was called for, in call order, as
        /// `(fetch_start, fetch_len)`. The #1608 money assertion checks this
        /// equals exactly the contiguous gaps of `missing_ranges` — no held
        /// range is ever opened, so no held byte is ever re-pulled or re-paid.
        #[must_use]
        pub(crate) fn opened_ranges(&self) -> Vec<(u64, u64)> {
            self.opened.lock().map_or_default(|o| o.clone())
        }

        #[cfg(test)]
        /// Refuse the open with 0-based index `nth`, in call order, with the
        /// fault `make` produces. Every other open is served as usual.
        #[must_use]
        pub(crate) fn refusing_open(
            mut self,
            nth: usize,
            make: impl Fn() -> anyhow::Error + Send + Sync + 'static,
        ) -> Self {
            self.refuse_open = Some((nth..nth.saturating_add(1), Arc::new(make)));
            self
        }

        #[cfg(test)]
        /// Keep [`Self::with_fault_after`]'s fault off the opens before 0-based
        /// index `first`, in call order: a source that serves well and then
        /// breaks.
        #[must_use]
        pub(crate) const fn faulting_from(mut self, first: usize) -> Self {
            self.fault_from = first;
            self
        }

        #[cfg(test)]
        /// Hold the fault of the open with 0-based index `nth`, in call order,
        /// until `gate` reads `true` (see `fault_gates`). An open with no fault
        /// is served as usual.
        #[must_use]
        pub(crate) fn holding_fault(
            mut self,
            nth: usize,
            gate: tokio::sync::watch::Receiver<bool>,
        ) -> Self {
            self.fault_gates.push((nth, gate));
            self
        }

        #[cfg(test)]
        /// Refuse every open from 0-based index `first` on, in call order,
        /// with the fault `make` produces: a node that serves the streams it
        /// already has and refuses any more.
        #[must_use]
        pub(crate) fn refusing_opens_from(
            mut self,
            first: usize,
            make: impl Fn() -> anyhow::Error + Send + Sync + 'static,
        ) -> Self {
            self.refuse_open = Some((first..usize::MAX, Arc::new(make)));
            self
        }

        #[cfg(test)]
        /// Refuse every open whose range touches one of the discovery
        /// `blocks`, with the fault `make` produces: a partial holder that
        /// cannot serve those blocks by pull-through.
        #[must_use]
        pub(crate) fn refusing_blocks(
            mut self,
            blocks: &[u32],
            make: impl Fn() -> anyhow::Error + Send + Sync + 'static,
        ) -> Self {
            self.refuse_blocks = Some((blocks.to_vec(), Arc::new(make)));
            self
        }

        #[cfg(test)]
        /// Each leg's `(fetch_start, opened_at, finished_at)`, in open order
        /// (see `timeline`).
        #[must_use]
        pub(crate) fn timeline(&self) -> Vec<LegTimes> {
            self.timeline.lock().map_or_default(|t| t.clone())
        }

        #[cfg(test)]
        /// Every `stop_at` call this source took, in call order.
        #[must_use]
        pub(crate) fn stop_ats(&self) -> Vec<StopAtCall> {
            self.stop_ats.lock().map_or_default(|calls| calls.clone())
        }

        #[cfg(test)]
        /// Total content bytes opened across every `open` call (the sum of each
        /// opened range's `fetch_len`). Equals the gap bytes, NOT the whole blob,
        /// when the driver skips held ranges.
        #[must_use]
        pub(crate) fn opened_bytes(&self) -> u64 {
            self.opened
                .lock()
                .map_or(0, |o| o.iter().map(|(_, len)| *len).sum())
        }

        /// After `wire_bytes` of a range's wire, truncate it and park the fault
        /// `make` produces — the exact shape a stalled/refusing peer leaves.
        #[must_use]
        pub fn with_fault_after(
            mut self,
            wire_bytes: usize,
            make: impl Fn() -> anyhow::Error + Send + Sync + 'static,
        ) -> Self {
            self.fault = Some((wire_bytes, Arc::new(make)));
            self
        }

        /// [`Self::with_fault_after`], but only the first reader that reaches
        /// `wire_bytes` faults: a peer that blips once and then recovers.
        #[must_use]
        pub fn fault_once_after(
            self,
            wire_bytes: usize,
            make: impl Fn() -> anyhow::Error + Send + Sync + 'static,
        ) -> Self {
            self.fault_times_after(1, wire_bytes, make)
        }

        /// [`Self::with_fault_after`], but only the first `times` readers that
        /// reach `wire_bytes` fault: a peer that refuses a few times and then
        /// serves.
        #[must_use]
        pub fn fault_times_after(
            self,
            times: u32,
            wire_bytes: usize,
            make: impl Fn() -> anyhow::Error + Send + Sync + 'static,
        ) -> Self {
            let mut this = self.with_fault_after(wire_bytes, make);
            this.faults_left = Some(Arc::new(AtomicU32::new(times)));
            this
        }

        /// Sign `total_bytes` in every header in place of the blob's own size:
        /// a peer that reports a wrong size. Its size proof cannot prove that
        /// size, so every open fails with [`crate::UnprovenSize`], as the real
        /// open does.
        #[must_use]
        pub const fn signing_size(mut self, total_bytes: u64) -> Self {
            self.signed_size = Some(total_bytes);
            self
        }

        /// The header-less bao wire for `range` (content plus interleaved proof,
        /// the same bytes `UpstreamPull::next_chunk` yields).
        fn wire_for(&self, range: &AlignedRange) -> anyhow::Result<Bytes> {
            let s = usize::try_from(range.fetch_start())?;
            let e = usize::try_from(range.fetch_end())?;
            let data = self
                .blob
                .get(s..e)
                .ok_or_else(|| anyhow::anyhow!("scripted range out of bounds"))?;
            let combined = encode_verified_range(self.root, range, data, self.outboard.clone())?;
            // Strip the 8-byte little-endian size header: the wire the pull yields
            // is header-less (the node frames the tree itself).
            let wire = combined
                .get(8..)
                .ok_or_else(|| anyhow::anyhow!("combined wire shorter than its 8-byte header"))?;
            Ok(Bytes::copy_from_slice(wire))
        }
    }

    impl super::BlobSource for ScriptedSource {
        type Reader = ScriptedReader;

        fn open(
            &self,
            hash: [u8; 32],
            range: AlignedRange,
        ) -> SourceFuture<'_, (UpstreamPullHeader, Self::Reader)> {
            Box::pin(async move {
                if hash != self.root {
                    anyhow::bail!("scripted source opened for a foreign hash");
                }
                let index = self.opened.lock().map_or(0, |mut log| {
                    log.push((range.fetch_start(), range.fetch_len()));
                    log.len().saturating_sub(1)
                });
                let leg = self.timeline.lock().ok().map(|mut t| {
                    t.push((range.fetch_start(), tokio::time::Instant::now(), None));
                    t.len().saturating_sub(1)
                });
                let fault_gate = self
                    .fault_gates
                    .iter()
                    .find(|(nth, _)| *nth == index)
                    .map(|(_, gate)| gate.clone());
                if let Some((refused, make)) = &self.refuse_open
                    && refused.contains(&index)
                {
                    if let Some(mut gate) = fault_gate {
                        // A closed gate channel reads as open.
                        let _ = gate.wait_for(|open| *open).await;
                    }
                    return Err(make());
                }
                if let Some((blocks, make)) = &self.refuse_blocks {
                    let block_bytes = decdn_protocol::discovery_block_bytes();
                    let first = range.fetch_start() / block_bytes;
                    let last = range.fetch_end().saturating_sub(1) / block_bytes;
                    if blocks
                        .iter()
                        .any(|&b| (first..=last).contains(&u64::from(b)))
                    {
                        return Err(make());
                    }
                }
                // The real open checks the size proof before it returns a
                // header; a size the blob's proof does not prove fails here.
                let total = self.total_bytes();
                let tail_start = usize::try_from(decdn_bao_range::size_proof_tail_start(total))?;
                let proof = decdn_bao_range::encode_size_proof(
                    self.root,
                    total,
                    &self.outboard,
                    self.blob.get(tail_start..).unwrap_or_default(),
                )?;
                // A source that states another size sends this proof under it.
                let stated = self.signed_size.unwrap_or(total);
                let size_proof = decdn_protocol::SizeProof::new(stated, proof.to_vec())?;
                crate::check_size_proof(self.root, &size_proof)?;
                // Serve the request clamped to this blob's end, as a node
                // does: the requester's range may be aligned under another
                // size than this blob's.
                let served = decdn_bao_range::align_range_clamped(
                    range.fetch_start(),
                    range.fetch_len(),
                    self.total_bytes(),
                )?;
                let mut wire = self.wire_for(&served)?;
                let mut fault = None;
                if let Some((after, make)) = &self.fault
                    && index >= self.fault_from
                    && *after < wire.len()
                    && self.faults_left.as_ref().is_none_or(|left| {
                        left.try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                            .is_ok()
                    })
                {
                    wire = wire.slice(..*after);
                    fault = Some(make());
                }
                let fault_gate = fault.as_ref().and(fault_gate);
                let header = UpstreamPullHeader {
                    total_bytes: total,
                    size_proof: Some(size_proof),
                    rate_per_mb: SCRIPTED_RATE_PER_MB,
                    interval_bytes: SCRIPTED_INTERVAL_BYTES,
                    origin_attestation: None,
                    // No real network round trip in this scripted double.
                };
                // Wire bytes this leg will drain (post-fault-truncation). `finish`
                // is reached only on a CLEAN drain (the driver skips it on an
                // `ingest_stream` fault), so on the paying path this is the full
                // range's wire — the exact delta an accepted voucher would cover.
                let wire_len = wire.len() as u64;
                Ok((
                    header,
                    ScriptedReader {
                        wire,
                        fault,
                        leg,
                        wire_len,
                        delivered: Arc::clone(&self.delivered),
                        gate: self.gate.clone(),
                        fault_gate,
                        first_read_stall: self.first_read_stall,
                        stall_after: self.stall_after,
                        read_so_far: 0,
                        read_delay: self.read_delay,
                        slows: self.slows,
                        narrowed: false,
                    },
                ))
            })
        }

        fn finish(&self, reader: Self::Reader) -> SourceFuture<'_, VoucherProgress> {
            // A narrowed reader served a prefix of its range: it stops there.
            if reader.narrowed {
                return self.stop(reader);
            }
            Box::pin(async move {
                // Hold the completed-but-unpaid range open (delivered, `fill_gap`
                // not yet returned) so a peer can steal it while it is present.
                if let Some(stall) = self.finish_stall {
                    tokio::time::sleep(stall).await;
                }
                let wire = reader.wire_len;
                self.settle(&reader, wire).await
            })
        }

        fn stop(&self, reader: Self::Reader) -> SourceFuture<'_, VoucherProgress> {
            Box::pin(async move {
                self.stops.fetch_add(1, Ordering::SeqCst);
                // The mock bills a stopped pull for the wire it delivered.
                let wire = reader.wire_len.saturating_sub(reader.wire.len() as u64);
                self.settle(&reader, wire).await
            })
        }

        fn max_blob_size_bytes(&self) -> u64 {
            self.max_blob_size
        }

        fn narrow(&self, reader: &mut Self::Reader, _range: &AlignedRange) -> bool {
            reader.narrowed = true;
            true
        }

        // The mock pays nothing ahead: it records the call alone.
        fn stop_at(
            &self,
            _reader: &mut Self::Reader,
            end: Arc<std::sync::atomic::AtomicU64>,
            range: &AlignedRange,
            total_bytes: u64,
        ) {
            if let Ok(mut calls) = self.stop_ats.lock() {
                calls.push((range.fetch_start(), range.fetch_end(), total_bytes, end));
            }
        }
    }

    /// One [`ScriptedSource`] `stop_at` call: `(fetch_start, fetch_end,
    /// total_bytes, end)`.
    pub(crate) type StopAtCall = (u64, u64, u64, Arc<std::sync::atomic::AtomicU64>);

    /// The reader a [`ScriptedSource`] yields: a fixed wire buffer, optionally
    /// holding a parked typed fault. Mirrors the production `PullReader`'s two
    /// behaviours the decode loop depends on — feed bytes, then reveal the fault.
    #[derive(Debug)]
    pub struct ScriptedReader {
        wire: Bytes,
        fault: Option<anyhow::Error>,
        /// This leg's index in its source's timeline, stamped when it finishes.
        leg: Option<usize>,
        /// Waited on before the first read (see `ScriptedSource::gated_on`);
        /// `None` once passed.
        gate: Option<tokio::sync::watch::Receiver<bool>>,
        /// Waited on by the first read the remaining wire cannot fill, so the
        /// parked fault is revealed only once it reads `true` (see
        /// `ScriptedSource::holding_fault`); `None` once passed.
        fault_gate: Option<tokio::sync::watch::Receiver<bool>>,
        /// The wire byte count this reader was handed (before consumption), used by
        /// `ScriptedSource`'s [`BlobSource::finish`](crate::BlobSource::finish) to advance a paying ledger by
        /// this leg's spend. A stopped pull pays for this less the unread wire.
        wire_len: u64,
        /// Shared with the parent [`ScriptedSource`]: bumped by the bytes each
        /// `read_bytes` actually yields, so a mid-stream drop stops counting the
        /// instant it happens.
        delivered: Arc<AtomicU64>,
        /// A one-time stall consumed on the first `read_bytes` (see
        /// `ScriptedSource::slow_to_start`); `None` after it fires once.
        first_read_stall: Option<Duration>,
        /// Wedge this reader once it has delivered the byte threshold (see
        /// [`ScriptedSource::stall_after`]); `None` after it fires once.
        stall_after: Option<(u64, Duration)>,
        /// Wire bytes this reader has yielded so far, against `stall_after`'s
        /// threshold.
        read_so_far: u64,
        /// See `ScriptedSource::throttled`.
        read_delay: Option<Duration>,
        /// See `ScriptedSource::slowing_after`.
        slows: Option<(u64, Duration)>,
        /// The reader serves a prefix of its range alone
        /// ([`BlobSource::narrow`](crate::BlobSource::narrow)): `finish` stops it.
        narrowed: bool,
    }

    impl ScriptedReader {
        /// Wait until the fault gate reads `true`, once (see `fault_gate`).
        async fn pass_fault_gate(&mut self) {
            if let Some(mut gate) = self.fault_gate.take() {
                // A closed gate channel reads as open.
                let _ = gate.wait_for(|open| *open).await;
            }
        }
    }

    impl iroh_io::AsyncStreamReader for ScriptedReader {
        async fn read_bytes(&mut self, len: usize) -> std::io::Result<Bytes> {
            // A slow-to-start peer: sleep once before the first byte so a fast
            // peer reliably wins the race, finishes its own segment, and steals
            // this reader's tail — the deterministic steal trigger. The steal
            // lowers this reader's end, so it then delivers up to the split.
            if let Some(mut gate) = self.gate.take() {
                // A closed gate channel reads as open.
                let _ = gate.wait_for(|open| *open).await;
            }
            if let Some(stall) = self.first_read_stall.take() {
                tokio::time::sleep(stall).await;
            }
            let delay = match self.slows {
                Some((after, slow)) if self.delivered.load(Ordering::SeqCst) >= after => Some(slow),
                _ => self.read_delay,
            };
            if let Some(delay) = delay {
                tokio::time::sleep(delay).await;
            }
            // A source that delivered a prefix and then wedged: it holds the
            // connection open, returns no error, and simply stops. Only the
            // progress-relative watchdog can end this.
            if let Some((after, stall)) = self.stall_after
                && self.read_so_far >= after
            {
                self.stall_after = None;
                tokio::time::sleep(stall).await;
            }
            // Model a real network read's yield point. A synchronous in-memory
            // reader never pends, so under the cooperative single-thread runtime
            // the first-polled multi-source worker would drain every segment
            // before a peer worker is ever polled — starving the fan-out. One
            // yield per read lets concurrent workers interleave, exactly as I/O
            // waits would. Behavior-neutral for the single-source driver tests
            // (a yield only reschedules the same task).
            tokio::task::yield_now().await;
            if self.wire.len() < len {
                self.pass_fault_gate().await;
            }
            let take = self.wire.len().min(len);
            let chunk = self.wire.split_to(take);
            self.delivered
                .fetch_add(chunk.len() as u64, Ordering::SeqCst);
            self.read_so_far = self.read_so_far.saturating_add(chunk.len() as u64);
            Ok(chunk)
        }

        async fn read<const L: usize>(&mut self) -> std::io::Result<[u8; L]> {
            if self.wire.len() < L {
                self.pass_fault_gate().await;
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "scripted reader exhausted before a fixed-size bao read",
                ));
            }
            let got = self.wire.split_to(L);
            let mut out = [0u8; L];
            out.copy_from_slice(&got);
            Ok(out)
        }
    }

    impl StashedFault for ScriptedReader {
        fn take_fault(&mut self) -> Option<anyhow::Error> {
            self.fault.take()
        }
    }

    /// A fake [`Funder`](super::Funder): records the `remaining` deposit of each
    /// recovery step and answers with scripted [`Recovery`] outcomes, so the
    /// funding recovery step is testable without a chain handle.
    #[derive(Debug)]
    pub struct FakeFunder {
        /// The outcomes still to answer, in order. The last one repeats.
        script: Mutex<Vec<Recovery>>,
        calls: Mutex<Vec<U256>>,
        pool_spent: Option<U256>,
    }

    impl FakeFunder {
        /// A funder whose every recovery step returns `outcome`.
        #[must_use]
        pub fn new(outcome: Recovery) -> Self {
            Self::scripted(vec![outcome])
        }

        /// A funder that answers its recovery steps with `outcomes` in order,
        /// then repeats the last one. An empty script answers
        /// [`Recovery::Unavailable`].
        #[must_use]
        pub fn scripted(outcomes: Vec<Recovery>) -> Self {
            let mut script = outcomes;
            script.reverse();
            Self {
                script: Mutex::new(script),
                calls: Mutex::new(Vec::new()),
                pool_spent: None,
            }
        }

        /// This funder, reporting `spent` as the pool's spend across every
        /// lane ([`Funder::pool_spent`](super::Funder::pool_spent)).
        #[must_use]
        pub const fn with_pool_spent(mut self, spent: U256) -> Self {
            self.pool_spent = Some(spent);
            self
        }

        /// The `remaining` deposits passed to
        /// [`Funder::recover`](super::Funder::recover), in call order.
        #[must_use]
        pub fn calls(&self) -> Vec<U256> {
            self.calls.lock().map_or_default(|c| c.clone())
        }
    }

    impl super::Funder for FakeFunder {
        fn recover(&self, remaining: U256) -> SourceFuture<'_, Recovery> {
            Box::pin(async move {
                if let Ok(mut calls) = self.calls.lock() {
                    calls.push(remaining);
                }
                let outcome = match self.script.lock() {
                    Ok(mut script) if script.len() > 1 => script.pop(),
                    Ok(script) => script.last().cloned(),
                    Err(_) => None,
                };
                Ok(outcome.unwrap_or(Recovery::Unavailable))
            })
        }

        fn pool_spent(&self) -> Option<U256> {
            self.pool_spent
        }
    }
}

#[cfg(any(test, feature = "test-util"))]
pub use doubles::{FakeFunder, ScriptedReader, ScriptedSource};

#[cfg(test)]
pub(crate) use doubles::ctx_with;

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::cast_possible_truncation)] // tests
mod tests;
