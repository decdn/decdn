//! `TimedSource` — a [`BlobSource`] wrapper that records each paid pull leg's
//! time to first byte into `decdn_node_pull_first_byte_seconds`.
//!
//! The clock of a leg starts before the wrapped source opens its pull, so the
//! window includes a dial when the node has no warm connection to the peer. The
//! clock stops on the first read that returns bao bytes. A leg that reads no
//! bytes records nothing.
//!
//! A drive can adopt a pull that a header handshake opened before the drive
//! started (see [`decdn_client::PrimedSource`]). The adopting `open` returns at
//! once, so a clock started there reads only the time since adoption. The
//! handshake site therefore opens its pull through [`timed_open`], which starts
//! the clock before the handshake. `PrimedSource<TimedSource<_>>` accepts only a
//! [`TimedReader`], and [`timed_open`] is the only way to build one, so every
//! handshake site times from before its own open.

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Instant;

use bytes::Bytes;
use decdn_bao_range::AlignedRange;
use decdn_client::sink::StashedFault;
use decdn_client::source::SourceFuture;
use decdn_client::{BlobSource, UpstreamPullHeader, VoucherProgress};

use crate::attestations::Attestations;
use crate::metrics::Metrics;

/// The refusal of a leg an upstream served with no valid origin attestation,
/// while this node holds no live one of its own for the hash (ADR 005 § Serving
/// rule). It states what this node reads from its seat set, not whether the peer
/// is reachable, so it is this node's policy refusing the offer
/// ([`decdn_client::Cause::OfferRefused`]): the pair is suppressed briefly and
/// the peer's reputation is not scored.
pub(crate) const UPSTREAM_UNATTESTED: decdn_client::OfferRefused =
    decdn_client::OfferRefused("upstream served without a valid origin attestation");

/// Drive `open` to its header and wrap its reader in a [`TimedReader`] whose
/// clock starts before `open` is first polled.
///
/// An open future does no work until it is polled, so the clock starts before
/// the dial and the request.
///
/// # Errors
///
/// The error of `open`, unchanged.
pub(crate) async fn timed_open<R>(
    open: impl Future<Output = anyhow::Result<(UpstreamPullHeader, R)>>,
    metrics: Arc<Metrics>,
) -> anyhow::Result<(UpstreamPullHeader, TimedReader<R>)> {
    let opened_at = Instant::now();
    let (header, reader) = open.await?;
    Ok((header, TimedReader::new(reader, opened_at, metrics)))
}

/// A [`BlobSource`] that wraps each reader of `S` in a [`TimedReader`] whose
/// clock starts before `S` opens the pull. Each leg's upstream also offers an
/// origin attestation for the hash, which this keeps when it is valid; a leg
/// whose upstream offers no valid one, while the node holds none, fails to
/// open (ADR 022 § Origin Attestation).
pub(crate) struct TimedSource<S> {
    inner: S,
    metrics: Arc<Metrics>,
    attestations: Option<Arc<Attestations>>,
    /// The span each open runs in, so the open's own spans nest under it.
    span: tracing::Span,
}

impl<S> TimedSource<S> {
    /// Wrap `inner`. The legs it opens record into `metrics` and offer their
    /// attestations to `attestations`.
    pub(crate) const fn new(
        inner: S,
        metrics: Arc<Metrics>,
        attestations: Option<Arc<Attestations>>,
    ) -> Self {
        Self {
            inner,
            metrics,
            attestations,
            span: tracing::Span::none(),
        }
    }

    /// The same source, opening each leg inside `span`.
    #[must_use]
    pub(crate) fn in_span(mut self, span: tracing::Span) -> Self {
        self.span = span;
        self
    }
}

impl<S: BlobSource> BlobSource for TimedSource<S> {
    type Reader = TimedReader<S::Reader>;

    fn open(
        &self,
        hash: [u8; 32],
        range: AlignedRange,
    ) -> SourceFuture<'_, (UpstreamPullHeader, Self::Reader)> {
        let open = async move {
            let opened =
                timed_open(self.inner.open(hash, range), Arc::clone(&self.metrics)).await?;
            if let Some(attestations) = &self.attestations
                && !attestations.keep_offered(hash, opened.0.origin_attestation.as_ref())
            {
                return Err(UPSTREAM_UNATTESTED.into());
            }
            Ok(opened)
        };
        Box::pin(tracing::Instrument::instrument(open, self.span.clone()))
    }

    fn finish(&self, reader: Self::Reader) -> SourceFuture<'_, VoucherProgress> {
        self.inner.finish(reader.inner)
    }

    fn stop(&self, reader: Self::Reader) -> SourceFuture<'_, VoucherProgress> {
        self.inner.stop(reader.inner)
    }

    fn max_blob_size_bytes(&self) -> u64 {
        self.inner.max_blob_size_bytes()
    }

    fn narrow(&self, reader: &mut Self::Reader, range: &AlignedRange) -> bool {
        self.inner.narrow(&mut reader.inner, range)
    }

    fn stop_at(
        &self,
        reader: &mut Self::Reader,
        end: Arc<AtomicU64>,
        range: &AlignedRange,
        total_bytes: u64,
    ) {
        self.inner
            .stop_at(&mut reader.inner, end, range, total_bytes);
    }

    fn is_current(&self, reader: &Self::Reader) -> bool {
        self.inner.is_current(&reader.inner)
    }
}

/// A pull-leg reader that records the time from the start of its open to its
/// first bao bytes, once. Built only by [`timed_open`].
pub(crate) struct TimedReader<R> {
    inner: R,
    /// The instant the open started, until the first bytes consume it.
    opened_at: Option<Instant>,
    metrics: Arc<Metrics>,
}

impl<R> TimedReader<R> {
    /// Wrap `inner`, a reader whose open started at `opened_at`.
    const fn new(inner: R, opened_at: Instant, metrics: Arc<Metrics>) -> Self {
        Self {
            inner,
            opened_at: Some(opened_at),
            metrics,
        }
    }

    /// Record the first byte, if this leg has not recorded yet.
    fn first_bytes(&mut self) {
        if let Some(opened_at) = self.opened_at.take() {
            self.metrics.node_pull_first_byte(opened_at.elapsed());
        }
    }
}

impl<R: iroh_io::AsyncStreamReader> iroh_io::AsyncStreamReader for TimedReader<R> {
    async fn read_bytes(&mut self, len: usize) -> std::io::Result<Bytes> {
        let bytes = self.inner.read_bytes(len).await?;
        if !bytes.is_empty() {
            self.first_bytes();
        }
        Ok(bytes)
    }

    async fn read<const L: usize>(&mut self) -> std::io::Result<[u8; L]> {
        let bytes = self.inner.read::<L>().await?;
        if L > 0 {
            self.first_bytes();
        }
        Ok(bytes)
    }
}

impl<R: StashedFault> StashedFault for TimedReader<R> {
    fn take_fault(&mut self) -> Option<anyhow::Error> {
        self.inner.take_fault()
    }

    fn note_failed_delivery(&mut self) {
        self.inner.note_failed_delivery();
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests;
