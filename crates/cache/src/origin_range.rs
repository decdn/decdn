//! Windowed origin range pulls (#2065): the requested span of a source path is
//! fetched in bounded windows of [`RANGE_PULL_WINDOW_BYTES`] against the
//! outboard behind the blob's `.meta` header, which the engine caches per
//! hash, so a range pull holds `O(window + outboard)` bytes whatever its
//! length. Each origin read runs under a time budget (see
//! [`crate::CacheEngine::set_origin_read_budget`]).
//!
//! [`crate::CacheEngine::origin_range_wire`] (the own-origin serve-miss spine's
//! pull leg) builds on the `OriginRangeCursor` here. It needs ONE coherent
//! header-less wire for the whole draw — joined per-window encodings would
//! repeat the shared parent nodes — so it runs a single
//! [`bao_tree::io::fsm::encode_ranges_validated`] over an `OriginWindowReader`
//! that pulls the cursor's windows in order, and streams the output through a
//! bounded channel ([`OriginRangeWire`]).

use std::any::Any;
use std::future::Future;
use std::io;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use bao_tree::io::EncodeError;
use bao_tree::io::fsm::encode_ranges_validated;
use bao_tree::io::outboard::PreOrderMemOutboard;
use bao_tree::{BaoTree, ChunkRanges};
use bytes::{Bytes, BytesMut};
use futures_util::FutureExt;
use iroh_blobs::Hash;
use iroh_io::{AsyncSliceReader, AsyncStreamWriter};
use tokio::sync::{OwnedSemaphorePermit, mpsc};
use tokio_util::task::AbortOnDropHandle;

use crate::error::{CacheError, CacheResult, OriginPullError};
use crate::metrics::CacheMetrics;
use crate::origin::{Origin, OriginKind, OriginRangeFetch, OriginRangeRequest};
use crate::outboard_cache::OutboardCache;
use crate::retry::{Deadline, ReadFailure, ReadGuard};

/// The time budget for one origin read of the range-pull path — an outboard
/// fetch or one data window. A read of `len` bytes gets
/// `head_start + len / min_bps`, so the budget scales with the read and never
/// caps the blob size (see [`crate::CacheEngine::set_origin_read_budget`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct OriginReadBudget {
    /// Fixed allowance for the connection and the first byte.
    pub(crate) head_start: Duration,
    /// Average throughput, in bytes per second, the rest of the read must
    /// sustain. Never zero.
    pub(crate) min_bps: u64,
}

impl OriginReadBudget {
    /// The budget for a read of `len` bytes.
    pub(crate) fn for_len(self, len: u64) -> Duration {
        let nanos = (u128::from(len) * 1_000_000_000).div_ceil(u128::from(self.min_bps.max(1)));
        self.head_start.saturating_add(Duration::from_nanos(
            u64::try_from(nanos).unwrap_or(u64::MAX),
        ))
    }
}
use crate::range_pull::{AlignedRange, IROH_BLOCK_SIZE};

/// Largest data span one [`Origin::read_range`] call of a source fetches. A multiple
/// of the 16 KiB chunk group, and windows start on the group-aligned
/// `fetch_start`, so no bao leaf straddles two windows. A range pull holds about
/// two windows (the fetched span and its encoding) plus the outboard, whatever
/// the requested length.
pub const RANGE_PULL_WINDOW_BYTES: u64 = 4 * 1024 * 1024;

/// [`crate::CacheEngine::origin_range_wire`] draws that run at once. A caller
/// past the bound waits for a permit: the ranged draw is the only way a node
/// serves its own origin.
pub const MAX_CONCURRENT_RANGE_PULLS: usize = 4;

/// How long a draw waits on a full [`MAX_CONCURRENT_RANGE_PULLS`] pool before it
/// logs a warning. It keeps waiting after the warning.
pub(crate) const RANGE_PULL_PERMIT_WARN_AFTER: Duration = Duration::from_secs(10);

/// Encoded chunks the origin-range encoder buffers ahead of its consumer before it
/// parks. The encoder writes one parent pair or one chunk group per item, so the
/// channel holds at most this many chunk groups.
const WIRE_CHANNEL_CAP: usize = 8;

/// Run one origin `read` of `len` bytes of `hash`'s range-pull path under
/// `guard` (the origin's breaker and retry policy) and `budget`. The budget
/// covers the read and every retry ([`ReadGuard::run`]). A read past its
/// budget is an origin transport fault ([`CacheError::OriginError`]), so the
/// caller advances the origin chain or fails the fill as for any other
/// transport fault; it also bumps `origin_range_timeouts` and counts against
/// the breaker. `None` runs the read unbounded.
///
/// # Errors
///
/// [`CacheError::OriginError`] when the origin read fails, its breaker is
/// open, or it does not finish within its budget.
pub(crate) async fn guarded_origin_read<T, F, Fut>(
    guard: &ReadGuard,
    budget: Option<OriginReadBudget>,
    len: u64,
    hash: Hash,
    what: &'static str,
    metrics: Option<&CacheMetrics>,
    read: F,
) -> CacheResult<T>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, OriginPullError>>,
{
    let limit = budget.map(|b| b.for_len(len));
    let deadline = limit.map(Deadline::charged_after);
    match guard.run(hash, deadline, read).await {
        Ok(value) => Ok(value),
        Err(ReadFailure::Origin(e)) => Err(CacheError::OriginError {
            hash,
            source: e.into_inner(),
        }),
        Err(ReadFailure::Deadline { last }) => {
            if let Some(m) = metrics {
                m.origin_range_timeouts.inc();
            }
            let limit = limit.unwrap_or_default();
            let last = last.map_or_else(String::new, |e| format!("; the last attempt failed: {e}"));
            Err(CacheError::OriginError {
                hash,
                source: anyhow::anyhow!(
                    "origin {what} of {len} bytes took longer than its {limit:?} budget \
                     (cache.node_pull_stall_window_sec plus the size at \
                     cache.node_pull_min_throughput_bps){last}"
                ),
            })
        }
    }
}

/// The window spans `[start, end)` that cover an [`AlignedRange`], in order.
/// Each is at most [`RANGE_PULL_WINDOW_BYTES`] long and starts on a chunk-group
/// boundary. An empty range (the 0-byte blob) yields one empty span, so the
/// caller still imports its empty proof.
#[derive(Debug, Clone)]
pub(crate) struct WindowSpans {
    next: u64,
    end: u64,
    done: bool,
}

impl WindowSpans {
    pub(crate) const fn new(aligned: &AlignedRange) -> Self {
        Self {
            next: aligned.fetch_start(),
            end: aligned.fetch_end(),
            done: false,
        }
    }
}

impl Iterator for WindowSpans {
    type Item = (u64, u64);

    fn next(&mut self) -> Option<(u64, u64)> {
        if self.done {
            return None;
        }
        let start = self.next;
        let end = start.saturating_add(RANGE_PULL_WINDOW_BYTES).min(self.end);
        self.next = end;
        self.done = end >= self.end;
        Some((start, end))
    }
}

/// One window of an origin span: the still-UNVERIFIED bytes of `[start, end)`,
/// exactly `end - start` long.
#[derive(Debug)]
pub(crate) struct OriginWindow {
    pub(crate) start: u64,
    pub(crate) data: Bytes,
}

/// What an origin answered for one window. A wrong-length answer is kept apart
/// from a decline because the two are judged differently: a decline is an
/// origin fault ([`CacheError::OriginError`]), a wrong length cannot verify
/// ([`CacheError::VerifyFailed`]).
#[derive(Debug)]
pub(crate) enum WindowFetch {
    /// The origin served the window at its exact length.
    Window(OriginWindow),
    /// The origin has no data object for the window.
    Declined { start: u64, end: u64 },
    /// The origin served `got` bytes for the `[start, end)` window.
    WrongLength { start: u64, end: u64, got: usize },
}

/// One origin source serving the data of `hash`, walking the windows of the
/// span it was opened for, in order. The outboard is UNTRUSTED until a window
/// verifies against the root `H`.
pub(crate) struct OriginRangeCursor {
    origin: Arc<dyn Origin>,
    hash: Hash,
    /// The source path every window reads.
    key: String,
    outboard: Bytes,
    /// Time budget for each window fetch; `None` is unbounded.
    budget: Option<OriginReadBudget>,
    /// The origin's breaker and the retry policy each window fetch runs
    /// under.
    guard: ReadGuard,
    metrics: Option<Arc<CacheMetrics>>,
    spans: WindowSpans,
    /// The first window, fetched by [`Self::open`] and not yet handed out.
    pending: Option<WindowFetch>,
}

impl OriginRangeCursor {
    /// Open a cursor on the source `key` of `origin` for `aligned` against the
    /// already-read `outboard`, and fetch the first window. `Ok(None)` when
    /// the source is missing, so the caller can try the next source or root
    /// before it commits to this one. Each window fetch runs under `budget`
    /// and under `guard`, which retries a transient fault within the budget
    /// ([`guarded_origin_read`]).
    ///
    /// Meters every fetched window as `pull_through_bytes`. The outboard read
    /// is metered where it happens, in the engine's outboard fetch.
    ///
    /// # Errors
    ///
    /// [`CacheError::OriginError`] for an origin transport fault or a window
    /// fetch past its budget.
    #[allow(clippy::too_many_arguments)] // one per cursor part
    pub(crate) async fn open(
        origin: Arc<dyn Origin>,
        hash: Hash,
        key: String,
        aligned: &AlignedRange,
        outboard: Bytes,
        budget: Option<OriginReadBudget>,
        guard: ReadGuard,
        metrics: Option<Arc<CacheMetrics>>,
    ) -> CacheResult<Option<Self>> {
        let mut cursor = Self {
            origin,
            hash,
            key,
            outboard,
            budget,
            guard,
            metrics,
            spans: WindowSpans::new(aligned),
            pending: None,
        };
        match cursor.fetch_next().await? {
            None | Some(WindowFetch::Declined { .. }) => Ok(None),
            Some(first) => {
                cursor.pending = Some(first);
                Ok(Some(cursor))
            }
        }
    }

    /// The untrusted pre-order outboard this cursor was opened with.
    pub(crate) fn outboard(&self) -> Bytes {
        self.outboard.clone()
    }

    /// The kind of origin this cursor reads from.
    pub(crate) fn origin_kind(&self) -> OriginKind {
        self.origin.kind()
    }

    /// Whether the origin answered the first window with the wrong length.
    pub(crate) const fn first_is_wrong_length(&self) -> bool {
        matches!(self.pending, Some(WindowFetch::WrongLength { .. }))
    }

    /// Whether the first chunk group of the first window verifies against
    /// `H` through the cursor's outboard, for a `blob_size`-byte blob. One
    /// chunk-group verify, CPU only: a source whose first chunk group changed
    /// since it was indexed fails here, so the caller tries the next source
    /// before it commits. A change past the first chunk group passes here and
    /// faults the draw.
    pub(crate) fn first_window_verifies(&self, blob_size: u64) -> bool {
        match &self.pending {
            Some(WindowFetch::Window(w)) => decdn_bao_range::first_group_verifies(
                *self.hash.as_bytes(),
                blob_size,
                self.outboard.clone(),
                w.start,
                &w.data,
            ),
            _ => false,
        }
    }

    /// The next window of the span, in order. `Ok(None)` once every window has
    /// been handed out.
    ///
    /// # Errors
    ///
    /// [`CacheError::OriginError`] for an origin transport fault.
    pub(crate) async fn next_window(&mut self) -> CacheResult<Option<WindowFetch>> {
        if let Some(first) = self.pending.take() {
            return Ok(Some(first));
        }
        self.fetch_next().await
    }

    async fn fetch_next(&mut self) -> CacheResult<Option<WindowFetch>> {
        let Some((start, end)) = self.spans.next() else {
            return Ok(None);
        };
        let req = OriginRangeRequest {
            fetch_start: start,
            fetch_end: end,
        };
        let data = match guarded_origin_read(
            &self.guard,
            self.budget,
            end - start,
            self.hash,
            "range window fetch",
            self.metrics.as_deref(),
            || self.origin.read_range(&self.key, req),
        )
        .await?
        {
            OriginRangeFetch::Ranged { data } => data,
            OriginRangeFetch::NotFound => {
                return Ok(Some(WindowFetch::Declined { start, end }));
            }
        };
        if let Some(m) = &self.metrics {
            m.pull_through_bytes
                .inc_by(u64::try_from(data.len()).unwrap_or(u64::MAX));
        }
        if u64::try_from(data.len()).ok() != Some(end - start) {
            return Ok(Some(WindowFetch::WrongLength {
                start,
                end,
                got: data.len(),
            }));
        }
        Ok(Some(WindowFetch::Window(OriginWindow { start, data })))
    }
}

/// The typed fault an origin-range encode stopped on, shared between the encode task
/// and its data reader. Only [`park_fault`] writes it; only
/// [`OriginRangeWire::next_chunk`] reads it.
type FaultSlot = Arc<Mutex<Option<CacheError>>>;

/// Record `fault` unless a fault is already parked: the first fault is the
/// most specific (the reader parks the typed cause before the encoder sees a
/// generic read error), so it wins.
fn park_fault(slot: &FaultSlot, fault: CacheError) {
    let mut guard = slot.lock().unwrap_or_else(PoisonError::into_inner);
    if guard.is_none() {
        *guard = Some(fault);
    }
}

/// Log a caught encode panic as the code bug it is and park it as a
/// [`CacheError::Internal`] that carries the panic's message, so it never reads
/// as an origin or store fault.
fn park_panic(slot: &FaultSlot, hash: Hash, kind: OriginKind, payload: &(dyn Any + Send)) {
    let msg = payload
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("non-string panic payload");
    tracing::error!(
        %hash,
        ?kind,
        panic = msg,
        "origin range encode panicked; internal fault (code bug), not an origin fault",
    );
    park_fault(
        slot,
        CacheError::Internal(anyhow::anyhow!(
            "origin range encode for {hash} panicked: {msg}"
        )),
    );
}

/// A fault in this module's own window bookkeeping, not the origin's. Logged
/// and reported as a local fault so it never blames the operator's origin.
fn internal_fault(hash: Hash, what: &str) -> CacheError {
    tracing::error!(%hash, what, "origin range reader invariant broken");
    CacheError::Internal(anyhow::anyhow!(
        "origin range reader invariant broken for {hash}: {what}"
    ))
}

/// An [`AsyncSliceReader`] over one origin's span that holds one window at a
/// time and pulls the cursor's next window when a read passes the held one. The
/// encoder reads the range front to back, so each window is fetched once.
///
/// A failed read parks its typed cause first:
/// - a window the origin declines, or an origin transport fault →
///   [`CacheError::OriginError`];
/// - a window of the wrong length → [`CacheError::VerifyFailed`];
/// - a read this reader cannot place (backward, or past the span) →
///   [`CacheError::Store`], a local fault.
pub(crate) struct OriginWindowReader {
    cursor: OriginRangeCursor,
    blob_size: u64,
    fetch_end: u64,
    window_start: u64,
    window: Bytes,
    fault: FaultSlot,
}

impl OriginWindowReader {
    const fn new(cursor: OriginRangeCursor, aligned: &AlignedRange, fault: FaultSlot) -> Self {
        Self {
            cursor,
            blob_size: aligned.blob_size(),
            fetch_end: aligned.fetch_end(),
            window_start: aligned.fetch_start(),
            window: Bytes::new(),
            fault,
        }
    }

    fn window_end(&self) -> u64 {
        self.window_start
            .saturating_add(u64::try_from(self.window.len()).unwrap_or(u64::MAX))
    }

    fn fail(&self, fault: CacheError) -> io::Error {
        let msg = fault.display_chain().to_string();
        park_fault(&self.fault, fault);
        io::Error::other(msg)
    }

    /// Replace the held window with the cursor's next one.
    async fn load_next(&mut self) -> io::Result<()> {
        let hash = self.cursor.hash;
        // Release the old window before fetching the next one.
        self.window = Bytes::new();
        match self.cursor.next_window().await {
            Ok(Some(WindowFetch::Window(w))) if !w.data.is_empty() => {
                self.window_start = w.start;
                self.window = w.data;
                Ok(())
            }
            Ok(Some(WindowFetch::Window(_)) | None) => Err(self.fail(internal_fault(
                hash,
                "read past the last window of the span",
            ))),
            Ok(Some(WindowFetch::Declined { start, end })) => {
                tracing::warn!(
                    %hash,
                    kind = ?self.cursor.origin_kind(),
                    window_start = start,
                    window_end = end,
                    "own origin stopped serving the range mid-stream",
                );
                Err(self.fail(CacheError::OriginError {
                    hash,
                    source: anyhow::anyhow!(
                        "origin stopped serving range [{start}, {end}) of {hash} mid-stream"
                    ),
                }))
            }
            Ok(Some(WindowFetch::WrongLength { start, end, got })) => {
                tracing::warn!(
                    %hash,
                    kind = ?self.cursor.origin_kind(),
                    window_start = start,
                    window_end = end,
                    got,
                    "own origin served a wrong-length range window; hard local-origin fault \
                     (no degrade — committed to serving under H)",
                );
                Err(self.fail(CacheError::VerifyFailed { expected: hash }))
            }
            Err(e) => {
                tracing::warn!(
                    %hash,
                    kind = ?self.cursor.origin_kind(),
                    error = %e.display_chain(),
                    "own origin range window fetch failed mid-stream",
                );
                Err(self.fail(e))
            }
        }
    }
}

impl AsyncSliceReader for OriginWindowReader {
    async fn read_at(&mut self, offset: u64, len: usize) -> io::Result<Bytes> {
        let end = offset
            .saturating_add(u64::try_from(len).unwrap_or(u64::MAX))
            .min(self.fetch_end);
        if offset < self.window_start {
            return Err(self.fail(internal_fault(
                self.cursor.hash,
                "backward read before the held window",
            )));
        }
        let mut out: Option<BytesMut> = None;
        let mut pos = offset;
        while pos < end {
            while pos >= self.window_end() {
                self.load_next().await?;
            }
            let rel = usize::try_from(pos - self.window_start).unwrap_or(usize::MAX);
            let take_end = end.min(self.window_end());
            let take = usize::try_from(take_end - pos).unwrap_or(usize::MAX);
            let Some(slice) = self.window.get(rel..rel.saturating_add(take)) else {
                return Err(self.fail(internal_fault(
                    self.cursor.hash,
                    "held window shorter than its span",
                )));
            };
            let piece = self.window.slice_ref(slice);
            pos = take_end;
            // A leaf never straddles windows (see `RANGE_PULL_WINDOW_BYTES`), so
            // a read returns a zero-copy slice of one window. The copying branch
            // is defensive: it keeps a straddling read correct, not fast.
            if pos >= end && out.is_none() {
                return Ok(piece);
            }
            out.get_or_insert_with(BytesMut::new)
                .extend_from_slice(&piece);
        }
        Ok(out.map(BytesMut::freeze).unwrap_or_default())
    }

    async fn size(&mut self) -> io::Result<u64> {
        Ok(self.blob_size)
    }
}

/// Pushes the encoder's output into the bounded channel [`OriginRangeWire`]
/// drains. A dropped receiver surfaces as a write error, ending the encode.
struct ChannelWriter {
    tx: mpsc::Sender<Bytes>,
}

impl AsyncStreamWriter for ChannelWriter {
    async fn write(&mut self, data: &[u8]) -> io::Result<()> {
        self.write_bytes(Bytes::copy_from_slice(data)).await
    }

    async fn write_bytes(&mut self, data: Bytes) -> io::Result<()> {
        if data.is_empty() {
            return Ok(());
        }
        self.tx
            .send(data)
            .await
            .map_err(|_| io::Error::other("origin range wire consumer dropped"))
    }

    async fn sync(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Parks an `OriginError` if the encode task is cancelled before it reaches its
/// verdict: an abort or a runtime shutdown drops it. A panic inside the encode
/// does not reach it, because the task catches the unwind and parks a
/// [`CacheError::Internal`]; a panic after the encode (in the verdict
/// classification) does. So the channel never closes on an unfinished wire
/// without a fault behind it.
struct UnfinishedGuard {
    slot: FaultSlot,
    hash: Hash,
    finished: bool,
}

impl UnfinishedGuard {
    /// Mark the encode as having reached its verdict; the drop then parks
    /// nothing.
    const fn disarm(&mut self) {
        self.finished = true;
    }
}

impl Drop for UnfinishedGuard {
    fn drop(&mut self) {
        if !self.finished {
            park_fault(
                &self.slot,
                CacheError::OriginError {
                    hash: self.hash,
                    source: anyhow::anyhow!(
                        "origin range encode for {} was cancelled, or panicked outside the encode, before completing",
                        self.hash
                    ),
                },
            );
        }
    }
}

/// The header-less interleaved bao wire (ADR 038) for one range of a blob,
/// verified against the root `H` and produced window by window out of an
/// origin. Returned by [`crate::CacheEngine::origin_range_wire`].
///
/// A background task runs the encode and holds a range-pull permit until it
/// ends. [`Self::next_chunk`] yields the wire in order, then either one
/// terminal `Err` or `None`:
/// - `Some(Err(_))` — the encode stopped: [`CacheError::VerifyFailed`] for a
///   window that fails verification against `H`, [`CacheError::OriginError`]
///   for an origin that stops serving or a task that is cancelled,
///   [`CacheError::Internal`] for a code bug: a reader invariant break, or a
///   panic in the encode, whose message the error carries. The wire is
///   incomplete.
/// - `None` with no `Err` before it — the encode completed; the wire is whole.
///
/// Dropping the wire aborts the encode and releases its permit.
pub struct OriginRangeWire {
    rx: mpsc::Receiver<Bytes>,
    fault: FaultSlot,
    ended: bool,
    /// Called once with the terminal fault, before [`Self::next_chunk`]
    /// yields it ([`Self::on_fault`]).
    on_fault: Option<FaultHook>,
    _task: AbortOnDropHandle<()>,
}

/// What [`OriginRangeWire::on_fault`] runs with the wire's terminal fault.
type FaultHook = Box<dyn FnOnce(&CacheError) + Send + Sync>;

impl std::fmt::Debug for OriginRangeWire {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OriginRangeWire")
            .field("ended", &self.ended)
            .finish_non_exhaustive()
    }
}

impl OriginRangeWire {
    /// Start the encode of `aligned` over `cursor`, whose first window has the
    /// right length (the caller advances the origin chain past one that does
    /// not). Checks the outboard length up front: a wrong length cannot verify,
    /// so it is [`CacheError::VerifyFailed`] at once, before any wire. A
    /// wrong-length outboard or a failed bao verification evicts the cursor's
    /// outboard from `outboards`, so the next draw reads it from the origin
    /// again instead of reusing a copy that may be the bad half.
    pub(crate) fn spawn(
        cursor: OriginRangeCursor,
        aligned: &AlignedRange,
        permit: OwnedSemaphorePermit,
        outboards: OutboardCache,
    ) -> CacheResult<Self> {
        let hash = cursor.hash;
        let kind = cursor.origin_kind();
        let tree = BaoTree::new(aligned.blob_size(), IROH_BLOCK_SIZE);
        let outboard = cursor.outboard();
        if u64::try_from(outboard.len()).ok() != Some(tree.outboard_size()) {
            tracing::warn!(
                %hash,
                ?kind,
                expected = tree.outboard_size(),
                got = outboard.len(),
                "outboard length does not match the blob size; hard local-origin fault \
                 (no degrade — committed to serving under H)",
            );
            outboards.evict_if_same(hash, &outboard);
            return Err(CacheError::VerifyFailed { expected: hash });
        }
        // `open_range_cursor` never hands out a cursor whose first window has
        // the wrong length: it advances the origin chain instead.
        debug_assert!(!cursor.first_is_wrong_length());
        // A verify fault does not say whether the outboard or the data was bad,
        // so the encode task evicts the outboard copy it used.
        let used_outboard = outboard.clone();
        let ob = PreOrderMemOutboard {
            root: bao_tree::blake3::Hash::from(*hash.as_bytes()),
            tree,
            data: outboard,
        };
        let ranges: ChunkRanges = aligned.chunk_ranges().clone();
        let fault: FaultSlot = Arc::new(Mutex::new(None));
        let reader = OriginWindowReader::new(cursor, aligned, Arc::clone(&fault));
        let (tx, rx) = mpsc::channel(WIRE_CHANNEL_CAP);
        let mut guard = UnfinishedGuard {
            slot: Arc::clone(&fault),
            hash,
            finished: false,
        };
        let task = tokio::spawn(async move {
            let _permit = permit;
            // `writer` owns the only sender. It lives outside the caught encode
            // and drops at the end of this block, after the verdict below is
            // parked, so the consumer never sees the channel close before the
            // fault is in place — after a panic too.
            let mut writer = ChannelWriter { tx };
            let mut reader = reader;
            let mut ob = ob;
            // The empty range (the 0-byte blob) has an empty wire. The async
            // encoder, unlike the sync one, does not short-circuit empty ranges
            // and trips a debug assertion walking them, so skip it.
            let encode = async {
                if ranges.is_empty() {
                    Ok(())
                } else {
                    encode_ranges_validated(&mut reader, &mut ob, ranges.as_ref(), &mut writer)
                        .await
                }
            };
            // A panic in the encoder or the reader is a code bug, not an origin
            // fault. Catch it so its message reaches the fault slot and the log
            // instead of dying with the task.
            let result = match AssertUnwindSafe(encode).catch_unwind().await {
                Ok(result) => result,
                Err(payload) => {
                    park_panic(&guard.slot, hash, kind, payload.as_ref());
                    // The verdict is parked; nothing is left to classify.
                    Ok(())
                }
            };
            match result {
                Ok(()) => {}
                Err(EncodeError::ParentHashMismatch(_) | EncodeError::LeafHashMismatch(_)) => {
                    tracing::warn!(
                        %hash,
                        ?kind,
                        "own origin served a range that failed bao verification against H; \
                         hard local-origin fault (no degrade — committed to serving under H)",
                    );
                    outboards.evict_if_same(hash, &used_outboard);
                    park_fault(&guard.slot, CacheError::VerifyFailed { expected: hash });
                }
                // A reader-side io error has already parked its typed cause, and
                // `park_fault` keeps it. A writer-side one (the consumer dropped
                // the wire) parks this generic fault, which nobody reads.
                Err(EncodeError::Io(e)) => park_fault(
                    &guard.slot,
                    CacheError::OriginError {
                        hash,
                        source: anyhow::Error::new(e).context("origin range encode failed"),
                    },
                ),
                Err(other) => park_fault(
                    &guard.slot,
                    CacheError::OriginError {
                        hash,
                        source: anyhow::anyhow!("origin range encode failed: {other}"),
                    },
                ),
            }
            guard.disarm();
            drop(writer);
        });
        Ok(Self {
            rx,
            fault,
            ended: false,
            on_fault: None,
            _task: AbortOnDropHandle::new(task),
        })
    }

    /// Run `hook` once with the terminal fault the encode stopped on, just
    /// before [`Self::next_chunk`] yields it. A wire that ends cleanly, or
    /// that is dropped before its end, never runs it.
    #[must_use]
    pub(crate) fn on_fault(
        mut self,
        hook: impl FnOnce(&CacheError) + Send + Sync + 'static,
    ) -> Self {
        self.on_fault = Some(Box::new(hook));
        self
    }

    /// The next chunk of wire, in order. After the last chunk it yields one
    /// `Some(Err(_))` if the encode stopped on a fault, and `None` otherwise
    /// (see the type docs). Every later call yields `None`.
    pub async fn next_chunk(&mut self) -> Option<CacheResult<Bytes>> {
        if self.ended {
            return None;
        }
        if let Some(chunk) = self.rx.recv().await {
            return Some(Ok(chunk));
        }
        self.ended = true;
        let fault = self
            .fault
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()?;
        if let Some(hook) = self.on_fault.take() {
            hook(&fault);
        }
        Some(Err(fault))
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::cast_possible_truncation,
    reason = "tests"
)]
mod tests;
