//! The `Streamer` consumption face (#1848): stream one blob's verified,
//! contiguous front to a consumer AS IT ARRIVES, paced by how fast the consumer
//! reads — a fetch-like, single-blob face (no chunk dedup, unlike the
//! `Downloader`).
//!
//! One engine, two faces: the `Streamer` is an OUTPUT + SCHEDULING adapter over
//! the same paid pull engine, not a second engine. It drives the fetch through
//! the multi-source core with a [`crate::pacer::WindowPacer`] whose window is the
//! caller's [`PullConfig::read_ahead_bytes`] and whose downstream frontier is the
//! CONSUMER'S read cursor. So the pull never runs more than the read-ahead bound
//! ahead of what the consumer has read — fetch (and pay for) a two-hour movie's
//! first `read_ahead_bytes` only, for a viewer who stops after five minutes.
//!
//! [`Streamer::open`] returns two halves. The [`StreamDrive`] is the fetch
//! itself; the caller polls it for the whole stream, independently of reads, so
//! an open paid leg keeps paying and draining while the consumer is slow or
//! paused (a leg left unpolled would miss its voucher deadlines and fault). The
//! window, not the reads, bounds how far it runs. [`VerifiedReader`] is the
//! [`tokio::io::AsyncRead`] the caller drains. Its cursor is clamped to the
//! store's verified contiguous frontier BY CONSTRUCTION: it only ever reads bytes
//! the engine has already bao-verified into the store, so a tampered chunk group
//! fails the pull and surfaces as a read error rather than ever reaching the
//! consumer.

use std::future::Future;
use std::io;
use std::marker::PhantomData;
use std::path::Path;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use anyhow::Context as _;
use bytes::Bytes;
use tokio::io::{AsyncRead, ReadBuf};
use tokio::sync::Notify;

use decdn_protocol::Coverage;

use crate::credential::CredentialSlot;
use crate::downloader::PullParts;
use crate::driver::{PacingWait, WaitReason};
use crate::health::PeerHealth;
use crate::ledgers::LaneLedgers;
use crate::pacer::{DownstreamFrontier, PULL_WINDOW_FLOOR, WindowPacer};
use crate::ranged_store::BlobDir;
use crate::recovery::RecoveryGate;
use crate::scheduler::{AcquireEnv, AcquireTarget, ConsumptionPacing, LaneLease, acquire};
use crate::sink::BlobCache;
use crate::source::Funder;
use crate::source_set::{Holder, SourceProvider, SourceSet};
use crate::stop::{ProgressClock, StopPolicy};
use crate::{ClientRangedStore, PoolContext, PoolLedger, PullConfig};

/// The most verified bytes one store read hands the reader. It bounds the
/// reader's buffer independently of the read-ahead window.
const MAX_READ_CHUNK: u64 = 1024 * 1024;

/// A fill store a [`Streamer`] writes and reads back at the same time: an
/// [`IngestStore`](crate::IngestStore) that also wakes a waiting reader when an ingest checkpoint
/// makes more verified bytes present.
#[doc(hidden)]
pub use decdn_bao_range::StreamStore;

impl StreamStore for ClientRangedStore {
    fn present_grew(&self) -> &Notify {
        Self::present_grew(self)
    }
}

/// Opens the fill store for each stream a [`Streamer`] opens.
#[doc(hidden)]
pub trait StreamStores {
    /// The store each stream fills.
    type Store: StreamStore;

    /// Open the store for `hash`, sized to the stream's proven size
    /// `total_bytes`. A store that already holds verified bytes of `hash`
    /// keeps them, and the stream fetches only what is missing. An
    /// implementation documents which calls share one store and whether two
    /// streams may fill it at the same time; where they may not, its caller
    /// keeps those streams apart.
    fn open(
        &self,
        hash: [u8; 32],
        total_bytes: u64,
    ) -> impl Future<Output = anyhow::Result<Self::Store>> + Send;
}

impl<T: StreamStores + Sync> StreamStores for &T {
    type Store = T::Store;

    fn open(
        &self,
        hash: [u8; 32],
        total_bytes: u64,
    ) -> impl Future<Output = anyhow::Result<Self::Store>> + Send {
        (**self).open(hash, total_bytes)
    }
}

/// The [`Streamer`]'s default fill stores: one iroh-blobs store in a scratch
/// directory, opened on the first stream, holding a [`ClientRangedStore`] per
/// blob.
///
/// The caller owns the directory and its cleanup. A streamed blob is not
/// kept, so a temporary directory is the usual choice. A blob's data grows to
/// the whole blob as the stream advances (a window's data is sparse outside
/// the window), so the directory needs room for all of it. Every call for one
/// hash returns a view of the same entry, so two concurrent streams of one
/// blob need two directories. One process holds the directory at a time.
#[derive(Debug)]
pub struct ScratchStores<'a> {
    scratch: &'a Path,
    dir: tokio::sync::OnceCell<BlobDir>,
}

impl<'a> ScratchStores<'a> {
    /// Fill stores in `scratch`.
    #[must_use]
    pub const fn new(scratch: &'a Path) -> Self {
        Self {
            scratch,
            dir: tokio::sync::OnceCell::const_new(),
        }
    }

    /// Stop the store and remove its directory, also what a failed open left.
    ///
    /// # Errors
    ///
    /// The directory cannot be removed.
    pub(crate) async fn remove(self) -> anyhow::Result<()> {
        match self.dir.into_inner() {
            Some(dir) => dir.remove().await,
            None => crate::ranged_store::remove_store_dir(self.scratch).await,
        }
    }
}

impl StreamStores for ScratchStores<'_> {
    type Store = ClientRangedStore;

    async fn open(&self, hash: [u8; 32], total_bytes: u64) -> anyhow::Result<ClientRangedStore> {
        let dir = self
            .dir
            .get_or_try_init(|| BlobDir::open(self.scratch))
            .await?;
        dir.blob(hash, total_bytes, None).await
    }
}

/// Shared between the drive future and the [`VerifiedReader`]: the fill store,
/// the consumer cursor, the drive's outcome, and the wake signals that pace one
/// against the other.
struct StreamState<S> {
    /// The bao-verifying fill store the drive future writes and the reader reads.
    store: S,
    /// Content bytes the CONSUMER has read, as a blob offset. It is the
    /// downstream frontier the [`WindowPacer`] gates the pull against, so the
    /// fetch stays within one read-ahead window of it.
    cursor: AtomicU64,
    /// The first byte of the window the stream hands out: `0` for the whole
    /// blob.
    start: u64,
    /// The byte the window ends before, or `None` for a tail that ends at the
    /// size a leg proves. The stream ends at the smaller of the two.
    end: Option<u64>,
    /// The caller's proven size, which the acquire loop records in the store
    /// ([`IngestStore::prove_size`](crate::IngestStore::prove_size)).
    size: crate::ProvenSize,
    /// Woken by the reader when `cursor` advances, so a pull parked on a full
    /// read-ahead window ([`PaceDecision::Wait`](crate::pacer::PaceDecision::Wait))
    /// re-decides.
    consumed: Notify,
    /// Woken by the drive when the verified frontier may have moved or the drive
    /// has ended, so a reader waiting for bytes re-reads the store.
    progressed: Notify,
    /// The drive's outcome: `None` while it runs, then its result. A drive
    /// dropped before it finishes records an error, so the reader never waits
    /// on a fetch that nobody polls.
    outcome: Mutex<Option<Result<(), Arc<anyhow::Error>>>>,
}

impl<S> StreamState<S> {
    /// Record the drive's outcome once (the first record wins) and wake the reader.
    /// The slot is a plain `Option`, so a poisoned lock still holds consistent data
    /// and the result is recorded through it.
    fn finish(&self, result: anyhow::Result<()>) {
        {
            let mut slot = self
                .outcome
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if slot.is_none() {
                *slot = Some(result.map_err(Arc::new));
            }
        }
        self.progressed.notify_waiters();
    }

    /// The drive's outcome, or `None` while it still runs. A poisoned lock still
    /// yields the recorded outcome, so the reader sees the drive's own error.
    fn outcome(&self) -> Option<Result<(), Arc<anyhow::Error>>> {
        self.outcome
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

/// The [`PacingWait`] the streaming drive parks on when its read-ahead window is
/// full: it resolves once the consumer's cursor advances past what the `Wait`
/// observed.
///
/// While verified bytes sit unread ahead of the consumer's cursor, the stop
/// policy's clock holds: the consumer is the bottleneck, and a consumer that
/// pauses is not a source that stalls. Once the consumer has read everything
/// present, the missing bytes are the fetch's to deliver, so the clock runs
/// even while a lane waits here.
struct ConsumedWait<S> {
    state: Arc<StreamState<S>>,
    clock: Arc<ProgressClock>,
}

impl<S: StreamStore> ConsumedWait<S> {
    /// Whether verified bytes wait unread ahead of the consumer's `cursor`. A
    /// store fault reads as nothing unread, so the clock runs.
    async fn unread_ahead(&self, cursor: u64) -> bool {
        present_frontier(&self.state.store, self.state.start)
            .await
            .is_ok_and(|frontier| frontier > cursor)
    }
}

impl<S: StreamStore> PacingWait for ConsumedWait<S> {
    fn wait(
        &self,
        observed: DownstreamFrontier,
        _reason: WaitReason,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(async move {
            // A lane parks only between legs, after its last leg's bytes are in
            // the store. Wake the reader so it hands them out: the cursor can
            // only advance from bytes the reader has seen.
            self.state.progressed.notify_waiters();
            loop {
                // Register interest BEFORE the checks, so a consume or a landed
                // byte between the checks and the await cannot be missed.
                let consumed = self.state.consumed.notified();
                let landed = self.state.progressed.notified();
                tokio::pin!(consumed, landed);
                consumed.as_mut().enable();
                landed.as_mut().enable();
                let cursor = self.state.cursor.load(Ordering::SeqCst);
                if cursor > observed.served_paid {
                    return;
                }
                let _hold = self.unread_ahead(cursor).await.then(|| self.clock.hold());
                tokio::select! {
                    () = consumed => {}
                    () = landed => {}
                }
            }
        })
    }
}

/// One provider's paid lane: the paid source plus the `(ctx, ledger)` that
/// pays it. A [`SourceProvider`] builds one per holder, and both faces fetch
/// across them.
///
/// A lane that faults mid-fetch cools and returns; its remainder continues
/// from another lane meanwhile, resuming from the store's verified frontier so
/// no delivered byte is re-pulled or re-paid. Every lane names a distinct
/// on-chain provider (one voucher stream per `(signer, provider)` lane).
///
/// Build one with [`Self::new`], and set [`Self::coverage`] for a partial
/// holder.
#[non_exhaustive]
pub struct StreamCandidate<S> {
    /// The paid source — one provider's `cdn/client/v1` requester.
    pub source: S,
    /// The buyer context paying this candidate's provider (shared behind
    /// interior mutability so a funding recovery step's deposit is visible to
    /// its next open).
    pub ctx: Arc<Mutex<PoolContext>>,
    /// This candidate's per-`(signer, provider)` voucher ledger.
    pub ledger: Arc<PoolLedger>,
    /// This candidate's measured block coverage for the blob being fetched
    /// (#1506), or `None` to treat it as a full holder. A partial holder MUST
    /// set this so the scheduler never assigns it — and it never steals — a
    /// range it does not hold; `None` maps to [`Coverage::full`] sized to the
    /// blob, the right default for the common case that discovery yields whole-
    /// blob holders. The coverage describes ONE blob, so a [`crate::Downloader`]
    /// given several targets applies it to each of them: set it only on a
    /// single-target fetch.
    pub coverage: Option<Coverage>,
    /// What this candidate's lane holds while the fetch runs
    /// ([`crate::LaneLease`]). With `widen` set, it is released when the
    /// lane's own worker ends; it is released at the latest when the fetch
    /// returns. Like `coverage`, set it only on a single-target fetch: the
    /// first target's fetch releases it.
    #[doc(hidden)]
    pub lease: LaneLease,
    /// How this lane takes a stream beyond its `lease` ([`crate::LaneWiden`]),
    /// or `None` to stay at one stream: an extra stream for each queued range
    /// that no idle lane takes, and the stream the lane starts again on once
    /// it gave its `lease` back. Each granted stream is given back as its
    /// worker stops, so it serves every target of a [`crate::Downloader`]
    /// alike.
    #[doc(hidden)]
    pub widen: Option<crate::LaneWiden>,
}

impl<S> StreamCandidate<S> {
    /// A whole-blob holder's lane: `source` paid from `ctx` through `ledger`,
    /// holding no lease and staying at one stream.
    #[must_use]
    pub fn new(source: S, ctx: Arc<Mutex<PoolContext>>, ledger: Arc<PoolLedger>) -> Self {
        Self {
            source,
            ctx,
            ledger,
            coverage: None,
            lease: LaneLease::default(),
            widen: None,
        }
    }
}

impl<S> std::fmt::Debug for StreamCandidate<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StreamCandidate").finish_non_exhaustive()
    }
}

/// The pacer a streamed drive under `read_ahead` runs on: a window of the
/// read-ahead. Below one pull-window floor (one payment interval plus the
/// chunk-group roundings, see [`PULL_WINDOW_FLOOR`]) the window can floor a
/// lane's room to zero before the consumer has a byte to read, and neither
/// side then moves, so the window is never below it. A size open ahead of the
/// drive predicts the drive's first leg from it
/// ([`crate::driver::streamed_first_leg`]).
pub(crate) const fn stream_pacer(read_ahead: u64) -> WindowPacer {
    WindowPacer::new(if read_ahead > PULL_WINDOW_FLOOR {
        read_ahead
    } else {
        PULL_WINDOW_FLOOR
    })
}

/// Run the streaming fetch into the store through [`crate::acquire`], bounded
/// to one read-ahead window ahead of the consumer's cursor and capped to
/// [`PullConfig::streamer_lane_cap`] concurrent lanes, then (on a clean finish) tee the whole verified
/// blob to `cache` for revisits.
///
/// A source that faults cools and returns, and its remainder moves to another
/// meanwhile, resuming from the store's verified frontier so no delivered byte
/// is re-pulled or re-paid.
async fn run_drive<P, F, S>(
    state: Arc<StreamState<S>>,
    parts: PullParts<P, F>,
    ledgers: Option<&LaneLedgers>,
    stop: StopPolicy,
    config: PullConfig,
    cache: Arc<dyn BlobCache>,
    hash: [u8; 32],
) -> anyhow::Result<()>
where
    P: SourceProvider,
    F: Funder,
    S: StreamStore,
{
    let PullParts {
        provider,
        holders,
        health,
        funder,
        recovery,
        credentials,
        max_blob_bytes,
    } = parts;
    let pacer = stream_pacer(config.read_ahead_bytes);
    let on_progress = {
        let state = Arc::clone(&state);
        // Each verified-progress report may mean new bytes in the store: wake the
        // reader to look.
        move |_position: u64, _total: u64| state.progressed.notify_waiters()
    };
    let downstream = {
        let state = Arc::clone(&state);
        move || DownstreamFrontier {
            served_paid: state.cursor.load(Ordering::SeqCst),
            serve_demand: 0,
        }
    };
    let wait = ConsumedWait {
        state: Arc::clone(&state),
        clock: Arc::clone(&stop.clock),
    };
    let pacing = ConsumptionPacing {
        downstream: &downstream,
        pacing_wait: &wait,
    };
    let mut sources = SourceSet::new(&provider, hash, health, holders);
    // A window is one exact range; a tail (no end) follows the bound as the
    // fetch proves the size.
    let ranges = [(
        state.start,
        state.end.map_or(0, |end| end.saturating_sub(state.start)),
    )];
    // Under consumption pacing `acquire` turns its lane watchdog off: a lane
    // parked on the consumer cursor is waiting, not stalled. A genuinely silent
    // source trips its own per-stream idle window mid-read instead.
    let env = AcquireEnv {
        pacer: &pacer,
        funder: &funder,
        recovery: &recovery,
        credentials: credentials.as_ref(),
        // Small, bounded front parallelism: a paced stream wants a little
        // same-region fan-out, not a full download's striping.
        max_lanes: config.streamer_lane_cap.max(1),
        stop: &stop,
        on_progress: Some(&on_progress),
        ledgers,
        pacing: Some(&pacing),
        max_blob_bytes,
        run: None,
        min_throughput_bps: config.min_throughput_bps,
    };
    let result = acquire(
        AcquireTarget {
            store: &state.store,
            hash,
            total_bytes: state.size,
            ranges: &ranges,
        },
        &mut sources,
        &env,
    )
    .await;
    if result.is_ok() {
        // Tee the whole verified blob, `[0, proven)`, to the cache for a
        // revisit. Best-effort: a failed read or cache write never fails the
        // delivered stream. Each failure logs at debug, since its only symptom
        // is a revisit that fetches and pays again. The store is left at
        // `.partial` (a stream is not kept as a file), and reading its
        // fully-present content needs no finalize.
        //
        // Only when the cache actually stores it: a `NoCache` (the
        // `decdn get decdn:<hash> -o -` path) reports `caches() == false`, so a
        // huge blob is never read whole into memory just to be dropped — the
        // stream stays memory-bounded.
        if cache.caches()
            && state.start == 0
            && state.end.is_none()
            && let Some(proven) = state.store.proven()
        {
            let copied =
                match state.store.read(0, proven).await {
                    Ok(whole) => cache
                        .put(hash, 0, whole)
                        .await
                        .context("write the whole blob to the cache"),
                    Err(err) => Err(anyhow::Error::new(err)
                        .context("read the whole blob from the stream store")),
                };
            if let Err(err) = copied {
                tracing::debug!(
                    hash = %blake3::Hash::from_bytes(hash).to_hex(),
                    len = proven,
                    error = %decdn_common::redact::sanitize_err_chain(&err),
                    "the stream's cache copy failed; a revisit fetches again"
                );
            }
        }
    }
    result
}

/// Stream a single blob's verified front to a consumer, paced by consumption.
///
/// Holds the injected pull machinery — the blob's `holders`, the
/// [`SourceProvider`] that builds their lanes, the command-wide
/// [`PeerHealth`], and one `funder` — plus where each stream's fill store
/// lives: a scratch directory ([`ScratchStores`]) unless the caller supplies
/// its own stores. The front is fetched through [`crate::acquire`] across a small,
/// bounded set of lanes; a lane that faults cools and returns.
/// [`Streamer::open`] consumes it to start one stream.
///
/// Read inside [`StreamDrive::alongside`], so the drive keeps paying and
/// draining open legs while the reader waits on its consumer. See the `stream`
/// example for the whole sequence.
///
/// ```no_run
/// use std::path::Path;
/// use std::sync::Arc;
///
/// use decdn_client::source::BlobSource;
/// use decdn_client::{
///     Funder, NoCache, ProgressClock, ProvenSize, PullConfig, StaticSources, StopPolicy,
///     StreamCandidate, Streamer,
/// };
///
/// // `total_bytes` comes from `check_size_proof` on a node's size proof.
/// async fn stream<S: BlobSource, F: Funder>(
///     candidates: Vec<StreamCandidate<S>>,
///     funder: F,
///     hash: [u8; 32],
///     total_bytes: ProvenSize,
///     scratch: &Path,
/// ) -> anyhow::Result<()> {
///     let streamer = Streamer::new(StaticSources::new(candidates)?, funder, scratch);
///     let stop = StopPolicy::new(true, None, Arc::new(ProgressClock::new()));
///     let (mut reader, mut drive) = streamer
///         .open(hash, total_bytes, &PullConfig::new(), Arc::new(NoCache), stop)
///         .await?;
///     let mut out = tokio::io::stdout();
///     drive.alongside(tokio::io::copy(&mut reader, &mut out)).await?;
///     drive.finish().await
/// }
/// ```
pub struct Streamer<'a, P, F, O = ScratchStores<'a>> {
    /// The sources, payment seams and cap the stream fetches with.
    parts: PullParts<P, F>,
    /// The run's voucher ledgers, when the stream shares its pool with other
    /// fetches ([`Self::ledgers`]).
    ledgers: Option<&'a LaneLedgers>,
    /// Opens each stream's fill store.
    stores: O,
    /// The borrow the default [`ScratchStores`] holds.
    scratch: PhantomData<&'a Path>,
}

impl<P, F, O> std::fmt::Debug for Streamer<'_, P, F, O> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.parts.debug("Streamer", f)
    }
}

impl<'a, P, F> Streamer<'a, P, F> {
    /// Build a streamer whose holders and lanes `provider` finds and builds,
    /// funded through `funder`, filling into `scratch` ([`ScratchStores`]).
    ///
    /// The stream starts by discovering its holders, under a fresh
    /// [`RecoveryGate`]. The builder methods change both.
    #[must_use]
    pub fn new(provider: P, funder: F, scratch: &'a Path) -> Self {
        Self::with_stores(provider, funder, ScratchStores::new(scratch))
    }
}

impl<'s, P, F, O> Streamer<'s, P, F, O> {
    /// Build a streamer as [`Streamer::new`] does, filling each stream into
    /// the store `stores` opens.
    #[doc(hidden)]
    #[must_use]
    pub fn with_stores(provider: P, funder: F, stores: O) -> Self {
        Self {
            parts: PullParts::new(provider, funder),
            ledgers: None,
            stores,
            scratch: PhantomData,
        }
    }

    /// Start the stream from `holders`, in preference order, instead of
    /// discovering them. A discovery round's measured holders go here.
    #[must_use]
    pub fn holders(mut self, holders: Vec<Holder>) -> Self {
        self.parts.holders = holders;
        self
    }

    /// Run the funding recovery step under `recovery`, the fetch's gate. A
    /// caller that has already run part of the fetch under a gate (a first
    /// open, an earlier pass) passes that gate, so the progress rule spans the
    /// whole fetch.
    #[must_use]
    pub fn recovery(mut self, recovery: Arc<RecoveryGate>) -> Self {
        self.parts.recovery = recovery;
        self
    }

    /// Pay as a delegate under `slot`'s credential, as
    /// [`crate::Downloader::credentials`] does.
    #[must_use]
    pub fn credentials(mut self, slot: CredentialSlot) -> Self {
        self.parts.credentials = Some(slot);
        self
    }

    /// Record source faults into `health`, which a command shares across its
    /// fetches so a holder that faulted on one stays cooled on the next.
    #[doc(hidden)]
    #[must_use]
    pub fn health(mut self, health: Arc<PeerHealth>) -> Self {
        self.parts.health = health;
        self
    }

    /// Read and credit every lane `ledgers` holds for the stream's view of
    /// its pool deposit, as [`crate::Downloader::fetch_to_paths_shared`] does:
    /// streams that draw on one pool cannot jointly over-draw it.
    #[must_use]
    pub(crate) const fn ledgers(mut self, ledgers: &'s LaneLedgers) -> Self {
        self.ledgers = Some(ledgers);
        self
    }

    /// Cap the stream at `max_blob_bytes` (`0` for no cap). A window whose
    /// bytes under the proven size would hold more than the cap ends the
    /// stream with [`crate::BlobTooLarge`]
    /// ([`crate::AcquireEnv::max_blob_bytes`]).
    #[must_use]
    pub const fn max_blob_bytes(mut self, max_blob_bytes: u64) -> Self {
        self.parts.max_blob_bytes = max_blob_bytes;
        self
    }
}

impl<'s, P, F, O> Streamer<'s, P, F, O>
where
    P: SourceProvider,
    F: Funder,
    O: StreamStores,
{
    /// Open a consumption-paced stream over `hash` (whose content length is
    /// `total_bytes`), returning the [`VerifiedReader`] the caller drains and the
    /// [`StreamDrive`] that fetches into it.
    ///
    /// The caller MUST poll the drive for as long as it reads — for example with
    /// [`StreamDrive::alongside`] around its read loop. The drive runs apart from
    /// the reads so a paid leg keeps paying while the consumer is slow or paused;
    /// the read-ahead window, not the reads, bounds it. Dropping the drive stops
    /// the fetch, and the reader then ends with an error after the verified bytes
    /// it already holds.
    ///
    /// The drive borrows `'a` from its sources — a real `PeerSource` over a
    /// borrowed `Endpoint` is not `'static` — so the caller keeps the endpoint
    /// (and provider) alive for as long as it polls the drive. The reader owns
    /// its state and borrows nothing.
    ///
    /// `stop` decides when a stream that makes no verified progress gives up;
    /// the reader then ends with [`crate::GaveUp`]'s message.
    ///
    /// On a REVISIT — `cache` already holds the whole blob — the reader serves
    /// straight from the cache, the drive is already complete, and the network is
    /// never touched. Otherwise the fetch never runs more than
    /// `config.read_ahead_bytes` (raised to at least [`PULL_WINDOW_FLOOR`]) ahead
    /// of the consumer's cursor, and the verified blob is teed to `cache` for the
    /// next revisit.
    ///
    /// `total_bytes` is the first size, a size a node proved. The fetch
    /// records it as proven before any leg opens, so a resumed store that
    /// records another size takes it. `hash` is the bao root every byte is
    /// verified against; a wrong hash surfaces as a
    /// read error, never as silent corruption.
    ///
    /// # Errors
    ///
    /// A cache read fault at open, or a fill-store open/create I/O error. Faults
    /// DURING the fetch (a refused or stalled pull, a verification failure)
    /// surface later, from the reader.
    pub async fn open<'a>(
        self,
        hash: [u8; 32],
        total_bytes: crate::ProvenSize,
        config: &PullConfig,
        cache: Arc<dyn BlobCache>,
        stop: StopPolicy,
    ) -> anyhow::Result<(VerifiedReader<O::Store>, StreamDrive<'a, O::Store>)>
    where
        's: 'a,
        P: 'a,
        F: 'a,
    {
        self.open_range(hash, total_bytes, (0, 0), config, cache, stop)
            .await
    }

    /// Open a consumption-paced stream over the byte window
    /// `[offset, offset + len)` of `hash`, as [`Self::open`] does for the whole
    /// blob. `window` is `(offset, len)`; a `len` of `0` is a tail from
    /// `offset` to the size a leg proves, and `(0, 0)` is the whole blob.
    ///
    /// The fetch opens, and pays for, the chunk-group-aligned span around the
    /// window and nothing outside it (ADR 038: any aligned range verifies alone
    /// against the root). The [`VerifiedReader`] hands out exactly the window,
    /// so an HTTP `Range` maps onto it with no trimming; a window past the size
    /// a leg proves ends there. A window is never teed to `cache`, since a
    /// revisit is served the whole blob; a cache that holds exactly the window
    /// serves it with no fetch.
    ///
    /// `total_bytes` is the end of the blob, a size a node proved. A window
    /// past it is clipped to it, and the stream then ends with an error naming
    /// the shortfall.
    ///
    /// # Errors
    ///
    /// A window that starts past `0` and at or past `total_bytes` (the caller
    /// knows the size and answers "not satisfiable" before any fetch), plus
    /// everything [`Self::open`] lists.
    pub async fn open_range<'a>(
        self,
        hash: [u8; 32],
        size: crate::ProvenSize,
        window: (u64, u64),
        config: &PullConfig,
        cache: Arc<dyn BlobCache>,
        stop: StopPolicy,
    ) -> anyhow::Result<(VerifiedReader<O::Store>, StreamDrive<'a, O::Store>)>
    where
        's: 'a,
        P: 'a,
        F: 'a,
    {
        let total_bytes = size.get();
        let (offset, len) = window;
        anyhow::ensure!(
            offset == 0 || offset < total_bytes,
            "stream window starts at byte {offset} of a {total_bytes}-byte blob"
        );
        let end = (len > 0).then(|| offset.saturating_add(len));
        let want = end.map_or(total_bytes.saturating_sub(offset), |end| end - offset);
        if let Some(cached) = cache.get(hash, offset, want).await?
            && u64::try_from(cached.len()).is_ok_and(|cached_len| cached_len == want)
        {
            return Ok((
                VerifiedReader::Cached {
                    data: cached,
                    pos: 0,
                },
                StreamDrive {
                    fetch: None,
                    state: None,
                    error: None,
                },
            ));
        }

        let store = self.stores.open(hash, total_bytes).await?;
        let state = Arc::new(StreamState {
            store,
            cursor: AtomicU64::new(offset),
            start: offset,
            end,
            size,
            consumed: Notify::new(),
            progressed: Notify::new(),
            outcome: Mutex::new(None),
        });
        let fetch = Box::pin(run_drive(
            Arc::clone(&state),
            self.parts,
            self.ledgers,
            stop,
            *config,
            cache,
            hash,
        ));
        Ok((
            VerifiedReader::Live(LiveReader {
                state: Arc::clone(&state),
                read: None,
                buffered: Bytes::new(),
            }),
            StreamDrive {
                fetch: Some(fetch),
                state: Some(state),
                error: None,
            },
        ))
    }
}

/// The fetch half of an open stream: a [`Future`] that pulls the blob into the
/// fill store, paced on the reader's cursor, and resolves once the fetch ends.
/// Its outcome reaches the consumer through the [`VerifiedReader`]: a failure
/// surfaces as a read error after the verified prefix before it.
///
/// Poll it for as long as the reader is read, apart from the reads —
/// [`Self::alongside`] does exactly that. Dropping it before it resolves stops
/// the fetch and ends the reader with an error.
pub struct StreamDrive<'a, S = ClientRangedStore> {
    /// The fetch. `None` once it has resolved, and for a cache hit.
    fetch: Option<Pin<Box<dyn Future<Output = anyhow::Result<()>> + 'a>>>,
    /// The state the outcome is recorded into. `None` for a cache hit.
    state: Option<Arc<StreamState<S>>>,
    /// The typed error the fetch ended with, until [`Self::take_error`] takes
    /// it. The reader carries only its message.
    error: Option<anyhow::Error>,
}

impl<S> std::fmt::Debug for StreamDrive<'_, S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StreamDrive")
            .field("running", &self.fetch.is_some())
            .finish_non_exhaustive()
    }
}

impl<S> StreamDrive<'_, S> {
    /// Run `consume` to completion while this drive runs beside it, and return
    /// `consume`'s output. The drive is polled first on every wake, so an open
    /// paid leg is never starved by a slow consumer. If the drive finishes first,
    /// `consume` keeps running to the end of the stream. If `consume` finishes
    /// first, the drive stays where it is: call this again to resume it,
    /// [`Self::finish`] it, or drop it to stop the fetch.
    pub async fn alongside<T>(&mut self, consume: impl Future<Output = T>) -> T {
        tokio::pin!(consume);
        tokio::select! {
            biased;
            () = &mut *self => consume.await,
            out = &mut consume => out,
        }
    }

    /// The error the fetch ended with, typed as the fetch returned it (a
    /// [`crate::GaveUp`], a fatal fault, a unanimous verdict of the sources),
    /// once the drive has resolved with one. A reader error that follows a
    /// failed fetch carries only this error's message, so a caller that needs
    /// to act on the error's type takes it here.
    pub const fn take_error(&mut self) -> Option<anyhow::Error> {
        self.error.take()
    }

    /// Whether the fetch ended with an error that [`Self::take_error`] still
    /// holds.
    pub(crate) const fn has_failed(&self) -> bool {
        self.error.is_some()
    }

    /// Run the drive to its end and return the error the fetch ended with. A
    /// consumer that read to the end of the stream calls this before it reports
    /// success: after the last verified byte, the fetch still awaits its lane
    /// builds in flight (for at most 30 s), and one that may have escrowed USDC
    /// no record credits ends the fetch with an error. The reader's end of
    /// stream does not carry that error.
    ///
    /// # Errors
    ///
    /// The error the fetch ended with, typed as [`Self::take_error`] returns
    /// it, unless an earlier [`Self::take_error`] took it.
    pub async fn finish(&mut self) -> anyhow::Result<()> {
        (&mut *self).await;
        self.take_error().map_or(Ok(()), Err)
    }
}

impl<S> Future for StreamDrive<'_, S> {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = &mut *self;
        let Some(fetch) = this.fetch.as_mut() else {
            return Poll::Ready(());
        };
        match fetch.as_mut().poll(cx) {
            Poll::Ready(result) => {
                this.fetch = None;
                let recorded = match result {
                    Ok(()) => Ok(()),
                    Err(err) => {
                        let message = anyhow::anyhow!("{err:#}");
                        this.error = Some(err);
                        Err(message)
                    }
                };
                if let Some(state) = &this.state {
                    state.finish(recorded);
                }
                Poll::Ready(())
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<S> Drop for StreamDrive<'_, S> {
    /// A drive dropped before it resolves records a failure, so a reader still
    /// waiting on it ends with an error instead of hanging.
    fn drop(&mut self) {
        if self.fetch.is_some()
            && let Some(state) = &self.state
        {
            state.finish(Err(anyhow::anyhow!(
                "stream fetch stopped before the blob was complete"
            )));
        }
    }
}

/// An [`AsyncRead`] over a blob's verified contiguous front, clamped to the
/// verified frontier by construction (it only reads bytes the engine has already
/// bao-verified). Its cursor paces the paired [`StreamDrive`].
#[non_exhaustive]
pub enum VerifiedReader<S = ClientRangedStore> {
    /// A whole-blob cache hit: served straight from memory, no fetch.
    Cached {
        /// The cached blob.
        data: Bytes,
        /// Bytes already handed to the consumer.
        pos: usize,
    },
    /// A live fetch: the reader waits for the drive to verify bytes into the
    /// fill store and hands out the verified prefix.
    Live(LiveReader<S>),
}

/// One in-flight [`next_verified`] read: the next verified span, or `None` at the
/// end of the stream.
type VerifiedRead = Pin<Box<dyn Future<Output = io::Result<Option<Bytes>>> + Send>>;

/// The live half of a [`VerifiedReader`]: it reads the verified prefix out of the
/// fill store as the paired [`StreamDrive`] lands it, and advances the cursor the
/// drive paces on.
pub struct LiveReader<S = ClientRangedStore> {
    state: Arc<StreamState<S>>,
    /// An in-flight store read of the next verified span: `Some(bytes)`, or
    /// `None` at the end of the stream. It waits inside for bytes to land.
    read: Option<VerifiedRead>,
    /// Verified bytes read from the store, not yet handed to the consumer.
    buffered: Bytes,
}

/// The end of the store's contiguous verified-present run that holds `start`
/// — the frontier the reader may read up to. Several lanes can fill the store
/// at once, so the present set may hold later runs too; only the run from
/// `start` is readable in order, and no run there means `start`.
///
/// # Errors
///
/// A store fault reading its present ranges (I/O, a poisoned lock). Surfaced to
/// the reader rather than masked as "nothing present", so a real fault does not
/// look like an empty stream that stalls or ends early.
async fn present_frontier<S: StreamStore>(store: &S, start: u64) -> anyhow::Result<u64> {
    let present = store
        .present_ranges()
        .await
        .context("read present ranges")?;
    Ok(
        crate::driver::contiguous_byte_ranges(&present, store.total_bytes())
            .into_iter()
            .find(|&(run_start, len)| run_start <= start && start < run_start.saturating_add(len))
            .map_or(start, |(run_start, len)| run_start.saturating_add(len)),
    )
}

/// Up to `max_len` verified bytes at `offset` that `store` already holds, at
/// most [`MAX_READ_CHUNK`]. `None` when it does not hold the byte at `offset`.
///
/// # Errors
///
/// A store fault.
pub(crate) async fn held_bytes<S: StreamStore>(
    store: &S,
    offset: u64,
    max_len: usize,
) -> anyhow::Result<Option<Bytes>> {
    let held = present_frontier(store, offset)
        .await?
        .saturating_sub(offset);
    let len = held
        .min(MAX_READ_CHUNK)
        .min(u64::try_from(max_len).unwrap_or(u64::MAX));
    if len == 0 {
        return Ok(None);
    }
    let bytes = store
        .read(offset, len)
        .await
        .map_err(|e| anyhow::Error::new(e).context("read held bytes"))?;
    Ok(Some(bytes))
}

/// Wait until verified bytes past `cursor` are in the store, then read up to
/// [`MAX_READ_CHUNK`] of them. `None` is the end of the stream: the cursor has
/// reached the window's end or the size a leg proved. A drive failure surfaces
/// only once every verified byte before it has been read.
async fn next_verified<S: StreamStore>(
    state: Arc<StreamState<S>>,
    cursor: u64,
) -> io::Result<Option<Bytes>> {
    loop {
        let limit = [state.end, state.store.proven()]
            .into_iter()
            .flatten()
            .min();
        if limit.is_some_and(|limit| cursor >= limit) {
            return Ok(None);
        }
        // Register for both wakeups BEFORE reading the frontier, so a progress
        // report or a checkpoint between the read and the wait is not lost.
        let progressed = state.progressed.notified();
        tokio::pin!(progressed);
        progressed.as_mut().enable();
        let grew = state.store.present_grew().notified();
        tokio::pin!(grew);
        grew.as_mut().enable();
        // Read the outcome before the frontier: a drive that ended before this
        // frontier read left every verified byte in it.
        let outcome = state.outcome();
        let frontier = present_frontier(&state.store, state.start)
            .await
            .map_err(|e| io::Error::other(format!("present frontier: {e:#}")))?;
        if frontier > cursor {
            let len = limit
                .map_or(frontier, |limit| frontier.min(limit))
                .saturating_sub(cursor)
                .min(MAX_READ_CHUNK);
            return state.store.read(cursor, len).await.map(Some).map_err(|e| {
                io::Error::other(format!("read verified prefix: {:#}", anyhow::Error::new(e)))
            });
        }
        match outcome {
            Some(Err(e)) => {
                return Err(io::Error::other(format!("stream fetch failed: {e:#}")));
            }
            Some(Ok(())) => {
                return Err(io::Error::other(format!(
                    "stream fetch finished with {cursor} of {} bytes readable",
                    limit.unwrap_or_else(|| state.store.total_bytes())
                )));
            }
            None => {}
        }
        // Nothing new yet: wait for the drive or for a checkpoint.
        tokio::select! {
            () = progressed => {}
            () = grew => {}
        }
    }
}

impl<S: StreamStore> std::fmt::Debug for LiveReader<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LiveReader")
            .field("cursor", &self.state.cursor.load(Ordering::SeqCst))
            .field("bound", &self.state.store.total_bytes())
            .field("buffered", &self.buffered.len())
            .finish_non_exhaustive()
    }
}

impl<S> std::fmt::Debug for VerifiedReader<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Cached { data, pos } => f
                .debug_struct("VerifiedReader::Cached")
                .field("len", &data.len())
                .field("pos", pos)
                .finish(),
            Self::Live(_) => f
                .debug_struct("VerifiedReader::Live")
                .finish_non_exhaustive(),
        }
    }
}

impl<S: StreamStore> LiveReader<S> {
    /// The blob offset of the next byte this reader hands out.
    pub(crate) fn position(&self) -> u64 {
        self.state.cursor.load(Ordering::SeqCst)
    }

    /// The end of the verified bytes that run from the window's start: what
    /// this reader hands out with no more fetching.
    ///
    /// # Errors
    ///
    /// The store cannot name its present ranges.
    pub(crate) async fn frontier(&self) -> anyhow::Result<u64> {
        present_frontier(&self.state.store, self.state.start).await
    }

    /// Move on to `offset` without handing out the bytes before it. An
    /// `offset` at or before [`Self::position`] changes nothing. The fetch
    /// still fills what is skipped.
    pub(crate) fn skip_to(&mut self, offset: u64) {
        let ahead = offset.saturating_sub(self.position());
        if ahead == 0 {
            return;
        }
        match usize::try_from(ahead) {
            Ok(ahead) if ahead < self.buffered.len() => drop(self.buffered.split_to(ahead)),
            _ => self.buffered = Bytes::new(),
        }
        // A read in flight started at the old position.
        self.read = None;
        self.state.cursor.store(offset, Ordering::SeqCst);
        self.state.consumed.notify_waiters();
    }

    /// [`held_bytes`] of the stream's store, read apart from the stream:
    /// [`Self::position`] stays.
    ///
    /// # Errors
    ///
    /// A store fault.
    pub(crate) async fn held(&self, offset: u64, max_len: usize) -> anyhow::Result<Option<Bytes>> {
        held_bytes(&self.state.store, offset, max_len).await
    }

    /// The next verified bytes of the stream, at most `max_len` of them, once
    /// the paired [`StreamDrive`] lands them; empty at the end of the stream.
    /// Dropping the future loses no byte.
    ///
    /// # Errors
    ///
    /// A store fault, or the fetch failed before the next byte
    /// ([`StreamDrive::take_error`] holds the typed error).
    pub(crate) async fn next(&mut self, max_len: usize) -> io::Result<Bytes> {
        std::future::poll_fn(|cx| self.poll_next(cx, max_len)).await
    }

    fn poll_next(&mut self, cx: &mut Context<'_>, max_len: usize) -> Poll<io::Result<Bytes>> {
        loop {
            // 1. Hand out any bytes already read from the store.
            if !self.buffered.is_empty() {
                let n = self.buffered.len().min(max_len);
                if n == 0 {
                    return Poll::Ready(Ok(Bytes::new()));
                }
                // Convert BEFORE handing out any bytes, so a (practically
                // impossible) failure surfaces as an error rather than
                // desynchronizing the cursor from bytes already delivered.
                let Ok(taken) = u64::try_from(n) else {
                    return Poll::Ready(Err(io::Error::other("read length does not fit u64")));
                };
                let chunk = self.buffered.split_to(n);
                self.state.cursor.fetch_add(taken, Ordering::SeqCst);
                // Unpark a pull parked on a full read-ahead window.
                self.state.consumed.notify_waiters();
                return Poll::Ready(Ok(chunk));
            }
            // 2. Wait for (or start) the read of the next verified span.
            let read = self.read.get_or_insert_with(|| {
                let state = Arc::clone(&self.state);
                let cursor = state.cursor.load(Ordering::SeqCst);
                Box::pin(next_verified(state, cursor))
            });
            match read.as_mut().poll(cx) {
                Poll::Ready(Ok(Some(bytes))) => {
                    self.read = None;
                    self.buffered = bytes;
                }
                Poll::Ready(Ok(None)) => {
                    self.read = None;
                    return Poll::Ready(Ok(Bytes::new()));
                }
                Poll::Ready(Err(e)) => {
                    self.read = None;
                    return Poll::Ready(Err(e));
                }
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

impl<S: StreamStore> AsyncRead for VerifiedReader<S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            VerifiedReader::Cached { data, pos } => {
                let remaining = data.len().saturating_sub(*pos);
                if remaining == 0 {
                    return Poll::Ready(Ok(()));
                }
                let n = remaining.min(buf.remaining());
                if let Some(slice) = data.get(*pos..pos.saturating_add(n)) {
                    buf.put_slice(slice);
                    *pos = pos.saturating_add(n);
                }
                Poll::Ready(Ok(()))
            }
            VerifiedReader::Live(live) => {
                let chunk = std::task::ready!(live.poll_next(cx, buf.remaining()))?;
                buf.put_slice(&chunk);
                Poll::Ready(Ok(()))
            }
        }
    }
}

#[cfg(test)]
mod tests;
