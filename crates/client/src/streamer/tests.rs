use std::sync::{Arc, Mutex};
use std::time::Duration;

use alloy::primitives::{Address, B256, U256};
use alloy::signers::local::PrivateKeySigner;
use anyhow::Context as _;
use bao_tree::io::outboard::PreOrderMemOutboard;
use bytes::Bytes;
use decdn_bao_range::{AlignedRange, IROH_BLOCK_SIZE, align_range, encode_verified_range};
use tokio::io::AsyncReadExt;

use super::{ScratchStores, StreamCandidate, StreamStore, StreamStores, Streamer, VerifiedReader};
use crate::pacer::PULL_WINDOW_FLOOR;
use crate::sink::MemoryBlobCache;
use crate::source::{BlobSource, FakeFunder, IngestStore, Recovery, ScriptedSource, SourceFuture};
use crate::{
    BlobCache, Cumulative, NoCache, PoolContext, PoolLedger, ProgressClock, ProvenSize, PullConfig,
    StaticSources, StopPolicy, UpstreamPullHeader, VoucherProgress,
};

fn healthy_ctx() -> PoolContext {
    PoolContext {
        pool_id: B256::ZERO,
        provider: Address::repeat_byte(0xAB),
        deposit: U256::from(u128::MAX),
        client_signer: Arc::new(PrivateKeySigner::random()),
        voucher_domain: decdn_incentive::operator_registry_domain(1, Address::ZERO),
        prior_bytes_delivered: U256::ZERO,
        prior_amount: U256::ZERO,
        client_binding: None,
        capability: None,
        paid_reader: None,
    }
}

/// One provider candidate paying `provider` out of `ledger`. Distinct
/// `provider` bytes give the one-lane-per-provider set the scheduler requires.
fn candidate<S>(source: S, ledger: Arc<PoolLedger>, provider: u8) -> StreamCandidate<S> {
    let mut ctx = healthy_ctx();
    ctx.provider = Address::repeat_byte(provider);
    StreamCandidate {
        source,
        ctx: Arc::new(Mutex::new(ctx)),
        ledger,
        coverage: None,
        lease: crate::LaneLease::default(),
        widen: None,
    }
}

/// In-memory fill stores. Their store runs on the test's runtime, so a test
/// on a paused clock sees all of their work.
struct MemStores(iroh_blobs::api::Store);

impl MemStores {
    fn new() -> Self {
        Self(iroh_blobs::api::Store::from(
            iroh_blobs::store::mem::MemStore::new(),
        ))
    }
}

impl StreamStores for MemStores {
    type Store = crate::ClientRangedStore;

    async fn open(&self, hash: [u8; 32], total_bytes: u64) -> anyhow::Result<Self::Store> {
        crate::ClientRangedStore::open_in(self.0.clone(), hash, total_bytes, None).await
    }
}

/// A streamer over the static lanes `candidates`, filling into `scratch`.
fn streamer<S: BlobSource>(
    candidates: Vec<StreamCandidate<S>>,
    scratch: &std::path::Path,
) -> anyhow::Result<Streamer<'_, StaticSources<S>, FakeFunder>> {
    let sources = StaticSources::new(candidates)?;
    let holders = sources.holders();
    Ok(Streamer::new(sources, funder(), scratch).holders(holders))
}

/// The stop a script gets: give up after [`crate::SCRIPT_GIVE_UP`].
fn stop() -> StopPolicy {
    StopPolicy::new(false, None, Arc::new(ProgressClock::new()))
}

#[test]
fn a_candidates_measured_coverage_reaches_its_holder() -> anyhow::Result<()> {
    // A partial holder's measured coverage (#1506) must reach its holder
    // so the scheduler never assigns it a range it does not hold; a candidate
    // with no measured coverage (`None`) is a full holder.
    let total: u64 = 500 * 1024 * 1024;
    let nb = decdn_protocol::num_blocks(total);
    assert!(
        nb >= 2,
        "test needs a multi-block blob to tell partial from full"
    );
    let partial = decdn_protocol::Coverage::full(1);
    let led = Arc::new(PoolLedger::new(Cumulative::default()));

    let mut c0 = candidate((), Arc::clone(&led), 1);
    c0.coverage = Some(partial.clone());
    let c1 = candidate((), Arc::clone(&led), 2);
    let holders = StaticSources::new(vec![c0, c1])?.holders();
    let [partial_holder, full_holder] = holders.as_slice() else {
        anyhow::bail!("one holder per candidate");
    };
    assert_eq!(partial_holder.coverage, Some(partial));
    assert_eq!(
        full_holder.coverage, None,
        "a `None` candidate is a full holder"
    );
    Ok(())
}

fn funder() -> FakeFunder {
    FakeFunder::new(Recovery::ToppedUp(U256::from(u128::MAX)))
}

fn payload(len: usize) -> Vec<u8> {
    let mut out = vec![0u8; len];
    let mut x: u32 = 0x2468_ace0;
    for b in &mut out {
        x ^= x << 13;
        x ^= x >> 17;
        x ^= x << 5;
        *b = x.to_le_bytes()[0];
    }
    out
}

/// A paying `ScriptedSource` plus a shared ledger, ready to drive to Done.
fn paying_source(blob: Vec<u8>) -> anyhow::Result<(ScriptedSource, Arc<PoolLedger>)> {
    let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
    let source = ScriptedSource::new(blob)?.paying(Arc::clone(&ledger));
    Ok((source, ledger))
}

/// Drive a fresh stream over `source` and return the fully drained bytes.
async fn drain(
    source: ScriptedSource,
    ledger: Arc<PoolLedger>,
    cache: Arc<dyn BlobCache>,
    config: &PullConfig,
) -> anyhow::Result<Vec<u8>> {
    let total = source.total_bytes();
    drain_range(source, ledger, total, (0, 0), cache, config).await
}

/// Open a stream over `source` for `window` with the given `claim` and drain
/// it, then finish the drive.
async fn drain_range(
    source: ScriptedSource,
    ledger: Arc<PoolLedger>,
    claim: u64,
    window: (u64, u64),
    cache: Arc<dyn BlobCache>,
    config: &PullConfig,
) -> anyhow::Result<Vec<u8>> {
    let root = source.root();
    let scratch = tempfile::tempdir()?;
    let streamer = streamer(vec![candidate(source, ledger, 0xA1)], scratch.path())?;
    let (mut reader, mut drive) = streamer
        .open_range(
            root,
            ProvenSize::assume_for_tests(claim),
            window,
            config,
            cache,
            stop(),
        )
        .await?;
    let mut out = Vec::new();
    drive.alongside(reader.read_to_end(&mut out)).await?;
    drive.finish().await?;
    Ok(out)
}

/// The whole drained stream is BLAKE3-identical to the blob, with the default
/// (no-op) cache.
#[tokio::test]
async fn drained_stream_is_blake3_identical() -> anyhow::Result<()> {
    let blob = payload(1_500_000);
    let (source, ledger) = paying_source(blob.clone())?;
    let root = source.root();
    let got = drain(source, ledger, Arc::new(NoCache), &PullConfig::default()).await?;
    anyhow::ensure!(got == blob, "drained stream must be byte-identical");
    anyhow::ensure!(
        blake3::hash(&got).as_bytes() == &root,
        "drained stream must be BLAKE3-identical to the root"
    );
    Ok(())
}

/// A sink that reports `caches() == false` is NEVER teed the whole blob on a
/// clean finish — the `Streamer` skips the whole-blob read (and the memory it
/// would cost) that only exists to populate a cache. This is what keeps a
/// `decdn get decdn:<hash> -o -` of a huge blob from spiking its whole size into RAM at
/// the end.
#[tokio::test]
async fn a_non_caching_sink_is_not_teed_the_whole_blob() -> anyhow::Result<()> {
    #[derive(Default)]
    struct PutSpy {
        puts: std::sync::atomic::AtomicUsize,
    }
    impl BlobCache for PutSpy {
        fn caches(&self) -> bool {
            false
        }
        fn get(
            &self,
            _hash: [u8; 32],
            _offset: u64,
            _len: u64,
        ) -> crate::sink::SinkFuture<'_, Option<Bytes>> {
            Box::pin(async { Ok(None) })
        }
        fn put(
            &self,
            _hash: [u8; 32],
            _offset: u64,
            _bytes: Bytes,
        ) -> crate::sink::SinkFuture<'_, ()> {
            self.puts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Box::pin(async { Ok(()) })
        }
    }

    let blob = payload(1_500_000);
    let (source, ledger) = paying_source(blob.clone())?;
    let spy = Arc::new(PutSpy::default());
    let got = drain(source, ledger, spy.clone(), &PullConfig::default()).await?;

    anyhow::ensure!(got == blob, "the stream still drains correctly");
    anyhow::ensure!(
        spy.puts.load(std::sync::atomic::Ordering::SeqCst) == 0,
        "a non-caching sink must not be teed the whole blob"
    );
    Ok(())
}

/// A cache write that fails after a delivered stream does not fail the
/// stream, and it leaves a debug line with the blob and the cause (#3101).
#[tokio::test]
async fn a_failed_cache_copy_logs_and_keeps_the_stream() -> anyhow::Result<()> {
    /// A cache whose every write fails.
    struct FailingPut;
    impl BlobCache for FailingPut {
        fn get(
            &self,
            _hash: [u8; 32],
            _offset: u64,
            _len: u64,
        ) -> crate::sink::SinkFuture<'_, Option<Bytes>> {
            Box::pin(async { Ok(None) })
        }
        fn put(
            &self,
            _hash: [u8; 32],
            _offset: u64,
            _bytes: Bytes,
        ) -> crate::sink::SinkFuture<'_, ()> {
            Box::pin(async { Err(anyhow::anyhow!("disk full")) })
        }
    }

    let log = CapturedLog::default();
    let sink = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .with_ansi(false)
        .with_writer(move || sink.clone())
        .finish();
    let blob = payload(1_500_000);
    let (source, ledger) = paying_source(blob.clone())?;
    let hex = blake3::hash(&blob).to_hex();
    // `set_default` is per-thread: the test runtime drives the stream on this one.
    let guard = tracing::subscriber::set_default(subscriber);
    let got = drain(source, ledger, Arc::new(FailingPut), &PullConfig::default()).await;
    drop(guard);

    anyhow::ensure!(got? == blob, "the stream still drains correctly");
    let text = log.text();
    let line = text
        .lines()
        .find(|line| line.contains("the stream's cache copy failed"))
        .with_context(|| format!("no cache-copy failure line in: {text}"))?;
    anyhow::ensure!(line.contains("DEBUG"), "logged at debug: {line}");
    anyhow::ensure!(line.contains("disk full"), "with the cause: {line}");
    anyhow::ensure!(
        line.contains("write the whole blob to the cache"),
        "names the step: {line}"
    );
    anyhow::ensure!(line.contains(hex.as_str()), "with the blob: {line}");
    Ok(())
}

/// A whole stream leaves the whole verified blob in a caching sink, at offset
/// zero, so a revisit is served from the cache.
#[tokio::test]
async fn a_whole_stream_is_copied_to_the_cache() -> anyhow::Result<()> {
    let blob = payload(1_500_000);
    let (source, ledger) = paying_source(blob.clone())?;
    let root = source.root();
    let total = source.total_bytes();
    let cache = Arc::new(MemoryBlobCache::new());
    let got = drain(
        source,
        ledger,
        Arc::clone(&cache) as Arc<dyn BlobCache>,
        &PullConfig::default(),
    )
    .await?;

    anyhow::ensure!(got == blob, "the stream drains correctly");
    let cached = cache.get(root, 0, total).await?;
    anyhow::ensure!(
        cached.as_deref() == Some(blob.as_slice()),
        "the cache holds the whole blob"
    );
    Ok(())
}

/// A `tracing_subscriber::fmt` writer that keeps every line it is handed.
#[derive(Clone, Default)]
struct CapturedLog(Arc<Mutex<Vec<u8>>>);

impl CapturedLog {
    /// Everything written so far.
    fn text(&self) -> String {
        String::from_utf8_lossy(
            &self
                .0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
        .into_owned()
    }
}

impl std::io::Write for CapturedLog {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// A pre-populated whole-blob cache serves the stream WITHOUT touching the
/// network: the source is never opened, and the output is still identical.
#[tokio::test]
async fn prepopulated_cache_serves_without_fetching() -> anyhow::Result<()> {
    let blob = payload(600_000);
    let (source, ledger) = paying_source(blob.clone())?;
    let root = source.root();
    let total = source.total_bytes();
    // A clone shares the `opened` log, so we can prove nothing was fetched.
    let probe = source.clone();

    let cache = Arc::new(MemoryBlobCache::new());
    cache.put(root, 0, Bytes::from(blob.clone())).await?;

    let scratch = tempfile::tempdir()?;
    let streamer = streamer(vec![candidate(source, ledger, 0xA1)], scratch.path())?;
    let (mut reader, mut drive) = streamer
        .open(
            root,
            ProvenSize::assume_for_tests(total),
            &PullConfig::default(),
            cache,
            stop(),
        )
        .await?;
    anyhow::ensure!(
        matches!(reader, VerifiedReader::Cached { .. }),
        "a whole-blob cache hit must serve from cache"
    );
    let mut out = Vec::new();
    drive.alongside(reader.read_to_end(&mut out)).await?;
    anyhow::ensure!(out == blob, "cache-served stream must be identical");
    anyhow::ensure!(
        probe.opened_ranges().is_empty(),
        "a cache hit must not open the source at all, opened {:?}",
        probe.opened_ranges()
    );
    Ok(())
}

/// A tampered chunk group fails the pull: the reader yields only the verified
/// prefix before it and then surfaces an error — never the tampered bytes.
/// The lone source keeps failing its tail, so the fetch gives up once the
/// stop policy's limit passes without a verified byte.
#[tokio::test(start_paused = true)]
async fn tampered_tail_fails_and_never_yields_unverified() -> anyhow::Result<()> {
    let blob = payload(400_000);
    let source = TamperTailSource::new(blob.clone())?;
    let root = source.root;
    let total = source.total;

    let scratch = tempfile::tempdir()?;
    let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
    let streamer = streamer(vec![candidate(source, ledger, 0xA1)], scratch.path())?;
    let (mut reader, mut drive) = streamer
        .open(
            root,
            ProvenSize::assume_for_tests(total),
            &PullConfig::default(),
            Arc::new(NoCache),
            stop(),
        )
        .await?;

    let mut out = Vec::new();
    let result = drive.alongside(reader.read_to_end(&mut out)).await;
    let err = result
        .err()
        .ok_or_else(|| anyhow::anyhow!("a tampered tail must surface as a read error, not EOF"))?;
    // The reader flattens the drive's error into its message.
    let gave_up = crate::GaveUp {
        idle: crate::stop::SCRIPT_GIVE_UP,
    };
    anyhow::ensure!(
        err.to_string().contains(&gave_up.to_string()),
        "the fetch gives up on the lone failing source: {err}"
    );
    // The drive keeps the error typed, so a caller can map a give-up to
    // its own exit.
    let typed = drive
        .take_error()
        .ok_or_else(|| anyhow::anyhow!("the drive must hold the fetch's error"))?;
    anyhow::ensure!(
        typed.downcast_ref::<crate::GaveUp>() == Some(&gave_up),
        "the drive's error stays a GaveUp: {typed:#}"
    );
    anyhow::ensure!(
        (out.len() as u64) < total,
        "the tampered tail must not be yielded ({} of {total} bytes)",
        out.len()
    );
    anyhow::ensure!(
        blob.get(..out.len()) == Some(out.as_slice()),
        "every byte yielded before the failure must be a verified prefix of the blob"
    );
    Ok(())
}

/// A candidate that faults mid-stream fails over to another: the faulty
/// candidate delivers a prefix, faults (a retryable transport reset), and the
/// healthy candidate covers the remainder — so the drained stream is still
/// BLAKE3-identical. The verified prefix the faulty lane delivered is never
/// re-pulled (the store resumes from `missing_ranges`).
#[tokio::test]
async fn a_faulting_candidate_fails_over_and_the_stream_completes() -> anyhow::Result<()> {
    let blob = payload(400_000);
    let ledger_a = Arc::new(PoolLedger::new(Cumulative::default()));
    let ledger_b = Arc::new(PoolLedger::new(Cumulative::default()));
    // The faulty candidate delivers ~100 KiB of wire, then parks a retryable
    // fault; the healthy candidate holds the whole blob.
    let faulty = ScriptedSource::new(blob.clone())?
        .paying(Arc::clone(&ledger_a))
        .with_fault_after(100_000, || anyhow::anyhow!("simulated transport reset"));
    let healthy = ScriptedSource::new(blob.clone())?.paying(Arc::clone(&ledger_b));
    let root = healthy.root();
    let total = healthy.total_bytes();
    // A probe on the faulty source proves it delivered a prefix before failing
    // over (mid-stream failover, not "never started").
    let faulty_probe = faulty.clone();

    let scratch = tempfile::tempdir()?;
    let streamer = streamer(
        vec![
            candidate(faulty, ledger_a, 0xA1),
            candidate(healthy, ledger_b, 0xB2),
        ],
        scratch.path(),
    )?;
    let (mut reader, mut drive) = streamer
        .open(
            root,
            ProvenSize::assume_for_tests(total),
            &PullConfig::default(),
            Arc::new(NoCache),
            stop(),
        )
        .await?;
    let mut out = Vec::new();
    drive.alongside(reader.read_to_end(&mut out)).await?;

    anyhow::ensure!(
        out == blob,
        "the stream must complete byte-identical despite a mid-stream candidate fault"
    );
    anyhow::ensure!(
        faulty_probe.delivered_bytes() > 0,
        "the faulty candidate must have delivered a prefix before failing over"
    );
    Ok(())
}

/// A slow consumer keeps the fetch within one read-ahead window of its read
/// cursor: the store never holds more than the window (+ chunk-group slack)
/// ahead of what the consumer has taken — that bound IS the outstanding-spend
/// bound. The whole blob still arrives byte-identical.
#[tokio::test]
async fn bounded_read_ahead_holds_the_spend_bound() -> anyhow::Result<()> {
    use decdn_bao_range::CHUNK_GROUP_BYTES;
    use tokio::io::AsyncReadExt as _;

    let blob = payload(4 * 1024 * 1024);
    let (source, ledger) = paying_source(blob.clone())?;
    let root = source.root();
    let total = source.total_bytes();
    // The smallest window the Streamer runs: several of them fit in the blob.
    let read_ahead = PULL_WINDOW_FLOOR;
    let config = PullConfig {
        read_ahead_bytes: read_ahead,
        ..PullConfig::default()
    };

    let scratch = tempfile::tempdir()?;
    let streamer = streamer(vec![candidate(source, ledger, 0xA1)], scratch.path())?;
    let (mut reader, mut drive) = streamer
        .open(
            root,
            ProvenSize::assume_for_tests(total),
            &config,
            Arc::new(NoCache),
            stop(),
        )
        .await?;

    // Drain a few bytes at a time while the drive runs beside the reads;
    // after each read, the fetch must not have run more than one window (plus
    // a chunk-group of alignment slack) ahead.
    let out = drive
        .alongside(async {
            let mut out = Vec::new();
            let mut chunk = [0u8; 997];
            loop {
                let n = reader.read(&mut chunk).await?;
                if n == 0 {
                    break;
                }
                out.extend_from_slice(chunk.get(..n).unwrap_or_default());
                let consumed = u64::try_from(out.len())?;
                let ahead = match &reader {
                    VerifiedReader::Live(live) => {
                        let present = super::present_frontier(&live.state.store, 0).await?;
                        present.saturating_sub(consumed)
                    }
                    VerifiedReader::Cached { .. } => 0,
                };
                anyhow::ensure!(
                    ahead <= read_ahead + CHUNK_GROUP_BYTES,
                    "in-flight {ahead} exceeded the read-ahead bound {read_ahead} \
                     (+ one group)"
                );
            }
            Ok(out)
        })
        .await?;
    anyhow::ensure!(out == blob, "the bounded stream must still be identical");
    Ok(())
}

/// The drive runs apart from the reads: with the consumer not reading at all,
/// it still fills the store — so an open paid leg keeps paying — and it stops
/// at the read-ahead window rather than running on through the blob.
#[tokio::test]
async fn the_drive_fills_one_window_while_the_consumer_is_paused() -> anyhow::Result<()> {
    use decdn_bao_range::CHUNK_GROUP_BYTES;

    let blob = payload(4 * 1024 * 1024);
    let (source, ledger) = paying_source(blob.clone())?;
    let root = source.root();
    let total = source.total_bytes();
    let config = PullConfig {
        read_ahead_bytes: PULL_WINDOW_FLOOR,
        ..PullConfig::default()
    };
    let scratch = tempfile::tempdir()?;
    let streamer = streamer(vec![candidate(source, ledger, 0xA1)], scratch.path())?;
    let (mut reader, mut drive) = streamer
        .open(
            root,
            ProvenSize::assume_for_tests(total),
            &config,
            Arc::new(NoCache),
            stop(),
        )
        .await?;

    // A paused consumer: nothing is read while the drive runs.
    drive
        .alongside(tokio::time::sleep(Duration::from_millis(300)))
        .await;
    let present = match &reader {
        VerifiedReader::Live(live) => super::present_frontier(&live.state.store, 0).await?,
        VerifiedReader::Cached { .. } => anyhow::bail!("a cold stream must be live"),
    };
    anyhow::ensure!(
        present > 0,
        "the drive must fill the store while the consumer is paused"
    );
    anyhow::ensure!(
        present <= PULL_WINDOW_FLOOR + CHUNK_GROUP_BYTES,
        "a paused consumer must hold the fetch to one window, got {present}"
    );

    // The consumer resumes and the same drive carries the stream to the end.
    let mut out = Vec::new();
    drive.alongside(reader.read_to_end(&mut out)).await?;
    anyhow::ensure!(out == blob, "the resumed stream must be identical");
    Ok(())
}

/// A consumer that pauses longer than the give-up limit, with the drive
/// parked on a full read-ahead window, is not a stall: the stop clock holds
/// while the drive waits on the consumer, and the stream completes.
#[tokio::test(start_paused = true)]
async fn a_paused_consumer_does_not_give_up() -> anyhow::Result<()> {
    let blob = payload(4 * 1024 * 1024);
    let (source, ledger) = paying_source(blob.clone())?;
    let root = source.root();
    let total = source.total_bytes();
    let config = PullConfig {
        read_ahead_bytes: PULL_WINDOW_FLOOR,
        ..PullConfig::default()
    };
    let sources = StaticSources::new(vec![candidate(source, ledger, 0xA1)])?;
    let holders = sources.holders();
    let streamer = Streamer::with_stores(sources, funder(), MemStores::new()).holders(holders);
    let limit = Duration::from_secs(30);
    let stop = StopPolicy::new(false, Some(limit), Arc::new(ProgressClock::new()));
    let (mut reader, mut drive) = streamer
        .open(
            root,
            ProvenSize::assume_for_tests(total),
            &config,
            Arc::new(NoCache),
            stop,
        )
        .await?;

    // The consumer reads nothing for ten times the limit.
    drive.alongside(tokio::time::sleep(limit * 10)).await;
    let mut out = Vec::new();
    drive.alongside(reader.read_to_end(&mut out)).await?;
    anyhow::ensure!(out == blob, "the stream must complete byte-identical");
    anyhow::ensure!(drive.take_error().is_none(), "the drive must not give up");
    Ok(())
}

/// A lane parked on the consumer holds the stop clock only while verified
/// bytes wait unread ahead of the cursor. With everything present already
/// read, the missing bytes (a gap whose only holder is dead) are the
/// fetch's to deliver, so the clock runs and the stream gives up at the
/// limit; with unread bytes ahead, it waits on the consumer past it.
#[tokio::test(start_paused = true)]
async fn a_parked_lane_holds_the_clock_only_while_bytes_wait_unread() -> anyhow::Result<()> {
    use crate::driver::PacingWait as _;
    use crate::pacer::DownstreamFrontier;
    use std::sync::atomic::AtomicU64;
    use tokio::sync::Notify;

    let blob = payload(2 * 1024 * 1024);
    let total = u64::try_from(blob.len())?;
    let root = *PreOrderMemOutboard::create(&blob, IROH_BLOCK_SIZE)
        .root
        .as_bytes();
    let limit = Duration::from_secs(30);

    for cursor_at_frontier in [true, false] {
        let store = crate::ClientRangedStore::in_memory(root, total);
        store.admit_prefix(&blob, total / 2).await?;
        let frontier = super::present_frontier(&store, 0).await?;
        anyhow::ensure!(frontier > 0 && frontier < total, "a partial store");
        let cursor = if cursor_at_frontier { frontier } else { 0 };
        let state = Arc::new(super::StreamState {
            store,
            cursor: AtomicU64::new(cursor),
            start: 0,
            end: None,
            size: ProvenSize::assume_for_tests(total),
            consumed: Notify::new(),
            progressed: Notify::new(),
            outcome: Mutex::new(None),
        });
        let clock = Arc::new(ProgressClock::new());
        let stop = StopPolicy::new(false, Some(limit), Arc::clone(&clock));
        let wait = super::ConsumedWait { state, clock };
        let observed = DownstreamFrontier {
            served_paid: cursor,
            serve_demand: 0,
        };
        let start = tokio::time::Instant::now();
        tokio::select! {
            () = wait.wait(observed, crate::driver::WaitReason::WindowFull) => {
                anyhow::bail!("nothing moves the cursor, so the wait must not end");
            }
            gave_up = stop.expired() => {
                anyhow::ensure!(cursor_at_frontier, "unread bytes ahead must hold the clock");
                anyhow::ensure!(gave_up.idle == limit);
                anyhow::ensure!(tokio::time::Instant::now() - start == limit);
            }
            () = tokio::time::sleep(limit * 10) => {
                anyhow::ensure!(
                    !cursor_at_frontier,
                    "with everything read, the clock must run while the lane waits"
                );
            }
        }
    }
    Ok(())
}

/// A `read_ahead_bytes` below one pull-window floor is raised to it, so the
/// stream still completes rather than parking before its first byte.
#[tokio::test]
async fn a_sub_floor_read_ahead_still_streams() -> anyhow::Result<()> {
    let blob = payload(3 * 1024 * 1024);
    let (source, ledger) = paying_source(blob.clone())?;
    let config = PullConfig {
        read_ahead_bytes: 1,
        ..PullConfig::default()
    };
    let out = tokio::time::timeout(
        Duration::from_secs(30),
        drain(source, ledger, Arc::new(NoCache), &config),
    )
    .await
    .map_err(|_| anyhow::anyhow!("a sub-floor read-ahead must not hang the stream"))??;
    anyhow::ensure!(out == blob, "the stream must be identical");
    Ok(())
}

/// The front lane faults while the other lane is parked on a range more than
/// one window ahead of the reader. The parked lane must give up its range and
/// take the front's remainder, or neither the reader nor the parked lane can
/// ever move again.
#[tokio::test]
async fn a_front_fault_moves_a_parked_lane_to_the_front() -> anyhow::Result<()> {
    let blob = payload(4 * 1024 * 1024);
    let ledger_a = Arc::new(PoolLedger::new(Cumulative::default()));
    let ledger_b = Arc::new(PoolLedger::new(Cumulative::default()));
    let faulty = ScriptedSource::new(blob.clone())?
        .paying(Arc::clone(&ledger_a))
        .with_fault_after(100_000, || anyhow::anyhow!("simulated transport reset"));
    let healthy = ScriptedSource::new(blob.clone())?.paying(Arc::clone(&ledger_b));
    let root = healthy.root();
    let total = healthy.total_bytes();
    let scratch = tempfile::tempdir()?;
    let streamer = streamer(
        vec![
            candidate(faulty, ledger_a, 0xA1),
            candidate(healthy, ledger_b, 0xB2),
        ],
        scratch.path(),
    )?;
    let config = PullConfig {
        read_ahead_bytes: PULL_WINDOW_FLOOR,
        ..PullConfig::default()
    };
    let (mut reader, mut drive) = streamer
        .open(
            root,
            ProvenSize::assume_for_tests(total),
            &config,
            Arc::new(NoCache),
            stop(),
        )
        .await?;
    let mut out = Vec::new();
    tokio::time::timeout(
        Duration::from_secs(30),
        drive.alongside(reader.read_to_end(&mut out)),
    )
    .await
    .map_err(|_| anyhow::anyhow!("stream hung after {} of {total} bytes", out.len()))??;
    anyhow::ensure!(out == blob, "the stream must complete byte-identical");
    Ok(())
}

/// A [`BlobSource`] that yields genuine bao wire with its LAST content byte
/// flipped, so the decoder rejects the final chunk group with a hash
/// mismatch. Unpaid (rate 0): the fetch fails at ingest before payment.
struct TamperTailSource {
    root: [u8; 32],
    blob: Bytes,
    outboard: Bytes,
    total: u64,
}

impl TamperTailSource {
    fn new(blob: Vec<u8>) -> anyhow::Result<Self> {
        let blob = Bytes::from(blob);
        let ob = PreOrderMemOutboard::create(&blob, IROH_BLOCK_SIZE);
        Ok(Self {
            root: *ob.root.as_bytes(),
            total: u64::try_from(blob.len())?,
            blob,
            outboard: Bytes::from(ob.data),
        })
    }
}

impl BlobSource for TamperTailSource {
    type Reader = Bytes;

    // An unpaid source pays nothing ahead.
    fn stop_at(
        &self,
        _reader: &mut Self::Reader,
        _end: Arc<std::sync::atomic::AtomicU64>,
        _range: &AlignedRange,
        _total_bytes: u64,
    ) {
    }

    fn open(
        &self,
        hash: [u8; 32],
        range: AlignedRange,
    ) -> SourceFuture<'_, (UpstreamPullHeader, Self::Reader)> {
        Box::pin(async move {
            anyhow::ensure!(hash == self.root, "tamper source opened for a foreign hash");
            let s = usize::try_from(range.fetch_start())?;
            let e = usize::try_from(range.fetch_end())?;
            let data = self
                .blob
                .get(s..e)
                .ok_or_else(|| anyhow::anyhow!("range out of bounds"))?;
            let combined = encode_verified_range(self.root, &range, data, self.outboard.clone())?;
            let wire = combined
                .get(8..)
                .ok_or_else(|| anyhow::anyhow!("wire shorter than its header"))?;
            let mut w = wire.to_vec();
            if let Some(last) = w.last_mut() {
                *last ^= 0xFF;
            }
            let header = UpstreamPullHeader {
                total_bytes: self.total,
                size_proof: None,
                rate_per_mb: 0,
                interval_bytes: decdn_protocol::client::CHUNK_BYTES,
                origin_attestation: None,
            };
            Ok((header, Bytes::from(w)))
        })
    }

    fn finish(&self, _reader: Self::Reader) -> SourceFuture<'_, VoucherProgress> {
        Box::pin(async { Ok(VoucherProgress::default()) })
    }

    fn stop(&self, _reader: Self::Reader) -> SourceFuture<'_, VoucherProgress> {
        Box::pin(async { Ok(VoucherProgress::default()) })
    }
}

/// Static lanes, one of whose builds ends after a delay with an error that
/// says its top-up mined but its local record was not written: a lane build
/// still in flight as the stream's last byte lands.
struct LateEscrowBuild {
    lanes: StaticSources<ScriptedSource>,
    late: Address,
}

impl crate::SourceProvider for LateEscrowBuild {
    type Source = ScriptedSource;

    fn discover(&self, hash: [u8; 32]) -> SourceFuture<'_, Vec<crate::Holder>> {
        self.lanes.discover(hash)
    }

    fn connect<'a>(
        &'a self,
        holder: &'a crate::Holder,
        ended: &'a tokio_util::sync::CancellationToken,
    ) -> SourceFuture<'a, StreamCandidate<ScriptedSource>> {
        let late = holder.provider == self.late;
        Box::pin(async move {
            if !late {
                return self.lanes.connect(holder, ended).await;
            }
            tokio::time::sleep(Duration::from_secs(5)).await;
            Err(crate::buyer_pool::escrowed_but_untracked(
                "pool 0x01 topped up by 5 µUSDC",
                alloy::primitives::TxHash::repeat_byte(0xab),
                "disk full",
            ))
        })
    }
}

/// A stream read to its end still reports what the fetch ends with after its
/// last byte: a late lane build that may have escrowed USDC no record
/// credits. The reader's end of stream does not carry it; `finish` does.
#[tokio::test(start_paused = true)]
async fn finish_reports_a_late_lane_build_escrow_after_the_last_byte() -> anyhow::Result<()> {
    let blob = payload(1_500_000);
    let (source, ledger) = paying_source(blob.clone())?;
    let (root, total) = (source.root(), source.total_bytes());
    let (late_source, late_ledger) = paying_source(blob.clone())?;
    let lanes = StaticSources::new(vec![
        candidate(source, ledger, 0xA1),
        candidate(late_source, late_ledger, 0xB2),
    ])?;
    let holders = lanes.holders();
    let provider = LateEscrowBuild {
        lanes,
        late: Address::repeat_byte(0xB2),
    };
    let streamer = Streamer::with_stores(provider, funder(), MemStores::new()).holders(holders);
    let (mut reader, mut drive) = streamer
        .open(
            root,
            ProvenSize::assume_for_tests(total),
            &PullConfig::default(),
            Arc::new(NoCache),
            stop(),
        )
        .await?;
    let mut out = Vec::new();
    drive.alongside(reader.read_to_end(&mut out)).await?;
    anyhow::ensure!(out == blob, "every verified byte reaches the reader");
    let err = drive
        .finish()
        .await
        .err()
        .ok_or_else(|| anyhow::anyhow!("finish must report the late escrow"))?;
    let tx = alloy::primitives::TxHash::repeat_byte(0xab).to_string();
    anyhow::ensure!(format!("{err:#}").contains(&tx), "the tx is named: {err:#}");
    Ok(())
}

/// A stream whose fetch ends cleanly finishes cleanly.
#[tokio::test]
async fn finish_after_a_clean_stream_is_ok() -> anyhow::Result<()> {
    let blob = payload(1_500_000);
    let (source, ledger) = paying_source(blob.clone())?;
    let (root, total) = (source.root(), source.total_bytes());
    let scratch = tempfile::tempdir()?;
    let streamer = streamer(vec![candidate(source, ledger, 0xA1)], scratch.path())?;
    let (mut reader, mut drive) = streamer
        .open(
            root,
            ProvenSize::assume_for_tests(total),
            &PullConfig::default(),
            Arc::new(NoCache),
            stop(),
        )
        .await?;
    let mut out = Vec::new();
    drive.alongside(reader.read_to_end(&mut out)).await?;
    anyhow::ensure!(out == blob, "every verified byte reaches the reader");
    drive.finish().await
}

/// The chunk-group-aligned span a window's legs may open and pay for (ADR
/// 038), as `(start, end)`.
fn aligned_span(offset: u64, len: u64, total: u64) -> anyhow::Result<(u64, u64)> {
    let aligned = align_range(offset, len, total)?;
    Ok((aligned.fetch_start(), aligned.fetch_end()))
}

/// A range stream hands out exactly the requested byte window, however the
/// window sits against the chunk-group grid.
#[tokio::test]
async fn a_range_stream_yields_exactly_the_window() -> anyhow::Result<()> {
    let blob = payload(3 * 1024 * 1024 + 777);
    let (source, ledger) = paying_source(blob.clone())?;
    let total = source.total_bytes();
    let (offset, len) = (1_000_001u64, 500_000u64);
    let got = drain_range(
        source,
        ledger,
        total,
        (offset, len),
        Arc::new(NoCache),
        &PullConfig::default(),
    )
    .await?;
    let want = blob
        .get(usize::try_from(offset)?..usize::try_from(offset + len)?)
        .context("window inside the blob")?;
    anyhow::ensure!(
        got.len() == want.len(),
        "{} of {} bytes",
        got.len(),
        want.len()
    );
    anyhow::ensure!(got == want, "the window must be byte-identical");
    Ok(())
}

/// A range stream opens, and pays for, only the chunk-group-aligned span
/// around its window: never the bytes before or after it.
#[tokio::test]
async fn a_range_stream_opens_only_the_aligned_span() -> anyhow::Result<()> {
    let blob = payload(3 * 1024 * 1024 + 777);
    let (source, ledger) = paying_source(blob.clone())?;
    let total = source.total_bytes();
    let probe = source.clone();
    let (offset, len) = (1_000_001u64, 500_000u64);
    drain_range(
        source,
        Arc::clone(&ledger),
        total,
        (offset, len),
        Arc::new(NoCache),
        &PullConfig::default(),
    )
    .await?;
    let (span_start, span_end) = aligned_span(offset, len, total)?;
    let opened = probe.opened_ranges();
    anyhow::ensure!(!opened.is_empty(), "the window was fetched");
    for &(start, fetch_len) in &opened {
        anyhow::ensure!(
            fetch_len > 0 && start >= span_start && start + fetch_len <= span_end,
            "leg ({start}, {fetch_len}) leaves the aligned span [{span_start}, {span_end})"
        );
    }
    // Payment counts wire bytes: the aligned span plus its bao proof, which
    // ADR 038 puts under one percent of the content.
    let paid = ledger.paid_bytes();
    let span = span_end - span_start;
    anyhow::ensure!(
        paid <= U256::from(span + span / 100) && paid < U256::from(blob.len() / 2),
        "paid {paid} bytes for a {len}-byte window of a {}-byte blob",
        blob.len()
    );
    Ok(())
}

/// A window that reaches past the blob's end streams to the proven size and
/// stops: no error, no hang.
#[tokio::test]
async fn a_window_past_the_end_stops_at_the_proven_size() -> anyhow::Result<()> {
    let blob = payload(1_500_000);
    let (source, ledger) = paying_source(blob.clone())?;
    let total = source.total_bytes();
    let offset = total - 100;
    let got = drain_range(
        source,
        ledger,
        total,
        (offset, 10_000),
        Arc::new(NoCache),
        &PullConfig::default(),
    )
    .await?;
    let want = blob
        .get(usize::try_from(offset)?..)
        .context("offset inside the blob")?;
    anyhow::ensure!(got == want, "{} of {} bytes", got.len(), want.len());
    Ok(())
}

/// A window that starts at or past the proven size is refused at open: the
/// caller knows the size and answers its own "range not satisfiable" before
/// any fetch.
#[tokio::test]
async fn a_window_past_the_proven_size_is_refused_at_open() -> anyhow::Result<()> {
    let blob = payload(100_000);
    let (source, ledger) = paying_source(blob)?;
    let root = source.root();
    let total = source.total_bytes();
    let probe = source.clone();
    let scratch = tempfile::tempdir()?;
    let streamer = streamer(vec![candidate(source, ledger, 0xA1)], scratch.path())?;
    let opened = streamer
        .open_range(
            root,
            ProvenSize::assume_for_tests(total),
            (total, 1),
            &PullConfig::default(),
            Arc::new(NoCache),
            stop(),
        )
        .await;
    anyhow::ensure!(
        opened.is_err(),
        "a window at or past the proven size must not open"
    );
    anyhow::ensure!(
        probe.opened_ranges().is_empty(),
        "nothing is fetched for it"
    );
    Ok(())
}

/// A cache that holds the window serves it straight from the cache, without
/// opening the source: the stream asks the cache for exactly the window.
#[tokio::test]
async fn a_cached_window_is_served_without_fetching() -> anyhow::Result<()> {
    let blob = payload(600_000);
    let (source, ledger) = paying_source(blob.clone())?;
    let root = source.root();
    let total = source.total_bytes();
    let probe = source.clone();
    let (offset, len) = (123_456u64, 70_000u64);
    let window = blob
        .get(usize::try_from(offset)?..usize::try_from(offset + len)?)
        .context("window inside the blob")?;
    let cache = Arc::new(MemoryBlobCache::new());
    cache
        .put(root, offset, Bytes::copy_from_slice(window))
        .await?;
    let scratch = tempfile::tempdir()?;
    let streamer = streamer(vec![candidate(source, ledger, 0xA1)], scratch.path())?;
    let (mut reader, mut drive) = streamer
        .open_range(
            root,
            ProvenSize::assume_for_tests(total),
            (offset, len),
            &PullConfig::default(),
            cache,
            stop(),
        )
        .await?;
    anyhow::ensure!(matches!(reader, VerifiedReader::Cached { .. }));
    let mut out = Vec::new();
    drive.alongside(reader.read_to_end(&mut out)).await?;
    let want = blob
        .get(usize::try_from(offset)?..usize::try_from(offset + len)?)
        .context("window inside the blob")?;
    anyhow::ensure!(out == want, "the cached window must be identical");
    anyhow::ensure!(
        probe.opened_ranges().is_empty(),
        "a cache hit opens no source"
    );
    Ok(())
}

/// Against a proven size of zero (the empty blob) only offset `0` opens: a
/// deeper window starts past the end.
#[tokio::test]
async fn a_window_past_zero_is_refused_for_an_empty_blob() -> anyhow::Result<()> {
    let blob = payload(100_000);
    let (source, ledger) = paying_source(blob)?;
    let root = source.root();
    let probe = source.clone();
    let scratch = tempfile::tempdir()?;
    let streamer = streamer(vec![candidate(source, ledger, 0xA1)], scratch.path())?;
    let opened = streamer
        .open_range(
            root,
            ProvenSize::assume_for_tests(0),
            (4_096, 1_000),
            &PullConfig::default(),
            Arc::new(NoCache),
            stop(),
        )
        .await;
    anyhow::ensure!(
        opened.is_err(),
        "a deep window into an empty blob must not open"
    );
    anyhow::ensure!(
        probe.opened_ranges().is_empty(),
        "nothing is fetched for it"
    );
    Ok(())
}

/// A range stream never tees its bytes to the cache: a window is not the
/// whole blob a revisit would be served.
#[tokio::test]
async fn a_range_stream_is_never_teed_to_the_cache() -> anyhow::Result<()> {
    let blob = payload(1_500_000);
    let (source, ledger) = paying_source(blob)?;
    let root = source.root();
    let total = source.total_bytes();
    let cache = Arc::new(MemoryBlobCache::new());
    drain_range(
        source,
        ledger,
        total,
        (4_096, 300_000),
        Arc::clone(&cache) as Arc<dyn BlobCache>,
        &PullConfig::default(),
    )
    .await?;
    anyhow::ensure!(
        cache.get(root, 0, total).await?.is_none(),
        "a window must not be cached as the blob"
    );
    Ok(())
}

/// The whole-blob window `(0, 0)` is the plain stream.
#[tokio::test]
async fn a_whole_blob_window_streams_the_whole_blob() -> anyhow::Result<()> {
    let blob = payload(1_500_000);
    let (source, ledger) = paying_source(blob.clone())?;
    let total = source.total_bytes();
    let got = drain_range(
        source,
        ledger,
        total,
        (0, 0),
        Arc::new(NoCache),
        &PullConfig::default(),
    )
    .await?;
    anyhow::ensure!(got == blob, "the whole-blob window must be the blob");
    Ok(())
}

/// A window that ends exactly where the cap on held bytes puts the store's
/// bound is still a bounded window: the fetch takes it and stops, instead of
/// following the bound past the cap and failing.
#[tokio::test]
async fn a_window_ending_at_the_cap_stays_bounded() -> anyhow::Result<()> {
    let blob = payload(6 * 1024 * 1024 + 99);
    let (source, ledger) = paying_source(blob.clone())?;
    let root = source.root();
    let total = source.total_bytes();
    let probe = source.clone();
    let cap = 1024 * 1024;
    let (offset, len) = (2 * 1024 * 1024, cap);
    let scratch = tempfile::tempdir()?;
    let streamer =
        streamer(vec![candidate(source, ledger, 0xA1)], scratch.path())?.max_blob_bytes(cap);
    let (mut reader, mut drive) = streamer
        .open_range(
            root,
            ProvenSize::assume_for_tests(total),
            (offset, len),
            &PullConfig::default(),
            Arc::new(NoCache),
            stop(),
        )
        .await?;
    let mut out = Vec::new();
    drive.alongside(reader.read_to_end(&mut out)).await?;
    drive.finish().await?;
    let want = blob
        .get(usize::try_from(offset)?..usize::try_from(offset + len)?)
        .context("window inside the blob")?;
    anyhow::ensure!(out == want, "{} of {} window bytes", out.len(), want.len());
    for &(start, fetch_len) in &probe.opened_ranges() {
        anyhow::ensure!(
            start + fetch_len <= offset + len,
            "leg ({start}, {fetch_len}) runs past the window's end"
        );
    }
    Ok(())
}

/// A node that signs a size it cannot prove opens no leg: its open fails
/// with [`crate::UnprovenSize`], its ranges move to the honest node, and the
/// stream carries every byte of the blob from it.
#[tokio::test]
async fn a_lying_source_is_passed_over_for_an_honest_one() -> anyhow::Result<()> {
    let blob = payload(600_000);
    let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
    let honest = ScriptedSource::new(blob.clone())?.paying(Arc::clone(&ledger));
    let (root, total) = (honest.root(), honest.total_bytes());
    let liar = ScriptedSource::new(blob.clone())?
        .signing_size(total - 1)
        .paying(Arc::clone(&ledger));
    let asked_liar = liar.clone();
    let scratch = tempfile::tempdir()?;
    let streamer = streamer(
        vec![
            candidate(liar, Arc::clone(&ledger), 0xA1),
            candidate(honest, ledger, 0xA2),
        ],
        scratch.path(),
    )?;
    let (mut reader, mut drive) = streamer
        .open(
            root,
            ProvenSize::assume_for_tests(total),
            &PullConfig::default(),
            Arc::new(NoCache),
            stop(),
        )
        .await?;
    let mut out = Vec::new();
    drive.alongside(reader.read_to_end(&mut out)).await?;
    drive.finish().await?;
    anyhow::ensure!(out == blob, "the stream must carry the honest bytes");
    anyhow::ensure!(
        !asked_liar.opened_ranges().is_empty(),
        "the liar was asked and refused"
    );
    Ok(())
}

/// A store type other than the default, delegating to a [`ClientRangedStore`].
/// With its flag set, a read longer than the reader's chunk (only the whole-blob
/// cache copy asks for one) fails.
struct WrappedStore(crate::ClientRangedStore, bool);

impl decdn_bao_range::RangedStore for WrappedStore {
    fn total_bytes(&self) -> u64 {
        self.0.total_bytes()
    }
    fn present_ranges(&self) -> decdn_bao_range::RangedFuture<'_, bao_tree::ChunkRanges> {
        self.0.present_ranges()
    }
    fn missing_ranges(
        &self,
        byte_offset: u64,
        byte_len: u64,
    ) -> decdn_bao_range::RangedFuture<'_, bao_tree::ChunkRanges> {
        self.0.missing_ranges(byte_offset, byte_len)
    }
    fn admit(
        &self,
        range: AlignedRange,
        bao_bytes: Bytes,
    ) -> decdn_bao_range::RangedFuture<'_, ()> {
        self.0.admit(range, bao_bytes)
    }
    fn read(&self, byte_offset: u64, byte_len: u64) -> decdn_bao_range::RangedFuture<'_, Bytes> {
        if self.1 && byte_len > super::MAX_READ_CHUNK {
            return Box::pin(async {
                Err(decdn_bao_range::RangedStoreError::Backend(
                    "injected read failure".into(),
                ))
            });
        }
        self.0.read(byte_offset, byte_len)
    }
    fn is_complete(&self) -> decdn_bao_range::RangedFuture<'_, bool> {
        self.0.is_complete()
    }
    fn finalize(&self) -> decdn_bao_range::RangedFuture<'_, ()> {
        self.0.finalize()
    }
}

impl IngestStore for WrappedStore {
    fn ingest_stream<'a, R>(
        &'a self,
        range: &'a AlignedRange,
        reader: R,
        on_progress: Option<&'a (dyn Fn(u64) + Send + Sync)>,
        claimed_total: u64,
        stop_at: Option<&'a std::sync::atomic::AtomicU64>,
    ) -> crate::source::IngestFuture<'a, R>
    where
        R: crate::source::BaoRangeReader + 'a,
    {
        IngestStore::ingest_stream(&self.0, range, reader, on_progress, claimed_total, stop_at)
    }
    fn proven(&self) -> Option<u64> {
        IngestStore::proven(&self.0)
    }
    fn prove_size(&self, size: ProvenSize) {
        IngestStore::prove_size(&self.0, size);
    }
}

impl StreamStore for WrappedStore {
    fn present_grew(&self) -> &tokio::sync::Notify {
        StreamStore::present_grew(&self.0)
    }
}

/// Opens a [`WrappedStore`] in its scratch stores and counts the opens.
struct WrappedStores {
    inner: ScratchStores<'static>,
    opened: std::sync::atomic::AtomicUsize,
    /// Whether each store it opens fails a whole-blob read.
    fail_whole_reads: bool,
}

impl StreamStores for WrappedStores {
    type Store = WrappedStore;

    async fn open(&self, hash: [u8; 32], total_bytes: u64) -> anyhow::Result<WrappedStore> {
        self.opened
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(WrappedStore(
            self.inner.open(hash, total_bytes).await?,
            self.fail_whole_reads,
        ))
    }
}

/// A streamer built with caller-supplied stores fills the store they open,
/// and the stream it reads back is the blob.
#[tokio::test]
async fn a_stream_fills_the_store_its_stores_open() -> anyhow::Result<()> {
    let blob = payload(1_500_000);
    let (source, ledger) = paying_source(blob.clone())?;
    let root = source.root();
    let scratch = tempfile::tempdir()?;
    let stores = WrappedStores {
        inner: ScratchStores::new(Box::leak(scratch.path().to_path_buf().into_boxed_path())),
        opened: std::sync::atomic::AtomicUsize::new(0),
        fail_whole_reads: false,
    };
    let sources = StaticSources::new(vec![candidate(source, ledger, 0xA1)])?;
    let holders = sources.holders();
    let streamer = Streamer::with_stores(sources, funder(), &stores).holders(holders);
    let (mut reader, mut drive) = streamer
        .open(
            root,
            ProvenSize::assume_for_tests(u64::try_from(blob.len())?),
            &PullConfig::default(),
            Arc::new(NoCache),
            stop(),
        )
        .await?;
    let mut out = Vec::new();
    drive.alongside(reader.read_to_end(&mut out)).await?;
    drive.finish().await?;
    anyhow::ensure!(out == blob, "the stream must be byte-identical");
    anyhow::ensure!(
        stores.opened.load(std::sync::atomic::Ordering::SeqCst) == 1,
        "the stream opens exactly one store through its stores"
    );
    Ok(())
}

/// A store read that fails in the whole-blob cache copy does not fail the
/// stream, and it leaves a debug line with the step that failed and its cause
/// (#3101).
#[tokio::test]
async fn a_failed_cache_copy_read_logs_and_keeps_the_stream() -> anyhow::Result<()> {
    let blob = payload(1_500_000);
    let (source, ledger) = paying_source(blob.clone())?;
    let root = source.root();
    let scratch = tempfile::tempdir()?;
    let stores = WrappedStores {
        inner: ScratchStores::new(Box::leak(scratch.path().to_path_buf().into_boxed_path())),
        opened: std::sync::atomic::AtomicUsize::new(0),
        fail_whole_reads: true,
    };
    let sources = StaticSources::new(vec![candidate(source, ledger, 0xA1)])?;
    let holders = sources.holders();
    let streamer = Streamer::with_stores(sources, funder(), &stores).holders(holders);
    let cache = Arc::new(MemoryBlobCache::new());

    let log = CapturedLog::default();
    let sink = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .with_ansi(false)
        .with_writer(move || sink.clone())
        .finish();
    // `set_default` is per-thread: the test runtime drives the stream on this one.
    let guard = tracing::subscriber::set_default(subscriber);
    let drained = async {
        let (mut reader, mut drive) = streamer
            .open(
                root,
                ProvenSize::assume_for_tests(u64::try_from(blob.len())?),
                &PullConfig::default(),
                cache.clone(),
                stop(),
            )
            .await?;
        let mut out = Vec::new();
        drive.alongside(reader.read_to_end(&mut out)).await?;
        drive.finish().await?;
        anyhow::Ok(out)
    }
    .await;
    drop(guard);

    anyhow::ensure!(drained? == blob, "the stream still drains correctly");
    anyhow::ensure!(
        cache
            .get(root, 0, u64::try_from(blob.len())?)
            .await?
            .is_none(),
        "a failed read writes nothing to the cache"
    );
    let text = log.text();
    let line = text
        .lines()
        .find(|line| line.contains("the stream's cache copy failed"))
        .with_context(|| format!("no cache-copy failure line in: {text}"))?;
    anyhow::ensure!(line.contains("DEBUG"), "logged at debug: {line}");
    anyhow::ensure!(
        line.contains("read the whole blob from the stream store"),
        "names the step: {line}"
    );
    anyhow::ensure!(
        line.contains("injected read failure"),
        "keeps the store error's cause: {line}"
    );
    Ok(())
}

/// A drive that ends with an error while the outcome lock is poisoned still
/// records it, and the reader gets that error rather than a lock failure.
#[tokio::test]
async fn a_poisoned_outcome_lock_still_carries_the_drives_error() -> anyhow::Result<()> {
    use std::sync::atomic::AtomicU64;
    use tokio::sync::Notify;

    let total = 1024;
    let state = Arc::new(super::StreamState {
        store: crate::ClientRangedStore::in_memory([0; 32], total),
        cursor: AtomicU64::new(0),
        start: 0,
        end: None,
        size: ProvenSize::assume_for_tests(total),
        consumed: Notify::new(),
        progressed: Notify::new(),
        outcome: Mutex::new(None),
    });
    let holder = Arc::clone(&state);
    let poisoner = std::thread::spawn(move || {
        let _slot = holder.outcome.lock();
        #[allow(clippy::panic)] // the panic under test poisons the lock on purpose
        {
            panic!("poison the outcome lock");
        }
    });
    anyhow::ensure!(poisoner.join().is_err(), "the thread panics");
    anyhow::ensure!(state.outcome.is_poisoned(), "the lock is poisoned");

    state.finish(Err(anyhow::anyhow!("the drive's real error")));
    state.finish(Ok(()));

    let outcome = state.outcome().context("the outcome is recorded")?;
    let err = outcome.err().context("the first result, an error, wins")?;
    anyhow::ensure!(
        err.to_string().contains("the drive's real error"),
        "the reader sees the drive's error: {err}"
    );
    Ok(())
}

/// [`PullConfig::min_throughput_bps`] reaches the fetch under a stream: the
/// stream moves off a source below the target, and stays without one.
#[tokio::test(start_paused = true)]
async fn a_stream_moves_off_a_source_below_its_target() -> anyhow::Result<()> {
    let blob = payload(12 * 1024 * 1024);
    for target in [std::num::NonZeroU64::new(1 << 20), None] {
        let paced = |millis| -> anyhow::Result<_> {
            let (source, ledger) = paying_source(blob.clone())?;
            Ok((source.throttled(Duration::from_millis(millis)), ledger))
        };
        // 200 KiB/s and 16 MiB/s.
        let ((slow, slow_ledger), (fast, fast_ledger)) = (paced(80)?, paced(1)?);
        let sources = StaticSources::new(vec![
            candidate(slow.clone(), slow_ledger, 1),
            candidate(fast.clone(), fast_ledger, 2),
        ])?;
        let mut holders = sources.holders();
        if let Some(standby) = holders.last_mut() {
            standby.role = crate::SourceRole::Standby;
        }
        let streamer = Streamer::with_stores(sources, funder(), MemStores::new()).holders(holders);
        let config = PullConfig::new()
            .with_read_ahead_bytes(u64::MAX)
            .with_min_throughput_bps(target);
        let size = ProvenSize::assume_for_tests(blob.len() as u64);
        let (mut reader, mut drive) = streamer
            .open(slow.root(), size, &config, Arc::new(NoCache), stop())
            .await?;
        let mut out = Vec::new();
        drive
            .alongside(tokio::io::AsyncReadExt::read_to_end(&mut reader, &mut out))
            .await?;
        drive.finish().await?;
        assert!(out == blob, "the stream is the blob");
        assert_eq!(fast.opened_ranges().is_empty(), target.is_none());
    }
    Ok(())
}
