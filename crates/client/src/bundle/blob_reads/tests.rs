use std::cell::Cell;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use alloy::primitives::{Address, B256, U256};
use alloy::signers::local::PrivateKeySigner;
use tokio_util::sync::CancellationToken;

use super::*;
use crate::source::{FakeFunder, Recovery, ScriptedSource, SourceFuture};
use crate::source_set::Holder;
use crate::{Cumulative, PoolContext, PoolLedger, ProgressClock, StaticSources, StreamCandidate};

const MIB: u64 = 1024 * 1024;

/// How long the lane of the holder that never answers takes to fail.
const DEAD_BUILD: Duration = Duration::from_secs(20);

/// A holder that builds a fresh lane for every run, all on one ledger, and
/// optionally a second one whose lane never builds.
struct Holders {
    source: ScriptedSource,
    ledger: Arc<PoolLedger>,
    with_dead_one: bool,
}

impl Holders {
    const LIVE: Address = Address::repeat_byte(0xA1);
    const DEAD: Address = Address::repeat_byte(0xB2);

    fn lane(&self, provider: Address) -> StreamCandidate<ScriptedSource> {
        let ctx = PoolContext {
            pool_id: B256::ZERO,
            provider,
            deposit: U256::from(u128::MAX),
            client_signer: Arc::new(PrivateKeySigner::random()),
            voucher_domain: decdn_incentive::operator_registry_domain(1, Address::ZERO),
            prior_bytes_delivered: U256::ZERO,
            prior_amount: U256::ZERO,
            client_binding: None,
            capability: None,
            paid_reader: None,
        };
        StreamCandidate::new(
            self.source.clone(),
            Arc::new(std::sync::Mutex::new(ctx)),
            Arc::clone(&self.ledger),
        )
    }
}

impl SourceProvider for Holders {
    type Source = ScriptedSource;

    fn discover(&self, _hash: [u8; 32]) -> SourceFuture<'_, Vec<Holder>> {
        let mut lanes = vec![self.lane(Self::LIVE)];
        if self.with_dead_one {
            lanes.push(self.lane(Self::DEAD));
        }
        Box::pin(async { Ok(StaticSources::new(lanes)?.holders()) })
    }

    fn connect<'a>(
        &'a self,
        holder: &'a Holder,
        _ended: &'a CancellationToken,
    ) -> SourceFuture<'a, StreamCandidate<ScriptedSource>> {
        Box::pin(async {
            if holder.provider == Self::DEAD {
                tokio::time::sleep(DEAD_BUILD).await;
                anyhow::bail!("no answer");
            }
            Ok(self.lane(holder.provider))
        })
    }
}

/// Fill stores in memory, so a test on a paused clock sees all of their work.
struct MemStores(iroh_blobs::api::Store);

impl StreamStores for MemStores {
    type Store = crate::ClientRangedStore;

    async fn open(&self, hash: [u8; 32], total_bytes: u64) -> anyhow::Result<Self::Store> {
        crate::ClientRangedStore::open_in(self.0.clone(), hash, total_bytes, None).await
    }
}

fn payload(len: u64) -> anyhow::Result<Vec<u8>> {
    let mut out = vec![0u8; usize::try_from(len)?];
    blake3::Hasher::new().finalize_xof().fill(&mut out);
    Ok(out)
}

/// The caller's side: sends one read at a time and waits for its answer.
struct Caller {
    reads: mpsc::Sender<BlobRead>,
    /// How often the server recorded the lanes' vouchers.
    recorded: Rc<Cell<usize>>,
}

impl Caller {
    /// Send a read, and return where its answer comes.
    async fn ask(
        &self,
        offset: u64,
        max_len: usize,
    ) -> anyhow::Result<oneshot::Receiver<anyhow::Result<BlobPart>>> {
        let (reply, answer) = oneshot::channel();
        self.reads
            .send(BlobRead {
                offset,
                max_len,
                reply,
            })
            .await?;
        Ok(answer)
    }

    async fn read(&self, offset: u64, max_len: usize) -> anyhow::Result<BlobPart> {
        self.ask(offset, max_len).await?.await?
    }

    /// Read until `len` bytes from `offset` have come.
    async fn read_all(&self, offset: u64, len: u64) -> anyhow::Result<Vec<u8>> {
        let mut out = Vec::new();
        loop {
            let got = u64::try_from(out.len())?;
            if got >= len {
                return Ok(out);
            }
            let part = self.read(offset + got, usize::try_from(len - got)?).await?;
            anyhow::ensure!(!part.bytes.is_empty(), "the blob ended {got} bytes in");
            out.extend_from_slice(&part.bytes);
        }
    }
}

/// `blob[offset..offset + len]`.
fn slice(blob: &[u8], offset: u64, len: u64) -> anyhow::Result<&[u8]> {
    blob.get(usize::try_from(offset)?..usize::try_from(offset + len)?)
        .ok_or_else(|| anyhow::anyhow!("outside the blob"))
}

/// The smallest read-ahead a stream runs on.
fn small_window() -> PullConfig {
    PullConfig::new().with_read_ahead_bytes(PULL_WINDOW_FLOOR)
}

/// [`serve_from`] one holder.
async fn serve<T>(
    source: &ScriptedSource,
    give_up_after: Option<Duration>,
    cancel: &CancellationToken,
    script: impl AsyncFnOnce(Caller) -> anyhow::Result<T>,
) -> anyhow::Result<(Result<(), FailedRead>, T)> {
    serve_from((source, false), give_up_after, cancel, script).await
}

/// Serve the reads `script` sends from `source`, beside a holder that never
/// answers if asked, and return how the server ended and what `script`
/// returned. The reader closes when `script` returns.
async fn serve_from<T>(
    (source, with_dead_one): (&ScriptedSource, bool),
    give_up_after: Option<Duration>,
    cancel: &CancellationToken,
    script: impl AsyncFnOnce(Caller) -> anyhow::Result<T>,
) -> anyhow::Result<(Result<(), FailedRead>, T)> {
    let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
    let sources = Holders {
        source: source.clone().paying(Arc::clone(&ledger)),
        ledger,
        with_dead_one,
    };
    let stores = MemStores(iroh_blobs::api::Store::from(
        iroh_blobs::store::mem::MemStore::new(),
    ));
    let stop = StopPolicy::new(false, give_up_after, Arc::new(ProgressClock::new()));
    let streamer = || {
        Streamer::with_stores(
            &sources,
            FakeFunder::new(Recovery::ToppedUp(U256::from(u128::MAX))),
            &stores,
        )
    };
    let recorded = Rc::new(Cell::new(0));
    let persist = || -> Pin<Box<dyn Future<Output = ()> + '_>> {
        Box::pin(async { recorded.set(recorded.get() + 1) })
    };
    let blob_reads = BlobReads::new(
        (
            source.root(),
            ProvenSize::assume_for_tests(source.total_bytes()),
        ),
        small_window(),
        &stop,
        streamer,
        &persist,
    );
    let (tx, mut rx) = mpsc::channel(1);
    let serving = async {
        match rx.recv().await {
            Some(first) => blob_reads.serve(first, &mut rx, cancel).await,
            None => Ok(()),
        }
    };
    let (served, returned) = tokio::join!(
        serving,
        script(Caller {
            reads: tx,
            recorded: Rc::clone(&recorded),
        })
    );
    Ok((served, returned?))
}

/// The total bytes of `ranges` that two of them both cover.
fn opened_twice(source: &ScriptedSource) -> u64 {
    let mut ranges = source.opened_ranges();
    ranges.sort_unstable();
    let mut end = 0;
    let mut twice = 0;
    for (start, len) in ranges {
        twice += end.min(start + len).saturating_sub(start);
        end = end.max(start + len);
    }
    twice
}

/// Reads that follow each other hand out the blob, whole and in order, and
/// the read at the end is empty.
#[tokio::test]
async fn reads_in_order_hand_out_the_blob() -> anyhow::Result<()> {
    let blob = payload(3 * MIB + 4321)?;
    let source = ScriptedSource::new(blob.clone())?;
    let total = source.total_bytes();
    let (served, got) = serve(&source, None, &CancellationToken::new(), async |caller| {
        let got = caller.read_all(0, total).await?;
        let end = caller.read(total, 10).await?;
        anyhow::ensure!(end.bytes.is_empty() && end.total_bytes == total);
        Ok(got)
    })
    .await?;
    anyhow::ensure!(served.is_ok() && got == blob);
    anyhow::ensure!(opened_twice(&source) == 0, "{:?}", source.opened_ranges());
    Ok(())
}

/// A size lookup and a read past the end open no stream.
#[tokio::test]
async fn a_read_with_no_byte_opens_nothing() -> anyhow::Result<()> {
    let source = ScriptedSource::new(payload(MIB)?)?;
    let (_, ()) = serve(&source, None, &CancellationToken::new(), async |caller| {
        for (offset, len) in [(0, 0), (MIB, 1), (u64::MAX, usize::MAX)] {
            let part = caller.read(offset, len).await?;
            anyhow::ensure!(part.bytes.is_empty() && part.total_bytes == MIB);
        }
        Ok(())
    })
    .await?;
    anyhow::ensure!(source.opened_ranges().is_empty());
    Ok(())
}

/// A read far ahead starts a stream there: the bytes between are never
/// fetched. Going back to bytes already fetched opens nothing.
#[tokio::test]
async fn a_jump_skips_the_gap_and_going_back_is_free() -> anyhow::Result<()> {
    let blob = payload(16 * MIB)?;
    let source = ScriptedSource::new(blob.clone())?;
    let tail = 14 * MIB;
    let (served, ()) = serve(&source, None, &CancellationToken::new(), async |caller| {
        anyhow::ensure!(caller.read_all(0, MIB).await? == slice(&blob, 0, MIB)?);
        anyhow::ensure!(caller.read_all(tail, MIB).await? == slice(&blob, tail, MIB)?);
        // Let the read-ahead fill, so what opens next is the reads' doing.
        tokio::time::sleep(Duration::from_millis(300)).await;
        let opened = source.opened_ranges();
        anyhow::ensure!(caller.read_all(0, MIB).await? == slice(&blob, 0, MIB)?);
        anyhow::ensure!(
            source.opened_ranges() == opened,
            "held bytes open nothing: {opened:?} then {:?}",
            source.opened_ranges()
        );
        Ok(())
    })
    .await?;
    anyhow::ensure!(served.is_ok());
    let opened = source.opened_ranges();
    anyhow::ensure!(
        !opened
            .iter()
            .any(|&(start, len)| start < 10 * MIB && start + len > 5 * MIB),
        "the gap is never fetched: {opened:?}"
    );
    anyhow::ensure!(opened_twice(&source) == 0, "{opened:?}");
    Ok(())
}

/// Reading on past bytes an earlier stream left starts where they end.
#[tokio::test]
async fn reading_on_past_held_bytes_fetches_only_what_is_missing() -> anyhow::Result<()> {
    let blob = payload(16 * MIB)?;
    let source = ScriptedSource::new(blob.clone())?;
    let (served, got) = serve(&source, None, &CancellationToken::new(), async |caller| {
        caller.read_all(0, MIB).await?;
        caller.read_all(14 * MIB, 2 * MIB).await?;
        caller.read_all(0, 16 * MIB).await
    })
    .await?;
    anyhow::ensure!(served.is_ok() && got == blob);
    // A stream that stops can drop the batches it had not stored yet.
    let twice = opened_twice(&source);
    anyhow::ensure!(
        twice <= 2 * PULL_WINDOW_FLOOR,
        "{twice} bytes opened twice: {:?}",
        source.opened_ranges()
    );
    Ok(())
}

/// A jump into bytes the stream has fetched stays on it, and the stream
/// follows the reader from there.
#[tokio::test]
async fn a_short_jump_ahead_keeps_the_stream() -> anyhow::Result<()> {
    let blob = payload(6 * MIB)?;
    let source = ScriptedSource::new(blob.clone())?;
    let total = source.total_bytes();
    let jump = 600_000;
    let (served, got) = serve(&source, None, &CancellationToken::new(), async |caller| {
        caller.read(0, 1000).await?;
        caller.read_all(jump, total - jump).await
    })
    .await?;
    anyhow::ensure!(served.is_ok() && got == slice(&blob, jump, total - jump)?);
    anyhow::ensure!(opened_twice(&source) == 0, "{:?}", source.opened_ranges());
    Ok(())
}

/// A reader that stops reading pays for its read-ahead and no more, for
/// longer than the give-up limit, and then reads on.
#[tokio::test(start_paused = true)]
async fn a_paused_reader_stops_at_its_read_ahead() -> anyhow::Result<()> {
    let blob = payload(8 * MIB)?;
    let source = ScriptedSource::new(blob.clone())?;
    let limit = Duration::from_secs(30);
    let (served, got) = serve(
        &source,
        Some(limit),
        &CancellationToken::new(),
        async |caller| {
            let mut got = caller.read_all(0, 1000).await?;
            tokio::time::sleep(limit * 10).await;
            let opened = source.opened_bytes();
            anyhow::ensure!(
                opened <= 1000 + PULL_WINDOW_FLOOR + 2 * decdn_bao_range::CHUNK_GROUP_BYTES,
                "a paused reader opened {opened} bytes"
            );
            got.extend(caller.read_all(1000, 8 * MIB - 1000).await?);
            Ok(got)
        },
    )
    .await?;
    anyhow::ensure!(served.is_ok() && got == blob);
    Ok(())
}

/// A caller gives up a read that waits, and reads a little further on. It gets
/// the bytes of the second place, and no byte is fetched again.
#[tokio::test(start_paused = true)]
async fn a_read_given_up_does_not_answer_the_next() -> anyhow::Result<()> {
    let blob = payload(3 * MIB)?;
    let (open, gate) = tokio::sync::watch::channel(false);
    let source = ScriptedSource::new(blob.clone())?.gated_on(gate);
    let (served, got) = serve(&source, None, &CancellationToken::new(), async |caller| {
        let given_up = caller.ask(0, 1000).await?;
        while source.opened_ranges().is_empty() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        drop(given_up);
        let answer = caller.ask(20_000, 1000).await?;
        tokio::time::sleep(Duration::from_millis(10)).await;
        open.send(true)?;
        let part = answer.await??;
        anyhow::ensure!(!part.bytes.is_empty());
        anyhow::ensure!(part.bytes == slice(&blob, 20_000, u64::try_from(part.bytes.len())?)?);
        caller.read_all(0, 3 * MIB).await
    })
    .await?;
    anyhow::ensure!(served.is_ok() && got == blob);
    anyhow::ensure!(opened_twice(&source) == 0, "{:?}", source.opened_ranges());
    Ok(())
}

/// The vouchers of a stream are recorded once it ends, not once its reader
/// closes: an application can be killed in between.
#[tokio::test(start_paused = true)]
async fn a_stream_that_ends_records_its_vouchers() -> anyhow::Result<()> {
    let source = ScriptedSource::new(payload(16 * MIB)?)?;
    let (served, ()) = serve(&source, None, &CancellationToken::new(), async |caller| {
        caller.read(0, 1000).await?;
        anyhow::ensure!(caller.recorded.get() == 0);
        caller.read(12 * MIB, 1000).await?;
        tokio::time::sleep(Duration::from_secs(60)).await;
        anyhow::ensure!(caller.recorded.get() == 1, "{}", caller.recorded.get());
        Ok(())
    })
    .await?;
    anyhow::ensure!(served.is_ok());
    Ok(())
}

/// A fetch that gives up hands the read back, unanswered, with the fetch's
/// own typed error.
#[tokio::test(start_paused = true)]
async fn a_failed_read_comes_back_with_the_typed_error() -> anyhow::Result<()> {
    let source = ScriptedSource::new(payload(4 * MIB)?)?
        .refusing_opens_from(0, || anyhow::anyhow!("simulated transport reset"));
    let limit = Duration::from_secs(30);
    let (served, answer) = serve(
        &source,
        Some(limit),
        &CancellationToken::new(),
        async |caller| caller.ask(5, 10).await,
    )
    .await?;
    let Err(FailedRead {
        read,
        error,
        untried,
        answered,
    }) = served
    else {
        anyhow::bail!("the read must fail");
    };
    anyhow::ensure!(!untried && !answered && (read.offset, read.max_len) == (5, 10));
    anyhow::ensure!(
        error.downcast_ref::<crate::GaveUp>() == Some(&crate::GaveUp { idle: limit }),
        "{error:#}"
    );
    drop(answer);
    Ok(())
}

/// A fetch that fails while nobody reads hands the next read back as untried,
/// so the caller starts over with it.
#[tokio::test(start_paused = true)]
async fn a_read_after_the_fetch_failed_comes_back_untried() -> anyhow::Result<()> {
    let source = ScriptedSource::new(payload(8 * MIB)?)?
        .refusing_opens_from(1, || anyhow::anyhow!("simulated transport reset"));
    let limit = Duration::from_secs(30);
    let (served, _answer) = serve(
        &source,
        Some(limit),
        &CancellationToken::new(),
        async |caller| {
            // Everything the one open leg brings, so the next bytes are the
            // fetch's to deliver.
            let first = source_window();
            caller.read_all(0, first).await?;
            tokio::time::sleep(limit * 10).await;
            caller.ask(first, 10).await
        },
    )
    .await?;
    let Err(failed) = served else {
        anyhow::bail!("the read must come back");
    };
    anyhow::ensure!(failed.untried && failed.answered, "{:#}", failed.error);
    Ok(())
}

/// What a failed fetch had stored is read without it, and only a read past it
/// fails.
#[tokio::test(start_paused = true)]
async fn stored_bytes_outlive_the_fetch_that_failed() -> anyhow::Result<()> {
    let blob = payload(8 * MIB)?;
    let source = ScriptedSource::new(blob.clone())?
        .refusing_opens_from(1, || anyhow::anyhow!("simulated transport reset"));
    let limit = Duration::from_secs(30);
    let (served, _answer) = serve(
        &source,
        Some(limit),
        &CancellationToken::new(),
        async |caller| {
            let first = source_window();
            caller.read(0, 1000).await?;
            tokio::time::sleep(limit * 10).await;
            for (offset, len) in [(1000, first - 1000), (0, 1000)] {
                let got = caller.read_all(offset, len).await?;
                anyhow::ensure!(got == slice(&blob, offset, len)?, "{offset}");
            }
            caller.ask(first, 10).await
        },
    )
    .await?;
    let Err(failed) = served else {
        anyhow::bail!("the last read must fail");
    };
    anyhow::ensure!(failed.read.offset == source_window());
    Ok(())
}

/// The bytes the first leg of a small window brings.
fn source_window() -> u64 {
    PULL_WINDOW_FLOOR / decdn_bao_range::CHUNK_GROUP_BYTES * decdn_bao_range::CHUNK_GROUP_BYTES
}

/// A cancel ends the server in the middle of a read and drops its reply.
#[tokio::test]
async fn a_cancel_ends_a_waiting_read() -> anyhow::Result<()> {
    let (_gate, shut) = tokio::sync::watch::channel(false);
    let source = ScriptedSource::new(payload(MIB)?)?.gated_on(shut);
    let cancel = CancellationToken::new();
    let (served, answer) = serve(&source, None, &cancel, async |caller| {
        let answer = caller.ask(0, 10).await?;
        tokio::time::sleep(Duration::from_millis(50)).await;
        cancel.cancel();
        Ok(answer.await)
    })
    .await?;
    anyhow::ensure!(served.is_ok() && answer.is_err());
    Ok(())
}

/// A read elsewhere does not wait for the lane builds of the stream it ends,
/// and the server waits for them before it returns.
#[tokio::test(start_paused = true)]
async fn a_jump_does_not_wait_for_the_old_streams_builds() -> anyhow::Result<()> {
    let source = ScriptedSource::new(payload(8 * MIB)?)?;
    let start = tokio::time::Instant::now();
    let (served, jumped) = serve_from(
        (&source, true),
        None,
        &CancellationToken::new(),
        async |caller| {
            caller.read(0, 1000).await?;
            caller.read(6 * MIB, 1000).await?;
            Ok(start.elapsed())
        },
    )
    .await?;
    anyhow::ensure!(served.is_ok());
    anyhow::ensure!(jumped < Duration::from_secs(1), "the jump took {jumped:?}");
    anyhow::ensure!(
        start.elapsed() >= DEAD_BUILD,
        "the server left a lane build in flight after {:?}",
        start.elapsed()
    );
    Ok(())
}
