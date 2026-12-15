//! Reads at any offset of one blob, served from paced streams
//! ([`Streamer`]): what [`super::BundlePuller::stream_blob`] runs on.
//!
//! A *run* is one stream from an offset to the end of the blob. Reads that
//! follow each other continue one run, which fetches no more than its
//! read-ahead past the last read. A read elsewhere is answered from the store
//! when the store holds its bytes; otherwise the run ends and another starts at
//! the read's offset. Every run of one reader fills the same store and fetches
//! only what is missing from it, so no stored byte is paid for twice. A run
//! that ends in the middle of its fetch loses what it had paid for and not
//! stored yet, which lies within its read-ahead.

use std::future::Future;
use std::pin::Pin;

use bytes::Bytes;
use futures_util::StreamExt as _;
use futures_util::stream::FuturesUnordered;
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;

use decdn_common::redact::sanitize_err_chain;

use crate::pacer::PULL_WINDOW_FLOOR;
use crate::source::Funder;
use crate::source_set::SourceProvider;
use crate::stop::Halted;
use crate::streamer::{LiveReader, StreamDrive, StreamStore, StreamStores, Streamer};
use crate::{NoCache, ProvenSize, PullConfig, StopPolicy, VerifiedReader};

/// One read of a streamed blob ([`super::BundlePuller::stream_blob`]).
#[derive(Debug)]
pub struct BlobRead {
    /// The blob offset of the first byte to read.
    pub offset: u64,
    /// The most bytes to answer with. `0` asks for the blob's size alone.
    pub max_len: usize,
    /// Where the answer goes. A caller that drops its receiver gives the read
    /// up.
    pub reply: oneshot::Sender<anyhow::Result<BlobPart>>,
}

/// The answer to a [`BlobRead`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct BlobPart {
    /// Verified bytes from the read's offset: at least one and at most
    /// [`BlobRead::max_len`], and at most 1 MiB. None at or past the end of the
    /// blob, and for a `max_len` of 0.
    pub bytes: Bytes,
    /// The blob's size.
    pub total_bytes: u64,
}

impl BlobPart {
    /// `bytes` of a blob of `size`.
    pub(super) const fn new(bytes: Bytes, size: ProvenSize) -> Self {
        Self {
            bytes,
            total_bytes: size.get(),
        }
    }
}

/// A read that failed, unanswered, and why. No further read is served.
#[derive(Debug)]
pub(super) struct FailedRead {
    pub(super) read: BlobRead,
    pub(super) error: anyhow::Error,
    /// The fetch had already failed when the read came: no read waited on it,
    /// and this one has not been tried.
    pub(super) untried: bool,
    /// Whether the server answered another read before this one.
    pub(super) answered: bool,
}

/// A read's error, and whether the fetch failed before the read
/// ([`FailedRead::untried`]).
struct Fault {
    error: anyhow::Error,
    untried: bool,
}

impl<E: Into<anyhow::Error>> From<E> for Fault {
    fn from(error: E) -> Self {
        Self {
            error: error.into(),
            untried: false,
        }
    }
}

/// How far past a run's verified bytes a read still continues the run: the
/// smallest window a stream keeps in flight. A read further on starts a run
/// there rather than wait for, and pay for, the bytes between.
const SKIP_AHEAD: u64 = PULL_WINDOW_FLOOR;

/// Records the lanes' voucher watermarks once a run has ended.
pub(super) type Persist<'a> = &'a (dyn Fn() -> Pin<Box<dyn Future<Output = ()> + 'a>> + 'a);

/// Ended runs whose lane builds are still in flight, polled to their end
/// beside the reads that follow them.
type Ending<'a> = FuturesUnordered<Pin<Box<dyn Future<Output = ()> + 'a>>>;

/// One stream from an offset to the end of the blob.
struct Run<'a, S> {
    reader: LiveReader<S>,
    drive: StreamDrive<'a, S>,
    /// This run's own halt, on the reader's clock.
    stop: StopPolicy,
}

impl<S: StreamStore> Run<'_, S> {
    /// Whether a read at `offset` continues this run: it moves forward, to a
    /// byte that is verified or about to be ([`SKIP_AHEAD`]).
    async fn reaches(&self, offset: u64) -> anyhow::Result<bool> {
        let position = self.reader.position();
        if offset <= position {
            return Ok(offset == position);
        }
        let verified = self.reader.frontier().await?.max(position);
        Ok(offset <= verified.saturating_add(SKIP_AHEAD))
    }
}

/// Serves the reads of one blob over one set of sources.
pub(super) struct BlobReads<'a, O: StreamStores, Open> {
    pub(super) hash: [u8; 32],
    pub(super) size: ProvenSize,
    pub(super) config: PullConfig,
    /// The reader's stop policy. Each run takes its clock and limit, with a
    /// halt of its own.
    pub(super) stop: &'a StopPolicy,
    /// Builds each run's streamer, every one over the same stores.
    pub(super) streamer: Open,
    pub(super) persist: Persist<'a>,
    run: Option<Run<'a, O::Store>>,
    ending: Ending<'a>,
}

impl<'a, O, Open, P, F> BlobReads<'a, O, Open>
where
    Open: Fn() -> Streamer<'a, P, F, O>,
    P: SourceProvider + 'a,
    F: Funder + 'a,
    O: StreamStores,
    O::Store: 'a,
{
    /// A server for the blob `hash` of `size` bytes, with no run yet.
    pub(super) fn new(
        (hash, size): ([u8; 32], ProvenSize),
        config: PullConfig,
        stop: &'a StopPolicy,
        streamer: Open,
        persist: Persist<'a>,
    ) -> Self {
        Self {
            hash,
            size,
            config,
            stop,
            streamer,
            persist,
            run: None,
            ending: FuturesUnordered::new(),
        }
    }

    /// Answer `read`, then every read of `reads`, until `reads` closes or
    /// `cancel` fires. Between reads the run fills its read-ahead and then
    /// waits.
    ///
    /// Returns once every run has ended and its lane builds are settled, or
    /// dropped after [`super::engine::GROUP_DRAIN`].
    ///
    /// # Errors
    ///
    /// The first read that fails, for the caller to try again or answer.
    pub(super) async fn serve(
        mut self,
        mut read: BlobRead,
        reads: &mut mpsc::Receiver<BlobRead>,
        cancel: &CancellationToken,
    ) -> Result<(), FailedRead> {
        let mut answered = false;
        let served = loop {
            let answer = tokio::select! {
                biased;
                () = cancel.cancelled() => break Ok(()),
                // The caller gave the read up. What it fetched stays in the
                // store, and the run goes on.
                () = read.reply.closed() => None,
                answer = self.answer(read.offset, read.max_len) => Some(answer),
            };
            match answer {
                None => {}
                Some(Ok(bytes)) => {
                    // A caller that has left meanwhile finds the bytes in the
                    // store if it reads them again.
                    let _left = read.reply.send(Ok(BlobPart::new(bytes, self.size)));
                    answered = true;
                }
                Some(Err(Fault { error, untried })) => {
                    break Err(FailedRead {
                        read,
                        error,
                        untried,
                        answered,
                    });
                }
            }
            let next = beside(
                self.run.as_mut().map(|run| &mut run.drive),
                &mut self.ending,
                reads.recv(),
            );
            read = match cancel.run_until_cancelled(next).await.flatten() {
                Some(read) => read,
                None => break Ok(()),
            };
        };
        self.end_run();
        while self.ending.next().await.is_some() {}
        served
    }

    /// Up to `max_len` bytes at `offset`, none at or past the end. Dropping
    /// the future loses no byte.
    async fn answer(&mut self, offset: u64, max_len: usize) -> Result<Bytes, Fault> {
        if max_len == 0 || offset >= self.size.get() {
            return Ok(Bytes::new());
        }
        if let Some(run) = &mut self.run {
            if run.drive.has_failed()
                && let Some(held) = run.reader.held(offset, max_len).await?
            {
                return Ok(held);
            }
            if let Some(error) = run.drive.take_error() {
                return Err(Fault {
                    error,
                    untried: true,
                });
            }
            if !run.reaches(offset).await? {
                if let Some(held) = run.reader.held(offset, max_len).await? {
                    return Ok(held);
                }
                self.end_run();
            }
        }
        if self.run.is_none() {
            let open = open_run(
                (self.streamer)(),
                (self.hash, self.size, offset),
                &self.config,
                self.stop,
            );
            self.run = Some(
                beside(
                    None::<&mut StreamDrive<'_, O::Store>>,
                    &mut self.ending,
                    open,
                )
                .await?,
            );
        }
        let Some(Run { reader, drive, .. }) = &mut self.run else {
            return Err(anyhow::anyhow!("a read has no run to read from").into());
        };
        reader.skip_to(offset);
        let next = beside(Some(&mut *drive), &mut self.ending, reader.next(max_len)).await;
        match next {
            Ok(bytes) if bytes.is_empty() => Err(anyhow::anyhow!(
                "the stream ended at byte {offset} of {}",
                self.size.get()
            )
            .into()),
            Ok(bytes) => Ok(bytes),
            // The reader carries only the fetch error's message.
            Err(message) => Err(drive.take_error().unwrap_or_else(|| message.into()).into()),
        }
    }

    /// Halt the run, and leave it to end beside the reads that follow
    /// ([`Ending`]): a lane build in flight may be in the middle of an
    /// on-chain top-up, so it is not dropped.
    fn end_run(&mut self) {
        let Some(Run {
            reader,
            mut drive,
            stop,
        }) = self.run.take()
        else {
            return;
        };
        drop(reader);
        stop.halt();
        let persist = self.persist;
        self.ending.push(Box::pin(async move {
            match tokio::time::timeout(super::engine::GROUP_DRAIN, drive.finish()).await {
                Ok(Ok(())) => {}
                Ok(Err(error)) if error.is::<Halted>() => {}
                // The puller's escrow handle holds any escrow it names.
                Ok(Err(error)) => tracing::debug!(
                    error = %sanitize_err_chain(&error),
                    "a stream ended with an error after its reader moved on"
                ),
                Err(_elapsed) => tracing::warn!(
                    "a stream did not end in time after its reader moved on and was dropped"
                ),
            }
            drop(drive);
            persist().await;
        }));
    }
}

/// Open a run of `streamer` from `offset` to the end of the blob.
async fn open_run<'a, P, F, O>(
    streamer: Streamer<'a, P, F, O>,
    (hash, size, offset): ([u8; 32], ProvenSize, u64),
    config: &PullConfig,
    stop: &StopPolicy,
) -> anyhow::Result<Run<'a, O::Store>>
where
    P: SourceProvider + 'a,
    F: Funder + 'a,
    O: StreamStores,
{
    // The time the reader spent away is no lack of progress.
    stop.clock.tick();
    let stop = stop.next_pass();
    let (reader, drive) = streamer
        .open_range(
            hash,
            size,
            (offset, 0),
            config,
            std::sync::Arc::new(NoCache),
            stop.clone(),
        )
        .await?;
    match reader {
        VerifiedReader::Live(reader) => Ok(Run {
            reader,
            drive,
            stop,
        }),
        VerifiedReader::Cached { .. } => Err(anyhow::anyhow!(
            "a stream with no cache was served from one"
        )),
    }
}

/// Run `work` to its end while `drive` fetches and the `ending` runs drain.
async fn beside<S, T>(
    drive: Option<&mut StreamDrive<'_, S>>,
    ending: &mut Ending<'_>,
    work: impl Future<Output = T>,
) -> T {
    let work = async move {
        let mut work = std::pin::pin!(work);
        loop {
            tokio::select! {
                biased;
                Some(()) = ending.next() => {}
                out = &mut work => break out,
            }
        }
    };
    match drive {
        Some(drive) => drive.alongside(work).await,
        None => work.await,
    }
}

#[cfg(test)]
mod tests;
