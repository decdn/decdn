//! One sponsored pull as its handle, the client's queue and the bundle
//! engine's observer all see it.

use std::collections::HashMap;
use std::sync::Arc;

use tokio::sync::{mpsc, watch};
use tokio_util::sync::CancellationToken;

use super::{Phase, Progress, PullRequest, SponsoredError, Summary};
use crate::bundle::{BundleObserver, FileObserver};

/// A pull's shared state.
#[derive(Debug)]
pub(super) struct PullState {
    /// Fired by the handle, or by the client as it closes.
    pub(super) cancel: CancellationToken,
    now: watch::Sender<Now>,
}

/// Where a pull stands.
#[derive(Debug, Default)]
struct Now {
    phase: Phase,
    /// The bytes of the distinct blobs, as far as the manifest declares them.
    total: Option<u64>,
    /// How many files the pull lands, once known.
    files_total: Option<u64>,
    /// The blobs the pull has started, by the first path each lands at. They
    /// outlive an attempt, so a file an earlier attempt landed still counts.
    blobs: HashMap<String, Blob>,
    result: Option<Result<Summary, SponsoredError>>,
}

/// One blob of a pull.
#[derive(Debug, Default)]
struct Blob {
    /// How many paths it lands at.
    paths: u64,
    received: u64,
    expected: u64,
    finished: bool,
}

impl PullState {
    pub(super) fn new(cancel: CancellationToken) -> Arc<Self> {
        Arc::new(Self {
            cancel,
            now: watch::Sender::new(Now::default()),
        })
    }

    /// Start the pull, unless it ended while it was queued.
    pub(super) fn begin(&self) -> bool {
        self.now.send_if_modified(|now| {
            let waiting = now.result.is_none();
            if waiting {
                now.phase = Phase::Finding;
            }
            waiting
        })
    }

    /// Cancel the pull. One still queued ends now; a running one ends once it
    /// has stopped.
    pub(super) fn cancel(&self) {
        self.cancel.cancel();
        self.now.send_if_modified(|now| {
            let queued = now.phase == Phase::Queued;
            if queued {
                now.finish(Err(SponsoredError::Cancelled));
            }
            queued
        });
    }

    /// End the pull with `result`, unless it has ended.
    pub(super) fn end(&self, result: Result<Summary, SponsoredError>) {
        self.now.send_if_modified(|now| {
            let running = now.result.is_none();
            if running {
                now.finish(result);
            }
            running
        });
    }

    /// The result, once the pull ends.
    pub(super) async fn ended(&self) -> Result<Summary, SponsoredError> {
        let mut now = self.now.subscribe();
        match now.wait_for(|now| now.result.is_some()).await {
            Ok(now) => now.result.clone().unwrap_or(Err(SponsoredError::Cancelled)),
            // Never: the sender lives in `self`.
            Err(_) => Err(SponsoredError::Cancelled),
        }
    }

    pub(super) fn set_phase(&self, phase: Phase) {
        self.now.send_modify(|now| now.phase = phase);
    }

    /// The pull lands `files` files.
    pub(super) fn plan(&self, files: usize) {
        let files = u64::try_from(files).unwrap_or(u64::MAX);
        self.now.send_modify(|now| now.files_total = Some(files));
    }

    pub(super) fn progress(&self) -> Progress {
        self.now.borrow().progress()
    }

    /// Change one blob's progress.
    fn blob(&self, key: &str, change: impl FnOnce(&mut Blob)) {
        self.now
            .send_modify(|now| change(now.blobs.entry(key.to_owned()).or_default()));
    }
}

impl Now {
    fn finish(&mut self, result: Result<Summary, SponsoredError>) {
        self.phase = Phase::Done;
        self.result = Some(result);
    }

    fn progress(&self) -> Progress {
        let sum = |of: fn(&Blob) -> u64| {
            self.blobs
                .values()
                .fold(0u64, |sum, blob| sum.saturating_add(of(blob)))
        };
        let total = self.total.or_else(|| {
            let all_started = self
                .files_total
                .is_some_and(|files| files > 0 && sum(|blob| blob.paths) >= files);
            let all_sized = self.blobs.values().all(|blob| blob.expected > 0);
            (all_started && all_sized).then(|| sum(|blob| blob.expected))
        });
        // A pull that succeeded has every file, those on disk before it
        // included, which report no progress.
        let complete = matches!(self.result, Some(Ok(_)));
        let received = sum(|blob| blob.received);
        let files_done = sum(|blob| if blob.landed() { blob.paths } else { 0 });
        Progress {
            phase: self.phase,
            received: match total {
                Some(total) if complete => total,
                Some(total) => received.min(total),
                None => received,
            },
            total,
            files_done: match self.files_total {
                Some(files) if complete => files,
                Some(files) => files_done.min(files),
                None => 0,
            },
            files_total: self.files_total,
        }
    }
}

impl Blob {
    /// The blob settled with every byte. A failed blob settles too, so the
    /// bytes tell them apart.
    const fn landed(&self) -> bool {
        self.finished && self.expected > 0 && self.received >= self.expected
    }
}

/// Reports a bundle pull's progress into a [`PullState`].
pub(super) struct Observer(pub(super) Arc<PullState>);

impl BundleObserver for Observer {
    fn run_started(&self, total: Option<u64>) {
        self.0.now.send_modify(|now| now.total = total);
    }

    fn file_started(&self, paths: &[String], total: u64) -> Arc<dyn FileObserver> {
        let key = paths.first().cloned().unwrap_or_default();
        self.0.blob(&key, |blob| {
            blob.paths = u64::try_from(paths.len()).unwrap_or(u64::MAX);
            blob.expected = blob.expected.max(total);
            blob.finished = false;
        });
        Arc::new(BlobObserver {
            state: Arc::clone(&self.0),
            key,
        })
    }

    fn warning(&self, warning: &str) {
        tracing::warn!(warning, "a sponsored pull");
    }
}

/// Reports one blob's progress into its pull's [`PullState`].
struct BlobObserver {
    state: Arc<PullState>,
    key: String,
}

impl FileObserver for BlobObserver {
    fn delivered(&self, received: u64, expected: u64) {
        self.state.blob(&self.key, |blob| {
            blob.received = blob.received.max(received);
            blob.expected = expected;
        });
        self.state.now.send_if_modified(|now| {
            let first = now.phase == Phase::Finding;
            if first {
                now.phase = Phase::Downloading;
            }
            first
        });
    }

    fn finished(&self) {
        self.state.blob(&self.key, |blob| blob.finished = true);
    }
}

/// One pull in the client's queue. A job dropped before its pull ends ends
/// it, so no handle waits on a client that stopped.
pub(super) struct Job {
    pub(super) request: PullRequest,
    pub(super) state: Arc<PullState>,
}

impl Drop for Job {
    fn drop(&mut self) {
        self.state.end(Err(if self.state.cancel.is_cancelled() {
            SponsoredError::Cancelled
        } else {
            SponsoredError::Other("the client stopped before the pull ended".to_owned())
        }));
    }
}

/// Run every job of `jobs`, one at a time in queue order, until `closing`
/// fires or every sender is gone. A fired `closing` lets the running job end.
pub(super) async fn serve(
    jobs: &mut mpsc::UnboundedReceiver<Job>,
    closing: &CancellationToken,
    mut run: impl AsyncFnMut(&Job) -> Result<Summary, SponsoredError>,
) {
    loop {
        let job = tokio::select! {
            biased;
            () = closing.cancelled() => return,
            job = jobs.recv() => job,
        };
        let Some(job) = job else { return };
        if job.state.begin() {
            let result = run(&job).await;
            job.state.end(result);
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // tests
mod tests;
