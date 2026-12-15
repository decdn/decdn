//! One download as its handle and the client's worker both see it.

use std::collections::HashMap;
use std::sync::{Arc, OnceLock};

use decdn_client::PoolReplaced;
use decdn_client::bundle::{BundleObserver, FileObserver};
use decdn_client::buyer_pool::UnconfirmedEscrows;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use crate::payment::Payment;
use crate::{GetError, Progress};

/// A download's shared state.
#[derive(Debug)]
pub(crate) struct State {
    /// Fired by the handle, or by the client as it shuts down.
    pub(crate) cancel: CancellationToken,
    /// What pays. Its keys are let go as the download ends.
    pub(crate) payment: Arc<Payment>,
    /// The deposits the download sent, once it has started.
    pub(crate) deposits: OnceLock<UnconfirmedEscrows>,
    now: watch::Sender<Now>,
}

/// Where a download stands.
#[derive(Debug, Default)]
struct Now {
    /// The worker took it from the queue.
    started: bool,
    total: Option<u64>,
    /// The verified bytes of each blob, by the first path it lands at. A
    /// second pass over a blob reports its whole position again.
    received: HashMap<String, u64>,
    result: Option<Result<(), GetError>>,
}

impl State {
    pub(crate) fn new(cancel: CancellationToken, payment: Payment) -> Self {
        Self {
            cancel,
            payment: Arc::new(payment),
            deposits: OnceLock::new(),
            now: watch::Sender::new(Now::default()),
        }
    }

    /// Start the download, unless it ended while it was queued.
    pub(crate) fn begin(&self) -> bool {
        self.now.send_if_modified(|now| {
            let waiting = now.result.is_none();
            now.started |= waiting;
            waiting
        })
    }

    /// Cancel the download. A queued one ends now, and a running one once it
    /// has stopped: until then it pays.
    pub(crate) fn cancel(&self) {
        self.cancel.cancel();
        self.now.send_if_modified(|now| {
            let queued = !now.started && now.result.is_none();
            if queued {
                self.payment.release();
                now.result = Some(Err(GetError::Cancelled));
            }
            queued
        });
    }

    /// End the download with `result`, unless it has ended. A deposit in doubt
    /// comes first. Whoever learns of the end can pay with its keys at once.
    pub(crate) fn end(&self, result: Result<(), GetError>) {
        self.now.send_if_modified(|now| {
            let running = now.result.is_none();
            if running {
                self.payment.release();
                now.result = Some(match self.deposit_in_doubt(result.as_ref().err()) {
                    Some(in_doubt) => Err(in_doubt),
                    None => result,
                });
            }
            running
        });
    }

    /// The error that names the deposits of the download which may or may not
    /// mine, beside what it failed with, `cause`. `None` when there is none, or
    /// `cause` is about one already.
    pub(crate) fn deposit_in_doubt(&self, cause: Option<&GetError>) -> Option<GetError> {
        if matches!(cause, Some(GetError::DepositUnconfirmed { .. })) {
            return None;
        }
        let sent = self.deposits.get()?;
        let pending = sent.pending().into_iter().map(|one| one.to_string());
        let untracked = sent.untracked().into_iter().map(|one| one.to_string());
        let held: Vec<String> = pending.chain(untracked).collect();
        if held.is_empty() {
            return None;
        }
        let mut reason = held.join("; ");
        tracing::warn!(deposits = %reason, "a download ended with a deposit in doubt");
        if let Some(cause) = cause {
            reason = format!("{cause}, with a deposit in doubt: {reason}");
        }
        Some(GetError::DepositUnconfirmed { reason })
    }

    /// Whether the worker took the download from the queue.
    #[cfg(test)]
    pub(crate) fn has_begun(&self) -> bool {
        self.now.borrow().started
    }

    /// Whether the download has ended.
    #[cfg(test)]
    pub(crate) fn is_over(&self) -> bool {
        self.now.borrow().result.is_some()
    }

    /// The result, once the download ends.
    pub(crate) async fn ended(&self) -> Result<(), GetError> {
        let mut now = self.now.subscribe();
        match now.wait_for(|now| now.result.is_some()).await {
            Ok(now) => now.result.clone().unwrap_or(Err(GetError::Cancelled)),
            // Never: the sender lives in `self`.
            Err(_) => Err(GetError::Cancelled),
        }
    }

    /// `received` bytes of the blob at `path` are verified.
    pub(crate) fn delivered(&self, path: &str, received: u64) {
        self.now.send_modify(|now| {
            now.received.insert(path.to_owned(), received);
        });
    }

    /// The download is `total` bytes, as far as they are known.
    pub(crate) fn plan(&self, total: Option<u64>) {
        self.now.send_modify(|now| now.total = total);
    }

    pub(crate) fn progress(&self) -> Progress {
        let now = self.now.borrow();
        let received = now
            .received
            .values()
            .fold(0u64, |sum, received| sum.saturating_add(*received));
        // A download that succeeded has every byte, those of files that were
        // in place before it included, which report nothing.
        let complete = matches!(now.result, Some(Ok(())));
        Progress {
            received: match now.total {
                Some(total) if complete => total,
                Some(total) => received.min(total),
                None => received,
            },
            total: now.total,
        }
    }
}

/// Reports a bundle's progress to its download.
pub(crate) struct Observer(pub(crate) Arc<State>);

impl BundleObserver for Observer {
    fn warning(&self, warning: &str) {
        tracing::warn!(warning, "a download goes on after a fault");
    }

    fn pool_replaced(&self, replaced: &PoolReplaced) {
        tracing::warn!(
            closed = %replaced.closed,
            opened = %replaced.opened,
            "a closed payment pool was replaced; it may hold a balance to reclaim"
        );
    }

    fn run_started(&self, total: Option<u64>) {
        self.0.plan(total);
    }

    fn file_started(&self, paths: &[String], _total: u64) -> Arc<dyn FileObserver> {
        Arc::new(BlobObserver {
            state: Arc::clone(&self.0),
            path: paths.first().cloned().unwrap_or_default(),
        })
    }
}

/// Reports one blob of a bundle.
struct BlobObserver {
    state: Arc<State>,
    path: String,
}

impl FileObserver for BlobObserver {
    fn delivered(&self, received: u64, _expected: u64) {
        self.state.delivered(&self.path, received);
    }
}
