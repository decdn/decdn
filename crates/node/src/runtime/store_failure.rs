//! The signal that stops the node once one of its stores is dead.
//!
//! The cache store and the lane store each keep a database that refuses every
//! write after the first one that fails. Only a new process opens them again,
//! so the node shuts down in the normal order and exits with an error, and its
//! supervisor restarts it.

use std::fmt::Display;
use std::future::Future;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use tokio_util::sync::CancellationToken;

/// Set once a store is dead. Each clone is a handle on the same signal.
#[derive(Debug, Clone, Default)]
pub(super) struct StoreFailure(Arc<Signal>);

#[derive(Debug, Default)]
struct Signal {
    /// The first failure reported. Written before [`Self::reported`] is set.
    cause: OnceLock<String>,
    reported: CancellationToken,
}

impl StoreFailure {
    /// Report that `store` is dead because of `err`. The first report is the
    /// cause the node exits with; each one is logged.
    pub(super) fn report(&self, store: &'static str, err: &dyn Display) {
        tracing::error!(store, error = %err, "a store is dead; the node must restart");
        let _ = self.0.cause.set(format!("the {store} is dead: {err}"));
        self.0.reported.cancel();
    }

    /// Resolve once a store is reported dead.
    pub(super) async fn reported(&self) {
        self.0.reported.cancelled().await;
    }

    /// The first failure reported, if there is one.
    pub(super) fn cause(&self) -> Option<&str> {
        self.0.cause.get().map(String::as_str)
    }

    /// Run `step`, a part of the shutdown that waits on a store. While every
    /// store works it takes as long as it needs. Once one is dead it has
    /// `limit` left, because a call into a dead store can wait forever; `None`
    /// says that it did not end in that time.
    pub(super) async fn bound<T>(
        &self,
        name: &'static str,
        limit: Duration,
        step: impl Future<Output = T>,
    ) -> Option<T> {
        let expired = async {
            self.reported().await;
            tokio::time::sleep(limit).await;
        };
        tokio::select! {
            biased;
            done = step => Some(done),
            () = expired => {
                tracing::error!(step = name, ?limit, "a shutdown step hangs on a dead store");
                None
            }
        }
    }
}

#[cfg(test)]
mod tests;
