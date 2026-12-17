//! Stopping clients at once, as their process ends.

use std::sync::{Mutex, PoisonError};
use std::thread::JoinHandle;
use std::time::Duration;

use tokio_util::sync::CancellationToken;

/// How long a halted client waits for what runs on its threads to let go. Only
/// a blocking call takes that long.
pub(crate) const GRACE: Duration = Duration::from_secs(1);

/// Stops every client opened under it ([`Client::open_under`]), for a host
/// whose process can end with clients open. The generated bindings have none.
///
/// The exit handlers of the C library take down the random generator of the
/// crypto library. A client that opens a connection after that aborts the
/// process.
///
/// [`Client::open_under`]: crate::Client::open_under
#[derive(Debug, Default)]
pub struct Halt {
    halted: CancellationToken,
    /// The worker threads that may still run.
    threads: Mutex<Vec<JoinHandle<()>>>,
}

impl Halt {
    /// Drop what the clients are doing, as a kill of the process would, and
    /// wait for their threads. Each download and reader ends as cancelled, or
    /// with a deposit in doubt, and no client opens any more.
    ///
    /// It waits about a second at most for a blocking call, which can still be
    /// in the data directory after that.
    ///
    /// What reached the disk is kept, and a later download resumes from it. A
    /// deposit that has not mined has no record: a later download finds it on
    /// the chain, but one that starts before it mines deposits again.
    /// `shutdown` waits for it, up to a minute.
    pub fn now(&self) {
        self.halted.cancel();
        // Held to the end, so a second caller waits for the threads too.
        let mut threads = self.threads();
        for thread in threads.drain(..) {
            // One that panicked has ended too.
            let _ = thread.join();
        }
    }

    /// Fires as the clients must stop.
    pub(crate) const fn halted(&self) -> &CancellationToken {
        &self.halted
    }

    /// Start a worker thread with `start`, unless it is too late for one.
    pub(crate) fn spawn(
        &self,
        start: impl FnOnce() -> std::io::Result<JoinHandle<()>>,
    ) -> std::io::Result<()> {
        // Held from the check on, so `now` waits for a thread that passed it.
        let mut threads = self.threads();
        if self.halted.is_cancelled() {
            return Err(std::io::Error::other("the process is ending"));
        }
        threads.retain(|thread| !thread.is_finished());
        threads.push(start()?);
        Ok(())
    }

    fn threads(&self) -> std::sync::MutexGuard<'_, Vec<JoinHandle<()>>> {
        self.threads.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
