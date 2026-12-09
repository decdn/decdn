//! Wall-clock time, behind a trait so the pool keeper and `decdn sponsor`
//! can be tested at a fixed time.

#[cfg(test)]
use std::sync::atomic::{AtomicU64, Ordering};

/// Unix time in seconds.
pub(crate) trait Clock: Send + Sync {
    /// The current time, in unix seconds.
    fn now_unix(&self) -> u64;
}

/// The system clock. A clock before 1970 reads as 0.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct SystemClock;

impl Clock for SystemClock {
    fn now_unix(&self) -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_secs())
    }
}

/// A clock that reads whatever it was last set to.
#[cfg(test)]
#[derive(Debug, Default)]
pub(crate) struct FixedClock(AtomicU64);

#[cfg(test)]
impl FixedClock {
    /// A clock reading `now_unix` (unix seconds) until it is moved.
    pub(crate) const fn new(now_unix: u64) -> Self {
        Self(AtomicU64::new(now_unix))
    }

    /// Make the clock read `now_unix` (unix seconds).
    pub(crate) fn set(&self, now_unix: u64) {
        self.0.store(now_unix, Ordering::SeqCst);
    }
}

#[cfg(test)]
impl Clock for FixedClock {
    fn now_unix(&self) -> u64 {
        self.0.load(Ordering::SeqCst)
    }
}
