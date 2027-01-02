//! Speed over a trailing window: what a slow source is judged on (ADR 039
//! § Slow sources).

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

/// The window a speed is measured over, and the least time it must cover
/// before it counts against a source. A leg's credit window starts at one
/// payment interval and its path in slow start, so a few seconds read as slow
/// on any cold leg.
pub(crate) const PACE_WINDOW: Duration = Duration::from_secs(30);

/// How often a running stream samples its source's progress. The window a speed covers
/// is exact to one sample.
pub(crate) const PACE_SAMPLE: Duration = Duration::from_secs(1);

/// A measured speed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Pace {
    /// Bytes per second, at least one.
    pub(crate) bytes_per_sec: u64,
    /// The time it is measured over.
    pub(crate) over: Duration,
}

impl Pace {
    /// Whether it covers a whole [`PACE_WINDOW`], so it may count against a
    /// source.
    pub(crate) fn is_evidence(self) -> bool {
        self.over >= PACE_WINDOW
    }
}

/// Progress samples on one clock that starts at zero with no byte: each is a
/// clock reading and the bytes verified until then.
#[derive(Debug, Default)]
pub(crate) struct PaceTrail {
    samples: VecDeque<(Duration, u64)>,
}

impl PaceTrail {
    /// Record `bytes` in all at clock reading `at`, unless the last sample is
    /// less than [`PACE_SAMPLE`] old.
    pub(crate) fn sample(&mut self, at: Duration, bytes: u64) {
        let last = self.samples.back();
        if last.is_some_and(|&(last, _)| at < last.saturating_add(PACE_SAMPLE)) {
            return;
        }
        self.samples.push_back((at, bytes));
        // The newest sample a whole window old is the one a speed counts from.
        while self
            .samples
            .get(1)
            .is_some_and(|&(next, _)| next.saturating_add(PACE_WINDOW) <= at)
        {
            self.samples.pop_front();
        }
    }

    /// The speed over the trailing [`PACE_WINDOW`] at clock reading `at`,
    /// with `bytes` verified in all; over the whole clock while it is younger.
    /// `None` before the first byte. Less than a second counts as a second,
    /// so a burst of a few chunks does not read as a fast source.
    pub(crate) fn pace(&self, at: Duration, bytes: u64) -> Option<Pace> {
        if bytes == 0 {
            return None;
        }
        let (from, before) = self
            .samples
            .iter()
            .rev()
            .find(|&&(sampled, _)| sampled.saturating_add(PACE_WINDOW) <= at)
            .copied()
            .unwrap_or_default();
        let over = at.saturating_sub(from);
        let millis = over.as_millis().max(1000);
        let moved = u128::from(bytes.saturating_sub(before));
        let bytes_per_sec = u64::try_from(moved.saturating_mul(1000) / millis).ok()?;
        Some(Pace {
            bytes_per_sec: bytes_per_sec.max(1),
            over,
        })
    }
}

/// The speed of a run of several fetches, over the same window a source is
/// judged on ([`PaceTrail`]). Its clock starts at the first sample and never
/// stops, so a fetch samples it before it delivers a byte. Sampled when the
/// loop of a fetch runs, so the window is exact to a few seconds.
#[derive(Debug, Default)]
pub(crate) struct RunSpeed {
    verified: AtomicU64,
    /// When the first sample was taken, and the samples since.
    trail: Mutex<Option<(tokio::time::Instant, PaceTrail)>>,
}

impl RunSpeed {
    /// Count `bytes` that a fetch of the run verified.
    pub(crate) fn record(&self, bytes: u64) {
        self.verified.fetch_add(bytes, Ordering::Relaxed);
    }

    /// Sample the run now, and read its speed in bytes per second.
    pub(crate) fn sample(&self) -> u64 {
        let verified = self.verified.load(Ordering::Relaxed);
        let mut trail = self.trail.lock().unwrap_or_else(PoisonError::into_inner);
        let (since, trail) =
            trail.get_or_insert_with(|| (tokio::time::Instant::now(), PaceTrail::default()));
        let at = since.elapsed();
        trail.sample(at, verified);
        trail
            .pace(at, verified)
            .map_or(0, |pace| pace.bytes_per_sec)
    }
}

#[cfg(test)]
mod tests;
