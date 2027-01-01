//! The watch on the free disk of the cache volume.
//!
//! Eviction frees disk only after the next GC run, so a volume that fills
//! faster than that needs a stop. Once the free disk is below
//! [`LOW_DISK_FLOOR_BYTES`], the engine stores no more bytes
//! ([`CacheEngine::set_low_disk`]), the serve path refuses misses, and one
//! stalled stream ends each second ([`relieve`]). Hits keep being served, and
//! eviction keeps running until space returns.

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::oneshot;
use tokio::task::JoinSet;

use decdn_cache::{CacheEngine, LOW_DISK_FLOOR_BYTES};

use crate::load_shed::LoadShedController;
use crate::metrics::Metrics;

/// Start the watch: probe once before this returns, then every `interval` on a
/// task of `tasks`, until the returned sender fires or drops. `probe` returns the
/// bytes free on the cache volume.
pub(super) fn start(
    tasks: &mut JoinSet<()>,
    interval: Duration,
    cache: CacheEngine,
    metrics: Arc<Metrics>,
    probe: impl FnMut() -> anyhow::Result<u64> + Send + 'static,
) -> oneshot::Sender<()> {
    let mut watch = LowDiskWatch::new(cache, metrics, probe);
    watch.check();
    super::spawn_periodic(tasks, "low_disk", interval, move || watch.check())
}

/// Probes the free disk of the cache volume and tells the engine.
struct LowDiskWatch<F> {
    cache: CacheEngine,
    metrics: Arc<Metrics>,
    /// The bytes free on the cache volume.
    probe: F,
    /// Whether the last probe failed, so that a fault is logged once.
    probe_failing: bool,
}

impl<F: FnMut() -> anyhow::Result<u64>> LowDiskWatch<F> {
    const fn new(cache: CacheEngine, metrics: Arc<Metrics>, probe: F) -> Self {
        Self {
            cache,
            metrics,
            probe,
            probe_failing: false,
        }
    }

    /// Probe once and set or clear the low-disk flag. A probe that fails counts
    /// as not low: a volume that cannot be measured does not stop the node.
    fn check(&mut self) {
        let free = self.measure();
        let low = free.is_some_and(|free| free < LOW_DISK_FLOOR_BYTES);
        if self.cache.set_low_disk(low) {
            if low {
                tracing::warn!(
                    free_bytes = free,
                    floor_bytes = LOW_DISK_FLOOR_BYTES,
                    "free disk on the cache volume is low; storing no more bytes and refusing \
                     cache misses until space returns"
                );
            } else if free.is_some() {
                // A failed probe logs its own line: it says nothing about space.
                tracing::info!(
                    free_bytes = free,
                    "free disk on the cache volume is no longer low"
                );
            }
        }
        self.metrics.disk_low(low);
    }

    /// The bytes free on the cache volume, or `None` when the probe fails. A
    /// fault is logged once, and so is its end.
    fn measure(&mut self) -> Option<u64> {
        let failed_before = self.probe_failing;
        let probed = (self.probe)();
        self.probe_failing = probed.is_err();
        match &probed {
            Err(err) if !failed_before => tracing::warn!(
                error = %format_args!("{err:#}"),
                "free-disk probe of the cache volume failed; the low-disk stop is off until it \
                 works"
            ),
            Ok(_) if failed_before => {
                tracing::info!("free-disk probe of the cache volume works again");
            }
            _ => {}
        }
        probed.ok()
    }
}

/// While the free disk is low, end the stream that has been stalled the longest,
/// so that eviction can take the blob it pins.
pub(super) fn relieve(cache: &CacheEngine, shed: &LoadShedController) {
    if cache.is_low_disk() && shed.relieve_disk() {
        tracing::debug!("told a stalled stream to end, because the free disk is low");
    }
}

#[cfg(test)]
mod tests;
