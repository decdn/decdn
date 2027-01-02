use super::{PACE_WINDOW, Pace, PaceTrail};
use std::time::Duration;

const fn secs(s: u64) -> Duration {
    Duration::from_secs(s)
}

/// A trail sampled each second up to `until`, of a source that runs at
/// 1000 B/s for `fast` seconds and then at 10 B/s, with its total then.
fn fades(fast: u64, until: u64) -> (PaceTrail, u64) {
    let total = |s: u64| 1000 * s.min(fast) + 10 * s.saturating_sub(fast);
    let mut trail = PaceTrail::default();
    for s in 0..=until {
        trail.sample(secs(s), total(s));
    }
    (trail, total(until))
}

#[test]
fn a_young_trail_counts_from_its_first_byte() {
    let (trail, bytes) = fades(20, 20);
    let pace = trail.pace(secs(20), bytes);
    assert_eq!(
        pace,
        Some(Pace {
            bytes_per_sec: 1000,
            over: secs(20)
        })
    );
    assert!(pace.is_some_and(|pace| !pace.is_evidence()));
    assert_eq!(trail.pace(secs(20), 0), None, "no byte, no speed");
}

#[test]
fn an_old_trail_forgets_what_lies_before_the_window() {
    let (trail, bytes) = fades(100, 130);
    assert_eq!(
        trail.pace(secs(130), bytes),
        Some(Pace {
            bytes_per_sec: 10,
            over: PACE_WINDOW
        })
    );
}

#[test]
fn silence_reads_as_the_slowest_speed_not_as_none() {
    let (trail, bytes) = fades(5, 40);
    let pace = trail.pace(secs(80), bytes);
    assert_eq!(pace.map(|pace| pace.bytes_per_sec), Some(1));
}

#[test]
fn a_burst_counts_over_a_whole_second() {
    let trail = PaceTrail::default();
    let pace = trail.pace(Duration::from_millis(1), 32 * 1024);
    assert_eq!(pace.map(|pace| pace.bytes_per_sec), Some(32 * 1024));
}

/// Samples can be further apart than the sample interval. The speed then
/// counts from the newest sample that is a whole window old.
#[test]
fn sparse_samples_still_cover_a_whole_window() {
    let mut trail = PaceTrail::default();
    for s in (0..=35).step_by(5) {
        trail.sample(secs(s), 1000 * s);
    }
    assert_eq!(
        trail.pace(secs(38), 38_000),
        Some(Pace {
            bytes_per_sec: 1000,
            over: secs(33)
        })
    );
}

/// A second sample within the sample interval changes nothing, so a reader
/// that samples often does not fill the trail.
#[test]
fn a_sample_within_the_interval_is_left_out() {
    let mut trail = PaceTrail::default();
    trail.sample(secs(5), 10);
    trail.sample(Duration::from_millis(5_900), 20);
    trail.sample(secs(6), 30);
    let samples: Vec<_> = trail.samples.iter().copied().collect();
    assert_eq!(samples, [(secs(5), 10), (secs(6), 30)]);
}
