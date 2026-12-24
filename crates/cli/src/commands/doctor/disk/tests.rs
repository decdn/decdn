use super::*;
use crate::commands::doctor::Severity;

const GIB: u64 = 1024 * 1024 * 1024;

#[test]
fn budget_larger_than_volume_is_fine_now() {
    // A large budget is the intended way to use the disk-aware ceiling: the
    // clamp sizes the cache to free disk. 100 GiB budget on a 50 GiB volume
    // with 40 GiB free and 8 GiB headroom leaves 32 GiB usable => Pass.
    let f = evaluate_disk(100 * GIB, 8 * GIB, 50 * GIB, 40 * GIB, 0);
    assert_eq!(f.severity, Severity::Pass);
    assert_eq!(f.id, "disk.budget_vs_free");
}

#[test]
fn headroom_exceeds_whole_volume_warns_not_fails() {
    // 60 GiB headroom on a 50 GiB volume can never be satisfied, but the node
    // still runs => Warn, never Fail (doctor must not hard-fail on disk).
    let f = evaluate_disk(100 * GIB, 60 * GIB, 50 * GIB, 40 * GIB, 0);
    assert_eq!(f.severity, Severity::Warn);
    assert!(f.remediation.is_some());
}

#[test]
fn disk_findings_never_fail_even_when_headroom_dwarfs_the_volume() {
    // The whole point of the Warn-only model: no combination of budget,
    // headroom, and free disk yields a Fail, so doctor's exit code never
    // flips on the runner's disk size.
    for (budget, headroom, total, avail) in [
        (1 * GIB, 8 * GIB, 4 * GIB, 3 * GIB), // headroom > small volume
        (100 * GIB, 100 * GIB, 1 * GIB, 0),   // headroom == whole volume, no free
        (1 * GIB, 0, 1 * GIB, 0),             // no free disk at all
    ] {
        let f = evaluate_disk(budget, headroom, total, avail, 0);
        assert_ne!(f.severity, Severity::Fail, "{}", f.title);
    }
}

/// Under 2 GiB of free disk the node stores nothing, whatever the headroom, so
/// the finding says so and does not send the operator to the headroom.
#[test]
fn free_disk_below_the_floor_says_that_misses_are_refused() {
    let low = evaluate_disk(100 * GIB, 2 * GIB, 50 * GIB, 2 * GIB - 1, 10 * GIB);
    assert_eq!(low.severity, Severity::Warn);
    assert!(low.title.contains("refuses cache misses"), "{}", low.title);
    let fix = low.remediation.unwrap();
    assert!(!fix.contains("disk_headroom_mb"), "{fix}");

    let enough = evaluate_disk(100 * GIB, 2 * GIB, 50 * GIB, 2 * GIB, 10 * GIB);
    assert!(!enough.title.contains("refuses"), "{}", enough.title);
}

/// A headroom at the floor cannot be lowered, so the advice leaves it out.
#[test]
fn little_room_at_the_floor_does_not_advise_a_lower_headroom() {
    let at_floor = evaluate_disk(100 * GIB, 2 * GIB, 50 * GIB, 3 * GIB, 0);
    assert_eq!(at_floor.severity, Severity::Warn);
    let fix = at_floor.remediation.unwrap();
    assert!(!fix.contains("disk_headroom_mb"), "{fix}");
    let above = evaluate_disk(100 * GIB, 8 * GIB, 50 * GIB, 9 * GIB, 0);
    assert!(above.remediation.unwrap().contains("disk_headroom_mb"));
}

#[test]
fn a_headroom_below_the_floor_counts_as_the_floor() {
    assert_eq!(effective_headroom(0), 2 * GIB);
    assert_eq!(effective_headroom(1024), 2 * GIB);
    assert_eq!(effective_headroom(8192), 8 * GIB);
}

#[test]
fn headroom_above_free_disk_only_warns() {
    // 8 GiB headroom, only 3 GiB free, on a 50 GiB volume: no room right now
    // but the volume is large enough in principle => Warn, never Fail. This
    // is the case that must not hard-fail doctor on a small-disk host.
    let f = evaluate_disk(100 * GIB, 8 * GIB, 50 * GIB, 3 * GIB, 0);
    assert_eq!(f.severity, Severity::Warn);
}

#[test]
fn healthy_headroom_passes() {
    // 40 GiB free, 8 GiB headroom on a 50 GiB volume => 32 GiB usable, well
    // above a tenth of the volume => Pass.
    let f = evaluate_disk(10 * GIB, 8 * GIB, 50 * GIB, 40 * GIB, 0);
    assert_eq!(f.severity, Severity::Pass);
}

#[test]
fn little_room_above_headroom_warns() {
    // 9 GiB free, 8 GiB headroom on a 50 GiB volume => 1 GiB usable, under a
    // tenth of the 50 GiB volume => Warn (some room, but almost none).
    let f = evaluate_disk(100 * GIB, 8 * GIB, 50 * GIB, 9 * GIB, 0);
    assert_eq!(f.severity, Severity::Warn);
}
