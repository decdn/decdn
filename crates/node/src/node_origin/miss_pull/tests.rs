use bao_tree::{ChunkNum, ChunkRanges};
use decdn_protocol::{Coverage, DISCOVERY_BLOCK_BYTES};

use std::time::Duration;

use super::{
    BACKPRESSURE_BACKOFF_MAX, CHUNK_BYTES, MAX_BACKPRESSURE_RETRIES, backpressure_backoff,
    planned_len, uncovered,
};

/// The chunk-range span of discovery blocks `from..to`.
fn blocks(from: u64, to: u64) -> ChunkRanges {
    let per = DISCOVERY_BLOCK_BYTES / CHUNK_BYTES;
    ChunkRanges::from(ChunkNum(from * per)..ChunkNum(to * per))
}

/// A pull plans no further than the request's end or the cap on bytes a node
/// holds: a whole-blob request (`0`) plans the cap's reach, a longer request
/// is cut to it, a shorter one keeps its length, and with no cap the request
/// stands.
#[test]
fn a_pull_plans_no_further_than_the_request_or_the_cap() {
    let cap = 4 * DISCOVERY_BLOCK_BYTES;
    // One chunk group past the cap, so a pull past it meets the held-bytes
    // meter.
    let reach = cap + decdn_bao_range::CHUNK_GROUP_BYTES;
    assert_eq!(
        planned_len(0, cap),
        reach,
        "a whole-blob request plans the reach"
    );
    assert_eq!(planned_len(u64::MAX, cap), reach, "a longer request is cut");
    assert_eq!(planned_len(1024, cap), 1024, "a shorter request stands");
    assert_eq!(planned_len(0, 0), 0, "no cap: to the end");
    assert_eq!(planned_len(77, 0), 77);
}

/// The uncovered part of a gap is what no candidate's coverage holds: two
/// partial holders that hold blocks 0 and 2 leave block 1 and block 3.
#[test]
fn a_gap_is_uncovered_where_no_holder_covers_it() {
    let held = |range| Coverage::from_ranges(Some(range));
    let coverages = vec![held(0..1), held(2..3)];
    let gap = blocks(0, 4);
    let want = blocks(1, 2) | blocks(3, 4);
    assert_eq!(uncovered(&gap, &coverages), want);
    assert!(
        uncovered(&blocks(0, 1), &coverages).is_empty(),
        "a covered gap has no uncovered part"
    );
    assert_eq!(
        uncovered(&gap, &[]),
        gap,
        "with no holder, all of it is uncovered"
    );
}

/// The gate reads the ranges of the coverages, so a gap of 2^38 blocks costs
/// what a gap of four does.
#[test]
fn a_huge_gap_is_judged_by_its_ranges() {
    let end = decdn_protocol::num_blocks(u64::MAX);
    let held = |range| Coverage::from_ranges(Some(range));
    let coverages = vec![held(0..end / 2), held(end / 2 + 1..end)];
    assert_eq!(
        uncovered(&blocks(0, end), &coverages),
        blocks(end / 2, end / 2 + 1)
    );
    assert!(uncovered(&blocks(0, end), &[Coverage::full(end)]).is_empty());
}

/// The schedule ADR 039 states: 250 ms, doubling, to a 4 s limit.
#[test]
fn backoff_doubles_from_250_ms_to_a_4_s_limit() {
    let schedule: Vec<Duration> = (1..=7).map(backpressure_backoff).collect();
    let expected: Vec<Duration> = [250, 500, 1000, 2000, 4000, 4000, 4000]
        .into_iter()
        .map(Duration::from_millis)
        .collect();
    assert_eq!(schedule, expected);
    assert_eq!(backpressure_backoff(0), Duration::from_millis(250));
    assert_eq!(backpressure_backoff(u32::MAX), BACKPRESSURE_BACKOFF_MAX);
}

/// The whole budget is the 11.75 s the constant docs name.
#[test]
fn the_wait_budget_totals_11_75_s() {
    let total: Duration = (1..=MAX_BACKPRESSURE_RETRIES)
        .map(backpressure_backoff)
        .sum();
    assert_eq!(total, Duration::from_millis(11_750));
}
