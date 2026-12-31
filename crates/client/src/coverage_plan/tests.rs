use std::collections::HashSet;

use super::*;
use decdn_protocol::DISCOVERY_BLOCK_BYTES;
use proptest::prelude::*;

/// `blocks` of a blob of `num_blocks` blocks.
fn cov(num_blocks: u64, blocks: &[u64]) -> Coverage {
    Coverage::from_ranges(blocks.iter().map(|&b| b..b + 1))
        .intersection(&Coverage::full(num_blocks))
}

fn whole_gap(total_bytes: u64) -> ChunkRanges {
    ChunkRanges::from(ChunkNum(0)..ChunkNum(total_bytes.div_ceil(BAO_CHUNK_BYTES)))
}

/// The planners walk only the blocks the gap touches: a gap of one block of
/// a 2^60-byte blob plans that block and nothing else, at once.
#[test]
fn a_huge_blob_plans_only_the_blocks_the_gap_touches() {
    let total = 1u64 << 60;
    let start = 3 * DISCOVERY_BLOCK_BYTES;
    let gap = ChunkRanges::from(ChunkNum(start / 1024)..ChunkNum((start + 4096) / 1024));
    let sources = vec![SourceCoverage {
        source_ix: 0,
        coverage: cov(8, &[3]),
    }];
    let (runs, uncovered) = spread_segments(&gap, total, &sources, &[0]);
    assert!(uncovered.is_empty());
    assert_eq!(
        runs,
        vec![CoveredRun {
            offset: start,
            len: 4096,
            source_ix: 0,
        }]
    );
    assert_eq!(
        covered_part(&sources[0].coverage, &gap, total),
        gap,
        "the covered part of the gap is the whole gap"
    );
}

/// The whole gap of a huge blob costs a plan in the number of ranges: one run
/// per whole holder, and a partial holder's hole goes to the others.
#[test]
fn a_huge_gap_plans_in_a_few_runs() {
    for total in [1u64 << 58, 1 << 63] {
        let blocks = num_blocks(total);
        let coverages = [
            Coverage::full(blocks),
            Coverage::full(blocks),
            Coverage::from_ranges([0..blocks / 2, blocks / 2 + 1..blocks]),
        ];
        let sources: Vec<SourceCoverage> = coverages
            .into_iter()
            .enumerate()
            .map(|(source_ix, coverage)| SourceCoverage {
                source_ix,
                coverage,
            })
            .collect();
        let gap = whole_gap(total);
        let (runs, uncovered) = spread_segments(&gap, total, &sources, &[0, 1, 2]);
        assert!(uncovered.is_empty());
        assert!(runs.len() <= 5, "{runs:?}");
        assert_eq!(runs.iter().map(|r| r.len).sum::<u64>(), total);

        // Only partial holders of the first half: the other half stays whole.
        let half = [SourceCoverage {
            source_ix: 0,
            coverage: Coverage::full(blocks / 2),
        }];
        let (runs, uncovered) = spread_segments(&gap, total, &half, &[0]);
        assert_eq!(runs.len(), 1);
        assert_eq!(uncovered, block_chunks(&(blocks / 2..blocks)));
    }
}

/// Where every candidate holds its share, the blocks left are split between
/// them in one run each.
#[test]
fn blocks_past_every_share_are_split_evenly() {
    let total = 12 * DISCOVERY_BLOCK_BYTES;
    let all: Vec<u64> = (0..12).collect();
    // Four sources give a share of 3 blocks, and only two of them hold any.
    let sources: Vec<SourceCoverage> = [&all[..], &all[..], &[], &[]]
        .into_iter()
        .enumerate()
        .map(|(source_ix, blocks)| SourceCoverage {
            source_ix,
            coverage: cov(12, blocks),
        })
        .collect();
    let (runs, _) = spread_segments(&whole_gap(total), total, &sources, &[0, 1, 2, 3]);
    let plan: Vec<(usize, u64)> = runs
        .iter()
        .map(|r| (r.source_ix, r.len / DISCOVERY_BLOCK_BYTES))
        .collect();
    assert_eq!(plan, [(0, 3), (1, 3), (0, 3), (1, 3)]);
}

/// Some blocks of a 24-block blob.
fn some_blocks() -> impl Strategy<Value = Vec<u64>> {
    prop::collection::vec(0..24u64, 0..24)
}

proptest! {
    /// Against each block taken alone: a block of the gap that some source
    /// covers is in exactly one run, of a source that covers it, and every
    /// other block of the gap is uncovered.
    #[test]
    fn every_block_of_the_gap_goes_to_one_covering_source_or_is_uncovered(
        gap in some_blocks(),
        coverages in prop::collection::vec(some_blocks(), 0..5),
    ) {
        let total = 24 * DISCOVERY_BLOCK_BYTES;
        let sources: Vec<SourceCoverage> = coverages
            .iter()
            .enumerate()
            .map(|(source_ix, blocks)| SourceCoverage { source_ix, coverage: cov(24, blocks) })
            .collect();
        let rank: Vec<usize> = (0..sources.len()).collect();
        let (runs, uncovered) = spread_segments(&gap_of_blocks(&gap), total, &sources, &rank);
        let mut left = Vec::new();
        for block in 0..24u64 {
            let start = block * DISCOVERY_BLOCK_BYTES;
            let takers: Vec<usize> = runs
                .iter()
                .filter(|r| r.offset <= start && start < r.offset + r.len)
                .map(|r| r.source_ix)
                .collect();
            let covered = coverages.iter().any(|c| c.contains(&block));
            if !gap.contains(&block) || !covered {
                prop_assert!(takers.is_empty(), "block {} is not to fetch", block);
                if gap.contains(&block) {
                    left.push(block);
                }
                continue;
            }
            prop_assert_eq!(takers.len(), 1, "block {}", block);
            prop_assert!(coverages[takers[0]].contains(&block), "block {}", block);
        }
        prop_assert_eq!(uncovered, gap_of_blocks(&left));
    }
}

#[test]
fn touched_blocks_spans_the_gap_and_stops_at_the_blob() {
    let per = DISCOVERY_BLOCK_BYTES / 1024;
    assert!(touched_blocks(&ChunkRanges::empty(), 10).is_empty());
    let gap = ChunkRanges::from(ChunkNum(per + 1)..ChunkNum(3 * per + 1));
    assert_eq!(touched_blocks(&gap, 10), cov(10, &[1, 2, 3]));
    assert_eq!(touched_blocks(&gap, 2), cov(2, &[1]));
    let open = ChunkRanges::from(ChunkNum(2 * per)..);
    assert_eq!(touched_blocks(&open, 5), cov(5, &[2, 3, 4]));
    let holed = gap | ChunkRanges::from(ChunkNum(6 * per)..ChunkNum(6 * per + 1));
    assert_eq!(
        touched_blocks(&holed, 10),
        cov(10, &[1, 2, 3, 6]),
        "a hole stays out"
    );
}

#[test]
fn covers_byte_range_true_only_when_every_intersected_block_is_covered() {
    let coverage = cov(3, &[0, 1]);
    // Wholly inside block 0: covered.
    assert!(covers_byte_range(
        &coverage,
        0,
        DISCOVERY_BLOCK_BYTES / 2,
        3 * DISCOVERY_BLOCK_BYTES
    ));
    // Spans blocks 0 and 1, both covered.
    assert!(covers_byte_range(
        &coverage,
        0,
        2 * DISCOVERY_BLOCK_BYTES,
        3 * DISCOVERY_BLOCK_BYTES
    ));
    // Spans blocks 1 and 2; block 2 is NOT covered, so the whole range is
    // rejected even though most of it is covered.
    assert!(!covers_byte_range(
        &coverage,
        DISCOVERY_BLOCK_BYTES,
        2 * DISCOVERY_BLOCK_BYTES,
        3 * DISCOVERY_BLOCK_BYTES
    ));
    // A zero-length range is trivially covered.
    assert!(covers_byte_range(
        &coverage,
        0,
        0,
        3 * DISCOVERY_BLOCK_BYTES
    ));
}

#[test]
fn covered_suffix_start_is_the_start_of_the_trailing_covered_run() {
    const B: u64 = DISCOVERY_BLOCK_BYTES;
    let total = 6 * B;
    // Blocks 0, 2, 3 and 4 covered; 1 and 5 not.
    let coverage = cov(6, &[0, 2, 3, 4]);
    // A range it holds in full gives its own start.
    assert_eq!(
        covered_suffix_start(&coverage, 2 * B, 3 * B, total),
        Some(2 * B)
    );
    // Block 1 is a hole: the suffix starts at block 2.
    assert_eq!(
        covered_suffix_start(&coverage, 0, 5 * B, total),
        Some(2 * B)
    );
    // The block of the last byte is not covered: nothing to take.
    assert_eq!(covered_suffix_start(&coverage, 0, 6 * B, total), None);
    // A start inside a covered block stays the start.
    assert_eq!(
        covered_suffix_start(&coverage, 2 * B + 4096, 2 * B, total),
        Some(2 * B + 4096)
    );
    // A zero-length range gives its start.
    assert_eq!(covered_suffix_start(&coverage, B, 0, total), Some(B));
    // A covered run that reaches block 0 gives offset 0.
    assert_eq!(
        covered_suffix_start(&cov(6, &[0, 1, 2, 3, 4, 5]), 0, total, total),
        Some(0)
    );
    // A partial last block: the suffix is that block.
    let short = 2 * B + 5 * 1024 * 1024;
    assert_eq!(
        covered_suffix_start(&cov(3, &[2]), 0, short, short),
        Some(2 * B)
    );
}

#[test]
fn spread_planner_forces_one_flip_at_the_coverage_boundary() {
    let total = 2 * DISCOVERY_BLOCK_BYTES;
    let sources = vec![
        SourceCoverage {
            source_ix: 0,
            coverage: cov(2, &[0]),
        },
        SourceCoverage {
            source_ix: 1,
            coverage: cov(2, &[1]),
        },
    ];
    let (runs, uncovered) = spread_segments(&whole_gap(total), total, &sources, &[0, 1]);
    assert_eq!(
        runs,
        vec![
            CoveredRun {
                offset: 0,
                len: DISCOVERY_BLOCK_BYTES,
                source_ix: 0,
            },
            CoveredRun {
                offset: DISCOVERY_BLOCK_BYTES,
                len: DISCOVERY_BLOCK_BYTES,
                source_ix: 1,
            },
        ]
    );
    assert!(uncovered.is_empty());
}

#[test]
fn spread_planner_single_source_covering_three_blocks_is_one_run() {
    let total = 3 * DISCOVERY_BLOCK_BYTES;
    let sources = vec![SourceCoverage {
        source_ix: 0,
        coverage: cov(3, &[0, 1, 2]),
    }];
    let (runs, uncovered) = spread_segments(&whole_gap(total), total, &sources, &[0]);
    assert_eq!(
        runs,
        vec![CoveredRun {
            offset: 0,
            len: 3 * DISCOVERY_BLOCK_BYTES,
            source_ix: 0,
        }]
    );
    assert!(uncovered.is_empty());
}

#[test]
fn spread_planner_uncovered_block_lands_in_uncovered_set() {
    let total = 2 * DISCOVERY_BLOCK_BYTES;
    let sources = vec![SourceCoverage {
        source_ix: 0,
        coverage: cov(2, &[0]),
    }];
    let (runs, uncovered) = spread_segments(&whole_gap(total), total, &sources, &[0]);
    assert_eq!(
        runs,
        vec![CoveredRun {
            offset: 0,
            len: DISCOVERY_BLOCK_BYTES,
            source_ix: 0,
        }]
    );
    assert!(!uncovered.is_empty());
    let expected = block_chunks(&(1..2));
    assert_eq!(uncovered, expected);
}

/// Union of the given discovery blocks' full chunk ranges — a `gap` that
/// is a strict subset of the blob (some blocks already held, so their
/// chunks are absent from the gap).
fn gap_of_blocks(blocks: &[u64]) -> ChunkRanges {
    blocks.iter().fold(ChunkRanges::empty(), |acc, &b| {
        acc | block_chunks(&(b..b + 1))
    })
}

#[test]
fn spread_planner_a_gap_skipped_block_breaks_run_contiguity() {
    // 3-block blob; gap covers blocks 0 and 2 only — block 1 is already
    // held, so its chunks are NOT in the gap and the walk skips it. A
    // single source covers all three blocks. Even though the same
    // source covers both block 0 and block 2, the skipped block 1 in
    // between must NOT let them coalesce into one run: block 0 and
    // block 2 are not byte-adjacent in the output, so merging them
    // would silently claim bytes (block 1) that were never in the gap
    // and don't need fetching.
    let total = 3 * DISCOVERY_BLOCK_BYTES;
    let sources = vec![SourceCoverage {
        source_ix: 0,
        coverage: cov(3, &[0, 1, 2]),
    }];
    let gap = gap_of_blocks(&[0, 2]);
    let (runs, uncovered) = spread_segments(&gap, total, &sources, &[0]);
    assert_eq!(
        runs,
        vec![
            CoveredRun {
                offset: 0,
                len: DISCOVERY_BLOCK_BYTES,
                source_ix: 0,
            },
            CoveredRun {
                offset: 2 * DISCOVERY_BLOCK_BYTES,
                len: DISCOVERY_BLOCK_BYTES,
                source_ix: 0,
            },
        ],
        "block 1 is skipped (not in the gap), so blocks 0 and 2 must NOT coalesce"
    );
    assert!(uncovered.is_empty());
}

#[test]
fn spread_planner_gap_of_a_single_middle_block_yields_one_run() {
    // gap covers only block 1 (blocks 0 and 2 already held); a source
    // covering all three blocks yields exactly one run, for block 1.
    let total = 3 * DISCOVERY_BLOCK_BYTES;
    let sources = vec![SourceCoverage {
        source_ix: 0,
        coverage: cov(3, &[0, 1, 2]),
    }];
    let gap = gap_of_blocks(&[1]);
    let (runs, uncovered) = spread_segments(&gap, total, &sources, &[0]);
    assert_eq!(
        runs,
        vec![CoveredRun {
            offset: DISCOVERY_BLOCK_BYTES,
            len: DISCOVERY_BLOCK_BYTES,
            source_ix: 0,
        }]
    );
    assert!(uncovered.is_empty());
}

#[test]
fn spread_gives_each_overlapping_source_a_block_when_both_cover_everything() {
    let total = 2 * DISCOVERY_BLOCK_BYTES;
    let sources = vec![
        SourceCoverage {
            source_ix: 0,
            coverage: cov(2, &[0, 1]),
        },
        SourceCoverage {
            source_ix: 1,
            coverage: cov(2, &[0, 1]),
        },
    ];
    let (runs, uncovered) = spread_segments(&whole_gap(total), total, &sources, &[0, 1]);
    assert!(uncovered.is_empty());
    assert_eq!(runs.len(), 2, "both lanes should be busy: {runs:?}");
    let by_source: std::collections::HashSet<usize> = runs.iter().map(|r| r.source_ix).collect();
    assert_eq!(by_source, std::collections::HashSet::from([0, 1]));
}

#[test]
fn spread_assigns_a_block_only_one_source_covers_to_that_source_regardless_of_rank() {
    let total = 2 * DISCOVERY_BLOCK_BYTES;
    let sources = vec![
        SourceCoverage {
            source_ix: 0,
            coverage: cov(2, &[0, 1]),
        },
        // B only covers block 1, but B is ranked first.
        SourceCoverage {
            source_ix: 1,
            coverage: cov(2, &[1]),
        },
    ];
    let (runs, uncovered) = spread_segments(&whole_gap(total), total, &sources, &[1, 0]);
    assert!(uncovered.is_empty());
    let block1_run = runs
        .iter()
        .find(|r| r.offset == DISCOVERY_BLOCK_BYTES)
        .expect("block 1 covered");
    assert_eq!(block1_run.source_ix, 1);
}

/// A gap of exactly `[65 MiB, 66 MiB)` — a 1 MiB slice wholly inside block 1 —
/// yields a run of exactly `(65 MiB, 1 MiB)` from BOTH planners, never the
/// whole 64 MiB block (#1506). Without the clamp the node would pull and pay
/// for 63 MiB no one asked for, including bytes an attached sibling owns.
fn slice_gap(from: u64, to: u64) -> ChunkRanges {
    ChunkRanges::from(ChunkNum(from / BAO_CHUNK_BYTES)..ChunkNum(to / BAO_CHUNK_BYTES))
}

#[test]
fn spread_clamps_a_run_to_a_partial_in_block_gap() {
    let mib = 1024 * 1024;
    let total = 2 * DISCOVERY_BLOCK_BYTES;
    let sources = vec![SourceCoverage {
        source_ix: 0,
        coverage: cov(2, &[0, 1]),
    }];
    let gap = slice_gap(65 * mib, 66 * mib);
    let (runs, uncovered) = spread_segments(&gap, total, &sources, &[0]);
    assert_eq!(
        runs,
        vec![CoveredRun {
            offset: 65 * mib,
            len: mib,
            source_ix: 0,
        }],
        "run clamped to the gap slice, not the whole 64 MiB block"
    );
    assert!(uncovered.is_empty());
}

#[test]
fn spread_gives_each_full_holder_one_contiguous_run_not_one_per_block() {
    // 8-block blob, 4 sources each holding the WHOLE blob. The old block-by-block
    // round-robin fragmented this into 8 single-block runs (then `blocks × N`
    // scheduler segments); the contiguous spread hands each holder ONE
    // contiguous multi-block run — ~N runs, not ~B (#1506 fan-out).
    let total = 8 * DISCOVERY_BLOCK_BYTES;
    let all: Vec<u64> = (0..8).collect();
    let sources: Vec<SourceCoverage> = (0..4)
        .map(|ix| SourceCoverage {
            source_ix: ix,
            coverage: cov(8, &all),
        })
        .collect();
    let (runs, uncovered) = spread_segments(&whole_gap(total), total, &sources, &[0, 1, 2, 3]);
    assert!(uncovered.is_empty());
    assert_eq!(
        runs.len(),
        4,
        "one contiguous run per full holder: {runs:?}"
    );
    let sources_used: HashSet<usize> = runs.iter().map(|r| r.source_ix).collect();
    assert_eq!(sources_used.len(), 4, "every holder engaged: {runs:?}");
    for r in &runs {
        assert_eq!(
            r.len,
            2 * DISCOVERY_BLOCK_BYTES,
            "each run is the contiguous 2-block share: {runs:?}"
        );
    }
}

#[test]
fn spread_resume_tail_still_engages_multiple_lanes() {
    // Resume: only blocks 6 and 7 (a 2-block tail) of an 8-block blob remain,
    // held by 4 full holders. The tail must still spread across ≥2 lanes rather
    // than collapse onto one (#1506 fan-out defect 2).
    let total = 8 * DISCOVERY_BLOCK_BYTES;
    let all: Vec<u64> = (0..8).collect();
    let sources: Vec<SourceCoverage> = (0..4)
        .map(|ix| SourceCoverage {
            source_ix: ix,
            coverage: cov(8, &all),
        })
        .collect();
    let gap = gap_of_blocks(&[6, 7]);
    let (runs, uncovered) = spread_segments(&gap, total, &sources, &[0, 1, 2, 3]);
    assert!(uncovered.is_empty());
    let sources_used: HashSet<usize> = runs.iter().map(|r| r.source_ix).collect();
    assert!(
        sources_used.len() >= 2,
        "the tail spreads across ≥2 lanes: {runs:?}"
    );
}
