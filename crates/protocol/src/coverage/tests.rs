use std::collections::BTreeSet;

use proptest::prelude::*;

use super::*;

/// A coverage of exactly `blocks`.
fn of(blocks: impl IntoIterator<Item = u64>) -> Coverage {
    Coverage::from_ranges(blocks.into_iter().map(|b| b..b + 1))
}

/// The postcard form of `ranges` as a peer would send it, valid or not: a
/// one-field struct encodes as its field.
fn wire(ranges: &[Range<u64>]) -> Vec<u8> {
    postcard::to_allocvec(ranges).expect("postcard serialize")
}

fn decode(ranges: &[Range<u64>]) -> Result<Coverage, postcard::Error> {
    postcard::from_bytes(&wire(ranges))
}

#[test]
fn full_covers_every_block_in_range_and_nothing_past_it() {
    let cov = Coverage::full(3);
    for i in 0..=2 {
        assert!(cov.covers(i), "block {i} should be covered by full(3)");
    }
    assert!(!cov.covers(3), "full(3) must not cover block 3");
}

#[test]
fn from_ranges_sorts_merges_and_drops_empty_ranges() {
    let cov = Coverage::from_ranges([7..9, 2..4, 5..5, 4..5, 8..12, 0..1]);
    assert_eq!(cov.ranges(), &[0..1, 2..5, 7..12]);
    assert!(!cov.covers(1));
    assert!(cov.covers(4));
    assert!(!cov.covers(5));
}

#[test]
fn empty_is_empty() {
    assert!(Coverage::empty().is_empty());
    assert!(Coverage::default().is_empty());
    assert!(Coverage::full(0).is_empty());
    assert!(!Coverage::full(1).is_empty());
}

#[test]
fn num_blocks_counts_every_block_of_a_blob_of_any_size() {
    assert_eq!(num_blocks(0), 0);
    assert_eq!(num_blocks(1), 1);
    assert_eq!(num_blocks(DISCOVERY_BLOCK_BYTES), 1);
    assert_eq!(num_blocks(DISCOVERY_BLOCK_BYTES + 1), 2);
    assert_eq!(num_blocks(1 << 58), 1 << 32);
    assert_eq!(num_blocks(u64::MAX), 1 << 38);
}

#[test]
fn range_at_is_the_whole_run_around_a_block() {
    let cov = Coverage::from_ranges([2..5, 9..10]);
    assert_eq!(cov.range_at(1), None);
    assert_eq!(cov.range_at(2), Some(&(2..5)));
    assert_eq!(cov.range_at(4), Some(&(2..5)));
    assert_eq!(cov.range_at(5), None);
    assert_eq!(cov.range_at(9), Some(&(9..10)));
    assert_eq!(cov.range_at(10), None);
}

#[test]
fn postcard_round_trips() {
    for cov in [
        Coverage::empty(),
        of([3, 5, 17]),
        Coverage::full(num_blocks(1 << 58)),
        Coverage::full(num_blocks(u64::MAX)),
    ] {
        let bytes = postcard::to_allocvec(&cov).expect("postcard serialize");
        let back: Coverage = postcard::from_bytes(&bytes).expect("postcard deserialize");
        assert_eq!(cov, back);
    }
}

#[test]
fn a_whole_blob_encodes_as_one_range_at_any_size() {
    assert_eq!(wire(Coverage::full(1).ranges()), [1, 0, 1]);
    let widest = Coverage::full(num_blocks(u64::MAX));
    assert_eq!(wire(widest.ranges()).len(), 1 + 1 + 6);
}

/// The bound [`MAX_COVERAGE_RANGES`] states: the most ranges, each bound as
/// wide as decode accepts, encode in 193 bytes.
#[test]
fn the_widest_coverage_that_decodes_is_193_bytes() {
    let widest = Coverage::from_ranges((1..=MAX_COVERAGE_RANGES as u64).map(|i| {
        let end = MAX_BLOCKS + 2 - 2 * i;
        end - 1..end
    }));
    let bytes = wire(widest.ranges());
    assert_eq!(bytes.len(), 193);
    let back: Coverage = postcard::from_bytes(&bytes).expect("the widest coverage decodes");
    assert_eq!(back, widest);
}

#[test]
fn decode_refuses_a_malformed_list() {
    let cases: [(&str, &[(u64, u64)]); 8] = [
        ("unsorted", &[(4, 6), (0, 2)]),
        ("overlapping", &[(0, 4), (3, 6)]),
        ("repeated", &[(0, 4), (0, 4)]),
        ("adjacent", &[(0, 4), (4, 6)]),
        ("empty", &[(3, 3)]),
        ("inverted", &[(5, 3)]),
        ("past the largest blob", &[(0, MAX_BLOCKS + 1)]),
        ("past every index", &[(0, u64::MAX)]),
    ];
    for (why, bounds) in cases {
        let ranges: Vec<Range<u64>> = bounds.iter().map(|&(start, end)| start..end).collect();
        assert!(decode(&ranges).is_err(), "{why}: {ranges:?}");
    }
    assert!(decode(&[0..4, 5..6]).is_ok(), "one block apart");
}

#[test]
fn decode_refuses_more_ranges_than_the_maximum() {
    let ranges = |n: u64| (0..n).map(|i| 2 * i..2 * i + 1).collect::<Vec<_>>();
    let max = MAX_COVERAGE_RANGES as u64;
    assert!(decode(&ranges(max)).is_ok());
    assert!(decode(&ranges(max + 1)).is_err());
}

/// A holder of more runs than the wire carries advertises the largest, and
/// every block it advertises is one it holds.
#[test]
fn a_fragmented_holder_advertises_its_largest_ranges() {
    // Run `i` is `i + 1` blocks long, so the first four are the smallest.
    let runs = MAX_COVERAGE_RANGES as u64 + 4;
    let held = Coverage::from_ranges((0..runs).map(|i| 100 * i..100 * i + i + 1));
    let sent = held.advertised(None);
    assert_eq!(sent.ranges(), &held.ranges()[4..]);
    assert!(
        sent.difference(&held).is_empty(),
        "it claims only held blocks"
    );
    let back: Coverage = postcard::from_bytes(&wire(sent.ranges())).expect("a receiver decodes it");
    assert_eq!(back, sent);

    // An answer to a request that meets a small run names that run.
    for span in [0..1, 0..50] {
        let answer = held.advertised(Some(&span));
        assert_eq!(answer.ranges().len(), MAX_COVERAGE_RANGES);
        assert_eq!(answer.ranges()[0], 0..1);
        assert_eq!(answer.ranges()[1..], held.ranges()[5..]);
    }
    // Every run the span meets ranks first, and the largest fill the rest.
    let answer = held.advertised(Some(&(50..202)));
    assert_eq!(answer.ranges()[..2], held.ranges()[1..3]);
    assert_eq!(answer.ranges()[2..], held.ranges()[6..]);
    // A span that meets no run, or every run, leaves the largest.
    for span in [50..51, 1..100, 7..7, 0..u64::MAX] {
        assert_eq!(held.advertised(Some(&span)), sent, "{span:?}");
    }
}

#[test]
fn a_coverage_within_the_maximum_is_advertised_whole() {
    let held = of([0, 2, 9]);
    assert_eq!(held.advertised(None), held);
    assert_eq!(held.advertised(Some(&(2..3))), held);
}

#[test]
fn byte_range_blocks_spans_every_block_the_range_touches() {
    let block = discovery_block_bytes();
    assert_eq!(byte_range_blocks(0, 1), 0..1);
    assert_eq!(byte_range_blocks(0, block), 0..1);
    assert_eq!(byte_range_blocks(0, block + 1), 0..2);
    assert_eq!(byte_range_blocks(block - 1, block + 1), 0..2);
    assert_eq!(byte_range_blocks(2 * block, 3 * block), 2..3);
    assert!(byte_range_blocks(5, 5).is_empty(), "an empty range");
    assert!(byte_range_blocks(6, 5).is_empty(), "an inverted range");
    assert_eq!(
        byte_range_blocks(u64::MAX - 1, u64::MAX),
        (u64::MAX - 1) / block..(u64::MAX - 1) / block + 1,
        "no overflow at the top of the range"
    );
}

#[test]
fn covers_byte_range_needs_every_touched_block() {
    let block = discovery_block_bytes();
    let cov = of([1, 2]);
    assert!(cov.covers_byte_range(block, 3 * block));
    assert!(cov.covers_byte_range(block + 7, block + 8));
    assert!(
        !cov.covers_byte_range(block - 1, 2 * block),
        "block 0 is missing"
    );
    assert!(
        !cov.covers_byte_range(2 * block, 3 * block + 1),
        "block 3 is missing"
    );
    assert!(!cov.covers_byte_range(block, block), "an empty range");
}

#[test]
fn covers_byte_range_is_false_past_the_last_range() {
    let block = discovery_block_bytes();
    let cov = Coverage::full(8);
    assert!(cov.covers_byte_range(0, 8 * block));
    assert!(!cov.covers_byte_range(0, 8 * block + 1), "block 8");
    assert!(!cov.covers_byte_range(0, u64::MAX), "a huge range");
    assert!(Coverage::full(num_blocks(u64::MAX)).covers_byte_range(0, u64::MAX));
}

/// The reference model: the set of covered blocks, over a few small indices so
/// ranges often touch, overlap and nest.
const MODEL_BLOCKS: u64 = 48;

fn model() -> impl Strategy<Value = BTreeSet<u64>> {
    // Short runs, so a set can hold more ranges than the wire carries.
    prop::collection::vec((0..MODEL_BLOCKS, 1..4u64), 0..24).prop_map(|runs| {
        runs.into_iter()
            .flat_map(|(start, len)| start..(start + len).min(MODEL_BLOCKS))
            .collect()
    })
}

/// The blocks `cov` covers, after a check that its ranges are in the one valid
/// form.
fn blocks_of(cov: &Coverage) -> BTreeSet<u64> {
    assert!(cov.ranges().iter().all(|r| !r.is_empty()));
    assert!(cov.ranges().windows(2).all(|w| w[0].end < w[1].start));
    cov.ranges().iter().cloned().flatten().collect()
}

proptest! {
    #[test]
    fn set_operations_match_a_set_of_blocks(a in model(), b in model()) {
        let (x, y) = (of(a.iter().copied()), of(b.iter().copied()));
        prop_assert_eq!(&blocks_of(&x), &a);
        prop_assert_eq!(blocks_of(&x.union(&y)), a.union(&b).copied().collect());
        prop_assert_eq!(
            blocks_of(&x.intersection(&y)),
            a.intersection(&b).copied().collect()
        );
        prop_assert_eq!(
            blocks_of(&x.difference(&y)),
            a.difference(&b).copied().collect()
        );
        prop_assert_eq!(x.is_empty(), a.is_empty());
    }

    #[test]
    fn queries_match_a_set_of_blocks(a in model(), start in 0..MODEL_BLOCKS, len in 0..8u64) {
        let cov = of(a.iter().copied());
        prop_assert_eq!(cov.covers(start), a.contains(&start));
        prop_assert_eq!(
            cov.covers_range(start..start + len),
            len > 0 && (start..start + len).all(|block| a.contains(&block))
        );
        let run = cov.range_at(start).cloned();
        prop_assert_eq!(run.is_some(), a.contains(&start));
        if let Some(run) = run {
            prop_assert!(run.contains(&start));
            prop_assert!(run.clone().all(|block| a.contains(&block)));
            prop_assert!(!a.contains(&run.end));
            prop_assert!(run.start == 0 || !a.contains(&(run.start - 1)));
        }
    }

    #[test]
    fn an_advertised_coverage_decodes_and_keeps_its_span(
        a in model(),
        start in 0..MODEL_BLOCKS,
        len in 0..8u64,
    ) {
        let held = of(a.iter().copied());
        // At most four runs meet a span this short, so the list keeps them all.
        let sent = held.advertised(Some(&(start..start + len)));
        let span = Coverage::from_ranges(Some(start..start + len));
        prop_assert!(sent.difference(&held).is_empty());
        prop_assert_eq!(sent.intersection(&span), held.intersection(&span));
        prop_assert_eq!(sent.ranges().len(), held.ranges().len().min(MAX_COVERAGE_RANGES));
        prop_assert_eq!(decode(sent.ranges()), Ok(sent));
    }

    /// Decode accepts a list exactly when it is the canonical form of its
    /// blocks and short enough.
    #[test]
    fn decode_accepts_only_the_canonical_list(
        raw in prop::collection::vec((0..12u64, 0..12u64), 0..4)
    ) {
        let ranges: Vec<Range<u64>> = raw.into_iter().map(|(start, end)| start..end).collect();
        let canonical = Coverage::from_ranges(ranges.iter().cloned());
        prop_assert_eq!(decode(&ranges).is_ok(), canonical.ranges() == ranges.as_slice());
    }
}
