use std::collections::{BTreeMap, BTreeSet};

use proptest::prelude::*;
use tokio::time::Duration;

use super::*;
use crate::health::COOL_BASE;

/// The reference model: the same rules, kept for each block alone.
#[derive(Default)]
struct PerBlock {
    counts: BTreeMap<u64, (u32, Instant)>,
    dropped: BTreeMap<u64, Instant>,
}

impl PerBlock {
    fn refuse(&mut self, blocks: Range<u64>, at: Instant) -> BTreeSet<u64> {
        let mut newly = BTreeSet::new();
        for block in blocks {
            let count = match self.counts.get(&block) {
                Some(&(_, last)) if at < last + COOL_BASE => continue,
                Some(&(count, last)) if at < last + PULL_THROUGH_BAR => count + 1,
                _ => 1,
            };
            self.counts.insert(block, (count, at));
            if count >= ABSENT_AFTER_NOT_FOUND
                && self.dropped.insert(block, at + PULL_THROUGH_BAR).is_none()
            {
                newly.insert(block);
            }
        }
        newly
    }

    fn served(&mut self, blocks: Range<u64>) {
        for block in blocks {
            self.counts.remove(&block);
        }
    }

    fn expire(&mut self, now: Instant) -> bool {
        let ended: Vec<u64> = self
            .dropped
            .iter()
            .filter(|&(_, until)| *until <= now)
            .map(|(&block, _)| block)
            .collect();
        for block in &ended {
            self.dropped.remove(block);
            self.counts.remove(block);
        }
        !ended.is_empty()
    }
}

fn blocks_of(coverage: &Coverage) -> BTreeSet<u64> {
    coverage.ranges().iter().cloned().flatten().collect()
}

#[derive(Debug, Clone)]
enum Step {
    Refuse(Range<u64>),
    Served(Range<u64>),
    Expire,
}

fn step() -> impl Strategy<Value = (Step, Duration)> {
    let range = || (0..10u64, 0..6u64).prop_map(|(start, len)| start..start + len);
    let step = prop_oneof![
        6 => range().prop_map(Step::Refuse),
        2 => range().prop_map(Step::Served),
        1 => Just(Step::Expire),
    ];
    // Inside one burst, past it, or long enough for a count to start again.
    let wait = prop_oneof![
        2 => Just(COOL_BASE / 2),
        6 => Just(COOL_BASE),
        1 => Just(PULL_THROUGH_BAR),
    ];
    (step, wait)
}

proptest! {
    #[test]
    fn runs_count_as_single_blocks_do(steps in prop::collection::vec(step(), 0..40)) {
        let mut runs = RefusedBlocks::default();
        let mut model = PerBlock::default();
        let mut now = Instant::now();
        for (step, wait) in steps {
            now += wait;
            match step {
                Step::Refuse(blocks) => prop_assert_eq!(
                    blocks_of(&runs.refuse(&blocks, now)),
                    model.refuse(blocks, now)
                ),
                Step::Served(blocks) => {
                    runs.served(&blocks);
                    model.served(blocks);
                }
                Step::Expire => prop_assert_eq!(runs.expire(now), model.expire(now)),
            }
            prop_assert_eq!(
                blocks_of(&runs.dropped()),
                model.dropped.keys().copied().collect::<BTreeSet<_>>()
            );
        }
    }
}

/// A refusal of a range that spans most of a huge blob keeps a few runs.
#[test]
fn a_huge_refused_range_keeps_a_few_runs() {
    let blocks = 5..decdn_protocol::num_blocks(u64::MAX);
    let mut refused = RefusedBlocks::default();
    let mut now = Instant::now();
    for _ in 1..ABSENT_AFTER_NOT_FOUND {
        assert!(refused.refuse(&blocks, now).is_empty());
        now += COOL_BASE;
    }
    refused.served(&(100..200));
    let dropped = refused.refuse(&blocks, now);
    assert_eq!(dropped.ranges(), [5..100, 200..blocks.end]);
    assert_eq!(refused.dropped(), dropped);
    assert!(refused.runs.len() <= 3, "{:?}", refused.runs);
}
