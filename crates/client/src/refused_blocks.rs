//! The blocks one partial holder advertised but refused.
//!
//! A refusal counts toward every discovery block its range touches, and the
//! range can span any number of blocks. So the counts are kept per run of
//! blocks with one history: a refusal adds at most a few runs, whatever its
//! length.

use std::ops::Range;

use decdn_protocol::Coverage;
use tokio::time::Instant;

use crate::source_set::{ABSENT_AFTER_NOT_FOUND, PULL_THROUGH_BAR};

/// A run of blocks with one refusal history.
#[derive(Debug, Clone)]
struct Run {
    blocks: Range<u64>,
    /// Refusals counted, with the time of the last one. `None` once a served
    /// byte cleared them.
    count: u32,
    last_at: Option<Instant>,
    /// When the drop of these blocks from the holder's coverage ends, while
    /// they are dropped.
    dropped_until: Option<Instant>,
}

/// One holder's refusals inside its coverage, as sorted runs that do not
/// overlap.
#[derive(Debug, Default)]
pub(crate) struct RefusedBlocks {
    runs: Vec<Run>,
}

impl RefusedBlocks {
    /// Count a refusal of `blocks` given at `at`, and return the blocks it
    /// newly drops.
    ///
    /// An answer within [`crate::health::COOL_BASE`] of the last one counted
    /// for a block is the same burst (the own stream and its extras refused
    /// together, or one load-shed moment) and counts once. A count whose last
    /// answer is [`PULL_THROUGH_BAR`] old starts again. A block that reaches
    /// [`ABSENT_AFTER_NOT_FOUND`] is dropped for [`PULL_THROUGH_BAR`].
    pub(crate) fn refuse(&mut self, blocks: &Range<u64>, at: Instant) -> Coverage {
        self.split_at(blocks);
        self.fill(blocks);
        let until = at.checked_add(PULL_THROUGH_BAR).unwrap_or(at);
        let mut dropped = Vec::new();
        for run in self.within(blocks) {
            match run.last_at {
                Some(last) if at < last + crate::health::COOL_BASE => continue,
                Some(last) if last + PULL_THROUGH_BAR <= at => run.count = 0,
                _ => {}
            }
            run.count = run.count.saturating_add(1);
            run.last_at = Some(at);
            if run.count >= ABSENT_AFTER_NOT_FOUND && run.dropped_until.replace(until).is_none() {
                dropped.push(run.blocks.clone());
            }
        }
        Coverage::from_ranges(dropped)
    }

    /// Clear the counts of `blocks`: the holder served a byte of each. A drop
    /// in force stays until its time ends.
    pub(crate) fn served(&mut self, blocks: &Range<u64>) {
        self.split_at(blocks);
        for run in self.within(blocks) {
            run.count = 0;
            run.last_at = None;
        }
        self.runs
            .retain(|run| run.last_at.is_some() || run.dropped_until.is_some());
    }

    /// End every drop whose time ended by `now`, and forget its blocks'
    /// refusals. Returns whether one ended.
    pub(crate) fn expire(&mut self, now: Instant) -> bool {
        let before = self.runs.len();
        self.runs
            .retain(|run| run.dropped_until.is_none_or(|until| until > now));
        self.runs.len() != before
    }

    /// The blocks dropped from the holder's coverage now.
    pub(crate) fn dropped(&self) -> Coverage {
        let dropped = self.runs.iter().filter(|run| run.dropped_until.is_some());
        Coverage::from_ranges(dropped.map(|run| run.blocks.clone()))
    }

    /// The runs inside `blocks`, once [`Self::split_at`] cut them at its
    /// bounds.
    fn within(&mut self, blocks: &Range<u64>) -> impl Iterator<Item = &mut Run> {
        self.runs
            .iter_mut()
            .filter(|run| blocks.start <= run.blocks.start && run.blocks.end <= blocks.end)
    }

    /// Cut each run that crosses a bound of `blocks` in two there.
    fn split_at(&mut self, blocks: &Range<u64>) {
        for bound in [blocks.start, blocks.end] {
            let crossed = self
                .runs
                .iter_mut()
                .enumerate()
                .find(|(_, run)| run.blocks.start < bound && bound < run.blocks.end);
            if let Some((at, run)) = crossed {
                let mut tail = run.clone();
                tail.blocks.start = bound;
                run.blocks.end = bound;
                self.runs.insert(at.saturating_add(1), tail);
            }
        }
    }

    /// Add a run with no history for each part of `blocks` that has none.
    fn fill(&mut self, blocks: &Range<u64>) {
        let known = Coverage::from_ranges(self.runs.iter().map(|run| run.blocks.clone()));
        let wanted = Coverage::from_ranges(Some(blocks.clone()));
        self.runs
            .extend(wanted.difference(&known).ranges().iter().map(|part| Run {
                blocks: part.clone(),
                count: 0,
                last_at: None,
                dropped_until: None,
            }));
        self.runs.sort_unstable_by_key(|run| run.blocks.start);
    }
}

#[cfg(test)]
mod tests;
