//! Coverage-map helpers and the acquire loop's planner over them (#1506).
//!
//! The planner walks the [`decdn_protocol::Coverage`] of the lanes against a
//! byte-range gap and SPREADS it across every lane that covers it, so all
//! lanes run concurrently (`spread_segments`). It works on ranges of discovery
//! blocks, so its cost tracks the number of ranges, never the size of the blob.
//!
//! The caller's ranking (`rank`) is passed in as source indices, best first;
//! the planner breaks ties by it and ranks nothing on its own.

use bao_tree::{ChunkNum, ChunkRanges};
use decdn_protocol::{Coverage, discovery_block_bytes, num_blocks};
use std::collections::HashMap;
use std::ops::Range;

/// Bao chunk size in bytes — the [`ChunkNum`] unit, fixed by `bao-tree`.
const BAO_CHUNK_BYTES: u64 = 1024;

/// Number of bao chunks spanned by one discovery block. Reads
/// [`discovery_block_bytes`], which is the fixed `DISCOVERY_BLOCK_BYTES` in
/// production and a test-overridable value under the `test-support` feature.
// Not a `const fn`: under the `test-support` feature `discovery_block_bytes()`
// reads a runtime override rather than the constant, so this cannot be const in
// every feature configuration.
#[allow(clippy::missing_const_for_fn)]
fn chunks_per_block() -> u64 {
    discovery_block_bytes() / BAO_CHUNK_BYTES
}

/// One source's advertised discovery-block coverage, paired with the index
/// the caller uses to identify it (a position in its own candidate list —
/// this module never dereferences `source_ix`, it only carries it through).
#[derive(Debug, Clone)]
pub(crate) struct SourceCoverage {
    /// The caller's opaque handle for this source — a position in its own
    /// candidate list. This module carries it through untouched.
    pub(crate) source_ix: usize,
    /// The discovery blocks this source advertises.
    pub(crate) coverage: Coverage,
}

/// One contiguous byte run assigned to one source. `offset`/`len` are CLAMPED to
/// the gap being fetched intersected with the request — a run spans only bytes
/// that are actually missing and requested, never the whole discovery block(s) it
/// falls in (#1506). It therefore starts and ends on the gap's own chunk
/// boundaries, and a run reaching the blob's tail has its end clamped to
/// `total_bytes`. A run whose block span was covered by the gap in full is exactly
/// that block span; one covering a partial in-block slice is exactly that slice.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CoveredRun {
    /// First byte of the run, clamped to the gap∩request start.
    pub(crate) offset: u64,
    /// Length of the run in bytes, clamped so `offset + len` never exceeds the
    /// gap∩request end (nor `total_bytes` at the blob tail).
    pub(crate) len: u64,
    /// The source assigned to serve this run — the `source_ix` of the
    /// [`SourceCoverage`] whose coverage spans it.
    pub(crate) source_ix: usize,
}

/// The byte-offset start of discovery block `block`, or `u64::MAX` for a block
/// that starts past it.
#[allow(clippy::missing_const_for_fn)] // see `chunks_per_block`
fn block_offset(block: u64) -> u64 {
    block.saturating_mul(discovery_block_bytes())
}

/// The tight byte extent of `gap` within `[lo, hi)`: the lowest missing byte at or
/// after `lo` through the highest missing byte before `hi`, the end clamped to
/// `hi`. `None` when `gap` misses nothing in `[lo, hi)`.
///
/// A planned run is clamped to this so it covers only the in-gap, in-request bytes
/// of its discovery block(s) — never the whole block. Without the clamp a `Mixed`
/// remainder of, say, `[65 MiB, 66 MiB)` would plan a whole-block `[64 MiB, 128 MiB)`
/// run and pull (and pay for) 63 MiB no one asked for, including bytes an attached
/// sibling claim owns and is concurrently pulling (#1506).
fn gap_extent(gap: &ChunkRanges, lo: u64, hi: u64) -> Option<(u64, u64)> {
    if hi <= lo {
        return None;
    }
    let lo_chunk = lo / BAO_CHUNK_BYTES;
    let hi_chunk = hi.div_ceil(BAO_CHUNK_BYTES);
    let window = ChunkRanges::from(ChunkNum(lo_chunk)..ChunkNum(hi_chunk));
    let intersect = gap & &window;
    let bounds = intersect.boundaries();
    let first = bounds.first()?;
    let last = bounds.last()?;
    let start = first.0.saturating_mul(BAO_CHUNK_BYTES).max(lo);
    let end = last.0.saturating_mul(BAO_CHUNK_BYTES).min(hi);
    (end > start).then_some((start, end))
}

/// The discovery blocks, below `blocks`, that `gap` has a chunk in. An
/// open-ended gap runs to `blocks`.
fn touched_blocks(gap: &ChunkRanges, blocks: u64) -> Coverage {
    let per = chunks_per_block();
    Coverage::from_ranges(gap.boundaries().chunks(2).filter_map(|bounds| {
        let start = bounds.first()?.0 / per;
        let end = bounds.get(1).map_or(blocks, |end| end.0.div_ceil(per));
        Some(start..end.min(blocks))
    }))
}

/// The chunk-range span of discovery blocks `blocks`: `start * 65536` through
/// `end * 65536`, exclusive, in [`ChunkNum`] units.
fn block_chunks(blocks: &Range<u64>) -> ChunkRanges {
    let per = chunks_per_block();
    let chunk = |block: u64| ChunkNum(block.saturating_mul(per));
    ChunkRanges::from(chunk(blocks.start)..chunk(blocks.end))
}

/// Build the [`CoveredRun`] spanning discovery blocks `blocks`, CLAMPED to the
/// byte extent `gap` actually misses inside that block span (#1506). A block
/// span the gap covers in full yields the whole block span (its end clamped to
/// `total_bytes`); one the gap touches only partially yields exactly the in-gap
/// slice. Every block in `blocks` intersects the gap by construction, so the
/// extent is non-empty; the whole block span is a defensive fallback that never
/// triggers.
fn run_from(
    source_ix: usize,
    blocks: &Range<u64>,
    total_bytes: u64,
    gap: &ChunkRanges,
) -> CoveredRun {
    let block_lo = block_offset(blocks.start);
    let block_hi = block_offset(blocks.end).min(total_bytes);
    let (offset, end) = gap_extent(gap, block_lo, block_hi).unwrap_or((block_lo, block_hi));
    CoveredRun {
        offset,
        len: end.saturating_sub(offset),
        source_ix,
    }
}

/// Does `coverage` include every discovery block the byte range
/// `[start, start + len)` intersects (clamped to `total_bytes`)?
///
/// The scheduler uses this wherever a range must lie wholly inside a source's
/// coverage: a worker's preference for a pending segment (#1506), and the
/// count of full holders a planned run splits across. A steal uses
/// [`covered_suffix_start`] instead.
#[must_use]
pub(crate) fn covers_byte_range(
    coverage: &Coverage,
    start: u64,
    len: u64,
    total_bytes: u64,
) -> bool {
    let end = start.saturating_add(len).min(total_bytes);
    end <= start || coverage.covers_byte_range(start, end)
}

/// The start of the longest suffix of the byte range `[start, start + len)`
/// (clamped to `total_bytes`) whose every intersected discovery block
/// `coverage` includes, or `None` when `coverage` does not include the block
/// that holds the range's last byte. A range `coverage` holds in full gives
/// `start`; an empty range gives `start` too.
///
/// A steal (#2303) takes the tail of a range in flight, so a freed source may
/// steal from a range it covers only from some block onward: the result is
/// the lowest offset it may take. The block size is a multiple of the chunk
/// group, so a result past `start` is group-aligned.
#[must_use]
pub(crate) fn covered_suffix_start(
    coverage: &Coverage,
    start: u64,
    len: u64,
    total_bytes: u64,
) -> Option<u64> {
    let end = start.saturating_add(len).min(total_bytes);
    if end <= start {
        return Some(start);
    }
    let held = coverage.range_at((end - 1) / discovery_block_bytes())?;
    Some(block_offset(held.start).max(start))
}

/// The chunks of `chunks` that lie in discovery blocks `coverage` holds.
pub(crate) fn covered_part(
    coverage: &Coverage,
    chunks: &ChunkRanges,
    total_bytes: u64,
) -> ChunkRanges {
    let mut held = ChunkRanges::empty();
    let touched = touched_blocks(chunks, num_blocks(total_bytes));
    for blocks in coverage.intersection(&touched).ranges() {
        held |= block_chunks(blocks);
    }
    chunks & &held
}

/// The planner: spread across every covering source so all lanes run
/// concurrently, in CONTIGUOUS runs so a large gap plans about one run per source
/// rather than one per block (#1506).
///
/// For each `gap`-intersecting discovery block, collects the sources that cover
/// it (its candidates). Blocks are then walked in offset order and assigned
/// STICKILY: the current run's source keeps the next block while it still covers
/// it and has not yet filled its fair share (`ceil(covered_blocks / sources)`),
/// so contiguous blocks land on one source and coalesce into one multi-block
/// [`CoveredRun`]. When the current source cannot take a block — it does not cover
/// it, or its share is full — the block goes to whichever candidate currently
/// holds the fewest assigned blocks (spreading the load), tied-broken by `rank`.
/// A block only one source covers always lands on that source, whatever its share.
/// Where every candidate's share is full, the blocks left are split evenly
/// between the candidates. A block no source covers contributes its
/// gap-intersecting chunks to `uncovered`. Each run is clamped to the bytes the
/// gap misses inside its block span.
///
/// The share cap gives a whole-blob fan-out across N full holders ~N contiguous
/// runs, one span per holder. A gap smaller than the source count still spreads
/// across as many lanes as it has blocks. The walk steps over spans of blocks
/// with the same candidates, not over single blocks.
#[must_use]
pub(crate) fn spread_segments(
    gap: &ChunkRanges,
    total_bytes: u64,
    sources: &[SourceCoverage],
    rank: &[usize],
) -> (Vec<CoveredRun>, ChunkRanges) {
    let touched = touched_blocks(gap, num_blocks(total_bytes));
    let mut uncovered = ChunkRanges::empty();
    let mut candidates_by_span: Vec<(Range<u64>, Vec<usize>)> = Vec::new();

    // Cut the touched blocks wherever a coverage starts or ends: every block of
    // a span between two cuts has the same candidates.
    let mut cuts: Vec<u64> = std::iter::once(&touched)
        .chain(sources.iter().map(|s| &s.coverage))
        .flat_map(Coverage::ranges)
        .flat_map(|r| [r.start, r.end])
        .collect();
    cuts.sort_unstable();
    cuts.dedup();
    for (&start, &end) in cuts.iter().zip(cuts.iter().skip(1)) {
        if !touched.covers(start) {
            continue;
        }
        let candidates: Vec<usize> = sources
            .iter()
            .filter(|s| s.coverage.covers(start))
            .map(|s| s.source_ix)
            .collect();
        if candidates.is_empty() {
            uncovered |= &block_chunks(&(start..end)) & gap;
        } else {
            candidates_by_span.push((start..end, candidates));
        }
    }

    // Sticky, share-capped assignment in offset order. `target_share` is the
    // largest number of blocks one source is asked to hold before the walk moves
    // on to a fresh source; keeping it as the sticky bound is what produces
    // contiguous multi-block runs (one span per source) instead of a round-robin
    // fragment per block.
    let n_sources = u64::try_from(sources.len()).unwrap_or(u64::MAX).max(1);
    let covered_blocks: u64 = candidates_by_span
        .iter()
        .map(|(s, _)| s.end - s.start)
        .sum();
    let target_share = covered_blocks.div_ceil(n_sources).max(1);
    // `rank` lists source indices best-first; invert it once so the tie-break in
    // the assignment loop below reads a source's rank position in O(1) instead of
    // scanning `rank` per candidate per span.
    let rank_pos_by_source: HashMap<usize, usize> = rank
        .iter()
        .enumerate()
        .map(|(pos, &src)| (src, pos))
        .collect();
    let mut assigned_count: HashMap<usize, u64> = HashMap::new();
    // Contiguous blocks on one source, in offset order.
    let mut assigned: Vec<(usize, Range<u64>)> = Vec::new();
    for (mut span, candidates) in candidates_by_span {
        // What one candidate takes of this span once all of them hold their
        // share: an even part of the blocks left, so the span ends in at most
        // one more run per candidate.
        let mut over_share = None;
        while !span.is_empty() {
            let load = |src: &usize| assigned_count.get(src).copied().unwrap_or(0);
            let stick = assigned
                .last()
                .map(|&(src, _)| src)
                .filter(|src| candidates.contains(src) && load(src) < target_share);
            let chosen = stick.or_else(|| {
                candidates.iter().copied().min_by_key(|src| {
                    let rank_pos = rank_pos_by_source.get(src).copied().unwrap_or(usize::MAX);
                    (load(src), rank_pos)
                })
            });
            let Some(src) = chosen else { break };
            let left = span.end - span.start;
            let room = target_share.saturating_sub(load(&src));
            let take = if room > 0 {
                room.min(left)
            } else {
                let n_candidates = u64::try_from(candidates.len()).unwrap_or(u64::MAX);
                *over_share.get_or_insert(left.div_ceil(n_candidates))
            }
            .min(left);
            let taken = span.start..span.start + take;
            span.start = taken.end;
            *assigned_count.entry(src).or_insert(0) += take;
            match assigned.last_mut() {
                Some((last_src, run)) if *last_src == src && run.end == taken.start => {
                    run.end = taken.end;
                }
                _ => assigned.push((src, taken)),
            }
        }
    }

    let runs = assigned
        .iter()
        .map(|(src, blocks)| run_from(*src, blocks, total_bytes, gap))
        .collect();
    (runs, uncovered)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]
mod tests;
