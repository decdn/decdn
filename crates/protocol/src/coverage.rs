//! Range-keyed block coverage (ADR 022 § Range-keyed partial-holder
//! discovery).
//!
//! A blob is divided into fixed-size [`DISCOVERY_BLOCK_BYTES`] "discovery
//! blocks" (64 MiB each); [`Coverage`] is a sorted list of ranges over those
//! block indices recording which blocks a holder can serve. This is the
//! wire-level granularity partial-holder discovery advertises and queries at —
//! coarse enough that a 64 MiB blob (this codebase's common case, #1164) is one
//! block, fine enough that a multi-GB blob's holders can be told apart by which
//! slice they actually hold. A whole blob is one range, whatever its size.
//!
//! `Coverage` itself only carries the ranges; deriving one from a node's
//! actual cache state (or from origin capability) is the caller's job — see
//! `decdn_cache::CacheEngine::coverage` for the cached-block derivation.

use std::cmp::Reverse;
use std::ops::Range;

use serde::{Deserialize, Serialize};

/// Size of one discovery block: 64 MiB.
///
/// Blob byte ranges are bucketed into blocks of this size for coverage —
/// see [`num_blocks`] and [`Coverage`].
pub const DISCOVERY_BLOCK_BYTES: u64 = 64 << 20;

/// The most ranges a [`Coverage`] holds on the wire: 16 ranges encode in at
/// most 193 bytes, so a full DHT batch of them stays inside
/// [`crate::dht::MAX_DHT_FRAME`].
///
/// A holder with more runs of blocks advertises the largest ones
/// ([`Coverage::advertised`]).
pub const MAX_COVERAGE_RANGES: usize = 16;

/// How many discovery blocks the largest blob a `u64` can size spans: 2^38.
/// Decode refuses a range that ends past it, which keeps each bound of a range
/// within a six-byte varint.
const MAX_BLOCKS: u64 = u64::MAX.div_ceil(DISCOVERY_BLOCK_BYTES);

/// The active discovery-block size in bytes.
///
/// Production reads the fixed [`DISCOVERY_BLOCK_BYTES`] constant — this
/// accessor inlines to it, so the block geometry is byte-identical to naming
/// the constant directly. Test builds that enable the `test-support` feature
/// get an overridable value instead (see
/// `override_discovery_block_bytes_for_test`), so a loopback test can drive
/// the block-spanning planner with tiny blocks and tiny blobs rather than the
/// 64 MiB a real two-block blob would need.
#[cfg(not(feature = "test-support"))]
#[inline]
#[must_use]
pub const fn discovery_block_bytes() -> u64 {
    DISCOVERY_BLOCK_BYTES
}

/// Number of [`discovery_block_bytes`] blocks a blob of `total_bytes` spans.
///
/// The empty blob spans zero blocks (`num_blocks(0) == 0`), not one — an
/// empty [`Coverage`] over it is trivially complete.
#[cfg(not(feature = "test-support"))]
#[must_use]
pub const fn num_blocks(total_bytes: u64) -> u64 {
    total_bytes.div_ceil(DISCOVERY_BLOCK_BYTES)
}

/// The active discovery-block size in bytes — the `test-support` twin whose
/// value a test can override. Defaults to [`DISCOVERY_BLOCK_BYTES`] until
/// [`override_discovery_block_bytes_for_test`] sets it.
#[cfg(feature = "test-support")]
#[must_use]
pub fn discovery_block_bytes() -> u64 {
    test_block_size::current()
}

/// Number of [`discovery_block_bytes`] blocks a blob of `total_bytes` spans —
/// the `test-support` twin, which reads the overridable block size rather than
/// the constant. Same arithmetic as the production `const fn`.
#[cfg(feature = "test-support")]
#[must_use]
pub fn num_blocks(total_bytes: u64) -> u64 {
    total_bytes.div_ceil(discovery_block_bytes())
}

/// The discovery blocks that the byte range `[start, end)` touches, as a
/// half-open range of block indices at [`discovery_block_bytes`]. Empty when
/// `end <= start`.
#[must_use]
#[cfg_attr(
    not(feature = "test-support"),
    expect(
        clippy::missing_const_for_fn,
        reason = "`discovery_block_bytes` is not const under `test-support`"
    )
)]
pub fn byte_range_blocks(start: u64, end: u64) -> Range<u64> {
    if end <= start {
        return 0..0;
    }
    let block = discovery_block_bytes();
    (start / block)..(end - 1) / block + 1
}

/// The overridable discovery-block size, compiled only under `test-support`.
#[cfg(feature = "test-support")]
mod test_block_size;

/// A live override of the discovery-block size for the duration of the returned
/// guard (test-support only).
///
/// While the guard is held, [`discovery_block_bytes`] and [`num_blocks`] report
/// `bytes` instead of [`DISCOVERY_BLOCK_BYTES`], so the acquire loop's
/// block-spanning planner and the node's coverage-union gather split a tiny
/// blob into several blocks. Dropping the guard restores the
/// production default.
///
/// The override is process-global, so it assumes the one-process-per-test
/// isolation `cargo nextest run` gives; two tests that override it concurrently
/// in one process (plain `cargo test`) would race.
#[cfg(feature = "test-support")]
#[must_use = "the override is reverted when the returned guard is dropped"]
pub fn override_discovery_block_bytes_for_test(bytes: u64) -> TestBlockSizeGuard {
    test_block_size::set(bytes);
    TestBlockSizeGuard { _private: () }
}

/// Restores the production discovery-block size when dropped (test-support only).
#[cfg(feature = "test-support")]
#[derive(Debug)]
pub struct TestBlockSizeGuard {
    _private: (),
}

#[cfg(feature = "test-support")]
impl Drop for TestBlockSizeGuard {
    fn drop(&mut self) {
        test_block_size::reset();
    }
}

/// The discovery blocks a holder can serve, as half-open ranges of block
/// indices: block `i` is bytes
/// `[i * DISCOVERY_BLOCK_BYTES, (i + 1) * DISCOVERY_BLOCK_BYTES)`.
///
/// The ranges are sorted, none is empty, and no two overlap or touch, so equal
/// sets of blocks have equal lists and every operation costs time in the number
/// of ranges, never in the number of blocks. Serializes over postcard as a
/// length-prefixed list of `(start, end)` varint pairs. Decode refuses a list
/// that breaks those rules or holds more than [`MAX_COVERAGE_RANGES`] ranges. A
/// `Coverage` built locally may hold more; a sender cuts it with
/// [`Self::advertised`].
///
/// Nothing on the wire ties the ranges to the size of the blob, so a decoded
/// `Coverage` may name blocks past its end. The proven size, not the coverage,
/// is the authority on how many blocks exist: a reader that acts on the ranges
/// themselves first takes their [`Self::intersection`] with [`Self::full`] of
/// the blob's own [`num_blocks`].
#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct Coverage {
    #[serde(deserialize_with = "deserialize_ranges")]
    ranges: Vec<Range<u64>>,
}

/// Decodes the ranges of a wire [`Coverage`] and refuses a list that is too
/// long, out of order, or holds an empty, overlapping, adjacent or
/// out-of-bounds range, so a set of blocks has one encoding and a stored record
/// a fixed ceiling.
///
/// Decoding the ranges before the length check is safe: the enclosing frame
/// ceiling and serde's cautious capacity hint bound the allocation
/// independently of the wire length prefix, so the prefix is never trusted for
/// sizing (#845).
fn deserialize_ranges<'de, D>(d: D) -> Result<Vec<Range<u64>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let ranges = Vec::<Range<u64>>::deserialize(d)?;
    if ranges.len() > MAX_COVERAGE_RANGES {
        return Err(serde::de::Error::custom(format!(
            "Coverage holds {} ranges, over MAX_COVERAGE_RANGES ({MAX_COVERAGE_RANGES})",
            ranges.len(),
        )));
    }
    let mut last_end = None;
    for range in &ranges {
        if range.is_empty()
            || range.end > MAX_BLOCKS
            || last_end.is_some_and(|end| range.start <= end)
        {
            return Err(serde::de::Error::custom(format!(
                "Coverage range {range:?} is empty, out of bounds, or not past the range before it"
            )));
        }
        last_end = Some(range.end);
    }
    Ok(ranges)
}

impl Coverage {
    /// No blocks covered.
    #[must_use]
    pub fn empty() -> Self {
        Self::default()
    }

    /// Every block in `0..num_blocks` covered.
    #[must_use]
    pub fn full(num_blocks: u64) -> Self {
        Self::from_ranges(std::iter::once(0..num_blocks))
    }

    /// Exactly the blocks in `ranges` covered. The ranges may come in any
    /// order, overlap, touch or be empty.
    #[must_use]
    pub fn from_ranges(ranges: impl IntoIterator<Item = Range<u64>>) -> Self {
        let mut sorted: Vec<Range<u64>> = ranges.into_iter().filter(|r| !r.is_empty()).collect();
        sorted.sort_unstable_by_key(|r| r.start);
        let mut ranges: Vec<Range<u64>> = Vec::with_capacity(sorted.len());
        for next in sorted {
            match ranges.last_mut() {
                Some(last) if next.start <= last.end => last.end = last.end.max(next.end),
                _ => ranges.push(next),
            }
        }
        Self { ranges }
    }

    /// The covered blocks as sorted, non-empty ranges, no two of which overlap
    /// or touch.
    #[must_use]
    pub fn ranges(&self) -> &[Range<u64>] {
        &self.ranges
    }

    /// The whole range of covered blocks that `block` lies in, or `None` when
    /// `block` is not covered.
    #[must_use]
    pub fn range_at(&self, block: u64) -> Option<&Range<u64>> {
        let at = self.ranges.partition_point(|r| r.end <= block);
        self.ranges.get(at).filter(|r| r.start <= block)
    }

    /// Is `block` covered?
    #[must_use]
    pub fn covers(&self, block: u64) -> bool {
        self.range_at(block).is_some()
    }

    /// Is every block in `blocks` covered? No coverage covers an empty range.
    #[must_use]
    pub fn covers_range(&self, blocks: Range<u64>) -> bool {
        !blocks.is_empty()
            && self
                .range_at(blocks.start)
                .is_some_and(|r| blocks.end <= r.end)
    }

    /// Is every discovery block that the byte range `[start, end)` touches
    /// ([`byte_range_blocks`]) covered? An empty range touches no block, so no
    /// coverage covers it.
    #[must_use]
    pub fn covers_byte_range(&self, start: u64, end: u64) -> bool {
        self.covers_range(byte_range_blocks(start, end))
    }

    /// No block is covered.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.ranges.is_empty()
    }

    /// The blocks `self` or `other` covers.
    #[must_use]
    pub fn union(&self, other: &Self) -> Self {
        Self::from_ranges(self.ranges.iter().chain(&other.ranges).cloned())
    }

    /// The blocks both `self` and `other` cover.
    #[must_use]
    pub fn intersection(&self, other: &Self) -> Self {
        let mut ranges = Vec::new();
        let (mut ours, mut theirs) = (self.ranges.iter(), other.ranges.iter());
        let (mut a, mut b) = (ours.next(), theirs.next());
        while let (Some(x), Some(y)) = (a, b) {
            let both = x.start.max(y.start)..x.end.min(y.end);
            if !both.is_empty() {
                ranges.push(both);
            }
            // The range that ends first meets nothing more on the other side.
            if x.end <= y.end {
                a = ours.next();
            } else {
                b = theirs.next();
            }
        }
        Self { ranges }
    }

    /// The blocks `self` covers and `other` does not.
    #[must_use]
    pub fn difference(&self, other: &Self) -> Self {
        // The holes of `other`: what lies before, between and after its ranges.
        let starts = std::iter::once(0).chain(other.ranges.iter().map(|r| r.end));
        let ends = other.ranges.iter().map(|r| r.start).chain([u64::MAX]);
        let holes = starts.zip(ends).map(|(start, end)| start..end);
        self.intersection(&Self::from_ranges(holes))
    }

    /// The coverage a sender puts on the wire: at most [`MAX_COVERAGE_RANGES`]
    /// of the ranges, the largest ones, and the lowest of those that tie. It
    /// claims no block `self` does not cover. The ranges that meet the blocks
    /// in `span` rank before all others, for an answer to a request for those
    /// blocks.
    #[must_use]
    pub fn advertised(&self, span: Option<&Range<u64>>) -> Self {
        let mut ranges = self.ranges.clone();
        if ranges.len() > MAX_COVERAGE_RANGES {
            let meets =
                |r: &Range<u64>| span.is_some_and(|s| r.start.max(s.start) < r.end.min(s.end));
            // A stable sort, so ranges of one length stay in block order.
            ranges.sort_by_key(|r| (!meets(r), Reverse(r.end - r.start)));
            ranges.truncate(MAX_COVERAGE_RANGES);
            ranges.sort_unstable_by_key(|r| r.start);
        }
        Self { ranges }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]
mod tests;
