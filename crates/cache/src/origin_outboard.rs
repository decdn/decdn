//! The pre-order outboard of one blob behind its `.meta` header on one origin
//! root, read page by page with ranged origin reads (ADR 037 § Origin-tier
//! pull-through: ranged fetch + external outboard).
//!
//! A draw reads only the nodes its range needs: about `span / 256` bytes of
//! outboard plus the `O(log n)` nodes on the paths to the root. So the origin
//! egress and the memory of a draw follow the range, not the blob (ADR 005:
//! a requester never costs origin egress in proportion to the blob). Pages
//! go through the engine's [`OutboardCache`], keyed by hash and page and
//! tagged with the root, so the pages near the root stay hot across draws.

use std::collections::HashMap;
use std::fmt;
use std::io;
use std::sync::Arc;

use bao_tree::blake3;
use bao_tree::iter::BaoChunk;
use bao_tree::{BaoTree, ChunkRangesRef, TreeNode};
use bytes::{Bytes, BytesMut};
use iroh_blobs::Hash;
use iroh_io::AsyncSliceReader;

use crate::engine::RootId;
use crate::error::CacheError;
use crate::metrics::CacheMetrics;
use crate::origin::{Origin, OriginRangeFetch, OriginRangeRequest};
use crate::origin_range::{OriginReadBudget, guarded_origin_read};
use crate::outboard_cache::{OutboardCache, PageKey};
use crate::range_pull::IROH_BLOCK_SIZE;
use crate::retry::ReadGuard;

/// Bytes of one node of a pre-order outboard: its two child hashes.
const PAIR_BYTES: u64 = 64;

/// Whether a root still serves, checked under the outboard cache's lock
/// before a page is cached ([`OutboardCache::insert_if_live`]).
pub(crate) type LiveCheck = Arc<dyn Fn() -> bool + Send + Sync>;

/// Why an outboard read failed.
#[derive(Debug)]
pub(crate) enum OutboardFault {
    /// The `.meta` object is gone.
    Declined,
    /// The origin served a page of the wrong length: the `.meta` is cut
    /// short, or the origin ignores `Range`. It cannot verify.
    WrongLength {
        /// The page index.
        page: u64,
        /// Bytes the page holds.
        expected: u64,
        /// Bytes the origin served.
        got: usize,
    },
    /// An origin transport fault, a read past its budget, or a read outside
    /// the outboard (a local fault).
    Failed(CacheError),
}

impl OutboardFault {
    /// The cache error this fault surfaces as for `hash`.
    pub(crate) fn into_cache_error(self, hash: Hash) -> CacheError {
        match self {
            Self::Declined => CacheError::OriginError {
                hash,
                source: anyhow::anyhow!(
                    "no origin root serves a range of {hash}: its `.meta` was gone when the \
                     outboard was read"
                ),
            },
            Self::WrongLength { .. } => CacheError::VerifyFailed { expected: hash },
            Self::Failed(e) => e,
        }
    }
}

impl fmt::Display for OutboardFault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Declined => f.write_str("the `.meta` was gone when the outboard was read"),
            Self::WrongLength {
                page,
                expected,
                got,
            } => write!(
                f,
                "outboard page {page} came back {got} bytes long, not {expected}"
            ),
            Self::Failed(e) => write!(f, "{}", e.display_chain()),
        }
    }
}

/// The parts of an [`OriginOutboard`] that name where it reads from.
pub(crate) struct OutboardSource {
    /// The root's backend.
    pub(crate) origin: Arc<dyn Origin>,
    /// The serving root.
    pub(crate) root: RootId,
    /// The `.meta` object's key.
    pub(crate) key: String,
    /// Where the outboard starts in the `.meta` object.
    pub(crate) base: u64,
    /// The root's breaker and the retry policy each page read runs under.
    pub(crate) guard: ReadGuard,
    /// Whether the root still serves when a page is cached.
    pub(crate) live: LiveCheck,
}

/// The outboard of one blob behind its `.meta` header on one root. It
/// implements [`AsyncSliceReader`], so a [`bao_tree::io::outboard::PreOrderOutboard`]
/// over it loads each node on demand. Each page it reads is the exact length,
/// metered as `pull_through_bytes` and cached. It holds the last page it used,
/// so consecutive nodes read the cache once.
///
/// The bytes are UNTRUSTED until a draw verifies them against `H`.
pub(crate) struct OriginOutboard {
    source: Arc<OutboardSource>,
    hash: Hash,
    blob_size: u64,
    len: u64,
    page_bytes: u64,
    budget: Option<OriginReadBudget>,
    metrics: Option<Arc<CacheMetrics>>,
    cache: OutboardCache,
    held: Option<(u64, Bytes)>,
    /// Each page this reader used, by index, with the address of the copy it
    /// used, so [`Self::evict`] drops only those copies.
    used: HashMap<u64, usize>,
    /// The fault a failed [`AsyncSliceReader::read_at`] stopped on.
    fault: Option<OutboardFault>,
}

impl fmt::Debug for OriginOutboard {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OriginOutboard")
            .field("hash", &self.hash)
            .field("root", &self.source.root)
            .field("blob_size", &self.blob_size)
            .finish_non_exhaustive()
    }
}

impl OriginOutboard {
    /// The outboard of the `blob_size`-byte blob `hash` at `source`, read in
    /// the cache's pages. Each page read runs under `budget`.
    pub(crate) fn new(
        source: OutboardSource,
        hash: Hash,
        blob_size: u64,
        budget: Option<OriginReadBudget>,
        metrics: Option<Arc<CacheMetrics>>,
        cache: OutboardCache,
    ) -> Self {
        Self {
            source: Arc::new(source),
            hash,
            blob_size,
            len: BaoTree::new(blob_size, IROH_BLOCK_SIZE).outboard_size(),
            page_bytes: cache.page_bytes().max(PAIR_BYTES),
            budget,
            metrics,
            cache,
            held: None,
            used: HashMap::new(),
            fault: None,
        }
    }

    /// The tree of the blob.
    pub(crate) fn tree(&self) -> BaoTree {
        BaoTree::new(self.blob_size, IROH_BLOCK_SIZE)
    }

    /// The root `H` the outboard claims to hash to.
    pub(crate) fn root_hash(&self) -> blake3::Hash {
        blake3::Hash::from(*self.hash.as_bytes())
    }

    /// Drop from the cache the copies of the pages this reader used: a draw
    /// that used them failed verification. A page another draw read again
    /// since stays cached.
    pub(crate) fn evict(&self) {
        for (&page, &addr) in &self.used {
            let key = PageKey {
                hash: self.hash,
                outboard_len: self.len,
                page,
            };
            self.cache.evict_if_same(key, addr);
        }
    }

    /// The fault the last failed [`AsyncSliceReader::read_at`] stopped on.
    pub(crate) const fn take_fault(&mut self) -> Option<OutboardFault> {
        self.fault.take()
    }

    /// Read every node the encode of `ranges` uses, and hold them in a
    /// [`SparseOutboard`]. Reads `O(log n)` pages for one chunk group.
    ///
    /// # Errors
    ///
    /// The [`OutboardFault`] of the first page read that failed.
    pub(crate) async fn load_nodes(
        &mut self,
        ranges: &ChunkRangesRef,
    ) -> Result<SparseOutboard, OutboardFault> {
        let tree = self.tree();
        let mut nodes = HashMap::new();
        for item in tree.ranges_pre_order_chunks_iter_ref(ranges, 0) {
            let BaoChunk::Parent { node, .. } = item else {
                continue;
            };
            let Some(offset) = tree.pre_order_offset(node) else {
                continue;
            };
            let pair = self
                .read(offset.saturating_mul(PAIR_BYTES), PAIR_BYTES)
                .await?;
            if let Some(pair) = hash_pair(&pair) {
                nodes.insert(node, pair);
            }
        }
        Ok(SparseOutboard {
            root: self.root_hash(),
            tree,
            nodes,
        })
    }

    /// The `len` outboard bytes at `offset`.
    async fn read(&mut self, offset: u64, len: u64) -> Result<Bytes, OutboardFault> {
        let end = offset.saturating_add(len);
        if end > self.len {
            return Err(OutboardFault::Failed(CacheError::Internal(
                anyhow::anyhow!(
                    "outboard read [{offset}, {end}) of {} is past its {} bytes",
                    self.hash,
                    self.len
                ),
            )));
        }
        let mut out: Option<BytesMut> = None;
        let mut pos = offset;
        while pos < end {
            let page = pos / self.page_bytes;
            let page_start = page.saturating_mul(self.page_bytes);
            let bytes = self.page(page).await?;
            let rel = usize::try_from(pos - page_start).unwrap_or(usize::MAX);
            let take_end = end.min(page_start.saturating_add(len64(&bytes)));
            let take = usize::try_from(take_end.saturating_sub(pos)).unwrap_or(usize::MAX);
            let Some(slice) = bytes.get(rel..rel.saturating_add(take)) else {
                return Err(OutboardFault::Failed(CacheError::Internal(
                    anyhow::anyhow!(
                        "outboard page {page} of {} is shorter than its span",
                        self.hash
                    ),
                )));
            };
            let piece = bytes.slice_ref(slice);
            pos = take_end;
            if pos >= end && out.is_none() {
                return Ok(piece);
            }
            out.get_or_insert_with(BytesMut::new)
                .extend_from_slice(&piece);
        }
        Ok(out.map_or_default(BytesMut::freeze))
    }

    /// The page `page`: the held one, a cached copy this root served, or a
    /// read from the origin under the page's flight lock
    /// ([`OutboardCache::flight`]), so concurrent readers of one cold page
    /// read it once.
    async fn page(&mut self, page: u64) -> Result<Bytes, OutboardFault> {
        if let Some((held, bytes)) = &self.held
            && *held == page
        {
            return Ok(bytes.clone());
        }
        let key = PageKey {
            hash: self.hash,
            outboard_len: self.len,
            page,
        };
        let bytes = match self.cache.get(key, self.source.root) {
            Some(bytes) => bytes,
            None => {
                let flight = self.cache.flight(key);
                let _reading = flight.lock().await;
                match self.cache.get(key, self.source.root) {
                    Some(bytes) => bytes,
                    None => self.fetch(key).await?,
                }
            }
        };
        self.used.insert(page, bytes.as_ptr().addr());
        self.held = Some((page, bytes.clone()));
        Ok(bytes)
    }

    /// Read the page `key` from the origin, gate it on its exact length and
    /// cache it.
    async fn fetch(&self, key: PageKey) -> Result<Bytes, OutboardFault> {
        let start = key.page.saturating_mul(self.page_bytes);
        let end = start.saturating_add(self.page_bytes).min(self.len);
        let expected = end.saturating_sub(start);
        let source = &self.source;
        let req = OriginRangeRequest {
            fetch_start: source.base.saturating_add(start),
            fetch_end: source.base.saturating_add(end),
        };
        let fetched = guarded_origin_read(
            &source.guard,
            self.budget,
            expected,
            self.hash,
            "outboard fetch",
            self.metrics.as_deref(),
            || source.origin.read_range(&source.key, req),
        )
        .await
        .map_err(OutboardFault::Failed)?;
        let data = match fetched {
            OriginRangeFetch::Ranged { data } => data,
            OriginRangeFetch::NotFound => return Err(OutboardFault::Declined),
        };
        if let Some(m) = &self.metrics {
            m.pull_through_bytes.inc_by(len64(&data));
        }
        if len64(&data) != expected {
            return Err(OutboardFault::WrongLength {
                page: key.page,
                expected,
                got: data.len(),
            });
        }
        let live = &source.live;
        self.cache
            .insert_if_live(key, data.clone(), source.root, || live());
        Ok(data)
    }
}

impl AsyncSliceReader for OriginOutboard {
    async fn read_at(&mut self, offset: u64, len: usize) -> io::Result<Bytes> {
        let len = u64::try_from(len).unwrap_or(u64::MAX);
        match self.read(offset, len).await {
            Ok(bytes) => Ok(bytes),
            Err(fault) => {
                let msg = fault.to_string();
                if self.fault.is_none() {
                    self.fault = Some(fault);
                }
                Err(io::Error::other(msg))
            }
        }
    }

    async fn size(&mut self) -> io::Result<u64> {
        Ok(self.len)
    }
}

/// The nodes of an outboard that [`OriginOutboard::load_nodes`] read. A node
/// it did not read loads as missing, so a verify that needs it fails.
#[derive(Debug)]
pub(crate) struct SparseOutboard {
    root: blake3::Hash,
    tree: BaoTree,
    nodes: HashMap<TreeNode, (blake3::Hash, blake3::Hash)>,
}

impl bao_tree::io::sync::Outboard for SparseOutboard {
    fn root(&self) -> blake3::Hash {
        self.root
    }

    fn tree(&self) -> BaoTree {
        self.tree
    }

    fn load(&self, node: TreeNode) -> io::Result<Option<(blake3::Hash, blake3::Hash)>> {
        Ok(self.nodes.get(&node).copied())
    }
}

/// The two child hashes of one 64-byte node.
fn hash_pair(pair: &[u8]) -> Option<(blake3::Hash, blake3::Hash)> {
    let left = <[u8; 32]>::try_from(pair.get(..32)?).ok()?;
    let right = <[u8; 32]>::try_from(pair.get(32..64)?).ok()?;
    Some((blake3::Hash::from(left), blake3::Hash::from(right)))
}

/// A `Bytes` length as `u64`. A `usize` always fits on supported targets.
fn len64(bytes: &Bytes) -> u64 {
    u64::try_from(bytes.len()).unwrap_or(u64::MAX)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, reason = "tests")]
mod tests;
