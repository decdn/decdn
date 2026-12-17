use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};

use bao_tree::{ChunkNum, ChunkRanges};

use super::*;
use crate::CHUNK_GROUP_BYTES;
use crate::error::OriginPullError;
use crate::outboard_cache::{OUTBOARD_CACHE_BYTES, OUTBOARD_CACHE_ENTRIES, OUTBOARD_PAGE_BYTES};

/// Where the outboard starts in the stub `.meta` object.
const BASE: u64 = 100;

/// How the stub answers an outboard read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Answer {
    /// Zeros for the whole span, however long the outboard: a virtual
    /// outboard that is never held in memory.
    Serve,
    /// One byte short of the span.
    Short,
    /// The object is missing.
    Missing,
}

/// Serves any span of the `.meta` object `"meta"`, counting the outboard
/// bytes it serves.
#[derive(Debug)]
struct VirtualOrigin {
    answer: Answer,
    served: AtomicU64,
    reads: AtomicU64,
}

impl VirtualOrigin {
    fn new(answer: Answer) -> Arc<Self> {
        Arc::new(Self {
            answer,
            served: AtomicU64::new(0),
            reads: AtomicU64::new(0),
        })
    }
}

impl Origin for VirtualOrigin {
    fn kind(&self) -> crate::origin::OriginKind {
        crate::origin::OriginKind::Http
    }

    fn read_prefix(
        &self,
        _key: &str,
        _max: u64,
    ) -> Pin<Box<dyn Future<Output = Result<Option<Bytes>, OriginPullError>> + Send + '_>> {
        Box::pin(async { Ok(None) })
    }

    fn read_range(
        &self,
        key: &str,
        req: OriginRangeRequest,
    ) -> Pin<Box<dyn Future<Output = Result<OriginRangeFetch, OriginPullError>> + Send + '_>> {
        assert_eq!(key, "meta");
        assert!(
            req.fetch_start >= BASE,
            "a read never reaches into the header"
        );
        self.reads.fetch_add(1, Ordering::SeqCst);
        let mut len = req.fetch_end - req.fetch_start;
        let fetch = match self.answer {
            Answer::Missing => OriginRangeFetch::NotFound,
            Answer::Short | Answer::Serve => {
                if self.answer == Answer::Short {
                    len -= 1;
                }
                self.served.fetch_add(len, Ordering::SeqCst);
                OriginRangeFetch::Ranged {
                    data: Bytes::from(vec![0u8; usize::try_from(len).unwrap()]),
                }
            }
        };
        Box::pin(async move {
            // Long enough that concurrent readers overlap the read.
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            Ok(fetch)
        })
    }
}

fn outboard(origin: &Arc<VirtualOrigin>, blob_size: u64, cache: &OutboardCache) -> OriginOutboard {
    let source = OutboardSource {
        origin: Arc::clone(origin) as Arc<dyn Origin>,
        root: RootId(0),
        key: "meta".to_owned(),
        base: BASE,
        guard: ReadGuard::none(),
        live: Arc::new(|| true),
    };
    OriginOutboard::new(
        source,
        Hash::new(b"blob"),
        blob_size,
        None,
        None,
        cache.clone(),
    )
}

fn default_cache() -> OutboardCache {
    OutboardCache::new(
        OUTBOARD_CACHE_BYTES,
        OUTBOARD_CACHE_ENTRIES,
        OUTBOARD_PAGE_BYTES,
    )
}

/// The chunk group that starts at byte `start`.
fn group_at(start: u64) -> ChunkRanges {
    ChunkRanges::from(ChunkNum::full_chunks(start)..ChunkNum::chunks(start + CHUNK_GROUP_BYTES))
}

/// The nodes of one chunk group of a 1 TiB blob, whose outboard is 4 GiB,
/// cost a few pages: the group's path to the root, never the outboard.
#[tokio::test]
async fn one_group_of_a_huge_blob_reads_a_few_pages() {
    const TIB: u64 = 1 << 40;
    let origin = VirtualOrigin::new(Answer::Serve);
    let cache = default_cache();
    let mut ob = outboard(&origin, TIB, &cache);
    for start in [0, TIB / 2 + 7 * CHUNK_GROUP_BYTES, TIB - CHUNK_GROUP_BYTES] {
        let nodes = ob.load_nodes(&group_at(start)).await.unwrap();
        assert!(!nodes.nodes.is_empty(), "a group of a big tree has a path");
    }
    // The tree is 26 levels deep, so three paths touch at most 78 pages.
    let served = origin.served.load(Ordering::SeqCst);
    assert!(
        served <= 78 * OUTBOARD_PAGE_BYTES,
        "three paths read {served} bytes of a {} byte outboard",
        ob.len
    );

    // The pages stay cached, so the same paths read nothing again.
    let before = origin.reads.load(Ordering::SeqCst);
    let mut again = outboard(&origin, TIB, &cache);
    again.load_nodes(&group_at(0)).await.unwrap();
    assert_eq!(origin.reads.load(Ordering::SeqCst), before);
}

/// `evict` drops only the copies of the pages the reader used: a page
/// another draw read again since stays, and so does a page it never used.
#[tokio::test]
async fn evict_drops_only_the_copies_the_reader_used() {
    const TIB: u64 = 1 << 40;
    let origin = VirtualOrigin::new(Answer::Serve);
    let cache = default_cache();
    let mut other = outboard(&origin, TIB, &cache);
    other
        .load_nodes(&group_at(TIB - CHUNK_GROUP_BYTES))
        .await
        .unwrap();
    let mut ob = outboard(&origin, TIB, &cache);
    ob.load_nodes(&group_at(TIB / 2)).await.unwrap();
    let pages = |cache: &OutboardCache| {
        (0..ob.len / OUTBOARD_PAGE_BYTES + 1)
            .filter(|&page| {
                cache
                    .peek(PageKey {
                        hash: Hash::new(b"blob"),
                        outboard_len: ob.len,
                        page,
                    })
                    .is_some()
            })
            .collect::<Vec<_>>()
    };
    let before = pages(&cache);
    // Page 0 holds the root, so both readers used it. Another draw re-reads
    // it after the fault.
    let head = PageKey {
        hash: Hash::new(b"blob"),
        outboard_len: ob.len,
        page: 0,
    };
    cache.insert(head, Bytes::from(vec![0u8; 65_536]), RootId(0));
    ob.evict();
    let after = pages(&cache);
    assert!(after.contains(&0), "the fresh copy of page 0 stays");
    let used: Vec<u64> = ob.used.keys().copied().filter(|&p| p != 0).collect();
    assert!(!used.is_empty());
    assert!(
        used.iter().all(|p| !after.contains(p)),
        "the pages it used go"
    );
    assert!(
        before
            .iter()
            .any(|p| !used.contains(p) && *p != 0 && after.contains(p)),
        "a page only the other reader used stays"
    );
}

/// Concurrent readers of one cold page read it from the origin once: the
/// later ones wait on the page's flight and take the cached copy.
#[tokio::test]
async fn concurrent_readers_of_a_cold_page_read_it_once() {
    let origin = VirtualOrigin::new(Answer::Serve);
    let cache = default_cache();
    let readers = (0..4).map(|_| {
        let mut ob = outboard(&origin, 64 * 1024 * 1024, &cache);
        tokio::spawn(async move { ob.load_nodes(&group_at(0)).await.map(|_| ()) })
    });
    for reader in readers.collect::<Vec<_>>() {
        reader.await.unwrap().unwrap();
    }
    assert_eq!(origin.reads.load(Ordering::SeqCst), 1);
}

/// A page of the wrong length is a wrong-length fault and is not cached; a
/// missing `.meta` is a decline.
#[tokio::test]
async fn a_short_page_or_a_missing_object_faults() {
    let blob = 64 * 1024 * 1024;
    let cache = default_cache();
    let short = VirtualOrigin::new(Answer::Short);
    let fault = outboard(&short, blob, &cache)
        .load_nodes(&group_at(0))
        .await
        .unwrap_err();
    assert!(
        matches!(fault, OutboardFault::WrongLength { page: 0, .. }),
        "{fault}"
    );
    assert!(matches!(
        fault.into_cache_error(Hash::new(b"blob")),
        CacheError::VerifyFailed { .. }
    ));
    assert_eq!(cache.bytes(), 0, "a wrong-length page is not cached");

    let missing = VirtualOrigin::new(Answer::Missing);
    let fault = outboard(&missing, blob, &cache)
        .load_nodes(&group_at(0))
        .await
        .unwrap_err();
    assert!(matches!(fault, OutboardFault::Declined), "{fault}");
}

/// A read through the slice reader that fails parks its typed fault, and a
/// read across a page boundary is byte-exact.
#[tokio::test]
async fn the_slice_reader_parks_its_fault_and_reads_across_pages() {
    let blob = 64 * 1024 * 1024;
    let cache = default_cache();
    let serve = VirtualOrigin::new(Answer::Serve);
    let mut ob = outboard(&serve, blob, &cache);
    let across = ob.read_at(OUTBOARD_PAGE_BYTES - 32, 64).await.unwrap();
    assert_eq!(across.len(), 64);
    assert_eq!(serve.reads.load(Ordering::SeqCst), 2, "one read per page");
    assert!(
        ob.read_at(ob.len, 64).await.is_err(),
        "a read past the end fails"
    );
    assert!(matches!(
        ob.take_fault(),
        Some(OutboardFault::Failed(CacheError::Internal(_)))
    ));

    let missing = VirtualOrigin::new(Answer::Missing);
    let mut ob = outboard(&missing, blob, &default_cache());
    assert!(ob.read_at(0, 64).await.is_err());
    assert!(matches!(ob.take_fault(), Some(OutboardFault::Declined)));
}

/// A blob of one chunk group has an empty outboard: its nodes need no read.
#[tokio::test]
async fn a_one_group_blob_reads_nothing() {
    let origin = VirtualOrigin::new(Answer::Serve);
    let mut ob = outboard(&origin, CHUNK_GROUP_BYTES, &default_cache());
    let nodes = ob.load_nodes(&group_at(0)).await.unwrap();
    assert!(nodes.nodes.is_empty());
    assert_eq!(origin.reads.load(Ordering::SeqCst), 0);
}
