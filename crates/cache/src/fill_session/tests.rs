use super::{
    FillError, FillSession, IROH_BLOCK_SIZE, ended_at_held_bytes_cap, ended_on_low_disk,
    is_unlanded, is_unlanded_by_siblings, unlanded,
};
use bao_tree::io::fsm::Outboard;
use bao_tree::{BaoTree, blake3};

fn h(byte: u8) -> blake3::Hash {
    blake3::Hash::from([byte; 32])
}

/// A blob spanning several chunk groups, so the tree has interior nodes with hash
/// pairs to save and read back.
const TOTAL: u64 = 5 * 16 * 1024 + 321;

#[tokio::test]
async fn capture_then_load_round_trips_each_internal_node() {
    let session = FillSession::new(h(0xAA), TOTAL);
    let mut reader = session.outboard_reader();
    let tree = BaoTree::new(TOTAL, IROH_BLOCK_SIZE);

    // Capture a distinct pair into every internal node, then read them all back.
    let mut saved = Vec::new();
    for (i, node) in tree.pre_order_nodes_iter().enumerate() {
        if tree.pre_order_offset(node).is_some() {
            let tag = u8::try_from(i % 251).unwrap();
            let pair = (h(tag), h(tag.wrapping_add(101)));
            session.capture(node, pair);
            saved.push((node, pair));
        }
    }
    for (node, pair) in saved {
        assert_eq!(reader.load(node).await.unwrap(), Some(pair));
    }
}

/// The node at the right edge has the highest pre-order offset, so a store sized by
/// offset fails here.
#[tokio::test]
async fn a_captured_pair_loads_at_any_blob_size() {
    let total = 1u64 << 58;
    let session = FillSession::new(h(0xDD), total);
    let mut reader = session.outboard_reader();
    let tree = BaoTree::new(total, IROH_BLOCK_SIZE);
    let root = tree
        .pre_order_nodes_iter()
        .next()
        .expect("a tree has a root");
    let mut edge = root;
    while let Some(child) = edge
        .right_child()
        .filter(|n| tree.pre_order_offset(*n).is_some())
    {
        edge = child;
    }
    assert_ne!(edge, root, "the tree has an interior node below the root");

    let pairs = [(root, (h(1), h(2))), (edge, (h(3), h(4)))];
    session.capture_many(pairs);
    for (node, pair) in pairs {
        assert_eq!(reader.load(node).await.unwrap(), Some(pair));
    }
    assert_eq!(session.outboard().pairs.lock().unwrap().len(), 2);
}

#[test]
fn only_captured_pairs_are_held() {
    let session = FillSession::new(h(0xDD), TOTAL);
    let held = || session.outboard().pairs.lock().unwrap().len();
    assert_eq!(held(), 0, "a fresh session holds no pair");

    let tree = BaoTree::new(TOTAL, IROH_BLOCK_SIZE);
    let node = tree
        .pre_order_nodes_iter()
        .filter(|n| tree.pre_order_offset(*n).is_some())
        .last()
        .expect("an interior node exists");
    session.capture(node, (h(1), h(2)));
    assert_eq!(held(), 1, "one capture holds one pair");
    session.capture(node, (h(1), h(2)));
    assert_eq!(held(), 1, "a re-captured node is held once");
}

#[test]
fn a_captured_leaf_is_not_held() {
    let small = 4 * 1024;
    let session = FillSession::new(h(0xDE), small);
    let leaf = BaoTree::new(small, IROH_BLOCK_SIZE)
        .pre_order_nodes_iter()
        .next()
        .expect("a tree has a root");
    session.capture(leaf, (h(1), h(2)));
    session.capture_many([(leaf, (h(1), h(2)))]);
    assert!(session.outboard().pairs.lock().unwrap().is_empty());
}

#[tokio::test]
async fn capture_many_round_trips_each_internal_node() {
    // One batched `capture_many` must land every pair a per-node `capture` loop
    // would, so a serve leg reads back the whole tree the same way.
    let session = FillSession::new(h(0xBB), TOTAL);
    let mut reader = session.outboard_reader();
    let tree = BaoTree::new(TOTAL, IROH_BLOCK_SIZE);

    let mut batch = Vec::new();
    for (i, node) in tree.pre_order_nodes_iter().enumerate() {
        if tree.pre_order_offset(node).is_some() {
            let tag = u8::try_from(i % 251).unwrap();
            batch.push((node, (h(tag), h(tag.wrapping_add(101)))));
        }
    }
    session.capture_many(batch.clone());
    for (node, pair) in batch {
        assert_eq!(reader.load(node).await.unwrap(), Some(pair));
    }
}

#[tokio::test]
async fn load_awaits_then_resolves_on_capture_many() {
    // A parked reader must wake from the batch's single notify, not only from a
    // per-node one — the notify fires once for the whole admit.
    let session = FillSession::new(h(0xCC), TOTAL);
    let mut reader = session.outboard_reader();
    let tree = BaoTree::new(TOTAL, IROH_BLOCK_SIZE);
    let node = tree
        .pre_order_nodes_iter()
        .find(|n| tree.pre_order_offset(*n).is_some())
        .expect("an interior node exists");
    let pair = (h(7), h(9));

    let load = tokio::spawn(async move { reader.load(node).await });
    tokio::task::yield_now().await;
    assert!(
        !load.is_finished(),
        "load must park until the node is captured"
    );
    session.capture_many([(node, pair)]);
    assert_eq!(load.await.unwrap().unwrap(), Some(pair));
}

#[tokio::test]
async fn one_batch_wakes_every_reader_parked_on_a_node() {
    let session = FillSession::new(h(0xCF), TOTAL);
    let tree = BaoTree::new(TOTAL, IROH_BLOCK_SIZE);
    let node = tree
        .pre_order_nodes_iter()
        .find(|n| tree.pre_order_offset(*n).is_some())
        .expect("an interior node exists");
    let pair = (h(7), h(9));

    let loads = [session.outboard_reader(), session.outboard_reader()]
        .map(|mut reader| tokio::spawn(async move { reader.load(node).await }));
    tokio::task::yield_now().await;
    assert!(
        loads.iter().all(|load| !load.is_finished()),
        "both loads must park until the node is captured"
    );
    session.capture_many([(node, pair)]);
    tokio::task::yield_now().await;
    assert!(
        loads.iter().all(tokio::task::JoinHandle::is_finished),
        "the stored pair wakes both readers"
    );
    for load in loads {
        assert_eq!(load.await.unwrap().unwrap(), Some(pair));
    }
}

#[tokio::test]
async fn a_batch_that_ends_in_a_leaf_wakes_a_parked_reader() {
    // An odd number of chunk groups, so the last node is a leaf with no hash pair.
    let total = 5 * 16 * 1024;
    let session = FillSession::new(h(0xCE), total);
    let mut reader = session.outboard_reader();
    let tree = BaoTree::new(total, IROH_BLOCK_SIZE);
    let (interior, leaves): (Vec<_>, Vec<_>) = tree
        .pre_order_nodes_iter()
        .partition(|n| tree.pre_order_offset(*n).is_some());
    let node = *interior.first().expect("an interior node exists");
    let leaf = *leaves.first().expect("a leaf node exists");
    let pair = (h(7), h(9));

    let load = tokio::spawn(async move { reader.load(node).await });
    tokio::task::yield_now().await;
    assert!(
        !load.is_finished(),
        "load must park until the node is captured"
    );
    session.capture_many([(node, pair), (leaf, (h(1), h(2)))]);
    tokio::task::yield_now().await;
    assert!(load.is_finished(), "the stored pair wakes the reader");
    assert_eq!(load.await.unwrap().unwrap(), Some(pair));
}

#[tokio::test]
async fn leaf_node_loads_none_without_awaiting() {
    // A single-chunk-group blob is one leaf node with no interior hash pairs, so
    // `load(root)` must return `None` immediately (bao_tree sources the leaf from
    // the data reader) and never park — even though nothing was ever captured.
    let small = 4 * 1024;
    let session = FillSession::new(h(1), small);
    let mut reader = session.outboard_reader();
    let tree = BaoTree::new(small, IROH_BLOCK_SIZE);
    let root = tree
        .pre_order_nodes_iter()
        .next()
        .expect("a tree has a root");
    assert!(
        tree.pre_order_offset(root).is_none(),
        "a one-group tree's root is a leaf"
    );
    assert_eq!(reader.load(root).await.unwrap(), None);
}

#[tokio::test]
async fn load_awaits_then_resolves_on_capture() {
    let session = FillSession::new(h(2), TOTAL);
    let mut reader = session.outboard_reader();
    let tree = BaoTree::new(TOTAL, IROH_BLOCK_SIZE);
    let node = tree
        .pre_order_nodes_iter()
        .find(|n| tree.pre_order_offset(*n).is_some())
        .expect("an interior node exists");
    let pair = (h(7), h(9));

    // Load races ahead of capture: it must block, then wake on capture.
    let load = tokio::spawn(async move { reader.load(node).await });
    tokio::task::yield_now().await;
    assert!(
        !load.is_finished(),
        "load must park until the node is captured"
    );
    session.capture(node, pair);
    assert_eq!(load.await.unwrap().unwrap(), Some(pair));
}

#[tokio::test]
async fn load_fails_when_pull_ends_err_before_capture() {
    let session = FillSession::new(h(3), TOTAL);
    let mut reader = session.outboard_reader();
    let tree = BaoTree::new(TOTAL, IROH_BLOCK_SIZE);
    let node = tree
        .pre_order_nodes_iter()
        .find(|n| tree.pre_order_offset(*n).is_some())
        .expect("an interior node exists");

    let load = tokio::spawn(async move { reader.load(node).await });
    tokio::task::yield_now().await;
    session.mark_ended(Err(FillError::new("upstream died")));
    let err = load
        .await
        .unwrap()
        .expect_err("a failed pull must fail the load");
    assert!(err.to_string().contains("upstream pull failed"));
}

#[test]
fn chunk_span_sums_every_finite_piece() {
    use bao_tree::{ChunkNum, ChunkRanges};
    let two =
        &ChunkRanges::from(ChunkNum(0)..ChunkNum(3)) | &ChunkRanges::from(ChunkNum(5)..ChunkNum(9));
    assert_eq!(super::chunk_span(&two), 7);
    assert_eq!(super::chunk_span(&ChunkRanges::empty()), 0);
}

#[test]
fn chunk_span_ignores_an_open_ended_tail() {
    use bao_tree::{ChunkNum, ChunkRanges};
    let open = &ChunkRanges::from(ChunkNum(0)..ChunkNum(2)) | &ChunkRanges::from(ChunkNum(4)..);
    assert_eq!(super::chunk_span(&open), 2);
}

/// A fill ended at the cap on bytes held is found through every layer a serve
/// read wraps it in: bare, as the source of an unlanded read, inside the
/// `io::Error` payload, and under `anyhow` context.
#[test]
fn a_held_cap_end_is_found_through_its_wrappers() {
    let cap = FillError::held_bytes_cap("ended at the cap");
    assert!(ended_at_held_bytes_cap(&cap));
    let read = cap.unlanded("content [0, +1024)");
    assert!(ended_at_held_bytes_cap(&read));
    assert!(is_unlanded(&read));
    let wrapped = anyhow::Error::new(read).context("serve read");
    assert!(wrapped.chain().any(ended_at_held_bytes_cap));
    assert!(wrapped.chain().any(is_unlanded));
}

/// A fill that a low disk ended is found the same way, and so is the store's own
/// error. Neither a cap end nor another fault is one, not even one that names a
/// full disk.
#[test]
fn a_low_disk_end_is_found_through_its_wrappers() {
    let low = FillError::low_disk("free disk is low");
    assert!(ended_on_low_disk(&low) && !ended_at_held_bytes_cap(&low));
    let read = anyhow::Error::new(low.unlanded("content [0, +1024)")).context("serve read");
    assert!(read.chain().any(ended_on_low_disk));
    let store = crate::CacheError::Store(anyhow::Error::new(crate::error::LowDisk::default()));
    let admit = anyhow::Error::new(store).context("admit");
    assert!(admit.chain().any(ended_on_low_disk));

    let full = std::io::Error::from(std::io::ErrorKind::StorageFull);
    assert!(!ended_on_low_disk(&full));
    assert!(!ended_on_low_disk(&FillError::new("upstream reset")));
    assert!(!ended_on_low_disk(&FillError::held_bytes_cap("the cap")));
}

/// Only a read whose covering fills were all siblings names no cause.
#[test]
fn a_read_that_siblings_left_unlanded_names_no_cause() {
    let own = FillError::new("upstream reset").unlanded("content [0, +1024)");
    assert!(is_unlanded(&own) && !is_unlanded_by_siblings(&own));
    let siblings = anyhow::Error::new(unlanded("no live fill")).context("serve read");
    assert!(siblings.chain().any(is_unlanded_by_siblings));
}

/// A fault is no cap end, wrapped or not, and an unlanded read that names
/// no fill of its own carries no cap end either: only the serve leg's check
/// of the bytes held can make it one.
#[test]
fn a_fault_or_a_bare_unlanded_read_is_no_held_cap_end() {
    let fault = FillError::new("upstream reset");
    assert!(!ended_at_held_bytes_cap(&fault));
    let read = fault.unlanded("content [0, +1024)");
    assert!(!ended_at_held_bytes_cap(&read));
    assert!(is_unlanded(&read));
    let bare = unlanded("no live fill covers content [0, +1024)");
    assert!(!ended_at_held_bytes_cap(&bare));
    assert!(is_unlanded(&bare));
    // A flattened message keeps neither mark.
    let flat = std::io::Error::other(format!("{read}"));
    assert!(!ended_at_held_bytes_cap(&flat));
    assert!(!is_unlanded(&flat));
}
