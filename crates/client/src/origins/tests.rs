use std::sync::atomic::{AtomicU32, Ordering};

use alloy::primitives::{Address, Bytes, U256};

use super::{ORIGINS_KEPT, ORIGINS_TTL, OriginLookup, wanted};
use crate::discovery::NodeCandidate;

fn origin(seed: u8) -> NodeCandidate {
    NodeCandidate {
        node_id: iroh::SecretKey::from_bytes(&[seed; 32]).public(),
        operator: Address::repeat_byte(seed),
        region_hint: None,
        multiaddrs: Bytes::new(),
    }
}

/// Namespace 0 has no origins, and a pinned node is the user's only choice.
#[test]
fn a_fetch_with_no_namespace_or_a_pinned_node_wants_no_origins() {
    let namespace = U256::from(7).to_be_bytes();
    assert!(wanted(namespace, false));
    assert!(!wanted(namespace, true));
    assert!(!wanted(decdn_protocol::client::NO_NAMESPACE, false));
}

/// One read serves every fetch of a namespace until it is too old. Another
/// namespace has its own.
#[tokio::test(start_paused = true)]
async fn origins_are_read_once_until_they_expire() {
    let lookup = OriginLookup::default();
    let reads = AtomicU32::new(0);
    let read = || async {
        reads.fetch_add(1, Ordering::Relaxed);
        Ok(vec![origin(1)])
    };
    // A clone shares the kept rows, as the clones of a `ChainConfig` do.
    let clone = lookup.clone();
    assert_eq!(lookup.get(U256::from(7), read).await.unwrap().len(), 1);
    assert_eq!(clone.get(U256::from(7), read).await.unwrap().len(), 1);
    assert_eq!(reads.load(Ordering::Relaxed), 1);
    lookup.get(U256::from(8), read).await.unwrap();
    assert_eq!(reads.load(Ordering::Relaxed), 2);
    tokio::time::advance(ORIGINS_TTL).await;
    lookup.get(U256::from(7), read).await.unwrap();
    assert_eq!(reads.load(Ordering::Relaxed), 3);
}

/// A failed read is not kept: the next fetch reads again.
#[tokio::test]
async fn a_failed_read_is_not_kept() {
    let lookup = OriginLookup::default();
    let failed = lookup
        .get(U256::from(7), || async { anyhow::bail!("rpc down") })
        .await;
    assert!(failed.is_err());
    let read = lookup
        .get(U256::from(7), || async { Ok(vec![origin(1)]) })
        .await;
    assert_eq!(read.unwrap().len(), 1);
}

/// A caller that names many namespaces cannot grow the lookup without bound.
#[tokio::test]
async fn the_lookup_is_bounded() {
    let lookup = OriginLookup::default();
    for ns in 0..=ORIGINS_KEPT * 2 {
        lookup
            .get(U256::from(ns), || async { Ok(Vec::new()) })
            .await
            .unwrap();
        assert!(lookup.0.lock().unwrap().len() <= ORIGINS_KEPT);
    }
}
