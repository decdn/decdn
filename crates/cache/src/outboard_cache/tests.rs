use super::*;

fn ob(len: usize) -> Bytes {
    Bytes::from(vec![7u8; len])
}

/// Page 0 of a 1000-byte outboard of the blob named `name`.
fn key(name: &[u8]) -> PageKey {
    page(name, 0)
}

/// Page `page` of a 1000-byte outboard of the blob named `name`.
fn page(name: &[u8], page: u64) -> PageKey {
    PageKey {
        hash: Hash::new(name),
        outboard_len: 1000,
        page,
    }
}

/// Root ids for the tests.
const R0: RootId = RootId(0);
const R1: RootId = RootId(1);
const R2: RootId = RootId(2);

fn cache(budget: u64, max_entries: usize) -> OutboardCache {
    OutboardCache::new(budget, max_entries, 64)
}

#[test]
fn a_cached_page_is_returned_to_its_root_only() {
    let cache = cache(100, 16);
    let k = key(b"a");
    assert!(cache.get(k, R2).is_none());
    assert!(cache.insert(k, ob(10), R2));
    assert_eq!(cache.get(k, R2).unwrap().len(), 10);
    assert!(
        cache.get(k, R1).is_none(),
        "another root's copy is not lent out"
    );
    assert_eq!(
        cache.peek(k).unwrap().1,
        R2,
        "a miss for another root keeps it"
    );
    assert_eq!(cache.bytes(), 10);
}

#[test]
fn a_page_of_another_outboard_length_is_another_page() {
    let cache = cache(100, 16);
    let k = key(b"a");
    cache.insert(k, ob(10), R0);
    let other = PageKey {
        outboard_len: 2000,
        ..k
    };
    assert!(cache.get(other, R0).is_none());
    assert!(cache.get(k, R0).is_some());
}

#[test]
fn cached_root_names_the_root_of_the_first_page() {
    let cache = cache(100, 16);
    let h = Hash::new(b"a");
    cache.insert(page(b"a", 1), ob(10), R1);
    assert_eq!(cache.cached_root(h, 1000), None, "page 0 is not cached");
    cache.insert(page(b"a", 0), ob(10), R2);
    assert_eq!(cache.cached_root(h, 1000), Some(R2));
    assert_eq!(cache.cached_root(h, 2000), None);
}

#[test]
fn an_insert_past_the_budget_evicts_the_least_recently_used() {
    let cache = cache(100, 16);
    let (a, b, c) = (key(b"a"), key(b"b"), key(b"c"));
    cache.insert(a, ob(40), R0);
    cache.insert(b, ob(40), R0);
    // Touch `a`, so `b` is the least recently used.
    assert!(cache.get(a, R0).is_some());
    cache.insert(c, ob(40), R0);
    assert!(cache.get(a, R0).is_some());
    assert!(
        cache.get(b, R0).is_none(),
        "the least recently used page goes"
    );
    assert!(cache.get(c, R0).is_some());
    assert_eq!(cache.bytes(), 80);
}

#[test]
fn an_insert_evicts_as_many_pages_as_it_needs() {
    let cache = cache(100, 16);
    let keys: Vec<PageKey> = (0u64..4).map(|i| page(b"a", i)).collect();
    for k in &keys {
        cache.insert(*k, ob(25), R0);
    }
    let big = key(b"big");
    assert!(
        cache.insert(big, ob(100), R0),
        "a page equal to the budget fits"
    );
    assert!(keys.iter().all(|k| cache.get(*k, R0).is_none()));
    assert_eq!(cache.bytes(), 100);
}

#[test]
fn an_empty_page_is_not_cached() {
    let cache = cache(100, 16);
    let k = key(b"a");
    assert!(cache.insert(k, Bytes::new(), R0));
    assert!(cache.get(k, R0).is_none());
}

#[test]
fn the_page_count_is_bounded() {
    let cache = cache(1_000, 2);
    let (a, b, c) = (key(b"a"), key(b"b"), key(b"c"));
    cache.insert(a, ob(1), R0);
    cache.insert(b, ob(1), R0);
    cache.insert(c, ob(1), R0);
    assert!(cache.get(a, R0).is_none(), "the oldest page goes");
    assert!(cache.get(b, R0).is_some() && cache.get(c, R0).is_some());
    assert_eq!(cache.bytes(), 2);
}

#[test]
fn a_page_larger_than_the_budget_is_not_cached() {
    let cache = cache(100, 16);
    let (a, big) = (key(b"a"), key(b"big"));
    cache.insert(a, ob(40), R0);
    assert!(!cache.insert(big, ob(101), R0));
    assert!(cache.get(big, R0).is_none());
    assert!(
        cache.get(a, R0).is_some(),
        "a refused insert evicts nothing"
    );
}

#[test]
fn a_reinsert_replaces_without_double_counting() {
    let cache = cache(100, 16);
    let k = key(b"a");
    cache.insert(k, ob(40), R0);
    cache.insert(k, ob(30), R1);
    assert_eq!(cache.bytes(), 30);
    assert!(cache.get(k, R0).is_none());
    assert_eq!(cache.get(k, R1).unwrap().len(), 30);
}

#[test]
fn evict_root_drops_only_that_roots_pages_of_the_hash() {
    let cache = cache(1_000, 16);
    cache.insert(page(b"a", 0), ob(10), R0);
    cache.insert(page(b"a", 1), ob(10), R0);
    cache.insert(page(b"a", 2), ob(10), R1);
    cache.insert(page(b"b", 0), ob(10), R0);
    cache.evict_root(Hash::new(b"a"), 1000, R0);
    assert!(cache.peek(page(b"a", 0)).is_none());
    assert!(cache.peek(page(b"a", 1)).is_none());
    assert!(
        cache.peek(page(b"a", 2)).is_some(),
        "another root's page stays"
    );
    assert!(cache.peek(page(b"b", 0)).is_some(), "another hash stays");
    assert_eq!(cache.bytes(), 20);
}

#[test]
fn purge_roots_drops_only_the_pages_those_roots_served() {
    let cache = cache(100, 16);
    let (a, b, c) = (key(b"a"), key(b"b"), key(b"c"));
    cache.insert(a, ob(10), R0);
    cache.insert(b, ob(20), R1);
    cache.insert(c, ob(30), R2);
    cache.purge_roots(&[R0, R2]);
    assert!(cache.peek(a).is_none());
    assert!(cache.peek(c).is_none());
    assert_eq!(cache.peek(b).unwrap().1, R1);
    assert_eq!(cache.bytes(), 20);
}
