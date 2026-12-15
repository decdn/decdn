use std::sync::Mutex;

use super::*;

fn tag(n: u8) -> B256 {
    B256::repeat_byte(n)
}

fn region(code: &str) -> B256 {
    B256::right_padding_from(code.as_bytes())
}

fn de() -> Region {
    Region::parse("DE").unwrap()
}

fn record(kind: RecordKind, region: B256, key: B256) -> Record {
    Record { kind, region, key }
}

/// A page bound as an iterator count; one past `usize` reads as "all".
fn idx(v: u64) -> usize {
    usize::try_from(v).unwrap_or(usize::MAX)
}

fn following(regions: &[B256]) -> DenyIndex {
    DenyIndex {
        tags: regions.iter().map(|r| (*r, HashSet::new())).collect(),
    }
}

#[test]
fn region_keys_are_sorted_once_each() {
    let fr = Region::parse("FR").unwrap();
    assert_eq!(
        region_keys([fr, de(), fr]),
        vec![region("DE"), region("FR")]
    );
    assert!(region_keys([]).is_empty());
}

#[tokio::test]
async fn a_fixed_region_set_is_followed_at_every_block() {
    let regions = vec![Region::parse("FR").unwrap(), de()];
    assert_eq!(
        regions.followed(7).await.unwrap(),
        vec![region("DE"), region("FR")]
    );
}

#[test]
fn tag_records_change_only_followed_regions() {
    let mut index = following(&[region("DE")]);
    index.apply(&record(RecordKind::TagAdd, region("DE"), tag(1)));
    index.apply(&record(RecordKind::TagAdd, region("US"), tag(2)));
    assert_eq!(index.live_tags(), HashSet::from([tag(1).0]));
    assert!(!index.tags.contains_key(&region("US")));

    index.apply(&record(RecordKind::TagRemove, region("DE"), tag(1)));
    assert!(index.live_tags().is_empty());
}

#[test]
fn body_records_change_no_tag() {
    let mut index = following(&[region("DE")]);
    index.apply(&record(RecordKind::TagAdd, region("DE"), tag(1)));
    let before = index.clone();
    index.apply(&record(RecordKind::Body, region("DE"), tag(9)));
    assert_eq!(index, before);
}

/// Records apply in ledger order: an add then a remove of one tag between two
/// polls leaves it absent, a remove then a re-add leaves it present.
#[test]
fn records_apply_in_ledger_order() {
    let mut index = following(&[region("DE")]);
    index.apply(&record(RecordKind::TagAdd, region("DE"), tag(1)));
    index.apply(&record(RecordKind::TagRemove, region("DE"), tag(1)));
    assert!(index.live_tags().is_empty());
    index.apply(&record(RecordKind::TagAdd, region("DE"), tag(1)));
    assert_eq!(index.live_tags().len(), 1);
}

/// A scripted chain at one current state, read at any block.
#[derive(Default)]
struct FakeChain {
    inner: Mutex<FakeState>,
}

#[derive(Default, Clone)]
struct FakeState {
    safe: u64,
    ledger: Vec<Record>,
    followed: Vec<B256>,
    lists: HashMap<B256, Vec<B256>>,
    /// When set, `tag_count` reports one more entry than it pages.
    short_page: bool,
    /// When set, `getMutations` fails.
    fail_mutations: bool,
    /// Every read call, by name.
    calls: Vec<&'static str>,
}

impl FakeChain {
    fn with(state: FakeState) -> Self {
        Self {
            inner: Mutex::new(state),
        }
    }

    fn update(&self, f: impl FnOnce(&mut FakeState)) {
        f(&mut self.inner.lock().unwrap());
    }

    fn calls(&self, name: &str) -> usize {
        self.inner
            .lock()
            .unwrap()
            .calls
            .iter()
            .filter(|c| **c == name)
            .count()
    }

    fn read<T>(&self, name: &'static str, f: impl FnOnce(&FakeState) -> T) -> T {
        let mut guard = self.inner.lock().unwrap();
        guard.calls.push(name);
        f(&guard)
    }
}

impl BlacklistReads for FakeChain {
    async fn safe_block(&self) -> Result<u64> {
        Ok(self.read("safe_block", |s| s.safe))
    }

    async fn mutation_count(&self, _at: u64) -> Result<u64> {
        Ok(self.read("mutation_count", |s| s.ledger.len() as u64))
    }

    async fn mutations(&self, from: u64, limit: u64, _at: u64) -> Result<Vec<Record>> {
        self.read("mutations", |s| {
            anyhow::ensure!(!s.fail_mutations, "getMutations failed");
            Ok(s.ledger
                .iter()
                .skip(idx(from))
                .take(idx(limit))
                .copied()
                .collect())
        })
    }

    async fn tag_count(&self, region: B256, _at: u64) -> Result<u64> {
        Ok(self.read("tag_count", |s| {
            let n = s.lists.get(&region).map_or(0, Vec::len) as u64;
            if s.short_page { n + 1 } else { n }
        }))
    }

    async fn tag_page(&self, region: B256, offset: u64, limit: u64, _at: u64) -> Result<Vec<B256>> {
        Ok(self.read("tag_page", |s| {
            s.lists.get(&region).map_or_default(|v| {
                v.iter()
                    .skip(idx(offset))
                    .take(idx(limit))
                    .copied()
                    .collect()
            })
        }))
    }

    async fn followed_regions(&self, _at: u64) -> Result<Vec<B256>> {
        Ok(self.read("followed_regions", |s| s.followed.clone()))
    }
}

fn base_state() -> FakeState {
    FakeState {
        safe: 100,
        followed: vec![region("DE")],
        lists: HashMap::from([(region("DE"), vec![tag(1)]), (region("US"), vec![tag(2)])]),
        ledger: vec![record(RecordKind::TagAdd, region("DE"), tag(1))],
        ..FakeState::default()
    }
}

#[tokio::test]
async fn snapshot_pages_only_followed_regions_and_takes_the_cursor() {
    let chain = FakeChain::with(base_state());
    let snap = read_snapshot(&chain).await.unwrap();
    assert_eq!(snap.cursor, 1);
    assert_eq!(snap.block, 100);
    assert_eq!(snap.index.live_tags(), HashSet::from([tag(1).0]));

    chain.update(|s| s.followed = vec![region("DE"), region("US")]);
    let snap = read_snapshot(&chain).await.unwrap();
    assert_eq!(snap.index.live_tags(), HashSet::from([tag(1).0, tag(2).0]));
}

#[tokio::test]
async fn snapshot_aborts_on_a_count_mismatch() {
    let mut state = base_state();
    state.short_page = true;
    let chain = FakeChain::with(state);
    let err = read_snapshot(&chain).await.unwrap_err();
    assert!(format!("{err:#}").contains("partial set"), "{err:#}");
}

#[tokio::test]
async fn poll_applies_new_records_in_order_and_moves_the_cursor() {
    let chain = FakeChain::with(base_state());
    let mut state = LedgerState::from_snapshot(read_snapshot(&chain).await.unwrap());
    chain.update(|s| {
        s.ledger
            .push(record(RecordKind::TagAdd, region("DE"), tag(3)));
        s.ledger
            .push(record(RecordKind::TagRemove, region("DE"), tag(1)));
        s.ledger
            .push(record(RecordKind::TagAdd, region("US"), tag(4)));
    });
    let outcome = state.poll(&chain).await.unwrap();
    assert_eq!(outcome.applied, 3);
    assert!(!outcome.resnapshot);
    assert_eq!(state.cursor, 4);
    assert_eq!(state.index.live_tags(), HashSet::from([tag(3).0]));

    // A quiet ledger reads no record page.
    let before = chain.calls("mutations");
    let outcome = state.poll(&chain).await.unwrap();
    assert_eq!(outcome, PollOutcome::default());
    assert_eq!(chain.calls("mutations"), before);
}

#[tokio::test]
async fn a_failed_record_read_leaves_the_state_unchanged() {
    let chain = FakeChain::with(base_state());
    let mut state = LedgerState::from_snapshot(read_snapshot(&chain).await.unwrap());
    chain.update(|s| {
        s.ledger
            .push(record(RecordKind::TagRemove, region("DE"), tag(1)));
        s.fail_mutations = true;
    });
    let before = state.index.clone();
    assert!(state.poll(&chain).await.is_err());
    assert_eq!(state.cursor, 1);
    assert_eq!(state.index, before);
}

/// A count below the cursor means a reorg past the `safe` block: the poll
/// takes a new snapshot instead of applying records.
#[tokio::test]
async fn a_count_below_the_cursor_takes_a_new_snapshot() {
    let chain = FakeChain::with(base_state());
    let mut state = LedgerState::from_snapshot(read_snapshot(&chain).await.unwrap());
    chain.update(|s| {
        s.ledger.clear();
        s.lists.insert(region("DE"), vec![tag(7)]);
    });
    let outcome = state.poll(&chain).await.unwrap();
    assert!(outcome.resnapshot);
    assert_eq!(state.cursor, 0);
    assert_eq!(state.index.live_tags(), HashSet::from([tag(7).0]));
}

/// A change in the followed regions pages the new region once and drops the
/// old one, so its tags stop applying.
#[tokio::test]
async fn a_region_change_pages_the_new_region_and_drops_the_old() {
    let chain = FakeChain::with(base_state());
    let mut state = LedgerState::from_snapshot(read_snapshot(&chain).await.unwrap());
    chain.update(|s| s.followed = vec![region("US")]);
    let outcome = state.poll(&chain).await.unwrap();
    assert_eq!(outcome.paged_regions, 1);
    assert_eq!(state.index.live_tags(), HashSet::from([tag(2).0]));
    assert!(!state.index.tags.contains_key(&region("DE")));

    let pages = chain.calls("tag_count");
    let outcome = state.poll(&chain).await.unwrap();
    assert_eq!(outcome.paged_regions, 0);
    assert_eq!(chain.calls("tag_count"), pages);
}
