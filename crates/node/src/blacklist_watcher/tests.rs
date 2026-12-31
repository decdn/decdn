use std::collections::{HashMap, HashSet};

use decdn_incentive::content_blacklist::ledger::{DenyIndex, Record, RecordKind};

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

fn following(regions: &[B256]) -> DenyIndex {
    DenyIndex {
        tags: regions.iter().map(|r| (*r, HashSet::new())).collect(),
    }
}

#[test]
fn followed_regions_join_the_hint_and_the_extras_once_each() {
    assert_eq!(
        followed_regions(" de ", &[de(), Region::parse("FR").unwrap()]),
        vec![region("DE"), region("FR")]
    );
    // An empty or unknown hint adds nothing.
    assert!(followed_regions("", &[]).is_empty());
    assert_eq!(followed_regions("??", &[de()]), vec![region("DE")]);
}

/// A chain that lists `tag(1)` in DE, follows DE, and never changes.
struct StillChain;

impl BlacklistReads for StillChain {
    async fn safe_block(&self) -> Result<u64> {
        Ok(100)
    }

    async fn mutation_count(&self, _at: u64) -> Result<u64> {
        Ok(1)
    }

    async fn mutations(&self, _from: u64, _limit: u64, _at: u64) -> Result<Vec<Record>> {
        Ok(vec![record(RecordKind::TagAdd, region("DE"), tag(1))])
    }

    async fn tag_count(&self, region_key: B256, _at: u64) -> Result<u64> {
        Ok(u64::from(region_key == region("DE")))
    }

    async fn tag_page(
        &self,
        region_key: B256,
        _offset: u64,
        _limit: u64,
        _at: u64,
    ) -> Result<Vec<B256>> {
        let lists = HashMap::from([(region("DE"), vec![tag(1)])]);
        Ok(lists.get(&region_key).cloned().unwrap_or_default())
    }

    async fn followed_regions(&self, _at: u64) -> Result<Vec<B256>> {
        Ok(vec![region("DE")])
    }
}

async fn enforcer() -> anyhow::Result<(tempfile::TempDir, CacheEngine, Enforcer)> {
    let tmp = tempfile::tempdir()?;
    let cache = CacheEngine::open(tmp.path(), Vec::new(), 1).await?;
    let enforcer = Enforcer::new(
        cache.clone(),
        Arc::new(WarmingAllowance::new(1000, 0)),
        crate::dht::attestation::test_support::self_signing(),
    );
    Ok((tmp, cache, enforcer))
}

fn listing(hash: Hash) -> LedgerState {
    let mut index = following(&[region("DE")]);
    index.apply(&record(
        RecordKind::TagAdd,
        region("DE"),
        B256::new(decdn_protocol::deny_tag(hash.as_bytes())),
    ));
    LedgerState { index, cursor: 0 }
}

/// Enforcement refuses and evicts a held blob whose tag is listed, leaves an
/// unlisted blob alone, and lifts the refusal when the tag leaves the list
/// (the eviction stays).
#[tokio::test]
async fn enforcement_evicts_held_blobs_whose_tag_is_listed() -> anyhow::Result<()> {
    let (_tmp, cache, mut enforcer) = enforcer().await?;
    let listed = cache.insert_blob(b"listed".to_vec()).await?;
    let kept = cache.insert_blob(b"kept".to_vec()).await?;

    let live = |hash: Hash| {
        enforcer
            .attestations
            .live(hash.as_bytes(), decdn_cache::ANY_NAMESPACE)
            .is_some()
    };
    for hash in [listed, kept] {
        let attestation = crate::dht::attestation::test_support::attest(*hash.as_bytes());
        assert!(enforcer.attestations.keep(*hash.as_bytes(), attestation));
        assert!(live(hash));
    }

    let mut state = listing(listed);
    assert!(enforcer.enforce(&state).await.is_empty());
    let live = |hash: Hash| {
        enforcer
            .attestations
            .live(hash.as_bytes(), decdn_cache::ANY_NAMESPACE)
            .is_some()
    };
    assert!(!live(listed), "its attestation goes with it");
    assert!(live(kept));
    assert!(cache.is_chain_denied(listed));
    assert!(cache.is_evicted(listed));
    assert!(!cache.refuses(kept));
    assert_eq!(cache.chain_deny_tag_count(), 1);

    state.index.apply(&record(
        RecordKind::TagRemove,
        region("DE"),
        B256::new(decdn_protocol::deny_tag(listed.as_bytes())),
    ));
    assert!(enforcer.enforce(&state).await.is_empty());
    assert!(!cache.is_chain_denied(listed));
    assert!(cache.is_evicted(listed), "eviction is sticky");
    Ok(())
}

/// A blob that lands after the tag is listed is refused at once and evicted
/// on the next pass.
#[tokio::test]
async fn a_blob_that_lands_later_is_evicted_on_the_next_pass() -> anyhow::Result<()> {
    let (_tmp, cache, mut enforcer) = enforcer().await?;
    let bytes = b"late".to_vec();
    let hash = Hash::new(&bytes);
    let state = listing(hash);
    assert!(enforcer.enforce(&state).await.is_empty());
    assert!(cache.is_chain_denied(hash));

    cache.insert_blob(bytes).await?;
    assert!(enforcer.enforce(&state).await.is_empty());
    assert!(cache.is_evicted(hash));
    Ok(())
}

/// The boot pass seats the snapshot, enforces it and stamps freshness; a
/// later tick stamps freshness again even when the count did not move.
#[tokio::test]
async fn boot_enforces_and_every_successful_poll_stamps_freshness() -> anyhow::Result<()> {
    let (_tmp, cache, enforcer) = enforcer().await?;
    let metrics = Arc::new(Metrics::new());
    let freshness = ChainFreshness::new(Duration::from_secs(60));
    let boot = BootRetry::single_attempt(Arc::clone(&metrics));
    let mut sync = boot_sync(StillChain, enforcer, freshness.clone(), metrics, &boot).await?;
    assert_eq!(cache.chain_deny_tag_count(), 1);
    assert!(!freshness.is_stale());
    sync.tick().await;
    assert!(!freshness.is_stale());
    Ok(())
}
