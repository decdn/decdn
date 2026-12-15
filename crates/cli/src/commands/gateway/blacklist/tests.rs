use std::sync::Mutex;

use alloy::primitives::B256;
use decdn_cache::Hash;
use decdn_incentive::content_blacklist::ledger::{Record, RecordKind};

use super::*;

fn de() -> B256 {
    B256::new(decdn_protocol::region_key(Region::parse("DE").unwrap()))
}

fn tag_of(hash: Hash) -> B256 {
    B256::new(decdn_protocol::deny_tag(hash.as_bytes()))
}

/// A chain whose DE list holds `listed`, and whose ledger the test appends to.
struct Chain {
    listed: Mutex<Vec<B256>>,
    ledger: Mutex<Vec<Record>>,
}

impl Chain {
    fn listing(tags: &[B256]) -> Self {
        Self {
            listed: Mutex::new(tags.to_vec()),
            ledger: Mutex::default(),
        }
    }
}

impl BlacklistReads for Chain {
    async fn safe_block(&self) -> anyhow::Result<u64> {
        Ok(1)
    }

    async fn mutation_count(&self, _at: u64) -> anyhow::Result<u64> {
        Ok(self.ledger.lock().unwrap().len() as u64)
    }

    async fn mutations(&self, from: u64, limit: u64, _at: u64) -> anyhow::Result<Vec<Record>> {
        let ledger = self.ledger.lock().unwrap();
        Ok(ledger
            .iter()
            .skip(usize::try_from(from)?)
            .take(usize::try_from(limit)?)
            .copied()
            .collect())
    }

    async fn tag_count(&self, region: B256, _at: u64) -> anyhow::Result<u64> {
        if region != de() {
            return Ok(0);
        }
        Ok(self.listed.lock().unwrap().len() as u64)
    }

    async fn tag_page(
        &self,
        region: B256,
        offset: u64,
        limit: u64,
        _at: u64,
    ) -> anyhow::Result<Vec<B256>> {
        if region != de() {
            return Ok(Vec::new());
        }
        let listed = self.listed.lock().unwrap();
        Ok(listed
            .iter()
            .skip(usize::try_from(offset)?)
            .take(usize::try_from(limit)?)
            .copied()
            .collect())
    }

    async fn followed_regions(&self, _at: u64) -> anyhow::Result<Vec<B256>> {
        Ok(vec![de()])
    }
}

/// The first pass names the listed hash and evicts it from the cache; a tag
/// added on the ledger lands on the next poll, and a removed tag lifts the
/// refusal while the eviction stays.
#[tokio::test]
async fn the_lists_refuse_and_evict_what_they_name() -> anyhow::Result<()> {
    let tmp = tempfile::tempdir()?;
    let cache = CacheEngine::open(tmp.path(), Vec::new(), 1).await?;
    let listed_blob = cache.insert_blob(b"listed".to_vec()).await?;
    let later = cache.insert_blob(b"later".to_vec()).await?;
    let kept = cache.insert_blob(b"kept".to_vec()).await?;
    let chain = Chain::listing(&[tag_of(listed_blob)]);
    let names = Arc::new(Listed::default());
    let mut lists = Lists {
        state: boot(&chain).await?,
        listed: Arc::clone(&names),
        cache: Some(cache.clone()),
    };
    lists.enforce().await;
    assert!(names.names(listed_blob.as_bytes()));
    assert!(cache.is_evicted(listed_blob));
    assert!(!names.names(kept.as_bytes()));
    assert!(!cache.is_evicted(kept));

    chain.ledger.lock().unwrap().extend([
        Record {
            kind: RecordKind::TagAdd,
            region: de(),
            key: tag_of(later),
        },
        Record {
            kind: RecordKind::TagRemove,
            region: de(),
            key: tag_of(listed_blob),
        },
    ]);
    lists.tick(&chain).await;
    assert!(names.names(later.as_bytes()));
    assert!(cache.is_evicted(later));
    assert!(!names.names(listed_blob.as_bytes()), "the refusal lifts");
    assert!(cache.is_evicted(listed_blob), "the eviction stays");
    Ok(())
}

/// A gateway with no cache still names the listed hashes.
#[tokio::test]
async fn a_gateway_with_no_cache_still_refuses() -> anyhow::Result<()> {
    let hash = Hash::new(b"listed");
    let chain = Chain::listing(&[tag_of(hash)]);
    let names = Arc::new(Listed::default());
    let lists = Lists {
        state: boot(&chain).await?,
        listed: Arc::clone(&names),
        cache: None,
    };
    lists.enforce().await;
    assert!(names.names(hash.as_bytes()));
    Ok(())
}

#[test]
fn region_names_join_the_codes() {
    let regions = [Region::parse("DE").unwrap(), Region::parse("FR").unwrap()];
    assert_eq!(region_names(&regions), "DE,FR");
}
