//! The tag index of the regional notice lists a reader follows, kept current
//! from `ContentBlacklist` by `eth_call` (ADR 011 § Node behavior).
//!
//! **Snapshot.** At the governance chain's `safe` block the reader reads
//! `mutationCount` as its ledger cursor, asks its [`RegionSource`] which
//! regions it follows, and pages the tag set of each. A tag set removes by
//! swap-and-pop, so every page and its count come from the one pinned block,
//! and a `seen != count` mismatch aborts the snapshot rather than seat a
//! partial set.
//!
//! **Poll.** Each poll pins the `safe` block again and:
//!
//! 1. reads `mutationCount`; a count below the cursor means the chain
//!    reorganised past the `safe` block, so the poll takes a new snapshot;
//! 2. asks the region source again, pages each region it now follows for the
//!    first time, and drops each region it no longer follows;
//! 3. reads `getMutations(cursor, …)` up to the count and applies the tag
//!    records of followed regions in ledger order, then moves the cursor. Body
//!    records change no tag.
//!
//! The reader sends no content hash to its RPC provider: every entry is a
//! one-way deny tag ([`decdn_protocol::deny_tag()`]). The node follows the
//! region of its own `regionHint` and its configured regions; a gateway
//! follows its configured regions. Each publishes [`DenyIndex::live_tags`] to
//! its own cache.

use std::collections::{HashMap, HashSet};
use std::future::{Future, IntoFuture};
use std::time::Duration;

use alloy::eips::{BlockId, BlockNumberOrTag};
use alloy::primitives::{B256, U256};
use alloy::providers::Provider;
use anyhow::{Context as _, Result};
use decdn_protocol::Region;
use tracing::warn;

use super::ContentBlacklist;
use super::ContentBlacklist::MutationKind;

/// Page size for the tag sets and the ledger. Bounded so one large set cannot
/// ask for an unbounded array in a single `eth_call`.
const PAGE_SIZE: u64 = 100;

/// A deny tag, as the lists carry it.
pub type Tag = [u8; 32];

/// One ledger record, decoded from `ContentBlacklist.Mutation`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Record {
    /// What the record does.
    pub kind: RecordKind,
    /// The region key.
    pub region: B256,
    /// The tag, or the body address left-padded.
    pub key: B256,
}

/// The ledger's record kinds (ADR 011 § Following the mutation ledger).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecordKind {
    /// `addTag`.
    TagAdd,
    /// `removeTag`.
    TagRemove,
    /// `registerRegionalBody` or `deregisterRegionalBody`. Changes no tag.
    Body,
}

impl TryFrom<&ContentBlacklist::Mutation> for Record {
    type Error = anyhow::Error;

    fn try_from(m: &ContentBlacklist::Mutation) -> Result<Self> {
        let kind = match m.kind {
            MutationKind::TAG_ADD => RecordKind::TagAdd,
            MutationKind::TAG_REMOVE => RecordKind::TagRemove,
            MutationKind::BODY_REGISTER | MutationKind::BODY_DEREGISTER => RecordKind::Body,
            // A kind this binary does not know is an ABI drift. Applying around
            // it would leave the index short a change, so the poll fails and
            // the reader keeps its last index rather than seat a partial one.
            MutationKind::__Invalid => anyhow::bail!("unknown ContentBlacklist mutation kind"),
        };
        Ok(Self {
            kind,
            region: m.region,
            key: m.key,
        })
    }
}

/// The local tag index: the tag set of each followed region.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DenyIndex {
    /// Region key → its listed tags.
    pub tags: HashMap<B256, HashSet<Tag>>,
}

impl DenyIndex {
    /// Apply one ledger record. A record for a region the index does not
    /// follow, and every body record, changes nothing. Each tag record sets
    /// the whole state of its tag, so a record a snapshot already reflects
    /// leaves the index correct.
    pub fn apply(&mut self, record: &Record) {
        let Some(set) = self.tags.get_mut(&record.region) else {
            return;
        };
        match record.kind {
            RecordKind::TagAdd => {
                set.insert(record.key.0);
            }
            RecordKind::TagRemove => {
                set.remove(&record.key.0);
            }
            RecordKind::Body => {}
        }
    }

    /// The union of every followed region's tags.
    #[must_use]
    pub fn live_tags(&self) -> HashSet<Tag> {
        self.tags.values().flatten().copied().collect()
    }
}

/// The list keys of `regions`, sorted and without duplicates.
pub fn region_keys(regions: impl IntoIterator<Item = Region>) -> Vec<B256> {
    let mut keys: Vec<B256> = regions
        .into_iter()
        .map(|r| B256::new(decdn_protocol::region_key(r)))
        .collect();
    keys.sort_unstable();
    keys.dedup();
    keys
}

/// Which regions a reader follows at a pinned block.
///
/// RPITIT with an explicit `+ Send`, because a poll runs on a spawned task.
pub trait RegionSource: Send + Sync {
    /// The list keys of the regions followed at block `at`, sorted and
    /// without duplicates ([`region_keys`]).
    fn followed(&self, at: u64) -> impl Future<Output = Result<Vec<B256>>> + Send;
}

/// A fixed set of regions, followed at every block.
impl RegionSource for Vec<Region> {
    async fn followed(&self, _at: u64) -> Result<Vec<B256>> {
        Ok(region_keys(self.iter().copied()))
    }
}

/// The chain reads a snapshot and a poll make, behind a trait so their logic
/// is unit-testable against a scripted chain. Every read but
/// [`Self::safe_block`] is pinned to the block it is given.
pub trait BlacklistReads: Send + Sync {
    /// The number of the governance chain's `safe` block.
    fn safe_block(&self) -> impl Future<Output = Result<u64>> + Send;
    /// `mutationCount`.
    fn mutation_count(&self, at: u64) -> impl Future<Output = Result<u64>> + Send;
    /// `getMutations(from, limit)`.
    fn mutations(
        &self,
        from: u64,
        limit: u64,
        at: u64,
    ) -> impl Future<Output = Result<Vec<Record>>> + Send;
    /// `tagCount(region)`.
    fn tag_count(&self, region: B256, at: u64) -> impl Future<Output = Result<u64>> + Send;
    /// A page of `tags(region, offset, limit)`.
    fn tag_page(
        &self,
        region: B256,
        offset: u64,
        limit: u64,
        at: u64,
    ) -> impl Future<Output = Result<Vec<B256>>> + Send;
    /// The list keys of the regions followed at `at`.
    fn followed_regions(&self, at: u64) -> impl Future<Output = Result<Vec<B256>>> + Send;
}

/// [`BlacklistReads`] over a live `ContentBlacklist`, following the regions
/// `regions` names. Every read is bounded by `call_timeout`: the alloy HTTP
/// provider has no request timeout, so an RPC that holds the connection open
/// and never answers would otherwise stall the poll.
pub struct ContractReads<P: Provider + Clone, S: RegionSource> {
    contract: ContentBlacklist::ContentBlacklistInstance<P>,
    regions: S,
    call_timeout: Duration,
}

impl<P: Provider + Clone, S: RegionSource> std::fmt::Debug for ContractReads<P, S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ContractReads")
            .field("contract", self.contract.address())
            .field("call_timeout", &self.call_timeout)
            .finish_non_exhaustive()
    }
}

impl<P: Provider + Clone, S: RegionSource> ContractReads<P, S> {
    /// Reads of the `ContentBlacklist` at `contract` through `provider`.
    pub const fn new(
        contract: ContentBlacklist::ContentBlacklistInstance<P>,
        regions: S,
        call_timeout: Duration,
    ) -> Self {
        Self {
            contract,
            regions,
            call_timeout,
        }
    }

    async fn timed<T, E, F>(&self, what: &str, call: F) -> Result<T>
    where
        F: IntoFuture<Output = std::result::Result<T, E>>,
        E: std::error::Error + Send + Sync + 'static,
    {
        let d = self.call_timeout;
        tokio::time::timeout(d, call)
            .await
            .map_err(|_| anyhow::anyhow!("{what} timed out after {d:?}"))?
            .map_err(anyhow::Error::new)
    }
}

impl<P: Provider + Clone, S: RegionSource> BlacklistReads for ContractReads<P, S> {
    async fn safe_block(&self) -> Result<u64> {
        let block = self
            .timed(
                "eth_getBlockByNumber(safe)",
                self.contract
                    .provider()
                    .get_block_by_number(BlockNumberOrTag::Safe),
            )
            .await?
            .context("the RPC returned no safe block")?;
        Ok(block.header.number)
    }

    async fn mutation_count(&self, at: u64) -> Result<u64> {
        let call = self.contract.mutationCount().block(BlockId::number(at));
        let count = self.timed("mutationCount", call.call()).await?;
        u64::try_from(count).context("mutationCount exceeds u64")
    }

    async fn mutations(&self, from: u64, limit: u64, at: u64) -> Result<Vec<Record>> {
        let call = self
            .contract
            .getMutations(U256::from(from), U256::from(limit))
            .block(BlockId::number(at));
        let page = self.timed("getMutations", call.call()).await?;
        page.iter().map(Record::try_from).collect()
    }

    async fn tag_count(&self, region: B256, at: u64) -> Result<u64> {
        let call = self.contract.tagCount(region).block(BlockId::number(at));
        let count = self.timed("tagCount", call.call()).await?;
        u64::try_from(count).context("tagCount exceeds u64")
    }

    async fn tag_page(&self, region: B256, offset: u64, limit: u64, at: u64) -> Result<Vec<B256>> {
        let call = self
            .contract
            .tags(region, U256::from(offset), U256::from(limit))
            .block(BlockId::number(at));
        self.timed("tags", call.call()).await
    }

    async fn followed_regions(&self, at: u64) -> Result<Vec<B256>> {
        self.regions.followed(at).await
    }
}

/// Page `region`'s tag set at `at`, count-checked.
async fn read_region<R: BlacklistReads>(reads: &R, region: B256, at: u64) -> Result<HashSet<Tag>> {
    let count = reads
        .tag_count(region, at)
        .await
        .with_context(|| format!("tagCount({region})"))?;
    let mut tags: HashSet<Tag> = HashSet::new();
    let mut offset = 0u64;
    while offset < count {
        let page = reads
            .tag_page(region, offset, PAGE_SIZE, at)
            .await
            .with_context(|| format!("tags(region={region}, offset={offset})"))?;
        if page.is_empty() {
            break;
        }
        offset = offset.saturating_add(page.len() as u64);
        tags.extend(page.into_iter().map(|t| t.0));
    }
    anyhow::ensure!(
        tags.len() as u64 == count,
        "region {region} tag enumeration read {} of {count} entries at block {at}; the pinned \
         set was read inconsistently, so the snapshot would miss a tag — aborting rather than \
         seating a partial set",
        tags.len()
    );
    Ok(tags)
}

/// A full snapshot: the index, the ledger cursor and the regions it was read
/// for, all at one `safe` block.
#[derive(Debug)]
pub struct Snapshot {
    /// The pinned block.
    pub block: u64,
    /// `mutationCount` at the block.
    pub cursor: u64,
    /// The index the snapshot read; its keys are the followed regions.
    pub index: DenyIndex,
}

/// Read a full snapshot at the `safe` block.
///
/// # Errors
///
/// Any failed read, and a tag set whose pages do not add up to its count.
pub async fn read_snapshot<R: BlacklistReads>(reads: &R) -> Result<Snapshot> {
    let at = reads.safe_block().await.context("read the safe block")?;
    let cursor = reads.mutation_count(at).await.context("mutationCount")?;
    let followed = reads
        .followed_regions(at)
        .await
        .context("read the followed regions")?;
    let mut index = DenyIndex::default();
    for region in followed {
        index
            .tags
            .insert(region, read_region(reads, region, at).await?);
    }
    Ok(Snapshot {
        block: at,
        cursor,
        index,
    })
}

/// What one ledger poll did.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct PollOutcome {
    /// The count fell below the cursor, so the poll took a new snapshot.
    pub resnapshot: bool,
    /// Records read.
    pub applied: u64,
    /// Regions paged because the reader started following them.
    pub paged_regions: usize,
}

/// The tag index and its ledger cursor.
#[derive(Debug)]
pub struct LedgerState {
    /// The index; its keys are the followed regions.
    pub index: DenyIndex,
    /// Records applied so far: the next ledger index to read.
    pub cursor: u64,
}

impl LedgerState {
    /// The state a snapshot seats.
    #[must_use]
    pub fn from_snapshot(snapshot: Snapshot) -> Self {
        Self {
            index: snapshot.index,
            cursor: snapshot.cursor,
        }
    }

    /// One ledger poll at the `safe` block (ADR 011 § Following the mutation
    /// ledger). On `Err` the state is unchanged except for the regions it
    /// already paged.
    ///
    /// # Errors
    ///
    /// Any failed read. The caller keeps enforcing the index it holds.
    pub async fn poll<R: BlacklistReads>(&mut self, reads: &R) -> Result<PollOutcome> {
        let at = reads.safe_block().await.context("read the safe block")?;
        let count = reads.mutation_count(at).await.context("mutationCount")?;
        if count < self.cursor {
            // The chain reorganised past the `safe` block.
            warn!(
                count,
                cursor = self.cursor,
                "blacklist ledger count fell below the cursor; taking a new snapshot"
            );
            *self = Self::from_snapshot(read_snapshot(reads).await?);
            return Ok(PollOutcome {
                resnapshot: true,
                ..PollOutcome::default()
            });
        }
        let followed = reads
            .followed_regions(at)
            .await
            .context("read the followed regions")?;
        let mut paged_regions = 0usize;
        for region in &followed {
            if self.index.tags.contains_key(region) {
                continue;
            }
            let tags = read_region(reads, *region, at).await?;
            self.index.tags.insert(*region, tags);
            paged_regions += 1;
        }
        // Read every record before applying any, so a failed page leaves the
        // cursor and the index as they were.
        let mut records = Vec::new();
        let mut from = self.cursor;
        while from < count {
            let page = reads
                .mutations(from, PAGE_SIZE.min(count - from), at)
                .await
                .with_context(|| format!("getMutations(from={from})"))?;
            if page.is_empty() {
                anyhow::bail!("getMutations(from={from}) returned no record below count {count}");
            }
            from = from.saturating_add(page.len() as u64);
            records.extend(page);
        }
        // A region the reader stops following leaves the index before the
        // records apply, so none of its records lands.
        self.index
            .tags
            .retain(|region, _| followed.contains(region));
        for record in &records {
            self.index.apply(record);
        }
        self.cursor = count;
        Ok(PollOutcome {
            resnapshot: false,
            applied: records.len() as u64,
            paged_regions,
        })
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::indexing_slicing)]
mod tests;
