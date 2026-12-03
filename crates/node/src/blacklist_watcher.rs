//! Regional notice-list sync (ADR 011 § Node behavior).
//!
//! `ContentBlacklist` holds one regional notice list per region. Each entry is
//! a one-way deny tag ([`decdn_protocol::deny_tag()`]), never a content hash.
//! Every paid-delivery node follows the lists of its own region (the
//! canonical code of its on-chain `regionHint`) and of every region in
//! `[content] regions`. It refuses every hash whose tag is listed and evicts
//! every held blob whose tag is listed. The node reads the contract only by
//! `eth_call` and never sends a content hash to its RPC provider.
//!
//! **Boot snapshot.** At the governance chain's `safe` block the node reads
//! `mutationCount` as its ledger cursor, reads its own `regionHint` from
//! `OperatorRegistry`, and pages the tag set of each followed region. A tag set
//! removes by swap-and-pop, so every page and its count come from the one
//! pinned block, and a `seen != count` mismatch aborts the snapshot rather
//! than seat a partial set. A fail-closed readiness gate keeps every ALPN
//! listener shut until the first snapshot is enforced.
//!
//! **Ledger poll.** Every `content_blacklist_poll_interval_sec` (at most five
//! minutes) the node pins the `safe` block again and:
//!
//! 1. reads `mutationCount`; a count below the cursor means the chain
//!    reorganised past the `safe` block, so the node takes a new snapshot;
//! 2. re-reads its `regionHint`, pages each region it now follows for the
//!    first time, and drops each region it no longer follows;
//! 3. reads `getMutations(cursor, …)` up to the count and applies the tag
//!    records of followed regions in ledger order, then moves the cursor. Body
//!    records change no tag.
//!
//! A successful poll stamps the chain-freshness clock whether or not the count
//! moved.
//!
//! **Enforcement** runs after every snapshot and poll: publish the tag set to
//! the cache, whose `refuses` predicate tests the tag of every hash it is
//! asked about (serve, DHT announce, fill, in-flight re-check), then evict
//! every held blob whose tag is listed. The eviction is durable and sticky. A
//! tag that leaves the lists lifts only the refusal.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use alloy::eips::{BlockId, BlockNumberOrTag};
use alloy::primitives::{Address, B256, U256};
use alloy::providers::Provider;
use anyhow::{Context as _, Result};
use decdn_cache::{CacheEngine, Hash};
use decdn_common::redact::sanitize_err_chain;
use decdn_incentive::content_blacklist::ContentBlacklist;
use decdn_incentive::content_blacklist::ContentBlacklist::MutationKind;
use decdn_incentive::operator_registry::OperatorRegistry;
use decdn_protocol::Region;
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::chain_events::boot_retry::{BootFault, BootRetry};
use crate::chain_events::timed;
use crate::chain_freshness::ChainFreshness;
use crate::metrics::Metrics;
use crate::warming_allowance::WarmingAllowance;

/// Page size for the tag sets and the ledger. Bounded so one large set cannot
/// ask for an unbounded array in a single `eth_call`.
const PAGE_SIZE: u64 = 100;

/// Result reported exactly once when the first snapshot either establishes
/// compliance or proves startup cannot safely continue.
pub(crate) type InitialSyncResult = std::result::Result<(), String>;

/// A deny tag, as the lists carry it.
pub(crate) type Tag = [u8; 32];

/// One ledger record, decoded from `ContentBlacklist.Mutation`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Record {
    /// What the record does.
    pub(crate) kind: RecordKind,
    /// The region key.
    pub(crate) region: B256,
    /// The tag, or the body address left-padded.
    pub(crate) key: B256,
}

/// The ledger's record kinds (ADR 011 § Following the mutation ledger).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RecordKind {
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
            // the node goes stale rather than serve on a partial index.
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
pub(crate) struct DenyIndex {
    /// Region key → its listed tags.
    pub(crate) tags: HashMap<B256, HashSet<Tag>>,
}

impl DenyIndex {
    /// Apply one ledger record. A record for a region the index does not
    /// follow, and every body record, changes nothing. Each tag record sets
    /// the whole state of its tag, so a record a snapshot already reflects
    /// leaves the index correct.
    pub(crate) fn apply(&mut self, record: &Record) {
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
    pub(crate) fn live_tags(&self) -> HashSet<Tag> {
        self.tags.values().flatten().copied().collect()
    }
}

/// The regions a node follows: the canonical region of its on-chain
/// `regionHint` and every region in `[content] regions`, as list keys, sorted
/// and without duplicates. An empty or unrecognised `regionHint` adds no key.
pub(crate) fn followed_regions(region_hint: &str, extra: &[Region]) -> Vec<B256> {
    let mut keys: Vec<B256> = Region::parse(region_hint)
        .into_iter()
        .chain(extra.iter().copied())
        .map(|r| B256::new(decdn_protocol::region_key(r)))
        .collect();
    keys.sort_unstable();
    keys.dedup();
    keys
}

/// The chain reads the sync makes, behind a trait so the snapshot, poll and
/// enforcement logic are unit-testable against a scripted chain. Every read
/// but [`Self::safe_block`] is pinned to the block it is given.
///
/// RPITIT with an explicit `+ Send`, because the poll runs on a spawned task.
pub(crate) trait BlacklistReads: Send + Sync {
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
    /// The operator's `regionHint` from `OperatorRegistry.getNodeByAddress`.
    fn region_hint(
        &self,
        operator: Address,
        at: u64,
    ) -> impl Future<Output = Result<String>> + Send;
}

/// Production [`BlacklistReads`] over the live contracts. Every read is
/// bounded by the shared [`timed`] per-call timeout.
pub(crate) struct ContractReads<P: Provider + Clone> {
    contract: ContentBlacklist::ContentBlacklistInstance<P>,
    registry: OperatorRegistry::OperatorRegistryInstance<P>,
}

impl<P: Provider + Clone> BlacklistReads for ContractReads<P> {
    async fn safe_block(&self) -> Result<u64> {
        let block = timed(
            None,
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
        let count = timed(
            None,
            "mutationCount",
            self.contract
                .mutationCount()
                .block(BlockId::number(at))
                .call(),
        )
        .await?;
        u64::try_from(count).context("mutationCount exceeds u64")
    }

    async fn mutations(&self, from: u64, limit: u64, at: u64) -> Result<Vec<Record>> {
        let page = timed(
            None,
            "getMutations",
            self.contract
                .getMutations(U256::from(from), U256::from(limit))
                .block(BlockId::number(at))
                .call(),
        )
        .await?;
        page.iter().map(Record::try_from).collect()
    }

    async fn tag_count(&self, region: B256, at: u64) -> Result<u64> {
        let count = timed(
            None,
            "tagCount",
            self.contract
                .tagCount(region)
                .block(BlockId::number(at))
                .call(),
        )
        .await?;
        u64::try_from(count).context("tagCount exceeds u64")
    }

    async fn tag_page(&self, region: B256, offset: u64, limit: u64, at: u64) -> Result<Vec<B256>> {
        timed(
            None,
            "tags",
            self.contract
                .tags(region, U256::from(offset), U256::from(limit))
                .block(BlockId::number(at))
                .call(),
        )
        .await
    }

    async fn region_hint(&self, operator: Address, at: u64) -> Result<String> {
        let node = timed(
            None,
            "getNodeByAddress",
            self.registry
                .getNodeByAddress(operator)
                .block(BlockId::number(at))
                .call(),
        )
        .await?;
        Ok(node.regionHint)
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
pub(crate) struct Snapshot {
    /// The pinned block.
    pub(crate) block: u64,
    /// `mutationCount` at the block.
    pub(crate) cursor: u64,
    /// The index the snapshot read; its keys are the followed regions.
    pub(crate) index: DenyIndex,
}

/// Read a full snapshot at the `safe` block (ADR 011 § Node behavior).
pub(crate) async fn read_snapshot<R: BlacklistReads>(
    reads: &R,
    operator: Address,
    extra: &[Region],
) -> Result<Snapshot> {
    let at = reads.safe_block().await.context("read the safe block")?;
    let cursor = reads.mutation_count(at).await.context("mutationCount")?;
    let hint = reads
        .region_hint(operator, at)
        .await
        .with_context(|| format!("regionHint of {operator}"))?;
    let mut index = DenyIndex::default();
    for region in followed_regions(&hint, extra) {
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
pub(crate) struct PollOutcome {
    /// The count fell below the cursor, so the poll took a new snapshot.
    pub(crate) resnapshot: bool,
    /// Records read.
    pub(crate) applied: u64,
    /// Regions paged because the node started following them.
    pub(crate) paged_regions: usize,
}

/// The tag index and its ledger cursor.
#[derive(Debug)]
pub(crate) struct LedgerState {
    /// The index; its keys are the followed regions.
    pub(crate) index: DenyIndex,
    /// Records applied so far: the next ledger index to read.
    pub(crate) cursor: u64,
}

impl LedgerState {
    /// The state a snapshot seats.
    pub(crate) fn from_snapshot(snapshot: Snapshot) -> Self {
        Self {
            index: snapshot.index,
            cursor: snapshot.cursor,
        }
    }

    /// One ledger poll at the `safe` block (ADR 011 § Following the mutation
    /// ledger). On `Err` the state is unchanged except for the regions it
    /// already paged.
    pub(crate) async fn poll<R: BlacklistReads>(
        &mut self,
        reads: &R,
        operator: Address,
        extra: &[Region],
    ) -> Result<PollOutcome> {
        let at = reads.safe_block().await.context("read the safe block")?;
        let count = reads.mutation_count(at).await.context("mutationCount")?;
        if count < self.cursor {
            // The chain reorganised past the `safe` block.
            warn!(
                count,
                cursor = self.cursor,
                "blacklist ledger count fell below the cursor; taking a new snapshot"
            );
            *self = Self::from_snapshot(read_snapshot(reads, operator, extra).await?);
            return Ok(PollOutcome {
                resnapshot: true,
                ..PollOutcome::default()
            });
        }
        let hint = reads
            .region_hint(operator, at)
            .await
            .with_context(|| format!("regionHint of {operator}"))?;
        let followed = followed_regions(&hint, extra);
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
        // A region the node stops following leaves the index before the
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

/// The cache side of the sync: what it enforces and where.
pub(crate) struct Enforcer {
    cache: CacheEngine,
    warming: Arc<WarmingAllowance>,
}

impl Enforcer {
    /// An enforcer over `cache`.
    pub(crate) const fn new(cache: CacheEngine, warming: Arc<WarmingAllowance>) -> Self {
        Self { cache, warming }
    }

    /// Publish the live tag set of `state` to the cache, then evict every held
    /// blob whose tag is listed. Runs the store walk on every pass while a tag
    /// is listed, so a blob that landed between two passes is evicted on the
    /// next one. Returns the failures; the next pass retries them, and the
    /// hashes stay refused through the tag set meanwhile.
    pub(crate) async fn enforce(&mut self, state: &LedgerState) -> Vec<(Option<Hash>, String)> {
        self.cache.set_chain_deny_tags(state.index.live_tags());
        let held = match self.cache.chain_denied_held().await {
            Ok(held) => held,
            Err(err) => {
                let err = anyhow::Error::new(err).context("list the store for denied blobs");
                warn!(error = %sanitize_err_chain(&err), "blacklist sync: store walk failed; will retry");
                return vec![(None, format!("{err:#}"))];
            }
        };
        let mut failed = Vec::new();
        let mut evicted = 0usize;
        for hash in held {
            match self.evict(hash).await {
                Ok(()) => evicted += 1,
                Err(cause) => failed.push((Some(hash), cause)),
            }
        }
        if evicted > 0 {
            info!(evicted, "blacklist sync evicted listed blobs");
        }
        failed
    }

    /// Evict one listed blob and drop its warming tag (ADR 041), so a later
    /// reuse of the slot never credits a stale source's allowance.
    async fn evict(&self, hash: Hash) -> Result<(), String> {
        match self.cache.evict(hash).await {
            Ok(()) => {
                info!(%hash, "evicted a blob a regional notice list names (ADR 011)");
                self.warming.forget(hash);
                Ok(())
            }
            Err(err) => {
                let err = anyhow::Error::new(err).context(format!("evict {hash}"));
                warn!(%hash, error = %sanitize_err_chain(&err), "blacklist sync: evict failed; will retry");
                Err(format!("{err:#}"))
            }
        }
    }
}

/// The running sync: the state, its reads and its enforcement.
pub(crate) struct BlacklistSync<R: BlacklistReads> {
    reads: R,
    operator: Address,
    extra: Vec<Region>,
    state: LedgerState,
    enforcer: Enforcer,
    freshness: ChainFreshness,
    metrics: Arc<Metrics>,
}

impl<R: BlacklistReads> BlacklistSync<R> {
    /// One poll and one enforcement pass. A failed poll keeps the current index
    /// and still enforces it.
    pub(crate) async fn tick(&mut self) {
        match self
            .state
            .poll(&self.reads, self.operator, &self.extra)
            .await
        {
            Ok(outcome) => {
                self.freshness.stamp();
                self.metrics.blacklist_watcher_tick();
                debug!(
                    cursor = self.state.cursor,
                    applied = outcome.applied,
                    paged_regions = outcome.paged_regions,
                    resnapshot = outcome.resnapshot,
                    regions = self.state.index.tags.len(),
                    "blacklist ledger poll"
                );
            }
            Err(err) => {
                self.metrics.blacklist_ledger_poll_failure();
                warn!(
                    error = %sanitize_err_chain(&err),
                    "blacklist ledger poll failed; keeping the current tag index"
                );
            }
        }
        let failed = self.enforcer.enforce(&self.state).await;
        if !failed.is_empty() {
            self.metrics
                .blacklist_enforcement_failure(failed.len() as u64);
        }
    }
}

/// The contracts and identity the sync reads with.
pub(crate) struct SyncTarget {
    /// The `ContentBlacklist` deployment.
    pub(crate) content_blacklist: Address,
    /// The `OperatorRegistry` deployment, for the operator's `regionHint`.
    pub(crate) operator_registry: Address,
    /// This node's operator address.
    pub(crate) operator: Address,
    /// `[content] regions`: regions followed beyond the node's own.
    pub(crate) extra_regions: Vec<Region>,
}

/// Take the boot snapshot at the `safe` block and enforce it, then return the
/// running sync. `initial_sync_tx` fires once: `Ok` after a clean pass, so the
/// runtime can gate the ALPN router on blacklist enforcement being live, or
/// `Err` on a deterministic fault or an exhausted boot budget. That failure also
/// returns `Err`, so the router never opens on an un-vetted tag set.
///
/// The snapshot read retries on `boot`'s budget. A failed eviction is a local
/// disk fault, which a retry does not repair, so it fails boot at once.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn bootstrap<P>(
    provider: P,
    target: SyncTarget,
    cache: CacheEngine,
    warming: Arc<WarmingAllowance>,
    initial_sync_tx: oneshot::Sender<InitialSyncResult>,
    metrics: &Arc<Metrics>,
    chain_freshness: ChainFreshness,
    boot: &BootRetry,
) -> Result<BlacklistSync<ContractReads<P>>>
where
    P: Provider + Clone + 'static,
{
    let reads = ContractReads {
        contract: ContentBlacklist::new(target.content_blacklist, provider.clone()),
        registry: OperatorRegistry::new(target.operator_registry, provider),
    };
    let result = boot_sync(
        reads,
        target.operator,
        target.extra_regions,
        Enforcer::new(cache, warming),
        chain_freshness,
        Arc::clone(metrics),
        boot,
    )
    .await;
    match result {
        Ok(sync) => {
            let _ = initial_sync_tx.send(Ok(()));
            info!(
                contract_addr = %target.content_blacklist,
                operator = %target.operator,
                cursor = sync.state.cursor,
                regions = sync.state.index.tags.len(),
                "blacklist sync seated its boot snapshot"
            );
            Ok(sync)
        }
        Err(err) => {
            // Fail CLOSED: the runtime keeps every ALPN listener shut, then
            // aborts startup — a node that cannot vet the takedown set must not
            // serve.
            let _ = initial_sync_tx.send(Err(format!(
                "initial ContentBlacklist sync failed: {}",
                sanitize_err_chain(&err)
            )));
            Err(err)
        }
    }
}

/// [`bootstrap`] over any [`BlacklistReads`].
pub(crate) async fn boot_sync<R: BlacklistReads>(
    reads: R,
    operator: Address,
    extra: Vec<Region>,
    mut enforcer: Enforcer,
    freshness: ChainFreshness,
    metrics: Arc<Metrics>,
    boot: &BootRetry,
) -> Result<BlacklistSync<R>> {
    let snapshot = boot
        .run("ContentBlacklist boot snapshot", || {
            read_snapshot(&reads, operator, &extra)
        })
        .await
        .context("read the ContentBlacklist boot snapshot")?;
    debug!(
        safe_block = snapshot.block,
        cursor = snapshot.cursor,
        "blacklist boot snapshot read"
    );
    let state = LedgerState::from_snapshot(snapshot);
    let failed = enforcer.enforce(&state).await;
    if let Some((hash, cause)) = failed.first() {
        metrics.blacklist_enforcement_failure(failed.len() as u64);
        let what = hash.map_or_else(|| "store walk".to_owned(), |h| format!("evict {h}"));
        return Err(anyhow::Error::from(BootFault(format!("{what}: {cause}")))
            .context("initial ContentBlacklist enforcement could not evict every listed blob"));
    }
    // A node that has just vetted its tag set is never treated as stale.
    freshness.stamp();
    metrics.blacklist_watcher_tick();
    Ok(BlacklistSync {
        reads,
        operator,
        extra,
        state,
        enforcer,
        freshness,
        metrics,
    })
}

/// Run the ledger poll every `interval` until `shutdown` is cancelled. The
/// loop exists because the tag index must follow every regional notice.
pub(crate) async fn run<R: BlacklistReads + 'static>(
    sync: BlacklistSync<R>,
    interval: Duration,
    shutdown: CancellationToken,
) {
    let sync = Arc::new(tokio::sync::Mutex::new(sync));
    crate::chain_events::refresh::run_refresh_loop(interval, interval, None, shutdown, move || {
        let sync = Arc::clone(&sync);
        async move { sync.lock().await.tick().await }
    })
    .await;
}

#[cfg(test)]
#[allow(
    clippy::panic,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing
)]
mod tests;
