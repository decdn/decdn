//! Regional notice-list sync (ADR 011 § Node behavior).
//!
//! `ContentBlacklist` holds one regional notice list per region. Each entry is
//! a one-way deny tag ([`decdn_protocol::deny_tag()`]), never a content hash.
//! Every paid-delivery node follows the lists of its own region (the
//! canonical code of its on-chain `regionHint`) and of every region in
//! `[content] regions`. It refuses every hash whose tag is listed and evicts
//! every held blob whose tag is listed.
//!
//! The snapshot and the ledger poll are
//! [`decdn_incentive::content_blacklist::ledger`]; this module adds what is
//! the node's own:
//!
//! - **Regions.** `OperatorRegions` re-reads the operator's `regionHint` from
//!   `OperatorRegistry` at each pinned block, so a region change on chain
//!   takes effect on the next poll.
//! - **Boot.** A fail-closed readiness gate keeps every ALPN listener shut
//!   until the first snapshot is enforced.
//! - **Poll.** Every `content_blacklist_poll_interval_sec` (at most five
//!   minutes). A successful poll stamps the chain-freshness clock whether or
//!   not the count moved.
//! - **Enforcement** runs after every snapshot and poll: publish the tag set
//!   to the cache, whose `refuses` predicate tests the tag of every hash it is
//!   asked about (serve, DHT announce, fill, in-flight re-check), then evict
//!   every held blob whose tag is listed. The eviction is durable and sticky.
//!   A tag that leaves the lists lifts only the refusal.

use std::sync::Arc;
use std::time::Duration;

use alloy::eips::BlockId;
use alloy::primitives::{Address, B256};
use alloy::providers::Provider;
use anyhow::{Context as _, Result};
use decdn_cache::{CacheEngine, Hash};
use decdn_common::redact::sanitize_err_chain;
use decdn_incentive::content_blacklist::ContentBlacklist;
use decdn_incentive::content_blacklist::ledger::{
    BlacklistReads, ContractReads, LedgerState, RegionSource, read_snapshot, region_keys,
};
use decdn_incentive::operator_registry::OperatorRegistry;
use decdn_protocol::Region;
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::attestations::Attestations;
use crate::chain_events::boot_retry::{BootFault, BootRetry};
use crate::chain_events::{DEFAULT_RPC_CALL_TIMEOUT, timed};
use crate::chain_freshness::ChainFreshness;
use crate::metrics::Metrics;
use crate::warming_allowance::WarmingAllowance;

/// Result reported exactly once when the first snapshot either establishes
/// compliance or proves startup cannot safely continue.
pub(crate) type InitialSyncResult = std::result::Result<(), String>;

/// The regions a node follows: the canonical region of `region_hint` and every
/// region in `extra`, as list keys, sorted and without duplicates. An empty or
/// unrecognised `region_hint` adds no key.
pub(crate) fn followed_regions(region_hint: &str, extra: &[Region]) -> Vec<B256> {
    region_keys(
        Region::parse(region_hint)
            .into_iter()
            .chain(extra.iter().copied()),
    )
}

/// The node's [`RegionSource`]: the region of its operator's on-chain
/// `regionHint` at the pinned block, and every region in `[content] regions`.
pub(crate) struct OperatorRegions<P: Provider + Clone> {
    registry: OperatorRegistry::OperatorRegistryInstance<P>,
    operator: Address,
    extra: Vec<Region>,
}

impl<P: Provider + Clone> RegionSource for OperatorRegions<P> {
    async fn followed(&self, at: u64) -> Result<Vec<B256>> {
        let node = timed(
            None,
            "getNodeByAddress",
            self.registry
                .getNodeByAddress(self.operator)
                .block(BlockId::number(at))
                .call(),
        )
        .await
        .with_context(|| format!("regionHint of {}", self.operator))?;
        Ok(followed_regions(&node.regionHint, &self.extra))
    }
}

/// The cache side of the sync: what it enforces and where.
pub(crate) struct Enforcer {
    cache: CacheEngine,
    warming: Arc<WarmingAllowance>,
    attestations: Arc<Attestations>,
}

impl Enforcer {
    /// An enforcer over `cache`.
    pub(crate) const fn new(
        cache: CacheEngine,
        warming: Arc<WarmingAllowance>,
        attestations: Arc<Attestations>,
    ) -> Self {
        Self {
            cache,
            warming,
            attestations,
        }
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

    /// Evict one listed blob, and drop its warming tag (ADR 041), so a later
    /// reuse of the slot never credits a stale source's allowance, and its
    /// origin attestations (ADR 022).
    async fn evict(&self, hash: Hash) -> Result<(), String> {
        match self.cache.evict(hash).await {
            Ok(()) => {
                info!(%hash, "evicted a blob a regional notice list names (ADR 011)");
                self.warming.forget(hash);
                self.attestations.forget(hash.as_bytes());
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
    state: LedgerState,
    enforcer: Enforcer,
    freshness: ChainFreshness,
    metrics: Arc<Metrics>,
}

impl<R: BlacklistReads> BlacklistSync<R> {
    /// One poll and one enforcement pass. A failed poll keeps the current index
    /// and still enforces it.
    pub(crate) async fn tick(&mut self) {
        match self.state.poll(&self.reads).await {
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

/// The node's chain reads: the list contract, followed by operator region.
type NodeReads<P> = ContractReads<P, OperatorRegions<P>>;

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
    attestations: Arc<Attestations>,
    initial_sync_tx: oneshot::Sender<InitialSyncResult>,
    metrics: &Arc<Metrics>,
    chain_freshness: ChainFreshness,
    boot: &BootRetry,
) -> Result<BlacklistSync<NodeReads<P>>>
where
    P: Provider + Clone + 'static,
{
    let regions = OperatorRegions {
        registry: OperatorRegistry::new(target.operator_registry, provider.clone()),
        operator: target.operator,
        extra: target.extra_regions,
    };
    let reads = ContractReads::new(
        ContentBlacklist::new(target.content_blacklist, provider),
        regions,
        DEFAULT_RPC_CALL_TIMEOUT,
    );
    let result = boot_sync(
        reads,
        Enforcer::new(cache, warming, attestations),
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
    mut enforcer: Enforcer,
    freshness: ChainFreshness,
    metrics: Arc<Metrics>,
    boot: &BootRetry,
) -> Result<BlacklistSync<R>> {
    let snapshot = boot
        .run("ContentBlacklist boot snapshot", || read_snapshot(&reads))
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
