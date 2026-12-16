//! The regional notice lists a gateway follows (ADR 011 § Node behavior).
//!
//! The gateway follows the lists of its own region (`--region`, or
//! `identity.region`) and of every region in `[content] regions`, with the
//! snapshot and ledger poll a node runs
//! ([`decdn_incentive::content_blacklist::ledger`]). A request for a hash
//! whose tag a followed list names answers 451, before any pull and before
//! any cache read ([`Listed`]). Each pass also hands the tags to the cache,
//! which refuses to fill those blobs, and evicts every held blob they name.
//!
//! The first snapshot is read before the gateway serves: a gateway that
//! cannot read its lists does not start. A failed poll keeps the tags it
//! holds and tries again on the next one.

use std::collections::HashSet;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use alloy::primitives::Address;
use anyhow::Context as _;
use decdn_cache::CacheEngine;
use decdn_common::redact::sanitize_err_chain;
use decdn_incentive::content_blacklist::ContentBlacklist;
use decdn_incentive::content_blacklist::ledger::{
    BlacklistReads, ContractReads, LedgerState, Tag, read_snapshot,
};
use decdn_protocol::Region;

/// The per-call timeout of each list read.
const CALL_TIMEOUT: Duration = Duration::from_secs(10);

/// How many times the gateway reads its first snapshot before it gives up.
const BOOT_ATTEMPTS: u32 = 3;

/// The wait between two boot attempts.
const BOOT_RETRY: Duration = Duration::from_secs(2);

/// The deny tags of the lists the gateway follows: empty when it follows
/// none.
#[derive(Debug, Default)]
pub(super) struct Listed {
    tags: RwLock<HashSet<Tag>>,
}

impl Listed {
    /// Whether a followed list names `hash`.
    pub(super) fn names(&self, hash: &[u8; 32]) -> bool {
        let tag = decdn_protocol::deny_tag(hash);
        self.tags
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains(&tag)
    }

    /// Replace the tags with `tags`.
    pub(super) fn set(&self, tags: HashSet<Tag>) {
        *self
            .tags
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = tags;
    }
}

/// What the gateway follows and where it reads it.
#[derive(Debug, Clone)]
pub(super) struct Follow {
    /// The `ContentBlacklist` deployment.
    pub(super) content_blacklist: Address,
    /// The governance chain's JSON-RPC endpoint.
    pub(super) rpc_url: String,
    /// The regions followed, never empty.
    pub(super) regions: Vec<Region>,
    /// The time between two ledger polls.
    pub(super) poll: Duration,
}

/// Read the first snapshot of the lists `follow` names and enforce it, then
/// poll them every `follow.poll` on a task of their own until the task is
/// aborted.
///
/// # Errors
///
/// The first snapshot cannot be read in [`BOOT_ATTEMPTS`] attempts.
pub(super) async fn follow(
    follow: Follow,
    listed: Arc<Listed>,
    cache: Option<CacheEngine>,
) -> anyhow::Result<tokio::task::JoinHandle<()>> {
    let provider = decdn_client::provider::build_read_provider(&follow.rpc_url)?;
    let reads = ContractReads::new(
        ContentBlacklist::new(follow.content_blacklist, provider),
        follow.regions.clone(),
        CALL_TIMEOUT,
    );
    let state = boot(&reads).await.with_context(|| {
        format!(
            "read the regional notice lists of {} from ContentBlacklist {}",
            region_names(&follow.regions),
            follow.content_blacklist
        )
    })?;
    let mut lists = Lists {
        state,
        listed,
        cache,
    };
    lists.enforce().await;
    tracing::info!(
        contract = %follow.content_blacklist,
        regions = %region_names(&follow.regions),
        cursor = lists.state.cursor,
        "the gateway follows the regional notice lists"
    );
    Ok(tokio::spawn(async move {
        let mut ticks = tokio::time::interval(follow.poll);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        ticks.tick().await;
        loop {
            ticks.tick().await;
            lists.tick(&reads).await;
        }
    }))
}

/// The first snapshot, read up to [`BOOT_ATTEMPTS`] times.
async fn boot<R: BlacklistReads>(reads: &R) -> anyhow::Result<LedgerState> {
    let mut attempt = 1;
    loop {
        match read_snapshot(reads).await {
            Ok(snapshot) => return Ok(LedgerState::from_snapshot(snapshot)),
            Err(e) if attempt < BOOT_ATTEMPTS => {
                tracing::warn!(
                    error = %sanitize_err_chain(&e),
                    attempt,
                    "the gateway could not read its notice lists; retrying"
                );
                attempt += 1;
                tokio::time::sleep(BOOT_RETRY).await;
            }
            Err(e) => return Err(e),
        }
    }
}

/// The comma-separated codes of `regions`.
fn region_names(regions: &[Region]) -> String {
    regions
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(",")
}

/// The followed lists, the tags they name, and the cache they keep clean.
struct Lists {
    state: LedgerState,
    listed: Arc<Listed>,
    cache: Option<CacheEngine>,
}

impl Lists {
    /// One poll, then one enforcement pass. A failed poll keeps the tags the
    /// gateway holds.
    async fn tick<R: BlacklistReads>(&mut self, reads: &R) {
        match self.state.poll(reads).await {
            Ok(outcome) => tracing::debug!(
                cursor = self.state.cursor,
                applied = outcome.applied,
                resnapshot = outcome.resnapshot,
                "notice list poll"
            ),
            Err(e) => tracing::warn!(
                error = %sanitize_err_chain(&e),
                "the gateway could not poll its notice lists; keeping the tags it holds"
            ),
        }
        self.enforce().await;
    }

    /// Answer 451 for every listed hash from now on, and evict every held
    /// blob a list names. A failed eviction is tried again on the next pass;
    /// the blob is refused meanwhile.
    async fn enforce(&self) {
        let tags = self.state.index.live_tags();
        self.listed.set(tags.clone());
        let Some(cache) = &self.cache else {
            return;
        };
        cache.set_chain_deny_tags(tags);
        if let Err(e) = evict_listed(cache).await {
            let error = sanitize_err_chain(&e);
            tracing::warn!(%error, "the gateway could not evict every listed blob");
        }
    }
}

/// Evict every blob `cache` holds whose tag its deny tags list.
///
/// # Errors
///
/// The store walk, or the first eviction that fails. The next pass tries
/// again; the blob is refused meanwhile.
async fn evict_listed(cache: &CacheEngine) -> anyhow::Result<()> {
    for hash in cache.chain_denied_held().await? {
        cache
            .evict(hash)
            .await
            .with_context(|| format!("evict {hash}"))?;
        tracing::info!(%hash, "evicted a blob a regional notice list names");
    }
    Ok(())
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests;
