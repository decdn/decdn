//! Refresh of the origin attestations this node holds (ADR 022 § Origin
//! Attestation).
//!
//! A node serves and publishes a hash only while it holds a live attestation
//! for it. An attestation expires, and it dies early when its signer loses its
//! seat or its registration. The refresh is per hash: a hash with no valid
//! attestation is due at once, and one with a valid attestation is due from
//! half its lifetime on, plus a per-hash jitter of up to a quarter of the
//! lifetime ([`Attestations::refresh_due`]). A refresh tries each source in
//! turn:
//!
//! 1. **Self.** Its operator may attest and an origin root holds the hash: the
//!    node signs a fresh one in the namespaces whose roots hold the hash and
//!    that its operator may attest in, at most
//!    [`crate::attestations::MAX_NAMESPACES`]. A namespace no root lists any
//!    more is not re-signed, so its attestation expires.
//! 2. **DHT.** The freshest valid attestation in the DHT records for the hash,
//!    in any namespace. While the hash still holds a valid one, it must be
//!    short of its own half-life. Every holder of a popular hash refreshes from the others this way, so the
//!    origin signs about once per hash per half-life, not once per holder.
//! 3. **Origin.** A voucher-less discovery open to the seated origins of each
//!    namespace the hash holds an attestation in, and of the namespaces the
//!    last requests for it named: in each, the attesting origin first, then the
//!    namespace's origin directory. An origin that does not answer is asked
//!    once per refresh, whatever namespaces list it. The node keeps the attestation the served
//!    answer carries and cancels the stream, so the open costs the origin one
//!    signature and no egress.
//!
//! A refresh succeeds when the hash then holds an attestation that expires
//! after the best one it held before. With no valid one held, any valid one is
//! enough. The attestations in other namespaces stay.
//!
//! A refresh runs only while the node holds bytes of the blob. When it holds
//! none, the hash leaves the persistent store instead. A store that cannot be
//! read says nothing about the blob, so the refresh runs.
//!
//! A refresh that finds nothing better retries after
//! [`crate::attestations::REFRESH_RETRY_US`]. With no valid attestation the node
//! neither serves nor publishes the hash, and keeps retrying, so the hash
//! serves again once an origin attests it.
//!
//! The DHT and the origins need the node-to-node pull dependencies, which the
//! runtime provides once the buyer pool is up. A refresh that needs them before
//! that is put off to the next scan: it is no failure, and it counts as
//! waiting.
//!
//! [`REFRESH_CONCURRENCY`] lanes drain one backlog without a pause, so a slow
//! refresh holds one lane and no other hash ([`Queue`]). A request for a hash
//! with no valid attestation ([`Attestations::want`]) starts ahead of the
//! backlog. A scan each [`REFRESH_TICK`] finds the hashes that came due. A stop
//! cancels the refreshes in flight.

use std::collections::{HashSet, VecDeque};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use alloy::primitives::{Address, U256};
use decdn_cache::NamespaceId;
use futures_util::StreamExt as _;
use futures_util::future::BoxFuture;
use futures_util::stream::FuturesUnordered;
use iroh::PublicKey;
use iroh_blobs::Hash;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use super::{NodeOriginDeps, OpenSpec, discovery_answer, discovery_ctx, fallback_origins};
use crate::attestations::{Attestations, RefreshDue};
use crate::dht::NodeId as DhtNodeId;
use crate::dht::negative_cache::Hash as DhtHash;
use crate::dht::publish::{Holding, holding};
use crate::handlers::timestamp_skew::now_us;
use crate::metrics::Metrics;

/// How often the task looks for hashes that came due.
pub(crate) const REFRESH_TICK: Duration = Duration::from_secs(60);

/// How many refreshes run at once.
pub(crate) const REFRESH_CONCURRENCY: usize = 8;

/// How many lanes requested hashes take while others wait. Many requested
/// hashes with no source left thus never hold back the refreshes that keep
/// live hashes served.
const REQUESTED_LANES: usize = REFRESH_CONCURRENCY / 2;

/// The most seated origins one refresh opens a stream to in one namespace.
const MAX_ORIGIN_OPENS: usize = 3;

/// What the refresh task reads and writes.
pub(crate) struct Refresher {
    /// The attestations the node holds.
    pub(crate) attestations: Arc<Attestations>,
    /// The cache engine: what the node holds of a blob, and what its own
    /// backend holds.
    pub(crate) cache: decdn_cache::CacheEngine,
    /// Node metrics.
    pub(crate) metrics: Arc<Metrics>,
    /// The node-to-node pull dependencies, empty until the runtime provides
    /// them. `None` on a node with no node-to-node pull, which refreshes only
    /// what it signs itself.
    pub(crate) pull: Option<Arc<OnceLock<NodeOriginDeps>>>,
}

/// Where a refresh found its fresher attestation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Source {
    Own,
    Dht,
    Origin,
}

/// How a refresh left its lane.
struct Ended {
    /// A request asked for it.
    requested: bool,
    /// It was put off until the node can ask other nodes.
    postponed: bool,
}

/// The hashes that wait for a refresh, and the refreshes that run.
struct Queue<'a> {
    refresher: &'a Refresher,
    /// The hashes the last scan found due, in the order they start.
    backlog: VecDeque<[u8; 32]>,
    /// The running refreshes.
    lanes: FuturesUnordered<BoxFuture<'a, Ended>>,
    /// How many of `lanes` a request asked for.
    requested_lanes: usize,
    /// How many refreshes were put off since the last scan, which finds their
    /// hashes due again.
    postponed: usize,
    /// Whether the last scan knew an origin
    /// ([`crate::dht::AttestationVerifier::knows_origins`]).
    knew_origins: bool,
}

impl<'a> Queue<'a> {
    fn new(refresher: &'a Refresher) -> Self {
        Self {
            refresher,
            backlog: VecDeque::new(),
            lanes: FuturesUnordered::new(),
            requested_lanes: 0,
            postponed: 0,
            knew_origins: true,
        }
    }

    /// Replace the backlog with the hashes due now. A hash whose refresh runs
    /// is not due. Says so once when the node stops or starts to know an
    /// origin: meanwhile no attestation is valid and nothing comes due, so the
    /// backlog alone reads as healthy.
    fn scan(&mut self) {
        let knows = self.refresher.attestations.verifier().knows_origins();
        if knows != self.knew_origins {
            if knows {
                info!("origin attestations: the node knows an origin; refreshes run again");
            } else {
                warn!(
                    "origin attestations: the seated-origin set or the registered set is empty, \
                     so no attestation is valid; the node serves, publishes and refreshes \
                     nothing until a chain read finds an origin"
                );
            }
            self.knew_origins = knows;
        }
        self.postponed = 0;
        self.backlog = self.refresher.attestations.refresh_due(now_us()).into();
    }

    /// Start a refresh on each free lane while a hash waits, and report how
    /// many still wait.
    fn fill(&mut self) {
        while self.lanes.len() < REFRESH_CONCURRENCY {
            let Some((due, requested)) = self.next_due() else {
                break;
            };
            if requested {
                self.requested_lanes = self.requested_lanes.saturating_add(1);
            }
            let refresher = self.refresher;
            self.lanes.push(Box::pin(async move {
                let postponed = refresher.refresh(due).await;
                Ended {
                    requested,
                    postponed,
                }
            }));
        }
        let waiting = self
            .backlog
            .len()
            .saturating_add(self.postponed)
            .saturating_add(self.refresher.attestations.requests_waiting());
        self.refresher.metrics.attestation_refresh_backlog(waiting);
    }

    /// The next hash to refresh, and whether a request asked for it: a
    /// requested hash first, up to [`REQUESTED_LANES`] at a time while others
    /// wait.
    fn next_due(&mut self) -> Option<(RefreshDue, bool)> {
        let attestations = &self.refresher.attestations;
        let now = now_us();
        if self.requested_lanes < REQUESTED_LANES
            && let Some(due) = attestations.claim_requested(now)
        {
            return Some((due, true));
        }
        while let Some(hash) = self.backlog.pop_front() {
            if let Some(due) = attestations.claim(&hash, now) {
                return Some((due, false));
            }
        }
        attestations.claim_requested(now).map(|due| (due, true))
    }

    /// Wait for a running refresh to end. `None` when none runs.
    async fn finished(&mut self) -> Option<()> {
        let ended = self.lanes.next().await?;
        if ended.requested {
            self.requested_lanes = self.requested_lanes.saturating_sub(1);
        }
        if ended.postponed {
            self.postponed = self.postponed.saturating_add(1);
        }
        Some(())
    }
}

/// Keep the lanes busy until `stop` fires.
pub(crate) async fn run(refresher: Refresher, stop: CancellationToken) {
    let mut tick = tokio::time::interval(REFRESH_TICK);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut queue = Queue::new(&refresher);
    loop {
        tokio::select! {
            biased;
            () = stop.cancelled() => return,
            _ = tick.tick() => queue.scan(),
            () = refresher.attestations.requested() => {}
            Some(()) = queue.finished() => {}
        }
        queue.fill();
    }
}

impl Refresher {
    /// Refresh every hash due now, and every requested one, and wait for the
    /// refreshes to end.
    #[cfg(test)]
    pub(crate) async fn refresh_due(&self) {
        let mut queue = Queue::new(self);
        queue.scan();
        queue.fill();
        while queue.finished().await.is_some() {
            queue.fill();
        }
    }

    /// Run the refresh of `due`. Returns whether it was put off because the
    /// node cannot ask other nodes yet.
    async fn refresh(&self, due: RefreshDue) -> bool {
        let hash = Hash::from_bytes(due.hash);
        match holding(&self.cache, hash).await {
            Holding::Refused => {
                self.attestations.forget(&due.hash);
                return false;
            }
            Holding::Nothing => {
                self.attestations.release(&due.hash);
                debug!(%hash, "the node holds no byte of the blob; its origin attestation leaves the store");
                return false;
            }
            Holding::Bytes | Holding::Blocks | Holding::Unknown => {}
        }
        let source = if self.self_signed(&due).await {
            Some(Source::Own)
        } else {
            match self.pull.as_deref().map(OnceLock::get) {
                Some(Some(deps)) => from_network(deps, &due).await,
                Some(None) => {
                    // Half a tick, so the next scan finds the hash due.
                    let half_tick = u64::try_from(REFRESH_TICK.as_micros()).unwrap_or(0) / 2;
                    self.attestations
                        .postpone(&due.hash, now_us().saturating_add(half_tick));
                    return true;
                }
                None => None,
            }
        };
        if self.cache.refuses(hash) {
            // The blob was taken down while the refresh ran, so what the
            // refresh kept goes too.
            self.attestations.forget(&due.hash);
            return false;
        }
        match source {
            Some(Source::Own) => self.metrics.attestation_refreshed_self(),
            Some(Source::Dht) => self.metrics.attestation_refreshed_dht(),
            Some(Source::Origin) => self.metrics.attestation_refreshed_origin(),
            None => {
                self.metrics.attestation_refresh_failed();
                if self.attestations.refresh_failed(&due.hash, now_us()) {
                    debug!(
                        %hash,
                        "no valid origin attestation left and none found; no longer serving the hash"
                    );
                    self.metrics.attestation_expired();
                }
            }
        }
        false
    }

    /// Sign in the namespaces whose roots hold the hash
    /// ([`Attestations::attest_own`]), and say whether that refreshed `due`. The backend is read only when the operator may attest
    /// in one of the hash's namespaces, or when the hash has no valid
    /// attestation at all: the content of other publishers costs no read.
    async fn self_signed(&self, due: &RefreshDue) -> bool {
        let may_sign = self.attestations.can_attest_own()
            && (due.best.is_none()
                || due
                    .namespaces
                    .iter()
                    .any(|(ns, _)| self.attestations.may_attest_own_in(*ns)));
        if !may_sign {
            return false;
        }
        let holding = self
            .cache
            .origin_namespaces_holding(Hash::from_bytes(due.hash))
            .await;
        !holding.is_empty()
            && self
                .attestations
                .attest_own(due.hash, &holding)
                .is_some_and(|live| due.improved_by(&live))
    }
}

/// Find and keep an attestation that improves on what `due` held, in the DHT
/// records first and then at the origins, and say where it came from.
async fn from_network(deps: &NodeOriginDeps, due: &RefreshDue) -> Option<Source> {
    let freshest = freshest_in_dht(deps, due.hash).await;
    if adopt_from_dht(&deps.attestations, due, freshest) {
        return Some(Source::Dht);
    }
    let mut silent = HashSet::new();
    for (namespace, signer) in &due.namespaces {
        if from_origin(deps, due, *namespace, *signer, &mut silent).await {
            return Some(Source::Origin);
        }
    }
    None
}

/// Keep `attestation` when it improves on what `due` held, and say whether the
/// hash holds a better one than that afterwards.
fn adopt(
    attestations: &Attestations,
    due: &RefreshDue,
    attestation: decdn_protocol::OriginAttestation,
) -> bool {
    due.improved_by(&attestation)
        && attestations.keep(due.hash, attestation)
        && attestations
            .live(&due.hash, decdn_cache::ANY_NAMESPACE)
            .is_some_and(|live| due.improved_by(&live))
}

/// The freshest valid attestation the DHT records for `hash` carry.
async fn freshest_in_dht(
    deps: &NodeOriginDeps,
    hash: [u8; 32],
) -> Option<decdn_protocol::OriginAttestation> {
    crate::dht::find_providers(
        &deps.dht_connections,
        &deps.routing_table,
        &deps.participating_set,
        deps.attestations.verifier(),
        &deps.negative_cache,
        &deps.record_store,
        deps.self_id,
        DhtHash::from_bytes(hash),
        // No final batch: the task repeats its lookups, and a refresh asks an
        // origin next, so neither widens a search that found nothing.
        deps.config.lookup,
        Some(&deps.metrics),
    )
    .await
    .freshest
}

/// Keep `freshest`, the freshest valid attestation the DHT records carry for
/// `due.hash`, in whatever namespace, when it improves on what `due` held, and
/// say whether it did. While the hash still holds a valid attestation, one past
/// its own half-life is left: it would come due again at once.
pub(super) fn adopt_from_dht(
    attestations: &Attestations,
    due: &RefreshDue,
    freshest: Option<decdn_protocol::OriginAttestation>,
) -> bool {
    freshest.is_some_and(|attestation| {
        (due.best.is_none() || now_us() < attestation.half_life_at_us())
            && adopt(attestations, due, attestation)
    })
}

/// Ask the seated origins of `namespace` for a fresh attestation over a
/// voucher-less discovery open, `signer`'s node first, and keep the first one
/// that improves on what `due` held. An origin that gives no answer joins
/// `silent`, whose nodes are not asked again.
async fn from_origin(
    deps: &NodeOriginDeps,
    due: &RefreshDue,
    namespace: NamespaceId,
    signer: Option<Address>,
    silent: &mut HashSet<DhtNodeId>,
) -> bool {
    let attesting = signer.map_or_default(|signer| deps.origin_directory.origin_nodes(&[signer]));
    let mut origins =
        fallback_origins(deps, U256::from_be_bytes(namespace), &attesting, None).await;
    origins.retain(|origin| !silent.contains(origin));
    if origins.is_empty() {
        return false;
    }
    let Ok(ctx) = discovery_ctx(deps).await else {
        return false;
    };
    let spec = OpenSpec::new(ctx, namespace, (0, 0));
    for origin in origins.into_iter().take(MAX_ORIGIN_OPENS) {
        let Ok(pk) = PublicKey::from_bytes(origin.as_bytes()) else {
            continue;
        };
        let Some(Ok(opened)) = discovery_answer(deps, pk, due.hash, &spec).await else {
            silent.insert(origin);
            continue;
        };
        let offered = opened
            .served()
            .then(|| opened.ext().origin_attestation.clone())
            .flatten();
        opened.cancel();
        if offered.is_some_and(|attestation| adopt(&deps.attestations, due, attestation)) {
            return true;
        }
    }
    false
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests;
