//! Requester-side iterative `FindValue` lookup and its lookup-integrity filters
//! (ADR 022 § `FIND_VALUE` Flow (Cache Miss → DHT Lookup)).
//!
//! Wraps the per-RPC primitive [`super::client::find_value`] in a
//! standard Kademlia iteration with α=3 parallelism, three response
//! filters applied in order, and provider-set randomisation before
//! return. The lookup returns the *raw* surviving provider set;
//! ranking / probing belongs to the downstream caller.
//!
//! The provider set starts with the records this node itself stores for the
//! target: a node that is among the closest to a hash receives its records,
//! and no peer names a node its own records. They pass the filters below like
//! any answer, and they count toward K: when they alone name K providers, no
//! network round runs.
//!
//! ## Termination
//!
//! Stops as soon as **either**:
//! - `providers.len() >= k` (saturation — caller has enough to open), OR
//! - a full round completes without surfacing any candidate strictly
//!   closer to `target` than the current best queried node
//!   (convergence), OR
//! - [`MAX_LOOKUP_ROUNDS`] rounds have run.
//!
//! Convergence means the lookup reached the peers nearest the target, not that
//! it asked every peer that stores a record: a publisher sends a record to K+3
//! peers, and a round asks α. So a lookup that converges when no peer has
//! named a provider, with a round to spare, asks up to
//! [`FINAL_BATCH_ROUNDS`] × α of the nearest remaining candidates at once, and
//! stops whatever they answer. It runs only for a caller that turns
//! [`LookupConfig::final_batch`] on. This node's own records do not count
//! here: they say nothing about what the peers hold.
//!
//! The empty-providers
//! convergence case lets the caller fall back to the on-chain
//! origin-directory ([`super::OriginDirectory`]) per ADR 022 § `FIND_VALUE` Flow.
//!
//! ## Lookup-integrity filters (ADR 022 § `FIND_VALUE` Flow (Cache Miss → DHT Lookup))
//!
//! Applied in order to **every** `FindValueResponse`:
//! 1. **XOR-distance** — drop `closer_nodes` entries whose distance
//!    to the target is not strictly less than the responder's own
//!    distance. Honest Kademlia responders never produce such entries.
//! 2. **Participating set** — drop non-participating `NodeId`s from both
//!    `closer_nodes` and `providers`. The DHT routing pool is
//!    restricted to participating nodes by spec.
//! 3. **Negative cache** — drop `(provider, target)` pairs the
//!    requester has already observed answering a discovery open with
//!    `NotFound` within the cache TTL. Only applies to `providers`, never to
//!    `closer_nodes`.
//! 4. **Origin attestation** — drop a provider whose attestation does
//!    not recover to a seated origin (ADR 022 § Origin Attestation). This
//!    check is the requester's own, so a receiver that stores invalid
//!    records cannot make this node pull from their holders. Each distinct
//!    attestation is recovered once per lookup.
//!
//! The lookup also returns the seated origin each valid attestation names
//! ([`Lookup::origins`]), including those of providers filter 3 dropped: a
//! stale record still routes the requester to the origin its content came
//! from.
//!
//! After filtering, the surviving provider set is **randomised**
//! before return. ADR 022 § `FIND_VALUE` Flow (Cache Miss → DHT Lookup):
//! "Randomization on the requester is the defense against ordering
//! manipulation."

use std::collections::{BTreeMap, HashMap, HashSet};
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use alloy::primitives::Address;
use decdn_client::Connections;
use decdn_protocol::{Coverage, OriginAttestation};
use indexmap::{IndexMap, IndexSet};
use iroh::{EndpointAddr, PublicKey};
use rand::seq::SliceRandom;
use tokio::task::JoinSet;
use tracing::{Instrument as _, debug, warn};

use crate::dht::attestation::AttestationVerifier;
use crate::dht::client;
use crate::dht::negative_cache::{Hash, NegativeCandidateCache};
use crate::dht::participating_set::ParticipatingSet;
use crate::dht::records::RecordStore;
use crate::dht::routing::{K_BUCKET_SIZE, NODE_ID_LEN, NodeId, RoutingTable, xor_distance_bytes};

/// What one lookup found.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Lookup {
    /// The randomised, filter-surviving providers, each with its stale
    /// coverage hint.
    pub providers: Vec<(NodeId, Coverage)>,
    /// The seated origins the valid attestations in the answers name, in the
    /// order the lookup first saw them. The requester's fallback opens these
    /// before it reads a namespace's origin directory (ADR 022 § `FIND_VALUE`
    /// Flow).
    pub origins: Vec<Address>,
    /// The valid attestation in the answers that expires last. A holder's
    /// refresh takes it before it asks an origin (ADR 022 § Origin
    /// Attestation).
    pub freshest: Option<OriginAttestation>,
}

/// Default α — parallel in-flight RPCs per round. ADR 022 § Routing Table.
pub const DEFAULT_ALPHA: NonZeroUsize = match NonZeroUsize::new(3) {
    Some(n) => n,
    None => NonZeroUsize::MIN,
};
/// Default K — providers-accumulated saturation cap. ADR 022 § Routing Table.
pub const DEFAULT_K: NonZeroUsize = match NonZeroUsize::new(K_BUCKET_SIZE) {
    Some(n) => n,
    None => NonZeroUsize::MIN,
};
/// Default round timeout. Belt over the per-RPC 8s timeout in
/// [`super::client`]; bounds the wall-clock budget for a single
/// iteration even if a few peers hang. A peer that never answers its dial
/// costs the round [`client::DHT_DIAL_TIMEOUT`], not this budget: the dial
/// fails first, the round drains, and the lookup skips the peer for
/// [`crate::dht::routing::DIAL_FAILURE_COOLDOWN`] (#2532).
pub const DEFAULT_ROUND_TIMEOUT: Duration = Duration::from_secs(8);

// The dial budget has to fail before the round does, or a dead peer costs the
// whole round and the lookup never learns which peer it was.
const _: () = assert!(client::DHT_DIAL_TIMEOUT.as_millis() < DEFAULT_ROUND_TIMEOUT.as_millis());

/// Hard ceiling on the number of rounds one lookup may run (#1145 review).
///
/// Each round is individually bounded by `round_timeout`, but the LOOP was not: it exits on
/// convergence (no closer node observed, no candidates left, or K providers found), never on
/// a count. So the lookup's worst case was `round_timeout × (unbounded)`, and it runs INSIDE
/// the caller's outer pull deadline — which is derived from a slack term that has to know
/// what discovery can cost. An unbounded term cannot be budgeted for, and
/// [`crate::selection::PULL_THROUGH_OUTER_SLACK`] budgeted 10 s for something that could
/// exceed that in a single slow round.
///
/// Kademlia converges in `O(log n)` rounds. For the initial deployment target — tens of
/// nodes on a testnet — that is ~2-3 rounds, so this ceiling clears a healthy lookup while
/// bounding the pathological one, which is all a deadline needs. It is NOT generous at scale:
/// at thousands of nodes `O(log n)` with α-way fan-out is already ~10 rounds, ABOVE this cap
/// (`dht_lookup_round_ceiling` is the signal that the network outgrew the constant and it —
/// and `PULL_THROUGH_OUTER_SLACK`, derived from it — must be raised).
pub const MAX_LOOKUP_ROUNDS: u32 = 4;

/// How many rounds' worth of peers the final batch asks at once (ADR 022
/// § `FIND_VALUE` Flow): with α = 3, nine peers in the time of one round.
/// Together with the first round it covers the lookup's whole seed.
pub const FINAL_BATCH_ROUNDS: usize = 3;

/// Lookup tuning knobs. `alpha` and `k` are `NonZeroUsize` so the
/// type system rules out the silent-no-op states a zero would
/// produce — empty batches from `pick_round_batch`, instant
/// "saturation" from `have_enough_providers`. Caller-side clamping
/// belongs at the config-parse boundary, not at every lookup entry.
#[derive(Debug, Clone, Copy)]
pub struct LookupConfig {
    /// Parallel in-flight RPCs per round.
    pub alpha: NonZeroUsize,
    /// Stop after this many providers accumulated.
    pub k: NonZeroUsize,
    /// Per-round timeout — applied around the `JoinSet` drain so a
    /// slow / hanging peer doesn't wedge the iteration.
    pub round_timeout: Duration,
    /// Whether a lookup that converges when no peer has named a provider asks
    /// one final batch of the nearest remaining candidates. Off by default: a
    /// cache miss turns it on, and a task that repeats its lookups leaves it
    /// off.
    pub final_batch: bool,
}

impl Default for LookupConfig {
    fn default() -> Self {
        Self {
            alpha: DEFAULT_ALPHA,
            k: DEFAULT_K,
            round_timeout: DEFAULT_ROUND_TIMEOUT,
            final_batch: false,
        }
    }
}

/// Run the iterative `FindValue` lookup for `target`.
///
/// Returns the randomised, deduplicated, filter-survived provider
/// list. An empty return means convergence with no usable providers
/// — the caller should fall back to the on-chain origin directory
/// (ADR 022 § `FIND_VALUE` Flow) if applicable.
///
/// `own_records` is this node's own record store. Its live records for
/// `target` seed the provider set, through the same filters as a peer's
/// answer, and K of them end the lookup before it asks a peer.
///
/// The function never panics or returns `Err`. Per-peer RPC
/// failures are classified: transport-level failures are absorbed
/// as empty responses and logged at `debug!`; an invalid Ed25519
/// `NodeId` (which implies state corruption upstream) is logged at
/// `warn!`; round-timeout aborts log the aborted-peer count at
/// `warn!`. The lookup is best-effort by spec; total failure
/// manifests as an empty return.
///
/// A peer that does not answer its dial within [`client::DHT_DIAL_TIMEOUT`],
/// or that a round timeout aborts, is marked in the routing table
/// ([`RoutingTable::mark_unreachable`]), and this node's lookups skip it for
/// [`crate::dht::routing::DIAL_FAILURE_COOLDOWN`]: it is left out of the seed
/// and not added from a `closer_nodes` answer (#2532). The skip is this node's
/// own; the peer stays in the table and in the answers this node gives.
///
/// `metrics` is optional so the DHT test suite can drive a lookup without standing one up;
/// the production caller always passes `Some`, and it is the only way the round ceiling
/// and the dial timeouts below become observable.
///
/// Runs inside a `dht_lookup` span that records the `rounds` run, the
/// `providers` found and the `cooling` peers skipped; each round's per-peer
/// RPCs run inside it too.
// Over the argument threshold, and every one of them is a distinct collaborator the
// lookup genuinely needs. Bundling them into a struct would move the same list one level out
// without making any call site clearer.
#[allow(clippy::too_many_arguments)]
#[tracing::instrument(
    name = "dht_lookup",
    skip_all,
    fields(
        hash = %target,
        rounds = tracing::field::Empty,
        providers = tracing::field::Empty,
        cooling = tracing::field::Empty,
    )
)]
pub async fn find_providers(
    conns: &Connections,
    routing_table: &Arc<Mutex<RoutingTable>>,
    participating_set: &Arc<dyn ParticipatingSet>,
    verifier: &AttestationVerifier,
    negative_cache: &NegativeCandidateCache,
    own_records: &Mutex<RecordStore>,
    requester_id: NodeId,
    target: Hash,
    cfg: LookupConfig,
    metrics: Option<&crate::metrics::Metrics>,
) -> Lookup {
    if let Some(metrics) = metrics {
        metrics.dht_findvalue_query();
    }
    let ctx = LookupCtx {
        conns,
        routing_table,
        participating_set: participating_set.as_ref(),
        verifier,
        negative_cache,
        requester_id,
        target,
        cfg,
        metrics,
    };
    let mut state = LookupState::new(
        routing_table,
        participating_set.as_ref(),
        &target,
        requester_id,
        cfg,
    );

    seed_own_records(&ctx, own_records, &mut state);

    let mut rounds_run: u32 = 0;
    for round in 0..MAX_LOOKUP_ROUNDS {
        if state.have_enough_providers() {
            break;
        }
        let batch = state.pick_round_batch(cfg.alpha.get());
        if batch.is_empty() {
            break;
        }
        rounds_run = rounds_run.saturating_add(1);
        let observed_closer = run_round(&ctx, &batch, &mut state).await;
        if !observed_closer {
            if rounds_run < MAX_LOOKUP_ROUNDS && run_final_batch(&ctx, &mut state).await {
                rounds_run = rounds_run.saturating_add(1);
            }
            break;
        }
        // Cut off a lookup that keeps finding closer nodes without saturating. The loop used
        // to run until it converged, with no count bound, so its worst case was unbounded —
        // and it runs inside the caller's outer pull deadline, whose slack term has to know
        // what discovery can cost (#1145 review). Not an error: whatever providers we have
        // are still usable, and the pull proceeds with them.
        //
        // But it is not nothing either, and a `debug!` alone made it invisible at the
        // project's own default `RUST_LOG=info` (#1145 review). Truncating here shrinks the
        // candidate set that feeds `MAX_PROVIDER_ATTEMPTS`, so a node whose network is large
        // enough to hit the ceiling on EVERY lookup is systematically pulling from a worse
        // provider set than it should — and had no way to know. The counter makes "my ceiling
        // is too low for my network size" an observable fact rather than a guess.
        if round + 1 == MAX_LOOKUP_ROUNDS {
            if let Some(metrics) = metrics {
                metrics.dht_lookup_round_ceiling();
            }
            tracing::debug!(
                rounds = MAX_LOOKUP_ROUNDS,
                providers = state.provider_count(),
                "dht lookup: hit the round ceiling; proceeding with the providers found so far"
            );
        }
    }

    let cooling_skipped = state.cooling_skipped;
    let lookup = state.into_lookup();
    let span = tracing::Span::current();
    span.record("rounds", rounds_run);
    span.record("providers", lookup.providers.len());
    span.record("cooling", cooling_skipped);
    lookup
}

/// Fold this node's own live records for the target into `state`, through the
/// filters a peer's answer passes.
fn seed_own_records(
    ctx: &LookupCtx<'_>,
    own_records: &Mutex<RecordStore>,
    state: &mut LookupState,
) {
    let now_us = crate::handlers::timestamp_skew::now_us();
    let providers = {
        let mut records = match own_records.lock() {
            Ok(records) => records,
            Err(poisoned) => {
                warn!("dht lookup: record store mutex poisoned; recovering inner state");
                poisoned.into_inner()
            }
        };
        records.providers_at(&ctx.target, now_us, |attestation, signer| {
            ctx.verifier.still_valid(attestation, signer, now_us)
        })
    };
    let own = decdn_protocol::dht::FindValueResponse {
        hash: ctx.target,
        providers,
        closer_nodes: decdn_protocol::dht::CloserNodes::default(),
    };
    process_response(ctx, own, ctx.requester_id, state);
}

/// Ask the nearest remaining candidates once more when a lookup converged and
/// no peer named a provider, and fold their answers into `state`. The caller
/// stops afterwards whatever they answer. Returns whether a batch ran.
async fn run_final_batch(ctx: &LookupCtx<'_>, state: &mut LookupState) -> bool {
    if !ctx.cfg.final_batch || state.peer_named_provider {
        return false;
    }
    let batch = state.pick_round_batch(ctx.cfg.alpha.get().saturating_mul(FINAL_BATCH_ROUNDS));
    if batch.is_empty() {
        return false;
    }
    run_round(ctx, &batch, state).await;
    true
}

/// Per-peer error category surfaced by a single RPC attempt within a
/// round. Distinguishes:
///
/// - **`InvalidPubKey`** — the candidate `NodeId` failed Ed25519
///   decode. The bytes already survived the routing-table seed
///   (see [`LookupState::new`]) and/or three response filters, so
///   reaching this arm implies one of two upstream paths leaked an
///   invalid id: a corrupt routing table, or a participating set seeded
///   with malformed `NodeId` bytes. Either is actionable and gets a
///   `warn!`.
/// - **`Transport(_)`** — a transport-level RPC failure: a dial that
///   [`client::DHT_DIAL_TIMEOUT`] cut off (a bare [`client::DialTimeout`],
///   which marks the peer in the routing table), a stream drop, or a
///   malformed response decode. Expected best-effort outcome per the
///   function docstring; logged at `debug!`.
enum RoundRpcError {
    InvalidPubKey,
    Transport(anyhow::Error),
}

/// Shared inputs to a lookup round.
struct LookupCtx<'a> {
    /// The node's `cdn/dht/v1` connection map.
    conns: &'a Connections,
    routing_table: &'a Arc<Mutex<RoutingTable>>,
    participating_set: &'a dyn ParticipatingSet,
    verifier: &'a AttestationVerifier,
    negative_cache: &'a NegativeCandidateCache,
    requester_id: NodeId,
    target: Hash,
    cfg: LookupConfig,
    metrics: Option<&'a crate::metrics::Metrics>,
}

/// Run one round of parallel `find_value` RPCs against `batch`,
/// applying the three filters to each response and folding results
/// into `state`. Returns whether the round surfaced any candidate
/// strictly closer to the target than the previous best queried
/// distance (the convergence signal).
async fn run_round(ctx: &LookupCtx<'_>, batch: &[NodeId], state: &mut LookupState) -> bool {
    type RoundResult = (
        NodeId,
        Result<decdn_protocol::dht::FindValueResponse, RoundRpcError>,
    );
    let mut tasks: JoinSet<RoundResult> = JoinSet::new();
    for &peer in batch {
        let conns = ctx.conns.clone();
        let requester_id = ctx.requester_id;
        let target = ctx.target;
        tasks.spawn(
            async move {
                let Ok(pk) = PublicKey::from_bytes(peer.as_bytes()) else {
                    return (peer, Err(RoundRpcError::InvalidPubKey));
                };
                let addr = EndpointAddr::new(pk);
                let result = client::find_value(&conns, addr, target, requester_id)
                    .await
                    .map_err(RoundRpcError::Transport);
                (peer, result)
            }
            .in_current_span(),
        );
    }

    let mut observed_closer = false;
    let mut answered: HashSet<NodeId> = HashSet::with_capacity(batch.len());
    let drain = async {
        while let Some(joined) = tasks.join_next().await {
            match joined {
                Ok((responder, Ok(resp))) => {
                    answered.insert(responder);
                    if process_response(ctx, resp, responder, state) {
                        observed_closer = true;
                    }
                }
                Ok((responder, Err(RoundRpcError::InvalidPubKey))) => {
                    answered.insert(responder);
                    // Bytes already survived the routing-table seed
                    // and/or three response filters; failing Ed25519
                    // decode here points at state corruption upstream.
                    warn!(
                        peer = %responder,
                        "dht lookup: peer NodeId is not a valid Ed25519 public key"
                    );
                }
                Ok((responder, Err(RoundRpcError::Transport(err)))) => {
                    answered.insert(responder);
                    if err.downcast_ref::<client::DialTimeout>().is_some() {
                        if let Some(metrics) = ctx.metrics {
                            metrics.dht_lookup_dial_timeout();
                        }
                        mark_unreachable(ctx, responder);
                    }
                    debug!(peer = %responder, error = %err, "dht lookup: find_value RPC failed");
                }
                Err(err) => {
                    warn!(error = %err, "dht lookup: round task panicked");
                }
            }
        }
    };

    if tokio::time::timeout(ctx.cfg.round_timeout, drain)
        .await
        .is_err()
    {
        // After the drain future drops, `tasks` still holds the
        // handles for peers that hadn't been joined yet — these are
        // the ones being aborted. Logging the count lets a future
        // dashboard distinguish "round drained cleanly" from "round
        // timed out with N peers in flight."
        let aborted = tasks.len();
        if let Some(metrics) = ctx.metrics {
            metrics.dht_lookup_round_timeout();
        }
        warn!(
            aborted_peers = aborted,
            timeout_ms = u64::try_from(ctx.cfg.round_timeout.as_millis()).unwrap_or(u64::MAX),
            "dht lookup: round timeout fired; aborting in-flight RPCs"
        );
        tasks.abort_all();
        // A peer still in flight at the round deadline accepted the dial
        // and then stalled; the next lookups skip it like one that never
        // answered.
        for peer in batch.iter().filter(|peer| !answered.contains(peer)) {
            mark_unreachable(ctx, *peer);
        }
    }

    observed_closer
}

/// Mark `peer` in the routing table so this node's lookups skip it for
/// [`crate::dht::routing::DIAL_FAILURE_COOLDOWN`].
fn mark_unreachable(ctx: &LookupCtx<'_>, peer: NodeId) {
    let now = Instant::now();
    let marked = match ctx.routing_table.lock() {
        Ok(mut table) => table.mark_unreachable(peer, now),
        Err(poisoned) => {
            warn!("dht lookup: routing table mutex poisoned; recovering inner state");
            poisoned.into_inner().mark_unreachable(peer, now)
        }
    };
    if marked {
        debug!(
            peer = %peer,
            cooldown_s = crate::dht::routing::DIAL_FAILURE_COOLDOWN.as_secs(),
            "dht lookup: peer did not answer; lookups skip it for the cooldown"
        );
    }
}

/// Apply the three lookup-integrity filters to one response and
/// fold survivors into `state`. Returns whether any surviving
/// `closer_node` is strictly closer to `target` than the previous
/// best queried distance.
fn process_response(
    ctx: &LookupCtx<'_>,
    resp: decdn_protocol::dht::FindValueResponse,
    responder: NodeId,
    state: &mut LookupState,
) -> bool {
    let unattested = fold_response(
        &ctx.target,
        ctx.participating_set,
        ctx.verifier,
        ctx.negative_cache,
        resp,
        responder,
        state,
    );
    if let Some(metrics) = ctx.metrics {
        for _ in 0..unattested.dropped {
            metrics.dht_lookup_provider_unattested();
        }
    }
    unattested.observed_closer
}

/// What folding one response did, beyond the state it updated.
struct Folded {
    /// Whether a surviving `closer_node` is strictly closer than the best
    /// queried distance.
    observed_closer: bool,
    /// Providers filter 4 dropped for an invalid attestation.
    dropped: usize,
}

/// Filter + fold step shared with the unit tests, which can't easily
/// stand up an `iroh::Endpoint` to populate a full `LookupCtx`. Pure
/// over its inputs.
fn fold_response(
    target: &Hash,
    participating_set: &dyn ParticipatingSet,
    verifier: &AttestationVerifier,
    negative_cache: &NegativeCandidateCache,
    resp: decdn_protocol::dht::FindValueResponse,
    responder: NodeId,
    state: &mut LookupState,
) -> Folded {
    let kept_closer = filter_xor_closer(resp.closer_nodes.into_inner(), target, &responder);
    let kept_closer = filter_participating(kept_closer, participating_set);

    // Filters 2 and 3 apply to `providers` exactly as they do to
    // `closer_nodes` above, but `providers` carries `Coverage` alongside
    // each `NodeId` and the shared filters operate on bare `NodeId`s — run
    // them over the extracted ids, then keep only the `Provider`s whose id
    // survived, so `coverage` rides along to `record_provider` rather than
    // being dropped by a `Vec<NodeId>` round-trip.
    let provider_ids: Vec<NodeId> = resp.providers.iter().map(|p| p.node).collect();
    let participating: HashSet<NodeId> = filter_participating(provider_ids, participating_set)
        .into_iter()
        .collect();
    let openable: HashSet<NodeId> = filter_negative_cache(
        participating.iter().copied().collect(),
        target,
        negative_cache,
    )
    .into_iter()
    .collect();

    // Filter 4 runs over every participating provider, so an origin named only
    // by a record filter 3 dropped still reaches the fallback.
    let mut dropped = 0usize;
    for p in resp
        .providers
        .into_iter()
        .filter(|p| participating.contains(&p.node))
    {
        match state.attesting_origin(verifier, target, &p.attestation) {
            Some(origin) => {
                state.origins.insert(origin);
                state.note_attestation(&p.attestation);
                if openable.contains(&p.node)
                    && state.record_provider(p.node, p.coverage)
                    && responder != state.requester_id
                {
                    state.peer_named_provider = true;
                }
            }
            None => dropped = dropped.saturating_add(1),
        }
    }
    let mut observed_closer = false;
    for c in kept_closer {
        if state.add_candidate(c) {
            observed_closer = true;
        }
    }
    Folded {
        observed_closer,
        dropped,
    }
}

// ============================================================
// Filter helpers, pure free functions (ADR 022 § FIND_VALUE Flow (Cache Miss → DHT Lookup)).
// ============================================================

/// Filter 1: drop `closer_nodes` entries whose XOR distance to
/// `target` is not strictly less than `responder`'s own distance.
/// Honest Kademlia responders never produce such entries; an
/// offending entry is either responder misbehaviour or a relay-induced
/// stale value.
#[must_use]
fn filter_xor_closer(closer_nodes: Vec<NodeId>, target: &Hash, responder: &NodeId) -> Vec<NodeId> {
    // Cross-domain XOR: `target` is a content hash, `responder`/`n` are node
    // ids — they share the 256-bit keyspace (ADR 022 §Routing Table).
    let responder_distance = xor_distance_bytes(responder.as_bytes(), target.as_bytes());
    closer_nodes
        .into_iter()
        .filter(|n| xor_distance_bytes(n.as_bytes(), target.as_bytes()) < responder_distance)
        .collect()
}

/// Filter 2: drop non-participating `NodeId`s. Applies symmetrically to
/// `closer_nodes` and `providers` (the caller invokes once per
/// field). The DHT routing pool is restricted to participating nodes per
/// ADR 022 § `FIND_VALUE` Flow (Cache Miss → DHT Lookup).
#[must_use]
fn filter_participating(
    nodes: Vec<NodeId>,
    participating_set: &dyn ParticipatingSet,
) -> Vec<NodeId> {
    nodes
        .into_iter()
        .filter(|n| participating_set.is_active(n))
        .collect()
}

/// Filter 3: drop `(provider, target)` pairs already present in the
/// negative cache. Only applies to `providers` — a peer that
/// previously denied holding `target` may still legitimately route
/// `closer_nodes` for it.
#[must_use]
fn filter_negative_cache(
    providers: Vec<NodeId>,
    target: &Hash,
    cache: &NegativeCandidateCache,
) -> Vec<NodeId> {
    providers
        .into_iter()
        .filter(|p| !cache.contains_active(p, target))
        .collect()
}

// ============================================================
// Lookup state machine
// ============================================================

/// Candidate set + queried tracking + accumulated providers for a
/// single iterative lookup. Distance to `target` is computed once
/// on insertion and used as the key for closest-first iteration.
struct LookupState {
    target: Hash,
    /// Identity of the local node. Used to reject self from the
    /// candidate / provider sets — self-filtering lives here, on the
    /// state object, so a future caller can't accidentally pollute
    /// the state via a code path that forgets the guard.
    requester_id: NodeId,
    /// Distance → `NodeId`, sorted ascending by XOR distance so
    /// `iter().next()` yields the closest unqueried candidate.
    candidates: BTreeMap<[u8; NODE_ID_LEN], NodeId>,
    queried: HashSet<NodeId>,
    /// Survivor set, deduplicated by `NodeId`, keyed to its most recently
    /// folded `Coverage`. Insertion order preserved; randomisation happens
    /// at return time.
    providers: IndexMap<NodeId, Coverage>,
    /// Whether a peer's answer named a provider that survived the filters.
    /// The requester's own records fold in as an answer of its own and leave
    /// this unset.
    peer_named_provider: bool,
    /// Seated origins named by the valid attestations seen so far.
    origins: IndexSet<Address>,
    /// Each distinct attestation's verdict, so one repeated across answers
    /// is recovered once.
    verdicts: HashMap<OriginAttestation, Option<Address>>,
    /// The valid attestation seen so far that expires last.
    freshest: Option<OriginAttestation>,
    /// Smallest XOR distance among queried nodes so far. New
    /// candidates only count as "closer" if they beat this.
    best_queried_distance: [u8; NODE_ID_LEN],
    /// Peers the routing table skips at the start of this lookup: a dial of
    /// each timed out within the cooldown. A snapshot, taken under the same
    /// lock as the seed; [`Self::add_candidate`] rejects them, from the seed
    /// and from `closer_nodes` alike.
    cooling: HashSet<NodeId>,
    /// Candidates [`Self::add_candidate`] rejected as cooling, one per
    /// rejection, so a peer that several answers name counts each time; the
    /// `cooling` field of the `dht_lookup` span.
    cooling_skipped: u32,
    k: usize,
}

impl LookupState {
    fn new(
        routing_table: &Arc<Mutex<RoutingTable>>,
        participating_set: &dyn ParticipatingSet,
        target: &Hash,
        requester_id: NodeId,
        cfg: LookupConfig,
    ) -> Self {
        let mut state = Self {
            target: *target,
            requester_id,
            candidates: BTreeMap::new(),
            queried: HashSet::new(),
            providers: IndexMap::new(),
            peer_named_provider: false,
            origins: IndexSet::new(),
            verdicts: HashMap::new(),
            freshest: None,
            best_queried_distance: [0xFFu8; NODE_ID_LEN],
            cooling: HashSet::new(),
            cooling_skipped: 0,
            k: cfg.k.get(),
        };
        // Seed from the local routing table. Take more than α so the
        // first round has alternates if the closest few don't answer.
        // The cooling snapshot comes from the same lock, so the seed and
        // the skip list describe one table state. The seed is the nearest
        // `seed_count` peers that are NOT cooling: the table is read past the
        // seed count by the number of cooling peers, so cooling peers near the
        // target cannot crowd a live peer out of the seed. Only participating
        // peers seed it: an entry that lapsed since it entered the table is
        // skipped like any non-participant.
        let seed_count = cfg.alpha.get().saturating_mul(4);
        let now = Instant::now();
        let (seed, cooling, skipped) = match routing_table.lock() {
            Ok(mut t) => Self::seed_from(&mut t, participating_set, target, seed_count, now),
            Err(poisoned) => {
                warn!("dht lookup: routing table mutex poisoned; recovering inner state");
                Self::seed_from(
                    &mut poisoned.into_inner(),
                    participating_set,
                    target,
                    seed_count,
                    now,
                )
            }
        };
        state.cooling = cooling;
        state.cooling_skipped = skipped;
        for peer in seed {
            state.add_candidate(peer);
        }
        state
    }

    /// The nearest `seed_count` participating peers to `target` that are not
    /// cooling at `now`, the cooling snapshot itself, and how many cooling
    /// peers the seed passed over on its way to that count.
    fn seed_from(
        table: &mut RoutingTable,
        participating_set: &dyn ParticipatingSet,
        target: &Hash,
        seed_count: usize,
        now: Instant,
    ) -> (Vec<NodeId>, HashSet<NodeId>, u32) {
        let cooling = table.cooling_peers(now);
        let reach = seed_count.saturating_add(cooling.len());
        let nearest = table.closest_active_unbounded(target.as_bytes(), reach, participating_set);
        let mut seed = Vec::with_capacity(seed_count);
        let mut skipped: u32 = 0;
        for peer in nearest {
            if seed.len() == seed_count {
                break;
            }
            if cooling.contains(&peer) {
                skipped = skipped.saturating_add(1);
            } else {
                seed.push(peer);
            }
        }
        (seed, cooling, skipped)
    }

    /// Insert `peer` into the candidate set if not already present
    /// and not already queried. Returns whether the insertion brought
    /// in a candidate strictly closer than the current best queried
    /// distance (the convergence-tracking signal). Rejects
    /// `requester_id` and a peer in the cooling snapshot.
    fn add_candidate(&mut self, peer: NodeId) -> bool {
        if peer == self.requester_id {
            return false;
        }
        if self.cooling.contains(&peer) {
            self.cooling_skipped = self.cooling_skipped.saturating_add(1);
            return false;
        }
        let dist = xor_distance_bytes(peer.as_bytes(), self.target.as_bytes());
        // XOR distance is bijective for a fixed target, so
        // `contains_key(&dist)` is equivalent to scanning values for
        // `peer` — but O(log N) instead of O(N).
        if self.queried.contains(&peer) || self.candidates.contains_key(&dist) {
            return false;
        }
        let strictly_closer = dist < self.best_queried_distance;
        self.candidates.insert(dist, peer);
        strictly_closer
    }

    /// Pick up to `size` unqueried candidates ordered by closeness, mark
    /// them queried, return the batch. The closest is at the front
    /// of the returned vec.
    fn pick_round_batch(&mut self, size: usize) -> Vec<NodeId> {
        let mut picked = Vec::with_capacity(size);
        while picked.len() < size {
            let Some((&dist, &peer)) = self.candidates.iter().next() else {
                break;
            };
            self.candidates.remove(&dist);
            self.queried.insert(peer);
            if dist < self.best_queried_distance {
                self.best_queried_distance = dist;
            }
            picked.push(peer);
        }
        picked
    }

    /// Insert `peer` into the provider survivor set (or refresh its
    /// coverage if already present). Rejects `requester_id`, and returns
    /// whether it kept `peer`.
    /// `IndexMap::insert` handles dedup and insertion-order preservation —
    /// re-inserting an existing key updates its value in place without
    /// moving it — in one step.
    fn record_provider(&mut self, peer: NodeId, coverage: Coverage) -> bool {
        if peer == self.requester_id {
            return false;
        }
        self.providers.insert(peer, coverage);
        true
    }

    /// The seated origin `attestation` names for the target, or `None` when
    /// it is not valid. A repeated attestation reuses its first verdict.
    fn attesting_origin(
        &mut self,
        verifier: &AttestationVerifier,
        target: &Hash,
        attestation: &OriginAttestation,
    ) -> Option<Address> {
        if let Some(verdict) = self.verdicts.get(attestation) {
            return *verdict;
        }
        let verdict = verifier.verify(*target.as_bytes(), attestation);
        self.verdicts.insert(attestation.clone(), verdict);
        verdict
    }

    /// Keep `attestation`, a valid one, when it expires later than the
    /// freshest seen so far.
    fn note_attestation(&mut self, attestation: &OriginAttestation) {
        if self
            .freshest
            .as_ref()
            .is_none_or(|f| f.expires_at_us() < attestation.expires_at_us())
        {
            self.freshest = Some(attestation.clone());
        }
    }

    fn have_enough_providers(&self) -> bool {
        self.providers.len() >= self.k
    }

    /// Providers accumulated so far — for the round-ceiling log line, which is only useful
    /// if it says what the truncated lookup came away with.
    fn provider_count(&self) -> usize {
        self.providers.len()
    }

    /// Consume state, return the surviving provider set with order
    /// randomised, then truncated to K. ADR 022 § `FIND_VALUE` Flow (Cache
    /// Miss → DHT Lookup) requires randomisation of the *surviving* set — shuffle precedes
    /// truncation so the truncated K is a random sample, not a
    /// deterministic prefix.
    fn into_lookup(self) -> Lookup {
        let mut providers: Vec<(NodeId, Coverage)> = self.providers.into_iter().collect();
        providers.shuffle(&mut rand::rng());
        providers.truncate(self.k);
        Lookup {
            providers,
            origins: self.origins.into_iter().collect(),
            freshest: self.freshest,
        }
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]
mod tests;
