//! DHT bootstrap (ADR 022 §Bootstrap).
//!
//! On node startup the routing table is empty. ADR 022 specifies:
//!
//!  1. Build initial routing table from the on-chain registry peer list
//!     (same source as the peer table bootstrap in ADR 019).
//!  2. Issue `FindNode(self.node_id)` to those initial peers —
//!     standard Kademlia self-lookup populates k-buckets with peers
//!     close to the local id.
//!
//! Step 1 here reads from a [`ParticipatingSet`]. The daemon supplies the
//! chain-backed [`ChainParticipatingSet`](crate::dht::chain_participating_set::ChainParticipatingSet),
//! projected from `OperatorRegistry`; `ConfigParticipatingSet` is the in-memory
//! implementation of the same trait that tests seed directly.
//!
//! Step 2 runs in parallel against up to a small fan-out of the seed
//! set, with a generous timeout. Failures are non-fatal — a node that
//! can't reach any seed at boot still has a populated routing table
//! from step 1. While this node participates, inbound traffic refreshes
//! the table via the handler's per-request `note_peer_seen` path, and the
//! bucket-refresh task ([`super::bucket_refresh`]) eventually fills the
//! K-closest buckets via `FindNode` probes of random per-bucket targets.
//!
//! Step 2 runs only while this node participates. A receiver answers a
//! `FindNode` from a node outside the participating set, but does not add
//! that node to its routing table. Such a self-lookup cannot make other
//! nodes learn this node, and it costs the receivers work. The node pays
//! for its silence: no peer adds it, so no inbound traffic refreshes its
//! table either. Its table keeps the participants step 1 seeded and learns
//! none that join later, and its `FindValue` lookups start from that table.
//! [`run_join_lookup`] runs step 2 when the node joins the set, with no
//! restart, and again while no self-lookup has reached a peer.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use decdn_client::Connections;
use iroh::{EndpointAddr, PublicKey};
use rand::seq::SliceRandom;
use tokio_util::sync::CancellationToken;

use crate::dht::chain_projection::with_lock;
use crate::dht::client;
use crate::dht::participating_set::ParticipatingSet;
use crate::dht::routing::{NodeId, RoutingTable};

/// Cap on the number of seed peers we probe in parallel during the
/// initial self-lookup. The full participating set may be hundreds of nodes;
/// fanning out to all of them at boot would generate a synchronised
/// connection storm against the responding subset. The first few
/// successful responses are enough to seed the k-buckets — iterative
/// lookup (and the bucket-refresh task) will reach the rest at the
/// rate ADR 022 §Routing Table prescribes (one refresh per bucket
/// per hour).
pub const BOOTSTRAP_FANOUT: usize = 8;

/// How often [`run_join_lookup`] reads this node's own participation.
/// The participating set is a local read, so the poll costs nothing on the
/// network. Once the local participating set shows a join, the
/// self-lookup waits at most this long.
pub const JOIN_POLL_INTERVAL: Duration = Duration::from_secs(30);

/// Summary of a bootstrap run, returned for logs + tests.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BootstrapOutcome {
    /// Number of distinct seed `NodeId`s the participating set provided.
    pub seeds_seen: usize,
    /// Number of seeds inserted into the routing table.
    pub seeds_inserted: usize,
    /// Whether step 2, the self-lookup, ran. It runs only while this node
    /// participates.
    pub self_lookup_ran: bool,
    /// Number of seeds we successfully `FindNode`'d (any response).
    pub find_node_ok: usize,
    /// Number of seeds whose `FindNode` failed (timeout, transport, etc).
    pub find_node_err: usize,
    /// Number of additional peers learned from `closer_nodes` responses
    /// and inserted into the routing table.
    pub closer_peers_inserted: usize,
    /// Number of participating-set entries the self-lookup skipped because
    /// they are not valid Ed25519 public keys.
    pub invalid_entries: usize,
}

/// Summary of one self-lookup (step 2).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SelfLookupOutcome {
    /// Number of seeds we successfully `FindNode`'d (any response).
    pub find_node_ok: usize,
    /// Number of seeds whose `FindNode` failed (timeout, transport, etc).
    pub find_node_err: usize,
    /// Number of additional peers learned from `closer_nodes` responses
    /// and inserted into the routing table.
    pub closer_peers_inserted: usize,
    /// Number of participating-set entries skipped because they are not
    /// valid Ed25519 public keys. They are never asked, so they count in
    /// neither `find_node_ok` nor `find_node_err`.
    pub invalid_entries: usize,
}

/// Seed the routing table and, while this node participates, run the
/// initial self-lookup. Returns a summary so the runtime can log a single
/// high-signal startup line.
///
/// Bootstrap is *best-effort* — a node that fails every seed connection
/// still has a populated routing table from the participating-set seed step.
/// The runtime SHOULD NOT abort startup on bootstrap failure.
///
/// A node that does not participate seeds its table and sends nothing:
/// [`run_join_lookup`] runs the self-lookup once it joins.
pub async fn bootstrap(
    conns: &Connections,
    self_id: PublicKey,
    routing: &Arc<Mutex<RoutingTable>>,
    participating_set: &Arc<dyn ParticipatingSet>,
) -> BootstrapOutcome {
    let self_node_id = NodeId::from_bytes(*self_id.as_bytes());
    let seeds = participating_set.active_nodes();
    let seeds_seen = seeds.len();

    // Step 1: seed the routing table directly. This is the part that
    // works even when every seed is unreachable: the table now knows
    // *who* the network's participating operators are, even if it can't talk to
    // them yet. Per ADR 022 §Bootstrap "no separate bootstrap window
    // during which content discovery is unavailable" — inbound DHT
    // traffic (probes, FindNode queries from other nodes) immediately
    // routes through this seed set.
    let seeds_inserted = with_lock(routing, "dht routing table", |table| {
        let mut inserted = 0usize;
        for &peer in &seeds {
            if peer == self_node_id {
                // Self-id is rejected by `RoutingTable::insert` anyway,
                // but skip it here so the seeds_inserted count is honest.
                continue;
            }
            if table.insert_active(peer, participating_set.as_ref(), Instant::now()) {
                inserted += 1;
            }
        }
        inserted
    });

    // Step 2 only while this node participates: no receiver adds a node
    // outside the set to its routing table.
    let self_lookup_ran = participating_set.is_active(&self_node_id);
    let lookup = if self_lookup_ran {
        self_lookup(conns, self_node_id, routing, participating_set).await
    } else {
        SelfLookupOutcome::default()
    };

    BootstrapOutcome {
        seeds_seen,
        seeds_inserted,
        self_lookup_ran,
        find_node_ok: lookup.find_node_ok,
        find_node_err: lookup.find_node_err,
        closer_peers_inserted: lookup.closer_peers_inserted,
        invalid_entries: lookup.invalid_entries,
    }
}

/// Step 2: a parallel `FindNode(self)` against a fan-out of the
/// participating set. Inserts every participating peer the responders name.
///
/// An entry that is not a valid Ed25519 public key is skipped before the
/// fan-out is picked and counted in
/// [`SelfLookupOutcome::invalid_entries`]. It logs no line of its own: the
/// caller reports the count, so a retried self-lookup does not repeat it.
//
// Linear "shuffle → fanout → join" sequence; splitting would scatter the
// step-2 ADR-022 mapping across helpers.
#[allow(clippy::cognitive_complexity)]
pub async fn self_lookup(
    conns: &Connections,
    self_node_id: NodeId,
    routing: &Arc<Mutex<RoutingTable>>,
    participating_set: &Arc<dyn ParticipatingSet>,
) -> SelfLookupOutcome {
    let mut outcome = SelfLookupOutcome::default();
    // The `ParticipatingSet::active_nodes` contract says:
    // "Order is unspecified; the caller MUST randomize before any
    // selection step that an attacker could influence (e.g. bootstrap
    // target picking)." The chain-backed `ParticipatingSet` may return
    // entries in on-chain insertion order, which an attacker who
    // submits transactions can influence — so we shuffle here to keep
    // the picks unpredictable from outside the node.
    let mut seeds_shuffled: Vec<(NodeId, PublicKey)> = Vec::new();
    for peer in participating_set.active_nodes() {
        if peer == self_node_id {
            continue;
        }
        match PublicKey::from_bytes(peer.as_bytes()) {
            Ok(pk) => seeds_shuffled.push((peer, pk)),
            Err(e) => {
                // Config rot in the participating set: skip the entry.
                outcome.invalid_entries += 1;
                tracing::debug!(
                    peer = %peer,
                    error = %e,
                    "dht bootstrap: participating_set entry is not a valid Ed25519 public key"
                );
            }
        }
    }
    seeds_shuffled.shuffle(&mut rand::rng());
    let fanout: Vec<(NodeId, PublicKey)> =
        seeds_shuffled.into_iter().take(BOOTSTRAP_FANOUT).collect();
    let mut handles = Vec::with_capacity(fanout.len());
    for (target_id, target_pk) in fanout {
        let conns = conns.clone();
        handles.push(tokio::spawn(async move {
            let addr = EndpointAddr::new(target_pk);
            let result = client::find_node(&conns, addr, self_node_id, self_node_id).await;
            (target_id, result)
        }));
    }

    for handle in handles {
        match handle.await {
            Ok((_, Ok(resp))) => {
                outcome.find_node_ok += 1;
                // Insert every participating peer the responder named — these are
                // the seed's K-closest to self.node_id, exactly what
                // we want in our k-buckets. Response-learned ids inserted
                // as probe candidates by design (not authenticated peers);
                // the `AuthenticatedNodeId` boundary covers the handler's
                // recency refresh, not this discovery path. A lapsed id is
                // refused: the responder names whatever it likes.
                let now = Instant::now();
                outcome.closer_peers_inserted += with_lock(routing, "dht routing table", |table| {
                    let mut inserted = 0usize;
                    for peer in resp.closer_nodes.into_inner() {
                        if peer == self_node_id {
                            continue;
                        }
                        if table.insert_active(peer, participating_set.as_ref(), now) {
                            inserted += 1;
                        }
                    }
                    inserted
                });
            }
            Ok((peer, Err(e))) => {
                outcome.find_node_err += 1;
                tracing::debug!(
                    peer = %peer,
                    error = %e,
                    "dht bootstrap: FindNode failed against seed"
                );
            }
            Err(e) => {
                outcome.find_node_err += 1;
                tracing::warn!(error = %e, "dht bootstrap: spawned task panicked");
            }
        }
    }

    outcome
}

/// Long-running task: every `interval` it reads this node's own
/// participation. While the node participates and no self-lookup has
/// reached a peer, it runs [`self_lookup`]. Exits on `stop`.
///
/// `bootstrap` is the startup outcome. A node whose bootstrap self-lookup
/// reached a peer does not run it again. A node whose bootstrap self-lookup
/// reached no peer, or that joins after bootstrap read the set, runs it on
/// the next tick.
///
/// A self-lookup that reaches no peer runs again on the next tick. The first
/// such failure is a warning and later ones are debug lines, so an
/// unreachable seed set does not flood the log. A node that leaves the set
/// and joins again runs the self-lookup again. Each change of participation
/// is logged, because it starts or stops the node's `BatchStore` and
/// bucket-refresh traffic.
//
// Flat per-tick state machine: leave, join, then lookup.
#[allow(clippy::cognitive_complexity)]
pub async fn run_join_lookup(
    conns: Connections,
    self_id: PublicKey,
    routing: Arc<Mutex<RoutingTable>>,
    participating_set: Arc<dyn ParticipatingSet>,
    interval: Duration,
    bootstrap: BootstrapOutcome,
    stop: CancellationToken,
) {
    let self_node_id = NodeId::from_bytes(*self_id.as_bytes());
    // Bootstrap runs the self-lookup exactly when the node participates.
    let mut was_active = bootstrap.self_lookup_ran;
    let mut lookup_done = bootstrap.self_lookup_ran && bootstrap.find_node_ok > 0;
    // Whether a failed self-lookup has already logged its warning.
    let mut warned = false;
    let mut ticker = tokio::time::interval(interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    ticker.tick().await; // burn first tick — bootstrap read the state at t=0

    loop {
        tokio::select! {
            biased;
            () = stop.cancelled() => {
                tracing::debug!("dht join lookup: shutdown signal received");
                return;
            }
            _ = ticker.tick() => {
                let active_now = participating_set.is_active(&self_node_id);
                if was_active && !active_now {
                    tracing::warn!(
                        "dht: this node left the participating set; it sends no BatchStore, \
                         self-lookup or bucket refresh until it participates again"
                    );
                    lookup_done = false;
                    warned = false;
                } else if !was_active && active_now {
                    tracing::info!(
                        "dht: this node joined the participating set; BatchStore and \
                         bucket refresh start at their next scheduled run"
                    );
                }
                was_active = active_now;
                if active_now && !lookup_done {
                    let outcome =
                        self_lookup(&conns, self_node_id, &routing, &participating_set).await;
                    lookup_done = outcome.find_node_ok > 0;
                    if lookup_done {
                        warned = false;
                        tracing::info!(
                            find_node_ok = outcome.find_node_ok,
                            find_node_err = outcome.find_node_err,
                            closer_added = outcome.closer_peers_inserted,
                            "dht: self-lookup ran"
                        );
                    } else if outcome.find_node_err == 0 && outcome.invalid_entries == 0 {
                        tracing::debug!(
                            "dht: self-lookup found no other participant to ask; it runs \
                             again on the next tick"
                        );
                    } else if warned {
                        tracing::debug!(
                            find_node_err = outcome.find_node_err,
                            invalid_entries = outcome.invalid_entries,
                            "dht: self-lookup reached no peer again; it runs again on the \
                             next tick"
                        );
                    } else {
                        warned = true;
                        tracing::warn!(
                            find_node_err = outcome.find_node_err,
                            invalid_entries = outcome.invalid_entries,
                            "dht: self-lookup reached no peer; it runs again on each tick \
                             until one answers"
                        );
                    }
                }
            }
        }
    }
}
