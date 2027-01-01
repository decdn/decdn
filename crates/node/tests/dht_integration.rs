//! End-to-end integration coverage for the iterative `FindValue`
//! lookup path and its lookup-integrity filters (ADR 022 § `FIND_VALUE` Flow
//! (Cache Miss → DHT Lookup), § Routing Table). Issue #711.
//!
//! `dht_lookup.rs` already pins the single-hop lookup invariants
//! (happy path, the participating-set and negative-cache response filters,
//! and empty-table convergence; the XOR-closer filter is unit-tested
//! in `dht::lookup::tests`). This file covers the behaviours that only
//! manifest once the routing table and negative cache interact with a
//! live, possibly multi-round, lookup:
//!
//! 1. **Bucket-overflow eviction + node departure + convergence.**
//!    The routing table is *not* classic split-on-overflow Kademlia —
//!    `routing.rs` keeps one fixed bucket per XOR-prefix length and
//!    evicts the least-recently-seen entry on overflow (see its module
//!    docs). This test fills a single bucket past `K_BUCKET_SIZE`,
//!    confirms the LRU entries are evicted, removes a surviving entry
//!    (a departing node), and then drives a real `find_providers` to
//!    confirm the lookup still converges through the remaining peer.
//!
//! 2. **Unreachable peer mid-lookup.** A peer that was reachable when
//!    seeded into the routing table but whose handler is dropped
//!    before the lookup runs must not wedge the pass — even when that
//!    dead peer is the *closest* candidate to the target: the lookup
//!    absorbs the transport failure, converges to the reachable
//!    (farther) provider, and never surfaces the dead peer. (The "a
//!    queried peer is not re-queried within the same pass" invariant is
//!    pinned by the `dht::lookup::tests` unit test
//!    `lookup_state_pick_returns_closest_alpha_marks_queried`; there is
//!    no routing-table mutation on failure — the table is left
//!    untouched, matching the implementation.)
//!
//! 3. **Multi-round convergence via `closer_nodes`.** A lookup whose
//!    seed peer holds no record but routes a strictly-closer
//!    `closer_node` toward the actual holder must run a *second* round
//!    against that holder and converge. This exercises the iterative
//!    `observed_closer` loop in `find_providers` end-to-end — the core
//!    of the feature, otherwise only covered by the pure `fold_response`
//!    unit tests.
//!
//! 4. **Negative-cache expiry.** A `(provider, target)` pair in the
//!    negative cache suppresses the provider on the first lookup, and
//!    once the entry expires the *same* cache no longer suppresses it
//!    — a stale entry must not poison future lookups. The cache is
//!    anchored on `std::time::Instant`, so `tokio::time` pause/advance
//!    cannot drive it, and this scenario is a real multi-threaded
//!    lookup over loopback QUIC in any case. It therefore keeps the
//!    clock out of the assertion: suppression runs under the
//!    production TTL, which no runner can outlive, and expiry is
//!    forced on the one entry under test by re-recording its key with
//!    a `Duration::ZERO` TTL. Wall-clock TTL arithmetic belongs to the
//!    `negative_cache` unit tests; what this scenario owns is that a
//!    live `find_providers` consults the cache on every pass and
//!    recovers once the entry is gone.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]

use std::collections::HashSet;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use decdn_common::config::ResolvedSecurity;
use decdn_node::dht::attestation::test_support;
use decdn_node::dht::routing::K_BUCKET_SIZE;
use decdn_node::dht::{
    AttestedBy, ConfigParticipatingSet, DhtRateLimiter, InsertOutcome, LookupConfig,
    NegativeCandidateCache, ParticipatingSet, RecordStore, RecordStoreConfig, RoutingTable, client,
    rate_limit::DhtRateLimitConfig,
};

/// [`decdn_node::dht::find_providers`] checking attestations against the
/// fixture origin, with no record of its own, keeping only the providers.
#[allow(clippy::too_many_arguments)]
async fn find_providers(
    conns: &decdn_client::Connections,
    routing: &Arc<Mutex<RoutingTable>>,
    participating_set: &Arc<dyn ParticipatingSet>,
    neg: &NegativeCandidateCache,
    requester: NodeId,
    target: ContentHash,
    cfg: LookupConfig,
    metrics: Option<&Metrics>,
) -> Vec<(NodeId, Coverage)> {
    decdn_node::dht::find_providers(
        conns,
        routing,
        participating_set,
        &test_support::verifier(),
        neg,
        &Mutex::new(RecordStore::new(RecordStoreConfig::default())),
        requester,
        target,
        cfg,
        metrics,
    )
    .await
    .providers
}

/// A record's attestation for `hash`, signed by the fixture origin.
fn attested(hash: [u8; 32]) -> AttestedBy {
    AttestedBy {
        attestation: test_support::attest(hash),
        signer: test_support::ORIGIN.address(),
    }
}
use decdn_node::dispatch::ConnectionLimiter;
use decdn_node::handlers::dht::DhtHandler;
use decdn_node::metrics::Metrics;
use decdn_protocol::{ALPN_DHT, ContentHash, Coverage, NodeId};
use iroh::protocol::ProtocolHandler;
use iroh::{Endpoint, EndpointAddr, RelayMode, SecretKey, endpoint::presets};
use std::assert_matches;

// Teardown is routed through the shared bounded helper rather than a bare
// `Endpoint::close().await`, which has no deadline of its own. Called fully
// qualified: `TestServer` carries a `shutdown` method of its own, and a bare
// `shutdown(...)` beside `provider.shutdown()` reads ambiguously.
mod support;

fn fresh_key() -> SecretKey {
    SecretKey::generate()
}

fn permissive_limiter(metrics: &Arc<Metrics>) -> Arc<ConnectionLimiter> {
    let cfg = ResolvedSecurity {
        max_concurrent_handlers: u32::MAX,
        ..Default::default()
    };
    Arc::new(ConnectionLimiter::new(&cfg, Arc::clone(metrics)))
}

fn permissive_dht_rate_limiter(metrics: &Arc<Metrics>) -> Arc<DhtRateLimiter> {
    let cfg = DhtRateLimitConfig {
        per_peer_rate_per_sec: 1e6,
        per_peer_burst: u32::MAX,
        max_tracked_per_peer: 4096,
    };
    Arc::new(DhtRateLimiter::new(&cfg, Arc::clone(metrics)))
}

async fn local_endpoint(
    secret_key: SecretKey,
    alpns: Vec<Vec<u8>>,
) -> anyhow::Result<(Endpoint, SocketAddr)> {
    let bind = SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0);
    let ep = Endpoint::builder(presets::Minimal)
        .secret_key(secret_key)
        .alpns(alpns)
        .relay_mode(RelayMode::Disabled)
        .bind_addr(bind)
        .map_err(|e| anyhow::anyhow!("bind_addr: {e}"))?
        .bind()
        .await
        .map_err(|e| anyhow::anyhow!("bind: {e}"))?;
    let addr = ep
        .bound_sockets()
        .into_iter()
        .find(SocketAddr::is_ipv4)
        .ok_or_else(|| anyhow::anyhow!("no IPv4 bound socket"))?;
    let addr = match addr {
        SocketAddr::V4(v4) if v4.ip().is_unspecified() => {
            SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, v4.port()))
        }
        other => other,
    };
    Ok((ep, addr))
}

/// Server handle: holds the endpoint, accept task, and shared routing
/// / record handles so tests can seed them before issuing lookups.
#[allow(dead_code)]
struct TestServer {
    endpoint: Endpoint,
    addr: SocketAddr,
    id: iroh::PublicKey,
    routing: Arc<Mutex<RoutingTable>>,
    records: Arc<Mutex<RecordStore>>,
    accept_task: tokio::task::JoinHandle<()>,
}

impl TestServer {
    /// The two halves teardown needs: the accept loop's handle and the
    /// endpoint it accepts on. A test that tears several servers down
    /// together hands these to one [`support::shutdown`] call, so the
    /// whole teardown costs one deadline rather than one per endpoint.
    ///
    /// The routing / record handles belong to the test, not to teardown,
    /// and are dropped here.
    fn into_teardown_parts(self) -> (tokio::task::JoinHandle<()>, Endpoint) {
        (self.accept_task, self.endpoint)
    }

    /// Reap the accept loop and close the endpoint under
    /// [`support::shutdown`]'s deadline, so the peer is genuinely unreachable
    /// by the time this returns.
    ///
    /// The "handler dropped mid-lookup" simulation in
    /// `find_providers_tolerates_unreachable_peer` reads "this peer is down" as
    /// its PRECONDITION. [`support::shutdown`] fails on a close that does not
    /// land, so a peer still answering fails the test rather than letting the
    /// scenario pass having exercised nothing.
    ///
    /// # Errors
    ///
    /// The accept loop panicked, or the endpoint did not close.
    async fn shutdown(self) -> anyhow::Result<()> {
        let (task, endpoint) = self.into_teardown_parts();
        support::shutdown([task], [&endpoint]).await?;
        Ok(())
    }
}

/// Spin up a DHT server with the given participating set + an empty routing
/// table + empty record store. Tests can mutate `routing` and
/// `records` via the returned handle.
async fn spin_up_server(participating: HashSet<[u8; 32]>) -> anyhow::Result<TestServer> {
    let secret = fresh_key();
    let id = secret.public();
    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);
    let rate_limiter = permissive_dht_rate_limiter(&metrics);
    let participating: HashSet<NodeId> =
        participating.into_iter().map(NodeId::from_bytes).collect();
    let participating_set: Arc<dyn ParticipatingSet> =
        Arc::new(ConfigParticipatingSet::new(participating));
    let routing = Arc::new(Mutex::new(RoutingTable::new(NodeId::from_bytes(
        *id.as_bytes(),
    ))));
    let records = Arc::new(Mutex::new(RecordStore::new(RecordStoreConfig::default())));

    let handler = Arc::new(DhtHandler::with_routing(
        id,
        Arc::clone(&routing),
        rate_limiter,
        limiter,
        Arc::clone(&metrics),
        participating_set,
        test_support::verifier(),
        Arc::clone(&records),
    ));
    let (endpoint, addr) = local_endpoint(secret, vec![ALPN_DHT.to_vec()]).await?;
    let endpoint_bg = endpoint.clone();
    let accept_task = tokio::spawn(async move {
        while let Some(incoming) = endpoint_bg.accept().await {
            let Ok(connecting) = incoming.accept() else {
                continue;
            };
            let Ok(conn) = connecting.await else {
                continue;
            };
            let h = Arc::clone(&handler);
            tokio::spawn(async move {
                let _ = h.accept(conn).await;
            });
        }
    });
    Ok(TestServer {
        endpoint,
        addr,
        id,
        routing,
        records,
        accept_task,
    })
}

/// Prime the client's iroh address cache for `server` by issuing one
/// explicit-addr `find_node` against it. After this, the client can
/// dial `EndpointAddr::new(server.id)` without an explicit address
/// (which is what the lookup module does for routing-table candidates
/// and closer-nodes returned over the wire).
async fn prime_iroh_cache(
    client_ep: &Endpoint,
    client_id: &[u8; 32],
    server: &TestServer,
) -> anyhow::Result<()> {
    let target = EndpointAddr::new(server.id).with_ip_addr(server.addr);
    let _ = client::find_node(
        &support::dht_conns(client_ep),
        target,
        NodeId::from_bytes(*server.id.as_bytes()),
        NodeId::from_bytes(*client_id),
    )
    .await?;
    Ok(())
}

/// Round budget for a lookup that must SUCCEED against a reachable
/// loopback peer — the two convergence scenarios, the second of which
/// needs two sequential rounds.
///
/// `dht::client::DHT_CLIENT_TIMEOUT` (8s) already caps a single outbound
/// exchange, so this is a belt over that cap rather than an independent
/// budget. A smaller value asserts loopback LATENCY, which llvm-cov
/// instrumentation on a contended runner is entitled to break; a much
/// larger one is inert, because the per-RPC timeout binds first. Sitting
/// just above the per-RPC cap keeps that timeout the binding constraint,
/// so the round drain never aborts a peer the RPC layer is still willing
/// to wait for. These scenarios assert routing, not speed.
const CONVERGENCE_ROUND_TIMEOUT: Duration = Duration::from_secs(10);

/// The ordering above is the whole point of the constant, so it is pinned here
/// rather than left to the prose. A `DHT_CLIENT_TIMEOUT` raised past this budget
/// would silently restore what the split fixes: the round drain pre-empting a
/// peer the RPC layer is still willing to wait for, with both convergence
/// scenarios back to measuring loopback latency and still green.
const _: () = assert!(CONVERGENCE_ROUND_TIMEOUT.as_secs() > client::DHT_CLIENT_TIMEOUT.as_secs());

/// Round budget for [`find_providers_tolerates_unreachable_peer`], where a
/// dead peer in the batch IS the scenario. It sits above
/// `dht::client::DHT_DIAL_TIMEOUT` (2 s), so the dead peer's dial fails
/// inside the round and the round drains on its own; a round that reaches
/// this budget instead means the dial timeout did not bind. Short, so a
/// regression costs 3 s rather than the 8 s production default; nothing here
/// has to answer within it, so no reachable peer's latency rides on this
/// number.
const UNREACHABLE_ROUND_TIMEOUT: Duration = Duration::from_secs(3);

const _: () = assert!(UNREACHABLE_ROUND_TIMEOUT.as_millis() > client::DHT_DIAL_TIMEOUT.as_millis());

/// Wedge detector for [`find_providers_tolerates_unreachable_peer`], not
/// a latency budget.
///
/// `find_providers` bounds itself at `MAX_LOOKUP_ROUNDS` ×
/// `round_timeout` — 4 × 3s = 12s there — so a guard set to that figure
/// fails a lookup that is merely slow. This sits well clear of it, which
/// leaves it able to catch only a lookup that never returns, and still
/// names the failure at the assertion rather than 150s later at the
/// `.config/nextest.toml` backstop.
const UNREACHABLE_HANG_GUARD: Duration = Duration::from_secs(30);

/// The value of the unlabeled counter `name` in `metrics`' Prometheus text, or
/// 0 when it is absent.
fn counter(metrics: &Metrics, name: &str) -> u64 {
    let text = metrics.encode().expect("encode metrics");
    let prefix = format!("{name} ");
    text.lines()
        .find_map(|l| l.strip_prefix(&prefix))
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(0)
}

fn lookup_cfg_with_round_timeout(round_timeout: Duration) -> LookupConfig {
    LookupConfig {
        round_timeout,
        ..LookupConfig::default()
    }
}

/// The file default: the convergence budget. A scenario that wants a
/// round to time out names [`UNREACHABLE_ROUND_TIMEOUT`] explicitly.
fn lookup_cfg_for_test() -> LookupConfig {
    lookup_cfg_with_round_timeout(CONVERGENCE_ROUND_TIMEOUT)
}

fn insert_record(records: &Mutex<RecordStore>, hash: [u8; 32], holder: [u8; 32]) {
    let mut guard = records.lock().expect("record store mutex poisoned");
    // `receive_us` anchored to now so the record's `now + TTL` expiry
    // is comfortably in the future when the handler queries.
    let receive_us = u64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_micros()),
    )
    .unwrap_or(u64::MAX);
    let outcome = guard.insert_at(
        NodeId::from_bytes(holder),
        ContentHash::from_bytes(hash),
        Coverage::full(1),
        attested(hash),
        receive_us,
        |_, _| true,
    );
    assert_matches!(
        outcome,
        InsertOutcome::Inserted | InsertOutcome::Refreshed,
        "test record insert must succeed: {outcome:?}"
    );
}

/// Build `count` distinct `NodeId`s that all hash into the *same*
/// k-bucket of a table anchored at the all-zero `self_id`.
///
/// The bucket index is the position of the most-significant set bit of
/// the XOR distance (`routing::bucket_index`). With `self_id == [0; 32]`
/// the distance is the id itself, so fixing the first (high-order) byte
/// to a single non-zero value pins the MSB position — every id then
/// lands in one bucket regardless of its lower bytes. We vary the last
/// byte to keep the ids distinct.
fn ids_in_one_bucket(count: usize) -> Vec<[u8; 32]> {
    (0..count)
        .map(|i| {
            let mut id = [0u8; 32];
            id[0] = 0x40; // first non-zero byte ⇒ fixed bucket index.
            id[31] = u8::try_from(i + 1).expect("bucket fill count fits in a u8");
            id
        })
        .collect()
}

/// Scenario 1 (routing mechanics): overflowing one bucket evicts the
/// least-recently-seen entries down to `K_BUCKET_SIZE`, and a
/// surviving entry can then be removed when its node departs.
///
/// `routing.rs` is LRU-on-overflow, not split-on-overflow Kademlia, so
/// "k-bucket split" from issue #711 maps onto this eviction behaviour.
#[test]
fn bucket_overflow_evicts_lru_and_departed_node_is_removed() {
    let self_id = [0u8; 32];
    let mut table = RoutingTable::new(NodeId::from_bytes(self_id));

    let overflow = K_BUCKET_SIZE + 2;
    let ids: Vec<NodeId> = ids_in_one_bucket(overflow)
        .into_iter()
        .map(NodeId::from_bytes)
        .collect();
    for id in &ids {
        table.insert(*id);
    }

    // Overflow is capped at K, and the two least-recently-inserted
    // entries were evicted.
    assert_eq!(
        table.len(),
        K_BUCKET_SIZE,
        "bucket must cap at K_BUCKET_SIZE on overflow"
    );
    assert!(!table.contains(&ids[0]), "oldest entry must be evicted");
    assert!(
        !table.contains(&ids[1]),
        "second-oldest entry must be evicted"
    );
    assert!(
        table.contains(&ids[overflow - 1]),
        "most-recently-inserted entry must survive"
    );

    // A surviving node departs the network: remove it from the table.
    let departed = ids[overflow - 1];
    assert!(table.remove(&departed), "remove must report a hit");
    assert!(
        !table.contains(&departed),
        "departed node must be gone from the table"
    );
    assert_eq!(table.len(), K_BUCKET_SIZE - 1);
    // Removing an already-absent node is a no-op miss.
    assert!(!table.remove(&departed));
}

/// Scenario 1 (convergence): after a peer departs (is removed from the
/// routing table), a `find_providers` lookup still converges to the
/// reachable provider through the surviving entry.
#[tokio::test(flavor = "multi_thread")]
async fn find_providers_converges_after_peer_departs() -> anyhow::Result<()> {
    let target: [u8; 32] = [0xA1; 32];

    let client_sk = fresh_key();
    let client_id = client_sk.public();
    let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;

    let provider = spin_up_server(HashSet::new()).await?;
    insert_record(&provider.records, target, *provider.id.as_bytes());
    prime_iroh_cache(&client_ep, client_id.as_bytes(), &provider).await?;

    // A second peer departs the network before the lookup. It is
    // participating and was in the routing table, but is then removed.
    let departed_id = NodeId::from_bytes(*fresh_key().public().as_bytes());

    let routing = Arc::new(Mutex::new(RoutingTable::new(NodeId::from_bytes(
        *client_id.as_bytes(),
    ))));
    {
        let mut t = routing.lock().unwrap();
        t.insert(NodeId::from_bytes(*provider.id.as_bytes()));
        t.insert(departed_id);
        assert!(t.contains(&departed_id));
        assert!(t.remove(&departed_id), "departing peer removed");
        assert!(!t.contains(&departed_id));
        assert!(
            t.contains(&NodeId::from_bytes(*provider.id.as_bytes())),
            "provider survives"
        );
    }

    let mut client_participating = HashSet::new();
    client_participating.insert(NodeId::from_bytes(*provider.id.as_bytes()));
    client_participating.insert(departed_id);
    let participating_set: Arc<dyn ParticipatingSet> =
        Arc::new(ConfigParticipatingSet::new(client_participating));
    let neg = NegativeCandidateCache::new();

    let providers = find_providers(
        &support::dht_conns(&client_ep),
        &routing,
        &participating_set,
        &neg,
        NodeId::from_bytes(*client_id.as_bytes()),
        ContentHash::from_bytes(target),
        lookup_cfg_for_test(),
        None,
    )
    .await;

    assert_eq!(
        providers,
        vec![(
            NodeId::from_bytes(*provider.id.as_bytes()),
            Coverage::full(1)
        )],
        "lookup must converge to the surviving provider after a departure"
    );

    let (provider_task, provider_ep) = provider.into_teardown_parts();
    support::shutdown([provider_task], [&client_ep, &provider_ep]).await?;
    Ok(())
}

/// Scenario 2: a peer that becomes unreachable mid-lookup (its handler
/// dropped and endpoint closed) does not wedge the pass — even when it
/// is the *closest* candidate to the target. The lookup absorbs the
/// transport failure, converges to the reachable (farther) provider,
/// and never surfaces the dead peer.
///
/// Making the dead peer the closest candidate is what gives the test
/// teeth: an implementation that gave up the moment its nearest peer
/// failed to answer would return empty here, where a correct one still
/// folds in the live provider's record. The `find_providers` call is
/// bounded by a wall-clock guard so a regression that *hangs* on an
/// unresponsive peer surfaces as a clear failure rather than a stuck
/// test.
///
/// The dead peer costs the lookup its dial budget, not the round (#2532):
/// the dial times out at `DHT_DIAL_TIMEOUT`, the round drains before
/// `UNREACHABLE_ROUND_TIMEOUT`, the dial-timeout counter moves and the
/// round-timeout counter does not, and the routing table marks the peer. A
/// second lookup against the same table then skips the dead peer outright:
/// no further dial timeout, and the provider comes back well inside one dial
/// budget.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::too_many_lines)]
async fn find_providers_tolerates_unreachable_peer() -> anyhow::Result<()> {
    let client_sk = fresh_key();
    let client_id = client_sk.public();
    let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;

    // A peer that is reachable just long enough to be primed into the
    // client's address cache, then has its handler dropped — it becomes
    // unreachable before the lookup runs. The lookup target is the dead
    // peer's own id, so the dead peer is the closest possible candidate
    // (XOR distance 0) and is dialed first.
    let dead = spin_up_server(HashSet::new()).await?;
    let target: [u8; 32] = *dead.id.as_bytes();
    let dead_id = NodeId::from_bytes(target);
    prime_iroh_cache(&client_ep, client_id.as_bytes(), &dead).await?;

    // Reachable provider holding the record for `target`. It is farther
    // from `target` than the dead peer, so a lookup that bailed on the
    // closest peer's failure would never reach it.
    let provider = spin_up_server(HashSet::new()).await?;
    insert_record(&provider.records, target, *provider.id.as_bytes());
    prime_iroh_cache(&client_ep, client_id.as_bytes(), &provider).await?;

    dead.shutdown().await?;

    let routing = Arc::new(Mutex::new(RoutingTable::new(NodeId::from_bytes(
        *client_id.as_bytes(),
    ))));
    {
        let mut t = routing.lock().unwrap();
        t.insert(NodeId::from_bytes(*provider.id.as_bytes()));
        t.insert(dead_id);
    }

    let mut client_participating = HashSet::new();
    client_participating.insert(NodeId::from_bytes(*provider.id.as_bytes()));
    client_participating.insert(dead_id);
    let participating_set: Arc<dyn ParticipatingSet> =
        Arc::new(ConfigParticipatingSet::new(client_participating));
    let neg = NegativeCandidateCache::new();

    // Guard against a hang regression. The routing table holds two peers and
    // `alpha` is 3, so round one queries both: the provider answers at once and
    // the dead peer never does, so its dial fails at `DHT_DIAL_TIMEOUT` and the
    // round drains before `UNREACHABLE_ROUND_TIMEOUT`. The next pass then has
    // no unqueried candidates and breaks BEFORE arming a second round, so one
    // dial budget is the real cost here — see `UNREACHABLE_HANG_GUARD` for why
    // the guard is nonetheless sized against the lookup's `MAX_LOOKUP_ROUNDS`
    // ceiling rather than against this scenario's own path.
    let metrics = Metrics::new();
    let started = std::time::Instant::now();
    let providers = tokio::time::timeout(
        UNREACHABLE_HANG_GUARD,
        find_providers(
            &support::dht_conns(&client_ep),
            &routing,
            &participating_set,
            &neg,
            NodeId::from_bytes(*client_id.as_bytes()),
            ContentHash::from_bytes(target),
            lookup_cfg_with_round_timeout(UNREACHABLE_ROUND_TIMEOUT),
            Some(&metrics),
        ),
    )
    .await
    .expect("lookup must not hang when a queried peer is unreachable");
    let first_elapsed = started.elapsed();

    assert_eq!(
        providers,
        vec![(
            NodeId::from_bytes(*provider.id.as_bytes()),
            Coverage::full(1)
        )],
        "lookup must converge to the reachable provider despite the closest peer being dead"
    );
    assert!(
        !providers.iter().any(|(node, _)| *node == dead_id),
        "the unreachable peer must never appear as a provider"
    );
    assert!(
        first_elapsed < UNREACHABLE_ROUND_TIMEOUT,
        "the dead peer's dial must fail inside the round, not run it to its timeout: {first_elapsed:?}"
    );
    assert_eq!(
        counter(&metrics, "decdn_dht_lookup_dial_timeouts_total"),
        1,
        "the dead peer's dial is one dial timeout"
    );
    assert_eq!(
        counter(&metrics, "decdn_dht_lookup_round_timeouts_total"),
        0,
        "the round drains on the dial timeout; it does not reach its own"
    );
    assert!(
        routing
            .lock()
            .expect("routing table mutex")
            .is_cooling(&dead_id, std::time::Instant::now()),
        "the routing table marks the peer whose dial timed out"
    );

    // The second lookup skips the dead peer: no dial, no second dial timeout,
    // and the provider answers at loopback speed.
    let started = std::time::Instant::now();
    let providers = tokio::time::timeout(
        UNREACHABLE_HANG_GUARD,
        find_providers(
            &support::dht_conns(&client_ep),
            &routing,
            &participating_set,
            &neg,
            NodeId::from_bytes(*client_id.as_bytes()),
            ContentHash::from_bytes(target),
            lookup_cfg_with_round_timeout(UNREACHABLE_ROUND_TIMEOUT),
            Some(&metrics),
        ),
    )
    .await
    .expect("lookup must not hang when a cooling peer is skipped");
    let second_elapsed = started.elapsed();
    assert_eq!(
        providers,
        vec![(
            NodeId::from_bytes(*provider.id.as_bytes()),
            Coverage::full(1)
        )],
        "the second lookup still reaches the live provider"
    );
    assert!(
        second_elapsed < client::DHT_DIAL_TIMEOUT,
        "a lookup that skips the dead peer must not spend a dial budget on it: {second_elapsed:?}"
    );
    assert_eq!(
        counter(&metrics, "decdn_dht_lookup_dial_timeouts_total"),
        1,
        "the skipped peer is not dialed again"
    );

    let (provider_task, provider_ep) = provider.into_teardown_parts();
    support::shutdown([provider_task], [&client_ep, &provider_ep]).await?;
    Ok(())
}

/// Scenario 3: a genuine two-round lookup. The client's only routing
/// entry is a `seed` peer that holds no record but knows a
/// strictly-closer `holder`. Round 1 against `seed` yields no provider
/// but a `closer_node`; the iterative loop must then run a *second*
/// round against `holder` and converge to it. Exercises the
/// `observed_closer` loop in `find_providers` end-to-end.
#[tokio::test(flavor = "multi_thread")]
async fn find_providers_converges_via_closer_nodes_second_round() -> anyhow::Result<()> {
    let client_sk = fresh_key();
    let client_id = client_sk.public();
    let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;

    // The holder owns the record. Targeting the holder's own id makes it
    // the closest possible node to `target`, so `seed`'s referral
    // survives the XOR-closer filter (Filter 1).
    let holder = spin_up_server(HashSet::new()).await?;
    let holder_bytes = *holder.id.as_bytes();
    let holder_id = NodeId::from_bytes(holder_bytes);
    let target: [u8; 32] = holder_bytes;
    insert_record(&holder.records, target, holder_bytes);
    prime_iroh_cache(&client_ep, client_id.as_bytes(), &holder).await?;

    // The seed holds no record but knows the holder — its FindValue
    // response carries `holder` in `closer_nodes`, driving round 2.
    // The holder participates at the seed, so the seed names it.
    let seed = spin_up_server(HashSet::from([holder_bytes])).await?;
    let seed_id = NodeId::from_bytes(*seed.id.as_bytes());
    seed.routing.lock().unwrap().insert(holder_id);
    prime_iroh_cache(&client_ep, client_id.as_bytes(), &seed).await?;

    // The client's routing table contains only the seed — the holder is
    // reachable solely via the seed's referral.
    let routing = Arc::new(Mutex::new(RoutingTable::new(NodeId::from_bytes(
        *client_id.as_bytes(),
    ))));
    routing.lock().unwrap().insert(seed_id);

    let mut client_participating = HashSet::new();
    client_participating.insert(seed_id);
    client_participating.insert(holder_id);
    let participating_set: Arc<dyn ParticipatingSet> =
        Arc::new(ConfigParticipatingSet::new(client_participating));
    let neg = NegativeCandidateCache::new();

    let providers = find_providers(
        &support::dht_conns(&client_ep),
        &routing,
        &participating_set,
        &neg,
        NodeId::from_bytes(*client_id.as_bytes()),
        ContentHash::from_bytes(target),
        lookup_cfg_for_test(),
        None,
    )
    .await;

    assert_eq!(
        providers,
        vec![(holder_id, Coverage::full(1))],
        "lookup must follow the seed's closer_node to the holder and converge"
    );

    let (seed_task, seed_ep) = seed.into_teardown_parts();
    let (holder_task, holder_ep) = holder.into_teardown_parts();
    support::shutdown([seed_task, holder_task], [&client_ep, &seed_ep, &holder_ep]).await?;
    Ok(())
}

/// A dead peer reached through a `closer_nodes` referral is skipped by the
/// next lookup like a dead table peer (#2532). The client's table holds only
/// `seed`, which refers it to a `holder` that is shut down before the lookup
/// runs. The holder is in no bucket of the client's table, so a cooldown that
/// keyed on table membership would forget its dial timeout, and the next
/// lookup that `seed` refers to it would spend another dial budget on it.
///
/// Round 2 against the dead holder fails at `DHT_DIAL_TIMEOUT`, the lookup
/// returns no provider, and the client's table marks the holder without
/// inserting it. A second lookup follows the same referral, skips the holder,
/// and sends no second dial: the dial-timeout counter stays at one and the
/// lookup finishes inside one dial budget.
#[tokio::test(flavor = "multi_thread")]
async fn find_providers_skips_a_dead_referral_on_the_next_lookup() -> anyhow::Result<()> {
    let client_sk = fresh_key();
    let client_id = client_sk.public();
    let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;

    let holder = spin_up_server(HashSet::new()).await?;
    let holder_bytes = *holder.id.as_bytes();
    let holder_id = NodeId::from_bytes(holder_bytes);
    let target: [u8; 32] = holder_bytes;
    prime_iroh_cache(&client_ep, client_id.as_bytes(), &holder).await?;

    // The holder participates at the seed, so the seed names it.
    let seed = spin_up_server(HashSet::from([holder_bytes])).await?;
    let seed_id = NodeId::from_bytes(*seed.id.as_bytes());
    seed.routing.lock().unwrap().insert(holder_id);
    prime_iroh_cache(&client_ep, client_id.as_bytes(), &seed).await?;

    holder.shutdown().await?;

    let routing = Arc::new(Mutex::new(RoutingTable::new(NodeId::from_bytes(
        *client_id.as_bytes(),
    ))));
    routing.lock().unwrap().insert(seed_id);

    let mut client_participating = HashSet::new();
    client_participating.insert(seed_id);
    client_participating.insert(holder_id);
    let participating_set: Arc<dyn ParticipatingSet> =
        Arc::new(ConfigParticipatingSet::new(client_participating));
    let neg = NegativeCandidateCache::new();
    let metrics = Metrics::new();

    let providers = tokio::time::timeout(
        UNREACHABLE_HANG_GUARD,
        find_providers(
            &support::dht_conns(&client_ep),
            &routing,
            &participating_set,
            &neg,
            NodeId::from_bytes(*client_id.as_bytes()),
            ContentHash::from_bytes(target),
            lookup_cfg_with_round_timeout(UNREACHABLE_ROUND_TIMEOUT),
            Some(&metrics),
        ),
    )
    .await
    .expect("lookup must not hang on a dead referral");
    assert!(
        providers.is_empty(),
        "the only holder is dead, so the lookup finds no provider: {providers:?}"
    );
    assert_eq!(
        counter(&metrics, "decdn_dht_lookup_dial_timeouts_total"),
        1,
        "the dead referral costs one dial timeout"
    );
    {
        let table = routing.lock().expect("routing table mutex");
        assert!(
            !table.contains(&holder_id),
            "a referral does not enter the table"
        );
        assert!(
            table.is_cooling(&holder_id, std::time::Instant::now()),
            "the table marks the dead referral all the same"
        );
    }

    let started = std::time::Instant::now();
    let providers = tokio::time::timeout(
        UNREACHABLE_HANG_GUARD,
        find_providers(
            &support::dht_conns(&client_ep),
            &routing,
            &participating_set,
            &neg,
            NodeId::from_bytes(*client_id.as_bytes()),
            ContentHash::from_bytes(target),
            lookup_cfg_with_round_timeout(UNREACHABLE_ROUND_TIMEOUT),
            Some(&metrics),
        ),
    )
    .await
    .expect("lookup must not hang when a referral is skipped");
    let elapsed = started.elapsed();
    assert!(providers.is_empty());
    assert_eq!(
        counter(&metrics, "decdn_dht_lookup_dial_timeouts_total"),
        1,
        "the second lookup skips the dead referral instead of dialing it again"
    );
    assert!(
        elapsed < client::DHT_DIAL_TIMEOUT,
        "a lookup that skips the dead referral spends no dial budget on it: {elapsed:?}"
    );

    let (seed_task, seed_ep) = seed.into_teardown_parts();
    support::shutdown([seed_task], [&client_ep, &seed_ep]).await?;
    Ok(())
}

/// Scenario 4: a negative-cache entry suppresses a provider only while
/// it is live. Once the entry expires, the *same* cache stops
/// suppressing that provider — a stale entry must not poison future
/// lookups.
///
/// Both lookups are real QUIC round trips against a live provider; only
/// the clock leaves the assertion. Suppression runs under the production
/// TTL, so no runner — instrumented, contended, or both — can outlive it
/// and turn the first assertion into a latency race. Expiry is then
/// forced on exactly the key under test: entries hold an ABSOLUTE
/// expiry, so re-recording the key with a `Duration::ZERO` TTL restamps
/// it to now, and `contains_active` reads `expiry <= now` as elapsed and
/// evicts.
#[tokio::test(flavor = "multi_thread")]
async fn find_providers_stops_suppressing_once_the_negative_entry_expires() -> anyhow::Result<()> {
    let target: [u8; 32] = [0xC3; 32];

    let client_sk = fresh_key();
    let client_id = client_sk.public();
    let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;

    let provider = spin_up_server(HashSet::new()).await?;
    insert_record(&provider.records, target, *provider.id.as_bytes());
    prime_iroh_cache(&client_ep, client_id.as_bytes(), &provider).await?;

    let routing = Arc::new(Mutex::new(RoutingTable::new(NodeId::from_bytes(
        *client_id.as_bytes(),
    ))));
    routing
        .lock()
        .unwrap()
        .insert(NodeId::from_bytes(*provider.id.as_bytes()));

    let mut client_participating = HashSet::new();
    client_participating.insert(NodeId::from_bytes(*provider.id.as_bytes()));
    let participating_set: Arc<dyn ParticipatingSet> =
        Arc::new(ConfigParticipatingSet::new(client_participating));

    // The production defaults: ADR 001 §Candidate cache's 1024 entries and
    // 5-minute TTL. Nothing this test does comes near that window, so the
    // suppression assertion below does not ride on how long a lookup takes.
    let neg = NegativeCandidateCache::new();
    let provider_node = NodeId::from_bytes(*provider.id.as_bytes());
    let target_hash = ContentHash::from_bytes(target);
    neg.record_failure(provider_node, target_hash);

    // First lookup: the pre-recorded failure suppresses the provider.
    let suppressed = find_providers(
        &support::dht_conns(&client_ep),
        &routing,
        &participating_set,
        &neg,
        NodeId::from_bytes(*client_id.as_bytes()),
        target_hash,
        lookup_cfg_for_test(),
        None,
    )
    .await;
    assert!(
        suppressed.is_empty(),
        "provider must be suppressed while the negative entry is live: {suppressed:?}"
    );

    // Expire the entry. `shift_insert` on an existing key updates that
    // key's value in place, so this restamps the pair's absolute expiry to
    // now rather than adding a second entry, and `contains_active` treats
    // `expiry <= now` as elapsed and sweeps it on the next read.
    neg.record_failure_with_ttl(provider_node, target_hash, Duration::ZERO);
    assert_eq!(
        neg.len(),
        1,
        "the expiring re-record must land on the SAME key — a second entry \
         would leave the original live and prove nothing"
    );

    // Second lookup with the SAME cache: the entry has expired, so the
    // provider is no longer suppressed.
    let recovered = find_providers(
        &support::dht_conns(&client_ep),
        &routing,
        &participating_set,
        &neg,
        NodeId::from_bytes(*client_id.as_bytes()),
        target_hash,
        lookup_cfg_for_test(),
        None,
    )
    .await;
    assert_eq!(
        recovered,
        vec![(provider_node, Coverage::full(1))],
        "expired negative entry must not poison the follow-up lookup"
    );
    assert!(
        neg.is_empty(),
        "the lookup must sweep the expired entry it steps over, not accumulate it"
    );

    let (provider_task, provider_ep) = provider.into_teardown_parts();
    support::shutdown([provider_task], [&client_ep, &provider_ep]).await?;
    Ok(())
}
