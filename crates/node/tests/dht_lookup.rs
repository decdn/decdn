//! Iterative `FindValue` lookup loopback, lookup-integrity filters included
//! (ADR 022 § `FIND_VALUE` Flow (Cache Miss → DHT Lookup)).
//!
//! Spins up one or more DHT-server endpoints with seeded routing
//! tables / record stores, then drives [`decdn_node::dht::find_providers`]
//! from a client endpoint. The tests pin the four lookup invariants:
//!
//! 1. Happy path — a provider reachable through the local routing
//!    table appears in the result.
//! 2. Filter 2 (participating set) — a non-participating `NodeId` in the response
//!    is silently dropped.
//! 3. Filter 3 (negative cache) — a pre-recorded `(provider, target)`
//!    pair is silently dropped.
//! 4. Convergence — an empty routing table returns an empty result
//!    without panicking.
//!
//! They also cover the final batch of a lookup that converges with no
//! provider, and the records the requester itself stores.
//!
//! Filter 1 (XOR-closer) is exercised by a dedicated unit test in
//! `dht::lookup::tests`; testing it end-to-end would require a custom
//! handler that emits dishonest `closer_nodes`, which is more
//! complexity than payoff at the loopback layer.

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
use decdn_node::dht::{
    AttestedBy, ConfigParticipatingSet, DhtRateLimiter, InsertOutcome, LookupConfig,
    NegativeCandidateCache, ParticipatingSet, RecordStore, RecordStoreConfig, RoutingTable, client,
    lookup::MAX_LOOKUP_ROUNDS, rate_limit::DhtRateLimitConfig,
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

// Teardown is routed through the shared bounded helper rather than a bare
// `Endpoint::close().await`, which has no deadline of its own.
mod support;
use std::assert_matches;
use support::shutdown;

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

/// Server handle: holds the endpoint, accept task, and shared
/// routing / record handles so tests can seed them before issuing
/// lookups.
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
    /// together hands these to one [`shutdown`] call, so the whole
    /// teardown costs one deadline rather than one per endpoint.
    ///
    /// The routing / record handles belong to the test, not to teardown,
    /// and are dropped here.
    fn into_teardown_parts(self) -> (tokio::task::JoinHandle<()>, Endpoint) {
        (self.accept_task, self.endpoint)
    }
}

/// Spin up a DHT server with the given participating set + an empty routing
/// table + empty record store. Tests can mutate `routing` and
/// `records` via the returned handle.
async fn spin_up_server(participating: HashSet<[u8; 32]>) -> anyhow::Result<TestServer> {
    spin_up_server_with_key(fresh_key(), participating).await
}

/// [`spin_up_server`] under the identity `secret`, so a test can stake a
/// server's id at other servers before it starts.
async fn spin_up_server_with_key(
    secret: iroh::SecretKey,
    participating: HashSet<[u8; 32]>,
) -> anyhow::Result<TestServer> {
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
/// (which is what the lookup module does for closer-nodes returned
/// over the wire).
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

fn lookup_cfg_for_test() -> LookupConfig {
    // Short round timeout so a wedged test fails fast instead of
    // hanging out for the 8s production default. The final batch is on, as
    // for a cache miss.
    LookupConfig {
        round_timeout: Duration::from_secs(3),
        final_batch: true,
        ..LookupConfig::default()
    }
}

fn insert_record(records: &Mutex<RecordStore>, hash: [u8; 32], holder: [u8; 32]) {
    insert_record_aged(records, hash, holder, attested(hash), Duration::ZERO);
}

/// Insert a record that `holder` published `age` ago under `attested`.
fn insert_record_aged(
    records: &Mutex<RecordStore>,
    hash: [u8; 32],
    holder: [u8; 32],
    attested: AttestedBy,
    age: Duration,
) {
    let mut guard = records.lock().expect("record store mutex poisoned");
    // `receive_us` anchored to now so the record's `now + TTL`
    // expiry is comfortably in the future when the handler queries.
    let receive_us = u64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_micros()),
    )
    .unwrap_or(u64::MAX)
    .saturating_sub(u64::try_from(age.as_micros()).unwrap());
    let outcome = guard.insert_at(
        NodeId::from_bytes(holder),
        ContentHash::from_bytes(hash),
        Coverage::full(1),
        attested,
        receive_us,
        |_, _| true,
    );
    assert_matches!(
        outcome,
        InsertOutcome::Inserted | InsertOutcome::Refreshed,
        "test record insert must succeed: {outcome:?}"
    );
}

/// Happy path: a provider reachable in one hop from the client's
/// local routing table is returned.
#[tokio::test(flavor = "multi_thread")]
async fn find_providers_returns_directly_reachable_provider() -> anyhow::Result<()> {
    let target: [u8; 32] = [0xAA; 32];

    let client_sk = fresh_key();
    let client_id = client_sk.public();
    let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;

    // Server participating set doesn't affect FindValue admission — it
    // gates STORE only. Spin up a fresh server and inject the
    // record directly.
    let provider = spin_up_server(HashSet::new()).await?;
    insert_record(&provider.records, target, *provider.id.as_bytes());

    prime_iroh_cache(&client_ep, client_id.as_bytes(), &provider).await?;

    // Client's local routing table has the provider as its only peer.
    let routing = Arc::new(Mutex::new(RoutingTable::new(NodeId::from_bytes(
        *client_id.as_bytes(),
    ))));
    routing
        .lock()
        .unwrap()
        .insert(NodeId::from_bytes(*provider.id.as_bytes()));

    // Client's view of the participating set: trust the provider.
    let mut client_participating = HashSet::new();
    client_participating.insert(NodeId::from_bytes(*provider.id.as_bytes()));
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
        )]
    );

    let (provider_task, provider_ep) = provider.into_teardown_parts();
    shutdown([provider_task], [&client_ep, &provider_ep]).await?;
    Ok(())
}

/// Filter 3: a `(provider, target)` pair pre-loaded into the
/// negative cache is dropped, so the same setup as the happy path
/// returns empty.
#[tokio::test(flavor = "multi_thread")]
async fn find_providers_drops_providers_in_negative_cache() -> anyhow::Result<()> {
    let target: [u8; 32] = [0xBB; 32];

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
    let neg = NegativeCandidateCache::new();
    // Pre-record a failure for (provider, target).
    neg.record_failure(
        NodeId::from_bytes(*provider.id.as_bytes()),
        ContentHash::from_bytes(target),
    );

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

    assert!(
        providers.is_empty(),
        "provider in negative cache must be dropped: got {providers:?}"
    );

    let (provider_task, provider_ep) = provider.into_teardown_parts();
    shutdown([provider_task], [&client_ep, &provider_ep]).await?;
    Ok(())
}

/// Filter 2: a provider whose `NodeId` is NOT in the participating set is
/// dropped from the wire response, even though the responder server
/// has a record advertising it.
#[tokio::test(flavor = "multi_thread")]
async fn find_providers_drops_non_participating_provider() -> anyhow::Result<()> {
    let target: [u8; 32] = [0xCC; 32];

    let client_sk = fresh_key();
    let client_id = client_sk.public();
    let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;

    // Provider responds with a record, but the client's view of the
    // participating set DOES NOT include it. The server's own participating set
    // (used for STORE admission, not relevant here) is fine.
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

    // Client's participating set is empty — every peer is filtered out.
    let participating_set: Arc<dyn ParticipatingSet> = Arc::new(ConfigParticipatingSet::empty());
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

    assert!(
        providers.is_empty(),
        "non-participating provider must be dropped: got {providers:?}"
    );

    let (provider_task, provider_ep) = provider.into_teardown_parts();
    shutdown([provider_task], [&client_ep, &provider_ep]).await?;
    Ok(())
}

/// Filter 4 (ADR 022 § Origin Attestation): a receiver that serves a record
/// whose attestation does not verify for the hash cannot make the requester
/// pull from its holder. The responder here stores the record without
/// checking it, as a hostile receiver would; the requester's own check drops
/// it.
#[tokio::test(flavor = "multi_thread")]
async fn find_providers_drops_a_provider_whose_attestation_does_not_verify() -> anyhow::Result<()> {
    let target: [u8; 32] = [0xAA; 32];

    let client_sk = fresh_key();
    let client_id = client_sk.public();
    let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;

    let provider = spin_up_server(HashSet::new()).await?;
    let receive_us = u64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_micros()),
    )
    .unwrap_or(u64::MAX);
    // Signed by the seated fixture origin, but for another hash.
    provider
        .records
        .lock()
        .expect("record store mutex poisoned")
        .insert_at(
            NodeId::from_bytes(*provider.id.as_bytes()),
            ContentHash::from_bytes(target),
            Coverage::full(1),
            attested([0xBB; 32]),
            receive_us,
            |_, _| true,
        );

    prime_iroh_cache(&client_ep, client_id.as_bytes(), &provider).await?;
    let routing = Arc::new(Mutex::new(RoutingTable::new(NodeId::from_bytes(
        *client_id.as_bytes(),
    ))));
    routing
        .lock()
        .unwrap()
        .insert(NodeId::from_bytes(*provider.id.as_bytes()));
    let participating_set: Arc<dyn ParticipatingSet> =
        Arc::new(ConfigParticipatingSet::new(HashSet::from([
            NodeId::from_bytes(*provider.id.as_bytes()),
        ])));

    let providers = find_providers(
        &support::dht_conns(&client_ep),
        &routing,
        &participating_set,
        &NegativeCandidateCache::new(),
        NodeId::from_bytes(*client_id.as_bytes()),
        ContentHash::from_bytes(target),
        lookup_cfg_for_test(),
        None,
    )
    .await;
    assert!(
        providers.is_empty(),
        "a record whose attestation signs another hash must not surface its holder: \
         {providers:?}"
    );

    let (provider_task, provider_ep) = provider.into_teardown_parts();
    shutdown([provider_task], [&client_ep, &provider_ep]).await?;
    Ok(())
}

/// Convergence with an empty routing table — no panic, empty return.
#[tokio::test(flavor = "multi_thread")]
async fn find_providers_with_empty_routing_table_returns_empty() -> anyhow::Result<()> {
    let target: [u8; 32] = [0xDD; 32];
    let client_sk = fresh_key();
    let client_id = client_sk.public();
    let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;

    let routing = Arc::new(Mutex::new(RoutingTable::new(NodeId::from_bytes(
        *client_id.as_bytes(),
    ))));
    let participating_set: Arc<dyn ParticipatingSet> = Arc::new(ConfigParticipatingSet::empty());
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

    assert!(providers.is_empty());

    shutdown([], [&client_ep]).await?;
    Ok(())
}

/// XOR distance between a node id and the target, as a big-endian magnitude — the same
/// ordering the routing table uses. Only comparisons matter here.
fn xor_distance(id: &[u8; 32], target: &[u8; 32]) -> [u8; 32] {
    let mut d = [0u8; 32];
    for i in 0..32 {
        // Indexing is bounded by the array length on both sides.
        if let (Some(slot), Some(a), Some(b)) = (d.get_mut(i), id.get(i), target.get(i)) {
            *slot = a ^ b;
        }
    }
    d
}

/// `find_providers` must TERMINATE at `MAX_LOOKUP_ROUNDS`, even while every round is still
/// finding strictly-closer nodes (#1145 review).
///
/// This is the load-bearing half of the outer-pull-deadline formula, and it had no test at
/// all. `PULL_THROUGH_OUTER_SLACK` is now DERIVED as
/// `OPEN_CEILING + DEFAULT_ROUND_TIMEOUT × MAX_LOOKUP_ROUNDS`, so the slack is only a valid
/// budget if the lookup really honours that ceiling. An arithmetic assertion cannot check
/// that — it would just restate the definition (`A >= A`), which is exactly what the test
/// this replaces did. The only thing that can break is the LOOP, so the loop is what is
/// driven.
///
/// The fixture is a CHAIN: six servers ordered by XOR distance to the target, each one's
/// routing table holding only the next-closer node. A chain reveals exactly one new
/// candidate per round, so walking it end to end needs six rounds — two more than the
/// ceiling allows.
///
/// The record sits on the LAST server, deliberately out of reach. That makes the assertion
/// behavioural rather than a counter check: the lookup must come back EMPTY, because it was
/// cut off before it got there. Remove the ceiling and the walk continues, the record is
/// found, and this test fails on a non-empty result — which is the point. It fails on the
/// revert in both directions: the ceiling counter also stops firing.
#[tokio::test(flavor = "multi_thread")]
async fn find_providers_stops_at_the_round_ceiling_even_while_still_finding_closer_nodes()
-> anyhow::Result<()> {
    let target: [u8; 32] = [0x5C; 32];

    let client_sk = fresh_key();
    let client_id = client_sk.public();
    let (client_ep, _client_addr) = local_endpoint(client_sk, vec![ALPN_DHT.to_vec()]).await?;

    // Six servers, then SORTED by distance to the target — so the chain is strictly
    // converging without having to grind keys for it. Six because the ceiling is four: the
    // walk must want more rounds than it is allowed.
    // Every server holds every chain id as participating, so each one names the next.
    let keys: Vec<iroh::SecretKey> = (0..6).map(|_| fresh_key()).collect();
    let chain: HashSet<[u8; 32]> = keys.iter().map(|k| *k.public().as_bytes()).collect();
    let mut servers = Vec::new();
    for key in keys {
        servers.push(spin_up_server_with_key(key, chain.clone()).await?);
    }
    // Fixed-size from here on: teardown hands `shutdown` a `[_; 6]` of accept
    // tasks and a `[_; 7]` of endpoints, and an array carries those lengths
    // rather than re-checking them at the end of the test.
    let mut servers: [TestServer; 6] = servers
        .try_into()
        .map_err(|_| anyhow::anyhow!("six servers"))?;
    servers.sort_by_key(|s| xor_distance(s.id.as_bytes(), &target));
    // Farthest first: the client starts at the far end and walks inward.
    servers.reverse();

    // Every server is participating and dialable-by-id from the client's view.
    let mut participating = HashSet::new();
    for s in &servers {
        participating.insert(NodeId::from_bytes(*s.id.as_bytes()));
        prime_iroh_cache(&client_ep, client_id.as_bytes(), s).await?;
    }
    let participating_set: Arc<dyn ParticipatingSet> =
        Arc::new(ConfigParticipatingSet::new(participating));

    // The chain: each server knows only the next, strictly-closer one.
    for i in 0..servers.len() - 1 {
        let (Some(here), Some(next)) = (servers.get(i), servers.get(i + 1)) else {
            anyhow::bail!("chain index out of range");
        };
        here.routing
            .lock()
            .expect("routing mutex poisoned")
            .insert(NodeId::from_bytes(*next.id.as_bytes()));
    }

    // The prize, placed beyond the ceiling's reach: only a lookup that walks the WHOLE chain
    // ever sees it.
    let last = servers.last().expect("six servers");
    insert_record(&last.records, target, *last.id.as_bytes());

    // The client knows only the far end of the chain.
    let routing = Arc::new(Mutex::new(RoutingTable::new(NodeId::from_bytes(
        *client_id.as_bytes(),
    ))));
    let first = servers.first().expect("six servers");
    routing
        .lock()
        .expect("routing mutex poisoned")
        .insert(NodeId::from_bytes(*first.id.as_bytes()));

    let neg = NegativeCandidateCache::new();
    let metrics = Arc::new(Metrics::new());
    let providers = tokio::time::timeout(
        Duration::from_mins(1),
        find_providers(
            &support::dht_conns(&client_ep),
            &routing,
            &participating_set,
            &neg,
            NodeId::from_bytes(*client_id.as_bytes()),
            ContentHash::from_bytes(target),
            lookup_cfg_for_test(),
            Some(&metrics),
        ),
    )
    .await
    .map_err(|_| {
        anyhow::anyhow!(
            "the lookup never returned: with no round ceiling, a chain that keeps revealing \
             closer nodes has no bound at all — and it runs inside the caller's outer pull \
             deadline"
        )
    })?;

    // Cut off before the record: the ceiling held.
    assert!(
        providers.is_empty(),
        "the lookup reached a record six hops away, so it ran more than MAX_LOOKUP_ROUNDS \
         ({MAX_LOOKUP_ROUNDS}) rounds — the bound `PULL_THROUGH_OUTER_SLACK` is derived from \
         does not hold, and the outer pull deadline is budgeting for a cost discovery can \
         exceed. Got {providers:?}"
    );

    // …and said so. The counter is the operator's only signal that their round ceiling is
    // too low for their network size; a `debug!` is invisible at the default RUST_LOG=info.
    let encoded = metrics.encode().expect("metrics encode");
    assert!(
        encoded.contains("decdn_dht_lookup_round_ceiling_total 1"),
        "a truncated lookup must be metered, not just logged at debug!; got:\n{encoded}"
    );

    let [(t0, e0), (t1, e1), (t2, e2), (t3, e3), (t4, e4), (t5, e5)] =
        servers.map(TestServer::into_teardown_parts);
    shutdown(
        [t0, t1, t2, t3, t4, t5],
        [&client_ep, &e0, &e1, &e2, &e3, &e4, &e5],
    )
    .await?;
    Ok(())
}

/// Servers that name no closer node, sorted nearest to `target` first, and a
/// client whose routing table holds all of them. A lookup converges after its
/// first round.
struct Flat {
    servers: Vec<TestServer>,
    client: LookupClient,
}

/// A lookup client: its endpoint, routing table and view of the participating
/// set.
struct LookupClient {
    ep: Endpoint,
    id: NodeId,
    routing: Arc<Mutex<RoutingTable>>,
    participating: Arc<dyn ParticipatingSet>,
    neg: NegativeCandidateCache,
    own: Mutex<RecordStore>,
    metrics: Metrics,
}

impl LookupClient {
    /// A client that knows the path of each of `servers`, holds the ids
    /// `known` in its table, and counts `servers` and `others` as
    /// participating.
    async fn new(
        servers: &[TestServer],
        known: &[NodeId],
        others: &[NodeId],
    ) -> anyhow::Result<Self> {
        let sk = fresh_key();
        let id = NodeId::from_bytes(*sk.public().as_bytes());
        let (ep, _) = local_endpoint(sk, vec![]).await?;
        let mut participating: HashSet<NodeId> = others.iter().copied().collect();
        for server in servers {
            prime_iroh_cache(&ep, id.as_bytes(), server).await?;
            participating.insert(server.node());
        }
        let mut table = RoutingTable::new(id);
        for peer in known {
            table.insert(*peer);
        }
        Ok(Self {
            ep,
            id,
            routing: Arc::new(Mutex::new(table)),
            participating: Arc::new(ConfigParticipatingSet::new(participating)),
            neg: NegativeCandidateCache::new(),
            own: Mutex::new(RecordStore::new(RecordStoreConfig::default())),
            metrics: Metrics::new(),
        })
    }

    /// The ids of the providers a lookup for `target` returns, sorted.
    async fn find(&self, target: [u8; 32], cfg: LookupConfig) -> Vec<NodeId> {
        let mut found: Vec<NodeId> = decdn_node::dht::find_providers(
            &support::dht_conns(&self.ep),
            &self.routing,
            &self.participating,
            &test_support::verifier(),
            &self.neg,
            &self.own,
            self.id,
            ContentHash::from_bytes(target),
            cfg,
            Some(&self.metrics),
        )
        .await
        .providers
        .into_iter()
        .map(|(node, _)| node)
        .collect();
        found.sort_unstable();
        found
    }

    /// Whether no lookup so far was cut off by the round ceiling.
    fn never_hit_the_round_ceiling(&self) -> bool {
        let text = self.metrics.encode().unwrap();
        text.contains("decdn_dht_lookup_round_ceiling_total 0")
    }
}

impl TestServer {
    fn node(&self) -> NodeId {
        NodeId::from_bytes(*self.id.as_bytes())
    }
}

/// `n` servers with empty routing tables, sorted nearest to `target` first.
/// Each counts every other as participating.
async fn servers_by_distance(n: usize, target: &[u8; 32]) -> anyhow::Result<Vec<TestServer>> {
    let keys: Vec<SecretKey> = (0..n).map(|_| fresh_key()).collect();
    let ids: HashSet<[u8; 32]> = keys.iter().map(|k| *k.public().as_bytes()).collect();
    let mut servers = Vec::with_capacity(n);
    for key in keys {
        servers.push(spin_up_server_with_key(key, ids.clone()).await?);
    }
    servers.sort_by_key(|s| xor_distance(s.id.as_bytes(), target));
    Ok(servers)
}

async fn tear_down(servers: Vec<TestServer>, client: LookupClient) -> anyhow::Result<()> {
    client.ep.close().await;
    for server in servers {
        let (task, ep) = server.into_teardown_parts();
        shutdown([task], [&ep]).await?;
    }
    Ok(())
}

impl Flat {
    async fn new(n: usize, target: &[u8; 32]) -> anyhow::Result<Self> {
        let servers = servers_by_distance(n, target).await?;
        let known: Vec<NodeId> = servers.iter().map(TestServer::node).collect();
        let client = LookupClient::new(&servers, &known, &[]).await?;
        Ok(Self { servers, client })
    }
}

/// A record goes to more peers than a round asks. When the nearest three hold
/// none, the lookup still reaches a holder's record at the twelfth-nearest
/// peer, and asks no peer past it.
#[tokio::test(flavor = "multi_thread")]
async fn a_lookup_the_nearest_peers_cannot_answer_asks_one_final_batch() -> anyhow::Result<()> {
    let target = [0x3B; 32];
    let Flat { servers, client } = Flat::new(13, &target).await?;

    insert_record(&servers[12].records, target, *servers[12].id.as_bytes());
    assert_eq!(
        client.find(target, lookup_cfg_for_test()).await,
        vec![],
        "the thirteenth-nearest peer is not asked"
    );

    insert_record(&servers[11].records, target, *servers[11].id.as_bytes());
    let unasked = LookupConfig {
        round_timeout: Duration::from_secs(3),
        ..LookupConfig::default()
    };
    assert_eq!(
        client.find(target, unasked).await,
        vec![],
        "a caller that does not turn the final batch on gets none"
    );
    assert_eq!(
        client.find(target, lookup_cfg_for_test()).await,
        vec![servers[11].node()]
    );
    assert!(client.never_hit_the_round_ceiling());

    tear_down(servers, client).await
}

/// A lookup that a peer gave a provider does not widen its search, also when
/// the requester's own record names the same node.
#[tokio::test(flavor = "multi_thread")]
async fn a_lookup_with_a_provider_asks_no_final_batch() -> anyhow::Result<()> {
    let target = [0x3C; 32];
    let Flat { servers, client } = Flat::new(5, &target).await?;
    insert_record(&servers[0].records, target, *servers[0].id.as_bytes());
    insert_record(&servers[4].records, target, *servers[4].id.as_bytes());

    assert_eq!(
        client.find(target, lookup_cfg_for_test()).await,
        vec![servers[0].node()]
    );

    insert_record(&client.own, target, *servers[0].id.as_bytes());
    assert_eq!(
        client.find(target, lookup_cfg_for_test()).await,
        vec![servers[0].node()],
        "a peer named the node the own record names"
    );

    tear_down(servers, client).await
}

/// The requester's own record does not stand in for a peer's answer: when the
/// nearest peers name nobody, the final batch still runs, and the lookup
/// returns the holder it finds beside the one the own record names.
#[tokio::test(flavor = "multi_thread")]
async fn an_own_record_does_not_switch_off_the_final_batch() -> anyhow::Result<()> {
    let target = [0x42; 32];
    let servers = servers_by_distance(5, &target).await?;
    let known: Vec<NodeId> = servers.iter().map(TestServer::node).collect();
    let own = NodeId::from_bytes([0x01; 32]);
    let client = LookupClient::new(&servers, &known, &[own]).await?;
    insert_record(&client.own, target, *own.as_bytes());
    insert_record(&servers[4].records, target, *servers[4].id.as_bytes());

    let mut both = vec![own, servers[4].node()];
    both.sort_unstable();
    assert_eq!(client.find(target, lookup_cfg_for_test()).await, both);

    tear_down(servers, client).await
}

/// A full set of own records ends the lookup before it asks a peer.
#[tokio::test(flavor = "multi_thread")]
async fn a_full_set_of_own_records_asks_no_peer() -> anyhow::Result<()> {
    let target = [0x43; 32];
    let servers = servers_by_distance(1, &target).await?;
    let own = NodeId::from_bytes([0x01; 32]);
    let client = LookupClient::new(&servers, &[servers[0].node()], &[own]).await?;
    insert_record(&client.own, target, *own.as_bytes());
    insert_record(&servers[0].records, target, *servers[0].id.as_bytes());

    let one_is_enough = LookupConfig {
        k: std::num::NonZeroUsize::MIN,
        ..lookup_cfg_for_test()
    };
    assert_eq!(client.find(target, one_is_enough).await, vec![own]);

    tear_down(servers, client).await
}

/// The final batch ends the lookup: a closer node it names is not asked.
#[tokio::test(flavor = "multi_thread")]
async fn the_final_batch_ends_the_lookup() -> anyhow::Result<()> {
    let target = [0x3D; 32];
    let servers = servers_by_distance(5, &target).await?;
    // The client does not know the nearest server, which has the record. Only
    // the farthest one, which the final batch asks, names it.
    let known: Vec<NodeId> = servers[1..].iter().map(TestServer::node).collect();
    let client = LookupClient::new(&servers, &known, &[]).await?;
    servers[4].routing.lock().unwrap().insert(servers[0].node());
    insert_record(&servers[0].records, target, *servers[0].id.as_bytes());

    assert_eq!(client.find(target, lookup_cfg_for_test()).await, vec![]);
    assert!(client.never_hit_the_round_ceiling());

    // The farthest server does name the nearest one: a lookup that asks it in
    // an ordinary round goes on to the nearest and finds the record.
    let walker = LookupClient::new(&servers, &[servers[4].node()], &[]).await?;
    assert_eq!(
        walker.find(target, lookup_cfg_for_test()).await,
        vec![servers[0].node()]
    );
    walker.ep.close().await;

    // The final batch does ask the farthest server: a record it holds is
    // found, and the lookup still stops short of the nearest server.
    insert_record(&servers[4].records, target, *servers[4].id.as_bytes());
    assert_eq!(
        client.find(target, lookup_cfg_for_test()).await,
        vec![servers[4].node()]
    );

    tear_down(servers, client).await
}

/// The final batch is one of the lookup's [`MAX_LOOKUP_ROUNDS`] rounds: a walk
/// that converges in the last round asks nobody else, and one that converges a
/// round earlier still runs it.
#[tokio::test(flavor = "multi_thread")]
async fn the_final_batch_stays_within_the_round_ceiling() -> anyhow::Result<()> {
    let target = [0x3E; 32];
    let hops = usize::try_from(MAX_LOOKUP_ROUNDS)?;
    let servers = servers_by_distance(hops + 1, &target).await?;
    // The farthest server has the record. The others form a chain toward the
    // target, and each names the next.
    let holder = servers[hops].node();
    insert_record(&servers[hops].records, target, *holder.as_bytes());
    for i in 1..hops {
        servers[i]
            .routing
            .lock()
            .unwrap()
            .insert(servers[i - 1].node());
    }
    let one_at_a_time = LookupConfig {
        alpha: std::num::NonZeroUsize::MIN,
        ..lookup_cfg_for_test()
    };

    let whole_chain = LookupClient::new(&servers, &[servers[hops - 1].node(), holder], &[]).await?;
    assert_eq!(whole_chain.find(target, one_at_a_time).await, vec![]);
    assert!(whole_chain.never_hit_the_round_ceiling());
    whole_chain.ep.close().await;

    let one_hop_less =
        LookupClient::new(&servers, &[servers[hops - 2].node(), holder], &[]).await?;
    assert_eq!(one_hop_less.find(target, one_at_a_time).await, vec![holder]);
    assert!(one_hop_less.never_hit_the_round_ceiling());

    tear_down(servers, one_hop_less).await
}

/// A node that stores records for the hash finds their holders with no peer to
/// ask, and only through the filters a peer's answer passes.
#[tokio::test(flavor = "multi_thread")]
async fn a_lookup_starts_from_the_requesters_own_records() -> anyhow::Result<()> {
    let target = [0x3F; 32];
    let id = |b: u8| [b; 32];
    let node = |b: u8| NodeId::from_bytes(id(b));
    let (live, expired, outsider, refused, unattested) = (1, 2, 3, 4, 5);
    let client = LookupClient::new(
        &[],
        &[],
        &[node(live), node(expired), node(refused), node(unattested)],
    )
    .await?;
    let insert = |holder: [u8; 32], attested: AttestedBy, age: Duration| {
        insert_record_aged(&client.own, target, holder, attested, age);
    };
    insert(id(expired), attested(target), Duration::from_hours(2));
    insert(id(outsider), attested(target), Duration::ZERO);
    insert(id(refused), attested(target), Duration::ZERO);
    client
        .neg
        .record_failure(node(refused), ContentHash::from_bytes(target));
    // An attestation for another hash does not vouch for this one.
    insert(id(unattested), attested([0x40; 32]), Duration::ZERO);
    insert(*client.id.as_bytes(), attested(target), Duration::ZERO);
    assert_eq!(client.find(target, lookup_cfg_for_test()).await, vec![]);

    insert(id(live), attested(target), Duration::ZERO);
    assert_eq!(
        client.find(target, lookup_cfg_for_test()).await,
        vec![node(live)]
    );

    tear_down(vec![], client).await
}

/// The requester's own records add to the network's answer, they do not
/// replace it.
#[tokio::test(flavor = "multi_thread")]
async fn own_records_do_not_stop_the_network_rounds() -> anyhow::Result<()> {
    let target = [0x41; 32];
    let servers = servers_by_distance(1, &target).await?;
    let own = NodeId::from_bytes([0x01; 32]);
    let client = LookupClient::new(&servers, &[servers[0].node()], &[own]).await?;
    insert_record(&client.own, target, *own.as_bytes());
    insert_record(&servers[0].records, target, *servers[0].id.as_bytes());

    let mut both = vec![own, servers[0].node()];
    both.sort_unstable();
    assert_eq!(client.find(target, lookup_cfg_for_test()).await, both);

    tear_down(servers, client).await
}
