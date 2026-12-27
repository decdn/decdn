//! Bootstrap / republish loopback (#320, ADR 022 §Bootstrap and
//! §STORE Flow).
//!
//! Spins up a server endpoint running the full DHT handler stack
//! (routing table, record store, participation filter), then drives the
//! *client* side via [`decdn_node::dht::client`] and the bootstrap
//! orchestrator. The tests pin three contracts:
//!
//! - `client::find_node` against a live server returns a
//!   `FindNodeResponse` and refreshes the requester into the server's
//!   routing table (the server-side `note_peer_seen`).
//! - `bootstrap::bootstrap` seeds the requester's routing table from
//!   the participating set AND populates it with the seed's closer-nodes.
//! - `client::batch_store` against a participating publisher's server lands a
//!   record in the server's `RecordStore`.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]

use std::collections::HashSet;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use decdn_common::config::ResolvedSecurity;
use decdn_node::dht::attestation::test_support;
use decdn_node::dht::{
    ConfigParticipatingSet, DhtRateLimiter, ParticipatingSet, RecordStore, RecordStoreConfig,
    RoutingTable, bootstrap, client, rate_limit::DhtRateLimitConfig,
};
use decdn_node::dispatch::ConnectionLimiter;
use decdn_node::handlers::dht::DhtHandler;
use decdn_node::metrics::Metrics;
use decdn_protocol::{ALPN_DHT, ContentHash, Coverage, NodeId};
use iroh::protocol::ProtocolHandler;
use iroh::{Endpoint, EndpointAddr, RelayMode, SecretKey, endpoint::presets};

fn fresh_key() -> SecretKey {
    SecretKey::generate()
}

/// A `cdn/dht/v1` connection map on `ep`, dialling on the caller's runtime.
fn dht_conns(ep: &Endpoint) -> decdn_client::Connections {
    decdn_client::Connections::with_options(ep.clone(), ALPN_DHT, None, None)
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

/// Server handle: holds the endpoint, the accept task, and shared
/// handles to inspect the server-side routing table and record store
/// from the test.
struct TestServer {
    endpoint: Endpoint,
    addr: SocketAddr,
    id: iroh::PublicKey,
    routing: Arc<Mutex<RoutingTable>>,
    records: Arc<Mutex<RecordStore>>,
    /// Connections the server has accepted.
    accepted: Arc<AtomicUsize>,
    accept_task: tokio::task::JoinHandle<anyhow::Result<()>>,
}

impl TestServer {
    fn accepted(&self) -> usize {
        self.accepted.load(Ordering::SeqCst)
    }

    fn holds(&self, peer: iroh::PublicKey) -> bool {
        self.routing
            .lock()
            .unwrap()
            .contains(&NodeId::from_bytes(*peer.as_bytes()))
    }
}

/// A participating set whose answer for one id, the node under test, changes
/// when the test calls [`JoinableSet::join`] or [`JoinableSet::leave`]. The
/// other participants change only through [`JoinableSet::set_others`].
#[derive(Debug)]
struct JoinableSet {
    own: NodeId,
    others: Mutex<HashSet<NodeId>>,
    joined: AtomicBool,
}

impl JoinableSet {
    fn new(own: iroh::PublicKey, others: impl IntoIterator<Item = NodeId>) -> Arc<Self> {
        Arc::new(Self {
            own: NodeId::from_bytes(*own.as_bytes()),
            others: Mutex::new(others.into_iter().collect()),
            joined: AtomicBool::new(false),
        })
    }

    fn join(&self) {
        self.joined.store(true, Ordering::SeqCst);
    }

    fn leave(&self) {
        self.joined.store(false, Ordering::SeqCst);
    }

    fn set_others(&self, others: impl IntoIterator<Item = NodeId>) {
        *self.others.lock().unwrap() = others.into_iter().collect();
    }
}

impl ParticipatingSet for JoinableSet {
    fn is_active(&self, node_id: &NodeId) -> bool {
        if *node_id == self.own {
            self.joined.load(Ordering::SeqCst)
        } else {
            self.others.lock().unwrap().contains(node_id)
        }
    }

    fn is_operator_node(&self, _: &alloy::primitives::Address, _: &NodeId) -> bool {
        false
    }

    fn active_nodes(&self) -> Vec<NodeId> {
        let mut nodes: Vec<NodeId> = self.others.lock().unwrap().iter().copied().collect();
        if self.joined.load(Ordering::SeqCst) {
            nodes.push(self.own);
        }
        nodes
    }
}

/// Spin up a DHT server with the given participating set + an empty routing
/// table. Returns a [`TestServer`] handle.
async fn spin_up_server(participating: HashSet<[u8; 32]>) -> anyhow::Result<TestServer> {
    let participating: HashSet<NodeId> =
        participating.into_iter().map(NodeId::from_bytes).collect();
    spin_up_server_with(
        fresh_key(),
        Arc::new(ConfigParticipatingSet::new(participating)),
    )
    .await
}

/// Spin up a DHT server under `secret` that reads `participating_set`.
async fn spin_up_server_with(
    secret: SecretKey,
    participating_set: Arc<dyn ParticipatingSet>,
) -> anyhow::Result<TestServer> {
    let id = secret.public();
    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);
    let rate_limiter = permissive_dht_rate_limiter(&metrics);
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
    let accepted = Arc::new(AtomicUsize::new(0));
    let accepted_bg = Arc::clone(&accepted);
    let accept_task = tokio::spawn(async move {
        // Accept loop — single connection per test is sufficient.
        while let Some(incoming) = endpoint_bg.accept().await {
            let Ok(connecting) = incoming.accept() else {
                continue;
            };
            let Ok(conn) = connecting.await else {
                continue;
            };
            accepted_bg.fetch_add(1, Ordering::SeqCst);
            let h = Arc::clone(&handler);
            tokio::spawn(async move {
                let _ = h.accept(conn).await;
            });
        }
        Ok::<_, anyhow::Error>(())
    });
    Ok(TestServer {
        endpoint,
        addr,
        id,
        routing,
        records,
        accepted,
        accept_task,
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn client_find_node_roundtrip_via_dht_client_module() -> anyhow::Result<()> {
    // Server with an empty routing table and the client participating, so the
    // server admits the client into its table; client uses the new
    // `dht::client::find_node` primitive.
    let client_sk = fresh_key();
    let server = spin_up_server(HashSet::from([*client_sk.public().as_bytes()])).await?;
    let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;
    let target = EndpointAddr::new(server.id).with_ip_addr(server.addr);
    let target_id = NodeId::from_bytes([0xABu8; 32]);
    let resp = client::find_node(
        &dht_conns(&client_ep),
        target,
        target_id,
        NodeId::from_bytes(*client_ep.id().as_bytes()),
    )
    .await?;
    assert_eq!(resp.target, target_id, "target echoed");
    // The server's `serve()` refreshed the authenticated client
    // NodeId into its routing table BEFORE dispatching this request,
    // so the client itself appears in the response's `closer_nodes`
    // (modulo the server's own id, which `closest()` filters).
    assert_eq!(
        resp.closer_nodes.as_slice(),
        [NodeId::from_bytes(*client_ep.id().as_bytes())],
        "the freshly-refreshed client must appear as the only closer node"
    );
    // Server should have refreshed the authenticated client NodeId
    // into its routing table (`note_peer_seen`).
    let in_table = {
        let t = server.routing.lock().unwrap();
        t.contains(&NodeId::from_bytes(*client_ep.id().as_bytes()))
    };
    assert!(in_table, "server must refresh client NodeId on FindNode");

    client_ep.close().await;
    server.endpoint.close().await;
    server.accept_task.abort();
    Ok(())
}

/// #2708: the routing pool holds participating operators only. A lapsed peer that
/// contacts the server does not enter its table, and a `FindNode` answer names
/// no entry that has lapsed since it entered.
#[tokio::test(flavor = "multi_thread")]
async fn find_node_neither_learns_nor_names_a_lapsed_peer() -> anyhow::Result<()> {
    let participating = NodeId::from_bytes([0xB0u8; 32]);
    let lapsed_since = NodeId::from_bytes([0xB1u8; 32]);
    let server = spin_up_server(HashSet::from([*participating.as_bytes()])).await?;
    {
        let mut t = server.routing.lock().unwrap();
        t.insert(participating);
        t.insert(lapsed_since);
    }
    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let client_id = NodeId::from_bytes(*client_ep.id().as_bytes());

    let resp = client::find_node(
        &dht_conns(&client_ep),
        EndpointAddr::new(server.id).with_ip_addr(server.addr),
        NodeId::from_bytes([0xABu8; 32]),
        client_id,
    )
    .await?;

    assert_eq!(resp.closer_nodes.as_slice(), [participating]);
    assert!(
        !server.routing.lock().unwrap().contains(&client_id),
        "a lapsed peer that contacts the server stays out of its table"
    );

    client_ep.close().await;
    server.endpoint.close().await;
    server.accept_task.abort();
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn bootstrap_seeds_routing_and_runs_self_lookup() -> anyhow::Result<()> {
    // Server S accepts DHT connections. Client C bootstraps with S as
    // the only seed.
    //
    // After bootstrap:
    // - C's routing table contains S (step 1 — seed insert).
    // - S's routing table contains C (step 2 — C's FindNode against S
    //   refreshes C's authenticated NodeId server-side; C is participating at S).
    let client_sk = fresh_key();
    let client_id = client_sk.public();
    let server = spin_up_server(HashSet::from([*client_id.as_bytes()])).await?;
    let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;

    // Seed: the server's NodeId. C itself participates, so it runs step 2.
    let mut participating = HashSet::new();
    participating.insert(NodeId::from_bytes(*server.id.as_bytes()));
    participating.insert(NodeId::from_bytes(*client_id.as_bytes()));
    let participating_set: Arc<dyn ParticipatingSet> =
        Arc::new(ConfigParticipatingSet::new(participating));
    let client_routing = Arc::new(Mutex::new(RoutingTable::new(NodeId::from_bytes(
        *client_id.as_bytes(),
    ))));

    // iroh's `Endpoint::connect` without an explicit addr requires
    // discovery; loopback tests disable relay/discovery, so we
    // pre-seed iroh's known-addresses for the server NodeId by
    // exercising one FindNode through the explicit-addr target. After
    // that the client's iroh cache has the server's path and
    // bootstrap's `EndpointAddr::new(node_id)` (no IP) can resolve it.
    {
        let target = EndpointAddr::new(server.id).with_ip_addr(server.addr);
        let _ = client::find_node(
            &dht_conns(&client_ep),
            target,
            NodeId::from_bytes(*server.id.as_bytes()),
            NodeId::from_bytes(*client_id.as_bytes()),
        )
        .await?;
    }

    let outcome = bootstrap::bootstrap(
        &dht_conns(&client_ep),
        client_id,
        &client_routing,
        &participating_set,
    )
    .await;
    assert_eq!(outcome.seeds_seen, 2, "S and C itself");
    assert_eq!(outcome.seeds_inserted, 1, "S goes into C's table");
    assert!(outcome.self_lookup_ran, "a participating node runs step 2");
    assert!(outcome.find_node_ok >= 1, "at least one FindNode succeeded");

    // C's routing table now contains S.
    {
        let t = client_routing.lock().unwrap();
        assert!(t.contains(&NodeId::from_bytes(*server.id.as_bytes())));
    }
    // S's routing table now contains C — exercised by the bootstrap's
    // FindNode call against S.
    {
        let t = server.routing.lock().unwrap();
        assert!(t.contains(&NodeId::from_bytes(*client_id.as_bytes())));
    }

    client_ep.close().await;
    server.endpoint.close().await;
    server.accept_task.abort();
    Ok(())
}

/// #2708: bootstrap adds only the participating ids a responder names. The seed names
/// a peer it holds as participating, which this client's participating set does not hold, so
/// the client's table gets the seed and not the named peer.
#[tokio::test(flavor = "multi_thread")]
async fn bootstrap_refuses_a_lapsed_id_a_responder_names() -> anyhow::Result<()> {
    let named = NodeId::from_bytes([0xC3u8; 32]);
    let server = spin_up_server(HashSet::from([*named.as_bytes()])).await?;
    server.routing.lock().unwrap().insert(named);
    let client_sk = fresh_key();
    let client_id = client_sk.public();
    let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;
    let participating_set: Arc<dyn ParticipatingSet> =
        Arc::new(ConfigParticipatingSet::new(HashSet::from([
            NodeId::from_bytes(*server.id.as_bytes()),
            NodeId::from_bytes(*client_id.as_bytes()),
        ])));
    let client_routing = Arc::new(Mutex::new(RoutingTable::new(NodeId::from_bytes(
        *client_id.as_bytes(),
    ))));
    // Loopback tests disable discovery; one `FindNode` resolves the path, and
    // shows the seed does name the peer.
    let resp = client::find_node(
        &dht_conns(&client_ep),
        EndpointAddr::new(server.id).with_ip_addr(server.addr),
        NodeId::from_bytes(*server.id.as_bytes()),
        NodeId::from_bytes(*client_id.as_bytes()),
    )
    .await?;
    assert_eq!(resp.closer_nodes.as_slice(), [named]);

    let outcome = bootstrap::bootstrap(
        &dht_conns(&client_ep),
        client_id,
        &client_routing,
        &participating_set,
    )
    .await;

    assert!(outcome.find_node_ok >= 1, "the seed answered");
    assert_eq!(outcome.closer_peers_inserted, 0);
    {
        let t = client_routing.lock().unwrap();
        assert!(t.contains(&NodeId::from_bytes(*server.id.as_bytes())));
        assert!(!t.contains(&named), "a lapsed named id stays out");
    }

    client_ep.close().await;
    server.endpoint.close().await;
    server.accept_task.abort();
    Ok(())
}

/// Send `server` a batch of one record that covers one block of `hash`, from a
/// client the server's participating set holds. Returns the ack's
/// verdict.
async fn store_one(
    server: &TestServer,
    client_sk: SecretKey,
    hash: ContentHash,
    attestation: decdn_protocol::dht::OriginAttestation,
) -> anyhow::Result<bool> {
    let holder = NodeId::from_bytes(*client_sk.public().as_bytes());
    let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;
    let ack = client::batch_store(
        &dht_conns(&client_ep),
        EndpointAddr::new(server.id).with_ip_addr(server.addr),
        vec![(hash, Coverage::full(1), attestation)],
        holder,
    )
    .await?;
    client_ep.close().await;
    assert_eq!(ack.results.len(), 1, "one verdict per hash");
    Ok(ack.results[0])
}

#[tokio::test(flavor = "multi_thread")]
async fn client_store_lands_record_at_server() -> anyhow::Result<()> {
    let client_sk = fresh_key();
    let client_id = client_sk.public();
    let server = spin_up_server(HashSet::from([*client_id.as_bytes()])).await?;
    let hash = ContentHash::from_bytes([0x77u8; 32]);
    let accepted = store_one(
        &server,
        client_sk,
        hash,
        test_support::attest(*hash.as_bytes()),
    )
    .await?;
    assert!(accepted, "a participating publisher's record is accepted");

    // Server's RecordStore now has the record.
    {
        let r = server.records.lock().unwrap();
        assert_eq!(
            r.publisher_record_count(&NodeId::from_bytes(*client_id.as_bytes())),
            1
        );
        assert_eq!(r.len(), 1);
    }

    server.endpoint.close().await;
    server.accept_task.abort();
    Ok(())
}

/// ADR 022 § Origin Attestation: a participating holder whose record carries an
/// attestation that does not verify for the hash is refused, and nothing is
/// stored — a participating node cannot advertise content no seated origin served.
#[tokio::test(flavor = "multi_thread")]
async fn client_store_with_an_unverified_attestation_is_refused() -> anyhow::Result<()> {
    let client_sk = fresh_key();
    let server = spin_up_server(HashSet::from([*client_sk.public().as_bytes()])).await?;
    let hash = ContentHash::from_bytes([0x78u8; 32]);
    // A seated origin's signature, but over another hash.
    let accepted = store_one(&server, client_sk, hash, test_support::attest([0x79u8; 32])).await?;
    assert!(!accepted, "an unverified attestation must be refused");
    assert_eq!(server.records.lock().unwrap().len(), 0);

    server.endpoint.close().await;
    server.accept_task.abort();
    Ok(())
}

/// ADR 022 § Origin Attestation: a correctly signed attestation that has
/// expired is refused at STORE, so a holder cannot advertise content whose
/// origin stopped attesting it.
#[tokio::test(flavor = "multi_thread")]
async fn client_store_with_an_expired_attestation_is_refused() -> anyhow::Result<()> {
    let client_sk = fresh_key();
    let server = spin_up_server(HashSet::from([*client_sk.public().as_bytes()])).await?;
    let hash = [0x7Au8; 32];
    // Signed by the seated origin for this hash, a full lifetime ago.
    let lifetime_us = u64::from(decdn_protocol::DEFAULT_ATTESTATION_TTL_SEC) * 1_000_000;
    let now_us = decdn_node::handlers::timestamp_skew::now_us();
    let expired = test_support::attest_at(hash, now_us.saturating_sub(lifetime_us + 1_000_000));
    let accepted = store_one(&server, client_sk, ContentHash::from_bytes(hash), expired).await?;
    assert!(!accepted, "an expired attestation must be refused");
    assert_eq!(server.records.lock().unwrap().len(), 0);

    server.endpoint.close().await;
    server.accept_task.abort();
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn run_republish_publishes_immediately_on_cache_insert() -> anyhow::Result<()> {
    // ADR 022 §STORE Flow "Drain cycle": a freshly cached blob goes into the
    // next drain cycle. On the steady-state window alone it would not be
    // discoverable for up to 50 minutes.
    use decdn_node::dht::{RepublishScheduler, publish::run_republish};
    use tokio::sync::broadcast;
    use tokio_util::sync::CancellationToken;

    // The server's participating set holds the publisher, so its records land.
    let publisher_sk = fresh_key();
    let publisher_id = publisher_sk.public();
    let mut participating = HashSet::new();
    participating.insert(*publisher_id.as_bytes());
    let server = spin_up_server(participating).await?;

    // Build the publisher endpoint + a routing table that seeds the
    // server as the only known peer (so the republish fan-out targets
    // it).
    let (publisher_ep, _) = local_endpoint(publisher_sk, vec![]).await?;
    let routing = Arc::new(Mutex::new(RoutingTable::new(NodeId::from_bytes(
        *publisher_id.as_bytes(),
    ))));
    {
        let mut t = routing.lock().unwrap();
        t.insert(NodeId::from_bytes(*server.id.as_bytes()));
    }

    // Pre-resolve the server's path by issuing one `FindNode`
    // (loopback tests disable iroh discovery; without this the
    // republish task can't connect by NodeId alone).
    let target = EndpointAddr::new(server.id).with_ip_addr(server.addr);
    let _ = client::find_node(
        &dht_conns(&publisher_ep),
        target,
        NodeId::from_bytes(*server.id.as_bytes()),
        NodeId::from_bytes(*publisher_id.as_bytes()),
    )
    .await?;

    // Spin up `run_republish` with a real cache and a hand-driven insert
    // channel. The cache holds one whole blob; the channel names it and one
    // hash the cache does not hold.
    let cache_dir = tempfile::tempdir()?;
    let cache = decdn_cache::CacheEngine::open(cache_dir.path(), vec![], 16).await?;
    let total = 4 * decdn_bao_range::CHUNK_GROUP_BYTES;
    let (root, plaintext, outboard) = synth_blob(usize::try_from(total)?, 2);
    let (hash, ranges, bao) = bao_for(root, &plaintext, outboard, 0, total, total);
    cache.admit_bao(hash, ranges, bao).await?;
    // A node publishes a hash only while it holds a live attestation for it.
    let attestations = test_support::self_signing();
    assert!(attestations.keep(*hash.as_bytes(), test_support::attest(*hash.as_bytes())));
    let absent = iroh_blobs::Hash::from_bytes([0xA5u8; 32]);
    assert!(attestations.keep(*absent.as_bytes(), test_support::attest(*absent.as_bytes())));
    let scheduler = Arc::new(RepublishScheduler::new());
    let (inserts_tx, inserts_rx) = broadcast::channel::<iroh_blobs::Hash>(16);
    let stop = CancellationToken::new();
    let task = tokio::spawn(run_republish(
        dht_conns(&publisher_ep),
        publisher_id,
        Arc::clone(&routing),
        Arc::new(ConfigParticipatingSet::new(HashSet::from([
            NodeId::from_bytes(*server.id.as_bytes()),
            NodeId::from_bytes(*publisher_id.as_bytes()),
        ]))),
        Arc::clone(&scheduler),
        cache,
        attestations,
        true,
        Arc::new(decdn_node::metrics::Metrics::new()),
        inserts_rx,
        stop.clone(),
    ));

    // An event for a hash that covers no block sends nothing: a record with
    // empty coverage advertises nothing a requester can fetch. The loop
    // handles events in order, so this one is in the same cycle as the held
    // blob's record or in an earlier one.
    inserts_tx.send(absent).unwrap();
    // The held blob MUST reach the server with the next cycle.
    inserts_tx.send(hash).unwrap();

    // Poll the server's record store with a generous timeout — the
    // republish task is async + needs one RTT.
    let holder = NodeId::from_bytes(*publisher_id.as_bytes());
    let providers = |h: iroh_blobs::Hash| {
        let now_us = u64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_micros(),
        )
        .unwrap();
        server
            .records
            .lock()
            .unwrap()
            .providers_at(&ContentHash::from_bytes(*h.as_bytes()), now_us, |_, _| true)
            .into_iter()
            .filter(|p| p.node == holder)
            .count()
    };
    let mut got_record = false;
    for _ in 0..200 {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        if providers(hash) >= 1 {
            got_record = true;
            break;
        }
    }
    let absent_records = providers(absent);
    stop.cancel();
    let _ = task.await;

    assert!(
        got_record,
        "the republish task must publish a cache insert with its next cycle; \
         server's RecordStore should hold the publisher's record within \
         10 s but did not"
    );
    assert_eq!(
        absent_records, 0,
        "a hash that covers no block must not be published"
    );

    publisher_ep.close().await;
    server.endpoint.close().await;
    server.accept_task.abort();
    Ok(())
}

/// #3212: a node that does not participate fills its table from the chain and
/// asks no seed for its neighbours: no receiver adds it to its routing table.
#[tokio::test(flavor = "multi_thread")]
async fn bootstrap_of_a_non_participant_asks_no_peer() -> anyhow::Result<()> {
    let client_sk = fresh_key();
    let client_id = client_sk.public();
    let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;
    // The seed is unreachable, so a `FindNode` to it would count as an error.
    let seed = NodeId::from_bytes(*fresh_key().public().as_bytes());
    let participating_set: Arc<dyn ParticipatingSet> =
        Arc::new(ConfigParticipatingSet::new(HashSet::from([seed])));
    let client_routing = Arc::new(Mutex::new(RoutingTable::new(NodeId::from_bytes(
        *client_id.as_bytes(),
    ))));

    let outcome = bootstrap::bootstrap(
        &dht_conns(&client_ep),
        client_id,
        &client_routing,
        &participating_set,
    )
    .await;

    assert_eq!(outcome.seeds_inserted, 1, "the seed enters the table");
    assert!(!outcome.self_lookup_ran);
    assert_eq!(outcome.find_node_ok, 0, "no seed was asked");
    assert_eq!(outcome.find_node_err, 0, "no seed was asked");
    assert!(client_routing.lock().unwrap().contains(&seed));

    client_ep.close().await;
    Ok(())
}

/// #3212: a node that joins the participating set while it runs does its
/// self-lookup then, once, with no restart. Before the join it sends nothing.
/// A node that leaves the set and joins again runs the self-lookup again.
#[tokio::test(flavor = "multi_thread")]
async fn each_join_runs_the_self_lookup_once() -> anyhow::Result<()> {
    use decdn_node::dht::bootstrap::run_join_lookup;
    use tokio_util::sync::CancellationToken;

    let client_sk = fresh_key();
    let client_id = client_sk.public();
    let server_sk = fresh_key();
    let server_node = NodeId::from_bytes(*server_sk.public().as_bytes());
    // Client and server read the same set: the server admits the client to
    // its table only once the client participates.
    let set = JoinableSet::new(client_id, [server_node]);
    let server =
        spin_up_server_with(server_sk, Arc::clone(&set) as Arc<dyn ParticipatingSet>).await?;
    let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;
    // Loopback tests disable discovery; one `FindNode` resolves the path.
    let _ = client::find_node(
        &dht_conns(&client_ep),
        EndpointAddr::new(server.id).with_ip_addr(server.addr),
        server_node,
        NodeId::from_bytes(*client_id.as_bytes()),
    )
    .await?;
    assert_eq!(server.accepted(), 1);
    assert!(!server.holds(client_id));

    let participating_set: Arc<dyn ParticipatingSet> = Arc::clone(&set) as _;
    let client_routing = Arc::new(Mutex::new(RoutingTable::new(NodeId::from_bytes(
        *client_id.as_bytes(),
    ))));
    let outcome = bootstrap::bootstrap(
        &dht_conns(&client_ep),
        client_id,
        &client_routing,
        &participating_set,
    )
    .await;
    assert!(!outcome.self_lookup_ran);

    let stop = CancellationToken::new();
    let task = tokio::spawn(run_join_lookup(
        dht_conns(&client_ep),
        client_id,
        Arc::clone(&client_routing),
        Arc::clone(&participating_set),
        Duration::from_millis(20),
        outcome,
        stop.clone(),
    ));

    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        server.accepted(),
        1,
        "a non-participant opens no connection"
    );

    set.join();
    assert!(
        await_held(&server, client_id).await,
        "the self-lookup after the join reaches the server"
    );

    // A second lookup would put the client back in the server's table.
    server
        .routing
        .lock()
        .unwrap()
        .remove(&NodeId::from_bytes(*client_id.as_bytes()));
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !server.holds(client_id),
        "the join runs the self-lookup once"
    );

    // Leaving and joining again runs the self-lookup again.
    set.leave();
    tokio::time::sleep(Duration::from_millis(200)).await;
    set.join();
    assert!(
        await_held(&server, client_id).await,
        "a rejoin runs the self-lookup again"
    );

    stop.cancel();
    task.await?;
    client_ep.close().await;
    server.endpoint.close().await;
    server.accept_task.abort();
    Ok(())
}

/// Poll for up to 10 s until `server` holds `peer` in its routing table.
async fn await_held(server: &TestServer, peer: iroh::PublicKey) -> bool {
    for _ in 0..200 {
        if server.holds(peer) {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    false
}

/// #3212: a participating node whose bootstrap self-lookup reached no peer
/// runs it again on a later tick, and stops once a peer answers.
#[tokio::test(flavor = "multi_thread")]
async fn a_self_lookup_that_reaches_no_peer_runs_again() -> anyhow::Result<()> {
    use decdn_node::dht::bootstrap::run_join_lookup;
    use tokio_util::sync::CancellationToken;

    let client_sk = fresh_key();
    let client_id = client_sk.public();
    let client_node = NodeId::from_bytes(*client_id.as_bytes());
    let server_sk = fresh_key();
    let server_node = NodeId::from_bytes(*server_sk.public().as_bytes());
    // At boot the only other participant is unreachable.
    let unreachable = NodeId::from_bytes(*fresh_key().public().as_bytes());
    let set = JoinableSet::new(client_id, [unreachable]);
    set.join();
    let server =
        spin_up_server_with(server_sk, Arc::clone(&set) as Arc<dyn ParticipatingSet>).await?;
    let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;
    // Loopback tests disable discovery; one `FindNode` resolves the path. It
    // also enters the client in the server's table, so take it out again.
    let _ = client::find_node(
        &dht_conns(&client_ep),
        EndpointAddr::new(server.id).with_ip_addr(server.addr),
        server_node,
        client_node,
    )
    .await?;
    server.routing.lock().unwrap().remove(&client_node);

    let participating_set: Arc<dyn ParticipatingSet> = Arc::clone(&set) as _;
    let client_routing = Arc::new(Mutex::new(RoutingTable::new(client_node)));
    let outcome = bootstrap::bootstrap(
        &dht_conns(&client_ep),
        client_id,
        &client_routing,
        &participating_set,
    )
    .await;
    assert!(outcome.self_lookup_ran);
    assert_eq!(outcome.find_node_ok, 0, "the only seed is unreachable");

    let stop = CancellationToken::new();
    let task = tokio::spawn(run_join_lookup(
        dht_conns(&client_ep),
        client_id,
        Arc::clone(&client_routing),
        Arc::clone(&participating_set),
        Duration::from_millis(20),
        outcome,
        stop.clone(),
    ));

    // The server becomes the reachable participant; a later self-lookup
    // reaches it.
    set.set_others([server_node]);
    assert!(
        await_held(&server, client_id).await,
        "a self-lookup that reached no peer runs again"
    );
    // Once a peer has answered, no further self-lookup runs.
    server.routing.lock().unwrap().remove(&client_node);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !server.holds(client_id),
        "a self-lookup that reached a peer is done"
    );

    stop.cancel();
    task.await?;
    client_ep.close().await;
    server.endpoint.close().await;
    server.accept_task.abort();
    Ok(())
}

/// #3212: a node that does not participate keeps its held hashes scheduled
/// and sends no record. Once it joins, a cache insert publishes again.
#[tokio::test(flavor = "multi_thread")]
async fn run_republish_of_a_non_participant_sends_no_record() -> anyhow::Result<()> {
    use decdn_node::dht::{RepublishScheduler, publish::run_republish};
    use tokio::sync::broadcast;
    use tokio_util::sync::CancellationToken;

    let publisher_sk = fresh_key();
    let publisher_id = publisher_sk.public();
    let holder = NodeId::from_bytes(*publisher_id.as_bytes());
    let server = spin_up_server(HashSet::from([*publisher_id.as_bytes()])).await?;
    let server_node = NodeId::from_bytes(*server.id.as_bytes());
    let (publisher_ep, _) = local_endpoint(publisher_sk, vec![]).await?;
    let routing = Arc::new(Mutex::new(RoutingTable::new(holder)));
    routing.lock().unwrap().insert(server_node);
    // Loopback tests disable discovery; one `FindNode` resolves the path.
    let _ = client::find_node(
        &dht_conns(&publisher_ep),
        EndpointAddr::new(server.id).with_ip_addr(server.addr),
        server_node,
        holder,
    )
    .await?;

    let cache_dir = tempfile::tempdir()?;
    let cache = decdn_cache::CacheEngine::open(cache_dir.path(), vec![], 16).await?;
    let total = 4 * decdn_bao_range::CHUNK_GROUP_BYTES;
    let (root, plaintext, outboard) = synth_blob(usize::try_from(total)?, 3);
    let (hash, ranges, bao) = bao_for(root, &plaintext, outboard, 0, total, total);
    cache.admit_bao(hash, ranges, bao).await?;
    let attestations = test_support::self_signing();
    assert!(attestations.keep(*hash.as_bytes(), test_support::attest(*hash.as_bytes())));
    let set = JoinableSet::new(publisher_id, [server_node]);
    let scheduler = Arc::new(RepublishScheduler::new());
    let (inserts_tx, inserts_rx) = broadcast::channel::<iroh_blobs::Hash>(16);
    let stop = CancellationToken::new();
    let task = tokio::spawn(run_republish(
        dht_conns(&publisher_ep),
        publisher_id,
        Arc::clone(&routing),
        Arc::clone(&set) as Arc<dyn ParticipatingSet>,
        Arc::clone(&scheduler),
        cache,
        attestations,
        true,
        Arc::new(Metrics::new()),
        inserts_rx,
        stop.clone(),
    ));

    // The loop handles events in order and finishes each before the next, so
    // once the second hash is scheduled the first event is done.
    let marker = iroh_blobs::Hash::from_bytes([0xA6u8; 32]);
    inserts_tx.send(hash).unwrap();
    inserts_tx.send(marker).unwrap();
    for _ in 0..200 {
        if scheduler.len() == 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let content = ContentHash::from_bytes(*hash.as_bytes());
    assert_eq!(scheduler.len(), 2, "both hashes are scheduled");
    // Neither goes ahead of its steady-state due time. A probe that does shows
    // that a cycle ran: the cache does not hold it, so the cycle drops it. It
    // would drop the marker too.
    scheduler.schedule_first(ContentHash::from_bytes([0xA7u8; 32]));
    for _ in 0..200 {
        if scheduler.len() < 3 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(scheduler.len(), 2, "both hashes stay scheduled");
    assert!(!scheduler.is_announced(&content));
    assert_eq!(server.records.lock().unwrap().len(), 0, "no record landed");
    assert_eq!(
        server.accepted(),
        1,
        "a non-participant opens no connection"
    );

    set.join();
    inserts_tx.send(hash).unwrap();
    let mut announced = false;
    for _ in 0..200 {
        if scheduler.is_announced(&content) {
            announced = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(announced, "after the join a cache insert publishes");
    assert_eq!(server.records.lock().unwrap().len(), 1);

    stop.cancel();
    let _ = task.await;
    publisher_ep.close().await;
    server.endpoint.close().await;
    server.accept_task.abort();
    Ok(())
}

/// A lagged cache-commit channel must re-seed the scheduler from local state.
///
/// The channel is bounded and best-effort — the cache does not retain the
/// hashes it drops — so a blob committed inside the lag window would otherwise
/// carry no DHT record until an operator restarted the node. This drives the
/// real `run_republish` loop against a real `CacheEngine` and asserts the
/// missed hashes end up scheduled.
///
/// No server, and no peers in the routing table: the sweep's contract is what
/// reaches the *scheduler*. Publishing to peers is the tick path's job;
/// `run_republish_publishes_immediately_on_cache_insert` above covers a cache
/// event's publish.
#[tokio::test(flavor = "multi_thread")]
async fn run_republish_lag_sweeps_the_cache_back_into_the_scheduler() -> anyhow::Result<()> {
    use decdn_node::dht::{RepublishScheduler, publish::run_republish};
    use tokio::sync::broadcast;
    use tokio_util::sync::CancellationToken;

    let payloads: [&'static [u8]; 4] = [b"lag-a", b"lag-b", b"lag-c", b"lag-d"];
    let cache_dir = tempfile::tempdir()?;
    let cache = decdn_cache::CacheEngine::open(cache_dir.path(), vec![stub_origin()], 16).await?;
    let mut hashes: Vec<iroh_blobs::Hash> = Vec::new();
    for p in payloads {
        hashes.push(cache.insert_blob(p.to_vec()).await?);
    }

    // Overflow before the task starts polling: a receiver created ahead of
    // more sends than the channel holds sees `Lagged` on its first `recv`,
    // which makes the trigger deterministic rather than timing-dependent.
    let (inserts_tx, inserts_rx) = broadcast::channel::<iroh_blobs::Hash>(2);
    for h in &hashes {
        inserts_tx.send(*h).unwrap();
    }

    let key = fresh_key();
    let publisher_id = key.public();
    let (publisher_ep, _addr) = local_endpoint(key, vec![ALPN_DHT.to_vec()]).await?;
    let scheduler = Arc::new(RepublishScheduler::new());
    let metrics = Arc::new(Metrics::new());
    let stop = CancellationToken::new();
    let task = tokio::spawn(run_republish(
        dht_conns(&publisher_ep),
        publisher_id,
        // Empty routing table: with no peers the publish fan-out is a no-op,
        // which is what keeps this test about the sweep.
        Arc::new(Mutex::new(RoutingTable::new(NodeId::from_bytes(
            *publisher_id.as_bytes(),
        )))),
        Arc::new(ConfigParticipatingSet::empty()),
        Arc::clone(&scheduler),
        cache,
        test_support::self_signing(),
        true,
        Arc::clone(&metrics),
        inserts_rx,
        stop.clone(),
    ));

    // The sweep is detached and walks the store, so poll rather than assume
    // it has landed by any fixed point.
    let mut seeded_count = 0usize;
    for _ in 0..40 {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        seeded_count = scheduler.len();
        if seeded_count >= payloads.len() {
            break;
        }
    }
    stop.cancel();
    let _ = task.await;

    assert_eq!(
        seeded_count,
        payloads.len(),
        "the lag sweep must schedule every held blob, not just the ones the \
         receiver still saw after the overflow"
    );
    let text = metrics.encode().unwrap();
    assert!(
        text.lines()
            .any(|l| l == "decdn_dht_republish_lag_sweeps_total 1"),
        "the lag must surface on its counter:\n{text}"
    );
    assert!(
        text.lines()
            .any(|l| l == "decdn_dht_republish_seed_store_walk_failures_total 0"),
        "a healthy store walk must not count as a degraded seed:\n{text}"
    );

    publisher_ep.close().await;
    Ok(())
}

/// An origin-only node must not sweep in store-only content.
///
/// The sweep re-seeds through the same `relay_foreign_namespaces` gate the serve
/// path applies, so this pins the flag's threading from `run_republish` down to
/// the snapshot — an inverted or hardcoded value compiles and passes every other
/// test while making the node advertise blobs its serve gate then declines.
///
/// Both polarities run over identical fixtures so the assertion is a contrast,
/// not an absolute: the store-only blob is never sent on the insert channel, so
/// the only path that can schedule it is the sweep.
#[tokio::test(flavor = "multi_thread")]
async fn run_republish_lag_sweep_honours_the_origin_only_policy() -> anyhow::Result<()> {
    let origin_only = sweep_scheduled_count(false).await?;
    let relaying = sweep_scheduled_count(true).await?;

    assert_eq!(
        origin_only, 1,
        "an origin-only node must sweep in its origin-held content and nothing \
         from the store"
    );
    assert_eq!(
        relaying, 2,
        "a relaying node must sweep in both halves — otherwise the origin-only \
         assertion above proves nothing"
    );
    Ok(())
}

/// Drive one lag sweep at the given policy and return how many hashes ended up
/// scheduled. `own` is enumerable (origin-held) and is the only hash published
/// on the insert channel; `foreign` is fetch-only, so it lives in the store
/// alone and the sweep is the only path that can reach it.
async fn sweep_scheduled_count(relay_foreign_namespaces: bool) -> anyhow::Result<usize> {
    use decdn_node::dht::{RepublishScheduler, publish::run_republish};
    use tokio::sync::broadcast;
    use tokio_util::sync::CancellationToken;

    let cache_dir = tempfile::tempdir()?;
    let own = decdn_cache::Hash::new(b"policy-own");
    let cache = decdn_cache::CacheEngine::open(
        cache_dir.path(),
        vec![enumerable_stub_origin(b"policy-own"), stub_origin()],
        16,
    )
    .await?;
    cache.insert_blob(b"policy-own".to_vec()).await?;
    cache.insert_blob(b"policy-foreign".to_vec()).await?;
    cache.rescan_origins().await;

    // Overflow before the receiver polls so `Lagged` is deterministic. Only
    // `own` rides the channel, so the eager per-insert arm can never be what
    // schedules `foreign`.
    let (inserts_tx, inserts_rx) = broadcast::channel::<iroh_blobs::Hash>(2);
    for _ in 0..4 {
        inserts_tx.send(own).unwrap();
    }

    let key = fresh_key();
    let publisher_id = key.public();
    let (publisher_ep, _addr) = local_endpoint(key, vec![ALPN_DHT.to_vec()]).await?;
    let scheduler = Arc::new(RepublishScheduler::new());
    let stop = CancellationToken::new();
    let task = tokio::spawn(run_republish(
        dht_conns(&publisher_ep),
        publisher_id,
        Arc::new(Mutex::new(RoutingTable::new(NodeId::from_bytes(
            *publisher_id.as_bytes(),
        )))),
        Arc::new(ConfigParticipatingSet::empty()),
        Arc::clone(&scheduler),
        cache,
        test_support::self_signing(),
        relay_foreign_namespaces,
        Arc::new(Metrics::new()),
        inserts_rx,
        stop.clone(),
    ));

    // Poll up to the expected ceiling, then let the loop settle so a late
    // arrival would still be observed rather than raced past.
    let want = if relay_foreign_namespaces { 2 } else { 1 };
    for _ in 0..40 {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        if scheduler.len() >= want {
            break;
        }
    }
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    let settled = scheduler.len();
    stop.cancel();
    let _ = task.await;

    publisher_ep.close().await;
    Ok(settled)
}

/// [`stub_origin`]'s enumerable twin: also answers `enumerate` and serves the
/// blob's `.meta` header, which is what puts the hash in the cache's
/// origin-held index.
fn enumerable_stub_origin(payload: &'static [u8]) -> decdn_cache::OriginRoot {
    #[derive(Debug)]
    struct EnumerableStub {
        meta: decdn_cache::test_util::MetaObject,
    }

    impl decdn_cache::Origin for EnumerableStub {
        fn kind(&self) -> decdn_cache::OriginKind {
            decdn_cache::OriginKind::Filesystem
        }

        fn read_prefix(
            &self,
            key: &str,
            max: u64,
        ) -> std::pin::Pin<
            Box<
                dyn Future<Output = Result<Option<bytes::Bytes>, decdn_cache::OriginPullError>>
                    + Send
                    + '_,
            >,
        > {
            let object = (key == self.meta.key)
                .then(|| decdn_cache::test_util::object_prefix(&self.meta.bytes, max));
            Box::pin(async move { Ok(object) })
        }

        fn read_range(
            &self,
            _key: &str,
            _req: decdn_cache::OriginRangeRequest,
        ) -> std::pin::Pin<
            Box<
                dyn Future<
                        Output = Result<
                            decdn_cache::OriginRangeFetch,
                            decdn_cache::OriginPullError,
                        >,
                    > + Send
                    + '_,
            >,
        > {
            Box::pin(async { Ok(decdn_cache::OriginRangeFetch::NotFound) })
        }

        fn enumerate(
            &self,
        ) -> std::pin::Pin<
            Box<
                dyn Future<Output = Result<Vec<decdn_cache::Hash>, decdn_cache::OriginPullError>>
                    + Send
                    + '_,
            >,
        > {
            let out = vec![self.meta.hash];
            Box::pin(async move { Ok(out) })
        }
    }

    let meta = decdn_cache::test_util::meta_object(payload, &["blob"]).expect("index the blob");
    decdn_cache::test_util::root(Arc::new(EnumerableStub { meta }))
}

/// An origin that holds nothing: tests put a blob in the store with
/// `CacheEngine::insert_blob`, so content reached through it is foreign relay
/// traffic, not this node's own.
fn stub_origin() -> decdn_cache::OriginRoot {
    #[derive(Debug)]
    struct StubOrigin;

    impl decdn_cache::Origin for StubOrigin {
        fn kind(&self) -> decdn_cache::OriginKind {
            decdn_cache::OriginKind::Http
        }

        fn read_prefix(
            &self,
            _key: &str,
            _max: u64,
        ) -> std::pin::Pin<
            Box<
                dyn Future<Output = Result<Option<bytes::Bytes>, decdn_cache::OriginPullError>>
                    + Send
                    + '_,
            >,
        > {
            Box::pin(async { Ok(None) })
        }

        fn read_range(
            &self,
            _key: &str,
            _req: decdn_cache::OriginRangeRequest,
        ) -> std::pin::Pin<
            Box<
                dyn Future<
                        Output = Result<
                            decdn_cache::OriginRangeFetch,
                            decdn_cache::OriginPullError,
                        >,
                    > + Send
                    + '_,
            >,
        > {
            Box::pin(async { Ok(decdn_cache::OriginRangeFetch::NotFound) })
        }
    }

    decdn_cache::test_util::root(Arc::new(StubOrigin))
}

/// A deterministic `len`-byte blob and its pre-order outboard, keyed by root.
/// Distinct `seed`s give distinct blobs.
fn synth_blob(len: usize, seed: u32) -> ([u8; 32], Vec<u8>, bytes::Bytes) {
    let mut plaintext = vec![0u8; len];
    let mut x: u32 = 0x9e37_79b9 ^ seed;
    for b in &mut plaintext {
        x ^= x << 13;
        x ^= x >> 17;
        x ^= x << 5;
        *b = x.to_le_bytes()[0];
    }
    let ob = bao_tree::io::outboard::PreOrderMemOutboard::create(
        &plaintext,
        decdn_bao_range::IROH_BLOCK_SIZE,
    );
    (*ob.root.as_bytes(), plaintext, bytes::Bytes::from(ob.data))
}

/// A verified `admit_bao` encoding of `[off, off + len)` of a `total`-byte blob.
fn bao_for(
    root: [u8; 32],
    plaintext: &[u8],
    outboard: bytes::Bytes,
    off: u64,
    len: u64,
    total: u64,
) -> (iroh_blobs::Hash, bao_tree::ChunkRanges, bytes::Bytes) {
    let aligned = decdn_bao_range::align_range(off, len, total).unwrap();
    let s = usize::try_from(aligned.fetch_start()).unwrap();
    let e = usize::try_from(aligned.fetch_end()).unwrap();
    let encoded =
        decdn_bao_range::encode_verified_range(root, &aligned, &plaintext[s..e], outboard).unwrap();
    (
        iroh_blobs::Hash::from_bytes(root),
        aligned.chunk_ranges().clone(),
        encoded,
    )
}

/// A blob of two discovery blocks: block 0 is 64 MiB, block 1 is three groups.
struct TwoBlockBlob {
    root: [u8; 32],
    plaintext: Vec<u8>,
    outboard: bytes::Bytes,
    total: u64,
}

impl TwoBlockBlob {
    fn new() -> Self {
        let total = decdn_protocol::DISCOVERY_BLOCK_BYTES + 3 * decdn_bao_range::CHUNK_GROUP_BYTES;
        let (root, plaintext, outboard) = synth_blob(usize::try_from(total).unwrap(), 0);
        Self {
            root,
            plaintext,
            outboard,
            total,
        }
    }

    const fn hash(&self) -> iroh_blobs::Hash {
        iroh_blobs::Hash::from_bytes(self.root)
    }

    /// Admit `[off, off + len)` of the blob into `cache`, keeping the blob's
    /// size proof first as a pull-through keeps its upstream's: a node
    /// advertises no coverage it cannot size under a proof.
    async fn admit(&self, cache: &decdn_cache::CacheEngine, off: u64, len: u64) {
        let proof = decdn_bao_range::encode_outboard(self.plaintext.as_slice(), self.total)
            .unwrap()
            .size_proof;
        assert!(cache.keep_size_proof(self.hash(), self.total, &proof).await);
        let (hash, ranges, bao) = bao_for(
            self.root,
            &self.plaintext,
            self.outboard.clone(),
            off,
            len,
            self.total,
        );
        cache.admit_bao(hash, ranges, bao).await.unwrap();
    }
}

/// A publisher running the real `run_republish` loop against a real
/// `CacheEngine`, fed by the cache's own `subscribe_inserts`, with one participating
/// DHT server as its only peer.
struct Publisher {
    server: TestServer,
    ep: Endpoint,
    holder: NodeId,
    cache: decdn_cache::CacheEngine,
    scheduler: Arc<decdn_node::dht::RepublishScheduler>,
    attestations: Arc<decdn_node::attestations::Attestations>,
    stop: tokio_util::sync::CancellationToken,
    task: tokio::task::JoinHandle<()>,
    _cache_dir: tempfile::TempDir,
}

impl Publisher {
    /// Start the loop. `seed` runs against the scheduler before the loop sees
    /// any event, the way the runtime seeds it at bring-up.
    async fn start(
        seed: impl FnOnce(&decdn_cache::CacheEngine, &decdn_node::dht::RepublishScheduler),
    ) -> anyhow::Result<Self> {
        use decdn_node::dht::{RepublishScheduler, publish::run_republish};

        let sk = fresh_key();
        let id = sk.public();
        let holder = NodeId::from_bytes(*id.as_bytes());
        let server = spin_up_server(HashSet::from([*id.as_bytes()])).await?;
        let (ep, _) = local_endpoint(sk, vec![]).await?;
        let routing = Arc::new(Mutex::new(RoutingTable::new(holder)));
        routing
            .lock()
            .unwrap()
            .insert(NodeId::from_bytes(*server.id.as_bytes()));
        // Loopback tests disable discovery; one `FindNode` resolves the path.
        let target = EndpointAddr::new(server.id).with_ip_addr(server.addr);
        let _ = client::find_node(
            &dht_conns(&ep),
            target,
            NodeId::from_bytes(*server.id.as_bytes()),
            holder,
        )
        .await?;

        let cache_dir = tempfile::tempdir()?;
        let cache = decdn_cache::CacheEngine::open(cache_dir.path(), vec![], 16).await?;
        let scheduler = Arc::new(RepublishScheduler::new());
        let inserts = cache.subscribe_inserts();
        seed(&cache, &scheduler);
        let attestations = test_support::self_signing();
        let stop = tokio_util::sync::CancellationToken::new();
        let task = tokio::spawn(run_republish(
            dht_conns(&ep),
            id,
            routing,
            Arc::new(ConfigParticipatingSet::new(HashSet::from([
                NodeId::from_bytes(*server.id.as_bytes()),
                holder,
            ]))),
            Arc::clone(&scheduler),
            cache.clone(),
            Arc::clone(&attestations),
            true,
            Arc::new(Metrics::new()),
            inserts,
            stop.clone(),
        ));
        Ok(Self {
            server,
            ep,
            holder,
            cache,
            scheduler,
            attestations,
            stop,
            task,
            _cache_dir: cache_dir,
        })
    }

    /// Hold a live attestation for `hash`, as a relay does once it pulls it.
    fn attest(&self, hash: iroh_blobs::Hash) {
        assert!(
            self.attestations
                .keep(*hash.as_bytes(), test_support::attest(*hash.as_bytes()))
        );
    }

    /// This publisher's coverage for `hash` at the server, once a record lands.
    fn coverage_at_server(&self, hash: iroh_blobs::Hash) -> Option<Coverage> {
        let now_us = u64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_micros(),
        )
        .unwrap();
        let mut records = self.server.records.lock().unwrap();
        records
            .providers_at(
                &ContentHash::from_bytes(*hash.as_bytes()),
                now_us,
                |_, _| true,
            )
            .into_iter()
            .find(|p| p.node == self.holder)
            .map(|p| p.coverage)
    }

    /// Poll for `hash`'s record at the server for up to 10 s.
    async fn await_record(&self, hash: iroh_blobs::Hash) -> Option<Coverage> {
        for _ in 0..200 {
            if let Some(coverage) = self.coverage_at_server(hash) {
                return Some(coverage);
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        None
    }

    /// Poll for up to 10 s until the scheduler marks `hash` announced: the
    /// server's record lands before the publisher reads the ack.
    async fn await_announced(&self, hash: iroh_blobs::Hash) {
        let content = ContentHash::from_bytes(*hash.as_bytes());
        for _ in 0..200 {
            if self.scheduler.is_announced(&content) {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        panic!("an accepted record must mark its hash announced");
    }

    /// Admit a whole small blob and wait for its record. The loop handles
    /// events in order, so a hash an earlier event put first is in the same
    /// batch as this one or in an earlier batch.
    async fn barrier(&self) {
        let total = 4 * decdn_bao_range::CHUNK_GROUP_BYTES;
        let (root, plaintext, outboard) = synth_blob(usize::try_from(total).unwrap(), 1);
        let (hash, ranges, bao) = bao_for(root, &plaintext, outboard, 0, total, total);
        self.attest(hash);
        self.cache.admit_bao(hash, ranges, bao).await.unwrap();
        assert!(
            self.await_record(hash).await.is_some(),
            "the barrier blob's record must land"
        );
    }

    async fn stop(self) {
        self.stop.cancel();
        let _ = self.task.await;
        self.ep.close().await;
        self.server.endpoint.close().await;
        self.server.accept_task.abort();
    }
}

/// #2186: a node that fills a blob only through ranged admits must publish a
/// provider record once it verifies the first 64 MiB block
/// (ADR 022 § Range-keyed partial-holder discovery), and must not re-publish on every later block.
///
/// Drives the real chain — `CacheEngine::admit_bao` → `subscribe_inserts` →
/// `run_republish` → `BatchStore` → the server's `RecordStore` — with no pull-through
/// anywhere, which is the shape of a serve-miss-only node.
#[tokio::test(flavor = "multi_thread")]
async fn run_republish_publishes_a_ranged_partial_once_its_first_block_verifies()
-> anyhow::Result<()> {
    let p = Publisher::start(|_, _| {}).await?;
    let blob = TwoBlockBlob::new();
    p.attest(blob.hash());
    let block = decdn_protocol::DISCOVERY_BLOCK_BYTES;

    blob.admit(&p.cache, 0, block).await;
    let coverage = p
        .await_record(blob.hash())
        .await
        .expect("a ranged admit that verifies block 0 must publish a provider record");
    assert!(coverage.covers(0), "the record advertises block 0");
    assert!(!coverage.covers(1), "block 1 is not held yet");
    p.await_announced(blob.hash()).await;

    // Completing block 1 announces the hash again. It was already published,
    // so no second record goes out: the wider coverage waits for its due time.
    blob.admit(&p.cache, block, blob.total - block).await;
    assert!(p.cache.coverage(blob.hash()).await?.covers(1));
    p.barrier().await;
    assert!(
        !p.coverage_at_server(blob.hash()).unwrap().covers(1),
        "a hash already published must not publish again on a later block"
    );

    p.stop().await;
    Ok(())
}

/// A partial seeded at bring-up before it covered any block has published
/// nothing, so the block it completes later must publish at once rather than
/// wait out its cold-start due time.
#[tokio::test(flavor = "multi_thread")]
async fn run_republish_publishes_a_seeded_partial_when_its_first_block_verifies()
-> anyhow::Result<()> {
    let blob = TwoBlockBlob::new();
    let group = decdn_bao_range::CHUNK_GROUP_BYTES;
    let seeded = ContentHash::from_bytes(*blob.hash().as_bytes());
    let p = Publisher::start(|_, scheduler| {
        assert_eq!(scheduler.seed_cold_start([seeded]), 1);
    })
    .await?;
    p.attest(blob.hash());
    // One group first, so the store holds a partial with no whole block —
    // the shape a restart finds mid-fill.
    blob.admit(&p.cache, 0, group).await;
    assert!(p.cache.coverage(blob.hash()).await?.is_empty());

    blob.admit(
        &p.cache,
        group,
        decdn_protocol::DISCOVERY_BLOCK_BYTES - group,
    )
    .await;

    let coverage = p
        .await_record(blob.hash())
        .await
        .expect("a seeded partial must publish when its first block verifies");
    assert!(coverage.covers(0));
    p.stop().await;
    Ok(())
}
