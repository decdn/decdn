//! Two-endpoint loopback tests for `cdn/dht/v1` (ADR 022, #320).
//!
//! Spawns a server endpoint running the DHT handler, connects a client
//! over iroh on localhost, exchanges messages, and verifies the
//! responses. Covers:
//!
//! - `FindNode` round-trip + routing-table refresh of the authenticated
//!   peer + the routing-table poisoning regression guard.
//! - `FindValue` against an empty store (no providers + closer-nodes
//!   only).
//! - `Store` admission: holder/peer mismatch rejection, non-participating
//!   rejection, and the full Store → `FindValue` round-trip for a participating
//!   publisher.
//! - ADR 013 application error codes on malformed / unsupported /
//!   rate-limited streams (the `adr_013_error_codes` submodule).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]

use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::sync::Arc;
use std::sync::Mutex;

use decdn_common::config::ResolvedSecurity;
use decdn_node::dht::attestation::test_support;
use decdn_node::dht::routing::RoutingTable;
use decdn_node::dht::{
    DhtRateLimiter, ParticipatingSet, RecordStore, RecordStoreConfig,
    rate_limit::DhtRateLimitConfig,
};
use decdn_node::dispatch::ConnectionLimiter;
use decdn_node::handlers::dht::DhtHandler;
use decdn_node::metrics::Metrics;
use decdn_protocol::{
    ALPN_DHT, ContentHash, Coverage, NodeId, decode_message, dht as wire, encode_message,
    read_frame, write_frame,
};
use iroh::protocol::ProtocolHandler;
use iroh::{Endpoint, EndpointAddr, RelayMode, SecretKey, endpoint::presets};
mod support;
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

/// `ParticipatingSet` test stub: every `is_active` returns `true`. The
/// `active_nodes` / `len` overrides are intentionally NOT enumerable —
/// no real test consumer of this helper iterates the set, and faking
/// an infinite or empty list would lie either way. Tests that *do*
/// need a concrete active set use the production `ConfigParticipatingSet`
/// with an explicit `HashSet`.
#[derive(Debug)]
struct AllParticipating;

impl AllParticipating {
    const fn new() -> Self {
        Self
    }
}

impl ParticipatingSet for AllParticipating {
    fn is_active(&self, _: &NodeId) -> bool {
        true
    }
    /// Returns empty — this helper is not enumerable. Any code that
    /// reads `active_nodes()` from `AllParticipating` is using the wrong
    /// helper for its test; switch to `ConfigParticipatingSet` with a real
    /// `HashSet` of peers instead.
    fn active_nodes(&self) -> Vec<NodeId> {
        Vec::new()
    }
    /// Returns 0 to stay consistent with [`Self::active_nodes`]. A
    /// previous version returned `usize::MAX` to convey "this
    /// effectively admits everyone", but the two views (set length vs.
    /// set contents) MUST agree per the [`ParticipatingSet`] trait contract.
    fn len(&self) -> usize {
        0
    }
}

fn empty_record_store() -> Arc<Mutex<RecordStore>> {
    Arc::new(Mutex::new(RecordStore::new(RecordStoreConfig::default())))
}

/// A batch entry for `hash` with one full block and a valid attestation.
fn entry(hash: [u8; 32]) -> (ContentHash, Coverage, wire::OriginAttestation) {
    (
        ContentHash::from_bytes(hash),
        Coverage::full(1),
        test_support::attest(hash),
    )
}

const fn permissive_dht_rate_config() -> DhtRateLimitConfig {
    DhtRateLimitConfig {
        per_peer_rate_per_sec: 1e6,
        per_peer_burst: u32::MAX,
        global_rate_per_sec: 1e6,
        global_burst: u32::MAX,
        max_tracked_per_peer: 4096,
    }
}

fn permissive_dht_rate_limiter(metrics: &Arc<Metrics>) -> Arc<DhtRateLimiter> {
    Arc::new(DhtRateLimiter::new(
        &permissive_dht_rate_config(),
        Arc::clone(metrics),
    ))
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

#[tokio::test(flavor = "multi_thread")]
async fn find_node_returns_closer_peers_from_routing_table() -> anyhow::Result<()> {
    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);
    let rate_limiter = permissive_dht_rate_limiter(&metrics);

    // Seed the server's routing table with three fake peers so the
    // response carries something verifiable. The handler is constructed
    // via `with_routing` so we get a shared `Arc<Mutex<RoutingTable>>`
    // for the seeding step.
    let routing = Arc::new(Mutex::new(RoutingTable::new(NodeId::from_bytes(
        *server_id.as_bytes(),
    ))));
    let seeded_peers: Vec<[u8; 32]> = (1u8..=3).map(|i| [i; 32]).collect();
    {
        let mut t = routing.lock().expect("routing lock poisoned");
        for p in &seeded_peers {
            t.insert(NodeId::from_bytes(*p));
        }
    }

    let handler = Arc::new(DhtHandler::with_routing(
        server_id,
        Arc::clone(&routing),
        rate_limiter,
        limiter,
        Arc::clone(&metrics),
        Arc::new(AllParticipating::new()),
        test_support::verifier(),
        empty_record_store(),
    ));

    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_DHT.to_vec()]).await?;

    let server_ep_bg = server_ep.clone();
    let accept_task = tokio::spawn(async move {
        if let Some(incoming) = server_ep_bg.accept().await {
            let connecting = incoming
                .accept()
                .map_err(|e| anyhow::anyhow!("accept: {e}"))?;
            let conn = connecting
                .await
                .map_err(|e| anyhow::anyhow!("handshake: {e}"))?;
            handler
                .accept(conn)
                .await
                .map_err(|e| anyhow::anyhow!("{e}"))?;
        }
        Ok::<_, anyhow::Error>(())
    });

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let client_id = client_ep.id();
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);

    let conn = client_ep
        .connect(target, ALPN_DHT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;

    let (mut send, mut recv) = conn
        .open_bi()
        .await
        .map_err(|e| anyhow::anyhow!("open_bi: {e}"))?;

    // Target = one of the seeded peers, so it should appear in the
    // response along with the rest of the table.
    let req = wire::FindNodeRequest {
        target: NodeId::from_bytes([1u8; 32]),
        requester: NodeId::from_bytes(*client_id.as_bytes()),
    };
    let payload = encode_message(&wire::DhtMessage::FindNode(req))?;
    write_frame(&mut send, &payload)
        .await
        .map_err(|e| anyhow::anyhow!("write: {e}"))?;
    send.finish().map_err(|e| anyhow::anyhow!("finish: {e}"))?;

    let frame = read_frame(&mut recv, decdn_protocol::MAX_DHT_FRAME)
        .await
        .map_err(|e| anyhow::anyhow!("read: {e}"))?;
    let (msg, _rest) = decode_message::<wire::DhtMessage>(&frame)?;
    let resp = match msg {
        wire::DhtMessage::FindNodeResponse(r) => r,
        other => anyhow::bail!("expected FindNodeResponse, got {other:?}"),
    };

    assert_eq!(resp.target, req.target, "target echoed");
    assert!(
        !resp.closer_nodes.is_empty(),
        "responder seeded with 3 peers must return at least one"
    );
    assert!(
        resp.closer_nodes
            .as_slice()
            .contains(&NodeId::from_bytes([1u8; 32])),
        "the exact target NodeId is one of the seeded peers and should appear"
    );
    // Routing table should not include the server's own id.
    let server_node_id = NodeId::from_bytes(*server_id.as_bytes());
    assert!(
        !resp.closer_nodes.as_slice().contains(&server_node_id),
        "responder must not list itself"
    );

    // The handler should have refreshed the requester (the client) into
    // its routing table after admitting the request. Verify by reading
    // the table directly (we have the Arc).
    {
        let t = routing.lock().expect("routing lock poisoned");
        assert!(
            t.contains(&NodeId::from_bytes(*client_id.as_bytes())),
            "client's NodeId must be in the responder's routing table after a successful FindNode"
        );
    }

    conn.close(0u32.into(), b"bye");
    shutdown([], [&client_ep]).await?;
    support::reap("accept", accept_task).await??;
    shutdown([], [&server_ep]).await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn find_value_with_empty_store_returns_no_providers_but_closer_nodes() -> anyhow::Result<()> {
    // Empty record store ⇒ no providers in the response, but the
    // responder still surfaces its K-closest peers from the routing
    // table so the requester can continue iterative lookup (ADR 022
    // §FIND_VALUE Flow). This is the steady-state behaviour when a
    // hash hasn't been stored at this responder yet — distinct from
    // the previous PR's hand-coded placeholder behaviour, which
    // returned the same shape but bypassed the record store entirely.
    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);
    let rate_limiter = permissive_dht_rate_limiter(&metrics);

    let routing = Arc::new(Mutex::new(RoutingTable::new(NodeId::from_bytes(
        *server_id.as_bytes(),
    ))));
    {
        let mut t = routing.lock().expect("routing lock poisoned");
        t.insert(NodeId::from_bytes([0x42u8; 32]));
    }

    let handler = Arc::new(DhtHandler::with_routing(
        server_id,
        routing,
        rate_limiter,
        limiter,
        Arc::clone(&metrics),
        Arc::new(AllParticipating::new()),
        test_support::verifier(),
        empty_record_store(),
    ));
    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_DHT.to_vec()]).await?;
    let server_ep_bg = server_ep.clone();
    let accept_task = tokio::spawn(async move {
        if let Some(incoming) = server_ep_bg.accept().await {
            let connecting = incoming
                .accept()
                .map_err(|e| anyhow::anyhow!("accept: {e}"))?;
            let conn = connecting
                .await
                .map_err(|e| anyhow::anyhow!("handshake: {e}"))?;
            handler
                .accept(conn)
                .await
                .map_err(|e| anyhow::anyhow!("{e}"))?;
        }
        Ok::<_, anyhow::Error>(())
    });
    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);
    let conn = client_ep
        .connect(target, ALPN_DHT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let (mut send, mut recv) = conn
        .open_bi()
        .await
        .map_err(|e| anyhow::anyhow!("open_bi: {e}"))?;
    let req = wire::FindValueRequest {
        hash: ContentHash::from_bytes([0x99u8; 32]),
        requester: NodeId::from_bytes(*client_ep.id().as_bytes()),
    };
    let payload = encode_message(&wire::DhtMessage::FindValue(req))?;
    write_frame(&mut send, &payload).await?;
    send.finish()?;
    let frame = read_frame(&mut recv, decdn_protocol::MAX_DHT_FRAME).await?;
    let (msg, _) = decode_message::<wire::DhtMessage>(&frame)?;
    let resp = match msg {
        wire::DhtMessage::FindValueResponse(r) => r,
        other => anyhow::bail!("expected FindValueResponse, got {other:?}"),
    };
    assert_eq!(resp.hash, req.hash);
    assert!(
        resp.providers.is_empty(),
        "FindValue for a hash nobody stored returns no providers"
    );
    assert!(
        resp.closer_nodes
            .iter()
            .any(|n| n == &NodeId::from_bytes([0x42u8; 32])),
        "seeded peer must appear in closer_nodes"
    );

    conn.close(0u32.into(), b"bye");
    shutdown([], [&client_ep]).await?;
    support::reap("accept", accept_task).await??;
    shutdown([], [&server_ep]).await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn find_node_does_not_insert_attacker_supplied_requester() -> anyhow::Result<()> {
    // Regression guard for the routing-table poisoning hole flagged in
    // PR #643 review: the handler must NOT trust the unauthenticated
    // `req.requester` wire field. An authenticated peer A sending
    // `FindNode { requester: B }` for an arbitrary B must NOT cause B to
    // be inserted into the responder's routing table — only A's
    // QUIC-authenticated NodeId is honest enough to insert.
    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);
    let rate_limiter = permissive_dht_rate_limiter(&metrics);
    let routing = Arc::new(Mutex::new(RoutingTable::new(NodeId::from_bytes(
        *server_id.as_bytes(),
    ))));
    let handler = Arc::new(DhtHandler::with_routing(
        server_id,
        Arc::clone(&routing),
        rate_limiter,
        limiter,
        Arc::clone(&metrics),
        Arc::new(AllParticipating::new()),
        test_support::verifier(),
        empty_record_store(),
    ));

    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_DHT.to_vec()]).await?;
    let server_ep_bg = server_ep.clone();
    let accept_task = tokio::spawn(async move {
        if let Some(incoming) = server_ep_bg.accept().await {
            let connecting = incoming
                .accept()
                .map_err(|e| anyhow::anyhow!("accept: {e}"))?;
            let conn = connecting
                .await
                .map_err(|e| anyhow::anyhow!("handshake: {e}"))?;
            handler
                .accept(conn)
                .await
                .map_err(|e| anyhow::anyhow!("{e}"))?;
        }
        Ok::<_, anyhow::Error>(())
    });

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let client_id = client_ep.id();
    let attacker_id: [u8; 32] = [0xEE; 32];

    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);
    let conn = client_ep
        .connect(target, ALPN_DHT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let (mut send, mut recv) = conn
        .open_bi()
        .await
        .map_err(|e| anyhow::anyhow!("open_bi: {e}"))?;

    // Authenticated client A sends a FindNode whose `requester` claims to
    // be the unrelated `attacker_id`.
    let req = wire::FindNodeRequest {
        target: NodeId::from_bytes([0x12; 32]),
        requester: NodeId::from_bytes(attacker_id),
    };
    let payload = encode_message(&wire::DhtMessage::FindNode(req))?;
    write_frame(&mut send, &payload).await?;
    send.finish()?;
    let frame = read_frame(&mut recv, decdn_protocol::MAX_DHT_FRAME).await?;
    let (_msg, _) = decode_message::<wire::DhtMessage>(&frame)?;

    conn.close(0u32.into(), b"bye");
    shutdown([], [&client_ep]).await?;
    support::reap("accept", accept_task).await??;
    shutdown([], [&server_ep]).await?;

    let t = routing.lock().expect("routing lock poisoned");
    assert!(
        t.contains(&NodeId::from_bytes(*client_id.as_bytes())),
        "authenticated client must be inserted by the connection-level refresh"
    );
    assert!(
        !t.contains(&NodeId::from_bytes(attacker_id)),
        "attacker-supplied req.requester must NOT be inserted (routing-table poisoning guard)"
    );
    Ok(())
}

// ADR 013 error-code mapping verification — three loopback tests that send
// a deliberately malformed/unsupported request and assert the server
// closes the stream with the expected QUIC application error code. The
// codes themselves are protocol-wide constants in
// `crates/protocol/src/lib.rs`; the mapping for `cdn/dht/v1` lives in `handlers/dht.rs::frame_err_code`
// + `read_dht_request`.

mod adr_013_error_codes {
    use super::*;
    use decdn_protocol::APP_ERR_RATE_LIMITED;
    use iroh::endpoint::{ConnectionError, ReadError, ReadToEndError, VarInt};

    const APP_ERR_UNSUPPORTED_MESSAGE: u32 = 0x01;
    const APP_ERR_MESSAGE_TOO_LARGE: u32 = 0x02;
    const APP_ERR_MALFORMED_MESSAGE: u32 = 0x03;

    /// Spin up a permissive DHT server, return its address + a join handle
    /// for the accept task. The handle is expected to `Err` once the
    /// server rejects the client's input — that signals the right app
    /// error code was emitted at the server side.
    async fn spin_up_dht_server() -> anyhow::Result<(
        Endpoint,
        std::net::SocketAddr,
        iroh::PublicKey,
        tokio::task::JoinHandle<anyhow::Result<()>>,
    )> {
        let server_sk = fresh_key();
        let server_id = server_sk.public();
        let metrics = Arc::new(Metrics::new());
        let limiter = permissive_limiter(&metrics);
        let rate_limiter = permissive_dht_rate_limiter(&metrics);
        let routing = Arc::new(Mutex::new(RoutingTable::new(NodeId::from_bytes(
            *server_id.as_bytes(),
        ))));
        let handler = Arc::new(DhtHandler::with_routing(
            server_id,
            routing,
            rate_limiter,
            limiter,
            metrics,
            Arc::new(AllParticipating::new()),
            test_support::verifier(),
            empty_record_store(),
        ));
        let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_DHT.to_vec()]).await?;
        let server_ep_bg = server_ep.clone();
        let accept_task = tokio::spawn(async move {
            if let Some(incoming) = server_ep_bg.accept().await {
                let connecting = incoming
                    .accept()
                    .map_err(|e| anyhow::anyhow!("accept: {e}"))?;
                let conn = connecting
                    .await
                    .map_err(|e| anyhow::anyhow!("handshake: {e}"))?;
                handler
                    .accept(conn)
                    .await
                    .map_err(|e| anyhow::anyhow!("{e}"))?;
            }
            Ok::<_, anyhow::Error>(())
        });
        Ok((server_ep, server_addr, server_id, accept_task))
    }

    /// Assert that a `read_to_end` on the client's `recv` stream surfaces
    /// `expected_code` as either a stream reset or a connection close
    /// with that ADR 013 app error code.
    fn assert_close_code(result: Result<Vec<u8>, ReadToEndError>, expected_code: u32) {
        let expected = VarInt::from_u32(expected_code);
        match result {
            Err(ReadToEndError::Read(ReadError::Reset(code))) if code == expected => {}
            Err(ReadToEndError::Read(ReadError::ConnectionLost(
                ConnectionError::ApplicationClosed(close),
            ))) if close.error_code == expected => {}
            other => panic!(
                "expected close code {expected_code:#x} (RESET or ApplicationClosed), got {other:?}"
            ),
        }
    }

    /// A DHT response announced past [`decdn_protocol::MAX_DHT_FRAME`] fails the
    /// requester's lookup on its length prefix alone (ADR 013 § Wire Framing).
    /// The node queries peers it cannot trust, so it must not buffer toward the
    /// announced length or wait out `DHT_CLIENT_TIMEOUT` for it.
    #[tokio::test(flavor = "multi_thread")]
    async fn client_refuses_an_oversized_response_on_its_prefix() -> anyhow::Result<()> {
        let server_sk = fresh_key();
        let server_id = server_sk.public();
        let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_DHT.to_vec()]).await?;
        let responder =
            support::spawn_oversized_responder(server_ep.clone(), decdn_protocol::MAX_DHT_FRAME);
        let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
        let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);

        let started = std::time::Instant::now();
        let result = decdn_node::dht::client::find_value(
            &support::dht_conns(&client_ep),
            target,
            ContentHash::from_bytes([0x11; 32]),
            NodeId::from_bytes(*client_ep.id().as_bytes()),
        )
        .await;
        let Err(err) = result else {
            anyhow::bail!("an oversized response must fail the lookup");
        };
        anyhow::ensure!(
            started.elapsed() < decdn_node::dht::client::DHT_CLIENT_TIMEOUT / 2,
            "the lookup waited {:?} on an oversized response",
            started.elapsed()
        );
        anyhow::ensure!(
            format!("{err:#}").contains("exceeds the frame ceiling"),
            "an oversized response must fail on the frame ceiling, got: {err:#}"
        );
        shutdown([responder], [&client_ep, &server_ep]).await?;
        Ok(())
    }

    /// A peer that never answers the QUIC handshake fails the exchange at
    /// `DHT_DIAL_TIMEOUT` with a bare `DialTimeout` naming it, not at the
    /// whole-exchange `DHT_CLIENT_TIMEOUT` (#2532). The peer's socket is
    /// closed before the dial, so the handshake goes to an address nothing
    /// listens on, which is what a participating peer that is offline looks like
    /// through the registry mirror.
    #[tokio::test(flavor = "multi_thread")]
    async fn client_fails_an_unanswered_dial_at_the_dial_timeout() -> anyhow::Result<()> {
        let dead_sk = fresh_key();
        let dead_id = dead_sk.public();
        let (dead_ep, dead_addr) = local_endpoint(dead_sk, vec![ALPN_DHT.to_vec()]).await?;
        dead_ep.close().await;
        let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
        let target = EndpointAddr::new(dead_id).with_ip_addr(dead_addr);

        let started = std::time::Instant::now();
        let result = decdn_node::dht::client::find_value(
            &support::dht_conns(&client_ep),
            target,
            ContentHash::from_bytes([0x11; 32]),
            NodeId::from_bytes(*client_ep.id().as_bytes()),
        )
        .await;
        let elapsed = started.elapsed();
        let Err(err) = result else {
            anyhow::bail!("a dial of a closed peer must fail");
        };
        let Some(timeout) = err.downcast_ref::<decdn_node::dht::client::DialTimeout>() else {
            anyhow::bail!("the failure must be a bare DialTimeout, got: {err:#}");
        };
        anyhow::ensure!(
            timeout.peer == NodeId::from_bytes(*dead_id.as_bytes()),
            "the DialTimeout names the peer that did not answer"
        );
        anyhow::ensure!(
            elapsed >= decdn_node::dht::client::DHT_DIAL_TIMEOUT
                && elapsed < decdn_node::dht::client::DHT_CLIENT_TIMEOUT / 2,
            "the dial must fail at the dial budget, not the exchange budget: {elapsed:?}"
        );
        shutdown([], [&client_ep]).await?;
        Ok(())
    }

    /// A request frame announced past [`decdn_protocol::MAX_DHT_FRAME`] →
    /// `APP_ERR_MESSAGE_TOO_LARGE` (0x02), refused on the length prefix alone
    /// (ADR 013 § Wire Framing). The client writes the prefix and a few body
    /// bytes, then stalls with its send side open: the server must not wait for
    /// the announced payload.
    #[tokio::test(flavor = "multi_thread")]
    async fn oversized_frame_returns_message_too_large_code() -> anyhow::Result<()> {
        let (server_ep, server_addr, server_id, accept_task) = spin_up_dht_server().await?;
        let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
        let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);
        let conn = client_ep
            .connect(target, ALPN_DHT)
            .await
            .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
        let (mut send, mut recv) = conn
            .open_bi()
            .await
            .map_err(|e| anyhow::anyhow!("open_bi: {e}"))?;
        let mut bytes = support::frame_len_prefix(decdn_protocol::MAX_DHT_FRAME + 1);
        bytes.extend_from_slice(&[0u8; 512]);
        send.write_all(&bytes).await?;
        let r = tokio::time::timeout(std::time::Duration::from_secs(10), recv.read_to_end(64))
            .await
            .map_err(|_| anyhow::anyhow!("the server waited on an oversized frame"))?;
        assert_close_code(r, APP_ERR_MESSAGE_TOO_LARGE);
        conn.close(0u32.into(), b"bye");
        shutdown([], [&client_ep]).await?;
        let _ = support::reap("accept", accept_task).await;
        shutdown([], [&server_ep]).await?;
        Ok(())
    }

    /// Malformed postcard body under a *known* discriminant →
    /// `APP_ERR_MALFORMED_MESSAGE` (0x03). Distinct from an unknown
    /// discriminant, which is `UNSUPPORTED_MESSAGE` (see
    /// `unknown_discriminant_returns_unsupported_message_code`).
    #[tokio::test(flavor = "multi_thread")]
    async fn malformed_frame_returns_malformed_message_code() -> anyhow::Result<()> {
        let (server_ep, server_addr, server_id, accept_task) = spin_up_dht_server().await?;
        let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
        let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);
        let conn = client_ep
            .connect(target, ALPN_DHT)
            .await
            .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
        let (mut send, mut recv) = conn
            .open_bi()
            .await
            .map_err(|e| anyhow::anyhow!("open_bi: {e}"))?;
        // Discriminant 0x00 is `FindValue`, a known variant, but its body
        // (`hash` + `requester`, 64 fixed bytes) is truncated to 3 bytes —
        // postcard hits end-of-input mid-struct. A genuine parse fault, so
        // the ADR 013 code is MALFORMED, not UNSUPPORTED.
        let truncated = [0x00u8, 0x01, 0x02];
        write_frame(&mut send, &truncated).await?;
        send.finish()?;
        let r = recv.read_to_end(64).await;
        assert_close_code(r, APP_ERR_MALFORMED_MESSAGE);
        conn.close(0u32.into(), b"bye");
        shutdown([], [&client_ep]).await?;
        // The server task is expected to surface the rejection as an Err.
        let _ = support::reap("accept", accept_task).await;
        shutdown([], [&server_ep]).await?;
        Ok(())
    }

    /// Unknown enum discriminant → `APP_ERR_UNSUPPORTED_MESSAGE` (0x01), NOT
    /// `MALFORMED_MESSAGE`. ADR 013 §Application Error Codes: a frame naming a
    /// variant this build does not know is the Tier-2 graceful-evolution
    /// signal, distinct from a genuine parse fault.
    #[tokio::test(flavor = "multi_thread")]
    async fn unknown_discriminant_returns_unsupported_message_code() -> anyhow::Result<()> {
        let (server_ep, server_addr, server_id, accept_task) = spin_up_dht_server().await?;
        let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
        let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);
        let conn = client_ep
            .connect(target, ALPN_DHT)
            .await
            .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
        let (mut send, mut recv) = conn
            .open_bi()
            .await
            .map_err(|e| anyhow::anyhow!("open_bi: {e}"))?;
        // Discriminant 0x55 (85) is far past DhtMessage's 8 declared variants —
        // an unknown variant. The trailing bytes are irrelevant.
        let unknown = [0x55u8, 0x00, 0x00, 0x00];
        write_frame(&mut send, &unknown).await?;
        send.finish()?;
        let r = recv.read_to_end(64).await;
        assert_close_code(r, APP_ERR_UNSUPPORTED_MESSAGE);
        conn.close(0u32.into(), b"bye");
        shutdown([], [&client_ep]).await?;
        // The server task is expected to surface the rejection as an Err, and it
        // ends on its own once the client's connection closes — so it is joined
        // here rather than aborted by `shutdown`.
        let _ = support::reap("accept", accept_task).await;
        shutdown([], [&server_ep]).await?;
        Ok(())
    }

    /// Response variant on the server stream → `APP_ERR_UNSUPPORTED_MESSAGE` (0x01).
    #[tokio::test(flavor = "multi_thread")]
    async fn response_on_server_stream_returns_unsupported_code() -> anyhow::Result<()> {
        let (server_ep, server_addr, server_id, accept_task) = spin_up_dht_server().await?;
        let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
        let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);
        let conn = client_ep
            .connect(target, ALPN_DHT)
            .await
            .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
        let (mut send, mut recv) = conn
            .open_bi()
            .await
            .map_err(|e| anyhow::anyhow!("open_bi: {e}"))?;
        // FindNodeResponse is a response variant; the handler rejects it.
        let resp = wire::DhtMessage::FindNodeResponse(wire::FindNodeResponse {
            target: NodeId::from_bytes([0u8; 32]),
            closer_nodes: wire::CloserNodes::default(),
        });
        let payload = encode_message(&resp)?;
        write_frame(&mut send, &payload).await?;
        send.finish()?;
        let r = recv.read_to_end(64).await;
        assert_close_code(r, APP_ERR_UNSUPPORTED_MESSAGE);
        conn.close(0u32.into(), b"bye");
        shutdown([], [&client_ep]).await?;
        // The server task is expected to surface the rejection as an Err, and it
        // ends on its own once the client's connection closes — so it is joined
        // here rather than aborted by `shutdown`.
        let _ = support::reap("accept", accept_task).await;
        shutdown([], [&server_ep]).await?;
        Ok(())
    }

    /// `BatchStore` whose batch-level `holder` does not equal the
    /// authenticated QUIC `NodeId` → `APP_ERR_MALFORMED_MESSAGE` (0x03),
    /// stream-close-without-ack. Per ADR 022 §Batch token accounting
    /// step 2 the receiver rejects the **entire** batch with
    /// `MALFORMED_MESSAGE` on a holder mismatch (distinct from the
    /// per-hash `Store` path, which acks `accepted: false`): a batch
    /// claiming an identity the connection cannot prove is malformed.
    /// `spin_up_dht_server` uses `AllParticipating`, so the participation filter would
    /// pass — the holder check is what fires.
    #[tokio::test(flavor = "multi_thread")]
    async fn batch_store_holder_mismatch_returns_malformed_code() -> anyhow::Result<()> {
        let (server_ep, server_addr, server_id, accept_task) = spin_up_dht_server().await?;
        let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
        let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);
        let conn = client_ep
            .connect(target, ALPN_DHT)
            .await
            .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
        let (mut send, mut recv) = conn
            .open_bi()
            .await
            .map_err(|e| anyhow::anyhow!("open_bi: {e}"))?;
        let req = wire::DhtMessage::BatchStore(wire::BatchStoreRequest {
            entries: vec![
                entry([0x01u8; 32]),
                entry([0x02u8; 32]),
                entry([0x03u8; 32]),
            ],
            // Claim a holder that is NOT the authenticated client id.
            holder: NodeId::from_bytes([0xAB; 32]),
        });
        let payload = encode_message(&req)?;
        write_frame(&mut send, &payload).await?;
        send.finish()?;
        let r = recv.read_to_end(64).await;
        assert_close_code(r, APP_ERR_MALFORMED_MESSAGE);
        conn.close(0u32.into(), b"bye");
        shutdown([], [&client_ep]).await?;
        // The server task is expected to surface the rejection as an Err, and it
        // ends on its own once the client's connection closes — so it is joined
        // here rather than aborted by `shutdown`.
        let _ = support::reap("accept", accept_task).await;
        shutdown([], [&server_ep]).await?;
        Ok(())
    }

    /// A `BatchStore` carrying more than `MAX_BATCH_STORE_HASHES` (256)
    /// hashes → `APP_ERR_MALFORMED_MESSAGE` (0x03), stream-close-without-
    /// ack (ADR 022 §STORE Flow / AC 19). The oversize `hashes` vec is
    /// rejected at the wire-decode boundary
    /// (`deserialize_batch_hashes`), which `frame_err_code` maps to
    /// `MALFORMED_MESSAGE`. The publisher is expected to split the set,
    /// not back off.
    #[tokio::test(flavor = "multi_thread")]
    async fn batch_store_over_cap_returns_malformed_code() -> anyhow::Result<()> {
        let (server_ep, server_addr, server_id, accept_task) = spin_up_dht_server().await?;
        let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
        let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);
        let conn = client_ep
            .connect(target, ALPN_DHT)
            .await
            .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
        let (mut send, mut recv) = conn
            .open_bi()
            .await
            .map_err(|e| anyhow::anyhow!("open_bi: {e}"))?;
        // 257 hashes > the 256 wire cap.
        let req = wire::DhtMessage::BatchStore(wire::BatchStoreRequest {
            entries: vec![entry([0x07u8; 32]); decdn_protocol::dht::MAX_BATCH_STORE_HASHES + 1],
            holder: NodeId::from_bytes(*client_ep.id().as_bytes()),
        });
        let payload = encode_message(&req)?;
        write_frame(&mut send, &payload).await?;
        send.finish()?;
        let r = recv.read_to_end(64).await;
        assert_close_code(r, APP_ERR_MALFORMED_MESSAGE);
        conn.close(0u32.into(), b"bye");
        shutdown([], [&client_ep]).await?;
        // The server task is expected to surface the rejection as an Err, and it
        // ends on its own once the client's connection closes — so it is joined
        // here rather than aborted by `shutdown`.
        let _ = support::reap("accept", accept_task).await;
        shutdown([], [&server_ep]).await?;
        Ok(())
    }

    /// Rate-limit rejection → `APP_ERR_RATE_LIMITED` (0x10). Build a
    /// burst=1 limiter, send two requests on the same connection, assert
    /// the second stream is reset with the rate-limit code.
    #[tokio::test(flavor = "multi_thread")]
    async fn rate_limit_rejection_returns_rate_limited_code() -> anyhow::Result<()> {
        let server_sk = fresh_key();
        let server_id = server_sk.public();
        let metrics = Arc::new(Metrics::new());
        let limiter = permissive_limiter(&metrics);
        // burst=1 on global so the second request on the same connection
        // hits the cap; per-peer loose so we test the global
        // path.
        let rate_cfg = DhtRateLimitConfig {
            per_peer_rate_per_sec: 1e6,
            per_peer_burst: u32::MAX,
            global_rate_per_sec: 1.0,
            global_burst: 1,
            max_tracked_per_peer: 4096,
        };
        let rate_limiter = Arc::new(DhtRateLimiter::new(&rate_cfg, Arc::clone(&metrics)));
        let routing = Arc::new(Mutex::new(RoutingTable::new(NodeId::from_bytes(
            *server_id.as_bytes(),
        ))));
        let handler = Arc::new(DhtHandler::with_routing(
            server_id,
            routing,
            rate_limiter,
            limiter,
            metrics,
            Arc::new(AllParticipating::new()),
            test_support::verifier(),
            empty_record_store(),
        ));
        let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_DHT.to_vec()]).await?;
        let server_ep_bg = server_ep.clone();
        let accept_task = tokio::spawn(async move {
            if let Some(incoming) = server_ep_bg.accept().await {
                let connecting = incoming
                    .accept()
                    .map_err(|e| anyhow::anyhow!("accept: {e}"))?;
                let conn = connecting
                    .await
                    .map_err(|e| anyhow::anyhow!("handshake: {e}"))?;
                handler
                    .accept(conn)
                    .await
                    .map_err(|e| anyhow::anyhow!("{e}"))?;
            }
            Ok::<_, anyhow::Error>(())
        });

        let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
        let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);
        let conn = client_ep
            .connect(target, ALPN_DHT)
            .await
            .map_err(|e| anyhow::anyhow!("connect: {e}"))?;

        // First request consumes the global=1 bucket and must succeed.
        let (mut s1, mut r1) = conn
            .open_bi()
            .await
            .map_err(|e| anyhow::anyhow!("open_bi #1: {e}"))?;
        let req = wire::DhtMessage::FindNode(wire::FindNodeRequest {
            target: NodeId::from_bytes([0u8; 32]),
            requester: NodeId::from_bytes(*client_ep.id().as_bytes()),
        });
        let payload = encode_message(&req)?;
        write_frame(&mut s1, &payload).await?;
        s1.finish()?;
        let frame = read_frame(&mut r1, decdn_protocol::MAX_DHT_FRAME).await?;
        let _ = decode_message::<wire::DhtMessage>(&frame)?;

        // Second request on the same connection must be rate-limited.
        let (mut s2, mut r2) = conn
            .open_bi()
            .await
            .map_err(|e| anyhow::anyhow!("open_bi #2: {e}"))?;
        write_frame(&mut s2, &payload).await?;
        s2.finish()?;
        let rr = r2.read_to_end(2048).await;
        assert_close_code(rr, APP_ERR_RATE_LIMITED);
        conn.close(0u32.into(), b"bye");
        shutdown([], [&client_ep]).await?;
        // The server task is expected to surface the rejection as an Err, and it
        // ends on its own once the client's connection closes — so it is joined
        // here rather than aborted by `shutdown`.
        let _ = support::reap("accept", accept_task).await;
        shutdown([], [&server_ep]).await?;
        Ok(())
    }
}

// ADR 022 §STORE Flow + §FIND_VALUE Flow — real record-store admission.
// Admission runs the spec-conformant `(holder == authenticated NodeId) +
// participating-set filter + per-publisher quota + global LRU + receiver-anchored
// TTL` pipeline (#320). These tests pin its boundary conditions.

mod store_admission {
    use super::*;

    /// Spin up a DHT server where the client is in the participating
    /// set, then issue one `Store` — advertising a PARTIAL holder (only
    /// discovery block 0 of a 3-block blob) — and one `FindValue`, and
    /// verify the stored holder AND its `Coverage` come back in
    /// `providers` (range-keyed discovery, ADR 039-adjacent).
    #[tokio::test(flavor = "multi_thread")]
    #[allow(clippy::too_many_lines)] // Linear setup → Store → FindValue → assert flow; splitting into helpers loses the readable narrative.
    async fn store_then_find_value_roundtrip_for_participating_publisher() -> anyhow::Result<()> {
        let server_sk = fresh_key();
        let server_id = server_sk.public();
        let metrics = Arc::new(Metrics::new());
        let limiter = permissive_limiter(&metrics);
        let rate_limiter = permissive_dht_rate_limiter(&metrics);
        let routing = Arc::new(Mutex::new(RoutingTable::new(NodeId::from_bytes(
            *server_id.as_bytes(),
        ))));
        let records = empty_record_store();

        // Need the client NodeId in the participating set BEFORE we
        // build the handler — capture the client key first.
        let client_sk = fresh_key();
        let client_id = client_sk.public();
        let mut active = std::collections::HashSet::new();
        active.insert(NodeId::from_bytes(*client_id.as_bytes()));
        let participating_set: Arc<dyn ParticipatingSet> =
            Arc::new(decdn_node::dht::participating_set::ConfigParticipatingSet::new(active));

        let handler = Arc::new(DhtHandler::with_routing(
            server_id,
            routing,
            rate_limiter,
            limiter,
            Arc::clone(&metrics),
            participating_set,
            test_support::verifier(),
            Arc::clone(&records),
        ));
        let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_DHT.to_vec()]).await?;
        let server_ep_bg = server_ep.clone();
        let accept_task = tokio::spawn(async move {
            // Two streams on one connection: Store, then FindValue.
            // Both call `handler.accept` which loops over `accept_bi`.
            if let Some(incoming) = server_ep_bg.accept().await {
                let connecting = incoming
                    .accept()
                    .map_err(|e| anyhow::anyhow!("accept: {e}"))?;
                let conn = connecting
                    .await
                    .map_err(|e| anyhow::anyhow!("handshake: {e}"))?;
                handler
                    .accept(conn)
                    .await
                    .map_err(|e| anyhow::anyhow!("{e}"))?;
            }
            Ok::<_, anyhow::Error>(())
        });
        let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;
        let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);
        let conn = client_ep
            .connect(target, ALPN_DHT)
            .await
            .map_err(|e| anyhow::anyhow!("connect: {e}"))?;

        let target_hash = ContentHash::from_bytes([0xAAu8; 32]);
        // Partial holder: only block 0 of a (hypothetical) 3-block blob.
        let partial_coverage = Coverage::from_block_indices(3, [0].into_iter());

        // Store the record.
        {
            let (mut s, mut r) = conn
                .open_bi()
                .await
                .map_err(|e| anyhow::anyhow!("open_bi store: {e}"))?;
            let req = wire::DhtMessage::Store(wire::StoreRequest {
                hash: target_hash,
                holder: NodeId::from_bytes(*client_id.as_bytes()),
                coverage: partial_coverage.clone(),
                attestation: test_support::attest(*target_hash.as_bytes()),
            });
            let payload = encode_message(&req)?;
            write_frame(&mut s, &payload).await?;
            s.finish()?;
            let frame = read_frame(&mut r, decdn_protocol::MAX_DHT_FRAME).await?;
            let (msg, _) = decode_message::<wire::DhtMessage>(&frame)?;
            let ack = match msg {
                wire::DhtMessage::StoreAck(a) => a,
                other => anyhow::bail!("expected StoreAck, got {other:?}"),
            };
            assert!(
                ack.accepted,
                "participating publisher's Store must be accepted"
            );
            assert_eq!(ack.hash, target_hash);
        }

        // FindValue should now surface the stored holder.
        {
            let (mut s, mut r) = conn
                .open_bi()
                .await
                .map_err(|e| anyhow::anyhow!("open_bi find: {e}"))?;
            let req = wire::DhtMessage::FindValue(wire::FindValueRequest {
                hash: target_hash,
                requester: NodeId::from_bytes(*client_id.as_bytes()),
            });
            let payload = encode_message(&req)?;
            write_frame(&mut s, &payload).await?;
            s.finish()?;
            let frame = read_frame(&mut r, decdn_protocol::MAX_DHT_FRAME).await?;
            let (msg, _) = decode_message::<wire::DhtMessage>(&frame)?;
            let resp = match msg {
                wire::DhtMessage::FindValueResponse(r) => r,
                other => anyhow::bail!("expected FindValueResponse, got {other:?}"),
            };
            assert_eq!(resp.hash, target_hash);
            assert_eq!(
                resp.providers,
                vec![wire::Provider {
                    node: NodeId::from_bytes(*client_id.as_bytes()),
                    coverage: partial_coverage.clone(),
                    attestation: test_support::attest(*target_hash.as_bytes()),
                }],
                "stored holder and its partial coverage must survive the RecordStore \
                 round-trip and come back in providers"
            );
            // Spell out the coverage assertion beyond struct equality: block 0
            // is covered, blocks 1 and 2 (the rest of the 3-block blob) are not
            // — this is a genuine partial holder, not an accidental full one.
            let got_coverage = &resp.providers[0].coverage;
            assert!(got_coverage.covers(0), "block 0 must be covered");
            assert!(!got_coverage.covers(1), "block 1 must NOT be covered");
            assert!(!got_coverage.covers(2), "block 2 must NOT be covered");
        }

        conn.close(0u32.into(), b"bye");
        shutdown([], [&client_ep]).await?;
        support::reap("accept", accept_task).await??;
        shutdown([], [&server_ep]).await?;
        Ok(())
    }

    /// `Store` from a non-participating publisher must be rejected — the
    /// participating-set filter is the load-bearing admission check that
    /// stops every randomly-rotating attacker `NodeId` from publishing
    /// records.
    #[tokio::test(flavor = "multi_thread")]
    async fn store_from_non_participating_publisher_is_rejected() -> anyhow::Result<()> {
        let server_sk = fresh_key();
        let server_id = server_sk.public();
        let metrics = Arc::new(Metrics::new());
        let limiter = permissive_limiter(&metrics);
        let rate_limiter = permissive_dht_rate_limiter(&metrics);
        let routing = Arc::new(Mutex::new(RoutingTable::new(NodeId::from_bytes(
            *server_id.as_bytes(),
        ))));

        // Empty participating set ⇒ EVERY publisher is non-participating ⇒ every
        // Store rejects. This is the "no operator opt-in" default.
        let participating_set: Arc<dyn ParticipatingSet> =
            Arc::new(decdn_node::dht::participating_set::ConfigParticipatingSet::empty());
        let records = empty_record_store();

        let handler = Arc::new(DhtHandler::with_routing(
            server_id,
            routing,
            rate_limiter,
            limiter,
            Arc::clone(&metrics),
            participating_set,
            test_support::verifier(),
            Arc::clone(&records),
        ));
        let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_DHT.to_vec()]).await?;
        let server_ep_bg = server_ep.clone();
        let accept_task = tokio::spawn(async move {
            if let Some(incoming) = server_ep_bg.accept().await {
                let connecting = incoming
                    .accept()
                    .map_err(|e| anyhow::anyhow!("accept: {e}"))?;
                let conn = connecting
                    .await
                    .map_err(|e| anyhow::anyhow!("handshake: {e}"))?;
                handler
                    .accept(conn)
                    .await
                    .map_err(|e| anyhow::anyhow!("{e}"))?;
            }
            Ok::<_, anyhow::Error>(())
        });
        let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
        let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);
        let conn = client_ep
            .connect(target, ALPN_DHT)
            .await
            .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
        let (mut s, mut r) = conn
            .open_bi()
            .await
            .map_err(|e| anyhow::anyhow!("open_bi: {e}"))?;
        let req = wire::DhtMessage::Store(wire::StoreRequest {
            hash: ContentHash::from_bytes([0xCCu8; 32]),
            holder: NodeId::from_bytes(*client_ep.id().as_bytes()),
            coverage: Coverage::full(1),
            attestation: test_support::attest([0xCCu8; 32]),
        });
        let payload = encode_message(&req)?;
        write_frame(&mut s, &payload).await?;
        s.finish()?;
        let frame = read_frame(&mut r, decdn_protocol::MAX_DHT_FRAME).await?;
        let (msg, _) = decode_message::<wire::DhtMessage>(&frame)?;
        let ack = match msg {
            wire::DhtMessage::StoreAck(a) => a,
            other => anyhow::bail!("expected StoreAck, got {other:?}"),
        };
        assert!(
            !ack.accepted,
            "Store from non-participating publisher must NOT be accepted"
        );
        // Record store is still empty post-rejection.
        assert!(records.lock().expect("records lock").is_empty());

        conn.close(0u32.into(), b"bye");
        shutdown([], [&client_ep]).await?;
        support::reap("accept", accept_task).await??;
        shutdown([], [&server_ep]).await?;
        Ok(())
    }

    /// Lying-`holder` attack: an authenticated peer A sends
    /// `Store { holder: B }` claiming to be a different participating node B.
    /// The handler MUST reject this even when B is in the participating set,
    /// because the QUIC handshake proves only A's identity, not B's.
    /// Without this check a single participating Sybil could publish records
    /// on behalf of every other participating operator.
    #[tokio::test(flavor = "multi_thread")]
    async fn store_with_holder_not_authenticated_is_rejected() -> anyhow::Result<()> {
        let server_sk = fresh_key();
        let server_id = server_sk.public();
        let metrics = Arc::new(Metrics::new());
        let limiter = permissive_limiter(&metrics);
        let rate_limiter = permissive_dht_rate_limiter(&metrics);
        let routing = Arc::new(Mutex::new(RoutingTable::new(NodeId::from_bytes(
            *server_id.as_bytes(),
        ))));

        // Both the client AND the fake `holder` (B) are participating, so the
        // participation filter alone would let this through — the
        // authenticated-NodeId check is what catches it.
        let client_sk = fresh_key();
        let client_id = client_sk.public();
        let fake_holder: [u8; 32] = [0xBB; 32];
        let mut active = std::collections::HashSet::new();
        active.insert(NodeId::from_bytes(*client_id.as_bytes()));
        active.insert(NodeId::from_bytes(fake_holder));
        let participating_set: Arc<dyn ParticipatingSet> =
            Arc::new(decdn_node::dht::participating_set::ConfigParticipatingSet::new(active));
        let records = empty_record_store();

        let handler = Arc::new(DhtHandler::with_routing(
            server_id,
            routing,
            rate_limiter,
            limiter,
            Arc::clone(&metrics),
            participating_set,
            test_support::verifier(),
            Arc::clone(&records),
        ));
        let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_DHT.to_vec()]).await?;
        let server_ep_bg = server_ep.clone();
        let accept_task = tokio::spawn(async move {
            if let Some(incoming) = server_ep_bg.accept().await {
                let connecting = incoming
                    .accept()
                    .map_err(|e| anyhow::anyhow!("accept: {e}"))?;
                let conn = connecting
                    .await
                    .map_err(|e| anyhow::anyhow!("handshake: {e}"))?;
                handler
                    .accept(conn)
                    .await
                    .map_err(|e| anyhow::anyhow!("{e}"))?;
            }
            Ok::<_, anyhow::Error>(())
        });
        let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;
        let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);
        let conn = client_ep
            .connect(target, ALPN_DHT)
            .await
            .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
        let (mut s, mut r) = conn
            .open_bi()
            .await
            .map_err(|e| anyhow::anyhow!("open_bi: {e}"))?;
        let req = wire::DhtMessage::Store(wire::StoreRequest {
            hash: ContentHash::from_bytes([0xDDu8; 32]),
            holder: NodeId::from_bytes(fake_holder), // != client_id
            coverage: Coverage::full(1),
            attestation: test_support::attest([0xDDu8; 32]),
        });
        let payload = encode_message(&req)?;
        write_frame(&mut s, &payload).await?;
        s.finish()?;
        let frame = read_frame(&mut r, decdn_protocol::MAX_DHT_FRAME).await?;
        let (msg, _) = decode_message::<wire::DhtMessage>(&frame)?;
        let ack = match msg {
            wire::DhtMessage::StoreAck(a) => a,
            other => anyhow::bail!("expected StoreAck, got {other:?}"),
        };
        assert!(
            !ack.accepted,
            "Store with holder != authenticated NodeId must be rejected"
        );
        // Record store still empty — the rejection happened pre-insert.
        assert!(records.lock().expect("records lock").is_empty());

        conn.close(0u32.into(), b"bye");
        shutdown([], [&client_ep]).await?;
        support::reap("accept", accept_task).await??;
        shutdown([], [&server_ep]).await?;
        Ok(())
    }
}

// ADR 022 §STORE Flow Batched STORE + §Batch token accounting (#648,
// ACs 17-18). The handler admits `BatchStore`: a single batch-level
// holder check, then per-hash admission (rate limit + participation filter +
// record-store insert) matching what `n` separate `Store`s would do,
// with one `bool` per hash in request order.
mod batch_store_admission {
    use super::*;

    /// Drive one `BatchStore` from `client_sk` against a freshly spun-up
    /// server whose participating set is exactly `{client}` and whose
    /// rate limiter is `rate_cfg`. Returns the decoded ack plus the
    /// server's record store so the caller can assert on inserted state.
    #[allow(clippy::too_many_lines)]
    async fn run_batch_store(
        client_sk: SecretKey,
        hashes: Vec<[u8; 32]>,
        rate_cfg: DhtRateLimitConfig,
    ) -> anyhow::Result<(wire::BatchStoreAck, Arc<Mutex<RecordStore>>, Arc<Metrics>)> {
        let server_sk = fresh_key();
        let server_id = server_sk.public();
        let metrics = Arc::new(Metrics::new());
        let limiter = permissive_limiter(&metrics);
        let rate_limiter = Arc::new(DhtRateLimiter::new(&rate_cfg, Arc::clone(&metrics)));
        let metrics_handle = Arc::clone(&metrics);
        let routing = Arc::new(Mutex::new(RoutingTable::new(NodeId::from_bytes(
            *server_id.as_bytes(),
        ))));
        let records = empty_record_store();

        let client_id = client_sk.public();
        let mut active = std::collections::HashSet::new();
        active.insert(NodeId::from_bytes(*client_id.as_bytes()));
        let participating_set: Arc<dyn ParticipatingSet> =
            Arc::new(decdn_node::dht::participating_set::ConfigParticipatingSet::new(active));

        let handler = Arc::new(DhtHandler::with_routing(
            server_id,
            routing,
            rate_limiter,
            limiter,
            Arc::clone(&metrics),
            participating_set,
            test_support::verifier(),
            Arc::clone(&records),
        ));
        let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_DHT.to_vec()]).await?;
        let server_ep_bg = server_ep.clone();
        let accept_task = tokio::spawn(async move {
            if let Some(incoming) = server_ep_bg.accept().await {
                let connecting = incoming
                    .accept()
                    .map_err(|e| anyhow::anyhow!("accept: {e}"))?;
                let conn = connecting
                    .await
                    .map_err(|e| anyhow::anyhow!("handshake: {e}"))?;
                handler
                    .accept(conn)
                    .await
                    .map_err(|e| anyhow::anyhow!("{e}"))?;
            }
            Ok::<_, anyhow::Error>(())
        });
        let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;
        let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);
        let conn = client_ep
            .connect(target, ALPN_DHT)
            .await
            .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
        let (mut s, mut r) = conn
            .open_bi()
            .await
            .map_err(|e| anyhow::anyhow!("open_bi: {e}"))?;
        let req = wire::DhtMessage::BatchStore(wire::BatchStoreRequest {
            entries: hashes.into_iter().map(entry).collect(),
            holder: NodeId::from_bytes(*client_id.as_bytes()),
        });
        let payload = encode_message(&req)?;
        write_frame(&mut s, &payload).await?;
        s.finish()?;
        let frame = read_frame(&mut r, decdn_protocol::MAX_DHT_FRAME).await?;
        let (msg, _) = decode_message::<wire::DhtMessage>(&frame)?;
        let ack = match msg {
            wire::DhtMessage::BatchStoreAck(a) => a,
            other => anyhow::bail!("expected BatchStoreAck, got {other:?}"),
        };

        conn.close(0u32.into(), b"bye");
        shutdown([], [&client_ep]).await?;
        support::reap("accept", accept_task).await??;
        shutdown([], [&server_ep]).await?;
        Ok((ack, records, metrics_handle))
    }

    const fn permissive_rate_cfg() -> DhtRateLimitConfig {
        DhtRateLimitConfig {
            per_peer_rate_per_sec: 1e6,
            per_peer_burst: u32::MAX,
            global_rate_per_sec: 1e6,
            global_burst: u32::MAX,
            max_tracked_per_peer: 4096,
        }
    }

    /// AC 17: a `BatchStore` of `n` hashes from a participating publisher gets a
    /// `BatchStoreAck` with one `true` per hash, in request order, and
    /// every hash lands in the record store (a subsequent `FindValue`
    /// would find the holder).
    #[tokio::test(flavor = "multi_thread")]
    async fn batch_store_all_admitted_for_participating_publisher() -> anyhow::Result<()> {
        let client_sk = fresh_key();
        let holder = NodeId::from_bytes(*client_sk.public().as_bytes());
        let hashes: Vec<[u8; 32]> = (1u8..=5).map(|i| [i; 32]).collect();
        let (ack, records, _metrics) =
            run_batch_store(client_sk, hashes.clone(), permissive_rate_cfg()).await?;
        assert_eq!(
            ack.results,
            vec![true; 5],
            "every hash from a participating publisher under permissive limits must be admitted, in order"
        );
        let mut store = records.lock().expect("records lock");
        for h in &hashes {
            assert!(
                store
                    .providers_at(&ContentHash::from_bytes(*h), 0, |_, _| true)
                    .iter()
                    .any(|p| p.node == holder),
                "hash {h:?} must be in the record store after a batch admit"
            );
        }
        Ok(())
    }

    /// AC 17/18 boundary: a 1-hash batch (`extra = n - 1 = 0`, no stage-2
    /// tokens) admits exactly the single hash — the `n == 1` edge of the
    /// `k = 1 + min(b, n-1)` arithmetic.
    #[tokio::test(flavor = "multi_thread")]
    async fn batch_store_single_hash_admitted() -> anyhow::Result<()> {
        let client_sk = fresh_key();
        let holder = NodeId::from_bytes(*client_sk.public().as_bytes());
        let (ack, records, _metrics) =
            run_batch_store(client_sk, vec![[0x42u8; 32]], permissive_rate_cfg()).await?;
        assert_eq!(ack.results, vec![true]);
        assert!(
            records
                .lock()
                .expect("records lock")
                .providers_at(&ContentHash::from_bytes([0x42u8; 32]), 0, |_, _| true)
                .iter()
                .any(|p| p.node == holder)
        );
        Ok(())
    }

    /// A holder-mismatch batch is a deliberate protocol rejection: it
    /// bumps the specific `dht_store_rejected_holder_mismatch` counter and
    /// closes the stream (MALFORMED), but must NOT inflate
    /// `dht_requests_failed`, which is reserved for post-admission internal
    /// failures (decode/write/timeout). Guards the dispatch-rejection →
    /// `Ok(())` path in `handle_one`.
    #[tokio::test(flavor = "multi_thread")]
    async fn batch_store_holder_mismatch_does_not_bump_requests_failed() -> anyhow::Result<()> {
        let server_sk = fresh_key();
        let server_id = server_sk.public();
        let metrics = Arc::new(Metrics::new());
        let limiter = permissive_limiter(&metrics);
        let rate_limiter = permissive_dht_rate_limiter(&metrics);
        let routing = Arc::new(Mutex::new(RoutingTable::new(NodeId::from_bytes(
            *server_id.as_bytes(),
        ))));
        let handler = Arc::new(DhtHandler::with_routing(
            server_id,
            routing,
            rate_limiter,
            limiter,
            Arc::clone(&metrics),
            Arc::new(AllParticipating::new()),
            test_support::verifier(),
            empty_record_store(),
        ));
        let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_DHT.to_vec()]).await?;
        let server_ep_bg = server_ep.clone();
        let accept_task = tokio::spawn(async move {
            if let Some(incoming) = server_ep_bg.accept().await {
                let connecting = incoming
                    .accept()
                    .map_err(|e| anyhow::anyhow!("accept: {e}"))?;
                let conn = connecting
                    .await
                    .map_err(|e| anyhow::anyhow!("handshake: {e}"))?;
                handler
                    .accept(conn)
                    .await
                    .map_err(|e| anyhow::anyhow!("{e}"))?;
            }
            Ok::<_, anyhow::Error>(())
        });
        let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
        let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);
        let conn = client_ep
            .connect(target, ALPN_DHT)
            .await
            .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
        let (mut s, mut r) = conn
            .open_bi()
            .await
            .map_err(|e| anyhow::anyhow!("open_bi: {e}"))?;
        let req = wire::DhtMessage::BatchStore(wire::BatchStoreRequest {
            entries: vec![entry([0x01u8; 32]), entry([0x02u8; 32])],
            holder: NodeId::from_bytes([0xAB; 32]), // != authenticated client id
        });
        let payload = encode_message(&req)?;
        write_frame(&mut s, &payload).await?;
        s.finish()?;
        // The handler resets the stream; the read errors (we don't care
        // about the exact shape here, only the resulting metrics).
        let _ = r.read_to_end(64).await;
        conn.close(0u32.into(), b"bye");
        shutdown([], [&client_ep]).await?;
        support::reap("accept", accept_task).await??;
        shutdown([], [&server_ep]).await?;

        let text = metrics.encode().unwrap();
        assert!(
            text.contains("decdn_dht_store_rejected_holder_mismatch_total 1"),
            "holder mismatch must bump its specific counter:\n{text}"
        );
        assert!(
            text.contains("decdn_dht_requests_failed_total 0"),
            "a deliberate protocol rejection must NOT inflate dht_requests_failed:\n{text}"
        );
        Ok(())
    }

    /// AC 17: per-hash admission matches a single `Store` — a non-participating
    /// publisher's whole batch is acked `false` (the participating-set filter
    /// is applied per-hash; the batch-level holder is valid here).
    #[tokio::test(flavor = "multi_thread")]
    async fn batch_store_non_participating_publisher_all_rejected() -> anyhow::Result<()> {
        // Server's participating set is `{a_random_other}` ≠ the publisher, so
        // the publisher (whose holder == its authenticated id) passes the
        // holder check but fails the per-hash participation filter.
        let server_sk = fresh_key();
        let server_id = server_sk.public();
        let metrics = Arc::new(Metrics::new());
        let limiter = permissive_limiter(&metrics);
        let rate_limiter = permissive_dht_rate_limiter(&metrics);
        let routing = Arc::new(Mutex::new(RoutingTable::new(NodeId::from_bytes(
            *server_id.as_bytes(),
        ))));
        let records = empty_record_store();
        // Participating set deliberately does NOT contain the client.
        let participating_set: Arc<dyn ParticipatingSet> =
            Arc::new(decdn_node::dht::participating_set::ConfigParticipatingSet::empty());
        let handler = Arc::new(DhtHandler::with_routing(
            server_id,
            routing,
            rate_limiter,
            limiter,
            Arc::clone(&metrics),
            participating_set,
            test_support::verifier(),
            Arc::clone(&records),
        ));
        let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_DHT.to_vec()]).await?;
        let server_ep_bg = server_ep.clone();
        let accept_task = tokio::spawn(async move {
            if let Some(incoming) = server_ep_bg.accept().await {
                let connecting = incoming
                    .accept()
                    .map_err(|e| anyhow::anyhow!("accept: {e}"))?;
                let conn = connecting
                    .await
                    .map_err(|e| anyhow::anyhow!("handshake: {e}"))?;
                handler
                    .accept(conn)
                    .await
                    .map_err(|e| anyhow::anyhow!("{e}"))?;
            }
            Ok::<_, anyhow::Error>(())
        });
        let client_sk = fresh_key();
        let (client_ep, _) = local_endpoint(client_sk.clone(), vec![]).await?;
        let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);
        let conn = client_ep
            .connect(target, ALPN_DHT)
            .await
            .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
        let (mut s, mut r) = conn
            .open_bi()
            .await
            .map_err(|e| anyhow::anyhow!("open_bi: {e}"))?;
        let req = wire::DhtMessage::BatchStore(wire::BatchStoreRequest {
            entries: vec![entry([0x01u8; 32]), entry([0x02u8; 32])],
            holder: NodeId::from_bytes(*client_sk.public().as_bytes()),
        });
        let payload = encode_message(&req)?;
        write_frame(&mut s, &payload).await?;
        s.finish()?;
        let frame = read_frame(&mut r, decdn_protocol::MAX_DHT_FRAME).await?;
        let (msg, _) = decode_message::<wire::DhtMessage>(&frame)?;
        let ack = match msg {
            wire::DhtMessage::BatchStoreAck(a) => a,
            other => anyhow::bail!("expected BatchStoreAck, got {other:?}"),
        };
        assert_eq!(
            ack.results,
            vec![false, false],
            "a non-participating publisher's batch must be fully rejected per-hash"
        );
        assert!(records.lock().expect("records lock").is_empty());
        conn.close(0u32.into(), b"bye");
        shutdown([], [&client_ep]).await?;
        support::reap("accept", accept_task).await??;
        shutdown([], [&server_ep]).await?;
        Ok(())
    }

    /// AC 18: a `BatchStore` whose size exceeds the remaining per-peer
    /// rate-limit budget is partially admitted — the first `k` hashes are
    /// `true`, the over-budget tail is `false` (and not inserted). With
    /// per-peer burst 4: stage 1 charges 1 (3 left), stage 2 charges 3
    /// more, so `k = 4` of the 6 hashes are admitted.
    #[tokio::test(flavor = "multi_thread")]
    async fn batch_store_partial_admit_when_over_rate_budget() -> anyhow::Result<()> {
        let client_sk = fresh_key();
        let holder = NodeId::from_bytes(*client_sk.public().as_bytes());
        let hashes: Vec<[u8; 32]> = (1u8..=6).map(|i| [i; 32]).collect();
        let rate_cfg = DhtRateLimitConfig {
            // per-peer is the binding layer: burst 4, slow refill so no
            // tokens come back mid-test.
            per_peer_rate_per_sec: 1.0,
            per_peer_burst: 4,
            global_rate_per_sec: 1e9,
            global_burst: u32::MAX,
            max_tracked_per_peer: 4096,
        };
        let (ack, records, metrics) = run_batch_store(client_sk, hashes.clone(), rate_cfg).await?;
        assert_eq!(
            ack.results,
            vec![true, true, true, true, false, false],
            "first k=4 hashes admitted (1 stage-1 + 3 stage-2), tail deferred"
        );
        // The 2 deferred-tail hashes bump the deferred counter (and are NOT
        // counted as per-hash rejections — that invariant is unit-tested).
        let text = metrics.encode().unwrap();
        assert!(
            text.contains("decdn_dht_batch_store_hashes_deferred_rate_limit_total 2"),
            "2 deferred hashes must be reflected in the deferred counter:\n{text}"
        );
        let mut store = records.lock().expect("records lock");
        // Admitted hashes present; deferred ones absent.
        for h in hashes.iter().take(4) {
            assert!(
                store
                    .providers_at(&ContentHash::from_bytes(*h), 0, |_, _| true)
                    .iter()
                    .any(|p| p.node == holder)
            );
        }
        for h in hashes.iter().skip(4) {
            assert!(
                !store
                    .providers_at(&ContentHash::from_bytes(*h), 0, |_, _| true)
                    .iter()
                    .any(|p| p.node == holder),
                "deferred hash {h:?} must NOT be inserted"
            );
        }
        Ok(())
    }
}

// Publisher-side `client::batch_store` primitive driven against a real
// handler over loopback (ADR 022 §STORE Flow Batched STORE).
mod batch_store_client {
    use super::*;
    use decdn_client::Connections;
    use decdn_node::dht::client;

    /// Spin up a participating-publisher DHT server whose accept loop serves an
    /// arbitrary number of inbound connections. Returns the server
    /// endpoint, its connect target, the publisher's key, the shared
    /// metrics handle, and the accept-loop join handle.
    #[allow(clippy::type_complexity)]
    pub(super) async fn spin_up_looping_participating_server(
        client_id: [u8; 32],
    ) -> anyhow::Result<(
        Endpoint,
        EndpointAddr,
        iroh::PublicKey,
        Arc<Metrics>,
        tokio::task::JoinHandle<()>,
    )> {
        spin_up_looping_staked_server_with_cap(client_id, u32::MAX).await
    }

    /// [`spin_up_looping_staked_server`] with a dispatch limiter of
    /// `max_concurrent_handlers = cap`.
    #[allow(clippy::type_complexity)]
    pub(super) async fn spin_up_looping_staked_server_with_cap(
        client_id: [u8; 32],
        cap: u32,
    ) -> anyhow::Result<(
        Endpoint,
        EndpointAddr,
        iroh::PublicKey,
        Arc<Metrics>,
        tokio::task::JoinHandle<()>,
    )> {
        spin_up_looping_staked_server_with(client_id, cap, &permissive_dht_rate_config()).await
    }

    /// [`spin_up_looping_staked_server_with_cap`] with the request rate
    /// limits `rate`.
    #[allow(clippy::type_complexity)]
    pub(super) async fn spin_up_looping_staked_server_with(
        client_id: [u8; 32],
        cap: u32,
        rate: &DhtRateLimitConfig,
    ) -> anyhow::Result<(
        Endpoint,
        EndpointAddr,
        iroh::PublicKey,
        Arc<Metrics>,
        tokio::task::JoinHandle<()>,
    )> {
        let server_sk = fresh_key();
        let server_id = server_sk.public();
        let metrics = Arc::new(Metrics::new());
        let limiter = support::capped_limiter(&metrics, cap);
        let rate_limiter = Arc::new(DhtRateLimiter::new(rate, Arc::clone(&metrics)));
        let routing = Arc::new(Mutex::new(RoutingTable::new(NodeId::from_bytes(
            *server_id.as_bytes(),
        ))));
        let mut active = std::collections::HashSet::new();
        active.insert(NodeId::from_bytes(client_id));
        let participating_set: Arc<dyn ParticipatingSet> =
            Arc::new(decdn_node::dht::participating_set::ConfigParticipatingSet::new(active));
        let handler = Arc::new(DhtHandler::with_routing(
            server_id,
            routing,
            rate_limiter,
            limiter,
            Arc::clone(&metrics),
            participating_set,
            test_support::verifier(),
            empty_record_store(),
        ));
        let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_DHT.to_vec()]).await?;
        let server_ep_bg = server_ep.clone();
        let accept_task = tokio::spawn(async move {
            while let Some(incoming) = server_ep_bg.accept().await {
                let handler = Arc::clone(&handler);
                tokio::spawn(async move {
                    let Ok(connecting) = incoming.accept() else {
                        return;
                    };
                    let Ok(conn) = connecting.await else {
                        return;
                    };
                    let _ = handler.accept(conn).await;
                });
            }
        });
        let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);
        Ok((server_ep, target, server_id, metrics, accept_task))
    }

    /// AC 17 over the real outbound primitive: `client::batch_store`
    /// against a handler that supports batching returns one `accepted`
    /// per hash, all `true` for a participating publisher.
    #[tokio::test(flavor = "multi_thread")]
    async fn batch_store_primitive_roundtrip() -> anyhow::Result<()> {
        let client_sk = fresh_key();
        let holder = *client_sk.public().as_bytes();
        let (server_ep, target, _sid, _metrics, accept_task) =
            spin_up_looping_participating_server(holder).await?;
        let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;
        let conns = Connections::with_options(client_ep.clone(), ALPN_DHT, None, None);
        let hashes: Vec<[u8; 32]> = (1u8..=4).map(|i| [i; 32]).collect();
        let ack = client::batch_store(
            &conns,
            target,
            hashes.iter().copied().map(entry).collect(),
            NodeId::from_bytes(holder),
        )
        .await?;
        assert_eq!(ack.results, vec![true; 4]);
        shutdown([accept_task], [&client_ep, &server_ep]).await?;
        Ok(())
    }
}

/// The outbound DHT primitives reuse one pooled connection per peer, redial
/// once when a pooled connection turns out closed, and never retry a fresh
/// dial that fails.
mod pooled_client {
    use super::*;
    use decdn_client::Connections;
    use decdn_node::dht::client;

    /// Three `FindNode` calls to one peer through one map dial once.
    #[tokio::test(flavor = "multi_thread")]
    async fn sequential_rpcs_to_one_peer_dial_once() -> anyhow::Result<()> {
        let client_sk = fresh_key();
        let client_id = NodeId::from_bytes(*client_sk.public().as_bytes());
        let (server_ep, target, _sid, _metrics, accept_task) =
            super::batch_store_client::spin_up_looping_participating_server(*client_id.as_bytes())
                .await?;
        let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;
        let conns = Connections::with_options(client_ep.clone(), ALPN_DHT, None, None);
        for i in 1u8..=3 {
            client::find_node(
                &conns,
                target.clone(),
                NodeId::from_bytes([i; 32]),
                client_id,
            )
            .await?;
        }
        assert_eq!(conns.dials(), 1, "three RPCs ride one connection");
        drop(conns);
        shutdown([accept_task], [&client_ep, &server_ep]).await?;
        Ok(())
    }

    /// Two calls more than the server's first-stream window (5 s) apart, but
    /// inside its idle window (30 s), ride one connection: the server keeps a
    /// connection that has served a request open for the next one.
    #[tokio::test(flavor = "multi_thread")]
    async fn rpcs_past_the_first_stream_window_ride_one_connection() -> anyhow::Result<()> {
        let client_sk = fresh_key();
        let client_id = NodeId::from_bytes(*client_sk.public().as_bytes());
        let (server_ep, target, _sid, _metrics, accept_task) =
            super::batch_store_client::spin_up_looping_participating_server(*client_id.as_bytes())
                .await?;
        let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;
        let conns = Connections::with_options(client_ep.clone(), ALPN_DHT, None, None);
        find_node_via(&conns, &target, client_id, 1).await?;
        tokio::time::sleep(std::time::Duration::from_secs(6)).await;
        find_node_via(&conns, &target, client_id, 2).await?;
        assert_eq!(
            conns.dials(),
            1,
            "a connection that has served a request stays open past 5 s"
        );
        drop(conns);
        shutdown([accept_task], [&client_ep, &server_ep]).await?;
        Ok(())
    }

    /// Poll `cond` every 20 ms for up to 10 s.
    async fn wait_until(what: &str, cond: impl Fn() -> bool) -> anyhow::Result<()> {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
        while !cond() {
            anyhow::ensure!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting: {what}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        Ok(())
    }

    /// A warm connection waiting between streams holds no work slot (#2541):
    /// at `max_concurrent_handlers = 1`, a second peer is served while the
    /// first peer's connection waits parked. The second peer finds the idle
    /// pool full, so the server closes its connection once the answer is
    /// acknowledged, and each next call redials. Ten calls in a row all
    /// succeed: a close that dropped an unacknowledged answer would fail one.
    /// The first peer's next call still rides its parked connection.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_parked_connection_frees_its_work_slot() -> anyhow::Result<()> {
        let a_sk = fresh_key();
        let a_id = NodeId::from_bytes(*a_sk.public().as_bytes());
        let (server_ep, target, _sid, metrics, accept_task) =
            super::batch_store_client::spin_up_looping_staked_server_with_cap(*a_id.as_bytes(), 1)
                .await?;
        let (a_ep, _) = local_endpoint(a_sk, vec![]).await?;
        let a_conns = Connections::with_options(a_ep.clone(), ALPN_DHT, None, None);
        find_node_via(&a_conns, &target, a_id, 1).await?;
        wait_until("A parks", || {
            metrics.dispatch_parked_value() == 1 && metrics.dispatch_in_flight_value() == 0
        })
        .await?;

        let b_sk = fresh_key();
        let b_id = NodeId::from_bytes(*b_sk.public().as_bytes());
        let (b_ep, _) = local_endpoint(b_sk, vec![]).await?;
        let b_conns = Connections::with_options(b_ep.clone(), ALPN_DHT, None, None);
        let b_calls: u8 = 10;
        for probe in 2..2 + b_calls {
            find_node_via(&b_conns, &target, b_id, probe)
                .await
                .map_err(|e| e.context(format!("B's call {probe} is served while A is parked")))?;
            wait_until("B's connection closes", || {
                metrics.dispatch_in_flight_value() == 0
            })
            .await?;
        }
        let text = metrics.encode()?;
        assert!(
            text.contains(&format!("decdn_dispatch_park_refused_total {b_calls}")),
            "B finds the idle pool full after each call: {text}"
        );
        assert_eq!(
            b_conns.dials(),
            u64::from(b_calls),
            "each closed connection costs one redial"
        );

        find_node_via(&a_conns, &target, a_id, 100).await?;
        assert_eq!(a_conns.dials(), 1, "A wakes its parked connection");
        assert_eq!(metrics.dispatch_parked_value(), 1, "A parks again");

        drop(a_conns);
        drop(b_conns);
        shutdown([accept_task], [&a_ep, &b_ep, &server_ep]).await?;
        Ok(())
    }

    /// A stream that arrives on a parked connection while every work slot is
    /// taken closes the connection with `global-full`, the signal a fresh
    /// dial gets; the requester's one redial is refused too.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_refused_wake_closes_with_global_full() -> anyhow::Result<()> {
        let a_sk = fresh_key();
        let a_id = NodeId::from_bytes(*a_sk.public().as_bytes());
        let (server_ep, target, _sid, metrics, accept_task) =
            super::batch_store_client::spin_up_looping_staked_server_with_cap(*a_id.as_bytes(), 1)
                .await?;
        let (a_ep, _) = local_endpoint(a_sk, vec![]).await?;
        let a_conns = Connections::with_options(a_ep.clone(), ALPN_DHT, None, None);
        find_node_via(&a_conns, &target, a_id, 1).await?;
        wait_until("A parks", || metrics.dispatch_parked_value() == 1).await?;

        // B dials and sends nothing: it holds the only work slot for the
        // server's first-stream window.
        let (b_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
        let b_conn = b_ep.connect(target.clone(), ALPN_DHT).await?;
        wait_until("B holds the work slot", || {
            metrics.dispatch_in_flight_value() == 1
        })
        .await?;

        let err = find_node_via(&a_conns, &target, a_id, 2)
            .await
            .expect_err("no work slot for A's stream or its redial");
        assert!(format!("{err:#}").contains("global-full"), "{err:#}");
        let text = metrics.encode()?;
        assert!(
            text.contains("decdn_dispatch_wake_refused_total 1"),
            "{text}"
        );
        assert!(
            text.contains("decdn_dispatch_rejected_global_total 1"),
            "the redial is refused as a new connection: {text}"
        );

        drop(b_conn);
        drop(a_conns);
        shutdown([accept_task], [&a_ep, &b_ep, &server_ep]).await?;
        Ok(())
    }

    /// A rate-limited request still parks its connection: the refusal leaves
    /// the work slot free, so a second peer is served at
    /// `max_concurrent_handlers = 1`.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_rate_limited_request_parks_its_connection() -> anyhow::Result<()> {
        let a_sk = fresh_key();
        let a_id = NodeId::from_bytes(*a_sk.public().as_bytes());
        // One request per peer: A's second call is rate-limited.
        let rate = DhtRateLimitConfig {
            per_peer_rate_per_sec: 1e-3,
            per_peer_burst: 1,
            ..permissive_dht_rate_config()
        };
        let (server_ep, target, _sid, metrics, accept_task) =
            super::batch_store_client::spin_up_looping_staked_server_with(
                *a_id.as_bytes(),
                1,
                &rate,
            )
            .await?;
        let (a_ep, _) = local_endpoint(a_sk, vec![]).await?;
        let a_conns = Connections::with_options(a_ep.clone(), ALPN_DHT, None, None);
        find_node_via(&a_conns, &target, a_id, 1).await?;
        wait_until("A parks", || metrics.dispatch_parked_value() == 1).await?;

        find_node_via(&a_conns, &target, a_id, 2)
            .await
            .expect_err("A's second request is rate-limited");
        wait_until("A parks again after the refusal", || {
            metrics.dispatch_parked_value() == 1 && metrics.dispatch_in_flight_value() == 0
        })
        .await?;
        assert_eq!(a_conns.dials(), 1, "the refusal keeps A's connection");

        let b_sk = fresh_key();
        let b_id = NodeId::from_bytes(*b_sk.public().as_bytes());
        let (b_ep, _) = local_endpoint(b_sk, vec![]).await?;
        let b_conns = Connections::with_options(b_ep.clone(), ALPN_DHT, None, None);
        find_node_via(&b_conns, &target, b_id, 3)
            .await
            .map_err(|e| e.context("B is served while A is parked"))?;

        drop(a_conns);
        drop(b_conns);
        shutdown([accept_task], [&a_ep, &b_ep, &server_ep]).await?;
        Ok(())
    }

    /// What a scripted server does with one inbound connection.
    #[derive(Clone, Copy)]
    enum ConnPlan {
        /// Answer this many `FindNode` streams with an empty response, then
        /// close the connection when the next stream arrives, the way a
        /// server closes at its per-connection budget.
        Answer(usize),
        /// Take the first stream, read its request, and never answer: the
        /// connection and the stream stay open.
        Stall,
    }

    /// Answer one `FindNode` stream with an empty `FindNodeResponse`.
    async fn answer_find_node(
        send: &mut iroh::endpoint::SendStream,
        recv: &mut iroh::endpoint::RecvStream,
    ) {
        if let Ok(frame) = read_frame(recv, decdn_protocol::MAX_DHT_FRAME).await
            && let Ok((wire::DhtMessage::FindNode(req), _)) =
                decode_message::<wire::DhtMessage>(&frame)
        {
            let resp = wire::DhtMessage::FindNodeResponse(wire::FindNodeResponse {
                target: req.target,
                closer_nodes: wire::CloserNodes::default(),
            });
            if let Ok(bytes) = encode_message(&resp) {
                let _ = write_frame(send, &bytes).await;
                let _ = send.finish();
            }
        }
    }

    /// A server that follows `script` connection by connection, in accept
    /// order, and `rest` for every connection past the script's end.
    async fn scripted_server(
        script: Vec<ConnPlan>,
        rest: ConnPlan,
    ) -> anyhow::Result<(Endpoint, EndpointAddr, tokio::task::JoinHandle<()>)> {
        let server_sk = fresh_key();
        let server_id = server_sk.public();
        let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_DHT.to_vec()]).await?;
        let accept_ep = server_ep.clone();
        let task = tokio::spawn(async move {
            let mut script = script.into_iter();
            while let Some(incoming) = accept_ep.accept().await {
                let plan = script.next().unwrap_or(rest);
                tokio::spawn(async move {
                    let Ok(connecting) = incoming.accept() else {
                        return;
                    };
                    let Ok(conn) = connecting.await else {
                        return;
                    };
                    match plan {
                        ConnPlan::Stall => {
                            let Ok((_send, mut recv)) = conn.accept_bi().await else {
                                return;
                            };
                            let _ = read_frame(&mut recv, decdn_protocol::MAX_DHT_FRAME).await;
                            conn.closed().await;
                        }
                        ConnPlan::Answer(n) => {
                            for _ in 0..n {
                                let Ok((mut send, mut recv)) = conn.accept_bi().await else {
                                    return;
                                };
                                answer_find_node(&mut send, &mut recv).await;
                            }
                            if conn.accept_bi().await.is_ok() {
                                conn.close(0u32.into(), b"budget-spent");
                            }
                            conn.closed().await;
                        }
                    }
                });
            }
        });
        let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);
        Ok((server_ep, target, task))
    }

    /// A server that answers the first stream on each connection and closes
    /// the connection when a second stream arrives.
    async fn closing_server()
    -> anyhow::Result<(Endpoint, EndpointAddr, tokio::task::JoinHandle<()>)> {
        scripted_server(Vec::new(), ConnPlan::Answer(1)).await
    }

    /// One `FindNode` to `target` through `conns`.
    async fn find_node_via(
        conns: &Connections,
        target: &EndpointAddr,
        client_id: NodeId,
        probe: u8,
    ) -> anyhow::Result<wire::FindNodeResponse> {
        client::find_node(
            conns,
            target.clone(),
            NodeId::from_bytes([probe; 32]),
            client_id,
        )
        .await
    }

    /// A connection this call dialled itself that fails is not redialled:
    /// a server that closes every connection on its first stream costs the
    /// call one dial.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_fresh_dial_that_fails_is_not_retried() -> anyhow::Result<()> {
        let (server_ep, target, accept_task) =
            scripted_server(Vec::new(), ConnPlan::Answer(0)).await?;
        let client_sk = fresh_key();
        let client_id = NodeId::from_bytes(*client_sk.public().as_bytes());
        let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;
        let conns = Connections::with_options(client_ep.clone(), ALPN_DHT, None, None);

        let err = find_node_via(&conns, &target, client_id, 1)
            .await
            .expect_err("a connection closed on its first stream fails the call");
        assert!(
            !format!("{err:#}").contains("after a redial"),
            "a fresh dial's failure is the peer's, not a redial's: {err:#}"
        );
        assert_eq!(conns.dials(), 1, "the failed fresh dial is not retried");
        drop(conns);
        shutdown([accept_task], [&client_ep, &server_ep]).await?;
        Ok(())
    }

    /// A redial that fails is not retried again: the second call to a peer
    /// whose pinned connection closed under it redials once, fails on the
    /// fresh connection, and stops at two dials. The next call dials again,
    /// because the failed fresh connection is closed, and succeeds.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_failed_redial_is_not_retried() -> anyhow::Result<()> {
        let (server_ep, target, accept_task) = scripted_server(
            vec![ConnPlan::Answer(1), ConnPlan::Answer(0)],
            ConnPlan::Answer(usize::MAX),
        )
        .await?;
        let client_sk = fresh_key();
        let client_id = NodeId::from_bytes(*client_sk.public().as_bytes());
        let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;
        let conns = Connections::with_options(client_ep.clone(), ALPN_DHT, None, None);

        find_node_via(&conns, &target, client_id, 1).await?;
        assert_eq!(conns.dials(), 1);
        let err = find_node_via(&conns, &target, client_id, 2)
            .await
            .expect_err("the redialled connection closes on its first stream");
        assert!(
            format!("{err:#}").contains("after a redial"),
            "the failure names the redial and the pinned failure: {err:#}"
        );
        assert_eq!(conns.dials(), 2, "one redial, and no third dial");
        find_node_via(&conns, &target, client_id, 3).await?;
        assert_eq!(
            conns.dials(),
            3,
            "the next call dials past the closed redial"
        );
        drop(conns);
        shutdown([accept_task], [&client_ep, &server_ep]).await?;
        Ok(())
    }

    /// A call that times out on a connection that stays open unpins it: the
    /// next call dials afresh instead of queueing on the stalled connection.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_call_that_times_out_unpins_its_connection() -> anyhow::Result<()> {
        let (server_ep, target, accept_task) =
            scripted_server(vec![ConnPlan::Stall], ConnPlan::Answer(usize::MAX)).await?;
        let client_sk = fresh_key();
        let client_id = NodeId::from_bytes(*client_sk.public().as_bytes());
        let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;
        let conns = Connections::with_options(client_ep.clone(), ALPN_DHT, None, None);

        let err = find_node_via(&conns, &target, client_id, 1)
            .await
            .expect_err("a stream nobody answers times out");
        assert!(
            format!("{err:#}").contains("timed out"),
            "the failure is the client timeout: {err:#}"
        );
        assert_eq!(conns.dials(), 1);
        find_node_via(&conns, &target, client_id, 2).await?;
        assert_eq!(
            conns.dials(),
            2,
            "the stalled connection is unpinned, so the next call dials"
        );
        drop(conns);
        shutdown([accept_task], [&client_ep, &server_ep]).await?;
        Ok(())
    }

    /// A call its caller aborts mid-flight (a lookup round deadline) unpins
    /// the connection it used, so the next call dials afresh.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_aborted_call_unpins_its_connection() -> anyhow::Result<()> {
        let (server_ep, target, accept_task) =
            scripted_server(vec![ConnPlan::Stall], ConnPlan::Answer(usize::MAX)).await?;
        let client_sk = fresh_key();
        let client_id = NodeId::from_bytes(*client_sk.public().as_bytes());
        let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;
        let conns = Connections::with_options(client_ep.clone(), ALPN_DHT, None, None);

        let in_flight = tokio::spawn({
            let conns = conns.clone();
            let target = target.clone();
            async move { find_node_via(&conns, &target, client_id, 1).await }
        });
        // Let the call dial and park on its read, then abort it the way a
        // lookup round deadline does.
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while conns.dials() < 1 {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await?;
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        in_flight.abort();
        assert!(in_flight.await.is_err_and(|e| e.is_cancelled()));

        find_node_via(&conns, &target, client_id, 2).await?;
        assert_eq!(
            conns.dials(),
            2,
            "the aborted call's connection is unpinned, so the next call dials"
        );
        drop(conns);
        shutdown([accept_task], [&client_ep, &server_ep]).await?;
        Ok(())
    }

    /// A pooled connection the server closes under the next call is redialled
    /// once, and the call succeeds on the fresh connection.
    #[tokio::test(flavor = "multi_thread")]
    async fn pooled_call_redials_after_server_closed_connection() -> anyhow::Result<()> {
        let (server_ep, target, accept_task) = closing_server().await?;
        let client_sk = fresh_key();
        let client_id = NodeId::from_bytes(*client_sk.public().as_bytes());
        let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;
        let conns = Connections::with_options(client_ep.clone(), ALPN_DHT, None, None);

        let first = client::find_node(
            &conns,
            target.clone(),
            NodeId::from_bytes([1; 32]),
            client_id,
        )
        .await?;
        assert_eq!(first.target, NodeId::from_bytes([1; 32]));
        assert_eq!(conns.dials(), 1);
        let second = client::find_node(
            &conns,
            target.clone(),
            NodeId::from_bytes([2; 32]),
            client_id,
        )
        .await?;
        assert_eq!(second.target, NodeId::from_bytes([2; 32]));
        assert_eq!(
            conns.dials(),
            2,
            "the closed pooled connection redials once"
        );
        drop(conns);
        shutdown([accept_task], [&client_ep, &server_ep]).await?;
        Ok(())
    }

    /// A peer nobody runs fails within the client timeout, on one dial.
    #[tokio::test(flavor = "multi_thread")]
    async fn dead_peer_fails_within_client_timeout_without_retry() -> anyhow::Result<()> {
        let client_sk = fresh_key();
        let client_id = NodeId::from_bytes(*client_sk.public().as_bytes());
        let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;
        let conns = Connections::with_options(client_ep.clone(), ALPN_DHT, None, None);
        // A bound-then-dropped socket: nothing answers on it.
        let dead_addr = std::net::UdpSocket::bind("127.0.0.1:0")?.local_addr()?;
        let target = EndpointAddr::new(fresh_key().public()).with_ip_addr(dead_addr);

        let started = std::time::Instant::now();
        let result = tokio::time::timeout(
            client::DHT_CLIENT_TIMEOUT + std::time::Duration::from_secs(2),
            client::find_node(&conns, target, NodeId::from_bytes([1; 32]), client_id),
        )
        .await
        .expect("the call must end within the client timeout");
        assert!(result.is_err(), "a dead peer must fail");
        assert!(
            started.elapsed() <= client::DHT_CLIENT_TIMEOUT + std::time::Duration::from_secs(1)
        );
        assert_eq!(conns.dials(), 1, "a fresh dial that fails is not retried");
        drop(conns);
        shutdown([], [&client_ep]).await?;
        Ok(())
    }
}
