use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::{Duration, Instant};

use decdn_client::test_util::loopback_endpoint;
use iroh::EndpointAddr;
use iroh::endpoint::Connection;
use iroh::protocol::{AcceptError, IncomingFilterOutcome, ProtocolHandler, Router};
use tokio::net::UdpSocket;

use super::{HandshakeGate, WINDOW};
use crate::metrics::Metrics;

const ALPN: &[u8] = b"decdn/test/handshake-gate";

fn gate(limit: u32) -> (HandshakeGate, Arc<Metrics>) {
    let metrics = Arc::new(Metrics::new());
    (HandshakeGate::new(limit, Arc::clone(&metrics)), metrics)
}

fn assert_retries(metrics: &Metrics, want: u64) {
    let text = metrics.encode().expect("encode");
    let line = format!("decdn_dispatch_address_validation_retries_total {want}\n");
    assert!(text.contains(&line), "want {line} in {text}");
}

/// Past the limit, an unvalidated direct attempt gets a `Retry`, and each one
/// counts. The next window accepts again.
#[test]
fn a_window_accepts_its_limit_and_the_next_one_starts_over() {
    let (gate, metrics) = gate(2);
    let start = Instant::now();
    for _ in 0..2 {
        assert_eq!(
            gate.judge(true, false, start),
            IncomingFilterOutcome::Accept
        );
    }
    let late = start + WINDOW / 2;
    assert_eq!(gate.judge(true, false, late), IncomingFilterOutcome::Retry);
    assert_eq!(gate.judge(true, false, late), IncomingFilterOutcome::Retry);
    assert_retries(&metrics, 2);

    // The gate opened its window a moment before `start`.
    let next = start + WINDOW;
    for _ in 0..2 {
        assert_eq!(gate.judge(true, false, next), IncomingFilterOutcome::Accept);
    }
    assert_eq!(gate.judge(true, false, next), IncomingFilterOutcome::Retry);
    assert_retries(&metrics, 3);
}

/// A validated attempt and a relayed one pass a spent window, and take no place
/// in a fresh one.
#[test]
fn validated_and_relayed_attempts_pass_uncounted() {
    let (gate, metrics) = gate(1);
    let now = Instant::now();
    for _ in 0..3 {
        assert_eq!(gate.judge(true, true, now), IncomingFilterOutcome::Accept);
        assert_eq!(gate.judge(false, false, now), IncomingFilterOutcome::Accept);
    }
    assert_eq!(gate.judge(true, false, now), IncomingFilterOutcome::Accept);
    assert_eq!(gate.judge(true, false, now), IncomingFilterOutcome::Retry);
    assert_eq!(gate.judge(true, true, now), IncomingFilterOutcome::Accept);
    assert_eq!(gate.judge(false, false, now), IncomingFilterOutcome::Accept);
    assert_retries(&metrics, 1);
}

#[derive(Debug)]
struct HoldOpen;

impl ProtocolHandler for HoldOpen {
    async fn accept(&self, conn: Connection) -> Result<(), AcceptError> {
        conn.closed().await;
        Ok(())
    }
}

/// A router behind a gate of `limit`, and its address.
async fn gated_router(limit: u32) -> (Router, EndpointAddr, Arc<Metrics>) {
    let (gate, metrics) = gate(limit);
    let (ep, addr) = loopback_endpoint(vec![], None).await.expect("bind server");
    let router = Router::builder(ep)
        .incoming_filter(gate.into_filter())
        .accept(ALPN, HoldOpen)
        .spawn();
    (router, addr, metrics)
}

/// An honest dialer answers the `Retry` and connects.
#[tokio::test(flavor = "multi_thread")]
async fn an_honest_dial_connects_through_a_spent_gate() {
    let (router, addr, metrics) = gated_router(0).await;
    let (client, _) = loopback_endpoint(vec![], None).await.expect("bind client");
    let conn = tokio::time::timeout(Duration::from_secs(10), client.connect(addr, ALPN))
        .await
        .expect("dial in time")
        .expect("dial");
    assert_retries(&metrics, 1);
    conn.close(0u32.into(), b"");
    client.close().await;
    router.shutdown().await.expect("shutdown");
}

/// The first flight of a dial to `addr`, caught by a socket that never answers.
async fn unanswered_first_flight(addr: &EndpointAddr) -> Vec<Vec<u8>> {
    let sink = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("sink");
    let target = EndpointAddr::new(addr.id).with_ip_addr(sink.local_addr().expect("sink addr"));
    let (client, _) = loopback_endpoint(vec![], None).await.expect("bind client");
    let dial = tokio::spawn({
        let client = client.clone();
        async move { client.connect(target, ALPN).await }
    });
    let flight = datagrams_until_quiet(&sink).await;
    dial.abort();
    // The sink acknowledges nothing, so a graceful close only waits.
    let _ = tokio::time::timeout(Duration::from_millis(100), client.close()).await;
    flight
}

/// The datagrams `socket` gets: waits up to 5 s for the first, then until none
/// comes for 200 ms.
async fn datagrams_until_quiet(socket: &UdpSocket) -> Vec<Vec<u8>> {
    let mut got = Vec::new();
    let mut buf = vec![0u8; 2048];
    let mut wait = Duration::from_secs(5);
    while let Ok(read) = tokio::time::timeout(wait, socket.recv_from(&mut buf)).await {
        let (len, _) = read.expect("recv");
        got.push(buf[..len].to_vec());
        wait = Duration::from_millis(200);
    }
    got
}

/// What a router behind a gate of `limit` sends back to a first flight whose
/// sender never continues the handshake.
async fn answers_to_unfinished_handshake(limit: u32) -> Vec<Vec<u8>> {
    let (router, addr, _metrics) = gated_router(limit).await;
    let flight = unanswered_first_flight(&addr).await;
    assert!(!flight.is_empty(), "the dial sent nothing");
    let server: SocketAddr = *addr.ip_addrs().next().expect("server address");
    let socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("bind");
    for datagram in &flight {
        socket.send_to(datagram, server).await.expect("send");
    }
    let answers = datagrams_until_quiet(&socket).await;
    // The unfinished handshake would hold a graceful shutdown.
    let _ = tokio::time::timeout(Duration::from_millis(100), router.shutdown()).await;
    answers
}

/// Whether `datagram` is a QUIC v1 `Retry` packet (RFC 9000 § 17.2.5).
fn is_retry(datagram: &[u8]) -> bool {
    datagram[0] & 0xf0 == 0xf0
}

/// Past the limit, an attempt that never continues gets only a `Retry`: no
/// handshake starts for it. Under the limit the node answers with its handshake.
#[tokio::test(flavor = "multi_thread")]
async fn an_unfinished_handshake_past_the_limit_gets_only_a_retry() {
    let (spent, open) = tokio::join!(
        answers_to_unfinished_handshake(0),
        answers_to_unfinished_handshake(u32::MAX),
    );
    assert!(!spent.is_empty(), "a spent gate still answers");
    assert!(spent.iter().all(|datagram| is_retry(datagram)));
    assert!(!open.is_empty(), "an open gate starts the handshake");
    assert!(!open.iter().any(|datagram| is_retry(datagram)));
}
