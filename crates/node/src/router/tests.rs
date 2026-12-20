use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use decdn_client::test_util::loopback_endpoint;
use iroh::endpoint::{Connection, IncomingAddr};
use iroh::protocol::{AcceptError, ProtocolHandler};
use iroh::{Endpoint, EndpointAddr, SecretKey};
use tokio::net::UdpSocket;
use tokio::sync::mpsc;

use super::{HandshakeLimits, Router, needs_proof};
use crate::metrics::Metrics;

const ALPN: &[u8] = b"decdn/test/router";
const PANIC_ALPN: &[u8] = b"decdn/test/router-panic";

/// A deadline no test here reaches.
const LONG: Duration = Duration::from_mins(1);

/// Only a direct attempt without a token needs proof. A relay authenticates its
/// sender.
#[test]
fn only_an_unvalidated_direct_attempt_needs_proof() {
    let direct = IncomingAddr::Ip(SocketAddr::from((Ipv4Addr::LOCALHOST, 4433)));
    let relayed = IncomingAddr::Relay {
        url: "https://relay.example".parse().expect("relay url"),
        endpoint_id: SecretKey::from_bytes(&[7; 32]).public(),
    };
    assert!(needs_proof(&direct, false));
    assert!(!needs_proof(&direct, true));
    assert!(!needs_proof(&relayed, false));
    assert!(!needs_proof(&relayed, true));
}

/// Reports each connection it gets, then holds it open.
#[derive(Debug)]
struct HoldOpen(mpsc::UnboundedSender<()>);

impl ProtocolHandler for HoldOpen {
    async fn accept(&self, conn: Connection) -> Result<(), AcceptError> {
        let _ = self.0.send(());
        conn.closed().await;
        Ok(())
    }
}

#[derive(Debug)]
struct Panics;

impl ProtocolHandler for Panics {
    async fn accept(&self, _: Connection) -> Result<(), AcceptError> {
        panic!("a handler defect")
    }
}

struct Fixture {
    router: Router,
    addr: EndpointAddr,
    metrics: Arc<Metrics>,
    served: mpsc::UnboundedReceiver<()>,
}

async fn fixture(unproven: usize, deadline: Duration) -> Fixture {
    let metrics = Arc::new(Metrics::new());
    let (served_tx, served) = mpsc::unbounded_channel();
    let (ep, addr) = loopback_endpoint(vec![], None).await.expect("bind server");
    let router = Router::spawn(
        ep,
        vec![
            (ALPN, Box::new(HoldOpen(served_tx))),
            (PANIC_ALPN, Box::new(Panics)),
        ],
        HandshakeLimits { unproven, deadline },
        Arc::clone(&metrics),
    );
    Fixture {
        router,
        addr,
        metrics,
        served,
    }
}

impl Fixture {
    /// The value of the counter `name` in the encoded scrape.
    fn counter(&self, name: &str) -> u64 {
        let text = self.metrics.encode().expect("encode");
        text.lines()
            .find_map(|line| line.strip_prefix(name)?.trim().parse().ok())
            .unwrap_or_else(|| panic!("no {name} in {text}"))
    }

    fn retries(&self) -> u64 {
        self.counter("decdn_dispatch_address_validation_retries_total ")
    }

    fn timeouts(&self) -> u64 {
        self.counter("decdn_dispatch_handshake_timeouts_total ")
    }

    /// Dial over `alpn` from a new client.
    async fn dial(&self, alpn: &[u8]) -> (Endpoint, Connection) {
        let (client, _) = loopback_endpoint(vec![], None).await.expect("bind client");
        let dial = client.connect(self.addr.clone(), alpn);
        let conn = tokio::time::timeout(Duration::from_secs(10), dial)
            .await
            .expect("dial in time")
            .expect("dial");
        (client, conn)
    }

    /// Wait until a handler holds one more connection.
    async fn served(&mut self) {
        tokio::time::timeout(Duration::from_secs(10), self.served.recv())
            .await
            .expect("served in time")
            .expect("router runs");
    }

    /// Start a handshake with the first `datagrams` of a real first flight and
    /// never continue it. Returns what the node answers.
    async fn abandon_handshake(&self, datagrams: usize) -> Vec<Vec<u8>> {
        let flight = first_flight(&self.addr).await;
        assert!(flight.len() >= datagrams, "got {} datagrams", flight.len());
        let server = *self.addr.ip_addrs().next().expect("server address");
        let socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .expect("bind");
        for datagram in &flight[..datagrams] {
            socket.send_to(datagram, server).await.expect("send");
        }
        datagrams_until_quiet(&socket).await
    }
}

/// The first flight of a dial to `addr`, caught by a socket that never answers.
async fn first_flight(addr: &EndpointAddr) -> Vec<Vec<u8>> {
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

/// Whether `datagram` is a QUIC v1 `Retry` packet (RFC 9000 § 17.2.5).
fn is_retry(datagram: &[u8]) -> bool {
    datagram[0] & 0xf0 == 0xf0
}

/// An unfinished handshake takes a place under the cap. With the cap full, the
/// next unproven attempt gets only a `Retry`, and an honest dialer answers it
/// and connects.
#[tokio::test(flavor = "multi_thread")]
async fn a_full_cap_asks_for_proof_and_locks_nobody_out() {
    let mut fixture = fixture(1, LONG).await;
    let answers = fixture.abandon_handshake(2).await;
    assert!(!answers.is_empty(), "the node starts the handshake");
    assert!(!answers.iter().any(|datagram| is_retry(datagram)));
    assert_eq!(fixture.retries(), 0);

    let answers = fixture.abandon_handshake(2).await;
    assert!(!answers.is_empty(), "the node still answers");
    assert!(answers.iter().all(|datagram| is_retry(datagram)));
    let before = fixture.retries();
    // One attempt can count twice: the node keeps no state for it, so the
    // second datagram of its first flight can look like a new attempt.
    assert!(before >= 1);

    let _held = fixture.dial(ALPN).await;
    fixture.served().await;
    assert!(fixture.retries() > before);
}

/// The deadline ends a handshake and frees its place, whether the sender stops
/// after its whole first flight or inside it. The QUIC idle timeout of 30 s
/// plays no part.
#[tokio::test(flavor = "multi_thread")]
async fn the_deadline_frees_the_place_of_an_abandoned_handshake() {
    tokio::join!(
        assert_deadline_frees_place(1),
        assert_deadline_frees_place(2),
    );
}

async fn assert_deadline_frees_place(datagrams: usize) {
    let mut fixture = fixture(1, Duration::from_secs(2)).await;
    fixture.abandon_handshake(datagrams).await;
    tokio::time::timeout(Duration::from_secs(10), async {
        while fixture.timeouts() == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the deadline ends the handshake");
    let before = fixture.retries();
    let _held = fixture.dial(ALPN).await;
    fixture.served().await;
    assert_eq!(fixture.retries(), before, "the place is free again");
    assert_eq!(fixture.timeouts(), 1);
}

/// A finished handshake frees its place and outlives the deadline: open
/// connections do not count against the cap.
#[tokio::test(flavor = "multi_thread")]
async fn an_open_connection_holds_no_place_and_has_no_deadline() {
    let deadline = Duration::from_secs(2);
    let mut fixture = fixture(1, deadline).await;
    let (_first_client, first) = fixture.dial(ALPN).await;
    fixture.served().await;
    let _second = fixture.dial(ALPN).await;
    fixture.served().await;
    assert_eq!(fixture.retries(), 0);
    tokio::time::sleep(deadline + Duration::from_millis(200)).await;
    assert!(first.close_reason().is_none(), "the connection stays open");
    assert_eq!(fixture.timeouts(), 0);
}

/// A panic in one connection's handler does not stop the others.
#[tokio::test(flavor = "multi_thread")]
async fn a_handler_panic_does_not_stop_the_loop() {
    let mut fixture = fixture(1, LONG).await;
    let (_client, conn) = fixture.dial(PANIC_ALPN).await;
    conn.closed().await;
    let _held = fixture.dial(ALPN).await;
    fixture.served().await;
}

/// Shutdown ends the open connections and closes the endpoint.
#[tokio::test(flavor = "multi_thread")]
async fn shutdown_closes_open_connections() {
    let mut fixture = fixture(1, LONG).await;
    let (_client, conn) = fixture.dial(ALPN).await;
    fixture.served().await;
    tokio::time::timeout(Duration::from_secs(10), fixture.router.shutdown())
        .await
        .expect("shutdown in time")
        .expect("loop did not panic");
    tokio::time::timeout(Duration::from_secs(10), conn.closed())
        .await
        .expect("the client sees the close");
}
