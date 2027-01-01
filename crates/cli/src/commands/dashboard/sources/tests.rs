use std::convert::Infallible;

use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use jsonrpsee::types::ErrorObjectOwned;

use super::super::super::activity::{Paid, PullKind, PullRecord, PullState};
use super::super::super::local_http::{Body, json, text};
use super::*;

fn record(started: u64, updated: u64, state: PullState) -> PullRecord {
    PullRecord {
        uri: "decdn:00".to_owned(),
        kind: PullKind::Blob,
        output: "out".to_owned(),
        pid: 1,
        started_unix_ms: started,
        updated_unix_ms: updated,
        state,
        received_bytes: 0,
        downloaded_bytes: 0,
        resumed_bytes: 0,
        reused_bytes: 0,
        expected_bytes: None,
        paid: Paid::default(),
        nodes: Vec::new(),
    }
}

fn write_record(dir: &Path, record: &PullRecord) {
    let path = dir.join(format!("{}-{}.json", record.started_unix_ms, record.pid));
    std::fs::write(path, serde_json::to_vec(record).unwrap()).unwrap();
}

/// Running records are active, the rest recent; a running record whose
/// heartbeat stopped is marked stale.
#[test]
fn pulls_split_running_from_ended() {
    let dir = tempfile::tempdir().unwrap();
    let now = activity::now_ms();
    write_record(dir.path(), &record(now - 3, now, PullState::Running));
    write_record(
        dir.path(),
        &record(now - 2, now - 60_000, PullState::Running),
    );
    let done = PullState::Done {
        finished_unix_ms: now,
    };
    write_record(dir.path(), &record(now - 1, now, done.clone()));
    let section = read_pulls(dir.path());
    assert_eq!(section.active.len(), 2);
    assert_eq!(section.recent.len(), 1);
    let stale: Vec<_> = section.active.iter().map(|v| v.stale).collect();
    assert_eq!(stale, [true, false], "newest first");
    assert_eq!(section.recent[0].record.state, done);
    assert_eq!(section.error, None);
}

/// A file that does not read as a record is named with why, beside the
/// records that do.
#[test]
fn an_unreadable_record_is_named_with_why() {
    let dir = tempfile::tempdir().unwrap();
    let now = activity::now_ms();
    write_record(dir.path(), &record(now, now, PullState::Running));
    let torn = dir.path().join("1-1.json");
    std::fs::write(&torn, br#"{"uri":"decdn:00","#).unwrap();
    let section = read_pulls(dir.path());
    assert_eq!(section.active.len(), 1);
    let [unreadable] = section.unreadable.as_slice() else {
        panic!("one unreadable file: {section:?}");
    };
    assert_eq!(unreadable.path, torn.display().to_string());
    assert!(unreadable.error.contains("EOF"), "{unreadable:?}");
}

/// A directory that cannot be listed says why, rather than reading as no
/// pulls.
#[test]
fn an_unlistable_pulls_directory_says_why() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("file");
    std::fs::write(&file, b"").unwrap();
    let section = read_pulls(&file);
    assert!(section.error.is_some(), "{section:?}");
    assert!(section.active.is_empty() && section.recent.is_empty());
}

/// Serve `answer` for every request on a loopback port; its address.
async fn serve(answer: fn(&Request<hyper::body::Incoming>) -> Response<Body>) -> Url {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            tokio::spawn(async move {
                let service =
                    service_fn(move |req| async move { Ok::<_, Infallible>(answer(&req)) });
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    });
    Url::parse(&format!("http://{addr}/_status")).unwrap()
}

fn client() -> reqwest::Client {
    decdn_common::tls::install_crypto_provider();
    http_client().unwrap()
}

/// A gateway that answers with a gateway's `/_status` body.
fn gateway(_: &Request<hyper::body::Incoming>) -> Response<Body> {
    json(
        StatusCode::OK,
        &serde_json::json!({ "mode": "loopback", "counters": { "requests_ok": 1 } }),
    )
}

fn closed_port() -> std::net::SocketAddr {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    addr
}

/// Nothing listening is no gateway.
#[tokio::test]
async fn a_closed_port_is_no_gateway() {
    let url = Url::parse(&format!("http://{}/_status", closed_port())).unwrap();
    assert!(matches!(
        ask_gateway(&client(), url).await,
        GatewayState::Absent
    ));
}

/// A name that does not resolve is an error, not a gateway that is not
/// running, and the error keeps its cause.
#[tokio::test]
async fn a_name_that_does_not_resolve_is_an_error() {
    let url = Url::parse("http://decdn-dashboard-test.invalid/_status").unwrap();
    match ask_gateway(&client(), url).await {
        GatewayState::Error { message } => assert!(message.contains(':'), "{message}"),
        other => panic!("{other:?}"),
    }
}

/// The gateway's body passes through; any other answer is an error, a
/// refusal included, and so is a body that is no gateway's.
#[tokio::test]
async fn the_gateway_answers_through() {
    let url = serve(gateway).await;
    match ask_gateway(&client(), url).await {
        GatewayState::Up { status } => assert_eq!(status["mode"], "loopback"),
        other => panic!("{other:?}"),
    }

    let refusing = serve(|_| text(StatusCode::UNAUTHORIZED, "token required\n")).await;
    match ask_gateway(&client(), refusing).await {
        GatewayState::Error { message } => assert!(message.contains("401"), "{message}"),
        other => panic!("{other:?}"),
    }

    let other = serve(|_| json(StatusCode::OK, &serde_json::json!({ "hello": 1 }))).await;
    assert!(matches!(
        ask_gateway(&client(), other).await,
        GatewayState::Error { .. }
    ));
}

fn sources() -> Sources {
    Sources::new(&Targets {
        pulls_dir: None,
        gateway: Url::parse("http://127.0.0.1:8484").unwrap(),
        admin_url: "http://127.0.0.1:9191".to_owned(),
        admin_token: TokenSource::Unlocated("a test".to_owned()),
        metrics_url: "http://127.0.0.1:9090/metrics".to_owned(),
        chain: Err("no chain".to_owned()),
    })
}

/// A node that reports no operator has no seat to read, which is not a
/// failure of the read.
#[tokio::test]
async fn a_seat_needs_the_reported_operator() {
    let target = ChainTarget {
        rpc_url: "http://127.0.0.1:1".to_owned(),
        registry: alloy::primitives::Address::repeat_byte(0x01),
        origin_assignment: None,
        backed: Vec::new(),
    };
    match seat_read(&target, None).await {
        Read::Unconfigured { message } => assert!(message.contains("operator"), "{message}"),
        other => panic!("{other:?}"),
    }
}

/// A seat read that fails says why, on one line.
#[tokio::test]
async fn a_failed_seat_read_is_an_error() {
    let target = ChainTarget {
        rpc_url: "http://127.0.0.1:1".to_owned(),
        registry: alloy::primitives::Address::repeat_byte(0x01),
        origin_assignment: None,
        backed: Vec::new(),
    };
    match seat_read(&target, Some("0x0202020202020202020202020202020202020202")).await {
        Read::Error { message } => assert!(!message.contains('\n'), "{message}"),
        other => panic!("{other:?}"),
    }
    match seat_read(&target, Some("not an address")).await {
        Read::Error { message } => assert!(message.contains("operator_address"), "{message}"),
        other => panic!("{other:?}"),
    }
}

/// One ask records what the gateway answered and when.
#[tokio::test]
async fn a_tick_records_the_answer() {
    let url = serve(gateway).await;
    let sources = sources();
    gateway_tick(&sources, &client(), url).await;
    let section = sources.gateway.read().unwrap();
    assert!(matches!(section.state, GatewayState::Up { .. }));
    assert!(section.updated_unix_ms.is_some());
}

fn call<T>(code: i32) -> Result<T, JsonRpcClientError> {
    Err(JsonRpcClientError::Call(ErrorObjectOwned::owned::<()>(
        code,
        "not wired",
        None,
    )))
}

/// A connection to `url` that has no token to send.
fn no_token_conn(url: &str) -> AdminConn {
    let source = TokenSource::Unlocated("a test".to_owned());
    AdminConn::dial(url.to_owned(), FAST_TIMEOUT, source).unwrap()
}

/// An admin error code that means the node runs without the feature is
/// `unconfigured`; any other error is an error.
#[test]
fn a_missing_feature_is_unconfigured_not_an_error() {
    let admin = no_token_conn("http://127.0.0.1:9191");
    for code in [
        BUYER_POOL_UNAVAILABLE_CODE,
        EARNINGS_UNAVAILABLE_CODE,
        DHT_UNAVAILABLE_CODE,
    ] {
        let part = part::<()>(&admin, call(code));
        assert!(
            matches!(part.read(), Read::Unconfigured { message } if message == "not wired"),
            "{code}"
        );
    }
    let part = part::<()>(&admin, call(-32_007));
    assert!(matches!(part.read(), Read::Error { .. }));
}

/// A refused health call is no node; any other failure is a node in error,
/// with why; an answer is a node that is up.
#[tokio::test]
async fn the_node_state_follows_the_health_call() {
    let url = format!("http://{}", closed_port());
    let admin = no_token_conn(&url);
    let health = admin.client.health().await;
    let refused = matches!(
        &health,
        Err(JsonRpcClientError::Transport(inner)) if is_connection_refused(inner.as_ref())
    );
    assert!(refused, "{health:?}");
    let health = part(&admin, health);
    assert_eq!(node_state(&health, refused), NodeState::Absent);

    let failed = part::<()>(&admin, call(-32_000));
    assert!(matches!(
        node_state(&failed, false),
        NodeState::Error { ref message } if message.contains("-32000")
    ));
    assert_eq!(
        node_state(&Part::now(Read::Ok { value: () }), false),
        NodeState::Up
    );
    assert_eq!(
        node_state(&Part::<()>::waiting(), false),
        NodeState::Waiting
    );
}

/// A node's admin server on `addr` as a start of node `id` runs it: with a
/// new token in `data_dir`.
async fn start_node(
    id: u8,
    addr: std::net::SocketAddr,
    data_dir: &Path,
) -> (
    std::net::SocketAddr,
    tokio::sync::oneshot::Sender<()>,
    tokio::task::JoinHandle<()>,
) {
    use decdn_node::admin::{AdminState, DrainTrigger, bind_with_token};

    let (listener, token) = bind_with_token(addr, data_dir).unwrap();
    let addr = listener.local_addr().unwrap();
    let cache = decdn_cache::CacheEngine::open(&data_dir.join("cache"), Vec::new(), 1)
        .await
        .unwrap();
    let state = AdminState::new(
        [id; 32],
        Instant::now(),
        cache,
        None,
        Arc::new(DrainTrigger::new()),
        Arc::new(decdn_node::metrics::Metrics::new()),
        None,
    );
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        decdn_node::admin::serve(listener, state, token, stopped)
            .await
            .unwrap();
    });
    (addr, stop, server)
}

/// Move the clock to each poller's next read until `seen` holds of the node's
/// section.
async fn until(sources: &Sources, seen: impl Fn(&NodeSection) -> bool) {
    for _ in 0..50 {
        if seen(&sources.node.read().unwrap()) {
            return;
        }
        // The reads themselves run on the real clock: a paused one would jump
        // to their deadline while the answer is on its way.
        tokio::time::sleep(Duration::from_millis(100)).await;
        tokio::time::pause();
        tokio::time::advance(NODE_SLOW_EVERY).await;
        tokio::time::resume();
    }
    panic!("never seen: {:?}", sources.node.read().unwrap());
}

/// A node that starts again has a new token. Both of the node's pollers take
/// it, so the page comes back without a restart of the dashboard.
#[tokio::test]
async fn the_node_comes_back_after_it_starts_again() {
    decdn_common::tls::install_crypto_provider();
    let dir = tempfile::tempdir().unwrap();
    let any_port = std::net::SocketAddr::from(([127, 0, 0, 1], 0));
    let (addr, stop, server) = start_node(0x11, any_port, dir.path()).await;

    let sources = Arc::new(sources());
    let source = TokenSource::File {
        path: decdn_common::admin_token::AdminToken::path_in(dir.path()),
        given: false,
    };
    let admin = |timeout| AdminConn::dial(format!("http://{addr}"), timeout, source.clone());
    tokio::spawn(poll_node_fast(
        Arc::clone(&sources),
        (admin(FAST_TIMEOUT).unwrap(), http_client().unwrap()),
        format!("http://{}/metrics", closed_port()),
    ));
    tokio::spawn(poll_node_slow(
        Arc::clone(&sources),
        admin(SLOW_TIMEOUT).unwrap(),
        Err("no chain".to_owned()),
    ));
    let is_node = |section: &NodeSection, id: &str| {
        section.state == NodeState::Up
            && matches!(section.health.read(), Read::Ok { value } if value.node_id == id.repeat(32))
            && matches!(section.lanes.read(), Read::Ok { .. })
    };
    until(&sources, |section| is_node(section, "11")).await;

    stop.send(()).unwrap();
    server.await.unwrap();
    until(&sources, |section| {
        section.state == NodeState::Absent && matches!(section.lanes.read(), Read::Error { .. })
    })
    .await;

    let (_, _stop, _server) = start_node(0x22, addr, dir.path()).await;
    until(&sources, |section| is_node(section, "22")).await;
}

/// The dashboard's pollers keep the token file to this host too, over every
/// round of reads. `0.0.0.0` reaches the node here without being loopback.
#[cfg(unix)]
#[tokio::test]
async fn another_host_gets_only_the_token_of_the_env_var() {
    use decdn_common::admin_token::AdminToken;

    decdn_common::tls::install_crypto_provider();
    let dir = tempfile::tempdir().unwrap();
    let any_port = std::net::SocketAddr::from(([127, 0, 0, 1], 0));
    let (addr, _stop, _server) = start_node(0x11, any_port, dir.path()).await;
    let token_file = AdminToken::path_in(dir.path());
    let token = AdminToken::read_from(&token_file).unwrap();
    let start = |admin_token| {
        let targets = Targets {
            pulls_dir: None,
            gateway: Url::parse(&format!("http://{}", closed_port())).unwrap(),
            admin_url: format!("http://0.0.0.0:{}", addr.port()),
            admin_token,
            metrics_url: format!("http://{}/metrics", closed_port()),
            chain: Err("no chain".to_owned()),
        };
        let sources = Arc::new(Sources::new(&targets));
        spawn(&sources, targets).unwrap();
        sources
    };

    let sources = start(TokenSource::File {
        path: token_file,
        given: false,
    });
    for _ in 0..2 {
        until(&sources, |section| {
            matches!(&section.state, NodeState::Error { message } if message.contains("does not name 127.0.0.1"))
                && matches!(
                    section.lanes.read(),
                    Read::Error { message } if message.contains("does not name 127.0.0.1")
                )
        })
        .await;
        *write(&sources.node) = self::sources().node.into_inner().unwrap();
    }

    let sources = start(TokenSource::Env(Some(token)));
    until(&sources, |section| {
        section.state == NodeState::Up && matches!(section.lanes.read(), Read::Ok { .. })
    })
    .await;
}
