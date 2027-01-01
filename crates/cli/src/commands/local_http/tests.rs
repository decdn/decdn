use hyper::StatusCode;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};

use super::{
    ACCEPT_RETRY, accept_loop, allowed_hosts, load_or_create_token, serve, text, token_matches,
};

#[test]
fn allowed_hosts_name_the_listen_port_under_every_loopback_name() {
    let hosts = allowed_hosts("127.0.0.1:8484".parse().unwrap());
    for host in ["127.0.0.1:8484", "localhost:8484", "[::1]:8484"] {
        assert!(hosts.iter().any(|h| h == host), "{host}");
    }
    assert!(!hosts.iter().any(|h| h == "evil.example:8484"));
    assert!(!hosts.iter().any(|h| h == "localhost:9999"));
}

#[test]
fn token_matches_only_the_exact_token() {
    let token = "ab".repeat(32);
    assert!(token_matches(&token, &token));
    assert!(!token_matches(&token, &"ac".repeat(32)));
    assert!(!token_matches(&token, &token[..63]));
    assert!(!token_matches(&token, ""));
}

/// A token is made once and read back on every later start, trimmed, so a
/// bookmarked page keeps working across restarts.
#[test]
fn load_or_create_token_keeps_the_token_across_starts() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("token");
    let made = load_or_create_token(&path).unwrap();
    assert_eq!(made.len(), 64);
    assert!(made.bytes().all(|b| b.is_ascii_hexdigit()));
    assert_eq!(load_or_create_token(&path).unwrap(), made);

    let own = "cd".repeat(32);
    std::fs::write(&path, format!("  {own}\n")).unwrap();
    assert_eq!(load_or_create_token(&path).unwrap(), own);
}

/// A file that does not hold a token is refused, not replaced.
#[test]
fn load_or_create_token_refuses_a_file_that_is_not_a_token() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("token");
    std::fs::write(&path, "not-hex").unwrap();
    let err = load_or_create_token(&path).unwrap_err().to_string();
    assert!(err.contains("is not a decdn token"), "{err}");
    assert_eq!(std::fs::read_to_string(&path).unwrap(), "not-hex");
}

/// A token it makes is readable by its owner only.
#[cfg(unix)]
#[test]
fn load_or_create_token_makes_the_file_owner_only() {
    use std::os::unix::fs::PermissionsExt as _;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("token");
    load_or_create_token(&path).unwrap();
    let mode = std::fs::metadata(&path).unwrap().permissions().mode();
    assert_eq!(mode & 0o777, 0o600);
}

/// Send `request` on a fresh connection to `addr` and return the whole
/// answer, read until the server closes.
async fn exchange(addr: std::net::SocketAddr, request: &[u8]) -> String {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream.write_all(request).await.unwrap();
    let mut answer = Vec::new();
    stream.read_to_end(&mut answer).await.unwrap();
    String::from_utf8_lossy(&answer).into_owned()
}

/// `serve` answers each request with its handler, a malformed request does
/// not end the loop, and the loop returns once `stop` resolves.
#[tokio::test]
async fn serve_answers_survives_a_bad_connection_and_stops() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        serve(
            &listener,
            |req| async move { text(StatusCode::OK, &format!("path {}", req.uri().path())) },
            async {
                let _ = stop_rx.await;
            },
        )
        .await;
    });

    let bad = exchange(addr, b"not http at all\r\n\r\n").await;
    assert!(bad.is_empty() || bad.starts_with("HTTP/1.1 400"), "{bad}");

    let good = exchange(
        addr,
        b"GET /metrics HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert!(good.starts_with("HTTP/1.1 200"), "{good}");
    assert!(good.ends_with("path /metrics"), "{good}");

    stop_tx.send(()).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), server)
        .await
        .unwrap()
        .unwrap();
}

/// After an accept error that is not one connection's own, the loop accepts
/// again, and only once [`ACCEPT_RETRY`] has passed. One connection's own
/// error is retried at once.
#[tokio::test(start_paused = true)]
async fn a_failed_accept_is_retried_after_a_pause() {
    use std::io::{Error, ErrorKind};
    let start = tokio::time::Instant::now();
    let accepts = std::sync::Mutex::new(Vec::new());
    let accept = || {
        let nth = {
            let mut accepts = accepts.lock().unwrap();
            accepts.push(start.elapsed());
            accepts.len()
        };
        async move {
            match nth {
                1 => Err(Error::from(ErrorKind::ConnectionAborted)),
                2 | 3 => Err(Error::other("too many open files")),
                _ => std::future::pending::<std::io::Result<TcpStream>>().await,
            }
        }
    };
    accept_loop(
        accept,
        "test",
        |_| async { text(StatusCode::OK, "") },
        tokio::time::sleep(ACCEPT_RETRY * 10),
    )
    .await;
    let zero = std::time::Duration::ZERO;
    assert_eq!(
        *accepts.lock().unwrap(),
        [zero, zero, ACCEPT_RETRY, ACCEPT_RETRY * 2]
    );
}
