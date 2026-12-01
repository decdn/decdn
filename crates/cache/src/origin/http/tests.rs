use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use super::*;
use crate::origin::log_capture::LogBuffer;

/// Mount a `GET` of `/{name}` answering `response`.
async fn mount_get(server: &MockServer, name: String, response: ResponseTemplate) {
    Mock::given(method("GET"))
        .and(path(format!("/{name}")))
        .respond_with(response)
        .mount(server)
        .await;
}

/// The request covering the first KiB of an object.
const FIRST_KIB: OriginRangeRequest = OriginRangeRequest {
    fetch_start: 0,
    fetch_end: 1024,
};

/// A `403` read as a missing object logs at warn the first time on an origin
/// and at debug after that; clones share the state. The warn is the
/// operator's only record that the origin's permissions may hide objects.
#[test]
fn forbidden_logs_warn_once_then_debug() -> anyhow::Result<()> {
    let logs = LogBuffer::default();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(logs.clone())
        .with_ansi(false)
        .with_max_level(tracing::Level::DEBUG)
        .finish();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    tracing::subscriber::with_default(subscriber, || {
        let _guard = runtime.enter();
        let origin = HttpOrigin::parse("http://127.0.0.1:1")?;
        let clone = origin.clone();
        origin.log_forbidden("http://127.0.0.1:1/a.bin");
        clone.log_forbidden("http://127.0.0.1:1/b.bin");
        anyhow::Ok(())
    })?;

    let text = logs.contents();
    let lines: Vec<&str> = text
        .lines()
        .filter(|l| l.contains("answered 403"))
        .collect();
    anyhow::ensure!(
        matches!(
            lines.as_slice(),
            [first, second] if first.contains("WARN") && second.contains("DEBUG")
        ),
        "expected one WARN then one DEBUG 403 line:\n{text}"
    );
    Ok(())
}

/// A ranged GET 503 is a transient fault. See `get_range_bytes`.
#[tokio::test]
async fn read_range_5xx_is_a_transient_fault() -> anyhow::Result<()> {
    let server = MockServer::start().await;
    mount_get(&server, "blob".to_owned(), ResponseTemplate::new(503)).await;
    let origin = HttpOrigin::parse(&server.uri())?;

    match origin.read_range("blob", FIRST_KIB).await {
        Err(err) => anyhow::ensure!(
            err.is_transient(),
            "a 503 must classify as Transient; got a permanent fault: {err}"
        ),
        Ok(fetch) => anyhow::bail!("a 503 must fault, got Ok({fetch:?})"),
    }
    Ok(())
}

/// A `401` on a ranged GET is a permanent fault: it reads the same on every
/// request and is not a missing key.
#[tokio::test]
async fn read_range_401_is_a_permanent_fault() -> anyhow::Result<()> {
    let server = MockServer::start().await;
    mount_get(&server, "blob".to_owned(), ResponseTemplate::new(401)).await;
    let origin = HttpOrigin::parse(&server.uri())?;

    match origin.read_range("blob", FIRST_KIB).await {
        Err(err) => anyhow::ensure!(!err.is_transient(), "a 401 is permanent: {err}"),
        Ok(fetch) => anyhow::bail!("a 401 must fault, got Ok({fetch:?})"),
    }
    Ok(())
}

/// An origin that ignores `Range` and answers `200` with the whole object is
/// a permanent fault: the range path needs byte ranges.
#[tokio::test]
async fn read_range_200_is_a_permanent_fault() -> anyhow::Result<()> {
    let server = MockServer::start().await;
    mount_get(
        &server,
        "blob".to_owned(),
        ResponseTemplate::new(200).set_body_bytes(vec![0u8; 4096]),
    )
    .await;
    let origin = HttpOrigin::parse(&server.uri())?;

    match origin.read_range("blob", FIRST_KIB).await {
        Err(err) => anyhow::ensure!(
            !err.is_transient() && format!("{err:#}").contains("not 206"),
            "a 200 range answer must be a permanent fault: {err:#}"
        ),
        Ok(fetch) => anyhow::bail!("a 200 range answer must fault, got Ok({fetch:?})"),
    }
    Ok(())
}

/// A `206` with a body shorter than the requested span is a permanent fault.
#[tokio::test]
async fn read_range_wrong_length_206_is_a_permanent_fault() -> anyhow::Result<()> {
    let server = MockServer::start().await;
    mount_get(
        &server,
        "blob".to_owned(),
        ResponseTemplate::new(206).set_body_bytes(vec![0u8; 100]),
    )
    .await;
    let origin = HttpOrigin::parse(&server.uri())?;

    match origin.read_range("blob", FIRST_KIB).await {
        Err(err) => anyhow::ensure!(!err.is_transient(), "a short 206 is permanent: {err}"),
        Ok(fetch) => anyhow::bail!("a short 206 must fault, got Ok({fetch:?})"),
    }
    Ok(())
}

/// 5xx, 408 and 429 are retriable; every other status is not. Shared by the
/// prefix and the ranged GETs.
#[test]
fn is_transient_status_classification_matches_rfc_9110() -> anyhow::Result<()> {
    for code in [500, 503, 599, 408, 429] {
        let status = StatusCode::from_u16(code)?;
        anyhow::ensure!(is_transient_status(status), "{code} must be transient");
    }
    for code in [400, 401, 403, 404, 409, 200, 304] {
        let status = StatusCode::from_u16(code)?;
        anyhow::ensure!(!is_transient_status(status), "{code} must not be transient");
    }
    Ok(())
}

/// A prefix read returns the object; a `404` is no object (`None`), a `403`
/// a permanent fault and a `503` a transient one. The `.meta` prefix read is
/// the presence answer, so a refused read must never read as an absence.
#[tokio::test]
async fn read_prefix_classifies_its_status() -> anyhow::Result<()> {
    let server = MockServer::start().await;
    let origin = HttpOrigin::parse(&server.uri())?;

    mount_get(
        &server,
        "present".to_owned(),
        ResponseTemplate::new(206).set_body_bytes(b"meta".to_vec()),
    )
    .await;
    anyhow::ensure!(
        origin.read_prefix("present", 64).await?.as_deref() == Some(b"meta".as_slice()),
        "a 206 must return the object"
    );

    mount_get(&server, "missing".to_owned(), ResponseTemplate::new(404)).await;
    anyhow::ensure!(
        origin.read_prefix("missing", 64).await?.is_none(),
        "a 404 must be no object"
    );

    mount_get(&server, "refused".to_owned(), ResponseTemplate::new(403)).await;
    match origin.read_prefix("refused", 64).await {
        Err(err) => anyhow::ensure!(!err.is_transient(), "a 403 is permanent: {err}"),
        Ok(got) => anyhow::bail!("a 403 must fault, got Ok({got:?})"),
    }

    mount_get(&server, "outage".to_owned(), ResponseTemplate::new(503)).await;
    match origin.read_prefix("outage", 64).await {
        Err(err) => anyhow::ensure!(err.is_transient(), "a 503 is transient: {err}"),
        Ok(got) => anyhow::bail!("a 503 must fault, got Ok({got:?})"),
    }
    Ok(())
}

/// `DEFAULT_USER_AGENT` (#435, in the `decdn-config-types` leaf crate per
/// #578) embeds that crate's `CARGO_PKG_VERSION` so origin operators can
/// attribute pull-through traffic. The `decdn-node/` prefix is the stable
/// contract: operators grep it in access logs.
#[test]
fn default_user_agent_has_expected_prefix_and_version() -> anyhow::Result<()> {
    anyhow::ensure!(
        DEFAULT_USER_AGENT.starts_with("decdn-node/"),
        "got: {DEFAULT_USER_AGENT}"
    );
    anyhow::ensure!(
        DEFAULT_USER_AGENT.len() > "decdn-node/".len(),
        "version segment missing: {DEFAULT_USER_AGENT}"
    );
    Ok(())
}

/// `HttpOrigin::new_with_user_agent` accepts a non-default UA without
/// erroring on a typical operator-supplied value.
#[tokio::test]
async fn new_with_user_agent_accepts_custom_value() -> anyhow::Result<()> {
    let url = parse_origin_url("https://origin.example/")?;
    let _origin = HttpOrigin::new_with_user_agent(url, "MyCdn/1.0 (+ops@example.com)")?;
    Ok(())
}

/// Building an origin outside a tokio runtime is an error, never a panic:
/// the origin has no runtime to own its connections.
#[test]
fn new_outside_a_runtime_is_an_error() -> anyhow::Result<()> {
    let url = parse_origin_url("https://origin.example/")?;
    anyhow::ensure!(HttpOrigin::new(url).is_err(), "built outside a runtime");
    Ok(())
}

/// Resolve `received_requests()` or fail: `None` means wiremock recording is
/// off, and then an empty list proves nothing about the SSRF defence.
async fn received(server: &MockServer) -> anyhow::Result<Vec<wiremock::Request>> {
    server
        .received_requests()
        .await
        .ok_or_else(|| anyhow::anyhow!("wiremock recording is disabled"))
}

/// A redirect is a permanent fault on every read, and the client never
/// contacts its target (#579): a compromised origin could point a 3xx at
/// cloud metadata or an internal service, and the request itself is the SSRF
/// primitive. One request reaches the source per read, so the test cannot
/// pass on a client that failed before it sent anything.
#[tokio::test]
async fn redirects_are_refused_without_contacting_the_target() -> anyhow::Result<()> {
    for status in [301u16, 302, 307] {
        let target = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(vec![0u8; 1024]))
            .mount(&target)
            .await;
        let source = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(
                ResponseTemplate::new(status)
                    .insert_header("Location", format!("{}/elsewhere", target.uri()).as_str()),
            )
            .mount(&source)
            .await;
        let origin = HttpOrigin::parse(&source.uri())?;

        let prefix = origin.read_prefix(".decdn/ab/x.meta", 64).await;
        let range = origin.read_range("media/a.bin", FIRST_KIB).await;
        for (read, err) in [("prefix", prefix.err()), ("range", range.err())] {
            let Some(err) = err else {
                anyhow::bail!("a {status} on the {read} read must fault");
            };
            anyhow::ensure!(!err.is_transient(), "a {status} is permanent: {err}");
            anyhow::ensure!(
                format!("{err:#}").contains("redirects are disabled"),
                "the {read} fault must name the redirect: {err:#}"
            );
        }
        anyhow::ensure!(
            received(&target).await?.is_empty(),
            "a {status} target must not be contacted"
        );
        anyhow::ensure!(
            received(&source).await?.len() == 2,
            "each read sends exactly one request to the source"
        );
    }
    Ok(())
}

/// A redirect to an internal address faults at the status check: the only
/// request that leaves the client goes to the source.
#[tokio::test]
async fn a_redirect_to_an_internal_address_is_refused() -> anyhow::Result<()> {
    let source = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(
            ResponseTemplate::new(302).insert_header("Location", "http://127.0.0.1:1/internal"),
        )
        .mount(&source)
        .await;
    let origin = HttpOrigin::parse(&source.uri())?
        .with_timeouts(Duration::from_secs(10), Duration::from_secs(5));

    match origin.read_prefix(".decdn/ab/x.meta", 64).await {
        Err(err) => anyhow::ensure!(!err.is_transient(), "a redirect is permanent: {err}"),
        Ok(got) => anyhow::bail!("a redirect must fault, got Ok({got:?})"),
    }
    anyhow::ensure!(
        received(&source).await?.len() == 1,
        "exactly one request reaches the source; redirects may be followed"
    );
    Ok(())
}

/// Bind an ephemeral port, accept one connection and never write to it, so
/// the TCP handshake completes but no status line arrives.
async fn spawn_silent_server() -> anyhow::Result<std::net::SocketAddr> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    tokio::spawn(async move {
        if let Ok((sock, _)) = listener.accept().await {
            let _sock = sock;
            std::future::pending::<()>().await;
        }
    });
    Ok(addr)
}

/// Bind an ephemeral port, answer one request with headers and a short first
/// chunk, then hang, so the next body read stalls.
async fn spawn_stall_after_partial_body_server() -> anyhow::Result<std::net::SocketAddr> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    tokio::spawn(async move {
        let Ok((mut sock, _)) = listener.accept().await else {
            return;
        };
        let mut buf = [0u8; 4096];
        loop {
            match sock.read(&mut buf).await {
                Ok(0) | Err(_) => return,
                Ok(n) => {
                    let seen = buf.get(..n).unwrap_or(&[]);
                    if seen.windows(4).any(|w| w == b"\r\n\r\n") {
                        break;
                    }
                }
            }
        }
        let resp = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n4\r\nABCD\r\n";
        let _ = sock.write_all(resp).await;
        let _sock = sock;
        std::future::pending::<()>().await;
    });
    Ok(addr)
}

/// An origin that accepts the connection and never answers is a transient
/// fault once the headers timeout fires, so a stalled `.meta` read faults
/// rather than hangs the open.
#[tokio::test]
async fn response_headers_timeout_fires_on_a_silent_origin() -> anyhow::Result<()> {
    let addr = spawn_silent_server().await?;
    let origin = HttpOrigin::parse(&format!("http://{addr}/"))?
        .with_timeouts(Duration::from_millis(200), Duration::from_secs(30));

    match origin.read_prefix(".decdn/ab/x.meta", 64).await {
        Err(err) => {
            anyhow::ensure!(err.is_transient(), "a headers timeout is transient: {err}");
            anyhow::ensure!(
                format!("{err:#}").contains("headers timed out"),
                "the fault must name the headers timeout: {err:#}"
            );
        }
        Ok(got) => anyhow::bail!("a silent origin must fault, got Ok({got:?})"),
    }
    Ok(())
}

/// An origin that stalls mid-body is a transient fault once the chunk-idle
/// timeout fires, so a stalled read faults rather than hangs the serve leg.
#[tokio::test]
async fn chunk_idle_timeout_fires_when_the_origin_stalls_mid_body() -> anyhow::Result<()> {
    let addr = spawn_stall_after_partial_body_server().await?;
    let origin = HttpOrigin::parse(&format!("http://{addr}/"))?
        .with_timeouts(Duration::from_secs(30), Duration::from_millis(200));

    match origin.read_prefix(".decdn/ab/x.meta", 1 << 20).await {
        Err(err) => {
            anyhow::ensure!(err.is_transient(), "a stalled body is transient: {err}");
            anyhow::ensure!(
                format!("{err:#}").contains("body read stalled"),
                "the fault must name the stall: {err:#}"
            );
        }
        Ok(got) => anyhow::bail!("a stalled origin must fault, got Ok({got:?})"),
    }
    Ok(())
}

/// A `404` or a `403` on a ranged read is a missing object: an origin in
/// front of a bucket without list permission answers 403 for a missing key,
/// and the presence answer already came from the `.meta` header.
#[tokio::test]
async fn read_range_404_and_403_are_not_found() -> anyhow::Result<()> {
    let server = MockServer::start().await;
    let origin = HttpOrigin::parse(&server.uri())?;
    for status in [404u16, 403] {
        let key = format!("missing-{status}");
        mount_get(&server, key.clone(), ResponseTemplate::new(status)).await;
        anyhow::ensure!(
            matches!(
                origin.read_range(&key, FIRST_KIB).await?,
                OriginRangeFetch::NotFound
            ),
            "{status} on a ranged read must be NotFound"
        );
    }
    Ok(())
}

/// Each key segment is percent-encoded onto the base URL.
#[tokio::test]
async fn http_percent_encodes_segments() -> anyhow::Result<()> {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(206).set_body_bytes(b"abcd".to_vec()))
        .mount(&server)
        .await;
    let origin = HttpOrigin::parse(&server.uri())?;

    match origin
        .read_range(
            "dir/a b#c.iso",
            OriginRangeRequest {
                fetch_start: 0,
                fetch_end: 4,
            },
        )
        .await?
    {
        OriginRangeFetch::Ranged { data } => anyhow::ensure!(data.as_ref() == b"abcd"),
        OriginRangeFetch::NotFound => anyhow::bail!("expected Ranged, got NotFound"),
    }
    let requests = server
        .received_requests()
        .await
        .ok_or_else(|| anyhow::anyhow!("request recording is off"))?;
    let first = requests
        .first()
        .ok_or_else(|| anyhow::anyhow!("no request arrived"))?;
    anyhow::ensure!(
        first.url.path() == "/dir/a%20b%23c.iso",
        "path was {}",
        first.url.path()
    );
    Ok(())
}

/// A key segment of `..` is refused before any request.
#[tokio::test]
async fn http_rejects_dot_dot_segment() -> anyhow::Result<()> {
    let server = MockServer::start().await;
    let origin = HttpOrigin::parse(&server.uri())?;
    let err = origin.read_prefix("a/../b", 16).await;
    anyhow::ensure!(
        matches!(err, Err(OriginPullError::Permanent(_))),
        "got: {err:?}"
    );
    Ok(())
}

/// A prefix read asks for `Range: bytes=0-(max-1)` and returns the body; an
/// origin that ignores `Range` and answers `200` is cut to `max` bytes.
#[tokio::test]
async fn http_read_prefix_returns_at_most_max() -> anyhow::Result<()> {
    let server = MockServer::start().await;
    mount_get(
        &server,
        "ranged".to_owned(),
        ResponseTemplate::new(206).set_body_bytes(b"hel".to_vec()),
    )
    .await;
    mount_get(
        &server,
        "whole".to_owned(),
        ResponseTemplate::new(200).set_body_bytes(b"hello world".to_vec()),
    )
    .await;
    mount_get(&server, "empty".to_owned(), ResponseTemplate::new(416)).await;
    mount_get(&server, "gone".to_owned(), ResponseTemplate::new(404)).await;
    let origin = HttpOrigin::parse(&server.uri())?;

    let got = origin.read_prefix("ranged", 3).await?;
    anyhow::ensure!(got.as_deref() == Some(b"hel".as_slice()), "got: {got:?}");
    let got = origin.read_prefix("whole", 5).await?;
    anyhow::ensure!(got.as_deref() == Some(b"hello".as_slice()), "got: {got:?}");
    let got = origin.read_prefix("empty", 5).await?;
    anyhow::ensure!(got.as_deref() == Some(b"".as_slice()), "got: {got:?}");
    anyhow::ensure!(origin.read_prefix("gone", 5).await?.is_none());

    let requests = server
        .received_requests()
        .await
        .ok_or_else(|| anyhow::anyhow!("request recording is off"))?;
    let range = requests
        .iter()
        .find(|r| r.url.path() == "/ranged")
        .and_then(|r| r.headers.get("range"))
        .and_then(|v| v.to_str().ok());
    anyhow::ensure!(range == Some("bytes=0-2"), "range header was {range:?}");
    Ok(())
}
