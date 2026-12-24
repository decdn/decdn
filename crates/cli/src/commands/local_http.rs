//! What the CLI's HTTP servers share: the token their operator routes ask
//! for, the `Host` names a loopback listener answers, the plain responses
//! they build, and the accept loop that `decdn gateway`,
//! `decdn pool top-up --watch` and `decdn pool assign --watch` run
//! ([`serve`]).

use std::convert::Infallible;
use std::net::SocketAddr;
use std::path::Path;
use std::time::Duration;

use anyhow::Context as _;
use http_body_util::combinators::BoxBody;
use http_body_util::{BodyExt as _, Full};
use hyper::body::{Bytes, Incoming};
use hyper::header::HeaderMap;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode, header};
use hyper_util::rt::{TokioIo, TokioTimer};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpListener;

/// The request header carrying a loopback server's token.
pub(crate) const TOKEN_HEADER: &str = "x-decdn-token";

/// The body of every response these servers build.
pub(crate) type Body = BoxBody<Bytes, std::io::Error>;

/// The `Host` header values a server on `listen` answers: its own loopback
/// address under each name a browser may use. Anything else is a
/// DNS-rebinding attempt.
pub(crate) fn allowed_hosts(listen: SocketAddr) -> Vec<String> {
    let port = listen.port();
    vec![
        listen.to_string(),
        format!("localhost:{port}"),
        format!("127.0.0.1:{port}"),
        format!("[::1]:{port}"),
    ]
}

/// The request's `Host` header, or `""` when it has none the server can
/// read.
pub(crate) fn host_header(headers: &HeaderMap) -> &str {
    headers
        .get(header::HOST)
        .and_then(|h| h.to_str().ok())
        .unwrap_or("")
}

/// Create `dir` owner-only.
pub(crate) fn private_dir(dir: &Path) -> anyhow::Result<()> {
    std::fs::create_dir_all(dir).with_context(|| format!("create {}", dir.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))
            .with_context(|| format!("restrict {}", dir.display()))?;
    }
    Ok(())
}

/// The token in `path`, or a fresh random one written there owner-only.
pub(crate) fn load_or_create_token(path: &Path) -> anyhow::Result<String> {
    if let Ok(token) = std::fs::read_to_string(path) {
        let token = token.trim().to_owned();
        anyhow::ensure!(
            token.len() == 64 && token.bytes().all(|b| b.is_ascii_hexdigit()),
            "{} is not a decdn token; delete it to make a new one",
            path.display()
        );
        return Ok(token);
    }
    let token = alloy::hex::encode(rand::random::<[u8; 32]>());
    std::fs::write(path, &token).with_context(|| format!("write {}", path.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
            .with_context(|| format!("restrict {}", path.display()))?;
    }
    Ok(token)
}

/// Compare `given` with `token` without leaking where they differ.
pub(crate) fn token_matches(token: &str, given: &str) -> bool {
    token.len() == given.len()
        && token
            .bytes()
            .zip(given.bytes())
            .fold(0u8, |acc, (a, b)| acc | (a ^ b))
            == 0
}

/// Whether `headers` carry `token` in [`TOKEN_HEADER`].
pub(crate) fn carries_token(headers: &HeaderMap, token: &str) -> bool {
    headers
        .get(TOKEN_HEADER)
        .and_then(|t| t.to_str().ok())
        .is_some_and(|given| token_matches(token, given))
}

pub(crate) fn full(body: String) -> Body {
    Full::new(Bytes::from(body))
        .map_err(|never| match never {})
        .boxed()
}

pub(crate) fn text(status: StatusCode, body: &str) -> Response<Body> {
    typed(status, body.to_owned(), "text/plain; charset=utf-8")
}

pub(crate) fn json<T: serde::Serialize + ?Sized>(status: StatusCode, value: &T) -> Response<Body> {
    let body = serde_json::to_string(value).unwrap_or_else(|_| "null".into());
    typed(status, body, "application/json")
}

pub(crate) fn typed(
    status: StatusCode,
    body: String,
    content_type: &'static str,
) -> Response<Body> {
    let mut response = Response::new(full(body));
    *response.status_mut() = status;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        header::HeaderValue::from_static(content_type),
    );
    response
}

/// How long [`serve`] waits after an accept error that is not one
/// connection's own fault (out of file descriptors, out of memory) before it
/// accepts again.
const ACCEPT_RETRY: Duration = Duration::from_secs(1);

/// Accept HTTP/1 connections on `listener` and answer every request with
/// `handle`, until `stop` resolves. Each connection runs on its own task; one
/// that sends no complete header within 10 s, or fails, is dropped and logged
/// at debug. Connections already accepted are not awaited when `stop`
/// resolves.
///
/// A failed accept never ends the loop. One connection's failure (reset or
/// aborted before it was accepted) is skipped. Any other (out of file
/// descriptors, out of memory) is logged at error, and the loop accepts again
/// after [`ACCEPT_RETRY`], so the process keeps the work and the state it
/// holds in memory.
pub(crate) async fn serve<H, F>(listener: &TcpListener, handle: H, stop: impl Future<Output = ()>)
where
    H: Fn(Request<Incoming>) -> F + Clone + Send + 'static,
    F: Future<Output = Response<Body>> + Send + 'static,
{
    let listen = listener
        .local_addr()
        .map_or_else(|_| "unknown".to_owned(), |addr| addr.to_string());
    let accept = || async { listener.accept().await.map(|(stream, _)| stream) };
    accept_loop(accept, &listen, handle, stop).await;
}

/// [`serve`] over the connections `accept` yields. `listen` names the
/// listener in the log.
async fn accept_loop<A, S, H, F>(
    accept: impl Fn() -> A,
    listen: &str,
    handle: H,
    stop: impl Future<Output = ()>,
) where
    A: Future<Output = std::io::Result<S>>,
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    H: Fn(Request<Incoming>) -> F + Clone + Send + 'static,
    F: Future<Output = Response<Body>> + Send + 'static,
{
    tokio::pin!(stop);
    loop {
        let accepted = tokio::select! {
            accepted = accept() => accepted,
            () = &mut stop => return,
        };
        let stream = match accepted {
            Ok(stream) => stream,
            Err(e) if connection_error(&e) => continue,
            Err(e) => {
                tracing::error!(error = %e, listen, "accept a connection failed; retrying");
                tokio::select! {
                    () = tokio::time::sleep(ACCEPT_RETRY) => continue,
                    () = &mut stop => return,
                }
            }
        };
        let handle = handle.clone();
        let listen = listen.to_owned();
        tokio::spawn(async move {
            let service = service_fn(move |req| {
                let response = handle(req);
                async move { Ok::<_, Infallible>(response.await) }
            });
            if let Err(e) = hyper::server::conn::http1::Builder::new()
                .timer(TokioTimer::new())
                .header_read_timeout(Duration::from_secs(10))
                .serve_connection(TokioIo::new(stream), service)
                .await
            {
                tracing::debug!(error = %e, listen, "HTTP connection ended");
            }
        });
    }
}

/// Whether an accept error is one connection's own failure, which the next
/// accept does not repeat.
fn connection_error(e: &std::io::Error) -> bool {
    matches!(
        e.kind(),
        std::io::ErrorKind::ConnectionRefused
            | std::io::ErrorKind::ConnectionAborted
            | std::io::ErrorKind::ConnectionReset
            | std::io::ErrorKind::Interrupted
    )
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests;
