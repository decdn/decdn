//! An HTTP layer that answers only the admin RPC requests that carry the
//! node's token.
//!
//! The token is in a file that only the node's user and root can read
//! ([`decdn_common::admin_token`]), so a request that carries it comes from
//! one of them. Another local user does not have the token, and neither does a
//! web page, whatever `Host` or `Origin` its request names. The layer answers
//! every other request `401` before the RPC server reads its body.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use decdn_common::admin_token::{AdminToken, TOKEN_HEADER};
use hyper::HeaderMap;
use jsonrpsee::core::BoxError;
use jsonrpsee::server::http::response;
use jsonrpsee::server::{HttpRequest, HttpResponse};
use tower::{Layer, Service};

/// Tower layer that wraps the admin RPC service in [`RequireToken`].
#[derive(Debug, Clone)]
pub(crate) struct RequireTokenLayer {
    token: Arc<AdminToken>,
}

impl RequireTokenLayer {
    /// Ask every request for `token`.
    pub(crate) fn new(token: AdminToken) -> Self {
        Self {
            token: Arc::new(token),
        }
    }
}

impl<S> Layer<S> for RequireTokenLayer {
    type Service = RequireToken<S>;

    fn layer(&self, inner: S) -> Self::Service {
        RequireToken {
            inner,
            token: Arc::clone(&self.token),
        }
    }
}

/// Passes a request that carries the token to `inner` and answers `401` to
/// every other one.
#[derive(Debug, Clone)]
pub(crate) struct RequireToken<S> {
    inner: S,
    token: Arc<AdminToken>,
}

impl<S, B> Service<HttpRequest<B>> for RequireToken<S>
where
    S: Service<HttpRequest<B>, Response = HttpResponse>,
    S::Error: Into<BoxError> + 'static,
    S::Future: Send + 'static,
{
    type Response = HttpResponse;
    type Error = BoxError;
    type Future = Pin<Box<dyn Future<Output = Result<HttpResponse, BoxError>> + Send + 'static>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx).map_err(Into::into)
    }

    fn call(&mut self, request: HttpRequest<B>) -> Self::Future {
        if !carries_token(request.headers(), &self.token) {
            tracing::debug!("admin RPC: refused a request without the node's token");
            return Box::pin(async { Ok(token_required()) });
        }
        let call = self.inner.call(request);
        Box::pin(async move { call.await.map_err(Into::into) })
    }
}

/// Whether `headers` carry `token` in [`TOKEN_HEADER`].
fn carries_token(headers: &HeaderMap, token: &AdminToken) -> bool {
    headers
        .get(TOKEN_HEADER)
        .and_then(|given| given.to_str().ok())
        .is_some_and(|given| token.matches(given))
}

/// The `401` for a request without the token, with a body that says where the
/// token is.
fn token_required() -> HttpResponse {
    HttpResponse::builder()
        .status(hyper::StatusCode::UNAUTHORIZED)
        .header(hyper::header::CONTENT_TYPE, "text/plain")
        .body(
            "The admin RPC asks for the node's token in the x-decdn-token header. \
             The token is in admin.token in the node's data directory. The decdn \
             CLI sends it.\n"
                .into(),
        )
        .unwrap_or_else(|_| response::denied())
}
