//! The HTTP API `decdn sponsor` serves.
//!
//! | Route | Token | Answer |
//! |---|---|---|
//! | `POST /v1/capabilities` | yes | `{"signer", "spending_cap", "ttl_secs"}` → `{"token", "spending_cap", "expiry"}` |
//! | `GET /v1/info` | yes | `{"chain_id", "payment_pool"}` |
//! | `GET /healthz` | no | `{"ok": true}` |
//! | `GET /metrics` | no | Prometheus text |
//!
//! The token is `Authorization: Bearer <token>`, compared in constant time.
//! An error is `{"error": "<code>"}`: `bad_request` and `zero` (400),
//! `unauthorized` (401), `not_found` (404), `internal` (500).

use std::sync::Arc;

use alloy::dyn_abi::Eip712Domain;
use alloy::primitives::{Address, B256};
use alloy::signers::local::PrivateKeySigner;
use decdn_common::redact::sanitize_err_chain;
use decdn_incentive::{Capability, CapabilityGrant};
use http_body_util::{BodyExt as _, Limited};
use hyper::{Method, Request, Response, StatusCode, header};
use serde::{Deserialize, Serialize};

use super::clock::{Clock, SystemClock};
use super::keeper::KeeperStatus;
use super::metrics::Metrics;
use super::money::MicroUsdc;
use crate::commands::local_http::{Body, json, token_matches, typed};

/// The largest request body read, in bytes.
const MAX_BODY: usize = 16 * 1024;

/// `POST /v1/capabilities` body.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub(crate) struct IssueRequest {
    /// The delegate key the capability authorizes to sign vouchers.
    pub(crate) signer: Address,
    /// Most the signer may spend, in micro-USDC. 0 is refused.
    pub(crate) spending_cap: MicroUsdc,
    /// Seconds from now until the capability expires. 0 is refused.
    pub(crate) ttl_secs: u64,
}

/// `POST /v1/capabilities` answer.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub(crate) struct IssuedCapability {
    /// The `dcap1:` token to hand to the delegate.
    pub(crate) token: String,
    /// Most the signer may spend, in micro-USDC.
    pub(crate) spending_cap: MicroUsdc,
    /// Unix time, in seconds, the capability expires at.
    pub(crate) expiry: u64,
}

/// `GET /v1/info` answer: the chain and contract the capabilities bind to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
pub(crate) struct Info {
    /// EIP-155 id of the chain the pool is on.
    pub(crate) chain_id: u64,
    /// The `PaymentPool` contract.
    pub(crate) payment_pool: Address,
}

/// An error answer's code.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ErrorCode {
    /// A malformed body or signer.
    BadRequest,
    /// A spending cap or TTL of 0.
    Zero,
    /// A missing or wrong token.
    Unauthorized,
    /// No such route.
    NotFound,
    /// Signing failed.
    Internal,
}

impl ErrorCode {
    /// The code as it appears on the wire and in metrics.
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::BadRequest => "bad_request",
            Self::Zero => "zero",
            Self::Unauthorized => "unauthorized",
            Self::NotFound => "not_found",
            Self::Internal => "internal",
        }
    }

    const fn status(self) -> StatusCode {
        match self {
            Self::BadRequest | Self::Zero => StatusCode::BAD_REQUEST,
            Self::Unauthorized => StatusCode::UNAUTHORIZED,
            Self::NotFound => StatusCode::NOT_FOUND,
            Self::Internal => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }
}

/// What every request shares: the pool owner's key, the pool, the token.
pub(crate) struct Sponsor {
    signer: PrivateKeySigner,
    domain: Eip712Domain,
    pool_id: B256,
    info: Info,
    token: String,
    clock: Arc<dyn Clock>,
    metrics: Metrics,
    keeper: Arc<KeeperStatus>,
}

// By hand: the signer holds a key and the token is a secret.
impl std::fmt::Debug for Sponsor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Sponsor")
            .field("owner", &self.signer.address())
            .field("pool_id", &self.pool_id)
            .field("info", &self.info)
            .finish_non_exhaustive()
    }
}

impl Sponsor {
    /// Sign as `signer`, the owner of `pool_id`, under the `PaymentPool`'s
    /// EIP-712 `domain`, for callers presenting `token`.
    pub(crate) fn new(
        signer: PrivateKeySigner,
        domain: Eip712Domain,
        pool_id: B256,
        chain_id: u64,
        payment_pool: Address,
        token: String,
    ) -> Self {
        Self {
            signer,
            domain,
            pool_id,
            info: Info {
                chain_id,
                payment_pool,
            },
            token,
            clock: Arc::new(SystemClock),
            metrics: Metrics::default(),
            keeper: Arc::default(),
        }
    }

    /// The same sponsor, reading time from `clock`.
    #[cfg(test)]
    pub(crate) fn with_clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.clock = clock;
        self
    }

    /// The status the pool keeper publishes and `GET /metrics` reads.
    pub(crate) fn keeper_status(&self) -> Arc<KeeperStatus> {
        Arc::clone(&self.keeper)
    }

    /// Answer one request.
    pub(crate) async fn handle<B>(&self, req: Request<B>) -> Response<Body>
    where
        B: hyper::body::Body + Send,
        B::Data: Send,
        B::Error: std::error::Error + Send + Sync + 'static,
    {
        let path = req.uri().path().to_owned();
        match (req.method(), path.as_str()) {
            (&Method::GET, "/healthz") => json(StatusCode::OK, &serde_json::json!({ "ok": true })),
            (&Method::GET, "/metrics") => typed(
                StatusCode::OK,
                self.metrics.render(&self.keeper.snapshot()),
                "text/plain; version=0.0.4; charset=utf-8",
            ),
            (&Method::GET, "/v1/info") => match self.authorize(&req) {
                Ok(()) => json(StatusCode::OK, &self.info),
                Err(code) => self.error(code),
            },
            (&Method::POST, "/v1/capabilities") => {
                let result = match self.authorize(&req) {
                    Ok(()) => self.issue(req.into_body()).await,
                    Err(code) => Err(code),
                };
                match result {
                    Ok(issued) => {
                        self.metrics.issued();
                        json(StatusCode::OK, &issued)
                    }
                    Err(code) => self.error(code),
                }
            }
            _ => self.error(ErrorCode::NotFound),
        }
    }

    /// Whether `req` carries the bearer token.
    fn authorize<B>(&self, req: &Request<B>) -> Result<(), ErrorCode> {
        let presented = req
            .headers()
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(bearer_token);
        match presented {
            Some(t) if token_matches(&self.token, t) => Ok(()),
            _ => Err(ErrorCode::Unauthorized),
        }
    }

    async fn issue<B>(&self, body: B) -> Result<IssuedCapability, ErrorCode>
    where
        B: hyper::body::Body + Send,
        B::Data: Send,
        B::Error: std::error::Error + Send + Sync + 'static,
    {
        let bytes = Limited::new(body, MAX_BODY)
            .collect()
            .await
            .map_err(|_| ErrorCode::BadRequest)?
            .to_bytes();
        let req: IssueRequest =
            serde_json::from_slice(&bytes).map_err(|_| ErrorCode::BadRequest)?;
        if req.signer == Address::ZERO {
            return Err(ErrorCode::BadRequest);
        }
        if req.spending_cap.0 == 0 || req.ttl_secs == 0 {
            return Err(ErrorCode::Zero);
        }
        let expiry = self.clock.now_unix().saturating_add(req.ttl_secs);
        let signed = Capability {
            signer: req.signer,
            spending_cap: req.spending_cap.0,
            pool_id: self.pool_id,
            expiry,
        }
        .sign_async(&self.signer, &self.domain)
        .await
        .map_err(|e| {
            tracing::error!(
                "capability signing failed: {}",
                sanitize_err_chain(&anyhow::Error::new(e))
            );
            ErrorCode::Internal
        })?;
        Ok(IssuedCapability {
            token: CapabilityGrant::from_signed_capability(&signed).to_token(),
            spending_cap: req.spending_cap,
            expiry,
        })
    }

    fn error(&self, code: ErrorCode) -> Response<Body> {
        self.metrics.error(code);
        json(
            code.status(),
            &serde_json::json!({ "error": code.as_str() }),
        )
    }
}

/// The token from an `Authorization` value with a case-insensitive `Bearer`
/// scheme (RFC 7235).
fn bearer_token(value: &str) -> Option<&str> {
    let (scheme, token) = value.split_once(' ')?;
    scheme
        .eq_ignore_ascii_case("bearer")
        .then_some(token.trim())
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]
mod tests;
