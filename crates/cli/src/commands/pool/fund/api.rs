//! The three routes of a gateway's HTTP API that funding it needs:
//! `GET /_delegate`, `PUT /_capability` and `GET /_status`.
//!
//! The delegate key a capability is signed for comes from the gateway's
//! answer, so the answer must come from the host the operator named: `https`
//! with the certificate verified, or plain `http` to a loopback IP address,
//! and no redirect. Everything a gateway answers is read up to a bound, and
//! its text is stripped of control characters before it reaches a terminal
//! or a log.

use std::time::Duration;

use alloy::primitives::Address;
use anyhow::Context as _;
use decdn_incentive::PoolId;
use reqwest::{Method, StatusCode, header};
use url::{Host, Url};

use super::super::super::gateway::RegisterRequest;
use super::super::terms::Terms;

/// How long one request may take. A registration waits on the gateway's own
/// chain reads.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// The most bytes read of one answer. `/_status` lists every capability,
/// pointer and pull, so it can run to megabytes.
const MAX_ANSWER_BYTES: usize = 16 << 20;

/// The most characters of a refusal's text an error repeats.
const MAX_REFUSAL_CHARS: usize = 512;

/// A gateway at one origin.
#[derive(Debug, Clone)]
pub(super) struct GatewayApi {
    origin: Url,
    http: reqwest::Client,
}

/// An answer with another status than the request asks for.
#[derive(Debug)]
pub(super) struct Refusal {
    /// The request's method and URL.
    what: String,
    /// The answer's status.
    pub(super) status: StatusCode,
    /// The answer's text, as [`printable`] leaves it.
    reason: String,
}

impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}: {}", self.what, self.status, self.reason)
    }
}

impl std::error::Error for Refusal {}

/// The body of `GET /_delegate`.
#[derive(serde::Deserialize)]
struct Pending {
    address: Address,
}

/// What `GET /_status` says about the capabilities a gateway holds. The
/// fields this command does not read are ignored.
#[derive(Debug, Clone, Default, serde::Deserialize)]
pub(super) struct Funding {
    /// The capabilities it holds.
    capabilities: Vec<Held>,
    /// What each key spent; `None` when the gateway could not read its store.
    pools: Option<Spending>,
    /// Why `pools` is `None`.
    #[serde(default)]
    pool_error: Option<String>,
}

/// One capability a gateway holds.
#[derive(Debug, Clone, serde::Deserialize)]
struct Held {
    pool: PoolId,
    signer: Address,
    cap: u64,
    expiry: u64,
    /// The hosts it pays for; absent when it pays for any request.
    #[serde(default)]
    hosts: Vec<String>,
}

/// The part of `/_status`'s `pools` that lists each key's spend.
#[derive(Debug, Clone, Default, serde::Deserialize)]
struct Spending {
    delegate_lanes: Vec<KeySpend>,
}

/// What one delegate key signed for in one pool.
#[derive(Debug, Clone, serde::Deserialize)]
struct KeySpend {
    signer: Address,
    pool_id: PoolId,
    spent_micro_usdc: u64,
}

impl Funding {
    /// Whether the gateway holds the capability signed under `terms` for
    /// `signer`, valid until `expiry`. The key alone does not tell: two
    /// registrants can read the same pending key, and the gateway keeps the
    /// capability of the first.
    pub(super) fn holds(&self, terms: &Terms, signer: Address, expiry: u64) -> bool {
        self.capabilities.iter().any(|held| {
            held.signer == signer
                && held.pool == terms.pool_id
                && held.expiry == expiry
                && held.cap == terms.cap
                && held.hosts == terms.hosts
        })
    }

    /// What `signer` spent from `pool`, in micro-USDC: 0 for a key the
    /// gateway lists no spend for.
    ///
    /// # Errors
    ///
    /// The gateway could not read its store.
    pub(super) fn spent(&self, signer: Address, pool: PoolId) -> anyhow::Result<u64> {
        let Some(spending) = &self.pools else {
            anyhow::bail!(
                "the gateway could not read what its capabilities spent: {}",
                printable(self.pool_error.as_deref().unwrap_or("no reason given"))
            );
        };
        Ok(spending
            .delegate_lanes
            .iter()
            .find(|spent| spent.signer == signer && spent.pool_id == pool)
            .map_or(0, |spent| spent.spent_micro_usdc))
    }
}

impl GatewayApi {
    /// The gateway at `origin`.
    ///
    /// # Errors
    ///
    /// `origin` is not an `https` origin, nor an `http` one on a loopback IP
    /// address; or the HTTP client cannot be built.
    pub(super) fn new(origin: &Url) -> anyhow::Result<Self> {
        anyhow::ensure!(
            matches!(origin.scheme(), "http" | "https")
                && origin.has_host()
                && origin.username().is_empty()
                && origin.password().is_none()
                && origin.path() == "/"
                && origin.query().is_none()
                && origin.fragment().is_none(),
            "--gateway is an https origin with no path, such as https://gw1.example.com"
        );
        let plain = origin.scheme() == "http";
        anyhow::ensure!(
            !plain || is_loopback(origin),
            "--gateway takes plain http for a loopback IP address only, such as \
             http://127.0.0.1:8484: pass the https origin of {origin}, so the key the \
             capability is signed for comes from that host"
        );
        let mut http = reqwest::Client::builder()
            .timeout(REQUEST_TIMEOUT)
            .redirect(reqwest::redirect::Policy::none());
        if plain {
            // A proxy from the environment would carry a loopback request off
            // the machine in the clear.
            http = http.no_proxy();
        }
        Ok(Self {
            origin: origin.clone(),
            http: http.build().context("build the HTTP client")?,
        })
    }

    /// The origin, as messages name it.
    pub(super) const fn origin(&self) -> &Url {
        &self.origin
    }

    /// The gateway's pending key.
    ///
    /// # Errors
    ///
    /// The gateway does not answer 200, or its answer names no address.
    pub(super) async fn pending(&self) -> anyhow::Result<Address> {
        let body = self
            .send(Method::GET, "_delegate", None, StatusCode::OK)
            .await?;
        let pending: Pending =
            serde_json::from_slice(&body).context("read the gateway's pending key")?;
        anyhow::ensure!(
            !pending.address.is_zero(),
            "the gateway's pending key is the zero address"
        );
        Ok(pending.address)
    }

    /// Register a capability.
    ///
    /// # Errors
    ///
    /// The gateway does not answer 201: a [`Refusal`] when it answers with
    /// another status that is no redirect. It can hold the capability all the
    /// same, as when its answer is lost.
    pub(super) async fn register(&self, registration: &RegisterRequest) -> anyhow::Result<()> {
        let body = serde_json::to_vec(registration).context("encode the registration")?;
        self.send(Method::PUT, "_capability", Some(body), StatusCode::CREATED)
            .await?;
        Ok(())
    }

    /// What the gateway holds and spent.
    ///
    /// # Errors
    ///
    /// The gateway does not answer 200, or its answer is no `/_status`.
    pub(super) async fn funding(&self) -> anyhow::Result<Funding> {
        let body = self
            .send(Method::GET, "_status", None, StatusCode::OK)
            .await?;
        serde_json::from_slice(&body).context("read the gateway's /_status")
    }

    /// Send one request and return the body of an answer with status `want`.
    async fn send(
        &self,
        method: Method,
        path: &str,
        body: Option<Vec<u8>>,
        want: StatusCode,
    ) -> anyhow::Result<Vec<u8>> {
        let url = self.origin.join(path).context("the gateway's URL")?;
        let what = format!("{method} {url}");
        let mut request = self.http.request(method, url);
        if let Some(body) = body {
            request = request
                .header(header::CONTENT_TYPE, "application/json")
                .body(body);
        }
        let mut response = request
            .send()
            .await
            .map_err(reqwest::Error::without_url)
            .with_context(|| what.clone())?;
        let status = response.status();
        if status.is_redirection() {
            let location = response
                .headers()
                .get(header::LOCATION)
                .and_then(|l| l.to_str().ok())
                .unwrap_or("elsewhere");
            anyhow::bail!(
                "{what}: the gateway redirects to {}, and a redirect is refused: pass the \
                 origin the gateway serves as --gateway",
                printable(location)
            );
        }
        let mut answer = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(reqwest::Error::without_url)
            .with_context(|| format!("{what}: read the answer"))?
        {
            anyhow::ensure!(
                answer.len().saturating_add(chunk.len()) <= MAX_ANSWER_BYTES,
                "{what}: the answer passes {MAX_ANSWER_BYTES} bytes"
            );
            answer.extend_from_slice(&chunk);
        }
        if status != want {
            return Err(Refusal {
                what,
                status,
                reason: printable(&String::from_utf8_lossy(&answer)),
            }
            .into());
        }
        Ok(answer)
    }
}

/// Whether `origin`'s host is a loopback IP address. A name is not one: what
/// it resolves to is the resolver's choice.
fn is_loopback(origin: &Url) -> bool {
    match origin.host() {
        Some(Host::Ipv4(ip)) => ip.is_loopback(),
        Some(Host::Ipv6(ip)) => ip.is_loopback(),
        Some(Host::Domain(_)) | None => false,
    }
}

/// The first [`MAX_REFUSAL_CHARS`] characters of `text`, trimmed, with each
/// control character as a space: what a gateway sends must not drive the
/// operator's terminal.
fn printable(text: &str) -> String {
    text.trim()
        .chars()
        .take(MAX_REFUSAL_CHARS)
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect()
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests;
