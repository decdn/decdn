//! A payment chain for tests: an HTTP RPC that answers the reads the gateway
//! makes of a `PaymentPool` from fixed state.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use alloy::primitives::Address;
use alloy::sol_types::SolCall as _;
use decdn_incentive::PoolId;
use decdn_incentive::payment_pool::PaymentPool;
use http_body_util::BodyExt as _;
use hyper::{Request as HttpRequest, StatusCode, body::Incoming};
use tokio::net::TcpListener;
use tokio::sync::{Semaphore, watch};
use tokio::task::JoinHandle;
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

use super::super::local_http;

/// Answers `getPool` from `pools` (a pool it does not name does not exist),
/// `isIssuer` with no, and `getAuthorization` with `auth`.
pub(crate) struct Chain {
    /// The pools, by id.
    pub(crate) pools: HashMap<PoolId, PaymentPool::Pool>,
    /// Every signer's registration.
    pub(crate) auth: PaymentPool::Authorization,
    /// How long each answer takes.
    pub(crate) delay: Duration,
}

impl Chain {
    /// Pools that `owner` owns, each open with its `remaining` micro-USDC
    /// left of a deposit it spent part of, and no signer registered.
    pub(crate) fn holding(owner: Address, pools: &[(PoolId, u64)]) -> Self {
        let pools = pools
            .iter()
            .map(|&(id, remaining)| (id, open_pool(owner, remaining)))
            .collect();
        let auth = PaymentPool::Authorization {
            cap: 0,
            expiry: 0,
            spent: 0,
        };
        Self {
            pools,
            auth,
            delay: Duration::ZERO,
        }
    }

    /// Serve this chain until the server drops.
    pub(crate) async fn serve(self) -> MockServer {
        let server = MockServer::start().await;
        Mock::given(wiremock::matchers::method("POST"))
            .respond_with(self)
            .mount(&server)
            .await;
        server
    }

    /// Serve this chain, but hold each read until [`HeldChain::answer`] lets
    /// it have its answer.
    pub(crate) async fn serve_held(self) -> HeldChain {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let (arrived, arrivals) = watch::channel(0);
        let gate = Arc::new(Semaphore::new(0));
        let state = Arc::new((self, arrived, Arc::clone(&gate)));
        let handle = move |req: HttpRequest<Incoming>| {
            let state = Arc::clone(&state);
            async move {
                let (chain, arrived, gate) = &*state;
                let body = req.into_body().collect().await.unwrap().to_bytes();
                arrived.send_modify(|n| *n += 1);
                gate.acquire().await.unwrap().forget();
                local_http::json(StatusCode::OK, &chain.answer(&body))
            }
        };
        let server = tokio::spawn(async move {
            local_http::serve(&listener, handle, std::future::pending()).await;
        });
        HeldChain {
            url,
            arrivals,
            gate,
            server,
        }
    }

    /// The JSON-RPC answer to the request `body`.
    fn answer(&self, body: &[u8]) -> serde_json::Value {
        let body: serde_json::Value = serde_json::from_slice(body).unwrap();
        let call = &body["params"][0];
        let data = call["input"].as_str().or(call["data"].as_str()).unwrap();
        let data = alloy::hex::decode(data).unwrap();
        let selector = &data[..4];
        let result = if selector == PaymentPool::getPoolCall::SELECTOR {
            let asked = PaymentPool::getPoolCall::abi_decode(&data).unwrap();
            let pool = self.pools.get(&asked.poolId).cloned();
            let none = PaymentPool::Pool {
                deposit: 0,
                totalRedeemed: 0,
                ..open_pool(Address::ZERO, 0)
            };
            PaymentPool::getPoolCall::abi_encode_returns(&pool.unwrap_or(none))
        } else if selector == PaymentPool::getAuthorizationCall::SELECTOR {
            PaymentPool::getAuthorizationCall::abi_encode_returns(&self.auth)
        } else {
            PaymentPool::isIssuerCall::abi_encode_returns(&false)
        };
        serde_json::json!({
            "jsonrpc": "2.0",
            "id": body["id"],
            "result": alloy::hex::encode_prefixed(result),
        })
    }
}

/// A chain that holds its answers ([`Chain::serve_held`]), until it drops.
pub(crate) struct HeldChain {
    /// Where it answers.
    pub(crate) url: String,
    /// How many reads arrived.
    arrivals: watch::Receiver<usize>,
    /// The reads that may have their answer.
    gate: Arc<Semaphore>,
    server: JoinHandle<()>,
}

impl HeldChain {
    /// Wait until `n` reads arrived.
    pub(crate) async fn arrived(&self, n: usize) {
        let mut arrivals = self.arrivals.clone();
        let wait = arrivals.wait_for(|&arrived| arrived >= n);
        tokio::time::timeout(Duration::from_secs(10), wait)
            .await
            .unwrap()
            .unwrap();
    }

    /// How many reads arrived so far.
    pub(crate) fn reads(&self) -> usize {
        *self.arrivals.borrow()
    }

    /// Answer the read that arrived first of those that wait.
    pub(crate) fn answer_one(&self) {
        self.gate.add_permits(1);
    }

    /// Answer every read, those that arrive later included.
    pub(crate) fn answer(&self) {
        self.gate.add_permits(1_000);
    }
}

impl Drop for HeldChain {
    fn drop(&mut self) {
        self.server.abort();
    }
}

/// An open pool of `owner` with `remaining` micro-USDC left of a deposit it
/// spent part of.
pub(crate) const fn open_pool(owner: Address, remaining: u64) -> PaymentPool::Pool {
    PaymentPool::Pool {
        owner,
        status: PaymentPool::Status::Open,
        disputeDeadline: 0,
        deposit: remaining + 7,
        totalRedeemed: 7,
    }
}

impl Respond for Chain {
    fn respond(&self, request: &Request) -> ResponseTemplate {
        ResponseTemplate::new(200)
            .set_delay(self.delay)
            .set_body_json(self.answer(&request.body))
    }
}
