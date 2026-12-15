//! `GET /_status`: one JSON read of what the gateway holds and did, for
//! `decdn dashboard` and the operator. Every gateway answers it on its bare
//! host with no token, and on `--metrics-listen`.

use std::net::SocketAddr;
use std::time::Duration;

use alloy::primitives::Address;
use decdn_common::redact::sanitize_err_chain;
use serde::Serialize;

use super::metrics::Counters;
use super::pointer::Held;
use super::worker::PoolSnapshot;
use super::{ActivePullView, Capability, Gateway};

/// How long `/_status` waits for the worker to read the store. A read past
/// it fills `pool_error` and leaves `pools` `null`.
const POOL_QUERY_TIMEOUT: Duration = Duration::from_secs(5);

/// Which gateway answers.
#[derive(Debug, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Mode {
    /// Serves one user's browser from a loopback address.
    Loopback,
    /// Serves the public from `--public-url`.
    Public,
}

/// The body of `GET /_status`.
#[derive(Serialize)]
pub(super) struct Status {
    mode: Mode,
    /// The `decdn` version.
    version: &'static str,
    /// When the gateway started, Unix seconds.
    started_unix: u64,
    uptime_secs: u64,
    /// The main listener's address.
    listen: SocketAddr,
    /// The payment chain of `payment_pool`.
    chain_id: u64,
    /// The first configured payment pool. A capability draws from whichever
    /// configured pool its owner signature names.
    #[serde(serialize_with = "super::eip55")]
    payment_pool: Address,
    counters: Counters,
    /// The pulls in flight, oldest first.
    active_pulls: Vec<ActivePullView>,
    /// The capabilities the gateway holds, in the order it pays with them.
    capabilities: Vec<Capability>,
    /// A public gateway's pointers; `None` on loopback.
    pointers: Option<Vec<Held>>,
    /// What the buyer-pool store holds; `None` when it could not be read.
    pools: Option<PoolSnapshot>,
    /// Why `pools` is `None`.
    pool_error: Option<String>,
}

impl Gateway {
    /// Gather the status. The store read runs on the pull worker, bounded
    /// by [`POOL_QUERY_TIMEOUT`].
    pub(super) async fn status(&self) -> Status {
        let delegates = self.delegates().lanes();
        let (pools, pool_error) =
            match tokio::time::timeout(POOL_QUERY_TIMEOUT, self.pulls.pools(delegates)).await {
                Ok(Ok(pools)) => (Some(pools), None),
                Ok(Err(e)) => (None, Some(sanitize_err_chain(&e))),
                Err(_) => (None, Some("the store read timed out".to_owned())),
            };
        Status {
            mode: if self.public() {
                Mode::Public
            } else {
                Mode::Loopback
            },
            version: env!("CARGO_PKG_VERSION"),
            started_unix: self.started_unix,
            uptime_secs: self.started.elapsed().as_secs(),
            listen: self.listen,
            chain_id: self
                .chain
                .payment_pools
                .first()
                .map_or(self.chain.governance.chain_id, |pool| {
                    pool.deployment.chain_id
                }),
            payment_pool: self
                .chain
                .payment_pools
                .first()
                .map_or(Address::ZERO, |pool| pool.deployment.payment_pool),
            counters: self.metrics.snapshot(),
            active_pulls: self.active_pulls(),
            capabilities: self.capabilities(),
            pointers: self.public.as_ref().map(|p| p.pointers.all()),
            pools,
            pool_error,
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests;
