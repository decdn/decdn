//! `decdn pool assign --gateway`: fund a `decdn gateway`, once or, with
//! `--watch`, for as long as the command runs.
//!
//! A gateway holds its keys and capabilities in memory, so it needs a new
//! capability after each restart, and before the current one is spent or
//! expires. `--watch` checks it every `--interval-secs` and registers one when
//! it is due ([`keeper`]). One process funds one gateway under one set of
//! terms.
//!
//! A gateway that lies about what it holds gets a capability at every check,
//! so under `--watch` it can take the whole pool. Only the pool's balance
//! bounds that, which is why an operator gives each gateway its own pool.
//!
//! `--watch` runs unattended, so it logs at `info` unless `-v`, `--log-level`
//! or `RUST_LOG` asks otherwise (see `main`). It sends no transaction, so it
//! stops at once.

mod api;
mod keeper;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;

use alloy::primitives::Address;
use alloy::signers::local::PrivateKeySigner;
use anyhow::Context as _;
use decdn_common::cli::PoolAssignArgs;
use decdn_incentive::Deployment;
use hyper::{Method, StatusCode};
use tokio::net::TcpListener;
use url::Url;

use self::api::GatewayApi;
use self::keeper::{Keeper, KeeperConfig, KeeperStatus};
use super::super::interrupt::StopSignals;
use super::super::local_http::{Body, serve, text, typed};
use super::Resolved;
use super::terms::{Issued, Terms};

/// The gateway an `assign` funds, and how: what the flags alone decide,
/// checked before the keystore is unlocked.
pub(super) struct Fund {
    api: GatewayApi,
    /// The keeper's settings under `--watch`.
    watch: Option<KeeperConfig>,
    metrics_listen: Option<SocketAddr>,
    /// Whether to take the time from the local clock alone.
    offline: bool,
}

impl Fund {
    /// The funding of `gateway` that `args` name.
    ///
    /// # Errors
    ///
    /// `gateway` is no origin a key can be read from ([`GatewayApi::new`]), or
    /// the `--watch` flags contradict each other ([`KeeperConfig::from_args`]).
    pub(super) fn new(gateway: &Url, args: &PoolAssignArgs) -> anyhow::Result<Self> {
        Ok(Self {
            api: GatewayApi::new(gateway)?,
            watch: args
                .watch
                .then(|| KeeperConfig::from_args(args))
                .transpose()?,
            metrics_listen: args.metrics_listen,
            offline: args.offline,
        })
    }

    /// Whether the command keeps running.
    pub(super) const fn watches(&self) -> bool {
        self.watch.is_some()
    }

    /// Sign a capability for the gateway's pending key, valid until the Unix
    /// second `expiry`, and register it. Returns the key and what was signed.
    ///
    /// # Errors
    ///
    /// The gateway does not answer, or refuses the capability. Once the
    /// capability is sent, the error names it and says how to look for it,
    /// because a second run signs another full cap.
    pub(super) async fn once(
        &self,
        terms: &Terms,
        keystore: &PrivateKeySigner,
        deployment: Deployment,
        expiry: u64,
    ) -> anyhow::Result<(Address, Issued)> {
        let delegate = self.api.pending().await?;
        let issued = terms.issue(keystore, deployment, delegate, expiry)?;
        let registration = issued
            .registration
            .as_ref()
            .context("--gateway needs --host or --any-host")?;
        self.api.register(registration).await.with_context(|| {
            // The route alone: error output redacts a full URL.
            format!(
                "{}; look for it in the gateway's GET /_capability before you run this again, \
                 which signs another full cap",
                sent_to(delegate, terms.cap, expiry),
            )
        })?;
        Ok((delegate, issued))
    }

    /// Keep the gateway funded until Ctrl-C or SIGTERM.
    ///
    /// # Errors
    ///
    /// Before the first check: the command was not given `--watch`, the stop
    /// signals do not install, or the metrics address cannot be bound. After
    /// it, none: a failed check is logged and retried.
    pub(super) async fn watch(
        self,
        terms: Terms,
        keystore: PrivateKeySigner,
        chain: &Resolved,
    ) -> anyhow::Result<()> {
        let cfg = self.watch.context("--watch was not given")?;
        let mut stop = StopSignals::install()?;
        let metrics = match self.metrics_listen {
            Some(addr) => Some(
                TcpListener::bind(addr)
                    .await
                    .with_context(|| format!("bind {addr}"))?,
            ),
            None => None,
        };
        println!(
            "decdn pool assign --watch: gateway {}, pool {}, signed by {}; checking every {}s",
            self.api.origin(),
            terms.pool_id,
            keystore.address(),
            cfg.interval.as_secs(),
        );
        if let Some(listener) = &metrics {
            let addr = listener.local_addr().context("read the metrics address")?;
            println!("metrics on http://{addr}/metrics");
        }

        let status = Arc::new(KeeperStatus::default());
        let keeper = Keeper {
            api: self.api,
            terms,
            keystore,
            deployment: chain.deployment(),
            rpc_url: (!self.offline).then(|| chain.rpc_url.clone()),
            cfg,
            status: Arc::clone(&status),
            sent: HashMap::new(),
        };
        let serving = async move {
            match metrics {
                Some(listener) => {
                    serve(
                        &listener,
                        move |req| {
                            let status = Arc::clone(&status);
                            async move { metrics_route(req.method(), req.uri().path(), &status) }
                        },
                        stop.recv(),
                    )
                    .await;
                }
                None => stop.recv().await,
            }
        };
        tokio::select! {
            never = keeper.run() => match never {},
            () = serving => Ok(()),
        }
    }
}

/// What an error says of a capability that was sent and not confirmed.
fn sent_to(signer: Address, cap: u64, expiry: u64) -> String {
    format!(
        "the gateway did not confirm the capability for signer {signer} (cap {cap} µUSDC, expiry \
         {expiry}), and may hold it"
    )
}

/// The keeper's metrics route: `GET /metrics` answers the exposition, any
/// other request 404.
fn metrics_route(method: &Method, path: &str, status: &KeeperStatus) -> hyper::Response<Body> {
    if method == Method::GET && path == "/metrics" {
        typed(
            StatusCode::OK,
            status.render(),
            "text/plain; version=0.0.4; charset=utf-8",
        )
    } else {
        text(StatusCode::NOT_FOUND, "not found\n")
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests;
