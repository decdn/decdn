//! `decdn pool top-up --watch`: the pool keeper. It checks the pool's
//! remaining balance every `--interval-secs` and, below
//! `--low-water-micro-usdc`, tops the pool up by `--amount-micro-usdc` from
//! the keystore's wallet (`topUp` is open to any caller). A top-up it could
//! not confirm holds further top-ups until its nonce settles on-chain (see
//! [`keeper`]). With `--metrics-listen`, it serves its view of the pool at
//! `GET /metrics`.
//!
//! The keystore must own the pool or be one of its issuers: a check against
//! a mistyped pool id, since any wallet can fund any pool. The keeper keeps
//! no buyer-store record, so it runs beside a client or a node, or on its
//! own.

mod chain;
mod clock;
#[cfg(test)]
mod fake_chain;
mod keeper;
mod metrics;
mod money;

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use alloy::primitives::{Address, B256};
use anyhow::Context as _;
use decdn_common::cli::PoolTopUpArgs;
use decdn_common::config::load_file_config;
use hyper::{Method, StatusCode};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

pub(crate) use self::chain::ChainPool;
use self::chain::PoolChain;
#[cfg(test)]
pub(crate) use self::clock::FixedClock;
pub(crate) use self::clock::{Clock, SystemClock};
use self::keeper::{KeeperConfig, KeeperStatus};
pub(crate) use self::money::MicroUsdc;
use super::super::interrupt::stop_signal;
use super::super::local_http::{Body, serve, text, typed};
use super::{ensure_owned, load_buyer_signer, parse_pool_id, resolve_verified_chain};

/// Run the pool keeper until Ctrl-C or SIGTERM. A top-up already sent runs to
/// its end before it returns.
///
/// # Errors
///
/// The chain coordinates do not resolve, the RPC serves another chain, the
/// keystore does not unlock, it neither owns the pool nor is an issuer of it,
/// the metrics address cannot be bound, or accepting a metrics connection
/// fails.
pub(super) async fn watch_cmd(
    args: &PoolTopUpArgs,
    config_path: Option<&Path>,
) -> anyhow::Result<()> {
    let low_water = args
        .low_water_micro_usdc
        .context("--watch needs --low-water-micro-usdc")?;
    let cfg = KeeperConfig {
        low_water: MicroUsdc(low_water),
        refill: MicroUsdc(args.amount_micro_usdc),
        interval: Duration::from_secs(args.interval_secs),
    };
    let pool_id = parse_pool_id(&args.pool_id)?;
    let file = load_file_config(config_path)?;
    let chain = resolve_verified_chain(&args.chain, &file).await?;
    let signer = load_buyer_signer(&chain)?;
    let wallet = signer.address();
    let pool = ChainPool::connect(&chain.rpc_url, chain.deployment(), signer).await?;
    ensure_owner_or_issuer(&pool, pool_id, wallet).await?;

    // Bound before the keeper starts: a bind failure that returned while a
    // top-up was in flight would drop it between the approve and the top-up.
    let metrics = match args.metrics_listen {
        Some(addr) => {
            let listener = TcpListener::bind(addr)
                .await
                .with_context(|| format!("bind {addr}"))?;
            let bound = listener.local_addr().context("read the metrics address")?;
            Some((listener, bound))
        }
        None => None,
    };
    let status = Arc::new(KeeperStatus::default());
    let shutdown = CancellationToken::new();
    let keeper = tokio::spawn(keeper::run(
        Arc::new(pool),
        pool_id,
        cfg,
        Arc::clone(&status),
        shutdown.clone(),
    ));

    println!(
        "decdn pool top-up --watch: pool {pool_id}, wallet {wallet}: below {} µUSDC, add {} \
         µUSDC; checking every {}s",
        cfg.low_water,
        cfg.refill,
        cfg.interval.as_secs(),
    );
    let served = if let Some((listener, addr)) = metrics {
        println!("metrics on http://{addr}/metrics");
        serve(
            &listener,
            move |req| {
                let status = Arc::clone(&status);
                async move { metrics_route(req.method(), req.uri().path(), &status) }
            },
            stop_signal(),
        )
        .await
    } else {
        stop_signal().await;
        Ok(())
    };
    shutdown.cancel();
    // Let a top-up already sent finish before exiting.
    keeper.await.context("join the pool keeper")?;
    served
}

/// The keeper's metrics route: `GET /metrics` answers the exposition, any
/// other request 404.
fn metrics_route(method: &Method, path: &str, status: &KeeperStatus) -> hyper::Response<Body> {
    if method == Method::GET && path == "/metrics" {
        typed(
            StatusCode::OK,
            metrics::render(&status.snapshot()),
            "text/plain; version=0.0.4; charset=utf-8",
        )
    } else {
        text(StatusCode::NOT_FOUND, "not found\n")
    }
}

/// Fail unless `wallet` owns `pool_id` or is one of its issuers.
///
/// # Errors
///
/// A chain read fails, or `wallet` is neither the owner nor an issuer.
pub(crate) async fn ensure_owner_or_issuer(
    pool: &ChainPool,
    pool_id: B256,
    wallet: Address,
) -> anyhow::Result<()> {
    let owner = pool
        .pool_owner(pool_id)
        .await
        .context("read the pool's owner")?;
    if owner == wallet {
        return Ok(());
    }
    let issuer = pool
        .is_issuer(pool_id, wallet)
        .await
        .context("read whether this keystore is an issuer of the pool")?;
    if issuer {
        return Ok(());
    }
    // Names the owner and the keystore, as for any non-owner.
    ensure_owned(owner, wallet, pool_id)
        .context("this keystore is not an issuer of the pool either")
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests;
