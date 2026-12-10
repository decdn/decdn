//! `decdn pool top-up --watch`: the pool keeper. It checks the pool's
//! remaining balance every `--interval-secs` and, below
//! `--low-water-micro-usdc`, tops the pool up by `--amount-micro-usdc` from
//! the keystore's wallet (`topUp` is open to any caller). A top-up it could
//! not confirm holds further top-ups until its nonce settles on-chain (see
//! [`keeper`]). With `--metrics-listen`, it serves its view of the pool at
//! `GET /metrics`.
//!
//! The keystore must own the pool or be one of its issuers: a check against
//! a mistyped pool id, since any wallet can fund any pool. The keeper opens
//! no buyer store, so it takes no store lock and runs beside a client or a
//! node on the same data dir, or on its own; its top-ups reach no local pool
//! record.
//!
//! The keeper runs unattended, so it logs at `info` unless `-v`,
//! `--log-level` or `RUST_LOG` asks otherwise (see `main`). It stops with an
//! error when the keeper task ends on its own, or when a top-up it could not
//! confirm is still held: a restart forgets the hold.

mod chain;
mod clock;
#[cfg(test)]
mod fake_chain;
mod keeper;
mod metrics;
mod money;

use std::fmt::Display;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use alloy::primitives::{Address, B256};
use anyhow::Context as _;
use decdn_common::cli::PoolTopUpArgs;
use decdn_common::config::load_file_config;
use decdn_incentive::tx::RECEIPT_TIMEOUT;
use hyper::{Method, StatusCode};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use self::chain::{ChainPool, PoolChain};
use self::keeper::{KeeperConfig, KeeperStatus};
use self::money::MicroUsdc;
use super::super::interrupt::{StopSignals, stop_signal};
use super::super::local_http::{Body, serve, text, typed};
use super::{ensure_owned, load_buyer_signer, parse_pool_id, resolve_verified_chain};

/// How long a stop waits for the keeper before it says it is waiting.
const QUIET_STOP: Duration = Duration::from_secs(1);

/// Run the pool keeper until Ctrl-C or SIGTERM. A top-up already sent runs to
/// its end before it returns, unless a second Ctrl-C or SIGTERM abandons it.
///
/// # Errors
///
/// Before the keeper starts: the config file does not load, the chain
/// coordinates do not resolve, the RPC serves another chain, the `--pool-id`
/// is malformed, the keystore does not unlock, the `PaymentPool`'s `usdc()`
/// cannot be read, the keystore neither owns the pool nor is an issuer of it,
/// the Ctrl-C or SIGTERM handler does not install, or the metrics address
/// cannot be bound. After: see [`supervise`].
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
    // Installed before the keeper starts: a stop signal left at its default
    // action would end the process between the approve and the top-up.
    let mut stop = StopSignals::install().context(
        "the keeper needs its stop signals, so a stop lets a top-up already sent finish",
    )?;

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
    // Printed before the keeper starts: a print to a closed stdout panics,
    // and that must not cut a sweep short.
    println!(
        "decdn pool top-up --watch: pool {pool_id}, wallet {wallet}: below {} µUSDC, add {} \
         µUSDC; checking every {}s",
        cfg.low_water,
        cfg.refill,
        cfg.interval.as_secs(),
    );
    if let Some((_, addr)) = &metrics {
        println!("metrics on http://{addr}/metrics");
    }

    let status = Arc::new(KeeperStatus::default());
    let shutdown = CancellationToken::new();
    let keeper = tokio::spawn(keeper::run(
        Arc::new(pool),
        pool_id,
        cfg,
        Arc::clone(&status),
        shutdown.clone(),
    ));
    let serving = async move {
        match metrics {
            Some((listener, _)) => {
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
    // The abandon handlers install on their first poll, after the first stop,
    // so only a later signal abandons the wait. The handlers `stop` installed
    // stay in place, so these cannot fail where those did not.
    supervise(keeper, shutdown, serving, stop_signal()).await
}

/// Wait for `serving` to end on a stop request, then cancel `shutdown` and
/// wait for `keeper`. The keeper task never ends on its own, so one that
/// does, by a panic or otherwise, ends the command with an error rather than
/// leaving a process that serves stale metrics and tops nothing up. A keeper
/// that takes longer than [`QUIET_STOP`] to stop is finishing a top-up it
/// sent; the wait is said on stderr, and `abandon` (a second stop request)
/// gives it up.
///
/// # Errors
///
/// The keeper ended before a stop request; `abandon` resolved while the
/// keeper was finishing; or the keeper stopped with a top-up held, which may
/// still mine.
async fn supervise<T: Display>(
    mut keeper: JoinHandle<Option<T>>,
    shutdown: CancellationToken,
    serving: impl Future<Output = ()>,
    abandon: impl Future<Output = ()>,
) -> anyhow::Result<()> {
    tokio::select! {
        () = serving => {}
        joined = &mut keeper => {
            return Err(match joined {
                Ok(_) => anyhow::anyhow!("the pool keeper stopped on its own"),
                Err(e) => anyhow::Error::new(e).context("the pool keeper failed"),
            });
        }
    }
    shutdown.cancel();
    let joined = if let Ok(joined) = tokio::time::timeout(QUIET_STOP, &mut keeper).await {
        joined
    } else {
        eprintln!(
            "stopping: waiting for a top-up already sent to finish (at most about {} \
             minutes); stop again to abandon the wait",
            2 * RECEIPT_TIMEOUT.as_secs() / 60,
        );
        tokio::select! {
            joined = &mut keeper => joined,
            () = abandon => anyhow::bail!(
                "stopped while a top-up was in flight; it may still mine. Check the \
                 wallet's latest transactions before starting the keeper again"
            ),
        }
    };
    match joined.context("join the pool keeper")? {
        None => Ok(()),
        Some(held) => anyhow::bail!(
            "stopped while the {held} is unconfirmed; it may still mine. Check it on-chain \
             before starting the keeper again: a restart forgets the hold and may top the pool \
             up a second time"
        ),
    }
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
async fn ensure_owner_or_issuer(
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
