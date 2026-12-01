//! `decdn sponsor`: sign capabilities on a pool this keystore owns or is an
//! issuer of, over HTTP, for callers holding a bearer token, and optionally
//! keep the pool topped up from this keystore's wallet (`topUp` is open to
//! any caller).
//!
//! It is an internal service. The caller is a backend that decides who gets
//! a capability; the proxy in front of that backend owns rate limits, TLS and
//! request filtering. `decdn sponsor` signs whatever terms the caller asks
//! for, so the pool deposit is the bound on what a leaked token can spend.
//! A capability for a signer the pool already registered raises its terms to
//! the larger of each field (ADR 003 § Capability delegation).

mod api;
mod clock;
#[cfg(test)]
mod fake_pool;
mod keeper;
mod metrics;
mod money;
mod pool;

use std::convert::Infallible;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context as _;
use decdn_common::cli::SponsorArgs;
use decdn_common::config::load_file_config;
use decdn_incentive::voucher_domain;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

use self::api::Sponsor;
use self::keeper::KeeperConfig;
use self::money::MicroUsdc;
use self::pool::{ChainPool, PoolChain as _};
use super::local_http::{load_or_create_token, private_dir};
use super::pool::{ensure_owned, load_buyer_signer, parse_pool_id, resolve_verified_chain};

/// Run `decdn sponsor` until Ctrl-C.
///
/// # Errors
///
/// The chain coordinates do not resolve, the RPC serves another chain, the
/// keystore does not unlock, it neither owns the pool nor is an issuer of it,
/// the token file is
/// unusable, or the listen address cannot be bound.
pub async fn sponsor(args: &SponsorArgs, config_path: Option<&Path>) -> anyhow::Result<()> {
    let file = load_file_config(config_path)?;
    let chain = resolve_verified_chain(&args.chain, &file).await?;
    let pool_id = parse_pool_id(&args.pool_id)?;
    let signer = load_buyer_signer(&chain)?;

    let token_path = args
        .token_file
        .clone()
        .unwrap_or_else(|| chain.data_dir.join("sponsor").join("token"));
    if let Some(dir) = token_path.parent() {
        private_dir(dir)?;
    }
    let token = load_or_create_token(&token_path)?;

    let pool =
        Arc::new(ChainPool::connect(&chain.rpc_url, chain.deployment(), signer.clone()).await?);
    let owner = pool
        .pool_owner(pool_id)
        .await
        .context("read the pool's owner")?;
    if owner != signer.address() {
        let issuer = pool
            .is_issuer(pool_id, signer.address())
            .await
            .context("read whether this keystore is an issuer of the pool")?;
        if !issuer {
            // Names the owner and the keystore, as for any non-owner.
            ensure_owned(owner, signer.address(), pool_id)
                .context("this keystore is not an issuer of the pool either")?;
        }
    }

    let sponsor = Arc::new(Sponsor::new(
        signer,
        voucher_domain(chain.chain_id, chain.payment_pool),
        pool_id,
        chain.chain_id,
        chain.payment_pool,
        token,
    ));

    // Bound before the keeper starts: a bind failure that returned while a
    // top-up was in flight would drop it between the approve and the top-up.
    let listener = TcpListener::bind(args.listen)
        .await
        .with_context(|| format!("bind {}", args.listen))?;
    let shutdown = CancellationToken::new();
    let keeper = match (args.low_water_micro_usdc, args.refill_micro_usdc) {
        (Some(low_water), Some(refill)) => Some(tokio::spawn(keeper::run(
            pool,
            pool_id,
            KeeperConfig {
                low_water: MicroUsdc(low_water),
                refill: MicroUsdc(refill),
                interval: Duration::from_secs(args.watch_interval_secs),
            },
            sponsor.keeper_status(),
            shutdown.clone(),
        ))),
        _ => None,
    };

    println!("decdn sponsor: signing for pool {pool_id}");
    println!("listening on http://{}", args.listen);
    println!("bearer token in {}", token_path.display());
    if keeper.is_none() {
        println!("no keeper: pass --low-water-micro-usdc and --refill-micro-usdc to top up");
    }

    let served = serve(&sponsor, &listener).await;
    shutdown.cancel();
    // Let a top-up already sent finish before exiting.
    if let Some(keeper) = keeper {
        keeper.await.context("join the pool keeper")?;
    }
    served
}

/// Accept connections on `listener` until Ctrl-C or SIGTERM.
async fn serve(sponsor: &Arc<Sponsor>, listener: &TcpListener) -> anyhow::Result<()> {
    let stop = stop_signal();
    tokio::pin!(stop);
    loop {
        let (stream, _) = tokio::select! {
            accepted = listener.accept() => accepted.context("accept a connection")?,
            () = &mut stop => return Ok(()),
        };
        let sponsor = Arc::clone(sponsor);
        tokio::spawn(async move {
            let service = service_fn(move |req| {
                let sponsor = Arc::clone(&sponsor);
                async move { Ok::<_, Infallible>(sponsor.handle(req).await) }
            });
            if let Err(e) = hyper::server::conn::http1::Builder::new()
                .timer(hyper_util::rt::TokioTimer::new())
                .header_read_timeout(Duration::from_secs(10))
                .serve_connection(TokioIo::new(stream), service)
                .await
            {
                tracing::debug!(error = %e, "sponsor connection ended");
            }
        });
    }
}

/// Resolve on Ctrl-C or SIGTERM, the signal a container runtime stops with.
/// A handler that fails to register waits forever instead of resolving, so
/// only an actual signal stops the server.
async fn stop_signal() {
    let ctrl_c = async {
        if tokio::signal::ctrl_c().await.is_err() {
            std::future::pending::<()>().await;
        }
    };
    #[cfg(unix)]
    let term = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut s) => {
                s.recv().await;
            }
            Err(_) => std::future::pending().await,
        }
    };
    #[cfg(not(unix))]
    let term = std::future::pending::<()>();
    tokio::select! {
        () = ctrl_c => {}
        () = term => {}
    }
}
