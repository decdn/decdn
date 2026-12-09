//! `decdn sponsor`: sign capabilities on a pool this keystore owns or is an
//! issuer of, over HTTP, for callers holding a bearer token. Topping the pool
//! up is a separate process: `decdn pool top-up --watch`.
//!
//! It is an internal service. The caller is a backend that decides who gets
//! a capability; the proxy in front of that backend owns rate limits, TLS and
//! request filtering. `decdn sponsor` signs whatever terms the caller asks
//! for, so the pool's remaining balance, plus whatever refills it, bounds what
//! a leaked token can spend.
//! A capability for a signer the pool already registered raises its terms to
//! the larger of each field (ADR 003 § Capability delegation).

mod api;
mod metrics;

use std::path::Path;
use std::sync::Arc;

use anyhow::Context as _;
use decdn_common::cli::SponsorArgs;
use decdn_common::config::load_file_config;
use decdn_incentive::voucher_domain;
use tokio::net::TcpListener;

use self::api::Sponsor;
use super::interrupt::stop_signal;
use super::local_http::{load_or_create_token, private_dir, serve};
use super::pool::watch::{ChainPool, ensure_owner_or_issuer};
use super::pool::{load_buyer_signer, parse_pool_id, resolve_verified_chain};

/// Run `decdn sponsor` until Ctrl-C or SIGTERM.
///
/// # Errors
///
/// The config file does not load, the chain coordinates do not resolve, the
/// RPC serves another chain, the `--pool-id` is malformed, the keystore does
/// not unlock, the `PaymentPool`'s `usdc()` cannot be read, the keystore neither owns the
/// pool nor is an issuer of it, the token file is unusable, or the listen
/// address cannot be bound.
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

    let pool = ChainPool::connect(&chain.rpc_url, chain.deployment(), signer.clone()).await?;
    ensure_owner_or_issuer(&pool, pool_id, signer.address()).await?;

    let sponsor = Arc::new(Sponsor::new(
        signer,
        voucher_domain(chain.chain_id, chain.payment_pool),
        pool_id,
        chain.chain_id,
        chain.payment_pool,
        token,
    ));

    let listener = TcpListener::bind(args.listen)
        .await
        .with_context(|| format!("bind {}", args.listen))?;

    println!("decdn sponsor: signing for pool {pool_id}");
    println!("listening on http://{}", args.listen);
    println!("bearer token in {}", token_path.display());

    serve(
        &listener,
        move |req| {
            let sponsor = Arc::clone(&sponsor);
            async move { sponsor.handle(req).await }
        },
        stop_signal(),
    )
    .await;
    Ok(())
}
