//! `PoolChain`: the on-chain `PaymentPool` operations the pool keeper needs.
//! It reads the pool's remaining balance, tops the pool up from the treasury
//! (the hot wallet the keystore unlocks, the pool's owner or one of its
//! issuers), and reads the pool's owner, which, with [`ChainPool::is_issuer`],
//! is checked once at startup against a mistyped pool id. It also reads where a broadcast
//! transaction stands and the treasury's confirmed and pending nonces, and
//! re-sends a `topUp` at a given nonce, which the keeper uses to settle a
//! top-up it could not confirm. `ChainPool` backs it in production; tests use
//! `fake_chain::FakePool`.

use alloy::consensus::Transaction as _;
use alloy::network::{EthereumWallet, TxSigner};
use alloy::primitives::{Address, B256, Signature, TxHash, U256};
use alloy::providers::{DynProvider, Provider, ProviderBuilder};
use alloy::rpc::client::ClientBuilder;
use async_trait::async_trait;
use decdn_client::buyer_pool::{
    AllowanceShortfall, PoolNotOpen, TopUpUnconfirmed, ensure_allowance, top_up,
};
use decdn_common::redact::strip_urls;
use decdn_incentive::Deployment;
use decdn_incentive::payment_pool::PaymentPool;
use decdn_incentive::tx::RECEIPT_TIMEOUT;
use std::time::Duration;

use super::money::MicroUsdc;

/// Render a chain-call error and its causes as `a: b: c`, without the RPC URL
/// that reqwest's message names (decdn/sponsord#38). The causes carry the failure class
/// (connection refused, timeout, DNS, TLS) that the outer error's Display
/// leaves out. Each is stripped on its own, so a removed URL cannot take the
/// separator with it, and a cause that repeats the error before it (alloy's
/// transport error forwards reqwest's message) is skipped.
fn redacted(err: &(dyn std::error::Error + 'static)) -> String {
    redacted_parts(err).join(": ")
}

fn redacted_parts(err: &(dyn std::error::Error + 'static)) -> Vec<String> {
    let mut parts: Vec<String> = Vec::new();
    let mut next = Some(err);
    while let Some(e) = next {
        let part = strip_urls(&e.to_string()).into_owned();
        if parts.last() != Some(&part) {
            parts.push(part);
        }
        next = e.source();
    }
    parts
}

/// [`redacted`] for a `decdn_client` top-up error, keeping the typed markers
/// a caller downcasts on: [`TopUpUnconfirmed`] (the `topUp` was broadcast and
/// may have mined), [`AllowanceShortfall`], and [`PoolNotOpen`] (the pool
/// accepts no funds, so the keeper ends a hold on it).
fn redacted_top_up(context: String, err: &anyhow::Error) -> anyhow::Error {
    let unconfirmed = err.downcast_ref::<TopUpUnconfirmed>().copied();
    let shortfall = err.downcast_ref::<AllowanceShortfall>().copied();
    let not_open = err.downcast_ref::<PoolNotOpen>().copied();
    // Each marker is re-attached below, so leave its text out of the cause.
    let markers = [
        unconfirmed.map(|m| m.to_string()),
        shortfall.map(|m| m.to_string()),
        not_open.map(|m| m.to_string()),
    ];
    let cause: Vec<String> = redacted_parts(err.as_ref())
        .into_iter()
        .filter(|part| !markers.iter().flatten().any(|m| m == part))
        .collect();
    let mut out = anyhow::Error::msg(cause.join(": "));
    if let Some(m) = not_open {
        out = out.context(m);
    }
    if let Some(m) = shortfall {
        out = out.context(m);
    }
    if let Some(m) = unconfirmed {
        out = out.context(m);
    }
    out.context(context)
}

/// Where a broadcast transaction stands, as the RPC node sees it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum TxState {
    /// It mined and succeeded.
    Mined,
    /// It mined and reverted, so it moved nothing.
    Reverted,
    /// The node knows the transaction but has no receipt for it yet.
    Pending {
        /// The nonce it was sent with.
        nonce: u64,
    },
    /// The node has neither the transaction nor a receipt: it was dropped,
    /// replaced, or never reached this node.
    Unknown,
}

/// The bound on each JSON-RPC request the treasury provider makes, as the
/// node bounds its chain reads (#2271). alloy's HTTP transport sets none, so
/// without it an RPC that accepts a request and never answers holds a sweep,
/// and a stop request with it, for ever.
pub(super) const RPC_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

/// A provider that sends as `signer` over `url`, signing every transaction
/// for chain `chain_id` whatever the RPC reports. Each request it makes ends
/// within `request_timeout`: every read, the reads inside a send, the send
/// itself and each receipt poll. A send request that times out may still
/// have been broadcast, so the send-leg marker below reads it as unknown, and
/// the keeper holds its `topUp` as unconfirmed. Each transaction's nonce is
/// the node's pending count for the treasury, read when it is sent, rather
/// than alloy's default cached count, which never re-syncs: after a dropped
/// transaction it would leave every later one queued behind the unused
/// nonce, and after a transaction sent from elsewhere (the self-transfers
/// that clear a held top-up) it would reuse a spent nonce. It carries the
/// send-leg marker `decdn_client::buyer_pool::top_up` and `ensure_allowance`
/// read: a `topUp` whose send request failed in transport is held as
/// unconfirmed, one whose chain reads failed is not. Its gas filler sends an
/// estimate with headroom on top, so a call whose path costs more in the
/// block it mines in than at the estimate still fits (#2730).
///
/// # Errors
///
/// The HTTP client cannot be built.
fn treasury_provider<S>(
    url: alloy::transports::http::reqwest::Url,
    chain_id: u64,
    signer: S,
    request_timeout: Duration,
) -> anyhow::Result<DynProvider>
where
    S: TxSigner<Signature> + Send + Sync + 'static,
{
    // reqwest is built with `rustls-no-provider` workspace-wide, and the
    // client is built here whatever the URL scheme.
    decdn_common::tls::install_crypto_provider();
    let http = alloy::transports::http::reqwest::Client::builder()
        .timeout(request_timeout)
        .build()
        .map_err(|e| anyhow::anyhow!("build the RPC HTTP client: {}", redacted(&e)))?;
    let client = ClientBuilder::default().http_with_client(http, url);
    Ok(ProviderBuilder::default()
        .layer(decdn_incentive::tx::SendLegLayer)
        .filler(decdn_incentive::tx::GasHeadroomFiller::default())
        .with_simple_nonce_management()
        .with_chain_id(chain_id)
        .wallet(EthereumWallet::new(signer))
        .connect_client(client)
        .erased())
}

/// The `PaymentPool` reads and writes the pool keeper makes, as the
/// treasury. [`ChainPool`] is the on-chain implementation.
#[async_trait]
pub(crate) trait PoolChain: Send + Sync {
    /// The pool's still-payable balance (`deposit - totalRedeemed`).
    async fn remaining(&self, pool_id: B256) -> anyhow::Result<MicroUsdc>;

    /// Add `additional` USDC to the pool from the treasury; returns the
    /// credited amount.
    async fn top_up(&self, pool_id: B256, additional: MicroUsdc) -> anyhow::Result<MicroUsdc>;

    /// The pool's on-chain `owner`, read once at startup by
    /// [`ensure_owner_or_issuer`](super::ensure_owner_or_issuer) to confirm
    /// this wallet owns the pool or is one of its issuers.
    async fn pool_owner(&self, pool_id: B256) -> anyhow::Result<Address>;

    /// Where the transaction `tx` stands.
    async fn transaction(&self, tx: TxHash) -> anyhow::Result<TxState>;

    /// The treasury's confirmed transaction count (its nonce at the latest
    /// block): every nonce below it has been used by a mined transaction.
    async fn confirmed_nonce(&self) -> anyhow::Result<u64>;

    /// The treasury's pending transaction count (its nonce at the pending
    /// block): the confirmed count plus the transactions the RPC node's
    /// mempool holds for it in nonce order. Equal to the confirmed count when
    /// the node holds none.
    async fn pending_nonce(&self) -> anyhow::Result<u64>;

    /// Send `topUp(pool_id, additional)` at exactly `nonce` and return its
    /// hash without waiting for a receipt. The keeper re-sends a held top-up
    /// whose nonce no transaction holds; two transactions at one nonce cannot
    /// both mine. The allowance approved for the first send stands, so none
    /// is approved here. A revert carries the markers `top_up`'s submit
    /// errors carry: [`decdn_client::buyer_pool::PoolNotOpen`] (the keeper
    /// ends the hold) and [`decdn_client::buyer_pool::AllowanceShortfall`]
    /// (the keeper retries next sweep). An answer that leaves the broadcast
    /// unknown carries [`decdn_client::buyer_pool::TopUpUnconfirmed`] with no
    /// hash, as a first send's does.
    async fn send_top_up_at(
        &self,
        pool_id: B256,
        additional: MicroUsdc,
        nonce: u64,
    ) -> anyhow::Result<TxHash>;
}

/// The `PaymentPool` contract, read through and paid into by the treasury
/// wallet.
pub(crate) struct ChainPool {
    contract: PaymentPool::PaymentPoolInstance<DynProvider>,
    provider: DynProvider,
    owner: Address,
    token: Address,
    payment_pool: Address,
}

// By hand: the provider holds the RPC URL, which can carry an API key.
impl std::fmt::Debug for ChainPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChainPool")
            .field("owner", &self.owner)
            .field("token", &self.token)
            .field("payment_pool", &self.payment_pool)
            .finish_non_exhaustive()
    }
}

impl ChainPool {
    /// Connect to the `PaymentPool` of `deployment` over `rpc_url`, sending
    /// transactions as `signer` for the deployment's chain, and read its
    /// settlement token (the contract's immutable `usdc()`). It first checks
    /// that `rpc_url` serves that chain.
    ///
    /// # Errors
    ///
    /// A malformed `rpc_url`, an `rpc_url` that serves another chain, or the
    /// chain id or `usdc()` read fails.
    pub(crate) async fn connect<S>(
        rpc_url: &str,
        deployment: Deployment,
        signer: S,
    ) -> anyhow::Result<Self>
    where
        S: TxSigner<Signature> + Send + Sync + 'static,
    {
        let Deployment {
            chain_id,
            payment_pool,
        } = deployment;
        let owner = signer.address();
        // The URL stays out of every error `ChainPool` returns: RPC URLs often
        // carry an API key in their path or query. Here it is never formatted,
        // and chain-call errors go through `redacted` (decdn/sponsord#38).
        let url = rpc_url.parse().map_err(|e| {
            anyhow::anyhow!(
                "RPC URL ({} characters) is not a valid URL: {e}",
                rpc_url.len()
            )
        })?;
        decdn_client::provider::ensure_chain_id(
            rpc_url,
            chain_id,
            format!("payment pool {}", deployment.pool_account()),
        )
        .await?;
        let provider = treasury_provider(url, chain_id, signer, RPC_REQUEST_TIMEOUT)?;
        let contract = PaymentPool::new(payment_pool, provider.clone());
        let token = contract
            .usdc()
            .call()
            .await
            .map_err(|e| anyhow::anyhow!("read PaymentPool.usdc(): {}", redacted(&e)))?;
        Ok(Self {
            contract,
            provider,
            owner,
            token,
            payment_pool,
        })
    }

    /// Whether `key` may sign capabilities for `pool_id` as an issuer now
    /// (`isIssuer`).
    ///
    /// # Errors
    ///
    /// The read fails.
    pub(super) async fn is_issuer(&self, pool_id: B256, key: Address) -> anyhow::Result<bool> {
        self.contract
            .isIssuer(pool_id, key)
            .call()
            .await
            .map_err(|e| anyhow::anyhow!("isIssuer({pool_id}): {}", redacted(&e)))
    }
}

#[async_trait]
impl PoolChain for ChainPool {
    async fn remaining(&self, pool_id: B256) -> anyhow::Result<MicroUsdc> {
        let pool = self
            .contract
            .getPool(pool_id)
            .call()
            .await
            .map_err(|e| anyhow::anyhow!("getPool({pool_id}): {}", redacted(&e)))?;
        Ok(MicroUsdc(pool.deposit.saturating_sub(pool.totalRedeemed)))
    }

    async fn top_up(&self, pool_id: B256, additional: MicroUsdc) -> anyhow::Result<MicroUsdc> {
        let amount = U256::from(additional.0);
        let nonce_floor = ensure_allowance(
            &self.provider,
            self.token,
            self.owner,
            self.payment_pool,
            Some(amount),
        )
        .await
        .map_err(|e| redacted_top_up("approve the top-up".to_owned(), &e))?;
        // No escrow handle: the keeper keeps no local pool record to
        // reconcile, and holds further top-ups on the `TopUpUnconfirmed` a
        // failed or lapsed receipt read carries. The receipt wait is bounded,
        // so a receipt that never arrives cannot hold a stop request forever.
        let (topped, unrecorded) = top_up(
            &self.contract,
            self.owner,
            pool_id,
            amount,
            None,
            Some(RECEIPT_TIMEOUT),
            nonce_floor,
        )
        .await
        .map_err(|e| redacted_top_up(format!("top up {pool_id}"), &e))?;
        // The credit is reported to the keeper, which is the only record.
        unrecorded.recorded();
        Ok(MicroUsdc(
            u64::try_from(topped.credited).unwrap_or(u64::MAX),
        ))
    }

    async fn pool_owner(&self, pool_id: B256) -> anyhow::Result<Address> {
        let pool = self
            .contract
            .getPool(pool_id)
            .call()
            .await
            .map_err(|e| anyhow::anyhow!("getPool({pool_id}): {}", redacted(&e)))?;
        Ok(pool.owner)
    }

    async fn transaction(&self, tx: TxHash) -> anyhow::Result<TxState> {
        let receipt = self
            .provider
            .get_transaction_receipt(tx)
            .await
            .map_err(|e| anyhow::anyhow!("read receipt of {tx}: {}", redacted(&e)))?;
        if let Some(r) = receipt {
            return Ok(if r.status() {
                TxState::Mined
            } else {
                TxState::Reverted
            });
        }
        // A transaction with a block but no receipt yet is reported pending;
        // the next read sees its receipt.
        let found = self
            .provider
            .get_transaction_by_hash(tx)
            .await
            .map_err(|e| anyhow::anyhow!("read transaction {tx}: {}", redacted(&e)))?;
        Ok(found.map_or(TxState::Unknown, |t| TxState::Pending { nonce: t.nonce() }))
    }

    async fn confirmed_nonce(&self) -> anyhow::Result<u64> {
        self.provider
            .get_transaction_count(self.owner)
            .latest()
            .await
            .map_err(|e| anyhow::anyhow!("read the treasury's nonce: {}", redacted(&e)))
    }

    async fn pending_nonce(&self) -> anyhow::Result<u64> {
        self.provider
            .get_transaction_count(self.owner)
            .pending()
            .await
            .map_err(|e| anyhow::anyhow!("read the treasury's pending nonce: {}", redacted(&e)))
    }

    async fn send_top_up_at(
        &self,
        pool_id: B256,
        additional: MicroUsdc,
        nonce: u64,
    ) -> anyhow::Result<TxHash> {
        decdn_client::buyer_pool::send_top_up_at(
            &self.contract,
            self.owner,
            pool_id,
            U256::from(additional.0),
            nonce,
        )
        .await
        .map_err(|e| {
            // The client leaves a broadcast-unknown answer unmarked, since its
            // caller holds the nonce and reads it again; the keeper tells it
            // from a rejection by the marker, so it is attached here.
            let e = match e.downcast_ref::<alloy::contract::Error>() {
                Some(c) if decdn_incentive::tx::send_broadcast_unknown(c) => {
                    e.context(TopUpUnconfirmed { tx: None, nonce })
                }
                _ => e,
            };
            redacted_top_up(format!("re-send top up {pool_id} at nonce {nonce}"), &e)
        })
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests;
