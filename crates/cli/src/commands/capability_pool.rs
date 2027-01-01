//! Which configured `PaymentPool` contract a capability spends from (ADR 003
//! § Capability delegation). A capability's EIP-712 domain binds one
//! contract, its payment chain id and address, so its signature recovers to
//! the pool's owner or one of its issuers under that contract's domain only.
//! The gateway's capability registration and `decdn get --capability` both
//! resolve the pool here.

use alloy::primitives::Address;
use decdn_client::session::PaymentPoolChain;
use decdn_common::config::DEFAULT_POOL_MIN_REMAINING_DEPOSIT_MICRO_USDC;
use decdn_common::redact::sanitize_err_chain;
use decdn_incentive::payment_pool::PaymentPool;
use decdn_incentive::{CapabilityGrant, Deployment, PoolId};
use futures_util::StreamExt as _;

/// Why a capability resolves to no configured pool.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CapabilityPoolError {
    /// The capability's signature is malformed.
    Malformed(String),
    /// Every configured pool was read, and none has an owner or issuer that
    /// signed the capability.
    NoMatch(String),
    /// No configured pool matches, and the read of one failed.
    Unread(String),
}

/// What one pool's chain state says about the key a capability recovers to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) struct PoolSigner {
    /// The pool's on-chain owner; zero when the pool does not exist.
    pub(crate) owner: Address,
    /// Whether the key may sign capabilities for the pool as an issuer now.
    pub(crate) issuer: bool,
    /// What the pool can still pay, in micro-USDC: its deposit not yet
    /// redeemed while it is `Open`, and 0 in every other status.
    pub(crate) remaining: u64,
}

/// The pool a capability resolves to ([`capability_pool`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct MatchedPool {
    /// The `PaymentPool` contract the pool lives in.
    pub(crate) deployment: Deployment,
    /// What the pool can still pay, in micro-USDC ([`PoolSigner::remaining`]).
    pub(crate) remaining: u64,
}

/// What a pool must hold above [`POOL_RESERVE_MICRO_USDC`] for each
/// capability a gateway holds from it, in micro-USDC.
pub(crate) const CAPABILITY_SHARE_MICRO_USDC: u64 = 100_000;

/// What a node keeps unspent in a pool by default, in micro-USDC: a pool at
/// or below it pays no such node.
pub(crate) const POOL_RESERVE_MICRO_USDC: u64 = DEFAULT_POOL_MIN_REMAINING_DEPOSIT_MICRO_USDC;

/// How many capabilities a gateway holds from a pool with `remaining`
/// micro-USDC left to pay: one for each [`CAPABILITY_SHARE_MICRO_USDC`] above
/// [`POOL_RESERVE_MICRO_USDC`].
pub(crate) const fn capability_slots(remaining: u64) -> u64 {
    remaining.saturating_sub(POOL_RESERVE_MICRO_USDC) / CAPABILITY_SHARE_MICRO_USDC
}

/// What the chain shows about a capability a gateway holds ([`standing`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Standing {
    /// It can pay, or nothing on-chain says otherwise.
    Pays,
    /// It can pay nothing more: its pool does not accept its signer, or its
    /// registration is spent or expired.
    Spent,
    /// Its pool holds too little for any capability, or is not open
    /// ([`capability_slots`]).
    PoolShort,
}

impl std::fmt::Display for CapabilityPoolError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Malformed(text) | Self::NoMatch(text) | Self::Unread(text) => {
                f.write_str(text.trim_end())
            }
        }
    }
}

impl std::error::Error for CapabilityPoolError {}

/// Whether a pool whose chain state is `on_chain` accepts a capability its
/// signature recovers to `signed_by`: the key is the owner or an issuer, and
/// the pool can pay.
pub(crate) fn signer_matches(
    on_chain: PoolSigner,
    signed_by: Address,
    pool_id: PoolId,
) -> Result<(), String> {
    if on_chain.owner.is_zero() {
        Err(format!(
            "pool {pool_id} does not exist on this deployment\n"
        ))
    } else if on_chain.owner != signed_by && !on_chain.issuer {
        Err(format!(
            "the capability is signed by neither the owner of pool {pool_id} nor one of \
             its issuers\n"
        ))
    } else if on_chain.remaining == 0 {
        Err(format!(
            "pool {pool_id} cannot pay: it is closing or closed, or its deposit is spent\n"
        ))
    } else {
        Ok(())
    }
}

/// The configured `PaymentPool` contract `grant` spends from. Each configured
/// pool is tried in order: the key the grant recovers to under its domain,
/// against `read_signer`'s chain state of `grant.pool_id` there for that key.
/// The first pool that accepts the key is the capability's, and the answer
/// carries what that pool can still pay.
///
/// # Errors
///
/// [`CapabilityPoolError::Malformed`] when the signature is malformed,
/// [`CapabilityPoolError::Unread`] when no pool matches and a read failed,
/// and [`CapabilityPoolError::NoMatch`] when every pool was read and none
/// matches.
pub(crate) async fn capability_pool<F, Fut>(
    grant: &CapabilityGrant,
    pools: &[PaymentPoolChain],
    read_signer: F,
) -> Result<MatchedPool, CapabilityPoolError>
where
    F: Fn(&PaymentPoolChain, PoolId, Address) -> Fut,
    Fut: std::future::Future<Output = Result<PoolSigner, String>>,
{
    let mut owners = Vec::with_capacity(pools.len());
    let mut unread = None;
    for pool in pools {
        let signed_by = grant
            .owner(&pool.deployment.voucher_domain())
            .map_err(|e| CapabilityPoolError::Malformed(format!("{e}\n")))?;
        match read_signer(pool, grant.pool_id, signed_by).await {
            Ok(on_chain) if signer_matches(on_chain, signed_by, grant.pool_id).is_ok() => {
                return Ok(MatchedPool {
                    deployment: pool.deployment,
                    remaining: on_chain.remaining,
                });
            }
            Ok(on_chain) => owners.push((on_chain, signed_by)),
            Err(e) => {
                unread.get_or_insert(e);
            }
        }
    }
    if let Some(e) = unread {
        return Err(CapabilityPoolError::Unread(format!(
            "could not read the capability's pool on-chain: {e}\n"
        )));
    }
    // A pool that exists on some contract is named as not signed by its
    // owner or an issuer; one that exists on none, as missing.
    let (on_chain, signed_by) = owners
        .iter()
        .copied()
        .find(|(on_chain, _)| !on_chain.owner.is_zero())
        .unwrap_or_default();
    Err(CapabilityPoolError::NoMatch(
        signer_matches(on_chain, signed_by, grant.pool_id)
            .err()
            .unwrap_or_default(),
    ))
}

/// The bound on one capability's chain reads.
const READ_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(15);

/// The chain state of `pool_id` on `pool`'s contract for `key`, read over
/// `pool`'s RPC within [`READ_TIMEOUT`]: the owner and what the pool can
/// still pay (`getPool`, a zero owner when the pool does not exist there) and, for
/// a key that is not the owner, `isIssuer`.
///
/// # Errors
///
/// The RPC URL is malformed, or a read fails or times out.
pub(crate) async fn read_pool_signer(
    pool: &PaymentPoolChain,
    pool_id: PoolId,
    key: Address,
) -> anyhow::Result<PoolSigner> {
    let rpc = decdn_client::provider::build_read_provider(&pool.rpc_url)?;
    let contract = PaymentPool::new(pool.deployment.payment_pool, rpc);
    let read = async {
        let state = contract.getPool(pool_id).call().await?;
        let owner = state.owner;
        let issuer =
            !owner.is_zero() && owner != key && contract.isIssuer(pool_id, key).call().await?;
        Ok(PoolSigner {
            owner,
            issuer,
            remaining: remaining(&state),
        })
    };
    tokio::time::timeout(READ_TIMEOUT, read)
        .await
        .map_err(|_| anyhow::anyhow!("the pool read timed out"))?
}

/// What a pool in `state` can still pay ([`PoolSigner::remaining`]).
const fn remaining(state: &PaymentPool::Pool) -> u64 {
    match state.status {
        PaymentPool::Status::Open => state.deposit.saturating_sub(state.totalRedeemed),
        _ => 0,
    }
}

/// How many pools of one contract [`short_pools`] reads at once.
const POOL_READS_AT_ONCE: usize = 4;

/// Read each of the pools `ids` on `pool`'s contract once, and call `short`
/// with each that holds too little for any capability, or is not open
/// ([`capability_slots`]), as its read answers: a read that hangs delays no
/// other pool's answer but those that wait for its place. `short` does not
/// hear of a pool whose read fails, or that the answer does not know: an RPC
/// backend that lags shows nothing about it. One log line names how many reads
/// failed, and why one of them did.
pub(crate) async fn short_pools(pool: &PaymentPoolChain, ids: Vec<PoolId>, short: impl Fn(PoolId)) {
    let held = ids.len();
    let unread = |unread: usize, example: &anyhow::Error| {
        tracing::warn!(
            contract = %pool.deployment.payment_pool,
            chain_id = pool.deployment.chain_id,
            held,
            unread,
            example = %sanitize_err_chain(example),
            "could not read held pools; their capabilities stay"
        );
    };
    let rpc = match decdn_client::provider::build_read_provider(&pool.rpc_url) {
        Ok(rpc) => rpc,
        Err(e) => {
            unread(held, &e);
            return;
        }
    };
    let contract = &PaymentPool::new(pool.deployment.payment_pool, rpc);
    let reads = futures_util::stream::iter(ids)
        .map(|id| async move {
            let read = contract.getPool(id);
            let state = tokio::time::timeout(READ_TIMEOUT, read.call())
                .await
                .map_err(|_| anyhow::anyhow!("the pool read timed out"))??;
            let covers_none = !state.owner.is_zero() && capability_slots(remaining(&state)) == 0;
            anyhow::Ok(covers_none.then_some(id))
        })
        .buffer_unordered(POOL_READS_AT_ONCE);
    let mut reads = std::pin::pin!(reads);
    let mut failed = Vec::new();
    while let Some(read) = reads.next().await {
        match read {
            Ok(Some(id)) => short(id),
            Ok(None) => {}
            Err(e) => failed.push(e),
        }
    }
    if let Some(example) = failed.first() {
        unread(failed.len(), example);
    }
}

/// What the chain shows at `now` about `grant`, a capability a gateway holds
/// on `pool`'s contract ([`Standing`]). A signer the pool holds no
/// registration for can still pay.
///
/// # Errors
///
/// The capability's signature is malformed, or a read fails or times out. A
/// pool that the answer does not know is an error too: the gateway read it
/// when the capability registered, so the RPC backend lags.
pub(crate) async fn standing(
    pool: &PaymentPoolChain,
    grant: &CapabilityGrant,
    now: u64,
) -> anyhow::Result<Standing> {
    let signed_by = grant.owner(&pool.deployment.voucher_domain())?;
    let on_chain = read_pool_signer(pool, grant.pool_id, signed_by).await?;
    anyhow::ensure!(
        !on_chain.owner.is_zero(),
        "the chain does not show pool {} yet",
        grant.pool_id
    );
    if capability_slots(on_chain.remaining) == 0 {
        return Ok(Standing::PoolShort);
    }
    if signer_matches(on_chain, signed_by, grant.pool_id).is_err() {
        return Ok(Standing::Spent);
    }
    let rpc = decdn_client::provider::build_read_provider(&pool.rpc_url)?;
    let contract = PaymentPool::new(pool.deployment.payment_pool, rpc);
    let read = contract.getAuthorization(grant.pool_id, grant.signer);
    let auth = tokio::time::timeout(READ_TIMEOUT, read.call())
        .await
        .map_err(|_| anyhow::anyhow!("the authorization read timed out"))??;
    let registered = auth.cap != 0 || auth.expiry != 0;
    if registered && (auth.spent >= auth.cap || auth.expiry <= now) {
        return Ok(Standing::Spent);
    }
    Ok(Standing::Pays)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::indexing_slicing)]
pub(crate) mod test_chain;

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]
mod tests;
