//! Which configured `PaymentPool` contract a capability spends from (ADR 012
//! § Delegated capabilities). A capability's EIP-712 domain binds one
//! contract, its payment chain id and address, so its signature recovers to
//! the pool's owner or one of its issuers under that contract's domain only.
//! The gateway's capability registration and `decdn get --capability` both
//! resolve the pool here.

use alloy::primitives::Address;
use decdn_client::session::PaymentPoolChain;
use decdn_incentive::payment_pool::PaymentPool;
use decdn_incentive::{CapabilityGrant, Deployment, PoolId};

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
    /// Whether the pool can pay: it is `Open` and holds deposit not yet
    /// redeemed.
    pub(crate) funded: bool,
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
    } else if !on_chain.funded {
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
/// The first pool that accepts the key is the capability's.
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
) -> Result<Deployment, CapabilityPoolError>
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
                return Ok(pool.deployment);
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
/// `pool`'s RPC within [`READ_TIMEOUT`]: the owner and whether the pool can
/// pay (`getPool`, a zero owner when the pool does not exist there) and, for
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
            funded: matches!(state.status, PaymentPool::Status::Open)
                && state.deposit > state.totalRedeemed,
        })
    };
    tokio::time::timeout(READ_TIMEOUT, read)
        .await
        .map_err(|_| anyhow::anyhow!("the pool read timed out"))?
}

/// Whether the chain shows that `grant`, a capability on `pool`'s contract,
/// can pay nothing more: its pool does not accept it ([`signer_matches`]), or
/// its signer's registration there is spent or expired at `now`. A signer the
/// pool holds no registration for can still pay.
///
/// # Errors
///
/// The capability's signature is malformed, or a read fails or times out.
pub(crate) async fn exhausted(
    pool: &PaymentPoolChain,
    grant: &CapabilityGrant,
    now: u64,
) -> anyhow::Result<bool> {
    let signed_by = grant.owner(&pool.deployment.voucher_domain())?;
    let on_chain = read_pool_signer(pool, grant.pool_id, signed_by).await?;
    if signer_matches(on_chain, signed_by, grant.pool_id).is_err() {
        return Ok(true);
    }
    let rpc = decdn_client::provider::build_read_provider(&pool.rpc_url)?;
    let contract = PaymentPool::new(pool.deployment.payment_pool, rpc);
    let read = contract.getAuthorization(grant.pool_id, grant.signer);
    let auth = tokio::time::timeout(READ_TIMEOUT, read.call())
        .await
        .map_err(|_| anyhow::anyhow!("the authorization read timed out"))??;
    let registered = auth.cap != 0 || auth.expiry != 0;
    Ok(registered && (auth.spent >= auth.cap || auth.expiry <= now))
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]
mod tests;
