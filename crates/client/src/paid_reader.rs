//! The chain read behind an unproven rejection: what the `PaymentPool` paid on
//! one lane ([`PaidReader`]).

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use alloy::primitives::U256;
use alloy::providers::Provider;
use anyhow::Context as _;
use decdn_incentive::LaneKey;
use decdn_incentive::payment_pool::PaymentPool;
use futures_util::future::BoxFuture;

/// Bound on one read of a lane's paid amount. The pull that waits on it holds a
/// source, so a read past it ends the leg, and the next one reads again.
pub const PAID_READ_TIMEOUT: Duration = Duration::from_secs(10);

type ReadFn = dyn Fn(LaneKey) -> BoxFuture<'static, anyhow::Result<U256>> + Send + Sync;

/// Reads what the chain paid on a lane (`getWatermark`).
///
/// A payer that holds no record of a lane starts it at zero and reads nothing.
/// A node that knows of more rejects the first proof. With a watermark bundle
/// the payer checks its own signature. Without one, the node's claim is
/// unproven, and the payer asks the chain through this reader before it moves
/// its ledger (ADR 005 § Watermark bundle). A [`crate::PoolContext`] with no
/// reader fails that source instead.
#[derive(Clone)]
pub struct PaidReader(Arc<ReadFn>);

impl PaidReader {
    /// A reader over `pool`, each read bounded by [`PAID_READ_TIMEOUT`].
    #[must_use]
    pub fn new<P>(pool: &PaymentPool::PaymentPoolInstance<P>) -> Self
    where
        P: Provider + Clone + 'static,
    {
        let pool = pool.clone();
        Self::from_fn(move |lane: LaneKey| {
            let pool = pool.clone();
            async move {
                let call = pool.getWatermark(lane.pool_id, lane.signer, lane.provider);
                let paid = tokio::time::timeout(PAID_READ_TIMEOUT, call.call())
                    .await
                    .with_context(|| format!("no answer within {PAID_READ_TIMEOUT:?}"))?
                    .context("getWatermark")?;
                Ok(U256::from(paid))
            }
        })
    }

    /// A reader that runs `read` for each lane. `read` bounds its own time.
    #[must_use]
    pub fn from_fn<F, Fut>(read: F) -> Self
    where
        F: Fn(LaneKey) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = anyhow::Result<U256>> + Send + 'static,
    {
        Self(Arc::new(move |lane| Box::pin(read(lane))))
    }

    /// What the chain paid on `lane`.
    ///
    /// # Errors
    ///
    /// The read failed or ran past its bound.
    pub async fn read(&self, lane: LaneKey) -> anyhow::Result<U256> {
        (self.0)(lane).await
    }
}

impl std::fmt::Debug for PaidReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("PaidReader")
    }
}
