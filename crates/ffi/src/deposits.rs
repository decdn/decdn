//! The deposits that earlier downloads left unconfirmed.

use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use alloy::primitives::Address;
use alloy::providers::Provider;
use anyhow::Context as _;
use decdn_client::buyer_pool::EscrowUnconfirmed;
use tokio::time::Instant;

use crate::GetError;

/// How long a download waits for its key's last deposit to settle.
const SETTLE: Duration = Duration::from_mins(1);

/// How often it looks, and the bound on one look.
const LOOK: Duration = Duration::from_secs(2);
const LOOK_TIMEOUT: Duration = Duration::from_secs(10);

/// The last deposit of each key that no download saw mine. It may still mine,
/// so the key's next download sends no other before it settles.
#[derive(Debug, Default)]
pub(crate) struct Deposits(Mutex<HashMap<Address, EscrowUnconfirmed>>);

impl Deposits {
    /// Hold the `pending` deposits that a download of `owner` ended with.
    pub(crate) fn hold(&self, owner: Address, pending: Vec<EscrowUnconfirmed>) {
        let mut held = self.lock();
        for deposit in pending {
            let last = held.entry(owner).or_insert(deposit);
            if nonce(last) < nonce(&deposit) {
                *last = deposit;
            }
        }
    }

    /// Wait until the deposit held for `owner`, if any, can no longer add to a
    /// new one, as the transaction `counts` of `owner` tell.
    ///
    /// # Errors
    ///
    /// [`GetError::DepositUnconfirmed`] if it may still mine after [`SETTLE`].
    /// It stays held.
    pub(crate) async fn settle(
        &self,
        owner: Address,
        counts: impl AsyncFn() -> anyhow::Result<Counts>,
    ) -> Result<(), GetError> {
        let Some(deposit) = self.lock().get(&owner).copied() else {
            return Ok(());
        };
        settled(nonce(&deposit), counts).await.map_err(|err| {
            GetError::unconfirmed(&err.context(format!("an earlier deposit: {deposit}")))
        })?;
        self.lock().remove(&owner);
        Ok(())
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<Address, EscrowUnconfirmed>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

const fn nonce(deposit: &EscrowUnconfirmed) -> u64 {
    match deposit {
        EscrowUnconfirmed::Open(open) => open.nonce,
        EscrowUnconfirmed::TopUp(top_up) => top_up.nonce,
    }
}

/// How many transactions of an account are mined, and how many are sent.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Counts {
    mined: u64,
    sent: u64,
}

impl Counts {
    pub(crate) async fn read(rpc: &impl Provider, account: Address) -> anyhow::Result<Self> {
        let count = || rpc.get_transaction_count(account);
        Ok(Self {
            mined: count().await.context("read the mined nonce")?,
            sent: count().pending().await.context("read the pending nonce")?,
        })
    }
}

/// Wait until a transaction sent with `nonce` has mined, or cannot mine beside
/// the next one.
async fn settled(
    nonce: u64,
    counts: impl AsyncFn() -> anyhow::Result<Counts>,
) -> anyhow::Result<()> {
    let deadline = Instant::now() + SETTLE;
    loop {
        let found = tokio::time::timeout(LOOK_TIMEOUT, counts())
            .await
            .unwrap_or_else(|_| Err(anyhow::anyhow!("the RPC does not answer")));
        let late = Instant::now() >= deadline;
        match found {
            Ok(counts) if counts.mined > nonce => return Ok(()),
            // Nothing of the account waits to mine: the send was lost, and the
            // next one takes the same nonce.
            Ok(counts) if late && counts.sent == counts.mined => return Ok(()),
            Ok(_) if late => anyhow::bail!("it has not mined yet"),
            Err(err) if late => return Err(err),
            Ok(_) | Err(_) => tokio::time::sleep(LOOK).await,
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::panic)] // tests
mod tests;
