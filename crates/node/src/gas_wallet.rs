//! The operator key's gas balance, for `decdn_operator_gas_gwei`.
//!
//! The key pays the gas of every redemption, on each payment chain the node
//! accepts. A key with no gas redeems nothing, so an operator has to see the
//! balance fall before it reaches zero.

use std::sync::Arc;
use std::time::Duration;

use alloy::primitives::{Address, U256};
use alloy::providers::Provider;
use decdn_common::redact::sanitize_err_chain;
use tokio_util::sync::CancellationToken;
use tracing::warn;

use crate::metrics::Metrics;

/// How often the balances are read: the default redeem interval, since a
/// redemption is what spends them.
const READ_INTERVAL: Duration = Duration::from_mins(5);

/// Bound on one balance read, so a hung endpoint cannot stop the reads of the
/// other chains.
const READ_TIMEOUT: Duration = Duration::from_secs(10);

/// Wei in one gwei.
const WEI_PER_GWEI: u64 = 1_000_000_000;

/// One payment chain and the operator key's balance there as last read.
struct GasChain<P> {
    chain_id: u64,
    provider: P,
    balance: Option<U256>,
}

/// Read the balance of `owner` on each of `chains`, one `(chain id, provider)`
/// for each payment chain, at start and every [`READ_INTERVAL`] until `stop`.
pub(crate) async fn run<P: Provider>(
    chains: Vec<(u64, P)>,
    owner: Address,
    metrics: Arc<Metrics>,
    stop: CancellationToken,
) {
    let mut chains: Vec<GasChain<P>> = chains
        .into_iter()
        .map(|(chain_id, provider)| GasChain {
            chain_id,
            provider,
            balance: None,
        })
        .collect();
    let mut ticker = tokio::time::interval(READ_INTERVAL);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            () = stop.cancelled() => return,
            _ = ticker.tick() => {}
        }
        tokio::select! {
            () = stop.cancelled() => return,
            () = publish(&mut chains, owner, &metrics) => {}
        }
    }
}

/// Read each chain once and publish the lowest balance, the one that stops
/// redemptions first. A failed read keeps that chain's last balance. Nothing is
/// published while a chain has no balance yet: the lowest of the others can hide
/// an empty key there.
async fn publish<P: Provider>(chains: &mut [GasChain<P>], owner: Address, metrics: &Metrics) {
    for chain in chains.iter_mut() {
        let read = tokio::time::timeout(READ_TIMEOUT, async {
            chain.provider.get_balance(owner).await
        })
        .await
        .map_err(anyhow::Error::from)
        .and_then(|read| read.map_err(anyhow::Error::from));
        match read {
            Ok(balance) => chain.balance = Some(balance),
            Err(err) => {
                metrics.operator_gas_read_failure();
                warn!(
                    chain_id = chain.chain_id,
                    %owner,
                    error = %sanitize_err_chain(&err),
                    "could not read the operator key's gas balance"
                );
            }
        }
    }
    let balances: Option<Vec<U256>> = chains.iter().map(|chain| chain.balance).collect();
    if let Some(lowest) = balances.and_then(|all| all.into_iter().min()) {
        metrics.set_operator_gas_gwei(lowest / U256::from(WEI_PER_GWEI));
    }
}

#[cfg(test)]
mod tests;
