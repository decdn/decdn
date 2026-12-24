#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]

use alloy::providers::ProviderBuilder;
use alloy::providers::mock::Asserter;

use super::*;

/// Whether `metrics` exports `line`.
fn exports(metrics: &Metrics, line: &str) -> bool {
    metrics.encode().unwrap().lines().any(|l| l == line)
}

/// The gauge is the lowest balance over the payment chains, in gwei. A failed
/// read keeps the last balance of its chain and never reads as an empty key.
#[tokio::test]
async fn the_gauge_is_the_lowest_balance_and_survives_a_failed_read() {
    let gwei = |n: u64| U256::from(n) * U256::from(WEI_PER_GWEI);
    let (first, second) = (Asserter::new(), Asserter::new());
    first.push_success(&gwei(700));
    second.push_success(&gwei(300));
    first.push_success(&gwei(650));
    second.push_failure_msg("eth_getBalance refused");
    first.push_success(&gwei(0));
    second.push_success(&gwei(300));

    let mut chains: Vec<_> = [(1, &first), (2, &second)]
        .into_iter()
        .map(|(chain_id, asserter)| GasChain {
            chain_id,
            provider: ProviderBuilder::new().connect_mocked_client(asserter.clone()),
            balance: None,
        })
        .collect();
    let metrics = Metrics::new();
    for want in [300, 300, 0] {
        publish(&mut chains, Address::repeat_byte(0x44), &metrics).await;
        assert!(
            exports(&metrics, &format!("decdn_operator_gas_gwei {want}")),
            "{want}"
        );
    }
}
