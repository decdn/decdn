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

/// `wei` as a balance.
fn wei(n: u64) -> U256 {
    U256::from(n)
}

/// One chain per asserter, with ids from 1.
fn chains(asserters: &[&Asserter]) -> Vec<GasChain<impl Provider + use<>>> {
    (1..)
        .zip(asserters)
        .map(|(chain_id, asserter)| GasChain {
            chain_id,
            provider: ProviderBuilder::new().connect_mocked_client((*asserter).clone()),
            balance: None,
        })
        .collect()
}

/// The gauge is the lowest balance over the payment chains, in whole gwei. A
/// failed read keeps the last balance of its chain, never reads as an empty key,
/// and counts.
#[tokio::test]
async fn the_gauge_is_the_lowest_balance_and_survives_a_failed_read() {
    let (first, second) = (Asserter::new(), Asserter::new());
    first.push_success(&wei(7_000_000_000_000_000));
    second.push_success(&wei(1_000_000_000_000_000));
    first.push_success(&wei(6_000_000_000_000_000));
    second.push_failure_msg("eth_getBalance refused");
    first.push_success(&wei(2_999_999_999));
    second.push_success(&wei(1_000_000_000_000_000));
    first.push_success(&wei(0));
    second.push_success(&wei(1_000_000_000_000_000));

    let mut chains = chains(&[&first, &second]);
    let metrics = Metrics::new();
    for (gwei, failures) in [(1_000_000, 0), (1_000_000, 1), (2, 1), (0, 1)] {
        publish(&mut chains, Address::repeat_byte(0x44), &metrics).await;
        for line in [
            format!("decdn_operator_gas_gwei {gwei}"),
            format!("decdn_operator_gas_read_failures_total {failures}"),
        ] {
            assert!(exports(&metrics, &line), "{line}");
        }
    }
}

/// The gauge waits for every chain: the lowest of the balances read so far can
/// hide an empty key on the chain that has none yet.
#[tokio::test]
async fn a_chain_with_no_balance_yet_holds_the_gauge_back() {
    let (first, second) = (Asserter::new(), Asserter::new());
    first.push_success(&wei(5_000_000_000));
    second.push_failure_msg("eth_getBalance refused");
    first.push_success(&wei(5_000_000_000));
    second.push_success(&wei(9_000_000_000));

    let mut chains = chains(&[&first, &second]);
    let metrics = Metrics::new();
    for gwei in [0, 5] {
        publish(&mut chains, Address::repeat_byte(0x44), &metrics).await;
        assert!(
            exports(&metrics, &format!("decdn_operator_gas_gwei {gwei}")),
            "{gwei}"
        );
    }
}

/// The loop reads at once and then every five minutes. A chain whose endpoint
/// hangs costs one timeout a round and does not stop the read of the next chain,
/// and `stop` ends the loop also in the middle of a read.
#[tokio::test(start_paused = true)]
async fn the_loop_reads_every_chain_at_its_interval_until_stopped() {
    use std::sync::atomic::Ordering;

    let (hung, hung_calls) = crate::chain_events::test_support::counting_hanging_provider();
    let answers = Asserter::new();
    for _ in 0..3 {
        answers.push_success(&wei(5_000_000_000));
    }
    let answering = ProviderBuilder::new().connect_mocked_client(answers.clone());
    let metrics = Arc::new(Metrics::new());
    let stop = CancellationToken::new();
    let task = tokio::spawn(run(
        vec![(1, hung.erased()), (2, answering.erased())],
        Address::repeat_byte(0x44),
        Arc::clone(&metrics),
        stop.clone(),
    ));

    let round = |n: usize| {
        assert_eq!(hung_calls.load(Ordering::Relaxed), n, "round {n}");
        assert_eq!(answers.read_q().len(), 3 - n, "round {n}");
        let failures = format!("decdn_operator_gas_read_failures_total {n}");
        assert!(exports(&metrics, &failures), "{failures}");
    };
    tokio::time::sleep(Duration::from_secs(11)).await;
    round(1);
    tokio::time::sleep(Duration::from_secs(288)).await;
    round(1);
    tokio::time::sleep(Duration::from_secs(12)).await;
    round(2);

    // Inside the third read of the hung chain.
    tokio::time::sleep(Duration::from_secs(294)).await;
    assert_eq!(hung_calls.load(Ordering::Relaxed), 3);
    stop.cancel();
    tokio::time::timeout(Duration::from_secs(1), task)
        .await
        .expect("the loop stops inside a read")
        .unwrap();
    assert_eq!(answers.read_q().len(), 1, "no read after the stop");
}
