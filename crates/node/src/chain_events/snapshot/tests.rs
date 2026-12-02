use super::*;
use alloy::primitives::{Bytes, U64};
use alloy::providers::ProviderBuilder;
use alloy::providers::mock::Asserter;
use alloy_json_rpc::ErrorPayload;

fn mocked() -> (Asserter, impl Provider + Clone) {
    let asserter = Asserter::new();
    let provider = ProviderBuilder::new().connect_mocked_client(asserter.clone());
    (asserter, provider)
}

/// The value `decdn_chain_snapshot_head_fallbacks_total` exports.
fn head_fallbacks(metrics: &Metrics) -> u64 {
    let text = metrics.encode().unwrap();
    text.lines()
        .find_map(|l| l.strip_prefix("decdn_chain_snapshot_head_fallbacks_total "))
        .unwrap()
        .parse()
        .unwrap()
}

fn payload(code: i64, message: &str) -> ErrorPayload {
    serde_json::from_value(serde_json::json!({ "code": code, "message": message })).unwrap()
}

/// The error the #2820 provider gave for a block it kept no state for.
fn unknown_state() -> ErrorPayload {
    payload(27, "Unknown state. First available state is 1")
}

/// The block each `eth_getCode` request named, in order.
fn code_read_blocks(asserter: &Asserter) -> Vec<String> {
    asserter
        .take_requests()
        .iter()
        .filter(|r| r.method() == "eth_getCode")
        .map(|r| {
            let params: Vec<serde_json::Value> =
                serde_json::from_str(r.params().unwrap().get()).unwrap();
            params
                .get(1)
                .and_then(serde_json::Value::as_str)
                .unwrap()
                .to_string()
        })
        .collect()
}

/// A snapshot sits the lag margin below the reported head while the
/// contract has code there.
#[tokio::test]
async fn snapshot_block_sits_the_margin_below_head() {
    let (asserter, provider) = mocked();
    let metrics = Metrics::new();
    asserter.push_success(&U64::from(1_000));
    asserter.push_success(&Bytes::from_static(&[0x60, 0x80]));

    let block = snapshot_block(&provider, Address::ZERO, &metrics)
        .await
        .ok();

    assert_eq!(block, Some(1_000 - SNAPSHOT_LAG_MARGIN_BLOCKS));
    assert_eq!(asserter.read_q().len(), 0);
    assert_eq!(code_read_blocks(&asserter), ["0x2e8"]);
    assert_eq!(head_fallbacks(&metrics), 0);
}

/// A contract deployed inside the margin has no code at the lagged block, so
/// the snapshot takes the head — including a head below the margin, whose
/// lagged block saturates at genesis. That head pin is not a fallback.
#[tokio::test]
async fn snapshot_block_takes_the_head_when_the_contract_is_younger() {
    let (asserter, provider) = mocked();
    let metrics = Metrics::new();
    asserter.push_success(&U64::from(1_000));
    asserter.push_success(&Bytes::new());
    asserter.push_success(&U64::from(SNAPSHOT_LAG_MARGIN_BLOCKS - 1));
    asserter.push_success(&Bytes::new());

    assert_eq!(
        snapshot_block(&provider, Address::ZERO, &metrics)
            .await
            .ok(),
        Some(1_000)
    );
    assert_eq!(
        snapshot_block(&provider, Address::ZERO, &metrics)
            .await
            .ok(),
        Some(SNAPSHOT_LAG_MARGIN_BLOCKS - 1)
    );
    assert_eq!(asserter.read_q().len(), 0);
    assert_eq!(head_fallbacks(&metrics), 0);
}

/// A provider that keeps no state at the lagged block but answers the code
/// read at the head pins the snapshot at the head (#2820), and counts the
/// fallback.
#[tokio::test]
async fn snapshot_block_takes_the_head_when_the_rpc_has_no_lagged_state() {
    let (asserter, provider) = mocked();
    let metrics = Metrics::new();
    asserter.push_success(&U64::from(1_000));
    asserter.push_failure(unknown_state());
    asserter.push_success(&Bytes::from_static(&[0x60, 0x80]));

    assert_eq!(
        snapshot_block(&provider, Address::ZERO, &metrics)
            .await
            .ok(),
        Some(1_000)
    );
    assert_eq!(asserter.read_q().len(), 0);
    assert_eq!(code_read_blocks(&asserter), ["0x2e8", "0x3e8"]);
    assert_eq!(head_fallbacks(&metrics), 1);
}

/// A rate limit at the lagged block fails the snapshot without a head probe,
/// so the retry reads the lagged block again.
#[tokio::test]
async fn snapshot_block_does_not_probe_the_head_after_a_rate_limit() {
    let (asserter, provider) = mocked();
    let metrics = Metrics::new();
    asserter.push_success(&U64::from(1_000));
    asserter.push_failure(payload(-32005, "exceeded project rate limit"));

    assert!(
        snapshot_block(&provider, Address::ZERO, &metrics)
            .await
            .is_err()
    );
    assert_eq!(code_read_blocks(&asserter), ["0x2e8"]);
    assert_eq!(head_fallbacks(&metrics), 0);
}

/// When the code read at the head fails too, the snapshot fails, and the
/// error is permanent only when both causes are. Either way the error keeps a
/// typed cause and names the other read's error.
#[tokio::test]
async fn snapshot_block_fails_when_the_head_code_read_fails_too() {
    let transient = || payload(19, "Temporary internal error");
    let permanent = || payload(-32602, "invalid params");
    for (lagged, head, want_permanent, root) in [
        (unknown_state(), transient(), false, "Unknown state"),
        (permanent(), transient(), false, "Temporary internal error"),
        (unknown_state(), permanent(), false, "Unknown state"),
        (
            permanent(),
            payload(-32601, "method not found"),
            true,
            "invalid params",
        ),
    ] {
        let (asserter, provider) = mocked();
        let metrics = Metrics::new();
        asserter.push_success(&U64::from(1_000));
        asserter.push_failure(lagged);
        asserter.push_failure(head);

        let err = snapshot_block(&provider, Address::ZERO, &metrics)
            .await
            .unwrap_err();

        assert_eq!(is_permanent_boot_error(&err), want_permanent, "{err:#}");
        let cause = err.root_cause().downcast_ref::<TransportError>();
        assert!(
            matches!(cause, Some(RpcError::ErrorResp(p)) if p.message.contains(root)),
            "root cause: {cause:?}"
        );
        assert_eq!(code_read_blocks(&asserter), ["0x2e8", "0x3e8"]);
        assert_eq!(head_fallbacks(&metrics), 0);
    }
}

/// A failed head number read fails the snapshot.
#[tokio::test]
async fn snapshot_block_fails_on_a_failed_head_read() {
    let (asserter, provider) = mocked();
    let metrics = Metrics::new();
    asserter.push_failure_msg("boom");

    assert!(
        snapshot_block(&provider, Address::ZERO, &metrics)
            .await
            .is_err()
    );
}
