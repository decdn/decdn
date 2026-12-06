use std::time::Duration;

use alloy::primitives::{Bloom, Log as PrimitiveLog, LogData};
use alloy::providers::ProviderBuilder;
use alloy::providers::mock::Asserter;
use alloy::rpc::types::Log;
use alloy::sol_types::{SolCall, SolError, SolValue};
use decdn_incentive::Deployment;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use super::*;

const OPERATOR: Address = Address::repeat_byte(0x0E);
const POOL: Address = Address::repeat_byte(0xB0);
const RECEIVER: Address = Address::repeat_byte(0xC5);
const TRANSMITTER: Address = Address::repeat_byte(0xD7);
const FEE_ROUTER: Address = Address::repeat_byte(0xFE);
const CONTRACTS: GovernanceContracts = GovernanceContracts {
    transmitter: TRANSMITTER,
    fee_router: FEE_ROUTER,
};
const SWEEP_TX: B256 = B256::repeat_byte(0x55);

const OTHER: Address = Address::repeat_byte(0x0F);
const THIRD: Address = Address::repeat_byte(0x10);

const fn share(operator: Address, micro_usdc: u64) -> PendingShare {
    PendingShare {
        operator,
        micro_usdc,
    }
}

/// An empty batch sends nothing; any non-zero total is swept, down to one
/// micro-USDC.
#[test]
fn plan_sweep_sends_any_non_zero_total_and_never_an_empty_batch() {
    assert_eq!(
        plan_sweep(&[share(OPERATOR, 1)], 32).unwrap(),
        SweepPlan::Send {
            operators: vec![OPERATOR],
            total: 1
        }
    );
    assert_eq!(
        plan_sweep(&[share(OPERATOR, 0), share(OTHER, 0)], 32).unwrap(),
        SweepPlan::Empty,
        "the pool never sends an empty batch"
    );
    assert_eq!(plan_sweep(&[], 32).unwrap(), SweepPlan::Empty);
}

/// Shares are swept together in one batch; an operator with nothing pending
/// and a repeated one are left out, as the pool leaves them out.
#[test]
fn plan_sweep_batches_shares_and_leaves_out_empty_and_repeated_operators() {
    let shares = [
        share(OPERATOR, 400),
        share(OTHER, 0),
        share(THIRD, 700),
        share(OPERATOR, 400),
    ];
    assert_eq!(
        plan_sweep(&shares, 32).unwrap(),
        SweepPlan::Send {
            operators: vec![OPERATOR, THIRD],
            total: 1_100
        }
    );
    assert_eq!(
        plan_sweep(&[share(OTHER, 0), share(THIRD, 700)], 32).unwrap(),
        SweepPlan::Send {
            operators: vec![THIRD],
            total: 700
        },
        "the sweeping operator's own share may be empty"
    );
}

/// A batch over `MAX_SWEEP_BATCH()` is refused before anything is sent.
#[test]
fn plan_sweep_refuses_a_batch_over_the_maximum() {
    let shares = [share(OPERATOR, 1), share(OTHER, 1), share(THIRD, 1)];
    let err = plan_sweep(&shares, 2).unwrap_err();
    assert!(err.to_string().contains("at most 2"), "{err}");
    assert!(
        plan_sweep(&[share(OPERATOR, 1), share(OTHER, 0), share(THIRD, 1)], 2).is_ok(),
        "an empty share does not count toward the maximum"
    );
}

fn log(address: Address, data: LogData) -> Log {
    Log {
        inner: PrimitiveLog { address, data },
        block_hash: None,
        block_number: Some(7),
        block_timestamp: None,
        transaction_hash: Some(SWEEP_TX),
        transaction_index: Some(0),
        log_index: Some(0),
        removed: false,
    }
}

fn receipt(logs: Vec<Log>) -> TransactionReceipt {
    TransactionReceipt {
        inner: alloy::consensus::ReceiptEnvelope::Eip1559(alloy::consensus::ReceiptWithBloom {
            receipt: alloy::consensus::Receipt {
                status: alloy::consensus::Eip658Value::Eip658(true),
                cumulative_gas_used: 0,
                logs,
            },
            logs_bloom: Bloom::ZERO,
        }),
        transaction_hash: SWEEP_TX,
        transaction_index: Some(0),
        block_hash: None,
        block_number: Some(7),
        gas_used: 0,
        effective_gas_price: 0,
        blob_gas_used: None,
        blob_gas_price: None,
        from: OPERATOR,
        to: Some(POOL),
        contract_address: None,
    }
}

fn swept(operator: Address, amount: u64, bytes: u64) -> LogData {
    PaymentPool::Swept {
        operator,
        servedBytes: U256::from(bytes),
        amount: U256::from(amount),
    }
    .encode_log_data()
}

fn sweep_sent(amount: u64, max_fee: u64) -> LogData {
    PaymentPool::SweepSent {
        amount: U256::from(amount),
        maxFee: U256::from(max_fee),
    }
    .encode_log_data()
}

/// Each swept operator's share comes from the pool's own `Swept` events, in
/// batch order, and the total and fee from its `SweepSent`.
#[test]
fn swept_shares_and_total_are_read_from_the_pools_events() {
    let r = receipt(vec![
        log(Address::repeat_byte(0x01), swept(OPERATOR, 9, 9)),
        log(Address::repeat_byte(0x01), sweep_sent(9, 9)),
        log(POOL, swept(OPERATOR, 1_500_000, 4_096)),
        log(POOL, swept(OTHER, 500_000, 1_024)),
        log(POOL, sweep_sent(2_000_000, 7)),
    ]);
    let events = swept_from_receipt(&r, POOL);
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].operator, OPERATOR);
    assert_eq!(events[0].amount, U256::from(1_500_000u64));
    assert_eq!(events[0].servedBytes, U256::from(4_096u64));
    assert_eq!(events[1].operator, OTHER);
    let sent = sweep_sent_from_receipt(&r, POOL).expect("the pool's SweepSent");
    assert_eq!(sent.amount, U256::from(2_000_000u64));
    assert_eq!(sent.maxFee, U256::from(7u64));
    assert!(swept_from_receipt(&receipt(vec![]), POOL).is_empty());
    assert!(sweep_sent_from_receipt(&receipt(vec![]), POOL).is_none());
}

/// The hook data is `abi.encode(SweepShare[])`: an offset word, the length,
/// then one `(operator, servedBytes, amount)` entry per operator. This pins
/// the decode to the layout `CctpSweepReceiver` decodes.
#[test]
fn sweep_shares_decode_the_hook_data_layout() {
    let mut hook = Vec::new();
    hook.extend_from_slice(U256::from(0x20u64).to_be_bytes::<32>().as_slice());
    hook.extend_from_slice(U256::from(2u64).to_be_bytes::<32>().as_slice());
    for (operator, bytes, amount) in [(OPERATOR, 4_096u64, 1_500_000u64), (OTHER, 1_024, 500_000)] {
        hook.extend_from_slice(operator.into_word().as_slice());
        hook.extend_from_slice(U256::from(bytes).to_be_bytes::<32>().as_slice());
        hook.extend_from_slice(U256::from(amount).to_be_bytes::<32>().as_slice());
    }
    let mut message = vec![0u8; HOOK_DATA];
    message.extend_from_slice(&hook);
    let shares = sweep_shares(&message).expect("the hook data decodes");
    assert_eq!(shares.len(), 2);
    assert_eq!(shares[0].operator, OPERATOR);
    assert_eq!(shares[0].servedBytes, U256::from(4_096u64));
    assert_eq!(shares[0].amount, U256::from(1_500_000u64));
    assert_eq!(shares[1].operator, OTHER);
    assert_eq!(
        hook,
        vec![
            PaymentPool::SweepShare {
                operator: OPERATOR,
                servedBytes: U256::from(4_096u64),
                amount: U256::from(1_500_000u64),
            },
            PaymentPool::SweepShare {
                operator: OTHER,
                servedBytes: U256::from(1_024u64),
                amount: U256::from(500_000u64),
            },
        ]
        .abi_encode(),
        "the encoder agrees with the hand-built layout"
    );
    assert!(sweep_shares(&[0u8; 10]).is_none(), "a short message");
}

/// A batch transaction is received once, whatever operators it carries.
#[test]
fn a_repeated_sweep_transaction_is_kept_once() {
    let other_tx = SweepTx {
        tx: B256::repeat_byte(0x66),
        ..sweep_tx()
    };
    assert_eq!(
        distinct(vec![sweep_tx(), other_tx.clone(), sweep_tx()]),
        vec![sweep_tx(), other_tx]
    );
}

/// A CCTP V2 message in Circle's `MessageV2` layout: version, source domain,
/// destination domain, nonce, sender, recipient, destination caller, two
/// finality thresholds, then a burn body whose hook data is a two-operator
/// batch: `OPERATOR` with 1.5 USDC and `OTHER` with 0.5 USDC.
fn cctp_message(source: u32, nonce: B256, caller: Address) -> Bytes {
    cctp_message_from(source, nonce, caller, POOL)
}

/// A sweep message whose burn body names `sender` as its `messageSender`.
fn cctp_message_from(source: u32, nonce: B256, caller: Address, sender: Address) -> Bytes {
    let mut m = Vec::new();
    m.extend_from_slice(&1u32.to_be_bytes());
    m.extend_from_slice(&source.to_be_bytes());
    m.extend_from_slice(&0u32.to_be_bytes());
    m.extend_from_slice(nonce.as_slice());
    m.extend_from_slice(B256::ZERO.as_slice());
    m.extend_from_slice(B256::ZERO.as_slice());
    m.extend_from_slice(caller.into_word().as_slice());
    m.extend_from_slice(&2_000u32.to_be_bytes());
    m.extend_from_slice(&2_000u32.to_be_bytes());
    let mut body = [0u8; 228];
    body[100..132].copy_from_slice(sender.into_word().as_slice());
    m.extend_from_slice(&body);
    m.extend_from_slice(
        &vec![
            PaymentPool::SweepShare {
                operator: OPERATOR,
                servedBytes: U256::from(4_096u64),
                amount: U256::from(1_500_000u64),
            },
            PaymentPool::SweepShare {
                operator: OTHER,
                servedBytes: U256::from(1_024u64),
                amount: U256::from(500_000u64),
            },
        ]
        .abi_encode(),
    );
    Bytes::from(m)
}

#[test]
fn the_message_header_names_domain_nonce_and_caller() {
    let message = cctp_message(3, B256::repeat_byte(0x9A), RECEIVER);
    assert_eq!(source_domain(&message), Some(3));
    assert_eq!(message_nonce(&message), Some(B256::repeat_byte(0x9A)));
    assert_eq!(destination_caller(&message), Some(RECEIVER));
    assert_eq!(
        source_domain(&[0u8; 3]),
        None,
        "a short message has no header"
    );
}

/// A two-operator batch sweep receipt: the pool's `Swept` events and
/// `SweepSent`, and the messenger's `MessageSent`, whose header names source
/// domain 3.
fn sweep_receipt() -> TransactionReceipt {
    let sent = MessageTransmitterV2::MessageSent {
        message: cctp_message(3, B256::ZERO, RECEIVER),
    };
    receipt(vec![
        log(POOL, swept(OPERATOR, 1_500_000, 4_096)),
        log(POOL, swept(OTHER, 500_000, 1_024)),
        log(POOL, sweep_sent(2_000_000, 0)),
        log(Address::repeat_byte(0xEE), sent.encode_log_data()),
    ])
}

/// An Iris server that answers pending once, then the attested message.
async fn iris(message: &Bytes) -> MockServer {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v2/messages/3"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "messages": [{"message": "0x", "attestation": "PENDING", "status": "pending_confirmations"}]
        })))
        .up_to_n_times(1)
        .with_priority(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/v2/messages/3"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "messages": [{"message": message.to_string(), "attestation": "0xaabb", "status": "complete"}]
        })))
        .with_priority(2)
        .mount(&server)
        .await;
    server
}

fn sweep_tx() -> SweepTx {
    SweepTx {
        pool: PaymentPoolChain {
            rpc_url: "http://payment.invalid".to_owned(),
            deployment: Deployment {
                chain_id: 84_532,
                payment_pool: POOL,
            },
        },
        tx: SWEEP_TX,
    }
}

/// Receive one sweep against a mocked governance chain whose `usedNonces`
/// answers `used` and whose `isKnownPool` answers `known`.
async fn receive(used: bool, known: bool, iris_message: Bytes, dry_run: bool) -> Vec<ReceiveLine> {
    receive_on(&Asserter::new(), used, known, iris_message, dry_run).await
}

/// [`receive`] on `asserter`, which keeps the requests sent.
async fn receive_on(
    asserter: &Asserter,
    used: bool,
    known: bool,
    iris_message: Bytes,
    dry_run: bool,
) -> Vec<ReceiveLine> {
    let server = iris(&iris_message).await;
    asserter.push_success(&Bytes::from(U256::from(u8::from(used)).abi_encode()));
    asserter.push_success(&Bytes::from(known.abi_encode()));
    let governance = ProviderBuilder::new().connect_mocked_client(asserter.clone());
    let client = iris::client().unwrap();
    let wait = IrisWait {
        first: Duration::ZERO,
        max: Duration::ZERO,
        attempts: 3,
    };
    let uri = server.uri();
    let on = Receiving {
        governance: &governance,
        operator: OPERATOR,
        receiver: RECEIVER,
        iris: &uri,
        client: &client,
        wait: &wait,
        dry_run,
    };
    receive_one(&sweep_tx(), &sweep_receipt(), CONTRACTS, &on)
        .await
        .unwrap()
}

/// A message the transmitter already marked used is skipped: another operator
/// of the batch, anyone else, or an earlier run received it. The line still
/// reports the batch size and this operator's entry from the hook data.
#[tokio::test]
async fn an_already_received_sweep_is_skipped() {
    let message = cctp_message(3, B256::repeat_byte(0x01), RECEIVER);
    let lines = receive(true, true, message, false).await;
    assert_eq!(
        lines,
        vec![ReceiveLine {
            pool: "eip155:84532:0xb0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0".to_owned(),
            sweep_tx: format!("{SWEEP_TX:#x}"),
            outcome: "already_received".to_owned(),
            batch_operators: Some(2),
            share_micro_usdc: Some(1_500_000),
            receive_tx: None,
            known_pool: None,
            credit_bytes: None,
        }]
    );
}

/// A pending attestation is waited out; an unused nonce is then ready to
/// receive (a dry run stops before the send).
#[tokio::test]
async fn a_pending_then_complete_sweep_is_ready_to_receive() {
    let message = cctp_message(3, B256::repeat_byte(0x02), RECEIVER);
    let lines = receive(false, true, message, true).await;
    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0].outcome, "dry_run");
    assert_eq!(lines[0].known_pool, Some(true));
}

/// A dry run reads whether `FeeRouter` lists the deployment, before any gas
/// is spent: a sweep from an unlisted deployment earns no vote weight.
#[tokio::test]
async fn a_dry_run_reports_an_unlisted_pool() {
    let message = cctp_message(3, B256::repeat_byte(0x04), RECEIVER);
    let lines = receive(false, false, message, true).await;
    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0].outcome, "dry_run");
    assert_eq!(lines[0].known_pool, Some(false));
    assert_eq!(lines[0].credit_bytes, None);
}

/// The known-pool read names the burn sender and source domain of the
/// attested message itself, not the deployment the sweep was found under: one
/// transaction can sweep several deployments to the same receiver.
#[tokio::test]
async fn the_known_pool_read_names_the_messages_own_sender() {
    let sender = Address::repeat_byte(0x5E);
    let message = cctp_message_from(3, B256::repeat_byte(0x05), RECEIVER, sender);
    let asserter = Asserter::new();
    let lines = receive_on(&asserter, false, false, message, true).await;
    assert_eq!(lines[0].known_pool, Some(false));
    let call = asserter
        .take_requests()
        .into_iter()
        .filter(|request| request.method() == "eth_call")
        .map(|request| {
            let params: Vec<serde_json::Value> =
                serde_json::from_str(request.params().unwrap().get()).unwrap();
            let tx = &params[0];
            let input = tx.get("input").or_else(|| tx.get("data")).unwrap();
            (
                tx["to"].as_str().unwrap().parse::<Address>().unwrap(),
                input.as_str().unwrap().parse::<Bytes>().unwrap(),
            )
        })
        .find(|(to, _)| *to == FEE_ROUTER)
        .expect("an isKnownPool read");
    let read = FeeRouter::isKnownPoolCall::abi_decode(&call.1).unwrap();
    assert_eq!(
        (read.adapter, read.sourceDomain, read.pool),
        (RECEIVER, 3, sender)
    );
}

/// The text line carries the known-pool answer and the credit, not only the
/// JSON line.
#[test]
fn the_text_line_reports_known_pool_and_credit() {
    let line = ReceiveLine {
        pool: POOL_ACCOUNT.to_owned(),
        sweep_tx: format!("{SWEEP_TX:#x}"),
        outcome: "received".to_owned(),
        batch_operators: Some(2),
        share_micro_usdc: Some(1_500_000),
        receive_tx: Some("0xab".to_owned()),
        known_pool: Some(true),
        credit_bytes: Some(4_096),
    };
    let text = line.text();
    assert!(text.contains(" known_pool=true"), "{text}");
    assert!(text.contains(" credit_bytes=4096"), "{text}");
}

fn deposited(operator: Address, credit: u64) -> LogData {
    FeeRouter::Deposited {
        depositor: RECEIVER,
        operator,
        amount: U256::from(1_000u64),
        servedBytes: U256::from(credit),
        credit: U256::from(credit),
        epoch: 9,
    }
    .encode_log_data()
}

/// The credit sums this operator's `Deposited` logs from the receiver's
/// `FeeRouter`; another operator's entry and another emitter's look-alike
/// log do not count.
#[test]
fn credited_bytes_sums_this_operators_deposits_in_the_router() {
    let receipt = receipt(vec![
        log(FEE_ROUTER, deposited(OPERATOR, 4_096)),
        log(FEE_ROUTER, deposited(OTHER, 1_024)),
        log(FEE_ROUTER, deposited(OPERATOR, 100)),
        log(Address::repeat_byte(0x99), deposited(OPERATOR, 7)),
    ]);
    assert_eq!(credited_bytes(&receipt, FEE_ROUTER, OPERATOR), 4_196);
    assert_eq!(credited_bytes(&receipt, FEE_ROUTER, THIRD), 0);
}

/// A message whose destination caller is another contract is not ours to
/// receive, and no chain read is made for it.
#[tokio::test]
async fn a_message_for_another_receiver_is_left_alone() {
    let message = cctp_message(3, B256::repeat_byte(0x03), Address::repeat_byte(0x99));
    let server = iris(&message).await;
    let governance = ProviderBuilder::new().connect_mocked_client(Asserter::new());
    let client = iris::client().unwrap();
    let wait = IrisWait {
        first: Duration::ZERO,
        max: Duration::ZERO,
        attempts: 3,
    };
    let uri = server.uri();
    let on = Receiving {
        governance: &governance,
        operator: OPERATOR,
        receiver: RECEIVER,
        iris: &uri,
        client: &client,
        wait: &wait,
        dry_run: false,
    };
    let lines = receive_one(&sweep_tx(), &sweep_receipt(), CONTRACTS, &on)
        .await
        .unwrap();
    assert_eq!(lines[0].outcome, "not_for_receiver");
}

/// A receipt with no CCTP message is not a sweep.
#[tokio::test]
async fn a_receipt_without_a_cctp_message_is_an_error() {
    let governance = ProviderBuilder::new().connect_mocked_client(Asserter::new());
    let client = iris::client().unwrap();
    let wait = IrisWait::default();
    let on = Receiving {
        governance: &governance,
        operator: OPERATOR,
        receiver: RECEIVER,
        iris: "http://iris.invalid",
        client: &client,
        wait: &wait,
        dry_run: true,
    };
    let err = receive_one(&sweep_tx(), &receipt(vec![]), CONTRACTS, &on)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("MessageSent"), "{err}");
}

const POOL_ACCOUNT: &str = "eip155:84532:0xb0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0";

/// A line planned to sweep `OPERATOR`'s 900 micro-USDC, with `OTHER` listed
/// twice and nothing pending.
fn planned_line(pool: &str) -> SweepLine {
    let mut line = SweepLine::new(pool.to_owned());
    line.pending = vec![share(OPERATOR, 900), share(OTHER, 0), share(OTHER, 0)];
    line.batch = vec![OPERATOR];
    line.total_micro_usdc = 900;
    line
}

/// A swept line counts the operators the batch carries, not the listed ones,
/// and names each listed operator with nothing pending once as skipped.
#[test]
fn a_swept_line_counts_the_batch_and_names_skipped_operators() {
    let mut line = planned_line(POOL_ACCOUNT);
    line.pending.push(share(OPERATOR, 900));
    line.outcome = SweepOutcome::Swept;
    line.tx = Some(format!("{SWEEP_TX:#x}"));
    line.sent_micro_usdc = Some(900);
    line.max_fee_micro_usdc = Some(0);
    let text = line.text();
    let first = text.lines().next().unwrap();
    assert!(first.contains(" operators=1 "), "{text}");
    assert!(first.contains(&format!(" skipped={OTHER} ")), "{text}");
    assert!(first.contains(&format!(" tx={SWEEP_TX:#x} ")), "{text}");
}

/// A line with nothing pending prints no total, count or skipped list.
#[test]
fn a_line_with_nothing_pending_prints_no_batch() {
    let mut line = SweepLine::new(POOL_ACCOUNT.to_owned());
    line.pending = vec![share(OPERATOR, 0)];
    assert_eq!(
        line.text(),
        format!("pool={POOL_ACCOUNT} (nothing pending; nothing sent)")
    );
}

/// A failed line prints the transaction it holds, its error, and the shares
/// its receipt swept.
#[test]
fn a_failed_line_prints_its_tx_and_swept_shares() {
    let mut line = planned_line(POOL_ACCOUNT);
    line.tx = Some(format!("{SWEEP_TX:#x}"));
    line.swept = vec![SweptShare {
        operator: OPERATOR,
        micro_usdc: 900,
        served_bytes: 7,
    }];
    line.fail(SweepOutcome::Failed, &anyhow::anyhow!("no SweepSent event"));
    let text = line.text();
    let mut lines = text.lines();
    let first = lines.next().unwrap();
    assert!(first.contains(&format!(" tx={SWEEP_TX:#x} ")), "{text}");
    assert!(first.ends_with("(failed: no SweepSent event)"), "{text}");
    assert!(
        lines.next().unwrap().contains("swept_usdc=0.0009"),
        "{text}"
    );
}

/// A line's error keeps every layer of its cause chain and drops RPC URLs,
/// which can carry an API key.
#[test]
fn a_line_error_keeps_its_causes_and_drops_rpc_urls() {
    let err = anyhow::anyhow!("error sending request for url (https://rpc.example/v2/SECRETKEY)")
        .context(format!("PaymentPool.pending({OPERATOR})"));
    let mut line = SweepLine::new(POOL_ACCOUNT.to_owned());
    line.fail(SweepOutcome::Failed, &err);
    let error = line.error.clone().unwrap();
    assert!(
        error.contains(&format!("PaymentPool.pending({OPERATOR})")),
        "{error}"
    );
    assert!(error.contains("error sending request"), "{error}");
    assert!(!error.contains("SECRETKEY"), "{error}");
    let json = serde_json::to_value(&line).unwrap();
    assert_eq!(json["outcome"], "failed");
    assert!(!json.to_string().contains("SECRETKEY"), "{json}");
}

/// The run fails when a pool failed or would revert, and names it and each
/// pool it did not send. Clean lines pass.
#[test]
fn the_run_fails_on_a_failed_or_reverting_pool() {
    let clean = |outcome| {
        let mut line = SweepLine::new("eip155:1:0xaa".to_owned());
        line.outcome = outcome;
        line
    };
    refused_pools(&[
        clean(SweepOutcome::Swept),
        clean(SweepOutcome::NothingPending),
        clean(SweepOutcome::DryRun),
    ])
    .unwrap();
    let mut failed = SweepLine::new("eip155:2:0xbb".to_owned());
    failed.fail(SweepOutcome::Failed, &anyhow::anyhow!("boom"));
    let mut skipped = SweepLine::new("eip155:3:0xcc".to_owned());
    skipped.outcome = SweepOutcome::NotSent;
    let err = refused_pools(&[clean(SweepOutcome::Swept), failed, skipped])
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("failed on eip155:2:0xbb; not sent: eip155:3:0xcc"),
        "{err}"
    );
    let mut reverting = SweepLine::new("eip155:4:0xdd".to_owned());
    reverting.fail(
        SweepOutcome::WouldRevert,
        &anyhow::anyhow!("NothingToSweep()"),
    );
    let err = refused_pools(&[reverting]).unwrap_err().to_string();
    assert!(err.contains("failed on eip155:4:0xdd;"), "{err}");
}

/// The ABI answer of `pending` with `micro` micro-USDC.
fn pending_answer(micro: u64) -> Bytes {
    Bytes::from((U256::from(10u8), U256::from(micro)).abi_encode())
}

/// A mocked pool that answers `pending` with `shares`, then
/// `MAX_SWEEP_BATCH() = 32`.
fn pool_with(shares: &[u64]) -> Asserter {
    let asserter = Asserter::new();
    for &micro in shares {
        asserter.push_success(&pending_answer(micro));
    }
    asserter.push_success(&Bytes::from(U256::from(32u8).abi_encode()));
    asserter
}

/// The pool at `POOL` over `asserter`.
fn mocked_pool(
    asserter: &Asserter,
) -> PaymentPool::PaymentPoolInstance<impl Provider + Clone + use<>> {
    PaymentPool::new(
        POOL,
        ProviderBuilder::new().connect_mocked_client(asserter.clone()),
    )
}

/// The plan batches each listed operator with a share once and leaves the
/// others out.
#[tokio::test]
async fn the_plan_batches_the_operators_with_a_share() {
    let asserter = pool_with(&[900, 0, 900]);
    let line = plan_on(
        &mocked_pool(&asserter),
        POOL_ACCOUNT.to_owned(),
        &[OPERATOR, OTHER, OPERATOR],
    )
    .await
    .unwrap();
    assert_eq!(line.outcome, SweepOutcome::NothingPending);
    assert_eq!(line.batch, vec![OPERATOR]);
    assert_eq!(line.total_micro_usdc, 900);
    assert_eq!(line.skipped(), vec![OTHER]);
}

/// A failed `pending` read names the operator it was for.
#[tokio::test]
async fn a_failed_read_names_its_operator() {
    let asserter = Asserter::new();
    asserter.push_success(&pending_answer(900));
    asserter.push_failure_msg("upstream unavailable");
    let err = plan_on(
        &mocked_pool(&asserter),
        POOL_ACCOUNT.to_owned(),
        &[OPERATOR, OTHER],
    )
    .await
    .unwrap_err();
    let err = format!("{err:#}");
    assert!(
        err.contains(&format!("PaymentPool.pending({OTHER})")),
        "{err}"
    );
    assert!(err.contains("upstream unavailable"), "{err}");
}

/// Whether `asserter` saw an `eth_call` of `sweep`.
fn simulated_sweep(asserter: &Asserter) -> bool {
    let selector = alloy::primitives::hex::encode(PaymentPool::sweepCall::SELECTOR);
    asserter.take_requests().iter().any(|request| {
        request.method() == "eth_call"
            && request
                .params()
                .is_some_and(|params| params.get().contains(&selector))
    })
}

/// A revert answer whose revert data is `data`.
fn revert(message: &str, data: &[u8]) -> alloy_json_rpc::ErrorPayload {
    let data = format!("\"{}\"", alloy::primitives::hex::encode_prefixed(data));
    alloy_json_rpc::ErrorPayload {
        code: 3,
        message: message.to_owned().into(),
        data: Some(serde_json::value::RawValue::from_string(data).unwrap()),
    }
}

/// A simulated sweep that passes makes the line `dry_run`.
#[tokio::test]
async fn a_simulated_sweep_that_passes_is_a_dry_run() {
    let asserter = Asserter::new();
    asserter.push_success(&Bytes::new());
    let mut line = planned_line(POOL_ACCOUNT);
    simulate_on(&mocked_pool(&asserter), &mut line)
        .await
        .unwrap();
    assert_eq!(line.outcome, SweepOutcome::DryRun);
    assert!(simulated_sweep(&asserter));
}

/// A simulated sweep that reverts with one of the pool's errors makes the
/// line `would_revert` and names the error.
#[tokio::test]
async fn a_pool_revert_is_named() {
    let asserter = Asserter::new();
    asserter.push_failure(revert(
        "execution reverted",
        &PaymentPool::NothingToSweep::SELECTOR,
    ));
    let mut line = planned_line(POOL_ACCOUNT);
    simulate_on(&mocked_pool(&asserter), &mut line)
        .await
        .unwrap();
    assert_eq!(line.outcome, SweepOutcome::WouldRevert);
    let error = line.error.unwrap();
    assert!(
        error.contains("the pool reverts NothingToSweep()"),
        "{error}"
    );
}

/// A revert from outside the pool, such as the CCTP messenger's
/// `Error(string)`, makes the line `would_revert` with the reason decoded
/// from the revert data, and does not claim a pool error.
#[tokio::test]
async fn a_bridge_revert_decodes_its_reason() {
    let reason = alloy::sol_types::Revert::from("Max fee must be less than amount");
    let asserter = Asserter::new();
    asserter.push_failure(revert("execution reverted", &reason.abi_encode()));
    let mut line = planned_line(POOL_ACCOUNT);
    simulate_on(&mocked_pool(&asserter), &mut line)
        .await
        .unwrap();
    assert_eq!(line.outcome, SweepOutcome::WouldRevert);
    let error = line.error.unwrap();
    assert!(
        error.starts_with("revert: Max fee must be less than amount: "),
        "{error}"
    );
    assert!(!error.contains("the pool reverts"), "{error}");
}

/// A revert answer with no revert data, as a bare `revert()` gives, still
/// makes the line `would_revert` and keeps the node's message.
#[tokio::test]
async fn a_revert_without_data_would_revert() {
    let asserter = Asserter::new();
    asserter.push_failure(alloy_json_rpc::ErrorPayload {
        code: 3,
        message: "execution reverted: bridge refused".into(),
        data: None,
    });
    let mut line = planned_line(POOL_ACCOUNT);
    simulate_on(&mocked_pool(&asserter), &mut line)
        .await
        .unwrap();
    assert_eq!(line.outcome, SweepOutcome::WouldRevert);
    let error = line.error.unwrap();
    assert!(error.contains("bridge refused"), "{error}");
}

/// A simulation that fails other than by a revert is an error, not a line.
#[tokio::test]
async fn a_failed_simulation_is_an_error() {
    let asserter = Asserter::new();
    asserter.push_failure_msg("upstream unavailable");
    let mut line = planned_line(POOL_ACCOUNT);
    let err = simulate_on(&mocked_pool(&asserter), &mut line)
        .await
        .unwrap_err();
    assert!(
        format!("{err:#}").contains("upstream unavailable"),
        "{err:#}"
    );
    assert_eq!(line.outcome, SweepOutcome::NothingPending);
}

/// The receipt of a sweep of `OPERATOR`'s 900 micro-USDC, with its `SweepSent`
/// event when `sweep_sent` is true.
fn landed(sweep_sent: bool) -> TransactionReceipt {
    let mut logs = vec![log(POOL, swept(OPERATOR, 900, 7))];
    if sweep_sent {
        logs.push(log(POOL, self::sweep_sent(900, 3)));
    }
    decdn_incentive::test_rpc::mined_receipt(POOL, logs)
}

/// The pool at `POOL` over `rpc`.
fn scripted_pool(
    rpc: decdn_incentive::test_rpc::ScriptedRpc,
) -> PaymentPool::PaymentPoolInstance<impl Provider + Clone + use<>> {
    PaymentPool::new(POOL, rpc.provider())
}

const SCRIPTED_TX: &str = "0xefefefefefefefefefefefefefefefefefefefefefefefefefefefefefefefef";

/// A sweep that confirms with its `SweepSent` event makes the line `swept`,
/// and sends only the batch's operators.
#[tokio::test(start_paused = true)]
async fn a_confirmed_sweep_is_swept() {
    let rpc = decdn_incentive::test_rpc::ScriptedRpc::mined(landed(true));
    let mut line = planned_line(POOL_ACCOUNT);
    send_on(&scripted_pool(rpc.clone()), &mut line)
        .await
        .unwrap();
    assert_eq!(line.outcome, SweepOutcome::Swept);
    assert_eq!(line.tx.as_deref(), Some(SCRIPTED_TX));
    assert_eq!(line.sent_micro_usdc, Some(900));
    assert_eq!(line.max_fee_micro_usdc, Some(3));
    assert_eq!(line.swept.len(), 1);
    assert_eq!(
        rpc.sent_inputs(),
        vec![Bytes::from(
            PaymentPool::sweepCall {
                operators: vec![OPERATOR]
            }
            .abi_encode()
        )]
    );
}

/// A sweep that confirms without a `SweepSent` event fails, and the line
/// keeps its transaction and swept shares.
#[tokio::test(start_paused = true)]
async fn a_sweep_without_sweep_sent_keeps_its_tx() {
    let rpc = decdn_incentive::test_rpc::ScriptedRpc::mined(landed(false));
    let mut line = planned_line(POOL_ACCOUNT);
    let err = send_on(&scripted_pool(rpc), &mut line).await.unwrap_err();
    assert!(err.to_string().contains("SweepSent"), "{err}");
    assert_eq!(line.tx.as_deref(), Some(SCRIPTED_TX));
    assert_eq!(line.swept.len(), 1);
    assert_ne!(line.outcome, SweepOutcome::Swept);
}

/// A sweep that reverts on chain fails, and the line keeps its transaction.
#[tokio::test(start_paused = true)]
async fn a_reverted_sweep_keeps_its_tx() {
    let rpc = decdn_incentive::test_rpc::ScriptedRpc::mined(
        decdn_incentive::test_rpc::reverted_receipt(POOL),
    );
    let mut line = planned_line(POOL_ACCOUNT);
    let err = format!(
        "{:#}",
        send_on(&scripted_pool(rpc), &mut line).await.unwrap_err()
    );
    assert!(
        err.contains(&format!("PaymentPool.sweep on {POOL_ACCOUNT}")),
        "{err}"
    );
    assert_eq!(line.tx.as_deref(), Some(SCRIPTED_TX));
}

/// A sweep whose receipt is never read can still confirm: the line keeps
/// its transaction, so the operator can check it before a re-run.
#[tokio::test(start_paused = true)]
async fn an_unconfirmed_sweep_keeps_its_tx() {
    let rpc = decdn_incentive::test_rpc::ScriptedRpc::parked_receipt();
    let mut line = planned_line(POOL_ACCOUNT);
    send_on(&scripted_pool(rpc), &mut line).await.unwrap_err();
    assert_eq!(line.tx.as_deref(), Some(SCRIPTED_TX));
}

/// A live run stops at the first sweep that fails: the pools before it keep
/// their sweeps, and each later pool with a batch is not sent.
#[tokio::test(start_paused = true)]
async fn a_live_run_stops_at_the_first_failed_sweep() {
    use decdn_incentive::test_rpc::{ScriptedRpc, reverted_receipt};
    let later = ScriptedRpc::mined(landed(true));
    let planned = vec![
        (
            scripted_pool(ScriptedRpc::mined(landed(true))),
            planned_line("eip155:1:0xaa"),
        ),
        (
            scripted_pool(ScriptedRpc::mined(reverted_receipt(POOL))),
            planned_line("eip155:2:0xbb"),
        ),
        (scripted_pool(later.clone()), planned_line("eip155:3:0xcc")),
        (
            scripted_pool(ScriptedRpc::mined(landed(true))),
            SweepLine::new("eip155:4:0xdd".to_owned()),
        ),
    ];
    let lines = run_planned(planned, false).await.unwrap();
    let outcomes: Vec<SweepOutcome> = lines.iter().map(|line| line.outcome).collect();
    assert_eq!(
        outcomes,
        vec![
            SweepOutcome::Swept,
            SweepOutcome::Failed,
            SweepOutcome::NotSent,
            SweepOutcome::NothingPending,
        ]
    );
    assert_eq!(lines[0].tx.as_deref(), Some(SCRIPTED_TX));
    assert_eq!(lines[1].tx.as_deref(), Some(SCRIPTED_TX));
    assert!(later.sent_inputs().is_empty());
    let err = refused_pools(&lines).unwrap_err().to_string();
    assert!(
        err.contains("failed on eip155:2:0xbb; not sent: eip155:3:0xcc"),
        "{err}"
    );
}

/// A dry run simulates every pool with a batch, past a pool that would
/// revert, and simulates nothing for a pool with nothing pending.
#[tokio::test]
async fn a_dry_run_simulates_every_pool() {
    let passing = Asserter::new();
    passing.push_success(&Bytes::new());
    let reverting = Asserter::new();
    reverting.push_failure(revert(
        "execution reverted",
        &PaymentPool::NothingToSweep::SELECTOR,
    ));
    let empty = Asserter::new();
    let planned = vec![
        (mocked_pool(&reverting), planned_line("eip155:1:0xaa")),
        (mocked_pool(&passing), planned_line("eip155:2:0xbb")),
        (
            mocked_pool(&empty),
            SweepLine::new("eip155:3:0xcc".to_owned()),
        ),
    ];
    let lines = run_planned(planned, true).await.unwrap();
    let outcomes: Vec<SweepOutcome> = lines.iter().map(|line| line.outcome).collect();
    assert_eq!(
        outcomes,
        vec![
            SweepOutcome::WouldRevert,
            SweepOutcome::DryRun,
            SweepOutcome::NothingPending,
        ]
    );
    assert!(empty.take_requests().is_empty());
}
