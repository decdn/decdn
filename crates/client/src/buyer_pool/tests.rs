use super::{
    AllowanceShortfall, EscrowUnconfirmed, EscrowUntracked, LOW_WATER_DIVISOR, NonceFloor,
    OpenUnconfirmed, OwnedPayer, PaymentPool, PoolNotOpen, TopUpUnconfirmed, UnconfirmedEscrows,
    approval_floor, approve_decision, ensure_allowance, escrowed_but_untracked, floored_nonce,
    grade_deposit_credit, issue_self_capability, open_pool, pool_accepts_funds, recovery_amount,
    refill_amount, self_owned_lane_ctx, send_open_pool, send_top_up_at, top_up,
    top_up_unless_ended, topped_up_from_receipt,
};
use alloy::dyn_abi::Eip712Domain;
use alloy::primitives::{Address, B256, Bytes, TxHash, U256};
use alloy::providers::Provider;
use alloy::signers::local::PrivateKeySigner;
use decdn_incentive::test_rpc::{SCRIPTED_NONCE, SCRIPTED_TX, ScriptedRpc, mined_receipt};
use decdn_incentive::tx::{RECEIPT_TIMEOUT, SendLegLayer};
use decdn_incentive::{BuyerPoolState, DepositOutcome, MemoryBuyerPoolStore, StoreError};
use decdn_incentive::{SignedCapability, voucher_domain};
use std::sync::Arc;

const CHAIN_ID: u64 = 421_614;

fn domain() -> Eip712Domain {
    voucher_domain(CHAIN_ID, Address::repeat_byte(0xCC))
}

/// A `PaymentPool` on a filler-free provider whose RPC calls are answered
/// in order by `asserter`; a call past the queue fails in transport. The
/// provider carries the send-leg marker, as the production builders do, so
/// the one request `send()` makes is read as the send.
fn mocked_pool(
    asserter: alloy::providers::mock::Asserter,
) -> PaymentPool::PaymentPoolInstance<impl Provider + Clone> {
    PaymentPool::new(
        Address::repeat_byte(0x01),
        alloy::providers::ProviderBuilder::default()
            .layer(SendLegLayer)
            .connect_mocked_client(asserter),
    )
}

/// [`mocked_pool`] with a gas filler, so `send()` reads the gas estimate and
/// the fees before it sends: an empty queue then fails a chain read, not the
/// send request.
fn filled_pool(
    asserter: alloy::providers::mock::Asserter,
) -> PaymentPool::PaymentPoolInstance<impl Provider + Clone> {
    PaymentPool::new(
        Address::repeat_byte(0x01),
        alloy::providers::ProviderBuilder::default()
            .layer(SendLegLayer)
            .with_gas_estimation()
            .connect_mocked_client(asserter),
    )
}

/// A `topUp` whose chain reads fail before the send signed nothing, so it is
/// not unconfirmed: no [`TopUpUnconfirmed`] in the error, `escrows` releases
/// the entry, and nothing is re-sent (#2431).
#[tokio::test]
async fn a_top_up_whose_reads_fail_before_the_send_is_not_unconfirmed() {
    let asserter = alloy::providers::mock::Asserter::new();
    asserter.push_success(&U256::from(5u64));
    let escrows = UnconfirmedEscrows::default();
    let err = top_up(
        &filled_pool(asserter),
        Address::repeat_byte(0x22),
        B256::repeat_byte(0x33),
        U256::from(1_000u64),
        Some(&escrows),
        None,
        None,
    )
    .await
    .unwrap_err();
    assert!(err.downcast_ref::<TopUpUnconfirmed>().is_none(), "{err:#}");
    let msg = format!("{err:#}");
    assert!(msg.contains("submit topUp"), "{msg}");
    assert!(msg.contains("eth_estimateGas"), "{msg}");
    assert!(!msg.contains("eth_sendTransaction"), "{msg}");
    assert!(escrows.top_ups().is_empty());
}

/// A `topUp` submit that fails in transport may have been broadcast, so it
/// carries [`TopUpUnconfirmed`] with no hash and the nonce it was sent with,
/// and `escrows` keeps the same entry: a caller that drops the error can still
/// name it.
#[tokio::test]
async fn a_transport_failed_top_up_submit_is_unconfirmed_with_its_nonce() {
    let asserter = alloy::providers::mock::Asserter::new();
    asserter.push_success(&U256::from(5u64));
    let escrows = UnconfirmedEscrows::default();
    let err = top_up(
        &mocked_pool(asserter),
        Address::repeat_byte(0x22),
        B256::repeat_byte(0x33),
        U256::from(1_000u64),
        Some(&escrows),
        None,
        None,
    )
    .await
    .unwrap_err();
    let unconfirmed = TopUpUnconfirmed { tx: None, nonce: 5 };
    assert_eq!(err.downcast_ref::<TopUpUnconfirmed>(), Some(&unconfirmed));
    assert!(format!("{err:#}").contains("nonce 5"), "{err:#}");
    assert_eq!(escrows.top_ups(), vec![unconfirmed]);
}

/// Run [`top_up`] against a mocked pool whose RPC calls `asserter` answers,
/// holding it in `escrows`.
async fn top_up_mocked(
    asserter: alloy::providers::mock::Asserter,
    escrows: &UnconfirmedEscrows,
) -> anyhow::Result<(super::ToppedUpPool, super::UnrecordedEscrow)> {
    top_up(
        &mocked_pool(asserter),
        Address::repeat_byte(0x22),
        B256::repeat_byte(0x33),
        U256::from(1_000u64),
        Some(escrows),
        None,
        None,
    )
    .await
}

/// #2565: a `topUp` submit answered `replacement transaction underpriced`
/// lost its nonce on the answering backend only. A gateway that retried the
/// signed bytes there after another backend accepted them leaves the first
/// copy able to win the nonce, so the `topUp` is not re-sent on a fresh nonce:
/// it carries [`TopUpUnconfirmed`] with its nonce, and `escrows` keeps the
/// entry.
#[tokio::test]
async fn a_top_up_submit_answered_underpriced_is_unconfirmed_not_re_sent() {
    let asserter = alloy::providers::mock::Asserter::new();
    asserter.push_success(&U256::from(5u64));
    asserter.push_failure_msg("replacement transaction underpriced");
    // A re-send would read this nonce and broadcast at it.
    asserter.push_success(&U256::from(6u64));
    asserter.push_success(&B256::repeat_byte(0xab));
    let escrows = UnconfirmedEscrows::default();
    let err = top_up_mocked(asserter.clone(), &escrows).await.unwrap_err();
    let unconfirmed = TopUpUnconfirmed { tx: None, nonce: 5 };
    assert_eq!(err.downcast_ref::<TopUpUnconfirmed>(), Some(&unconfirmed));
    assert!(
        format!("{err:#}").contains("replacement transaction underpriced"),
        "{err:#}"
    );
    assert_eq!(escrows.top_ups(), vec![unconfirmed]);
    assert_eq!(asserter.read_q().len(), 2, "no re-send was tried");
}

/// #2520: a lane build's `topUp` is refused before its send once its fetch
/// has ended. Nothing reaches the RPC, so nothing escrows.
#[tokio::test]
async fn a_top_up_after_the_fetch_ended_is_refused_before_its_send() {
    let asserter = alloy::providers::mock::Asserter::new();
    asserter.push_success(&U256::from(5u64));
    asserter.push_success(&B256::repeat_byte(0xab));
    let escrows = UnconfirmedEscrows::default();
    let ended = tokio_util::sync::CancellationToken::new();
    ended.cancel();
    let err = top_up_unless_ended(
        &mocked_pool(asserter.clone()),
        Address::repeat_byte(0x22),
        B256::repeat_byte(0x33),
        U256::from(1_000u64),
        Some(&escrows),
        None,
        Some(&ended),
        None,
    )
    .await
    .unwrap_err();
    assert!(
        err.downcast_ref::<crate::funding::FetchEnded>().is_some(),
        "{err:#}"
    );
    assert_eq!(escrows.pending(), vec![]);
    assert_eq!(asserter.read_q().len(), 2, "no nonce read, no send");
}

/// Two calls that hold equal entries each release their own: releasing one
/// leaves the other held.
#[test]
fn removing_an_entry_releases_one_of_two_equal_ones() {
    let submitted = TopUpUnconfirmed { tx: None, nonce: 5 };
    let escrows = UnconfirmedEscrows::default();
    escrows.insert(submitted);
    escrows.insert(submitted);
    escrows.remove(submitted);
    assert_eq!(escrows.top_ups(), vec![submitted]);
}

/// Run [`open_pool`] on `contract`, holding its broadcast in `opens`, with
/// its receipt wait bounded by `receipt_timeout`.
async fn open_tracked(
    contract: PaymentPool::PaymentPoolInstance<impl Provider + Clone>,
    opens: &UnconfirmedEscrows,
    receipt_timeout: Option<std::time::Duration>,
) -> anyhow::Result<(super::OpenedPool, super::UnrecordedEscrow)> {
    let deployment = decdn_incentive::Deployment {
        chain_id: CHAIN_ID,
        payment_pool: *contract.address(),
    };
    open_pool(
        &contract,
        deployment,
        Address::repeat_byte(0x44),
        Address::repeat_byte(0x22),
        U256::from(1_000u64),
        Some(opens),
        receipt_timeout,
        None,
    )
    .await
}

/// A `PaymentPool` whose RPC calls [`ScriptedRpc`] answers.
fn scripted_pool(script: ScriptedRpc) -> PaymentPool::PaymentPoolInstance<impl Provider + Clone> {
    PaymentPool::new(Address::repeat_byte(0x01), script.provider())
}

/// Run [`open_tracked`] on `script` until it parks, then drop it.
async fn drop_parked_open(script: ScriptedRpc) -> UnconfirmedEscrows {
    let opens = UnconfirmedEscrows::default();
    let waited = tokio::time::timeout(
        std::time::Duration::from_secs(60),
        open_tracked(scripted_pool(script), &opens, None),
    )
    .await;
    assert!(waited.is_err(), "the open must still be pending");
    opens
}

/// An `open_pool` dropped inside its receipt wait returns no error, so its
/// broadcast stays in `opens`: the caller can still name the tx (#2418).
#[tokio::test(start_paused = true)]
async fn an_open_dropped_in_its_receipt_wait_stays_unconfirmed() {
    let opens = drop_parked_open(ScriptedRpc::parked_receipt()).await;
    assert_eq!(
        opens.opens(),
        vec![OpenUnconfirmed {
            tx: Some(SCRIPTED_TX),
            nonce: 5
        }]
    );
}

/// An `open_pool` dropped while its submit is in flight may have been
/// broadcast with no hash returned, so `opens` holds its nonce.
#[tokio::test(start_paused = true)]
async fn an_open_dropped_in_its_submit_stays_unconfirmed_by_nonce() {
    let opens = drop_parked_open(ScriptedRpc::parked_send()).await;
    assert_eq!(opens.opens(), vec![OpenUnconfirmed { tx: None, nonce: 5 }]);
}

/// The cause [`decdn_incentive::tx::await_receipt`] gives when no receipt
/// arrives within its bound.
const LAPSE: &str = "no receipt within";

/// An `open_pool` whose `opens` already holds an unconfirmed open refuses to
/// send another, before any chain read: the earlier tx may still mine, and a
/// second open would escrow a second deposit.
#[tokio::test]
async fn a_second_open_is_refused_while_one_is_unconfirmed() {
    let earlier = OpenUnconfirmed {
        tx: Some(SCRIPTED_TX),
        nonce: SCRIPTED_NONCE,
    };
    let opens = UnconfirmedEscrows::default();
    opens.insert(earlier);
    // An empty queue: any chain read would fail in transport.
    let err = open_tracked(
        mocked_pool(alloy::providers::mock::Asserter::new()),
        &opens,
        Some(RECEIPT_TIMEOUT),
    )
    .await
    .unwrap_err();
    assert_eq!(
        err.downcast_ref::<OpenUnconfirmed>(),
        Some(&earlier),
        "{err:#}"
    );
    assert!(
        format!("{err:#}").contains("refusing a second openPool"),
        "{err:#}"
    );
    assert_eq!(opens.opens(), vec![earlier]);
}

/// A bounded `open_pool` whose broadcast never mines returns at the bound.
/// The open stays unconfirmed in the error and in `opens`, because the tx may
/// still mine and escrow the deposit (#2433).
#[tokio::test(start_paused = true)]
async fn a_bounded_open_receipt_wait_lapses_unconfirmed() {
    let opens = UnconfirmedEscrows::default();
    let err = tokio::time::timeout(
        RECEIPT_TIMEOUT * 2,
        open_tracked(
            scripted_pool(ScriptedRpc::parked_receipt()),
            &opens,
            Some(RECEIPT_TIMEOUT),
        ),
    )
    .await
    .expect("the receipt wait must lapse within RECEIPT_TIMEOUT")
    .unwrap_err();
    let unconfirmed = OpenUnconfirmed {
        tx: Some(SCRIPTED_TX),
        nonce: SCRIPTED_NONCE,
    };
    assert_eq!(err.downcast_ref::<OpenUnconfirmed>(), Some(&unconfirmed));
    assert_eq!(
        err.downcast_ref::<decdn_incentive::PoolOpenFailureReason>(),
        Some(&decdn_incentive::PoolOpenFailureReason::RpcError),
        "{err:#}"
    );
    assert!(format!("{err:#}").contains(LAPSE), "{err:#}");
    assert_eq!(opens.opens(), vec![unconfirmed]);
}

/// Run [`top_up`] on a pool whose broadcast never mines, bounded by
/// `receipt_timeout`, for at most twice [`RECEIPT_TIMEOUT`].
async fn top_up_parked(
    receipt_timeout: Option<std::time::Duration>,
) -> Result<
    anyhow::Result<(super::ToppedUpPool, super::UnrecordedEscrow)>,
    tokio::time::error::Elapsed,
> {
    tokio::time::timeout(
        RECEIPT_TIMEOUT * 2,
        top_up(
            &scripted_pool(ScriptedRpc::parked_receipt()),
            Address::repeat_byte(0x22),
            B256::repeat_byte(0x33),
            U256::from(1_000u64),
            None,
            receipt_timeout,
            None,
        ),
    )
    .await
}

/// A bounded `top_up` whose broadcast never mines returns at the bound with
/// [`TopUpUnconfirmed`] naming the tx and its nonce (#2433).
#[tokio::test(start_paused = true)]
async fn a_bounded_top_up_receipt_wait_lapses_unconfirmed() {
    let err = top_up_parked(Some(RECEIPT_TIMEOUT))
        .await
        .expect("the receipt wait must lapse within RECEIPT_TIMEOUT")
        .unwrap_err();
    assert_eq!(
        err.downcast_ref::<TopUpUnconfirmed>(),
        Some(&TopUpUnconfirmed {
            tx: Some(SCRIPTED_TX),
            nonce: SCRIPTED_NONCE,
        })
    );
    assert!(format!("{err:#}").contains(LAPSE), "{err:#}");
}

/// An unbounded `top_up` keeps waiting: the node relies on it to hold its
/// top-up slot while the `topUp` may still mine.
#[tokio::test(start_paused = true)]
async fn an_unbounded_top_up_receipt_wait_keeps_waiting() {
    assert!(
        top_up_parked(None).await.is_err(),
        "the top-up must still be pending"
    );
}

/// Run [`top_up`] on `script`, holding it in `escrows`, with an unbounded
/// receipt wait.
async fn top_up_tracked(
    script: ScriptedRpc,
    escrows: &UnconfirmedEscrows,
) -> anyhow::Result<(super::ToppedUpPool, super::UnrecordedEscrow)> {
    top_up(
        &scripted_pool(script),
        Address::repeat_byte(0x22),
        B256::repeat_byte(0x33),
        U256::from(1_000u64),
        Some(escrows),
        None,
        None,
    )
    .await
}

/// Run [`top_up_tracked`] on `script` until it parks, then drop it.
async fn drop_parked_top_up(script: ScriptedRpc) -> UnconfirmedEscrows {
    let escrows = UnconfirmedEscrows::default();
    let waited = tokio::time::timeout(
        std::time::Duration::from_secs(60),
        top_up_tracked(script, &escrows),
    )
    .await;
    assert!(waited.is_err(), "the top-up must still be pending");
    escrows
}

/// A `top_up` dropped inside its receipt wait returns no error, so its
/// broadcast stays in `escrows`: the caller can still name the tx (#2491).
#[tokio::test(start_paused = true)]
async fn a_top_up_dropped_in_its_receipt_wait_stays_unconfirmed() {
    let escrows = drop_parked_top_up(ScriptedRpc::parked_receipt()).await;
    assert_eq!(
        escrows.pending(),
        vec![EscrowUnconfirmed::TopUp(TopUpUnconfirmed {
            tx: Some(SCRIPTED_TX),
            nonce: SCRIPTED_NONCE,
        })]
    );
}

/// A `top_up` dropped while its submit is in flight may have been broadcast
/// with no hash returned, so `escrows` holds its nonce.
#[tokio::test(start_paused = true)]
async fn a_top_up_dropped_in_its_submit_stays_unconfirmed_by_nonce() {
    let escrows = drop_parked_top_up(ScriptedRpc::parked_send()).await;
    assert_eq!(
        escrows.top_ups(),
        vec![TopUpUnconfirmed {
            tx: None,
            nonce: SCRIPTED_NONCE,
        }]
    );
    assert_eq!(escrows.opens(), vec![]);
}

/// A `topUp` the handle holds does not refuse an `openPool`: only an earlier
/// open does.
#[tokio::test(start_paused = true)]
async fn a_held_top_up_does_not_refuse_an_open() {
    let escrows = drop_parked_top_up(ScriptedRpc::parked_receipt()).await;
    let waited = tokio::time::timeout(
        std::time::Duration::from_secs(60),
        open_tracked(scripted_pool(ScriptedRpc::parked_receipt()), &escrows, None),
    )
    .await;
    assert!(
        waited.is_err(),
        "the open must be sent and wait on its receipt"
    );
    assert_eq!(escrows.opens().len(), 1);
    assert_eq!(escrows.top_ups().len(), 1);
}

/// A mined receipt for [`SCRIPTED_TX`] that reverted.
fn reverted_receipt() -> alloy::rpc::types::TransactionReceipt {
    alloy::rpc::types::TransactionReceipt {
        inner: alloy::consensus::ReceiptEnvelope::Eip1559(alloy::consensus::ReceiptWithBloom {
            receipt: alloy::consensus::Receipt {
                status: alloy::consensus::Eip658Value::Eip658(false),
                cumulative_gas_used: 0,
                logs: Vec::new(),
            },
            logs_bloom: alloy::primitives::Bloom::ZERO,
        }),
        transaction_hash: SCRIPTED_TX,
        transaction_index: Some(0),
        block_hash: Some(B256::repeat_byte(0x01)),
        block_number: Some(1),
        gas_used: 0,
        effective_gas_price: 0,
        blob_gas_used: None,
        blob_gas_price: None,
        from: Address::repeat_byte(0x22),
        to: Some(Address::repeat_byte(0x01)),
        contract_address: None,
    }
}

/// A receipt that is read releases the entry, here a mined revert: the open
/// is resolved, and nothing escrowed.
#[tokio::test(start_paused = true)]
async fn a_read_receipt_leaves_no_unconfirmed_open() {
    let receipt = reverted_receipt();
    let opens = UnconfirmedEscrows::default();
    let err = tokio::time::timeout(
        std::time::Duration::from_secs(60),
        open_tracked(scripted_pool(ScriptedRpc::mined(receipt)), &opens, None),
    )
    .await
    .expect("the receipt is answered")
    .unwrap_err();
    assert_eq!(
        err.downcast_ref::<decdn_incentive::PoolOpenFailureReason>(),
        Some(&decdn_incentive::PoolOpenFailureReason::ContractRevert),
        "{err:#}"
    );
    assert_eq!(opens.opens(), vec![]);
}

/// A `topUp` receipt that is read releases its entry, here a mined revert:
/// nothing escrowed.
#[tokio::test(start_paused = true)]
async fn a_read_receipt_leaves_no_unconfirmed_top_up() {
    let escrows = UnconfirmedEscrows::default();
    let err = tokio::time::timeout(
        std::time::Duration::from_secs(60),
        top_up_tracked(ScriptedRpc::mined(reverted_receipt()), &escrows),
    )
    .await
    .expect("the receipt is answered")
    .unwrap_err();
    assert!(format!("{err:#}").contains("topUp reverted"), "{err:#}");
    assert_eq!(escrows.pending(), vec![]);
}

/// #2515: a mined `topUp` stays pending on the handle until its caller
/// resolves the credit, so a command that ends during the credit still names
/// it. A committed credit releases it.
#[tokio::test(start_paused = true)]
async fn a_mined_top_up_stays_pending_until_its_record_resolves() {
    let pool = Address::repeat_byte(0x01);
    let receipt = top_up_receipt(
        vec![topped_up_log(pool, B256::repeat_byte(0x33), 1_000)],
        true,
    );
    let escrows = UnconfirmedEscrows::default();
    let (topped_up, unrecorded) = tokio::time::timeout(
        std::time::Duration::from_secs(60),
        top_up_tracked(ScriptedRpc::mined(receipt), &escrows),
    )
    .await
    .expect("the receipt is answered")
    .unwrap();
    assert_eq!(topped_up.tx, SCRIPTED_TX);
    let held = TopUpUnconfirmed {
        tx: Some(SCRIPTED_TX),
        nonce: SCRIPTED_NONCE,
    };
    assert_eq!(escrows.top_ups(), vec![held], "the credit is not resolved");
    unrecorded.recorded();
    assert_eq!(escrows.pending(), vec![]);
    assert_eq!(escrows.untracked(), vec![]);
}

/// #2515: a credit that fails holds the escrow untracked and releases its
/// pending entry: the handle names it once.
#[tokio::test(start_paused = true)]
async fn a_failed_record_holds_the_escrow_untracked() {
    let pool = Address::repeat_byte(0x01);
    let receipt = top_up_receipt(
        vec![topped_up_log(pool, B256::repeat_byte(0x33), 1_000)],
        true,
    );
    let escrows = UnconfirmedEscrows::default();
    let (topped_up, unrecorded) = tokio::time::timeout(
        std::time::Duration::from_secs(60),
        top_up_tracked(ScriptedRpc::mined(receipt), &escrows),
    )
    .await
    .expect("the receipt is answered")
    .unwrap();
    let err = unrecorded.untracked(escrowed_but_untracked(
        "pool 0x33 topped up by 1000 µUSDC",
        topped_up.tx,
        "disk full",
    ));
    assert!(err.downcast_ref::<EscrowUntracked>().is_some(), "{err:#}");
    assert_eq!(escrows.pending(), vec![]);
    let held: Vec<_> = escrows
        .untracked()
        .into_iter()
        .map(|held| held.tx)
        .collect();
    assert_eq!(held, [SCRIPTED_TX]);
}

/// An error that names no escrow the handle can hold leaves the transaction
/// pending: releasing it would leave the tx named nowhere.
#[tokio::test(start_paused = true)]
async fn an_unheld_record_error_keeps_the_escrow_pending() {
    let pool = Address::repeat_byte(0x01);
    let receipt = top_up_receipt(
        vec![topped_up_log(pool, B256::repeat_byte(0x33), 1_000)],
        true,
    );
    let escrows = UnconfirmedEscrows::default();
    let (_, unrecorded) = tokio::time::timeout(
        std::time::Duration::from_secs(60),
        top_up_tracked(ScriptedRpc::mined(receipt), &escrows),
    )
    .await
    .expect("the receipt is answered")
    .unwrap();
    let _ = unrecorded.untracked(anyhow::anyhow!("disk full"));
    let held = TopUpUnconfirmed {
        tx: Some(SCRIPTED_TX),
        nonce: SCRIPTED_NONCE,
    };
    assert_eq!(escrows.top_ups(), vec![held]);
    assert_eq!(escrows.untracked(), vec![]);
}

/// #2515: a mined `openPool` whose receipt holds no `PoolOpened` event
/// escrowed a deposit no record can name. `open_pool` holds it untracked on
/// the handle before it releases the pending entry, so the handle names it
/// at every moment.
#[tokio::test(start_paused = true)]
async fn a_mined_open_with_no_pool_opened_event_is_held_untracked() {
    let escrows = UnconfirmedEscrows::default();
    let err = tokio::time::timeout(
        std::time::Duration::from_secs(60),
        open_tracked(
            scripted_pool(ScriptedRpc::mined(top_up_receipt(Vec::new(), true))),
            &escrows,
            None,
        ),
    )
    .await
    .expect("the receipt is answered")
    .unwrap_err();
    assert!(err.downcast_ref::<EscrowUntracked>().is_some(), "{err:#}");
    assert_eq!(escrows.pending(), vec![]);
    let held: Vec<_> = escrows
        .untracked()
        .into_iter()
        .map(|held| held.tx)
        .collect();
    assert_eq!(held, [SCRIPTED_TX]);
}

/// An `openPool` whose receipt cannot be read may still escrow its deposit, so
/// it stays unconfirmed in `opens` as well as in the error, which names its tx
/// hash and nonce and is classified as an RPC fault (#2413, #2415): a caller
/// that drops the error can still name the tx.
#[tokio::test]
async fn an_unreadable_receipt_keeps_the_open_unconfirmed() {
    let hash = B256::repeat_byte(0xab);
    let asserter = alloy::providers::mock::Asserter::new();
    asserter.push_success(&U256::from(5u64));
    asserter.push_success(&hash);
    let opens = UnconfirmedEscrows::default();
    let err = open_tracked(mocked_pool(asserter), &opens, None)
        .await
        .unwrap_err();
    let unconfirmed = OpenUnconfirmed {
        tx: Some(hash),
        nonce: 5,
    };
    assert_eq!(err.downcast_ref::<OpenUnconfirmed>(), Some(&unconfirmed));
    assert!(
        format!("{err:#}").contains(&format!("{hash:#x}")),
        "{err:#}"
    );
    assert_eq!(
        err.downcast_ref::<decdn_incentive::PoolOpenFailureReason>(),
        Some(&decdn_incentive::PoolOpenFailureReason::RpcError)
    );
    assert_eq!(opens.opens(), vec![unconfirmed]);
}

/// An `openPool` submit that fails in transport may have been broadcast, so
/// `opens` keeps its nonce, as the error does: [`OpenUnconfirmed`] with no
/// hash, classified as an RPC fault.
#[tokio::test]
async fn a_transport_failed_submit_stays_unconfirmed_by_nonce() {
    let asserter = alloy::providers::mock::Asserter::new();
    asserter.push_success(&U256::from(5u64));
    let opens = UnconfirmedEscrows::default();
    let err = open_tracked(mocked_pool(asserter), &opens, None)
        .await
        .unwrap_err();
    let unconfirmed = OpenUnconfirmed { tx: None, nonce: 5 };
    assert_eq!(err.downcast_ref::<OpenUnconfirmed>(), Some(&unconfirmed));
    assert!(format!("{err:#}").contains("may have broadcast"), "{err:#}");
    assert_eq!(
        err.downcast_ref::<decdn_incentive::PoolOpenFailureReason>(),
        Some(&decdn_incentive::PoolOpenFailureReason::RpcError)
    );
    assert_eq!(opens.opens(), vec![unconfirmed]);
}

/// An `openPool` whose chain reads fail before the send signed nothing, so it
/// is not unconfirmed: no [`OpenUnconfirmed`] in the error and `opens` holds
/// nothing, while the failure still classifies as an RPC fault (#2431).
#[tokio::test]
async fn an_open_pool_whose_reads_fail_before_the_send_is_not_unconfirmed() {
    let asserter = alloy::providers::mock::Asserter::new();
    asserter.push_success(&U256::from(5u64));
    let opens = UnconfirmedEscrows::default();
    let err = open_tracked(filled_pool(asserter), &opens, None)
        .await
        .unwrap_err();
    assert!(err.downcast_ref::<OpenUnconfirmed>().is_none(), "{err:#}");
    let msg = format!("{err:#}");
    assert!(msg.contains("submit openPool"), "{msg}");
    assert!(msg.contains("eth_estimateGas"), "{msg}");
    assert!(!msg.contains("eth_sendTransaction"), "{msg}");
    assert_eq!(
        err.downcast_ref::<decdn_incentive::PoolOpenFailureReason>(),
        Some(&decdn_incentive::PoolOpenFailureReason::RpcError)
    );
    assert!(opens.opens().is_empty());
}

/// A re-sent `openPool` returns its hash without waiting for a receipt, and
/// a failed one, even one answered `nonce too low`, carries no
/// [`OpenUnconfirmed`]: the caller already holds the nonce it re-sent at.
#[tokio::test]
async fn send_open_pool_returns_the_hash_without_a_receipt_wait() {
    let hash = B256::repeat_byte(0xcd);
    let asserter = alloy::providers::mock::Asserter::new();
    asserter.push_success(&hash);
    asserter.push_failure_msg("nonce too low");
    let contract = mocked_pool(asserter.clone());
    let owner = Address::repeat_byte(0x22);
    let deposit = U256::from(1_000u64);
    assert_eq!(
        send_open_pool(&contract, owner, deposit, 5).await.unwrap(),
        hash
    );
    let err = send_open_pool(&contract, owner, deposit, 5)
        .await
        .unwrap_err();
    assert!(err.downcast_ref::<OpenUnconfirmed>().is_none(), "{err:#}");
    assert!(format!("{err:#}").contains("nonce 5"), "{err:#}");
    assert!(
        asserter.read_q().is_empty(),
        "one send each, no receipt read"
    );
}

/// A re-sent `topUp` returns its hash without waiting for a receipt, and a
/// failed one, even one answered `nonce too low`, carries no
/// [`TopUpUnconfirmed`]: the caller already holds the nonce it re-sent at.
#[tokio::test]
async fn send_top_up_at_returns_the_hash_without_a_receipt_wait() {
    let hash = B256::repeat_byte(0xcd);
    let asserter = alloy::providers::mock::Asserter::new();
    asserter.push_success(&hash);
    asserter.push_failure_msg("nonce too low");
    let contract = mocked_pool(asserter.clone());
    let owner = Address::repeat_byte(0x22);
    let pool_id = B256::repeat_byte(0xaa);
    let amount = U256::from(1_000u64);
    assert_eq!(
        send_top_up_at(&contract, owner, pool_id, amount, 5)
            .await
            .unwrap(),
        hash
    );
    let err = send_top_up_at(&contract, owner, pool_id, amount, 5)
        .await
        .unwrap_err();
    assert!(err.downcast_ref::<TopUpUnconfirmed>().is_none(), "{err:#}");
    assert!(format!("{err:#}").contains("nonce 5"), "{err:#}");
    assert!(
        asserter.read_q().is_empty(),
        "one send each, no receipt read"
    );
}

/// A mined `topUp` receipt with `logs`, emitted as given, and `status`.
fn top_up_receipt(
    logs: Vec<alloy::rpc::types::Log>,
    status: bool,
) -> alloy::rpc::types::TransactionReceipt {
    alloy::rpc::types::TransactionReceipt {
        inner: alloy::consensus::ReceiptEnvelope::Eip1559(alloy::consensus::ReceiptWithBloom {
            receipt: alloy::consensus::Receipt {
                status: alloy::consensus::Eip658Value::Eip658(status),
                cumulative_gas_used: 0,
                logs,
            },
            logs_bloom: alloy::primitives::Bloom::ZERO,
        }),
        transaction_hash: SCRIPTED_TX,
        transaction_index: Some(0),
        block_hash: Some(B256::repeat_byte(0x01)),
        block_number: Some(1),
        gas_used: 0,
        effective_gas_price: 0,
        blob_gas_used: None,
        blob_gas_price: None,
        from: Address::repeat_byte(0x22),
        to: Some(Address::repeat_byte(0x01)),
        contract_address: None,
    }
}

/// A `PoolToppedUp` log for `pool_id` crediting `credited`, emitted by `address`.
fn topped_up_log(address: Address, pool_id: B256, credited: u64) -> alloy::rpc::types::Log {
    use alloy::sol_types::SolEvent;

    alloy::rpc::types::Log {
        inner: alloy::primitives::Log {
            address,
            data: PaymentPool::PoolToppedUp {
                poolId: pool_id,
                additionalDeposit: U256::from(credited),
                newDeposit: U256::from(credited),
            }
            .encode_log_data(),
        },
        ..Default::default()
    }
}

/// A `topUp` receipt credits the amount the pool's own `PoolToppedUp` names,
/// ignores a `PoolToppedUp` some other contract emitted, falls back to the
/// requested amount without one, and fails on a revert.
#[test]
fn topped_up_from_receipt_reads_the_pools_own_event() {
    let pool = Address::repeat_byte(0x01);
    let pool_id = B256::repeat_byte(0xaa);
    let requested = U256::from(1_000u64);
    let credit = |logs, status| {
        topped_up_from_receipt(&top_up_receipt(logs, status), pool, pool_id, requested)
    };

    let forged = topped_up_log(Address::repeat_byte(0x99), pool_id, 5_000);
    let own = topped_up_log(pool, pool_id, 900);
    let landed = credit(vec![forged.clone(), own], true).unwrap();
    assert_eq!(landed.credited, U256::from(900u64));
    assert_eq!(landed.tx, SCRIPTED_TX);

    let fallback = credit(vec![forged], true).unwrap();
    assert_eq!(fallback.credited, requested, "no event of the pool's own");

    let err = credit(Vec::new(), false).unwrap_err();
    assert!(format!("{err:#}").contains("reverted"), "{err:#}");
}

/// An `openPool` submit the RPC node rejects broadcast nothing, so it carries
/// no [`OpenUnconfirmed`] and the next open may go ahead.
#[tokio::test]
async fn a_rejected_open_pool_submit_is_not_unconfirmed() {
    let asserter = alloy::providers::mock::Asserter::new();
    asserter.push_success(&U256::from(5u64));
    asserter.push_failure_msg("insufficient funds for gas");
    let opens = UnconfirmedEscrows::default();
    let err = open_tracked(mocked_pool(asserter), &opens, None)
        .await
        .unwrap_err();
    assert!(err.downcast_ref::<OpenUnconfirmed>().is_none(), "{err:#}");
    assert_eq!(opens.opens(), vec![]);
}

/// #2562: an `openPool` submit answered `nonce too low` may be the open's own
/// copy, sequenced through another backend after a gateway retry. So it
/// carries [`OpenUnconfirmed`] with its nonce, and `opens` keeps the entry: a
/// second open would escrow a second deposit.
#[tokio::test]
async fn an_open_pool_submit_answered_nonce_too_low_stays_unconfirmed() {
    let asserter = alloy::providers::mock::Asserter::new();
    asserter.push_success(&U256::from(5u64));
    asserter.push_failure_msg("nonce too low");
    let opens = UnconfirmedEscrows::default();
    let err = open_tracked(mocked_pool(asserter.clone()), &opens, None)
        .await
        .unwrap_err();
    let unconfirmed = OpenUnconfirmed { tx: None, nonce: 5 };
    assert_eq!(err.downcast_ref::<OpenUnconfirmed>(), Some(&unconfirmed));
    assert_eq!(
        err.downcast_ref::<decdn_incentive::PoolOpenFailureReason>(),
        Some(&decdn_incentive::PoolOpenFailureReason::RpcError)
    );
    assert_eq!(opens.opens(), vec![unconfirmed]);
    assert!(asserter.read_q().is_empty(), "one nonce read, one send");
}

/// #2562: a `topUp` submit answered `nonce too low` may be the `topUp`'s own
/// copy, sequenced through another backend after a gateway retry. So it is
/// not re-sent on a fresh nonce: it carries [`TopUpUnconfirmed`] with its
/// nonce, and `escrows` keeps the entry.
#[tokio::test]
async fn a_top_up_submit_answered_nonce_too_low_is_unconfirmed_not_re_sent() {
    let asserter = alloy::providers::mock::Asserter::new();
    asserter.push_success(&U256::from(5u64));
    asserter.push_failure_msg("nonce too low");
    // A re-send would read this nonce and broadcast at it.
    asserter.push_success(&U256::from(6u64));
    asserter.push_success(&B256::repeat_byte(0xab));
    let escrows = UnconfirmedEscrows::default();
    let err = top_up_mocked(asserter.clone(), &escrows).await.unwrap_err();
    let unconfirmed = TopUpUnconfirmed { tx: None, nonce: 5 };
    assert_eq!(err.downcast_ref::<TopUpUnconfirmed>(), Some(&unconfirmed));
    assert!(format!("{err:#}").contains("nonce too low"), "{err:#}");
    assert_eq!(escrows.top_ups(), vec![unconfirmed]);
    assert_eq!(asserter.read_q().len(), 2, "no re-send was tried");
}

/// A `topUp` submit the RPC node rejects broadcast nothing, so it carries
/// no [`TopUpUnconfirmed`], `escrows` keeps no entry, and a caller may retry it.
#[tokio::test]
async fn a_rejected_top_up_submit_is_not_unconfirmed() {
    let asserter = alloy::providers::mock::Asserter::new();
    asserter.push_success(&U256::from(5u64));
    asserter.push_failure_msg("insufficient funds for gas");
    let escrows = UnconfirmedEscrows::default();
    let err = top_up(
        &mocked_pool(asserter),
        Address::repeat_byte(0x22),
        B256::repeat_byte(0x33),
        U256::from(1_000u64),
        Some(&escrows),
        None,
        None,
    )
    .await
    .unwrap_err();
    assert!(err.downcast_ref::<TopUpUnconfirmed>().is_none(), "{err:#}");
    assert_eq!(escrows.pending(), vec![]);
}

/// An `openPool` submit the RPC node answers with `already known` may mine:
/// an earlier copy of it reached a mempool (#2432). It carries
/// [`OpenUnconfirmed`] with no hash, and `opens` keeps the entry, so the next
/// open is refused.
#[tokio::test]
async fn an_already_known_open_pool_submit_stays_unconfirmed() {
    let asserter = alloy::providers::mock::Asserter::new();
    asserter.push_success(&U256::from(5u64));
    asserter.push_failure_msg("already known");
    let opens = UnconfirmedEscrows::default();
    let err = open_tracked(mocked_pool(asserter), &opens, None)
        .await
        .unwrap_err();
    let unconfirmed = OpenUnconfirmed { tx: None, nonce: 5 };
    assert_eq!(err.downcast_ref::<OpenUnconfirmed>(), Some(&unconfirmed));
    assert_eq!(opens.opens(), vec![unconfirmed]);
}

/// #2565: an `openPool` submit answered `replacement transaction underpriced`
/// lost its nonce on the answering backend only; a gateway retry can leave an
/// earlier copy able to win it. It carries [`OpenUnconfirmed`] with no hash,
/// and `opens` keeps the entry, so the next open is refused.
#[tokio::test]
async fn an_open_pool_submit_answered_underpriced_stays_unconfirmed() {
    let asserter = alloy::providers::mock::Asserter::new();
    asserter.push_success(&U256::from(5u64));
    asserter.push_failure_msg("replacement transaction underpriced");
    let opens = UnconfirmedEscrows::default();
    let err = open_tracked(mocked_pool(asserter.clone()), &opens, None)
        .await
        .unwrap_err();
    let unconfirmed = OpenUnconfirmed { tx: None, nonce: 5 };
    assert_eq!(err.downcast_ref::<OpenUnconfirmed>(), Some(&unconfirmed));
    assert_eq!(
        err.downcast_ref::<decdn_incentive::PoolOpenFailureReason>(),
        Some(&decdn_incentive::PoolOpenFailureReason::RpcError)
    );
    assert_eq!(opens.opens(), vec![unconfirmed]);
    assert!(asserter.read_q().is_empty(), "one nonce read, one send");
}

/// A `topUp` submit the RPC node answers with `already known` may mine
/// (#2432). `top_up` reads no fresh nonce and sends nothing more: the error
/// carries [`TopUpUnconfirmed`] at the nonce it was sent with, and `escrows`
/// keeps that entry.
#[tokio::test]
async fn an_already_known_top_up_submit_stays_unconfirmed_and_is_not_re_sent() {
    let asserter = alloy::providers::mock::Asserter::new();
    asserter.push_success(&U256::from(5u64));
    asserter.push_failure_msg("already known");
    let escrows = UnconfirmedEscrows::default();
    let err = top_up_mocked(asserter.clone(), &escrows).await.unwrap_err();
    let unconfirmed = TopUpUnconfirmed { tx: None, nonce: 5 };
    assert_eq!(err.downcast_ref::<TopUpUnconfirmed>(), Some(&unconfirmed));
    assert_eq!(escrows.top_ups(), vec![unconfirmed]);
    assert!(
        asserter.read_q().is_empty(),
        "every scripted answer was read"
    );
}

// ---- self-owned capability (#966 / ADR 003 §Capability delegation) ---

/// A data dir's payer: a random owner key, and the lane key derived from it
/// and `store`'s salt.
fn store_payer(store: &MemoryBuyerPoolStore) -> anyhow::Result<OwnedPayer> {
    OwnedPayer::for_store(Arc::new(PrivateKeySigner::random()), store)
}

/// The self capability recovers to the OWNER, which the contract checks
/// against `pool.owner`, and authorizes the LANE key, which signs the
/// vouchers (#2468).
#[test]
fn issue_self_capability_recovers_to_owner() -> anyhow::Result<()> {
    let payer = store_payer(&MemoryBuyerPoolStore::new())?;
    let pool_id = B256::repeat_byte(0x11);
    let cap: SignedCapability =
        issue_self_capability(&payer, pool_id, 1_000_000u64, u64::MAX, &domain())?;
    assert_eq!(cap.recover_owner(&domain())?, payer.owner().address());
    assert_eq!(
        cap.capability.signer,
        payer.lane().address(),
        "the capability authorizes the lane key"
    );
    assert_ne!(payer.lane().address(), payer.owner().address());
    assert_eq!(cap.capability.pool_id, pool_id);
    Ok(())
}

/// A sole payer's one key owns the pool and signs its lanes: the node's
/// upstream buyer.
#[test]
fn sole_payer_signs_with_the_owner_key() -> anyhow::Result<()> {
    let payer = OwnedPayer::sole(Arc::new(PrivateKeySigner::random()));
    assert_eq!(payer.lane().address(), payer.owner().address());
    let cap = issue_self_capability(&payer, B256::ZERO, 1, u64::MAX, &domain())?;
    assert_eq!(cap.capability.signer, payer.owner().address());
    Ok(())
}

/// One store derives one lane key for an owner, on every call: a data dir
/// resumes its lanes across runs. Another store derives another key, so two
/// data dirs on one wallet sign on disjoint lanes (#2468).
#[test]
fn for_store_is_stable_per_store_and_differs_across_stores() -> anyhow::Result<()> {
    let owner = Arc::new(PrivateKeySigner::random());
    let a = MemoryBuyerPoolStore::new();
    let b = MemoryBuyerPoolStore::new();
    let lane = |store: &MemoryBuyerPoolStore| -> anyhow::Result<Address> {
        Ok(OwnedPayer::for_store(Arc::clone(&owner), store)?
            .lane()
            .address())
    };
    assert_eq!(lane(&a)?, lane(&a)?);
    assert_ne!(lane(&a)?, lane(&b)?);
    Ok(())
}

/// A self-owned lane signs its vouchers with the lane key and carries a
/// capability for that key.
#[test]
fn self_owned_lane_ctx_signs_with_the_lane_key() -> anyhow::Result<()> {
    let payer = store_payer(&MemoryBuyerPoolStore::new())?;
    let state = BuyerPoolState::new(
        B256::repeat_byte(0x11),
        decdn_incentive::Deployment {
            chain_id: CHAIN_ID,
            payment_pool: Address::repeat_byte(0x01),
        },
        payer.owner().address(),
        Address::repeat_byte(0x44),
        U256::from(1_000u64),
    );
    let provider = Address::repeat_byte(0xaa);
    let ctx = self_owned_lane_ctx(&state, &payer, &domain(), provider, U256::ZERO, U256::ZERO)?;
    assert_eq!(ctx.client_signer.address(), payer.lane().address());
    let cap = ctx
        .capability
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("the lane context carries no capability"))?;
    assert_eq!(cap.capability.signer, payer.lane().address());
    Ok(())
}

// ---- allowance decision -------------

/// The `approve` note that a send whose broadcast is unknown may be pending.
const APPROVE_MAYBE_BROADCAST: &str = "may already be pending";

/// Run [`ensure_allowance`] on a filler-free, send-leg-marked mocked provider
/// whose RPC calls `asserter` answers in order, and return its error.
async fn approve_on(asserter: alloy::providers::mock::Asserter) -> anyhow::Error {
    ensure_allowance(
        &alloy::providers::ProviderBuilder::default()
            .layer(SendLegLayer)
            .connect_mocked_client(asserter),
        Address::repeat_byte(0x44),
        Address::repeat_byte(0x22),
        Address::repeat_byte(0x01),
        None,
    )
    .await
    .unwrap_err()
}

/// An `approve` whose chain reads fail before the send signed nothing, so
/// the error does not say it may be pending (#2431).
#[tokio::test]
async fn an_approve_whose_reads_fail_before_the_send_is_not_pending() {
    let asserter = alloy::providers::mock::Asserter::new();
    // An ABI-encoded zero allowance, so an `approve` is attempted at the
    // pending nonce; its gas estimate then finds no reply, before anything
    // is sent.
    asserter.push_success(&B256::ZERO);
    asserter.push_success(&U256::from(5u64));
    let err = ensure_allowance(
        &alloy::providers::ProviderBuilder::default()
            .layer(SendLegLayer)
            .with_gas_estimation()
            .connect_mocked_client(asserter),
        Address::repeat_byte(0x44),
        Address::repeat_byte(0x22),
        Address::repeat_byte(0x01),
        None,
    )
    .await
    .unwrap_err();
    let msg = format!("{err:#}");
    assert!(msg.contains("submit USDC approve"), "{msg}");
    assert!(!msg.contains(APPROVE_MAYBE_BROADCAST), "{msg}");
    assert!(msg.contains("eth_estimateGas"), "{msg}");
    assert!(!msg.contains("eth_sendTransaction"), "{msg}");
}

/// An `approve` submit that fails in transport may have been broadcast with no
/// hash returned, so the error says it may be pending (#2416).
#[tokio::test]
async fn a_transport_failed_approve_submit_warns_it_may_have_broadcast() {
    let asserter = alloy::providers::mock::Asserter::new();
    // An ABI-encoded zero allowance, so `approve` is sent at the pending
    // nonce; the send itself finds no reply.
    asserter.push_success(&B256::ZERO);
    asserter.push_success(&U256::from(5u64));
    let msg = format!("{:#}", approve_on(asserter).await);
    assert!(msg.contains("submit USDC approve"), "{msg}");
    assert!(msg.contains(APPROVE_MAYBE_BROADCAST), "{msg}");
    assert!(msg.contains("eth_sendTransaction"), "{msg}");
}

/// An `approve` whose receipt never arrives ends at [`RECEIPT_TIMEOUT`], naming
/// its tx, so a stuck approve cannot wedge the node's bootstrap or a CLI run
/// (#1109, #2433).
#[tokio::test(start_paused = true)]
async fn an_approve_that_never_mines_lapses_naming_the_tx() {
    // An ABI-encoded zero allowance, so `approve` is sent.
    let rpc = ScriptedRpc::parked_receipt().answering_calls([Bytes::from(B256::ZERO.to_vec())]);
    let err = tokio::time::timeout(
        RECEIPT_TIMEOUT * 2,
        ensure_allowance(
            &rpc.provider(),
            Address::repeat_byte(0x44),
            Address::repeat_byte(0x22),
            Address::repeat_byte(0x01),
            None,
        ),
    )
    .await
    .expect("the receipt wait must lapse within RECEIPT_TIMEOUT")
    .unwrap_err();
    let msg = format!("{err:#}");
    assert!(msg.contains(&format!("{SCRIPTED_TX:#x}")), "{msg}");
    assert!(msg.contains("may still mine later"), "{msg}");
    assert!(msg.contains(LAPSE), "{msg}");
}

/// An `approve` submit the RPC node rejects broadcast nothing, so it carries no
/// broadcast warning.
#[tokio::test]
async fn a_rejected_approve_submit_does_not_warn() {
    let asserter = alloy::providers::mock::Asserter::new();
    asserter.push_success(&B256::ZERO);
    asserter.push_success(&U256::from(5u64));
    asserter.push_failure_msg("insufficient funds for gas");
    let msg = format!("{:#}", approve_on(asserter).await);
    assert!(msg.contains("submit USDC approve"), "{msg}");
    assert!(!msg.contains(APPROVE_MAYBE_BROADCAST), "{msg}");
}

/// An `approve` submit the RPC node answers with `already known` may mine
/// (#2432), so the error says it may be pending.
#[tokio::test]
async fn an_already_known_approve_submit_says_it_may_be_pending() {
    let asserter = alloy::providers::mock::Asserter::new();
    asserter.push_success(&B256::ZERO);
    asserter.push_success(&U256::from(5u64));
    asserter.push_failure_msg("already known");
    let msg = format!("{:#}", approve_on(asserter).await);
    assert!(msg.contains("submit USDC approve"), "{msg}");
    assert!(msg.contains(APPROVE_MAYBE_BROADCAST), "{msg}");
}

/// An `approve` whose pending-nonce read fails sends nothing, so the error
/// does not say it may be pending.
#[tokio::test]
async fn an_approve_whose_nonce_read_fails_sends_nothing() {
    let asserter = alloy::providers::mock::Asserter::new();
    // An ABI-encoded zero allowance, so an `approve` is due; the pending-nonce
    // read then finds no reply.
    asserter.push_success(&B256::ZERO);
    let msg = format!("{:#}", approve_on(asserter).await);
    assert!(
        msg.contains("read the pending nonce for the USDC approve"),
        "{msg}"
    );
    assert!(!msg.contains(APPROVE_MAYBE_BROADCAST), "{msg}");
    assert!(!msg.contains("eth_sendTransaction"), "{msg}");
}

/// The USDC token the nonce-floor tests approve on.
const FLOOR_TOKEN: Address = Address::repeat_byte(0x44);

/// A transport for an approve-then-send sequence on a stale RPC: every
/// pending-nonce read answers [`SCRIPTED_NONCE`], the allowance read answers
/// `allowance`, the `approve` mines, and the send after it mines a revert.
fn stale_rpc_after(allowance: U256) -> ScriptedRpc {
    ScriptedRpc::mined_in_order([mined_receipt(FLOOR_TOKEN, Vec::new()), reverted_receipt()])
        .answering_calls([Bytes::from(allowance.to_be_bytes::<32>().to_vec())])
}

/// Run [`ensure_allowance`] on `rpc` for the owner and pool the floor tests
/// use, and return the floor it sets.
async fn approve_on_scripted(rpc: &ScriptedRpc) -> Option<NonceFloor> {
    ensure_allowance(
        &rpc.clone().provider(),
        FLOOR_TOKEN,
        Address::repeat_byte(0x22),
        Address::repeat_byte(0x01),
        None,
    )
    .await
    .unwrap()
}

/// #2863: a mined `approve` at nonce n floors the `openPool` after it at
/// n + 1, though a lagging RPC backend still answers the pending count n.
#[tokio::test(start_paused = true)]
async fn a_mined_approve_floors_the_next_open_pool_nonce() {
    let rpc = stale_rpc_after(U256::ZERO);
    let floor = approve_on_scripted(&rpc).await;
    assert_eq!(floor.map(NonceFloor::get), Some(SCRIPTED_NONCE + 1));
    let contract = scripted_pool(rpc.clone());
    let deployment = decdn_incentive::Deployment {
        chain_id: CHAIN_ID,
        payment_pool: *contract.address(),
    };
    let opens = UnconfirmedEscrows::default();
    let err = open_pool(
        &contract,
        deployment,
        FLOOR_TOKEN,
        Address::repeat_byte(0x22),
        U256::from(1_000u64),
        Some(&opens),
        None,
        floor,
    )
    .await
    .unwrap_err();
    assert_eq!(
        err.downcast_ref::<decdn_incentive::PoolOpenFailureReason>(),
        Some(&decdn_incentive::PoolOpenFailureReason::ContractRevert),
        "{err:#}"
    );
    assert_eq!(rpc.sent_nonces(), vec![SCRIPTED_NONCE, SCRIPTED_NONCE + 1]);
}

/// #2863: a mined `approve` at nonce n floors the `topUp` after it at n + 1,
/// though a lagging RPC backend still answers the pending count n.
#[tokio::test(start_paused = true)]
async fn a_mined_approve_floors_the_next_top_up_nonce() {
    let rpc = stale_rpc_after(U256::ZERO);
    let floor = approve_on_scripted(&rpc).await;
    let escrows = UnconfirmedEscrows::default();
    let err = top_up_unless_ended(
        &scripted_pool(rpc.clone()),
        Address::repeat_byte(0x22),
        B256::repeat_byte(0x33),
        U256::from(1_000u64),
        Some(&escrows),
        None,
        None,
        floor,
    )
    .await
    .unwrap_err();
    assert!(format!("{err:#}").contains("topUp reverted"), "{err:#}");
    assert_eq!(rpc.sent_nonces(), vec![SCRIPTED_NONCE, SCRIPTED_NONCE + 1]);
}

/// An allowance already sufficient sends no `approve` and sets no floor, so
/// the `openPool` pins the pending count.
#[tokio::test(start_paused = true)]
async fn a_sufficient_allowance_sets_no_nonce_floor() {
    let rpc = stale_rpc_after(U256::MAX);
    let floor = approve_on_scripted(&rpc).await;
    assert_eq!(floor, None);
    let contract = scripted_pool(rpc.clone());
    let deployment = decdn_incentive::Deployment {
        chain_id: CHAIN_ID,
        payment_pool: *contract.address(),
    };
    let opens = UnconfirmedEscrows::default();
    // The first receipt the transport mines holds no `PoolOpened`, so the
    // open is held untracked; the nonce it pinned is what this test reads.
    let err = open_pool(
        &contract,
        deployment,
        FLOOR_TOKEN,
        Address::repeat_byte(0x22),
        U256::from(1_000u64),
        Some(&opens),
        None,
        floor,
    )
    .await
    .unwrap_err();
    assert!(err.downcast_ref::<EscrowUntracked>().is_some(), "{err:#}");
    assert_eq!(rpc.sent_nonces(), vec![SCRIPTED_NONCE]);
}

/// A pending count above the floor wins: the floor only raises a nonce.
#[test]
fn a_pending_count_above_the_floor_wins() {
    let floor = NonceFloor::after_mined(5);
    assert_eq!(floored_nonce(9, floor), 9);
    assert_eq!(floored_nonce(5, floor), 6);
    assert_eq!(floored_nonce(5, None), 5);
    assert_eq!(NonceFloor::after_mined(u64::MAX), None);
}

#[test]
fn unlimited_zero_allowance_approves_max() {
    assert_eq!(approve_decision(U256::ZERO, None), Some(U256::MAX));
}

#[test]
fn unlimited_sufficient_skips() {
    assert_eq!(approve_decision(approval_floor(), None), None);
    assert_eq!(approve_decision(U256::MAX, None), None);
}

#[test]
fn unlimited_below_floor_reapproves_max() {
    let below = approval_floor() - U256::from(1);
    assert_eq!(approve_decision(below, None), Some(U256::MAX));
}

#[test]
fn exact_zero_allowance_approves_deposit() {
    let deposit = U256::from(10_000_000u64);
    assert_eq!(approve_decision(U256::ZERO, Some(deposit)), Some(deposit));
}

#[test]
fn exact_equal_allowance_skips() {
    let deposit = U256::from(10_000_000u64);
    assert_eq!(approve_decision(deposit, Some(deposit)), None);
}

#[test]
fn exact_below_deposit_reapproves() {
    let deposit = U256::from(10_000_000u64);
    let current = deposit - U256::from(1);
    assert_eq!(approve_decision(current, Some(deposit)), Some(deposit));
}

#[test]
fn exact_no_downgrade_from_unlimited() {
    let deposit = U256::from(10_000_000u64);
    assert_eq!(approve_decision(U256::MAX, Some(deposit)), None);
}

// ---- auto-refill decision (#1103, #1146) ----------------------------

fn target() -> U256 {
    U256::from(10_000_000u64) // 10 USDC
}
fn low_water() -> U256 {
    target() / U256::from(LOW_WATER_DIVISOR) // 2 USDC (20%)
}

#[test]
fn refill_amount_no_top_up_when_remaining_at_or_above_low_water() {
    assert_eq!(
        refill_amount(target(), U256::ZERO, target(), low_water()),
        U256::ZERO,
        "a full pool must not be topped up"
    );
    let prior = target() - low_water();
    assert_eq!(
        refill_amount(target(), prior, target(), low_water()),
        U256::ZERO,
        "remaining exactly at the low-water mark is still sufficient"
    );
}

#[test]
fn refill_amount_restores_to_target_when_low() {
    let remaining = low_water() - U256::from(1u64);
    let prior = target() - remaining;
    assert_eq!(
        refill_amount(target(), prior, target(), low_water()),
        target() - remaining,
        "refill must restore the remaining deposit back up to the target"
    );
    let prior_drained = target() - U256::from(1u64);
    assert_eq!(
        refill_amount(target(), prior_drained, target(), low_water()),
        target() - U256::from(1u64),
    );
}

#[test]
fn refill_amount_has_hysteresis_after_a_prior_top_up() {
    let deposit = target() * U256::from(2u64);
    let prior = deposit - low_water();
    assert_eq!(
        refill_amount(deposit, prior, target(), low_water()),
        U256::ZERO,
        "a topped-up pool with headroom must not refill on every reuse"
    );
}

#[test]
fn refill_amount_saturates_and_never_underflows() {
    assert_eq!(
        refill_amount(target(), target() * U256::from(3u64), target(), low_water()),
        target(),
        "remaining saturates to zero, so refill is a full target"
    );
    let deposit = target() * U256::from(2u64);
    assert_eq!(
        refill_amount(deposit, U256::ZERO, target(), deposit),
        U256::ZERO,
        "remaining already >= target yields no top-up even below low-water"
    );
}

#[test]
fn refill_targets_working_deposit_not_initial_open_size() {
    let initial = U256::from(500_000u64);
    let working = U256::from(10_000_000u64);
    let deposit = initial;
    let prior = U256::from(460_000u64); // remaining = 40_000
    let low_water = working / U256::from(LOW_WATER_DIVISOR);
    let add = refill_amount(deposit, prior, working, low_water);
    assert_eq!(add, working - (deposit - prior));
}

// ---- funding recovery decision ----------------------------------------

#[test]
fn recovery_amount_is_zero_below_a_fifth_of_the_working_deposit() {
    let one = U256::from(1u64);
    for shortfall in [U256::ZERO, one, low_water() - one] {
        assert_eq!(
            recovery_amount(target() - shortfall, U256::ZERO, target()),
            U256::ZERO,
            "a shortfall of {shortfall} sends nothing"
        );
    }
    assert_eq!(
        recovery_amount(target() * U256::from(2u64), U256::ZERO, target()),
        U256::ZERO,
        "a pool above its working deposit lacks nothing"
    );
}

#[test]
fn recovery_amount_restores_the_working_deposit_from_a_fifth_on() {
    let one = U256::from(1u64);
    for shortfall in [low_water(), low_water() + one, target() - one, target()] {
        assert_eq!(
            recovery_amount(target() - shortfall, U256::ZERO, target()),
            shortfall,
            "a shortfall of {shortfall} is topped up whole"
        );
    }
}

#[test]
fn recovery_amount_always_covers_an_overdrawn_pool() {
    let one = U256::from(1u64);
    assert_eq!(
        recovery_amount(U256::ZERO, one, target()),
        target() + one,
        "an overdrawn pool lacks its whole working deposit and the overdraft"
    );
    assert_eq!(
        recovery_amount(U256::ZERO, U256::MAX, target()),
        U256::MAX,
        "the sum saturates"
    );
}

/// A fifth of a working deposit below 5 base units rounds down to zero, so any
/// shortfall is topped up, and a full pool still sends nothing.
#[test]
fn recovery_amount_tops_up_any_shortfall_of_a_tiny_working_deposit() {
    let one = U256::from(1u64);
    for working in 1..LOW_WATER_DIVISOR {
        let working = U256::from(working);
        assert_eq!(
            recovery_amount(working, U256::ZERO, working),
            U256::ZERO,
            "a full pool at a working deposit of {working}"
        );
        assert_eq!(
            recovery_amount(working - one, U256::ZERO, working),
            one,
            "one unit short at a working deposit of {working}"
        );
    }
    let six = U256::from(LOW_WATER_DIVISOR + 1);
    assert_eq!(
        recovery_amount(six - one, U256::ZERO, six),
        one,
        "a fifth of 6 rounds down to 1"
    );
}

/// The top-up minimum and the deposit sizing rule leave no gap: a working
/// deposit of 1.25 times what a seller needs to serve (its floor and the price
/// of one chunk) covers that need at every remaining deposit a recovery step
/// tops up nothing at.
#[test]
fn a_pool_recovery_leaves_alone_covers_a_seller_within_the_sizing_rule() {
    for need in 1..=200u64 {
        // 1.25 times `need`, rounded up.
        let working = (need * 5).div_ceil(4);
        for remaining in 0..=working {
            let added = recovery_amount(U256::from(remaining), U256::ZERO, U256::from(working));
            assert!(
                U256::from(remaining) + added >= U256::from(need),
                "working {working}, remaining {remaining}, added {added}, need {need}"
            );
        }
    }
}

/// Pins the wire between `top_up`'s error tagging and the node's
/// `top_up_recovering_allowance` downcast: the marker is attached with
/// `.context(AllowanceShortfall)` on top of an already-wrapped
/// `anyhow::Error` (the `submit topUp` context over the concrete submit
/// error), exactly as `top_up` does. `anyhow::Error::downcast_ref` searches
/// the context chain, so a context-attached marker is still recoverable —
/// without this the whole daemon approve-and-retry path is silently dead.
#[test]
fn allowance_shortfall_context_is_downcastable_through_the_wrapping() {
    // Stand-in for the concrete `alloy` submit error `top_up` wraps first.
    #[derive(Debug)]
    struct SubmitError;
    impl std::fmt::Display for SubmitError {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "rpc submit failed")
        }
    }
    impl std::error::Error for SubmitError {}

    let submit_err = anyhow::Error::new(SubmitError).context("submit topUp");
    let tagged = submit_err.context(AllowanceShortfall);
    assert!(
        tagged.downcast_ref::<AllowanceShortfall>().is_some(),
        "the daemon retry gate downcasts on this marker; it must survive the \
         `.context()` wrapping `top_up` applies"
    );
}

// ---- escrowed-but-untracked grading -----------------------------------
//
// The hazard these guard is asymmetric: the on-chain half already
// committed, so the only remaining lever is the exit code. A caller that
// logs and returns success is indistinguishable from one that did the
// work, and `if decdn pool top-up …; then mark_funded; fi` then records
// money as tracked that nobody will reconcile.

fn a_tx() -> TxHash {
    TxHash::from([0xab; 32])
}

#[test]
fn escrowed_but_untracked_names_the_tx_and_the_action() {
    let err = escrowed_but_untracked("pool 0x01 topped up by 5 µUSDC", a_tx(), "disk full");
    let msg = format!("{err:#}");
    assert!(msg.contains("pool 0x01 topped up by 5 µUSDC"), "{msg}");
    assert!(
        msg.contains(&format!("{}", a_tx())),
        "the tx is the handle an operator reconciles against: {msg}"
    );
    assert!(msg.contains("reconcile against the tx"), "{msg}");
    assert!(
        msg.contains("a retry escrows again"),
        "re-running is the obvious response to a non-zero exit and the one that \
         double-spends: {msg}"
    );
    assert!(msg.contains("disk full"), "the cause must survive: {msg}");
}

/// A handle holds every untracked escrow once, oldest first, and nothing
/// else: a second `openPool` that passed its check before the first escrow
/// went untracked can go untracked too, and the command names both (#2511).
#[test]
fn a_handle_holds_each_untracked_escrow_once() {
    let escrows = UnconfirmedEscrows::default();
    let (first, second) = (B256::repeat_byte(0x01), B256::repeat_byte(0x02));
    escrows.hold_untracked(&escrowed_but_untracked(
        "buyer pool opened",
        first,
        "disk full",
    ));
    escrows.hold_untracked(&anyhow::anyhow!("a transient fault"));
    let late = escrowed_but_untracked("buyer pool opened", second, "disk full");
    escrows.hold_untracked(&late.context("building the payment lane failed"));
    escrows.hold_untracked(&escrowed_but_untracked(
        "buyer pool opened",
        first,
        "a later cause",
    ));

    let held = escrows.untracked();
    let txs: Vec<B256> = held.iter().map(|escrow| escrow.tx).collect();
    assert_eq!(txs, [first, second]);
    let texts: Vec<&str> = held.iter().map(|escrow| escrow.text.as_str()).collect();
    assert!(
        texts[0].contains("disk full") && !texts[0].contains("a later cause"),
        "{texts:?}"
    );
    assert!(
        texts[1].contains("building the payment lane failed"),
        "{texts:?}"
    );
    assert_eq!(
        escrows.clone().untracked(),
        held,
        "a clone shares the held escrows"
    );
}

#[test]
fn a_credited_deposit_grades_to_the_new_total() {
    let new_deposit = grade_deposit_credit(
        Ok(DepositOutcome::Added(U256::from(140u64))),
        "topped up",
        a_tx(),
    )
    .expect("Added is the success path");
    assert_eq!(new_deposit, U256::from(140u64));
}

/// `add_deposit` splits its failures across two channels — a backend fault
/// is the `Err`, a committed-row mismatch is a non-`Added` `Ok`. For a
/// caller standing over escrowed USDC they mean the same thing, and the
/// `Ok` half is the one that reads like success at a glance.
#[test]
fn every_uncredited_outcome_is_an_error_naming_the_tx() {
    for (outcome, cause) in [
        (Ok(DepositOutcome::UnknownPool), "UnknownPool"),
        (Ok(DepositOutcome::PoolMismatch), "PoolMismatch"),
        (
            Err(StoreError::Backend("commit (fsync): no space".into())),
            "no space",
        ),
    ] {
        let err = grade_deposit_credit(outcome, "pool 0x01 topped up by 5 µUSDC", a_tx())
            .expect_err("an uncredited deposit must not read as success");
        let msg = format!("{err:#}");
        assert!(msg.contains("escrowed but untracked"), "{msg}");
        assert!(msg.contains(&format!("{}", a_tx())), "{msg}");
        assert!(
            msg.contains("pool 0x01 topped up by 5 µUSDC"),
            "the amount and pool are what an operator reconciles the escrow against: {msg}"
        );
        assert!(
            msg.contains(cause),
            "each channel must keep its own diagnosis, not collapse to one string: {msg}"
        );
    }
}

fn cum(bytes: u64, amount: u64) -> crate::Cumulative {
    crate::Cumulative {
        bytes: U256::from(bytes),
        amount: U256::from(amount),
    }
}

fn lane_progress(bytes: u64, amount: u64) -> decdn_incentive::BuyerLaneProgress {
    decdn_incentive::BuyerLaneProgress {
        last_amount: U256::from(amount),
        last_bytes: U256::from(bytes),
    }
}

/// Progress that did not advance past its seed has nothing to write.
#[test]
fn progress_write_is_none_without_an_advance() {
    let progress = crate::VoucherProgress::from_cumulative(cum(500, 50), U256::from(50u64));
    assert_eq!(super::ProgressWrite::of(&progress), None);
}

/// An advance past the seed is a monotone advance to the totals.
#[test]
fn progress_write_advances_past_the_seed() {
    let progress = crate::VoucherProgress::from_cumulative(cum(600, 65), U256::from(50u64));
    assert_eq!(
        super::ProgressWrite::of(&progress),
        Some(super::ProgressWrite::new(
            lane_progress(600, 65),
            U256::from(50u64)
        ))
    );
}

/// A `topUp` that reverts `PoolNotOpen` carries the [`PoolNotOpen`] marker, and
/// its error names the revert: the marker alone says only that the pool accepts
/// no funds.
#[tokio::test]
async fn a_refused_top_up_names_the_revert() {
    use alloy::sol_types::SolError;

    let revert = decdn_incentive::pool_open_error::PoolNotOpen::SELECTOR;
    let asserter = alloy::providers::mock::Asserter::new();
    asserter.push_failure(
        serde_json::from_value::<alloy_json_rpc::ErrorPayload>(serde_json::json!({
            "code": 3,
            "message": "execution reverted",
            "data": alloy::primitives::hex::encode_prefixed(revert),
        }))
        .unwrap(),
    );
    let contract = mocked_pool(asserter);
    let err = send_top_up_at(
        &contract,
        Address::repeat_byte(1),
        B256::repeat_byte(2),
        U256::from(5u64),
        7,
    )
    .await
    .unwrap_err();
    assert!(err.downcast_ref::<PoolNotOpen>().is_some(), "{err:#}");
    let text = format!("{err:#}");
    assert!(
        text.starts_with(
            "the pool accepts no funds: topUp reverted PoolNotOpen: re-send topUp at nonce 7: "
        ),
        "{text}"
    );
}

/// A `topUp` estimate that fails for a reason other than `PoolNotOpen` says
/// nothing about the pool, so the pool's status decides: `Closing` and
/// `Closed` accept no funds, `Open` does. When the status read fails too,
/// the pool reads as open.
#[tokio::test]
async fn an_unreadable_estimate_falls_back_to_the_pools_status() {
    use alloy::providers::ProviderBuilder;
    use alloy::sol_types::SolValue;

    let owner = Address::repeat_byte(1);
    let status = |status: PaymentPool::Status| -> Vec<u8> {
        PaymentPool::Pool {
            owner,
            status,
            disputeDeadline: 0,
            deposit: 10,
            totalRedeemed: 0,
        }
        .abi_encode()
    };
    let cases = [
        ("open", Some(status(PaymentPool::Status::Open)), true),
        ("closing", Some(status(PaymentPool::Status::Closing)), false),
        ("closed", Some(status(PaymentPool::Status::Closed)), false),
        ("unreadable", None, true),
    ];
    for (case, read, accepts) in cases {
        let asserter = alloy::providers::mock::Asserter::new();
        asserter.push_failure_msg("transient rpc fault");
        match read {
            Some(answer) => asserter.push_success(&alloy::primitives::Bytes::from(answer)),
            None => asserter.push_failure_msg("transient rpc fault"),
        }
        let contract = PaymentPool::new(
            Address::ZERO,
            ProviderBuilder::new().connect_mocked_client(asserter.clone()),
        );
        assert_eq!(
            pool_accepts_funds(&contract, owner, B256::repeat_byte(2)).await,
            accepts,
            "{case}"
        );
        assert!(asserter.read_q().is_empty(), "{case}: both reads ran");
    }
}

/// Two `PaymentPool` contracts on one handle.
fn two_contracts() -> (decdn_incentive::Deployment, decdn_incentive::Deployment) {
    (
        decdn_incentive::Deployment {
            chain_id: 1,
            payment_pool: Address::repeat_byte(0xA1),
        },
        decdn_incentive::Deployment {
            chain_id: 2,
            payment_pool: Address::repeat_byte(0xB2),
        },
    )
}

/// A pool id is unique only inside one contract: the same id seen live on one
/// contract is not live on another.
#[test]
fn a_live_pool_is_live_on_its_own_contract_only() {
    let (a, b) = two_contracts();
    let escrows = UnconfirmedEscrows::default();
    let pool_id = B256::repeat_byte(7);
    escrows.for_pool(a).note_live(pool_id);
    assert!(escrows.for_pool(a).saw_live(pool_id));
    assert!(!escrows.for_pool(b).saw_live(pool_id));
    assert!(!escrows.saw_live(pool_id));
}

/// A pending `topUp` or `openPool` on one contract refuses only that
/// contract's next one, and every handle still names it.
#[test]
fn a_pending_escrow_guards_its_own_contract_only() {
    let (a, b) = two_contracts();
    let escrows = UnconfirmedEscrows::default();
    let top_up = TopUpUnconfirmed { tx: None, nonce: 3 };
    let open = OpenUnconfirmed { tx: None, nonce: 4 };
    escrows.for_pool(a).hold_pending_for_test(top_up);
    escrows.for_pool(a).hold_pending_for_test(open);
    assert_eq!(escrows.for_pool(a).top_ups(), vec![top_up]);
    assert_eq!(escrows.for_pool(a).opens(), vec![open]);
    assert!(escrows.for_pool(b).top_ups().is_empty());
    assert!(escrows.for_pool(b).opens().is_empty());
    assert_eq!(
        escrows.for_pool(b).pending(),
        vec![
            EscrowUnconfirmed::TopUp(top_up),
            EscrowUnconfirmed::Open(open)
        ],
        "every handle names every pending escrow"
    );
    escrows.for_pool(b).remove(top_up);
    assert_eq!(
        escrows.for_pool(a).top_ups(),
        vec![top_up],
        "another contract's release leaves the entry"
    );
    escrows.for_pool(a).remove(top_up);
    assert!(escrows.for_pool(a).top_ups().is_empty());
}
