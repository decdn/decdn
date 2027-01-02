use std::sync::Arc;

use alloy::primitives::{Address, B256, U256};
use alloy::signers::local::PrivateKeySigner;
use decdn_incentive::chain::CHUNK_BYTES;
use decdn_incentive::{LaneChain, LaneKey, LaneState, SignedVoucher, min_payment};
use decdn_protocol::client::{VoucherRejectReason, WatermarkBundle};

use super::super::LaneDeliveryState;
use std::assert_matches;

/// The rate every lane here is quoted, in token base units per MiB.
const RATE_PER_MB: u64 = 1_000_000;

fn domain() -> alloy::sol_types::Eip712Domain {
    alloy::sol_types::eip712_domain! { name: "t", version: "1", }
}

/// A lane of a fresh key at `amount`, holding a signature once it was paid.
fn lane_at(signer: Address, amount: U256) -> LaneState {
    LaneState::hydrate(
        B256::repeat_byte(0x21),
        signer,
        Address::repeat_byte(0x55),
        U256::MAX,
        u64::MAX,
        amount,
        (!amount.is_zero()).then_some([9u8; 65]),
        LaneChain::NONE,
    )
}

/// A voucher on `lane` for `amount` that commits `chain_root` at `chunk_price`,
/// signed by `key`.
fn voucher(
    lane: &LaneState,
    key: &PrivateKeySigner,
    amount: U256,
    chain_root: B256,
    chunk_price: U256,
) -> SignedVoucher {
    let lane_key = lane.key();
    decdn_incentive::Voucher {
        pool_id: lane_key.pool_id,
        signer: lane_key.signer,
        provider: lane_key.provider,
        amount,
        chain_root,
        chunk_price,
    }
    .sign(key, &domain())
    .expect("sign voucher")
}

/// Verify a sealed voucher for `amount` whose stream share is `share` bytes.
fn verify_sealed(
    lane: &LaneDeliveryState,
    key: &PrivateKeySigner,
    amount: U256,
    share: u64,
) -> Result<LaneState, super::Rejection> {
    super::ClientHandler::verify_voucher(
        lane,
        &voucher(&lane.state, key, amount, B256::ZERO, U256::ZERO),
        min_payment(share, RATE_PER_MB),
    )
}

/// A well-formed voucher verifies against a fresh lane and advances the
/// candidate state to the voucher's cumulative amount — the pure,
/// no-I/O half of [`super::ClientHandler::commit_one_proof`]. The
/// read→verify→record path over real streams (durability included) is
/// covered end to end by the `client_loopback` integration family.
#[test]
fn verify_voucher_advances_candidate() {
    let key = PrivateKeySigner::random();
    let lane = LaneDeliveryState::hydrated(lane_at(key.address(), U256::ZERO), 0);
    let amount = min_payment(CHUNK_BYTES, RATE_PER_MB);
    let next = verify_sealed(&lane, &key, amount, CHUNK_BYTES)
        .expect("a well-formed voucher verifies against a fresh lane");
    assert_eq!(
        next.last_amount(),
        amount,
        "the candidate advances to the voucher's cumulative amount"
    );
}

/// A voucher at-or-below the lane watermark — a concurrent sibling raced ahead
/// — is already satisfied: `verify_voucher` returns Ok WITHOUT advancing the
/// candidate watermark. It must NOT reject (that would kill an honest lagging
/// stream, #1699). It claims its own share of the money the sibling's voucher
/// paid.
#[test]
fn stale_voucher_is_benign_and_does_not_regress_watermark() {
    let key = PrivateKeySigner::random();
    let chunk = min_payment(CHUNK_BYTES, RATE_PER_MB);
    let mut lane = LaneDeliveryState::hydrated(lane_at(key.address(), U256::ZERO), 0);

    // A sibling's voucher settles two chunks and claims one.
    let high = chunk * U256::from(2u64);
    let next = verify_sealed(&lane, &key, high, CHUNK_BYTES).expect("the sibling's voucher");
    lane.commit(next, chunk);

    let next = verify_sealed(&lane, &key, chunk, CHUNK_BYTES)
        .expect("a superseded but well-signed voucher is benign, not a reject");
    assert_eq!(
        next.last_amount(),
        high,
        "the candidate amount must stay at the sibling-settled watermark"
    );
    lane.commit(next, chunk);

    // Both chunks are claimed, so the same voucher buys nothing twice.
    assert_matches!(
        verify_sealed(&lane, &key, chunk, CHUNK_BYTES),
        Err((VoucherRejectReason::AmountRegression, Some(_)))
    );
}

/// A voucher that repeats the lane's amount but assigns bytes to its stream
/// finds no money unclaimed. It is a payer whose ledger trails the node's, so
/// the rejection carries the watermark it reseeds from.
#[test]
fn a_voucher_at_the_watermark_that_assigns_bytes_is_rejected_with_the_bundle() {
    let key = PrivateKeySigner::random();
    let amount = min_payment(CHUNK_BYTES, RATE_PER_MB);
    let lane = LaneDeliveryState::hydrated(lane_at(key.address(), amount), 0);

    let Err((reason, bundle)) = verify_sealed(&lane, &key, amount, 1) else {
        panic!("a spent watermark pays for nothing new");
    };
    assert_eq!(reason, VoucherRejectReason::AmountRegression);
    let bundle = bundle.expect("a payer whose ledger trails reseeds from the watermark");
    assert_eq!(U256::from(bundle.amount), amount);

    // The same voucher with no share is a sibling's re-send, and passes.
    verify_sealed(&lane, &key, amount, 0).expect("a voucher that assigns nothing is benign");
}

/// An advancing voucher that leaves less unclaimed money than its share costs
/// is `Underpaid`, with the bundle once the lane holds a voucher to echo. The
/// price rounds up to the next base unit, as the payer's does.
#[test]
fn an_advancing_voucher_must_leave_the_price_of_its_share_unclaimed() {
    let key = PrivateKeySigner::random();
    let share = CHUNK_BYTES + 1;
    let price = min_payment(share, RATE_PER_MB);
    let one = U256::from(1u64);

    let fresh = LaneDeliveryState::hydrated(lane_at(key.address(), U256::ZERO), 0);
    assert_matches!(
        verify_sealed(&fresh, &key, price - one, share),
        Err((VoucherRejectReason::Underpaid, None))
    );
    verify_sealed(&fresh, &key, price, share).expect("the exact price verifies");

    let anchor = min_payment(5 * CHUNK_BYTES, RATE_PER_MB);
    let paid = LaneDeliveryState::hydrated(lane_at(key.address(), anchor), 0);
    let Err((reason, bundle)) = verify_sealed(&paid, &key, anchor + price - one, share) else {
        panic!("one base unit short must be rejected");
    };
    assert_eq!(reason, VoucherRejectReason::Underpaid);
    assert_eq!(
        U256::from(bundle.expect("the lane holds a voucher to echo").amount),
        anchor,
        "the bundle states the lane before the rejected voucher"
    );
    verify_sealed(&paid, &key, anchor + price, share).expect("the exact price verifies");
}

/// A payer that lost its records restores its lane from the amount the chain
/// paid. Against a node that lost the lane too, its opening voucher states that
/// amount and assigns no bytes. The node takes it as the lane's anchor, and each
/// span that follows is priced above it.
#[test]
fn an_empty_lane_takes_the_chain_restored_anchor() {
    let key = PrivateKeySigner::random();
    let chunk = min_payment(CHUNK_BYTES, RATE_PER_MB);
    let anchor = chunk * U256::from(5u64);
    let root = B256::repeat_byte(0x6E);
    let mut lane = LaneDeliveryState::hydrated(lane_at(key.address(), U256::ZERO), 0);

    let opening = voucher(&lane.state, &key, anchor, root, chunk);
    let next = super::ClientHandler::verify_voucher(&lane, &opening, U256::ZERO)
        .expect("an empty lane takes the restored anchor");
    assert_eq!(next.last_amount(), anchor);
    assert_eq!(next.chain().chain_root, root);
    lane.commit(next, U256::ZERO);

    let next = verify_sealed(&lane, &key, anchor + chunk, CHUNK_BYTES)
        .expect("a full-price span verifies above the anchor");
    assert_eq!(next.last_amount(), anchor + chunk);
}

/// A lane that starts at an amount the chain paid, and its signer's key.
fn lane_started_at(paid: U256) -> (PrivateKeySigner, LaneDeliveryState) {
    let key = PrivateKeySigner::random();
    let mut state = lane_at(key.address(), U256::ZERO);
    state.start_at_paid(paid);
    (key, LaneDeliveryState::hydrated(state, 0))
}

/// A lane that starts at an amount the chain paid gives no credit for it. A
/// payer that starts at zero is rejected `AmountRegression` at every amount
/// short of the paid one plus its cost, and hears no amount: the node holds no
/// voucher to prove one.
#[test]
fn a_lane_that_starts_at_a_paid_amount_gives_no_credit_for_it() {
    let chunk = min_payment(CHUNK_BYTES, RATE_PER_MB);
    let paid = chunk * U256::from(5u64);
    let one = U256::from(1u64);
    let (key, lane) = lane_started_at(paid);

    for amount in [one, chunk, paid - one, paid, paid + one, paid + chunk - one] {
        assert_matches!(
            verify_sealed(&lane, &key, amount, CHUNK_BYTES),
            Err((VoucherRejectReason::AmountRegression, None)),
            "{amount}"
        );
    }
    let next = verify_sealed(&lane, &key, paid + chunk, CHUNK_BYTES)
        .expect("a payer that resumes at the paid amount pays above it");
    assert_eq!(next.last_amount(), paid + chunk);
    assert_eq!(next.unredeemed(), chunk, "only the new chunk is owed");
}

/// A root voucher costs nothing, so its amount alone decides. Below the paid
/// amount it is rejected, and the lane keeps its amount and learns no chain. At
/// the paid amount it opens the chain that a resumed payer meters under.
#[test]
fn a_root_voucher_below_the_paid_amount_is_not_adopted() {
    let chunk = min_payment(CHUNK_BYTES, RATE_PER_MB);
    let paid = chunk * U256::from(5u64);
    let root = B256::repeat_byte(0x6E);
    let (key, lane) = lane_started_at(paid);
    let open_at = |amount| {
        super::ClientHandler::verify_voucher(
            &lane,
            &voucher(&lane.state, &key, amount, root, chunk),
            U256::ZERO,
        )
    };

    for amount in [U256::ZERO, chunk, paid - U256::from(1u64)] {
        assert_matches!(
            open_at(amount),
            Err((VoucherRejectReason::AmountRegression, None)),
            "{amount}"
        );
    }
    let next = open_at(paid).expect("the paid amount is where the payer resumes");
    assert_eq!(next.last_amount(), paid);
    assert_eq!(next.chain().chain_root, root);
    assert!(next.last_signature().is_some());
    assert_eq!(next.unredeemed(), U256::ZERO, "the chain paid all of it");
}

/// A lane holding a live chain: a signed anchor at 5 chunks plus 9 chunks
/// proved on top of it, and the key that signs its vouchers (#2167).
struct LiveChainLane {
    key: PrivateKeySigner,
    price: U256,
    anchor_amount: U256,
    lane: LaneDeliveryState,
}

impl LiveChainLane {
    const VERIFIED_INDEX: u8 = 9;

    fn new() -> Self {
        use decdn_incentive::chain::{preimage_at, root_from_seed};

        let key = PrivateKeySigner::random();
        let price = min_payment(CHUNK_BYTES, RATE_PER_MB);
        let anchor_amount = price * U256::from(5u64);
        let chain_seed = B256::repeat_byte(0x5E);
        let state = LaneState::hydrate(
            B256::repeat_byte(0x21),
            key.address(),
            Address::repeat_byte(0x55),
            U256::MAX,
            u64::MAX,
            anchor_amount,
            Some([9u8; 65]),
            LaneChain {
                chain_root: root_from_seed(chain_seed),
                chunk_price: price,
                verified_index: Self::VERIFIED_INDEX,
                tip: preimage_at(chain_seed, Self::VERIFIED_INDEX),
            },
        );
        Self {
            key,
            price,
            anchor_amount,
            lane: LaneDeliveryState::hydrated(state, 0),
        }
    }

    /// Verify a voucher at `amount` under `chain_root`, priced at
    /// `chunk_price`, that assigns no bytes to its stream.
    fn verify(
        &self,
        chain_root: B256,
        chunk_price: U256,
        amount: U256,
    ) -> Result<LaneState, super::Rejection> {
        super::ClientHandler::verify_voucher(
            &self.lane,
            &voucher(&self.lane.state, &self.key, amount, chain_root, chunk_price),
            U256::ZERO,
        )
    }
}

/// Unwrap an `UnderFold` rejection and return the bundle it carries.
fn expect_under_fold(verified: Result<LaneState, super::Rejection>) -> WatermarkBundle {
    let Err((reason, bundle)) = verified else {
        panic!("expected an under-fold rejection");
    };
    assert_eq!(reason, VoucherRejectReason::UnderFold);
    bundle.expect("the rejection carries the resume bundle")
}

/// #2167: a voucher under a different root whose amount sits ABOVE the
/// signed watermark but BELOW the live chain's claim under-folds the chain.
/// No sibling settled it, so it is not the benign already-satisfied case:
/// crediting it zero would leave the node waiting on a proof the payer never
/// sends. It is rejected `UnderFold` with the bundle naming the frontier the
/// payer has to fold.
#[test]
fn an_under_folding_voucher_is_rejected_with_the_resume_bundle() {
    let lane = LiveChainLane::new();
    let chain = lane.lane.state.chain();

    // Folds 2 of the 9 proved chunks: above the anchor, short of the claim.
    let bundle = expect_under_fold(lane.verify(
        B256::ZERO,
        U256::ZERO,
        lane.anchor_amount + lane.price * U256::from(2u64),
    ));
    assert_eq!(
        U256::from(bundle.amount),
        lane.anchor_amount,
        "the bundle echoes the signed anchor"
    );
    assert_eq!(
        bundle.verified_index,
        LiveChainLane::VERIFIED_INDEX,
        "the bundle names the frontier the payer has to fold"
    );
    assert_eq!(U256::from(bundle.chunk_price), lane.price);
    assert_eq!(B256::from(bundle.chain_root), chain.chain_root);
    assert_eq!(B256::from(bundle.tip), chain.tip);
}

/// At EXACTLY the signed anchor, the root decides. A re-send under the live
/// root is what a sibling sends before its reveals, and a sealed voucher is
/// a sibling's late closing voucher: both are already satisfied, and the
/// lane is untouched. The same amount under a fresh root folds none of the
/// proved frontier: a payer process that sent reveals and exited before it
/// persisted them resumes with it, and it is rejected `UnderFold` with the
/// bundle.
#[test]
fn a_voucher_at_the_anchor_is_an_under_fold_only_under_a_fresh_root() {
    let lane = LiveChainLane::new();
    let live_root = lane.lane.state.chain().chain_root;

    for (root, price, what) in [
        (live_root, lane.price, "a re-send of the live root voucher"),
        (B256::ZERO, U256::ZERO, "a late sealed close"),
    ] {
        let next = lane
            .verify(root, price, lane.anchor_amount)
            .unwrap_or_else(|_| panic!("{what} at the anchor is benign"));
        assert_eq!(next, lane.lane.state, "{what} leaves the lane untouched");
    }

    let bundle =
        expect_under_fold(lane.verify(B256::repeat_byte(0x6E), lane.price, lane.anchor_amount));
    assert_eq!(bundle.verified_index, LiveChainLane::VERIFIED_INDEX);
}

/// #1735: signature validity is hoisted OUT of the per-lane lock. A voucher
/// signed by the wrong key is rejected by the (lock-free) signature recovery
/// — `verify_signer` against the lane's pinned signer — while the inside-lock
/// `advance_presigned` does not inspect the signature at all: it would
/// happily advance the same voucher. This is exactly what lets concurrent
/// same-lane streams recover in parallel and only briefly serialize on the
/// advance.
#[test]
fn wrong_signer_is_rejected_without_the_lane_lock() {
    // A fresh lane pinned to one key at a zero watermark.
    let pinned = PrivateKeySigner::random().address();
    let seed = lane_at(pinned, U256::ZERO);

    // A well-formed, monotone voucher — but SIGNED BY THE WRONG KEY. Its
    // `signer` field still names the pinned signer; only the signature is
    // forged, so recovery lands on the wrong key's address.
    let amount = min_payment(CHUNK_BYTES, RATE_PER_MB);
    let forged = voucher(
        &seed,
        &PrivateKeySigner::random(),
        amount,
        B256::ZERO,
        U256::ZERO,
    );

    // OUTSIDE the lock: the signature recovery rejects it as WrongSigner. This
    // is the reject the handler performs before ever taking the guard.
    let err = forged
        .verify_signer(pinned, &domain())
        .expect_err("a wrong-key voucher must fail signature recovery");
    assert_matches!(
        err,
        decdn_incentive::VoucherError::WrongSigner { .. },
        "wrong-key voucher recovers to a different signer: {err:?}"
    );

    // INSIDE the (would-be) lock: `advance_presigned` does NOT re-check the
    // signature — it advances the same forged voucher against the live
    // watermark. The safety of moving recovery out rests on this: the accept
    // decision is fully made by the lock-free recovery above.
    let next = seed
        .advance_presigned(&forged)
        .expect("advance_presigned ignores the signature and advances");
    assert_eq!(
        next.last_amount(),
        amount,
        "advance_presigned advanced the watermark without inspecting the signature"
    );
}

/// #1735: the monotonicity check and the watermark advance stay atomic under
/// the lock. Two same-lane streams that both recovered their vouchers against
/// the SAME zero snapshot cannot both advance: once the first advances the
/// live watermark, the second — re-checked against that LIVE watermark inside
/// the lock, not against its stale snapshot — is a benign `AmountRegression`
/// rather than a second advance that would lose the first's update.
#[test]
fn concurrent_advances_recheck_the_live_watermark_no_lost_update() {
    let key = PrivateKeySigner::random();
    let chunk = min_payment(CHUNK_BYTES, RATE_PER_MB);

    // Both streams see the same zero-watermark snapshot when they recover.
    let snapshot = lane_at(key.address(), U256::ZERO);
    let mk = |amount| voucher(&snapshot, &key, amount, B256::ZERO, U256::ZERO);
    let voucher_hi = mk(chunk * U256::from(2u64)); // the winner
    let voucher_lo = mk(chunk); // the straggler: recovered against zero too

    // First stream advances the live watermark.
    let after_hi = snapshot
        .advance_presigned(&voucher_hi)
        .expect("the higher cumulative voucher advances from zero");
    assert_eq!(after_hi.last_amount(), chunk * U256::from(2u64));

    // Second stream re-checks against the LIVE watermark — NOT its own
    // zero snapshot — so its lower cumulative is a regression, not an advance.
    // Advancing it against the stale snapshot would regress the watermark and
    // lose the first stream's update.
    let err = after_hi
        .advance_presigned(&voucher_lo)
        .expect_err("a straggler below the live watermark must not advance");
    assert_matches!(
        err,
        decdn_incentive::PoolError::AmountRegression { .. },
        "straggler is a benign amount regression against the live watermark: {err:?}"
    );

    // Sanity: against its own stale snapshot the straggler WOULD have advanced
    // — proving the re-check against the live watermark is what prevents the
    // lost update.
    snapshot
        .advance_presigned(&voucher_lo)
        .expect("against the stale zero snapshot the straggler advances");
}

#[derive(Clone, Default)]
struct CapturedLog(Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for CapturedLog {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The one line `log` writes for a fixed lane, captured at INFO.
fn reject_line(log_fn: impl FnOnce(&LaneKey)) -> String {
    let log = CapturedLog::default();
    let sink = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::INFO)
        .with_ansi(false)
        .with_writer(move || sink.clone())
        .finish();
    let lane_key = LaneKey {
        pool_id: B256::repeat_byte(0x21),
        signer: Address::repeat_byte(0x33),
        provider: Address::repeat_byte(0x55),
    };
    tracing::subscriber::with_default(subscriber, || {
        log_fn(&lane_key);
    });
    let text = String::from_utf8(
        log.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone(),
    )
    .expect("the fmt layer writes UTF-8");
    let mut lines = text.lines();
    let line = lines.next().expect("a rejection logs a line").to_owned();
    assert!(lines.next().is_none(), "one line per rejection: {text}");
    line
}

/// A proof rejection counts on `decdn_serve_stream_voucher_rejected_total`,
/// and the counter has no reason split. The line must reach an INFO node
/// with the cause: the proof kind, the reason, the lane, and whether the
/// payer got a watermark to resume from (#2342).
#[test]
fn a_proof_rejection_logs_one_info_line_with_reason_lane_and_bundle_flag() {
    let line = reject_line(|lane| {
        super::log_proof_reject("voucher", lane, VoucherRejectReason::AmountRegression, true);
    });
    assert!(line.contains(" INFO "), "{line}");
    assert!(line.contains("rejecting a payment proof"), "{line}");
    assert!(line.contains("proof=\"voucher\""), "{line}");
    assert!(line.contains("reason=AmountRegression"), "{line}");
    assert!(
        line.contains(&format!("pool_id={}", B256::repeat_byte(0x21))),
        "{line}"
    );
    assert!(
        line.contains(&format!("signer={}", Address::repeat_byte(0x33))),
        "{line}"
    );
    assert!(line.contains("with_watermark=true"), "{line}");

    let line = reject_line(|lane| {
        super::log_proof_reject("reveal", lane, VoucherRejectReason::BadSignature, false);
    });
    assert!(line.contains(" INFO "), "{line}");
    assert!(line.contains("proof=\"reveal\""), "{line}");
    assert!(line.contains("reason=BadSignature"), "{line}");
    assert!(line.contains("with_watermark=false"), "{line}");
}
