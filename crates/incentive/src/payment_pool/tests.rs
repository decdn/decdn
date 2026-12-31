use alloy::primitives::{Address, B256, U256};
use alloy::sol_types::{SolError, SolEvent};

use alloy::sol_types::SolCall;

use super::{
    PaymentPool, pack_settled_lane, pack_terms, to_pool_u64, unpack_settled_lane, unpack_terms,
};

/// Pins the `PoolRedeemed` event signature (and therefore its topic-0
/// selector) to `contracts/src/PaymentPool.sol`'s field list, so a drift
/// between the Solidity source and this binding fails the build instead
/// of silently mis-decoding a node's settlement log.
///
/// The ABI signature string does not encode which params are `indexed`
/// — see `pool_redeemed_indexed_layout_matches_contract` below for the
/// companion pin on topic/data placement.
#[test]
fn pool_redeemed_signature_matches_contract() {
    assert_eq!(
        PaymentPool::PoolRedeemed::SIGNATURE,
        "PoolRedeemed(bytes32,address,uint256[])"
    );
}

/// Pins which `PoolRedeemed` params are `indexed`: `poolId` and
/// `provider` land in the log's topics (topic0 is the selector, topics
/// 1-2 the indexed params); the `lanes` array lands in the log data,
/// carrying `signer` per entry rather than as a topic. The
/// signature-string pin above is blind to this split, so a future edit
/// that moved `indexed` onto the wrong param would pass that test while
/// silently breaking the `provider`-topic filter of `decdn node earnings
/// --address` and the node's receipt decode. This test builds the event with distinct sentinel values and
/// checks each one landed where the ABI encoding puts it.
#[test]
fn pool_redeemed_indexed_layout_matches_contract() {
    let pool_id = B256::repeat_byte(0x11);
    let provider = Address::repeat_byte(0x33);
    let signer_a = Address::repeat_byte(0x22);
    let signer_b = Address::repeat_byte(0x44);

    let event = PaymentPool::PoolRedeemed {
        poolId: pool_id,
        provider,
        lanes: vec![
            pack_settled_lane(signer_a, 3_000),
            pack_settled_lane(signer_b, u64::MAX),
        ],
    };
    let log = event.encode_log_data();

    // topic0 (selector) + exactly the 2 indexed params. `signer` is per
    // lane, so it cannot be a topic: a node keys the lane from the decoded
    // entry instead.
    assert_eq!(log.topics().len(), 3);
    assert_eq!(
        log.topics().first(),
        Some(&PaymentPool::PoolRedeemed::SIGNATURE_HASH)
    );
    assert_eq!(log.topics().get(1), Some(&pool_id));
    assert_eq!(log.topics().get(2), Some(&provider.into_word()));

    // The dynamic array is head-encoded (offset, then length, then the
    // static entries), so the whole payload is 2 framing words plus one
    // word per lane — which is the shape the per-lane log cost rests on.
    assert_eq!(log.data.len(), 32 * (2 + 2));

    // Round-trip through the decoder recovers the same lanes, proving the
    // topic/data split above is exactly what a receipt decoder reads.
    let decoded = PaymentPool::PoolRedeemed::decode_log_data(&log).unwrap();
    assert_eq!(decoded.poolId, pool_id);
    assert_eq!(decoded.provider, provider);
    let lanes: Vec<_> = decoded
        .lanes
        .iter()
        .copied()
        .map(unpack_settled_lane)
        .collect();
    assert_eq!(
        lanes,
        [
            (signer_a, U256::from(3_000u64)),
            (signer_b, U256::from(u64::MAX))
        ]
    );
}

/// The `terms` word puts the expiry in the low 64 bits and the cap above it,
/// where the contract reads them.
#[test]
fn the_terms_word_puts_the_cap_above_the_expiry() {
    let terms = pack_terms(7, u64::MAX);
    let word = terms.to_be_bytes::<32>();
    assert_eq!(word[24..], [0xFF; 8]);
    assert_eq!(word[23], 7);
    assert!(word[..23].iter().all(|b| *b == 0));
    assert_eq!(unpack_terms(terms), (7, u64::MAX));
}

/// Pins the `ClaimsRejected` signature to `contracts/src/PaymentPoolBase.sol`:
/// the reason enum encodes as `uint8`.
#[test]
fn claims_rejected_signature_matches_contract() {
    assert_eq!(
        PaymentPool::ClaimsRejected::SIGNATURE,
        "ClaimsRejected(address,(bytes32,uint256,uint8)[])"
    );
}

/// Pins the `ClaimsRejected` layout: `provider` is the one indexed param,
/// the items ride in the data, and each reason decodes to the variant the
/// contract's enum order gives it.
#[test]
fn claims_rejected_layout_round_trips() {
    let provider = Address::repeat_byte(0x33);
    let pool_id = B256::repeat_byte(0x11);
    let event = PaymentPool::ClaimsRejected {
        provider,
        items: vec![
            PaymentPool::Rejected {
                poolId: pool_id,
                index: U256::ZERO,
                reason: PaymentPool::RejectReason::PoolClosed,
            },
            PaymentPool::Rejected {
                poolId: pool_id,
                index: U256::from(4u64),
                reason: PaymentPool::RejectReason::InvalidVoucherSignature,
            },
        ],
    };
    let log = event.encode_log_data();
    assert_eq!(log.topics().len(), 2);
    assert_eq!(log.topics().get(1), Some(&provider.into_word()));
    // Offset and length words, then three words per item.
    assert_eq!(log.data.len(), 32 * (2 + 3 * 2));
    // The last item's reason word carries `InvalidVoucherSignature`, the third
    // variant.
    assert_eq!(log.data.last(), Some(&2));

    let decoded = PaymentPool::ClaimsRejected::decode_log_data(&log).unwrap();
    assert_eq!(decoded.provider, provider);
    assert_eq!(decoded.items.len(), 2);
    assert!(matches!(
        decoded.items[0].reason,
        PaymentPool::RejectReason::PoolClosed
    ));
    assert_eq!(decoded.items[1].index, U256::from(4u64));
    assert!(matches!(
        decoded.items[1].reason,
        PaymentPool::RejectReason::InvalidVoucherSignature
    ));
}

/// A `PaymentPool` whose `eth_call`s are answered in order from `calls`: the
/// first answers `getPools`, each later one a `getPool`. `None` faults the
/// call, as a transient RPC error does.
fn mocked(
    calls: Vec<Option<alloy::primitives::Bytes>>,
) -> PaymentPool::PaymentPoolInstance<impl alloy::providers::Provider + Clone + 'static> {
    use alloy::providers::ProviderBuilder;
    use alloy::providers::mock::Asserter;
    let asserter = Asserter::new();
    for call in calls {
        match call {
            Some(response) => asserter.push_success(&response),
            None => asserter.push_failure_msg("transient rpc fault"),
        }
    }
    PaymentPool::new(
        Address::ZERO,
        ProviderBuilder::new().connect_mocked_client(asserter),
    )
}

fn pool(status: PaymentPool::Status, deposit: u64, redeemed: u64) -> PaymentPool::Pool {
    PaymentPool::Pool {
        owner: Address::repeat_byte(1),
        status,
        disputeDeadline: 0,
        deposit,
        totalRedeemed: redeemed,
    }
}

/// Of two pools that can both still pay, the newer is adopted.
///
/// Both answers are solvent, so a walk in the wrong direction returns the
/// other id however the mock's positional answers line up — this pins the
/// order itself, not an accident of which answer each read happened to get.
#[tokio::test]
async fn adopts_the_newer_of_two_solvent_pools() -> anyhow::Result<()> {
    use alloy::sol_types::SolValue;
    let older = B256::repeat_byte(0xAA);
    let newer = B256::repeat_byte(0xBB);
    let contract = mocked(vec![
        Some(vec![older, newer].abi_encode().into()),
        Some(
            pool(PaymentPool::Status::Open, 10_000_000, 2_000_000)
                .abi_encode()
                .into(),
        ),
        Some(
            pool(PaymentPool::Status::Open, 10_000_000, 3_000_000)
                .abi_encode()
                .into(),
        ),
    ]);
    let (id, _) = super::newest_solvent_owned_pool(&contract, Address::repeat_byte(1))
        .await?
        .ok_or_else(|| anyhow::anyhow!("two solvent open pools are on chain"))?;
    anyhow::ensure!(id == newer, "the walk must go newest-first, got {id}");
    Ok(())
}

/// The newest pool that can still pay wins, and a newer one that cannot is
/// passed over rather than adopted.
///
/// A fully-redeemed pool is still `Open` on chain. Adopting it would hand the
/// buyer a pool with nothing to spend, and — since nothing opens beside an
/// adopted pool — leave it unable to pay anyone.
#[tokio::test]
async fn adopts_the_newest_pool_that_can_still_pay() -> anyhow::Result<()> {
    use alloy::sol_types::SolValue;
    let older = B256::repeat_byte(0xAA);
    let newer = B256::repeat_byte(0xBB);
    // `getPools` is oldest-first; the walk reads the newer one first.
    let contract = mocked(vec![
        Some(vec![older, newer].abi_encode().into()),
        Some(
            pool(PaymentPool::Status::Open, 10_000_000, 10_000_000)
                .abi_encode()
                .into(),
        ),
        Some(
            pool(PaymentPool::Status::Open, 10_000_000, 1_106_908)
                .abi_encode()
                .into(),
        ),
    ]);
    let (id, adopted) = super::newest_solvent_owned_pool(&contract, Address::repeat_byte(1))
        .await?
        .ok_or_else(|| anyhow::anyhow!("a solvent open pool is on chain"))?;
    anyhow::ensure!(id == older, "the fully-redeemed newer pool must be skipped");
    anyhow::ensure!(adopted.totalRedeemed == 1_106_908);
    Ok(())
}

/// Nothing left to adopt is `None`, which is the one answer that licenses
/// opening a fresh pool.
#[tokio::test]
async fn answers_none_when_no_owned_pool_can_pay() -> anyhow::Result<()> {
    use alloy::sol_types::SolValue;
    let contract = mocked(vec![
        Some(vec![B256::repeat_byte(0xAA)].abi_encode().into()),
        Some(
            pool(PaymentPool::Status::Closing, 10_000_000, 0)
                .abi_encode()
                .into(),
        ),
    ]);
    anyhow::ensure!(
        super::newest_solvent_owned_pool(&contract, Address::repeat_byte(1))
            .await?
            .is_none()
    );
    Ok(())
}

/// A pool read that faults is an error, never `None`.
///
/// `None` means "you own nothing you can pay from — open one", and a caller
/// acts on it by escrowing a deposit. A faulted read says nothing about
/// whether that pool is live, so answering `None` on it would escrow a second
/// deposit beside a pool the wallet already funded — which, on a wallet
/// whose USDC is all in the first, reverts outright.
#[tokio::test]
async fn a_faulted_pool_read_is_an_error_not_an_empty_answer() {
    use alloy::sol_types::SolValue;
    let contract = mocked(vec![
        Some(vec![B256::repeat_byte(0xAA)].abi_encode().into()),
        None,
    ]);
    assert!(
        super::newest_solvent_owned_pool(&contract, Address::repeat_byte(1))
            .await
            .is_err(),
        "\"could not tell\" must not become \"no pool, go open one\""
    );
}

/// The narrowing guard on the money path: every USDC amount crosses into
/// the contract through here, so the ceiling is worth pinning at the exact
/// boundary rather than trusting the `try_from`. `u64::MAX` is a legal
/// deposit (~$18.4 trillion at six decimals); one base unit more is not
/// expressible on-chain and must be refused rather than truncated — a
/// silent wrap here would understate a pool's deposit.
#[test]
fn to_pool_u64_accepts_the_ceiling_and_refuses_one_past_it() -> anyhow::Result<()> {
    let ceiling = U256::from(u64::MAX);
    assert_eq!(to_pool_u64(ceiling, "deposit")?, u64::MAX);

    let over = ceiling + U256::from(1u8);
    let Err(err) = to_pool_u64(over, "deposit") else {
        anyhow::bail!("one base unit past the ceiling must be refused, not truncated");
    };
    assert!(
        err.to_string().contains("deposit"),
        "the error names the field that overflowed, got: {err}"
    );
    Ok(())
}

/// Pins the field list of every struct the read surface decodes into, so
/// a drift between `contracts/src/PaymentPool.sol` and this binding fails
/// the build.
///
/// The event pins above do not cover these: a `sol!` block is a *hand-written
/// restatement* of the ABI, not something derived from the Solidity source,
/// so a struct that gains, loses or narrows a field here compiles perfectly
/// against a contract that disagrees. `getPool` then decodes a `Pool` whose
/// fields have silently shifted, the node reads a garbage `owner`, and the
/// only symptom is a node refusing to serve — no compile error, no decode
/// error, nothing until an anvil run. Pinning the layout is what turns that
/// into a build failure.
///
/// `eip712_encode_type` is used purely as a stable printer for the field
/// list; none of these structs is EIP-712 signed.
#[test]
fn read_surface_struct_layouts_match_contract() {
    use alloy::sol_types::SolStruct;

    assert_eq!(
        PaymentPool::Pool::eip712_encode_type(),
        "Pool(address owner,uint8 status,uint64 disputeDeadline,uint64 deposit,uint64 totalRedeemed)",
        "getPool"
    );
    assert_eq!(
        PaymentPool::Authorization::eip712_encode_type(),
        "Authorization(uint64 cap,uint64 expiry,uint64 spent)",
        "getAuthorization"
    );
}

/// The same pin for the two structs `redeemMany` takes as calldata. A
/// silent drift here would encode a batch the contract cannot decode.
#[test]
fn redeem_call_struct_layouts_match_contract() {
    use alloy::sol_types::SolStruct;

    assert_eq!(
        PaymentPool::CapabilityReg::eip712_encode_type(),
        "CapabilityReg(uint256 terms,bytes32 r,bytes32 vs)"
    );
    assert_eq!(
        PaymentPool::LaneVoucher::eip712_encode_type(),
        "LaneVoucher(uint256 claim,bytes32 r,bytes32 vs,bytes32 preimage)"
    );
}

/// The issuer surface (`setIssuer`, `revokeIssuer`, the reads and events)
/// matches `contracts/src/PaymentPoolBase.sol`.
#[test]
fn issuer_signatures_match_contract() {
    use alloy::sol_types::{SolCall, SolEvent};
    assert_eq!(
        PaymentPool::setIssuerCall::SIGNATURE,
        "setIssuer(bytes32,address)"
    );
    assert_eq!(
        PaymentPool::revokeIssuerCall::SIGNATURE,
        "revokeIssuer(bytes32,address)"
    );
    assert_eq!(
        PaymentPool::isIssuerCall::SIGNATURE,
        "isIssuer(bytes32,address)"
    );
    assert_eq!(
        PaymentPool::getIssuersCall::SIGNATURE,
        "getIssuers(bytes32[],address[])"
    );
    assert_eq!(
        PaymentPool::issuerValidUntilCall::SIGNATURE,
        "issuerValidUntil(bytes32,address)"
    );
    assert_eq!(
        PaymentPool::IssuerSet::SIGNATURE,
        "IssuerSet(bytes32,address)"
    );
    assert_eq!(
        PaymentPool::IssuerRevoked::SIGNATURE,
        "IssuerRevoked(bytes32,address,uint64)"
    );
}

/// Same pin for the other four ABI-tuple-carrying events that receipt
/// decoders and indexers consume.
#[test]
fn lifecycle_event_signatures_match_contract() {
    assert_eq!(
        PaymentPool::PoolOpened::SIGNATURE,
        "PoolOpened(bytes32,address,uint256)"
    );
    assert_eq!(
        PaymentPool::PoolToppedUp::SIGNATURE,
        "PoolToppedUp(bytes32,uint256,uint256)"
    );
    assert_eq!(
        PaymentPool::PoolCloseInitiated::SIGNATURE,
        "PoolCloseInitiated(bytes32,address,uint256)"
    );
    assert_eq!(
        PaymentPool::PoolReclaimed::SIGNATURE,
        "PoolReclaimed(bytes32,address,uint256)"
    );
}

/// Batch companion selector for `getPool` (the node's batched admission read).
#[test]
fn get_pools_by_ids_signature_matches_contract() {
    use alloy::sol_types::SolCall;
    assert_eq!(
        PaymentPool::getPoolsByIdsCall::SIGNATURE,
        "getPoolsByIds(bytes32[])"
    );
}

/// Batch companion selector for `getAuthorization` (ADR 003
/// § `PaymentPool`).
#[test]
fn get_authorizations_signature_matches_contract() {
    use alloy::sol_types::SolCall;
    assert_eq!(
        PaymentPool::getAuthorizationsCall::SIGNATURE,
        "getAuthorizations(bytes32[],address[])"
    );
}

/// Batch companion selector for `getWatermark` (the seller's pre-redeem
/// reconciliation read).
#[test]
fn get_watermarks_signature_matches_contract() {
    use alloy::sol_types::SolCall;
    assert_eq!(
        PaymentPool::getWatermarksCall::SIGNATURE,
        "getWatermarks(bytes32[],address[],address[])"
    );
}

/// The all-zero row is unregistered; any non-zero `cap` or `expiry` is a
/// registration, a zero-cap one included.
#[test]
fn signer_authorization_reads_registration_from_cap_or_expiry() {
    use super::SignerAuthorization;
    let row = |cap, expiry, spent| PaymentPool::Authorization { cap, expiry, spent };
    assert_eq!(
        SignerAuthorization::from_onchain(&row(0, 0, 0)),
        SignerAuthorization::Unregistered
    );
    assert_eq!(
        SignerAuthorization::from_onchain(&row(0, 9, 0)),
        SignerAuthorization::Registered {
            cap: 0,
            expiry: 9,
            spent: 0
        }
    );
}

/// A registration covers a floor while it is live and `cap − spent`
/// reaches the floor; an unregistered signer always covers.
#[test]
fn signer_authorization_covers_a_floor_within_headroom_and_expiry() {
    use super::SignerAuthorization;
    let auth = SignerAuthorization::Registered {
        cap: 40,
        expiry: 100,
        spent: 30,
    };
    assert!(auth.covers(U256::from(10u64), 99));
    assert!(!auth.covers(U256::from(11u64), 99));
    assert!(!auth.covers(U256::from(1u64), 100), "expired at its expiry");
    assert!(SignerAuthorization::Unregistered.covers(U256::MAX, u64::MAX));
}

/// A landed capability raises each registered field it is larger in, and
/// leaves `spent`. An unregistered signer admits on its capability already.
#[test]
fn signer_authorization_is_raised_field_by_field() {
    use super::SignerAuthorization;
    let registered = |cap, expiry| SignerAuthorization::Registered {
        cap,
        expiry,
        spent: 40,
    };
    let auth = registered(40, 100);
    assert_eq!(auth.raised_by(90, 200), registered(90, 200));
    assert_eq!(auth.raised_by(90, 50), registered(90, 100));
    assert_eq!(auth.raised_by(10, 200), registered(40, 200));
    assert_eq!(auth.raised_by(10, 50), auth);
    assert_eq!(
        auth.raised_by(u64::MAX, u64::MAX),
        registered(
            crate::capability::MAX_REGISTERED_CAP,
            crate::capability::MAX_REGISTERED_EXPIRY
        ),
        "wider terms land as the largest the contract stores"
    );
    assert_eq!(
        SignerAuthorization::Unregistered.raised_by(90, 200),
        SignerAuthorization::Unregistered
    );
}

/// Pins the sweep and deposit events to `contracts/src/PaymentPoolBase.sol`,
/// `FeeRouter.sol` and `CctpSweepReceiver.sol`, so a drift fails here instead
/// of matching no logs.
#[test]
fn sweep_event_signatures_match_contracts() {
    assert_eq!(PaymentPool::Swept::SIGNATURE, "Swept(address,uint256)");
    assert_eq!(
        PaymentPool::SweepSent::SIGNATURE,
        "SweepSent(uint256,uint256)"
    );
    assert_eq!(PaymentPool::NothingToSweep::SIGNATURE, "NothingToSweep()");
    assert_eq!(
        PaymentPool::BadSweepBatch::SIGNATURE,
        "BadSweepBatch(uint256)"
    );
    assert_eq!(
        super::FeeRouter::Deposited::SIGNATURE,
        "Deposited(address,uint256)"
    );
    assert_eq!(
        super::CctpSweepReceiver::SweepReceived::SIGNATURE,
        "SweepReceived(uint32,address,address,uint256)"
    );
}

/// Pins the immutables a node reads to tell a `PaymentPool` from another
/// contract and to size its sweep.
#[test]
fn pool_immutable_selectors_match_contract() {
    assert_eq!(PaymentPool::operatorBpsCall::SIGNATURE, "operatorBps()");
    assert_eq!(PaymentPool::sweepDomainCall::SIGNATURE, "sweepDomain()");
    assert_eq!(PaymentPool::pendingCall::SIGNATURE, "pending(address)");
    assert_eq!(PaymentPool::sweepCall::SIGNATURE, "sweep(address[])");
    assert_eq!(
        PaymentPool::MAX_SWEEP_BATCHCall::SIGNATURE,
        "MAX_SWEEP_BATCH()"
    );
    assert_eq!(
        super::CctpSweepReceiver::receiveSweepCall::SIGNATURE,
        "receiveSweep(bytes,bytes)"
    );
    assert_eq!(super::FeeRouter::depositCall::SIGNATURE, "deposit(uint256)");
}

/// Pins the ERC-20 `Transfer` signature the settlement ledger reads the
/// operator's net payout from.
#[test]
fn erc20_transfer_signature_is_the_standard_one() {
    assert_eq!(
        crate::erc20::Erc20::Transfer::SIGNATURE,
        "Transfer(address,address,uint256)"
    );
}
