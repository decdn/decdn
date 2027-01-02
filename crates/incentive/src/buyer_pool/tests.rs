use super::*;
use alloy::primitives::{address, b256};

const DEPLOYMENT: Deployment = Deployment {
    chain_id: 421_614,
    payment_pool: Address::repeat_byte(0x9c),
};

/// Every `owner_byte` gets a **distinct** `pool_id` too (derived from the
/// same byte): `pool_id` is the store's primary key, so two samples
/// sharing one `pool_id` would collide in the primary table instead of
/// coexisting as two independent pools.
fn sample(owner_byte: u8) -> BuyerPoolState {
    let mut obytes = [0u8; 20];
    obytes[19] = owner_byte;
    let mut idbytes = [0u8; 32];
    idbytes[31] = owner_byte;
    let owner = Address::from(obytes);
    let mut state = BuyerPoolState::new(
        PoolId::from(idbytes),
        DEPLOYMENT,
        owner,
        address!("a0b86991c6218b36c1d19d4a2e9eb0ce3606eb48"),
        U256::from(10_000_000u64),
    );
    let lane = LaneKey {
        pool_id: state.pool_id,
        signer: owner,
        provider: address!("00000000000000000000000000000000000000b2"),
    };
    // Ignore: fresh state, cannot regress.
    let _ = state.advance_lane(lane, U256::from(4_096u64), U256::from(1_234u64));
    state
}

fn only_lane(state: &BuyerPoolState) -> LaneKey {
    state.lanes().next().map_or(
        LaneKey {
            pool_id: state.pool_id,
            signer: state.owner,
            provider: Address::ZERO,
        },
        |(k, _)| k,
    )
}

/// The committed amount is the sum over every lane, not any one lane: the
/// lanes share one deposit.
#[test]
fn committed_amount_sums_every_lane() {
    let mut state = sample(1);
    let lane2 = LaneKey {
        provider: address!("00000000000000000000000000000000000000b3"),
        ..only_lane(&state)
    };
    assert!(
        state
            .advance_lane(lane2, U256::from(5u64), U256::from(66u64))
            .is_ok()
    );
    assert_eq!(state.committed_amount(), U256::from(1_300u64));
    assert_eq!(
        BuyerPoolState::new(
            state.pool_id,
            DEPLOYMENT,
            state.owner,
            state.token,
            U256::from(1u64),
        )
        .committed_amount(),
        U256::ZERO,
        "a pool with no lanes has committed nothing"
    );
}

/// A row is on a deployment only when both the chain and the contract
/// match. The same `PaymentPool` address on another chain is another
/// deployment, and pool ids repeat there too.
#[test]
fn is_on_compares_the_chain_and_the_contract() {
    let row = sample(1);
    assert!(row.is_on(DEPLOYMENT));
    assert!(!row.is_on(Deployment {
        chain_id: 1,
        ..DEPLOYMENT
    }));
    assert!(!row.is_on(Deployment {
        payment_pool: Address::repeat_byte(0xDE),
        ..DEPLOYMENT
    }));
}

#[test]
fn memory_store_round_trip() -> anyhow::Result<()> {
    let store = MemoryBuyerPoolStore::new();
    let a = sample(1);
    let b = sample(2);
    store.record(&a)?;
    store.record(&b)?;
    anyhow::ensure!(store.len() == 2);
    let got = store
        .get_by_owner(DEPLOYMENT, a.owner)?
        .ok_or_else(|| anyhow::anyhow!("missing a"))?;
    anyhow::ensure!(got == a);
    Ok(())
}

#[test]
fn memory_store_record_overwrites_by_owner() -> anyhow::Result<()> {
    let store = MemoryBuyerPoolStore::new();
    let mut s = sample(1);
    store.record(&s)?;
    s.deposit = U256::from(99u64);
    store.record(&s)?;
    anyhow::ensure!(store.len() == 1, "same owner overwrites");
    let only = store
        .get_by_owner(DEPLOYMENT, s.owner)?
        .ok_or_else(|| anyhow::anyhow!("missing entry"))?;
    anyhow::ensure!(only.deposit == U256::from(99u64));
    Ok(())
}

#[test]
fn memory_store_forget_removes_entry() -> anyhow::Result<()> {
    let store = MemoryBuyerPoolStore::new();
    let s = sample(1);
    store.record(&s)?;
    store.forget(DEPLOYMENT, s.owner)?;
    anyhow::ensure!(store.is_empty());
    // Forgetting an unknown owner is a no-op.
    store.forget(
        DEPLOYMENT,
        address!("00000000000000000000000000000000000000ff"),
    )?;
    Ok(())
}

#[test]
fn advance_lane_accepts_monotonic_and_equal() -> anyhow::Result<()> {
    let mut s = BuyerPoolState::new(
        b256!("11111111111111111111111111111111111111111111111111111111111111ab"),
        DEPLOYMENT,
        address!("00000000000000000000000000000000000000a1"),
        address!("a0b86991c6218b36c1d19d4a2e9eb0ce3606eb48"),
        U256::ZERO,
    );
    let lane = LaneKey {
        pool_id: s.pool_id,
        signer: s.owner,
        provider: address!("00000000000000000000000000000000000000b1"),
    };
    // First advance from an untouched lane.
    s.advance_lane(lane, U256::from(1_000u64), U256::from(10u64))?;
    anyhow::ensure!(
        s.lane_progress(lane)
            == Some(BuyerLaneProgress {
                last_amount: U256::from(10u64),
                last_bytes: U256::from(1_000u64),
            })
    );
    // Equal totals are allowed (idempotent re-record).
    s.advance_lane(lane, U256::from(1_000u64), U256::from(10u64))?;
    // Strictly higher advances.
    s.advance_lane(lane, U256::from(2_000u64), U256::from(20u64))?;
    anyhow::ensure!(
        s.lane_progress(lane)
            .ok_or_else(|| anyhow::anyhow!("missing lane"))?
            .last_bytes
            == U256::from(2_000u64)
    );
    Ok(())
}

#[test]
fn advance_lane_rejects_regression_and_leaves_state_unchanged() -> anyhow::Result<()> {
    let mut base = sample(1);
    let lane = only_lane(&base);
    // `sample` already left this lane at (bytes 4_096, amount 1_234);
    // advance past that before probing the regression cases below.
    base.advance_lane(lane, U256::from(5_000u64), U256::from(5_000u64))?;

    let mut s = base.clone();
    let err = s
        .advance_lane(lane, U256::from(6_000u64), U256::from(4_000u64))
        .err()
        .ok_or_else(|| anyhow::anyhow!("expected an amount regression"))?;
    anyhow::ensure!(
        err == BuyerProgressError::Regressed {
            recorded: U256::from(5_000u64),
            got: U256::from(4_000u64),
        },
        "wrong error: {err:?}"
    );
    anyhow::ensure!(s == base, "rejected advance must not mutate state");
    Ok(())
}

/// The byte count is a statistic: a higher amount lands whatever bytes it
/// reports, and the lane keeps the larger count.
#[test]
fn a_lower_byte_count_never_refuses_a_payment() -> anyhow::Result<()> {
    let mut s = sample(1);
    let lane = only_lane(&s);
    s.advance_lane(lane, U256::from(5_000u64), U256::from(5_000u64))?;
    s.advance_lane(lane, U256::from(10u64), U256::from(6_000u64))?;
    anyhow::ensure!(
        s.lane_progress(lane)
            == Some(BuyerLaneProgress {
                last_amount: U256::from(6_000u64),
                last_bytes: U256::from(5_000u64),
            })
    );
    Ok(())
}

#[test]
fn forget_if_pool_only_deletes_matching_pool() -> anyhow::Result<()> {
    let store = MemoryBuyerPoolStore::new();
    let s = sample(1);
    store.record(&s)?;

    // Wrong pool id → no delete, row preserved.
    let deleted = store.forget_if_pool(
        DEPLOYMENT,
        s.owner,
        b256!("ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"),
    )?;
    anyhow::ensure!(!deleted, "mismatched pool must not delete");
    anyhow::ensure!(store.len() == 1, "row must survive a mismatched CAS");

    // Matching pool id → deletes.
    let deleted = store.forget_if_pool(DEPLOYMENT, s.owner, s.pool_id)?;
    anyhow::ensure!(deleted, "matching pool must delete");
    anyhow::ensure!(store.is_empty());

    // Unknown owner → false, no-op.
    anyhow::ensure!(!store.forget_if_pool(
        DEPLOYMENT,
        address!("00000000000000000000000000000000000000ff"),
        s.pool_id
    )?);
    Ok(())
}

#[test]
fn advance_progress_advances_committed_watermark() -> anyhow::Result<()> {
    let store = MemoryBuyerPoolStore::new();
    let s = BuyerPoolState::new(
        b256!("22222222222222222222222222222222222222222222222222222222222222ab"),
        DEPLOYMENT,
        address!("00000000000000000000000000000000000000a3"),
        address!("a0b86991c6218b36c1d19d4a2e9eb0ce3606eb48"),
        U256::from(10_000_000u64),
    );
    store.record(&s)?;
    let lane = LaneKey {
        pool_id: s.pool_id,
        signer: s.owner,
        provider: address!("00000000000000000000000000000000000000b3"),
    };

    let outcome = store.advance_progress(
        DEPLOYMENT,
        s.owner,
        s.pool_id,
        lane,
        BuyerLaneProgress {
            last_bytes: U256::from(3_000u64),
            last_amount: U256::from(30u64),
        },
        U256::ZERO,
    )?;
    anyhow::ensure!(outcome == AdvanceOutcome::Advanced, "got {outcome:?}");
    let stored = store
        .get_by_owner(DEPLOYMENT, s.owner)?
        .ok_or_else(|| anyhow::anyhow!("missing row"))?;
    let progress = stored
        .lane_progress(lane)
        .ok_or_else(|| anyhow::anyhow!("missing lane"))?;
    anyhow::ensure!(progress.last_bytes == U256::from(3_000u64));
    anyhow::ensure!(progress.last_amount == U256::from(30u64));
    Ok(())
}

#[test]
fn advance_progress_rejects_regression_without_writing() -> anyhow::Result<()> {
    let store = MemoryBuyerPoolStore::new();
    let mut s = sample(1);
    let lane = only_lane(&s);
    // `sample` already left this lane at (bytes 4_096, amount 1_234);
    // advance past that before probing the regression cases below.
    s.advance_lane(lane, U256::from(9_000u64), U256::from(9_000u64))?;
    store.record(&s)?;

    // An amount regression must surface through the wrapper as
    // `AdvanceOutcome::Regressed` — and must NOT touch the committed watermark.
    let outcome = store.advance_progress(
        DEPLOYMENT,
        s.owner,
        s.pool_id,
        lane,
        BuyerLaneProgress {
            last_bytes: U256::from(9_001u64),
            last_amount: U256::from(8_999u64),
        },
        U256::ZERO,
    )?;
    anyhow::ensure!(
        matches!(outcome, AdvanceOutcome::Regressed(_)),
        "expected a regression, got {outcome:?}"
    );
    let stored = store
        .get_by_owner(DEPLOYMENT, s.owner)?
        .ok_or_else(|| anyhow::anyhow!("missing row"))?;
    let progress = stored
        .lane_progress(lane)
        .ok_or_else(|| anyhow::anyhow!("missing lane"))?;
    anyhow::ensure!(
        progress.last_bytes == U256::from(9_000u64) && progress.last_amount == U256::from(9_000u64),
        "the committed watermark moved"
    );
    Ok(())
}

#[test]
fn advance_and_deposit_guard_on_pool_and_owner() -> anyhow::Result<()> {
    let store = MemoryBuyerPoolStore::new();
    let s = sample(1);
    let lane = only_lane(&s);
    store.record(&s)?;
    let other_pool = b256!("ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff");
    let unknown = address!("00000000000000000000000000000000000000ff");

    // Pool-id mismatch → stale, no write.
    anyhow::ensure!(
        store.advance_progress(
            DEPLOYMENT,
            s.owner,
            other_pool,
            lane,
            BuyerLaneProgress {
                last_bytes: U256::from(99u64),
                last_amount: U256::from(99u64)
            },
            U256::ZERO
        )? == AdvanceOutcome::PoolMismatch
    );
    anyhow::ensure!(
        store.add_deposit(DEPLOYMENT, s.owner, other_pool, U256::from(1u64))?
            == DepositOutcome::PoolMismatch
    );
    let stored = store
        .get_by_owner(DEPLOYMENT, s.owner)?
        .ok_or_else(|| anyhow::anyhow!("missing row"))?;
    anyhow::ensure!(stored == s, "mismatched calls must not mutate the row");

    // Unknown owner → UnknownPool, no write.
    anyhow::ensure!(
        store.advance_progress(
            DEPLOYMENT,
            unknown,
            s.pool_id,
            lane,
            BuyerLaneProgress {
                last_bytes: U256::from(1u64),
                last_amount: U256::from(1u64)
            },
            U256::ZERO
        )? == AdvanceOutcome::UnknownPool
    );
    anyhow::ensure!(
        store.add_deposit(DEPLOYMENT, unknown, s.pool_id, U256::from(1u64))?
            == DepositOutcome::UnknownPool
    );
    Ok(())
}

#[test]
fn add_deposit_accumulates_committed_deposit() -> anyhow::Result<()> {
    let store = MemoryBuyerPoolStore::new();
    let mut s = sample(1);
    s.deposit = U256::from(100u64);
    store.record(&s)?;

    let outcome = store.add_deposit(DEPLOYMENT, s.owner, s.pool_id, U256::from(40u64))?;
    anyhow::ensure!(
        outcome == DepositOutcome::Added(U256::from(140u64)),
        "got {outcome:?}"
    );
    let stored = store
        .get_by_owner(DEPLOYMENT, s.owner)?
        .ok_or_else(|| anyhow::anyhow!("missing row"))?;
    anyhow::ensure!(stored.deposit == U256::from(140u64));
    Ok(())
}

/// The in-memory store keeps delegate lanes with the redb table's rules: a
/// monotone advance, and a scan of one signer in one pool on
/// one deployment, ordered by provider. Delegate lanes touch no pool row.
#[test]
fn memory_store_delegate_lanes_match_the_table_rules() -> anyhow::Result<()> {
    let store = MemoryBuyerPoolStore::new();
    let lane = |provider: u8| LaneKey {
        pool_id: PoolId::repeat_byte(0x11),
        signer: Address::repeat_byte(0x22),
        provider: Address::repeat_byte(provider),
    };
    let at = |bytes: u64, amount: u64| BuyerLaneProgress {
        last_amount: U256::from(amount),
        last_bytes: U256::from(bytes),
    };
    let other = Deployment {
        chain_id: DEPLOYMENT.chain_id + 1,
        ..DEPLOYMENT
    };
    let foreign_signer = LaneKey {
        signer: Address::repeat_byte(0x23),
        ..lane(0x01)
    };

    for (deployment, key, n) in [
        (DEPLOYMENT, lane(0xfb), 2u64),
        (DEPLOYMENT, lane(0x0a), 1),
        (other, lane(0x0a), 4),
        (DEPLOYMENT, foreign_signer, 8),
    ] {
        let outcome = store.advance_delegate_progress(
            deployment,
            key,
            BuyerLaneProgress {
                last_amount: U256::from(n),
                last_bytes: U256::from(n),
            },
        )?;
        anyhow::ensure!(outcome == AdvanceOutcome::Advanced);
    }
    anyhow::ensure!(matches!(
        store.advance_delegate_progress(
            DEPLOYMENT,
            lane(0x0a),
            BuyerLaneProgress {
                last_amount: U256::ZERO,
                last_bytes: U256::from(9u64)
            }
        )?,
        AdvanceOutcome::Regressed(_)
    ));
    let lanes = store.delegate_lanes(DEPLOYMENT, PoolId::repeat_byte(0x11), lane(0).signer)?;
    anyhow::ensure!(
        lanes
            == vec![
                (lane(0x0a).provider, at(1, 1)),
                (lane(0xfb).provider, at(2, 2))
            ],
        "got {lanes:?}"
    );

    anyhow::ensure!(store.is_empty(), "delegate lanes wrote a pool row");
    Ok(())
}

/// Another data dir on the wallet, or a delegate, redeems on lanes this row
/// does not track. Their redemptions reach the row from chain: the pool spend
/// reads at least `totalRedeemed`, and the row's own lane counts once (#2468).
#[test]
fn reconcile_with_chain_counts_other_signers_redemptions_once() {
    let mut state = sample(1);
    let own = state.committed_amount();
    assert_eq!(own, U256::from(1_234u64));

    state.reconcile_with_chain(state.deposit, U256::from(5_000u64));
    assert_eq!(state.redeemed_elsewhere(), U256::from(5_000u64) - own);
    assert_eq!(state.pool_spend(), U256::from(5_000u64));

    // The chain redeemed less than the row's own lane: nothing else redeemed.
    let mut lagging = sample(2);
    lagging.reconcile_with_chain(lagging.deposit, U256::from(1_000u64));
    assert_eq!(lagging.redeemed_elsewhere(), U256::ZERO);
    assert_eq!(lagging.pool_spend(), own);
}

/// A top-up another data dir sent raises the row's deposit, and a later read
/// from a lagging RPC lowers neither the deposit nor the spend.
#[test]
fn reconcile_with_chain_never_moves_down() {
    let mut state = sample(1);
    state.reconcile_with_chain(U256::from(20_000_000u64), U256::from(5_000u64));
    assert_eq!(state.deposit, U256::from(20_000_000u64));
    state.reconcile_with_chain(U256::from(10_000_000u64), U256::ZERO);
    assert_eq!(state.deposit, U256::from(20_000_000u64));
    assert_eq!(state.pool_spend(), U256::from(5_000u64));
}

/// A lane that takes its paid amount over after a reconcile takes that share
/// out of the redeemed spend, so the pool spend still counts it once.
#[test]
fn a_lane_healed_after_a_reconcile_counts_once() -> Result<(), BuyerProgressError> {
    let mut state = BuyerPoolState::new(
        PoolId::repeat_byte(7),
        DEPLOYMENT,
        Address::repeat_byte(7),
        Address::repeat_byte(8),
        U256::from(10_000u64),
    );
    state.reconcile_with_chain(state.deposit, U256::from(3_000u64));
    let lane = LaneKey {
        pool_id: state.pool_id,
        signer: Address::repeat_byte(9),
        provider: Address::repeat_byte(0xb2),
    };
    let paid = U256::from(1_000u64);
    let totals = BuyerLaneProgress {
        last_bytes: U256::ZERO,
        last_amount: paid,
    };
    state.advance_held(lane, totals, paid)?;
    assert_eq!(state.redeemed_elsewhere(), U256::from(2_000u64));
    assert_eq!(state.pool_spend(), U256::from(3_000u64));
    Ok(())
}

/// A deposit beyond `u64::MAX` micro-USDC saturates rather than wrapping.
/// Unreachable for a real pool, but the narrowing must not silently report
/// a tiny deposit for a huge one.
#[test]
fn pools_response_saturates_oversized_deposit() {
    let pool = BuyerPoolState::new(
        PoolId::repeat_byte(0x01),
        DEPLOYMENT,
        Address::repeat_byte(0x11),
        Address::repeat_byte(0xcd),
        U256::MAX,
    );
    let resp = BuyerPoolsResponse::from(BuyerLoad {
        pools: vec![pool],
        skipped: Vec::new(),
    });
    assert_eq!(
        resp.pools.first().map(|p| p.deposit_micro_usdc),
        Some(u64::MAX)
    );
}

/// An empty `pools` beside a non-empty `skipped` is a real state and must
/// survive to the wire: the escrowed deposit behind an undecodable row is
/// exactly what an operator is looking for.
#[test]
fn pools_response_keeps_skipped_when_no_pool_decodes() {
    let resp = BuyerPoolsResponse::from(BuyerLoad {
        pools: Vec::new(),
        skipped: vec![PoolId::repeat_byte(0x44), PoolId::repeat_byte(0x22)],
    });
    assert!(resp.pools.is_empty());
    assert_eq!(
        resp.skipped,
        vec![
            format!("{:#x}", PoolId::repeat_byte(0x22)),
            format!("{:#x}", PoolId::repeat_byte(0x44)),
        ],
        "skipped ids sort for stable output"
    );
}

/// Every id this response carries must parse back as a `PoolId`.
///
/// The CLI matches these ids against the chain's own enumeration to decide
/// which pools the node tracks (`decdn pool list --all`). A spelling it
/// cannot parse means a pool the daemon is paying from renders as
/// untracked, which reads as a stranded deposit to recover. Nothing else
/// compares the two sides of this format, so it is pinned where the
/// spelling is produced.
#[test]
fn pools_response_ids_parse_back() {
    use std::str::FromStr as _;

    let tracked = PoolId::repeat_byte(0x01);
    let skipped = PoolId::repeat_byte(0x02);
    let resp = BuyerPoolsResponse::from(BuyerLoad {
        pools: vec![BuyerPoolState::new(
            tracked,
            DEPLOYMENT,
            Address::repeat_byte(0x11),
            Address::repeat_byte(0xcd),
            U256::from(1u64),
        )],
        skipped: vec![skipped],
    });

    let id = resp.pools.first().map_or_default(|p| p.pool_id.clone());
    assert_eq!(PoolId::from_str(&id).ok(), Some(tracked));
    let id = resp.skipped.first().cloned().unwrap_or_default();
    assert_eq!(PoolId::from_str(&id).ok(), Some(skipped));
}

/// Pools sort by id and lanes by `(signer, provider)`, whatever order the
/// store returned them in.
#[test]
fn pools_response_sorts_pools_and_lanes() {
    let mut low = sample(0x01);
    let first = only_lane(&low);
    let later = LaneKey {
        provider: Address::repeat_byte(0xff),
        ..first
    };
    let _ = low.advance_lane(later, U256::from(1u64), U256::from(1u64));
    let resp = BuyerPoolsResponse::from(BuyerLoad {
        pools: vec![sample(0x02), low],
        skipped: Vec::new(),
    });
    let ids: Vec<_> = resp.pools.iter().map(|p| p.pool_id.clone()).collect();
    assert_eq!(
        ids,
        vec![
            format!("{:#x}", sample(0x01).pool_id),
            format!("{:#x}", sample(0x02).pool_id)
        ]
    );
    let providers: Vec<_> = resp
        .pools
        .first()
        .map_or_default(|p| p.lanes.iter().map(|l| l.provider.clone()).collect());
    assert_eq!(
        providers,
        vec![first.provider.to_string(), later.provider.to_string()]
    );
}

/// `spent_micro_usdc` is the pool's whole spend as the row knows it: its own
/// lanes plus what other signers redeemed, so deposit less spent is the
/// headroom left for everyone sharing the pool.
#[test]
fn pools_response_reports_the_pool_spend() {
    let mut pool = sample(0x03);
    // The one lane has committed 1_234; chain says 5_000 was redeemed.
    pool.reconcile_with_chain(pool.deposit, U256::from(5_000u64));
    let resp = BuyerPoolsResponse::from(BuyerLoad {
        pools: vec![pool],
        skipped: Vec::new(),
    });
    assert_eq!(resp.pools.first().map(|p| p.spent_micro_usdc), Some(5_000));
}
