use super::*;
use alloy::primitives::Bytes;
use decdn_incentive::StoreError;

fn boot_retries(metrics: &Metrics) -> u64 {
    let text = metrics.encode().unwrap_or_default();
    text.lines()
        .find_map(|l| l.strip_prefix("decdn_chain_boot_read_retries_total "))
        .and_then(|v| v.parse().ok())
        .unwrap_or(u64::MAX)
}

/// A transient error on the `usdc()` self-check is retried, not fatal.
#[tokio::test(start_paused = true)]
async fn a_transient_usdc_self_check_error_is_retried() {
    use crate::chain_events::boot_retry::BOOT_CHAIN_RETRY_BUDGET;
    use alloy::providers::mock::Asserter;
    use alloy::sol_types::SolValue;

    let usdc = Address::repeat_byte(0x33);
    let asserter = Asserter::new();
    asserter.push_failure(alloy_json_rpc::ErrorPayload::internal_error());
    asserter.push_success(&alloy::primitives::Bytes::from(usdc.abi_encode()));
    let provider = alloy::providers::ProviderBuilder::new().connect_mocked_client(asserter);
    let metrics = Arc::new(Metrics::new());

    let got = usdc_self_check(
        &PaymentPool::new(Address::repeat_byte(0x11), provider),
        &BootRetry::new(BOOT_CHAIN_RETRY_BUDGET, Arc::clone(&metrics)),
    )
    .await;

    assert_eq!(got.ok(), Some(usdc));
    assert_eq!(boot_retries(&metrics), 1);
}

/// No contract at the configured address fails the self-check at once.
#[tokio::test(start_paused = true)]
async fn a_missing_payment_pool_fails_the_self_check_at_once() {
    use crate::chain_events::boot_retry::BOOT_CHAIN_RETRY_BUDGET;
    use alloy::providers::mock::Asserter;

    let asserter = Asserter::new();
    asserter.push_success(&alloy::primitives::Bytes::new());
    let provider = alloy::providers::ProviderBuilder::new().connect_mocked_client(asserter);
    let metrics = Arc::new(Metrics::new());
    let start = tokio::time::Instant::now();

    let err = usdc_self_check(
        &PaymentPool::new(Address::repeat_byte(0x11), provider),
        &BootRetry::new(BOOT_CHAIN_RETRY_BUDGET, Arc::clone(&metrics)),
    )
    .await
    .err()
    .map_or_default(|e| format!("{e:#}"));

    assert!(err.contains("not retried"), "{err}");
    assert_eq!(boot_retries(&metrics), 0);
    assert_eq!(start.elapsed(), Duration::ZERO);
}

fn status(remaining: u64, lifecycle: Lifecycle) -> PoolStatus {
    PoolStatus {
        owner: Address::from([1u8; 20]),
        remaining: U256::from(remaining),
        lifecycle,
    }
}

#[test]
fn unknown_pool_fails_open() {
    assert!(pool_is_redeemable(None, 1_000));
}

fn pool(owner: Address, status: PaymentPool::Status, deadline: u64) -> PaymentPool::Pool {
    PaymentPool::Pool {
        owner,
        status,
        disputeDeadline: deadline,
        deposit: 1_000,
        totalRedeemed: 0,
    }
}

#[test]
fn resolved_lifecycle_open_pool_is_servable() {
    let p = pool(Address::from([7u8; 20]), PaymentPool::Status::Open, 0);
    assert_eq!(resolved_lifecycle(&p), Some(Lifecycle::Open));
}

#[test]
fn resolved_lifecycle_closing_pool_carries_its_deadline() {
    let p = pool(
        Address::from([7u8; 20]),
        PaymentPool::Status::Closing,
        1_900_000_000,
    );
    assert_eq!(
        resolved_lifecycle(&p),
        Some(Lifecycle::Closing {
            deadline: 1_900_000_000
        })
    );
}

/// An instant `age` in the past, for the freshness gate.
fn aged(age: Duration) -> Instant {
    Instant::now().checked_sub(age).unwrap_or_else(Instant::now)
}

/// An instant past the fault window but inside the verdict window.
fn between_windows() -> Instant {
    aged(RESOLVE_FAULT_TTL + Duration::from_secs(1))
}

/// An instant past both windows.
fn stale_instant() -> Instant {
    aged(RESOLVE_VERDICT_TTL + Duration::from_secs(1))
}

#[test]
fn negative_cache_hit_only_for_a_fresh_entry() {
    let mut cache = HashMap::new();
    let id = B256::repeat_byte(0x33);
    assert_eq!(
        negative_cache_hit(&cache, id),
        None,
        "an absent id is not a hit"
    );
    for reason in [NegativeReason::Verdict, NegativeReason::Fault] {
        remember_negative(&mut cache, id, reason);
        assert_eq!(
            negative_cache_hit(&cache, id),
            Some(reason),
            "a just-recorded id is a hit that names its reason"
        );
        cache.insert(id, (reason, stale_instant()));
        assert_eq!(
            negative_cache_hit(&cache, id),
            None,
            "an entry past its window is re-checked, not suppressed"
        );
    }
}

/// A fault lapses long before a verdict: an entry of the same age suppresses
/// a repeat `getPool` as a verdict but not as a fault.
#[test]
fn negative_cache_fault_lapses_before_a_verdict() {
    let mut cache = HashMap::new();
    let id = B256::repeat_byte(0x34);
    cache.insert(id, (NegativeReason::Fault, between_windows()));
    assert_eq!(
        negative_cache_hit(&cache, id),
        None,
        "a fault past its short window is re-checked"
    );
    cache.insert(id, (NegativeReason::Verdict, between_windows()));
    assert_eq!(
        negative_cache_hit(&cache, id),
        Some(NegativeReason::Verdict),
        "a verdict of the same age still suppresses"
    );
}

#[test]
fn remember_negative_prunes_expired_entries_at_the_cap() {
    let mut cache = HashMap::new();
    // Fill to the cap with stale entries, then record one more: the insert
    // prunes the expired ones instead of growing past the cap.
    for i in 0..RESOLVE_NEGATIVE_CACHE_MAX {
        let id = B256::from(U256::from(i).to_be_bytes::<32>());
        cache.insert(id, (NegativeReason::Verdict, stale_instant()));
    }
    assert_eq!(cache.len(), RESOLVE_NEGATIVE_CACHE_MAX);
    remember_negative(&mut cache, B256::repeat_byte(0xff), NegativeReason::Verdict);
    assert_eq!(
        cache.len(),
        1,
        "the cap-prune drops every expired entry, leaving only the fresh insert"
    );
}

/// The cap-prune applies each entry's own window: a fault past its short
/// window goes, a verdict of the same age stays.
#[test]
fn remember_negative_prunes_each_entry_by_its_reason() {
    let mut cache = HashMap::new();
    let mut verdicts = 0;
    for i in 0..RESOLVE_NEGATIVE_CACHE_MAX {
        let id = B256::from(U256::from(i).to_be_bytes::<32>());
        let reason = if i % 2 == 0 {
            verdicts += 1;
            NegativeReason::Verdict
        } else {
            NegativeReason::Fault
        };
        cache.insert(id, (reason, between_windows()));
    }
    remember_negative(&mut cache, B256::repeat_byte(0xff), NegativeReason::Fault);
    assert_eq!(
        cache.len(),
        verdicts + 1,
        "the prune keeps every in-window verdict and drops every lapsed fault"
    );
    assert!(
        cache
            .values()
            .filter(|(_, at)| at.elapsed() >= RESOLVE_FAULT_TTL)
            .all(|(reason, _)| *reason == NegativeReason::Verdict),
        "no lapsed fault survives the prune"
    );
}

/// A cache full of in-window entries skips a new insert rather than grow
/// past the cap; an existing entry is still refreshed.
#[test]
fn remember_negative_skips_the_insert_when_full_of_fresh_entries() {
    let mut cache = HashMap::new();
    for i in 0..RESOLVE_NEGATIVE_CACHE_MAX {
        let id = B256::from(U256::from(i).to_be_bytes::<32>());
        remember_negative(&mut cache, id, NegativeReason::Verdict);
    }
    let newcomer = B256::repeat_byte(0xff);
    remember_negative(&mut cache, newcomer, NegativeReason::Fault);
    assert_eq!(
        cache.len(),
        RESOLVE_NEGATIVE_CACHE_MAX,
        "the map stays at the cap"
    );
    assert_eq!(
        negative_cache_hit(&cache, newcomer),
        None,
        "the newcomer is not cached"
    );

    let resident = B256::from(U256::from(0u8).to_be_bytes::<32>());
    remember_negative(&mut cache, resident, NegativeReason::Fault);
    assert_eq!(
        negative_cache_hit(&cache, resident),
        Some(NegativeReason::Fault),
        "a resident entry is still overwritten"
    );
}

#[test]
fn resolved_lifecycle_skips_zero_owner_and_closed() {
    // A nonexistent pool (zero owner) and a reclaimed (Closed) pool both seed
    // nothing — the serve gate stays fail-open None rather than register a lane
    // against funds that cannot be redeemed.
    let no_owner = pool(Address::ZERO, PaymentPool::Status::Open, 0);
    assert_eq!(resolved_lifecycle(&no_owner), None);
    let closed = pool(Address::from([7u8; 20]), PaymentPool::Status::Closed, 0);
    assert_eq!(resolved_lifecycle(&closed), None);
}

/// The ABI-encoded `getPoolsByIds` answer of a one-pool batch.
fn pools_answer(pool: PaymentPool::Pool) -> Bytes {
    pools_answers(&[pool])
}

/// The ABI-encoded `getPoolsByIds` answer of a batch of `pools`.
fn pools_answers(pools: &[PaymentPool::Pool]) -> Bytes {
    use alloy::sol_types::SolCall;
    Bytes::from(PaymentPool::getPoolsByIdsCall::abi_encode_returns(
        &pools.to_vec(),
    ))
}

/// A mocked provider whose `eth_call` queue returns one admit batch that
/// reads `response`.
fn mocked_getpool_view(
    response: Option<PaymentPool::Pool>,
) -> (
    ResolvingPoolView<impl Provider + Clone + 'static>,
    PoolProjection,
    alloy::providers::mock::Asserter,
) {
    use alloy::providers::ProviderBuilder;
    use alloy::providers::mock::Asserter;

    let asserter = Asserter::new();
    if let Some(pool) = response {
        asserter.push_success(&pools_answer(pool));
    }
    let provider = ProviderBuilder::new().connect_mocked_client(asserter.clone());
    let contract = PaymentPool::new(Address::ZERO, provider);
    let projection = PoolProjection::new();
    let view = ResolvingPoolView::new(contract, projection.clone(), Arc::new(Metrics::new()));
    (view, projection, asserter)
}

/// A client handler over `store` for the pool the redeemer tests settle, with
/// the directory of its cache.
async fn handler_over(
    store: &Arc<dyn PoolStateStore>,
    metrics: &Arc<Metrics>,
) -> Result<(Arc<ClientHandler>, tempfile::TempDir)> {
    let dir = tempfile::tempdir()?;
    let domain = alloy::sol_types::eip712_domain! { name: "t", version: "1", };
    let deps = crate::handlers::client::ClientHandlerDeps::new(
        iroh::SecretKey::generate().public(),
        Arc::clone(metrics),
        Arc::new(crate::dispatch::ConnectionLimiter::new(
            &decdn_common::config::ResolvedSecurity::default(),
            Arc::clone(metrics),
        )),
        decdn_cache::CacheEngine::open(dir.path(), Vec::new(), 16).await?,
        Arc::new(alloy::signers::local::PrivateKeySigner::random()),
        domain.clone(),
        domain,
        crate::handlers::client::PoolRoute::new(test_deployment(), Arc::clone(store)),
        1,
        16,
        U256::ZERO,
        crate::load_shed::LoadShedController::from_config(
            &decdn_common::config::ResolvedLoadShed {
                policy: decdn_common::config::LoadShedPolicyKind::AlwaysAdmit,
                ..Default::default()
            },
        ),
    );
    Ok((Arc::new(ClientHandler::new(deps)?), dir))
}

/// The first byte of each lane's signer in `store`, in order.
fn stored_signers(store: &dyn PoolStateStore) -> Result<Vec<u8>> {
    let mut signers: Vec<u8> = store
        .load_all()?
        .iter()
        .filter_map(|lane| lane.signer.first().copied())
        .collect();
    signers.sort_unstable();
    Ok(signers)
}

/// The dust lanes of a sweep are the idle lanes of this node that owe more than
/// zero and less than the idle floor, with no recorded redemption.
#[test]
fn dust_lanes_are_idle_unredeemed_and_below_the_idle_floor() {
    let floor = 100;
    let active = owed_lane(5, 10);
    let mut partly_redeemed = owed_lane(6, 10);
    partly_redeemed.paid_cumulative = U256::from(3u64);
    let mut of_another_node = owed_lane(7, 10);
    of_another_node.provider = Address::repeat_byte(0x99);
    let states = [
        owed_lane(1, 0),
        owed_lane(2, 1),
        owed_lane(3, floor - 1),
        owed_lane(4, floor),
        active.clone(),
        partly_redeemed,
        of_another_node,
    ];
    let dust = dust_lanes(
        &states,
        &PaidWatermarks::default(),
        Address::from([20u8; 20]),
        U256::from(floor),
        |key| *key != active.key(),
    );
    let found: Vec<Address> = dust.iter().map(|lane| lane.key.signer).collect();
    assert_eq!(found, [2u8, 3].map(Address::repeat_byte));
}

/// The dust lane of `state` as a sweep loads it.
fn swept(state: &LaneState) -> DustLane {
    DustLane {
        key: state.key(),
        owed: state.owed(),
        expiry: state.expiry,
    }
}

/// Trim `dust` to `keep` lanes over an idle floor of 100, with pool 1 open and
/// pool 2 drained.
async fn trim_to(
    keep: usize,
    dust: Vec<DustLane>,
    handler: &Arc<ClientHandler>,
    store: &dyn PoolStateStore,
    rejected: &RejectedClaims,
    metrics: &Metrics,
) {
    let pools = open_pools();
    pools.record_read(
        PoolId::from([2u8; 32]),
        PoolStatus {
            owner: Address::from([1u8; 20]),
            remaining: U256::ZERO,
            lifecycle: Lifecycle::Open,
        },
    );
    let cap = DustCap {
        handler: Arc::downgrade(handler),
        keep,
    };
    cap.trim(
        test_deployment(),
        dust,
        U256::from(100u64),
        store,
        &PaidWatermarks::default(),
        &pools,
        rejected,
        metrics,
    )
    .await;
}

/// #3277: the cap first drops the claims the node cannot collect, though they
/// are the highest: one on an expired capability, one on a drained pool, and one
/// the pool refused. It then drops the lowest claim. At the cap it drops
/// nothing.
#[tokio::test]
async fn the_dust_cap_drops_uncollectable_claims_then_the_lowest() -> Result<()> {
    let metrics = Arc::new(Metrics::new());
    let store: Arc<dyn PoolStateStore> = Arc::new(decdn_incentive::MemoryPoolStateStore::new());
    let mut expired = owed_lane(4, 70);
    expired.expiry = 1;
    let mut drained = owed_lane(5, 80);
    drained.pool_id = PoolId::from([2u8; 32]);
    let refused = owed_lane(6, 90);
    let lanes = [
        owed_lane(1, 20),
        owed_lane(2, 10),
        owed_lane(3, 30),
        expired,
        drained,
        refused.clone(),
    ];
    for lane in &lanes {
        store.record(lane)?;
    }
    let (handler, _dir) = handler_over(&store, &metrics).await?;
    let rejected = RejectedClaims::default();
    rejected.hold(refused.key(), refused.owed());

    let dust = || lanes.iter().map(swept).collect();
    trim_to(6, dust(), &handler, store.as_ref(), &rejected, &metrics).await;
    assert_eq!(stored_signers(store.as_ref())?, [1, 2, 3, 4, 5, 6]);

    trim_to(3, dust(), &handler, store.as_ref(), &rejected, &metrics).await;
    assert_eq!(stored_signers(store.as_ref())?, [1, 2, 3]);
    assert!(
        !rejected.holds(&refused.key(), refused.owed()),
        "a dropped lane leaves no held claim behind"
    );

    trim_to(2, dust(), &handler, store.as_ref(), &rejected, &metrics).await;
    assert_eq!(stored_signers(store.as_ref())?, [1, 3]);
    ensure_metric_lines(
        &metrics,
        &["decdn_lanes_dropped_dust_total 4", "decdn_lanes_open 2"],
    )
}

/// The refresh drops a dead lane whatever it owes, and counts it as dead. A lane
/// of a closed pool goes too, and is not counted as dead.
#[tokio::test]
async fn a_drain_drops_and_counts_a_dead_lane() -> Result<()> {
    let metrics = Arc::new(Metrics::new());
    let store: Arc<dyn PoolStateStore> = Arc::new(decdn_incentive::MemoryPoolStateStore::new());
    let dead = owed_lane(1, 1_000_000);
    let mut on_closed_pool = owed_lane(2, 20);
    on_closed_pool.pool_id = PoolId::from([2u8; 32]);
    let live = owed_lane(3, 30);
    for lane in [&dead, &on_closed_pool, &live] {
        store.record(lane)?;
    }
    let (handler, _dir) = handler_over(&store, &metrics).await?;
    let rejected = RejectedClaims::default();
    rejected.hold(dead.key(), U256::MAX);
    let closed = ClosedPools {
        deployment: test_deployment(),
        self_address: dead.provider,
        handler,
        store: Arc::clone(&store),
        paid: PaidWatermarks::default(),
        rejected,
        metrics: Arc::clone(&metrics),
    };

    closed.forget(on_closed_pool.pool_id).await;
    closed.drain(&PoolProjection::new()).await;

    assert_eq!(stored_signers(store.as_ref())?, [3]);
    ensure_metric_lines(
        &metrics,
        &["decdn_lanes_dropped_dead_total 1", "decdn_lanes_open 1"],
    )
}

/// The cap does not count a lane the sweep redeemed, in part or in full. It
/// keeps a lane whose claim grew since the sweep, and drops the next lowest in
/// its place.
#[tokio::test]
async fn the_dust_cap_keeps_lanes_that_were_redeemed_or_paid_since_the_sweep() -> Result<()> {
    let metrics = Arc::new(Metrics::new());
    let store: Arc<dyn PoolStateStore> = Arc::new(decdn_incentive::MemoryPoolStateStore::new());
    let lanes = [
        owed_lane(1, 10),
        owed_lane(2, 20),
        owed_lane(3, 30),
        owed_lane(4, 40),
    ];
    for lane in &lanes {
        store.record(lane)?;
    }
    let (handler, _dir) = handler_over(&store, &metrics).await?;
    let [redeemed, grown, lower, higher] = lanes;
    store.set_paid_cumulative(redeemed.key(), U256::from(3u64))?;
    let mut grown = swept(&grown);
    grown.owed = U256::from(15u64);
    let dust = vec![swept(&redeemed), grown, swept(&lower), swept(&higher)];

    let rejected = RejectedClaims::default();
    trim_to(2, dust, &handler, store.as_ref(), &rejected, &metrics).await;
    assert_eq!(stored_signers(store.as_ref())?, [1, 2, 4]);
    Ok(())
}

/// A clean sweep trims the dust lanes it loaded to the cap. A lane that is still
/// active is no dust, though it owes the least.
#[tokio::test]
async fn a_clean_sweep_trims_the_dust_lanes() -> Result<()> {
    let metrics = Arc::new(Metrics::new());
    let store: Arc<dyn PoolStateStore> = Arc::new(decdn_incentive::MemoryPoolStateStore::new());
    let active = owed_lane(1, 5);
    for lane in [
        &active,
        &owed_lane(2, 10),
        &owed_lane(3, 20),
        &owed_lane(4, 30),
    ] {
        store.record(lane)?;
    }
    let (handler, _dir) = handler_over(&store, &metrics).await?;
    let (contract, _asserter) = mocked_getwatermarks_pool(&[]);
    let (tx, handle) = spawn_redeemer_capped(
        contract,
        Arc::clone(&store),
        RedeemFloors::new(U256::from(1_000u64), U256::from(100u64)),
        LaneActivity {
            clock: LaneActivityClock::with_stamped_lanes(&[LaneId {
                deployment: test_deployment(),
                key: active.key(),
            }]),
            deployment: test_deployment(),
            idle_secs: 3_600,
        },
        Duration::from_secs(1),
        Arc::clone(&metrics),
        DustCap {
            handler: Arc::downgrade(&handler),
            keep: 1,
        },
    );

    await_metric_line(&metrics, "decdn_lanes_dropped_dust_total 2").await?;
    drop(tx);
    handle.await?;
    assert_eq!(stored_signers(store.as_ref())?, [1, 4]);
    Ok(())
}

/// A sweep that hits a chain fault drops no dust lane: a claim in a chunk that
/// did not land may still redeem.
#[tokio::test]
async fn a_faulted_sweep_trims_no_dust_lane() -> Result<()> {
    let metrics = Arc::new(Metrics::new());
    let store: Arc<dyn PoolStateStore> = Arc::new(decdn_incentive::MemoryPoolStateStore::new());
    // Together the lanes clear the chunk floor, so each sweep reads the chain.
    for lane in [owed_lane(1, 60), owed_lane(2, 70)] {
        store.record(&lane)?;
    }
    let (handler, _dir) = handler_over(&store, &metrics).await?;
    // Nothing queued: every read fails.
    let (contract, _asserter) = mocked_getwatermarks_pool(&[]);
    let (tx, handle) = spawn_redeemer_capped(
        contract,
        Arc::clone(&store),
        RedeemFloors::new(U256::from(100u64), U256::from(100u64)),
        no_activity(3_600),
        Duration::from_secs(1),
        Arc::clone(&metrics),
        DustCap {
            handler: Arc::downgrade(&handler),
            keep: 0,
        },
    );

    // The second failed read follows the end of the first sweep.
    await_metric_line(&metrics, "decdn_redemption_reconcile_failures_total 2").await?;
    drop(tx);
    handle.await?;
    assert_eq!(stored_signers(store.as_ref())?, [1, 2]);
    ensure_metric_lines(&metrics, &["decdn_lanes_dropped_dust_total 0"])
}

/// Admit path (i): a pool the projection has not observed triggers ONE
/// `getPool`; a solvent pool is folded into the projection and admitted. A
/// second request is a projection hit and issues no further `getPool`.
#[tokio::test]
async fn resolving_status_does_getpool_on_miss_and_admits_solvent_pool() -> Result<()> {
    use crate::pool_view::PoolView;

    let owner = Address::from([7u8; 20]);
    let (view, projection, asserter) =
        mocked_getpool_view(Some(pool(owner, PaymentPool::Status::Open, 0)));
    let pool_id = B256::repeat_byte(0x44);

    let status = view
        .status(pool_id, ReadPriority::Other)
        .await
        .ok_or_else(|| anyhow::anyhow!("a solvent unknown pool must admit via getPool"))?;
    assert_eq!(status.owner, owner);
    // `pool()` seeds deposit 1000, totalRedeemed 0.
    assert_eq!(status.remaining, U256::from(1_000u64));
    assert!(
        projection.snapshot(pool_id).is_some(),
        "the resolved pool is folded into the projection"
    );
    assert_eq!(
        asserter.read_q().len(),
        0,
        "exactly one getPool was consumed"
    );

    // Admit path (iii): the second request hits the projection — no getPool.
    // The queue is empty, so any second eth_call would error and yield None;
    // a Some result therefore proves the projection served it.
    let again = view
        .status(pool_id, ReadPriority::Other)
        .await
        .ok_or_else(|| anyhow::anyhow!("a confirmed pool stays admitted from the projection"))?;
    assert_eq!(again.owner, owner);
    Ok(())
}

/// The admit-path seed counts the pool's on-chain `totalRedeemed`: a pool
/// drained before a restart reads as drained at its first admission.
#[tokio::test]
async fn resolving_status_counts_onchain_redemptions() -> Result<()> {
    use crate::pool_view::PoolView;

    let owner = Address::from([7u8; 20]);
    let drained = PaymentPool::Pool {
        totalRedeemed: 1_000,
        ..pool(owner, PaymentPool::Status::Open, 0)
    };
    let (view, projection, _asserter) = mocked_getpool_view(Some(drained));
    let pool_id = B256::repeat_byte(0x45);

    let status = view
        .status(pool_id, ReadPriority::Other)
        .await
        .ok_or_else(|| anyhow::anyhow!("a live pool resolves"))?;
    assert_eq!(status.remaining, U256::ZERO);
    assert!(projection.fresh(pool_id).is_some());
    Ok(())
}

/// A held `getPool` read of an `Open` pool.
fn seed(deposit: u64, total_redeemed: u64) -> PoolStatus {
    PoolStatus {
        owner: Address::from([1u8; 20]),
        remaining: U256::from(deposit.saturating_sub(total_redeemed)),
        lifecycle: Lifecycle::Open,
    }
}

/// A mocked `PaymentPool` whose RPC answers come from the returned queue.
fn mocked_contract() -> (
    PaymentPool::PaymentPoolInstance<impl Provider + Clone + 'static>,
    alloy::providers::mock::Asserter,
) {
    use alloy::providers::ProviderBuilder;
    use alloy::providers::mock::Asserter;

    let asserter = Asserter::new();
    let provider = ProviderBuilder::new().connect_mocked_client(asserter.clone());
    (PaymentPool::new(Address::ZERO, provider), asserter)
}

/// `read_pools` holds a servable pool's read, drops and queues a `Closed` one
/// for lane cleanup, and drops an absent one.
#[tokio::test]
async fn read_pools_records_each_answer() {
    let owner = Address::from([7u8; 20]);
    let (open, closed, absent) = (
        B256::repeat_byte(0x46),
        B256::repeat_byte(0x49),
        B256::repeat_byte(0x4b),
    );
    let projection = PoolProjection::new();
    projection.record_read(absent, seed(1_000, 0));
    let (contract, asserter) = mocked_contract();
    asserter.push_success(&pools_answers(&[
        PaymentPool::Pool {
            totalRedeemed: 700,
            ..pool(owner, PaymentPool::Status::Open, 0)
        },
        pool(owner, PaymentPool::Status::Closed, 0),
        pool(Address::ZERO, PaymentPool::Status::Open, 0),
    ]));
    assert!(!read_pools(&contract, &[open, closed, absent], &projection).await);
    assert_eq!(
        projection.snapshot(open).map(|s| s.remaining),
        Some(U256::from(300u64))
    );
    assert!(projection.snapshot(closed).is_none());
    assert!(projection.snapshot(absent).is_none());
    assert_eq!(projection.take_closed(), vec![closed]);
}

/// `read_pools` sends one call for each [`WATERMARK_READ_BATCH_MAX`] pools, and
/// each pool gets its own answer whatever call carried it.
#[tokio::test]
async fn read_pools_sends_one_call_for_each_full_batch() {
    let owner = Address::from([7u8; 20]);
    let pools: Vec<PoolId> = (0..=WATERMARK_READ_BATCH_MAX)
        .map(|i| B256::from(U256::from(i)))
        .collect();
    let answer = |i: usize| PaymentPool::Pool {
        deposit: i as u64 + 1,
        ..pool(owner, PaymentPool::Status::Open, 0)
    };
    let projection = PoolProjection::new();
    let (contract, asserter) = mocked_contract();
    let full: Vec<_> = (0..WATERMARK_READ_BATCH_MAX).map(answer).collect();
    asserter.push_success(&pools_answers(&full));
    asserter.push_success(&pools_answers(&[answer(WATERMARK_READ_BATCH_MAX)]));
    assert!(!read_pools(&contract, &pools, &projection).await);
    assert!(asserter.read_q().is_empty(), "two calls");
    for (i, pool_id) in pools.iter().enumerate() {
        assert_eq!(
            projection.snapshot(*pool_id).map(|s| s.remaining),
            Some(U256::from(i as u64 + 1)),
            "pool {i}"
        );
    }
}

/// An answer with fewer pools than were asked for says nothing about which
/// pool each entry is, so it is a fault and records none of them.
#[tokio::test]
async fn read_pools_takes_a_short_answer_as_a_fault() {
    let (first, second) = (B256::repeat_byte(0x4c), B256::repeat_byte(0x4d));
    let projection = PoolProjection::new();
    let (contract, asserter) = mocked_contract();
    asserter.push_success(&pools_answer(pool(
        Address::from([7u8; 20]),
        PaymentPool::Status::Open,
        0,
    )));
    assert!(read_pools(&contract, &[first, second], &projection).await);
    assert!(projection.snapshot(first).is_none());
    assert!(projection.snapshot(second).is_none());
}

/// A faulted read reports the fault and keeps the held read.
#[tokio::test]
async fn read_pools_keeps_the_held_read_on_a_fault() {
    let pool_id = B256::repeat_byte(0x47);
    let projection = PoolProjection::new();
    projection.record_read(pool_id, seed(1_000, 0));
    let (contract, asserter) = mocked_contract();
    asserter.push_failure(alloy_json_rpc::ErrorPayload::internal_error());
    assert!(read_pools(&contract, &[pool_id], &projection).await);
    assert!(projection.snapshot(pool_id).is_some());
}

/// The live refresh reads `getPoolsByIds` and `getAuthorizations` for the live pools
/// and signers only, and drops the old reads of pools with no live lane.
#[tokio::test(start_paused = true)]
async fn refresh_live_reads_only_live_pools_and_drops_idle_reads() {
    use alloy::sol_types::SolCall;

    let (live, idle) = (B256::repeat_byte(0x70), B256::repeat_byte(0x71));
    let signer = Address::from([0xa1; 20]);
    let (view, projection, asserter) = mocked_getpool_view(None);
    projection.record_read(idle, seed(1_000, 0));
    tokio::time::advance(POOL_REFRESH_INTERVAL).await;
    asserter.push_success(&pools_answer(pool(
        Address::from([7u8; 20]),
        PaymentPool::Status::Open,
        0,
    )));
    asserter.push_success(&Bytes::from(
        PaymentPool::getAuthorizationsCall::abi_encode_returns(&vec![PaymentPool::Authorization {
            cap: 10,
            expiry: u64::MAX,
            spent: 4,
        }]),
    ));
    view.refresh_live(&HashMap::from([(live, HashSet::from([signer]))]))
        .await;
    assert!(
        asserter.read_q().is_empty(),
        "one getPoolsByIds, one getAuthorizations"
    );
    assert!(projection.fresh(live).is_some());
    assert!(
        projection.snapshot(idle).is_none(),
        "an idle old read is dropped"
    );
    assert_eq!(
        crate::pool_view::PoolView::signer_spent_cached(&view, live, signer).await,
        Some(4)
    );
}

/// With no live lane the refresh makes no RPC.
#[tokio::test]
async fn refresh_live_with_nothing_live_reads_nothing() {
    let (view, _projection, _asserter) = mocked_getpool_view(None);
    // Nothing queued: a read would fail the test loudly.
    view.refresh_live(&HashMap::new()).await;
}

/// Admission answers from a held read only while it is younger than the
/// refresh interval; an older one is read again.
#[tokio::test(start_paused = true)]
async fn admission_rereads_a_read_older_than_the_refresh_interval() -> Result<()> {
    use crate::pool_view::PoolView;

    let owner = Address::from([7u8; 20]);
    let (view, _projection, asserter) =
        mocked_getpool_view(Some(pool(owner, PaymentPool::Status::Open, 0)));
    let pool_id = B256::repeat_byte(0x72);
    view.status(pool_id, ReadPriority::Other)
        .await
        .ok_or_else(|| anyhow::anyhow!("first read admits"))?;
    view.status(pool_id, ReadPriority::Other)
        .await
        .ok_or_else(|| anyhow::anyhow!("a fresh read answers"))?;
    tokio::time::advance(POOL_REFRESH_INTERVAL).await;
    asserter.push_success(&pools_answer(PaymentPool::Pool {
        totalRedeemed: 1_000,
        ..pool(owner, PaymentPool::Status::Open, 0)
    }));
    let status = view
        .status(pool_id, ReadPriority::Other)
        .await
        .ok_or_else(|| anyhow::anyhow!("re-read admits"))?;
    assert_eq!(status.remaining, U256::ZERO, "the re-read sees the drain");
    assert!(asserter.read_q().is_empty());
    Ok(())
}

/// Admit path (ii, verdict): an absent (`owner == 0`) or `Closed` pool the
/// `getPool` returns is refused (`None`), never folded, and negative-cached as
/// a `Verdict`. The entry still suppresses a repeat `getPool` past the fault
/// window: a queued live answer is left unread and the pool stays refused.
#[tokio::test]
async fn resolving_status_refuses_absent_pool_and_caches_negative() -> Result<()> {
    use crate::pool_view::PoolView;

    let owner = Address::from([7u8; 20]);
    for (case, dead) in [
        ("absent", pool(Address::ZERO, PaymentPool::Status::Open, 0)),
        ("closed", pool(owner, PaymentPool::Status::Closed, 0)),
    ] {
        let (view, projection, asserter) = mocked_getpool_view(Some(dead));
        let pool_id = B256::repeat_byte(0x55);

        assert!(
            view.status(pool_id, ReadPriority::Other).await.is_none(),
            "{case}: refused"
        );
        assert!(
            projection.snapshot(pool_id).is_none(),
            "{case}: never folded into the projection"
        );
        let reason = view
            .negative
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&pool_id)
            .map(|(reason, _)| *reason);
        assert_eq!(reason, Some(NegativeReason::Verdict), "{case}: a verdict");

        // Age the entry past the fault window and queue a live answer: a
        // verdict still suppresses, so the answer is never read.
        view.negative
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(pool_id, (NegativeReason::Verdict, between_windows()));
        asserter.push_success(&pools_answer(pool(owner, PaymentPool::Status::Open, 0)));
        assert!(
            view.status(pool_id, ReadPriority::Other).await.is_none(),
            "{case}: still refused"
        );
        assert_eq!(asserter.read_q().len(), 1, "{case}: no second getPool");
    }
    Ok(())
}

/// Admit path (ii, fault): a `getPool` RPC error refuses the pool (`None`) and
/// negative-caches it as a `Fault`, so a re-request flood inside
/// `RESOLVE_FAULT_TTL` cannot storm `getPool`.
#[tokio::test]
async fn resolving_status_refuses_on_getpool_error_and_caches_negative() -> Result<()> {
    use crate::pool_view::PoolView;

    // No response queued: the mocked eth_call errors.
    let (view, projection, _asserter) = mocked_getpool_view(None);
    let pool_id = B256::repeat_byte(0x66);

    assert!(
        view.status(pool_id, ReadPriority::Other).await.is_none(),
        "a getPool fault refuses the pool"
    );
    assert!(projection.snapshot(pool_id).is_none());
    let reason = view
        .negative
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(&pool_id)
        .map(|(reason, _)| *reason);
    assert_eq!(
        reason,
        Some(NegativeReason::Fault),
        "an RPC error is negative-cached as a fault"
    );
    Ok(())
}

/// A live pool refused on a fault is admitted once the fault window lapses
/// and the RPC answers: the re-read folds it and drops the negative entry.
#[tokio::test]
async fn resolving_status_admits_a_faulted_pool_after_the_rpc_recovers() -> Result<()> {
    use crate::pool_view::PoolView;

    let (view, projection, asserter) = mocked_getpool_view(None);
    let pool_id = B256::repeat_byte(0x67);
    let owner = Address::from([9u8; 20]);
    assert!(
        view.status(pool_id, ReadPriority::Other).await.is_none(),
        "the fault refuses"
    );

    view.negative
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(pool_id, (NegativeReason::Fault, between_windows()));
    asserter.push_success(&pools_answer(pool(owner, PaymentPool::Status::Open, 0)));
    assert!(
        view.status(pool_id, ReadPriority::Other).await.is_some(),
        "the re-read admits"
    );
    assert_eq!(
        projection.snapshot(pool_id).map(|s| s.owner),
        Some(owner),
        "the pool is folded"
    );
    assert!(
        !view
            .negative
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains_key(&pool_id),
        "the resolve drops the negative entry"
    );
    Ok(())
}

/// `cached_status` never issues a `getPool`: it reads the projection only, so
/// an unknown pool returns `None` even though `status` would resolve it, and
/// the mock's response queue is left untouched.
#[tokio::test]
async fn resolving_cached_status_never_calls_getpool() -> Result<()> {
    use crate::pool_view::PoolView;

    let owner = Address::from([7u8; 20]);
    let (view, _projection, asserter) =
        mocked_getpool_view(Some(pool(owner, PaymentPool::Status::Open, 0)));
    let pool_id = B256::repeat_byte(0x77);

    assert!(
        view.cached_status(pool_id).await.is_none(),
        "cached_status does not resolve an unknown pool on-chain"
    );
    assert_eq!(
        asserter.read_q().len(),
        1,
        "the queued getPool response is untouched by cached_status"
    );
    Ok(())
}

/// The node that serves every planned lane and sends its `redeemMany`.
const SELLER: Address = Address::new([0xEE; 20]);

const AUTH_EXPIRY: u64 = 1_900_000_000;

/// A registered authorization (`expiry` non-zero), or the unregistered
/// all-zero struct when `cap == 0`.
fn authz(cap: u64, spent: u64) -> PaymentPool::Authorization {
    PaymentPool::Authorization {
        cap,
        expiry: if cap == 0 { 0 } else { AUTH_EXPIRY },
        spent,
    }
}

const fn registered(cap: u64, spent: u64) -> SignerAuthorization {
    SignerAuthorization::Registered {
        cap,
        expiry: AUTH_EXPIRY,
        spent,
    }
}

/// A mocked provider whose `eth_call` queue returns one one-signer admit
/// batch per entry.
fn mocked_getauth_view(
    responses: &[PaymentPool::Authorization],
) -> (
    ResolvingPoolView<impl Provider + Clone + 'static>,
    alloy::providers::mock::Asserter,
) {
    use alloy::providers::ProviderBuilder;
    use alloy::providers::mock::Asserter;
    use alloy::sol_types::SolCall;

    let asserter = Asserter::new();
    for auth in responses {
        asserter.push_success(&Bytes::from(
            PaymentPool::getAuthorizationsCall::abi_encode_returns(&vec![auth.clone()]),
        ));
    }
    let provider = ProviderBuilder::new().connect_mocked_client(asserter.clone());
    let contract = PaymentPool::new(Address::ZERO, provider);
    let view = ResolvingPoolView::new(contract, PoolProjection::new(), Arc::new(Metrics::new()));
    (view, asserter)
}

/// A registered signer reports its registered terms and `spent`; the admit
/// gate covers a floor up to `cap − spent`.
#[tokio::test]
async fn registered_signer_reports_terms_and_spent() -> Result<()> {
    use crate::pool_view::PoolView;

    let (view, _asserter) = mocked_getauth_view(&[authz(1_000, 300)]);
    let auth = view
        .signer_authorization(
            B256::repeat_byte(0x11),
            Address::from([2u8; 20]),
            ReadPriority::Other,
        )
        .await
        .ok_or_else(|| anyhow::anyhow!("a registered signer reports its authorization"))?;
    assert_eq!(auth, registered(1_000, 300));
    assert!(
        auth.covers(U256::from(700u64), AUTH_EXPIRY - 1),
        "cap 1000 − spent 300"
    );
    assert!(!auth.covers(U256::from(701u64), AUTH_EXPIRY - 1));
    Ok(())
}

/// A signer that has spent its full `cap` covers no floor — the dispatch gate
/// then refuses it, but the view reports the truth.
#[tokio::test]
async fn exhausted_signer_covers_no_floor() -> Result<()> {
    use crate::pool_view::PoolView;

    let (view, _asserter) = mocked_getauth_view(&[authz(1_000, 1_000)]);
    let auth = view
        .signer_authorization(
            B256::repeat_byte(0x22),
            Address::from([3u8; 20]),
            ReadPriority::Other,
        )
        .await
        .ok_or_else(|| anyhow::anyhow!("an exhausted signer still reports a value"))?;
    assert_eq!(auth, registered(1_000, 1_000));
    assert!(
        !auth.covers(U256::from(1u64), AUTH_EXPIRY - 1),
        "spent == cap"
    );
    Ok(())
}

/// A registered signer whose registration has expired covers no floor, even
/// with headroom left: the chain redeems nothing at or past the expiry.
#[test]
fn expired_registration_covers_no_floor() {
    let auth = registered(1_000, 0);
    assert!(auth.covers(U256::from(1u64), AUTH_EXPIRY - 1));
    assert!(!auth.covers(U256::from(1u64), AUTH_EXPIRY));
}

/// An unregistered signer (`cap == 0 && expiry == 0`) is unconstrained — it
/// has spent nothing on-chain and admits on its presented capability — and a
/// second call within [`POOL_REFRESH_INTERVAL`] is served from cache with no
/// further `getAuthorization`.
#[tokio::test]
async fn unregistered_signer_is_unconstrained_and_cached() -> Result<()> {
    use crate::pool_view::PoolView;

    // Only ONE response queued: a second on-chain read would error → None.
    let (view, asserter) = mocked_getauth_view(&[authz(0, 0)]);
    let pool_id = B256::repeat_byte(0x33);
    let signer = Address::from([4u8; 20]);

    let first = view
        .signer_authorization(pool_id, signer, ReadPriority::Other)
        .await
        .ok_or_else(|| anyhow::anyhow!("an unregistered signer is unconstrained"))?;
    assert_eq!(first, SignerAuthorization::Unregistered);
    assert!(first.covers(U256::MAX, u64::MAX), "no on-chain constraint");
    assert_eq!(
        asserter.read_q().len(),
        0,
        "exactly one getAuthorization was consumed"
    );

    let second = view
        .signer_authorization(pool_id, signer, ReadPriority::Other)
        .await
        .ok_or_else(|| anyhow::anyhow!("a fresh cache entry serves the second call"))?;
    assert_eq!(
        second,
        SignerAuthorization::Unregistered,
        "the cached read is returned unchanged"
    );
    assert_eq!(
        asserter.read_q().len(),
        0,
        "no second getAuthorization was issued within the TTL"
    );
    Ok(())
}

/// A REGISTERED signer with a zero `spendingCap` (`cap == 0` but `expiry != 0`)
/// is NOT the all-zero unregistered struct: it is registered with no headroom,
/// so the dispatch gate refuses it — it is not misread as unconstrained, which
/// would fail open and admit an uncashable signer.
#[tokio::test]
async fn registered_zero_cap_signer_is_refused_not_unconstrained() -> Result<()> {
    use crate::pool_view::PoolView;

    let auth = PaymentPool::Authorization {
        cap: 0,
        expiry: AUTH_EXPIRY,
        spent: 0,
    };
    let (view, _asserter) = mocked_getauth_view(&[auth]);
    let auth = view
        .signer_authorization(
            B256::repeat_byte(0x44),
            Address::from([5u8; 20]),
            ReadPriority::Other,
        )
        .await
        .ok_or_else(|| anyhow::anyhow!("a registered zero-cap signer reports a value"))?;
    assert_eq!(
        auth,
        registered(0, 0),
        "cap == 0 with expiry != 0 is a registered zero-cap signer, not unregistered"
    );
    assert!(!auth.covers(U256::from(1u64), AUTH_EXPIRY - 1));
    Ok(())
}

/// A `getAuthorization` RPC fault for a signer this node has never read
/// returns `None`, so the caller refuses rather than fail open.
#[tokio::test]
async fn getauthorization_fault_refuses_signer() -> Result<()> {
    use crate::pool_view::PoolView;

    // No response queued: the mocked eth_call errors.
    let (view, _asserter) = mocked_getauth_view(&[]);
    assert!(
        view.signer_authorization(
            B256::repeat_byte(0x44),
            Address::from([5u8; 20]),
            ReadPriority::Other
        )
        .await
        .is_none(),
        "a fault with no cached read refuses the signer"
    );
    Ok(())
}

/// A `Registered` read answers for one refresh interval; past it, admission
/// reads the signer again and sees the spend since.
#[tokio::test]
async fn a_registered_read_ages_out_after_the_refresh_interval() -> Result<()> {
    use crate::pool_view::PoolView;

    let pool_id = B256::repeat_byte(0x45);
    let signer = Address::from([6u8; 20]);
    let (view, _asserter) =
        mocked_getauth_view(&[authz(1_000_000, 200_000), authz(1_000_000, 900_000)]);
    assert_eq!(
        view.signer_authorization(pool_id, signer, ReadPriority::Other)
            .await,
        Some(registered(1_000_000, 200_000))
    );
    assert_eq!(
        view.signer_authorization(pool_id, signer, ReadPriority::Other)
            .await,
        Some(registered(1_000_000, 200_000)),
        "a fresh read answers with no chain read"
    );
    age_auth_read(&view, pool_id, signer)?;
    assert_eq!(
        view.signer_authorization(pool_id, signer, ReadPriority::Other)
            .await,
        Some(registered(1_000_000, 900_000)),
        "an old read is read again"
    );
    assert_eq!(signer_auth_counts(&view.metrics), (1, 1, 1));
    Ok(())
}

/// The admit signer-confirm counts as `(cached, first_read, reread)`, read
/// from the scrape text.
fn signer_auth_counts(metrics: &Metrics) -> (u64, u64, u64) {
    let text = metrics.encode().unwrap_or_default();
    let value = |name: &str| {
        text.lines()
            .find_map(|l| l.strip_prefix(name)?.strip_prefix(' ')?.parse::<u64>().ok())
            .unwrap_or(u64::MAX)
    };
    (
        value("decdn_serve_signer_auth_cached_total"),
        value("decdn_serve_signer_auth_first_read_total"),
        value("decdn_serve_signer_auth_reread_total"),
    )
}

/// Backdate the held read of `(pool_id, signer)` past
/// [`POOL_REFRESH_INTERVAL`].
fn age_auth_read(
    view: &ResolvingPoolView<impl Provider + Clone>,
    pool_id: B256,
    signer: Address,
) -> Result<()> {
    let mut guard = view.projection.signers();
    let entry = guard
        .get_mut(&(pool_id, signer))
        .ok_or_else(|| anyhow::anyhow!("the first read is cached"))?;
    entry.at = Instant::now()
        .checked_sub(POOL_REFRESH_INTERVAL * 2)
        .ok_or_else(|| anyhow::anyhow!("clock too close to its epoch"))?;
    Ok(())
}

/// In-memory sink for the tracing output a test captures.
#[derive(Clone, Default)]
struct CapturedLog(Arc<Mutex<Vec<u8>>>);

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

impl CapturedLog {
    /// Capture this thread's tracing output until the guard drops. A
    /// paused-clock test runs on one thread, so the thread default sees
    /// every event the view logs.
    fn install(&self) -> tracing::subscriber::DefaultGuard {
        let writer = self.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish();
        tracing::subscriber::set_default(subscriber)
    }

    /// Every captured line that contains `needle`, or an error that shows
    /// the whole log when none does.
    fn lines(&self, needle: &str) -> Result<Vec<String>> {
        let bytes = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        let text = String::from_utf8(bytes)?;
        let found: Vec<String> = text
            .lines()
            .filter(|l| l.contains(needle))
            .map(str::to_owned)
            .collect();
        if found.is_empty() {
            anyhow::bail!("no captured line contains {needle:?}:\n{text}");
        }
        Ok(found)
    }
}

/// A view whose every chain read hangs forever. Pair with
/// `#[tokio::test(start_paused = true)]` so the `timed` bound fires on
/// virtual time.
fn hanging_view() -> ResolvingPoolView<impl Provider + Clone + 'static> {
    counting_hanging_view().0
}

/// A [`hanging_view`] plus a count of the chain reads dispatched to it.
fn counting_hanging_view() -> (
    ResolvingPoolView<impl Provider + Clone + 'static>,
    Arc<std::sync::atomic::AtomicUsize>,
) {
    let (provider, calls) = crate::chain_events::test_support::counting_hanging_provider();
    let view = ResolvingPoolView::new(
        PaymentPool::new(Address::ZERO, provider),
        PoolProjection::new(),
        Arc::new(Metrics::new()),
    );
    (view, calls)
}

/// A hung admit `getPool` times out and takes the fault path: the pool is
/// refused and negative-cached as a fault, so a request inside
/// `RESOLVE_FAULT_TTL` refuses at once instead of waiting again. The WARN
/// carries the timeout and the fault window.
#[tokio::test(start_paused = true)]
async fn admit_getpool_hang_refuses_within_the_bound() -> Result<()> {
    use crate::chain_events::DEFAULT_RPC_CALL_TIMEOUT;
    use crate::chain_events::test_support::bounded;
    use crate::pool_view::PoolView;

    let log = CapturedLog::default();
    let _subscriber = log.install();
    let view = hanging_view();
    let pool_id = B256::repeat_byte(0x51);
    let started = tokio::time::Instant::now();
    assert!(
        bounded("admit getPool", view.status(pool_id, ReadPriority::Other))
            .await
            .is_none()
    );
    assert_eq!(
        started.elapsed(),
        DEFAULT_RPC_CALL_TIMEOUT,
        "the admit read uses the default bound"
    );
    let reason = view
        .negative
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(&pool_id)
        .map(|(reason, _)| *reason);
    assert_eq!(
        reason,
        Some(NegativeReason::Fault),
        "the timed-out pool is negative-cached as a fault"
    );
    assert!(
        bounded("admit getPool", view.status(pool_id, ReadPriority::Other))
            .await
            .is_none(),
        "the negative cache refuses the next request"
    );
    assert_eq!(
        started.elapsed(),
        DEFAULT_RPC_CALL_TIMEOUT,
        "the next request does not wait on the chain again"
    );
    let warns = log.lines("admit reads failed")?;
    assert_eq!(warns.len(), 1, "only the first request reads: {warns:?}");
    let line = warns.first().map_or("", String::as_str);
    assert!(line.contains("WARN"), "{line}");
    assert!(
        line.contains("admit getPoolsByIds timed out after 10s"),
        "the WARN keeps the failure class: {line}"
    );
    assert!(
        line.contains("pools=1 signers=0 issuers=0 pools_suppressed_for=5s"),
        "the WARN names the fault window: {line}"
    );
    Ok(())
}

/// Concurrent requests for one pool share one batch read: they all end when
/// the single hung read times out, and only that read reaches the RPC.
#[tokio::test(start_paused = true)]
async fn admit_getpool_coalesces_concurrent_reads() {
    use crate::chain_events::test_support::bounded;
    use crate::pool_view::PoolView;
    use std::sync::atomic::Ordering;

    let (view, calls) = counting_hanging_view();
    let pool_id = B256::repeat_byte(0x55);
    let started = tokio::time::Instant::now();
    let answers = bounded(
        "admit getPool",
        futures_util::future::join_all((0..8).map(|_| view.status(pool_id, ReadPriority::Other))),
    )
    .await;
    assert!(
        answers.iter().all(Option::is_none),
        "every request is refused"
    );
    assert_eq!(
        started.elapsed(),
        crate::chain_events::DEFAULT_RPC_CALL_TIMEOUT,
        "the waiters end with the one read, not after reads of their own"
    );
    assert_eq!(
        calls.load(Ordering::Relaxed),
        1,
        "one read for eight requests"
    );
}

/// The pool id of flood request `i`.
fn nth_pool(i: usize) -> B256 {
    B256::from(U256::from(i).to_be_bytes::<32>())
}

/// The address of flood request `i`.
fn nth_address(i: usize) -> Address {
    Address::from_word(nth_pool(i))
}

/// #2770: a flood of distinct unseen pool ids costs one call for every
/// `WATERMARK_READ_BATCH_MAX` ids, not one call per id.
#[tokio::test(start_paused = true)]
async fn a_flood_of_unseen_pools_shares_one_batch() {
    use crate::pool_view::PoolView;
    use std::sync::atomic::Ordering;

    let (view, calls) = counting_hanging_view();
    let flood = futures_util::future::join_all(
        (0..WATERMARK_READ_BATCH_MAX).map(|i| view.status(nth_pool(i), ReadPriority::Other)),
    );
    tokio::pin!(flood);
    tokio::select! {
        _ = &mut flood => panic!("hung reads cannot answer inside one second"),
        () = tokio::time::sleep(Duration::from_secs(1)) => {}
    }
    assert_eq!(calls.load(Ordering::Relaxed), 1, "one batch call");
}

/// #3214: with several rounds of random pools, signers and issuers queued ahead
/// of them, a paying client's pool, signer and issuer reads all go out in the
/// next round. That round sends at most `ADMIT_ROUND_CALLS` calls of a kind, all
/// at once.
#[tokio::test(start_paused = true)]
async fn a_paying_client_reads_in_the_next_round_of_a_flood() -> Result<()> {
    use crate::pool_view::PoolView;

    const CALL: Duration = Duration::from_secs(1);
    let (provider, log) = crate::chain_events::test_support::slow_failing_provider(&[CALL]);
    let view = ResolvingPoolView::new(
        PaymentPool::new(Address::ZERO, provider),
        PoolProjection::new(),
        Arc::new(Metrics::new()),
    );
    let paying_pool = B256::repeat_byte(0xAB);
    let signer = Address::repeat_byte(0xCD);
    let issuer = Address::repeat_byte(0xEF);
    let started = tokio::time::Instant::now();
    let first = view.status(nth_pool(0), ReadPriority::Other);
    let flood = async {
        // The first read's round is in flight before the flood arrives.
        tokio::time::sleep(CALL / 2).await;
        let keys = 1..=3 * ADMIT_ROUND_KEYS;
        tokio::join!(
            join_all(
                keys.clone()
                    .map(|i| view.status(nth_pool(i), ReadPriority::Other))
            ),
            join_all(keys.clone().map(|i| view.signer_authorization(
                nth_pool(0),
                nth_address(i),
                ReadPriority::Other
            ))),
            join_all(keys.map(|i| view.issuer_valid_until(
                nth_pool(0),
                nth_address(i),
                ReadPriority::Other
            ))),
        )
    };
    let paying = async {
        // The paying client asks last, behind the whole flood.
        tokio::time::sleep(CALL * 3 / 4).await;
        tokio::join!(
            view.status(paying_pool, ReadPriority::Paying),
            view.signer_authorization(paying_pool, signer, ReadPriority::Paying),
            view.issuer_valid_until(paying_pool, issuer, ReadPriority::Paying),
        )
    };
    crate::chain_events::test_support::bounded("admit rounds", async {
        tokio::join!(first, flood, paying)
    })
    .await;

    let log = log
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone();
    let hex = |bytes: &[u8]| alloy::primitives::hex::encode(bytes);
    let (pool_hex, signer_hex, issuer_hex) =
        (hex(&paying_pool[..]), hex(&signer[..]), hex(&issuer[..]));
    let round_at = |n: u32| -> Vec<&String> {
        log.iter()
            .filter(|(at, _)| at.duration_since(started) == CALL * n)
            .map(|(_, text)| text)
            .collect()
    };
    let second = round_at(1);
    let with = |needle: &str| second.iter().filter(|t| t.contains(needle)).count();
    assert_eq!(
        with(&pool_hex),
        3,
        "the paying pool, signer and issuer reads are in the second round"
    );
    assert_eq!(with(&signer_hex), 1);
    assert_eq!(with(&issuer_hex), 1);
    let full_round = 3 * ADMIT_ROUND_CALLS;
    assert_eq!(
        second.len(),
        full_round,
        "a full round of each kind, at once"
    );
    // The paying client displaced one flood key of each kind from the second
    // round, so two full rounds and a round of one key per kind follow it.
    assert_eq!(
        (round_at(2).len(), round_at(3).len(), round_at(4).len()),
        (full_round, full_round, 3)
    );
    Ok(())
}

/// A queued admit read of `key`, and the receivers its waiter would hold.
fn queued_read(
    key: B256,
    priority: ReadPriority,
) -> (
    AdmitRequest<B256, u64>,
    oneshot::Receiver<()>,
    oneshot::Receiver<u64>,
) {
    let (started, taken) = oneshot::channel();
    let (answer, read) = oneshot::channel();
    let request = AdmitRequest {
        key,
        priority,
        started,
        answer,
    };
    (request, taken, read)
}

/// A round skips the requests whose waiter has gone, so they use none of its
/// keys, and reads one key once for waiters of both priorities.
#[test]
fn a_round_skips_gone_waiters_and_reads_each_key_once() {
    let mut queue = AdmitQueue::new();
    for i in 0..ADMIT_ROUND_KEYS {
        // The waiter's receivers drop here.
        queue.push(queued_read(nth_pool(i), ReadPriority::Other).0);
    }
    let shared = B256::repeat_byte(0xAA);
    let (other, _other_taken, mut other_read) = queued_read(shared, ReadPriority::Other);
    let (paying, _paying_taken, mut paying_read) = queued_read(shared, ReadPriority::Paying);
    queue.push(other);
    queue.push(paying);

    let mut round = queue.take_round();
    assert!(queue.is_empty());
    assert_eq!(round.len(), 1, "one call");
    let chunk = round.pop().unwrap_or_default();
    assert_eq!(chunk.len(), 1, "one live key");
    assert!(settle_chunk("read", chunk, Ok(vec![7])).is_ok());
    assert_eq!(other_read.try_recv(), Ok(7));
    assert_eq!(paying_read.try_recv(), Ok(7));
}

/// A round that is full leaves the rest of its queue in order and untaken, so
/// the next round starts with the oldest request.
#[test]
fn a_full_round_leaves_the_rest_in_order() {
    let mut queue = AdmitQueue::new();
    let mut waiters = Vec::new();
    let mut push = |queue: &mut AdmitQueue<B256, u64>, i: usize| {
        let (request, taken, read) = queued_read(nth_pool(i), ReadPriority::Other);
        queue.push(request);
        waiters.push((taken, read));
    };
    for i in 0..ADMIT_ROUND_KEYS + 3 {
        push(&mut queue, i);
    }
    let keys = |round: Vec<AdmitChunk<B256, u64>>| -> Vec<B256> {
        round.into_iter().flatten().map(|(key, _)| key).collect()
    };

    let first = queue.take_round();
    assert_eq!(first.len(), ADMIT_ROUND_CALLS);
    assert_eq!(
        keys(first),
        (0..ADMIT_ROUND_KEYS).map(nth_pool).collect::<Vec<_>>()
    );
    push(&mut queue, ADMIT_ROUND_KEYS + 3);
    let taken = waiters
        .iter_mut()
        .filter_map(|(taken, _)| taken.try_recv().ok())
        .count();
    assert_eq!(taken, ADMIT_ROUND_KEYS, "the rest still wait for a round");
    assert_eq!(
        keys(queue.take_round()),
        (ADMIT_ROUND_KEYS..ADMIT_ROUND_KEYS + 4)
            .map(nth_pool)
            .collect::<Vec<_>>()
    );
}

/// A view over mocked answers, popped in call order.
fn mocked_admit_view(
    asserter: alloy::providers::mock::Asserter,
) -> ResolvingPoolView<impl Provider + Clone + 'static> {
    ResolvingPoolView::new(
        PaymentPool::new(
            Address::ZERO,
            alloy::providers::ProviderBuilder::new().connect_mocked_client(asserter),
        ),
        PoolProjection::new(),
        Arc::new(Metrics::new()),
    )
}

/// The `getPoolsByIds` answer for the pools `ids`, each owned by its own
/// [`nth_address`].
fn owned_pools_answer(ids: std::ops::Range<usize>) -> Bytes {
    use alloy::sol_types::SolCall;

    let pools: Vec<_> = ids
        .map(|i| pool(nth_address(i), PaymentPool::Status::Open, 0))
        .collect();
    Bytes::from(PaymentPool::getPoolsByIdsCall::abi_encode_returns(&pools))
}

/// A fault on one call of a round refuses only that call's pools. Each pool of
/// the other call takes its own answer.
#[tokio::test]
async fn a_fault_refuses_only_its_own_call() {
    use crate::pool_view::PoolView;

    const CALL: usize = WATERMARK_READ_BATCH_MAX;
    let asserter = alloy::providers::mock::Asserter::new();
    asserter.push_failure(alloy_json_rpc::ErrorPayload::internal_error());
    asserter.push_success(&owned_pools_answer(CALL + 1..2 * CALL + 1));
    let view = mocked_admit_view(asserter);
    // Every request is queued before the worker first runs, so both calls are
    // in one round, in queue order.
    let owners: Vec<Option<Address>> =
        join_all((1..=2 * CALL).map(|i| view.status(nth_pool(i), ReadPriority::Other)))
            .await
            .into_iter()
            .map(|status| status.map(|status| status.owner))
            .collect();
    let expected: Vec<Option<Address>> = (1..=2 * CALL)
        .map(|i| (i > CALL).then(|| nth_address(i)))
        .collect();
    assert_eq!(owners, expected);
}

/// An answer with more or fewer records than the call has keys refuses every
/// pool of the call, and the WARN names the mismatch: such an answer may be
/// offset, so no record can be matched to a pool.
#[tokio::test(start_paused = true)]
async fn an_answer_of_the_wrong_length_is_a_fault() -> Result<()> {
    use crate::pool_view::PoolView;

    for answered in [2, 4] {
        let log = CapturedLog::default();
        let _subscriber = log.install();
        let asserter = alloy::providers::mock::Asserter::new();
        asserter.push_success(&owned_pools_answer(1..1 + answered));
        let view = mocked_admit_view(asserter);
        let statuses =
            join_all((1..=3).map(|i| view.status(nth_pool(i), ReadPriority::Other))).await;
        assert!(statuses.iter().all(Option::is_none), "{answered} answers");
        let warns = log.lines("admit reads failed")?;
        let line = warns.first().map_or("", String::as_str);
        assert!(
            line.contains(&format!(
                "admit getPoolsByIds returned {answered} answers for 3 keys"
            )),
            "{line}"
        );
        assert!(
            line.contains("failed_calls=1 calls=1 pools=3 signers=0 issuers=0"),
            "{line}"
        );
    }
    Ok(())
}

/// Each call of a round answers its waiters as it lands: one slow call holds
/// only its own. The round logs one line for all its faults.
#[tokio::test(start_paused = true)]
async fn a_slow_call_holds_only_its_own_waiters() -> Result<()> {
    use crate::pool_view::PoolView;

    const SLOW: Duration = Duration::from_secs(8);
    const FAST: Duration = Duration::from_secs(1);
    const CALL: usize = WATERMARK_READ_BATCH_MAX;
    let log = CapturedLog::default();
    let _subscriber = log.install();
    let (provider, _requests) =
        crate::chain_events::test_support::slow_failing_provider(&[SLOW, FAST]);
    let view = ResolvingPoolView::new(
        PaymentPool::new(Address::ZERO, provider),
        PoolProjection::new(),
        Arc::new(Metrics::new()),
    );
    let started = tokio::time::Instant::now();
    let (pools, signer) = tokio::join!(
        join_all((0..2 * CALL).map(|i| {
            let view = &view;
            async move {
                view.status(nth_pool(i), ReadPriority::Other).await;
                started.elapsed()
            }
        })),
        async {
            view.signer_authorization(nth_pool(0), nth_address(1), ReadPriority::Other)
                .await;
            started.elapsed()
        }
    );
    let expected: Vec<Duration> = (0..2 * CALL)
        .map(|i| if i < CALL { SLOW } else { FAST })
        .collect();
    assert_eq!(pools, expected);
    assert_eq!(signer, FAST);
    let warns = log.lines("admit reads failed")?;
    assert_eq!(warns.len(), 1, "{warns:?}");
    let line = warns.first().map_or("", String::as_str);
    assert!(
        line.contains("failed_calls=3 calls=3 pools=1024 signers=1 issuers=0"),
        "{line}"
    );
    Ok(())
}

/// The misses that arrive while a round runs gather into the next round,
/// which starts when the first one ends.
#[tokio::test(start_paused = true)]
async fn misses_that_arrive_during_a_round_gather_into_the_next() {
    use crate::chain_events::DEFAULT_RPC_CALL_TIMEOUT;
    use crate::chain_events::test_support::bounded;
    use crate::pool_view::PoolView;
    use std::sync::atomic::Ordering;

    let (view, calls) = counting_hanging_view();
    let first = view.status(nth_pool(0), ReadPriority::Other);
    let later = async {
        // One second before the first round's read times out: inside the slot
        // wait of its end.
        tokio::time::sleep(DEFAULT_RPC_CALL_TIMEOUT.saturating_sub(Duration::from_secs(1))).await;
        assert_eq!(calls.load(Ordering::Relaxed), 1, "the first round runs");
        futures_util::future::join_all(
            (1..4).map(|i| view.status(nth_pool(i), ReadPriority::Other)),
        )
        .await
    };
    let (first, later) = bounded("admit rounds", async { tokio::join!(first, later) }).await;
    assert!(first.is_none());
    assert!(later.iter().all(Option::is_none));
    assert_eq!(
        calls.load(Ordering::Relaxed),
        2,
        "three later misses share the second round"
    );
}

/// A request that no round takes within `ADMIT_CHAIN_READ_SLOT_WAIT` is refused
/// without a read. The refusal says the node is busy, not that the pool
/// faulted, so it is not negative-cached and the pool's next request reads
/// again.
#[tokio::test(start_paused = true)]
async fn a_read_that_finds_no_slot_is_refused_uncached() {
    use crate::pool_view::PoolView;
    use std::sync::atomic::Ordering;

    let (view, calls) = counting_hanging_view();
    let holder = view.status(nth_pool(0), ReadPriority::Other);
    tokio::pin!(holder);
    let late = B256::repeat_byte(0xEE);
    let started = tokio::time::Instant::now();
    // `biased`: the holder's round starts before the late request asks.
    let answer = tokio::select! {
        biased;
        _ = &mut holder => panic!("a hung read cannot answer before the slot wait ends"),
        answer = async {
            tokio::task::yield_now().await;
            view.status(late, ReadPriority::Other).await
        } => answer,
    };

    assert!(answer.is_none(), "a request no round takes is refused");
    assert_eq!(started.elapsed(), ADMIT_CHAIN_READ_SLOT_WAIT);
    assert_eq!(
        calls.load(Ordering::Relaxed),
        1,
        "the refused request sent no read"
    );
    assert!(
        !view
            .negative
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains_key(&late),
        "a busy refusal is not cached as a pool fault"
    );
}

/// #2706: signer reads share the admit rounds with pool reads. While a
/// round runs, a signer confirm that no round takes waits `ADMIT_CHAIN_READ_SLOT_WAIT`,
/// sends no read, caches nothing for the signer, and counts on the slot-timeout
/// counter.
#[tokio::test(start_paused = true)]
async fn a_signer_confirm_that_finds_no_slot_is_refused_uncached() {
    use crate::pool_view::PoolView;
    use std::sync::atomic::Ordering;

    let (view, calls) = counting_hanging_view();
    let holder = view.status(nth_pool(0), ReadPriority::Other);
    tokio::pin!(holder);
    let pool_id = B256::repeat_byte(0xEF);
    let signer = Address::from([0xEF; 20]);
    let started = tokio::time::Instant::now();
    // `biased`: the holder's round starts before the signer confirm asks.
    let answer = tokio::select! {
        biased;
        _ = &mut holder => panic!("a hung read cannot answer before the slot wait ends"),
        answer = async {
            tokio::task::yield_now().await;
            view.signer_authorization(pool_id, signer, ReadPriority::Other).await
        } => answer,
    };

    assert!(
        answer.is_none(),
        "a signer confirm no round takes is refused"
    );
    assert_eq!(started.elapsed(), ADMIT_CHAIN_READ_SLOT_WAIT);
    assert_eq!(
        calls.load(Ordering::Relaxed),
        1,
        "the refused confirm sent no read"
    );
    assert!(
        !view.projection.signers().contains_key(&(pool_id, signer)),
        "a busy refusal caches nothing for the signer"
    );
    let text = view.metrics.encode().unwrap_or_default();
    assert!(
        text.contains("decdn_serve_admit_read_slot_timeouts_total 1"),
        "the busy refusal is counted:\n{text}"
    );
}

/// With the negative cache full of in-window entries, the read's fault is
/// not cached; its waiters still take the read's answer instead of each
/// starting a read of its own in turn.
#[tokio::test(start_paused = true)]
async fn admit_getpool_waiters_take_the_answer_when_the_cache_is_full() {
    use crate::chain_events::test_support::bounded;
    use crate::pool_view::PoolView;
    use std::sync::atomic::Ordering;

    let (view, calls) = counting_hanging_view();
    {
        let mut negative = view
            .negative
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for i in 0..RESOLVE_NEGATIVE_CACHE_MAX {
            let id = B256::from(U256::from(i).to_be_bytes::<32>());
            remember_negative(&mut negative, id, NegativeReason::Verdict);
        }
    }
    let pool_id = B256::repeat_byte(0xfe);
    let started = tokio::time::Instant::now();
    let answers = bounded(
        "admit getPool",
        futures_util::future::join_all((0..8).map(|_| view.status(pool_id, ReadPriority::Other))),
    )
    .await;
    assert!(
        answers.iter().all(Option::is_none),
        "every request is refused"
    );
    assert_eq!(
        started.elapsed(),
        crate::chain_events::DEFAULT_RPC_CALL_TIMEOUT,
        "the waiters end with the one read"
    );
    assert_eq!(
        calls.load(Ordering::Relaxed),
        1,
        "one getPool for eight requests"
    );
    assert!(
        !view
            .negative
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains_key(&pool_id),
        "the full cache did not record the fault"
    );
}

/// A request that is cancelled mid-read does not end the read for the other
/// requests of its batch: they take the read's own answer.
#[tokio::test(start_paused = true)]
async fn a_cancelled_request_leaves_its_batch_running() {
    use crate::chain_events::test_support::bounded;
    use crate::pool_view::PoolView;
    use std::sync::atomic::Ordering;

    let (view, calls) = counting_hanging_view();
    let pool_id = B256::repeat_byte(0x56);
    let cancel_after = Duration::from_secs(1);
    let started = tokio::time::Instant::now();
    let (reader, waiter) = bounded("admit getPool", async {
        tokio::join!(
            tokio::time::timeout(cancel_after, view.status(pool_id, ReadPriority::Other)),
            view.status(pool_id, ReadPriority::Other)
        )
    })
    .await;
    assert!(reader.is_err(), "the first request is cancelled");
    assert!(waiter.is_none(), "the batch read times out");
    assert_eq!(
        started.elapsed(),
        crate::chain_events::DEFAULT_RPC_CALL_TIMEOUT,
        "the other request ends with the one read"
    );
    assert_eq!(calls.load(Ordering::Relaxed), 1, "one read");
}

/// A pool negative-cached for a fault is read again once the short fault
/// window lapses, while a verdict of the same age still suppresses the read.
/// The cache stamps each entry with a `std::time::Instant`, which the paused
/// tokio clock does not advance, so each entry is backdated rather than
/// waited out.
#[tokio::test(start_paused = true)]
async fn admit_getpool_rereads_a_faulted_pool_after_the_fault_window() {
    use crate::chain_events::test_support::bounded;
    use crate::pool_view::PoolView;

    let view = hanging_view();
    let pool_id = B256::repeat_byte(0x54);
    let backdate = |reason| {
        view.negative
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(pool_id, (reason, between_windows()));
    };

    backdate(NegativeReason::Fault);
    let started = tokio::time::Instant::now();
    assert!(
        bounded("admit getPool", view.status(pool_id, ReadPriority::Other))
            .await
            .is_none()
    );
    assert_eq!(
        started.elapsed(),
        crate::chain_events::DEFAULT_RPC_CALL_TIMEOUT,
        "a lapsed fault re-reads the pool (and waits out the hung read)"
    );

    backdate(NegativeReason::Verdict);
    let started = tokio::time::Instant::now();
    assert!(
        bounded("admit getPool", view.status(pool_id, ReadPriority::Other))
            .await
            .is_none()
    );
    assert_eq!(
        started.elapsed(),
        Duration::ZERO,
        "a verdict of the same age suppresses the read"
    );
}

/// A held `Registered` read answers at once against a hung RPC: the admit
/// path sends no read for it.
#[tokio::test(start_paused = true)]
async fn a_registered_read_answers_without_reaching_a_hung_rpc() -> Result<()> {
    use crate::chain_events::test_support::bounded;
    use crate::pool_view::PoolView;
    use std::sync::atomic::Ordering;

    let (view, calls) = counting_hanging_view();
    let pool_id = B256::repeat_byte(0x52);
    let signer = Address::from([7u8; 20]);
    view.projection.signers().insert(
        (pool_id, signer),
        AuthRead {
            auth: registered(1_000_000, 200_000),
            at: Instant::now(),
        },
    );
    let started = tokio::time::Instant::now();
    assert_eq!(
        bounded(
            "admit getAuthorization",
            view.signer_authorization(pool_id, signer, ReadPriority::Other)
        )
        .await,
        Some(registered(1_000_000, 200_000)),
    );
    assert_eq!(started.elapsed(), Duration::ZERO, "no wait on the chain");
    assert_eq!(calls.load(Ordering::Relaxed), 0, "no getAuthorization sent");
    Ok(())
}

/// Concurrent confirms of one `(pool, signer)` share one in-flight
/// `getAuthorization`: they all end when the single hung read times out,
/// and only that read reaches the RPC.
#[tokio::test(start_paused = true)]
async fn admit_getauthorization_coalesces_concurrent_reads() {
    use crate::chain_events::test_support::bounded;
    use crate::pool_view::PoolView;
    use std::sync::atomic::Ordering;

    let (view, calls) = counting_hanging_view();
    let pool_id = B256::repeat_byte(0x56);
    let signer = Address::from([9u8; 20]);
    let started = tokio::time::Instant::now();
    let answers = bounded(
        "admit getAuthorization",
        futures_util::future::join_all(
            (0..8).map(|_| view.signer_authorization(pool_id, signer, ReadPriority::Other)),
        ),
    )
    .await;
    assert!(
        answers.iter().all(Option::is_none),
        "every confirm is refused"
    );
    assert_eq!(
        started.elapsed(),
        crate::chain_events::DEFAULT_RPC_CALL_TIMEOUT,
        "the waiters end with the one read, not after reads of their own"
    );
    assert_eq!(
        calls.load(Ordering::Relaxed),
        1,
        "one getAuthorization for eight confirms"
    );
    assert_eq!(signer_auth_counts(&view.metrics), (0, 8, 0));
}

/// A hung admit `getAuthorization` with no cached read times out and refuses
/// the signer.
#[tokio::test(start_paused = true)]
async fn admit_getauthorization_hang_with_no_cached_read_refuses() -> Result<()> {
    use crate::chain_events::test_support::bounded;
    use crate::pool_view::PoolView;

    let log = CapturedLog::default();
    let _subscriber = log.install();
    let view = hanging_view();
    let pool_id = B256::repeat_byte(0x53);
    let signer = Address::from([8u8; 20]);
    assert_eq!(
        bounded(
            "admit getAuthorization",
            view.signer_authorization(pool_id, signer, ReadPriority::Other)
        )
        .await,
        None
    );
    // A fault caches nothing: a cached `Unregistered` here would answer the
    // fast path for a full TTL.
    assert!(
        view.projection.signers().is_empty(),
        "a timed-out read leaves the signer cache empty"
    );
    let warns = log.lines("admit reads failed")?;
    let line = warns.first().map_or("", String::as_str);
    assert!(line.contains("WARN"), "{line}");
    assert!(
        line.contains("admit getAuthorizations timed out after 10s"),
        "the WARN keeps the failure class: {line}"
    );
    Ok(())
}

/// The mid-stream read answers from the held read, whatever its age: the
/// admit-path `getAuthorization` carries the spend before admission, and no
/// read held reads as nothing spent.
#[tokio::test]
async fn the_midstream_read_answers_from_the_held_read() -> Result<()> {
    use crate::pool_view::PoolView;

    let pool_id = B256::repeat_byte(0x48);
    let signer = Address::from([6u8; 20]);
    let (view, _asserter) = mocked_getauth_view(&[authz(1_000, 900)]);
    assert_eq!(view.signer_spent_cached(pool_id, signer).await, Some(0));
    assert_eq!(
        view.signer_authorization(pool_id, signer, ReadPriority::Other)
            .await,
        Some(registered(1_000, 900))
    );
    age_auth_read(&view, pool_id, signer)?;
    assert_eq!(
        view.signer_spent_cached(pool_id, signer).await,
        Some(900),
        "an old held read still answers the non-blocking re-check"
    );
    Ok(())
}

/// A fault after a cached `Unregistered` read has aged past the TTL refuses
/// the signer: a registration may have landed since, with its cap spent.
#[tokio::test]
async fn an_expired_unregistered_read_does_not_answer_a_fault() -> Result<()> {
    use crate::pool_view::PoolView;

    let pool_id = B256::repeat_byte(0x46);
    let signer = Address::from([7u8; 20]);
    let (view, _asserter) = mocked_getauth_view(&[authz(0, 0)]);
    assert_eq!(
        view.signer_authorization(pool_id, signer, ReadPriority::Other)
            .await,
        Some(SignerAuthorization::Unregistered)
    );
    age_auth_read(&view, pool_id, signer)?;
    assert_eq!(
        view.signer_authorization(pool_id, signer, ReadPriority::Other)
            .await,
        None,
        "an old Unregistered read is not trusted after a fault"
    );
    assert_eq!(signer_auth_counts(&view.metrics), (0, 1, 1));
    Ok(())
}

fn auth_read(auth: SignerAuthorization, age: Duration) -> AuthRead {
    AuthRead {
        auth,
        at: Instant::now().checked_sub(age).unwrap_or_else(Instant::now),
    }
}

#[test]
fn cached_auth_classifies_each_read_by_age() {
    assert_eq!(cached_auth(None), CachedAuth::Absent);
    for auth in [SignerAuthorization::Unregistered, registered(1_000, 100)] {
        assert_eq!(
            cached_auth(Some(&auth_read(auth, Duration::ZERO))),
            CachedAuth::Fresh(auth)
        );
        assert_eq!(
            cached_auth(Some(&auth_read(auth, POOL_REFRESH_INTERVAL * 2))),
            CachedAuth::Lapsed
        );
    }
}

#[test]
fn remember_auth_prunes_lapsed_then_evicts_the_oldest() {
    let key = |i: usize| {
        let mut bytes = [0u8; 20];
        bytes[..8].copy_from_slice(&(i as u64).to_be_bytes());
        (B256::ZERO, Address::from(bytes))
    };
    let mut cache = HashMap::new();
    let oldest = auth_read(registered(1, 0), Duration::from_secs(10));
    cache.insert(key(0), oldest);
    for i in 1..AUTH_CACHE_MAX {
        cache.insert(key(i), auth_read(registered(1, 0), Duration::ZERO));
    }
    let lapsed = auth_read(SignerAuthorization::Unregistered, POOL_REFRESH_INTERVAL * 2);
    cache.insert(key(1), lapsed);
    let fresh = auth_read(registered(1, 0), Duration::ZERO);

    remember_auth(&mut cache, key(AUTH_CACHE_MAX), fresh);
    assert_eq!(cache.len(), AUTH_CACHE_MAX, "the lapsed read made room");
    assert!(!cache.contains_key(&key(1)));
    assert!(cache.contains_key(&key(0)), "nothing else was evicted");

    remember_auth(&mut cache, key(AUTH_CACHE_MAX + 1), fresh);
    assert_eq!(cache.len(), AUTH_CACHE_MAX);
    assert!(!cache.contains_key(&key(0)), "the oldest read was evicted");

    remember_auth(&mut cache, key(2), fresh);
    assert_eq!(cache.len(), AUTH_CACHE_MAX, "a held key replaces in place");
}

/// A second call for a `Registered` signer is served from cache, consuming no
/// further `getAuthorization` (proven by the single queued response and a
/// `Some` result on the second call).
#[tokio::test]
async fn signer_authorization_second_call_hits_cache() -> Result<()> {
    use crate::pool_view::PoolView;

    let (view, asserter) = mocked_getauth_view(&[authz(1_000, 200)]);
    let pool_id = B256::repeat_byte(0x55);
    let signer = Address::from([6u8; 20]);

    let first = view
        .signer_authorization(pool_id, signer, ReadPriority::Other)
        .await
        .ok_or_else(|| anyhow::anyhow!("the first call resolves on-chain"))?;
    assert_eq!(first, registered(1_000, 200));
    assert_eq!(asserter.read_q().len(), 0, "one getAuthorization consumed");

    let second = view
        .signer_authorization(pool_id, signer, ReadPriority::Other)
        .await
        .ok_or_else(|| anyhow::anyhow!("the second call is served from cache"))?;
    assert_eq!(
        second,
        registered(1_000, 200),
        "the cached read is returned"
    );
    assert_eq!(
        asserter.read_q().len(),
        0,
        "a registered read answers with no second getAuthorization"
    );
    Ok(())
}

#[test]
fn open_funded_is_redeemable() {
    assert!(pool_is_redeemable(
        Some(status(500, Lifecycle::Open)),
        1_000
    ));
}

#[test]
fn open_drained_is_held() {
    assert!(!pool_is_redeemable(Some(status(0, Lifecycle::Open)), 1_000));
}

#[test]
fn closing_drained_is_dropped() {
    assert!(!pool_is_redeemable(
        Some(status(0, Lifecycle::Closing { deadline: 2_000 })),
        1_000
    ));
}

/// A funded `Closing` pool stays redeemable while its deadline lies more than
/// the landing slack ahead.
#[test]
fn closing_funded_before_the_landing_slack_is_redeemable() {
    assert!(pool_is_redeemable(
        Some(status(500, Lifecycle::Closing { deadline: 2_000 })),
        2_000 - REDEEM_LANDING_SLACK_SECS - 1
    ));
}

/// A funded `Closing` pool whose deadline falls within the landing slack is
/// dropped: the batch could land past the deadline, where the pool rejects
/// the lanes as `PoolClosed`.
#[test]
fn closing_funded_within_the_landing_slack_is_dropped() {
    assert!(!pool_is_redeemable(
        Some(status(500, Lifecycle::Closing { deadline: 2_000 })),
        2_000 - REDEEM_LANDING_SLACK_SECS
    ));
    assert!(!pool_is_redeemable(
        Some(status(500, Lifecycle::Closing { deadline: 2_000 })),
        1_999
    ));
}

/// A `Closing` deadline near `u64::MAX` saturates rather than wraps.
#[test]
fn closing_slack_saturates_at_the_top_of_the_clock() {
    assert!(!pool_is_redeemable(
        Some(status(500, Lifecycle::Closing { deadline: u64::MAX })),
        u64::MAX - 1
    ));
}

#[test]
fn closing_funded_at_or_after_deadline_is_dropped() {
    assert!(!pool_is_redeemable(
        Some(status(500, Lifecycle::Closing { deadline: 2_000 })),
        2_000
    ));
    assert!(!pool_is_redeemable(
        Some(status(500, Lifecycle::Closing { deadline: 2_000 })),
        2_500
    ));
}

#[test]
fn partition_keeps_redeemable_and_counts_skips() {
    // pool 1: open+funded (keep), pool 2: open+drained (skip), pool 3: unknown (keep, fail open)
    let s1 = signed_lane_state(1, 10, 20, None);
    let s2 = signed_lane_state(2, 11, 20, None);
    let s3 = signed_lane_state(3, 12, 20, None);
    let mut snap: HashMap<PoolId, Option<PoolStatus>> = HashMap::new();
    snap.insert(s1.pool_id, Some(status(500, Lifecycle::Open)));
    snap.insert(s2.pool_id, Some(status(0, Lifecycle::Open)));
    // s3's pool intentionally absent from snap -> None -> fail open
    let (kept, skipped) = partition_redeemable(vec![s1.clone(), s2, s3.clone()], &snap, 1_000);
    let kept_pools: Vec<_> = kept.iter().map(|st| st.pool_id).collect();
    assert_eq!(skipped, 1);
    assert!(kept_pools.contains(&s1.pool_id));
    assert!(kept_pools.contains(&s3.pool_id));
    assert_eq!(kept.len(), 2);
}

/// A projection that holds pools `[1; 32]` to `[4; 32]` open and funded, so a
/// redemption cycle submits their lanes without a pre-redeem pool read. A lane
/// on any other pool makes the cycle read that pool first, which a test's mock
/// queue must answer.
fn open_pools() -> PoolProjection {
    let projection = PoolProjection::new();
    for pool in 1..=4u8 {
        projection.record_read(
            PoolId::from([pool; 32]),
            PoolStatus {
                owner: Address::from([1u8; 20]),
                remaining: U256::MAX,
                lifecycle: Lifecycle::Open,
            },
        );
    }
    projection
}

/// Floors whose idle floor equals the chunk floor `chunk`, so an idle lane
/// redeems only where its chunk would.
fn floors(chunk: U256) -> RedeemFloors {
    RedeemFloors::new(chunk, chunk)
}

/// Build a [`PlannedLane`] for a given pool/signer, with an optional
/// capability registration, for `group_by_pool` tests.
fn planned(pool: u8, signer: u8, unredeemed: u64, register: bool) -> PlannedLane {
    let signer_addr = Address::from([signer; 20]);
    let reg = register.then(|| PaymentPool::CapabilityReg {
        terms: pack_terms(1_000_000, 0),
        r: B256::repeat_byte(9),
        vs: B256::repeat_byte(9),
    });
    PlannedLane {
        pool_id: PoolId::from([pool; 32]),
        key: LaneKey {
            pool_id: PoolId::from([pool; 32]),
            signer: signer_addr,
            provider: SELLER,
        },
        owed: U256::from(unredeemed),
        unredeemed: U256::from(unredeemed),
        idle: false,
        // A sealed settlement voucher: the cooperative shape, which walks
        // nothing on-chain and compresses to almost no calldata.
        voucher: PaymentPool::LaneVoucher {
            claim: U256::from(unredeemed) << 72,
            r: B256::ZERO,
            vs: B256::ZERO,
            preimage: B256::ZERO,
        },
        register: reg,
    }
}

#[test]
fn group_by_pool_buckets_lanes_and_keeps_insertion_order() {
    let lanes = vec![
        planned(1, 10, 100, true),
        planned(2, 11, 200, false),
        planned(1, 12, 300, true),
    ];
    let batches = group_by_pool(&lanes);
    // Two pools, first-seen order: pool 1 then pool 2. Indexed via `.first()`
    // / `.get()` rather than `[]` per the workspace's anti-panic policy.
    assert_eq!(batches.len(), 2);
    let batch0 = batches.first();
    assert_eq!(batch0.map(|b| b.poolId), Some(PoolId::from([1u8; 32])));
    assert_eq!(batch0.map(|b| b.vouchers.len()), Some(2)); // both pool-1 lanes
    assert_eq!(batch0.map(|b| b.capabilities.len()), Some(2)); // both registered
    let batch1 = batches.get(1);
    assert_eq!(batch1.map(|b| b.poolId), Some(PoolId::from([2u8; 32])));
    assert_eq!(batch1.map(|b| b.vouchers.len()), Some(1));
    assert_eq!(batch1.map(|b| b.capabilities.len()), Some(0)); // register == false
}

/// The contract pairs a batch's capability `i` with its voucher `i`, so the
/// submitted order puts a pool's registering lanes first. A rejection names a
/// position in that order, and holds out that lane.
#[test]
fn a_registering_lane_leads_its_batch_and_a_rejection_index_finds_it() -> Result<()> {
    use decdn_incentive::test_rpc::mined_receipt;

    let lanes = batch_order(vec![
        planned(1, 10, 100, false),
        planned(2, 11, 200, true),
        planned(1, 12, 300, true),
    ]);
    let batches = group_by_pool(&lanes);
    let pool_1 = batches
        .iter()
        .find(|batch| batch.poolId == PoolId::from([1u8; 32]))
        .ok_or_else(|| anyhow::anyhow!("pool 1 has a batch"))?;
    assert_eq!(pool_1.capabilities.len(), 1);
    assert_eq!(
        pool_1.vouchers.iter().map(|v| v.claim).collect::<Vec<_>>(),
        [U256::from(300u64) << 72, U256::from(100u64) << 72],
        "the lane that registers comes first"
    );

    let rejected = |index| PaymentPool::Rejected {
        poolId: PoolId::from([1u8; 32]),
        index,
        reason: PaymentPool::RejectReason::InvalidVoucherSignature,
    };
    let receipt = mined_receipt(
        Address::ZERO,
        vec![claims_rejected_log(
            SELLER,
            vec![rejected(U256::from(1u64)), rejected(U256::MAX)],
        )],
    );
    let metrics = Metrics::new();
    let named = record_receipt_rejected(
        Address::ZERO,
        SELLER,
        &receipt,
        &lanes,
        &RejectedClaims::default(),
        &metrics,
    );
    assert_eq!(
        named.iter().map(|key| key.signer).collect::<Vec<_>>(),
        [Address::from([10u8; 20])],
        "index 1 is pool 1's second lane, and an unknown position names none"
    );
    Ok(())
}

/// Sum a chunk's unredeemed values, for `chunk_redemptions` tests. Delegates
/// to the production [`sum_unredeemed`] so the tests exercise the same
/// summation that feeds the `decdn_unredeemed_usdc` gauge.
fn total_unredeemed(chunk: &[PlannedLane]) -> U256 {
    sum_unredeemed(chunk)
}

#[test]
fn sum_unredeemed_totals_planned_lanes() {
    // Empty set is zero — the gauge reads 0 when nothing is owed.
    assert_eq!(sum_unredeemed(&[]), U256::ZERO);
    let plans = vec![
        planned(1, 10, 100, false),
        planned(1, 11, 250, false),
        planned(2, 12, 1_000_000, true),
    ];
    assert_eq!(sum_unredeemed(&plans), U256::from(1_000_350u64));
}

#[test]
fn reconcile_plans_drops_fully_settled_and_keeps_remainder() {
    // Three lanes, all owed 1000. On-chain: lane 0 already settled to 1000
    // (drop), lane 1 partially at 600 (keep, remainder 400), lane 2 never
    // redeemed at 0 (keep, remainder 1000).
    let mut plans = vec![
        planned(1, 0, 1_000, false),
        planned(1, 1, 1_000, false),
        planned(1, 2, 1_000, false),
    ];
    for p in &mut plans {
        p.owed = U256::from(1_000u64);
    }
    let onchain = [U256::from(1_000u64), U256::from(600u64), U256::from(0u64)];
    let (kept, skipped) = reconcile_plans(plans, &onchain);
    assert_eq!(skipped, 1, "the fully-settled lane is dropped");
    assert_eq!(kept.len(), 2);
    // Survivors carry the recomputed remainder, not the stale full owed.
    assert_eq!(kept.first().map(|p| p.unredeemed), Some(U256::from(400u64)));
    assert_eq!(
        kept.get(1).map(|p| p.unredeemed),
        Some(U256::from(1_000u64))
    );
}

#[test]
fn reconcile_plans_drops_when_onchain_exceeds_owed() {
    // A watermark strictly above owed (a fresher voucher already redeemed
    // elsewhere) still settles this claim to zero — drop it.
    let mut plans = vec![planned(1, 0, 1_000, false)];
    if let Some(p) = plans.first_mut() {
        p.owed = U256::from(1_000u64);
    }
    let (kept, skipped) = reconcile_plans(plans, &[U256::from(5_000u64)]);
    assert_eq!(skipped, 1);
    assert!(kept.is_empty());
}

#[test]
fn reconcile_plans_short_slice_keeps_untouched_tail() {
    // Fail-open parity guard: a slice shorter than the plans keeps the
    // unread tail unchanged rather than mis-pairing.
    let plans = vec![planned(1, 0, 1_000, false), planned(1, 1, 1_000, false)];
    let (kept, skipped) = reconcile_plans(plans, &[U256::from(1_000u64)]);
    assert_eq!(skipped, 1, "the read lane (settled) is dropped");
    assert_eq!(kept.len(), 1, "the unread lane is kept unchanged");
    assert_eq!(
        kept.first().map(|p| p.unredeemed),
        Some(U256::from(1_000u64))
    );
}

/// A mocked `PaymentPool` whose `eth_call` queue returns one ABI-encoded
/// `getWatermarks` result per entry — one entry per expected batch, each
/// holding that batch's lanes.
///
/// Encoded with `getWatermarksCall::abi_encode_returns`, not `SolValue`: the
/// return is a *dynamic* array, so unlike the static-tuple `Pool` /
/// `Authorization` fixtures elsewhere in this file, the standalone
/// value encoding is not the function-return encoding (the head carries an
/// offset word).
fn mocked_getwatermarks_pool(
    responses: &[Vec<u64>],
) -> (
    PaymentPool::PaymentPoolInstance<impl Provider + Clone + 'static>,
    alloy::providers::mock::Asserter,
) {
    use alloy::providers::ProviderBuilder;
    use alloy::providers::mock::Asserter;
    use alloy::sol_types::SolCall;

    let asserter = Asserter::new();
    for lanes in responses {
        asserter.push_success(&Bytes::from(
            PaymentPool::getWatermarksCall::abi_encode_returns(lanes),
        ));
    }
    let provider = ProviderBuilder::new().connect_mocked_client(asserter.clone());
    (PaymentPool::new(Address::ZERO, provider), asserter)
}

/// A mocked `PaymentPool` whose `eth_call` queue answers one
/// `getAuthorizations` per entry of `responses`.
fn mocked_getauthorizations_pool(
    responses: &[Vec<PaymentPool::Authorization>],
) -> PaymentPool::PaymentPoolInstance<impl Provider + Clone + 'static> {
    use alloy::providers::ProviderBuilder;
    use alloy::providers::mock::Asserter;
    use alloy::sol_types::SolCall;

    let asserter = Asserter::new();
    for auths in responses {
        asserter.push_success(&Bytes::from(
            PaymentPool::getAuthorizationsCall::abi_encode_returns(auths),
        ));
    }
    let provider = ProviderBuilder::new().connect_mocked_client(asserter);
    PaymentPool::new(Address::ZERO, provider)
}

/// A landed chunk counts every lane into `pool_redemptions` and records the
/// registered terms of the lane whose `CapabilityReg` rode in it (#2154).
/// They are the chain's registered cap and expiry, not the attached
/// `CapabilityReg`'s: another provider may have registered a different
/// capability for the signer first (#2265). A failed receipt wait whose
/// receipt a by-hash fetch found takes this path too.
#[tokio::test]
async fn landed_chunk_counts_redemptions_and_persists_registration() -> Result<()> {
    use decdn_incentive::MemoryPoolStateStore;

    let store: Arc<dyn PoolStateStore> = Arc::new(MemoryPoolStateStore::new());
    let registering = signed_lane_state(7, 50, 0xEE, None);
    let registered = signed_lane_state(7, 51, 0xEE, None);
    store.record(&registering)?;
    store.record(&registered)?;
    let mut with_reg = planned(7, 50, 100, true);
    if let Some(reg) = with_reg.register.as_mut() {
        reg.terms = pack_terms(1_000_000, 1_900_000_000);
    }
    let chain_expiry = 1_800_000_000;
    let contract = mocked_getauthorizations_pool(&[vec![PaymentPool::Authorization {
        cap: 40,
        expiry: chain_expiry,
        spent: 40,
    }]]);
    let lanes = vec![with_reg, planned(7, 51, 100, false)];
    let metrics = Metrics::new();
    let settled: HashSet<LaneKey> = lanes.iter().map(|lane| lane.key).collect();
    let projection = PoolProjection::new();
    let signer = Address::from([50; 20]);
    projection.hold_auth(
        PoolId::from([7; 32]),
        signer,
        SignerAuthorization::Unregistered,
    );

    record_landed_chunk(
        &contract,
        &store,
        &lanes,
        &settled,
        0,
        &RejectedClaims::default(),
        &projection,
        &metrics,
    )
    .await;

    let persisted = store
        .get(registering.key())?
        .ok_or_else(|| anyhow::anyhow!("the registering lane's row exists"))?;
    assert_eq!(
        persisted.registered_until, chain_expiry,
        "the chain's registered expiry, not the attached CapabilityReg's"
    );
    assert_eq!(persisted.registered_cap, 40, "the chain's registered cap");
    assert_eq!(
        projection.held_auth(PoolId::from([7; 32]), signer),
        Some(SignerAuthorization::Registered {
            cap: 40,
            expiry: chain_expiry,
            spent: 40,
        }),
        "the next admission finds the registration"
    );
    let untouched = store
        .get(registered.key())?
        .ok_or_else(|| anyhow::anyhow!("the second lane's row exists"))?;
    assert_eq!(untouched.registered_until, registered.registered_until);
    let text = metrics.encode()?;
    anyhow::ensure!(
        text.lines().any(|l| l == "decdn_pool_redemptions_total 2"),
        "{text}"
    );
    Ok(())
}

/// A failed post-redeem registration read persists nothing, so the next
/// sweep attaches the `CapabilityReg` again and re-reads.
#[tokio::test]
async fn landed_chunk_read_failure_persists_no_registration() -> Result<()> {
    use decdn_incentive::MemoryPoolStateStore;

    let store: Arc<dyn PoolStateStore> = Arc::new(MemoryPoolStateStore::new());
    let registering = signed_lane_state(7, 50, 0xEE, None);
    store.record(&registering)?;
    let contract = mocked_getauthorizations_pool(&[]);

    record_landed_chunk(
        &contract,
        &store,
        &[planned(7, 50, 100, true)],
        &HashSet::new(),
        0,
        &RejectedClaims::default(),
        &PoolProjection::new(),
        &Metrics::new(),
    )
    .await;

    let persisted = store
        .get(registering.key())?
        .ok_or_else(|| anyhow::anyhow!("the registering lane's row exists"))?;
    assert_eq!(persisted.registered_until, 0);
    Ok(())
}

/// A landed chunk that neither paid nor rejected a lane reads the lane's
/// authorization. A signer the pool did not register (a capability from an
/// issuer past its revocation deadline) is dead: its lane is marked for
/// forgetting. A registered signer with no headroom left holds its claim out
/// until a later voucher raises it. A lane the chunk paid is read only when
/// it registers, and is never held.
#[tokio::test]
async fn a_landed_chunk_that_paid_a_lane_nothing_holds_or_forgets_it() -> Result<()> {
    use decdn_incentive::MemoryPoolStateStore;

    let store: Arc<dyn PoolStateStore> = Arc::new(MemoryPoolStateStore::new());
    let unregistered = planned(7, 50, 100, true);
    let exhausted = planned(7, 51, 100, false);
    let paid = planned(7, 52, 100, false);
    let contract = mocked_getauthorizations_pool(&[vec![
        PaymentPool::Authorization {
            cap: 0,
            expiry: 0,
            spent: 0,
        },
        PaymentPool::Authorization {
            cap: 40,
            expiry: u64::MAX,
            spent: 40,
        },
    ]]);
    let (dead_key, exhausted_key) = (unregistered.key, exhausted.key);
    let settled = HashSet::from([paid.key]);
    let rejected = RejectedClaims::default();
    let metrics = Metrics::new();

    record_landed_chunk(
        &contract,
        &store,
        &[unregistered, exhausted, paid],
        &settled,
        0,
        &rejected,
        &PoolProjection::new(),
        &metrics,
    )
    .await;

    let kept = rejected.hold_out(
        vec![
            planned(7, 50, 100, true),
            planned(7, 51, 100, false),
            planned(7, 52, 100, false),
        ],
        &metrics,
    );
    let kept: Vec<LaneKey> = kept.iter().map(|plan| plan.key).collect();
    assert_eq!(
        kept,
        vec![settled.iter().copied().next().unwrap_or(dead_key)]
    );
    assert_eq!(rejected.take_dead(), vec![dead_key]);
    let raised = planned(7, 51, 101, false);
    assert_eq!(raised.key, exhausted_key);
    assert_eq!(
        rejected.hold_out(vec![raised], &metrics).len(),
        1,
        "a spent cap holds the claim only until a later voucher raises it"
    );
    Ok(())
}

/// Only a revert and a refused send count as redemption failures (#2154).
/// An unconfirmed chunk, or a send whose fate is unknown, may have mined, so
/// each counts only into its `onchain_tx_*` bucket (#2568).
#[test]
fn only_reverts_and_refused_sends_are_redemption_failures() {
    use alloy::providers::PendingTransactionError;
    use alloy::transports::TransportErrorKind;

    let tx_hash = B256::repeat_byte(0x17);
    let last_lookup = || "no receipt yet".to_owned();

    assert!(is_redemption_failure(&TxOutcome::Reverted(blank_receipt())));
    assert!(is_redemption_failure(&TxOutcome::SendErr(
        TransportErrorKind::custom_str("rejected").into()
    )));
    assert!(!is_redemption_failure(&TxOutcome::Landed(blank_receipt())));
    assert!(!is_redemption_failure(&TxOutcome::MaybeBroadcast(
        TransportErrorKind::custom_str("connection reset").into()
    )));
    assert!(!is_redemption_failure(&TxOutcome::ReceiptErr {
        error: PendingTransactionError::TransportError(TransportErrorKind::custom_str(
            "error code 26: Unknown block"
        )),
        tx_hash,
        last_lookup: last_lookup(),
    }));
    assert!(!is_redemption_failure(&TxOutcome::Timeout {
        tx_hash,
        last_lookup: last_lookup(),
    }));
}

/// A minimal receipt for outcome classification tests, which read only the
/// `TxOutcome` variant.
fn blank_receipt() -> alloy::rpc::types::TransactionReceipt {
    alloy::rpc::types::TransactionReceipt {
        inner: alloy::consensus::ReceiptEnvelope::Eip1559(alloy::consensus::ReceiptWithBloom {
            receipt: alloy::consensus::Receipt {
                status: alloy::consensus::Eip658Value::Eip658(true),
                cumulative_gas_used: 0,
                logs: Vec::new(),
            },
            logs_bloom: alloy::primitives::Bloom::ZERO,
        }),
        transaction_hash: B256::ZERO,
        transaction_index: None,
        block_hash: None,
        block_number: None,
        gas_used: 0,
        effective_gas_price: 0,
        blob_gas_used: None,
        blob_gas_price: None,
        from: Address::ZERO,
        to: None,
        contract_address: None,
    }
}

/// #2340: every `redeemMany` outcome but a landed one parks a hinted lane,
/// the unconfirmed ones included.
#[test]
fn every_outcome_but_landed_is_a_chain_fault() {
    use alloy::providers::PendingTransactionError;
    use alloy::transports::TransportErrorKind;

    let tx_hash = B256::repeat_byte(0x17);
    let last_lookup = || "no receipt yet".to_owned();

    assert!(!is_chain_fault(&TxOutcome::Landed(blank_receipt())));
    assert!(is_chain_fault(&TxOutcome::Reverted(blank_receipt())));
    assert!(is_chain_fault(&TxOutcome::SendErr(
        TransportErrorKind::custom_str("rejected").into()
    )));
    assert!(is_chain_fault(&TxOutcome::MaybeBroadcast(
        TransportErrorKind::custom_str("connection reset").into()
    )));
    assert!(is_chain_fault(&TxOutcome::ReceiptErr {
        error: PendingTransactionError::TransportError(TransportErrorKind::custom_str(
            "error code 26: Unknown block"
        )),
        tx_hash,
        last_lookup: last_lookup(),
    }));
    assert!(is_chain_fault(&TxOutcome::Timeout {
        tx_hash,
        last_lookup: last_lookup(),
    }));
}

/// The whole point of the pre-redeem read (#2076): a lane the chain already
/// shows settled to its claim value leaves the redeem batch, and a survivor's
/// `unredeemed` is recomputed from the fresh read rather than the stale plan.
#[tokio::test]
async fn reconcile_drops_a_lane_the_chain_already_settled() -> Result<()> {
    let metrics = Arc::new(Metrics::new());
    let (contract, _asserter) = mocked_getwatermarks_pool(&[vec![1_000, 400]]);
    let plans = vec![planned(1, 0, 1_000, false), planned(1, 1, 1_000, false)];

    let (kept, read_failed) = reconcile_onchain_watermarks(&contract, plans, &metrics).await;
    assert!(!read_failed, "every batch landed");

    assert_eq!(kept.len(), 1, "the settled lane leaves the batch");
    let survivor = kept
        .first()
        .ok_or_else(|| anyhow::anyhow!("one lane survives"))?;
    assert_eq!(survivor.key.signer, Address::from([1u8; 20]));
    assert_eq!(
        survivor.unredeemed,
        U256::from(600u64),
        "recomputed from the fresh on-chain paid (1000 owed − 400 paid)"
    );
    let text = metrics.encode()?;
    anyhow::ensure!(
        text.lines()
            .any(|l| l == "decdn_redemption_reconciled_skip_total 1"),
        "{text}"
    );
    Ok(())
}

/// Fail-open: a read the node could not make never holds up a redemption.
#[tokio::test]
async fn reconcile_fails_open_on_a_read_error() -> Result<()> {
    let metrics = Arc::new(Metrics::new());
    // An empty queue makes the mocked transport error on the first call.
    let (contract, _asserter) = mocked_getwatermarks_pool(&[]);
    let plans = vec![planned(1, 0, 1_000, false), planned(1, 1, 2_000, false)];

    let (kept, read_failed) = reconcile_onchain_watermarks(&contract, plans, &metrics).await;
    assert!(read_failed, "a batch failed");

    assert_eq!(kept.len(), 2, "every lane survives an unreadable batch");
    assert_eq!(
        kept.iter().map(|p| p.unredeemed).collect::<Vec<_>>(),
        vec![U256::from(1_000u64), U256::from(2_000u64)]
    );
    let text = metrics.encode()?;
    anyhow::ensure!(
        text.lines()
            .any(|l| l == "decdn_redemption_reconciled_skip_total 0"),
        "{text}"
    );
    Ok(())
}

/// An under-returning batch reconciles the prefix and keeps the unread tail.
#[tokio::test]
async fn reconcile_pairs_the_prefix_on_a_short_return() -> Result<()> {
    let metrics = Arc::new(Metrics::new());
    let (contract, _asserter) = mocked_getwatermarks_pool(&[vec![1_000]]);
    let plans = vec![planned(1, 0, 1_000, false), planned(1, 1, 2_000, false)];

    let (kept, read_failed) = reconcile_onchain_watermarks(&contract, plans, &metrics).await;
    assert!(read_failed, "a short return is a failed read");

    assert_eq!(kept.len(), 1, "the read lane is settled and drops");
    let survivor = kept
        .first()
        .ok_or_else(|| anyhow::anyhow!("the unread lane survives"))?;
    assert_eq!(survivor.key.signer, Address::from([1u8; 20]));
    assert_eq!(
        survivor.unredeemed,
        U256::from(2_000u64),
        "the unread lane is kept unchanged"
    );
    Ok(())
}

/// Spanning `WATERMARK_READ_BATCH_MAX` splits the read, and a later batch
/// that fails keeps the savings from the batches that landed: the settled
/// lane in batch 1 still leaves the redeem set even though batch 2 errored.
#[tokio::test]
async fn reconcile_keeps_the_first_batch_when_a_later_one_fails() -> Result<()> {
    let metrics = Arc::new(Metrics::new());
    // Batch 1 reads in full (its first lane settled); batch 2 has no queued
    // response, so the mocked transport errors on it.
    let mut first = vec![0; WATERMARK_READ_BATCH_MAX];
    if let Some(head) = first.first_mut() {
        *head = 1_000;
    }
    let (contract, _asserter) = mocked_getwatermarks_pool(&[first]);
    let plans: Vec<PlannedLane> = (0..=WATERMARK_READ_BATCH_MAX)
        .map(|i| planned(1, u8::try_from(i % 251).unwrap_or(0), 1_000, false))
        .collect();

    let (kept, read_failed) = reconcile_onchain_watermarks(&contract, plans, &metrics).await;
    assert!(read_failed, "a batch failed");

    assert_eq!(
        kept.len(),
        WATERMARK_READ_BATCH_MAX,
        "only the settled lane from the batch that landed is dropped; the \
         unread tail survives the failed batch"
    );
    let text = metrics.encode()?;
    anyhow::ensure!(
        text.lines()
            .any(|l| l == "decdn_redemption_reconciled_skip_total 1"),
        "{text}"
    );
    Ok(())
}

/// A short return in an early batch stops the read there: the prefix it did
/// deliver reconciles and every later lane is kept unchanged.
#[tokio::test]
async fn reconcile_stops_at_a_short_early_batch() -> Result<()> {
    let metrics = Arc::new(Metrics::new());
    // Batch 1 under-returns (2 lanes for 512), so batch 2 is never issued.
    let (contract, asserter) = mocked_getwatermarks_pool(&[vec![1_000, 1_000], vec![1_000]]);
    let plans: Vec<PlannedLane> = (0..=WATERMARK_READ_BATCH_MAX)
        .map(|i| planned(1, u8::try_from(i % 251).unwrap_or(0), 1_000, false))
        .collect();

    let (kept, read_failed) = reconcile_onchain_watermarks(&contract, plans, &metrics).await;
    assert!(read_failed, "a short return is a failed read");

    assert_eq!(
        kept.len(),
        WATERMARK_READ_BATCH_MAX - 1,
        "the two lanes the short batch covered are settled and drop"
    );
    assert_eq!(
        asserter.read_q().len(),
        1,
        "the second batch is never issued after a short return"
    );
    Ok(())
}

/// Two batches that both land. This is what pins the chunking itself: the
/// mock returns whatever is queued regardless of how many triples were
/// asked for, so a test whose batches never both succeed passes just as
/// well against an implementation that does not chunk at all. Putting the
/// settled lane in the *second* batch, and requiring the queue to be
/// drained, fixes the call count, the batch size, the accumulation across
/// batches and the cross-batch pairing offset at once.
#[tokio::test]
async fn reconcile_reads_every_batch_and_pairs_across_the_boundary() -> Result<()> {
    let metrics = Arc::new(Metrics::new());
    // Batch 1: 512 untouched lanes. Batch 2: the single settled lane.
    let (contract, asserter) =
        mocked_getwatermarks_pool(&[vec![0; WATERMARK_READ_BATCH_MAX], vec![1_000]]);
    let plans: Vec<PlannedLane> = (0..=WATERMARK_READ_BATCH_MAX)
        .map(|i| planned(1, u8::try_from(i % 251).unwrap_or(0), 1_000, false))
        .collect();

    let (kept, read_failed) = reconcile_onchain_watermarks(&contract, plans, &metrics).await;
    assert!(!read_failed, "every batch landed");

    assert_eq!(
        asserter.read_q().len(),
        0,
        "both batches are issued; an unchunked read would leave one queued"
    );
    assert_eq!(
        kept.len(),
        WATERMARK_READ_BATCH_MAX,
        "the lane settled in the SECOND batch is the one dropped"
    );
    let text = metrics.encode()?;
    for expected in [
        "decdn_redemption_reconciled_skip_total 1",
        "decdn_redemption_reconcile_ok_total 2",
        "decdn_redemption_reconcile_failures_total 0",
    ] {
        anyhow::ensure!(text.lines().any(|l| l == expected), "{expected}\n{text}");
    }
    Ok(())
}

/// A batch that fails stops the read: no later batch is issued, so a lane
/// settled beyond the failure is never paired against the wrong plan.
#[tokio::test]
async fn reconcile_stops_at_a_failed_middle_batch() -> Result<()> {
    let metrics = Arc::new(Metrics::new());
    // Batch 1 lands. Batch 2 has no queued response and errors. Batch 3's
    // response stays queued, proving the read stopped rather than skipped.
    let (contract, asserter) = mocked_getwatermarks_pool(&[vec![0; WATERMARK_READ_BATCH_MAX]]);
    let plans: Vec<PlannedLane> = (0..=2 * WATERMARK_READ_BATCH_MAX)
        .map(|i| planned(1, u8::try_from(i % 251).unwrap_or(0), 1_000, false))
        .collect();

    let (kept, read_failed) = reconcile_onchain_watermarks(&contract, plans, &metrics).await;
    assert!(read_failed, "a batch failed");

    assert_eq!(
        asserter.read_q().len(),
        0,
        "batch 1 consumed the only queued response"
    );
    assert_eq!(
        kept.len(),
        2 * WATERMARK_READ_BATCH_MAX + 1,
        "batch 1 found nothing settled and batches 2-3 were never read, so \
         every lane survives"
    );
    let text = metrics.encode()?;
    for expected in [
        "decdn_redemption_reconcile_ok_total 1",
        "decdn_redemption_reconcile_failures_total 1",
    ] {
        anyhow::ensure!(text.lines().any(|l| l == expected), "{expected}\n{text}");
    }
    Ok(())
}

/// A return LONGER than the batch proves the decoder and the chain disagree
/// about the return shape, so its values pair with nothing reliably. The
/// batch fails rather than dropping a lane on data it cannot trust.
#[tokio::test]
async fn reconcile_fails_the_batch_on_an_over_return() -> Result<()> {
    let metrics = Arc::new(Metrics::new());
    // Three lanes for a two-plan batch, the first of them "settled".
    let (contract, _asserter) = mocked_getwatermarks_pool(&[vec![1_000, 1_000, 1_000]]);
    let plans = vec![planned(1, 0, 1_000, false), planned(1, 1, 1_000, false)];

    let (kept, read_failed) = reconcile_onchain_watermarks(&contract, plans, &metrics).await;
    assert!(read_failed, "an over-return is a failed read");

    assert_eq!(
        kept.len(),
        2,
        "no lane is dropped on a return the decoder cannot trust"
    );
    let text = metrics.encode()?;
    for expected in [
        "decdn_redemption_reconciled_skip_total 0",
        "decdn_redemption_reconcile_failures_total 1",
    ] {
        anyhow::ensure!(text.lines().any(|l| l == expected), "{expected}\n{text}");
    }
    Ok(())
}

/// The idle steady state issues no `eth_call` at all.
#[tokio::test]
async fn reconcile_empty_plans_issues_no_call() {
    let metrics = Arc::new(Metrics::new());
    let (contract, asserter) = mocked_getwatermarks_pool(&[vec![1]]);

    let (kept, read_failed) = reconcile_onchain_watermarks(&contract, vec![], &metrics).await;
    assert!(!read_failed, "no batch was issued");

    assert!(kept.is_empty());
    assert_eq!(
        asserter.read_q().len(),
        1,
        "the queued getWatermarks response is untouched by an empty plan set"
    );
}

/// A sub-floor hint issues no `getWatermarks` call (#2217): the floor runs
/// on the cached values before the read, and a set that fails it there
/// cannot pass it after the read.
#[tokio::test]
async fn a_sub_floor_plan_set_reads_nothing_from_the_chain() -> Result<()> {
    use decdn_incentive::MemoryPoolStateStore;

    let metrics = Arc::new(Metrics::new());
    let store: Arc<dyn PoolStateStore> = Arc::new(MemoryPoolStateStore::new());
    let (contract, asserter) = mocked_getwatermarks_pool(&[vec![0]]);

    let faulted = redeem_planned_lanes(
        &contract,
        &store,
        vec![planned(1, 0, 10, false)],
        SELLER,
        floors(U256::from(1_000_000u64)),
        300,
        true,
        &metrics,
        &open_pools(),
        &test_recorder(),
        &RejectedClaims::default(),
    )
    .await;

    assert!(!faulted, "a deferred set is not a chain fault");

    assert_eq!(
        asserter.read_q().len(),
        1,
        "the queued getWatermarks response is untouched by a sub-floor set"
    );
    let text = metrics.encode()?;
    for expected in [
        "decdn_redemption_reconcile_ok_total 0",
        "decdn_redemption_reconcile_failures_total 0",
    ] {
        anyhow::ensure!(text.lines().any(|l| l == expected), "{expected}\n{text}");
    }
    Ok(())
}

/// A set whose cached total clears the floor reads every lane, even a lane
/// whose cached chunk fails the floor: the read can drop a lane, shrink the
/// chunk count and re-pack the rest into a chunk that clears. Here the cap
/// of 2 deals `[whale, b]` and `[a]`; `[a]` alone is below the floor, but
/// `[a, b]` clears it once the read drops the whale. A read of only the
/// first chunk would see a short return and count a reconcile failure.
#[tokio::test]
async fn a_set_that_clears_the_floor_in_total_reads_every_lane() -> Result<()> {
    use decdn_incentive::MemoryPoolStateStore;

    let metrics = Arc::new(Metrics::new());
    let store: Arc<dyn PoolStateStore> = Arc::new(MemoryPoolStateStore::new());
    // The chain shows every lane settled, so nothing reaches `redeemMany`.
    let (contract, asserter) = mocked_getwatermarks_pool(&[vec![1_000_000, 300_000, 300_000]]);

    let faulted = redeem_planned_lanes(
        &contract,
        &store,
        vec![
            planned(1, 0, 1_000_000, false),
            planned(1, 1, 300_000, false),
            planned(1, 2, 300_000, false),
        ],
        SELLER,
        floors(U256::from(500_000u64)),
        2,
        true,
        &metrics,
        &open_pools(),
        &test_recorder(),
        &RejectedClaims::default(),
    )
    .await;

    assert!(
        !faulted,
        "a set the chain shows settled is not a chain fault"
    );
    assert_eq!(asserter.read_q().len(), 0, "the one read was issued");
    let text = metrics.encode()?;
    for expected in [
        "decdn_redemption_reconcile_ok_total 1",
        "decdn_redemption_reconcile_failures_total 0",
        "decdn_redemption_reconciled_skip_total 3",
    ] {
        anyhow::ensure!(text.lines().any(|l| l == expected), "{expected}\n{text}");
    }
    Ok(())
}

/// A zero floor always passes the floor gate, so every lane is still
/// reconciled against the chain.
#[tokio::test]
async fn a_zero_floor_still_reads_every_lane() -> Result<()> {
    use decdn_incentive::MemoryPoolStateStore;

    let metrics = Arc::new(Metrics::new());
    let store: Arc<dyn PoolStateStore> = Arc::new(MemoryPoolStateStore::new());
    // Both dust lanes read as settled, so nothing reaches `redeemMany`.
    let (contract, asserter) = mocked_getwatermarks_pool(&[vec![1, 1]]);

    let faulted = redeem_planned_lanes(
        &contract,
        &store,
        vec![planned(1, 0, 1, false), planned(1, 1, 1, false)],
        SELLER,
        floors(U256::ZERO),
        300,
        false,
        &metrics,
        &open_pools(),
        &test_recorder(),
        &RejectedClaims::default(),
    )
    .await;

    assert!(
        !faulted,
        "a set the chain shows settled is not a chain fault"
    );
    assert_eq!(asserter.read_q().len(), 0, "the dust lanes were read");
    let text = metrics.encode()?;
    for expected in [
        "decdn_redemption_reconcile_ok_total 1",
        "decdn_redemption_reconciled_skip_total 2",
    ] {
        anyhow::ensure!(text.lines().any(|l| l == expected), "{expected}\n{text}");
    }
    Ok(())
}

/// A settlement service over `contract` and `store`, built without
/// `bootstrap`: no redemption task runs, so `shutdown` goes straight to
/// `final_redeem_sweep`. The paid cache and pool projection start empty, so
/// planning treats the whole claim as unredeemed and fails open on the pool.
fn shutdown_service<P: Provider + Clone + 'static>(
    contract: PaymentPool::PaymentPoolInstance<P>,
    deployment: Deployment,
    store: Arc<dyn PoolStateStore>,
    self_address: Address,
    redeem_threshold: U256,
    metrics: Arc<Metrics>,
) -> PoolSettlementService<P> {
    let (redeem_tx, _redeem_rx) = mpsc::channel(1);
    PoolSettlementService {
        contract,
        deployment,
        _redeem_tx: redeem_tx,
        store,
        paid: PaidWatermarks::default(),
        self_address,
        floors: floors(redeem_threshold),
        redeem_max_vouchers_per_tx: 300,
        metrics,
        pool_view: open_pools(),
        recorder: test_recorder(),
        rejected: RejectedClaims::default(),
        schedule: RedeemSchedule::default(),
        redeemer: std::sync::Mutex::new(None),
        refresher: tokio::spawn(async {}),
    }
}

/// A recorder over a throwaway in-memory ledger, for tests that exercise the
/// redemption path and not the ledger.
fn test_recorder() -> SettlementRecorder {
    SettlementRecorder::new(
        Arc::new(decdn_incentive::MemorySettlementLedger::default()),
        Address::from([20u8; 20]),
        crate::settlement_ledger::LedgerSource {
            deployment: decdn_incentive::Deployment {
                chain_id: 31_337,
                payment_pool: Address::ZERO,
            },
            usdc: Address::ZERO,
            operator_bps: 6_000,
        },
        Arc::new(Metrics::new()),
    )
}

/// Persist one lane that provider `[20; 20]` holds. The lane is registered
/// (at terms above its own), so its plan carries no `CapabilityReg`
/// and needs no `owner_sig`. Returns the provider address and what the lane
/// is owed.
fn seed_one_owed_lane(store: &dyn PoolStateStore) -> Result<(Address, U256)> {
    let mut st = signed_lane_state(1, 10, 20, None);
    st.registered_until = u64::MAX;
    st.registered_cap = u64::MAX;
    store.record(&st)?;
    Ok((Address::from([20u8; 20]), st.owed()))
}

/// A fresh in-memory store holding the lane from [`seed_one_owed_lane`].
fn store_with_one_owed_lane() -> Result<(Arc<dyn PoolStateStore>, Address, U256)> {
    let store: Arc<dyn PoolStateStore> = Arc::new(decdn_incentive::MemoryPoolStateStore::new());
    let (me, owed) = seed_one_owed_lane(store.as_ref())?;
    Ok((store, me, owed))
}

/// An in-memory lane store whose `flush` always fails. With a receiver it first
/// waits until the test drops the sender, as a write to a disk that does not
/// answer.
struct FailingFlushStore(
    decdn_incentive::MemoryPoolStateStore,
    Option<std::sync::Mutex<std::sync::mpsc::Receiver<()>>>,
);

impl PoolStateStore for FailingFlushStore {
    fn load_all(&self) -> Result<Vec<LaneState>, StoreError> {
        self.0.load_all()
    }

    fn record(&self, state: &LaneState) -> Result<(), StoreError> {
        self.0.record(state)
    }

    fn forget(&self, key: LaneKey) -> Result<(), StoreError> {
        self.0.forget(key)
    }

    fn get(&self, key: LaneKey) -> Result<Option<LaneState>, StoreError> {
        self.0.get(key)
    }

    fn set_paid_cumulative(&self, key: LaneKey, paid_cumulative: U256) -> Result<(), StoreError> {
        self.0.set_paid_cumulative(key, paid_cumulative)
    }

    fn flush(&self) -> Result<(), StoreError> {
        if let Some(hung) = &self.1 {
            let _ = hung.lock().map(|hung| hung.recv());
        }
        Err(StoreError::Backend("flush refused".into()))
    }
}

/// `final_redeem_sweep` applies the configured floor: a lane whose
/// unredeemed value is below `redeem_threshold` is left alone at shutdown.
/// The floor gate returns before the pre-submit `getWatermarks` read, so the
/// queued response stays unconsumed and no `redeemMany` is built.
#[tokio::test]
async fn shutdown_sweep_leaves_a_sub_floor_lane_unread() -> Result<()> {
    let metrics = Arc::new(Metrics::new());
    let (store, me, owed) = store_with_one_owed_lane()?;
    let (contract, asserter) = mocked_getwatermarks_pool(&[vec![0]]);
    let svc = shutdown_service(
        contract,
        test_deployment(),
        store,
        me,
        owed + U256::from(1u64),
        Arc::clone(&metrics),
    );

    svc.shutdown(Duration::from_secs(5)).await;

    assert_eq!(
        asserter.read_q().len(),
        1,
        "the queued getWatermarks response is untouched by a sub-floor lane"
    );
    let text = metrics.encode()?;
    for expected in [
        format!("decdn_unredeemed_usdc {owed}"),
        "decdn_redemption_reconcile_ok_total 0".to_owned(),
        "decdn_redemption_failures_total 0".to_owned(),
    ] {
        anyhow::ensure!(text.lines().any(|l| l == expected), "{expected}\n{text}");
    }
    Ok(())
}

/// Two services that share one `Metrics` settle two `PaymentPool` deployments:
/// a sweep of the second, which has no lane, keeps the first one's unredeemed
/// total in `decdn_unredeemed_usdc`.
#[tokio::test]
async fn a_second_pools_sweep_keeps_the_first_pools_unredeemed_total() -> Result<()> {
    let metrics = Arc::new(Metrics::new());
    let (store, me, owed) = store_with_one_owed_lane()?;
    let floor = owed + U256::from(1u64);
    let (contract, _asserter) = mocked_getwatermarks_pool(&[]);
    let owing = shutdown_service(
        contract.clone(),
        test_deployment(),
        store,
        me,
        floor,
        Arc::clone(&metrics),
    );
    let settled = shutdown_service(
        contract,
        Deployment {
            payment_pool: Address::from([0xBB; 20]),
            ..test_deployment()
        },
        Arc::new(decdn_incentive::MemoryPoolStateStore::new()),
        me,
        floor,
        Arc::clone(&metrics),
    );

    owing.shutdown(Duration::from_secs(5)).await;
    settled.shutdown(Duration::from_secs(5)).await;

    let text = metrics.encode()?;
    let expected = format!("decdn_unredeemed_usdc {owed}");
    anyhow::ensure!(text.lines().any(|l| l == expected), "{expected}\n{text}");
    Ok(())
}

/// A sweep that plans no lane takes its deployment's share out of both
/// settlement gauges and leaves another deployment's share in them.
#[tokio::test]
async fn an_empty_sweep_drops_its_shares_from_both_gauges() -> Result<()> {
    let metrics = Arc::new(Metrics::new());
    let other = Deployment {
        payment_pool: Address::from([0xBB; 20]),
        ..test_deployment()
    };
    metrics.set_unredeemed_usdc(other, U256::from(7u64));
    metrics.set_pool_deposit_usdc(other, Some(U256::from(40u64)));

    // Two lanes on one pool, whose deposit counts once.
    let store: Arc<dyn PoolStateStore> = Arc::new(decdn_incentive::MemoryPoolStateStore::new());
    let lane = owed_lane(1, 100);
    store.record(&lane)?;
    store.record(&owed_lane(2, 100))?;
    let (contract, _asserter) = mocked_getwatermarks_pool(&[]);
    // The floor is out of reach, so no sweep makes a chain call.
    let service = |store: Arc<dyn PoolStateStore>| {
        shutdown_service(
            contract.clone(),
            test_deployment(),
            store,
            lane.provider,
            U256::MAX,
            Arc::clone(&metrics),
        )
    };

    let owing = service(store);
    owing
        .pool_view
        .record_read(lane.pool_id, status(250, Lifecycle::Open));
    owing.shutdown(Duration::from_secs(5)).await;
    ensure_metric_lines(
        &metrics,
        &["decdn_unredeemed_usdc 207", "decdn_pool_deposit_usdc 290"],
    )?;

    let settled = service(Arc::new(decdn_incentive::MemoryPoolStateStore::new()));
    settled.shutdown(Duration::from_secs(5)).await;
    ensure_metric_lines(
        &metrics,
        &["decdn_unredeemed_usdc 7", "decdn_pool_deposit_usdc 40"],
    )
}

/// `final_redeem_sweep` passes a lane owed exactly `redeem_threshold` on to
/// the pre-submit reconcile. The chain reports the lane settled, so nothing
/// reaches `redeemMany`.
#[tokio::test]
async fn shutdown_sweep_reconciles_a_lane_at_the_floor() -> Result<()> {
    let metrics = Arc::new(Metrics::new());
    let (store, me, owed) = store_with_one_owed_lane()?;
    let (contract, asserter) = mocked_getwatermarks_pool(&[vec![u64::try_from(owed)?]]);
    let svc = shutdown_service(
        contract,
        test_deployment(),
        store,
        me,
        owed,
        Arc::clone(&metrics),
    );

    svc.shutdown(Duration::from_secs(5)).await;

    assert_eq!(asserter.read_q().len(), 0, "the lane was read");
    let text = metrics.encode()?;
    for expected in [
        "decdn_redemption_reconcile_ok_total 1",
        "decdn_redemption_reconcile_failures_total 0",
        "decdn_redemption_reconciled_skip_total 1",
        "decdn_onchain_tx_send_failed_total 0",
        "decdn_redemption_failures_total 0",
    ] {
        anyhow::ensure!(text.lines().any(|l| l == expected), "{expected}\n{text}");
    }
    Ok(())
}

/// `final_redeem_sweep` submits a `redeemMany` for an unsettled lane at the
/// floor. The first RPC call the send makes fails, so the send counts one
/// refused send and one redemption failure.
#[tokio::test]
async fn shutdown_sweep_submits_redeem_many_for_an_unsettled_lane() -> Result<()> {
    let metrics = Arc::new(Metrics::new());
    let (store, me, owed) = store_with_one_owed_lane()?;
    let (contract, asserter) = mocked_getwatermarks_pool(&[vec![0]]);
    asserter.push_failure(alloy_json_rpc::ErrorPayload::internal_error());
    let svc = shutdown_service(
        contract,
        test_deployment(),
        store,
        me,
        owed,
        Arc::clone(&metrics),
    );

    svc.shutdown(Duration::from_secs(5)).await;

    assert_eq!(
        asserter.read_q().len(),
        0,
        "the lane was read and the send tried"
    );
    let text = metrics.encode()?;
    for expected in [
        "decdn_redemption_reconcile_ok_total 1",
        "decdn_lane_flush_failures_total 0",
        "decdn_onchain_tx_send_failed_total 1",
        "decdn_redemption_failures_total 1",
    ] {
        anyhow::ensure!(text.lines().any(|l| l == expected), "{expected}\n{text}");
    }
    Ok(())
}

/// `final_redeem_sweep` does not let a failed lane-store flush stop the
/// submit: the shutdown sweep still sends `redeemMany` for an unsettled lane
/// at the floor.
#[tokio::test]
async fn shutdown_sweep_redeems_despite_a_failed_flush() -> Result<()> {
    shutdown_sweep_redeems_past_a_flush(None).await
}

/// Nor a flush that does not end, as on a disk that does not answer: the sweep
/// leaves it behind well inside the shutdown deadline.
#[tokio::test]
async fn shutdown_sweep_redeems_despite_a_flush_that_hangs() -> Result<()> {
    let (_hold, hung) = std::sync::mpsc::channel();
    shutdown_sweep_redeems_past_a_flush(Some(std::sync::Mutex::new(hung))).await
}

/// Shut a service down over one owed lane and a [`FailingFlushStore`] with
/// `hangs`, and check that the lane's `redeemMany` was tried.
async fn shutdown_sweep_redeems_past_a_flush(
    hangs: Option<std::sync::Mutex<std::sync::mpsc::Receiver<()>>>,
) -> Result<()> {
    let metrics = Arc::new(Metrics::new());
    let store: Arc<dyn PoolStateStore> = Arc::new(FailingFlushStore(
        decdn_incentive::MemoryPoolStateStore::new(),
        hangs,
    ));
    let (me, owed) = seed_one_owed_lane(store.as_ref())?;
    let (contract, asserter) = mocked_getwatermarks_pool(&[vec![0]]);
    asserter.push_failure(alloy_json_rpc::ErrorPayload::internal_error());
    let svc = shutdown_service(
        contract,
        test_deployment(),
        store,
        me,
        owed,
        Arc::clone(&metrics),
    );

    svc.shutdown(Duration::from_secs(15)).await;

    assert_eq!(
        asserter.read_q().len(),
        0,
        "the lane was read and the send tried"
    );
    let text = metrics.encode()?;
    for expected in [
        "decdn_lane_flush_failures_total 1",
        "decdn_onchain_tx_send_failed_total 1",
        "decdn_redemption_failures_total 1",
    ] {
        anyhow::ensure!(text.lines().any(|l| l == expected), "{expected}\n{text}");
    }
    Ok(())
}

/// A lane this node provides, owed value, with capability `expiry`.
fn expiring_lane(signer: u8, expiry: u64) -> LaneState {
    let mut st = signed_lane_state(1, signer, 20, None);
    st.expiry = expiry;
    st
}

/// An in-memory lane store that counts `load_all` calls and fails every
/// call after the first `ok_loads`.
struct CountingLoadStore {
    inner: decdn_incentive::MemoryPoolStateStore,
    loads: std::sync::atomic::AtomicUsize,
    ok_loads: usize,
}

impl CountingLoadStore {
    fn new(ok_loads: usize) -> Arc<Self> {
        Arc::new(Self {
            inner: decdn_incentive::MemoryPoolStateStore::new(),
            loads: std::sync::atomic::AtomicUsize::new(0),
            ok_loads,
        })
    }

    fn loads(&self) -> usize {
        self.loads.load(std::sync::atomic::Ordering::SeqCst)
    }
}

impl PoolStateStore for CountingLoadStore {
    fn load_all(&self) -> Result<Vec<LaneState>, StoreError> {
        let n = self.loads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if n < self.ok_loads {
            self.inner.load_all()
        } else {
            Err(StoreError::Backend("load refused".into()))
        }
    }

    fn record(&self, state: &LaneState) -> Result<(), StoreError> {
        self.inner.record(state)
    }

    fn forget(&self, key: LaneKey) -> Result<(), StoreError> {
        self.inner.forget(key)
    }

    fn get(&self, key: LaneKey) -> Result<Option<LaneState>, StoreError> {
        self.inner.get(key)
    }

    fn flush(&self) -> Result<(), StoreError> {
        self.inner.flush()
    }
}

/// The pool the redeemer tests settle.
fn test_deployment() -> Deployment {
    Deployment {
        chain_id: 31_337,
        payment_pool: Address::ZERO,
    }
}

/// An activity clock that holds no voucher stamp, so every lane reads idle,
/// with idle period `idle_secs`.
fn no_activity(idle_secs: u64) -> LaneActivity {
    LaneActivity {
        clock: LaneActivityClock::empty(),
        deployment: test_deployment(),
        idle_secs,
    }
}

/// Spawn `redeemer_loop` with self-tick `interval` and chunk floor `floor`,
/// its idle floor equal, and an hour-long idle period, so no idle wake fires
/// within a test. With a one-hour tick, only a hint makes it act. Returns the
/// hint sender (drop it to end the loop) and the loop's handle.
fn spawn_redeemer<P: Provider + Clone + 'static>(
    contract: PaymentPool::PaymentPoolInstance<P>,
    store: Arc<dyn PoolStateStore>,
    floor: U256,
    interval: Duration,
    metrics: Arc<Metrics>,
) -> (mpsc::Sender<LaneKey>, JoinHandle<()>) {
    spawn_redeemer_with(
        contract,
        store,
        floors(floor),
        no_activity(3_600),
        interval,
        metrics,
    )
}

/// A dust cap with no handler, which drops nothing.
fn no_dust_cap() -> DustCap {
    DustCap {
        handler: Weak::new(),
        keep: MAX_DUST_LANES,
    }
}

/// [`spawn_redeemer`] with explicit floors and activity clock.
fn spawn_redeemer_with<P: Provider + Clone + 'static>(
    contract: PaymentPool::PaymentPoolInstance<P>,
    store: Arc<dyn PoolStateStore>,
    floors: RedeemFloors,
    activity: LaneActivity,
    interval: Duration,
    metrics: Arc<Metrics>,
) -> (mpsc::Sender<LaneKey>, JoinHandle<()>) {
    let dust_cap = no_dust_cap();
    spawn_redeemer_capped(
        contract, store, floors, activity, interval, metrics, dust_cap,
    )
}

/// [`spawn_redeemer_with`] and an explicit dust cap.
fn spawn_redeemer_capped<P: Provider + Clone + 'static>(
    contract: PaymentPool::PaymentPoolInstance<P>,
    store: Arc<dyn PoolStateStore>,
    floors: RedeemFloors,
    activity: LaneActivity,
    interval: Duration,
    metrics: Arc<Metrics>,
    dust_cap: DustCap,
) -> (mpsc::Sender<LaneKey>, JoinHandle<()>) {
    let (tx, rx) = mpsc::channel(8);
    let handle = tokio::spawn(redeemer_loop(
        contract,
        store,
        PaidWatermarks::default(),
        Address::from([20u8; 20]),
        floors,
        300,
        interval,
        activity,
        rx,
        metrics,
        open_pools(),
        test_recorder(),
        RejectedClaims::default(),
        RedeemSchedule::default(),
        dust_cap,
    ));
    (tx, handle)
}

/// Record a registered lane for each signer in `signers`, all expiring at
/// `expiry`. Returns the first lane's key and the lanes' total owed value.
fn record_lanes(
    store: &dyn PoolStateStore,
    signers: std::ops::RangeInclusive<u8>,
    expiry: u64,
) -> Result<(LaneKey, U256)> {
    let mut first = None;
    let mut total = U256::ZERO;
    for signer in signers {
        let mut st = expiring_lane(signer, expiry);
        st.registered_until = u64::MAX;
        st.registered_cap = u64::MAX;
        total += st.owed();
        store.record(&st)?;
        first.get_or_insert(st.key());
    }
    Ok((first.context("at least one lane")?, total))
}

/// Wait up to 15 s for `done` to hold.
async fn await_until(what: &str, mut done: impl FnMut() -> Result<bool>) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(15);
    while !done()? {
        anyhow::ensure!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    Ok(())
}

/// Wait up to 15 s for `line` to appear in the encoded metrics.
async fn await_metric_line(metrics: &Metrics, line: &str) -> Result<()> {
    await_until(line, || Ok(metrics.encode()?.lines().any(|l| l == line))).await
}

/// Assert every line in `lines` is in the encoded metrics.
fn ensure_metric_lines(metrics: &Metrics, lines: &[&str]) -> Result<()> {
    let text = metrics.encode()?;
    for line in lines {
        anyhow::ensure!(text.lines().any(|l| l == *line), "{line}\n{text}");
    }
    Ok(())
}

/// #2233: several sub-floor lanes that together clear the chunk floor appear
/// after the loop starts. The hint schedules an idle wake one idle period
/// out, long before the next hourly self-tick. The idle sweep sends one
/// `redeemMany` for all of them, no earlier than the wake, and runs once.
#[tokio::test]
async fn sub_floor_lanes_are_redeemed_together_once_idle() -> Result<()> {
    let metrics = Arc::new(Metrics::new());
    let store = CountingLoadStore::new(usize::MAX);
    let (contract, asserter) = mocked_getwatermarks_pool(&[vec![0, 0, 0]]);
    // The redeemMany send fails at its first RPC call, so the send is metered.
    asserter.push_failure(alloy_json_rpc::ErrorPayload::internal_error());

    let lane_value = expiring_lane(1, 0).owed();
    let floor = lane_value * U256::from(3u64);
    let idle = 2;
    let (tx, handle) = spawn_redeemer_with(
        contract,
        Arc::clone(&store) as Arc<dyn PoolStateStore>,
        floors(floor),
        no_activity(idle),
        Duration::from_hours(1),
        Arc::clone(&metrics),
    );
    // Let the loop run its startup scan on the empty store.
    await_until("the startup scan", || Ok(store.loads() == 1)).await?;

    let (hinted, _) = record_lanes(store.as_ref(), 1..=3, u64::MAX)?;
    assert!(lane_value < floor, "each lane alone is below the floor");
    let hinted_at = unix_now();
    tx.send(hinted).await?;

    await_metric_line(&metrics, "decdn_onchain_tx_send_failed_total 1").await?;
    assert!(
        unix_now() >= hinted_at + idle,
        "the idle sweep runs no earlier than one idle period after the hint"
    );
    assert_eq!(asserter.read_q().len(), 0, "the chunk was read and sent");

    // Every lane is idle after the sweep, so nothing schedules another wake:
    // any second sweep would reach the empty mock queue and count a
    // reconcile failure.
    tokio::time::sleep(Duration::from_secs(2)).await;
    ensure_metric_lines(
        &metrics,
        &[
            "decdn_redemption_reconcile_ok_total 1",
            "decdn_redemption_reconcile_failures_total 0",
            "decdn_onchain_tx_send_failed_total 1",
        ],
    )?;
    assert_eq!(store.loads(), 2, "the startup scan and one idle sweep");

    drop(tx);
    handle.await?;
    Ok(())
}

/// Lanes persisted before the loop starts get an idle wake one idle period
/// after start. A set below both floors is swept once and left unredeemed:
/// the sweep reads nothing from the chain.
#[tokio::test]
async fn an_idle_set_below_both_floors_reads_nothing() -> Result<()> {
    let metrics = Arc::new(Metrics::new());
    let store = CountingLoadStore::new(usize::MAX);
    let (contract, asserter) = mocked_getwatermarks_pool(&[vec![0, 0]]);
    let (_, total) = record_lanes(store.as_ref(), 1..=2, u64::MAX)?;
    let (tx, handle) = spawn_redeemer_with(
        contract,
        Arc::clone(&store) as Arc<dyn PoolStateStore>,
        floors(total + U256::from(1u64)),
        no_activity(1),
        Duration::from_hours(1),
        Arc::clone(&metrics),
    );

    // Every sweep publishes the planned total, so this line marks the
    // idle sweep.
    await_metric_line(&metrics, &format!("decdn_unredeemed_usdc {total}")).await?;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(store.loads(), 2, "the startup scan and one idle sweep");
    drop(tx);
    handle.await?;
    assert_eq!(
        asserter.read_q().len(),
        1,
        "the queued getWatermarks response is untouched by a sub-floor set"
    );
    Ok(())
}

/// #2836: a lane whose whole value sits below the chunk floor, its payer
/// gone. One idle period after start the lane is idle and clears the idle
/// floor, so the idle sweep reads it and sends a one-lane `redeemMany`.
#[tokio::test]
async fn a_sub_floor_lane_is_redeemed_once_idle() -> Result<()> {
    let metrics = Arc::new(Metrics::new());
    let store = CountingLoadStore::new(usize::MAX);
    let (contract, asserter) = mocked_getwatermarks_pool(&[vec![0]]);
    // The redeemMany send fails at its first RPC call, so the send is metered.
    asserter.push_failure(alloy_json_rpc::ErrorPayload::internal_error());

    let st = owed_lane(1, IDLE_FLOOR);
    store.record(&st)?;
    let floors = RedeemFloors::new(U256::from(1_000_000u64), U256::from(IDLE_FLOOR));
    assert!(
        st.owed() < U256::from(1_000_000u64),
        "below the chunk floor"
    );
    let (tx, handle) = spawn_redeemer_with(
        contract,
        Arc::clone(&store) as Arc<dyn PoolStateStore>,
        floors,
        no_activity(1),
        Duration::from_hours(1),
        Arc::clone(&metrics),
    );

    await_metric_line(&metrics, "decdn_onchain_tx_send_failed_total 1").await?;
    ensure_metric_lines(&metrics, &["decdn_redemption_reconcile_ok_total 1"])?;
    assert_eq!(store.loads(), 2, "the startup scan and one idle sweep");

    drop(tx);
    handle.await?;
    Ok(())
}

/// A lane that just accepted a voucher is not idle, so a sweep leaves it below
/// the chunk floor even when it clears the idle floor: the sweeps read
/// nothing from the chain.
#[tokio::test]
async fn an_active_lane_waits_for_the_chunk_floor() -> Result<()> {
    let metrics = Arc::new(Metrics::new());
    let store = CountingLoadStore::new(usize::MAX);
    let (contract, asserter) = mocked_getwatermarks_pool(&[vec![0]]);
    let st = owed_lane(1, IDLE_FLOOR);
    store.record(&st)?;
    let activity = LaneActivity {
        clock: LaneActivityClock::with_stamped_lanes(&[crate::handlers::client::LaneId {
            deployment: test_deployment(),
            key: st.key(),
        }]),
        deployment: test_deployment(),
        idle_secs: 3_600,
    };
    let (tx, handle) = spawn_redeemer_with(
        contract,
        Arc::clone(&store) as Arc<dyn PoolStateStore>,
        RedeemFloors::new(U256::from(1_000_000u64), U256::from(IDLE_FLOOR)),
        activity,
        Duration::from_secs(1),
        Arc::clone(&metrics),
    );

    await_until("two self-tick sweeps", || Ok(store.loads() >= 3)).await?;
    drop(tx);
    handle.await?;
    assert_eq!(
        asserter.read_q().len(),
        1,
        "the queued getWatermarks response is untouched by an active lane"
    );
    Ok(())
}

/// A lane this node provides, owed `owed` micro-USDC, registered, with no
/// capability expiry in sight.
fn owed_lane(signer: u8, owed: u64) -> LaneState {
    let mut st = LaneState::hydrate(
        PoolId::from([1u8; 32]),
        Address::from([signer; 20]),
        Address::from([20u8; 20]),
        U256::from(10_000_000u64),
        u64::MAX,
        U256::from(owed),
        Some(sig_with_v(0)),
        decdn_incentive::LaneChain::NONE,
    );
    st.registered_until = u64::MAX;
    st.registered_cap = u64::MAX;
    st
}

/// A failed load at an idle wake drops the passed wake instead of re-firing
/// it: the loop parks until the next tick or hint.
#[tokio::test]
async fn a_failed_load_at_an_idle_wake_does_not_spin() -> Result<()> {
    let metrics = Arc::new(Metrics::new());
    // The startup scan succeeds; every later load fails.
    let store = CountingLoadStore::new(1);
    let (contract, _asserter) = mocked_getwatermarks_pool(&[]);
    let (_, total) = record_lanes(store.as_ref(), 1..=1, u64::MAX)?;
    let (tx, handle) = spawn_redeemer_with(
        contract,
        Arc::clone(&store) as Arc<dyn PoolStateStore>,
        floors(total),
        no_activity(1),
        Duration::from_hours(1),
        Arc::clone(&metrics),
    );

    await_until("the failed idle load", || Ok(store.loads() >= 2)).await?;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(store.loads(), 2, "the passed wake is not re-fired");

    drop(tx);
    handle.await?;
    Ok(())
}

/// The self-tick sweeps an owed lane that no hint and no cutoff names.
#[tokio::test]
async fn the_self_tick_sweeps_a_lane_without_a_hint() -> Result<()> {
    let metrics = Arc::new(Metrics::new());
    let store: Arc<dyn PoolStateStore> = Arc::new(decdn_incentive::MemoryPoolStateStore::new());
    let (contract, asserter) = mocked_getwatermarks_pool(&[vec![0]]);
    asserter.push_failure(alloy_json_rpc::ErrorPayload::internal_error());
    // A far-future expiry, so no cutoff wake fires within the test.
    let (_, total) = record_lanes(store.as_ref(), 1..=1, u64::MAX)?;
    let (tx, handle) = spawn_redeemer(
        contract,
        store,
        total,
        Duration::from_secs(1),
        Arc::clone(&metrics),
    );

    await_metric_line(&metrics, "decdn_onchain_tx_send_failed_total 1").await?;
    ensure_metric_lines(&metrics, &["decdn_redemption_reconcile_ok_total 1"])?;

    drop(tx);
    handle.await?;
    Ok(())
}

/// #2340: a hint whose redemption hits a chain fault parks its lane. The
/// first hint reads the watermark and its `redeemMany` send fails. Every
/// later hint for the lane is dropped and counted, and reads nothing: a
/// further read would reach the empty mock queue and count a reconcile
/// failure.
#[tokio::test]
async fn a_chain_fault_parks_the_lane_until_the_next_sweep() -> Result<()> {
    const HINTS: u64 = 4;
    let metrics = Arc::new(Metrics::new());
    let store: Arc<dyn PoolStateStore> = Arc::new(decdn_incentive::MemoryPoolStateStore::new());
    let (contract, asserter) = mocked_getwatermarks_pool(&[vec![0]]);
    asserter.push_failure(alloy_json_rpc::ErrorPayload::internal_error());
    // A far-future expiry, so no cutoff wake fires, and a one-hour tick: only the
    // hints act within the test.
    let (hinted, total) = record_lanes(store.as_ref(), 1..=1, u64::MAX)?;
    let (tx, handle) = spawn_redeemer(
        contract,
        store,
        total,
        Duration::from_hours(1),
        Arc::clone(&metrics),
    );

    for _ in 0..HINTS {
        tx.send(hinted).await?;
    }

    await_metric_line(
        &metrics,
        &format!("decdn_redeem_hints_parked_total {}", HINTS - 1),
    )
    .await?;
    ensure_metric_lines(
        &metrics,
        &[
            "decdn_redemption_reconcile_ok_total 1",
            "decdn_redemption_reconcile_failures_total 0",
            "decdn_onchain_tx_send_failed_total 1",
        ],
    )?;
    assert_eq!(asserter.read_q().len(), 0, "the one hint read and sent");

    drop(tx);
    handle.await?;
    Ok(())
}

/// A mocked `PaymentPool` that answers each entry of `responses` in order:
/// `Some(lanes)` is a `getWatermarks` read, `None` is a failed RPC call (a
/// `redeemMany` send).
fn mocked_redeem_pool(
    responses: &[Option<Vec<u64>>],
) -> (
    PaymentPool::PaymentPoolInstance<impl Provider + Clone + 'static>,
    alloy::providers::mock::Asserter,
) {
    use alloy::providers::ProviderBuilder;
    use alloy::providers::mock::Asserter;
    use alloy::sol_types::SolCall;

    let asserter = Asserter::new();
    for response in responses {
        match response {
            Some(lanes) => asserter.push_success(&Bytes::from(
                PaymentPool::getWatermarksCall::abi_encode_returns(lanes),
            )),
            None => asserter.push_failure(alloy_json_rpc::ErrorPayload::internal_error()),
        }
    }
    let provider = ProviderBuilder::new().connect_mocked_client(asserter.clone());
    (PaymentPool::new(Address::ZERO, provider), asserter)
}

/// #2340: a sweep with a chain fault keeps the parked lane parked. A hint
/// parks the lane, the self-tick sweep retries it and its send fails, and a
/// hint after that sweep is dropped and reads nothing: a further read would
/// reach the empty mock queue and count a reconcile failure. So an RPC
/// outage costs the lane one failed attempt per interval. The paused clock
/// fires the tick only once the loop is idle.
#[tokio::test(start_paused = true)]
async fn a_failed_sweep_keeps_the_lane_parked() -> Result<()> {
    let metrics = Arc::new(Metrics::new());
    let store: Arc<dyn PoolStateStore> = Arc::new(decdn_incentive::MemoryPoolStateStore::new());
    // One read and one failed send each for the first hint and the sweep.
    let (contract, asserter) = mocked_redeem_pool(&[Some(vec![0]), None, Some(vec![0]), None]);
    let (hinted, total) = record_lanes(store.as_ref(), 1..=1, u64::MAX)?;
    let (tx, handle) = spawn_redeemer(
        contract,
        store,
        total,
        Duration::from_secs(3),
        Arc::clone(&metrics),
    );

    tx.send(hinted).await?;
    await_metric_line(&metrics, "decdn_onchain_tx_send_failed_total 1").await?;

    // The self-tick sweep retries the parked lane and faults.
    await_metric_line(&metrics, "decdn_onchain_tx_send_failed_total 2").await?;
    ensure_metric_lines(&metrics, &["decdn_redemption_reconcile_ok_total 2"])?;

    // The faulted sweep kept the parked set, so this hint is dropped.
    tx.send(hinted).await?;
    await_metric_line(&metrics, "decdn_redeem_hints_parked_total 1").await?;
    ensure_metric_lines(
        &metrics,
        &[
            "decdn_redemption_reconcile_ok_total 2",
            "decdn_redemption_reconcile_failures_total 0",
            "decdn_onchain_tx_send_failed_total 2",
        ],
    )?;
    assert_eq!(
        asserter.read_q().len(),
        0,
        "the hint and the sweep each read and sent once"
    );

    drop(tx);
    handle.await?;
    Ok(())
}

/// #2340: a sweep without a chain fault releases a parked lane. A hint
/// parks the lane and a second hint is dropped. The self-tick sweep reads
/// the lane as settled on-chain, so it submits nothing and faults nothing,
/// and a hint after that sweep reads the watermark again. The paused clock
/// fires the tick only once the loop is idle, so both hints land before the
/// sweep.
#[tokio::test(start_paused = true)]
async fn a_clean_sweep_releases_a_parked_lane() -> Result<()> {
    let metrics = Arc::new(Metrics::new());
    let store: Arc<dyn PoolStateStore> = Arc::new(decdn_incentive::MemoryPoolStateStore::new());
    let (hinted, total) = record_lanes(store.as_ref(), 1..=1, u64::MAX)?;
    let settled = u64::try_from(total)?;
    // A read and a failed send for the first hint, then a read that shows
    // the lane settled for the sweep. The sweep records that watermark, so
    // the hint after it plans nothing and reads nothing.
    let (contract, asserter) = mocked_redeem_pool(&[Some(vec![0]), None, Some(vec![settled])]);
    let (tx, handle) = spawn_redeemer(
        contract,
        store,
        total,
        Duration::from_secs(3),
        Arc::clone(&metrics),
    );

    tx.send(hinted).await?;
    tx.send(hinted).await?;
    await_metric_line(&metrics, "decdn_redeem_hints_parked_total 1").await?;
    ensure_metric_lines(&metrics, &["decdn_onchain_tx_send_failed_total 1"])?;

    // The self-tick sweep finds the lane settled and faults nothing.
    await_metric_line(&metrics, "decdn_redemption_reconcile_ok_total 2").await?;
    ensure_metric_lines(&metrics, &["decdn_redemption_reconciled_skip_total 1"])?;

    // The clean sweep cleared the parked set, so this hint is not parked
    // again. The recorded watermark covers the lane, so it reads nothing.
    tx.send(hinted).await?;
    drop(tx);
    handle.await?;
    ensure_metric_lines(
        &metrics,
        &[
            "decdn_redemption_reconcile_ok_total 2",
            "decdn_redemption_reconciled_skip_total 1",
            "decdn_redemption_reconcile_failures_total 0",
            "decdn_onchain_tx_send_failed_total 1",
            "decdn_redeem_hints_parked_total 1",
        ],
    )?;
    assert_eq!(asserter.read_q().len(), 0, "every queued answer was read");
    Ok(())
}

/// #2340: a chain fault parks only its own lane. Lane A's hint faults and
/// parks A, so A's second hint is dropped. Lane B's hint still reads and
/// sends.
#[tokio::test]
async fn a_chain_fault_parks_only_its_own_lane() -> Result<()> {
    use alloy::providers::ProviderBuilder;
    use alloy::providers::mock::Asserter;
    use alloy::sol_types::SolCall;

    let metrics = Arc::new(Metrics::new());
    let store: Arc<dyn PoolStateStore> = Arc::new(decdn_incentive::MemoryPoolStateStore::new());
    // One read and one failed send for lane A's first hint, then the same
    // for lane B's hint.
    let asserter = Asserter::new();
    for _ in 0..2 {
        asserter.push_success(&Bytes::from(
            PaymentPool::getWatermarksCall::abi_encode_returns(&vec![0]),
        ));
        asserter.push_failure(alloy_json_rpc::ErrorPayload::internal_error());
    }
    let contract = PaymentPool::new(
        Address::ZERO,
        ProviderBuilder::new().connect_mocked_client(asserter.clone()),
    );
    // A far-future expiry, so no cutoff wake fires, and a one-hour tick: only the
    // hints act within the test. The floor is one lane's value, so each
    // one-lane hint clears it.
    let (lane_a, _) = record_lanes(store.as_ref(), 1..=2, u64::MAX)?;
    let lane_b = expiring_lane(2, 0).key();
    let (tx, handle) = spawn_redeemer(
        contract,
        store,
        expiring_lane(1, 0).owed(),
        Duration::from_hours(1),
        Arc::clone(&metrics),
    );

    tx.send(lane_a).await?;
    tx.send(lane_a).await?;
    tx.send(lane_b).await?;

    await_metric_line(&metrics, "decdn_onchain_tx_send_failed_total 2").await?;
    ensure_metric_lines(
        &metrics,
        &[
            "decdn_redeem_hints_parked_total 1",
            "decdn_redemption_reconcile_ok_total 2",
            "decdn_redemption_reconcile_failures_total 0",
        ],
    )?;
    assert_eq!(asserter.read_q().len(), 0, "both lanes read and sent once");

    drop(tx);
    handle.await?;
    Ok(())
}

/// A failed strict flush skips the submit and adds no chain fault of its
/// own: the flush is local to this node.
#[tokio::test]
async fn a_failed_strict_flush_skips_the_submit_without_a_chain_fault() -> Result<()> {
    let metrics = Arc::new(Metrics::new());
    let store: Arc<dyn PoolStateStore> = Arc::new(FailingFlushStore(
        decdn_incentive::MemoryPoolStateStore::new(),
        None,
    ));
    let (contract, asserter) = mocked_getwatermarks_pool(&[vec![0]]);

    let faulted = redeem_planned_lanes(
        &contract,
        &store,
        vec![planned(1, 0, 1_000, false)],
        SELLER,
        floors(U256::from(1u64)),
        300,
        true,
        &metrics,
        &open_pools(),
        &test_recorder(),
        &RejectedClaims::default(),
    )
    .await;

    assert!(!faulted, "a failed flush is not a chain fault");
    assert_eq!(asserter.read_q().len(), 0, "the watermark was read");
    ensure_metric_lines(
        &metrics,
        &[
            "decdn_redemption_reconcile_ok_total 1",
            "decdn_onchain_tx_send_failed_total 0",
        ],
    )
}

/// #2692: after a restart the projection does not hold a pool opened before it.
/// The cycle reads that pool before it submits, and a pool closing past its
/// deadline keeps its lanes out of the `redeemMany`, which would reject them
/// as `PoolClosed`. The read seeds the projection, so the next cycle drops the
/// lanes without reading the pool again.
#[tokio::test]
async fn a_lane_on_an_unknown_pool_past_its_close_deadline_is_not_submitted() -> Result<()> {
    let metrics = Arc::new(Metrics::new());
    let store: Arc<dyn PoolStateStore> = Arc::new(decdn_incentive::MemoryPoolStateStore::new());
    let projection = PoolProjection::new();
    let (contract, asserter) = mocked_contract();
    asserter.push_success(&pools_answer(pool(
        Address::from([7u8; 20]),
        PaymentPool::Status::Closing,
        1,
    )));

    for _ in 0..2 {
        let faulted = redeem_planned_lanes(
            &contract,
            &store,
            vec![planned(1, 0, 1_000, false)],
            SELLER,
            floors(U256::from(1u64)),
            300,
            true,
            &metrics,
            &projection,
            &test_recorder(),
            &RejectedClaims::default(),
        )
        .await;
        anyhow::ensure!(!faulted, "a dropped lane is not a chain fault");
    }

    assert_eq!(asserter.read_q().len(), 0, "the pool was read once");
    ensure_metric_lines(
        &metrics,
        &[
            "decdn_redemption_skipped_insolvent_total 2",
            "decdn_redemption_reconcile_ok_total 0",
            "decdn_redemption_reconcile_failures_total 0",
            "decdn_onchain_tx_send_failed_total 0",
        ],
    )
}

/// Each `(pool, signer, unredeemed)` of `plans`, in signer order.
fn values(plans: &[PlannedLane]) -> Vec<(u8, u8, u64)> {
    let mut values: Vec<_> = plans
        .iter()
        .map(|plan| {
            (
                plan.pool_id.first().copied().unwrap_or_default(),
                plan.key.signer.first().copied().unwrap_or_default(),
                plan.unredeemed.saturating_to(),
            )
        })
        .collect();
    values.sort_unstable();
    values
}

/// A pool's remaining goes to its lanes from the largest claim down. The lane
/// it runs out on keeps what is left, a lane it does not reach drops, and one
/// pool's lanes never draw on another's.
#[test]
fn a_pools_remaining_goes_to_its_largest_claims_first() {
    let plans = vec![
        planned(1, 0, 100, false),
        planned(1, 1, 700, false),
        planned(1, 2, 400, false),
        planned(2, 3, 50, false),
    ];
    let remaining = HashMap::from([
        (PoolId::from([1; 32]), U256::from(1_000u64)),
        (PoolId::from([2; 32]), U256::from(1_000u64)),
    ]);
    let (kept, dropped) = cap_to_payable(plans, remaining, &PoolProjection::new(), 0);
    assert_eq!(values(&kept), [(1, 1, 700), (1, 2, 300), (2, 3, 50)]);
    assert_eq!(dropped, 1);
    assert!(
        kept.iter().any(|plan| plan.owed == U256::from(400u64)),
        "the claim itself is unchanged"
    );
}

/// A lane is worth at most what its signer has left of its cap, so a larger
/// claim the chain cannot pay does not take the pool's balance from one it can.
/// A capability in the plan raises the room, an expired registration has none,
/// and a signer with no registration has no known limit.
#[test]
fn a_signer_with_no_cap_room_takes_nothing_from_the_pool() {
    const NOW: u64 = 1_000;
    let pool = PoolId::from([1; 32]);
    let at = |cap, expiry, spent| SignerAuthorization::Registered { cap, expiry, spent };
    let split = |auth, register| {
        let projection = PoolProjection::new();
        projection.hold_auth(pool, Address::from([0; 20]), auth);
        let plans = vec![planned(1, 0, 600, register), planned(1, 1, 400, false)];
        let remaining = HashMap::from([(pool, U256::from(600u64))]);
        let (kept, dropped) = cap_to_payable(plans, remaining, &projection, NOW);
        (values(&kept), dropped)
    };

    let spent = at(5_000, NOW + 1, 5_000);
    assert_eq!(split(spent, false), (vec![(1, 1, 400)], 1), "cap spent");
    assert_eq!(
        split(at(5_000, NOW, 0), false),
        (vec![(1, 1, 400)], 1),
        "expired"
    );
    assert_eq!(
        split(at(5_000, NOW + 1, 4_900), false),
        (vec![(1, 0, 100), (1, 1, 400)], 0),
        "some room left"
    );
    // `planned` attaches a capability of cap 1,000,000.
    assert_eq!(split(spent, true), (vec![(1, 0, 600)], 1), "cap raised");
    assert_eq!(
        split(SignerAuthorization::Unregistered, false),
        (vec![(1, 0, 600)], 1),
        "no registration"
    );
}

/// The paid watermark a cycle stores comes from the chain, not from what a pool
/// can pay: money a pool cannot reach stays owed. A lane the chain shows paid
/// takes nothing from the pool either.
#[tokio::test]
async fn a_capped_cycle_records_no_unpaid_money_as_paid() -> Result<()> {
    use alloy::sol_types::SolCall;

    let metrics = Arc::new(Metrics::new());
    let store: Arc<dyn PoolStateStore> = Arc::new(FailingFlushStore(
        decdn_incentive::MemoryPoolStateStore::new(),
        None,
    ));
    let mut plans = Vec::new();
    for signer in 50..53 {
        store.record(&signed_lane_state(1, signer, 0xEE, None))?;
        plans.push(planned(1, signer, 60_000, false));
    }
    let keys: Vec<LaneKey> = plans.iter().map(|plan| plan.key).collect();
    let projection = PoolProjection::new();
    projection.record_read(PoolId::from([1u8; 32]), seed(70_000, 0));
    let (contract, asserter) = mocked_contract();
    // The chain already paid the first lane.
    asserter.push_success(&Bytes::from(
        PaymentPool::getWatermarksCall::abi_encode_returns(&vec![60_000, 0, 0]),
    ));

    redeem_planned_lanes(
        &contract,
        &store,
        plans,
        SELLER,
        floors(U256::from(50_000u64)),
        300,
        true,
        &metrics,
        &projection,
        &test_recorder(),
        &RejectedClaims::default(),
    )
    .await;

    let paid: Vec<Option<U256>> = keys
        .iter()
        .map(|key| Ok(store.get(*key)?.map(|row| row.paid_cumulative)))
        .collect::<Result<_>>()?;
    assert_eq!(
        paid,
        [
            Some(U256::from(60_000u64)),
            Some(U256::ZERO),
            Some(U256::ZERO)
        ]
    );
    // 60,000 and 10,000 of the 70,000 go to the two unpaid lanes.
    ensure_metric_lines(
        &metrics,
        &[
            "decdn_redemption_reconciled_skip_total 1",
            "decdn_redemption_skipped_insolvent_total 0",
        ],
    )
}

/// A pool that can pay less than the floors defers its lanes, however much
/// they claim. Nothing is submitted, and nothing faults.
#[tokio::test]
async fn the_floors_measure_what_the_pool_can_pay() -> Result<()> {
    use alloy::sol_types::SolCall;

    let metrics = Arc::new(Metrics::new());
    let store: Arc<dyn PoolStateStore> = Arc::new(decdn_incentive::MemoryPoolStateStore::new());
    let projection = PoolProjection::new();
    projection.record_read(PoolId::from([1u8; 32]), seed(1, 0));
    let (contract, asserter) = mocked_contract();
    asserter.push_success(&Bytes::from(
        PaymentPool::getWatermarksCall::abi_encode_returns(&vec![0; 3]),
    ));
    let mut idle = planned(1, 2, 60_000, false);
    idle.idle = true;

    let faulted = redeem_planned_lanes(
        &contract,
        &store,
        vec![
            planned(1, 0, 60_000, false),
            planned(1, 1, 60_000, false),
            idle,
        ],
        SELLER,
        floors(U256::from(50_000u64)),
        300,
        true,
        &metrics,
        &projection,
        &test_recorder(),
        &RejectedClaims::default(),
    )
    .await;

    anyhow::ensure!(!faulted, "a deferred lane is not a chain fault");
    ensure_metric_lines(
        &metrics,
        &[
            "decdn_redemption_skipped_insolvent_total 2",
            "decdn_redemption_reconcile_ok_total 1",
            "decdn_onchain_tx_send_failed_total 0",
        ],
    )
}

/// #2692: a pool the cycle cannot read keeps its lanes out of the
/// `redeemMany` and reports a chain fault, so a parked lane stays parked.
#[tokio::test]
async fn a_failed_pre_redeem_pool_read_holds_the_lane() -> Result<()> {
    let metrics = Arc::new(Metrics::new());
    let store: Arc<dyn PoolStateStore> = Arc::new(decdn_incentive::MemoryPoolStateStore::new());
    // Nothing queued: the pool read fails.
    let (contract, _asserter) = mocked_contract();

    let faulted = redeem_planned_lanes(
        &contract,
        &store,
        vec![planned(1, 0, 1_000, false)],
        SELLER,
        floors(U256::from(1u64)),
        300,
        true,
        &metrics,
        &PoolProjection::new(),
        &test_recorder(),
        &RejectedClaims::default(),
    )
    .await;

    anyhow::ensure!(faulted, "a failed pool read is a chain fault");
    ensure_metric_lines(
        &metrics,
        &[
            "decdn_redemption_skipped_pool_unresolved_total 1",
            "decdn_redemption_skipped_insolvent_total 0",
            "decdn_redemption_reconcile_ok_total 0",
            "decdn_onchain_tx_send_failed_total 0",
        ],
    )
}

/// #2692: a lane on an unknown pool that the read shows open and funded is
/// seeded into the projection and goes on to the submit path. The flush fails
/// on purpose, so the cycle stops after the watermark reconcile.
#[tokio::test]
async fn a_lane_on_an_unknown_open_pool_is_seeded_and_kept() -> Result<()> {
    use alloy::sol_types::SolCall;

    let metrics = Arc::new(Metrics::new());
    let store: Arc<dyn PoolStateStore> = Arc::new(FailingFlushStore(
        decdn_incentive::MemoryPoolStateStore::new(),
        None,
    ));
    let projection = PoolProjection::new();
    let (contract, asserter) = mocked_contract();
    asserter.push_success(&pools_answer(pool(
        Address::from([7u8; 20]),
        PaymentPool::Status::Open,
        0,
    )));
    asserter.push_success(&Bytes::from(
        PaymentPool::getWatermarksCall::abi_encode_returns(&vec![0]),
    ));

    let faulted = redeem_planned_lanes(
        &contract,
        &store,
        vec![planned(1, 0, 500, false)],
        SELLER,
        floors(U256::from(1u64)),
        300,
        true,
        &metrics,
        &projection,
        &test_recorder(),
        &RejectedClaims::default(),
    )
    .await;

    anyhow::ensure!(!faulted, "a failed flush is not a chain fault");
    anyhow::ensure!(
        projection.snapshot(PoolId::from([1u8; 32])).is_some(),
        "the read seeds the pool"
    );
    assert_eq!(
        asserter.read_q().len(),
        0,
        "the pool and watermark were read"
    );
    ensure_metric_lines(
        &metrics,
        &[
            "decdn_redemption_skipped_pool_unresolved_total 0",
            "decdn_redemption_skipped_insolvent_total 0",
            "decdn_redemption_reconcile_ok_total 1",
        ],
    )
}

/// #2692: a pool whose read faults keeps only its own lanes out. A lane on a
/// pool the projection already holds still reaches the submit path in the same
/// cycle.
#[tokio::test]
async fn a_faulted_pool_read_leaves_known_pools_to_redeem() -> Result<()> {
    use alloy::sol_types::SolCall;

    let metrics = Arc::new(Metrics::new());
    let store: Arc<dyn PoolStateStore> = Arc::new(FailingFlushStore(
        decdn_incentive::MemoryPoolStateStore::new(),
        None,
    ));
    let projection = PoolProjection::new();
    projection.record_read(PoolId::from([1u8; 32]), seed(u64::MAX, 0));
    let (contract, asserter) = mocked_contract();
    asserter.push_failure_msg("getPoolsByIds refused");
    asserter.push_success(&Bytes::from(
        PaymentPool::getWatermarksCall::abi_encode_returns(&vec![0]),
    ));

    let faulted = redeem_planned_lanes(
        &contract,
        &store,
        vec![planned(1, 0, 500, false), planned(9, 0, 500, false)],
        SELLER,
        floors(U256::from(1u64)),
        300,
        true,
        &metrics,
        &projection,
        &test_recorder(),
        &RejectedClaims::default(),
    )
    .await;

    anyhow::ensure!(faulted, "the failed read is a chain fault");
    assert_eq!(
        asserter.read_q().len(),
        0,
        "the known pool's watermark was read"
    );
    ensure_metric_lines(
        &metrics,
        &[
            "decdn_redemption_skipped_pool_unresolved_total 1",
            "decdn_redemption_reconcile_ok_total 1",
        ],
    )
}

/// A `PaymentPool` whose provider carries the send-leg marker, as the node's
/// seller wallet does, and that answers one `getWatermarks` per entry of
/// `responses`; the next request fails in transport. Filler-free, the next
/// request is the `redeemMany` send itself. With `gas_estimation`, it is one
/// of the gas filler's reads before the send (the gas or the fee estimate).
fn marked_getwatermarks_pool(
    responses: &[Vec<u64>],
    gas_estimation: bool,
) -> PaymentPool::PaymentPoolInstance<alloy::providers::DynProvider> {
    use alloy::providers::ProviderBuilder;
    use alloy::providers::mock::Asserter;
    use alloy::sol_types::SolCall;

    let asserter = Asserter::new();
    for lanes in responses {
        asserter.push_success(&Bytes::from(
            PaymentPool::getWatermarksCall::abi_encode_returns(lanes),
        ));
    }
    let marked = ProviderBuilder::default().layer(decdn_incentive::tx::SendLegLayer);
    let provider = if gas_estimation {
        marked
            .with_gas_estimation()
            .connect_mocked_client(asserter)
            .erased()
    } else {
        marked.connect_mocked_client(asserter).erased()
    };
    PaymentPool::new(Address::ZERO, provider)
}

/// #2568: a `redeemMany` send that gets no answer may be in a mempool. It
/// warns so, counts as possibly broadcast rather than refused, and is not a
/// redemption failure. It is still a chain fault: the claim stays unsettled.
#[tokio::test]
async fn a_redeem_send_with_no_answer_is_possibly_broadcast() -> Result<()> {
    let log = CapturedLog::default();
    let _subscriber = log.install();
    let metrics = Arc::new(Metrics::new());
    let store: Arc<dyn PoolStateStore> = Arc::new(decdn_incentive::MemoryPoolStateStore::new());
    let contract = marked_getwatermarks_pool(&[vec![0]], false);

    let faulted = redeem_planned_lanes(
        &contract,
        &store,
        vec![planned(1, 0, 1_000, false)],
        SELLER,
        floors(U256::from(1u64)),
        300,
        false,
        &metrics,
        &open_pools(),
        &test_recorder(),
        &RejectedClaims::default(),
    )
    .await;

    assert!(faulted, "an unsettled claim is a chain fault");
    let warned = log.lines("may be in a mempool")?;
    let signer = format!("signer={SELLER}");
    anyhow::ensure!(
        warned.iter().all(|line| line.contains(&signer)),
        "the warning names the sending account: {warned:?}"
    );
    ensure_metric_lines(
        &metrics,
        &[
            "decdn_redemption_reconcile_failures_total 0",
            "decdn_onchain_tx_maybe_broadcast_total 1",
            "decdn_onchain_tx_send_failed_total 0",
            "decdn_redemption_failures_total 0",
        ],
    )
}

/// Drive one `redeem_planned_lanes` cycle over `lanes` lanes of one pool,
/// where the cycle's first sends fail in transport with `failures` (status,
/// body), in order. The provider carries the send-leg marker and has no
/// fillers, as in [`marked_getwatermarks_pool`]; every later send lands.
async fn redeem_after_failed_sends(
    lanes: u8,
    failures: &[(u16, &str)],
) -> Result<(bool, CapturedLog, Arc<Metrics>)> {
    use alloy::sol_types::SolCall;
    use decdn_incentive::test_rpc::{ScriptedRpc, mined_receipt};

    let log = CapturedLog::default();
    let _subscriber = log.install();
    let metrics = Arc::new(Metrics::new());
    let store: Arc<dyn PoolStateStore> = Arc::new(decdn_incentive::MemoryPoolStateStore::new());
    let unpaid = vec![0u64; usize::from(lanes)];
    let watermarks = PaymentPool::getWatermarksCall::abi_encode_returns(&unpaid);
    let provider = ScriptedRpc::mined(mined_receipt(Address::ZERO, Vec::new()))
        .answering_calls([Bytes::from(watermarks)])
        .failing_sends(
            failures
                .iter()
                .map(|&(status, body)| (status, body.to_owned())),
        )
        .provider();
    let contract = PaymentPool::new(Address::ZERO, provider);

    let faulted = redeem_planned_lanes(
        &contract,
        &store,
        (0..lanes).map(|i| planned(1, i, 1_000, false)).collect(),
        SELLER,
        floors(U256::from(1u64)),
        300,
        false,
        &metrics,
        &open_pools(),
        &test_recorder(),
        &RejectedClaims::default(),
    )
    .await;
    Ok((faulted, log, metrics))
}

/// #2575: a `redeemMany` that a gateway refuses with a bare HTTP 413 (no
/// body, so no oversize text) halves, and each half lands once.
#[tokio::test]
async fn a_redeem_with_a_bare_413_halves_and_lands_each_half() -> Result<()> {
    let (faulted, log, metrics) = redeem_after_failed_sends(2, &[(413, "")]).await?;

    assert!(!faulted, "both halves landed");
    let split = log.lines("halving chunk and retrying")?;
    let signer = format!("signer={SELLER}");
    anyhow::ensure!(
        split
            .iter()
            .all(|line| line.contains(&signer) && line.contains("send_outcome=\"send_failed\"")),
        "the split line names the account and the refused send: {split:?}"
    );
    ensure_metric_lines(
        &metrics,
        &[
            "decdn_onchain_tx_send_failed_total 1",
            "decdn_onchain_tx_landed_total 2",
            "decdn_pool_redemptions_total 2",
            "decdn_redemption_failures_total 0",
        ],
    )
}

/// #2575: an oversize `redeemMany` that reads as possibly broadcast (a proxy
/// turned the upstream 413 into a 5xx that keeps its text) halves too, and
/// the split line carries the error it split on.
#[tokio::test]
async fn a_possibly_broadcast_oversize_redeem_halves() -> Result<()> {
    let (faulted, log, metrics) =
        redeem_after_failed_sends(2, &[(502, "413 Request Entity Too Large")]).await?;

    assert!(!faulted, "both halves landed");
    let split = log.lines("halving chunk and retrying")?;
    anyhow::ensure!(
        split
            .iter()
            .all(|line| line.contains("Request Entity Too Large")
                && line.contains("send_outcome=\"maybe_broadcast\"")),
        "the split line carries the error and the send class: {split:?}"
    );
    ensure_metric_lines(
        &metrics,
        &[
            "decdn_onchain_tx_maybe_broadcast_total 1",
            "decdn_onchain_tx_landed_total 2",
            "decdn_redemption_failures_total 0",
        ],
    )
}

/// Drive one `redeem_planned_lanes` cycle over two claims of pool 1, whose
/// one send gets `sends` (an error payload, or `None` to go through) and
/// mines `receipt`.
async fn redeem_two_claims(
    receipt: alloy::rpc::types::TransactionReceipt,
    sends: Vec<Option<alloy_json_rpc::ErrorPayload>>,
    rejected: &RejectedClaims,
) -> Result<(bool, CapturedLog, Arc<Metrics>)> {
    use alloy::sol_types::SolCall;
    use decdn_incentive::test_rpc::ScriptedRpc;

    let log = CapturedLog::default();
    let _subscriber = log.install();
    let metrics = Arc::new(Metrics::new());
    let store: Arc<dyn PoolStateStore> = Arc::new(decdn_incentive::MemoryPoolStateStore::new());
    let watermarks = PaymentPool::getWatermarksCall::abi_encode_returns(&vec![0, 0]);
    let provider = ScriptedRpc::mined_in_order([receipt])
        .erroring_sends(sends)
        .answering_calls([Bytes::from(watermarks)])
        .provider();
    let contract = PaymentPool::new(Address::ZERO, provider);

    let faulted = redeem_planned_lanes(
        &contract,
        &store,
        vec![planned(1, 0, 1_000, false), planned(1, 1, 1_000, false)],
        SELLER,
        floors(U256::from(1u64)),
        300,
        false,
        &metrics,
        &open_pools(),
        &test_recorder(),
        rejected,
    )
    .await;
    Ok((faulted, log, metrics))
}

/// A mined revert is batch-wide: the pool rejects a bad claim and pays the
/// rest, so no single claim causes a revert. The chunk is sent once, not
/// split, and its claims wait for the next sweep.
#[tokio::test]
async fn a_reverted_multi_claim_chunk_is_not_split() -> Result<()> {
    use decdn_incentive::test_rpc::reverted_receipt;

    let (faulted, log, metrics) = redeem_two_claims(
        reverted_receipt(Address::ZERO),
        Vec::new(),
        &RejectedClaims::default(),
    )
    .await?;

    assert!(faulted, "a revert is a chain fault");
    anyhow::ensure!(
        log.lines("reverted on-chain for the whole batch")?.len() == 1,
        "the chunk warns once"
    );
    ensure_metric_lines(
        &metrics,
        &[
            "decdn_onchain_tx_reverted_total 1",
            "decdn_onchain_tx_landed_total 0",
            "decdn_redemption_failures_total 1",
        ],
    )
}

/// A gas estimate that reverts is batch-wide too: one refused send, no split.
#[tokio::test]
async fn an_estimate_reverting_multi_claim_chunk_is_not_split() -> Result<()> {
    use decdn_incentive::test_rpc::mined_receipt;

    let (faulted, log, metrics) = redeem_two_claims(
        mined_receipt(Address::ZERO, Vec::new()),
        vec![Some(revert_payload())],
        &RejectedClaims::default(),
    )
    .await?;

    assert!(faulted, "a refused send is a chain fault");
    anyhow::ensure!(
        log.lines("gas estimate reverted for the whole batch")?
            .len()
            == 1,
        "the chunk warns once"
    );
    ensure_metric_lines(
        &metrics,
        &[
            "decdn_onchain_tx_send_failed_total 1",
            "decdn_onchain_tx_landed_total 0",
            "decdn_redemption_failures_total 1",
        ],
    )
}

/// A receipt log carrying `ClaimsRejected` for `provider`.
fn claims_rejected_log(
    provider: Address,
    items: Vec<PaymentPool::Rejected>,
) -> alloy::rpc::types::Log {
    use alloy::sol_types::SolEvent;

    let event = PaymentPool::ClaimsRejected { provider, items };
    alloy::rpc::types::Log {
        inner: alloy::primitives::Log {
            address: Address::ZERO,
            data: event.encode_log_data(),
        },
        ..Default::default()
    }
}

/// A landed `redeemMany` whose `ClaimsRejected` names one claim is no fault:
/// the pool paid the rest. The rejection counts, warns with its lane and
/// reason, leaves the redemption count, and holds the claim out.
#[tokio::test]
async fn a_landed_chunk_with_a_rejected_claim_holds_the_claim_out() -> Result<()> {
    use decdn_incentive::test_rpc::mined_receipt;

    let bad_signer = Address::from([1u8; 20]);
    let receipt = mined_receipt(
        Address::ZERO,
        vec![claims_rejected_log(
            SELLER,
            vec![PaymentPool::Rejected {
                poolId: PoolId::from([1u8; 32]),
                index: U256::from(1u64),
                reason: PaymentPool::RejectReason::InvalidVoucherSignature,
            }],
        )],
    );
    let rejected = RejectedClaims::default();
    let (faulted, log, metrics) = redeem_two_claims(receipt, vec![None], &rejected).await?;

    assert!(
        !faulted,
        "a rejection inside a landed chunk is no chain fault"
    );
    let warned = log.lines("redeemMany rejected a claim")?;
    anyhow::ensure!(
        warned.len() == 1
            && warned
                .iter()
                .all(|line| line.contains(&format!("lane_signer={bad_signer}"))
                    && line.contains("invalid_voucher_signature")),
        "the warning names the lane and the reason: {warned:?}"
    );
    ensure_metric_lines(
        &metrics,
        &[
            "decdn_onchain_tx_landed_total 1",
            "decdn_pool_redemptions_total 1",
            "decdn_redemption_claims_rejected_total 1",
            "decdn_redemption_failures_total 0",
        ],
    )?;

    let held = rejected.hold_out(
        vec![planned(1, 0, 1_000, false), planned(1, 1, 1_000, false)],
        &metrics,
    );
    anyhow::ensure!(
        held.iter()
            .map(|plan| plan.key.signer)
            .eq([Address::from([0u8; 20])]),
        "the rejected claim stays out of the next cycle"
    );
    ensure_metric_lines(&metrics, &["decdn_redemption_skipped_rejected_total 1"])
}

/// A rejected lane redeems again once a later voucher raises its claim, and
/// the held-out entry is released.
#[test]
fn a_raised_claim_is_released_from_the_rejected_set() {
    let metrics = Metrics::new();
    let rejected = RejectedClaims::default();
    let stale = planned(1, 1, 1_000, false);
    rejected.hold(stale.key, stale.owed);

    let mut raised = planned(1, 1, 1_000, false);
    raised.owed = stale.owed + U256::from(1u64);
    let kept = rejected.hold_out(vec![raised], &metrics);
    assert_eq!(kept.len(), 1, "a raised claim redeems again");
    let kept = rejected.hold_out(vec![stale], &metrics);
    assert_eq!(kept.len(), 1, "the entry is released once the claim rises");
}

/// A `PoolClosed` item names a whole batch: it holds nothing out, and every lane
/// of that pool in the chunk leaves the redemption count.
#[tokio::test]
async fn a_closed_pool_rejection_holds_nothing_out() -> Result<()> {
    use decdn_incentive::test_rpc::mined_receipt;

    let receipt = mined_receipt(
        Address::ZERO,
        vec![claims_rejected_log(
            SELLER,
            vec![PaymentPool::Rejected {
                poolId: PoolId::from([1u8; 32]),
                index: U256::ZERO,
                reason: PaymentPool::RejectReason::PoolClosed,
            }],
        )],
    );
    let rejected = RejectedClaims::default();
    let (faulted, log, metrics) = redeem_two_claims(receipt, vec![None], &rejected).await?;

    assert!(!faulted);
    log.lines("rejected a closed pool's lanes")?;
    ensure_metric_lines(
        &metrics,
        &[
            "decdn_pool_redemptions_total 0",
            "decdn_redemption_claims_rejected_total 1",
        ],
    )?;
    let kept = rejected.hold_out(vec![planned(1, 0, 1_000, false)], &metrics);
    anyhow::ensure!(kept.len() == 1, "a closed pool holds no lane out");
    Ok(())
}

/// A `ClaimsRejected` for another provider is not this node's.
#[test]
fn another_providers_rejection_is_ignored() {
    use decdn_incentive::test_rpc::mined_receipt;

    let metrics = Metrics::new();
    let rejected = RejectedClaims::default();
    let receipt = mined_receipt(
        Address::ZERO,
        vec![claims_rejected_log(
            Address::from([0x77u8; 20]),
            vec![PaymentPool::Rejected {
                poolId: PoolId::from([1u8; 32]),
                index: U256::ZERO,
                reason: PaymentPool::RejectReason::InvalidVoucherSignature,
            }],
        )],
    );
    let lanes = vec![planned(1, 1, 1_000, false)];
    let named =
        record_receipt_rejected(Address::ZERO, SELLER, &receipt, &lanes, &rejected, &metrics);
    assert!(named.is_empty());
    assert_eq!(rejected.hold_out(lanes, &metrics).len(), 1);
}

/// The revert payload a node answers a send with when the pre-flight gas
/// estimate reverts, as anvil and geth shape it.
fn revert_payload() -> alloy_json_rpc::ErrorPayload {
    alloy_json_rpc::ErrorPayload {
        code: 3,
        message: "execution reverted: custom error 0x6a172882".into(),
        data: None,
    }
}

/// `is_revert_send` matches only a JSON-RPC answer that carries the revert
/// code or text; transport faults and oversize refusals stay on their own
/// paths.
#[test]
fn is_revert_send_matches_estimate_reverts_only() {
    use alloy::transports::RpcError;

    let resp_err = |code: i64, message: &str| {
        ContractError::TransportError(RpcError::ErrorResp(alloy_json_rpc::ErrorPayload {
            code,
            message: message.to_owned().into(),
            data: None,
        }))
    };
    assert!(is_revert_send(&resp_err(3, "execution reverted")));
    assert!(
        is_revert_send(&resp_err(3, "out of gas")),
        "the standard revert code matches whatever the text"
    );
    assert!(
        is_revert_send(&resp_err(-32000, "Execution Reverted: boom")),
        "the revert text matches case-insensitively whatever the code"
    );
    assert!(!is_revert_send(&resp_err(-32000, "nonce too low")));
    assert!(!is_revert_send(&resp_err(
        -32000,
        "transaction exceeds block gas limit"
    )));
    assert!(!is_revert_send(&ContractError::TransportError(
        alloy::transports::TransportErrorKind::http_error(502, "bad gateway".to_owned())
    )));
}

/// #2575: a possibly-broadcast send with no oversize signal does not halve.
#[tokio::test]
async fn a_possibly_broadcast_redeem_with_no_size_signal_does_not_halve() -> Result<()> {
    let (faulted, log, metrics) = redeem_after_failed_sends(2, &[(503, "")]).await?;

    assert!(faulted, "the unsettled chunk is a chain fault");
    log.lines("may be in a mempool")?;
    ensure_metric_lines(
        &metrics,
        &[
            "decdn_onchain_tx_maybe_broadcast_total 1",
            "decdn_onchain_tx_landed_total 0",
        ],
    )
}

/// #2575: a one-lane half that is still refused oversize does not halve
/// again. Each half is a visible redemption failure that names the cap.
#[tokio::test]
async fn a_one_lane_half_still_refused_oversize_is_a_redemption_failure() -> Result<()> {
    let (faulted, log, metrics) =
        redeem_after_failed_sends(2, &[(413, ""), (413, ""), (413, "")]).await?;

    assert!(faulted, "no lane settled");
    anyhow::ensure!(
        log.lines("halving chunk and retrying")?.len() == 1,
        "one split only"
    );
    anyhow::ensure!(
        log.lines("cannot be halved further")?.len() == 2,
        "each one-lane half warns"
    );
    ensure_metric_lines(
        &metrics,
        &[
            "decdn_onchain_tx_send_failed_total 3",
            "decdn_onchain_tx_landed_total 0",
            "decdn_redemption_failures_total 2",
        ],
    )
}

/// #2575: an oversize send that may have broadcast and cannot be halved
/// (one lane) is a redemption failure: a body too big to accept is refused,
/// whatever the transport status.
#[tokio::test]
async fn a_one_lane_possibly_broadcast_oversize_redeem_is_a_redemption_failure() -> Result<()> {
    let (faulted, log, metrics) =
        redeem_after_failed_sends(1, &[(502, "request entity too large")]).await?;

    assert!(faulted, "the lane did not settle");
    log.lines("cannot be halved further")?;
    ensure_metric_lines(
        &metrics,
        &[
            "decdn_onchain_tx_maybe_broadcast_total 1",
            "decdn_redemption_failures_total 1",
        ],
    )
}

/// #2575: a fault in one half does not stop the other half, and the chunk
/// reports the fault.
#[tokio::test]
async fn a_split_with_one_faulted_half_lands_the_other_and_reports_the_fault() -> Result<()> {
    let (faulted, _log, metrics) = redeem_after_failed_sends(2, &[(413, ""), (503, "")]).await?;

    assert!(faulted, "the left half did not settle");
    ensure_metric_lines(
        &metrics,
        &[
            "decdn_onchain_tx_send_failed_total 1",
            "decdn_onchain_tx_maybe_broadcast_total 1",
            "decdn_onchain_tx_landed_total 1",
            "decdn_redemption_failures_total 0",
        ],
    )
}

/// #2568: a `redeemMany` whose gas fill fails never reached the send, so it
/// stays a refused send and a redemption failure.
#[tokio::test]
async fn a_redeem_whose_gas_fill_fails_is_refused() -> Result<()> {
    let log = CapturedLog::default();
    let _subscriber = log.install();
    let metrics = Arc::new(Metrics::new());
    let store: Arc<dyn PoolStateStore> = Arc::new(decdn_incentive::MemoryPoolStateStore::new());
    let contract = marked_getwatermarks_pool(&[vec![0]], true);

    let faulted = redeem_planned_lanes(
        &contract,
        &store,
        vec![planned(1, 0, 1_000, false)],
        SELLER,
        floors(U256::from(1u64)),
        300,
        false,
        &metrics,
        &open_pools(),
        &test_recorder(),
        &RejectedClaims::default(),
    )
    .await;

    assert!(faulted, "a refused send is a chain fault");
    log.lines("redeemMany send failed")?;
    ensure_metric_lines(
        &metrics,
        &[
            "decdn_onchain_tx_maybe_broadcast_total 0",
            "decdn_onchain_tx_send_failed_total 1",
            "decdn_redemption_failures_total 1",
        ],
    )
}

/// A failed watermark read stays a chain fault when a failed strict flush
/// then skips the submit.
#[tokio::test]
async fn a_failed_read_stays_a_chain_fault_past_a_failed_strict_flush() -> Result<()> {
    let metrics = Arc::new(Metrics::new());
    let store: Arc<dyn PoolStateStore> = Arc::new(FailingFlushStore(
        decdn_incentive::MemoryPoolStateStore::new(),
        None,
    ));
    // An empty queue fails the watermark read.
    let (contract, _asserter) = mocked_getwatermarks_pool(&[]);

    let faulted = redeem_planned_lanes(
        &contract,
        &store,
        vec![planned(1, 0, 1_000, false)],
        SELLER,
        floors(U256::from(1u64)),
        300,
        true,
        &metrics,
        &open_pools(),
        &test_recorder(),
        &RejectedClaims::default(),
    )
    .await;

    assert!(faulted, "the failed read is a chain fault");
    ensure_metric_lines(
        &metrics,
        &[
            "decdn_redemption_reconcile_failures_total 1",
            "decdn_onchain_tx_send_failed_total 0",
        ],
    )
}

#[test]
fn chunk_redemptions_caps_vouchers_per_chunk() {
    // 5 lanes, cap 2 => 3 chunks (2 + 2 + 1). All above floor.
    let plans = (0..5).map(|i| planned(1, i, 1_000_000, false)).collect();
    let chunks = chunk_redemptions(plans, floors(U256::from(1u64)), 2);
    assert_eq!(chunks.len(), 3);
    assert!(chunks.iter().all(|c| c.len() <= 2));
    assert_eq!(chunks.iter().map(Vec::len).sum::<usize>(), 5);
}

#[test]
fn chunk_redemptions_drops_below_floor_chunk() {
    // One dust lane, floor 1 USDC => nothing submitted (defers).
    let plans = vec![planned(1, 0, 10, false)];
    let chunks = chunk_redemptions(plans, floors(U256::from(1_000_000u64)), 300);
    assert!(chunks.is_empty());
}

#[test]
fn chunk_redemptions_zero_floor_keeps_everything() {
    // A zero floor keeps even a pure-dust chunk.
    let plans = vec![planned(1, 0, 1, false), planned(1, 1, 1, false)];
    let chunks = chunk_redemptions(plans, floors(U256::ZERO), 300);
    assert_eq!(chunks.len(), 1);
    assert_eq!(chunks.first().map(Vec::len), Some(2));
}

#[test]
fn chunk_redemptions_spreads_value_so_dust_rides_along() {
    // 2 whales + 2 dust, cap 2 => 2 chunks. Value-spreading puts one whale in
    // each chunk, so each chunk clears a floor no single dust lane could.
    let plans = vec![
        planned(1, 0, 1_000_000, false), // whale
        planned(1, 1, 1_000_000, false), // whale
        planned(1, 2, 5, false),         // dust
        planned(1, 3, 5, false),         // dust
    ];
    let chunks = chunk_redemptions(plans, floors(U256::from(500_000u64)), 2);
    assert_eq!(chunks.len(), 2);
    // Every submitted chunk clears the floor (dust rode along with a whale).
    assert!(
        chunks
            .iter()
            .all(|c| total_unredeemed(c) >= U256::from(500_000u64))
    );
    // All four lanes survived (none stranded).
    assert_eq!(chunks.iter().map(Vec::len).sum::<usize>(), 4);
}

/// The default idle floor, in micro-USDC.
const IDLE_FLOOR: u64 = decdn_common::config::DEFAULT_REDEEM_IDLE_FLOOR_MICRO_USDC;

/// A planned idle lane worth `unredeemed`.
fn planned_idle(signer: u8, unredeemed: u64) -> PlannedLane {
    let mut plan = planned(1, signer, unredeemed, false);
    plan.idle = true;
    plan
}

/// #2836: below the chunk floor, a chunk redeems only its idle lanes that
/// clear the idle floor. A smaller idle lane and an active lane defer.
#[test]
fn a_below_floor_chunk_redeems_only_its_idle_lanes_on_the_idle_floor() {
    let floors = RedeemFloors::new(U256::from(1_000_000u64), U256::from(IDLE_FLOOR));
    let plans = vec![
        planned_idle(0, IDLE_FLOOR),
        planned_idle(1, IDLE_FLOOR - 1),
        planned(1, 2, 50_000, false),
    ];
    let chunks = chunk_redemptions(plans, floors, 300);
    let kept: Vec<Address> = chunks.iter().flatten().map(|p| p.key.signer).collect();
    assert_eq!(kept, vec![Address::from([0u8; 20])]);
}

/// A chunk that clears the chunk floor redeems whole: an idle lane below the
/// idle floor rides along with the value that cleared it.
#[test]
fn a_small_idle_lane_rides_a_chunk_that_clears_the_floor() {
    let floors = RedeemFloors::new(U256::from(1_000_000u64), U256::from(IDLE_FLOOR));
    let plans = vec![planned(1, 0, 1_000_000, false), planned_idle(1, 1)];
    let chunks = chunk_redemptions(plans, floors, 300);
    assert_eq!(chunks.first().map(Vec::len), Some(2));
}

/// The idle floor never exceeds the chunk floor.
#[test]
fn the_idle_floor_is_capped_at_the_chunk_floor() {
    let small = RedeemFloors::new(U256::from(10u64), U256::from(IDLE_FLOOR));
    assert!(small.idle_clears(&planned_idle(0, 10)));
    let large = RedeemFloors::new(U256::from(1_000_000u64), U256::from(IDLE_FLOOR));
    assert!(!large.idle_clears(&planned_idle(0, IDLE_FLOOR - 1)));
    assert!(large.idle_clears(&planned_idle(0, IDLE_FLOOR)));
    assert!(
        !large.idle_clears(&planned(1, 0, IDLE_FLOOR, false)),
        "an active lane never clears the idle floor"
    );
}

/// A lane is idle half a redeem interval after its last voucher, or when it
/// took none since the process started.
#[test]
fn idleness_reads_the_last_voucher_age() {
    assert_eq!(idle_secs(300), 150);
    assert_eq!(idle_secs(1), 1, "at least one second");
    let key = expiring_lane(1, u64::MAX).key();
    let mut ages = HashMap::new();
    assert!(is_idle(&ages, &key, 150), "no voucher since start");
    ages.insert(key, 149);
    assert!(!is_idle(&ages, &key, 150));
    ages.insert(key, 150);
    assert!(is_idle(&ages, &key, 150));
}

/// The next idle wake is one idle period after the most recent voucher of the
/// owed lane that turns idle first. An idle lane, a settled lane and another
/// provider's lane schedule nothing.
#[test]
fn the_next_idle_wake_follows_the_earliest_last_voucher() {
    let me = Address::from([20u8; 20]);
    let paid = PaidWatermarks::default();
    let active_a = expiring_lane(1, u64::MAX);
    let active_b = expiring_lane(2, u64::MAX);
    let idle = expiring_lane(3, u64::MAX);
    let settled = expiring_lane(4, u64::MAX);
    paid.set(settled.key(), settled.owed());
    let ages = HashMap::from([
        (active_a.key(), 10),
        (active_b.key(), 100),
        (idle.key(), 150),
        (settled.key(), 0),
    ]);
    let states = [active_a, active_b, idle, settled];
    assert_eq!(
        next_idle_wake(&states, &paid, me, &ages, 150, 1_000),
        Some(1_000 - 100 + 150 + 1),
        "the lane whose last voucher is oldest turns idle first"
    );
    let other = Address::from([9u8; 20]);
    assert_eq!(
        next_idle_wake(&states, &paid, other, &ages, 150, 1_000),
        None
    );
    assert_eq!(
        next_idle_wake(&states[2..], &paid, me, &ages, 150, 1_000),
        None,
        "an already idle lane needs no wake"
    );
}

#[test]
fn chunk_redemptions_empty_input_is_empty() {
    assert!(chunk_redemptions(Vec::new(), floors(U256::ZERO), 300).is_empty());
}

/// A 65-byte `r‖s‖v` signature with a low `s` and the recovery byte set to
/// `v` (a `[u8; 65]` so a const index stays provably in-bounds for the
/// anti-panic lints).
fn sig_with_v(v: u8) -> [u8; 65] {
    let mut s = [7u8; 65];
    if let Some(last) = s.last_mut() {
        *last = v;
    }
    s
}

#[test]
fn compaction_folds_raw_y_parity_into_the_top_bit_of_s() -> Result<()> {
    // `s` here is 0x0707…07, so its top bit is free: parity 0 leaves it
    // clear, parity 1 sets it, and the rest of `s` is untouched.
    let (r, vs) = compact_signature(&sig_with_v(0))?;
    assert_eq!(r, B256::repeat_byte(7), "r passes through unchanged");
    assert_eq!(
        vs,
        B256::repeat_byte(7),
        "parity 0 leaves the top bit clear"
    );

    let (_, vs_odd) = compact_signature(&sig_with_v(1))?;
    assert_eq!(
        vs_odd.0.first(),
        Some(&0x87),
        "parity 1 sets the top bit of s"
    );
    assert_eq!(vs_odd.0.get(1), Some(&7), "and disturbs nothing else");
    Ok(())
}

#[test]
fn compaction_accepts_the_eth_v_convention_identically() -> Result<()> {
    assert_eq!(
        compact_signature(&sig_with_v(27))?,
        compact_signature(&sig_with_v(0))?,
        "27 and 0 are the same parity"
    );
    assert_eq!(
        compact_signature(&sig_with_v(28))?,
        compact_signature(&sig_with_v(1))?,
        "28 and 1 are the same parity"
    );
    Ok(())
}

#[test]
fn compaction_rejects_a_signature_it_cannot_represent() {
    // Not 65 bytes: there is no `r‖s‖v` to split.
    assert!(compact_signature(&[1u8, 2, 3]).is_err());

    // An unusable recovery id.
    assert!(compact_signature(&sig_with_v(4)).is_err());

    // High `s` with the top bit obviously set.
    let mut high_s = sig_with_v(27);
    if let Some(top) = high_s.get_mut(32) {
        *top = 0xFF;
    }
    assert!(compact_signature(&high_s).is_err());
}

/// The band a "is the top bit free?" test would wave through: `n / 2` sits
/// below `2^255`, so roughly `2^128` values of `s` have a clear top bit and
/// are still high-`s`. Compaction would fold the recovery bit into one
/// happily, and the contract's `ECDSA.tryRecover` would then reject it —
/// reverting the whole `redeemMany` and taking every honest lane in the
/// batch with it.
#[test]
fn compaction_rejects_high_s_whose_top_bit_is_clear() {
    // n/2 + 1: the smallest high-`s` value, and its top bit is 0.
    let half_plus_one = alloy::primitives::U256::from_be_bytes([
        0x7f, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
        0xff, 0x5d, 0x57, 0x6e, 0x73, 0x57, 0xa4, 0x50, 0x1d, 0xdf, 0xe9, 0x2f, 0x46, 0x68, 0x1b,
        0x20, 0xa1,
    ]);
    let s_bytes = half_plus_one.to_be_bytes::<32>();
    assert_eq!(
        s_bytes.first().map(|b| b & 0x80),
        Some(0),
        "top bit is clear"
    );

    let mut raw = [7u8; 65];
    if let Some(slot) = raw.get_mut(32..64) {
        slot.copy_from_slice(&s_bytes);
    }
    if let Some(last) = raw.last_mut() {
        *last = 27;
    }

    assert!(
        compact_signature(&raw).is_err(),
        "a clear top bit does not make `s` canonical"
    );
}

#[test]
fn is_oversize_send_err_matches_known_markers() {
    for m in [
        "err: gas required exceeds allowance (30000000)",
        "transaction exceeds block gas limit",
        "oversized data",
        "TRANSACTION TOO LARGE",
    ] {
        assert!(is_oversize_send_err(m), "should flag: {m}");
    }
}

/// #2575: the oversize check reads the HTTP status, and falls back to the
/// error text for every other shape. The halving tests cover a failure the
/// send-leg marker wraps.
#[test]
fn is_oversize_send_reads_the_status_and_the_text() {
    use alloy::transports::{RpcError, TransportErrorKind};

    let http = |status: u16, body: &str| {
        alloy::contract::Error::TransportError(TransportErrorKind::http_error(
            status,
            body.to_owned(),
        ))
    };
    assert!(is_oversize_send(&http(413, "")), "bare 413");
    assert!(
        is_oversize_send(&http(502, "request entity too large")),
        "5xx with the oversize text"
    );
    assert!(!is_oversize_send(&http(503, "")), "bare 503");
    assert!(!is_oversize_send(&http(429, "")), "rate limit");
    let answered =
        alloy::contract::Error::TransportError(RpcError::ErrorResp(alloy_json_rpc::ErrorPayload {
            code: -32000,
            message: "oversized data".into(),
            data: None,
        }));
    assert!(
        is_oversize_send(&answered),
        "a JSON-RPC answer with the oversize text"
    );
}

#[test]
fn is_oversize_send_err_ignores_unrelated_errors() {
    for m in ["nonce too low", "connection refused", "execution reverted"] {
        assert!(!is_oversize_send_err(m), "should not flag: {m}");
    }
}

/// The redeemer's expiry check: `0` is expired (the contract reads it as
/// already past, so a redemption under it pays 0), and a capability counts
/// as expired from the landing slack before its expiry onward.
#[test]
fn capability_expired_holds_the_landing_slack() {
    let expiry = 10_000;
    assert!(
        super::capability_expired(0, 0),
        "0 = expired, never redeemable"
    );
    assert!(
        super::capability_expired(0, u64::MAX),
        "0 is expired at every now"
    );
    assert!(!super::capability_expired(
        expiry,
        expiry - REDEEM_LANDING_SLACK_SECS - 1
    ));
    assert!(super::capability_expired(
        expiry,
        expiry - REDEEM_LANDING_SLACK_SECS
    ));
    assert!(super::capability_expired(expiry, expiry + 1));
    assert!(
        super::capability_expired(u64::MAX, u64::MAX - 1),
        "saturates"
    );
}

/// `decdn_redemption_skipped_expired_total` as the scrape reads it.
fn skipped_expired(metrics: &Metrics) -> u64 {
    let text = metrics.encode().unwrap_or_default();
    text.lines()
        .find_map(|l| l.strip_prefix("decdn_redemption_skipped_expired_total "))
        .and_then(|v| v.parse().ok())
        .unwrap_or(u64::MAX)
}

/// The planner skips a lane with value owed whose capability expires within
/// the landing slack, and meters it on its own counter. The same lane plans
/// while its expiry lies further ahead.
#[test]
fn plan_lanes_skips_an_expired_capability() {
    let me = Address::from([20u8; 20]);
    // Held registration material, so the unregistered lane plans when live.
    let st = signed_lane_state(1, 10, 20, Some(sig_with_v(1)));
    let expiry = st.expiry;
    let paid = PaidWatermarks::default();
    let projection = PoolProjection::new();

    let metrics = Arc::new(Metrics::new());
    let live_now = expiry - REDEEM_LANDING_SLACK_SECS - 1;
    let plans = plan_lanes(&paid, me, vec![st.clone()], &metrics, &projection, live_now);
    assert_eq!(plans.len(), 1, "a live capability plans");
    assert_eq!(skipped_expired(&metrics), 0);

    let late_now = expiry - REDEEM_LANDING_SLACK_SECS;
    let plans = plan_lanes(&paid, me, vec![st], &metrics, &projection, late_now);
    assert!(
        plans.is_empty(),
        "an expiring capability pays 0 and is skipped"
    );
    assert_eq!(skipped_expired(&metrics), 1);
}

/// A lane with value owed and held registration material whose expiry is `0`
/// is never planned: the contract reads `0` as already expired, so its vouchers
/// redeem nothing. The skip is metered like any expired capability.
#[test]
fn plan_lanes_never_plans_a_zero_expiry_lane() {
    let me = Address::from([20u8; 20]);
    let mut st = signed_lane_state(1, 10, 20, Some(sig_with_v(1)));
    st.expiry = 0;
    let paid = PaidWatermarks::default();
    let projection = PoolProjection::new();
    let metrics = Arc::new(Metrics::new());

    let plans = plan_lanes(&paid, me, vec![st], &metrics, &projection, 0);
    assert!(plans.is_empty(), "a zero-expiry lane is never planned");
    assert_eq!(skipped_expired(&metrics), 1);
}

/// A fully redeemed lane stays in the store until its pool is reclaimed, so
/// every sweep sees it. Once its capability expires, the planner drops it
/// without metering: no value is stranded.
#[test]
fn plan_lanes_drops_an_expired_lane_with_nothing_owed_silently() {
    let me = Address::from([20u8; 20]);
    let st = signed_lane_state(1, 10, 20, Some(sig_with_v(1)));
    let late_now = st.expiry - REDEEM_LANDING_SLACK_SECS;
    let paid = PaidWatermarks::default();
    paid.set(st.key(), st.owed());
    let projection = PoolProjection::new();
    let metrics = Arc::new(Metrics::new());

    for _ in 0..3 {
        let plans = plan_lanes(&paid, me, vec![st.clone()], &metrics, &projection, late_now);
        assert!(
            plans.is_empty(),
            "a fully redeemed lane has nothing to plan"
        );
    }
    assert_eq!(
        skipped_expired(&metrics),
        0,
        "a lane with nothing owed strands no value"
    );
}

/// The planner attaches the lane's capability until the chain holds its terms.
/// A lane that adopts a raised capability attaches it again, and a redemption
/// of the earlier capability that lands after the raise does not stop that.
#[test]
fn plan_lanes_lands_a_capability_raised_after_its_signer_registered() -> Result<()> {
    use decdn_incentive::MemoryPoolStateStore;

    let me = Address::from([20u8; 20]);
    let store = MemoryPoolStateStore::new();
    let first = signed_lane_state(1, 10, 20, Some(sig_with_v(27)));
    let (first_cap, first_expiry) = (first.cap.saturating_to::<u64>(), first.expiry);
    store.record(&first)?;
    let attached = || -> Result<Option<(u64, u64)>> {
        let plans = plan_lanes(
            &PaidWatermarks::default(),
            me,
            store.load_all()?,
            &Arc::new(Metrics::new()),
            &PoolProjection::new(),
            1_000,
        );
        let [plan] = plans.as_slice() else {
            anyhow::bail!("the lane plans");
        };
        Ok(plan.register.as_ref().map(|reg| unpack_terms(reg.terms)))
    };
    assert_eq!(attached()?, Some((first_cap, first_expiry)));
    store.set_registered(first.key(), first_cap, first_expiry)?;
    assert_eq!(attached()?, None, "the chain holds the lane's terms");

    for (cap, expiry) in [
        (first_cap * 2, first_expiry),
        (first_cap * 2, first_expiry + 60),
    ] {
        let mut grant = first.clone();
        (grant.cap, grant.expiry) = (U256::from(cap), expiry);
        grant.owner_sig = Some(sig_with_v(28));
        let mut raised = store
            .get(first.key())?
            .ok_or_else(|| anyhow::anyhow!("the lane's row exists"))?;
        anyhow::ensure!(raised.adopt_capability(&grant), "the raise is adopted");
        store.record(&raised)?;
        assert_eq!(attached()?, Some((cap, expiry)), "a raise is attached");
        // A sweep planned before the raise lands now, and reads the old terms.
        store.set_registered(first.key(), first_cap, first_expiry)?;
        assert_eq!(attached()?, Some((cap, expiry)), "the raise is still due");
        store.set_registered(first.key(), cap, expiry)?;
        assert_eq!(attached()?, None, "the chain holds the raise");
    }
    Ok(())
}

/// A lane with a signed voucher and non-zero owed amount, ready for
/// `plan_lane` tests. `owner_sig` is the lane's own registration material —
/// `Some` for a lane whose intake verified an owner grant, `None` for one
/// that never captured one.
fn signed_lane_state(pool: u8, signer: u8, provider: u8, owner_sig: Option<[u8; 65]>) -> LaneState {
    let mut st = LaneState::hydrate(
        PoolId::from([pool; 32]),
        Address::from([signer; 20]),
        Address::from([provider; 20]),
        U256::from(10_000_000u64),
        1_800_000_000,
        U256::from(1_000u64),
        Some(sig_with_v(0)),
        decdn_incentive::LaneChain::NONE,
    );
    st.owner_sig = owner_sig;
    st
}

#[test]
fn plan_lane_registered_omits_capability_reg() -> Result<()> {
    let st = signed_lane_state(1, 10, 20, None);
    let paid = PaidWatermarks::default();
    let plan = plan_lane(
        &st,
        &paid,
        Address::from([20u8; 20]),
        &RegistrationStatus::Registered,
    )?
    .ok_or_else(|| anyhow::anyhow!("registered lane with owed balance should plan"))?;
    assert!(
        plan.register.is_none(),
        "a lane this node has registered attaches no CapabilityReg"
    );
    assert_eq!(plan.key, st.key());
    Ok(())
}

#[test]
fn plan_lane_unregistered_with_material_attaches_registration() -> Result<()> {
    let st = signed_lane_state(1, 11, 21, Some(sig_with_v(1)));
    let paid = PaidWatermarks::default();
    let plan = plan_lane(
        &st,
        &paid,
        Address::from([21u8; 20]),
        &RegistrationStatus::Unregistered,
    )?
    .ok_or_else(|| anyhow::anyhow!("unregistered lane with held material should plan"))?;
    let reg = plan.register.ok_or_else(|| {
        anyhow::anyhow!("an unregistered signer with owner_sig attaches a CapabilityReg")
    })?;
    assert_eq!(
        unpack_terms(reg.terms),
        (st.cap.saturating_to::<u64>(), st.expiry),
        "reg carries the lane's cap and expiry"
    );
    assert_eq!(
        (reg.r, reg.vs),
        compact_signature(&sig_with_v(28))?,
        "reg carries the lane's own owner signature as the compact pair"
    );
    assert_eq!(plan.key, st.key());
    Ok(())
}

/// #2835: the planner folds every recovery-byte form a durable row may hold
/// (raw parity 0/1, canonical 27/28, EIP-155) into the same compact pair, so
/// no stored form reverts the `redeemMany` it joins.
#[test]
fn plan_lane_sends_the_stored_owner_sig_compacted() -> Result<()> {
    for (stored, sent) in [
        (0u8, 27u8), // raw parity 0
        (1, 28),     // raw parity 1
        (27, 27),    // already canonical
        (28, 28),
        (35, 27), // EIP-155, parity 0
        (36, 28), // EIP-155, parity 1
    ] {
        let st = signed_lane_state(1, 11, 21, Some(sig_with_v(stored)));
        let paid = PaidWatermarks::default();
        let plan = plan_lane(
            &st,
            &paid,
            Address::from([21u8; 20]),
            &RegistrationStatus::Unregistered,
        )?
        .ok_or_else(|| anyhow::anyhow!("unregistered lane with held material should plan"))?;
        let reg = plan
            .register
            .ok_or_else(|| anyhow::anyhow!("an unregistered signer attaches a CapabilityReg"))?;
        assert_eq!(
            (reg.r, reg.vs),
            compact_signature(&sig_with_v(sent))?,
            "a stored recovery byte {stored} goes on-chain as the pair of {sent}"
        );
    }
    Ok(())
}

/// #2835: a stored `owner_sig` that `Signature::from_raw` cannot parse is the
/// same durability fault as a missing one — intake only ever stores a parsed
/// signature — so the planner skips the lane instead of spending gas on a
/// registration the contract refuses.
#[test]
fn plan_lane_skips_an_unparseable_owner_sig() -> Result<()> {
    // Recovery byte 5 is outside every form `from_raw` accepts.
    let st = signed_lane_state(1, 12, 22, Some(sig_with_v(5)));
    let paid = PaidWatermarks::default();
    let plan = plan_lane(
        &st,
        &paid,
        Address::from([22u8; 20]),
        &RegistrationStatus::Unregistered,
    )?;
    assert!(
        plan.is_none(),
        "an unregistered lane with an unparseable owner_sig is skipped"
    );
    Ok(())
}

#[test]
fn plan_lane_unregistered_without_material_is_skipped() -> Result<()> {
    let st = signed_lane_state(1, 12, 22, None);
    let paid = PaidWatermarks::default();
    let plan = plan_lane(
        &st,
        &paid,
        Address::from([22u8; 20]),
        &RegistrationStatus::Unregistered,
    )?;
    assert!(
        plan.is_none(),
        "an unregistered lane with no owner_sig is a durability fault and is skipped"
    );
    Ok(())
}

/// #2052 acceptance: a lane redeemed to its owed value before a restart — the
/// durable row carries `paid_cumulative == owed` — must NOT be re-planned once
/// the in-memory cache is rebuilt from the store. Exercises the real bootstrap
/// rehydration path ([`rehydrate_paid_watermarks`]) over a store, then plans.
#[test]
fn redeemed_lane_not_replanned_after_restart() -> Result<()> {
    use decdn_incentive::MemoryPoolStateStore;

    let provider = Address::from([40u8; 20]);
    let mut st = signed_lane_state(1, 30, 40, None);
    // On-chain the lane was fully redeemed before the restart; the durable
    // lane row records that.
    st.paid_cumulative = st.owed();
    anyhow::ensure!(!st.paid_cumulative.is_zero(), "fixture must be redeemable");

    let store = MemoryPoolStateStore::new();
    store.record(&st)?;

    // Restart: the volatile cache is gone. Rebuild it from the store exactly
    // as `bootstrap` does — this is the fix under test.
    let paid = rehydrate_paid_watermarks(&store, provider);

    let plan = plan_lane(&st, &paid, provider, &RegistrationStatus::Registered)?;
    assert!(
        plan.is_none(),
        "a lane already redeemed to its owed value must not be re-planned after restart (#2052)"
    );
    Ok(())
}

/// #2052: a partially-redeemed lane still owes the remainder after a restart,
/// so rehydration must leave exactly that remainder to plan — never the full
/// face value (the amnesia bug) and never nothing.
#[test]
fn partially_redeemed_lane_plans_only_the_remainder_after_restart() -> Result<()> {
    use decdn_incentive::MemoryPoolStateStore;

    let provider = Address::from([41u8; 20]);
    let mut st = signed_lane_state(1, 31, 41, None);
    let remainder = U256::from(250u64);
    st.paid_cumulative = st.owed() - remainder;

    let store = MemoryPoolStateStore::new();
    store.record(&st)?;
    let paid = rehydrate_paid_watermarks(&store, provider);

    let plan = plan_lane(&st, &paid, provider, &RegistrationStatus::Registered)?
        .ok_or_else(|| anyhow::anyhow!("a partially-redeemed lane still owes and should plan"))?;
    assert_eq!(
        plan.unredeemed, remainder,
        "only the un-redeemed remainder is planned, not the full owed value"
    );
    Ok(())
}

/// The voucher-record path carries `paid_cumulative` from the live in-memory
/// lane, which never learns the redeemed watermark. `record` must not let that
/// zero clobber a persisted non-zero value, or a later frontier advance would
/// silently reopen the #2052 amnesia within a single run.
#[test]
fn record_does_not_regress_paid_cumulative() -> Result<()> {
    use decdn_incentive::MemoryPoolStateStore;

    let store = MemoryPoolStateStore::new();
    let mut st = signed_lane_state(1, 32, 42, None);
    st.paid_cumulative = U256::from(600u64);
    store.record(&st)?;

    // A later voucher record for the same lane carries paid_cumulative back at
    // zero (the shape the serve path produces).
    let mut advanced = signed_lane_state(1, 32, 42, None);
    advanced.paid_cumulative = U256::ZERO;
    store.record(&advanced)?;

    let got = store
        .get(st.key())?
        .ok_or_else(|| anyhow::anyhow!("lane must persist"))?;
    assert_eq!(
        got.paid_cumulative,
        U256::from(600u64),
        "record must not regress the persisted paid watermark to zero"
    );
    Ok(())
}

mod redeem_schedule {
    use super::*;

    #[test]
    fn a_fresh_schedule_reads_nothing() {
        let schedule = RedeemSchedule::default();
        assert_eq!(schedule.next_sweep_at(), None);
        assert_eq!(schedule.swept_at(), None);
    }

    #[test]
    fn publish_sets_the_next_sweep_and_keeps_the_last_swept_at() {
        let schedule = RedeemSchedule::default();
        // The first publish, at loop start: no sweep yet, a tick ahead.
        schedule.publish(None, 1_000);
        assert_eq!(
            (schedule.swept_at(), schedule.next_sweep_at()),
            (None, Some(1_000))
        );
        schedule.publish(Some(900), 1_200);
        assert_eq!(
            (schedule.swept_at(), schedule.next_sweep_at()),
            (Some(900), Some(1_200))
        );
        // A tick whose lane load failed republishes the due time only.
        schedule.publish(None, 1_500);
        assert_eq!(
            (schedule.swept_at(), schedule.next_sweep_at()),
            (Some(900), Some(1_500))
        );
    }

    #[test]
    fn the_next_sweep_is_the_earlier_of_tick_and_idle_wake() {
        assert_eq!(next_sweep_at(1_000, None), 1_000);
        assert_eq!(next_sweep_at(1_000, Some(700)), 700);
        assert_eq!(next_sweep_at(1_000, Some(1_300)), 1_000);
    }

    /// The loop publishes its schedule as soon as it starts, before any
    /// sweep, and the figure is a real time ahead of the clock.
    #[tokio::test]
    async fn the_redeemer_publishes_at_start() -> Result<()> {
        let schedule = RedeemSchedule::default();
        let store: Arc<dyn PoolStateStore> = Arc::new(decdn_incentive::MemoryPoolStateStore::new());
        let (contract, _asserter) = mocked_getwatermarks_pool(&[]);
        let (tx, rx) = mpsc::channel(1);
        let interval = Duration::from_secs(3_600);
        let handle = tokio::spawn(redeemer_loop(
            contract,
            store,
            PaidWatermarks::default(),
            Address::from([20u8; 20]),
            floors(U256::from(1u64)),
            300,
            interval,
            no_activity(idle_secs(interval.as_secs())),
            rx,
            Arc::new(Metrics::new()),
            PoolProjection::new(),
            test_recorder(),
            RejectedClaims::default(),
            schedule.clone(),
            no_dust_cap(),
        ));
        let published = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Some(at) = schedule.next_sweep_at() {
                    return at;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .map_err(|_| anyhow::anyhow!("the loop publishes within its first moments"))?;
        let now = unix_now();
        assert!(
            published > now && published <= now + interval.as_secs() + 1,
            "{published}"
        );
        assert_eq!(schedule.swept_at(), None, "no sweep has run");
        drop(tx);
        let _ = handle.await;
        Ok(())
    }

    /// A hint moves the published next sweep to its idle wake, one idle period
    /// out, when that falls before the next tick. The lane is sub-floor, so
    /// the hint reads nothing from the chain, and a hint is not a sweep, so
    /// `swept_at` stays unset.
    #[tokio::test]
    async fn a_hint_that_pulls_the_idle_wake_forward_republishes_the_schedule() -> Result<()> {
        let schedule = RedeemSchedule::default();
        let store: Arc<dyn PoolStateStore> = Arc::new(decdn_incentive::MemoryPoolStateStore::new());
        // Nothing queued: the sub-floor hint reads nothing from the chain.
        let (contract, _asserter) = mocked_getwatermarks_pool(&[]);
        let (tx, rx) = mpsc::channel(1);
        let interval = Duration::from_secs(3_600);
        let idle = 600;
        let handle = tokio::spawn(redeemer_loop(
            contract,
            store.clone(),
            PaidWatermarks::default(),
            Address::from([20u8; 20]),
            floors(U256::MAX),
            300,
            interval,
            no_activity(idle),
            rx,
            Arc::new(Metrics::new()),
            PoolProjection::new(),
            test_recorder(),
            RejectedClaims::default(),
            schedule.clone(),
            no_dust_cap(),
        ));
        let wait_for = |pred: Box<dyn Fn(Option<u64>) -> bool + Send>| {
            let schedule = schedule.clone();
            async move {
                tokio::time::timeout(Duration::from_secs(5), async {
                    loop {
                        let at = schedule.next_sweep_at();
                        if pred(at) {
                            return at;
                        }
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                })
                .await
            }
        };
        let first = wait_for(Box::new(|at| at.is_some()))
            .await
            .map_err(|_| anyhow::anyhow!("the loop publishes within its first moments"))?
            .unwrap_or_default();
        // A lane this node provides: its idle wake lands about 10 minutes
        // out, well before the hour tick.
        let st = owed_lane(1, 1_000);
        store.record(&st)?;
        let hinted_at = unix_now();
        tx.send(st.key()).await?;
        let moved = wait_for(Box::new(move |at| at.is_some_and(|at| at < first)))
            .await
            .map_err(|_| anyhow::anyhow!("the hint republishes the next sweep; last seen {first}"))?
            .unwrap_or_default();
        let done = unix_now();
        assert!(
            (hinted_at + idle + 1..=done + idle + 1).contains(&moved),
            "the next sweep is the hint's idle wake: {moved}"
        );
        assert_eq!(schedule.swept_at(), None, "a hint is not a sweep");
        drop(tx);
        let _ = handle.await;
        Ok(())
    }
}

mod settlement_ledger_rows {
    use alloy::rpc::types::Log;
    use alloy::sol_types::SolCall;
    use decdn_incentive::test_rpc::{ScriptedRpc, mined_receipt};
    use decdn_incentive::{MemorySettlementLedger, SettlementLedger};

    use super::*;

    /// Drive one `redeem_planned_lanes` cycle whose single `redeemMany` lands
    /// with `logs` in its receipt, against a ledger the test can read back.
    async fn land_with(
        logs: Vec<Log>,
        head_timestamp: Option<u64>,
    ) -> Result<(Arc<MemorySettlementLedger>, Arc<Metrics>)> {
        let metrics = Arc::new(Metrics::new());
        let ledger = Arc::new(MemorySettlementLedger::default());
        let recorder = SettlementRecorder::new(
            Arc::clone(&ledger) as Arc<dyn SettlementLedger>,
            SELLER,
            crate::settlement_ledger::LedgerSource {
                deployment: decdn_incentive::Deployment {
                    chain_id: 31_337,
                    payment_pool: Address::ZERO,
                },
                usdc: Address::ZERO,
                operator_bps: 6_000,
            },
            Arc::clone(&metrics),
        );
        let store: Arc<dyn PoolStateStore> = Arc::new(decdn_incentive::MemoryPoolStateStore::new());
        let watermarks = PaymentPool::getWatermarksCall::abi_encode_returns(&vec![0]);
        // A lane the chunk paid nothing gets its authorization read.
        let auths = PaymentPool::getAuthorizationsCall::abi_encode_returns(&vec![
            PaymentPool::Authorization {
                cap: 1_000,
                expiry: u64::MAX,
                spent: 0,
            },
        ]);
        let mut rpc = ScriptedRpc::mined(mined_receipt(Address::ZERO, logs))
            .answering_calls([Bytes::from(watermarks), Bytes::from(auths)]);
        if let Some(timestamp) = head_timestamp {
            rpc = rpc.at_head(timestamp);
        }
        let contract = PaymentPool::new(Address::ZERO, rpc.provider());
        let faulted = redeem_planned_lanes(
            &contract,
            &store,
            vec![planned(1, 0, 1_000, false)],
            SELLER,
            floors(U256::from(1u64)),
            300,
            false,
            &metrics,
            &open_pools(),
            &recorder,
            &RejectedClaims::default(),
        )
        .await;
        anyhow::ensure!(!faulted, "the redeem landed");
        Ok((ledger, metrics))
    }

    /// A `redeemMany` that paid nothing lands with no logs: no row, no header
    /// read (the scripted transport parks one forever), no skip counted.
    #[tokio::test]
    async fn a_zero_pay_landing_writes_no_row_and_reads_no_header() -> Result<()> {
        let started = std::time::Instant::now();
        let (ledger, metrics) = land_with(Vec::new(), None).await?;
        anyhow::ensure!(
            started.elapsed() < Duration::from_secs(5),
            "a zero-pay landing must not wait on a block header"
        );
        anyhow::ensure!(ledger.load_settlements()?.is_empty());
        ensure_metric_lines(
            &metrics,
            &[
                "decdn_settlement_ledger_skipped_rows_total 0",
                "decdn_settlement_ledger_write_failures_total 0",
            ],
        )
    }
}
