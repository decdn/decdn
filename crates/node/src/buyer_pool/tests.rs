use decdn_incentive::store::StoreError;
use decdn_incentive::{BuyerLaneProgress, BuyerPoolState, LaneKey, MemoryBuyerPoolStore};

use super::*;

/// The deployment the mocked contract ([`mocked_pool_contract`], at
/// `Address::ZERO`) belongs to, and the one every service here buys on.
const DEPLOYMENT: Deployment = Deployment {
    chain_id: 421_614,
    payment_pool: Address::ZERO,
};

/// The same `PaymentPool` address as [`DEPLOYMENT`] on another chain: a
/// different deployment that the contract address alone cannot tell apart.
const OTHER_CHAIN: Deployment = Deployment {
    chain_id: 1,
    payment_pool: Address::ZERO,
};

/// Another `PaymentPool` address on [`DEPLOYMENT`]'s chain.
const OTHER_CONTRACT: Deployment = Deployment {
    chain_id: 421_614,
    payment_pool: Address::repeat_byte(0xDE),
};

fn signer() -> Arc<PrivateKeySigner> {
    Arc::new(PrivateKeySigner::random())
}

/// A fresh metrics handle for a test that only needs somewhere to count.
fn metrics() -> Arc<Metrics> {
    Arc::new(Metrics::new())
}

/// [`reconcile_with_chain`] as bootstrap runs it.
async fn bootstrap_reconcile<P: Provider + Clone>(
    contract: &PaymentPool::PaymentPoolInstance<P>,
    deployment: Deployment,
    store: &Arc<dyn BuyerPoolStore>,
    owner: Address,
    token: Address,
    metrics: &Arc<Metrics>,
) -> Reconciled {
    reconcile_with_chain(
        contract,
        deployment,
        store,
        owner,
        token,
        ReconcileRun::Bootstrap,
        metrics,
    )
    .await
}

/// An on-chain pool row in the state `getPool` returns it in.
fn onchain_pool(owner: Address, status: PaymentPool::Status, deposit: u64) -> PaymentPool::Pool {
    PaymentPool::Pool {
        owner,
        status,
        disputeDeadline: 0,
        deposit,
        totalRedeemed: 0,
    }
}

/// A `PaymentPool` bound to a mocked transport whose `eth_call` queue is
/// `responses`, in order. The first entry answers `getPools`, and each
/// subsequent one answers the `getPool` the adoption walk makes.
fn mocked_pool_contract(
    responses: Vec<alloy::primitives::Bytes>,
) -> PaymentPool::PaymentPoolInstance<impl Provider + Clone + 'static> {
    mocked_pool_contract_with(responses.into_iter().map(MockCall::Ok).collect()).0
}

/// One queued `eth_call` answer.
enum MockCall {
    /// Decode this payload.
    Ok(alloy::primitives::Bytes),
    /// Fault the call, as a transient RPC error does.
    Err,
}

/// [`mocked_pool_contract`] with per-call failure injection, returning the
/// [`Asserter`] so a test can assert the queue was fully consumed.
///
/// `Asserter` only faults on OVER-calls — unspent responses are dropped
/// silently — so "the code reached this call" is only provable by checking
/// the queue is empty afterwards.
fn mocked_pool_contract_with(
    calls: Vec<MockCall>,
) -> (
    PaymentPool::PaymentPoolInstance<impl Provider + Clone + 'static>,
    alloy::providers::mock::Asserter,
) {
    use alloy::providers::ProviderBuilder;
    use alloy::providers::mock::Asserter;

    let asserter = Asserter::new();
    for call in calls {
        match call {
            MockCall::Ok(response) => asserter.push_success(&response),
            MockCall::Err => asserter.push_failure_msg("transient rpc fault"),
        }
    }
    (
        PaymentPool::new(
            Address::ZERO,
            ProviderBuilder::new().connect_mocked_client(asserter.clone()),
        ),
        asserter,
    )
}

/// Collects a `fmt` subscriber's output so a test can read the logged text.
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

/// A provider error can carry the RPC URL, and the URL can carry the
/// provider's API key. The chain-read warning names the failure without the
/// key (#2264).
#[tokio::test]
async fn a_chain_read_warning_does_not_log_the_rpc_url() -> anyhow::Result<()> {
    use alloy::providers::ProviderBuilder;
    use alloy::providers::mock::Asserter;

    let asserter = Asserter::new();
    asserter.push_failure_msg(
        "error sending request for url (https://rpc.example/v3/SECRETKEY): timed out",
    );
    let contract = PaymentPool::new(
        Address::ZERO,
        ProviderBuilder::new().connect_mocked_client(asserter),
    );

    let log = CapturedLog::default();
    let sink = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .with_ansi(false)
        .with_writer(move || sink.clone())
        .finish();
    let walked = {
        let _guard = tracing::subscriber::set_default(subscriber);
        OwnedPools::walk(
            &contract,
            vec![PoolId::from([0xAA; 32])],
            ReconcileRun::Bootstrap,
        )
        .await
    };
    assert_eq!(walked.unreadable.len(), 1);

    let text = String::from_utf8(
        log.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone(),
    )?;
    assert!(
        text.contains("could not read an owned pool's state"),
        "the warning is logged: {text}"
    );
    assert!(!text.contains("SECRETKEY"), "the key is redacted: {text}");
    assert!(!text.contains("rpc.example"), "the URL is redacted: {text}");
    Ok(())
}

/// A node whose store was reset adopts the pool it already owns rather than
/// escrowing a second deposit beside it (#2072).
#[tokio::test]
async fn reconcile_adopts_the_newest_open_pool() {
    use alloy::sol_types::SolValue;

    let owner = Address::repeat_byte(1);
    let token = Address::repeat_byte(2);
    let older = PoolId::from([0xAA; 32]);
    let newer = PoolId::from([0xBB; 32]);

    // `getPools` is oldest-first; the walk reads the newer one first.
    let contract = mocked_pool_contract(vec![
        vec![older, newer].abi_encode().into(),
        onchain_pool(owner, PaymentPool::Status::Open, 10_000_000)
            .abi_encode()
            .into(),
    ]);
    let store: Arc<dyn BuyerPoolStore> = Arc::new(MemoryBuyerPoolStore::new());

    assert_eq!(
        bootstrap_reconcile(&contract, DEPLOYMENT, &store, owner, token, &metrics()).await,
        Reconciled::Adopted(newer)
    );
    let adopted = store
        .get_by_owner(DEPLOYMENT, owner)
        .unwrap()
        .expect("row recorded");
    assert_eq!(adopted.pool_id, newer);
    assert_eq!(adopted.deposit, U256::from(10_000_000u64));
    assert_eq!(adopted.token, token);
}

/// #2292: an adopted pool other lanes drained keeps its `totalRedeemed` in
/// the row, and the node's low-water refill reads it. A row that counted
/// only its own (no) lanes would read the pool as full and never refill,
/// and providers would refuse the node's pulls on its spent deposit.
#[tokio::test]
async fn an_adopted_drained_pool_keeps_its_redeemed_spend_and_refills() {
    use alloy::sol_types::SolValue;

    let owner = Address::repeat_byte(1);
    let token = Address::repeat_byte(2);
    let id = PoolId::from([0xCC; 32]);
    let mut drained = onchain_pool(owner, PaymentPool::Status::Open, 10_000_000);
    drained.totalRedeemed = 9_500_000;
    let contract = mocked_pool_contract(vec![
        vec![id].abi_encode().into(),
        drained.abi_encode().into(),
    ]);
    let store: Arc<dyn BuyerPoolStore> = Arc::new(MemoryBuyerPoolStore::new());
    assert!(matches!(
        bootstrap_reconcile(&contract, DEPLOYMENT, &store, owner, token, &metrics()).await,
        Reconciled::Adopted(_)
    ));
    let row = store
        .get_by_owner(DEPLOYMENT, owner)
        .unwrap()
        .expect("row recorded");
    assert_eq!(row.redeemed_elsewhere(), U256::from(9_500_000u64));
    assert_eq!(row.pool_spend(), U256::from(9_500_000u64));

    let service = mocked_service(vec![], Arc::clone(&store), signer(), owner);
    service.spawn_refill_if_low(&row);
    let funder = service
        .topup_in_flight
        .lock()
        .unwrap()
        .as_ref()
        .map(|t| t.funder);
    assert_eq!(
        funder,
        Some(TopUpFunder::Refill),
        "0.5 USDC left of 10 is below the low water: the refill fires"
    );

    let full = BuyerPoolState::adopt(
        id,
        DEPLOYMENT,
        owner,
        token,
        U256::from(10_000_000u64),
        U256::ZERO,
    );
    let control = mocked_service(vec![], Arc::clone(&store), signer(), owner);
    control.spawn_refill_if_low(&full);
    assert!(control.topup_in_flight.lock().unwrap().is_none());
}

/// A row written against a DIFFERENT `PaymentPool` deployment is dropped,
/// not reused — even though its `pool_id` is one this contract can also
/// mint.
///
/// This is the redeploy wedge. `poolId` is
/// `keccak256(owner, ownerPoolNonce)` with no contract address in it, and
/// a fresh deployment restarts the nonce at zero, so the tracked id of the
/// owner's Nth pool on the old contract is byte-identical to its Nth pool
/// here. Keeping the row would first pin every pull to a pool this
/// contract has never heard of, and then — once the nonce walks back over
/// that id — silently resume against a REAL and unrelated pool, carrying
/// lane progress that priced bytes it never delivered.
#[tokio::test]
async fn reconcile_drops_a_row_from_another_payment_pool_deployment() {
    reconcile_drops_a_row_from(OTHER_CONTRACT).await;
}

/// The same drop for a row on the configured contract address but another
/// chain. The address alone does not name a deployment: the same deployer
/// nonce yields the same `PaymentPool` address on every chain, and the pool
/// ids repeat there too.
#[tokio::test]
async fn reconcile_drops_a_row_from_the_same_address_on_another_chain() {
    reconcile_drops_a_row_from(OTHER_CHAIN).await;
}

/// Seed a row on `foreign`, reconcile against [`DEPLOYMENT`] whose contract
/// lists the same pool id, and check the row adopted in its place.
async fn reconcile_drops_a_row_from(foreign: Deployment) {
    use alloy::sol_types::SolValue;

    let owner = Address::repeat_byte(1);
    let token = Address::repeat_byte(2);
    // The id the stale row tracks — and the id this contract will hand out
    // again, because the derivation omits the chain and the contract.
    let colliding = PoolId::from([0xAA; 32]);

    let store: Arc<dyn BuyerPoolStore> = Arc::new(MemoryBuyerPoolStore::new());
    store
        .record(&BuyerPoolState::new(
            colliding,
            foreign,
            owner,
            token,
            U256::from(10_000_000u64),
        ))
        .expect("seed the foreign row");

    // The foreign row is dropped before the walk, so adoption applies and
    // the enumeration runs: this contract really does list `colliding`.
    let contract = mocked_pool_contract(vec![
        vec![colliding].abi_encode().into(),
        onchain_pool(owner, PaymentPool::Status::Open, 4_000_000)
            .abi_encode()
            .into(),
    ]);

    assert!(matches!(
        bootstrap_reconcile(&contract, DEPLOYMENT, &store, owner, token, &metrics()).await,
        Reconciled::Adopted(_)
    ));

    let row = store
        .get_by_owner(DEPLOYMENT, owner)
        .unwrap()
        .expect("row recorded");
    assert_eq!(
        row.deployment, DEPLOYMENT,
        "the surviving row must belong to the deployment this node is configured against"
    );
    assert_eq!(
        row.deposit,
        U256::from(4_000_000u64),
        "the deposit must come from THIS contract's pool, not the stale row's 10_000_000 — \
         equality here would mean the foreign row was reused under a colliding id"
    );
}

/// The drop stands on its own, with nothing to adopt behind it.
///
/// This is the case that makes `forget_if_pool` load-bearing. When the live
/// contract lists no adoptable pool, `reconcile_with_chain` returns before
/// it records anything, so the foreign row survives unless the drop removed
/// it — and `reuse_or_report` would then hand it to the next pull. In the
/// sibling test above the enumeration happens to return the same colliding
/// id, so `record` rewrites that key either way and a no-op drop passes
/// unnoticed; here it cannot.
#[tokio::test]
async fn a_foreign_row_is_dropped_even_when_there_is_nothing_to_adopt() {
    a_foreign_row_is_dropped_with_nothing_to_adopt(OTHER_CONTRACT).await;
}

/// The same standalone drop for a row on the configured contract address
/// but another chain.
#[tokio::test]
async fn a_row_from_another_chain_is_dropped_even_when_there_is_nothing_to_adopt() {
    a_foreign_row_is_dropped_with_nothing_to_adopt(OTHER_CHAIN).await;
}

/// Seed a row with lane progress on `deployment`, reconcile against
/// [`DEPLOYMENT`] whose contract lists no pool, and check the row is gone.
async fn a_foreign_row_is_dropped_with_nothing_to_adopt(deployment: Deployment) {
    use alloy::sol_types::SolValue;

    let owner = Address::repeat_byte(1);
    let foreign = PoolId::from([0xAA; 32]);
    let store: Arc<dyn BuyerPoolStore> = Arc::new(MemoryBuyerPoolStore::new());
    let mut row = BuyerPoolState::new(
        foreign,
        deployment,
        owner,
        Address::repeat_byte(2),
        U256::from(10_000_000u64),
    );
    // Lane progress is the hazard the drop exists to destroy: resumed here it
    // would seed the first voucher at a cumulative this contract has never
    // redeemed against.
    let lane = LaneKey {
        pool_id: foreign,
        signer: owner,
        provider: Address::repeat_byte(7),
    };
    let _ = row.advance_lane(lane, U256::from(4096u64), U256::from(41u64));
    store.record(&row).expect("seed the foreign row");

    // This contract knows no pool for this owner, so nothing is adoptable.
    let contract = mocked_pool_contract(vec![Vec::<PoolId>::new().abi_encode().into()]);

    assert_eq!(
        bootstrap_reconcile(
            &contract,
            DEPLOYMENT,
            &store,
            owner,
            Address::repeat_byte(2),
            &metrics()
        )
        .await,
        Reconciled::NoneHeld,
        "nothing to adopt, so the reconcile reports no adoption"
    );
    assert!(
        store.get_by_owner(DEPLOYMENT, owner).unwrap().is_none(),
        "the foreign row must be gone even though no replacement was adopted — otherwise \
         the next pull reuses it and pays against a contract that never saw its lanes"
    );
}

/// The foreign-row check keys on the whole deployment — chain id and
/// contract address: a row on the configured deployment is left to the
/// ordinary reconciliation, whatever its id.
#[test]
fn adoption_tracks_a_row_on_the_configured_deployment() {
    let owner = Address::repeat_byte(1);
    let pool_id = PoolId::from([0xAA; 32]);
    let store: Arc<dyn BuyerPoolStore> = Arc::new(MemoryBuyerPoolStore::new());
    store
        .record(&BuyerPoolState::new(
            pool_id,
            DEPLOYMENT,
            owner,
            Address::repeat_byte(2),
            U256::from(10_000_000u64),
        ))
        .expect("seed the local row");

    assert_eq!(
        adoption_applies(&store, owner, DEPLOYMENT, ReconcileRun::Bootstrap),
        AdoptionCheck::AlreadyTracked(pool_id),
        "a row on the configured PaymentPool is tracked, never foreign"
    );
}

/// A row on the configured contract address but another chain is another
/// deployment's row: the keyed lookup does not see it, so adoption applies,
/// and the row stays in the store for its own deployment.
#[test]
fn adoption_does_not_see_a_row_on_the_same_address_on_another_chain() {
    let owner = Address::repeat_byte(1);
    let pool_id = PoolId::from([0xAA; 32]);
    let store: Arc<dyn BuyerPoolStore> = Arc::new(MemoryBuyerPoolStore::new());
    store
        .record(&BuyerPoolState::new(
            pool_id,
            OTHER_CHAIN,
            owner,
            Address::repeat_byte(2),
            U256::from(10_000_000u64),
        ))
        .expect("seed the local row");

    assert_eq!(
        adoption_applies(&store, owner, DEPLOYMENT, ReconcileRun::Bootstrap),
        AdoptionCheck::Applies,
        "the same PaymentPool address on another chain is another deployment"
    );
    assert!(
        store
            .get_by_owner(OTHER_CHAIN, owner)
            .expect("an in-memory read cannot fail")
            .is_some(),
        "the other deployment's row is kept"
    );
}

/// A pool the owner closed is not a pool to resume on, so the walk keeps
/// going and settles on the live one behind it.
#[tokio::test]
async fn reconcile_skips_a_closing_pool_for_the_open_one_behind_it() {
    use alloy::sol_types::SolValue;

    let owner = Address::repeat_byte(1);
    let open = PoolId::from([0xAA; 32]);
    let closing = PoolId::from([0xBB; 32]);

    let contract = mocked_pool_contract(vec![
        vec![open, closing].abi_encode().into(),
        onchain_pool(owner, PaymentPool::Status::Closing, 10_000_000)
            .abi_encode()
            .into(),
        onchain_pool(owner, PaymentPool::Status::Open, 9_000_000)
            .abi_encode()
            .into(),
    ]);
    let store: Arc<dyn BuyerPoolStore> = Arc::new(MemoryBuyerPoolStore::new());

    assert_eq!(
        bootstrap_reconcile(
            &contract,
            DEPLOYMENT,
            &store,
            owner,
            Address::repeat_byte(2),
            &metrics()
        )
        .await,
        Reconciled::Adopted(open)
    );
    assert_eq!(
        store
            .get_by_owner(DEPLOYMENT, owner)
            .unwrap()
            .unwrap()
            .pool_id,
        open
    );
}

/// An owner with no pools on chain has nothing to adopt, and the first miss
/// opens one the ordinary way.
#[tokio::test]
async fn reconcile_adopts_nothing_when_the_owner_holds_no_pool() {
    use alloy::sol_types::SolValue;

    let owner = Address::repeat_byte(1);
    let contract = mocked_pool_contract(vec![Vec::<PoolId>::new().abi_encode().into()]);
    let store: Arc<dyn BuyerPoolStore> = Arc::new(MemoryBuyerPoolStore::new());

    assert_eq!(
        bootstrap_reconcile(
            &contract,
            DEPLOYMENT,
            &store,
            owner,
            Address::repeat_byte(2),
            &metrics()
        )
        .await,
        Reconciled::NoneHeld
    );
    assert!(store.get_by_owner(DEPLOYMENT, owner).unwrap().is_none());
}

/// A store that already tracks a pool it still owns is left alone, while
/// the boot-time sweep for stranded deposits runs around it.
///
/// The chain is stocked with a DIFFERENT adoptable pool, so a build that
/// dropped the already-tracked check would adopt it and fail the assertion.
/// The queue holds exactly the `getPools` + `getPool` pair that sweep
/// consumes; an empty one would not prove the same thing, because the
/// mocked transport errors an unexpected call and the error path also
/// leaves the row alone (returning [`Reconciled::Unknown`]).
#[tokio::test]
async fn reconcile_is_a_no_op_when_the_store_already_tracks_a_pool() {
    use alloy::sol_types::SolValue;

    let owner = Address::repeat_byte(1);
    let token = Address::repeat_byte(2);
    let existing = PoolId::from([9u8; 32]);
    let other = PoolId::from([0xCC; 32]);

    // Both are open on chain. `existing` must be listed: a tracked pool the
    // chain does NOT list as open is stale, and reconciliation replaces it
    // (see `a_tracked_pool_the_chain_has_closed_is_dropped_and_replaced`).
    // The walk is newest-first, so `other` is read before `existing` — and
    // `other` is what a build that dropped the already-tracked check would
    // adopt, which is what the row assertion below catches.
    let contract = mocked_pool_contract(vec![
        vec![existing, other].abi_encode().into(),
        onchain_pool(owner, PaymentPool::Status::Open, 10_000_000)
            .abi_encode()
            .into(),
        onchain_pool(owner, PaymentPool::Status::Open, 5_000)
            .abi_encode()
            .into(),
    ]);
    let store: Arc<dyn BuyerPoolStore> = Arc::new(MemoryBuyerPoolStore::new());
    store
        .record(&BuyerPoolState::new(
            existing,
            DEPLOYMENT,
            owner,
            token,
            U256::from(5_000u64),
        ))
        .unwrap();

    assert_eq!(
        bootstrap_reconcile(&contract, DEPLOYMENT, &store, owner, token, &metrics()).await,
        Reconciled::KeptTracked(existing)
    );
    assert_eq!(
        store
            .get_by_owner(DEPLOYMENT, owner)
            .unwrap()
            .unwrap()
            .pool_id,
        existing
    );
}

/// The stranded set on the already-tracked path is measured against the
/// pool the STORE names, not the one an adoption would have picked (#2078).
///
/// The chain holds two open pools, neither of them the tracked one. A
/// build that reused the adoption selector would call the newer of the two
/// "in use" and report only the older; both are stranded.
#[test]
fn stranded_set_excludes_only_the_pool_actually_in_use() {
    let owner = Address::repeat_byte(1);
    let in_use = PoolId::from([9u8; 32]);
    let other_a = PoolId::from([0xAA; 32]);
    let other_b = PoolId::from([0xBB; 32]);
    let pools = OwnedPools {
        read: vec![
            (
                other_b,
                onchain_pool(owner, PaymentPool::Status::Open, 8_000),
            ),
            (
                in_use,
                onchain_pool(owner, PaymentPool::Status::Open, 5_000),
            ),
            (
                other_a,
                onchain_pool(owner, PaymentPool::Status::Open, 9_000),
            ),
        ],
        unreadable: Vec::new(),
    };
    assert_eq!(pools.recoverable_beside(in_use), vec![other_b, other_a]);
}

/// A fully-redeemed pool refunds nothing, so it is not reported as a
/// recoverable deposit — the warning promises recoverability, and chasing
/// a zero residual is noise on every boot.
#[test]
fn stranded_set_skips_a_fully_redeemed_pool() {
    let owner = Address::repeat_byte(1);
    let in_use = PoolId::from([9u8; 32]);
    let spent = PoolId::from([0xAA; 32]);
    let mut pool = onchain_pool(owner, PaymentPool::Status::Open, 9_000);
    pool.totalRedeemed = pool.deposit;
    let pools = OwnedPools {
        read: vec![(spent, pool)],
        unreadable: Vec::new(),
    };
    assert!(pools.recoverable_beside(in_use).is_empty());
}

/// The already-tracked path enumerates and reaches the stranded sweep
/// rather than returning early (#2078). Proven by mock consumption: the
/// queue holds exactly `getPools` + three `getPool`s, and the transport
/// errors on an unexpected call, so a build that returned early would
/// leave responses unspent and a build that over-called would fault.
#[tokio::test]
async fn reconcile_sweeps_for_stranded_pools_when_the_store_is_intact() {
    use alloy::sol_types::SolValue;

    let owner = Address::repeat_byte(1);
    let token = Address::repeat_byte(2);
    let existing = PoolId::from([9u8; 32]);
    let stranded_a = PoolId::from([0xAA; 32]);
    let stranded_b = PoolId::from([0xBB; 32]);

    let (contract, asserter) = mocked_pool_contract_with(vec![
        MockCall::Ok(vec![existing, stranded_a, stranded_b].abi_encode().into()),
        // Walked newest-first: `stranded_b`, `stranded_a`, then `existing`.
        // `existing` is listed open because that is the steady state this
        // test describes — the tracked pool is live and the other two are
        // deposits an earlier build left behind.
        MockCall::Ok(
            onchain_pool(owner, PaymentPool::Status::Open, 8_000)
                .abi_encode()
                .into(),
        ),
        MockCall::Ok(
            onchain_pool(owner, PaymentPool::Status::Open, 9_000)
                .abi_encode()
                .into(),
        ),
        MockCall::Ok(
            onchain_pool(owner, PaymentPool::Status::Open, 5_000)
                .abi_encode()
                .into(),
        ),
    ]);
    let store: Arc<dyn BuyerPoolStore> = Arc::new(MemoryBuyerPoolStore::new());
    store
        .record(&BuyerPoolState::new(
            existing,
            DEPLOYMENT,
            owner,
            token,
            U256::from(5_000u64),
        ))
        .unwrap();

    let metrics = metrics();
    assert_eq!(
        bootstrap_reconcile(&contract, DEPLOYMENT, &store, owner, token, &metrics).await,
        Reconciled::KeptTracked(existing)
    );
    // Nothing adopted: the tracked row is untouched.
    assert_eq!(
        store
            .get_by_owner(DEPLOYMENT, owner)
            .unwrap()
            .unwrap()
            .pool_id,
        existing
    );
    // The discriminating assertion. `Asserter` faults only on over-calls,
    // so an unspent queue is the only evidence the sweep ran at all — a
    // build that returned early on `AlreadyTracked` would satisfy both
    // assertions above and leave three responses behind.
    assert_eq!(
        asserter.read_q().len(),
        0,
        "the sweep must read every pool this owner holds"
    );
}

/// A row pointing at a pool the chain no longer lists as open is dropped,
/// and another open pool is adopted in its place (#2078).
///
/// This is the state the node-host `decdn pool close --pool` path leaves
/// behind: it cannot write the daemon's store, so the row survives the
/// close. Dropping it is what stops `adoption_applies` answering
/// `AlreadyTracked` forever and `reuse_or_report` pinning every pull to a
/// pool whose vouchers stop redeeming at its dispute deadline.
#[tokio::test]
async fn a_tracked_pool_the_chain_has_closed_is_dropped_and_replaced() {
    use alloy::sol_types::SolValue;

    let owner = Address::repeat_byte(1);
    let token = Address::repeat_byte(2);
    let closed = PoolId::from([9u8; 32]);
    let live = PoolId::from([0xAA; 32]);

    // `getPools` is append-only — it derives ids from `ownerPoolNonce` and
    // `closePool`/`reclaim` only change a pool's status — so the closed
    // pool is still listed, with `Status::Closed`. That listing, not its
    // absence, is what makes the row droppable. Walked newest-first, so
    // `live` is read before `closed`.
    let contract = mocked_pool_contract(vec![
        vec![closed, live].abi_encode().into(),
        onchain_pool(owner, PaymentPool::Status::Open, 9_000)
            .abi_encode()
            .into(),
        onchain_pool(owner, PaymentPool::Status::Closed, 5_000)
            .abi_encode()
            .into(),
    ]);
    let store: Arc<dyn BuyerPoolStore> = Arc::new(MemoryBuyerPoolStore::new());
    store
        .record(&BuyerPoolState::new(
            closed,
            DEPLOYMENT,
            owner,
            token,
            U256::from(5_000u64),
        ))
        .unwrap();

    assert_eq!(
        bootstrap_reconcile(&contract, DEPLOYMENT, &store, owner, token, &metrics()).await,
        Reconciled::Adopted(live),
        "a stale row must not block adoption of a pool this owner really holds"
    );
    assert_eq!(
        store
            .get_by_owner(DEPLOYMENT, owner)
            .unwrap()
            .unwrap()
            .pool_id,
        live,
        "the stale row must be replaced by the live pool, not kept beside it"
    );
}

/// A tracked pool whose status read FAULTED keeps its row (#2078).
///
/// This is the dangerous direction of the stale-row drop, and the reason
/// `OwnedPools` keeps "unreadable" apart from "not open". `getPool` has no
/// retry, so one rate-limited or timed-out call at bootstrap is enough. If
/// absence from the open set were read as closure, that single fault would
/// delete the node's only record of a funded pool and the next miss would
/// escrow a second deposit — the #2072 failure, self-inflicted, and
/// invisible because the stranded report cannot name a pool it failed to
/// read either.
#[tokio::test]
async fn a_tracked_pool_whose_status_read_failed_keeps_its_row() {
    use alloy::sol_types::SolValue;

    let owner = Address::repeat_byte(1);
    let token = Address::repeat_byte(2);
    let tracked = PoolId::from([9u8; 32]);
    let other = PoolId::from([0xAA; 32]);

    // Walked newest-first, so `tracked` is read first — and faults.
    let (contract, asserter) = mocked_pool_contract_with(vec![
        MockCall::Ok(vec![other, tracked].abi_encode().into()),
        MockCall::Err,
        MockCall::Ok(
            onchain_pool(owner, PaymentPool::Status::Open, 9_000)
                .abi_encode()
                .into(),
        ),
    ]);
    let store: Arc<dyn BuyerPoolStore> = Arc::new(MemoryBuyerPoolStore::new());
    store
        .record(&BuyerPoolState::new(
            tracked,
            DEPLOYMENT,
            owner,
            token,
            U256::from(5_000u64),
        ))
        .unwrap();

    assert_eq!(
        bootstrap_reconcile(&contract, DEPLOYMENT, &store, owner, token, &metrics()).await,
        Reconciled::Unknown
    );
    assert_eq!(
        store
            .get_by_owner(DEPLOYMENT, owner)
            .unwrap()
            .unwrap()
            .pool_id,
        tracked,
        "a getPool fault must never cost the node its tracked pool"
    );
    assert_eq!(
        asserter.read_q().len(),
        0,
        "the walk must reach every queued call"
    );
}

/// A tracked id `getPools` does not list keeps its row too.
///
/// `getPools` derives ids from `ownerPoolNonce` and `closePool`/`reclaim`
/// only change a pool's status, so it is append-only and no on-chain event
/// produces this state. An id missing from it is an anomaly — a wrong
/// contract address, a re-orged chain — and anomalies must not delete
/// records of escrowed funds.
#[tokio::test]
async fn a_tracked_pool_the_chain_does_not_list_keeps_its_row() {
    use alloy::sol_types::SolValue;

    let owner = Address::repeat_byte(1);
    let token = Address::repeat_byte(2);
    let tracked = PoolId::from([9u8; 32]);
    let other = PoolId::from([0xAA; 32]);

    let contract = mocked_pool_contract(vec![
        vec![other].abi_encode().into(),
        onchain_pool(owner, PaymentPool::Status::Open, 9_000)
            .abi_encode()
            .into(),
    ]);
    let store: Arc<dyn BuyerPoolStore> = Arc::new(MemoryBuyerPoolStore::new());
    store
        .record(&BuyerPoolState::new(
            tracked,
            DEPLOYMENT,
            owner,
            token,
            U256::from(5_000u64),
        ))
        .unwrap();

    assert_eq!(
        bootstrap_reconcile(&contract, DEPLOYMENT, &store, owner, token, &metrics()).await,
        Reconciled::Unknown
    );
    assert_eq!(
        store
            .get_by_owner(DEPLOYMENT, owner)
            .unwrap()
            .unwrap()
            .pool_id,
        tracked,
        "an id the chain does not list is unknown, not closed"
    );
}

/// The same stale row with nothing to replace it is still dropped, so the    /// The same stale row with nothing to replace it is still dropped, so the
/// next miss opens a fresh pool rather than reusing the closed one.
#[tokio::test]
async fn a_stale_row_is_dropped_even_when_no_other_pool_is_open() {
    use alloy::sol_types::SolValue;

    let owner = Address::repeat_byte(1);
    let token = Address::repeat_byte(2);
    let closed = PoolId::from([9u8; 32]);

    // `getPools` still lists it, but its status is `Closed`, so it is not
    // in the open set.
    let contract = mocked_pool_contract(vec![
        vec![closed].abi_encode().into(),
        onchain_pool(owner, PaymentPool::Status::Closed, 5_000)
            .abi_encode()
            .into(),
    ]);
    let store: Arc<dyn BuyerPoolStore> = Arc::new(MemoryBuyerPoolStore::new());
    store
        .record(&BuyerPoolState::new(
            closed,
            DEPLOYMENT,
            owner,
            token,
            U256::from(5_000u64),
        ))
        .unwrap();

    assert_eq!(
        bootstrap_reconcile(&contract, DEPLOYMENT, &store, owner, token, &metrics()).await,
        Reconciled::NoneHeld
    );
    assert!(
        store.get_by_owner(DEPLOYMENT, owner).unwrap().is_none(),
        "the row must be gone so the next miss opens a fresh pool"
    );
}

/// A failed enumeration on the already-tracked path is a warning, not an
/// adoption failure. The counter's meaning — and the runbook's reading of
/// it — is "about to open a second pool", which this path never is.
#[tokio::test]
async fn a_failed_stranded_sweep_is_not_counted_as_an_adoption_failure() {
    let owner = Address::repeat_byte(1);
    let token = Address::repeat_byte(2);
    let existing = PoolId::from([9u8; 32]);

    // Empty queue: the mocked transport errors the `getPools` call.
    let contract = mocked_pool_contract(vec![]);
    let store: Arc<dyn BuyerPoolStore> = Arc::new(MemoryBuyerPoolStore::new());
    store
        .record(&BuyerPoolState::new(
            existing,
            DEPLOYMENT,
            owner,
            token,
            U256::from(5_000u64),
        ))
        .unwrap();

    let metrics = metrics();
    assert_eq!(
        bootstrap_reconcile(&contract, DEPLOYMENT, &store, owner, token, &metrics).await,
        Reconciled::Unknown
    );
    assert_eq!(
        adoption_failures(&metrics),
        0,
        "a stranded sweep that could not run is not an adoption failure"
    );
    assert_eq!(
        store
            .get_by_owner(DEPLOYMENT, owner)
            .unwrap()
            .unwrap()
            .pool_id,
        existing,
        "a chain read that failed must never cost the node its tracked pool"
    );
}

/// A service wired to a mocked chain and an in-memory store, for the lane
/// seed. Built field-wise rather than through `bootstrap`, which would spend
/// mock responses on its `usdc()` self-check and approval.
fn mocked_service(
    responses: Vec<alloy::primitives::Bytes>,
    store: Arc<dyn BuyerPoolStore>,
    signer: Arc<PrivateKeySigner>,
    owner: Address,
) -> BuyerPoolService<impl Provider + Clone + 'static> {
    mocked_service_on(mocked_pool_contract(responses), store, signer, owner)
}

/// [`mocked_service`] on a caller-built `contract`.
fn mocked_service_on<P: Provider + Clone + 'static>(
    contract: PaymentPool::PaymentPoolInstance<P>,
    store: Arc<dyn BuyerPoolStore>,
    signer: Arc<PrivateKeySigner>,
    owner: Address,
) -> BuyerPoolService<P> {
    BuyerPoolService {
        contract,
        store,
        signer,
        deployment: DEPLOYMENT,
        voucher_domain: Eip712Domain::default(),
        token: Address::repeat_byte(2),
        owner,
        working_deposit: U256::from(10_000_000u64),
        open_in_flight: Arc::new(Mutex::new(None)),
        open_hold: SlotHold::open(),
        topup_in_flight: Arc::new(Mutex::new(None)),
        topup_hold: SlotHold::top_up(),
        seed_slots: Mutex::new(HashMap::new()),
        live_pools: LivePools::default(),
        metrics: Arc::new(Metrics::new()),
        _reclaimer: AbortOnDropHandle::new(tokio::spawn(std::future::pending())),
    }
}

/// A `record_progress` below the recorded amount is a superseded write that
/// leaves the record alone, and one above it advances the lane.
#[tokio::test]
async fn record_progress_only_moves_the_lane_up() {
    let owner = Address::repeat_byte(1);
    let signer = Arc::new(PrivateKeySigner::random());
    let pool_id = PoolId::from([0x5A; 32]);
    let provider = Address::repeat_byte(0xB0);
    let lane = LaneKey {
        pool_id,
        signer: signer.address(),
        provider,
    };
    let store: Arc<dyn BuyerPoolStore> = Arc::new(MemoryBuyerPoolStore::new());
    let mut state = BuyerPoolState::new(
        pool_id,
        DEPLOYMENT,
        owner,
        Address::repeat_byte(2),
        U256::from(10_000_000u64),
    );
    state
        .advance_lane(lane, U256::from(900u64), U256::from(90u64))
        .expect("seed the lane");
    store.record(&state).expect("record the pool");
    let svc = mocked_service(Vec::new(), Arc::clone(&store), Arc::clone(&signer), owner);
    let lane_record = || {
        store
            .get_by_owner(DEPLOYMENT, owner)
            .expect("read")
            .and_then(|s| s.lane_progress(lane))
            .expect("lane record")
    };

    let totals = |amount: u64, bytes: u64| BuyerLaneProgress {
        last_amount: U256::from(amount),
        last_bytes: U256::from(bytes),
    };
    svc.record_progress(provider, pool_id, ProgressWrite::new(totals(65, 600)))
        .expect("a superseded write is not an error");
    assert_eq!(lane_record(), totals(90, 900), "the write is monotone");

    svc.record_progress(provider, pool_id, ProgressWrite::new(totals(95, 1_000)))
        .expect("the advance lands");
    assert_eq!(lane_record(), totals(95, 1_000));
}

/// The pull hot path reads the row keyed by its own deployment, so a row of
/// another deployment under the same owner never answers it.
#[tokio::test]
async fn the_pull_path_ignores_a_row_from_another_deployment() {
    the_pull_path_ignores_a_row_on(OTHER_CONTRACT);
}

/// The same pull-path filter for a row on the configured contract address
/// but another chain.
#[tokio::test]
async fn the_pull_path_ignores_a_row_from_the_same_address_on_another_chain() {
    the_pull_path_ignores_a_row_on(OTHER_CHAIN);
}

/// Seed a row on `foreign` and read it through the pull path of a service
/// that buys on [`DEPLOYMENT`]. Needs a Tokio runtime: the service spawns.
fn the_pull_path_ignores_a_row_on(foreign: Deployment) {
    let owner = Address::repeat_byte(1);
    let store: Arc<dyn BuyerPoolStore> = Arc::new(MemoryBuyerPoolStore::new());
    store
        .record(&BuyerPoolState::new(
            PoolId::from([0xAA; 32]),
            foreign,
            owner,
            Address::repeat_byte(2),
            U256::from(10_000_000u64),
        ))
        .expect("seed the foreign row");
    let svc = mocked_service(
        Vec::new(),
        Arc::clone(&store),
        Arc::new(PrivateKeySigner::random()),
        owner,
    );

    assert!(
        svc.reuse_or_report().expect("a readable store").is_none(),
        "a row on another PaymentPool deployment must read as no row, so the caller \
         opens a fresh pool instead of paying against it"
    );
    assert!(
        store.get_by_owner(foreign, owner).unwrap().is_some(),
        "the other deployment's row stays in the store under its own key"
    );
}

/// The re-check under the open slot suppresses the open only for a row on
/// this deployment. A foreign row that bootstrap could not drop already
/// reads as no row on the pull path; if the re-check counted it as live,
/// every pull would skip the open and find no pool again.
#[tokio::test]
async fn the_open_recheck_ignores_a_row_from_another_deployment() {
    for (seeded, opens) in [
        (OTHER_CHAIN, true),
        (OTHER_CONTRACT, true),
        (DEPLOYMENT, false),
    ] {
        let owner = Address::repeat_byte(1);
        let store: Arc<dyn BuyerPoolStore> = Arc::new(MemoryBuyerPoolStore::new());
        store
            .record(&BuyerPoolState::new(
                PoolId::from([0xAA; 32]),
                seeded,
                owner,
                Address::repeat_byte(2),
                U256::from(10_000_000u64),
            ))
            .expect("seed the row");
        // One faulting call: an open that goes ahead spends it and fails.
        let (contract, asserter) = mocked_pool_contract_with(vec![MockCall::Err]);
        let result = run_open(
            &contract,
            &store,
            open_request(owner),
            None,
            &LivePools::default(),
            &SlotHold::open(),
            &metrics(),
        )
        .await;
        if opens {
            assert!(
                result.is_err(),
                "a row on {seeded:?} must not suppress the open"
            );
            assert!(asserter.read_q().is_empty(), "the open reached the chain");
        } else {
            assert!(result.is_ok(), "a row on this deployment is the live pool");
            assert_eq!(asserter.read_q().len(), 1, "no open was attempted");
        }
    }
}

/// A tracked pool that no longer accepts funds does not suppress the open of
/// its replacement (ADR 003 § Funding recovery): the funding recovery step
/// names it, and the open goes ahead although the store still tracks it.
#[tokio::test]
async fn a_replacement_open_runs_past_the_closed_pool_it_replaces() {
    let owner = Address::repeat_byte(1);
    let closed = PoolId::from([0xAA; 32]);
    let store: Arc<dyn BuyerPoolStore> = Arc::new(MemoryBuyerPoolStore::new());
    store
        .record(&BuyerPoolState::new(
            closed,
            DEPLOYMENT,
            owner,
            Address::repeat_byte(2),
            U256::from(10_000_000u64),
        ))
        .expect("seed the row");
    // One faulting call: an open that goes ahead spends it and fails.
    let (contract, asserter) = mocked_pool_contract_with(vec![MockCall::Err]);
    let result = run_open(
        &contract,
        &store,
        open_request(owner),
        Some(closed),
        &LivePools::default(),
        &SlotHold::open(),
        &metrics(),
    )
    .await;
    assert!(result.is_err(), "the replacement open reached the chain");
    assert!(
        asserter.read_q().is_empty(),
        "the open spent the scripted call"
    );
}

/// A lane this node has been paid on, but has no local record of, resumes
/// from the chain's watermark.
///
/// `PoolLedger` signs `prior + accrued`, so resuming from zero would put
/// every cumulative at or below the contract's watermark, where
/// `redeemMany` pays nothing — the node would stream real bytes and buy
/// none of them (#2072).
#[tokio::test]
async fn a_lane_with_no_local_record_resumes_from_the_chain_watermark() {
    use alloy::sol_types::SolValue;

    let owner = Address::repeat_byte(1);
    let provider_addr = Address::repeat_byte(3);
    let pool_id = PoolId::from([7u8; 32]);
    let signer = signer();

    let store: Arc<dyn BuyerPoolStore> = Arc::new(MemoryBuyerPoolStore::new());
    let adopted = BuyerPoolState::new(
        pool_id,
        DEPLOYMENT,
        owner,
        Address::repeat_byte(2),
        U256::from(10_000_000u64),
    );
    store.record(&adopted).unwrap();

    let service = mocked_service(
        vec![191_205u64.abi_encode().into()],
        Arc::clone(&store),
        Arc::clone(&signer),
        owner,
    );

    let seeded = service
        .reseed_lane_from_chain(adopted, provider_addr)
        .await
        .expect("seed succeeds");
    let lane = LaneKey {
        pool_id,
        signer: signer.address(),
        provider: provider_addr,
    };
    let progress = seeded.lane_progress(lane).expect("lane seeded");
    assert_eq!(progress.last_amount, U256::from(191_205u64));
    assert_eq!(
        progress.last_bytes,
        U256::ZERO,
        "the chain holds no byte count"
    );
    // And it is durable, so the next pull does not re-read the chain.
    assert!(
        store
            .get_by_owner(DEPLOYMENT, owner)
            .unwrap()
            .unwrap()
            .lane_progress(lane)
            .is_some()
    );
}

/// Two streams that both find the lane missing seed it once. Both pass the
/// lock-free check and wait on the lane's seed slot; the second then takes
/// the first one's seed from the store and reads no watermark, so a mock
/// with one queued `getWatermark` answers both. The slot leaves the map
/// with the last of them.
#[tokio::test]
async fn concurrent_reseeds_of_one_lane_read_the_chain_once() {
    concurrent_reseeds_read_the_chain_once(191_205).await;
}

/// A zero watermark persists nothing, so the row cannot stop the next
/// stream in the queue from asking the chain again. The slot's shared read
/// does: a mock with one queued zero `getWatermark` answers both streams,
/// and both resume the lane from zero.
#[tokio::test]
async fn concurrent_reseeds_of_a_zero_watermark_read_the_chain_once() {
    concurrent_reseeds_read_the_chain_once(0).await;
}

async fn concurrent_reseeds_read_the_chain_once(amount: u64) {
    use alloy::sol_types::SolValue;

    let owner = Address::repeat_byte(1);
    let provider_addr = Address::repeat_byte(3);
    let pool_id = PoolId::from([7u8; 32]);
    let signer = signer();

    let store: Arc<dyn BuyerPoolStore> = Arc::new(MemoryBuyerPoolStore::new());
    let adopted = BuyerPoolState::new(
        pool_id,
        DEPLOYMENT,
        owner,
        Address::repeat_byte(2),
        U256::from(10_000_000u64),
    );
    store.record(&adopted).unwrap();
    let service = mocked_service(
        vec![amount.abi_encode().into()],
        Arc::clone(&store),
        Arc::clone(&signer),
        owner,
    );
    let lane = LaneKey {
        pool_id,
        signer: signer.address(),
        provider: provider_addr,
    };

    // Hold the lane's slot until both seeds are parked on it, so the second
    // passes the lock-free check against the same empty snapshot.
    let turn = service.seed_turn(lane);
    let held = turn.slot.lock().await;
    let (first, second, ()) = tokio::join!(
        service.reseed_lane_from_chain(adopted.clone(), provider_addr),
        service.reseed_lane_from_chain(adopted, provider_addr),
        async move {
            tokio::task::yield_now().await;
            drop(held);
        },
    );
    for seeded in [first, second] {
        let seeded = seeded.expect("both seeds succeed on one chain read");
        if amount == 0 {
            assert_eq!(
                seeded.lane_progress(lane),
                None,
                "a zero lane resumes from zero"
            );
        } else {
            let progress = seeded.lane_progress(lane).expect("lane seeded");
            assert_eq!(progress.last_amount, U256::from(amount));
            assert_eq!(progress.last_bytes, U256::ZERO);
        }
    }
    drop(turn);
    assert!(
        service
            .seed_slots
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .is_empty(),
        "the slot leaves the map with the last stream that held it"
    );
}

/// #2292: a lane seeded from chain on an adopted row takes its watermark
/// out of the row's redeemed spend, so the pool spend counts it once.
#[tokio::test]
async fn a_lane_seeded_on_an_adopted_row_counts_its_watermark_once() {
    use alloy::sol_types::SolValue;

    let owner = Address::repeat_byte(1);
    let provider_addr = Address::repeat_byte(3);
    let pool_id = PoolId::from([7u8; 32]);
    let signer = signer();
    let store: Arc<dyn BuyerPoolStore> = Arc::new(MemoryBuyerPoolStore::new());
    let adopted = BuyerPoolState::adopt(
        pool_id,
        DEPLOYMENT,
        owner,
        Address::repeat_byte(2),
        U256::from(10_000_000u64),
        U256::from(9_500_000u64),
    );
    store.record(&adopted).unwrap();
    let service = mocked_service(
        vec![1_000_000u64.abi_encode().into()],
        Arc::clone(&store),
        Arc::clone(&signer),
        owner,
    );

    let seeded = service
        .reseed_lane_from_chain(adopted, provider_addr)
        .await
        .expect("seed succeeds");
    assert_eq!(seeded.redeemed_elsewhere(), U256::from(8_500_000u64));
    assert_eq!(seeded.pool_spend(), U256::from(9_500_000u64));
    let row = store.get_by_owner(DEPLOYMENT, owner).unwrap().unwrap();
    assert_eq!(row.redeemed_elsewhere(), U256::from(8_500_000u64));
    assert_eq!(row.pool_spend(), U256::from(9_500_000u64));
}

/// A lane the node already tracks locally is never re-read from the chain.
///
/// The chain is stocked with a watermark ABOVE the local one, so a build
/// that dropped the `lane_progress` guard would read it, advance the lane and
/// fail the equality. An empty queue would not distinguish the two: the
/// mocked transport errors an unexpected call, and the error path is now a
/// refusal, which this test would then see as a different failure.
#[tokio::test]
async fn a_lane_with_local_progress_is_not_re_read_from_the_chain() {
    use alloy::sol_types::SolValue;

    let owner = Address::repeat_byte(1);
    let provider_addr = Address::repeat_byte(3);
    let signer = signer();
    let state = pool_with_lane(
        signer.address(),
        provider_addr,
        U256::from(8_192u64),
        U256::from(400_000u64),
    );

    let store: Arc<dyn BuyerPoolStore> = Arc::new(MemoryBuyerPoolStore::new());
    store.record(&state).unwrap();
    let service = mocked_service(
        vec![999_999u64.abi_encode().into()],
        Arc::clone(&store),
        Arc::clone(&signer),
        owner,
    );

    let out = service
        .reseed_lane_from_chain(state.clone(), provider_addr)
        .await
        .expect("a tracked lane needs no chain read");
    assert_eq!(out, state);
}

/// A lane nobody has ever redeemed on reads `(0, 0)`, which is already the
/// right resume point — so nothing is written and the state is unchanged.
#[tokio::test]
async fn a_never_paid_lane_is_left_at_zero() {
    use alloy::sol_types::SolValue;

    let owner = Address::repeat_byte(1);
    let signer = signer();
    let state = BuyerPoolState::new(
        PoolId::from([7u8; 32]),
        DEPLOYMENT,
        owner,
        Address::repeat_byte(2),
        U256::from(10_000_000u64),
    );
    // Recorded, so a build that dropped the `(0, 0)` guard would commit a
    // zero lane and raise `lane_count`, failing the assertion below. Against
    // an unrecorded state the write would be a no-op and pass vacuously.
    let store: Arc<dyn BuyerPoolStore> = Arc::new(MemoryBuyerPoolStore::new());
    store.record(&state).unwrap();
    let service = mocked_service(
        vec![0u64.abi_encode().into()],
        Arc::clone(&store),
        Arc::clone(&signer),
        owner,
    );

    let out = service
        .reseed_lane_from_chain(state.clone(), Address::repeat_byte(3))
        .await
        .expect("a never-paid lane resumes at zero, it does not refuse");
    assert_eq!(out, state);
    assert_eq!(out.lane_count(), 0);
    assert_eq!(
        store
            .get_by_owner(DEPLOYMENT, owner)
            .unwrap()
            .unwrap()
            .lane_count(),
        0,
        "a zero watermark must not be committed as a lane"
    );
}

/// An unreadable watermark REFUSES the pull, marked as this node's own fault.
///
/// Resuming from zero is not a recoverable degradation: the pull would
/// persist its own progress, give the lane a local row, and the
/// `lane_progress` guard would then stop the reseed ever running for that
/// provider again — stranding the lane below the chain watermark
/// permanently. `LocalPullFault` is what makes the classifier exonerate the
/// peer and refuse rather than report the blob absent.
#[tokio::test]
async fn an_unreadable_watermark_refuses_the_pull_as_a_local_fault() {
    let owner = Address::repeat_byte(1);
    let state = seedable_row(owner);
    let store: Arc<dyn BuyerPoolStore> = Arc::new(MemoryBuyerPoolStore::new());
    store.record(&state).unwrap();
    // No queued response: the mocked transport errors the `getWatermark`.
    let service = mocked_service(Vec::new(), store, signer(), owner);

    let err = service
        .reseed_lane_from_chain(state, Address::repeat_byte(3))
        .await
        .expect_err("an unreadable watermark must refuse, not resume from zero");
    assert_seed_refusal(&err, &service.metrics, "read the lane's on-chain watermark");
}

/// A row that vanishes while its lane waits to seed refuses the pull: seeding
/// it would pay against a pool the store no longer records.
#[tokio::test]
async fn a_vanished_row_refuses_the_pull_as_a_local_fault() {
    let owner = Address::repeat_byte(1);
    let state = seedable_row(owner);
    let store: Arc<dyn BuyerPoolStore> = Arc::new(MemoryBuyerPoolStore::new());
    let service = mocked_service(Vec::new(), store, signer(), owner);

    let err = service
        .reseed_lane_from_chain(state, Address::repeat_byte(3))
        .await
        .expect_err("a vanished row must refuse, not seed an untracked pool");
    assert_seed_refusal(
        &err,
        &service.metrics,
        "vanished before its lane could be seeded",
    );
}

/// A store that cannot be read under the seed lock refuses the pull: the node
/// cannot tell whether a sibling already seeded the lane.
#[tokio::test]
async fn an_unreadable_store_under_the_seed_lock_refuses_the_pull() {
    let owner = Address::repeat_byte(1);
    let state = seedable_row(owner);
    let store: Arc<dyn BuyerPoolStore> = Arc::new(FailingStore);
    let service = mocked_service(Vec::new(), store, signer(), owner);

    let err = service
        .reseed_lane_from_chain(state, Address::repeat_byte(3))
        .await
        .expect_err("an unreadable store must refuse, not seed blind");
    assert_seed_refusal(
        &err,
        &service.metrics,
        "re-read the buyer pool before seeding a lane",
    );
}

/// A seed the store cannot persist refuses the pull: an unpersisted seed
/// leaves the lane to resume from zero on the next pull.
#[tokio::test]
async fn a_failed_seed_persist_refuses_the_pull_as_a_local_fault() {
    let (service, result) = seed_against(SeedAnswer::Fault).await;
    let err = result.expect_err("an unpersisted seed must refuse, not resume from zero");
    assert_seed_refusal(
        &err,
        &service.metrics,
        "persist the lane's on-chain watermark",
    );
}

/// A row that vanishes between the re-read and the seed write refuses the
/// pull, exactly as one that vanished before the re-read does: paying on would
/// pay against a pool the store no longer records.
#[tokio::test]
async fn a_row_vanishing_under_the_seed_write_refuses_the_pull() {
    let (service, result) = seed_against(SeedAnswer::UnknownPool).await;
    let err = result.expect_err("a seed persisted against no row must refuse");
    assert_seed_refusal(
        &err,
        &service.metrics,
        "vanished before its lane seed could be persisted",
    );
}

/// A row a newer pool replaced under the seed write is not a refusal: the pull
/// pins the row the store holds now, and nothing is metered as a failure.
#[tokio::test]
async fn a_pool_replaced_under_the_seed_write_is_not_a_refusal() {
    let (service, result) = seed_against(SeedAnswer::PoolMismatch).await;
    result.expect("a replaced pool pins the replacement");
    let text = service.metrics.encode().expect("encode metrics");
    for name in [
        "decdn_node_pull_pool_open_failures_total",
        "decdn_buyer_lane_seed_failures_total",
    ] {
        assert!(
            text.lines().any(|l| l == format!("{name} 0")),
            "{name} must not move on a replaced pool"
        );
    }
}

/// Reseed a recorded row against a non-zero chain watermark, with the store's
/// `seed_progress` answering `answer`.
async fn seed_against(
    answer: SeedAnswer,
) -> (
    BuyerPoolService<impl Provider + Clone + 'static>,
    Result<BuyerPoolState>,
) {
    use alloy::sol_types::SolValue;

    let owner = Address::repeat_byte(1);
    let state = seedable_row(owner);
    let inner = MemoryBuyerPoolStore::new();
    inner.record(&state).unwrap();
    let store: Arc<dyn BuyerPoolStore> = Arc::new(WriteOnlyFault(inner, answer, Arc::default()));
    let watermark = 191_205u64;
    let service = mocked_service(vec![watermark.abi_encode().into()], store, signer(), owner);
    let result = service
        .reseed_lane_from_chain(state, Address::repeat_byte(3))
        .await;
    (service, result)
}

/// A pool row with no lane progress, so a reseed reaches the chain.
fn seedable_row(owner: Address) -> BuyerPoolState {
    BuyerPoolState::new(
        PoolId::from([7u8; 32]),
        DEPLOYMENT,
        owner,
        Address::repeat_byte(2),
        U256::from(10_000_000u64),
    )
}

/// Assert `err` is the seed leg named by `leg`, refused as this node's own
/// fault and reported at the raising site.
///
/// `OpenReported` tells the classifier the failure is already metered, so the
/// site must have moved the open-failure total once, beside the by-cause
/// lane-seed counter.
fn assert_seed_refusal(err: &anyhow::Error, metrics: &Metrics, leg: &str) {
    assert!(
        format!("{err:#}").contains(leg),
        "expected the `{leg}` leg, got: {err:#}"
    );
    assert!(
        err.downcast_ref::<LocalPullFault>().is_some(),
        "the refusal is this node's fault, not the upstream's"
    );
    assert!(
        err.downcast_ref::<OpenReported>().is_some(),
        "the raising site reports it, so the classifier must not restate it"
    );
    let text = metrics.encode().expect("encode metrics");
    for name in [
        "decdn_node_pull_pool_open_failures_total",
        "decdn_buyer_lane_seed_failures_total",
    ] {
        assert!(
            text.lines().any(|l| l == format!("{name} 1")),
            "{name} must read 1 after one seed refusal"
        );
    }
}

/// A `BuyerPoolStore` whose every read and write faults, for the legs
/// `MemoryBuyerPoolStore` cannot express.
#[derive(Debug)]
struct FailingStore;

impl BuyerPoolStore for FailingStore {
    fn load_all(&self) -> std::result::Result<decdn_incentive::BuyerLoad, StoreError> {
        Err(StoreError::Backend("load_all faulted".into()))
    }
    fn record(&self, _state: &BuyerPoolState) -> std::result::Result<(), StoreError> {
        Err(StoreError::Backend("record faulted".into()))
    }
    fn forget(&self, _d: Deployment, _owner: Address) -> std::result::Result<(), StoreError> {
        Err(StoreError::Backend("forget faulted".into()))
    }
    fn get_by_pool_id(
        &self,
        _d: Deployment,
        _pool_id: PoolId,
    ) -> std::result::Result<Option<BuyerPoolState>, StoreError> {
        Err(StoreError::Backend("get_by_pool_id faulted".into()))
    }
    fn forget_if_pool(
        &self,
        _d: Deployment,
        _owner: Address,
        _pool_id: PoolId,
    ) -> std::result::Result<bool, StoreError> {
        Err(StoreError::Backend("forget_if_pool faulted".into()))
    }
    fn get_by_owner(
        &self,
        _d: Deployment,
        _owner: Address,
    ) -> std::result::Result<Option<BuyerPoolState>, StoreError> {
        Err(StoreError::Backend("get_by_owner faulted".into()))
    }
    fn advance_progress(
        &self,
        _d: Deployment,
        _owner: Address,
        _pool_id: PoolId,
        _lane: LaneKey,
        _bytes: U256,
        _amount: U256,
    ) -> std::result::Result<AdvanceOutcome, StoreError> {
        Err(StoreError::Backend("advance_progress faulted".into()))
    }
    fn seed_progress(
        &self,
        _d: Deployment,
        _owner: Address,
        _pool_id: PoolId,
        _lane: LaneKey,
        _bytes: U256,
        _amount: U256,
    ) -> std::result::Result<AdvanceOutcome, StoreError> {
        Err(StoreError::Backend("seed_progress faulted".into()))
    }
    fn add_deposit(
        &self,
        _d: Deployment,
        _owner: Address,
        _pool_id: PoolId,
        _additional: U256,
    ) -> std::result::Result<decdn_incentive::DepositOutcome, StoreError> {
        Err(StoreError::Backend("add_deposit faulted".into()))
    }
    fn confirm_writable(&self) -> std::result::Result<(), StoreError> {
        Err(StoreError::Backend("confirm_writable faulted".into()))
    }
    fn delegate_lanes(
        &self,
        _deployment: decdn_incentive::Deployment,
        _pool_id: PoolId,
        _signer: Address,
    ) -> std::result::Result<Vec<(Address, BuyerLaneProgress)>, StoreError> {
        Err(StoreError::Backend("delegate_lanes faulted".into()))
    }
    fn advance_delegate_progress(
        &self,
        _deployment: decdn_incentive::Deployment,
        _lane: LaneKey,
        _totals: BuyerLaneProgress,
    ) -> std::result::Result<decdn_incentive::AdvanceOutcome, StoreError> {
        Err(StoreError::Backend(
            "advance_delegate_progress faulted".into(),
        ))
    }

    fn lane_salt(&self) -> std::result::Result<decdn_incentive::lane_signer::LaneSalt, StoreError> {
        Err(StoreError::Backend("lane_salt faulted".into()))
    }
}

/// A fully-redeemed pool is still `Open` on chain, and adopting it would
/// wedge buying for good: `reuse_or_report` would answer `Some` forever
/// against a deposit that can fund no voucher, so no fresh pool would open.
/// The walk passes it over for the solvent one behind it.
#[tokio::test]
async fn reconcile_skips_a_fully_redeemed_pool() {
    use alloy::sol_types::SolValue;

    let owner = Address::repeat_byte(1);
    let solvent = PoolId::from([0xAA; 32]);
    let drained = PoolId::from([0xBB; 32]);

    let mut spent = onchain_pool(owner, PaymentPool::Status::Open, 10_000_000);
    spent.totalRedeemed = 10_000_000;
    let contract = mocked_pool_contract(vec![
        vec![solvent, drained].abi_encode().into(),
        spent.abi_encode().into(),
        onchain_pool(owner, PaymentPool::Status::Open, 9_000_000)
            .abi_encode()
            .into(),
    ]);
    let store: Arc<dyn BuyerPoolStore> = Arc::new(MemoryBuyerPoolStore::new());

    assert_eq!(
        bootstrap_reconcile(
            &contract,
            DEPLOYMENT,
            &store,
            owner,
            Address::repeat_byte(2),
            &metrics()
        )
        .await,
        Reconciled::Adopted(solvent)
    );
    assert_eq!(
        store
            .get_by_owner(DEPLOYMENT, owner)
            .unwrap()
            .unwrap()
            .pool_id,
        solvent
    );
}

/// An unreadable store adopts nothing and counts the fault. Writing an
/// adopted row into a store whose contents are unknown risks a second row
/// beside one already there — the failure adoption exists to prevent — so
/// `Unknown` must not be treated as `Applies`.
#[tokio::test]
async fn reconcile_counts_an_unreadable_store_and_adopts_nothing() {
    let owner = Address::repeat_byte(1);
    let store: Arc<dyn BuyerPoolStore> = Arc::new(FailingStore);
    let metrics = metrics();
    // Empty queue: reaching the chain at all would be the bug.
    let contract = mocked_pool_contract(Vec::new());

    assert_eq!(
        adoption_applies(&store, owner, DEPLOYMENT, ReconcileRun::Bootstrap),
        AdoptionCheck::Unknown
    );
    assert_eq!(
        bootstrap_reconcile(
            &contract,
            DEPLOYMENT,
            &store,
            owner,
            Address::repeat_byte(2),
            &metrics
        )
        .await,
        Reconciled::Unknown
    );
    assert_eq!(
        adoption_failures(&metrics),
        1,
        "an unreadable store is a counted adoption fault, not a quiet skip"
    );
}

/// A store whose reads answer normally, whose `record`, `add_deposit` and
/// `confirm_writable` fault, and whose `seed_progress` answers with the
/// scripted [`SeedAnswer`]: a store that stopped taking writes, which
/// `MemoryBuyerPoolStore` cannot express. The counter is how many more
/// `add_deposit` calls it takes before it faults.
#[derive(Debug)]
struct WriteOnlyFault(
    MemoryBuyerPoolStore,
    SeedAnswer,
    Arc<std::sync::atomic::AtomicU32>,
);

/// What [`WriteOnlyFault`]'s `seed_progress` answers.
#[derive(Debug, Clone, Copy)]
enum SeedAnswer {
    /// A store fault.
    Fault,
    /// The owner's row is gone.
    UnknownPool,
    /// The owner's row names a newer pool.
    PoolMismatch,
}

impl BuyerPoolStore for WriteOnlyFault {
    fn load_all(&self) -> std::result::Result<decdn_incentive::BuyerLoad, StoreError> {
        self.0.load_all()
    }
    fn record(&self, _state: &BuyerPoolState) -> std::result::Result<(), StoreError> {
        Err(StoreError::Backend("disk full".into()))
    }
    fn forget(&self, d: Deployment, owner: Address) -> std::result::Result<(), StoreError> {
        self.0.forget(d, owner)
    }
    fn get_by_pool_id(
        &self,
        d: Deployment,
        pool_id: PoolId,
    ) -> std::result::Result<Option<BuyerPoolState>, StoreError> {
        self.0.get_by_pool_id(d, pool_id)
    }
    fn forget_if_pool(
        &self,
        d: Deployment,
        owner: Address,
        pool_id: PoolId,
    ) -> std::result::Result<bool, StoreError> {
        self.0.forget_if_pool(d, owner, pool_id)
    }
    fn get_by_owner(
        &self,
        d: Deployment,
        owner: Address,
    ) -> std::result::Result<Option<BuyerPoolState>, StoreError> {
        self.0.get_by_owner(d, owner)
    }
    fn advance_progress(
        &self,
        d: Deployment,
        owner: Address,
        pool_id: PoolId,
        lane: LaneKey,
        bytes: U256,
        amount: U256,
    ) -> std::result::Result<AdvanceOutcome, StoreError> {
        self.0
            .advance_progress(d, owner, pool_id, lane, bytes, amount)
    }
    fn seed_progress(
        &self,
        _d: Deployment,
        _owner: Address,
        _pool_id: PoolId,
        _lane: LaneKey,
        _bytes: U256,
        _amount: U256,
    ) -> std::result::Result<AdvanceOutcome, StoreError> {
        match self.1 {
            SeedAnswer::Fault => Err(StoreError::Backend("disk full".into())),
            SeedAnswer::UnknownPool => Ok(AdvanceOutcome::UnknownPool),
            SeedAnswer::PoolMismatch => Ok(AdvanceOutcome::PoolMismatch),
        }
    }
    fn add_deposit(
        &self,
        d: Deployment,
        owner: Address,
        pool_id: PoolId,
        additional: U256,
    ) -> std::result::Result<decdn_incentive::DepositOutcome, StoreError> {
        use std::sync::atomic::Ordering;

        let taken = self
            .2
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            });
        if taken.is_err() {
            return Err(StoreError::Backend("disk full".into()));
        }
        self.0.add_deposit(d, owner, pool_id, additional)
    }
    fn confirm_writable(&self) -> std::result::Result<(), StoreError> {
        Err(StoreError::Backend("disk full".into()))
    }
    fn delegate_lanes(
        &self,
        deployment: decdn_incentive::Deployment,
        pool_id: PoolId,
        signer: Address,
    ) -> std::result::Result<Vec<(Address, BuyerLaneProgress)>, StoreError> {
        self.0.delegate_lanes(deployment, pool_id, signer)
    }
    fn advance_delegate_progress(
        &self,
        deployment: decdn_incentive::Deployment,
        lane: LaneKey,
        totals: BuyerLaneProgress,
    ) -> std::result::Result<decdn_incentive::AdvanceOutcome, StoreError> {
        self.0.advance_delegate_progress(deployment, lane, totals)
    }

    fn lane_salt(&self) -> std::result::Result<decdn_incentive::lane_signer::LaneSalt, StoreError> {
        self.0.lane_salt()
    }
}

/// Faults only `forget_if_pool`, so a test can hold a stale row that
/// refuses to be dropped — the one state `drop_stale_row` returns `false`
/// for. Every other operation is the real in-memory store.
struct ForgetFault(MemoryBuyerPoolStore);
impl BuyerPoolStore for ForgetFault {
    fn load_all(&self) -> std::result::Result<decdn_incentive::BuyerLoad, StoreError> {
        self.0.load_all()
    }
    fn record(&self, state: &BuyerPoolState) -> std::result::Result<(), StoreError> {
        self.0.record(state)
    }
    fn forget(&self, d: Deployment, owner: Address) -> std::result::Result<(), StoreError> {
        self.0.forget(d, owner)
    }
    fn get_by_pool_id(
        &self,
        d: Deployment,
        pool_id: PoolId,
    ) -> std::result::Result<Option<BuyerPoolState>, StoreError> {
        self.0.get_by_pool_id(d, pool_id)
    }
    fn forget_if_pool(
        &self,
        _d: Deployment,
        _owner: Address,
        _pool_id: PoolId,
    ) -> std::result::Result<bool, StoreError> {
        Err(StoreError::Backend("forget faulted".into()))
    }
    fn get_by_owner(
        &self,
        d: Deployment,
        owner: Address,
    ) -> std::result::Result<Option<BuyerPoolState>, StoreError> {
        self.0.get_by_owner(d, owner)
    }
    fn advance_progress(
        &self,
        d: Deployment,
        owner: Address,
        pool_id: PoolId,
        lane: LaneKey,
        bytes: U256,
        amount: U256,
    ) -> std::result::Result<AdvanceOutcome, StoreError> {
        self.0
            .advance_progress(d, owner, pool_id, lane, bytes, amount)
    }
    fn seed_progress(
        &self,
        d: Deployment,
        owner: Address,
        pool_id: PoolId,
        lane: LaneKey,
        bytes: U256,
        amount: U256,
    ) -> std::result::Result<AdvanceOutcome, StoreError> {
        self.0.seed_progress(d, owner, pool_id, lane, bytes, amount)
    }
    fn add_deposit(
        &self,
        d: Deployment,
        owner: Address,
        pool_id: PoolId,
        additional: U256,
    ) -> std::result::Result<decdn_incentive::DepositOutcome, StoreError> {
        self.0.add_deposit(d, owner, pool_id, additional)
    }
    fn confirm_writable(&self) -> std::result::Result<(), StoreError> {
        self.0.confirm_writable()
    }
    fn delegate_lanes(
        &self,
        deployment: decdn_incentive::Deployment,
        pool_id: PoolId,
        signer: Address,
    ) -> std::result::Result<Vec<(Address, BuyerLaneProgress)>, StoreError> {
        self.0.delegate_lanes(deployment, pool_id, signer)
    }
    fn advance_delegate_progress(
        &self,
        deployment: decdn_incentive::Deployment,
        lane: LaneKey,
        totals: BuyerLaneProgress,
    ) -> std::result::Result<decdn_incentive::AdvanceOutcome, StoreError> {
        self.0.advance_delegate_progress(deployment, lane, totals)
    }

    fn lane_salt(&self) -> std::result::Result<decdn_incentive::lane_signer::LaneSalt, StoreError> {
        self.0.lane_salt()
    }
}

/// A store that cannot persist the adopted row counts the fault, so an
/// operator sees the state in which the node is about to escrow a second
/// deposit rather than only a log line.
#[tokio::test]
async fn reconcile_counts_a_failed_persist() {
    use alloy::sol_types::SolValue;

    let owner = Address::repeat_byte(1);
    let store: Arc<dyn BuyerPoolStore> = Arc::new(WriteOnlyFault(
        MemoryBuyerPoolStore::new(),
        SeedAnswer::Fault,
        Arc::default(),
    ));
    let metrics = metrics();
    let contract = mocked_pool_contract(vec![
        vec![PoolId::from([0xAA; 32])].abi_encode().into(),
        onchain_pool(owner, PaymentPool::Status::Open, 10_000_000)
            .abi_encode()
            .into(),
    ]);

    assert!(matches!(
        bootstrap_reconcile(
            &contract,
            DEPLOYMENT,
            &store,
            owner,
            Address::repeat_byte(2),
            &metrics
        )
        .await,
        Reconciled::Unrecorded(_)
    ));
    assert_eq!(adoption_failures(&metrics), 1);
}

/// Read `decdn_buyer_pool_adoption_failures_total` off an encoded registry.
fn adoption_failures(metrics: &Arc<Metrics>) -> u64 {
    let text = metrics.encode().expect("encode metrics");
    text.lines()
        .find_map(|l| {
            l.strip_prefix("decdn_buyer_pool_adoption_failures_total")?
                .strip_prefix(' ')?
                .parse::<u64>()
                .ok()
        })
        .unwrap_or_default()
}

/// A pool that is only unreachable — an RPC blip on `getPools` — leaves the
/// store untouched and returns [`Reconciled::Unknown`], so the first miss
/// falls through to the ordinary lazy open instead of buying being disabled
/// for the process.
#[tokio::test]
async fn reconcile_leaves_the_store_untouched_when_the_chain_is_unreachable() {
    let owner = Address::repeat_byte(1);
    // No queued response: the mocked transport errors the `getPools` call.
    let contract = mocked_pool_contract(Vec::new());
    let store: Arc<dyn BuyerPoolStore> = Arc::new(MemoryBuyerPoolStore::new());

    assert_eq!(
        bootstrap_reconcile(
            &contract,
            DEPLOYMENT,
            &store,
            owner,
            Address::repeat_byte(2),
            &metrics()
        )
        .await,
        Reconciled::Unknown
    );
    assert!(store.get_by_owner(DEPLOYMENT, owner).unwrap().is_none());
}

fn pool_with_lane(
    signer_addr: Address,
    provider: Address,
    bytes: U256,
    amount: U256,
) -> BuyerPoolState {
    let pool_id = decdn_incentive::PoolId::from([7u8; 32]);
    let mut state = BuyerPoolState::new(
        pool_id,
        DEPLOYMENT,
        Address::repeat_byte(1),
        Address::repeat_byte(2),
        U256::from(10_000u64),
    );
    let lane = LaneKey {
        pool_id,
        signer: signer_addr,
        provider,
    };
    state.advance_lane(lane, bytes, amount).unwrap();
    state
}

/// One scripted step of a funding call: the claim the slot hands out, and the
/// outcome of the `topUp` behind it.
enum Step {
    /// The `topUp` lands with this `(new_deposit, credited)`.
    Lands(u64, u64),
    /// The task sends no `topUp`, and credits the row to this
    /// `(new_deposit, credited)`.
    Credits(u64, u64),
    /// The `topUp` fails with a plain error.
    Fails(&'static str),
    /// The pool takes no more funds.
    NotOpen,
    /// The `topUp` mined but its deposit is escrowed and untracked.
    Untracked,
    /// The `topUp` was broadcast and its outcome is unknown.
    Unconfirmed,
    /// The call itself fails: the top-up slot is held, so it neither joins
    /// nor spawns.
    Held,
}

/// A scripted `join_or_spawn` for [`recovery_top_up`]: each call pops the next
/// `(claim, step)` and is counted in `calls`.
fn scripted(
    script: Vec<(TopUpClaim, Step)>,
    calls: &std::cell::Cell<usize>,
) -> impl FnMut() -> Result<(futures_util::future::Ready<TopUpOutcome>, TopUpClaim)> + '_ {
    let mut script = script.into_iter();
    move || {
        calls.set(calls.get() + 1);
        let (claim, step) = script.next().expect("script ran out of calls");
        let outcome = match step {
            Step::Held => {
                return Err(anyhow::Error::new(TopUpHeld).context(LocalPullFault));
            }
            Step::Lands(new_deposit, credited) => Ok(landed(new_deposit, credited)),
            Step::Credits(new_deposit, credited) => Ok(credited_only(new_deposit, credited)),
            Step::NotOpen => Err(Arc::new(anyhow::anyhow!("closing").context(PoolNotOpen))),
            Step::Fails(msg) => Err(Arc::new(anyhow::anyhow!(msg))),
            Step::Untracked => Err(Arc::new(
                anyhow::anyhow!("row replaced").context(EscrowedUntracked),
            )),
            Step::Unconfirmed => Err(Arc::new(anyhow::anyhow!("receipt read failed").context(
                TopUpUnconfirmed {
                    tx: Some(TxHash::repeat_byte(0xAB)),
                    nonce: 5,
                },
            ))),
        };
        Ok((futures_util::future::ready(outcome), claim))
    }
}

fn u(v: u64) -> U256 {
    U256::from(v)
}

fn landed(new_deposit: u64, added: u64) -> TopUpLanded {
    TopUpLanded {
        new_deposit: u(new_deposit),
        added: u(added),
        sent: true,
    }
}

/// [`landed`] for a task that sent no `topUp`.
fn credited_only(new_deposit: u64, added: u64) -> TopUpLanded {
    TopUpLanded {
        sent: false,
        ..landed(new_deposit, added)
    }
}

const POOL: PoolId = PoolId::ZERO;

/// The claim of a recovery that joined a low-water refill.
const JOINED_REFILL: TopUpClaim = TopUpClaim::Joined(TopUpFunder::Refill);

/// The claim of a recovery that joined a sibling fill's recovery.
const JOINED_RECOVERY: TopUpClaim = TopUpClaim::Joined(TopUpFunder::Recovery);

/// Run [`recovery_top_up`] over `script` and assert that it made `calls` calls.
async fn run_script(script: Vec<(TopUpClaim, Step)>, calls: usize) -> Result<TopUpLanded> {
    let made = std::cell::Cell::new(0);
    let got = recovery_top_up(POOL, scripted(script, &made)).await;
    assert_eq!(made.get(), calls, "{got:?}");
    got
}

/// A spawned `topUp` is this caller's own, so its result is final: also when it
/// added nothing, because the pool then needs nothing.
#[tokio::test]
async fn recovery_top_up_spawned_call_is_final() {
    for added in [0, 100] {
        let script = vec![(TopUpClaim::Spawned, Step::Lands(1_100, added))];
        assert_eq!(run_script(script, 1).await.unwrap(), landed(1_100, added));
    }
}

/// A joined refill that sent a `topUp` restored the pool every fill shares, so
/// the caller sends none of its own.
#[tokio::test]
async fn recovery_top_up_shares_a_joined_refill_that_sent_a_top_up() {
    let script = vec![(JOINED_REFILL, Step::Lands(1_500, 500))];
    assert_eq!(run_script(script, 1).await.unwrap(), landed(1_500, 500));
}

/// A joined refill that sent no `topUp` decides nothing for the caller, which
/// runs its own: also when the refill credited a deposit the row had missed,
/// because the pool can still lack more than a recovery tolerates.
#[tokio::test]
async fn recovery_top_up_runs_its_own_after_a_refill_that_sent_nothing() {
    for credited in [0, 50] {
        let script = vec![
            (JOINED_REFILL, Step::Credits(1_000, credited)),
            (TopUpClaim::Spawned, Step::Lands(1_100, 100)),
        ];
        assert_eq!(run_script(script, 2).await.unwrap(), landed(1_100, 100));
    }
}

/// A joined recovery decided by the caller's own rule, so its result is final
/// for the caller too: what it sent, what it only credited, that the pool
/// needs nothing, and its failure.
#[tokio::test]
async fn recovery_top_up_takes_a_joined_recoverys_result() {
    let script = vec![(JOINED_RECOVERY, Step::Lands(1_100, 100))];
    assert_eq!(run_script(script, 1).await.unwrap(), landed(1_100, 100));
    for credited in [0, 50] {
        let script = vec![(JOINED_RECOVERY, Step::Credits(1_000, credited))];
        let got = run_script(script, 1).await.unwrap();
        assert_eq!(got, credited_only(1_000, credited));
    }

    let script = vec![(JOINED_RECOVERY, Step::Fails("rpc down"))];
    let err = run_script(script, 1).await.unwrap_err();
    assert!(format!("{err:#}").contains("rpc down"), "{err:#}");
    let script = vec![(JOINED_RECOVERY, Step::NotOpen)];
    let err = run_script(script, 1).await.unwrap_err();
    assert!(err.downcast_ref::<PoolNotOpen>().is_some(), "{err:#}");
}

/// Only the last call decides what a caller that ran out of calls reports. A
/// refill that found the pool open answers an earlier one that did not, so the
/// pool is not replaced.
#[tokio::test]
async fn recovery_top_up_forgets_a_failure_a_later_join_answers() {
    let calls = MAX_TOPUP_CALLS as usize;
    for (last, replaces) in [(Step::Credits(1_000, 0), false), (Step::NotOpen, true)] {
        let script = vec![
            (JOINED_REFILL, Step::NotOpen),
            (JOINED_REFILL, Step::Credits(1_000, 0)),
            (JOINED_REFILL, last),
        ];
        let err = run_script(script, calls).await.unwrap_err();
        assert_eq!(
            err.downcast_ref::<PoolNotOpen>().is_some(),
            replaces,
            "{err:#}"
        );
    }
}

/// A failed joined `topUp` is another funder's failure: this caller runs one
/// of its own.
#[tokio::test]
async fn recovery_top_up_runs_its_own_after_a_failed_join() {
    let script = vec![
        (JOINED_REFILL, Step::Fails("refill rpc error")),
        (TopUpClaim::Spawned, Step::Lands(1_100, 100)),
    ];
    assert_eq!(run_script(script, 2).await.unwrap(), landed(1_100, 100));
}

/// A joined `topUp` whose outcome is unknown stops the top-up: it may still
/// mine, and a second `topUp` beside it escrows twice (#2489).
#[tokio::test]
async fn recovery_top_up_unconfirmed_join_is_not_retried() {
    let script = vec![(JOINED_REFILL, Step::Unconfirmed)];
    let err = run_script(script, 1).await.unwrap_err();
    assert!(format!("{err:#}").contains("may have mined"), "{err:#}");
}

/// An escrowed-but-untracked joined `topUp` stops the top-up: the store that
/// refused its credit refuses the write before a second one too.
#[tokio::test]
async fn recovery_top_up_untracked_join_is_not_retried() {
    let script = vec![(JOINED_REFILL, Step::Untracked)];
    let err = run_script(script, 1).await.unwrap_err();
    assert!(format!("{err:#}").contains("escrowed"), "{err:#}");
}

#[tokio::test]
async fn recovery_top_up_spawned_error_propagates() {
    let script = vec![
        (JOINED_REFILL, Step::Credits(1_000, 0)),
        (TopUpClaim::Spawned, Step::Fails("chain rejected")),
    ];
    let err = run_script(script, 2).await.unwrap_err();
    assert!(format!("{err:#}").contains("chain rejected"), "{err:#}");
}

/// A caller that keeps losing the slot gives up after [`MAX_TOPUP_CALLS`]
/// calls, with the last joined failure if there was one. It never reports the
/// pool as funded on joins that added nothing.
#[tokio::test]
async fn recovery_top_up_gives_up_after_its_calls_run_out() {
    let calls = MAX_TOPUP_CALLS as usize;
    let failing =
        ["rpc down", "rpc down", "rpc still down"].map(|why| (JOINED_REFILL, Step::Fails(why)));
    let err = run_script(failing.into(), calls).await.unwrap_err();
    assert!(format!("{err:#}").contains("rpc still down"), "{err:#}");

    let idle = [1_000; 3].map(|deposit| (JOINED_REFILL, Step::Credits(deposit, 0)));
    let err = run_script(idle.into(), calls).await.unwrap_err();
    assert!(
        format!("{err:#}").contains("kept the top-up slot"),
        "{err:#}"
    );
}

/// A call refused because the top-up slot is held ends the loop with that
/// refusal, also after a joined `topUp` failed or added nothing.
#[tokio::test]
async fn recovery_top_up_held_call_ends_the_loop() {
    for script in [
        vec![(TopUpClaim::Spawned, Step::Held)],
        vec![
            (JOINED_REFILL, Step::Fails("rpc down")),
            (TopUpClaim::Spawned, Step::Held),
        ],
        vec![
            (JOINED_REFILL, Step::Credits(1_000, 0)),
            (TopUpClaim::Spawned, Step::Held),
        ],
    ] {
        let calls = script.len();
        let err = run_script(script, calls).await.unwrap_err();
        assert!(err.downcast_ref::<TopUpHeld>().is_some(), "{err:#}");
        assert!(err.downcast_ref::<LocalPullFault>().is_some(), "{err:#}");
    }
}

#[test]
fn refill_decision_no_topup_with_headroom() {
    // committed 100 of 10_000; working 10_000 → low-water 2_000; remaining huge.
    assert_eq!(
        refill_decision(
            U256::from(10_000u64),
            U256::from(100u64),
            U256::from(10_000u64)
        ),
        U256::ZERO
    );
}

#[test]
fn refill_decision_tops_up_to_target_when_below_low_water() {
    // deposit 1_000, committed 900 → remaining 100 < low-water 2_000; refill to
    // target 10_000 restores remaining to 10_000 (adds 9_900).
    assert_eq!(
        refill_decision(
            U256::from(1_000u64),
            U256::from(900u64),
            U256::from(10_000u64)
        ),
        U256::from(9_900u64)
    );
}

#[test]
fn pin_ctx_pins_provider_and_lane_priors_and_capability() {
    let s = signer();
    let provider = Address::repeat_byte(3);
    let state = pool_with_lane(s.address(), provider, U256::from(10u64), U256::from(40u64));
    let domain = Eip712Domain::default();

    let ctx = pin_ctx(&state, &s, &domain, provider).expect("pin");

    assert_eq!(
        ctx.provider, provider,
        "the delivering provider must be pinned (never ZERO)"
    );
    assert_eq!(ctx.pool_id, state.pool_id);
    assert_eq!(
        ctx.prior_bytes_delivered,
        U256::from(10u64),
        "lane priors seed the resume"
    );
    assert_eq!(ctx.prior_amount, U256::from(40u64));
    assert!(
        ctx.capability.is_some(),
        "the self-issued capability rides the request"
    );
}

#[test]
fn pin_ctx_untouched_lane_starts_at_zero_priors() {
    let s = signer();
    let provider = Address::repeat_byte(9);
    let state = BuyerPoolState::new(
        decdn_incentive::PoolId::from([7u8; 32]),
        DEPLOYMENT,
        Address::repeat_byte(1),
        Address::repeat_byte(2),
        U256::from(10_000u64),
    );
    let domain = Eip712Domain::default();

    let ctx = pin_ctx(&state, &s, &domain, provider).expect("pin");

    assert_eq!(ctx.provider, provider);
    assert_eq!(ctx.prior_bytes_delivered, U256::ZERO);
    assert_eq!(ctx.prior_amount, U256::ZERO);
}

/// A service whose chain calls answer from `asserter`, over a pool row of
/// `deposit` with no spend, at a working deposit of 10 USDC.
fn recovery_service(
    asserter: &alloy::providers::mock::Asserter,
    deposit: u64,
) -> BuyerPoolService<impl Provider + Clone + 'static> {
    use alloy::providers::ProviderBuilder;

    let owner = Address::repeat_byte(1);
    let store: Arc<dyn BuyerPoolStore> = Arc::new(MemoryBuyerPoolStore::new());
    store
        .record(&BuyerPoolState::new(
            PoolId::from([0x5A; 32]),
            DEPLOYMENT,
            owner,
            Address::repeat_byte(2),
            U256::from(deposit),
        ))
        .expect("seed the row");
    BuyerPoolService {
        contract: PaymentPool::new(
            Address::ZERO,
            ProviderBuilder::new().connect_mocked_client(asserter.clone()),
        ),
        store,
        signer: signer(),
        deployment: DEPLOYMENT,
        voucher_domain: Eip712Domain::default(),
        token: Address::repeat_byte(2),
        owner,
        working_deposit: U256::from(10_000_000u64),
        open_in_flight: Arc::new(Mutex::new(None)),
        open_hold: SlotHold::open(),
        topup_in_flight: Arc::new(Mutex::new(None)),
        topup_hold: SlotHold::top_up(),
        seed_slots: Mutex::new(HashMap::new()),
        live_pools: LivePools::default(),
        metrics: Arc::new(Metrics::new()),
        _reclaimer: AbortOnDropHandle::new(tokio::spawn(std::future::pending())),
    }
}

/// A row above the deposit the fill saw is a sibling fill's step that landed:
/// the step shares it and makes no chain call.
#[tokio::test]
async fn a_recovery_step_shares_a_siblings_landed_top_up() {
    let asserter = alloy::providers::mock::Asserter::new();
    let svc = recovery_service(&asserter, 10_000_000);
    let stepped = svc
        .recover_pool(U256::from(4_000_000u64))
        .await
        .expect("no chain call");
    assert_eq!(stepped, Recovery::ToppedUp(U256::from(10_000_000u64)));
}

/// Concurrent fills that reach the step while one recovery top-up is in
/// flight all wait for it: the pool escrows once, and every fill proceeds at
/// the deposit it landed.
#[tokio::test]
async fn concurrent_steps_share_one_recovery_top_up() {
    let asserter = alloy::providers::mock::Asserter::new();
    let svc = recovery_service(&asserter, 4_000_000);
    let landed: BoxFuture<'static, TopUpOutcome> = Box::pin(async {
        tokio::time::sleep(Duration::from_millis(20)).await;
        Ok(TopUpLanded {
            new_deposit: U256::from(10_000_000u64),
            added: U256::from(6_000_000u64),
            sent: true,
        })
    });
    *svc.topup_in_flight.lock().unwrap() = Some(InFlightTopUp {
        fut: landed.shared(),
        pool_id: PoolId::from([0x5A; 32]),
        funder: TopUpFunder::Recovery,
    });
    let steps =
        futures_util::future::join_all((0..4).map(|_| svc.recover_pool(U256::from(4_000_000u64))))
            .await;
    for stepped in steps {
        assert_eq!(
            stepped.expect("no chain call"),
            Recovery::ToppedUp(U256::from(10_000_000u64))
        );
    }
}

/// Concurrent fills that wait on a recovery top-up that reverts `PoolNotOpen`
/// join the replacement open: every fill reports the new pool, none a local
/// fault.
#[tokio::test]
async fn fills_waiting_on_a_top_up_into_a_closing_pool_join_its_replacement() {
    let asserter = alloy::providers::mock::Asserter::new();
    let svc = recovery_service(&asserter, 4_000_000);
    let closed = PoolId::from([0x5A; 32]);
    let opened = PoolId::from([0x6B; 32]);
    let reverted: BoxFuture<'static, TopUpOutcome> = Box::pin(async {
        tokio::time::sleep(Duration::from_millis(20)).await;
        Err(Arc::new(
            anyhow::anyhow!("topUp reverted").context(PoolNotOpen),
        ))
    });
    *svc.topup_in_flight.lock().unwrap() = Some(InFlightTopUp {
        fut: reverted.shared(),
        pool_id: PoolId::from([0x5A; 32]),
        funder: TopUpFunder::Recovery,
    });
    // The replacement open in flight records the new pool as the current one.
    let store = Arc::clone(&svc.store);
    let replacement: BoxFuture<'static, OpenOutcome> = Box::pin(async move {
        tokio::time::sleep(Duration::from_millis(40)).await;
        store
            .record(&BuyerPoolState::new(
                opened,
                DEPLOYMENT,
                Address::repeat_byte(1),
                Address::repeat_byte(2),
                U256::from(10_000_000u64),
            ))
            .map_err(|err| Arc::new(anyhow::Error::new(err)))
    });
    *svc.open_in_flight.lock().unwrap() = Some(replacement.shared());
    let steps =
        futures_util::future::join_all((0..3).map(|_| svc.recover_pool(U256::from(4_000_000u64))))
            .await;
    for stepped in steps {
        assert_eq!(
            stepped.expect("every fill joins the replacement"),
            Recovery::Replaced(PoolReplaced { closed, opened })
        );
    }
}

/// A pool the store replaced while its `topUp` was in flight: the row tracks
/// the new pool, and the slot holds a `topUp` for the old one.
const REPLACED: PoolId = PoolId::repeat_byte(0x4A);

/// A `topUp` that never resolves, so a caller that joins or waits on it hangs.
fn never_landing() -> SharedTopUp {
    let fut: BoxFuture<'static, TopUpOutcome> = Box::pin(std::future::pending());
    fut.shared()
}

/// A recovery top-up for the tracked pool does not join a refill `topUp` for
/// the pool the store replaced: that `topUp` escrows into the old pool. The
/// call fails at once as a local fault (#2496).
#[tokio::test]
async fn a_recovery_does_not_join_a_top_up_for_another_pool() {
    let asserter = alloy::providers::mock::Asserter::new();
    let svc = recovery_service(&asserter, 4_000_000);
    *svc.topup_in_flight.lock().unwrap() = Some(InFlightTopUp {
        fut: never_landing(),
        pool_id: REPLACED,
        funder: TopUpFunder::Refill,
    });

    // `now_or_never`: the call fails on its first poll, with no time passing.
    let err = svc
        .top_up_pool()
        .now_or_never()
        .expect("the call fails at once")
        .expect_err("the slot holds a topUp for another pool");
    let other = err
        .downcast_ref::<TopUpForOtherPool>()
        .expect("the refusal names both pools");
    assert_eq!(other.in_flight, REPLACED);
    assert_eq!(other.pool_id, PoolId::from([0x5A; 32]));
    assert!(err.downcast_ref::<LocalPullFault>().is_some(), "{err:#}");

    let slot = svc.topup_in_flight.lock().unwrap();
    let in_flight = slot.as_ref().expect("the old pool's topUp holds the slot");
    assert_eq!(in_flight.pool_id, REPLACED, "no topUp was spawned");
}

/// A fill on the tracked pool does not wait on a sibling's recovery top-up for
/// the pool the store replaced, so it never takes that pool's deposit as its
/// own. It sizes its own top-up, which fails at once (#2496).
#[tokio::test]
async fn a_fill_does_not_wait_on_a_siblings_recovery_for_another_pool() {
    let asserter = alloy::providers::mock::Asserter::new();
    let svc = recovery_service(&asserter, 4_000_000);
    *svc.topup_in_flight.lock().unwrap() = Some(InFlightTopUp {
        fut: never_landing(),
        pool_id: REPLACED,
        funder: TopUpFunder::Recovery,
    });

    let err = svc
        .recover_pool(U256::from(4_000_000u64))
        .now_or_never()
        .expect("the step does not wait on the old pool's topUp")
        .expect_err("the slot holds a topUp for another pool");
    assert!(err.downcast_ref::<TopUpForOtherPool>().is_some(), "{err:#}");
    assert!(err.downcast_ref::<LocalPullFault>().is_some(), "{err:#}");
    assert!(
        svc.open_in_flight.lock().unwrap().is_none(),
        "no replacement open"
    );
}

/// The reclaim sweep drops the row of a pool another caller already
/// reclaimed: nothing is left to reclaim, and a surviving row would send every
/// later fill to a pool that nodes answer `NotFound`. An open pool keeps its
/// row.
#[tokio::test]
async fn the_reclaim_sweep_drops_a_pool_someone_else_reclaimed() {
    use alloy::sol_types::SolValue;

    for (status, deadline, kept) in [
        (PaymentPool::Status::Closed, 1_000, false),
        (PaymentPool::Status::Open, 0, true),
    ] {
        let asserter = alloy::providers::mock::Asserter::new();
        asserter.push_success(
            &PaymentPool::Pool {
                owner: Address::repeat_byte(1),
                status,
                disputeDeadline: deadline,
                deposit: 10_000_000,
                totalRedeemed: 0,
            }
            .abi_encode(),
        );
        let svc = recovery_service(&asserter, 10_000_000);
        svc.sweep_reclaimable_once().await;
        assert_eq!(
            svc.store
                .get_by_owner(svc.deployment, svc.owner)
                .unwrap()
                .is_some(),
            kept,
            "a pool read {}",
            if kept { "open" } else { "closed" }
        );
        assert!(asserter.read_q().is_empty(), "the sweep read the pool");
    }
}

/// A pool that already holds its working deposit and still accepts funds
/// settles: the upstreams have not seen the deposit yet, so the step returns
/// it and the fill's settle window asks them again. Only a pool read runs.
#[tokio::test]
async fn a_full_open_pool_settles_without_a_top_up() {
    let asserter = alloy::providers::mock::Asserter::new();
    push(
        &asserter,
        vec![pool_reply(
            Address::repeat_byte(1),
            PaymentPool::Status::Open,
        )],
    );
    let svc = recovery_service(&asserter, 10_000_000);
    let stepped = svc
        .recover_pool(U256::from(10_000_000u64))
        .await
        .expect("the read answers");
    assert_eq!(stepped, Recovery::ToppedUp(U256::from(10_000_000u64)));
    assert!(asserter.read_q().is_empty(), "the read ran");
}

/// A pool that already holds its working deposit but is closing or closed
/// still needs a replacement: the step reads its status, and goes on to open a
/// new pool.
#[tokio::test]
async fn a_full_closing_pool_is_replaced() {
    let asserter = script(vec![pool_reply(
        Address::repeat_byte(1),
        PaymentPool::Status::Closing,
    )]);
    let svc = recovery_service(&asserter, 10_000_000);
    // The replacement open the step joins records the new pool as current.
    let opened = PoolId::from([0x6B; 32]);
    let store = Arc::clone(&svc.store);
    let replacement: BoxFuture<'static, OpenOutcome> = Box::pin(async move {
        store
            .record(&BuyerPoolState::new(
                opened,
                DEPLOYMENT,
                Address::repeat_byte(1),
                Address::repeat_byte(2),
                U256::from(10_000_000u64),
            ))
            .map_err(|err| Arc::new(anyhow::Error::new(err)))
    });
    *svc.open_in_flight.lock().unwrap() = Some(replacement.shared());
    let stepped = svc
        .recover_pool(U256::from(10_000_000u64))
        .await
        .expect("the step joins the replacement open");
    assert_eq!(
        stepped,
        Recovery::Replaced(PoolReplaced {
            closed: PoolId::from([0x5A; 32]),
            opened,
        })
    );
    assert!(asserter.read_q().is_empty(), "the read ran");
}

/// A sweep `reclaim` whose receipt read errors may still mine, so the
/// warning names its tx hash and the failure is metered (#2413). The receipt
/// read that never answers is covered by
/// [`a_sweep_reclaim_that_never_mines_lapses_and_keeps_the_row`].
#[tokio::test]
async fn an_unreadable_sweep_reclaim_receipt_logs_the_tx() -> anyhow::Result<()> {
    use alloy::providers::ProviderBuilder;
    use alloy::providers::mock::Asserter;
    use alloy::sol_types::SolValue;

    let owner = Address::repeat_byte(1);
    let pool_id = PoolId::from([0xAA; 32]);
    let hash = alloy::primitives::B256::repeat_byte(0xab);
    let store: Arc<dyn BuyerPoolStore> = Arc::new(MemoryBuyerPoolStore::new());
    store.record(&BuyerPoolState::new(
        pool_id,
        DEPLOYMENT,
        owner,
        Address::repeat_byte(2),
        U256::from(10_000_000u64),
    ))?;

    // Filler-free, so `send()` is the one `eth_sendTransaction`: `getPool`
    // reads a `Closing` pool whose dispute deadline has passed, the chain-head
    // read faults (the sweep attempts the reclaim anyway), the send returns
    // `hash`, and the empty queue then faults the receipt read.
    let mut closing = onchain_pool(owner, PaymentPool::Status::Closing, 10_000_000);
    closing.disputeDeadline = 1;
    let asserter = Asserter::new();
    asserter.push_success(&alloy::primitives::Bytes::from(closing.abi_encode()));
    asserter.push_failure_msg("transient rpc fault");
    asserter.push_success(&hash);
    let contract = PaymentPool::new(
        Address::ZERO,
        ProviderBuilder::default()
            .layer(decdn_incentive::tx::SendLegLayer)
            .connect_mocked_client(asserter),
    );

    let metrics = metrics();
    let log = CapturedLog::default();
    let sink = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .with_ansi(false)
        .with_writer(move || sink.clone())
        .finish();
    {
        let _guard = tracing::subscriber::set_default(subscriber);
        reclaim_once(
            &contract,
            &store,
            DEPLOYMENT,
            owner,
            &LivePools::default(),
            &metrics,
        )
        .await;
    }

    let text = String::from_utf8(
        log.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone(),
    )?;
    assert!(text.contains("reclaim receipt not read"), "{text}");
    assert!(text.contains(&format!("{hash:#x}")), "{text}");
    let exported = metrics.encode()?;
    assert!(
        exported
            .lines()
            .any(|l| l == "decdn_buyer_reclaim_failures_total 1"),
        "{exported}"
    );
    // The reclaim may still mine, so the row stays for the next sweep.
    assert!(
        store.get_by_owner(DEPLOYMENT, owner)?.is_some(),
        "the row survives"
    );
    Ok(())
}

/// How the `reclaim` send in [`sweep_with_a_failed_reclaim_send`] fails.
enum ReclaimSendFailure {
    /// The send request fails in transport with no answer.
    NoAnswer,
    /// The RPC answers the send with this error message.
    Answer(&'static str),
    /// One of the gas filler's reads before the send (the gas or the fee
    /// estimate) fails, so the send never goes out.
    GasFill,
}

/// Run one reclaim sweep over a `Closing` pool past its dispute deadline whose
/// `reclaim` send fails as `failure` says, and return the WARN log and the
/// metrics text. The provider carries the send-leg marker, as the node's buyer
/// wallet does. `getPool` answers and the chain-head read faults (the sweep
/// attempts the reclaim anyway). The row must survive every failure.
async fn sweep_with_a_failed_reclaim_send(
    failure: ReclaimSendFailure,
) -> anyhow::Result<(String, String)> {
    use alloy::providers::ProviderBuilder;
    use alloy::providers::mock::Asserter;
    use alloy::sol_types::SolValue;

    let owner = Address::repeat_byte(1);
    let pool_id = PoolId::from([0xAA; 32]);
    let store: Arc<dyn BuyerPoolStore> = Arc::new(MemoryBuyerPoolStore::new());
    store.record(&BuyerPoolState::new(
        pool_id,
        DEPLOYMENT,
        owner,
        Address::repeat_byte(2),
        U256::from(10_000_000u64),
    ))?;

    let mut closing = onchain_pool(owner, PaymentPool::Status::Closing, 10_000_000);
    closing.disputeDeadline = 1;
    let asserter = Asserter::new();
    asserter.push_success(&alloy::primitives::Bytes::from(closing.abi_encode()));
    asserter.push_failure_msg("transient rpc fault");
    if let ReclaimSendFailure::Answer(answer) = failure {
        asserter.push_failure_msg(answer);
    }
    // Filler-free, the next request after the head read is the send itself;
    // an empty queue fails it in transport.
    let marked = ProviderBuilder::default().layer(decdn_incentive::tx::SendLegLayer);
    let provider = match failure {
        ReclaimSendFailure::GasFill => marked
            .with_gas_estimation()
            .connect_mocked_client(asserter)
            .erased(),
        ReclaimSendFailure::NoAnswer | ReclaimSendFailure::Answer(_) => {
            marked.connect_mocked_client(asserter).erased()
        }
    };
    let contract = PaymentPool::new(Address::ZERO, provider);

    let metrics = metrics();
    let log = CapturedLog::default();
    let sink = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .with_ansi(false)
        .with_writer(move || sink.clone())
        .finish();
    {
        let _guard = tracing::subscriber::set_default(subscriber);
        reclaim_once(
            &contract,
            &store,
            DEPLOYMENT,
            owner,
            &LivePools::default(),
            &metrics,
        )
        .await;
    }

    let text = String::from_utf8(
        log.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone(),
    )?;
    assert!(
        store.get_by_owner(DEPLOYMENT, owner)?.is_some(),
        "the row survives"
    );
    Ok((text, metrics.encode()?))
}

/// #2568: a sweep `reclaim` send that gets no answer may be in a mempool, so
/// the warning says so rather than calling it refused. The sweep meters it
/// and keeps the row; if it mined, the next sweep finds the pool `Closed`.
#[tokio::test]
async fn a_sweep_reclaim_send_with_no_answer_may_be_in_a_mempool() -> anyhow::Result<()> {
    let (text, exported) = sweep_with_a_failed_reclaim_send(ReclaimSendFailure::NoAnswer).await?;
    assert!(text.contains("may be in a mempool"), "{text}");
    let signer = format!("signer={}", Address::repeat_byte(1));
    assert!(
        text.lines()
            .any(|line| line.contains("may be in a mempool") && line.contains(&signer)),
        "the warning names the sending account: {text}"
    );
    assert!(!text.contains("reclaim submit failed"), "{text}");
    assert!(
        exported
            .lines()
            .any(|l| l == "decdn_buyer_reclaim_failures_total 1"),
        "{exported}"
    );
    Ok(())
}

/// #2568: a sweep `reclaim` the RPC answers `nonce too low` may be an earlier
/// copy that was sequenced first, so it warns as possibly broadcast too.
#[tokio::test]
async fn a_sweep_reclaim_answered_nonce_too_low_may_be_in_a_mempool() -> anyhow::Result<()> {
    let (text, exported) =
        sweep_with_a_failed_reclaim_send(ReclaimSendFailure::Answer("nonce too low")).await?;
    assert!(text.contains("may be in a mempool"), "{text}");
    assert!(!text.contains("reclaim submit failed"), "{text}");
    assert!(
        exported
            .lines()
            .any(|l| l == "decdn_buyer_reclaim_failures_total 1"),
        "{exported}"
    );
    Ok(())
}

/// #2568: a sweep `reclaim` the RPC refuses with any other answer keeps the
/// refused wording.
#[tokio::test]
async fn a_sweep_reclaim_answered_insufficient_funds_is_refused() -> anyhow::Result<()> {
    let (text, _) = sweep_with_a_failed_reclaim_send(ReclaimSendFailure::Answer(
        "insufficient funds for gas * price + value",
    ))
    .await?;
    assert!(text.contains("reclaim submit failed"), "{text}");
    assert!(!text.contains("may be in a mempool"), "{text}");
    let signer = format!("signer={}", Address::repeat_byte(1));
    assert!(
        text.lines()
            .any(|line| line.contains("reclaim submit failed") && line.contains(&signer)),
        "the warning names the sending account: {text}"
    );
    Ok(())
}

/// #2568: a sweep `reclaim` whose gas fill fails never reached the send, so
/// it keeps the refused wording.
#[tokio::test]
async fn a_sweep_reclaim_whose_gas_fill_fails_is_refused() -> anyhow::Result<()> {
    let (text, exported) = sweep_with_a_failed_reclaim_send(ReclaimSendFailure::GasFill).await?;
    assert!(text.contains("reclaim submit failed"), "{text}");
    assert!(!text.contains("may be in a mempool"), "{text}");
    assert!(
        exported
            .lines()
            .any(|l| l == "decdn_buyer_reclaim_failures_total 1"),
        "{exported}"
    );
    Ok(())
}

/// A sweep `reclaim` whose receipt never arrives lapses at [`RECEIPT_TIMEOUT`]:
/// the sweep returns, warns with the tx hash, meters the failure, and keeps the
/// row for the next sweep. Without the bound one dropped `reclaim` stalls the
/// hourly sweep (#2495).
#[tokio::test(start_paused = true)]
async fn a_sweep_reclaim_that_never_mines_lapses_and_keeps_the_row() -> anyhow::Result<()> {
    use alloy::sol_types::SolValue;
    use decdn_incentive::test_rpc::{SCRIPTED_TX, ScriptedRpc};

    let owner = Address::repeat_byte(1);
    let pool_id = PoolId::from([0xAA; 32]);
    let store = store_tracking(owner, pool_id);

    // `getPool` reads a `Closing` pool whose dispute deadline (1) is behind the
    // scripted chain head (2), so the sweep sends the `reclaim`; its receipt
    // read then never answers.
    let mut closing = onchain_pool(owner, PaymentPool::Status::Closing, 10_000_000);
    closing.disputeDeadline = 1;
    let rpc = ScriptedRpc::parked_receipt()
        .answering_calls([closing.abi_encode().into()])
        .at_head(2);
    let svc = mocked_service_on(
        PaymentPool::new(DEPLOYMENT.payment_pool, rpc.provider()),
        Arc::clone(&store),
        signer(),
        owner,
    );

    let log = CapturedLog::default();
    let sink = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .with_ansi(false)
        .with_writer(move || sink.clone())
        .finish();
    let started = tokio::time::Instant::now();
    {
        let _guard = tracing::subscriber::set_default(subscriber);
        tokio::time::timeout(RECEIPT_TIMEOUT * 2, svc.sweep_reclaimable_once())
            .await
            .expect("the sweep must return when the receipt wait lapses");
    }
    let waited = started.elapsed();
    assert!(
        waited >= RECEIPT_TIMEOUT,
        "the sweep waits out the receipt bound, returned after {waited:?}"
    );

    let text = String::from_utf8(
        log.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone(),
    )?;
    assert!(text.contains("reclaim receipt not read"), "{text}");
    assert!(text.contains(&format!("{SCRIPTED_TX:#x}")), "{text}");
    // The bound lapsed; the read did not error.
    assert!(text.contains("no receipt within"), "{text}");
    assert_eq!(
        counter(&svc.metrics, "decdn_buyer_reclaim_failures_total"),
        1
    );
    // The reclaim may still mine, so the row stays for the next sweep.
    assert!(
        store.get_by_owner(DEPLOYMENT, owner)?.is_some(),
        "the row survives"
    );
    Ok(())
}

// ---- unconfirmed `openPool` (#2415) ------------------------------------

/// A filler-free `PaymentPool` at [`DEPLOYMENT`]'s address whose RPC calls
/// `asserter` answers in order, so an `openPool` send is one
/// `eth_sendTransaction`, marked as the send as the runtime's wallet
/// providers mark it.
fn bare_pool_contract(
    asserter: alloy::providers::mock::Asserter,
) -> PaymentPool::PaymentPoolInstance<impl Provider + Clone + 'static> {
    PaymentPool::new(
        Address::ZERO,
        alloy::providers::ProviderBuilder::default()
            .layer(decdn_incentive::tx::SendLegLayer)
            .connect_mocked_client(asserter),
    )
}

/// [`bare_pool_contract`] with a gas filler, so an `openPool` send reads the
/// gas estimate first: an empty queue then fails that read, before anything
/// is sent.
fn filled_pool_contract(
    asserter: alloy::providers::mock::Asserter,
) -> PaymentPool::PaymentPoolInstance<impl Provider + Clone + 'static> {
    PaymentPool::new(
        Address::ZERO,
        alloy::providers::ProviderBuilder::default()
            .layer(decdn_incentive::tx::SendLegLayer)
            .with_gas_estimation()
            .connect_mocked_client(asserter),
    )
}

/// One scripted RPC answer.
enum Reply {
    /// `eth_getTransactionReceipt` finds nothing.
    NoReceipt,
    /// `eth_getTransactionReceipt` finds this receipt.
    Receipt(Box<alloy::rpc::types::TransactionReceipt>),
    /// `eth_blockNumber` answers this block.
    Block(u64),
    /// `eth_getTransactionCount` answers this nonce.
    Nonce(u64),
    /// `eth_sendTransaction` answers this hash.
    Sent(TxHash),
    /// An `eth_call` answers this payload.
    Call(alloy::primitives::Bytes),
    /// The call faults, as a transient RPC error does.
    Fault,
    /// The call reverts at gas estimation with this custom error, named by its
    /// signature.
    Reverts(&'static str),
    /// `eth_sendTransaction` is rejected `nonce too low`: another transaction
    /// of the key took the nonce first.
    NonceTooLow,
}

/// The JSON-RPC error of a call that reverts with the custom error named by
/// `signature`.
fn revert_payload(signature: &str) -> alloy_json_rpc::ErrorPayload {
    let selector = alloy::primitives::keccak256(signature);
    serde_json::from_value(serde_json::json!({
        "code": 3,
        "message": "execution reverted",
        "data": format!("0x{}", alloy::primitives::hex::encode(&selector[..4])),
    }))
    .unwrap()
}

/// Push `replies` onto `asserter`, in order.
fn push(asserter: &alloy::providers::mock::Asserter, replies: Vec<Reply>) {
    for reply in replies {
        match reply {
            Reply::NoReceipt => asserter.push_success(&serde_json::Value::Null),
            Reply::Receipt(receipt) => asserter.push_success(&receipt),
            Reply::Block(number) | Reply::Nonce(number) => {
                asserter.push_success(&U256::from(number));
            }
            Reply::Sent(tx) => asserter.push_success(&tx),
            Reply::Call(bytes) => asserter.push_success(&bytes),
            Reply::Fault => asserter.push_failure_msg("transient rpc fault"),
            Reply::Reverts(signature) => asserter.push_failure(revert_payload(signature)),
            Reply::NonceTooLow => asserter.push_failure(
                serde_json::from_value::<alloy_json_rpc::ErrorPayload>(serde_json::json!({
                    "code": -32003,
                    "message": "nonce too low",
                }))
                .unwrap(),
            ),
        }
    }
}

/// An [`Asserter`](alloy::providers::mock::Asserter) that answers `replies` in
/// order.
fn script(replies: Vec<Reply>) -> alloy::providers::mock::Asserter {
    let asserter = alloy::providers::mock::Asserter::new();
    push(&asserter, replies);
    asserter
}

/// A `getPools` answer listing `ids`.
fn ids_reply(ids: &[PoolId]) -> Reply {
    use alloy::sol_types::SolValue;

    Reply::Call(ids.to_vec().abi_encode().into())
}

/// A `getPool` answer: `owner`'s pool in `status` holding 10 USDC.
fn pool_reply(owner: Address, status: PaymentPool::Status) -> Reply {
    use alloy::sol_types::SolValue;

    Reply::Call(onchain_pool(owner, status, 10_000_000).abi_encode().into())
}

/// The hash of the `openPool` whose outcome the open task did not see.
fn open_tx() -> TxHash {
    TxHash::repeat_byte(0xAB)
}

/// The hash of the `openPool` the open task re-sends at the same nonce.
fn resent_tx() -> TxHash {
    TxHash::repeat_byte(0xCD)
}

/// A mined `openPool` receipt for `tx` whose `PoolOpened` log credits
/// `deposit` to `pool_id`, with the given execution `status`.
fn opened_receipt(
    tx: TxHash,
    pool_id: PoolId,
    owner: Address,
    deposit: u64,
    status: bool,
) -> Box<alloy::rpc::types::TransactionReceipt> {
    use alloy::sol_types::SolEvent;

    let event = PaymentPool::PoolOpened {
        poolId: pool_id,
        owner,
        deposit: U256::from(deposit),
    };
    mined_receipt(tx, owner, Address::ZERO, event.encode_log_data(), status)
}

/// A mined receipt for `tx` from `owner` whose one log, emitted by `emitter`,
/// is `data`, with the given execution `status`. A reverted receipt holds no
/// logs.
fn mined_receipt(
    tx: TxHash,
    owner: Address,
    emitter: Address,
    data: alloy::primitives::LogData,
    status: bool,
) -> Box<alloy::rpc::types::TransactionReceipt> {
    let log = alloy::rpc::types::Log {
        inner: alloy::primitives::Log {
            address: emitter,
            data,
        },
        block_hash: None,
        block_number: None,
        block_timestamp: None,
        transaction_hash: None,
        transaction_index: None,
        log_index: None,
        removed: false,
    };
    Box::new(alloy::rpc::types::TransactionReceipt {
        inner: alloy::consensus::ReceiptEnvelope::Eip1559(alloy::consensus::ReceiptWithBloom {
            receipt: alloy::consensus::Receipt {
                status: alloy::consensus::Eip658Value::Eip658(status),
                cumulative_gas_used: 0,
                logs: if status { vec![log] } else { Vec::new() },
            },
            logs_bloom: alloy::primitives::Bloom::ZERO,
        }),
        transaction_hash: tx,
        transaction_index: Some(0),
        block_hash: None,
        block_number: None,
        gas_used: 0,
        effective_gas_price: 0,
        blob_gas_used: None,
        blob_gas_price: None,
        from: owner,
        to: None,
        contract_address: None,
    })
}

/// The open a test's open task sends.
fn open_request(owner: Address) -> OpenRequest {
    OpenRequest {
        deployment: DEPLOYMENT,
        token: Address::repeat_byte(2),
        owner,
        deposit: U256::from(10_000_000u64),
    }
}

/// The error `open_pool` returns for `unconfirmed`.
fn unconfirmed_error(unconfirmed: OpenUnconfirmed) -> anyhow::Error {
    anyhow::anyhow!("await openPool receipt")
        .context(unconfirmed)
        .context(PoolOpenFailureReason::RpcError)
}

/// The open whose receipt read failed, sent with nonce 5.
fn hashed() -> OpenUnconfirmed {
    OpenUnconfirmed {
        tx: Some(open_tx()),
        nonce: 5,
    }
}

/// The pool an open task records, or `None` when reconciliation adopted one.
fn opened_pool(landed: Landed) -> Option<Box<OpenedPool>> {
    match landed {
        Landed::Opened(opened) => Some(opened),
        Landed::Adopted(_) => None,
    }
}

/// The current value of the gauge `name`.
fn gauge(metrics: &Arc<Metrics>, name: &str) -> u64 {
    let text = metrics.encode().expect("encode metrics");
    text.lines()
        .find_map(|l| l.strip_prefix(name)?.strip_prefix(' ')?.parse::<u64>().ok())
        .expect("the gauge is exported")
}

/// The current value of `decdn_buyer_pool_open_unresolved`.
fn open_unresolved(metrics: &Arc<Metrics>) -> u64 {
    gauge(metrics, "decdn_buyer_pool_open_unresolved")
}

/// The current value of `decdn_buyer_topup_unresolved`.
fn topup_unresolved(metrics: &Arc<Metrics>) -> u64 {
    gauge(metrics, "decdn_buyer_topup_unresolved")
}

/// The paused-time bound on one [`settle`]: far past any scripted sequence,
/// which settles within minutes of virtual time.
const SETTLE_TEST_BOUND: Duration = Duration::from_hours(1);

/// Settle `unconfirmed` against `replies`, asserting every reply was read and
/// the hold is released.
async fn settle(
    replies: Vec<Reply>,
    unconfirmed: OpenUnconfirmed,
    store: &Arc<dyn BuyerPoolStore>,
    owner: Address,
    metrics: &Arc<Metrics>,
) -> Result<Landed> {
    let asserter = script(replies);
    let contract = bare_pool_contract(asserter.clone());
    let hold = SlotHold::open();
    // The tests run on paused time, so a loop that never settles spins through
    // virtual time; this bound fails it in seconds of real time.
    let settled = tokio::time::timeout(
        SETTLE_TEST_BOUND,
        settle_unconfirmed_open(
            &contract,
            store,
            &open_request(owner),
            unconfirmed,
            unconfirmed_error(unconfirmed),
            &hold,
            metrics,
        ),
    )
    .await
    .expect("the open settles within the scripted replies");
    assert!(asserter.read_q().is_empty(), "every scripted read was made");
    assert!(!*hold.held.borrow(), "the hold is released");
    assert_eq!(open_unresolved(metrics), 0, "the gauge is cleared");
    settled
}

/// One chain read classifies an unconfirmed open by its receipts, then the
/// account's nonce at one block, then its pending nonce.
#[tokio::test]
async fn an_unconfirmed_open_resolves_by_receipt_then_nonce() {
    let owner = Address::repeat_byte(1);
    let id = PoolId::from([0xBB; 32]);
    let receipt = |tx| Reply::Receipt(opened_receipt(tx, id, owner, 1, true));
    let one = vec![open_tx()];
    let two = vec![open_tx(), resent_tx()];
    let none = Vec::new();
    let cases = vec![
        ("mined", &one, vec![receipt(open_tx())], "mined"),
        (
            "the re-send mined",
            &two,
            vec![Reply::NoReceipt, receipt(resent_tx())],
            "mined",
        ),
        (
            "pending",
            &one,
            vec![
                Reply::NoReceipt,
                Reply::Block(100),
                Reply::Nonce(5),
                Reply::Nonce(6),
            ],
            "pending",
        ),
        (
            "nonce spent",
            &one,
            vec![
                Reply::NoReceipt,
                Reply::Block(100),
                Reply::Nonce(6),
                Reply::NoReceipt,
            ],
            "spent at 100",
        ),
        (
            "mined between the reads",
            &one,
            vec![
                Reply::NoReceipt,
                Reply::Block(100),
                Reply::Nonce(6),
                receipt(open_tx()),
            ],
            "mined",
        ),
        (
            "vacant",
            &one,
            vec![
                Reply::NoReceipt,
                Reply::Block(100),
                Reply::Nonce(5),
                Reply::Nonce(5),
            ],
            "vacant",
        ),
        (
            "hashless, nonce spent",
            &none,
            vec![Reply::Block(100), Reply::Nonce(6)],
            "spent at 100",
        ),
        (
            "an earlier nonce is not confirmed",
            &one,
            vec![Reply::NoReceipt, Reply::Block(100), Reply::Nonce(4)],
            "queued",
        ),
        (
            "hashless, an earlier nonce is not confirmed",
            &none,
            vec![Reply::Block(100), Reply::Nonce(4)],
            "queued",
        ),
        (
            "hashless, pending",
            &none,
            vec![Reply::Block(100), Reply::Nonce(5), Reply::Nonce(6)],
            "pending",
        ),
    ];
    for (name, txs, replies, want) in cases {
        let asserter = script(replies);
        let contract = bare_pool_contract(asserter.clone());
        let got = match resolve_unconfirmed_tx(&contract, owner, 5, txs)
            .await
            .expect(name)
        {
            NonceResolution::Mined(_) => "mined".to_owned(),
            NonceResolution::NonceSpent { block } => format!("spent at {block}"),
            NonceResolution::Pending => "pending".to_owned(),
            NonceResolution::Queued => "queued".to_owned(),
            NonceResolution::Vacant => "vacant".to_owned(),
        };
        assert_eq!(got, want, "{name}");
        assert!(asserter.read_q().is_empty(), "{name}: every read was made");
    }
}

/// The issue's check: an open whose receipt read failed holds until its
/// transaction mines, then yields the pool that transaction bought. A read
/// that faults on the way is no evidence either way.
#[tokio::test(start_paused = true)]
async fn an_unconfirmed_open_waits_out_its_pending_tx_and_takes_the_mined_pool() {
    let owner = Address::repeat_byte(1);
    let pool_id = PoolId::from([0xBB; 32]);
    let store: Arc<dyn BuyerPoolStore> = Arc::new(MemoryBuyerPoolStore::new());
    let landed = settle(
        vec![
            // First tick: still pending.
            Reply::NoReceipt,
            Reply::Block(100),
            Reply::Nonce(5),
            Reply::Nonce(6),
            // Second tick: a read faults.
            Reply::Fault,
            // Third tick: mined.
            Reply::Receipt(opened_receipt(open_tx(), pool_id, owner, 9_000_000, true)),
        ],
        hashed(),
        &store,
        owner,
        &metrics(),
    )
    .await
    .expect("the mined open settles");
    let opened = opened_pool(landed).expect("the receipt names the pool");
    assert_eq!(opened.state.pool_id, pool_id);
    assert_eq!(
        opened.state.deposit,
        U256::from(9_000_000u64),
        "the row records the credited deposit"
    );
    assert_eq!(opened.tx, open_tx());
}

/// A nonce no transaction holds is re-sent at that same nonce, never
/// released: the next open would read a later pending nonce, and then both
/// could mine. A failed re-send waits for the next tick, and the re-send's
/// receipt settles the open.
#[tokio::test(start_paused = true)]
async fn a_vacant_nonce_is_re_sent_at_that_nonce_until_one_open_mines() {
    let owner = Address::repeat_byte(1);
    let pool_id = PoolId::from([0xBB; 32]);
    let store: Arc<dyn BuyerPoolStore> = Arc::new(MemoryBuyerPoolStore::new());
    let landed = settle(
        vec![
            // First tick: vacant, and the re-send fails.
            Reply::NoReceipt,
            Reply::Block(100),
            Reply::Nonce(5),
            Reply::Nonce(5),
            Reply::Fault,
            // Second tick: vacant, and the re-send goes out.
            Reply::NoReceipt,
            Reply::Block(101),
            Reply::Nonce(5),
            Reply::Nonce(5),
            Reply::Sent(resent_tx()),
            // Third tick: the first open has no receipt; the re-send mined.
            Reply::NoReceipt,
            Reply::Receipt(opened_receipt(
                resent_tx(),
                pool_id,
                owner,
                10_000_000,
                true,
            )),
        ],
        hashed(),
        &store,
        owner,
        &metrics(),
    )
    .await
    .expect("the re-sent open settles");
    let opened = opened_pool(landed).expect("the re-send's receipt names the pool");
    assert_eq!(opened.state.pool_id, pool_id);
    assert_eq!(opened.tx, resent_tx());
}

/// A spent nonce with no receipt in hand asks `getPools` at the block it was
/// read at, and adopts the pool the open bought. A `getPools` fault, and a
/// pool whose read faults, are no answer: the slot stays held, and a settle
/// run never counts as an adoption failure. Each reconciliation that cannot
/// answer doubles the wait before the next, so a tick inside that wait reads
/// the nonce but walks no pools.
#[tokio::test(start_paused = true)]
async fn a_spent_nonce_adopts_the_pool_the_open_bought() {
    let owner = Address::repeat_byte(1);
    let pool_id = PoolId::from([0xBB; 32]);
    let spent = || {
        vec![
            Reply::NoReceipt,
            Reply::Block(100),
            Reply::Nonce(6),
            Reply::NoReceipt,
        ]
    };
    // 0 s: `getPools` faults, so the next reconciliation waits 5 s.
    let mut replies = spent();
    replies.push(Reply::Fault);
    // 5 s: `getPools` lists the pool, and its read faults, so the next waits
    // 10 s.
    replies.extend(spent());
    replies.push(ids_reply(&[pool_id]));
    replies.push(Reply::Fault);
    // 10 s: inside the wait, so no pool is read.
    replies.extend(spent());
    // 15 s: the pool reads.
    replies.extend(spent());
    replies.push(ids_reply(&[pool_id]));
    replies.push(pool_reply(owner, PaymentPool::Status::Open));

    let store: Arc<dyn BuyerPoolStore> = Arc::new(MemoryBuyerPoolStore::new());
    let metrics = metrics();
    let landed = settle(replies, hashed(), &store, owner, &metrics)
        .await
        .expect("the adoption settles the open");
    assert!(
        matches!(landed, Landed::Adopted(adopted) if adopted == pool_id),
        "{landed:?}"
    );
    assert_eq!(
        store
            .get_by_owner(DEPLOYMENT, owner)
            .unwrap()
            .map(|row| row.pool_id),
        Some(pool_id)
    );
    assert_eq!(adoption_failures(&metrics), 0);
}

/// A replacement open settles through reconciliation too. The store tracks
/// the closed pool it replaces; reconciliation drops that row and adopts the
/// new pool. A faulted read of the closed pool keeps the slot held, because a
/// pool this node owns must not be dropped on one failed read.
#[tokio::test(start_paused = true)]
async fn a_replacement_open_settles_onto_the_new_pool() {
    let owner = Address::repeat_byte(1);
    let closed = PoolId::from([0xAA; 32]);
    let opened = PoolId::from([0xBB; 32]);
    let store: Arc<dyn BuyerPoolStore> = Arc::new(MemoryBuyerPoolStore::new());
    store
        .record(&BuyerPoolState::new(
            closed,
            DEPLOYMENT,
            owner,
            Address::repeat_byte(2),
            U256::from(10_000_000u64),
        ))
        .expect("seed the closed pool's row");
    let landed = settle(
        vec![
            // First tick: the walk reads the new pool, and the closed one faults.
            Reply::NoReceipt,
            Reply::Block(100),
            Reply::Nonce(6),
            Reply::NoReceipt,
            ids_reply(&[closed, opened]),
            pool_reply(owner, PaymentPool::Status::Open),
            Reply::Fault,
            // Second tick: the closed pool reads `Closing`.
            Reply::NoReceipt,
            Reply::Block(100),
            Reply::Nonce(6),
            Reply::NoReceipt,
            ids_reply(&[closed, opened]),
            pool_reply(owner, PaymentPool::Status::Open),
            pool_reply(owner, PaymentPool::Status::Closing),
        ],
        hashed(),
        &store,
        owner,
        &metrics(),
    )
    .await
    .expect("the replacement settles");
    assert!(
        matches!(landed, Landed::Adopted(adopted) if adopted == opened),
        "{landed:?}"
    );
    assert_eq!(
        store
            .get_by_owner(DEPLOYMENT, owner)
            .unwrap()
            .map(|row| row.pool_id),
        Some(opened)
    );
}

/// A spent nonce with no pool on chain means the open escrowed nothing. The
/// error is a fresh RPC fault, so the caller's classification is unchanged,
/// and it no longer carries [`OpenUnconfirmed`], because the outcome is known.
#[tokio::test(start_paused = true)]
async fn an_open_that_escrowed_nothing_fails_as_a_resolved_rpc_fault() {
    let owner = Address::repeat_byte(1);
    let store: Arc<dyn BuyerPoolStore> = Arc::new(MemoryBuyerPoolStore::new());
    let err = settle(
        vec![
            Reply::NoReceipt,
            Reply::Block(100),
            Reply::Nonce(6),
            Reply::NoReceipt,
            ids_reply(&[]),
        ],
        hashed(),
        &store,
        owner,
        &metrics(),
    )
    .await
    .expect_err("nothing escrowed");
    assert_eq!(
        err.downcast_ref::<PoolOpenFailureReason>(),
        Some(&PoolOpenFailureReason::RpcError),
        "{err:#}"
    );
    assert!(err.downcast_ref::<OpenUnconfirmed>().is_none(), "{err:#}");
    assert!(store.get_by_owner(DEPLOYMENT, owner).unwrap().is_none());
}

/// A mined open that reverted escrowed nothing, and says so by its own
/// receipt: the error is a contract revert, and no `getPools` read is made.
#[tokio::test(start_paused = true)]
async fn a_reverted_unconfirmed_open_fails_as_a_contract_revert() {
    let owner = Address::repeat_byte(1);
    let store: Arc<dyn BuyerPoolStore> = Arc::new(MemoryBuyerPoolStore::new());
    let err = settle(
        vec![Reply::Receipt(opened_receipt(
            open_tx(),
            PoolId::from([0xBB; 32]),
            owner,
            10_000_000,
            false,
        ))],
        hashed(),
        &store,
        owner,
        &metrics(),
    )
    .await
    .expect_err("the open reverted");
    assert_eq!(
        err.downcast_ref::<PoolOpenFailureReason>(),
        Some(&PoolOpenFailureReason::ContractRevert),
        "{err:#}"
    );
    assert!(store.get_by_owner(DEPLOYMENT, owner).unwrap().is_none());
}

/// A pool the open resolved to that cannot be recorded is escrowed and
/// untracked: the open fails as a local fault instead of waiting for a row
/// it cannot write.
#[tokio::test(start_paused = true)]
async fn an_unrecordable_adopted_pool_fails_as_escrowed_but_untracked() {
    let owner = Address::repeat_byte(1);
    let store: Arc<dyn BuyerPoolStore> = Arc::new(WriteOnlyFault(
        MemoryBuyerPoolStore::new(),
        SeedAnswer::Fault,
        Arc::default(),
    ));
    let err = settle(
        vec![
            Reply::NoReceipt,
            Reply::Block(100),
            Reply::Nonce(6),
            Reply::NoReceipt,
            ids_reply(&[PoolId::from([0xBB; 32])]),
            pool_reply(owner, PaymentPool::Status::Open),
        ],
        hashed(),
        &store,
        owner,
        &metrics(),
    )
    .await
    .expect_err("the row cannot be written");
    assert!(err.downcast_ref::<LocalPullFault>().is_some(), "{err:#}");
    assert!(
        format!("{err:#}").contains("escrowed but untracked"),
        "{err:#}"
    );
}

/// A tracked pool the chain shows closed, whose row will not drop, leaves
/// reconciliation undecided rather than "nothing adopted": the node must not
/// open a second pool beside a row it could not clear.
#[tokio::test]
async fn a_stale_row_that_will_not_drop_is_undecided() {
    use alloy::sol_types::SolValue;

    let owner = Address::repeat_byte(1);
    let tracked = PoolId::from([0xAA; 32]);
    let store: Arc<dyn BuyerPoolStore> = Arc::new(ForgetFault(MemoryBuyerPoolStore::new()));
    store
        .record(&BuyerPoolState::new(
            tracked,
            DEPLOYMENT,
            owner,
            Address::repeat_byte(2),
            U256::from(10_000_000u64),
        ))
        .expect("seed the row");
    let contract = mocked_pool_contract(vec![
        vec![tracked].abi_encode().into(),
        onchain_pool(owner, PaymentPool::Status::Closed, 10_000_000)
            .abi_encode()
            .into(),
    ]);
    assert_eq!(
        bootstrap_reconcile(
            &contract,
            DEPLOYMENT,
            &store,
            owner,
            Address::repeat_byte(2),
            &metrics()
        )
        .await,
        Reconciled::Unknown
    );
}

/// While the open's outcome is unknown the open slot stays held, and a miss
/// fails at once as a local fault instead of joining the open or sending a
/// second `openPool` (#2415). Every read past the send faults, so the outcome
/// never resolves.
#[tokio::test(start_paused = true)]
async fn an_unconfirmed_open_holds_the_open_slot_and_misses_fail_fast() {
    let owner = Address::repeat_byte(1);
    let asserter = script(vec![Reply::Nonce(5), Reply::Sent(open_tx())]);
    let store: Arc<dyn BuyerPoolStore> = Arc::new(MemoryBuyerPoolStore::new());
    let svc = mocked_service_on(bare_pool_contract(asserter.clone()), store, signer(), owner);
    let provider = Address::repeat_byte(3);
    let budget = Duration::from_secs(30);

    let started = tokio::time::Instant::now();
    let first = svc
        .open_or_reuse_pool(provider, budget)
        .await
        .expect_err("the open cannot resolve");
    assert!(
        started.elapsed() < budget,
        "the miss fails when the slot becomes held, not when its budget runs out"
    );
    assert!(asserter.read_q().is_empty(), "the open was sent");

    tokio::time::sleep(Duration::from_mins(10)).await;
    assert!(
        svc.open_in_flight.lock().unwrap().is_some(),
        "the open task still holds the slot"
    );
    assert_eq!(open_unresolved(&svc.metrics), 1);
    let second = svc
        .open_or_reuse_pool(provider, budget)
        .await
        .expect_err("the open cannot resolve");
    for err in [first, second] {
        assert!(err.downcast_ref::<OpenHeld>().is_some(), "{err:#}");
        assert!(err.downcast_ref::<LocalPullFault>().is_some(), "{err:#}");
        assert!(err.downcast_ref::<OpenReported>().is_some(), "{err:#}");
    }
}

/// End to end: an `openPool` submit that fails in transport holds the slot,
/// misses fail fast meanwhile, and once the chain shows the nonce spent the
/// open adopts the pool that appeared, releases the slot, and the store
/// tracks the pool — with no second `openPool` sent.
///
/// The transport failure leaves no hash, so no receipt wait starts, and no
/// background block poller competes for the scripted replies.
#[tokio::test(start_paused = true)]
async fn a_transport_failed_open_adopts_its_pool_once_the_nonce_is_spent() {
    let owner = Address::repeat_byte(1);
    let pool_id = PoolId::from([0xBB; 32]);
    // The nonce read answers; the send then over-calls the queue and fails in
    // transport, which may have broadcast.
    let asserter = script(vec![Reply::Nonce(5)]);
    let store: Arc<dyn BuyerPoolStore> = Arc::new(MemoryBuyerPoolStore::new());
    let svc = mocked_service_on(
        bare_pool_contract(asserter.clone()),
        Arc::clone(&store),
        signer(),
        owner,
    );
    let provider = Address::repeat_byte(3);

    let err = svc
        .open_or_reuse_pool(provider, Duration::from_secs(30))
        .await
        .expect_err("the open is unconfirmed");
    assert!(err.downcast_ref::<OpenHeld>().is_some(), "{err:#}");

    push(
        &asserter,
        vec![
            Reply::Block(100),
            Reply::Nonce(6),
            ids_reply(&[pool_id]),
            pool_reply(owner, PaymentPool::Status::Open),
        ],
    );
    tokio::time::sleep(OPEN_RESOLVE_INTERVAL * 2).await;

    assert!(
        asserter.read_q().is_empty(),
        "the settle loop read the chain"
    );
    assert!(
        svc.open_in_flight.lock().unwrap().is_none(),
        "the open task released the slot"
    );
    assert!(svc.live_pools.saw(pool_id), "the adopted pool is known");
    assert!(!*svc.open_hold.held.borrow(), "the hold is released");
    assert_eq!(open_unresolved(&svc.metrics), 0);
    assert_eq!(
        store
            .get_by_owner(DEPLOYMENT, owner)
            .unwrap()
            .map(|row| row.pool_id),
        Some(pool_id),
        "the adopted pool is tracked, so the next miss reuses it"
    );
}

/// An `openPool` whose gas estimate fails before the send signed nothing, so
/// the node holds no open slot for it (#2431): the miss fails as a plain
/// fault, `decdn_buyer_pool_open_unresolved` stays 0, no row is tracked, and
/// the next miss sends again.
#[tokio::test(start_paused = true)]
async fn a_read_failed_open_holds_no_slot() {
    let owner = Address::repeat_byte(1);
    // The nonce read answers; the gas estimate then over-calls the queue and
    // fails in transport, before the send.
    let asserter = script(vec![Reply::Nonce(5)]);
    let store: Arc<dyn BuyerPoolStore> = Arc::new(MemoryBuyerPoolStore::new());
    let svc = mocked_service_on(
        filled_pool_contract(asserter.clone()),
        Arc::clone(&store),
        signer(),
        owner,
    );
    let provider = Address::repeat_byte(3);

    let err = svc
        .open_or_reuse_pool(provider, Duration::from_secs(30))
        .await
        .expect_err("the open's gas estimate fails");
    assert!(err.downcast_ref::<OpenHeld>().is_none(), "{err:#}");
    let msg = format!("{err:#}");
    assert!(msg.contains("eth_estimateGas"), "{msg}");
    assert!(!msg.contains("eth_sendTransaction"), "{msg}");
    assert!(
        asserter.read_q().is_empty(),
        "the nonce read ran before the estimate failed"
    );
    assert!(
        svc.open_in_flight.lock().unwrap().is_none(),
        "no open task holds the slot"
    );
    assert!(!*svc.open_hold.held.borrow(), "the hold is not taken");
    assert_eq!(open_unresolved(&svc.metrics), 0);
    assert!(store.get_by_owner(DEPLOYMENT, owner).unwrap().is_none());

    // The next miss sends again: the nonce read is the first call.
    push(&asserter, vec![Reply::Nonce(5)]);
    let again = svc
        .open_or_reuse_pool(provider, Duration::from_secs(30))
        .await
        .expect_err("the open's gas estimate fails again");
    assert!(again.downcast_ref::<OpenHeld>().is_none(), "{again:#}");
    assert!(
        asserter.read_q().is_empty(),
        "the second open read the nonce"
    );
}

/// The node's upstream buyer signs its lanes with the node key itself
/// ([`OwnedPayer::sole`]), as the lane keys it records and redeems against
/// name it. One daemon runs per node data dir, so it needs no derived lane key.
#[test]
fn pin_ctx_signs_with_the_node_key() {
    let node = signer();
    let state = BuyerPoolState::new(
        alloy::primitives::B256::repeat_byte(0x11),
        DEPLOYMENT,
        node.address(),
        Address::repeat_byte(2),
        U256::from(1_000u64),
    );
    let ctx = pin_ctx(
        &state,
        &node,
        &DEPLOYMENT.voucher_domain(),
        Address::repeat_byte(0xaa),
    )
    .expect("pin a lane");
    assert_eq!(ctx.client_signer.address(), node.address());
    let capability = ctx.capability.expect("a self capability");
    assert_eq!(capability.capability.signer, node.address());
}

/// A service whose `contract` sends every transaction as
/// [`SCRIPTED_TX`](decdn_incentive::test_rpc::SCRIPTED_TX) and never mines
/// it: a transaction dropped from the mempool.
fn never_mining_service(owner: Address) -> BuyerPoolService<impl Provider + Clone + 'static> {
    scripted_service(
        &decdn_incentive::test_rpc::ScriptedRpc::parked_receipt(),
        Arc::new(MemoryBuyerPoolStore::new()),
        owner,
    )
}

/// A service whose `contract` talks to `rpc`, which records every send.
fn scripted_service(
    rpc: &decdn_incentive::test_rpc::ScriptedRpc,
    store: Arc<dyn BuyerPoolStore>,
    owner: Address,
) -> BuyerPoolService<impl Provider + Clone + 'static + use<>> {
    let contract = PaymentPool::new(DEPLOYMENT.payment_pool, rpc.clone().provider());
    mocked_service_on(contract, store, signer(), owner)
}

/// An `openPool` that never mines lapses at [`RECEIPT_TIMEOUT`] into the
/// settle loop, which holds the open slot, so a waiting miss fails fast as
/// `OpenHeld` instead of waiting out its budget. Without the bound a dropped
/// open would never reach the settle loop's re-send (#2433).
#[tokio::test(start_paused = true)]
async fn an_open_that_never_mines_lapses_into_the_held_slot() {
    let svc = never_mining_service(Address::repeat_byte(1));
    let budget = RECEIPT_TIMEOUT * 3;
    let started = tokio::time::Instant::now();
    let err = svc
        .open_or_reuse_pool(Address::repeat_byte(3), budget)
        .await
        .expect_err("the open cannot resolve");
    assert!(err.downcast_ref::<OpenHeld>().is_some(), "{err:#}");
    let waited = started.elapsed();
    assert!(
        waited >= RECEIPT_TIMEOUT && waited < budget,
        "the miss fails when the receipt wait lapses, after {waited:?}"
    );
    assert!(
        svc.open_in_flight.lock().unwrap().is_some(),
        "the settle loop still holds the slot"
    );
}

/// A node `topUp` that never mines keeps its task, and so the top-up slot,
/// for as long as it may still mine: a lapse would free the slot, and the next
/// low-water refill would send a second `topUp` (#2433).
#[tokio::test(start_paused = true)]
async fn a_top_up_that_never_mines_keeps_the_top_up_slot() {
    let owner = Address::repeat_byte(1);
    let svc =
        scripted_service(
            &decdn_incentive::test_rpc::ScriptedRpc::parked_receipt()
                .answering_calls([pool_holding(owner, ROW_DEPOSIT, 0)]),
            store_tracking(owner, TOPPED),
            owner,
        );
    let (shared, claim) = svc
        .join_or_spawn_topup(TOPPED, TopUpFunder::Refill)
        .unwrap();
    assert_eq!(claim, TopUpClaim::Spawned);
    assert!(
        tokio::time::timeout(RECEIPT_TIMEOUT * 10, shared)
            .await
            .is_err(),
        "the topUp must still be waiting for its receipt"
    );
    assert!(
        svc.topup_in_flight.lock().unwrap().is_some(),
        "the topUp task still holds the slot"
    );
    let (_, again) = svc
        .join_or_spawn_topup(TOPPED, TopUpFunder::Refill)
        .unwrap();
    assert!(
        matches!(again, TopUpClaim::Joined(_)),
        "a refill meanwhile joins the held topUp instead of sending a second one"
    );
}

// ---- unconfirmed `topUp` (#2489) ---------------------------------------

/// The pool the settle tests top up.
const TOPPED: PoolId = PoolId::repeat_byte(0xAA);

/// The deposit the settle tests' pool row records.
const ROW_DEPOSIT: u64 = 10_000_000;

/// The spend that row records: what is left is below the low-water mark, so
/// both a refill and a recovery step find [`ROW_SPEND`] to add.
const ROW_SPEND: u64 = 9_000_000;

/// The amount every settle test's `topUp` requests.
const TOP_UP: u64 = 1_000;

/// A row that tracks `pool_id` for `owner` at [`ROW_DEPOSIT`], with `spent` on
/// one lane.
fn row_with_spend(owner: Address, pool_id: PoolId, spent: u64) -> BuyerPoolState {
    let mut row = BuyerPoolState::new(
        pool_id,
        DEPLOYMENT,
        owner,
        Address::repeat_byte(2),
        U256::from(ROW_DEPOSIT),
    );
    row.advance_lane(
        LaneKey {
            pool_id,
            signer: owner,
            provider: Address::repeat_byte(3),
        },
        U256::from(1_000u64),
        U256::from(spent),
    )
    .unwrap();
    row
}

/// A store whose row tracks `pool_id` for `owner` at [`ROW_DEPOSIT`], with
/// [`ROW_SPEND`] spent.
fn store_tracking(owner: Address, pool_id: PoolId) -> Arc<dyn BuyerPoolStore> {
    store_with(&row_with_spend(owner, pool_id, ROW_SPEND))
}

/// A store that holds `row`.
fn store_with(row: &BuyerPoolState) -> Arc<dyn BuyerPoolStore> {
    let store: Arc<dyn BuyerPoolStore> = Arc::new(MemoryBuyerPoolStore::new());
    store.record(row).unwrap();
    store
}

/// The deposit `store`'s row for `owner` records.
fn row_deposit(store: &Arc<dyn BuyerPoolStore>, owner: Address) -> Option<U256> {
    store
        .get_by_owner(DEPLOYMENT, owner)
        .unwrap()
        .map(|row| row.deposit)
}

/// The `getPool` answer for `owner`'s open pool, which holds `deposit` and
/// paid out `redeemed`.
fn pool_holding(owner: Address, deposit: u64, redeemed: u64) -> alloy::primitives::Bytes {
    use alloy::sol_types::SolValue;

    let mut pool = onchain_pool(owner, PaymentPool::Status::Open, deposit);
    pool.totalRedeemed = redeemed;
    pool.abi_encode().into()
}

/// A mined `topUp` receipt for `tx` whose `PoolToppedUp` log, emitted by the
/// [`bare_pool_contract`], credits `credited` to [`TOPPED`].
fn topped_up_receipt(
    tx: TxHash,
    owner: Address,
    credited: u64,
    status: bool,
) -> Box<alloy::rpc::types::TransactionReceipt> {
    topped_up_receipt_from(Address::ZERO, tx, owner, credited, status)
}

/// [`topped_up_receipt`] with its log emitted by `emitter`.
fn topped_up_receipt_from(
    emitter: Address,
    tx: TxHash,
    owner: Address,
    credited: u64,
    status: bool,
) -> Box<alloy::rpc::types::TransactionReceipt> {
    use alloy::sol_types::SolEvent;

    let event = PaymentPool::PoolToppedUp {
        poolId: TOPPED,
        additionalDeposit: U256::from(credited),
        newDeposit: U256::from(ROW_DEPOSIT + credited),
    };
    mined_receipt(tx, owner, emitter, event.encode_log_data(), status)
}

/// A `getPool` answer: `owner`'s open pool holding `deposit`.
fn deposit_reply(owner: Address, deposit: u64) -> Reply {
    use alloy::sol_types::SolValue;

    Reply::Call(
        onchain_pool(owner, PaymentPool::Status::Open, deposit)
            .abi_encode()
            .into(),
    )
}

/// Scripted [`FundingHandles`] for `owner` on `store`, whose chain reads
/// answer from `asserter`.
fn scripted_handles(
    asserter: &alloy::providers::mock::Asserter,
    store: Arc<dyn BuyerPoolStore>,
    owner: Address,
) -> FundingHandles<impl Provider + Clone + 'static> {
    let contract = bare_pool_contract(asserter.clone());
    FundingHandles {
        rpc: contract.provider().clone(),
        contract,
        store,
        token: Address::repeat_byte(2),
        owner,
        deployment: DEPLOYMENT,
        payment_pool_addr: Address::ZERO,
        working_deposit: U256::from(10_000_000u64),
        live_pools: LivePools::default(),
        metrics: metrics(),
        hold: SlotHold::top_up(),
    }
}

/// Settle `unconfirmed`, a [`TOP_UP`] on [`TOPPED`] whose row held
/// [`ROW_DEPOSIT`], against `replies`,
/// asserting every reply was read and the hold is released.
async fn settle_top_up(
    replies: Vec<Reply>,
    unconfirmed: TopUpUnconfirmed,
    store: Arc<dyn BuyerPoolStore>,
    owner: Address,
) -> Result<SettledTopUp> {
    let asserter = script(replies);
    let handles = scripted_handles(&asserter, store, owner);
    let err = anyhow::anyhow!("await topUp receipt").context(unconfirmed);
    let settled = tokio::time::timeout(
        SETTLE_TEST_BOUND,
        settle_unconfirmed_top_up(
            &handles,
            TOPPED,
            U256::from(TOP_UP),
            U256::from(ROW_DEPOSIT),
            unconfirmed,
            &err,
        ),
    )
    .await
    .expect("the topUp settles within the scripted replies");
    assert!(asserter.read_q().is_empty(), "every scripted read was made");
    assert!(!handles.hold.is_held(), "the hold is released");
    assert_eq!(
        topup_unresolved(&handles.metrics),
        0,
        "the gauge is cleared"
    );
    settled
}

/// The `topUp` whose receipt read failed, sent with nonce 5.
fn unread_top_up() -> TopUpUnconfirmed {
    TopUpUnconfirmed {
        tx: Some(open_tx()),
        nonce: 5,
    }
}

/// A `topUp` whose receipt read failed waits out the pending transaction at
/// its nonce, then credits the amount its receipt's `PoolToppedUp` names.
#[tokio::test(start_paused = true)]
async fn an_unconfirmed_top_up_waits_out_its_pending_tx_and_credits_its_receipt() {
    let owner = Address::repeat_byte(1);
    let settled = settle_top_up(
        vec![
            // First tick: no receipt, and a pending transaction holds nonce 5.
            Reply::NoReceipt,
            Reply::Block(100),
            Reply::Nonce(5),
            Reply::Nonce(6),
            // Second tick: the `topUp` mined, crediting less than requested.
            Reply::Receipt(topped_up_receipt(open_tx(), owner, 900, true)),
        ],
        unread_top_up(),
        store_tracking(owner, TOPPED),
        owner,
    )
    .await
    .unwrap();
    assert_eq!(settled.credited, U256::from(900u64));
    assert!(matches!(settled.proof, TopUpProof::Receipt(tx) if tx == open_tx()));
}

/// A nonce that no transaction holds gets a fresh `topUp` at that nonce, and
/// the re-send's receipt settles the `topUp`.
#[tokio::test(start_paused = true)]
async fn a_vacant_top_up_nonce_is_re_sent_at_that_nonce() {
    let owner = Address::repeat_byte(1);
    let settled = settle_top_up(
        vec![
            // First tick: vacant, so the `topUp` is re-sent at nonce 5.
            Reply::NoReceipt,
            Reply::Block(100),
            Reply::Nonce(5),
            Reply::Nonce(5),
            Reply::Sent(resent_tx()),
            // Second tick: the first `topUp` has no receipt; the re-send mined.
            Reply::NoReceipt,
            Reply::Receipt(topped_up_receipt(resent_tx(), owner, TOP_UP, true)),
        ],
        unread_top_up(),
        store_tracking(owner, TOPPED),
        owner,
    )
    .await
    .unwrap();
    assert_eq!(settled.credited, U256::from(TOP_UP));
    assert!(matches!(settled.proof, TopUpProof::Receipt(tx) if tx == resent_tx()));
}

/// A submit that failed in transport has no hash to poll. Once its nonce is
/// spent, the pool's deposit at that block above the row's is what escrowed.
#[tokio::test(start_paused = true)]
async fn a_spent_nonce_credits_what_the_pool_holds_above_the_row() {
    let owner = Address::repeat_byte(1);
    let settled = settle_top_up(
        vec![
            Reply::Block(100),
            Reply::Nonce(6),
            deposit_reply(owner, ROW_DEPOSIT + TOP_UP),
        ],
        TopUpUnconfirmed { tx: None, nonce: 5 },
        store_tracking(owner, TOPPED),
        owner,
    )
    .await
    .unwrap();
    assert_eq!(settled.credited, U256::from(TOP_UP));
    assert!(
        matches!(
            settled.proof,
            TopUpProof::DepositGrowth { nonce: 5, block: 100, ref known } if known.is_empty()
        ),
        "no known hash mined"
    );
}

/// A spent nonce with no receipt and a pool deposit equal to the row's means
/// the `topUp` escrowed nothing: a known outcome, so the error drops the
/// [`TopUpUnconfirmed`] marker.
#[tokio::test(start_paused = true)]
async fn a_spent_nonce_with_no_deposit_growth_escrowed_nothing() {
    let owner = Address::repeat_byte(1);
    let err = settle_top_up(
        vec![
            Reply::NoReceipt,
            Reply::Block(100),
            Reply::Nonce(6),
            Reply::NoReceipt,
            deposit_reply(owner, ROW_DEPOSIT),
        ],
        unread_top_up(),
        store_tracking(owner, TOPPED),
        owner,
    )
    .await
    .err()
    .expect("nothing escrowed");
    assert!(format!("{err:#}").contains("escrowed nothing"), "{err:#}");
    assert!(err.downcast_ref::<TopUpUnconfirmed>().is_none(), "{err:#}");
}

/// #2565: a `topUp` whose nonce a same-key transaction took (a submit answered
/// `replacement transaction underpriced` or `nonce too low`) has no hash to
/// poll. The settle waits while that transaction is pending at the nonce,
/// then, once the nonce is spent with no deposit growth, ends as "escrowed
/// nothing" without the [`TopUpUnconfirmed`] marker. It is a
/// [`TopUpNonceLost`], which `fund_pool` answers with a fresh `topUp`.
#[tokio::test(start_paused = true)]
async fn a_hashless_top_up_waits_out_the_colliding_tx_then_escrowed_nothing() {
    let owner = Address::repeat_byte(1);
    let err = settle_top_up(
        vec![
            // First tick: the colliding transaction is pending at nonce 5.
            Reply::Block(100),
            Reply::Nonce(5),
            Reply::Nonce(6),
            // Second tick: it mined, and the pool's deposit did not grow.
            Reply::Block(101),
            Reply::Nonce(6),
            deposit_reply(owner, ROW_DEPOSIT),
        ],
        TopUpUnconfirmed { tx: None, nonce: 5 },
        store_tracking(owner, TOPPED),
        owner,
    )
    .await
    .err()
    .expect("nothing escrowed");
    assert!(format!("{err:#}").contains("escrowed nothing"), "{err:#}");
    assert!(err.downcast_ref::<TopUpUnconfirmed>().is_none(), "{err:#}");
    let lost = err
        .downcast_ref::<TopUpNonceLost>()
        .expect("a lost nonce is typed");
    assert_eq!((lost.nonce, lost.block), (5, 101));
}

/// A settle measures the escrow against the deposit the `topUp` was sized at,
/// not against the store, so a row that tracks another pool by then hides no
/// escrow.
#[tokio::test(start_paused = true)]
async fn a_spent_nonce_on_a_replaced_row_still_shows_the_escrow() {
    let owner = Address::repeat_byte(1);
    let settled = settle_top_up(
        vec![
            Reply::Block(100),
            Reply::Nonce(6),
            deposit_reply(owner, ROW_DEPOSIT + TOP_UP),
        ],
        TopUpUnconfirmed { tx: None, nonce: 5 },
        store_tracking(owner, PoolId::repeat_byte(0xBB)),
        owner,
    )
    .await
    .expect("the deposit growth is read");
    assert_eq!(settled.credited, U256::from(TOP_UP));
}

/// A mined `topUp` that reverted escrowed nothing, and says so.
#[tokio::test(start_paused = true)]
async fn a_reverted_unconfirmed_top_up_escrowed_nothing() {
    let owner = Address::repeat_byte(1);
    let err = settle_top_up(
        vec![Reply::Receipt(topped_up_receipt(
            open_tx(),
            owner,
            TOP_UP,
            false,
        ))],
        unread_top_up(),
        store_tracking(owner, TOPPED),
        owner,
    )
    .await
    .err()
    .expect("a revert");
    assert!(format!("{err:#}").contains("reverted"), "{err:#}");
}

/// The custom error a `topUp` into a closing or closed pool reverts with.
const POOL_NOT_OPEN: &str = "PoolNotOpen()";

/// The custom error a `topUp` beyond the USDC allowance reverts with.
const ALLOWANCE_SHORT: &str = "ERC20InsufficientAllowance(address,uint256,uint256)";

/// The replies of one settle tick that finds the nonce vacant and whose
/// re-send reverts with `revert`, read at `block`.
fn vacant_re_send_reverts(block: u64, revert: &'static str) -> Vec<Reply> {
    vec![
        Reply::NoReceipt,
        Reply::Block(block),
        Reply::Nonce(5),
        Reply::Nonce(5),
        Reply::Reverts(revert),
    ]
}

/// A re-send that reverts `PoolNotOpen` ends the settle once one block shows
/// the nonce unspent and the pool not open: no `topUp` can escrow into a pool
/// that is not open, and the marker sends the recovery step to a new pool
/// instead of holding the top-up slot. A pool that still reads open at that
/// block, as a lagging RPC backend can answer, waits for the next tick.
#[tokio::test(start_paused = true)]
async fn a_re_send_into_a_closed_pool_ends_the_settle() {
    let owner = Address::repeat_byte(1);
    let mut replies = vacant_re_send_reverts(100, POOL_NOT_OPEN);
    // The confirming read lags: the pool still reads open.
    replies.extend([
        Reply::Block(100),
        Reply::Nonce(5),
        pool_reply(owner, PaymentPool::Status::Open),
    ]);
    replies.extend(vacant_re_send_reverts(101, POOL_NOT_OPEN));
    replies.extend([
        Reply::Block(101),
        Reply::Nonce(5),
        pool_reply(owner, PaymentPool::Status::Closing),
    ]);
    let err = settle_top_up(
        replies,
        unread_top_up(),
        store_tracking(owner, TOPPED),
        owner,
    )
    .await
    .err()
    .expect("the pool accepts no funds");
    assert!(err.downcast_ref::<PoolNotOpen>().is_some(), "{err:#}");
    assert!(err.downcast_ref::<TopUpUnconfirmed>().is_none(), "{err:#}");
}

/// A settle that ends because one block shows the pool closed gets the same
/// second read as a refused first send. Only when that read shows the pool
/// closing too does the error replace it.
#[tokio::test(start_paused = true)]
async fn a_settle_into_a_closed_pool_reads_the_pool_again() {
    let owner = Address::repeat_byte(1);
    for (then, replaces) in [
        (PaymentPool::Status::Open, false),
        (PaymentPool::Status::Closing, true),
    ] {
        let store = store_tracking(owner, TOPPED);
        let (svc, asserter, shared) =
            spawn_hashless_top_up(&store, owner, TopUpFunder::Recovery).await;
        push(
            &asserter,
            vec![
                Reply::Block(100),
                Reply::Nonce(5),
                Reply::Nonce(5),
                Reply::Reverts(POOL_NOT_OPEN),
                // The settle's own read, at one block.
                Reply::Block(100),
                Reply::Nonce(5),
                pool_reply(owner, PaymentPool::Status::Closing),
                // The read that decides.
                pool_reply(owner, then),
            ],
        );
        let err = tokio::time::timeout(SETTLE_TEST_BOUND, shared)
            .await
            .expect("the settle ends")
            .expect_err("the pool takes no funds");
        assert_eq!(
            err.downcast_ref::<PoolNotOpen>().is_some(),
            replaces,
            "replaces={replaces}: {err:#}"
        );
        assert!(
            asserter.read_q().is_empty(),
            "replaces={replaces}: every read ran"
        );
        assert!(
            svc.topup_in_flight.lock().unwrap().is_none(),
            "replaces={replaces}"
        );
        assert_eq!(row_deposit(&store, owner), Some(U256::from(ROW_DEPOSIT)));
    }
}

/// The original `topUp` can mine while the pool is still open, after the tick
/// read its nonce vacant and before the re-send's estimate saw the pool
/// closed. The confirming read then finds the nonce spent, so the settle does
/// not end as "escrowed nothing": the next tick credits the escrow.
#[tokio::test(start_paused = true)]
async fn a_closed_pool_whose_nonce_is_spent_still_credits_the_escrow() {
    let owner = Address::repeat_byte(1);
    let mut replies = vacant_re_send_reverts(100, POOL_NOT_OPEN);
    replies.extend([
        Reply::Block(101),
        Reply::Nonce(6),
        pool_reply(owner, PaymentPool::Status::Closing),
        // The next tick: the nonce is spent, with no receipt in hand.
        Reply::NoReceipt,
        Reply::Block(102),
        Reply::Nonce(6),
        Reply::NoReceipt,
        deposit_reply(owner, ROW_DEPOSIT + TOP_UP),
    ]);
    let settled = settle_top_up(
        replies,
        unread_top_up(),
        store_tracking(owner, TOPPED),
        owner,
    )
    .await
    .unwrap();
    assert_eq!(settled.credited, U256::from(TOP_UP));
}

/// A re-send that reverts on the allowance sends an `approve` at the nonce. It
/// fills the nonce, so the next tick finds it spent, and the unchanged deposit
/// shows the `topUp` escrowed nothing.
#[tokio::test(start_paused = true)]
async fn a_re_send_short_of_allowance_approves_at_the_nonce() {
    let owner = Address::repeat_byte(1);
    let mut replies = vacant_re_send_reverts(100, ALLOWANCE_SHORT);
    replies.extend([
        Reply::Sent(resent_tx()),
        // The next tick: the approve spent the nonce.
        Reply::NoReceipt,
        Reply::Block(101),
        Reply::Nonce(6),
        Reply::NoReceipt,
        deposit_reply(owner, ROW_DEPOSIT),
    ]);
    let err = settle_top_up(
        replies,
        unread_top_up(),
        store_tracking(owner, TOPPED),
        owner,
    )
    .await
    .err()
    .expect("the topUp escrowed nothing");
    assert!(format!("{err:#}").contains("escrowed nothing"), "{err:#}");
}

/// A `topUp` dropped from the mempool lapses at [`RECEIPT_TIMEOUT`] into the
/// settle loop, which re-sends it at the same nonce while it holds the top-up
/// slot. A receipt that arrives later credits the row once and frees the slot.
/// With no bound on the receipt wait, the task would never re-send.
#[tokio::test(start_paused = true)]
async fn a_dropped_top_up_is_re_sent_at_its_nonce_and_credited_once() {
    use decdn_incentive::test_rpc::{SCRIPTED_NONCE, SCRIPTED_TX, ScriptedRpc};

    let owner = Address::repeat_byte(1);
    let store = store_tracking(owner, TOPPED);
    let rpc = ScriptedRpc::dropped(100).answering_calls([pool_holding(owner, ROW_DEPOSIT, 0)]);
    let svc = mocked_service_on(
        PaymentPool::new(DEPLOYMENT.payment_pool, rpc.clone().provider()),
        Arc::clone(&store),
        signer(),
        owner,
    );
    let (shared, claim) = svc
        .join_or_spawn_topup(TOPPED, TopUpFunder::Refill)
        .unwrap();
    assert_eq!(claim, TopUpClaim::Spawned);

    tokio::time::sleep(RECEIPT_TIMEOUT + TOPUP_RESOLVE_INTERVAL * 3).await;
    let sent = rpc.sent_nonces();
    assert!(sent.len() >= 2, "the settle re-sent the topUp: {sent:?}");
    assert!(
        sent.iter().all(|nonce| *nonce == SCRIPTED_NONCE),
        "every send is at the topUp's nonce: {sent:?}"
    );
    assert!(
        svc.topup_in_flight.lock().unwrap().is_some(),
        "the settle holds the slot"
    );
    assert!(svc.topup_hold.is_held());
    assert_eq!(topup_unresolved(&svc.metrics), 1);

    rpc.mine(*topped_up_receipt_from(
        DEPLOYMENT.payment_pool,
        SCRIPTED_TX,
        owner,
        TOP_UP,
        true,
    ));
    let landed = tokio::time::timeout(SETTLE_TEST_BOUND, shared)
        .await
        .expect("the late receipt settles the topUp")
        .unwrap();
    assert_eq!(landed.added, U256::from(TOP_UP));
    assert!(!svc.topup_hold.is_held(), "the hold is released");
    assert_eq!(topup_unresolved(&svc.metrics), 0, "the gauge is cleared");
    assert_eq!(
        store
            .get_by_owner(DEPLOYMENT, owner)
            .unwrap()
            .map(|row| row.deposit),
        Some(U256::from(ROW_DEPOSIT + TOP_UP)),
        "the row is credited once"
    );
    assert_eq!(counter(&svc.metrics, "decdn_buyer_topup_ok_total"), 1);
    assert!(svc.topup_in_flight.lock().unwrap().is_none());
}

/// A transient fault on a receipt read, a re-send or a `getPool` waits for the
/// next tick: ending the settle on one would free the slot while the `topUp`
/// may still mine.
#[tokio::test(start_paused = true)]
async fn transient_settle_faults_wait_for_the_next_tick() {
    let owner = Address::repeat_byte(1);
    let settled = settle_top_up(
        vec![
            // The receipt read faults.
            Reply::Fault,
            // Vacant, and the re-send faults.
            Reply::NoReceipt,
            Reply::Block(100),
            Reply::Nonce(5),
            Reply::Nonce(5),
            Reply::Fault,
            // The nonce is spent, and `getPool` at that block faults.
            Reply::NoReceipt,
            Reply::Block(101),
            Reply::Nonce(6),
            Reply::NoReceipt,
            Reply::Fault,
            // The next tick reads the deposit growth.
            Reply::NoReceipt,
            Reply::Block(102),
            Reply::Nonce(6),
            Reply::NoReceipt,
            deposit_reply(owner, ROW_DEPOSIT + TOP_UP),
        ],
        unread_top_up(),
        store_tracking(owner, TOPPED),
        owner,
    )
    .await
    .unwrap();
    assert_eq!(settled.credited, U256::from(TOP_UP));
    assert!(matches!(
        settled.proof,
        TopUpProof::DepositGrowth { block: 102, .. }
    ));
}

/// The value of the counter `name` in `metrics`.
fn counter(metrics: &Arc<Metrics>, name: &str) -> u64 {
    let text = metrics.encode().expect("encode metrics");
    text.lines()
        .find_map(|l| l.strip_prefix(name)?.strip_prefix(' ')?.parse::<u64>().ok())
        .expect("the counter is exported")
}

/// Spawn a `funder` `topUp` whose submit fails in transport, so it settles
/// with no hash to poll, and run it to its first settle tick. The scripted
/// queue is empty after the submit, so that tick fails its block read and
/// waits, with the slot held.
async fn spawn_hashless_top_up(
    store: &Arc<dyn BuyerPoolStore>,
    owner: Address,
    funder: TopUpFunder,
) -> (
    BuyerPoolService<impl Provider + Clone + 'static>,
    alloy::providers::mock::Asserter,
    SharedTopUp,
) {
    let asserter = script(vec![deposit_reply(owner, ROW_DEPOSIT), Reply::Nonce(5)]);
    let svc = mocked_service_on(
        bare_pool_contract(asserter.clone()),
        Arc::clone(store),
        signer(),
        owner,
    );
    let (shared, claim) = svc.join_or_spawn_topup(TOPPED, funder).unwrap();
    assert_eq!(claim, TopUpClaim::Spawned);
    tokio::time::sleep(Duration::from_millis(1)).await;
    assert!(svc.topup_hold.is_held(), "the settle holds the slot");
    assert_eq!(topup_unresolved(&svc.metrics), 1);
    let (_, again) = svc
        .join_or_spawn_topup(TOPPED, TopUpFunder::Refill)
        .unwrap();
    assert!(
        matches!(again, TopUpClaim::Joined(_)),
        "the settling topUp holds the slot"
    );
    (svc, asserter, shared)
}

/// A `topUp` whose submit failed in transport settles through `fund_pool`:
/// once its nonce is spent, the pool's deposit growth credits the row exactly
/// once, meters one success, and releases the slot (#2489).
#[tokio::test(start_paused = true)]
async fn a_settled_top_up_credits_the_row_once() {
    let owner = Address::repeat_byte(1);
    let store = store_tracking(owner, TOPPED);
    let (svc, asserter, shared) = spawn_hashless_top_up(&store, owner, TopUpFunder::Refill).await;

    push(
        &asserter,
        vec![
            Reply::Block(100),
            Reply::Nonce(6),
            deposit_reply(owner, ROW_DEPOSIT + TOP_UP),
        ],
    );
    let landed = tokio::time::timeout(SETTLE_TEST_BOUND, shared)
        .await
        .expect("the topUp settles")
        .unwrap();

    assert_eq!(
        landed,
        TopUpLanded {
            new_deposit: U256::from(ROW_DEPOSIT + TOP_UP),
            added: U256::from(TOP_UP),
            sent: true,
        }
    );
    assert!(asserter.read_q().is_empty(), "every scripted read was made");
    assert_eq!(
        store
            .get_by_owner(DEPLOYMENT, owner)
            .unwrap()
            .map(|row| row.deposit),
        Some(U256::from(ROW_DEPOSIT + TOP_UP)),
        "the row is credited once"
    );
    assert_eq!(counter(&svc.metrics, "decdn_buyer_topup_ok_total"), 1);
    assert_eq!(counter(&svc.metrics, "decdn_buyer_topup_failure_total"), 0);
    assert!(
        svc.topup_in_flight.lock().unwrap().is_none(),
        "the funding task released the slot"
    );
    assert!(!svc.topup_hold.is_held(), "the hold is released");
    assert_eq!(topup_unresolved(&svc.metrics), 0);
}

/// A settle that finds nothing escrowed sends a fresh `topUp`, at most
/// [`MAX_TOPUP_NONCE_LOST_RETRIES`] times. When every one loses its nonce, the
/// `topUp` fails with a known outcome: one failure metered, the row unchanged,
/// and the slot free for the next refill.
#[tokio::test(start_paused = true)]
async fn a_settled_top_up_that_escrowed_nothing_frees_the_slot() {
    let owner = Address::repeat_byte(1);
    let store = store_tracking(owner, TOPPED);
    let (svc, asserter, shared) = spawn_hashless_top_up(&store, owner, TopUpFunder::Refill).await;

    let mut replies = vec![
        // The hashless `topUp` at nonce 5 escrowed nothing.
        Reply::Block(100),
        Reply::Nonce(6),
        deposit_reply(owner, ROW_DEPOSIT),
    ];
    for nonce in 6..6 + u64::from(MAX_TOPUP_NONCE_LOST_RETRIES) {
        // Each fresh `topUp` reads the pool again, and loses its nonce to
        // another transaction too.
        replies.extend([
            deposit_reply(owner, ROW_DEPOSIT),
            Reply::Nonce(nonce),
            Reply::NonceTooLow,
            Reply::Block(100 + nonce),
            Reply::Nonce(nonce + 1),
            deposit_reply(owner, ROW_DEPOSIT),
        ]);
    }
    push(&asserter, replies);
    let err = tokio::time::timeout(SETTLE_TEST_BOUND, shared)
        .await
        .expect("the topUp settles")
        .unwrap_err();

    assert!(asserter.read_q().is_empty(), "every scripted read was made");
    assert!(format!("{err:#}").contains("escrowed nothing"), "{err:#}");
    assert!(err.downcast_ref::<EscrowedUntracked>().is_none(), "{err:#}");
    assert_eq!(
        store
            .get_by_owner(DEPLOYMENT, owner)
            .unwrap()
            .map(|row| row.deposit),
        Some(U256::from(ROW_DEPOSIT))
    );
    assert_eq!(counter(&svc.metrics, "decdn_buyer_topup_ok_total"), 0);
    assert_eq!(counter(&svc.metrics, "decdn_buyer_topup_failure_total"), 1);
    assert_eq!(
        counter(&svc.metrics, "decdn_buyer_topup_nonce_lost_total"),
        u64::from(MAX_TOPUP_NONCE_LOST_RETRIES)
    );
    assert!(svc.topup_in_flight.lock().unwrap().is_none());
    assert_eq!(topup_unresolved(&svc.metrics), 0);
}

/// #2721: the node's seller redeemer signs with the buyer's key, so a
/// `redeemMany` can take a recovery `topUp`'s nonce. The submit answers
/// `nonce too low`, and the settle finds the nonce spent with no deposit
/// growth. No copy of that `topUp` can mine, so the funding task sends a fresh
/// `topUp` at the next nonce while it keeps the slot. That one escrows: the
/// row is credited once, and one success is metered.
#[tokio::test(start_paused = true)]
async fn a_top_up_whose_nonce_a_redemption_took_is_sent_again() {
    let owner = Address::repeat_byte(1);
    let store = store_tracking(owner, TOPPED);
    let asserter = script(vec![
        // The read that precedes every `topUp`.
        deposit_reply(owner, ROW_DEPOSIT),
        // The `topUp` reads pending nonce 5, and a redemption mines at it first.
        Reply::Nonce(5),
        Reply::NonceTooLow,
        // The settle: nonce 5 is spent at block 100, and the deposit did not grow.
        Reply::Block(100),
        Reply::Nonce(6),
        deposit_reply(owner, ROW_DEPOSIT),
        // The fresh `topUp` reads the pool again, then pending nonce 6. Its
        // submit then meets the empty queue, a transport failure, so it
        // settles with no hash.
        deposit_reply(owner, ROW_DEPOSIT),
        Reply::Nonce(6),
    ]);
    let svc = mocked_service_on(
        bare_pool_contract(asserter.clone()),
        Arc::clone(&store),
        signer(),
        owner,
    );
    let (shared, claim) = svc
        .join_or_spawn_topup(TOPPED, TopUpFunder::Recovery)
        .unwrap();
    assert_eq!(claim, TopUpClaim::Spawned);

    // Past the backoff, the fresh `topUp`'s first settle tick fails its block
    // read on the empty queue and waits, with the slot held.
    tokio::time::sleep(TOPUP_NONCE_LOST_BACKOFF + Duration::from_millis(1)).await;
    assert!(asserter.read_q().is_empty(), "the fresh topUp was sent");
    assert!(
        svc.topup_hold.is_held(),
        "the fresh topUp's settle holds the slot"
    );
    assert_eq!(
        counter(&svc.metrics, "decdn_buyer_topup_nonce_lost_total"),
        1
    );
    assert_eq!(counter(&svc.metrics, "decdn_buyer_topup_failure_total"), 0);

    // Nonce 6 is spent, and the pool's deposit grew by the `topUp`.
    push(
        &asserter,
        vec![
            Reply::Block(101),
            Reply::Nonce(7),
            deposit_reply(owner, ROW_DEPOSIT + TOP_UP),
        ],
    );
    let landed = tokio::time::timeout(SETTLE_TEST_BOUND, shared)
        .await
        .expect("the fresh topUp settles")
        .unwrap();

    assert_eq!(
        landed,
        TopUpLanded {
            new_deposit: U256::from(ROW_DEPOSIT + TOP_UP),
            added: U256::from(TOP_UP),
            sent: true,
        }
    );
    assert!(asserter.read_q().is_empty(), "every scripted read was made");
    assert_eq!(
        store
            .get_by_owner(DEPLOYMENT, owner)
            .unwrap()
            .map(|row| row.deposit),
        Some(U256::from(ROW_DEPOSIT + TOP_UP)),
        "the row is credited once"
    );
    assert_eq!(counter(&svc.metrics, "decdn_buyer_topup_ok_total"), 1);
    assert_eq!(counter(&svc.metrics, "decdn_buyer_topup_failure_total"), 0);
    assert_eq!(
        counter(&svc.metrics, "decdn_buyer_topup_nonce_lost_total"),
        1
    );
    assert!(svc.topup_in_flight.lock().unwrap().is_none());
    assert!(!svc.topup_hold.is_held(), "the hold is released");
    assert_eq!(topup_unresolved(&svc.metrics), 0);
}

/// A funding recovery step that finds the top-up slot held by a settle fails
/// at once as a local fault: it neither waits out the settle nor joins it, and
/// sends no `topUp` (#2494).
#[tokio::test(start_paused = true)]
async fn a_settling_top_up_refuses_a_recovery_at_once() {
    let owner = Address::repeat_byte(1);
    let store = store_tracking(owner, TOPPED);
    let (svc, _asserter, _shared) = spawn_hashless_top_up(&store, owner, TopUpFunder::Refill).await;

    // `now_or_never`: the call fails on its first poll, with no time passing.
    let err = svc
        .top_up_pool()
        .now_or_never()
        .expect("the call fails at once")
        .expect_err("the slot is held");
    assert!(err.downcast_ref::<TopUpHeld>().is_some(), "{err:#}");
    assert!(err.downcast_ref::<LocalPullFault>().is_some(), "{err:#}");

    let slot = svc.topup_in_flight.lock().unwrap();
    let in_flight = slot.as_ref().expect("the refill still holds the slot");
    assert_eq!(
        in_flight.funder,
        TopUpFunder::Refill,
        "no topUp was spawned"
    );
}

/// A funding recovery step whose sibling's recovery `topUp` settles fails at
/// once instead of waiting for the sibling's outcome (#2494).
#[tokio::test(start_paused = true)]
async fn a_recovery_waiting_on_a_settling_sibling_fails_at_once() {
    let owner = Address::repeat_byte(1);
    let store = store_tracking(owner, TOPPED);
    let (svc, _asserter, _shared) =
        spawn_hashless_top_up(&store, owner, TopUpFunder::Recovery).await;

    // `now_or_never`: the call fails on its first poll, with no time passing.
    let err = svc
        .recover_pool(U256::from(ROW_DEPOSIT))
        .now_or_never()
        .expect("the call fails at once")
        .expect_err("the slot is held");
    assert!(err.downcast_ref::<TopUpHeld>().is_some(), "{err:#}");
    assert!(err.downcast_ref::<LocalPullFault>().is_some(), "{err:#}");
}

/// The common case: a low-water refill settles, and a fill's funding recovery
/// step finds no sibling recovery in flight, so it sizes its own top-up. That
/// top-up fails at once, before any chain read, and opens no replacement pool.
#[tokio::test(start_paused = true)]
async fn a_recovery_fails_at_once_while_a_refill_settles() {
    let owner = Address::repeat_byte(1);
    let store = store_tracking(owner, TOPPED);
    let (svc, asserter, _shared) = spawn_hashless_top_up(&store, owner, TopUpFunder::Refill).await;

    let err = svc
        .recover_pool(U256::from(ROW_DEPOSIT))
        .now_or_never()
        .expect("the call fails at once")
        .expect_err("the slot is held");
    assert!(err.downcast_ref::<TopUpHeld>().is_some(), "{err:#}");
    assert!(err.downcast_ref::<LocalPullFault>().is_some(), "{err:#}");
    assert!(asserter.read_q().is_empty(), "no chain read was made");
    assert!(
        svc.open_in_flight.lock().unwrap().is_none(),
        "no replacement open"
    );
}

/// A funding recovery step that joined a refill before its settle began
/// keeps waiting, and shares the settled outcome.
#[tokio::test(start_paused = true)]
async fn a_recovery_joined_before_the_settle_gets_its_outcome() {
    let owner = Address::repeat_byte(1);
    let store = store_tracking(owner, TOPPED);
    let asserter = script(vec![deposit_reply(owner, ROW_DEPOSIT), Reply::Nonce(5)]);
    let svc = mocked_service_on(
        bare_pool_contract(asserter.clone()),
        Arc::clone(&store),
        signer(),
        owner,
    );
    let (_refill, claim) = svc
        .join_or_spawn_topup(TOPPED, TopUpFunder::Refill)
        .unwrap();
    assert_eq!(claim, TopUpClaim::Spawned);

    // The first poll joins the refill; its task has not run yet.
    let recovery = svc.top_up_pool();
    tokio::pin!(recovery);
    assert!((&mut recovery).now_or_never().is_none(), "the join waits");
    tokio::time::sleep(Duration::from_millis(1)).await;
    assert_eq!(topup_unresolved(&svc.metrics), 1, "the settle began");
    push(
        &asserter,
        vec![
            Reply::Block(100),
            Reply::Nonce(6),
            deposit_reply(owner, ROW_DEPOSIT + TOP_UP),
        ],
    );
    let landed = tokio::time::timeout(SETTLE_TEST_BOUND, recovery)
        .await
        .expect("the topUp settles")
        .expect("the joined recovery gets the settled outcome");
    assert_eq!(
        landed,
        TopUpLanded {
            new_deposit: U256::from(ROW_DEPOSIT + TOP_UP),
            added: U256::from(TOP_UP),
            sent: true,
        }
    );
    assert_eq!(topup_unresolved(&svc.metrics), 0);
}

/// An abort of the task that settles a `topUp` clears the hold and its gauge,
/// so a funding task that dies mid-settle leaves no stale 1 (#2493).
#[tokio::test(start_paused = true)]
async fn an_aborted_top_up_settle_clears_the_gauge() {
    let owner = Address::repeat_byte(1);
    // No reply: every tick fails its first read and waits.
    let asserter = script(vec![]);
    let handles = scripted_handles(&asserter, store_tracking(owner, TOPPED), owner);
    let (hold, metrics) = (handles.hold.clone(), Arc::clone(&handles.metrics));
    let task = tokio::spawn(async move {
        let unconfirmed = unread_top_up();
        let err = anyhow::anyhow!("await topUp receipt").context(unconfirmed);
        settle_unconfirmed_top_up(
            &handles,
            TOPPED,
            U256::from(TOP_UP),
            U256::from(ROW_DEPOSIT),
            unconfirmed,
            &err,
        )
        .await
    });

    tokio::time::sleep(TOPUP_RESOLVE_INTERVAL * 3).await;
    assert!(hold.is_held());
    assert_eq!(topup_unresolved(&metrics), 1);

    task.abort();
    assert!(matches!(task.await, Err(join_err) if join_err.is_cancelled()));
    assert!(!hold.is_held(), "the hold is released");
    assert_eq!(topup_unresolved(&metrics), 0, "the gauge is cleared");
}

/// A row replaced or dropped while the `topUp` settles does not hide the
/// escrow: the deposit growth is read against the deposit the `topUp` was sized
/// at, and the credit that then fails is escrowed-and-untracked. Its error names
/// the nonce and block it was read at, and the commands that recover the pool.
/// When the `topUp` escrowed nothing, no fresh one is sent for a pool the store
/// no longer tracks, and nothing is reported as escrowed.
#[tokio::test(start_paused = true)]
async fn a_row_gone_mid_settle_leaves_only_an_escrow_untracked() {
    let owner = Address::repeat_byte(1);
    for (replaced, escrowed) in [(true, true), (true, false), (false, true), (false, false)] {
        let case = format!("replaced={replaced} escrowed={escrowed}");
        let store = store_tracking(owner, TOPPED);
        let (svc, asserter, shared) =
            spawn_hashless_top_up(&store, owner, TopUpFunder::Refill).await;

        if replaced {
            store
                .record(&row_with_spend(owner, PoolId::repeat_byte(0xBB), 0))
                .unwrap();
        } else {
            store.forget(DEPLOYMENT, owner).unwrap();
        }
        let row = store.get_by_owner(DEPLOYMENT, owner).unwrap();
        let mut replies = vec![Reply::Block(100), Reply::Nonce(6)];
        if escrowed {
            replies.push(deposit_reply(owner, ROW_DEPOSIT + TOP_UP));
        } else {
            // The settle's read, and the one before a fresh `topUp`.
            replies.push(deposit_reply(owner, ROW_DEPOSIT));
            replies.push(deposit_reply(owner, ROW_DEPOSIT));
        }
        push(&asserter, replies);
        let err = tokio::time::timeout(SETTLE_TEST_BOUND, shared)
            .await
            .expect("the topUp settles")
            .unwrap_err();

        assert!(asserter.read_q().is_empty(), "{case}: every read was made");
        assert_eq!(
            err.downcast_ref::<EscrowedUntracked>().is_some(),
            escrowed,
            "{case}: {err:#}"
        );
        let text = format!("{err:#}");
        assert!(text.contains("no longer tracks"), "{case}: {text}");
        if escrowed {
            let close = format!("decdn pool close --pool-id {TOPPED}");
            assert!(
                text.contains("nonce 5 spent at block 100"),
                "{case}: {text}"
            );
            assert!(text.contains(&close), "{case}: {text}");
        }
        assert_eq!(
            store.get_by_owner(DEPLOYMENT, owner).unwrap(),
            row,
            "{case}"
        );
        assert_eq!(counter(&svc.metrics, "decdn_buyer_topup_ok_total"), 0);
        assert_eq!(counter(&svc.metrics, "decdn_buyer_topup_failure_total"), 1);
    }
}

// ---- a transaction is sent only after the store took a write -----------

/// A store that still reads `row` and refuses every write.
fn refusing_writes(row: Option<&BuyerPoolState>) -> Arc<dyn BuyerPoolStore> {
    let inner = MemoryBuyerPoolStore::new();
    if let Some(row) = row {
        inner.record(row).unwrap();
    }
    Arc::new(WriteOnlyFault(inner, SeedAnswer::Fault, Arc::default()))
}

/// Run `svc`'s funding task to its end, if one is in flight.
async fn finish_top_up<P: Provider + Clone + 'static>(svc: &BuyerPoolService<P>) {
    let in_flight = svc
        .topup_in_flight
        .lock()
        .unwrap()
        .as_ref()
        .map(|in_flight| in_flight.fut.clone());
    if let Some(fut) = in_flight {
        let _ended = tokio::time::timeout(SETTLE_TEST_BOUND, fut).await;
    }
}

/// The amounts of the `topUp`s `rpc` answered, in order.
fn sent_top_ups(rpc: &decdn_incentive::test_rpc::ScriptedRpc) -> Vec<u64> {
    use alloy::sol_types::SolCall;

    rpc.sent_inputs()
        .iter()
        .map(|input| {
            PaymentPool::topUpCall::abi_decode(input)
                .expect("every send is a topUp")
                .additionalDeposit
        })
        .collect()
}

/// A refill writes the store before it sends, so a store that refuses writes
/// costs no `topUp`, on the first reuse or on any later one.
#[tokio::test(start_paused = true)]
async fn a_store_that_refuses_writes_sends_no_refill() {
    use decdn_incentive::test_rpc::ScriptedRpc;

    let owner = Address::repeat_byte(1);
    let row = row_with_spend(owner, TOPPED, ROW_SPEND);
    let pool = pool_holding(owner, ROW_DEPOSIT, 0);
    let rpc = ScriptedRpc::parked_receipt().answering_calls([pool.clone(), pool]);
    let svc = scripted_service(&rpc, refusing_writes(Some(&row)), owner);

    for reuse in 1..=2 {
        svc.spawn_refill_if_low(&row);
        finish_top_up(&svc).await;
        assert_eq!(sent_top_ups(&rpc), Vec::<u64>::new(), "reuse {reuse}");
        assert!(
            svc.topup_in_flight.lock().unwrap().is_none(),
            "reuse {reuse}: the slot is free"
        );
        assert_eq!(
            counter(&svc.metrics, "decdn_buyer_topup_failure_total"),
            reuse
        );
    }
    assert!(rpc.calls_drained(), "each refill read the pool");
}

/// A funding recovery step on a store that refuses writes fails and sends no
/// `topUp`.
#[tokio::test(start_paused = true)]
async fn a_store_that_refuses_writes_sends_no_recovery_top_up() {
    use decdn_incentive::test_rpc::ScriptedRpc;

    let owner = Address::repeat_byte(1);
    let row = row_with_spend(owner, TOPPED, ROW_SPEND);
    let rpc = ScriptedRpc::parked_receipt().answering_calls([pool_holding(owner, ROW_DEPOSIT, 0)]);
    let svc = scripted_service(&rpc, refusing_writes(Some(&row)), owner);

    let stepped =
        tokio::time::timeout(SETTLE_TEST_BOUND, svc.recover_pool(U256::from(ROW_DEPOSIT))).await;
    assert_eq!(sent_top_ups(&rpc), Vec::<u64>::new());
    let err = stepped
        .expect("the step ends")
        .expect_err("the store refuses the write");
    assert!(format!("{err:#}").contains("disk full"), "{err:#}");
    assert!(err.downcast_ref::<EscrowedUntracked>().is_none(), "{err:#}");
}

/// What an error says to do about a store that refused a write.
const FIX_THE_STORE: &str = "fix the store's disk and restart the node";

/// A store that takes the write before a `topUp` and refuses the credit after it
/// costs that one `topUp`. The next step writes first, so it sends nothing while
/// the store refuses. Once the store takes writes, a step credits the deposit
/// once and sends nothing. Each error says how to repair the store.
#[tokio::test(start_paused = true)]
async fn a_store_that_refuses_the_credit_costs_one_top_up() {
    use decdn_incentive::test_rpc::ScriptedRpc;
    use std::sync::atomic::Ordering;

    let owner = Address::repeat_byte(1);
    let writes = Arc::new(std::sync::atomic::AtomicU32::new(1));
    let inner = MemoryBuyerPoolStore::new();
    inner
        .record(&row_with_spend(owner, TOPPED, ROW_SPEND))
        .unwrap();
    let store: Arc<dyn BuyerPoolStore> = Arc::new(WriteOnlyFault(
        inner,
        SeedAnswer::Fault,
        Arc::clone(&writes),
    ));
    let after = pool_holding(owner, ROW_DEPOSIT + ROW_SPEND, 0);
    let rpc = ScriptedRpc::mined(scripted_top_up(owner, ROW_SPEND)).answering_calls([
        pool_holding(owner, ROW_DEPOSIT, 0),
        after.clone(),
        after,
    ]);
    let svc = scripted_service(&rpc, Arc::clone(&store), owner);

    let err = format!("{:#}", step(&svc).await.expect_err("the credit is refused"));
    assert!(err.contains("not credited"), "{err}");
    assert!(err.contains(FIX_THE_STORE), "{err}");
    let err = format!("{:#}", step(&svc).await.expect_err("the store refuses"));
    assert!(err.contains("no topUp is sent"), "{err}");
    assert!(err.contains(FIX_THE_STORE), "{err}");
    assert_eq!(sent_top_ups(&rpc), vec![ROW_SPEND]);
    assert_eq!(row_deposit(&store, owner), Some(U256::from(ROW_DEPOSIT)));

    writes.store(u32::MAX, Ordering::SeqCst);
    let deposit = U256::from(ROW_DEPOSIT + ROW_SPEND);
    assert_eq!(
        step(&svc).await.expect("the store takes writes"),
        Recovery::ToppedUp(deposit)
    );
    assert_eq!(sent_top_ups(&rpc), vec![ROW_SPEND], "no second topUp");
    assert_eq!(row_deposit(&store, owner), Some(deposit), "credited once");
    assert!(rpc.calls_drained(), "each step read the pool");
}

/// A deposit on chain that the store does not record is logged under the words
/// the runbook tells an operator to search for: an adopted pool whose row the
/// store refuses, and an open that lands with no row in the store.
#[tokio::test(start_paused = true)]
async fn an_untracked_pool_is_logged_as_escrowed_and_untracked() {
    use alloy::sol_types::SolValue;

    let owner = Address::repeat_byte(1);
    let log = CapturedLog::default();
    let take =
        |log: &CapturedLog| String::from_utf8(std::mem::take(&mut *log.0.lock().unwrap())).unwrap();
    let sink = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(move || sink.clone())
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);

    let contract = mocked_pool_contract(vec![
        vec![TOPPED].abi_encode().into(),
        pool_holding(owner, ROW_DEPOSIT, 0),
    ]);
    let reconciled = bootstrap_reconcile(
        &contract,
        DEPLOYMENT,
        &refusing_writes(None),
        owner,
        Address::repeat_byte(2),
        &metrics(),
    )
    .await;
    assert_eq!(reconciled, Reconciled::Unrecorded(TOPPED));
    let text = take(&log);
    assert!(text.contains("ESCROWED AND UNTRACKED"), "{text}");

    let svc = mocked_service_on(
        bare_pool_contract(script(vec![])),
        Arc::new(MemoryBuyerPoolStore::new()),
        signer(),
        owner,
    );
    let landed: BoxFuture<'static, OpenOutcome> = Box::pin(std::future::ready(Ok(())));
    *svc.open_in_flight.lock().unwrap() = Some(landed.shared());
    svc.discovery_ctx(Duration::from_secs(1))
        .await
        .expect_err("no row to pay from");
    let text = take(&log);
    assert!(text.contains("ESCROWED AND UNTRACKED"), "{text}");
}

/// An open proves that the store takes a write before it sends, so misses on a
/// store that refuses writes send no `openPool`. The refusal is this node's own
/// fault, metered and logged once per miss.
#[tokio::test(start_paused = true)]
async fn a_store_that_refuses_writes_sends_no_open() {
    use decdn_incentive::test_rpc::ScriptedRpc;

    let owner = Address::repeat_byte(1);
    let rpc = ScriptedRpc::parked_receipt();
    let svc = scripted_service(&rpc, refusing_writes(None), owner);

    for miss in 1..=2 {
        let err = svc
            .open_or_reuse_pool(Address::repeat_byte(3), Duration::from_secs(30))
            .await
            .expect_err("the store refuses the write");
        assert_eq!(rpc.sent_nonces(), Vec::<u64>::new(), "miss {miss}");
        assert!(format!("{err:#}").contains("disk full"), "{err:#}");
        assert!(err.downcast_ref::<OpenReported>().is_some(), "{err:#}");
        assert!(err.downcast_ref::<LocalPullFault>().is_some(), "{err:#}");
        assert_eq!(
            counter(&svc.metrics, "decdn_node_pull_pool_open_failures_total"),
            miss
        );
    }
}

/// A recovery step that finds its pool closing opens a replacement, and the
/// same rule holds for that open: a store that refuses writes sends nothing.
#[tokio::test(start_paused = true)]
async fn a_store_that_refuses_writes_sends_no_replacement_open() {
    use alloy::sol_types::SolValue;
    use decdn_incentive::test_rpc::ScriptedRpc;

    let owner = Address::repeat_byte(1);
    let row = row_with_spend(owner, TOPPED, ROW_SPEND);
    let closing = onchain_pool(owner, PaymentPool::Status::Closing, ROW_DEPOSIT);
    let rpc = ScriptedRpc::parked_receipt().answering_calls([closing.abi_encode().into()]);
    let svc = scripted_service(&rpc, refusing_writes(Some(&row)), owner);

    let stepped =
        tokio::time::timeout(SETTLE_TEST_BOUND, svc.recover_pool(U256::from(ROW_DEPOSIT))).await;
    assert_eq!(rpc.sent_nonces(), Vec::<u64>::new());
    let err = stepped
        .expect("the step ends")
        .expect_err("the store refuses the write");
    assert!(format!("{err:#}").contains("disk full"), "{err:#}");
    assert!(err.downcast_ref::<OpenReported>().is_some(), "{err:#}");
}

/// A `topUp` needs the pool's state first: a read that never answers and a
/// pool of another owner each send nothing and leave the row as it is.
#[tokio::test(start_paused = true)]
async fn a_pool_that_does_not_read_gets_no_top_up() {
    use decdn_incentive::test_rpc::ScriptedRpc;

    let owner = Address::repeat_byte(1);
    for (case, calls) in [
        ("no answer", vec![]),
        (
            "another owner",
            vec![pool_holding(Address::repeat_byte(9), 50_000_000, 0)],
        ),
    ] {
        let store = store_tracking(owner, TOPPED);
        let rpc = ScriptedRpc::parked_receipt().answering_calls(calls);
        let svc = scripted_service(&rpc, Arc::clone(&store), owner);
        let stepped =
            tokio::time::timeout(SETTLE_TEST_BOUND, svc.recover_pool(U256::from(ROW_DEPOSIT)))
                .await;
        assert_eq!(sent_top_ups(&rpc), Vec::<u64>::new(), "{case}");
        let err = stepped.expect(case).expect_err(case);
        assert!(err.downcast_ref::<PoolNotOpen>().is_none(), "{err:#}");
        assert_eq!(
            row_deposit(&store, owner),
            Some(U256::from(ROW_DEPOSIT)),
            "{case}"
        );
        assert!(svc.topup_in_flight.lock().unwrap().is_none(), "{case}");
    }
}

/// A deposit the chain holds and the row does not (a `topUp` that mined and
/// was not credited) is credited once. It covers the recovery step's
/// shortfall, so the step sends nothing and funds the fill with it.
#[tokio::test(start_paused = true)]
async fn an_uncredited_deposit_funds_the_step_without_a_top_up() {
    use decdn_incentive::test_rpc::ScriptedRpc;

    let owner = Address::repeat_byte(1);
    let store = store_tracking(owner, TOPPED);
    let on_chain = ROW_DEPOSIT + ROW_SPEND;
    let rpc = ScriptedRpc::parked_receipt().answering_calls([pool_holding(owner, on_chain, 0)]);
    let svc = scripted_service(&rpc, Arc::clone(&store), owner);

    let stepped =
        tokio::time::timeout(SETTLE_TEST_BOUND, svc.recover_pool(U256::from(ROW_DEPOSIT))).await;
    assert_eq!(sent_top_ups(&rpc), Vec::<u64>::new());
    assert_eq!(
        stepped.expect("the step ends").expect("the deposit counts"),
        Recovery::ToppedUp(U256::from(on_chain))
    );
    assert_eq!(row_deposit(&store, owner), Some(U256::from(on_chain)));
    assert_eq!(counter(&svc.metrics, "decdn_buyer_topup_ok_total"), 0);
    assert_eq!(counter(&svc.metrics, "decdn_buyer_topup_failure_total"), 0);
}

/// An uncredited deposit that covers part of the shortfall lowers the `topUp`
/// to the rest, sized with what the chain says the pool paid out. The caller
/// gets both parts as added, and the row counts each once.
#[tokio::test(start_paused = true)]
async fn an_uncredited_deposit_lowers_the_top_up_to_the_rest() {
    use decdn_incentive::test_rpc::{SCRIPTED_TX, ScriptedRpc};

    const UNCREDITED: u64 = 4_000_000;
    /// More than [`ROW_SPEND`]: a lane whose pull has not recorded it yet.
    const REDEEMED: u64 = 9_500_000;
    const REST: u64 = 10_000_000 - (ROW_DEPOSIT + UNCREDITED - REDEEMED);

    let owner = Address::repeat_byte(1);
    let store = store_tracking(owner, TOPPED);
    let receipt = topped_up_receipt_from(DEPLOYMENT.payment_pool, SCRIPTED_TX, owner, REST, true);
    let rpc = ScriptedRpc::mined(*receipt).answering_calls([pool_holding(
        owner,
        ROW_DEPOSIT + UNCREDITED,
        REDEEMED,
    )]);
    let svc = scripted_service(&rpc, Arc::clone(&store), owner);

    let landed = tokio::time::timeout(SETTLE_TEST_BOUND, svc.top_up_pool())
        .await
        .expect("the topUp ends")
        .expect("the topUp lands");
    assert_eq!(sent_top_ups(&rpc), vec![REST]);
    assert_eq!(
        landed,
        TopUpLanded {
            new_deposit: U256::from(ROW_DEPOSIT + UNCREDITED + REST),
            added: U256::from(UNCREDITED + REST),
            sent: true,
        }
    );
    let row = store.get_by_owner(DEPLOYMENT, owner).unwrap().unwrap();
    assert_eq!(row.deposit, landed.new_deposit, "each part counts once");
    assert_eq!(
        row.pool_spend(),
        U256::from(ROW_SPEND),
        "the chain's payout sizes the topUp and is not stored"
    );
}

/// A funding task that finds its pool full adds nothing: it sends nothing,
/// credits nothing and frees the slot.
#[tokio::test(start_paused = true)]
async fn a_top_up_whose_shortfall_is_gone_sends_nothing() {
    use decdn_incentive::test_rpc::ScriptedRpc;

    let owner = Address::repeat_byte(1);
    for funder in [TopUpFunder::Refill, TopUpFunder::Recovery] {
        let store = store_with(&row_with_spend(owner, TOPPED, 0));
        let rpc =
            ScriptedRpc::parked_receipt().answering_calls([pool_holding(owner, ROW_DEPOSIT, 0)]);
        let svc = scripted_service(&rpc, Arc::clone(&store), owner);
        let (shared, claim) = svc.join_or_spawn_topup(TOPPED, funder).unwrap();
        assert_eq!(claim, TopUpClaim::Spawned);
        let landed = tokio::time::timeout(SETTLE_TEST_BOUND, shared).await;
        assert_eq!(sent_top_ups(&rpc), Vec::<u64>::new(), "{funder:?}");
        assert_eq!(
            landed.expect("the task ends").expect("nothing failed"),
            TopUpLanded {
                new_deposit: U256::from(ROW_DEPOSIT),
                added: U256::ZERO,
                sent: false,
            },
            "{funder:?}"
        );
        assert_eq!(row_deposit(&store, owner), Some(U256::from(ROW_DEPOSIT)));
        assert!(svc.topup_in_flight.lock().unwrap().is_none(), "{funder:?}");
    }
}

/// A `topUp` that lost its nonce reads the pool again before the fresh one: a
/// deposit that shows up in between is credited once, and nothing more is sent.
#[tokio::test(start_paused = true)]
async fn a_lost_nonce_reads_the_pool_again_before_a_fresh_top_up() {
    let owner = Address::repeat_byte(1);
    let store = store_tracking(owner, TOPPED);
    let asserter = script(vec![
        deposit_reply(owner, ROW_DEPOSIT),
        Reply::Nonce(5),
        Reply::NonceTooLow,
        Reply::Block(100),
        Reply::Nonce(6),
        deposit_reply(owner, ROW_DEPOSIT),
        // The read before the fresh `topUp`.
        deposit_reply(owner, ROW_DEPOSIT + ROW_SPEND),
    ]);
    let svc = mocked_service_on(
        bare_pool_contract(asserter.clone()),
        Arc::clone(&store),
        signer(),
        owner,
    );
    let (shared, _) = svc
        .join_or_spawn_topup(TOPPED, TopUpFunder::Recovery)
        .unwrap();
    let landed = tokio::time::timeout(SETTLE_TEST_BOUND, shared)
        .await
        .expect("no fresh topUp waits on the chain")
        .unwrap();
    assert_eq!(
        landed,
        TopUpLanded {
            new_deposit: U256::from(ROW_DEPOSIT + ROW_SPEND),
            added: U256::from(ROW_SPEND),
            sent: false,
        }
    );
    assert!(asserter.read_q().is_empty(), "every scripted read was made");
    assert_eq!(row_deposit(&store, owner), Some(landed.new_deposit));
}

/// From a fifth of the working deposit on, a step tops the whole shortfall up.
/// An overdrawn pool lacks its overdraft on top of the working deposit.
#[tokio::test(start_paused = true)]
async fn a_shortfall_from_a_fifth_on_is_topped_up_whole() {
    use decdn_incentive::test_rpc::{SCRIPTED_TX, ScriptedRpc};

    let owner = Address::repeat_byte(1);
    for spent in [2_000_000, ROW_DEPOSIT, ROW_DEPOSIT + 500_000] {
        let store = store_with(&row_with_spend(owner, TOPPED, spent));
        let receipt =
            topped_up_receipt_from(DEPLOYMENT.payment_pool, SCRIPTED_TX, owner, spent, true);
        let rpc =
            ScriptedRpc::mined(*receipt).answering_calls([pool_holding(owner, ROW_DEPOSIT, 0)]);
        let svc = scripted_service(&rpc, Arc::clone(&store), owner);
        let stepped =
            tokio::time::timeout(SETTLE_TEST_BOUND, svc.recover_pool(U256::from(ROW_DEPOSIT)))
                .await
                .expect("the step ends")
                .expect("the topUp lands");
        assert_eq!(sent_top_ups(&rpc), vec![spent]);
        let deposit = U256::from(ROW_DEPOSIT + spent);
        assert_eq!(stepped, Recovery::ToppedUp(deposit));
        assert_eq!(row_deposit(&store, owner), Some(deposit));
    }
}

/// A closing pool is replaced at any shortfall, one below the minimum
/// included.
#[tokio::test(start_paused = true)]
async fn a_closing_pool_with_a_small_shortfall_is_replaced() {
    let owner = Address::repeat_byte(1);
    let opened = PoolId::repeat_byte(0x6B);
    let asserter = script(vec![pool_reply(owner, PaymentPool::Status::Closing)]);
    let svc = mocked_service_on(
        bare_pool_contract(asserter.clone()),
        store_with(&row_with_spend(owner, TOPPED, 1)),
        signer(),
        owner,
    );
    script_replacement(&svc, owner, opened);

    let stepped =
        tokio::time::timeout(SETTLE_TEST_BOUND, svc.recover_pool(U256::from(ROW_DEPOSIT)))
            .await
            .expect("the step ends")
            .expect("the step joins the replacement open");
    assert_eq!(
        stepped,
        Recovery::Replaced(PoolReplaced {
            closed: TOPPED,
            opened,
        })
    );
    assert!(asserter.read_q().is_empty(), "the read ran");
}

// ---- a recovery step decides from the chain's spend --------------------

/// Run one funding recovery step on `svc` at the deposit its row holds.
async fn step<P: Provider + Clone + 'static>(svc: &BuyerPoolService<P>) -> Result<Recovery> {
    let seen = svc.pool_deposit().expect("a pool is tracked");
    tokio::time::timeout(SETTLE_TEST_BOUND, svc.recover_pool(seen))
        .await
        .expect("the step ends")
}

/// A mined `topUp` receipt that credits `amount` to `owner`'s pool.
fn scripted_top_up(owner: Address, amount: u64) -> alloy::rpc::types::TransactionReceipt {
    *topped_up_receipt_from(
        DEPLOYMENT.payment_pool,
        decdn_incentive::test_rpc::SCRIPTED_TX,
        owner,
        amount,
        true,
    )
}

/// A row that missed its lanes' last progress writes knows less spend than the
/// chain paid out. The step counts what the chain paid out before it decides,
/// so it sends the whole shortfall: also when the row's own shortfall is below
/// the minimum, and also when it is above it and smaller than the real one.
#[tokio::test(start_paused = true)]
async fn a_recovery_counts_what_the_chain_paid_out() {
    use decdn_incentive::test_rpc::ScriptedRpc;

    let owner = Address::repeat_byte(1);
    for (deposit, row_spend, redeemed, sent) in [
        (ROW_DEPOSIT, 1_500_000, 9_200_000, 9_200_000),
        (1_250_000, 250_000, 1_250_000, 10_000_000),
    ] {
        let mut row = row_with_spend(owner, TOPPED, row_spend);
        row.deposit = U256::from(deposit);
        let store = store_with(&row);
        let rpc = ScriptedRpc::mined(scripted_top_up(owner, sent))
            .answering_calls([pool_holding(owner, deposit, redeemed)]);
        let svc = scripted_service(&rpc, Arc::clone(&store), owner);

        let stepped =
            tokio::time::timeout(SETTLE_TEST_BOUND, svc.recover_pool(U256::from(deposit))).await;
        assert_eq!(sent_top_ups(&rpc), vec![sent], "deposit {deposit}");
        assert_eq!(
            stepped.expect("the step ends").expect("the topUp lands"),
            Recovery::ToppedUp(U256::from(deposit + sent))
        );
        let row = store.get_by_owner(DEPLOYMENT, owner).unwrap().unwrap();
        assert_eq!(row.deposit, U256::from(deposit + sent));
        assert_eq!(
            row.pool_spend(),
            U256::from(row_spend),
            "the chain's payout is not stored"
        );
    }
}

/// A shortfall below a fifth of the working deposit, with the chain's payout
/// counted, sends nothing: the step settles at the deposit the pool holds.
#[tokio::test(start_paused = true)]
async fn a_shortfall_below_a_fifth_on_chain_sends_nothing() {
    use decdn_incentive::test_rpc::ScriptedRpc;

    let owner = Address::repeat_byte(1);
    let rpc = ScriptedRpc::parked_receipt().answering_calls([pool_holding(
        owner,
        ROW_DEPOSIT,
        1_999_999,
    )]);
    let svc = scripted_service(
        &rpc,
        store_with(&row_with_spend(owner, TOPPED, 1_500_000)),
        owner,
    );
    let stepped =
        tokio::time::timeout(SETTLE_TEST_BOUND, svc.recover_pool(U256::from(ROW_DEPOSIT))).await;
    assert_eq!(sent_top_ups(&rpc), Vec::<u64>::new());
    assert!(rpc.calls_drained(), "the step read the pool");
    assert_eq!(
        stepped.expect("the step ends").expect("the pool is open"),
        Recovery::ToppedUp(U256::from(ROW_DEPOSIT))
    );
    assert!(svc.topup_in_flight.lock().unwrap().is_none());
}

/// A mocked service for `owner` whose row spent `spent`, with the
/// [`Asserter`](alloy::providers::mock::Asserter) that answers it `replies`.
fn step_service(
    owner: Address,
    spent: u64,
    replies: Vec<Reply>,
) -> (
    BuyerPoolService<impl Provider + Clone + 'static>,
    alloy::providers::mock::Asserter,
) {
    let asserter = script(replies);
    let svc = mocked_service_on(
        bare_pool_contract(asserter.clone()),
        store_with(&row_with_spend(owner, TOPPED, spent)),
        signer(),
        owner,
    );
    (svc, asserter)
}

/// One failed read is asked again, and the answer decides the step: a deposit
/// the row missed is credited, also when the row alone needs nothing.
#[tokio::test(start_paused = true)]
async fn a_failed_pool_read_is_made_again() {
    let owner = Address::repeat_byte(1);
    for spent in [0, ROW_SPEND] {
        let on_chain = ROW_DEPOSIT + ROW_SPEND;
        let replies = vec![Reply::Fault, deposit_reply(owner, on_chain)];
        let (svc, asserter) = step_service(owner, spent, replies);
        assert_eq!(
            step(&svc).await.expect("the second read answers"),
            Recovery::ToppedUp(U256::from(on_chain)),
            "spent {spent}"
        );
        assert!(asserter.read_q().is_empty(), "two reads");
        assert_eq!(row_deposit(&svc.store, owner), Some(U256::from(on_chain)));
    }
}

/// Two failed reads send nothing. When the row shows less than the smallest
/// recovery top-up missing, the step settles at the row's deposit, so the fill
/// asks the upstreams again. When the row shows more missing, the step fails.
#[tokio::test(start_paused = true)]
async fn a_pool_that_reads_twice_in_vain_settles_only_without_a_shortfall() {
    let owner = Address::repeat_byte(1);
    for (spent, settles) in [(0, true), (1_999_999, true), (2_000_000, false)] {
        let (svc, asserter) = step_service(owner, spent, vec![Reply::Fault, Reply::Fault]);
        let stepped = step(&svc).await;
        assert!(asserter.read_q().is_empty(), "spent {spent}: two reads");
        if settles {
            assert_eq!(
                stepped.expect("the row needs nothing"),
                Recovery::ToppedUp(U256::from(ROW_DEPOSIT)),
                "spent {spent}"
            );
        } else {
            let err = stepped.expect_err("the row lacks a top-up");
            assert!(format!("{err:#}").contains("read the pool"), "{err:#}");
            assert!(err.downcast_ref::<PoolNotOpen>().is_none(), "{err:#}");
        }
        assert_eq!(
            counter(&svc.metrics, "decdn_buyer_topup_failure_total"),
            u64::from(!settles)
        );
        assert_eq!(
            row_deposit(&svc.store, owner),
            Some(U256::from(ROW_DEPOSIT))
        );
        assert!(svc.topup_in_flight.lock().unwrap().is_none());
    }
}

/// A read that shows less than the row holds lags. The row sizes the step: it
/// sends no more than the row lacks, and nothing when the row lacks nothing. The
/// row's deposit never goes down.
#[tokio::test(start_paused = true)]
async fn a_read_below_the_row_leaves_the_row_and_the_top_up() {
    use decdn_incentive::test_rpc::ScriptedRpc;

    let owner = Address::repeat_byte(1);
    for (spent, sent) in [(ROW_SPEND, vec![ROW_SPEND]), (1, vec![])] {
        let store = store_with(&row_with_spend(owner, TOPPED, spent));
        let rpc = ScriptedRpc::mined(scripted_top_up(owner, ROW_SPEND))
            .answering_calls([pool_holding(owner, ROW_DEPOSIT - 4_000_000, 0)]);
        let svc = scripted_service(&rpc, Arc::clone(&store), owner);
        let deposit = U256::from(ROW_DEPOSIT + sent.iter().sum::<u64>());
        assert_eq!(
            step(&svc).await.expect("the pool is open"),
            Recovery::ToppedUp(deposit),
            "spent {spent}"
        );
        assert_eq!(sent_top_ups(&rpc), sent, "spent {spent}");
        assert_eq!(row_deposit(&store, owner), Some(deposit), "spent {spent}");
    }
}

/// A zero working deposit turns the node's funding off: a step on an overdrawn
/// pool sends nothing and says that it cannot fund.
#[tokio::test(start_paused = true)]
async fn a_zero_working_deposit_funds_nothing() {
    use decdn_incentive::test_rpc::ScriptedRpc;

    const OVERDRAFT: u64 = 500_000;

    let owner = Address::repeat_byte(1);
    let rpc = ScriptedRpc::mined(scripted_top_up(owner, OVERDRAFT))
        .answering_calls([pool_holding(owner, ROW_DEPOSIT, 0)]);
    let store = store_with(&row_with_spend(owner, TOPPED, ROW_DEPOSIT + OVERDRAFT));
    let mut svc = scripted_service(&rpc, store, owner);
    svc.working_deposit = U256::ZERO;
    let stepped = step(&svc).await;
    assert_eq!(sent_top_ups(&rpc), Vec::<u64>::new());
    assert_eq!(
        stepped.expect("the step sends nothing"),
        Recovery::Unavailable
    );
}

/// A `getPool` that never answers counts as a failed read once its bound
/// passes: the step reads again, and the answer decides.
#[tokio::test(start_paused = true)]
async fn a_pool_read_that_hangs_is_made_again() {
    use decdn_incentive::test_rpc::ScriptedRpc;

    let owner = Address::repeat_byte(1);
    let on_chain = ROW_DEPOSIT + ROW_SPEND;
    let rpc = ScriptedRpc::parked_receipt();
    let svc = scripted_service(&rpc, store_tracking(owner, TOPPED), owner);
    let started = tokio::time::Instant::now();
    let (stepped, ()) = tokio::join!(step(&svc), async {
        tokio::time::sleep(TOPUP_POOL_READ_TIMEOUT / 2).await;
        rpc.answer_calls([pool_holding(owner, on_chain, 0)]);
    });
    assert_eq!(
        stepped.expect("the second read answers"),
        Recovery::ToppedUp(U256::from(on_chain))
    );
    assert_eq!(started.elapsed(), TOPUP_POOL_READ_TIMEOUT, "one bound");
    assert!(rpc.calls_drained(), "the pool was read again");
    assert_eq!(sent_top_ups(&rpc), Vec::<u64>::new());
}

/// Two reads that hang settle the step like two that fail, when the row shows
/// no shortfall.
#[tokio::test(start_paused = true)]
async fn a_pool_whose_reads_hang_settles_without_a_shortfall() {
    use decdn_incentive::test_rpc::ScriptedRpc;

    let owner = Address::repeat_byte(1);
    let rpc = ScriptedRpc::parked_receipt();
    let store = store_with(&row_with_spend(owner, TOPPED, 1_999_999));
    let svc = scripted_service(&rpc, store, owner);
    let started = tokio::time::Instant::now();
    assert_eq!(
        step(&svc).await.expect("the row needs nothing"),
        Recovery::ToppedUp(U256::from(ROW_DEPOSIT))
    );
    assert_eq!(started.elapsed(), TOPUP_POOL_READ_TIMEOUT * 2, "two reads");
    assert_eq!(rpc.sent_inputs().len(), 0);
    assert!(svc.topup_in_flight.lock().unwrap().is_none());
}

/// Once the chain showed a shortfall, the row alone cannot settle the step: a
/// pool that stops reading before the fresh `topUp` fails it.
#[tokio::test(start_paused = true)]
async fn a_shortfall_the_chain_showed_is_not_settled_from_the_row() {
    let owner = Address::repeat_byte(1);
    let (svc, asserter) = step_service(
        owner,
        0,
        vec![
            Reply::Call(pool_holding(owner, ROW_DEPOSIT, ROW_SPEND)),
            Reply::Nonce(5),
            Reply::NonceTooLow,
            Reply::Block(100),
            Reply::Nonce(6),
            deposit_reply(owner, ROW_DEPOSIT),
            // The two reads before the fresh `topUp`.
            Reply::Fault,
            Reply::Fault,
        ],
    );
    let err = step(&svc).await.expect_err("the pool no longer reads");
    assert!(format!("{err:#}").contains("read the pool"), "{err:#}");
    assert!(asserter.read_q().is_empty(), "every scripted read was made");
}

/// A refill sizes its `topUp` from the chain's payout too, so it restores the
/// whole working deposit when the row knows less spend.
#[tokio::test(start_paused = true)]
async fn a_refill_restores_what_the_chain_paid_out() {
    use decdn_incentive::test_rpc::ScriptedRpc;

    const REDEEMED: u64 = 9_500_000;

    let owner = Address::repeat_byte(1);
    let row = row_with_spend(owner, TOPPED, ROW_SPEND);
    let store = store_with(&row);
    let rpc = ScriptedRpc::mined(scripted_top_up(owner, REDEEMED)).answering_calls([pool_holding(
        owner,
        ROW_DEPOSIT,
        REDEEMED,
    )]);
    let svc = scripted_service(&rpc, Arc::clone(&store), owner);
    svc.spawn_refill_if_low(&row);
    finish_top_up(&svc).await;
    assert_eq!(sent_top_ups(&rpc), vec![REDEEMED]);
    assert_eq!(
        row_deposit(&store, owner),
        Some(U256::from(ROW_DEPOSIT + REDEEMED))
    );
}

/// A refill in flight that finds the pool above its low-water mark adds
/// nothing. The step that waited on it then runs its own, and sends what the
/// pool lacks.
#[tokio::test(start_paused = true)]
async fn a_recovery_runs_its_own_step_after_a_refill_that_added_nothing() {
    use decdn_incentive::test_rpc::ScriptedRpc;

    const SPENT: u64 = 7_000_000;

    let owner = Address::repeat_byte(1);
    let pool = pool_holding(owner, ROW_DEPOSIT, 0);
    let rpc =
        ScriptedRpc::mined(scripted_top_up(owner, SPENT)).answering_calls([pool.clone(), pool]);
    let svc = scripted_service(
        &rpc,
        store_with(&row_with_spend(owner, TOPPED, SPENT)),
        owner,
    );
    // The refill was decided on a row that read lower.
    svc.spawn_refill_if_low(&row_with_spend(owner, TOPPED, ROW_SPEND));
    assert!(svc.topup_in_flight.lock().unwrap().is_some());

    let stepped =
        tokio::time::timeout(SETTLE_TEST_BOUND, svc.recover_pool(U256::from(ROW_DEPOSIT))).await;
    assert_eq!(sent_top_ups(&rpc), vec![SPENT]);
    assert_eq!(
        stepped.expect("the step ends").expect("the topUp lands"),
        Recovery::ToppedUp(U256::from(ROW_DEPOSIT + SPENT))
    );
    assert!(rpc.calls_drained(), "each task read the pool");
}

/// A refill in flight that only credits a small deposit the row had missed
/// leaves the pool short. The step that waited on it sends the rest.
#[tokio::test(start_paused = true)]
async fn a_recovery_runs_its_own_step_after_a_refill_that_only_credited() {
    use decdn_incentive::test_rpc::ScriptedRpc;

    const MISSED: u64 = 1_500_000;
    const REST: u64 = ROW_SPEND - MISSED;

    let owner = Address::repeat_byte(1);
    let store = store_tracking(owner, TOPPED);
    let pool = pool_holding(owner, ROW_DEPOSIT + MISSED, 0);
    let rpc =
        ScriptedRpc::mined(scripted_top_up(owner, REST)).answering_calls([pool.clone(), pool]);
    let svc = scripted_service(&rpc, Arc::clone(&store), owner);
    svc.spawn_refill_if_low(&row_with_spend(owner, TOPPED, ROW_SPEND));
    assert!(svc.topup_in_flight.lock().unwrap().is_some());

    let stepped =
        tokio::time::timeout(SETTLE_TEST_BOUND, svc.recover_pool(U256::from(ROW_DEPOSIT))).await;
    assert_eq!(sent_top_ups(&rpc), vec![REST]);
    let deposit = U256::from(ROW_DEPOSIT + ROW_SPEND);
    assert_eq!(
        stepped.expect("the step ends").expect("the topUp lands"),
        Recovery::ToppedUp(deposit)
    );
    assert_eq!(row_deposit(&store, owner), Some(deposit));
}

/// Fills that wait on a refill that added nothing share one recovery after it,
/// and all settle on a pool that needs nothing.
#[tokio::test(start_paused = true)]
async fn waiters_on_an_empty_refill_share_one_recovery() {
    let owner = Address::repeat_byte(1);
    let replies = (0..5).map(|_| deposit_reply(owner, ROW_DEPOSIT)).collect();
    let (svc, asserter) = step_service(owner, 1_000_000, replies);
    // The refill was decided on a row that read lower.
    svc.spawn_refill_if_low(&row_with_spend(owner, TOPPED, ROW_SPEND));
    assert!(svc.topup_in_flight.lock().unwrap().is_some());

    let steps = futures_util::future::join_all((0..4).map(|_| step(&svc))).await;
    for stepped in steps {
        assert_eq!(
            stepped.expect("the pool is healthy"),
            Recovery::ToppedUp(U256::from(ROW_DEPOSIT))
        );
    }
    assert_eq!(asserter.read_q().len(), 3, "one refill and one recovery");
}

/// Script `svc`'s open slot with an open that records `opened` as the current
/// pool, so a step that replaces its pool joins it.
fn script_replacement<P: Provider + Clone + 'static>(
    svc: &BuyerPoolService<P>,
    owner: Address,
    opened: PoolId,
) {
    let store = Arc::clone(&svc.store);
    let replacement: BoxFuture<'static, OpenOutcome> = Box::pin(async move {
        store
            .record(&row_with_spend(owner, opened, 0))
            .map_err(|err| Arc::new(anyhow::Error::new(err)))
    });
    *svc.open_in_flight.lock().unwrap() = Some(replacement.shared());
}

/// A pool this process has not confirmed and the chain holds no record of is
/// replaced, at any shortfall, once a second read after a short wait finds no
/// record either.
#[tokio::test(start_paused = true)]
async fn a_pool_with_no_record_is_replaced_after_a_second_read() {
    use decdn_incentive::test_rpc::ScriptedRpc;

    let owner = Address::repeat_byte(1);
    let opened = PoolId::repeat_byte(0x6B);
    for spent in [1, ROW_SPEND] {
        let absent = pool_holding(Address::ZERO, 0, 0);
        let rpc = ScriptedRpc::parked_receipt().answering_calls([absent.clone(), absent]);
        let svc = scripted_service(
            &rpc,
            store_with(&row_with_spend(owner, TOPPED, spent)),
            owner,
        );
        script_replacement(&svc, owner, opened);

        let started = tokio::time::Instant::now();
        let stepped =
            tokio::time::timeout(SETTLE_TEST_BOUND, svc.recover_pool(U256::from(ROW_DEPOSIT)))
                .await;
        assert_eq!(
            stepped
                .expect("the step ends")
                .expect("the step joins the replacement open"),
            Recovery::Replaced(PoolReplaced {
                closed: TOPPED,
                opened,
            }),
            "spent {spent}"
        );
        assert_eq!(started.elapsed(), Duration::from_secs(3), "one wait");
        assert!(rpc.calls_drained(), "the pool was read twice");
        assert_eq!(sent_top_ups(&rpc), Vec::<u64>::new());
    }
}

/// One read that shows no record proves nothing when the second read fails: the
/// step fails, and no pool is opened in place of one that may be live.
#[tokio::test(start_paused = true)]
async fn a_missing_record_with_no_second_read_replaces_nothing() {
    let owner = Address::repeat_byte(1);
    let replies = vec![
        Reply::Call(pool_holding(Address::ZERO, 0, 0)),
        // The second read, and its one retry.
        Reply::Fault,
        Reply::Fault,
    ];
    let (svc, asserter) = step_service(owner, ROW_SPEND, replies);
    script_replacement(&svc, owner, PoolId::repeat_byte(0x6B));
    let err = step(&svc).await.expect_err("nothing is known of the pool");
    assert!(err.downcast_ref::<PoolNotOpen>().is_none(), "{err:#}");
    assert!(asserter.read_q().is_empty(), "every read was made");
    let row = svc.store.get_by_owner(DEPLOYMENT, owner).unwrap();
    assert_eq!(row, Some(row_with_spend(owner, TOPPED, ROW_SPEND)));
}

/// Assert that a recovery step on `svc` fails when the chain twice shows no
/// record of its pool, and replaces nothing: the row stays.
async fn assert_step_keeps_the_pool<P: Provider + Clone + 'static>(
    svc: &BuyerPoolService<P>,
    owner: Address,
    case: &str,
) {
    let row = svc.store.get_by_owner(DEPLOYMENT, owner).unwrap().unwrap();
    script_replacement(svc, owner, PoolId::repeat_byte(0x6B));
    let err = step(svc).await.expect_err(case);
    assert!(
        err.downcast_ref::<PoolNotOpen>().is_none(),
        "{case}: {err:#}"
    );
    assert!(format!("{err:#}").contains("no record"), "{case}: {err:#}");
    let after = svc.store.get_by_owner(DEPLOYMENT, owner).unwrap().unwrap();
    assert_eq!(after.pool_id, row.pool_id, "{case}");
    assert_eq!(after.deposit, row.deposit, "{case}");
    assert!(svc.topup_in_flight.lock().unwrap().is_none(), "{case}");
}

/// A pool this process opened is not replaced when the chain shows no record
/// of it: the RPC lags. The step sends nothing and opens nothing.
#[tokio::test(start_paused = true)]
async fn a_pool_this_process_opened_is_not_replaced() {
    use decdn_incentive::test_rpc::{SCRIPTED_TX, ScriptedRpc};

    let owner = Address::repeat_byte(1);
    for spent in [1, ROW_SPEND] {
        let receipt = opened_receipt(SCRIPTED_TX, TOPPED, owner, ROW_DEPOSIT, true);
        let absent = pool_holding(Address::ZERO, 0, 0);
        let rpc = ScriptedRpc::mined(*receipt).answering_calls([absent.clone(), absent]);
        let store: Arc<dyn BuyerPoolStore> = Arc::new(MemoryBuyerPoolStore::new());
        let svc = scripted_service(&rpc, Arc::clone(&store), owner);
        svc.join_or_spawn_open(None).await.expect("the open lands");
        assert_eq!(svc.pool_deposit(), Some(U256::from(ROW_DEPOSIT)));
        store.record(&row_with_spend(owner, TOPPED, spent)).unwrap();

        assert_step_keeps_the_pool(&svc, owner, "opened").await;
        assert!(rpc.calls_drained(), "the pool was read twice");
        assert_eq!(rpc.sent_inputs().len(), 1, "only the first openPool");
    }
}

/// A pool that read as this node's own once is not replaced when a later step
/// finds no record of it.
#[tokio::test(start_paused = true)]
async fn a_pool_the_chain_once_showed_is_not_replaced() {
    let owner = Address::repeat_byte(1);
    let absent = || Reply::Call(pool_holding(Address::ZERO, 0, 0));
    let replies = vec![deposit_reply(owner, ROW_DEPOSIT), absent(), absent()];
    let (svc, asserter) = step_service(owner, 1, replies);
    step(&svc).await.expect("the pool needs nothing");
    assert_step_keeps_the_pool(&svc, owner, "read").await;
    assert!(asserter.read_q().is_empty(), "the pool was read twice more");
}

/// A service over `owner`'s pool, which reads open and lacks [`ROW_SPEND`], and
/// whose `topUp` reverts `PoolNotOpen`. `then` answers the reads after it.
fn refused_top_up(
    owner: Address,
    then: Vec<alloy::primitives::Bytes>,
) -> (
    BuyerPoolService<impl Provider + Clone + 'static>,
    decdn_incentive::test_rpc::ScriptedRpc,
) {
    let mut calls = vec![pool_holding(owner, ROW_DEPOSIT, 0)];
    calls.extend(then);
    let rpc = decdn_incentive::test_rpc::ScriptedRpc::parked_receipt()
        .erroring_sends([Some(revert_payload(POOL_NOT_OPEN))])
        .answering_calls(calls);
    let svc = scripted_service(&rpc, store_tracking(owner, TOPPED), owner);
    (svc, rpc)
}

/// A `topUp` reverts `PoolNotOpen` also on an RPC that lags behind the pool's
/// opening, so the revert alone replaces no pool. The step reads the pool
/// again. Unless that read shows the pool closed, the step fails, sends nothing
/// more and opens nothing.
#[tokio::test(start_paused = true)]
async fn a_refused_top_up_replaces_no_pool_the_chain_does_not_show_closed() {
    let owner = Address::repeat_byte(1);
    let absent = pool_holding(Address::ZERO, 0, 0);
    for (then, says, reads) in [
        (
            vec![pool_holding(owner, ROW_DEPOSIT, 0)],
            "shows the pool open",
            Duration::ZERO,
        ),
        (
            vec![absent.clone(), absent],
            "no record",
            UNKNOWN_POOL_REREAD,
        ),
        (Vec::new(), "read the pool", TOPUP_POOL_READ_TIMEOUT * 2),
    ] {
        let (svc, rpc) = refused_top_up(owner, then);
        let started = tokio::time::Instant::now();
        let stepped = step(&svc).await;
        assert!(rpc.sent_inputs().is_empty(), "{says}: no transaction");
        let err = stepped.expect_err(says);
        assert_eq!(started.elapsed(), reads, "{says}");
        assert!(err.downcast_ref::<PoolNotOpen>().is_none(), "{err:#}");
        assert!(format!("{err:#}").contains(says), "{err:#}");
        assert!(rpc.calls_drained(), "{says}: the pool was read again");
        let row = svc.store.get_by_owner(DEPLOYMENT, owner).unwrap();
        assert_eq!(row, Some(row_with_spend(owner, TOPPED, ROW_SPEND)));
        assert!(svc.topup_in_flight.lock().unwrap().is_none(), "{says}");
        assert!(svc.open_in_flight.lock().unwrap().is_none(), "{says}");
        assert_eq!(
            counter(&svc.metrics, "decdn_buyer_topup_failure_total"),
            1,
            "{says}"
        );
    }
}

/// A pool that closes between the read and the `topUp` is replaced: the read
/// after the revert shows it closing.
#[tokio::test(start_paused = true)]
async fn a_pool_that_closes_before_its_top_up_is_replaced() {
    use alloy::sol_types::SolValue;

    let owner = Address::repeat_byte(1);
    let opened = PoolId::repeat_byte(0x6B);
    for status in [PaymentPool::Status::Closing, PaymentPool::Status::Closed] {
        let closed = onchain_pool(owner, status, ROW_DEPOSIT).abi_encode();
        let (svc, rpc) = refused_top_up(owner, vec![closed.into()]);
        script_replacement(&svc, owner, opened);
        assert_eq!(
            step(&svc).await.expect("the step joins the replacement"),
            Recovery::Replaced(PoolReplaced {
                closed: TOPPED,
                opened,
            })
        );
        assert!(rpc.calls_drained(), "the pool was read again");
        assert!(rpc.sent_inputs().is_empty(), "no topUp was sent again");
    }
}

/// The reclaim sweep reads the tracked pool too, and remembers it only when it
/// reads as this node's own.
#[tokio::test]
async fn the_reclaim_sweep_remembers_its_own_pool() {
    let owner = Address::repeat_byte(1);
    for (chain_owner, known) in [
        (owner, true),
        (Address::repeat_byte(9), false),
        (Address::ZERO, false),
    ] {
        let replies = vec![deposit_reply(chain_owner, ROW_DEPOSIT)];
        let (svc, _asserter) = step_service(owner, 0, replies);
        svc.sweep_reclaimable_once().await;
        assert_eq!(svc.live_pools.saw(TOPPED), known, "{chain_owner}");
    }
}

/// The pool the bootstrap adopts, and the tracked one it finds open, are known
/// to the process. A tracked pool it could not read is not, until the
/// background sweep the bootstrap starts reads it.
#[tokio::test(start_paused = true)]
async fn bootstrap_remembers_the_pool_it_uses() {
    use alloy::sol_types::SolValue;
    use decdn_incentive::test_rpc::ScriptedRpc;

    let owner = Address::repeat_byte(1);
    let listed: alloy::primitives::Bytes = vec![TOPPED].abi_encode().into();
    let unlisted: alloy::primitives::Bytes = Vec::new().into();
    for (case, tracked, ids, known) in [
        ("adopted", false, listed.clone(), true),
        ("kept", true, listed, true),
        ("unreadable", true, unlisted, false),
    ] {
        let store: Arc<dyn BuyerPoolStore> = if tracked {
            store_tracking(owner, TOPPED)
        } else {
            Arc::new(MemoryBuyerPoolStore::new())
        };
        let mut calls = vec![Address::repeat_byte(2).abi_encode().into(), ids];
        if known {
            calls.push(pool_holding(owner, ROW_DEPOSIT, 0));
        }
        calls.push(U256::ZERO.abi_encode().into());
        let rpc = ScriptedRpc::parked_receipt().answering_calls(calls);
        let svc = BuyerPoolService::bootstrap(
            rpc.clone().provider(),
            DEPLOYMENT,
            owner,
            store,
            signer(),
            U256::from(10_000_000u64),
            false,
            metrics(),
            Arc::new(BuyerWallet::new(true)),
        )
        .await
        .expect(case);
        assert!(rpc.calls_drained(), "{case}");
        assert_eq!(svc.live_pools.saw(TOPPED), known, "{case}");

        // The sweep's first tick runs once the test yields.
        rpc.answer_calls([pool_holding(owner, ROW_DEPOSIT, 0)]);
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert!(svc.live_pools.saw(TOPPED), "{case}: the sweep shares it");
    }
}

/// A first read that misses the pool is an RPC that lags: the second read
/// shows it, and the step tops it up and replaces nothing.
#[tokio::test(start_paused = true)]
async fn a_lagging_first_read_does_not_replace_the_pool() {
    use decdn_incentive::test_rpc::ScriptedRpc;

    let owner = Address::repeat_byte(1);
    let rpc = ScriptedRpc::mined(scripted_top_up(owner, ROW_SPEND)).answering_calls([
        pool_holding(Address::ZERO, 0, 0),
        pool_holding(owner, ROW_DEPOSIT, 0),
    ]);
    let svc = scripted_service(&rpc, store_tracking(owner, TOPPED), owner);
    script_replacement(&svc, owner, PoolId::repeat_byte(0x6B));
    let stepped =
        tokio::time::timeout(SETTLE_TEST_BOUND, svc.recover_pool(U256::from(ROW_DEPOSIT))).await;
    assert_eq!(
        stepped.expect("the step ends").expect("the topUp lands"),
        Recovery::ToppedUp(U256::from(ROW_DEPOSIT + ROW_SPEND))
    );
    assert_eq!(sent_top_ups(&rpc), vec![ROW_SPEND]);
}

/// A pool the chain gives to another owner is a hard error after one read: the
/// step sends nothing and opens nothing.
#[tokio::test(start_paused = true)]
async fn another_owners_pool_is_not_replaced() {
    use decdn_incentive::test_rpc::ScriptedRpc;

    let owner = Address::repeat_byte(1);
    for spent in [1, ROW_SPEND] {
        let rpc = ScriptedRpc::parked_receipt().answering_calls([pool_holding(
            Address::repeat_byte(9),
            50_000_000,
            0,
        )]);
        let store = store_with(&row_with_spend(owner, TOPPED, spent));
        let svc = scripted_service(&rpc, Arc::clone(&store), owner);
        script_replacement(&svc, owner, PoolId::repeat_byte(0x6B));
        let started = tokio::time::Instant::now();
        let stepped =
            tokio::time::timeout(SETTLE_TEST_BOUND, svc.recover_pool(U256::from(ROW_DEPOSIT)))
                .await;
        let err = stepped
            .expect("the step ends")
            .expect_err("the pool is not ours");
        assert!(err.downcast_ref::<PoolNotOpen>().is_none(), "{err:#}");
        assert_eq!(started.elapsed(), Duration::ZERO, "no second read");
        assert_eq!(rpc.sent_nonces(), Vec::<u64>::new());
        assert_eq!(row_deposit(&store, owner), Some(U256::from(ROW_DEPOSIT)));
    }
}

/// A `topUp` that reverts on the allowance is sent again after one `approve`,
/// and the pool is read again first: a deposit that landed meanwhile lowers
/// the second `topUp`. That one pins no nonce below the `approve`'s (#2863).
#[tokio::test(start_paused = true)]
async fn the_top_up_after_an_approve_reads_the_pool_again() {
    use alloy::sol_types::{SolCall, SolValue};
    use decdn_incentive::test_rpc::{SCRIPTED_NONCE, ScriptedRpc, mined_receipt};

    const ARRIVED: u64 = 4_000_000;
    const REST: u64 = ROW_SPEND - ARRIVED;

    let owner = Address::repeat_byte(1);
    let store = store_tracking(owner, TOPPED);
    let rpc = ScriptedRpc::mined_in_order([
        mined_receipt(Address::repeat_byte(2), Vec::new()),
        scripted_top_up(owner, REST),
    ])
    .erroring_sends([Some(revert_payload(ALLOWANCE_SHORT))])
    .answering_calls([
        pool_holding(owner, ROW_DEPOSIT, 0),
        // The allowance.
        U256::ZERO.abi_encode().into(),
        pool_holding(owner, ROW_DEPOSIT + ARRIVED, 0),
    ]);
    let svc = scripted_service(&rpc, Arc::clone(&store), owner);
    let stepped =
        tokio::time::timeout(SETTLE_TEST_BOUND, svc.recover_pool(U256::from(ROW_DEPOSIT))).await;

    let sent = rpc.sent_inputs();
    assert_eq!(sent.len(), 2, "one approve and one topUp");
    assert!(sent[0].starts_with(&decdn_incentive::Erc20::approveCall::SELECTOR));
    assert_eq!(
        PaymentPool::topUpCall::abi_decode(&sent[1])
            .unwrap()
            .additionalDeposit,
        REST
    );
    assert_eq!(rpc.sent_nonces(), vec![SCRIPTED_NONCE, SCRIPTED_NONCE + 1]);
    assert!(rpc.calls_drained(), "the pool was read before each topUp");
    let deposit = U256::from(ROW_DEPOSIT + ROW_SPEND);
    assert_eq!(
        stepped.expect("the step ends").expect("the topUp lands"),
        Recovery::ToppedUp(deposit)
    );
    assert_eq!(row_deposit(&store, owner), Some(deposit));
}

/// One funding call sends at most one `approve`: a `topUp` that still reverts on
/// the allowance after it fails. Any other revert sends none and reads no
/// allowance.
#[tokio::test(start_paused = true)]
async fn a_top_up_is_followed_by_at_most_one_approve() {
    use alloy::sol_types::SolValue;
    use decdn_incentive::test_rpc::{ScriptedRpc, mined_receipt};

    let owner = Address::repeat_byte(1);
    let pool = pool_holding(owner, ROW_DEPOSIT, 0);
    let allowance: alloy::primitives::Bytes = U256::ZERO.abi_encode().into();
    for (case, errors, calls, approves) in [
        (
            "still short",
            vec![
                Some(revert_payload(ALLOWANCE_SHORT)),
                None,
                Some(revert_payload(ALLOWANCE_SHORT)),
            ],
            vec![pool.clone(), allowance.clone(), pool.clone()],
            1,
        ),
        (
            "another revert",
            vec![Some(revert_payload("EnforcedPause()"))],
            vec![pool.clone()],
            0,
        ),
    ] {
        let rpc = ScriptedRpc::mined(mined_receipt(Address::repeat_byte(2), Vec::new()))
            .erroring_sends(errors)
            .answering_calls(calls);
        let store = store_tracking(owner, TOPPED);
        let svc = scripted_service(&rpc, Arc::clone(&store), owner);
        step(&svc).await.expect_err(case);
        assert_eq!(rpc.sent_inputs().len(), approves, "{case}");
        assert!(rpc.calls_drained(), "{case}");
        assert_eq!(
            counter(&svc.metrics, "decdn_buyer_topup_failure_total"),
            1,
            "{case}"
        );
        assert_eq!(row_deposit(&store, owner), Some(U256::from(ROW_DEPOSIT)));
    }
}

/// Each buyer-wallet read records the balance for `admin_v1_status`, and an
/// empty wallet warns only on a node with pull-through on (#2603). A failed
/// read records nothing, so the status does not report a zero it never read.
#[tokio::test]
async fn an_empty_buyer_wallet_warns_only_with_pull_through_on() -> anyhow::Result<()> {
    use alloy::providers::ProviderBuilder;
    use alloy::providers::mock::Asserter;
    use alloy::sol_types::SolValue;

    const UNFUNDED: &str = "the buyer wallet holds no USDC";
    for (pull_through, balance, warns) in [
        (true, Some(0u64), true),
        (true, Some(5), false),
        (false, Some(0), false),
        (true, None, false),
    ] {
        let case = format!("pull_through={pull_through} balance={balance:?}");
        let asserter = Asserter::new();
        match balance {
            Some(b) => asserter.push_success(&U256::from(b).abi_encode()),
            None => asserter.push_failure_msg("balanceOf faulted"),
        }
        let provider = ProviderBuilder::new().connect_mocked_client(asserter);
        let wallet = BuyerWallet::new(pull_through);
        let log = CapturedLog::default();
        let sink = log.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || sink.clone())
            .finish();
        {
            let _guard = tracing::subscriber::set_default(subscriber);
            publish_buyer_wallet_usdc(
                &provider,
                Address::repeat_byte(0x22),
                Address::repeat_byte(0x44),
                &Arc::new(Metrics::new()),
                &wallet,
            )
            .await;
        }
        let text = String::from_utf8(
            log.0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone(),
        )?;
        anyhow::ensure!(
            wallet.usdc() == balance.map(U256::from),
            "{case}: recorded {:?}",
            wallet.usdc()
        );
        anyhow::ensure!(
            text.contains(UNFUNDED) == warns,
            "{case}: warns={warns}: {text}"
        );
    }
    Ok(())
}
