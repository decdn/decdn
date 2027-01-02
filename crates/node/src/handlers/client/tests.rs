use super::*;

/// `key` on the test pool, as the handler keys its lane registry.
const fn tid(key: LaneKey) -> LaneId {
    LaneId {
        deployment: TEST_DEPLOYMENT,
        key,
    }
}

/// `pool_id` on the test pool.
const fn tpool(pool_id: B256) -> PoolKey {
    (TEST_DEPLOYMENT, pool_id)
}

/// The test pool whose id repeats `byte`.
const fn tpool_byte(byte: u8) -> PoolKey {
    tpool(B256::repeat_byte(byte))
}

/// A lane loaded from the store starts with all its money claimed: what it is
/// owed covers the signed amount AND the chunks its chain proved, and no stream
/// of the new process may draw a payment made before the load (ADR 003 §
/// Credit Window). Credit lives with the streams that claimed it.
#[tokio::test]
async fn a_loaded_lane_has_nothing_left_to_claim() {
    use decdn_incentive::chain::{preimage_at, root_from_seed};

    let seed = B256::repeat_byte(0x5E);
    let lane = LaneState::hydrate(
        B256::repeat_byte(0x21),
        Address::repeat_byte(0x33),
        Address::repeat_byte(0x55),
        U256::MAX,
        u64::MAX,
        U256::from(3_000u64),
        Some([9u8; 65]),
        decdn_incentive::LaneChain {
            chain_root: root_from_seed(seed),
            chunk_price: U256::from(1_000u64),
            verified_index: 5,
            tip: preimage_at(seed, 5),
        },
    );
    assert_eq!(lane.owed(), U256::from(8_000u64));

    let store = Arc::new(decdn_incentive::store::MemoryPoolStateStore::new());
    store.record(&lane).expect("record the seeded lane");
    let metrics = Arc::new(Metrics::new());
    let (handler, _dir) = handler_over_store(&metrics, store).await;

    let loaded = handler
        .lanes
        .get(&tid(lane.key()))
        .map(|e| Arc::clone(e.value()))
        .expect("the handler loads the stored lane");
    let guard = loaded.lock().await;
    assert_eq!(guard.claimed, lane.owed());
    assert!(
        !guard.covers(&guard.state, U256::from(1u64)),
        "a proof replayed after the load claims nothing"
    );
}

/// A client that sends garbage on the proof stream is a peer fault, not a node
/// bug: it must reach `debug!`, not the node-fault counter. The `StreamEnd`
/// stands in for any `ClientMessage` variant that is not a proof.
#[tokio::test]
async fn a_malformed_or_unexpected_proof_frame_is_attributed_to_the_peer() {
    let mut reader = BufferedProofReader::default();
    assert!(
        reader
            .take_buffered()
            .expect("an empty buffer is not a fault")
            .is_none(),
        "an empty buffer holds no frame"
    );

    // An undecodable body behind a well-formed length prefix.
    let mut framed = Vec::new();
    framed.push(3u8);
    framed.extend_from_slice(&[0xFF, 0xFF, 0xFF]);
    reader.buf = framed;
    let e = reader
        .take_buffered()
        .expect("a bad body is the frame's outcome, not the buffer's")
        .expect("the frame is whole")
        .expect_err("an undecodable body must fail");
    assert!(wire::is_peer_attributable(&e), "unexpected: {e:#}");
    assert!(
        reader.buf.is_empty(),
        "a bad frame must not wedge the buffer"
    );

    // A well-formed `ClientMessage` that is not a proof.
    let payload = encode_message(&ClientMessage::StreamEnd).expect("StreamEnd encodes");
    let mut framed = Vec::new();
    write_frame(&mut framed, &payload)
        .await
        .expect("a Vec sink never fails");
    reader.buf = framed;
    let e = reader
        .take_buffered()
        .expect("a non-proof message is the frame's outcome, not the buffer's")
        .expect("the frame is whole")
        .expect_err("a non-proof message must fail");
    assert!(wire::is_peer_attributable(&e), "unexpected: {e:#}");
}

/// A frame must never cross a payment-chunk boundary, whatever the configured
/// target. Both sides meter the same frame sequence and exchange one preimage per
/// interval; a straddling frame lands the payer past the boundary, which settles
/// as a signed residual voucher instead — a per-frame signature on the hot path
/// and a cadence the two sides no longer share. A frame size that divides
/// `interval_bytes` gets the property for free; at any other size it has to be
/// cut for explicitly, which is what this clamp does.
#[tokio::test]
async fn a_frame_never_crosses_a_payment_chunk_boundary() {
    let metrics = Arc::new(Metrics::new());
    let (handler, _dir) = handler_for_tests(&metrics).await;
    let interval = decdn_protocol::CHUNK_BYTES;
    let wide_open = u64::MAX;

    // Walk a whole interval in the frame sizes the handler itself hands out and
    // confirm the walk lands exactly on the boundary rather than stepping over it.
    let mut unvouchered = 0u64;
    let mut frames = 0u32;
    while unvouchered < interval {
        let target = handler.frame_target(unvouchered, interval, wide_open) as u64;
        assert!(target > 0, "a zero-length frame is a protocol error");
        unvouchered += target;
        assert!(
            unvouchered <= interval,
            "frame of {target} crossed the boundary: {unvouchered} > {interval}"
        );
        frames += 1;
        assert!(
            frames < 64,
            "target collapsed to runt frames: {frames} per interval"
        );
    }
    assert_eq!(unvouchered, interval, "the walk must land ON the boundary");
}

/// At the default target an open window spends exactly ONE frame per payment
/// interval. Nothing else pins that the default target and the payment quantum
/// line up, and a regression multiplies per-frame CPU across every byte the node
/// egresses.
#[tokio::test]
async fn an_open_window_spends_one_frame_per_payment_chunk() {
    let metrics = Arc::new(Metrics::new());
    let (handler, _dir) = handler_for_tests(&metrics).await;
    let interval = decdn_protocol::CHUNK_BYTES;
    assert_eq!(
        handler.frame_target(0, interval, u64::MAX) as u64,
        interval,
        "an open window at the default target must cover the interval in one frame"
    );
}

/// The serve side's room floor and the pull side's ahead slack are one
/// invariant split across two crates, so it needs a test that names both.
///
/// `frame_target` floors its room cap at one bao chunk group, which on a cache
/// miss is a request the upstream pull must be allowed to satisfy past the lane's
/// credit. `PULL_AHEAD_BYTES` reserves the groups for exactly that: two roundings
/// and the leaf of the frame. Raise one without the other and the cache-miss leg
/// parks — and it parks as a hang with no diagnostic, which is why the
/// relationship is asserted here rather than left to an integration test's
/// timeout.
#[tokio::test]
async fn frame_target_room_floor_matches_the_pull_slack() {
    let metrics = Arc::new(Metrics::new());
    let (handler, _dir) = handler_for_tests(&metrics).await;
    let interval = decdn_protocol::CHUNK_BYTES;
    let group = decdn_bao_range::CHUNK_GROUP_BYTES;

    // What the serve side asks for on a lane with no credit.
    let prefetch = handler.frame_target(0, interval, 0) as u64;
    assert_eq!(prefetch, group, "the room floor is one bao chunk group");

    // What the pull side can still draw past the credit frontier once both
    // group roundings are spent.
    let drawable = decdn_client::PULL_AHEAD_BYTES - 2 * group;
    assert!(
        drawable >= prefetch,
        "the pull slack leaves {drawable} bytes after both roundings, but the \
         serve leg cuts {prefetch} bytes past an empty lane — the miss leg would park"
    );
}

/// A stream with no credit must not be asked for a full frame. On the cache-miss
/// leg the producer is fed by an upstream pull that draws only what the stream
/// has paid for, so a large request parks on bytes that only a payment can
/// unblock. The room cap, the stream's credit, keeps the request satisfiable;
/// the floor keeps it from degenerating to a single byte.
#[tokio::test]
async fn an_empty_lane_yields_a_short_frame_not_a_full_one() {
    let metrics = Arc::new(Metrics::new());
    let (handler, _dir) = handler_for_tests(&metrics).await;
    let interval = decdn_protocol::CHUNK_BYTES;
    let group = decdn_bao_range::CHUNK_GROUP_BYTES;

    let closed = handler.frame_target(0, interval, 0) as u64;
    assert_eq!(
        closed, group,
        "an empty lane must fall back to the group floor"
    );

    // A lane with some credit is honoured as-is once it clears the floor.
    assert_eq!(
        handler.frame_target(0, interval, 4 * group) as u64,
        4 * group
    );
    // ...and the boundary still wins when it is the tighter of the two.
    assert_eq!(
        handler.frame_target(interval - group, interval, u64::MAX) as u64,
        group
    );
}

/// A stream's first frame is small, so its first byte waits for a few chunk
/// groups of read or pull rather than a whole interval. A tighter opening
/// window still wins, and the frame never drops below one chunk group.
#[tokio::test]
async fn the_first_frame_is_small() {
    let metrics = Arc::new(Metrics::new());
    let (handler, _dir) = handler_for_tests(&metrics).await;
    let interval = decdn_protocol::CHUNK_BYTES;
    let group = decdn_bao_range::CHUNK_GROUP_BYTES;

    assert_eq!(
        handler.first_frame_target(interval, u64::MAX) as u64,
        FIRST_FRAME_BYTES
    );
    assert_eq!(
        handler.first_frame_target(interval, 2 * group) as u64,
        2 * group
    );
    assert_eq!(handler.first_frame_target(interval, 0) as u64, group);
    assert_eq!(
        FIRST_FRAME_BYTES % group,
        0,
        "the first frame is whole chunk groups"
    );
}

/// Build the smallest `ClientHandler` for the handler-layer tests below,
/// seeding the floor-`M` minimum-remaining-deposit at zero.
async fn handler_for_tests(metrics: &Arc<Metrics>) -> (Arc<ClientHandler>, tempfile::TempDir) {
    handler_for_tests_with_floor(metrics, U256::ZERO).await
}

/// [`handler_for_tests`] with an explicit floor-`M` so the floor-`M` guard can
/// be exercised with a non-zero minimum-remaining-deposit.
async fn handler_for_tests_with_floor(
    metrics: &Arc<Metrics>,
    pool_min_remaining_deposit: U256,
) -> (Arc<ClientHandler>, tempfile::TempDir) {
    handler_for_tests_with(metrics, pool_min_remaining_deposit, None).await
}

/// [`handler_for_tests_with_floor`] with an origin attestation store wired, as
/// a node with a DHT runs.
async fn handler_for_tests_with(
    metrics: &Arc<Metrics>,
    pool_min_remaining_deposit: U256,
    attestations: Option<Arc<crate::attestations::Attestations>>,
) -> (Arc<ClientHandler>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let cache = CacheEngine::open(dir.path(), Vec::new(), 16)
        .await
        .expect("cache");
    let domain = alloy::sol_types::eip712_domain! { name: "t", version: "1", };
    let mut deps = ClientHandlerDeps::new(
        iroh::SecretKey::generate().public(),
        Arc::clone(metrics),
        Arc::new(ConnectionLimiter::new(
            &decdn_common::config::ResolvedSecurity {
                max_concurrent_handlers: u32::MAX,
                ..Default::default()
            },
            Arc::clone(metrics),
        )),
        cache,
        Arc::new(alloy::signers::local::PrivateKeySigner::random()),
        domain.clone(),
        domain,
        PoolRoute::new(
            TEST_DEPLOYMENT,
            Arc::new(decdn_incentive::store::MemoryPoolStateStore::new())
                as Arc<dyn PoolStateStore>,
        ),
        1,
        16,
        pool_min_remaining_deposit,
        always_admit_shed(),
    );
    deps.attestations = attestations;
    let handler = ClientHandler::new(deps).expect("handler");
    (Arc::new(handler), dir)
}

/// The signed pair of a [`wire::Served`], or an error for an `Unattested`
/// refusal.
fn signed(served: wire::Served) -> anyhow::Result<(StreamResponse, StreamResponseExt)> {
    match served {
        wire::Served::Signed(resp, ext) => Ok((resp, ext)),
        wire::Served::Unattested => anyhow::bail!("refused: no live attestation"),
    }
}

/// The load-shed controller sheds a cache-miss once the node is at its
/// configured concurrency ceiling, while a cache-hit for a DIFFERENT client
/// still rides — a hit is local, zero-upstream-cost margin, so it is shed
/// last (miss-before-hit). Exercises the controller directly at the wiring
/// boundary rather than standing up a full QUIC loopback.
#[tokio::test]
async fn miss_is_shed_when_node_at_capacity_but_hit_admitted() {
    // Build a handler whose shed controller trips at 1 concurrent serve.
    let cfg = decdn_common::config::ResolvedLoadShed {
        policy: decdn_common::config::LoadShedPolicyKind::ResourcePressure,
        egress_budget_mbps: 0,
        max_concurrent_serves_high: 1,
        max_concurrent_serves_low: 0,
        per_client_serve_cap: 0,
    };
    let shed = crate::load_shed::LoadShedController::from_config(&cfg);
    // Occupy the one slot.
    let _held = shed.acquire(B256::ZERO);
    // A new miss is shed; a new hit rides (egress under budget).
    assert!(
        shed.check(
            crate::load_shed::RequestClass::CacheMiss,
            B256::from([1u8; 32])
        )
        .is_err()
    );
    assert!(
        shed.check(
            crate::load_shed::RequestClass::CacheHit,
            B256::from([1u8; 32])
        )
        .is_ok()
    );
}

/// The lane registry resolves independent lanes concurrently (#1731). Many
/// distinct [`LaneKey`]s register, resolve, and forget in parallel with no
/// shared map lock serializing them; the sharded map must still preserve the
/// single-mutex semantics — every registered lane is present and resolvable,
/// and every forgotten lane is gone.
#[tokio::test]
async fn distinct_lanes_register_resolve_and_forget_concurrently() {
    let metrics = Arc::new(Metrics::new());
    let (handler, _dir) = handler_for_tests(&metrics).await;

    // Distinct lanes differ only by signer — the independent-lane case a
    // single mutex would serialize regardless of how they shard.
    let keys: Vec<LaneKey> = (0u8..32)
        .map(|i| LaneKey {
            pool_id: B256::repeat_byte(0xC0),
            signer: Address::repeat_byte(i),
            provider: handler.eth_signer.address(),
        })
        .collect();

    // Register every lane concurrently.
    let mut register = Vec::new();
    for key in &keys {
        let handler = Arc::clone(&handler);
        let state = LaneState::hydrate(
            key.pool_id,
            key.signer,
            key.provider,
            U256::from(1_000_000u64),
            u64::MAX,
            U256::ZERO,
            None,
            decdn_incentive::LaneChain::NONE,
        );
        register.push(tokio::spawn(async move {
            handler.register_lane(TEST_DEPLOYMENT, state)
        }));
    }
    for task in register {
        task.await.expect("join").expect("register_lane");
    }
    assert_eq!(handler.lanes.len(), keys.len(), "every lane is tracked");

    // Resolve every lane concurrently — each is a point read on the map.
    let mut resolve = Vec::new();
    for key in &keys {
        let handler = Arc::clone(&handler);
        let key = *key;
        resolve.push(tokio::spawn(async move {
            match handler.lanes.get(&tid(key)).map(|e| Arc::clone(e.value())) {
                Some(entry) => Some(entry.lock().await.state.key()),
                None => None,
            }
        }));
    }
    for (task, key) in resolve.into_iter().zip(keys.iter()) {
        assert_eq!(
            task.await.expect("join"),
            Some(*key),
            "each registered lane resolves to itself"
        );
    }

    // Forget every lane concurrently; the map drains to empty.
    let mut forget = Vec::new();
    for key in &keys {
        let handler = Arc::clone(&handler);
        let key = *key;
        forget.push(tokio::spawn(
            async move { handler.forget_lane(tid(key)).await },
        ));
    }
    for task in forget {
        task.await.expect("join").expect("forget_lane");
    }
    assert_eq!(handler.lanes.len(), 0, "every lane is forgotten");
}

/// The floor-`M` solvency arithmetic with a NON-ZERO floor `M`
/// (`pool_remaining_covers_window`, ADR 003 § Pool solvency and the refundable
/// floor `M`). The node keeps serving a
/// pool only while its on-chain remaining minus `M` still covers the priced
/// span; it refuses once the refundable floor would be dipped into.
#[tokio::test]
async fn pool_remaining_covers_window_reserves_the_floor_m() {
    let metrics = Arc::new(Metrics::new());
    // M = 1 USDC; a 1 MB window at 1 USDC/MB costs exactly 1 USDC.
    let m = U256::from(1_000_000u64);
    let (handler, _dir) = handler_for_tests_with_floor(&metrics, m).await;
    let rate_per_mb = 1_000_000u64; // 1 USDC/MB
    let window_bytes = decdn_protocol::MB_BYTES; // one MB
    let window_cost = decdn_incentive::min_payment(window_bytes, rate_per_mb);
    assert_eq!(window_cost, U256::from(1_000_000u64), "1 MB @ 1 USDC/MB");

    // remaining just below `M + window_cost` → the window would dip into the
    // floor → refuse.
    let below = m + window_cost - U256::from(1u64);
    assert!(
        !handler.pool_remaining_covers_window(below, window_bytes, rate_per_mb),
        "remaining under M + window cost must be refused"
    );
    // remaining exactly `M + window_cost` → the window is covered above the
    // floor → serve.
    let exact = m + window_cost;
    assert!(
        handler.pool_remaining_covers_window(exact, window_bytes, rate_per_mb),
        "remaining at exactly M + window cost must be served"
    );
    // A pool with only the floor left (remaining == M) can never serve a
    // non-empty window.
    assert!(
        !handler.pool_remaining_covers_window(m, window_bytes, rate_per_mb),
        "remaining == M leaves nothing above the floor"
    );
    // A zero floor: exactly the window cost is covered, one base unit short
    // is refused.
    let (zero_floor, _zero_dir) = handler_for_tests(&metrics).await;
    assert!(
        zero_floor.pool_remaining_covers_window(window_cost, window_bytes, rate_per_mb),
        "exactly the cost clears a zero floor"
    );
    assert!(
        !zero_floor.pool_remaining_covers_window(
            window_cost - U256::from(1u64),
            window_bytes,
            rate_per_mb
        ),
        "one base unit short must refuse"
    );
}

/// The seller-side lane-count gauge tracks the live `lanes` map through the
/// atomic counter (#1789 item 3): registering a lane publishes 1,
/// forgetting it publishes 0 again. Deposit is a pool-level on-chain
/// quantity (getPool), not carried per lane, so the snapshot reports the
/// open-lane count only.
#[tokio::test]
async fn lane_count_gauge_tracks_the_live_map() {
    let metrics = Arc::new(Metrics::new());
    let (handler, _dir) = handler_for_tests(&metrics).await;
    let lane = LaneKey {
        pool_id: B256::repeat_byte(0xA1),
        signer: Address::repeat_byte(0x11),
        provider: Address::repeat_byte(0x22),
    };
    let state = LaneState::hydrate(
        lane.pool_id,
        lane.signer,
        lane.provider,
        U256::from(10u64),
        u64::MAX,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    );
    // A duplicate registration is a no-op and must not double-count.
    handler
        .register_lane(TEST_DEPLOYMENT, state.clone())
        .expect("register");
    handler
        .register_lane(TEST_DEPLOYMENT, state)
        .expect("register twice");
    let encoded = metrics.encode().expect("metrics encode");
    assert!(
        encoded.lines().any(|line| line == "decdn_lanes_open 1"),
        "an idempotent register must not double count"
    );
    handler.forget_lane(tid(lane)).await.expect("forget");
    let encoded = metrics.encode().expect("metrics encode");
    assert!(
        encoded.lines().any(|line| line == "decdn_lanes_open 0"),
        "forget must tune the gauge back down"
    );
}

/// #1789 item 3: concurrent registration and removal of many distinct
/// lanes leaves the gauge exactly equal to the number of lanes still live
/// — the count moves with the real map, whatever the interleaving.
///
/// Multi-threaded on purpose, and the gauge is read WITHOUT a settling
/// republish: the publish is the half the atomic does not make safe on its
/// own, so a lost `set_lanes_open` ordering leaves a stale value
/// that only an extra refresh would paper over.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lane_gauge_matches_live_count_after_concurrent_register_and_remove() {
    let metrics = Arc::new(Metrics::new());
    let (handler, _dir) = handler_for_tests(&metrics).await;
    let provider = Address::repeat_byte(0x22);
    let mut join = Vec::new();
    for i in 0u8..24 {
        let handler = Arc::clone(&handler);
        join.push(tokio::spawn(async move {
            let lane = LaneKey {
                pool_id: B256::repeat_byte(i + 0xA0),
                signer: Address::repeat_byte(i + 0x01),
                provider,
            };
            let state = LaneState::hydrate(
                lane.pool_id,
                lane.signer,
                lane.provider,
                U256::from(10u64),
                u64::MAX,
                U256::ZERO,
                None,
                decdn_incentive::LaneChain::NONE,
            );
            handler
                .register_lane(TEST_DEPLOYMENT, state)
                .expect("register");
        }));
    }
    for handle in join {
        handle.await.expect("register task join");
    }
    assert_eq!(handler.lane_count.load(Ordering::Relaxed), 24);
    // Forget half of them, concurrently.
    let mut join = Vec::new();
    for i in 0u8..12 {
        let handler = Arc::clone(&handler);
        join.push(tokio::spawn(async move {
            handler
                .forget_lane(tid(LaneKey {
                    pool_id: B256::repeat_byte(i + 0xA0),
                    signer: Address::repeat_byte(i + 0x01),
                    provider,
                }))
                .await
                .expect("forget");
        }));
    }
    for handle in join {
        handle.await.expect("forget task join");
    }
    assert_eq!(handler.lane_count.load(Ordering::Relaxed), 12);
    let encoded = metrics.encode().expect("metrics encode");
    assert!(
        encoded.lines().any(|line| line == "decdn_lanes_open 12"),
        "gauge must reflect the live lane count after concurrent changes"
    );
}

/// #1789 item 3: racing first-streams on ONE lane count it once. The
/// vacant-entry guard is what makes the increment conditional, so a
/// regression to an unconditional `fetch_add` drifts the gauge upward
/// permanently — `decdn_lanes_open` is alerted on, so a monotonically
/// climbing gauge is worse than a wrong-but-settling one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_first_streams_on_one_lane_count_it_once() {
    let metrics = Arc::new(Metrics::new());
    let (handler, _dir) = handler_for_tests(&metrics).await;
    let lane = LaneKey {
        pool_id: B256::repeat_byte(0xA1),
        signer: Address::repeat_byte(0x11),
        provider: Address::repeat_byte(0x22),
    };
    let mut join = Vec::new();
    for _ in 0..16 {
        let handler = Arc::clone(&handler);
        join.push(tokio::spawn(async move {
            let state = LaneState::hydrate(
                lane.pool_id,
                lane.signer,
                lane.provider,
                U256::from(10u64),
                u64::MAX,
                U256::ZERO,
                None,
                decdn_incentive::LaneChain::NONE,
            );
            handler
                .register_lane(TEST_DEPLOYMENT, state)
                .expect("register");
        }));
    }
    for handle in join {
        handle.await.expect("register task join");
    }
    assert_eq!(handler.lane_count.load(Ordering::Relaxed), 1);
    let encoded = metrics.encode().expect("metrics encode");
    assert!(
        encoded.lines().any(|line| line == "decdn_lanes_open 1"),
        "16 racing registrations of one lane must publish a gauge of 1"
    );
}

/// A store whose `record` stalls before it writes, so a racing first stream
/// reaches `register_lane` while the winner is still recording, and counts
/// every record it is asked to make.
struct SlowRecordStore {
    inner: decdn_incentive::MemoryPoolStateStore,
    records: std::sync::atomic::AtomicUsize,
}

impl PoolStateStore for SlowRecordStore {
    fn load_all(&self) -> Result<Vec<LaneState>, StoreError> {
        self.inner.load_all()
    }

    fn record(&self, state: &LaneState) -> Result<(), StoreError> {
        self.records.fetch_add(1, Ordering::SeqCst);
        std::thread::sleep(std::time::Duration::from_millis(20));
        self.inner.record(state)
    }

    fn forget(&self, key: LaneKey) -> Result<(), StoreError> {
        self.inner.forget(key)
    }

    fn get(&self, key: LaneKey) -> Result<Option<LaneState>, StoreError> {
        self.inner.get(key)
    }
}

/// A store whose `forget` starts a returning client's registration of the same
/// lane, and gives it time to finish before the row goes.
struct ReturningClientStore {
    inner: decdn_incentive::MemoryPoolStateStore,
    handler: std::sync::OnceLock<std::sync::Weak<ClientHandler>>,
    returning: std::sync::Mutex<Option<LaneState>>,
    registration: std::sync::Mutex<Option<std::thread::JoinHandle<()>>>,
}

impl PoolStateStore for ReturningClientStore {
    fn load_all(&self) -> Result<Vec<LaneState>, StoreError> {
        self.inner.load_all()
    }

    fn record(&self, state: &LaneState) -> Result<(), StoreError> {
        self.inner.record(state)
    }

    fn forget(&self, key: LaneKey) -> Result<(), StoreError> {
        let handler = self.handler.get().and_then(std::sync::Weak::upgrade);
        let returning = self.returning.lock().expect("returning").take();
        if let (Some(handler), Some(state)) = (handler, returning) {
            let registration = std::thread::spawn(move || {
                handler
                    .register_lane(TEST_DEPLOYMENT, state)
                    .expect("register the returning lane");
            });
            let deadline = std::time::Instant::now() + std::time::Duration::from_millis(200);
            while !registration.is_finished() && std::time::Instant::now() < deadline {
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            *self.registration.lock().expect("registration") = Some(registration);
        }
        self.inner.forget(key)
    }

    fn get(&self, key: LaneKey) -> Result<Option<LaneState>, StoreError> {
        self.inner.get(key)
    }
}

/// A client that returns while the lane GC drops its lane gets a whole new lane:
/// the drop removes the map entry and the store row as one step, so it cannot
/// take the row of the lane registered in its place.
#[tokio::test]
async fn a_lane_registered_during_its_drop_keeps_its_store_row() {
    let lane = LaneState::hydrate(
        B256::repeat_byte(0xA3),
        Address::repeat_byte(0x12),
        Address::repeat_byte(0x23),
        U256::from(10u64),
        u64::MAX,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    );
    let store = Arc::new(ReturningClientStore {
        inner: decdn_incentive::MemoryPoolStateStore::new(),
        handler: std::sync::OnceLock::new(),
        returning: std::sync::Mutex::new(Some(lane.clone())),
        registration: std::sync::Mutex::new(None),
    });
    store.record(&lane).expect("record the old lane");
    let metrics = Arc::new(Metrics::new());
    let (handler, _dir) =
        handler_over_store(&metrics, Arc::clone(&store) as Arc<dyn PoolStateStore>).await;
    store
        .handler
        .set(Arc::downgrade(&handler))
        .expect("handler set once");

    let dropped = handler
        .forget_unpaid_lanes(TEST_DEPLOYMENT, std::time::Duration::ZERO)
        .await;
    assert_eq!(dropped, 1);
    let registration = store.registration.lock().expect("registration").take();
    registration
        .expect("the client returned during the drop")
        .join()
        .expect("registration");

    assert!(
        handler.lanes.contains_key(&tid(lane.key())),
        "the returning client's lane is live"
    );
    assert!(
        store.get(lane.key()).expect("read the row").is_some(),
        "the returning client's lane keeps its store row"
    );
    assert_eq!(handler.lane_count.load(Ordering::Relaxed), 1);
}

/// [`ClientHandler::forget_lane`] drops the map entry and the store row as one
/// step too: a client that returns with a new capability during the drop keeps
/// the row of its new lane.
#[tokio::test]
async fn a_lane_registered_while_forget_lane_drops_it_keeps_its_store_row() {
    let lane = LaneState::hydrate(
        B256::repeat_byte(0xA3),
        Address::repeat_byte(0x12),
        Address::repeat_byte(0x23),
        U256::from(10u64),
        u64::MAX,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    );
    let store = Arc::new(ReturningClientStore {
        inner: decdn_incentive::MemoryPoolStateStore::new(),
        handler: std::sync::OnceLock::new(),
        returning: std::sync::Mutex::new(Some(lane.clone())),
        registration: std::sync::Mutex::new(None),
    });
    store.record(&lane).expect("record the old lane");
    let metrics = Arc::new(Metrics::new());
    let (handler, _dir) =
        handler_over_store(&metrics, Arc::clone(&store) as Arc<dyn PoolStateStore>).await;
    store
        .handler
        .set(Arc::downgrade(&handler))
        .expect("handler set once");

    handler.forget_lane(tid(lane.key())).await.expect("forget");
    let registration = store.registration.lock().expect("registration").take();
    registration
        .expect("the client returned during the drop")
        .join()
        .expect("registration");

    assert!(
        handler.lanes.contains_key(&tid(lane.key())),
        "the returning client's lane is live"
    );
    assert!(
        store.get(lane.key()).expect("read the row").is_some(),
        "the returning client's lane keeps its store row"
    );
    assert_eq!(handler.lane_count.load(Ordering::Relaxed), 1);
}

/// #2701: only the stream that wins the lane's vacant slot records the fresh
/// zero lane. A racing first stream that recorded too would overwrite a voucher
/// the winner's lane recorded in between, and roll the stored frontier back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn racing_first_streams_record_the_fresh_lane_once() {
    let metrics = Arc::new(Metrics::new());
    let store = Arc::new(SlowRecordStore {
        inner: decdn_incentive::MemoryPoolStateStore::new(),
        records: std::sync::atomic::AtomicUsize::new(0),
    });
    let (handler, _dir) =
        handler_over_store(&metrics, Arc::clone(&store) as Arc<dyn PoolStateStore>).await;
    let lane = LaneKey {
        pool_id: B256::repeat_byte(0xA2),
        signer: Address::repeat_byte(0x12),
        provider: Address::repeat_byte(0x23),
    };
    let barrier = Arc::new(tokio::sync::Barrier::new(8));
    let mut join = Vec::new();
    for _ in 0..8 {
        let handler = Arc::clone(&handler);
        let barrier = Arc::clone(&barrier);
        join.push(tokio::spawn(async move {
            let state = LaneState::hydrate(
                lane.pool_id,
                lane.signer,
                lane.provider,
                U256::from(10u64),
                u64::MAX,
                U256::ZERO,
                None,
                decdn_incentive::LaneChain::NONE,
            );
            barrier.wait().await;
            handler
                .register_lane(TEST_DEPLOYMENT, state)
                .expect("register");
        }));
    }
    for handle in join {
        handle.await.expect("register task join");
    }
    assert_eq!(
        store.records.load(Ordering::SeqCst),
        1,
        "only the vacant-slot winner records the fresh lane"
    );
    assert_eq!(handler.lane_count.load(Ordering::Relaxed), 1);
}

/// Every takedown and withdrawal reason is one `Declined` (ADR 005
/// §Open-time refusal classes): the requester drops this node for the hash.
#[test]
fn takedown_reject_reasons_are_declined() {
    for reason in [
        ServeRejectReason::HashDenied,
        ServeRejectReason::ChainHashDenied,
        ServeRejectReason::Withdrawn,
        ServeRejectReason::InternalError,
        ServeRejectReason::BlobTooLarge,
        ServeRejectReason::RangeNotSatisfiable,
        ServeRejectReason::ForeignNamespaceDeclined,
        ServeRejectReason::Unattested,
    ] {
        assert_eq!(
            reason.wire_error(),
            decdn_protocol::StreamError::Declined,
            "{reason:?}"
        );
    }
    for reason in [
        ServeRejectReason::CacheMiss,
        ServeRejectReason::UnknownLane,
        ServeRejectReason::OwnerMismatch,
        ServeRejectReason::PoolUnconfirmed,
        ServeRejectReason::PoolClosing { proven: false },
        // "Not now" states of this node: a later request can be served.
        ServeRejectReason::LoadShedHit,
        ServeRejectReason::LoadShedMiss,
        ServeRejectReason::ChainStale,
    ] {
        assert_eq!(
            reason.wire_error(),
            decdn_protocol::StreamError::NotFound,
            "{reason:?} must stay wire-indistinguishable"
        );
    }
}

/// The funding refusals are `Unfunded`: each is reachable only by a proven
/// requester, and a closing pool is `Unfunded` only to one.
#[test]
fn the_funding_refusals_are_unfunded() {
    for reason in [
        ServeRejectReason::InsufficientDeposit,
        ServeRejectReason::SignerCapExhausted,
        ServeRejectReason::SignerUnregistered,
        ServeRejectReason::CapabilityExpired,
        ServeRejectReason::PoolClosing { proven: true },
    ] {
        assert_eq!(
            reason.wire_error(),
            decdn_protocol::StreamError::Unfunded,
            "{reason:?}"
        );
    }
}

/// Read a lane's own owner-signed capability material (`owner_sig`) from the
/// handler's live map — the field the redeemer builds its `CapabilityReg`
/// from. `None` when the lane is absent OR present without a captured grant.
async fn lane_owner_sig(handler: &ClientHandler, key: &LaneKey) -> Option<[u8; 65]> {
    let id = LaneId {
        deployment: TEST_DEPLOYMENT,
        key: *key,
    };
    let lane = handler.lanes.get(&id).map(|e| Arc::clone(e.value()))?;
    // `owner_sig` is `Copy`, so it copies out as the guard's temporary drops.
    lane.lock().await.state.owner_sig
}

/// Capability intake outside the funding gates: verify `capability` against
/// `pool_owner` and the route's issuers, then register the lane it authorizes.
async fn intake(
    handler: &ClientHandler,
    deployment: Deployment,
    pool_id: B256,
    signer: Address,
    pool_owner: Address,
    capability: &decdn_protocol::client::WireCapability,
) {
    if let Ok(lane) = handler
        .verify_capability(
            deployment,
            pool_id,
            signer,
            pool_owner,
            capability,
            crate::pool_view::ReadPriority::Other,
        )
        .await
    {
        handler.register_grant(deployment, lane).await;
    }
}

/// A [`crate::pool_view::PoolView`] returning a fixed owner (and unbounded
/// remaining, so the floor-`M` gate never interferes) for every pool, for the
/// tests that need a wired view holding a live status.
#[derive(Debug)]
struct FixedPoolView {
    owner: Address,
}

#[async_trait::async_trait]
impl crate::pool_view::PoolView for FixedPoolView {
    async fn status(
        &self,
        _pool_id: B256,
        _priority: crate::pool_view::ReadPriority,
    ) -> Option<crate::pool_view::PoolStatus> {
        Some(crate::pool_view::PoolStatus {
            owner: self.owner,
            remaining: U256::MAX,
            lifecycle: crate::pool_view::Lifecycle::Open,
        })
    }
}

/// Build a handler with a real in-memory lane store and a fixed-owner
/// pool-view wired, for the capability-intake owner check. The captured
/// grant is read back off the lane record via [`lane_owner_sig`].
async fn handler_with_capability_intake(
    metrics: &Arc<Metrics>,
    owner: Address,
) -> (Arc<ClientHandler>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let cache = CacheEngine::open(dir.path(), Vec::new(), 16)
        .await
        .expect("cache");
    let domain = alloy::sol_types::eip712_domain! { name: "t", version: "1", };
    let mut deps = ClientHandlerDeps::new(
        iroh::SecretKey::generate().public(),
        Arc::clone(metrics),
        Arc::new(ConnectionLimiter::new(
            &decdn_common::config::ResolvedSecurity {
                max_concurrent_handlers: u32::MAX,
                ..Default::default()
            },
            Arc::clone(metrics),
        )),
        cache,
        Arc::new(alloy::signers::local::PrivateKeySigner::random()),
        domain.clone(),
        domain,
        PoolRoute::new(
            TEST_DEPLOYMENT,
            Arc::new(decdn_incentive::store::MemoryPoolStateStore::new())
                as Arc<dyn PoolStateStore>,
        ),
        1,
        16,
        U256::ZERO,
        always_admit_shed(),
    );
    for pool in &mut deps.pools {
        pool.pool_view = Some(Arc::new(FixedPoolView { owner }));
    }
    let handler = ClientHandler::new(deps).expect("handler");
    (Arc::new(handler), dir)
}

/// Build a handler whose pool-view is a real [`crate::pool_view::PoolProjection`],
/// returned alongside so a test can fold `PoolRedeemed` deltas into it and drive
/// the mid-stream signer cap-headroom re-check against a live projection.
async fn handler_with_projection_view(
    metrics: &Arc<Metrics>,
) -> (
    Arc<ClientHandler>,
    crate::pool_view::PoolProjection,
    tempfile::TempDir,
) {
    let projection = crate::pool_view::PoolProjection::new();
    let (handler, dir) = handler_with_pool_view(metrics, Arc::new(projection.clone())).await;
    (handler, projection, dir)
}

/// A handler whose pool view is `view`.
async fn handler_with_pool_view(
    metrics: &Arc<Metrics>,
    view: Arc<dyn crate::pool_view::PoolView>,
) -> (Arc<ClientHandler>, tempfile::TempDir) {
    handler_with_pool_view_and_freshness(metrics, Some(view), None).await
}

/// A handler whose pool view is `view` (`None` leaves it unwired) and whose
/// chain freshness is `freshness` (likewise).
async fn handler_with_pool_view_and_freshness(
    metrics: &Arc<Metrics>,
    view: Option<Arc<dyn crate::pool_view::PoolView>>,
    freshness: Option<crate::chain_freshness::ChainFreshness>,
) -> (Arc<ClientHandler>, tempfile::TempDir) {
    handler_with_deps(metrics, |deps| {
        if let Some(pool) = deps.pools.first_mut() {
            pool.pool_view = view;
        }
        deps.chain_freshness = freshness;
    })
    .await
}

/// A handler on one accepted pool with no pool view, after `configure` edits
/// its dependencies.
async fn handler_with_deps(
    metrics: &Arc<Metrics>,
    configure: impl FnOnce(&mut ClientHandlerDeps),
) -> (Arc<ClientHandler>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let cache = CacheEngine::open(dir.path(), Vec::new(), 16)
        .await
        .expect("cache");
    let domain = alloy::sol_types::eip712_domain! { name: "t", version: "1", };
    let mut deps = ClientHandlerDeps::new(
        iroh::SecretKey::generate().public(),
        Arc::clone(metrics),
        Arc::new(ConnectionLimiter::new(
            &decdn_common::config::ResolvedSecurity {
                max_concurrent_handlers: u32::MAX,
                ..Default::default()
            },
            Arc::clone(metrics),
        )),
        cache,
        Arc::new(alloy::signers::local::PrivateKeySigner::random()),
        domain.clone(),
        domain,
        PoolRoute::new(
            TEST_DEPLOYMENT,
            Arc::new(decdn_incentive::store::MemoryPoolStateStore::new())
                as Arc<dyn PoolStateStore>,
        ),
        1,
        16,
        U256::ZERO,
        always_admit_shed(),
    );
    configure(&mut deps);
    let handler = ClientHandler::new(deps).expect("handler");
    (Arc::new(handler), dir)
}

/// Every answer lists the accepted pools, cut to `MAX_PAYMENT_POOLS`. A
/// longer list would push the answer toward its frame limit, and a receiver
/// keeps only the first `MAX_PAYMENT_POOLS` anyway.
#[tokio::test]
async fn the_payment_pools_hint_keeps_max_payment_pools() {
    let metrics = Arc::new(Metrics::new());
    let (handler, _dir) = handler_with_deps(&metrics, |deps| {
        for i in 1u8..10 {
            deps.pools.push(PoolRoute::new(
                decdn_incentive::Deployment {
                    chain_id: TEST_DEPLOYMENT.chain_id,
                    payment_pool: Address::repeat_byte(0x60 + i),
                },
                Arc::new(decdn_incentive::store::MemoryPoolStateStore::new())
                    as Arc<dyn PoolStateStore>,
            ));
        }
    })
    .await;
    assert_eq!(handler.accepted_pools().len(), 10);
    let hint = handler
        .payment_pools_hint()
        .expect("the node accepts pools");
    assert_eq!(hint.len(), decdn_protocol::MAX_PAYMENT_POOLS);
    let first: Vec<_> = handler
        .accepted_pools()
        .into_iter()
        .take(decdn_protocol::MAX_PAYMENT_POOLS)
        .collect();
    assert_eq!(
        hint, first,
        "the hint keeps the first pools in configuration order"
    );
}

/// Fix 1 (security): capability intake verifies the owner signature against
/// the on-chain pool owner. A grant signed by a NON-owner key is dropped —
/// never captured on a lane, never lane-registered — so it cannot revert the
/// redeemer's `redeemMany` batch. A correct-owner grant registers its lane
/// and rides the lane record as its `owner_sig`.
#[tokio::test]
async fn intake_rejects_wrong_owner_capability() {
    let metrics = Arc::new(Metrics::new());
    let owner = PrivateKeySigner::random();
    let (handler, _dir) = handler_with_capability_intake(&metrics, owner.address()).await;
    let domain = TEST_DEPLOYMENT.voucher_domain();
    let pool_id = B256::repeat_byte(0x77);
    let signer = Address::repeat_byte(0x11);
    let spending_cap = 1_000_000u64;
    let expiry = 1_900_000_000u64;

    let make_wire = |key: &PrivateKeySigner| -> decdn_protocol::client::WireCapability {
        let signed_cap = Capability {
            signer,
            spending_cap,
            pool_id,
            expiry,
        }
        .sign(key, &domain)
        .expect("sign capability");
        decdn_protocol::client::WireCapability {
            spending_cap,
            expiry,
            owner_signature: signed_cap.signature.as_bytes().to_vec(),
        }
    };

    let lane_key = LaneKey {
        pool_id,
        signer,
        provider: handler.eth_signer.address(),
    };

    // A capability signed by a NON-owner is dropped: no lane, no material.
    let bad = make_wire(&PrivateKeySigner::random());
    intake(
        &handler,
        TEST_DEPLOYMENT,
        pool_id,
        signer,
        owner.address(),
        &bad,
    )
    .await;
    assert!(
        !handler.lanes.contains_key(&tid(lane_key)),
        "a forged-owner capability must not register a lane"
    );
    assert_eq!(
        lane_owner_sig(&handler, &lane_key).await,
        None,
        "a forged-owner capability captures no material"
    );

    // The correct owner's capability registers the lane and rides its record.
    let good = make_wire(&owner);
    let expected_sig =
        <[u8; 65]>::try_from(good.owner_signature.as_slice()).expect("65-byte owner sig");
    intake(
        &handler,
        TEST_DEPLOYMENT,
        pool_id,
        signer,
        owner.address(),
        &good,
    )
    .await;
    assert!(
        handler.lanes.contains_key(&tid(lane_key)),
        "a correct-owner capability registers its lane so vouchers can be served"
    );
    assert_eq!(
        lane_owner_sig(&handler, &lane_key).await,
        Some(expected_sig),
        "the verified owner signature is captured on the lane record for the redeemer"
    );
}

/// A pool view with a fixed owner and one issuer valid through `valid_until`.
#[derive(Debug)]
struct IssuerPoolView {
    owner: Address,
    issuer: Address,
    valid_until: Option<u64>,
    signer: decdn_incentive::payment_pool::SignerAuthorization,
}

#[async_trait::async_trait]
impl crate::pool_view::PoolView for IssuerPoolView {
    async fn signer_authorization(
        &self,
        _pool_id: B256,
        _signer: Address,
        _priority: crate::pool_view::ReadPriority,
    ) -> Option<decdn_incentive::payment_pool::SignerAuthorization> {
        Some(self.signer)
    }

    async fn status(
        &self,
        pool_id: B256,
        _priority: crate::pool_view::ReadPriority,
    ) -> Option<crate::pool_view::PoolStatus> {
        FixedPoolView { owner: self.owner }
            .status(pool_id, crate::pool_view::ReadPriority::Other)
            .await
    }

    async fn issuer_valid_until(
        &self,
        _pool_id: B256,
        issuer: Address,
        _priority: crate::pool_view::ReadPriority,
    ) -> Option<u64> {
        if issuer == self.issuer {
            self.valid_until
        } else {
            Some(0)
        }
    }
}

/// Capability intake accepts a grant signed by an issuer the pool view
/// confirms active. It drops one from a revoked issuer, whatever its deadline,
/// on the `wrong_owner` reason, and one whose issuer read faults on the
/// `issuer_unconfirmed` reason.
#[tokio::test]
async fn intake_accepts_a_live_issuer_capability() {
    let owner = Address::repeat_byte(0x0A);
    let issuer = PrivateKeySigner::random();
    let pool_id = B256::repeat_byte(0x78);
    let signer = Address::repeat_byte(0x12);
    let domain = TEST_DEPLOYMENT.voucher_domain();
    let grant = Capability {
        signer,
        spending_cap: 1_000_000,
        pool_id,
        expiry: 1_900_000_000,
    }
    .sign(&issuer, &domain)
    .expect("sign capability");
    let wire = decdn_protocol::client::WireCapability {
        spending_cap: grant.capability.spending_cap,
        expiry: grant.capability.expiry,
        owner_signature: grant.signature.as_bytes().to_vec(),
    };
    let now = crate::coarse_clock::CoarseClock::new().unix_seconds();

    for (valid_until, dropped) in [
        (Some(u64::MAX), None),
        (Some(u64::MAX - 1), Some("wrong_owner")),
        (Some(now + 30 * 86_400), Some("wrong_owner")),
        (Some(now.saturating_sub(3_600)), Some("wrong_owner")),
        (Some(0), Some("wrong_owner")),
        (None, Some("issuer_unconfirmed")),
    ] {
        let metrics = Arc::new(Metrics::new());
        let view = Arc::new(IssuerPoolView {
            owner,
            issuer: issuer.address(),
            valid_until,
            signer: decdn_incentive::payment_pool::SignerAuthorization::Unregistered,
        });
        let (handler, _dir) = handler_with_pool_view(&metrics, view).await;
        let lane = handler
            .verify_capability(
                TEST_DEPLOYMENT,
                pool_id,
                signer,
                owner,
                &wire,
                crate::pool_view::ReadPriority::Other,
            )
            .await;
        assert_eq!(
            lane.is_ok(),
            dropped.is_none(),
            "issuer valid until {valid_until:?} at {now}"
        );
        assert_intake_dropped(&metrics, dropped);
    }
}

/// A lane this node holds is served while the pool holds a registration for its
/// signer, or while the request presents a capability this node can still
/// register. An issuer read that faults refuses as unconfirmed, never as a
/// signer that cannot pay.
#[tokio::test]
async fn a_held_lane_with_no_registration_needs_a_live_capability() {
    use decdn_incentive::payment_pool::SignerAuthorization::{Registered, Unregistered};

    let registered = Registered {
        cap: 1_000_000,
        expiry: u64::MAX,
        spent: 0,
    };
    let active = Some(u64::MAX);
    let revoked = Some(1_900_000_000);
    let unpaid = Some("signer_unregistered");
    for (name, valid_until, presents, signer_auth, refused) in [
        ("active issuer", active, true, Unregistered, None),
        ("revoked issuer", revoked, true, Unregistered, unpaid),
        ("no capability", active, false, Unregistered, unpaid),
        (
            "issuer read faulted",
            None,
            true,
            Unregistered,
            Some("pool_unconfirmed"),
        ),
        ("registered, revoked", revoked, true, registered, None),
        ("registered, no capability", active, false, registered, None),
    ] {
        let metrics = Arc::new(Metrics::new());
        let issuer = PrivateKeySigner::random();
        let view = Arc::new(IssuerPoolView {
            owner: Address::repeat_byte(0x0A),
            issuer: issuer.address(),
            valid_until,
            signer: signer_auth,
        });
        let (handler, _dir) = handler_with_pool_view(&metrics, view).await;
        let pool_id = B256::repeat_byte(0x7e);
        let signer = Address::repeat_byte(0x17);
        let expiry = handler.coarse_clock.unix_seconds() + 86_400;
        let grant = Capability {
            signer,
            spending_cap: 1_000_000,
            pool_id,
            expiry,
        }
        .sign(&issuer, &TEST_DEPLOYMENT.voucher_domain())
        .expect("sign capability");
        let owner_sig = grant.signature.as_bytes();
        let mut lane = LaneState::hydrate(
            pool_id,
            signer,
            handler.eth_signer.address(),
            U256::from(1_000_000u64),
            expiry,
            U256::from(1u64),
            Some([9u8; 65]),
            decdn_incentive::LaneChain::NONE,
        );
        lane.owner_sig = Some(owner_sig);
        handler
            .register_lane(TEST_DEPLOYMENT, lane)
            .expect("register lane");
        let capability = presents.then(|| decdn_protocol::client::WireCapability {
            spending_cap: 1_000_000,
            expiry,
            owner_signature: owner_sig.to_vec(),
        });
        let outcome = funding_gates_with_capability(&handler, pool_id, signer, capability).await;
        assert_eq!(
            outcome.err().map(super::outcome::refusal_reason),
            refused,
            "{name}"
        );
    }
}

/// A lane keeps its own capability when a request presents one with a lower cap
/// or expiry, or one inside the expiry margin. The node then lands the lane's
/// capability, so for an unregistered signer that one decides: the request is
/// served while the lane's capability can still register.
#[tokio::test]
async fn a_capability_the_lane_does_not_take_rests_on_the_one_it_holds() {
    use decdn_incentive::payment_pool::SignerAuthorization::Unregistered;

    const CAP: u64 = 1_000_000;
    const DAY: u64 = 86_400;
    for (name, cap, lifetime, lane_issuer_active, refused) in [
        ("a lower cap", CAP / 2, DAY, true, None),
        ("an earlier expiry", CAP, DAY - 3_600, true, None),
        (
            "a lower cap and a later expiry",
            CAP / 2,
            DAY * 2,
            true,
            None,
        ),
        ("inside the expiry margin", CAP, 1, true, None),
        (
            "a lower cap, the lane's issuer inactive",
            CAP / 2,
            DAY,
            false,
            Some("signer_unregistered"),
        ),
    ] {
        let metrics = Arc::new(Metrics::new());
        let issuer = PrivateKeySigner::random();
        let view = Arc::new(IssuerPoolView {
            owner: Address::repeat_byte(0x0A),
            issuer: issuer.address(),
            valid_until: Some(u64::MAX),
            signer: Unregistered,
        });
        let (handler, _dir) = handler_with_pool_view(&metrics, view).await;
        let pool_id = B256::repeat_byte(0x7e);
        let signer = Address::repeat_byte(0x17);
        let now = handler.coarse_clock.unix_seconds();
        let sign_terms = |spending_cap, expiry, by: &PrivateKeySigner| {
            Capability {
                signer,
                spending_cap,
                pool_id,
                expiry,
            }
            .sign(by, &TEST_DEPLOYMENT.voucher_domain())
            .expect("sign capability")
            .signature
            .as_bytes()
        };
        let lane_issuer = if lane_issuer_active {
            issuer.clone()
        } else {
            PrivateKeySigner::random()
        };
        let mut lane = LaneState::hydrate(
            pool_id,
            signer,
            handler.eth_signer.address(),
            U256::from(CAP),
            now + DAY,
            U256::from(1u64),
            Some([9u8; 65]),
            decdn_incentive::LaneChain::NONE,
        );
        lane.owner_sig = Some(sign_terms(CAP, now + DAY, &lane_issuer));
        handler
            .register_lane(TEST_DEPLOYMENT, lane)
            .expect("register lane");
        let offered = decdn_protocol::client::WireCapability {
            spending_cap: cap,
            expiry: now + lifetime,
            owner_signature: sign_terms(cap, now + lifetime, &issuer).to_vec(),
        };
        let outcome = funding_gates_with_capability(&handler, pool_id, signer, Some(offered)).await;
        assert_eq!(
            outcome.err().map(super::outcome::refusal_reason),
            refused,
            "{name}"
        );
    }
}

/// The funding gates of a request from `signer` on `pool_id` that carries
/// `capability`, if any, against `handler`'s fixed-owner pool view.
async fn funding_gates_with_capability(
    handler: &ClientHandler,
    pool_id: B256,
    signer: Address,
    capability: impl Into<Option<decdn_protocol::client::WireCapability>>,
) -> Result<super::admission::Funding, ServeRejectReason> {
    let req = decdn_protocol::client::StreamRequest {
        hash: [0x42; 32],
        namespace_id: decdn_protocol::client::NO_NAMESPACE,
        payment_pool: decdn_protocol::PoolAccount::eip155(421_614, [0x34; 20]),
        pool_id: pool_id.into(),
        byte_offset: 0,
        byte_len: 0,
        timestamp_us: 0,
    };
    let ext = decdn_protocol::client::StreamRequestExt {
        capability: capability.into(),
        ..Default::default()
    };
    let lane_key = LaneKey {
        pool_id,
        signer,
        provider: handler.eth_signer.address(),
    };
    handler
        .funding_gates(
            &req,
            &ext,
            TEST_DEPLOYMENT,
            Some(signer),
            Some(tid(lane_key)),
            1,
        )
        .await
}

/// A capability inside the expiry margin is refused `CapabilityExpired` before
/// it registers a lane, so a refused request leaves no lane in the pool store.
/// The same grant with an expiry past the margin registers its lane.
#[tokio::test]
async fn an_expiring_capability_is_refused_before_its_lane_registers() {
    let metrics = Arc::new(Metrics::new());
    let owner = PrivateKeySigner::random();
    let (handler, _dir) = handler_with_capability_intake(&metrics, owner.address()).await;
    let domain = TEST_DEPLOYMENT.voucher_domain();
    let pool_id = B256::repeat_byte(0x78);
    let signer = Address::repeat_byte(0x12);
    let spending_cap = 1_000_000u64;
    let now = handler.coarse_clock.unix_seconds();
    let margin = handler.capability_expiry_margin_secs;
    let wire = |expiry: u64| -> decdn_protocol::client::WireCapability {
        let signed_cap = Capability {
            signer,
            spending_cap,
            pool_id,
            expiry,
        }
        .sign(&owner, &domain)
        .expect("sign capability");
        decdn_protocol::client::WireCapability {
            spending_cap,
            expiry,
            owner_signature: signed_cap.signature.as_bytes().to_vec(),
        }
    };
    let lane_key = LaneKey {
        pool_id,
        signer,
        provider: handler.eth_signer.address(),
    };
    let store = handler
        .pool_route(TEST_DEPLOYMENT)
        .map(|route| Arc::clone(&route.store))
        .expect("route");
    let stored = || {
        store
            .load_all()
            .expect("load lanes")
            .iter()
            .any(|lane| lane.pool_id == pool_id && lane.signer == signer)
    };

    let refused = funding_gates_with_capability(&handler, pool_id, signer, wire(now + margin / 2))
        .await
        .err();
    assert_eq!(refused, Some(ServeRejectReason::CapabilityExpired));
    assert!(
        !handler.lanes.contains_key(&tid(lane_key)),
        "a refused grant must not register a live lane"
    );
    assert!(
        !stored(),
        "a refused grant must not record a lane in the pool store"
    );

    let funding =
        funding_gates_with_capability(&handler, pool_id, signer, wire(now + margin + 3_600))
            .await
            .expect("a grant past the margin is admitted");
    assert!(
        funding.known_lane.is_some(),
        "the admitted grant's lane is read"
    );
    assert!(
        stored(),
        "an admitted grant records its lane in the pool store"
    );
}

/// A [`FixedPoolView`] that counts its signer reads.
#[derive(Debug)]
struct SignerReadCountingView {
    owner: Address,
    signer_reads: AtomicUsize,
}

#[async_trait::async_trait]
impl crate::pool_view::PoolView for SignerReadCountingView {
    async fn status(
        &self,
        pool_id: B256,
        _priority: crate::pool_view::ReadPriority,
    ) -> Option<crate::pool_view::PoolStatus> {
        FixedPoolView { owner: self.owner }
            .status(pool_id, crate::pool_view::ReadPriority::Other)
            .await
    }

    async fn signer_authorization(
        &self,
        _pool_id: B256,
        _signer: Address,
        _priority: crate::pool_view::ReadPriority,
    ) -> Option<decdn_incentive::payment_pool::SignerAuthorization> {
        self.signer_reads.fetch_add(1, Ordering::SeqCst);
        Some(decdn_incentive::payment_pool::SignerAuthorization::Unregistered)
    }
}

/// #2770: a bound requester with no lane and no verified capability costs no
/// signer read. It refuses later as an unknown lane. A requester that presents
/// a verified capability reads its signer.
#[tokio::test]
async fn only_a_proven_requester_reads_its_signer() {
    let metrics = Arc::new(Metrics::new());
    let owner = PrivateKeySigner::random();
    let view = Arc::new(SignerReadCountingView {
        owner: owner.address(),
        signer_reads: AtomicUsize::new(0),
    });
    let (handler, _dir) = handler_with_pool_view(&metrics, Arc::clone(&view) as _).await;
    let pool_id = B256::repeat_byte(0x7a);
    let signer = Address::repeat_byte(0x13);
    let lane_key = LaneKey {
        pool_id,
        signer,
        provider: handler.eth_signer.address(),
    };
    let req = decdn_protocol::client::StreamRequest {
        hash: [0x42; 32],
        namespace_id: decdn_protocol::client::NO_NAMESPACE,
        payment_pool: decdn_protocol::PoolAccount::eip155(421_614, [0x34; 20]),
        pool_id: pool_id.into(),
        byte_offset: 0,
        byte_len: 0,
        timestamp_us: 0,
    };
    let unproven = handler
        .funding_gates(
            &req,
            &decdn_protocol::client::StreamRequestExt::default(),
            TEST_DEPLOYMENT,
            Some(signer),
            Some(tid(lane_key)),
            1,
        )
        .await
        .expect("the gates pass an unproven requester on to the lane check");
    assert!(unproven.known_lane.is_none());
    assert_eq!(
        view.signer_reads.load(Ordering::SeqCst),
        0,
        "no signer read"
    );

    let expiry = handler.coarse_clock.unix_seconds() + 86_400;
    let grant = Capability {
        signer,
        spending_cap: 1_000_000,
        pool_id,
        expiry,
    }
    .sign(&owner, &TEST_DEPLOYMENT.voucher_domain())
    .expect("sign capability");
    let capability = decdn_protocol::client::WireCapability {
        spending_cap: 1_000_000,
        expiry,
        owner_signature: grant.signature.as_bytes().to_vec(),
    };
    funding_gates_with_capability(&handler, pool_id, signer, capability)
        .await
        .expect("a verified capability is admitted");
    assert_eq!(
        view.signer_reads.load(Ordering::SeqCst),
        1,
        "a verified capability reads its signer"
    );
}

/// A view that records the priority of every admission read it answers, as
/// `(read, priority)`.
#[derive(Debug)]
struct PriorityRecordingView {
    owner: Address,
    issuer: Address,
    reads: std::sync::Mutex<Vec<(&'static str, crate::pool_view::ReadPriority)>>,
}

impl PriorityRecordingView {
    fn record(&self, read: &'static str, priority: crate::pool_view::ReadPriority) {
        self.reads.lock().expect("reads").push((read, priority));
    }
}

#[async_trait::async_trait]
impl crate::pool_view::PoolView for PriorityRecordingView {
    async fn status(
        &self,
        pool_id: B256,
        priority: crate::pool_view::ReadPriority,
    ) -> Option<crate::pool_view::PoolStatus> {
        self.record("pool", priority);
        FixedPoolView { owner: self.owner }
            .status(pool_id, priority)
            .await
    }

    async fn signer_authorization(
        &self,
        _pool_id: B256,
        _signer: Address,
        priority: crate::pool_view::ReadPriority,
    ) -> Option<decdn_incentive::payment_pool::SignerAuthorization> {
        self.record("signer", priority);
        Some(decdn_incentive::payment_pool::SignerAuthorization::Unregistered)
    }

    async fn issuer_valid_until(
        &self,
        _pool_id: B256,
        issuer: Address,
        priority: crate::pool_view::ReadPriority,
    ) -> Option<u64> {
        self.record("issuer", priority);
        Some(if issuer == self.issuer { u64::MAX } else { 0 })
    }
}

/// #3214: the pool and signer reads of a requester whose own lane has paid this
/// node go out ahead of the others. Nothing free ranks: not a lane, not a
/// voucher that opens a chain at zero, not another signer's paid lane on the
/// pool. The issuer read ranks only for the capability the paid lane holds,
/// since the requester picks the key that signs any other.
#[allow(clippy::too_many_lines, reason = "one table of cases and its loop")]
#[tokio::test]
async fn only_a_lane_that_has_paid_reads_first() {
    use crate::pool_view::ReadPriority::{Other, Paying};
    use decdn_incentive::LaneChain;

    /// The lane the node holds on the request's pool.
    struct Held {
        /// Whether it is the requester's own.
        own: bool,
        /// Whether it holds the capability the request presents.
        same_capability: bool,
        /// Whether it has an accepted voucher, its amount, and the chain it
        /// opened.
        voucher: Option<(u64, LaneChain)>,
    }
    let opened = LaneChain::opened(B256::repeat_byte(0x77), U256::from(5u64));
    let revealed = LaneChain {
        verified_index: 1,
        ..opened
    };
    let held = |own, same_capability, voucher| {
        Some(Held {
            own,
            same_capability,
            voucher,
        })
    };
    let cases = [
        ("no lane", None, Other, Other),
        ("no voucher", held(true, true, None), Other, Other),
        (
            "a voucher that opens a chain at zero",
            held(true, true, Some((0, opened))),
            Other,
            Other,
        ),
        (
            "another signer's paid lane",
            held(false, true, Some((1, opened))),
            Other,
            Other,
        ),
        (
            "a paid voucher",
            held(true, true, Some((1, LaneChain::NONE))),
            Paying,
            Paying,
        ),
        (
            "a paid chunk on a zero voucher",
            held(true, true, Some((0, revealed))),
            Paying,
            Paying,
        ),
        (
            "a paid lane and a new capability",
            held(true, false, Some((1, opened))),
            Paying,
            Other,
        ),
    ];
    for (name, held, lane_reads, issuer_read) in cases {
        let metrics = Arc::new(Metrics::new());
        let issuer = PrivateKeySigner::random();
        let view = Arc::new(PriorityRecordingView {
            owner: Address::repeat_byte(0x0A),
            issuer: issuer.address(),
            reads: std::sync::Mutex::default(),
        });
        let (handler, _dir) = handler_with_pool_view(&metrics, Arc::clone(&view) as _).await;
        let pool_id = B256::repeat_byte(0x7d);
        let signer = Address::repeat_byte(0x15);
        let expiry = handler.coarse_clock.unix_seconds() + 86_400;
        let grant = Capability {
            signer,
            spending_cap: 1_000_000,
            pool_id,
            expiry,
        }
        .sign(&issuer, &TEST_DEPLOYMENT.voucher_domain())
        .expect("sign capability");
        let owner_sig = grant.signature.as_bytes();
        if let Some(held) = held {
            let (amount, chain) = held.voucher.unwrap_or((0, LaneChain::NONE));
            let mut lane = LaneState::hydrate(
                pool_id,
                if held.own {
                    signer
                } else {
                    Address::repeat_byte(0x16)
                },
                handler.eth_signer.address(),
                U256::from(1_000_000u64),
                expiry,
                U256::from(amount),
                held.voucher.map(|_| [9u8; 65]),
                chain,
            );
            lane.owner_sig = Some(if held.same_capability {
                owner_sig
            } else {
                [8u8; 65]
            });
            handler
                .register_lane(TEST_DEPLOYMENT, lane)
                .expect("register lane");
        }
        let capability = decdn_protocol::client::WireCapability {
            spending_cap: 1_000_000,
            expiry,
            owner_signature: owner_sig.to_vec(),
        };
        let outcome = funding_gates_with_capability(&handler, pool_id, signer, capability).await;
        assert!(outcome.is_ok(), "{name}: admitted, got {:?}", outcome.err());
        assert_eq!(
            *view.reads.lock().expect("reads"),
            [
                ("pool", lane_reads),
                ("issuer", issuer_read),
                ("signer", lane_reads)
            ],
            "{name}"
        );
    }
}

/// A [`FixedPoolView`] whose signers are all registered on fixed terms.
#[derive(Debug)]
struct RegisteredSignerView {
    owner: Address,
    cap: u64,
    expiry: u64,
    spent: u64,
}

#[async_trait::async_trait]
impl crate::pool_view::PoolView for RegisteredSignerView {
    async fn status(
        &self,
        pool_id: B256,
        _priority: crate::pool_view::ReadPriority,
    ) -> Option<crate::pool_view::PoolStatus> {
        FixedPoolView { owner: self.owner }
            .status(pool_id, crate::pool_view::ReadPriority::Other)
            .await
    }

    async fn signer_authorization(
        &self,
        _pool_id: B256,
        _signer: Address,
        _priority: crate::pool_view::ReadPriority,
    ) -> Option<decdn_incentive::payment_pool::SignerAuthorization> {
        Some(
            decdn_incentive::payment_pool::SignerAuthorization::Registered {
                cap: self.cap,
                expiry: self.expiry,
                spent: self.spent,
            },
        )
    }
}

/// A [`RegisteredSignerView`] that answers each lane read with `paid` and
/// records it.
#[derive(Debug)]
struct PaidLaneView {
    signer: RegisteredSignerView,
    paid: Option<u64>,
    reads: std::sync::Mutex<Vec<(LaneKey, crate::pool_view::ReadPriority)>>,
}

#[async_trait::async_trait]
impl crate::pool_view::PoolView for PaidLaneView {
    async fn status(
        &self,
        pool_id: B256,
        priority: crate::pool_view::ReadPriority,
    ) -> Option<crate::pool_view::PoolStatus> {
        self.signer.status(pool_id, priority).await
    }

    async fn signer_authorization(
        &self,
        pool_id: B256,
        signer: Address,
        priority: crate::pool_view::ReadPriority,
    ) -> Option<decdn_incentive::payment_pool::SignerAuthorization> {
        self.signer
            .signer_authorization(pool_id, signer, priority)
            .await
    }

    async fn lane_paid(
        &self,
        lane: LaneKey,
        priority: crate::pool_view::ReadPriority,
    ) -> Option<u64> {
        self.reads.lock().expect("reads").push((lane, priority));
        self.paid
    }
}

/// A lane this node holds no record of starts at what the chain paid on it,
/// with nothing left to claim and nothing owed. The node reads that amount once,
/// and only for a signer that has spent. A read that fails registers no lane.
#[tokio::test]
async fn an_unrecorded_lane_starts_at_what_the_chain_paid() {
    const CAP: u64 = 1_000_000;
    struct Case {
        name: &'static str,
        spent: u64,
        paid: Option<u64>,
        reads: usize,
        /// The amount the registered lane starts at, or `None` for a refusal.
        starts_at: Option<u64>,
    }
    let case = |name, spent, paid, reads, starts_at| Case {
        name,
        spent,
        paid,
        reads,
        starts_at,
    };
    for Case {
        name,
        spent,
        paid,
        reads,
        starts_at,
    } in [
        case("no spend, no read", 0, None, 0, Some(0)),
        case("paid here", 700, Some(400), 1, Some(400)),
        case("paid at other nodes", 700, Some(0), 1, Some(0)),
        case("a failed read", 700, None, 1, None),
    ] {
        let metrics = Arc::new(Metrics::new());
        let owner = PrivateKeySigner::random();
        let expiry = crate::payment_settlement::unix_now() + 24 * 3_600;
        let view = Arc::new(PaidLaneView {
            signer: RegisteredSignerView {
                owner: owner.address(),
                cap: CAP,
                expiry,
                spent,
            },
            paid,
            reads: std::sync::Mutex::default(),
        });
        let (handler, _dir) = handler_with_pool_view(&metrics, Arc::clone(&view) as _).await;
        let pool_id = B256::repeat_byte(0x7c);
        let signer = Address::repeat_byte(0x17);
        let grant = Capability {
            signer,
            spending_cap: CAP,
            pool_id,
            expiry,
        }
        .sign(&owner, &TEST_DEPLOYMENT.voucher_domain())
        .expect("sign capability");
        let capability = decdn_protocol::client::WireCapability {
            spending_cap: CAP,
            expiry,
            owner_signature: grant.signature.as_bytes().to_vec(),
        };
        let lane_key = LaneKey {
            pool_id,
            signer,
            provider: handler.eth_signer.address(),
        };

        // The second request finds the lane of the first, or no lane again.
        let outcome =
            funding_gates_with_capability(&handler, pool_id, signer, capability.clone()).await;
        assert_eq!(
            *view.reads.lock().expect("reads"),
            vec![(lane_key, crate::pool_view::ReadPriority::Other); reads],
            "{name}"
        );
        let Some(starts_at) = starts_at else {
            assert_eq!(
                outcome.err(),
                Some(ServeRejectReason::PoolUnconfirmed),
                "{name}"
            );
            assert!(!handler.lanes.contains_key(&tid(lane_key)), "{name}");
            continue;
        };
        let lane = outcome
            .expect("admitted")
            .known_lane
            .expect("the capability registers its lane");
        {
            let lane = lane.lock().await;
            let starts_at = U256::from(starts_at);
            assert_eq!(lane.state.last_amount(), starts_at, "{name}");
            assert_eq!(lane.state.paid_cumulative, starts_at, "{name}");
            assert_eq!(lane.claimed, starts_at, "{name}: no stream can claim it");
            assert_eq!(lane.state.owed(), U256::ZERO, "{name}");
            assert_eq!(lane.state.last_signature(), None, "{name}");
        }
        funding_gates_with_capability(&handler, pool_id, signer, capability)
            .await
            .expect("admitted on the held lane");
        assert_eq!(
            view.reads.lock().expect("reads").len(),
            reads,
            "{name}: a held lane reads nothing"
        );
    }
}

/// A lane that starts at a paid amount keeps it, and its claimed mark, across a
/// restart: the store holds the amount with no signature.
#[tokio::test]
async fn a_lane_at_a_paid_amount_loads_with_nothing_to_claim() {
    let mut lane = LaneState::hydrate(
        B256::repeat_byte(0x21),
        Address::repeat_byte(0x33),
        Address::repeat_byte(0x55),
        U256::MAX,
        u64::MAX,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    );
    lane.start_at_paid(U256::from(3_000u64));
    let store = Arc::new(decdn_incentive::store::MemoryPoolStateStore::new());
    store.record(&lane).expect("record the lane");
    let (handler, _dir) = handler_over_store(&Arc::new(Metrics::new()), store).await;

    let loaded = handler
        .lanes
        .get(&tid(lane.key()))
        .map(|e| Arc::clone(e.value()))
        .expect("the handler loads the stored lane");
    let loaded = loaded.lock().await;
    assert_eq!(loaded.state.last_amount(), U256::from(3_000u64));
    assert_eq!(loaded.claimed, U256::from(3_000u64));
}

/// A signer whose registration is spent or expired is served on a capability
/// the node can land: one its lane takes whole. The lane then holds that
/// capability, in memory and in the store. A refused request changes no lane.
#[allow(clippy::too_many_lines, reason = "one table of cases and its loop")]
#[tokio::test]
async fn a_capability_the_lane_takes_raises_a_dead_registration() {
    const CAP: u64 = 1_000_000;
    /// What the node holds of the first capability, if it holds a lane at all,
    /// and what the request presents, each as a cap and hours to expiry.
    struct Case {
        name: &'static str,
        held: Option<(u64, u64)>,
        presented: (u64, u64),
        by_owner: bool,
        admitted: bool,
    }
    let case = |name, held, presented, by_owner, admitted| Case {
        name,
        held,
        presented,
        by_owner,
        admitted,
    };
    let cases = [
        case("no lane", None, (2 * CAP, 48), true, true),
        case("a held lane", Some((CAP, 24)), (2 * CAP, 48), true, true),
        // The lane already holds it, and no redemption has landed it yet.
        case(
            "held, not landed",
            Some((2 * CAP, 48)),
            (2 * CAP, 48),
            true,
            true,
        ),
        case("the same again", Some((CAP, 24)), (CAP, 24), true, false),
        case("no lane, spent cap", None, (CAP, 24), true, false),
        case("smaller", Some((CAP, 24)), (CAP / 2, 24), true, false),
        case("crossed", Some((CAP, 24)), (2 * CAP, 23), true, false),
        case("expiring", Some((CAP, 24)), (2 * CAP, 0), true, false),
        case("no owner", Some((CAP, 24)), (2 * CAP, 48), false, false),
    ];
    for Case {
        name,
        held,
        presented,
        by_owner,
        admitted,
    } in cases
    {
        let metrics = Arc::new(Metrics::new());
        let owner = PrivateKeySigner::random();
        let now = crate::payment_settlement::unix_now();
        // Every micro-USDC of the first capability is spent at other nodes.
        let view = Arc::new(RegisteredSignerView {
            owner: owner.address(),
            cap: CAP,
            expiry: now + 24 * 3_600,
            spent: CAP,
        });
        let (handler, _dir) = handler_with_pool_view(&metrics, view).await;
        let pool_id = B256::repeat_byte(0x7b);
        let signer = Address::repeat_byte(0x14);
        let wire = |(spending_cap, hours): (u64, u64), key: &PrivateKeySigner| {
            let expiry = now + hours * 3_600;
            let grant = Capability {
                signer,
                spending_cap,
                pool_id,
                expiry,
            }
            .sign(key, &TEST_DEPLOYMENT.voucher_domain())
            .expect("sign capability");
            decdn_protocol::client::WireCapability {
                spending_cap,
                expiry,
                owner_signature: grant.signature.as_bytes().to_vec(),
            }
        };
        if let Some(held) = held {
            let held = wire(held, &owner);
            intake(
                &handler,
                TEST_DEPLOYMENT,
                pool_id,
                signer,
                owner.address(),
                &held,
            )
            .await;
        }
        let key = tid(LaneKey {
            pool_id,
            signer,
            provider: handler.eth_signer.address(),
        });
        let store = handler
            .pool_route(TEST_DEPLOYMENT)
            .map(|route| Arc::clone(&route.store))
            .expect("route");
        let terms = |lane: &LaneState| (lane.cap, lane.expiry, lane.owner_sig);
        let stored = || store.get(key.key).expect("read lane").as_ref().map(terms);
        let before = stored();

        let key_used = if by_owner {
            owner.clone()
        } else {
            PrivateKeySigner::random()
        };
        let offered = wire(presented, &key_used);
        let offered_terms = (
            U256::from(offered.spending_cap),
            offered.expiry,
            <[u8; 65]>::try_from(offered.owner_signature.as_slice()).ok(),
        );
        let outcome = funding_gates_with_capability(&handler, pool_id, signer, offered).await;
        let after = stored();
        let lane = handler.lanes.get(&key).map(|e| Arc::clone(e.value()));
        let live = match lane {
            Some(lane) => Some(terms(&lane.lock().await.state)),
            None => None,
        };
        assert_eq!(live, after, "{name}: memory and store agree");
        if admitted {
            assert!(outcome.is_ok(), "{name}: admitted, got {:?}", outcome.err());
            assert_eq!(after, Some(offered_terms), "{name}: the lane takes it");
        } else {
            assert_eq!(
                outcome.err(),
                Some(ServeRejectReason::SignerCapExhausted),
                "{name}"
            );
            assert_eq!(after, before, "{name}: a refusal changes no lane");
        }
    }
}

/// A capability with a later expiry serves a lane whose own capability is
/// inside the expiry margin, and on a registration that has expired.
#[tokio::test]
async fn a_later_expiry_serves_a_lane_whose_capability_ran_out() {
    let metrics = Arc::new(Metrics::new());
    let owner = PrivateKeySigner::random();
    let now = crate::payment_settlement::unix_now();
    let view = Arc::new(RegisteredSignerView {
        owner: owner.address(),
        cap: 1_000_000,
        expiry: now,
        spent: 0,
    });
    let (handler, _dir) = handler_with_pool_view(&metrics, view).await;
    let pool_id = B256::repeat_byte(0x7c);
    let signer = Address::repeat_byte(0x15);
    let mut lane = LaneState::hydrate(
        pool_id,
        signer,
        handler.eth_signer.address(),
        U256::from(1_000_000u64),
        now,
        U256::from(500u64),
        Some([9u8; 65]),
        decdn_incentive::LaneChain::NONE,
    );
    lane.owner_sig = Some([8u8; 65]);
    handler
        .register_lane(TEST_DEPLOYMENT, lane)
        .expect("register lane");
    let expiry = now + 86_400;
    let grant = Capability {
        signer,
        spending_cap: 1_000_000,
        pool_id,
        expiry,
    }
    .sign(&owner, &TEST_DEPLOYMENT.voucher_domain())
    .expect("sign capability");
    let funding = funding_gates_with_capability(
        &handler,
        pool_id,
        signer,
        decdn_protocol::client::WireCapability {
            spending_cap: 1_000_000,
            expiry,
            owner_signature: grant.signature.as_bytes().to_vec(),
        },
    )
    .await
    .expect("a later expiry is admitted");
    let lane = funding.known_lane.expect("the request's lane");
    let state = lane.lock().await.state.clone();
    assert_eq!(state.expiry, expiry);
    assert_eq!(
        state.last_amount(),
        U256::from(500u64),
        "the voucher watermark stays (#527)"
    );
}

/// #2770, #3275: the lane GC drops a lane that has paid nothing once it is old,
/// whatever its capability expiry, from the live map and the pool store. A
/// voucher that only opens a chain at zero pays nothing. This pass keeps a young
/// lane, a lane with a claim worth more than zero, redeemed or not, and a lane a
/// stream still holds.
#[tokio::test]
async fn old_unpaid_lanes_are_dropped() {
    use decdn_incentive::LaneChain;

    let metrics = Arc::new(Metrics::new());
    let (handler, _dir) = handler_with_capability_intake(&metrics, Address::ZERO).await;
    let provider = handler.eth_signer.address();
    let pool_id = B256::repeat_byte(0x79);
    let lane = |signer: u8, voucher: Option<(u64, LaneChain)>| {
        let (amount, chain) = voucher.unwrap_or((0, LaneChain::NONE));
        LaneState::hydrate(
            pool_id,
            Address::repeat_byte(signer),
            provider,
            U256::from(1_000_000u64),
            u64::MAX,
            U256::from(amount),
            voucher.map(|_| [9u8; 65]),
            chain,
        )
    };
    let opened = LaneChain::opened(B256::repeat_byte(0x77), U256::from(5u64));
    let revealed = LaneChain {
        verified_index: 1,
        ..opened
    };
    let unused = lane(1, None);
    let paid = lane(2, Some((1, LaneChain::NONE)));
    let held = lane(3, None);
    let opened_at_zero = lane(4, Some((0, opened)));
    let paid_by_chunk = lane(5, Some((0, revealed)));
    let mut redeemed = lane(6, Some((1, LaneChain::NONE)));
    redeemed.paid_cumulative = redeemed.owed();
    for state in [
        &unused,
        &paid,
        &held,
        &opened_at_zero,
        &paid_by_chunk,
        &redeemed,
    ] {
        handler
            .register_lane(TEST_DEPLOYMENT, state.clone())
            .expect("register lane");
    }
    let live = |state: &LaneState| handler.lanes.contains_key(&tid(state.key()));
    let stream_handle = handler
        .lanes
        .get(&tid(held.key()))
        .map(|e| Arc::clone(e.value()))
        .expect("held lane");

    let young = handler
        .forget_unpaid_lanes(TEST_DEPLOYMENT, std::time::Duration::from_secs(3_600))
        .await;
    assert_eq!(young, 0, "a lane younger than the age is kept");

    let dropped = handler
        .forget_unpaid_lanes(TEST_DEPLOYMENT, std::time::Duration::ZERO)
        .await;
    assert!(!live(&unused), "the old unused lane is dropped");
    assert!(
        !live(&opened_at_zero),
        "a voucher that opens a chain at zero holds no claim"
    );
    assert!(live(&paid), "a lane with a paid voucher holds a claim");
    assert!(
        live(&paid_by_chunk),
        "a chunk proved on a zero voucher is a claim"
    );
    assert!(
        live(&redeemed),
        "a redeemed lane guards against a replay of its vouchers"
    );
    assert!(live(&held), "a lane a stream holds is kept");
    assert_eq!(dropped, 2);
    drop(stream_handle);
    let store = handler
        .pool_route(TEST_DEPLOYMENT)
        .map(|route| Arc::clone(&route.store))
        .expect("route");
    let mut stored: Vec<Address> = store
        .load_all()
        .expect("load lanes")
        .iter()
        .map(|lane| lane.signer)
        .collect();
    stored.sort_unstable();
    assert_eq!(
        stored,
        [2u8, 3, 5, 6].map(Address::repeat_byte),
        "the dropped lanes leave the pool store"
    );
    let text = metrics.encode().expect("metrics encode");
    assert!(
        text.contains("decdn_lanes_dropped_unpaid_total 2"),
        "the drops are counted:\n{text}"
    );
    assert!(
        text.contains("decdn_lanes_open 4"),
        "the gauge counts the kept lanes:\n{text}"
    );
}

/// An unpaid lane loaded from disk has no known age, so the lane GC drops it at
/// any age limit: such lanes do not pile up across restarts.
#[tokio::test]
async fn an_unpaid_lane_loaded_from_disk_is_dropped_at_any_age_limit() {
    let lane = LaneState::hydrate(
        B256::repeat_byte(0x79),
        Address::repeat_byte(1),
        Address::repeat_byte(2),
        U256::from(1_000_000u64),
        u64::MAX,
        U256::ZERO,
        Some([9u8; 65]),
        decdn_incentive::LaneChain::opened(B256::repeat_byte(0x77), U256::from(5u64)),
    );
    let store = Arc::new(decdn_incentive::store::MemoryPoolStateStore::new());
    store.record(&lane).expect("record the stored lane");
    let (handler, _dir) = handler_over_store(&Arc::new(Metrics::new()), store).await;
    assert!(handler.lanes.contains_key(&tid(lane.key())));

    let dropped = handler
        .forget_unpaid_lanes(TEST_DEPLOYMENT, std::time::Duration::from_secs(3_600))
        .await;
    assert_eq!(dropped, 1);
}

/// A lane on pool `0x79` whose chain has proved `chunks` chunks of five on a
/// voucher of `amount`.
fn chain_lane(amount: u64, chunks: u8) -> LaneState {
    LaneState::hydrate(
        B256::repeat_byte(0x79),
        Address::repeat_byte(1),
        Address::repeat_byte(2),
        U256::from(1_000_000u64),
        u64::MAX,
        U256::from(amount),
        Some([9u8; 65]),
        decdn_incentive::LaneChain {
            verified_index: chunks,
            ..decdn_incentive::LaneChain::opened(B256::repeat_byte(0x77), U256::from(5u64))
        },
    )
}

/// #3277: a dust lane goes from the live map and the pool store only while its
/// whole claim, the chunks its chain has proved included, stands where the sweep
/// found it, and while no stream holds it.
#[tokio::test]
async fn a_dust_lane_is_dropped_at_its_swept_claim_while_no_stream_holds_it() {
    let lane = chain_lane(10, 2);
    let id = tid(lane.key());
    let store = Arc::new(decdn_incentive::MemoryPoolStateStore::new());
    store.record(&lane).expect("record the lane");
    let metrics = Arc::new(Metrics::new());
    let (handler, _dir) =
        handler_over_store(&metrics, Arc::clone(&store) as Arc<dyn PoolStateStore>).await;
    let drop_at = |owed: u64| handler.forget_dust_lane(id, U256::from(owed));

    assert!(
        !drop_at(10).await.expect("drop"),
        "the voucher's amount alone is not the claim"
    );
    let stream_handle = handler.lanes.get(&id).map(|e| Arc::clone(e.value()));
    assert!(!drop_at(20).await.expect("drop"), "a stream holds the lane");
    drop(stream_handle);
    assert!(store.get(lane.key()).expect("read the row").is_some());

    assert!(drop_at(20).await.expect("drop"));
    assert!(!handler.lanes.contains_key(&id));
    assert!(store.get(lane.key()).expect("read the row").is_none());
    assert!(!drop_at(20).await.expect("drop"), "the lane is gone");
    let text = metrics.encode().expect("metrics encode");
    assert!(text.contains("decdn_lanes_open 0"), "{text}");
}

/// A lane store whose `forget` always fails.
struct FailingForgetStore {
    inner: decdn_incentive::MemoryPoolStateStore,
}

impl PoolStateStore for FailingForgetStore {
    fn load_all(&self) -> Result<Vec<LaneState>, StoreError> {
        self.inner.load_all()
    }

    fn record(&self, state: &LaneState) -> Result<(), StoreError> {
        self.inner.record(state)
    }

    fn forget(&self, _key: LaneKey) -> Result<(), StoreError> {
        Err(StoreError::Backend("forget refused".into()))
    }

    fn get(&self, key: LaneKey) -> Result<Option<LaneState>, StoreError> {
        self.inner.get(key)
    }
}

/// A lane whose row the store refuses to drop stays live, and neither cleanup
/// pass counts it as dropped.
#[tokio::test]
async fn a_lane_the_store_refuses_to_drop_is_kept() {
    let unpaid = chain_lane(0, 0);
    let store = Arc::new(FailingForgetStore {
        inner: decdn_incentive::MemoryPoolStateStore::new(),
    });
    store.record(&unpaid).expect("record the lane");
    let metrics = Arc::new(Metrics::new());
    let (handler, _dir) = handler_over_store(&metrics, store as Arc<dyn PoolStateStore>).await;

    let dropped = handler
        .forget_unpaid_lanes(TEST_DEPLOYMENT, std::time::Duration::ZERO)
        .await;
    assert_eq!(dropped, 0);
    let dust = handler
        .forget_dust_lane(tid(unpaid.key()), U256::ZERO)
        .await;
    assert!(dust.is_err(), "the caller learns of the refusal");
    assert!(handler.lanes.contains_key(&tid(unpaid.key())));
    let text = metrics.encode().expect("metrics encode");
    for line in ["decdn_lanes_dropped_unpaid_total 0", "decdn_lanes_open 1"] {
        assert!(text.lines().any(|l| l == line), "{line}\n{text}");
    }
}

/// Every `reason` label of `decdn_capability_intake_dropped_total`.
const INTAKE_DROP_LABELS: [&str; 7] = [
    "expiry_zero",
    "not_eoa_signature",
    "malformed_signature",
    "wrong_owner",
    "issuer_unconfirmed",
    "invalid_signature",
    "store_failed",
];

/// Assert that `decdn_capability_intake_dropped_total` reads one on `dropped`
/// and zero on every other `reason`, or zero on every `reason` for `None`.
fn assert_intake_dropped(metrics: &Metrics, dropped: Option<&str>) {
    let text = metrics.encode().expect("metrics encode");
    for label in INTAKE_DROP_LABELS {
        let want = u64::from(dropped == Some(label));
        let line = format!("decdn_capability_intake_dropped_total{{reason=\"{label}\"}} {want}");
        assert!(
            text.lines().any(|l| l == line),
            "after drop {dropped:?}, expected `{line}`:\n{text}"
        );
    }
}

/// The wire form of `capability`, with its owner signature from `key`.
fn signed_wire(
    key: &PrivateKeySigner,
    capability: Capability,
) -> decdn_protocol::client::WireCapability {
    let domain = TEST_DEPLOYMENT.voucher_domain();
    let signed = capability.sign(key, &domain).expect("sign capability");
    decdn_protocol::client::WireCapability {
        spending_cap: signed.capability.spending_cap,
        expiry: signed.capability.expiry,
        owner_signature: signed.signature.as_bytes().to_vec(),
    }
}

/// Present the capability that `make` builds from a valid grant to an intake
/// whose pool owner is `owner`. Assert that intake drops it: no lane in the map
/// or the store, one count on `label`, and none on any other `reason` (#2631).
async fn assert_intake_drop(
    label: &str,
    make: impl FnOnce(&PrivateKeySigner, Capability) -> decdn_protocol::client::WireCapability,
) {
    let metrics = Arc::new(Metrics::new());
    let owner = PrivateKeySigner::random();
    let (handler, _dir) = handler_with_capability_intake(&metrics, owner.address()).await;
    let pool_id = B256::repeat_byte(0x5A);
    let signer = Address::repeat_byte(0x5B);
    let wire = make(
        &owner,
        Capability {
            signer,
            spending_cap: 1_000_000,
            pool_id,
            expiry: 1_900_000_000,
        },
    );
    intake(
        &handler,
        TEST_DEPLOYMENT,
        pool_id,
        signer,
        owner.address(),
        &wire,
    )
    .await;

    let lane_key = LaneKey {
        pool_id,
        signer,
        provider: handler.eth_signer.address(),
    };
    assert!(
        !handler.lanes.contains_key(&LaneId {
            deployment: TEST_DEPLOYMENT,
            key: lane_key,
        }),
        "a {label} drop registers no lane"
    );
    let store = &handler
        .pool_route(TEST_DEPLOYMENT)
        .expect("the test pool is routed")
        .store;
    assert!(
        matches!(store.get(lane_key), Ok(None)),
        "a {label} drop never reaches the lane store"
    );
    assert_intake_dropped(&metrics, Some(label));
}

#[tokio::test]
async fn intake_counts_a_zero_expiry_drop() {
    assert_intake_drop("expiry_zero", |owner, capability| {
        signed_wire(
            owner,
            Capability {
                expiry: 0,
                ..capability
            },
        )
    })
    .await;
}

/// A 64-byte owner signature is not an EOA signature the node can recover.
#[tokio::test]
async fn intake_counts_a_non_eoa_signature_drop() {
    assert_intake_drop("not_eoa_signature", |owner, capability| {
        let mut wire = signed_wire(owner, capability);
        wire.owner_signature.truncate(64);
        wire
    })
    .await;
}

/// A recovery byte outside `{0, 1, 27, 28, 35..}` does not parse.
#[tokio::test]
async fn intake_counts_a_malformed_signature_drop() {
    assert_intake_drop("malformed_signature", |owner, capability| {
        let mut wire = signed_wire(owner, capability);
        if let Some(v) = wire.owner_signature.last_mut() {
            *v = 5;
        }
        wire
    })
    .await;
}

#[tokio::test]
async fn intake_counts_a_wrong_owner_drop() {
    assert_intake_drop("wrong_owner", |_, capability| {
        signed_wire(&PrivateKeySigner::random(), capability)
    })
    .await;
}

/// A lane store whose `record` always fails.
struct FailingRecordStore {
    inner: decdn_incentive::MemoryPoolStateStore,
}

impl PoolStateStore for FailingRecordStore {
    fn load_all(&self) -> Result<Vec<LaneState>, StoreError> {
        self.inner.load_all()
    }

    fn record(&self, _state: &LaneState) -> Result<(), StoreError> {
        Err(StoreError::Backend("record refused".into()))
    }

    fn forget(&self, key: LaneKey) -> Result<(), StoreError> {
        self.inner.forget(key)
    }

    fn get(&self, key: LaneKey) -> Result<Option<LaneState>, StoreError> {
        self.inner.get(key)
    }
}

/// A verified grant whose lane the store refuses to record registers no lane
/// and counts on `store_failed` only (#2824).
#[tokio::test]
async fn intake_counts_a_lane_store_failure() {
    let metrics = Arc::new(Metrics::new());
    let store = Arc::new(FailingRecordStore {
        inner: decdn_incentive::MemoryPoolStateStore::new(),
    });
    let (handler, _dir) = handler_over_store(&metrics, store as Arc<dyn PoolStateStore>).await;
    let owner = PrivateKeySigner::random();
    let pool_id = B256::repeat_byte(0x5C);
    let signer = Address::repeat_byte(0x5D);
    let wire = signed_wire(
        &owner,
        Capability {
            signer,
            spending_cap: 1_000_000,
            pool_id,
            expiry: 1_900_000_000,
        },
    );
    intake(
        &handler,
        TEST_DEPLOYMENT,
        pool_id,
        signer,
        owner.address(),
        &wire,
    )
    .await;

    let lane_key = LaneKey {
        pool_id,
        signer,
        provider: handler.eth_signer.address(),
    };
    assert!(
        !handler.lanes.contains_key(&LaneId {
            deployment: TEST_DEPLOYMENT,
            key: lane_key,
        }),
        "a lane the store refuses never enters the live map"
    );
    assert_intake_dropped(&metrics, Some("store_failed"));
}

/// A signature with `r = s = 0` parses but recovers to no address.
#[tokio::test]
async fn intake_counts_an_invalid_signature_drop() {
    assert_intake_drop("invalid_signature", |owner, capability| {
        let mut wire = signed_wire(owner, capability);
        if let Some((v, rs)) = wire.owner_signature.split_last_mut() {
            rs.fill(0);
            *v = 27;
        }
        wire
    })
    .await;
}

/// #2835: a capability whose owner signature carries a raw-parity recovery
/// byte (0/1) is accepted — recovery proves the owner either way — and the
/// lane stores the canonical form (v = 27 + parity), never the raw wire
/// bytes: on-chain `ecrecover` returns `address(0)` for v ∉ {27, 28}, so the
/// raw form forwarded into a `CapabilityReg` would revert every `redeemMany`
/// the lane joins.
#[tokio::test]
async fn intake_stores_a_raw_parity_owner_signature_canonicalized() {
    let metrics = Arc::new(Metrics::new());
    let owner = PrivateKeySigner::random();
    let (handler, _dir) = handler_with_capability_intake(&metrics, owner.address()).await;
    let pool_id = B256::repeat_byte(0x6A);
    let signer = Address::repeat_byte(0x6B);
    let mut wire = signed_wire(
        &owner,
        Capability {
            signer,
            spending_cap: 1_000_000,
            pool_id,
            expiry: 1_900_000_000,
        },
    );
    let canonical: [u8; 65] = wire
        .owner_signature
        .clone()
        .try_into()
        .expect("a 65-byte owner signature");
    let canonical_v = canonical.last().copied().expect("a non-empty signature");
    assert!(
        canonical_v == 27 || canonical_v == 28,
        "signing emits the canonical form"
    );
    let v = wire
        .owner_signature
        .last_mut()
        .expect("a non-empty signature");
    *v = canonical_v - 27; // the raw-parity (0/1) wire form an off-spec client sends

    intake(
        &handler,
        TEST_DEPLOYMENT,
        pool_id,
        signer,
        owner.address(),
        &wire,
    )
    .await;

    let lane_key = LaneKey {
        pool_id,
        signer,
        provider: handler.eth_signer.address(),
    };
    assert_eq!(
        lane_owner_sig(&handler, &lane_key).await,
        Some(canonical),
        "a raw-parity capability registers its lane with the canonical v = 27 + parity"
    );
}

/// #1789 item 2: the verification cache returns the cached recovery for an
/// identical repeat, treats a tampered signature as a miss (ecrecover is
/// keyed on the full signed material, so a different signature can never
/// be served a stale owner), and never lets the map exceed its capacity.
#[test]
fn capability_verify_cache_repeat_hits_tampered_misses_and_is_bounded() {
    let mut cache = CapabilityVerifyCache::with_capacity(2);
    let hash = B256::repeat_byte(0xAB);
    let sig = [0x10u8; 65];
    let owner = Address::repeat_byte(0x42);
    assert_eq!(cache.get(hash, sig), None, "a cold lookup misses");
    cache.insert(hash, sig, CapabilityVerifyOutcome::Owner(owner));
    assert_eq!(
        cache.get(hash, sig),
        Some(CapabilityVerifyOutcome::Owner(owner)),
        "an identical repeat hits the cache"
    );
    let tampered = {
        let mut bytes = sig;
        bytes[0] ^= 0x01;
        bytes
    };
    assert_eq!(
        cache.get(hash, tampered),
        None,
        "a tampered signature is a different key, never served from cache"
    );
    cache.insert(hash, tampered, CapabilityVerifyOutcome::Invalid);
    // Touch the original so it is the MRU entry; the tampered one is now
    // least-recently-used and is what a third insert must displace.
    assert_eq!(
        cache.get(hash, sig),
        Some(CapabilityVerifyOutcome::Owner(owner)),
        "the original is still cached before the eviction"
    );
    let other_hash = B256::repeat_byte(0xCD);
    cache.insert(
        other_hash,
        [0x20u8; 65],
        CapabilityVerifyOutcome::Owner(Address::repeat_byte(0x99)),
    );
    assert_eq!(cache.len(), 2, "capacity is never exceeded");
    assert_eq!(
        cache.get(hash, tampered),
        None,
        "eviction takes the least-recently-used entry"
    );
    assert_eq!(
        cache.get(hash, sig),
        Some(CapabilityVerifyOutcome::Owner(owner)),
        "the recently-used entry survives the eviction"
    );
}

/// #1789 item 2: a malformed signature is cached as `Invalid` and re-served
/// as `Invalid` — never as a recovered owner, and never as a hit that
/// bypasses the pool-owner comparison. `recover_owner` rejects high-`s` up
/// front (#836) so the off-chain accept-set matches the on-chain verifiable
/// set; a regression that mapped a recovery failure onto `Owner(ZERO)` or
/// cached a boolean verdict would let a malleable capability through
/// off-chain and revert `redeemMany` on-chain.
#[allow(clippy::similar_names)] // signer/signed pair up clearly here
#[tokio::test]
async fn high_s_capability_is_dropped_and_cached_as_invalid() {
    // secp256k1 group order `n`, for building the malleable high-`s` twin
    // `(r, n - s, !v)` below. The twin recovers the SAME signer, so a
    // rejection is specifically about canonicalization (#836), not a wrong
    // owner.
    const SECP256K1N: U256 = U256::from_be_bytes([
        0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
        0xfe, 0xba, 0xae, 0xdc, 0xe6, 0xaf, 0x48, 0xa0, 0x3b, 0xbf, 0xd2, 0x5e, 0x8c, 0xd0, 0x36,
        0x41, 0x41,
    ]);

    let metrics = Arc::new(Metrics::new());
    let owner = PrivateKeySigner::random();
    let (handler, _dir) = handler_with_capability_intake(&metrics, owner.address()).await;
    let domain = TEST_DEPLOYMENT.voucher_domain();
    let pool_id = B256::repeat_byte(0x12);
    let signer = Address::repeat_byte(0x34);
    let lane_key = LaneKey {
        pool_id,
        signer,
        provider: handler.eth_signer.address(),
    };
    let signed = Capability {
        signer,
        spending_cap: 1_000_000u64,
        pool_id,
        expiry: 1_900_000_000,
    }
    .sign(&owner, &domain)
    .expect("sign capability");
    let twin = alloy::primitives::Signature::new(
        signed.signature.r(),
        SECP256K1N - signed.signature.s(),
        !signed.signature.v(),
    );
    let bytes = twin.as_bytes();

    let wire = decdn_protocol::client::WireCapability {
        spending_cap: signed.capability.spending_cap,
        expiry: signed.capability.expiry,
        owner_signature: bytes.to_vec(),
    };
    intake(
        &handler,
        TEST_DEPLOYMENT,
        pool_id,
        signer,
        owner.address(),
        &wire,
    )
    .await;
    intake(
        &handler,
        TEST_DEPLOYMENT,
        pool_id,
        signer,
        owner.address(),
        &wire,
    )
    .await;

    assert!(
        !handler.lanes.contains_key(&tid(lane_key)),
        "a malformed capability never registers a lane (nor captures material)"
    );
    assert_eq!(
        lane_owner_sig(&handler, &lane_key).await,
        None,
        "a malformed capability captures no owner_sig"
    );
    let cached = handler
        .capability_verify_cache
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(signed.capability.signing_hash(&domain), bytes);
    assert_eq!(
        cached,
        Some(CapabilityVerifyOutcome::Invalid),
        "the malformed recovery is cached as Invalid, so the repeat skips the ecrecover"
    );
}

/// #1789 item 2: a client that re-sends the same capability (the
/// documented recovery path) hits the verification cache instead of paying a
/// fresh `ecrecover`, and the genuine grant lands on the lane record. A
/// tampered re-send — same payload, different signature — misses the cache,
/// re-verifies, recovers a different owner, and is dropped without disturbing
/// the genuine `owner_sig` already on the lane.
#[allow(clippy::similar_names)] // signer/signed/signature pair up clearly here
#[tokio::test]
async fn repeat_capability_send_hits_verify_cache_and_keeps_the_genuine_material() {
    let metrics = Arc::new(Metrics::new());
    let owner = PrivateKeySigner::random();
    let (handler, _dir) = handler_with_capability_intake(&metrics, owner.address()).await;
    let domain = TEST_DEPLOYMENT.voucher_domain();
    let pool_id = B256::repeat_byte(0x12);
    let signer = Address::repeat_byte(0x34);
    let lane_key = LaneKey {
        pool_id,
        signer,
        provider: handler.eth_signer.address(),
    };
    let signed = Capability {
        signer,
        spending_cap: 1_000_000u64,
        pool_id,
        expiry: 1_900_000_000,
    }
    .sign(&owner, &domain)
    .expect("sign capability");
    let genuine_sig = signed.signature.as_bytes();
    let wire = decdn_protocol::client::WireCapability {
        spending_cap: signed.capability.spending_cap,
        expiry: signed.capability.expiry,
        owner_signature: genuine_sig.to_vec(),
    };

    intake(
        &handler,
        TEST_DEPLOYMENT,
        pool_id,
        signer,
        owner.address(),
        &wire,
    )
    .await;
    intake(
        &handler,
        TEST_DEPLOYMENT,
        pool_id,
        signer,
        owner.address(),
        &wire,
    )
    .await;
    let cache_len = handler
        .capability_verify_cache
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .len();
    assert_eq!(
        cache_len, 1,
        "the identical repeat must hit the verification cache"
    );
    assert_eq!(
        lane_owner_sig(&handler, &lane_key).await,
        Some(genuine_sig),
        "the genuine owner_sig rides the lane record after the repeated intake"
    );
    assert_intake_dropped(&metrics, None);

    // A tampered re-send: the SAME capability payload signed by a
    // different key — a well-formed signature that is a distinct cache
    // key, so it is a miss, re-verifies, recovers a different owner, and
    // is dropped rather than accepted on the strength of the earlier
    // grant.
    let other = PrivateKeySigner::random();
    let forged = Capability {
        signer,
        spending_cap: signed.capability.spending_cap,
        pool_id,
        expiry: signed.capability.expiry,
    }
    .sign(&other, &domain)
    .expect("sign capability");
    let forged_wire = decdn_protocol::client::WireCapability {
        spending_cap: forged.capability.spending_cap,
        expiry: forged.capability.expiry,
        owner_signature: forged.signature.as_bytes().to_vec(),
    };
    intake(
        &handler,
        TEST_DEPLOYMENT,
        pool_id,
        signer,
        owner.address(),
        &forged_wire,
    )
    .await;
    assert_eq!(
        handler
            .capability_verify_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len(),
        2,
        "the forged signature records its own (new) key"
    );
    assert_eq!(
        lane_owner_sig(&handler, &lane_key).await,
        Some(genuine_sig),
        "the forged re-send is dropped; the genuine owner_sig on the lane is untouched"
    );
}

/// The mid-stream solvency re-check stops at the refundable floor `M`: delivery
/// continues while the pool's remaining deposit sits above `M` and stops once it
/// reaches `M`. `M` covers every voucher in flight, so no other bound applies: the
/// node sends only what a stream has paid for (ADR 003 § Pool solvency).
#[tokio::test]
async fn pool_funds_committed_stops_at_the_floor() -> anyhow::Result<()> {
    let metrics = Arc::new(Metrics::new());
    let m = U256::from(5_000_000u64);
    let (handler, _dir) = handler_for_tests_with_floor(&metrics, m).await;
    anyhow::ensure!(
        !handler.pool_funds_committed(U256::ZERO),
        "a fully drained pool (remaining = 0) does not fund delivery"
    );
    anyhow::ensure!(
        !handler.pool_funds_committed(m),
        "remaining at the refundable floor M does not fund delivery"
    );
    anyhow::ensure!(
        handler.pool_funds_committed(m.saturating_add(U256::from(1u64))),
        "remaining above M funds delivery"
    );
    Ok(())
}

/// Read the exported counter `name` from `metrics`, as an operator does.
fn counter_total(metrics: &Metrics, name: &str) -> anyhow::Result<u64> {
    let encoded = metrics.encode()?;
    let prefix = format!("{name} ");
    encoded
        .lines()
        .find_map(|line| line.strip_prefix(prefix.as_str()))
        .ok_or_else(|| anyhow::anyhow!("{name} is not exported"))?
        .parse()
        .map_err(Into::into)
}

/// The lane and blob a pool re-check unit test names.
fn recheck_stream() -> (LaneId, Hash) {
    let lane = LaneId {
        deployment: TEST_DEPLOYMENT,
        key: LaneKey {
            pool_id: B256::repeat_byte(0x52),
            signer: Address::repeat_byte(0x11),
            provider: Address::repeat_byte(0x22),
        },
    };
    (lane, Hash::new(b"pool re-check"))
}

/// A [`crate::pool_view::PoolView`] holding one status with a set lifecycle and
/// `remaining` for every pool, for the pool-close re-check tests.
#[derive(Debug)]
struct LifecyclePoolView {
    lifecycle: crate::pool_view::Lifecycle,
    remaining: U256,
}

#[async_trait::async_trait]
impl crate::pool_view::PoolView for LifecyclePoolView {
    async fn status(
        &self,
        _pool_id: B256,
        _priority: crate::pool_view::ReadPriority,
    ) -> Option<crate::pool_view::PoolStatus> {
        Some(crate::pool_view::PoolStatus {
            owner: Address::repeat_byte(0x11),
            remaining: self.remaining,
            lifecycle: self.lifecycle,
        })
    }
}

/// The re-check's stop for a handler whose pool view holds `lifecycle` with
/// `remaining` left in the pool. A zero `remaining` fails `pool_funds_committed`
/// at any floor-`M`, so it reads as drained.
async fn recheck_stop_for_pool(
    lifecycle: impl FnOnce(u64) -> crate::pool_view::Lifecycle,
    remaining: U256,
) -> Option<ServeStop> {
    let metrics = Arc::new(Metrics::new());
    let now = crate::coarse_clock::CoarseClock::new().unix_seconds();
    let view = Arc::new(LifecyclePoolView {
        lifecycle: lifecycle(now),
        remaining,
    });
    let (handler, _dir) = handler_with_pool_view(&metrics, view).await;
    let (lane, hash) = recheck_stream();
    handler.pool_recheck_stop(&lane, &hash).await
}

/// [`recheck_stop_for_pool`] on a funded pool.
async fn recheck_stop_for(
    lifecycle: impl FnOnce(u64) -> crate::pool_view::Lifecycle,
) -> Option<ServeStop> {
    recheck_stop_for_pool(lifecycle, U256::MAX).await
}

/// A drained `Open` pool stops as `PoolExhausted` — the top-up remedy.
#[tokio::test]
async fn pool_recheck_stops_a_drained_open_pool_as_exhausted() {
    let stop = recheck_stop_for_pool(|_| crate::pool_view::Lifecycle::Open, U256::ZERO).await;
    assert_eq!(stop, Some(ServeStop::PoolExhausted));
}

/// A pool that is both `Closing` AND drained stops as
/// `PoolClosed`, not `PoolExhausted`: a closed pool's `remaining` pays nothing,
/// so the close verdict wins and the owner's remedy is a new pool, not a top-up.
#[tokio::test]
async fn pool_recheck_prefers_pool_closed_over_exhausted() {
    let stop = recheck_stop_for_pool(
        |now| crate::pool_view::Lifecycle::Closing { deadline: now },
        U256::ZERO,
    )
    .await;
    assert_eq!(stop, Some(ServeStop::PoolClosed));
}

/// A wired pool view that no longer holds the pool means the pool closed under
/// the stream, so the re-check stops it as `PoolClosed`.
#[tokio::test]
async fn pool_recheck_stops_a_pool_the_view_no_longer_holds() {
    let metrics = Arc::new(Metrics::new());
    let (handler, _projection, _dir) = handler_with_projection_view(&metrics).await;
    let (lane, hash) = recheck_stream();
    assert_eq!(
        handler.pool_recheck_stop(&lane, &hash).await,
        Some(ServeStop::PoolClosed)
    );
}

/// With no pool view wired there is nothing to re-check against, so the stream
/// fails open.
#[tokio::test]
async fn pool_recheck_with_no_view_wired_keeps_serving() {
    let metrics = Arc::new(Metrics::new());
    let (handler, _dir) = handler_for_tests(&metrics).await;
    let (lane, hash) = recheck_stream();
    assert_eq!(handler.pool_recheck_stop(&lane, &hash).await, None);
}

/// An open, funded pool keeps serving.
#[tokio::test]
async fn pool_recheck_keeps_serving_an_open_funded_pool() {
    let stop = recheck_stop_for(|_| crate::pool_view::Lifecycle::Open).await;
    assert_eq!(stop, None);
}

/// A `Closing` pool stops as `PoolClosed` however far off its dispute deadline
/// is, and although its `remaining` still funds the stream: the re-check holds
/// the admission rule.
#[tokio::test]
async fn pool_recheck_stops_a_closing_pool() {
    let at_deadline =
        recheck_stop_for(|now| crate::pool_view::Lifecycle::Closing { deadline: now }).await;
    assert_eq!(at_deadline, Some(ServeStop::PoolClosed));
    let days_off = recheck_stop_for(|now| crate::pool_view::Lifecycle::Closing {
        deadline: now + 2 * 86_400,
    })
    .await;
    assert_eq!(days_off, Some(ServeStop::PoolClosed));
}

/// Read `decdn_serve_pool_recheck_stale_total` from `metrics`.
fn pool_recheck_stale(metrics: &Metrics) -> anyhow::Result<u64> {
    counter_total(metrics, "decdn_serve_pool_recheck_stale_total")
}

/// The re-check against an open, funded pool, with `freshness` as the
/// handler's chain freshness (`None` leaves it unwired): the stale-re-check
/// count it leaves.
async fn recheck_stale_count(
    freshness: Option<crate::chain_freshness::ChainFreshness>,
) -> anyhow::Result<u64> {
    let metrics = Arc::new(Metrics::new());
    let view = Arc::new(FixedPoolView {
        owner: Address::repeat_byte(0x11),
    });
    let (handler, _dir) =
        handler_with_pool_view_and_freshness(&metrics, Some(view), freshness).await;
    let (lane, hash) = recheck_stream();
    let stop = handler.pool_recheck_stop(&lane, &hash).await;
    assert_eq!(stop, None, "an open, funded pool keeps serving");
    pool_recheck_stale(&metrics)
}

/// A freshness cell no poll tick stamped reads stale, so a re-check on the
/// projection counts as stale, and still applies its verdict to what it read.
#[tokio::test]
async fn pool_recheck_on_stale_chain_reads_is_counted_as_stale() -> anyhow::Result<()> {
    let freshness = crate::chain_freshness::ChainFreshness::new(std::time::Duration::from_mins(5));
    assert_eq!(recheck_stale_count(Some(freshness)).await?, 1);
    Ok(())
}

/// A freshness cell a poll tick just stamped is fresh, so the re-check is
/// not counted as stale.
#[tokio::test]
async fn pool_recheck_on_fresh_chain_reads_is_not_counted_as_stale() -> anyhow::Result<()> {
    let freshness = crate::chain_freshness::ChainFreshness::new(std::time::Duration::from_mins(5));
    freshness.stamp();
    assert_eq!(recheck_stale_count(Some(freshness)).await?, 0);
    Ok(())
}

/// With no chain freshness wired (dev/test, no chain) there is no staleness
/// to read, so the re-check is not counted as stale.
#[tokio::test]
async fn pool_recheck_with_no_freshness_wired_is_not_counted_as_stale() -> anyhow::Result<()> {
    assert_eq!(recheck_stale_count(None).await?, 0);
    Ok(())
}

/// A stale re-check that also finds no status counts as stale and stops the
/// stream as a pool close: the chain reads are stale, and the pool view no
/// longer holds the pool. The two branches are independent.
#[tokio::test]
async fn pool_recheck_stale_with_no_status_counts_stale_and_stops() -> anyhow::Result<()> {
    let metrics = Arc::new(Metrics::new());
    let freshness = crate::chain_freshness::ChainFreshness::new(std::time::Duration::from_mins(5));
    let view = Arc::new(crate::pool_view::PoolProjection::new());
    let (handler, _dir) =
        handler_with_pool_view_and_freshness(&metrics, Some(view), Some(freshness)).await;
    let (lane, hash) = recheck_stream();
    let stop = handler.pool_recheck_stop(&lane, &hash).await;
    assert_eq!(
        stop,
        Some(ServeStop::PoolClosed),
        "the projection holds no status for an unfolded pool"
    );
    assert_eq!(pool_recheck_stale(&metrics)?, 1);
    Ok(())
}

/// With no pool view wired there is no projection to read, so a stale chain
/// freshness counts nothing: the re-check returns before the staleness check,
/// which is what keeps the counter's "read the pool view while stale"
/// meaning.
#[tokio::test]
async fn pool_recheck_stale_with_no_view_wired_counts_nothing() -> anyhow::Result<()> {
    let metrics = Arc::new(Metrics::new());
    let freshness = crate::chain_freshness::ChainFreshness::new(std::time::Duration::from_mins(5));
    let (handler, _dir) =
        handler_with_pool_view_and_freshness(&metrics, None, Some(freshness)).await;
    let (lane, hash) = recheck_stream();
    let stop = handler.pool_recheck_stop(&lane, &hash).await;
    assert_eq!(stop, None, "no view wired keeps serving");
    assert_eq!(pool_recheck_stale(&metrics)?, 0);
    Ok(())
}

/// The mid-stream signer cap-headroom re-check stops a live stream once the
/// signer drains its shared `cap` at OTHER providers since admission — the drain
/// the pool-solvency re-check cannot see, because the pool's `remaining` stays
/// healthy on other signers' budgets. The admit-path `getAuthorization` read
/// carries the spend before admission; the settlement service's live refresh
/// (`getPool` + `getAuthorizations`) carries the drain since.
#[tokio::test]
async fn midstream_signer_recheck_trips_when_the_refresh_reads_a_drain() -> anyhow::Result<()> {
    use alloy::providers::ProviderBuilder;
    use alloy::providers::mock::Asserter;
    use alloy::sol_types::{SolCall, SolValue};
    use decdn_incentive::payment_pool::PaymentPool;

    use crate::pool_view::PoolView;

    let metrics = Arc::new(Metrics::new());
    let pool = tpool_byte(0x52);
    let signer = Address::new([0xa2; 20]);
    let projection = crate::pool_view::PoolProjection::new();
    let asserter = Asserter::new();
    let view = Arc::new(crate::payment_settlement::ResolvingPoolView::new(
        PaymentPool::new(
            Address::ZERO,
            ProviderBuilder::new().connect_mocked_client(asserter.clone()),
        ),
        projection.clone(),
        Arc::clone(&metrics),
    ));
    let (handler, _dir) = handler_with_pool_view(&metrics, Arc::clone(&view) as _).await;
    let one_window = decdn_incentive::min_payment(CHUNK_BYTES, TEST_RATE);
    let ow = u64::try_from(one_window).expect("one window fits u64");
    let cap = ow.saturating_mul(10);
    let authorization = |spent: u64| PaymentPool::Authorization {
        cap,
        expiry: u64::MAX,
        spent,
    };

    // At admission the signer has spent eight windows at other nodes.
    asserter.push_success(&alloy::primitives::Bytes::from(
        PaymentPool::getAuthorizationsCall::abi_encode_returns(&vec![authorization(
            ow.saturating_mul(8),
        )]),
    ));
    anyhow::ensure!(
        view.signer_authorization(pool.1, signer, crate::pool_view::ReadPriority::Other)
            .await
            .is_some()
    );
    anyhow::ensure!(
        !handler
            .signer_cap_drained_midstream(pool, signer, U256::from(cap), TEST_RATE)
            .await,
        "two windows of headroom keep the stream serving"
    );

    // Another node redeems the signer's last two windows; the next live refresh
    // reads the pool and the signer again.
    asserter.push_success(&alloy::primitives::Bytes::from(
        PaymentPool::Pool {
            owner: Address::new([0x07; 20]),
            status: PaymentPool::Status::Open,
            disputeDeadline: 0,
            deposit: u64::MAX,
            totalRedeemed: ow.saturating_mul(10),
        }
        .abi_encode(),
    ));
    asserter.push_success(&alloy::primitives::Bytes::from(
        PaymentPool::getAuthorizationsCall::abi_encode_returns(&vec![authorization(cap)]),
    ));
    view.refresh_live(&std::collections::HashMap::from([(
        pool.1,
        std::collections::HashSet::from([signer]),
    )]))
    .await;
    anyhow::ensure!(asserter.read_q().is_empty(), "the refresh read both");
    anyhow::ensure!(
        handler
            .signer_cap_drained_midstream(pool, signer, U256::from(cap), TEST_RATE)
            .await,
        "the drain the refresh read stops the stream"
    );
    Ok(())
}

/// The re-check fails toward SERVING on the cold-start undercount: a pool the
/// projection has not folded reports zero spent, over-stating headroom, and a
/// handler with no pool-view skips the check entirely. Both mirror the pool
/// re-check's fail-open, and the admit-time `getAuthorization` (#1958) already
/// caught an already-exhausted signer authoritatively.
#[tokio::test]
async fn midstream_signer_recheck_fails_toward_serving_on_projection_gap() -> anyhow::Result<()> {
    let metrics = Arc::new(Metrics::new());
    let pool = tpool_byte(0x52);
    let signer = Address::new([0xa2; 20]);

    // Pool-view wired, but the pool is ABSENT from the projection (opened before
    // the watcher's cold-start head): `signer_spent` under-counts to zero, so even
    // a cap of exactly one floor reads as full headroom and the stream serves.
    let (handler, _projection, _dir) = handler_with_projection_view(&metrics).await;
    let one_window = decdn_incentive::min_payment(CHUNK_BYTES, TEST_RATE);
    anyhow::ensure!(
        !handler
            .signer_cap_drained_midstream(pool, signer, one_window, TEST_RATE)
            .await,
        "an unfolded pool under-counts spent to zero and must fail toward serving"
    );

    // No pool-view wired at all (dev/test): the re-check is skipped, whatever the
    // held cap.
    let (bare, _d) = handler_for_tests(&metrics).await;
    anyhow::ensure!(
        !bare
            .signer_cap_drained_midstream(pool, signer, U256::ZERO, TEST_RATE)
            .await,
        "no pool-view wired must skip the re-check and keep serving"
    );
    Ok(())
}

/// The advertised `µUSDC`/MB rate the signer re-check tests price against.
const TEST_RATE: u64 = 1_000;

/// `LaneActivityClock::ages` reports a near-zero whole-seconds age for a
/// stamped lane and OMITS an unstamped (`last_voucher_at == 0`) one, so the
/// admin surface reads the latter back as "never" rather than a bogus `0`
/// age (issue #1733).
#[tokio::test]
async fn lane_activity_clock_ages_reports_stamped_and_omits_unstamped() {
    let stamped = LaneKey {
        pool_id: B256::repeat_byte(0x11),
        signer: Address::repeat_byte(0x22),
        provider: Address::repeat_byte(0x33),
    };
    let unstamped = LaneKey {
        pool_id: B256::repeat_byte(0x44),
        signer: Address::repeat_byte(0x55),
        provider: Address::repeat_byte(0x66),
    };
    let mk = |key: LaneKey, stamp: u64| {
        Arc::new(Mutex::new(LaneDeliveryState {
            state: LaneState::hydrate(
                key.pool_id,
                key.signer,
                key.provider,
                U256::MAX,
                u64::MAX,
                U256::ZERO,
                None,
                decdn_incentive::LaneChain::NONE,
            ),
            claimed: U256::ZERO,
            last_voucher_at: AtomicU64::new(stamp),
            registered_at: 0,
        }))
    };
    let map = DashMap::new();
    map.insert(tid(stamped), mk(stamped, unix_millis()));
    map.insert(tid(unstamped), mk(unstamped, 0));
    let clock = LaneActivityClock {
        lanes: Arc::new(map),
    };

    let ages = clock.ages().await;
    assert!(
        ages.get(&tid(stamped)).is_some_and(|age| *age < 5),
        "a freshly stamped lane reports a near-zero age, got {:?}",
        ages.get(&tid(stamped))
    );
    assert!(
        !ages.contains_key(&tid(unstamped)),
        "an unstamped lane (stamp == 0) must be omitted, read back as never"
    );
}

/// Signing never checks the clock-skew bound again. The window tiers and the
/// closing response sign the admitted `timestamp_us` long after admission, so
/// a transfer that outlasts the bound must still sign: an hour-old timestamp
/// signs, and the signature recovers to this node's key over that timestamp.
#[tokio::test]
async fn sign_response_signs_a_timestamp_far_older_than_the_skew_bound() -> anyhow::Result<()> {
    let metrics = Arc::new(Metrics::new());
    let (handler, _dir) = handler_for_tests(&metrics).await;
    let an_hour_ago = crate::handlers::timestamp_skew::now_us().saturating_sub(3_600 * 1_000_000);
    assert!(
        crate::handlers::timestamp_skew::excessive_skew_us(
            an_hour_ago,
            crate::handlers::timestamp_skew::now_us()
        )
        .is_some(),
        "the timestamp must sit beyond the admission bound for this test to mean anything"
    );
    let data = vec![7u8; 1024];
    let proof = decdn_bao_range::encode_outboard(data.as_slice(), 1024)?.size_proof;
    let hash = Hash::new(&data);
    assert!(handler.cache.keep_size_proof(hash, 1024, &proof).await);
    let req = decdn_protocol::client::StreamRequest {
        hash: *hash.as_bytes(),
        namespace_id: [0; 32],
        payment_pool: decdn_protocol::PoolAccount::eip155(421_614, [0x34; 20]),
        pool_id: [0; 32],
        byte_offset: 0,
        byte_len: 0,
        timestamp_us: an_hour_ago,
    };
    let (resp, _ext) = signed(
        handler
            .sign_served(&req, 1, 1024, decdn_protocol::Coverage::full(1))
            .await?,
    )?;
    assert_eq!(resp.body.timestamp_us, an_hour_ago);
    let sig = alloy::primitives::Signature::try_from(resp.operator_sig.as_slice())?;
    let recovered = StreamSigData::from_response_body(&resp.body)
        .recover_signer(&sig, &handler.stream_domain)?;
    assert_eq!(recovered, handler.eth_signer.address());
    Ok(())
}

/// A success response carries the proof of its size, and the node signs no
/// success for a size it cannot prove: a size the kept proof does not prove,
/// or a 2^60 size for a hash the node knows nothing of.
#[tokio::test]
async fn sign_response_carries_the_size_proof_and_signs_no_unproven_size() -> anyhow::Result<()> {
    let metrics = Arc::new(Metrics::new());
    let (handler, _dir) = handler_for_tests(&metrics).await;
    let data: Vec<u8> = (0..50_000u32).map(|i| (i % 251) as u8).collect();
    let size = u64::try_from(data.len())?;
    let proof = decdn_bao_range::encode_outboard(data.as_slice(), size)?.size_proof;
    let hash = Hash::new(&data);
    assert!(handler.cache.keep_size_proof(hash, size, &proof).await);
    let req = |hash: [u8; 32]| decdn_protocol::client::StreamRequest {
        hash,
        namespace_id: [0; 32],
        payment_pool: decdn_protocol::PoolAccount::eip155(421_614, [0x34; 20]),
        pool_id: [0; 32],
        byte_offset: 0,
        byte_len: 0,
        timestamp_us: crate::handlers::timestamp_skew::now_us(),
    };

    let full = || decdn_protocol::Coverage::full(decdn_protocol::num_blocks(size));
    let (resp, ext) = signed(
        handler
            .sign_served(&req(*hash.as_bytes()), 1, size, full())
            .await?,
    )?;
    assert!(resp.body.ok);
    assert_eq!(ext.validate(resp.body.ok), Ok(()));
    assert_eq!(ext.coverage, full(), "the coverage rides as given");
    assert!(ext.consistent_with(&resp.body, 0, 0));
    let sent = ext
        .size_proof()
        .ok_or_else(|| anyhow::anyhow!("no proof sent"))?;
    assert_eq!(sent.size(), size);
    assert!(decdn_bao_range::verify_size_proof(
        *hash.as_bytes(),
        size,
        sent.as_bytes()
    ));

    assert!(
        handler
            .sign_served(&req(*hash.as_bytes()), 1, size + 1, full())
            .await
            .is_err()
    );
    assert!(
        handler
            .sign_served(&req([9; 32]), 1, 1 << 60, full())
            .await
            .is_err()
    );
    Ok(())
}

/// Every served answer carries the live origin attestation the node holds for
/// the hash. With none held, for instance once it expired after the
/// open-time gate, the node signs no served answer and refuses
/// `Unattested`. The empty blob needs none.
#[tokio::test]
async fn sign_served_carries_the_live_attestation_or_refuses_unattested() -> anyhow::Result<()> {
    use crate::dht::attestation::test_support::{attest, verifier};

    let metrics = Arc::new(Metrics::new());
    let store = Arc::new(crate::attestations::Attestations::in_memory(
        verifier(),
        None,
    ));
    let (handler, _dir) =
        handler_for_tests_with(&metrics, U256::ZERO, Some(Arc::clone(&store))).await;
    let data = vec![7u8; 1024];
    let proof = decdn_bao_range::encode_outboard(data.as_slice(), 1024)?.size_proof;
    let hash = Hash::new(&data);
    assert!(handler.cache.keep_size_proof(hash, 1024, &proof).await);
    let req = |hash: [u8; 32]| decdn_protocol::client::StreamRequest {
        hash,
        namespace_id: [0; 32],
        payment_pool: decdn_protocol::PoolAccount::eip155(421_614, [0x34; 20]),
        pool_id: [0; 32],
        byte_offset: 0,
        byte_len: 0,
        timestamp_us: crate::handlers::timestamp_skew::now_us(),
    };
    let one = || decdn_protocol::Coverage::full(1);

    assert!(matches!(
        handler
            .sign_served(&req(*hash.as_bytes()), 1, 1024, one())
            .await?,
        wire::Served::Unattested
    ));
    assert!(!handler.attested_now(hash, [0; 32]));

    let attestation = attest(*hash.as_bytes());
    assert!(store.keep(*hash.as_bytes(), attestation.clone()));
    let (resp, ext) = signed(
        handler
            .sign_served(&req(*hash.as_bytes()), 1, 1024, one())
            .await?,
    )?;
    assert!(resp.body.ok);
    assert_eq!(ext.origin_attestation, Some(attestation));
    assert!(handler.attested_now(hash, [0; 32]));

    // The empty blob carries no content to attest: it serves with none.
    let empty = decdn_bao_range::encode_outboard(&[][..], 0)?.size_proof;
    assert!(handler.cache.keep_size_proof(Hash::EMPTY, 0, &empty).await);
    let (resp, ext) = signed(
        handler
            .sign_served(&req(*Hash::EMPTY.as_bytes()), 1, 0, one())
            .await?,
    )?;
    assert!(resp.body.ok);
    assert_eq!(ext.origin_attestation, None);
    assert!(handler.attested_now(Hash::EMPTY, [0; 32]));
    assert!(handler.attested(Hash::EMPTY, [0; 32]).await);
    Ok(())
}

/// A hash attested in namespaces 7 and 9 still serves a namespace 7 request
/// once its origin is unseated from 7: the served answer carries the
/// namespace 9 attestation (#3038).
#[tokio::test]
async fn a_suspended_namespace_serves_under_another_namespaces_attestation() -> anyhow::Result<()> {
    use crate::dht::attestation::sign_attestation;
    use crate::dht::attestation::test_support::{ORIGIN, domain, registered};
    use crate::dht::seated_origins::SeatedOriginSet;

    let (ns7, ns9) = (U256::from(7), U256::from(9));
    let seats = Arc::new(SeatedOriginSet::from_seats([
        (ns7, ORIGIN.address()),
        (ns9, ORIGIN.address()),
    ]));
    let verifier = crate::dht::AttestationVerifier::new(
        Arc::clone(&seats) as Arc<dyn crate::dht::seated_origins::SeatedOrigins>,
        registered([ORIGIN.address()]),
        domain(),
    );
    let metrics = Arc::new(Metrics::new());
    let store = Arc::new(crate::attestations::Attestations::in_memory(verifier, None));
    let (handler, _dir) =
        handler_for_tests_with(&metrics, U256::ZERO, Some(Arc::clone(&store))).await;
    let data = vec![7u8; 1024];
    let proof = decdn_bao_range::encode_outboard(data.as_slice(), 1024)?.size_proof;
    let hash = Hash::new(&data);
    assert!(handler.cache.keep_size_proof(hash, 1024, &proof).await);
    let now = crate::handlers::timestamp_skew::now_us();
    let sign = |ns| {
        sign_attestation(
            &*ORIGIN,
            &domain(),
            *hash.as_bytes(),
            ns,
            now,
            decdn_protocol::DEFAULT_ATTESTATION_TTL_SEC,
        )
    };
    let in9 = sign(ns9)?;
    assert!(store.keep(*hash.as_bytes(), sign(ns7)?));
    assert!(store.keep(*hash.as_bytes(), in9.clone()));
    seats.unseat(ns7, ORIGIN.address());

    let req = decdn_protocol::client::StreamRequest {
        hash: *hash.as_bytes(),
        namespace_id: ns7.to_be_bytes(),
        payment_pool: decdn_protocol::PoolAccount::eip155(421_614, [0x34; 20]),
        pool_id: [0; 32],
        byte_offset: 0,
        byte_len: 0,
        timestamp_us: now,
    };
    assert!(handler.attested_now(hash, ns7.to_be_bytes()));
    assert!(handler.attested(hash, ns7.to_be_bytes()).await);
    let (resp, ext) = signed(
        handler
            .sign_served(&req, 1, 1024, decdn_protocol::Coverage::full(1))
            .await?,
    )?;
    assert!(resp.body.ok);
    assert_eq!(ext.origin_attestation, Some(in9));
    Ok(())
}

/// A hash the node is asked to serve with no attestation held is refused and
/// queued for a refresh, which also asks the origins of the request's
/// namespace.
#[tokio::test]
async fn an_unattested_hash_is_refused_and_wanted() {
    use crate::dht::attestation::test_support::verifier;

    let metrics = Arc::new(Metrics::new());
    let store = Arc::new(crate::attestations::Attestations::in_memory(
        verifier(),
        None,
    ));
    let (handler, _dir) =
        handler_for_tests_with(&metrics, U256::ZERO, Some(Arc::clone(&store))).await;
    let hash = Hash::new(b"held with no attestation");
    let namespace = [7; 32];
    assert!(!handler.attested(hash, namespace).await);
    let now = crate::handlers::timestamp_skew::now_us();
    let due = store.claim_requested(now).expect("queued");
    assert_eq!(due.hash, *hash.as_bytes());
    assert_eq!(due.namespaces, vec![(namespace, None)]);
}

// ---------------------------------------------------------------------------
// Stream claims (ADR 003 § Credit Window): `LaneDeliveryState::covers` and its
// moves on a lone delivery state, no handler or wire involved.
// ---------------------------------------------------------------------------

/// A delivery state over a fresh lane that has since been paid `paid` base
/// units.
fn paid_lane(paid: u64) -> LaneDeliveryState {
    let at = |amount: u64| {
        LaneState::hydrate(
            B256::repeat_byte(0x21),
            Address::repeat_byte(0x33),
            Address::repeat_byte(0x55),
            U256::MAX,
            u64::MAX,
            U256::from(amount),
            (amount > 0).then_some([9u8; 65]),
            decdn_incentive::LaneChain::NONE,
        )
    };
    let mut lane = LaneDeliveryState::hydrated(at(0), 0);
    lane.commit(at(paid), U256::ZERO);
    lane
}

/// Claim `cost` for one stream on the lane as it stands, if it is there.
fn claim(lane: &mut LaneDeliveryState, cost: u64) -> bool {
    let (state, cost) = (lane.state.clone(), U256::from(cost));
    let covered = lane.covers(&state, cost);
    if covered {
        lane.commit(state, cost);
    }
    covered
}

/// Each stream's claim is granted out of what the lane paid and no stream has
/// claimed, so the order sibling streams' proofs arrive in moves no payment
/// from one stream to another.
#[test]
fn claims_split_a_lane_payment_in_any_arrival_order() {
    // Stream B's later reveal folds A's chunk into the lane's money before
    // A's own reveal arrives. Each still claims its own one chunk.
    let mut lane = paid_lane(200);
    assert!(claim(&mut lane, 100), "B claims its chunk");
    assert!(
        claim(&mut lane, 100),
        "A's late reveal still claims its chunk"
    );
    assert!(!claim(&mut lane, 1), "nothing is left");
}

/// A replayed or overstated claim finds only what the lane has paid and no
/// stream has claimed, and takes nothing when that falls short.
#[test]
fn a_claim_never_draws_past_the_lane_payment() {
    let mut lane = paid_lane(150);
    assert!(claim(&mut lane, 100));
    assert!(!claim(&mut lane, 100), "a replay finds half its price");
    assert!(claim(&mut lane, 50), "the short claim took nothing");
    assert!(!claim(&mut lane, u64::MAX), "nor does an overstated share");
}

/// The credit a refused stream returns is the lane's to grant again, once.
#[test]
fn an_unclaimed_credit_is_granted_once_more() {
    let mut lane = paid_lane(200);
    assert!(claim(&mut lane, 100), "the stream that keeps its credit");
    assert!(claim(&mut lane, 100), "the stream the node refuses");
    lane.unclaim(U256::from(100u64));
    assert!(!claim(&mut lane, 101), "only the returned credit");
    assert!(claim(&mut lane, 100));
    assert!(!claim(&mut lane, 1));
}

/// A proof that assigns nothing to its stream, such as an anchor voucher,
/// claims nothing and leaves the payment for the stream it pays.
#[test]
fn a_zero_share_claims_nothing() {
    let mut lane = paid_lane(100);
    assert!(claim(&mut lane, 0));
    assert!(claim(&mut lane, 100));
}

/// A stream's credit prices, in one sum, to what its proofs claimed one by one:
/// whole chunks price exactly, and one residual rounds up once. So returning a
/// refused stream's credit gives its lane back every base unit, and no more.
#[test]
fn a_returned_credit_prices_to_what_its_proofs_claimed() {
    for rate in [1u64, 7, 999, 1_000_003] {
        for residual in [0u64, 1, CHUNK_BYTES / 3, CHUNK_BYTES - 1] {
            for chunks in 0u64..4 {
                let claimed = U256::from(chunks) * min_payment(CHUNK_BYTES, rate)
                    + min_payment(residual, rate);
                assert_eq!(
                    min_payment(chunks * CHUNK_BYTES + residual, rate),
                    claimed,
                    "rate {rate}, {chunks} chunks + {residual}"
                );
            }
        }
    }
}

/// A blob of any size is served with a coverage of one range, and the served
/// answer agrees with the signed body for any span.
#[test]
fn full_coverage_of_a_huge_blob_is_one_range() -> anyhow::Result<()> {
    let size = 1 << 58;
    let coverage = super::fill::full_coverage(size);
    anyhow::ensure!(coverage.ranges().len() == 1);
    let encoded = postcard::to_allocvec(&coverage)?;
    let decoded: decdn_protocol::Coverage = postcard::from_bytes(&encoded)?;
    let ext = decdn_protocol::client::StreamResponseExt::served(
        decdn_protocol::SizeProof::new(size, Vec::new())?,
        None,
        decoded,
    );
    let body = decdn_protocol::client::StreamResponseBody {
        hash: [7; 32],
        ok: true,
        rate_per_mb: 1,
        timestamp_us: 0,
    };
    anyhow::ensure!(ext.consistent_with(&body, 0, 0));
    anyhow::ensure!(ext.consistent_with(&body, size - 1, 0));
    anyhow::ensure!(
        super::fill::full_coverage(1) == decdn_protocol::Coverage::full(1),
        "a small blob covers its one block"
    );
    Ok(())
}

/// No kind of last `StreamError` can hold a stream open: a client that leaves no
/// room for it gets a reset after [`FINAL_WRITE_TIMEOUT`].
#[tokio::test(flavor = "multi_thread")]
async fn a_last_message_with_no_room_resets_the_stream() -> anyhow::Result<()> {
    use iroh::endpoint::{QuicTransportConfig, ReadError, presets};

    const ALPN: &[u8] = b"decdn/test/last-message";
    let bind = std::net::SocketAddrV4::new(std::net::Ipv4Addr::LOCALHOST, 0);
    let server = iroh::Endpoint::builder(presets::Minimal)
        .alpns(vec![ALPN.to_vec()])
        .relay_mode(iroh::RelayMode::Disabled)
        .bind_addr(bind)?
        .bind()
        .await?;
    // One byte of room, which the client never adds to: it does not read.
    let client = iroh::Endpoint::builder(presets::Minimal)
        .relay_mode(iroh::RelayMode::Disabled)
        .transport_config(
            QuicTransportConfig::builder()
                .stream_receive_window(VarInt::from_u32(1))
                .build(),
        )
        .bind_addr(bind)?
        .bind()
        .await?;
    let socket = server
        .bound_sockets()
        .into_iter()
        .find(std::net::SocketAddr::is_ipv4)
        .ok_or_else(|| anyhow::anyhow!("no IPv4 bound socket"))?;
    let target = iroh::EndpointAddr::new(server.id()).with_ip_addr(socket);
    let (handler, _dir) = handler_for_tests(&Arc::new(Metrics::new())).await;
    let serve = {
        let server = server.clone();
        tokio::spawn(async move {
            let incoming = server
                .accept()
                .await
                .ok_or_else(|| anyhow::anyhow!("server closed"))?;
            let conn = incoming.await?;
            let (mut stalled, _r1) = conn.accept_bi().await?;
            let (mut rejected, _r2) = conn.accept_bi().await?;
            let (mut refused, _r3) = conn.accept_bi().await?;
            let start = std::time::Instant::now();
            let timed = |ended: anyhow::Result<()>| ended.map(|()| start.elapsed());
            let (a, b, c) = tokio::join!(
                async { timed(handler.write_stalled(&mut stalled).await) },
                async {
                    let reason = VoucherRejectReason::PoolExhausted;
                    timed(handler.write_reject(&mut rejected, reason, None).await)
                },
                async {
                    let reason = ServeRejectReason::InternalError;
                    timed(handler.write_midstream_refusal(&mut refused, reason).await)
                },
            );
            anyhow::Ok((conn, [a?, b?, c?]))
        })
    };
    let conn = client.connect(target, ALPN).await?;
    let mut streams = Vec::new();
    for _ in 0..3 {
        let (mut send, recv) = conn.open_bi().await?;
        send.write_all(b"x").await?;
        streams.push((send, recv));
    }
    let (_server_conn, took) = tokio::time::timeout(FINAL_WRITE_TIMEOUT * 4, serve)
        .await
        .map_err(|_| anyhow::anyhow!("the last message holds the stream open"))???;
    anyhow::ensure!(
        took.iter().all(|took| *took >= FINAL_WRITE_TIMEOUT),
        "a write had room: {took:?}"
    );
    for (_send, mut recv) in streams {
        let read = tokio::time::timeout(Duration::from_secs(5), recv.read_to_end(1024)).await?;
        anyhow::ensure!(
            matches!(
                &read,
                Err(iroh::endpoint::ReadToEndError::Read(ReadError::Reset(code)))
                    if *code == VarInt::from_u32(APP_ERR_RATE_LIMITED)
            ),
            "expected a RATE_LIMITED reset, got {read:?}"
        );
    }
    client.close().await;
    server.close().await;
    Ok(())
}

/// #3291: `forget_lane` waits for the lane's lock. A holder of the lock finds
/// the lane live before the drop and gone after it, and the drop takes the
/// lane's row.
#[tokio::test]
async fn forget_lane_waits_for_a_committing_proof_and_leaves_the_lane_dropped() {
    let lane = chain_lane(10, 2);
    let id = tid(lane.key());
    let store = Arc::new(decdn_incentive::MemoryPoolStateStore::new());
    store.record(&lane).expect("record the lane");
    let metrics = Arc::new(Metrics::new());
    let (handler, _dir) =
        handler_over_store(&metrics, Arc::clone(&store) as Arc<dyn PoolStateStore>).await;
    let stream_handle = handler
        .lanes
        .get(&id)
        .map(|e| Arc::clone(e.value()))
        .expect("the handler loads the lane");

    let committing = stream_handle.lock().await;
    assert!(handler.lane_is_live(id, &stream_handle));
    let forget = tokio::spawn({
        let handler = Arc::clone(&handler);
        async move { handler.forget_lane(id).await }
    });
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert!(
        !forget.is_finished(),
        "the drop waits for the commit's lock"
    );
    assert!(handler.lanes.contains_key(&id));
    drop(committing);
    forget
        .await
        .expect("join the drop")
        .expect("forget the lane");

    let after_drop = stream_handle.lock().await;
    assert!(
        !handler.lane_is_live(id, &stream_handle),
        "a proof that locks after the drop finds its lane gone"
    );
    drop(after_drop);
    assert!(store.get(lane.key()).expect("read the row").is_none());
}

/// #3291: a capability that waits on the lock of a lane under its drop registers
/// a fresh lane. It never writes the dropped lane's state back.
#[tokio::test]
async fn a_capability_that_waits_out_a_drop_registers_a_fresh_lane() {
    /// Let the other tasks run until `handles` tasks and holders share `state`.
    /// A task that waits for the lock holds a handle, and the lock is fair, so
    /// the handles count the queue in order.
    async fn until_shared_by(state: &Arc<Mutex<LaneDeliveryState>>, handles: usize) {
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while Arc::strong_count(state) < handles {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the task waits for the lane's lock");
    }

    let lane = chain_lane(10, 2);
    let id = tid(lane.key());
    let store = Arc::new(decdn_incentive::MemoryPoolStateStore::new());
    store.record(&lane).expect("record the lane");
    let metrics = Arc::new(Metrics::new());
    let (handler, _dir) =
        handler_over_store(&metrics, Arc::clone(&store) as Arc<dyn PoolStateStore>).await;
    let dropped = handler
        .lanes
        .get(&id)
        .map(|e| Arc::clone(e.value()))
        .expect("the handler loads the lane");
    let grant = LaneState::hydrate(
        lane.pool_id,
        lane.signer,
        lane.provider,
        lane.cap + U256::from(1u64),
        u64::MAX,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    );

    // The map and this test hold the lane. The drop queues first, then the
    // capability.
    let committing = dropped.lock().await;
    let forget = tokio::spawn({
        let handler = Arc::clone(&handler);
        async move { handler.forget_lane(id).await }
    });
    until_shared_by(&dropped, 3).await;
    let intake = tokio::spawn({
        let handler = Arc::clone(&handler);
        let grant = grant.clone();
        async move { handler.register_grant(TEST_DEPLOYMENT, grant).await }
    });
    until_shared_by(&dropped, 4).await;
    drop(committing);
    forget.await.expect("join the drop").expect("forget");
    intake.await.expect("join the intake");

    assert!(
        !handler.lane_is_live(id, &dropped),
        "the dropped lane stays dropped"
    );
    assert!(handler.lanes.contains_key(&id), "a fresh lane is live");
    let row = store
        .get(lane.key())
        .expect("read the row")
        .expect("the fresh lane has its row");
    assert_eq!(row.cap, grant.cap);
    assert_eq!(
        row.last_amount(),
        U256::ZERO,
        "the fresh lane starts with no voucher of the dropped one"
    );
    assert_eq!(handler.lane_count.load(Ordering::Relaxed), 1);
}
