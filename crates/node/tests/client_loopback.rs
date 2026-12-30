//! Two-endpoint loopback tests for `cdn/client/v1` paid delivery (#317).
//!
//! Spins up a server running [`ClientHandler`], connects a client endpoint over
//! iroh on localhost, and drives the [`stream_fetch`] requester against it. The
//! happy path proves bytes are delivered + hash-verified and the persisted
//! lane state advances; the error paths prove a zero-rate response is
//! rejected on receive (#252), an unknown lane is cleanly refused pre-serve
//! with `NotFound` (the #327 boundary), and a transient
//! persist-write failure cleanly ABORTS the stream (ADR 003 § Off-chain voucher
//! state persistence) — no in-band
//! reject reason, just a clean finish — so the client resends the same voucher
//! on a fresh stream.
//!
//! Delivery/authorization gates also covered: the buyer-side received-byte
//! ceiling (#1895, `BlobTooLarge` on bytes that actually arrive), the
//! `Declined` refusal of a blob evicted between open and delivery, the client-binding
//! mismatch reset and the binding-does-not-own-pool `NotFound` (both driven
//! by a small [`raw_request`] client, since the honest requester never sends a
//! binding), and per-lane voucher serialization under concurrency.
//!
//! The ADR 005 §Connection lifetime idle-close (#1193) has its own group: the
//! never-opened-a-stream reap, the `inflight.is_empty()` gate under a parked
//! request read, and — driven by [`stall_delivery_at_closing_voucher`], a raw
//! delivery client that parks a REAL paid stream at its closing-voucher exchange
//! — the gate under active deliveries, repeated clock re-arms, and the rule that
//! every concurrent stream must finish before the idle countdown begins (#1261,
//! #1287).
//!
//! Hostile-client and hostile-server paths (#1562) reimplement the receive or
//! serve loop by hand — [`stall_delivery_at_closing_voucher`] is the honest half
//! the payment-fault tests extend, and [`serve_lying_stream`] is the hostile
//! server the client-side detection tests drive the real [`stream_fetch`]
//! against. Covered here: an underpaying voucher draws `Underpaid` (carrying the
//! accepted watermark once there is one) and advances no watermark; a `BadSignature` and a watermark-regression
//! (`BytesRegression`) proof arriving *after* an accepted voucher are both
//! rejected in band while the accepted watermark survives; the per-connection
//! stream-cap sheds an over-cap stream with a bare QUIC reset and no signed
//! `StreamResponse`; the buyer rejects a server that over-sends past the promised
//! length or delivers hash-mismatched bytes; and the request-read timeout and
//! the proof wait each tear down a peer that opens a stream (or parks a paid
//! delivery) and then goes silent.

use std::sync::Arc;
use std::time::{Duration, Instant};

use alloy::dyn_abi::Eip712Domain;
use alloy::primitives::{Address, B256, U256};
use alloy::signers::SignerSync;
use alloy::signers::local::PrivateKeySigner;
use async_trait::async_trait;
use decdn_cache::{
    CacheEngine, CacheMetrics, CircuitBreakerPolicy, Hash, PinnedHashes, RetryPolicy,
};
use decdn_client::{
    BlobTooLarge, Cumulative, HashMismatch, PoolContext, PoolLedger, PullDeadlines,
    RateAboveCeiling, UpstreamVoucherRejected, VoucherProgress, WarmConnection,
    open_progressive_pull, sign_client_binding, stream_fetch, stream_fetch_on, stream_fetch_shared,
    stream_fetch_tracked, stream_fetch_tracked_with_progress,
};
use decdn_incentive::{
    LaneKey, LaneState, MemoryPoolStateStore, PoolStateStore, Voucher, binding_signing_hash,
    min_payment, operator_registry_domain, signed_to_wire_voucher, stream_sig::StreamSigData,
    voucher_domain,
};
use decdn_node::dispatch::ConnectionLimiter;
use decdn_node::handlers::client::{ClientHandler, ClientHandlerDeps, ClientProtocol};
use decdn_node::metrics::Metrics;
use decdn_protocol::client::{
    CHUNK_BYTES, ChunkData, ClientBinding, ClientMessage, StreamError, StreamRequest,
    StreamRequestExt, StreamResponse, StreamResponseBody, VoucherRejectReason,
    encode_stream_response,
};
use decdn_protocol::{ALPN_CLIENT, decode_message, encode_stream_request, read_frame, write_frame};
use iroh::endpoint::{
    ApplicationClose, Connection, ConnectionError, ReadError, ReadToEndError, RecvStream,
    SendStream, VarInt,
};
use iroh::protocol::ProtocolHandler as _;
use iroh::{Endpoint, EndpointAddr};

mod support;
use decdn_node::handlers::timestamp_skew::{MAX_REQUEST_TIMESTAMP_SKEW_US, now_us};
use support::{
    FailingRecordStore, HandlerDomains, build_handler_full, build_handler_full_configured,
    cache_with_blob, empty_cache, fresh_key, local_endpoint, permissive_limiter, read_client_msg,
    read_stream_response, shutdown, spawn_server, spawn_server_counting, write_client_msg,
};

const CHAIN_ID: u64 = 421_614;
const RATE_PER_MB: u64 = 10;

fn stream_domain() -> Eip712Domain {
    operator_registry_domain(CHAIN_ID, Address::repeat_byte(0x11))
}

fn payment_domain() -> Eip712Domain {
    voucher_domain(CHAIN_ID, Address::repeat_byte(0x34))
}

/// The one payment pool the loopback handlers accept: the deployment
/// [`payment_domain`] names.
const fn loopback_deployment() -> decdn_incentive::Deployment {
    decdn_incentive::Deployment {
        chain_id: CHAIN_ID,
        payment_pool: Address::repeat_byte(0x34),
    }
}

/// The handler's lane id of [`lane_key`] on [`loopback_deployment`].
fn lane_id(signer: Address) -> decdn_node::handlers::client::LaneId {
    decdn_node::handlers::client::LaneId {
        deployment: loopback_deployment(),
        key: lane_key(signer),
    }
}

fn binding_domain() -> Eip712Domain {
    operator_registry_domain(CHAIN_ID, Address::repeat_byte(0x99))
}

/// The loopback suite's fixed EIP-712 domains.
fn loopback_domains() -> HandlerDomains {
    HandlerDomains {
        stream_dom: stream_domain(),
        voucher: payment_domain(),
        binding: binding_domain(),
    }
}

const fn pool_id() -> B256 {
    B256::repeat_byte(0xC1)
}

/// Fixed server-operator identity. The seller keys a lane on the serving node's
/// own operator address (`self.eth_signer.address()`), so a lane seeded before
/// the server is built must name the same key the server later runs with. The
/// loopback servers therefore run this fixed key rather than a random one, and
/// every lane / voucher `provider` in the suite is [`operator_addr`].
#[allow(clippy::expect_used)] // fixed-constant key; a bad scalar is a test bug
fn operator_signer() -> Arc<PrivateKeySigner> {
    Arc::new(
        PrivateKeySigner::from_bytes(&B256::repeat_byte(0x42))
            .expect("0x42-repeated is a valid secp256k1 scalar"),
    )
}

/// Address of the fixed [`operator_signer`] — the `provider` every loopback lane
/// pays and every voucher names.
fn operator_addr() -> Address {
    operator_signer().address()
}

/// The lane key a loopback voucher signed by `signer` targets: the fixed
/// [`pool_id`], the paying `signer`, and the [`operator_addr`] provider.
fn lane_key(signer: Address) -> LaneKey {
    LaneKey {
        pool_id: pool_id(),
        signer,
        provider: operator_addr(),
    }
}

/// A fresh lane on [`pool_id`]: `signer` pays [`operator_addr`] with capability
/// cap `cap`, no prior watermark and no expiry.
fn fresh_lane(signer: Address, cap: U256) -> LaneState {
    LaneState::hydrate(
        pool_id(),
        signer,
        operator_addr(),
        cap,
        u64::MAX,
        U256::ZERO,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    )
}

/// Build a `ClientHandler` with the given rate and pool-state store and a 16-stream
/// per-connection cap (the common-case setup).
fn build_handler(
    server_id: iroh::PublicKey,
    server_eth: &Arc<PrivateKeySigner>,
    metrics: &Arc<Metrics>,
    limiter: Arc<ConnectionLimiter>,
    cache: CacheEngine,
    store: Arc<dyn PoolStateStore>,
    rate: u64,
) -> anyhow::Result<Arc<ClientHandler>> {
    build_handler_limited(
        server_id, server_eth, metrics, limiter, cache, store, rate, 16,
    )
}

/// Build a `ClientHandler` exposing the `max_concurrent_streams` knob.
#[allow(clippy::too_many_arguments)]
fn build_handler_limited(
    server_id: iroh::PublicKey,
    server_eth: &Arc<PrivateKeySigner>,
    metrics: &Arc<Metrics>,
    limiter: Arc<ConnectionLimiter>,
    cache: CacheEngine,
    store: Arc<dyn PoolStateStore>,
    rate: u64,
    max_concurrent_streams: usize,
) -> anyhow::Result<Arc<ClientHandler>> {
    build_handler_full(
        server_id,
        server_eth,
        metrics,
        limiter,
        cache,
        store,
        rate,
        &loopback_domains(),
        max_concurrent_streams,
    )
}

/// [`build_handler`] with a construction-time `configure` hook for the optional
/// deps the handler takes at construction (#1254).
#[allow(clippy::too_many_arguments)]
fn build_handler_configured(
    server_id: iroh::PublicKey,
    server_eth: &Arc<PrivateKeySigner>,
    metrics: &Arc<Metrics>,
    limiter: Arc<ConnectionLimiter>,
    cache: CacheEngine,
    store: Arc<dyn PoolStateStore>,
    rate: u64,
    configure: impl FnOnce(&mut ClientHandlerDeps),
) -> anyhow::Result<Arc<ClientHandler>> {
    build_handler_limited_configured(
        server_id, server_eth, metrics, limiter, cache, store, rate, 16, configure,
    )
}

/// [`build_handler_limited`] with a construction-time `configure` hook (#1254).
#[allow(clippy::too_many_arguments)]
fn build_handler_limited_configured(
    server_id: iroh::PublicKey,
    server_eth: &Arc<PrivateKeySigner>,
    metrics: &Arc<Metrics>,
    limiter: Arc<ConnectionLimiter>,
    cache: CacheEngine,
    store: Arc<dyn PoolStateStore>,
    rate: u64,
    max_concurrent_streams: usize,
    configure: impl FnOnce(&mut ClientHandlerDeps),
) -> anyhow::Result<Arc<ClientHandler>> {
    build_handler_full_configured(
        server_id,
        server_eth,
        metrics,
        limiter,
        cache,
        store,
        rate,
        &loopback_domains(),
        max_concurrent_streams,
        configure,
    )
}

/// The honest-requester [`PoolContext`]: a fresh lane for `client_signer` paying
/// [`operator_addr`], carrying an ADR 005 client identity binding over the
/// paying `client_ep`'s node id. The pool-model serve gate refuses any request
/// that cannot prove ownership of a lane, so every honest paid fetch attaches a
/// binding signed by the paying key over the connection's node id.
#[allow(clippy::expect_used)] // signing a fixed binding cannot fail in-test
fn pool_context(
    client_ep: &Endpoint,
    client_signer: Arc<PrivateKeySigner>,
    deposit: U256,
) -> PoolContext {
    let own_node_id = B256::from(*client_ep.id().as_bytes());
    let binding = sign_client_binding(&client_signer, own_node_id, &binding_domain())
        .expect("sign client binding over the loopback client node id");
    PoolContext {
        pool_id: pool_id(),
        provider: operator_addr(),
        deposit,
        client_signer,
        voucher_domain: payment_domain(),
        prior_bytes_delivered: U256::ZERO,
        prior_amount: U256::ZERO,
        client_binding: Some(binding),
        capability: None,
    }
}

/// The UNBOUND requester context (`client_binding: None`): the honest requester
/// sends no ADR 005 identity binding, so the seller cannot resolve a lane signer
/// and refuses the serve. Used by the control tests that prove the binding is
/// what unlocks the paid path.
fn unbound_context(client_signer: Arc<PrivateKeySigner>, deposit: U256) -> PoolContext {
    PoolContext {
        pool_id: pool_id(),
        provider: operator_addr(),
        deposit,
        client_signer,
        voucher_domain: payment_domain(),
        prior_bytes_delivered: U256::ZERO,
        prior_amount: U256::ZERO,
        client_binding: None,
        capability: None,
    }
}

/// Full happy path: a 1.5 MiB blob crosses one voucher-interval boundary plus a
/// closing voucher (two vouchers), the requester hash-verifies the bytes, and
/// the persisted lane state advances to the full byte count.
#[tokio::test(flavor = "multi_thread")]
async fn client_delivery_roundtrip_advances_lane_state() -> anyhow::Result<()> {
    let spans = support::capture_spans();
    let payload = vec![0xABu8; 1_572_864]; // 1.5 MiB
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;

    let client_signer = Arc::new(PrivateKeySigner::random());
    let deposit = U256::from(10_000_000u64);
    let store = Arc::new(MemoryPoolStateStore::new());
    store.record(&LaneState::hydrate(
        pool_id(),
        client_signer.address(),
        operator_addr(),
        deposit,
        u64::MAX,
        U256::ZERO,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    ))?;

    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);
    let store_dyn: Arc<dyn PoolStateStore> = store.clone();
    let handler = build_handler(
        server_id,
        &server_eth,
        &metrics,
        limiter,
        cache,
        store_dyn,
        RATE_PER_MB,
    )?;

    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let server_task = spawn_server(server_ep.clone(), handler);

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);
    let ctx = pool_context(&client_ep, Arc::clone(&client_signer), deposit);

    let got = stream_fetch(
        &client_ep,
        target,
        &ctx,
        &stream_domain(),
        *hash.as_bytes(),
        0,
        now_us(),
        Duration::from_secs(20),
    )
    .await?;

    anyhow::ensure!(
        got.as_ref() == payload.as_slice(),
        "delivered bytes mismatch"
    );

    // The persisted lane advanced: two vouchers (interval + closing), full
    // byte count, non-zero cumulative amount.
    let persisted = store.load_all()?;
    let only = persisted
        .first()
        .ok_or_else(|| anyhow::anyhow!("no persisted lane"))?;
    // ADR 038: metered quantity is bao wire bytes
    let wire = support::bao_wire_len_whole(payload.len() as u64);
    anyhow::ensure!(
        only.last_bytes_delivered() == U256::from(wire),
        "bytes_delivered: {} (expected {wire})",
        only.last_bytes_delivered()
    );
    anyhow::ensure!(only.last_amount() > U256::ZERO, "amount must be non-zero");

    // The real serve path records its end once on its span: completed, with the
    // bytes it wrote and the join keys the requester's spans carry. The server
    // task drains the client's FIN after `StreamEnd`, so its span can close a
    // moment after the fetch returns; wait for it before shutdown would abort it.
    let key = hash.to_string();
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while spans.matching("serve_stream", "hash", &key).is_empty()
        && std::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    shutdown([server_task], [&client_ep, &server_ep]).await?;

    assert_one_completed_inbound_stream(&metrics, 2)?;

    let served = spans.matching("serve_stream", "hash", &key);
    let [span] = served.as_slice() else {
        anyhow::bail!("expected one serve_stream span for the hash, got {served:?}");
    };
    anyhow::ensure!(
        span.fields.get("outcome").map(String::as_str) == Some("completed"),
        "outcome: {span:?}"
    );
    anyhow::ensure!(
        span.fields.get("bytes").is_some_and(|b| b != "0"),
        "bytes: {span:?}"
    );
    anyhow::ensure!(
        span.fields.get("peer").map(String::as_str) == Some(client_ep.id().to_string().as_str()),
        "peer: {span:?}"
    );
    support::assert_serve_waits_recorded(span, payload.len() as u64)?;
    Ok(())
}

/// A peer in `payment.free_peers` gets a zero quote and the blob with no
/// payment (ADR 005 § Quote rules): no binding, no lane, no proof. The node
/// reads the live set per request, so a peer added to it mid-run gets the
/// zero quote on its next request: before, the same unpaid request is refused.
#[tokio::test(flavor = "multi_thread")]
async fn free_peer_gets_a_zero_quote_and_pays_nothing() -> anyhow::Result<()> {
    let payload = vec![0x5Au8; 1_572_864]; // 1.5 MiB: crosses a payment chunk
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;

    let store = Arc::new(MemoryPoolStateStore::new());
    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);
    let store_dyn: Arc<dyn PoolStateStore> = store.clone();
    let free_peers = decdn_node::handlers::client::FreePeers::default();
    let handler = build_handler_configured(
        server_id,
        &server_eth,
        &metrics,
        limiter,
        cache,
        store_dyn,
        RATE_PER_MB,
        |deps| deps.free_peers = Arc::clone(&free_peers),
    )?;

    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let server_task = spawn_server(server_ep.clone(), handler);

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);
    // A signer with no lane at this node: a paying stream would refuse at
    // admission.
    let ctx = unbound_context(Arc::new(PrivateKeySigner::random()), U256::ZERO);
    let domain = stream_domain();
    let fetch = || {
        stream_fetch(
            &client_ep,
            target.clone(),
            &ctx,
            &domain,
            *hash.as_bytes(),
            0,
            now_us(),
            Duration::from_secs(20),
        )
    };

    anyhow::ensure!(
        fetch().await.is_err(),
        "an unlisted peer with no lane must be refused"
    );

    free_peers.store(Arc::new(std::collections::HashSet::from([client_ep.id()])));
    let got = fetch().await?;
    anyhow::ensure!(
        got.as_ref() == payload.as_slice(),
        "delivered bytes mismatch"
    );
    anyhow::ensure!(
        store.load_all()?.is_empty(),
        "a free stream pays on no lane"
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// Two different hashes fetched back-to-back over ONE [`WarmConnection`] reuse the
/// single dialed connection: the server accepts exactly one connection and serves
/// both hashes as separate bi-streams. A pull that closed the connection on
/// `finish` would force the second fetch to fail (or silently re-dial), so this
/// pins connection reuse across hashes.
#[tokio::test(flavor = "multi_thread")]
async fn two_hashes_reuse_one_warm_connection() -> anyhow::Result<()> {
    let payload_a = vec![0x11u8; 400_000];
    let payload_b = vec![0x22u8; 500_000];
    let (cache, hash_a, hash_b, _cache_tmp) = cache_with_two_blobs(&payload_a, &payload_b).await?;

    let client_signer = Arc::new(PrivateKeySigner::random());
    let deposit = U256::from(50_000_000u64);
    let store = Arc::new(MemoryPoolStateStore::new());
    store.record(&LaneState::hydrate(
        pool_id(),
        client_signer.address(),
        operator_addr(),
        deposit,
        u64::MAX,
        U256::ZERO,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    ))?;

    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);
    let store_dyn: Arc<dyn PoolStateStore> = store.clone();
    let handler = build_handler(
        server_id,
        &server_eth,
        &metrics,
        limiter,
        cache,
        store_dyn,
        RATE_PER_MB,
    )?;

    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let (server_task, accepted) = spawn_server_counting(server_ep.clone(), handler);

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);
    let ctx = pool_context(&client_ep, Arc::clone(&client_signer), deposit);

    let warm = WarmConnection::connect(&client_ep, target, Duration::from_secs(20), None).await?;

    let got_a = stream_fetch_on(
        &warm,
        &ctx,
        &stream_domain(),
        *hash_a.as_bytes(),
        0,
        now_us(),
        Duration::from_secs(20),
    )
    .await?;
    anyhow::ensure!(
        got_a.as_ref() == payload_a.as_slice(),
        "hash A bytes mismatch"
    );

    // Hash B pays on the same lane, so its vouchers continue the lane's
    // cumulative totals where hash A left them.
    let after_a = store.load_all()?;
    let lane_a = after_a
        .first()
        .ok_or_else(|| anyhow::anyhow!("no persisted lane after hash A"))?;
    let ctx_b = PoolContext {
        prior_bytes_delivered: lane_a.last_bytes_delivered(),
        prior_amount: lane_a.last_amount(),
        ..ctx
    };
    let got_b = stream_fetch_on(
        &warm,
        &ctx_b,
        &stream_domain(),
        *hash_b.as_bytes(),
        0,
        now_us(),
        Duration::from_secs(20),
    )
    .await?;
    anyhow::ensure!(
        got_b.as_ref() == payload_b.as_slice(),
        "hash B bytes mismatch"
    );

    let dialed = accepted.load(std::sync::atomic::Ordering::SeqCst);
    anyhow::ensure!(
        dialed == 1,
        "expected exactly one accepted connection across two hash fetches, got {dialed}"
    );

    drop(warm);
    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// A [`PeerSource`](decdn_client::PeerSource) with a
/// [`Connections`](decdn_client::Connections) map runs every leg to one node on
/// one connection: two whole-blob drives dial once, and a `NotFound` refusal
/// between them leaves the connection for the next leg.
#[allow(
    clippy::too_many_lines,
    reason = "one fixture: a paid handler, a lane, two drives and a refusal"
)]
#[tokio::test(flavor = "multi_thread")]
async fn peer_source_legs_share_one_connection_across_a_refusal() -> anyhow::Result<()> {
    use decdn_client::driver::drive;
    use decdn_client::{BudgetPacer, ClientRangedStore, Connections, PeerSource};

    let payload_a = vec![0x31u8; 400_000];
    let payload_b = vec![0x42u8; 500_000];
    let (cache, hash_a, hash_b, _cache_tmp) = cache_with_two_blobs(&payload_a, &payload_b).await?;

    let client_signer = Arc::new(PrivateKeySigner::random());
    let deposit = U256::from(50_000_000u64);
    let pool_store = Arc::new(MemoryPoolStateStore::new());
    pool_store.record(&LaneState::hydrate(
        pool_id(),
        client_signer.address(),
        operator_addr(),
        deposit,
        u64::MAX,
        U256::ZERO,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    ))?;
    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);
    let store_dyn: Arc<dyn PoolStateStore> = pool_store.clone();
    let handler = build_handler(
        server_id,
        &server_eth,
        &metrics,
        limiter,
        cache,
        store_dyn,
        RATE_PER_MB,
    )?;
    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let (server_task, accepted) = spawn_server_counting(server_ep.clone(), handler);

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);
    let ctx = pool_context(&client_ep, Arc::clone(&client_signer), deposit);
    let ledger = Arc::new(ctx.new_ledger());
    let ctx = Arc::new(std::sync::Mutex::new(ctx));
    let stream_dom = stream_domain();
    let connections = Connections::new(client_ep.clone());
    let source = PeerSource::new(
        &client_ep,
        target,
        Arc::clone(&ctx),
        Arc::clone(&ledger),
        &stream_dom,
        decdn_protocol::client::NO_NAMESPACE,
        0,
        decdn_client::RateCeiling::new(u64::MAX),
        PullDeadlines::new(Duration::from_secs(10), Duration::from_secs(10), 0)?,
        Some(connections.clone()),
    );
    let pacer = BudgetPacer::new();
    let store_dir = tempfile::tempdir()?;
    let fetch = |name: &'static str, hash: Hash, len: usize| {
        let (source, pacer, ctx, ledger) = (&source, &pacer, &ctx, &ledger);
        let dir = store_dir.path().to_path_buf();
        async move {
            let total = u64::try_from(len)?;
            let store = ClientRangedStore::on_disk(
                &dir.join(format!("{name}.decdn")),
                *hash.as_bytes(),
                total,
            )
            .await?
            .exporting_to(dir.join(name));
            drive(
                &store,
                source,
                pacer,
                ctx,
                ledger,
                *hash.as_bytes(),
                0,
                0,
                None,
                None,
                None,
                None,
            )
            .await?;
            Ok::<_, anyhow::Error>(std::fs::read(dir.join(name))?)
        }
    };

    anyhow::ensure!(fetch("a", hash_a, payload_a.len()).await? == payload_a);
    // A leg naming a pool the node has never seen opens on the hit, and its
    // admission refuses it with `NotFound` at the first proof.
    let known_pool = {
        let mut ctx = ctx
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        std::mem::replace(&mut ctx.pool_id, B256::repeat_byte(0xEE))
    };
    let refused = fetch("refused", hash_a, payload_a.len())
        .await
        .err()
        .ok_or_else(|| anyhow::anyhow!("a leg on an unknown pool must be refused"))?;
    ctx.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .pool_id = known_pool;
    anyhow::ensure!(
        refused.chain().any(|cause| cause
            .downcast_ref::<decdn_client::UpstreamRefused>()
            .is_some_and(|r| *r.error() == StreamError::NotFound)),
        "expected a NotFound refusal, got: {refused:#}"
    );
    anyhow::ensure!(fetch("b", hash_b, payload_b.len()).await? == payload_b);

    anyhow::ensure!(
        connections.dials() == 1,
        "every leg must share one dial, got {}",
        connections.dials()
    );
    let served = accepted.load(std::sync::atomic::Ordering::SeqCst);
    anyhow::ensure!(
        served == 1,
        "the node must accept one connection, got {served}"
    );

    drop(source);
    drop(connections);
    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// Drive a scattered range set across four concurrent sibling stores, then the
/// rest of the blob into one of them, through one `PeerSource` on one ledger
/// against a live handler. The lane is seeded with a live chain from an
/// earlier payer process ([`lane_with_proved_reveals`]), so the fresh ledger
/// trails the node's watermark and every leg's first proof is stale.
#[allow(
    clippy::too_many_lines,
    reason = "one fixture: a paid handler, a lane, and the two drives it serves"
)]
async fn drive_scattered_as_a_restarted_payer() -> anyhow::Result<()> {
    use decdn_client::driver::drive;
    use decdn_client::{BudgetPacer, ClientRangedStore, PeerSource, SharedPool};

    const GROUP: u64 = 16 * 1024;
    let payload: Vec<u8> = (0..32 * GROUP).map(|i| (i % 251) as u8).collect();
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let total = u64::try_from(payload.len())?;

    let client_signer = Arc::new(PrivateKeySigner::random());
    let deposit = U256::from(1_000_000_000u64);
    let pool_store = Arc::new(MemoryPoolStateStore::new());
    pool_store.record(&lane_with_proved_reveals(&client_signer, deposit)?)?;
    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);
    let store_dyn: Arc<dyn PoolStateStore> = pool_store.clone();
    let handler = build_handler(
        server_id,
        &server_eth,
        &metrics,
        limiter,
        cache,
        store_dyn,
        RATE_PER_MB,
    )?;
    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let (server_task, _accepted) = spawn_server_counting(server_ep.clone(), handler);

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);
    let ctx = pool_context(&client_ep, Arc::clone(&client_signer), deposit);
    let ledger = Arc::new(ctx.new_ledger());
    let ctx = Arc::new(std::sync::Mutex::new(ctx));
    let stream_dom = stream_domain();
    let source = PeerSource::new(
        &client_ep,
        target,
        Arc::clone(&ctx),
        Arc::clone(&ledger),
        &stream_dom,
        decdn_protocol::client::NO_NAMESPACE,
        0,
        decdn_client::RateCeiling::new(u64::MAX),
        PullDeadlines::new(Duration::from_secs(10), Duration::from_secs(10), 0)?,
        None,
    );
    // Four sibling fetches of the blob, one store each, on the one lane: the
    // shape of concurrent bundle entries that share a provider.
    let store_dir = tempfile::tempdir()?;
    let mut stores = Vec::new();
    for i in 0..4 {
        let name = format!("blob{i}");
        stores.push(
            ClientRangedStore::on_disk(
                &store_dir.path().join(format!("{name}.decdn")),
                *hash.as_bytes(),
                total,
            )
            .await?
            .exporting_to(store_dir.path().join(name)),
        );
    }

    let spent_ledger = Arc::clone(&ledger);
    let spent = move || spent_ledger.committed().amount;
    let pool = SharedPool {
        spent: &spent,
        quotes: None,
    };
    let scattered: Vec<(u64, u64)> = (0..32).step_by(2).map(|g| (g * GROUP, GROUP)).collect();
    let pacer = BudgetPacer::new();
    let range = |store, (offset, len): (u64, u64)| {
        drive(
            store,
            &source,
            &pacer,
            &ctx,
            &ledger,
            *hash.as_bytes(),
            offset,
            len,
            None,
            None,
            None,
            Some(&pool),
        )
    };
    // Each sibling drives every fourth range of the set, all four at once.
    let siblings = stores.iter().enumerate().map(|(i, store)| {
        let mine: Vec<(u64, u64)> = scattered.iter().copied().skip(i).step_by(4).collect();
        async move {
            for r in mine {
                range(store, r).await?;
            }
            anyhow::Ok(())
        }
    });
    for driven in futures_util::future::join_all(siblings).await {
        driven?;
    }
    // Then the first sibling drives the rest of the blob.
    let first = stores.first().ok_or_else(|| anyhow::anyhow!("no store"))?;
    range(first, (0, 0)).await?;
    anyhow::ensure!(
        std::fs::read(store_dir.path().join("blob0"))? == payload,
        "the range set and the rest assemble the blob byte-exact"
    );
    drop(source);
    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// A restarted payer drives a scattered range set, four legs at a time on one
/// ledger, against a lane whose watermark it lost (#2173). Each 16 KiB leg's
/// only proof is a sealed closing voucher at or below the node's signed anchor, and
/// lane headroom cannot pay it, so the node rejects it with the watermark
/// bundle. The first rejection reseeds the shared ledger; every concurrent leg
/// rejected after it finds the ledger already reseeded and retries. The whole
/// set must still assemble.
#[tokio::test(flavor = "multi_thread")]
async fn a_restarted_payer_heals_a_concurrent_range_set() -> anyhow::Result<()> {
    Box::pin(drive_scattered_as_a_restarted_payer()).await
}

/// A restarted payer's sub-chunk transfer (#1946): the node's lane sits two
/// transfers ahead of the payer's lost watermark. The transfer's only proof is
/// a sealed closing voucher below the signed anchor, which is the proof that
/// pays its chunk, and lane headroom cannot pay it. The node rejects it with
/// the bundle, and the payer reseeds and completes.
#[tokio::test(flavor = "multi_thread")]
async fn a_restarted_payer_heals_a_sub_chunk_transfer() -> anyhow::Result<()> {
    restarted_sub_chunk_transfer(2).await
}

/// The same heal when the node's lane sits exactly ONE transfer ahead: the
/// restarted payer re-signs the node's own watermark for a transfer the same
/// size. The voucher is at the signed anchor, not below it, but it is still
/// stale: the lane already holds that payment, and headroom cannot pay the
/// chunk again. Crediting it nothing and waiting would leave the node waiting
/// on a proof the payer never sends.
#[tokio::test(flavor = "multi_thread")]
async fn a_restarted_payer_heals_a_transfer_that_repeats_the_anchor() -> anyhow::Result<()> {
    restarted_sub_chunk_transfer(1).await
}

/// Run `earlier` healthy 256 KiB transfers, each resuming from the watermark
/// the last one left, then the same transfer from a payer whose watermark is
/// gone. The 8s budget sits below the node's proof-wait backstop (10s with no
/// transport progress, `VOUCHER_READ_TIMEOUT`), so the heal must fire on the
/// rejection itself.
async fn restarted_sub_chunk_transfer(earlier: u64) -> anyhow::Result<()> {
    let payload = vec![0x3Cu8; 256 * 1024];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let (store, signer, deposit) = seeded_store()?;
    let (target, _server_eth, server_ep, server_task, metrics) =
        spawn_handler_server_with_metrics(cache, Arc::clone(&store), RATE_PER_MB, 16).await?;
    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;

    let fetch = |ctx: PoolContext, timestamp_us: u64, budget: Duration| {
        let target = target.clone();
        let client_ep = &client_ep;
        async move {
            stream_fetch(
                client_ep,
                target,
                &ctx,
                &stream_domain(),
                *hash.as_bytes(),
                0,
                timestamp_us,
                budget,
            )
            .await
        }
    };
    for _ in 0..earlier {
        let mut ctx = pool_context(&client_ep, Arc::clone(&signer), deposit);
        if let Some(lane) = store.load_all()?.first() {
            ctx.prior_amount = lane.last_amount();
            ctx.prior_bytes_delivered = lane.last_bytes_delivered();
        }
        let got = fetch(ctx, now_us(), Duration::from_secs(20)).await?;
        anyhow::ensure!(got.as_ref() == payload.as_slice());
    }

    // The restarted payer: its watermark is gone.
    let ctx = pool_context(&client_ep, Arc::clone(&signer), deposit);
    let got = fetch(ctx, now_us(), Duration::from_secs(8)).await?;
    anyhow::ensure!(
        got.as_ref() == payload.as_slice(),
        "the restarted payer must reseed and recover the blob"
    );
    anyhow::ensure!(
        counter(&metrics, "decdn_serve_stream_voucher_rejected_total")? == 1,
        "the heal costs exactly one rejected voucher"
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// One served stream timed its first frame, in the `class` sibling (`hit` or
/// `miss`) and not the other.
fn assert_first_byte_class(metrics: &Metrics, class: &str) -> anyhow::Result<()> {
    let encoded = metrics.encode()?;
    for sibling in ["hit", "miss"] {
        let line = format!(
            "decdn_serve_first_byte_{sibling}_seconds_count {}",
            u64::from(sibling == class)
        );
        anyhow::ensure!(
            metric_line_present(&encoded, &line),
            "missing `{line}`:\n{encoded}"
        );
    }
    Ok(())
}

/// The stream-outcome family counts one completed inbound stream and no failed
/// one, with the `vouchers` it accepted and a non-zero byte count.
fn assert_one_completed_inbound_stream(metrics: &Metrics, vouchers: u64) -> anyhow::Result<()> {
    let encoded = metrics.encode()?;
    for line in [
        "decdn_streams_completed_total{direction=\"inbound\"} 1".to_string(),
        "decdn_streams_failed_total{direction=\"inbound\"} 0".to_string(),
        format!("decdn_vouchers_received_total {vouchers}"),
        // The harness seeds the blob locally, so the availability gate must
        // classify this serve as a complete-blob hit and leave both siblings
        // at zero.
        "decdn_serve_cache_hit_total 1".to_string(),
        "decdn_serve_cache_partial_hit_total 0".to_string(),
        "decdn_serve_cache_miss_total 0".to_string(),
        // The first frame of the hit records into the hit sibling only.
        "decdn_serve_first_byte_hit_seconds_count 1".to_string(),
        "decdn_serve_first_byte_miss_seconds_count 0".to_string(),
    ] {
        anyhow::ensure!(
            metric_line_present(&encoded, &line),
            "missing `{line}`:\n{encoded}"
        );
    }
    anyhow::ensure!(
        !metric_line_present(&encoded, "decdn_bytes_served_total 0"),
        "bytes served must count the delivered frames:\n{encoded}"
    );
    Ok(())
}

/// One voucher accounting interval — [`decdn_protocol::client::CHUNK_BYTES`].
const HARNESS_INTERVAL_BYTES: u64 = decdn_protocol::client::CHUNK_BYTES;

/// Spin up a serving `ClientHandler` that sends only against stream credit (ADR
/// 003 § Credit Window): a stream receives nothing until its own proofs pay
/// for it, and then exactly what the payment covers.
async fn spawn_pipelined_server(
    cache: CacheEngine,
    store: Arc<dyn PoolStateStore>,
) -> anyhow::Result<(
    EndpointAddr,
    Arc<PrivateKeySigner>,
    Endpoint,
    tokio::task::JoinHandle<()>,
)> {
    let (target, server_eth, server_ep, server_task, _metrics) =
        spawn_pipelined_server_with_metrics(cache, store).await?;
    Ok((target, server_eth, server_ep, server_task))
}

/// As [`spawn_pipelined_server`], but also returns the server's `Arc<Metrics>`.
async fn spawn_pipelined_server_with_metrics(
    cache: CacheEngine,
    store: Arc<dyn PoolStateStore>,
) -> anyhow::Result<(
    EndpointAddr,
    Arc<PrivateKeySigner>,
    Endpoint,
    tokio::task::JoinHandle<()>,
    Arc<Metrics>,
)> {
    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);
    let handler = build_handler_full_configured(
        server_id,
        &server_eth,
        &metrics,
        limiter,
        cache,
        store,
        RATE_PER_MB,
        &loopback_domains(),
        16,
        |_| {},
    )?;
    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let server_task = spawn_server(server_ep.clone(), handler);
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);
    Ok((target, server_eth, server_ep, server_task, metrics))
}

/// Open a paid `cdn/client/v1` stream and read past its signed `StreamResponse`,
/// leaving the caller positioned to read `ChunkData`. The raw counterpart to the
/// pipelined requester (#1484): it drives the byte stream by hand so a test can
/// choose exactly when (and whether) to pay.
async fn open_paid_stream(
    conn: &Connection,
    hash: [u8; 32],
    ext: Option<&StreamRequestExt>,
) -> anyhow::Result<(SendStream, RecvStream)> {
    open_paid_range_stream(conn, hash, ext, 0, 0).await
}

/// As [`open_paid_stream`], for the range `[byte_offset, +byte_len)` (`byte_len
/// == 0` is to the blob's end).
async fn open_paid_range_stream(
    conn: &Connection,
    hash: [u8; 32],
    ext: Option<&StreamRequestExt>,
    byte_offset: u64,
    byte_len: u64,
) -> anyhow::Result<(SendStream, RecvStream)> {
    let (mut send, mut recv) = conn
        .open_bi()
        .await
        .map_err(|e| anyhow::anyhow!("open_bi: {e}"))?;
    let req = StreamRequest {
        hash,
        namespace_id: decdn_protocol::client::NO_NAMESPACE,
        payment_pool: decdn_protocol::PoolAccount::eip155(CHAIN_ID, [0x34; 20]),
        pool_id: pool_id().into(),
        byte_offset,
        byte_len,
        timestamp_us: now_us(),
    };
    let payload =
        encode_stream_request(&req, ext).map_err(|e| anyhow::anyhow!("encode request: {e}"))?;
    write_frame(&mut send, &payload)
        .await
        .map_err(|e| anyhow::anyhow!("write request: {e}"))?;
    let (resp, resp_ext) = read_stream_response(&mut recv).await?;
    anyhow::ensure!(resp.body.ok, "delivery refused: {:?}", resp_ext.error());
    Ok((send, recv))
}

/// Read EXACTLY `expect` wire bytes of `ChunkData`, giving each read a generous
/// ceiling so a loaded CI box cannot spuriously truncate a delivery that is in
/// fact coming. Bails if the server sends a non-chunk, stalls before `expect`, or
/// overshoots the expected count. Deterministic under load: it waits for bytes
/// that a correct server WILL send, rather than inferring "done" from a quiet gap.
async fn read_exact_chunks(recv: &mut RecvStream, expect: u64) -> anyhow::Result<()> {
    let mut got: u64 = 0;
    while got < expect {
        let msg = tokio::time::timeout(Duration::from_secs(10), read_client_msg(recv))
            .await
            .map_err(|_| {
                anyhow::anyhow!("server stalled after {got} of {expect} expected wire bytes")
            })??;
        match msg {
            ClientMessage::ChunkData(chunk) => {
                got = got.saturating_add(chunk.bytes().len() as u64);
            }
            other => anyhow::bail!("expected ChunkData, got {other:?}"),
        }
    }
    anyhow::ensure!(
        got == expect,
        "read {got} wire bytes, expected exactly {expect} (server overshot the credit window)"
    );
    Ok(())
}

/// Assert the server has PARKED — that it has sent nothing beyond what was already
/// read and is blocked in the proof wait, awaiting a voucher we are withholding.
///
/// This is the credit-exposure bound, checked as an ABSENCE and therefore robust
/// under parallel test load: a correct pipelining node cannot send past the credit
/// window without a voucher, so no further byte is ever coming and the read times
/// out deterministically. Only a buggy OVER-delivering server makes this read
/// return — and it returns fast, so the timeout only bounds how long we wait to
/// catch that bug, never whether a correct server passes.
async fn assert_parked_awaiting_voucher(recv: &mut RecvStream) -> anyhow::Result<()> {
    // Well inside the node's 2 s first-voucher deadline, so a stream parked
    // before its first voucher is still open when the test pays.
    match tokio::time::timeout(Duration::from_millis(500), read_client_msg(recv)).await {
        Err(_elapsed) => Ok(()),
        Ok(Ok(ClientMessage::ChunkData(chunk))) => anyhow::bail!(
            "server sent {} more wire bytes past the credit window instead of parking for a voucher",
            chunk.bytes().len()
        ),
        Ok(other) => anyhow::bail!("expected the server to park awaiting a voucher; got {other:?}"),
    }
}

/// The wire bytes [`admit_with_first_frames`] pays: four chunk groups, the
/// node's first frame.
const ADMIT_PAY_BYTES: u64 = 64 * 1024;

/// Pay [`ADMIT_PAY_BYTES`] on a stream that answered before admission and read
/// the frames they buy. The voucher is the stream's first proof, so the node
/// admits the stream on it; a test that changes the pool afterwards reaches the
/// mid-stream checks, not admission. Returns the wire bytes received.
async fn admit_with_first_frames(
    send: &mut SendStream,
    recv: &mut RecvStream,
    signer: &PrivateKeySigner,
) -> anyhow::Result<u64> {
    pay_cumulative(send, signer, ADMIT_PAY_BYTES).await?;
    let mut received: u64 = 0;
    while received < ADMIT_PAY_BYTES {
        match tokio::time::timeout(Duration::from_secs(10), read_client_msg(recv)).await?? {
            ClientMessage::ChunkData(chunk) => {
                received = received.saturating_add(chunk.bytes().len() as u64);
            }
            other => anyhow::bail!("expected the admitted stream's first frames, got {other:?}"),
        }
    }
    Ok(received)
}

/// Sign a single cumulative voucher paying for `bytes_delivered` bytes and
/// write it to `send`. Acceptance is implicit — the node sends no ack, it
/// just advances `paid` and (if the wider window has room) keeps delivering.
async fn pay_cumulative(
    send: &mut SendStream,
    signer: &PrivateKeySigner,
    bytes_delivered: u64,
) -> anyhow::Result<()> {
    let amount = min_payment(bytes_delivered, RATE_PER_MB);
    let voucher = Voucher {
        pool_id: pool_id(),
        signer: signer.address(),
        provider: operator_addr(),
        amount,
        bytes_delivered: U256::from(bytes_delivered),
        chain_root: B256::ZERO,
        chunk_price: U256::ZERO,
    }
    .sign(signer, &payment_domain())
    .map_err(|e| anyhow::anyhow!("sign voucher: {e}"))?;
    write_client_msg(
        send,
        &ClientMessage::Voucher(support::wire_voucher_with_share(&voucher)?),
    )
    .await
}

/// The payer's per-lane seed for the `PayWord` tests. A real seed is derived per
/// `(pool_id, signer, provider)` lane and epoch from the payer's key; every test
/// here drives a single lane, so one seed covers each epoch it opens.
const CHAIN_SEED: B256 = B256::repeat_byte(0x5E);

fn chain_root() -> B256 {
    decdn_incentive::root_from_seed(CHAIN_SEED)
}

/// Sign a **metering** voucher: it opens (or re-asserts) a chain at `root`, and
/// commits to the node's quoted per-MB rate as the chunk price. Every reveal
/// that follows inherits that price, which is why the node checks it here.
async fn open_chain(
    send: &mut SendStream,
    signer: &PrivateKeySigner,
    root: B256,
    chunk_price: u64,
    amount: U256,
    bytes_delivered: u64,
) -> anyhow::Result<()> {
    let voucher = Voucher {
        pool_id: pool_id(),
        signer: signer.address(),
        provider: operator_addr(),
        amount,
        bytes_delivered: U256::from(bytes_delivered),
        chain_root: root,
        chunk_price: U256::from(chunk_price),
    }
    .sign(signer, &payment_domain())
    .map_err(|e| anyhow::anyhow!("sign voucher: {e}"))?;
    write_client_msg(
        send,
        &ClientMessage::Voucher(signed_to_wire_voucher(&voucher)?),
    )
    .await
}

/// Release the preimage at `index` on [`CHAIN_SEED`]'s chain — the one-message,
/// no-signature tick that pays for one whole chunk.
async fn release(send: &mut SendStream, index: u8) -> anyhow::Result<()> {
    release_from(send, CHAIN_SEED, index).await
}

/// Release the preimage at `index` on the chain `chain_seed` derives.
async fn release_from(send: &mut SendStream, chain_seed: B256, index: u8) -> anyhow::Result<()> {
    write_client_msg(
        send,
        &ClientMessage::ChunkPreimage(decdn_protocol::client::ChunkPreimage {
            preimage: decdn_incentive::preimage_at(chain_seed, index).into(),
            index,
        }),
    )
    .await
}

/// Read the mid-stream rejection the node answers a bad proof with, and assert
/// its reason. A rejection rides in band as a `StreamError` and closes the
/// stream cleanly — no QUIC reset — precisely so the payer can tell a payment
/// refusal from a network failure.
async fn expect_reject(recv: &mut RecvStream, expected: VoucherRejectReason) -> anyhow::Result<()> {
    loop {
        let msg = tokio::time::timeout(Duration::from_secs(10), read_client_msg(recv))
            .await
            .map_err(|_| anyhow::anyhow!("node never answered with a rejection"))??;
        match msg {
            // Chunks already in flight when we sent the bad proof.
            ClientMessage::ChunkData(_) => {}
            ClientMessage::StreamError(StreamError::VoucherRejected { reason, bundle }) => {
                anyhow::ensure!(reason == expected, "expected {expected:?}, got {reason:?}");
                anyhow::ensure!(
                    bundle.is_none(),
                    "a chain rejection carries no watermark bundle: a preimage has no \
                     signature of its own, so a payment watermark cannot repair it"
                );
                return Ok(());
            }
            other => anyhow::bail!("expected a VoucherRejected, got {other:?}"),
        }
    }
}

/// A serve's first frame is small, so the first byte leaves after a few chunk
/// groups rather than a whole interval. The frames after it still fill the paid
/// interval exactly, and the node parks for its voucher at the same boundary.
#[tokio::test(flavor = "multi_thread")]
async fn the_first_frame_is_small_and_the_interval_still_ends_on_its_boundary() -> anyhow::Result<()>
{
    const FIRST_FRAME_MAX: u64 = 64 * 1024;
    let payload = vec![0x45u8; 8 * 1024 * 1024];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let (store, signer, _deposit) = seeded_store()?;
    let (target, _server_eth, server_ep, server_task, _metrics) =
        spawn_pipelined_server_with_metrics(cache, Arc::clone(&store)).await?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let conn = client_ep
        .connect(target, ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let client_node_id = B256::from(*client_ep.id().as_bytes());
    let ext = binding_ext(&signer, client_node_id)?;
    let (mut send, mut recv) = open_paid_stream(&conn, *hash.as_bytes(), Some(&ext)).await?;
    pay_cumulative(&mut send, &signer, HARNESS_INTERVAL_BYTES).await?;

    let first = tokio::time::timeout(Duration::from_secs(10), read_client_msg(&mut recv))
        .await
        .map_err(|_| anyhow::anyhow!("no first frame"))??;
    let ClientMessage::ChunkData(first) = first else {
        anyhow::bail!("expected ChunkData, got {first:?}");
    };
    let first_len = first.bytes().len() as u64;
    anyhow::ensure!(
        first_len <= FIRST_FRAME_MAX,
        "the first frame carries {first_len} bytes, over {FIRST_FRAME_MAX}"
    );
    read_exact_chunks(&mut recv, HARNESS_INTERVAL_BYTES - first_len).await?;
    assert_parked_awaiting_voucher(&mut recv).await?;

    conn.close(0u32.into(), b"done");
    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// The whole `PayWord` tick, end to end: one signed voucher opens a chain, and
/// from then on each delivered chunk is paid for by a single 33-byte reveal with
/// no signature at all. The node credits the reveal exactly as it would a
/// voucher, so the lane holds a chunk of credit and the node sends it.
#[tokio::test(flavor = "multi_thread")]
async fn a_released_preimage_pays_for_a_chunk_and_resumes_delivery() -> anyhow::Result<()> {
    let payload = vec![0x44u8; 8 * 1024 * 1024];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let (store, signer, _deposit) = seeded_store()?;

    let (target, _server_eth, server_ep, server_task, metrics) =
        spawn_pipelined_server_with_metrics(cache, Arc::clone(&store)).await?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let conn = client_ep
        .connect(target, ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let client_node_id = B256::from(*client_ep.id().as_bytes());
    let ext = binding_ext(&signer, client_node_id)?;
    let (mut send, mut recv) = open_paid_stream(&conn, *hash.as_bytes(), Some(&ext)).await?;

    // Nothing is paid, so the node sends nothing.
    assert_parked_awaiting_voucher(&mut recv).await?;

    // Anchor this stream to the chain, then pay a chunk with a reveal. The
    // anchor voucher itself credits nothing — it re-asserts a cumulative of zero
    // — so the node keeps waiting until the reveal lands.
    open_chain(&mut send, &signer, chain_root(), RATE_PER_MB, U256::ZERO, 0).await?;
    assert_parked_awaiting_voucher(&mut recv).await?;
    release(&mut send, 1).await?;

    // The reveal paid for a whole chunk, so the node sends it.
    read_exact_chunks(&mut recv, HARNESS_INTERVAL_BYTES).await?;
    assert_parked_awaiting_voucher(&mut recv).await?;

    // And it is recorded, on the same lane row a signature would advance.
    let lane = store
        .get(lane_key(signer.address()))?
        .ok_or_else(|| anyhow::anyhow!("lane row missing"))?;
    anyhow::ensure!(
        lane.chain().verified_index == 1,
        "the lane's chain frontier must record the reveal"
    );
    anyhow::ensure!(
        lane.owed() == U256::from(RATE_PER_MB),
        "one chunk at the quoted rate, owed on top of a zero anchor: {}",
        lane.owed()
    );
    // The anchor counts as a voucher and the reveal counts apart from it.
    anyhow::ensure!(counter(&metrics, "decdn_vouchers_received_total")? == 1);
    anyhow::ensure!(counter(&metrics, "decdn_preimage_reveals_received_total")? == 1);

    conn.close(0u32.into(), b"done");
    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// A reveal is a bearer proof: 33 bytes naming no chain. On a stream that has
/// not carried the epoch's root voucher the node cannot say which chain it
/// extends, so it refuses rather than guess. Not fatal — the payer sends the
/// root voucher on this stream and resends.
#[tokio::test(flavor = "multi_thread")]
async fn a_preimage_before_its_epoch_voucher_is_unanchored() -> anyhow::Result<()> {
    let payload = vec![0x45u8; 4 * 1024 * 1024];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let (store, signer, _deposit) = seeded_store()?;

    let (target, _server_eth, server_ep, server_task) =
        spawn_pipelined_server(cache, Arc::clone(&store)).await?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let conn = client_ep
        .connect(target, ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let client_node_id = B256::from(*client_ep.id().as_bytes());
    let ext = binding_ext(&signer, client_node_id)?;
    let (mut send, mut recv) = open_paid_stream(&conn, *hash.as_bytes(), Some(&ext)).await?;

    // A reveal with no anchor on this stream.
    release(&mut send, 1).await?;
    expect_reject(&mut recv, VoucherRejectReason::UnanchoredPreimage).await?;

    conn.close(0u32.into(), b"done");
    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// Index 0 names the chain root and resolves to the voucher's own `amount`, so
/// it proves nothing the voucher does not already say. It is the settlement case
/// at redemption and never travels the wire.
#[tokio::test(flavor = "multi_thread")]
async fn a_preimage_at_index_zero_is_refused() -> anyhow::Result<()> {
    let payload = vec![0x46u8; 4 * 1024 * 1024];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let (store, signer, _deposit) = seeded_store()?;

    let (target, _server_eth, server_ep, server_task) =
        spawn_pipelined_server(cache, Arc::clone(&store)).await?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let conn = client_ep
        .connect(target, ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let client_node_id = B256::from(*client_ep.id().as_bytes());
    let ext = binding_ext(&signer, client_node_id)?;
    let (mut send, mut recv) = open_paid_stream(&conn, *hash.as_bytes(), Some(&ext)).await?;

    open_chain(&mut send, &signer, chain_root(), RATE_PER_MB, U256::ZERO, 0).await?;
    release(&mut send, 0).await?;
    expect_reject(&mut recv, VoucherRejectReason::ChainIndexZero).await?;

    conn.close(0u32.into(), b"done");
    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// A reveal inside the capability's expiry margin is refused with
/// `CapabilityExpired`, exactly as a voucher is, even on a stream the node
/// anchored before the margin started. Otherwise the claim could keep growing
/// after the redeemer's cutoff sweep has read the lane (#2233).
#[tokio::test(flavor = "multi_thread")]
async fn a_preimage_inside_the_expiry_margin_is_refused() -> anyhow::Result<()> {
    let payload = vec![0x49u8; 4 * 1024 * 1024];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let (store, signer, _deposit) = seeded_store()?;
    // The margin starts two seconds from now.
    let cutoff = unix_now()?.saturating_add(2);
    let mut lane = store
        .get(lane_key(signer.address()))?
        .ok_or_else(|| anyhow::anyhow!("lane row missing"))?;
    lane.expiry = cutoff.saturating_add(DEFAULT_EXPIRY_MARGIN);
    store.record(&lane)?;

    let (target, _server_eth, server_ep, server_task) =
        spawn_pipelined_server(cache, Arc::clone(&store)).await?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let conn = client_ep
        .connect(target, ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let client_node_id = B256::from(*client_ep.id().as_bytes());
    let ext = binding_ext(&signer, client_node_id)?;
    let (mut send, mut recv) = open_paid_stream(&conn, *hash.as_bytes(), Some(&ext)).await?;

    // The anchor voucher lands before the margin.
    open_chain(&mut send, &signer, chain_root(), RATE_PER_MB, U256::ZERO, 0).await?;
    anyhow::ensure!(
        unix_now()? < cutoff,
        "the anchor must land before the margin"
    );

    // The reveal lands inside it.
    while unix_now()? < cutoff {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    release(&mut send, 1).await?;
    expect_reject(&mut recv, VoucherRejectReason::CapabilityExpired).await?;

    let lane = store
        .get(lane_key(signer.address()))?
        .ok_or_else(|| anyhow::anyhow!("lane row missing"))?;
    anyhow::ensure!(
        lane.chain().verified_index == 0,
        "the refused reveal must not extend the claim"
    );

    conn.close(0u32.into(), b"done");
    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// A value from another chain never reaches the node's tip, and it cannot: only
/// the payer can produce a value at a given depth. The rejection is terminal —
/// a wrong seed or a wrong chain is a payer bug, not transient state.
#[tokio::test(flavor = "multi_thread")]
async fn a_foreign_preimage_is_refused() -> anyhow::Result<()> {
    let payload = vec![0x47u8; 4 * 1024 * 1024];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let (store, signer, _deposit) = seeded_store()?;

    let (target, _server_eth, server_ep, server_task) =
        spawn_pipelined_server(cache, Arc::clone(&store)).await?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let conn = client_ep
        .connect(target, ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let client_node_id = B256::from(*client_ep.id().as_bytes());
    let ext = binding_ext(&signer, client_node_id)?;
    let (mut send, mut recv) = open_paid_stream(&conn, *hash.as_bytes(), Some(&ext)).await?;

    open_chain(&mut send, &signer, chain_root(), RATE_PER_MB, U256::ZERO, 0).await?;
    write_client_msg(
        &mut send,
        &ClientMessage::ChunkPreimage(decdn_protocol::client::ChunkPreimage {
            preimage: decdn_incentive::preimage_at(B256::repeat_byte(0x5F), 1).into(),
            index: 1,
        }),
    )
    .await?;
    expect_reject(&mut recv, VoucherRejectReason::BadPreimage).await?;

    conn.close(0u32.into(), b"done");
    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// Assert that the node wrote exactly one `rejecting a payment proof` line for
/// `signer`, with `reason` and `with_watermark`. The capture is shared across
/// the binary, so the per-test random signer keeps the filter unique (#2342).
fn assert_one_reject_line(
    spans: &support::SpanCapture,
    signer: &PrivateKeySigner,
    reason: &str,
    with_watermark: bool,
) -> anyhow::Result<()> {
    let lines = spans.events(
        "rejecting a payment proof",
        "signer",
        &signer.address().to_string(),
    );
    let [line] = lines.as_slice() else {
        anyhow::bail!("expected one proof-reject line for the signer, got {lines:?}");
    };
    let with_watermark = with_watermark.to_string();
    anyhow::ensure!(
        line.get("reason").map(String::as_str) == Some(reason)
            && line.get("with_watermark") == Some(&with_watermark),
        "expected reason={reason} with_watermark={with_watermark}: {line:?}"
    );
    Ok(())
}

/// The node MUST check the price it is being paid. A reveal carries no price of
/// its own, so a chain opened at the wrong `chunk_price` would meter every later
/// chunk below the node's quote with no per-tick moment revealing it.
#[tokio::test(flavor = "multi_thread")]
async fn a_chain_opened_below_the_quoted_rate_is_refused() -> anyhow::Result<()> {
    let spans = support::capture_spans();
    let payload = vec![0x48u8; 4 * 1024 * 1024];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let (store, signer, _deposit) = seeded_store()?;

    let (target, _server_eth, server_ep, server_task) =
        spawn_pipelined_server(cache, Arc::clone(&store)).await?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let conn = client_ep
        .connect(target, ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let client_node_id = B256::from(*client_ep.id().as_bytes());
    let ext = binding_ext(&signer, client_node_id)?;
    let (mut send, mut recv) = open_paid_stream(&conn, *hash.as_bytes(), Some(&ext)).await?;

    // A tenth of the quote — the governance-floor price against a node quoting
    // ten times it.
    open_chain(&mut send, &signer, chain_root(), 1, U256::ZERO, 0).await?;
    expect_reject(&mut recv, VoucherRejectReason::ChunkPriceMismatch).await?;
    // The node logs before it writes the frame, so the line is already there.
    assert_one_reject_line(&spans, &signer, "ChunkPriceMismatch", false)?;

    conn.close(0u32.into(), b"done");
    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// A sealed voucher meters no chunk, so it MUST carry a zero price — that is
/// what keeps `chain_root == 0 ⟺ chunk_price == 0` true on both sides of the
/// wire, and it is why nothing downstream needs a branch on the zero root.
#[tokio::test(flavor = "multi_thread")]
async fn a_sealed_voucher_carrying_a_price_is_refused() -> anyhow::Result<()> {
    let payload = vec![0x49u8; 4 * 1024 * 1024];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let (store, signer, _deposit) = seeded_store()?;

    let (target, _server_eth, server_ep, server_task) =
        spawn_pipelined_server(cache, Arc::clone(&store)).await?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let conn = client_ep
        .connect(target, ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let client_node_id = B256::from(*client_ep.id().as_bytes());
    let ext = binding_ext(&signer, client_node_id)?;
    let (mut send, mut recv) = open_paid_stream(&conn, *hash.as_bytes(), Some(&ext)).await?;

    open_chain(
        &mut send,
        &signer,
        B256::ZERO,
        RATE_PER_MB,
        min_payment(HARNESS_INTERVAL_BYTES, RATE_PER_MB),
        HARNESS_INTERVAL_BYTES,
    )
    .await?;
    expect_reject(&mut recv, VoucherRejectReason::ChunkPriceMismatch).await?;

    conn.close(0u32.into(), b"done");
    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// Deepest-preimage-wins, across two concurrent streams on ONE lane.
///
/// The chain's scope is the lane, so both streams share one root and one index
/// space. Stream A skips ahead to index 3 and stream B then offers 1 and 2 —
/// both already covered, so both advance nothing and hash nothing. Stream B's
/// index 5 does advance. The lane converges on the deepest index either stream
/// proved, never on their sum: a claim is a maximum, because a rollover voucher
/// already folds the retired chain into its own amount.
#[tokio::test(flavor = "multi_thread")]
async fn two_streams_on_one_lane_converge_on_the_deepest_index() -> anyhow::Result<()> {
    let payload = vec![0x4Au8; 8 * 1024 * 1024];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let (store, signer, _deposit) = seeded_store()?;

    let (target, _server_eth, server_ep, server_task) =
        spawn_pipelined_server(cache, Arc::clone(&store)).await?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let conn = client_ep
        .connect(target, ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let client_node_id = B256::from(*client_ep.id().as_bytes());
    let ext = binding_ext(&signer, client_node_id)?;

    let (mut send_a, mut recv_a) = open_paid_stream(&conn, *hash.as_bytes(), Some(&ext)).await?;
    let (mut send_b, mut recv_b) = open_paid_stream(&conn, *hash.as_bytes(), Some(&ext)).await?;

    // Each stream anchors ITSELF to the epoch — a sibling having done so is not
    // enough, because a bare reveal is placed against the stream it arrives on.
    open_chain(
        &mut send_a,
        &signer,
        chain_root(),
        RATE_PER_MB,
        U256::ZERO,
        0,
    )
    .await?;
    open_chain(
        &mut send_b,
        &signer,
        chain_root(),
        RATE_PER_MB,
        U256::ZERO,
        0,
    )
    .await?;

    // A skips ahead; B then offers indices already covered, and finally a deeper
    // one. The already-covered reveals are benign, not rejections.
    release(&mut send_a, 3).await?;
    read_exact_chunks(&mut recv_a, HARNESS_INTERVAL_BYTES).await?;
    release(&mut send_b, 1).await?;
    release(&mut send_b, 2).await?;
    release(&mut send_b, 5).await?;
    read_exact_chunks(&mut recv_b, HARNESS_INTERVAL_BYTES).await?;

    // The node reads B's queued reveals one owed chunk at a time, so index 5
    // lands a recoup phase after the chunk just read. Wait for it.
    let deadline = Instant::now() + Duration::from_secs(10);
    let lane = loop {
        let lane = store
            .get(lane_key(signer.address()))?
            .ok_or_else(|| anyhow::anyhow!("lane row missing"))?;
        if lane.chain().verified_index >= 5 || Instant::now() >= deadline {
            break lane;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    anyhow::ensure!(
        lane.chain().verified_index == 5,
        "the lane converges on the deepest index proved, got {}",
        lane.chain().verified_index
    );
    anyhow::ensure!(
        lane.owed() == U256::from(5 * RATE_PER_MB),
        "the lane's claim is a MAXIMUM over the streams, never a sum: {}",
        lane.owed()
    );

    conn.close(0u32.into(), b"done");
    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// A reveal below a sibling's frontier takes no new money, yet still pays its
/// own stream one chunk (ADR 003 § Credit Window).
///
/// The chain index is lane-global, so cross-stream reordering routinely puts one
/// stream's reveal at or below the frontier a faster sibling already advanced.
/// That reveal folds nothing into the lane's payment. Each reveal still claims
/// one chunk for the stream that carries it, out of what the lane has paid and
/// no stream has claimed, so the payment reaches the streams it was meant for
/// in whatever order the reveals arrive, and the streams together never draw
/// more than the lane paid.
#[tokio::test(flavor = "multi_thread")]
async fn a_below_frontier_reveal_claims_its_own_chunk_and_never_more_than_the_lane_paid()
-> anyhow::Result<()> {
    let payload = vec![0x4Bu8; 8 * 1024 * 1024];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let (store, signer, _deposit) = seeded_store()?;

    let (target, _server_eth, server_ep, server_task) =
        spawn_pipelined_server(cache, Arc::clone(&store)).await?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let conn = client_ep
        .connect(target, ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let client_node_id = B256::from(*client_ep.id().as_bytes());
    let ext = binding_ext(&signer, client_node_id)?;

    let (mut send_a, mut recv_a) = open_paid_stream(&conn, *hash.as_bytes(), Some(&ext)).await?;
    let (mut send_b, mut recv_b) = open_paid_stream(&conn, *hash.as_bytes(), Some(&ext)).await?;
    // The fast sibling anchors and pays with a DEEP index, advancing the lane
    // frontier to 5: the lane is paid five chunks. The reveal pays A one chunk,
    // and A parks for its next proof.
    open_chain(
        &mut send_a,
        &signer,
        chain_root(),
        RATE_PER_MB,
        U256::ZERO,
        0,
    )
    .await?;
    release(&mut send_a, 5).await?;
    read_exact_chunks(&mut recv_a, HARNESS_INTERVAL_BYTES).await?;
    assert_parked_awaiting_voucher(&mut recv_a).await?;

    // B anchors and pays with BELOW-frontier reveals. Each folds nothing into the
    // lane's payment, yet each claims one chunk of the four the lane holds
    // unclaimed, so B is sent four chunks.
    open_chain(
        &mut send_b,
        &signer,
        chain_root(),
        RATE_PER_MB,
        U256::ZERO,
        0,
    )
    .await?;
    for index in 1..=4 {
        release(&mut send_b, index).await?;
    }
    read_exact_chunks(&mut recv_b, 4 * HARNESS_INTERVAL_BYTES).await?;

    // The lane's payment is spent: one more below-frontier reveal claims nothing,
    // so B is sent nothing more. The node either keeps waiting or ends B's
    // stream on the stale proofs.
    release(&mut send_b, 2).await?;
    match tokio::time::timeout(Duration::from_secs(2), read_client_msg(&mut recv_b)).await {
        Err(_) | Ok(Err(_) | Ok(ClientMessage::StreamError(_))) => {}
        Ok(Ok(other)) => anyhow::bail!("a replayed reveal must send nothing, got {other:?}"),
    }

    // Billing is a MAXIMUM over the streams, never a sum: the deepest index wins,
    // and the below-frontier reveals took no new money.
    let lane = store
        .get(lane_key(signer.address()))?
        .ok_or_else(|| anyhow::anyhow!("lane row missing"))?;
    anyhow::ensure!(
        lane.chain().verified_index == 5,
        "the lane stays at the deepest index proved, got {}",
        lane.chain().verified_index
    );
    anyhow::ensure!(
        lane.owed() == U256::from(5 * RATE_PER_MB),
        "the below-frontier reveals must take no new money: {}",
        lane.owed()
    );

    conn.close(0u32.into(), b"done");
    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// A stream that has paid nothing on itself is served nothing, whatever its
/// siblings pay (ADR 003 § Credit Window): credit belongs to the stream whose
/// proofs claimed it, so a stream held open unread cannot draw the credit its
/// siblings paid for. The payer's stream completes on its own payment while the
/// silent sibling stays parked, served nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_sibling_that_has_not_paid_draws_none_of_the_lane_payment() -> anyhow::Result<()> {
    let payload = vec![0x4Cu8; 8 * 1024 * 1024];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let (store, signer, _deposit) = seeded_store()?;

    let (target, _server_eth, server_ep, server_task) =
        spawn_pipelined_server(cache, Arc::clone(&store)).await?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let conn = client_ep
        .connect(target, ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let client_node_id = B256::from(*client_ep.id().as_bytes());
    let ext = binding_ext(&signer, client_node_id)?;

    // The silent sibling opens FIRST and never pays, so it is parked in its own
    // proof read before any payment exists on the lane.
    let (_send_b, mut recv_b) = open_paid_stream(&conn, *hash.as_bytes(), Some(&ext)).await?;
    assert_parked_awaiting_voucher(&mut recv_b).await?;

    // The payer opens, pays two intervals, and reads exactly what it paid for:
    // its proofs claim the lane's payment for its own stream.
    let (mut send_a, mut recv_a) = open_paid_stream(&conn, *hash.as_bytes(), Some(&ext)).await?;
    pay_cumulative(&mut send_a, &signer, 2 * HARNESS_INTERVAL_BYTES).await?;
    read_exact_chunks(&mut recv_a, 2 * HARNESS_INTERVAL_BYTES).await?;
    assert_parked_awaiting_voucher(&mut recv_a).await?;

    // The never-paid sibling drew none of that payment: still parked, served
    // nothing.
    assert_parked_awaiting_voucher(&mut recv_b).await?;

    conn.close(0u32.into(), b"done");
    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// Sibling streams share one chain, so a deeper reveal can reach the node before
/// the reveals below it. Each overtaken reveal folds nothing and still claims its
/// own chunk, so ten reveals in the wrong order pay for ten chunks. None of them
/// is rejected, and none spends the per-chunk proof budget of a later frame
/// (#2877).
#[tokio::test(flavor = "multi_thread")]
async fn overtaken_reveals_each_pay_their_chunk() -> anyhow::Result<()> {
    const FUNDED_INTERVALS: u8 = 10;
    let payload = vec![0x5Au8; 16 * 1024 * 1024];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let (store, signer, _deposit) = seeded_store()?;

    let (target, _server_eth, server_ep, server_task, metrics) =
        spawn_pipelined_server_with_metrics(cache, Arc::clone(&store)).await?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let conn = client_ep
        .connect(target, ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let client_node_id = B256::from(*client_ep.id().as_bytes());
    let ext = binding_ext(&signer, client_node_id)?;
    let (mut send, mut recv) = open_paid_stream(&conn, *hash.as_bytes(), Some(&ext)).await?;

    // The deepest reveal overtakes the nine below it: the lane is paid for ten
    // chunks at once, and each reveal still claims one for this stream.
    open_chain(&mut send, &signer, chain_root(), RATE_PER_MB, U256::ZERO, 0).await?;
    release(&mut send, FUNDED_INTERVALS).await?;
    for index in 1..FUNDED_INTERVALS {
        release(&mut send, index).await?;
    }
    read_exact_chunks(
        &mut recv,
        u64::from(FUNDED_INTERVALS) * HARNESS_INTERVAL_BYTES,
    )
    .await?;
    assert_parked_awaiting_voucher(&mut recv).await?;

    // One fresh reveal resumes delivery.
    release(&mut send, FUNDED_INTERVALS + 1).await?;
    read_exact_chunks(&mut recv, HARNESS_INTERVAL_BYTES).await?;

    anyhow::ensure!(
        counter(&metrics, "decdn_serve_stream_proof_budget_exhausted_total")? == 0,
        "an overtaken reveal pays its chunk, so it spends no later frame's budget"
    );
    anyhow::ensure!(
        counter(&metrics, "decdn_serve_stream_voucher_rejected_total")? == 0,
        "an overtaken reveal is an honest race, never a rejection"
    );

    conn.close(0u32.into(), b"done");
    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// A stream whose lane holds no credit is sent nothing: the node sends a frame
/// only when the lane's confirmed payment covers it (ADR 003 § Credit Window).
#[tokio::test(flavor = "multi_thread")]
async fn unpaid_stream_is_served_nothing() -> anyhow::Result<()> {
    let payload = vec![0x22u8; 16 * 1024 * 1024];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let (store, signer, _deposit) = seeded_store()?;

    let (target, _server_eth, server_ep, server_task) =
        spawn_pipelined_server(cache, Arc::clone(&store)).await?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let conn = client_ep
        .connect(target, ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;

    let client_node_id = B256::from(*client_ep.id().as_bytes());
    let ext = binding_ext(&signer, client_node_id)?;
    let (_send, mut recv) = open_paid_stream(&conn, *hash.as_bytes(), Some(&ext)).await?;
    // Nothing is paid, so the node sends nothing and waits for a proof.
    assert_parked_awaiting_voucher(&mut recv).await?;

    conn.close(0u32.into(), b"done");
    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// ADR 005 §Connection lifetime (#1193): a connection with no active stream is
/// closed by the application layer after `APP_IDLE_TIMEOUT`. A short timeout is
/// injected via `ClientHandlerDeps.idle_timeout` so the test need not wait the production 30s.
/// The client opens no stream, so the server's serve loop is idle from the start
/// and must close it; the close is asserted to be the graceful no-error "idle"
/// close (`APP_ERR_NO_ERROR` + reason `"idle"`), not a fault or transport reset.
#[tokio::test(flavor = "multi_thread")]
async fn idle_connection_is_closed_by_the_app_layer() -> anyhow::Result<()> {
    let (cache, _cache_tmp) = empty_cache().await?;
    let store: Arc<dyn PoolStateStore> = Arc::new(MemoryPoolStateStore::new());

    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);
    let handler = build_handler_configured(
        server_id,
        &server_eth,
        &metrics,
        limiter,
        cache,
        store,
        RATE_PER_MB,
        |deps| deps.idle_timeout = Some(Duration::from_millis(300)),
    )?;

    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let server_task = spawn_server(server_ep.clone(), handler);

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);
    let conn = client_ep
        .connect(target, ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;

    // No stream is ever opened: the serve loop is idle from the first poll and
    // must close us after the injected 300ms window. The outer 10s bound is
    // generous against CI jitter yet still fails if the idle arm never fires.
    let err = tokio::time::timeout(Duration::from_secs(10), conn.closed())
        .await
        .map_err(|_| anyhow::anyhow!("connection was not idle-closed within 10s"))?;

    ensure_graceful_idle_close(&err)?;

    // The reap must be metered, not just logged at `debug!` — the counter is the
    // operator's only signal for the streamless-keep-alive abuse pattern (#1193).
    // Asserting the exact `name value` line also guards the recorder wiring: a
    // typo'd metric name or a bump of the wrong counter would fail here.
    let encoded = metrics.encode()?;
    anyhow::ensure!(
        metric_line_present(&encoded, "decdn_client_idle_close_total 1"),
        "idle-close must bump decdn_client_idle_close_total; got:\n{encoded}"
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// ADR 005 §Connection lifetime (#1193): the app-layer idle reaper must (a) NOT
/// close a connection while a stream is still being served, and (b) re-arm from
/// that stream's completion — the two invariants the never-opened-a-stream test
/// above cannot reach. The client opens one stream and parks it mid-request (it
/// sends only the frame's length prefix, so the server blocks in `read_frame`),
/// holding the serve loop's `inflight` non-empty; the connection must survive
/// several idle windows. Completing the frame lets the serve future finish and
/// empties `inflight`; the reaper then re-arms and reaps the now-idle connection.
#[tokio::test(flavor = "multi_thread")]
async fn in_flight_stream_defers_idle_close_then_reaps_on_completion() -> anyhow::Result<()> {
    // Frame-body length promised in the prefix but withheld to park the server's
    // `read_frame`; a single varint byte since 64 < 128.
    const BODY_LEN: u8 = 64;

    let (cache, _cache_tmp) = empty_cache().await?;
    let store: Arc<dyn PoolStateStore> = Arc::new(MemoryPoolStateStore::new());

    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);
    let idle = Duration::from_millis(150);
    let handler = build_handler_configured(
        server_id,
        &server_eth,
        &metrics,
        limiter,
        cache,
        store,
        RATE_PER_MB,
        |deps| deps.idle_timeout = Some(idle),
    )?;

    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let server_task = spawn_server(server_ep.clone(), handler);

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);
    let conn = client_ep
        .connect(target, ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;

    // Open a stream and send ONLY the frame's length prefix, then withhold the
    // body. The server accepts the stream and parks in `read_frame`'s
    // `read_exact`, so its serve future stays in `inflight` — held there well
    // within the 5s request-read timeout.
    let (mut send, _recv) = conn
        .open_bi()
        .await
        .map_err(|e| anyhow::anyhow!("open_bi: {e}"))?;
    send.write_all(&[BODY_LEN])
        .await
        .map_err(|e| anyhow::anyhow!("write frame len: {e}"))?;

    // (a) Gating: with a stream in flight the reaper is disabled, so the
    // connection must NOT be closed even after several idle windows. A resolved
    // `closed()` here means the `inflight.is_empty()` gate is broken and a live
    // stream was truncated. The `idle * 5` bound is well past the idle window yet
    // far short of the 5s read timeout, so a pass is the gate holding open, not
    // the parked read expiring.
    let premature = tokio::time::timeout(idle * 5, conn.closed()).await;
    anyhow::ensure!(
        premature.is_err(),
        "connection was idle-closed while a stream was in flight: {premature:?}"
    );

    // Complete the frame; the 64 bytes decode to no valid request, so the server
    // resets the stream and its serve future returns, emptying `inflight`.
    send.write_all(&[0xFFu8; BODY_LEN as usize])
        .await
        .map_err(|e| anyhow::anyhow!("write frame body: {e}"))?;

    // (b) Re-arm: from that completion the idle clock restarts and must reap the
    // now-streamless connection with the same graceful no-error "idle" close.
    let err = tokio::time::timeout(Duration::from_secs(10), conn.closed())
        .await
        .map_err(|_| {
            anyhow::anyhow!("connection was not idle-closed after the stream completed")
        })?;
    ensure_graceful_idle_close(&err)?;

    // Exactly one connection was reaped, and only after the stream finished.
    let encoded = metrics.encode()?;
    anyhow::ensure!(
        metric_line_present(&encoded, "decdn_client_idle_close_total 1"),
        "post-stream idle-close must bump decdn_client_idle_close_total; got:\n{encoded}"
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// One cached blob exposed by an [`IdleFixture`].
#[derive(Clone, Copy)]
struct IdleBlob {
    hash: Hash,
    /// Bao wire bytes the whole-blob delivery emits (content plus interleaved
    /// proof, ADR 038) — what a raw client must read before the server parks on
    /// the closing voucher, and what that voucher must cover.
    wire_bytes: u64,
}

/// A server serving one or more blobs under an injected idle window, plus
/// everything a raw client needs to drive paid deliveries against it — the
/// shared fixture for the #1261 and #1287 idle-close guard tests below.
struct IdleFixture {
    target: EndpointAddr,
    /// The lane's authorized client — the key a voucher must recover to.
    client_signer: Arc<PrivateKeySigner>,
    store: Arc<MemoryPoolStateStore>,
    blobs: Vec<IdleBlob>,
    metrics: Arc<Metrics>,
    server_ep: Endpoint,
    server_task: tokio::task::JoinHandle<()>,
    _cache_tmp: tempfile::TempDir,
}

impl IdleFixture {
    fn blob(&self, index: usize) -> anyhow::Result<IdleBlob> {
        self.blobs
            .get(index)
            .copied()
            .ok_or_else(|| anyhow::anyhow!("idle fixture has no blob at index {index}"))
    }
}

/// Build an [`IdleFixture`] serving `payload` with `idle` injected as the
/// app-layer idle-close window (so a test need not wait the production 30s).
async fn idle_fixture(payload: &[u8], idle: Duration) -> anyhow::Result<IdleFixture> {
    idle_fixture_capped(payload, idle, u32::MAX).await
}

/// [`idle_fixture`] with a dispatch limiter of `max_concurrent_handlers = cap`
/// and a server that serves its connections concurrently.
async fn idle_fixture_capped(
    payload: &[u8],
    idle: Duration,
    cap: u32,
) -> anyhow::Result<IdleFixture> {
    let (cache, hash, cache_tmp) = cache_with_blob(payload).await?;

    idle_fixture_with_cache(
        cache,
        vec![IdleBlob {
            hash,
            wire_bytes: support::bao_wire_len_whole(payload.len() as u64),
        }],
        cache_tmp,
        idle,
        Some(cap),
    )
    .await
}

/// Build an [`IdleFixture`] serving two distinct blobs on the same connection.
async fn idle_fixture_with_two_blobs(
    a: &[u8],
    b: &[u8],
    idle: Duration,
) -> anyhow::Result<IdleFixture> {
    let (cache, hash_a, hash_b, cache_tmp) = cache_with_two_blobs(a, b).await?;
    idle_fixture_with_cache(
        cache,
        vec![
            IdleBlob {
                hash: hash_a,
                wire_bytes: support::bao_wire_len_whole(a.len() as u64),
            },
            IdleBlob {
                hash: hash_b,
                wire_bytes: support::bao_wire_len_whole(b.len() as u64),
            },
        ],
        cache_tmp,
        idle,
        None,
    )
    .await
}

/// Wire an idle-close handler around a pre-populated cache without duplicating
/// the loopback endpoint and payment pool setup. `cap: None` is a permissive
/// limiter and a server that serves one connection at a time; `Some(cap)` is
/// a dispatch limiter of that cap and a server that serves connections
/// concurrently.
async fn idle_fixture_with_cache(
    cache: CacheEngine,
    blobs: Vec<IdleBlob>,
    cache_tmp: tempfile::TempDir,
    idle: Duration,
    cap: Option<u32>,
) -> anyhow::Result<IdleFixture> {
    let client_signer = Arc::new(PrivateKeySigner::random());
    let store = Arc::new(MemoryPoolStateStore::new());
    store.record(&LaneState::hydrate(
        pool_id(),
        client_signer.address(),
        operator_addr(),
        U256::from(10_000_000u64),
        u64::MAX,
        U256::ZERO,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    ))?;

    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let metrics = Arc::new(Metrics::new());
    let limiter = support::capped_limiter(&metrics, cap.unwrap_or(u32::MAX));
    let store_dyn: Arc<dyn PoolStateStore> = store.clone();
    let handler = build_handler_configured(
        server_id,
        &server_eth,
        &metrics,
        limiter,
        cache,
        store_dyn,
        RATE_PER_MB,
        |deps| deps.idle_timeout = Some(idle),
    )?;

    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let server_task = if cap.is_some() {
        support::spawn_server_concurrent(server_ep.clone(), handler)
    } else {
        spawn_server(server_ep.clone(), handler)
    };

    Ok(IdleFixture {
        target: EndpointAddr::new(server_id).with_ip_addr(server_addr),
        client_signer,
        store,
        blobs,
        metrics,
        server_ep,
        server_task,
        _cache_tmp: cache_tmp,
    })
}

/// A raw `cdn/client/v1` delivery parked before its one voucher: the signed
/// response has been read, no chunk has been sent, and the server is blocked in
/// the first-proof wait. So its `serve_stream` future is genuinely held in the
/// serve loop's `inflight` set, until the test pays or the 2 s first-proof
/// deadline ends it.
struct StalledDelivery {
    send: SendStream,
    recv: RecvStream,
    /// Wire bytes the delivery carries, and therefore what its voucher must cover.
    wire_bytes: u64,
}

/// Cumulative lane state used to settle a sequence of raw stalled streams.
#[derive(Clone, Copy, Default)]
struct VoucherTotals {
    wire_bytes: u64,
    amount: U256,
}

/// Open a real paid delivery and stop before its one voucher.
///
/// The honest requester (`stream_fetch`) owns its connection internally, so a
/// caller cannot watch the server idle-close it, and it pays ahead the moment
/// it opens. This drives the stream by hand so the test keeps the connection
/// AND chooses when to pay: it sends the `StreamRequest`, reads the signed
/// `StreamResponse`, and stops there. A node sends only against the lane's
/// credit, so with a payload well under one chunk the server waits for the one
/// voucher that pays the whole `expected_wire` delivery — the stall is a
/// protocol-level rendezvous, not a race, and it holds until the test pays or
/// the handler's proof wait ends it. The first-proof wait is a fixed 2 s
/// (`FIRST_VOUCHER_TIMEOUT`) from the answer, whatever sibling streams on the
/// connection send, so a test pays within that window.
async fn stall_delivery_at_closing_voucher(
    conn: &Connection,
    hash: [u8; 32],
    expected_wire: u64,
    ext: Option<&StreamRequestExt>,
) -> anyhow::Result<StalledDelivery> {
    let (mut send, mut recv) = conn
        .open_bi()
        .await
        .map_err(|e| anyhow::anyhow!("open_bi: {e}"))?;

    let req = StreamRequest {
        hash,
        namespace_id: decdn_protocol::client::NO_NAMESPACE,
        payment_pool: decdn_protocol::PoolAccount::eip155(CHAIN_ID, [0x34; 20]),
        pool_id: pool_id().into(),
        byte_offset: 0,
        byte_len: 0,
        timestamp_us: now_us(),
    };
    let payload =
        encode_stream_request(&req, ext).map_err(|e| anyhow::anyhow!("encode request: {e}"))?;
    write_frame(&mut send, &payload)
        .await
        .map_err(|e| anyhow::anyhow!("write request: {e}"))?;

    let (resp, resp_ext) = read_stream_response(&mut recv).await?;
    anyhow::ensure!(resp.body.ok, "delivery refused: {:?}", resp_ext.error());
    let wire_bytes = expected_wire;

    Ok(StalledDelivery {
        send,
        recv,
        wire_bytes,
    })
}

impl StalledDelivery {
    /// Pay the delivery's voucher and read the delivery out to its `StreamEnd`,
    /// releasing the server's `serve_stream` future. Returns the instant the
    /// CLIENT saw `StreamEnd` — a lower bound on the server-side stream close the
    /// idle clock is required to count from — plus the new cumulative totals.
    async fn pay_and_finish(
        mut self,
        signer: &PrivateKeySigner,
        prior: VoucherTotals,
    ) -> anyhow::Result<(Instant, VoucherTotals)> {
        let amount_delta = min_payment(self.wire_bytes, RATE_PER_MB);
        let settled = VoucherTotals {
            wire_bytes: prior
                .wire_bytes
                .checked_add(self.wire_bytes)
                .ok_or_else(|| anyhow::anyhow!("voucher wire-byte total overflow"))?,
            amount: prior
                .amount
                .checked_add(amount_delta)
                .ok_or_else(|| anyhow::anyhow!("voucher amount overflow"))?,
        };
        let voucher = Voucher {
            pool_id: pool_id(),
            signer: signer.address(),
            provider: operator_addr(),
            // Exactly the advertised-rate minimum for the bytes served, which
            // clears the handler's exact per-delta `verify_rate`. The
            // node applies no cumulative rate-floor check.
            amount: settled.amount,
            bytes_delivered: U256::from(settled.wire_bytes),
            chain_root: B256::ZERO,
            chunk_price: U256::ZERO,
        }
        .sign(signer, &payment_domain())
        .map_err(|e| anyhow::anyhow!("sign voucher: {e}"))?;
        // The voucher assigns exactly this delivery's bytes to its stream.
        let mut wire = signed_to_wire_voucher(&voucher)?;
        wire.stream_bytes = self.wire_bytes;
        write_client_msg(&mut self.send, &ClientMessage::Voucher(wire)).await?;

        // Acceptance is implicit — the server sends no ack. The voucher credits
        // the stream, so the server sends the whole delivery and then `StreamEnd`.
        read_exact_chunks(&mut self.recv, self.wire_bytes).await?;
        match read_client_msg(&mut self.recv).await? {
            ClientMessage::StreamEnd => {}
            other => anyhow::bail!("expected StreamEnd, got {other:?}"),
        }
        Ok((Instant::now(), settled))
    }

    /// Sign and send a voucher carrying an explicit cumulative
    /// `(bytes_delivered, amount)`, then read and return the node's next message.
    /// Unlike [`Self::pay_and_finish`] this hands the caller an arbitrary
    /// watermark, so a test can inject a malformed or out-of-order voucher and
    /// assert how the node rejects it. The voucher's share is this stream's whole
    /// delivery.
    async fn send_cumulative_voucher(
        &mut self,
        signer: &PrivateKeySigner,
        bytes_delivered: u64,
        amount: U256,
    ) -> anyhow::Result<ClientMessage> {
        // One closing voucher pays this whole stream.
        let share = self.wire_bytes;
        self.send_cumulative_voucher_sharing(signer, bytes_delivered, amount, share)
            .await
    }

    /// [`Self::send_cumulative_voucher`], with the voucher assigning `share`
    /// bytes of the lane's payment to this stream (`stream_bytes`).
    async fn send_cumulative_voucher_sharing(
        &mut self,
        signer: &PrivateKeySigner,
        bytes_delivered: u64,
        amount: U256,
        share: u64,
    ) -> anyhow::Result<ClientMessage> {
        let voucher = Voucher {
            pool_id: pool_id(),
            signer: signer.address(),
            provider: operator_addr(),
            amount,
            bytes_delivered: U256::from(bytes_delivered),
            chain_root: B256::ZERO,
            chunk_price: U256::ZERO,
        }
        .sign(signer, &payment_domain())
        .map_err(|e| anyhow::anyhow!("sign voucher: {e}"))?;
        let mut wire = signed_to_wire_voucher(&voucher)?;
        wire.stream_bytes = share;
        write_client_msg(&mut self.send, &ClientMessage::Voucher(wire)).await?;
        read_client_msg(&mut self.recv).await
    }
}

/// Drive a raw `cdn/client/v1` request expecting a pre-serve refusal: send the
/// `StreamRequest` and read only the `StreamResponse` — a refused request never
/// emits `ChunkData`, so there is nothing to stall on. Sibling of
/// [`stall_delivery_at_closing_voucher`] for gates (like the per-lane admission
/// cap) that refuse before delivery begins.
async fn open_expecting_refusal(
    conn: &Connection,
    hash: [u8; 32],
    ext: Option<&StreamRequestExt>,
) -> anyhow::Result<(
    decdn_protocol::client::StreamResponse,
    decdn_protocol::client::StreamResponseExt,
)> {
    let (mut send, mut recv) = conn
        .open_bi()
        .await
        .map_err(|e| anyhow::anyhow!("open_bi: {e}"))?;

    let req = StreamRequest {
        hash,
        namespace_id: decdn_protocol::client::NO_NAMESPACE,
        payment_pool: decdn_protocol::PoolAccount::eip155(CHAIN_ID, [0x34; 20]),
        pool_id: pool_id().into(),
        byte_offset: 0,
        byte_len: 0,
        timestamp_us: now_us(),
    };
    let payload =
        encode_stream_request(&req, ext).map_err(|e| anyhow::anyhow!("encode request: {e}"))?;
    write_frame(&mut send, &payload)
        .await
        .map_err(|e| anyhow::anyhow!("write request: {e}"))?;

    read_stream_response(&mut recv).await
}

/// Assert `err` is the handler's graceful app-layer idle close: `APP_ERR_NO_ERROR`
/// (0x00) with reason `"idle"`, not a fault code or a transport reset.
fn ensure_graceful_idle_close(err: &ConnectionError) -> anyhow::Result<()> {
    match err {
        ConnectionError::ApplicationClosed(ac) => {
            anyhow::ensure!(
                ac.error_code.into_inner() == 0,
                "idle close must use the no-error code, got {}",
                ac.error_code.into_inner()
            );
            anyhow::ensure!(
                ac.reason.as_ref() == b"idle",
                "idle close reason: {:?}",
                ac.reason
            );
            Ok(())
        }
        other => anyhow::bail!("expected a graceful application idle-close, got {other:?}"),
    }
}

/// ADR 005 §Connection lifetime (#1261): a stalled paid delivery survives the
/// idle window and then settles at the exact byte count. The sibling test above
/// already pins the `inflight.is_empty()` gate itself (it kills the same
/// delete/invert mutations); what this test adds is the PARK POINT and the
/// settlement assertions — the server has answered and waits for the stream's
/// first proof, with no chunk sent, so this is the test that fails if the
/// deferral is ever narrowed to the request-read phase alone (e.g. by moving
/// the reaper inside `serve_stream`).
#[tokio::test(flavor = "multi_thread")]
async fn active_delivery_stream_defers_idle_close() -> anyhow::Result<()> {
    // 64 KiB: far under the fixed voucher accounting interval, so the delivery
    // has exactly one (closing) voucher and the park point is unambiguous.
    let payload = vec![0x3Du8; 64 * 1024];
    let idle = Duration::from_millis(150);
    let fx = idle_fixture(&payload, idle).await?;
    let blob = fx.blob(0)?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let conn = client_ep
        .connect(fx.target.clone(), ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let client_node_id = B256::from(*client_ep.id().as_bytes());
    let ext = binding_ext(&fx.client_signer, client_node_id)?;
    let stalled = stall_delivery_at_closing_voucher(
        &conn,
        *blob.hash.as_bytes(),
        blob.wire_bytes,
        Some(&ext),
    )
    .await?;

    // The reaper is disabled while the stream is in flight: no close, however many
    // idle windows pass. `idle * 5` is well past the window yet short of the
    // 2 s first-proof wait, so a pass is the gate holding, not the park
    // expiring.
    let premature = tokio::time::timeout(idle * 5, conn.closed()).await;
    anyhow::ensure!(
        premature.is_err(),
        "connection was idle-closed while a paid delivery was in flight: {premature:?}"
    );

    // Delivery completes once the test pays, and the lane advanced by exactly
    // the delivery's wire bytes — proof the stall did not corrupt or truncate
    // the delivery it was holding open.
    let (_completed_at, _totals) = stalled
        .pay_and_finish(&fx.client_signer, VoucherTotals::default())
        .await?;
    let persisted = fx.store.load_all()?;
    let only = persisted
        .first()
        .ok_or_else(|| anyhow::anyhow!("no persisted lane"))?;
    anyhow::ensure!(
        only.last_bytes_delivered() == U256::from(blob.wire_bytes),
        "bytes_delivered: {} (expected {})",
        only.last_bytes_delivered(),
        blob.wire_bytes
    );

    drop(conn);
    shutdown([fx.server_task], [&client_ep, &fx.server_ep]).await?;
    Ok(())
}

/// ADR 005 §Connection lifetime (#1261): the idle clock counts from the LAST
/// STREAM'S CLOSE, not from connection accept. The serve loop builds a fresh
/// `tokio::time::sleep(idle_timeout)` on every iteration; hoisting it into a
/// single `tokio::pin!`'d binding before the loop — a plausible "avoid
/// re-allocating a timer" refactor — would silently make the countdown run from
/// accept, and every other idle test would stay green.
///
/// This one holds a real delivery in flight for `idle * 3`, so a timer armed at
/// connection start has long since expired by the time the stream closes. The
/// close must then arrive a further ~`idle` AFTER completion. Under the hoisted
/// variant the already-expired timer is merely gated off by `is_empty()`, so it
/// fires on the first iteration after `inflight` drains — landing within a
/// round-trip of completion, an order of magnitude under the floor asserted
/// below.
#[tokio::test(flavor = "multi_thread")]
async fn idle_clock_re_arms_from_last_stream_close() -> anyhow::Result<()> {
    let payload = vec![0x4Eu8; 64 * 1024];
    let idle = Duration::from_millis(400);
    let fx = idle_fixture(&payload, idle).await?;
    let blob = fx.blob(0)?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let conn = client_ep
        .connect(fx.target.clone(), ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let client_node_id = B256::from(*client_ep.id().as_bytes());
    let ext = binding_ext(&fx.client_signer, client_node_id)?;
    let stalled = stall_delivery_at_closing_voucher(
        &conn,
        *blob.hash.as_bytes(),
        blob.wire_bytes,
        Some(&ext),
    )
    .await?;

    // Park past `connect + idle` so the two candidate origins are unambiguously
    // separated: a clock counting from accept is already due when we pay.
    tokio::time::sleep(idle * 3).await;
    let (completed_at, _totals) = stalled
        .pay_and_finish(&fx.client_signer, VoucherTotals::default())
        .await?;

    let err = tokio::time::timeout(Duration::from_secs(10), conn.closed())
        .await
        .map_err(|_| {
            anyhow::anyhow!("connection was not idle-closed after the stream completed")
        })?;
    // Both endpoints of this measurement are stamped client-side, so the two
    // loopback flight times largely cancel. What does NOT cancel is that the
    // server writes `StreamEnd` BEFORE `serve_stream` returns, so it re-arms
    // strictly after the instant `completed_at` records: the interval is
    // `idle + (re-arm - StreamEnd write)`, i.e. it can only over-report the
    // server's own delay. That direction is what makes the floor below safe.
    let since_completion = completed_at.elapsed();
    ensure_graceful_idle_close(&err)?;

    // The ORDERING property, with slack for scheduling jitter on a loaded runner:
    // the close is a fresh window measured from the stream's close, not the
    // already-elapsed remainder of a window armed at connection start (which would
    // land within a round-trip of completion, an order of magnitude under this floor).
    let floor = idle.mul_f64(0.8);
    anyhow::ensure!(
        since_completion >= floor,
        "idle clock did not re-arm from the stream's close: closed {since_completion:?} after \
         completion, expected at least {floor:?} (a hoisted timer counts from connection accept)"
    );

    anyhow::ensure!(
        metric_line_present(&fx.metrics.encode()?, "decdn_client_idle_close_total 1"),
        "the re-armed reap must bump decdn_client_idle_close_total"
    );

    shutdown([fx.server_task], [&client_ep, &fx.server_ep]).await?;
    Ok(())
}

/// ADR 005 §Connection lifetime (#1287): every completed stream must re-arm
/// the idle clock, not only the first one. Three paid deliveries finish on the
/// same connection, with each successor starting before the previous fresh
/// idle window expires. The connection survives every cadence, then one final
/// uninterrupted idle window reaps it exactly once.
#[tokio::test(flavor = "multi_thread")]
async fn idle_clock_re_arms_after_each_completed_stream() -> anyhow::Result<()> {
    let payload = vec![0x6Au8; 64 * 1024];
    let idle = Duration::from_secs(1);
    let activity_cadence = idle.mul_f64(0.6);
    let fx = idle_fixture(&payload, idle).await?;
    let blob = fx.blob(0)?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let conn = client_ep
        .connect(fx.target.clone(), ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let client_node_id = B256::from(*client_ep.id().as_bytes());
    let ext = binding_ext(&fx.client_signer, client_node_id)?;
    let mut totals = VoucherTotals::default();
    let mut final_completion = Instant::now();

    for round in 1..=3 {
        let stalled = stall_delivery_at_closing_voucher(
            &conn,
            *blob.hash.as_bytes(),
            blob.wire_bytes,
            Some(&ext),
        )
        .await?;
        let (completed_at, settled) = stalled.pay_and_finish(&fx.client_signer, totals).await?;
        totals = settled;
        final_completion = completed_at;

        if round < 3 {
            let premature = tokio::time::timeout(activity_cadence, conn.closed()).await;
            anyhow::ensure!(
                premature.is_err(),
                "connection closed after re-arm round {round}, before the next activity: \
                 {premature:?}"
            );
        }
    }

    let err = tokio::time::timeout(Duration::from_secs(10), conn.closed())
        .await
        .map_err(|_| anyhow::anyhow!("connection was not reaped after the final idle window"))?;
    // The server re-arms only after writing StreamEnd, so measuring from the
    // client's read can only over-report the server-side idle delay.
    let since_completion = final_completion.elapsed();
    ensure_graceful_idle_close(&err)?;
    let floor = idle.mul_f64(0.8);
    anyhow::ensure!(
        since_completion >= floor,
        "final idle window was not freshly armed: closed {since_completion:?} after completion, \
         expected at least {floor:?}"
    );

    let persisted = fx.store.load_all()?;
    let only = persisted
        .first()
        .ok_or_else(|| anyhow::anyhow!("no persisted lane"))?;
    anyhow::ensure!(
        only.last_bytes_delivered() == U256::from(totals.wire_bytes),
        "bytes_delivered: {} (expected {})",
        only.last_bytes_delivered(),
        totals.wire_bytes
    );
    anyhow::ensure!(
        metric_line_present(&fx.metrics.encode()?, "decdn_client_idle_close_total 1"),
        "repeated re-arms must end in exactly one metered idle-close"
    );

    shutdown([fx.server_task], [&client_ep, &fx.server_ep]).await?;
    Ok(())
}

/// ADR 005 §Connection lifetime (#1287): draining one completed future from
/// a connection with two concurrent paid streams must not arm the idle reaper.
/// Only after BOTH streams finish may the fresh idle window begin.
#[tokio::test(flavor = "multi_thread")]
async fn concurrent_streams_all_finish_before_idle_clock_arms() -> anyhow::Result<()> {
    let payload_a = vec![0x71u8; 48 * 1024];
    let payload_b = vec![0x82u8; 64 * 1024];
    let idle = Duration::from_millis(300);
    let fx = idle_fixture_with_two_blobs(&payload_a, &payload_b, idle).await?;
    let blob_a = fx.blob(0)?;
    let blob_b = fx.blob(1)?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let conn = client_ep
        .connect(fx.target.clone(), ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let client_node_id = B256::from(*client_ep.id().as_bytes());
    let ext = binding_ext(&fx.client_signer, client_node_id)?;
    let stalled_a = stall_delivery_at_closing_voucher(
        &conn,
        *blob_a.hash.as_bytes(),
        blob_a.wire_bytes,
        Some(&ext),
    )
    .await?;
    let stalled_b = stall_delivery_at_closing_voucher(
        &conn,
        *blob_b.hash.as_bytes(),
        blob_b.wire_bytes,
        Some(&ext),
    )
    .await?;

    let (_first_completed_at, totals) = stalled_a
        .pay_and_finish(&fx.client_signer, VoucherTotals::default())
        .await?;

    // One completed future may be drained, but the second delivery remains in
    // `inflight`; surviving three whole windows distinguishes `is_empty()` from
    // a broken one-entry/last-completed interpretation.
    let premature = tokio::time::timeout(idle * 3, conn.closed()).await;
    anyhow::ensure!(
        premature.is_err(),
        "connection was idle-closed while the second stream was still in flight: {premature:?}"
    );

    let (second_completed_at, _totals) =
        stalled_b.pay_and_finish(&fx.client_signer, totals).await?;
    let err = tokio::time::timeout(Duration::from_secs(10), conn.closed())
        .await
        .map_err(|_| {
            anyhow::anyhow!("connection was not reaped after both concurrent streams completed")
        })?;
    // The server re-arms only after writing StreamEnd, so measuring from the
    // client's read can only over-report the server-side idle delay.
    let since_completion = second_completed_at.elapsed();
    ensure_graceful_idle_close(&err)?;
    let floor = idle.mul_f64(0.8);
    anyhow::ensure!(
        since_completion >= floor,
        "idle window started before the second stream closed: reaped {since_completion:?} after \
         completion, expected at least {floor:?}"
    );

    let expected_wire_bytes = blob_a
        .wire_bytes
        .checked_add(blob_b.wire_bytes)
        .ok_or_else(|| anyhow::anyhow!("expected wire-byte total overflow"))?;
    let persisted = fx.store.load_all()?;
    let only = persisted
        .first()
        .ok_or_else(|| anyhow::anyhow!("no persisted lane"))?;
    anyhow::ensure!(
        only.last_bytes_delivered() == U256::from(expected_wire_bytes),
        "persisted bytes: {}, expected {expected_wire_bytes}",
        only.last_bytes_delivered(),
    );
    anyhow::ensure!(
        metric_line_present(&fx.metrics.encode()?, "decdn_client_idle_close_total 1"),
        "the post-concurrency idle reap must be metered exactly once"
    );

    shutdown([fx.server_task], [&client_ep, &fx.server_ep]).await?;
    Ok(())
}

/// ADR 005 §Payment lanes and concurrent streams: two same-lane streams share
/// ONE aggregate byte counter and ONE cumulative-voucher watermark. Two
/// deliveries run on one `(pool_id, signer, provider)` lane — each blob is under
/// a single chunk, so neither stream crosses the 1 MiB
/// `CHUNK_BYTES` boundary alone, but their combined wire bytes do — so
/// the SHARED lane counter is what carries the crossing. Both serve legs sit
/// parked at their closing voucher on the one lane, then settle in the REVERSE of
/// their open order. The node reconstructs each voucher's cumulative
/// `bytes_delivered` from the shared counter plus that stream's own delivered
/// delta, so the final persisted watermark is the exact aggregate no matter which
/// stream is paid first (#1689).
#[tokio::test(flavor = "multi_thread")]
async fn concurrent_same_lane_streams_aggregate_across_the_chunk_boundary() -> anyhow::Result<()> {
    // Each blob is under one chunk, so a single stream yields just one
    // (closing) voucher; their sum clears the interval, so only the shared lane
    // counter crosses the boundary — the aggregate-accounting path under test.
    // Each blob is under ONE chunk on its own, so neither crosses the boundary
    // by itself — but together they do, which is exactly the lane-aggregate
    // accounting under test.
    let payload_a = vec![0x71u8; 768 * 1024];
    let payload_b = vec![0x82u8; 512 * 1024];
    // A generous idle window: the test settles promptly and asserts nothing about
    // the idle reaper, so the clock must never fire while streams are parked.
    let idle = Duration::from_secs(30);
    let fx = idle_fixture_with_two_blobs(&payload_a, &payload_b, idle).await?;
    let blob_a = fx.blob(0)?;
    let blob_b = fx.blob(1)?;

    // The preconditions the test's meaning rests on: each stream stays under one
    // interval (so neither crosses the boundary on its own), yet their aggregate
    // clears it (so the shared counter must).
    anyhow::ensure!(
        blob_a.wire_bytes < CHUNK_BYTES && blob_b.wire_bytes < CHUNK_BYTES,
        "each blob must stay under one chunk: a={}, b={}, chunk={}",
        blob_a.wire_bytes,
        blob_b.wire_bytes,
        CHUNK_BYTES,
    );
    let aggregate_wire = blob_a
        .wire_bytes
        .checked_add(blob_b.wire_bytes)
        .ok_or_else(|| anyhow::anyhow!("aggregate wire-byte overflow"))?;
    anyhow::ensure!(
        aggregate_wire > CHUNK_BYTES,
        "the two streams must aggregate past one interval: {aggregate_wire} <= {CHUNK_BYTES}",
    );

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let conn = client_ep
        .connect(fx.target.clone(), ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let client_node_id = B256::from(*client_ep.id().as_bytes());
    let ext = binding_ext(&fx.client_signer, client_node_id)?;

    // Both streams open on the one connection and fully deliver: every chunk of
    // both blobs is on the wire (each blob sits inside the one-interval credit
    // window) before either voucher is paid, so the two serve legs are
    // simultaneously parked at their closing-voucher exchange on the shared lane.
    let stalled_a = stall_delivery_at_closing_voucher(
        &conn,
        *blob_a.hash.as_bytes(),
        blob_a.wire_bytes,
        Some(&ext),
    )
    .await?;
    let stalled_b = stall_delivery_at_closing_voucher(
        &conn,
        *blob_b.hash.as_bytes(),
        blob_b.wire_bytes,
        Some(&ext),
    )
    .await?;

    // Out-of-order settlement: pay stream B (opened SECOND) first, then A. The
    // cumulative watermark is threaded in PAYMENT order, not open order — the node
    // steps the shared counter by each stream's own delivered delta, so B's
    // voucher reconstructs to `wire_b` and A's to `wire_b + wire_a`.
    let (_b_completed_at, after_b) = stalled_b
        .pay_and_finish(&fx.client_signer, VoucherTotals::default())
        .await?;
    anyhow::ensure!(
        after_b.wire_bytes == blob_b.wire_bytes,
        "after paying B first the cumulative wire bytes must be exactly B's: {} vs {}",
        after_b.wire_bytes,
        blob_b.wire_bytes,
    );

    // A's cumulative voucher is where the shared counter crosses the 1 MiB
    // boundary (from `wire_b` to `wire_b + wire_a`).
    let (_a_completed_at, after_a) = stalled_a.pay_and_finish(&fx.client_signer, after_b).await?;
    anyhow::ensure!(
        after_a.wire_bytes == aggregate_wire,
        "the final cumulative wire bytes must be the exact aggregate: {} vs {aggregate_wire}",
        after_a.wire_bytes,
    );

    // The lane persisted ONE shared watermark — the exact aggregate of both
    // streams (monotone, never double-counted) — and its cumulative amount is what
    // the two vouchers paid.
    let persisted = fx.store.load_all()?;
    anyhow::ensure!(
        persisted.len() == 1,
        "the two streams share one lane, but {} were persisted",
        persisted.len(),
    );
    let only = persisted
        .first()
        .ok_or_else(|| anyhow::anyhow!("no persisted lane"))?;
    anyhow::ensure!(
        only.last_bytes_delivered() == U256::from(aggregate_wire),
        "shared lane watermark: {} (expected the {aggregate_wire}-byte aggregate)",
        only.last_bytes_delivered(),
    );
    anyhow::ensure!(
        only.last_amount() == after_a.amount,
        "cumulative amount: {} (expected {})",
        only.last_amount(),
        after_a.amount,
    );

    shutdown([fx.server_task], [&client_ep, &fx.server_ep]).await?;
    Ok(())
}

/// A SKIP-AHEAD voucher — one whose cumulative `bytes_delivered` assumes
/// another same-lane stream's bytes are already settled, sent before that
/// stream is paid — is accepted. The voucher's cumulative bytes come from the
/// WIRE (ADR 005 § Payment lanes and concurrent streams), self-described and signed by the
/// client, so the node verifies it directly against the lane's pinned signer
/// instead of reconstructing a per-stream cumulative from the shared lane
/// counter plus this stream's delivered delta. Such a reconstruction would make
/// a skip-ahead voucher recover a different address than it was signed under;
/// with the wire value verified directly, settlement does not depend on the
/// order concurrent same-lane streams pay in.
#[tokio::test(flavor = "multi_thread")]
async fn skip_ahead_voucher_on_a_concurrent_lane_is_accepted() -> anyhow::Result<()> {
    // Both blobs sit under one chunk, so each stream has a single
    // closing voucher; their sizes differ so a skip-ahead cumulative cannot
    // coincidentally match the reconstructed per-stream value.
    let payload_a = vec![0x71u8; 512 * 1024];
    let payload_b = vec![0x82u8; 384 * 1024];
    let idle = Duration::from_secs(30);
    let fx = idle_fixture_with_two_blobs(&payload_a, &payload_b, idle).await?;
    let blob_a = fx.blob(0)?;
    let blob_b = fx.blob(1)?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let conn = client_ep
        .connect(fx.target.clone(), ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let client_node_id = B256::from(*client_ep.id().as_bytes());
    let ext = binding_ext(&fx.client_signer, client_node_id)?;

    // Both streams deliver fully and park at their closing voucher; nothing is
    // paid yet, so the shared lane counter is still 0. Stream A is left parked
    // (never paid) for the whole test — its bytes are exactly what B's skip-ahead
    // voucher wrongly assumes are already on the lane.
    let _stalled_a = stall_delivery_at_closing_voucher(
        &conn,
        *blob_a.hash.as_bytes(),
        blob_a.wire_bytes,
        Some(&ext),
    )
    .await?;
    let mut stalled_b = stall_delivery_at_closing_voucher(
        &conn,
        *blob_b.hash.as_bytes(),
        blob_b.wire_bytes,
        Some(&ext),
    )
    .await?;

    // On stream B, pay a voucher that SKIPS AHEAD: its cumulative bytes/amount
    // assume A's bytes are already on the lane, even though A has not been paid.
    let skip_ahead_bytes = blob_a
        .wire_bytes
        .checked_add(blob_b.wire_bytes)
        .ok_or_else(|| anyhow::anyhow!("skip-ahead wire-byte overflow"))?;
    let skip_ahead_amount = min_payment(blob_a.wire_bytes, RATE_PER_MB)
        .checked_add(min_payment(blob_b.wire_bytes, RATE_PER_MB))
        .ok_or_else(|| anyhow::anyhow!("skip-ahead amount overflow"))?;

    let reply = stalled_b
        .send_cumulative_voucher(&fx.client_signer, skip_ahead_bytes, skip_ahead_amount)
        .await?;

    // Self-describing bytes: B's voucher carries the aggregate cumulative it
    // was signed over, so the node verifies it directly and advances the lane
    // watermark to A+B — the skip-ahead voucher is accepted, not WrongSigner.
    match reply {
        ClientMessage::StreamError(err) => {
            anyhow::bail!("skip-ahead voucher must be accepted, got StreamError {err:?}")
        }
        // A clean acceptance surfaces as continued delivery ending in StreamEnd
        // (B's whole range is already on the wire), or no immediate reply frame.
        ClientMessage::StreamEnd | ClientMessage::ChunkData(_) => {}
        other => anyhow::bail!("unexpected reply to an accepted voucher: {other:?}"),
    }

    // The accepted aggregate is the persisted watermark.
    let persisted = fx.store.load_all()?;
    let only = persisted
        .first()
        .ok_or_else(|| anyhow::anyhow!("lane state must persist after an accepted voucher"))?;
    anyhow::ensure!(
        only.last_bytes_delivered() == U256::from(skip_ahead_bytes),
        "an accepted skip-ahead voucher lands the aggregate watermark, got {}",
        only.last_bytes_delivered(),
    );

    shutdown([fx.server_task], [&client_ep, &fx.server_ep]).await?;
    Ok(())
}

/// #1699 out-of-order settlement: after a higher (aggregate) voucher settles
/// the lane, a lower voucher arriving on a slower stream is ALREADY-SATISFIED —
/// the node does not kill that stream and the watermark never regresses. This
/// is the case a naive wire+verify change would fail (fatal regression).
#[tokio::test(flavor = "multi_thread")]
async fn lower_voucher_after_higher_sibling_is_already_satisfied() -> anyhow::Result<()> {
    let payload_a = vec![0x71u8; 512 * 1024];
    let payload_b = vec![0x82u8; 384 * 1024];
    let idle = Duration::from_secs(30);
    let fx = idle_fixture_with_two_blobs(&payload_a, &payload_b, idle).await?;
    let blob_a = fx.blob(0)?;
    let blob_b = fx.blob(1)?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let conn = client_ep
        .connect(fx.target.clone(), ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let client_node_id = B256::from(*client_ep.id().as_bytes());
    let ext = binding_ext(&fx.client_signer, client_node_id)?;

    let mut stalled_a = stall_delivery_at_closing_voucher(
        &conn,
        *blob_a.hash.as_bytes(),
        blob_a.wire_bytes,
        Some(&ext),
    )
    .await?;
    let mut stalled_b = stall_delivery_at_closing_voucher(
        &conn,
        *blob_b.hash.as_bytes(),
        blob_b.wire_bytes,
        Some(&ext),
    )
    .await?;

    // Settle the aggregate (A+B) on stream B first — the "higher" voucher. It
    // assigns only B's bytes to B, so A's share stays unclaimed on the lane.
    let agg_bytes = blob_a.wire_bytes + blob_b.wire_bytes;
    let agg_amount =
        min_payment(blob_a.wire_bytes, RATE_PER_MB) + min_payment(blob_b.wire_bytes, RATE_PER_MB);
    let reply_b = stalled_b
        .send_cumulative_voucher_sharing(
            &fx.client_signer,
            agg_bytes,
            agg_amount,
            blob_b.wire_bytes,
        )
        .await?;
    anyhow::ensure!(
        !matches!(reply_b, ClientMessage::StreamError(_)),
        "aggregate voucher on B must be accepted, got {reply_b:?}"
    );

    // Now the LOWER standalone voucher for just A arrives on stream A. It is
    // below the A+B watermark — already satisfied, NOT a WrongSigner/regression
    // kill — and it claims A's share of the payment the aggregate made, so A is
    // served.
    let reply_a = stalled_a
        .send_cumulative_voucher_sharing(
            &fx.client_signer,
            blob_a.wire_bytes,
            min_payment(blob_a.wire_bytes, RATE_PER_MB),
            blob_a.wire_bytes,
        )
        .await?;
    anyhow::ensure!(
        !matches!(reply_a, ClientMessage::StreamError(_)),
        "a superseded lower voucher must be already-satisfied, got StreamError: {reply_a:?}"
    );

    // The watermark holds at the aggregate; it did not regress to A.
    let persisted = fx.store.load_all()?;
    let only = persisted
        .first()
        .ok_or_else(|| anyhow::anyhow!("lane state must persist"))?;
    anyhow::ensure!(
        only.last_bytes_delivered() == U256::from(agg_bytes),
        "watermark must stay at the aggregate, got {}",
        only.last_bytes_delivered(),
    );

    shutdown([fx.server_task], [&client_ep, &fx.server_ep]).await?;
    Ok(())
}

/// Regression for #1054: a 0-byte blob delivers end-to-end over `cdn/client/v1`.
/// The serve emits no `ChunkData` and no voucher (0 wire bytes), the requester
/// proves the empty stream against the empty root `Hash::new(&[])` and returns
/// empty bytes, and the lane does NOT advance (0 bytes delivered).
/// `align_range(0, 0, 0)` accepts the whole-empty range on both the serve and
/// the receive side.
#[tokio::test(flavor = "multi_thread")]
async fn client_delivers_empty_blob() -> anyhow::Result<()> {
    empty_blob_delivery(0).await
}

/// A requester with a cap on bytes held receives the 0-byte blob as an
/// uncapped one does: the per-stream bound sizes no range against a signed size
/// of zero.
#[tokio::test(flavor = "multi_thread")]
async fn client_delivers_empty_blob_under_a_held_cap() -> anyhow::Result<()> {
    empty_blob_delivery(1024 * 1024).await
}

/// One 0-byte blob delivery to a requester whose cap on bytes held is
/// `max_blob_size_bytes` (`0` is no cap).
async fn empty_blob_delivery(max_blob_size_bytes: u64) -> anyhow::Result<()> {
    // Empty payload → `hash` is the empty root, computed via `bao_tree::blake3`, by construction.
    let payload: Vec<u8> = Vec::new();
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;

    let client_signer = Arc::new(PrivateKeySigner::random());
    let deposit = U256::from(10_000_000u64);
    let store = Arc::new(MemoryPoolStateStore::new());
    store.record(&LaneState::hydrate(
        pool_id(),
        client_signer.address(),
        operator_addr(),
        deposit,
        u64::MAX,
        U256::ZERO,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    ))?;

    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);
    let store_dyn: Arc<dyn PoolStateStore> = store.clone();
    let handler = build_handler(
        server_id,
        &server_eth,
        &metrics,
        limiter,
        cache,
        store_dyn,
        RATE_PER_MB,
    )?;

    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let server_task = spawn_server(server_ep.clone(), handler);

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);
    let ctx = pool_context(&client_ep, Arc::clone(&client_signer), deposit);

    let got = stream_fetch_tracked(
        &client_ep,
        target,
        &ctx,
        &stream_domain(),
        *hash.as_bytes(),
        decdn_protocol::client::NO_NAMESPACE,
        0,
        now_us(),
        PullDeadlines::whole_transfer(Duration::from_secs(20)),
        max_blob_size_bytes,
        0,
        &mut VoucherProgress::default(),
    )
    .await?;

    anyhow::ensure!(got.as_ref().is_empty(), "empty blob delivers empty bytes");

    // No wire bytes → no voucher → the lane stays at its registered state.
    let persisted = store.load_all()?;
    let only = persisted
        .first()
        .ok_or_else(|| anyhow::anyhow!("no persisted lane"))?;
    anyhow::ensure!(
        only.last_bytes_delivered() == U256::ZERO,
        "0 bytes delivered, got {}",
        only.last_bytes_delivered()
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// Watermark-on-error contract (#852) on the `stream_fetch_tracked` path: when a
/// pull errors mid-stream *after* at least one voucher was acked, `progress` must
/// still hold the last acked watermark so the caller can persist what it paid —
/// it must NOT reset to `None`.
///
/// Induced deterministically by capability-cap exhaustion (no mock server): a
/// blob of several chunks needs a run of vouchers, each a larger cumulative
/// amount than the last, but the signer's cap only clears the first. The node
/// acks voucher 1 and rejects voucher 2 as over-cap (`SpendingCapExhausted`), so
/// the fetch errors after one acked voucher.
/// `progress.advanced()` must then report voucher 1's cumulative watermark,
/// proving the copy-back in `stream_fetch_tracked` runs on the error path.
///
/// The deposit is load-bearing in both directions: it must clear the #1516
/// pre-serve gate's ceiling (one credit window at `RATE_PER_MB`) so the first
/// attempt is actually served, and fall short of voucher 2 so the mid-stream
/// ceiling is what stops it. A watermark of exactly one cleared voucher is only
/// reachable through that exact sequence, so it pins the mid-stream backstop as
/// surely as asserting on the reject reason did.
///
/// The *terminal* error is the voucher rejection itself, and no resume retry is
/// attempted at all. The rejection does carry an authenticated `WatermarkBundle`,
/// but that bundle merely echoes the watermark this client already holds (voucher
/// 1's — the node attaches one to every watermark-gated rejection once any voucher has
/// been accepted, including a genuinely exhausted one). `PoolLedger::reseed`
/// refuses a non-advancing cumulative, so `fetch_inner` surfaces the real cause
/// instead of spending a resume attempt re-sending a voucher the node has already
/// refused for lack of deposit. The counter assertion below pins that: there is
/// no futile resume attempt, so the node serves no fresh free window for one.
#[tokio::test(flavor = "multi_thread")]
async fn tracked_watermark_survives_post_ack_error() -> anyhow::Result<()> {
    // 6 MiB — several whole chunks plus a closing remainder, so the transfer
    // meters a run of reveals and then settles the tail with a signature.
    let payload = vec![0xABu8; 6 * 1024 * 1024];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;

    let client_signer = Arc::new(PrivateKeySigner::random());
    // Exactly voucher 1's cumulative amount: it clears the #1516 pre-serve
    // ceiling (also one interval, with no configured credit window) and covers
    // voucher 1, but falls short of voucher 2's larger cumulative amount.
    let deposit = min_payment(HARNESS_INTERVAL_BYTES, RATE_PER_MB);
    let store = Arc::new(MemoryPoolStateStore::new());
    store.record(&LaneState::hydrate(
        pool_id(),
        client_signer.address(),
        operator_addr(),
        deposit,
        u64::MAX,
        U256::ZERO,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    ))?;

    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);
    let store_dyn: Arc<dyn PoolStateStore> = store.clone();
    let handler = build_handler(
        server_id,
        &server_eth,
        &metrics,
        limiter,
        cache,
        store_dyn,
        RATE_PER_MB,
    )?;

    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let server_task = spawn_server(server_ep.clone(), handler);

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);
    let ctx = pool_context(&client_ep, Arc::clone(&client_signer), deposit);
    let mut progress = VoucherProgress::default();

    let result = stream_fetch_tracked(
        &client_ep,
        target,
        &ctx,
        &stream_domain(),
        *hash.as_bytes(),
        decdn_protocol::client::NO_NAMESPACE,
        0,
        now_us(),
        PullDeadlines::whole_transfer(Duration::from_secs(20)),
        0,
        0,
        &mut progress,
    )
    .await;

    // Assert the *intended* failure mode, not just any error: the over-deposit
    // voucher rejection is what surfaces, unmasked by a futile resume. A
    // regression that errors for some other reason (e.g. a transport fault)
    // should fail this test loudly.
    let err = result
        .err()
        .ok_or_else(|| anyhow::anyhow!("fetch must error when voucher 2 is over-deposit"))?;
    let rejected = err
        .downcast_ref::<UpstreamVoucherRejected>()
        .ok_or_else(|| anyhow::anyhow!("expected UpstreamVoucherRejected, got: {err:?}"))?;
    anyhow::ensure!(
        matches!(
            rejected.reason,
            decdn_protocol::client::VoucherRejectReason::SpendingCapExhausted
        ),
        "the exhausted cap must surface its own rejection reason; got {:?}",
        rejected.reason
    );
    // The bundle IS attached — this is the case that made bundle presence alone
    // an unsafe reseed trigger. Pinning it here keeps the test honest: it is
    // asserting that a *present* bundle was correctly declined, not that none
    // arrived.
    anyhow::ensure!(
        rejected.bundle.is_some(),
        "the rejection should still carry a watermark bundle; \
         without one this test would pass vacuously"
    );
    // The contract this test exists for: the watermark survives the error and
    // reflects the one cleared voucher. A non-zero cumulative amount — and no
    // further advance — is only possible if voucher 1 cleared and voucher 2 hit
    // the mid-stream cap ceiling, so this also pins that backstop.
    let advanced = progress.advanced().ok_or_else(|| {
        anyhow::anyhow!("advanced watermark must survive a post-ack error, got None")
    })?;
    anyhow::ensure!(
        advanced.1 > U256::ZERO,
        "at least one voucher should have cleared before the rejection; amount = {}",
        advanced.1
    );
    // #1516 pinned that a futile resume retry is refused pre-serve rather than
    // handed a free credit window. With the non-advancing bundle now declined,
    // there is no second attempt to refuse at all — strictly stronger, so the
    // pre-serve rejection counter must stay at zero.
    anyhow::ensure!(
        metric_line_present(
            &metrics.encode()?,
            "decdn_serve_stream_rejected_insufficient_deposit_total 0"
        ),
        "an exhausted cap must not retry at all, so nothing should reach the \
         pre-serve deposit gate"
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// Wiring guard for `decdn node lanes` (issue #1733): a real signed-voucher
/// accept through the live `ClientHandler` must advance the last-voucher clock
/// the admin surface reads off the lane registry.
///
/// The stamp call site (`handlers/client/voucher.rs`) has no other test caller —
/// a dropped or mis-placed stamp would silently leave `seconds_since_last_voucher`
/// at `None` ("never") forever. Here we take a `LaneActivityClock` over the
/// handler's registry, drive one successful delivery (which accepts vouchers),
/// and assert the lane now reports `Some(age)`. Before the accept the lane's
/// stamp is `0`, so it is absent from `ages`; a present age proves the accept
/// path stamped the lane state.
#[tokio::test(flavor = "multi_thread")]
async fn accepted_voucher_advances_lane_activity_clock() -> anyhow::Result<()> {
    let payload = vec![0xABu8; 1_572_864]; // 1.5 MiB → crosses a chunk
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;

    let client_signer = Arc::new(PrivateKeySigner::random());
    let deposit = U256::from(10_000_000u64);
    let store = Arc::new(MemoryPoolStateStore::new());
    store.record(&LaneState::hydrate(
        pool_id(),
        client_signer.address(),
        operator_addr(),
        deposit,
        u64::MAX,
        U256::ZERO,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    ))?;

    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);
    let store_dyn: Arc<dyn PoolStateStore> = store.clone();
    let handler = build_handler_configured(
        server_id,
        &server_eth,
        &metrics,
        limiter,
        cache,
        store_dyn,
        RATE_PER_MB,
        |_deps| {},
    )?;
    // A read handle over the handler's live registry — the same wiring
    // `runtime::run` performs for the admin surface. Before any accept the
    // lane's stamp is 0, so it is absent from `ages`.
    let activity = handler.lane_activity_clock();
    assert!(
        !activity
            .ages()
            .await
            .contains_key(&lane_id(client_signer.address())),
        "no voucher accepted yet → clock must report the lane as absent (never)"
    );

    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let server_task = spawn_server(server_ep.clone(), handler);

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);
    let ctx = pool_context(&client_ep, Arc::clone(&client_signer), deposit);

    let got = stream_fetch(
        &client_ep,
        target,
        &ctx,
        &stream_domain(),
        *hash.as_bytes(),
        0,
        now_us(),
        Duration::from_secs(20),
    )
    .await?;
    anyhow::ensure!(
        got.as_ref() == payload.as_slice(),
        "delivered bytes mismatch"
    );

    // The accept path stamped the lane state: the admin surface reading the
    // same registry would now report an age rather than "never".
    assert!(
        activity
            .ages()
            .await
            .contains_key(&lane_id(client_signer.address())),
        "an accepted voucher must advance the lane's last-voucher clock"
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// Reused lane: two sequential streams on one lane. The second stream
/// must resume from the first's cumulative voucher state (bytes/amount), not
/// restart at zero — otherwise the node rejects the second voucher as
/// `AmountRegression`. Validates the `PoolContext.prior_*` resume fields.
#[tokio::test(flavor = "multi_thread")]
async fn client_reused_lane_resumes() -> anyhow::Result<()> {
    let payload = vec![0x33u8; 4096];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;

    let client_signer = Arc::new(PrivateKeySigner::random());
    let deposit = U256::from(10_000_000u64);
    let store = Arc::new(MemoryPoolStateStore::new());
    store.record(&LaneState::hydrate(
        pool_id(),
        client_signer.address(),
        operator_addr(),
        deposit,
        u64::MAX,
        U256::ZERO,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    ))?;

    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);
    let store_dyn: Arc<dyn PoolStateStore> = store.clone();
    let handler = build_handler(
        server_id,
        &server_eth,
        &metrics,
        limiter,
        cache,
        store_dyn,
        RATE_PER_MB,
    )?;

    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let server_task = spawn_server(server_ep.clone(), handler);
    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);

    // Stream 1: fresh lane (prior_* = 0).
    let ctx1 = pool_context(&client_ep, Arc::clone(&client_signer), deposit);
    let got1 = stream_fetch(
        &client_ep,
        target.clone(),
        &ctx1,
        &stream_domain(),
        *hash.as_bytes(),
        0,
        now_us(),
        Duration::from_secs(15),
    )
    .await?;
    anyhow::ensure!(got1.as_ref() == payload.as_slice());

    let after1 = store.load_all()?;
    let s1 = after1
        .first()
        .ok_or_else(|| anyhow::anyhow!("no persisted lane"))?;
    // ADR 038: the metered/persisted quantity is the bao verified-stream wire
    // size, not the payload content length.
    let wire = support::bao_wire_len_whole(payload.len() as u64);
    anyhow::ensure!(
        s1.last_bytes_delivered() == U256::from(wire),
        "stream-1 bytes: {} (expected {wire})",
        s1.last_bytes_delivered()
    );

    // Stream 2: resume from the lane's advanced state. Each `stream_fetch`
    // opens a fresh connection, so the resume request re-sends the binding.
    let ctx2 = PoolContext {
        prior_bytes_delivered: s1.last_bytes_delivered(),
        prior_amount: s1.last_amount(),
        ..pool_context(&client_ep, Arc::clone(&client_signer), deposit)
    };
    let got2 = stream_fetch(
        &client_ep,
        target,
        &ctx2,
        &stream_domain(),
        *hash.as_bytes(),
        0,
        now_us(),
        Duration::from_secs(15),
    )
    .await?;
    anyhow::ensure!(got2.as_ref() == payload.as_slice());

    // The lane advanced again: cumulative bytes = both streams.
    let after2 = store.load_all()?;
    let s2 = after2
        .first()
        .ok_or_else(|| anyhow::anyhow!("no persisted lane"))?;
    anyhow::ensure!(
        s2.last_bytes_delivered() == U256::from(2 * wire),
        "cumulative bytes: {}",
        s2.last_bytes_delivered()
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// Crash-restart desync (#1946): the client's persisted voucher watermark falls
/// BEHIND the node's after a mid-stream crash — the ledger commits in memory as
/// each voucher is sent and persists to disk only once, at end of fetch, so a
/// kill before that write loses every voucher the node already accepted. On
/// restart the client re-seeds its ledger from the stale persisted watermark
/// (`prior_* = 0` here) and re-signs from there, so its first voucher lands
/// STRICTLY BELOW the node's `last_amount`.
///
/// The node must hand back its authoritative watermark (a `WatermarkBundle` on a
/// gated rejection) so the client can reseed and resume; otherwise every proof
/// is stale and credits nothing, the credit window stays pinned at its
/// floor, and the stream wedges after ~1 chunk.
///
/// The blob is 3 MiB — above the 1 MiB (`CHUNK_BYTES`) credit floor — so delivery
/// must cross the window and demand a payment-advancing voucher the stale client
/// cannot produce until it reseeds. A sub-1 MiB blob fits inside the opening
/// floor window and never exercises the wedge.
#[tokio::test(flavor = "multi_thread")]
async fn client_restart_with_stale_watermark_heals_and_resumes() -> anyhow::Result<()> {
    let payload: Vec<u8> = (0..3 * 1024 * 1024u32).map(|i| (i % 251) as u8).collect();
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;

    let client_signer = Arc::new(PrivateKeySigner::random());
    let deposit = U256::from(1_000_000_000u64);
    let store = Arc::new(MemoryPoolStateStore::new());
    store.record(&LaneState::hydrate(
        pool_id(),
        client_signer.address(),
        operator_addr(),
        deposit,
        u64::MAX,
        U256::ZERO,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    ))?;

    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);
    let store_dyn: Arc<dyn PoolStateStore> = store.clone();
    let handler = build_handler(
        server_id,
        &server_eth,
        &metrics,
        limiter,
        cache,
        store_dyn,
        RATE_PER_MB,
    )?;

    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let server_task = spawn_server(server_ep.clone(), handler);
    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);

    // Stream 1: a healthy fetch that advances the node's lane watermark to the
    // full blob. This is the state the node holds when the client crashes.
    let ctx1 = pool_context(&client_ep, Arc::clone(&client_signer), deposit);
    let got1 = stream_fetch(
        &client_ep,
        target.clone(),
        &ctx1,
        &stream_domain(),
        *hash.as_bytes(),
        0,
        now_us(),
        Duration::from_secs(20),
    )
    .await?;
    anyhow::ensure!(got1.as_ref() == payload.as_slice());

    let after1 = store.load_all()?;
    let s1 = after1
        .first()
        .ok_or_else(|| anyhow::anyhow!("no persisted lane"))?;
    let wire = support::bao_wire_len_whole(payload.len() as u64);
    anyhow::ensure!(
        s1.last_bytes_delivered() == U256::from(wire),
        "stream-1 advanced the node lane to {wire}, got {}",
        s1.last_bytes_delivered()
    );

    // Stream 2: the RESTARTED client. `prior_* = 0` models a crash before the
    // end-of-fetch watermark persist — the node's lane is at `wire`, the client
    // believes it is at zero. It must still complete: the node hands back its
    // watermark and the client reseeds forward.
    //
    // The 8s budget is deliberately BELOW the node's proof-wait backstop (10s
    // with no transport progress, `VOUCHER_READ_TIMEOUT`): recovery must fire on
    // the first stale proof the lane headroom cannot pay, not wait for the proof
    // wait to fault. An unhealed stream wedges at the ~1 MiB floor
    // and blows this budget.
    let ctx2 = pool_context(&client_ep, Arc::clone(&client_signer), deposit);
    let got2 = stream_fetch(
        &client_ep,
        target,
        &ctx2,
        &stream_domain(),
        *hash.as_bytes(),
        0,
        now_us(),
        Duration::from_secs(8),
    )
    .await?;
    anyhow::ensure!(
        got2.as_ref() == payload.as_slice(),
        "restarted client must recover the full blob, got {} of {} bytes",
        got2.len(),
        payload.len()
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// The mirror of [`client_restart_with_stale_watermark_heals_and_resumes`]: the
/// client's persisted watermark is AHEAD of the node's lane, carrying bytes the
/// node never accepted a voucher for (a voucher committed optimistically on send
/// and then refused). Every span the client signs then pays below the quoted
/// rate over the node's watermark, so the node answers `Underpaid` with that
/// watermark. The client verifies it against its own signature, rebases down to
/// it, and completes — against a real handler, whose bundle carries the lane's
/// real chain state.
///
/// The 8s budget is below the node's proof-wait backstop (10s with no transport
/// progress, `VOUCHER_READ_TIMEOUT`), so the heal must fire on the rejection
/// itself, not on a proof-wait fault.
#[tokio::test(flavor = "multi_thread")]
async fn client_ahead_of_the_node_rebases_and_resumes() -> anyhow::Result<()> {
    let payload: Vec<u8> = (0..3 * 1024 * 1024u32).map(|i| (i % 251) as u8).collect();
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;

    let client_signer = Arc::new(PrivateKeySigner::random());
    let deposit = U256::from(1_000_000_000u64);
    let store = Arc::new(MemoryPoolStateStore::new());
    store.record(&LaneState::hydrate(
        pool_id(),
        client_signer.address(),
        operator_addr(),
        deposit,
        u64::MAX,
        U256::ZERO,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    ))?;

    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);
    let store_dyn: Arc<dyn PoolStateStore> = store.clone();
    let handler = build_handler(
        server_id,
        &server_eth,
        &metrics,
        limiter,
        cache,
        store_dyn,
        RATE_PER_MB,
    )?;

    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let server_task = spawn_server(server_ep.clone(), handler);
    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);

    // Stream 1: a healthy fetch that gives the node's lane an accepted watermark.
    let ctx1 = pool_context(&client_ep, Arc::clone(&client_signer), deposit);
    let got1 = stream_fetch(
        &client_ep,
        target.clone(),
        &ctx1,
        &stream_domain(),
        *hash.as_bytes(),
        0,
        now_us(),
        Duration::from_secs(20),
    )
    .await?;
    anyhow::ensure!(got1.as_ref() == payload.as_slice());
    let node_lane = store
        .load_all()?
        .first()
        .map(|l| (l.last_amount(), l.last_bytes_delivered()))
        .ok_or_else(|| anyhow::anyhow!("no persisted lane"))?;

    // Stream 2: the client believes it paid one base unit more for many more
    // bytes than the node accepted — every span it signs from there underpays.
    let mut ctx2 = pool_context(&client_ep, Arc::clone(&client_signer), deposit);
    ctx2.prior_amount = node_lane.0 + U256::from(1u64);
    ctx2.prior_bytes_delivered = node_lane.1 + U256::from(64u64 * 1024 * 1024);
    let got2 = stream_fetch(
        &client_ep,
        target,
        &ctx2,
        &stream_domain(),
        *hash.as_bytes(),
        0,
        now_us(),
        Duration::from_secs(8),
    )
    .await?;
    anyhow::ensure!(
        got2.as_ref() == payload.as_slice(),
        "the client ahead of the node must rebase and recover the full blob, got {} of {} \
         bytes",
        got2.len(),
        payload.len()
    );
    let healed = store
        .load_all()?
        .first()
        .map(|l| (l.last_amount(), l.last_bytes_delivered()))
        .ok_or_else(|| anyhow::anyhow!("no persisted lane"))?;
    anyhow::ensure!(
        healed.0 > node_lane.0 && healed.1 > node_lane.1,
        "the node must credit the healed stream from its own watermark: {node_lane:?} -> \
         {healed:?}"
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// Under-fold heal (#2167): the node's lane holds a LIVE chain from an earlier
/// payer process — a signed anchor plus reveals proved on top of it — and a new
/// process resumes from a persisted watermark ABOVE the signed anchor but SHORT
/// of the live claim. Its first voucher opens a fresh root, so it retires the
/// live chain without folding all of it.
#[tokio::test(flavor = "multi_thread")]
async fn client_under_folding_a_live_chain_reseeds_and_resumes() -> anyhow::Result<()> {
    resume_under_a_live_chain(1).await
}

/// The same heal when the new process resumes from EXACTLY the signed anchor: the
/// earlier process sent reveals and exited before it persisted them, so the
/// persisted watermark is the anchor and the node's frontier is past it. The opening
/// voucher repeats the anchor amount under a fresh root. No sibling settled it
/// under that root, so it is an under-fold, not an already-satisfied voucher.
#[tokio::test(flavor = "multi_thread")]
async fn client_resuming_at_the_anchor_under_a_live_chain_heals() -> anyhow::Result<()> {
    resume_under_a_live_chain(0).await
}

/// Restart heal on a multi-stream lane (#2173): a restarted payer that lost
/// accepted vouchers pulls while a sibling stream on the same lane is still
/// open. Its opening voucher names a fresh root BELOW the node's signed anchor.
/// The node cannot tell that voucher from an honest sibling's late one, so it
/// lets it anchor the stream. The reveal after it folds nothing, and lane
/// headroom cannot pay its chunk: that is the stale payer, and the node rejects
/// it with the bundle however many streams the lane holds.
///
/// The sibling is a sub-chunk delivery held at its closing voucher, so the lane
/// has two live streams for the whole pull. The 8s budget sits below the node's
/// proof-wait backstop (10s with no transport progress, `VOUCHER_READ_TIMEOUT`),
/// so a stream left waiting on a proof the payer never sends blows it.
#[tokio::test(flavor = "multi_thread")]
async fn a_restarted_payer_beside_a_live_sibling_heals_below_the_anchor() -> anyhow::Result<()> {
    // Larger than the seeded lane's five proved chunks, so a stream cannot
    // finish on that frontier even if the node counted it as headroom (#2171).
    let payload: Vec<u8> = (0..8 * 1024 * 1024u32).map(|i| (i % 251) as u8).collect();
    let sibling_payload = vec![0x82u8; 256 * 1024];
    let (cache, hash, sibling_hash, _cache_tmp) =
        cache_with_two_blobs(&payload, &sibling_payload).await?;

    let client_signer = Arc::new(PrivateKeySigner::random());
    let deposit = U256::from(1_000_000_000u64);
    let lane = lane_with_proved_reveals(&client_signer, deposit)?;
    let store = Arc::new(MemoryPoolStateStore::new());
    store.record(&lane)?;

    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);
    let store_dyn: Arc<dyn PoolStateStore> = store.clone();
    let handler = build_handler(
        server_id,
        &server_eth,
        &metrics,
        limiter,
        cache,
        store_dyn,
        RATE_PER_MB,
    )?;

    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    // Serve each connection on its own task: the sibling's connection stays open
    // for the whole pull, and `spawn_server` serves one connection at a time.
    let accept_ep = server_ep.clone();
    let server_task = tokio::spawn(async move {
        while let Some(incoming) = accept_ep.accept().await {
            let Ok(connecting) = incoming.accept() else {
                continue;
            };
            let Ok(conn) = connecting.await else { continue };
            let handler = Arc::clone(&handler);
            tokio::spawn(async move {
                let _ = ClientProtocol::new(handler).accept(conn).await;
            });
        }
    });
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);

    // The sibling: a live same-lane stream that waits on its closing voucher.
    let (sibling_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let sibling_conn = sibling_ep
        .connect(target.clone(), ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let sibling_ext = binding_ext(&client_signer, B256::from(*sibling_ep.id().as_bytes()))?;
    let _sibling = stall_delivery_at_closing_voucher(
        &sibling_conn,
        *sibling_hash.as_bytes(),
        support::bao_wire_len_whole(sibling_payload.len() as u64),
        Some(&sibling_ext),
    )
    .await?;

    // The restarted process: a watermark at zero, far below the signed anchor.
    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let ctx = pool_context(&client_ep, Arc::clone(&client_signer), deposit);
    let got = stream_fetch(
        &client_ep,
        target,
        &ctx,
        &stream_domain(),
        *hash.as_bytes(),
        0,
        now_us(),
        Duration::from_secs(8),
    )
    .await?;
    anyhow::ensure!(
        got.as_ref() == payload.as_slice(),
        "the restarted client must reseed and recover the full blob, got {} of {} bytes",
        got.len(),
        payload.len()
    );
    let healed = store
        .load_all()?
        .first()
        .map(LaneState::owed)
        .ok_or_else(|| anyhow::anyhow!("no persisted lane"))?;
    anyhow::ensure!(
        healed > lane.owed(),
        "the healed stream must pay past the live claim: {} -> {healed}",
        lane.owed()
    );
    anyhow::ensure!(
        counter(&metrics, "decdn_serve_stream_voucher_rejected_total")? == 1,
        "the heal costs exactly one rejected proof"
    );

    drop(sibling_conn);
    shutdown([server_task], [&client_ep, &sibling_ep, &server_ep]).await?;
    Ok(())
}

/// The earlier process's lane: an anchor `signer` signed under root `R` at
/// three chunks, plus five reveals the node proved on top of it. A reloaded
/// lane counts that whole claim as delivered, so none of it is credit a stream
/// whose reveals fold nothing could draw on.
fn lane_with_proved_reveals(signer: &PrivateKeySigner, deposit: U256) -> anyhow::Result<LaneState> {
    lane_with_proved_frontier(signer, deposit, 5)
}

/// [`lane_with_proved_reveals`] with `verified_index` reveals proved on top of
/// the anchor.
fn lane_with_proved_frontier(
    signer: &PrivateKeySigner,
    deposit: U256,
    verified_index: u8,
) -> anyhow::Result<LaneState> {
    use decdn_incentive::chain::{CHUNK_BYTES, preimage_at, root_from_seed};

    let price = decdn_incentive::min_payment(CHUNK_BYTES, RATE_PER_MB);
    let anchor_amount = price * U256::from(3u64);
    let anchor_bytes = U256::from(3 * CHUNK_BYTES);
    let chain_seed = B256::repeat_byte(0x5E);
    let chain = decdn_incentive::LaneChain {
        chain_root: root_from_seed(chain_seed),
        chunk_price: price,
        verified_index,
        tip: preimage_at(chain_seed, verified_index),
    };
    let anchor = decdn_incentive::Voucher {
        pool_id: pool_id(),
        signer: signer.address(),
        provider: operator_addr(),
        amount: anchor_amount,
        bytes_delivered: anchor_bytes,
        chain_root: chain.chain_root,
        chunk_price: price,
    }
    .sign(signer, &payment_domain())?;
    Ok(LaneState::hydrate(
        pool_id(),
        signer.address(),
        operator_addr(),
        deposit,
        u64::MAX,
        anchor_amount,
        anchor_bytes,
        Some(anchor.signature.as_bytes()),
        chain,
    ))
}

/// Seed a lane holding a live chain ([`lane_with_proved_reveals`]), then
/// fetch from a new process whose persisted amount sits `above_anchor` base
/// units over the anchor, short of the live claim.
///
/// The node must reject the first voucher `UnderFold` with the bundle stating
/// the fold owed; the client folds, reseeds, and completes. Crediting it zero
/// instead leaves the node waiting on a proof the client never sends, and the
/// stream only dies at the proof-wait backstop (10s with no transport progress,
/// `VOUCHER_READ_TIMEOUT`). The 8s budget sits below that backstop, so the heal
/// must fire on the rejection itself.
async fn resume_under_a_live_chain(above_anchor: u64) -> anyhow::Result<()> {
    let payload: Vec<u8> = (0..3 * 1024 * 1024u32).map(|i| (i % 251) as u8).collect();
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;

    let client_signer = Arc::new(PrivateKeySigner::random());
    let deposit = U256::from(1_000_000_000u64);
    let lane = lane_with_proved_reveals(&client_signer, deposit)?;
    let anchor_amount = lane.last_amount();
    let anchor_bytes = lane.last_bytes_delivered();
    let store = Arc::new(MemoryPoolStateStore::new());
    store.record(&lane)?;

    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);
    let store_dyn: Arc<dyn PoolStateStore> = store.clone();
    let handler = build_handler(
        server_id,
        &server_eth,
        &metrics,
        limiter,
        cache,
        store_dyn,
        RATE_PER_MB,
    )?;

    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let server_task = spawn_server(server_ep.clone(), handler);
    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);

    // The new process: at or just above the signed anchor, short of the chain
    // the node proved.
    let mut ctx = pool_context(&client_ep, Arc::clone(&client_signer), deposit);
    ctx.prior_amount = anchor_amount + U256::from(above_anchor);
    ctx.prior_bytes_delivered = anchor_bytes;
    let got = stream_fetch(
        &client_ep,
        target,
        &ctx,
        &stream_domain(),
        *hash.as_bytes(),
        0,
        now_us(),
        Duration::from_secs(8),
    )
    .await?;
    anyhow::ensure!(
        got.as_ref() == payload.as_slice(),
        "the under-folding client must reseed and recover the full blob, got {} of {} bytes",
        got.len(),
        payload.len()
    );
    let healed = store
        .load_all()?
        .first()
        .map(LaneState::owed)
        .ok_or_else(|| anyhow::anyhow!("no persisted lane"))?;
    anyhow::ensure!(
        healed > lane.owed(),
        "the healed stream must pay past the live claim: {} -> {healed}",
        lane.owed()
    );
    anyhow::ensure!(
        counter(&metrics, "decdn_serve_stream_client_declined_total")? == 0,
        "no stream may stall on a proof the client never sends"
    );
    anyhow::ensure!(
        counter(&metrics, "decdn_serve_stream_voucher_rejected_total")? == 1,
        "the heal costs exactly one rejected voucher"
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// #2257: a new process resumes at the signed anchor under a lane whose live
/// claim is one chunk past it, and the node opens the whole credit window at
/// once. The stream's opening voucher names a fresh root and under-folds, but
/// the node delivers ahead of reading it, so the stream releases several reveals
/// under that root before the rejection lands. Only the last reveal rewinds, so
/// the ledger already covers the bundle and has nothing to reseed. The heal
/// must retire the root the node never adopted: a retry that re-anchors under
/// it repeats the same under-fold until the resume budget runs out.
#[tokio::test(flavor = "multi_thread")]
async fn an_unadopted_chain_past_the_bundle_is_retired_and_the_pull_completes() -> anyhow::Result<()>
{
    let payload: Vec<u8> = (0..8 * 1024 * 1024u32).map(|i| (i % 239) as u8).collect();
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;

    let client_signer = Arc::new(PrivateKeySigner::random());
    let deposit = U256::from(1_000_000_000u64);
    let lane = lane_with_proved_frontier(&client_signer, deposit, 1)?;
    let store = Arc::new(MemoryPoolStateStore::new());
    store.record(&lane)?;

    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);
    let store_dyn: Arc<dyn PoolStateStore> = store.clone();
    let handler = build_handler_configured(
        server_id,
        &server_eth,
        &metrics,
        limiter,
        cache,
        store_dyn,
        RATE_PER_MB,
        |_| {},
    )?;

    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let server_task = spawn_server(server_ep.clone(), handler);
    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);

    let mut ctx = pool_context(&client_ep, Arc::clone(&client_signer), deposit);
    ctx.prior_amount = lane.last_amount();
    ctx.prior_bytes_delivered = lane.last_bytes_delivered();
    let got = stream_fetch(
        &client_ep,
        target,
        &ctx,
        &stream_domain(),
        *hash.as_bytes(),
        0,
        now_us(),
        Duration::from_secs(8),
    )
    .await
    .map_err(|e| anyhow::anyhow!("resumed fetch: {e:#}"))?;
    anyhow::ensure!(
        got.as_ref() == payload.as_slice(),
        "the resumed fetch must recover the full blob, got {} of {} bytes",
        got.len(),
        payload.len()
    );
    let healed = store
        .load_all()?
        .first()
        .map(LaneState::owed)
        .ok_or_else(|| anyhow::anyhow!("no persisted lane"))?;
    anyhow::ensure!(
        healed > lane.owed(),
        "the healed stream must pay past the live claim: {} -> {healed}",
        lane.owed()
    );
    anyhow::ensure!(
        counter(&metrics, "decdn_serve_stream_voucher_rejected_total")? == 1,
        "the heal costs exactly one rejected voucher"
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// The `AmountRegression` sibling of
/// [`an_unadopted_chain_past_the_bundle_is_retired_and_the_pull_completes`]
/// (the `UnderFold | AmountRegression` heal arm): the restarted payer resumes
/// STRICTLY BELOW the node's signed anchor, under a lane that also meters a
/// live chain. Its opening voucher anchors the stream TRAILING (below the
/// watermark) and is treated as already-satisfied; its first reveal extends a
/// root the node never adopted, folds nothing, and — on a lane with no credit —
/// is rejected at once as `AmountRegression` with the watermark bundle. The
/// client heals from the bundle in that one rejection and the pull completes;
/// the retire half of the arm is pinned by
/// `decdn_client::driver::tests::an_amount_regression_bundle_behind_the_ledger_retires_the_unadopted_chain`.
#[tokio::test(flavor = "multi_thread")]
async fn an_amount_regression_on_a_trailing_reveal_heals_and_the_pull_completes()
-> anyhow::Result<()> {
    let payload: Vec<u8> = (0..8 * 1024 * 1024u32).map(|i| (i % 233) as u8).collect();
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;

    let client_signer = Arc::new(PrivateKeySigner::random());
    let deposit = U256::from(1_000_000_000u64);
    let lane = lane_with_proved_frontier(&client_signer, deposit, 1)?;
    let store = Arc::new(MemoryPoolStateStore::new());
    store.record(&lane)?;

    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);
    let store_dyn: Arc<dyn PoolStateStore> = store.clone();
    let handler = build_handler(
        server_id,
        &server_eth,
        &metrics,
        limiter,
        cache,
        store_dyn,
        RATE_PER_MB,
    )?;

    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let server_task = spawn_server(server_ep.clone(), handler);
    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);

    // One whole chunk BELOW the signed anchor on both axes: the resumed
    // process lost its last persisted chunk, so its opening voucher REGRESSES
    // the lane's amount rather than merely under-folding the chain.
    let chunk_price = min_payment(CHUNK_BYTES, RATE_PER_MB);
    let mut ctx = pool_context(&client_ep, Arc::clone(&client_signer), deposit);
    ctx.prior_amount = lane.last_amount() - chunk_price;
    ctx.prior_bytes_delivered = lane.last_bytes_delivered() - U256::from(CHUNK_BYTES);
    let got = stream_fetch(
        &client_ep,
        target,
        &ctx,
        &stream_domain(),
        *hash.as_bytes(),
        0,
        now_us(),
        Duration::from_secs(8),
    )
    .await
    .map_err(|e| anyhow::anyhow!("resumed fetch below the anchor: {e:#}"))?;
    anyhow::ensure!(
        got.as_ref() == payload.as_slice(),
        "the regressed payer must heal and recover the full blob, got {} of {} bytes",
        got.len(),
        payload.len()
    );
    let healed = store
        .load_all()?
        .first()
        .map(LaneState::owed)
        .ok_or_else(|| anyhow::anyhow!("no persisted lane"))?;
    anyhow::ensure!(
        healed > lane.owed(),
        "the healed stream must pay past the live claim: {} -> {healed}",
        lane.owed()
    );
    anyhow::ensure!(
        counter(&metrics, "decdn_serve_stream_voucher_rejected_total")? == 1,
        "the heal costs exactly one rejected proof"
    );
    anyhow::ensure!(
        counter(&metrics, "decdn_serve_stream_client_declined_total")? == 0,
        "no stream may stall on a proof the client never sends"
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// #2169: the path that leaves a persisted watermark behind the node's chain.
/// One process pulls two blobs over one lane ledger, the way a bundle pull
/// drives its entries, and persists after the first only: it exits before the
/// second entry's persist. The node proved the second entry's reveals, so the
/// next process resumes from a watermark that trails the node's frontier. Its
/// first voucher under-folds, the node rejects it once with the bundle, and the
/// client folds the bundle and completes.
#[tokio::test(flavor = "multi_thread")]
async fn a_process_that_exits_before_its_last_persist_heals_in_one_rejection() -> anyhow::Result<()>
{
    let payload_a: Vec<u8> = (0..3 * 1024 * 1024u32).map(|i| (i % 251) as u8).collect();
    let payload_b: Vec<u8> = (0..3 * 1024 * 1024u32).map(|i| (i % 241) as u8).collect();
    let (cache, hash_a, hash_b, _cache_tmp) = cache_with_two_blobs(&payload_a, &payload_b).await?;
    let (store, signer, deposit) = seeded_store()?;
    let (target, _server_eth, server_ep, server_task, metrics) =
        spawn_handler_server_with_metrics(cache, Arc::clone(&store), RATE_PER_MB, 16).await?;
    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let sd = stream_domain();
    let deadlines = PullDeadlines::whole_transfer(Duration::from_secs(15));

    // The first process: one ledger across both entries. It persists after
    // the first entry, then exits before the second entry's persist.
    let ctx = pool_context(&client_ep, Arc::clone(&signer), deposit);
    let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
    let fetch_shared = |hash: decdn_cache::Hash, ts: u64| {
        stream_fetch_shared(
            &client_ep,
            target.clone(),
            &ctx,
            &ledger,
            &sd,
            *hash.as_bytes(),
            0,
            ts,
            deadlines,
            0,
            0,
        )
    };
    fetch_shared(hash_a, now_us())
        .await
        .map_err(|e| anyhow::anyhow!("entry A: {e:#}"))?;
    let persisted = ledger.committed();
    fetch_shared(hash_b, now_us())
        .await
        .map_err(|e| anyhow::anyhow!("entry B: {e:#}"))?;
    let node_claim = store
        .load_all()?
        .first()
        .map(LaneState::owed)
        .ok_or_else(|| anyhow::anyhow!("no persisted lane"))?;
    anyhow::ensure!(
        node_claim > persisted.amount,
        "the node proved past the persisted watermark: {node_claim} vs {}",
        persisted.amount
    );
    let rejected_before = counter(&metrics, "decdn_serve_stream_voucher_rejected_total")?;

    // The next process resumes from the persisted watermark.
    let mut next = pool_context(&client_ep, Arc::clone(&signer), deposit);
    next.prior_amount = persisted.amount;
    next.prior_bytes_delivered = persisted.bytes;
    let got = stream_fetch(
        &client_ep,
        target,
        &next,
        &sd,
        *hash_a.as_bytes(),
        0,
        now_us(),
        Duration::from_secs(8),
    )
    .await
    .map_err(|e| anyhow::anyhow!("resumed fetch: {e:#}"))?;
    anyhow::ensure!(
        got.as_ref() == payload_a.as_slice(),
        "the resumed fetch recovers blob A"
    );
    let healed = store
        .load_all()?
        .first()
        .map(LaneState::owed)
        .ok_or_else(|| anyhow::anyhow!("no persisted lane"))?;
    anyhow::ensure!(
        healed > node_claim,
        "the healed stream pays past the node's claim: {node_claim} -> {healed}"
    );
    anyhow::ensure!(
        counter(&metrics, "decdn_serve_stream_voucher_rejected_total")? == rejected_before + 1,
        "the heal costs exactly one rejected voucher"
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// Resume with a NON-EMPTY proof spine (#1060): a ~200 KiB blob spans many 16 KiB
/// chunk groups, so the offset resume exercises the production
/// `export_bao_range` ↔ verifying-decoder pair over real proof PARENT
/// nodes — not the degenerate single-leaf tree `client_byte_offset_returns_suffix`
/// covers. The non-group-aligned offset (70 KiB) also verifies the decoder trims
/// the leading bytes of the widened [64 KiB, 200 KiB) fetch back to the request.
#[tokio::test(flavor = "multi_thread")]
async fn client_byte_offset_returns_suffix_multi_group() -> anyhow::Result<()> {
    let payload: Vec<u8> = (0..204_800u32).map(|i| (i % 251) as u8).collect();
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;

    let client_signer = Arc::new(PrivateKeySigner::random());
    let deposit = U256::from(10_000_000u64);
    let store = Arc::new(MemoryPoolStateStore::new());
    store.record(&LaneState::hydrate(
        pool_id(),
        client_signer.address(),
        operator_addr(),
        deposit,
        u64::MAX,
        U256::ZERO,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    ))?;

    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);
    let store_dyn: Arc<dyn PoolStateStore> = store.clone();
    let handler = build_handler(
        server_id,
        &server_eth,
        &metrics,
        limiter,
        cache,
        store_dyn,
        RATE_PER_MB,
    )?;

    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let server_task = spawn_server(server_ep.clone(), handler);

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);
    let ctx = pool_context(&client_ep, Arc::clone(&client_signer), deposit);

    // 70 KiB: past the first four 16 KiB groups and NOT group-aligned, so the
    // serve widens down to the 64 KiB boundary and the decoder trims 6 KiB.
    let offset = 70 * 1024u64;
    let got = stream_fetch(
        &client_ep,
        target,
        &ctx,
        &stream_domain(),
        *hash.as_bytes(),
        offset,
        now_us(),
        Duration::from_secs(15),
    )
    .await?;

    let off = usize::try_from(offset)?;
    let suffix = payload
        .get(off..)
        .ok_or_else(|| anyhow::anyhow!("offset past payload"))?;
    anyhow::ensure!(
        got.as_ref() == suffix,
        "multi-group offset fetch must return the trimmed suffix"
    );
    let persisted = store.load_all()?;
    let only = persisted
        .first()
        .ok_or_else(|| anyhow::anyhow!("no persisted lane"))?;
    // ADR 038: metered quantity is the bao WIRE size of the widened, aligned range
    // — here strictly larger than the content suffix, because the proof spine
    // carries interior parent nodes (the single-leaf sibling has none).
    let wire = support::bao_wire_len(payload.len() as u64, offset, 0);
    let content_suffix = payload.len() as u64 - offset;
    anyhow::ensure!(
        wire > content_suffix,
        "a multi-group range must carry proof parents (wire {wire} > content {content_suffix})"
    );
    anyhow::ensure!(
        only.last_bytes_delivered() == U256::from(wire),
        "bytes_delivered should be the aligned bao wire size {wire}, got {}",
        only.last_bytes_delivered()
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// `byte_offset` resumes from a partial position: the requester receives only
/// the suffix and the node prices only the delivered bytes.
#[tokio::test(flavor = "multi_thread")]
async fn client_byte_offset_returns_suffix() -> anyhow::Result<()> {
    let payload: Vec<u8> = (0..4096u32).map(|i| (i % 251) as u8).collect();
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;

    let client_signer = Arc::new(PrivateKeySigner::random());
    let deposit = U256::from(10_000_000u64);
    let store = Arc::new(MemoryPoolStateStore::new());
    store.record(&LaneState::hydrate(
        pool_id(),
        client_signer.address(),
        operator_addr(),
        deposit,
        u64::MAX,
        U256::ZERO,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    ))?;

    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);
    let store_dyn: Arc<dyn PoolStateStore> = store.clone();
    let handler = build_handler(
        server_id,
        &server_eth,
        &metrics,
        limiter,
        cache,
        store_dyn,
        RATE_PER_MB,
    )?;

    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let server_task = spawn_server(server_ep.clone(), handler);

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);
    let ctx = pool_context(&client_ep, Arc::clone(&client_signer), deposit);

    let offset = 1000u64;
    let got = stream_fetch(
        &client_ep,
        target,
        &ctx,
        &stream_domain(),
        *hash.as_bytes(),
        offset,
        now_us(),
        Duration::from_secs(15),
    )
    .await?;

    let off = usize::try_from(offset)?;
    let suffix = payload
        .get(off..)
        .ok_or_else(|| anyhow::anyhow!("offset past payload"))?;
    anyhow::ensure!(
        got.as_ref() == suffix,
        "offset fetch must return the suffix"
    );
    let persisted = store.load_all()?;
    let only = persisted
        .first()
        .ok_or_else(|| anyhow::anyhow!("no persisted lane"))?;
    // ADR 038: metered quantity is bao wire bytes (serve aligns up to the 16 KiB group)
    let wire = support::bao_wire_len(payload.len() as u64, offset, 0);
    anyhow::ensure!(
        only.last_bytes_delivered() == U256::from(wire),
        "bytes_delivered should be the aligned bao wire size {wire}, got {}",
        only.last_bytes_delivered()
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// A [`PoolView`](decdn_node::pool_view::PoolView) that counts every admit-path
/// read and confirms no pool, so a test sees which pool's view a request
/// reached.
#[derive(Debug, Default)]
struct RouteProbeView {
    reads: std::sync::atomic::AtomicUsize,
}

impl RouteProbeView {
    fn reads(&self) -> usize {
        self.reads.load(std::sync::atomic::Ordering::SeqCst)
    }
}

#[async_trait]
impl decdn_node::pool_view::PoolView for RouteProbeView {
    async fn status(
        &self,
        _pool_id: B256,
        _priority: decdn_node::pool_view::ReadPriority,
    ) -> Option<decdn_node::pool_view::PoolStatus> {
        self.reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        None
    }
}

/// A bound stream request on `payment_pool` for `hash`.
fn bound_request(hash: [u8; 32], payment_pool: decdn_protocol::PoolAccount) -> StreamRequest {
    StreamRequest {
        hash,
        namespace_id: decdn_protocol::client::NO_NAMESPACE,
        payment_pool,
        pool_id: pool_id().into(),
        byte_offset: 0,
        byte_len: 0,
        timestamp_us: now_us(),
    }
}

/// Spawn a handler whose pools are the loopback pool, read through `view`,
/// plus `extra` routes, and return the target, server endpoint, task and
/// metrics.
async fn spawn_multi_pool_server(
    cache: CacheEngine,
    view: Arc<RouteProbeView>,
    extra: Vec<decdn_node::handlers::client::PoolRoute>,
) -> anyhow::Result<(
    EndpointAddr,
    Endpoint,
    tokio::task::JoinHandle<()>,
    Arc<Metrics>,
)> {
    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let metrics = Arc::new(Metrics::new());
    let handler = build_handler_configured(
        server_id,
        &server_eth,
        &metrics,
        permissive_limiter(&metrics),
        cache,
        Arc::new(MemoryPoolStateStore::new()) as Arc<dyn PoolStateStore>,
        RATE_PER_MB,
        |deps| {
            support::set_pool_view(deps, view);
            deps.pools.extend(extra);
        },
    )?;
    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let server_task = spawn_server(server_ep.clone(), handler);
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);
    Ok((target, server_ep, server_task, metrics))
}

/// The node answers the blob status whatever pool the request names (ADR 005
/// § Payment pool routing): a request on a pool it does not accept gets the
/// same answer as any other, with the accepted pools listed. Admission refuses
/// that pool `Declined` at the first proof, before any pool read: the node's
/// pool view is never consulted.
#[tokio::test(flavor = "multi_thread")]
async fn a_request_on_an_unaccepted_pool_is_answered_and_refused_at_admission() -> anyhow::Result<()>
{
    let (cache, hash, _cache_tmp) = cache_with_blob(&[0x42u8; 4_096]).await?;
    let view = Arc::new(RouteProbeView::default());
    let (target, server_ep, server_task, metrics) =
        spawn_multi_pool_server(cache, Arc::clone(&view), Vec::new()).await?;

    let client_sk = fresh_key();
    let client_node_id = B256::from(*client_sk.public().as_bytes());
    let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;
    let client_signer = PrivateKeySigner::random();
    let ext = binding_ext(&client_signer, client_node_id)?;
    let foreign = decdn_protocol::PoolAccount::eip155(CHAIN_ID, [0x99; 20]);
    let req = bound_request(*hash.as_bytes(), foreign);
    match raw_request(&client_ep, target.clone(), &req, Some(&ext)).await? {
        (ClientMessage::StreamResponse(resp), resp_ext) => {
            anyhow::ensure!(resp.body.ok, "the held blob is answered on any pool");
            anyhow::ensure!(
                resp_ext.payment_pools == Some(vec![loopback_deployment().pool_account()]),
                "the answer must list the accepted pools: {:?}",
                resp_ext.payment_pools
            );
        }
        other => anyhow::bail!("expected a StreamResponse, got {other:?}"),
    }
    let refusal =
        raw_request_refused_at_first_proof(&client_ep, target, &req, Some(&ext), &client_signer)
            .await?;
    anyhow::ensure!(
        refusal == StreamError::Declined,
        "expected Declined at admission, got {refusal:?}"
    );
    anyhow::ensure!(
        view.reads() == 0,
        "an unaccepted pool must cost no pool read"
    );
    // The first stream ends unpaid, the second at its refusal.
    support::assert_inbound_failures_attributed(&metrics, 2).await?;
    anyhow::ensure!(
        metric_line_present(
            &metrics.encode()?,
            "decdn_serve_stream_rejected_unaccepted_pool_total 1"
        ),
        "the refusal must count as unaccepted_pool"
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// Every answer to an open names the pools the node accepts, the first
/// `MAX_PAYMENT_POOLS` of them in configuration order, so a discovery open
/// learns where the node is paid (ADR 005 § Payment pool routing). A served
/// hit and a `NotFound` miss both carry the list.
#[tokio::test(flavor = "multi_thread")]
async fn every_open_answer_names_the_accepted_payment_pools() -> anyhow::Result<()> {
    let (cache, hash, _cache_tmp) = cache_with_blob(&[0x44u8; 4_096]).await?;
    let view = Arc::new(RouteProbeView::default());
    let extra: Vec<decdn_node::handlers::client::PoolRoute> = (1u8..10)
        .map(|i| {
            decdn_node::handlers::client::PoolRoute::new(
                decdn_incentive::Deployment {
                    chain_id: CHAIN_ID + u64::from(i % 2),
                    payment_pool: Address::repeat_byte(0x60 + i),
                },
                Arc::new(MemoryPoolStateStore::new()) as Arc<dyn PoolStateStore>,
            )
        })
        .collect();
    let accepted: Vec<decdn_protocol::PoolAccount> =
        std::iter::once(loopback_deployment().pool_account())
            .chain(extra.iter().map(|route| route.deployment.pool_account()))
            .take(decdn_protocol::MAX_PAYMENT_POOLS)
            .collect();
    let (target, server_ep, server_task, _metrics) =
        spawn_multi_pool_server(cache, Arc::clone(&view), extra).await?;

    let client_sk = fresh_key();
    let client_node_id = B256::from(*client_sk.public().as_bytes());
    let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;
    let ext = binding_ext(&PrivateKeySigner::random(), client_node_id)?;
    let pool = loopback_deployment().pool_account();
    for (what, blob, ok) in [
        ("a served hit", *hash.as_bytes(), true),
        ("a miss", [0x5Au8; 32], false),
    ] {
        match raw_request(
            &client_ep,
            target.clone(),
            &bound_request(blob, pool),
            Some(&ext),
        )
        .await?
        {
            (ClientMessage::StreamResponse(resp), resp_ext) => {
                anyhow::ensure!(resp.body.ok == ok, "{what}: ok must be {ok}");
                anyhow::ensure!(
                    resp_ext.payment_pools.as_ref() == Some(&accepted),
                    "{what} must name the accepted pools: {:?}",
                    resp_ext.payment_pools
                );
            }
            other => anyhow::bail!("{what}: expected a StreamResponse, got {other:?}"),
        }
    }

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// Two pools on two payment chains: each request reaches only the pool view of
/// the pool it names. A hit answers before admission, so the view is read at
/// the payer's first proof; neither view confirms the pool, so admission
/// refuses each stream there.
#[tokio::test(flavor = "multi_thread")]
async fn requests_route_to_the_pool_they_name() -> anyhow::Result<()> {
    let (cache, hash, _cache_tmp) = cache_with_blob(&[0x43u8; 4_096]).await?;
    let view_a = Arc::new(RouteProbeView::default());
    let view_b = Arc::new(RouteProbeView::default());
    let pool_b = decdn_incentive::Deployment {
        chain_id: CHAIN_ID + 1,
        payment_pool: Address::repeat_byte(0x77),
    };
    let mut route_b = decdn_node::handlers::client::PoolRoute::new(
        pool_b,
        Arc::new(MemoryPoolStateStore::new()) as Arc<dyn PoolStateStore>,
    );
    route_b.pool_view = Some(Arc::clone(&view_b) as _);
    let (target, server_ep, server_task, _metrics) =
        spawn_multi_pool_server(cache, Arc::clone(&view_a), vec![route_b]).await?;

    let client_sk = fresh_key();
    let client_node_id = B256::from(*client_sk.public().as_bytes());
    let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;
    let client_signer = PrivateKeySigner::random();
    let ext = binding_ext(&client_signer, client_node_id)?;

    raw_request_refused_at_first_proof(
        &client_ep,
        target.clone(),
        &bound_request(*hash.as_bytes(), pool_b.pool_account()),
        Some(&ext),
        &client_signer,
    )
    .await?;
    anyhow::ensure!(
        (view_a.reads(), view_b.reads()) == (0, 1),
        "a request on pool B reads pool B's view only: A={} B={}",
        view_a.reads(),
        view_b.reads()
    );

    raw_request_refused_at_first_proof(
        &client_ep,
        target,
        &bound_request(*hash.as_bytes(), loopback_deployment().pool_account()),
        Some(&ext),
        &client_signer,
    )
    .await?;
    anyhow::ensure!(
        (view_a.reads(), view_b.reads()) == (1, 1),
        "a request on pool A reads pool A's view only: A={} B={}",
        view_a.reads(),
        view_b.reads()
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// #327 boundary + #848 free-egress: a stream request for a lane the node has
/// never persisted answers the open, and its admission refuses it at the first
/// proof with `NotFound`, before any `ChunkData`. It never serves a free first
/// chunk (or the whole blob, if smaller) and then rejects the voucher with
/// `VoucherRejected { WrongPool }`. The 1.5 MiB blob (larger than the chunk)
/// proves the gate fires independent of blob size — not just for sub-interval
/// blobs.
#[tokio::test(flavor = "multi_thread")]
async fn client_unknown_lane_is_rejected() -> anyhow::Result<()> {
    let payload = vec![0xABu8; 1_572_864]; // 1.5 MiB — would cross a chunk if served
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;

    // Empty store: the lane is unknown to the node.
    let store: Arc<dyn PoolStateStore> = Arc::new(MemoryPoolStateStore::new());
    let (target, _server_eth, server_ep, server_task, metrics) =
        spawn_handler_server_with_metrics(cache, store, RATE_PER_MB, 16).await?;

    // A bound client whose lane is not in the (empty) store: the binding
    // resolves a lane key, but no lane exists for it, so the serve is refused as
    // an unknown lane (#848). Drive the raw path so we read the server's first
    // reply directly.
    let client_sk = fresh_key();
    let client_node_id = B256::from(*client_sk.public().as_bytes());
    let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;
    let signer = PrivateKeySigner::random();
    let ext = binding_ext(&signer, client_node_id)?;
    let req = StreamRequest {
        hash: *hash.as_bytes(),
        namespace_id: decdn_protocol::client::NO_NAMESPACE,
        payment_pool: decdn_protocol::PoolAccount::eip155(CHAIN_ID, [0x34; 20]),
        pool_id: pool_id().into(),
        byte_offset: 0,
        byte_len: 0,
        timestamp_us: now_us(),
    };
    let refusal =
        raw_request_refused_at_first_proof(&client_ep, target, &req, Some(&ext), &signer).await?;
    anyhow::ensure!(
        refusal == StreamError::NotFound,
        "expected NotFound, got {refusal:?}"
    );

    // The wire `NotFound` is deliberately ambiguous, so the server-side
    // reason counter is the only place this is distinguishable from a cache
    // miss or owner mismatch (#876).
    support::assert_inbound_failures_attributed(&metrics, 1).await?;
    anyhow::ensure!(
        metric_line_present(
            &metrics.encode()?,
            "decdn_serve_stream_rejected_unknown_lane_total 1"
        ),
        "unknown-lane refusal must bump its reason counter"
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// #1516 deposit gate: a known, owned lane whose pool deposit cannot cover the
/// first credit window is refused at admission, before any `ChunkData`.
/// Without the gate the node streams a whole window (one voucher accounting
/// interval) before the first voucher's pool-solvency check can fire
/// (`PoolExhausted`) — a free interval per request, on every request. The blob
/// exceeds the window, so the gate is what stops the stream, not the blob
/// running out. The deposit sits one base unit under the window's cost at
/// `RATE_PER_MB`.
#[tokio::test(flavor = "multi_thread")]
async fn client_underfunded_pool_is_refused_pre_serve() -> anyhow::Result<()> {
    // 6 MiB: larger than one voucher interval, so the gate prices a whole chunk.
    let payload = vec![0xABu8; 6 * 1024 * 1024];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let window_cost = min_payment(HARNESS_INTERVAL_BYTES, RATE_PER_MB);
    let deposit = window_cost.saturating_sub(U256::from(1u64));

    let signer = Arc::new(PrivateKeySigner::random());
    let store = Arc::new(MemoryPoolStateStore::new());
    store.record(&LaneState::hydrate(
        pool_id(),
        signer.address(),
        operator_addr(),
        deposit,
        u64::MAX,
        U256::ZERO,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    ))?;
    let store_dyn: Arc<dyn PoolStateStore> = store.clone();
    // Pool remaining sits one base unit under the floor's cost: the pre-serve
    // gate prices one chunk (`min_payment(CHUNK_BYTES, rate)`), and this
    // deposit cannot cover it.
    let (target, _server_eth, server_ep, server_task, metrics) =
        spawn_handler_server_with_pool(cache, store_dyn, deposit).await?;

    let client_sk = fresh_key();
    let client_node_id = B256::from(*client_sk.public().as_bytes());
    let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;
    let ext = binding_ext(&signer, client_node_id)?;
    let req = StreamRequest {
        hash: *hash.as_bytes(),
        namespace_id: decdn_protocol::client::NO_NAMESPACE,
        payment_pool: decdn_protocol::PoolAccount::eip155(CHAIN_ID, [0x34; 20]),
        pool_id: pool_id().into(),
        byte_offset: 0,
        byte_len: 0,
        timestamp_us: now_us(),
    };
    // Raw, so the node's reply to the first proof is read directly: a frame
    // here would mean bytes were already committed to the wire.
    let refusal =
        raw_request_refused_at_first_proof(&client_ep, target, &req, Some(&ext), &signer).await?;
    // This requester seeded a KNOWN, OWNED lane and proved it with a client
    // binding, so it reaches the floor gate as a proven requester — and the
    // node speaks `Unfunded` (not the prober-facing `NotFound`) so its funding
    // recovery can run.
    anyhow::ensure!(
        refusal == StreamError::Unfunded,
        "expected the Unfunded wire code, got {refusal:?}"
    );

    support::assert_inbound_failures_attributed(&metrics, 1).await?;
    anyhow::ensure!(
        metric_line_present(
            &metrics.encode()?,
            "decdn_serve_stream_rejected_insufficient_deposit_total 1"
        ),
        "the refusal must be distinguishable server-side"
    );
    // The acceptance criterion of #1516: zero bytes served. The lane never
    // advanced, so nothing was delivered and nothing was owed.
    let persisted = store.load_all()?;
    let state = persisted
        .first()
        .ok_or_else(|| anyhow::anyhow!("the seeded lane must still be persisted"))?;
    anyhow::ensure!(
        state.last_bytes_delivered() == U256::ZERO && state.last_amount() == U256::ZERO,
        "a refused request must deliver zero bytes; got {} bytes / {} owed",
        state.last_bytes_delivered(),
        state.last_amount()
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// The `min(credit window, request span)` term of the #1516 gate. The gate
/// reserves what the node can actually front before the first voucher, which for
/// a sub-interval blob is the blob — not a whole chunk it will never
/// stream. Reserving a whole interval here would price this request far above
/// the ~3 the transfer really costs, and refuse a deposit that comfortably
/// covers it, turning a correctness fix into a regression for small blobs.
#[tokio::test(flavor = "multi_thread")]
async fn client_sub_interval_blob_serves_below_one_interval_cost() -> anyhow::Result<()> {
    let payload = vec![0x2Cu8; 262_144]; // 256 KiB — a fraction of one chunk
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;

    let signer = Arc::new(PrivateKeySigner::random());
    let deposit = U256::from(5u64); // < one interval's cost, > this blob's (~3)
    let store = Arc::new(MemoryPoolStateStore::new());
    store.record(&LaneState::hydrate(
        pool_id(),
        signer.address(),
        operator_addr(),
        deposit,
        u64::MAX,
        U256::ZERO,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    ))?;
    let store_dyn: Arc<dyn PoolStateStore> = store.clone();
    let (target, _server_eth, server_ep, server_task, metrics) =
        spawn_handler_server_with_metrics(cache, store_dyn, RATE_PER_MB, 16).await?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let ctx = pool_context(&client_ep, signer, deposit);
    let got = stream_fetch(
        &client_ep,
        target,
        &ctx,
        &stream_domain(),
        *hash.as_bytes(),
        0,
        now_us(),
        Duration::from_secs(10),
    )
    .await?;
    anyhow::ensure!(got == payload, "the sub-interval blob must transfer intact");
    anyhow::ensure!(
        metric_line_present(
            &metrics.encode()?,
            "decdn_serve_stream_rejected_insufficient_deposit_total 0"
        ),
        "a funded sub-interval request must not trip the deposit gate"
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// The #1516 gate reserves remaining HEADROOM, not the gross deposit. Both
/// deposit authorities — `LaneState::advance_presigned` off-chain and
/// `PaymentPool._applyVoucher` on-chain — compare the *cumulative*
/// voucher amount, so a long-lived lane that has already claimed most of its
/// cap has almost nothing left to spend. Here the gross deposit (100) is ten
/// times the window's cost and would sail through a gross-deposit check, while
/// the real headroom (5) cannot cover it. The `last_*` fields are private
/// (#751), so the spent-down watermark is built via `hydrate`.
#[tokio::test(flavor = "multi_thread")]
async fn client_spent_down_pool_is_refused_pre_serve() -> anyhow::Result<()> {
    let payload = vec![0x5Du8; 1_572_864]; // 1.5 MiB — well under one credit window
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;

    let signer = Arc::new(PrivateKeySigner::random());
    let store = Arc::new(MemoryPoolStateStore::new());
    store.record(&LaneState::hydrate(
        pool_id(),
        signer.address(),
        operator_addr(),
        U256::from(100u64),
        u64::MAX,
        U256::from(95u64),
        U256::from(9_961_472u64),
        Some([0x22; 65]),
        decdn_incentive::LaneChain::NONE,
    ))?;
    let store_dyn: Arc<dyn PoolStateStore> = store.clone();
    // Gross deposit 100, but the pool has only 5 remaining after prior redeems —
    // the headroom the gate reserves against, ten times under the window cost.
    let (target, _server_eth, server_ep, server_task, metrics) =
        spawn_handler_server_with_pool(cache, store_dyn, U256::from(5u64)).await?;

    let client_sk = fresh_key();
    let client_node_id = B256::from(*client_sk.public().as_bytes());
    let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;
    let ext = binding_ext(&signer, client_node_id)?;
    let req = StreamRequest {
        hash: *hash.as_bytes(),
        namespace_id: decdn_protocol::client::NO_NAMESPACE,
        payment_pool: decdn_protocol::PoolAccount::eip155(CHAIN_ID, [0x34; 20]),
        pool_id: pool_id().into(),
        byte_offset: 0,
        byte_len: 0,
        timestamp_us: now_us(),
    };
    let refusal =
        raw_request_refused_at_first_proof(&client_ep, target, &req, Some(&ext), &signer).await?;
    anyhow::ensure!(
        refusal == StreamError::Unfunded,
        "a spent-down pool must be refused on headroom, not waved through on gross deposit, \
         got {refusal:?}"
    );
    support::assert_inbound_failures_attributed(&metrics, 1).await?;
    anyhow::ensure!(
        metric_line_present(
            &metrics.encode()?,
            "decdn_serve_stream_rejected_insufficient_deposit_total 1"
        ),
        "the spent-down refusal must bump the deposit counter"
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// The to-the-end arm of the #1516 gate's span (`byte_offset > 0`,
/// `byte_len == 0`): the node answers it `ok: true` on a pool that can pay for
/// the remaining tail but not for the whole blob.
///
/// The deposit gate runs at the stream's first proof, after the answer, and this
/// test sends no proof. So it pins the answer, not the price the gate puts on
/// the span.
///
/// The sizes tell the two prices apart: a 1.4 MiB blob resumed at 1 MiB leaves a
/// ~0.4 MiB tail costing 4, while the whole blob would cost 14 and one window
/// 10. A deposit of 5 covers only the tail.
#[tokio::test(flavor = "multi_thread")]
async fn client_resumed_range_is_priced_on_the_tail_not_the_whole_blob() -> anyhow::Result<()> {
    const TAIL_OFFSET: u64 = 1_048_576;
    let payload = vec![0x9Eu8; 1_468_006]; // 1.4 MiB
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;

    let signer = Arc::new(PrivateKeySigner::random());
    let store = Arc::new(MemoryPoolStateStore::new());
    store.record(&LaneState::hydrate(
        pool_id(),
        signer.address(),
        operator_addr(),
        U256::from(5u64),
        u64::MAX,
        U256::ZERO,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    ))?;
    let store_dyn: Arc<dyn PoolStateStore> = store.clone();
    // Pool remaining 5 covers the ~0.4 MiB tail (cost 4) but not the whole blob.
    let (target, _server_eth, server_ep, server_task, metrics) =
        spawn_handler_server_with_pool(cache, store_dyn, U256::from(5u64)).await?;

    let client_sk = fresh_key();
    let client_node_id = B256::from(*client_sk.public().as_bytes());
    let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;
    let ext = binding_ext(&signer, client_node_id)?;
    let req = StreamRequest {
        hash: *hash.as_bytes(),
        namespace_id: decdn_protocol::client::NO_NAMESPACE,
        payment_pool: decdn_protocol::PoolAccount::eip155(CHAIN_ID, [0x34; 20]),
        pool_id: pool_id().into(),
        byte_offset: TAIL_OFFSET,
        byte_len: 0,
        timestamp_us: now_us(),
    };
    match raw_request(&client_ep, target, &req, Some(&ext)).await? {
        (ClientMessage::StreamResponse(resp), resp_ext) => anyhow::ensure!(
            resp.body.ok,
            "a resume funded for its tail must be served, not refused: {:?}",
            resp_ext.error()
        ),
        other => anyhow::bail!("expected a signed StreamResponse, got {other:?}"),
    }
    anyhow::ensure!(
        metric_line_present(
            &metrics.encode()?,
            "decdn_serve_stream_rejected_insufficient_deposit_total 0"
        ),
        "the resume must not trip the deposit gate"
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// The gate's boundary: `headroom == ceiling` must PASS, because the check is
/// `<` and a pool funded to exactly the window's cost can pay for it.
///
/// Left uncovered by the refusal/serve tests above — each sits strictly on one
/// side of the boundary, so flipping `<` to `<=` passes all of them while
/// refusing every exactly-funded pool with a lossy `NotFound` the CLI renders
/// as a missing blob. A `decdn get --working-deposit-micro-usdc` funded to the
/// computed cost is exactly this case.
#[tokio::test(flavor = "multi_thread")]
async fn client_headroom_equal_to_the_ceiling_is_served() -> anyhow::Result<()> {
    // Larger than the floor window, so the floor binds.
    let payload = vec![0xB0u8; 1_572_864];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let window_cost = min_payment(HARNESS_INTERVAL_BYTES, RATE_PER_MB);

    let signer = Arc::new(PrivateKeySigner::random());
    let store = Arc::new(MemoryPoolStateStore::new());
    store.record(&LaneState::hydrate(
        pool_id(),
        signer.address(),
        operator_addr(),
        window_cost,
        u64::MAX,
        U256::ZERO,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    ))?;
    let store_dyn: Arc<dyn PoolStateStore> = store.clone();
    // Pool remaining exactly equals the floor's cost — the `>=` boundary.
    let (target, _server_eth, server_ep, server_task, metrics) =
        spawn_handler_server_with_pool(cache, store_dyn, window_cost).await?;

    let client_sk = fresh_key();
    let client_node_id = B256::from(*client_sk.public().as_bytes());
    let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;
    let ext = binding_ext(&signer, client_node_id)?;
    let req = StreamRequest {
        hash: *hash.as_bytes(),
        namespace_id: decdn_protocol::client::NO_NAMESPACE,
        payment_pool: decdn_protocol::PoolAccount::eip155(CHAIN_ID, [0x34; 20]),
        pool_id: pool_id().into(),
        byte_offset: 0,
        byte_len: 0,
        timestamp_us: now_us(),
    };
    // Only the pre-serve verdict is asserted. The transfer may still stop at a
    // later voucher — the ceiling is priced in content bytes while vouchers bill
    // wire bytes — and that is the mid-stream ceiling's job, not the gate's.
    match raw_request(&client_ep, target, &req, Some(&ext)).await? {
        (ClientMessage::StreamResponse(resp), resp_ext) => anyhow::ensure!(
            resp.body.ok,
            "headroom exactly equal to the ceiling must be served: {:?}",
            resp_ext.error()
        ),
        other => anyhow::bail!("expected a signed StreamResponse, got {other:?}"),
    }
    anyhow::ensure!(
        metric_line_present(
            &metrics.encode()?,
            "decdn_serve_stream_rejected_insufficient_deposit_total 0"
        ),
        "an exactly-funded pool must not trip the deposit gate"
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// A `record` failure is a hard serve fault, not a clean in-band rejection:
/// the buffered lane store's `record` is expected to fail only on a poisoned
/// mutex (ADR 003 §Off-chain voucher state persistence), so `commit_one_proof`
/// treats it as a fault and aborts the stream rather than writing a `StreamError`
/// frame — the client sees a transport-level failure, and the store never
/// observes the advanced watermark.
#[tokio::test(flavor = "multi_thread")]
async fn client_store_record_failure_aborts_the_stream() -> anyhow::Result<()> {
    let payload = vec![0x5Au8; 4096];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;

    let client_signer = Arc::new(PrivateKeySigner::random());
    let deposit = U256::from(10_000_000u64);
    let inner = MemoryPoolStateStore::new();
    inner.record(&LaneState::hydrate(
        pool_id(),
        client_signer.address(),
        operator_addr(),
        deposit,
        u64::MAX,
        U256::ZERO,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    ))?;
    let store: Arc<dyn PoolStateStore> = Arc::new(FailingRecordStore { inner });

    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);
    let handler = build_handler(
        server_id,
        &server_eth,
        &metrics,
        limiter,
        cache,
        Arc::clone(&store),
        RATE_PER_MB,
    )?;

    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let server_task = spawn_server(server_ep.clone(), handler);

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);
    let ctx = pool_context(&client_ep, client_signer.clone(), deposit);

    anyhow::ensure!(
        stream_fetch(
            &client_ep,
            target,
            &ctx,
            &stream_domain(),
            *hash.as_bytes(),
            0,
            now_us(),
            Duration::from_secs(10),
        )
        .await
        .is_err(),
        "a store record failure must not complete the fetch"
    );
    // The stored row never advanced past the seed — the record failure never
    // reached the store, so nothing was ever accepted. (The handler's in-memory
    // lane does advance before the record; the aborted stream is what stops it
    // mattering.)
    let persisted = store
        .get(lane_key(client_signer.address()))?
        .ok_or_else(|| anyhow::anyhow!("lane row missing"))?;
    anyhow::ensure!(
        persisted.last_bytes_delivered() == U256::ZERO,
        "a failed record must not advance the watermark, got {}",
        persisted.last_bytes_delivered()
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// Fetch a small blob over a lane whose capability expires at `expiry`, from a
/// handler built with the default redeem interval. Returns the fetch error, or
/// `None` when the fetch completed, and the handler's metrics.
async fn fetch_on_a_lane_expiring_at(
    expiry: u64,
) -> anyhow::Result<(Option<String>, Arc<Metrics>)> {
    let payload = vec![0x5Au8; 4096];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;

    let client_signer = Arc::new(PrivateKeySigner::random());
    let deposit = U256::from(10_000_000u64);
    let store = Arc::new(MemoryPoolStateStore::new());
    let lane = LaneState::hydrate(
        pool_id(),
        client_signer.address(),
        operator_addr(),
        deposit,
        expiry,
        U256::ZERO,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    );
    store.record(&lane)?;
    let store_dyn: Arc<dyn PoolStateStore> = store;

    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);
    let handler = build_handler(
        server_id,
        &server_eth,
        &metrics,
        limiter,
        cache,
        store_dyn,
        RATE_PER_MB,
    )?;

    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let server_task = spawn_server(server_ep.clone(), handler);

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);
    let ctx = pool_context(&client_ep, client_signer, deposit);

    let err = stream_fetch(
        &client_ep,
        target,
        &ctx,
        &stream_domain(),
        *hash.as_bytes(),
        0,
        now_us(),
        Duration::from_secs(10),
    )
    .await
    .err()
    .map(|e| e.to_string());

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok((err, metrics))
}

/// Ensure the one inbound failure counted as `capability_expired`, not as
/// `signer_cap_exhausted`: both sign `Unfunded`, and only the counter tells an
/// expired grant from a spent cap (#2631).
async fn ensure_counted_capability_expired(metrics: &Metrics) -> anyhow::Result<()> {
    support::assert_inbound_failures_attributed(metrics, 1).await?;
    let encoded = metrics.encode()?;
    anyhow::ensure!(
        metric_line_present(
            &encoded,
            "decdn_serve_stream_rejected_capability_expired_total 1"
        ) && metric_line_present(
            &encoded,
            "decdn_serve_stream_rejected_signer_cap_exhausted_total 0"
        ),
        "the refusal must count as capability_expired:\n{encoded}"
    );
    Ok(())
}

/// The node's capability-expiry margin at the default redeem interval.
const DEFAULT_EXPIRY_MARGIN: u64 = decdn_common::config::capability_expiry_margin_secs(
    decdn_common::config::DEFAULT_REDEEM_INTERVAL_SECS,
);

/// The current Unix second.
fn unix_now() -> anyhow::Result<u64> {
    Ok(std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_secs())
}

/// A lane whose capability `expiry` is already in the past is refused at
/// admission with a signed `Unfunded` (#751): the requester holds the lane, so
/// it is proven, and the fix is a fresh capability (ADR 005 §Open-time refusal
/// classes).
#[tokio::test(flavor = "multi_thread")]
async fn client_expired_capability_is_refused_unfunded() -> anyhow::Result<()> {
    // Unix second `1`: long past, so admission refuses the lane.
    let (err, metrics) = fetch_on_a_lane_expiring_at(1).await?;
    let err = err.ok_or_else(|| anyhow::anyhow!("an expired lane must be refused"))?;
    anyhow::ensure!(
        err.contains("Unfunded"),
        "an expired grant should be refused Unfunded: {err}"
    );
    ensure_counted_capability_expired(&metrics).await
}

/// A lane held with an `expiry` of `0` is refused at admission with `Unfunded`:
/// the payment contract reads `0` as already expired, so no voucher under it
/// can redeem.
#[tokio::test(flavor = "multi_thread")]
async fn client_zero_expiry_lane_is_refused_unfunded() -> anyhow::Result<()> {
    let (err, metrics) = fetch_on_a_lane_expiring_at(0).await?;
    let err = err.ok_or_else(|| anyhow::anyhow!("a zero-expiry lane must be refused"))?;
    anyhow::ensure!(
        err.contains("Unfunded"),
        "a zero-expiry lane should be refused Unfunded: {err}"
    );
    ensure_counted_capability_expired(&metrics).await
}

/// A capability that has not yet expired, but expires within the node's margin
/// (one redeem interval plus the redeemer's landing slack), is refused at
/// admission with `Unfunded` (#2242). A voucher accepted that close to expiry
/// could miss the next sweep and redeem for 0.
#[tokio::test(flavor = "multi_thread")]
async fn client_capability_inside_the_expiry_margin_is_refused_unfunded() -> anyhow::Result<()> {
    let expiry = unix_now()?
        .saturating_add(DEFAULT_EXPIRY_MARGIN)
        .saturating_sub(1);
    let (err, metrics) = fetch_on_a_lane_expiring_at(expiry).await?;
    let err =
        err.ok_or_else(|| anyhow::anyhow!("a capability inside the margin must be refused"))?;
    anyhow::ensure!(
        err.contains("Unfunded"),
        "a capability inside the margin should be refused Unfunded: {err}"
    );
    ensure_counted_capability_expired(&metrics).await
}

/// A capability whose expiry lies beyond the node's margin is served (#2242).
#[tokio::test(flavor = "multi_thread")]
async fn client_capability_beyond_the_expiry_margin_is_served() -> anyhow::Result<()> {
    let expiry = unix_now()?
        .saturating_add(DEFAULT_EXPIRY_MARGIN)
        .saturating_add(60);
    let (err, _metrics) = fetch_on_a_lane_expiring_at(expiry).await?;
    anyhow::ensure!(
        err.is_none(),
        "a capability beyond the margin must be served: {err:?}"
    );
    Ok(())
}

/// A pool-state store seeded with one lane on a pool owned by a fresh client signer.
/// Returns the store, that client signer, and the deposit.
fn seeded_store() -> anyhow::Result<(Arc<dyn PoolStateStore>, Arc<PrivateKeySigner>, U256)> {
    let signer = Arc::new(PrivateKeySigner::random());
    let deposit = U256::from(10_000_000u64);
    let store = Arc::new(MemoryPoolStateStore::new());
    store.record(&LaneState::hydrate(
        pool_id(),
        signer.address(),
        operator_addr(),
        deposit,
        u64::MAX,
        U256::ZERO,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    ))?;
    Ok((store, signer, deposit))
}

/// Spin up a server endpoint running a `ClientHandler` over `cache`/`store`,
/// returning the dialable target, the node's Ethereum signer (for `operator_sig`
/// verification), the server endpoint, and its accept-loop handle.
async fn spawn_handler_server(
    cache: CacheEngine,
    store: Arc<dyn PoolStateStore>,
    rate: u64,
    max_streams: usize,
) -> anyhow::Result<(
    EndpointAddr,
    Arc<PrivateKeySigner>,
    Endpoint,
    tokio::task::JoinHandle<()>,
)> {
    let (target, server_eth, server_ep, server_task, _metrics) =
        spawn_handler_server_with_metrics(cache, store, rate, max_streams).await?;
    Ok((target, server_eth, server_ep, server_task))
}

/// As `spawn_handler_server`, but also returns the server's `Arc<Metrics>` so a
/// test can assert a reject counter advanced (#876). The reject path signs a
/// deliberately lossy wire error, so the counter is the only server-side place
/// the precise reason is observable.
async fn spawn_handler_server_with_metrics(
    cache: CacheEngine,
    store: Arc<dyn PoolStateStore>,
    rate: u64,
    max_streams: usize,
) -> anyhow::Result<(
    EndpointAddr,
    Arc<PrivateKeySigner>,
    Endpoint,
    tokio::task::JoinHandle<()>,
    Arc<Metrics>,
)> {
    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);
    let handler = build_handler_limited(
        server_id,
        &server_eth,
        &metrics,
        limiter,
        cache,
        store,
        rate,
        max_streams,
    )?;
    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let server_task = spawn_server(server_ep.clone(), handler);
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);
    Ok((target, server_eth, server_ep, server_task, metrics))
}

/// A [`decdn_node::pool_view::PoolView`] returning a fixed `remaining` (and a
/// benign, non-denied `owner`) for every pool. The floor-`M` pre-serve deposit
/// gate reads the pool's on-chain `remaining` through this view; the loopback
/// suite has no chain, so the deposit-gate tests wire this stub to drive the gate
/// with a known headroom.
#[derive(Debug)]
struct FixedRemainingPoolView {
    owner: Address,
    remaining: U256,
}

#[async_trait]
impl decdn_node::pool_view::PoolView for FixedRemainingPoolView {
    async fn status(
        &self,
        _pool_id: B256,
        _priority: decdn_node::pool_view::ReadPriority,
    ) -> Option<decdn_node::pool_view::PoolStatus> {
        Some(decdn_node::pool_view::PoolStatus {
            owner: self.owner,
            remaining: self.remaining,
            lifecycle: decdn_node::pool_view::Lifecycle::Open,
        })
    }
}

/// A [`PoolView`](decdn_node::pool_view::PoolView) for an open, well-funded
/// pool whose every signer reads as registered with `spent == cap`: the node
/// refuses the signer at admission (`SignerCapExhausted`), which reaches the
/// wire as `Unfunded`.
#[derive(Debug)]
struct DrainedSignerPoolView {
    owner: Address,
    cap: u64,
}

#[async_trait]
impl decdn_node::pool_view::PoolView for DrainedSignerPoolView {
    async fn status(
        &self,
        _pool_id: B256,
        _priority: decdn_node::pool_view::ReadPriority,
    ) -> Option<decdn_node::pool_view::PoolStatus> {
        Some(decdn_node::pool_view::PoolStatus {
            owner: self.owner,
            remaining: U256::from(50_000_000u64),
            lifecycle: decdn_node::pool_view::Lifecycle::Open,
        })
    }

    async fn signer_authorization(
        &self,
        _pool_id: B256,
        _signer: Address,
        _priority: decdn_node::pool_view::ReadPriority,
    ) -> Option<decdn_incentive::payment_pool::SignerAuthorization> {
        Some(self.registered())
    }
}

impl DrainedSignerPoolView {
    /// The drained registration the node reads.
    const fn registered(&self) -> decdn_incentive::payment_pool::SignerAuthorization {
        decdn_incentive::payment_pool::SignerAuthorization::Registered {
            cap: self.cap,
            expiry: u64::MAX,
            spent: self.cap,
        }
    }
}

/// A node that refuses a drained capability signer at admission answers
/// `Unfunded`: the requester holds a verified binding for a signer with a lane
/// on this node, so it is proven, and the class alone tells it to recover its
/// funding (ADR 005 §Open-time refusal classes, #2338).
#[tokio::test(flavor = "multi_thread")]
async fn a_drained_signer_refused_at_admission_is_unfunded() -> anyhow::Result<()> {
    let payload = vec![0x5Du8; 300_000];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let client_signer = Arc::new(PrivateKeySigner::random());
    let pool_store = Arc::new(MemoryPoolStateStore::new());
    pool_store.record(&fresh_lane(client_signer.address(), U256::from(40u64)))?;
    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);
    let store_dyn: Arc<dyn PoolStateStore> = pool_store;
    let view = Arc::new(DrainedSignerPoolView {
        owner: operator_addr(),
        cap: 40,
    });
    let handler = build_handler_configured(
        server_id,
        &server_eth,
        &metrics,
        limiter,
        cache,
        store_dyn,
        RATE_PER_MB,
        |deps| support::set_pool_view(deps, Arc::clone(&view) as _),
    )?;
    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let server_task = spawn_server(server_ep.clone(), handler);

    let client_sk = fresh_key();
    let client_node_id = B256::from(*client_sk.public().as_bytes());
    let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);
    let ext = binding_ext(&client_signer, client_node_id)?;
    let req = StreamRequest {
        hash: *hash.as_bytes(),
        namespace_id: decdn_protocol::client::NO_NAMESPACE,
        payment_pool: decdn_protocol::PoolAccount::eip155(CHAIN_ID, [0x34; 20]),
        pool_id: pool_id().into(),
        byte_offset: 0,
        byte_len: 0,
        timestamp_us: now_us(),
    };
    let refused =
        raw_request_refused_at_first_proof(&client_ep, target, &req, Some(&ext), &client_signer)
            .await?;
    anyhow::ensure!(
        refused == StreamError::Unfunded,
        "a drained signer's admission refusal is Unfunded, got: {refused:?}"
    );
    support::assert_inbound_failures_attributed(&metrics, 1).await?;
    let encoded = metrics.encode()?;
    anyhow::ensure!(
        metric_line_present(
            &encoded,
            "decdn_serve_stream_rejected_signer_cap_exhausted_total 1"
        ),
        "the refusal must count as signer_cap_exhausted:\n{encoded}"
    );

    shutdown([server_task], [&server_ep, &client_ep]).await?;
    Ok(())
}

/// A [`PoolView`](decdn_node::pool_view::PoolView) for a funded pool that is
/// `Closing` on-chain.
#[derive(Debug)]
struct ClosingPoolView {
    owner: Address,
}

#[async_trait]
impl decdn_node::pool_view::PoolView for ClosingPoolView {
    async fn status(
        &self,
        _pool_id: B256,
        _priority: decdn_node::pool_view::ReadPriority,
    ) -> Option<decdn_node::pool_view::PoolStatus> {
        Some(decdn_node::pool_view::PoolStatus {
            owner: self.owner,
            remaining: U256::from(50_000_000u64),
            lifecycle: decdn_node::pool_view::Lifecycle::Closing { deadline: u64::MAX },
        })
    }
}

/// A [`PoolView`](decdn_node::pool_view::PoolView) that counts the pool reads
/// it is asked for and answers none.
#[derive(Debug, Default)]
struct CountingPoolView {
    reads: std::sync::atomic::AtomicUsize,
}

#[async_trait]
impl decdn_node::pool_view::PoolView for CountingPoolView {
    async fn status(
        &self,
        _pool_id: B256,
        _priority: decdn_node::pool_view::ReadPriority,
    ) -> Option<decdn_node::pool_view::PoolStatus> {
        self.reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        None
    }
}

/// #2706: a request with no verified binding names no lane, so the node
/// refuses it `NotFound` before it reads the pool. A flood of unbound requests
/// for unseen pools costs no chain read. A bound request on a hit answers
/// before admission and reads the pool once, at its first proof.
#[tokio::test(flavor = "multi_thread")]
async fn an_unbound_request_reads_no_pool() -> anyhow::Result<()> {
    let payload = vec![0x6Du8; 4096];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let store_dyn: Arc<dyn PoolStateStore> = Arc::new(MemoryPoolStateStore::new());
    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let metrics = Arc::new(Metrics::new());
    let view = Arc::new(CountingPoolView::default());
    let handler = build_handler_configured(
        server_id,
        &server_eth,
        &metrics,
        permissive_limiter(&metrics),
        cache,
        store_dyn,
        RATE_PER_MB,
        |deps| support::set_pool_view(deps, Arc::clone(&view) as _),
    )?;
    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let server_task = spawn_server(server_ep.clone(), handler);
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);

    let client_sk = fresh_key();
    let client_node_id = B256::from(*client_sk.public().as_bytes());
    let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;
    let conn = client_ep
        .connect(target.clone(), ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    for _ in 0..4 {
        let (resp, ext) = open_expecting_refusal(&conn, *hash.as_bytes(), None).await?;
        anyhow::ensure!(!resp.body.ok);
        anyhow::ensure!(
            matches!(ext.error(), Some(StreamError::NotFound)),
            "an unbound request hears NotFound, got {:?}",
            ext.error()
        );
    }
    anyhow::ensure!(
        view.reads.load(std::sync::atomic::Ordering::SeqCst) == 0,
        "unbound requests must not read the pool"
    );

    // A bound request on a fresh connection answers the open with no pool
    // read, and reads the pool once at its first proof. The view confirms no
    // pool, so the admission refuses `NotFound`.
    conn.close(0u32.into(), b"done");
    let bound = client_ep
        .connect(target, ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let signer = Arc::new(PrivateKeySigner::random());
    let ext = binding_ext(&signer, client_node_id)?;
    let (mut send, mut recv) = open_paid_stream(&bound, *hash.as_bytes(), Some(&ext)).await?;
    anyhow::ensure!(
        view.reads.load(std::sync::atomic::Ordering::SeqCst) == 0,
        "an open that answers before admission reads no pool"
    );
    pay_cumulative(&mut send, &signer, ADMIT_PAY_BYTES).await?;
    match tokio::time::timeout(Duration::from_secs(10), read_client_msg(&mut recv)).await?? {
        ClientMessage::StreamError(StreamError::NotFound) => {}
        other => anyhow::bail!("expected the admission's NotFound, got {other:?}"),
    }
    anyhow::ensure!(
        view.reads.load(std::sync::atomic::Ordering::SeqCst) == 1,
        "a bound request reads the pool once"
    );

    bound.close(0u32.into(), b"done");
    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// A node does not serve on a `Closing` pool (ADR 003 §Pool solvency). It
/// answers a requester that holds a lane on the pool `Unfunded`, so the owner
/// opens a new pool, and an unbound requester `NotFound`, so the pool's state
/// stays unmappable (ADR 005 §Open-time refusal classes).
#[tokio::test(flavor = "multi_thread")]
async fn a_closing_pool_is_unfunded_to_its_lane_and_not_found_to_anyone_else() -> anyhow::Result<()>
{
    let payload = vec![0x6Cu8; 300_000];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let signer = Arc::new(PrivateKeySigner::random());
    let store = Arc::new(MemoryPoolStateStore::new());
    store.record(&LaneState::hydrate(
        pool_id(),
        signer.address(),
        operator_addr(),
        U256::from(10_000_000u64),
        u64::MAX,
        U256::ZERO,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    ))?;
    let store_dyn: Arc<dyn PoolStateStore> = store;
    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);
    let owner = operator_addr();
    let handler = build_handler_configured(
        server_id,
        &server_eth,
        &metrics,
        limiter,
        cache,
        store_dyn,
        RATE_PER_MB,
        |deps| support::set_pool_view(deps, Arc::new(ClosingPoolView { owner })),
    )?;
    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let server_task = spawn_server(server_ep.clone(), handler);
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);

    let client_sk = fresh_key();
    let client_node_id = B256::from(*client_sk.public().as_bytes());
    let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;
    let conn = client_ep
        .connect(target.clone(), ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;

    let ext = binding_ext(&signer, client_node_id)?;
    let req = StreamRequest {
        hash: *hash.as_bytes(),
        namespace_id: decdn_protocol::client::NO_NAMESPACE,
        payment_pool: decdn_protocol::PoolAccount::eip155(CHAIN_ID, [0x34; 20]),
        pool_id: pool_id().into(),
        byte_offset: 0,
        byte_len: 0,
        timestamp_us: now_us(),
    };
    let proven = request_refused_at_first_proof(&conn, &req, Some(&ext), &signer).await?;
    anyhow::ensure!(
        proven == StreamError::Unfunded,
        "the lane's requester must hear Unfunded, got {proven:?}"
    );

    // A binding verifies once per connection, so the unbound request goes on a
    // fresh one.
    conn.close(0u32.into(), b"done");
    let stranger = client_ep
        .connect(target, ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let (unbound, unbound_ext) = open_expecting_refusal(&stranger, *hash.as_bytes(), None).await?;
    anyhow::ensure!(!unbound.body.ok, "a closing pool must not be served");
    anyhow::ensure!(
        matches!(unbound_ext.error(), Some(StreamError::NotFound)),
        "an unbound requester must hear NotFound, got {:?}",
        unbound_ext.error()
    );
    // The unbound request names no lane, so it is refused before the pool
    // read: it counts as an owner mismatch, not as a closing pool.
    support::assert_inbound_failures_attributed(&metrics, 2).await?;
    let encoded = metrics.encode()?;
    anyhow::ensure!(
        metric_line_present(&encoded, "decdn_serve_stream_rejected_pool_closing_total 1")
            && metric_line_present(
                &encoded,
                "decdn_serve_stream_rejected_owner_mismatch_total 1"
            ),
        "the lane's refusal counts as pool_closing and the unbound one as owner_mismatch:\n{encoded}"
    );

    stranger.close(0u32.into(), b"done");
    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// The price of one chunk at the harness rate: what the pool admission gate
/// requires `remaining − M` to cover (ADR 003 § Pool solvency). Priced as
/// `min_payment` prices it, rounding up, so it tracks the gate rather than a
/// number kept in step by hand.
const HARNESS_CHUNK_COST: u64 =
    (HARNESS_INTERVAL_BYTES * RATE_PER_MB).div_ceil(decdn_incentive::BYTES_PER_MB);

/// `spawn_handler_server_with_metrics` with a fixed-`remaining` pool-view wired
/// — the setup the floor-`M` pre-serve deposit-gate tests need so the gate
/// reads a known pool headroom.
async fn spawn_handler_server_with_pool(
    cache: CacheEngine,
    store: Arc<dyn PoolStateStore>,
    remaining: U256,
) -> anyhow::Result<(
    EndpointAddr,
    Arc<PrivateKeySigner>,
    Endpoint,
    tokio::task::JoinHandle<()>,
    Arc<Metrics>,
)> {
    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);
    let owner = operator_addr();
    let handler = build_handler_configured(
        server_id,
        &server_eth,
        &metrics,
        limiter,
        cache,
        store,
        RATE_PER_MB,
        |deps| {
            support::set_pool_view(deps, Arc::new(FixedRemainingPoolView { owner, remaining }));
        },
    )?;
    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let server_task = spawn_server(server_ep.clone(), handler);
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);
    Ok((target, server_eth, server_ep, server_task, metrics))
}

/// A [`PoolView`] whose `remaining` collapses from `high` to `low` the instant a
/// shared `drained` flag is set — the fixture for a pool that drains mid-flight
/// (other lanes redeeming its `remaining` down) so the mid-stream pool-solvency
/// re-check can be driven end-to-end. `owner` is fixed.
#[derive(Debug)]
struct DrainingPoolView {
    owner: Address,
    high: U256,
    low: U256,
    drained: Arc<std::sync::atomic::AtomicBool>,
}

#[async_trait]
impl decdn_node::pool_view::PoolView for DrainingPoolView {
    async fn status(
        &self,
        _pool_id: B256,
        _priority: decdn_node::pool_view::ReadPriority,
    ) -> Option<decdn_node::pool_view::PoolStatus> {
        let remaining = if self.drained.load(std::sync::atomic::Ordering::Relaxed) {
            self.low
        } else {
            self.high
        };
        Some(decdn_node::pool_view::PoolStatus {
            owner: self.owner,
            remaining,
            lifecycle: decdn_node::pool_view::Lifecycle::Open,
        })
    }
}

/// A [`PoolView`](decdn_node::pool_view::PoolView) that admits a funded, open
/// pool but holds no cached status for it: the production view after the pool
/// closes under a live stream (the projection forgets a reclaimed pool). The
/// first mid-stream re-check finds no status, so it stops the stream.
/// `signer_spent` is the signer fold's read: `Some(0)` is what the production
/// projection reads for a signer of a forgotten pool, and `None` is a view with
/// no signer fold.
#[derive(Debug)]
struct ForgottenPoolView {
    owner: Address,
    remaining: U256,
    signer_spent: Option<u64>,
}

#[async_trait]
impl decdn_node::pool_view::PoolView for ForgottenPoolView {
    async fn status(
        &self,
        _pool_id: B256,
        _priority: decdn_node::pool_view::ReadPriority,
    ) -> Option<decdn_node::pool_view::PoolStatus> {
        Some(decdn_node::pool_view::PoolStatus {
            owner: self.owner,
            remaining: self.remaining,
            lifecycle: decdn_node::pool_view::Lifecycle::Open,
        })
    }

    async fn cached_status(&self, _pool_id: B256) -> Option<decdn_node::pool_view::PoolStatus> {
        None
    }

    async fn signer_spent_cached(&self, _pool_id: B256, _signer: Address) -> Option<u64> {
        self.signer_spent
    }
}

/// A [`PoolView`](decdn_node::pool_view::PoolView) for a funded pool that reads
/// `Open` until the test flips `closing`, then `Closing` with `deadline`: the
/// owner calls `closePool` under a live stream. Admission reads `Open`, so
/// the stream starts; the admission gate refuses a `Closing` pool.
#[derive(Debug)]
struct ClosesMidStreamPoolView {
    owner: Address,
    remaining: U256,
    deadline: u64,
    closing: Arc<std::sync::atomic::AtomicBool>,
}

#[async_trait]
impl decdn_node::pool_view::PoolView for ClosesMidStreamPoolView {
    async fn status(
        &self,
        _pool_id: B256,
        _priority: decdn_node::pool_view::ReadPriority,
    ) -> Option<decdn_node::pool_view::PoolStatus> {
        let lifecycle = if self.closing.load(std::sync::atomic::Ordering::Relaxed) {
            decdn_node::pool_view::Lifecycle::Closing {
                deadline: self.deadline,
            }
        } else {
            decdn_node::pool_view::Lifecycle::Open
        };
        Some(decdn_node::pool_view::PoolStatus {
            owner: self.owner,
            remaining: self.remaining,
            lifecycle,
        })
    }
}

/// `spawn_handler_server_with_pool` wired with a [`DrainingPoolView`] instead of a
/// fixed one, so a test can drop the pool's `remaining` mid-stream by flipping the
/// shared `drained` flag. `pool_min_remaining_deposit` is the floor-`M` the
/// solvency gates hold back (zero in the committed-ledger tests, nonzero where the
/// `remaining > M` bound itself is under test).
async fn spawn_handler_server_with_draining_pool(
    cache: CacheEngine,
    store: Arc<dyn PoolStateStore>,
    high: U256,
    low: U256,
    drained: Arc<std::sync::atomic::AtomicBool>,
    recheck_interval: Duration,
    pool_min_remaining_deposit: U256,
) -> anyhow::Result<(
    EndpointAddr,
    Endpoint,
    tokio::task::JoinHandle<()>,
    Arc<Metrics>,
)> {
    let view = Arc::new(DrainingPoolView {
        owner: operator_addr(),
        high,
        low,
        drained,
    });
    spawn_handler_server_with_pool_view(
        cache,
        store,
        view,
        recheck_interval,
        pool_min_remaining_deposit,
    )
    .await
}

/// `spawn_handler_server_with_pool` wired with any
/// [`PoolView`](decdn_node::pool_view::PoolView), a mid-stream re-check cadence
/// of `recheck_interval`, and the floor-`M` of `pool_min_remaining_deposit`.
async fn spawn_handler_server_with_pool_view(
    cache: CacheEngine,
    store: Arc<dyn PoolStateStore>,
    view: Arc<dyn decdn_node::pool_view::PoolView>,
    recheck_interval: Duration,
    pool_min_remaining_deposit: U256,
) -> anyhow::Result<(
    EndpointAddr,
    Endpoint,
    tokio::task::JoinHandle<()>,
    Arc<Metrics>,
)> {
    let (target, server_ep, server_task, metrics, _handler) = spawn_pool_view_server_with_handler(
        cache,
        store,
        view,
        recheck_interval,
        pool_min_remaining_deposit,
    )
    .await?;
    Ok((target, server_ep, server_task, metrics))
}

/// [`spawn_handler_server_with_pool_view`], also returning the serving
/// `ClientHandler`.
async fn spawn_pool_view_server_with_handler(
    cache: CacheEngine,
    store: Arc<dyn PoolStateStore>,
    view: Arc<dyn decdn_node::pool_view::PoolView>,
    recheck_interval: Duration,
    pool_min_remaining_deposit: U256,
) -> anyhow::Result<(
    EndpointAddr,
    Endpoint,
    tokio::task::JoinHandle<()>,
    Arc<Metrics>,
    Arc<ClientHandler>,
)> {
    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);
    let handler = build_handler_configured(
        server_id,
        &server_eth,
        &metrics,
        limiter,
        cache,
        store,
        RATE_PER_MB,
        |deps| {
            support::set_pool_view(deps, view);
            deps.pool_recheck_interval = Some(recheck_interval);
            deps.pool_min_remaining_deposit = pool_min_remaining_deposit;
        },
    )?;
    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let server_task = spawn_server(server_ep.clone(), Arc::clone(&handler));
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);
    Ok((target, server_ep, server_task, metrics, handler))
}

/// Mid-stream `PoolExhausted` (ADR 003 §Pool solvency): the `remaining > M` bound
/// in `pool_funds_committed` stands between a funded pool and a drained one. The
/// pool drains to EXACTLY `M` mid-stream, so the re-check before the next frame
/// (ZERO recheck interval) must stop the stream in-band with `PoolExhausted`
/// rather than keep serving, although the payer has paid for that frame.
#[tokio::test(flavor = "multi_thread")]
async fn drained_pool_stops_a_paid_stream() -> anyhow::Result<()> {
    // 16 MiB = 16 intervals, so the decisive boundary is `!done` and the re-check
    // runs there.
    let payload = vec![0xC3u8; 16 * 1024 * 1024];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;

    let signer = Arc::new(PrivateKeySigner::random());
    let store = Arc::new(MemoryPoolStateStore::new());
    store.record(&LaneState::hydrate(
        pool_id(),
        signer.address(),
        operator_addr(),
        U256::from(10_000_000u64),
        u64::MAX,
        U256::ZERO,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    ))?;
    let store_dyn: Arc<dyn PoolStateStore> = store.clone();

    // Nonzero floor-`M`, and the pool drains to EXACTLY `M` — the ADR 003 stop
    // boundary. `high` covers admission with floors to spare.
    let m = U256::from(HARNESS_CHUNK_COST);
    let drained = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (target, server_ep, server_task, metrics) = spawn_handler_server_with_draining_pool(
        cache,
        store_dyn,
        m.saturating_add(U256::from(10_000u64)),
        m,
        Arc::clone(&drained),
        Duration::ZERO,
        m,
    )
    .await?;

    let client_sk = fresh_key();
    let client_node_id = B256::from(*client_sk.public().as_bytes());
    let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;
    let conn = client_ep
        .connect(target, ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let ext = binding_ext(&signer, client_node_id)?;

    // Admit, pay interval 1 (the pool still reads `high`, so the re-check
    // before each frame passes), and take it.
    let (mut send, mut recv) = open_paid_stream(&conn, *hash.as_bytes(), Some(&ext)).await?;
    pay_cumulative(&mut send, &signer, HARNESS_INTERVAL_BYTES).await?;
    read_exact_chunks(&mut recv, HARNESS_INTERVAL_BYTES).await?;
    assert_parked_awaiting_voucher(&mut recv).await?;

    // Drain to exactly `M`, then pay interval 2. The node credits it and runs
    // the re-check before the next frame against `remaining = M`: delivery stops
    // in-band.
    drained.store(true, std::sync::atomic::Ordering::Relaxed);
    pay_cumulative(&mut send, &signer, 2 * HARNESS_INTERVAL_BYTES).await?;

    match tokio::time::timeout(Duration::from_secs(10), read_client_msg(&mut recv)).await?? {
        ClientMessage::StreamError(decdn_protocol::client::StreamError::VoucherRejected {
            reason,
            bundle,
        }) => {
            anyhow::ensure!(
                reason == VoucherRejectReason::PoolExhausted,
                "expected PoolExhausted, got {reason:?}"
            );
            anyhow::ensure!(bundle.is_none(), "PoolExhausted attaches no bundle");
        }
        other => anyhow::bail!("expected VoucherRejected {{ PoolExhausted }}, got {other:?}"),
    }

    // Clean in-band stop, not a QUIC reset: the next read hits the FIN, never
    // another frame.
    assert_stream_finished(&mut recv).await?;
    // The serve task meters a stream's end only after the serve future returns,
    // which is after the FIN, so wait for the end to be attributed.
    support::assert_inbound_failures_attributed(&metrics, 1).await?;
    anyhow::ensure!(
        counter(
            &metrics,
            "decdn_serve_stream_midstream_pool_exhausted_total"
        )? == 1,
        "the mid-stream stop must be counted"
    );
    anyhow::ensure!(
        counter(&metrics, "decdn_serve_stream_midstream_pool_closed_total")? == 0,
        "a drained pool is not counted as a closed one"
    );

    conn.close(0u32.into(), b"done");
    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// [`drained_pool_stops_a_paid_stream`] on a serve MISS: the
/// node's own fs origin holds the blob and its outboard, so the stream runs
/// through `serve_via_backend_origin` and the `serve_leg` loop rather than the
/// cache-hit `deliver` loop. The pool drains to exactly `M` mid-stream, and the
/// re-check before the next frame (ZERO recheck interval) stops the stream
/// in-band with `PoolExhausted`.
#[tokio::test(flavor = "multi_thread")]
async fn drained_pool_stops_a_paid_serve_miss_stream() -> anyhow::Result<()> {
    // 16 MiB = 16 intervals, so the decisive boundary is `!done` and the re-check
    // runs there.
    let payload = vec![0xC4u8; 16 * 1024 * 1024];
    let (cache, hash, _cache_metrics, _origin_tmp, _cache_tmp) =
        empty_cache_with_fs_origin(&payload).await?;

    let signer = Arc::new(PrivateKeySigner::random());
    let store = Arc::new(MemoryPoolStateStore::new());
    store.record(&LaneState::hydrate(
        pool_id(),
        signer.address(),
        operator_addr(),
        U256::from(10_000_000u64),
        u64::MAX,
        U256::ZERO,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    ))?;
    let store_dyn: Arc<dyn PoolStateStore> = store.clone();

    // Nonzero floor-`M`, and the pool drains to EXACTLY `M` — the ADR 003 stop
    // boundary. `high` covers admission with floors to spare.
    let m = U256::from(HARNESS_CHUNK_COST);
    let drained = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (target, server_ep, server_task, metrics) = spawn_handler_server_with_draining_pool(
        cache,
        store_dyn,
        m.saturating_add(U256::from(10_000u64)),
        m,
        Arc::clone(&drained),
        Duration::ZERO,
        m,
    )
    .await?;

    let client_sk = fresh_key();
    let client_node_id = B256::from(*client_sk.public().as_bytes());
    let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;
    let conn = client_ep
        .connect(target, ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let ext = binding_ext(&signer, client_node_id)?;

    // Admit, pay interval 1 (the pool still reads `high`, so the re-check
    // before each frame passes), and take it.
    let (mut send, mut recv) = open_paid_stream(&conn, *hash.as_bytes(), Some(&ext)).await?;
    pay_cumulative(&mut send, &signer, HARNESS_INTERVAL_BYTES).await?;
    read_exact_chunks(&mut recv, HARNESS_INTERVAL_BYTES).await?;
    assert_parked_awaiting_voucher(&mut recv).await?;

    // Drain to exactly `M`, then pay interval 2. The node credits it and runs
    // the re-check before the next frame against `remaining = M`: delivery stops
    // in-band.
    drained.store(true, std::sync::atomic::Ordering::Relaxed);
    pay_cumulative(&mut send, &signer, 2 * HARNESS_INTERVAL_BYTES).await?;

    match tokio::time::timeout(Duration::from_secs(10), read_client_msg(&mut recv)).await?? {
        ClientMessage::StreamError(decdn_protocol::client::StreamError::VoucherRejected {
            reason,
            bundle,
        }) => {
            anyhow::ensure!(
                reason == VoucherRejectReason::PoolExhausted,
                "expected PoolExhausted, got {reason:?}"
            );
            anyhow::ensure!(bundle.is_none(), "PoolExhausted attaches no bundle");
        }
        other => anyhow::bail!("expected VoucherRejected {{ PoolExhausted }}, got {other:?}"),
    }

    // Clean in-band stop, not a QUIC reset: the next read hits the FIN, never
    // another frame.
    assert_stream_finished(&mut recv).await?;
    // The serve task meters a stream's end only after the serve future returns:
    // after the FIN, and on this path after it cancels the local pull leg and
    // joins its thread. Wait for the end to be attributed.
    support::assert_inbound_failures_attributed(&metrics, 1).await?;
    anyhow::ensure!(
        counter(
            &metrics,
            "decdn_serve_stream_midstream_pool_exhausted_total"
        )? == 1,
        "the mid-stream stop must be counted"
    );
    anyhow::ensure!(
        counter(&metrics, "decdn_serve_stream_midstream_pool_closed_total")? == 0,
        "a drained pool is not counted as a closed one"
    );
    // The own-origin spine served the miss: its tier counter fired once.
    anyhow::ensure!(
        counter(&metrics, "decdn_local_outboard_serves_total")? == 1,
        "the miss must route through the own-origin spine"
    );

    conn.close(0u32.into(), b"done");
    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// One lane for `signer` on the harness pool, funded far past any test stream.
fn closing_pool_store(signer: &PrivateKeySigner) -> anyhow::Result<Arc<dyn PoolStateStore>> {
    let store = Arc::new(MemoryPoolStateStore::new());
    store.record(&LaneState::hydrate(
        pool_id(),
        signer.address(),
        operator_addr(),
        U256::from(10_000_000u64),
        u64::MAX,
        U256::ZERO,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    ))?;
    Ok(store)
}

/// A funded pool's `remaining` for the pool-close tests: above the floor `M`
/// with floors to spare, so only the close can stop the stream.
fn closing_pool_remaining() -> U256 {
    U256::from(HARNESS_CHUNK_COST).saturating_add(U256::from(10_000u64))
}

/// A paid stream for `hash` (a blob in `cache`) on `view`, admitted at its
/// first proof while the pool reads open. Once the frames that proof bought
/// arrive, the test calls `close` and pays interval 1. The re-check before the
/// next frame (ZERO interval) finds the pool closed and stops the stream
/// in-band with `PoolExhausted`, counted as a pool close, not a drain. A view
/// that already reads the pool closed at the first re-check stops the stream
/// before its first frame. Returns the server's metrics.
async fn closed_pool_stops_the_stream(
    cache: CacheEngine,
    hash: decdn_cache::Hash,
    signer: Arc<PrivateKeySigner>,
    view: Arc<dyn decdn_node::pool_view::PoolView>,
    close: impl FnOnce(),
) -> anyhow::Result<Arc<Metrics>> {
    closed_pool_stops_the_stream_after(cache, hash, signer, view, close, HARNESS_INTERVAL_BYTES)
        .await
}

/// [`closed_pool_stops_the_stream`] with the payer's one voucher paying
/// `paid_bytes` cumulative. Below [`HARNESS_INTERVAL_BYTES`] the voucher pays a
/// sliver of interval 1 and the payer holds the rest, so the stop comes from the
/// re-check between proofs, before the node waits for the next proof.
async fn closed_pool_stops_the_stream_after(
    cache: CacheEngine,
    hash: decdn_cache::Hash,
    signer: Arc<PrivateKeySigner>,
    view: Arc<dyn decdn_node::pool_view::PoolView>,
    close: impl FnOnce(),
    paid_bytes: u64,
) -> anyhow::Result<Arc<Metrics>> {
    let store = closing_pool_store(&signer)?;
    let m = U256::from(HARNESS_CHUNK_COST);
    let (target, server_ep, server_task, metrics) =
        spawn_handler_server_with_pool_view(cache, store, view, Duration::ZERO, m).await?;

    let client_sk = fresh_key();
    let client_node_id = B256::from(*client_sk.public().as_bytes());
    let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;
    let conn = client_ep
        .connect(target, ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let ext = binding_ext(&signer, client_node_id)?;

    // The first proof admits the stream while the pool reads open. The pool
    // then closes, and the re-check before the next frame stops the stream.
    let (mut send, mut recv) = open_paid_stream(&conn, *hash.as_bytes(), Some(&ext)).await?;
    pay_cumulative(&mut send, &signer, ADMIT_PAY_BYTES).await?;
    let mut close = Some(close);
    let mut received: u64 = 0;
    let stop = loop {
        match tokio::time::timeout(Duration::from_secs(10), read_client_msg(&mut recv)).await?? {
            ClientMessage::ChunkData(chunk) => {
                received = received.saturating_add(chunk.bytes().len() as u64);
                if received >= ADMIT_PAY_BYTES
                    && let Some(close) = close.take()
                {
                    close();
                    // The re-check may stop the stream before the voucher
                    // lands. The node then stops reading, so a failed write
                    // here is that stop, read below.
                    let _ = pay_cumulative(
                        &mut send,
                        &signer,
                        ADMIT_PAY_BYTES.saturating_add(paid_bytes),
                    )
                    .await;
                }
            }
            other => break other,
        }
    };
    match stop {
        ClientMessage::StreamError(decdn_protocol::client::StreamError::VoucherRejected {
            reason,
            bundle,
        }) => {
            anyhow::ensure!(
                reason == VoucherRejectReason::PoolExhausted,
                "expected PoolExhausted, got {reason:?}"
            );
            anyhow::ensure!(bundle.is_none(), "PoolExhausted attaches no bundle");
        }
        other => anyhow::bail!("expected VoucherRejected {{ PoolExhausted }}, got {other:?}"),
    }

    // Clean in-band stop, not a QUIC reset: the next read hits the FIN.
    assert_stream_finished(&mut recv).await?;
    support::assert_inbound_failures_attributed(&metrics, 1).await?;
    anyhow::ensure!(
        counter(&metrics, "decdn_serve_stream_midstream_pool_closed_total")? == 1,
        "the stop must count as a pool close"
    );
    anyhow::ensure!(
        counter(
            &metrics,
            "decdn_serve_stream_midstream_pool_exhausted_total"
        )? == 0,
        "a closed pool is not counted as a drained one"
    );

    conn.close(0u32.into(), b"done");
    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(metrics)
}

/// The view no longer holds the pool mid-stream ([`ForgottenPoolView`]): the
/// pool closed under the stream.
fn forgotten_pool_view() -> Arc<dyn decdn_node::pool_view::PoolView> {
    Arc::new(ForgottenPoolView {
        owner: operator_addr(),
        remaining: closing_pool_remaining(),
        signer_spent: None,
    })
}

/// A [`ClosesMidStreamPoolView`] whose dispute deadline is far off, and the
/// flag that closes it.
fn closing_pool_view() -> (
    Arc<dyn decdn_node::pool_view::PoolView>,
    Arc<std::sync::atomic::AtomicBool>,
) {
    let closing = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let view = Arc::new(ClosesMidStreamPoolView {
        owner: operator_addr(),
        remaining: closing_pool_remaining(),
        deadline: u64::MAX,
        closing: Arc::clone(&closing),
    });
    (view, closing)
}

/// Assert the serve-miss stream ran through the own-origin spine.
fn assert_own_origin_spine(metrics: &Metrics) -> anyhow::Result<()> {
    anyhow::ensure!(
        counter(metrics, "decdn_local_outboard_serves_total")? == 1,
        "the miss must route through the own-origin spine"
    );
    Ok(())
}

/// Assert the node served `payload` from a cold cache by reading its own
/// origin once through the own-origin spine: the outboard and every data byte.
fn assert_one_own_origin_read(cache_metrics: &CacheMetrics, payload: &[u8]) -> anyhow::Result<()> {
    let want = support::own_origin_egress(payload)?;
    anyhow::ensure!(
        cache_metrics.pull_through_bytes.get() == want,
        "expected one own-origin read of {want} bytes, got {}",
        cache_metrics.pull_through_bytes.get()
    );
    Ok(())
}

/// A pool that closes under a live cache-hit stream: the `deliver` loop stops
/// it at the next re-check.
#[tokio::test(flavor = "multi_thread")]
async fn forgotten_pool_stops_a_cache_hit_stream() -> anyhow::Result<()> {
    // 16 MiB = 16 intervals, so the re-check runs at a boundary where the
    // stream is not yet `done`.
    let payload = vec![0xC5u8; 16 * 1024 * 1024];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let signer = Arc::new(PrivateKeySigner::random());
    closed_pool_stops_the_stream(cache, hash, signer, forgotten_pool_view(), || {}).await?;
    Ok(())
}

/// A forgotten pool's signer reads `spent = 0` in the production projection, so
/// the signer re-check alone sees full headroom and keeps serving. The pool
/// re-check runs first and stops the stream as a pool close.
#[tokio::test(flavor = "multi_thread")]
async fn forgotten_signer_stops_a_cache_hit_stream_as_pool_closed() -> anyhow::Result<()> {
    let payload = vec![0xCAu8; 16 * 1024 * 1024];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let signer = Arc::new(PrivateKeySigner::random());
    let view = Arc::new(ForgottenPoolView {
        owner: operator_addr(),
        remaining: closing_pool_remaining(),
        signer_spent: Some(0),
    });
    let metrics = closed_pool_stops_the_stream(cache, hash, signer, view, || {}).await?;
    anyhow::ensure!(
        counter(
            &metrics,
            "decdn_serve_stream_midstream_signer_cap_exhausted_total"
        )? == 0,
        "a forgotten signer is not counted as a drained signer cap"
    );
    Ok(())
}

/// A pool that closes under a live serve-miss stream: the own-origin `serve_leg`
/// loop stops it at the next re-check.
#[tokio::test(flavor = "multi_thread")]
async fn forgotten_pool_stops_a_serve_miss_stream() -> anyhow::Result<()> {
    let payload = vec![0xC6u8; 16 * 1024 * 1024];
    let (cache, hash, _cache_metrics, _origin_tmp, _cache_tmp) =
        empty_cache_with_fs_origin(&payload).await?;
    let signer = Arc::new(PrivateKeySigner::random());
    let metrics =
        closed_pool_stops_the_stream(cache, hash, signer, forgotten_pool_view(), || {}).await?;
    assert_own_origin_spine(&metrics)
}

/// The owner calls `closePool` under a live cache-hit stream: the `deliver`
/// loop stops the stream at the next re-check, although the dispute deadline
/// is far off and the pool's `remaining` still funds it.
#[tokio::test(flavor = "multi_thread")]
async fn closing_pool_stops_a_cache_hit_stream() -> anyhow::Result<()> {
    let payload = vec![0xC7u8; 16 * 1024 * 1024];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let signer = Arc::new(PrivateKeySigner::random());
    let (view, closing) = closing_pool_view();
    closed_pool_stops_the_stream(cache, hash, signer, view, || {
        closing.store(true, std::sync::atomic::Ordering::Relaxed);
    })
    .await?;
    Ok(())
}

/// The serve-miss twin of [`closing_pool_stops_a_cache_hit_stream`]: the
/// own-origin `serve_leg` loop stops the stream.
#[tokio::test(flavor = "multi_thread")]
async fn closing_pool_stops_a_serve_miss_stream() -> anyhow::Result<()> {
    let payload = vec![0xC8u8; 16 * 1024 * 1024];
    let (cache, hash, _cache_metrics, _origin_tmp, _cache_tmp) =
        empty_cache_with_fs_origin(&payload).await?;
    let signer = Arc::new(PrivateKeySigner::random());
    let (view, closing) = closing_pool_view();
    let metrics = closed_pool_stops_the_stream(cache, hash, signer, view, || {
        closing.store(true, std::sync::atomic::Ordering::Relaxed);
    })
    .await?;
    assert_own_origin_spine(&metrics)
}

/// A slow payer pays a sliver of the owed chunk after the pool turns
/// `Closing`, and holds the rest. The `deliver` loop stops the stream between
/// proofs. It does not wait for the payer to settle the chunk.
#[tokio::test(flavor = "multi_thread")]
async fn closing_pool_stops_a_slow_payers_cache_hit_batch_between_proofs() -> anyhow::Result<()> {
    let payload = vec![0xCBu8; 16 * 1024 * 1024];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let signer = Arc::new(PrivateKeySigner::random());
    let (view, closing) = closing_pool_view();
    let close = || closing.store(true, std::sync::atomic::Ordering::Relaxed);
    closed_pool_stops_the_stream_after(cache, hash, signer, view, close, SLIVER_BYTES).await?;
    Ok(())
}

/// The serve-miss twin of
/// [`closing_pool_stops_a_slow_payers_cache_hit_batch_between_proofs`]: the
/// own-origin `serve_leg` loop stops the stream between proofs.
#[tokio::test(flavor = "multi_thread")]
async fn closing_pool_stops_a_slow_payers_serve_miss_batch_between_proofs() -> anyhow::Result<()> {
    let payload = vec![0xCCu8; 16 * 1024 * 1024];
    let (cache, hash, _cache_metrics, _origin_tmp, _cache_tmp) =
        empty_cache_with_fs_origin(&payload).await?;
    let signer = Arc::new(PrivateKeySigner::random());
    let (view, closing) = closing_pool_view();
    let close = || closing.store(true, std::sync::atomic::Ordering::Relaxed);
    let metrics =
        closed_pool_stops_the_stream_after(cache, hash, signer, view, close, SLIVER_BYTES).await?;
    assert_own_origin_spine(&metrics)
}

/// #2664: a mid-stream `PoolExhausted` follows proofs the node accepted, and
/// the real client keeps its last proof on it
/// (`VoucherRejectReason::refuses_proof`, #2662). The node writes the reason
/// from its mid-stream solvency re-check, which runs only at a voucher boundary
/// where it collected a proof.
///
/// The pool drains as soon as the client has paid a voucher, and it drains to
/// zero with `M = 0`, so the next re-check (ZERO interval) stops the stream.
/// The client's ledger must cover the lane the node holds. Once the pool reads
/// funded again, a resumed fetch on the same ledger completes with no rebase
/// heal. A client that dropped that last proof would sit one `chunk_price`
/// below the node and draw `AmountRegression` (#2662).
#[tokio::test(flavor = "multi_thread")]
async fn a_mid_stream_pool_exhausted_keeps_the_proofs_the_node_accepted() -> anyhow::Result<()> {
    // 16 MiB = 16 intervals, so the boundary after the drain is `!done`.
    let payload: Vec<u8> = (0..16 * 1024 * 1024u32).map(|i| (i % 239) as u8).collect();
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let (store, signer, deposit) = seeded_store()?;
    let drained = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (target, server_ep, server_task, metrics) = spawn_handler_server_with_draining_pool(
        cache,
        Arc::clone(&store),
        deposit,
        U256::ZERO,
        Arc::clone(&drained),
        Duration::ZERO,
        U256::ZERO,
    )
    .await?;
    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let sd = stream_domain();
    let deadlines = PullDeadlines::whole_transfer(Duration::from_secs(15));
    let ctx = pool_context(&client_ep, Arc::clone(&signer), deposit);
    let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
    let fetch = |ts: u64| {
        stream_fetch_shared(
            &client_ep,
            target.clone(),
            &ctx,
            &ledger,
            &sd,
            *hash.as_bytes(),
            0,
            ts,
            deadlines,
            0,
            0,
        )
    };

    // Drain the pool once the client has paid two intervals. The node delivers
    // interval 2 only after it credits interval 1, so it holds a claim when the
    // next re-check stops the stream. An earlier drain can land between the
    // epoch's root voucher and its first reveal, and the re-check between
    // proofs then stops the stream before the node holds any claim.
    let drain = tokio::spawn({
        let ledger = Arc::clone(&ledger);
        let drained = Arc::clone(&drained);
        async move {
            while ledger.committed().bytes < U256::from(2 * HARNESS_INTERVAL_BYTES) {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            drained.store(true, std::sync::atomic::Ordering::Relaxed);
        }
    });
    let err = fetch(now_us())
        .await
        .err()
        .ok_or_else(|| anyhow::anyhow!("the drained pool must stop the fetch"))?;
    drain.abort();
    let rejected = err
        .downcast_ref::<UpstreamVoucherRejected>()
        .ok_or_else(|| anyhow::anyhow!("expected UpstreamVoucherRejected, got: {err:?}"))?;
    anyhow::ensure!(
        rejected.reason == VoucherRejectReason::PoolExhausted,
        "expected PoolExhausted, got {:?}",
        rejected.reason
    );
    // The node records the stop after the stream ends, which can be after the
    // client reads the frame.
    support::assert_inbound_failures_attributed(&metrics, 1).await?;
    anyhow::ensure!(
        counter(
            &metrics,
            "decdn_serve_stream_midstream_pool_exhausted_total"
        )? == 1,
        "the mid-stream re-check stopped the stream"
    );
    let node_claim = store
        .load_all()?
        .first()
        .map(LaneState::owed)
        .ok_or_else(|| anyhow::anyhow!("no persisted lane"))?;
    anyhow::ensure!(
        !node_claim.is_zero(),
        "the node accepted a proof before the stop"
    );
    let kept = ledger.committed().amount;
    anyhow::ensure!(
        kept >= node_claim,
        "the client keeps every proof the node accepted: ledger {kept} vs node claim \
         {node_claim}"
    );

    // Funded again: the resumed fetch continues the lane where the node left
    // it. A heal would need a rejected voucher first: a rebase moves the
    // generation, and a reseed does not.
    drained.store(false, std::sync::atomic::Ordering::Relaxed);
    let generation = ledger.generation();
    let rejected_before = counter(&metrics, "decdn_serve_stream_voucher_rejected_total")?;
    let got = fetch(now_us())
        .await
        .map_err(|e| anyhow::anyhow!("resumed fetch: {e:#}"))?;
    anyhow::ensure!(got.as_ref() == payload.as_slice(), "resumed bytes match");
    anyhow::ensure!(
        ledger.generation() == generation,
        "the resumed fetch needs no rebase: generation {generation} -> {}",
        ledger.generation()
    );
    anyhow::ensure!(
        counter(&metrics, "decdn_serve_stream_voucher_rejected_total")? == rejected_before,
        "the resumed fetch draws no voucher rejection, so no reseed either"
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// A [`PoolView`](decdn_node::pool_view::PoolView) that admits on a funded
/// `status` while its `cached_status` reads `remaining = 0` until the test clears
/// `drained`, after `funded_reads` funded reads. Only the mid-stream re-check
/// reads `cached_status`, and with a ZERO re-check interval it runs before each
/// proof the node reads. One funded read lets the node read the epoch's root
/// voucher, so the stream stops between it and the reveal that pays chunk 1.
#[derive(Debug)]
struct CachedDrainPoolView {
    deposit: U256,
    drained: Arc<std::sync::atomic::AtomicBool>,
    funded_reads: std::sync::atomic::AtomicU64,
}

#[async_trait]
impl decdn_node::pool_view::PoolView for CachedDrainPoolView {
    async fn status(
        &self,
        _pool_id: B256,
        _priority: decdn_node::pool_view::ReadPriority,
    ) -> Option<decdn_node::pool_view::PoolStatus> {
        Some(decdn_node::pool_view::PoolStatus {
            owner: operator_addr(),
            remaining: self.deposit,
            lifecycle: decdn_node::pool_view::Lifecycle::Open,
        })
    }

    async fn cached_status(&self, pool_id: B256) -> Option<decdn_node::pool_view::PoolStatus> {
        let mut status = self
            .status(pool_id, decdn_node::pool_view::ReadPriority::Other)
            .await?;
        let funded_read = self
            .funded_reads
            .try_update(
                std::sync::atomic::Ordering::Relaxed,
                std::sync::atomic::Ordering::Relaxed,
                |n| n.checked_sub(1),
            )
            .is_ok();
        if !funded_read && self.drained.load(std::sync::atomic::Ordering::Relaxed) {
            status.remaining = U256::ZERO;
        }
        Some(status)
    }
}

/// A mid-stream `PoolExhausted` between the epoch's root voucher and its first
/// reveal: the node took the root voucher, and the client has already sent the
/// reveal. The client keeps the reveal (`VoucherRejectReason::refuses_proof`).
/// The node does not read it before it closes the stream, so its claim trails
/// the client's ledger and never passes it. A resumed fetch on the same ledger
/// folds the unread reveal into its first proof and completes with no rebase
/// and no rejection.
#[tokio::test(flavor = "multi_thread")]
async fn a_pool_exhausted_between_root_voucher_and_reveal_resumes_without_heal()
-> anyhow::Result<()> {
    let payload: Vec<u8> = (0..16 * 1024 * 1024u32).map(|i| (i % 241) as u8).collect();
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let (store, signer, deposit) = seeded_store()?;
    let drained = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let view = Arc::new(CachedDrainPoolView {
        deposit,
        drained: Arc::clone(&drained),
        funded_reads: std::sync::atomic::AtomicU64::new(1),
    });
    let (target, server_ep, server_task, metrics) = spawn_handler_server_with_pool_view(
        cache,
        Arc::clone(&store),
        view,
        Duration::ZERO,
        U256::ZERO,
    )
    .await?;
    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let sd = stream_domain();
    let deadlines = PullDeadlines::whole_transfer(Duration::from_secs(15));
    let ctx = pool_context(&client_ep, Arc::clone(&signer), deposit);
    let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
    let fetch = |ts: u64| {
        stream_fetch_shared(
            &client_ep,
            target.clone(),
            &ctx,
            &ledger,
            &sd,
            *hash.as_bytes(),
            0,
            ts,
            deadlines,
            0,
            0,
        )
    };

    let err = fetch(now_us())
        .await
        .err()
        .ok_or_else(|| anyhow::anyhow!("the drained pool must stop the fetch"))?;
    let rejected = err
        .downcast_ref::<UpstreamVoucherRejected>()
        .ok_or_else(|| anyhow::anyhow!("expected UpstreamVoucherRejected, got: {err:?}"))?;
    anyhow::ensure!(
        rejected.reason == VoucherRejectReason::PoolExhausted,
        "expected PoolExhausted, got {:?}",
        rejected.reason
    );
    support::assert_inbound_failures_attributed(&metrics, 1).await?;
    let node_claim = store
        .load_all()?
        .first()
        .map(LaneState::owed)
        .ok_or_else(|| anyhow::anyhow!("no persisted lane"))?;
    let kept = ledger.committed().amount;
    anyhow::ensure!(
        node_claim <= kept && kept > U256::ZERO,
        "the node's claim never passes the client's ledger: ledger {kept} vs node \
         claim {node_claim}"
    );

    // Funded again: the resumed fetch's first reveal covers the unread one.
    drained.store(false, std::sync::atomic::Ordering::Relaxed);
    let generation = ledger.generation();
    let rejected_before = counter(&metrics, "decdn_serve_stream_voucher_rejected_total")?;
    let got = fetch(now_us())
        .await
        .map_err(|e| anyhow::anyhow!("resumed fetch: {e:#}"))?;
    anyhow::ensure!(got.as_ref() == payload.as_slice(), "resumed bytes match");
    anyhow::ensure!(
        ledger.generation() == generation,
        "the resumed fetch needs no rebase: generation {generation} -> {}",
        ledger.generation()
    );
    anyhow::ensure!(
        counter(&metrics, "decdn_serve_stream_voucher_rejected_total")? == rejected_before,
        "the resumed fetch draws no voucher rejection, so no reseed either"
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// Credit belongs to the stream (ADR 003 § Credit Window). A payer that drops a
/// stream mid-delivery chose to leave: it books no loss, and the stream's held
/// credit leaves the operator's outstanding total. Nothing carries to the next
/// stream on the lane, so that stream pays its own way and completes, with no
/// wait on credit the dropped stream left behind.
#[tokio::test(flavor = "multi_thread")]
async fn a_payer_that_leaves_mid_stream_books_no_loss_and_the_lane_resumes() -> anyhow::Result<()> {
    let payload = vec![0x6Du8; 4 * 1024 * 1024];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let (store, signer, deposit) = seeded_store()?;
    let (target, _server_eth, server_ep, server_task, metrics) =
        spawn_pipelined_server_with_metrics(cache, store).await?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let sd = stream_domain();
    let ctx = pool_context(&client_ep, Arc::clone(&signer), deposit);
    let ledger = Arc::new(PoolLedger::new(Cumulative::default()));

    // Leg 1: pay one window ahead, read ONE frame, and let the node send more of
    // the window into the transport. Dropping the pull then leaves frames in
    // flight and paid credit unread.
    let generous = PullDeadlines::new(Duration::from_secs(10), Duration::from_secs(10), 0)
        .map_err(|e| anyhow::anyhow!("deadlines: {e}"))?;
    let (_header, mut pull) = open_progressive_pull(
        &client_ep,
        target.clone(),
        &ctx,
        Arc::clone(&ledger),
        &sd,
        *hash.as_bytes(),
        decdn_protocol::client::NO_NAMESPACE,
        0,
        now_us(),
        0,
        0,
        generous,
        0,
    )
    .await?;
    let first = pull
        .next_chunk()
        .await?
        .ok_or_else(|| anyhow::anyhow!("stream ended before its first frame"))?;
    // Wait until the node has sent well past the one frame read, so the drop
    // below leaves paid-for frames in flight.
    let read = first.len() as u64;
    let deadline = Instant::now() + Duration::from_secs(10);
    while counter(&metrics, "decdn_bytes_served_total")? < read + 256 * 1024 {
        anyhow::ensure!(
            Instant::now() < deadline,
            "the node never sent ahead of the one frame read"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    anyhow::ensure!(
        ledger.trust().outstanding() > 0,
        "leg 1 must hold paid credit at the node before the drop"
    );
    drop(pull); // the payer leaves
    anyhow::ensure!(
        ledger.trust().lost() == 0,
        "a payer that leaves books no loss, got {}",
        ledger.trust().lost()
    );
    anyhow::ensure!(
        ledger.trust().outstanding() == 0,
        "the dropped stream's held credit leaves the outstanding total, got {}",
        ledger.trust().outstanding()
    );

    // Leg 2 on the same lane pays its own way and completes.
    let got = stream_fetch_shared(
        &client_ep,
        target,
        &ctx,
        &ledger,
        &sd,
        *hash.as_bytes(),
        0,
        now_us(),
        PullDeadlines::whole_transfer(Duration::from_secs(30)),
        0,
        0,
    )
    .await
    .map_err(|e| anyhow::anyhow!("follow-up fetch after the drop: {e:#}"))?;
    anyhow::ensure!(
        got.as_ref() == payload.as_slice(),
        "the follow-up fetch must deliver the whole blob"
    );
    anyhow::ensure!(
        ledger.trust().lost() == 0,
        "nothing on this lane failed delivery, got {}",
        ledger.trust().lost()
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// A payer that disconnects is not a write-off (ADR 003 § Credit Window): when
/// the payer drops a stream having read every frame, nothing is booked lost —
/// the write-off is reserved for a stream the node fails. The resumed fetch on
/// the same lane completes, and the operator's lost count stays at zero.
#[tokio::test(flavor = "multi_thread")]
async fn a_mere_disconnect_is_not_a_write_off() -> anyhow::Result<()> {
    let payload = vec![0x7Au8; 4 * 1024 * 1024];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let (store, signer, deposit) = seeded_store()?;
    let (target, _server_eth, server_ep, server_task) =
        spawn_pipelined_server(cache, store).await?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let sd = stream_domain();
    let ctx = pool_context(&client_ep, Arc::clone(&signer), deposit);
    let ledger = Arc::new(PoolLedger::new(Cumulative::default()));

    // Leg 1: read the whole promised wire, then vanish — no `StreamEnd` read,
    // no clean finish. The payer chose to leave, so the disconnect gives it
    // nothing to write off.
    let deadlines = PullDeadlines::new(Duration::from_secs(10), Duration::from_secs(10), 0)
        .map_err(|e| anyhow::anyhow!("deadlines: {e}"))?;
    let (_header, mut pull) = open_progressive_pull(
        &client_ep,
        target.clone(),
        &ctx,
        Arc::clone(&ledger),
        &sd,
        *hash.as_bytes(),
        decdn_protocol::client::NO_NAMESPACE,
        0,
        now_us(),
        0,
        0,
        deadlines,
        0,
    )
    .await?;
    let expected_wire = pull.expected_wire_bytes();
    let mut got_wire: u64 = 0;
    while got_wire < expected_wire {
        let chunk = pull.next_chunk().await?.ok_or_else(|| {
            anyhow::anyhow!("StreamEnd before the promised wire: {got_wire} of {expected_wire}")
        })?;
        got_wire = got_wire.saturating_add(chunk.len() as u64);
    }
    drop(pull); // the disconnect: the stream is never finished client-side
    anyhow::ensure!(
        ledger.trust().lost() == 0,
        "a mere disconnect must book no loss, got {}",
        ledger.trust().lost()
    );

    // The resumed fetch on the same lane pays and completes.
    let got = stream_fetch_shared(
        &client_ep,
        target,
        &ctx,
        &ledger,
        &sd,
        *hash.as_bytes(),
        0,
        now_us(),
        PullDeadlines::whole_transfer(Duration::from_secs(30)),
        0,
        0,
    )
    .await
    .map_err(|e| anyhow::anyhow!("resumed fetch after the disconnect: {e:#}"))?;
    anyhow::ensure!(
        got.as_ref() == payload.as_slice(),
        "the resumed fetch must deliver the whole blob"
    );
    anyhow::ensure!(
        ledger.trust().lost() == 0,
        "nothing on this lane was lost end to end, got {}",
        ledger.trust().lost()
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// Live handles for the wall-clock recheck-cadence tests, produced by
/// [`setup_recheck_holder_and_driven`].
struct RecheckFixture {
    conn: Connection,
    client_ep: Endpoint,
    server_ep: Endpoint,
    server_task: tokio::task::JoinHandle<()>,
    send_b: SendStream,
    recv_b: RecvStream,
    signer_b: Arc<PrivateKeySigner>,
    drained: Arc<std::sync::atomic::AtomicBool>,
    /// B's whole-blob wire size, which its last voucher pays.
    wire_b: u64,
    /// The wire bytes B's first proof paid for and the node delivered.
    admitted_b: u64,
    /// The cache's directory, held for as long as the node serves from it.
    _cache_tmp: tempfile::TempDir,
}

/// Shared fixture for the wall-clock recheck-cadence tests: one lane B on a pool
/// served by a [`DrainingPoolView`] with the given `recheck_interval` and a
/// nonzero floor `M`. The pool drains to exactly `M`, the ADR 003 stop boundary.
/// B is 16 MiB (16 intervals), so a re-check after its first payment runs with
/// most of the blob still to send.
async fn setup_recheck_holder_and_driven(
    recheck_interval: Duration,
) -> anyhow::Result<RecheckFixture> {
    let payload_b = vec![0xB2u8; 16 * 1024 * 1024];
    let (cache, hash_b, cache_tmp) = cache_with_blob(&payload_b).await?;

    let signer_b = Arc::new(PrivateKeySigner::random());
    let store = Arc::new(MemoryPoolStateStore::new());
    store.record(&LaneState::hydrate(
        pool_id(),
        signer_b.address(),
        operator_addr(),
        U256::from(10_000_000u64),
        u64::MAX,
        U256::ZERO,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    ))?;
    let store_dyn: Arc<dyn PoolStateStore> = store.clone();

    let m = U256::from(HARNESS_CHUNK_COST);
    let drained = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (target, server_ep, server_task, _metrics) = spawn_handler_server_with_draining_pool(
        cache,
        store_dyn,
        m.saturating_add(U256::from(10_000u64)),
        m,
        Arc::clone(&drained),
        recheck_interval,
        m,
    )
    .await?;

    let client_sk = fresh_key();
    let client_node_id = B256::from(*client_sk.public().as_bytes());
    let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;
    let conn = client_ep
        .connect(target, ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let ext_b = binding_ext(&signer_b, client_node_id)?;

    // B: admitted at its first proof against the funded pool. The node sends
    // the frames that proof bought, then waits for B's next voucher.
    let (mut send_b, mut recv_b) =
        open_paid_stream(&conn, *hash_b.as_bytes(), Some(&ext_b)).await?;
    let admitted_b = admit_with_first_frames(&mut send_b, &mut recv_b, &signer_b).await?;
    assert_parked_awaiting_voucher(&mut recv_b).await?;

    Ok(RecheckFixture {
        conn,
        client_ep,
        server_ep,
        server_task,
        send_b,
        recv_b,
        signer_b,
        drained,
        wire_b: support::bao_wire_len_whole(payload_b.len() as u64),
        admitted_b,
        _cache_tmp: cache_tmp,
    })
}

/// Pay a stream to its `StreamEnd` and return the total WIRE bytes it carried
/// (bao content + proof, so `>` the blob's content size), `already` included:
/// the wire bytes its earlier vouchers paid for and the node delivered.
///
/// The node sends only against the stream's credit, so this pays one voucher
/// interval ahead of delivery and tops the credit up each time delivery reaches
/// it. The last voucher pays exactly `total_wire`, so the stream settles to the
/// byte.
async fn pay_and_read_to_end_from(
    send: &mut SendStream,
    recv: &mut RecvStream,
    signer: &PrivateKeySigner,
    total_wire: u64,
    already: u64,
) -> anyhow::Result<u64> {
    let mut received: u64 = already;
    let mut paid = already
        .saturating_add(HARNESS_INTERVAL_BYTES)
        .min(total_wire);
    pay_cumulative(send, signer, paid).await?;
    loop {
        let msg = tokio::time::timeout(Duration::from_secs(10), read_client_msg(recv))
            .await
            .map_err(|_| anyhow::anyhow!("stream stalled after {received} wire bytes"))??;
        match msg {
            ClientMessage::ChunkData(chunk) => {
                received = received.saturating_add(chunk.bytes().len() as u64);
                if received >= paid && paid < total_wire {
                    paid = paid.saturating_add(HARNESS_INTERVAL_BYTES).min(total_wire);
                    pay_cumulative(send, signer, paid).await?;
                }
            }
            ClientMessage::StreamEnd => return Ok(received),
            other => anyhow::bail!("expected ChunkData or StreamEnd while draining, got {other:?}"),
        }
    }
}

/// Wall-clock cadence, suppression half (ADR 003 §Pool solvency): with a re-check
/// interval far longer than the whole stream, the mid-stream re-check never comes
/// due, so a pool that drains mid-flight is NOT caught and B streams to completion.
/// A per-frame check would trip `PoolExhausted` at B's first frame after the drain
/// (that is exactly what [`drained_pool_stops_a_paid_stream`]
/// pins with a ZERO interval), so B reaching `StreamEnd` across its 16 intervals
/// proves the check fires at most once per interval — here zero times.
#[tokio::test(flavor = "multi_thread")]
async fn pool_recheck_gated_by_interval_lets_drained_stream_continue() -> anyhow::Result<()> {
    // Longer than the whole (millisecond-scale) stream, so the re-check is never due.
    let mut fx = setup_recheck_holder_and_driven(Duration::from_secs(30)).await?;

    // Drain: every subsequent `status()` reports exactly `M`.
    fx.drained.store(true, std::sync::atomic::Ordering::Relaxed);

    // Drive B to completion. With a per-frame check the first frame after the
    // drain would trip `PoolExhausted`; the 30 s cadence gate suppresses every
    // check, so B receives the whole blob and ends with a clean `StreamEnd`.
    let received = pay_and_read_to_end_from(
        &mut fx.send_b,
        &mut fx.recv_b,
        &fx.signer_b,
        fx.wire_b,
        fx.admitted_b,
    )
    .await?;
    anyhow::ensure!(
        received >= 16 * 1024 * 1024,
        "expected at least the full 16 MiB blob (wire = content + bao proof), received {received} bytes"
    );

    fx.conn.close(0u32.into(), b"done");
    shutdown([fx.server_task], [&fx.client_ep, &fx.server_ep]).await?;
    Ok(())
}

/// Wall-clock cadence, firing half (ADR 003 §Pool solvency): once the re-check
/// interval has elapsed, the NEXT frame on a drained pool trips `PoolExhausted`.
/// We drain, wait past a short interval while B is parked (the serve loop is
/// blocked in the voucher read, so no check runs during the wait), then pay B's
/// next interval — by which point `last_pool_check.elapsed()` far exceeds the
/// interval, so the re-check runs before the frame and stops the stream in-band.
#[tokio::test(flavor = "multi_thread")]
async fn pool_recheck_fires_after_interval_on_drained_pool() -> anyhow::Result<()> {
    let interval = Duration::from_millis(300);
    let mut fx = setup_recheck_holder_and_driven(interval).await?;

    fx.drained.store(true, std::sync::atomic::Ordering::Relaxed);

    // Sleep past the interval so the next boundary is due. The wait only ever
    // lengthens `elapsed`, so the re-check is guaranteed due regardless of load.
    tokio::time::sleep(interval + Duration::from_millis(200)).await;

    // Pay B's next interval: the server credits it, then runs the now-due
    // re-check before the frame. The pool reads exactly `M`, so B stops in-band.
    pay_cumulative(
        &mut fx.send_b,
        &fx.signer_b,
        fx.admitted_b.saturating_add(HARNESS_INTERVAL_BYTES),
    )
    .await?;

    match tokio::time::timeout(Duration::from_secs(10), read_client_msg(&mut fx.recv_b)).await?? {
        ClientMessage::StreamError(decdn_protocol::client::StreamError::VoucherRejected {
            reason,
            bundle,
        }) => {
            anyhow::ensure!(
                reason == VoucherRejectReason::PoolExhausted,
                "expected PoolExhausted, got {reason:?}"
            );
            anyhow::ensure!(bundle.is_none(), "PoolExhausted attaches no bundle");
        }
        other => anyhow::bail!("expected VoucherRejected {{ PoolExhausted }}, got {other:?}"),
    }

    // Clean in-band stop, not a QUIC reset: the next read hits the FIN.
    assert_stream_finished(&mut fx.recv_b).await?;

    fx.conn.close(0u32.into(), b"done");
    shutdown([fx.server_task], [&fx.client_ep, &fx.server_ep]).await?;
    Ok(())
}

/// Wall-clock cadence, solvent half (ADR 003 §Pool solvency): a re-check that
/// comes due on a still-SOLVENT pool does not stop the stream. With a short
/// interval and no drain, the re-check fires mid-stream, reads `remaining = high`
/// (above `M`), and B streams to a clean `StreamEnd`.
#[tokio::test(flavor = "multi_thread")]
async fn solvent_pool_stream_completes_across_recheck_interval() -> anyhow::Result<()> {
    let interval = Duration::from_millis(300);
    // No drain: `remaining` stays `high` for the whole stream.
    let mut fx = setup_recheck_holder_and_driven(interval).await?;

    // Cross an interval boundary in wall-clock time before the next payment, so at
    // least one re-check is guaranteed due while the pool is solvent.
    tokio::time::sleep(interval + Duration::from_millis(200)).await;

    // The re-check fires mid-stream, reads `remaining = high` (above `M`), and
    // lets B stream to a clean `StreamEnd`.
    let received = pay_and_read_to_end_from(
        &mut fx.send_b,
        &mut fx.recv_b,
        &fx.signer_b,
        fx.wire_b,
        fx.admitted_b,
    )
    .await?;
    anyhow::ensure!(
        received >= 16 * 1024 * 1024,
        "expected at least the full 16 MiB blob (wire = content + bao proof), received {received} bytes"
    );

    fx.conn.close(0u32.into(), b"done");
    shutdown([fx.server_task], [&fx.client_ep, &fx.server_ep]).await?;
    Ok(())
}

/// Seed a fresh in-memory pool store with `n` DISTINCT-signer lanes on the one
/// [`pool_id`], each generously funded on its own capability so the only budget
/// that can bite is the pool-level solvency gate, which prices one chunk per
/// request against `remaining − M`. Returns the store and the signers, one per
/// lane. The pool-admission tests drive each signer as its own lane, so the
/// property under test spans lanes of one pool, never a per-lane limit.
fn store_with_distinct_lanes(
    n: usize,
) -> anyhow::Result<(Arc<MemoryPoolStateStore>, Vec<Arc<PrivateKeySigner>>)> {
    let store = Arc::new(MemoryPoolStateStore::new());
    let mut signers = Vec::with_capacity(n);
    for _ in 0..n {
        let signer = Arc::new(PrivateKeySigner::random());
        store.record(&fresh_lane(signer.address(), U256::from(10_000_000u64)))?;
        signers.push(signer);
    }
    Ok((store, signers))
}

/// A topped-up (high-`remaining`) pool serves many concurrent distinct lanes with
/// NO refusal. `open_paid_stream` bails on any non-`ok` `StreamResponse`, so all
/// six opens succeeding IS the "no refusal" assertion; paying and reading an
/// interval on each proves each was really served, not merely admitted.
#[tokio::test(flavor = "multi_thread")]
async fn topped_up_pool_serves_many_lanes() -> anyhow::Result<()> {
    let payload = vec![0x7Cu8; 6 * 1024 * 1024];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;

    let lanes = 6usize;
    let remaining = U256::from(10_000_000u64);
    let (store, signers) = store_with_distinct_lanes(lanes)?;
    let store_dyn: Arc<dyn PoolStateStore> = store.clone();

    let (target, _server_eth, server_ep, server_task, _metrics) =
        spawn_handler_server_with_pool(cache, store_dyn, remaining).await?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let client_node_id = B256::from(*client_ep.id().as_bytes());
    let conn = client_ep
        .connect(target, ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;

    let mut held = Vec::new();
    for (i, signer) in signers.iter().enumerate() {
        let ext = binding_ext(signer, client_node_id)?;
        // `open_paid_stream` bails if the server refuses (`!ok`), so reaching the
        // read proves lane `i` was admitted against the topped-up budget.
        let (send, mut recv) = open_paid_stream(&conn, *hash.as_bytes(), Some(&ext))
            .await
            .map_err(|e| anyhow::anyhow!("lane {i} must be admitted on a topped-up pool: {e}"))?;
        let mut send = send;
        pay_cumulative(&mut send, signer, HARNESS_INTERVAL_BYTES).await?;
        read_exact_chunks(&mut recv, HARNESS_INTERVAL_BYTES).await?;
        held.push((send, recv));
    }
    anyhow::ensure!(
        held.len() == lanes,
        "every one of the {lanes} distinct lanes must be served on a topped-up pool, served {}",
        held.len()
    );

    drop(held);
    conn.close(0u32.into(), b"done");
    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// True if `encoded` (`OpenMetrics` text from `Metrics::encode`) contains `line`
/// as a full line — mirrors the `has_metric_line` helper in `metrics.rs` so the
/// reject counters are asserted on an exact `name value` match, not a substring.
fn metric_line_present(encoded: &str, line: &str) -> bool {
    encoded.lines().any(|l| l == line)
}

/// Minimal raw client for the binding paths the honest `stream_fetch` requester
/// never drives (it always sends `ext = None`): open one bidi stream, send a
/// `StreamRequest` plus the given `ext`, and return the first decoded reply.
/// Errors if the server reset/closed the stream before a frame arrived — which
/// is exactly how a binding-verification failure surfaces to the peer.
async fn raw_request(
    client_ep: &Endpoint,
    target: EndpointAddr,
    req: &StreamRequest,
    ext: Option<&StreamRequestExt>,
) -> anyhow::Result<(ClientMessage, decdn_protocol::StreamResponseExt)> {
    let conn = client_ep
        .connect(target, ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let (mut send, mut recv) = conn
        .open_bi()
        .await
        .map_err(|e| anyhow::anyhow!("open_bi: {e}"))?;
    let payload = encode_stream_request(req, ext)?;
    write_frame(&mut send, &payload)
        .await
        .map_err(|e| anyhow::anyhow!("write: {e}"))?;
    let frame = read_frame(&mut recv, decdn_protocol::MAX_CHUNK_FRAME)
        .await
        .map_err(|e| anyhow::anyhow!("read frame (stream reset?): {e}"))?;
    let (msg, rest) =
        decode_message::<ClientMessage>(&frame).map_err(|e| anyhow::anyhow!("decode: {e}"))?;
    // Only a StreamResponse carries a trailing extension; anything else leaves an
    // empty remainder, which reads back as the default.
    let ext = decdn_protocol::parse_stream_response_ext(rest)
        .map_err(|e| anyhow::anyhow!("decode response ext: {e}"))?;
    Ok((msg, ext))
}

/// [`raw_request`] for an open the node answers before admission: it expects
/// `ok: true`, sends the stream's first proof (a voucher `signer` signs), and
/// returns the refusal class the node's admission writes as a `StreamError`
/// before any `ChunkData`. The node finishes the stream cleanly after it.
async fn raw_request_refused_at_first_proof(
    client_ep: &Endpoint,
    target: EndpointAddr,
    req: &StreamRequest,
    ext: Option<&StreamRequestExt>,
    signer: &PrivateKeySigner,
) -> anyhow::Result<StreamError> {
    let conn = client_ep
        .connect(target, ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let refused = request_refused_at_first_proof(&conn, req, ext, signer).await;
    conn.close(0u32.into(), b"done");
    refused
}

/// [`raw_request_refused_at_first_proof`] on an open connection.
async fn request_refused_at_first_proof(
    conn: &Connection,
    req: &StreamRequest,
    ext: Option<&StreamRequestExt>,
    signer: &PrivateKeySigner,
) -> anyhow::Result<StreamError> {
    let (mut send, mut recv) = conn
        .open_bi()
        .await
        .map_err(|e| anyhow::anyhow!("open_bi: {e}"))?;
    let payload = encode_stream_request(req, ext)?;
    write_frame(&mut send, &payload)
        .await
        .map_err(|e| anyhow::anyhow!("write request: {e}"))?;
    let (resp, resp_ext) = read_stream_response(&mut recv).await?;
    anyhow::ensure!(
        resp.body.ok,
        "the open must answer before admission, got {:?}",
        resp_ext.error()
    );
    pay_cumulative(&mut send, signer, ADMIT_PAY_BYTES).await?;
    let refusal = match tokio::time::timeout(Duration::from_secs(10), read_client_msg(&mut recv))
        .await??
    {
        ClientMessage::StreamError(StreamError::VoucherRejected { reason, .. }) => {
            anyhow::bail!("admission refuses with a class, not VoucherRejected({reason:?})")
        }
        ClientMessage::StreamError(class) => class,
        other => anyhow::bail!("expected the admission refusal before any frame, got {other:?}"),
    };
    assert_stream_finished(&mut recv).await?;
    Ok(refusal)
}

/// Sign a `BindNodeId(client_node_id)` under the server's binding domain,
/// returning the wire signature bytes.
fn sign_binding_for(signer: &PrivateKeySigner, client_node_id: B256) -> anyhow::Result<Vec<u8>> {
    let hash = binding_signing_hash(client_node_id, &binding_domain());
    Ok(signer.sign_hash_sync(&hash)?.as_bytes().to_vec())
}

/// Buyer-side cap (#1895): the open proves the blob's size, so a stream whose
/// wire runs past the wire of `max_blob_size_bytes` of content from its offset
/// can never complete. The buyer refuses it with `BlobTooLarge` before it pays
/// anything. Here a 64 KiB blob meets a one-group (16 KiB) cap.
#[tokio::test(flavor = "multi_thread")]
async fn buyer_refuses_an_oversized_small_blob_without_paying() -> anyhow::Result<()> {
    let payload = vec![0x5Au8; 64 * 1024];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let (store, signer, deposit) = seeded_store()?;
    // The server has no size ceiling — it honestly serves all 64 KiB; the
    // ceiling under test is the buyer's `max_blob_size_bytes`.
    let (target, _server_eth, server_ep, server_task) =
        spawn_handler_server(cache, store, RATE_PER_MB, 16).await?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let ctx = pool_context(&client_ep, signer, deposit);
    let mut progress = VoucherProgress::default();
    // Buyer cap of one 16 KiB group < the 64 KiB size the open proves → the
    // buyer refuses at the open.
    let err = stream_fetch_tracked(
        &client_ep,
        target,
        &ctx,
        &stream_domain(),
        *hash.as_bytes(),
        decdn_protocol::client::NO_NAMESPACE,
        0,
        now_us(),
        PullDeadlines::whole_transfer(Duration::from_secs(10)),
        16 * 1024,
        0,
        &mut progress,
    )
    .await
    .err()
    .ok_or_else(|| anyhow::anyhow!("a proven size over the ceiling must abort the fetch"))?;
    anyhow::ensure!(
        err.to_string().contains("BlobTooLarge"),
        "error should surface the buyer-side BlobTooLarge ceiling: {err}"
    );
    // The size is proven at the open, so the refusal comes before any payment.
    anyhow::ensure!(
        progress.advanced().is_none(),
        "an oversized blob is refused before the first voucher: {:?}",
        progress.advanced()
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// Buyer-side RATE gate (#1375): the rate analogue of
/// `buyer_refuses_an_oversized_small_blob_without_paying`.
/// The server quotes `RATE_PER_MB` in a valid, signed `ok == true` `StreamResponse`, but the
/// buyer's ceiling is below it. The buyer must refuse BEFORE paying a single voucher, with a
/// typed `RateAboveCeiling` that names the quote and the ceiling.
#[tokio::test(flavor = "multi_thread")]
async fn buyer_rejects_over_ceiling_rate() -> anyhow::Result<()> {
    let payload = vec![0x5Au8; 4096];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let (store, signer, deposit) = seeded_store()?;
    // Server quotes RATE_PER_MB (10); no size ceiling.
    let (target, _server_eth, server_ep, server_task) =
        spawn_handler_server(cache, store, RATE_PER_MB, 16).await?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let ctx = pool_context(&client_ep, signer, deposit);
    let mut progress = VoucherProgress::default();
    // Buyer ceiling below the quoted rate → refuse before the first paid interval.
    let buyer_ceiling = RATE_PER_MB - 1;
    let err = stream_fetch_tracked(
        &client_ep,
        target,
        &ctx,
        &stream_domain(),
        *hash.as_bytes(),
        decdn_protocol::client::NO_NAMESPACE,
        0,
        now_us(),
        PullDeadlines::whole_transfer(Duration::from_secs(10)),
        0,
        buyer_ceiling,
        &mut progress,
    )
    .await
    .err()
    .ok_or_else(|| anyhow::anyhow!("an over-ceiling rate must be refused by the buyer"))?;

    let refused = err
        .downcast_ref::<RateAboveCeiling>()
        .ok_or_else(|| anyhow::anyhow!("must surface a typed RateAboveCeiling, got: {err:#}"))?;
    anyhow::ensure!(
        refused.quoted_rate_per_mb() == RATE_PER_MB
            && refused.ceiling_rate_per_mb() == buyer_ceiling,
        "the error must record the quoted rate {} and the ceiling {}, got {} / {}",
        RATE_PER_MB,
        buyer_ceiling,
        refused.quoted_rate_per_mb(),
        refused.ceiling_rate_per_mb(),
    );
    anyhow::ensure!(
        progress.advanced().is_none(),
        "no voucher may be paid when the buyer refuses the rate up front: {:?}",
        progress.advanced()
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// Boundary of the buyer-side gate (#840): the ceiling is inclusive. A blob
/// whose `total_bytes` exactly equals `max_blob_size_bytes` must be accepted
/// (the gate is `received > ceiling`, strict) — guards against a `>` → `>=`
/// regression that would silently reject every exactly-ceiling-sized blob. The
/// blob spans several chunk groups with a ragged tail, so its wire carries proof
/// parents: a ceiling computed in content bytes instead of wire bytes would trip
/// on the proof and reject it.
#[tokio::test(flavor = "multi_thread")]
async fn buyer_accepts_blob_at_exact_ceiling() -> anyhow::Result<()> {
    let payload = vec![0x5Au8; 3 * 16 * 1024 + 123];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let (store, signer, deposit) = seeded_store()?;
    let (target, _server_eth, server_ep, server_task) =
        spawn_handler_server(cache, store, RATE_PER_MB, 16).await?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let ctx = pool_context(&client_ep, signer, deposit);
    let mut progress = VoucherProgress::default();
    // Buyer ceiling == promised size → accepted, full blob delivered.
    let got = stream_fetch_tracked(
        &client_ep,
        target,
        &ctx,
        &stream_domain(),
        *hash.as_bytes(),
        decdn_protocol::client::NO_NAMESPACE,
        0,
        now_us(),
        PullDeadlines::whole_transfer(Duration::from_secs(10)),
        u64::try_from(payload.len())?,
        0,
        &mut progress,
    )
    .await?;
    anyhow::ensure!(
        got.as_ref() == payload.as_slice(),
        "exact-ceiling blob must deliver intact"
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// Read a paid leg of `wire_len` wire bytes as a verifying decoder does, one
/// bao chunk group at a time and never past the leg's end, until at least
/// `until` wire bytes are read, the leg's wire is all read, or the stream
/// faults. Returns the wire bytes read. The content is honest, so every byte
/// read stands for a verified one: each read reports the bytes before it
/// verified, and the pull pays for them as it would for a decoder's. A
/// decoder asks for no byte past the leg's end, because the node sends its
/// `StreamEnd` only once the closing voucher for the last bytes arrives.
async fn read_groups(
    reader: &mut decdn_client::sink::PullReader,
    wire_len: u64,
    until: u64,
) -> anyhow::Result<u64> {
    use iroh_io::AsyncStreamReader as _;
    let mut read = 0u64;
    while read < until.min(wire_len) {
        let want = (wire_len - read).min(decdn_bao_range::CHUNK_GROUP_BYTES);
        let bytes = reader.read_bytes(usize::try_from(want)?).await?;
        if bytes.is_empty() {
            break;
        }
        read = read.saturating_add(u64::try_from(bytes.len())?);
    }
    Ok(read)
}

/// A pull stopped before its promised end (a steal's split) has paid for the
/// wire bytes its decoder verified and at most one payer window past them, and
/// closes. The lane stays healthy: the next leg on the same ledger opens, draws
/// on the credit the stopped leg left, pays on from there, and completes with no
/// voucher rejection.
#[tokio::test(flavor = "multi_thread")]
async fn a_pull_stopped_at_a_split_pays_within_one_window_and_the_lane_pulls_on()
-> anyhow::Result<()> {
    use decdn_client::PeerSource;
    use decdn_client::source::BlobSource as _;

    let payload = vec![0x3Au8; 8 * 1024 * 1024];
    let total = u64::try_from(payload.len())?;
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let (store, signer, deposit) = seeded_store()?;
    let (target, _server_eth, server_ep, server_task) =
        spawn_handler_server(cache, store, RATE_PER_MB, 16).await?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let ctx = pool_context(&client_ep, signer, deposit);
    let ledger = Arc::new(ctx.new_ledger());
    let stream_dom = stream_domain();
    let source = PeerSource::new(
        &client_ep,
        target,
        Arc::new(std::sync::Mutex::new(ctx)),
        Arc::clone(&ledger),
        &stream_dom,
        decdn_protocol::client::NO_NAMESPACE,
        0,
        decdn_client::RateCeiling::new(u64::MAX),
        PullDeadlines::new(Duration::from_secs(10), Duration::from_secs(10), 0)?,
        None,
    );

    // `[0, 4 MiB)`, stopped once about a third of its wire has verified.
    let range = decdn_bao_range::align_range(0, 4 * 1024 * 1024, total)?;
    let (_header, mut reader) = source.open(*hash.as_bytes(), range).await?;
    let wire_len = support::bao_wire_len(total, 0, 4 * 1024 * 1024);
    let verified = read_groups(&mut reader, wire_len, 3 * 512 * 1024).await?;
    anyhow::ensure!(verified >= 3 * 512 * 1024, "the leg ended before the split");
    // Let the node queue the frames the stream's credit covers that the leg has
    // not read yet:
    // the stop reads them, without waiting, for a rejection behind them.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let stopped = source.stop(reader).await?;
    let (stopped_bytes, _) = stopped
        .advanced()
        .ok_or_else(|| anyhow::anyhow!("the stopped leg must have paid"))?;
    // The leg pays ahead of verification by at most the payer's window, which
    // its verified bytes size (ADR 003 § Credit Window).
    let window =
        decdn_client::payer_window::PayAheadPolicy::new().window_bytes(verified, 0, RATE_PER_MB);
    anyhow::ensure!(
        stopped_bytes >= U256::from(verified) && stopped_bytes <= U256::from(verified + window),
        "the stopped leg pays for the {verified} wire bytes it verified and at most one \
         {window}-byte window past them: paid {stopped_bytes}"
    );
    let stopped_wire = ledger.wire_bytes();
    anyhow::ensure!(
        stopped_wire <= wire_len,
        "the stopped leg takes in at most its promised {wire_len} wire bytes: {stopped_wire}"
    );

    // The next leg on the same ledger pays on from the stopped one's
    // watermark and completes.
    let range = decdn_bao_range::align_range(4 * 1024 * 1024, 4 * 1024 * 1024, total)?;
    let (_header, mut reader) = source.open(*hash.as_bytes(), range).await?;
    let wire_len = support::bao_wire_len(total, 4 * 1024 * 1024, 4 * 1024 * 1024);
    let next = read_groups(&mut reader, wire_len, u64::MAX).await?;
    anyhow::ensure!(
        next == wire_len,
        "the next leg delivers its whole wire ({next} of {wire_len})"
    );
    let finished = source.finish(reader).await?;
    let (finished_bytes, _) = finished
        .advanced()
        .ok_or_else(|| anyhow::anyhow!("the next leg must have paid"))?;
    anyhow::ensure!(
        finished_bytes == stopped_bytes + U256::from(next),
        "the next leg pays on from the stopped one: {finished_bytes} of {stopped_bytes} + {next}"
    );
    // The next leg takes in exactly its promised wire. The node sends only what
    // the lane paid for, so every byte the lane took in is paid.
    let wire = ledger.wire_bytes();
    let paid = ledger.paid_bytes();
    anyhow::ensure!(
        wire.checked_sub(stopped_wire) == Some(wire_len),
        "the next leg takes in its {wire_len} wire bytes: {wire} after {stopped_wire}"
    );
    anyhow::ensure!(
        U256::from(wire) <= paid,
        "the lane received more than it paid for: {wire} wire, {paid} paid"
    );

    drop(source);
    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// A steal lowers a leg's end after the leg has read a little. The leg reads
/// up to the split without a stall and pays for at most two chunk groups past
/// it, and the stealer's leg pays for the tail. The two legs together pay for
/// the blob's wire once, plus at most those two groups. The split's wire ends
/// a few KiB past a 1 MiB chunk boundary, so a pull that paid exactly up to it
/// would leave the node less credit than one frame, and both sides would wait.
#[tokio::test(flavor = "multi_thread")]
async fn a_stolen_leg_pays_to_the_split_and_the_stealer_pays_for_the_tail() -> anyhow::Result<()> {
    use std::sync::atomic::{AtomicU64, Ordering};

    use decdn_client::PeerSource;
    use decdn_client::source::BlobSource as _;

    let group = decdn_bao_range::CHUNK_GROUP_BYTES;
    let mib: u64 = 1024 * 1024;
    let payload = vec![0x4Bu8; 8 * 1024 * 1024];
    let total = u64::try_from(payload.len())?;
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let (store, signer, deposit) = seeded_store()?;
    let (target, _server_eth, server_ep, server_task) =
        spawn_handler_server(cache, store, RATE_PER_MB, 16).await?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let ctx = pool_context(&client_ep, signer, deposit);
    let ledger = Arc::new(ctx.new_ledger());
    let stream_dom = stream_domain();
    let source = PeerSource::new(
        &client_ep,
        target,
        Arc::new(std::sync::Mutex::new(ctx)),
        Arc::clone(&ledger),
        &stream_dom,
        decdn_protocol::client::NO_NAMESPACE,
        0,
        decdn_client::RateCeiling::new(u64::MAX),
        PullDeadlines::new(Duration::from_secs(10), Duration::from_secs(10), 0)?,
        None,
    );

    let split = 2 * mib;
    let wire_split = support::bao_wire_len(total, 0, split);
    let past_chunk = wire_split % decdn_protocol::CHUNK_BYTES;
    anyhow::ensure!(
        past_chunk > 0 && past_chunk < group,
        "the split's wire ends {past_chunk} bytes past a chunk boundary"
    );
    let range = decdn_bao_range::align_range(0, 4 * mib, total)?;
    let wire_len = support::bao_wire_len(total, 0, 4 * mib);
    let end = Arc::new(AtomicU64::new(u64::MAX));
    let (header, mut reader) = source.open(*hash.as_bytes(), range.clone()).await?;
    source.stop_at(&mut reader, Arc::clone(&end), &range, header.total_bytes);
    let read = read_groups(&mut reader, wire_len, mib / 4).await?;
    let paid_before = ledger.paid_bytes();
    anyhow::ensure!(
        paid_before < U256::from(wire_split),
        "the leg paid {paid_before} before the steal, past the split's wire {wire_split}"
    );
    end.store(split, Ordering::SeqCst);
    let more = tokio::time::timeout(
        Duration::from_secs(5),
        read_groups(&mut reader, wire_len - read, wire_split - read),
    )
    .await
    .map_err(|_| anyhow::anyhow!("the leg stalled before the split's wire {wire_split}"))??;
    anyhow::ensure!(
        read + more >= wire_split,
        "the leg ended at {}, before {wire_split}",
        read + more
    );
    tokio::time::sleep(Duration::from_millis(200)).await;
    source.stop(reader).await?;
    let paid = ledger.paid_bytes();
    anyhow::ensure!(
        paid <= U256::from(wire_split + 2 * group),
        "the stolen leg pays for at most two groups past the split's wire {wire_split}: {paid}"
    );

    // The stealer's leg takes the tail and pays for it.
    let tail = decdn_bao_range::align_range(split, 2 * mib, total)?;
    let tail_wire = support::bao_wire_len(total, split, 2 * mib);
    let (_header, mut reader) = source.open(*hash.as_bytes(), tail).await?;
    let got = read_groups(&mut reader, tail_wire, u64::MAX).await?;
    anyhow::ensure!(
        got == tail_wire,
        "the stealer's leg reads {got} of {tail_wire}"
    );
    source.finish(reader).await?;
    let paid = ledger.paid_bytes();
    anyhow::ensure!(
        paid <= U256::from(wire_split + tail_wire + 2 * group),
        "the two legs pay for the blob's wire once, plus at most two groups: {paid} for \
         {wire_split} + {tail_wire}"
    );

    drop(source);
    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// The per-stream bound on a GAP-scoped leg (`byte_len > 0`), the shape the
/// gap-driven driver opens through `PeerSource`. One stream carries at most the
/// cap's worth of content from its own offset, so (a) a leg that starts past the
/// cap's offset completes when its own span fits the cap — the cap bounds the
/// bytes held, not the offsets read, and a blob size above the cap never drives
/// a refusal (#1895) — and (b) a leg whose span holds more than the cap is
/// refused with [`BlobTooLarge`] at the open, having paid nothing.
#[tokio::test(flavor = "multi_thread")]
async fn gap_scoped_leg_bounds_its_received_bytes_by_the_cap_from_its_own_offset()
-> anyhow::Result<()> {
    use decdn_client::PeerSource;
    use decdn_client::source::BlobSource as _;

    let payload = vec![0x5Cu8; 4 * 1024 * 1024];
    let total = u64::try_from(payload.len())?;
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let (store, signer, deposit) = seeded_store()?;
    let (target, _server_eth, server_ep, server_task) =
        spawn_handler_server(cache, store, RATE_PER_MB, 16).await?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let ctx = pool_context(&client_ep, signer, deposit);
    let ledger = Arc::new(ctx.new_ledger());
    let mib: u64 = 1024 * 1024;
    let ceiling: u64 = 3 * mib / 2;
    let stream_dom = stream_domain();
    let source = PeerSource::new(
        &client_ep,
        target,
        Arc::new(std::sync::Mutex::new(ctx)),
        Arc::clone(&ledger),
        &stream_dom,
        decdn_protocol::client::NO_NAMESPACE,
        ceiling,
        decdn_client::RateCeiling::new(u64::MAX),
        PullDeadlines::new(Duration::from_secs(10), Duration::from_secs(10), 0)?,
        None,
    );

    // (a) `[2 MiB, 3 MiB)` of a 4 MiB blob under a 1.5 MiB cap: the leg starts
    // past the cap's offset and its span fits the cap, so it completes.
    let range = decdn_bao_range::align_range(2 * mib, mib, total)?;
    let (header, mut reader) = source.open(*hash.as_bytes(), range).await?;
    anyhow::ensure!(
        header.total_bytes == total,
        "the signed claim exceeds the cap by design"
    );
    let expected = support::bao_wire_len(total, 2 * mib, mib);
    let received = read_groups(&mut reader, expected, u64::MAX).await?;
    anyhow::ensure!(
        received == expected,
        "a leg past the cap's offset must deliver its whole wire ({received} of {expected})"
    );
    let paid_first = source.finish(reader).await?;
    let (paid_first, _) = paid_first
        .advanced()
        .ok_or_else(|| anyhow::anyhow!("the completed leg must have paid"))?;

    // (b) `[mib, 4 MiB)`: 3 MiB of content from one stream, twice the cap. The
    // open proves the blob's size, so the leg is refused before it pays.
    let range = decdn_bao_range::align_range(mib, 3 * mib, total)?;
    let err = source
        .open(*hash.as_bytes(), range)
        .await
        .err()
        .ok_or_else(|| anyhow::anyhow!("the crossing leg must be refused"))?;
    anyhow::ensure!(
        err.downcast_ref::<BlobTooLarge>().is_some(),
        "the crossing leg must be refused with BlobTooLarge, got: {err:#}"
    );
    let paid_total = ledger.settlement().bytes;
    anyhow::ensure!(
        paid_total == paid_first,
        "the refused leg paid {} past the first leg's {paid_first}",
        paid_total - paid_first
    );

    drop(source);
    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// Boundary of the buyer-side RATE gate (#1375): inclusive, like the blob-size
/// gate above. A quote EXACTLY equal to the buyer ceiling must be accepted and
/// deliver in full (the gate is `rate_per_mb > ceiling`, strict) — guards against
/// a `>` → `>=` regression that would reject an honest node quoting right at the
/// buyer's ceiling. The sibling of `buyer_accepts_blob_at_exact_ceiling`.
#[tokio::test(flavor = "multi_thread")]
async fn buyer_accepts_rate_at_exact_ceiling() -> anyhow::Result<()> {
    let payload = vec![0x5Au8; 4096];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let (store, signer, deposit) = seeded_store()?;
    // Server quotes RATE_PER_MB; buyer ceiling set to EXACTLY RATE_PER_MB.
    let (target, _server_eth, server_ep, server_task) =
        spawn_handler_server(cache, store, RATE_PER_MB, 16).await?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let ctx = pool_context(&client_ep, signer, deposit);
    let mut progress = VoucherProgress::default();
    let got = stream_fetch_tracked(
        &client_ep,
        target,
        &ctx,
        &stream_domain(),
        *hash.as_bytes(),
        decdn_protocol::client::NO_NAMESPACE,
        0,
        now_us(),
        PullDeadlines::whole_transfer(Duration::from_secs(10)),
        0,
        RATE_PER_MB, // ceiling == quote → accepted
        &mut progress,
    )
    .await?;
    anyhow::ensure!(
        got.as_ref() == payload.as_slice(),
        "a quote exactly at the buyer ceiling must deliver intact"
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// Delivery-progress hook (#1118): `stream_fetch_tracked_with_progress` invokes
/// the callback as verified leaves land with `(content_position, total_bytes)`.
/// The expected total is the blob's content size, fixed once the signed
/// `StreamResponse` arrives; received bytes advance monotonically, and the final
/// observation reaches the full content size — the contract `decdn get`'s
/// progress bar relies on.
#[tokio::test(flavor = "multi_thread")]
async fn progress_callback_reports_monotonic_delivery() -> anyhow::Result<()> {
    // Multi-frame payload (256 KiB) so the callback fires repeatedly
    // and the monotonic-advance assertion has intermediate points to check.
    let payload = vec![0xABu8; 256 * 1024];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let (store, signer, deposit) = seeded_store()?;
    let (target, _server_eth, server_ep, server_task) =
        spawn_handler_server(cache, store, RATE_PER_MB, 16).await?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let ctx = pool_context(&client_ep, signer, deposit);
    let mut progress = VoucherProgress::default();
    // `ProgressCallback` is `'static`, so the closure owns an `Arc` handle to the
    // shared sink rather than borrowing a stack local.
    let observations = Arc::new(std::sync::Mutex::new(Vec::<(u64, u64)>::new()));
    let sink = Arc::clone(&observations);
    let record = move |received: u64, expected: u64| {
        if let Ok(mut v) = sink.lock() {
            v.push((received, expected));
        }
    };
    let got = stream_fetch_tracked_with_progress(
        &client_ep,
        target,
        &ctx,
        &stream_domain(),
        *hash.as_bytes(),
        decdn_protocol::client::NO_NAMESPACE,
        0,
        now_us(),
        PullDeadlines::whole_transfer(Duration::from_secs(10)),
        0, // unlimited buyer blob-size ceiling
        0, // unlimited buyer rate ceiling
        &mut progress,
        Some(&record),
    )
    .await?;
    anyhow::ensure!(
        got.as_ref() == payload.as_slice(),
        "progress-tracked fetch must still deliver the blob intact"
    );

    // Clone the observations out and drop the guard before the cleanup awaits
    // below (clippy `await_holding_lock`).
    let obs: Vec<(u64, u64)> = observations
        .lock()
        .map_err(|_| anyhow::anyhow!("progress mutex poisoned"))?
        .clone();
    anyhow::ensure!(!obs.is_empty(), "progress callback must fire at least once");
    let expected = obs.last().map_or(0, |&(_, e)| e);
    anyhow::ensure!(
        expected == u64::try_from(payload.len())?,
        "expected must be the blob's content size, got {expected}"
    );
    anyhow::ensure!(
        obs.iter().all(|&(_, e)| e == expected),
        "expected total must stay constant across the pull"
    );
    let mut prev = 0u64;
    for &(received, _) in &obs {
        anyhow::ensure!(
            received >= prev,
            "progress must be monotonically non-decreasing ({received} < {prev})"
        );
        anyhow::ensure!(
            received <= expected,
            "progress ({received}) must never exceed the expected total ({expected})"
        );
        prev = received;
    }
    anyhow::ensure!(
        prev == expected,
        "final progress ({prev}) must reach the content size ({expected})"
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// Build a [`DeniedHashes`] from store hashes, the way config resolution would.
fn denied_hashes(hashes: &[Hash]) -> decdn_cache::DeniedHashes {
    decdn_cache::DeniedHashes::new(
        hashes
            .iter()
            .map(|h| decdn_cache::LeafHash::from_bytes(*h.as_bytes()))
            .collect(),
    )
}

/// ADR 011 § Local Denylist: a denied hash is
/// refused even though the node still physically holds the bytes.
///
/// Two properties in one test. `CacheEngine::refuses` makes the blob report
/// absent everywhere (defence in depth — this is what also suppresses an open's
/// `ok` and DHT republish), while the serve gate above the
/// availability check is what turns that into a `Declined` with its own
/// metric rather than a `NotFound`.
///
/// Without a test at this level the whole gate could be deleted and every other
/// test in the suite would stay green — which is exactly what happened.
#[tokio::test(flavor = "multi_thread")]
async fn denylisted_hash_is_refused_even_when_held() -> anyhow::Result<()> {
    let payload = b"content under a local takedown order".to_vec();
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    anyhow::ensure!(cache.has(hash).await?, "held before the takedown");

    // Deliberately NOT evicted — the bytes stay on disk. Denial alone must be
    // enough to stop serving.
    cache.set_denied(&denied_hashes(&[hash]));
    anyhow::ensure!(
        !cache.has(hash).await?,
        "a denied blob must report absent, exactly as an evicted one does — \
         defence in depth behind the serve gate"
    );

    let (store, signer, deposit) = seeded_store()?;
    let (target, _server_eth, server_ep, server_task, metrics) =
        spawn_handler_server_with_metrics(cache, store, RATE_PER_MB, 16).await?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let ctx = pool_context(&client_ep, signer, deposit);
    let err = stream_fetch(
        &client_ep,
        target,
        &ctx,
        &stream_domain(),
        *hash.as_bytes(),
        0,
        now_us(),
        Duration::from_secs(10),
    )
    .await
    .err()
    .ok_or_else(|| anyhow::anyhow!("a denylisted blob must be refused even when held"))?;
    anyhow::ensure!(
        err.to_string().contains("Declined"),
        "error should surface Declined: {err}"
    );
    support::assert_inbound_failures_attributed(&metrics, 1).await?;
    anyhow::ensure!(
        metric_line_present(
            &metrics.encode()?,
            "decdn_serve_stream_rejected_hash_denied_total 1"
        ),
        "the takedown refusal must bump its own reason counter, not the eviction one"
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// A server whose limiter holds a region filter over a database that maps all
/// of `127.0.0.0/8`, the loopback address every test client dials from, to the
/// country `iso` and, when given, the subdivision `subdivision`.
/// Returns the limiter so a test can swap the filter the way a reload does.
async fn spawn_geo_server(
    cache: CacheEngine,
    store: Arc<dyn PoolStateStore>,
    iso: &str,
    subdivision: Option<&str>,
    denied: &[&str],
) -> anyhow::Result<(
    EndpointAddr,
    Arc<PrivateKeySigner>,
    Endpoint,
    tokio::task::JoinHandle<()>,
    Arc<Metrics>,
    Arc<ConnectionLimiter>,
)> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("country.mmdb");
    std::fs::write(
        &path,
        decdn_node::geo_filter::fixture::single_prefix_database(127, iso, subdivision),
    )?;
    let denied: Vec<String> = denied.iter().map(|c| (*c).to_owned()).collect();
    let filter = decdn_node::geo_filter::GeoFilter::open(&path, &denied)?;

    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);
    limiter.set_geo_filter(Some(Arc::new(filter)));
    let handler = build_handler_limited(
        server_id,
        &server_eth,
        &metrics,
        Arc::clone(&limiter),
        cache,
        store,
        RATE_PER_MB,
        16,
    )?;
    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let server_task = spawn_server(server_ep.clone(), handler);
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);
    Ok((target, server_eth, server_ep, server_task, metrics, limiter))
}

/// `security.deny_regions`: a client whose direct IP maps to a listed country
/// is refused `Declined` with its own counter, and a reload that removes the
/// filter lets the same client through.
#[tokio::test(flavor = "multi_thread")]
async fn denied_country_is_refused_until_the_filter_is_removed() -> anyhow::Result<()> {
    let payload = b"content for a client in a denied country".to_vec();
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let (store, signer, deposit) = seeded_store()?;
    let (target, _server_eth, server_ep, server_task, metrics, limiter) =
        spawn_geo_server(cache, store, "KP", None, &["KP"]).await?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let ctx = pool_context(&client_ep, signer, deposit);
    let domain = stream_domain();
    let fetch = || {
        stream_fetch(
            &client_ep,
            target.clone(),
            &ctx,
            &domain,
            *hash.as_bytes(),
            0,
            now_us(),
            Duration::from_secs(10),
        )
    };

    let err = fetch()
        .await
        .err()
        .ok_or_else(|| anyhow::anyhow!("a client in a denied country must be refused"))?;
    anyhow::ensure!(
        err.to_string().contains("Declined"),
        "error should surface Declined: {err}"
    );
    support::assert_inbound_failures_attributed(&metrics, 1).await?;
    anyhow::ensure!(
        metric_line_present(
            &metrics.encode()?,
            "decdn_serve_stream_rejected_region_denied_total 1"
        ),
        "the country refusal must bump its own reason counter"
    );

    limiter.set_geo_filter(None);
    let got = fetch().await?;
    anyhow::ensure!(
        got.as_ref() == payload.as_slice(),
        "with the filter removed the client is served"
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// A client whose country is off the deny list is served.
#[tokio::test(flavor = "multi_thread")]
async fn client_outside_the_denied_countries_is_served() -> anyhow::Result<()> {
    let payload = b"content for a client in an allowed country".to_vec();
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let (store, signer, deposit) = seeded_store()?;
    let (target, _server_eth, server_ep, server_task, metrics, _limiter) =
        spawn_geo_server(cache, store, "DE", None, &["KP", "IR"]).await?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let ctx = pool_context(&client_ep, signer, deposit);
    let got = stream_fetch(
        &client_ep,
        target,
        &ctx,
        &stream_domain(),
        *hash.as_bytes(),
        0,
        now_us(),
        Duration::from_secs(10),
    )
    .await?;
    anyhow::ensure!(got.as_ref() == payload.as_slice(), "payload round-trips");
    anyhow::ensure!(
        metric_line_present(
            &metrics.encode()?,
            "decdn_serve_stream_rejected_region_denied_total 0"
        ),
        "no country refusal for an allowed country"
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// A subdivision entry refuses a client in that subdivision and serves one in
/// another subdivision of the same country.
#[tokio::test(flavor = "multi_thread")]
async fn denied_subdivision_is_refused_and_the_rest_of_the_country_is_served() -> anyhow::Result<()>
{
    let payload = b"content for clients in and around a denied subdivision".to_vec();
    for (subdivision, served) in [("43", false), ("30", true)] {
        let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
        let (store, signer, deposit) = seeded_store()?;
        let (target, _server_eth, server_ep, server_task, metrics, _limiter) =
            spawn_geo_server(cache, store, "UA", Some(subdivision), &["UA-43"]).await?;

        let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
        let ctx = pool_context(&client_ep, signer, deposit);
        let result = stream_fetch(
            &client_ep,
            target,
            &ctx,
            &stream_domain(),
            *hash.as_bytes(),
            0,
            now_us(),
            Duration::from_secs(10),
        )
        .await;
        let refused = u8::from(!served);
        anyhow::ensure!(
            metric_line_present(
                &metrics.encode()?,
                &format!("decdn_serve_stream_rejected_region_denied_total {refused}")
            ),
            "subdivision {subdivision}: refusal count must be {refused}"
        );
        match result {
            Ok(got) => anyhow::ensure!(
                served && got.as_ref() == payload.as_slice(),
                "subdivision {subdivision} must be refused"
            ),
            Err(err) => anyhow::ensure!(
                !served && err.to_string().contains("Declined"),
                "subdivision {subdivision}: unexpected error {err}"
            ),
        }

        shutdown([server_task], [&client_ep, &server_ep]).await?;
    }
    Ok(())
}

/// ADR 011 §`StreamRequest` Response: a regional notice must answer the same
/// wire code as the operator's own denylist entry above.
///
/// A distinct code for either list would tell a client which list a hash is
/// on, and since the regional lists are public on-chain, the local code would
/// be a unique fingerprint for "this operator denied it privately". Precisely
/// the map of an operator's legal exposure the ADR forecloses.
///
/// The metric split is the part that MAY differ, and does: it is the operator's
/// own gauge and no client can read it.
#[tokio::test(flavor = "multi_thread")]
async fn regionally_listed_hash_is_refused_as_declined() -> anyhow::Result<()> {
    let payload = b"content under a regional notice".to_vec();
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;

    // The watcher lists the tag *and* evicts; list only, so the test proves the
    // deny gate is what produced the code rather than the eviction arm below it.
    cache.set_chain_deny_tags([decdn_protocol::deny_tag(hash.as_bytes())].into());
    anyhow::ensure!(!cache.is_denied(hash), "not on the LOCAL list");

    let (store, signer, deposit) = seeded_store()?;
    let (target, _server_eth, server_ep, server_task, metrics) =
        spawn_handler_server_with_metrics(cache, store, RATE_PER_MB, 16).await?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let ctx = pool_context(&client_ep, signer, deposit);
    let err = stream_fetch(
        &client_ep,
        target,
        &ctx,
        &stream_domain(),
        *hash.as_bytes(),
        0,
        now_us(),
        Duration::from_secs(10),
    )
    .await
    .err()
    .ok_or_else(|| anyhow::anyhow!("a regionally listed blob must be refused"))?;
    anyhow::ensure!(
        err.to_string().contains("Declined"),
        "a regional notice must sign Declined: {err}"
    );
    support::assert_inbound_failures_attributed(&metrics, 1).await?;
    let encoded = metrics.encode()?;
    anyhow::ensure!(
        metric_line_present(
            &encoded,
            "decdn_serve_stream_rejected_chain_hash_denied_total 1"
        ),
        "the regional refusal has its own operator-side counter"
    );
    anyhow::ensure!(
        metric_line_present(&encoded, "decdn_serve_stream_rejected_hash_denied_total 0"),
        "...and must not be miscounted as a local denylist hit"
    );
    anyhow::ensure!(
        metric_line_present(&encoded, "decdn_serve_stream_rejected_withdrawn_total 0"),
        "...nor land on the eviction counter, which is now non-takedown evictions only"
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// ADR 011 § Enforcement: an in-flight stream for a listed hash ends at the
/// next chunk boundary.
///
/// The open-time gates cannot cover this: a takedown that lands *after* a stream
/// opens would otherwise let a multi-GB blob run to completion minutes into a
/// one-hour removal order, and the compliance window binds traffic already in
/// flight too.
///
/// The takedown is landed only once a voucher has been accepted, which is what
/// makes this test exercise the mid-stream path rather than racing the open-time
/// gate: a voucher proves the request was already admitted and bytes are
/// flowing. The blob is sized to many chunks so boundaries remain
/// after the flip.
#[tokio::test(flavor = "multi_thread")]
async fn takedown_mid_stream_terminates_the_delivery() -> anyhow::Result<()> {
    // 4 voucher accounting intervals at the fixed `CHUNK_BYTES`.
    let payload = vec![0x5Au8; 16 * 1024 * 1024];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let (store, signer, deposit) = seeded_store()?;
    let deny_cache = cache.clone();
    let (target, _server_eth, server_ep, server_task, metrics) =
        spawn_handler_server_with_metrics(cache, Arc::clone(&store), RATE_PER_MB, 16).await?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let ctx = pool_context(&client_ep, signer, deposit);
    let fetch_ep = client_ep.clone();
    let hash_bytes = *hash.as_bytes();
    let fetch = tokio::spawn(async move {
        stream_fetch(
            &fetch_ep,
            target,
            &ctx,
            &stream_domain(),
            hash_bytes,
            0,
            now_us(),
            Duration::from_secs(30),
        )
        .await
    });

    // Wait for the first accepted PROOF — the store is written on every acceptance,
    // so a non-zero `owed` means delivery is under way.
    //
    // `owed`, not `last_amount`: under `PayWord` the signed cumulative does not
    // move per chunk. A reveal advances the lane's claim without a signature, so
    // `last_amount` would sit at the opening voucher's value until the close —
    // by which point the whole blob is delivered and there is no mid-stream left
    // to interrupt.
    let deadline = Instant::now() + Duration::from_secs(20);
    while !store
        .load_all()?
        .iter()
        .any(|state| state.owed() > U256::ZERO)
    {
        anyhow::ensure!(
            Instant::now() < deadline,
            "no voucher was ever accepted; the test never reached the mid-stream path"
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    deny_cache.set_chain_deny_tags([decdn_protocol::deny_tag(hash.as_bytes())].into());

    let err = fetch
        .await?
        .err()
        .ok_or_else(|| anyhow::anyhow!("delivery must not complete through a takedown"))?;
    // The dispatch sink counts the stop once the serve task returns, which can
    // trail the client seeing the reset.
    support::assert_inbound_failures_attributed(&metrics, 1).await?;
    anyhow::ensure!(
        metric_line_present(
            &metrics.encode()?,
            "decdn_serve_stream_terminated_takedown_total 1"
        ),
        "the cut-off must be metered as an in-flight termination, not a completed \
         delivery ({err})"
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// ADR 005 § Serving rule: a node serves a hash only while it holds a live
/// origin attestation for it, so a delivery stops at the next frame once the
/// attesting origin loses its seat. The seat is dropped only after a voucher
/// was accepted, so the test reaches the per-frame check rather than the
/// open-time gate.
#[tokio::test(flavor = "multi_thread")]
async fn unseating_the_attesting_origin_mid_stream_terminates_the_delivery() -> anyhow::Result<()> {
    use decdn_node::dht::attestation::test_support::{NAMESPACE, ORIGIN, attest, domain};
    use decdn_node::dht::seated_origins::{SeatedOriginSet, SeatedOrigins};

    let payload = vec![0x5Bu8; 16 * 1024 * 1024];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let (store, signer, deposit) = seeded_store()?;
    let seats = Arc::new(SeatedOriginSet::from_seats([(NAMESPACE, ORIGIN.address())]));
    let attestations = Arc::new(decdn_node::attestations::Attestations::in_memory(
        decdn_node::dht::AttestationVerifier::new(
            Arc::clone(&seats) as Arc<dyn SeatedOrigins>,
            decdn_node::dht::attestation::test_support::registered([ORIGIN.address()]),
            domain(),
        ),
        None,
    ));
    anyhow::ensure!(attestations.keep(*hash.as_bytes(), attest(*hash.as_bytes())));

    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let metrics = Arc::new(Metrics::new());
    let handler = build_handler_configured(
        server_id,
        &server_eth,
        &metrics,
        permissive_limiter(&metrics),
        cache,
        Arc::clone(&store),
        RATE_PER_MB,
        |deps| deps.attestations = Some(attestations),
    )?;
    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let server_task = spawn_server(server_ep.clone(), handler);
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let ctx = pool_context(&client_ep, signer, deposit);
    let fetch_ep = client_ep.clone();
    let hash_bytes = *hash.as_bytes();
    let fetch = tokio::spawn(async move {
        stream_fetch(
            &fetch_ep,
            target,
            &ctx,
            &stream_domain(),
            hash_bytes,
            0,
            now_us(),
            Duration::from_secs(30),
        )
        .await
    });

    // A non-zero `owed` means a proof was accepted and delivery is under way.
    let deadline = Instant::now() + Duration::from_secs(20);
    while !store
        .load_all()?
        .iter()
        .any(|state| state.owed() > U256::ZERO)
    {
        anyhow::ensure!(
            Instant::now() < deadline,
            "no voucher was ever accepted; the test never reached the mid-stream path"
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    seats.unseat(NAMESPACE, ORIGIN.address());

    let err = fetch
        .await?
        .err()
        .ok_or_else(|| anyhow::anyhow!("delivery must not complete once its attestation lapses"))?;
    support::assert_inbound_failures_attributed(&metrics, 1).await?;
    anyhow::ensure!(
        metric_line_present(
            &metrics.encode()?,
            "decdn_serve_stream_terminated_unattested_total 1"
        ),
        "the cut-off must be metered as an attestation-lapse termination ({err})"
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// A blob the node withdrew (an operator evict) is refused `Declined` at the
/// open (reason `Withdrawn`), distinct from a never-had-it `NotFound`.
#[tokio::test(flavor = "multi_thread")]
async fn client_withdrawn_blob_is_refused() -> anyhow::Result<()> {
    let payload = b"withdrawn before the open".to_vec();
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    cache.evict(hash).await?; // logically gone: has() now false, is_evicted() true.
    let (store, signer, deposit) = seeded_store()?;
    let (target, _server_eth, server_ep, server_task, metrics) =
        spawn_handler_server_with_metrics(cache, store, RATE_PER_MB, 16).await?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let ctx = pool_context(&client_ep, signer, deposit);
    let err = stream_fetch(
        &client_ep,
        target,
        &ctx,
        &stream_domain(),
        *hash.as_bytes(),
        0,
        now_us(),
        Duration::from_secs(10),
    )
    .await
    .err()
    .ok_or_else(|| anyhow::anyhow!("evicted blob must be refused"))?;
    anyhow::ensure!(
        err.to_string().contains("Declined"),
        "error should surface Declined: {err}"
    );
    support::assert_inbound_failures_attributed(&metrics, 1).await?;
    anyhow::ensure!(
        metric_line_present(
            &metrics.encode()?,
            "decdn_serve_stream_rejected_withdrawn_total 1"
        ),
        "a withdrawn refusal must bump its reason counter (#876)"
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// Client-identity binding gate (ADR 005 §Client identity binding): a binding
/// whose signature recovers a DIFFERENT address than it claims is a client
/// fault — the node resets the stream (no signed response), so the raw read
/// fails. Covers `serve_stream`'s `recovered != claimed` arm.
#[tokio::test(flavor = "multi_thread")]
async fn client_binding_address_mismatch_resets() -> anyhow::Result<()> {
    let payload = b"binding mismatch never delivers".to_vec();
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let (store, _owner, _deposit) = seeded_store()?;
    let (target, _server_eth, server_ep, server_task) =
        spawn_handler_server(cache, store, RATE_PER_MB, 16).await?;

    let client_sk = fresh_key();
    let client_node_id = B256::from(*client_sk.public().as_bytes());
    let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;

    // A valid signature by `attacker`, but the binding CLAIMS `claimed`'s address.
    let attacker = PrivateKeySigner::random();
    let claimed = PrivateKeySigner::random();
    let claimed_addr: [u8; 20] = claimed.address().into();
    let ext = StreamRequestExt {
        binding: Some(ClientBinding {
            ethereum_address: claimed_addr,
            binding_signature: sign_binding_for(&attacker, client_node_id)?,
        }),
        ..Default::default()
    };
    let req = StreamRequest {
        hash: *hash.as_bytes(),
        namespace_id: decdn_protocol::client::NO_NAMESPACE,
        payment_pool: decdn_protocol::PoolAccount::eip155(CHAIN_ID, [0x34; 20]),
        pool_id: pool_id().into(),
        byte_offset: 0,
        byte_len: 0,
        timestamp_us: now_us(),
    };
    let res = raw_request(&client_ep, target, &req, Some(&ext)).await;
    anyhow::ensure!(
        res.is_err(),
        "a binding recovering a different address must reset the stream, got {res:?}"
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// Clock-skew gate (`handlers::timestamp_skew`): a stream request whose
/// `timestamp_us` sits beyond the node's clock-skew bound — in either
/// direction — is a client fault. The node resets the stream with
/// `TIMESTAMP_SKEW` (0x04, ADR 005) and NO signed response (every signed
/// `StreamResponseBody`, refusals included, echoes the requester's timestamp
/// into the EIP-712 signed set, ADR 005 § Signer binding). A fresh-stamped request on the
/// same handler then draws a signed response, pinning the resets to the
/// timestamp alone.
#[tokio::test(flavor = "multi_thread")]
async fn stream_request_with_skewed_timestamp_resets_without_response() -> anyhow::Result<()> {
    let payload = b"skewed timestamps never draw a signed response".to_vec();
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let (store, _owner, _deposit) = seeded_store()?;
    let (target, _server_eth, server_ep, server_task, metrics) =
        spawn_handler_server_with_metrics(cache, store, RATE_PER_MB, 16).await?;
    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;

    let request_at = |timestamp_us| StreamRequest {
        hash: *hash.as_bytes(),
        namespace_id: decdn_protocol::client::NO_NAMESPACE,
        payment_pool: decdn_protocol::PoolAccount::eip155(CHAIN_ID, [0x34; 20]),
        pool_id: pool_id().into(),
        byte_offset: 0,
        byte_len: 0,
        timestamp_us,
    };

    // 5s past the bound on each side: far enough that loopback latency can
    // never carry the request back inside it. Each is computed right before
    // its request is sent.
    let skewed: [fn() -> u64; 2] = [stale_timestamp_us, future_timestamp_us];
    for timestamp_us in skewed {
        expect_skew_reset(
            &client_ep,
            target.clone(),
            &request_at(timestamp_us()),
            None,
        )
        .await?;
    }
    support::assert_inbound_failures_attributed(&metrics, 2).await?;
    anyhow::ensure!(
        metric_line_present(
            &metrics.encode()?,
            "decdn_serve_stream_rejected_timestamp_skew_total 2"
        ),
        "each skew reset must bump its reason counter"
    );

    // Same handler, same blob, fresh timestamp: a signed response arrives, so
    // the resets above can only be the timestamp gate.
    match raw_request(&client_ep, target.clone(), &request_at(now_us()), None).await? {
        (ClientMessage::StreamResponse(resp), _ext) => {
            anyhow::ensure!(
                resp.body.timestamp_us.abs_diff(now_us()) <= MAX_REQUEST_TIMESTAMP_SKEW_US,
                "the signed response echoes a node-clock-consistent timestamp"
            );
        }
        other => anyhow::bail!("expected a StreamResponse, got {other:?}"),
    }

    // A timestamp 25 s old — inside the bound by 5 s of loopback margin — is
    // admitted, and the signed response echoes it verbatim. The bound is
    // inclusive of honest staleness, not just of an exact clock match. That
    // signing never re-checks the bound is pinned by the handler's unit test
    // `sign_response_signs_a_timestamp_far_older_than_the_skew_bound`.
    let near_boundary = now_us().saturating_sub(MAX_REQUEST_TIMESTAMP_SKEW_US - 5_000_000);
    match raw_request(&client_ep, target, &request_at(near_boundary), None).await? {
        (ClientMessage::StreamResponse(resp), _ext) => {
            anyhow::ensure!(
                resp.body.timestamp_us == near_boundary,
                "the signed response echoes the admitted near-boundary timestamp verbatim"
            );
        }
        other => anyhow::bail!("expected a StreamResponse, got {other:?}"),
    }

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// A timestamp 5 s older than the node's clock-skew bound allows.
fn stale_timestamp_us() -> u64 {
    now_us().saturating_sub(MAX_REQUEST_TIMESTAMP_SKEW_US + 5_000_000)
}

/// A timestamp 5 s further ahead than the node's clock-skew bound allows.
fn future_timestamp_us() -> u64 {
    now_us() + MAX_REQUEST_TIMESTAMP_SKEW_US + 5_000_000
}

/// Send `req` on a fresh connection and assert the node resets the stream with
/// `TIMESTAMP_SKEW` and sends no frame first: no signed response, not even a
/// refusal.
async fn expect_skew_reset(
    client_ep: &Endpoint,
    target: EndpointAddr,
    req: &StreamRequest,
    ext: Option<&StreamRequestExt>,
) -> anyhow::Result<()> {
    let conn = client_ep
        .connect(target, ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let (mut send, mut recv) = conn
        .open_bi()
        .await
        .map_err(|e| anyhow::anyhow!("open_bi: {e}"))?;
    let payload = encode_stream_request(req, ext)?;
    write_frame(&mut send, &payload)
        .await
        .map_err(|e| anyhow::anyhow!("write: {e}"))?;
    assert_stream_reset(&mut recv, decdn_protocol::APP_ERR_TIMESTAMP_SKEW).await
}

/// The timestamp gate runs before every signed refusal. A request the node
/// would refuse with a signed `ok: false` — a miss that does not pull through
/// (`NotFound`) or a denylisted hash (`Declined`) — still resets with
/// `TIMESTAMP_SKEW` and no signed body when its timestamp is skewed, because
/// that signed refusal would echo the skewed timestamp. The same request with a
/// fresh timestamp then draws the signed refusal, so the gate, not the refusal,
/// produced the reset.
#[tokio::test(flavor = "multi_thread")]
async fn the_timestamp_gate_precedes_every_signed_refusal() -> anyhow::Result<()> {
    // A miss: a bound client asks, without pull-through, for a hash the node
    // does not hold.
    let (cache, _cache_tmp) = support::empty_cache().await?;
    let absent = Hash::new(b"a blob the node has never held");
    let store: Arc<dyn PoolStateStore> = Arc::new(MemoryPoolStateStore::new());
    let (target, _server_eth, server_ep, server_task, metrics) =
        spawn_handler_server_with_metrics(cache, store, RATE_PER_MB, 16).await?;
    let client_sk = fresh_key();
    let client_node_id = B256::from(*client_sk.public().as_bytes());
    let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;
    let ext = StreamRequestExt {
        ..binding_ext(&PrivateKeySigner::random(), client_node_id)?
    };
    let request_at = |timestamp_us| StreamRequest {
        hash: *absent.as_bytes(),
        namespace_id: decdn_protocol::client::NO_NAMESPACE,
        payment_pool: decdn_protocol::PoolAccount::eip155(CHAIN_ID, [0x34; 20]),
        pool_id: pool_id().into(),
        byte_offset: 0,
        byte_len: 0,
        timestamp_us,
    };
    expect_skew_reset(
        &client_ep,
        target.clone(),
        &request_at(stale_timestamp_us()),
        Some(&ext),
    )
    .await?;
    expect_signed_refusal(
        &client_ep,
        target,
        &request_at(now_us()),
        Some(&ext),
        StreamError::NotFound,
    )
    .await?;
    support::assert_inbound_failures_attributed(&metrics, 2).await?;
    let text = metrics.encode()?;
    anyhow::ensure!(
        metric_line_present(&text, "decdn_serve_stream_rejected_timestamp_skew_total 1")
            && metric_line_present(&text, "decdn_serve_stream_rejected_cache_miss_total 1"),
        "the skewed request counts only as a skew reset, the fresh one as a cache miss"
    );
    shutdown([server_task], [&client_ep, &server_ep]).await?;

    // Denylisted hash: held, but under a local takedown order.
    let payload = b"content under a local takedown order".to_vec();
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    cache.set_denied(&denied_hashes(&[hash]));
    let (store, _owner, _deposit) = seeded_store()?;
    let (target, _server_eth, server_ep, server_task, metrics) =
        spawn_handler_server_with_metrics(cache, store, RATE_PER_MB, 16).await?;
    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let request_at = |timestamp_us| StreamRequest {
        hash: *hash.as_bytes(),
        namespace_id: decdn_protocol::client::NO_NAMESPACE,
        payment_pool: decdn_protocol::PoolAccount::eip155(CHAIN_ID, [0x34; 20]),
        pool_id: pool_id().into(),
        byte_offset: 0,
        byte_len: 0,
        timestamp_us,
    };
    expect_skew_reset(
        &client_ep,
        target.clone(),
        &request_at(future_timestamp_us()),
        None,
    )
    .await?;
    expect_signed_refusal(
        &client_ep,
        target,
        &request_at(now_us()),
        None,
        StreamError::Declined,
    )
    .await?;
    support::assert_inbound_failures_attributed(&metrics, 2).await?;
    let text = metrics.encode()?;
    anyhow::ensure!(
        metric_line_present(&text, "decdn_serve_stream_rejected_timestamp_skew_total 1")
            && metric_line_present(&text, "decdn_serve_stream_rejected_hash_denied_total 1"),
        "the skewed request counts only as a skew reset, the fresh one as a takedown"
    );
    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// The timestamp gate also runs before the stale-chain refusal, which the node
/// signs when it has not read the chain within its grace window. A skewed
/// request resets with `TIMESTAMP_SKEW`; the same request with a fresh
/// timestamp draws the signed `ChainStale` refusal. That refusal goes out as
/// `NotFound`, so the `chain_stale` counter is what names it.
#[tokio::test(flavor = "multi_thread")]
async fn the_timestamp_gate_precedes_the_stale_chain_refusal() -> anyhow::Result<()> {
    let payload = b"a blob behind a stale chain view".to_vec();
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let (store, _owner, _deposit) = seeded_store()?;
    let (target, server_ep, server_task, metrics) =
        spawn_handler_server_with_stale_chain(cache, store).await?;
    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let request_at = |timestamp_us| StreamRequest {
        hash: *hash.as_bytes(),
        namespace_id: decdn_protocol::client::NO_NAMESPACE,
        payment_pool: decdn_protocol::PoolAccount::eip155(CHAIN_ID, [0x34; 20]),
        pool_id: pool_id().into(),
        byte_offset: 0,
        byte_len: 0,
        timestamp_us,
    };
    expect_skew_reset(
        &client_ep,
        target.clone(),
        &request_at(stale_timestamp_us()),
        None,
    )
    .await?;
    expect_signed_refusal(
        &client_ep,
        target,
        &request_at(now_us()),
        None,
        StreamError::NotFound,
    )
    .await?;
    support::assert_inbound_failures_attributed(&metrics, 2).await?;
    let text = metrics.encode()?;
    anyhow::ensure!(
        metric_line_present(&text, "decdn_serve_stream_rejected_timestamp_skew_total 1")
            && metric_line_present(&text, "decdn_serve_stream_rejected_chain_stale_total 1"),
        "the skewed request counts only as a skew reset, the fresh one as a stale chain"
    );
    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// [`spawn_handler_server_with_metrics`] with a chain-freshness handle that is
/// never stamped, so the handler reads its chain view as stale and refuses
/// every request with a signed `ChainStale`.
async fn spawn_handler_server_with_stale_chain(
    cache: CacheEngine,
    store: Arc<dyn PoolStateStore>,
) -> anyhow::Result<(
    EndpointAddr,
    Endpoint,
    tokio::task::JoinHandle<()>,
    Arc<Metrics>,
)> {
    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);
    let handler = build_handler_limited_configured(
        server_id,
        &server_eth,
        &metrics,
        limiter,
        cache,
        store,
        RATE_PER_MB,
        16,
        |deps| {
            deps.chain_freshness = Some(decdn_node::chain_freshness::ChainFreshness::new(
                Duration::from_mins(30),
            ));
        },
    )?;
    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let server_task = spawn_server(server_ep.clone(), handler);
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);
    Ok((target, server_ep, server_task, metrics))
}

/// Send `req` and assert the node answers with a signed `ok: false`
/// `StreamResponse` carrying `expected`.
async fn expect_signed_refusal(
    client_ep: &Endpoint,
    target: EndpointAddr,
    req: &StreamRequest,
    ext: Option<&StreamRequestExt>,
    expected: StreamError,
) -> anyhow::Result<()> {
    match raw_request(client_ep, target, req, ext).await? {
        (ClientMessage::StreamResponse(resp), resp_ext) => {
            anyhow::ensure!(!resp.body.ok, "expected a refusal, got a serve");
            anyhow::ensure!(!resp.operator_sig.is_empty(), "the refusal must be signed");
            anyhow::ensure!(
                resp.body.timestamp_us == req.timestamp_us,
                "the signed refusal echoes the request timestamp"
            );
            anyhow::ensure!(
                resp_ext.error() == Some(&expected),
                "expected {expected:?}, got {:?}",
                resp_ext.error()
            );
            Ok(())
        }
        other => anyhow::bail!("expected a signed StreamResponse refusal, got {other:?}"),
    }
}

/// The requester types a stream-path `TIMESTAMP_SKEW` reset as
/// [`decdn_client::UpstreamTimestampRejected`], and the gate runs per stream,
/// not per connection: on one warm connection a fresh-stamped fetch is served,
/// a stale-stamped one is refused with the typed sentinel, and a fresh one
/// after it is served again on the same connection.
#[tokio::test(flavor = "multi_thread")]
async fn a_stale_stream_on_a_warm_connection_is_typed_and_refused_alone() -> anyhow::Result<()> {
    let payload = b"one warm connection, three streams".to_vec();
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let (store, signer, deposit) = seeded_store()?;
    let (target, _server_eth, server_ep, server_task, metrics) =
        spawn_handler_server_with_metrics(cache, Arc::clone(&store), RATE_PER_MB, 16).await?;
    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let warm = WarmConnection::connect(&client_ep, target, Duration::from_secs(20), None).await?;

    let lane_ctx = || -> anyhow::Result<PoolContext> {
        let mut ctx = pool_context(&client_ep, Arc::clone(&signer), deposit);
        if let Some(lane) = store.load_all()?.first() {
            ctx.prior_amount = lane.last_amount();
            ctx.prior_bytes_delivered = lane.last_bytes_delivered();
        }
        Ok(ctx)
    };
    let fetch = |ctx: PoolContext, timestamp_us: u64| {
        let warm = &warm;
        async move {
            stream_fetch_on(
                warm,
                &ctx,
                &stream_domain(),
                *hash.as_bytes(),
                0,
                timestamp_us,
                Duration::from_secs(20),
            )
            .await
        }
    };

    let got = fetch(lane_ctx()?, now_us()).await?;
    anyhow::ensure!(got.as_ref() == payload.as_slice(), "first fetch bytes");

    let err = fetch(lane_ctx()?, stale_timestamp_us())
        .await
        .err()
        .ok_or_else(|| anyhow::anyhow!("a stale-stamped stream must be refused"))?;
    let rejected = err
        .downcast_ref::<decdn_client::UpstreamTimestampRejected>()
        .ok_or_else(|| anyhow::anyhow!("the refusal must be typed: {err:#}"))?;
    anyhow::ensure!(
        rejected.label.is_none(),
        "a stream reset carries no reason label: {rejected:?}"
    );

    let got = fetch(lane_ctx()?, now_us()).await?;
    anyhow::ensure!(
        got.as_ref() == payload.as_slice(),
        "the connection outlives the refused stream"
    );
    support::assert_inbound_failures_attributed(&metrics, 1).await?;
    anyhow::ensure!(
        metric_line_present(
            &metrics.encode()?,
            "decdn_serve_stream_rejected_timestamp_skew_total 1"
        ),
        "only the stale stream is refused"
    );

    drop(warm);
    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// A server that registers lanes from capabilities its pool owner signs, and one
/// client holding such a capability and the ledger it pays from.
struct CapabilityClient {
    handler: Arc<ClientHandler>,
    metrics: Arc<Metrics>,
    store: Arc<MemoryPoolStateStore>,
    target: EndpointAddr,
    server_ep: Endpoint,
    server_task: tokio::task::JoinHandle<()>,
    client_ep: Endpoint,
    signer: Arc<PrivateKeySigner>,
    grant: decdn_incentive::SignedCapability,
    ledger: Arc<PoolLedger>,
}

impl CapabilityClient {
    async fn spawn(cache: CacheEngine) -> anyhow::Result<Self> {
        let store = Arc::new(MemoryPoolStateStore::new());
        let store_dyn: Arc<dyn PoolStateStore> = Arc::clone(&store) as _;
        let pool_owner = PrivateKeySigner::random();
        let view = Arc::new(FixedRemainingPoolView {
            owner: pool_owner.address(),
            remaining: U256::from(50_000_000u64),
        });
        let server_sk = fresh_key();
        let server_id = server_sk.public();
        let metrics = Arc::new(Metrics::new());
        let limiter = permissive_limiter(&metrics);
        let handler = build_handler_configured(
            server_id,
            &operator_signer(),
            &metrics,
            limiter,
            cache,
            store_dyn,
            RATE_PER_MB,
            |deps| support::set_pool_view(deps, view),
        )?;
        let (server_ep, server_addr) =
            local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
        let server_task = spawn_server(server_ep.clone(), Arc::clone(&handler));
        let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);
        let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
        let signer = Arc::new(PrivateKeySigner::random());
        let grant = decdn_incentive::Capability {
            signer: signer.address(),
            spending_cap: 10_000_000,
            pool_id: pool_id(),
            expiry: u64::MAX,
        }
        .sign(&pool_owner, &payment_domain())?;
        Ok(Self {
            handler,
            metrics,
            store,
            target,
            server_ep,
            server_task,
            client_ep,
            signer,
            grant,
            ledger: Arc::new(PoolLedger::new(Cumulative::default())),
        })
    }

    /// Open a stream, send the voucher that opens the ledger's chain at zero,
    /// wait until the node has recorded it, and leave before the first reveal.
    async fn open_chain_and_leave(&self, hash: decdn_cache::Hash) -> anyhow::Result<()> {
        let node_id = B256::from(*self.client_ep.id().as_bytes());
        let mut ext = binding_ext(&self.signer, node_id)?;
        ext.capability = Some(decdn_protocol::client::WireCapability {
            spending_cap: self.grant.capability.spending_cap,
            expiry: self.grant.capability.expiry,
            owner_signature: self.grant.signature.as_bytes().to_vec(),
        });
        let conn = self
            .client_ep
            .connect(self.target.clone(), ALPN_CLIENT)
            .await
            .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
        let (mut send, _recv) = open_paid_stream(&conn, *hash.as_bytes(), Some(&ext)).await?;
        let open = decdn_client::EpochAction::Open;
        self.ledger
            .issue(0, RATE_PER_MB, open, |cum, commit| {
                let root = commit.chain_root;
                open_chain(&mut send, &self.signer, root, RATE_PER_MB, cum.amount, 0)
            })
            .await?;
        let deadline = Instant::now() + Duration::from_secs(10);
        while self
            .lane()?
            .is_none_or(|lane| lane.last_signature().is_none())
        {
            anyhow::ensure!(
                Instant::now() < deadline,
                "the node never took the root voucher"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        conn.close(0u32.into(), b"done");
        Ok(())
    }

    /// The client's lane row on the node.
    fn lane(&self) -> anyhow::Result<Option<LaneState>> {
        Ok(self.store.get(lane_key(self.signer.address()))?)
    }

    /// Run `pass` until it drops a lane: it keeps the client's lane until the
    /// node's stream lets go of it.
    async fn drop_lane<F: Future<Output = usize>>(
        &self,
        pass: impl Fn() -> F,
    ) -> anyhow::Result<()> {
        let deadline = Instant::now() + Duration::from_secs(10);
        while pass().await == 0 {
            anyhow::ensure!(Instant::now() < deadline, "the pass never dropped the lane");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        anyhow::ensure!(self.lane()?.is_none(), "the lane leaves the store");
        Ok(())
    }

    /// Fetch `payload` whole on the client's ledger, with no voucher rejected,
    /// and check that the node's claim is what the client has paid in all.
    async fn fetch(&self, hash: decdn_cache::Hash, payload: &[u8]) -> anyhow::Result<()> {
        let deposit = U256::from(50_000_000u64);
        let ctx = pool_context(&self.client_ep, Arc::clone(&self.signer), deposit)
            .with_capability(self.grant.clone());
        let got = stream_fetch_shared(
            &self.client_ep,
            self.target.clone(),
            &ctx,
            &self.ledger,
            &stream_domain(),
            *hash.as_bytes(),
            0,
            now_us(),
            PullDeadlines::whole_transfer(Duration::from_secs(15)),
            0,
            0,
        )
        .await
        .map_err(|e| anyhow::anyhow!("fetch: {e:#}"))?;
        anyhow::ensure!(got.as_ref() == payload, "fetched bytes match");
        anyhow::ensure!(
            counter(&self.metrics, "decdn_serve_stream_voucher_rejected_total")? == 0,
            "the client draws no voucher rejection"
        );
        let owed = self.lane()?.map(|lane| lane.owed());
        let paid = self.ledger.committed().amount;
        anyhow::ensure!(
            owed == Some(paid) && paid > U256::ZERO,
            "the lane holds what the client paid: node {owed:?}, client {paid}"
        );
        Ok(())
    }

    async fn shutdown(self) -> anyhow::Result<()> {
        shutdown([self.server_task], [&self.client_ep, &self.server_ep]).await?;
        Ok(())
    }
}

/// #3275: the lane GC drops a lane whose only voucher opened a chain at zero,
/// and the client that opened it loses nothing. It returns with the same ledger,
/// which still holds that chain, and the same capability: the node registers the
/// lane again, takes the chain's root voucher again, and serves the whole blob
/// with no voucher rejected.
#[tokio::test(flavor = "multi_thread")]
async fn a_client_returns_after_its_unpaid_lane_is_dropped() -> anyhow::Result<()> {
    let payload: Vec<u8> = (0..3 * 1024 * 1024u32).map(|i| (i % 239) as u8).collect();
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let client = CapabilityClient::spawn(cache).await?;

    client.open_chain_and_leave(hash).await?;
    anyhow::ensure!(
        client.ledger.chain_root().is_some(),
        "the ledger must hold a live chain"
    );
    client
        .drop_lane(|| {
            client
                .handler
                .forget_unpaid_lanes(loopback_deployment(), Duration::ZERO)
        })
        .await?;
    client.fetch(hash, &payload).await?;
    client.shutdown().await
}

/// #3277: a client whose dust lane the cap dropped returns with the same ledger,
/// which stands above the node's fresh lane. Its next voucher, with the next
/// preimage if its chain is live, restores its whole claim, so the fetch
/// completes with no voucher rejected. The first fetch leaves the client on a
/// live chain with reveals no voucher has folded, on a live chain a residual
/// voucher opened, or on a sealed voucher.
#[tokio::test(flavor = "multi_thread")]
async fn a_client_returns_after_its_dust_lane_is_dropped() -> anyhow::Result<()> {
    // A client pays for wire bytes, so this blob's encoding fills two chunks.
    let wire = 2 * CHUNK_BYTES;
    let whole_len = (0..wire)
        .rev()
        .find(|len| support::bao_wire_len_whole(*len) <= wire)
        .unwrap_or(0);
    anyhow::ensure!(
        support::bao_wire_len_whole(whole_len) == wire,
        "the blob must leave no residual"
    );
    let whole_chunks = vec![0x5Eu8; usize::try_from(whole_len)?];
    let residual = vec![0x3Cu8; 3 * 1024 * 1024 + 512 * 1024];
    let sub_chunk = vec![0x4Du8; 400_000];
    for (first, second, live_chain, unfolded) in [
        (&whole_chunks, &sub_chunk, true, true),
        (&residual, &sub_chunk, true, false),
        (&sub_chunk, &residual, false, false),
    ] {
        let (cache, first_hash, second_hash, _cache_tmp) =
            cache_with_two_blobs(first, second).await?;
        let client = CapabilityClient::spawn(cache).await?;
        client.fetch(first_hash, first).await?;
        let lane = client
            .lane()?
            .ok_or_else(|| anyhow::anyhow!("the first fetch pays a lane"))?;
        let owed = lane.owed();
        anyhow::ensure!(
            client.ledger.chain_root().is_some() == live_chain
                && (owed > lane.last_amount()) == unfolded,
            "after a {} byte fetch: live chain {}, owed {owed}, last voucher {}",
            first.len(),
            client.ledger.chain_root().is_some(),
            lane.last_amount()
        );
        let id = decdn_node::handlers::client::LaneId {
            deployment: loopback_deployment(),
            key: lane.key(),
        };
        client
            .drop_lane(|| async {
                let dropped = client.handler.forget_dust_lane(id, owed).await;
                usize::from(dropped.unwrap_or(false))
            })
            .await?;
        client
            .fetch(second_hash, second)
            .await
            .map_err(|e| anyhow::anyhow!("after a {} byte fetch: {e:#}", first.len()))?;
        client.shutdown().await?;
    }
    Ok(())
}

/// Capability intake end to end (#2631): a bound request, through dispatch with
/// a pool view wired, carries a capability signed by a key other than the pool
/// owner. Intake drops it at admission, so the request names no lane: the
/// admission answers the unknown-lane `NotFound`, the lane store holds no row for the lane, and the
/// drop counts as `wrong_owner`. A future registration path that skips intake
/// would register the lane and fail this test.
#[tokio::test(flavor = "multi_thread")]
async fn client_capability_signed_by_a_non_owner_registers_no_lane() -> anyhow::Result<()> {
    let payload = b"capability signed by a non-owner".to_vec();
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let store = Arc::new(MemoryPoolStateStore::new());
    let store_dyn: Arc<dyn PoolStateStore> = Arc::clone(&store) as _;
    let pool_owner = PrivateKeySigner::random();
    let view = Arc::new(FixedRemainingPoolView {
        owner: pool_owner.address(),
        remaining: U256::from(50_000_000u64),
    });
    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);
    let handler = build_handler_configured(
        server_id,
        &server_eth,
        &metrics,
        limiter,
        cache,
        store_dyn,
        RATE_PER_MB,
        |deps| support::set_pool_view(deps, Arc::clone(&view) as _),
    )?;
    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let server_task = spawn_server(server_ep.clone(), handler);
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);

    let client_sk = fresh_key();
    let client_node_id = B256::from(*client_sk.public().as_bytes());
    let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;
    let client_signer = PrivateKeySigner::random();
    // Signed over the node's real capability domain, so the key is the only
    // thing wrong with the grant.
    let forged = decdn_incentive::Capability {
        signer: client_signer.address(),
        spending_cap: 10_000_000,
        pool_id: pool_id(),
        expiry: u64::MAX,
    }
    .sign(&PrivateKeySigner::random(), &payment_domain())?;
    let ext = StreamRequestExt {
        binding: Some(ClientBinding {
            ethereum_address: client_signer.address().into(),
            binding_signature: sign_binding_for(&client_signer, client_node_id)?,
        }),
        capability: Some(decdn_protocol::client::WireCapability {
            spending_cap: forged.capability.spending_cap,
            expiry: forged.capability.expiry,
            owner_signature: forged.signature.as_bytes().to_vec(),
        }),
    };
    let req = StreamRequest {
        hash: *hash.as_bytes(),
        namespace_id: decdn_protocol::client::NO_NAMESPACE,
        payment_pool: decdn_protocol::PoolAccount::eip155(CHAIN_ID, [0x34; 20]),
        pool_id: pool_id().into(),
        byte_offset: 0,
        byte_len: 0,
        timestamp_us: now_us(),
    };
    let refusal =
        raw_request_refused_at_first_proof(&client_ep, target, &req, Some(&ext), &client_signer)
            .await?;
    anyhow::ensure!(
        refusal == StreamError::NotFound,
        "a dropped capability must not be served; expected the unknown-lane NotFound, got \
         {refusal:?}"
    );

    anyhow::ensure!(
        store.get(lane_key(client_signer.address()))?.is_none(),
        "a dropped capability must leave no lane row in the store"
    );
    support::assert_inbound_failures_attributed(&metrics, 1).await?;
    let encoded = metrics.encode()?;
    anyhow::ensure!(
        metric_line_present(&encoded, "decdn_serve_stream_rejected_unknown_lane_total 1"),
        "the request must refuse on the unknown-lane arm:\n{encoded}"
    );
    anyhow::ensure!(
        metric_line_present(
            &encoded,
            "decdn_capability_intake_dropped_total{reason=\"wrong_owner\"} 1"
        ),
        "intake must count the drop as wrong_owner:\n{encoded}"
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// Build the `StreamRequestExt` carrying a valid client binding for `signer`
/// over `client_node_id` — the honest requester never sends one, so the binding
/// tests construct it by hand.
fn binding_ext(
    signer: &PrivateKeySigner,
    client_node_id: B256,
) -> anyhow::Result<StreamRequestExt> {
    Ok(StreamRequestExt {
        binding: Some(ClientBinding {
            ethereum_address: signer.address().into(),
            binding_signature: sign_binding_for(signer, client_node_id)?,
        }),
        ..Default::default()
    })
}

/// Open a cache pre-seeded with TWO distinct blobs (via a shared filesystem
/// origin, dropped after population), mirroring [`cache_with_blob`] for the
/// concurrent-pull test that requests two different hashes at once.
async fn cache_with_two_blobs(
    a: &[u8],
    b: &[u8],
) -> anyhow::Result<(
    CacheEngine,
    decdn_cache::Hash,
    decdn_cache::Hash,
    tempfile::TempDir,
)> {
    let cache_dir = tempfile::tempdir()?;
    let cache = CacheEngine::open(cache_dir.path(), vec![], 16).await?;
    support::register_payload(a);
    support::register_payload(b);
    let hash_a = cache.insert_blob(a.to_vec()).await?;
    let hash_b = cache.insert_blob(b.to_vec()).await?;
    Ok((cache, hash_a, hash_b, cache_dir))
}

/// Concurrent pulls on ONE lane coordinate through a shared [`PoolLedger`]:
/// two simultaneous fetches of two distinct blobs issue vouchers in strict
/// cumulative order (the ledger serializes compute → sign → send), so BOTH
/// succeed and the lane advances monotonically. Without that coordination, two
/// streams would both sign cumulatives from the same base and the node would
/// refuse the lower one as a regression.
#[tokio::test(flavor = "multi_thread")]
async fn client_concurrent_same_lane_both_succeed() -> anyhow::Result<()> {
    let payload_a = vec![0x5Au8; 4096];
    let payload_b = vec![0xA5u8; 8192];
    let (cache, hash_a, hash_b, _cache_tmp) = cache_with_two_blobs(&payload_a, &payload_b).await?;
    let (store, signer, deposit) = seeded_store()?;
    let (target, _server_eth, server_ep, server_task) =
        spawn_handler_server(cache, Arc::clone(&store), RATE_PER_MB, 16).await?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    // ONE pool context, ONE shared ledger seeded fresh (all `prior_* == ZERO`),
    // shared across both concurrent pulls via `Arc`.
    let ctx = pool_context(&client_ep, Arc::clone(&signer), deposit);
    let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
    let sd = stream_domain();
    let (ra, rb) = tokio::join!(
        stream_fetch_shared(
            &client_ep,
            target.clone(),
            &ctx,
            &ledger,
            &sd,
            *hash_a.as_bytes(),
            0,
            now_us(),
            PullDeadlines::whole_transfer(Duration::from_secs(15)),
            0,
            0,
        ),
        stream_fetch_shared(
            &client_ep,
            target.clone(),
            &ctx,
            &ledger,
            &sd,
            *hash_b.as_bytes(),
            0,
            now_us(),
            PullDeadlines::whole_transfer(Duration::from_secs(15)),
            0,
            0,
        ),
    );
    // BOTH succeed: the shared ledger serialized voucher issuance, so no voucher
    // regressed the lane's cumulative. Each pull returns its own verified blob.
    let bytes_a = ra.map_err(|e| anyhow::anyhow!("pull A failed: {e:?}"))?;
    let bytes_b = rb.map_err(|e| anyhow::anyhow!("pull B failed: {e:?}"))?;
    anyhow::ensure!(bytes_a.as_ref() == payload_a.as_slice(), "blob A mismatch");
    anyhow::ensure!(bytes_b.as_ref() == payload_b.as_slice(), "blob B mismatch");

    // The lane advanced monotonically: the cumulative bytes cover BOTH payloads
    // and a non-zero amount was paid. Both pulls completed, so every voucher they
    // sent optimistically has cleared — `committed` carries the full total.
    let final_cum = ledger.committed();
    anyhow::ensure!(
        final_cum.amount > U256::ZERO,
        "ledger amount: {} (expected a paid delivery)",
        final_cum.amount
    );
    let total_bytes = U256::from(payload_a.len() + payload_b.len());
    anyhow::ensure!(
        final_cum.bytes == total_bytes,
        "ledger bytes: {} (expected {})",
        final_cum.bytes,
        total_bytes
    );

    // Exact single-cover under concurrency: the lane paid for the wire it was
    // served ONCE, never a byte twice. Each pull settles with one closing
    // voucher priced by `min_payment` over its own wire, so the lane's total
    // amount is bounded by the wire price of the bytes served plus that one
    // per-stream closing-voucher rounding — no double-pay hides under the
    // concurrent interleaving.
    let wire_a = support::bao_wire_len_whole(payload_a.len() as u64);
    let wire_b = support::bao_wire_len_whole(payload_b.len() as u64);
    let single_cover_ceiling = min_payment(wire_a, RATE_PER_MB) + min_payment(wire_b, RATE_PER_MB);
    anyhow::ensure!(
        final_cum.amount <= single_cover_ceiling,
        "total paid {} exceeds the single-cover ceiling {single_cover_ceiling} \
         (wire {wire_a} + {wire_b} bytes at {RATE_PER_MB} µUSDC/MiB, one closing \
         rounding per stream)",
        final_cum.amount
    );

    // The node's persisted watermark matches the ledger: the lane applied every
    // voucher in order, ending at the same cumulative bytes.
    let persisted = store.load_all()?;
    let only = persisted
        .first()
        .ok_or_else(|| anyhow::anyhow!("no persisted lane"))?;
    anyhow::ensure!(
        only.last_bytes_delivered() == total_bytes,
        "persisted bytes_delivered: {} (expected {})",
        only.last_bytes_delivered(),
        total_bytes
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// Honest concurrent pulls that roll hash chains draw no voucher rejection. Two
/// multi-chunk fetches share one ledger, so their reveals, re-anchors, rolls and
/// closing vouchers all land on one lane and fold one another's frontiers. A
/// second round runs over the lane the first left behind. Every voucher folds
/// what the lane proved on both axes, so the node rejects none. A false
/// `UnderFold` can heal through the bundle and still pass the fetch, so the
/// test checks the reject counter as well as the bytes.
#[tokio::test(flavor = "multi_thread")]
async fn honest_concurrent_rollovers_draw_no_voucher_rejection() -> anyhow::Result<()> {
    let payload_a: Vec<u8> = (0..3 * 1024 * 1024u32).map(|i| (i % 251) as u8).collect();
    let payload_b: Vec<u8> = (0..5 * 1024 * 1024 / 2u32)
        .map(|i| (i % 241) as u8)
        .collect();
    let (cache, hash_a, hash_b, _cache_tmp) = cache_with_two_blobs(&payload_a, &payload_b).await?;
    let (store, signer, deposit) = seeded_store()?;
    let (target, _server_eth, server_ep, server_task, metrics) =
        spawn_handler_server_with_metrics(cache, Arc::clone(&store), RATE_PER_MB, 16).await?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let ctx = pool_context(&client_ep, Arc::clone(&signer), deposit);
    let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
    let sd = stream_domain();
    for round in 0..2u64 {
        let (ra, rb) = tokio::join!(
            stream_fetch_shared(
                &client_ep,
                target.clone(),
                &ctx,
                &ledger,
                &sd,
                *hash_a.as_bytes(),
                0,
                now_us() + round,
                PullDeadlines::whole_transfer(Duration::from_secs(20)),
                0,
                0,
            ),
            stream_fetch_shared(
                &client_ep,
                target.clone(),
                &ctx,
                &ledger,
                &sd,
                *hash_b.as_bytes(),
                0,
                // +1 keeps the two arms' timestamps distinct even when the
                // two `now_us()` reads land on the same microsecond.
                now_us() + round + 1,
                PullDeadlines::whole_transfer(Duration::from_secs(20)),
                0,
                0,
            ),
        );
        let bytes_a = ra.map_err(|e| anyhow::anyhow!("round {round} pull A failed: {e:?}"))?;
        let bytes_b = rb.map_err(|e| anyhow::anyhow!("round {round} pull B failed: {e:?}"))?;
        anyhow::ensure!(bytes_a.as_ref() == payload_a.as_slice(), "blob A mismatch");
        anyhow::ensure!(bytes_b.as_ref() == payload_b.as_slice(), "blob B mismatch");
    }

    anyhow::ensure!(
        counter(&metrics, "decdn_serve_stream_voucher_rejected_total")? == 0,
        "an honest payer's vouchers must all fold the lane"
    );
    anyhow::ensure!(
        counter(&metrics, "decdn_serve_stream_client_declined_total")? == 0,
        "no stream may stall on a proof the client never sends"
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// A stream shorter than one chunk pays with exactly one voucher, its closing
/// voucher, even on a lane that already meters a live chain (#2132).
///
/// The node keeps a chunk owed until proofs pay all of it, and it lets a metering
/// voucher pay a closing partial. So after a stream's last reveal, or on a stream
/// that makes none, the payer must send only the closing voucher: no open,
/// re-anchor, or roll voucher. An anchor or re-anchor sent before a sub-chunk
/// stream's closing voucher would be read while only the partial is owed. It
/// would take lane headroom that belongs to a sibling's unread proof, and that
/// sibling would then fail when its proof wait faults. The payer anchors a
/// stream only before its first reveal, and a sub-chunk stream makes none.
#[tokio::test(flavor = "multi_thread")]
async fn a_sub_chunk_stream_on_a_live_chain_sends_only_its_closing_voucher() -> anyhow::Result<()> {
    // Several whole chunks, so the first stream opens a chain and reveals on it,
    // and a closing remainder, so it ends by rolling to a fresh live root.
    let big = vec![0x3Cu8; 3 * 1024 * 1024 + 512 * 1024];
    let small = vec![0x4Du8; 400_000];
    let (cache, big_hash, small_hash, _cache_tmp) = cache_with_two_blobs(&big, &small).await?;
    let (store, signer, deposit) = seeded_store()?;
    let (target, _server_eth, server_ep, server_task, metrics) =
        spawn_handler_server_with_metrics(cache, Arc::clone(&store), RATE_PER_MB, 16).await?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let ctx = pool_context(&client_ep, Arc::clone(&signer), deposit);
    let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
    let sd = stream_domain();
    let fetch = |hash: decdn_cache::Hash, request_id: u64| {
        stream_fetch_shared(
            &client_ep,
            target.clone(),
            &ctx,
            &ledger,
            &sd,
            *hash.as_bytes(),
            0,
            request_id,
            PullDeadlines::whole_transfer(Duration::from_secs(30)),
            0,
            0,
        )
    };

    let got = fetch(big_hash, now_us())
        .await
        .map_err(|e| anyhow::anyhow!("multi-chunk pull failed: {e:?}"))?;
    anyhow::ensure!(got.as_ref() == big.as_slice(), "multi-chunk blob mismatch");
    anyhow::ensure!(
        ledger.chain_root().is_some(),
        "the multi-chunk stream must leave the lane on a live chain"
    );

    let before = counter(&metrics, "decdn_vouchers_received_total")?;
    let got = fetch(small_hash, now_us())
        .await
        .map_err(|e| anyhow::anyhow!("sub-chunk pull failed: {e:?}"))?;
    anyhow::ensure!(got.as_ref() == small.as_slice(), "sub-chunk blob mismatch");
    let sent = counter(&metrics, "decdn_vouchers_received_total")? - before;
    anyhow::ensure!(
        sent == 1,
        "a sub-chunk stream must pay with its closing voucher alone, sent {sent} vouchers"
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// The value of the unlabelled counter `name` in the node's metrics.
fn counter(metrics: &Metrics, name: &str) -> anyhow::Result<u64> {
    let encoded = metrics.encode()?;
    let prefix = format!("{name} ");
    encoded
        .lines()
        .find_map(|line| line.strip_prefix(prefix.as_str()))
        .ok_or_else(|| anyhow::anyhow!("no {name} sample"))?
        .trim()
        .parse()
        .map_err(|e| anyhow::anyhow!("parse {name}: {e}"))
}

/// A node without the blob answers `ok: false` with `NotFound`; the requester
/// surfaces the refusal without paying.
#[tokio::test(flavor = "multi_thread")]
async fn client_not_found_is_refused() -> anyhow::Result<()> {
    let (cache, _cache_tmp) = empty_cache().await?;

    let client_signer = Arc::new(PrivateKeySigner::random());
    let deposit = U256::from(10_000_000u64);
    let store = Arc::new(MemoryPoolStateStore::new());
    store.record(&LaneState::hydrate(
        pool_id(),
        client_signer.address(),
        operator_addr(),
        deposit,
        u64::MAX,
        U256::ZERO,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    ))?;

    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);
    let store_dyn: Arc<dyn PoolStateStore> = store.clone();
    let handler = build_handler(
        server_id,
        &server_eth,
        &metrics,
        limiter,
        cache,
        store_dyn,
        RATE_PER_MB,
    )?;

    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let server_task = spawn_server(server_ep.clone(), handler);

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);
    let ctx = pool_context(&client_ep, client_signer, deposit);

    let err = stream_fetch(
        &client_ep,
        target,
        &ctx,
        &stream_domain(),
        [0x42u8; 32], // a hash the node does not hold
        0,
        now_us(),
        Duration::from_secs(10),
    )
    .await
    .err()
    .ok_or_else(|| anyhow::anyhow!("absent blob must be refused"))?;
    anyhow::ensure!(
        err.to_string().contains("refused") || err.to_string().contains("NotFound"),
        "error should surface the delivery refusal: {err}"
    );
    // Wire-indistinguishable from an unknown lane or owner mismatch (all
    // `NotFound`); the reason counter is the only proof the cache-miss arm ran
    // (#876). No pull-through is configured, so `!filled` is deterministic.
    support::assert_inbound_failures_attributed(&metrics, 1).await?;
    anyhow::ensure!(
        metric_line_present(
            &metrics.encode()?,
            "decdn_serve_stream_rejected_cache_miss_total 1"
        ),
        "cache-miss refusal must bump its reason counter"
    );
    // A refusal writes no frame, so neither time-to-first-byte sibling records.
    let text = metrics.encode()?;
    for line in [
        "decdn_serve_first_byte_hit_seconds_count 0",
        "decdn_serve_first_byte_miss_seconds_count 0",
    ] {
        anyhow::ensure!(
            metric_line_present(&text, line),
            "missing `{line}`:\n{text}"
        );
    }

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// **#327 / #527 idempotency guard.** A re-observed lane registration (every
/// request's capability intake calls `register_lane`, so a client that re-sends
/// its capability registers an already-tracked lane again) must NOT reset an
/// already-advanced voucher watermark — doing so would reopen the replay
/// window. Here the lane is already known with an
/// advanced watermark (hydrated from the store at construction); a fresh
/// `register_lane` for the same [`LaneKey`] must be a no-op.
#[tokio::test]
async fn register_lane_is_idempotent_and_preserves_watermark() -> anyhow::Result<()> {
    let (cache, _tmp) = empty_cache().await?;
    let store = Arc::new(MemoryPoolStateStore::new());
    let client = PrivateKeySigner::random().address();

    // Pre-seed an advanced watermark, as if vouchers had been accepted. The
    // `last_*` fields are private (#751), so build the watermark via `hydrate`.
    let advanced = LaneState::hydrate(
        pool_id(),
        client,
        operator_addr(),
        U256::from(10_000_000u64),
        u64::MAX,
        U256::from(4_321u64),
        U256::from(2_048u64),
        Some([0x11; 65]),
        decdn_incentive::LaneChain::NONE,
    );
    store.record(&advanced)?;

    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);
    let server_eth = operator_signer();
    let store_dyn: Arc<dyn PoolStateStore> = store.clone();
    let handler = build_handler(
        fresh_key().public(),
        &server_eth,
        &metrics,
        limiter,
        cache,
        store_dyn,
        RATE_PER_MB,
    )?;

    // A re-observed registration arrives as a fresh (zero-watermark) lane.
    handler.register_lane(
        loopback_deployment(),
        fresh_lane(client, U256::from(10_000_000u64)),
    )?;

    let after = store
        .get(lane_key(client))?
        .ok_or_else(|| anyhow::anyhow!("lane vanished"))?;
    anyhow::ensure!(
        after.last_bytes_delivered() == U256::from(2_048u64),
        "re-observed registration reset the watermark bytes to {} (reopened #527 replay window)",
        after.last_bytes_delivered()
    );
    anyhow::ensure!(after.last_amount() == U256::from(4_321u64));
    Ok(())
}

/// Build a cache whose local store is EMPTY but whose filesystem origin holds
/// `payload` as `decdn origin index` publishes it, so a `cdn/client/v1` cache
/// miss is served through the own-origin spine (`serve_via_backend_origin` and
/// its `serve_leg` loop). Both temp dirs are returned so the caller keeps the
/// origin alive across the fetch (unlike [`cache_with_two_blobs`], which
/// pre-populates the store and drops the origin).
///
/// The engine is opened with an `Arc<CacheMetrics>` (returned) so callers can
/// assert `pull_through_bytes`, the origin egress the node spent. `open` wires
/// no metrics, so the counter would read zero there.
async fn empty_cache_with_fs_origin(
    payload: &[u8],
) -> anyhow::Result<(
    CacheEngine,
    decdn_cache::Hash,
    Arc<CacheMetrics>,
    tempfile::TempDir,
    tempfile::TempDir,
)> {
    let origin_dir = tempfile::tempdir()?;
    let hash = support::seed_origin_object(origin_dir.path(), payload)?;
    let cache_dir = tempfile::tempdir()?;
    let origin = Arc::new(decdn_cache::FilesystemOrigin::new(origin_dir.path()).await?);
    let cache_metrics = Arc::new(CacheMetrics::default());
    let cache = CacheEngine::open_full(
        cache_dir.path(),
        vec![decdn_cache::test_util::root(origin)],
        16,
        PinnedHashes::empty(),
        RetryPolicy::default(),
        CircuitBreakerPolicy::default(),
        Some(Arc::clone(&cache_metrics)),
        Duration::ZERO,
    )
    .await?;
    // Local store intentionally left unpopulated: `has(hash)` is false until a
    // pull-through fills it, which is what the tests below exercise.
    anyhow::ensure!(!cache.has(hash).await?, "cache store must start empty");
    Ok((cache, hash, cache_metrics, origin_dir, cache_dir))
}

/// Spawn a `ClientHandler` server with node-to-node pull-through attached
/// (`ClientHandlerDeps.pull_through`), returning the dial target and the server's voucher
/// signer address. Unlike [`spawn_handler_server`], the handler is built inline
/// so pull-through can be wired before it is spawned.
async fn spawn_pull_through_server(
    cache: CacheEngine,
    store: Arc<dyn PoolStateStore>,
) -> anyhow::Result<(
    EndpointAddr,
    Address,
    Endpoint,
    tokio::task::JoinHandle<()>,
    Arc<Metrics>,
)> {
    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);
    let handler = build_handler_limited_configured(
        server_id,
        &server_eth,
        &metrics,
        limiter,
        cache,
        store,
        RATE_PER_MB,
        16,
        |deps| deps.pull_through = Some(Duration::from_secs(20)),
    )?;
    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let server_task = spawn_server(server_ep.clone(), handler);
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);
    Ok((
        target,
        server_eth.address(),
        server_ep,
        server_task,
        metrics,
    ))
}

/// Spawn a `ClientHandler` server with `relay_foreign_namespaces = false`
/// (#1759): an origin-only node. Reactive fs-origin pull-through
/// (`ClientHandlerDeps.pull_through`) is wired the same as
/// [`spawn_pull_through_server`] so a hash the backend genuinely holds can
/// still be served; the only difference is the origin-only gate. It also
/// returns the server's [`Metrics`], so a test can tell a policy decline
/// (`ForeignNamespaceDeclined`) apart from a backend fault (`InternalError`) by
/// the operator's own counters, not just by the wire error (#1766).
async fn spawn_origin_only_server_with_metrics(
    cache: CacheEngine,
    store: Arc<dyn PoolStateStore>,
) -> anyhow::Result<(
    EndpointAddr,
    Address,
    Endpoint,
    tokio::task::JoinHandle<()>,
    Arc<Metrics>,
)> {
    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);
    let handler = build_handler_limited_configured(
        server_id,
        &server_eth,
        &metrics,
        limiter,
        cache,
        store,
        RATE_PER_MB,
        16,
        |deps| {
            deps.pull_through = Some(Duration::from_secs(20));
            deps.relay_foreign_namespaces = false;
        },
    )?;
    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let server_task = spawn_server(server_ep.clone(), handler);
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);
    Ok((
        target,
        server_eth.address(),
        server_ep,
        server_task,
        metrics,
    ))
}

/// #1766: an origin-only node whose own backend FAULTS on the presence read (a
/// connection-refused `.meta` GET against an unreachable http origin) must refuse
/// with `InternalError`, NOT a signed `NotFound` — a fault is not an
/// absence, and signing an authoritative negative during a backend outage
/// would tell a paying client this node's own content is gone.
///
/// `http://127.0.0.1:1/` is used as the "unreachable" origin: port 1 is a
/// privileged, essentially never-listening port, so `reqwest` gets an
/// immediate connection-refused rather than a slow timeout — the origin-chain
/// walk in `CacheEngine::origin_presence` sees a live `Err`, not the timeout arm
/// (that arm is already covered by the cache-engine unit tests).
#[tokio::test(flavor = "multi_thread")]
async fn origin_only_node_fault_is_internal_error_not_signed_not_found() -> anyhow::Result<()> {
    let hash = support::register_payload(b"origin-only fault probe");
    let cache_dir = tempfile::tempdir()?;
    let unreachable = decdn_cache::parse_origin_url("http://127.0.0.1:1/")?;
    let origin = Arc::new(decdn_cache::HttpOrigin::new(unreachable)?);
    let cache = CacheEngine::open_full(
        cache_dir.path(),
        vec![decdn_cache::test_util::root(origin)],
        16,
        PinnedHashes::empty(),
        RetryPolicy::default(),
        CircuitBreakerPolicy::default(),
        Some(Arc::new(CacheMetrics::default())),
        Duration::ZERO,
    )
    .await?;
    anyhow::ensure!(!cache.has(hash).await?, "cache store must start empty");

    let (store, signer, deposit) = seeded_store()?;
    let (target, _server_eth_addr, server_ep, server_task, metrics) =
        spawn_origin_only_server_with_metrics(cache, Arc::clone(&store)).await?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let ctx = pool_context(&client_ep, Arc::clone(&signer), deposit);

    match stream_fetch(
        &client_ep,
        target,
        &ctx,
        &stream_domain(),
        *hash.as_bytes(),
        0,
        now_us(),
        Duration::from_secs(20),
    )
    .await
    {
        Ok(_) => anyhow::bail!("a faulting backend probe must not deliver"),
        Err(e) => {
            let msg = e.to_string();
            anyhow::ensure!(
                msg.contains("Declined"),
                "a faulting backend probe must surface as Declined (InternalError), got: {e}"
            );
            anyhow::ensure!(
                !msg.contains("NotFound"),
                "a faulting backend probe must NOT sign an authoritative NotFound, got: {e}"
            );
        }
    }

    support::assert_inbound_failures_attributed(&metrics, 1).await?;
    let encoded = metrics.encode()?;
    anyhow::ensure!(
        metric_line_present(
            &encoded,
            "decdn_serve_stream_rejected_internal_error_total 1"
        ),
        "expected the fault to land in the internal-error counter, not the \
         foreign-decline one; counters were:\n{}",
        encoded
            .lines()
            .filter(|l| l.starts_with("decdn_serve_stream_rejected"))
            .collect::<Vec<_>>()
            .join("\n")
    );
    anyhow::ensure!(
        metric_line_present(
            &encoded,
            "decdn_serve_stream_rejected_foreign_declined_total 0"
        ),
        "a backend fault must not be counted as a foreign decline"
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// A client's request for an unseen hash spends the presence-read budget of a
/// remote origin root, on an origin-only node and on one that relays: with the
/// budget spent, the root is refused with no read of the backend. The backend
/// is unreachable, so an unbudgeted read would be a fault of its own and leave
/// the refusal counter at zero.
#[tokio::test(flavor = "multi_thread")]
async fn a_request_for_an_unseen_hash_spends_the_presence_budget() -> anyhow::Result<()> {
    let hash = support::register_payload(b"presence budget probe");
    for origin_only in [true, false] {
        let cache_dir = tempfile::tempdir()?;
        let unreachable = decdn_cache::parse_origin_url("http://127.0.0.1:1/")?;
        let origin = Arc::new(decdn_cache::HttpOrigin::new(unreachable)?);
        let cache_metrics = Arc::new(CacheMetrics::default());
        let cache = CacheEngine::open_full(
            cache_dir.path(),
            vec![decdn_cache::test_util::root(origin)],
            16,
            PinnedHashes::empty(),
            RetryPolicy::default(),
            CircuitBreakerPolicy::default(),
            Some(Arc::clone(&cache_metrics)),
            Duration::ZERO,
        )
        .await?;
        cache.spend_presence_budgets(Duration::from_secs(3600));

        let (store, signer, deposit) = seeded_store()?;
        let (target, _server_eth_addr, server_ep, server_task, metrics) = if origin_only {
            spawn_origin_only_server_with_metrics(cache, store).await?
        } else {
            spawn_pull_through_server(cache, store).await?
        };
        let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
        let ctx = pool_context(&client_ep, signer, deposit);
        let res = stream_fetch(
            &client_ep,
            target,
            &ctx,
            &stream_domain(),
            *hash.as_bytes(),
            0,
            now_us(),
            Duration::from_secs(20),
        )
        .await;
        let refusal = res.err().map_or_else(String::new, |e| e.to_string());
        anyhow::ensure!(
            refusal.contains("NotFound"),
            "the shortage passes, so the client must not read it as a lasting decline: {refusal}"
        );
        anyhow::ensure!(
            metric_line_present(
                &metrics.encode()?,
                "decdn_serve_stream_rejected_internal_error_total 0"
            ),
            "a spent budget is not a node fault"
        );
        let shed = format!(
            "decdn_serve_stream_rejected_load_shed_miss_total {}",
            u8::from(origin_only)
        );
        anyhow::ensure!(
            metric_line_present(&metrics.encode()?, &shed),
            "only the origin-only gate refuses by itself; a relaying node goes on to its miss path"
        );
        anyhow::ensure!(
            cache_metrics.origin_presence_budget_refusals.get() == 1,
            "origin_only={origin_only}: {} refusals",
            cache_metrics.origin_presence_budget_refusals.get()
        );
        shutdown([server_task], [&client_ep, &server_ep]).await?;
    }
    Ok(())
}

/// With every presence-read budget spent, a node still serves what its store
/// holds, whole or in part, on an origin-only node and on one that relays: a
/// flood of published hashes must not refuse the node's cache. Its attestation
/// is past its half-life, so the node would read the backend to sign a fresh
/// one; that read spends the budget too, and the live attestation stands. A
/// span the store lacks is refused "not now".
#[tokio::test(flavor = "multi_thread")]
async fn spent_presence_budgets_leave_the_store_servable() -> anyhow::Result<()> {
    use decdn_node::dht::attestation::test_support;

    let group = decdn_cache::CHUNK_GROUP_BYTES;
    let total = 8 * group;
    let (part, plaintext, outboard) = synth_blob(usize::try_from(total)?);
    for origin_only in [true, false] {
        let cache_dir = tempfile::tempdir()?;
        let unreachable = decdn_cache::parse_origin_url("http://127.0.0.1:1/")?;
        let origin = Arc::new(decdn_cache::HttpOrigin::new(unreachable)?);
        let cache_metrics = Arc::new(CacheMetrics::default());
        let cache = CacheEngine::open_full(
            cache_dir.path(),
            vec![decdn_cache::test_util::root(origin)],
            16,
            PinnedHashes::empty(),
            RetryPolicy::default(),
            CircuitBreakerPolicy::default(),
            Some(Arc::clone(&cache_metrics)),
            Duration::ZERO,
        )
        .await?;
        let whole = *cache.insert_blob(vec![0x5Au8; 4096]).await?.as_bytes();
        // The front half, and the last group so the store can prove the size.
        let blob = (&part, plaintext.as_slice(), &outboard);
        admit_span(&cache, blob, 0, 4 * group).await?;
        admit_span(&cache, blob, total - group, group).await?;
        cache.spend_presence_budgets(Duration::from_secs(3600));

        let attestations = test_support::self_signing();
        let lifetime_us = u64::from(decdn_protocol::DEFAULT_ATTESTATION_TTL_SEC) * 1_000_000;
        let past_half_life = now_us() - lifetime_us * 3 / 4;
        for hash in [whole, part] {
            anyhow::ensure!(attestations.keep(hash, test_support::attest_at(hash, past_half_life)));
        }

        let server_sk = fresh_key();
        let server_id = server_sk.public();
        let metrics = Arc::new(Metrics::new());
        let handler = build_handler_limited_configured(
            server_id,
            &operator_signer(),
            &metrics,
            permissive_limiter(&metrics),
            cache,
            Arc::new(MemoryPoolStateStore::new()),
            RATE_PER_MB,
            16,
            |deps| {
                deps.relay_foreign_namespaces = !origin_only;
                deps.attestations = Some(attestations);
            },
        )?;
        let (server_ep, server_addr) =
            local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
        let server_task = spawn_server(server_ep.clone(), handler);
        let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);

        let client_sk = fresh_key();
        let client_node_id = B256::from(*client_sk.public().as_bytes());
        let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;
        let conn = client_ep
            .connect(target, ALPN_CLIENT)
            .await
            .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
        let ext = binding_ext(&PrivateKeySigner::random(), client_node_id)?;
        let held_span = StreamRequest {
            byte_len: 4 * group,
            ..whole_blob_request(part)
        };
        for held in [whole_blob_request(whole), held_span] {
            let (_s, _r, resp, resp_ext) = open_and_read_answer(&conn, &held, Some(&ext)).await?;
            anyhow::ensure!(
                resp.body.ok,
                "origin_only={origin_only}: the store holds the span, got {:?}",
                resp_ext.error()
            );
        }
        let lacked = StreamRequest {
            byte_offset: 5 * group,
            byte_len: group,
            ..whole_blob_request(part)
        };
        let (_s, _r, resp, resp_ext) = open_and_read_answer(&conn, &lacked, Some(&ext)).await?;
        anyhow::ensure!(!resp.body.ok);
        anyhow::ensure!(
            resp_ext.error() == Some(&StreamError::NotFound),
            "the shortage passes, so the refusal must not read as lasting: {:?}",
            resp_ext.error()
        );

        // Each held answer asks for a fresh attestation, and the lacked span
        // asks whether the backend holds the blob. The origin-only gate asks
        // before each held answer too.
        let refusals = cache_metrics.origin_presence_known_budget_refusals.get();
        let expected = if origin_only { 5 } else { 3 };
        anyhow::ensure!(
            refusals == expected,
            "origin_only={origin_only}: {refusals} refusals, {expected} expected"
        );
        anyhow::ensure!(cache_metrics.origin_presence_budget_refusals.get() == 0);

        conn.close(0u32.into(), b"done");
        shutdown([server_task], [&client_ep, &server_ep]).await?;
    }
    Ok(())
}

/// Build a cache whose local STORE holds a blob (a past import) that its
/// filesystem origin does not hold. The origin directory exists and is empty,
/// so `CacheEngine::origin_presence` reads the hash `Absent` while `cache.has`
/// is `true`. Used to prove the origin-only gate (#1759) sits ABOVE the
/// cache-hit branch: a foreign hash already sitting in the store is still
/// declined. Returns the origin and cache directories, in that order, as
/// guards the caller holds.
async fn cache_with_foreign_blob_imported(
    payload: &[u8],
) -> anyhow::Result<(
    CacheEngine,
    decdn_cache::Hash,
    tempfile::TempDir,
    tempfile::TempDir,
)> {
    let origin_dir = tempfile::tempdir()?;

    let cache_dir = tempfile::tempdir()?;
    let origin = Arc::new(decdn_cache::FilesystemOrigin::new(origin_dir.path()).await?);
    let cache = CacheEngine::open_full(
        cache_dir.path(),
        vec![decdn_cache::test_util::root(origin)],
        16,
        PinnedHashes::empty(),
        RetryPolicy::default(),
        CircuitBreakerPolicy::default(),
        None,
        Duration::ZERO,
    )
    .await?;
    let hash = cache.insert_blob(payload.to_vec()).await?;
    anyhow::ensure!(
        cache.has(hash).await?,
        "precondition: the blob must be in the local store"
    );
    Ok((cache, hash, origin_dir, cache_dir))
}

/// Assert an origin-only node refused a fetch as a policy decline: the client
/// sees `Declined`, and the operator counts exactly one foreign decline and no
/// internal error.
fn assert_foreign_declined<T>(res: anyhow::Result<T>, metrics: &Metrics) -> anyhow::Result<()> {
    match res {
        Ok(_) => anyhow::bail!("origin-only node must decline a foreign hash"),
        Err(e) => anyhow::ensure!(
            e.to_string().contains("Declined"),
            "a foreign hash must surface as Declined, got: {e}"
        ),
    }
    let encoded = metrics.encode()?;
    anyhow::ensure!(
        metric_line_present(
            &encoded,
            "decdn_serve_stream_rejected_foreign_declined_total 1"
        ),
        "expected one foreign decline; counters were:\n{}",
        encoded
            .lines()
            .filter(|l| l.starts_with("decdn_serve_stream_rejected"))
            .collect::<Vec<_>>()
            .join("\n")
    );
    anyhow::ensure!(
        metric_line_present(
            &encoded,
            "decdn_serve_stream_rejected_internal_error_total 0"
        ),
        "a foreign decline must not be counted as an internal error"
    );
    Ok(())
}

/// #1759: an origin-only node declines a hash its own backend does not hold,
/// even for a request carrying a valid client binding — the gate is
/// backend-authoritative, not a binding/authorization check.
#[tokio::test(flavor = "multi_thread")]
async fn origin_only_node_declines_a_foreign_hash() -> anyhow::Result<()> {
    // Backend holds `payload`/`hash`; we request a DIFFERENT (foreign) hash.
    let payload = vec![0x11u8; 64 * 1024];
    let (cache, _own_hash, cache_metrics, _origin_tmp, _cache_tmp) =
        empty_cache_with_fs_origin(&payload).await?;
    let foreign_hash = decdn_cache::Hash::from([0x9Au8; 32]);

    let (store, signer, deposit) = seeded_store()?;
    let (target, _server_eth_addr, server_ep, server_task, metrics) =
        spawn_origin_only_server_with_metrics(cache, Arc::clone(&store)).await?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let ctx = pool_context(&client_ep, Arc::clone(&signer), deposit);

    let res = stream_fetch(
        &client_ep,
        target,
        &ctx,
        &stream_domain(),
        *foreign_hash.as_bytes(),
        0,
        now_us(),
        Duration::from_secs(20),
    )
    .await;
    assert_foreign_declined(res, &metrics)?;

    // Declined BEFORE any origin egress / discovery.
    anyhow::ensure!(
        cache_metrics.pull_through_bytes.get() == 0,
        "foreign decline must not read the origin, got {} bytes",
        cache_metrics.pull_through_bytes.get()
    );
    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// #1759 control: an origin-only node still serves a hash its own backend
/// holds — the gate refuses only foreign content, not everything.
#[tokio::test(flavor = "multi_thread")]
async fn origin_only_node_serves_its_own_backend_hash() -> anyhow::Result<()> {
    let payload = vec![0x22u8; 64 * 1024];
    let (cache, hash, cache_metrics, _origin_tmp, _cache_tmp) =
        empty_cache_with_fs_origin(&payload).await?;
    let (store, signer, deposit) = seeded_store()?;
    let (target, _server_eth_addr, server_ep, server_task, _metrics) =
        spawn_origin_only_server_with_metrics(cache, Arc::clone(&store)).await?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let ctx = pool_context(&client_ep, Arc::clone(&signer), deposit);

    let got = stream_fetch(
        &client_ep,
        target,
        &ctx,
        &stream_domain(),
        *hash.as_bytes(),
        0,
        now_us(),
        Duration::from_secs(20),
    )
    .await?;
    anyhow::ensure!(
        got.as_ref() == payload.as_slice(),
        "delivered bytes mismatch for own-backend hash"
    );
    assert_one_own_origin_read(&cache_metrics, &payload)?;

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// #1759: the gate is categorical — it sits ABOVE the cache-hit branch, so a
/// foreign hash already sitting in the store (imported by an earlier relay,
/// say) is still declined when the node's own backend does not hold it.
#[tokio::test(flavor = "multi_thread")]
async fn origin_only_node_declines_a_foreign_blob_already_in_cache() -> anyhow::Result<()> {
    let payload = vec![0x33u8; 32 * 1024];
    let (cache, foreign_hash, _origin_tmp, _cache_tmp) =
        cache_with_foreign_blob_imported(&payload).await?;
    let (store, signer, deposit) = seeded_store()?;
    let (target, _server_eth_addr, server_ep, server_task, metrics) =
        spawn_origin_only_server_with_metrics(cache, Arc::clone(&store)).await?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let ctx = pool_context(&client_ep, Arc::clone(&signer), deposit);

    let res = stream_fetch(
        &client_ep,
        target,
        &ctx,
        &stream_domain(),
        *foreign_hash.as_bytes(),
        0,
        now_us(),
        Duration::from_secs(20),
    )
    .await;
    assert_foreign_declined(res, &metrics)?;

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// #1115: a direct client fetch that sends the ADR 005 client identity binding
/// authorizes reactive origin pull-through — with the blob present only in the
/// node's filesystem origin (an empty local store), the miss fills from the
/// origin through the own-origin spine and the bytes are delivered +
/// hash-verified.
#[tokio::test(flavor = "multi_thread")]
async fn bound_client_fetch_triggers_reactive_origin_pull_through() -> anyhow::Result<()> {
    let payload = vec![0x7Bu8; 64 * 1024];
    let (cache, hash, cache_metrics, _origin_tmp, _cache_tmp) =
        empty_cache_with_fs_origin(&payload).await?;
    let (store, signer, deposit) = seeded_store()?;
    let (target, _server_eth_addr, server_ep, server_task, metrics) =
        spawn_pull_through_server(cache, Arc::clone(&store)).await?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    // `pool_context` signs the binding over the CLIENT's own node id with the
    // pool-owning key, under the handler's binding domain — exactly what
    // admission checks.
    let ctx = pool_context(&client_ep, Arc::clone(&signer), deposit);

    let got = stream_fetch(
        &client_ep,
        target,
        &ctx,
        &stream_domain(),
        *hash.as_bytes(),
        0,
        now_us(),
        Duration::from_secs(20),
    )
    .await?;
    anyhow::ensure!(
        got.as_ref() == payload.as_slice(),
        "delivered bytes mismatch"
    );
    // The blob existed only in the fs origin, so serving it proves the node
    // reactively read the origin exactly once (not a double-pull, not some
    // other path).
    assert_one_own_origin_read(&cache_metrics, &payload)?;
    support::assert_inbound_streams_ended(&metrics, 1, 0).await?;
    assert_first_byte_class(&metrics, "miss")?;

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// ADR 041: the buy-side serve-economics gate (the `margin` policy's buy
/// ceiling + the per-source [`decdn_node::warming_allowance::WarmingAllowance`])
/// lives ONLY on `NodeOrigin`'s peer-candidate relay path — the buy loop that
/// decides what to pay ANOTHER node. It is never consulted on the own-namespace
/// path: filling from this node's OWN configured origin is not a purchase, so
/// there is nothing to gate.
///
/// The source's warming allowance is drained to fully spent and the operator
/// fee share pinned at 0 bps before the fetch — settings that, under the
/// `margin` policy, refuse EVERY peer-relay candidate at any positive quote —
/// yet the own-origin fetch still serves the blob intact, proving the own-
/// namespace path never reads either.
#[tokio::test(flavor = "multi_thread")]
async fn own_namespace_miss_ignores_serve_economics_gate() -> anyhow::Result<()> {
    let payload = vec![0x9Eu8; 64 * 1024];
    let (cache, hash, cache_metrics, _origin_tmp, _cache_tmp) =
        empty_cache_with_fs_origin(&payload).await?;
    let (store, signer, deposit) = seeded_store()?;

    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);

    // The most restrictive possible ADR 041 settings: an arbitrary source's
    // warming allowance fully drained, and a 0 bps operator fee share (so even
    // the amortized "safe" floor collapses to 0). If the own-origin path
    // consulted either, this fetch would refuse.
    let warming = Arc::new(decdn_node::warming_allowance::WarmingAllowance::new(
        1000, 0,
    ));
    warming.debit_speculative(
        decdn_node::warming_allowance::SourceId::from_bytes([0xAAu8; 32]),
        decdn_cache::Hash::from_bytes([0xBBu8; 32]),
        u64::MAX,
    );
    anyhow::ensure!(
        !warming.available(decdn_node::warming_allowance::SourceId::from_bytes(
            [0xAAu8; 32]
        )),
        "precondition: the source must read as fully spent"
    );

    let handler = build_handler_limited_configured(
        server_id,
        &server_eth,
        &metrics,
        limiter,
        cache,
        store.clone(),
        RATE_PER_MB,
        16,
        |deps| {
            deps.pull_through = Some(Duration::from_secs(20));
            deps.warming_credit = Arc::new(
                decdn_node::warming_allowance::DirectWarmingCreditSink::new(Arc::clone(&warming)),
            );
            support::set_operator_shares(deps, decdn_node::fee_shares::OperatorShares::new(0));
        },
    )?;
    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let server_task = spawn_server(server_ep.clone(), handler);
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let ctx = pool_context(&client_ep, Arc::clone(&signer), deposit);

    let got = stream_fetch(
        &client_ep,
        target,
        &ctx,
        &stream_domain(),
        *hash.as_bytes(),
        0,
        now_us(),
        Duration::from_secs(20),
    )
    .await?;
    anyhow::ensure!(
        got.as_ref() == payload.as_slice(),
        "delivered bytes mismatch"
    );
    // The own-namespace path taken: one read of the node's own origin.
    assert_one_own_origin_read(&cache_metrics, &payload)?;

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// ADR 041: a completed serve credits the warming source through the SHIPPED
/// path — the bounded channel and background aggregator the runtime wires — not
/// just through the inline test sink.
///
/// Every other ADR 041 test here reads the ledger synchronously and so uses
/// `DirectWarmingCreditSink`. That leaves the shipped chain
/// (`credit_warming_serve` -> resolve the source -> `try_send` -> aggregator ->
/// `credit_source`) proven by unit tests alone: an aggregator that never drained
/// would keep every one of them green. This drives that chain end-to-end over a
/// real paid fetch, and polls because the apply is asynchronous by design.
///
/// Scope: the test builds its own deps and spawns its own aggregator, so it
/// covers the chain, not the runtime's wiring of it. Two things outside this
/// test cover that instead. `build_chain_and_handlers` names every
/// `ClientHandlerDeps` field in one exhaustive literal, so dropping the
/// `warming_credit` line is a missing-field compile error rather than a silent
/// fall back to `NoopWarmingCreditSink`. And a node that did fall back would
/// enqueue nothing and so drop nothing, which is why
/// `decdn_warming_credits_applied_total` exists beside the drop counter: on a
/// live node the two read together tell "no credits lost" apart from "no
/// credits at all".
#[tokio::test(flavor = "multi_thread")]
async fn a_completed_serve_credits_the_source_through_the_background_aggregator()
-> anyhow::Result<()> {
    const SOURCE: decdn_node::warming_allowance::SourceId =
        decdn_node::warming_allowance::SourceId::from_bytes([0xA1u8; 32]);
    const OP_BPS: u16 = 6000;
    const BUDGET: u64 = 1_000_000;

    let payload = vec![0x5Cu8; 64 * 1024];
    let (cache, hash, _cache_metrics, _origin_tmp, _cache_tmp) =
        empty_cache_with_fs_origin(&payload).await?;
    let (store, signer, deposit) = seeded_store()?;

    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);

    // Tag the blob to SOURCE with a speculative debit of the whole budget: the
    // source reads as spent until a serve credits it, and any positive margin
    // makes it available again. So `available` flips exactly when the aggregator
    // applies the credit, which is the signal this test waits on.
    let warming = Arc::new(decdn_node::warming_allowance::WarmingAllowance::new(
        BUDGET, 0,
    ));
    warming.debit_speculative(SOURCE, hash, BUDGET);
    anyhow::ensure!(
        !warming.available(SOURCE),
        "precondition: the speculative buy must leave the source spent"
    );

    let (warming_credit, creditor) = decdn_node::warming_allowance::spawn_warming_creditor(
        Arc::clone(&warming),
        Arc::clone(&metrics),
    );

    let handler = build_handler_limited_configured(
        server_id,
        &server_eth,
        &metrics,
        limiter,
        cache,
        store.clone(),
        RATE_PER_MB,
        16,
        |deps| {
            deps.pull_through = Some(Duration::from_secs(20));
            deps.warming_credit = warming_credit;
            support::set_operator_shares(deps, decdn_node::fee_shares::OperatorShares::new(OP_BPS));
        },
    )?;
    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let server_task = spawn_server(server_ep.clone(), handler);
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let ctx = pool_context(&client_ep, Arc::clone(&signer), deposit);

    let got = stream_fetch(
        &client_ep,
        target,
        &ctx,
        &stream_domain(),
        *hash.as_bytes(),
        0,
        now_us(),
        Duration::from_secs(20),
    )
    .await?;
    anyhow::ensure!(
        got.as_ref() == payload.as_slice(),
        "delivered bytes mismatch"
    );

    let mut credited = false;
    for _ in 0..500 {
        if warming.available(SOURCE) {
            credited = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    anyhow::ensure!(
        credited,
        "the serve credit never reached the ledger through the channel sink"
    );

    anyhow::ensure!(
        creditor.shutdown().await.is_ok(),
        "the aggregator must exit cleanly"
    );
    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// #1115 control: the SAME setup WITHOUT a client binding is refused. An
/// unauthenticated request names no lane, so the own-origin spine's admission
/// refuses it at the first proof, before the spine reads the outboard or any
/// range: pinning that the binding is what unlocks the reactive path.
#[tokio::test(flavor = "multi_thread")]
async fn unbound_client_fetch_is_refused_on_origin_only_blob() -> anyhow::Result<()> {
    let payload = vec![0x7Bu8; 64 * 1024];
    let (cache, hash, cache_metrics, _origin_tmp, _cache_tmp) =
        empty_cache_with_fs_origin(&payload).await?;
    let (store, signer, deposit) = seeded_store()?;
    let (target, _server_eth_addr, server_ep, server_task, _metrics) =
        spawn_pull_through_server(cache, Arc::clone(&store)).await?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    // No `with_client_binding`: `verified_client` stays `None`.
    let ctx = unbound_context(Arc::clone(&signer), deposit);

    match stream_fetch(
        &client_ep,
        target,
        &ctx,
        &stream_domain(),
        *hash.as_bytes(),
        0,
        now_us(),
        Duration::from_secs(20),
    )
    .await
    {
        Ok(_) => anyhow::bail!("unbound fetch of an origin-only blob must be refused"),
        Err(e) => anyhow::ensure!(
            e.to_string().contains("delivery refused"),
            "expected a delivery-refused error, got: {e}"
        ),
    }
    // The anti-griefing guarantee: an unauthorized request must not make the node
    // front upstream/origin work. Prove the gate refused BEFORE any origin
    // egress, not that it read the origin and then refused.
    anyhow::ensure!(
        cache_metrics.pull_through_bytes.get() == 0,
        "unbound request must not read the origin, got {} bytes",
        cache_metrics.pull_through_bytes.get()
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// #1116: a node with node→node pull-through DISABLED (the cache-only-operator
/// wiring: `[cache.origin]` set, `node_to_node_pull_through_enabled` off) still
/// reactively serves a blob present solely in its own filesystem origin to a
/// bound, pool-owning client, through the own-origin spine.
#[tokio::test(flavor = "multi_thread")]
async fn own_origin_serves_with_node_to_node_off() -> anyhow::Result<()> {
    let payload = vec![0x5Au8; 64 * 1024];
    let (cache, hash, cache_metrics, _origin_tmp, _cache_tmp) =
        empty_cache_with_fs_origin(&payload).await?;
    let (store, signer, deposit) = seeded_store()?;
    let (target, _server_eth_addr, server_ep, server_task, metrics) =
        spawn_fault_server(cache, Arc::clone(&store), FaultTiers::None).await?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let ctx = pool_context(&client_ep, Arc::clone(&signer), deposit);

    let got = stream_fetch(
        &client_ep,
        target,
        &ctx,
        &stream_domain(),
        *hash.as_bytes(),
        0,
        now_us(),
        Duration::from_secs(20),
    )
    .await?;
    anyhow::ensure!(
        got.as_ref() == payload.as_slice(),
        "delivered bytes mismatch"
    );
    assert_one_own_origin_read(&cache_metrics, &payload)?;
    support::assert_inbound_streams_ended(&metrics, 1, 0).await?;
    assert_first_byte_class(&metrics, "miss")?;

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// #1116 (window shadowing): with a node→node window origin armed, a whole-blob
/// request for a blob the operator holds in its OWN filesystem origin is served
/// from that origin. The window (peer) path, here deliberately
/// dead/unprovisioned, is never taken: had it been, the pull would hit the dead
/// origin and the fetch would be refused.
#[tokio::test(flavor = "multi_thread")]
async fn own_origin_preferred_over_peer_window_path() -> anyhow::Result<()> {
    let payload = vec![0x3Cu8; 64 * 1024];
    let (cache, hash, cache_metrics, _origin_tmp, _cache_tmp) =
        empty_cache_with_fs_origin(&payload).await?;
    let (store, signer, deposit) = seeded_store()?;
    let (target, _server_eth_addr, server_ep, server_task, _metrics) =
        spawn_fault_server(cache, Arc::clone(&store), FaultTiers::Window).await?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let ctx = pool_context(&client_ep, Arc::clone(&signer), deposit);

    let got = stream_fetch(
        &client_ep,
        target,
        &ctx,
        &stream_domain(),
        *hash.as_bytes(),
        0,
        now_us(),
        Duration::from_secs(20),
    )
    .await?;
    anyhow::ensure!(
        got.as_ref() == payload.as_slice(),
        "delivered bytes mismatch"
    );
    // The own origin is preferred (served) over the peer window path.
    assert_one_own_origin_read(&cache_metrics, &payload)?;

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// #1116: with node→node OFF, a bound fetch for a blob ABSENT from the node's
/// own origin (no `.meta`) cleanly terminates as a signed `NotFound`
/// (not a hang or a masked error): the presence read answers `Absent`, the spine
/// does not serve, and the miss falls through to a `CacheMiss`, since node→node
/// is the only further tier and it is off.
#[tokio::test(flavor = "multi_thread")]
async fn own_origin_absence_is_clean_cache_miss() -> anyhow::Result<()> {
    let spans = support::capture_spans();
    let payload = vec![0x2Bu8; 64 * 1024];
    let hash = support::register_payload(&payload);
    // A filesystem origin that does NOT contain the blob (empty dir), plus an
    // empty local store: a genuine miss.
    let origin_dir = tempfile::tempdir()?;
    let cache_dir = tempfile::tempdir()?;
    let origin = Arc::new(decdn_cache::FilesystemOrigin::new(origin_dir.path()).await?);
    let cache_metrics = Arc::new(CacheMetrics::default());
    let cache = CacheEngine::open_full(
        cache_dir.path(),
        vec![decdn_cache::test_util::root(origin)],
        16,
        PinnedHashes::empty(),
        RetryPolicy::default(),
        CircuitBreakerPolicy::default(),
        Some(Arc::clone(&cache_metrics)),
        Duration::ZERO,
    )
    .await?;
    let (store, signer, deposit) = seeded_store()?;
    let (target, _server_eth_addr, server_ep, server_task, metrics) =
        spawn_fault_server(cache, Arc::clone(&store), FaultTiers::None).await?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let ctx = pool_context(&client_ep, Arc::clone(&signer), deposit);

    match stream_fetch(
        &client_ep,
        target,
        &ctx,
        &stream_domain(),
        *hash.as_bytes(),
        0,
        now_us(),
        Duration::from_secs(20),
    )
    .await
    {
        Ok(_) => anyhow::bail!("a blob absent from the own origin must be refused"),
        // A GENUINE absence must still sign `NotFound` — the #1129 counterpart of
        // the hard-fault tests below. Pinned to the wire error (not just "refused")
        // so a future change that over-eagerly promotes clean misses to
        // `InternalError` fails here.
        Err(e) => anyhow::ensure!(
            e.to_string().contains("delivery refused") && e.to_string().contains("NotFound"),
            "expected a signed NotFound for a genuine absence, got: {e}"
        ),
    }
    // The own origin states no size for the blob, so the node fetches nothing
    // from it (it serves no origin blob it cannot size under a proof), and the
    // request falls through to a clean refusal because node→node is off, the
    // only further tier.
    anyhow::ensure!(
        cache_metrics.pull_through_bytes.get() == 0,
        "an origin with no size for the blob is not read from, got {} bytes",
        cache_metrics.pull_through_bytes.get()
    );
    // The inverse of the hard-fault tests, and the guard that makes the pair
    // airtight: a genuine absence must be metered as a cache miss and must NOT
    // trip the internal-error counter. Over-promoting clean misses would report a
    // healthy-but-empty node as broken and steer clients away from it.
    support::assert_inbound_failures_attributed(&metrics, 1).await?;
    assert_reject_reason(&metrics, 0, 1)?;
    // Authorized, but node-to-node is off and the origin states no size.
    assert_one_miss_line(&spans, hash, "no_pull_through", "cache_miss")?;

    shutdown([server_task], [&client_ep, &server_ep]).await?;

    // The refusal lands on the spans: the origin states no size, so no fill
    // tier runs and no origin walk starts, and the stream records a signed
    // `cache_miss` refusal.
    let key = hash.to_string();
    let field = |span: &support::CapturedSpan, name: &str| span.fields.get(name).cloned();
    let served = spans.matching("serve_stream", "hash", &key);
    let [serve] = served.as_slice() else {
        anyhow::bail!("expected one serve_stream span for the hash, got {served:?}");
    };
    anyhow::ensure!(
        field(serve, "outcome").as_deref() == Some("refused")
            && field(serve, "reason").as_deref() == Some("cache_miss"),
        "serve_stream: {serve:?}"
    );
    let fills = spans.matching("pull_through", "hash", &key);
    anyhow::ensure!(fills.is_empty(), "pull_through: {fills:?}");
    let walks = spans.matching("origin_pull", "hash", &key);
    anyhow::ensure!(walks.is_empty(), "origin_pull: {walks:?}");
    Ok(())
}

/// #2282: a miss on a node with no pull-through wired runs no fill tier and
/// refuses on the `no_pull_through` path, before any admission. A remote peer
/// reaches that path at will, so its refusal line is throttled: two misses
/// from one peer write one line.
#[tokio::test(flavor = "multi_thread")]
async fn a_miss_with_no_pull_through_refuses_on_a_throttled_line() -> anyhow::Result<()> {
    let spans = support::capture_spans();
    let payload = vec![0x5Au8; 64 * 1024];
    let hash = support::register_payload(&payload);
    let origin_dir = tempfile::tempdir()?;
    let cache_dir = tempfile::tempdir()?;
    let origin = Arc::new(decdn_cache::FilesystemOrigin::new(origin_dir.path()).await?);
    let cache_metrics = Arc::new(CacheMetrics::default());
    let cache = CacheEngine::open_full(
        cache_dir.path(),
        vec![decdn_cache::test_util::root(origin)],
        16,
        PinnedHashes::empty(),
        RetryPolicy::default(),
        CircuitBreakerPolicy::default(),
        Some(Arc::clone(&cache_metrics)),
        Duration::ZERO,
    )
    .await?;
    let (store, signer, deposit) = seeded_store()?;
    let (target, _server_eth_addr, server_ep, server_task, metrics) =
        spawn_fault_server(cache, Arc::clone(&store), FaultTiers::None).await?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    // No client binding: the request names no signer this node can hold a
    // lane for.
    let ctx = unbound_context(Arc::clone(&signer), deposit);
    for _ in 0..2 {
        match stream_fetch(
            &client_ep,
            target.clone(),
            &ctx,
            &stream_domain(),
            *hash.as_bytes(),
            0,
            now_us(),
            Duration::from_secs(20),
        )
        .await
        {
            Ok(_) => anyhow::bail!("an unbound miss must be refused"),
            Err(e) => anyhow::ensure!(
                e.to_string().contains("NotFound"),
                "expected a signed NotFound, got: {e}"
            ),
        }
    }
    // No fill tier ran: the own origin was never read.
    anyhow::ensure!(
        cache_metrics.pull_through_bytes.get() == 0,
        "an unbound request must not read the own origin, got {} bytes",
        cache_metrics.pull_through_bytes.get()
    );
    support::assert_inbound_failures_attributed(&metrics, 2).await?;
    assert_reject_reason(&metrics, 0, 2)?;
    let line = assert_one_miss_line(&spans, hash, "no_pull_through", "cache_miss")?;
    anyhow::ensure!(
        line.get("suppressed").map(String::as_str) == Some("0"),
        "the first line of a window suppresses nothing: {line:?}"
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// #2315: a sibling stream registers this request's lane after the request
/// resolved it as unknown. The own-origin spine answers before admission, so
/// the admission's lane read is the one that misses: it refuses `unknown_lane`
/// at the first proof, before the fill, and no origin egress is spent on the
/// request. The lane is live for the NEXT request: a second fetch on the same
/// binding is served.
#[tokio::test(flavor = "multi_thread")]
async fn lane_registered_mid_request_skips_the_own_origin_spine() -> anyhow::Result<()> {
    let payload = vec![0x6Du8; 64 * 1024];
    let hash = support::register_payload(&payload);
    let origin_dir = tempfile::tempdir()?;
    support::seed_origin_object(origin_dir.path(), &payload)?;
    let cache_dir = tempfile::tempdir()?;
    let origin = Arc::new(decdn_cache::FilesystemOrigin::new(origin_dir.path()).await?);
    let cache_metrics = Arc::new(CacheMetrics::default());
    let cache = CacheEngine::open_full(
        cache_dir.path(),
        vec![decdn_cache::test_util::root(origin)],
        16,
        PinnedHashes::empty(),
        RetryPolicy::default(),
        CircuitBreakerPolicy::default(),
        Some(Arc::clone(&cache_metrics)),
        Duration::ZERO,
    )
    .await?;
    // No lane in the store: the bound request resolves its lane as unknown.
    let store: Arc<dyn PoolStateStore> = Arc::new(MemoryPoolStateStore::new());
    let signer = Arc::new(PrivateKeySigner::random());
    let deposit = U256::from(10_000_000u64);
    let (target, _server_eth_addr, server_ep, server_task, metrics, handler) =
        spawn_fault_server_with_handler(cache, store, FaultTiers::None).await?;
    handler.register_lane_after_next_resolution(
        loopback_deployment(),
        fresh_lane(signer.address(), deposit),
    );

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let ctx = pool_context(&client_ep, Arc::clone(&signer), deposit);
    let stream_dom = stream_domain();
    let fetch = || {
        stream_fetch(
            &client_ep,
            target.clone(),
            &ctx,
            &stream_dom,
            *hash.as_bytes(),
            0,
            now_us(),
            Duration::from_secs(20),
        )
    };

    match fetch().await {
        Ok(_) => anyhow::bail!("a request whose lane was unknown at resolution must be refused"),
        Err(e) => anyhow::ensure!(
            format!("{e:#}").contains("NotFound"),
            "expected a NotFound refusal, got: {e:#}"
        ),
    }
    anyhow::ensure!(
        metric_line_present(&metrics.encode()?, "decdn_lanes_open 1"),
        "precondition: the armed lane must be registered mid-request"
    );
    anyhow::ensure!(
        cache_metrics.pull_through_bytes.get() == 0,
        "no fill tier may run for the request, got {} origin bytes",
        cache_metrics.pull_through_bytes.get()
    );
    anyhow::ensure!(
        metric_line_present(
            &metrics.encode()?,
            "decdn_serve_stream_rejected_unknown_lane_total 1"
        ),
        "the spine's admission must refuse on the unknown-lane arm"
    );

    // The registered lane is this binding's own: the next request resolves it
    // and is served.
    let served = fetch().await?;
    anyhow::ensure!(
        served == payload,
        "the next request must be served the blob"
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// Which node→node fill tiers a fault-test server arms (#1129). The own-origin
/// spine needs no arming: it serves whenever the node's own origin proves the
/// blob's size.
#[derive(Clone, Copy)]
enum FaultTiers {
    /// Cache-only operator: node→node OFF.
    None,
    /// An UNPROVISIONED node→node window origin (a dead peer path that cleanly
    /// misses): exercises a fault surviving a fall-through.
    Window,
}

/// Spawn a serve handler over `cache` with the given fill tiers armed, returning
/// the server `Metrics` so a test can assert the per-reason reject counter.
///
/// The counter is not a nicety here: the wire error is deliberately lossy (seven
/// distinct reject reasons collapse to the single `NotFound` code), so the
/// per-reason metric is the ONLY server-side place the true cause is observable —
/// which is exactly the signal an operator needs while their origin is down.
async fn spawn_fault_server(
    cache: CacheEngine,
    store: Arc<dyn PoolStateStore>,
    tiers: FaultTiers,
) -> anyhow::Result<(
    EndpointAddr,
    Address,
    Endpoint,
    tokio::task::JoinHandle<()>,
    Arc<Metrics>,
)> {
    let (target, server_eth_addr, server_ep, server_task, metrics, _handler) =
        spawn_fault_server_with_handler(cache, store, tiers).await?;
    Ok((target, server_eth_addr, server_ep, server_task, metrics))
}

/// [`spawn_fault_server`], also returning the serving `ClientHandler` so a test
/// can arm its test-support seams.
async fn spawn_fault_server_with_handler(
    cache: CacheEngine,
    store: Arc<dyn PoolStateStore>,
    tiers: FaultTiers,
) -> anyhow::Result<(
    EndpointAddr,
    Address,
    Endpoint,
    tokio::task::JoinHandle<()>,
    Arc<Metrics>,
    Arc<ClientHandler>,
)> {
    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);
    let handler = build_handler_limited_configured(
        server_id,
        &server_eth,
        &metrics,
        limiter,
        cache,
        store,
        RATE_PER_MB,
        16,
        |deps| match tiers {
            FaultTiers::None => {}
            FaultTiers::Window => {
                deps.pull_through_origin =
                    Some(Arc::new(decdn_node::node_origin::NodeOrigin::new()));
            }
        },
    )?;
    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let server_task = spawn_server(server_ep.clone(), Arc::clone(&handler));
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);
    Ok((
        target,
        server_eth.address(),
        server_ep,
        server_task,
        metrics,
        handler,
    ))
}

/// Assert the serve-reject counters recorded exactly one refusal, of `reason`.
/// Pins BOTH directions — the reason fired and its sibling did not — so a change
/// that over-promotes clean misses to `InternalError` (which would decline
/// every miss on a healthy node) fails just as loudly as one that under-reports a fault.
fn assert_reject_reason(
    metrics: &Arc<Metrics>,
    internal_error: u64,
    cache_miss: u64,
) -> anyhow::Result<()> {
    let encoded = metrics.encode()?;
    for (name, want) in [
        (
            "decdn_serve_stream_rejected_internal_error_total",
            internal_error,
        ),
        ("decdn_serve_stream_rejected_cache_miss_total", cache_miss),
    ] {
        let line = format!("{name} {want}");
        anyhow::ensure!(
            metric_line_present(&encoded, &line),
            "expected metric line `{line}`; counters were:\n{}",
            encoded
                .lines()
                .filter(|l| l.starts_with("decdn_serve_stream_rejected"))
                .collect::<Vec<_>>()
                .join("\n")
        );
    }
    Ok(())
}

/// Assert the serve handler logged exactly one serve-miss refusal line for
/// `hash`, on `path` with `reason` (#2282), and return its fields. The wire
/// error and the counters do not name the path, so the line is the only place
/// a mis-routed exit shows.
fn assert_one_miss_line(
    spans: &support::SpanCapture,
    hash: decdn_cache::Hash,
    path: &str,
    reason: &str,
) -> anyhow::Result<std::collections::HashMap<String, String>> {
    let lines = spans.events(
        "serve-miss: refusing the request",
        "hash",
        &hash.to_string(),
    );
    let [line] = lines.as_slice() else {
        anyhow::bail!("expected one serve-miss refusal line for the hash, got {lines:?}");
    };
    anyhow::ensure!(
        line.get("path").map(String::as_str) == Some(path)
            && line.get("reason").map(String::as_str) == Some(reason),
        "expected path={path} reason={reason}: {line:?}"
    );
    Ok(line.clone())
}

/// An origin that always fails with a TRANSIENT backend error: the shape of an
/// S3 5xx that survives retry exhaustion, an open circuit breaker, or an fs I/O
/// fault. A fault is NOT an absence: the blob may well exist and be servable
/// once the origin recovers (#1129).
///
/// It is the operator's own HTTP backend, and its `.meta` read fails, so
/// `CacheEngine::origin_presence` answers `Fault`. `hits` counts the failed
/// reads.
#[derive(Debug)]
struct FailingOrigin {
    hits: Arc<std::sync::atomic::AtomicUsize>,
}

impl FailingOrigin {
    /// Count one failed read and return its transient error.
    fn outage(&self) -> decdn_cache::OriginPullError {
        self.hits.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        decdn_cache::OriginPullError::Transient(anyhow::anyhow!(
            "synthetic origin outage (HTTP 503)"
        ))
    }
}

impl decdn_cache::Origin for FailingOrigin {
    fn read_prefix(
        &self,
        _key: &str,
        _max: u64,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<Option<bytes::Bytes>, decdn_cache::OriginPullError>,
                > + Send
                + '_,
        >,
    > {
        let result = Err(self.outage());
        Box::pin(async move { result })
    }

    fn read_range(
        &self,
        _key: &str,
        _req: decdn_cache::OriginRangeRequest,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<decdn_cache::OriginRangeFetch, decdn_cache::OriginPullError>,
                > + Send
                + '_,
        >,
    > {
        let result = Err(self.outage());
        Box::pin(async move { result })
    }

    fn kind(&self) -> decdn_cache::OriginKind {
        decdn_cache::OriginKind::Http
    }
}

/// A cache whose sole configured origin is a [`FailingOrigin`]. The local
/// store starts empty, so a serve request is a miss that meets the fault.
async fn empty_cache_with_failing_origin(
    payload: &[u8],
) -> anyhow::Result<(
    CacheEngine,
    decdn_cache::Hash,
    Arc<std::sync::atomic::AtomicUsize>,
    tempfile::TempDir,
)> {
    let hash = support::register_payload(payload);
    let cache_dir = tempfile::tempdir()?;
    let hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let origin = Arc::new(FailingOrigin {
        hits: Arc::clone(&hits),
    });
    let cache = CacheEngine::open_full(
        cache_dir.path(),
        vec![decdn_cache::test_util::root(origin)],
        16,
        PinnedHashes::empty(),
        RetryPolicy::default(),
        CircuitBreakerPolicy::default(),
        Some(Arc::new(CacheMetrics::default())),
        Duration::ZERO,
    )
    .await?;
    anyhow::ensure!(!cache.has(hash).await?, "cache store must start empty");
    Ok((cache, hash, hits, cache_dir))
}

/// #1129: a cache-only operator (node→node OFF) whose OWN origin faults on the
/// `.meta` read must refuse `Declined` (reason `InternalError`), NOT a
/// signed `NotFound`.
///
/// The refusal is EIP-712 signed, so `NotFound` is an authoritative, attributable
/// claim that the blob does not exist. Signing it during a transient S3 outage
/// tells paying clients to stop asking for a blob the node will serve fine once
/// the origin recovers.
#[tokio::test(flavor = "multi_thread")]
async fn own_origin_fault_is_internal_error_not_signed_not_found() -> anyhow::Result<()> {
    let payload = vec![0x7Eu8; 64 * 1024];
    let (cache, hash, origin_hits, _cache_tmp) = empty_cache_with_failing_origin(&payload).await?;
    let (store, signer, deposit) = seeded_store()?;
    let (target, _server_eth_addr, server_ep, server_task, metrics) =
        spawn_fault_server(cache, Arc::clone(&store), FaultTiers::None).await?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let ctx = pool_context(&client_ep, Arc::clone(&signer), deposit);

    match stream_fetch(
        &client_ep,
        target,
        &ctx,
        &stream_domain(),
        *hash.as_bytes(),
        0,
        now_us(),
        Duration::from_secs(20),
    )
    .await
    {
        Ok(_) => anyhow::bail!("a hard origin fault must not deliver"),
        Err(e) => {
            let msg = e.to_string();
            anyhow::ensure!(
                msg.contains("Declined"),
                "a hard origin fault must surface as Declined (InternalError), got: {e}"
            );
            anyhow::ensure!(
                !msg.contains("NotFound"),
                "a hard origin fault must NOT sign an authoritative NotFound, got: {e}"
            );
        }
    }
    anyhow::ensure!(
        origin_hits.load(std::sync::atomic::Ordering::SeqCst) > 0,
        "the failing origin should have been consulted (proving the fault came from \
         the origin's presence read, not a short-circuit before it)"
    );
    // The operator-facing half: the reject is metered as an internal error, NOT as a
    // cache miss. Without this the wire assertion above still passes while the
    // dashboard reports an origin outage as an empty cache.
    support::assert_inbound_failures_attributed(&metrics, 1).await?;
    assert_reject_reason(&metrics, 1, 0)?;

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// #1129, the arm most likely to regress: with node→node ON, a fault on the
/// node's OWN origin must survive the fall-through to the node→node window tier.
///
/// Falling through after an own-origin fault is correct: a peer may legitimately
/// still serve. But the window origin here is unprovisioned (a dead peer path), so
/// it cleanly misses; the terminal refusal must still be `InternalError`, because a
/// later clean miss must not launder the earlier fault back into a signed
/// `NotFound`. This is what `fault_seen` threading exists to prevent.
#[tokio::test(flavor = "multi_thread")]
async fn own_origin_fault_survives_fallthrough_to_the_window_tier() -> anyhow::Result<()> {
    let spans = support::capture_spans();
    let payload = vec![0x3Du8; 64 * 1024];
    let (cache, hash, origin_hits, _cache_tmp) = empty_cache_with_failing_origin(&payload).await?;
    let (store, signer, deposit) = seeded_store()?;
    let (target, _server_eth_addr, server_ep, server_task, metrics) =
        spawn_fault_server(cache, Arc::clone(&store), FaultTiers::Window).await?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let ctx = pool_context(&client_ep, Arc::clone(&signer), deposit);

    match stream_fetch(
        &client_ep,
        target,
        &ctx,
        &stream_domain(),
        *hash.as_bytes(),
        0,
        now_us(),
        Duration::from_secs(20),
    )
    .await
    {
        Ok(_) => anyhow::bail!("a hard origin fault must not deliver"),
        Err(e) => {
            let msg = e.to_string();
            anyhow::ensure!(
                msg.contains("Declined"),
                "an own-origin fault must still surface as InternalError after the \
                 node→node tier cleanly misses, got: {e}"
            );
            anyhow::ensure!(
                !msg.contains("NotFound"),
                "the window tier's clean miss must not overwrite the own-origin fault \
                 with a signed NotFound, got: {e}"
            );
        }
    }
    anyhow::ensure!(
        origin_hits.load(std::sync::atomic::Ordering::SeqCst) > 0,
        "the failing own origin should have been consulted before the window tier"
    );
    support::assert_inbound_failures_attributed(&metrics, 1).await?;
    assert_reject_reason(&metrics, 1, 0)?;
    // The unprovisioned window origin has no provider to open: a clean pull-leg
    // miss, refused as `internal_error` because the own-origin fault is latched.
    let line = assert_one_miss_line(&spans, hash, "pull_leg_miss", "internal_error")?;
    anyhow::ensure!(
        line.get("cause").map(String::as_str) == Some("clean_miss"),
        "pull-leg miss cause: {line:?}"
    );
    // An unprovisioned pull leg builds no candidate list, and the line says so
    // (#2366).
    anyhow::ensure!(
        line.get("source").map(String::as_str) == Some("none")
            && line.get("discovered").map(String::as_str) == Some("0")
            && line.get("handshakes").map(String::as_str) == Some("0"),
        "pull-leg miss trail: {line:?}"
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// End-to-end coverage for the load-shed gate's two `Err` branches in
/// `serve_stream` (dispatch.rs): the cache-miss admission call refuses with
/// `ServeRejectReason::LoadShedMiss`, and the cache-hit admission call refuses
/// with `ServeRejectReason::LoadShedHit`. Both collapse to the same signed wire
/// `NotFound` a paying client sees. The policy's own admit/shed arithmetic
/// already has unit coverage in `load_shed::resource_pressure`; what these two
/// tests add is proof the handler actually wires a shed `Err` into the exact
/// on-wire refusal, through a real loopback connection and a real bound
/// request.
///
/// Both tests pre-set the controller's counters before the client ever
/// connects, so the shed decision is already fixed at admission time — no
/// timing or concurrency race is involved.
///
/// A hash the node genuinely lacks: the request lands on the cache-miss
/// admission call. The node's concurrency ceiling is pre-occupied by a held
/// slot, so it is already at its one-slot high-water mark.
#[tokio::test(flavor = "multi_thread")]
async fn cache_miss_refused_under_concurrency_pressure() -> anyhow::Result<()> {
    let (cache, _cache_tmp) = empty_cache().await?;

    let signer = Arc::new(PrivateKeySigner::random());
    let store = Arc::new(MemoryPoolStateStore::new());
    store.record(&fresh_lane(signer.address(), U256::from(10_000_000u64)))?;
    let store_dyn: Arc<dyn PoolStateStore> = store.clone();

    // Concurrency high-water mark of 1: pre-occupying one slot before the
    // client connects puts the node at capacity for every request that follows.
    let shed = decdn_node::load_shed::LoadShedController::from_config(
        &decdn_common::config::ResolvedLoadShed {
            policy: decdn_common::config::LoadShedPolicyKind::ResourcePressure,
            egress_budget_mbps: 0,
            max_concurrent_serves_high: 1,
            max_concurrent_serves_low: 0,
            per_client_serve_cap: 0,
        },
    );
    let held = shed.acquire(B256::repeat_byte(0xAA));

    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);
    let handler = build_handler_configured(
        server_id,
        &server_eth,
        &metrics,
        limiter,
        cache,
        store_dyn,
        RATE_PER_MB,
        |deps| {
            deps.shed = Arc::clone(&shed);
        },
    )?;
    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let server_task = spawn_server(server_ep.clone(), handler);
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);

    let client_sk = fresh_key();
    let client_node_id = B256::from(*client_sk.public().as_bytes());
    let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;
    let conn = client_ep
        .connect(target, ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let ext = binding_ext(&signer, client_node_id)?;

    // A hash the empty cache never has: the cache-miss admission branch.
    let miss_hash = support::register_payload(b"load-shed test: never cached");
    let (refusal, refusal_ext) =
        open_expecting_refusal(&conn, *miss_hash.as_bytes(), Some(&ext)).await?;
    anyhow::ensure!(
        !refusal.body.ok,
        "a cache-miss request must be shed while the node is at its concurrency ceiling"
    );
    anyhow::ensure!(
        matches!(
            refusal_ext.error(),
            Some(decdn_protocol::client::StreamError::NotFound)
        ),
        "expected the collapsed NotFound wire code, got {:?}",
        refusal_ext.error()
    );

    // Release the held slot only after the refusal is observed, so the shed
    // decision above is provably driven by the pre-occupied slot.
    drop(held);
    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// A hash the node already has cached: the open answers before admission, and
/// the load-shed gate runs at admission, at the payer's first proof.
/// Concurrency never trips (the high/low water marks are far above anything
/// this test does); only the egress ceiling is saturated, which
/// `ResourcePressure` sheds regardless of the pressure latch (it also sheds
/// hits, unlike the concurrency gate above). The shed refusal rides in a
/// `StreamError` before any `ChunkData`.
#[tokio::test(flavor = "multi_thread")]
async fn cache_hit_refused_under_egress_saturation() -> anyhow::Result<()> {
    let payload = b"load-shed test: a blob the node already has cached".to_vec();
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;

    let signer = Arc::new(PrivateKeySigner::random());
    let store = Arc::new(MemoryPoolStateStore::new());
    store.record(&fresh_lane(signer.address(), U256::from(10_000_000u64)))?;
    let store_dyn: Arc<dyn PoolStateStore> = store.clone();

    let shed = decdn_node::load_shed::LoadShedController::from_config(
        &decdn_common::config::ResolvedLoadShed {
            policy: decdn_common::config::LoadShedPolicyKind::ResourcePressure,
            egress_budget_mbps: 1, // 1 Mbps = 125_000 B/s ceiling
            max_concurrent_serves_high: 10_000,
            max_concurrent_serves_low: 9_000,
            per_client_serve_cap: 0,
        },
    );
    // Pre-feed the egress meter over budget before the client ever connects,
    // so the instant rate the handler samples at admission time is already
    // fixed above the ceiling.
    shed.record_egress(1_000_000);
    let sampled = shed.sample_egress(1);
    anyhow::ensure!(
        sampled >= 125_000,
        "instant egress rate must be at/above the 1 Mbps ceiling, got {sampled}"
    );

    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);
    let handler = build_handler_configured(
        server_id,
        &server_eth,
        &metrics,
        limiter,
        cache,
        store_dyn,
        RATE_PER_MB,
        |deps| {
            deps.shed = Arc::clone(&shed);
        },
    )?;
    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let server_task = spawn_server(server_ep.clone(), handler);
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);

    let client_sk = fresh_key();
    let client_node_id = B256::from(*client_sk.public().as_bytes());
    let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;
    let conn = client_ep
        .connect(target, ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let ext = binding_ext(&signer, client_node_id)?;

    let refusal = request_refused_at_first_proof(
        &conn,
        &whole_blob_request(*hash.as_bytes()),
        Some(&ext),
        &signer,
    )
    .await?;
    anyhow::ensure!(
        refusal == StreamError::NotFound,
        "a cache-hit request must be shed while measured egress is at the configured ceiling \
         with the collapsed NotFound wire code, got {refusal:?}"
    );

    // The availability gate counts ahead of the shed gate, so a serve the shed
    // refuses still records the hit it refused. This is the only assertion in
    // the suite that pins that ordering: every other test runs a permissive
    // limiter, so moving the bump inside the `Ok(slot)` arm would pass all of
    // them while making the fleet hit-rate panel collapse under exactly the
    // pressure it exists to survive.
    support::assert_inbound_failures_attributed(&metrics, 1).await?;
    let encoded = metrics.encode()?;
    anyhow::ensure!(
        metric_line_present(&encoded, "decdn_serve_cache_hit_total 1"),
        "a shed-refused cache hit must still count as a hit:\n{encoded}"
    );
    anyhow::ensure!(
        metric_line_present(
            &encoded,
            "decdn_serve_stream_rejected_load_shed_hit_total 1"
        ),
        "the shed refusal keeps its own reason counter:\n{encoded}"
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Hostile-client and hostile-server paths (#1562)
//
// The payment-fault tests reuse [`StalledDelivery`] / the raw pipelined stream
// helpers to reimplement the payer half by hand, so a test chooses exactly which
// malformed proof it sends and when. The client-side detection tests instead run
// the real [`stream_fetch`] requester against [`serve_lying_stream`], a raw
// server that signs a valid `StreamResponse` and then misbehaves on the byte
// stream. Both extend the honest scaffolding above rather than duplicating it.
// ---------------------------------------------------------------------------

/// Sign a cumulative voucher carrying an explicit `(bytes_delivered, amount)` and
/// write it to `send`. Unlike [`pay_cumulative`] (which prices `amount` at the
/// quoted rate) this hands the caller both fields, so a test can inject a voucher
/// that regresses or diverges from the lane watermark. Signed correctly by the
/// lane's pinned key, so the node's signature recovery passes and the reject is
/// decided by the watermark checks.
async fn send_signed_voucher(
    send: &mut SendStream,
    signer: &PrivateKeySigner,
    bytes_delivered: u64,
    amount: U256,
) -> anyhow::Result<()> {
    let voucher = Voucher {
        pool_id: pool_id(),
        signer: signer.address(),
        provider: operator_addr(),
        amount,
        bytes_delivered: U256::from(bytes_delivered),
        chain_root: B256::ZERO,
        chunk_price: U256::ZERO,
    }
    .sign(signer, &payment_domain())
    .map_err(|e| anyhow::anyhow!("sign voucher: {e}"))?;
    write_client_msg(
        send,
        &ClientMessage::Voucher(support::wire_voucher_with_share(&voucher)?),
    )
    .await
}

/// Write a voucher whose signature bytes do not recover to any point (`r == s ==
/// 0`, the canonical unrecoverable case) so the node rejects it `BadSignature`
/// (`VoucherError::InvalidSignature`).
///
/// It is derived from a real, correctly-priced voucher and only its signature is
/// zeroed, so the length still clears the wire `validate()` gate — the reject is
/// the recovery failing, not a malformed frame. A hostile payer is not bound by
/// our constructors, so the forgery is modelled on the wire.
async fn send_unrecoverable_voucher(
    send: &mut SendStream,
    signer: &PrivateKeySigner,
    bytes_delivered: u64,
) -> anyhow::Result<()> {
    let amount = min_payment(bytes_delivered, RATE_PER_MB);
    let voucher = Voucher {
        pool_id: pool_id(),
        signer: signer.address(),
        provider: operator_addr(),
        amount,
        bytes_delivered: U256::from(bytes_delivered),
        chain_root: B256::ZERO,
        chunk_price: U256::ZERO,
    }
    .sign(signer, &payment_domain())
    .map_err(|e| anyhow::anyhow!("sign voucher: {e}"))?;
    let mut wire = signed_to_wire_voucher(&voucher)?;
    // Keep the length (so `Voucher::validate` passes) but blank the bytes: `r ==
    // s == 0` parses structurally yet recovers to nothing → `InvalidSignature`.
    wire.signature = vec![0u8; wire.signature.len()];
    write_client_msg(send, &ClientMessage::Voucher(wire)).await
}

/// Read past any in-flight `ChunkData` to the node's mid-stream `VoucherRejected`,
/// returning its reason and whether a wallet-less-resume [`WatermarkBundle`] rode
/// along. The bundle-carrying twin of [`expect_reject`], which asserts the bundle
/// is absent; a watermark-regression reject on a lane with an accepted voucher
/// carries one (#1481 §5), so this hands the flag back for the caller to assert.
async fn read_voucher_reject(recv: &mut RecvStream) -> anyhow::Result<(VoucherRejectReason, bool)> {
    loop {
        let msg = tokio::time::timeout(Duration::from_secs(10), read_client_msg(recv))
            .await
            .map_err(|_| anyhow::anyhow!("node never answered with a rejection"))??;
        match msg {
            ClientMessage::ChunkData(_) => {}
            ClientMessage::StreamError(StreamError::VoucherRejected { reason, bundle }) => {
                return Ok((reason, bundle.is_some()));
            }
            other => anyhow::bail!("expected a VoucherRejected, got {other:?}"),
        }
    }
}

/// Assert `recv` ends in a clean FIN with no further bytes: the server finished
/// the stream in-band. A reset, a connection loss, or a trailing frame fails it.
async fn assert_stream_finished(recv: &mut RecvStream) -> anyhow::Result<()> {
    let rest = tokio::time::timeout(Duration::from_secs(5), recv.read_to_end(4096))
        .await?
        .map_err(|e| anyhow::anyhow!("expected a clean FIN, got {e}"))?;
    anyhow::ensure!(
        rest.is_empty(),
        "expected a clean FIN, got {} more bytes",
        rest.len()
    );
    Ok(())
}

/// Assert `recv` observes a QUIC reset (or connection close) carrying `code`,
/// with no readable frame first. The
/// stream-cap shed resets with [`decdn_protocol::APP_ERR_RATE_LIMITED`] and signs
/// no `StreamResponse`, so a returned frame is itself the failure.
async fn assert_stream_reset(recv: &mut RecvStream, code: u32) -> anyhow::Result<()> {
    let expected = VarInt::from_u32(code);
    match recv.read_to_end(4096).await {
        Err(ReadToEndError::Read(ReadError::Reset(got))) if got == expected => Ok(()),
        Err(ReadToEndError::Read(ReadError::ConnectionLost(
            ConnectionError::ApplicationClosed(ApplicationClose { error_code, .. }),
        ))) if error_code == expected => Ok(()),
        Ok(bytes) => anyhow::bail!(
            "expected a reset carrying {code:#x}, but the server sent {} bytes (it signed a \
             response instead of shedding)",
            bytes.len()
        ),
        other => anyhow::bail!("expected a reset carrying {code:#x}, got {other:?}"),
    }
}

/// An underpaying closing voucher (correct cumulative bytes, an amount far below
/// the quoted-rate minimum) stops delivery with a clean `Underpaid` rejection
/// (ADR 003 §Chunk Cadence). The lane has accepted no voucher yet, so there
/// is no watermark to hand back and the rejection carries no bundle. The money
/// half: the lane watermark never advances, so the underpaid bytes are never
/// credited.
#[tokio::test(flavor = "multi_thread")]
async fn underpaying_closing_voucher_fails_the_stream_and_credits_nothing() -> anyhow::Result<()> {
    // Under one credit-window floor (1 chunk) so the delivery has exactly one
    // (closing) voucher, but large enough that the quoted-rate minimum is well
    // above 1 — so `amount = 1` is an unambiguous underpayment, not a rounding tie.
    let payload = vec![0x7Eu8; 768 * 1024];
    let fx = idle_fixture(&payload, Duration::from_secs(30)).await?;
    let blob = fx.blob(0)?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let conn = client_ep
        .connect(fx.target.clone(), ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let client_node_id = B256::from(*client_ep.id().as_bytes());
    let ext = binding_ext(&fx.client_signer, client_node_id)?;
    let mut stalled = stall_delivery_at_closing_voucher(
        &conn,
        *blob.hash.as_bytes(),
        blob.wire_bytes,
        Some(&ext),
    )
    .await?;

    // The full byte count, but one base unit of payment: `min_payment` for the
    // whole delivery is far above 1, so this underpays the delivered span.
    let owed = min_payment(blob.wire_bytes, RATE_PER_MB);
    anyhow::ensure!(
        owed > U256::from(1u64),
        "fixture must owe more than one base unit for the underpay to be unambiguous"
    );
    let reply = stalled
        .send_cumulative_voucher(&fx.client_signer, blob.wire_bytes, U256::from(1u64))
        .await?;
    anyhow::ensure!(
        matches!(
            reply,
            ClientMessage::StreamError(StreamError::VoucherRejected {
                reason: VoucherRejectReason::Underpaid,
                bundle: None,
            })
        ),
        "an underpaying voucher on a fresh lane must draw a bundle-less Underpaid, got {reply:?}"
    );

    // The withholding is not merely refused — nothing is credited. The lane
    // watermark stays at zero, so the underpaid bytes cannot be settled later.
    let persisted = fx.store.load_all()?;
    if let Some(lane) = persisted.first() {
        anyhow::ensure!(
            lane.last_bytes_delivered() == U256::ZERO,
            "an underpaid stream must not advance the lane watermark, got {}",
            lane.last_bytes_delivered()
        );
        anyhow::ensure!(
            lane.last_amount() == U256::ZERO,
            "an underpaid stream must credit no amount, got {}",
            lane.last_amount()
        );
    }

    shutdown([fx.server_task], [&client_ep, &fx.server_ep]).await?;
    Ok(())
}

/// Drive a raw pipelined stream to the point where one interval has been paid,
/// accepted and delivered, and the server waits for the next interval's voucher — the shared setup
/// for the two "hostile proof after an accepted voucher" tests. Returns the live
/// stream halves plus the client endpoint / server task to tear down.
struct MidStreamAfterAccept {
    send: SendStream,
    recv: RecvStream,
    signer: Arc<PrivateKeySigner>,
    store: Arc<dyn PoolStateStore>,
    metrics: Arc<Metrics>,
    handler: Arc<ClientHandler>,
    conn: Connection,
    client_ep: Endpoint,
    server_ep: Endpoint,
    server_task: tokio::task::JoinHandle<()>,
}

async fn drive_to_second_interval_awaiting_voucher() -> anyhow::Result<MidStreamAfterAccept> {
    // 16 MiB: many intervals, so a reject after interval 2 lands with plenty of
    // blob still undelivered — genuinely mid-stream, not the closing voucher.
    let payload = vec![0x9Cu8; 16 * 1024 * 1024];
    let (cache, hash, cache_tmp) = cache_with_blob(&payload).await?;
    std::mem::forget(cache_tmp); // keep the cache dir for the connection's life
    let (store, signer, _deposit) = seeded_store()?;

    let (target, _server_eth, server_ep, server_task, metrics, handler) =
        spawn_fault_server_with_handler(cache, Arc::clone(&store), FaultTiers::None).await?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let conn = client_ep
        .connect(target, ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let client_node_id = B256::from(*client_ep.id().as_bytes());
    let ext = binding_ext(&signer, client_node_id)?;
    let (mut send, mut recv) = open_paid_stream(&conn, *hash.as_bytes(), Some(&ext)).await?;

    // Interval 1 is paid ahead and accepted: the server sends only against
    // credit, so reading interval 1 is itself the proof of acceptance. The
    // server then waits for interval 2's voucher, which is where the hostile
    // proof is injected.
    pay_cumulative(&mut send, &signer, HARNESS_INTERVAL_BYTES).await?;
    read_exact_chunks(&mut recv, HARNESS_INTERVAL_BYTES).await?;

    Ok(MidStreamAfterAccept {
        send,
        recv,
        signer,
        store,
        metrics,
        handler,
        conn,
        client_ep,
        server_ep,
        server_task,
    })
}

/// Assert the one stream of `metrics` stopped because the node dropped its lane:
/// the stop counts on its own reason and never as the payer's fault.
async fn assert_stopped_on_a_dropped_lane(metrics: &Metrics) -> anyhow::Result<()> {
    support::assert_inbound_failures_attributed(metrics, 1).await?;
    for (name, want) in [
        ("decdn_serve_stream_midstream_lane_dropped_total", 1),
        ("decdn_serve_stream_midstream_signer_cap_exhausted_total", 0),
        ("decdn_serve_stream_voucher_rejected_total", 0),
    ] {
        let got = counter(metrics, name)?;
        anyhow::ensure!(got == want, "{name}: expected {want}, got {got}");
    }
    Ok(())
}

/// #3291: a voucher that arrives after the node dropped the stream's lane is not
/// taken, and does not write the lane's row back.
#[tokio::test(flavor = "multi_thread")]
async fn a_voucher_on_a_dropped_lane_stops_the_stream_and_leaves_no_row() -> anyhow::Result<()> {
    let mut fx = drive_to_second_interval_awaiting_voucher().await?;
    let signer = fx.signer.address();
    fx.handler.forget_lane(lane_id(signer)).await?;

    pay_cumulative(&mut fx.send, &fx.signer, 2 * HARNESS_INTERVAL_BYTES).await?;
    expect_reject(&mut fx.recv, VoucherRejectReason::SignerCapExhausted).await?;
    assert_stream_finished(&mut fx.recv).await?;

    anyhow::ensure!(
        fx.store.get(lane_key(signer))?.is_none(),
        "the dropped lane's row stays gone"
    );
    assert_stopped_on_a_dropped_lane(&fx.metrics).await?;
    anyhow::ensure!(
        counter(&fx.metrics, "decdn_vouchers_received_total")? == 1,
        "only the voucher before the drop was taken"
    );

    fx.conn.close(0u32.into(), b"done");
    shutdown([fx.server_task], [&fx.client_ep, &fx.server_ep]).await?;
    Ok(())
}

/// #3291: a stream that holds a dropped lane does not pay into the lane that a
/// new capability registered in its place.
#[tokio::test(flavor = "multi_thread")]
async fn a_voucher_for_a_dropped_lane_leaves_its_replacement_alone() -> anyhow::Result<()> {
    let mut fx = drive_to_second_interval_awaiting_voucher().await?;
    let signer = fx.signer.address();
    fx.handler.forget_lane(lane_id(signer)).await?;
    fx.handler.register_lane(
        loopback_deployment(),
        fresh_lane(signer, U256::from(10_000_000u64)),
    )?;

    pay_cumulative(&mut fx.send, &fx.signer, 2 * HARNESS_INTERVAL_BYTES).await?;
    expect_reject(&mut fx.recv, VoucherRejectReason::SignerCapExhausted).await?;

    let row = fx
        .store
        .get(lane_key(signer))?
        .ok_or_else(|| anyhow::anyhow!("the new lane keeps its row"))?;
    anyhow::ensure!(
        row.last_amount() == U256::ZERO,
        "the old stream paid {} into the new lane",
        row.last_amount()
    );
    assert_stopped_on_a_dropped_lane(&fx.metrics).await?;

    fx.conn.close(0u32.into(), b"done");
    shutdown([fx.server_task], [&fx.client_ep, &fx.server_ep]).await?;
    Ok(())
}

/// #3291: the reveal path refuses a dropped lane as the voucher path does. The
/// first reveal buys a chunk, so the stream is anchored when the lane goes.
#[tokio::test(flavor = "multi_thread")]
async fn a_reveal_on_a_dropped_lane_stops_the_stream_and_leaves_no_row() -> anyhow::Result<()> {
    let payload = vec![0x4Eu8; 8 * 1024 * 1024];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let (store, signer, _deposit) = seeded_store()?;
    let (target, _server_eth, server_ep, server_task, metrics, handler) =
        spawn_fault_server_with_handler(cache, Arc::clone(&store), FaultTiers::None).await?;
    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let conn = client_ep
        .connect(target, ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let ext = binding_ext(&signer, B256::from(*client_ep.id().as_bytes()))?;
    let (mut send, mut recv) = open_paid_stream(&conn, *hash.as_bytes(), Some(&ext)).await?;
    open_chain(&mut send, &signer, chain_root(), RATE_PER_MB, U256::ZERO, 0).await?;
    release(&mut send, 1).await?;
    read_exact_chunks(&mut recv, HARNESS_INTERVAL_BYTES).await?;

    handler.forget_lane(lane_id(signer.address())).await?;
    release(&mut send, 2).await?;
    expect_reject(&mut recv, VoucherRejectReason::SignerCapExhausted).await?;
    assert_stream_finished(&mut recv).await?;

    anyhow::ensure!(
        store.get(lane_key(signer.address()))?.is_none(),
        "the dropped lane's row stays gone"
    );
    assert_stopped_on_a_dropped_lane(&metrics).await?;
    anyhow::ensure!(
        counter(&metrics, "decdn_preimage_reveals_received_total")? == 1,
        "only the reveal before the drop was taken"
    );

    conn.close(0u32.into(), b"done");
    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// A stream with credit left sends no proof after its lane goes, so the lane
/// re-check stops it. The check looks for the stream's own lane: a new lane under
/// the same key does not keep the old stream alive.
#[tokio::test(flavor = "multi_thread")]
async fn the_recheck_stops_a_paid_ahead_stream_on_a_dropped_lane() -> anyhow::Result<()> {
    let payload = vec![0x4Fu8; 16 * 1024 * 1024];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let signer = Arc::new(PrivateKeySigner::random());
    let view = Arc::new(FixedRemainingPoolView {
        owner: operator_addr(),
        remaining: closing_pool_remaining(),
    });
    let store = closing_pool_store(&signer)?;
    let (target, server_ep, server_task, metrics, handler) = spawn_pool_view_server_with_handler(
        cache,
        store,
        view,
        Duration::ZERO,
        U256::from(HARNESS_CHUNK_COST),
    )
    .await?;
    // The client's receive window is far under the credit it buys, so the node
    // cannot send that credit before the lane goes.
    let client_ep = Endpoint::builder(iroh::endpoint::presets::Minimal)
        .relay_mode(iroh::RelayMode::Disabled)
        .transport_config(
            iroh::endpoint::QuicTransportConfig::builder()
                .stream_receive_window(VarInt::from_u32(256 * 1024))
                .build(),
        )
        .bind()
        .await?;
    let conn = client_ep
        .connect(target, ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let ext = binding_ext(&signer, B256::from(*client_ep.id().as_bytes()))?;
    let (mut send, mut recv) = open_paid_stream(&conn, *hash.as_bytes(), Some(&ext)).await?;
    pay_cumulative(&mut send, &signer, 8 * HARNESS_INTERVAL_BYTES).await?;
    let first = tokio::time::timeout(Duration::from_secs(10), read_client_msg(&mut recv)).await??;
    anyhow::ensure!(
        matches!(first, ClientMessage::ChunkData(_)),
        "expected ChunkData, got {first:?}"
    );

    let id = lane_id(signer.address());
    handler.forget_lane(id).await?;
    handler.register_lane(
        loopback_deployment(),
        fresh_lane(signer.address(), U256::from(10_000_000u64)),
    )?;
    expect_reject(&mut recv, VoucherRejectReason::SignerCapExhausted).await?;
    assert_stopped_on_a_dropped_lane(&metrics).await?;

    conn.close(0u32.into(), b"done");
    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// The node drops the lanes of a closed pool too. A proof that then arrives
/// stops the stream as a pool close, with the reason the pool re-check gives.
#[tokio::test(flavor = "multi_thread")]
async fn a_proof_on_a_closed_pools_dropped_lane_stops_as_a_pool_close() -> anyhow::Result<()> {
    let payload = vec![0x50u8; 16 * 1024 * 1024];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let signer = Arc::new(PrivateKeySigner::random());
    let (view, closing) = closing_pool_view();
    let store = closing_pool_store(&signer)?;
    // The re-check interval outlasts the test, so only the proof meets the
    // dropped lane.
    let (target, server_ep, server_task, metrics, handler) = spawn_pool_view_server_with_handler(
        cache,
        store,
        view,
        Duration::from_secs(3_600),
        U256::from(HARNESS_CHUNK_COST),
    )
    .await?;
    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let conn = client_ep
        .connect(target, ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let ext = binding_ext(&signer, B256::from(*client_ep.id().as_bytes()))?;
    let (mut send, mut recv) = open_paid_stream(&conn, *hash.as_bytes(), Some(&ext)).await?;
    pay_cumulative(&mut send, &signer, HARNESS_INTERVAL_BYTES).await?;
    read_exact_chunks(&mut recv, HARNESS_INTERVAL_BYTES).await?;

    closing.store(true, std::sync::atomic::Ordering::Relaxed);
    handler.forget_lane(lane_id(signer.address())).await?;
    pay_cumulative(&mut send, &signer, 2 * HARNESS_INTERVAL_BYTES).await?;
    expect_reject(&mut recv, VoucherRejectReason::PoolExhausted).await?;
    support::assert_inbound_failures_attributed(&metrics, 1).await?;
    anyhow::ensure!(
        counter(&metrics, "decdn_serve_stream_midstream_pool_closed_total")? == 1,
        "the stop must count as a pool close"
    );

    conn.close(0u32.into(), b"done");
    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// A `BadSignature` proof arriving *after* an accepted voucher is rejected in
/// band and the accepted watermark survives: signature recovery is the first
/// watermark-independent gate, so the reject is decided before any lane state is
/// touched, and it carries no wallet-less-resume bundle (the fix is a valid
/// signature, not a watermark resync).
#[tokio::test(flavor = "multi_thread")]
async fn bad_signature_after_an_accepted_voucher_is_rejected() -> anyhow::Result<()> {
    let mut fx = drive_to_second_interval_awaiting_voucher().await?;

    // A voucher for interval 2's cumulative, correctly priced but with an
    // unrecoverable signature.
    send_unrecoverable_voucher(&mut fx.send, &fx.signer, 2 * HARNESS_INTERVAL_BYTES).await?;
    let (reason, has_bundle) = read_voucher_reject(&mut fx.recv).await?;
    anyhow::ensure!(
        reason == VoucherRejectReason::BadSignature,
        "expected BadSignature, got {reason:?}"
    );
    anyhow::ensure!(
        !has_bundle,
        "a BadSignature reject carries no watermark bundle: the fix is a valid signature, not a resync"
    );

    // The accepted interval-1 voucher survives the reject: the watermark holds at
    // one interval, neither regressed nor advanced by the forged proof.
    let persisted = fx.store.load_all()?;
    let lane = persisted
        .first()
        .ok_or_else(|| anyhow::anyhow!("no persisted lane after an accepted voucher"))?;
    anyhow::ensure!(
        lane.last_bytes_delivered() == U256::from(HARNESS_INTERVAL_BYTES),
        "the accepted watermark must survive the reject, got {}",
        lane.last_bytes_delivered()
    );

    // The stop counts once, as a rejected voucher.
    support::assert_inbound_failures_attributed(&fx.metrics, 1).await?;
    anyhow::ensure!(
        counter(&fx.metrics, "decdn_serve_stream_voucher_rejected_total")? == 1,
        "a rejected voucher must be counted"
    );

    fx.conn.close(0u32.into(), b"done");
    shutdown([fx.server_task], [&fx.client_ep, &fx.server_ep]).await?;
    Ok(())
}

/// A voucher that raises the amount but adds no bytes fails the rate check
/// (`ZeroBytes`): a client payment fault, which ends the stream and counts once
/// as a rejected voucher even though a voucher already paid (#2073).
#[tokio::test(flavor = "multi_thread")]
async fn a_zero_byte_voucher_after_paying_counts_as_rejected() -> anyhow::Result<()> {
    let spans = support::capture_spans();
    let mut fx = drive_to_second_interval_awaiting_voucher().await?;

    // Interval 1 is paid. Re-sign its byte count at a higher amount.
    let amount = min_payment(HARNESS_INTERVAL_BYTES, RATE_PER_MB) + U256::from(1u64);
    send_signed_voucher(&mut fx.send, &fx.signer, HARNESS_INTERVAL_BYTES, amount).await?;

    // A rate-check bail drops the stream with no in-band reject frame, which is
    // what tells it apart from a `VoucherRejected` stop.
    match tokio::time::timeout(Duration::from_secs(10), read_client_msg(&mut fx.recv)).await {
        Err(_elapsed) => anyhow::bail!("the node kept the stream open after a zero-byte voucher"),
        Ok(Ok(other)) => anyhow::bail!("expected the stream to drop, got {other:?}"),
        Ok(Err(_)) => {}
    }
    support::assert_inbound_failures_attributed(&fx.metrics, 1).await?;
    anyhow::ensure!(
        counter(&fx.metrics, "decdn_serve_stream_voucher_rejected_total")? == 1,
        "a rate-check bail is a rejected voucher"
    );
    anyhow::ensure!(
        counter(&fx.metrics, "decdn_serve_stream_client_abandoned_total")? == 0,
        "a rate-check bail after payment is not an abandon"
    );
    // No frame names the cause, so the INFO line is the only record of it.
    assert_one_reject_line(&spans, &fx.signer, "RateCheck", false)?;

    fx.conn.close(0u32.into(), b"done");
    shutdown([fx.server_task], [&fx.client_ep, &fx.server_ep]).await?;
    Ok(())
}

/// A payment-proof frame announced past
/// [`decdn_protocol::MAX_CLIENT_CONTROL_FRAME`] ends the stream on its length
/// prefix alone (ADR 005 § Frame ceilings). A proof is at most about 130 bytes,
/// so the node does not buffer toward the announced length or wait out the
/// 10 s voucher wait for it. The fault is the payer's, not the node's.
#[tokio::test(flavor = "multi_thread")]
async fn an_oversized_proof_frame_ends_the_stream_on_its_prefix() -> anyhow::Result<()> {
    let spans = support::capture_spans();
    let mut fx = drive_to_second_interval_awaiting_voucher().await?;

    let mut bytes = support::frame_len_prefix(decdn_protocol::MAX_CLIENT_CONTROL_FRAME + 1);
    bytes.extend_from_slice(&[0u8; 512]);
    fx.send
        .write_all(&bytes)
        .await
        .map_err(|e| anyhow::anyhow!("write oversized proof prefix: {e}"))?;

    match tokio::time::timeout(Duration::from_secs(3), read_client_msg(&mut fx.recv)).await {
        Err(_elapsed) => anyhow::bail!("the node waited on an oversized proof frame"),
        Ok(Ok(ClientMessage::ChunkData(chunk))) => anyhow::bail!(
            "the node delivered {} more wire bytes after an oversized proof frame",
            chunk.bytes().len()
        ),
        Ok(Ok(other)) => anyhow::bail!("expected the stream to fail, got {other:?}"),
        Ok(Err(_)) => {}
    }
    support::assert_inbound_failures_attributed(&fx.metrics, 1).await?;
    anyhow::ensure!(
        counter(&fx.metrics, "decdn_serve_stream_node_fault_total")? == 0,
        "an oversized proof frame is the payer's fault, not the node's"
    );
    // The timing alone cannot tell a ceiling refusal from a proof-wait stall, so
    // pin the cause the serve span records.
    let peer = fx.client_ep.id().to_string();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while spans.matching("serve_stream", "peer", &peer).is_empty()
        && std::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let served = spans.matching("serve_stream", "peer", &peer);
    let [span] = served.as_slice() else {
        anyhow::bail!("expected one serve_stream span for the peer, got {served:?}");
    };
    let error = span.fields.get("error").map_or("", String::as_str);
    anyhow::ensure!(
        error.contains("proof frame parse failed") && error.contains("exceeds the frame ceiling"),
        "the stream must end on the proof frame ceiling: {span:?}"
    );

    fx.conn.close(0u32.into(), b"done");
    shutdown([fx.server_task], [&fx.client_ep, &fx.server_ep]).await?;
    Ok(())
}

/// A client that leaves after a voucher credited bytes counts as an abandon,
/// not a decline and not a node fault (#2073).
#[tokio::test(flavor = "multi_thread")]
async fn a_client_that_leaves_after_paying_counts_as_abandoned() -> anyhow::Result<()> {
    let fx = drive_to_second_interval_awaiting_voucher().await?;

    // Interval 1 is paid and delivered. The client walks away.
    fx.conn.close(0u32.into(), b"client-abandoned");

    support::assert_inbound_failures_attributed(&fx.metrics, 1).await?;
    anyhow::ensure!(
        counter(&fx.metrics, "decdn_serve_stream_client_abandoned_total")? == 1,
        "a client that leaves after paying must count as abandoned"
    );
    anyhow::ensure!(
        counter(&fx.metrics, "decdn_serve_stream_client_declined_total")? == 0,
        "a client that paid did not decline"
    );

    shutdown([fx.server_task], [&fx.client_ep, &fx.server_ep]).await?;
    Ok(())
}

/// A requester that reads the signed `StreamResponse`, then leaves before it
/// sends a proof, counts as an unclaimed open, not a decline (#2073). This is
/// the shape of a discovery open, and of the header handshake a downstream
/// miss pull opens and does not adopt.
#[tokio::test(flavor = "multi_thread")]
async fn a_requester_that_leaves_before_paying_counts_as_unclaimed() -> anyhow::Result<()> {
    let payload = vec![0x3Du8; 4 * 1024 * 1024];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let (store, signer, _deposit) = seeded_store()?;
    let (target, _server_eth, server_ep, server_task, metrics) =
        spawn_pipelined_server_with_metrics(cache, store).await?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let conn = client_ep
        .connect(target, ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let client_node_id = B256::from(*client_ep.id().as_bytes());
    let ext = binding_ext(&signer, client_node_id)?;
    let (_send, mut recv) = open_paid_stream(&conn, *hash.as_bytes(), Some(&ext)).await?;
    assert_parked_awaiting_voucher(&mut recv).await?;

    // The quote is in hand and nothing is paid; the requester leaves.
    conn.close(0u32.into(), b"upstream-pull-dropped");

    support::assert_inbound_failures_attributed(&metrics, 1).await?;
    anyhow::ensure!(
        counter(&metrics, "decdn_serve_stream_unclaimed_total")? == 1,
        "a requester that leaves before paying must count as unclaimed"
    );
    anyhow::ensure!(
        counter(&metrics, "decdn_serve_stream_client_declined_total")? == 0,
        "a requester that sent no proof did not decline"
    );
    anyhow::ensure!(
        counter(&metrics, "decdn_serve_stream_node_fault_total")? == 0,
        "a requester that leaves is not a node fault"
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// A first frame that does not decode as a request resets the stream, and the
/// reset counts once as an unreadable request (#2073).
#[tokio::test(flavor = "multi_thread")]
async fn an_unreadable_request_is_reset_and_counted() -> anyhow::Result<()> {
    let payload = vec![0x3Eu8; 64 * 1024];
    let (cache, _hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let (store, _signer, _deposit) = seeded_store()?;
    let (target, _server_eth, server_ep, server_task, metrics) =
        spawn_pipelined_server_with_metrics(cache, store).await?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let conn = client_ep
        .connect(target, ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let (mut send, mut recv) = conn
        .open_bi()
        .await
        .map_err(|e| anyhow::anyhow!("open_bi: {e}"))?;
    write_frame(&mut send, &[0xFF; 16])
        .await
        .map_err(|e| anyhow::anyhow!("write garbage frame: {e}"))?;
    anyhow::ensure!(
        read_frame(&mut recv, decdn_protocol::MAX_CHUNK_FRAME)
            .await
            .is_err(),
        "the node must not answer an undecodable request"
    );

    support::assert_inbound_failures_attributed(&metrics, 1).await?;
    anyhow::ensure!(
        counter(&metrics, "decdn_serve_stream_request_unreadable_total")? == 1,
        "an undecodable request must be counted"
    );
    anyhow::ensure!(
        counter(&metrics, "decdn_serve_stream_node_fault_total")? == 0,
        "an undecodable request is the peer's fault"
    );

    conn.close(0u32.into(), b"done");
    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// A watermark-regressing proof after an accepted voucher — same signed amount as
/// the accepted watermark but MORE bytes claimed, the single-signer divergence of
/// #1699 rule 4 — is rejected `BytesRegression` with the accepted watermark. A
/// payer whose ledger trails the node's signs such a voucher for its next blob at
/// the same price, and it can only reseed from the bundle. The accepted
/// watermark is unmoved.
#[tokio::test(flavor = "multi_thread")]
async fn regressing_voucher_after_an_accepted_voucher_is_rejected() -> anyhow::Result<()> {
    let mut fx = drive_to_second_interval_awaiting_voucher().await?;

    // Same money as the accepted interval-1 voucher, but claiming twice the bytes:
    // same amount + more bytes is a divergent fault, not a benign supersede.
    let accepted_amount = min_payment(HARNESS_INTERVAL_BYTES, RATE_PER_MB);
    send_signed_voucher(
        &mut fx.send,
        &fx.signer,
        2 * HARNESS_INTERVAL_BYTES,
        accepted_amount,
    )
    .await?;
    let bundle = loop {
        let msg = tokio::time::timeout(Duration::from_secs(10), read_client_msg(&mut fx.recv))
            .await
            .map_err(|_| anyhow::anyhow!("node never answered with a rejection"))??;
        match msg {
            ClientMessage::ChunkData(_) => {}
            ClientMessage::StreamError(StreamError::VoucherRejected {
                reason: VoucherRejectReason::BytesRegression,
                bundle: Some(bundle),
            }) => break bundle,
            other => anyhow::bail!("expected BytesRegression with the watermark, got {other:?}"),
        }
    };
    anyhow::ensure!(
        U256::from(bundle.amount) == accepted_amount
            && bundle.bytes_delivered == HARNESS_INTERVAL_BYTES,
        "the bundle must report the accepted watermark, got ({}, {})",
        bundle.amount,
        bundle.bytes_delivered
    );

    let persisted = fx.store.load_all()?;
    let lane = persisted
        .first()
        .ok_or_else(|| anyhow::anyhow!("no persisted lane after an accepted voucher"))?;
    anyhow::ensure!(
        lane.last_bytes_delivered() == U256::from(HARNESS_INTERVAL_BYTES),
        "the accepted watermark must not move on a regression reject, got {}",
        lane.last_bytes_delivered()
    );

    fx.conn.close(0u32.into(), b"done");
    shutdown([fx.server_task], [&fx.client_ep, &fx.server_ep]).await?;
    Ok(())
}

/// An underpaying voucher after an accepted one draws `Underpaid` carrying the
/// accepted watermark, so a payer whose local watermark ran ahead of the node's
/// can rebase to it instead of wedging the lane. The watermark does not move.
#[tokio::test(flavor = "multi_thread")]
async fn underpaying_voucher_after_an_accepted_voucher_returns_the_watermark() -> anyhow::Result<()>
{
    let mut fx = drive_to_second_interval_awaiting_voucher().await?;

    // Interval 2's bytes for one extra base unit: the span over the accepted
    // watermark pays far below the quoted rate.
    let accepted_amount = min_payment(HARNESS_INTERVAL_BYTES, RATE_PER_MB);
    send_signed_voucher(
        &mut fx.send,
        &fx.signer,
        2 * HARNESS_INTERVAL_BYTES,
        accepted_amount + U256::from(1u64),
    )
    .await?;
    let bundle = loop {
        let msg = tokio::time::timeout(Duration::from_secs(10), read_client_msg(&mut fx.recv))
            .await
            .map_err(|_| anyhow::anyhow!("node never answered with a rejection"))??;
        match msg {
            ClientMessage::ChunkData(_) => {}
            ClientMessage::StreamError(StreamError::VoucherRejected {
                reason: VoucherRejectReason::Underpaid,
                bundle: Some(bundle),
            }) => break bundle,
            other => anyhow::bail!("expected Underpaid carrying the watermark, got {other:?}"),
        }
    };
    anyhow::ensure!(
        U256::from(bundle.amount) == accepted_amount
            && bundle.bytes_delivered == HARNESS_INTERVAL_BYTES,
        "the bundle must report the accepted watermark, got ({}, {})",
        bundle.amount,
        bundle.bytes_delivered
    );

    let persisted = fx.store.load_all()?;
    let lane = persisted
        .first()
        .ok_or_else(|| anyhow::anyhow!("no persisted lane after an accepted voucher"))?;
    anyhow::ensure!(
        lane.last_bytes_delivered() == U256::from(HARNESS_INTERVAL_BYTES),
        "the accepted watermark must not move on an underpay, got {}",
        lane.last_bytes_delivered()
    );

    fx.conn.close(0u32.into(), b"done");
    shutdown([fx.server_task], [&fx.client_ep, &fx.server_ep]).await?;
    Ok(())
}

/// A sealed voucher settles part of an outstanding chunk. It moves the watermark
/// less than one interval.
const SLIVER_BYTES: u64 = 64 * 1024;

/// A sliver smaller than one bao chunk group: the smallest frame the node cuts,
/// so a proof that adds only this much leaves the stream's credit short of a frame.
const SUB_FRAME_SLIVER_BYTES: u64 = 1024;

/// A proof that pays part of a chunk sends only that part (#2132).
///
/// The node credits a proof only up to the watermark it moves. A sealed voucher
/// that moves the watermark by a sliver pays a sliver of the chunk, so the node
/// sends the sliver and waits for the proof that pays the rest. It must not treat
/// the sliver as paying the whole chunk.
#[tokio::test(flavor = "multi_thread")]
async fn a_sliver_voucher_leaves_the_rest_of_the_chunk_owed() -> anyhow::Result<()> {
    let mut fx = drive_to_second_interval_awaiting_voucher().await?;

    // Pay interval 2 by a sliver only. The voucher pays the quoted rate for the
    // span it adds, so the node accepts it and credits exactly the sliver.
    let mut amount = min_payment(HARNESS_INTERVAL_BYTES, RATE_PER_MB);
    amount += min_payment(SLIVER_BYTES, RATE_PER_MB);
    send_signed_voucher(
        &mut fx.send,
        &fx.signer,
        HARNESS_INTERVAL_BYTES + SLIVER_BYTES,
        amount,
    )
    .await?;

    // The sliver is sent, and the rest of interval 2 waits for its payment.
    read_exact_chunks(&mut fx.recv, SLIVER_BYTES).await?;
    assert_parked_awaiting_voucher(&mut fx.recv).await?;

    // Paying the remainder sends the rest of interval 2, and no more.
    amount += min_payment(HARNESS_INTERVAL_BYTES - SLIVER_BYTES, RATE_PER_MB);
    send_signed_voucher(&mut fx.send, &fx.signer, 2 * HARNESS_INTERVAL_BYTES, amount).await?;
    read_exact_chunks(&mut fx.recv, HARNESS_INTERVAL_BYTES - SLIVER_BYTES).await?;
    assert_parked_awaiting_voucher(&mut fx.recv).await?;

    fx.conn.close(0u32.into(), b"done");
    shutdown([fx.server_task], [&fx.client_ep, &fx.server_ep]).await?;
    Ok(())
}

/// A sliver voucher does not starve the runtime (#2132).
///
/// The node, the client and a heartbeat task share one runtime worker. A serve
/// loop that goes around without awaiting holds that worker, so the heartbeat
/// stops ticking. One sliver at the one-interval floor is enough to reach that
/// state in a node that drops the unpaid rest of the chunk: the deliver phase
/// refills `delivered − paid` to the window, and the recoup phase has no chunk
/// left to wait on. The test reads the heartbeat from its own thread, which is
/// not a runtime worker, and leaks a starved runtime rather than drop it: the
/// drop would wait forever for the worker to yield.
#[test]
fn a_sliver_voucher_does_not_starve_the_runtime() -> anyhow::Result<()> {
    use std::sync::atomic::{AtomicU64, Ordering};

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()?;
    let ticks = Arc::new(AtomicU64::new(0));
    let (mut fx, heartbeat) = rt.block_on(async {
        let mut fx = drive_to_second_interval_awaiting_voucher().await?;
        let heartbeat = tokio::spawn({
            let ticks = Arc::clone(&ticks);
            async move {
                loop {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                    ticks.fetch_add(1, Ordering::Relaxed);
                }
            }
        });
        let mut amount = min_payment(HARNESS_INTERVAL_BYTES, RATE_PER_MB);
        amount += min_payment(SLIVER_BYTES, RATE_PER_MB);
        send_signed_voucher(
            &mut fx.send,
            &fx.signer,
            HARNESS_INTERVAL_BYTES + SLIVER_BYTES,
            amount,
        )
        .await?;
        anyhow::Ok((fx, heartbeat))
    })?;

    let before = ticks.load(Ordering::Relaxed);
    std::thread::sleep(Duration::from_secs(1));
    let during = ticks.load(Ordering::Relaxed).saturating_sub(before);
    if during < 10 {
        std::mem::forget(fx);
        std::mem::forget(rt);
        anyhow::bail!(
            "the runtime worker ticked {during} times in 1 s: a serve loop holds it without \
             awaiting"
        );
    }

    rt.block_on(async {
        heartbeat.abort();
        // The sliver is sent, and the rest of interval 2 waits for its payment.
        read_exact_chunks(&mut fx.recv, SLIVER_BYTES).await?;
        assert_parked_awaiting_voucher(&mut fx.recv).await?;
        fx.conn.close(0u32.into(), b"done");
        shutdown([fx.server_task], [&fx.client_ep, &fx.server_ep]).await?;
        Ok(())
    })
}

/// A payer that answers one chunk with sliver after sliver hits the per-chunk
/// proof budget (#2132). Each sliver credits something, but none covers the
/// node's smallest frame. The budget counts every proof that leaves the chunk unsettled, so the
/// node ends the stream instead of holding it open one sliver at a time.
#[tokio::test(flavor = "multi_thread")]
async fn sliver_vouchers_exhaust_the_per_chunk_proof_budget() -> anyhow::Result<()> {
    // The node's private `MAX_PROOFS_PER_CHUNK`; keep the two in step.
    const PROOF_BUDGET: u64 = 8;
    anyhow::ensure!(
        PROOF_BUDGET * SUB_FRAME_SLIVER_BYTES < HARNESS_INTERVAL_BYTES,
        "the slivers must not add up to a whole interval"
    );
    let mut fx = drive_to_second_interval_awaiting_voucher().await?;

    // Each voucher pays the quoted rate for the sliver it adds, so the node
    // accepts every one of them and credits each sliver.
    let mut amount = min_payment(HARNESS_INTERVAL_BYTES, RATE_PER_MB);
    for n in 1..=PROOF_BUDGET {
        amount += min_payment(SUB_FRAME_SLIVER_BYTES, RATE_PER_MB);
        let bytes = HARNESS_INTERVAL_BYTES + n * SUB_FRAME_SLIVER_BYTES;
        send_signed_voucher(&mut fx.send, &fx.signer, bytes, amount).await?;
    }

    // The stream ends with a payment fault: no further byte and no `StreamEnd`,
    // but an in-band `AmountRegression` carrying the lane's watermark (#2877) —
    // so a restarted payer whose ledger trails the node's reseeds from it
    // instead of retrying its stale chain against the budget forever.
    match tokio::time::timeout(Duration::from_secs(10), read_client_msg(&mut fx.recv)).await {
        Err(_elapsed) => anyhow::bail!("the node kept the stream open past the proof budget"),
        Ok(Ok(ClientMessage::ChunkData(chunk))) => anyhow::bail!(
            "the node delivered {} more wire bytes on a chunk that is still owed",
            chunk.bytes().len()
        ),
        Ok(Ok(ClientMessage::StreamError(StreamError::VoucherRejected { reason, bundle }))) => {
            anyhow::ensure!(
                reason == VoucherRejectReason::AmountRegression,
                "a spent proof budget rejects AmountRegression, got {reason:?}"
            );
            anyhow::ensure!(
                bundle.is_some(),
                "the budget reject must carry the lane's watermark bundle"
            );
        }
        Ok(Ok(other)) => anyhow::bail!("expected the budget reject, got {other:?}"),
        Ok(Err(e)) => {
            anyhow::bail!("the stream must end on an in-band reject, not drop bare: {e}")
        }
    }
    // The fault is the payer's, not the node's.
    anyhow::ensure!(
        counter(&fx.metrics, "decdn_serve_stream_node_fault_total")? == 0,
        "a spent proof budget is a client payment fault, not a node fault"
    );
    anyhow::ensure!(
        counter(
            &fx.metrics,
            "decdn_serve_stream_proof_budget_exhausted_total"
        )? == 1,
        "a spent proof budget must be counted"
    );
    support::assert_inbound_failures_attributed(&fx.metrics, 1).await?;

    fx.conn.close(0u32.into(), b"done");
    shutdown([fx.server_task], [&fx.client_ep, &fx.server_ep]).await?;
    Ok(())
}

/// A spent proof budget rejects `AmountRegression` carrying the lane's accepted
/// watermark (#2877). Before the reject frame, the stream ended bare on a spent
/// budget, so a restarted payer on a lane whose credit fell short of one frame
/// retried its stale chain forever. The bundle's amount and bytes are the last
/// voucher the node accepted — here the eighth sliver — so the payer reseeds
/// from the node's true state and resumes.
#[tokio::test(flavor = "multi_thread")]
async fn a_spent_proof_budget_rejects_amount_regression_with_the_bundle() -> anyhow::Result<()> {
    // The node's private `MAX_PROOFS_PER_CHUNK`; keep the two in step.
    const PROOF_BUDGET: u64 = 8;
    let mut fx = drive_to_second_interval_awaiting_voucher().await?;

    // Eight accepted slivers, none covering the node's next frame: the budget
    // is spent with the watermark at the eighth sliver.
    let mut amount = min_payment(HARNESS_INTERVAL_BYTES, RATE_PER_MB);
    for n in 1..=PROOF_BUDGET {
        amount += min_payment(SUB_FRAME_SLIVER_BYTES, RATE_PER_MB);
        let bytes = HARNESS_INTERVAL_BYTES + n * SUB_FRAME_SLIVER_BYTES;
        send_signed_voucher(&mut fx.send, &fx.signer, bytes, amount).await?;
    }

    let bundle = loop {
        let msg = tokio::time::timeout(Duration::from_secs(10), read_client_msg(&mut fx.recv))
            .await
            .map_err(|_| anyhow::anyhow!("node never answered with the budget reject"))??;
        match msg {
            // Chunks already in flight when the budget was spent.
            ClientMessage::ChunkData(_) => {}
            ClientMessage::StreamError(StreamError::VoucherRejected {
                reason: VoucherRejectReason::AmountRegression,
                bundle: Some(bundle),
            }) => break bundle,
            other => anyhow::bail!("expected AmountRegression with the watermark, got {other:?}"),
        }
    };
    // The bundle reports the accepted watermark: every sliver was accepted, so
    // it is the eighth sliver's cumulative, not the pre-sliver interval.
    let watermark_bytes = HARNESS_INTERVAL_BYTES + PROOF_BUDGET * SUB_FRAME_SLIVER_BYTES;
    anyhow::ensure!(
        U256::from(bundle.amount) == amount && bundle.bytes_delivered == watermark_bytes,
        "the bundle must report the accepted watermark ({amount}, {watermark_bytes}), got ({}, {})",
        bundle.amount,
        bundle.bytes_delivered
    );
    // The reject is in band and the stream then finishes cleanly.
    assert_stream_finished(&mut fx.recv).await?;

    support::assert_inbound_failures_attributed(&fx.metrics, 1).await?;
    anyhow::ensure!(
        counter(
            &fx.metrics,
            "decdn_serve_stream_proof_budget_exhausted_total"
        )? == 1,
        "the spent budget is still counted on its own reason counter"
    );

    fx.conn.close(0u32.into(), b"done");
    shutdown([fx.server_task], [&fx.client_ep, &fx.server_ep]).await?;
    Ok(())
}

/// A proof that settles a chunk on the last proof of its budget still settles it
/// (#2132). The budget bounds the proofs that leave a chunk unsettled, so a payer
/// may send `MAX_PROOFS_PER_CHUNK − 1` slivers and then pay the rest.
#[tokio::test(flavor = "multi_thread")]
async fn a_chunk_settled_by_the_last_proof_of_its_budget_is_paid() -> anyhow::Result<()> {
    // The node's private `MAX_PROOFS_PER_CHUNK`; keep the two in step.
    const PROOF_BUDGET: u64 = 8;
    let mut fx = drive_to_second_interval_awaiting_voucher().await?;

    let mut amount = min_payment(HARNESS_INTERVAL_BYTES, RATE_PER_MB);
    for n in 1..PROOF_BUDGET {
        amount += min_payment(SUB_FRAME_SLIVER_BYTES, RATE_PER_MB);
        let bytes = HARNESS_INTERVAL_BYTES + n * SUB_FRAME_SLIVER_BYTES;
        send_signed_voucher(&mut fx.send, &fx.signer, bytes, amount).await?;
    }
    let slivers = (PROOF_BUDGET - 1) * SUB_FRAME_SLIVER_BYTES;
    amount += min_payment(HARNESS_INTERVAL_BYTES - slivers, RATE_PER_MB);
    send_signed_voucher(&mut fx.send, &fx.signer, 2 * HARNESS_INTERVAL_BYTES, amount).await?;

    // Interval 2 is paid, so interval 2 arrives.
    read_exact_chunks(&mut fx.recv, HARNESS_INTERVAL_BYTES).await?;
    anyhow::ensure!(
        counter(
            &fx.metrics,
            "decdn_serve_stream_proof_budget_exhausted_total"
        )? == 0,
        "a chunk the last proof of its budget settles must not count as a spent budget"
    );

    fx.conn.close(0u32.into(), b"done");
    shutdown([fx.server_task], [&fx.client_ep, &fx.server_ep]).await?;
    Ok(())
}

/// An over-cap stream is refused before its request is read (ADR 005
/// §Concurrent stream limits). One stream holds the sole permit; a second stream
/// announces a request frame and never sends its body. The handler resets the
/// second stream with `RATE_LIMITED` at once. It does not buffer the announced
/// frame or wait out the request-read timeout for it, so over-cap streams cannot
/// each pin a frame of memory, and it signs no `StreamResponse`, so a request
/// flood cannot amplify into one signature each.
#[tokio::test(flavor = "multi_thread")]
async fn over_cap_stream_is_reset_before_its_request_is_read() -> anyhow::Result<()> {
    let payload = vec![0x4Cu8; 64 * 1024];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let wire_bytes = support::bao_wire_len_whole(payload.len() as u64);

    let signer = Arc::new(PrivateKeySigner::random());
    let store = Arc::new(MemoryPoolStateStore::new());
    store.record(&fresh_lane(signer.address(), U256::from(10_000_000u64)))?;
    let store_dyn: Arc<dyn PoolStateStore> = store.clone();

    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);
    let handler = build_handler_limited_configured(
        server_id,
        &server_eth,
        &metrics,
        limiter,
        cache,
        store_dyn,
        RATE_PER_MB,
        1,
        |_deps| {},
    )?;
    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let server_task = spawn_server(server_ep.clone(), handler);
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let conn = client_ep
        .connect(target, ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let client_node_id = B256::from(*client_ep.id().as_bytes());
    let ext = binding_ext(&signer, client_node_id)?;
    let _held =
        stall_delivery_at_closing_voucher(&conn, *hash.as_bytes(), wire_bytes, Some(&ext)).await?;

    // A legal-sized announcement with no body: a handler that read before it
    // admitted would park here until the 5 s request-read timeout, holding the
    // announced buffer, and then reset with NO_ERROR rather than RATE_LIMITED.
    let (mut send2, mut recv2) = conn
        .open_bi()
        .await
        .map_err(|e| anyhow::anyhow!("open_bi (second stream): {e}"))?;
    send2
        .write_all(&support::frame_len_prefix(
            decdn_protocol::MAX_CLIENT_CONTROL_FRAME,
        ))
        .await
        .map_err(|e| anyhow::anyhow!("write prefix: {e}"))?;
    tokio::time::timeout(
        Duration::from_secs(10),
        assert_stream_reset(&mut recv2, decdn_protocol::APP_ERR_RATE_LIMITED),
    )
    .await
    .map_err(|_| anyhow::anyhow!("the over-cap stream waited on its request body"))??;
    support::assert_inbound_failures_attributed(&metrics, 1).await?;
    anyhow::ensure!(
        counter(
            &metrics,
            "decdn_serve_stream_rejected_stream_cap_full_total"
        )? == 1,
        "the over-cap stream is counted as a cap reject, not an unreadable request"
    );

    conn.close(0u32.into(), b"done");
    support::assert_inbound_failures_attributed(&metrics, 2).await?;
    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// #2694 / #2706: the `[serve.rate_limit]` limiter refuses a stream before its
/// request is read (ADR 005 §Request rate limiting). A peer whose per-peer
/// bucket is empty opens a stream and announces a request frame with no body.
/// The handler resets it with `RATE_LIMITED` at once: it does not wait for the
/// body, sign a response, probe an origin or read the chain, and the refusal
/// counts on the per-peer counter as the stream's failure reason.
#[tokio::test(flavor = "multi_thread")]
async fn a_rate_limited_stream_is_reset_before_its_request_is_read() -> anyhow::Result<()> {
    use decdn_node::handlers::serve_rate_limit::ServeRateLimiter;

    let (cache, _hash, _cache_tmp) = cache_with_blob(&[0x4Eu8; 1024]).await?;
    let store_dyn: Arc<dyn PoolStateStore> = Arc::new(MemoryPoolStateStore::new());
    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let metrics = Arc::new(Metrics::new());
    // One request per peer, refilled far slower than the test runs.
    let request_limiter = Arc::new(ServeRateLimiter::from_resolved(
        &decdn_common::config::ResolvedServe {
            per_peer_rate_per_sec: 0.001,
            per_peer_burst: 1,
            max_tracked_per_peer: 16,
        },
        Arc::clone(&metrics),
    ));
    let handler = build_handler_limited_configured(
        server_id,
        &server_eth,
        &metrics,
        permissive_limiter(&metrics),
        cache,
        store_dyn,
        RATE_PER_MB,
        16,
        |deps| deps.request_limiter = Some(Arc::clone(&request_limiter)),
    )?;
    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let server_task = spawn_server(server_ep.clone(), handler);
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    // Spend the client's one token out of band.
    anyhow::ensure!(
        request_limiter
            .check(&decdn_node::dht::routing::NodeId::from_bytes(
                *client_ep.id().as_bytes()
            ))
            .is_ok()
    );
    let conn = client_ep
        .connect(target, ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let (mut send, mut recv) = conn
        .open_bi()
        .await
        .map_err(|e| anyhow::anyhow!("open_bi: {e}"))?;
    send.write_all(&support::frame_len_prefix(
        decdn_protocol::MAX_CLIENT_CONTROL_FRAME,
    ))
    .await
    .map_err(|e| anyhow::anyhow!("write prefix: {e}"))?;
    tokio::time::timeout(
        Duration::from_secs(3),
        assert_stream_reset(&mut recv, decdn_protocol::APP_ERR_RATE_LIMITED),
    )
    .await
    .map_err(|_| anyhow::anyhow!("the rate-limited stream waited on its request body"))??;
    support::assert_inbound_failures_attributed(&metrics, 1).await?;
    anyhow::ensure!(
        counter(&metrics, "decdn_serve_rate_limit_rejected_per_peer_total")? == 1,
        "the refusal counts on the per-peer layer"
    );

    conn.close(0u32.into(), b"done");
    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// #3216: a `NodeId` costs nothing, so peers that flood refuse only their own
/// streams. 20 peers each spend a whole default burst, 8000 requests in all,
/// and are refused. One of them is then reset over the wire, and a new peer
/// still gets a served answer to its discovery open.
#[tokio::test(flavor = "multi_thread")]
async fn a_flood_of_peers_does_not_refuse_an_honest_open() -> anyhow::Result<()> {
    use decdn_node::dht::routing::NodeId;
    use decdn_node::handlers::serve_rate_limit::ServeRateLimiter;

    let (cache, hash, _cache_tmp) = cache_with_blob(&[0x4Fu8; 1024]).await?;
    let (store, signer, deposit) = seeded_store()?;
    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let metrics = Arc::new(Metrics::new());
    // The default burst, refilled far slower than the test runs.
    let config = decdn_common::config::ResolvedServe {
        per_peer_rate_per_sec: 0.001,
        ..Default::default()
    };
    let request_limiter = Arc::new(ServeRateLimiter::from_resolved(
        &config,
        Arc::clone(&metrics),
    ));
    let handler = build_handler_limited_configured(
        server_id,
        &operator_signer(),
        &metrics,
        permissive_limiter(&metrics),
        cache,
        store,
        RATE_PER_MB,
        16,
        |deps| deps.request_limiter = Some(Arc::clone(&request_limiter)),
    )?;
    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let server_task = spawn_server(server_ep.clone(), handler);
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);

    let (flooder_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let flooders = (1..20u8)
        .map(|n| NodeId::from_bytes([n; 32]))
        .chain([NodeId::from_bytes(*flooder_ep.id().as_bytes())]);
    for flooder in flooders {
        for _ in 0..config.per_peer_burst {
            anyhow::ensure!(request_limiter.check(&flooder).is_ok());
        }
        anyhow::ensure!(request_limiter.check(&flooder).is_err());
    }

    let (honest_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let open = async |ep: &Endpoint| {
        decdn_client::discovery_open(
            &decdn_client::Connections::new(ep.clone()),
            &target,
            &pool_context(ep, Arc::clone(&signer), deposit),
            &stream_domain(),
            *hash.as_bytes(),
            decdn_protocol::client::NO_NAMESPACE,
            (0, 0),
            Duration::from_secs(10),
        )
        .await
    };
    let refused = open(&flooder_ep)
        .await
        .err()
        .ok_or_else(|| anyhow::anyhow!("the flooder has no request left"))?;
    anyhow::ensure!(
        refused
            .downcast_ref::<decdn_client::UpstreamRateLimited>()
            .is_some(),
        "{refused:#}"
    );
    let answer = open(&honest_ep).await?;
    anyhow::ensure!(answer.served(), "the honest open is served");
    answer.cancel();

    shutdown([server_task], [&flooder_ep, &honest_ep, &server_ep]).await?;
    Ok(())
}

/// A request frame announced past [`decdn_protocol::MAX_CLIENT_CONTROL_FRAME`]
/// is reset with `MESSAGE_TOO_LARGE` (`0x02`) on its length prefix alone (ADR 005
/// § Frame ceilings). The handler does not buffer the payload or wait for it, so an
/// oversized frame cannot pin memory for the request-read timeout.
#[tokio::test(flavor = "multi_thread")]
async fn an_oversized_request_frame_is_refused_on_its_prefix() -> anyhow::Result<()> {
    let payload = vec![0x4Du8; 1024];
    let (cache, _hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let store_dyn: Arc<dyn PoolStateStore> = Arc::new(MemoryPoolStateStore::new());
    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);
    let handler = build_handler_limited_configured(
        server_id,
        &server_eth,
        &metrics,
        limiter,
        cache,
        store_dyn,
        RATE_PER_MB,
        4,
        |_deps| {},
    )?;
    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let server_task = spawn_server(server_ep.clone(), handler);
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let conn = client_ep
        .connect(target, ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let (mut send, mut recv) = conn
        .open_bi()
        .await
        .map_err(|e| anyhow::anyhow!("open_bi: {e}"))?;
    // The prefix and a little of the body, then a stall: the reader must refuse on
    // the prefix rather than wait for the rest.
    let mut bytes = support::frame_len_prefix(decdn_protocol::MAX_CLIENT_CONTROL_FRAME + 1);
    bytes.extend_from_slice(&[0u8; 512]);
    send.write_all(&bytes)
        .await
        .map_err(|e| anyhow::anyhow!("write prefix: {e}"))?;
    tokio::time::timeout(
        Duration::from_secs(10),
        assert_stream_reset(&mut recv, 0x02),
    )
    .await
    .map_err(|_| anyhow::anyhow!("the oversized request was not refused on its prefix"))??;
    anyhow::ensure!(
        counter(&metrics, "decdn_serve_stream_request_unreadable_total")? == 1,
        "an oversized request is counted as unreadable"
    );
    support::assert_inbound_failures_attributed(&metrics, 1).await?;

    conn.close(0u32.into(), b"done");
    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// Payload bytes per `ChunkData` message when a hostile upstream frames bao wire.
const LYING_FRAME: usize = 64 * 1024;

/// Bao interleaved WIRE bytes for the whole of `payload` (content plus proof, ADR
/// 038) — the header-stripped stream a `cdn/client/v1` server emits. Lets a
/// hostile server serve the encoding of a DIFFERENT blob under the requested hash.
fn honest_bao_wire(payload: &[u8]) -> anyhow::Result<Vec<u8>> {
    support::honest_bao_wire_range(payload, 0, 0)
}

/// How a [`serve_lying_stream`] upstream misbehaves after signing a valid
/// `StreamResponse`.
#[derive(Clone, Copy)]
enum Lie {
    /// Stream the honest wire, then one extra full frame past the promised
    /// length — the OOM / overpay shape the client's overrun guard closes.
    OverSend,
    /// Stream the bao encoding of a different blob of the SAME length under the
    /// requested hash — a paid-but-corrupt delivery the client's verifier rejects.
    WrongBytes,
    /// Stream the honest wire with extra bytes appended to its LAST frame, so
    /// the frame straddles the promised length — the shape that trips the
    /// receive loop's mid-stream `cumulative > expected_wire` overrun guard
    /// (a whole extra frame, `OverSend`, surfaces at `finish` instead).
    OverSendStraddling,
    /// Sign an inflated `total_bytes` and stream framed garbage in `frame`-byte
    /// messages for as long as the buyer keeps reading (#1985) — the
    /// bill-for-garbage shape whose exposure the as-it-arrives verifier bounds to
    /// the bytes that landed before the first unverifiable chunk group. With
    /// `served_wire` non-empty, that honest prefix streams first (in
    /// [`LYING_FRAME`] frames) and the garbage follows it.
    InflatedGarbage {
        /// Payload size of each garbage `ChunkData` frame.
        frame: usize,
    },
    /// Answer the request with a length prefix past
    /// [`decdn_protocol::MAX_STREAM_RESPONSE_FRAME`] and a little of its body, then
    /// stall with the send side open: the shape that would make the buyer buffer
    /// a chunk-sized `StreamResponse` for as long as its pull deadline allows.
    OversizedResponse,
}

/// A raw `cdn/client/v1` upstream that accepts the request, signs a VALID
/// `StreamResponse` (so the buyer opens the stream and starts paying), then lies
/// on the byte stream per [`Lie`]. Models the hostile server the buyer's own
/// receive-side guards defend against — the counterpart to the payment-fault
/// tests, which model a hostile client. `acked` fires once the buyer
/// acknowledges every byte the server wrote, so a test can act on a stream
/// whose frames have all arrived.
async fn serve_lying_stream(
    conn: Connection,
    eth: &Arc<PrivateKeySigner>,
    stream_dom: &Eip712Domain,
    served_wire: &[u8],
    advertised_total_bytes: u64,
    lie: Lie,
    acked: Option<tokio::sync::oneshot::Sender<()>>,
) -> anyhow::Result<()> {
    let (mut send, mut recv) = conn
        .accept_bi()
        .await
        .map_err(|e| anyhow::anyhow!("accept_bi: {e}"))?;
    let req = match read_client_msg(&mut recv).await? {
        ClientMessage::StreamRequest(req) => req,
        other => anyhow::bail!("lying upstream: expected a StreamRequest, got {other:?}"),
    };
    if matches!(lie, Lie::OversizedResponse) {
        let mut bytes = support::frame_len_prefix(decdn_protocol::MAX_STREAM_RESPONSE_FRAME + 1);
        bytes.extend_from_slice(&[0u8; 512]);
        send.write_all(&bytes)
            .await
            .map_err(|e| anyhow::anyhow!("write oversized response prefix: {e}"))?;
        conn.closed().await;
        return Ok(());
    }

    let body = StreamResponseBody {
        hash: req.hash,
        ok: true,
        rate_per_mb: RATE_PER_MB,
        timestamp_us: req.timestamp_us,
    };
    let operator_sig = StreamSigData::from_response_body(&body)
        .sign(eth.as_ref(), stream_dom)
        .map_err(|e| anyhow::anyhow!("operator sign: {e}"))?
        .as_bytes()
        .to_vec();
    let resp = StreamResponse { body, operator_sig };
    write_frame(
        &mut send,
        &encode_stream_response(
            &resp,
            Some(&support::proven_ext(&resp, advertised_total_bytes)),
        )?,
    )
    .await
    .map_err(|e| anyhow::anyhow!("write response: {e}"))?;

    let frames: Vec<&[u8]> = served_wire.chunks(LYING_FRAME).collect();
    for (i, chunk) in frames.iter().enumerate() {
        let mut payload = chunk.to_vec();
        if matches!(lie, Lie::OverSendStraddling) && i + 1 == frames.len() {
            // The final honest frame carries a tail past the promised length.
            payload.extend(std::iter::repeat_n(0u8, 4096));
        }
        write_client_msg(
            &mut send,
            &ClientMessage::ChunkData(ChunkData::new(payload)?),
        )
        .await?;
    }

    match lie {
        Lie::OverSendStraddling | Lie::OversizedResponse => {
            // The buyer bails on the straddling frame before any `StreamEnd`, so
            // nothing more is owed here.
        }
        Lie::InflatedGarbage { frame } => {
            // Keep pushing garbage until the buyer closes the connection: a
            // write error is the expected end of this lie, not a test fault.
            let mut garbage = vec![0u8; frame];
            let mut noise: u64 = 0x9e37_79b9_7f4a_7c15;
            loop {
                for b in &mut garbage {
                    noise ^= noise << 13;
                    noise ^= noise >> 7;
                    noise ^= noise << 17;
                    *b = noise.to_le_bytes().first().copied().unwrap_or(0);
                }
                let msg = ClientMessage::ChunkData(ChunkData::new(garbage.clone())?);
                if write_client_msg(&mut send, &msg).await.is_err() {
                    break;
                }
            }
        }
        Lie::OverSend => {
            // One extra full frame past the promised length: the buyer's decoder
            // consumes exactly the promised wire, so the frame surfaces at
            // `finish` as `ChunkData` after the promised total; it bails before
            // any `StreamEnd`, so nothing more is owed here.
            write_client_msg(
                &mut send,
                &ClientMessage::ChunkData(ChunkData::new(vec![0u8; LYING_FRAME])?),
            )
            .await?;
        }
        Lie::WrongBytes => {
            // The promised byte count is honest. The buyer verifies each chunk
            // group as it lands and drops the connection at the first mismatch;
            // tolerate whatever it sent before that and close cleanly so the
            // failure is unambiguously the integrity check, not a truncated
            // stream.
            let _ = read_client_msg(&mut recv).await;
            let _ = write_client_msg(&mut send, &ClientMessage::StreamEnd).await;
        }
    }
    let _ = send.finish();
    if let Some(acked) = acked
        && matches!(send.stopped().await, Ok(None))
    {
        let _ = acked.send(());
    }
    conn.closed().await;
    Ok(())
}

/// Spawn a one-connection [`serve_lying_stream`] server.
fn spawn_lying_server(
    ep: Endpoint,
    eth: Arc<PrivateKeySigner>,
    stream_dom: Eip712Domain,
    served_wire: Vec<u8>,
    advertised_total_bytes: u64,
    lie: Lie,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        if let Ok(conn) = support::accept_one(&ep).await {
            let _ = serve_lying_stream(
                conn,
                &eth,
                &stream_dom,
                &served_wire,
                advertised_total_bytes,
                lie,
                None,
            )
            .await;
        }
    })
}

/// The buyer rejects a server that streams more bytes than its signed
/// `StreamResponse` promised (ADR 005 §`cdn/client/v1`). The decoder consumes
/// exactly the promised wire, so the extra frame surfaces at `finish` as
/// `ChunkData` after the promised total; a frame that lands mid-stream trips the
/// `cumulative > expected_wire` overrun guard instead. Either way the fetch
/// bails before the extra bytes can drive an OOM or an overpay. Both surface
/// as the typed `OverDelivered`, which `decdn_client::verdict` judges
/// `Cause::Corruption`.
#[tokio::test(flavor = "multi_thread")]
async fn client_rejects_a_server_that_oversends_past_the_promised_length() -> anyhow::Result<()> {
    // Under one interval, so the honest wire is a single closing-voucher span and
    // the extra frame is unambiguously past the promise.
    let payload = vec![0x2Du8; 256 * 1024];
    let hash = support::register_payload(&payload);
    let wire = honest_bao_wire(&payload)?;
    let total_bytes = payload.len() as u64;

    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let server_task = spawn_lying_server(
        server_ep.clone(),
        Arc::clone(&server_eth),
        stream_domain(),
        wire,
        total_bytes,
        Lie::OverSend,
    );
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let ctx = pool_context(
        &client_ep,
        Arc::new(PrivateKeySigner::random()),
        U256::from(10_000_000u64),
    );
    let err = stream_fetch(
        &client_ep,
        target,
        &ctx,
        &stream_domain(),
        *hash.as_bytes(),
        0,
        now_us(),
        Duration::from_secs(20),
    )
    .await
    .err()
    .ok_or_else(|| anyhow::anyhow!("an over-sending server must fail the fetch"))?;
    let msg = format!("{err:#}");
    anyhow::ensure!(
        msg.contains("more than") || msg.contains("after the promised total"),
        "the fetch must fail on the over-delivery guard, got: {msg}"
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// A node that takes payment and then cleanly `StreamEnd`s with ZERO delivery
/// failed the stream's delivery (ADR 003 § Credit Window): the payer writes off
/// what it paid on the stream, the operator's lost count grows, and the payer's
/// next window toward that node shrinks.
#[tokio::test(flavor = "multi_thread")]
async fn a_zero_byte_stream_end_against_held_credit_is_written_off() -> anyhow::Result<()> {
    // Sub-chunk, so the opening payment is a single closing voucher — the one
    // message the lying server reads before it ends the stream.
    let payload = vec![0x2Fu8; 256 * 1024];
    let hash = support::register_payload(&payload);
    let total_bytes = payload.len() as u64;

    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    // ZERO wire frames: the server signs an honest response, reads the opening
    // voucher, and ends the stream having delivered nothing.
    let server_task = spawn_lying_server(
        server_ep.clone(),
        Arc::clone(&server_eth),
        stream_domain(),
        Vec::new(),
        total_bytes,
        Lie::WrongBytes,
    );
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let ctx = pool_context(
        &client_ep,
        Arc::new(PrivateKeySigner::random()),
        U256::from(10_000_000u64),
    );
    let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
    // Seed enough verified history that the trust window sits ABOVE the floor,
    // so the write-off's shrink is observable.
    ledger.trust().note_verified(100 * 1024 * 1024);
    let window_before = ledger.trust().window_bytes(RATE_PER_MB);

    let sd = stream_domain();
    let err = stream_fetch_shared(
        &client_ep,
        target,
        &ctx,
        &ledger,
        &sd,
        *hash.as_bytes(),
        0,
        now_us(),
        PullDeadlines::whole_transfer(Duration::from_secs(20)),
        0,
        0,
    )
    .await
    .err()
    .ok_or_else(|| anyhow::anyhow!("a zero-byte delivery must fail the fetch"))?;
    let msg = format!("{err:#}");
    anyhow::ensure!(
        msg.contains("promised wire bytes") || msg.contains("truncated"),
        "the fetch must fail short of the promise, got: {msg}"
    );

    anyhow::ensure!(
        ledger.trust().lost() > 0,
        "a clean zero-byte StreamEnd after payment must book the payment as lost"
    );
    anyhow::ensure!(
        ledger.trust().outstanding() == 0,
        "the written-off credit leaves the outstanding total, got {}",
        ledger.trust().outstanding()
    );
    let window_after = ledger.trust().window_bytes(RATE_PER_MB);
    anyhow::ensure!(
        window_after < window_before,
        "the written-off credit must shrink the next window: {window_before} -> {window_after}"
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// A PARTIAL delivery before an early `StreamEnd` is a failed delivery too
/// (ADR 003 § Credit Window): the payer does not take the node's word for why
/// the stream ended. It writes off what it paid on the stream and did not
/// receive verified, and no more: the verified prefix is not lost.
#[tokio::test(flavor = "multi_thread")]
async fn a_partial_delivery_before_an_early_stream_end_writes_off_the_unverified_rest()
-> anyhow::Result<()> {
    let payload = vec![0x3Fu8; 1024 * 1024 + 512 * 1024];
    let hash = support::register_payload(&payload);
    let wire = honest_bao_wire(&payload)?;
    let total_bytes = payload.len() as u64;
    // An honest, frame-aligned PREFIX of the whole-blob wire: the client
    // verifies these groups as they land, then reads the early `StreamEnd`.
    let prefix = wire
        .get(..8 * LYING_FRAME)
        .ok_or_else(|| anyhow::anyhow!("the wire must exceed the prefix"))?
        .to_vec();

    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let server_task = spawn_lying_server(
        server_ep.clone(),
        Arc::clone(&server_eth),
        stream_domain(),
        prefix,
        total_bytes,
        Lie::WrongBytes,
    );
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let ctx = pool_context(
        &client_ep,
        Arc::new(PrivateKeySigner::random()),
        U256::from(10_000_000u64),
    );
    let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
    let sd = stream_domain();
    let err = stream_fetch_shared(
        &client_ep,
        target,
        &ctx,
        &ledger,
        &sd,
        *hash.as_bytes(),
        0,
        now_us(),
        PullDeadlines::whole_transfer(Duration::from_secs(20)),
        0,
        0,
    )
    .await
    .err()
    .ok_or_else(|| anyhow::anyhow!("a truncated delivery must fail the fetch"))?;
    let msg = format!("{err:#}");
    anyhow::ensure!(
        msg.contains("promised wire bytes") || msg.contains("truncated"),
        "the fetch must fail short of the promise, got: {msg}"
    );

    let lost = ledger.trust().lost();
    let verified = ledger.trust().verified();
    anyhow::ensure!(
        lost > 0,
        "an early StreamEnd fails the delivery, so the unverified rest is lost"
    );
    anyhow::ensure!(
        verified > 0,
        "the honest prefix verified and is not part of the loss"
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// A stop reads the frames that have already arrived past the split, without
/// waiting, and counts each one as wire bytes, the frame past the promised
/// length included. No decoder verifies them, so no voucher pays for them.
/// The stop runs only once the buyer has acknowledged every frame, so the
/// count is exact.
#[tokio::test(flavor = "multi_thread")]
async fn a_stop_counts_the_frames_it_reads_past_the_split_as_wire_bytes() -> anyhow::Result<()> {
    use decdn_client::PeerSource;
    use decdn_client::source::BlobSource as _;

    // Under one interval, so the leg pays nothing before the stop.
    let payload = vec![0x2Eu8; 256 * 1024];
    let hash = support::register_payload(&payload);
    let wire = honest_bao_wire(&payload)?;
    let honest = u64::try_from(wire.len())?;
    let total = u64::try_from(payload.len())?;

    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let (acked_tx, acked_rx) = tokio::sync::oneshot::channel();
    let server_task = {
        let (ep, eth) = (server_ep.clone(), Arc::clone(&server_eth));
        tokio::spawn(async move {
            if let Ok(conn) = support::accept_one(&ep).await {
                let _ = serve_lying_stream(
                    conn,
                    &eth,
                    &stream_domain(),
                    &wire,
                    total,
                    Lie::OverSend,
                    Some(acked_tx),
                )
                .await;
            }
        })
    };
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let ctx = pool_context(
        &client_ep,
        Arc::new(PrivateKeySigner::random()),
        U256::from(10_000_000u64),
    );
    let ledger = Arc::new(ctx.new_ledger());
    let stream_dom = stream_domain();
    let source = PeerSource::new(
        &client_ep,
        target,
        Arc::new(std::sync::Mutex::new(ctx)),
        Arc::clone(&ledger),
        &stream_dom,
        decdn_protocol::client::NO_NAMESPACE,
        0,
        decdn_client::RateCeiling::new(u64::MAX),
        PullDeadlines::new(Duration::from_secs(10), Duration::from_secs(10), 0)?,
        None,
    );

    let range = decdn_bao_range::align_range(0, total, total)?;
    let (_header, mut reader) = source.open(*hash.as_bytes(), range).await?;
    let verified = read_groups(&mut reader, honest, 16 * 1024).await?;
    anyhow::ensure!(verified < honest, "the leg must stop before its end");
    // The stop reads only what has already arrived: wait until the buyer
    // acknowledges every frame, the one past the promised length included.
    tokio::time::timeout(Duration::from_secs(10), acked_rx)
        .await
        .map_err(|_| anyhow::anyhow!("the buyer never acknowledged every frame"))?
        .map_err(|_| anyhow::anyhow!("the server stopped before every frame was acknowledged"))?;
    source.stop(reader).await?;

    let wire = ledger.wire_bytes();
    let over = u64::try_from(LYING_FRAME)?;
    anyhow::ensure!(
        wire == honest + over,
        "the stop counts the honest {honest} wire bytes and the {over}-byte frame past them: \
         {wire}"
    );
    anyhow::ensure!(
        U256::from(wire) > ledger.paid_bytes(),
        "the frames past the split are never paid for: {wire} wire, {} paid",
        ledger.paid_bytes()
    );

    drop(source);
    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// The mid-stream overrun guard: a frame that STRADDLES the promised length
/// trips `cumulative > expected_wire` inside the receive loop — before the
/// straddling frame is paid for — rather than reaching `finish` (ADR 005
/// §`cdn/client/v1`).
#[tokio::test(flavor = "multi_thread")]
async fn client_rejects_a_frame_that_straddles_the_promised_length() -> anyhow::Result<()> {
    let payload = vec![0x2Eu8; 256 * 1024];
    let hash = support::register_payload(&payload);
    let wire = honest_bao_wire(&payload)?;
    let total_bytes = payload.len() as u64;

    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let server_task = spawn_lying_server(
        server_ep.clone(),
        Arc::clone(&server_eth),
        stream_domain(),
        wire,
        total_bytes,
        Lie::OverSendStraddling,
    );
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let ctx = pool_context(
        &client_ep,
        Arc::new(PrivateKeySigner::random()),
        U256::from(10_000_000u64),
    );
    let mut progress = VoucherProgress::default();
    let err = stream_fetch_tracked(
        &client_ep,
        target,
        &ctx,
        &stream_domain(),
        *hash.as_bytes(),
        decdn_protocol::client::NO_NAMESPACE,
        0,
        now_us(),
        PullDeadlines::whole_transfer(Duration::from_secs(20)),
        0,
        0,
        &mut progress,
    )
    .await
    .err()
    .ok_or_else(|| anyhow::anyhow!("a straddling frame must fail the fetch"))?;
    let msg = format!("{err:#}");
    anyhow::ensure!(
        msg.contains("more than"),
        "the fetch must fail on the mid-stream overrun guard, got: {msg}"
    );
    // The payer pays ahead at most its window toward an untrusted node, and the
    // straddling frame adds nothing to that.
    anyhow::ensure!(
        progress.advanced().is_none_or(
            |(bytes, _)| bytes <= U256::from(decdn_client::payer_window::WINDOW_FLOOR_BYTES)
        ),
        "the straddling frame is paid for past the payer's window: {:?}",
        progress.advanced()
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// The buyer rejects hash-mismatched bytes: a server that serves the bao encoding
/// of a DIFFERENT blob under the requested hash passes the framing but fails
/// verification, so the fetch returns the typed [`HashMismatch`] and surfaces no
/// bytes (ADR 038 §Receive side).
#[tokio::test(flavor = "multi_thread")]
async fn client_rejects_hash_mismatched_bytes() -> anyhow::Result<()> {
    // Two distinct blobs of the SAME length: the wire lengths match, so the
    // buyer reads exactly the promised count and the only thing wrong is content.
    let wanted = vec![0x11u8; 256 * 1024];
    let served = vec![0x22u8; 256 * 1024];
    let wanted_hash = support::register_payload(&wanted);
    anyhow::ensure!(Hash::new(&served) != wanted_hash, "fixtures must differ");
    let served_wire = honest_bao_wire(&served)?;
    let total_bytes = wanted.len() as u64;

    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let server_task = spawn_lying_server(
        server_ep.clone(),
        Arc::clone(&server_eth),
        stream_domain(),
        served_wire,
        total_bytes,
        Lie::WrongBytes,
    );
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let ctx = pool_context(
        &client_ep,
        Arc::new(PrivateKeySigner::random()),
        U256::from(10_000_000u64),
    );
    let err = stream_fetch(
        &client_ep,
        target,
        &ctx,
        &stream_domain(),
        *wanted_hash.as_bytes(),
        0,
        now_us(),
        Duration::from_secs(20),
    )
    .await
    .err()
    .ok_or_else(|| anyhow::anyhow!("a hash-mismatched delivery must fail the fetch"))?;
    anyhow::ensure!(
        err.downcast_ref::<HashMismatch>().is_some(),
        "the fetch must fail with the typed HashMismatch, got: {err:#}"
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// A server claiming `total_bytes == 0` for a NON-empty requested hash is
/// rejected at the open with the typed [`decdn_client::UnprovenSize`]: no
/// proof proves a size of zero for any root but the empty one, so the fetch
/// never reaches an empty stream it would have to anchor (#1054).
#[tokio::test(flavor = "multi_thread")]
async fn client_rejects_an_empty_claim_for_a_non_empty_hash() -> anyhow::Result<()> {
    let wanted_hash = support::register_payload(b"not the empty blob");

    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    // No wire at all and an honest-looking `total_bytes = 0`: `WrongBytes` then
    // just tolerates the buyer's abort and sends `StreamEnd`.
    let server_task = spawn_lying_server(
        server_ep.clone(),
        Arc::clone(&server_eth),
        stream_domain(),
        Vec::new(),
        0,
        Lie::WrongBytes,
    );
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let ctx = pool_context(
        &client_ep,
        Arc::new(PrivateKeySigner::random()),
        U256::from(10_000_000u64),
    );
    let err = stream_fetch(
        &client_ep,
        target,
        &ctx,
        &stream_domain(),
        *wanted_hash.as_bytes(),
        0,
        now_us(),
        Duration::from_secs(20),
    )
    .await
    .err()
    .ok_or_else(|| anyhow::anyhow!("an empty claim for a non-empty hash must fail the fetch"))?;
    anyhow::ensure!(
        err.downcast_ref::<decdn_client::UnprovenSize>().is_some(),
        "the fetch must fail with the typed UnprovenSize, got: {err:#}"
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// Run one `stream_fetch_tracked` against a [`Lie::InflatedGarbage`] server that
/// signs the true 32 MiB `total_bytes` of `hash`, with its size proof, and
/// streams `frame`-byte garbage, returning the error and the buyer's paid
/// watermark.
async fn fetch_inflated_garbage(frame: usize) -> anyhow::Result<(anyhow::Error, VoucherProgress)> {
    // A real 32 MiB blob, so the size proves and the garbage is what fails.
    let claimed_total: u64 = 32 << 20;
    let hash = support::register_payload(vec![0x42u8; usize::try_from(claimed_total)?]);

    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let server_task = spawn_lying_server(
        server_ep.clone(),
        Arc::clone(&server_eth),
        stream_domain(),
        Vec::new(),
        claimed_total,
        Lie::InflatedGarbage { frame },
    );
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    // A deposit that could pay for the whole inflated claim many times over, so
    // the spend bound under test is the verifier's, not the deposit's.
    let ctx = pool_context(
        &client_ep,
        Arc::new(PrivateKeySigner::random()),
        U256::from(1_000_000_000u64),
    );
    let mut progress = VoucherProgress::default();
    let err = stream_fetch_tracked(
        &client_ep,
        target,
        &ctx,
        &stream_domain(),
        *hash.as_bytes(),
        decdn_protocol::client::NO_NAMESPACE,
        0,
        now_us(),
        PullDeadlines::whole_transfer(Duration::from_secs(20)),
        // No buyer-side size ceiling: the bound under test is verification, not
        // `max_blob_size_bytes`.
        0,
        0,
        &mut progress,
    )
    .await
    .err()
    .ok_or_else(|| anyhow::anyhow!("a garbage delivery must fail the fetch"))?;

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok((err, progress))
}

/// A provider that streams framed garbage (#1985) gets no more than the payer's
/// opening window: the verifier rejects the first chunk group as it lands, so the
/// payer pays nothing past what it fronted, and the fetch surfaces the typed
/// [`HashMismatch`].
#[tokio::test(flavor = "multi_thread")]
async fn client_pays_only_its_opening_window_for_garbage() -> anyhow::Result<()> {
    let (err, progress) = fetch_inflated_garbage(LYING_FRAME).await?;
    anyhow::ensure!(
        err.downcast_ref::<HashMismatch>().is_some(),
        "garbage must surface the typed HashMismatch, got: {err:#}"
    );
    // The payer risks at most its opening window toward an untrusted node, and
    // the first chunk group fails before it pays more.
    anyhow::ensure!(
        progress.advanced().is_none_or(
            |(bytes, _)| bytes <= U256::from(decdn_client::payer_window::WINDOW_FLOOR_BYTES)
        ),
        "garbage is paid for past the payer's opening window: {:?}",
        progress.advanced()
    );
    Ok(())
}

/// A `StreamResponse` frame announced past
/// [`decdn_protocol::MAX_STREAM_RESPONSE_FRAME`] fails the pull on its length
/// prefix alone (ADR 005 § Frame ceilings). The buyer does not buffer toward the
/// announced length or wait out its pull deadline for it, and pays nothing. The
/// daemon reads every upstream response through this path.
#[tokio::test(flavor = "multi_thread")]
async fn client_refuses_an_oversized_stream_response_on_its_prefix() -> anyhow::Result<()> {
    let hash = support::register_payload(b"a blob behind an oversized response");
    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let server_task = spawn_lying_server(
        server_ep.clone(),
        Arc::clone(&server_eth),
        stream_domain(),
        Vec::new(),
        1024,
        Lie::OversizedResponse,
    );
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let ctx = pool_context(
        &client_ep,
        Arc::new(PrivateKeySigner::random()),
        U256::from(10_000_000u64),
    );
    let mut progress = VoucherProgress::default();
    let started = std::time::Instant::now();
    let err = stream_fetch_tracked(
        &client_ep,
        target,
        &ctx,
        &stream_domain(),
        *hash.as_bytes(),
        decdn_protocol::client::NO_NAMESPACE,
        0,
        now_us(),
        PullDeadlines::whole_transfer(Duration::from_secs(20)),
        0,
        0,
        &mut progress,
    )
    .await
    .err()
    .ok_or_else(|| anyhow::anyhow!("an oversized response must fail the fetch"))?;
    anyhow::ensure!(
        started.elapsed() < Duration::from_secs(10),
        "the buyer waited {:?} on an oversized response",
        started.elapsed()
    );
    anyhow::ensure!(
        format!("{err:#}").contains("exceeds the frame ceiling"),
        "an oversized response must fail on the frame ceiling, got: {err:#}"
    );
    anyhow::ensure!(
        progress.advanced().is_none(),
        "nothing is paid before a response is read: {:?}",
        progress.advanced()
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// The exposure bound (#1985): what an inflated-garbage provider can bill is the
/// wire bytes that arrived before the first unverifiable chunk group — here one
/// frame of the largest legal size, a full [`decdn_protocol::CHUNK_BYTES`]
/// payload — and never the 32 MiB it signed for. A reveal pays for received
/// bytes, not verified ones, so the bound is a frame plus a metering interval,
/// not zero; pinning it here is what keeps verification from ever being
/// deferred to stream end, with every reveal released before it.
#[tokio::test(flavor = "multi_thread")]
async fn client_spend_on_a_garbage_stream_is_bounded_by_one_frame() -> anyhow::Result<()> {
    let frame = usize::try_from(decdn_protocol::CHUNK_BYTES)?;
    let (err, progress) = fetch_inflated_garbage(frame).await?;
    anyhow::ensure!(
        err.downcast_ref::<HashMismatch>().is_some(),
        "garbage must surface the typed HashMismatch, got: {err:#}"
    );
    // The bound under test is the UPPER one. A stricter receiver that paid
    // nothing would tighten the bound, not break it.
    let paid_bytes = progress.advanced().map_or(U256::ZERO, |(bytes, _)| bytes);
    anyhow::ensure!(
        paid_bytes <= U256::from(frame),
        "paid {paid_bytes} bytes, more than the single {frame}-byte frame that arrived"
    );
    anyhow::ensure!(
        paid_bytes < U256::from(32u64 << 20),
        "paid {paid_bytes} bytes against a 32 MiB claim: the claim must never be billed"
    );
    Ok(())
}

/// A frame past [`decdn_protocol::MAX_CHUNK_FRAME`] never reaches the decoder or
/// the meter (ADR 005 § Frame ceilings): the payer refuses it on its length prefix,
/// so a provider cannot make the buyer buffer an oversized frame or pay past the
/// window the payer fronted. Here a 3 MiB garbage frame fails the fetch.
#[tokio::test(flavor = "multi_thread")]
async fn client_refuses_a_frame_past_the_chunk_ceiling() -> anyhow::Result<()> {
    let (err, progress) = fetch_inflated_garbage(3 * 1024 * 1024).await?;
    anyhow::ensure!(
        format!("{err:#}").contains("exceeds the frame ceiling"),
        "an oversized frame must fail on the frame ceiling, got: {err:#}"
    );
    // The payer risks at most its opening window toward an untrusted node.
    anyhow::ensure!(
        progress.advanced().is_none_or(
            |(bytes, _)| bytes <= U256::from(decdn_client::payer_window::WINDOW_FLOOR_BYTES)
        ),
        "an oversized frame is paid for past the payer's opening window: {:?}",
        progress.advanced()
    );
    Ok(())
}

/// The exposure bound with a verified prefix (#1985): a provider that streams
/// honest wire for the first ~2.5 MiB of a 4 MiB blob and garbage from there on
/// (under an honest `total_bytes`) is paid for the verified prefix and nothing
/// beyond it — not the corrupt group, not the rest of the blob. Pins the bound in
/// the shape that matters: payment for verified groups coexists with the
/// cut-off at the first unverifiable one, and the two 1 MiB reveals the prefix
/// earns prove the bound is about *where the decoder stops*, not "pay nothing".
#[tokio::test(flavor = "multi_thread")]
async fn client_pays_for_an_honest_prefix_and_stops_at_the_first_bad_group() -> anyhow::Result<()> {
    let payload = vec![0x5Du8; 4 * 1024 * 1024];
    let hash = support::register_payload(&payload);
    let total_bytes = payload.len() as u64;
    let mut wire = honest_bao_wire(&payload)?;
    // Corrupt every byte from ~2.5 MiB of wire onward: the group holding that
    // position fails to verify, and nothing after it can.
    let corrupt_from = 2_500_000usize;
    for b in wire.iter_mut().skip(corrupt_from) {
        *b ^= 0xff;
    }

    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let server_task = spawn_lying_server(
        server_ep.clone(),
        Arc::clone(&server_eth),
        stream_domain(),
        wire,
        total_bytes,
        Lie::WrongBytes,
    );
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let ctx = pool_context(
        &client_ep,
        Arc::new(PrivateKeySigner::random()),
        U256::from(1_000_000_000u64),
    );
    let mut progress = VoucherProgress::default();
    let err = stream_fetch_tracked(
        &client_ep,
        target,
        &ctx,
        &stream_domain(),
        *hash.as_bytes(),
        decdn_protocol::client::NO_NAMESPACE,
        0,
        now_us(),
        PullDeadlines::whole_transfer(Duration::from_secs(20)),
        0,
        0,
        &mut progress,
    )
    .await
    .err()
    .ok_or_else(|| anyhow::anyhow!("a corrupt tail must fail the fetch"))?;
    anyhow::ensure!(
        err.downcast_ref::<HashMismatch>().is_some(),
        "the corrupt tail must surface the typed HashMismatch, got: {err:#}"
    );
    let (paid, _) = progress
        .advanced()
        .ok_or_else(|| anyhow::anyhow!("the verified prefix spans two metering intervals"))?;
    // The decoder consumed every honest byte before the corrupt group, so at least
    // the two whole 1 MiB intervals inside the prefix were revealed...
    anyhow::ensure!(
        paid >= U256::from(2u64 << 20),
        "paid {paid} wire bytes for a ~2.5 MiB verified prefix"
    );
    // ...and no more than one payer window past the first corrupt byte: the
    // payer pays ahead of verification by at most its window, which the
    // verified prefix sizes (ADR 003 § Credit Window).
    let window = decdn_client::payer_window::PayAheadPolicy::new().window_bytes(
        corrupt_from as u64,
        0,
        RATE_PER_MB,
    );
    let bound = U256::from(corrupt_from as u64 + window);
    anyhow::ensure!(
        paid <= bound,
        "paid {paid} wire bytes, past the first corrupt byte at {bound}"
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// The request-read timeout tears down a stream whose opener goes silent: a peer
/// that opens a bidi stream and sends no `StreamRequest` is reset once
/// `REQUEST_READ_TIMEOUT` elapses, with the no-error code (a stalled peer is not
/// a protocol fault) — the node never blocks a serve slot on a silent opener.
#[tokio::test(flavor = "multi_thread")]
async fn request_read_timeout_resets_a_silent_opener() -> anyhow::Result<()> {
    let payload = vec![0x61u8; 64 * 1024];
    let (cache, _hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let (store, _signer, _deposit) = seeded_store()?;

    let (target, _server_eth, server_ep, server_task) =
        spawn_handler_server(cache, store, RATE_PER_MB, 16).await?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let conn = client_ep
        .connect(target, ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;

    // Open a stream and send only a frame LENGTH prefix, withholding the body: the
    // stream reaches the server (an unwritten `open_bi` never does), which parks in
    // `read_first_message`'s framed read and must give up at the request-read
    // timeout (5s). `send` is held for the whole wait so the client does not FIN
    // and end the read early — the reset must be the server's timeout, not our EOF.
    let (mut send, mut recv) = conn
        .open_bi()
        .await
        .map_err(|e| anyhow::anyhow!("open_bi: {e}"))?;
    send.write_all(&[64u8])
        .await
        .map_err(|e| anyhow::anyhow!("write frame len: {e}"))?;

    // The parked read is reset (or the connection closed) once the timeout fires;
    // either way no frame is ever readable. A clean empty EOF would mean the peer
    // FIN'd — impossible here, `send` is still open — so it is not accepted.
    let ended = tokio::time::timeout(
        Duration::from_secs(15),
        read_frame(&mut recv, decdn_protocol::MAX_CHUNK_FRAME),
    )
    .await;
    match ended {
        Ok(Err(_)) => {}
        Ok(Ok(frame)) => {
            anyhow::bail!(
                "server answered a partial request with a {}-byte frame",
                frame.len()
            )
        }
        Err(_elapsed) => {
            anyhow::bail!("server never reset a silent opener within the request-read timeout")
        }
    }
    drop(send);

    conn.close(0u32.into(), b"done");
    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// The proof wait tears down a parked paid delivery: a payer that reads the whole
/// blob and then withholds its closing voucher leaves the connection with no
/// transport progress, so it is cut off once `VOUCHER_READ_TIMEOUT` elapses (the
/// stream resets with no `StreamEnd`), and no watermark advances — a silent payer
/// cannot pin the serve loop indefinitely.
#[tokio::test(flavor = "multi_thread")]
async fn voucher_read_timeout_ends_a_parked_delivery() -> anyhow::Result<()> {
    // Under one credit-window floor, so the delivery parks at a single closing
    // voucher — the exact point `commit_one_proof` blocks under the timeout.
    let payload = vec![0x62u8; 64 * 1024];
    // Idle window well past the 10s no-progress proof wait the test is waiting
    // on, so the app-layer idle reaper never fires first.
    let fx = idle_fixture(&payload, Duration::from_secs(45)).await?;
    let blob = fx.blob(0)?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let conn = client_ep
        .connect(fx.target.clone(), ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let client_node_id = B256::from(*client_ep.id().as_bytes());
    let ext = binding_ext(&fx.client_signer, client_node_id)?;
    let mut stalled = stall_delivery_at_closing_voucher(
        &conn,
        *blob.hash.as_bytes(),
        blob.wire_bytes,
        Some(&ext),
    )
    .await?;

    // Withhold the voucher. The server is parked in `commit_one_proof`'s proof
    // wait and must give up at the no-progress timeout (10s), ending the stream
    // with no `StreamEnd` — whether by a reset or a clean close, the payment never
    // completes, so the next read yields an error rather than a `StreamEnd`.
    let ended =
        tokio::time::timeout(Duration::from_secs(20), read_client_msg(&mut stalled.recv)).await;
    match ended {
        Ok(Err(_)) => {}
        Ok(Ok(ClientMessage::StreamEnd)) => {
            anyhow::bail!("the delivery must not complete without a paid closing voucher")
        }
        Ok(Ok(other)) => anyhow::bail!("expected the stream to end unpaid, got {other:?}"),
        Err(_elapsed) => {
            anyhow::bail!("server never ended the parked delivery within its proof wait")
        }
    }

    // No voucher was ever accepted, so the lane watermark stayed at zero.
    let persisted = fx.store.load_all()?;
    if let Some(lane) = persisted.first() {
        anyhow::ensure!(
            lane.last_bytes_delivered() == U256::ZERO,
            "a timed-out delivery must advance no watermark, got {}",
            lane.last_bytes_delivered()
        );
    }

    shutdown([fx.server_task], [&client_ep, &fx.server_ep]).await?;
    Ok(())
}

/// The proof wait counts transport progress, and only progress extends it
/// (#2230). A payer that stops reading and paying right after the response
/// leaves the node's first credit window in its receive buffer: the connection
/// sends no new STREAM frame, so the node gives up on proof 1 at the 10s
/// no-progress timeout, well before the 30s proof-wait ceiling.
#[tokio::test(flavor = "multi_thread")]
async fn a_payer_that_stops_reading_faults_at_the_no_progress_timeout() -> anyhow::Result<()> {
    // Several chunks, so the node writes one credit window, then waits for the
    // proof of its first chunk. One window fits the client's stream receive
    // window, so the node's writes complete although the client reads nothing.
    let payload: Vec<u8> = (0..3 * 1024 * 1024u32).map(|i| (i % 251) as u8).collect();
    // Idle window well past the 30s ceiling, so the app-layer idle reaper never
    // fires first.
    let fx = idle_fixture(&payload, Duration::from_secs(45)).await?;
    let blob = fx.blob(0)?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let conn = client_ep
        .connect(fx.target.clone(), ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let client_node_id = B256::from(*client_ep.id().as_bytes());
    let ext = binding_ext(&fx.client_signer, client_node_id)?;

    let (mut send, mut recv) = conn
        .open_bi()
        .await
        .map_err(|e| anyhow::anyhow!("open_bi: {e}"))?;
    let req = StreamRequest {
        hash: *blob.hash.as_bytes(),
        namespace_id: decdn_protocol::client::NO_NAMESPACE,
        payment_pool: decdn_protocol::PoolAccount::eip155(CHAIN_ID, [0x34; 20]),
        pool_id: pool_id().into(),
        byte_offset: 0,
        byte_len: 0,
        timestamp_us: now_us(),
    };
    let request = encode_stream_request(&req, Some(&ext))
        .map_err(|e| anyhow::anyhow!("encode request: {e}"))?;
    write_frame(&mut send, &request)
        .await
        .map_err(|e| anyhow::anyhow!("write request: {e}"))?;
    let (resp, resp_ext) = read_stream_response(&mut recv).await?;
    anyhow::ensure!(resp.body.ok, "delivery refused: {:?}", resp_ext.error());
    // The first voucher admits the stream, so the paid stream's no-progress
    // wait applies from here, not the first-voucher deadline.
    admit_with_first_frames(&mut send, &mut recv, &fx.client_signer).await?;

    // Read nothing more and pay nothing more. The node ends the stream by
    // dropping its receive half, which stops this send half.
    let waiting_since = Instant::now();
    let stopped = tokio::time::timeout(Duration::from_secs(25), send.stopped()).await;
    let waited = waiting_since.elapsed();
    match stopped {
        Ok(Ok(_)) => {}
        Ok(Err(e)) => anyhow::bail!("the stream ended without a stop: {e}"),
        Err(_elapsed) => anyhow::bail!("the node held a silent payer past 25s"),
    }
    anyhow::ensure!(
        waited >= Duration::from_secs(9),
        "the node faulted the payer after {waited:?}, before the 10s no-progress timeout"
    );
    anyhow::ensure!(
        waited < Duration::from_secs(15),
        "the node held a payer with no transport progress for {waited:?}; it must fault \
         at the 10s no-progress timeout, not at the 30s ceiling"
    );

    // The stall is the payer's fault: it ends on exactly one inbound reason
    // counter, and that counter is not the node-fault one.
    support::assert_inbound_failures_attributed(&fx.metrics, 1).await?;
    anyhow::ensure!(
        counter(&fx.metrics, "decdn_serve_stream_node_fault_total")? == 0,
        "a stalled payer must not count as a node fault"
    );

    // Only the admitting voucher was accepted, so the lane watermark stays at
    // the bytes it paid.
    let persisted = fx.store.load_all()?;
    if let Some(lane) = persisted.first() {
        anyhow::ensure!(
            lane.last_bytes_delivered() == U256::from(ADMIT_PAY_BYTES),
            "the stalled delivery must advance the watermark by the admitting voucher \
             alone, got {}",
            lane.last_bytes_delivered()
        );
    }

    drop(recv);
    drop(send);
    conn.close(0u32.into(), b"done");
    shutdown([fx.server_task], [&client_ep, &fx.server_ep]).await?;
    Ok(())
}

/// The terminal signal [`serve_stop_send_then_signal`] sends once it has stopped
/// the buyer's send half — a clean end or a mid-stream rejection.
#[derive(Clone, Copy)]
enum StopThenSignal {
    /// A clean `StreamEnd` over the whole delivered blob — the completion race a
    /// node hits when it finishes and drops `recv`.
    End,
    /// A `StreamError::VoucherRejected` in place of a clean end — the typed
    /// rejection the node answers a spent pool with, whose reset otherwise masks
    /// the reason as an opaque write failure.
    Reject(VoucherRejectReason),
    /// A `StreamError::Declined`: the node gives the stream up after it sent bytes.
    Decline,
}

/// A raw `cdn/client/v1` upstream that signs a valid `StreamResponse`, STOPS the
/// buyer's send half at `stop` — *before* the closing voucher can be written —
/// streams the requested range, and finally sends a terminal signal.
///
/// The stop is issued causally before the chunk data the buyer must read to reach
/// its closing-voucher write: on localhost, in-order delivery means the buyer's
/// connection processes the `STOP_SENDING` before it has the bytes it needs, so the
/// buyer's write deterministically fails with the peer-stop. This is the exact
/// end-of-stream race a node produces when it writes `StreamEnd` and then drops its
/// `recv` (an implicit `STOP_SENDING(0)`) while the buyer is still flushing its
/// closing voucher.
async fn serve_stop_send_then_signal(
    conn: Connection,
    eth: &Arc<PrivateKeySigner>,
    stream_dom: &Eip712Domain,
    payload: &[u8],
    signal: StopThenSignal,
) -> anyhow::Result<()> {
    let total_bytes = u64::try_from(payload.len()).unwrap_or(u64::MAX);
    let (mut send, mut recv) = conn
        .accept_bi()
        .await
        .map_err(|e| anyhow::anyhow!("accept_bi: {e}"))?;
    let req = match read_client_msg(&mut recv).await? {
        ClientMessage::StreamRequest(req) => req,
        other => anyhow::bail!("stop-send upstream: expected a StreamRequest, got {other:?}"),
    };

    let body = StreamResponseBody {
        hash: req.hash,
        ok: true,
        rate_per_mb: RATE_PER_MB,
        timestamp_us: req.timestamp_us,
    };
    let operator_sig = StreamSigData::from_response_body(&body)
        .sign(eth.as_ref(), stream_dom)
        .map_err(|e| anyhow::anyhow!("operator sign: {e}"))?
        .as_bytes()
        .to_vec();
    let resp = StreamResponse { body, operator_sig };
    write_frame(
        &mut send,
        &encode_stream_response(&resp, Some(&support::proven_ext(&resp, total_bytes)))?,
    )
    .await
    .map_err(|e| anyhow::anyhow!("write response: {e}"))?;

    // Honour the requested range: a gap-driven re-open lands at the paid frontier,
    // and the honest wire for `[byte_offset, byte_len)` is its own range encoding.
    let served_wire = support::honest_bao_wire_range(payload, req.byte_offset, req.byte_len)?;
    let frames = served_wire.chunks(LYING_FRAME);

    // Stop the buyer's send half NOW — before the chunk data below, so the
    // `STOP_SENDING(0)` is processed by the buyer before it can read the bytes it
    // needs to reach its closing-voucher write. `0` is the no-error code a node's
    // own teardown uses.
    recv.stop(VarInt::from_u32(0))
        .map_err(|e| anyhow::anyhow!("stop recv: {e}"))?;

    for chunk in frames {
        write_client_msg(
            &mut send,
            &ClientMessage::ChunkData(ChunkData::new(chunk.to_vec())?),
        )
        .await?;
    }

    match signal {
        StopThenSignal::End => {
            write_client_msg(&mut send, &ClientMessage::StreamEnd).await?;
        }
        StopThenSignal::Reject(reason) => {
            write_client_msg(
                &mut send,
                &ClientMessage::StreamError(StreamError::VoucherRejected {
                    reason,
                    bundle: None,
                }),
            )
            .await?;
        }
        StopThenSignal::Decline => {
            write_client_msg(
                &mut send,
                &ClientMessage::StreamError(StreamError::Declined),
            )
            .await?;
        }
    }
    let _ = send.finish();
    conn.closed().await;
    Ok(())
}

/// Spawn a one-connection [`serve_stop_send_then_signal`] server.
fn spawn_stop_send_server(
    ep: Endpoint,
    eth: Arc<PrivateKeySigner>,
    stream_dom: Eip712Domain,
    payload: Vec<u8>,
    signal: StopThenSignal,
) -> tokio::task::JoinHandle<()> {
    spawn_stop_send_server_counting(ep, eth, stream_dom, payload, signal, 1, Arc::default())
}

/// Spawn a [`serve_stop_send_then_signal`] server that accepts up to `max_conns`
/// connections, counting each accept into `accepted`. A gap-driven buyer that does
/// not take the stopped leg as paid re-opens the gap on a fresh connection; the cap
/// turns such a re-leg loop into a fast open failure rather than a hang, and the
/// count is what a test asserts on.
#[allow(clippy::too_many_arguments)]
fn spawn_stop_send_server_counting(
    ep: Endpoint,
    eth: Arc<PrivateKeySigner>,
    stream_dom: Eip712Domain,
    payload: Vec<u8>,
    signal: StopThenSignal,
    max_conns: usize,
    accepted: Arc<std::sync::atomic::AtomicUsize>,
) -> tokio::task::JoinHandle<()> {
    use std::sync::atomic::Ordering;
    tokio::spawn(async move {
        let payload = Arc::new(payload);
        let mut serves = Vec::new();
        for _ in 0..max_conns {
            let Ok(conn) = support::accept_one(&ep).await else {
                break;
            };
            accepted.fetch_add(1, Ordering::SeqCst);
            let (eth, stream_dom, payload) =
                (Arc::clone(&eth), stream_dom.clone(), Arc::clone(&payload));
            serves.push(tokio::spawn(async move {
                let _ =
                    serve_stop_send_then_signal(conn, &eth, &stream_dom, &payload, signal).await;
            }));
        }
        for serve in serves {
            let _ = serve.await;
        }
    })
}

/// A buyer whose closing-voucher write is stopped surfaces the node's typed
/// `StreamError` — not an opaque write failure. When a node rejects a payer (a
/// spent pool) it writes `VoucherRejected` and resets; the reset otherwise masks
/// the typed reason as "write failed", and the fault classification that sends
/// a funding rejection to the recovery step keys on [`UpstreamVoucherRejected`]. Under one chunk, so the only voucher is the
/// closing one — the same end-of-stream write the sibling test covers, with a
/// rejection terminal in place of a clean `StreamEnd`. A write that fails mid-
/// delivery, with frames still in flight ahead of the terminal, is
/// `client_reads_past_in_flight_frames_to_a_typed_rejection`.
#[tokio::test(flavor = "multi_thread")]
async fn client_surfaces_typed_rejection_when_its_send_is_stopped_before_the_closing_voucher()
-> anyhow::Result<()> {
    let payload = vec![0x5Bu8; 256 * 1024];
    let hash = support::register_payload(&payload);

    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let server_task = spawn_stop_send_server(
        server_ep.clone(),
        Arc::clone(&server_eth),
        stream_domain(),
        payload.clone(),
        StopThenSignal::Reject(VoucherRejectReason::SpendingCapExhausted),
    );
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let ctx = pool_context(
        &client_ep,
        Arc::new(PrivateKeySigner::random()),
        U256::from(10_000_000u64),
    );
    let err = stream_fetch(
        &client_ep,
        target,
        &ctx,
        &stream_domain(),
        *hash.as_bytes(),
        0,
        now_us(),
        Duration::from_secs(20),
    )
    .await
    .err()
    .ok_or_else(|| anyhow::anyhow!("a rejected fetch must fail"))?;
    anyhow::ensure!(
        err.downcast_ref::<UpstreamVoucherRejected>().is_some(),
        "the fetch must surface the typed UpstreamVoucherRejected, got: {err:#}"
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// Fetch a 3 MiB blob from a [`spawn_stop_send_server`] that stops the buyer's
/// send half before any data, then sends the whole wire and `signal`. The
/// buyer's first proof write fails with most of the blob still in flight
/// ahead of the terminal message.
async fn fetch_with_frames_in_flight(signal: StopThenSignal) -> anyhow::Result<anyhow::Error> {
    let payload: Vec<u8> = (0..3 * 1024 * 1024u32).map(|i| (i % 239) as u8).collect();
    let hash = support::register_payload(&payload);

    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let server_task = spawn_stop_send_server(
        server_ep.clone(),
        Arc::clone(&server_eth),
        stream_domain(),
        payload,
        signal,
    );
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let ctx = pool_context(
        &client_ep,
        Arc::new(PrivateKeySigner::random()),
        U256::from(10_000_000u64),
    );
    let err = stream_fetch(
        &client_ep,
        target,
        &ctx,
        &stream_domain(),
        *hash.as_bytes(),
        0,
        now_us(),
        Duration::from_secs(20),
    )
    .await
    .err()
    .ok_or_else(|| anyhow::anyhow!("a fetch whose proof write fails mid-blob must fail"))?;
    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(err)
}

/// A node delivers ahead of payment within its credit window, so the frames it
/// sent before it rejected sit in front of its `StreamError`. The buyer whose
/// proof write fails reads past them to the typed rejection, which the reactive
/// top-up and the `UnderFold` heal key on (#2168).
#[tokio::test(flavor = "multi_thread")]
async fn client_reads_past_in_flight_frames_to_a_typed_rejection() -> anyhow::Result<()> {
    let err = fetch_with_frames_in_flight(StopThenSignal::Reject(
        VoucherRejectReason::SpendingCapExhausted,
    ))
    .await?;
    anyhow::ensure!(
        err.downcast_ref::<UpstreamVoucherRejected>().is_some(),
        "the fetch must surface the typed UpstreamVoucherRejected, got: {err:#}"
    );
    Ok(())
}

/// A refusal behind frames the buyer passed over is not a refusal before
/// delivery: the node took the stream's proof and sent bytes for it, so the
/// proof must stay committed.
#[tokio::test(flavor = "multi_thread")]
async fn a_refusal_behind_skipped_frames_is_not_before_delivery() -> anyhow::Result<()> {
    let err = fetch_with_frames_in_flight(StopThenSignal::Decline).await?;
    let refused = err
        .downcast_ref::<decdn_client::UpstreamRefused>()
        .ok_or_else(|| anyhow::anyhow!("the refusal must surface typed, got: {err:#}"))?;
    anyhow::ensure!(
        !refused.before_delivery(),
        "bytes arrived ahead of the refusal"
    );
    Ok(())
}

/// A `StreamEnd` behind frames the buyer passed over confirms nothing: the leg
/// did not take in those bytes, so it must not read as paid through its end.
#[tokio::test(flavor = "multi_thread")]
async fn a_stream_end_behind_skipped_frames_fails_the_leg() -> anyhow::Result<()> {
    let err = fetch_with_frames_in_flight(StopThenSignal::End).await?;
    anyhow::ensure!(
        format!("{err:#}").contains("did not take in"),
        "the fetch must fail on the skipped frames, got: {err:#}"
    );
    Ok(())
}

/// What one gap-driven `drive` against a stop-sending upstream left behind.
struct StopSendDrive {
    /// The `drive` outcome.
    result: anyhow::Result<()>,
    /// The lane the drive paid out of, read after `drive` returns.
    ledger: Arc<PoolLedger>,
    /// Connections the upstream accepted.
    accepted: usize,
    /// The bytes the ranged store promoted, if it finalized.
    promoted: Option<Vec<u8>>,
    /// The `decdn_client` events the drive emitted. The stop-send race only
    /// tests the recovery when the voucher write actually fails, and a write that
    /// wins the race leaves the ledger in the same end state. So the recovery's
    /// own event is the proof that it ran.
    logs: String,
}

/// A `std::io::Write` sink appending to a shared buffer, for capturing events.
#[derive(Clone)]
struct CapturedLogs(Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for CapturedLogs {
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

/// The event the voucher-write recovery emits when a `StreamEnd` confirms the
/// voucher whose write failed.
const CONFIRMED_EVENT: &str = "confirmed the voucher";

/// Capture `decdn_client` events on THIS thread until the guard drops.
///
/// Thread-local by design: `drive` is awaited inline on the test's thread and
/// spawns nothing on the buyer side, so every recovery event lands here. Only the
/// upstream's serve tasks run elsewhere, and they are not asserted on.
fn capture_client_events() -> (
    tracing::subscriber::DefaultGuard,
    Arc<std::sync::Mutex<Vec<u8>>>,
) {
    use tracing_subscriber::Layer as _;
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::util::SubscriberInitExt;
    let buf = Arc::new(std::sync::Mutex::new(Vec::new()));
    let sink = CapturedLogs(Arc::clone(&buf));
    let guard = tracing_subscriber::registry()
        .with(
            tracing_subscriber::fmt::layer()
                .with_writer(move || sink.clone())
                .with_ansi(false)
                .with_filter(
                    tracing_subscriber::filter::Targets::new()
                        .with_target("decdn_client", tracing::Level::DEBUG),
                ),
        )
        .set_default();
    (guard, buf)
}

/// Run the production gap-driven fetch — `drive` over a `PeerSource` into a
/// `ClientRangedStore` — against a [`spawn_stop_send_server_counting`] upstream
/// serving `payload`, wired as `decdn get` wires it. The upstream accepts up to
/// three connections so a buyer that re-opens the gap fails fast instead of hanging.
async fn drive_against_stop_send_server(
    payload: Vec<u8>,
    signal: StopThenSignal,
) -> anyhow::Result<StopSendDrive> {
    use decdn_client::driver::drive;
    use decdn_client::{BudgetPacer, ClientRangedStore, PeerSource};
    use std::sync::atomic::{AtomicUsize, Ordering};

    let hash = support::register_payload(&payload);
    let total_bytes = u64::try_from(payload.len())?;

    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let accepted = Arc::new(AtomicUsize::new(0));
    let server_task = spawn_stop_send_server_counting(
        server_ep.clone(),
        Arc::clone(&server_eth),
        stream_domain(),
        payload,
        signal,
        3,
        Arc::clone(&accepted),
    );
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let ctx = pool_context(
        &client_ep,
        Arc::new(PrivateKeySigner::random()),
        U256::from(10_000_000u64),
    );
    let ledger = Arc::new(ctx.new_ledger());
    let ctx = Arc::new(std::sync::Mutex::new(ctx));
    let store_dir = tempfile::tempdir()?;
    let store = ClientRangedStore::on_disk(
        &store_dir.path().join("blob.decdn"),
        *hash.as_bytes(),
        total_bytes,
    )
    .await?
    .exporting_to(store_dir.path().join("blob"));
    let stream_dom = stream_domain();
    let source = PeerSource::new(
        &client_ep,
        target,
        Arc::clone(&ctx),
        Arc::clone(&ledger),
        &stream_dom,
        decdn_protocol::client::NO_NAMESPACE,
        0,
        decdn_client::RateCeiling::new(u64::MAX),
        PullDeadlines::new(Duration::from_secs(10), Duration::from_secs(10), 0)?,
        None,
    );
    let pacer = BudgetPacer::new();
    let (log_guard, log_buf) = capture_client_events();
    let result = drive(
        &store,
        &source,
        &pacer,
        &ctx,
        &ledger,
        *hash.as_bytes(),
        0,
        0,
        None,
        None,
        None,
        None,
    )
    .await;
    drop(log_guard);
    let logs = String::from_utf8_lossy(
        &log_buf
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner),
    )
    .into_owned();
    drop(source);
    let promoted = std::fs::read(store_dir.path().join("blob")).ok();

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(StopSendDrive {
        result,
        ledger,
        accepted: accepted.load(Ordering::SeqCst),
        promoted,
        logs,
    })
}

/// The typed-rejection twin on the gap-driven path: a `VoucherRejected` read in
/// place of the failed write surfaces as [`UpstreamVoucherRejected`] out of `drive`
/// on the one connection — never rescued into a completion, never re-legged (no
/// bundle to reseed from, and the deposit covers the next voucher so the refusal is
/// not a genuine exhaustion) — and confirms nothing on the ledger.
#[tokio::test(flavor = "multi_thread")]
async fn drive_surfaces_typed_rejection_when_its_send_is_stopped_before_the_closing_voucher()
-> anyhow::Result<()> {
    let payload = vec![0x5Au8; 256 * 1024];
    let wire = u64::try_from(honest_bao_wire(&payload)?.len())?;
    let d = drive_against_stop_send_server(
        payload,
        StopThenSignal::Reject(VoucherRejectReason::SpendingCapExhausted),
    )
    .await?;
    let err = d
        .result
        .err()
        .ok_or_else(|| anyhow::anyhow!("a rejected drive must fail"))?;
    anyhow::ensure!(
        err.downcast_ref::<UpstreamVoucherRejected>().is_some(),
        "the drive must surface the typed UpstreamVoucherRejected, got: {err:#}"
    );
    anyhow::ensure!(
        d.accepted == 1,
        "a rejection must not re-leg, dialled {}",
        d.accepted
    );
    anyhow::ensure!(
        d.promoted.is_none(),
        "a rejected drive must not promote the blob"
    );
    anyhow::ensure!(
        d.ledger.committed() == Cumulative::default(),
        "a rejection confirms nothing: committed {:?}",
        d.ledger.committed()
    );
    anyhow::ensure!(
        !d.logs.contains(CONFIRMED_EVENT),
        "a rejection confirms nothing; captured events:\n{}",
        d.logs
    );
    anyhow::ensure!(
        d.ledger.wire_bytes() == wire,
        "the whole wire arrived before the rejection, got {} of {wire}",
        d.ledger.wire_bytes()
    );
    Ok(())
}

/// The frames a drive passes over to reach the terminal message, once its
/// voucher write failed, arrived on the wire: they count as wire bytes, and
/// nothing pays for them.
#[tokio::test(flavor = "multi_thread")]
async fn a_drive_counts_the_frames_it_skips_after_a_failed_voucher_write_as_wire_bytes()
-> anyhow::Result<()> {
    // Several chunks, so the first proof write fails with most of the wire
    // still in flight.
    let payload: Vec<u8> = (0..3 * 1024 * 1024u32).map(|i| (i % 239) as u8).collect();
    let wire = u64::try_from(honest_bao_wire(&payload)?.len())?;
    let d = drive_against_stop_send_server(
        payload,
        StopThenSignal::Reject(VoucherRejectReason::SpendingCapExhausted),
    )
    .await?;
    anyhow::ensure!(d.result.is_err(), "a rejected drive must fail");
    anyhow::ensure!(
        d.accepted == 1,
        "a rejection must not re-leg, dialled {}",
        d.accepted
    );
    anyhow::ensure!(
        d.ledger.wire_bytes() == wire,
        "every frame of the leg counts as wire bytes, the skipped ones included: {} of {wire}",
        d.ledger.wire_bytes()
    );
    anyhow::ensure!(
        d.ledger.paid_bytes() == U256::ZERO,
        "nothing pays for the skipped frames: paid {}",
        d.ledger.paid_bytes()
    );
    Ok(())
}

// ---------------------------------------------------------------------------
// Voucher-less opens: an open that does no fill work answers before funding
// admission, which runs at the payer's first proof.
// ---------------------------------------------------------------------------

/// Send `req` on a new stream of `conn` and read the node's answer, then leave
/// the stream open. The caller holds the returned streams for as long as the
/// open must live.
async fn open_and_read_answer(
    conn: &Connection,
    req: &StreamRequest,
    ext: Option<&StreamRequestExt>,
) -> anyhow::Result<(
    SendStream,
    RecvStream,
    StreamResponse,
    decdn_protocol::StreamResponseExt,
)> {
    let (mut send, mut recv) = conn
        .open_bi()
        .await
        .map_err(|e| anyhow::anyhow!("open_bi: {e}"))?;
    let payload = encode_stream_request(req, ext)?;
    write_frame(&mut send, &payload)
        .await
        .map_err(|e| anyhow::anyhow!("write request: {e}"))?;
    let (resp, resp_ext) = read_stream_response(&mut recv).await?;
    Ok((send, recv, resp, resp_ext))
}

/// A whole-blob request for `hash` on [`pool_id`].
fn whole_blob_request(hash: [u8; 32]) -> StreamRequest {
    StreamRequest {
        hash,
        namespace_id: decdn_protocol::client::NO_NAMESPACE,
        payment_pool: decdn_protocol::PoolAccount::eip155(CHAIN_ID, [0x34; 20]),
        pool_id: pool_id().into(),
        byte_offset: 0,
        byte_len: 0,
        timestamp_us: now_us(),
    }
}

/// A [`PoolView`](decdn_node::pool_view::PoolView) for an open, funded pool
/// that counts the pool and signer reads it is asked for.
#[derive(Debug)]
struct ReadCountingPoolView {
    owner: Address,
    status_reads: std::sync::atomic::AtomicUsize,
    signer_reads: std::sync::atomic::AtomicUsize,
}

impl ReadCountingPoolView {
    const fn new(owner: Address) -> Self {
        Self {
            owner,
            status_reads: std::sync::atomic::AtomicUsize::new(0),
            signer_reads: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    /// Every chain read the view answered.
    fn reads(&self) -> usize {
        self.status_reads.load(std::sync::atomic::Ordering::SeqCst)
            + self.signer_reads.load(std::sync::atomic::Ordering::SeqCst)
    }
}

#[async_trait]
impl decdn_node::pool_view::PoolView for ReadCountingPoolView {
    async fn status(
        &self,
        _pool_id: B256,
        _priority: decdn_node::pool_view::ReadPriority,
    ) -> Option<decdn_node::pool_view::PoolStatus> {
        self.status_reads
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Some(decdn_node::pool_view::PoolStatus {
            owner: self.owner,
            remaining: U256::from(50_000_000u64),
            lifecycle: decdn_node::pool_view::Lifecycle::Open,
        })
    }

    async fn signer_authorization(
        &self,
        _pool_id: B256,
        _signer: Address,
        _priority: decdn_node::pool_view::ReadPriority,
    ) -> Option<decdn_incentive::payment_pool::SignerAuthorization> {
        self.signer_reads
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Some(
            decdn_incentive::payment_pool::SignerAuthorization::Registered {
                cap: u64::MAX,
                expiry: u64::MAX,
                spent: 0,
            },
        )
    }
}

/// A served node over `cache`, `store` and `view`, with at most `max_streams`
/// concurrent streams per connection.
async fn spawn_open_server(
    cache: CacheEngine,
    store: Arc<dyn PoolStateStore>,
    view: Option<Arc<dyn decdn_node::pool_view::PoolView>>,
    max_streams: usize,
) -> anyhow::Result<(
    EndpointAddr,
    Arc<PrivateKeySigner>,
    Endpoint,
    tokio::task::JoinHandle<()>,
    Arc<Metrics>,
)> {
    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let metrics = Arc::new(Metrics::new());
    let handler = build_handler_limited_configured(
        server_id,
        &server_eth,
        &metrics,
        permissive_limiter(&metrics),
        cache,
        store,
        RATE_PER_MB,
        max_streams,
        |deps| {
            if let Some(view) = view {
                support::set_pool_view(deps, view);
            }
        },
    )?;
    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let server_task = spawn_server(server_ep.clone(), handler);
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);
    Ok((target, server_eth, server_ep, server_task, metrics))
}

/// Wait until `done` holds, up to `within`.
async fn eventually(within: Duration, mut done: impl FnMut() -> bool) -> bool {
    let deadline = tokio::time::Instant::now() + within;
    while !done() {
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    true
}

/// A voucher-less open on a held blob answers `ok: true` with the node's quote,
/// a size proof of the whole blob, and coverage of every block, before any
/// chain read. The requester leaves without paying, and the stream counts as
/// unclaimed.
#[tokio::test(flavor = "multi_thread")]
async fn an_open_on_a_hit_answers_its_quote_size_and_full_coverage() -> anyhow::Result<()> {
    let payload = vec![0x71u8; 300_000];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let (store, signer, _deposit) = seeded_store()?;
    let view = Arc::new(ReadCountingPoolView::new(operator_addr()));
    let (target, server_eth, server_ep, server_task, metrics) =
        spawn_open_server(cache, store, Some(Arc::clone(&view) as _), 16).await?;

    let client_sk = fresh_key();
    let client_node_id = B256::from(*client_sk.public().as_bytes());
    let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;
    let conn = client_ep
        .connect(target, ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let ext = StreamRequestExt {
        ..binding_ext(&signer, client_node_id)?
    };
    let req = whole_blob_request(*hash.as_bytes());
    let (_send, _recv, resp, resp_ext) = open_and_read_answer(&conn, &req, Some(&ext)).await?;

    anyhow::ensure!(resp.body.ok, "a hit answers ok: true");
    anyhow::ensure!(
        resp.body.rate_per_mb == RATE_PER_MB,
        "the answer quotes the node's rate"
    );
    let total = payload.len() as u64;
    anyhow::ensure!(
        resp_ext.size_proof().map(decdn_protocol::SizeProof::size) == Some(total),
        "the answer proves the whole blob's size"
    );
    anyhow::ensure!(
        resp_ext.coverage == decdn_protocol::Coverage::full(decdn_protocol::num_blocks(total)),
        "a hit covers every block"
    );
    anyhow::ensure!(resp_ext.consistent_with(&resp.body, 0, 0));
    let sig_data = StreamSigData::from_response_body(&resp.body);
    let recovered = sig_data.recover_signer(
        &alloy::primitives::Signature::try_from(resp.operator_sig.as_slice())?,
        &stream_domain(),
    )?;
    anyhow::ensure!(recovered == server_eth.address(), "the answer is signed");
    anyhow::ensure!(view.reads() == 0, "the open reads no chain state");

    conn.close(0u32.into(), b"done");
    support::assert_inbound_failures_attributed(&metrics, 1).await?;
    anyhow::ensure!(
        counter(&metrics, "decdn_serve_stream_unclaimed_total")? == 1,
        "an open the requester does not take counts as unclaimed"
    );
    anyhow::ensure!(view.reads() == 0, "an unclaimed open reads no chain state");

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// An open the requester leaves without paying refreshes no eviction
/// recency. Otherwise any peer could keep a blob resident for free with
/// opens it cancels.
#[tokio::test(flavor = "multi_thread")]
async fn an_unpaid_open_leaves_eviction_recency_alone() -> anyhow::Result<()> {
    let (cache, hash, _cache_tmp) = cache_with_blob(&vec![0x72u8; 300_000]).await?;
    let observer = cache.clone();
    let last_access = || {
        observer
            .eviction_candidates()
            .into_inner()
            .get(&hash)
            .copied()
    };
    let before = last_access().ok_or_else(|| anyhow::anyhow!("the blob is a candidate"))?;
    let (store, signer, _deposit) = seeded_store()?;
    let view = Arc::new(ReadCountingPoolView::new(operator_addr()));
    let (target, _server_eth, server_ep, server_task, metrics) =
        spawn_open_server(cache, store, Some(view as _), 16).await?;

    let client_sk = fresh_key();
    let client_node_id = B256::from(*client_sk.public().as_bytes());
    let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;
    let conn = client_ep
        .connect(target, ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let ext = StreamRequestExt {
        ..binding_ext(&signer, client_node_id)?
    };
    tokio::time::sleep(Duration::from_millis(20)).await;
    let (_send, _recv, resp, _) =
        open_and_read_answer(&conn, &whole_blob_request(*hash.as_bytes()), Some(&ext)).await?;
    anyhow::ensure!(resp.body.ok, "a hit answers ok: true");
    conn.close(0u32.into(), b"done");
    support::assert_inbound_failures_attributed(&metrics, 1).await?;
    anyhow::ensure!(
        eventually(Duration::from_secs(5), || last_access().is_some()).await,
        "the blob is a candidate again once the open ends"
    );
    anyhow::ensure!(
        last_access() == Some(before),
        "an unpaid open must not refresh the blob's recency"
    );

    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// Deterministic pseudo-random payload of `len` bytes and its pre-order
/// outboard.
fn synth_blob(len: usize) -> ([u8; 32], Vec<u8>, bytes::Bytes) {
    let mut plaintext = vec![0u8; len];
    let mut x: u32 = 0x9e37_79b9;
    for b in &mut plaintext {
        x ^= x << 13;
        x ^= x >> 17;
        x ^= x << 5;
        *b = x.to_le_bytes()[0];
    }
    let ob = bao_tree::io::outboard::PreOrderMemOutboard::create(
        &plaintext,
        decdn_cache::range_pull::IROH_BLOCK_SIZE,
    );
    (*ob.root.as_bytes(), plaintext, bytes::Bytes::from(ob.data))
}

/// Admit `[off, off + len)` of the blob `root` into `cache`.
async fn admit_span(
    cache: &CacheEngine,
    (root, plaintext, outboard): (&[u8; 32], &[u8], &bytes::Bytes),
    off: u64,
    len: u64,
) -> anyhow::Result<()> {
    let total = plaintext.len() as u64;
    let aligned = decdn_cache::range_pull::align_range(off, len, total)?;
    let slice = plaintext
        .get(usize::try_from(aligned.fetch_start())?..usize::try_from(aligned.fetch_end())?)
        .ok_or_else(|| anyhow::anyhow!("aligned range out of bounds"))?;
    let encoded =
        decdn_cache::range_pull::encode_verified_range(*root, &aligned, slice, outboard.clone())?;
    cache
        .admit_bao(Hash::from(*root), aligned.chunk_ranges().clone(), encoded)
        .await?;
    Ok(())
}

/// A partial holder answers an open by the span it is asked for: `ok: true`
/// with its own blocks for a span it covers, and, at once, `NotFound` with the
/// blocks it holds for a span it lacks when the request does not pull
/// through: a part of the blob, or the whole blob.
#[tokio::test(flavor = "multi_thread")]
async fn an_open_on_a_partial_answers_by_whether_it_covers_the_span() -> anyhow::Result<()> {
    let cache_dir = tempfile::tempdir()?;
    let cache = CacheEngine::open(cache_dir.path(), vec![], 16).await?;
    let block = decdn_protocol::DISCOVERY_BLOCK_BYTES;
    let group = decdn_cache::CHUNK_GROUP_BYTES;
    let total = block + 3 * group;
    let (root, plaintext, outboard) = synth_blob(usize::try_from(total)?);
    let blob = (&root, plaintext.as_slice(), &outboard);
    // Block 0 in full, and the last chunk group so the store knows the size.
    // Block 1's middle group is missing.
    admit_span(&cache, blob, 0, block).await?;
    admit_span(&cache, blob, total - group, group).await?;
    // The fixture handler attests registered payloads.
    support::register_payload(&plaintext);

    let store: Arc<dyn PoolStateStore> = Arc::new(MemoryPoolStateStore::new());
    let (target, _server_eth, server_ep, server_task, _metrics) =
        spawn_open_server(cache, store, None, 16).await?;
    let client_sk = fresh_key();
    let client_node_id = B256::from(*client_sk.public().as_bytes());
    let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;
    let conn = client_ep
        .connect(target, ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let ext = StreamRequestExt {
        ..binding_ext(&PrivateKeySigner::random(), client_node_id)?
    };

    let covered = StreamRequest {
        byte_len: 4 * group,
        ..whole_blob_request(root)
    };
    let (_s1, _r1, resp, resp_ext) = open_and_read_answer(&conn, &covered, Some(&ext)).await?;
    anyhow::ensure!(resp.body.ok, "a covering partial answers ok: true");
    anyhow::ensure!(
        resp_ext.coverage.covers(0) && !resp_ext.coverage.covers(1),
        "a covering partial advertises its own blocks, got {:?}",
        resp_ext.coverage
    );
    anyhow::ensure!(
        resp_ext.size_proof().map(decdn_protocol::SizeProof::size) == Some(total),
        "a covering partial proves the blob's size"
    );
    anyhow::ensure!(resp_ext.consistent_with(&resp.body, 0, 4 * group));

    let uncovered = StreamRequest {
        byte_offset: block,
        byte_len: group,
        ..whole_blob_request(root)
    };
    let (_s2, _r2, resp, resp_ext) = open_and_read_answer(&conn, &uncovered, Some(&ext)).await?;
    anyhow::ensure!(
        !resp.body.ok,
        "a partial lacking the span answers ok: false"
    );
    anyhow::ensure!(
        resp_ext.error() == Some(&StreamError::NotFound),
        "a miss that does not pull through answers NotFound, got {:?}",
        resp_ext.error()
    );
    anyhow::ensure!(
        resp_ext.coverage.covers(0) && !resp_ext.coverage.covers(1),
        "the refusal advertises the blocks the store holds, got {:?}",
        resp_ext.coverage
    );
    anyhow::ensure!(resp_ext.consistent_with(&resp.body, block, group));

    // The whole blob, which the partial does not cover, refuses the same way.
    let (_s3, _r3, resp, resp_ext) =
        open_and_read_answer(&conn, &whole_blob_request(root), Some(&ext)).await?;
    anyhow::ensure!(!resp.body.ok);
    anyhow::ensure!(resp_ext.error() == Some(&StreamError::NotFound));
    anyhow::ensure!(
        resp_ext.coverage.covers(0) && !resp_ext.coverage.covers(1),
        "a whole-blob refusal advertises the held blocks, got {:?}",
        resp_ext.coverage
    );
    anyhow::ensure!(resp_ext.consistent_with(&resp.body, 0, 0));

    conn.close(0u32.into(), b"done");
    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// An open on a blob this node's own origin holds, with a proven size,
/// answers `ok: true` with full coverage and fills nothing: the fill starts
/// only once admission passes at the first proof.
#[tokio::test(flavor = "multi_thread")]
async fn an_open_on_an_origin_held_blob_answers_full_coverage_and_fills_nothing()
-> anyhow::Result<()> {
    let payload = vec![0x72u8; 300_000];
    let (cache, hash, cache_metrics, _origin_tmp, _cache_tmp) =
        empty_cache_with_fs_origin(&payload).await?;
    let (store, signer, _deposit) = seeded_store()?;
    let (target, _server_eth, server_ep, server_task, metrics) =
        spawn_open_server(cache.clone(), store, None, 16).await?;
    let client_sk = fresh_key();
    let client_node_id = B256::from(*client_sk.public().as_bytes());
    let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;
    let conn = client_ep
        .connect(target, ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let ext = StreamRequestExt {
        ..binding_ext(&signer, client_node_id)?
    };
    let req = whole_blob_request(*hash.as_bytes());
    let (_send, _recv, resp, resp_ext) = open_and_read_answer(&conn, &req, Some(&ext)).await?;
    let total = payload.len() as u64;
    anyhow::ensure!(resp.body.ok, "an origin-held blob answers ok: true");
    anyhow::ensure!(
        resp_ext.coverage == decdn_protocol::Coverage::full(decdn_protocol::num_blocks(total)),
        "the node's own origin serves every block"
    );
    anyhow::ensure!(
        resp_ext.size_proof().map(decdn_protocol::SizeProof::size) == Some(total),
        "the answer proves the origin blob's size"
    );
    anyhow::ensure!(
        cache.in_flight_total(hash).is_none() && !cache.has(hash).await?,
        "an open that waits for its first proof starts no fill"
    );
    anyhow::ensure!(
        cache_metrics.pull_through_bytes.get() == 0,
        "an open reads no outboard and no range window: only the memoised size proof"
    );
    anyhow::ensure!(
        counter(&metrics, "decdn_local_outboard_serves_total")? == 1,
        "the open takes the own-origin spine"
    );

    conn.close(0u32.into(), b"done");
    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// A client discovery open for a span that starts past the blob's end meets
/// the real handler's refusal: `Declined`, with no size. The client asks the
/// node once more for the whole blob, so the node still reads as a holder and
/// its answer proves the size, from which a range error then comes. Without
/// that second open the node would read as declining the blob.
#[tokio::test(flavor = "multi_thread")]
async fn a_discovery_open_past_the_end_asks_for_the_whole_blob() -> anyhow::Result<()> {
    let payload = vec![0x7Cu8; 64 * 1024];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let (store, signer, deposit) = seeded_store()?;
    let (target, _server_eth, server_ep, server_task, _metrics) =
        spawn_open_server(cache, store, None, 16).await?;
    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let ctx = pool_context(&client_ep, signer, deposit);
    let conns = decdn_client::Connections::new(client_ep.clone());
    let socket = target
        .ip_addrs()
        .next()
        .ok_or_else(|| anyhow::anyhow!("the server has a socket"))?;
    let multiaddrs = decdn_incentive::node_register::pack_multiaddrs(&[format!(
        "/ip4/{}/udp/{}/quic-v1",
        socket.ip(),
        socket.port()
    )])?;
    let candidate = decdn_client::discovery::NodeCandidate {
        node_id: target.id,
        operator: alloy::primitives::Address::ZERO,
        region_hint: None,
        multiaddrs: alloy::primitives::Bytes::from(multiaddrs),
    };
    let total = payload.len() as u64;
    let resolved = decdn_client::targets::open_and_order(
        std::slice::from_ref(&candidate),
        None,
        *hash.as_bytes(),
        decdn_client::targets::OpenSpec {
            conns: &conns,
            ctx: &ctx,
            namespace_id: decdn_protocol::client::NO_NAMESPACE,
            span: (total + (1 << 20), 1024),
            max_rate_per_mb: 0,
        },
        decdn_client::session::ProxyWarmingParams {
            enabled: false,
            rtt_threshold_ms: 150.0,
            margin_ms: 30.0,
        },
        &stream_domain(),
    )
    .await?;
    anyhow::ensure!(
        resolved.size_hint().map(decdn_client::ProvenSize::get) == Some(total),
        "the whole-blob answer proves the size, got {:?}",
        resolved.size_hint()
    );

    client_ep.close().await;
    shutdown([server_task], [&server_ep]).await?;
    Ok(())
}

/// A miss on a node that runs no network miss path answers `NotFound` at once,
/// with no coverage: no pool or signer read, and no upstream work.
#[tokio::test(flavor = "multi_thread")]
async fn a_miss_with_no_miss_path_answers_not_found_with_no_pool_read() -> anyhow::Result<()> {
    let cache_tmp = tempfile::tempdir()?;
    let cache = CacheEngine::open(cache_tmp.path(), vec![], 16).await?;
    let (store, signer, _deposit) = seeded_store()?;
    let view = Arc::new(ReadCountingPoolView::new(operator_addr()));
    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let metrics = Arc::new(Metrics::new());
    let view_dyn = Arc::clone(&view) as Arc<dyn decdn_node::pool_view::PoolView>;
    let handler = build_handler_full_configured(
        server_id,
        &server_eth,
        &metrics,
        permissive_limiter(&metrics),
        cache,
        store,
        RATE_PER_MB,
        &loopback_domains(),
        16,
        |deps| {
            deps.pull_through = Some(Duration::from_secs(10));
            support::set_pool_view(deps, view_dyn);
        },
    )?;
    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let server_task = spawn_server(server_ep.clone(), handler);
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);

    let client_sk = fresh_key();
    let client_node_id = B256::from(*client_sk.public().as_bytes());
    let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;
    let conn = client_ep
        .connect(target, ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let ext = binding_ext(&signer, client_node_id)?;
    let req = whole_blob_request([0xE7u8; 32]);

    let (resp, resp_ext) = open_expecting_refusal_with(&conn, &req, Some(&ext)).await?;
    anyhow::ensure!(!resp.body.ok);
    anyhow::ensure!(
        resp_ext.error() == Some(&StreamError::NotFound) && resp_ext.coverage.is_empty(),
        "a miss with no miss path answers NotFound with no coverage"
    );
    anyhow::ensure!(
        view.reads() == 0,
        "a miss with no miss path does no pool or chain work"
    );

    conn.close(0u32.into(), b"done");
    shutdown([server_task], [&client_ep, &server_ep]).await?;
    drop(cache_tmp);
    Ok(())
}

/// [`open_expecting_refusal`] for an arbitrary request.
async fn open_expecting_refusal_with(
    conn: &Connection,
    req: &StreamRequest,
    ext: Option<&StreamRequestExt>,
) -> anyhow::Result<(StreamResponse, decdn_protocol::StreamResponseExt)> {
    let (_send, _recv, resp, resp_ext) = open_and_read_answer(conn, req, ext).await?;
    Ok((resp, resp_ext))
}

/// With no pool view wired, an unbound open on a hit answers `ok: true`; its
/// admission refuses it `OwnerMismatch` (wire `NotFound`) at the first proof,
/// before any `ChunkData`.
#[tokio::test(flavor = "multi_thread")]
async fn an_unbound_open_answers_and_its_admission_refuses_it() -> anyhow::Result<()> {
    let payload = vec![0x73u8; 300_000];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let store: Arc<dyn PoolStateStore> = Arc::new(MemoryPoolStateStore::new());
    let (target, _server_eth, server_ep, server_task, metrics) =
        spawn_open_server(cache, store, None, 16).await?;
    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let req = whole_blob_request(*hash.as_bytes());
    let refusal = raw_request_refused_at_first_proof(
        &client_ep,
        target,
        &req,
        None,
        &PrivateKeySigner::random(),
    )
    .await?;
    anyhow::ensure!(
        refusal == StreamError::NotFound,
        "expected NotFound, got {refusal:?}"
    );
    support::assert_inbound_failures_attributed(&metrics, 1).await?;
    anyhow::ensure!(
        counter(&metrics, "decdn_serve_stream_rejected_owner_mismatch_total")? == 1,
        "the refusal counts as an owner mismatch"
    );
    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// An open that waits for its first proof holds no pin: capacity eviction can
/// take its blob. The first voucher that credits the stream pins the blob for
/// the rest of the stream. A takedown still evicts the pinned blob.
#[tokio::test(flavor = "multi_thread")]
async fn the_first_voucher_pins_the_blob() -> anyhow::Result<()> {
    let payload = vec![0x74u8; 300_000];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let (store, signer, _deposit) = seeded_store()?;
    let (target, _server_eth, server_ep, server_task, _metrics) =
        spawn_open_server(cache.clone(), store, None, 16).await?;
    let client_sk = fresh_key();
    let client_node_id = B256::from(*client_sk.public().as_bytes());
    let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;
    let conn = client_ep
        .connect(target, ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let ext = binding_ext(&signer, client_node_id)?;
    let wire = support::bao_wire_len_whole(payload.len() as u64);

    let mut open =
        stall_delivery_at_closing_voucher(&conn, *hash.as_bytes(), wire, Some(&ext)).await?;
    anyhow::ensure!(
        !cache.is_in_use(hash),
        "an open waiting for its first proof holds no pin"
    );

    // This voucher credits the stream, which pins its blob.
    admit_with_first_frames(&mut open.send, &mut open.recv, &signer).await?;
    anyhow::ensure!(cache.is_in_use(hash), "the first credit pins the blob");
    anyhow::ensure!(
        cache.release_for_eviction(hash).await? == 0 && cache.has(hash).await?,
        "capacity eviction refuses a pinned blob"
    );

    // A takedown evicts a blob a paid stream holds.
    cache.evict(hash).await?;
    anyhow::ensure!(
        cache.is_evicted(hash) && !cache.has(hash).await?,
        "a takedown evicts a pinned blob"
    );

    conn.close(0u32.into(), b"done");
    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// An open whose payer sends nothing ends at the first-voucher deadline
/// (about 2 s from the answer), well before the 10 s proof wait, and counts
/// as unclaimed.
#[tokio::test(flavor = "multi_thread")]
async fn an_unpaid_open_ends_at_the_first_voucher_deadline() -> anyhow::Result<()> {
    let payload = vec![0x75u8; 64 * 1024];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let (store, signer, _deposit) = seeded_store()?;
    let (target, _server_eth, server_ep, server_task, metrics) =
        spawn_open_server(cache.clone(), store, None, 16).await?;
    let client_sk = fresh_key();
    let client_node_id = B256::from(*client_sk.public().as_bytes());
    let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;
    let conn = client_ep
        .connect(target, ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let ext = binding_ext(&signer, client_node_id)?;
    let wire = support::bao_wire_len_whole(payload.len() as u64);
    let mut open =
        stall_delivery_at_closing_voucher(&conn, *hash.as_bytes(), wire, Some(&ext)).await?;
    let answered_at = tokio::time::Instant::now();
    let ended = tokio::time::timeout(Duration::from_secs(8), read_client_msg(&mut open.recv)).await;
    anyhow::ensure!(
        matches!(ended, Ok(Err(_))),
        "the node ends an unpaid open before the 10 s proof wait: {ended:?}"
    );
    anyhow::ensure!(
        answered_at.elapsed() >= Duration::from_millis(1500),
        "the open ended {:?} after its answer, before its deadline",
        answered_at.elapsed()
    );
    support::assert_inbound_failures_attributed(&metrics, 1).await?;
    anyhow::ensure!(
        counter(&metrics, "decdn_serve_stream_unclaimed_total")? == 1,
        "a timed-out open counts as unclaimed"
    );
    conn.close(0u32.into(), b"done");
    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// The first-proof wait of an unadmitted stream is a fixed deadline: a
/// sibling stream that sends on the same connection every half second does
/// not hold the open past its first-voucher deadline (about 2 s), well short
/// of the 10 s no-progress budget that sibling traffic extends.
#[tokio::test(flavor = "multi_thread")]
async fn sibling_traffic_does_not_extend_the_first_proof_wait() -> anyhow::Result<()> {
    let (held_payload, sibling_payload) = (vec![0x7Au8; 64 * 1024], vec![0x7Bu8; 64 * 1024]);
    let (cache, held, sibling, _cache_tmp) =
        cache_with_two_blobs(&held_payload, &sibling_payload).await?;
    let (store, signer, _deposit) = seeded_store()?;
    let (target, _server_eth, server_ep, server_task, _metrics) =
        spawn_open_server(cache.clone(), store, None, 64).await?;
    let client_sk = fresh_key();
    let client_node_id = B256::from(*client_sk.public().as_bytes());
    let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;
    let conn = client_ep
        .connect(target, ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let ext = binding_ext(&signer, client_node_id)?;
    let wire = support::bao_wire_len_whole(64 * 1024);

    let mut open =
        stall_delivery_at_closing_voucher(&conn, *held.as_bytes(), wire, Some(&ext)).await?;
    let opened_at = tokio::time::Instant::now();
    // Sibling traffic: an open every half second, each answered with a
    // STREAM frame and then cancelled.
    let siblings = {
        let (conn, ext) = (conn.clone(), ext.clone());
        tokio::spawn(async move {
            loop {
                if let Ok(mut open) =
                    stall_delivery_at_closing_voucher(&conn, *sibling.as_bytes(), wire, Some(&ext))
                        .await
                {
                    let _ = open.send.reset(0u32.into());
                    let _ = open.recv.stop(0u32.into());
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        })
    };
    let ended = tokio::time::timeout(Duration::from_secs(8), read_client_msg(&mut open.recv)).await;
    siblings.abort();
    anyhow::ensure!(
        matches!(ended, Ok(Err(_))),
        "the open must end at its fixed first-proof deadline despite sibling traffic: \
         {ended:?}"
    );
    anyhow::ensure!(
        opened_at.elapsed() < Duration::from_secs(8),
        "the open ended {:?} after its answer",
        opened_at.elapsed()
    );

    conn.close(0u32.into(), b"done");
    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// Unpaid opens on one connection have no cap of their own: only the
/// connection's stream cap bounds them. A burst of opens written at once on
/// one connection all answer `ok: true`, and none holds a pin.
#[tokio::test(flavor = "multi_thread")]
async fn a_burst_of_unpaid_opens_all_answer() -> anyhow::Result<()> {
    let opens_in_burst = 24;
    let payload = vec![0x77u8; 64 * 1024];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let (store, signer, _deposit) = seeded_store()?;
    let (target, _server_eth, server_ep, server_task, metrics) =
        spawn_open_server(cache.clone(), store, None, 2 * opens_in_burst).await?;
    let client_sk = fresh_key();
    let client_node_id = B256::from(*client_sk.public().as_bytes());
    let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;
    let conn = client_ep
        .connect(target, ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let ext = binding_ext(&signer, client_node_id)?;
    let req = whole_blob_request(*hash.as_bytes());

    let opens = (0..opens_in_burst).map(|_| {
        let (conn, req, ext) = (&conn, &req, &ext);
        async move {
            let (mut send, mut recv) = conn
                .open_bi()
                .await
                .map_err(|e| anyhow::anyhow!("open_bi: {e}"))?;
            let payload = encode_stream_request(req, Some(ext))?;
            if write_frame(&mut send, &payload).await.is_err() {
                return Ok::<_, anyhow::Error>(None);
            }
            Ok(read_stream_response(&mut recv)
                .await
                .ok()
                .map(|answer| (send, recv, answer)))
        }
    });
    let mut answered = Vec::new();
    for open in futures_util::future::join_all(opens).await {
        if let Some(open) = open? {
            answered.push(open);
        }
    }
    anyhow::ensure!(
        answered.len() == opens_in_burst && answered.iter().all(|(_, _, (resp, _))| resp.body.ok),
        "{opens_in_burst} opens answer ok: true, got {} answers",
        answered.len()
    );
    anyhow::ensure!(
        counter(
            &metrics,
            "decdn_serve_stream_rejected_stream_cap_full_total"
        )? == 0,
        "no open resets"
    );
    anyhow::ensure!(!cache.is_in_use(hash), "an unpaid open holds no pin");

    conn.close(0u32.into(), b"done");
    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// A connection on which no proof has credited the lane closes a few seconds
/// (`UNPAID_IDLE_TIMEOUT`, 3 s) after its last unpaid stream ends, though
/// the handler's idle close is much longer.
#[tokio::test(flavor = "multi_thread")]
async fn a_connection_with_no_voucher_closes_soon_after_its_last_stream() -> anyhow::Result<()> {
    let fx = idle_fixture(&vec![0x7Cu8; 64 * 1024], Duration::from_mins(1)).await?;
    let blob = fx.blob(0)?;
    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let conn = client_ep
        .connect(fx.target.clone(), ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let mut open =
        stall_delivery_at_closing_voucher(&conn, *blob.hash.as_bytes(), blob.wire_bytes, None)
            .await?;
    open.send.reset(0u32.into())?;
    let _ = open.recv.stop(0u32.into());
    let cancelled_at = tokio::time::Instant::now();

    let err = tokio::time::timeout(Duration::from_secs(10), conn.closed())
        .await
        .map_err(|_| anyhow::anyhow!("an unpaid connection stayed open past 10 s"))?;
    ensure_graceful_idle_close(&err)?;
    anyhow::ensure!(
        cancelled_at.elapsed() >= Duration::from_secs(2),
        "the unpaid connection closed {:?} after its last stream, before its idle window",
        cancelled_at.elapsed()
    );

    shutdown([fx.server_task], [&client_ep, &fx.server_ep]).await?;
    Ok(())
}

/// A connection on which the node accepted a voucher keeps the handler's idle close:
/// it stays open past the unpaid idle window once its paid stream ends.
#[tokio::test(flavor = "multi_thread")]
async fn a_connection_that_carried_a_voucher_keeps_its_idle_close() -> anyhow::Result<()> {
    let fx = idle_fixture(&vec![0x7Du8; 64 * 1024], Duration::from_mins(1)).await?;
    let blob = fx.blob(0)?;
    let client_sk = fresh_key();
    let client_node_id = B256::from(*client_sk.public().as_bytes());
    let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;
    let conn = client_ep
        .connect(fx.target.clone(), ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let ext = binding_ext(&fx.client_signer, client_node_id)?;
    stall_delivery_at_closing_voucher(&conn, *blob.hash.as_bytes(), blob.wire_bytes, Some(&ext))
        .await?
        .pay_and_finish(&fx.client_signer, VoucherTotals::default())
        .await?;

    let closed = tokio::time::timeout(Duration::from_secs(6), conn.closed()).await;
    anyhow::ensure!(
        closed.is_err(),
        "a connection with an accepted voucher closed in the unpaid idle window: {closed:?}"
    );

    conn.close(0u32.into(), b"done");
    shutdown([fx.server_task], [&client_ep, &fx.server_ep]).await?;
    Ok(())
}

/// Connect a fresh client endpoint to `fx`'s server.
async fn connect_fresh(fx: &IdleFixture) -> anyhow::Result<(Endpoint, Connection, B256)> {
    let client_sk = fresh_key();
    let client_node_id = B256::from(*client_sk.public().as_bytes());
    let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;
    let conn = client_ep
        .connect(fx.target.clone(), ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    Ok((client_ep, conn, client_node_id))
}

/// A paid warm connection waiting between streams holds no work slot
/// (#2541): at `max_concurrent_handlers = 1`, a second client is served
/// while the first client's connection waits parked.
#[tokio::test(flavor = "multi_thread")]
async fn a_parked_paid_connection_frees_its_work_slot() -> anyhow::Result<()> {
    let fx = idle_fixture_capped(&vec![0x5Au8; 64 * 1024], Duration::from_mins(1), 1).await?;
    let blob = fx.blob(0)?;
    let (a_ep, a_conn, a_node_id) = connect_fresh(&fx).await?;
    let ext = binding_ext(&fx.client_signer, a_node_id)?;
    stall_delivery_at_closing_voucher(&a_conn, *blob.hash.as_bytes(), blob.wire_bytes, Some(&ext))
        .await?
        .pay_and_finish(&fx.client_signer, VoucherTotals::default())
        .await?;
    anyhow::ensure!(
        eventually(Duration::from_secs(5), || {
            fx.metrics.dispatch_parked_value() == 1 && fx.metrics.dispatch_in_flight_value() == 0
        })
        .await,
        "the paid connection parks once its stream ends"
    );

    let (b_ep, b_conn, _) = connect_fresh(&fx).await?;
    let mut open =
        stall_delivery_at_closing_voucher(&b_conn, *blob.hash.as_bytes(), blob.wire_bytes, None)
            .await
            .map_err(|e| e.context("B is served while A is parked"))?;
    open.send.reset(0u32.into())?;
    let _ = open.recv.stop(0u32.into());

    a_conn.close(0u32.into(), b"done");
    b_conn.close(0u32.into(), b"done");
    shutdown([fx.server_task], [&a_ep, &b_ep, &fx.server_ep]).await?;
    Ok(())
}

/// A paid connection that finds the idle pool full keeps its work slot only
/// for the unpaid idle, then closes with `idle-full`.
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_park_closes_after_the_unpaid_idle() -> anyhow::Result<()> {
    let fx = idle_fixture_capped(&vec![0x5Bu8; 64 * 1024], Duration::from_mins(1), 1).await?;
    let blob = fx.blob(0)?;
    let (a_ep, a_conn, a_node_id) = connect_fresh(&fx).await?;
    let a_ext = binding_ext(&fx.client_signer, a_node_id)?;
    let (_, totals) = stall_delivery_at_closing_voucher(
        &a_conn,
        *blob.hash.as_bytes(),
        blob.wire_bytes,
        Some(&a_ext),
    )
    .await?
    .pay_and_finish(&fx.client_signer, VoucherTotals::default())
    .await?;
    anyhow::ensure!(
        eventually(Duration::from_secs(5), || fx
            .metrics
            .dispatch_parked_value()
            == 1)
        .await,
        "A parks"
    );

    let (b_ep, b_conn, b_node_id) = connect_fresh(&fx).await?;
    let b_ext = binding_ext(&fx.client_signer, b_node_id)?;
    let (paid_at, _) = stall_delivery_at_closing_voucher(
        &b_conn,
        *blob.hash.as_bytes(),
        blob.wire_bytes,
        Some(&b_ext),
    )
    .await?
    .pay_and_finish(&fx.client_signer, totals)
    .await?;

    let err = tokio::time::timeout(Duration::from_secs(10), b_conn.closed())
        .await
        .map_err(|_| anyhow::anyhow!("B stayed open past 10 s with the idle pool full"))?;
    match &err {
        ConnectionError::ApplicationClosed(ac) => {
            anyhow::ensure!(ac.error_code.into_inner() == 0, "{err:?}");
            anyhow::ensure!(ac.reason.as_ref() == b"idle-full", "{err:?}");
        }
        other => anyhow::bail!("expected an idle-full close, got {other:?}"),
    }
    let closed_after = paid_at.elapsed();
    anyhow::ensure!(
        closed_after >= Duration::from_secs(2) && closed_after < Duration::from_secs(10),
        "B closes after the unpaid idle (3 s), not at once and not after the paid one: \
         closed {closed_after:?} after its last stream"
    );
    anyhow::ensure!(
        metric_line_present(&fx.metrics.encode()?, "decdn_dispatch_park_refused_total 1"),
        "the refused park is counted"
    );

    a_conn.close(0u32.into(), b"done");
    shutdown([fx.server_task], [&a_ep, &b_ep, &fx.server_ep]).await?;
    Ok(())
}

/// A stream on a parked connection while every work slot is taken closes the
/// connection with `RATE_LIMITED` and `global-full`, the signal a fresh dial
/// gets.
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_wake_closes_with_global_full() -> anyhow::Result<()> {
    let fx = idle_fixture_capped(&vec![0x5Cu8; 64 * 1024], Duration::from_mins(1), 1).await?;
    let blob = fx.blob(0)?;
    let (a_ep, a_conn, a_node_id) = connect_fresh(&fx).await?;
    let ext = binding_ext(&fx.client_signer, a_node_id)?;
    stall_delivery_at_closing_voucher(&a_conn, *blob.hash.as_bytes(), blob.wire_bytes, Some(&ext))
        .await?
        .pay_and_finish(&fx.client_signer, VoucherTotals::default())
        .await?;
    anyhow::ensure!(
        eventually(Duration::from_secs(5), || fx
            .metrics
            .dispatch_parked_value()
            == 1)
        .await,
        "A parks"
    );

    // B holds the only work slot with a stream in flight.
    let (b_ep, b_conn, _) = connect_fresh(&fx).await?;
    let _held =
        stall_delivery_at_closing_voucher(&b_conn, *blob.hash.as_bytes(), blob.wire_bytes, None)
            .await?;

    let (mut send, _recv) = a_conn
        .open_bi()
        .await
        .map_err(|e| anyhow::anyhow!("open_bi: {e}"))?;
    // A stream is announced to the peer only once it carries data.
    send.write_all(&[0]).await?;
    let err = tokio::time::timeout(Duration::from_secs(10), a_conn.closed())
        .await
        .map_err(|_| anyhow::anyhow!("A stayed open with no work slot"))?;
    match &err {
        ConnectionError::ApplicationClosed(ac) => {
            anyhow::ensure!(
                ac.error_code.into_inner() == u64::from(decdn_protocol::APP_ERR_RATE_LIMITED),
                "{err:?}"
            );
            anyhow::ensure!(ac.reason.as_ref() == b"global-full", "{err:?}");
        }
        other => anyhow::bail!("expected a global-full close, got {other:?}"),
    }
    anyhow::ensure!(
        metric_line_present(&fx.metrics.encode()?, "decdn_dispatch_wake_refused_total 1"),
        "the refused wake is counted"
    );

    b_conn.close(0u32.into(), b"done");
    shutdown([fx.server_task], [&a_ep, &b_ep, &fx.server_ep]).await?;
    Ok(())
}

/// A proof the node rejects is not payment: a connection whose only proof
/// was rejected does not park in the idle pool, and closes after the unpaid
/// idle (#2541).
#[tokio::test(flavor = "multi_thread")]
async fn a_rejected_proof_does_not_park_the_connection() -> anyhow::Result<()> {
    let fx = idle_fixture(&vec![0x5Du8; 64 * 1024], Duration::from_mins(1)).await?;
    let blob = fx.blob(0)?;
    let (client_ep, conn, client_node_id) = connect_fresh(&fx).await?;
    let ext = binding_ext(&fx.client_signer, client_node_id)?;
    let stranger = PrivateKeySigner::random();
    // The voucher's signer is not the lane's: the node rejects it.
    let _ = stall_delivery_at_closing_voucher(
        &conn,
        *blob.hash.as_bytes(),
        blob.wire_bytes,
        Some(&ext),
    )
    .await?
    .pay_and_finish(&stranger, VoucherTotals::default())
    .await;
    let ended_at = tokio::time::Instant::now();

    // Inside the unpaid idle, once the stream has ended, the connection
    // still holds its work slot.
    tokio::time::sleep(Duration::from_secs(1)).await;
    anyhow::ensure!(
        fx.metrics.dispatch_parked_value() == 0 && fx.metrics.dispatch_in_flight_value() == 1,
        "a rejected proof never parks the connection: parked {}, in flight {}",
        fx.metrics.dispatch_parked_value(),
        fx.metrics.dispatch_in_flight_value()
    );

    let err = tokio::time::timeout(Duration::from_secs(10), conn.closed())
        .await
        .map_err(|_| anyhow::anyhow!("a connection with only a rejected proof stayed open"))?;
    ensure_graceful_idle_close(&err)?;
    anyhow::ensure!(
        ended_at.elapsed() < Duration::from_secs(10),
        "closed after the unpaid idle"
    );

    shutdown([fx.server_task], [&client_ep, &fx.server_ep]).await?;
    Ok(())
}

/// An unpaid connection keeps its work slot through the unpaid idle and
/// never parks: it closes soon anyway, so it does not take an idle slot from
/// a paid warm connection (#2541).
#[tokio::test(flavor = "multi_thread")]
async fn an_unpaid_connection_never_parks() -> anyhow::Result<()> {
    let fx = idle_fixture_capped(&vec![0x5Eu8; 64 * 1024], Duration::from_mins(1), 2).await?;
    let blob = fx.blob(0)?;
    let (client_ep, conn, _) = connect_fresh(&fx).await?;
    let mut open =
        stall_delivery_at_closing_voucher(&conn, *blob.hash.as_bytes(), blob.wire_bytes, None)
            .await?;
    open.send.reset(0u32.into())?;
    let _ = open.recv.stop(0u32.into());

    tokio::time::sleep(Duration::from_secs(1)).await;
    anyhow::ensure!(
        fx.metrics.dispatch_parked_value() == 0 && fx.metrics.dispatch_in_flight_value() == 1,
        "the unpaid connection keeps its work slot: parked {}, in flight {}",
        fx.metrics.dispatch_parked_value(),
        fx.metrics.dispatch_in_flight_value()
    );
    let err = tokio::time::timeout(Duration::from_secs(10), conn.closed())
        .await
        .map_err(|_| anyhow::anyhow!("an unpaid connection stayed open past 10 s"))?;
    ensure_graceful_idle_close(&err)?;
    anyhow::ensure!(
        fx.metrics.dispatch_parked_value() == 0,
        "the unpaid connection never parked"
    );

    shutdown([fx.server_task], [&client_ep, &fx.server_ep]).await?;
    Ok(())
}

/// A paid connection parks only once no stream is in flight: when one of two
/// paid streams ends, the other keeps the work slot until it ends too.
#[tokio::test(flavor = "multi_thread")]
async fn a_connection_with_a_stream_in_flight_does_not_park() -> anyhow::Result<()> {
    let fx = idle_fixture_capped(&vec![0x5Fu8; 64 * 1024], Duration::from_mins(1), 1).await?;
    let blob = fx.blob(0)?;
    let (client_ep, conn, node_id) = connect_fresh(&fx).await?;
    let ext = binding_ext(&fx.client_signer, node_id)?;
    let first = stall_delivery_at_closing_voucher(
        &conn,
        *blob.hash.as_bytes(),
        blob.wire_bytes,
        Some(&ext),
    )
    .await?;
    let second = stall_delivery_at_closing_voucher(
        &conn,
        *blob.hash.as_bytes(),
        blob.wire_bytes,
        Some(&ext),
    )
    .await?;
    let (_, totals) = first
        .pay_and_finish(&fx.client_signer, VoucherTotals::default())
        .await?;

    // The first stream is paid and over; the second waits for its voucher.
    tokio::time::sleep(Duration::from_millis(500)).await;
    anyhow::ensure!(
        fx.metrics.dispatch_parked_value() == 0 && fx.metrics.dispatch_in_flight_value() == 1,
        "a stream in flight keeps the work slot: parked {}, in flight {}",
        fx.metrics.dispatch_parked_value(),
        fx.metrics.dispatch_in_flight_value()
    );

    second.pay_and_finish(&fx.client_signer, totals).await?;
    anyhow::ensure!(
        eventually(Duration::from_secs(5), || {
            fx.metrics.dispatch_parked_value() == 1 && fx.metrics.dispatch_in_flight_value() == 0
        })
        .await,
        "the connection parks once its last stream ends"
    );

    conn.close(0u32.into(), b"done");
    shutdown([fx.server_task], [&client_ep, &fx.server_ep]).await?;
    Ok(())
}

/// A parked connection wakes for its next paid stream and parks again when
/// that stream ends.
#[tokio::test(flavor = "multi_thread")]
async fn a_parked_connection_wakes_and_parks_again() -> anyhow::Result<()> {
    let fx = idle_fixture_capped(&vec![0x60u8; 64 * 1024], Duration::from_mins(1), 1).await?;
    let blob = fx.blob(0)?;
    let (client_ep, conn, node_id) = connect_fresh(&fx).await?;
    let ext = binding_ext(&fx.client_signer, node_id)?;
    let (_, totals) = stall_delivery_at_closing_voucher(
        &conn,
        *blob.hash.as_bytes(),
        blob.wire_bytes,
        Some(&ext),
    )
    .await?
    .pay_and_finish(&fx.client_signer, VoucherTotals::default())
    .await?;
    anyhow::ensure!(
        eventually(Duration::from_secs(5), || fx
            .metrics
            .dispatch_parked_value()
            == 1)
        .await,
        "the connection parks after its first stream"
    );

    let second = stall_delivery_at_closing_voucher(
        &conn,
        *blob.hash.as_bytes(),
        blob.wire_bytes,
        Some(&ext),
    )
    .await?;
    anyhow::ensure!(
        fx.metrics.dispatch_parked_value() == 0 && fx.metrics.dispatch_in_flight_value() == 1,
        "the second stream wakes the connection: parked {}, in flight {}",
        fx.metrics.dispatch_parked_value(),
        fx.metrics.dispatch_in_flight_value()
    );
    second.pay_and_finish(&fx.client_signer, totals).await?;
    anyhow::ensure!(
        eventually(Duration::from_secs(5), || {
            fx.metrics.dispatch_parked_value() == 1 && fx.metrics.dispatch_in_flight_value() == 0
        })
        .await,
        "the connection parks again after its second stream"
    );

    conn.close(0u32.into(), b"done");
    shutdown([fx.server_task], [&client_ep, &fx.server_ep]).await?;
    Ok(())
}

/// The empty blob sells no byte, so an open of it skips admission: the node
/// answers `ok: true` and ends the stream with `StreamEnd`, with no proof from
/// the payer and no pool or signer read.
#[tokio::test(flavor = "multi_thread")]
async fn an_empty_blob_open_ends_without_admission() -> anyhow::Result<()> {
    let (cache, _cache_tmp) = empty_cache().await?;
    let (store, signer, _deposit) = seeded_store()?;
    let view = Arc::new(ReadCountingPoolView::new(operator_addr()));
    let (target, _server_eth, server_ep, server_task, metrics) =
        spawn_open_server(cache, store, Some(Arc::clone(&view) as _), 16).await?;
    let client_sk = fresh_key();
    let client_node_id = B256::from(*client_sk.public().as_bytes());
    let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;
    let conn = client_ep
        .connect(target, ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let ext = binding_ext(&signer, client_node_id)?;
    let empty = Hash::new([]);
    let (_send, mut recv, resp, resp_ext) =
        open_and_read_answer(&conn, &whole_blob_request(*empty.as_bytes()), Some(&ext)).await?;
    anyhow::ensure!(resp.body.ok, "the empty blob answers ok: true");
    anyhow::ensure!(
        resp_ext.size_proof().map(decdn_protocol::SizeProof::size) == Some(0),
        "the answer proves the empty size"
    );
    match tokio::time::timeout(Duration::from_secs(5), read_client_msg(&mut recv)).await?? {
        ClientMessage::StreamEnd => {}
        other => anyhow::bail!("expected StreamEnd with no proof, got {other:?}"),
    }
    anyhow::ensure!(view.reads() == 0, "an empty-blob open reads no chain state");
    conn.close(0u32.into(), b"done");
    anyhow::ensure!(
        eventually(Duration::from_secs(5), || {
            counter(
                &metrics,
                "decdn_streams_completed_total{direction=\"inbound\"}",
            )
            .is_ok_and(|n| n == 1)
        })
        .await,
        "the empty-blob open completes"
    );
    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

/// An open that waits for its first proof holds no load-shed slot. A client's
/// parked opens therefore neither pressure the node nor count against its own
/// fair share, and its paid hit is served rather than shed.
#[tokio::test(flavor = "multi_thread")]
async fn unpaid_opens_take_no_shed_slot() -> anyhow::Result<()> {
    let payload = vec![0x78u8; 64 * 1024];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let (store, signer, deposit) = seeded_store()?;
    // Two serves in flight pressure the node, and a pressured client holds at
    // most one.
    let shed = decdn_node::load_shed::LoadShedController::from_config(
        &decdn_common::config::ResolvedLoadShed {
            policy: decdn_common::config::LoadShedPolicyKind::ResourcePressure,
            egress_budget_mbps: 0,
            max_concurrent_serves_high: 2,
            max_concurrent_serves_low: 1,
            per_client_serve_cap: 1,
        },
    );
    let server_sk = fresh_key();
    let server_id = server_sk.public();
    let server_eth = operator_signer();
    let metrics = Arc::new(Metrics::new());
    let shed_dep = Arc::clone(&shed);
    let handler = build_handler_limited_configured(
        server_id,
        &server_eth,
        &metrics,
        permissive_limiter(&metrics),
        cache,
        store,
        RATE_PER_MB,
        16,
        |deps| deps.shed = shed_dep,
    )?;
    let (server_ep, server_addr) = local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let server_task = spawn_server(server_ep.clone(), handler);
    let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);

    // One connection carries the parked opens and the paid fetch.
    let client_sk = fresh_key();
    let client_node_id = B256::from(*client_sk.public().as_bytes());
    let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;
    let warm = WarmConnection::connect(&client_ep, target, Duration::from_secs(20), None).await?;
    let conn = warm.connection();
    let ext = binding_ext(&signer, client_node_id)?;
    let wire = support::bao_wire_len_whole(payload.len() as u64);
    let _first =
        stall_delivery_at_closing_voucher(conn, *hash.as_bytes(), wire, Some(&ext)).await?;
    let _second =
        stall_delivery_at_closing_voucher(conn, *hash.as_bytes(), wire, Some(&ext)).await?;
    anyhow::ensure!(
        shed.node_in_flight() == 0,
        "unpaid opens hold no shed slot, got {}",
        shed.node_in_flight()
    );

    let ctx = pool_context(&client_ep, signer, deposit);
    let got = stream_fetch_on(
        &warm,
        &ctx,
        &stream_domain(),
        *hash.as_bytes(),
        0,
        now_us(),
        Duration::from_secs(10),
    )
    .await?;
    anyhow::ensure!(got.as_ref() == payload.as_slice(), "the paid hit is served");
    anyhow::ensure!(
        counter(&metrics, "decdn_serve_stream_rejected_load_shed_hit_total")? == 0,
        "no stream is shed"
    );

    conn.close(0u32.into(), b"done");
    shutdown([server_task], [&client_ep, &server_ep]).await?;
    Ok(())
}

// ---------------------------------------------------------------------------
// What a stream holds before a proof credits it (#3208)
// ---------------------------------------------------------------------------

/// A [`ReadCountingPoolView`] whose status read of any pool but [`pool_id`]
/// never returns: the admit read of an unseen pool, parked in the chain-read
/// queue.
#[derive(Debug)]
struct ParksUnseenPoolsView {
    known: ReadCountingPoolView,
    parked: std::sync::atomic::AtomicUsize,
}

/// One status read parked on an unseen pool, until it is dropped.
struct ParkedRead<'a>(&'a std::sync::atomic::AtomicUsize);

impl<'a> ParkedRead<'a> {
    fn new(parked: &'a std::sync::atomic::AtomicUsize) -> Self {
        parked.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Self(parked)
    }
}

impl Drop for ParkedRead<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    }
}

impl ParksUnseenPoolsView {
    /// The status reads parked on an unseen pool now.
    fn parked(&self) -> usize {
        self.parked.load(std::sync::atomic::Ordering::SeqCst)
    }
}

#[async_trait]
impl decdn_node::pool_view::PoolView for ParksUnseenPoolsView {
    async fn status(
        &self,
        pool: B256,
        _priority: decdn_node::pool_view::ReadPriority,
    ) -> Option<decdn_node::pool_view::PoolStatus> {
        if pool != pool_id() {
            let _parked = ParkedRead::new(&self.parked);
            std::future::pending::<()>().await;
        }
        self.known
            .status(pool, decdn_node::pool_view::ReadPriority::Other)
            .await
    }

    async fn signer_authorization(
        &self,
        pool: B256,
        signer: Address,
        _priority: decdn_node::pool_view::ReadPriority,
    ) -> Option<decdn_incentive::payment_pool::SignerAuthorization> {
        self.known
            .signer_authorization(pool, signer, decdn_node::pool_view::ReadPriority::Other)
            .await
    }
}

/// A served node whose load-shed gate reads pressure from `high` streams in
/// flight, and one warm client connection to it with a bound signer.
struct HoldFixture {
    cache: CacheEngine,
    shed: Arc<decdn_node::load_shed::LoadShedController>,
    metrics: Arc<Metrics>,
    free_peers: decdn_node::handlers::client::FreePeers,
    target: EndpointAddr,
    warm: WarmConnection,
    ext: StreamRequestExt,
    signer: Arc<PrivateKeySigner>,
    deposit: U256,
    client_ep: Endpoint,
    server_ep: Endpoint,
    server_task: tokio::task::JoinHandle<()>,
}

/// What the node ends a stalled stream for.
#[derive(Clone, Copy)]
enum EndedFor {
    /// A new stream on a full node takes its place.
    NewStream,
    /// The free disk is low.
    LowDisk,
}

impl HoldFixture {
    async fn new(
        cache: CacheEngine,
        view: Option<Arc<dyn decdn_node::pool_view::PoolView>>,
        high: u32,
    ) -> anyhow::Result<Self> {
        Self::with_client_cap(cache, view, high, 0).await
    }

    /// [`Self::new`], with `per_client_serve_cap` set to `per_client`.
    async fn with_client_cap(
        cache: CacheEngine,
        view: Option<Arc<dyn decdn_node::pool_view::PoolView>>,
        high: u32,
        per_client: u32,
    ) -> anyhow::Result<Self> {
        Self::with_caps(cache, view, high, per_client, u32::MAX).await
    }

    /// [`Self::with_client_cap`], with `handlers` dispatch work slots.
    async fn with_caps(
        cache: CacheEngine,
        view: Option<Arc<dyn decdn_node::pool_view::PoolView>>,
        high: u32,
        per_client: u32,
        handlers: u32,
    ) -> anyhow::Result<Self> {
        let (store, signer, deposit) = seeded_store()?;
        let shed = decdn_node::load_shed::LoadShedController::from_config(
            &decdn_common::config::ResolvedLoadShed {
                policy: decdn_common::config::LoadShedPolicyKind::ResourcePressure,
                egress_budget_mbps: 0,
                max_concurrent_serves_high: high,
                max_concurrent_serves_low: high.saturating_sub(1),
                per_client_serve_cap: per_client,
            },
        );
        let server_sk = fresh_key();
        let server_id = server_sk.public();
        let server_eth = operator_signer();
        let metrics = Arc::new(Metrics::new());
        let shed_dep = Arc::clone(&shed);
        let free_peers = decdn_node::handlers::client::FreePeers::default();
        let handler = build_handler_limited_configured(
            server_id,
            &server_eth,
            &metrics,
            support::capped_limiter(&metrics, handlers),
            cache.clone(),
            store,
            RATE_PER_MB,
            16,
            |deps| {
                deps.shed = shed_dep;
                deps.free_peers = Arc::clone(&free_peers);
                if let Some(view) = view {
                    support::set_pool_view(deps, view);
                }
            },
        )?;
        let (server_ep, server_addr) =
            local_endpoint(server_sk, vec![ALPN_CLIENT.to_vec()]).await?;
        let server_task = support::spawn_server_concurrent(server_ep.clone(), handler);
        let target = EndpointAddr::new(server_id).with_ip_addr(server_addr);
        let client_sk = fresh_key();
        let client_node_id = B256::from(*client_sk.public().as_bytes());
        let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;
        let warm =
            WarmConnection::connect(&client_ep, target.clone(), Duration::from_secs(20), None)
                .await?;
        let ext = binding_ext(&signer, client_node_id)?;
        Ok(Self {
            cache,
            shed,
            metrics,
            free_peers,
            target,
            warm,
            ext,
            signer,
            deposit,
            client_ep,
            server_ep,
            server_task,
        })
    }

    /// Open `hash` and send its epoch's root voucher, which passes admission
    /// and credits nothing, then wait until the node has taken it.
    async fn open_uncredited(
        &self,
        hash: decdn_cache::Hash,
    ) -> anyhow::Result<(SendStream, RecvStream)> {
        let vouchers = counter(&self.metrics, "decdn_vouchers_received_total")?;
        let (mut send, recv, resp, _) = open_and_read_answer(
            self.warm.connection(),
            &whole_blob_request(*hash.as_bytes()),
            Some(&self.ext),
        )
        .await?;
        anyhow::ensure!(resp.body.ok, "the open answers before admission");
        open_chain(
            &mut send,
            &self.signer,
            chain_root(),
            RATE_PER_MB,
            U256::ZERO,
            0,
        )
        .await?;
        anyhow::ensure!(
            eventually(Duration::from_secs(5), || {
                counter(&self.metrics, "decdn_vouchers_received_total")
                    .is_ok_and(|n| n == vouchers + 1)
            })
            .await,
            "the node takes the root voucher"
        );
        Ok((send, recv))
    }

    /// Open `hash` and pay for `share` bytes of it with one chunk's voucher
    /// ([`pay_share`]).
    async fn open_with_share(
        &self,
        hash: decdn_cache::Hash,
        share: u64,
    ) -> anyhow::Result<(SendStream, RecvStream)> {
        let (mut send, recv, _, _) = open_and_read_answer(
            self.warm.connection(),
            &whole_blob_request(*hash.as_bytes()),
            Some(&self.ext),
        )
        .await?;
        pay_share(&mut send, &self.signer, HARNESS_INTERVAL_BYTES, share).await?;
        Ok((send, recv))
    }

    /// Whether the load-shed gate lets a miss of another client pass. On a full
    /// node it does only while a stream is stalled.
    fn admits_a_miss(&self) -> bool {
        self.shed
            .check(
                decdn_node::load_shed::RequestClass::CacheMiss,
                B256::repeat_byte(0xAA),
            )
            .is_ok()
    }

    /// Wait until exactly one stream holds a node-wide slot, or fail with `what`.
    async fn await_one_slot(&self, what: &str) -> anyhow::Result<()> {
        anyhow::ensure!(
            eventually(Duration::from_secs(5), || self.shed.node_in_flight() == 1).await,
            "{what}"
        );
        Ok(())
    }

    /// Wait until a stream of this full node is stalled, so that a miss of
    /// another client passes its admission.
    async fn await_stalled(&self, within: Duration) -> anyhow::Result<()> {
        anyhow::ensure!(
            eventually(within, || self.admits_a_miss()).await,
            "no stream stalled within {within:?}"
        );
        anyhow::ensure!(
            self.shed.node_in_flight() > 0,
            "the stalled stream has its slot"
        );
        Ok(())
    }

    /// Assert that the node counts `n` streams as stalled, and none as left by
    /// its client. The count follows the end of a stream.
    async fn ensure_stalled_ends(&self, n: u64) -> anyhow::Result<()> {
        eventually(Duration::from_secs(5), || {
            self.stalled().is_ok_and(|got| got >= n)
        })
        .await;
        anyhow::ensure!(self.stalled()? == n, "{} streams stalled", self.stalled()?);
        for abandoned in [
            "decdn_serve_stream_client_abandoned_total",
            "decdn_node_pull_through_client_abandoned_total",
        ] {
            anyhow::ensure!(counter(&self.metrics, abandoned)? == 0, "{abandoned}");
        }
        Ok(())
    }

    /// Assert that the node ended one stalled stream, and counts it on the reason
    /// `ended_for` alone.
    async fn ensure_one_end(&self, ended_for: EndedFor) -> anyhow::Result<()> {
        let low_disk = || counter(&self.metrics, "decdn_serve_stream_low_disk_stalled_total");
        let (stalled, for_disk) = match ended_for {
            EndedFor::NewStream => (1, 0),
            EndedFor::LowDisk => (0, 1),
        };
        eventually(Duration::from_secs(5), || {
            low_disk().is_ok_and(|n| n >= for_disk)
        })
        .await;
        self.ensure_stalled_ends(stalled).await?;
        anyhow::ensure!(low_disk()? == for_disk, "{} for the disk", low_disk()?);
        Ok(())
    }

    /// The streams this node has ended because they had stalled.
    fn stalled(&self) -> anyhow::Result<u64> {
        counter(&self.metrics, "decdn_serve_stream_midstream_stalled_total")
    }

    /// Fetch `hash` with the client, paying out of `ledger`, inside 8 s. That
    /// sits below the node's 10 s proof wait, so a pull that only an expired
    /// proof wait would free fails here.
    async fn fetch(
        &self,
        ledger: &Arc<PoolLedger>,
        hash: decdn_cache::Hash,
    ) -> anyhow::Result<bytes::Bytes> {
        stream_fetch_shared(
            &self.client_ep,
            self.target.clone(),
            &pool_context(&self.client_ep, Arc::clone(&self.signer), self.deposit),
            ledger,
            &stream_domain(),
            *hash.as_bytes(),
            0,
            now_us(),
            PullDeadlines::whole_transfer(Duration::from_secs(8)),
            0,
            0,
        )
        .await
    }

    /// Assert that no stream holds a slot, `hash` is not pinned, and no fill of
    /// it runs.
    fn ensure_nothing_held(&self, hash: decdn_cache::Hash, when: &str) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.shed.node_in_flight() == 0,
            "{when}: {} load-shed slots held",
            self.shed.node_in_flight()
        );
        anyhow::ensure!(!self.cache.is_in_use(hash), "{when}: the blob is pinned");
        anyhow::ensure!(
            self.cache.in_flight_total(hash).is_none(),
            "{when}: a fill runs"
        );
        Ok(())
    }

    /// Wait until no stream pins `hash`.
    async fn await_nothing_pinned(&self, hash: decdn_cache::Hash) -> anyhow::Result<()> {
        anyhow::ensure!(
            eventually(Duration::from_secs(5), || !self.cache.is_in_use(hash)).await,
            "the blob is still pinned"
        );
        Ok(())
    }

    /// Wait until [`Self::ensure_nothing_held`] passes: a stream's hold ends
    /// just after the last message the client reads.
    async fn await_nothing_held(&self, hash: decdn_cache::Hash, when: &str) -> anyhow::Result<()> {
        eventually(Duration::from_secs(5), || {
            self.ensure_nothing_held(hash, when).is_ok()
        })
        .await;
        self.ensure_nothing_held(hash, when)
    }

    async fn shutdown(self) -> anyhow::Result<()> {
        self.warm.connection().close(0u32.into(), b"done");
        shutdown([self.server_task], [&self.client_ep, &self.server_ep]).await?;
        Ok(())
    }
}

/// Read a delivery out to its `StreamEnd` and return its wire bytes.
async fn read_to_stream_end(recv: &mut RecvStream) -> anyhow::Result<u64> {
    let mut got: u64 = 0;
    loop {
        match tokio::time::timeout(Duration::from_secs(10), read_client_msg(recv)).await?? {
            ClientMessage::ChunkData(chunk) => {
                got = got.saturating_add(chunk.bytes().len() as u64);
            }
            ClientMessage::StreamEnd => return Ok(got),
            other => anyhow::bail!("expected the delivery, got {other:?}"),
        }
    }
}

/// Junk proofs that name unseen pools park their streams in the admit read.
/// Those streams hold no slot, no pin and no fill, so an honest own-origin
/// serve is not shed while they wait.
#[tokio::test(flavor = "multi_thread")]
async fn junk_proofs_parked_on_unseen_pools_shed_no_honest_miss() -> anyhow::Result<()> {
    const JUNK: usize = 4;
    let payload = vec![0x31u8; 64 * 1024];
    let (cache, hash, cache_metrics, _origin_tmp, _cache_tmp) =
        empty_cache_with_fs_origin(&payload).await?;
    let view = Arc::new(ParksUnseenPoolsView {
        known: ReadCountingPoolView::new(operator_addr()),
        parked: std::sync::atomic::AtomicUsize::new(0),
    });
    let fx = HoldFixture::new(cache, Some(Arc::clone(&view) as _), 1).await?;

    let mut junk = Vec::new();
    for i in 0..JUNK {
        let mut req = whole_blob_request(*hash.as_bytes());
        req.pool_id = [0xE0 + u8::try_from(i)?; 32];
        anyhow::ensure!(
            req.pool_id != pool_id().0,
            "a junk proof names an unseen pool"
        );
        let (mut send, recv, resp, _) =
            open_and_read_answer(fx.warm.connection(), &req, Some(&fx.ext)).await?;
        anyhow::ensure!(resp.body.ok, "the open answers before admission");
        pay_cumulative(&mut send, &fx.signer, ADMIT_PAY_BYTES).await?;
        junk.push((send, recv));
    }
    anyhow::ensure!(
        eventually(Duration::from_secs(5), || view.parked() == JUNK).await,
        "every junk stream parks in its admit read, got {}",
        view.parked()
    );
    fx.ensure_nothing_held(hash, "streams parked in the admit read")?;
    anyhow::ensure!(
        cache_metrics.pull_through_bytes.get() == 0,
        "a junk proof costs no origin egress"
    );

    let ctx = pool_context(&fx.client_ep, Arc::clone(&fx.signer), fx.deposit);
    let got = stream_fetch_on(
        &fx.warm,
        &ctx,
        &stream_domain(),
        *hash.as_bytes(),
        0,
        now_us(),
        Duration::from_secs(10),
    )
    .await?;
    anyhow::ensure!(got.as_ref() == payload.as_slice(), "the honest miss serves");
    anyhow::ensure!(
        counter(
            &fx.metrics,
            "decdn_serve_stream_rejected_load_shed_miss_total"
        )? == 0,
        "no stream is shed"
    );
    anyhow::ensure!(view.parked() == JUNK, "the junk streams are still parked");
    drop(junk);
    fx.shutdown().await
}

/// A proof that credits nothing (an epoch's root voucher) passes admission on a
/// miss and takes no slot, no pin and no fill. The reveal that credits the
/// stream takes them, and they end with it.
#[tokio::test(flavor = "multi_thread")]
async fn an_uncredited_miss_holds_nothing_until_its_reveal() -> anyhow::Result<()> {
    let payload = vec![0x32u8; 3 * 1024 * 1024];
    let (cache, hash, cache_metrics, _origin_tmp, _cache_tmp) =
        empty_cache_with_fs_origin(&payload).await?;
    let fx = HoldFixture::new(cache, None, 100).await?;

    let (mut send, mut recv) = fx.open_uncredited(hash).await?;
    fx.ensure_nothing_held(hash, "after a proof that credits nothing")?;
    anyhow::ensure!(
        cache_metrics.pull_through_bytes.get() == 0,
        "an uncredited stream costs no origin egress"
    );

    release(&mut send, 1).await?;
    read_exact_chunks(&mut recv, HARNESS_INTERVAL_BYTES).await?;
    anyhow::ensure!(
        fx.shed.node_in_flight() == 1 && fx.cache.is_in_use(hash),
        "the credited stream holds its slot and its pin"
    );
    // Four wire chunks cover the three content chunks and their proof nodes.
    for index in 2..=4 {
        release(&mut send, index).await?;
    }
    let rest = read_to_stream_end(&mut recv).await?;
    anyhow::ensure!(
        HARNESS_INTERVAL_BYTES + rest == support::bao_wire_len_whole(payload.len() as u64),
        "the whole blob is delivered"
    );
    let _ = send.finish();
    anyhow::ensure!(
        eventually(Duration::from_secs(5), || fx.shed.node_in_flight() == 0).await,
        "the slot ends with the stream"
    );
    fx.shutdown().await
}

/// The hit twin of [`an_uncredited_miss_holds_nothing_until_its_reveal`].
#[tokio::test(flavor = "multi_thread")]
async fn an_uncredited_hit_holds_nothing_until_its_reveal() -> anyhow::Result<()> {
    let payload = vec![0x33u8; 2 * 1024 * 1024];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let fx = HoldFixture::new(cache, None, 100).await?;

    let (mut send, mut recv) = fx.open_uncredited(hash).await?;
    fx.ensure_nothing_held(hash, "after a proof that credits nothing")?;

    release(&mut send, 1).await?;
    read_exact_chunks(&mut recv, HARNESS_INTERVAL_BYTES).await?;
    anyhow::ensure!(
        fx.shed.node_in_flight() == 1 && fx.cache.is_in_use(hash),
        "the credited stream holds its slot and its pin"
    );
    fx.shutdown().await
}

/// A reveal that finds no unclaimed chunk is rejected with the watermark on a
/// stream that already has credit too: an honest payer's reveal always finds its
/// own chunk, so this payer's ledger trails the node's and no further proof is
/// coming.
#[tokio::test(flavor = "multi_thread")]
async fn a_spent_reveal_on_a_credited_stream_draws_the_watermark() -> anyhow::Result<()> {
    let payload = vec![0x3Du8; 3 * 1024 * 1024];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let fx = HoldFixture::new(cache, None, 100).await?;

    let (mut send, mut recv) = fx.open_uncredited(hash).await?;
    release(&mut send, 1).await?;
    read_exact_chunks(&mut recv, HARNESS_INTERVAL_BYTES).await?;
    release(&mut send, 1).await?;
    match tokio::time::timeout(Duration::from_secs(8), read_client_msg(&mut recv)).await?? {
        ClientMessage::StreamError(StreamError::VoucherRejected {
            reason: VoucherRejectReason::AmountRegression,
            bundle: Some(_),
        }) => {}
        other => anyhow::bail!("expected the watermark, got {other:?}"),
    }
    fx.shutdown().await
}

/// A closing voucher can advance the lane and still not pay its whole stream:
/// its payer rewound a voucher the node kept the credit of, so part of its bytes
/// are already claimed. The node rejects it with the watermark rather than take
/// it and wait for a proof the payer does not owe.
#[tokio::test(flavor = "multi_thread")]
async fn an_advancing_voucher_that_cannot_pay_its_share_draws_the_watermark() -> anyhow::Result<()>
{
    let (small, large) = (60 * 1024u64, 150 * 1024u64);
    let wire = support::bao_wire_len_whole(large);
    let payload = vec![0x3Eu8; usize::try_from(large)?];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let fx = HoldFixture::new(cache, None, 100).await?;
    let closing = |send: SendStream, bytes: u64| {
        let signer = Arc::clone(&fx.signer);
        async move {
            let mut send = send;
            let voucher = Voucher {
                pool_id: pool_id(),
                signer: signer.address(),
                provider: operator_addr(),
                amount: min_payment(bytes, RATE_PER_MB),
                bytes_delivered: U256::from(bytes),
                chain_root: B256::ZERO,
                chunk_price: U256::ZERO,
            }
            .sign(signer.as_ref(), &payment_domain())?;
            let mut wire_voucher = signed_to_wire_voucher(&voucher)?;
            wire_voucher.stream_bytes = bytes;
            write_client_msg(&mut send, &ClientMessage::Voucher(wire_voucher)).await?;
            anyhow::Ok(send)
        }
    };

    // The first stream keeps the credit it claims.
    let (send, mut recv, _, _) = open_and_read_answer(
        fx.warm.connection(),
        &whole_blob_request(*hash.as_bytes()),
        Some(&fx.ext),
    )
    .await?;
    let _first = closing(send, small).await?;
    read_client_msg(&mut recv).await?;

    let (send, mut recv, _, _) = open_and_read_answer(
        fx.warm.connection(),
        &whole_blob_request(*hash.as_bytes()),
        Some(&fx.ext),
    )
    .await?;
    let _second = closing(send, wire).await?;
    match tokio::time::timeout(Duration::from_secs(8), read_client_msg(&mut recv)).await?? {
        ClientMessage::StreamError(StreamError::VoucherRejected {
            reason: VoucherRejectReason::AmountRegression,
            bundle: Some(bundle),
        }) => anyhow::ensure!(
            bundle.bytes_delivered == small,
            "the bundle reports the lane before the rejected voucher, got {}",
            bundle.bytes_delivered
        ),
        other => anyhow::bail!("expected the watermark, got {other:?}"),
    }
    fx.shutdown().await
}

/// An admitted stream that no proof has credited holds no node-wide slot, but
/// it counts against its client's own cap. A client cannot open many streams
/// before any of them is paid, pay them all together and so pass its cap.
#[tokio::test(flavor = "multi_thread")]
async fn an_uncredited_stream_counts_against_its_clients_cap() -> anyhow::Result<()> {
    let payload = vec![0x3Fu8; 3 * 1024 * 1024];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let fx = HoldFixture::with_client_cap(cache, None, 2, 1).await?;
    // Other clients' serves fill the node, so the per-client cap applies.
    let others = [0xA1u8, 0xA2].map(|b| fx.shed.acquire(B256::repeat_byte(b)));

    let (mut first_send, mut first_recv) = fx.open_uncredited(hash).await?;
    anyhow::ensure!(
        fx.shed.node_in_flight() == 2 && !fx.cache.is_in_use(hash),
        "an uncredited stream holds no node-wide slot and no pin"
    );

    let (mut send, mut recv, resp, _) = open_and_read_answer(
        fx.warm.connection(),
        &whole_blob_request(*hash.as_bytes()),
        Some(&fx.ext),
    )
    .await?;
    anyhow::ensure!(resp.body.ok, "the open answers before admission");
    open_chain(
        &mut send,
        &fx.signer,
        chain_root(),
        RATE_PER_MB,
        U256::ZERO,
        0,
    )
    .await?;
    match tokio::time::timeout(Duration::from_secs(8), read_client_msg(&mut recv)).await?? {
        ClientMessage::StreamError(StreamError::NotFound) => {}
        other => anyhow::bail!("the client's second stream must be shed, got {other:?}"),
    }

    // The first stream still pays and is served.
    release(&mut first_send, 1).await?;
    read_exact_chunks(&mut first_recv, HARNESS_INTERVAL_BYTES).await?;
    drop(others);
    fx.shutdown().await
}

/// A free stream pays nothing, so it takes its slot and its pin at admission
/// and keeps them until it ends.
#[tokio::test(flavor = "multi_thread")]
async fn a_free_stream_holds_its_slot_and_pin() -> anyhow::Result<()> {
    // More than the client's stream receive window, so the delivery stays open
    // until the client reads.
    let payload = vec![0x3Bu8; 12 * 1024 * 1024];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let fx = HoldFixture::new(cache, None, 100).await?;
    fx.free_peers
        .store(Arc::new(std::collections::HashSet::from([fx
            .client_ep
            .id()])));

    let (_send, mut recv, resp, _) = open_and_read_answer(
        fx.warm.connection(),
        &whole_blob_request(*hash.as_bytes()),
        None,
    )
    .await?;
    anyhow::ensure!(
        resp.body.ok && resp.body.rate_per_mb == 0,
        "a free peer gets a zero quote"
    );
    anyhow::ensure!(
        eventually(Duration::from_secs(5), || {
            fx.shed.node_in_flight() == 1 && fx.cache.is_in_use(hash)
        })
        .await,
        "a free stream holds its slot and its pin while it runs"
    );
    let got = read_to_stream_end(&mut recv).await?;
    anyhow::ensure!(
        got == support::bao_wire_len_whole(payload.len() as u64),
        "the whole blob is delivered"
    );
    fx.await_nothing_held(hash, "after the free stream").await?;
    fx.shutdown().await
}

/// A proof that credits nothing refreshes no eviction recency. The proof that
/// pays for a byte does.
#[tokio::test(flavor = "multi_thread")]
async fn only_a_credited_stream_refreshes_recency() -> anyhow::Result<()> {
    let payload = vec![0x3Cu8; 64 * 1024];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let fx = HoldFixture::new(cache, None, 100).await?;
    let last_access = || {
        fx.cache
            .eviction_candidates()
            .into_inner()
            .get(&hash)
            .copied()
    };
    let before = last_access().ok_or_else(|| anyhow::anyhow!("the blob is a candidate"))?;
    tokio::time::sleep(Duration::from_millis(20)).await;

    let (mut send, mut recv) = fx.open_uncredited(hash).await?;
    anyhow::ensure!(
        last_access() == Some(before),
        "an uncredited stream must not refresh the blob's recency"
    );
    release(&mut send, 1).await?;
    read_to_stream_end(&mut recv).await?;
    // An in-use blob is no candidate, so wait for the stream's pin to end.
    fx.await_nothing_held(hash, "after the delivery").await?;
    let after = last_access().ok_or_else(|| anyhow::anyhow!("the blob is a candidate again"))?;
    anyhow::ensure!(after > before, "a paid delivery refreshes the recency");
    fx.shutdown().await
}

/// The first credit starts the fill, and the node checks the part of the blob it
/// holds before it pulls the rest. A part that fails the check withdraws the
/// blob, so the stream ends as a takedown: not a node fault, and no origin
/// egress.
#[tokio::test(flavor = "multi_thread")]
async fn a_corrupt_held_part_ends_the_credited_stream_as_a_takedown() -> anyhow::Result<()> {
    use std::io::{Seek, SeekFrom, Write};

    let group = decdn_cache::CHUNK_GROUP_BYTES;
    let total = 64 * group;
    let held = 16 * group;
    let (root, plaintext, outboard) = synth_blob(usize::try_from(total)?);
    let (cache, hash, cache_metrics, _origin_tmp, cache_tmp) =
        empty_cache_with_fs_origin(&plaintext).await?;
    let blob = (&root, plaintext.as_slice(), &outboard);
    admit_span(&cache, blob, 0, held).await?;
    admit_span(&cache, blob, total - group, group).await?;
    let fx = HoldFixture::new(cache, None, 100).await?;

    let (mut send, mut recv) = fx.open_uncredited(hash).await?;
    let data = cache_tmp
        .path()
        .join("data")
        .join(format!("{}.data", hash.to_hex()));
    let mut file = std::fs::OpenOptions::new().write(true).open(&data)?;
    file.seek(SeekFrom::Start(held / 2))?;
    file.write_all(&[0u8; 4096])?;
    file.sync_all()?;

    release(&mut send, 1).await?;
    let read = tokio::time::timeout(Duration::from_secs(8), read_client_msg(&mut recv)).await?;
    anyhow::ensure!(read.is_err(), "a takedown resets the stream, got {read:?}");
    anyhow::ensure!(fx.cache.refuses(hash), "the held part failed its check");
    anyhow::ensure!(
        eventually(Duration::from_secs(5), || {
            counter(&fx.metrics, "decdn_serve_stream_terminated_takedown_total")
                .is_ok_and(|n| n == 1)
        })
        .await,
        "the stream counts as a takedown"
    );
    anyhow::ensure!(
        counter(&fx.metrics, "decdn_serve_stream_node_fault_total")? == 0,
        "a takedown is not a node fault"
    );
    anyhow::ensure!(
        cache_metrics.pull_through_bytes.get() == 0,
        "a withdrawn blob costs no origin egress"
    );
    fx.await_nothing_held(hash, "after the takedown").await?;
    fx.shutdown().await
}

/// The load-shed decision is made once, at admission. Pressure that arrives
/// between it and the first credit does not refuse a payer whose proof the node
/// has taken.
#[tokio::test(flavor = "multi_thread")]
async fn pressure_after_admission_does_not_refuse_a_paid_stream() -> anyhow::Result<()> {
    let payload = vec![0x34u8; 64 * 1024];
    let (cache, hash, _cache_metrics, _origin_tmp, _cache_tmp) =
        empty_cache_with_fs_origin(&payload).await?;
    let fx = HoldFixture::new(cache, None, 1).await?;

    let (mut send, mut recv) = fx.open_uncredited(hash).await?;
    let _other = fx.shed.acquire(B256::repeat_byte(0xAA));
    release(&mut send, 1).await?;
    let got = read_to_stream_end(&mut recv).await?;
    anyhow::ensure!(
        got == support::bao_wire_len_whole(payload.len() as u64),
        "the paid stream is served, got {got} wire bytes"
    );
    fx.shutdown().await
}

/// A node that refuses a credited stream before any `ChunkData` returns the
/// credit to the lane. The payer rewinds the proof it sent on such a stream, so
/// its next stream releases the same index again, and that reveal pays for a
/// chunk there.
#[tokio::test(flavor = "multi_thread")]
async fn a_fault_before_the_first_chunk_gives_the_credit_back() -> anyhow::Result<()> {
    let broken = vec![0x35u8; 64 * 1024];
    let healthy = vec![0x36u8; 64 * 1024];
    let (cache, broken_hash, _cache_metrics, origin_tmp, _cache_tmp) =
        empty_cache_with_fs_origin(&broken).await?;
    let healthy_hash = support::seed_origin_object(origin_tmp.path(), &healthy)?;
    // The size proof stays, so the open answers; the data object is gone, so
    // the fill faults.
    std::fs::remove_file(
        origin_tmp
            .path()
            .join(format!("blobs/{}", broken_hash.to_hex())),
    )?;
    let fx = HoldFixture::new(cache, None, 100).await?;

    let (mut send, mut recv) = fx.open_uncredited(broken_hash).await?;
    release(&mut send, 1).await?;
    match tokio::time::timeout(Duration::from_secs(10), read_client_msg(&mut recv)).await?? {
        ClientMessage::StreamError(StreamError::Declined) => {}
        other => anyhow::bail!("expected the fill fault's refusal, got {other:?}"),
    }
    fx.await_nothing_held(broken_hash, "after the refusal")
        .await?;

    let (mut send, mut recv) = fx.open_uncredited(healthy_hash).await?;
    release(&mut send, 1).await?;
    let got = read_to_stream_end(&mut recv).await?;
    anyhow::ensure!(
        got == support::bao_wire_len_whole(healthy.len() as u64),
        "the re-released reveal pays for the next stream, got {got} wire bytes"
    );
    fx.shutdown().await
}

/// A client that pays for `refused` in full with one closing voucher, whose
/// fill faults after the node took that voucher, then fetches `next` out of the
/// same ledger.
async fn fetch_after_a_refused_closing_voucher(refused: &[u8], next: &[u8]) -> anyhow::Result<()> {
    let (cache, refused_hash, _cache_metrics, origin_tmp, _cache_tmp) =
        empty_cache_with_fs_origin(refused).await?;
    let next_hash = support::seed_origin_object(origin_tmp.path(), next)?;
    std::fs::remove_file(
        origin_tmp
            .path()
            .join(format!("blobs/{}", refused_hash.to_hex())),
    )?;
    let fx = HoldFixture::new(cache, None, 100).await?;
    let ledger = Arc::new(PoolLedger::new(Cumulative::default()));

    let Err(err) = fx.fetch(&ledger, refused_hash).await else {
        anyhow::bail!("the fill of a blob with no data object must fault");
    };
    anyhow::ensure!(
        counter(&fx.metrics, "decdn_vouchers_received_total")? == 1,
        "the node took the closing voucher before its fill faulted: {err:#}"
    );
    anyhow::ensure!(
        ledger.committed() == Cumulative::default(),
        "the client rewinds the voucher of a stream that got no byte"
    );

    let got = fx
        .fetch(&ledger, next_hash)
        .await
        .map_err(|e| anyhow::anyhow!("the next fetch on the lane: {e:#}"))?;
    anyhow::ensure!(got.as_ref() == next, "the next blob is delivered");
    fx.shutdown().await
}

/// Two blobs of different sizes can cost the same amount. The client signs that
/// amount for the second after the first was refused, with other bytes than the
/// node holds for it, and the watermark bundle on the rejection resumes it.
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_closing_voucher_does_not_wedge_a_same_price_blob() -> anyhow::Result<()> {
    let refused = vec![0x37u8; 60 * 1024];
    let next = vec![0x38u8; 30 * 1024];
    let cost = |len: usize| min_payment(support::bao_wire_len_whole(len as u64), RATE_PER_MB);
    anyhow::ensure!(cost(refused.len()) == cost(next.len()), "the same price");
    fetch_after_a_refused_closing_voucher(&refused, &next).await
}

/// The credit a refused closing voucher left on the lane is less than the chunk
/// the client's next reveal pays. The node rejects that reveal at once with the
/// watermark bundle, rather than grant the remainder and wait for a proof the
/// client does not owe.
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_closing_voucher_does_not_stall_a_multi_chunk_blob() -> anyhow::Result<()> {
    fetch_after_a_refused_closing_voucher(&vec![0x39u8; 60 * 1024], &vec![0x3Au8; 3 * 1024 * 1024])
        .await
}

/// A little more than the waiting one paid chunk buys a stream.
const PAST_THE_GRACE: Duration = Duration::from_millis(3_500);
const _: () = assert!(
    PAST_THE_GRACE.as_millis() > decdn_node::load_shed::STALL_GRACE.as_millis(),
    "a test that waits this long sees a stalled stream"
);

/// A client that pays for one chunk and then sends no more proofs loses its
/// slot on a full node to a stream that pays. Until the newcomer pays, nothing
/// ends: its first proof only opens a chain.
#[tokio::test(flavor = "multi_thread")]
async fn a_payer_that_stops_paying_gives_its_slot_to_a_new_one() -> anyhow::Result<()> {
    let held = vec![0x41u8; 3 * 1024 * 1024];
    let wanted = vec![0x42u8; 64 * 1024];
    let (cache, held_hash, _cache_metrics, origin_tmp, _cache_tmp) =
        empty_cache_with_fs_origin(&held).await?;
    let wanted_hash = support::seed_origin_object(origin_tmp.path(), &wanted)?;
    let fx = HoldFixture::new(cache, None, 1).await?;

    let (mut held_send, mut held_recv) = fx.open_uncredited(held_hash).await?;
    release(&mut held_send, 1).await?;
    read_exact_chunks(&mut held_recv, HARNESS_INTERVAL_BYTES).await?;

    // Inside its grace the stream keeps the node full, and a miss is shed.
    let refusal = request_refused_at_first_proof(
        fx.warm.connection(),
        &whole_blob_request(*wanted_hash.as_bytes()),
        Some(&fx.ext),
        &fx.signer,
    )
    .await?;
    anyhow::ensure!(refusal == StreamError::NotFound, "got {refusal:?}");

    fx.await_stalled(Duration::from_secs(10)).await?;
    let (mut send, mut recv) = fx.open_uncredited(wanted_hash).await?;
    anyhow::ensure!(
        tokio::time::timeout(Duration::from_millis(300), read_client_msg(&mut held_recv))
            .await
            .is_err(),
        "a newcomer that has not paid ends no stream"
    );
    anyhow::ensure!(
        fx.stalled()? == 0 && fx.shed.node_in_flight() == 1 && fx.cache.is_in_use(held_hash),
        "a newcomer that has not paid ends no stream"
    );
    release(&mut send, 2).await?;
    let got = read_to_stream_end(&mut recv).await?;
    anyhow::ensure!(
        got == support::bao_wire_len_whole(wanted.len() as u64),
        "the newcomer is served, got {got} wire bytes"
    );
    ensure_ends_not_found(&mut held_recv).await?;
    fx.await_nothing_held(held_hash, "after the stall").await?;
    fx.ensure_stalled_ends(1).await?;
    fx.shutdown().await
}

/// Assert that the next message of a stalled stream is a last `NotFound`.
async fn ensure_ends_not_found(recv: &mut RecvStream) -> anyhow::Result<()> {
    match tokio::time::timeout(Duration::from_secs(5), read_client_msg(recv)).await?? {
        ClientMessage::StreamError(StreamError::NotFound) => Ok(()),
        other => anyhow::bail!("the stalled stream must end with `NotFound`, got {other:?}"),
    }
}

/// Read `recv` to its end, and assert that it ends in a `RATE_LIMITED` reset.
async fn ensure_shed_reset(recv: &mut RecvStream) -> anyhow::Result<()> {
    let read =
        tokio::time::timeout(Duration::from_secs(5), recv.read_to_end(32 * 1024 * 1024)).await?;
    anyhow::ensure!(
        matches!(
            &read,
            Err(ReadToEndError::Read(ReadError::Reset(code)))
                if *code == VarInt::from_u32(decdn_protocol::APP_ERR_RATE_LIMITED)
        ),
        "expected a RATE_LIMITED reset, got {:?}",
        read.map(|bytes| bytes.len())
    );
    Ok(())
}

/// A client that pays for a run of chunks and reads none of them blocks the
/// node's write, which no proof wait bounds. It loses its slot the same way,
/// with a reset, because a frame is partly on the wire.
#[tokio::test(flavor = "multi_thread")]
async fn a_client_that_stops_reading_a_miss_gives_its_slot_to_a_new_one() -> anyhow::Result<()> {
    a_client_that_stops_reading_loses_its_slot(false, EndedFor::NewStream).await
}

/// The same for a blob that the node holds, which another loop serves.
#[tokio::test(flavor = "multi_thread")]
async fn a_client_that_stops_reading_a_hit_gives_its_slot_to_a_new_one() -> anyhow::Result<()> {
    a_client_that_stops_reading_loses_its_slot(true, EndedFor::NewStream).await
}

/// The node ends such a stream for its low disk too, and counts that apart.
#[tokio::test(flavor = "multi_thread")]
async fn a_client_that_stops_reading_a_miss_ends_for_a_low_disk() -> anyhow::Result<()> {
    a_client_that_stops_reading_loses_its_slot(false, EndedFor::LowDisk).await
}

/// The same for a blob that the node holds, which another loop serves.
#[tokio::test(flavor = "multi_thread")]
async fn a_client_that_stops_reading_a_hit_ends_for_a_low_disk() -> anyhow::Result<()> {
    a_client_that_stops_reading_loses_its_slot(true, EndedFor::LowDisk).await
}

async fn a_client_that_stops_reading_loses_its_slot(
    hit: bool,
    ended_for: EndedFor,
) -> anyhow::Result<()> {
    // More than the client's stream receive window, so the write blocks.
    let held = vec![0x43u8; 12 * 1024 * 1024];
    let wanted = vec![0x44u8; 64 * 1024];
    let (cache, held_hash, _cache_metrics, origin_tmp, _cache_tmp) =
        empty_cache_with_fs_origin(&held).await?;
    if hit {
        cache.insert_blob(held.clone()).await?;
    }
    let wanted_hash = support::seed_origin_object(origin_tmp.path(), &wanted)?;
    let fx = HoldFixture::new(cache, None, 1).await?;

    let (mut held_send, mut held_recv) = fx.open_uncredited(held_hash).await?;
    // Each reveal pays for one chunk, so together they cover the whole blob.
    for index in 1..=13 {
        release(&mut held_send, index).await?;
    }
    fx.await_one_slot("the paid stream holds its slot").await?;
    fx.await_stalled(Duration::from_secs(10)).await?;
    anyhow::ensure!(
        counter(&fx.metrics, "decdn_serve_cache_hit_total")? == u64::from(hit),
        "the stream takes the loop under test"
    );

    match ended_for {
        EndedFor::NewStream => {
            let (mut send, mut recv) = fx.open_uncredited(wanted_hash).await?;
            release(&mut send, 14).await?;
            read_to_stream_end(&mut recv).await?;
        }
        EndedFor::LowDisk => {
            anyhow::ensure!(fx.shed.relieve_disk(), "the stream is stalled");
        }
    }
    // The client reads only after the end: a read makes room for the write.
    fx.ensure_one_end(ended_for).await?;
    // Past the frames the client has room for, the stream ends in a reset.
    ensure_shed_reset(&mut held_recv).await?;
    fx.await_nothing_held(held_hash, "after the stall").await?;
    fx.shutdown().await
}

/// A client that pays a chunk a second never stalls: a stream that pays and takes
/// a slot on a full node does not end it.
#[tokio::test(flavor = "multi_thread")]
async fn a_steady_payer_of_a_miss_keeps_its_slot() -> anyhow::Result<()> {
    a_steady_payer_keeps_its_slot(false).await
}

/// The same for a blob that the node holds, which another loop serves.
#[tokio::test(flavor = "multi_thread")]
async fn a_steady_payer_of_a_hit_keeps_its_slot() -> anyhow::Result<()> {
    a_steady_payer_keeps_its_slot(true).await
}

async fn a_steady_payer_keeps_its_slot(hit: bool) -> anyhow::Result<()> {
    let paid = vec![0x45u8; 7 * 1024 * 1024];
    let wanted = vec![0x46u8; 64 * 1024];
    let (cache, paid_hash, _cache_metrics, origin_tmp, _cache_tmp) =
        empty_cache_with_fs_origin(&paid).await?;
    // A hit passes the shed gate of a full node, so it reaches its first credit.
    let wanted_hash = support::seed_origin_object(origin_tmp.path(), &wanted)?;
    cache.insert_blob(wanted.clone()).await?;
    if hit {
        cache.insert_blob(paid.clone()).await?;
    }
    let fx = HoldFixture::new(cache, None, 1).await?;

    let (mut send, mut recv) = fx.open_uncredited(paid_hash).await?;
    for index in 1..=5 {
        release(&mut send, index).await?;
        read_exact_chunks(&mut recv, HARNESS_INTERVAL_BYTES).await?;
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    let (mut new_send, mut new_recv) = fx.open_uncredited(wanted_hash).await?;
    release(&mut new_send, 6).await?;
    read_to_stream_end(&mut new_recv).await?;
    release(&mut send, 7).await?;
    read_exact_chunks(&mut recv, HARNESS_INTERVAL_BYTES).await?;
    anyhow::ensure!(fx.stalled()? == 0, "no stream stalled");
    anyhow::ensure!(
        counter(&fx.metrics, "decdn_serve_cache_hit_total")? == 1 + u64::from(hit),
        "the stream takes the loop under test"
    );
    fx.shutdown().await
}

/// A free stream never stalls: its client can stop reading, and the node still
/// sheds a miss rather than end it.
#[tokio::test(flavor = "multi_thread")]
async fn a_free_stream_that_is_not_read_keeps_its_slot() -> anyhow::Result<()> {
    let payload = vec![0x4Bu8; 12 * 1024 * 1024];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let fx = HoldFixture::new(cache, None, 1).await?;
    fx.free_peers
        .store(Arc::new(std::collections::HashSet::from([fx
            .client_ep
            .id()])));
    let (_send, mut recv, _, _) = open_and_read_answer(
        fx.warm.connection(),
        &whole_blob_request(*hash.as_bytes()),
        None,
    )
    .await?;
    fx.await_one_slot("the free stream takes its slot").await?;
    tokio::time::sleep(PAST_THE_GRACE).await;
    anyhow::ensure!(!fx.admits_a_miss(), "no stream of the node is stalled");
    fx.shed.relieve();
    let got = read_to_stream_end(&mut recv).await?;
    anyhow::ensure!(got == support::bao_wire_len_whole(payload.len() as u64));
    fx.ensure_stalled_ends(0).await?;
    fx.shutdown().await
}

/// A client can leave room for every frame and none for the `StreamEnd`. That
/// write is a wait like any other, so the stream stalls in it.
#[tokio::test(flavor = "multi_thread")]
async fn a_stream_stalls_on_an_unread_stream_end() -> anyhow::Result<()> {
    a_stream_ends_on_an_unread_stream_end(true, EndedFor::NewStream).await
}

/// The node ends such a stream for its low disk too, and counts that apart.
#[tokio::test(flavor = "multi_thread")]
async fn a_hit_ends_for_a_low_disk_on_an_unread_stream_end() -> anyhow::Result<()> {
    a_stream_ends_on_an_unread_stream_end(true, EndedFor::LowDisk).await
}

/// The same for a blob that the node does not hold, which another loop serves.
#[tokio::test(flavor = "multi_thread")]
async fn a_miss_ends_for_a_low_disk_on_an_unread_stream_end() -> anyhow::Result<()> {
    a_stream_ends_on_an_unread_stream_end(false, EndedFor::LowDisk).await
}

async fn a_stream_ends_on_an_unread_stream_end(
    hit: bool,
    ended_for: EndedFor,
) -> anyhow::Result<()> {
    // Two blobs of one size, so the answers to both have one length.
    let measured = vec![0x4Cu8; 16 * 1024];
    let payload = vec![0x4Eu8; 16 * 1024];
    let (cache, measured_hash, _cache_metrics, origin_tmp, _cache_tmp) =
        empty_cache_with_fs_origin(&measured).await?;
    let hash = support::seed_origin_object(origin_tmp.path(), &payload)?;
    if hit {
        cache.insert_blob(measured).await?;
        cache.insert_blob(payload.clone()).await?;
    }
    let fx = HoldFixture::new(cache, None, 1).await?;
    let share = support::bao_wire_len_whole(payload.len() as u64);
    let open = async |conn: &Connection, ext: &StreamRequestExt, hash: decdn_cache::Hash| {
        let (mut send, recv) = conn.open_bi().await?;
        let request = whole_blob_request(*hash.as_bytes());
        write_frame(&mut send, &encode_stream_request(&request, Some(ext))?).await?;
        pay_share(&mut send, &fx.signer, HARNESS_INTERVAL_BYTES, share).await?;
        anyhow::Ok((send, recv))
    };

    // The length of the whole answer, from a client that reads it.
    let (mut send, mut recv) = open(fx.warm.connection(), &fx.ext, measured_hash).await?;
    send.finish()?;
    let whole = recv.read_to_end(1024 * 1024).await?.len();
    fx.await_nothing_held(measured_hash, "after the whole delivery")
        .await?;

    let narrow_ep = Endpoint::builder(iroh::endpoint::presets::Minimal)
        .relay_mode(iroh::RelayMode::Disabled)
        .transport_config(
            iroh::endpoint::QuicTransportConfig::builder()
                .stream_receive_window(VarInt::from_u32(u32::try_from(whole)? - 1))
                .build(),
        )
        .bind()
        .await?;
    let conn = narrow_ep.connect(fx.target.clone(), ALPN_CLIENT).await?;
    let ext = binding_ext(&fx.signer, B256::from(*narrow_ep.id().as_bytes()))?;
    let (_send, mut recv) = open(&conn, &ext, hash).await?;
    fx.await_one_slot("the stream takes its slot").await?;
    fx.await_stalled(Duration::from_secs(5)).await?;
    match ended_for {
        EndedFor::NewStream => {
            let _newcomer = fx.shed.acquire(B256::repeat_byte(0xAA));
            fx.shed.relieve();
        }
        EndedFor::LowDisk => {
            anyhow::ensure!(fx.shed.relieve_disk(), "the stream is stalled");
        }
    }
    // The client reads only after the end: a read makes room for the write.
    fx.ensure_one_end(ended_for).await?;
    ensure_shed_reset(&mut recv).await?;
    anyhow::ensure!(
        counter(&fx.metrics, "decdn_serve_cache_hit_total")? == if hit { 2 } else { 0 },
        "the stream takes the loop under test"
    );
    conn.close(0u32.into(), b"done");
    narrow_ep.close().await;
    fx.shutdown().await
}

/// A client that keeps its side of a finished stream open holds the slot no
/// longer than it paid for.
#[tokio::test(flavor = "multi_thread")]
async fn a_finished_stream_left_open_gives_up_its_slot() -> anyhow::Result<()> {
    let payload = vec![0x4Du8; 16 * 1024];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let fx = HoldFixture::new(cache, None, 1).await?;
    let share = support::bao_wire_len_whole(payload.len() as u64);
    let (_send, mut recv) = fx.open_with_share(hash, share).await?;
    read_to_stream_end(&mut recv).await?;
    let ended = std::time::Instant::now();
    let _newcomer = fx.shed.acquire(B256::repeat_byte(0xAA));
    anyhow::ensure!(
        eventually(Duration::from_secs(5), || {
            fx.shed.relieve();
            fx.shed.node_in_flight() == 1
        })
        .await,
        "the finished stream frees its slot"
    );
    // The node drains the client's side for 2 s when nothing else wants the slot.
    anyhow::ensure!(
        ended.elapsed() < Duration::from_millis(1_500),
        "the slot waited out the drain: {:?}",
        ended.elapsed()
    );
    fx.shutdown().await
}

/// A paid connection whose only stream has stalled gives its work slot to a new
/// connection, and one whose stream is inside its grace does not.
#[tokio::test(flavor = "multi_thread")]
async fn a_stalled_paid_connection_gives_up_its_work_slot() -> anyhow::Result<()> {
    let payload = vec![0x47u8; 3 * 1024 * 1024];
    let (cache, hash, _cache_tmp) = cache_with_blob(&payload).await?;
    let fx = HoldFixture::with_caps(cache, None, 100, 0, 1).await?;
    let (mut send, mut recv) = fx.open_uncredited(hash).await?;
    // Past the grace of an unpaid connection, so only the shield protects it.
    tokio::time::sleep(PAST_THE_GRACE).await;
    release(&mut send, 1).await?;
    read_exact_chunks(&mut recv, HARNESS_INTERVAL_BYTES).await?;

    let closed_with = |conn: Connection| async move {
        tokio::time::timeout(Duration::from_secs(10), conn.closed())
            .await
            .map(|reason| format!("{reason}"))
    };
    let early = fx.client_ep.connect(fx.target.clone(), ALPN_CLIENT).await?;
    let reason = closed_with(early).await;
    anyhow::ensure!(
        reason.as_ref().is_ok_and(|r| r.contains("global-full")),
        "the shielded connection keeps its slot, got {reason:?}"
    );

    tokio::time::sleep(PAST_THE_GRACE).await;
    let late = fx.client_ep.connect(fx.target.clone(), ALPN_CLIENT).await?;
    let reason = closed_with(fx.warm.connection().clone()).await;
    anyhow::ensure!(
        reason.as_ref().is_ok_and(|r| r.contains("preempted")),
        "the stalled connection loses its slot, got {reason:?}"
    );
    // The node closed the connection, so the stream did not lose its client.
    fx.ensure_stalled_ends(1).await?;
    late.close(0u32.into(), b"done");
    fx.shutdown().await
}

/// A full node sheds a miss. It does not shed an own-origin serve in a
/// namespace it holds a seat in. A request that names no namespace, or one the
/// node has no seat in, keeps the miss tier.
#[tokio::test(flavor = "multi_thread")]
async fn a_seated_origin_serves_its_own_backend_on_a_full_node() -> anyhow::Result<()> {
    let seated = decdn_node::dht::attestation::test_support::NAMESPACE.to_be_bytes::<32>();
    let payload = vec![0x48u8; 64 * 1024];
    // The node's backend serves two namespaces, and it holds a seat in one.
    let unseated = [0x77; 32];
    let origin_dir = tempfile::tempdir()?;
    let hash = support::seed_origin_object(origin_dir.path(), &payload)?;
    let cache_dir = tempfile::tempdir()?;
    let mut root = decdn_cache::test_util::root(Arc::new(
        decdn_cache::FilesystemOrigin::new(origin_dir.path()).await?,
    ));
    root.namespaces.push(unseated);
    let cache = CacheEngine::open(cache_dir.path(), vec![root], 16).await?;
    let fx = HoldFixture::new(cache, None, 1).await?;
    let _busy = fx.shed.acquire(B256::repeat_byte(0xAA));

    for namespace_id in [decdn_protocol::client::NO_NAMESPACE, unseated] {
        let mut req = whole_blob_request(*hash.as_bytes());
        req.namespace_id = namespace_id;
        let refusal =
            request_refused_at_first_proof(fx.warm.connection(), &req, Some(&fx.ext), &fx.signer)
                .await?;
        anyhow::ensure!(refusal == StreamError::NotFound, "got {refusal:?}");
    }
    anyhow::ensure!(
        counter(
            &fx.metrics,
            "decdn_serve_stream_rejected_load_shed_miss_total"
        )? == 2,
        "an own-origin serve with no seat sheds as a miss"
    );

    let mut req = whole_blob_request(*hash.as_bytes());
    req.namespace_id = seated;
    let (mut send, mut recv, resp, _) =
        open_and_read_answer(fx.warm.connection(), &req, Some(&fx.ext)).await?;
    anyhow::ensure!(resp.body.ok, "the open answers before admission");
    open_chain(
        &mut send,
        &fx.signer,
        chain_root(),
        RATE_PER_MB,
        U256::ZERO,
        0,
    )
    .await?;
    release(&mut send, 1).await?;
    let got = read_to_stream_end(&mut recv).await?;
    anyhow::ensure!(
        got == support::bao_wire_len_whole(payload.len() as u64),
        "the seated origin serves it, got {got} wire bytes"
    );
    fx.shutdown().await
}

/// While the free disk is low the node refuses each miss at the open, also one
/// that a seated origin would serve from its own backend, and it serves what it
/// holds. It takes the miss again once space returns.
#[tokio::test(flavor = "multi_thread")]
async fn a_low_disk_refuses_misses_and_serves_hits() -> anyhow::Result<()> {
    let missing = vec![0x51u8; 64 * 1024];
    let held = vec![0x52u8; 64 * 1024];
    let (cache, missing_hash, _cache_metrics, origin_tmp, _cache_tmp) =
        empty_cache_with_fs_origin(&missing).await?;
    let held_hash = support::seed_origin_object(origin_tmp.path(), &held)?;
    cache.insert_blob(held.clone()).await?;
    let fx = HoldFixture::new(cache, None, 1_000).await?;
    let seated = decdn_node::dht::attestation::test_support::NAMESPACE.to_be_bytes::<32>();
    fx.cache.set_low_disk(true);

    let mut req = whole_blob_request(*missing_hash.as_bytes());
    for (refused, namespace_id) in [(1, decdn_protocol::client::NO_NAMESPACE), (2, seated)] {
        req.namespace_id = namespace_id;
        let (resp, ext) =
            open_expecting_refusal_with(fx.warm.connection(), &req, Some(&fx.ext)).await?;
        anyhow::ensure!(!resp.body.ok, "a miss is refused at the open");
        anyhow::ensure!(
            ext.error() == Some(&StreamError::NotFound),
            "got {:?}",
            ext.error()
        );
        for name in [
            "decdn_load_shed_refused_low_disk_total",
            "decdn_serve_stream_rejected_load_shed_miss_total",
        ] {
            anyhow::ensure!(
                eventually(Duration::from_secs(5), || {
                    counter(&fx.metrics, name).is_ok_and(|n| n == refused)
                })
                .await,
                "{name} counts each refusal"
            );
        }
    }

    let (mut send, mut recv) = fx.open_uncredited(held_hash).await?;
    release(&mut send, 1).await?;
    let got = read_to_stream_end(&mut recv).await?;
    anyhow::ensure!(
        got == support::bao_wire_len_whole(held.len() as u64),
        "a hit is served, got {got} wire bytes"
    );

    fx.cache.set_low_disk(false);
    let (mut send, mut recv) = fx.open_uncredited(missing_hash).await?;
    release(&mut send, 2).await?;
    let got = read_to_stream_end(&mut recv).await?;
    anyhow::ensure!(
        got == support::bao_wire_len_whole(missing.len() as u64),
        "the miss is served again, got {got} wire bytes"
    );
    fx.shutdown().await
}

/// While the free disk is low, a node that holds a part of a blob still serves
/// that part. Its refusal of the rest names the blocks it holds.
#[tokio::test(flavor = "multi_thread")]
async fn a_low_disk_serves_a_held_part_and_names_it_in_a_refusal() -> anyhow::Result<()> {
    let cache_dir = tempfile::tempdir()?;
    let cache = CacheEngine::open(cache_dir.path(), vec![], 128).await?;
    let block = decdn_protocol::DISCOVERY_BLOCK_BYTES;
    let group = decdn_cache::CHUNK_GROUP_BYTES;
    let total = block + 3 * group;
    let (root, plaintext, outboard) = synth_blob(usize::try_from(total)?);
    let blob = (&root, plaintext.as_slice(), &outboard);
    admit_span(&cache, blob, 0, block).await?;
    admit_span(&cache, blob, total - group, group).await?;
    support::register_payload(&plaintext);
    let fx = HoldFixture::new(cache, None, 1_000).await?;
    fx.cache.set_low_disk(true);

    let (resp, ext) = open_expecting_refusal_with(
        fx.warm.connection(),
        &whole_blob_request(root),
        Some(&fx.ext),
    )
    .await?;
    anyhow::ensure!(!resp.body.ok && ext.error() == Some(&StreamError::NotFound));
    anyhow::ensure!(
        ext.coverage.covers(0) && !ext.coverage.covers(1),
        "the refusal names the held block, got {:?}",
        ext.coverage
    );
    let refused = || counter(&fx.metrics, "decdn_load_shed_refused_low_disk_total");
    eventually(Duration::from_secs(5), || refused().is_ok_and(|n| n == 1)).await;
    anyhow::ensure!(refused()? == 1);

    let held = StreamRequest {
        byte_len: 4 * group,
        ..whole_blob_request(root)
    };
    let (_send, _recv, resp, _) =
        open_and_read_answer(fx.warm.connection(), &held, Some(&fx.ext)).await?;
    anyhow::ensure!(resp.body.ok, "a span the node holds is a hit");
    anyhow::ensure!(counter(&fx.metrics, "decdn_serve_cache_partial_hit_total")? == 1);
    anyhow::ensure!(refused()? == 1, "the hit is not refused");
    fx.shutdown().await
}

/// Read `recv` past its data, and assert that it ends with `NotFound`.
async fn ensure_data_then_not_found(recv: &mut RecvStream) -> anyhow::Result<()> {
    loop {
        match tokio::time::timeout(Duration::from_secs(10), read_client_msg(recv)).await?? {
            ClientMessage::ChunkData(_) => {}
            ClientMessage::StreamError(StreamError::NotFound) => return Ok(()),
            other => anyhow::bail!("the stream must end with `NotFound`, got {other:?}"),
        }
    }
}

/// A fill that the low disk stops before the stream's first chunk refuses the
/// stream as a miss, and the payment stays the client's: the same reveal pays for
/// a stream on another blob.
#[tokio::test(flavor = "multi_thread")]
async fn a_fill_that_a_low_disk_stops_at_its_start_is_a_refused_miss() -> anyhow::Result<()> {
    let payload = vec![0x56u8; 64 * 1024];
    let held = vec![0x57u8; 64 * 1024];
    let origin_dir = tempfile::tempdir()?;
    let hash = support::seed_origin_object(origin_dir.path(), &payload)?;
    let held_hash = support::seed_origin_object(origin_dir.path(), &held)?;
    let origin = Arc::new(GatedOrigin {
        inner: decdn_cache::FilesystemOrigin::new(origin_dir.path()).await?,
        gate: tokio::sync::Semaphore::new(0),
    });
    let cache_dir = tempfile::tempdir()?;
    let root = decdn_cache::test_util::root(Arc::clone(&origin) as _);
    let cache = CacheEngine::open(cache_dir.path(), vec![root], 16).await?;
    cache.insert_blob(held.clone()).await?;
    let fx = HoldFixture::new(cache, None, 1_000).await?;

    let (mut send, mut recv) = fx.open_uncredited(hash).await?;
    release(&mut send, 1).await?;
    fx.await_one_slot("the paid stream waits for its fill")
        .await?;
    fx.cache.set_low_disk(true);
    origin.gate.add_permits(tokio::sync::Semaphore::MAX_PERMITS);
    ensure_ends_not_found(&mut recv).await?;
    for name in [
        "decdn_load_shed_refused_low_disk_total",
        "decdn_serve_stream_rejected_load_shed_miss_total",
    ] {
        anyhow::ensure!(
            eventually(Duration::from_secs(5), || {
                counter(&fx.metrics, name).is_ok_and(|n| n == 1)
            })
            .await,
            "{name} counts the refusal"
        );
    }
    anyhow::ensure!(
        counter(
            &fx.metrics,
            "decdn_serve_stream_rejected_internal_error_total"
        )? == 0
    );

    let (mut send, mut recv) = fx.open_uncredited(held_hash).await?;
    release(&mut send, 1).await?;
    let got = read_to_stream_end(&mut recv).await?;
    anyhow::ensure!(got == support::bao_wire_len_whole(held.len() as u64));
    fx.shutdown().await
}

/// A stream that pays for a fill gets the bytes that landed before the free disk
/// got low, and a refusal for the rest: it is no fault of the node. The stream
/// holds nothing after it, and a later one completes the blob.
#[tokio::test(flavor = "multi_thread")]
async fn a_fill_ends_on_a_low_disk_and_a_later_stream_completes_it() -> anyhow::Result<()> {
    let payload = vec![0x53u8; 12 * 1024 * 1024];
    let (cache, hash, _cache_metrics, _origin_tmp, _cache_tmp) =
        empty_cache_with_fs_origin(&payload).await?;
    let fx = HoldFixture::new(cache, None, 1_000).await?;

    let (mut send, mut recv) = fx.open_uncredited(hash).await?;
    release(&mut send, 1).await?;
    read_exact_chunks(&mut recv, HARNESS_INTERVAL_BYTES).await?;
    fx.cache.set_low_disk(true);
    for index in 2..=13 {
        // The node can end the stream before it reads the last of them.
        if release(&mut send, index).await.is_err() {
            break;
        }
    }
    ensure_data_then_not_found(&mut recv).await?;
    anyhow::ensure!(
        eventually(Duration::from_secs(5), || {
            counter(&fx.metrics, "decdn_serve_stream_midstream_low_disk_total")
                .is_ok_and(|n| n == 1)
        })
        .await,
        "the end counts on its own reason"
    );
    anyhow::ensure!(counter(&fx.metrics, "decdn_serve_stream_node_fault_total")? == 0);
    fx.await_nothing_held(hash, "after the low disk").await?;
    anyhow::ensure!(!fx.cache.serve_audit(hash).await?.is_serveable());

    fx.cache.set_low_disk(false);
    let ledger = Arc::new(PoolLedger::new(Cumulative::default()));
    let got = fx.fetch(&ledger, hash).await?;
    anyhow::ensure!(got.as_ref() == payload.as_slice(), "the blob completes");
    fx.shutdown().await
}

/// A node with no pressure ends a stalled stream for its low disk, and the end
/// counts on its own reason. The blob's pin goes with it. A stream that pays on
/// stays.
#[tokio::test(flavor = "multi_thread")]
async fn a_low_disk_ends_a_stalled_stream_on_an_unpressured_node() -> anyhow::Result<()> {
    let stalled = vec![0x54u8; 3 * 1024 * 1024];
    let moving = vec![0x55u8; 3 * 1024 * 1024];
    let (cache, stalled_hash, _cache_metrics, origin_tmp, _cache_tmp) =
        empty_cache_with_fs_origin(&stalled).await?;
    let moving_hash = support::seed_origin_object(origin_tmp.path(), &moving)?;
    cache.insert_blob(stalled.clone()).await?;
    cache.insert_blob(moving.clone()).await?;
    let fx = HoldFixture::new(cache, None, 1_000).await?;

    let (mut stalled_send, mut stalled_recv) = fx.open_uncredited(stalled_hash).await?;
    release(&mut stalled_send, 1).await?;
    read_exact_chunks(&mut stalled_recv, HARNESS_INTERVAL_BYTES).await?;
    tokio::time::sleep(PAST_THE_GRACE).await;
    let (mut send, mut recv) = fx.open_uncredited(moving_hash).await?;
    release(&mut send, 2).await?;
    read_exact_chunks(&mut recv, HARNESS_INTERVAL_BYTES).await?;

    anyhow::ensure!(fx.shed.relieve_disk(), "one stream is stalled");
    anyhow::ensure!(!fx.shed.relieve_disk(), "the other one is not");
    ensure_ends_not_found(&mut stalled_recv).await?;
    fx.await_nothing_pinned(stalled_hash).await?;
    anyhow::ensure!(
        eventually(Duration::from_secs(5), || {
            counter(&fx.metrics, "decdn_serve_stream_low_disk_stalled_total").is_ok_and(|n| n == 1)
        })
        .await,
        "the end counts on its own reason"
    );

    for index in 3..=5 {
        release(&mut send, index).await?;
    }
    read_to_stream_end(&mut recv).await?;
    fx.ensure_stalled_ends(0).await?;
    fx.shutdown().await
}

/// Send the lane's voucher for `bytes_delivered` again, claiming `share` of the
/// bytes it pays for and no stream has claimed yet.
async fn pay_share(
    send: &mut SendStream,
    signer: &PrivateKeySigner,
    bytes_delivered: u64,
    share: u64,
) -> anyhow::Result<()> {
    let voucher = Voucher {
        pool_id: pool_id(),
        signer: signer.address(),
        provider: operator_addr(),
        amount: min_payment(bytes_delivered, RATE_PER_MB),
        bytes_delivered: U256::from(bytes_delivered),
        chain_root: B256::ZERO,
        chunk_price: U256::ZERO,
    }
    .sign(signer, &payment_domain())
    .map_err(|e| anyhow::anyhow!("sign voucher: {e}"))?;
    let mut wire = signed_to_wire_voucher(&voucher)?;
    wire.stream_bytes = share;
    write_client_msg(send, &ClientMessage::Voucher(wire)).await
}

/// One voucher can credit any number of streams, a byte each. Such a stream has
/// paid for no wait on its client, so it is stalled as soon as it waits, and
/// gives its slot on a full node to a stream that pays.
#[tokio::test(flavor = "multi_thread")]
async fn a_one_byte_credit_holds_no_slot() -> anyhow::Result<()> {
    let held = vec![0x49u8; 3 * 1024 * 1024];
    let wanted = vec![0x4Au8; 64 * 1024];
    let (cache, held_hash, _cache_metrics, origin_tmp, _cache_tmp) =
        empty_cache_with_fs_origin(&held).await?;
    let wanted_hash = support::seed_origin_object(origin_tmp.path(), &wanted)?;
    let fx = HoldFixture::new(cache, None, 1).await?;

    let (_held_send, mut held_recv) = fx.open_with_share(held_hash, 1).await?;
    fx.await_one_slot("the byte takes the stream its slot")
        .await?;
    // Inside the time that a whole chunk would have paid for.
    fx.await_stalled(Duration::from_secs(1)).await?;

    let wire = support::bao_wire_len_whole(wanted.len() as u64);
    let (_send, mut recv) = fx.open_with_share(wanted_hash, wire).await?;
    anyhow::ensure!(read_to_stream_end(&mut recv).await? == wire);
    ensure_ends_not_found(&mut held_recv).await?;
    fx.await_nothing_held(held_hash, "after the one-byte stream")
        .await?;
    fx.shutdown().await
}

/// A filesystem origin whose range reads wait until the test lets them run.
#[derive(Debug)]
struct GatedOrigin {
    inner: decdn_cache::FilesystemOrigin,
    gate: tokio::sync::Semaphore,
}

impl decdn_cache::Origin for GatedOrigin {
    fn read_prefix(
        &self,
        key: &str,
        max: u64,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<Option<bytes::Bytes>, decdn_cache::OriginPullError>,
                > + Send
                + '_,
        >,
    > {
        self.inner.read_prefix(key, max)
    }

    fn read_range(
        &self,
        key: &str,
        req: decdn_cache::OriginRangeRequest,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<decdn_cache::OriginRangeFetch, decdn_cache::OriginPullError>,
                > + Send
                + '_,
        >,
    > {
        let key = key.to_owned();
        Box::pin(async move {
            let _open = self.gate.acquire().await;
            self.inner.read_range(&key, req).await
        })
    }

    fn kind(&self) -> decdn_cache::OriginKind {
        self.inner.kind()
    }
}

/// The time a stream waits for this node's own fill is not its client's, so a
/// slow origin stalls no stream.
#[tokio::test(flavor = "multi_thread")]
async fn a_slow_fill_stalls_no_stream() -> anyhow::Result<()> {
    let payload = vec![0x4Eu8; 3 * 1024 * 1024];
    let origin_dir = tempfile::tempdir()?;
    let hash = support::seed_origin_object(origin_dir.path(), &payload)?;
    let origin = Arc::new(GatedOrigin {
        inner: decdn_cache::FilesystemOrigin::new(origin_dir.path()).await?,
        gate: tokio::sync::Semaphore::new(0),
    });
    let cache_dir = tempfile::tempdir()?;
    let root = decdn_cache::test_util::root(Arc::clone(&origin) as _);
    let cache = CacheEngine::open(cache_dir.path(), vec![root], 16).await?;
    let fx = HoldFixture::new(cache, None, 1).await?;

    let (mut send, mut recv) = fx.open_uncredited(hash).await?;
    release(&mut send, 1).await?;
    fx.await_one_slot("the paid stream takes its slot").await?;
    tokio::time::sleep(PAST_THE_GRACE).await;
    anyhow::ensure!(
        !fx.admits_a_miss(),
        "the stream waits on the node, so it is not stalled"
    );
    origin.gate.add_permits(tokio::sync::Semaphore::MAX_PERMITS);
    read_exact_chunks(&mut recv, HARNESS_INTERVAL_BYTES).await?;
    fx.ensure_stalled_ends(0).await?;
    fx.shutdown().await
}

/// Prebuilt lanes whose discovery finds no source.
struct UndiscoverableSources<'a>(decdn_client::StaticSources<decdn_client::PeerSource<'a>>);

impl<'a> decdn_client::SourceProvider for UndiscoverableSources<'a> {
    type Source = decdn_client::PeerSource<'a>;

    fn discover(
        &self,
        _hash: [u8; 32],
    ) -> decdn_client::SourceFuture<'_, Vec<decdn_client::Holder>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn connect<'b>(
        &'b self,
        holder: &'b decdn_client::Holder,
        ended: &'b tokio_util::sync::CancellationToken,
    ) -> decdn_client::SourceFuture<'b, decdn_client::StreamCandidate<Self::Source>> {
        self.0.connect(holder, ended)
    }
}

/// A paid lane to `target` on `ctx`, and the ledger that counts what it pays.
fn peer_lane<'a>(
    client_ep: &'a Endpoint,
    domain: &'a Eip712Domain,
    target: EndpointAddr,
    ctx: PoolContext,
) -> anyhow::Result<(
    decdn_client::StreamCandidate<decdn_client::PeerSource<'a>>,
    Arc<PoolLedger>,
)> {
    let ledger = Arc::new(ctx.new_ledger());
    let ctx = Arc::new(std::sync::Mutex::new(ctx));
    let source = decdn_client::PeerSource::new(
        client_ep,
        target,
        Arc::clone(&ctx),
        Arc::clone(&ledger),
        domain,
        decdn_protocol::client::NO_NAMESPACE,
        0,
        decdn_client::RateCeiling::new(u64::MAX),
        PullDeadlines::new(Duration::from_secs(1), Duration::from_secs(10), 0)?,
        None,
    );
    let lane = decdn_client::StreamCandidate::new(source, ctx, Arc::clone(&ledger));
    Ok((lane, ledger))
}

/// A node that answers a discovery open `NotFound` is a standby beside the
/// blob's one holder. The holder is gone when the fetch starts, and the blob
/// is in the node's origin by then, so the fetch completes from the standby and
/// pays it alone.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_missed_serves_as_a_standby() -> anyhow::Result<()> {
    use decdn_client::{
        AcquireEnv, AcquireTarget, BudgetPacer, ClientRangedStore, FakeFunder, Holder,
        RangedStore as _, Recovery, RecoveryGate, SourceSet, StaticSources, StopPolicy,
    };

    let payload = vec![0x4Fu8; 3 * 1024 * 1024];
    let total = payload.len() as u64;
    let hash = Hash::new(&payload);
    let (cache, _other, _cache_metrics, origin_tmp, _cache_tmp) =
        empty_cache_with_fs_origin(b"another blob").await?;
    // The node reads its origin again for the fetch, in place of answering from
    // the miss it remembers.
    cache.set_origin_probe_config(decdn_cache::origin_probe::OriginProbePolicy {
        negative_ttl: Duration::from_millis(1),
        ..Default::default()
    });
    let (store, signer, deposit) = seeded_store()?;
    let (standby_target, standby_operator, standby_ep, standby_task, _metrics) =
        spawn_pull_through_server(cache, store).await?;

    let (client_ep, _) = local_endpoint(fresh_key(), vec![]).await?;
    let conn = client_ep
        .connect(standby_target.clone(), ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("connect: {e}"))?;
    let ext = binding_ext(&signer, B256::from(*client_ep.id().as_bytes()))?;
    let request = whole_blob_request(*hash.as_bytes());
    let (_, miss) = open_expecting_refusal_with(&conn, &request, Some(&ext)).await?;
    anyhow::ensure!(
        miss.error() == Some(&StreamError::NotFound) && miss.coverage.is_empty(),
        "the node lacks the blob when it is asked: {miss:?}"
    );
    conn.close(0u32.into(), b"done");
    support::seed_origin_object(origin_tmp.path(), &payload)?;

    let gone_key = fresh_key();
    let gone_id = gone_key.public();
    let (gone_ep, gone_addr) = local_endpoint(gone_key, vec![ALPN_CLIENT.to_vec()]).await?;
    gone_ep.close().await;
    let gone_operator = Address::repeat_byte(0x77);

    let domain = stream_domain();
    let lane = |target, provider| {
        let ctx = PoolContext {
            provider,
            ..pool_context(&client_ep, Arc::clone(&signer), deposit)
        };
        peer_lane(&client_ep, &domain, target, ctx)
    };
    let gone_target = EndpointAddr::new(gone_id).with_ip_addr(gone_addr);
    let (gone_lane, gone_ledger) = lane(gone_target, gone_operator)?;
    let (standby_lane, standby_ledger) = lane(standby_target, standby_operator)?;
    let lanes = StaticSources::new(vec![gone_lane, standby_lane])?;
    let holders = lanes
        .holders()
        .into_iter()
        .map(|holder| Holder {
            standby: holder.provider == standby_operator,
            discovered_holder: holder.provider != standby_operator,
            ..holder
        })
        .collect();
    let provider = UndiscoverableSources(lanes);
    let mut sources = SourceSet::new(&provider, *hash.as_bytes(), Arc::default(), holders);

    let out = tempfile::tempdir()?;
    let dest = out.path().join("blob");
    let blob = ClientRangedStore::on_disk(&out.path().join("blob.decdn"), *hash.as_bytes(), total)
        .await?
        .exporting_to(dest.clone());
    let stop = StopPolicy::new(false, Some(Duration::from_secs(30)), Arc::default());
    decdn_client::acquire(
        AcquireTarget {
            store: &blob,
            hash: *hash.as_bytes(),
            total_bytes: decdn_client::ProvenSize::assume_for_tests(total),
            ranges: &[(0, total)],
        },
        &mut sources,
        &AcquireEnv {
            pacer: &BudgetPacer::new(),
            funder: &FakeFunder::new(Recovery::Unavailable),
            recovery: &RecoveryGate::new(),
            credentials: None,
            max_lanes: 4,
            stop: &stop,
            on_progress: None,
            ledgers: None,
            pacing: None,
            max_blob_bytes: 0,
            run: None,
        },
    )
    .await?;
    blob.finalize().await?;

    anyhow::ensure!(std::fs::read(&dest)? == payload, "the blob completes");
    anyhow::ensure!(
        standby_ledger.committed().bytes >= U256::from(total),
        "the standby is paid for what it served"
    );
    anyhow::ensure!(
        gone_ledger.committed().bytes == U256::ZERO,
        "the holder that is gone is paid nothing"
    );
    shutdown([standby_task], [&client_ep, &standby_ep]).await?;
    Ok(())
}
