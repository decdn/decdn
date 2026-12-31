//! Runtime-orchestrated node-to-node cache-miss pull through `NodeOrigin` (#831).
//!
//! `node_to_node_pull_through.rs` composes the protocol halves by hand. This
//! binary drives the real orchestration: a [`NodeOrigin`], provisioned with
//! discovery (origin directory), a buyer pool opener, and the reputation
//! handles, on a single pull leg run ([`pull`]):
//!
//! 1. discovers upstream A (DHT lookup is empty → origin-directory fallback),
//! 2. opens a voucher-less `cdn/client/v1` stream on A for its signed quote,
//!    size and coverage, and ranks it on the quote and the path RTT,
//! 3. opens a buyer pool (stubbed — no chain) and pulls over `cdn/client/v1`,
//! 4. returns the hash-verified bytes AND records the delivery outcome into the
//!    local score + the observation buffer (the outbound-report feed, ADR 008).
//!
//! A serves `cdn/client/v1` from one endpoint (one NodeId): the real
//! [`ClientHandler`] answers the discovery open and the paid pull alike, or a
//! hand-rolled fixture stands in for it.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use alloy::dyn_abi::Eip712Domain;
use alloy::primitives::{Address, B256, U256};
use alloy::signers::local::PrivateKeySigner;
use anyhow::Result;
use async_trait::async_trait;
use bytes::BytesMut;
use decdn_cache::origin::FilesystemOrigin;
use decdn_cache::{
    CacheEngine, CacheMetrics, CircuitBreakerPolicy, Hash, PinnedHashes, RetryPolicy,
};
use decdn_client::LocalPullFault;
use decdn_client::{PoolContext, Recovery};
use decdn_incentive::{
    LaneKey, LaneState, MemoryPoolStateStore, PoolStateStore, StreamSigData, Voucher,
    binding_signing_hash, min_payment, operator_registry_domain, signed_to_wire_voucher,
    voucher_domain,
};
use decdn_node::buyer_pool::{OpenReported, PoolOpenPending, PoolOpener};
use decdn_node::dht::attestation::test_support;
use decdn_node::dht::routing::{NodeId as DhtNodeId, RoutingTable};
use decdn_node::dht::{
    CachedCandidate, CandidateCache, ConfigParticipatingSet, InsertOutcome, NegativeCandidateCache,
    OriginDirectory, ParticipatingSet, RecordStore, RecordStoreConfig, StaticOriginDirectory,
};
use decdn_node::handlers::timestamp_skew::now_us;
use decdn_node::metrics::Metrics;
use decdn_node::node_origin::{NodeOrigin, NodeOriginConfig, NodeOriginDeps, TestPull};
use decdn_node::selection::{MAX_PROVIDER_ATTEMPTS, POOL_OPEN_CALLER_BUDGET, outer_pull_deadline};
use decdn_protocol::client::{
    ChunkData, ClientBinding, ClientMessage, StreamError, StreamRequest, StreamRequestExt,
    StreamResponse, StreamResponseBody, StreamResponseExt, VoucherRejectReason,
    encode_stream_response,
};
use decdn_protocol::{
    ALPN_CLIENT, CHUNK_BYTES, ContentHash, Coverage, MB_BYTES, decode_message, encode_message,
    encode_stream_request, read_frame, write_frame,
};
use decdn_reputation::LocalReputationConfig;

/// The reputation store the node keeps, keyed by operator address.
type LocalReputation = decdn_reputation::LocalReputation<Address>;
use iroh::EndpointAddr;
use iroh::endpoint::Connection;

mod support;
use support::{
    BufferedClientReader, HandlerDomains, build_handler_full, build_handler_full_configured,
    cache_with_blob, empty_cache, fresh_key, local_endpoint, permissive_limiter, shutdown,
    spawn_server,
};

/// Frame size these hostile-server fixtures cut their wire bytes at.
///
/// A sender's own choice, not a protocol value: `cdn/client/v1` bounds a
/// `ChunkData` payload only as non-empty, so a fixture picks whatever size makes
/// its case legible. 1 KiB keeps each fixture's frame count small enough to reason
/// about while still crossing several frame boundaries.
const WIRE_FRAME: usize = 1024;

/// What a whole-blob pull through `NodeOrigin`'s live pull leg came to, in the
/// shape a cache-miss caller sees: the blob landed, or this node holds no copy.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Pulled {
    /// The pull leg filled the whole blob into the cache.
    Filled,
    /// The pull leg ended without the blob, for a reason that is not this
    /// node's fault: a clean miss, a candidate above the buy ceiling, a
    /// funding gap, or a fill that ended short.
    Missed,
}

/// Run `origin`'s live pull leg for the whole blob `hash`
/// ([`NodeOrigin::pull_for_test`]). A miss that is this node's own fault
/// (`local_fault`) is an error, not a [`Pulled::Missed`] (#1560).
async fn pull(origin: &NodeOrigin, hash: Hash) -> Result<Pulled> {
    match origin.pull_for_test(hash).await {
        TestPull::Filled => Ok(Pulled::Filled),
        TestPull::Refused("local_fault") => Err(anyhow::anyhow!(
            "the pull leg refused on a local fault of this node"
        )),
        TestPull::Refused(_) | TestPull::Ended(_) => Ok(Pulled::Missed),
    }
}

const CHAIN_ID: u64 = 421_614;
const DEPOSIT_MICRO_USDC: u64 = 10_000_000;
/// 1.5 MiB → crosses one 1 MiB chunk plus a closing voucher.
const PAYLOAD_LEN: usize = 1_572_864;
const RATE: u64 = 10;
/// A strictly-cheaper quote than [`RATE`] so the stalling provider ranks #1 in
/// the selection score (#859 fallthrough test).
const STALL_RATE: u64 = RATE / 2;
/// A quote that ranks last behind a rate-1 peer under any open RTTs, for tests
/// that must rank on a live cold discovery and so cannot seed the candidate cache.
///
/// The score is `rate × max(rtt_ms, 1) / rep²` (`selection::compute_score`). The RTT
/// is the connection's QUIC path estimate, never the time to the answer, so on
/// loopback it stays a few milliseconds however loaded the runner is, and a 1000× rate
/// gap — the most `MAX_RATE_PER_MB` allows — outweighs it (#2268).
const RANK_LAST_RATE: u64 = 1_000;

const fn domain_verifying() -> Address {
    Address::repeat_byte(0x11)
}
fn stream_domain() -> Eip712Domain {
    operator_registry_domain(CHAIN_ID, domain_verifying())
}
fn voucher_dom() -> Eip712Domain {
    voucher_domain(CHAIN_ID, Address::repeat_byte(0x34))
}
/// The buyer pool of the `voucher_dom` deployment, the one pool the test
/// nodes accept.
fn buyer_pool() -> decdn_node::node_origin::BuyerPool {
    let deployment = decdn_incentive::Deployment {
        chain_id: CHAIN_ID,
        payment_pool: Address::repeat_byte(0x34),
    };
    decdn_node::node_origin::BuyerPool::choose(&[deployment], |_| false)
        .unwrap_or_else(|| unreachable!("one accepted pool"))
}
fn binding_dom() -> Eip712Domain {
    operator_registry_domain(CHAIN_ID, Address::repeat_byte(0x99))
}

/// A recorded `record_progress` call: `(provider, bytes_delivered, amount)`.
type ProgressEntry = (Address, U256, U256);

/// A stub [`PoolView`] returning a fixed `getPool` status per pool id — the
/// seller's serve gates read the pool OWNER (ADR 011 funder subject) and the
/// pool REMAINING (floor-`M` solvency) from it. An unmapped pool yields `None`,
/// so the gates fail open exactly as they do without a chain view.
#[derive(Debug)]
struct StubPoolView {
    status: HashMap<B256, decdn_node::pool_view::PoolStatus>,
}

#[async_trait]
impl decdn_node::pool_view::PoolView for StubPoolView {
    async fn status(
        &self,
        pool_id: B256,
        _priority: decdn_node::pool_view::ReadPriority,
    ) -> Option<decdn_node::pool_view::PoolStatus> {
        self.status.get(&pool_id).copied()
    }
}

/// A [`PoolView`](decdn_node::pool_view::PoolView) whose every read waits
/// `delay`, then answers `status` for any pool: a slow chain RPC.
#[derive(Debug)]
struct SlowPoolView {
    status: decdn_node::pool_view::PoolStatus,
    delay: Duration,
}

#[async_trait]
impl decdn_node::pool_view::PoolView for SlowPoolView {
    async fn status(
        &self,
        _pool_id: B256,
        _priority: decdn_node::pool_view::ReadPriority,
    ) -> Option<decdn_node::pool_view::PoolStatus> {
        tokio::time::sleep(self.delay).await;
        Some(self.status)
    }
}

/// A buyer pool opener that stands in for the chain-backed
/// `BuyerPoolService`, so the test exercises the pull without a chain.
///
/// It also models the #852 persistence loop: [`PoolOpener::record_progress`]
/// appends to `recorded`, and `open_or_reuse_pool` seeds the returned
/// context's `prior_*` from the latest recorded entry for that provider — exactly
/// what the real store-backed service does on reuse. A second pull therefore
/// resumes from the first pull's watermark instead of re-signing a stale voucher.
#[derive(Debug)]
struct StubOpener {
    pool_id: B256,
    deposit: U256,
    signer: Arc<PrivateKeySigner>,
    voucher_domain: Eip712Domain,
    /// `record_progress` calls in order — the test's view of what was persisted.
    recorded: Arc<Mutex<Vec<ProgressEntry>>>,
}

#[async_trait]
impl PoolOpener for StubOpener {
    async fn open_or_reuse_pool(
        &self,
        provider_addr: Address,
        _budget: Duration,
    ) -> Result<PoolContext> {
        let recorded = self
            .recorded
            .lock()
            .map_err(|_| anyhow::anyhow!("recorded lock poisoned"))?;
        // Resume from the latest persisted watermark for this provider (fresh
        // zeros if none) — the reuse path resumes each lane at its own frontier.
        let (prior_bytes_delivered, prior_amount) = recorded
            .iter()
            .rev()
            .find(|(provider, ..)| *provider == provider_addr)
            .map_or((U256::ZERO, U256::ZERO), |(_, b, a)| (*b, *a));
        Ok(PoolContext {
            pool_id: self.pool_id,
            provider: provider_addr,
            deposit: self.deposit,
            client_signer: Arc::clone(&self.signer),
            voucher_domain: self.voucher_domain.clone(),
            prior_bytes_delivered,
            prior_amount,
            client_binding: None,
            capability: None,
        })
    }

    fn record_progress(
        &self,
        provider_addr: Address,
        pool_id: B256,
        write: decdn_client::buyer_pool::ProgressWrite,
    ) -> Result<()> {
        let totals = write.totals();
        let (bytes_delivered, amount) = (totals.last_bytes, totals.last_amount);
        // The orchestrator must persist progress against the pool it pulled
        // on — i.e. the id from the `PoolContext` it just opened/reused.
        // Asserts the `ctx.pool_id` plumbing at the pull call site (#838).
        anyhow::ensure!(
            pool_id == self.pool_id,
            "record_progress pool_id {pool_id} != opened pool {}",
            self.pool_id
        );
        self.recorded
            .lock()
            .map_err(|_| anyhow::anyhow!("recorded lock poisoned"))?
            .push((provider_addr, bytes_delivered, amount));
        Ok(())
    }
}

/// An opener that hands back a fresh-lane context but whose `record_progress`
/// always fails — models a store-write failure on the persist path so a test can
/// assert the pull still delivers the paid-for bytes (#852: a persist failure
/// must not fail the pull, only surface via the metric + warn).
#[derive(Debug)]
struct FailingRecordOpener {
    pool_id: B256,
    deposit: U256,
    signer: Arc<PrivateKeySigner>,
    voucher_domain: Eip712Domain,
}

/// A [`PoolOpener`] whose open for `wedged` never completes within the caller's
/// budget — the on-chain hazard #1143 exists for (an unresponsive RPC, an
/// `openPool` tx that never mines). Every other provider opens instantly.
///
/// It ASSUMES the budget contract rather than testing it: it sleeps for `budget`
/// and hands back the typed [`PoolOpenPending`], which is what the real service
/// does — but because this body *re-implements* that behaviour, nothing here would
/// notice if `BuyerPoolService::open_or_reuse_pool` stopped doing it. Scope
/// this fixture to what it genuinely covers: `node_origin`'s candidate loop, i.e.
/// that a pending open is metered, scores no reputation, and falls through to the
/// next candidate. Returning the real sentinel (rather than a bare string) is what
/// makes it reach `record_pool_open_failure`'s pending arm and its counter
/// instead of the generic pool-open-failure arm.
///
/// The open slot that stays held after its caller returns is covered in
/// `crates/node/src/buyer_pool/tests.rs`
/// (`an_unconfirmed_open_holds_the_open_slot_and_misses_fail_fast`). No test there
/// covers the budget expiry that yields [`PoolOpenPending`]. Neither `StubOpener`
/// nor `FailingRecordOpener` models any of this.
#[derive(Debug)]
struct WedgedOpener {
    /// Every provider whose pool open wedges. A set, not a single address, so a
    /// test can wedge enough candidates to prove the loop still reaches the LAST
    /// one `MAX_PROVIDER_ATTEMPTS` allows.
    wedged: HashSet<Address>,
    pool_id: B256,
    deposit: U256,
    signer: Arc<PrivateKeySigner>,
    voucher_domain: Eip712Domain,
    /// Providers whose open was attempted, in order — so a test can prove the loop
    /// actually reached the fallback rather than succeeding for some other reason.
    attempted: Arc<Mutex<Vec<Address>>>,
}

#[async_trait]
impl PoolOpener for WedgedOpener {
    async fn open_or_reuse_pool(
        &self,
        provider_addr: Address,
        budget: Duration,
    ) -> Result<PoolContext> {
        if let Ok(mut attempted) = self.attempted.lock() {
            attempted.push(provider_addr);
        }
        if self.wedged.contains(&provider_addr) {
            // Consume exactly the budget, then return the TYPED sentinel — a stand-in
            // for what the real service does once its detached open task has not
            // resolved in time. This is a MODEL of that contract, not a check on it;
            // see the doc above for where the contract itself is guarded.
            //
            // A bare string error would not `downcast_ref::<PoolOpenPending>()`, so
            // `record_pool_open_failure` takes its generic-failure arm instead of the
            // pending one — the test still passes (neither arm scores reputation)
            // while never exercising the path it claims to.
            tokio::time::sleep(budget).await;
            return Err(anyhow::Error::new(PoolOpenPending { waited: budget }));
        }
        Ok(PoolContext {
            pool_id: self.pool_id,
            provider: provider_addr,
            deposit: self.deposit,
            client_signer: Arc::clone(&self.signer),
            voucher_domain: self.voucher_domain.clone(),
            prior_bytes_delivered: U256::ZERO,
            prior_amount: U256::ZERO,
            client_binding: None,
            capability: None,
        })
    }

    fn record_progress(
        &self,
        _provider_addr: Address,
        _pool_id: B256,
        _write: decdn_client::buyer_pool::ProgressWrite,
    ) -> Result<()> {
        Ok(())
    }
}

#[async_trait]
impl PoolOpener for FailingRecordOpener {
    async fn open_or_reuse_pool(
        &self,
        provider_addr: Address,
        _budget: Duration,
    ) -> Result<PoolContext> {
        Ok(PoolContext {
            pool_id: self.pool_id,
            provider: provider_addr,
            deposit: self.deposit,
            client_signer: Arc::clone(&self.signer),
            voucher_domain: self.voucher_domain.clone(),
            prior_bytes_delivered: U256::ZERO,
            prior_amount: U256::ZERO,
            client_binding: None,
            capability: None,
        })
    }

    fn record_progress(
        &self,
        _provider_addr: Address,
        _pool_id: B256,
        _write: decdn_client::buyer_pool::ProgressWrite,
    ) -> Result<()> {
        anyhow::bail!("simulated buyer-pool store write failure")
    }
}

/// The voucher-less discovery opens the node origin under test sent, read off
/// the captured `discovery_open` spans: to `peer` (any peer when `None`), for
/// `hash` (any hash when `None`). Each open is one span, so this counts the
/// opens on the wire, not what a metric reports.
fn opens(spans: &support::SpanCapture, peer: Option<iroh::PublicKey>, hash: Option<Hash>) -> usize {
    let all = match hash {
        Some(hash) => spans.matching("discovery_open", "hash", &hash.to_string()),
        None => spans.matching("discovery_open", "otel.kind", "client"),
    };
    all.iter()
        .filter(|span| peer.is_none_or(|peer| span.fields.get("peer") == Some(&peer.to_string())))
        .count()
}

/// Teach `ep` where `addr`'s node listens: one `cdn/client/v1` dial, closed
/// at once. The node origin later dials the node by id alone, on its own
/// pooled connection.
async fn learn_addr(ep: &iroh::Endpoint, addr: EndpointAddr) -> Result<()> {
    let conn = ep
        .connect(addr, ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("learn_addr dial: {e}"))?;
    conn.close(0u32.into(), b"address learned");
    Ok(())
}

/// Serve every bi-stream `conn` carries, each on its own task, until the
/// connection closes — the shape of the real `ClientHandler`. A node's pull legs
/// share one pooled `cdn/client/v1` connection per upstream and open a fresh
/// bi-stream for every leg (handshake, first leg, gap legs, retries), so a
/// fixture that answered only the first stream would leave every later leg
/// unanswered. The loop holds the connection open for as long as the requester
/// keeps it.
async fn serve_each_stream<F, Fut>(conn: Connection, serve: F)
where
    F: Fn(iroh::endpoint::SendStream, iroh::endpoint::RecvStream) -> Fut,
    Fut: std::future::Future<Output = Result<()>> + Send + 'static,
{
    while let Ok((send, recv)) = conn.accept_bi().await {
        let served = serve(send, recv);
        tokio::spawn(async move {
            // A stream the fixture fails to serve surfaces to the node as a
            // leg that never answers; name it in the captured log so a fixture
            // fault on a later stream is not misread as a node-side stall.
            if let Err(e) = served.await {
                tracing::warn!(error = %e, "fixture: a stream on a pooled connection failed");
            }
        });
    }
}

/// Spawn A's accept loop: the real `ClientHandler` on every connection. It
/// answers B's voucher-less discovery opens and its paid pulls alike.
fn spawn_a_server(
    ep: iroh::Endpoint,
    client_handler: Arc<decdn_node::handlers::client::ClientHandler>,
) -> tokio::task::JoinHandle<()> {
    use iroh::protocol::ProtocolHandler;
    tokio::spawn(async move {
        while let Some(incoming) = ep.accept().await {
            let Ok(connecting) = incoming.accept() else {
                continue;
            };
            let Ok(conn) = connecting.await else { continue };
            let handler = Arc::clone(&client_handler);
            tokio::spawn(async move {
                let _ = decdn_node::handlers::client::ClientProtocol::new(handler)
                    .accept(conn)
                    .await;
            });
        }
    })
}

/// Build B's `NodeOrigin` with stubbed discovery (`providers` for `hash` via the
/// origin directory), a fixed-pool opener, and real reputation/metrics handles.
/// The node pays whichever operator address a peer's signed answer recovers to.
/// Tests vary `providers` to drive the discovery / open / pull branches.
///
/// Returns the origin, its `CacheEngine` (so a test can read pulled bytes back
/// from the store after a pull reports [`Pulled::Filled`]), and the [`StubOpener`]'s `recorded`
/// log so a test can assert what voucher progress was persisted (#852).
#[allow(clippy::too_many_arguments)]
async fn provisioned_origin(
    ep_b: &iroh::Endpoint,
    b_dht: DhtNodeId,
    hash: Hash,
    pool_id: B256,
    buyer_signer: &Arc<PrivateKeySigner>,
    local_rep: &Arc<LocalReputation>,
    metrics: &Arc<Metrics>,
    providers: Vec<DhtNodeId>,
) -> (
    NodeOrigin,
    CacheEngine,
    Arc<Mutex<Vec<ProgressEntry>>>,
    tempfile::TempDir,
) {
    provisioned_origin_with_deadlines(
        ep_b,
        b_dht,
        hash,
        pool_id,
        buyer_signer,
        local_rep,
        metrics,
        providers,
        DEFAULT_TEST_PULL_DEADLINES,
        0,
    )
    .await
}

/// The `(pull_timeout, stall_timeout)` every test that does not care about the deadline gate
/// runs with.
///
/// These bounds exist to stop a wedged fixture from hanging, not to be measured against: no
/// test that uses them asserts on either one firing. So they are sized to be UNREACHABLE by a
/// pull that is making honest progress, however slowly, and 20s was not — a fixture that costs
/// 1.3s uncontended has been seen taking 21.4s and ending on the stall bound, both on the
/// coverage-instrumented four-core CI runner and in an ordinary local whole-package run. The
/// real backstop for a genuine wedge is the `.config/nextest.toml` per-test cap (180s for this
/// package), which these stay clear of at a minute apiece.
///
/// Tests that ASSERT on the deadline gate pass their own budgets and must not use these — two
/// of them feed the same values to `selection::outer_pull_deadline` and check what it derives,
/// so widening these would put the config and that derivation out of step.
const DEFAULT_TEST_PULL_DEADLINES: (Duration, Duration) =
    (Duration::from_mins(1), Duration::from_mins(1));

/// Like [`provisioned_origin`], but the caller picks the node-origin
/// deadline budgets.
///
/// The interesting value is a ZERO one. `NodeOriginConfig::deadlines()` refuses it and marks
/// the error `LocalPullFault`, because a zero window makes the throughput floor unsatisfiable
/// and would abandon every upstream on the first poll of every read (#1797).
///
/// It is the one local fault a test can induce at OPEN time, which is what makes it the only
/// handle a WIRE-level test has on the #1560 path: the fault has to land before the
/// `StreamResponse` is signed, or the serve handler has no refusal code left to pick. (A
/// `BadSignature` voucher rejection also yields `Cause::OurFault` and needs no forged signer,
/// but it arrives mid-stream — see
/// `node_origin_an_unverifiable_voucher_is_a_local_fault_not_a_payment_one`.) The PAID pull
/// never reaches the wire under a zero budget; a live open still may, if the caller wired
/// one.
#[allow(clippy::too_many_arguments)]
async fn provisioned_origin_with_deadlines(
    ep_b: &iroh::Endpoint,
    b_dht: DhtNodeId,
    hash: Hash,
    pool_id: B256,
    buyer_signer: &Arc<PrivateKeySigner>,
    local_rep: &Arc<LocalReputation>,
    metrics: &Arc<Metrics>,
    providers: Vec<DhtNodeId>,
    (pull_timeout, stall_timeout): (Duration, Duration),
    max_blob_size_bytes: u64,
) -> (
    NodeOrigin,
    CacheEngine,
    Arc<Mutex<Vec<ProgressEntry>>>,
    tempfile::TempDir,
) {
    let (buyer, recorded) = stub_opener(pool_id, buyer_signer);
    let (origin, engine, engine_tmp) = build_origin_with_timeout(
        ep_b,
        b_dht,
        hash,
        buyer,
        local_rep,
        metrics,
        providers,
        pull_timeout,
        stall_timeout,
        max_blob_size_bytes,
    )
    .await;
    (origin, engine, recorded, engine_tmp)
}

/// A [`StubOpener`] on the fixed `pool_id` signing as `signer`, plus its
/// `recorded` voucher-progress log.
fn stub_opener(
    pool_id: B256,
    signer: &Arc<PrivateKeySigner>,
) -> (Arc<dyn PoolOpener>, Arc<Mutex<Vec<ProgressEntry>>>) {
    let recorded: Arc<Mutex<Vec<ProgressEntry>>> = Arc::new(Mutex::new(Vec::new()));
    let buyer = Arc::new(StubOpener {
        pool_id,
        deposit: U256::from(DEPOSIT_MICRO_USDC),
        signer: Arc::clone(signer),
        voucher_domain: voucher_dom(),
        recorded: Arc::clone(&recorded),
    }) as Arc<dyn PoolOpener>;
    (buyer, recorded)
}

/// Like [`provisioned_origin`], but the buyer enforces a `max_blob_size_bytes`
/// ceiling — drives the production pull leg against the buyer-side gate
/// (#840).
#[allow(clippy::too_many_arguments)]
async fn provisioned_origin_with_ceiling(
    ep_b: &iroh::Endpoint,
    b_dht: DhtNodeId,
    hash: Hash,
    pool_id: B256,
    buyer_signer: &Arc<PrivateKeySigner>,
    local_rep: &Arc<LocalReputation>,
    metrics: &Arc<Metrics>,
    providers: Vec<DhtNodeId>,
    max_blob_size_bytes: u64,
) -> (NodeOrigin, CacheEngine, tempfile::TempDir) {
    let recorded: Arc<Mutex<Vec<ProgressEntry>>> = Arc::new(Mutex::new(Vec::new()));
    let buyer = Arc::new(StubOpener {
        pool_id,
        deposit: U256::from(DEPOSIT_MICRO_USDC),
        signer: Arc::clone(buyer_signer),
        voucher_domain: voucher_dom(),
        recorded,
    }) as Arc<dyn PoolOpener>;
    build_origin_with_timeout(
        ep_b,
        b_dht,
        hash,
        buyer,
        local_rep,
        metrics,
        providers,
        Duration::from_secs(20),
        Duration::from_secs(20),
        max_blob_size_bytes,
    )
    .await
}

/// Provision a `NodeOrigin` with stubbed discovery/reputation around a
/// caller-supplied buyer `PoolOpener`, so a test can inject any opener
/// (recording, failing, …) without re-wiring the deps.
#[allow(clippy::too_many_arguments, clippy::expect_used)]
async fn build_origin(
    ep_b: &iroh::Endpoint,
    b_dht: DhtNodeId,
    hash: Hash,
    buyer: Arc<dyn PoolOpener>,
    local_rep: &Arc<LocalReputation>,
    metrics: &Arc<Metrics>,
    providers: Vec<DhtNodeId>,
) -> (NodeOrigin, CacheEngine, tempfile::TempDir) {
    build_origin_with_timeout(
        ep_b,
        b_dht,
        hash,
        buyer,
        local_rep,
        metrics,
        providers,
        DEFAULT_TEST_PULL_DEADLINES.0,
        DEFAULT_TEST_PULL_DEADLINES.1,
        0,
    )
    .await
}

/// [`build_origin`] with an explicit per-candidate `pull_timeout`, so a test can
/// drive a *short* deadline and exercise the stall-then-fallthrough path (#859)
/// without a 20-second wait.
#[allow(clippy::too_many_arguments, clippy::expect_used)]
async fn build_origin_with_timeout(
    ep_b: &iroh::Endpoint,
    b_dht: DhtNodeId,
    hash: Hash,
    buyer: Arc<dyn PoolOpener>,
    local_rep: &Arc<LocalReputation>,
    metrics: &Arc<Metrics>,
    providers: Vec<DhtNodeId>,
    pull_timeout: Duration,
    stall_timeout: Duration,
    max_blob_size_bytes: u64,
) -> (NodeOrigin, CacheEngine, tempfile::TempDir) {
    build_origin_with_negative_cache(
        ep_b,
        b_dht,
        hash,
        buyer,
        local_rep,
        metrics,
        providers,
        pull_timeout,
        stall_timeout,
        max_blob_size_bytes,
        NegativeCandidateCache::new(),
    )
    .await
}

/// [`build_origin_with_timeout`] with the negative cache injected, so a test can pick its
/// CACHE-WIDE TTL.
///
/// That knob is what makes the refusal-TTL split observable at all. The cache anchors expiry
/// on `Instant`, so `tokio::time` cannot fast-forward it, and the production values (5 min
/// cache-wide vs 30 s `REFUSAL_SUPPRESSION_TTL`) are far too long to wait out. Shrinking the
/// cache-wide TTL below `REFUSAL_SUPPRESSION_TTL` INVERTS their order, which is exactly what
/// a test wants: the two arms then have visibly different lifetimes in opposite directions,
/// and no single implementation can satisfy both assertions by accident.
#[allow(clippy::too_many_arguments, clippy::expect_used)]
async fn build_origin_with_negative_cache(
    ep_b: &iroh::Endpoint,
    b_dht: DhtNodeId,
    hash: Hash,
    buyer: Arc<dyn PoolOpener>,
    local_rep: &Arc<LocalReputation>,
    metrics: &Arc<Metrics>,
    providers: Vec<DhtNodeId>,
    pull_timeout: Duration,
    stall_timeout: Duration,
    max_blob_size_bytes: u64,
    negative_cache: NegativeCandidateCache,
) -> (NodeOrigin, CacheEngine, tempfile::TempDir) {
    build_origin_with_discovery_caches(
        ep_b,
        b_dht,
        hash,
        buyer,
        local_rep,
        metrics,
        providers,
        pull_timeout,
        stall_timeout,
        max_blob_size_bytes,
        negative_cache,
        CandidateCache::new(),
        // The directory is keyed under `NO_NAMESPACE`, matching the hash-only
        // pull leg [`pull`] runs.
        U256::ZERO,
    )
    .await
}

/// [`build_origin_with_timeout`] with BOTH candidate caches injected, so a test can pick each
/// TTL independently.
///
/// The positive cache anchors expiry on `Instant` like its negative twin, so `tokio::time`
/// cannot fast-forward it and 30s per assertion is not a test suite. Injecting the two
/// separately is also what makes their INTERACTION observable: a positive entry that
/// outlives a negative one is how a peer becomes selectable again without a re-open.
#[allow(clippy::too_many_arguments, clippy::expect_used)]
async fn build_origin_with_discovery_caches(
    ep_b: &iroh::Endpoint,
    b_dht: DhtNodeId,
    _hash: Hash,
    buyer: Arc<dyn PoolOpener>,
    local_rep: &Arc<LocalReputation>,
    metrics: &Arc<Metrics>,
    providers: Vec<DhtNodeId>,
    pull_timeout: Duration,
    stall_timeout: Duration,
    max_blob_size_bytes: u64,
    negative_cache: NegativeCandidateCache,
    candidate_cache: CandidateCache,
    // Namespace the directory keys the provider set under. Hash-only callers
    // pass `U256::ZERO` ([`pull`] looks the directory up under `NO_NAMESPACE`);
    // a namespace-aware progressive test passes a non-zero id
    // so a lookup under `NO_NAMESPACE` resolves nothing (proving the request's
    // namespace actually threads through `discover`).
    directory_namespace: U256,
) -> (NodeOrigin, CacheEngine, tempfile::TempDir) {
    build_origin_with_discovery(
        ep_b,
        b_dht,
        buyer,
        local_rep,
        metrics,
        FixtureDiscovery::directory_only(providers, directory_namespace),
        pull_timeout,
        stall_timeout,
        max_blob_size_bytes,
        negative_cache,
        candidate_cache,
    )
    .await
}

/// The discovery state a fixture `NodeOrigin` sees: its participating set, what the
/// origin directory answers per namespace, and the DHT peers that seed its
/// routing table.
struct FixtureDiscovery {
    /// Participating operators. A candidate-cache HIT re-checks `is_active` and
    /// `find_providers` drops a non-participating holder, so every provider a test
    /// expects to be pulled from belongs here.
    participants: HashSet<DhtNodeId>,
    /// The `NodeId` each participating operator address claims, for a test whose
    /// requester is a node.
    operators: HashMap<Address, DhtNodeId>,
    /// The origin directory's answer per namespace.
    directory: HashMap<U256, Vec<DhtNodeId>>,
    /// DHT servers to seed the routing table with, as `(id, socket)`. The
    /// builder primes the endpoint's address cache for each one, so the lookup
    /// can dial it by id, and adds each to the participating operators: the lookup
    /// seeds only from participating routing peers.
    dht_peers: Vec<(iroh::PublicKey, std::net::SocketAddr)>,
    /// The records peers published to this node itself.
    own_records: Arc<Mutex<RecordStore>>,
    /// `NodeOriginConfig::open_fanout`: how many peers one discovery round may
    /// open.
    open_fanout: usize,
    /// `NodeOriginConfig::max_rate_per_mb`: the absolute per-MB ceiling, `0`
    /// for none.
    max_rate_per_mb: u64,
    /// The node's attestation store, for a test that reads it. `None` takes the
    /// self-signing fixture.
    attestations: Option<Arc<decdn_node::attestations::Attestations>>,
}

impl FixtureDiscovery {
    /// Directory-only discovery: `providers` are participating operators, the routing
    /// table is empty so `find_providers` returns nothing, and the directory
    /// answers `providers` under `namespace`.
    fn directory_only(providers: Vec<DhtNodeId>, namespace: U256) -> Self {
        Self {
            participants: providers.iter().copied().collect(),
            operators: HashMap::new(),
            directory: HashMap::from([(namespace, providers)]),
            dht_peers: Vec::new(),
            own_records: empty_record_store(),
            open_fanout: 5,
            max_rate_per_mb: 0,
            attestations: None,
        }
    }
}

/// Provision a `NodeOrigin` around an explicit [`FixtureDiscovery`], so a test can
/// give the DHT and the origin directory different answers.
#[allow(clippy::too_many_arguments, clippy::expect_used)]
async fn build_origin_with_discovery(
    ep_b: &iroh::Endpoint,
    b_dht: DhtNodeId,
    buyer: Arc<dyn PoolOpener>,
    local_rep: &Arc<LocalReputation>,
    metrics: &Arc<Metrics>,
    discovery: FixtureDiscovery,
    pull_timeout: Duration,
    stall_timeout: Duration,
    max_blob_size_bytes: u64,
    negative_cache: NegativeCandidateCache,
    candidate_cache: CandidateCache,
) -> (NodeOrigin, CacheEngine, tempfile::TempDir) {
    let FixtureDiscovery {
        mut participants,
        operators,
        directory,
        dht_peers,
        own_records,
        open_fanout,
        max_rate_per_mb,
        attestations,
    } = discovery;
    let mut routing = RoutingTable::new(b_dht);
    for (peer_id, peer_addr) in dht_peers {
        let peer = DhtNodeId::from_bytes(*peer_id.as_bytes());
        participants.insert(peer);
        decdn_node::dht::client::find_node(
            &support::dht_conns(ep_b),
            EndpointAddr::new(peer_id).with_ip_addr(peer_addr),
            peer,
            b_dht,
        )
        .await
        .expect("prime the fixture's address cache for a DHT peer");
        routing.insert(peer);
    }

    let (engine, engine_tmp) = throwaway_engine()
        .await
        .expect("throwaway engine for the node-origin fixture");
    let origin = NodeOrigin::new();
    origin.provision(NodeOriginDeps {
        endpoint: ep_b.clone(),
        connections: decdn_client::Connections::with_options(
            ep_b.clone(),
            decdn_protocol::ALPN_CLIENT,
            Some(tokio::runtime::Handle::current()),
            None,
        ),
        dht_connections: decdn_client::Connections::with_options(
            ep_b.clone(),
            decdn_protocol::ALPN_DHT,
            Some(tokio::runtime::Handle::current()),
            None,
        ),
        routing_table: Arc::new(Mutex::new(routing)),
        record_store: own_records,
        participating_set: Arc::new(
            ConfigParticipatingSet::new(participants).with_operators(operators),
        ) as Arc<dyn ParticipatingSet>,
        attestations: attestations.unwrap_or_else(test_support::self_signing),
        origin_directory: Arc::new(StaticOriginDirectory::new(directory))
            as Arc<dyn OriginDirectory>,
        buyer,
        buyer_pool: buyer_pool(),
        self_id: b_dht,
        stream_domain: stream_domain(),
        bind_domain: binding_dom(),
        local_rep: Arc::clone(local_rep),
        negative_cache,
        candidate_cache,
        metrics: Arc::clone(metrics),
        registry_regions: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
        config: NodeOriginConfig {
            open_fanout,
            // Taken verbatim from the caller. Two fixtures feed the same budgets to
            // `selection::outer_pull_deadline` and assert on what it derives, so a
            // margin applied behind the caller's back would put the config and that
            // derivation out of step. Callers that want a generous bound ask for it
            // by name — see [`DEFAULT_TEST_PULL_DEADLINES`].
            pull_timeout,
            stall_window: stall_timeout,
            min_throughput_bps: 0,
            max_blob_size_bytes,
            max_rate_per_mb,
            // Short, so a post-recovery settle wait cannot dominate a test's wall
            // clock. The fixtures accept the re-open immediately, so the window is
            // only ever spent when a test deliberately withholds settlement.
            upstream_pool_refresh: Duration::from_millis(50),
            lookup: decdn_node::dht::LookupConfig::default(),
            serve_economics: std::sync::Arc::new(decdn_node::serve_economics::OffPolicy),
            operator_shares: decdn_node::fee_shares::OperatorShares::new(6000),
            frequency_estimator: None,
            sell_rate_base: 0,
            // A budget far larger than any test's buy cost, so these fixtures warm
            // freely and the ADR 041 gate never changes their behaviour.
            warming: std::sync::Arc::new(decdn_node::warming_allowance::WarmingAllowance::new(
                1_000_000_000,
                0,
            )),
        },
        ledgers: Arc::new(decdn_node::buyer_ledgers::BuyerLedgers::default()),
        wedged_providers: Arc::new(std::sync::Mutex::new(std::collections::HashMap::new())),
        engine: engine.clone(),
    });
    (origin, engine, engine_tmp)
}

/// [`build_origin_with_timeout`] with a DETERMINISTIC ranked order, by pre-seeding
/// the positive candidate cache so the pull takes the cached-candidates path instead of
/// live probing.
///
/// The live open measures a real localhost RTT, and RTT is a MULTIPLICATIVE term in
/// the selection score (`rate_per_mb × rtt_ms × 1/rep²`, `selection::compute_score`):
/// on a loaded CI runner one candidate's open RTT can inflate past another's and flip
/// their relative order. A test that needs a SPECIFIC order — cheap stallers strictly
/// ahead of a pricier honest fallback — is otherwise racy (a staller ranked BEHIND the
/// honest node is never tried, so its per-candidate timeout never fires). Seeding every
/// provider at the SAME `rtt_ms` collapses the RTT factor to a shared constant, so with
/// the OTHER two score terms also uniform here — every candidate is at the cold-start
/// neutral reputation (no delivery has scored anyone yet), and `1/rep²` is therefore the
/// same for all — the score reduces to `rate_per_mb` alone and the order is
/// load-independent. Equal-rate candidates (the stallers) still tie, and the ranker's geo
/// / RNG tie-break decides their MUTUAL order, but a distinctly pricier fallback lands in
/// its own higher-score group and stays strictly last regardless. The real pool-open +
/// stream fallthrough these tests exercise is untouched — only open+rank is bypassed.
///
/// `ranked` lists `(provider, quoted rate)`. On a cache hit `cached_candidates` does NOT
/// re-open: it rebuilds reputation and region fresh but reuses the cached
/// `(rate_per_mb, rtt_ms)`, then re-runs `rank_candidates` — so the seeded rate + fixed
/// RTT are what feed the score. The slice order is only the provider set (also used to
/// build the participating set the cached path re-checks); the rank is recomputed.
///
/// `operators` holds the operator address each node's earlier answer recovered to.
#[allow(clippy::too_many_arguments, clippy::expect_used)]
async fn build_origin_seeded_ranking(
    ep_b: &iroh::Endpoint,
    b_dht: DhtNodeId,
    hash: Hash,
    buyer: Arc<dyn PoolOpener>,
    local_rep: &Arc<LocalReputation>,
    metrics: &Arc<Metrics>,
    ranked: &[(DhtNodeId, u64)],
    operators: HashMap<DhtNodeId, Address>,
    pull_timeout: Duration,
    stall_timeout: Duration,
) -> (NodeOrigin, CacheEngine, tempfile::TempDir) {
    // The registered payload's size: a cached entry spans the blob only when
    // its coverage proves every block of a known size.
    let total_bytes = support::registered_size(*hash.as_bytes());
    let blocks = total_bytes.map_or(1, decdn_protocol::num_blocks);
    let candidate_cache = CandidateCache::new();
    candidate_cache.insert(
        ContentHash::from_bytes(*hash.as_bytes()),
        ranked
            .iter()
            .map(|&(node_id, rate_per_mb)| CachedCandidate {
                node_id,
                // The operator the node's earlier answer recovered to.
                operator: operators.get(&node_id).copied().unwrap_or_default(),
                rate_per_mb,
                // Identical across candidates: the ranker's RTT term must not vary,
                // or a loaded runner's live-open jitter reappears through the cache.
                rtt_ms: 1,
                // Whole-blob coverage — these fixtures serve the whole blob, so a
                // cache-hit candidate must range-plan as covering everything.
                coverage: decdn_protocol::Coverage::full(blocks),
                total_bytes_hint: total_bytes,
            })
            .collect(),
    );
    let providers = ranked.iter().map(|&(id, _)| id).collect();
    build_origin_with_discovery_caches(
        ep_b,
        b_dht,
        hash,
        buyer,
        local_rep,
        metrics,
        providers,
        pull_timeout,
        stall_timeout,
        0,
        NegativeCandidateCache::new(),
        candidate_cache,
        U256::ZERO,
    )
    .await
}

/// Build a `NodeOrigin` whose directory maps SEVERAL hashes to the same provider set, so a
/// test can pull two different blobs from one provider through one shared `deps` — and thus
/// one shared `wedged_providers` map (#1145 review). `max_blob_size_bytes` is 0 (no ceiling).
#[allow(clippy::too_many_arguments, clippy::expect_used)]
async fn build_origin_multi_hash(
    ep_b: &iroh::Endpoint,
    b_dht: DhtNodeId,
    hashes: &[Hash],
    buyer: Arc<dyn PoolOpener>,
    local_rep: &Arc<LocalReputation>,
    metrics: &Arc<Metrics>,
    providers: &[DhtNodeId],
    pull_timeout: Duration,
    stall_timeout: Duration,
) -> (NodeOrigin, CacheEngine, tempfile::TempDir) {
    let mut dir = HashMap::new();
    for _h in hashes {
        dir.insert(U256::ZERO, providers.to_vec());
    }
    let (engine, engine_tmp) = throwaway_engine()
        .await
        .expect("throwaway engine for the node-origin fixture");
    let origin = NodeOrigin::new();
    origin.provision(NodeOriginDeps {
        endpoint: ep_b.clone(),
        connections: decdn_client::Connections::with_options(
            ep_b.clone(),
            decdn_protocol::ALPN_CLIENT,
            Some(tokio::runtime::Handle::current()),
            None,
        ),
        dht_connections: decdn_client::Connections::with_options(
            ep_b.clone(),
            decdn_protocol::ALPN_DHT,
            Some(tokio::runtime::Handle::current()),
            None,
        ),
        routing_table: Arc::new(Mutex::new(RoutingTable::new(b_dht))),
        record_store: empty_record_store(),
        // Providers are participating operators, matching production (a candidate-cache HIT
        // re-checks `is_active`, so an empty set would make every cached provider
        // un-servable on a hit). `find_providers` still returns empty for them —
        // no routing entries — so fetch #1 resolves via the directory as before.
        participating_set: Arc::new(ConfigParticipatingSet::new(
            providers.iter().copied().collect(),
        )) as Arc<dyn ParticipatingSet>,
        attestations: test_support::self_signing(),
        origin_directory: Arc::new(StaticOriginDirectory::new(dir)) as Arc<dyn OriginDirectory>,
        buyer,
        buyer_pool: buyer_pool(),
        self_id: b_dht,
        stream_domain: stream_domain(),
        bind_domain: binding_dom(),
        local_rep: Arc::clone(local_rep),
        negative_cache: NegativeCandidateCache::new(),
        candidate_cache: CandidateCache::new(),
        metrics: Arc::clone(metrics),
        registry_regions: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
        config: NodeOriginConfig {
            open_fanout: 5,
            pull_timeout,
            stall_window: stall_timeout,
            min_throughput_bps: 0,
            max_blob_size_bytes: 0,
            max_rate_per_mb: 0,
            // Short, so a post-recovery settle wait cannot dominate a test's wall
            // clock. The fixtures accept the re-open immediately, so the window is
            // only ever spent when a test deliberately withholds settlement.
            upstream_pool_refresh: Duration::from_millis(50),
            lookup: decdn_node::dht::LookupConfig::default(),
            serve_economics: std::sync::Arc::new(decdn_node::serve_economics::OffPolicy),
            operator_shares: decdn_node::fee_shares::OperatorShares::new(6000),
            frequency_estimator: None,
            sell_rate_base: 0,
            // A budget far larger than any test's buy cost, so these fixtures warm
            // freely and the ADR 041 gate never changes their behaviour.
            warming: std::sync::Arc::new(decdn_node::warming_allowance::WarmingAllowance::new(
                1_000_000_000,
                0,
            )),
        },
        ledgers: Arc::new(decdn_node::buyer_ledgers::BuyerLedgers::default()),
        wedged_providers: Arc::new(std::sync::Mutex::new(std::collections::HashMap::new())),
        engine: engine.clone(),
    });
    (origin, engine, engine_tmp)
}

/// Snapshot the `StubOpener`'s persisted-progress log (the #852 watermark the
/// pull path recorded via `record_progress`).
fn progress_log(recorded: &Arc<Mutex<Vec<ProgressEntry>>>) -> Result<Vec<ProgressEntry>> {
    let log = recorded
        .lock()
        .map_err(|_| anyhow::anyhow!("recorded lock poisoned"))?;
    Ok(log.clone())
}

/// Assert a `decdn_<name> <value>` counter line is present in the metrics text.
fn assert_counter(metrics: &Arc<Metrics>, name: &str, value: u64) -> Result<()> {
    let text = metrics
        .encode()
        .map_err(|e| anyhow::anyhow!("encode metrics: {e}"))?;
    let want = format!("decdn_{name} {value}");
    anyhow::ensure!(
        text.lines().any(|l| l == want),
        "expected metric line `{want}`; got:\n{text}"
    );
    Ok(())
}

/// A relay node that pulled a `blob_len`-byte blob from upstream in
/// `pull_legs` upstream opens and served it downstream records one completed
/// outbound stream, counts at least the blob in both byte directions, and times
/// each leg to its first byte once. The pull thread marks its end just after the
/// last byte lands, so this waits briefly for it.
async fn assert_relay_counted(metrics: &Arc<Metrics>, blob_len: u64, pull_legs: u64) -> Result<()> {
    let outbound_completed = "streams_completed_total{direction=\"outbound\"}";
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while counter_value(metrics, outbound_completed)? == 0 && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_counter(metrics, outbound_completed, 1)?;
    assert_counter(metrics, "streams_failed_total{direction=\"outbound\"}", 0)?;
    anyhow::ensure!(
        counter_value(metrics, "bytes_received_total")? >= blob_len,
        "the relay must count the blob it pulled"
    );
    anyhow::ensure!(
        counter_value(metrics, "bytes_served_total")? >= blob_len,
        "the relay must count the blob it served"
    );
    // The relay timed each upstream leg to its first byte, and its served miss to
    // its first frame.
    assert_counter(metrics, "node_pull_first_byte_seconds_count", pull_legs)?;
    assert_counter(metrics, "serve_first_byte_miss_seconds_count", 1)?;
    Ok(())
}

/// Read a `decdn_<name>` counter's value from the metrics scrape, or `0` if the
/// line is absent.
fn counter_value(metrics: &Arc<Metrics>, name: &str) -> Result<u64> {
    let text = metrics
        .encode()
        .map_err(|e| anyhow::anyhow!("encode metrics: {e}"))?;
    let prefix = format!("decdn_{name} ");
    let val = text
        .lines()
        .find_map(|l| l.strip_prefix(&prefix))
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(0);
    Ok(val)
}

/// A fresh, empty destination cache for a `NodeOrigin`'s node-to-node pull to
/// stream into (#1682): `NodeOriginDeps.engine` is where the pull leg
/// admits each gap via `admit_bao_stream`, so every fixture that provisions an
/// origin needs one, whether or not the fixture reads its contents back.
///
/// Returns the `TempDir` guard alongside the engine: the builders below thread it
/// through to their own caller, which binds it for the life of the test so its drop
/// reclaims the backing directory.
async fn throwaway_engine() -> Result<(CacheEngine, tempfile::TempDir)> {
    let dir = tempfile::tempdir()?;
    let engine = CacheEngine::open(dir.path(), vec![], 16).await?;
    Ok((engine, dir))
}

/// Build a cache (no origins) pre-seeded with every payload in `payloads` as
/// whole blobs. A multi-blob sibling of `support::cache_with_blob`, used where
/// a node must hold more than one blob.
async fn cache_with_blobs(payloads: &[&[u8]]) -> Result<(CacheEngine, tempfile::TempDir)> {
    let cache_dir = tempfile::tempdir()?;
    let cache = CacheEngine::open(cache_dir.path(), vec![], 16).await?;
    for payload in payloads {
        support::register_payload(payload);
        cache.insert_blob(payload.to_vec()).await?;
    }
    Ok((cache, cache_dir))
}

/// Build a cache whose local store is EMPTY but whose filesystem origin holds
/// `payload` as `decdn origin index` publishes it, wired with an
/// `Arc<CacheMetrics>` so a caller can assert `pull_through_bytes`, the origin
/// egress the node spent. Both temp dirs are returned so the
/// caller keeps the origin alive across a pull. Used by the #1117 chained-pull
/// test: the upstream must REACTIVELY pull its own origin (authorized by the
/// requester's ADR 005 binding) to serve, since nothing is pre-warmed.
async fn cache_with_fs_origin_only(
    payload: &[u8],
) -> Result<(
    CacheEngine,
    Hash,
    Arc<CacheMetrics>,
    tempfile::TempDir,
    tempfile::TempDir,
)> {
    let origin_dir = tempfile::tempdir()?;
    let hash = support::seed_origin_object(origin_dir.path(), payload)?;

    let cache_dir = tempfile::tempdir()?;
    let origin = Arc::new(FilesystemOrigin::new(origin_dir.path()).await?);
    let metrics = Arc::new(CacheMetrics::default());
    let cache = CacheEngine::open_full(
        cache_dir.path(),
        vec![decdn_cache::test_util::root(origin)],
        16,
        PinnedHashes::empty(),
        RetryPolicy::default(),
        CircuitBreakerPolicy::default(),
        Some(Arc::clone(&metrics)),
        Duration::ZERO,
    )
    .await?;
    anyhow::ensure!(!cache.has(hash).await?, "upstream store must start empty");
    Ok((cache, hash, metrics, origin_dir, cache_dir))
}

/// #1117: node→node CHAINED reactive pull-through. Node B pulls a blob from
/// upstream A via its `NodeOrigin`; A does NOT hold the blob in its store — only
/// in its own filesystem origin — so A can serve only by REACTIVELY pulling its
/// origin, which A's admission allows solely because B now attaches
/// an ADR 005 client identity binding (over B's OWN node id, signed with the
/// lane's buyer key). B receiving the bytes, and A reading the blob and its
/// outboard from its origin once, proves the binding propagated across the hop
/// and authorized the chained pull. Without the binding, A's admission refuses
/// the stream.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::expect_used, clippy::too_many_lines)] // test setup; failures should panic loudly
async fn node_origin_pull_chains_reactive_origin_via_client_binding() -> Result<()> {
    let payload = vec![0x9Eu8; PAYLOAD_LEN];
    let hash = support::register_payload(&payload);

    // --- Node A (upstream): blob ONLY in its fs origin; store starts empty. ----
    let (cache_a, hash_a, cache_a_metrics, _origin_tmp_a, _cache_tmp_a) =
        cache_with_fs_origin_only(&payload).await?;
    anyhow::ensure!(hash_a == hash, "fixture hash mismatch");
    let a_sk = fresh_key();
    let a_id = a_sk.public();
    let a_eth = Arc::new(PrivateKeySigner::random());
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let pool_id = B256::repeat_byte(0xB1);
    let store_a = Arc::new(MemoryPoolStateStore::new());
    store_a.record(&LaneState::hydrate(
        pool_id,
        b_buyer.address(),
        a_eth.address(),
        U256::from(DEPOSIT_MICRO_USDC),
        u64::MAX,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    ))?;
    let metrics_a = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics_a);
    let domains = HandlerDomains {
        stream_dom: stream_domain(),
        voucher: voucher_dom(),
        binding: binding_dom(),
    };
    // A reactively serves its OWN origin on a miss (#1116) — the chained pull B
    // triggers. Admission still gates it on B proving lane ownership.
    let handler_a = build_handler_full_configured(
        a_id,
        &a_eth,
        &metrics_a,
        limiter,
        cache_a,
        store_a as Arc<dyn PoolStateStore>,
        RATE,
        &domains,
        16,
        |_| {},
    )?;
    let (ep_a, addr_a) = local_endpoint(a_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let task_a = spawn_a_server(ep_a.clone(), handler_a);

    // --- Node B: dial-only endpoint hosting the NodeOrigin (now sends a binding).
    let b_sk = fresh_key();
    let b_id = b_sk.public();
    let (ep_b, _addr_b) = local_endpoint(b_sk, vec![]).await?;
    learn_addr(&ep_b, EndpointAddr::new(a_id).with_ip_addr(addr_a)).await?;

    let local_rep = Arc::new(LocalReputation::new(LocalReputationConfig::default())?);
    let b_metrics = Arc::new(Metrics::new());
    let providers = vec![DhtNodeId::from_bytes(*a_id.as_bytes())];
    let (origin, engine, _recorded, _engine_tmp) = provisioned_origin(
        &ep_b,
        DhtNodeId::from_bytes(*b_id.as_bytes()),
        hash,
        pool_id,
        &b_buyer,
        &local_rep,
        &b_metrics,
        providers,
    )
    .await;

    // Discover → open (with binding) → A serves from its own origin. A held
    // nothing in-store, so a successful pull is proof of the chained reactive
    // fill.
    let fetched = pull(&origin, hash)
        .await
        .map_err(|e| anyhow::anyhow!("node-origin chained fetch failed: {e}"))?;
    anyhow::ensure!(
        matches!(fetched, Pulled::Filled),
        "node-origin did not admit the blob; the chained reactive pull did not fire"
    );
    let bytes = support::fetch_blob(&engine, hash).await?;
    anyhow::ensure!(
        bytes.as_ref() == payload.as_slice(),
        "chained-pull bytes mismatch"
    );
    anyhow::ensure!(
        cache_a_metrics.pull_through_bytes.get() == support::own_origin_egress(&payload)?,
        "upstream A must read the blob and its outboard from its origin once, got {} bytes",
        cache_a_metrics.pull_through_bytes.get()
    );
    shutdown([task_a], [&ep_b, &ep_a]).await?;
    Ok(())
}

/// Headline #831 test: a provisioned `NodeOrigin` fills a miss by paid-pulling
/// from an upstream node and records the delivery into the reputation feeds.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::expect_used, clippy::too_many_lines)] // test setup; failures should panic loudly
async fn node_origin_pull_fills_and_records_reputation() -> Result<()> {
    let spans = support::capture_spans();
    let payload = vec![0xABu8; PAYLOAD_LEN];
    let hash = support::register_payload(&payload);
    let total_bytes = u64::try_from(PAYLOAD_LEN).unwrap_or(u64::MAX);

    // --- Node A: holds the blob; serves the client protocol. -----
    let (cache_a, hash_a, _tmp_a) = cache_with_blob(&payload).await?;
    anyhow::ensure!(hash_a == hash, "fixture hash mismatch");
    let a_sk = fresh_key();
    let a_id = a_sk.public();
    let a_eth = Arc::new(PrivateKeySigner::random());
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let pool_id = B256::repeat_byte(0xA1);
    let store_a = Arc::new(MemoryPoolStateStore::new());
    store_a.record(&LaneState::hydrate(
        pool_id,
        b_buyer.address(),
        a_eth.address(),
        U256::from(DEPOSIT_MICRO_USDC),
        u64::MAX,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    ))?;
    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);
    let domains = HandlerDomains {
        stream_dom: stream_domain(),
        voucher: voucher_dom(),
        binding: binding_dom(),
    };
    let handler_a = build_handler_full(
        a_id,
        &a_eth,
        &metrics,
        limiter,
        cache_a,
        store_a as Arc<dyn PoolStateStore>,
        RATE,
        &domains,
        16,
    )?;
    let (ep_a, addr_a) = local_endpoint(a_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let task_a = spawn_a_server(ep_a.clone(), handler_a);

    // --- Node B: dial-only endpoint hosting the NodeOrigin. -------------------
    let b_sk = fresh_key();
    let b_id = b_sk.public();
    let (ep_b, _addr_b) = local_endpoint(b_sk, vec![]).await?;
    // Prime B's iroh address cache with A's address via one explicit-addr dial,
    // so the orchestration's `EndpointAddr::new(a_id)` (no addr) resolves — the
    // same priming the DHT integration tests rely on for NodeId-only dialing.
    learn_addr(&ep_b, EndpointAddr::new(a_id).with_ip_addr(addr_a)).await?;

    let local_rep = Arc::new(LocalReputation::new(LocalReputationConfig::default())?);
    let b_metrics = Arc::new(Metrics::new());
    let providers = vec![DhtNodeId::from_bytes(*a_id.as_bytes())];
    let (origin, engine, recorded, _engine_tmp) = provisioned_origin(
        &ep_b,
        DhtNodeId::from_bytes(*b_id.as_bytes()),
        hash,
        pool_id,
        &b_buyer,
        &local_rep,
        &b_metrics,
        providers,
    )
    .await;

    // --- The orchestration: discover → open → rank → open → pull. ------------
    let fetched = pull(&origin, hash)
        .await
        .map_err(|e| anyhow::anyhow!("node-origin fetch failed: {e}"))?;
    anyhow::ensure!(
        matches!(fetched, Pulled::Filled),
        "node-origin did not admit the blob; expected the pull to deliver it"
    );
    let bytes = support::fetch_blob(&engine, hash).await?;
    anyhow::ensure!(
        bytes.as_ref() == payload.as_slice(),
        "pulled bytes mismatch"
    );

    // A's local score rose above the 0.5 neutral after a clean delivery.
    anyhow::ensure!(
        local_rep.score(a_eth.address()) > 0.5,
        "local score should rise after a clean delivery, got {}",
        local_rep.score(a_eth.address())
    );
    // Observability: the success + attempt counters moved.
    assert_counter(&b_metrics, "node_pull_attempts_total", 1)?;
    assert_counter(&b_metrics, "node_pull_success_total", 1)?;
    // One discovery round, and one pull leg: the handshake adopts A's
    // whole-blob discovery stream and the drive adopts the handshake's pull, so
    // the open, the handshake and the leg record once between them.
    assert_counter(&b_metrics, "open_collection_latency_seconds_count", 1)?;
    assert_counter(&b_metrics, "node_pull_first_byte_seconds_count", 1)?;

    // #852: the buyer persisted the lane's voucher watermark after the pull.
    // Under ADR 038 the pull meters WIRE bytes (the bao stream: content +
    // interleaved proof), so the closing watermark carries the bao-encoded
    // size and the cumulative amount rounded up per the rate.
    let expected_wire =
        decdn_cache::range_pull::bao_encoded_size(total_bytes, &bao_tree::ChunkRanges::all());
    let expected_amount = U256::from(expected_wire)
        .saturating_mul(U256::from(RATE))
        .div_ceil(U256::from(MB_BYTES));
    anyhow::ensure!(
        progress_log(&recorded)?
            == vec![(a_eth.address(), U256::from(expected_wire), expected_amount)],
        "expected one persisted progress entry with the final voucher totals, got {:?}",
        progress_log(&recorded)?
    );

    shutdown([task_a], [&ep_b, &ep_a]).await?;

    // The pull runs on its own thread and runtime; its spans must still nest
    // under the serve miss: serve_miss_pull ⊃ upstream_stream. The only stream
    // is the discovery open, under serve_miss_pull with its range; the pull
    // adopts it, so no `open_progressive_pull` opens another.
    let key = hash.to_string();
    let pulls = spans.matching("upstream_stream", "hash", &key);
    anyhow::ensure!(
        pulls.iter().any(|s| s.parent == Some("serve_miss_pull")
            && s.fields.get("outcome").map(String::as_str) == Some("filled")),
        "upstream_stream: {pulls:?}"
    );
    let opens = spans.matching("discovery_open", "hash", &key);
    anyhow::ensure!(
        opens.len() == 1
            && opens.iter().all(|s| s.parent == Some("serve_miss_pull")
                && s.fields.contains_key("byte_offset")
                && s.fields.contains_key("byte_len")),
        "one discovery_open must nest under serve_miss_pull with its range: {opens:?}"
    );
    let reopened = spans.matching("open_progressive_pull", "hash", &key);
    anyhow::ensure!(
        reopened.is_empty(),
        "the pull adopts the discovery stream and opens no other: {reopened:?}"
    );
    Ok(())
}

/// A large node-to-node pull lands the blob complete and durable, driven
/// through the streaming pull leg (no whole-blob RAM buffer). #1682.
///
/// Twin of [`node_origin_pull_fills_and_records_reputation`] over an 8 MiB
/// blob, so the pull spans more than one gap-driven range.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::expect_used, clippy::too_many_lines)] // test setup; failures should panic loudly
async fn large_blob_fills_via_streaming_pull() -> Result<()> {
    const LARGE_PAYLOAD_LEN: usize = 8 * 1024 * 1024;
    let mut payload = vec![0u8; LARGE_PAYLOAD_LEN];
    let mut x: u32 = 0x9e37_79b9;
    for b in &mut payload {
        x ^= x << 13;
        x ^= x >> 17;
        x ^= x << 5;
        *b = x.to_le_bytes().first().copied().unwrap_or(0);
    }
    let hash = support::register_payload(&payload);
    let total_bytes = u64::try_from(LARGE_PAYLOAD_LEN).unwrap_or(u64::MAX);

    // --- Node A: holds the blob; serves the client protocol. -----
    let (cache_a, hash_a, _tmp_a) = cache_with_blob(&payload).await?;
    anyhow::ensure!(hash_a == hash, "fixture hash mismatch");
    let a_sk = fresh_key();
    let a_id = a_sk.public();
    let a_eth = Arc::new(PrivateKeySigner::random());
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let pool_id = B256::repeat_byte(0xA2);
    let store_a = Arc::new(MemoryPoolStateStore::new());
    store_a.record(&LaneState::hydrate(
        pool_id,
        b_buyer.address(),
        a_eth.address(),
        U256::from(DEPOSIT_MICRO_USDC),
        u64::MAX,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    ))?;
    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);
    let domains = HandlerDomains {
        stream_dom: stream_domain(),
        voucher: voucher_dom(),
        binding: binding_dom(),
    };
    let handler_a = build_handler_full(
        a_id,
        &a_eth,
        &metrics,
        limiter,
        cache_a,
        store_a as Arc<dyn PoolStateStore>,
        RATE,
        &domains,
        16,
    )?;
    let (ep_a, addr_a) = local_endpoint(a_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let task_a = spawn_a_server(ep_a.clone(), handler_a);

    // --- Node B: dial-only endpoint hosting the NodeOrigin, whose own cache is
    // the destination the streaming pull admits into. -------------------------
    let b_sk = fresh_key();
    let b_id = b_sk.public();
    let (ep_b, _addr_b) = local_endpoint(b_sk, vec![]).await?;
    learn_addr(&ep_b, EndpointAddr::new(a_id).with_ip_addr(addr_a)).await?;

    let local_rep = Arc::new(LocalReputation::new(LocalReputationConfig::default())?);
    let b_metrics = Arc::new(Metrics::new());
    let providers = vec![DhtNodeId::from_bytes(*a_id.as_bytes())];

    // Deferred-initialisation pattern (see `node_origin` module docs): the
    // `NodeOrigin` is built empty, then provisioned with node B's own cache as
    // `NodeOriginDeps.engine` — the streaming pull admits straight into it.
    let origin = NodeOrigin::new();
    let cache_dir_b = tempfile::tempdir()?;
    let engine_b = CacheEngine::open(cache_dir_b.path(), vec![], 16).await?;
    let recorded: Arc<Mutex<Vec<ProgressEntry>>> = Arc::new(Mutex::new(Vec::new()));
    let buyer = Arc::new(StubOpener {
        pool_id,
        deposit: U256::from(DEPOSIT_MICRO_USDC),
        signer: Arc::clone(&b_buyer),
        voucher_domain: voucher_dom(),
        recorded: Arc::clone(&recorded),
    }) as Arc<dyn PoolOpener>;
    let mut dir = HashMap::new();
    dir.insert(U256::ZERO, providers.clone());
    origin.provision(NodeOriginDeps {
        endpoint: ep_b.clone(),
        connections: decdn_client::Connections::with_options(
            ep_b.clone(),
            decdn_protocol::ALPN_CLIENT,
            Some(tokio::runtime::Handle::current()),
            None,
        ),
        dht_connections: decdn_client::Connections::with_options(
            ep_b.clone(),
            decdn_protocol::ALPN_DHT,
            Some(tokio::runtime::Handle::current()),
            None,
        ),
        routing_table: Arc::new(Mutex::new(RoutingTable::new(DhtNodeId::from_bytes(
            *b_id.as_bytes(),
        )))),
        record_store: empty_record_store(),
        participating_set: Arc::new(ConfigParticipatingSet::new(providers.into_iter().collect()))
            as Arc<dyn ParticipatingSet>,
        attestations: test_support::self_signing(),
        origin_directory: Arc::new(StaticOriginDirectory::new(dir)) as Arc<dyn OriginDirectory>,
        buyer,
        buyer_pool: buyer_pool(),
        self_id: DhtNodeId::from_bytes(*b_id.as_bytes()),
        stream_domain: stream_domain(),
        bind_domain: binding_dom(),
        local_rep: Arc::clone(&local_rep),
        negative_cache: NegativeCandidateCache::new(),
        candidate_cache: CandidateCache::new(),
        metrics: Arc::clone(&b_metrics),
        registry_regions: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
        config: NodeOriginConfig {
            open_fanout: 5,
            // Generous by intent, like [`DEFAULT_TEST_PULL_DEADLINES`]: a loaded
            // runner must not end a pull this fixture is not measuring.
            pull_timeout: DEFAULT_TEST_PULL_DEADLINES.0,
            stall_window: DEFAULT_TEST_PULL_DEADLINES.1,
            min_throughput_bps: 0,
            max_blob_size_bytes: 0,
            max_rate_per_mb: 0,
            upstream_pool_refresh: Duration::from_millis(50),
            lookup: decdn_node::dht::LookupConfig::default(),
            serve_economics: std::sync::Arc::new(decdn_node::serve_economics::OffPolicy),
            operator_shares: decdn_node::fee_shares::OperatorShares::new(6000),
            frequency_estimator: None,
            sell_rate_base: 0,
            // A budget far larger than any test's buy cost, so these fixtures warm
            // freely and the ADR 041 gate never changes their behaviour.
            warming: std::sync::Arc::new(decdn_node::warming_allowance::WarmingAllowance::new(
                1_000_000_000,
                0,
            )),
        },
        ledgers: Arc::new(decdn_node::buyer_ledgers::BuyerLedgers::default()),
        wedged_providers: Arc::new(std::sync::Mutex::new(std::collections::HashMap::new())),
        engine: engine_b.clone(),
    });

    // --- Fill node B's cache: discover → open → rank → open → stream. --------
    anyhow::ensure!(
        pull(&origin, hash).await? == Pulled::Filled,
        "the pull leg must fill the blob"
    );
    anyhow::ensure!(
        engine_b.has(hash).await?,
        "blob must be present after the pull"
    );
    let got = support::fetch_blob(&engine_b, hash).await?;
    anyhow::ensure!(got.len() as u64 == total_bytes, "full blob length");
    anyhow::ensure!(got.as_ref() == payload.as_slice(), "content matches");

    shutdown([task_a], [&ep_b, &ep_a]).await?;
    Ok(())
}

/// A protocol-correct but dishonest upstream over `cdn/client/v1`: signs a valid
/// response for the requested hash, then streams `served` (whose hash differs),
/// acks the closing voucher, and ends cleanly. Drives the requester to its
/// integrity check.
async fn serve_wrong_bytes(
    mut send: iroh::endpoint::SendStream,
    mut recv: iroh::endpoint::RecvStream,
    eth: &Arc<PrivateKeySigner>,
    stream_dom: &Eip712Domain,
    served: &[u8],
    rate: u64,
) -> Result<()> {
    let req_msg = {
        let frame = read_frame(&mut recv, decdn_protocol::MAX_CHUNK_FRAME)
            .await
            .map_err(|e| anyhow::anyhow!("read request: {e}"))?;
        decode_message::<ClientMessage>(&frame)
            .map_err(|e| anyhow::anyhow!("decode request: {e}"))?
            .0
    };
    let ClientMessage::StreamRequest(req) = req_msg else {
        anyhow::bail!("lying upstream: expected a StreamRequest");
    };
    let body = StreamResponseBody {
        hash: req.hash,
        ok: true,
        rate_per_mb: rate,
        timestamp_us: req.timestamp_us,
    };
    let total_bytes = u64::try_from(served.len()).unwrap_or(u64::MAX);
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
    for chunk in served.chunks(WIRE_FRAME) {
        write_frame(
            &mut send,
            &encode_message(&ClientMessage::ChunkData(ChunkData::new(chunk.to_vec())?))?,
        )
        .await
        .map_err(|e| anyhow::anyhow!("write chunk: {e}"))?;
    }
    // Read the closing voucher; acceptance is implicit (continued delivery is the
    // ack, ADR 005), so the server just proceeds to the integrity check.
    let voucher_msg = {
        let frame = read_frame(&mut recv, decdn_protocol::MAX_CHUNK_FRAME)
            .await
            .map_err(|e| anyhow::anyhow!("read voucher: {e}"))?;
        decode_message::<ClientMessage>(&frame)
            .map_err(|e| anyhow::anyhow!("decode voucher: {e}"))?
            .0
    };
    let ClientMessage::Voucher(_) = voucher_msg else {
        anyhow::bail!("expected a closing Voucher, got {voucher_msg:?}");
    };
    write_frame(&mut send, &encode_message(&ClientMessage::StreamEnd)?)
        .await
        .map_err(|e| anyhow::anyhow!("write end: {e}"))?;
    let _ = send.finish();
    let _ = send.stopped().await;
    Ok(())
}

/// Spawn A answering every open as a holder but lying on the client
/// stream (wrong bytes), for the corruption-classification test.
fn spawn_a_lying_server(
    ep: iroh::Endpoint,
    a_eth: Arc<PrivateKeySigner>,
    stream_dom: Eip712Domain,
    served: Vec<u8>,
    rate: u64,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        while let Some(incoming) = ep.accept().await {
            let Ok(connecting) = incoming.accept() else {
                continue;
            };
            let Ok(conn) = connecting.await else { continue };
            let eth = Arc::clone(&a_eth);
            let dom = stream_dom.clone();
            let served = served.clone();
            tokio::spawn(serve_each_stream(conn, move |send, recv| {
                let (eth, dom, served) = (Arc::clone(&eth), dom.clone(), served.clone());
                async move { serve_wrong_bytes(send, recv, &eth, &dom, &served, rate).await }
            }));
        }
    })
}

/// A protocol-correct upstream that serves the *right* bytes but pauses, on the
/// client stream, between its response header and the first chunk: it answers
/// B's `StreamRequest` header at once, fires `received`, then blocks on `release`
/// before streaming. B claims its fill once it reads that header, so a test that
/// waits for the claim can open a second same-hash request against B while the
/// gate is held and deterministically drive it into the `claim_fill` Attach
/// branch (#895/#305: one upstream pull, no double spend). Modelled on
/// [`serve_wrong_bytes`] but honest + gated.
async fn serve_gated_correct_bytes(
    conn: Connection,
    eth: &Arc<PrivateKeySigner>,
    stream_dom: &Eip712Domain,
    served: &[u8],
    rate: u64,
    received: &tokio::sync::Notify,
    release: &tokio::sync::Notify,
) -> Result<()> {
    // The DECOUPLED serve-miss (#1621) opens its upstream through a header
    // handshake. A discovery open of the pull leg's first span, served, is that
    // handshake: the pull leg adopts it (#2063), one bi-stream. An open the pull
    // leg does not adopt is dropped after its header (no chunk, no voucher, no
    // watermark), and the real `PeerSource` range pull follows on another
    // bi-stream of the same connection.
    //
    // So loop over the connection's bi-streams, and answer every request's header
    // at once: B needs the handshake's header to sign its response and claim its
    // fill, so gating the header would stall it before the claim. Gate ONLY the
    // chunk data of the paid pull, and signal `received` only once its first
    // voucher lands, so the test's `received` wait resolves on the real owner
    // pull and the single `release` reaches the pull that blocks on it. A dropped
    // open records no watermark, so `upstream.len() == 1` (single SPEND) holds.
    loop {
        // No further stream on this connection (the buyer finished on the handshake
        // alone, or the pooled connection closed) surfaces as an `accept_bi` error —
        // nothing left to serve here.
        let Ok((mut send, mut recv)) = conn.accept_bi().await else {
            return Ok(());
        };
        let req = read_open(&mut recv).await?;
        let body = StreamResponseBody {
            hash: req.hash,
            ok: true,
            rate_per_mb: rate,
            timestamp_us: req.timestamp_us,
        };
        let operator_sig = StreamSigData::from_response_body(&body)
            .sign(eth.as_ref(), stream_dom)
            .map_err(|e| anyhow::anyhow!("operator sign: {e}"))?
            .as_bytes()
            .to_vec();
        let resp = StreamResponse { body, operator_sig };
        let resp_ext = support::proven_ext(&resp, u64::try_from(served.len()).unwrap_or(u64::MAX));
        write_frame(&mut send, &encode_stream_response(&resp, Some(&resp_ext))?)
            .await
            .map_err(|e| anyhow::anyhow!("write response: {e}"))?;
        // The buyer either drops an open it does not adopt, or pays its first
        // voucher on the stream it pulls on. A sub-interval blob takes exactly
        // one voucher, which is also the closing one. Fail fast on any other
        // frame so a future protocol drift surfaces here, not as an opaque
        // buyer-side stall.
        let Ok(frame) = read_frame(&mut recv, decdn_protocol::MAX_CHUNK_FRAME).await else {
            let _ = send.finish();
            continue;
        };
        let voucher_msg = decode_message::<ClientMessage>(&frame)
            .map_err(|e| anyhow::anyhow!("decode voucher: {e}"))?
            .0;
        let ClientMessage::Voucher(_) = voucher_msg else {
            anyhow::bail!("gated upstream: expected a Voucher, got {voucher_msg:?}");
        };
        // The real range pull landed (B's claim_fill Owner pull is in flight, cache still empty);
        // hold its bytes until the test has opened the coalescing second request.
        received.notify_one();
        release.notified().await;
        for chunk in served.chunks(WIRE_FRAME) {
            write_frame(
                &mut send,
                &encode_message(&ClientMessage::ChunkData(ChunkData::new(chunk.to_vec())?))?,
            )
            .await
            .map_err(|e| anyhow::anyhow!("write chunk: {e}"))?;
        }
        write_frame(&mut send, &encode_message(&ClientMessage::StreamEnd)?)
            .await
            .map_err(|e| anyhow::anyhow!("write end: {e}"))?;
        let _ = send.finish();
        conn.closed().await;
        return Ok(());
    }
}

/// Spawn the gated honest upstream (see [`serve_gated_correct_bytes`]). Answers
/// opens truthfully; gates only the client stream. The returned `received` /
/// `release` notifies coordinate the test's hand-off.
#[allow(clippy::too_many_arguments)]
fn spawn_a_gated_server(
    ep: iroh::Endpoint,
    a_eth: Arc<PrivateKeySigner>,
    stream_dom: Eip712Domain,
    served: Vec<u8>,
    rate: u64,
    received: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        while let Some(incoming) = ep.accept().await {
            let Ok(connecting) = incoming.accept() else {
                continue;
            };
            let Ok(conn) = connecting.await else { continue };
            let eth = Arc::clone(&a_eth);
            let dom = stream_dom.clone();
            let served = served.clone();
            let received = Arc::clone(&received);
            let release = Arc::clone(&release);
            tokio::spawn(async move {
                let _ =
                    serve_gated_correct_bytes(conn, &eth, &dom, &served, rate, &received, &release)
                        .await;
            });
        }
    })
}

/// Spin up a gated honest upstream A holding `payload`. Same return shape as
/// [`spawn_lying_node_a`] plus the `received` / `release` gate handles. No
/// pool-state store is needed — the hand-rolled server acks the buyer's voucher
/// directly.
async fn spawn_gated_node_a(
    payload: &[u8],
) -> Result<(
    iroh::PublicKey,
    std::net::SocketAddr,
    Arc<PrivateKeySigner>,
    iroh::Endpoint,
    tokio::task::JoinHandle<()>,
    Arc<tokio::sync::Notify>,
    Arc<tokio::sync::Notify>,
)> {
    let a_sk = fresh_key();
    let a_id = a_sk.public();
    let a_eth = Arc::new(PrivateKeySigner::random());
    let (ep_a, addr_a) = local_endpoint(a_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let received = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let task_a = spawn_a_gated_server(
        ep_a.clone(),
        Arc::clone(&a_eth),
        stream_domain(),
        payload.to_vec(),
        RATE,
        Arc::clone(&received),
        Arc::clone(&release),
    );
    Ok((a_id, addr_a, a_eth, ep_a, task_a, received, release))
}

/// Like `support::spawn_server` but spawns a task per accepted connection instead
/// of awaiting `handler.accept` inline, so node B can serve concurrent client
/// connections. The inline server serializes connections (fine for one-leaf
/// tests): while the first serve is parked on an in-flight upstream pull, the
/// accept loop never reaches the second connection, so the second leaf's connect
/// times out and the concurrent same-hash test fails. Mirrors the production
/// per-connection dispatch.
fn spawn_server_concurrent(
    server_ep: iroh::Endpoint,
    handler: Arc<decdn_node::handlers::client::ClientHandler>,
) -> tokio::task::JoinHandle<()> {
    use decdn_node::handlers::client::ClientProtocol;
    use iroh::protocol::ProtocolHandler;
    tokio::spawn(async move {
        while let Some(incoming) = server_ep.accept().await {
            let Ok(connecting) = incoming.accept() else {
                continue;
            };
            let Ok(conn) = connecting.await else { continue };
            let handler = Arc::clone(&handler);
            tokio::spawn(async move {
                let _ = ClientProtocol::new(handler).accept(conn).await;
            });
        }
    })
}

/// A protocol-correct upstream that serves the *right* bytes but rejects the
/// closing voucher with `StreamError(VoucherRejected { reason })` — the caller's
/// `VoucherRejectReason` — instead of accepting it: the buyer-side payment failure
/// of #857/#852. Drives the requester to `UpstreamVoucherRejected`. Modelled on
/// [`serve_wrong_bytes`] but serving the correct payload so the failure is
/// unambiguously the voucher leg, not corruption.
async fn serve_then_reject_voucher(
    mut send: iroh::endpoint::SendStream,
    mut recv: iroh::endpoint::RecvStream,
    eth: &Arc<PrivateKeySigner>,
    stream_dom: &Eip712Domain,
    served: &[u8],
    rate: u64,
    reason: VoucherRejectReason,
) -> Result<()> {
    let req_msg = {
        let frame = read_frame(&mut recv, decdn_protocol::MAX_CHUNK_FRAME)
            .await
            .map_err(|e| anyhow::anyhow!("read request: {e}"))?;
        decode_message::<ClientMessage>(&frame)
            .map_err(|e| anyhow::anyhow!("decode request: {e}"))?
            .0
    };
    let ClientMessage::StreamRequest(req) = req_msg else {
        anyhow::bail!("voucher-rejecting upstream: expected a StreamRequest");
    };
    let body = StreamResponseBody {
        hash: req.hash,
        ok: true,
        rate_per_mb: rate,
        timestamp_us: req.timestamp_us,
    };
    let total_bytes = u64::try_from(served.len()).unwrap_or(u64::MAX);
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
    for chunk in served.chunks(WIRE_FRAME) {
        write_frame(
            &mut send,
            &encode_message(&ClientMessage::ChunkData(ChunkData::new(chunk.to_vec())?))?,
        )
        .await
        .map_err(|e| anyhow::anyhow!("write chunk: {e}"))?;
    }
    // Reject the closing voucher instead of acking it — the buyer's own payment
    // fault, surfaced as a mid-stream `StreamError`.
    let voucher_msg = {
        let frame = read_frame(&mut recv, decdn_protocol::MAX_CHUNK_FRAME)
            .await
            .map_err(|e| anyhow::anyhow!("read voucher: {e}"))?;
        decode_message::<ClientMessage>(&frame)
            .map_err(|e| anyhow::anyhow!("decode voucher: {e}"))?
            .0
    };
    // Fail fast on a protocol regression: if the buyer stops presenting a closing
    // voucher here, surface it as a clear assertion rather than a silent no-op
    // that the buyer would only see as a confusing timeout/EOF.
    let ClientMessage::Voucher(_) = voucher_msg else {
        anyhow::bail!("voucher-rejecting upstream: expected a Voucher");
    };
    write_frame(
        &mut send,
        &encode_message(&ClientMessage::StreamError(StreamError::VoucherRejected {
            reason,
            bundle: None,
        }))?,
    )
    .await
    .map_err(|e| anyhow::anyhow!("write voucher rejection: {e}"))?;
    let _ = send.finish();
    let _ = send.stopped().await;
    Ok(())
}

/// Serve the whole payload, read the closing voucher, then reply with an ARBITRARY
/// `StreamError` (not a `VoucherRejected`) — the shape the client's
/// `voucher_rejection` folds into `UpstreamRefused` (#1145 review, #1484).
/// Modelled on [`serve_then_reject_voucher`], differing only in the final frame: a
/// `NotFound` (a load shed) in reply to a voucher must be metered as a refusal, not
/// stringified into the `Unreachable` catch-all.
async fn serve_then_error_on_voucher(
    mut send: iroh::endpoint::SendStream,
    mut recv: iroh::endpoint::RecvStream,
    eth: &Arc<PrivateKeySigner>,
    stream_dom: &Eip712Domain,
    served: &[u8],
    rate: u64,
    error: StreamError,
) -> Result<()> {
    let req_msg = {
        let frame = read_frame(&mut recv, decdn_protocol::MAX_CHUNK_FRAME)
            .await
            .map_err(|e| anyhow::anyhow!("read request: {e}"))?;
        decode_message::<ClientMessage>(&frame)
            .map_err(|e| anyhow::anyhow!("decode request: {e}"))?
            .0
    };
    let ClientMessage::StreamRequest(req) = req_msg else {
        anyhow::bail!("voucher-erroring upstream: expected a StreamRequest");
    };
    let body = StreamResponseBody {
        hash: req.hash,
        ok: true,
        rate_per_mb: rate,
        timestamp_us: req.timestamp_us,
    };
    let total_bytes = u64::try_from(served.len()).unwrap_or(u64::MAX);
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
    for chunk in served.chunks(WIRE_FRAME) {
        write_frame(
            &mut send,
            &encode_message(&ClientMessage::ChunkData(ChunkData::new(chunk.to_vec())?))?,
        )
        .await
        .map_err(|e| anyhow::anyhow!("write chunk: {e}"))?;
    }
    let voucher_msg = {
        let frame = read_frame(&mut recv, decdn_protocol::MAX_CHUNK_FRAME)
            .await
            .map_err(|e| anyhow::anyhow!("read voucher: {e}"))?;
        decode_message::<ClientMessage>(&frame)
            .map_err(|e| anyhow::anyhow!("decode voucher: {e}"))?
            .0
    };
    let ClientMessage::Voucher(_) = voucher_msg else {
        anyhow::bail!("voucher-erroring upstream: expected a Voucher");
    };
    // The non-`VoucherRejected` reply: the frame the client's `voucher_rejection` sees.
    write_frame(
        &mut send,
        &encode_message(&ClientMessage::StreamError(error))?,
    )
    .await
    .map_err(|e| anyhow::anyhow!("write voucher-reply error: {e}"))?;
    let _ = send.finish();
    let _ = send.stopped().await;
    Ok(())
}

/// Spawn A answering every open as a holder but replying to the buyer's closing voucher with
/// `error` (a non-`VoucherRejected` `StreamError`) — the ack-wait catch-all path (#1145).
fn spawn_a_voucher_erroring_server(
    ep: iroh::Endpoint,
    a_eth: Arc<PrivateKeySigner>,
    stream_dom: Eip712Domain,
    served: Vec<u8>,
    rate: u64,
    error: StreamError,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        while let Some(incoming) = ep.accept().await {
            let Ok(connecting) = incoming.accept() else {
                continue;
            };
            let Ok(conn) = connecting.await else { continue };
            let eth = Arc::clone(&a_eth);
            let dom = stream_dom.clone();
            let served = served.clone();
            let error = error.clone();
            tokio::spawn(serve_each_stream(conn, move |send, recv| {
                let (eth, dom, served) = (Arc::clone(&eth), dom.clone(), served.clone());
                let error = error.clone();
                async move {
                    serve_then_error_on_voucher(send, recv, &eth, &dom, &served, rate, error).await
                }
            }));
        }
    })
}

/// Spawn A answering every open as a holder but rejecting the buyer's voucher on the
/// client stream, for the #857 voucher-rejection exoneration test.
fn spawn_a_voucher_rejecting_server(
    ep: iroh::Endpoint,
    a_eth: Arc<PrivateKeySigner>,
    stream_dom: Eip712Domain,
    served: Vec<u8>,
    rate: u64,
    reason: VoucherRejectReason,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        while let Some(incoming) = ep.accept().await {
            let Ok(connecting) = incoming.accept() else {
                continue;
            };
            let Ok(conn) = connecting.await else { continue };
            let eth = Arc::clone(&a_eth);
            let dom = stream_dom.clone();
            let served = served.clone();
            tokio::spawn(serve_each_stream(conn, move |send, recv| {
                let (eth, dom, served) = (Arc::clone(&eth), dom.clone(), served.clone());
                async move {
                    serve_then_reject_voucher(send, recv, &eth, &dom, &served, rate, reason).await
                }
            }));
        }
    })
}

/// Like [`spawn_a_voucher_rejecting_server`], but counts its `cdn/client/v1` stream
/// attempts — the instrument for the candidate-cache wedged-filter test
/// (#1223 review), which must show this provider is never streamed to again once its
/// lane wedges, however the candidate list that would have re-selected it was built.
#[allow(clippy::too_many_arguments)]
fn spawn_a_voucher_rejecting_server_with_counters(
    ep: iroh::Endpoint,
    a_eth: Arc<PrivateKeySigner>,
    stream_dom: Eip712Domain,
    served: Vec<u8>,
    rate: u64,
    reason: VoucherRejectReason,
    streams: Arc<AtomicUsize>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        while let Some(incoming) = ep.accept().await {
            let Ok(connecting) = incoming.accept() else {
                continue;
            };
            let Ok(conn) = connecting.await else { continue };
            let eth = Arc::clone(&a_eth);
            let dom = stream_dom.clone();
            let served = served.clone();
            let streams = Arc::clone(&streams);
            tokio::spawn(serve_each_stream(conn, move |send, recv| {
                streams.fetch_add(1, Ordering::SeqCst);
                let (eth, dom, served) = (Arc::clone(&eth), dom.clone(), served.clone());
                async move {
                    serve_then_reject_voucher(send, recv, &eth, &dom, &served, rate, reason).await
                }
            }));
        }
    })
}

/// Spawn a provider that HARD-FAILS every client stream at the transport: it
/// accepts the connection and immediately closes it, so the buyer's open errors
/// on connect/read rather than stalling to a timeout. Models a genuine
/// reachability failure (NOT a `PullTimeout`, `UpstreamVoucherRejected`, or
/// `HashMismatch`) — the #857 regression guard that such failures must STILL
/// score `Unreachable` and the fix did not over-exonerate.
fn spawn_a_dead_server(ep: iroh::Endpoint) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        while let Some(incoming) = ep.accept().await {
            let Ok(connecting) = incoming.accept() else {
                continue;
            };
            let Ok(conn) = connecting.await else { continue };
            // Kill the client stream immediately: close the connection before
            // any `StreamResponse`, so the buyer's read fails at the transport.
            conn.close(0u32.into(), b"dead");
        }
    })
}

/// Spawn a provider that *stalls* every client stream: it accepts the bidi
/// stream and reads the request, then never sends a `StreamResponse` and holds
/// the send side open, so a discovery open runs to its ceiling and a pull's open
/// blocks until its per-candidate `pull_timeout` fires. Models the slow-stall
/// failure shape whose outer-deadline interaction #859 fixes.
fn spawn_a_stalling_server(ep: iroh::Endpoint) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        while let Some(incoming) = ep.accept().await {
            let Ok(connecting) = incoming.accept() else {
                continue;
            };
            let Ok(conn) = connecting.await else { continue };
            tokio::spawn(serve_each_stream(conn, stall_stream));
        }
    })
}

/// [`spawn_a_stalling_server`] that also counts the `cdn/client/v1` streams it
/// accepts, so a test can see how many upstream opens reached it. Each open is a
/// stream on the requester's pooled connection.
fn spawn_a_counting_stalling_server(
    ep: iroh::Endpoint,
    streams: Arc<AtomicUsize>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        while let Some(incoming) = ep.accept().await {
            let Ok(connecting) = incoming.accept() else {
                continue;
            };
            let Ok(conn) = connecting.await else { continue };
            let streams = Arc::clone(&streams);
            tokio::spawn(serve_each_stream(conn, move |send, recv| {
                streams.fetch_add(1, Ordering::SeqCst);
                stall_stream(send, recv)
            }));
        }
    })
}

/// Read one client stream's request, then go quiet. `send` is held (neither
/// finished nor reset), so the buyer keeps blocking on its read rather than
/// seeing EOF, until it gives up and stops the stream or closes the connection.
async fn stall_stream(
    send: iroh::endpoint::SendStream,
    mut recv: iroh::endpoint::RecvStream,
) -> Result<()> {
    let _ = read_frame(&mut recv, decdn_protocol::MAX_CHUNK_FRAME).await;
    let _ = send.stopped().await;
    Ok(())
}

/// #859: when the best-ranked candidate *stalls* (answers the open, then never
/// serves bytes), the per-candidate `pull_timeout` must abandon it and the loop
/// must fall through to the next ranked candidate, which delivers. This proves
/// the mechanism the fix relies on — a per-candidate budget that the (separately
/// derived) outer deadline cannot preempt.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::expect_used, clippy::too_many_lines)]
async fn node_origin_pull_falls_through_a_stalled_candidate() -> Result<()> {
    let payload = vec![0xCDu8; PAYLOAD_LEN];
    let hash = support::register_payload(&payload);

    // --- Honest node A: holds the blob; serves the client protocol at `RATE`. ------
    let (cache_a, hash_a, _tmp_a) = cache_with_blob(&payload).await?;
    anyhow::ensure!(hash_a == hash, "fixture hash mismatch");
    let a_sk = fresh_key();
    let a_id = a_sk.public();
    let a_eth = Arc::new(PrivateKeySigner::random());
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let pool_id = B256::repeat_byte(0xA2);
    let store_a = Arc::new(MemoryPoolStateStore::new());
    store_a.record(&LaneState::hydrate(
        pool_id,
        b_buyer.address(),
        a_eth.address(),
        U256::from(DEPOSIT_MICRO_USDC),
        u64::MAX,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    ))?;
    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);
    let domains = HandlerDomains {
        stream_dom: stream_domain(),
        voucher: voucher_dom(),
        binding: binding_dom(),
    };
    let handler_a = build_handler_full(
        a_id,
        &a_eth,
        &metrics,
        limiter,
        cache_a,
        store_a as Arc<dyn PoolStateStore>,
        RATE,
        &domains,
        16,
    )?;
    let (ep_a, addr_a) = local_endpoint(a_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let task_a = spawn_a_server(ep_a.clone(), handler_a);

    // --- Stalling node S: quotes a CHEAPER rate so it ranks first (strictly
    //     cheaper ⇒ lower selection score ⇒ ranked #1), then stalls on the
    //     client stream. ---------------------------------------------------------
    let s_sk = fresh_key();
    let s_id = s_sk.public();
    let s_eth = Arc::new(PrivateKeySigner::random());
    let (ep_s, addr_s) = local_endpoint(s_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let task_s = spawn_a_stalling_server(ep_s.clone());

    // --- Node B: dial-only endpoint hosting the NodeOrigin. -------------------
    let b_sk = fresh_key();
    let b_id = b_sk.public();
    let (ep_b, _addr_b) = local_endpoint(b_sk, vec![]).await?;
    // Prime B's iroh address cache for BOTH providers (NodeId-only dialing).
    for (id, addr) in [(a_id, addr_a), (s_id, addr_s)] {
        learn_addr(&ep_b, EndpointAddr::new(id).with_ip_addr(addr)).await?;
    }

    let local_rep = Arc::new(LocalReputation::new(LocalReputationConfig::default())?);
    let b_metrics = Arc::new(Metrics::new());

    let s_dht = DhtNodeId::from_bytes(*s_id.as_bytes());
    let a_dht = DhtNodeId::from_bytes(*a_id.as_bytes());
    let mut operators = HashMap::new();
    operators.insert(s_dht, s_eth.address());
    operators.insert(a_dht, a_eth.address());

    let recorded: Arc<Mutex<Vec<ProgressEntry>>> = Arc::new(Mutex::new(Vec::new()));
    let buyer = Arc::new(StubOpener {
        pool_id,
        deposit: U256::from(DEPOSIT_MICRO_USDC),
        signer: Arc::clone(&b_buyer),
        voucher_domain: voucher_dom(),
        recorded: Arc::clone(&recorded),
    }) as Arc<dyn PoolOpener>;
    // The staller quotes the cheaper `STALL_RATE` so it ranks ahead of A (`RATE`).
    // Order is PINNED via a seeded candidate cache: RTT is a multiplicative ranker term, so
    // a loaded runner's live-open jitter could otherwise float A ahead of the staller,
    // deliver from A first, and leave the staller untried (no timeout, flake). See
    // `build_origin_seeded_ranking`.
    let (origin, engine, _engine_tmp) = build_origin_seeded_ranking(
        &ep_b,
        DhtNodeId::from_bytes(*b_id.as_bytes()),
        hash,
        buyer,
        &local_rep,
        &b_metrics,
        &[(s_dht, STALL_RATE), (a_dht, RATE)],
        operators,
        // Short per-candidate budget so the stall is abandoned quickly. An equal
        // outer deadline (the #859 bug) would cancel the whole
        // fetch here; at the `NodeOrigin` level there is no outer wrapper, so this
        // exercises the per-candidate fallthrough the fix preserves.
        Duration::from_secs(1),
        // Generous stall budget: this fixture stalls at the OPEN stage (before the
        // `StreamResponse`), so it must be the 1 s open budget above that abandons
        // the candidate, not the streaming inactivity bound (#1134).
        Duration::from_secs(20),
    )
    .await;

    // The orchestration must abandon the staller and deliver from A.
    let fetched = pull(&origin, hash)
        .await
        .map_err(|e| anyhow::anyhow!("node-origin fetch failed: {e}"))?;
    anyhow::ensure!(
        matches!(fetched, Pulled::Filled),
        "expected the blob from the honest fallback candidate"
    );
    let bytes = support::fetch_blob(&engine, hash).await?;
    anyhow::ensure!(
        bytes.as_ref() == payload.as_slice(),
        "pulled bytes mismatch"
    );

    // Only ONE observation: the honest fallback's clean delivery. The staller hit
    // OUR per-candidate `pull_timeout`, which is a buyer-side deadline (a possibly
    // mis-sized local config), not evidence the provider is unreachable — so it
    // records NO local reputation observation (#857). That it was attempted at
    // all is proven by the `node_pull_timeout` counter below. The staller stays
    // at the neutral cold-start 0.5.
    anyhow::ensure!(
        (local_rep.score(s_eth.address()) - 0.5).abs() < f64::EPSILON,
        "the timed-out staller's local score must stay neutral, got {}",
        local_rep.score(s_eth.address())
    );
    // The honest fallback A delivered cleanly, so its local score rose.
    anyhow::ensure!(
        local_rep.score(a_eth.address()) > 0.5,
        "honest provider should score a clean delivery, got {}",
        local_rep.score(a_eth.address())
    );
    assert_counter(&b_metrics, "node_pull_success_total", 1)?;
    // The stalled candidate times out on the handshake and again on its run.
    anyhow::ensure!(
        counter_value(&b_metrics, "node_pull_timeout_total")? >= 1,
        "the stalled candidate must be metered as a timeout"
    );
    assert_counter(&b_metrics, "node_pull_unreachable_total", 0)?;
    // Symmetry with the voucher/transport tests: the timeout must not also
    // land in any sibling buyer-side bucket.
    assert_counter(&b_metrics, "node_pull_voucher_rejected_total", 0)?;
    assert_counter(&b_metrics, "node_pull_corruption_total", 0)?;

    shutdown([task_a, task_s], [&ep_b, &ep_a, &ep_s]).await?;
    Ok(())
}

/// A wedged POOL OPEN must not starve the candidate fallback loop (#1143).
///
/// The stall bounds apply once a candidate accepts a QUIC connection;
/// `open_or_reuse_pool` runs BEFORE that, on the handshake and on every run. Unbounded, a candidate whose on-chain open
/// wedges (an unresponsive RPC endpoint, an `openPool` tx that never mines)
/// consumes the caller's entire outer deadline, candidates #2..N are never
/// reached, and the serve path refuses a blob the honest fallback holds.
///
/// The wedged provider here never even gets dialled, so no server is spawned for it
/// — the hazard is entirely in the buyer's chain lane, which is also why it must
/// cost the peer no reputation: our RPC being slow says nothing about them.
///
/// The wedged open raises `PoolOpenPending` — the typed sentinel for an open that
/// outlived the caller's budget and continues in a detached task. It takes the pending
/// arm of `record_pool_open_failure`, which says our chain lane is slow, not that the
/// peer misbehaved: the loop moves on, the peer is not scored, and it does not count as
/// a pool-open FAILURE.
// multi-node fixture setup, like its siblings above; the two wedged nodes are
// deliberately named in parallel (`w_*` / `w2_*`) so the pair reads as a pair.
#[allow(clippy::too_many_lines, clippy::similar_names)]
async fn wedged_open_does_not_starve_the_candidate_loop() -> Result<()> {
    let payload = vec![0xE1u8; PAYLOAD_LEN];
    let hash = support::register_payload(&payload);

    // --- Honest node A: holds the blob, opens instantly, serves it. -----------
    let (cache_a, hash_a, _tmp_a) = cache_with_blob(&payload).await?;
    anyhow::ensure!(hash_a == hash, "fixture hash mismatch");
    let a_sk = fresh_key();
    let a_id = a_sk.public();
    let a_eth = Arc::new(PrivateKeySigner::random());
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let pool_id = B256::repeat_byte(0xE1);
    let store_a = Arc::new(MemoryPoolStateStore::new());
    store_a.record(&LaneState::hydrate(
        pool_id,
        b_buyer.address(),
        a_eth.address(),
        U256::from(DEPOSIT_MICRO_USDC),
        u64::MAX,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    ))?;
    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);
    let domains = HandlerDomains {
        stream_dom: stream_domain(),
        voucher: voucher_dom(),
        binding: binding_dom(),
    };
    let handler_a = build_handler_full(
        a_id,
        &a_eth,
        &metrics,
        limiter,
        cache_a,
        store_a as Arc<dyn PoolStateStore>,
        RATE,
        &domains,
        16,
    )?;
    let (ep_a, addr_a) = local_endpoint(a_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let task_a = spawn_a_server(ep_a.clone(), handler_a);

    // --- Nodes W1 and W2: quote a CHEAPER rate so they rank ahead of A, answer
    //     and hold the blob — but their pool opens wedge. They
    //     are perfectly good providers; our chain lane to them is what is broken.
    //
    //     TWO of them, not one, and that is the point: `MAX_PROVIDER_ATTEMPTS` is 3,
    //     so wedging two forces the honest node into the LAST attempt the loop is
    //     allowed. A single wedged candidate leaves A at slot #2 and cannot tell a
    //     loop that reaches #2 from one that reaches #3. -------------------------
    let w_sk = fresh_key();
    let w_id = w_sk.public();
    let w_eth = Arc::new(PrivateKeySigner::random());
    let (ep_w, addr_w) = local_endpoint(w_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    // Reuse the stalling server: the seeded ranking opens no discovery stream, and
    // the pull never gets far enough to open a client stream against it, because
    // the pool open wedges first.
    let task_w = spawn_a_stalling_server(ep_w.clone());

    let w2_sk = fresh_key();
    let w2_id = w2_sk.public();
    let w2_eth = Arc::new(PrivateKeySigner::random());
    let (ep_w2, addr_w2) = local_endpoint(w2_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let task_w2 = spawn_a_stalling_server(ep_w2.clone());

    // --- Node B: dial-only endpoint hosting the NodeOrigin. -------------------
    let b_sk = fresh_key();
    let b_id = b_sk.public();
    let (ep_b, _addr_b) = local_endpoint(b_sk, vec![]).await?;
    for (id, addr) in [(a_id, addr_a), (w_id, addr_w), (w2_id, addr_w2)] {
        learn_addr(&ep_b, EndpointAddr::new(id).with_ip_addr(addr)).await?;
    }

    let local_rep = Arc::new(LocalReputation::new(LocalReputationConfig::default())?);
    let b_metrics = Arc::new(Metrics::new());

    let w_dht = DhtNodeId::from_bytes(*w_id.as_bytes());
    let w2_dht = DhtNodeId::from_bytes(*w2_id.as_bytes());
    let a_dht = DhtNodeId::from_bytes(*a_id.as_bytes());
    let mut operators = HashMap::new();
    operators.insert(w_dht, w_eth.address());
    operators.insert(w2_dht, w2_eth.address());
    operators.insert(a_dht, a_eth.address());

    let attempted: Arc<Mutex<Vec<Address>>> = Arc::new(Mutex::new(Vec::new()));
    let buyer = Arc::new(WedgedOpener {
        wedged: HashSet::from([w_eth.address(), w2_eth.address()]),
        pool_id,
        deposit: U256::from(DEPOSIT_MICRO_USDC),
        signer: Arc::clone(&b_buyer),
        voucher_domain: voucher_dom(),
        attempted: Arc::clone(&attempted),
    }) as Arc<dyn PoolOpener>;
    // Generous: this fixture wedges at the POOL-OPEN stage, so the streaming
    // inactivity bound must never be what ends a candidate here. It still has to be a
    // real value — it is a term of the outer deadline.
    let stall_budget = Duration::from_secs(20);
    let per_candidate = Duration::from_secs(2);
    // Seeded ranking, not live opens. The score multiplies rate by measured RTT, so
    // on a loaded runner a wedged node's open RTT can inflate past A's and flip the
    // pricier honest node ahead of it — then only ONE wedged open is tried and the
    // third-attempt assertion below fails for a reason that has nothing to do with
    // the wedge. Seeding every provider at one `rtt_ms` collapses the RTT term to a
    // constant, leaving the 2x rate spread to decide the order.
    let (origin, engine, _engine_tmp) = build_origin_seeded_ranking(
        &ep_b,
        DhtNodeId::from_bytes(*b_id.as_bytes()),
        hash,
        buyer,
        &local_rep,
        &b_metrics,
        &[(w_dht, STALL_RATE), (w2_dht, STALL_RATE), (a_dht, RATE)],
        operators,
        per_candidate,
        stall_budget,
    )
    .await;

    // The loop must abandon BOTH wedged candidates on their own budgets and still
    // deliver from A — inside the outer deadline the runtime would really give it,
    // derived the way the runtime derives it rather than an arbitrary generous number.
    // Before #1143 the wedged open was unbounded, so this future never resolved at all.
    //
    // At these small budgets both of the deadline's earlier (under-counting) formulas
    // also fit, so this is not what catches a regression in the deadline ARITHMETIC —
    // `selection::outer_pull_deadline_exceeds_what_every_candidate_can_actually_cost`
    // is. What this pins is that the loop reaches the third and last candidate.
    let fetched = tokio::time::timeout(
        outer_pull_deadline(per_candidate, stall_budget),
        pull(&origin, hash),
    )
    .await
    .map_err(|_| anyhow::anyhow!("fetch never returned: the wedged opens starved the loop"))?
    .map_err(|e| anyhow::anyhow!("node-origin fetch failed: {e}"))?;
    anyhow::ensure!(
        matches!(fetched, Pulled::Filled),
        "expected the blob from the honest fallback candidate"
    );
    let bytes = support::fetch_blob(&engine, hash).await?;
    anyhow::ensure!(
        bytes.as_ref() == payload.as_slice(),
        "pulled bytes mismatch"
    );

    // The loop genuinely reached the third candidate — it did not merely happen to
    // pick A first. Without this, a ranking change could make the test pass while
    // leaving the starvation bug in place. Both wedged candidates are tried before
    // A's first attempt, and A is the LAST attempt: that is the slot only a loop
    // that survived both wedged opens can reach. The handshake walk and the
    // assembly each walk the ranked list, so a candidate can appear twice.
    let attempted = attempted
        .lock()
        .map_err(|_| anyhow::anyhow!("attempted lock poisoned"))?
        .clone();
    let first_a = attempted
        .iter()
        .position(|addr| *addr == a_eth.address())
        .ok_or_else(|| anyhow::anyhow!("the honest candidate was never tried: {attempted:?}"))?;
    anyhow::ensure!(
        attempted.last() == Some(&a_eth.address()),
        "the honest candidate must be the last attempt, after both wedged opens are \
         abandoned; got {attempted:?}"
    );
    anyhow::ensure!(
        attempted
            .iter()
            .take(first_a)
            .copied()
            .collect::<HashSet<_>>()
            == HashSet::from([w_eth.address(), w2_eth.address()]),
        "both wedged candidates must be tried BEFORE the honest one, got {attempted:?}"
    );

    // A wedged open is OUR chain lane, not the peer's fault: neither wedged provider
    // may take a local reputation hit. This is the same exoneration
    // `PullTimeout` gets, and for the same reason.
    for (wedged, label) in [(w_eth.address(), "W1"), (w2_eth.address(), "W2")] {
        anyhow::ensure!(
            (local_rep.score(wedged) - 0.5).abs() < f64::EPSILON,
            "{label}: the wedged provider's local score must stay neutral, got {}",
            local_rep.score(wedged)
        );
    }
    assert_counter(&b_metrics, "node_pull_success_total", 1)?;
    assert_counter(&b_metrics, "node_pull_unreachable_total", 0)?;
    // Both wedged candidates took the PENDING arm of `record_pool_open_failure`,
    // not the generic pool-open-failure arm. Both arms record no reputation, so
    // without these two counters the assertions above would pass even if the typed
    // `PoolOpenPending` were never produced — the test would prove nothing about
    // the mechanism it exists for. The split also matters operationally: "pending"
    // says the node's chain lane is slower than `POOL_OPEN_CALLER_BUDGET`, while
    // "failure" says the tx reverted or the wallet is under-funded.
    anyhow::ensure!(
        counter_value(&b_metrics, "node_pull_pool_open_pending_total")? >= 2,
        "both wedged opens must take the pending arm"
    );
    assert_counter(&b_metrics, "node_pull_pool_open_failures_total", 0)?;

    shutdown([task_a, task_w, task_w2], [&ep_b, &ep_a, &ep_w, &ep_w2]).await?;
    Ok(())
}

/// The open outlived the caller's budget and continues in a detached task (#1143).
#[tokio::test(flavor = "multi_thread")]
async fn a_wedged_pool_open_does_not_starve_the_candidate_loop() -> Result<()> {
    wedged_open_does_not_starve_the_candidate_loop().await
}

/// A [`PoolOpener`] whose every open fails with an error its raising site has
/// already reported: marked [`OpenReported`], and [`LocalPullFault`] too when
/// `local` is set. It meters nothing itself, so every count the test reads came
/// from the classifier in `record_pool_open_failure`.
#[derive(Debug)]
struct ReportedFailureOpener {
    local: bool,
}

#[async_trait]
impl PoolOpener for ReportedFailureOpener {
    async fn open_or_reuse_pool(
        &self,
        _provider_addr: Address,
        _budget: Duration,
    ) -> Result<PoolContext> {
        let err = anyhow::anyhow!("open failed and was reported at its raising site")
            .context(OpenReported);
        Err(if self.local {
            err.context(LocalPullFault)
        } else {
            err
        })
    }

    fn record_progress(
        &self,
        _provider_addr: Address,
        _pool_id: B256,
        _write: decdn_client::buyer_pool::ProgressWrite,
    ) -> Result<()> {
        Ok(())
    }
}

/// Pull one blob from one seeded candidate whose pool open fails with an
/// already-reported error, and return the node's metrics.
async fn pull_through_a_reported_open_failure(local: bool) -> Result<Arc<Metrics>> {
    let hash = support::register_payload(b"reported open failure");
    let provider_id = fresh_key().public();
    let provider_dht = DhtNodeId::from_bytes(*provider_id.as_bytes());
    let b_sk = fresh_key();
    let b_dht = DhtNodeId::from_bytes(*b_sk.public().as_bytes());
    let (ep_b, _addr_b) = local_endpoint(b_sk, vec![]).await?;
    let local_rep = Arc::new(LocalReputation::new(LocalReputationConfig::default())?);
    let b_metrics = Arc::new(Metrics::new());
    let operators = HashMap::from([(provider_dht, PrivateKeySigner::random().address())]);
    let (origin, _engine, _engine_tmp) = build_origin_seeded_ranking(
        &ep_b,
        b_dht,
        hash,
        Arc::new(ReportedFailureOpener { local }) as Arc<dyn PoolOpener>,
        &local_rep,
        &b_metrics,
        &[(provider_dht, RATE)],
        operators,
        Duration::from_secs(2),
        Duration::from_secs(2),
    )
    .await;

    let fetched = pull(&origin, hash).await;
    anyhow::ensure!(
        !matches!(fetched, Ok(Pulled::Filled)),
        "a pull whose only pool open failed cannot deliver"
    );
    ep_b.close().await;
    Ok(b_metrics)
}

/// The classifier does not restate a failure its raising site already
/// metered: a node-wide fault (`OpenReported` + `LocalPullFault`) moves the
/// local-fault counter and leaves the open-failure total alone (#2072). The
/// fetch meets the fault twice, once per pool open: the cached candidate's
/// lane, then the cold path's discovery context.
#[tokio::test(flavor = "multi_thread")]
async fn a_reported_local_open_fault_is_not_metered_again() -> Result<()> {
    let metrics = pull_through_a_reported_open_failure(true).await?;
    assert_counter(&metrics, "node_pull_pool_open_failures_total", 0)?;
    assert_counter(&metrics, "node_pull_local_fault_total", 2)?;
    Ok(())
}

/// A reported per-provider failure (`OpenReported` alone) is not metered again
/// either, and is not a local fault.
#[tokio::test(flavor = "multi_thread")]
async fn a_reported_open_failure_is_not_metered_again() -> Result<()> {
    let metrics = pull_through_a_reported_open_failure(false).await?;
    assert_counter(&metrics, "node_pull_pool_open_failures_total", 0)?;
    assert_counter(&metrics, "node_pull_local_fault_total", 0)?;
    Ok(())
}

/// A miss with no discoverable provider degrades to a clean `NotFound`, records
/// no reputation, and bumps the no-providers counter.
#[tokio::test(flavor = "multi_thread")]
async fn node_origin_no_providers_is_clean_miss() -> Result<()> {
    let hash = support::register_payload(b"nobody-has-this");
    let (ep_b, _) = local_endpoint(fresh_key(), vec![]).await?;
    let b_id = fresh_key().public();
    let local_rep = Arc::new(LocalReputation::new(LocalReputationConfig::default())?);
    let b_metrics = Arc::new(Metrics::new());
    let (origin, _engine, recorded, _engine_tmp) = provisioned_origin(
        &ep_b,
        DhtNodeId::from_bytes(*b_id.as_bytes()),
        hash,
        B256::repeat_byte(0xA1),
        &Arc::new(PrivateKeySigner::random()),
        &local_rep,
        &b_metrics,
        Vec::new(),
    )
    .await;

    let got = pull(&origin, hash)
        .await
        .map_err(|e| anyhow::anyhow!("fetch: {e}"))?;
    anyhow::ensure!(
        matches!(got, Pulled::Missed),
        "no providers must yield NotFound"
    );
    anyhow::ensure!(
        progress_log(&recorded)?.is_empty(),
        "no pull ⇒ no voucher acked ⇒ nothing to persist (#852 guard)"
    );
    assert_counter(&b_metrics, "node_pull_no_providers_total", 1)?;
    shutdown([], [&ep_b]).await?;
    Ok(())
}

/// The origin directory lists every active origin operator, this node included.
/// A node never takes its own directory entry as a candidate: with only itself
/// listed, the miss is a clean "no providers" (#2224).
#[tokio::test(flavor = "multi_thread")]
async fn an_origin_directory_entry_for_this_node_is_not_a_candidate() -> Result<()> {
    let hash = support::register_payload(b"only-this-node-is-listed");
    let (ep_b, _) = local_endpoint(fresh_key(), vec![]).await?;
    let b_dht = DhtNodeId::from_bytes(*fresh_key().public().as_bytes());
    let local_rep = Arc::new(LocalReputation::new(LocalReputationConfig::default())?);
    let b_metrics = Arc::new(Metrics::new());
    let (origin, _engine, _recorded, _engine_tmp) = provisioned_origin(
        &ep_b,
        b_dht,
        hash,
        B256::repeat_byte(0xA1),
        &Arc::new(PrivateKeySigner::random()),
        &local_rep,
        &b_metrics,
        vec![b_dht],
    )
    .await;

    let got = pull(&origin, hash)
        .await
        .map_err(|e| anyhow::anyhow!("fetch: {e}"))?;
    anyhow::ensure!(
        matches!(got, Pulled::Missed),
        "a directory listing only this node must yield NotFound"
    );
    assert_counter(&b_metrics, "node_pull_no_providers_total", 1)?;
    shutdown([], [&ep_b]).await?;
    Ok(())
}

/// A discovered provider that can't be opened (unreachable) is scored
/// `Unreachable`, the fetch is a clean `NotFound`, and the unreachable counter moves.
#[tokio::test(flavor = "multi_thread")]
async fn node_origin_open_unreachable_is_scored() -> Result<()> {
    let hash = support::register_payload(b"present-at-a-dead-peer");
    // "A" is a fresh identity with NO server — dialing it fails fast.
    let a_id = fresh_key().public();
    let (ep_b, _) = local_endpoint(fresh_key(), vec![]).await?;
    let b_id = fresh_key().public();
    let local_rep = Arc::new(LocalReputation::new(LocalReputationConfig::default())?);
    let b_metrics = Arc::new(Metrics::new());
    let (origin, _engine, recorded, _engine_tmp) = provisioned_origin(
        &ep_b,
        DhtNodeId::from_bytes(*b_id.as_bytes()),
        hash,
        B256::repeat_byte(0xA1),
        &Arc::new(PrivateKeySigner::random()),
        &local_rep,
        &b_metrics,
        vec![DhtNodeId::from_bytes(*a_id.as_bytes())],
    )
    .await;

    let got = pull(&origin, hash)
        .await
        .map_err(|e| anyhow::anyhow!("fetch: {e}"))?;
    anyhow::ensure!(
        matches!(got, Pulled::Missed),
        "an unreachable provider must yield NotFound"
    );
    anyhow::ensure!(
        progress_log(&recorded)?.is_empty(),
        "an unreachable provider is never paid ⇒ nothing persisted (#852 guard)"
    );
    assert_counter(&b_metrics, "node_pull_unreachable_total", 1)?;
    shutdown([], [&ep_b]).await?;
    Ok(())
}

/// A dishonest upstream (valid response, wrong bytes) is detected by the
/// verifying decoder at the first chunk group and scored `Corruption`, the
/// local score drops, the corruption counter moves, no bytes surface, and the
/// upstream keeps no more than the buyer's prepayment.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::too_many_lines)]
async fn node_origin_corruption_is_classified_and_scored() -> Result<()> {
    let honest = vec![0x11u8; 4096];
    let hash = support::register_payload(&honest);
    let served = vec![0x22u8; 4096]; // same length, different content → hash mismatch
    anyhow::ensure!(
        support::register_payload(&served) != hash,
        "fixtures must differ"
    );

    let a_sk = fresh_key();
    let a_id = a_sk.public();
    let a_eth = Arc::new(PrivateKeySigner::random());
    let (ep_a, addr_a) = local_endpoint(a_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let total_bytes = u64::try_from(served.len()).unwrap_or(u64::MAX);
    let task_a = spawn_a_lying_server(
        ep_a.clone(),
        Arc::clone(&a_eth),
        stream_domain(),
        served,
        RATE,
    );

    let (ep_b, _) = local_endpoint(fresh_key(), vec![]).await?;
    let b_id = fresh_key().public();
    learn_addr(&ep_b, EndpointAddr::new(a_id).with_ip_addr(addr_a)).await?;

    let local_rep = Arc::new(LocalReputation::new(LocalReputationConfig::default())?);
    let b_metrics = Arc::new(Metrics::new());
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let providers = vec![DhtNodeId::from_bytes(*a_id.as_bytes())];
    let (origin, _engine, recorded, _engine_tmp) = provisioned_origin(
        &ep_b,
        DhtNodeId::from_bytes(*b_id.as_bytes()),
        hash,
        B256::repeat_byte(0xA1),
        &b_buyer,
        &local_rep,
        &b_metrics,
        providers,
    )
    .await;

    let got = pull(&origin, hash)
        .await
        .map_err(|e| anyhow::anyhow!("fetch: {e}"))?;
    anyhow::ensure!(
        matches!(got, Pulled::Missed),
        "corrupt delivery must not surface bytes (NotFound)"
    );
    anyhow::ensure!(
        local_rep.score(a_eth.address()) < 0.5,
        "corruption must drop the local score below neutral, got {}",
        local_rep.score(a_eth.address())
    );
    assert_counter(&b_metrics, "node_pull_corruption_total", 1)?;

    // The buyer fronts credit before the first byte (ADR 003 § Credit Window),
    // so the lying upstream keeps at most that prepayment: the blob is one
    // 4096-byte leaf, so at most its wire, and nothing past it.
    let log = progress_log(&recorded)?;
    anyhow::ensure!(
        log.iter()
            .all(|(_, bytes, _)| *bytes <= U256::from(total_bytes)),
        "a corrupt delivery must cost no more than the prepaid stream, got {log:?}"
    );

    shutdown([task_a], [&ep_b, &ep_a]).await?;
    Ok(())
}

/// #857 over the real orchestration: an upstream serves the *correct* bytes but
/// rejects the buyer's closing voucher (an `AmountRegression`: our payment
/// fault). The pull must fail to a clean `NotFound`, and — crucially — the
/// provider must NOT be tarred: a voucher rejection is OUR payment-side fault, so
/// no observation is emitted, the local score stays neutral, and only the
/// buyer-side `node_pull_voucher_rejected` counter moves (no unreachable, no
/// corruption). Mapping this self-inflicted failure to `Outcome::Unreachable`
/// would unfairly defame the honest provider's local reputation.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::too_many_lines)]
async fn node_origin_voucher_rejection_does_not_tar_upstream() -> Result<()> {
    let payload = vec![0x33u8; 4096];
    let hash = support::register_payload(&payload);

    let a_sk = fresh_key();
    let a_id = a_sk.public();
    let a_eth = Arc::new(PrivateKeySigner::random());
    let (ep_a, addr_a) = local_endpoint(a_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let task_a = spawn_a_voucher_rejecting_server(
        ep_a.clone(),
        Arc::clone(&a_eth),
        stream_domain(),
        payload.clone(),
        RATE,
        VoucherRejectReason::AmountRegression,
    );

    let (ep_b, _) = local_endpoint(fresh_key(), vec![]).await?;
    let b_id = fresh_key().public();
    learn_addr(&ep_b, EndpointAddr::new(a_id).with_ip_addr(addr_a)).await?;

    let local_rep = Arc::new(LocalReputation::new(LocalReputationConfig::default())?);
    let b_metrics = Arc::new(Metrics::new());
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let providers = vec![DhtNodeId::from_bytes(*a_id.as_bytes())];
    let (origin, _engine, _recorded, _engine_tmp) = provisioned_origin(
        &ep_b,
        DhtNodeId::from_bytes(*b_id.as_bytes()),
        hash,
        B256::repeat_byte(0xA1),
        &b_buyer,
        &local_rep,
        &b_metrics,
        providers,
    )
    .await;

    let got = pull(&origin, hash)
        .await
        .map_err(|e| anyhow::anyhow!("fetch: {e}"))?;
    // Bytes that verified before the rejection stay in the store, so the pull
    // may fill; the guarantee here is the provider's score and the metering.
    let _ = got;
    // The provider is NOT tarred: no observation, score stays neutral at 0.5.
    anyhow::ensure!(
        (local_rep.score(a_eth.address()) - 0.5).abs() < f64::EPSILON,
        "provider score must stay neutral after a voucher rejection, got {}",
        local_rep.score(a_eth.address())
    );
    // Observability: the attempt was made and the voucher-rejected counter moved;
    // no success, no unreachable, no corruption.
    assert_counter(&b_metrics, "node_pull_attempts_total", 1)?;
    assert_counter(&b_metrics, "node_pull_voucher_rejected_total", 1)?;
    assert_counter(&b_metrics, "node_pull_success_total", 0)?;
    assert_counter(&b_metrics, "node_pull_unreachable_total", 0)?;
    assert_counter(&b_metrics, "node_pull_corruption_total", 0)?;

    shutdown([task_a], [&ep_b, &ep_a]).await?;
    Ok(())
}

/// Drive one voucher rejection end-to-end and hand back what the node did about it:
/// its metrics and local reputation, plus the upstream's id and the pool id.
///
/// A shared fixture because the interesting thing about `VoucherRejectReason` is that
/// its variants must produce DIFFERENT behaviour, and the only honest way to show that
/// is to run the same pull against different reasons and compare.
///
/// `fetches` drives the pull that many times against the SAME origin. More than one is how
/// a caller observes suppression: a provider taken out of rotation is filtered before it is
/// opened, so a second miss must not reach it — and the counters say whether it did.
async fn pull_against_a_voucher_rejecting_upstream_n(
    reason: VoucherRejectReason,
    fetches: usize,
) -> Result<(Arc<Metrics>, Arc<LocalReputation>, Address, B256)> {
    let payload = vec![0x33u8; 4096];
    let hash = support::register_payload(&payload);
    let pool_id = B256::repeat_byte(0xC7);

    let a_sk = fresh_key();
    let a_id = a_sk.public();
    let a_eth = Arc::new(PrivateKeySigner::random());
    let (ep_a, addr_a) = local_endpoint(a_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let task_a = spawn_a_voucher_rejecting_server(
        ep_a.clone(),
        Arc::clone(&a_eth),
        stream_domain(),
        payload.clone(),
        RATE,
        reason,
    );

    let (ep_b, _) = local_endpoint(fresh_key(), vec![]).await?;
    let b_id = fresh_key().public();
    learn_addr(&ep_b, EndpointAddr::new(a_id).with_ip_addr(addr_a)).await?;

    let local_rep = Arc::new(LocalReputation::new(LocalReputationConfig::default())?);
    let b_metrics = Arc::new(Metrics::new());
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let providers = vec![DhtNodeId::from_bytes(*a_id.as_bytes())];
    let buyer = Arc::new(StubOpener {
        pool_id,
        deposit: U256::from(DEPOSIT_MICRO_USDC),
        signer: Arc::clone(&b_buyer),
        voucher_domain: voucher_dom(),
        recorded: Arc::new(Mutex::new(Vec::new())),
    }) as Arc<dyn PoolOpener>;
    let (origin, _engine, _engine_tmp) = build_origin_with_timeout(
        &ep_b,
        DhtNodeId::from_bytes(*b_id.as_bytes()),
        hash,
        buyer,
        &local_rep,
        &b_metrics,
        providers,
        Duration::from_secs(20),
        Duration::from_secs(20),
        0,
    )
    .await;

    // What a failed pull ANSWERS with is itself reason-dependent (#1560), and the
    // split is the fix: `BadSignature`/`WrongSigner` mean the upstream could not
    // verify a signature WE produced, so they are a fault in this node and must not
    // be answered as a `NotFound` about the content. Every other reason is a
    // statement about one pool or lane, which leaves the blob's availability
    // untouched — those stay a clean miss.
    let is_our_signer = matches!(
        reason,
        VoucherRejectReason::BadSignature | VoucherRejectReason::WrongSigner
    );
    for _ in 0..fetches {
        let got = pull(&origin, hash).await;
        if is_our_signer {
            // A local fault ends the pull leg's assembly; bytes that verified
            // before the rejection stay in the store. The caller checks the
            // metering, which is what routes the fault.
            let _ = got;
        } else {
            let got = got.map_err(|e| anyhow::anyhow!("fetch: {e}"))?;
            anyhow::ensure!(
                matches!(got, Pulled::Missed),
                "a rejected voucher must not surface bytes (NotFound)"
            );
        }
    }

    shutdown([task_a], [&ep_b, &ep_a]).await?;
    Ok((b_metrics, local_rep, a_eth.address(), pool_id))
}

/// The single-fetch shape, which is what most of these tests want.
async fn pull_against_a_voucher_rejecting_upstream(
    reason: VoucherRejectReason,
) -> Result<(Arc<Metrics>, Arc<LocalReputation>, Address, B256)> {
    pull_against_a_voucher_rejecting_upstream_n(reason, 1).await
}

/// A voucher the upstream cannot VERIFY is a broken signer in THIS node — a local
/// fault, not a payment one — and it must be routed and metered as such (#1145 review).
///
/// `BadSignature`/`WrongSigner` arrive on the same wire code as a drained deposit, and
/// that is the whole trap. They do not mean "we couldn't pay"; they mean the buyer key
/// is producing signatures nobody can verify. Every candidate will reject them, so the
/// node needs the loud `Cause::OurFault` arm — the one that exists precisely so a broken
/// signer is alertable instead of being quietly attributed to payments.
///
/// The test checks both halves: the rejection is metered as a local fault, not a voucher
/// rejection, and the provider's score stays neutral because it was right to refuse.
#[tokio::test(flavor = "multi_thread")]
async fn node_origin_an_unverifiable_voucher_is_a_local_fault_not_a_payment_one() -> Result<()> {
    let (metrics, local_rep, a_operator, _) =
        pull_against_a_voucher_rejecting_upstream(VoucherRejectReason::BadSignature).await?;

    assert_counter(&metrics, "node_pull_local_fault_total", 1)?;
    assert_counter(&metrics, "node_pull_voucher_rejected_total", 0)?;
    // And still not the provider's fault: it was right to reject what we sent.
    assert_counter(&metrics, "node_pull_unreachable_total", 0)?;
    anyhow::ensure!(
        (local_rep.score(a_operator) - 0.5).abs() < f64::EPSILON,
        "provider score must stay neutral, got {}",
        local_rep.score(a_operator)
    );
    Ok(())
}

/// A pull leg open whose every handshake dies on our own side refuses rather than
/// reporting an absent blob, on the exit that is likelier to fire in production.
///
/// The first cold miss fills the candidate cache, so every later miss is a cache HIT
/// that spends the whole handshake budget on our own fault and leaves at the
/// `budget == 0` short-circuit, never reaching discovery.
///
/// `candidates` is the seeded candidate-cache size, and it selects WHICH exit the walk leaves
/// through — both are driven, because they are different lines with the same job:
///
/// - `MAX_PROVIDER_ATTEMPTS` spends the whole budget and exits at the `budget == 0`
///   short-circuit, without ever reaching a fresh lookup.
/// - Fewer leaves budget over, so the walk invalidates the cache entry, falls through to a
///   discovery that finds nothing (the directory is empty for this hash), and exits at the
///   no-providers arm — which must still report the fault the CACHED walk latched. That
///   cross-walk carry is the part nothing else covers, and a partial candidate-cache list is
///   routine rather than exotic: `cached_candidates` filters on the negative cache, the
///   wedged-provider map, and participation liveness.
#[tokio::test(flavor = "multi_thread")]
async fn a_pull_leg_that_exhausts_its_budget_on_local_faults_refuses_rather_than_missing()
-> Result<()> {
    for candidates in [MAX_PROVIDER_ATTEMPTS, MAX_PROVIDER_ATTEMPTS - 1] {
        local_fault_walk(candidates).await?;
    }
    Ok(())
}

/// One run of the test above, with `candidates` seeded into the candidate cache.
async fn local_fault_walk(candidates: usize) -> Result<()> {
    let payload = vec![0x5Du8; 4096];
    let hash = support::register_payload(&payload);

    let (ep_b, _) = local_endpoint(fresh_key(), vec![]).await?;
    let b_id = fresh_key().public();
    let mut operators = HashMap::new();
    let ranked: Vec<(DhtNodeId, u64)> = (0..candidates)
        .map(|_| {
            let dht = DhtNodeId::from_bytes(*fresh_key().public().as_bytes());
            operators.insert(dht, PrivateKeySigner::random().address());
            (dht, RATE)
        })
        .collect();

    let local_rep = Arc::new(LocalReputation::new(LocalReputationConfig::default())?);
    let b_metrics = Arc::new(Metrics::new());
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let buyer = Arc::new(StubOpener {
        pool_id: B256::repeat_byte(0x5D),
        deposit: U256::from(DEPOSIT_MICRO_USDC),
        signer: Arc::clone(&b_buyer),
        voucher_domain: voucher_dom(),
        recorded: Arc::new(Mutex::new(Vec::new())),
    }) as Arc<dyn PoolOpener>;
    let (origin, _engine, _engine_tmp) = build_origin_seeded_ranking(
        &ep_b,
        DhtNodeId::from_bytes(*b_id.as_bytes()),
        hash,
        buyer,
        &local_rep,
        &b_metrics,
        &ranked,
        operators,
        Duration::from_secs(20),
        Duration::ZERO,
    )
    .await;

    let got = tokio::time::timeout(Duration::from_secs(10), pull(&origin, hash))
        .await
        .map_err(|_| anyhow::anyhow!("fetch never returned"))?;
    anyhow::ensure!(
        got.is_err(),
        "a fetch whose whole budget went to OUR faults must not answer a clean miss"
    );
    // One fault per candidate the walk reached. With a full list that is the whole budget
    // and the fetch never leaves the cached walk; with a short one the cached walk faults,
    // the entry is invalidated, and the fall-through re-opens providers that do not answer
    // — so the second walk contributes no further faults and the `Err` above can only come
    // from the latch carrying the first walk's verdict across.
    assert_counter(
        &b_metrics,
        "node_pull_local_fault_total",
        u64::try_from(candidates).unwrap_or(u64::MAX),
    )?;

    shutdown([], [&ep_b]).await?;
    Ok(())
}

/// #857 regression guard (the over-exoneration direction): a provider that
/// HARD-FAILS the client stream at the transport (connection closed before any
/// `StreamResponse`, the discovery open included) is a GENUINE
/// reachability failure — not a timeout, voucher rejection, or hash mismatch — so
/// it counts as unreachable. No answer named an operator, so no reputation
/// outcome is recorded: reputation is keyed by operator address.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::too_many_lines)]
async fn node_origin_transport_failure_counts_unreachable_unscored() -> Result<()> {
    let payload = vec![0x44u8; 4096];
    let hash = support::register_payload(&payload);

    let a_sk = fresh_key();
    let a_id = a_sk.public();
    let (ep_a, addr_a) = local_endpoint(a_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let task_a = spawn_a_dead_server(ep_a.clone());

    let (ep_b, _) = local_endpoint(fresh_key(), vec![]).await?;
    let b_id = fresh_key().public();
    learn_addr(&ep_b, EndpointAddr::new(a_id).with_ip_addr(addr_a)).await?;

    let local_rep = Arc::new(LocalReputation::new(LocalReputationConfig::default())?);
    let b_metrics = Arc::new(Metrics::new());
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let providers = vec![DhtNodeId::from_bytes(*a_id.as_bytes())];
    let (origin, _engine, _recorded, _engine_tmp) = provisioned_origin(
        &ep_b,
        DhtNodeId::from_bytes(*b_id.as_bytes()),
        hash,
        B256::repeat_byte(0xA1),
        &b_buyer,
        &local_rep,
        &b_metrics,
        providers,
    )
    .await;

    let got = pull(&origin, hash)
        .await
        .map_err(|e| anyhow::anyhow!("fetch: {e}"))?;
    anyhow::ensure!(
        matches!(got, Pulled::Missed),
        "a dead client stream must not surface bytes (NotFound)"
    );
    // The open failed before any answer recovered an operator, so no score moved.
    anyhow::ensure!(
        local_rep.snapshot().is_empty(),
        "a failure before any answer must record no reputation, got {:?}",
        local_rep.snapshot()
    );
    // The fix did NOT over-exonerate: this counts as unreachable, not as one of
    // the new buyer-side buckets.
    assert_counter(&b_metrics, "node_pull_unreachable_total", 1)?;
    assert_counter(&b_metrics, "node_pull_timeout_total", 0)?;
    assert_counter(&b_metrics, "node_pull_voucher_rejected_total", 0)?;
    assert_counter(&b_metrics, "node_pull_corruption_total", 0)?;

    shutdown([task_a], [&ep_b, &ep_a]).await?;
    Ok(())
}

// ---------------------------------------------------------------------------
// #1088 / #1134 / #1144 — wire fixtures for the failure shapes the pull leg's
// bounds and failure classification guard against. Each test below FAILS if the
// production bound or classification it pins is removed.
// ---------------------------------------------------------------------------

/// Read the buyer's opening `StreamRequest` off a freshly-accepted client
/// stream — the first move every hand-rolled upstream below makes.
async fn read_stream_request(recv: &mut iroh::endpoint::RecvStream) -> Result<StreamRequest> {
    read_open(recv).await
}

/// Read one `StreamRequest`. Every open is the same request: a discovery open
/// differs from a pull only in whether a voucher follows.
async fn read_open(recv: &mut iroh::endpoint::RecvStream) -> Result<StreamRequest> {
    let frame = read_frame(recv, decdn_protocol::MAX_CHUNK_FRAME)
        .await
        .map_err(|e| anyhow::anyhow!("read request: {e}"))?;
    let (msg, remainder) = decode_message::<ClientMessage>(&frame)
        .map_err(|e| anyhow::anyhow!("decode request: {e}"))?;
    let ClientMessage::StreamRequest(req) = msg else {
        anyhow::bail!("expected a StreamRequest");
    };
    decdn_protocol::client::parse_stream_request_ext(remainder)
        .map_err(|e| anyhow::anyhow!("decode request ext: {e}"))?;
    Ok(req)
}

/// Answer the request `req` the way a holder of `coverage` of a `total_bytes`
/// blob answers it: served (`ok: true`, a size proof, the coverage) when
/// `coverage` covers every block the requested span touches, else a signed
/// `NotFound` that names `coverage`. A refusal ends the stream. A served
/// stream is then refused at its admission: the fixture waits for the payer's
/// first frame and writes `refusal` before any byte. A node admits a stream it
/// serves at once (a hit) only at that first proof, so its load shed and
/// per-signer cap refuse there. Returns whether the answer was served.
#[allow(clippy::too_many_arguments)]
async fn answer_open(
    send: &mut iroh::endpoint::SendStream,
    recv: &mut iroh::endpoint::RecvStream,
    req: &StreamRequest,
    eth: &Arc<PrivateKeySigner>,
    stream_dom: &Eip712Domain,
    rate: u64,
    total_bytes: u64,
    coverage: &Coverage,
    refusal: StreamError,
) -> Result<bool> {
    let blocks = decdn_protocol::num_blocks(total_bytes);
    let end = if req.byte_len == 0 {
        total_bytes
    } else {
        req.byte_offset
            .saturating_add(req.byte_len)
            .min(total_bytes)
    };
    let span = decdn_protocol::coverage::byte_range_blocks(req.byte_offset, end);
    let covers = span
        .clone()
        .all(|block| block < blocks && coverage.covers(block))
        && (total_bytes == 0 || !span.is_empty());
    let (resp, mut resp_ext) = signed_response(
        req,
        eth,
        stream_dom,
        rate,
        total_bytes,
        (!covers).then_some(StreamError::NotFound),
    )?;
    resp_ext.coverage = coverage.clone();
    write_frame(send, &encode_stream_response(&resp, Some(&resp_ext))?)
        .await
        .map_err(|e| anyhow::anyhow!("write open answer: {e}"))?;
    if !covers {
        let _ = send.finish();
        return Ok(false);
    }
    // The payer's first proof, or the end of a stream it cancelled.
    if read_frame(recv, decdn_protocol::MAX_CHUNK_FRAME)
        .await
        .is_ok()
    {
        write_frame(send, &encode_message(&ClientMessage::StreamError(refusal))?)
            .await
            .map_err(|e| anyhow::anyhow!("write admission refusal: {e}"))?;
    }
    let _ = send.finish();
    Ok(true)
}

/// Build the signed `StreamResponse` for `req`. `error: None` ⇒ an accepting
/// response (`ok: true`); `Some(e)` ⇒ a REFUSAL carrying that wire code, which
/// is the shape `StreamResponse::validate` demands (`ok == false` ⇒ exactly one
/// error) and the shape `UpstreamRefused` is built from (#1144).
///
/// The `operator_sig` is real: the buyer's `verify_response` recovers it against
/// the provider's operator address before it even looks at `ok`, so a refusal
/// that is not properly signed would fail as a bad signature and never reach the
/// classification path under test.
fn signed_response(
    req: &StreamRequest,
    eth: &Arc<PrivateKeySigner>,
    stream_dom: &Eip712Domain,
    rate: u64,
    total_bytes: u64,
    error: Option<StreamError>,
) -> Result<(StreamResponse, StreamResponseExt)> {
    let body = StreamResponseBody {
        hash: req.hash,
        ok: error.is_none(),
        rate_per_mb: rate,
        timestamp_us: req.timestamp_us,
    };
    let operator_sig = StreamSigData::from_response_body(&body)
        .sign(eth.as_ref(), stream_dom)
        .map_err(|e| anyhow::anyhow!("operator sign: {e}"))?
        .as_bytes()
        .to_vec();
    let ext = match error {
        None => StreamResponseExt::served(
            support::size_proof_for(req.hash, total_bytes),
            Some(test_support::attest(req.hash)),
            decdn_protocol::Coverage::full(decdn_protocol::num_blocks(total_bytes)),
        ),
        Some(error) => StreamResponseExt::refused(error, decdn_protocol::Coverage::empty()),
    };
    Ok((StreamResponse { body, operator_sig }, ext))
}

/// The honest whole-blob bao verified-stream wire for `payload` (ADR 038), with
/// the 8-byte LE size header stripped — exactly the byte sequence an honest
/// upstream emits on `cdn/client/v1`. Sibling of the corrupt wire built inline by
/// `window_pull_through_mid_stream_corruption_scores_upstream_not_local`.
fn honest_bao_wire(payload: &[u8]) -> Result<Vec<u8>> {
    support::honest_bao_wire_range(payload, 0, 0)
}

/// Hand-forge the wire bytes of a zero-length `ChunkData` frame — the thing #1088 bans.
///
/// It cannot be built through the type: `ChunkData`'s field is private and both
/// `ChunkData::new` and its `#[serde(try_from)]` decode gate reject an empty payload. So
/// this helper exists rather than a struct literal: a hostile peer is not a Rust caller and
/// is not bound by our constructors. It writes whatever it likes on the wire, so the
/// adversary has to be modelled there.
///
/// Postcard encodes the payload as a length-prefixed byte slice, so a valid single-byte
/// frame is `<variant><len=1><byte>` and the empty one we want is `<variant><len=0>`.
/// Derived from a real encoding rather than a literal so it cannot drift if the variant
/// index or framing changes.
fn encode_empty_chunk_frame() -> Result<Vec<u8>> {
    let mut frame = encode_message(&ClientMessage::ChunkData(ChunkData::new(vec![0x00])?))?;
    anyhow::ensure!(
        frame.len() >= 2 && frame.pop() == Some(0x00) && frame.pop() == Some(0x01),
        "expected a one-byte ChunkData to encode as <variant><len=1><byte>; \
         the framing changed and this forgery needs rewriting"
    );
    frame.push(0x00); // len = 0
    Ok(frame)
}

/// A protocol-correct upstream that accepts the request, signs a valid
/// `StreamResponse`, and then emits an UNBOUNDED run of EMPTY `ChunkData` frames
/// (#1088).
///
/// This is the hostile shape the non-empty floor exists for, and it is bounded by
/// nothing else on either receive loop:
///
/// - the `cumulative <= expected_wire_bytes` overrun guard never trips, because
///   an empty frame advances `cumulative` by zero,
/// - payment stops after the opening prepayment: an empty frame spends no
///   credit, so no further proof falls due and no rejection can end the stream,
/// - and the throughput floor counts raw stream bytes, so at the
///   `min_throughput_bps` of 0 these tests set, each empty frame's own framing
///   bytes clear it.
///
/// The non-empty check in `ChunkData`'s decode is therefore the ONLY thing
/// standing between this stream and an infinite spin. Frames flow until the buyer
/// drops the connection, which it does on the very first one; the write error
/// that follows ends the loop.
///
/// [`EMPTY_CHUNK_GAP`] between frames is a HARNESS concern, not a softening of
/// the attack. Written back-to-back, the frames keep the buyer's next read
/// permanently Ready, so its receive loop never yields — and a task that never
/// yields cannot be preempted by ANY timeout, including the test's own. A
/// loop without the check then wedges the whole test binary (>360 s, no result)
/// instead of failing it. Pacing the frames makes each read genuinely pend, so
/// the spin stays a spin but the test can observe it and fail. An empty frame
/// every millisecond is exactly as unbounded, and advances exactly as little.
async fn serve_empty_chunks(
    mut send: iroh::endpoint::SendStream,
    mut recv: iroh::endpoint::RecvStream,
    eth: &Arc<PrivateKeySigner>,
    stream_dom: &Eip712Domain,
    total_bytes: u64,
    rate: u64,
) -> Result<()> {
    let req = read_stream_request(&mut recv).await?;
    let (resp, resp_ext) = signed_response(&req, eth, stream_dom, rate, total_bytes, None)?;
    write_frame(&mut send, &encode_stream_response(&resp, Some(&resp_ext))?)
        .await
        .map_err(|e| anyhow::anyhow!("write response: {e}"))?;
    let empty = encode_empty_chunk_frame()?;
    loop {
        tokio::time::sleep(EMPTY_CHUNK_GAP).await;
        if write_frame(&mut send, &empty).await.is_err() {
            break;
        }
    }
    Ok(())
}

/// Spawn a provider that answers every open as a holder but streams empty
/// `ChunkData` frames on the client stream (see [`serve_empty_chunks`], #1088).
fn spawn_an_empty_chunk_server(
    ep: iroh::Endpoint,
    a_eth: Arc<PrivateKeySigner>,
    stream_dom: Eip712Domain,
    total_bytes: u64,
    rate: u64,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        while let Some(incoming) = ep.accept().await {
            let Ok(connecting) = incoming.accept() else {
                continue;
            };
            let Ok(conn) = connecting.await else { continue };
            let eth = Arc::clone(&a_eth);
            let dom = stream_dom.clone();
            tokio::spawn(serve_each_stream(conn, move |send, recv| {
                let (eth, dom) = (Arc::clone(&eth), dom.clone());
                async move { serve_empty_chunks(send, recv, &eth, &dom, total_bytes, rate).await }
            }));
        }
    })
}

/// A provider that opens honestly — signed `StreamResponse`, then a few real
/// `ChunkData` frames — and then goes SILENT mid-stream, holding the send side
/// open forever (#1134).
///
/// This is the failure shape `PullStalled` exists to name, and it is NOT the one
/// [`spawn_a_stalling_server`] produces: that one stalls at the OPEN stage
/// (before the `StreamResponse`), which is bounded by the wall-clock open budget
/// and yields `PullTimeout` — a bound on OUR side that says nothing about the
/// peer. Here the peer has already proven it is reachable and answering, then
/// stops delivering while we wait. That is what `Unreachable` means, and the
/// inactivity deadline is the only thing that catches it.
///
/// `prefix_chunks` frames are sent (under the voucher accounting interval, so no
/// voucher round trip intrudes) against a much larger advertised `total_bytes`,
/// so the receive loop is left genuinely waiting for more.
#[allow(clippy::too_many_arguments)]
async fn serve_then_go_silent(
    mut send: iroh::endpoint::SendStream,
    mut recv: iroh::endpoint::RecvStream,
    eth: &Arc<PrivateKeySigner>,
    stream_dom: &Eip712Domain,
    wire: Arc<Vec<u8>>,
    total_bytes: u64,
    rate: u64,
    prefix_chunks: usize,
) -> Result<()> {
    let req = read_stream_request(&mut recv).await?;
    let (resp, resp_ext) = signed_response(&req, eth, stream_dom, rate, total_bytes, None)?;
    write_frame(&mut send, &encode_stream_response(&resp, Some(&resp_ext))?)
        .await
        .map_err(|e| anyhow::anyhow!("write response: {e}"))?;
    // A real bao prefix, not filler. The buyer decodes INCREMENTALLY and verifies
    // every chunk group against the root as it lands (ADR 038), so filler bytes
    // would be classified as CORRUPTION the moment the first parent hash failed —
    // and the pull would end on that, never reaching the silence this fixture
    // exists to produce. Honest bytes make the prefix real progress, which is what
    // the callers' doc comments already claim it is.
    for frame in wire_frames(&wire, prefix_chunks)? {
        write_frame(&mut send, &frame)
            .await
            .map_err(|e| anyhow::anyhow!("write chunk: {e}"))?;
    }
    // Go quiet. `send` is held (never finished, never reset), so the buyer sees no
    // EOF and no error — only silence. Nothing but the inactivity deadline ends
    // this.
    let _ = send.stopped().await;
    Ok(())
}

/// The first `chunks` `ChunkData` frames of `wire`, each [`WIRE_FRAME`] bytes (the
/// last one short if `wire` runs out).
///
/// Shared by the go-silent fixtures so a "prefix" is always a genuine prefix of the
/// blob's bao encoding rather than filler that the buyer's incremental decoder would
/// reject as corruption before the fixture's real behaviour ever ran.
fn wire_frames(wire: &[u8], chunks: usize) -> Result<Vec<Vec<u8>>> {
    wire.chunks(WIRE_FRAME)
        .take(chunks)
        .map(|c| {
            let data = ChunkData::new(c.to_vec())?;
            Ok(encode_message(&ClientMessage::ChunkData(data))?)
        })
        .collect()
}

/// Spawn a provider that answers every open as a holder, opens the client stream
/// honestly, and then goes silent mid-delivery (see [`serve_then_go_silent`]).
fn spawn_a_mid_stream_silent_server(
    ep: iroh::Endpoint,
    a_eth: Arc<PrivateKeySigner>,
    stream_dom: Eip712Domain,
    wire: Arc<Vec<u8>>,
    total_bytes: u64,
    rate: u64,
    prefix_chunks: usize,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        while let Some(incoming) = ep.accept().await {
            let Ok(connecting) = incoming.accept() else {
                continue;
            };
            let Ok(conn) = connecting.await else { continue };
            let eth = Arc::clone(&a_eth);
            let dom = stream_dom.clone();
            let wire = Arc::clone(&wire);
            tokio::spawn(serve_each_stream(conn, move |send, recv| {
                let (eth, dom, wire) = (Arc::clone(&eth), dom.clone(), Arc::clone(&wire));
                async move {
                    serve_then_go_silent(
                        send,
                        recv,
                        &eth,
                        &dom,
                        wire,
                        total_bytes,
                        rate,
                        prefix_chunks,
                    )
                    .await
                }
            }));
        }
    })
}

/// A provider that opens honestly, delivers a FULL chunk and the verify lag past
/// it, acks the proof the buyer presents for the chunk — and only THEN goes
/// silent (#1145 review).
///
/// The distinction from [`serve_then_go_silent`] is the whole point. That one stays
/// deliberately UNDER the voucher accounting interval, so no voucher round trip intrudes:
/// nothing is ever paid, and there is no watermark to lose. Here the upstream has
/// committed and acked a voucher before it stops — ADR 003 has the node commit
/// BEFORE it acks — so from the ack onward the payment is real and irreversible.
/// What the buyer does with the pull from that moment decides whether the money it
/// just spent is recorded or thrown away.
async fn serve_a_paid_interval_then_go_silent(
    mut send: iroh::endpoint::SendStream,
    mut recv: iroh::endpoint::RecvStream,
    eth: &Arc<PrivateKeySigner>,
    stream_dom: &Eip712Domain,
    wire: Arc<Vec<u8>>,
    total_bytes: u64,
    rate: u64,
) -> Result<()> {
    let req = read_stream_request(&mut recv).await?;
    let (resp, resp_ext) = signed_response(&req, eth, stream_dom, rate, total_bytes, None)?;
    write_frame(&mut send, &encode_stream_response(&resp, Some(&resp_ext))?)
        .await
        .map_err(|e| anyhow::anyhow!("write response: {e}"))?;

    // One payment chunk's worth of bytes plus the verify lag past it, as an honest
    // node sends before it parks for the chunk's proof: the buyer pays only for
    // verified bytes, and it verifies the chunk's last byte only with the leaf that
    // holds it. Rounded UP to a whole frame: `WIRE_FRAME` is this fixture's own
    // choice and need not divide `CHUNK_BYTES`, and a short count would leave the
    // chunk unverified and never draw the proof. Honest bao bytes, for the reason
    // `serve_then_go_silent` records: the buyer verifies each chunk group as it
    // decodes, so filler would end the pull as corruption long before the voucher
    // round trip this fixture is built around.
    let interval_bytes =
        usize::try_from(CHUNK_BYTES + decdn_client::VERIFY_LAG_BYTES).unwrap_or(usize::MAX);
    let interval_chunks = interval_bytes.div_ceil(WIRE_FRAME);
    for frame in wire_frames(&wire, interval_chunks)? {
        write_frame(&mut send, &frame)
            .await
            .map_err(|e| anyhow::anyhow!("write chunk: {e}"))?;
    }

    let voucher_msg = {
        let frame = read_frame(&mut recv, decdn_protocol::MAX_CHUNK_FRAME)
            .await
            .map_err(|e| anyhow::anyhow!("read voucher: {e}"))?;
        decode_message::<ClientMessage>(&frame)
            .map_err(|e| anyhow::anyhow!("decode voucher: {e}"))?
            .0
    };
    let ClientMessage::Voucher(_) = voucher_msg else {
        anyhow::bail!("expected a Voucher at the interval boundary, got {voucher_msg:?}");
    };

    // Paid — and now quiet. `send` is held open (never finished, never
    // reset), so the buyer sees no EOF and no error, and keeps waiting for the rest
    // of a blob that advertised more than it got.
    let _ = send.stopped().await;
    Ok(())
}

/// Spawn a provider that answers every open as a holder, is paid for one full interval,
/// and then goes silent (see [`serve_a_paid_interval_then_go_silent`]).
fn spawn_a_paid_then_silent_server(
    ep: iroh::Endpoint,
    a_eth: Arc<PrivateKeySigner>,
    stream_dom: Eip712Domain,
    wire: Arc<Vec<u8>>,
    total_bytes: u64,
    rate: u64,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        while let Some(incoming) = ep.accept().await {
            let Ok(connecting) = incoming.accept() else {
                continue;
            };
            let Ok(conn) = connecting.await else { continue };
            let eth = Arc::clone(&a_eth);
            let dom = stream_dom.clone();
            let wire = Arc::clone(&wire);
            tokio::spawn(serve_each_stream(conn, move |send, recv| {
                let (eth, dom, wire) = (Arc::clone(&eth), dom.clone(), Arc::clone(&wire));
                async move {
                    serve_a_paid_interval_then_go_silent(
                        send,
                        recv,
                        &eth,
                        &dom,
                        wire,
                        total_bytes,
                        rate,
                    )
                    .await
                }
            }));
        }
    })
}

/// A pull that is CANCELLED mid-stream must still persist the voucher watermark the
/// upstream already acked (#1145 review, #852).
///
/// Cancellation is not an exotic path here — it is the designed behaviour. The pull
/// carries `hard_cap: None`, so nothing INSIDE it ends a slow-but-progressing
/// transfer. Everything that does end one is external, and every one of them DROPS
/// the `fetch` future rather than returning through it: the foreground
/// `outer_pull_deadline`, or the serve future being dropped (client disconnect, node
/// shutdown). Dropping the future cancels the pull's `CancellationToken`, which the
/// off-thread `drive` selects on and stops.
///
/// The money is spent the instant the upstream acks, so the watermark must outlive the
/// dropped future. It does: the [`SettleOnDrop`] guard rides the PULL THREAD (not the
/// `fetch` future), so it persists the final acked watermark AFTER the cancelled
/// `drive` fully stops. Lose that — settle nothing, or settle a stale value from the
/// racing outer future — and the next pull re-signs from a stale cumulative amount, the
/// upstream rejects it `AmountRegression`, and once the bounded watermark-resume attempts
/// are spent the lane wedges and the provider drops out of ranking for the suppression
/// window.
///
/// The cancellation here is a `timeout` that drops the fetch — standing in for the real
/// droppers — against a stall budget long enough that `PullStalled` cannot be what ends
/// it. The bytes were paid for either way; the test asks only whether we wrote that
/// down, and wrote it exactly once at the acked watermark.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::too_many_lines)] // multi-node fixture setup, like its siblings above
async fn node_origin_cancelled_pull_still_persists_the_acked_watermark() -> Result<()> {
    // Advertise two chunks but serve only the first one, so the buyer is left
    // waiting for a remainder that never comes — with one chunk already bought
    // and acked.
    let payload_len = usize::try_from(CHUNK_BYTES.saturating_mul(2)).unwrap_or(usize::MAX);
    let payload = vec![0x7Du8; payload_len];
    let hash = support::register_payload(&payload);
    let total_bytes = u64::try_from(payload_len).unwrap_or(u64::MAX);

    let a_sk = fresh_key();
    let a_id = a_sk.public();
    let a_eth = Arc::new(PrivateKeySigner::random());
    let (ep_a, addr_a) = local_endpoint(a_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let task_a = spawn_a_paid_then_silent_server(
        ep_a.clone(),
        Arc::clone(&a_eth),
        stream_domain(),
        Arc::new(honest_bao_wire(&payload)?),
        total_bytes,
        RATE,
    );

    let (ep_b, _) = local_endpoint(fresh_key(), vec![]).await?;
    let b_id = fresh_key().public();
    learn_addr(&ep_b, EndpointAddr::new(a_id).with_ip_addr(addr_a)).await?;

    let local_rep = Arc::new(LocalReputation::new(LocalReputationConfig::default())?);
    let b_metrics = Arc::new(Metrics::new());
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let providers = vec![DhtNodeId::from_bytes(*a_id.as_bytes())];
    let recorded = Arc::new(Mutex::new(Vec::new()));
    let buyer = Arc::new(StubOpener {
        pool_id: B256::repeat_byte(0xD2),
        deposit: U256::from(DEPOSIT_MICRO_USDC),
        signer: Arc::clone(&b_buyer),
        voucher_domain: voucher_dom(),
        recorded: Arc::clone(&recorded),
    }) as Arc<dyn PoolOpener>;
    let (origin, _engine, _engine_tmp) = build_origin_with_timeout(
        &ep_b,
        DhtNodeId::from_bytes(*b_id.as_bytes()),
        hash,
        buyer,
        &local_rep,
        &b_metrics,
        providers,
        Duration::from_secs(20),
        // A stall budget far longer than the cancellation below, so the inactivity
        // deadline provably is NOT what ends this pull. The drop is.
        Duration::from_mins(2),
        0,
    )
    .await;

    // Cancel it: `timeout` drops the fetch future exactly as the foreground
    // `outer_pull_deadline` and node shutdown do.
    let cancelled = tokio::time::timeout(Duration::from_secs(5), pull(&origin, hash)).await;
    anyhow::ensure!(
        cancelled.is_err(),
        "fixture is wrong: the pull must still have been in flight (waiting on a \
         silent-but-paid upstream) when the cancellation dropped it"
    );

    // The buyer fronts credit before delivery (ADR 003 § Credit Window), so it
    // signed for the chunk the upstream sent and for the credit ahead of it, up to
    // the stream's wire end. That is real USDC, and it must be on the buyer's books
    // even though the pull that spent it never returned.
    //
    // The persist happens on the PULL THREAD, not on the dropped `fetch` future:
    // dropping the future cancels the token, and the pull thread then stops `drive`,
    // finishes the abandoned upstream stream's teardown (the pooled connection stays
    // open for the next leg), and only then drops its `SettleOnDrop` guard. So the watermark lands a beat AFTER the cancellation,
    // not synchronously with it — poll for it rather than reading once. (Were the
    // settle still on the outer future, or missing, this poll would time out: that is
    // the wedge this test guards.)
    let whole_wire = u64::try_from(honest_bao_wire(&payload)?.len())?;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    let want = loop {
        let log = progress_log(&recorded)?;
        if !log.is_empty() {
            break log;
        }
        anyhow::ensure!(
            tokio::time::Instant::now() < deadline,
            "a cancelled pull must persist the watermark the upstream already acked, \
             from the pull thread — otherwise the next reuse re-signs from a stale \
             cumulative amount and the lane wedges, suppressing the provider"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    let [(provider, bytes, amount)] = want.as_slice() else {
        anyhow::bail!("a cancelled pull settles one watermark, got {want:?}");
    };
    let bytes = u64::try_from(*bytes)?;
    anyhow::ensure!(
        *provider == a_eth.address()
            && (CHUNK_BYTES..=whole_wire).contains(&bytes)
            && *amount == min_payment(bytes, RATE),
        "the settled watermark must cover the delivered chunk and no more than the \
         stream's {whole_wire} wire bytes, priced at the rate; got {want:?}"
    );

    // And it settles EXACTLY once, at that acked watermark: the pull thread stopped the
    // instant it was cancelled (#1610), so it never advances the ledger past the acked
    // interval and never persists a second, higher (or regressed) watermark that a later
    // reuse would collide with. Give a stopped pull room to misbehave, then re-check the
    // log is still the single acked entry.
    tokio::time::sleep(Duration::from_secs(1)).await;
    anyhow::ensure!(
        progress_log(&recorded)? == want,
        "a cancelled pull must settle once at the acked watermark and not keep \
         advancing after cancel; got {:?}",
        progress_log(&recorded)?
    );

    shutdown([task_a], [&ep_b, &ep_a]).await?;
    Ok(())
}

/// A provider that opens honestly, delivers a few real frames, and then sends a
/// `StreamError` MID-STREAM (#1145 review).
///
/// The stage is what makes this distinct. A refusal at the OPEN arrives in the
/// `StreamResponse` (`ok: false`). The same wire code arriving *mid-delivery* takes a
/// different code path, and must keep its type there too: a stringified code matches no
/// `downcast_ref` in the client's verdict, falls through to the catch-all, and scores the
/// peer `Unreachable`. Same code, same meaning, so the same verdict, whichever frame it
/// rides in on.
#[allow(clippy::too_many_arguments)]
async fn serve_then_error_mid_stream(
    mut send: iroh::endpoint::SendStream,
    mut recv: iroh::endpoint::RecvStream,
    eth: &Arc<PrivateKeySigner>,
    stream_dom: &Eip712Domain,
    wire: Arc<Vec<u8>>,
    total_bytes: u64,
    rate: u64,
    error: StreamError,
) -> Result<()> {
    let req = read_stream_request(&mut recv).await?;
    // An HONEST open: ok == true, signed. The peer has proven it is reachable and
    // answering — everything after this is about how it stops.
    let (resp, resp_ext) = signed_response(&req, eth, stream_dom, rate, total_bytes, None)?;
    write_frame(&mut send, &encode_stream_response(&resp, Some(&resp_ext))?)
        .await
        .map_err(|e| anyhow::anyhow!("write response: {e}"))?;
    // Two real frames, well under the voucher accounting interval, so no voucher round trip
    // intrudes and the loop is unambiguously mid-delivery when the error lands. Real bao
    // bytes, not filler: the buyer verifies each chunk group as it decodes, so filler
    // would end the pull as CORRUPTION before the mid-stream error this test is about
    // ever arrived (`wire_frames`).
    for frame in wire_frames(&wire, 2)? {
        write_frame(&mut send, &frame)
            .await
            .map_err(|e| anyhow::anyhow!("write chunk: {e}"))?;
    }
    write_frame(
        &mut send,
        &encode_message(&ClientMessage::StreamError(error))?,
    )
    .await
    .map_err(|e| anyhow::anyhow!("write stream error: {e}"))?;
    // Flush and hold the stream until the peer has read it to the end. Dropping the
    // connection here would RESET the stream, and the requester would see a transport
    // error instead of the frame — which lands in the catch-all and scores
    // `Unreachable`, i.e. it would look exactly like the bug this test is here to
    // catch, for entirely the wrong reason.
    let _ = send.finish();
    let _ = send.stopped().await;
    Ok(())
}

/// Spawn a provider that answers every open as a holder, opens honestly, and then fails the
/// delivery with a mid-stream `StreamError` (see [`serve_then_error_mid_stream`]).
fn spawn_a_mid_stream_error_server(
    ep: iroh::Endpoint,
    a_eth: Arc<PrivateKeySigner>,
    stream_dom: Eip712Domain,
    wire: Arc<Vec<u8>>,
    total_bytes: u64,
    rate: u64,
    error: StreamError,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        while let Some(incoming) = ep.accept().await {
            let Ok(connecting) = incoming.accept() else {
                continue;
            };
            let Ok(conn) = connecting.await else { continue };
            let eth = Arc::clone(&a_eth);
            let dom = stream_dom.clone();
            let err = error.clone();
            let wire = Arc::clone(&wire);
            tokio::spawn(serve_each_stream(conn, move |send, recv| {
                let (eth, dom, wire) = (Arc::clone(&eth), dom.clone(), Arc::clone(&wire));
                let err = err.clone();
                async move {
                    serve_then_error_mid_stream(
                        send,
                        recv,
                        &eth,
                        &dom,
                        wire,
                        total_bytes,
                        rate,
                        err,
                    )
                    .await
                }
            }));
        }
    })
}

/// Where a refusing fixture refuses a voucher-less discovery open.
#[derive(Clone, Copy, PartialEq, Eq)]
enum RefuseDiscovery {
    /// At the open, with a signed refusal: the peer holds nothing, which is
    /// the honest miss.
    AtOpen,
    /// At admission: the peer answers as a holder of the whole blob, and
    /// refuses the pull that adopts the stream at its first proof.
    AtAdmission,
}

/// Spawn an upstream that answers discovery as a holder and REFUSES the paid
/// stream with `error` (#1144): at the admission of an adopted discovery
/// stream, or with a signed `ok: false` answer to an open that pulls through.
/// Used for the codes a real `ClientHandler` will not produce on demand
/// (`InternalError`); the honest-`NotFound` case is driven through a real
/// handler with an empty cache, so the refusal is genuinely earned.
fn spawn_a_refusing_server(
    ep: iroh::Endpoint,
    a_eth: Arc<PrivateKeySigner>,
    stream_dom: Eip712Domain,
    total_bytes: u64,
    rate: u64,
    error: StreamError,
) -> tokio::task::JoinHandle<()> {
    spawn_refusing_server(
        ep,
        a_eth,
        stream_dom,
        (total_bytes, rate),
        error,
        RefuseDiscovery::AtAdmission,
        None,
    )
}

/// Spawn an upstream that holds nothing: it refuses every open, a discovery
/// open included, with a signed `NotFound`.
fn spawn_a_missing_server(
    ep: iroh::Endpoint,
    a_eth: Arc<PrivateKeySigner>,
    stream_dom: Eip712Domain,
    total_bytes: u64,
    rate: u64,
) -> tokio::task::JoinHandle<()> {
    spawn_refusing_server(
        ep,
        a_eth,
        stream_dom,
        (total_bytes, rate),
        StreamError::NotFound,
        RefuseDiscovery::AtOpen,
        None,
    )
}

/// Like [`spawn_a_refusing_server`], but counts all the `cdn/client/v1`
/// streams — the instrument for the candidate-cache negative-cache-interaction
/// test (#1165), which must show this refusing provider streamed to exactly
/// ONCE across two fetches. A pull that adopts its discovery stream opens no
/// other stream.
fn spawn_a_refusing_server_with_counters(
    ep: iroh::Endpoint,
    a_eth: Arc<PrivateKeySigner>,
    stream_dom: Eip712Domain,
    total_bytes: u64,
    rate: u64,
    error: StreamError,
    streams: Arc<AtomicUsize>,
) -> tokio::task::JoinHandle<()> {
    spawn_refusing_server(
        ep,
        a_eth,
        stream_dom,
        (total_bytes, rate),
        error,
        RefuseDiscovery::AtAdmission,
        Some(streams),
    )
}

/// The accept loop of the refusing fixtures: every stream is served by
/// [`serve_refusal`]. `streams` counts the streams.
fn spawn_refusing_server(
    ep: iroh::Endpoint,
    a_eth: Arc<PrivateKeySigner>,
    stream_dom: Eip712Domain,
    (total_bytes, rate): (u64, u64),
    error: StreamError,
    discovery: RefuseDiscovery,
    streams: Option<Arc<AtomicUsize>>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        while let Some(incoming) = ep.accept().await {
            let Ok(connecting) = incoming.accept() else {
                continue;
            };
            let Ok(conn) = connecting.await else { continue };
            let eth = Arc::clone(&a_eth);
            let dom = stream_dom.clone();
            let error = error.clone();
            let streams = streams.clone();
            tokio::spawn(serve_each_stream(conn, move |send, recv| {
                if let Some(streams) = &streams {
                    streams.fetch_add(1, Ordering::SeqCst);
                }
                let (eth, dom, error) = (Arc::clone(&eth), dom.clone(), error.clone());
                async move {
                    serve_refusal(
                        send,
                        recv,
                        (&eth, &dom),
                        (total_bytes, rate),
                        error,
                        discovery,
                    )
                    .await
                }
            }));
        }
    })
}

/// Refuse the client stream with `error` — the wire shape of every
/// `UpstreamRefused` (#1144). A voucher-less discovery open is refused where
/// `discovery` says. Any other open is refused with a signed `ok: false`
/// answer, then finished.
async fn serve_refusal(
    mut send: iroh::endpoint::SendStream,
    mut recv: iroh::endpoint::RecvStream,
    (eth, stream_dom): (&Arc<PrivateKeySigner>, &Eip712Domain),
    (total_bytes, rate): (u64, u64),
    error: StreamError,
    discovery: RefuseDiscovery,
) -> Result<()> {
    let req = read_open(&mut recv).await?;
    if discovery == RefuseDiscovery::AtAdmission {
        let full = Coverage::full(decdn_protocol::num_blocks(total_bytes));
        answer_open(
            &mut send,
            &mut recv,
            &req,
            eth,
            stream_dom,
            rate,
            total_bytes,
            &full,
            error,
        )
        .await?;
        return Ok(());
    }
    refuse_at_open(send, &req, (eth, stream_dom), (total_bytes, rate), error).await
}

/// Answer `req` with a signed refusal (`ok: false`, `error`), then finish the
/// stream.
async fn refuse_at_open(
    mut send: iroh::endpoint::SendStream,
    req: &StreamRequest,
    (eth, stream_dom): (&Arc<PrivateKeySigner>, &Eip712Domain),
    (total_bytes, rate): (u64, u64),
    error: StreamError,
) -> Result<()> {
    let (resp, resp_ext) = signed_response(req, eth, stream_dom, rate, total_bytes, Some(error))?;
    write_frame(&mut send, &encode_stream_response(&resp, Some(&resp_ext))?)
        .await
        .map_err(|e| anyhow::anyhow!("write refusal: {e}"))?;
    let _ = send.finish();
    let _ = send.stopped().await;
    Ok(())
}

/// Spawn an HONEST upstream that serves the real bao wire but SLOWLY: `gap` of
/// wall clock between consecutive `ChunkData` frames (#1134).
///
/// The one shape no other fixture produces, and the regression guard for the
/// whole bounds rewrite. [`serve_wire_paced`] paces by *chunk*, not by
/// time — it never sleeps — so before this, no test moved a transfer past
/// `pull_timeout`, and the old whole-blob deadline (which capped a node's
/// pullable blob size at roughly `pull_timeout × link speed`) could be
/// reintroduced with the suite still green.
fn spawn_a_slow_but_healthy_server(
    ep: iroh::Endpoint,
    a_eth: Arc<PrivateKeySigner>,
    stream_dom: Eip712Domain,
    wire: Vec<u8>,
    total_bytes: u64,
    rate: u64,
    gap: Duration,
) -> tokio::task::JoinHandle<()> {
    let wire = Arc::new(wire);
    tokio::spawn(async move {
        while let Some(incoming) = ep.accept().await {
            let Ok(connecting) = incoming.accept() else {
                continue;
            };
            let Ok(conn) = connecting.await else { continue };
            let eth = Arc::clone(&a_eth);
            let dom = stream_dom.clone();
            let wire = Arc::clone(&wire);
            tokio::spawn(serve_each_stream(conn, move |send, recv| {
                let (eth, dom, wire) = (Arc::clone(&eth), dom.clone(), Arc::clone(&wire));
                async move {
                    serve_wire_paced(send, recv, &eth, &dom, &wire, total_bytes, rate, gap).await
                }
            }));
        }
    })
}

/// Spacing between the empty frames of [`serve_empty_chunks`] — enough that the
/// buyer's read pends, so the receive loop remains preemptible and a wedge is
/// FAILABLE rather than merely unobservable. Three orders of magnitude below the
/// assertion window, so thousands of no-progress frames still arrive inside it.
const EMPTY_CHUNK_GAP: Duration = Duration::from_millis(1);
/// A long INACTIVITY budget for the two #1088 tests. It must be long enough that
/// it cannot rescue the loop within the assertion window below: if the stall
/// bound were what ended an empty-frame stream, these tests would pass without the
/// non-empty check in `ChunkData`'s decode and prove nothing.
const EMPTY_CHUNK_STALL_BUDGET: Duration = Duration::from_secs(30);
/// How long we allow either receive loop to make no progress before declaring the
/// spin. Comfortably under `EMPTY_CHUNK_STALL_BUDGET`, so a pass cannot be an
/// inactivity timeout in disguise; comfortably over a healthy loopback rejection,
/// which is immediate.
const EMPTY_CHUNK_ASSERT_WINDOW: Duration = Duration::from_secs(10);

/// #1088, receive loop (`UpstreamPull::next_chunk`, reached via the pull leg):
/// an upstream that streams empty `ChunkData` frames forever must be rejected AT
/// ONCE, on the frame itself.
///
/// `ChunkData`'s decode has a unit test; this is the one that proves the receive
/// loop fails on the frame it refuses. Drop the non-empty check and an empty frame
/// passes every other guard in the loop (see [`serve_empty_chunks`]) and the fetch
/// spins — so the timeout below, not the `NotFound`, is the assertion.
#[tokio::test(flavor = "multi_thread")]
async fn node_origin_empty_chunk_stream_is_rejected_not_spun_on() -> Result<()> {
    let payload = vec![0x5Eu8; 4096];
    let hash = support::register_payload(&payload);
    let total_bytes = u64::try_from(payload.len()).unwrap_or(u64::MAX);

    let a_sk = fresh_key();
    let a_id = a_sk.public();
    let a_eth = Arc::new(PrivateKeySigner::random());
    let (ep_a, addr_a) = local_endpoint(a_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let task_a = spawn_an_empty_chunk_server(
        ep_a.clone(),
        Arc::clone(&a_eth),
        stream_domain(),
        total_bytes,
        RATE,
    );

    let (ep_b, _) = local_endpoint(fresh_key(), vec![]).await?;
    let b_id = fresh_key().public();
    learn_addr(&ep_b, EndpointAddr::new(a_id).with_ip_addr(addr_a)).await?;

    let local_rep = Arc::new(LocalReputation::new(LocalReputationConfig::default())?);
    let b_metrics = Arc::new(Metrics::new());
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let providers = vec![DhtNodeId::from_bytes(*a_id.as_bytes())];
    let buyer = Arc::new(StubOpener {
        pool_id: B256::repeat_byte(0xE8),
        deposit: U256::from(DEPOSIT_MICRO_USDC),
        signer: Arc::clone(&b_buyer),
        voucher_domain: voucher_dom(),
        recorded: Arc::new(Mutex::new(Vec::new())),
    }) as Arc<dyn PoolOpener>;
    let (origin, _engine, _engine_tmp) = build_origin_with_timeout(
        &ep_b,
        DhtNodeId::from_bytes(*b_id.as_bytes()),
        hash,
        buyer,
        &local_rep,
        &b_metrics,
        providers,
        Duration::from_secs(10),
        EMPTY_CHUNK_STALL_BUDGET,
        0,
    )
    .await;

    let got = tokio::time::timeout(EMPTY_CHUNK_ASSERT_WINDOW, pull(&origin, hash))
        .await
        .map_err(|_| {
            anyhow::anyhow!(
                "the receive loop never returned: it spun on empty ChunkData frames, \
             which advance neither the byte total nor the voucher cadence (#1088)"
            )
        })?
        .map_err(|e| anyhow::anyhow!("fetch: {e}"))?;
    anyhow::ensure!(
        matches!(got, Pulled::Missed),
        "an empty-chunk stream must not surface bytes (NotFound)"
    );
    assert_counter(&b_metrics, "node_pull_attempts_total", 1)?;
    // The rejection came from the FRAME (`validate`), not from the inactivity
    // deadline eventually rescuing the loop — which is the whole distinction this
    // test exists to make.
    assert_counter(&b_metrics, "node_pull_stalled_total", 0)?;
    assert_counter(&b_metrics, "node_pull_success_total", 0)?;

    shutdown([task_a], [&ep_b, &ep_a]).await?;
    Ok(())
}

/// #1797: an upstream that opens honestly and then goes SILENT mid-stream must be
/// abandoned on the THROUGHPUT FLOOR — classified as a stall, but NON-ATTRIBUTABLE.
///
/// This test separates `PullStalled` from `PullTimeout` as METRICS, and pins that
/// neither scores the peer:
///
/// - `PullTimeout` is the floor firing before the first byte — our own budget, which
///   scales with blob size, so it must not tar the peer;
///   `node_origin_pull_falls_through_a_stalled_candidate` pins that exoneration.
/// - `PullStalled` is the floor firing after bytes have flowed. Under #1797 it is
///   ALSO non-attributable: a stream that falls below the floor may be slow for
///   reasons the peer cannot be blamed for, and a throughput signal is spoofable, so
///   it is metered and the `(peer, hash)` pair is suppressed but reputation is left
///   untouched.
///
/// So the two differ only in which counter increments; the score stays neutral either
/// way.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::too_many_lines)] // multi-node fixture setup, like its siblings above
async fn node_origin_mid_stream_silence_does_not_score_stalled_upstream() -> Result<()> {
    // Advertise a big blob but send only a few frames, so the receive loop is left
    // genuinely waiting for the rest.
    let payload = vec![0x7Du8; PAYLOAD_LEN];
    let hash = support::register_payload(&payload);
    let total_bytes = u64::try_from(PAYLOAD_LEN).unwrap_or(u64::MAX);

    let a_sk = fresh_key();
    let a_id = a_sk.public();
    let a_eth = Arc::new(PrivateKeySigner::random());
    let (ep_a, addr_a) = local_endpoint(a_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    // Three 1 KiB frames: real progress (so this is unambiguously a MID-stream
    // stall, not an open-stage one), but far under the voucher accounting interval, so
    // no voucher round trip intrudes on the silence that follows.
    let task_a = spawn_a_mid_stream_silent_server(
        ep_a.clone(),
        Arc::clone(&a_eth),
        stream_domain(),
        Arc::new(honest_bao_wire(&payload)?),
        total_bytes,
        RATE,
        3,
    );

    let (ep_b, _) = local_endpoint(fresh_key(), vec![]).await?;
    let b_id = fresh_key().public();
    learn_addr(&ep_b, EndpointAddr::new(a_id).with_ip_addr(addr_a)).await?;

    let local_rep = Arc::new(LocalReputation::new(LocalReputationConfig::default())?);
    let b_metrics = Arc::new(Metrics::new());
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let providers = vec![DhtNodeId::from_bytes(*a_id.as_bytes())];
    let buyer = Arc::new(StubOpener {
        pool_id: B256::repeat_byte(0xD1),
        deposit: U256::from(DEPOSIT_MICRO_USDC),
        signer: Arc::clone(&b_buyer),
        voucher_domain: voucher_dom(),
        recorded: Arc::new(Mutex::new(Vec::new())),
    }) as Arc<dyn PoolOpener>;
    let (origin, _engine, _engine_tmp) = build_origin_with_timeout(
        &ep_b,
        DhtNodeId::from_bytes(*b_id.as_bytes()),
        hash,
        buyer,
        &local_rep,
        &b_metrics,
        providers,
        // A GENEROUS open budget against a SHORT stall budget — the reverse of the
        // open-stage stall test. If the two were interchangeable the peer would be
        // exonerated by the wrong bound; sizing them this way means only the
        // inactivity deadline can be what ends this pull.
        Duration::from_secs(20),
        Duration::from_secs(2),
        0,
    )
    .await;

    let got = tokio::time::timeout(Duration::from_secs(30), pull(&origin, hash))
        .await
        .map_err(|_| anyhow::anyhow!("a mid-stream-silent upstream was never abandoned (#1134)"))?
        .map_err(|e| anyhow::anyhow!("fetch: {e}"))?;
    anyhow::ensure!(
        matches!(got, Pulled::Missed),
        "a stalled delivery must not surface bytes (NotFound)"
    );

    // The stall was CLASSIFIED as a stall, not as our own deadline firing.
    assert_counter(&b_metrics, "node_pull_stalled_total", 1)?;
    assert_counter(&b_metrics, "node_pull_timeout_total", 0)?;
    // …but NOT scored (#1797): a throughput-floor abort is requester-local policy, the same
    // non-attributable class as `PullTimeout`. No `Unreachable` outcome is recorded.
    assert_counter(&b_metrics, "node_pull_unreachable_total", 0)?;
    assert_counter(&b_metrics, "node_pull_voucher_rejected_total", 0)?;
    assert_counter(&b_metrics, "node_pull_corruption_total", 0)?;

    // The local score is untouched — the peer keeps its neutral default.
    anyhow::ensure!(
        (local_rep.score(a_eth.address()) - 0.5).abs() < 1e-9,
        "a mid-stream stall must NOT move the local score off neutral (#1797), got {}",
        local_rep.score(a_eth.address())
    );

    shutdown([task_a], [&ep_b, &ep_a]).await?;
    Ok(())
}

/// The mirror image of the test above, and the line between them is which METRIC the abort
/// increments: a peer that never sent a FIRST byte is classified `PullTimeout`, not
/// `PullStalled` (#1145 review, #1797). Neither scores the peer.
///
/// The split at the first byte is about attribution language, not reputation. Before the
/// first byte the throughput floor is measuring the server's TIME TO FIRST BYTE, which scales
/// with blob size, because the serve path writes the `StreamResponse` and only then
/// materialises the whole bao wire encoding (`export_bao_range`) before it can emit chunk #1.
///
/// So a 1 GiB blob — the default `max_blob_size_mb` — read off a cold disk, or served by a
/// node already streaming to several peers, can exceed the 20 s default window doing exactly
/// what it was asked. That wait is our own budget, not the peer's fault, so it counts as
/// `PullTimeout`.
///
/// Under #1797 the post-first-byte case (`PullStalled`) is ALSO non-attributable, so the two
/// verdicts differ only in which counter increments — this test pins the `PullTimeout` half,
/// its sibling above pins the `PullStalled` half, and both assert the score stays neutral.
///
/// Zero prefix chunks is the entire fixture. Its sibling above sends three; the two together
/// pin the metric boundary at exactly one byte.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::too_many_lines)] // multi-node fixture setup, like its siblings above
async fn node_origin_a_silent_first_byte_is_our_deadline_not_the_peers_fault() -> Result<()> {
    let payload = vec![0x7Eu8; PAYLOAD_LEN];
    let hash = support::register_payload(&payload);
    let total_bytes = u64::try_from(PAYLOAD_LEN).unwrap_or(u64::MAX);

    let a_sk = fresh_key();
    let a_id = a_sk.public();
    let a_eth = Arc::new(PrivateKeySigner::random());
    let (ep_a, addr_a) = local_endpoint(a_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    // ZERO chunks: a signed, honest `StreamResponse`, and then nothing — the shape of a
    // server still grinding through a large `export_bao_range`.
    let task_a = spawn_a_mid_stream_silent_server(
        ep_a.clone(),
        Arc::clone(&a_eth),
        stream_domain(),
        Arc::new(honest_bao_wire(&payload)?),
        total_bytes,
        RATE,
        0,
    );

    let (ep_b, _) = local_endpoint(fresh_key(), vec![]).await?;
    let b_id = fresh_key().public();
    learn_addr(&ep_b, EndpointAddr::new(a_id).with_ip_addr(addr_a)).await?;

    let local_rep = Arc::new(LocalReputation::new(LocalReputationConfig::default())?);
    let b_metrics = Arc::new(Metrics::new());
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let providers = vec![DhtNodeId::from_bytes(*a_id.as_bytes())];
    let buyer = Arc::new(StubOpener {
        pool_id: B256::repeat_byte(0x7E),
        deposit: U256::from(DEPOSIT_MICRO_USDC),
        signer: Arc::clone(&b_buyer),
        voucher_domain: voucher_dom(),
        recorded: Arc::new(Mutex::new(Vec::new())),
    }) as Arc<dyn PoolOpener>;
    let (origin, _engine, _engine_tmp) = build_origin_with_timeout(
        &ep_b,
        DhtNodeId::from_bytes(*b_id.as_bytes()),
        hash,
        buyer,
        &local_rep,
        &b_metrics,
        providers,
        // A generous OPEN budget, so the open stage is provably not what ends this: the peer
        // does answer, promptly and correctly. Only the first-chunk wait can be what fires.
        Duration::from_secs(20),
        Duration::from_secs(2),
        0,
    )
    .await;

    let got = tokio::time::timeout(Duration::from_secs(30), pull(&origin, hash))
        .await
        .map_err(|_| anyhow::anyhow!("a silent upstream was never abandoned"))?
        .map_err(|e| anyhow::anyhow!("fetch: {e}"))?;
    anyhow::ensure!(
        matches!(got, Pulled::Missed),
        "a first-byte timeout must not surface bytes (NotFound)"
    );

    // Classified as OUR deadline, not as the peer stalling.
    assert_counter(&b_metrics, "node_pull_timeout_total", 1)?;
    assert_counter(&b_metrics, "node_pull_stalled_total", 0)?;

    // Unscored, but NOT ignored (#1145 review). A SECOND miss must not reach this peer
    // again: exonerating it and doing nothing are different things, and doing nothing left
    // the cheapest griefer in the protocol unanswered — open honestly, accept the stream,
    // send nothing, stay top-ranked, and burn a full budget on every miss forever at no
    // cost. Suppression is reputation-neutral, so it costs an honest-but-slow peer one TTL
    // and costs a silent one its free lunch.
    //
    // If the suppression is removed this counter reaches 2: the peer is re-selected and
    // re-waited-on, which is the bug.
    let again = tokio::time::timeout(Duration::from_secs(30), pull(&origin, hash))
        .await
        .map_err(|_| anyhow::anyhow!("the second fetch never returned"))?
        .map_err(|e| anyhow::anyhow!("second fetch: {e}"))?;
    anyhow::ensure!(matches!(again, Pulled::Missed), "still no bytes");
    assert_counter(&b_metrics, "node_pull_timeout_total", 1)?;

    // And still NOT scored — the assertion that matters. This peer answered honestly and
    // may simply be a slow disk with a big blob.
    assert_counter(&b_metrics, "node_pull_unreachable_total", 0)?;
    anyhow::ensure!(
        (local_rep.score(a_eth.address()) - 0.5).abs() < f64::EPSILON,
        "the local score must stay neutral, got {}",
        local_rep.score(a_eth.address())
    );

    shutdown([task_a], [&ep_b, &ep_a]).await?;
    Ok(())
}

/// #1145 review — a `StreamError` that arrives MID-STREAM must be judged by its wire code,
/// exactly as one that arrives at the open is (#1144).
///
/// A mid-stream receive site that does `bail!("stream failed: {e:?}")` throws the typed
/// code away. The resulting error matches no sentinel in the client's `verdict` and
/// lands in the catch-all, scoring the peer `Unreachable` — so a node that honestly
/// reports `NotFound` after an eviction race mid-delivery is punished exactly as hard as
/// a dead one. #1144 is the same failure at the open stage.
///
/// Driven through the REAL receive loop against a real upstream that opens honestly and
/// then errors, so the assertion is on what the loop actually raises. Asserting on
/// `verdict`'s ladder alone would pass with a `bail!` at the receive site — the
/// classifier is not where that fault lies.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::too_many_lines)] // multi-node fixture setup, like its siblings above
async fn node_origin_mid_stream_refusal_is_metered_not_scored() -> Result<()> {
    let payload = vec![0x8Bu8; PAYLOAD_LEN];
    let hash = support::register_payload(&payload);
    let total_bytes = u64::try_from(PAYLOAD_LEN).unwrap_or(u64::MAX);

    let a_sk = fresh_key();
    let a_id = a_sk.public();
    let a_eth = Arc::new(PrivateKeySigner::random());
    let (ep_a, addr_a) = local_endpoint(a_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    // `NotFound` mid-stream: the eviction-race shape. An honest answer from a reachable
    // peer, and the one whose mis-scoring #1144 was filed about.
    let task_a = spawn_a_mid_stream_error_server(
        ep_a.clone(),
        Arc::clone(&a_eth),
        stream_domain(),
        Arc::new(honest_bao_wire(&payload)?),
        total_bytes,
        RATE,
        StreamError::NotFound,
    );

    let (ep_b, _) = local_endpoint(fresh_key(), vec![]).await?;
    let b_id = fresh_key().public();
    learn_addr(&ep_b, EndpointAddr::new(a_id).with_ip_addr(addr_a)).await?;

    let local_rep = Arc::new(LocalReputation::new(LocalReputationConfig::default())?);
    let b_metrics = Arc::new(Metrics::new());
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let providers = vec![DhtNodeId::from_bytes(*a_id.as_bytes())];
    let buyer = Arc::new(StubOpener {
        pool_id: B256::repeat_byte(0x8B),
        deposit: U256::from(DEPOSIT_MICRO_USDC),
        signer: Arc::clone(&b_buyer),
        voucher_domain: voucher_dom(),
        recorded: Arc::new(Mutex::new(Vec::new())),
    }) as Arc<dyn PoolOpener>;
    let (origin, _engine, _engine_tmp) = build_origin_with_timeout(
        &ep_b,
        DhtNodeId::from_bytes(*b_id.as_bytes()),
        hash,
        buyer,
        &local_rep,
        &b_metrics,
        providers,
        // Both budgets generous: the error must be what ends this pull, not a deadline.
        // Sized so a regression cannot pass by accidentally timing out into an exonerating
        // `PullTimeout` arm instead.
        Duration::from_secs(20),
        Duration::from_secs(20),
        0,
    )
    .await;

    let got = tokio::time::timeout(Duration::from_secs(30), pull(&origin, hash))
        .await
        .map_err(|_| anyhow::anyhow!("a mid-stream refusal never ended the pull"))?
        .map_err(|e| anyhow::anyhow!("fetch: {e}"))?;
    anyhow::ensure!(
        matches!(got, Pulled::Missed),
        "a refused delivery must not surface bytes (NotFound)"
    );

    // Classified as a REFUSAL — which is only possible if the receive loop kept the wire
    // code. With the code stringified, this counter stays 0. The pull leg waits out a
    // refusal of its sole holder as backpressure (#2178), so it may ask again.
    anyhow::ensure!(
        counter_value(&b_metrics, "node_pull_refused_total")? >= 1,
        "the mid-stream refusal must be metered as a refusal"
    );
    // …and NOT as an unreachable peer. This is the assertion the bug fails: a stringified
    // mid-stream error falls to the catch-all, and the catch-all scores `Unreachable`.
    assert_counter(&b_metrics, "node_pull_unreachable_total", 0)?;
    assert_counter(&b_metrics, "node_pull_stalled_total", 0)?;

    // The local score stays untouched: the peer answered honestly.
    // The mirror of the stall test's `< 0.5`: a stall drops the score below neutral, an
    // honest refusal must not touch it.
    anyhow::ensure!(
        local_rep.score(a_eth.address()) >= 0.5,
        "an honest mid-stream refusal must leave the local score neutral, got {}",
        local_rep.score(a_eth.address())
    );

    shutdown([task_a], [&ep_b, &ep_a]).await?;
    Ok(())
}

/// #1145 — a non-`VoucherRejected` `StreamError` arriving in reply to the CLOSING VOUCHER
/// lands in the client's `voucher_rejection`, which must keep the typed wire code:
/// stringifying it lets an honest `NotFound` load shed fall through every downcast to the
/// `Unreachable` catch-all — scoring a reachable, honestly-answering peer as a dead node.
///
/// Driven through the REAL path (the server delivers the whole payload, reads the closing
/// voucher, then replies `NotFound`), because, as the mid-stream sibling spells out, an
/// assertion against `verdict`'s ladder would pass with a `bail!("{e:?}")` at the
/// receive site: the classifier is not where the fault lies. `node_pull_refused_total` is
/// reachable only if the receive loop kept the wire code as `UpstreamRefused`.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::too_many_lines)] // multi-node fixture setup, like its siblings above
async fn node_origin_an_ack_wait_refusal_is_metered_not_scored() -> Result<()> {
    // A single-bao-group payload (≤ 16 KiB): its bao wire equals the raw content, so serving raw
    // bytes matches `expected_wire_bytes` and exactly ONE closing voucher fires — after every
    // chunk has arrived. The server can then read that single voucher and reply, with no
    // mid-stream voucher racing the chunk writes into the ack wait (the #857 test's fixture size).
    let payload = vec![0x4Du8; 4096];
    let hash = support::register_payload(&payload);

    let a_sk = fresh_key();
    let a_id = a_sk.public();
    let a_eth = Arc::new(PrivateKeySigner::random());
    let (ep_a, addr_a) = local_endpoint(a_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    // `NotFound` in reply to the voucher: a load shed from a reachable peer, the code a
    // stringifying ack-wait catch-all would misread as `Unreachable`.
    let task_a = spawn_a_voucher_erroring_server(
        ep_a.clone(),
        Arc::clone(&a_eth),
        stream_domain(),
        payload.clone(),
        RATE,
        StreamError::NotFound,
    );

    let (ep_b, _) = local_endpoint(fresh_key(), vec![]).await?;
    let b_id = fresh_key().public();
    learn_addr(&ep_b, EndpointAddr::new(a_id).with_ip_addr(addr_a)).await?;

    let local_rep = Arc::new(LocalReputation::new(LocalReputationConfig::default())?);
    let b_metrics = Arc::new(Metrics::new());
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let providers = vec![DhtNodeId::from_bytes(*a_id.as_bytes())];
    let buyer = Arc::new(StubOpener {
        pool_id: B256::repeat_byte(0x4D),
        deposit: U256::from(DEPOSIT_MICRO_USDC),
        signer: Arc::clone(&b_buyer),
        voucher_domain: voucher_dom(),
        recorded: Arc::new(Mutex::new(Vec::new())),
    }) as Arc<dyn PoolOpener>;
    let (origin, _engine, _engine_tmp) = build_origin_with_timeout(
        &ep_b,
        DhtNodeId::from_bytes(*b_id.as_bytes()),
        hash,
        buyer,
        &local_rep,
        &b_metrics,
        providers,
        // Generous budgets: the refusal must end this pull, not a deadline.
        Duration::from_secs(20),
        Duration::from_secs(20),
        0,
    )
    .await;

    let got = tokio::time::timeout(Duration::from_secs(30), pull(&origin, hash))
        .await
        .map_err(|_| anyhow::anyhow!("an ack-wait refusal never ended the pull"))?
        .map_err(|e| anyhow::anyhow!("fetch: {e}"))?;
    // Bytes that verified before the refusal stay in the store, so the pull
    // may fill; the guarantee here is the peer's score and the metering.
    let _ = got;

    // Metered as a REFUSAL — only possible if the client kept the wire code
    // as `UpstreamRefused`.
    anyhow::ensure!(
        counter_value(&b_metrics, "node_pull_refused_total")? >= 1,
        "the ack-wait refusal must be metered as a refusal"
    );
    // …and NOT as an unreachable peer. This is the assertion a stringified code fails.
    assert_counter(&b_metrics, "node_pull_unreachable_total", 0)?;
    assert_counter(&b_metrics, "node_pull_stalled_total", 0)?;
    // The peer answered honestly, so its local score is untouched.
    anyhow::ensure!(
        local_rep.score(a_eth.address()) >= 0.5,
        "an honest ack-wait refusal must leave the local score neutral, got {}",
        local_rep.score(a_eth.address())
    );

    shutdown([task_a], [&ep_b, &ep_a]).await?;
    Ok(())
}

/// #1145 review — a WEDGED provider must be skipped for ALL hashes until its suppression
/// window elapses, not just the one that wedged it. The `(peer, hash)` negative-cache entry the
/// wedge writes covers only the same blob for 30s; the provider-wide `wedged_providers` entry
/// (held for `WEDGED_PROVIDER_SUPPRESSION_SECS`) is what a miss for a DIFFERENT blob needs.
/// Without it the only peer-keyed SUPPRESSION is that 30s (peer, hash) entry, which does not
/// cover a different blob, so the next miss re-selects the provider and re-wedges it.
///
/// Fail-on-revert: drop the `provider_is_wedged` filter in `open_and_rank` and the second
/// pull re-selects A, re-wedging it — `node_pull_pool_wedged_total` becomes 2, not 1.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::too_many_lines)]
async fn node_origin_a_wedged_provider_is_skipped_for_other_hashes() -> Result<()> {
    // Two distinct blobs the same provider advertises (single-bao-group, so the closing
    // voucher fires cleanly — see the ack-wait test).
    let payload1 = vec![0x11u8; 4096];
    let payload2 = vec![0x22u8; 4096];
    let hash1 = support::register_payload(&payload1);
    let hash2 = support::register_payload(&payload2);

    let a_sk = fresh_key();
    let a_id = a_sk.public();
    let a_eth = Arc::new(PrivateKeySigner::random());
    let (ep_a, addr_a) = local_endpoint(a_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    // A rejects every closing voucher with `AmountRegression` → wedges on any pull it is
    // selected for. The server loops, so it handles both pulls.
    let task_a = spawn_a_voucher_rejecting_server(
        ep_a.clone(),
        Arc::clone(&a_eth),
        stream_domain(),
        payload1.clone(),
        RATE,
        VoucherRejectReason::AmountRegression,
    );

    let (ep_b, _) = local_endpoint(fresh_key(), vec![]).await?;
    let b_id = fresh_key().public();
    let b_dht = DhtNodeId::from_bytes(*b_id.as_bytes());
    let a_dht = DhtNodeId::from_bytes(*a_id.as_bytes());
    // A is a live, reachable candidate for both hashes — the filter, not a failed open,
    // must be what keeps A out of the second pull.
    learn_addr(&ep_b, EndpointAddr::new(a_id).with_ip_addr(addr_a)).await?;

    let local_rep = Arc::new(LocalReputation::new(LocalReputationConfig::default())?);
    let b_metrics = Arc::new(Metrics::new());
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let buyer = Arc::new(StubOpener {
        pool_id: B256::repeat_byte(0xA1),
        deposit: U256::from(DEPOSIT_MICRO_USDC),
        signer: Arc::clone(&b_buyer),
        voucher_domain: voucher_dom(),
        recorded: Arc::new(Mutex::new(Vec::new())),
    }) as Arc<dyn PoolOpener>;
    let (origin, _engine, _engine_tmp) = build_origin_multi_hash(
        &ep_b,
        b_dht,
        &[hash1, hash2],
        buyer,
        &local_rep,
        &b_metrics,
        &[a_dht],
        Duration::from_secs(20),
        Duration::from_secs(20),
    )
    .await;

    // Pull 1 (hash1): A wedges its lane. One wedge event.
    let got1 = tokio::time::timeout(Duration::from_secs(30), pull(&origin, hash1))
        .await
        .map_err(|_| anyhow::anyhow!("pull 1 never ended"))?
        .map_err(|e| anyhow::anyhow!("pull 1: {e}"))?;
    // The bytes verified before the wedging voucher stay in the store, so pull
    // 1 may fill; what matters is the one wedge it records.
    let _ = got1;
    assert_counter(&b_metrics, "node_pull_pool_wedged_total", 1)?;

    // Pull 2 (hash2, a DIFFERENT blob): A is wedged provider-wide, so `open_and_rank` must skip
    // it. With no other provider, the pull finds no candidate and returns NotFound WITHOUT
    // re-selecting A — so no second wedge.
    let got2 = tokio::time::timeout(Duration::from_secs(30), pull(&origin, hash2))
        .await
        .map_err(|_| anyhow::anyhow!("pull 2 never ended"))?
        .map_err(|e| anyhow::anyhow!("pull 2: {e}"))?;
    anyhow::ensure!(
        matches!(got2, Pulled::Missed),
        "pull 2 must find no candidate"
    );
    // The load-bearing assertion: still ONE wedge, not two. A re-selected-and-re-wedged
    // provider would tick this to 2 — which is exactly what dropping the filter does.
    assert_counter(&b_metrics, "node_pull_pool_wedged_total", 1)?;

    shutdown([task_a], [&ep_b, &ep_a]).await?;
    Ok(())
}

/// #1145 review — a `VoucherRejected` arriving MID-STREAM is the same event as one arriving
/// in reply to a voucher, and must get the same lane remedy.
///
/// The client maps a `StreamError` on an open stream through `voucher_rejection`, which
/// turns a `VoucherRejected` into `UpstreamVoucherRejected` wherever it lands and any other
/// `StreamError` into `UpstreamRefused` (#1484). A `VoucherRejected` treated as a plain
/// refusal outside a voucher round trip would skip the entire lane remedy.
///
/// The consequence is the one the drained-pool test exists to prevent, reached by another
/// road: without the wedge the next miss re-selects the same provider, and this node
/// re-presents a voucher it cannot honour on every pull — logging a `debug!` invisible at the
/// default `RUST_LOG=info`.
///
/// Driven through the REAL receive loop, for the reason the sibling test above spells out: an
/// assertion against `verdict`'s ladder alone would pass with a stringified code,
/// because the classifier is not where the fault would lie. The counter that proves the
/// remedy ran is `node_pull_pool_wedged_total` — reachable only if the code survived the
/// receive loop AND the client's verdict unwrapped it back out of the refusal.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::too_many_lines)] // multi-node fixture setup, like its siblings above
async fn node_origin_a_mid_stream_voucher_rejection_still_reaches_the_lane_remedy() -> Result<()> {
    let payload = vec![0x9Cu8; PAYLOAD_LEN];
    let hash = support::register_payload(&payload);
    let total_bytes = u64::try_from(PAYLOAD_LEN).unwrap_or(u64::MAX);

    let a_sk = fresh_key();
    let a_id = a_sk.public();
    let a_eth = Arc::new(PrivateKeySigner::random());
    let (ep_a, addr_a) = local_endpoint(a_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    // A `VoucherRejected` OUTSIDE a voucher round trip: the same code the drained-pool
    // test drives through the ack wait, arriving on the other road.
    let task_a = spawn_a_mid_stream_error_server(
        ep_a.clone(),
        Arc::clone(&a_eth),
        stream_domain(),
        Arc::new(honest_bao_wire(&payload)?),
        total_bytes,
        RATE,
        StreamError::VoucherRejected {
            reason: VoucherRejectReason::SpendingCapExhausted,
            bundle: None,
        },
    );

    let (ep_b, _) = local_endpoint(fresh_key(), vec![]).await?;
    let b_id = fresh_key().public();
    learn_addr(&ep_b, EndpointAddr::new(a_id).with_ip_addr(addr_a)).await?;

    let local_rep = Arc::new(LocalReputation::new(LocalReputationConfig::default())?);
    let b_metrics = Arc::new(Metrics::new());
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let providers = vec![DhtNodeId::from_bytes(*a_id.as_bytes())];
    let buyer = Arc::new(StubOpener {
        pool_id: B256::repeat_byte(0x9C),
        deposit: U256::from(DEPOSIT_MICRO_USDC),
        signer: Arc::clone(&b_buyer),
        voucher_domain: voucher_dom(),
        recorded: Arc::new(Mutex::new(Vec::new())),
    }) as Arc<dyn PoolOpener>;
    let (origin, _engine, _engine_tmp) = build_origin_with_timeout(
        &ep_b,
        DhtNodeId::from_bytes(*b_id.as_bytes()),
        hash,
        buyer,
        &local_rep,
        &b_metrics,
        providers,
        // Generous, as above: the rejection must be what ends this pull, not a deadline.
        Duration::from_secs(20),
        Duration::from_secs(20),
        0,
    )
    .await;

    let got = tokio::time::timeout(Duration::from_secs(30), pull(&origin, hash))
        .await
        .map_err(|_| anyhow::anyhow!("a mid-stream voucher rejection never ended the pull"))?
        .map_err(|e| anyhow::anyhow!("fetch: {e}"))?;
    anyhow::ensure!(
        matches!(got, Pulled::Missed),
        "a rejected voucher must not surface bytes (NotFound)"
    );

    // The remedy ran: this is reachable only if the receive loop kept the wire code AND
    // the client's verdict judged it by its voucher reason rather than as a bare refusal.
    // With the bug, it is `node_pull_refused_total` that ticks and this stays 0 — the
    // lane is left in the store to be handed back on every subsequent miss.
    assert_counter(&b_metrics, "node_pull_pool_wedged_total", 1)?;
    assert_counter(&b_metrics, "node_pull_voucher_rejected_total", 1)?;
    assert_counter(&b_metrics, "node_pull_refused_total", 0)?;

    // Our payment fault, not the peer's: it is not scored.
    assert_counter(&b_metrics, "node_pull_unreachable_total", 0)?;
    anyhow::ensure!(
        (local_rep.score(a_eth.address()) - 0.5).abs() < f64::EPSILON,
        "the provider's score must stay neutral, got {}",
        local_rep.score(a_eth.address())
    );

    shutdown([task_a], [&ep_b, &ep_a]).await?;
    Ok(())
}

/// #1145 review — the deadline formula must budget the STALL stage, or a peer that goes
/// silent mid-stream starves the fallback loop exactly as an unbudgeted pool open would.
///
/// A candidate costs three sequential stages — pool open, stream open, then streaming.
/// A stage left out of `outer_pull_deadline` lets early candidates burn a budget the outer
/// clock does not allow for, and the loop dies before reaching the last one. This test
/// covers the stall window; #859 and #1143 cover the stream open and the pool open.
///
/// The existing starvation guard (`a_wedged_pool_open_does_not_starve_the_candidate_loop`)
/// cannot catch it: its candidates wedge at the pool OPEN, so they never reach the
/// streaming stage whose budget is in question. Its candidates cost
/// `POOL_OPEN_CALLER_BUDGET` each; these cost `POOL_OPEN_CALLER_BUDGET + open + stall`.
///
/// # What this does and does NOT guard
///
/// It guards the BEHAVIOUR: a candidate that goes silent mid-stream is abandoned on the
/// stall bound and the loop moves on, twice over, and still delivers from candidate #3.
///
/// It does NOT pin the deadline ARITHMETIC, and saying so is the whole point of this
/// paragraph — a comment claiming otherwise would be the same false claim this review
/// round was convened to remove. Verified by experiment: reverting `outer_pull_deadline`
/// to the two-term formula leaves this test GREEN. It cannot be otherwise at any
/// affordable runtime. The reverted budget still allows `(5 + per) × 3 + 10` ≥ 28 s, so to
/// starve the loop the silent candidates must burn more than that between them — which
/// means a stall budget of ~15 s and a test that sleeps for half a minute.
///
/// The arithmetic is pinned exactly, exhaustively and instantly by
/// `selection::outer_pull_deadline_exceeds_what_every_candidate_can_actually_cost`, which
/// sweeps `per × stall` and asserts the derived deadline against an independently computed
/// worst case. That test DOES fail on revert. This one is its end-to-end companion, not
/// its substitute.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::too_many_lines)] // multi-node fixture setup, like its siblings above
async fn silent_upstreams_do_not_starve_the_candidate_loop() -> Result<()> {
    // Budgets sized so the two silent candidates are abandoned on their own STALL
    // bound with room to spare under `cargo llvm-cov` instrumentation on a 4-core
    // runner — a budget too tight for that load lets them starve the outer deadline
    // before the healthy fallback is dialled, and the stall counter reads `0`. `5s`
    // keeps the shape (three sequential bounded stages per candidate) at a `77.5s`
    // outer deadline, which is what `selection::outer_pull_deadline` requires and
    // what the `.config/nextest.toml` cap for this package is sized around (#1826).
    let per_candidate = Duration::from_secs(5);
    let stall_budget = Duration::from_secs(5);

    let payload = vec![0x5Eu8; PAYLOAD_LEN];
    let hash = support::register_payload(&payload);
    let total_bytes = u64::try_from(PAYLOAD_LEN).unwrap_or(u64::MAX);

    // --- Two candidates that open honestly, deliver 3 frames, then go silent. ---
    let s1_sk = fresh_key();
    let s1_id = s1_sk.public();
    let s1_eth = Arc::new(PrivateKeySigner::random());
    let (ep_s1, addr_s1) = local_endpoint(s1_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let wire = Arc::new(honest_bao_wire(&payload)?);
    let task_s1 = spawn_a_mid_stream_silent_server(
        ep_s1.clone(),
        Arc::clone(&s1_eth),
        stream_domain(),
        Arc::clone(&wire),
        total_bytes,
        STALL_RATE,
        3,
    );

    let s2_sk = fresh_key();
    let s2_id = s2_sk.public();
    let s2_eth = Arc::new(PrivateKeySigner::random());
    let (ep_s2, addr_s2) = local_endpoint(s2_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let task_s2 = spawn_a_mid_stream_silent_server(
        ep_s2.clone(),
        Arc::clone(&s2_eth),
        stream_domain(),
        Arc::clone(&wire),
        total_bytes,
        STALL_RATE,
        3,
    );

    // --- Candidate #3: healthy, and the one the loop must actually reach. -------
    let a_sk = fresh_key();
    let a_id = a_sk.public();
    let a_eth = Arc::new(PrivateKeySigner::random());
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let pool_id = B256::repeat_byte(0xC7);
    let (cache_a, hash_a, _tmp_a) = cache_with_blob(&payload).await?;
    anyhow::ensure!(hash_a == hash, "fixture hash mismatch");
    let store_a = Arc::new(MemoryPoolStateStore::new());
    store_a.record(&LaneState::hydrate(
        pool_id,
        b_buyer.address(),
        a_eth.address(),
        U256::from(DEPOSIT_MICRO_USDC),
        u64::MAX,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    ))?;
    let a_metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&a_metrics);
    let domains = HandlerDomains {
        stream_dom: stream_domain(),
        voucher: voucher_dom(),
        binding: binding_dom(),
    };
    let handler_a = build_handler_full(
        a_id,
        &a_eth,
        &a_metrics,
        limiter,
        cache_a,
        store_a as Arc<dyn PoolStateStore>,
        RATE,
        &domains,
        16,
    )?;
    let (ep_a, addr_a) = local_endpoint(a_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let task_a = spawn_a_server(ep_a.clone(), handler_a);

    // --- Node B: the requester. ------------------------------------------------
    let b_sk = fresh_key();
    let b_id = b_sk.public();
    let (ep_b, _addr_b) = local_endpoint(b_sk, vec![]).await?;
    for (id, addr) in [(s1_id, addr_s1), (s2_id, addr_s2), (a_id, addr_a)] {
        learn_addr(&ep_b, EndpointAddr::new(id).with_ip_addr(addr)).await?;
    }

    let local_rep = Arc::new(LocalReputation::new(LocalReputationConfig::default())?);
    let b_metrics = Arc::new(Metrics::new());
    let s1_dht = DhtNodeId::from_bytes(*s1_id.as_bytes());
    let s2_dht = DhtNodeId::from_bytes(*s2_id.as_bytes());
    let a_dht = DhtNodeId::from_bytes(*a_id.as_bytes());
    let mut operators = HashMap::new();
    operators.insert(s1_dht, s1_eth.address());
    operators.insert(s2_dht, s2_eth.address());
    operators.insert(a_dht, a_eth.address());

    let buyer = Arc::new(StubOpener {
        pool_id,
        deposit: U256::from(DEPOSIT_MICRO_USDC),
        signer: Arc::clone(&b_buyer),
        voucher_domain: voucher_dom(),
        recorded: Arc::new(Mutex::new(Vec::new())),
    }) as Arc<dyn PoolOpener>;

    // Both silent candidates quote the cheaper `STALL_RATE`, so they rank ahead of A
    // (`RATE`). Order is PINNED via a seeded candidate cache: RTT is a multiplicative ranker
    // term, so a loaded runner's live-open jitter could otherwise float A ahead of a
    // silent candidate, deliver from A first, and leave that candidate untried (one
    // stall or none, flake). See `build_origin_seeded_ranking`.
    let (origin, engine, _engine_tmp) = build_origin_seeded_ranking(
        &ep_b,
        DhtNodeId::from_bytes(*b_id.as_bytes()),
        hash,
        buyer,
        &local_rep,
        &b_metrics,
        &[(s1_dht, STALL_RATE), (s2_dht, STALL_RATE), (a_dht, RATE)],
        operators,
        per_candidate,
        stall_budget,
    )
    .await;

    // The REAL production deadline, derived exactly as the runtime derives it. This is the
    // whole point: an assertion against a generously hand-picked number would pass with a
    // formula that cannot reach candidate #3 in production.
    let fetched = tokio::time::timeout(
        outer_pull_deadline(per_candidate, stall_budget),
        pull(&origin, hash),
    )
    .await
    .map_err(|_| {
        anyhow::anyhow!(
            "the outer deadline expired before the loop could try every candidate — the \
             stall window is a per-candidate cost and `outer_pull_deadline` must budget it"
        )
    })?
    .map_err(|e| anyhow::anyhow!("node-origin fetch failed: {e}"))?;

    anyhow::ensure!(
        matches!(fetched, Pulled::Filled),
        "the loop gave up before reaching the healthy candidate #3 — two silent \
         candidates consumed a budget the outer deadline had not allowed for"
    );
    let bytes = support::fetch_blob(&engine, hash).await?;
    anyhow::ensure!(
        bytes.as_ref() == payload.as_slice(),
        "wrong bytes from candidate #3"
    );

    // Both silent candidates were classified as stalls (not as our own deadline firing),
    // which is what proves they were abandoned on the STALL bound — the stage whose budget
    // this test exists to protect — rather than on some other clock. Poll for the exact
    // count to absorb the one-tick delay between the pull finishing and the metrics
    // scrape under `cargo llvm-cov` parallel load, but keep the guard strict at
    // exactly 2 — extra stalls would indicate a regression.
    {
        let deadline = tokio::time::Instant::now() + Duration::from_millis(800);
        let mut v = counter_value(&b_metrics, "node_pull_stalled_total")?;
        while v != 2 && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(50)).await;
            v = counter_value(&b_metrics, "node_pull_stalled_total")?;
        }
    }
    assert_counter(&b_metrics, "node_pull_stalled_total", 2)?;
    assert_counter(&b_metrics, "node_pull_timeout_total", 0)?;

    shutdown([task_a, task_s1, task_s2], [&ep_b, &ep_a, &ep_s1, &ep_s2]).await?;
    Ok(())
}

/// The per-candidate OPEN budget for the slow-transfer test. Small on purpose:
/// under the old whole-blob deadline this same number bounded the ENTIRE
/// exchange, so the transfer below (deliberately ~3.6 s of paced-but-healthy
/// streaming) could not have completed.
const SLOW_PULL_OPEN_BUDGET: Duration = Duration::from_secs(2);

/// #1134, the regression guard for the whole bounds rewrite: a SLOW-BUT-HEALTHY
/// transfer must COMPLETE, even though it runs well past `pull_timeout`.
///
/// The old shape wrapped the whole exchange in one wall clock, which silently
/// capped the blob size a node could pull through at roughly
/// `pull_timeout × link speed` — at the 20 s default, anything needing more than
/// ~20 s of transfer was simply unfetchable. No test caught that, because
/// `serve_wire_paced` paces by chunk and never sleeps: nothing in the
/// suite moved a transfer past the deadline at all.
///
/// So: six 1 KiB frames with a 600 ms gap ⇒ ~3.6 s of streaming, against a 2 s
/// open budget and a 5 s inactivity budget. Every individual gap is healthy (no
/// stall), the total is not (under the old deadline). Restoring
/// `PullDeadlines::whole_transfer(pull_timeout)` in the pull leg's runs turns
/// this into a `PullTimeout` at 2 s and a `NotFound`.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::too_many_lines)] // multi-node fixture setup, like its siblings above
async fn node_origin_slow_but_healthy_transfer_completes_past_pull_timeout() -> Result<()> {
    // 6 KiB ⇒ six 1 KiB `ChunkData` frames (a single 16 KiB bao group, so the wire
    // is the content and one closing voucher settles it).
    let payload = vec![0x51u8; 6 * WIRE_FRAME];
    let hash = support::register_payload(&payload);
    let total_bytes = u64::try_from(payload.len()).unwrap_or(u64::MAX);
    let wire = honest_bao_wire(&payload)?;

    let a_sk = fresh_key();
    let a_id = a_sk.public();
    let a_eth = Arc::new(PrivateKeySigner::random());
    let (ep_a, addr_a) = local_endpoint(a_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let gap = Duration::from_millis(600);
    let task_a = spawn_a_slow_but_healthy_server(
        ep_a.clone(),
        Arc::clone(&a_eth),
        stream_domain(),
        wire,
        total_bytes,
        RATE,
        gap,
    );

    let (ep_b, _) = local_endpoint(fresh_key(), vec![]).await?;
    let b_id = fresh_key().public();
    learn_addr(&ep_b, EndpointAddr::new(a_id).with_ip_addr(addr_a)).await?;

    let local_rep = Arc::new(LocalReputation::new(LocalReputationConfig::default())?);
    let b_metrics = Arc::new(Metrics::new());
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let providers = vec![DhtNodeId::from_bytes(*a_id.as_bytes())];
    let buyer = Arc::new(StubOpener {
        pool_id: B256::repeat_byte(0x51),
        deposit: U256::from(DEPOSIT_MICRO_USDC),
        signer: Arc::clone(&b_buyer),
        voucher_domain: voucher_dom(),
        recorded: Arc::new(Mutex::new(Vec::new())),
    }) as Arc<dyn PoolOpener>;
    let (origin, engine, _engine_tmp) = build_origin_with_timeout(
        &ep_b,
        DhtNodeId::from_bytes(*b_id.as_bytes()),
        hash,
        buyer,
        &local_rep,
        &b_metrics,
        providers,
        SLOW_PULL_OPEN_BUDGET,
        // Comfortably above the 600 ms inter-frame gap: this upstream is slow, not
        // silent, so the inactivity bound must never fire.
        Duration::from_secs(5),
        0,
    )
    .await;

    let started = std::time::Instant::now();
    let fetched = pull(&origin, hash)
        .await
        .map_err(|e| anyhow::anyhow!("a slow-but-healthy pull must complete, got: {e}"))?;
    anyhow::ensure!(
        matches!(fetched, Pulled::Filled),
        "a slow-but-healthy pull returned NotFound: the transfer was killed by a \
         whole-blob deadline it must not have (#1134)"
    );
    let bytes = support::fetch_blob(&engine, hash).await?;
    let elapsed = started.elapsed();
    anyhow::ensure!(
        bytes.as_ref() == payload.as_slice(),
        "slow-pull bytes mismatch"
    );
    // Self-check: the transfer really did outrun the open budget. Without
    // this the test could pass on a machine fast enough to make the pacing moot, and
    // would then guard nothing.
    anyhow::ensure!(
        elapsed > SLOW_PULL_OPEN_BUDGET,
        "the paced transfer finished in {elapsed:?}, inside the {SLOW_PULL_OPEN_BUDGET:?} \
         budget, so a whole-blob deadline at that budget would not trip and this test \
         cannot detect the regression"
    );
    // No deadline fired: not the open budget (the transfer outran it, and it must
    // not apply past the open), not the inactivity budget (every gap was healthy).
    assert_counter(&b_metrics, "node_pull_timeout_total", 0)?;
    assert_counter(&b_metrics, "node_pull_stalled_total", 0)?;
    assert_counter(&b_metrics, "node_pull_success_total", 1)?;

    shutdown([task_a], [&ep_b, &ep_a]).await?;
    Ok(())
}

/// #1144: an honest `NotFound` refusal must NOT tar the upstream.
///
/// Candidate #1 is a REAL `ClientHandler` over an EMPTY cache — it genuinely
/// lacks the blob and earns its `NotFound` — so the refusal travels the wire as
/// the signed `ok: false` response the production serve path emits, and B
/// classifies what it actually receives. Candidate #2 holds the blob and serves
/// it.
///
/// Scoring every refusal `Outcome::Unreachable` would punish a healthy,
/// answering node exactly as hard for truthfully saying it lacks a blob as for
/// being dead in its local reputation score. (`NotFound` is
/// NODE-scoped, not blob-scoped: seven `ServeRejectReason`s collapse onto it so
/// lane existence cannot be opened, so it is not even reliable evidence about
/// the blob.)
///
/// The `client_loopback` refusal test is NOT a guard for this: it asserts the
/// error string contains "refused", which the pre-fix `anyhow!` message satisfied
/// too. What fails on revert is the reputation half — the observation and the
/// score.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::too_many_lines)] // two real serving nodes; setup dominates
async fn node_origin_not_found_refusal_does_not_tar_upstream() -> Result<()> {
    let payload = vec![0x4Eu8; PAYLOAD_LEN];
    let hash = support::register_payload(&payload);
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let pool_id = B256::repeat_byte(0x4E);
    let domains = HandlerDomains {
        stream_dom: stream_domain(),
        voucher: voucher_dom(),
        binding: binding_dom(),
    };

    // --- Node N: a REAL handler with an EMPTY cache, quoting the cheaper rate so
    //     it ranks #1. It answers the open (the hand-rolled responder claims the
    //     blob, exactly as an over-optimistic or just-evicted node would) and then
    //     honestly refuses on the client stream: it does not have the blob. ------
    let (cache_n, _tmp_n) = empty_cache().await?;
    let n_sk = fresh_key();
    let n_id = n_sk.public();
    let n_eth = Arc::new(PrivateKeySigner::random());
    let store_n = Arc::new(MemoryPoolStateStore::new());
    // A funded pool and a known lane — so the refusal is unambiguously "no blob" and
    // not an unknown-lane rejection wearing the same collapsed wire code.
    store_n.record(&LaneState::hydrate(
        pool_id,
        b_buyer.address(),
        n_eth.address(),
        U256::from(DEPOSIT_MICRO_USDC),
        u64::MAX,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    ))?;
    let metrics_n = Arc::new(Metrics::new());
    let handler_n = build_handler_full(
        n_id,
        &n_eth,
        &metrics_n,
        permissive_limiter(&metrics_n),
        cache_n,
        store_n as Arc<dyn PoolStateStore>,
        STALL_RATE,
        &domains,
        16,
    )?;
    let (ep_n, addr_n) = local_endpoint(n_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let task_n = spawn_a_server(ep_n.clone(), handler_n);

    // --- Node A: holds the blob and serves it. --------------------------------
    let (cache_a, hash_a, _tmp_a) = cache_with_blob(&payload).await?;
    anyhow::ensure!(hash_a == hash, "fixture hash mismatch");
    let a_sk = fresh_key();
    let a_id = a_sk.public();
    let a_eth = Arc::new(PrivateKeySigner::random());
    let store_a = Arc::new(MemoryPoolStateStore::new());
    store_a.record(&LaneState::hydrate(
        pool_id,
        b_buyer.address(),
        a_eth.address(),
        U256::from(DEPOSIT_MICRO_USDC),
        u64::MAX,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    ))?;
    let metrics_a = Arc::new(Metrics::new());
    let handler_a = build_handler_full(
        a_id,
        &a_eth,
        &metrics_a,
        permissive_limiter(&metrics_a),
        cache_a,
        store_a as Arc<dyn PoolStateStore>,
        RATE,
        &domains,
        16,
    )?;
    let (ep_a, addr_a) = local_endpoint(a_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let task_a = spawn_a_server(ep_a.clone(), handler_a);

    // --- Node B: dial-only endpoint hosting the NodeOrigin. -------------------
    let b_sk = fresh_key();
    let b_id = b_sk.public();
    let (ep_b, _addr_b) = local_endpoint(b_sk, vec![]).await?;
    for (id, addr) in [(n_id, addr_n), (a_id, addr_a)] {
        learn_addr(&ep_b, EndpointAddr::new(id).with_ip_addr(addr)).await?;
    }

    let local_rep = Arc::new(LocalReputation::new(LocalReputationConfig::default())?);
    let b_metrics = Arc::new(Metrics::new());
    let n_dht = DhtNodeId::from_bytes(*n_id.as_bytes());
    let a_dht = DhtNodeId::from_bytes(*a_id.as_bytes());
    let mut operators = HashMap::new();
    operators.insert(n_dht, n_eth.address());
    operators.insert(a_dht, a_eth.address());
    let buyer = Arc::new(StubOpener {
        pool_id,
        deposit: U256::from(DEPOSIT_MICRO_USDC),
        signer: Arc::clone(&b_buyer),
        voucher_domain: voucher_dom(),
        recorded: Arc::new(Mutex::new(Vec::new())),
    }) as Arc<dyn PoolOpener>;
    // Seeded ranking: a live loopback open can time N slower than A by more than
    // their 2× rate gap, and A ranked first never asks N at all (#2268).
    let (origin, engine, _engine_tmp) = build_origin_seeded_ranking(
        &ep_b,
        DhtNodeId::from_bytes(*b_id.as_bytes()),
        hash,
        buyer,
        &local_rep,
        &b_metrics,
        &[(n_dht, STALL_RATE), (a_dht, RATE)],
        operators,
        Duration::from_secs(20),
        Duration::from_secs(20),
    )
    .await;

    // N refuses; the loop falls through to A, which delivers.
    let fetched = pull(&origin, hash)
        .await
        .map_err(|e| anyhow::anyhow!("node-origin fetch failed: {e}"))?;
    anyhow::ensure!(
        matches!(fetched, Pulled::Filled),
        "expected the blob from the candidate that holds it"
    );
    let bytes = support::fetch_blob(&engine, hash).await?;
    anyhow::ensure!(
        bytes.as_ref() == payload.as_slice(),
        "pulled bytes mismatch"
    );

    // The refusal was seen and metered (so we know N really was tried, and really
    // did refuse — without this the exoneration below could pass vacuously).
    // A `NotFound` before any delivered byte is backpressure on the pull leg
    // (#2178): the handshake and the assembly's plan may each ask N.
    anyhow::ensure!(
        counter_value(&b_metrics, "node_pull_refused_total")? >= 1,
        "N's refusal must be metered"
    );
    assert_counter(&b_metrics, "node_pull_success_total", 1)?;
    // …and cost N NOTHING. This is the fix, and the two assertions that fail when
    // the `UpstreamRefused` arm is reverted to an unconditional
    // `record_outcome(Unreachable)`.
    assert_counter(&b_metrics, "node_pull_unreachable_total", 0)?;
    anyhow::ensure!(
        (local_rep.score(n_eth.address()) - 0.5).abs() < f64::EPSILON,
        "an honest NotFound must leave the refusing node's local score neutral, got {}",
        local_rep.score(n_eth.address())
    );
    // The refusal did not suppress scoring in general — A's clean delivery still
    // raised its local score; it is only NotFound that is exonerated.
    anyhow::ensure!(
        local_rep.score(a_eth.address()) > 0.5,
        "A's clean delivery must raise its local score, got {}",
        local_rep.score(a_eth.address())
    );

    shutdown([task_n, task_a], [&ep_b, &ep_n, &ep_a]).await?;
    Ok(())
}

/// The cache-wide TTL these refusal tests inject. Deliberately far BELOW
/// `REFUSAL_SUPPRESSION_TTL` (30 s), inverting the production order (5 min vs 30 s) so the
/// two suppression arms have visibly opposite lifetimes and no single implementation can
/// satisfy both assertions by accident.
const TINY_CACHE_TTL: Duration = Duration::from_millis(100);

/// Long enough that `TINY_CACHE_TTL` has certainly elapsed, short enough that
/// `REFUSAL_SUPPRESSION_TTL` certainly has not.
const PAST_THE_TINY_TTL: Duration = Duration::from_millis(600);

/// Refuse one pull with `error`, wait `wait`, then pull again — and report whether the
/// second pull was SUPPRESSED (the peer was never re-opened) or went through.
///
/// The suppression is observed behaviourally, through `cached_candidates`' filter on a
/// candidate-cache hit, and `open_and_rank`'s on the cold path — the two chokepoints every
/// candidate passes — rather than by reading the cache directly: a suppressed (peer, hash)
/// is dropped from the candidate list before it can be opened, so the second fetch never
/// becomes a second refusal. That is the property that actually matters — the cache entry
/// is only the means.
///
/// `wait` is the discriminator. At zero it asks "is this refusal suppressed AT ALL"; past
/// [`TINY_CACHE_TTL`] it asks "on whose budget". Both questions are needed: with a tiny
/// cache TTL, an arm that never suppresses and an arm whose cache-TTL suppression has
/// expired are indistinguishable after the wait, so a test that only waits cannot tell that
/// `DurableMiss`'s suppression was deleted outright.
async fn refusal_suppression_after(error: StreamError, wait: Duration) -> Result<bool> {
    let payload = vec![0x6Bu8; 4096];
    let hash = support::register_payload(&payload);
    let total_bytes = u64::try_from(payload.len()).unwrap_or(u64::MAX);

    let a_sk = fresh_key();
    let a_id = a_sk.public();
    let a_eth = Arc::new(PrivateKeySigner::random());
    let (ep_a, addr_a) = local_endpoint(a_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let task_a = spawn_a_refusing_server(
        ep_a.clone(),
        Arc::clone(&a_eth),
        stream_domain(),
        total_bytes,
        RATE,
        error,
    );

    let (ep_b, _) = local_endpoint(fresh_key(), vec![]).await?;
    let b_id = fresh_key().public();
    learn_addr(&ep_b, EndpointAddr::new(a_id).with_ip_addr(addr_a)).await?;

    let local_rep = Arc::new(LocalReputation::new(LocalReputationConfig::default())?);
    let b_metrics = Arc::new(Metrics::new());
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let providers = vec![DhtNodeId::from_bytes(*a_id.as_bytes())];
    let buyer = Arc::new(StubOpener {
        pool_id: B256::repeat_byte(0x6B),
        deposit: U256::from(DEPOSIT_MICRO_USDC),
        signer: Arc::clone(&b_buyer),
        voucher_domain: voucher_dom(),
        recorded: Arc::new(Mutex::new(Vec::new())),
    }) as Arc<dyn PoolOpener>;
    let (origin, _engine, _engine_tmp) = build_origin_with_negative_cache(
        &ep_b,
        DhtNodeId::from_bytes(*b_id.as_bytes()),
        hash,
        buyer,
        &local_rep,
        &b_metrics,
        providers,
        Duration::from_secs(20),
        Duration::from_secs(20),
        0,
        NegativeCandidateCache::with_capacity_and_ttl(16, TINY_CACHE_TTL),
    )
    .await;

    // Pull #1: refused, and the refusal records a suppression whose TTL is the thing under
    // test.
    let _ = pull(&origin, hash)
        .await
        .map_err(|e| anyhow::anyhow!("first fetch: {e}"))?;
    assert_counter(&b_metrics, "node_pull_refused_total", 1)?;

    tokio::time::sleep(wait).await;

    // Pull #2: if the suppression is still live the candidate is filtered out before it can
    // be opened, so no second refusal is ever recorded.
    let _ = pull(&origin, hash)
        .await
        .map_err(|e| anyhow::anyhow!("second fetch: {e}"))?;
    let text = b_metrics
        .encode()
        .map_err(|e| anyhow::anyhow!("encode metrics: {e}"))?;
    let refused_twice = text.lines().any(|l| l == "decdn_node_pull_refused_total 2");

    shutdown([task_a], [&ep_b, &ep_a]).await?;
    Ok(!refused_twice)
}

/// A durable refusal suppresses the (peer, hash) pair for the full cache TTL (#1145 review).
///
/// A `Declined` is a durable, honest fact about this (peer, hash), so it earns the full
/// cache TTL. A `NotFound` before any delivered byte is backpressure on the pull leg
/// (#2178) and is never suppressed, so it has no arm here.
///
/// Two things are asserted, against an INVERTED cache TTL (see `TINY_CACHE_TTL`). Each
/// one is load-bearing: together they pin the durable arm to the cache-wide TTL.
#[tokio::test(flavor = "multi_thread")]
async fn a_durable_refusal_is_suppressed_for_the_full_ttl() -> Result<()> {
    // 1. `Declined` — a durable, honest fact about this (peer, hash). It must be
    //    suppressed AT ALL. Without this, deleting the durable arm's `suppress(None)`
    //    outright is invisible: with a tiny cache TTL, "never suppressed" and "suppression
    //    already expired" look identical after any wait.
    anyhow::ensure!(
        refusal_suppression_after(StreamError::Declined, Duration::ZERO).await?,
        "a durable refusal must suppress the (peer, hash) pair — otherwise a peer that \
         advertises everything and serves nothing keeps winning the ranker and burns a \
         MAX_PROVIDER_ATTEMPTS slot on every miss, forever"
    );

    // 2. …and on the CACHE-WIDE TTL, so it expires with it rather than on the transient
    //    budget.
    anyhow::ensure!(
        !refusal_suppression_after(StreamError::Declined, PAST_THE_TINY_TTL).await?,
        "a durable refusal must ride the cache-wide TTL; outliving one this long means it is \
         being given the transient budget instead"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn node_origin_declined_refusal_is_not_scored() -> Result<()> {
    let payload = vec![0x1Eu8; 4096];
    let hash = support::register_payload(&payload);
    let total_bytes = u64::try_from(payload.len()).unwrap_or(u64::MAX);

    let a_sk = fresh_key();
    let a_id = a_sk.public();
    let a_eth = Arc::new(PrivateKeySigner::random());
    let (ep_a, addr_a) = local_endpoint(a_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let task_a = spawn_a_refusing_server(
        ep_a.clone(),
        Arc::clone(&a_eth),
        stream_domain(),
        total_bytes,
        RATE,
        StreamError::Declined,
    );

    let (ep_b, _) = local_endpoint(fresh_key(), vec![]).await?;
    let b_id = fresh_key().public();
    learn_addr(&ep_b, EndpointAddr::new(a_id).with_ip_addr(addr_a)).await?;

    let local_rep = Arc::new(LocalReputation::new(LocalReputationConfig::default())?);
    let b_metrics = Arc::new(Metrics::new());
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let providers = vec![DhtNodeId::from_bytes(*a_id.as_bytes())];
    let (origin, _engine, _recorded, _engine_tmp) = provisioned_origin(
        &ep_b,
        DhtNodeId::from_bytes(*b_id.as_bytes()),
        hash,
        B256::repeat_byte(0x1E),
        &b_buyer,
        &local_rep,
        &b_metrics,
        providers,
    )
    .await;

    let got = pull(&origin, hash)
        .await
        .map_err(|e| anyhow::anyhow!("fetch: {e}"))?;
    anyhow::ensure!(
        matches!(got, Pulled::Missed),
        "a refused delivery must not surface bytes (NotFound)"
    );

    // Metered as a refusal (it IS one) and never scored: a refusal proves the
    // peer answered, whatever its class.
    assert_counter(&b_metrics, "node_pull_refused_total", 1)?;
    assert_counter(&b_metrics, "node_pull_unreachable_total", 0)?;
    anyhow::ensure!(
        (local_rep.score(a_eth.address()) - 0.5).abs() < f64::EPSILON,
        "a Declined refusal must leave the local score neutral, got {}",
        local_rep.score(a_eth.address())
    );

    shutdown([task_a], [&ep_b, &ep_a]).await?;
    Ok(())
}

/// #1895 over the real orchestration: an honest upstream holds and serves a blob
/// larger than B's `max_blob_size` ceiling. B does NOT refuse on the signed
/// `total_bytes` claim — it pulls, and the fill aborts once the RECEIVED bytes
/// cross the ceiling. The fetch still surfaces a clean `NotFound`, the
/// `node_pull_too_large` counter moves, and (crucially) the provider is NOT scored:
/// a buyer-side ceiling is OUR policy, not the provider's fault, so no observation
/// is emitted and its local score stays neutral. B pays the upstream for the bytes
/// it actually received before aborting (bounded to roughly one ceiling), which
/// this test does not assert on — only that the refusal is clean and unscored.
///
/// This exercises the pull leg passing `deps.config.max_blob_size_bytes`
/// (the loopback test calls `stream_fetch_tracked` directly and bypasses it).
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::expect_used, clippy::too_many_lines)] // test setup; failures should panic loudly
async fn node_origin_oversized_blob_aborts_on_received_bytes_without_scoring() -> Result<()> {
    let payload = vec![0xABu8; PAYLOAD_LEN];
    let hash = support::register_payload(&payload);
    let total_bytes = u64::try_from(PAYLOAD_LEN).unwrap_or(u64::MAX);
    // Buyer ceiling well below the 1.5 MiB blob → the received bytes cross it.
    let ceiling: u64 = 1_048_576;
    anyhow::ensure!(total_bytes > ceiling, "fixture must exceed the ceiling");

    // --- Node A: honest, unlimited server holding the blob. -------------------
    let (cache_a, hash_a, _tmp_a) = cache_with_blob(&payload).await?;
    anyhow::ensure!(hash_a == hash, "fixture hash mismatch");
    let a_sk = fresh_key();
    let a_id = a_sk.public();
    let a_eth = Arc::new(PrivateKeySigner::random());
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let pool_id = B256::repeat_byte(0xA1);
    let store_a = Arc::new(MemoryPoolStateStore::new());
    store_a.record(&LaneState::hydrate(
        pool_id,
        b_buyer.address(),
        a_eth.address(),
        U256::from(DEPOSIT_MICRO_USDC),
        u64::MAX,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    ))?;
    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);
    let domains = HandlerDomains {
        stream_dom: stream_domain(),
        voucher: voucher_dom(),
        binding: binding_dom(),
    };
    let handler_a = build_handler_full(
        a_id,
        &a_eth,
        &metrics,
        limiter,
        cache_a,
        store_a as Arc<dyn PoolStateStore>,
        RATE,
        &domains,
        16,
    )?;
    let (ep_a, addr_a) = local_endpoint(a_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let task_a = spawn_a_server(ep_a.clone(), handler_a);

    // --- Node B: dial-only endpoint with a sub-blob ceiling. ------------------
    let b_sk = fresh_key();
    let b_id = b_sk.public();
    let (ep_b, _addr_b) = local_endpoint(b_sk, vec![]).await?;
    learn_addr(&ep_b, EndpointAddr::new(a_id).with_ip_addr(addr_a)).await?;

    let local_rep = Arc::new(LocalReputation::new(LocalReputationConfig::default())?);
    let b_metrics = Arc::new(Metrics::new());
    let providers = vec![DhtNodeId::from_bytes(*a_id.as_bytes())];
    let (origin, _engine, _engine_tmp) = provisioned_origin_with_ceiling(
        &ep_b,
        DhtNodeId::from_bytes(*b_id.as_bytes()),
        hash,
        pool_id,
        &b_buyer,
        &local_rep,
        &b_metrics,
        providers,
        ceiling,
    )
    .await;

    let got = pull(&origin, hash)
        .await
        .map_err(|e| anyhow::anyhow!("fetch: {e}"))?;
    anyhow::ensure!(
        matches!(got, Pulled::Missed),
        "an over-ceiling blob must abort the fill and surface no bytes (NotFound)"
    );
    // The provider is NOT tarred: no observation, score stays at the neutral 0.5.
    anyhow::ensure!(
        (local_rep.score(a_eth.address()) - 0.5).abs() < f64::EPSILON,
        "provider score must stay neutral after a ceiling rejection, got {}",
        local_rep.score(a_eth.address())
    );
    // Observability: the attempt was made and the too-large counter moved; no
    // success, no unreachable, no corruption.
    assert_counter(&b_metrics, "node_pull_attempts_total", 1)?;
    assert_counter(&b_metrics, "node_pull_too_large_total", 1)?;
    assert_counter(&b_metrics, "node_pull_success_total", 0)?;
    assert_counter(&b_metrics, "node_pull_unreachable_total", 0)?;
    assert_counter(&b_metrics, "node_pull_corruption_total", 0)?;

    shutdown([task_a], [&ep_b, &ep_a]).await?;
    Ok(())
}

/// #2471: the empty blob spans zero discovery blocks, so A's open answer is
/// served over an EMPTY coverage with a proven size of 0. B's discovery must
/// accept that answer for the empty root (it is the one hash whose holder
/// coverage is empty) and pull through to A, instead of dropping it as a
/// coverage mismatch and answering `NotFound` with no provider.
///
/// `max_blob_size_bytes` is the buyer ceiling: `0` leaves it unbounded, and a
/// positive one must not refuse a 0-byte blob.
async fn empty_blob_fetch_at_ceiling(ceiling: u64) -> Result<()> {
    let payload: Vec<u8> = Vec::new();
    let hash = support::register_payload(&payload);
    anyhow::ensure!(
        *hash.as_bytes() == decdn_protocol::EMPTY_ROOT,
        "fixture must be the empty root"
    );

    // --- Node A: honest server whose open answer proves size 0. --------------
    let (cache_a, hash_a, _tmp_a) = cache_with_blob(&payload).await?;
    anyhow::ensure!(hash_a == hash, "fixture hash mismatch");
    let a_sk = fresh_key();
    let a_id = a_sk.public();
    let a_eth = Arc::new(PrivateKeySigner::random());
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let pool_id = B256::repeat_byte(0xA1);
    let store_a = Arc::new(MemoryPoolStateStore::new());
    store_a.record(&LaneState::hydrate(
        pool_id,
        b_buyer.address(),
        a_eth.address(),
        U256::from(DEPOSIT_MICRO_USDC),
        u64::MAX,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    ))?;
    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);
    let domains = HandlerDomains {
        stream_dom: stream_domain(),
        voucher: voucher_dom(),
        binding: binding_dom(),
    };
    let handler_a = build_handler_full(
        a_id,
        &a_eth,
        &metrics,
        limiter,
        cache_a,
        store_a as Arc<dyn PoolStateStore>,
        RATE,
        &domains,
        16,
    )?;
    let (ep_a, addr_a) = local_endpoint(a_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let task_a = spawn_a_server(ep_a.clone(), handler_a);

    // --- Node B: dial-only endpoint that discovers A through the open. -------
    let b_sk = fresh_key();
    let b_id = b_sk.public();
    let (ep_b, _addr_b) = local_endpoint(b_sk, vec![]).await?;
    learn_addr(&ep_b, EndpointAddr::new(a_id).with_ip_addr(addr_a)).await?;

    let local_rep = Arc::new(LocalReputation::new(LocalReputationConfig::default())?);
    let b_metrics = Arc::new(Metrics::new());
    let providers = vec![DhtNodeId::from_bytes(*a_id.as_bytes())];
    let (origin, _engine, _engine_tmp) = provisioned_origin_with_ceiling(
        &ep_b,
        DhtNodeId::from_bytes(*b_id.as_bytes()),
        hash,
        pool_id,
        &b_buyer,
        &local_rep,
        &b_metrics,
        providers,
        ceiling,
    )
    .await;

    let got = pull(&origin, hash)
        .await
        .map_err(|e| anyhow::anyhow!("fetch: {e}"))?;
    anyhow::ensure!(
        matches!(got, Pulled::Filled),
        "the empty blob must be discovered and admitted, got {got:?}"
    );
    // A was ranked and pulled from: the open answer was accepted, not dropped.
    assert_counter(&b_metrics, "node_pull_attempts_total", 1)?;
    assert_counter(&b_metrics, "node_pull_no_providers_total", 0)?;
    assert_counter(&b_metrics, "node_pull_too_large_total", 0)?;

    shutdown([task_a], [&ep_b, &ep_a]).await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn node_origin_discovers_the_empty_blob_by_open() -> Result<()> {
    empty_blob_fetch_at_ceiling(0).await
}

#[tokio::test(flavor = "multi_thread")]
async fn node_origin_discovers_the_empty_blob_by_open_under_a_ceiling() -> Result<()> {
    empty_blob_fetch_at_ceiling(1_048_576).await
}

/// #1375: the buyer-side rate ceiling on the real node pull path. Node A's
/// `ClientHandler` signs its discovery answer at `RATE`, above B's configured
/// `max_rate_per_mb` of `RATE / 2`, so discovery excludes A before any voucher
/// and the fetch is a clean miss. There is no ceiling relative to an earlier
/// quote: the signed answer B would pay is the one the ceiling reads.
///
/// Like the oversized-claim sibling it asserts the provider is NOT scored
/// (buyer policy, not provider fault) and the dedicated counter moves.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::expect_used, clippy::too_many_lines)] // test setup; failures should panic loudly
async fn node_origin_over_ceiling_rate_is_rejected_without_scoring() -> Result<()> {
    let payload = vec![0xABu8; PAYLOAD_LEN];
    let hash = support::register_payload(&payload);

    // --- Node A: holds the blob; its handler quotes `RATE`.
    let (cache_a, hash_a, _tmp_a) = cache_with_blob(&payload).await?;
    anyhow::ensure!(hash_a == hash, "fixture hash mismatch");
    let a_sk = fresh_key();
    let a_id = a_sk.public();
    let a_eth = Arc::new(PrivateKeySigner::random());
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let pool_id = B256::repeat_byte(0xA2);
    let store_a = Arc::new(MemoryPoolStateStore::new());
    store_a.record(&LaneState::hydrate(
        pool_id,
        b_buyer.address(),
        a_eth.address(),
        U256::from(DEPOSIT_MICRO_USDC),
        u64::MAX,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    ))?;
    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);
    let domains = HandlerDomains {
        stream_dom: stream_domain(),
        voucher: voucher_dom(),
        binding: binding_dom(),
    };
    let handler_a = build_handler_full(
        a_id,
        &a_eth,
        &metrics,
        limiter,
        cache_a,
        store_a as Arc<dyn PoolStateStore>,
        RATE,
        &domains,
        16,
    )?;
    let (ep_a, addr_a) = local_endpoint(a_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let task_a = spawn_a_server(ep_a.clone(), handler_a);

    // --- Node B: dial-only buyer whose absolute rate ceiling is `RATE / 2`.
    let b_sk = fresh_key();
    let b_id = b_sk.public();
    let (ep_b, _addr_b) = local_endpoint(b_sk, vec![]).await?;
    learn_addr(&ep_b, EndpointAddr::new(a_id).with_ip_addr(addr_a)).await?;

    let local_rep = Arc::new(LocalReputation::new(LocalReputationConfig::default())?);
    let b_metrics = Arc::new(Metrics::new());
    let providers = vec![DhtNodeId::from_bytes(*a_id.as_bytes())];
    let (buyer, _recorded) = stub_opener(pool_id, &b_buyer);
    let discovery = FixtureDiscovery {
        max_rate_per_mb: RATE / 2,
        ..FixtureDiscovery::directory_only(providers, U256::ZERO)
    };
    let (origin, _engine, _engine_tmp) = build_origin_with_discovery(
        &ep_b,
        DhtNodeId::from_bytes(*b_id.as_bytes()),
        buyer,
        &local_rep,
        &b_metrics,
        discovery,
        DEFAULT_TEST_PULL_DEADLINES.0,
        DEFAULT_TEST_PULL_DEADLINES.1,
        0,
        NegativeCandidateCache::new(),
        CandidateCache::new(),
    )
    .await;

    let got = pull(&origin, hash)
        .await
        .map_err(|e| anyhow::anyhow!("fetch: {e}"))?;
    anyhow::ensure!(
        matches!(got, Pulled::Missed),
        "an over-ceiling quote must not surface bytes (NotFound)"
    );
    // Buyer policy, not provider fault: the provider's local score stays neutral.
    anyhow::ensure!(
        (local_rep.score(a_eth.address()) - 0.5).abs() < f64::EPSILON,
        "provider score must stay neutral after a rate-ceiling rejection, got {}",
        local_rep.score(a_eth.address())
    );
    anyhow::ensure!(
        origin.is_suppressed(a_id, hash),
        "the over-ceiling quote is durable for the pair, so it is suppressed briefly"
    );
    assert_counter(&b_metrics, "node_pull_attempts_total", 1)?;
    assert_counter(&b_metrics, "node_pull_rate_above_ceiling_total", 1)?;
    assert_counter(&b_metrics, "node_pull_success_total", 0)?;
    assert_counter(&b_metrics, "node_pull_unreachable_total", 0)?;
    assert_counter(&b_metrics, "node_pull_corruption_total", 0)?;

    shutdown([task_a], [&ep_b, &ep_a]).await?;
    Ok(())
}

/// The #852 regression: a second cache-miss pull to the same provider **reuses**
/// the buyer lane and resumes from the persisted voucher watermark, so it signs
/// cumulative amounts that continue past the first pull's rather than restarting at
/// zero, and the upstream accepts them.
///
/// Without that persistence the second pull re-signs from zero and the upstream
/// rejects it (`AmountRegression`); once the bounded watermark-resume attempts are
/// spent the second fetch is a `NotFound`. Here both fetches deliver the blob and the
/// persisted log advances monotonically — cumulative bytes and amount both double.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::expect_used, clippy::too_many_lines)] // test setup; failures should panic loudly
async fn node_origin_reused_lane_resumes_voucher_progress() -> Result<()> {
    // Two DISTINCT blobs, same size, served by the same provider A. Gap-driven
    // `drive()` re-derives `missing_ranges` from the cache store (#1675), so a
    // second fetch of the SAME blob is already-cached and pulls/pays nothing —
    // that would starve this test of the second pull the #852 watermark-reuse
    // invariant needs. Two distinct hashes force both fetches to actually pull,
    // so both advance the shared lane's watermark.
    let payload1 = vec![0xABu8; PAYLOAD_LEN];
    let payload2 = vec![0xCDu8; PAYLOAD_LEN];
    let hash1 = support::register_payload(&payload1);
    let hash2 = support::register_payload(&payload2);
    let total_bytes = u64::try_from(PAYLOAD_LEN).unwrap_or(u64::MAX);

    // --- Node A: holds both blobs; serves the client protocol. ---
    let (cache_a, _tmp_a) = cache_with_blobs(&[&payload1, &payload2]).await?;
    let a_sk = fresh_key();
    let a_id = a_sk.public();
    let a_eth = Arc::new(PrivateKeySigner::random());
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let pool_id = B256::repeat_byte(0xA1);
    let store_a = Arc::new(MemoryPoolStateStore::new());
    store_a.record(&LaneState::hydrate(
        pool_id,
        b_buyer.address(),
        a_eth.address(),
        U256::from(DEPOSIT_MICRO_USDC),
        u64::MAX,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    ))?;
    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);
    let domains = HandlerDomains {
        stream_dom: stream_domain(),
        voucher: voucher_dom(),
        binding: binding_dom(),
    };
    let handler_a = build_handler_full(
        a_id,
        &a_eth,
        &metrics,
        limiter,
        cache_a,
        store_a as Arc<dyn PoolStateStore>,
        RATE,
        &domains,
        16,
    )?;
    let (ep_a, addr_a) = local_endpoint(a_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let task_a = spawn_a_server(ep_a.clone(), handler_a);

    // --- Node B: dial-only endpoint hosting the NodeOrigin. -------------------
    let b_sk = fresh_key();
    let b_id = b_sk.public();
    let (ep_b, _addr_b) = local_endpoint(b_sk, vec![]).await?;
    learn_addr(&ep_b, EndpointAddr::new(a_id).with_ip_addr(addr_a)).await?;

    let local_rep = Arc::new(LocalReputation::new(LocalReputationConfig::default())?);
    let b_metrics = Arc::new(Metrics::new());
    let a_dht = DhtNodeId::from_bytes(*a_id.as_bytes());
    let recorded: Arc<Mutex<Vec<ProgressEntry>>> = Arc::new(Mutex::new(Vec::new()));
    let buyer = Arc::new(StubOpener {
        pool_id,
        deposit: U256::from(DEPOSIT_MICRO_USDC),
        signer: Arc::clone(&b_buyer),
        voucher_domain: voucher_dom(),
        recorded: Arc::clone(&recorded),
    }) as Arc<dyn PoolOpener>;
    let (origin, engine, _engine_tmp) = build_origin_multi_hash(
        &ep_b,
        DhtNodeId::from_bytes(*b_id.as_bytes()),
        &[hash1, hash2],
        buyer,
        &local_rep,
        &b_metrics,
        &[a_dht],
        DEFAULT_TEST_PULL_DEADLINES.0,
        DEFAULT_TEST_PULL_DEADLINES.1,
    )
    .await;

    // First pull (hash1): opens the node's pool and the B→A lane, pays for its wire bytes, and
    // persists the watermark.
    let first_fetch = pull(&origin, hash1)
        .await
        .map_err(|e| anyhow::anyhow!("first fetch failed: {e}"))?;
    anyhow::ensure!(
        matches!(first_fetch, Pulled::Filled),
        "first fetch returned NotFound"
    );
    let first = support::fetch_blob(&engine, hash1).await?;
    anyhow::ensure!(
        first.as_ref() == payload1.as_slice(),
        "first pull bytes mismatch"
    );

    // Second pull (hash2, a DISTINCT blob not yet cached): REUSES the same
    // lane, resumes from the persisted watermark, and the upstream accepts
    // the continued cumulative amounts — this is the bug's fix. Fetching a distinct hash
    // (rather than re-fetching hash1) is what forces this leg to actually pull:
    // `drive()` re-derives `missing_ranges` from the cache store, so re-fetching
    // an already-cached blob would pull and pay nothing (#1675) and leave the
    // watermark untouched.
    let second_fetch = pull(&origin, hash2)
        .await
        .map_err(|e| anyhow::anyhow!("second fetch failed: {e}"))?;
    anyhow::ensure!(
        matches!(second_fetch, Pulled::Filled),
        "second fetch returned NotFound — stale voucher rejected (the #852 bug)"
    );
    let second = support::fetch_blob(&engine, hash2).await?;
    anyhow::ensure!(
        second.as_ref() == payload2.as_slice(),
        "second pull bytes mismatch"
    );

    // The persisted watermark advances monotonically across the two pulls rather
    // than resetting: cumulative bytes and amount both double.
    // Under ADR 038 the pull meters WIRE bytes (bao: content + interleaved proof),
    // so each fetch contributes its bao-encoded size and per-fetch amount, and the
    // reused lane carries them forward (#852).
    let expected_wire =
        decdn_cache::range_pull::bao_encoded_size(total_bytes, &bao_tree::ChunkRanges::all());
    let expected_amount = U256::from(expected_wire)
        .saturating_mul(U256::from(RATE))
        .div_ceil(U256::from(MB_BYTES));
    let log = progress_log(&recorded)?;
    anyhow::ensure!(
        log == vec![
            (a_eth.address(), U256::from(expected_wire), expected_amount),
            (
                a_eth.address(),
                U256::from(expected_wire).saturating_mul(U256::from(2)),
                expected_amount.saturating_mul(U256::from(2)),
            ),
        ],
        "expected two monotonically-advancing progress entries, got {log:?}"
    );

    shutdown([task_a], [&ep_b, &ep_a]).await?;
    Ok(())
}

/// A failure to persist the voucher watermark (#852) must NOT fail the pull — the
/// bytes are already delivered and paid for — but it must surface via the
/// `node_pull_progress_persist_failures` counter so an operator can see the
/// lane is now at risk of stale-voucher rejection on its next reuse.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::expect_used, clippy::too_many_lines)] // test setup; failures should panic loudly
async fn node_origin_persist_failure_still_delivers_and_is_counted() -> Result<()> {
    let payload = vec![0xABu8; PAYLOAD_LEN];
    let hash = support::register_payload(&payload);

    // --- Node A: holds the blob; serves the client protocol. -----
    let (cache_a, hash_a, _tmp_a) = cache_with_blob(&payload).await?;
    anyhow::ensure!(hash_a == hash, "fixture hash mismatch");
    let a_sk = fresh_key();
    let a_id = a_sk.public();
    let a_eth = Arc::new(PrivateKeySigner::random());
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let pool_id = B256::repeat_byte(0xA1);
    let store_a = Arc::new(MemoryPoolStateStore::new());
    store_a.record(&LaneState::hydrate(
        pool_id,
        b_buyer.address(),
        a_eth.address(),
        U256::from(DEPOSIT_MICRO_USDC),
        u64::MAX,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    ))?;
    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);
    let domains = HandlerDomains {
        stream_dom: stream_domain(),
        voucher: voucher_dom(),
        binding: binding_dom(),
    };
    let handler_a = build_handler_full(
        a_id,
        &a_eth,
        &metrics,
        limiter,
        cache_a,
        store_a as Arc<dyn PoolStateStore>,
        RATE,
        &domains,
        16,
    )?;
    let (ep_a, addr_a) = local_endpoint(a_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let task_a = spawn_a_server(ep_a.clone(), handler_a);

    // --- Node B: NodeOrigin wired to an opener whose record_progress fails. ----
    let b_sk = fresh_key();
    let b_id = b_sk.public();
    let (ep_b, _addr_b) = local_endpoint(b_sk, vec![]).await?;
    learn_addr(&ep_b, EndpointAddr::new(a_id).with_ip_addr(addr_a)).await?;

    let local_rep = Arc::new(LocalReputation::new(LocalReputationConfig::default())?);
    let b_metrics = Arc::new(Metrics::new());
    let providers = vec![DhtNodeId::from_bytes(*a_id.as_bytes())];
    let buyer = Arc::new(FailingRecordOpener {
        pool_id,
        deposit: U256::from(DEPOSIT_MICRO_USDC),
        signer: Arc::clone(&b_buyer),
        voucher_domain: voucher_dom(),
    }) as Arc<dyn PoolOpener>;
    let (origin, engine, _engine_tmp) = build_origin(
        &ep_b,
        DhtNodeId::from_bytes(*b_id.as_bytes()),
        hash,
        buyer,
        &local_rep,
        &b_metrics,
        providers,
    )
    .await;

    // The pull delivers the verified bytes even though persisting the watermark
    // failed — the persist error must not discard already-paid-for content.
    let fetched = pull(&origin, hash)
        .await
        .map_err(|e| anyhow::anyhow!("fetch failed: {e}"))?;
    anyhow::ensure!(
        matches!(fetched, Pulled::Filled),
        "persist failure must not turn the pull into NotFound"
    );
    let bytes = support::fetch_blob(&engine, hash).await?;
    anyhow::ensure!(
        bytes.as_ref() == payload.as_slice(),
        "delivered bytes mismatch"
    );

    // …but the failure is observable: the delivery still scored a clean success,
    // and the persist-failure counter moved exactly once.
    assert_counter(&b_metrics, "node_pull_success_total", 1)?;
    assert_counter(&b_metrics, "node_pull_progress_persist_failures_total", 1)?;

    shutdown([task_a], [&ep_b, &ep_a]).await?;
    Ok(())
}

// ---------------------------------------------------------------------------
// #856 — window-paced pull-through end-to-end (leaf → B → A).
//
// These exercise the FUSED serve path the prior tests in this file do not:
// instead of running the pull leg directly ([`pull`]), a real leaf
// client makes a bound `cdn/client/v1` request to node B, whose `ClientHandler`
// has the window-paced provider attached. B opens a progressive pull from A,
// forwards each chunk to the leaf while teeing it into B's cache, and paces the
// upstream spend by the leaf's vouchers. The drop test is the headline #856
// regression: a leaf that drops right after the first interval must NOT make B
// front the whole blob upstream.
// ---------------------------------------------------------------------------

/// What a `leaf_paced_pull` observed.
#[derive(Debug)]
struct LeafOutcome {
    /// Decoded content bytes when the stream completes, and WIRE bytes when the
    /// leaf closes early.
    received: u64,
    acks: u64,
    /// WIRE bytes the leaf's last voucher paid for.
    paid_wire: u64,
    completed: bool,
    hash_ok: bool,
}

/// How a `leaf_paced_pull_mode` leaf pays.
#[derive(Debug, Clone, Copy)]
enum LeafMode {
    /// Pay every interval until `StreamEnd`.
    PayAll,
    /// Close the connection right after paying the n-th voucher.
    DropAfter(u64),
    /// Pay `acks` vouchers, then stay connected and keep reading without paying
    /// for `hold`, then close the connection. A `StreamEnd` inside the hold
    /// completes the pull normally.
    StopPayingAfter { acks: u64, hold: Duration },
}

/// A leaf client that requests the bounded range `[byte_offset, byte_offset +
/// byte_len)` (`byte_len == 0` ⇒ to end) through B's fused window path, pays
/// the vouchers B collects on the bao WIRE it receives, decodes + verifies the
/// aligned superset against the root, and returns exactly the requested span.
/// The ranged twin of [`leaf_paced_pull`] — the peer-path counterpart of
/// `origin_range_pull.rs`'s `ranged_paid_pull`.
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
async fn leaf_ranged_paid_pull(
    leaf_ep: &iroh::Endpoint,
    target: EndpointAddr,
    leaf_node_id: B256,
    leaf_eth: &Arc<PrivateKeySigner>,
    provider: Address,
    pool_id: B256,
    hash: Hash,
    byte_offset: u64,
    byte_len: u64,
    rate: u64,
) -> Result<Vec<u8>> {
    use alloy::signers::SignerSync;

    let conn = leaf_ep
        .connect(target, ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("leaf connect: {e}"))?;
    let (mut send, mut recv) = conn
        .open_bi()
        .await
        .map_err(|e| anyhow::anyhow!("leaf open_bi: {e}"))?;

    let binding_hash = binding_signing_hash(leaf_node_id, &binding_dom());
    let binding_signature = leaf_eth.sign_hash_sync(&binding_hash)?.as_bytes().to_vec();
    let ext = StreamRequestExt {
        binding: Some(ClientBinding {
            ethereum_address: leaf_eth.address().into(),
            binding_signature,
        }),
        capability: None,
    };
    let req = StreamRequest {
        hash: *hash.as_bytes(),
        namespace_id: decdn_protocol::client::NO_NAMESPACE,
        payment_pool: decdn_protocol::PoolAccount::eip155(CHAIN_ID, [0x34; 20]),
        pool_id: pool_id.into(),
        byte_offset,
        byte_len,
        timestamp_us: now_us(),
    };
    let payload =
        encode_stream_request(&req, Some(&ext)).map_err(|e| anyhow::anyhow!("encode req: {e}"))?;
    write_frame(&mut send, &payload)
        .await
        .map_err(|e| anyhow::anyhow!("write req: {e}"))?;

    let (resp, resp_ext) = read_client_response(&mut recv).await?;
    anyhow::ensure!(resp.body.ok, "delivery refused: {:?}", resp_ext.error());
    let total = resp_ext
        .size_proof()
        .map(decdn_protocol::SizeProof::size)
        .ok_or_else(|| anyhow::anyhow!("an ok response carries a size proof"))?;
    // The paid/closing boundary is the bao-encoded WIRE size of the aligned
    // superset (ADR 038), not the requested content length. `align_range_clamped`,
    // because `byte_len` may run past `total`: the server serves and bills that
    // clamped to the blob's end rather than refusing it.
    let aligned = decdn_cache::range_pull::align_range_clamped(byte_offset, byte_len, total)
        .map_err(|e| anyhow::anyhow!("align range: {e}"))?;
    let expected_wire = decdn_cache::range_pull::bao_encoded_size(total, aligned.chunk_ranges());
    let interval_bytes = CHUNK_BYTES;

    let mut buf = BytesMut::new();
    let mut cumulative: u64 = 0;
    // B sends only against credit, so the leaf pays one interval ahead and tops
    // the credit up each time delivery reaches it.
    let mut paid: u64 = interval_bytes.min(expected_wire);
    if paid > 0 {
        leaf_pay(&mut send, leaf_eth, pool_id, provider, rate, paid).await?;
    }
    loop {
        match read_client(&mut recv).await? {
            ClientMessage::ChunkData(chunk) => {
                buf.extend_from_slice(chunk.bytes());
                let len = u64::try_from(chunk.bytes().len()).unwrap_or(u64::MAX);
                cumulative = cumulative.saturating_add(len);
                if cumulative >= paid && paid < expected_wire {
                    paid = paid.saturating_add(interval_bytes).min(expected_wire);
                    leaf_pay(&mut send, leaf_eth, pool_id, provider, rate, paid).await?;
                }
            }
            ClientMessage::StreamEnd => break,
            ClientMessage::StreamError(e) => anyhow::bail!("leaf saw stream error: {e:?}"),
            other => anyhow::bail!("unexpected message mid-delivery: {other:?}"),
        }
    }
    conn.close(0u32.into(), b"done");

    // Decode + verify the aligned superset against the root, trim to the span.
    let plaintext = {
        use bao_tree::BaoTree;
        use bao_tree::io::BaoContentItem;
        use bao_tree::io::sync::DecodeResponseIter;
        let tree = BaoTree::new(total, decdn_cache::range_pull::IROH_BLOCK_SIZE);
        let reader = std::io::Cursor::new(&buf[..]);
        let mut out = Vec::new();
        for item in
            DecodeResponseIter::new(hash.into(), tree, reader, aligned.chunk_ranges().as_ref())
        {
            match item.map_err(|e| anyhow::anyhow!("bao decode: {e}"))? {
                BaoContentItem::Leaf(leaf) => out.extend_from_slice(&leaf.data),
                BaoContentItem::Parent(_) => {}
            }
        }
        out
    };
    let lead = usize::try_from(byte_offset.saturating_sub(aligned.fetch_start()))
        .map_err(|e| anyhow::anyhow!("lead: {e}"))?;
    let want = if byte_len == 0 {
        plaintext.len().saturating_sub(lead)
    } else {
        // An end past `total` clamps to the blob's end, same as the server.
        let end = byte_offset.saturating_add(byte_len).min(total);
        usize::try_from(end.saturating_sub(byte_offset)).map_err(|e| anyhow::anyhow!("len: {e}"))?
    };
    let end = lead.saturating_add(want);
    plaintext
        .get(lead..end)
        .map(<[u8]>::to_vec)
        .ok_or_else(|| anyhow::anyhow!("decoded range shorter than requested span"))
}

/// Write one cumulative voucher from the leaf paying for `paid_wire` wire bytes
/// at `rate`. Acceptance is implicit (ADR 005): a rejection arrives as a
/// mid-stream `StreamError`.
async fn leaf_pay(
    send: &mut iroh::endpoint::SendStream,
    leaf_eth: &Arc<PrivateKeySigner>,
    pool_id: B256,
    provider: Address,
    rate: u64,
    paid_wire: u64,
) -> Result<()> {
    let amount = U256::from(paid_wire)
        .saturating_mul(U256::from(rate))
        .div_ceil(U256::from(MB_BYTES));
    let signed = Voucher {
        pool_id,
        signer: leaf_eth.address(),
        provider,
        amount,
        chain_root: B256::ZERO,
        chunk_price: U256::ZERO,
    }
    .sign(leaf_eth.as_ref(), &voucher_dom())
    .map_err(|e| anyhow::anyhow!("sign voucher: {e}"))?;
    write_client(
        send,
        &ClientMessage::Voucher(support::wire_voucher_with_share(&signed, paid_wire)?),
    )
    .await
}

async fn read_client(recv: &mut iroh::endpoint::RecvStream) -> Result<ClientMessage> {
    let frame = read_frame(recv, decdn_protocol::MAX_CHUNK_FRAME)
        .await
        .map_err(|e| anyhow::anyhow!("leaf read frame: {e}"))?;
    let (msg, _) =
        decode_message::<ClientMessage>(&frame).map_err(|e| anyhow::anyhow!("leaf decode: {e}"))?;
    Ok(msg)
}

/// Read the open-stage `StreamResponse` with its trailing extension, so a
/// refusal's wire code is available to the caller — it rides in the extension, and
/// several tests assert on it by matching the error text.
async fn read_client_response(
    recv: &mut iroh::endpoint::RecvStream,
) -> Result<(StreamResponse, StreamResponseExt)> {
    let frame = read_frame(recv, decdn_protocol::MAX_CHUNK_FRAME)
        .await
        .map_err(|e| anyhow::anyhow!("leaf read frame: {e}"))?;
    let (msg, tail) =
        decode_message::<ClientMessage>(&frame).map_err(|e| anyhow::anyhow!("leaf decode: {e}"))?;
    let ClientMessage::StreamResponse(resp) = msg else {
        anyhow::bail!("expected StreamResponse, got {msg:?}");
    };
    let ext = decdn_protocol::parse_stream_response_ext(tail)
        .map_err(|e| anyhow::anyhow!("leaf decode ext: {e}"))?;
    Ok((resp, ext))
}

async fn write_client(send: &mut iroh::endpoint::SendStream, msg: &ClientMessage) -> Result<()> {
    let payload = encode_message(msg).map_err(|e| anyhow::anyhow!("leaf encode: {e}"))?;
    write_frame(send, &payload)
        .await
        .map_err(|e| anyhow::anyhow!("leaf write: {e}"))?;
    Ok(())
}

/// Decode the header-less bao verified-stream `wire` (ADR 038) for the whole
/// blob back to plaintext, verifying every chunk group against `hash`. Returns
/// `None` if the stream does not verify (corrupt / short / wrong root) — the
/// same rejection a real client's decoder performs.
fn decode_bao_whole(hash: Hash, total: u64, wire: &[u8]) -> Option<Vec<u8>> {
    use bao_tree::io::BaoContentItem;
    use bao_tree::io::sync::DecodeResponseIter;
    use bao_tree::{BaoTree, ChunkRanges};

    let tree = BaoTree::new(total, decdn_cache::range_pull::IROH_BLOCK_SIZE);
    let ranges = ChunkRanges::all();
    let reader = std::io::Cursor::new(wire);
    let mut plaintext = Vec::with_capacity(usize::try_from(total).ok()?);
    for item in DecodeResponseIter::new(hash.into(), tree, reader, ranges.as_ref()) {
        match item.ok()? {
            BaoContentItem::Leaf(leaf) => plaintext.extend_from_slice(&leaf.data),
            BaoContentItem::Parent(_) => {}
        }
    }
    Some(plaintext)
}

/// A leaf client that drives B's window-paced serve: it sends a bound
/// `StreamRequest` (so B's admission passes), then pays one cumulative
/// voucher per interval as bytes arrive. With `drop_after_acks = Some(n)` it
/// closes the connection immediately after paying the n-th voucher — the #856
/// abandon shape. The wire carries the bao verified-stream (content + proof,
/// ADR 038), so it paces on the bao-encoded WIRE size and decodes the buffer
/// back to plaintext to verify the content hash.
#[allow(clippy::too_many_arguments)]
async fn leaf_paced_pull(
    leaf_ep: &iroh::Endpoint,
    target: EndpointAddr,
    leaf_node_id: B256,
    leaf_eth: &Arc<PrivateKeySigner>,
    provider: Address,
    pool_id: B256,
    hash: Hash,
    rate: u64,
    drop_after_acks: Option<u64>,
) -> Result<LeafOutcome> {
    let mode = drop_after_acks.map_or(LeafMode::PayAll, LeafMode::DropAfter);
    leaf_paced_pull_mode(
        leaf_ep,
        target,
        leaf_node_id,
        leaf_eth,
        provider,
        pool_id,
        hash,
        rate,
        mode,
        0,
    )
    .await
}

/// [`leaf_paced_pull`], but the request's `byte_len` is `byte_len` instead of
/// the whole-blob `0`: for a test that must ask for a specific (possibly
/// end-past-the-blob) span rather than the whole thing. `byte_offset` stays 0.
#[allow(clippy::too_many_arguments)]
async fn leaf_paced_pull_ranged(
    leaf_ep: &iroh::Endpoint,
    target: EndpointAddr,
    leaf_node_id: B256,
    leaf_eth: &Arc<PrivateKeySigner>,
    provider: Address,
    pool_id: B256,
    hash: Hash,
    rate: u64,
    byte_len: u64,
) -> Result<LeafOutcome> {
    leaf_paced_pull_mode(
        leaf_ep,
        target,
        leaf_node_id,
        leaf_eth,
        provider,
        pool_id,
        hash,
        rate,
        LeafMode::PayAll,
        byte_len,
    )
    .await
}

/// [`leaf_paced_pull`] with an explicit [`LeafMode`] and request `byte_len`
/// (`0` = whole blob, the shape every caller but [`leaf_paced_pull_ranged`]
/// uses). In [`LeafMode::StopPayingAfter`] the leaf keeps reading after its
/// last voucher until `hold` elapses, then closes and reports the WIRE bytes it
/// received. A stream error or read failure during the hold is an error, and a
/// `StreamEnd` completes the pull.
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
async fn leaf_paced_pull_mode(
    leaf_ep: &iroh::Endpoint,
    target: EndpointAddr,
    leaf_node_id: B256,
    leaf_eth: &Arc<PrivateKeySigner>,
    provider: Address,
    pool_id: B256,
    hash: Hash,
    rate: u64,
    mode: LeafMode,
    byte_len: u64,
) -> Result<LeafOutcome> {
    use alloy::signers::SignerSync;

    let conn = leaf_ep
        .connect(target, ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("leaf connect: {e}"))?;
    let (mut send, mut recv) = conn
        .open_bi()
        .await
        .map_err(|e| anyhow::anyhow!("leaf open_bi: {e}"))?;

    let binding_hash = binding_signing_hash(leaf_node_id, &binding_dom());
    let binding_signature = leaf_eth.sign_hash_sync(&binding_hash)?.as_bytes().to_vec();
    let ext = StreamRequestExt {
        binding: Some(ClientBinding {
            ethereum_address: leaf_eth.address().into(),
            binding_signature,
        }),
        capability: None,
    };
    let req = StreamRequest {
        hash: *hash.as_bytes(),
        namespace_id: decdn_protocol::client::NO_NAMESPACE,
        payment_pool: decdn_protocol::PoolAccount::eip155(CHAIN_ID, [0x34; 20]),
        pool_id: pool_id.into(),
        byte_offset: 0,
        byte_len,
        timestamp_us: now_us(),
    };
    let payload =
        encode_stream_request(&req, Some(&ext)).map_err(|e| anyhow::anyhow!("encode req: {e}"))?;
    write_frame(&mut send, &payload)
        .await
        .map_err(|e| anyhow::anyhow!("write req: {e}"))?;

    let (resp, resp_ext) = read_client_response(&mut recv).await?;
    anyhow::ensure!(resp.body.ok, "delivery refused: {:?}", resp_ext.error());
    let total = resp_ext
        .size_proof()
        .map(decdn_protocol::SizeProof::size)
        .ok_or_else(|| anyhow::anyhow!("an ok response carries a size proof"))?;
    // B forwards + meters WIRE bytes (bao: content + interleaved proof), so the
    // closing-voucher / completeness boundary is the bao-encoded size, not the
    // content `total_bytes`. The per-interval boundary is unchanged — both sides
    // count the same forwarded wire bytes into `interval_bytes`.
    let expected_wire =
        decdn_cache::range_pull::bao_encoded_size(total, &bao_tree::ChunkRanges::all());
    let interval_bytes = CHUNK_BYTES;

    let mut buf = BytesMut::new();
    let mut cumulative: u64 = 0;
    let mut acks: u64 = 0;
    let mut paid_wire: u64 = 0;
    // Set once a `StopPayingAfter` leaf has paid its last voucher.
    let mut hold_until: Option<tokio::time::Instant> = None;
    // B sends only against credit, so the leaf pays one interval ahead and tops
    // the credit up each time delivery reaches it. Each voucher is one ack.
    loop {
        if hold_until.is_none() && cumulative >= paid_wire && paid_wire < expected_wire {
            paid_wire = paid_wire.saturating_add(interval_bytes).min(expected_wire);
            leaf_pay(&mut send, leaf_eth, pool_id, provider, rate, paid_wire).await?;
            acks += 1;
            match mode {
                LeafMode::DropAfter(n) if n == acks => {
                    conn.close(0u32.into(), b"leaf-drop");
                    return Ok(LeafOutcome {
                        received: cumulative,
                        acks,
                        paid_wire,
                        completed: false,
                        hash_ok: false,
                    });
                }
                LeafMode::StopPayingAfter { acks: n, hold } if n == acks => {
                    hold_until = Some(tokio::time::Instant::now() + hold);
                }
                _ => {}
            }
        }
        let msg = match hold_until {
            None => read_client(&mut recv).await?,
            Some(deadline) => match tokio::time::timeout_at(deadline, read_client(&mut recv)).await
            {
                // An early stream error or read failure means B dropped the
                // unpaid leaf, which this mode exists to catch.
                Ok(Err(e)) => anyhow::bail!("leaf read failed during the unpaid hold: {e}"),
                Ok(Ok(ClientMessage::StreamError(e))) => {
                    anyhow::bail!("B ended the stream during the unpaid hold: {e:?}")
                }
                Err(_) => {
                    conn.close(0u32.into(), b"leaf-hold");
                    return Ok(LeafOutcome {
                        received: cumulative,
                        acks,
                        paid_wire,
                        completed: false,
                        hash_ok: false,
                    });
                }
                Ok(Ok(msg)) => msg,
            },
        };
        match msg {
            ClientMessage::ChunkData(chunk) => {
                buf.extend_from_slice(chunk.bytes());
                cumulative = cumulative.saturating_add(chunk.bytes().len() as u64);
            }
            ClientMessage::StreamEnd => break,
            ClientMessage::StreamError(e) => anyhow::bail!("leaf saw stream error: {e:?}"),
            other => anyhow::bail!("unexpected message mid-delivery: {other:?}"),
        }
    }
    conn.close(0u32.into(), b"done");
    // Decode the accumulated bao wire back to plaintext to verify the content
    // hash; `received` reports the decoded CONTENT length (what the callers'
    // `received == total_bytes` assertions expect), falling back to the raw wire
    // count if the stream did not verify.
    let decoded = decode_bao_whole(hash, total, &buf);
    Ok(LeafOutcome {
        received: decoded.as_ref().map_or(cumulative, |p| p.len() as u64),
        acks,
        paid_wire,
        completed: true,
        hash_ok: decoded.is_some_and(|p| support::register_payload(&p) == hash),
    })
}

/// Build node B: an empty-cache `ClientHandler` with the window-paced provider
/// (pointing at upstream `providers`) and the leaf's lane registered. Returns
/// the handler, B's dial target, B's endpoint, and the buyer-progress log.
#[allow(clippy::too_many_arguments)]
async fn build_node_b(
    a_id: iroh::PublicKey,
    a_addr: std::net::SocketAddr,
    hash: Hash,
    ab_pool_id: B256,
    b_buyer: &Arc<PrivateKeySigner>,
    leaf_pool_id: B256,
    leaf_eth_addr: Address,
    leaf_deposit: U256,
    max_blob_size_bytes: u64,
) -> Result<(
    Arc<decdn_node::handlers::client::ClientHandler>,
    EndpointAddr,
    iroh::Endpoint,
    Arc<Mutex<Vec<ProgressEntry>>>,
    decdn_cache::CacheEngine,
    Arc<Metrics>,
    Arc<LocalReputation>,
    Address,
)> {
    build_node_b_with_leaves(
        a_id,
        a_addr,
        hash,
        ab_pool_id,
        b_buyer,
        &[(leaf_pool_id, leaf_eth_addr, leaf_eth_addr, leaf_deposit)],
        max_blob_size_bytes,
        64,
        DEFAULT_TEST_PULL_DEADLINES,
    )
    .await
}

/// Like [`build_node_b`] but registers an arbitrary set of leaf lanes in B's
/// store, so a test can drive multiple concurrent leaf requests against the same
/// node B (each leaf needs its own lane to avoid sharing voucher state). The
/// single-leaf [`build_node_b`] is a thin wrapper over this.
///
/// `engine_max_blob_mb` caps B's cache-engine store (`CacheEngine::open`'s
/// `max_blob_mb`). It is independent of the handler's `max_blob_size_bytes`
/// (which gates the *serve*): setting the engine cap below the blob size while
/// leaving the handler cap permissive lets a test force `tee.finish()` to reject
/// the promote on an otherwise-successful delivery (#896). Most callers pass the
/// default `64`.
///
/// Each leaf is `(pool_id, funder, voucher_signer, deposit)`. The two address
/// legs are distinct on purpose: the pool owner may authorize a delegate
/// `voucher_signer` (ADR 003 § Capability delegation) that is not the funder,
/// and the ADR 011 compliance gates key on the FUNDER. Passing the same address
/// twice is the undelegated default.
///
/// `node_pull_deadlines` is B's own upstream `(pull_timeout, stall_timeout)`. Pass
/// [`DEFAULT_TEST_PULL_DEADLINES`] unless the test is about the deadline gate itself — see
/// [`provisioned_origin_with_deadlines`] for the one case that is.
#[allow(clippy::too_many_arguments)]
async fn build_node_b_with_leaves(
    a_id: iroh::PublicKey,
    a_addr: std::net::SocketAddr,
    hash: Hash,
    ab_pool_id: B256,
    b_buyer: &Arc<PrivateKeySigner>,
    leaves: &[(B256, Address, Address, U256)],
    max_blob_size_bytes: u64,
    engine_max_blob_mb: u64,
    node_pull_deadlines: (Duration, Duration),
) -> Result<(
    Arc<decdn_node::handlers::client::ClientHandler>,
    EndpointAddr,
    iroh::Endpoint,
    Arc<Mutex<Vec<ProgressEntry>>>,
    decdn_cache::CacheEngine,
    Arc<Metrics>,
    Arc<LocalReputation>,
    Address,
)> {
    build_node_b_with_store(
        a_id,
        a_addr,
        hash,
        ab_pool_id,
        b_buyer,
        leaves,
        max_blob_size_bytes,
        engine_max_blob_mb,
        node_pull_deadlines,
        |store| Arc::new(store) as Arc<dyn PoolStateStore>,
    )
    .await
}

/// Like [`build_node_b_with_leaves`], but `wrap_store` wraps B's seeded lane
/// store before the handler takes it, so a test can inject a store fault on the
/// leaf-facing lane.
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
async fn build_node_b_with_store(
    a_id: iroh::PublicKey,
    a_addr: std::net::SocketAddr,
    hash: Hash,
    ab_pool_id: B256,
    b_buyer: &Arc<PrivateKeySigner>,
    leaves: &[(B256, Address, Address, U256)],
    max_blob_size_bytes: u64,
    engine_max_blob_mb: u64,
    node_pull_deadlines: (Duration, Duration),
    wrap_store: impl FnOnce(MemoryPoolStateStore) -> Arc<dyn PoolStateStore>,
) -> Result<(
    Arc<decdn_node::handlers::client::ClientHandler>,
    EndpointAddr,
    iroh::Endpoint,
    Arc<Mutex<Vec<ProgressEntry>>>,
    decdn_cache::CacheEngine,
    Arc<Metrics>,
    Arc<LocalReputation>,
    Address,
)> {
    let b_sk = fresh_key();
    let b_id = b_sk.public();
    let b_eth = Arc::new(PrivateKeySigner::random());
    let (ep_b, addr_b) = local_endpoint(b_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    // Prime B's iroh address cache for A so NodeId-only dialing in the pull
    // resolves (same priming the buffered tests use).
    learn_addr(&ep_b, EndpointAddr::new(a_id).with_ip_addr(a_addr)).await?;

    let local_rep = Arc::new(LocalReputation::new(LocalReputationConfig::default())?);
    let b_metrics = Arc::new(Metrics::new());
    let providers = vec![DhtNodeId::from_bytes(*a_id.as_bytes())];
    let (origin, _engine, recorded, _engine_tmp) = provisioned_origin_with_deadlines(
        &ep_b,
        DhtNodeId::from_bytes(*b_id.as_bytes()),
        hash,
        ab_pool_id,
        b_buyer,
        &local_rep,
        &b_metrics,
        providers,
        node_pull_deadlines,
        max_blob_size_bytes,
    )
    .await;

    // B's empty cache (the tee fills it) and the leaf's lane in B's store.
    let cache_tmp = tempfile::tempdir()?;
    let cache_b =
        decdn_cache::CacheEngine::open(cache_tmp.path(), vec![], engine_max_blob_mb).await?;
    let cache_handle = cache_b.clone();
    // Leak the tempdir guard for the test's lifetime (kept alive by the returned
    // engine's open store anyway).
    std::mem::forget(cache_tmp);
    let store_b = MemoryPoolStateStore::new();
    // Each leaf's seller-side lane is keyed by `(pool_id, voucher_signer, this
    // operator)` — B's own operator address is the provider leg (dispatch.rs
    // resolves it from `self.eth_signer`), so the seeded lane must name `b_eth`,
    // never the leaf's own key. The stub pool-view maps each pool to its funder
    // (the ADR 011 subject, `getPool.owner`) and its deposit (the floor-`M`
    // solvency `remaining`).
    let mut pool_status_map: HashMap<B256, decdn_node::pool_view::PoolStatus> = HashMap::new();
    for (leaf_pool_id, leaf_funder, leaf_voucher_signer, leaf_deposit) in leaves {
        store_b.record(&LaneState::hydrate(
            *leaf_pool_id,
            *leaf_voucher_signer,
            b_eth.address(),
            *leaf_deposit,
            u64::MAX,
            U256::ZERO,
            None,
            decdn_incentive::LaneChain::NONE,
        ))?;
        pool_status_map.insert(
            *leaf_pool_id,
            decdn_node::pool_view::PoolStatus {
                owner: *leaf_funder,
                remaining: *leaf_deposit,
                lifecycle: decdn_node::pool_view::Lifecycle::Open,
            },
        );
    }
    let pool_view = Arc::new(StubPoolView {
        status: pool_status_map,
    }) as Arc<dyn decdn_node::pool_view::PoolView>;
    let limiter = permissive_limiter(&b_metrics);
    let domains = HandlerDomains {
        stream_dom: stream_domain(),
        voucher: voucher_dom(),
        binding: binding_dom(),
    };
    let handler_b = build_handler_full_configured(
        b_id,
        &b_eth,
        &b_metrics,
        limiter,
        cache_b,
        wrap_store(store_b),
        RATE,
        &domains,
        16,
        |deps| {
            // Credit-paced pull-through (ADR 037): the deadline accommodates the
            // full discover→open→pull, paced by what the downstream lane has
            // paid.
            deps.pull_through = Some(Duration::from_secs(20));
            deps.pull_through_origin = Some(Arc::new(origin));
            support::set_pool_view(deps, pool_view);
        },
    )?;

    let target = EndpointAddr::new(b_id).with_ip_addr(addr_b);
    Ok((
        handler_b,
        target,
        ep_b,
        recorded,
        cache_handle,
        b_metrics,
        local_rep,
        b_eth.address(),
    ))
}

/// Spin up A (holds the blob, serves the client protocol). Returns the pieces the
/// caller needs to build B and run the leaf.
async fn spawn_node_a(
    payload: &[u8],
    ab_pool_id: B256,
    b_buyer_addr: Address,
) -> Result<(
    iroh::PublicKey,
    std::net::SocketAddr,
    Arc<PrivateKeySigner>,
    iroh::Endpoint,
    tokio::task::JoinHandle<()>,
)> {
    let (a_id, addr_a, a_eth, ep_a, task_a, _metrics) =
        spawn_node_a_metered(payload, ab_pool_id, b_buyer_addr).await?;
    Ok((a_id, addr_a, a_eth, ep_a, task_a))
}

/// [`spawn_node_a`], also returning A's metrics, so a test can count the paid
/// streams A served.
async fn spawn_node_a_metered(
    payload: &[u8],
    ab_pool_id: B256,
    b_buyer_addr: Address,
) -> Result<(
    iroh::PublicKey,
    std::net::SocketAddr,
    Arc<PrivateKeySigner>,
    iroh::Endpoint,
    tokio::task::JoinHandle<()>,
    Arc<Metrics>,
)> {
    let hash = support::register_payload(payload);
    let (cache_a, hash_a, tmp_a) = cache_with_blob(payload).await?;
    anyhow::ensure!(hash_a == hash, "fixture hash mismatch");
    std::mem::forget(tmp_a);
    let a_sk = fresh_key();
    let a_id = a_sk.public();
    let a_eth = Arc::new(PrivateKeySigner::random());
    let store_a = Arc::new(MemoryPoolStateStore::new());
    store_a.record(&LaneState::hydrate(
        ab_pool_id,
        b_buyer_addr,
        a_eth.address(),
        U256::from(DEPOSIT_MICRO_USDC),
        u64::MAX,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    ))?;
    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);
    let domains = HandlerDomains {
        stream_dom: stream_domain(),
        voucher: voucher_dom(),
        binding: binding_dom(),
    };
    let handler_a = build_handler_full(
        a_id,
        &a_eth,
        &metrics,
        limiter,
        cache_a,
        store_a as Arc<dyn PoolStateStore>,
        RATE,
        &domains,
        16,
    )?;
    let (ep_a, addr_a) = local_endpoint(a_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let task_a = spawn_a_server(ep_a.clone(), handler_a);
    Ok((a_id, addr_a, a_eth, ep_a, task_a, metrics))
}

/// Wait for B's ranged pull to close an `upstream_stream` span for `hash` from
/// peer `a_id` on pool `pool_id` with `outcome`, under the pull thread's
/// `serve_miss_pull`. The pull thread closes the span after the serve leg ends,
/// so the test polls rather than reading once.
async fn await_run_outcome(
    spans: &support::SpanCapture,
    hash: Hash,
    outcome: &str,
    a_id: iroh::PublicKey,
    pool_id: B256,
) -> Result<()> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let runs = spans.matching("upstream_stream", "hash", &hash.to_string());
        if runs.iter().any(|s| {
            s.parent == Some("serve_miss_pull")
                && s.fields.get("outcome").map(String::as_str) == Some(outcome)
                && s.fields.get("peer") == Some(&a_id.to_string())
                && s.fields.get("pool_id") == Some(&pool_id.to_string())
        }) {
            return Ok(());
        }
        anyhow::ensure!(
            tokio::time::Instant::now() < deadline,
            "no `{outcome}` upstream_stream run: {runs:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// #2348: the miss serve loop to `peer` records its waits and its path on its
/// `serve_stream` span for `hash`. Its first frame waits on the upstream
/// pull, so its store wait is not zero.
async fn assert_miss_serve_waits(
    spans: &support::SpanCapture,
    peer: &str,
    hash: Hash,
    payload_len: u64,
) -> Result<()> {
    let key = hash.to_string();
    let serve = || {
        spans
            .matching("serve_stream", "peer", peer)
            .into_iter()
            .find(|s| s.fields.get("hash") == Some(&key) && s.fields.contains_key("store_wait_ns"))
    };
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while serve().is_none() && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let span = serve().ok_or_else(|| anyhow::anyhow!("no serve_stream span to {peer}"))?;
    support::assert_serve_waits_recorded(&span, payload_len)?;
    anyhow::ensure!(
        span.fields
            .get("store_wait_ns")
            .and_then(|v| v.parse::<u64>().ok())
            .is_some_and(|ns| ns > 0),
        "the miss waits on the pull: {span:?}"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn window_pull_through_serves_and_caches_full_blob() -> Result<()> {
    let spans = support::capture_spans();
    // 1.5x the pacing window (which floors at `PULL_WINDOW_FLOOR`, ADR 003
    // §Credit window), so the pull crosses exactly one window boundary and pauses
    // once, with a real remainder left to resume. The window — not `CHUNK_BYTES` —
    // is what sets the span boundary: the pull leg paces in CONTENT while the
    // client pays in WIRE, so its floor clears a chunk by both group roundings that
    // separate the two.
    let window = decdn_client::PULL_WINDOW_FLOOR;
    let payload_len = usize::try_from(window.saturating_mul(3) / 2).unwrap_or(usize::MAX);
    let payload = vec![0xCDu8; payload_len];
    let hash = support::register_payload(&payload);
    let total_bytes = u64::try_from(payload_len).unwrap_or(u64::MAX);

    let ab_pool_id = B256::repeat_byte(0xA1);
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let (a_id, a_addr, a_eth, ep_a, task_a) =
        spawn_node_a(&payload, ab_pool_id, b_buyer.address()).await?;

    let leaf_eth = Arc::new(PrivateKeySigner::random());
    let leaf_pool_id = B256::repeat_byte(0x1F);
    let (handler_b, b_target, ep_b, recorded, cache_b, b_metrics, _local_rep, b_operator) =
        build_node_b(
            a_id,
            a_addr,
            hash,
            ab_pool_id,
            &b_buyer,
            leaf_pool_id,
            leaf_eth.address(),
            U256::from(DEPOSIT_MICRO_USDC),
            0,
        )
        .await?;
    let task_b = spawn_server(ep_b.clone(), handler_b);

    let leaf_sk = fresh_key();
    let leaf_node_id = B256::from(*leaf_sk.public().as_bytes());
    let (leaf_ep, _) = local_endpoint(leaf_sk, vec![]).await?;
    let outcome = leaf_paced_pull(
        &leaf_ep,
        b_target,
        leaf_node_id,
        &leaf_eth,
        b_operator,
        leaf_pool_id,
        hash,
        RATE,
        None,
    )
    .await?;

    anyhow::ensure!(outcome.completed, "leaf delivery did not complete");
    anyhow::ensure!(outcome.hash_ok, "leaf received bytes failed the hash check");
    anyhow::ensure!(
        outcome.received == total_bytes,
        "leaf received {} of {total_bytes} bytes",
        outcome.received
    );
    // The headline #856 behavior: the payload (1.5x the pacing window) exceeds the
    // default window, so the pull MUST have paused at the window frontier and
    // resumed as the leaf's vouchers cleared. Assert the pause actually fired —
    // a regression that broke the resume could still pass the full-delivery
    // checks above (the blob would simply never arrive), so pin the pause
    // explicitly rather than only implicitly.
    anyhow::ensure!(
        counter_value(&b_metrics, "node_pull_through_window_paused_total")? >= 1,
        "the window pause/resume path must have engaged for a blob larger than the window"
    );
    // B cached the (verified) blob — it is now a holder for future requests.
    anyhow::ensure!(
        cache_b.has(hash).await?,
        "B must promote the teed blob on a complete delivery"
    );
    // B's buyer lane to A advanced across two upstream legs: the pull leg paces
    // on the stream credit the leaf has paid for, so the window pause at the
    // frontier (proven above) forces a second open. Where the first leg ends
    // depends on when the leaf's next payment lands. Each leg re-sends the bao
    // proof path to its start (ADR 038 meters WIRE: content + interleaved proof),
    // so the watermark is the single encoding plus at most one proof path, and
    // each leg rounds its amount up per chunk on its own.
    let single_wire = u64::try_from(honest_bao_wire_range(&payload, 0, 0)?.len())?;
    let group = decdn_cache::CHUNK_GROUP_BYTES;
    let proof_path = support::bao_wire_len(total_bytes, 0, group).saturating_sub(group);
    let log = progress_log(&recorded)?;
    let [(provider, bytes, amount)] = log.as_slice() else {
        anyhow::bail!("expected one upstream watermark for A, got {log:?}");
    };
    let bytes = u64::try_from(*bytes)?;
    anyhow::ensure!(
        *provider == a_eth.address()
            && (single_wire..=single_wire + proof_path).contains(&bytes)
            && *amount >= min_payment(bytes, RATE)
            && *amount <= min_payment(bytes, RATE) + U256::from(2u64),
        "expected B's upstream watermark at the full blob ({single_wire} wire bytes plus at \
         most one {proof_path}-byte proof path), got {log:?}"
    );

    // Two upstream legs: the primed handshake pull, then the open after the window
    // pause (the two-leg watermark above).
    assert_relay_counted(&b_metrics, u64::try_from(payload.len())?, 2).await?;

    assert_miss_serve_waits(&spans, &leaf_ep.id().to_string(), hash, total_bytes).await?;

    shutdown([task_a, task_b], [&leaf_ep, &ep_b, &ep_a]).await?;

    // The ranged pull runs on its own thread and runtime; each run from A is an
    // `upstream_stream` span under the pull thread's `serve_miss_pull`, with the
    // `serve_stream` join keys. The first leg is A's discovery open, opened
    // under `serve_stream` before the pull starts and adopted as the primed
    // handshake pull; the later leg opens under the run's span.
    await_run_outcome(&spans, hash, "filled", a_id, ab_pool_id).await?;
    let discovered = spans.matching("discovery_open", "hash", &hash.to_string());
    let opens = spans.matching("open_progressive_pull", "hash", &hash.to_string());
    anyhow::ensure!(
        discovered.iter().any(|s| {
            s.fields.get("byte_offset").map(String::as_str) == Some("0")
                && s.parent == Some("serve_stream")
        }) && opens.iter().all(|s| {
            s.fields.get("byte_offset").map(String::as_str) != Some("0")
                && s.parent == Some("upstream_stream")
        }) && !opens.is_empty(),
        "the first leg is the discovery open under serve_stream, the later leg nests under \
         upstream_stream: {discovered:?} {opens:?}"
    );
    Ok(())
}

/// The serve-miss handshake is the pull leg's first leg (#2063). A's open
/// reports the blob's size, so B's handshake opens `[0, window)` (the first leg
/// its paced pull draws) instead of a whole-blob open it would drop, and the pull
/// leg adopts it. A therefore serves exactly the two paid legs, `[0, window)`
/// and `[window, end)`, and no throwaway open.
#[tokio::test(flavor = "multi_thread")]
async fn window_pull_through_handshake_is_the_first_pull_leg() -> Result<()> {
    let window = decdn_client::PULL_WINDOW_FLOOR;
    let payload_len = usize::try_from(window.saturating_mul(3) / 2).unwrap_or(usize::MAX);
    let payload = vec![0x5Au8; payload_len];
    let hash = support::register_payload(&payload);
    let total_bytes = u64::try_from(payload_len).unwrap_or(u64::MAX);

    let ab_pool_id = B256::repeat_byte(0xA1);
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let (a_id, a_addr, _, ep_a, task_a, a_metrics) =
        spawn_node_a_metered(&payload, ab_pool_id, b_buyer.address()).await?;

    let leaf_eth = Arc::new(PrivateKeySigner::random());
    let leaf_pool_id = B256::repeat_byte(0x1F);
    let (handler_b, b_target, ep_b, _recorded, _cache_b, _b_metrics, _local_rep, b_operator) =
        build_node_b(
            a_id,
            a_addr,
            hash,
            ab_pool_id,
            &b_buyer,
            leaf_pool_id,
            leaf_eth.address(),
            U256::from(DEPOSIT_MICRO_USDC),
            0,
        )
        .await?;
    let task_b = spawn_server(ep_b.clone(), handler_b);

    let leaf_sk = fresh_key();
    let leaf_node_id = B256::from(*leaf_sk.public().as_bytes());
    let (leaf_ep, _) = local_endpoint(leaf_sk, vec![]).await?;
    let outcome = leaf_paced_pull(
        &leaf_ep,
        b_target,
        leaf_node_id,
        &leaf_eth,
        b_operator,
        leaf_pool_id,
        hash,
        RATE,
        None,
    )
    .await?;
    anyhow::ensure!(
        outcome.completed && outcome.hash_ok && outcome.received == total_bytes,
        "leaf delivery must complete byte-exact: {outcome:?}"
    );
    let served = counter_value(&a_metrics, "serve_cache_hit_total")?;
    anyhow::ensure!(
        served == 2,
        "A must serve only the two paid legs, the first of them the handshake's: served {served}"
    );

    shutdown([task_a, task_b], [&leaf_ep, &ep_b, &ep_a]).await?;
    Ok(())
}

/// A multi-MB blob completes on the fused serve-miss path with payment running
/// well past the window floor (#1893).
///
/// The serve leg sends against paid WIRE bytes; the pull leg draws on the paid
/// CONTENT frontier, which is always smaller. The pull's draw can therefore
/// close while the serve leg still has credit, and the serve encoder waits on
/// a leaf or a proof node that only the pull can fetch — while it waits, it
/// collects no voucher. The pull must still fetch the span the encoder waits
/// on, or neither leg ever moves again. At 8 MiB, several MiB of the delivery
/// run in that regime.
#[tokio::test(flavor = "multi_thread")]
async fn window_pull_through_completes_a_multi_mb_blob() -> Result<()> {
    let payload_len: usize = 8 * 1024 * 1024;
    let mut payload = vec![0u8; payload_len];
    let mut x: u32 = 0x2545_f491;
    for b in &mut payload {
        x ^= x << 13;
        x ^= x >> 17;
        x ^= x << 5;
        *b = x.to_le_bytes().first().copied().unwrap_or(0);
    }
    let hash = support::register_payload(&payload);
    let total_bytes = u64::try_from(payload_len).unwrap_or(u64::MAX);

    let ab_pool_id = B256::repeat_byte(0xA3);
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let (a_id, a_addr, _, ep_a, task_a) =
        spawn_node_a(&payload, ab_pool_id, b_buyer.address()).await?;

    let leaf_eth = Arc::new(PrivateKeySigner::random());
    let leaf_pool_id = B256::repeat_byte(0x3F);
    let (handler_b, b_target, ep_b, _recorded, cache_b, b_metrics, _local_rep, b_operator) =
        build_node_b(
            a_id,
            a_addr,
            hash,
            ab_pool_id,
            &b_buyer,
            leaf_pool_id,
            leaf_eth.address(),
            U256::from(DEPOSIT_MICRO_USDC),
            0,
        )
        .await?;
    let task_b = spawn_server(ep_b.clone(), handler_b);

    let leaf_sk = fresh_key();
    let leaf_node_id = B256::from(*leaf_sk.public().as_bytes());
    let (leaf_ep, _) = local_endpoint(leaf_sk, vec![]).await?;
    let outcome = tokio::time::timeout(
        Duration::from_mins(1),
        leaf_paced_pull(
            &leaf_ep,
            b_target,
            leaf_node_id,
            &leaf_eth,
            b_operator,
            leaf_pool_id,
            hash,
            RATE,
            None,
        ),
    )
    .await
    .map_err(|_| anyhow::anyhow!("the fused serve-miss delivery stalled"))??;

    anyhow::ensure!(outcome.completed, "leaf delivery did not complete");
    anyhow::ensure!(outcome.hash_ok, "leaf received bytes failed the hash check");
    anyhow::ensure!(
        outcome.received == total_bytes,
        "leaf received {} of {total_bytes} bytes",
        outcome.received
    );
    anyhow::ensure!(
        counter_value(&b_metrics, "node_pull_through_window_paused_total")? >= 1,
        "the pull must have paused on its window for a blob this far past the floor"
    );
    anyhow::ensure!(
        cache_b.has(hash).await?,
        "B must promote the teed blob on a complete delivery"
    );

    shutdown([task_a, task_b], [&leaf_ep, &ep_b, &ep_a]).await?;
    Ok(())
}

/// COMPLIANCE REGRESSION GUARD (ADR 011), WINDOW half.
///
/// `client_loopback.rs`'s `takedown_mid_stream_terminates_the_delivery` pins
/// the same property on the cache-hit `delivery.rs` path, but it structurally
/// cannot reach this one: its harness wires no `pull_through_origin`, and
/// `serve_via_window_pull_through` is only entered when that provider is
/// `Some`. Here nothing is refused at open time, so the request is admitted,
/// B starts fusing the upstream pull with downstream delivery, and only then
/// does a regional notice list the hash's tag. The window loop's per-frame
/// re-check must cut the 12 MiB delivery off.
#[tokio::test(flavor = "multi_thread")]
async fn window_pull_through_listing_mid_stream_cuts_off_the_delivery() -> Result<()> {
    // Many 1 MiB chunks, so plenty of re-check boundaries remain
    // after the listing lands. Kept under node A's 16 MiB engine cap.
    let payload = vec![0x6Bu8; 12 * 1024 * 1024];
    let hash = support::register_payload(&payload);

    let ab_pool_id = B256::repeat_byte(0xA7);
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let (a_id, a_addr, _, ep_a, task_a) =
        spawn_node_a(&payload, ab_pool_id, b_buyer.address()).await?;

    // The leaf funds with `leaf_funder` but signs every voucher (and its client
    // binding) with `leaf_delegate` — the split this test exists to police.
    let leaf_funder = Arc::new(PrivateKeySigner::random());
    let leaf_delegate = Arc::new(PrivateKeySigner::random());
    let leaf_pool_id = B256::repeat_byte(0x2F);
    let (handler_b, b_target, ep_b, _recorded, cache_b, b_metrics, _local_rep, b_operator) =
        build_node_b_with_leaves(
            a_id,
            a_addr,
            hash,
            ab_pool_id,
            &b_buyer,
            &[(
                leaf_pool_id,
                leaf_funder.address(),
                leaf_delegate.address(),
                U256::from(DEPOSIT_MICRO_USDC),
            )],
            0,
            64,
            DEFAULT_TEST_PULL_DEADLINES,
        )
        .await?;
    let task_b = spawn_server(ep_b.clone(), handler_b);

    let leaf_sk = fresh_key();
    let leaf_node_id = B256::from(*leaf_sk.public().as_bytes());
    let (leaf_ep, _) = local_endpoint(leaf_sk, vec![]).await?;
    let pull_ep = leaf_ep.clone();
    let leaf_signer = Arc::clone(&leaf_delegate);
    let leaf = tokio::spawn(async move {
        leaf_paced_pull(
            &pull_ep,
            b_target,
            leaf_node_id,
            &leaf_signer,
            b_operator,
            leaf_pool_id,
            hash,
            RATE,
            None,
        )
        .await
    });

    // Wait until the window loop is demonstrably running: the pause counter only
    // ticks inside it. Listing the tag before this would race the open-time
    // gates and prove nothing.
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while counter_value(&b_metrics, "node_pull_through_window_paused_total")? == 0 {
        anyhow::ensure!(
            std::time::Instant::now() < deadline,
            "the window pull-through loop never engaged; the test never reached the \
             mid-stream re-check"
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    cache_b.set_chain_deny_tags([decdn_protocol::deny_tag(hash.as_bytes())].into());

    let outcome = tokio::time::timeout(Duration::from_secs(45), leaf)
        .await
        .map_err(|_| anyhow::anyhow!("the leaf pull never returned"))??;
    anyhow::ensure!(
        outcome.is_err(),
        "delivery completed for a listed hash — the window loop's mid-stream \
         re-check did not run: {outcome:?}"
    );
    // The dispatch sink counts the stop once the serve task returns, which can
    // trail the leaf seeing the reset.
    support::assert_inbound_failures_attributed(&b_metrics, 1).await?;
    assert_counter(&b_metrics, "serve_stream_terminated_takedown_total", 1)?;

    shutdown([task_a, task_b], [&leaf_ep, &ep_b, &ep_a]).await?;
    Ok(())
}

/// #1560 END TO END, over the wire the client actually reads: when B cannot open its
/// upstream pull because of a fault in B, the leaf must be refused `Declined` — not the
/// signed `NotFound` that says the content does not exist.
///
/// This is the claim the issue makes, and the only test that can settle it. Everything
/// upstream of the wire can be right — the verdict classified, the counter bumped, the
/// `warn!` emitted — while the client is still told the blob is absent; that combination is
/// exactly what shipped. So the assertion is on what the leaf reads back.
///
/// B's fault is a zero `stall_timeout`, which `NodeOriginConfig::deadlines()` refuses and
/// marks `LocalPullFault` (see [`provisioned_origin_with_deadlines`]). A is healthy and
/// holds the blob throughout — that is the point. The blob exists, is reachable, and is one
/// hop away; the only thing wrong is B, and `NotFound` is therefore a false statement about
/// the content rather than a harsh-but-true one.
///
/// Both counters are asserted, in both directions. The wire code and the reject reason are
/// separate decisions (seven server-side reasons collapse onto `NotFound`), so a fix that
/// moved one without the other would leave an operator's `cache_miss` tally absorbing an
/// outage — the noisiest benign counter on the serve path hiding the loudest fault.
#[tokio::test(flavor = "multi_thread")]
async fn window_pull_through_local_fault_refuses_internal_error_not_not_found() -> Result<()> {
    let payload = vec![0xC1u8; 64 * 1024];
    let hash = support::register_payload(&payload);

    let ab_pool_id = B256::repeat_byte(0xA1);
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let (a_id, a_addr, _, ep_a, task_a) =
        spawn_node_a(&payload, ab_pool_id, b_buyer.address()).await?;

    let leaf_eth = Arc::new(PrivateKeySigner::random());
    let leaf_pool_id = B256::repeat_byte(0x1F);
    let (handler_b, b_target, ep_b, _recorded, _cache_b, b_metrics, _local_rep, b_operator) =
        build_node_b_with_leaves(
            a_id,
            a_addr,
            hash,
            ab_pool_id,
            &b_buyer,
            &[(
                leaf_pool_id,
                leaf_eth.address(),
                leaf_eth.address(),
                U256::from(DEPOSIT_MICRO_USDC),
            )],
            0,
            64,
            // B's fault: no stall budget, so no upstream pull may legally run.
            (Duration::from_secs(20), Duration::ZERO),
        )
        .await?;
    let task_b = spawn_server(ep_b.clone(), handler_b);

    let leaf_sk = fresh_key();
    let leaf_node_id = B256::from(*leaf_sk.public().as_bytes());
    let (leaf_ep, _) = local_endpoint(leaf_sk, vec![]).await?;
    let refusal = leaf_paced_pull(
        &leaf_ep,
        b_target,
        leaf_node_id,
        &leaf_eth,
        b_operator,
        leaf_pool_id,
        hash,
        RATE,
        None,
    )
    .await
    .err()
    .ok_or_else(|| anyhow::anyhow!("B cannot pay for the upstream pull, so it cannot serve"))?;
    let refusal = refusal.to_string();
    anyhow::ensure!(
        refusal.contains("Declined"),
        "B's own broken deadline config must be reported as B declining, got: {refusal}"
    );
    anyhow::ensure!(
        !refusal.contains("NotFound"),
        "the blob is on A, one hop away — signing the leaf a `NotFound` is a false claim \
         about the content, which is the whole of #1560, got: {refusal}"
    );

    assert_counter(&b_metrics, "serve_stream_rejected_internal_error_total", 1)?;
    assert_counter(&b_metrics, "serve_stream_rejected_cache_miss_total", 0)?;
    // The fault is metered as ours on the pull leg too, and A — which behaved perfectly,
    // answering B's open and then never being asked for a paid stream — keeps a clean
    // record.
    assert_counter(&b_metrics, "node_pull_local_fault_total", 1)?;
    assert_counter(&b_metrics, "node_pull_unreachable_total", 0)?;

    shutdown([task_a, task_b], [&leaf_ep, &ep_b, &ep_a]).await?;
    Ok(())
}

/// The wire-level CONTROL for the test above: a healthy B whose upstream honestly lacks the
/// blob must still sign the leaf a `NotFound`.
///
/// Without this the fix is only pinned in one direction. `window.rs`'s
/// `miss_reason(fault_seen || miss.is_local_fault())` is the line #1560 changed, and
/// mutating it to a flat `miss_reason(true)` passes every other test in this file — the node
/// would answer `Declined` for every ordinary cache miss on the network, permanently
/// steering clients off healthy nodes. That is a worse failure than the bug being fixed,
/// because it fires constantly rather than only when a node is broken.
///
/// A refuses with `NotFound` (it does not hold the blob); B's own deadlines are fine, so
/// nothing about B is at fault.
#[tokio::test(flavor = "multi_thread")]
async fn window_pull_through_honest_upstream_miss_still_refuses_not_found() -> Result<()> {
    let payload = vec![0xC2u8; 64 * 1024];
    let hash = support::register_payload(&payload);
    let total_bytes = u64::try_from(payload.len()).unwrap_or(u64::MAX);

    let ab_pool_id = B256::repeat_byte(0xA2);
    let b_buyer = Arc::new(PrivateKeySigner::random());

    // A refuses every open: the honest "I don't have it" answer.
    let a_sk = fresh_key();
    let a_id = a_sk.public();
    let a_eth = Arc::new(PrivateKeySigner::random());
    let (ep_a, a_addr) = local_endpoint(a_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let task_a = spawn_a_missing_server(
        ep_a.clone(),
        Arc::clone(&a_eth),
        stream_domain(),
        total_bytes,
        RATE,
    );

    let leaf_eth = Arc::new(PrivateKeySigner::random());
    let leaf_pool_id = B256::repeat_byte(0x2F);
    let (handler_b, b_target, ep_b, _recorded, _cache_b, b_metrics, _local_rep, b_operator) =
        build_node_b_with_leaves(
            a_id,
            a_addr,
            hash,
            ab_pool_id,
            &b_buyer,
            &[(
                leaf_pool_id,
                leaf_eth.address(),
                leaf_eth.address(),
                U256::from(DEPOSIT_MICRO_USDC),
            )],
            0,
            64,
            DEFAULT_TEST_PULL_DEADLINES,
        )
        .await?;
    let task_b = spawn_server(ep_b.clone(), handler_b);

    let leaf_sk = fresh_key();
    let leaf_node_id = B256::from(*leaf_sk.public().as_bytes());
    let (leaf_ep, _) = local_endpoint(leaf_sk, vec![]).await?;
    let refusal = leaf_paced_pull(
        &leaf_ep,
        b_target,
        leaf_node_id,
        &leaf_eth,
        b_operator,
        leaf_pool_id,
        hash,
        RATE,
        None,
    )
    .await
    .err()
    .ok_or_else(|| anyhow::anyhow!("no upstream holds the blob, so B cannot serve it"))?;
    let refusal = refusal.to_string();
    anyhow::ensure!(
        refusal.contains("NotFound"),
        "an honest network-wide miss is exactly what a wire `NotFound` is for, got: {refusal}"
    );
    anyhow::ensure!(
        !refusal.contains("Declined"),
        "B is healthy — declining an ordinary miss would steer clients off a working \
         node on every cache miss, got: {refusal}"
    );

    assert_counter(&b_metrics, "serve_stream_rejected_cache_miss_total", 1)?;
    assert_counter(&b_metrics, "serve_stream_rejected_internal_error_total", 0)?;
    assert_counter(&b_metrics, "node_pull_local_fault_total", 0)?;

    shutdown([task_a, task_b], [&leaf_ep, &ep_b, &ep_a]).await?;
    Ok(())
}

/// #1054: an empty (0-byte) blob served via the fused window pull-through path.
/// This exercises the window pull leg's tee — `open_pull_leg` →
/// `UpstreamPull::finish` → tee promote → downstream `leaf_paced_pull` verify —
/// which the in-memory loopback e2e (`client_delivers_empty_blob`) does not
/// cover. For 0 wire bytes the window
/// never pauses, B pays A no voucher, and B still promotes the empty blob against
/// the empty root `support::register_payload(&[])`.
#[tokio::test(flavor = "multi_thread")]
async fn window_pull_through_serves_and_caches_empty_blob() -> Result<()> {
    let payload: Vec<u8> = Vec::new();
    let hash = support::register_payload(&payload);

    let ab_pool_id = B256::repeat_byte(0xA1);
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let (a_id, a_addr, _, ep_a, task_a) =
        spawn_node_a(&payload, ab_pool_id, b_buyer.address()).await?;

    let leaf_eth = Arc::new(PrivateKeySigner::random());
    let leaf_pool_id = B256::repeat_byte(0x1F);
    let (handler_b, b_target, ep_b, recorded, cache_b, _b_metrics, _local_rep, b_operator) =
        build_node_b(
            a_id,
            a_addr,
            hash,
            ab_pool_id,
            &b_buyer,
            leaf_pool_id,
            leaf_eth.address(),
            U256::from(DEPOSIT_MICRO_USDC),
            0,
        )
        .await?;
    let task_b = spawn_server(ep_b.clone(), handler_b);

    let leaf_sk = fresh_key();
    let leaf_node_id = B256::from(*leaf_sk.public().as_bytes());
    let (leaf_ep, _) = local_endpoint(leaf_sk, vec![]).await?;
    let outcome = leaf_paced_pull(
        &leaf_ep,
        b_target,
        leaf_node_id,
        &leaf_eth,
        b_operator,
        leaf_pool_id,
        hash,
        RATE,
        None,
    )
    .await?;

    anyhow::ensure!(outcome.completed, "leaf delivery did not complete");
    anyhow::ensure!(
        outcome.hash_ok,
        "leaf received bytes failed the empty-root check"
    );
    anyhow::ensure!(
        outcome.received == 0,
        "leaf received {} bytes, want 0",
        outcome.received
    );
    // B promotes the (verified) empty blob — it is now a discoverable holder.
    anyhow::ensure!(
        cache_b.has(hash).await?,
        "B must promote the teed empty blob"
    );
    // Zero wire bytes → B never pays A a voucher; the upstream watermark log is empty.
    anyhow::ensure!(
        progress_log(&recorded)?.is_empty(),
        "no upstream voucher for a 0-byte blob, got {:?}",
        progress_log(&recorded)?
    );

    shutdown([task_a, task_b], [&leaf_ep, &ep_b, &ep_a]).await?;
    Ok(())
}

/// #895 (#305 no-double-spend): two concurrent same-hash leaf requests against a
/// node B with an empty cache must open exactly ONE upstream pull. The first
/// request becomes the `claim_fill` Owner and pulls from A; the second is an
/// Attach observer that serves from the shared `FillSession` concurrently rather
/// than opening a second upstream pull — which would double-spend real USDC on
/// the B↔A lane. The cache-level coalescing primitive is unit-tested
/// (`engine.rs`); this pins the handler-side consequence at the layer that
/// actually spends.
///
/// Determinism: a gated upstream A answers B's (single) upstream request's header,
/// then holds its bytes. B's handshake is its owner pull (#2063), and B becomes
/// the `claim_fill` Owner once it reads that header, so the test waits for that
/// claim: B's cache is still empty and the owner pull is in flight, and the second
/// leaf — launched while the gate is held — is expected to Attach. The
/// no-double-spend assertions hold for every interleaving regardless.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::too_many_lines)]
async fn window_pull_through_concurrent_same_hash_single_upstream_pull() -> Result<()> {
    // A sub-interval blob keeps the gated upstream's voucher exchange to one
    // closing voucher (a multi-window cadence would need an interleaved server);
    // coalescing is independent of blob size.
    let payload = vec![0xC0u8; 4096];
    let hash = support::register_payload(&payload);
    let total_bytes = u64::try_from(payload.len()).unwrap_or(u64::MAX);

    let ab_pool_id = B256::repeat_byte(0xA8);
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let (a_id, a_addr, _, ep_a, task_a, received, release) = spawn_gated_node_a(&payload).await?;

    // Two distinct leaf lanes so the two concurrent serves do not share voucher
    // state.
    let leaf1_eth = Arc::new(PrivateKeySigner::random());
    let leaf2_eth = Arc::new(PrivateKeySigner::random());
    let leaf1_pool_id = B256::repeat_byte(0x81);
    let leaf2_pool_id = B256::repeat_byte(0x82);
    let (handler_b, b_target, ep_b, recorded, cache_b, b_metrics, _local_rep, b_operator) =
        build_node_b_with_leaves(
            a_id,
            a_addr,
            hash,
            ab_pool_id,
            &b_buyer,
            &[
                (
                    leaf1_pool_id,
                    leaf1_eth.address(),
                    leaf1_eth.address(),
                    U256::from(DEPOSIT_MICRO_USDC),
                ),
                (
                    leaf2_pool_id,
                    leaf2_eth.address(),
                    leaf2_eth.address(),
                    U256::from(DEPOSIT_MICRO_USDC),
                ),
            ],
            0,
            64,
            DEFAULT_TEST_PULL_DEADLINES,
        )
        .await?;
    let task_b = spawn_server_concurrent(ep_b.clone(), handler_b);

    // Leaf 1: the owner pull. Spawn it, then wait for A to confirm B's single
    // upstream request landed (claim_fill Owner in flight, cache empty).
    let leaf1_sk = fresh_key();
    let leaf1_node_id = B256::from(*leaf1_sk.public().as_bytes());
    let (leaf1_ep, _) = local_endpoint(leaf1_sk, vec![]).await?;
    let leaf1_target = b_target.clone();
    let leaf1_eth_c = Arc::clone(&leaf1_eth);
    let leaf1_task = tokio::spawn(async move {
        leaf_paced_pull(
            &leaf1_ep,
            leaf1_target,
            leaf1_node_id,
            &leaf1_eth_c,
            b_operator,
            leaf1_pool_id,
            hash,
            RATE,
            None,
        )
        .await
    });

    // Bounded so a gated-server task that errored before signaling (e.g. B's
    // first upstream frame is no longer a bare `StreamRequest`) surfaces as a
    // readable failure instead of hanging until the CI job timeout.
    tokio::time::timeout(Duration::from_secs(20), received.notified())
        .await
        .map_err(|_| {
            anyhow::anyhow!(
                "gated upstream A never signaled `received` — its task likely errored \
                 before reading B's upstream StreamRequest"
            )
        })?;
    // A answers the header before it gates the bytes, and B claims its fill only
    // once it reads that header, so wait for the claim itself.
    tokio::time::timeout(Duration::from_secs(20), async {
        while cache_b.in_flight_total(hash).is_none() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .map_err(|_| anyhow::anyhow!("B never claimed its fill for leaf 1"))?;

    // Leaf 2: the coalescing request. With the gate still held, B's cache is empty
    // and leaf 1 owns the in-flight fill as the `claim_fill` Owner, so leaf 2
    // Attaches to it. The brief pause lets leaf 2 reach that branch before we
    // release A; the no-double-spend assertions below hold regardless of
    // interleaving.
    let leaf2_sk = fresh_key();
    let leaf2_node_id = B256::from(*leaf2_sk.public().as_bytes());
    let (leaf2_ep, _) = local_endpoint(leaf2_sk, vec![]).await?;
    let leaf2_target = b_target.clone();
    let leaf2_eth_c = Arc::clone(&leaf2_eth);
    let leaf2_task = tokio::spawn(async move {
        leaf_paced_pull(
            &leaf2_ep,
            leaf2_target,
            leaf2_node_id,
            &leaf2_eth_c,
            b_operator,
            leaf2_pool_id,
            hash,
            RATE,
            None,
        )
        .await
    });
    tokio::time::sleep(Duration::from_millis(250)).await;

    // Release A: bytes start flowing on the single upstream pull. Leaf 2, as the
    // Attach observer, has been running its own `serve_leg` over the shared
    // `FillSession` since it joined — it streams bytes to leaf 2 as they arrive
    // rather than waiting for the whole fill to finish — so both legs complete
    // once A finishes streaming.
    release.notify_one();

    let out1 = leaf1_task.await??;
    let out2 = leaf2_task.await??;

    for (label, out) in [("leaf 1", &out1), ("leaf 2", &out2)] {
        anyhow::ensure!(out.completed, "{label} delivery did not complete");
        anyhow::ensure!(out.hash_ok, "{label} received bytes failed the hash check");
        anyhow::ensure!(
            out.received == total_bytes,
            "{label} received {} of {total_bytes} bytes",
            out.received
        );
    }

    // The no-double-spend guarantee (#305): B persisted exactly ONE upstream
    // watermark to A, covering one blob. A second upstream pull would record a
    // second entry — the regression is caught by the entry COUNT, not the byte
    // total (a resumed second pull would re-report the same cumulative bytes, not
    // double them, since `StubOpener` resumes from the prior watermark).
    let upstream = progress_log(&recorded)?;
    anyhow::ensure!(
        upstream.len() == 1,
        "concurrent same-hash requests must open ONE upstream pull, got {upstream:?}"
    );
    let entry = upstream
        .first()
        .ok_or_else(|| anyhow::anyhow!("no upstream watermark recorded"))?;
    anyhow::ensure!(
        u64::try_from(entry.1).unwrap_or(u64::MAX) == total_bytes,
        "the single upstream pull must cover exactly one blob, got {entry:?}"
    );
    // B promoted the single coalesced fill (now a holder for future requests).
    anyhow::ensure!(
        cache_b.has(hash).await?,
        "B must promote the single coalesced fill"
    );
    // The honest upstream must not trip the corruption counter.
    anyhow::ensure!(
        counter_value(&b_metrics, "node_pull_through_upstream_verify_failed_total")? == 0,
        "an honest upstream must not trip the verify-failed counter"
    );

    shutdown([task_a, task_b], [&ep_b, &ep_a]).await?;
    Ok(())
}

/// A BOUNDED, UNALIGNED range (`byte_offset` and end both inside chunk groups)
/// through the peer fused path: leaf→B (cold miss)→A. The serve leg's paid-wire
/// mapping starts at the group floor of the offset and the pull leg draws only
/// the aligned span's missing groups — proven by B's recorded upstream spend
/// being exactly the aligned span's bao wire, and B's cache holding the span
/// but not the head. Unlike the own-origin twin, this leg fronts real upstream
/// payment, so an off-by-one-group here over- or under-draws against a live
/// counterparty.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::too_many_lines)]
async fn window_pull_through_bounded_unaligned_range_pulls_only_the_span() -> Result<()> {
    let payload: Vec<u8> = (0..PAYLOAD_LEN)
        .map(|i| u8::try_from(i % 251).unwrap_or(0))
        .collect();
    let hash = support::register_payload(&payload);
    let total = u64::try_from(PAYLOAD_LEN)?;

    let ab_pool_id = B256::repeat_byte(0xA9);
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let (a_id, a_addr, _, ep_a, task_a) =
        spawn_node_a(&payload, ab_pool_id, b_buyer.address()).await?;

    let leaf_eth = Arc::new(PrivateKeySigner::random());
    let leaf_pool_id = B256::repeat_byte(0x8F);
    let (handler_b, b_target, ep_b, recorded, cache_b, _b_metrics, _local_rep, b_operator) =
        build_node_b(
            a_id,
            a_addr,
            hash,
            ab_pool_id,
            &b_buyer,
            leaf_pool_id,
            leaf_eth.address(),
            U256::from(DEPOSIT_MICRO_USDC),
            0,
        )
        .await?;
    let task_b = spawn_server(ep_b.clone(), handler_b);

    let leaf_sk = fresh_key();
    let leaf_node_id = B256::from(*leaf_sk.public().as_bytes());
    let (leaf_ep, _) = local_endpoint(leaf_sk, vec![]).await?;

    // 20 KiB is NOT a 16 KiB group boundary; the 40 KiB length ends mid-group
    // too. The aligned superset is [16 KiB, 64 KiB).
    let (req_off, req_len) = (20 * 1024u64, 40 * 1024u64);
    let aligned = decdn_cache::range_pull::align_range(req_off, req_len, total)
        .map_err(|e| anyhow::anyhow!("align: {e}"))?;

    let got = leaf_ranged_paid_pull(
        &leaf_ep,
        b_target,
        leaf_node_id,
        &leaf_eth,
        b_operator,
        leaf_pool_id,
        hash,
        req_off,
        req_len,
        RATE,
    )
    .await?;
    let want = payload
        .get(usize::try_from(req_off)?..usize::try_from(req_off + req_len)?)
        .ok_or_else(|| anyhow::anyhow!("requested range out of bounds"))?;
    anyhow::ensure!(
        got.as_slice() == want,
        "unaligned bounded range through the peer path must be byte-exact"
    );

    // B's upstream spend covered exactly the aligned span's bao wire — the
    // range-minimized pull, priced against a live counterparty.
    let span_wire = decdn_cache::range_pull::bao_encoded_size(total, aligned.chunk_ranges());
    let log = progress_log(&recorded)?;
    let last = log
        .last()
        .ok_or_else(|| anyhow::anyhow!("B must have pulled upstream"))?;
    anyhow::ensure!(
        last.1 == U256::from(span_wire),
        "B's upstream wire must be the aligned span's bao size ({span_wire}), got {}",
        last.1
    );
    // The span is present in B's cache; the head was never pulled.
    anyhow::ensure!(!cache_b.has(hash).await?, "B holds a partial, not the blob");
    anyhow::ensure!(
        cache_b
            .missing_ranges(hash, req_off, req_len, total)
            .await?
            .is_empty(),
        "the requested span must be present in B's cache"
    );
    anyhow::ensure!(
        !cache_b
            .missing_ranges(hash, 0, aligned.fetch_start(), total)
            .await?
            .is_empty(),
        "the head before the aligned span must never have been pulled"
    );

    shutdown([task_a, task_b], [&leaf_ep, &ep_b, &ep_a]).await?;
    Ok(())
}

/// A peer serve-miss (leaf→B→A) whose offset is the blob's proven size is
/// refused `Declined` (`RangeNotSatisfiable`) before B signs a success, and B
/// keeps no byte of the blob.
#[tokio::test(flavor = "multi_thread")]
async fn window_pull_through_refuses_an_offset_at_the_proven_size() -> Result<()> {
    let payload: Vec<u8> = (0..PAYLOAD_LEN)
        .map(|i| u8::try_from(i % 251).unwrap_or(0))
        .collect();
    let hash = support::register_payload(&payload);
    let total = u64::try_from(PAYLOAD_LEN)?;

    let ab_pool_id = B256::repeat_byte(0xAB);
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let (a_id, a_addr, _, ep_a, task_a) =
        spawn_node_a(&payload, ab_pool_id, b_buyer.address()).await?;
    let leaf_eth = Arc::new(PrivateKeySigner::random());
    let leaf_pool_id = B256::repeat_byte(0x8E);
    let (handler_b, b_target, ep_b, _recorded, cache_b, _b_metrics, _local_rep, b_operator) =
        build_node_b(
            a_id,
            a_addr,
            hash,
            ab_pool_id,
            &b_buyer,
            leaf_pool_id,
            leaf_eth.address(),
            U256::from(DEPOSIT_MICRO_USDC),
            0,
        )
        .await?;
    let task_b = spawn_server(ep_b.clone(), handler_b);
    let leaf_sk = fresh_key();
    let leaf_node_id = B256::from(*leaf_sk.public().as_bytes());
    let (leaf_ep, _) = local_endpoint(leaf_sk, vec![]).await?;

    let refused = leaf_ranged_paid_pull(
        &leaf_ep,
        b_target,
        leaf_node_id,
        &leaf_eth,
        b_operator,
        leaf_pool_id,
        hash,
        total,
        0,
        RATE,
    )
    .await
    .err()
    .ok_or_else(|| anyhow::anyhow!("an offset at the size must be refused"))?;
    anyhow::ensure!(
        format!("{refused:#}").contains("Declined"),
        "the refusal is Declined: {refused:#}"
    );
    anyhow::ensure!(
        cache_b.present_ranges(hash).await?.is_empty(),
        "B keeps no byte of the blob"
    );

    shutdown([task_a, task_b], [&leaf_ep, &ep_b, &ep_a]).await?;
    Ok(())
}

/// A BOUNDED peer serve-miss (leaf→B→A) over a B that already holds ranges both
/// inside and outside the request (#2205). B seeds the shared outboard only from
/// the held part of its own aligned range. The held groups 4-7 form one whole
/// subtree, so that subtree's inner proof nodes lie on no path to a pulled group:
/// only the seed supplies them, and without them the encoder parks and the serve
/// fails when the pull ends. The held head and tail groups lie outside the request
/// and need no seed. The leaf still gets its range byte-exact, and B buys less than
/// the whole aligned span from A, since it never re-buys the held groups.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::too_many_lines)]
async fn window_pull_through_bounded_miss_seeds_only_the_held_ranges_inside_it() -> Result<()> {
    const G: u64 = 16 * 1024;
    let payload: Vec<u8> = (0..PAYLOAD_LEN)
        .map(|i| u8::try_from(i % 251).unwrap_or(0))
        .collect();
    let hash = support::register_payload(&payload);
    let total = u64::try_from(PAYLOAD_LEN)?;
    let outboard = bao_tree::io::outboard::PreOrderMemOutboard::create(
        &payload,
        decdn_cache::range_pull::IROH_BLOCK_SIZE,
    );
    let outboard = bytes::Bytes::from(outboard.data);

    let ab_pool_id = B256::repeat_byte(0xAA);
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let (a_id, a_addr, _, ep_a, task_a) =
        spawn_node_a(&payload, ab_pool_id, b_buyer.address()).await?;

    let leaf_eth = Arc::new(PrivateKeySigner::random());
    let leaf_pool_id = B256::repeat_byte(0x90);
    let (handler_b, b_target, ep_b, recorded, cache_b, _b_metrics, _local_rep, b_operator) =
        build_node_b(
            a_id,
            a_addr,
            hash,
            ab_pool_id,
            &b_buyer,
            leaf_pool_id,
            leaf_eth.address(),
            U256::from(DEPOSIT_MICRO_USDC),
            0,
        )
        .await?;

    // The 1.5 MiB payload spans groups 0-95. B holds the head group, groups 4-7
    // and the tail group before the leaf asks.
    for (off, len) in [(0, G), (4 * G, 4 * G), (total - G, G)] {
        let aligned = decdn_cache::range_pull::align_range(off, len, total)?;
        let data = payload
            .get(usize::try_from(aligned.fetch_start())?..usize::try_from(aligned.fetch_end())?)
            .ok_or_else(|| anyhow::anyhow!("held span out of bounds"))?;
        let bao = decdn_cache::range_pull::encode_verified_range(
            *hash.as_bytes(),
            &aligned,
            data,
            outboard.clone(),
        )?;
        cache_b
            .admit_bao(hash, aligned.chunk_ranges().clone(), bao)
            .await?;
    }
    let task_b = spawn_server(ep_b.clone(), handler_b);

    let leaf_sk = fresh_key();
    let leaf_node_id = B256::from(*leaf_sk.public().as_bytes());
    let (leaf_ep, _) = local_endpoint(leaf_sk, vec![]).await?;

    // [3G + 100, 10G - 50) aligns to groups 3-9: held 4-7 inside, gaps 3, 8, 9.
    let (req_off, req_len) = (3 * G + 100, 7 * G - 150);
    let aligned = decdn_cache::range_pull::align_range(req_off, req_len, total)
        .map_err(|e| anyhow::anyhow!("align: {e}"))?;
    let got = tokio::time::timeout(
        Duration::from_secs(30),
        leaf_ranged_paid_pull(
            &leaf_ep,
            b_target,
            leaf_node_id,
            &leaf_eth,
            b_operator,
            leaf_pool_id,
            hash,
            req_off,
            req_len,
            RATE,
        ),
    )
    .await
    .map_err(|_| anyhow::anyhow!("the bounded miss over held ranges hung"))??;
    let want = payload
        .get(usize::try_from(req_off)?..usize::try_from(req_off + req_len)?)
        .ok_or_else(|| anyhow::anyhow!("requested range out of bounds"))?;
    anyhow::ensure!(
        got.as_slice() == want,
        "bounded peer miss over held ranges must be byte-exact"
    );

    // B paid A for less than the whole aligned span: the held groups were never
    // bought again. The pull settles on its own thread as it exits, which can land
    // after the leaf's `StreamEnd`, so wait for the entry.
    let span_wire = decdn_cache::range_pull::bao_encoded_size(total, aligned.chunk_ranges());
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let last = loop {
        if let Some(last) = progress_log(&recorded)?.last().copied() {
            break last;
        }
        anyhow::ensure!(
            tokio::time::Instant::now() < deadline,
            "B must have pulled the gaps upstream"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    anyhow::ensure!(
        last.1 < U256::from(span_wire),
        "B's upstream wire ({}) must stay below the aligned span's bao size ({span_wire})",
        last.1
    );
    anyhow::ensure!(
        cache_b
            .missing_ranges(hash, req_off, req_len, total)
            .await?
            .is_empty(),
        "the requested span must be present in B's cache"
    );

    shutdown([task_a, task_b], [&leaf_ep, &ep_b, &ep_a]).await?;
    Ok(())
}

/// A resumed cache-miss request (`byte_offset > 0`) IS served by the fused window
/// path: the serve leg clamps delivery to `[offset, end)`, the pull leg fills only
/// `missing_ranges(offset, 0)`, and every chunk group verifies against the root
/// independently (ADR 038), so no tier needs byte 0. The proof is the drained,
/// byte-exact tail — a fused path serving from byte 0, or a buffered fallback on
/// B's empty cache (which would refuse), both fail it.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::too_many_lines)]
async fn window_pull_through_resumed_offset_is_served_by_the_fused_path() -> Result<()> {
    let payload = vec![0x7Eu8; PAYLOAD_LEN];
    let hash = support::register_payload(&payload);

    let ab_pool_id = B256::repeat_byte(0xA7);
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let (a_id, a_addr, _, ep_a, task_a) =
        spawn_node_a(&payload, ab_pool_id, b_buyer.address()).await?;

    let leaf_eth = Arc::new(PrivateKeySigner::random());
    let leaf_pool_id = B256::repeat_byte(0x7F);
    let (handler_b, b_target, ep_b, _recorded, _cache_b, _b_metrics, _local_rep, b_operator) =
        build_node_b(
            a_id,
            a_addr,
            hash,
            ab_pool_id,
            &b_buyer,
            leaf_pool_id,
            leaf_eth.address(),
            U256::from(DEPOSIT_MICRO_USDC),
            0,
        )
        .await?;
    let task_b = spawn_server(ep_b.clone(), handler_b);

    let leaf_sk = fresh_key();
    let leaf_node_id = B256::from(*leaf_sk.public().as_bytes());
    let (leaf_ep, _) = local_endpoint(leaf_sk, vec![]).await?;

    // Resume from one interval in (byte_offset > 0) and DRAIN the delivery: the
    // routing proof is the byte-exact tail, not just the signed `ok: true` — a
    // fused path that served from byte 0 would fail the comparison.
    let got = leaf_ranged_paid_pull(
        &leaf_ep,
        b_target,
        leaf_node_id,
        &leaf_eth,
        b_operator,
        leaf_pool_id,
        hash,
        MB_BYTES,
        0,
        RATE,
    )
    .await?;
    let want = payload
        .get(usize::try_from(MB_BYTES)?..)
        .ok_or_else(|| anyhow::anyhow!("tail out of bounds"))?;
    anyhow::ensure!(
        got.as_slice() == want,
        "the fused path must serve the requested tail byte-exact"
    );

    shutdown([task_a, task_b], [&leaf_ep, &ep_b, &ep_a]).await?;
    Ok(())
}

/// The peer-relay twin of `end_past_the_blob_own_origin_cold_miss_serves_clamped_tail`
/// (`origin_range_pull.rs`): a cold cache-miss request through the fused window
/// path whose end runs past the blob (an explicit `byte_len` far larger than the
/// blob, not the `byte_len == 0` "to end" convention) is served clamped to the
/// blob's end rather than refused. B relays leaf → A with no cached bytes of its
/// own, so this exercises `NodeRangedStore::missing_ranges`'s clamp on the actual
/// pull-leg gap computation, not just the pre-flight bounds gate.
///
/// The drained, byte-exact delivery alone does not pin the clamp: the miss
/// pull plans against `total_bytes` on its own, so the leaf can see the right
/// bytes even when the clamp is wrong. The relay's own outbound metrics are
/// the load-bearing assertion: with the clamp, B's miss pull ends complete and
/// B counts one completed (not failed) outbound stream, and
/// `streams_failed_total{direction="outbound"}` stays 0.
#[tokio::test(flavor = "multi_thread")]
async fn window_pull_through_end_past_the_blob_is_served_by_the_fused_path_clamped() -> Result<()> {
    let payload = vec![0x7Eu8; PAYLOAD_LEN];
    let hash = support::register_payload(&payload);
    let total = u64::try_from(PAYLOAD_LEN)?;

    let ab_pool_id = B256::repeat_byte(0xA6);
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let (a_id, a_addr, _, ep_a, task_a) =
        spawn_node_a(&payload, ab_pool_id, b_buyer.address()).await?;

    let leaf_eth = Arc::new(PrivateKeySigner::random());
    let leaf_pool_id = B256::repeat_byte(0x76);
    let (handler_b, b_target, ep_b, _recorded, _cache_b, b_metrics, _local_rep, b_operator) =
        build_node_b(
            a_id,
            a_addr,
            hash,
            ab_pool_id,
            &b_buyer,
            leaf_pool_id,
            leaf_eth.address(),
            U256::from(DEPOSIT_MICRO_USDC),
            0,
        )
        .await?;
    let task_b = spawn_server(ep_b.clone(), handler_b);

    let leaf_sk = fresh_key();
    let leaf_node_id = B256::from(*leaf_sk.public().as_bytes());
    let (leaf_ep, _) = local_endpoint(leaf_sk, vec![]).await?;

    // Resume from one interval in, with an explicit `byte_len` (the whole blob's
    // size) that runs the requested end well past the true blob end. Drained
    // delivery is the proof of correctness; `assert_relay_counted` below is the
    // proof the pull leg actually ended Complete rather than Unavailable.
    let req_off = MB_BYTES;
    let got = leaf_ranged_paid_pull(
        &leaf_ep,
        b_target,
        leaf_node_id,
        &leaf_eth,
        b_operator,
        leaf_pool_id,
        hash,
        req_off,
        total,
        RATE,
    )
    .await?;
    let want = payload
        .get(usize::try_from(req_off)?..)
        .ok_or_else(|| anyhow::anyhow!("tail out of bounds"))?;
    anyhow::ensure!(
        got.as_slice() == want,
        "an end past the blob must serve clamped to the blob's end through the \
         fused window path, byte-exact"
    );
    // The load-bearing assertion (see the doc comment above): B's upstream pull
    // leg for the clamped tail ended Complete, not Unavailable. One completed
    // (not failed) outbound stream, over one upstream leg.
    assert_relay_counted(&b_metrics, total - req_off, 1).await?;

    shutdown([task_a, task_b], [&leaf_ep, &ep_b, &ep_a]).await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn window_pull_through_drop_after_fill_bounds_upstream_spend() -> Result<()> {
    // The #856 attack: a leaf that owns a lane requests a large blob, takes
    // the first interval, acks one voucher, then drops. B must stop pulling — its
    // upstream spend is bounded to ~one window, NOT the whole blob.
    let payload = vec![0x4Du8; PAYLOAD_LEN];
    let hash = support::register_payload(&payload);
    let total_bytes = u64::try_from(PAYLOAD_LEN).unwrap_or(u64::MAX);

    let ab_pool_id = B256::repeat_byte(0xA2);
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let (a_id, a_addr, _, ep_a, task_a) =
        spawn_node_a(&payload, ab_pool_id, b_buyer.address()).await?;

    let leaf_eth = Arc::new(PrivateKeySigner::random());
    let leaf_pool_id = B256::repeat_byte(0x2F);
    let (handler_b, b_target, ep_b, recorded, _cache_b, _b_metrics, _local_rep, b_operator) =
        build_node_b(
            a_id,
            a_addr,
            hash,
            ab_pool_id,
            &b_buyer,
            leaf_pool_id,
            leaf_eth.address(),
            U256::from(DEPOSIT_MICRO_USDC),
            0,
        )
        .await?;
    let task_b = spawn_server(ep_b.clone(), handler_b);

    let leaf_sk = fresh_key();
    let leaf_node_id = B256::from(*leaf_sk.public().as_bytes());
    let (leaf_ep, _) = local_endpoint(leaf_sk, vec![]).await?;
    let outcome = leaf_paced_pull(
        &leaf_ep,
        b_target,
        leaf_node_id,
        &leaf_eth,
        b_operator,
        leaf_pool_id,
        hash,
        RATE,
        Some(1),
    )
    .await?;
    anyhow::ensure!(
        !outcome.completed,
        "leaf was supposed to drop, not complete"
    );
    anyhow::ensure!(
        outcome.acks == 1,
        "leaf should have acked exactly one voucher"
    );

    // Give B a moment to observe the drop and persist its bounded watermark.
    tokio::time::sleep(Duration::from_millis(300)).await;

    // The headline #856 bound under the DECOUPLED pull leg (#1621). The leg paces
    // on the CONTENT frontier (`WindowPacer`, ADR 037) and keeps at most one window
    // of UNPAID content in flight, so once the leaf's single paid interval sits
    // within a window of the blob's end the leg finishes the whole sub-2-window
    // blob. The invariant is therefore on the UNRECOUPED lead, not the total
    // pulled: `upstream_bytes - paid <= window + group`.
    let log = progress_log(&recorded)?;
    let upstream_bytes: u64 = log
        .last()
        .map_or(0, |(_, bytes, _)| u64::try_from(*bytes).unwrap_or(u64::MAX));
    // What the leaf actually paid for: it acked exactly one 1 MiB chunk
    // before dropping (asserted above), so the content it received is the concrete
    // stand-in for its paid frontier (~one window).
    let paid = outcome.received;
    // One voucher interval of slack: a generous ceiling over the credit-paced
    // leg's lead, which ADR 037 bounds to a few chunk groups
    // (`PULL_AHEAD_BYTES`) past the downstream paid frontier.
    let one_window = MB_BYTES;
    // `upstream_bytes` is the bao WIRE (content + interleaved proof, ADR 038); one
    // chunk group of slack absorbs the boundary chunk group plus the proof overhead
    // over the window.
    let group = decdn_cache::CHUNK_GROUP_BYTES;
    anyhow::ensure!(
        upstream_bytes.saturating_sub(paid) <= one_window + group,
        "B's UNRECOUPED upstream lead ({upstream_bytes} pulled - {paid} paid) must be bounded to \
         ~one window ({one_window}), not run open-ended against the {total_bytes}-byte blob"
    );
    // Caching a fully-pulled sub-2-window blob is ALLOWED: the #856 spend bound
    // holds as bounded UNRECOUPED lead (above), not as total-pulled, so a leaf that
    // paid one interval of a 1.5-window blob may still leave B holding the finished
    // fill. No promotion assertion either way — this test polices spend, not caching.

    shutdown([task_a, task_b], [&leaf_ep, &ep_b, &ep_a]).await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::too_many_lines)]
async fn window_pull_through_connected_nonpaying_leaf_bounds_upstream_spend() -> Result<()> {
    let spans = support::capture_spans();
    // A leaf pays three vouchers, then stays connected and keeps reading
    // without paying. B's unrecouped upstream lead must stay within one
    // pull-window floor plus bounded per-open proof overhead (ADR 037), however
    // large the blob is. This bounds the lead from above;
    // `serve_demand_at_a_full_window_draws_one_floor` in the pacer pins the
    // exact demand draw.
    let payload_len = 8 * CHUNK_BYTES;
    let payload = vec![0x5Au8; usize::try_from(payload_len)?];
    let hash = support::register_payload(&payload);

    let ab_pool_id = B256::repeat_byte(0xA9);
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let (a_id, a_addr, _, ep_a, task_a) =
        spawn_node_a(&payload, ab_pool_id, b_buyer.address()).await?;

    let leaf_eth = Arc::new(PrivateKeySigner::random());
    let leaf_pool_id = B256::repeat_byte(0x9A);
    let (handler_b, b_target, ep_b, recorded, cache_b, b_metrics, _local_rep, b_operator) =
        build_node_b(
            a_id,
            a_addr,
            hash,
            ab_pool_id,
            &b_buyer,
            leaf_pool_id,
            leaf_eth.address(),
            U256::from(DEPOSIT_MICRO_USDC),
            0,
        )
        .await?;
    let task_b = spawn_server(ep_b.clone(), handler_b);

    let leaf_sk = fresh_key();
    let leaf_node_id = B256::from(*leaf_sk.public().as_bytes());
    let (leaf_ep, _) = local_endpoint(leaf_sk, vec![]).await?;
    // Three paid intervals move the downstream paid frontier well past the pull
    // leg's floor draws, so the lead bound below runs with real payment behind
    // it. The 2 s hold is shorter than B's proof-wait backstop (10 s with no
    // transport progress, `VOUCHER_READ_TIMEOUT`), so B does not end the stream
    // while the leaf holds it open.
    let outcome = tokio::time::timeout(
        Duration::from_mins(1),
        leaf_paced_pull_mode(
            &leaf_ep,
            b_target,
            leaf_node_id,
            &leaf_eth,
            b_operator,
            leaf_pool_id,
            hash,
            RATE,
            LeafMode::StopPayingAfter {
                acks: 3,
                hold: Duration::from_secs(2),
            },
            0,
        ),
    )
    .await
    .map_err(|_| anyhow::anyhow!("leaf pull did not finish within a minute"))??;
    anyhow::ensure!(
        !outcome.completed,
        "leaf stopped paying, so B must not deliver the whole blob"
    );
    anyhow::ensure!(
        outcome.acks == 3,
        "leaf should have paid exactly three vouchers, got {}",
        outcome.acks
    );
    // B sends only against the stream's credit, so the leaf receives no more than
    // it paid for, and its pull leg paused on a closed window.
    let paid = outcome.paid_wire;
    let group = decdn_cache::CHUNK_GROUP_BYTES;
    anyhow::ensure!(
        outcome.received <= paid + group,
        "B must send no more than the leaf paid for ({} received, {paid} paid)",
        outcome.received
    );
    anyhow::ensure!(
        counter_value(&b_metrics, "node_pull_through_window_paused_total")? >= 1,
        "B's pull leg must have paused on its window"
    );

    // B records its upstream watermark when the pull leg ends, which the leaf's
    // close triggers.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let upstream_wire = loop {
        if let Some(&(_, bytes, _)) = progress_log(&recorded)?.last() {
            break u64::try_from(bytes)
                .map_err(|_| anyhow::anyhow!("upstream watermark {bytes} overflows u64"))?;
        }
        anyhow::ensure!(
            tokio::time::Instant::now() < deadline,
            "B never recorded an upstream watermark: the pull leg did not settle \
             (persist failures: {})",
            counter_value(&b_metrics, "node_pull_progress_persist_failures_total")?
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };

    let pull_floor = decdn_client::PULL_WINDOW_FLOOR;
    // ADR 037 bounds the unrecouped frontier as bytes pulled minus bytes paid.
    // Measuring against the paid wire, not the larger wire the leaf received
    // inside B's serve credit window, keeps the bound tight.
    //
    // The upstream watermark sums the wire B paid across every pull-leg open, and
    // each open re-sends the proof path to its start, which one range encoding
    // counts once. A single-group range carries a full root-to-leaf path, so its
    // wire minus its content is the most one extra clean open adds. B opens at
    // most once per served-paid advance and once per serve-demand floor, so an
    // allowance of 32 opens is generous. The test does not count opens, and the
    // allowance stays far below the one floor a breach would add.
    let proof_path = support::bao_wire_len(payload_len, 0, group).saturating_sub(group);
    let max_opens = 32;
    let bound_wire = support::bao_wire_len(payload_len, 0, pull_floor) + max_opens * proof_path;
    let lead = upstream_wire.saturating_sub(paid);
    anyhow::ensure!(
        lead <= bound_wire,
        "B's unrecouped upstream lead ({upstream_wire} upstream - {paid} paid = {lead}) must \
         stay within one pull-window floor ({pull_floor}) plus {max_opens} proof paths of {proof_path} = {bound_wire} wire bytes; leaf \
         received {}",
        outcome.received
    );
    let whole_wire = support::bao_wire_len_whole(payload_len);
    anyhow::ensure!(
        upstream_wire < whole_wire,
        "a leaf that stopped paying must not make B pull the whole blob \
         ({upstream_wire} >= {whole_wire})"
    );
    anyhow::ensure!(
        !cache_b.has(hash).await?,
        "B must not cache a blob it never finished pulling"
    );

    shutdown([task_a, task_b], [&leaf_ep, &ep_b, &ep_a]).await?;
    // The leaf's close cancels the pull leg mid-run; the run's span still ends
    // with its outcome and its lane's join keys.
    await_run_outcome(&spans, hash, "cancelled", a_id, ab_pool_id).await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn window_pull_through_insufficient_deposit_refuses_before_pulling() -> Result<()> {
    // Pre-flight floor-`M` deposit guard (shared-payment-pool model): a pool whose
    // on-chain `remaining` (here the stub pool-view reports the seeded deposit)
    // minus the refundable floor `M` can no longer cover the reserved credit
    // window is refused (signed `NotFound`) BEFORE any upstream pull — no USDC
    // fronted. The reserved window is one voucher accounting interval at `RATE`;
    // a remaining of 5 cannot cover it and the pull-through is refused at the
    // pre-spend gate.
    let payload = vec![0x9Eu8; PAYLOAD_LEN];
    let hash = support::register_payload(&payload);

    let ab_pool_id = B256::repeat_byte(0xA3);
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let (a_id, a_addr, _, ep_a, task_a) =
        spawn_node_a(&payload, ab_pool_id, b_buyer.address()).await?;

    let leaf_eth = Arc::new(PrivateKeySigner::random());
    let leaf_pool_id = B256::repeat_byte(0x3F);
    let max_blob_size_bytes = 64 * 1024 * 1024;
    let (handler_b, b_target, ep_b, recorded, cache_b, b_metrics, _local_rep, b_operator) =
        build_node_b(
            a_id,
            a_addr,
            hash,
            ab_pool_id,
            &b_buyer,
            leaf_pool_id,
            leaf_eth.address(),
            U256::from(5u64),
            max_blob_size_bytes,
        )
        .await?;
    let task_b = spawn_server(ep_b.clone(), handler_b);

    let leaf_sk = fresh_key();
    let leaf_node_id = B256::from(*leaf_sk.public().as_bytes());
    let (leaf_ep, _) = local_endpoint(leaf_sk, vec![]).await?;
    let refused = leaf_paced_pull(
        &leaf_ep,
        b_target,
        leaf_node_id,
        &leaf_eth,
        b_operator,
        leaf_pool_id,
        hash,
        RATE,
        None,
    )
    .await
    .is_err();
    anyhow::ensure!(
        refused,
        "an underfunded pool must be refused (signed NotFound), not served"
    );
    // No upstream pull was attempted: nothing persisted, nothing cached.
    anyhow::ensure!(
        progress_log(&recorded)?.is_empty(),
        "the deposit guard must reject before any upstream spend, got {:?}",
        progress_log(&recorded)?
    );
    anyhow::ensure!(
        !cache_b.has(hash).await?,
        "a deposit-refused request must not fill B's cache"
    );
    assert_counter(
        &b_metrics,
        "serve_stream_rejected_insufficient_deposit_total",
        1,
    )?;

    shutdown([task_a, task_b], [&leaf_ep, &ep_b, &ep_a]).await?;
    Ok(())
}

/// Spin up a lying upstream A: it answers every open with a valid signed
/// answer but serves wrong bytes of the answered length on the client stream.
/// Same shape as [`spawn_node_a`] so it drops into [`build_node_b`].
async fn spawn_lying_node_a(
    served_wrong: Vec<u8>,
) -> Result<(
    iroh::PublicKey,
    std::net::SocketAddr,
    Arc<PrivateKeySigner>,
    iroh::Endpoint,
    tokio::task::JoinHandle<()>,
)> {
    let a_sk = fresh_key();
    let a_id = a_sk.public();
    let a_eth = Arc::new(PrivateKeySigner::random());
    let (ep_a, addr_a) = local_endpoint(a_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let task_a = spawn_a_lying_server(
        ep_a.clone(),
        Arc::clone(&a_eth),
        stream_domain(),
        served_wrong,
        RATE,
    );
    Ok((a_id, addr_a, a_eth, ep_a, task_a))
}

/// One scripted upstream's view of a lane's claim under `PayWord` (ADR 003
/// §Hash-chain metering).
///
/// A proof is a signed voucher or a released preimage. The voucher sets the
/// anchor and the chunk price; each reveal extends that anchor by
/// `index × chunk_price` without a signature. These stubs model
/// `PaymentPool.redeemMany`'s arithmetic, so they resolve the same way it does:
/// `claimed = amount + chain_index × chunk_price`.
#[derive(Debug, Default, Clone, Copy)]
struct ScriptedLane {
    anchor: U256,
    price: U256,
    index: u8,
    /// The root the lane meters against. Tracked because it is what decides
    /// whether an incoming voucher retires the frontier or merely re-states it.
    root: B256,
    /// The part of the claim some stream has drawn credit for.
    /// `claim() − drawn` is what a stream's next proof can still
    /// draw (ADR 003 § Credit Window).
    drawn: U256,
}

impl ScriptedLane {
    /// What the lane is owed right now.
    fn claim(self) -> U256 {
        self.anchor
            .saturating_add(self.price.saturating_mul(U256::from(self.index)))
    }

    /// Fold one proof in, reporting whether it ADVANCED the claim.
    ///
    /// A voucher that merely re-asserts the live root advances nothing — that is
    /// the per-stream re-anchor every stream sends before its first reveal of an
    /// epoch, and a real node treats it as already-satisfied.
    ///
    /// Which is precisely why the frontier turns on the ROOT, not on the mere
    /// arrival of a voucher. Only a voucher naming a DIFFERENT root retires the
    /// live chain, and its amount has folded that chain's frontier in as the price
    /// of doing so; one re-stating the live root leaves the frontier where it was.
    /// Resetting the index on every voucher would let a re-anchor erase chunks the
    /// payer has already revealed and paid for, collapsing the lane's claim back
    /// to its anchor — see `LaneState::advance_presigned`, whose rule this mirrors.
    ///
    /// A reveal is checked against the root its stream is anchored to
    /// (`stream_root`), as the wire contract requires. A reveal on a stream whose
    /// root the lane has already rolled past is stale: the roll voucher folded its
    /// chunk in, so it does not move the claim.
    ///
    /// A voucher below the anchor is stale and changes no lane state. A sibling's
    /// later voucher already folded it in, and adopting its root would reset the
    /// frontier to a chain the lane has rolled past.
    fn apply(&mut self, proof: &ClientMessage, stream_root: Option<B256>) -> bool {
        let before = self.claim();
        match proof {
            ClientMessage::Voucher(v) if U256::from(v.amount) < self.anchor => {}
            ClientMessage::Voucher(v) => {
                let root = B256::from(v.chain_root);
                if root != self.root {
                    self.root = root;
                    self.index = 0;
                }
                // An already-satisfied voucher does not move the node's watermark,
                // so take the high-water mark rather than whatever this one carries.
                self.anchor = self.anchor.max(U256::from(v.amount));
                self.price = U256::from(v.chunk_price);
            }
            ClientMessage::ChunkPreimage(p) => {
                if stream_root == Some(self.root) {
                    self.index = self.index.max(p.index);
                }
            }
            _ => return false,
        }
        self.claim() > before
    }

    /// Draw credit for `want` bytes at [`RATE`] for one stream, and return the
    /// bytes granted: all of them when the lane holds their price undrawn, as
    /// the node's `LaneDeliveryState::covers` asks, and none otherwise.
    fn claim_for_stream(&mut self, want: u64) -> u64 {
        let cost = decdn_incentive::min_payment(want, RATE);
        if self.claim().saturating_sub(self.drawn) < cost {
            return 0;
        }
        self.drawn = self.drawn.saturating_add(cost);
        want
    }
}

/// Read one payment proof — a `Voucher` or a `ChunkPreimage`, the whole
/// payer→node vocabulary after the opening request.
async fn read_proof(recv: &mut iroh::endpoint::RecvStream) -> Result<ClientMessage> {
    let frame = read_frame(recv, decdn_protocol::MAX_CHUNK_FRAME)
        .await
        .map_err(|e| anyhow::anyhow!("read proof: {e}"))?;
    let (msg, _) =
        decode_message::<ClientMessage>(&frame).map_err(|e| anyhow::anyhow!("decode: {e}"))?;
    match msg {
        ClientMessage::Voucher(_) | ClientMessage::ChunkPreimage(_) => Ok(msg),
        other => anyhow::bail!("scripted upstream: expected a payment proof, got {other:?}"),
    }
}

/// Read one payment proof — the per-chunk exchange [`serve_wire_paced`] performs
/// for each 1 MiB interval once the payer can verify it ([`payable_interval`]).
/// Acceptance is implicit (continued delivery is the ack, ADR 005), so no reply
/// is written.
async fn read_voucher(recv: &mut iroh::endpoint::RecvStream) -> Result<()> {
    read_proof(recv).await.map(|_| ())
}

/// Like [`serve_wrong_bytes`], but serves `wire` (a bao verified-stream,
/// possibly corrupted mid-way) with the REAL per-interval voucher pacing:
/// `total_bytes` (the CONTENT size) is advertised separately from the wire
/// length, and a voucher is read + acked for every chunk of wire bytes once
/// the verify lag past it is sent, matching the buyer's cadence — so a
/// multi-interval serve never deadlocks on an unacked mid-stream voucher.
/// When the buyer aborts (e.g. its
/// tee rejects a corrupt group, #915), the next write/read here errors and the
/// spawner ignores it.
///
/// `gap` sleeps between consecutive frames (`Duration::ZERO` ⇒ as fast as the
/// wire allows, the historical behaviour). It is what lets a caller stretch a
/// perfectly HEALTHY transfer past the per-candidate `pull_timeout` without any
/// single inter-frame gap looking like a stall (#1134) — this fixture's voucher
/// pacing is per-interval, not per-second, so before `gap` nothing in the suite
/// could move a transfer past a deadline at all.
#[allow(clippy::too_many_arguments)]
async fn serve_wire_paced(
    mut send: iroh::endpoint::SendStream,
    mut recv: iroh::endpoint::RecvStream,
    eth: &Arc<PrivateKeySigner>,
    stream_dom: &Eip712Domain,
    wire: &[u8],
    total_bytes: u64,
    rate: u64,
    gap: Duration,
) -> Result<()> {
    let req_msg = {
        let frame = read_frame(&mut recv, decdn_protocol::MAX_CHUNK_FRAME)
            .await
            .map_err(|e| anyhow::anyhow!("read request: {e}"))?;
        decode_message::<ClientMessage>(&frame)
            .map_err(|e| anyhow::anyhow!("decode request: {e}"))?
            .0
    };
    let ClientMessage::StreamRequest(req) = req_msg else {
        anyhow::bail!("paced upstream: expected a StreamRequest");
    };
    let body = StreamResponseBody {
        hash: req.hash,
        ok: true,
        rate_per_mb: rate,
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
    let frames = wire.len().div_ceil(WIRE_FRAME);
    let mut wire_sent: u64 = 0;
    let mut settled: u64 = 0;
    for (ix, chunk) in wire.chunks(WIRE_FRAME).enumerate() {
        if !gap.is_zero() {
            tokio::time::sleep(gap).await;
        }
        write_frame(
            &mut send,
            &encode_message(&ClientMessage::ChunkData(ChunkData::new(chunk.to_vec())?))?,
        )
        .await
        .map_err(|e| anyhow::anyhow!("write chunk: {e}"))?;
        wire_sent = wire_sent.saturating_add(u64::try_from(chunk.len()).unwrap_or(u64::MAX));
        while let Some(served) = payable_interval(wire_sent, settled, ix + 1 == frames) {
            read_voucher(&mut recv).await?;
            settled = settled.saturating_add(served);
        }
    }
    write_frame(&mut send, &encode_message(&ClientMessage::StreamEnd)?)
        .await
        .map_err(|e| anyhow::anyhow!("write end: {e}"))?;
    let _ = send.finish();
    let _ = send.stopped().await;
    // Keep the receive side open until the payer closes it, as a node does: a
    // payer that pays ahead can still send proofs after the last frame.
    while read_proof(&mut recv).await.is_ok() {}
    Ok(())
}

/// [`spawn_lying_node_a`] variant whose client-path serve is the interval-paced
/// [`serve_wire_paced`] (bao wire + separate advertised content size), for
/// multi-interval corrupt-serve tests (#915).
async fn spawn_paced_lying_node_a(
    wire: Vec<u8>,
    total_bytes: u64,
) -> Result<(
    iroh::PublicKey,
    std::net::SocketAddr,
    Arc<PrivateKeySigner>,
    iroh::Endpoint,
    tokio::task::JoinHandle<()>,
)> {
    let a_sk = fresh_key();
    let a_id = a_sk.public();
    let a_eth = Arc::new(PrivateKeySigner::random());
    let (ep_a, addr_a) = local_endpoint(a_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let stream_dom = stream_domain();
    let eth = Arc::clone(&a_eth);
    let accept_ep = ep_a.clone();
    let wire = Arc::new(wire);
    let task_a = tokio::spawn(async move {
        while let Some(incoming) = accept_ep.accept().await {
            let Ok(connecting) = incoming.accept() else {
                continue;
            };
            let Ok(conn) = connecting.await else { continue };
            let eth = Arc::clone(&eth);
            let dom = stream_dom.clone();
            let wire = Arc::clone(&wire);
            tokio::spawn(serve_each_stream(conn, move |send, recv| {
                let (eth, dom, wire) = (Arc::clone(&eth), dom.clone(), Arc::clone(&wire));
                async move {
                    serve_wire_paced(
                        send,
                        recv,
                        &eth,
                        &dom,
                        &wire,
                        total_bytes,
                        RATE,
                        Duration::ZERO,
                    )
                    .await
                }
            }));
        }
    });
    Ok((a_id, addr_a, a_eth, ep_a, task_a))
}

#[tokio::test(flavor = "multi_thread")]
async fn window_pull_through_lying_upstream_is_not_cached() -> Result<()> {
    // #856/#915: a bait-and-switch upstream serves a wire-COMPLETE stream whose
    // bytes fail bao verification against the requested root. The pull leg's
    // verifying decoder rejects the first chunk group, and the client's verdict is
    // `Cause::Corruption`. B must NOT promote the corrupt blob, the leaf's read
    // fails, the `node_pull_through_upstream_verify_failed` counter fires (and the
    // local-fault counters do NOT — the arms are mutually exclusive), and A is
    // scored `Corruption` (not `Delivered`) in B's local reputation. A small
    // (single-interval, single-leaf: wire == content for ≤16 KiB) blob keeps the
    // buyer↔upstream voucher exchange to one closing voucher.
    let honest = vec![0x77u8; 4096];
    let hash = support::register_payload(&honest);
    let served_wrong = vec![0x88u8; 4096];
    anyhow::ensure!(
        support::register_payload(&served_wrong) != hash,
        "fixtures must differ"
    );

    let ab_pool_id = B256::repeat_byte(0xA6);
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let (a_id, a_addr, a_eth, ep_a, task_a) = spawn_lying_node_a(served_wrong).await?;

    let leaf_eth = Arc::new(PrivateKeySigner::random());
    let leaf_pool_id = B256::repeat_byte(0x6F);
    let (handler_b, b_target, ep_b, _recorded, cache_b, b_metrics, local_rep, b_operator) =
        build_node_b(
            a_id,
            a_addr,
            hash,
            ab_pool_id,
            &b_buyer,
            leaf_pool_id,
            leaf_eth.address(),
            U256::from(DEPOSIT_MICRO_USDC),
            0,
        )
        .await?;
    let task_b = spawn_server(ep_b.clone(), handler_b);
    // A's reputation before the pull: the corrupt serve must LOWER it (#915 —
    // pre-fix, a wire-complete corrupt upstream banked a `Delivered` and the
    // score went UP).
    let a_score_before = local_rep.score(a_eth.address());

    let leaf_sk = fresh_key();
    let leaf_node_id = B256::from(*leaf_sk.public().as_bytes());
    let (leaf_ep, _) = local_endpoint(leaf_sk, vec![]).await?;
    // The serve forwards corrupt bytes, then closes without a `StreamEnd` once the
    // upstream fails verification, so the leaf's read returns an error rather than
    // a clean completion — either way it must not see a verified blob.
    let outcome = leaf_paced_pull(
        &leaf_ep,
        b_target,
        leaf_node_id,
        &leaf_eth,
        b_operator,
        leaf_pool_id,
        hash,
        RATE,
        None,
    )
    .await;
    if let Ok(o) = &outcome {
        anyhow::ensure!(
            !o.hash_ok,
            "a corrupt-upstream serve must never deliver a hash-verified blob"
        );
    }

    anyhow::ensure!(
        !cache_b.has(hash).await?,
        "B must not promote a blob that failed upstream verification"
    );
    assert_counter(
        &b_metrics,
        "node_pull_through_upstream_verify_failed_total",
        1,
    )?;
    // The verify verdict reached the scorer: A recorded a `Corruption` observation,
    // so its local score dropped below the pre-pull baseline (#915).
    let a_score_after = local_rep.score(a_eth.address());
    anyhow::ensure!(
        a_score_after < a_score_before,
        "a wire-complete corrupt upstream must be scored Corruption (score {a_score_before} -> {a_score_after})"
    );

    shutdown([task_a, task_b], [&leaf_ep, &ep_b, &ep_a]).await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn window_pull_through_mid_stream_corruption_scores_upstream_not_local() -> Result<()> {
    let spans = support::capture_spans();
    // #915 review: a corrupt group MID-stream — past the first chunk,
    // with plenty of wire still to come — kills the verifying decoder while the
    // node is still forwarding, so the failure surfaces mid-stream rather than at
    // the end. This is the dominant real-world corruption shape. It must be
    // classified as an UPSTREAM fault, not a local store fault: abandon the pull
    // early (bounded spend), not promote, fire
    // `node_pull_through_upstream_verify_failed`, and score A `Corruption`.
    //
    // Construction: the HONEST whole-blob bao wire for a payload 1.5x one voucher
    // accounting interval (so one voucher exchange completes before the
    // corruption), with a single byte flipped just past that first interval —
    // every group before it verifies, the containing group fails, and a real
    // remainder of wire stays undelivered behind it.
    let payload_len = usize::try_from(CHUNK_BYTES.saturating_mul(3) / 2).unwrap_or(usize::MAX);
    let payload = vec![0xB7u8; payload_len];
    let hash = support::register_payload(&payload);
    let total_bytes = u64::try_from(payload_len).unwrap_or(u64::MAX);
    let ob = bao_tree::io::outboard::PreOrderMemOutboard::create(
        &payload,
        decdn_cache::range_pull::IROH_BLOCK_SIZE,
    );
    let aligned = decdn_cache::range_pull::align_range(0, 0, total_bytes)?;
    let combined = decdn_cache::range_pull::encode_verified_range(
        *hash.as_bytes(),
        &aligned,
        &payload,
        bytes::Bytes::from(ob.data),
    )?;
    // Strip the 8-byte LE size header (the wire is header-less) and corrupt one
    // byte past the first chunk.
    let mut wire = combined
        .get(8..)
        .ok_or_else(|| anyhow::anyhow!("combined encoding shorter than its header"))?
        .to_vec();
    let corrupt_at = usize::try_from(CHUNK_BYTES.saturating_add(400_000)).unwrap_or(usize::MAX);
    let byte = wire
        .get_mut(corrupt_at)
        .ok_or_else(|| anyhow::anyhow!("corruption offset outside the wire"))?;
    *byte ^= 0xFF;

    let ab_pool_id = B256::repeat_byte(0xA7);
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let (a_id, a_addr, a_eth, ep_a, task_a) = spawn_paced_lying_node_a(wire, total_bytes).await?;

    let leaf_eth = Arc::new(PrivateKeySigner::random());
    let leaf_pool_id = B256::repeat_byte(0x7A);
    let (handler_b, b_target, ep_b, _recorded, cache_b, b_metrics, local_rep, b_operator) =
        build_node_b(
            a_id,
            a_addr,
            hash,
            ab_pool_id,
            &b_buyer,
            leaf_pool_id,
            leaf_eth.address(),
            U256::from(DEPOSIT_MICRO_USDC),
            0,
        )
        .await?;
    let task_b = spawn_server(ep_b.clone(), handler_b);
    let a_score_before = local_rep.score(a_eth.address());

    let leaf_sk = fresh_key();
    let leaf_node_id = B256::from(*leaf_sk.public().as_bytes());
    let (leaf_ep, _) = local_endpoint(leaf_sk, vec![]).await?;
    // B aborts mid-forward once the tee rejects, so the leaf sees a reset (or a
    // truncated stream at best) — never a verified blob.
    let outcome = leaf_paced_pull(
        &leaf_ep,
        b_target,
        leaf_node_id,
        &leaf_eth,
        b_operator,
        leaf_pool_id,
        hash,
        RATE,
        None,
    )
    .await;
    if let Ok(o) = &outcome {
        anyhow::ensure!(
            !o.hash_ok,
            "a mid-stream-corrupt serve must never deliver a verified blob"
        );
    }

    anyhow::ensure!(
        !cache_b.has(hash).await?,
        "B must not promote a blob whose tee rejected a group mid-stream"
    );
    assert_counter(
        &b_metrics,
        "node_pull_through_upstream_verify_failed_total",
        1,
    )?;
    let a_score_after = local_rep.score(a_eth.address());
    anyhow::ensure!(
        a_score_after < a_score_before,
        "mid-stream corruption must be scored Corruption (score {a_score_before} -> {a_score_after})"
    );

    shutdown([task_a, task_b], [&leaf_ep, &ep_b, &ep_a]).await?;
    // The corrupt group drops A as a source for the rest of the range.
    await_run_outcome(&spans, hash, "reassigned", a_id, ab_pool_id).await?;
    Ok(())
}

/// A leaf's paid stream to B, opened and read up to where B parks for the
/// first voucher: one interval plus the verify lag past it.
struct LeafStream {
    /// The leaf's connection to B, which the stream lives on.
    conn: iroh::endpoint::Connection,
    send: iroh::endpoint::SendStream,
    recv: iroh::endpoint::RecvStream,
    /// Wire bytes the leaf has read.
    delivered: u64,
}

/// Open a paid stream from the leaf to B for `hash`, pay the first interval
/// ahead, and read it. B sends only against the stream's credit, so it then waits
/// for the next proof.
async fn leaf_reads_first_interval(
    leaf_ep: &iroh::Endpoint,
    target: EndpointAddr,
    leaf_node_id: B256,
    leaf_eth: &Arc<PrivateKeySigner>,
    provider: Address,
    pool_id: B256,
    hash: Hash,
) -> Result<LeafStream> {
    let LeafStream {
        conn,
        mut send,
        mut recv,
        ..
    } = leaf_opens_paid_stream(leaf_ep, target, leaf_node_id, leaf_eth, pool_id, hash).await?;
    let parks_at = CHUNK_BYTES;
    leaf_sends_voucher(
        &mut send,
        leaf_eth,
        provider,
        pool_id,
        parks_at,
        min_payment(parks_at, RATE),
    )
    .await?;

    let mut delivered: u64 = 0;
    loop {
        match read_client(&mut recv).await? {
            ClientMessage::ChunkData(chunk) => {
                delivered = delivered.saturating_add(chunk.bytes().len() as u64);
                if delivered >= parks_at {
                    break;
                }
            }
            ClientMessage::StreamEnd => anyhow::bail!("stream ended before the first interval"),
            other => anyhow::bail!("unexpected message mid-delivery: {other:?}"),
        }
    }
    Ok(LeafStream {
        conn,
        send,
        recv,
        delivered,
    })
}

/// Open a paid stream from the leaf to B for `hash` and read B's accepting
/// `StreamResponse`, but no chunk.
async fn leaf_opens_paid_stream(
    leaf_ep: &iroh::Endpoint,
    target: EndpointAddr,
    leaf_node_id: B256,
    leaf_eth: &Arc<PrivateKeySigner>,
    pool_id: B256,
    hash: Hash,
) -> Result<LeafStream> {
    let conn = leaf_ep
        .connect(target, ALPN_CLIENT)
        .await
        .map_err(|e| anyhow::anyhow!("leaf connect: {e}"))?;
    let (mut send, mut recv) = conn
        .open_bi()
        .await
        .map_err(|e| anyhow::anyhow!("leaf open_bi: {e}"))?;

    let binding_hash = binding_signing_hash(leaf_node_id, &binding_dom());
    let binding_signature = {
        use alloy::signers::SignerSync;
        leaf_eth.sign_hash_sync(&binding_hash)?.as_bytes().to_vec()
    };
    let ext = StreamRequestExt {
        binding: Some(ClientBinding {
            ethereum_address: leaf_eth.address().into(),
            binding_signature,
        }),
        capability: None,
    };
    let req = StreamRequest {
        hash: *hash.as_bytes(),
        namespace_id: decdn_protocol::client::NO_NAMESPACE,
        payment_pool: decdn_protocol::PoolAccount::eip155(CHAIN_ID, [0x34; 20]),
        pool_id: pool_id.into(),
        byte_offset: 0,
        byte_len: 0,
        timestamp_us: now_us(),
    };
    write_frame(
        &mut send,
        &encode_stream_request(&req, Some(&ext)).map_err(|e| anyhow::anyhow!("encode req: {e}"))?,
    )
    .await
    .map_err(|e| anyhow::anyhow!("write req: {e}"))?;

    let (resp, resp_ext) = read_client_response(&mut recv).await?;
    anyhow::ensure!(resp.body.ok, "delivery refused: {:?}", resp_ext.error());
    Ok(LeafStream {
        conn,
        send,
        recv,
        delivered: 0,
    })
}

/// Sign a sealed voucher from the leaf for `amount`, assign its stream the bytes
/// that bring the lane to `lane_bytes` paid, and write it to B.
async fn leaf_sends_voucher(
    send: &mut iroh::endpoint::SendStream,
    leaf_eth: &Arc<PrivateKeySigner>,
    provider: Address,
    pool_id: B256,
    lane_bytes: u64,
    amount: U256,
) -> Result<()> {
    let signed = Voucher {
        pool_id,
        signer: leaf_eth.address(),
        provider,
        amount,
        chain_root: B256::ZERO,
        chunk_price: U256::ZERO,
    }
    .sign(leaf_eth.as_ref(), &voucher_dom())
    .map_err(|e| anyhow::anyhow!("sign voucher: {e}"))?;
    write_client(
        send,
        &ClientMessage::Voucher(support::wire_voucher_with_share(&signed, lane_bytes)?),
    )
    .await
}

/// A leaf that pays for and takes the first interval of bytes, then signs and
/// sends a voucher for the second interval that *underpays* (a token amount well
/// below the quoted rate). B answers with an `Underpaid` rejection. Returns once it observes
/// B's `StreamError` rejection (or the stream drops).
async fn leaf_underpays_first_voucher(
    leaf_ep: &iroh::Endpoint,
    target: EndpointAddr,
    leaf_node_id: B256,
    leaf_eth: &Arc<PrivateKeySigner>,
    provider: Address,
    pool_id: B256,
    hash: Hash,
) -> Result<()> {
    let mut leaf = leaf_reads_first_interval(
        leaf_ep,
        target,
        leaf_node_id,
        leaf_eth,
        provider,
        pool_id,
        hash,
    )
    .await?;
    // Far below the quoted rate for two intervals.
    leaf_sends_voucher(
        &mut leaf.send,
        leaf_eth,
        provider,
        pool_id,
        leaf.delivered.saturating_mul(2),
        min_payment(leaf.delivered, RATE) + U256::from(1u64),
    )
    .await?;

    // B must reject the underpayment in band, as `Underpaid`: a dropped stream
    // would leave the payer no reason to act on.
    match read_client(&mut leaf.recv).await? {
        ClientMessage::StreamError(StreamError::VoucherRejected {
            reason: VoucherRejectReason::Underpaid,
            ..
        }) => Ok(()),
        other => anyhow::bail!("expected an Underpaid rejection, got {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn window_pull_through_underpaid_voucher_abandons_bounded() -> Result<()> {
    // #856: a leaf that underpays a mid-window voucher must be cleanly rejected
    // (`Underpaid`), B must abandon the partial fill (nothing cached),
    // its upstream spend stays bounded to ~one window, and the client-abandoned
    // counter fires. The payload exceeds one voucher accounting interval
    // (`CHUNK_BYTES`), so the leaf actually reaches an interval boundary
    // to underpay rather than draining the whole blob first.
    let payload_len = usize::try_from(CHUNK_BYTES.saturating_mul(3) / 2).unwrap_or(usize::MAX);
    let payload = vec![0x7Cu8; payload_len];
    let hash = support::register_payload(&payload);

    let ab_pool_id = B256::repeat_byte(0xA7);
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let (a_id, a_addr, _, ep_a, task_a) =
        spawn_node_a(&payload, ab_pool_id, b_buyer.address()).await?;

    let leaf_eth = Arc::new(PrivateKeySigner::random());
    let leaf_pool_id = B256::repeat_byte(0x7F);
    let (handler_b, b_target, ep_b, recorded, cache_b, b_metrics, _local_rep, b_operator) =
        build_node_b(
            a_id,
            a_addr,
            hash,
            ab_pool_id,
            &b_buyer,
            leaf_pool_id,
            leaf_eth.address(),
            U256::from(DEPOSIT_MICRO_USDC),
            0,
        )
        .await?;
    let task_b = spawn_server(ep_b.clone(), handler_b);

    let leaf_sk = fresh_key();
    let leaf_node_id = B256::from(*leaf_sk.public().as_bytes());
    let (leaf_ep, _) = local_endpoint(leaf_sk, vec![]).await?;
    leaf_underpays_first_voucher(
        &leaf_ep,
        b_target,
        leaf_node_id,
        &leaf_eth,
        b_operator,
        leaf_pool_id,
        hash,
    )
    .await?;

    // Wait for B's pull leg to SETTLE, not for a fixed span. The settle is what
    // writes the upstream watermark this test reads, so a sleep that returns first
    // leaves the log empty — and an empty log reads as a spend of zero, which passes
    // the bound below while proving nothing.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    // Exactly one settle per leg, so the first non-empty read is the final
    // watermark, not a partial one.
    let settled = loop {
        if let Some(&(_, bytes, _)) = progress_log(&recorded)?.last() {
            break bytes;
        }
        anyhow::ensure!(
            tokio::time::Instant::now() < deadline,
            "B never recorded an upstream watermark: the pull leg did not settle"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };

    anyhow::ensure!(
        !cache_b.has(hash).await?,
        "an underpaid serve must not promote the partial blob"
    );
    let upstream_bytes: u64 = u64::try_from(settled).unwrap_or(u64::MAX);
    // The credit-paced leg (ADR 037) draws against the downstream paid
    // frontier, and its lead here stays within `PULL_WINDOW_FLOOR`, which
    // carries the verify lag and the chunk-group roundings on top of one
    // voucher interval — so the pull cannot park short of the chunk the client
    // must verify to pay. The bound is NOT one bare interval.
    let one_window = decdn_client::PULL_WINDOW_FLOOR;
    // The window bounds CONTENT bytes; the upstream watermark meters WIRE bytes (bao
    // content plus interleaved proof, ADR 038). Convert rather than adding slack: the
    // bound is then exact, and a pull that draws one group past the window fails here
    // instead of hiding inside a tolerance.
    let window_wire = support::bao_wire_len(
        u64::try_from(payload_len).unwrap_or(u64::MAX),
        0,
        one_window,
    );
    anyhow::ensure!(
        upstream_bytes <= window_wire,
        "B's upstream spend ({upstream_bytes} wire) must stay bounded to one credit \
         window ({one_window} content = {window_wire} wire)"
    );
    assert_counter(&b_metrics, "node_pull_through_client_abandoned_total", 1)?;
    assert_counter(&b_metrics, "serve_stream_proof_budget_exhausted_total", 0)?;
    support::assert_inbound_failures_attributed(&b_metrics, 1).await?;
    assert_counter(&b_metrics, "serve_stream_voucher_rejected_total", 1)?;

    shutdown([task_a, task_b], [&leaf_ep, &ep_b, &ep_a]).await?;
    Ok(())
}

/// A proof that pays a sliver past the paid frontier credits only the sliver on
/// the miss path too (#2132).
///
/// The leaf pays the first interval, reads it, then pays the second by a sliver
/// only. B must send exactly the sliver and nothing more until a proof pays the
/// rest. Once the leaf pays ahead again, the stream must run to a clean, fully
/// paid end.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::too_many_lines)]
async fn window_pull_through_sliver_voucher_leaves_the_rest_owed() -> Result<()> {
    const SLIVER_BYTES: u64 = 64 * 1024;
    // Three intervals, so the stream is still mid-blob when the first one is paid.
    let payload_len = usize::try_from(CHUNK_BYTES.saturating_mul(3)).unwrap_or(usize::MAX);
    let payload = vec![0x2Du8; payload_len];
    let hash = support::register_payload(&payload);

    let ab_pool_id = B256::repeat_byte(0xA8);
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let (a_id, a_addr, _, ep_a, task_a) =
        spawn_node_a(&payload, ab_pool_id, b_buyer.address()).await?;

    let leaf_eth = Arc::new(PrivateKeySigner::random());
    let leaf_pool_id = B256::repeat_byte(0x2E);
    let (handler_b, b_target, ep_b, _recorded, _cache_b, _b_metrics, _local_rep, b_operator) =
        build_node_b(
            a_id,
            a_addr,
            hash,
            ab_pool_id,
            &b_buyer,
            leaf_pool_id,
            leaf_eth.address(),
            U256::from(DEPOSIT_MICRO_USDC),
            0,
        )
        .await?;
    let task_b = spawn_server(ep_b.clone(), handler_b);

    let leaf_sk = fresh_key();
    let leaf_node_id = B256::from(*leaf_sk.public().as_bytes());
    let (leaf_ep, _) = local_endpoint(leaf_sk, vec![]).await?;
    let mut leaf = leaf_reads_first_interval(
        &leaf_ep,
        b_target,
        leaf_node_id,
        &leaf_eth,
        b_operator,
        leaf_pool_id,
        hash,
    )
    .await?;

    // Pay the second interval by a sliver. The voucher pays the quoted rate for
    // the span it claims, so B accepts it and credits exactly the sliver.
    let mut paid = CHUNK_BYTES + SLIVER_BYTES;
    let mut amount = min_payment(CHUNK_BYTES, RATE) + min_payment(SLIVER_BYTES, RATE);
    leaf_sends_voucher(
        &mut leaf.send,
        &leaf_eth,
        b_operator,
        leaf_pool_id,
        paid,
        amount,
    )
    .await?;

    // Every read from here on can time out and then read the same stream again,
    // so it goes through one cancel-safe reader (#2306).
    let mut reader = BufferedClientReader::default();

    // B sends exactly the sliver.
    while leaf.delivered < paid {
        match tokio::time::timeout(Duration::from_secs(10), reader.read(&mut leaf.recv)).await {
            Ok(Ok(ClientMessage::ChunkData(chunk))) => {
                leaf.delivered = leaf.delivered.saturating_add(chunk.bytes().len() as u64);
            }
            other => anyhow::bail!("expected the sliver's bytes, got {other:?}"),
        }
    }
    anyhow::ensure!(
        leaf.delivered == paid,
        "B sent {} bytes past the sliver",
        leaf.delivered - paid
    );

    // The rest of the interval is still owed, so B delivers nothing more.
    match tokio::time::timeout(Duration::from_secs(2), reader.read(&mut leaf.recv)).await {
        Err(_elapsed) => {}
        Ok(Ok(ClientMessage::ChunkData(chunk))) => anyhow::bail!(
            "B sent {} more wire bytes on a sliver payment instead of waiting for the rest",
            chunk.bytes().len()
        ),
        Ok(other) => anyhow::bail!("expected B to wait for the rest of the payment, got {other:?}"),
    }

    // From here on the leaf pays ahead whenever B goes quiet with every byte it
    // sent paid for: up to the next interval boundary, capped at the stream's
    // wire end. The first such voucher settles the rest of the second interval,
    // and the stream must run to a clean `StreamEnd`, fully paid. A quiet spell
    // with credit left is B pulling from A, so the leaf just waits, within an
    // overall deadline.
    let wire_end = decdn_cache::range_pull::bao_encoded_size(
        u64::try_from(payload_len)?,
        &bao_tree::ChunkRanges::all(),
    );
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        anyhow::ensure!(
            tokio::time::Instant::now() < deadline,
            "B never finished the stream ({} bytes read, {paid} paid)",
            leaf.delivered
        );
        match tokio::time::timeout(Duration::from_millis(500), reader.read(&mut leaf.recv)).await {
            Ok(Ok(ClientMessage::ChunkData(chunk))) => {
                leaf.delivered = leaf.delivered.saturating_add(chunk.bytes().len() as u64);
            }
            Ok(Ok(ClientMessage::StreamEnd)) => break,
            Err(_quiet) if leaf.delivered < paid || paid >= wire_end => {}
            Err(_quiet) => {
                let upto = (paid / CHUNK_BYTES + 1)
                    .saturating_mul(CHUNK_BYTES)
                    .min(wire_end);
                amount += min_payment(upto - paid, RATE);
                paid = upto;
                leaf_sends_voucher(
                    &mut leaf.send,
                    &leaf_eth,
                    b_operator,
                    leaf_pool_id,
                    paid,
                    amount,
                )
                .await?;
            }
            Ok(other) => anyhow::bail!("expected the stream to run to StreamEnd, got {other:?}"),
        }
    }
    anyhow::ensure!(
        paid == leaf.delivered,
        "B ended the stream with {} unpaid bytes",
        leaf.delivered - paid
    );

    leaf.conn.close(0u32.into(), b"done");
    shutdown([task_a, task_b], [&leaf_ep, &ep_b, &ep_a]).await?;
    Ok(())
}

/// A leaf that answers one frame with sliver after sliver hits the per-frame
/// proof budget on the miss path too (#2132). Each sliver credits something, but
/// the slivers together stay short of the smallest frame B sends (one chunk
/// group), so B ends the stream and meters both the client abandon and the spent
/// proof budget instead of holding the stream and its upstream pull open one
/// sliver at a time.
#[tokio::test(flavor = "multi_thread")]
async fn window_pull_through_sliver_vouchers_exhaust_the_proof_budget() -> Result<()> {
    const SLIVER_BYTES: u64 = 1024;
    // The node's private `MAX_PROOFS_PER_CHUNK`; keep the two in step.
    const PROOF_BUDGET: u64 = 8;
    // On the miss path the first sliver ends B's wait for any credit at all,
    // which is a wait of its own, so the frame's wait needs the budget after it.
    const SLIVERS: u64 = PROOF_BUDGET + 1;
    anyhow::ensure!(
        SLIVERS * SLIVER_BYTES < decdn_cache::CHUNK_GROUP_BYTES,
        "the slivers must not add up to one frame"
    );
    let payload_len = usize::try_from(CHUNK_BYTES.saturating_mul(3)).unwrap_or(usize::MAX);
    let payload = vec![0x3Eu8; payload_len];
    let hash = support::register_payload(&payload);

    let ab_pool_id = B256::repeat_byte(0xA9);
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let (a_id, a_addr, _, ep_a, task_a) =
        spawn_node_a(&payload, ab_pool_id, b_buyer.address()).await?;

    let leaf_eth = Arc::new(PrivateKeySigner::random());
    let leaf_pool_id = B256::repeat_byte(0x3F);
    let (handler_b, b_target, ep_b, _recorded, _cache_b, b_metrics, _local_rep, b_operator) =
        build_node_b(
            a_id,
            a_addr,
            hash,
            ab_pool_id,
            &b_buyer,
            leaf_pool_id,
            leaf_eth.address(),
            U256::from(DEPOSIT_MICRO_USDC),
            0,
        )
        .await?;
    let task_b = spawn_server(ep_b.clone(), handler_b);

    let leaf_sk = fresh_key();
    let leaf_node_id = B256::from(*leaf_sk.public().as_bytes());
    let (leaf_ep, _) = local_endpoint(leaf_sk, vec![]).await?;
    let mut leaf = leaf_reads_first_interval(
        &leaf_ep,
        b_target,
        leaf_node_id,
        &leaf_eth,
        b_operator,
        leaf_pool_id,
        hash,
    )
    .await?;

    let mut amount = min_payment(CHUNK_BYTES, RATE);
    for n in 1..=SLIVERS {
        amount += min_payment(SLIVER_BYTES, RATE);
        leaf_sends_voucher(
            &mut leaf.send,
            &leaf_eth,
            b_operator,
            leaf_pool_id,
            CHUNK_BYTES + n * SLIVER_BYTES,
            amount,
        )
        .await?;
    }

    // The spent budget ends the stream in-band: an `AmountRegression` reject
    // with the lane's watermark bundle, so the payer can reseed.
    match tokio::time::timeout(Duration::from_secs(10), read_client(&mut leaf.recv)).await {
        Err(_elapsed) => anyhow::bail!("B kept the stream open past the proof budget"),
        Ok(Ok(ClientMessage::ChunkData(chunk))) => anyhow::bail!(
            "B delivered {} more wire bytes on a chunk that is still owed",
            chunk.bytes().len()
        ),
        Ok(Ok(ClientMessage::StreamError(StreamError::VoucherRejected { reason, bundle }))) => {
            assert_eq!(reason, VoucherRejectReason::AmountRegression);
            anyhow::ensure!(
                bundle.is_some(),
                "a spent proof budget must carry the watermark bundle"
            );
        }
        Ok(Ok(other)) => anyhow::bail!("expected the budget rejection, got {other:?}"),
        Ok(Err(e)) => anyhow::bail!("expected the budget rejection, got a read error: {e}"),
    }
    assert_counter(&b_metrics, "node_pull_through_client_abandoned_total", 1)?;
    assert_counter(&b_metrics, "serve_stream_proof_budget_exhausted_total", 1)?;
    support::assert_inbound_failures_attributed(&b_metrics, 1).await?;

    leaf.conn.close(0u32.into(), b"done");
    shutdown([task_a, task_b], [&leaf_ep, &ep_b, &ep_a]).await?;
    Ok(())
}

/// A lane-store fault while B recoups a proof on the miss path is B's own fault,
/// not a client abandon (#2134). The leaf pays the first interval ahead with a
/// valid voucher, B's `record` fails, and the stream ends. The dispatch sink meters the fault as a node
/// fault; the client-abandon counter stays at zero.
#[tokio::test(flavor = "multi_thread")]
async fn window_pull_through_store_record_failure_is_a_node_fault_not_an_abandon() -> Result<()> {
    let payload_len = usize::try_from(CHUNK_BYTES.saturating_mul(3)).unwrap_or(usize::MAX);
    let payload = vec![0x4Cu8; payload_len];
    let hash = support::register_payload(&payload);

    let ab_pool_id = B256::repeat_byte(0xAA);
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let (a_id, a_addr, _, ep_a, task_a) =
        spawn_node_a(&payload, ab_pool_id, b_buyer.address()).await?;

    let leaf_eth = Arc::new(PrivateKeySigner::random());
    let leaf_pool_id = B256::repeat_byte(0x4D);
    let (handler_b, b_target, ep_b, _recorded, _cache_b, b_metrics, _local_rep, b_operator) =
        build_node_b_with_store(
            a_id,
            a_addr,
            hash,
            ab_pool_id,
            &b_buyer,
            &[(
                leaf_pool_id,
                leaf_eth.address(),
                leaf_eth.address(),
                U256::from(DEPOSIT_MICRO_USDC),
            )],
            0,
            64,
            DEFAULT_TEST_PULL_DEADLINES,
            |store| {
                Arc::new(support::FailingRecordStore { inner: store }) as Arc<dyn PoolStateStore>
            },
        )
        .await?;
    let task_b = spawn_server(ep_b.clone(), handler_b);

    let leaf_sk = fresh_key();
    let leaf_node_id = B256::from(*leaf_sk.public().as_bytes());
    let (leaf_ep, _) = local_endpoint(leaf_sk, vec![]).await?;
    let mut leaf = leaf_opens_paid_stream(
        &leaf_ep,
        b_target,
        leaf_node_id,
        &leaf_eth,
        leaf_pool_id,
        hash,
    )
    .await?;
    leaf_sends_voucher(
        &mut leaf.send,
        &leaf_eth,
        b_operator,
        leaf_pool_id,
        CHUNK_BYTES,
        min_payment(CHUNK_BYTES, RATE),
    )
    .await?;

    // The stream ends on the fault: no further byte and no `StreamEnd`.
    match tokio::time::timeout(Duration::from_secs(10), read_client(&mut leaf.recv)).await {
        Err(_elapsed) => anyhow::bail!("B kept the stream open past a lane-store fault"),
        Ok(Ok(msg)) => anyhow::bail!("expected the stream to fail, got {msg:?}"),
        Ok(Err(_)) => {}
    }
    // The dispatch sink meters the fault after the stream's handles drop, so the
    // leaf can see the failure first. Wait for the node-fault counter.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while assert_counter(&b_metrics, "serve_stream_node_fault_total", 1).is_err()
        && tokio::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_counter(&b_metrics, "serve_stream_node_fault_total", 1)?;
    assert_counter(&b_metrics, "node_pull_through_client_abandoned_total", 0)?;
    assert_counter(&b_metrics, "serve_stream_proof_budget_exhausted_total", 0)?;
    support::assert_inbound_failures_attributed(&b_metrics, 1).await?;

    leaf.conn.close(0u32.into(), b"done");
    shutdown([task_a, task_b], [&leaf_ep, &ep_b, &ep_a]).await?;
    Ok(())
}

/// A leaf that drops while B waits for its first proof is an unclaimed serve
/// stream (#2073), and B starts no pull for it. B sends nothing before the lane
/// holds credit, so it waits on the proof read, which fails on a
/// peer-attributable transport error. The fill starts only at the first
/// voucher, so no upstream pull is abandoned. The leaf sent nothing after its
/// request, so the inbound stream counts as unclaimed. It is neither a node
/// fault nor a spent proof budget.
#[tokio::test(flavor = "multi_thread")]
async fn window_pull_through_leaf_drop_before_paying_is_unclaimed_and_pulls_nothing() -> Result<()>
{
    let payload_len = usize::try_from(CHUNK_BYTES.saturating_mul(3)).unwrap_or(usize::MAX);
    let payload = vec![0x5Eu8; payload_len];
    let hash = support::register_payload(&payload);

    let ab_pool_id = B256::repeat_byte(0xAB);
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let (a_id, a_addr, _, ep_a, task_a) =
        spawn_node_a(&payload, ab_pool_id, b_buyer.address()).await?;

    let leaf_eth = Arc::new(PrivateKeySigner::random());
    let leaf_pool_id = B256::repeat_byte(0x5F);
    let (handler_b, b_target, ep_b, _recorded, _cache_b, b_metrics, _local_rep, _b_operator) =
        build_node_b(
            a_id,
            a_addr,
            hash,
            ab_pool_id,
            &b_buyer,
            leaf_pool_id,
            leaf_eth.address(),
            U256::from(DEPOSIT_MICRO_USDC),
            0,
        )
        .await?;
    let task_b = spawn_server(ep_b.clone(), handler_b);

    let leaf_sk = fresh_key();
    let leaf_node_id = B256::from(*leaf_sk.public().as_bytes());
    let (leaf_ep, _) = local_endpoint(leaf_sk, vec![]).await?;
    let leaf = leaf_opens_paid_stream(
        &leaf_ep,
        b_target,
        leaf_node_id,
        &leaf_eth,
        leaf_pool_id,
        hash,
    )
    .await?;
    // B waits for the first proof before it sends a byte.
    leaf.conn.close(0u32.into(), b"gone");

    // The inbound stream fails once dispatch sees the error, and dispatch
    // meters any node fault right after that in the same task. Wait for the
    // failure, so the node-fault check below reads a settled value.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while assert_counter(&b_metrics, "streams_failed_total{direction=\"inbound\"}", 1).is_err()
        && tokio::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_counter(&b_metrics, "streams_failed_total{direction=\"inbound\"}", 1)?;
    assert_counter(&b_metrics, "node_pull_through_client_abandoned_total", 0)?;
    assert_counter(&b_metrics, "serve_stream_proof_budget_exhausted_total", 0)?;
    assert_counter(&b_metrics, "serve_stream_node_fault_total", 0)?;
    // The leaf left before it sent a proof: an unclaimed serve stream.
    assert_counter(&b_metrics, "serve_stream_unclaimed_total", 1)?;
    assert_counter(&b_metrics, "serve_stream_client_declined_total", 0)?;
    support::assert_inbound_failures_attributed(&b_metrics, 1).await?;

    shutdown([task_a, task_b], [&leaf_ep, &ep_b, &ep_a]).await?;
    Ok(())
}

/// The root every [`leaf_opens_chain`] voucher names.
const LEAF_CHAIN_SEED: B256 = B256::repeat_byte(0x6D);

/// Send the root voucher of the leaf's chain, at amount zero: it passes B's
/// admission and credits nothing.
async fn leaf_opens_chain(
    send: &mut iroh::endpoint::SendStream,
    leaf_eth: &Arc<PrivateKeySigner>,
    provider: Address,
    pool_id: B256,
) -> Result<()> {
    let signed = Voucher {
        pool_id,
        signer: leaf_eth.address(),
        provider,
        amount: U256::ZERO,
        chain_root: decdn_incentive::root_from_seed(LEAF_CHAIN_SEED),
        chunk_price: U256::from(RATE),
    }
    .sign(leaf_eth.as_ref(), &voucher_dom())
    .map_err(|e| anyhow::anyhow!("sign voucher: {e}"))?;
    write_client(
        send,
        &ClientMessage::Voucher(signed_to_wire_voucher(&signed)?),
    )
    .await
}

/// Reveal index 1 of the leaf's chain, which pays one chunk.
async fn leaf_reveals_first(send: &mut iroh::endpoint::SendStream) -> Result<()> {
    write_client(
        send,
        &ClientMessage::ChunkPreimage(decdn_protocol::client::ChunkPreimage {
            preimage: decdn_incentive::preimage_at(LEAF_CHAIN_SEED, 1).into(),
            index: 1,
        }),
    )
    .await
}

/// Poll `ready` until it holds, or fail with `what` after 10 s.
async fn wait_for(what: &str, mut ready: impl FnMut() -> bool) -> Result<()> {
    tokio::time::timeout(Duration::from_secs(10), async {
        while !ready() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .map_err(|_| anyhow::anyhow!("timed out: {what}"))
}

/// Read B's refusal, with no `ChunkData` before it, inside 8 s: below B's 10 s
/// proof wait, so a stream that only an expired proof wait would free fails.
async fn leaf_reads_refusal(recv: &mut iroh::endpoint::RecvStream) -> Result<StreamError> {
    match tokio::time::timeout(Duration::from_secs(8), read_client(recv)).await?? {
        ClientMessage::StreamError(error) => Ok(error),
        other => anyhow::bail!("expected a refusal before any chunk, got {other:?}"),
    }
}

/// A root voucher passes admission on a peer miss and credits nothing, so B
/// claims no fill, pins nothing and pays no upstream. The reveal starts them.
#[tokio::test(flavor = "multi_thread")]
async fn window_pull_through_fills_nothing_until_the_first_credit() -> Result<()> {
    let payload = vec![0x61u8; 3 * 1024 * 1024];
    let hash = support::register_payload(&payload);
    let ab_pool_id = B256::repeat_byte(0xA6);
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let (a_id, a_addr, _, ep_a, task_a) =
        spawn_node_a(&payload, ab_pool_id, b_buyer.address()).await?;
    let leaf_eth = Arc::new(PrivateKeySigner::random());
    let leaf_pool_id = B256::repeat_byte(0x62);
    let (handler_b, b_target, ep_b, recorded, cache_b, b_metrics, _local_rep, b_operator) =
        build_node_b(
            a_id,
            a_addr,
            hash,
            ab_pool_id,
            &b_buyer,
            leaf_pool_id,
            leaf_eth.address(),
            U256::from(DEPOSIT_MICRO_USDC),
            0,
        )
        .await?;
    let task_b = spawn_server(ep_b.clone(), handler_b);
    let leaf_sk = fresh_key();
    let leaf_node_id = B256::from(*leaf_sk.public().as_bytes());
    let (leaf_ep, _) = local_endpoint(leaf_sk, vec![]).await?;
    let mut leaf = leaf_opens_paid_stream(
        &leaf_ep,
        b_target,
        leaf_node_id,
        &leaf_eth,
        leaf_pool_id,
        hash,
    )
    .await?;

    leaf_opens_chain(&mut leaf.send, &leaf_eth, b_operator, leaf_pool_id).await?;
    wait_for("B takes the root voucher", || {
        assert_counter(&b_metrics, "vouchers_received_total", 1).is_ok()
    })
    .await?;
    anyhow::ensure!(
        cache_b.in_flight_total(hash).is_none() && !cache_b.is_in_use(hash),
        "a stream with no credit holds no fill and no pin"
    );
    anyhow::ensure!(
        recorded
            .lock()
            .map_err(|_| anyhow::anyhow!("progress log poisoned"))?
            .is_empty(),
        "a stream with no credit pays no upstream"
    );

    leaf_reveals_first(&mut leaf.send).await?;
    match read_client(&mut leaf.recv).await? {
        ClientMessage::ChunkData(_) => {}
        other => anyhow::bail!("the reveal starts the fill, got {other:?}"),
    }
    leaf.conn.close(0u32.into(), b"done");
    shutdown([task_a, task_b], [&leaf_ep, &ep_b, &ep_a]).await?;
    Ok(())
}

/// A miss that planned to attach to a live fill finds it gone once its payer's
/// first proof credits it, and opens its own upstream then (the owning-race
/// repair). No provider answers, so B refuses the stream it has just taken a
/// proof on. B paid nobody, so it returns the credit: the same reveal pays for a
/// blob B holds.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::too_many_lines)] // one race, told in order
async fn a_late_open_that_finds_no_provider_gives_the_credit_back() -> Result<()> {
    let payload = vec![0x63u8; 3 * 1024 * 1024];
    let hash = support::register_payload(&payload);
    // B attests only what is registered before it is built.
    let held_payload = vec![0x66u8; 64 * 1024];
    support::register_payload(&held_payload);
    let total_bytes = payload.len() as u64;
    let a_sk = fresh_key();
    let a_id = a_sk.public();
    let a_eth = Arc::new(PrivateKeySigner::random());
    let (ep_a, a_addr) = local_endpoint(a_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    // A holds the first leaf's fill open until that leaf leaves.
    let task_a = spawn_a_mid_stream_silent_server(
        ep_a.clone(),
        Arc::clone(&a_eth),
        stream_domain(),
        Arc::new(honest_bao_wire(&payload)?),
        total_bytes,
        RATE,
        0,
    );
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let first_eth = Arc::new(PrivateKeySigner::random());
    let second_eth = Arc::new(PrivateKeySigner::random());
    let (first_pool, second_pool) = (B256::repeat_byte(0x64), B256::repeat_byte(0x65));
    let deposit = U256::from(DEPOSIT_MICRO_USDC);
    let (handler_b, b_target, ep_b, _recorded, cache_b, b_metrics, _local_rep, b_operator) =
        build_node_b_with_leaves(
            a_id,
            a_addr,
            hash,
            B256::repeat_byte(0xA7),
            &b_buyer,
            &[
                (
                    first_pool,
                    first_eth.address(),
                    first_eth.address(),
                    deposit,
                ),
                (
                    second_pool,
                    second_eth.address(),
                    second_eth.address(),
                    deposit,
                ),
            ],
            0,
            64,
            (Duration::from_secs(1), Duration::from_secs(60)),
        )
        .await?;
    let held = cache_b.insert_blob(held_payload).await?;
    let task_b = spawn_server_concurrent(ep_b.clone(), handler_b);

    let first_sk = fresh_key();
    let first_id = B256::from(*first_sk.public().as_bytes());
    let (first_ep, _) = local_endpoint(first_sk, vec![]).await?;
    let mut first = leaf_opens_paid_stream(
        &first_ep,
        b_target.clone(),
        first_id,
        &first_eth,
        first_pool,
        hash,
    )
    .await?;
    leaf_opens_chain(&mut first.send, &first_eth, b_operator, first_pool).await?;
    leaf_reveals_first(&mut first.send).await?;
    wait_for("the first leaf's fill runs", || {
        cache_b.in_flight_total(hash).is_some()
    })
    .await?;

    // The second leaf opens while that fill runs, so B reads its geometry from
    // the fill and opens no upstream for it.
    let second_sk = fresh_key();
    let second_id = B256::from(*second_sk.public().as_bytes());
    let (second_ep, _) = local_endpoint(second_sk, vec![]).await?;
    let mut second = leaf_opens_paid_stream(
        &second_ep,
        b_target.clone(),
        second_id,
        &second_eth,
        second_pool,
        hash,
    )
    .await?;
    let vouchers = counter_value(&b_metrics, "vouchers_received_total")?;
    leaf_opens_chain(&mut second.send, &second_eth, b_operator, second_pool).await?;
    wait_for("B takes the second leaf's root voucher", || {
        assert_counter(&b_metrics, "vouchers_received_total", vouchers + 1).is_ok()
    })
    .await?;

    first.conn.close(0u32.into(), b"gone");
    wait_for("the first leaf's fill ends with it", || {
        cache_b.in_flight_total(hash).is_none()
    })
    .await?;
    task_a.abort();
    ep_a.close().await;

    leaf_reveals_first(&mut second.send).await?;
    let refusal = leaf_reads_refusal(&mut second.recv).await?;
    anyhow::ensure!(
        !matches!(refusal, StreamError::VoucherRejected { .. }),
        "the late open refuses the stream, not its proof: {refusal:?}"
    );
    assert_counter(&b_metrics, "preimage_reveals_received_total", 2)?;

    let mut again = leaf_opens_paid_stream(
        &second_ep,
        b_target,
        second_id,
        &second_eth,
        second_pool,
        held,
    )
    .await?;
    leaf_opens_chain(&mut again.send, &second_eth, b_operator, second_pool).await?;
    leaf_reveals_first(&mut again.send).await?;
    match tokio::time::timeout(Duration::from_secs(8), read_client(&mut again.recv)).await?? {
        ClientMessage::ChunkData(_) => {}
        other => anyhow::bail!("the same reveal pays for the next stream, got {other:?}"),
    }
    again.conn.close(0u32.into(), b"done");
    second.conn.close(0u32.into(), b"done");
    shutdown([task_b], [&first_ep, &second_ep, &ep_b]).await?;
    Ok(())
}

/// A late open that finds no provider ends the fill it claimed, so a stream that
/// attached to that fill while the open ran is refused too, rather than left to
/// wait for a pull that never starts.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::too_many_lines)] // one race, told in order
async fn a_late_open_that_finds_no_provider_frees_its_observers() -> Result<()> {
    let payload = vec![0x6Au8; 3 * 1024 * 1024];
    let hash = support::register_payload(&payload);
    let a_sk = fresh_key();
    let a_id = a_sk.public();
    let (ep_a, a_addr) = local_endpoint(a_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let task_a = spawn_a_mid_stream_silent_server(
        ep_a.clone(),
        Arc::new(PrivateKeySigner::random()),
        stream_domain(),
        Arc::new(honest_bao_wire(&payload)?),
        payload.len() as u64,
        RATE,
        0,
    );
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let deposit = U256::from(DEPOSIT_MICRO_USDC);
    let leaves: Vec<(B256, Arc<PrivateKeySigner>)> = [0x6Bu8, 0x6C, 0x6E]
        .map(|b| (B256::repeat_byte(b), Arc::new(PrivateKeySigner::random())))
        .into();
    let lanes: Vec<_> = leaves
        .iter()
        .map(|(pool, eth)| (*pool, eth.address(), eth.address(), deposit))
        .collect();
    let (handler_b, b_target, ep_b, _recorded, cache_b, b_metrics, _local_rep, b_operator) =
        build_node_b_with_leaves(
            a_id,
            a_addr,
            hash,
            B256::repeat_byte(0xA9),
            &b_buyer,
            &lanes,
            0,
            64,
            (Duration::from_secs(2), Duration::from_secs(60)),
        )
        .await?;
    let task_b = spawn_server_concurrent(ep_b.clone(), handler_b);

    // Every leaf opens while the first one's fill runs, so none of the others
    // opens an upstream of its own.
    let mut streams = Vec::new();
    let mut endpoints = Vec::new();
    for (i, (pool, eth)) in leaves.iter().enumerate() {
        let sk = fresh_key();
        let id = B256::from(*sk.public().as_bytes());
        let (ep, _) = local_endpoint(sk, vec![]).await?;
        let mut stream =
            leaf_opens_paid_stream(&ep, b_target.clone(), id, eth, *pool, hash).await?;
        let vouchers = counter_value(&b_metrics, "vouchers_received_total")?;
        leaf_opens_chain(&mut stream.send, eth, b_operator, *pool).await?;
        wait_for("B takes the root voucher", || {
            assert_counter(&b_metrics, "vouchers_received_total", vouchers + 1).is_ok()
        })
        .await?;
        if i == 0 {
            leaf_reveals_first(&mut stream.send).await?;
            wait_for("the first leaf's fill runs", || {
                cache_b.in_flight_total(hash).is_some()
            })
            .await?;
        }
        streams.push(stream);
        endpoints.push(ep);
    }
    let [first, owner, observer] = streams.as_mut_slice() else {
        anyhow::bail!("three leaves");
    };

    first.conn.close(0u32.into(), b"gone");
    wait_for("the first leaf's fill ends with it", || {
        cache_b.in_flight_total(hash).is_none()
    })
    .await?;
    task_a.abort();
    ep_a.close().await;

    // The second leaf's credit claims the fill and starts the late open. The
    // third leaf's credit attaches to that fill while the open runs.
    leaf_reveals_first(&mut owner.send).await?;
    wait_for("the second leaf claims the fill", || {
        cache_b.in_flight_total(hash).is_some()
    })
    .await?;
    leaf_reveals_first(&mut observer.send).await?;
    let (owner, observer) = tokio::join!(
        leaf_reads_refusal(&mut owner.recv),
        leaf_reads_refusal(&mut observer.recv)
    );
    owner?;
    observer.map_err(|e| anyhow::anyhow!("the attached stream must be refused: {e:#}"))?;
    anyhow::ensure!(
        cache_b.in_flight_total(hash).is_none(),
        "no dead fill stays behind"
    );

    for stream in &streams {
        stream.conn.close(0u32.into(), b"done");
    }
    let [a, b, c] = endpoints.as_slice() else {
        anyhow::bail!("three leaves");
    };
    shutdown([task_b], [a, b, c, &ep_b]).await?;
    Ok(())
}

/// A provider that answers as a holder, takes the buyer's first payment, and
/// ends the stream with no byte and no refusal.
fn spawn_a_payment_taker(
    ep: iroh::Endpoint,
    a_eth: Arc<PrivateKeySigner>,
    total_bytes: u64,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        while let Some(incoming) = ep.accept().await {
            let Ok(connecting) = incoming.accept() else {
                continue;
            };
            let Ok(conn) = connecting.await else { continue };
            let eth = Arc::clone(&a_eth);
            tokio::spawn(serve_each_stream(conn, move |mut send, mut recv| {
                let eth = Arc::clone(&eth);
                async move {
                    let req = read_stream_request(&mut recv).await?;
                    let (resp, resp_ext) =
                        signed_response(&req, &eth, &stream_domain(), RATE, total_bytes, None)?;
                    write_frame(&mut send, &encode_stream_response(&resp, Some(&resp_ext))?)
                        .await
                        .map_err(|e| anyhow::anyhow!("write response: {e}"))?;
                    loop {
                        match read_client(&mut recv).await? {
                            ClientMessage::Voucher(v) if v.stream_bytes == 0 => {}
                            _payment => break,
                        }
                    }
                    let _ = send.finish();
                    Ok(())
                }
            }));
        }
    })
}

/// An upstream that takes B's payment and sends nothing costs the leaf its
/// chunk, not B. B keeps the leaf's credit, so a leaf that colludes with the
/// upstream cannot pay for the next round with the same reveal. An honest leaf
/// that sends it again gets the watermark bundle at once and resumes.
#[tokio::test(flavor = "multi_thread")]
async fn a_peer_fill_that_faults_after_it_was_paid_keeps_the_credit() -> Result<()> {
    let payload = vec![0x67u8; 3 * 1024 * 1024];
    let hash = support::register_payload(&payload);
    // B attests only what is registered before it is built.
    let held_payload = vec![0x69u8; 64 * 1024];
    support::register_payload(&held_payload);
    let a_sk = fresh_key();
    let a_id = a_sk.public();
    let (ep_a, a_addr) = local_endpoint(a_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let task_a = spawn_a_payment_taker(
        ep_a.clone(),
        Arc::new(PrivateKeySigner::random()),
        payload.len() as u64,
    );
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let leaf_eth = Arc::new(PrivateKeySigner::random());
    let leaf_pool_id = B256::repeat_byte(0x68);
    let (handler_b, b_target, ep_b, recorded, cache_b, b_metrics, _local_rep, b_operator) =
        build_node_b(
            a_id,
            a_addr,
            hash,
            B256::repeat_byte(0xA8),
            &b_buyer,
            leaf_pool_id,
            leaf_eth.address(),
            U256::from(DEPOSIT_MICRO_USDC),
            0,
        )
        .await?;
    let held = cache_b.insert_blob(held_payload).await?;
    let task_b = spawn_server_concurrent(ep_b.clone(), handler_b);
    let leaf_sk = fresh_key();
    let leaf_node_id = B256::from(*leaf_sk.public().as_bytes());
    let (leaf_ep, _) = local_endpoint(leaf_sk, vec![]).await?;

    let mut leaf = leaf_opens_paid_stream(
        &leaf_ep,
        b_target.clone(),
        leaf_node_id,
        &leaf_eth,
        leaf_pool_id,
        hash,
    )
    .await?;
    leaf_opens_chain(&mut leaf.send, &leaf_eth, b_operator, leaf_pool_id).await?;
    leaf_reveals_first(&mut leaf.send).await?;
    let refusal = leaf_reads_refusal(&mut leaf.recv).await?;
    anyhow::ensure!(
        matches!(refusal, StreamError::Declined),
        "a fill that faults refuses the stream: {refusal:?}"
    );
    wait_for("B records what it paid the upstream", || {
        recorded
            .lock()
            .is_ok_and(|log| log.iter().any(|(_, amount, _)| !amount.is_zero()))
    })
    .await?;

    let mut again = leaf_opens_paid_stream(
        &leaf_ep,
        b_target,
        leaf_node_id,
        &leaf_eth,
        leaf_pool_id,
        held,
    )
    .await?;
    leaf_opens_chain(&mut again.send, &leaf_eth, b_operator, leaf_pool_id).await?;
    leaf_reveals_first(&mut again.send).await?;
    let rejection = leaf_reads_refusal(&mut again.recv).await?;
    anyhow::ensure!(
        matches!(
            rejection,
            StreamError::VoucherRejected {
                reason: decdn_protocol::client::VoucherRejectReason::AmountRegression,
                bundle: Some(_),
            }
        ),
        "the spent reveal draws the watermark, and no byte: {rejection:?}"
    );
    assert_counter(&b_metrics, "serve_stream_client_declined_total", 0)?;

    again.conn.close(0u32.into(), b"done");
    leaf.conn.close(0u32.into(), b"done");
    shutdown([task_a, task_b], [&leaf_ep, &ep_b, &ep_a]).await?;
    Ok(())
}

/// #2194: a leaf that leaves while B's serve leg waits on the pull for its first
/// byte ends that serve at once, and the serve's lease release cancels the pull. A
/// answers and then sends nothing, and B's pull budgets run a minute, so only the
/// leaf leaving can end the serve and the fill inside the bound.
/// A serve leg that does not watch its client stays parked, holds its lease, and
/// keeps the pull alive.
#[tokio::test(flavor = "multi_thread")]
async fn window_pull_through_leaf_gone_while_the_pull_owes_the_first_byte_ends_the_serve()
-> Result<()> {
    let payload_len = usize::try_from(CHUNK_BYTES.saturating_mul(3)).unwrap_or(usize::MAX);
    let payload = vec![0x3Cu8; payload_len];
    let hash = support::register_payload(&payload);
    let total_bytes = u64::try_from(payload_len).unwrap_or(u64::MAX);

    let a_sk = fresh_key();
    let a_id = a_sk.public();
    let a_eth = Arc::new(PrivateKeySigner::random());
    let (ep_a, a_addr) = local_endpoint(a_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let task_a = spawn_a_mid_stream_silent_server(
        ep_a.clone(),
        Arc::clone(&a_eth),
        stream_domain(),
        Arc::new(honest_bao_wire(&payload)?),
        total_bytes,
        RATE,
        0,
    );

    let ab_pool_id = B256::repeat_byte(0x3C);
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let leaf_eth = Arc::new(PrivateKeySigner::random());
    let leaf_pool_id = B256::repeat_byte(0x3D);
    let (handler_b, b_target, ep_b, _recorded, cache_b, b_metrics, _local_rep, b_operator) =
        build_node_b(
            a_id,
            a_addr,
            hash,
            ab_pool_id,
            &b_buyer,
            leaf_pool_id,
            leaf_eth.address(),
            U256::from(DEPOSIT_MICRO_USDC),
            0,
        )
        .await?;
    let task_b = spawn_server(ep_b.clone(), handler_b);

    let leaf_sk = fresh_key();
    let leaf_node_id = B256::from(*leaf_sk.public().as_bytes());
    let (leaf_ep, _) = local_endpoint(leaf_sk, vec![]).await?;
    let mut leaf = leaf_opens_paid_stream(
        &leaf_ep,
        b_target,
        leaf_node_id,
        &leaf_eth,
        leaf_pool_id,
        hash,
    )
    .await?;
    // This voucher credits the stream, so B claims the fill.
    leaf_sends_voucher(
        &mut leaf.send,
        &leaf_eth,
        b_operator,
        leaf_pool_id,
        CHUNK_BYTES,
        min_payment(CHUNK_BYTES, RATE),
    )
    .await?;
    tokio::time::timeout(Duration::from_secs(10), async {
        while cache_b.in_flight_total(hash).is_none() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .map_err(|_| anyhow::anyhow!("B's serve waits on a live fill"))?;
    leaf.conn.close(0u32.into(), b"gone");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while (assert_counter(&b_metrics, "streams_failed_total{direction=\"inbound\"}", 1).is_err()
        || cache_b.in_flight_total(hash).is_some())
        && tokio::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_counter(&b_metrics, "streams_failed_total{direction=\"inbound\"}", 1)?;
    // A has a minute left on both budgets, so a fill that is no longer live was
    // cancelled by its last observer leaving.
    anyhow::ensure!(
        cache_b.in_flight_total(hash).is_none(),
        "the serve's lease release cancels the pull"
    );
    assert_counter(&b_metrics, "node_pull_through_client_abandoned_total", 1)?;
    assert_counter(&b_metrics, "serve_stream_node_fault_total", 0)?;
    // The leaf paid before it left: an abandon, not an unclaimed stream.
    assert_counter(&b_metrics, "serve_stream_client_abandoned_total", 1)?;
    assert_counter(&b_metrics, "serve_stream_unclaimed_total", 0)?;
    assert_counter(&b_metrics, "node_pull_leg_no_progress_total", 0)?;
    support::assert_inbound_failures_attributed(&b_metrics, 1).await?;

    shutdown([task_a, task_b], [&leaf_ep, &ep_b, &ep_a]).await?;
    Ok(())
}

/// A leaf that drops after B credited a voucher is a serve-stream abandon, not a
/// decline (#2073). The serve leg tags its error `PaidProgress` at its outer
/// boundary. The leaf drops right after its second voucher; B only put the
/// second interval on the wire after it credited the first, so the drop comes
/// after payment whether or not B reads the second voucher.
#[tokio::test(flavor = "multi_thread")]
async fn window_pull_through_leaf_drop_after_paying_is_a_serve_abandon() -> Result<()> {
    let payload_len = usize::try_from(CHUNK_BYTES.saturating_mul(4)).unwrap_or(usize::MAX);
    let payload = vec![0x6Au8; payload_len];
    let hash = support::register_payload(&payload);

    let ab_pool_id = B256::repeat_byte(0xAB);
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let (a_id, a_addr, _, ep_a, task_a) =
        spawn_node_a(&payload, ab_pool_id, b_buyer.address()).await?;

    let leaf_eth = Arc::new(PrivateKeySigner::random());
    let leaf_pool_id = B256::repeat_byte(0x6B);
    let (handler_b, b_target, ep_b, _recorded, _cache_b, b_metrics, _local_rep, b_operator) =
        build_node_b(
            a_id,
            a_addr,
            hash,
            ab_pool_id,
            &b_buyer,
            leaf_pool_id,
            leaf_eth.address(),
            U256::from(DEPOSIT_MICRO_USDC),
            0,
        )
        .await?;
    let task_b = spawn_server(ep_b.clone(), handler_b);

    let leaf_sk = fresh_key();
    let leaf_node_id = B256::from(*leaf_sk.public().as_bytes());
    let (leaf_ep, _) = local_endpoint(leaf_sk, vec![]).await?;
    let outcome = leaf_paced_pull(
        &leaf_ep,
        b_target,
        leaf_node_id,
        &leaf_eth,
        b_operator,
        leaf_pool_id,
        hash,
        RATE,
        Some(2),
    )
    .await?;
    anyhow::ensure!(
        !outcome.completed && outcome.acks == 2,
        "the leaf must drop after its second voucher"
    );

    support::assert_inbound_failures_attributed(&b_metrics, 1).await?;
    assert_counter(&b_metrics, "serve_stream_client_abandoned_total", 1)?;
    assert_counter(&b_metrics, "serve_stream_client_declined_total", 0)?;
    assert_counter(&b_metrics, "serve_stream_node_fault_total", 0)?;

    shutdown([task_a, task_b], [&leaf_ep, &ep_b, &ep_a]).await?;
    Ok(())
}

/// A low disk stops the fill from another node too: B serves the bytes that
/// landed and refuses the rest, with no node fault counted.
#[tokio::test(flavor = "multi_thread")]
async fn window_pull_through_stops_on_a_low_disk() -> Result<()> {
    let payload = vec![0xB2u8; 16 * 1024 * 1024];
    let hash = support::register_payload(&payload);
    let ab_pool_id = B256::repeat_byte(0xA7);
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let (a_id, a_addr, _, ep_a, task_a) =
        spawn_node_a(&payload, ab_pool_id, b_buyer.address()).await?;
    let leaf_eth = Arc::new(PrivateKeySigner::random());
    let leaf_pool_id = B256::repeat_byte(0x71);
    let (handler_b, b_target, ep_b, _recorded, cache_b, b_metrics, _local_rep, b_operator) =
        build_node_b(
            a_id,
            a_addr,
            hash,
            ab_pool_id,
            &b_buyer,
            leaf_pool_id,
            leaf_eth.address(),
            U256::from(DEPOSIT_MICRO_USDC),
            0,
        )
        .await?;
    let task_b = spawn_server(ep_b.clone(), handler_b);

    let leaf_sk = fresh_key();
    let leaf_node_id = B256::from(*leaf_sk.public().as_bytes());
    let (leaf_ep, _) = local_endpoint(leaf_sk, vec![]).await?;
    let gets_low = async {
        while cache_b.present_ranges(hash).await?.held_bytes() == 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        cache_b.set_low_disk(true);
        anyhow::Ok(())
    };
    let pull = leaf_paced_pull(
        &leaf_ep,
        b_target,
        leaf_node_id,
        &leaf_eth,
        b_operator,
        leaf_pool_id,
        hash,
        RATE,
        None,
    );
    let (low, pulled) = tokio::time::timeout(Duration::from_secs(30), async {
        tokio::join!(gets_low, pull)
    })
    .await?;
    low?;
    anyhow::ensure!(pulled.is_err(), "the fill cannot finish");
    anyhow::ensure!(!cache_b.has(hash).await?);

    support::assert_inbound_failures_attributed(&b_metrics, 1).await?;
    assert_counter(&b_metrics, "serve_stream_midstream_low_disk_total", 1)?;
    assert_counter(&b_metrics, "serve_stream_node_fault_total", 0)?;
    shutdown([task_a, task_b], [&leaf_ep, &ep_b, &ep_a]).await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::too_many_lines)] // multi-node fixture setup, like its siblings above
async fn window_pull_through_oversized_upstream_stops_at_the_held_cap() -> Result<()> {
    // #1895: the fused serve does not refuse on the upstream's signed `total_bytes`
    // claim. B signs `ok: true`, opens the upstream pull, and forwards while filling —
    // but the pull leg meters `max_blob_size_bytes` on the bytes it stores for the
    // blob, so the fill ENDS once no room is left under the cap, and the serve stops
    // with a mid-stream `Declined`. The regression this guards: a claim-based refusal
    // would let a holder inflate a small blob's size to make B (and every finite-cap
    // relay) refuse to cache/serve while it monopolises the traffic; metering stored
    // bytes makes the lie inert while still capping an honest giant. A forgotten tee
    // release on the abort arm would strand the in-flight claim for the hash. We
    // assert: the leaf's fetch fails (B stopped mid-serve), B's upstream spend stays
    // bounded to the cap (NOT the whole blob), nothing is promoted into B's cache,
    // the too-large pull counter moves, no node fault is counted, and the ended fill
    // releases its tee claim so an identical retry is not wedged.
    let payload = vec![0xB1u8; 4 * 1024 * 1024];
    let hash = support::register_payload(&payload);
    let total_bytes = u64::try_from(payload.len()).unwrap_or(u64::MAX);

    let ab_pool_id = B256::repeat_byte(0xA6);
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let (a_id, a_addr, _, ep_a, task_a) =
        spawn_node_a(&payload, ab_pool_id, b_buyer.address()).await?;

    let leaf_eth = Arc::new(PrivateKeySigner::random());
    let leaf_pool_id = B256::repeat_byte(0x6F);
    // The retry pays on its own lane: the first leaf may have paid B for an
    // interval before the abort, and a fresh pull on that lane would re-sign
    // from zero and be refused as a regression rather than meet the held-bytes
    // gate.
    let retry_eth = Arc::new(PrivateKeySigner::random());
    let retry_pool_id = B256::repeat_byte(0x70);
    // A two-interval cap, far below the 4 MiB blob, so B's stored bytes reach it
    // well before the whole blob is pulled. B pays only for verified bytes, and the
    // fill opens no leg past the cap. The deposit guard passes against the funded
    // leaf, so we exercise the held-bytes cap, not a deposit refusal.
    let max_blob_size_bytes = 2 * CHUNK_BYTES;
    let (handler_b, b_target, ep_b, recorded, cache_b, b_metrics, _local_rep, b_operator) =
        build_node_b_with_leaves(
            a_id,
            a_addr,
            hash,
            ab_pool_id,
            &b_buyer,
            &[
                (
                    leaf_pool_id,
                    leaf_eth.address(),
                    leaf_eth.address(),
                    U256::from(DEPOSIT_MICRO_USDC),
                ),
                (
                    retry_pool_id,
                    retry_eth.address(),
                    retry_eth.address(),
                    U256::from(DEPOSIT_MICRO_USDC),
                ),
            ],
            max_blob_size_bytes,
            64,
            DEFAULT_TEST_PULL_DEADLINES,
        )
        .await?;
    let task_b = spawn_server(ep_b.clone(), handler_b);

    let leaf_sk = fresh_key();
    let leaf_node_id = B256::from(*leaf_sk.public().as_bytes());
    let (leaf_ep, _) = local_endpoint(leaf_sk, vec![]).await?;
    let refused = leaf_paced_pull(
        &leaf_ep,
        b_target.clone(),
        leaf_node_id,
        &leaf_eth,
        b_operator,
        leaf_pool_id,
        hash,
        RATE,
        None,
    )
    .await
    .is_err();
    anyhow::ensure!(
        refused,
        "an upstream blob over the held-bytes cap must stop the fused serve mid-stream, not complete"
    );

    // Wait for B's pull leg to SETTLE (it writes the upstream watermark this test
    // reads); a sleep that returns first leaves the log empty, which reads as a spend
    // of zero and passes the bound below while proving nothing.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let settled = loop {
        if let Some(&(_, bytes, _)) = progress_log(&recorded)?.last() {
            break bytes;
        }
        anyhow::ensure!(
            tokio::time::Instant::now() < deadline,
            "B never recorded an upstream watermark: the pull leg did not settle"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };

    anyhow::ensure!(
        !cache_b.has(hash).await?,
        "an oversized-upstream abort must not promote the blob into B's cache"
    );
    // B paid the upstream for the bytes it stored — bounded to the cap's own wire,
    // never the whole 4 MiB blob: the fill opens no leg past the cap, so the
    // speculative pull window cannot push the spend past it.
    let upstream_bytes: u64 = u64::try_from(settled).unwrap_or(u64::MAX);
    let bound_content = max_blob_size_bytes;
    // Each leg carries its own proof path from the root, so the window's several
    // legs pay proof pairs more than one leg over the same content would: 64
    // pairs of 64 bytes, under one chunk group, so a leg past the cap still fails.
    let proof_slack = 64 * 64;
    let bound_wire = support::bao_wire_len(total_bytes, 0, bound_content) + proof_slack;
    anyhow::ensure!(
        upstream_bytes > 0,
        "B must pay the upstream for the bytes it actually received before aborting"
    );
    anyhow::ensure!(
        upstream_bytes <= bound_wire,
        "B's upstream spend ({upstream_bytes} wire) must stay bounded to ~one cap \
         ({bound_content} content = {bound_wire} wire), not the whole blob"
    );
    assert_counter(&b_metrics, "node_pull_too_large_total", 1)?;

    // B served the bytes that landed and stopped the stream with a clean `Declined`,
    // never a node fault.
    assert_counter(&b_metrics, "serve_stream_midstream_blob_too_large_total", 1)?;
    assert_counter(&b_metrics, "serve_stream_node_fault_total", 0)?;

    // The tee claim was released on the abort arm: no live fill of the hash is left
    // registered. The retry below meets the held-bytes gate before it claims a fill,
    // so only this direct check sees a stranded claim.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while cache_b.in_flight_total(hash).is_some() {
        anyhow::ensure!(
            tokio::time::Instant::now() < deadline,
            "the ended fill must release its tee claim"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // B already holds the cap's worth of the blob, so it refuses an identical retry
    // `Declined` before it commits, and opens no new upstream pull.
    let retry_sk = fresh_key();
    let retry_node_id = B256::from(*retry_sk.public().as_bytes());
    let (retry_ep, _) = local_endpoint(retry_sk, vec![]).await?;
    let refused_again = leaf_paced_pull(
        &retry_ep,
        b_target,
        retry_node_id,
        &retry_eth,
        b_operator,
        retry_pool_id,
        hash,
        RATE,
        None,
    )
    .await
    .is_err();
    anyhow::ensure!(
        refused_again,
        "a repeat request for the same hash must be refused, not wedge on a stranded tee claim"
    );
    assert_counter(&b_metrics, "serve_stream_rejected_blob_too_large_total", 1)?;
    assert_counter(&b_metrics, "node_pull_too_large_total", 1)?;
    assert_counter(&b_metrics, "serve_stream_node_fault_total", 0)?;

    shutdown([task_a, task_b], [&retry_ep, &leaf_ep, &ep_b, &ep_a]).await?;
    Ok(())
}

/// What a leaf's bounded pull through B's fused window path left behind, for the
/// held-bytes cap tests.
struct HeldCapRun {
    /// The leaf's decoded span, or the error it saw.
    leaf: Result<Vec<u8>>,
    /// B's metrics.
    b_metrics: Arc<Metrics>,
    /// B's upstream voucher watermarks.
    upstream: Vec<ProgressEntry>,
}

/// Run one leaf pull of `[byte_offset, +byte_len)` for `payload` through a B whose
/// cap on the bytes it holds for one blob is `cap`, then shut every node down.
async fn ranged_pull_under_cap(
    payload: &[u8],
    cap: u64,
    byte_offset: u64,
    byte_len: u64,
) -> Result<HeldCapRun> {
    let hash = support::register_payload(payload);
    let ab_pool_id = B256::repeat_byte(0xC7);
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let (a_id, a_addr, _, ep_a, task_a) =
        spawn_node_a(payload, ab_pool_id, b_buyer.address()).await?;

    let leaf_eth = Arc::new(PrivateKeySigner::random());
    let leaf_pool_id = B256::repeat_byte(0x7C);
    let (handler_b, b_target, ep_b, recorded, _cache_b, b_metrics, _local_rep, b_operator) =
        build_node_b(
            a_id,
            a_addr,
            hash,
            ab_pool_id,
            &b_buyer,
            leaf_pool_id,
            leaf_eth.address(),
            U256::from(DEPOSIT_MICRO_USDC),
            cap,
        )
        .await?;
    let task_b = spawn_server(ep_b.clone(), handler_b);

    let leaf_sk = fresh_key();
    let leaf_node_id = B256::from(*leaf_sk.public().as_bytes());
    let (leaf_ep, _) = local_endpoint(leaf_sk, vec![]).await?;
    let leaf = leaf_ranged_paid_pull(
        &leaf_ep,
        b_target,
        leaf_node_id,
        &leaf_eth,
        b_operator,
        leaf_pool_id,
        hash,
        byte_offset,
        byte_len,
        RATE,
    )
    .await;

    shutdown([task_a, task_b], [&leaf_ep, &ep_b, &ep_a]).await?;
    let upstream = progress_log(&recorded)?;
    Ok(HeldCapRun {
        leaf,
        b_metrics,
        upstream,
    })
}

/// B's cap bounds the bytes it holds for a blob, not the offsets it serves: a
/// range that starts past the cap's offset is pulled through and served while
/// the bytes B holds stay within the cap. This is the testnet shape of a 30 GB
/// blob read past 16 GiB on a node with a 16 GiB cap.
#[tokio::test(flavor = "multi_thread")]
async fn window_pull_through_past_the_cap_offset_is_served_while_held_bytes_fit() -> Result<()> {
    let payload: Vec<u8> = (0..256 * 1024usize)
        .map(|i| u8::try_from(i % 251).unwrap_or(0))
        .collect();
    let cap = 64 * 1024;
    let (offset, len) = (128 * 1024u64, 32 * 1024u64);
    let run = ranged_pull_under_cap(&payload, cap, offset, len).await?;
    let got = run
        .leaf
        .map_err(|e| anyhow::anyhow!("a range within the held-bytes cap must be served: {e:#}"))?;
    let want = payload
        .get(usize::try_from(offset)?..usize::try_from(offset + len)?)
        .ok_or_else(|| anyhow::anyhow!("range out of bounds"))?;
    anyhow::ensure!(
        got.as_slice() == want,
        "the range must be served byte-exact"
    );
    assert_counter(
        &run.b_metrics,
        "serve_stream_rejected_blob_too_large_total",
        0,
    )?;
    assert_counter(&run.b_metrics, "node_pull_too_large_total", 0)?;
    assert_counter(&run.b_metrics, "serve_stream_node_fault_total", 0)?;
    Ok(())
}

/// A range with more missing bytes than B's cap is served up to the cap, and
/// then B stops the stream with a mid-stream `Declined`: a clean refusal the
/// requester fails over on, counted on the size-cap reason and never as a
/// node fault. B pays its upstream for no more than the cap's worth.
#[tokio::test(flavor = "multi_thread")]
async fn window_pull_through_over_the_held_cap_ends_declined_without_a_node_fault() -> Result<()> {
    let payload = vec![0xC2u8; 256 * 1024];
    let cap = 64 * 1024;
    let run = ranged_pull_under_cap(&payload, cap, 32 * 1024, 128 * 1024).await?;
    let err = match &run.leaf {
        Ok(got) => anyhow::bail!(
            "a range over the held-bytes cap cannot complete, got {} bytes",
            got.len()
        ),
        Err(e) => format!("{e:#}"),
    };
    anyhow::ensure!(
        err.contains("leaf saw stream error: Declined"),
        "B must commit, then end the stream with a Declined refusal, got: {err}"
    );
    assert_counter(
        &run.b_metrics,
        "serve_stream_midstream_blob_too_large_total",
        1,
    )?;
    assert_counter(
        &run.b_metrics,
        "serve_stream_rejected_blob_too_large_total",
        0,
    )?;
    assert_counter(&run.b_metrics, "serve_stream_node_fault_total", 0)?;
    support::assert_inbound_failures_attributed(&run.b_metrics, 1).await?;
    let aborts = counter_value(&run.b_metrics, "node_pull_too_large_total")?;
    anyhow::ensure!(aborts >= 1, "the cap must end the pull, counted {aborts}");
    let bound_wire = support::bao_wire_len(u64::try_from(payload.len())?, 32 * 1024, cap);
    anyhow::ensure!(
        run.upstream
            .iter()
            .all(|(_, bytes, _)| *bytes <= U256::from(bound_wire)),
        "B's upstream spend must stay within the cap's wire ({bound_wire}): {:?}",
        run.upstream
    );
    Ok(())
}

/// A B that already holds its cap's worth of a blob refuses a request for a
/// byte it lacks `Declined` before it commits: its own store says the pull
/// could not land, so it opens no upstream stream and pays nothing.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::too_many_lines)] // multi-node fixture setup, like its siblings above
async fn window_pull_through_with_the_cap_already_held_is_refused_before_commit() -> Result<()> {
    let payload: Vec<u8> = (0..256 * 1024usize)
        .map(|i| u8::try_from(i % 251).unwrap_or(0))
        .collect();
    let hash = support::register_payload(&payload);
    let cap = 64 * 1024u64;
    let ab_pool_id = B256::repeat_byte(0xC8);
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let (a_id, a_addr, _, ep_a, task_a, a_metrics) =
        spawn_node_a_metered(&payload, ab_pool_id, b_buyer.address()).await?;
    let first_eth = Arc::new(PrivateKeySigner::random());
    let first_pool = B256::repeat_byte(0x7D);
    let second_eth = Arc::new(PrivateKeySigner::random());
    let second_pool = B256::repeat_byte(0x7E);
    let (handler_b, b_target, ep_b, recorded, _cache_b, b_metrics, _local_rep, b_operator) =
        build_node_b_with_leaves(
            a_id,
            a_addr,
            hash,
            ab_pool_id,
            &b_buyer,
            &[
                (
                    first_pool,
                    first_eth.address(),
                    first_eth.address(),
                    U256::from(DEPOSIT_MICRO_USDC),
                ),
                (
                    second_pool,
                    second_eth.address(),
                    second_eth.address(),
                    U256::from(DEPOSIT_MICRO_USDC),
                ),
            ],
            cap,
            64,
            DEFAULT_TEST_PULL_DEADLINES,
        )
        .await?;
    let task_b = spawn_server(ep_b.clone(), handler_b);

    // The first leaf fills B with exactly the cap's worth.
    let first_sk = fresh_key();
    let first_id = B256::from(*first_sk.public().as_bytes());
    let (first_ep, _) = local_endpoint(first_sk, vec![]).await?;
    let got = leaf_ranged_paid_pull(
        &first_ep,
        b_target.clone(),
        first_id,
        &first_eth,
        b_operator,
        first_pool,
        hash,
        0,
        cap,
        RATE,
    )
    .await?;
    anyhow::ensure!(
        got.as_slice() == payload.get(..usize::try_from(cap)?).unwrap_or_default(),
        "the first range fits the cap and is served"
    );
    let a_streams = counter_value(&a_metrics, "serve_cache_hit_total")?;
    let paid_before = progress_log(&recorded)?.len();
    // Both baselines must have moved, or the equalities below hold vacuously.
    anyhow::ensure!(a_streams > 0, "the first range must reach A");
    anyhow::ensure!(paid_before > 0, "B must pay A for the first range");

    // The second asks for bytes past them: B's held bytes leave no room.
    let second_sk = fresh_key();
    let second_id = B256::from(*second_sk.public().as_bytes());
    let (second_ep, _) = local_endpoint(second_sk, vec![]).await?;
    let refused = leaf_ranged_paid_pull(
        &second_ep,
        b_target,
        second_id,
        &second_eth,
        b_operator,
        second_pool,
        hash,
        128 * 1024,
        16 * 1024,
        RATE,
    )
    .await;
    let err = match refused {
        Ok(got) => anyhow::bail!("a full cap must refuse, got {} bytes", got.len()),
        Err(e) => format!("{e:#}"),
    };
    anyhow::ensure!(
        err.contains("delivery refused: Some(Declined)"),
        "the leaf must read a signed Declined refusal, got: {err}"
    );
    assert_counter(&b_metrics, "serve_stream_rejected_blob_too_large_total", 1)?;
    assert_counter(&b_metrics, "serve_stream_node_fault_total", 0)?;
    anyhow::ensure!(
        counter_value(&a_metrics, "serve_cache_hit_total")? == a_streams,
        "B must refuse before it opens another upstream stream"
    );
    anyhow::ensure!(
        progress_log(&recorded)?.len() == paid_before,
        "B must pay the upstream nothing for the refused range"
    );

    shutdown([task_a, task_b], [&second_ep, &first_ep, &ep_b, &ep_a]).await?;
    Ok(())
}

/// B has no gate on a request's end, so a blob that fits B's cap is served
/// even when the request's `byte_len` runs far past both. A blob of exactly the
/// cap's size fits, so the boundary is served too (#2256).
#[tokio::test(flavor = "multi_thread")]
async fn window_pull_through_over_long_range_on_a_blob_within_the_cap_is_served() -> Result<()> {
    let payload: Vec<u8> = (0..128 * 1024usize)
        .map(|i| u8::try_from(i % 251).unwrap_or(0))
        .collect();
    let total = u64::try_from(payload.len())?;
    let offset = 16 * 1024u64;
    let run = ranged_pull_under_cap(&payload, total, offset, total * 8).await?;
    let got = run
        .leaf
        .map_err(|e| anyhow::anyhow!("a blob within the cap must be served: {e:#}"))?;
    let want = payload
        .get(usize::try_from(offset)?..)
        .ok_or_else(|| anyhow::anyhow!("offset out of bounds"))?;
    anyhow::ensure!(
        got.as_slice() == want,
        "the over-long range must clamp to the blob's end, byte-exact"
    );
    assert_counter(
        &run.b_metrics,
        "serve_stream_rejected_blob_too_large_total",
        0,
    )?;
    Ok(())
}

/// Two concurrent misses to ONE provider must both be delivered — the contract
/// `stream_fetch_shared` documents, and which both node pull paths broke by building a
/// fresh `PoolLedger` per pull (#1145 review).
///
/// Nothing exotic is staged here. Node B misses two DIFFERENT blobs at once and both rank
/// the same provider first, which is what an ordinary node on a tens-of-nodes network does
/// all day: the cache engine coalesces fills BY HASH, so distinct hashes run
/// concurrent pull legs, and both take the pool-REUSE fast path and read
/// the same lane `prior_amount`.
///
/// With a ledger each, both pulls sign from that same `prior_amount`, so their cumulative
/// amounts collide. Node A — the real `ClientHandler`, enforcing real cumulative
/// monotonicity — accepts the first and rejects the second `AmountRegression`, so one of
/// these two fetches comes back empty. An empty fetch is bad on its own; what makes it a
/// money bug is that `AmountRegression` is TERMINAL once the bounded watermark-resume
/// attempts are spent — it wedges the lane (the row is kept for the reclaim sweep, but
/// the provider is suppressed and the loser's ledger desyncs) — so a collision the shared
/// ledger prevents would otherwise strand the deposit. Hence the assertion beyond "both
/// blobs arrived": the recorded cumulative carries EVERY voucher of both pulls on one
/// monotonic sequence.
///
/// The client sends vouchers optimistically and each pull persists the shared ledger's
/// SETTLE-HIGH watermark (#1484), so both `record_progress` calls report the fully advanced
/// cumulative rather than two disjoint sub-watermarks: the evidence of sharing is that the
/// recorded cumulative wire bytes reach both pulls' combined total, which two separate
/// ledgers — each capped at one pull's wire bytes — could never reach.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::expect_used, clippy::too_many_lines)]
async fn two_concurrent_pulls_to_one_provider_share_the_lane_ledger() -> Result<()> {
    let payload = vec![0xC1u8; PAYLOAD_LEN];
    let hash = support::register_payload(&payload);
    // A second blob of the SAME length, so both pulls answer one `total_bytes`.
    let payload2 = vec![0xC2u8; PAYLOAD_LEN];
    let hash2 = support::register_payload(&payload2);
    anyhow::ensure!(hash != hash2, "the two fixtures must be distinct blobs");
    let total_bytes = u64::try_from(PAYLOAD_LEN).unwrap_or(u64::MAX);

    // --- Node A: holds both blobs, serves the REAL client handler (so vouchers are
    //     validated for real — a regressing cumulative is genuinely rejected, not
    //     simulated).
    let (cache_a, _tmp_a) = cache_with_blobs(&[payload.as_slice(), payload2.as_slice()]).await?;
    let a_sk = fresh_key();
    let a_id = a_sk.public();
    let a_eth = Arc::new(PrivateKeySigner::random());
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let pool_id = B256::repeat_byte(0xC7);
    let store_a = Arc::new(MemoryPoolStateStore::new());
    store_a.record(&LaneState::hydrate(
        pool_id,
        b_buyer.address(),
        a_eth.address(),
        U256::from(DEPOSIT_MICRO_USDC),
        u64::MAX,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    ))?;
    let metrics_a = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics_a);
    let domains = HandlerDomains {
        stream_dom: stream_domain(),
        voucher: voucher_dom(),
        binding: binding_dom(),
    };
    let handler_a = build_handler_full(
        a_id,
        &a_eth,
        &metrics_a,
        limiter,
        cache_a,
        store_a as Arc<dyn PoolStateStore>,
        RATE,
        &domains,
        16,
    )?;
    let (ep_a, addr_a) = local_endpoint(a_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let task_a = spawn_a_server(ep_a.clone(), handler_a);

    // --- Node B: one origin, both hashes discoverable on A.
    let b_sk = fresh_key();
    let b_id = b_sk.public();
    let (ep_b, _addr_b) = local_endpoint(b_sk, vec![]).await?;
    learn_addr(&ep_b, EndpointAddr::new(a_id).with_ip_addr(addr_a)).await?;

    let local_rep = Arc::new(LocalReputation::new(LocalReputationConfig::default())?);
    let b_metrics = Arc::new(Metrics::new());
    let a_dht = DhtNodeId::from_bytes(*a_id.as_bytes());
    let providers = vec![a_dht];

    let recorded: Arc<Mutex<Vec<ProgressEntry>>> = Arc::new(Mutex::new(Vec::new()));
    let buyer = Arc::new(StubOpener {
        pool_id,
        deposit: U256::from(DEPOSIT_MICRO_USDC),
        signer: Arc::clone(&b_buyer),
        voucher_domain: voucher_dom(),
        recorded: Arc::clone(&recorded),
    }) as Arc<dyn PoolOpener>;

    let (engine, _engine_tmp) = throwaway_engine().await?;
    let origin = NodeOrigin::new();
    origin.provision(NodeOriginDeps {
        endpoint: ep_b.clone(),
        connections: decdn_client::Connections::with_options(
            ep_b.clone(),
            decdn_protocol::ALPN_CLIENT,
            Some(tokio::runtime::Handle::current()),
            None,
        ),
        dht_connections: decdn_client::Connections::with_options(
            ep_b.clone(),
            decdn_protocol::ALPN_DHT,
            Some(tokio::runtime::Handle::current()),
            None,
        ),
        routing_table: Arc::new(Mutex::new(RoutingTable::new(DhtNodeId::from_bytes(
            *b_id.as_bytes(),
        )))),
        record_store: empty_record_store(),
        participating_set: Arc::new(ConfigParticipatingSet::empty()) as Arc<dyn ParticipatingSet>,
        attestations: test_support::self_signing(),
        origin_directory: Arc::new(StaticOriginDirectory::new(HashMap::from([
            (U256::ZERO, providers.clone()),
            (U256::ZERO, providers),
        ]))) as Arc<dyn OriginDirectory>,
        buyer,
        buyer_pool: buyer_pool(),
        self_id: DhtNodeId::from_bytes(*b_id.as_bytes()),
        stream_domain: stream_domain(),
        bind_domain: binding_dom(),
        local_rep: Arc::clone(&local_rep),
        negative_cache: NegativeCandidateCache::new(),
        candidate_cache: CandidateCache::new(),
        metrics: Arc::clone(&b_metrics),
        registry_regions: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
        config: NodeOriginConfig {
            open_fanout: 5,
            // Generous by intent, like [`DEFAULT_TEST_PULL_DEADLINES`]: a loaded
            // runner must not end a pull this fixture is not measuring.
            pull_timeout: DEFAULT_TEST_PULL_DEADLINES.0,
            stall_window: DEFAULT_TEST_PULL_DEADLINES.1,
            min_throughput_bps: 0,
            max_blob_size_bytes: 0,
            max_rate_per_mb: 0,
            // Short, so a post-recovery settle wait cannot dominate a test's wall
            // clock. The fixtures accept the re-open immediately, so the window is
            // only ever spent when a test deliberately withholds settlement.
            upstream_pool_refresh: Duration::from_millis(50),
            lookup: decdn_node::dht::LookupConfig::default(),
            serve_economics: std::sync::Arc::new(decdn_node::serve_economics::OffPolicy),
            operator_shares: decdn_node::fee_shares::OperatorShares::new(6000),
            frequency_estimator: None,
            sell_rate_base: 0,
            // A budget far larger than any test's buy cost, so these fixtures warm
            // freely and the ADR 041 gate never changes their behaviour.
            warming: std::sync::Arc::new(decdn_node::warming_allowance::WarmingAllowance::new(
                1_000_000_000,
                0,
            )),
        },
        ledgers: Arc::new(decdn_node::buyer_ledgers::BuyerLedgers::default()),
        wedged_providers: Arc::new(std::sync::Mutex::new(std::collections::HashMap::new())),
        engine: engine.clone(),
    });

    // The two misses race, exactly as two cache misses for different blobs do.
    // Bound the join so a hung pool-open leaves a clear verdict instead of the
    // opaque nextest `slow-timeout` kill (#1826). The bound is a diagnostic, not a
    // performance assertion: it sits far enough above the honest cost of two
    // pool opens under `cargo llvm-cov` contention that a slow-but-correct run
    // still passes, and far enough below this binary's `60s x 3` nextest cap that
    // the named verdict is what CI reports.
    let join_budget = Duration::from_mins(1);
    let (first, second) = tokio::time::timeout(join_budget, async {
        tokio::join!(
            Box::pin(pull(&origin, hash)),
            Box::pin(pull(&origin, hash2)),
        )
    })
    .await
    .map_err(|_| {
        anyhow::anyhow!(
            "concurrent ledger pulls hung past {join_budget:?} — likely \
             POOL_OPEN_CALLER_BUDGET={POOL_OPEN_CALLER_BUDGET:?} expiry under llvm-cov \
             contention, not AmountRegression; pending={} timeout={} stalled={} recorded={:?}",
            counter_value(&b_metrics, "node_pull_pool_open_pending_total").unwrap_or(0),
            counter_value(&b_metrics, "node_pull_timeout_total").unwrap_or(0),
            counter_value(&b_metrics, "node_pull_stalled_total").unwrap_or(0),
            recorded.lock().map_or_else(|_| Vec::new(), |v| v.clone())
        )
    })?;
    let first = first.map_err(|e| anyhow::anyhow!("first concurrent fetch failed: {e}"))?;
    anyhow::ensure!(
        matches!(&first, Pulled::Filled),
        "first concurrent pull returned {first:?} (expected Filled); AmountRegression \
         would wedge the lane and cap cumulative at one pull's wire bytes, while \
         POOL_OPEN_CALLER_BUDGET expiry increments node_pull_pool_open_pending_total and \
         surfaces NotFound — check pending={} timeout={} stalled={} recorded={:?}",
        counter_value(&b_metrics, "node_pull_pool_open_pending_total").unwrap_or(0),
        counter_value(&b_metrics, "node_pull_timeout_total").unwrap_or(0),
        counter_value(&b_metrics, "node_pull_stalled_total").unwrap_or(0),
        recorded.lock().map_or_else(|_| Vec::new(), |v| v.clone())
    );
    let got1 = support::fetch_blob(&engine, hash).await?;
    let second = second.map_err(|e| anyhow::anyhow!("second concurrent fetch failed: {e}"))?;
    anyhow::ensure!(
        matches!(&second, Pulled::Filled),
        "second concurrent pull returned {second:?} (expected Filled); AmountRegression \
         would wedge the lane and cap cumulative at one pull's wire bytes, while \
         POOL_OPEN_CALLER_BUDGET expiry increments node_pull_pool_open_pending_total and \
         surfaces NotFound — check pending={} timeout={} stalled={} recorded={:?}",
        counter_value(&b_metrics, "node_pull_pool_open_pending_total").unwrap_or(0),
        counter_value(&b_metrics, "node_pull_timeout_total").unwrap_or(0),
        counter_value(&b_metrics, "node_pull_stalled_total").unwrap_or(0),
        recorded.lock().map_or_else(|_| Vec::new(), |v| v.clone())
    );
    let got2 = support::fetch_blob(&engine, hash2).await?;
    anyhow::ensure!(got1.as_ref() == payload.as_slice(), "blob 1 bytes mismatch");
    anyhow::ensure!(
        got2.as_ref() == payload2.as_slice(),
        "blob 2 bytes mismatch"
    );

    // Both pulls draw from ONE shared pool ledger, so their cumulative
    // watermark is a single monotonic sequence covering the wire bytes of both
    // 1.5 MiB pulls. Both settlements persist the shared settle-high watermark,
    // so the sharing shows up as the recorded cumulative reaching the COMBINED
    // two-pull wire total. Two separate ledgers would each cap at one pull's wire
    // bytes and collide on the first voucher — which the empty-result checks above
    // already catch.
    let single_wire =
        decdn_cache::range_pull::bao_encoded_size(total_bytes, &bao_tree::ChunkRanges::all());
    let combined_wire = U256::from(single_wire).saturating_mul(U256::from(2u64));
    let entries = recorded.lock().expect("recorded lock").clone();
    anyhow::ensure!(
        entries.len() == 2,
        "expected one recorded settlement per pull, got {entries:?}"
    );
    let top = entries
        .iter()
        .map(|(_, bytes, ..)| *bytes)
        .max()
        .unwrap_or(U256::ZERO);
    anyhow::ensure!(
        top == combined_wire,
        "the shared ledger's cumulative must carry both pulls' wire bytes \
         ({combined_wire}); separate ledgers would each cap at one pull's {single_wire}: \
         {entries:?}"
    );

    shutdown([task_a], [&ep_a]).await?;
    Ok(())
}

/// ADR 001 §Candidate cache: "On a cache miss the requester checks the candidate cache first; if a
/// valid entry exists, it skips DHT lookup and goes straight to selection."
///
/// Observed where it is defined — at the WIRE. Asserting on
/// `decdn_candidate_cache_hits_total` alone would pass an implementation that increments
/// the counter and opens anyway; the counter is the report, the absent `discovery_open` is the
/// property.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::expect_used, clippy::too_many_lines)] // test setup; failures should panic loudly
async fn a_second_fetch_inside_the_ttl_skips_discovery_entirely() -> Result<()> {
    let spans = support::capture_spans();
    let payload = vec![0x5Cu8; PAYLOAD_LEN];
    let hash = support::register_payload(&payload);

    // --- Node A: holds the blob; serves the client protocol. ------
    let (cache_a, hash_a, _tmp_a) = cache_with_blob(&payload).await?;
    anyhow::ensure!(hash_a == hash, "fixture hash mismatch");
    let a_sk = fresh_key();
    let a_id = a_sk.public();
    let a_eth = Arc::new(PrivateKeySigner::random());
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let pool_id = B256::repeat_byte(0x5C);
    let store_a = Arc::new(MemoryPoolStateStore::new());
    store_a.record(&LaneState::hydrate(
        pool_id,
        b_buyer.address(),
        a_eth.address(),
        U256::from(DEPOSIT_MICRO_USDC),
        u64::MAX,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    ))?;
    let metrics_a = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics_a);
    let domains = HandlerDomains {
        stream_dom: stream_domain(),
        voucher: voucher_dom(),
        binding: binding_dom(),
    };
    let handler_a = build_handler_full(
        a_id,
        &a_eth,
        &metrics_a,
        limiter,
        cache_a,
        store_a as Arc<dyn PoolStateStore>,
        RATE,
        &domains,
        16,
    )?;
    let (ep_a, addr_a) = local_endpoint(a_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let task_a = spawn_a_server(ep_a.clone(), handler_a);

    // --- Node B: dial-only endpoint hosting the NodeOrigin. -------------------
    let b_sk = fresh_key();
    let b_id = b_sk.public();
    let (ep_b, _addr_b) = local_endpoint(b_sk, vec![]).await?;
    learn_addr(&ep_b, EndpointAddr::new(a_id).with_ip_addr(addr_a)).await?;
    // The priming dial opens no stream, so it sends no discovery open.

    let local_rep = Arc::new(LocalReputation::new(LocalReputationConfig::default())?);
    let b_metrics = Arc::new(Metrics::new());
    let providers = vec![DhtNodeId::from_bytes(*a_id.as_bytes())];
    let (origin, engine, _recorded, _engine_tmp) = provisioned_origin(
        &ep_b,
        DhtNodeId::from_bytes(*b_id.as_bytes()),
        hash,
        pool_id,
        &b_buyer,
        &local_rep,
        &b_metrics,
        providers,
    )
    .await;

    let first = pull(&origin, hash)
        .await
        .map_err(|e| anyhow::anyhow!("first fetch: {e}"))?;
    anyhow::ensure!(
        matches!(first, Pulled::Filled)
            && support::fetch_blob(&engine, hash).await?.as_ref() == payload.as_slice(),
        "first fetch must deliver the blob"
    );
    anyhow::ensure!(
        opens(&spans, Some(a_id), Some(hash)) == 1,
        "first fetch must open"
    );
    assert_counter(&b_metrics, "candidate_cache_misses_total", 1)?;

    let second = pull(&origin, hash)
        .await
        .map_err(|e| anyhow::anyhow!("second fetch: {e}"))?;
    anyhow::ensure!(
        matches!(second, Pulled::Filled)
            && support::fetch_blob(&engine, hash).await?.as_ref() == payload.as_slice(),
        "second fetch must deliver the blob"
    );
    anyhow::ensure!(
        opens(&spans, Some(a_id), Some(hash)) == 1,
        "the second fetch re-opened — the candidate cache saved nothing, which is the entire \
         point of ADR 001 §Candidate cache"
    );
    assert_counter(&b_metrics, "candidate_cache_hits_total", 1)?;
    assert_counter(&b_metrics, "candidate_cache_misses_total", 1)?;
    // The cache hit sends no open, so it opens no collection window.
    assert_counter(&b_metrics, "open_collection_latency_seconds_count", 1)?;
    // ONE orchestration per fetch, however many candidate lists it walks.
    assert_counter(&b_metrics, "node_pull_attempts_total", 2)?;

    shutdown([task_a], [&ep_b, &ep_a]).await?;
    Ok(())
}

/// The TTL is not decorative. Past it the entry is gone and the fetch pays for a fresh
/// lookup + open — which is what bounds how stale a served candidate can be. Uses an
/// injected 300ms TTL via `build_origin_with_discovery_caches`: the real 30s is anchored on
/// `Instant`, so `tokio::time` cannot skip it.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::expect_used, clippy::too_many_lines)] // test setup; failures should panic loudly
async fn a_fetch_past_the_ttl_opens_again() -> Result<()> {
    let spans = support::capture_spans();
    let payload = vec![0x7Eu8; PAYLOAD_LEN];
    let hash = support::register_payload(&payload);

    // --- Node A: holds the blob; serves the client protocol. ------
    let (cache_a, hash_a, _tmp_a) = cache_with_blob(&payload).await?;
    anyhow::ensure!(hash_a == hash, "fixture hash mismatch");
    let a_sk = fresh_key();
    let a_id = a_sk.public();
    let a_eth = Arc::new(PrivateKeySigner::random());
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let pool_id = B256::repeat_byte(0x7E);
    let store_a = Arc::new(MemoryPoolStateStore::new());
    store_a.record(&LaneState::hydrate(
        pool_id,
        b_buyer.address(),
        a_eth.address(),
        U256::from(DEPOSIT_MICRO_USDC),
        u64::MAX,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    ))?;
    let metrics_a = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics_a);
    let domains = HandlerDomains {
        stream_dom: stream_domain(),
        voucher: voucher_dom(),
        binding: binding_dom(),
    };
    let handler_a = build_handler_full(
        a_id,
        &a_eth,
        &metrics_a,
        limiter,
        cache_a,
        store_a as Arc<dyn PoolStateStore>,
        RATE,
        &domains,
        16,
    )?;
    let (ep_a, addr_a) = local_endpoint(a_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let task_a = spawn_a_server(ep_a.clone(), handler_a);

    // --- Node B: dial-only endpoint hosting the NodeOrigin. -------------------
    let b_sk = fresh_key();
    let b_id = b_sk.public();
    let (ep_b, _addr_b) = local_endpoint(b_sk, vec![]).await?;
    learn_addr(&ep_b, EndpointAddr::new(a_id).with_ip_addr(addr_a)).await?;
    // The priming dial opens no stream, so it sends no discovery open.

    let local_rep = Arc::new(LocalReputation::new(LocalReputationConfig::default())?);
    let b_metrics = Arc::new(Metrics::new());
    let providers = vec![DhtNodeId::from_bytes(*a_id.as_bytes())];
    let b_buyer2 = Arc::clone(&b_buyer);
    let buyer = Arc::new(StubOpener {
        pool_id,
        deposit: U256::from(DEPOSIT_MICRO_USDC),
        signer: b_buyer2,
        voucher_domain: voucher_dom(),
        recorded: Arc::new(Mutex::new(Vec::new())),
    }) as Arc<dyn PoolOpener>;
    // A 300ms positive-cache TTL: short enough that a real sleep past it is not a
    // test-suite hazard, unlike the production 30s (anchored on `Instant`, so
    // `tokio::time::pause` cannot fast-forward it).
    let (origin, engine, _engine_tmp) = build_origin_with_discovery_caches(
        &ep_b,
        DhtNodeId::from_bytes(*b_id.as_bytes()),
        hash,
        buyer,
        &local_rep,
        &b_metrics,
        providers,
        Duration::from_secs(20),
        Duration::from_secs(20),
        0,
        NegativeCandidateCache::new(),
        CandidateCache::with_capacity_and_ttl(16, Duration::from_millis(300)),
        // Hash-only pull leg — directory keyed under `NO_NAMESPACE`.
        U256::ZERO,
    )
    .await;

    let first = pull(&origin, hash)
        .await
        .map_err(|e| anyhow::anyhow!("first fetch: {e}"))?;
    anyhow::ensure!(
        matches!(first, Pulled::Filled)
            && support::fetch_blob(&engine, hash).await?.as_ref() == payload.as_slice(),
        "first fetch must deliver the blob"
    );
    anyhow::ensure!(
        opens(&spans, Some(a_id), Some(hash)) == 1,
        "first fetch must open"
    );

    // Sleep well past the 300ms TTL — generous margin, as the negative-cache
    // TTL-inversion tests use.
    tokio::time::sleep(Duration::from_millis(900)).await;

    let second = pull(&origin, hash)
        .await
        .map_err(|e| anyhow::anyhow!("second fetch: {e}"))?;
    anyhow::ensure!(
        matches!(second, Pulled::Filled)
            && support::fetch_blob(&engine, hash).await?.as_ref() == payload.as_slice(),
        "second fetch must deliver the blob"
    );
    anyhow::ensure!(
        opens(&spans, Some(a_id), Some(hash)) == 2,
        "a fetch past the TTL must open again — the entry is gone, got {} opens",
        opens(&spans, Some(a_id), Some(hash))
    );
    assert_counter(&b_metrics, "candidate_cache_misses_total", 2)?;
    assert_counter(&b_metrics, "candidate_cache_hits_total", 0)?;

    shutdown([task_a], [&ep_b, &ep_a]).await?;
    Ok(())
}

/// A cache hit whose (fewer-than-budget) cached candidates ALL fail must still fall through
/// to the cold path WITHIN THE SAME fetch, and that fetch must still meter
/// `node_pull_attempt()` exactly once (#1165 review).
///
/// A cache with FEWER than [`decdn_node::selection::MAX_PROVIDER_ATTEMPTS`] candidates, all
/// of which fail, leaves `budget` positive, so the fetch falls through to a fresh discovery —
/// the only path that exercises the pull leg open's `if !attempt_metered` skip. If that guard
/// regressed to always firing, this exact fetch would double-count `node_pull_attempts_total`.
///
/// Provider N refuses every pull but answers discovery honestly, so it is cached after fetch #1
/// yet fails again on fetch #2's cached-phase attempt. Provider H is a real, healthy upstream
/// that is *unreachable* (no bound endpoint at all, mirroring
/// `node_origin_open_unreachable_is_scored`'s "dialing it fails fast") during fetch #1 — so it
/// is never opened, never becomes a cached candidate, and is never negative-cached — then comes
/// online between the two fetches. H quotes rate 1 and N [`RANK_LAST_RATE`], so H always
/// ranks ahead of N once both are opened fresh, guaranteeing fetch #2's cold path tries H
/// first and delivers without retrying N.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::expect_used, clippy::too_many_lines)] // test setup; failures should panic loudly
async fn a_partial_cached_budget_falls_through_to_the_cold_path_and_meters_once() -> Result<()> {
    let spans = support::capture_spans();
    let payload = vec![0x1Bu8; 4096];
    let hash = support::register_payload(&payload);
    let total_bytes = u64::try_from(payload.len()).unwrap_or(u64::MAX);

    // --- Provider N: reachable, honest at discovery, refuses the pull with
    //     `Declined`. As in the shared-budget test, B's negative cache runs a
    //     zero cache-wide TTL, so N stays a cached candidate. ---------------------
    let streams_n = Arc::new(AtomicUsize::new(0));
    let n_sk = fresh_key();
    let n_id = n_sk.public();
    let n_eth = Arc::new(PrivateKeySigner::random());
    let (ep_n, addr_n) = local_endpoint(n_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let task_n = spawn_a_refusing_server_with_counters(
        ep_n.clone(),
        Arc::clone(&n_eth),
        stream_domain(),
        total_bytes,
        RANK_LAST_RATE,
        StreamError::Declined,
        Arc::clone(&streams_n),
    );

    // --- Provider H: identity only for now — NO endpoint bound yet, so it is
    //     undiscoverable (dialing it fails fast, like a fresh identity with no
    //     server) until it comes online after fetch #1. ------------------------
    let h_sk = fresh_key();
    let h_id = h_sk.public();
    let h_eth = Arc::new(PrivateKeySigner::random());

    // --- Node B: dial-only endpoint hosting the NodeOrigin. -------------------
    let b_sk = fresh_key();
    let b_id = b_sk.public();
    let (ep_b, _addr_b) = local_endpoint(b_sk, vec![]).await?;

    // Prime ep_b's address book for N only — H has no address to learn yet. The
    // priming dial opens no stream.
    learn_addr(&ep_b, EndpointAddr::new(n_id).with_ip_addr(addr_n)).await?;

    let local_rep = Arc::new(LocalReputation::new(LocalReputationConfig::default())?);
    let b_metrics = Arc::new(Metrics::new());
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let pool_id = B256::repeat_byte(0x1B);

    let n_dht = DhtNodeId::from_bytes(*n_id.as_bytes());
    let h_dht = DhtNodeId::from_bytes(*h_id.as_bytes());

    let buyer = Arc::new(StubOpener {
        pool_id,
        deposit: U256::from(DEPOSIT_MICRO_USDC),
        signer: Arc::clone(&b_buyer),
        voucher_domain: voucher_dom(),
        recorded: Arc::new(Mutex::new(Vec::new())),
    }) as Arc<dyn PoolOpener>;

    let (origin, engine, _engine_tmp) = build_origin_with_negative_cache(
        &ep_b,
        DhtNodeId::from_bytes(*b_id.as_bytes()),
        hash,
        buyer,
        &local_rep,
        &b_metrics,
        vec![n_dht, h_dht],
        Duration::from_secs(20),
        Duration::from_secs(20),
        0,
        NegativeCandidateCache::with_capacity_and_ttl(64, Duration::ZERO),
    )
    .await;

    // Fetch #1: cold path (cache empty). H is undiscoverable, so only N is
    // opened and cached — a SINGLE cached candidate, fewer than
    // `MAX_PROVIDER_ATTEMPTS`. N refuses, so the fetch is a clean miss.
    let first = pull(&origin, hash)
        .await
        .map_err(|e| anyhow::anyhow!("first fetch: {e}"))?;
    anyhow::ensure!(
        matches!(first, Pulled::Missed),
        "H is unreachable and N refuses; the first fetch must miss"
    );
    anyhow::ensure!(
        opens(&spans, Some(n_id), Some(hash)) >= 1,
        "expected N opened, got {}",
        opens(&spans, Some(n_id), Some(hash))
    );
    assert_counter(&b_metrics, "candidate_cache_misses_total", 1)?;
    anyhow::ensure!(
        counter_value(&b_metrics, "node_pull_refused_total")? >= 1,
        "N's refusal must be metered"
    );
    // H's failed opens score Unreachable; N's refusal proves it reachable and
    // scores nothing.
    anyhow::ensure!(
        counter_value(&b_metrics, "node_pull_unreachable_total")? >= 1,
        "H's failed open must score unreachable"
    );
    assert_counter(&b_metrics, "node_pull_attempts_total", 1)?;
    let unreachable_after_first = counter_value(&b_metrics, "node_pull_unreachable_total")?;

    // --- Bring H online between the two fetches: a real, healthy upstream
    //     holding the blob, quoting a far cheaper rate so it always outranks N
    //     once both are opened fresh. -------------------------------------------
    let (cache_h, hash_h, _tmp_h) = cache_with_blob(&payload).await?;
    anyhow::ensure!(hash_h == hash, "fixture hash mismatch");
    let store_h = Arc::new(MemoryPoolStateStore::new());
    store_h.record(&LaneState::hydrate(
        pool_id,
        b_buyer.address(),
        h_eth.address(),
        U256::from(DEPOSIT_MICRO_USDC),
        u64::MAX,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    ))?;
    let metrics_h_side = Arc::new(Metrics::new());
    let limiter_h = permissive_limiter(&metrics_h_side);
    let domains = HandlerDomains {
        stream_dom: stream_domain(),
        voucher: voucher_dom(),
        binding: binding_dom(),
    };
    let h_rate = 1u64;
    let handler_h = build_handler_full(
        h_id,
        &h_eth,
        &metrics_h_side,
        limiter_h,
        cache_h,
        store_h as Arc<dyn PoolStateStore>,
        h_rate,
        &domains,
        16,
    )?;
    let (ep_h, addr_h) = local_endpoint(h_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let task_h = spawn_a_server(ep_h.clone(), handler_h);

    // Prime ep_b's address book for H now that it is listening.
    learn_addr(&ep_b, EndpointAddr::new(h_id).with_ip_addr(addr_h)).await?;
    // Fetch #1's open to H went out and failed; count only fetch #2's.
    let h_opens_before = opens(&spans, Some(h_id), Some(hash));

    // Fetch #2: cache hit on N alone. The cached phase spends 1 of the 3-attempt
    // budget on N (refused again), leaving budget > 0, so the fetch falls
    // through — WITHIN THIS CALL — to a fresh lookup that discovers both N and
    // H. The first of them to answer leads the walk: N refuses once more on its
    // own discovery stream, or H delivers first. Either way H delivers.
    let second = pull(&origin, hash)
        .await
        .map_err(|e| anyhow::anyhow!("second fetch: {e}"))?;
    anyhow::ensure!(
        matches!(second, Pulled::Filled)
            && support::fetch_blob(&engine, hash).await?.as_ref() == payload.as_slice(),
        "the second fetch must deliver the blob via the cold fallthrough"
    );
    anyhow::ensure!(
        streams_n.load(Ordering::SeqCst) >= 1,
        "N must be asked again on fetch #2"
    );
    anyhow::ensure!(
        opens(&spans, Some(h_id), Some(hash)) > h_opens_before,
        "H must be opened by fetch #2's cold-path fallthrough"
    );
    assert_counter(&b_metrics, "candidate_cache_hits_total", 1)?;
    assert_counter(&b_metrics, "candidate_cache_misses_total", 1)?;
    // Still only fetch #1's unreachable H: N's refusals and H's successful
    // cold-path open and delivery add none.
    assert_counter(
        &b_metrics,
        "node_pull_unreachable_total",
        unreachable_after_first,
    )?;
    // THE property under test: one orchestration per fetch, however many
    // candidate lists it walks THIS TIME — 2, not 3. A regressed
    // `if !attempt_metered` guard that always fires would double-count fetch
    // #2's cold-path fallthrough and push this to 3.
    assert_counter(&b_metrics, "node_pull_attempts_total", 2)?;

    shutdown([task_n, task_h], [&ep_b, &ep_n, &ep_h]).await?;
    Ok(())
}

/// A cached entry can go stale INSIDE its own 30s. A pull-time refusal recorded a negative
/// for this (peer, hash) seconds ago, and the hit path must honour it — otherwise the
/// positive cache resurrects exactly the peers the last fetch just learned not to ask,
/// which is a positive cache that undoes the negative one.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::expect_used, clippy::too_many_lines)] // test setup; failures should panic loudly
async fn a_candidate_cache_hit_still_honours_the_negative_cache() -> Result<()> {
    let spans = support::capture_spans();
    let payload = vec![0x9Du8; PAYLOAD_LEN];
    let hash = support::register_payload(&payload);
    let total_bytes = u64::try_from(PAYLOAD_LEN).unwrap_or(u64::MAX);

    // --- Node N: refuses every pull with NotFound (honest, negative-cacheable),
    //     quoting rate 1 against A's `RANK_LAST_RATE` so it ranks #1 on the live
    //     cold open and is always tried first. ----------------------------------
    let n_sk = fresh_key();
    let n_id = n_sk.public();
    let n_eth = Arc::new(PrivateKeySigner::random());
    let (ep_n, addr_n) = local_endpoint(n_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let n_streams = Arc::new(AtomicUsize::new(0));
    let task_n = spawn_a_refusing_server_with_counters(
        ep_n.clone(),
        Arc::clone(&n_eth),
        stream_domain(),
        total_bytes,
        1,
        StreamError::NotFound,
        Arc::clone(&n_streams),
    );

    // --- Node A: holds the blob; serves the client protocol honestly. --------------
    let (cache_a, hash_a, _tmp_a) = cache_with_blob(&payload).await?;
    anyhow::ensure!(hash_a == hash, "fixture hash mismatch");
    let a_sk = fresh_key();
    let a_id = a_sk.public();
    let a_eth = Arc::new(PrivateKeySigner::random());
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let pool_id = B256::repeat_byte(0x9D);
    let store_a = Arc::new(MemoryPoolStateStore::new());
    store_a.record(&LaneState::hydrate(
        pool_id,
        b_buyer.address(),
        a_eth.address(),
        U256::from(DEPOSIT_MICRO_USDC),
        u64::MAX,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    ))?;
    let metrics_a = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics_a);
    let domains = HandlerDomains {
        stream_dom: stream_domain(),
        voucher: voucher_dom(),
        binding: binding_dom(),
    };
    let handler_a = build_handler_full(
        a_id,
        &a_eth,
        &metrics_a,
        limiter,
        cache_a,
        store_a as Arc<dyn PoolStateStore>,
        RANK_LAST_RATE,
        &domains,
        16,
    )?;
    let (ep_a, addr_a) = local_endpoint(a_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let task_a = spawn_a_server(ep_a.clone(), handler_a);

    // --- Node B: dial-only endpoint hosting the NodeOrigin. -------------------
    let b_sk = fresh_key();
    let b_id = b_sk.public();
    let (ep_b, _addr_b) = local_endpoint(b_sk, vec![]).await?;
    for (id, addr) in [(n_id, addr_n), (a_id, addr_a)] {
        learn_addr(&ep_b, EndpointAddr::new(id).with_ip_addr(addr)).await?;
    }
    // The priming dials open no stream, so they send no discovery open.

    let local_rep = Arc::new(LocalReputation::new(LocalReputationConfig::default())?);
    let b_metrics = Arc::new(Metrics::new());
    let n_dht = DhtNodeId::from_bytes(*n_id.as_bytes());
    let a_dht = DhtNodeId::from_bytes(*a_id.as_bytes());
    let buyer = Arc::new(StubOpener {
        pool_id,
        deposit: U256::from(DEPOSIT_MICRO_USDC),
        signer: Arc::clone(&b_buyer),
        voucher_domain: voucher_dom(),
        recorded: Arc::new(Mutex::new(Vec::new())),
    }) as Arc<dyn PoolOpener>;
    let (origin, engine, _engine_tmp) = build_origin_with_timeout(
        &ep_b,
        DhtNodeId::from_bytes(*b_id.as_bytes()),
        hash,
        buyer,
        &local_rep,
        &b_metrics,
        vec![n_dht, a_dht],
        Duration::from_secs(20),
        Duration::from_secs(20),
        0,
    )
    .await;

    // Fetch #1: cold path. N is tried first (cheaper rate), refuses NotFound
    // (negative-cached for `REFUSAL_SUPPRESSION_TTL`), and the loop falls
    // through to A, which delivers. Both are opened once and the ranked [N, A]
    // pair is cached at `open_and_rank`'s tail.
    let first = pull(&origin, hash)
        .await
        .map_err(|e| anyhow::anyhow!("first fetch: {e}"))?;
    anyhow::ensure!(
        matches!(first, Pulled::Filled)
            && support::fetch_blob(&engine, hash).await?.as_ref() == payload.as_slice(),
        "first fetch must deliver the blob from A"
    );
    anyhow::ensure!(
        opens(&spans, Some(n_id), Some(hash)) == 1,
        "N must be opened exactly once, got {}",
        opens(&spans, Some(n_id), Some(hash))
    );
    anyhow::ensure!(
        n_streams.load(Ordering::SeqCst) == 1,
        "N must be pulled exactly once, got {}",
        n_streams.load(Ordering::SeqCst)
    );
    assert_counter(&b_metrics, "node_pull_refused_total", 1)?;

    // Fetch #2: the candidate-cache hit walks the cached [N, A] pair, but N is
    // still negative-cached from its refusal seconds ago — `cached_candidates`
    // must filter it out, leaving only A. If it did not, N would be re-tried
    // and re-refuse: exactly the positive cache undoing the negative one.
    let second = pull(&origin, hash)
        .await
        .map_err(|e| anyhow::anyhow!("second fetch: {e}"))?;
    anyhow::ensure!(
        matches!(second, Pulled::Filled)
            && support::fetch_blob(&engine, hash).await?.as_ref() == payload.as_slice(),
        "second fetch must still deliver the blob from A"
    );
    anyhow::ensure!(
        opens(&spans, Some(n_id), Some(hash)) == 1,
        "the cache hit re-opened N — the negative cache must be honoured on a hit, got {}",
        opens(&spans, Some(n_id), Some(hash))
    );
    anyhow::ensure!(
        n_streams.load(Ordering::SeqCst) == 1,
        "the cache hit re-streamed N — the negative cache must be honoured on a hit, got {}",
        n_streams.load(Ordering::SeqCst)
    );
    assert_counter(&b_metrics, "node_pull_refused_total", 1)?;
    assert_counter(&b_metrics, "candidate_cache_hits_total", 1)?;
    assert_counter(&b_metrics, "candidate_cache_misses_total", 1)?;

    shutdown([task_n, task_a], [&ep_b, &ep_n, &ep_a]).await?;
    Ok(())
}

/// A cache entry whose EVERY provider is currently suppressed is a miss, not a hit —
/// `cached_candidates`' `candidates.is_empty() → None` branch (#1223 review).
///
/// The distinction is not cosmetic. A hit meters `candidate_cache_hits_total` and — when its
/// (empty) candidate walk "fails" — INVALIDATES the entry; a miss meters
/// `candidate_cache_misses_total` and leaves the entry alone. If the branch regressed to
/// `Some(vec![])`, every fetch inside a suppression window would count a hit that saved no
/// work (the dashboard lie) and throw away an entry whose providers may be perfectly good
/// once the suppression lapses (the behavioural one). The negative-cache-interaction test
/// above cannot see this: its entry keeps a second, unsuppressed provider, so the filtered
/// list is never empty.
///
/// Sole provider N refuses `Declined` (a blob withdrawn after its open), which is
/// durable, so fetch #1 negative-caches
/// the (peer, hash) for the full cache-wide TTL while the positive entry (written at
/// `open_and_rank`'s tail regardless) survives. Fetch #2 finds the entry, filters N out,
/// and must take the MISS path end to end: no hit metered, and no re-open or re-stream of
/// N at the wire (the cold path's own fanout filter drops the suppressed peer too — the two
/// chokepoints agreeing is the point).
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::expect_used, clippy::too_many_lines)] // test setup; failures should panic loudly
async fn an_entry_whose_every_provider_is_suppressed_is_a_miss_not_a_hit() -> Result<()> {
    let spans = support::capture_spans();
    let payload = vec![0x2Fu8; 4096];
    let hash = support::register_payload(&payload);
    let total_bytes = u64::try_from(payload.len()).unwrap_or(u64::MAX);

    // --- Node N: honest at discovery, refuses every pull `Declined`, which is
    //     durable, so the refusal suppresses this (peer, hash) for the FULL
    //     cache-wide TTL (5 min at defaults), comfortably covering fetch #2. ------
    let streams_n = Arc::new(AtomicUsize::new(0));
    let n_sk = fresh_key();
    let n_id = n_sk.public();
    let n_eth = Arc::new(PrivateKeySigner::random());
    let (ep_n, addr_n) = local_endpoint(n_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let task_n = spawn_a_refusing_server_with_counters(
        ep_n.clone(),
        Arc::clone(&n_eth),
        stream_domain(),
        total_bytes,
        RATE,
        StreamError::Declined,
        Arc::clone(&streams_n),
    );

    // --- Node B: dial-only endpoint hosting the NodeOrigin. -------------------
    let b_sk = fresh_key();
    let b_id = b_sk.public();
    let (ep_b, _addr_b) = local_endpoint(b_sk, vec![]).await?;
    learn_addr(&ep_b, EndpointAddr::new(n_id).with_ip_addr(addr_n)).await?;
    // The priming dial opens no stream, so it sends no discovery open.

    let local_rep = Arc::new(LocalReputation::new(LocalReputationConfig::default())?);
    let b_metrics = Arc::new(Metrics::new());
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let providers = vec![DhtNodeId::from_bytes(*n_id.as_bytes())];
    let buyer = Arc::new(StubOpener {
        pool_id: B256::repeat_byte(0x2F),
        deposit: U256::from(DEPOSIT_MICRO_USDC),
        signer: Arc::clone(&b_buyer),
        voucher_domain: voucher_dom(),
        recorded: Arc::new(Mutex::new(Vec::new())),
    }) as Arc<dyn PoolOpener>;
    let (origin, _engine, _engine_tmp) = build_origin_with_timeout(
        &ep_b,
        DhtNodeId::from_bytes(*b_id.as_bytes()),
        hash,
        buyer,
        &local_rep,
        &b_metrics,
        providers,
        Duration::from_secs(20),
        Duration::from_secs(20),
        0,
    )
    .await;

    // Fetch #1: cold path. N is opened, ranked, cached — and its refusal
    // negative-caches (N, hash) for the full TTL, stranding the fresh positive
    // entry with no usable provider.
    let first = pull(&origin, hash)
        .await
        .map_err(|e| anyhow::anyhow!("first fetch: {e}"))?;
    anyhow::ensure!(
        matches!(first, Pulled::Missed),
        "N refuses; the first fetch must miss"
    );
    anyhow::ensure!(
        opens(&spans, Some(n_id), Some(hash)) == 1,
        "expected N opened exactly once, got {}",
        opens(&spans, Some(n_id), Some(hash))
    );
    anyhow::ensure!(
        streams_n.load(Ordering::SeqCst) == 1,
        "expected N pulled-from exactly once, got {}",
        streams_n.load(Ordering::SeqCst)
    );
    assert_counter(&b_metrics, "candidate_cache_misses_total", 1)?;
    assert_counter(&b_metrics, "node_pull_refused_total", 1)?;

    // Fetch #2: the entry is found but N — its only provider — is filtered by the
    // negative cache, so `cached_candidates` must return None and the fetch must
    // take the MISS path: no hit metered, and the cold lookup's own fanout filter
    // drops the suppressed N before it can be re-opened or re-streamed.
    let second = pull(&origin, hash)
        .await
        .map_err(|e| anyhow::anyhow!("second fetch: {e}"))?;
    anyhow::ensure!(
        matches!(second, Pulled::Missed),
        "N is still suppressed; the second fetch must miss"
    );
    // THE property under test. A regressed `Some(vec![])` would meter this fetch
    // as a hit (1/1 instead of 0/2) — a "hit" that saved no network work — and
    // invalidate an entry the suppression, not the providers, made unusable.
    assert_counter(&b_metrics, "candidate_cache_hits_total", 0)?;
    assert_counter(&b_metrics, "candidate_cache_misses_total", 2)?;
    anyhow::ensure!(
        opens(&spans, Some(n_id), Some(hash)) == 1,
        "the suppressed N must not be re-opened by either phase of fetch #2, got {}",
        opens(&spans, Some(n_id), Some(hash))
    );
    // Fetch #2 reaches the cold open round, but the round sends no open, so it
    // opens no collection window.
    assert_counter(&b_metrics, "open_collection_latency_seconds_count", 1)?;
    anyhow::ensure!(
        streams_n.load(Ordering::SeqCst) == 1,
        "the suppressed N must not be re-streamed by fetch #2, got {}",
        streams_n.load(Ordering::SeqCst)
    );
    assert_counter(&b_metrics, "node_pull_refused_total", 1)?;
    // Both fetches found ≥1 provider at discovery, so both are orchestrations —
    // and neither counts as a no-providers miss (that would break the metrics' mutual
    // exclusivity).
    assert_counter(&b_metrics, "node_pull_attempts_total", 2)?;
    assert_counter(&b_metrics, "node_pull_no_providers_total", 0)?;

    shutdown([task_n], [&ep_b, &ep_n]).await?;
    Ok(())
}

/// A candidate-cache hit must honour the WEDGED-provider filter, not just the negative cache —
/// `cached_candidates`' `provider_is_wedged` branch (#1223 review).
///
/// `node_origin_a_wedged_provider_is_skipped_for_other_hashes` guards this filter at
/// `open_and_rank` (the cold chokepoint); this test guards it at the other chokepoint. The
/// negative-cache-interaction test above cannot: a wedge also negative-caches the SAME
/// (peer, hash) for 30s, so for the hash that wedged the lane the negative branch
/// short-circuits and the wedged branch is dead code to it. The hole needs a hash the
/// provider was cached for BEFORE its lane wedged on a different one — exactly what a
/// popular blob inside its 30s TTL looks like when some other pull discovers the dead
/// lane.
///
/// Provider A is cached for hash2 (fetch #1, where healthy H outranks it and delivers),
/// then wedges on a pull for hash1 (fetch #2: A rejects the closing voucher with
/// `AmountRegression` → `Cause::DeadLane` → provider-wide suppression for a fixed window).
/// (A, hash2) is never negative-cached, so when H goes offline and fetch #3 hits the hash2
/// entry, ONLY the wedged filter stands between A and a lane this node cannot pay on. The
/// wire-level assertion is A's stream counter: still exactly one open ever.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::expect_used, clippy::too_many_lines)] // test setup; failures should panic loudly
async fn a_candidate_cache_hit_still_honours_the_wedged_provider_filter() -> Result<()> {
    let spans = support::capture_spans();
    // Two distinct single-bao-group blobs (4096B, so the closing voucher fires
    // cleanly — see the ack-wait test): hash1 is the wedge bait A holds, hash2 is
    // the blob whose cached entry is under test.
    let payload1 = vec![0x33u8; 4096];
    let payload2 = vec![0x44u8; 4096];
    let hash1 = support::register_payload(&payload1);
    let hash2 = support::register_payload(&payload2);

    // --- Node A: honest at discovery for everything, serves payload1, then rejects
    //     the closing voucher with `AmountRegression` — the wedge trigger. -------
    let streams_a = Arc::new(AtomicUsize::new(0));
    let a_sk = fresh_key();
    let a_id = a_sk.public();
    let a_eth = Arc::new(PrivateKeySigner::random());
    let (ep_a, addr_a) = local_endpoint(a_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let task_a = spawn_a_voucher_rejecting_server_with_counters(
        ep_a.clone(),
        Arc::clone(&a_eth),
        stream_domain(),
        payload1.clone(),
        RANK_LAST_RATE,
        VoucherRejectReason::AmountRegression,
        Arc::clone(&streams_a),
    );

    // --- Node H: holds payload2, serves honestly, quotes rate 1 against A's
    //     `RANK_LAST_RATE` so it outranks A whenever both are viable — which is what keeps A un-pulled
    //     (and so un-suppressed) for hash2 until the moment under test. -----------
    let (cache_h, hash_h, _tmp_h) = cache_with_blob(&payload2).await?;
    anyhow::ensure!(hash_h == hash2, "fixture hash mismatch");
    let h_sk = fresh_key();
    let h_id = h_sk.public();
    let h_eth = Arc::new(PrivateKeySigner::random());
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let pool_id = B256::repeat_byte(0x3D);
    let store_h = Arc::new(MemoryPoolStateStore::new());
    store_h.record(&LaneState::hydrate(
        pool_id,
        b_buyer.address(),
        h_eth.address(),
        U256::from(DEPOSIT_MICRO_USDC),
        u64::MAX,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    ))?;
    let metrics_h_side = Arc::new(Metrics::new());
    let limiter_h = permissive_limiter(&metrics_h_side);
    let domains = HandlerDomains {
        stream_dom: stream_domain(),
        voucher: voucher_dom(),
        binding: binding_dom(),
    };
    let h_rate = 1u64;
    let handler_h = build_handler_full(
        h_id,
        &h_eth,
        &metrics_h_side,
        limiter_h,
        cache_h,
        store_h as Arc<dyn PoolStateStore>,
        h_rate,
        &domains,
        16,
    )?;
    let (ep_h, addr_h) = local_endpoint(h_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let task_h = spawn_a_server(ep_h.clone(), handler_h);

    // --- Node B: dial-only endpoint hosting the NodeOrigin. -------------------
    let b_sk = fresh_key();
    let b_id = b_sk.public();
    let (ep_b, _addr_b) = local_endpoint(b_sk, vec![]).await?;
    for (id, addr) in [(a_id, addr_a), (h_id, addr_h)] {
        learn_addr(&ep_b, EndpointAddr::new(id).with_ip_addr(addr)).await?;
    }
    // The priming dials open no stream, so they send no discovery open.

    let local_rep = Arc::new(LocalReputation::new(LocalReputationConfig::default())?);
    let b_metrics = Arc::new(Metrics::new());
    let a_dht = DhtNodeId::from_bytes(*a_id.as_bytes());
    let h_dht = DhtNodeId::from_bytes(*h_id.as_bytes());
    let buyer = Arc::new(StubOpener {
        pool_id,
        deposit: U256::from(DEPOSIT_MICRO_USDC),
        signer: Arc::clone(&b_buyer),
        voucher_domain: voucher_dom(),
        recorded: Arc::new(Mutex::new(Vec::new())),
    }) as Arc<dyn PoolOpener>;
    let (origin, engine, _engine_tmp) = build_origin_multi_hash(
        &ep_b,
        DhtNodeId::from_bytes(*b_id.as_bytes()),
        &[hash1, hash2],
        buyer,
        &local_rep,
        &b_metrics,
        &[a_dht, h_dht],
        // Short pull/stall deadlines: fetch #3 dials the offline H at an address
        // it KNOWS (unlike the fallthrough tests' never-primed identities, a dead
        // UDP addr times out rather than refusing), and that wait is bounded by
        // these. The pulls that matter complete in milliseconds.
        Duration::from_secs(3),
        Duration::from_secs(3),
    )
    .await;

    // Fetch #1 (hash2): cold path. Both are opened and cached in the hash2 entry;
    // H (cheaper) ranks first and delivers, so A is never pulled — its discovery
    // open is cancelled — no negative entry, no wedge, just a live cached
    // candidate.
    let first = pull(&origin, hash2)
        .await
        .map_err(|e| anyhow::anyhow!("first fetch: {e}"))?;
    anyhow::ensure!(
        matches!(first, Pulled::Filled)
            && support::fetch_blob(&engine, hash2).await?.as_ref() == payload2.as_slice(),
        "fetch #1 must deliver hash2 from H"
    );
    anyhow::ensure!(
        streams_a.load(Ordering::SeqCst) == 1,
        "A's only stream for hash2 is its cancelled discovery open while H (ranked first) \
         delivers, got {}",
        streams_a.load(Ordering::SeqCst)
    );
    assert_counter(&b_metrics, "node_pull_pool_wedged_total", 0)?;
    assert_counter(&b_metrics, "candidate_cache_misses_total", 1)?;

    // Fetch #2 (hash1): H is tried first and honestly refuses (its cache holds
    // only payload2); A then serves payload1 but rejects the closing voucher —
    // `Cause::DeadLane`, wedging A provider-wide for the suppression window.
    let second = tokio::time::timeout(Duration::from_secs(30), pull(&origin, hash1))
        .await
        .map_err(|_| anyhow::anyhow!("fetch #2 never ended"))?
        .map_err(|e| anyhow::anyhow!("second fetch: {e}"))?;
    // The bytes A verified before the wedging voucher stay in the store, so
    // fetch #2 may fill; what matters is the one wedge it records.
    let _ = second;
    // One logical pull to A opens ONE stream: its discovery open is the
    // handshake's pull and the assembly's first leg, which adopts it (#2063).
    // One more stream here means "A WAS pulled once (the hash1 wedge)".
    anyhow::ensure!(
        streams_a.load(Ordering::SeqCst) == 2,
        "A must be pulled exactly once (the discovery open the drive adopts, the hash1 \
         wedge), got {}",
        streams_a.load(Ordering::SeqCst)
    );
    assert_counter(&b_metrics, "node_pull_pool_wedged_total", 1)?;
    assert_counter(&b_metrics, "node_pull_voucher_rejected_total", 1)?;
    let opens_a_after_wedge = opens(&spans, Some(a_id), None);

    // --- Take H offline: the hash2 entry now reads [H (dead), A (wedged)], and
    //     only the wedged filter keeps fetch #3 from re-selecting A on a lane this
    //     node cannot pay on. ---------------------------------------------------------
    shutdown([task_h], [&ep_h]).await?;

    // Fetch #3 (hash2, inside the entry's TTL): a candidate-cache HIT — H survives the
    // filters, is dialled, and fails fast. A must NOT be the fallback: it is
    // wedged, and (A, hash2) was never negative-cached, so a regressed
    // `provider_is_wedged` branch in `cached_candidates` re-selects it here and
    // opens a stream against a lane that cannot pay.
    let third = tokio::time::timeout(Duration::from_secs(30), pull(&origin, hash2))
        .await
        .map_err(|_| anyhow::anyhow!("fetch #3 never ended"))?
        .map_err(|e| anyhow::anyhow!("third fetch: {e}"))?;
    anyhow::ensure!(
        matches!(third, Pulled::Missed),
        "fetch #3 must miss: H is offline and A is wedged"
    );
    // THE property under test, at the wire: A's only pull ever is the hash1
    // wedge (the second stream above). A climb past 2 here is the hit path
    // re-selecting the wedged provider.
    anyhow::ensure!(
        streams_a.load(Ordering::SeqCst) == 2,
        "the cache hit re-streamed the WEDGED A — `cached_candidates` must filter a wedged \
         provider even when its (peer, hash) pair was never negative-cached, got {}",
        streams_a.load(Ordering::SeqCst)
    );
    // …and A is not opened again either: the cold fallthrough's own wedged
    // filter (guarded by the sibling test) drops it before the open fan-out.
    anyhow::ensure!(
        opens(&spans, Some(a_id), None) == opens_a_after_wedge,
        "the wedged A must not be opened again, got {} (was {opens_a_after_wedge})",
        opens(&spans, Some(a_id), None)
    );
    // No second wedge event — the sibling cold-path test's load-bearing counter,
    // asserted here for the hit path.
    assert_counter(&b_metrics, "node_pull_pool_wedged_total", 1)?;
    // The entry WAS consulted (H survived the filters), so fetch #3 is a hit.
    assert_counter(&b_metrics, "candidate_cache_hits_total", 1)?;
    assert_counter(&b_metrics, "candidate_cache_misses_total", 2)?;

    shutdown([task_a], [&ep_b, &ep_a]).await?;
    Ok(())
}

/// A [`ParticipatingSet`] whose active set can be mutated mid-test, so a fetch can eject a
/// provider between the candidate-cache write and a later hit inside the same TTL
/// (#1223). Models a chain ejection the cold path's `filter_participating` would
/// deny — the hit path (`cached_candidates`) must deny it too.
#[derive(Debug)]
struct MutableParticipatingSet {
    active: Mutex<HashSet<DhtNodeId>>,
}

impl MutableParticipatingSet {
    const fn new(active: HashSet<DhtNodeId>) -> Self {
        Self {
            active: Mutex::new(active),
        }
    }

    /// Eject `node_id` from the active set — the chain-atomic drop a fetch inside
    /// the TTL must observe on the hit path.
    fn remove(&self, node_id: &DhtNodeId) {
        self.active
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(node_id);
    }
}

impl ParticipatingSet for MutableParticipatingSet {
    fn is_active(&self, node_id: &DhtNodeId) -> bool {
        self.active
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains(node_id)
    }

    fn is_operator_node(&self, _: &Address, _: &DhtNodeId) -> bool {
        false
    }

    fn active_nodes(&self) -> Vec<DhtNodeId> {
        self.active
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .copied()
            .collect()
    }
}

/// An [`OriginDirectory`] whose hash → origins map can be mutated mid-test, so a
/// fetch can drop the fallback entry alongside the participant ejection (#1223). Removing
/// the entry is what stops the cold fall-through — after the hit-path skip — from
/// re-serving the ejected provider, isolating the hit-path filter as the thing
/// under test.
#[derive(Debug)]
struct MutableOriginDirectory {
    origins: Mutex<HashMap<U256, Vec<DhtNodeId>>>,
}

impl MutableOriginDirectory {
    const fn new(origins: HashMap<U256, Vec<DhtNodeId>>) -> Self {
        Self {
            origins: Mutex::new(origins),
        }
    }

    /// Drop `namespace`'s entry — the directory half of a chain ejection.
    fn remove(&self, namespace: U256) {
        self.origins
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&namespace);
    }
}

#[async_trait]
impl OriginDirectory for MutableOriginDirectory {
    async fn lookup_origins(&self, namespace_id: U256) -> Vec<DhtNodeId> {
        self.origins
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&namespace_id)
            .cloned()
            .unwrap_or_default()
    }

    fn origin_nodes(&self, _operators: &[alloy::primitives::Address]) -> Vec<DhtNodeId> {
        Vec::new()
    }
}

/// A cached entry can be disowned INSIDE its own 30s: a node that leaves the active
/// set (its deposit lapses) while its candidate-cache entry is still live. The
/// cold path denies it via `filter_participating`; the hit path bypasses
/// `find_providers`, so it must re-apply `participating_set.is_active` itself (#1223). This
/// proves that re-check FIRES — the ejected provider is skipped on the hit and NOT
/// re-served at the wire — rather than winning a paid pull the cold path would deny.
///
/// The provider is ejected from BOTH the participating set and the origin directory, as a
/// chain ejection is atomic across the two. The directory removal is load-bearing:
/// without it the cold fall-through (after the hit-path skip) would re-serve A
/// through the unfiltered directory, masking whether the hit-path check ran at all.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::expect_used, clippy::too_many_lines)] // test setup; failures should panic loudly
async fn a_candidate_cache_hit_drops_a_provider_no_longer_admitted() -> Result<()> {
    let spans = support::capture_spans();
    let payload = vec![0xA7u8; PAYLOAD_LEN];
    let hash = support::register_payload(&payload);

    // --- Node A: holds the blob; serves the client protocol, counting BOTH so a hit
    //     that wrongly re-serves A is visible at the wire. --------------------
    let (cache_a, hash_a, _tmp_a) = cache_with_blob(&payload).await?;
    anyhow::ensure!(hash_a == hash, "fixture hash mismatch");
    let a_sk = fresh_key();
    let a_id = a_sk.public();
    let a_eth = Arc::new(PrivateKeySigner::random());
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let pool_id = B256::repeat_byte(0xA7);
    let store_a = Arc::new(MemoryPoolStateStore::new());
    store_a.record(&LaneState::hydrate(
        pool_id,
        b_buyer.address(),
        a_eth.address(),
        U256::from(DEPOSIT_MICRO_USDC),
        u64::MAX,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    ))?;
    let metrics_a = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics_a);
    let domains = HandlerDomains {
        stream_dom: stream_domain(),
        voucher: voucher_dom(),
        binding: binding_dom(),
    };
    let handler_a = build_handler_full(
        a_id,
        &a_eth,
        &metrics_a,
        limiter,
        cache_a,
        store_a as Arc<dyn PoolStateStore>,
        RATE,
        &domains,
        16,
    )?;
    let (ep_a, addr_a) = local_endpoint(a_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let task_a = spawn_a_server(ep_a.clone(), handler_a);
    // A's own handler counts every `cdn/client/v1` stream it ends, so the test
    // witnesses AT THE WIRE whether A was asked to serve: the stream count is what
    // proves a provider dropped on a candidate-cache hit sees NO new client stream
    // (#1223). Streams, not connections, because B's pull legs share one pooled
    // connection to A.
    let a_streams = || inbound_streams_ended(&metrics_a);

    // --- Node B: dial-only endpoint hosting the NodeOrigin. -------------------
    let b_sk = fresh_key();
    let b_id = b_sk.public();
    let (ep_b, _addr_b) = local_endpoint(b_sk, vec![]).await?;
    // Prime B's address book so it can dial A by node-id during the fetch. The
    // dial opens no stream.
    learn_addr(&ep_b, EndpointAddr::new(a_id).with_ip_addr(addr_a)).await?;

    let local_rep = Arc::new(LocalReputation::new(LocalReputationConfig::default())?);
    let b_metrics = Arc::new(Metrics::new());
    let a_dht = DhtNodeId::from_bytes(*a_id.as_bytes());
    let b_dht = DhtNodeId::from_bytes(*b_id.as_bytes());

    // A starts admitted: in the participating set AND in the directory for the hash.
    // Handles are cloned so the test can eject A between the two fetches.
    let mutable_set = Arc::new(MutableParticipatingSet::new(HashSet::from([a_dht])));
    let mutable_dir = Arc::new(MutableOriginDirectory::new(HashMap::from([(
        U256::ZERO,
        vec![a_dht],
    )])));

    let buyer = Arc::new(StubOpener {
        pool_id,
        deposit: U256::from(DEPOSIT_MICRO_USDC),
        signer: Arc::clone(&b_buyer),
        voucher_domain: voucher_dom(),
        recorded: Arc::new(Mutex::new(Vec::new())),
    }) as Arc<dyn PoolOpener>;

    // Provisioned inline (the shared builders hardcode `ConfigParticipatingSet` /
    // `StaticOriginDirectory`, which cannot be mutated mid-test). A default 30s
    // positive-cache TTL keeps the fetch #1 entry live through the ejection and
    // fetch #2, so only the `is_active` re-check can drop it.
    let (engine, _engine_tmp) = throwaway_engine().await?;
    let origin = NodeOrigin::new();
    origin.provision(NodeOriginDeps {
        endpoint: ep_b.clone(),
        connections: decdn_client::Connections::with_options(
            ep_b.clone(),
            decdn_protocol::ALPN_CLIENT,
            Some(tokio::runtime::Handle::current()),
            None,
        ),
        dht_connections: decdn_client::Connections::with_options(
            ep_b.clone(),
            decdn_protocol::ALPN_DHT,
            Some(tokio::runtime::Handle::current()),
            None,
        ),
        routing_table: Arc::new(Mutex::new(RoutingTable::new(b_dht))),
        record_store: empty_record_store(),
        participating_set: Arc::clone(&mutable_set) as Arc<dyn ParticipatingSet>,
        attestations: test_support::self_signing(),
        origin_directory: Arc::clone(&mutable_dir) as Arc<dyn OriginDirectory>,
        buyer,
        buyer_pool: buyer_pool(),
        self_id: b_dht,
        stream_domain: stream_domain(),
        bind_domain: binding_dom(),
        local_rep: Arc::clone(&local_rep),
        negative_cache: NegativeCandidateCache::new(),
        candidate_cache: CandidateCache::new(),
        metrics: Arc::clone(&b_metrics),
        registry_regions: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
        config: NodeOriginConfig {
            open_fanout: 5,
            // Generous by intent, like [`DEFAULT_TEST_PULL_DEADLINES`]: a loaded
            // runner must not end a pull this fixture is not measuring.
            pull_timeout: DEFAULT_TEST_PULL_DEADLINES.0,
            stall_window: DEFAULT_TEST_PULL_DEADLINES.1,
            min_throughput_bps: 0,
            max_blob_size_bytes: 0,
            max_rate_per_mb: 0,
            // Short, so a post-recovery settle wait cannot dominate a test's wall
            // clock. The fixtures accept the re-open immediately, so the window is
            // only ever spent when a test deliberately withholds settlement.
            upstream_pool_refresh: Duration::from_millis(50),
            lookup: decdn_node::dht::LookupConfig::default(),
            serve_economics: std::sync::Arc::new(decdn_node::serve_economics::OffPolicy),
            operator_shares: decdn_node::fee_shares::OperatorShares::new(6000),
            frequency_estimator: None,
            sell_rate_base: 0,
            // A budget far larger than any test's buy cost, so these fixtures warm
            // freely and the ADR 041 gate never changes their behaviour.
            warming: std::sync::Arc::new(decdn_node::warming_allowance::WarmingAllowance::new(
                1_000_000_000,
                0,
            )),
        },
        ledgers: Arc::new(decdn_node::buyer_ledgers::BuyerLedgers::default()),
        wedged_providers: Arc::new(std::sync::Mutex::new(std::collections::HashMap::new())),
        engine: engine.clone(),
    });

    // Fetch #1: cold path. `find_providers` is empty (no routing entries), so the
    // directory fallback returns [A]; A is opened once, cached, and delivers.
    let first = pull(&origin, hash)
        .await
        .map_err(|e| anyhow::anyhow!("first fetch: {e}"))?;
    anyhow::ensure!(
        matches!(first, Pulled::Filled)
            && support::fetch_blob(&engine, hash).await?.as_ref() == payload.as_slice(),
        "first fetch must deliver the blob from A"
    );
    anyhow::ensure!(
        opens(&spans, Some(a_id), Some(hash)) == 1,
        "A must be opened exactly once on the cold path, got {}",
        opens(&spans, Some(a_id), Some(hash))
    );
    // One logical pull to A opens ONE stream: the pull leg's header handshake
    // is also the drive's first and only leg, which adopts it
    // (#2063). The assertion pins the stream count, so it also proves the
    // handshake was not thrown away. A records a stream's end after its last
    // frame, which can trail the fetch's return, so wait for it.
    let _ = tokio::time::timeout(Duration::from_secs(5), async {
        while a_streams().unwrap_or(0) < 1 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    anyhow::ensure!(
        a_streams()? == 1,
        "A must be pulled exactly once (the handshake the drive adopts) on the cold path, \
         got {}",
        a_streams()?
    );
    assert_counter(&b_metrics, "candidate_cache_misses_total", 1)?;
    assert_counter(&b_metrics, "candidate_cache_hits_total", 0)?;

    // Eject A inside the live TTL: a chain ejection drops it from BOTH the participating
    // set and the directory atomically. The candidate-cache entry for [A] is untouched
    // and still live, so nothing but the hit-path `is_active` re-check can deny it.
    mutable_set.remove(&a_dht);
    mutable_dir.remove(U256::ZERO);

    // Fetch #2: the entry is still live, so the hit path walks [A] — but A is no
    // longer active, so `cached_candidates` drops it, returns None, and the fetch
    // records a candidate-cache MISS (a hit that serves no one is not a hit). The cold
    // fall-through then finds no providers (routing empty + directory now empty),
    // so the fetch is a clean NotFound. Crucially, A is never re-contacted.
    let second = pull(&origin, hash)
        .await
        .map_err(|e| anyhow::anyhow!("second fetch: {e}"))?;
    anyhow::ensure!(
        matches!(second, Pulled::Missed),
        "second fetch must miss — the only cached provider was ejected inside the TTL"
    );
    // Still 1 — the one stream from fetch #1's single pull. If the hit path
    // re-served the ejected A, this would climb.
    anyhow::ensure!(
        a_streams()? == 1,
        "the hit re-served an EJECTED A — `is_active` must deny it on the hit path, got {} \
         streams",
        a_streams()?
    );
    anyhow::ensure!(
        opens(&spans, Some(a_id), Some(hash)) == 1,
        "the ejected A must not be re-opened, got {}",
        opens(&spans, Some(a_id), Some(hash))
    );
    assert_counter(&b_metrics, "candidate_cache_hits_total", 0)?;
    assert_counter(&b_metrics, "candidate_cache_misses_total", 2)?;
    assert_counter(&b_metrics, "node_pull_no_providers_total", 1)?;

    shutdown([task_a], [&ep_b, &ep_a]).await?;
    Ok(())
}

// ---------------------------------------------------------------------------
// #1530: the funding recovery step on the node-to-node buyer leg.
//
// The daemon's miss pull opens its pool at a small INITIAL deposit. When no
// upstream serves at that deposit, the fill's recovery step funds the shortfall
// and the pull resumes at the PAID FRONTIER. These tests pin the completion and,
// more importantly, that resuming costs the buyer nothing it had already bought.
// ---------------------------------------------------------------------------

/// [`support::honest_bao_wire_range`], visible under this suite's name.
fn honest_bao_wire_range(payload: &[u8], byte_offset: u64, byte_len: u64) -> Result<Vec<u8>> {
    support::honest_bao_wire_range(payload, byte_offset, byte_len)
}

fn honest_bao_wire_from(payload: &[u8], byte_offset: u64) -> Result<Vec<u8>> {
    support::honest_bao_wire_range(payload, byte_offset, 0)
}

/// The on-chain deposit an upstream can see, shared with the buyer's opener.
///
/// A real lane rejects a voucher whose cumulative `amount` exceeds the
/// signer's capability cap (`VoucherRejectReason::SpendingCapExhausted`), and a real
/// `topUp` raises the pool's escrowed deposit backing that cap. Modelling it
/// as one shared cell is what makes the round trip real here:
/// `FundingOpener`'s `recover_pool` raises the same
/// number the server enforces, so the next pass succeeds for the RIGHT reason
/// rather than because the fixture stopped objecting.
type SharedDeposit = Arc<Mutex<U256>>;

fn shared_deposit(micro_usdc: u64) -> SharedDeposit {
    Arc::new(Mutex::new(U256::from(micro_usdc)))
}

fn read_deposit(cell: &SharedDeposit) -> Result<U256> {
    Ok(*cell
        .lock()
        .map_err(|_| anyhow::anyhow!("deposit lock poisoned"))?)
}

/// A buyer-pool opener that FUNDS, so the funding recovery step has something to
/// spend.
///
/// [`StubOpener`] with two differences that matter: its deposit is a live cell an
/// upstream fixture reads (see [`SharedDeposit`]), and `recover_pool` adds to that
/// cell and logs the call, sizing the top-up as the real service does: the working
/// deposit less what the pool still holds by its recorded spend. `funds` is what a
/// test flips to model a top-up that lands but adds no headroom.
#[derive(Debug)]
struct FundingOpener {
    pool_id: B256,
    /// What the BUYER believes it has escrowed — the `ctx.deposit` the pull's
    /// headroom arithmetic reads.
    deposit: SharedDeposit,
    /// What the UPSTREAM enforces. Normally the same number, raised in lockstep by a
    /// top-up. A pinned ceiling (`ceiling_follows == false`) models an upstream that
    /// refuses our funding whatever we hold.
    ceiling: SharedDeposit,
    /// Whether a top-up raises `ceiling` with `deposit` (an honest upstream).
    ceiling_follows: bool,
    signer: Arc<PrivateKeySigner>,
    voucher_domain: Eip712Domain,
    recorded: Arc<Mutex<Vec<ProgressEntry>>>,
    /// Every recovery step's requested top-up, in order: the test's view of what
    /// the fill tried to fund.
    topups: Arc<Mutex<Vec<(Address, U256)>>>,
    /// The deposit a recovery step tops the pool up toward. Zero: nothing to add.
    working: U256,
    /// Whether a top-up actually adds headroom. `false` models a refusal.
    funds: bool,
    /// The most one top-up lands. `None` lands the full request; `Some` models a
    /// short landing, such as a joined `topUp` that credited less than requested.
    landing_cap: Option<U256>,
}

#[async_trait]
impl PoolOpener for FundingOpener {
    async fn open_or_reuse_pool(
        &self,
        provider_addr: Address,
        _budget: Duration,
    ) -> Result<PoolContext> {
        let recorded = self
            .recorded
            .lock()
            .map_err(|_| anyhow::anyhow!("recorded lock poisoned"))?;
        let (prior_bytes_delivered, prior_amount) = recorded
            .iter()
            .rev()
            .find(|(provider, ..)| *provider == provider_addr)
            .map_or((U256::ZERO, U256::ZERO), |(_, b, a)| (*b, *a));
        drop(recorded);
        Ok(PoolContext {
            pool_id: self.pool_id,
            provider: provider_addr,
            deposit: read_deposit(&self.deposit)?,
            client_signer: Arc::clone(&self.signer),
            voucher_domain: self.voucher_domain.clone(),
            prior_bytes_delivered,
            prior_amount,
            client_binding: None,
            capability: None,
        })
    }

    fn record_progress(
        &self,
        provider_addr: Address,
        pool_id: B256,
        write: decdn_client::buyer_pool::ProgressWrite,
    ) -> Result<()> {
        let totals = write.totals();
        let (bytes_delivered, amount) = (totals.last_bytes, totals.last_amount);
        anyhow::ensure!(
            pool_id == self.pool_id,
            "record_progress pool_id {pool_id} != opened pool {}",
            self.pool_id
        );
        self.recorded
            .lock()
            .map_err(|_| anyhow::anyhow!("recorded lock poisoned"))?
            .push((provider_addr, bytes_delivered, amount));
        Ok(())
    }

    fn pool_deposit(&self) -> Option<U256> {
        read_deposit(&self.deposit).ok()
    }

    async fn recover_pool(&self, seen_deposit: U256) -> Result<Recovery> {
        // A deposit above what the fill saw is a sibling fill's step.
        let now = read_deposit(&self.deposit)?;
        if now > seen_deposit {
            return Ok(Recovery::ToppedUp(now));
        }
        if self.working.is_zero() {
            return Ok(Recovery::Unavailable);
        }
        // The pool's spend as its row records it: the latest amount per provider.
        let spent = {
            let recorded = self
                .recorded
                .lock()
                .map_err(|_| anyhow::anyhow!("recorded lock poisoned"))?;
            let mut latest: HashMap<Address, U256> = HashMap::new();
            for (provider, _, amount) in recorded.iter() {
                latest.insert(*provider, *amount);
            }
            latest
                .values()
                .fold(U256::ZERO, |a, b| a.saturating_add(*b))
        };
        let mut deposit = self
            .deposit
            .lock()
            .map_err(|_| anyhow::anyhow!("deposit lock poisoned"))?;
        let additional = self.working.saturating_sub(deposit.saturating_sub(spent));
        // A full open pool settles: the upstream has not seen it yet.
        if additional.is_zero() {
            return Ok(Recovery::ToppedUp(*deposit));
        }
        self.topups
            .lock()
            .map_err(|_| anyhow::anyhow!("topups lock poisoned"))?
            .push((Address::ZERO, additional));
        // Add `additional`, capped at `landing_cap`, as the real service does.
        let added = if self.funds {
            self.landing_cap
                .map_or(additional, |cap| additional.min(cap))
        } else {
            U256::ZERO
        };
        if added.is_zero() {
            return Ok(Recovery::Unavailable);
        }
        *deposit = deposit.saturating_add(added);
        // The escrow an honest upstream sees rises with it: a real `topUp` raises one
        // number, and the buyer's belief and the seller's gate are both views of it.
        if self.ceiling_follows {
            *self
                .ceiling
                .lock()
                .map_err(|_| anyhow::anyhow!("ceiling lock poisoned"))? = *deposit;
        }
        Ok(Recovery::ToppedUp(*deposit))
    }
}

/// Serve the blob the request names, from `blobs`, honouring the request's
/// `byte_offset`, and REFUSE any proof the shared deposit cannot cover. Like an
/// honest node (ADR 003 § Credit Window), it sends only what the stream's own
/// credit covers, sizing each frame to that credit, and reads proofs once the
/// credit runs out. Credit belongs to the stream: each accepted proof claims its share of
/// the lane's payment for the stream that carries it, so a sibling stream on
/// the lane cannot spend it.
///
/// The upstream half of the recovery-top-up round trip, and the only fixture in this
/// file that can produce a mid-blob `Unfunded`: `serve_then_reject_voucher`
/// refuses the CLOSING voucher over a raw payload, so nothing is ever delivered and
/// resumed. Here the buyer is paid for what it received, told it cannot afford the
/// next interval, and — once the deposit rises — served the remainder from wherever
/// it asks to resume.
#[allow(clippy::too_many_arguments)]
async fn serve_with_deposit_ceiling(
    mut send: iroh::endpoint::SendStream,
    mut recv: iroh::endpoint::RecvStream,
    eth: &Arc<PrivateKeySigner>,
    stream_dom: &Eip712Domain,
    blobs: &[ServedBlob],
    rate: u64,
    deposit: &SharedDeposit,
    resume_delay: Duration,
    initial_ceiling: U256,
    lane: &Mutex<ScriptedLane>,
) -> Result<()> {
    let req = read_stream_request(&mut recv).await?;
    // Route on the requested hash, so one server can hold several blobs — the
    // concurrent-pulls regression test needs two pulls on ONE lane.
    let blob = blobs
        .iter()
        .find(|blob| blob.hash == req.hash)
        .ok_or_else(|| anyhow::anyhow!("deposit-capped upstream: unknown hash requested"))?;
    let payload = blob.payload.as_slice();
    let total_bytes = u64::try_from(payload.len()).unwrap_or(u64::MAX);
    let (resp, resp_ext) = signed_response(&req, eth, stream_dom, rate, total_bytes, None)?;
    write_frame(&mut send, &encode_stream_response(&resp, Some(&resp_ext))?)
        .await
        .map_err(|e| anyhow::anyhow!("write response: {e}"))?;

    // Serve the completing POST-TOP-UP leg slowly, AFTER the response is on the wire
    // so the delay lands in the chunk stream, not the open. It is the upstream serving
    // bytes, not our funding wait, so the delivery-speed elapsed clock must include it
    // (#1602). Zero for every test but the delivery-speed regression.
    //
    // The completing leg is the one served once a top-up has raised the shared escrow
    // above its initial ceiling (`top_up_pool_by` raises `deposit` here). The gate keys
    // on the raised ceiling, not on `req.byte_offset`, so it throttles the post-top-up
    // leg itself, wherever in the blob that leg resumes.
    // `resume_delay.is_zero()` first so the common (un-throttled) case short-circuits
    // before taking the ceiling lock.
    if !resume_delay.is_zero() && read_deposit(deposit)? > initial_ceiling {
        tokio::time::sleep(resume_delay).await;
    }

    let wire: Cow<'_, [u8]> = if req.byte_offset == 0 {
        Cow::Borrowed(&blob.whole_wire)
    } else {
        Cow::Owned(honest_bao_wire_from(payload, req.byte_offset)?)
    };
    // Proofs arrive on their own reader task, so the wait for one can time out
    // without losing a half-read frame.
    let (proof_tx, mut proofs) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(async move {
        while let Ok(proof) = read_proof(&mut recv).await {
            if proof_tx.send(proof).is_err() {
                break;
            }
        }
    });
    // The root this stream's reveals are checked against: set by each voucher the
    // stream carries, not by the lane, which a sibling stream can roll.
    let mut stream_root: Option<B256> = None;
    // The wire bytes this stream's own proofs have claimed and it has not sent.
    let mut credit: u64 = 0;
    let mut wire_pos: usize = 0;
    while wire_pos < wire.len() {
        let remaining = wire.len() - wire_pos;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        let mut credited_nothing: u8 = 0;
        while credit == 0 {
            let proof = match tokio::time::timeout_at(deadline, proofs.recv()).await {
                Err(_elapsed) => anyhow::bail!("deposit-capped upstream: no credit for 15 s"),
                // The payer left.
                Ok(None) => return Ok(()),
                Ok(Some(proof)) => proof,
            };
            let granted = match apply_capped_proof(lane, deposit, &proof, &mut stream_root)? {
                Ok(granted) => granted,
                Err(reason) => {
                    write_rejection(&mut send, reason).await?;
                    // Hold the stream until the buyer reads the rejection frame, so
                    // it sees the frame rather than a reset (which would score as
                    // unreachable).
                    let _ = send.finish();
                    let _ = send.stopped().await;
                    return Ok(());
                }
            };
            credit = granted;
            if granted > 0 {
                break;
            }
            credited_nothing = credited_nothing.saturating_add(1);
            if credited_nothing > 8 {
                write_rejection(&mut send, VoucherRejectReason::AmountRegression).await?;
                let _ = send.finish();
                let _ = send.stopped().await;
                return Ok(());
            }
        }
        let len = WIRE_FRAME
            .min(remaining)
            .min(usize::try_from(credit).unwrap_or(usize::MAX));
        credit = credit.saturating_sub(len as u64);
        let chunk = wire
            .get(wire_pos..wire_pos + len)
            .ok_or_else(|| anyhow::anyhow!("frame past the wire"))?;
        write_frame(
            &mut send,
            &encode_message(&ClientMessage::ChunkData(ChunkData::new(chunk.to_vec())?))?,
        )
        .await
        .map_err(|e| anyhow::anyhow!("write chunk: {e}"))?;
        wire_pos += len;
    }
    write_frame(&mut send, &encode_message(&ClientMessage::StreamEnd)?)
        .await
        .map_err(|e| anyhow::anyhow!("write end: {e}"))?;
    let _ = send.finish();
    let _ = send.stopped().await;
    Ok(())
}

/// Fold one of the buyer's proofs into the lane, or refuse it, exactly as the
/// `PaymentPool` would: the CUMULATIVE claim is what the deposit has to cover, so
/// a proof whose claim passes the deposit is refused `SpendingCapExhausted` and
/// leaves the lane as it found it. A reveal on a stream with no anchor is refused
/// `UnanchoredPreimage`. Returns the refusal, or, when the proof is accepted,
/// the wire bytes it claims for the stream that carries it: a voucher's
/// `stream_bytes`, or one chunk for a reveal, within what the lane has paid
/// and no stream has claimed.
///
/// A real node attaches no watermark bundle when it holds no prior accepted
/// voucher to echo, which keeps the watermark heal out of the way. A bundle that
/// ADVANCED our watermark would (correctly) route to the reseed path instead of
/// to funding.
fn apply_capped_proof(
    lane: &Mutex<ScriptedLane>,
    deposit: &SharedDeposit,
    proof: &ClientMessage,
    stream_root: &mut Option<B256>,
) -> Result<Result<u64, VoucherRejectReason>> {
    // A reveal on an unanchored stream has no chain to belong to.
    if matches!(proof, ClientMessage::ChunkPreimage(_)) && stream_root.is_none() {
        return Ok(Err(VoucherRejectReason::UnanchoredPreimage));
    }
    // Evaluate against a COPY first, so a refused proof leaves the lane as it
    // found it. One lock spans the evaluation and the store, so a sibling
    // stream's proof cannot land in between and be overwritten.
    let mut lane = lane
        .lock()
        .map_err(|_| anyhow::anyhow!("scripted lane lock poisoned"))?;
    let mut candidate = *lane;
    candidate.apply(proof, *stream_root);
    // The deposit has to cover the CHAIN-EXTENDED claim, not just the signed
    // anchor — a reveal spends real money without a signature.
    if candidate.claim() > read_deposit(deposit)? {
        return Ok(Err(VoucherRejectReason::SpendingCapExhausted));
    }
    *lane = candidate;
    let share = match proof {
        ClientMessage::Voucher(v) => v.stream_bytes,
        _ => CHUNK_BYTES,
    };
    let granted = lane.claim_for_stream(share);
    // Only an accepted voucher re-anchors the stream, as in the node. A sealed
    // voucher (`chain_root == 0`) meters nothing, so it clears the anchor, as
    // `StreamAnchor::adopt` does.
    if let ClientMessage::Voucher(v) = proof {
        let root = B256::from(v.chain_root);
        *stream_root = (!root.is_zero()).then_some(root);
    }
    Ok(Ok(granted))
}

/// Refuse the stream's last proof with `reason` and no watermark bundle.
async fn write_rejection(
    send: &mut iroh::endpoint::SendStream,
    reason: VoucherRejectReason,
) -> Result<()> {
    write_frame(
        send,
        &encode_message(&ClientMessage::StreamError(StreamError::VoucherRejected {
            reason,
            bundle: None,
        }))?,
    )
    .await
    .map_err(|e| anyhow::anyhow!("write rejection: {e}"))
}

/// The wire size of the next interval a scripted upstream parks for, after it has
/// sent `sent` wire bytes and been paid for `settled` of them, or `None` when the
/// payer cannot pay for one yet.
///
/// The payer pays only for bytes it has verified, and it verifies an interval's
/// last byte only with the leaf that holds it, which can run up to
/// [`decdn_client::VERIFY_LAG_BYTES`] past the interval's end (ADR 003 § Credit
/// Window). So an honest upstream parks for a whole interval only once it has sent
/// that much past it. Once the whole range is on the wire (`done`), every
/// remaining interval and then the closing residual is payable, one proof each.
fn payable_interval(sent: u64, settled: u64, done: bool) -> Option<u64> {
    let unpaid = sent.saturating_sub(settled);
    if unpaid >= CHUNK_BYTES.saturating_add(decdn_client::VERIFY_LAG_BYTES) {
        Some(CHUNK_BYTES)
    } else if done && unpaid > 0 {
        Some(unpaid.min(CHUNK_BYTES))
    } else {
        None
    }
}

/// One blob a deposit-capped upstream serves, with its hash and its whole-blob
/// wire computed before any pull starts.
///
/// BLAKE3, the bao outboard and the wire of a multi-MiB blob take hundreds of
/// milliseconds in a debug build, and a loaded runner stretches that further.
/// Hashing per stream runs before the response and delays it directly; building
/// the wire per stream blocks a runtime worker that a sibling stream's open also
/// needs. Either one pushes a response past the discovery open's
/// [`decdn_node::selection::OPEN_TIMEOUT`], and the pull then misses the upstream
/// as unreachable (#3178).
struct ServedBlob {
    /// The blob's BLAKE3 hash, as a request names it.
    hash: [u8; 32],
    /// The blob's bytes, for a range wire from a non-zero offset.
    payload: Arc<Vec<u8>>,
    /// The bao wire of the whole blob, which a request from offset 0 streams.
    whole_wire: Vec<u8>,
}

impl ServedBlob {
    /// Register `payload`'s size proof and compute its hash and whole-blob wire.
    fn new(payload: Arc<Vec<u8>>) -> Result<Self> {
        Ok(Self {
            hash: *support::register_payload(payload.as_slice()).as_bytes(),
            whole_wire: honest_bao_wire_from(payload.as_slice(), 0)?,
            payload,
        })
    }
}

/// Spawn a provider that answers every open as a holder and serves under a live deposit
/// ceiling (see [`serve_with_deposit_ceiling`]).
#[allow(clippy::too_many_arguments)]
fn spawn_deposit_capped_server(
    ep: iroh::Endpoint,
    a_eth: Arc<PrivateKeySigner>,
    stream_dom: Eip712Domain,
    blobs: Vec<ServedBlob>,
    rate: u64,
    deposit: SharedDeposit,
    resume_delay: Duration,
    initial_ceiling: U256,
) -> tokio::task::JoinHandle<()> {
    // Same-length blobs only, so the open's single quoted `total_bytes` is honest
    // for all of them (`two_concurrent_pulls_...` makes the same choice for the
    // same reason).
    let blobs = Arc::new(blobs);
    // ONE lane, shared by every stream this upstream serves — which is what a
    // lane is: `(pool_id, signer, provider)`, not `(…, stream)`. Concurrent
    // pulls to one provider share a chain and a claim, so a per-stream view
    // would let each one spend the whole deposit independently. Only the
    // credit each proof claims is per stream (`serve_with_deposit_ceiling`).
    let lane: Arc<Mutex<ScriptedLane>> = Arc::new(Mutex::new(ScriptedLane::default()));
    tokio::spawn(async move {
        while let Some(incoming) = ep.accept().await {
            let Ok(connecting) = incoming.accept() else {
                continue;
            };
            let Ok(conn) = connecting.await else { continue };
            let eth = Arc::clone(&a_eth);
            let dom = stream_dom.clone();
            let blobs = Arc::clone(&blobs);
            let deposit = Arc::clone(&deposit);
            let lane = Arc::clone(&lane);
            tokio::spawn(serve_each_stream(conn, move |send, recv| {
                let (eth, dom) = (Arc::clone(&eth), dom.clone());
                let (blobs, deposit, lane) =
                    (Arc::clone(&blobs), Arc::clone(&deposit), Arc::clone(&lane));
                async move {
                    serve_with_deposit_ceiling(
                        send,
                        recv,
                        &eth,
                        &dom,
                        &blobs,
                        rate,
                        &deposit,
                        resume_delay,
                        initial_ceiling,
                        &lane,
                    )
                    .await
                }
            }));
        }
    })
}

/// Everything a recovery-top-up test needs to drive one fetch and then inspect what
/// it paid.
struct TopUpFixture {
    origin: NodeOrigin,
    /// The engine the origin streams pulled bytes into — a test reads them back with
    /// `engine.get(hash)` after a pull reports [`Pulled::Filled`].
    engine: CacheEngine,
    /// The engine's backing directory. Held for the fixture's lifetime so its drop does
    /// not reclaim the store out from under an in-flight or still-inspected engine.
    _engine_tmp: tempfile::TempDir,
    opener: Arc<FundingOpener>,
    metrics: Arc<Metrics>,
    local_rep: Arc<LocalReputation>,
    /// The upstream's operator address, the key its reputation is scored under.
    provider: Address,
    recorded: Arc<Mutex<Vec<ProgressEntry>>>,
    ep_a: iroh::Endpoint,
    ep_b: iroh::Endpoint,
    task_a: tokio::task::JoinHandle<()>,
}

impl TopUpFixture {
    async fn shutdown(self) -> Result<()> {
        shutdown([self.task_a], [&self.ep_b, &self.ep_a]).await?;
        Ok(())
    }
}

/// How one recovery-top-up scenario is wired.
#[derive(Debug, Clone, Copy)]
struct TopUpSetup {
    /// What the buyer's pool starts with.
    initial_micro_usdc: u64,
    /// The working deposit a recovery step tops up toward; `0` turns funding off.
    working_micro_usdc: u64,
    /// Whether a top-up adds headroom.
    funds: bool,
    /// The most one top-up lands, if it must land short. `None` lands the request.
    landing_cap_micro_usdc: Option<u64>,
    /// What the UPSTREAM enforces, if it must differ from what the buyer believes.
    /// `None` keeps them equal, which is the honest case.
    ceiling_micro_usdc: Option<u64>,
    /// How slowly the upstream serves the RESUME leg, injected into the chunk stream
    /// after the open. `ZERO` for every scenario but the delivery-speed regression,
    /// which needs a completing post-top-up leg whose transfer time is measurable.
    resume_delay: Duration,
}

impl TopUpSetup {
    /// An honest upstream: its ceiling is the buyer's deposit, and a top-up raises both.
    const fn honest(initial_micro_usdc: u64, working_micro_usdc: u64, funds: bool) -> Self {
        Self {
            initial_micro_usdc,
            working_micro_usdc,
            funds,
            landing_cap_micro_usdc: None,
            ceiling_micro_usdc: None,
            resume_delay: Duration::ZERO,
        }
    }
}

/// Stand up one deposit-capped upstream and a buyer whose pool starts at
/// `setup.initial_micro_usdc` and graduates to `setup.working_micro_usdc`.
async fn top_up_fixture(payload: Arc<Vec<u8>>, setup: TopUpSetup) -> Result<TopUpFixture> {
    top_up_fixture_multi(vec![payload], setup).await
}

/// [`top_up_fixture`] over several SAME-LENGTH blobs on one provider (and thus one
/// lane), for the concurrent-pulls regression test.
async fn top_up_fixture_multi(
    payloads: Vec<Arc<Vec<u8>>>,
    setup: TopUpSetup,
) -> Result<TopUpFixture> {
    top_up_fixture_multi_rep(payloads, setup, LocalReputationConfig::default()).await
}

/// [`top_up_fixture_multi`] with the buyer's local reputation configured explicitly,
/// so the delivery-speed regression can read a single delivery's speed off the score
/// (`alpha = 1.0`, no EWMA blend) against a known `reference_bps`.
async fn top_up_fixture_multi_rep(
    payloads: Vec<Arc<Vec<u8>>>,
    setup: TopUpSetup,
    rep_config: LocalReputationConfig,
) -> Result<TopUpFixture> {
    let payload = Arc::clone(
        payloads
            .first()
            .ok_or_else(|| anyhow::anyhow!("at least one payload"))?,
    );
    let hash = support::register_payload(payload.as_ref());
    let total_bytes = u64::try_from(payload.len()).unwrap_or(u64::MAX);
    let deposit = shared_deposit(setup.initial_micro_usdc);
    let ceiling = shared_deposit(setup.ceiling_micro_usdc.unwrap_or(setup.initial_micro_usdc));

    let a_sk = fresh_key();
    let a_id = a_sk.public();
    let a_eth = Arc::new(PrivateKeySigner::random());
    let (ep_a, addr_a) = local_endpoint(a_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let blobs = payloads
        .into_iter()
        .map(ServedBlob::new)
        .collect::<Result<Vec<_>>>()?;
    let task_a = spawn_deposit_capped_server(
        ep_a.clone(),
        Arc::clone(&a_eth),
        stream_domain(),
        blobs,
        RATE,
        Arc::clone(&ceiling),
        setup.resume_delay,
        U256::from(setup.ceiling_micro_usdc.unwrap_or(setup.initial_micro_usdc)),
    );

    let (ep_b, _) = local_endpoint(fresh_key(), vec![]).await?;
    let b_id = fresh_key().public();
    learn_addr(&ep_b, EndpointAddr::new(a_id).with_ip_addr(addr_a)).await?;

    let local_rep = Arc::new(LocalReputation::new(rep_config)?);
    let metrics = Arc::new(Metrics::new());
    let recorded = Arc::new(Mutex::new(Vec::new()));
    let opener = Arc::new(FundingOpener {
        pool_id: B256::repeat_byte(0x15),
        deposit,
        ceiling,
        ceiling_follows: setup.ceiling_micro_usdc.is_none(),
        signer: Arc::new(PrivateKeySigner::random()),
        voucher_domain: voucher_dom(),
        recorded: Arc::clone(&recorded),
        topups: Arc::new(Mutex::new(Vec::new())),
        working: U256::from(setup.working_micro_usdc),
        funds: setup.funds,
        landing_cap: setup.landing_cap_micro_usdc.map(U256::from),
    });
    let providers = vec![DhtNodeId::from_bytes(*a_id.as_bytes())];
    let (origin, engine, engine_tmp) = build_origin_with_discovery_caches(
        &ep_b,
        DhtNodeId::from_bytes(*b_id.as_bytes()),
        hash,
        Arc::clone(&opener) as Arc<dyn PoolOpener>,
        &local_rep,
        &metrics,
        providers,
        DEFAULT_TEST_PULL_DEADLINES.0,
        DEFAULT_TEST_PULL_DEADLINES.1,
        total_bytes.saturating_mul(4),
        NegativeCandidateCache::new(),
        CandidateCache::new(),
        U256::ZERO,
    )
    .await;

    Ok(TopUpFixture {
        origin,
        engine,
        _engine_tmp: engine_tmp,
        opener,
        metrics,
        local_rep,
        provider: a_eth.address(),
        recorded,
        ep_a,
        ep_b,
        task_a,
    })
}

fn topup_log(opener: &FundingOpener) -> Result<Vec<(Address, U256)>> {
    Ok(opener
        .topups
        .lock()
        .map_err(|_| anyhow::anyhow!("topups lock poisoned"))?
        .clone())
}

/// A blob that costs more than the initial deposit but less than the working one:
/// three chunks of content, so the pull is refused mid-blob with real
/// delivered bytes behind it rather than at the very first voucher.
fn multi_interval_payload() -> Arc<Vec<u8>> {
    let len = usize::try_from(MB_BYTES).unwrap_or(usize::MAX) * 3 + 777;
    Arc::new(
        (0..len)
            .map(|i| u8::try_from(i % 251).unwrap_or(0))
            .collect(),
    )
}

/// The headline case: a single node→node pull larger than the pool's working
/// deposit now completes, by funding the shortfall and resuming — the whole point
/// of #1530.
///
/// Before this, the pull ended at the first voucher the working deposit could not
/// cover, and no retry could help: every candidate opens at the same working
/// deposit, and a from-zero retry would re-spend the fresh deposit on bytes
/// it had already bought and re-exhaust at the same offset.
#[tokio::test(flavor = "multi_thread")]
async fn a_pull_larger_than_the_working_deposit_tops_up_once_and_completes() -> Result<()> {
    let payload = multi_interval_payload();
    // One interval's worth of headroom at RATE — enough to be paid for real
    // delivered bytes, nowhere near enough for the whole blob.
    let fixture = top_up_fixture(
        Arc::clone(&payload),
        TopUpSetup::honest(2 * RATE, 200 * RATE, true),
    )
    .await?;

    let got = tokio::time::timeout(
        Duration::from_mins(1),
        pull(&fixture.origin, support::register_payload(payload.as_ref())),
    )
    .await
    .map_err(|_| anyhow::anyhow!("the recovery top-up pull never finished"))?
    .map_err(|e| anyhow::anyhow!("fetch: {e}"))?;

    anyhow::ensure!(
        matches!(got, Pulled::Filled),
        "a topped-up pull must deliver the blob, not NotFound"
    );
    let bytes =
        support::fetch_blob(&fixture.engine, support::register_payload(payload.as_ref())).await?;
    anyhow::ensure!(
        bytes.as_ref() == payload.as_slice(),
        "the resumed pull delivered {} bytes, expected {}",
        bytes.len(),
        payload.len()
    );

    let log = topup_log(&fixture.opener)?;
    anyhow::ensure!(
        log.len() == 1,
        "exactly one recovery top-up should have funded this pull, got {log:?}"
    );
    // The top-up restores spendable headroom to the WORKING deposit: it adds the
    // working deposit less what the pool still had, and the pool never had more
    // than its initial deposit.
    anyhow::ensure!(
        log.first().is_some_and(|(_, additional)| {
            *additional >= U256::from(200 * RATE - 2 * RATE)
                && *additional <= U256::from(200 * RATE)
        }),
        "the top-up must raise spendable to the WORKING deposit, got {log:?}"
    );
    assert_counter(&fixture.metrics, "node_pull_recovery_step_total", 1)?;
    assert_counter(&fixture.metrics, "node_pull_recovery_step_refused_total", 0)?;
    // The upstream did nothing wrong — it served every byte it was paid for.
    assert_counter(&fixture.metrics, "node_pull_unreachable_total", 0)?;
    assert_counter(&fixture.metrics, "node_pull_corruption_total", 0)?;
    anyhow::ensure!(
        fixture.local_rep.score(fixture.provider) > 0.5,
        "an upstream that served through a top-up must be scored as delivering, got {}",
        fixture.local_rep.score(fixture.provider)
    );

    fixture.shutdown().await?;
    Ok(())
}

/// The completing post-top-up leg is REAL delivery and its transfer time must reach
/// the delivery-speed reputation signal (ADR 008) — a slow upstream that served
/// through a top-up must score slow, not instantaneous (#1602).
///
/// The speed signal must include the streaming of the resumed leg. A clock that left the
/// remainder's transfer out of `elapsed` would score the upstream as if it delivered in
/// zero time.
///
/// # Why this pins what `score(provider) > 0.5` cannot
///
/// The reputation is configured so ONE delivery's speed reads straight off the score:
/// `alpha = 1.0` drops the EWMA blend, so `score == 0.4·speed + 0.6` with the
/// log-normalized `speed = clamp(ln(1+bytes_per_sec) / ln(1+reference_bps), 0, 1)`
/// (ADR 008 §Local Score Calculation). The upstream is throttled to serve the resume
/// leg over [`SLOW_RESUME`], so the honest `elapsed` spans at least that:
///
/// - CORRECT: the whole ~3,146,505-byte payload crosses over the throttled
///   `SLOW_RESUME = 3 s`, so `bytes_per_sec ≈ 1,048,835` (~1 MiB/s). At
///   `reference_bps = 1 GiB/s` (`1,073,741,824`, chosen — as the log curve
///   recommends — well above the throttled rate so the log gap is legible), that is
///   `speed = ln(1,048,836) / ln(1,073,741,825) ≈ 13.86319 / 20.79442 ≈ 0.66668`, so
///   `score ≈ 0.4·0.66668 + 0.6 ≈ 0.86667` — comfortably under the bound below.
/// - BUGGED: the ~3 s transfer is left out, so `elapsed` is sub-second. Even a
///   lenient 0.1 s bug-elapsed already yields `bytes_per_sec ≈ 31,465,050`,
///   `speed ≈ 0.83`, `score ≈ 0.932`; a realistic sub-10ms elapsed pins `speed`
///   near 1 and `score` near `1.0`. Either way the bugged score clears the bound below by a wide margin.
///
/// `> 0.5` — what the other top-up tests assert — passes both, so it cannot catch this.
#[tokio::test(flavor = "multi_thread")]
async fn a_slow_post_topup_delivery_scores_slow_not_instant() -> Result<()> {
    /// Long enough that the resumed leg's transfer dominates `elapsed`, so a score that
    /// still reads "fast" can only mean the transfer was left out of `elapsed`.
    const SLOW_RESUME: Duration = Duration::from_secs(3);
    /// 1 GiB/s — the production default reference (`DEFAULT_REFERENCE_BPS`), set
    /// explicitly here for a self-contained derivation. Picked well above the
    /// throttled resume's ~1 MiB/s so the log curve's gap between "throttled" and
    /// "saturated" reads clearly (see the derivation above).
    const REFERENCE_BPS: u64 = 1024 * 1024 * 1024;

    let payload = multi_interval_payload();
    let mut rep_config = LocalReputationConfig::default();
    // One delivery must move the score to exactly its interaction sample, so the speed
    // term is legible; the default 0.1 EWMA would compress both cases against neutral.
    rep_config.alpha = 1.0;
    rep_config.reference_bps = REFERENCE_BPS;

    let mut setup = TopUpSetup::honest(2 * RATE, 200 * RATE, true);
    setup.resume_delay = SLOW_RESUME;
    let fixture = top_up_fixture_multi_rep(vec![Arc::clone(&payload)], setup, rep_config).await?;

    let got = tokio::time::timeout(
        Duration::from_mins(1),
        pull(&fixture.origin, support::register_payload(payload.as_ref())),
    )
    .await
    .map_err(|_| anyhow::anyhow!("the recovery top-up pull never finished"))?
    .map_err(|e| anyhow::anyhow!("fetch: {e}"))?;
    anyhow::ensure!(
        matches!(got, Pulled::Filled),
        "a topped-up pull must deliver the blob, not NotFound"
    );
    let bytes =
        support::fetch_blob(&fixture.engine, support::register_payload(payload.as_ref())).await?;
    anyhow::ensure!(
        bytes.as_ref() == payload.as_slice(),
        "the resumed pull delivered {} bytes, expected {}",
        bytes.len(),
        payload.len()
    );

    // The pull DID top up and complete — the same path the headline test drives.
    assert_counter(&fixture.metrics, "node_pull_recovery_step_total", 1)?;
    assert_counter(&fixture.metrics, "node_pull_corruption_total", 0)?;
    assert_counter(&fixture.metrics, "node_pull_unreachable_total", 0)?;

    // The delivery scored, so the speed term is live (`score > 0.6` means `speed > 0`).
    // The bound that matters: the throttled resume gives an HONEST `elapsed` a
    // log-curve speed of ≈0.66668, i.e. `score ≈ 0.86667` (derived above). The bug
    // leaves the transfer out, which gives a sub-second `elapsed` whose
    // log-curve speed is ≥0.83 even under a lenient 0.1 s assumption (score ≥0.93),
    // and near 1.0 for a realistic sub-10ms elapsed. 0.90 sits with clear margin
    // above the honest score and below every bugged one.
    let score = fixture.local_rep.score(fixture.provider);
    anyhow::ensure!(
        score > 0.6,
        "a completed delivery must credit correctness+reachability, got {score}"
    );
    anyhow::ensure!(
        score < 0.90,
        "a slow post-top-up delivery must score slow; a score of {score} means the resume \
         leg's transfer was wrongly excluded from `elapsed` (folded into `paid_wait`) — #1602"
    );

    fixture.shutdown().await?;
    Ok(())
}

/// The money assertion: resuming after a top-up must not re-buy the prefix.
///
/// The persisted watermark is lane-cumulative WIRE bytes, so the whole pull's
/// spend is directly comparable to what ONE bao encoding of the blob costs. A naive
/// `byte_offset = 0` restart bills roughly twice that, and fails the upper bound
/// loudly.
///
/// The bounds are asymmetric on purpose:
///
/// - the LOWER bound is the wire cost of the whole blob. Falling under it means
///   content was delivered that no voucher covered — an under-pay, free bandwidth
///   taken from the upstream. Computed in WIRE bytes, not content: a content-sized
///   floor would pass while the bao proof overhead went unbilled, which is exactly
///   the mistake `content_paid_frontier` exists to prevent.
/// - the UPPER bound allows the resumed leg's re-sent root->offset proof path,
///   strictly under one chunk group of re-fetched content — the bounded, deliberate
///   over-pay of resuming at a group boundary — and the one interval of credit the
///   payer fronted before the refusal. It does NOT allow a second copy of the
///   blob.
#[tokio::test(flavor = "multi_thread")]
async fn the_resumed_leg_does_not_re_pay_for_delivered_bytes() -> Result<()> {
    let payload = multi_interval_payload();
    let total_bytes = u64::try_from(payload.len()).unwrap_or(u64::MAX);
    let fixture = top_up_fixture(
        Arc::clone(&payload),
        TopUpSetup::honest(2 * RATE, 200 * RATE, true),
    )
    .await?;

    let got = tokio::time::timeout(
        Duration::from_mins(1),
        pull(&fixture.origin, support::register_payload(payload.as_ref())),
    )
    .await
    .map_err(|_| anyhow::anyhow!("the recovery top-up pull never finished"))?
    .map_err(|e| anyhow::anyhow!("fetch: {e}"))?;
    anyhow::ensure!(
        matches!(got, Pulled::Filled),
        "the pull must have completed for its spend to mean anything"
    );

    let log = progress_log(&fixture.recorded)?;
    let (_, billed_wire, _) = log
        .last()
        .copied()
        .ok_or_else(|| anyhow::anyhow!("a paid pull must have persisted a watermark"))?;
    let billed_wire = u64::try_from(billed_wire).unwrap_or(u64::MAX);

    let whole_blob_wire = u64::try_from(honest_bao_wire_from(&payload, 0)?.len()).unwrap_or(0);
    // The resumed leg re-sends a proof path from the root down to its offset. Bounded
    // by the whole tree's proof overhead, which is `wire - content`.
    let proof_slack = whole_blob_wire.saturating_sub(total_bytes);
    // The payer fronts one interval of credit (ADR 003 § Credit Window). The
    // upstream refuses that prepayment for want of deposit, the payer forgets
    // it, and the resumed leg pays for the interval again, so the bound allows
    // one interval on top.
    let ceiling = whole_blob_wire
        .saturating_add(proof_slack)
        .saturating_add(decdn_cache::CHUNK_GROUP_BYTES)
        .saturating_add(CHUNK_BYTES);

    anyhow::ensure!(
        billed_wire >= whole_blob_wire,
        "UNDER-PAY: billed {billed_wire} wire bytes for a blob whose single encoding costs \
         {whole_blob_wire}. Content was delivered that no voucher covered — resuming past the \
         PAID frontier instead of at it"
    );
    anyhow::ensure!(
        billed_wire <= ceiling,
        "DOUBLE-PAY: billed {billed_wire} wire bytes, but one encoding costs {whole_blob_wire} \
         and the resume slack allows at most {ceiling}. The resumed leg re-bought the prefix — \
         which is what resuming from zero does"
    );

    fixture.shutdown().await?;
    Ok(())
}

/// An upstream that refuses every voucher while OUR ledger still covers it buys
/// at most one funding recovery step, never a stream of them.
///
/// The progress rule bounds the step count (ADR 003 § Funding recovery): the
/// first step is free, and each further step needs a byte verified since the
/// last one. An upstream that verifies nothing gets one step, then the fill
/// ends funding needed, so it cannot make a node escrow USDC on demand.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_crying_poverty_gets_one_recovery_step_and_no_more() -> Result<()> {
    let payload = multi_interval_payload();
    // The buyer's pool is funded far beyond the whole blob, so nothing the upstream
    // can say about our deposit is true, but its ceiling is set to refuse the very
    // first voucher anyway.
    let fixture = top_up_fixture(
        Arc::clone(&payload),
        TopUpSetup {
            initial_micro_usdc: 10_000 * RATE,
            working_micro_usdc: 20_000 * RATE,
            funds: true,
            landing_cap_micro_usdc: None,
            ceiling_micro_usdc: Some(0),
            resume_delay: Duration::ZERO,
        },
    )
    .await?;

    let got = tokio::time::timeout(
        Duration::from_mins(1),
        pull(&fixture.origin, support::register_payload(payload.as_ref())),
    )
    .await
    .map_err(|_| anyhow::anyhow!("the pull never ended"))?
    .map_err(|e| anyhow::anyhow!("fetch: {e}"))?;
    anyhow::ensure!(
        matches!(got, Pulled::Missed),
        "a refused pull must not surface bytes"
    );

    let log = topup_log(&fixture.opener)?;
    anyhow::ensure!(
        log.len() <= 1,
        "an upstream that verifies no byte must buy at most one recovery step, got {log:?}"
    );
    assert_counter(
        &fixture.metrics,
        "node_pull_recovery_step_total",
        u64::try_from(log.len())?,
    )?;

    fixture.shutdown().await?;
    Ok(())
}

/// A top-up that lands but adds no headroom ends the pull instead of looping.
///
/// Retrying on an unchanged deposit exhausts at exactly the same offset, so the loop
/// would spin against a wall while a client waits.
#[tokio::test(flavor = "multi_thread")]
async fn a_topup_that_adds_no_headroom_ends_the_pull() -> Result<()> {
    let payload = multi_interval_payload();
    let fixture = top_up_fixture(
        Arc::clone(&payload),
        TopUpSetup::honest(2 * RATE, 200 * RATE, false),
    )
    .await?;

    let got = tokio::time::timeout(
        Duration::from_mins(1),
        pull(&fixture.origin, support::register_payload(payload.as_ref())),
    )
    .await
    .map_err(|_| anyhow::anyhow!("an unfundable pull must not hang"))?
    .map_err(|e| anyhow::anyhow!("fetch: {e}"))?;
    anyhow::ensure!(
        matches!(got, Pulled::Missed),
        "an unfundable pull must not surface bytes"
    );

    let log = topup_log(&fixture.opener)?;
    anyhow::ensure!(
        log.len() == 1,
        "the funding attempt must be made exactly once, then abandoned — got {log:?}"
    );
    assert_counter(&fixture.metrics, "node_pull_recovery_step_total", 0)?;
    assert_counter(&fixture.metrics, "node_pull_recovery_step_refused_total", 1)?;

    fixture.shutdown().await?;
    Ok(())
}

/// A landing that falls short of the owed debt ends the fill "funding needed"
/// after exactly one recovery step (ADR 003 § Funding recovery).
///
/// The initial deposit covers two MiB at `RATE`. The upstream sends only
/// against the stream's credit, so it refuses the third MiB's reveal and the fill
/// stops after two MiB. The step's landing covers one MiB. The next leg pays the
/// rest in one voucher that also folds the third MiB's reveal, which the raised
/// deposit still cannot cover, so the upstream refuses it. No byte was verified
/// since the step, so the progress rule allows no second step and the fill ends.
/// The store holds only the paid bytes, and the lane's books stop at the three
/// MiB its reveals released: the tail stays owed.
#[tokio::test(flavor = "multi_thread")]
async fn a_landing_short_of_the_owed_debt_ends_the_fill_after_one_step() -> Result<()> {
    let payload = multi_interval_payload();
    let hash = support::register_payload(payload.as_ref());
    let initial = 2 * RATE;
    let cap = RATE;
    let fixture = top_up_fixture(
        Arc::clone(&payload),
        TopUpSetup {
            landing_cap_micro_usdc: Some(cap),
            ..TopUpSetup::honest(initial, 200 * RATE, true)
        },
    )
    .await?;

    let got = tokio::time::timeout(Duration::from_mins(1), pull(&fixture.origin, hash))
        .await
        .map_err(|_| anyhow::anyhow!("an underfunded pull must not hang"))?
        .map_err(|e| anyhow::anyhow!("fetch: {e}"))?;
    anyhow::ensure!(
        matches!(got, Pulled::Missed),
        "a landing short of the owed debt ends the fill funding needed, got {got:?}"
    );

    let log = topup_log(&fixture.opener)?;
    anyhow::ensure!(log.len() == 1, "exactly one step, got {log:?}");
    assert_counter(&fixture.metrics, "node_pull_recovery_step_total", 1)?;
    anyhow::ensure!(
        read_deposit(&fixture.opener.deposit)? == U256::from(initial + cap),
        "the one step raises the deposit by exactly what landed"
    );

    // The upstream sends only against the stream's credit, so the store holds
    // what the deposit paid for before the refusals, and not the whole blob.
    anyhow::ensure!(
        !fixture.engine.present_ranges(hash).await?.is_complete(),
        "an upstream that sends only paid bytes leaves the unpaid tail out of the store"
    );

    // The lane's books hold the three MiB its reveals released: a released
    // preimage cannot be taken back, and the upstream's refusal rewinds the
    // closing voucher sent after it. The refused re-bill rewinds too, so the
    // books stop short of the whole blob's price and the tail stays owed.
    let paid = progress_log(&fixture.recorded)?
        .iter()
        .map(|(_, _, amount)| *amount)
        .max()
        .unwrap_or(U256::ZERO);
    anyhow::ensure!(
        paid == U256::from(3 * RATE),
        "the lane must hold the three released MiB and leave the tail owed: paid {paid}"
    );

    fixture.shutdown().await?;
    Ok(())
}

/// A top-up that lands SHORT of its request (#2012): the pull keeps the headroom that
/// landed and spends it, first on the owed tail and then on new bytes, and the
/// pull completes.
///
/// The initial deposit covers two MiB at `RATE`. Each capped landing covers two
/// more: the owed third MiB and the last 777 bytes.
#[tokio::test(flavor = "multi_thread")]
async fn a_short_landing_keeps_what_landed_and_completes_the_pull() -> Result<()> {
    let payload = multi_interval_payload();
    let initial = 2 * RATE;
    let cap = 2 * RATE;
    let fixture = top_up_fixture(
        Arc::clone(&payload),
        TopUpSetup {
            landing_cap_micro_usdc: Some(cap),
            ..TopUpSetup::honest(initial, 200 * RATE, true)
        },
    )
    .await?;

    let got = tokio::time::timeout(
        Duration::from_mins(1),
        pull(&fixture.origin, support::register_payload(payload.as_ref())),
    )
    .await
    .map_err(|_| anyhow::anyhow!("an underfunded pull must not hang"))?
    .map_err(|e| anyhow::anyhow!("fetch: {e}"))?;
    anyhow::ensure!(
        matches!(got, Pulled::Filled),
        "the short landing must carry the pull to the end"
    );

    let log = topup_log(&fixture.opener)?;
    anyhow::ensure!(!log.is_empty(), "the pull needs a landing, got none");
    let steps = u64::try_from(log.len())?;
    anyhow::ensure!(
        read_deposit(&fixture.opener.deposit)? == U256::from(initial + cap * steps),
        "each short landing must raise the deposit by exactly what landed"
    );
    let paid = progress_log(&fixture.recorded)?
        .iter()
        .map(|(_, _, amount)| *amount)
        .max()
        .unwrap_or(U256::ZERO);
    anyhow::ensure!(
        paid > U256::from(initial),
        "the pull must spend the headroom the landing added: paid {paid}"
    );
    assert_counter(&fixture.metrics, "node_pull_recovery_step_total", steps)?;

    fixture.shutdown().await?;
    Ok(())
}

/// A pool that already holds its working deposit, refused by an upstream whose
/// chain watcher has not seen that deposit yet, settles instead of ending
/// "funding needed": the step escrows nothing, the settle window asks the
/// upstream again, and the pull completes once the upstream catches up.
#[tokio::test(flavor = "multi_thread")]
async fn a_full_pool_refused_by_a_stale_upstream_settles_then_is_served() -> Result<()> {
    let payload = multi_interval_payload();
    let fixture = top_up_fixture(
        Arc::clone(&payload),
        TopUpSetup {
            // The upstream enforces two MiB of the 200 the pool holds.
            ceiling_micro_usdc: Some(2 * RATE),
            ..TopUpSetup::honest(200 * RATE, 100 * RATE, true)
        },
    )
    .await?;
    // The upstream catches up as soon as the refused leg has recorded its
    // progress. The refused leg verified every byte before its refusal, so the
    // re-ask after the settle step is the pull's last chance: the catch-up
    // must land before it. The step and the re-ask both follow the record.
    let ceiling = Arc::clone(&fixture.opener.ceiling);
    let recorded = Arc::clone(&fixture.recorded);
    let catch_up = tokio::spawn(async move {
        while recorded.lock().map_or(true, |log| log.is_empty()) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        if let Ok(mut ceiling) = ceiling.lock() {
            *ceiling = U256::from(200 * RATE);
        }
    });

    let got = tokio::time::timeout(
        Duration::from_mins(1),
        pull(&fixture.origin, support::register_payload(payload.as_ref())),
    )
    .await
    .map_err(|_| anyhow::anyhow!("a settling pull must not hang"))?
    .map_err(|e| anyhow::anyhow!("fetch: {e}"))?;
    catch_up.await?;
    anyhow::ensure!(
        matches!(got, Pulled::Filled),
        "the upstream serves once it sees the deposit"
    );
    anyhow::ensure!(
        topup_log(&fixture.opener)?.is_empty(),
        "a full pool escrows nothing"
    );
    // The one step was the settle.
    assert_counter(&fixture.metrics, "node_pull_recovery_step_total", 1)?;

    fixture.shutdown().await?;
    Ok(())
}

/// `buyer_working_deposit_micro_usdc = 0` turns the funding recovery step's
/// top-up off, the same sentinel the low-water refill honours. An operator who turns
/// top-ups off must not have one performed on their behalf.
#[tokio::test(flavor = "multi_thread")]
async fn a_zero_working_deposit_never_funds_a_pull() -> Result<()> {
    let payload = multi_interval_payload();
    let fixture =
        top_up_fixture(Arc::clone(&payload), TopUpSetup::honest(2 * RATE, 0, true)).await?;

    let got = tokio::time::timeout(
        Duration::from_mins(1),
        pull(&fixture.origin, support::register_payload(payload.as_ref())),
    )
    .await
    .map_err(|_| anyhow::anyhow!("the pull never ended"))?
    .map_err(|e| anyhow::anyhow!("fetch: {e}"))?;
    anyhow::ensure!(
        matches!(got, Pulled::Missed),
        "with top-up disabled an exhausted pull must fail, not fund itself"
    );
    anyhow::ensure!(
        topup_log(&fixture.opener)?.is_empty(),
        "a zero working deposit must not escrow anything"
    );

    fixture.shutdown().await?;
    Ok(())
}

/// Two CONCURRENT pulls on one lane, one of them resuming across a top-up: the
/// resume frontier must never overshoot the bytes that pull actually decoded
/// (#1600 review).
///
/// The payment watermark belongs to the LANE, and the ledger is shared with every
/// concurrent pull on the lane (`BuyerLedgers`), so the other pull's vouchers move the
/// lane's paid watermark past what this pull decoded. `decdn_client::driver::drive`
/// therefore resumes at `delivered_frontier`, the contiguous verified bytes this pull's
/// store holds, and never at the lane's watermark. A resume from the watermark would
/// splice the resumed leg at the wrong position and leave a hole.
///
/// Concurrency makes the interleaving nondeterministic, so this cannot pin WHICH
/// pull exhausts first; both orderings must assemble both blobs exactly.
#[tokio::test(flavor = "multi_thread")]
async fn concurrent_pulls_resume_at_their_own_frontier_not_the_lanes() -> Result<()> {
    // Four chunks of content per blob: large enough that the payer's pay-ahead
    // window (floored at one chunk plus the verify lag) cannot front the whole
    // payload, so real proofs come due mid-pull.
    let len = usize::try_from(CHUNK_BYTES).unwrap_or(usize::MAX) * 4 + 777;
    let payload_a: Arc<Vec<u8>> = Arc::new(
        (0..len)
            .map(|i| u8::try_from(i % 249).unwrap_or(0))
            .collect(),
    );
    let payload_b: Arc<Vec<u8>> = Arc::new(
        (0..len)
            .map(|i| u8::try_from(i % 247).unwrap_or(1))
            .collect(),
    );
    let hash_a = support::register_payload(payload_a.as_ref());
    let hash_b = support::register_payload(payload_b.as_ref());
    anyhow::ensure!(hash_a != hash_b, "fixtures must be distinct blobs");

    // The initial deposit funds roughly six wire intervals — enough for real
    // progress on both streams, but well short of the combined ~eight intervals the
    // two 4-interval blobs cost together, so the combined spend of the two
    // concurrent pulls exhausts it mid-blob, with real delivered-and-paid bytes on
    // BOTH streams behind the rejection. The working deposit is large enough for
    // both to finish afterward.
    let fixture = top_up_fixture_multi(
        vec![Arc::clone(&payload_a), Arc::clone(&payload_b)],
        TopUpSetup::honest(6 * RATE, 400 * RATE, true),
    )
    .await?;

    let (got_a, got_b) = tokio::time::timeout(Duration::from_mins(2), async {
        tokio::join!(
            Box::pin(pull(&fixture.origin, hash_a)),
            Box::pin(pull(&fixture.origin, hash_b)),
        )
    })
    .await
    .map_err(|_| {
        anyhow::anyhow!(
            "concurrent top-up pulls never finished within 2m — likely stalled frontier or \
             wedge; topups={:?} pending={} stalled={} timeout={}",
            topup_log(&fixture.opener).unwrap_or_default(),
            counter_value(&fixture.metrics, "node_pull_pool_open_pending_total").unwrap_or(0),
            counter_value(&fixture.metrics, "node_pull_stalled_total").unwrap_or(0),
            counter_value(&fixture.metrics, "node_pull_timeout_total").unwrap_or(0)
        )
    })?;

    let got_a = got_a.map_err(|e| anyhow::anyhow!("fetch A: {e}"))?;
    anyhow::ensure!(
        matches!(&got_a, Pulled::Filled),
        "pull A returned {got_a:?} (expected Filled); a frontier overshoot past the \
         delivered bytes splices a gap and surfaces NotFound after the hash check, while a \
         stalled/timeout budget expiry leaves topup_log empty — got topups={:?} stalled={} \
         pending={}",
        topup_log(&fixture.opener).unwrap_or_default(),
        counter_value(&fixture.metrics, "node_pull_stalled_total").unwrap_or(0),
        counter_value(&fixture.metrics, "node_pull_pool_open_pending_total").unwrap_or(0)
    );
    let bytes_a = support::fetch_blob(&fixture.engine, hash_a).await?;
    let got_b = got_b.map_err(|e| anyhow::anyhow!("fetch B: {e}"))?;
    anyhow::ensure!(
        matches!(&got_b, Pulled::Filled),
        "pull B returned {got_b:?} (expected Filled); a frontier overshoot past the \
         delivered bytes splices a gap and surfaces NotFound after the hash check, while a \
         stalled/timeout budget expiry leaves topup_log empty — got topups={:?} stalled={} \
         pending={}",
        topup_log(&fixture.opener).unwrap_or_default(),
        counter_value(&fixture.metrics, "node_pull_stalled_total").unwrap_or(0),
        counter_value(&fixture.metrics, "node_pull_pool_open_pending_total").unwrap_or(0)
    );
    let bytes_b = support::fetch_blob(&fixture.engine, hash_b).await?;
    // EXACT bytes, which is the whole point: an overshot frontier assembles a blob
    // with a gap where the truncate could not rewind, and the engine's hash check
    // turns that into a NotFound (caught above) — never silently wrong bytes.
    anyhow::ensure!(bytes_a.as_ref() == payload_a.as_slice(), "pull A corrupted");
    anyhow::ensure!(bytes_b.as_ref() == payload_b.as_slice(), "pull B corrupted");

    // At least one pull must actually have crossed the ceiling and funded — else
    // the deposit sizing degenerated and this test stopped exercising the resume.
    anyhow::ensure!(
        !topup_log(&fixture.opener)?.is_empty(),
        "the initial deposit was never exhausted; the test no longer covers the resume path"
    );

    fixture.shutdown().await?;
    Ok(())
}

/// A working deposit too small for the whole blob funds it over several
/// recovery steps (ADR 003 § Funding recovery): each step restores three MiB of
/// headroom, the pull verifies new bytes with it, and the progress rule allows
/// the next step. The fill counts the bytes its store gained, so a re-billed
/// byte counts nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_long_pull_recovers_again_after_verified_progress() -> Result<()> {
    // ~10 chunks of wire, so the whole blob costs ~10x RATE. The initial
    // deposit funds two, and each step restores headroom to three more.
    let len = usize::try_from(MB_BYTES).unwrap_or(usize::MAX) * 9 + 777;
    let payload: Arc<Vec<u8>> = Arc::new(
        (0..len)
            .map(|i| u8::try_from(i % 253).unwrap_or(0))
            .collect(),
    );
    let fixture = top_up_fixture(
        Arc::clone(&payload),
        TopUpSetup::honest(2 * RATE, 3 * RATE, true),
    )
    .await?;

    let got = tokio::time::timeout(
        Duration::from_mins(1),
        pull(&fixture.origin, support::register_payload(payload.as_ref())),
    )
    .await
    .map_err(|_| anyhow::anyhow!("a pull funded step by step must not loop forever"))?
    .map_err(|e| anyhow::anyhow!("fetch: {e}"))?;
    anyhow::ensure!(
        matches!(got, Pulled::Filled),
        "each step paid for new bytes, so the steps carry the pull to the end"
    );

    let log = topup_log(&fixture.opener)?;
    anyhow::ensure!(
        log.len() >= 2,
        "a blob past one working deposit needs more than one step, got {log:?}"
    );
    assert_counter(
        &fixture.metrics,
        "node_pull_recovery_step_total",
        u64::try_from(log.len())?,
    )?;

    fixture.shutdown().await?;
    Ok(())
}

// ===========================================================================
// ADR 041 — buy-side serve-economics gate + warming allowance.
// ===========================================================================

/// Provision B's `NodeOrigin` exactly like [`build_origin_with_discovery_caches`] but
/// with a caller-chosen ADR 041 serve-economics policy, operator fee-share, base
/// sell rate, and a SHARED [`decdn_node::warming_allowance::WarmingAllowance`] the
/// test seeds/spends before the miss. Live open + fresh caches, single provider.
/// `frequency_estimator` lets a test pin the `margin` policy's heat input
/// directly (standing in for the real observe-on-serve heat signal) instead of
/// driving real traffic to raise it; `None` reads cold (heat 0) like production
/// with no admission/eviction policy consuming an estimator.
#[allow(clippy::too_many_arguments, clippy::expect_used)]
async fn build_origin_economics(
    ep_b: &iroh::Endpoint,
    b_dht: DhtNodeId,
    buyer: Arc<dyn PoolOpener>,
    local_rep: &Arc<LocalReputation>,
    metrics: &Arc<Metrics>,
    providers: Vec<DhtNodeId>,
    serve_economics: Arc<dyn decdn_node::serve_economics::ServeEconomicsPolicy>,
    operator_bps: u16,
    sell_rate_base: u64,
    warming: Arc<decdn_node::warming_allowance::WarmingAllowance>,
    frequency_estimator: Option<Arc<dyn decdn_cache::FrequencyEstimator>>,
) -> (NodeOrigin, CacheEngine, tempfile::TempDir) {
    let participants = ConfigParticipatingSet::new(providers.iter().copied().collect());
    let mut dir = HashMap::new();
    dir.insert(U256::ZERO, providers);
    let (engine, engine_tmp) = throwaway_engine()
        .await
        .expect("throwaway engine for the economics fixture");
    let origin = NodeOrigin::new();
    origin.provision(NodeOriginDeps {
        endpoint: ep_b.clone(),
        connections: decdn_client::Connections::with_options(
            ep_b.clone(),
            decdn_protocol::ALPN_CLIENT,
            Some(tokio::runtime::Handle::current()),
            None,
        ),
        dht_connections: decdn_client::Connections::with_options(
            ep_b.clone(),
            decdn_protocol::ALPN_DHT,
            Some(tokio::runtime::Handle::current()),
            None,
        ),
        routing_table: Arc::new(Mutex::new(RoutingTable::new(b_dht))),
        record_store: empty_record_store(),
        participating_set: Arc::new(participants) as Arc<dyn ParticipatingSet>,
        attestations: test_support::self_signing(),
        origin_directory: Arc::new(StaticOriginDirectory::new(dir)) as Arc<dyn OriginDirectory>,
        buyer,
        buyer_pool: buyer_pool(),
        self_id: b_dht,
        stream_domain: stream_domain(),
        bind_domain: binding_dom(),
        local_rep: Arc::clone(local_rep),
        negative_cache: NegativeCandidateCache::new(),
        candidate_cache: CandidateCache::new(),
        metrics: Arc::clone(metrics),
        registry_regions: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
        config: NodeOriginConfig {
            open_fanout: 5,
            // Generous by intent, like [`DEFAULT_TEST_PULL_DEADLINES`]: a loaded
            // runner must not end a pull this fixture is not measuring.
            pull_timeout: DEFAULT_TEST_PULL_DEADLINES.0,
            stall_window: DEFAULT_TEST_PULL_DEADLINES.1,
            min_throughput_bps: 0,
            max_blob_size_bytes: 0,
            max_rate_per_mb: 0,
            upstream_pool_refresh: Duration::from_millis(50),
            lookup: decdn_node::dht::LookupConfig::default(),
            serve_economics,
            operator_shares: decdn_node::fee_shares::OperatorShares::new(operator_bps),
            frequency_estimator,
            sell_rate_base,
            warming,
        },
        ledgers: Arc::new(decdn_node::buyer_ledgers::BuyerLedgers::default()),
        wedged_providers: Arc::new(std::sync::Mutex::new(std::collections::HashMap::new())),
        engine: engine.clone(),
    });
    (origin, engine, engine_tmp)
}

// ===========================================================================
// ADR 041 — integration + adversarial coverage.
// ===========================================================================

/// A frequency estimator pinned to one fixed value, so a test can drive the
/// `margin` policy's heat input directly (`N̂ = clamp(round(discount·heat), 1,
/// n_max)`) rather than having to generate enough real observe-on-serve traffic
/// to earn it. Standing in for "heat is already this high", not a production
/// shortcut — the production rule (heat rises only from real serves) is
/// untouched by this fixture.
#[derive(Debug)]
struct FixedHeat(u32);

impl decdn_cache::FrequencyEstimator for FixedHeat {
    fn observe(&self, _hash: Hash) {}

    fn estimate(&self, _hash: Hash) -> u32 {
        self.0
    }
}

/// Attack A (over-market loss bound): a malicious upstream quotes AT the
/// `margin` policy's amortized ceiling itself, with `heat` pinned (via
/// [`FixedHeat`], standing in for the real observe-on-serve heat signal) so `N̂ =
/// n_max`. At exactly that price the buy is NOT flagged speculative — the quote
/// sits AT the amortized floor, not above it — so the warming allowance is
/// never touched by this buy at all. That untracked zone is exactly what this
/// test bounds directly against the real ledger, rather than against
/// `WarmingAllowance` state that the attack never reaches.
///
/// Only ONE resale is realized (one downstream client fetch), so the buyer's
/// measured loss — what B paid A minus the operator margin B recovered on that
/// one resale — must not exceed `(operator_bps / 10_000) · P_sell · (n_max − 1)`
/// per whole MB of wire delivered: the gap between paying for `n_max` expected
/// resales (the heat-implied justification for the price) and recovering the
/// margin of just one.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::expect_used, clippy::too_many_lines)]
async fn attack_a_over_market_loss_is_bounded() -> Result<()> {
    const N_MAX: u32 = 64;
    const DISCOUNT_BPS: u32 = 5000;
    // round(0.5 * 128) == 64 == N_MAX: pins N_hat exactly at the clamp ceiling.
    const HEAT: u32 = 128;
    const OP_BPS: u16 = 6000;
    // P_sell per MB. Kept well under `MAX_RATE_PER_MB` (1000) so the amortized
    // ceiling below stays a quotable wire rate: the attack quotes AT that
    // ceiling, so it must be <= the wire cap or the quote could never be signed.
    const SELL: u64 = 25;
    // amortized = op_bps * n_max * sell / 10_000 — the ceiling a malicious
    // upstream can quote AT without ever tripping the speculative flag.
    // = 6000 * 64 * 25 / 10_000 = 960, under the 1000 wire cap.
    const QUOTE_A: u64 = (OP_BPS as u64) * (N_MAX as u64) * SELL / 10_000;
    const LEDGER_DEPOSIT: u64 = 1_000_000_000;

    let payload = vec![0xADu8; PAYLOAD_LEN];
    let hash = support::register_payload(&payload);
    let total_bytes = u64::try_from(PAYLOAD_LEN).unwrap_or(u64::MAX);

    // --- Node A: the malicious upstream, quoting the ceiling exactly. -------
    let (cache_a, hash_a, _tmp_a) = cache_with_blob(&payload).await?;
    anyhow::ensure!(hash_a == hash, "fixture hash mismatch");
    let a_sk = fresh_key();
    let a_id = a_sk.public();
    let a_eth = Arc::new(PrivateKeySigner::random());
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let ab_pool_id = B256::repeat_byte(0xA9);
    let store_a = Arc::new(MemoryPoolStateStore::new());
    store_a.record(&LaneState::hydrate(
        ab_pool_id,
        b_buyer.address(),
        a_eth.address(),
        U256::from(LEDGER_DEPOSIT),
        u64::MAX,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    ))?;
    let a_metrics = Arc::new(Metrics::new());
    let a_limiter = permissive_limiter(&a_metrics);
    let domains = HandlerDomains {
        stream_dom: stream_domain(),
        voucher: voucher_dom(),
        binding: binding_dom(),
    };
    let handler_a = build_handler_full(
        a_id,
        &a_eth,
        &a_metrics,
        a_limiter,
        cache_a,
        store_a as Arc<dyn PoolStateStore>,
        QUOTE_A,
        &domains,
        16,
    )?;
    let (ep_a, addr_a) = local_endpoint(a_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let task_a = spawn_a_server(ep_a.clone(), handler_a);

    // --- Node B: buys via NodeOrigin with heat pinned to N_MAX. -------------
    let b_sk = fresh_key();
    let b_id = b_sk.public();
    let (ep_b, addr_b) = local_endpoint(b_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    learn_addr(&ep_b, EndpointAddr::new(a_id).with_ip_addr(addr_a)).await?;

    let local_rep = Arc::new(LocalReputation::new(LocalReputationConfig::default())?);
    let b_metrics = Arc::new(Metrics::new());
    let providers = vec![DhtNodeId::from_bytes(*a_id.as_bytes())];
    let warming = Arc::new(decdn_node::warming_allowance::WarmingAllowance::new(
        LEDGER_DEPOSIT,
        0,
    ));
    let serve_economics = Arc::new(decdn_node::serve_economics::MarginPolicy::new(
        DISCOUNT_BPS,
        N_MAX,
    )) as Arc<dyn decdn_node::serve_economics::ServeEconomicsPolicy>;
    let recorded: Arc<Mutex<Vec<ProgressEntry>>> = Arc::new(Mutex::new(Vec::new()));
    let buyer = Arc::new(StubOpener {
        pool_id: ab_pool_id,
        deposit: U256::from(LEDGER_DEPOSIT),
        signer: Arc::clone(&b_buyer),
        voucher_domain: voucher_dom(),
        recorded: Arc::clone(&recorded),
    }) as Arc<dyn PoolOpener>;
    let (origin, engine, _engine_tmp) = build_origin_economics(
        &ep_b,
        DhtNodeId::from_bytes(*b_id.as_bytes()),
        buyer,
        &local_rep,
        &b_metrics,
        providers,
        serve_economics,
        OP_BPS,
        SELL,
        Arc::clone(&warming),
        Some(Arc::new(FixedHeat(HEAT)) as Arc<dyn decdn_cache::FrequencyEstimator>),
    )
    .await;

    // The pull leg runs the FULL buy and admits the bytes into B's cache —
    // needed here so the downstream resale below actually has something to
    // serve.
    let bought = tokio::time::timeout(Duration::from_secs(20), pull(&origin, hash))
        .await
        .map_err(|_| anyhow::anyhow!("origin fetch never returned"))?
        .map_err(|e| anyhow::anyhow!("origin fetch: {e}"))?;
    anyhow::ensure!(
        matches!(bought, Pulled::Filled),
        "the attack quotes AT the ceiling; the gate must admit it, got {bought:?}"
    );
    anyhow::ensure!(
        support::fetch_blob(&engine, hash).await?.as_ref() == payload.as_slice(),
        "B's cache must hold the bought bytes"
    );

    // --- Downstream: ONE real client resells the blob at market. ------------
    let b_eth = Arc::new(PrivateKeySigner::random());
    let client_signer = Arc::new(PrivateKeySigner::random());
    let b_pool_id = B256::repeat_byte(0xB9);
    let store_b = Arc::new(MemoryPoolStateStore::new());
    let b_lane = decdn_incentive::LaneKey {
        pool_id: b_pool_id,
        signer: client_signer.address(),
        provider: b_eth.address(),
    };
    store_b.record(&LaneState::hydrate(
        b_pool_id,
        client_signer.address(),
        b_eth.address(),
        U256::from(LEDGER_DEPOSIT),
        u64::MAX,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    ))?;
    let handler_b = build_handler_full_configured(
        b_id,
        &b_eth,
        &b_metrics,
        permissive_limiter(&b_metrics),
        engine,
        store_b.clone() as Arc<dyn PoolStateStore>,
        SELL,
        &domains,
        16,
        |deps| {
            deps.warming_credit = Arc::new(
                decdn_node::warming_allowance::DirectWarmingCreditSink::new(Arc::clone(&warming)),
            );
            support::set_operator_shares(deps, decdn_node::fee_shares::OperatorShares::new(OP_BPS));
        },
    )?;
    let task_b = spawn_server(ep_b.clone(), handler_b);

    let client_sk = fresh_key();
    let client_id = client_sk.public();
    let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;
    let target_b = EndpointAddr::new(b_id).with_ip_addr(addr_b);
    let binding = decdn_client::sign_client_binding(
        &client_signer,
        B256::from(*client_id.as_bytes()),
        &binding_dom(),
    )?;
    let ctx_client_to_b = PoolContext {
        pool_id: b_pool_id,
        provider: b_eth.address(),
        deposit: U256::from(LEDGER_DEPOSIT),
        client_signer: Arc::clone(&client_signer),
        voucher_domain: voucher_dom(),
        prior_bytes_delivered: U256::ZERO,
        prior_amount: U256::ZERO,
        client_binding: Some(binding),
        capability: None,
    };
    let got = decdn_client::stream_fetch(
        &client_ep,
        target_b,
        &ctx_client_to_b,
        &stream_domain(),
        *hash.as_bytes(),
        0,
        now_us(),
        Duration::from_secs(20),
    )
    .await?;
    anyhow::ensure!(got.as_ref() == payload.as_slice(), "resale bytes mismatch");

    // --- Measure: what B paid A, vs. the margin it recovered on the resale. --
    let paid_out = progress_log(&recorded)?
        .last()
        .copied()
        .map(|(_, _, amount)| amount)
        .ok_or_else(|| anyhow::anyhow!("B never recorded a payment to A"))?;
    let paid_in = store_b
        .get(b_lane)?
        .ok_or_else(|| anyhow::anyhow!("B<->client lane vanished"))?
        .last_amount();
    let margin_recovered = paid_in.saturating_mul(U256::from(OP_BPS)) / U256::from(10_000u64);
    let loss = paid_out.saturating_sub(margin_recovered);

    let wire = support::bao_wire_len_whole(total_bytes);
    let mb_wire = wire.div_ceil(MB_BYTES);
    let bound = U256::from(OP_BPS) * U256::from(SELL) * U256::from(u64::from(N_MAX) - 1)
        / U256::from(10_000u64)
        * U256::from(mb_wire);
    anyhow::ensure!(
        loss <= bound,
        "Attack A loss bound violated: paid_out {paid_out}, paid_in {paid_in}, margin \
         recovered {margin_recovered}, measured loss {loss} > bound {bound} \
         (op_bps/10_000 * sell * (n_max-1) * {mb_wire} MB)"
    );
    // Sanity: the attack IS lossy — else the bound above is vacuous.
    anyhow::ensure!(
        loss > U256::ZERO,
        "the attack must be genuinely lossy for the bound above to mean anything, \
         got paid_out {paid_out}, margin_recovered {margin_recovered}"
    );

    shutdown([task_a, task_b], [&client_ep, &ep_b, &ep_a]).await?;
    Ok(())
}

/// One ADR 041 Attack-B cycle: source `a_sk` (its identity persists across
/// calls that clone the same key in, so its warming bucket persists too) holds
/// a blob distinguished by `salt` (distinct content ⇒ distinct hash and pool
/// ids), quoted at `quote`. B buys it through `NodeOrigin` sharing `warming`
/// with the caller, then — only if the buy was admitted — serves it downstream
/// to `serves` distinct one-shot clients from the SAME cache (no re-buy: the
/// blob is already admitted).
///
/// Returns `(admitted, metrics)`: `admitted` is whether the buy was let
/// through ([`pull`]'s `Pulled::Filled`); a refused buy
/// skips serving (there is nothing bought to serve). [`pull`] collapses
/// `PullMiss::BelowMargin` and a clean miss to the same wire-identical
/// `NotFound`, so a caller that needs to confirm a refusal was specifically the
/// ADR 041 gate (not e.g. an unrelated transport fault) reads `metrics`'
/// `serve_economics_refused_total` back.
#[allow(
    clippy::too_many_arguments,
    clippy::expect_used,
    clippy::too_many_lines
)]
async fn attack_b_attempt(
    a_sk: iroh::SecretKey,
    salt: u8,
    quote: u64,
    sell: u64,
    op_bps: u16,
    discount_bps: u32,
    n_max: u32,
    warming: &Arc<decdn_node::warming_allowance::WarmingAllowance>,
    serves: u32,
) -> Result<(bool, Arc<Metrics>)> {
    const LEDGER_DEPOSIT: u64 = 1_000_000_000;
    let payload = vec![salt; PAYLOAD_LEN];
    let hash = support::register_payload(&payload);

    let (cache_a, hash_a, _tmp_a) = cache_with_blob(&payload).await?;
    anyhow::ensure!(hash_a == hash, "fixture hash mismatch");
    let a_id = a_sk.public();
    let a_eth = Arc::new(PrivateKeySigner::random());
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let ab_pool_id = B256::repeat_byte(salt);
    let store_a = Arc::new(MemoryPoolStateStore::new());
    store_a.record(&LaneState::hydrate(
        ab_pool_id,
        b_buyer.address(),
        a_eth.address(),
        U256::from(LEDGER_DEPOSIT),
        u64::MAX,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    ))?;
    let a_metrics = Arc::new(Metrics::new());
    let a_limiter = permissive_limiter(&a_metrics);
    let domains = HandlerDomains {
        stream_dom: stream_domain(),
        voucher: voucher_dom(),
        binding: binding_dom(),
    };
    let handler_a = build_handler_full(
        a_id,
        &a_eth,
        &a_metrics,
        a_limiter,
        cache_a,
        store_a as Arc<dyn PoolStateStore>,
        quote,
        &domains,
        16,
    )?;
    let (ep_a, addr_a) = local_endpoint(a_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let task_a = spawn_a_server(ep_a.clone(), handler_a);

    let b_sk = fresh_key();
    let b_id = b_sk.public();
    let (ep_b, addr_b) = local_endpoint(b_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    learn_addr(&ep_b, EndpointAddr::new(a_id).with_ip_addr(addr_a)).await?;

    let local_rep = Arc::new(LocalReputation::new(LocalReputationConfig::default())?);
    let b_metrics = Arc::new(Metrics::new());
    let providers = vec![DhtNodeId::from_bytes(*a_id.as_bytes())];
    let serve_economics = Arc::new(decdn_node::serve_economics::MarginPolicy::new(
        discount_bps,
        n_max,
    )) as Arc<dyn decdn_node::serve_economics::ServeEconomicsPolicy>;
    let buyer = Arc::new(StubOpener {
        pool_id: ab_pool_id,
        deposit: U256::from(LEDGER_DEPOSIT),
        signer: Arc::clone(&b_buyer),
        voucher_domain: voucher_dom(),
        recorded: Arc::new(Mutex::new(Vec::new())),
    }) as Arc<dyn PoolOpener>;
    let (origin, engine, _engine_tmp) = build_origin_economics(
        &ep_b,
        DhtNodeId::from_bytes(*b_id.as_bytes()),
        buyer,
        &local_rep,
        &b_metrics,
        providers,
        serve_economics,
        op_bps,
        sell,
        Arc::clone(warming),
        None,
    )
    .await;

    // The pull leg runs the full buy and admits the bytes into
    // B's cache, needed so a refused-vs-admitted
    // flood attempt can go on to actually serve downstream when admitted.
    // Whether a refusal was specifically the ADR 041 gate (`BelowMargin`, wire-
    // identical to a clean miss) is read back from `serve_economics_refused`,
    // since `pull` maps both to `Pulled::Missed`.
    let bought = tokio::time::timeout(Duration::from_secs(20), pull(&origin, hash))
        .await
        .map_err(|_| anyhow::anyhow!("origin fetch never returned"))?
        .map_err(|e| anyhow::anyhow!("origin fetch: {e}"))?;
    let admitted = matches!(bought, Pulled::Filled);

    if admitted && serves > 0 {
        let b_eth = Arc::new(PrivateKeySigner::random());
        let store_b = Arc::new(MemoryPoolStateStore::new());
        let mut lanes = Vec::new();
        for i in 0..serves {
            let client_signer = Arc::new(PrivateKeySigner::random());
            let mut pool_id_bytes = [0u8; 32];
            pool_id_bytes[0] = salt;
            pool_id_bytes[1] = u8::try_from(i).unwrap_or(0xFF);
            let pool_id = B256::from(pool_id_bytes);
            store_b.record(&LaneState::hydrate(
                pool_id,
                client_signer.address(),
                b_eth.address(),
                U256::from(LEDGER_DEPOSIT),
                u64::MAX,
                U256::ZERO,
                None,
                decdn_incentive::LaneChain::NONE,
            ))?;
            lanes.push((pool_id, client_signer));
        }
        let handler_b = build_handler_full_configured(
            b_id,
            &b_eth,
            &b_metrics,
            permissive_limiter(&b_metrics),
            engine,
            store_b as Arc<dyn PoolStateStore>,
            sell,
            &domains,
            16,
            |deps| {
                deps.warming_credit =
                    Arc::new(decdn_node::warming_allowance::DirectWarmingCreditSink::new(
                        Arc::clone(warming),
                    ));
                support::set_operator_shares(
                    deps,
                    decdn_node::fee_shares::OperatorShares::new(op_bps),
                );
            },
        )?;
        let task_b = spawn_server(ep_b.clone(), handler_b);
        for (i, (pool_id, client_signer)) in lanes.into_iter().enumerate() {
            let client_sk = fresh_key();
            let client_id = client_sk.public();
            let (client_ep, _) = local_endpoint(client_sk, vec![]).await?;
            let target_b = EndpointAddr::new(b_id).with_ip_addr(addr_b);
            let binding = decdn_client::sign_client_binding(
                &client_signer,
                B256::from(*client_id.as_bytes()),
                &binding_dom(),
            )?;
            let ctx = PoolContext {
                pool_id,
                provider: b_eth.address(),
                deposit: U256::from(LEDGER_DEPOSIT),
                client_signer: Arc::clone(&client_signer),
                voucher_domain: voucher_dom(),
                prior_bytes_delivered: U256::ZERO,
                prior_amount: U256::ZERO,
                client_binding: Some(binding),
                capability: None,
            };
            let got = decdn_client::stream_fetch(
                &client_ep,
                target_b,
                &ctx,
                &stream_domain(),
                *hash.as_bytes(),
                0,
                now_us().saturating_add(i as u64),
                Duration::from_secs(20),
            )
            .await?;
            anyhow::ensure!(
                got.as_ref() == payload.as_slice(),
                "resale #{i} bytes mismatch"
            );
            shutdown([], [&client_ep]).await?;
        }
        shutdown([task_a, task_b], [&ep_b, &ep_a]).await?;
        return Ok((admitted, b_metrics));
    }

    shutdown([task_a], [&ep_b, &ep_a]).await?;
    Ok((admitted, b_metrics))
}

/// Attack B (per-source dud-flood bound + vindication): (a) flooding distinct
/// at-market one-hit blobs from ONE source spends its warming allowance `B`
/// down by each dud's loss. A single dud does not cut the source off — the
/// budget covers it — but once the duds exhaust `B`, every FURTHER at-market
/// cold buy from that same source refuses `BelowMargin` rather than buying. The
/// buys run one at a time here, so exactly one buy overshoots zero; concurrent
/// pulls from one source can each overshoot (see
/// `WarmingAllowance::debit_speculative`). A second, independent source is
/// completely untouched by the first source's flood. (b) A blob re-served twice
/// from a source refunds its buy (serve-vindicated), so an honest, popular
/// source keeps warming even from a mostly-spent allowance.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::expect_used, clippy::too_many_lines)]
async fn attack_b_dud_flood_is_bounded_and_vindication_works() -> Result<()> {
    const N_MAX: u32 = 64;
    const DISCOUNT_BPS: u32 = 5000;
    const OP_BPS: u16 = 6000;
    const SELL: u64 = 1000;
    // heat 0 -> n_hat 1 -> amortized 600; a market quote of 1000 sits ABOVE the
    // amortized floor, so a fresh (warm) source's buy is flagged speculative and
    // debited the full buy cost — the regime this attack lives in.
    const QUOTE_MARKET: u64 = 1000;
    // `B` is exactly ONE market buy of the 1.5 MiB `PAYLOAD_LEN` blob, billed as
    // 2 whole MB: a buy debits 1000·2 = 2000, and each downstream serve credits
    // 600·2 = 1200.
    // One dud served once leaves 1200 (still warm); a second, unserved dud
    // takes the source to -800 (spent).
    const BUDGET: u64 = 2000;

    let warming = Arc::new(decdn_node::warming_allowance::WarmingAllowance::new(
        BUDGET, 0,
    ));

    // Source A: the first buy is a dud — bought at market, served exactly once.
    let src1_sk = fresh_key();
    let src1_id = decdn_node::warming_allowance::SourceId::from_bytes(*src1_sk.public().as_bytes());
    let (first_admitted, _) = attack_b_attempt(
        src1_sk.clone(),
        0xB1,
        QUOTE_MARKET,
        SELL,
        OP_BPS,
        DISCOUNT_BPS,
        N_MAX,
        &warming,
        1,
    )
    .await?;
    anyhow::ensure!(
        first_admitted,
        "the first (dud) at-market buy from a fresh source must be admitted"
    );
    anyhow::ensure!(
        warming.available(src1_id),
        "one dud (bought at market, served once) costs only its fee skim; the budget \
         covers it and the source keeps warming"
    );

    // A second dud from the same source is still admitted, and it spends the
    // budget: the source now reads as spent.
    let (second_dud_admitted, _) = attack_b_attempt(
        src1_sk.clone(),
        0xB2,
        QUOTE_MARKET,
        SELL,
        OP_BPS,
        DISCOUNT_BPS,
        N_MAX,
        &warming,
        0,
    )
    .await?;
    anyhow::ensure!(
        second_dud_admitted,
        "a dud while the source's allowance is still positive must be admitted"
    );
    anyhow::ensure!(
        !warming.available(src1_id),
        "the duds must exhaust the budget and cut the source off"
    );

    // Flood: further distinct cold blobs from the SAME, spent source refuse
    // BelowMargin at the amortized floor rather than buying — the loss stops.
    for salt in [0xB3u8, 0xB4u8] {
        let (flood_admitted, flood_metrics) = attack_b_attempt(
            src1_sk.clone(),
            salt,
            QUOTE_MARKET,
            SELL,
            OP_BPS,
            DISCOUNT_BPS,
            N_MAX,
            &warming,
            0,
        )
        .await?;
        anyhow::ensure!(
            !flood_admitted,
            "a further at-market cold buy from a spent source must refuse (salt {salt:#x})"
        );
        assert_counter(&flood_metrics, "serve_economics_refused_total", 1)?;
    }

    // An independent second source: untouched by A's flood.
    let src2_sk = fresh_key();
    let src2_id = decdn_node::warming_allowance::SourceId::from_bytes(*src2_sk.public().as_bytes());
    anyhow::ensure!(
        warming.available(src2_id),
        "an independent source must read available before it is ever touched"
    );
    let (second_admitted, _) = attack_b_attempt(
        src2_sk,
        0xC1,
        QUOTE_MARKET,
        SELL,
        OP_BPS,
        DISCOUNT_BPS,
        N_MAX,
        &warming,
        0,
    )
    .await?;
    anyhow::ensure!(
        second_admitted,
        "a second source's allowance must be untouched by another source's flood"
    );

    // (b) Vindication: a THIRD source that earlier duds already spent down to
    // 500 buys once (-1500) and is served TWICE. One serve alone leaves it at
    // -300 (spent), so only the second serve's credit (+900) keeps it warming.
    let src3_sk = fresh_key();
    let src3_id = decdn_node::warming_allowance::SourceId::from_bytes(*src3_sk.public().as_bytes());
    warming.debit_speculative(
        src3_id,
        decdn_cache::Hash::from_bytes([0xD0u8; 32]),
        BUDGET - 500,
    );
    anyhow::ensure!(
        warming.available(src3_id),
        "precondition: the earlier duds leave the source warm"
    );
    let (vindicated_admitted, _) = attack_b_attempt(
        src3_sk,
        0xD1,
        QUOTE_MARKET,
        SELL,
        OP_BPS,
        DISCOUNT_BPS,
        N_MAX,
        &warming,
        2,
    )
    .await?;
    anyhow::ensure!(vindicated_admitted, "the vindication buy must be admitted");
    anyhow::ensure!(
        warming.available(src3_id),
        "a blob re-served twice must refund its buy and keep the source warming"
    );

    Ok(())
}

// ===========================================================================
// #1506 — two-holder assembly over the REAL paid path (`run_pull_leg`).
//
// The acquire loop's own multi-holder tests script their sources and never open
// a paid lane. This one drives the PAID path: node S serve-misses a blob held only
// as A:{block 0} + B:{block 1}, so `run_pull_leg` opens a real buyer lane to EACH
// holder — voucher payment, settle/watermark hand-off, and shared-pool solvency
// across lanes — the surface where shared-pool accounting, per-lane range
// clamping, and cancel can go wrong (#1506). The blob is
// two DISCOVERY-block-sized slices; the block size is overridden to 16 KiB
// (`override_discovery_block_bytes_for_test`) so "two blocks" is a 32 KiB blob,
// not the 128 MiB a real two-block blob would need — the whole point of the
// test-support seam. Both holders hold the whole (tiny) blob but ADVERTISE
// partial coverage, so the covered-only pull asks each holder only for its
// block, one lane at a time on one shared pool.
// ===========================================================================

/// Spin up one PARTIAL holder: its real cache holds only the discovery blocks
/// `coverage` names, and it serves them over the real [`ClientHandler`], whose
/// answer to an open names exactly those blocks. Seeds its seller lane on the
/// SHARED `ab_pool_id` keyed by the buyer's signer and this holder's own
/// operator address, so a test can read back exactly what this holder was
/// paid.
///
/// The holder answers its first `refuse_client_streams` `cdn/client/v1`
/// streams as a holder of `coverage`, and refuses each at its admission with
/// `NotFound` — the wire shape of a seller's collapsed per-signer cap refusal
/// on a hit (#2178).
async fn spawn_partial_holder(
    payload: &[u8],
    ab_pool_id: B256,
    s_buyer_addr: Address,
    coverage: Coverage,
    refuse_client_streams: usize,
) -> Result<(
    iroh::PublicKey,
    std::net::SocketAddr,
    Address,
    iroh::Endpoint,
    tokio::task::JoinHandle<()>,
    Arc<MemoryPoolStateStore>,
)> {
    let blocks: Vec<u64> = coverage.ranges().iter().cloned().flatten().collect();
    let (id, addr, eth, ep, task, store, _metrics) = spawn_block_holder_refusing(
        payload,
        ab_pool_id,
        s_buyer_addr,
        &blocks,
        refuse_client_streams,
    )
    .await?;
    Ok((id, addr, eth, ep, task, store))
}

/// Spin up a holder whose cache holds ONLY `blocks` of `payload` and whose
/// answers name exactly those blocks: a real partial holder, so a request for
/// any other block is a miss it refuses. Also returns the holder's metrics, so
/// a test can count those refusals.
async fn spawn_block_holder(
    payload: &[u8],
    ab_pool_id: B256,
    s_buyer_addr: Address,
    blocks: &[u64],
) -> Result<(
    iroh::PublicKey,
    std::net::SocketAddr,
    Address,
    iroh::Endpoint,
    tokio::task::JoinHandle<()>,
    Arc<MemoryPoolStateStore>,
    Arc<Metrics>,
)> {
    spawn_block_holder_refusing(payload, ab_pool_id, s_buyer_addr, blocks, 0).await
}

/// [`spawn_block_holder`] that refuses its first `refuse_client_streams`
/// streams at their admission, as [`spawn_partial_holder`] describes.
async fn spawn_block_holder_refusing(
    payload: &[u8],
    ab_pool_id: B256,
    s_buyer_addr: Address,
    blocks: &[u64],
    refuse_client_streams: usize,
) -> Result<(
    iroh::PublicKey,
    std::net::SocketAddr,
    Address,
    iroh::Endpoint,
    tokio::task::JoinHandle<()>,
    Arc<MemoryPoolStateStore>,
    Arc<Metrics>,
)> {
    let hash = support::register_payload(payload);
    let total = u64::try_from(payload.len())?;
    let block = decdn_protocol::discovery_block_bytes();
    let outboard = bytes::Bytes::from(
        bao_tree::io::outboard::PreOrderMemOutboard::create(
            payload,
            decdn_cache::range_pull::IROH_BLOCK_SIZE,
        )
        .data,
    );
    let cache_tmp = tempfile::tempdir()?;
    let cache = CacheEngine::open(cache_tmp.path(), vec![], 16).await?;
    std::mem::forget(cache_tmp);
    let coverage = Coverage::from_ranges(blocks.iter().map(|&b| b..b + 1));
    for run in coverage.ranges() {
        let start = run
            .start
            .checked_mul(block)
            .filter(|&start| start < total)
            .ok_or_else(|| anyhow::anyhow!("blocks {run:?} lie past the {total}-byte blob"))?;
        let len = (run.end * block).min(total) - start;
        let aligned = decdn_cache::range_pull::align_range(start, len, total)?;
        let data = payload
            .get(usize::try_from(aligned.fetch_start())?..usize::try_from(aligned.fetch_end())?)
            .ok_or_else(|| anyhow::anyhow!("held block out of bounds"))?;
        let bao = decdn_cache::range_pull::encode_verified_range(
            *hash.as_bytes(),
            &aligned,
            data,
            outboard.clone(),
        )?;
        cache
            .admit_bao(hash, aligned.chunk_ranges().clone(), bao)
            .await?;
    }
    // A holder keeps the size proof its own pull read, so it serves the blocks
    // it holds under that size before it holds the tail.
    let proof = decdn_bao_range::encode_outboard(payload, total)?.size_proof;
    anyhow::ensure!(
        cache.keep_size_proof(hash, total, &proof).await,
        "the holder must keep the blob's size proof"
    );
    spawn_holder_on(
        cache,
        payload,
        ab_pool_id,
        s_buyer_addr,
        coverage,
        refuse_client_streams,
    )
    .await
}

/// Serve `cache` as a holder of `payload` whose refusal streams answer as a
/// holder of `coverage`; the shared body of [`spawn_block_holder_refusing`].
#[allow(clippy::too_many_lines)] // one accept loop: the refusal streams, then the handler
async fn spawn_holder_on(
    cache: CacheEngine,
    payload: &[u8],
    ab_pool_id: B256,
    s_buyer_addr: Address,
    coverage: Coverage,
    refuse_client_streams: usize,
) -> Result<(
    iroh::PublicKey,
    std::net::SocketAddr,
    Address,
    iroh::Endpoint,
    tokio::task::JoinHandle<()>,
    Arc<MemoryPoolStateStore>,
    Arc<Metrics>,
)> {
    let total_bytes = u64::try_from(payload.len()).unwrap_or(u64::MAX);

    let sk = fresh_key();
    let id = sk.public();
    let eth = Arc::new(PrivateKeySigner::random());
    let store = Arc::new(MemoryPoolStateStore::new());
    store.record(&LaneState::hydrate(
        ab_pool_id,
        s_buyer_addr,
        eth.address(),
        U256::from(DEPOSIT_MICRO_USDC),
        u64::MAX,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    ))?;

    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);
    let domains = HandlerDomains {
        stream_dom: stream_domain(),
        voucher: voucher_dom(),
        binding: binding_dom(),
    };
    let handler = build_handler_full(
        id,
        &eth,
        &metrics,
        limiter,
        cache,
        store.clone() as Arc<dyn PoolStateStore>,
        RATE,
        &domains,
        16,
    )?;
    let holder_metrics = Arc::clone(&metrics);
    let (ep, addr) = local_endpoint(sk, vec![ALPN_CLIENT.to_vec()]).await?;
    // Accept loop: the real `ClientHandler`, after the refusal streams.
    let task = {
        use iroh::protocol::ProtocolHandler;
        let ep = ep.clone();
        let eth = Arc::clone(&eth);
        let stream_dom = stream_domain();
        // Refusals spent so far, across every client connection: the holder
        // refuses its first `refuse_client_streams` streams, whichever pooled
        // connection carries them.
        let refused = Arc::new(AtomicUsize::new(0));
        tokio::spawn(async move {
            while let Some(incoming) = ep.accept().await {
                let Ok(connecting) = incoming.accept() else {
                    continue;
                };
                let Ok(conn) = connecting.await else { continue };
                let handler = Arc::clone(&handler);
                let (eth, dom) = (Arc::clone(&eth), stream_dom.clone());
                let refused = Arc::clone(&refused);
                let coverage = coverage.clone();
                tokio::spawn(async move {
                    // Refuse this connection's streams while refusals remain:
                    // an open that pulls through with a signed `NotFound`, a
                    // discovery open at its admission after answering it as a
                    // holder of `coverage`. Then hand the connection to the
                    // real handler, which accepts every later stream on it. A
                    // slot is reserved before the accept, so concurrent
                    // connections never refuse more than the budget.
                    while refused.fetch_add(1, Ordering::SeqCst) < refuse_client_streams {
                        let Ok((mut send, mut recv)) = conn.accept_bi().await else {
                            refused.fetch_sub(1, Ordering::SeqCst);
                            return;
                        };
                        let (eth, dom, coverage) =
                            (Arc::clone(&eth), dom.clone(), coverage.clone());
                        let refused = Arc::clone(&refused);
                        tokio::spawn(async move {
                            let Ok(req) = read_open(&mut recv).await else {
                                return;
                            };
                            // An open of a span the holder does not cover is
                            // answered `NotFound` with its blocks, as the real
                            // handler answers a participant: an honest answer, not a
                            // refusal, so it gives its slot back.
                            let served = answer_open(
                                &mut send,
                                &mut recv,
                                &req,
                                &eth,
                                &dom,
                                RATE,
                                total_bytes,
                                &coverage,
                                StreamError::NotFound,
                            )
                            .await;
                            if matches!(served, Ok(false)) {
                                refused.fetch_sub(1, Ordering::SeqCst);
                            }
                        });
                    }
                    let _ = decdn_node::handlers::client::ClientProtocol::new(handler)
                        .accept(conn)
                        .await;
                });
            }
        })
    };
    Ok((id, addr, eth.address(), ep, task, store, holder_metrics))
}

/// Build serving node S: an empty-cache window-paced `ClientHandler` whose
/// `NodeOrigin` discovers holders through `discovery` (and `candidate_cache`, when a
/// test seeds it), plus each leaf's own lane in S's seller store (`leaves` is
/// `(pool_id, owner)` per leaf). A focused twin of [`build_node_b_with_leaves`]
/// for the multi-holder ranged pull (that helper hardwires a single provider).
#[allow(clippy::too_many_arguments)]
async fn build_serving_node(
    ab_pool_id: B256,
    s_buyer: &Arc<PrivateKeySigner>,
    discovery: FixtureDiscovery,
    candidate_cache: CandidateCache,
    holder_dials: &[(iroh::PublicKey, std::net::SocketAddr)],
    leaves: &[(B256, Address)],
    leaf_deposit: U256,
) -> Result<ServingNode> {
    build_serving_node_with(
        ab_pool_id,
        s_buyer,
        discovery,
        candidate_cache,
        holder_dials,
        leaves,
        leaf_deposit,
        &[],
    )
    .await
}

/// What [`build_serving_node`] returns: S's handler, its dial target and
/// endpoint, the buyer-progress log, its cache, its operator address, its
/// metrics and its pull origin.
type ServingNode = (
    Arc<decdn_node::handlers::client::ClientHandler>,
    EndpointAddr,
    iroh::Endpoint,
    Arc<Mutex<Vec<ProgressEntry>>>,
    decdn_cache::CacheEngine,
    Address,
    Arc<Metrics>,
    Arc<NodeOrigin>,
);

/// [`build_serving_node`] for an S that serves `free_peers` at a zero quote.
#[allow(clippy::too_many_arguments)]
async fn build_serving_node_with(
    ab_pool_id: B256,
    s_buyer: &Arc<PrivateKeySigner>,
    discovery: FixtureDiscovery,
    candidate_cache: CandidateCache,
    holder_dials: &[(iroh::PublicKey, std::net::SocketAddr)],
    leaves: &[(B256, Address)],
    leaf_deposit: U256,
    free_peers: &[iroh::PublicKey],
) -> Result<ServingNode> {
    let s_sk = fresh_key();
    let s_id = s_sk.public();
    let s_eth = Arc::new(PrivateKeySigner::random());
    let (ep_s, addr_s) = local_endpoint(s_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    // Prime S's iroh address cache for every holder so NodeId-only dialing in the
    // pull resolves each one.
    for (holder_id, holder_addr) in holder_dials {
        learn_addr(
            &ep_s,
            EndpointAddr::new(*holder_id).with_ip_addr(*holder_addr),
        )
        .await?;
    }

    let local_rep = Arc::new(LocalReputation::new(LocalReputationConfig::default())?);
    let s_metrics = Arc::new(Metrics::new());
    let (buyer, recorded) = stub_opener(ab_pool_id, s_buyer);
    let attestations = discovery.attestations.clone();
    let (origin, _engine, _engine_tmp) = build_origin_with_discovery(
        &ep_s,
        DhtNodeId::from_bytes(*s_id.as_bytes()),
        buyer,
        &local_rep,
        &s_metrics,
        discovery,
        DEFAULT_TEST_PULL_DEADLINES.0,
        DEFAULT_TEST_PULL_DEADLINES.1,
        0, // max_blob_size_bytes: 0 = unlimited; these tests do not exercise the size ceiling
        NegativeCandidateCache::new(),
        candidate_cache,
    )
    .await;
    let origin_s = Arc::new(origin);

    let cache_tmp = tempfile::tempdir()?;
    let cache_s = decdn_cache::CacheEngine::open(cache_tmp.path(), vec![], 64).await?;
    let cache_handle = cache_s.clone();
    std::mem::forget(cache_tmp);
    let store_s = Arc::new(MemoryPoolStateStore::new());
    let mut pool_status_map: HashMap<B256, decdn_node::pool_view::PoolStatus> = HashMap::new();
    for &(leaf_pool_id, leaf_eth_addr) in leaves {
        store_s.record(&LaneState::hydrate(
            leaf_pool_id,
            leaf_eth_addr,
            s_eth.address(),
            leaf_deposit,
            u64::MAX,
            U256::ZERO,
            None,
            decdn_incentive::LaneChain::NONE,
        ))?;
        pool_status_map.insert(
            leaf_pool_id,
            decdn_node::pool_view::PoolStatus {
                owner: leaf_eth_addr,
                remaining: leaf_deposit,
                lifecycle: decdn_node::pool_view::Lifecycle::Open,
            },
        );
    }
    let pool_view = Arc::new(StubPoolView {
        status: pool_status_map,
    }) as Arc<dyn decdn_node::pool_view::PoolView>;
    let limiter = permissive_limiter(&s_metrics);
    let domains = HandlerDomains {
        stream_dom: stream_domain(),
        voucher: voucher_dom(),
        binding: binding_dom(),
    };
    let handler_s = build_handler_full_configured(
        s_id,
        &s_eth,
        &s_metrics,
        limiter,
        cache_s,
        store_s as Arc<dyn PoolStateStore>,
        RATE,
        &domains,
        16,
        |deps| {
            deps.pull_through = Some(Duration::from_secs(20));
            deps.pull_through_origin = Some(Arc::clone(&origin_s));
            deps.free_peers
                .store(Arc::new(free_peers.iter().copied().collect()));
            support::set_pool_view(deps, pool_view);
            if attestations.is_some() {
                deps.attestations = attestations;
            }
        },
    )?;
    let target = EndpointAddr::new(s_id).with_ip_addr(addr_s);
    Ok((
        handler_s,
        target,
        ep_s,
        recorded,
        cache_handle,
        s_eth.address(),
        s_metrics,
        origin_s,
    ))
}

/// A serving node whose own origin root is past its presence-read budget still
/// serves a blob that another node holds: the refused root only means "not from
/// here". The root is unreachable, so reading it would count an origin fault.
#[tokio::test(flavor = "multi_thread")]
async fn a_spent_presence_budget_still_relays_from_a_holder() -> Result<()> {
    let payload: Vec<u8> = (0..32 * 1024u32)
        .map(|i| u8::try_from(i % 251).unwrap_or(0))
        .collect();
    let hash = support::register_payload(&payload);
    let total_bytes = u64::try_from(payload.len())?;
    let ab_pool_id = B256::repeat_byte(0xA1);
    let s_buyer = Arc::new(PrivateKeySigner::random());
    let (a_id, a_addr, _a_eth, ep_a, task_a, _store_a) = spawn_partial_holder(
        &payload,
        ab_pool_id,
        s_buyer.address(),
        Coverage::from_ranges(Some(0..1)),
        0,
    )
    .await?;

    let leaf_eth = Arc::new(PrivateKeySigner::random());
    let leaf_pool_id = B256::repeat_byte(0x1F);
    let (handler_s, s_target, ep_s, _recorded, cache_s, s_operator, s_metrics, _origin_s) =
        build_serving_node(
            ab_pool_id,
            &s_buyer,
            FixtureDiscovery::directory_only(
                vec![DhtNodeId::from_bytes(*a_id.as_bytes())],
                U256::ZERO,
            ),
            CandidateCache::new(),
            &[(a_id, a_addr)],
            &[(leaf_pool_id, leaf_eth.address())],
            U256::from(DEPOSIT_MICRO_USDC),
        )
        .await?;
    let unreachable = decdn_cache::parse_origin_url("http://127.0.0.1:1/")?;
    let root = decdn_cache::test_util::root(Arc::new(decdn_cache::HttpOrigin::new(unreachable)?));
    anyhow::ensure!(cache_s.set_origins(vec![root]).added == 1);
    cache_s.spend_presence_budgets(Duration::from_secs(3600));
    let task_s = spawn_server(ep_s.clone(), handler_s);

    let leaf_sk = fresh_key();
    let leaf_node_id = B256::from(*leaf_sk.public().as_bytes());
    let (leaf_ep, _) = local_endpoint(leaf_sk, vec![]).await?;
    let outcome = leaf_paced_pull(
        &leaf_ep,
        s_target,
        leaf_node_id,
        &leaf_eth,
        s_operator,
        leaf_pool_id,
        hash,
        RATE,
        None,
    )
    .await?;
    anyhow::ensure!(outcome.completed && outcome.hash_ok, "the leaf got no blob");
    anyhow::ensure!(outcome.received == total_bytes);
    assert_counter(&s_metrics, "node_pull_through_errors_total", 0)?;
    shutdown([task_a, task_s], [&leaf_ep, &ep_s, &ep_a]).await?;
    Ok(())
}

/// #1506: node S assembles a blob held only as A:{block 0} + B:{block 1} across
/// two sequential paid lanes on one shared pool, and each holder is paid only for
/// ITS block.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::too_many_lines)]
async fn two_partial_holders_assemble_over_the_real_paid_path() -> Result<()> {
    // Tiny discovery blocks so "two blocks" is a 32 KiB blob, not 128 MiB. The
    // guard reverts the override when the test ends; `cargo nextest` runs each
    // test in its own process, so no sibling test sees the override.
    let block: u64 = 16 * 1024;
    let _block_guard = decdn_protocol::override_discovery_block_bytes_for_test(block);
    anyhow::ensure!(
        decdn_protocol::discovery_block_bytes() == block,
        "override did not take"
    );

    // A two-block, position-varying blob (a permuted chunk would still equal a
    // uniform fill, so vary by index).
    let payload_len = usize::try_from(2 * block).unwrap_or(usize::MAX);
    let payload: Vec<u8> = (0..payload_len)
        .map(|i| u8::try_from(i % 251).unwrap_or(0))
        .collect();
    let hash = support::register_payload(&payload);
    let total_bytes = 2 * block;
    anyhow::ensure!(
        decdn_protocol::num_blocks(total_bytes) == 2,
        "the blob must span exactly two discovery blocks under the override"
    );

    let ab_pool_id = B256::repeat_byte(0xA1);
    let s_buyer = Arc::new(PrivateKeySigner::random());

    // Holder A covers ONLY block 0; holder B ONLY block 1. Both hold the whole
    // blob and can serve any range — only their ADVERTISED coverage is partial.
    let (a_id, a_addr, a_eth, ep_a, task_a, store_a) = spawn_partial_holder(
        &payload,
        ab_pool_id,
        s_buyer.address(),
        Coverage::from_ranges(Some(0..1)),
        0,
    )
    .await?;
    let (b_id, b_addr, b_eth, ep_b, task_b, store_b) = spawn_partial_holder(
        &payload,
        ab_pool_id,
        s_buyer.address(),
        Coverage::from_ranges(Some(1..2)),
        0,
    )
    .await?;

    let providers = vec![
        DhtNodeId::from_bytes(*a_id.as_bytes()),
        DhtNodeId::from_bytes(*b_id.as_bytes()),
    ];

    let leaf_eth = Arc::new(PrivateKeySigner::random());
    let leaf_pool_id = B256::repeat_byte(0x1F);
    let (handler_s, s_target, ep_s, recorded, cache_s, s_operator, s_metrics, _) =
        build_serving_node(
            ab_pool_id,
            &s_buyer,
            FixtureDiscovery::directory_only(providers, U256::ZERO),
            CandidateCache::new(),
            &[(a_id, a_addr), (b_id, b_addr)],
            &[(leaf_pool_id, leaf_eth.address())],
            U256::from(DEPOSIT_MICRO_USDC),
        )
        .await?;
    let task_s = spawn_server(ep_s.clone(), handler_s);

    // The leaf pulls the whole blob from S; S serve-misses and assembles it from
    // both holders.
    let leaf_sk = fresh_key();
    let leaf_node_id = B256::from(*leaf_sk.public().as_bytes());
    let (leaf_ep, _) = local_endpoint(leaf_sk, vec![]).await?;
    let outcome = leaf_paced_pull(
        &leaf_ep,
        s_target,
        leaf_node_id,
        &leaf_eth,
        s_operator,
        leaf_pool_id,
        hash,
        RATE,
        None,
    )
    .await?;

    anyhow::ensure!(outcome.completed, "leaf delivery did not complete");
    anyhow::ensure!(outcome.hash_ok, "leaf received bytes failed the hash check");
    anyhow::ensure!(
        outcome.received == total_bytes,
        "leaf received {} of {total_bytes} bytes",
        outcome.received
    );
    // S cached the assembled, verified blob — it is now a holder for future pulls.
    anyhow::ensure!(
        cache_s.has(hash).await?,
        "S must promote the assembled blob on a complete delivery"
    );

    // The headline: BOTH holders' seller lanes advanced, so the assembly opened a
    // real paid lane to each — not one holder serving everything.
    let lane_a = LaneKey {
        pool_id: ab_pool_id,
        signer: s_buyer.address(),
        provider: a_eth,
    };
    let lane_b = LaneKey {
        pool_id: ab_pool_id,
        signer: s_buyer.address(),
        provider: b_eth,
    };
    let a_paid = store_a
        .get(lane_a)?
        .ok_or_else(|| anyhow::anyhow!("holder A lane vanished"))?
        .owed();
    let b_paid = store_b
        .get(lane_b)?
        .ok_or_else(|| anyhow::anyhow!("holder B lane vanished"))?
        .owed();

    // Each holder is paid ONLY for its own block's wire: A the [0, block) range,
    // B the [block, total) range — never the whole blob (#1506). Bao meters
    // WIRE (content + interleaved proof), so compare against the price of each
    // range's own verified-stream encoding.
    let price = |offset: u64, len: u64| -> Result<U256> {
        let wire = honest_bao_wire_range(&payload, offset, len)?.len();
        Ok(decdn_incentive::min_payment(u64::try_from(wire)?, RATE))
    };
    let (a_price, b_price) = (price(0, block)?, price(block, 0)?);
    anyhow::ensure!(
        a_paid == a_price,
        "holder A must be paid for exactly block 0's wire ({a_price}), got {a_paid}"
    );
    anyhow::ensure!(
        b_paid == b_price,
        "holder B must be paid for exactly block 1's wire ({b_price}), got {b_paid}"
    );

    // S's buyer side persisted a watermark for BOTH providers on the one shared
    // pool (#852, #1506): two distinct providers, each recorded.
    let paid_providers: std::collections::HashSet<Address> = progress_log(&recorded)?
        .into_iter()
        .map(|(p, ..)| p)
        .collect();
    anyhow::ensure!(
        paid_providers == std::collections::HashSet::from([a_eth, b_eth]),
        "both holders' lanes must have persisted a watermark, got {paid_providers:?}"
    );
    // Every leg of the assembly made progress (#2194): a false no-progress verdict
    // would re-plan onto the other holder and still complete, hiding the double pay.
    anyhow::ensure!(
        counter_value(&s_metrics, "node_pull_leg_no_progress_total")? == 0,
        "no clean leg may stall a healthy two-holder assembly"
    );

    shutdown([task_s, task_a, task_b], [&leaf_ep, &ep_s, &ep_a, &ep_b]).await?;
    Ok(())
}

/// A blob of 2,000 discovery blocks, as a 125 GiB blob has at the 64 MiB
/// block, assembles from two partial holders that each hold one half, and each
/// is paid. Tiny blocks stand in for the size.
#[tokio::test(flavor = "multi_thread")]
async fn two_partial_holders_assemble_a_blob_of_thousands_of_blocks() -> Result<()> {
    let block: u64 = 16 * 1024;
    let _block_guard = decdn_protocol::override_discovery_block_bytes_for_test(block);
    let (half, blocks) = (1_000, 2_000);
    let total_bytes = blocks * block;
    let payload: Vec<u8> = (0..usize::try_from(total_bytes)?)
        .map(|i| u8::try_from(i % 251).unwrap_or(0))
        .collect();
    let hash = support::register_payload(&payload);

    let ab_pool_id = B256::repeat_byte(0xA1);
    let s_buyer = Arc::new(PrivateKeySigner::random());
    let holder = |held| {
        let coverage = Coverage::from_ranges(Some(held));
        spawn_partial_holder(&payload, ab_pool_id, s_buyer.address(), coverage, 0)
    };
    let (a_id, a_addr, a_eth, ep_a, task_a, store_a) = holder(0..half).await?;
    let (b_id, b_addr, b_eth, ep_b, task_b, store_b) = holder(half..blocks).await?;
    let providers = vec![
        DhtNodeId::from_bytes(*a_id.as_bytes()),
        DhtNodeId::from_bytes(*b_id.as_bytes()),
    ];
    // Recent answers of both, so the order of the holders is fixed: the one of
    // the first half ranks first. They span the blob only together.
    let candidate_cache = CandidateCache::new();
    let answered = |(node_id, operator, rtt_ms, held)| CachedCandidate {
        node_id: DhtNodeId::from_bytes(node_id),
        operator,
        rate_per_mb: RATE,
        rtt_ms,
        coverage: Coverage::from_ranges(Some(held)),
        total_bytes_hint: Some(total_bytes),
    };
    candidate_cache.insert(
        ContentHash::from_bytes(*hash.as_bytes()),
        vec![
            answered((*a_id.as_bytes(), a_eth, 1, 0..half)),
            answered((*b_id.as_bytes(), b_eth, 500, half..blocks)),
        ],
    );

    let leaf_eth = Arc::new(PrivateKeySigner::random());
    let leaf_pool_id = B256::repeat_byte(0x1F);
    let (handler_s, s_target, ep_s, _recorded, cache_s, s_operator, _s_metrics, _) =
        build_serving_node(
            ab_pool_id,
            &s_buyer,
            FixtureDiscovery::directory_only(providers, U256::ZERO),
            candidate_cache,
            &[(a_id, a_addr), (b_id, b_addr)],
            &[(leaf_pool_id, leaf_eth.address())],
            U256::from(DEPOSIT_MICRO_USDC),
        )
        .await?;
    let task_s = spawn_server(ep_s.clone(), handler_s);

    let leaf_sk = fresh_key();
    let leaf_node_id = B256::from(*leaf_sk.public().as_bytes());
    let (leaf_ep, _) = local_endpoint(leaf_sk, vec![]).await?;
    let outcome = leaf_paced_pull(
        &leaf_ep,
        s_target,
        leaf_node_id,
        &leaf_eth,
        s_operator,
        leaf_pool_id,
        hash,
        RATE,
        None,
    )
    .await?;
    anyhow::ensure!(outcome.completed && outcome.hash_ok, "the leaf got no blob");
    anyhow::ensure!(outcome.received == total_bytes);
    anyhow::ensure!(cache_s.has(hash).await?, "S keeps the assembled blob");

    for (name, store, provider) in [("A", &store_a, a_eth), ("B", &store_b, b_eth)] {
        let lane = LaneKey {
            pool_id: ab_pool_id,
            signer: s_buyer.address(),
            provider,
        };
        let paid = store
            .get(lane)?
            .ok_or_else(|| anyhow::anyhow!("holder {name} lane vanished"))?
            .owed();
        let floor = decdn_incentive::min_payment(half * block, RATE);
        anyhow::ensure!(
            paid >= floor,
            "holder {name} serves its half and is paid for it: {paid} of {floor}"
        );
    }

    shutdown([task_s, task_a, task_b], [&leaf_ep, &ep_s, &ep_a, &ep_b]).await?;
    Ok(())
}

fn empty_record_store() -> Arc<Mutex<RecordStore>> {
    Arc::new(Mutex::new(RecordStore::new(RecordStoreConfig::default())))
}

/// Store the record `holder` publishes for `hash` with `coverage` in `records`.
fn insert_dht_record(
    records: &Mutex<RecordStore>,
    hash: Hash,
    holder: DhtNodeId,
    coverage: Coverage,
) -> Result<()> {
    let receive_us = u64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_micros()),
    )
    .unwrap_or(u64::MAX);
    let outcome = records
        .lock()
        .map_err(|_| anyhow::anyhow!("record store mutex poisoned"))?
        .insert_at(
            holder,
            ContentHash::from_bytes(*hash.as_bytes()),
            coverage,
            decdn_node::dht::AttestedBy {
                attestation: test_support::attest(*hash.as_bytes()),
                signer: test_support::ORIGIN.address(),
            },
            receive_us,
            |_, _| true,
        );
    anyhow::ensure!(
        matches!(outcome, InsertOutcome::Inserted),
        "fixture record insert must succeed: {outcome:?}"
    );
    Ok(())
}

/// Spin up a DHT server under `sk` whose record store holds `record`, a
/// provider of `hash` with its coverage, so a `find_providers` lookup through
/// it returns exactly that one holder — the shape a ranged-fill partial
/// announce leaves behind (#2188). With no record it answers no provider.
/// Returns `(id, socket, endpoint, accept task)`.
async fn spawn_dht_record_server(
    sk: iroh::SecretKey,
    hash: Hash,
    record: Option<(DhtNodeId, Coverage)>,
) -> Result<(
    iroh::PublicKey,
    std::net::SocketAddr,
    iroh::Endpoint,
    tokio::task::JoinHandle<()>,
)> {
    use decdn_node::dht::DhtRateLimiter;
    use decdn_node::dht::rate_limit::DhtRateLimitConfig;
    use iroh::protocol::ProtocolHandler;

    let id = sk.public();
    let metrics = Arc::new(Metrics::new());
    let rate_limiter = Arc::new(DhtRateLimiter::new(
        &DhtRateLimitConfig {
            per_peer_rate_per_sec: 1e6,
            per_peer_burst: u32::MAX,
            max_tracked_per_peer: 4096,
        },
        Arc::clone(&metrics),
    ));
    let records = empty_record_store();
    if let Some((holder, coverage)) = record {
        insert_dht_record(&records, hash, holder, coverage)?;
    }
    let handler = Arc::new(decdn_node::handlers::dht::DhtHandler::with_routing(
        id,
        Arc::new(Mutex::new(RoutingTable::new(DhtNodeId::from_bytes(
            *id.as_bytes(),
        )))),
        rate_limiter,
        permissive_limiter(&metrics),
        Arc::clone(&metrics),
        Arc::new(ConfigParticipatingSet::new(HashSet::new())) as Arc<dyn ParticipatingSet>,
        test_support::verifier(),
        records,
    ));
    let (ep, addr) = local_endpoint(sk, vec![decdn_protocol::ALPN_DHT.to_vec()]).await?;
    let task = {
        let ep = ep.clone();
        tokio::spawn(async move {
            while let Some(incoming) = ep.accept().await {
                let Ok(connecting) = incoming.accept() else {
                    continue;
                };
                let Ok(conn) = connecting.await else { continue };
                let handler = Arc::clone(&handler);
                tokio::spawn(async move {
                    let _ = handler.accept(conn).await;
                });
            }
        })
    };
    Ok((id, addr, ep, task))
}

/// A tiny two-discovery-block blob for the partial-holder tests: the block
/// size is overridden to 16 KiB, so the blob is 32 KiB. Returns the guard (keep
/// it alive for the test), the payload, and its hash.
fn two_block_blob() -> Result<(decdn_protocol::TestBlockSizeGuard, Vec<u8>, Hash)> {
    let block: u64 = 16 * 1024;
    let guard = decdn_protocol::override_discovery_block_bytes_for_test(block);
    anyhow::ensure!(
        decdn_protocol::discovery_block_bytes() == block,
        "override did not take"
    );
    let payload_len = usize::try_from(2 * block).unwrap_or(usize::MAX);
    let payload: Vec<u8> = (0..payload_len)
        .map(|i| u8::try_from(i % 251).unwrap_or(0))
        .collect();
    let hash = support::register_payload(&payload);
    anyhow::ensure!(
        decdn_protocol::num_blocks(2 * block) == 2,
        "the blob must span exactly two discovery blocks under the override"
    );
    Ok((guard, payload, hash))
}

/// A discovery scenario for serving node S in [`serve_miss_discovery_case`]. P
/// is a partial holder of block 0 of 2; O is an origin that covers both blocks.
#[derive(Clone, Copy, PartialEq, Eq)]
enum DiscoveryCase {
    /// A DHT lookup returns P alone; the directory lists O.
    DhtPartial,
    /// A candidate-cache entry lists P alone; the DHT is empty; the directory lists O.
    CachedPartial,
    /// A candidate-cache entry lists P and O, whose coverage spans the blob together.
    CachedSpanning,
    /// A DHT lookup returns O alone; the directory lists P.
    DhtSpanning,
    /// The three DHT peers nearest the hash hold no record and the fourth
    /// nearest names O; the directory lists P.
    DhtFinalBatch,
    /// S's own record store lists O, and it knows no DHT peer; the directory
    /// lists P.
    OwnRecordSpanning,
    /// The DHT is empty; the directory lists P, then O; one open per round.
    DirectoryPastFanout,
    /// The DHT is empty; the directory lists P and a dead peer D; no origin.
    NoCoveringCandidate,
    /// The DHT is empty; the directory lists only the dead peer D.
    DeadOnly,
}

impl DiscoveryCase {
    /// The open rounds S runs: a second round means the origin supplement ran.
    const fn open_rounds(self) -> u64 {
        match self {
            Self::CachedSpanning => 0,
            Self::CachedPartial
            | Self::DhtSpanning
            | Self::DhtFinalBatch
            | Self::OwnRecordSpanning
            | Self::NoCoveringCandidate
            | Self::DeadOnly => 1,
            Self::DhtPartial | Self::DirectoryPastFanout => 2,
        }
    }
}

/// #2195: drive one leaf pull through serving node S under `case` and check that
/// S either assembles the blob with O's help or refuses before `ok: true`, never
/// a truncated stream. The open-round count pins whether the origin supplement
/// ran, independent of how the live open RTT ranks P and O.
///
/// `byte_len` is the leaf's requested `byte_len` (`0` = whole blob, the shape
/// every case but the end-past-the-blob one below uses). A `byte_len` that
/// runs the requested end past the blob exercises the SAME coverage gate
/// (`pull_range_uncovered`) with a range that aligns only by clamping; an
/// unclamped alignment errors there, and a gate that failed open on the error
/// would report the (genuinely uncovered) range as covered.
#[allow(clippy::too_many_lines)]
async fn serve_miss_discovery_case(case: DiscoveryCase, byte_len: u64) -> Result<()> {
    let spans = support::capture_spans();
    let (_block_guard, payload, hash) = two_block_blob()?;
    let total_bytes = u64::try_from(payload.len()).unwrap_or(u64::MAX);
    let partial = Coverage::from_ranges(Some(0..1));

    let ab_pool_id = B256::repeat_byte(0xA3);
    let s_buyer = Arc::new(PrivateKeySigner::random());
    let (p_id, p_addr, p_eth, ep_p, task_p, _store_p) =
        spawn_partial_holder(&payload, ab_pool_id, s_buyer.address(), partial.clone(), 0).await?;
    let (o_id, o_addr, o_eth, ep_o, task_o, store_o) = spawn_partial_holder(
        &payload,
        ab_pool_id,
        s_buyer.address(),
        Coverage::full(2),
        0,
    )
    .await?;
    let p_dht = DhtNodeId::from_bytes(*p_id.as_bytes());
    let o_dht = DhtNodeId::from_bytes(*o_id.as_bytes());
    // A participating peer with no endpoint: every open to it fails.
    let d_dht = DhtNodeId::from_bytes(*fresh_key().public().as_bytes());
    let opened = |node_id: DhtNodeId, coverage: Coverage| CachedCandidate {
        node_id,
        // The operator the node's earlier answer recovered to; the dead peer
        // never answered.
        operator: if node_id == p_dht {
            p_eth
        } else if node_id == o_dht {
            o_eth
        } else {
            Address::ZERO
        },
        rate_per_mb: RATE,
        rtt_ms: 1,
        coverage,
        total_bytes_hint: Some(total_bytes),
    };

    // Directories are keyed under `NO_NAMESPACE`, like the leaf's request
    // (`StaticOriginDirectory` does not apply production's namespace-0 rule).
    let directory = match case {
        DiscoveryCase::DhtPartial
        | DiscoveryCase::CachedPartial
        | DiscoveryCase::CachedSpanning => {
            vec![o_dht]
        }
        DiscoveryCase::DhtSpanning
        | DiscoveryCase::DhtFinalBatch
        | DiscoveryCase::OwnRecordSpanning => vec![p_dht],
        DiscoveryCase::DirectoryPastFanout => vec![p_dht, o_dht],
        DiscoveryCase::NoCoveringCandidate => vec![p_dht, d_dht],
        DiscoveryCase::DeadOnly => vec![d_dht],
    };
    let mut discovery = FixtureDiscovery {
        participants: HashSet::from([p_dht, o_dht, d_dht]),
        operators: HashMap::new(),
        directory: HashMap::from([(U256::ZERO, directory)]),
        dht_peers: Vec::new(),
        own_records: empty_record_store(),
        open_fanout: if case == DiscoveryCase::DirectoryPastFanout {
            1
        } else {
            5
        },
        max_rate_per_mb: 0,
        attestations: None,
    };
    let candidate_cache = CandidateCache::new();
    let target = ContentHash::from_bytes(*hash.as_bytes());
    // The record each DHT server holds, nearest the hash first.
    let dht_records = match case {
        DiscoveryCase::DhtPartial => vec![Some((p_dht, partial.clone()))],
        DiscoveryCase::DhtSpanning => vec![Some((o_dht, Coverage::full(2)))],
        DiscoveryCase::DhtFinalBatch => vec![None, None, None, Some((o_dht, Coverage::full(2)))],
        DiscoveryCase::OwnRecordSpanning => {
            insert_dht_record(&discovery.own_records, hash, o_dht, Coverage::full(2))?;
            Vec::new()
        }
        DiscoveryCase::CachedPartial => {
            candidate_cache.insert(target, vec![opened(p_dht, partial.clone())]);
            Vec::new()
        }
        DiscoveryCase::CachedSpanning => {
            candidate_cache.insert(
                target,
                vec![
                    opened(p_dht, partial.clone()),
                    opened(o_dht, Coverage::full(2)),
                ],
            );
            Vec::new()
        }
        DiscoveryCase::DirectoryPastFanout
        | DiscoveryCase::NoCoveringCandidate
        | DiscoveryCase::DeadOnly => Vec::new(),
    };
    let mut dht_keys: Vec<iroh::SecretKey> = dht_records.iter().map(|_| fresh_key()).collect();
    dht_keys.sort_by_key(|sk| {
        decdn_node::dht::routing::xor_distance_bytes(sk.public().as_bytes(), hash.as_bytes())
    });
    let mut dht_servers = Vec::new();
    for (sk, record) in dht_keys.into_iter().zip(dht_records) {
        let (dht_id, dht_addr, dht_ep, dht_task) =
            spawn_dht_record_server(sk, hash, record).await?;
        discovery.dht_peers.push((dht_id, dht_addr));
        dht_servers.push((dht_ep, dht_task));
    }
    // D has a registered operator address, so S opens it, and the open fails.
    let leaf_eth = Arc::new(PrivateKeySigner::random());
    let leaf_pool_id = B256::repeat_byte(0x2F);
    let (handler_s, s_target, ep_s, _recorded, cache_s, s_operator, s_metrics, _) =
        build_serving_node(
            ab_pool_id,
            &s_buyer,
            discovery,
            candidate_cache,
            &[(p_id, p_addr), (o_id, o_addr)],
            &[(leaf_pool_id, leaf_eth.address())],
            U256::from(DEPOSIT_MICRO_USDC),
        )
        .await?;
    let task_s = spawn_server(ep_s.clone(), handler_s);

    let leaf_sk = fresh_key();
    let leaf_node_id = B256::from(*leaf_sk.public().as_bytes());
    let (leaf_ep, _) = local_endpoint(leaf_sk, vec![]).await?;
    let pulled = if byte_len == 0 {
        leaf_paced_pull(
            &leaf_ep,
            s_target.clone(),
            leaf_node_id,
            &leaf_eth,
            s_operator,
            leaf_pool_id,
            hash,
            RATE,
            None,
        )
        .await
    } else {
        leaf_paced_pull_ranged(
            &leaf_ep,
            s_target.clone(),
            leaf_node_id,
            &leaf_eth,
            s_operator,
            leaf_pool_id,
            hash,
            RATE,
            byte_len,
        )
        .await
    };

    if case == DiscoveryCase::DeadOnly {
        // The only candidate never answers its open, so the walk ends with no
        // holder and S refuses on the pull-leg path. The refusal line names the
        // walk: one directory candidate, one open sent, one unreachable, no
        // holder, no handshake (#2366).
        let Err(err) = pulled else {
            anyhow::bail!("S must refuse when its only candidate is unreachable");
        };
        anyhow::ensure!(
            format!("{err:#}").contains("delivery refused"),
            "S must refuse before committing: {err:#}"
        );
        let lines: Vec<_> = spans
            .events(
                "serve-miss: refusing the request",
                "hash",
                &hash.to_string(),
            )
            .into_iter()
            .filter(|l| l.get("path").map(String::as_str) == Some("pull_leg_miss"))
            .collect();
        let [line] = lines.as_slice() else {
            anyhow::bail!("expected one pull_leg_miss refusal line, got {lines:?}");
        };
        let expected = [
            ("reason", "cache_miss"),
            ("cause", "clean_miss"),
            ("namespace_id", "0"),
            ("source", "directory"),
            ("discovered", "1"),
            ("skipped", "0"),
            ("opened", "1"),
            ("unreachable", "1"),
            ("absent", "0"),
            ("dropped", "0"),
            ("holders", "0"),
            ("spans", "false"),
            ("handshakes", "0"),
        ];
        for (field, value) in expected {
            anyhow::ensure!(
                line.get(field).map(String::as_str) == Some(value),
                "expected {field}={value} on the pull_leg_miss line: {line:?}"
            );
        }
        anyhow::ensure!(
            !line.contains_key("last_fault"),
            "a walk with no handshake names no last_fault: {line:?}"
        );
        assert_counter(&s_metrics, "node_pull_unreachable_total", 1)?;
    } else if case == DiscoveryCase::NoCoveringCandidate {
        // No candidate covers block 1, so S ends the admitted stream with a
        // `NotFound` stream error before any chunk rather than truncating it.
        let Err(err) = pulled else {
            anyhow::bail!("S must refuse when no candidate covers block 1");
        };
        anyhow::ensure!(
            format!("{err:#}").contains("stream error: NotFound"),
            "S must refuse before any chunk, not truncate: {err:#}"
        );
        // S logs the refusal on the coverage-gate path with its shortfall (#2282).
        // Filtered by path too: the cases share this blob, so a single-process
        // test run sees each case's line.
        let lines: Vec<_> = spans
            .events(
                "serve-miss: refusing the request",
                "hash",
                &hash.to_string(),
            )
            .into_iter()
            .filter(|l| l.get("path").map(String::as_str) == Some("coverage_gate"))
            .collect();
        anyhow::ensure!(
            !lines.is_empty(),
            "no coverage_gate refusal line for the hash"
        );
        for line in &lines {
            anyhow::ensure!(
                line.get("reason").map(String::as_str) == Some("cache_miss")
                    && line.contains_key("candidates")
                    && line.contains_key("first_uncovered_chunk"),
                "coverage_gate line: {line:?}"
            );
        }
    } else {
        let outcome = pulled?;
        anyhow::ensure!(outcome.completed, "leaf delivery did not complete");
        anyhow::ensure!(outcome.hash_ok, "leaf received bytes failed the hash check");
        anyhow::ensure!(
            outcome.received == total_bytes,
            "leaf received {} of {total_bytes} bytes",
            outcome.received
        );
        anyhow::ensure!(
            cache_s.has(hash).await?,
            "S must promote the assembled blob on a complete delivery"
        );
        // O is the only coverer of block 1 in every completing case.
        let o_delivered = store_o
            .get(LaneKey {
                pool_id: ab_pool_id,
                signer: s_buyer.address(),
                provider: o_eth,
            })?
            .ok_or_else(|| anyhow::anyhow!("origin lane vanished"))?
            .owed();
        anyhow::ensure!(
            o_delivered > U256::ZERO,
            "the origin must have served the block the partial holder lacks"
        );
    }
    let rounds = counter_value(&s_metrics, "open_collection_latency_seconds_count")?;
    anyhow::ensure!(
        rounds == case.open_rounds(),
        "expected {} open rounds, got {rounds}",
        case.open_rounds()
    );
    let expected_cache = match case {
        // A cached list that cannot span the blob cannot complete the ranged
        // assembly, so it counts as a miss, not a hit.
        DiscoveryCase::CachedPartial => Some((0, 1)),
        DiscoveryCase::CachedSpanning => Some((1, 0)),
        _ => None,
    };
    if let Some((hits, misses)) = expected_cache {
        let got = (
            counter_value(&s_metrics, "candidate_cache_hits_total")?,
            counter_value(&s_metrics, "candidate_cache_misses_total")?,
        );
        anyhow::ensure!(
            got == (hits, misses),
            "expected (hits, misses) = ({hits}, {misses}), got {got:?}"
        );
    }

    if case == DiscoveryCase::NoCoveringCandidate {
        // The candidates S opened do not cover the request, so S refuses before
        // it takes the leaf's voucher: the lane does not move, and the same
        // money buys the block P covers.
        assert_counter(&s_metrics, "vouchers_received_total", 0)?;
        support::rewind_paid_bytes(leaf_eth.address());
        // One coverage block, as `two_block_blob` sizes it.
        let block = 16 * 1024;
        let retried = leaf_paced_pull_ranged(
            &leaf_ep,
            s_target,
            leaf_node_id,
            &leaf_eth,
            s_operator,
            leaf_pool_id,
            hash,
            RATE,
            block,
        )
        .await?;
        anyhow::ensure!(
            retried.completed && retried.received >= block,
            "S serves the covered block, {} wire bytes received",
            retried.received
        );
    }

    shutdown([task_s, task_p, task_o], [&leaf_ep, &ep_s, &ep_p, &ep_o]).await?;
    for (dht_ep, dht_task) in dht_servers {
        shutdown([dht_task], [&dht_ep]).await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_dht_answer_of_partial_holders_only_pulls_in_the_directory_origin() -> Result<()> {
    serve_miss_discovery_case(DiscoveryCase::DhtPartial, 0).await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_partial_only_candidate_cache_hit_falls_through_to_the_directory_origin() -> Result<()> {
    serve_miss_discovery_case(DiscoveryCase::CachedPartial, 0).await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_spanning_candidate_cache_hit_serves_without_opening() -> Result<()> {
    serve_miss_discovery_case(DiscoveryCase::CachedSpanning, 0).await
}

#[tokio::test(flavor = "multi_thread")]
async fn spanning_dht_holders_skip_the_origin_supplement() -> Result<()> {
    serve_miss_discovery_case(DiscoveryCase::DhtSpanning, 0).await
}

/// A cache miss asks past the nearest DHT peers: when they hold no record of
/// the hash, S still finds the holder the fourth nearest names.
#[tokio::test(flavor = "multi_thread")]
async fn a_miss_the_nearest_dht_peers_cannot_answer_finds_a_holder_further_out() -> Result<()> {
    serve_miss_discovery_case(DiscoveryCase::DhtFinalBatch, 0).await
}

/// S is one of the peers a holder publishes to, so it pulls from that holder
/// with no other peer to ask.
#[tokio::test(flavor = "multi_thread")]
async fn a_holder_in_the_nodes_own_record_store_is_pulled_from() -> Result<()> {
    serve_miss_discovery_case(DiscoveryCase::OwnRecordSpanning, 0).await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_directory_origin_past_the_open_fanout_is_opened() -> Result<()> {
    serve_miss_discovery_case(DiscoveryCase::DirectoryPastFanout, 0).await
}

#[tokio::test(flavor = "multi_thread")]
async fn no_covering_candidate_refuses_before_any_chunk() -> Result<()> {
    serve_miss_discovery_case(DiscoveryCase::NoCoveringCandidate, 0).await
}

/// The refusal for a walk whose only candidate is unreachable names that
/// walk on its log line (#2366).
#[tokio::test(flavor = "multi_thread")]
async fn an_unreachable_only_candidate_refuses_with_the_walk_on_the_line() -> Result<()> {
    serve_miss_discovery_case(DiscoveryCase::DeadOnly, 0).await
}

/// A directory origin that answers its open `Declined` is opened once and then
/// negative-cached: unlike a `NotFound`, which asks for a fill, a `Declined`
/// says "stop asking". The next serve for the hash skips it in the first
/// round, and the origin-directory supplement does not count the skip again:
/// the refusal line reads `skipped=1`, not `skipped=2` (#2366).
#[tokio::test(flavor = "multi_thread")]
async fn a_negative_cached_only_candidate_is_skipped_once_per_walk() -> Result<()> {
    let spans = support::capture_spans();
    let (_block_guard, payload, hash) = two_block_blob()?;
    let ab_pool_id = B256::repeat_byte(0xA4);
    // A refuses every open `Declined`.
    let a_sk = fresh_key();
    let a_id = a_sk.public();
    let a_signer = Arc::new(PrivateKeySigner::random());
    let (ep_a, a_addr) = local_endpoint(a_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let task_a = spawn_refusing_server(
        ep_a.clone(),
        a_signer,
        stream_domain(),
        (u64::try_from(payload.len())?, RATE),
        StreamError::Declined,
        RefuseDiscovery::AtOpen,
        None,
    );
    let s_buyer = Arc::new(PrivateKeySigner::random());
    let a_dht = DhtNodeId::from_bytes(*a_id.as_bytes());
    let discovery = FixtureDiscovery::directory_only(vec![a_dht], U256::ZERO);
    let leaf_eth = Arc::new(PrivateKeySigner::random());
    let leaf_pool_id = B256::repeat_byte(0x3F);
    let (handler_s, s_target, ep_s, _recorded, _cache_s, s_operator, _s_metrics, _) =
        build_serving_node(
            ab_pool_id,
            &s_buyer,
            discovery,
            CandidateCache::new(),
            &[(a_id, a_addr)],
            &[(leaf_pool_id, leaf_eth.address())],
            U256::from(DEPOSIT_MICRO_USDC),
        )
        .await?;
    let task_s = spawn_server(ep_s.clone(), handler_s);

    let leaf_sk = fresh_key();
    let leaf_node_id = B256::from(*leaf_sk.public().as_bytes());
    let (leaf_ep, _) = local_endpoint(leaf_sk, vec![]).await?;
    for _ in 0..2 {
        let pulled = leaf_paced_pull(
            &leaf_ep,
            s_target.clone(),
            leaf_node_id,
            &leaf_eth,
            s_operator,
            leaf_pool_id,
            hash,
            RATE,
            None,
        )
        .await;
        let Err(err) = pulled else {
            anyhow::bail!("S must refuse when its only candidate holds nothing");
        };
        anyhow::ensure!(
            format!("{err:#}").contains("delivery refused"),
            "S must refuse before committing: {err:#}"
        );
    }
    // S logs each refusal after it has sent it, so the second line can land just
    // after the leaf reads its refusal: wait for it.
    let refusal_lines = || {
        spans
            .events(
                "serve-miss: refusing the request",
                "hash",
                &hash.to_string(),
            )
            .into_iter()
            .filter(|l| l.get("path").map(String::as_str) == Some("pull_leg_miss"))
            .collect::<Vec<_>>()
    };
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut lines = refusal_lines();
    while lines.len() < 2 && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
        lines = refusal_lines();
    }
    let [first, second] = lines.as_slice() else {
        anyhow::bail!("expected two pull_leg_miss refusal lines, got {lines:?}");
    };
    let field = |line: &std::collections::HashMap<String, String>, name: &str| {
        line.get(name).cloned().unwrap_or_default()
    };
    for (line, skipped, opened, absent) in [(first, "0", "1", "1"), (second, "1", "0", "0")] {
        anyhow::ensure!(
            field(line, "source") == "directory"
                && field(line, "discovered") == "1"
                && field(line, "skipped") == skipped
                && field(line, "opened") == opened
                && field(line, "absent") == absent
                && field(line, "holders") == "0"
                && field(line, "handshakes") == "0",
            "expected skipped={skipped} opened={opened} absent={absent}: {line:?}"
        );
    }
    shutdown([task_s, task_a], [&leaf_ep, &ep_s, &ep_a]).await?;
    Ok(())
}

/// The end-past-the-blob twin of `no_covering_candidate_refuses_before_any_chunk`:
/// the identical no-covering-candidate discovery (P covers block 0 only, D is
/// unreachable, no origin), but the leaf's requested end runs past the blob.
/// `pull_range_uncovered`'s coverage gate refuses before any chunk here too.
/// Its `missing_ranges` call clamps the end; an unclamped call errors on it,
/// and a gate that read the error as "not uncovered" would let a genuinely
/// uncovered range through into a stream that then truncates instead of a
/// clean refusal.
#[tokio::test(flavor = "multi_thread")]
async fn no_covering_candidate_with_end_past_the_blob_refuses_before_any_chunk() -> Result<()> {
    // `two_block_blob`'s fixed 16 KiB discovery-block override always yields a
    // 32 KiB blob; `serve_miss_discovery_case` builds its own copy (and its own
    // guard) from the same override, so this only needs the byte count, not a
    // second guard.
    let total_bytes: u64 = 2 * 16 * 1024;
    serve_miss_discovery_case(DiscoveryCase::NoCoveringCandidate, total_bytes + 4096).await
}

/// The holders a serve-miss discovers before it pulls, and what serving node S
/// then does with them: the leaf pulls the whole two-block blob through S, whose
/// candidate cache lists `first` ahead of the full holder O.
struct HolderPull {
    /// Blocks the first-ranked holder holds and advertises.
    first_blocks: &'static [u64],
    /// How many `cdn/client/v1` streams the full holder O answers with a
    /// signed `NotFound` before it serves.
    full_holder_refusals: usize,
}

/// What [`holder_pull_case`] observed at the first-ranked holder.
struct FirstHolderSeen {
    /// Requests it refused as a miss: bytes it was asked for and does not hold.
    refused_misses: u64,
    /// `cdn/client/v1` streams it ended, completed or failed.
    inbound_streams: u64,
    /// `cdn/client/v1` streams the full holder ended, completed or failed.
    full_holder_streams: u64,
}

/// Inbound `cdn/client/v1` streams `metrics` counts as ended, completed or failed.
fn inbound_streams_ended(metrics: &Arc<Metrics>) -> Result<u64> {
    let text = metrics
        .encode()
        .map_err(|e| anyhow::anyhow!("encode metrics: {e}"))?;
    let count = |name: &str| {
        let prefix = format!("decdn_{name}{{direction=\"inbound\"}} ");
        text.lines()
            .find_map(|l| l.strip_prefix(&prefix))
            .and_then(|v| v.trim().parse::<u64>().ok())
            .unwrap_or(0)
    };
    Ok(count("streams_completed_total") + count("streams_failed_total"))
}

/// Run one [`HolderPull`]: the leaf pulls the whole blob through S, which must
/// complete byte-exact from its discovered holders.
#[allow(clippy::too_many_lines)]
async fn holder_pull_case(case: HolderPull) -> Result<FirstHolderSeen> {
    let (_block_guard, payload, hash) = two_block_blob()?;
    let total_bytes = u64::try_from(payload.len()).unwrap_or(u64::MAX);
    let ab_pool_id = B256::repeat_byte(0xA4);
    let s_buyer = Arc::new(PrivateKeySigner::random());
    let (f_id, f_addr, f_eth, ep_f, task_f, _store_f, metrics_f) =
        spawn_block_holder(&payload, ab_pool_id, s_buyer.address(), case.first_blocks).await?;
    let (cache_o, hash_o, tmp_o) = cache_with_blob(&payload).await?;
    anyhow::ensure!(hash_o == hash, "full holder fixture hash mismatch");
    std::mem::forget(tmp_o);
    let (o_id, o_addr, o_eth, ep_o, task_o, store_o, metrics_o) = spawn_holder_on(
        cache_o,
        &payload,
        ab_pool_id,
        s_buyer.address(),
        Coverage::full(2),
        case.full_holder_refusals,
    )
    .await?;
    let f_dht = DhtNodeId::from_bytes(*f_id.as_bytes());
    let o_dht = DhtNodeId::from_bytes(*o_id.as_bytes());
    let first_coverage = Coverage::from_ranges(case.first_blocks.iter().map(|&b| b..b + 1));
    let opened = |node_id: DhtNodeId, coverage: Coverage, rtt_ms: u32| CachedCandidate {
        node_id,
        // The operator the node's earlier answer recovered to.
        operator: if node_id == f_dht { f_eth } else { o_eth },
        rate_per_mb: RATE,
        rtt_ms,
        coverage,
        total_bytes_hint: Some(total_bytes),
    };
    let candidate_cache = CandidateCache::new();
    let discovery = FixtureDiscovery {
        participants: HashSet::from([f_dht, o_dht]),
        operators: HashMap::new(),
        directory: HashMap::from([(U256::ZERO, vec![o_dht])]),
        dht_peers: Vec::new(),
        own_records: empty_record_store(),
        open_fanout: 5,
        max_rate_per_mb: 0,
        attestations: None,
    };
    candidate_cache.insert(
        ContentHash::from_bytes(*hash.as_bytes()),
        vec![
            opened(f_dht, first_coverage, 1),
            opened(o_dht, Coverage::full(2), 500),
        ],
    );
    let leaf_eth = Arc::new(PrivateKeySigner::random());
    let leaf_pool_id = B256::repeat_byte(0x2E);
    let (handler_s, s_target, ep_s, _recorded, _cache_s, s_operator, _s_metrics, _) =
        build_serving_node(
            ab_pool_id,
            &s_buyer,
            discovery,
            candidate_cache,
            &[(f_id, f_addr), (o_id, o_addr)],
            &[(leaf_pool_id, leaf_eth.address())],
            U256::from(DEPOSIT_MICRO_USDC),
        )
        .await?;
    let task_s = spawn_server(ep_s.clone(), handler_s);

    let leaf_sk = fresh_key();
    let leaf_node_id = B256::from(*leaf_sk.public().as_bytes());
    let (leaf_ep, _) = local_endpoint(leaf_sk, vec![]).await?;
    let outcome = leaf_paced_pull(
        &leaf_ep,
        s_target,
        leaf_node_id,
        &leaf_eth,
        s_operator,
        leaf_pool_id,
        hash,
        RATE,
        None,
    )
    .await?;
    anyhow::ensure!(outcome.completed, "leaf delivery did not complete");
    anyhow::ensure!(outcome.hash_ok, "leaf received bytes failed the hash check");
    anyhow::ensure!(
        outcome.received == total_bytes,
        "leaf received {} of {total_bytes} bytes",
        outcome.received
    );
    let paid = |store: &Arc<MemoryPoolStateStore>, provider: Address| -> Result<U256> {
        Ok(store
            .get(LaneKey {
                pool_id: ab_pool_id,
                signer: s_buyer.address(),
                provider,
            })?
            .map_or(U256::ZERO, |lane| lane.owed()))
    };
    anyhow::ensure!(
        paid(&store_o, o_eth)? > U256::ZERO,
        "the full holder must have served S"
    );
    let seen = FirstHolderSeen {
        refused_misses: counter_value(&metrics_f, "serve_stream_rejected_cache_miss_total")?,
        inbound_streams: inbound_streams_ended(&metrics_f)?,
        full_holder_streams: inbound_streams_ended(&metrics_o)?,
    };
    shutdown([task_s, task_f, task_o], [&leaf_ep, &ep_s, &ep_f, &ep_o]).await?;
    Ok(seen)
}

/// A serve-miss asks a partial holder only for bytes it advertised. The partial
/// holder ranks first but lacks block 0, where the pull starts; learning the
/// blob's size from it must not ask it for the whole blob, or a holder that
/// pulls through would start its own pull for bytes it does not have, and
/// partial holders asking each other form a loop.
#[tokio::test(flavor = "multi_thread")]
async fn a_serve_miss_asks_a_partial_holder_only_for_blocks_it_holds() -> Result<()> {
    let seen = holder_pull_case(HolderPull {
        first_blocks: &[1],
        full_holder_refusals: 0,
    })
    .await?;
    anyhow::ensure!(
        seen.refused_misses == 0,
        "the partial holder was asked for bytes it does not hold ({} refused misses)",
        seen.refused_misses
    );
    Ok(())
}

/// When the first run's holder answers the header handshake and then refuses
/// the paid pull at admission, the pull asks it again: it is the sole coverer
/// of block 0, where the pull starts. The first-ranked partial holder lacks
/// block 0, so it is never asked for bytes it does not hold.
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_first_run_asks_the_partial_holder_only_for_blocks_it_holds() -> Result<()> {
    // The full holder refuses its first two paid streams at admission.
    let seen = holder_pull_case(HolderPull {
        first_blocks: &[1],
        full_holder_refusals: 2,
    })
    .await?;
    anyhow::ensure!(
        seen.refused_misses == 0,
        "the partial holder was asked for bytes it does not hold ({} refused misses)",
        seen.refused_misses
    );
    Ok(())
}

/// A serve-miss runs its header handshake against the holder its first run
/// uses, so that run adopts the handshake's primed pull. The first-ranked
/// holder lacks block 0, where the pull starts, and the whole pull goes to the
/// full holder, so S opens no stream to the first-ranked holder at all and one
/// stream to the full holder.
#[tokio::test(flavor = "multi_thread")]
async fn a_serve_miss_handshakes_with_the_first_runs_holder() -> Result<()> {
    let seen = holder_pull_case(HolderPull {
        first_blocks: &[1],
        full_holder_refusals: 0,
    })
    .await?;
    anyhow::ensure!(
        seen.inbound_streams == 0,
        "S opened {} streams to the first-ranked holder, which the first run does not use",
        seen.inbound_streams
    );
    // One stream at the full holder: the handshake's primed pull, which the
    // first run adopts. A run that opened its own pull would make it two.
    anyhow::ensure!(
        seen.full_holder_streams == 1,
        "the full holder ended {} streams; the first run must adopt the handshake's pull",
        seen.full_holder_streams
    );
    Ok(())
}

/// How the requester in [`opens_upstream_for`] opens its stream.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Opens {
    /// With the client binding of its operator address, paying on its lane.
    Bound,
    /// With no binding, as one of S's free peers: S quotes it zero, so it needs
    /// no lane and proves no address.
    UnboundFreePeer,
}

/// The longest a refusal in [`opens_upstream_for`] may take. S does no pool,
/// chain or upstream work for one, so this only has to clear a slow runner.
const REFUSAL_BUDGET: Duration = Duration::from_secs(5);

/// Ask `target` for `hash` with no client binding, and return once the first
/// response accepts. A refusal is an error that names its signed reason.
async fn open_unbound(
    ep: &iroh::Endpoint,
    target: EndpointAddr,
    pool_id: B256,
    hash: Hash,
) -> Result<()> {
    let conn = ep.connect(target, ALPN_CLIENT).await?;
    let (mut send, mut recv) = conn.open_bi().await?;
    let req = StreamRequest {
        hash: *hash.as_bytes(),
        namespace_id: decdn_protocol::client::NO_NAMESPACE,
        payment_pool: decdn_protocol::PoolAccount::eip155(CHAIN_ID, [0x34; 20]),
        pool_id: pool_id.into(),
        byte_offset: 0,
        byte_len: 0,
        timestamp_us: now_us(),
    };
    write_frame(&mut send, &encode_stream_request(&req, None)?).await?;
    let (resp, ext) = read_client_response(&mut recv).await?;
    anyhow::ensure!(resp.body.ok, "delivery refused: {:?}", ext.error());
    Ok(())
}

/// Serve one requester's open for a blob S lacks. `claim` maps the requester's
/// operator address and `NodeId` to the one participating operator in S's
/// registry and the `NodeId` it claims. Returns whether S opened an upstream
/// leg; a refusal must be a signed `NotFound` within [`REFUSAL_BUDGET`], with no
/// upstream open.
async fn opens_upstream_for(
    opens: Opens,
    claim: impl FnOnce(Address, DhtNodeId) -> Option<(Address, DhtNodeId)>,
) -> Result<bool> {
    let (_block_guard, _payload, hash) = two_block_blob()?;

    // Upstream U answers opens, then holds every client stream open unanswered,
    // so each of S's opens for the blob stays in progress for the whole test.
    let u_sk = fresh_key();
    let u_id = u_sk.public();
    let (ep_u, addr_u) = local_endpoint(u_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let u_streams = Arc::new(AtomicUsize::new(0));
    let task_u = spawn_a_counting_stalling_server(ep_u.clone(), Arc::clone(&u_streams));
    let u_dht = DhtNodeId::from_bytes(*u_id.as_bytes());

    let requester_sk = fresh_key();
    let requester_key = requester_sk.public();
    let requester_id = B256::from(*requester_key.as_bytes());
    let requester_eth = Arc::new(PrivateKeySigner::random());
    let requester_pool = B256::repeat_byte(0x60);
    let mut discovery = FixtureDiscovery::directory_only(vec![u_dht], U256::ZERO);
    if let Some((operator, node_id)) = claim(
        requester_eth.address(),
        DhtNodeId::from_bytes(requester_id.0),
    ) {
        discovery.participants.insert(node_id);
        discovery.operators.insert(operator, node_id);
    }

    let free_peers = match opens {
        Opens::Bound => vec![],
        Opens::UnboundFreePeer => vec![requester_key],
    };
    let (handler_s, s_target, ep_s, _recorded, _cache_s, s_operator, s_metrics, _) =
        build_serving_node_with(
            B256::repeat_byte(0xA5),
            &Arc::new(PrivateKeySigner::random()),
            discovery,
            CandidateCache::new(),
            &[(u_id, addr_u)],
            &[(requester_pool, requester_eth.address())],
            U256::from(DEPOSIT_MICRO_USDC),
            &free_peers,
        )
        .await?;
    let task_s = spawn_server_concurrent(ep_s.clone(), handler_s);
    let (ep_requester, _) = local_endpoint(requester_sk, vec![]).await?;

    let request = async {
        match opens {
            Opens::Bound => leaf_paced_pull(
                &ep_requester,
                s_target,
                requester_id,
                &requester_eth,
                s_operator,
                requester_pool,
                hash,
                RATE,
                None,
            )
            .await
            .map(|_| ()),
            Opens::UnboundFreePeer => {
                open_unbound(&ep_requester, s_target, requester_pool, hash).await
            }
        }
    };
    let upstream_open = async {
        while u_streams.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let asked_at = std::time::Instant::now();
    let opened = tokio::time::timeout(Duration::from_secs(20), async {
        tokio::select! {
            () = upstream_open => Ok(true),
            answer = request => {
                let err = answer
                    .err()
                    .ok_or_else(|| anyhow::anyhow!("the request was served"))?;
                anyhow::ensure!(
                    format!("{err:#}").contains("NotFound"),
                    "the refusal is a miss on the wire: {err:#}"
                );
                let took = asked_at.elapsed();
                anyhow::ensure!(took < REFUSAL_BUDGET, "the refusal took {took:?}");
                Ok(false)
            }
        }
    })
    .await
    .map_err(|_| anyhow::anyhow!("no refusal and no upstream open"))??;
    if !opened {
        tokio::time::sleep(Duration::from_millis(250)).await;
        anyhow::ensure!(
            u_streams.load(Ordering::SeqCst) == 0,
            "a refused request opened an upstream leg"
        );
        anyhow::ensure!(
            counter_value(&s_metrics, "serve_stream_rejected_cache_miss_total")? == 1,
            "the refusal counts as a cache miss"
        );
    }
    shutdown([task_s, task_u], [&ep_requester, &ep_s, &ep_u]).await?;
    Ok(opened)
}

/// S runs its network miss path only for a requester that is not a node
/// (ADR 005 § Pull-through). A participating operator's node that asks for a
/// blob S lacks gets a signed `NotFound` at once and opens no upstream leg, so
/// proxies never chain and partial holders never pull for each other (#2224). A
/// client's request for the same blob opens S's upstream leg.
#[tokio::test(flavor = "multi_thread")]
async fn a_participating_requester_gets_not_found_with_no_upstream_open() -> Result<()> {
    anyhow::ensure!(
        !opens_upstream_for(Opens::Bound, |operator, node_id| Some((operator, node_id))).await?
    );
    anyhow::ensure!(opens_upstream_for(Opens::Bound, |_, _| None).await?);
    Ok(())
}

/// A `NodeId` claim is its operator's statement alone. A client whose `NodeId` a
/// participating operator claims signs with its own address, so S still serves
/// it as a client.
#[tokio::test(flavor = "multi_thread")]
async fn a_client_whose_node_id_another_operator_claims_is_served() -> Result<()> {
    let other = PrivateKeySigner::random().address();
    anyhow::ensure!(opens_upstream_for(Opens::Bound, |_, node_id| Some((other, node_id))).await?);
    Ok(())
}

/// A requester that proves no address is a client, whatever its `NodeId`: a
/// free peer pays on no lane and may open with no binding, and S opens its
/// upstream leg for it, also when a participating operator claims that
/// `NodeId`.
#[tokio::test(flavor = "multi_thread")]
async fn an_unbound_free_peer_is_served_as_a_client() -> Result<()> {
    anyhow::ensure!(opens_upstream_for(Opens::UnboundFreePeer, |_, _| None).await?);
    let operator = PrivateKeySigner::random().address();
    anyhow::ensure!(
        opens_upstream_for(Opens::UnboundFreePeer, |_, node_id| Some((
            operator, node_id
        )))
        .await?
    );
    Ok(())
}

/// A participating operator that downloads from another `NodeId` than the one it
/// claims, as with its operator key in a client, is a client there.
#[tokio::test(flavor = "multi_thread")]
async fn a_participating_operator_on_another_node_id_is_served() -> Result<()> {
    let node = DhtNodeId::from_bytes([0x77; 32]);
    anyhow::ensure!(opens_upstream_for(Opens::Bound, |operator, _| Some((operator, node))).await?);
    Ok(())
}

/// #2178: a holder that refuses a leg with a signed `NotFound` — the wire shape
/// of a seller's per-signer live-cap refusal — is waited on and asked again when
/// no other candidate covers its range, and is not suppressed for the hash. Every
/// leaf stream on the hash completes; none ends short after payment.
///
/// Holder A covers block 0 only and holder B block 1 only, so B is the sole
/// coverer of block 1. B refuses its first TWO `cdn/client/v1` streams. The
/// live-open ranking decides whether S's handshake goes to A or to B, so B's
/// first stream is either its lane or the handshake; with two refusals, B's
/// lane is refused at least once on either order. Dropping B on that refusal
/// would end the miss pull with block 1 unfetched, and suppressing B would
/// take it out of every other stream's candidate walk on the hash.
#[allow(clippy::too_many_lines)]
async fn sole_coverer_refusal_is_retried(leaves: usize) -> Result<()> {
    let block: u64 = 16 * 1024;
    let _block_guard = decdn_protocol::override_discovery_block_bytes_for_test(block);
    anyhow::ensure!(
        decdn_protocol::discovery_block_bytes() == block,
        "override did not take"
    );
    let payload_len = usize::try_from(2 * block).unwrap_or(usize::MAX);
    let payload: Vec<u8> = (0..payload_len)
        .map(|i| u8::try_from(i % 251).unwrap_or(0))
        .collect();
    let hash = support::register_payload(&payload);
    let total_bytes = 2 * block;

    let ab_pool_id = B256::repeat_byte(0xA2);
    let s_buyer = Arc::new(PrivateKeySigner::random());
    let (a_id, a_addr, _, ep_a, task_a, _store_a) = spawn_partial_holder(
        &payload,
        ab_pool_id,
        s_buyer.address(),
        Coverage::from_ranges(Some(0..1)),
        0,
    )
    .await?;
    let (b_id, b_addr, b_eth, ep_b, task_b, store_b) = spawn_partial_holder(
        &payload,
        ab_pool_id,
        s_buyer.address(),
        Coverage::from_ranges(Some(1..2)),
        2,
    )
    .await?;
    let providers = vec![
        DhtNodeId::from_bytes(*a_id.as_bytes()),
        DhtNodeId::from_bytes(*b_id.as_bytes()),
    ];

    let leaf_eths: Vec<Arc<PrivateKeySigner>> = (0..leaves)
        .map(|_| Arc::new(PrivateKeySigner::random()))
        .collect();
    let leaf_lanes: Vec<(B256, Address)> = leaf_eths
        .iter()
        .zip(0x2Fu8..)
        .map(|(eth, byte)| (B256::repeat_byte(byte), eth.address()))
        .collect();
    let (handler_s, s_target, ep_s, _recorded, cache_s, s_operator, s_metrics, origin_s) =
        build_serving_node(
            ab_pool_id,
            &s_buyer,
            FixtureDiscovery::directory_only(providers, U256::ZERO),
            CandidateCache::new(),
            &[(a_id, a_addr), (b_id, b_addr)],
            &leaf_lanes,
            U256::from(DEPOSIT_MICRO_USDC),
        )
        .await?;
    let task_s = spawn_server(ep_s.clone(), handler_s);

    // Every leaf pulls the whole blob from S at once: the sibling streams the
    // issue names, sharing S's one fill on the hash or opening their own.
    let mut leaf_eps = Vec::new();
    let mut pulls = Vec::new();
    for (eth, &(pool_id, _)) in leaf_eths.iter().zip(&leaf_lanes) {
        let leaf_sk = fresh_key();
        let leaf_node_id = B256::from(*leaf_sk.public().as_bytes());
        let (leaf_ep, _) = local_endpoint(leaf_sk, vec![]).await?;
        leaf_eps.push(leaf_ep.clone());
        let eth = Arc::clone(eth);
        let target = s_target.clone();
        pulls.push(tokio::spawn(async move {
            leaf_paced_pull(
                &leaf_ep,
                target,
                leaf_node_id,
                &eth,
                s_operator,
                pool_id,
                hash,
                RATE,
                None,
            )
            .await
        }));
    }
    for (ix, pull) in pulls.into_iter().enumerate() {
        let outcome = pull.await??;
        anyhow::ensure!(
            outcome.completed,
            "leaf {ix}'s paid delivery must not end short on a refused leg"
        );
        anyhow::ensure!(outcome.hash_ok, "leaf {ix}'s bytes failed the hash check");
        anyhow::ensure!(
            outcome.received == total_bytes,
            "leaf {ix} received {} of {total_bytes} bytes",
            outcome.received
        );
    }
    anyhow::ensure!(
        cache_s.has(hash).await?,
        "S must promote the assembled blob on a complete delivery"
    );
    // B's refused run was waited on, not dropped, and B served block 1 on the
    // retry. The refusals are still metered, but none suppressed B.
    anyhow::ensure!(
        counter_value(&s_metrics, "node_pull_backpressure_backoffs_total")? >= 1,
        "the refused run must have been waited on, not dropped"
    );
    anyhow::ensure!(
        counter_value(&s_metrics, "node_pull_backpressure_exhausted_total")? == 0,
        "the refusal cleared inside the wait budget"
    );
    anyhow::ensure!(
        counter_value(&s_metrics, "node_pull_leg_no_progress_total")? == 0,
        "every leg of the retried assembly made progress (#2194)"
    );
    anyhow::ensure!(
        counter_value(&s_metrics, "node_pull_refused_total")? >= 1
            && counter_value(&s_metrics, "node_pull_refused_unattributable_total")? >= 1,
        "the refusal is still metered"
    );
    anyhow::ensure!(
        !origin_s.is_suppressed(b_id, hash),
        "a backpressure refusal must not suppress the holder for the hash"
    );
    let lane_b = LaneKey {
        pool_id: ab_pool_id,
        signer: s_buyer.address(),
        provider: b_eth,
    };
    let b_paid = store_b
        .get(lane_b)?
        .ok_or_else(|| anyhow::anyhow!("holder B lane vanished"))?
        .owed();
    anyhow::ensure!(
        b_paid > U256::ZERO,
        "B must have served block 1 on the retry"
    );

    shutdown([task_s, task_a, task_b], [&ep_s, &ep_a, &ep_b]).await?;
    for leaf_ep in leaf_eps {
        leaf_ep.close().await;
    }
    Ok(())
}

/// #2178: the sole coverer of block 1 refuses every stream for backpressure.
/// The pull waits on it through the whole wait budget, then drops it: the
/// leaf's stream ends short, the exhaustion is metered once, and the holder is
/// suppressed for the hash so the next miss does not wait on it again. The
/// budget bounds the pull well under the outer pull deadline. The other
/// holder covers only block 0, so once the sole coverer leaves, the pull ends
/// rather than wait on a holder that covers none of the work left.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::too_many_lines)]
async fn a_sole_coverer_that_never_stops_refusing_is_dropped() -> Result<()> {
    let block: u64 = 16 * 1024;
    let _block_guard = decdn_protocol::override_discovery_block_bytes_for_test(block);
    anyhow::ensure!(
        decdn_protocol::discovery_block_bytes() == block,
        "override did not take"
    );
    let payload_len = usize::try_from(2 * block).unwrap_or(usize::MAX);
    let payload: Vec<u8> = (0..payload_len)
        .map(|i| u8::try_from(i % 251).unwrap_or(0))
        .collect();
    let hash = support::register_payload(&payload);

    let ab_pool_id = B256::repeat_byte(0xA2);
    let s_buyer = Arc::new(PrivateKeySigner::random());
    let (a_id, a_addr, _, ep_a, task_a, _store_a) = spawn_partial_holder(
        &payload,
        ab_pool_id,
        s_buyer.address(),
        Coverage::from_ranges(Some(0..1)),
        0,
    )
    .await?;
    let (b_id, b_addr, _, ep_b, task_b, _store_b) = spawn_partial_holder(
        &payload,
        ab_pool_id,
        s_buyer.address(),
        Coverage::from_ranges(Some(1..2)),
        usize::MAX,
    )
    .await?;
    let providers = vec![
        DhtNodeId::from_bytes(*a_id.as_bytes()),
        DhtNodeId::from_bytes(*b_id.as_bytes()),
    ];
    let leaf_eth = Arc::new(PrivateKeySigner::random());
    let leaf_pool = B256::repeat_byte(0x2F);
    let (handler_s, s_target, ep_s, _recorded, _cache_s, s_operator, s_metrics, origin_s) =
        build_serving_node(
            ab_pool_id,
            &s_buyer,
            FixtureDiscovery::directory_only(providers, U256::ZERO),
            CandidateCache::new(),
            &[(a_id, a_addr), (b_id, b_addr)],
            &[(leaf_pool, leaf_eth.address())],
            U256::from(DEPOSIT_MICRO_USDC),
        )
        .await?;
    let task_s = spawn_server(ep_s.clone(), handler_s);

    let leaf_sk = fresh_key();
    let leaf_node_id = B256::from(*leaf_sk.public().as_bytes());
    let (leaf_ep, _) = local_endpoint(leaf_sk, vec![]).await?;
    let started = std::time::Instant::now();
    let pulled = leaf_paced_pull(
        &leaf_ep,
        s_target,
        leaf_node_id,
        &leaf_eth,
        s_operator,
        leaf_pool,
        hash,
        RATE,
        None,
    )
    .await;
    let elapsed = started.elapsed();
    // Block 1 has no source left, so S ends the stream short with a
    // mid-stream refusal after the block 0 it holds.
    let Err(err) = pulled else {
        anyhow::bail!("block 1 has no source that serves it, so the stream must end short");
    };
    anyhow::ensure!(
        format!("{err:#}").contains("leaf saw stream error: Declined"),
        "S must end the stream with a mid-stream refusal: {err:#}"
    );
    anyhow::ensure!(
        counter_value(&s_metrics, "node_pull_backpressure_backoffs_total")? >= 6,
        "the pull must wait out the whole budget before it drops the holder"
    );
    anyhow::ensure!(
        counter_value(&s_metrics, "node_pull_backpressure_exhausted_total")? == 1,
        "the exhausted budget is metered once"
    );
    anyhow::ensure!(
        origin_s.is_suppressed(b_id, hash),
        "a holder that outlasts the budget is suppressed for the hash"
    );
    anyhow::ensure!(
        elapsed < std::time::Duration::from_secs(90),
        "the wait budget bounds the pull, took {elapsed:?}"
    );

    shutdown([task_s, task_a, task_b], [&ep_s, &ep_a, &ep_b]).await?;
    leaf_ep.close().await;
    Ok(())
}

/// #2178, one leaf stream: see [`sole_coverer_refusal_is_retried`].
#[tokio::test(flavor = "multi_thread")]
async fn a_sole_coverer_backpressure_refusal_is_retried_not_dropped() -> Result<()> {
    sole_coverer_refusal_is_retried(1).await
}

/// #2178, sibling leaf streams on one hash: a refused leg on the sole coverer
/// fails none of them. See [`sole_coverer_refusal_is_retried`].
#[tokio::test(flavor = "multi_thread")]
async fn sibling_streams_survive_a_sole_coverer_backpressure_refusal() -> Result<()> {
    sole_coverer_refusal_is_retried(2).await
}

/// #2178 at admission: the sole holder answers S's discovery open as a holder,
/// and its admission refuses the adopted stream at its first proof with a
/// `NotFound` before any byte — where a node's load shed and per-signer cap
/// refuse a hit. That refusal is backpressure like one at the open: the run
/// waits and asks again, the holder is not suppressed, and the leaf's paid
/// delivery completes.
#[tokio::test(flavor = "multi_thread")]
async fn a_refusal_at_admission_of_the_adopted_stream_is_backpressure() -> Result<()> {
    let block: u64 = 16 * 1024;
    let _block_guard = decdn_protocol::override_discovery_block_bytes_for_test(block);
    let payload_len = usize::try_from(2 * block)?;
    let payload: Vec<u8> = (0..payload_len)
        .map(|i| u8::try_from(i % 251).unwrap_or(0))
        .collect();
    let hash = support::register_payload(&payload);
    let total_bytes = 2 * block;

    let ab_pool_id = B256::repeat_byte(0xA6);
    let s_buyer = Arc::new(PrivateKeySigner::random());
    // The only holder refuses its first stream: the discovery open S adopts.
    let (h_id, h_addr, _, ep_h, task_h, _store_h) = spawn_partial_holder(
        &payload,
        ab_pool_id,
        s_buyer.address(),
        Coverage::full(2),
        1,
    )
    .await?;
    let h_dht = DhtNodeId::from_bytes(*h_id.as_bytes());
    let leaf_eth = Arc::new(PrivateKeySigner::random());
    let leaf_pool_id = B256::repeat_byte(0x6A);
    let (handler_s, s_target, ep_s, _recorded, cache_s, s_operator, s_metrics, origin_s) =
        build_serving_node(
            ab_pool_id,
            &s_buyer,
            FixtureDiscovery::directory_only(vec![h_dht], U256::ZERO),
            CandidateCache::new(),
            &[(h_id, h_addr)],
            &[(leaf_pool_id, leaf_eth.address())],
            U256::from(DEPOSIT_MICRO_USDC),
        )
        .await?;
    let task_s = spawn_server(ep_s.clone(), handler_s);

    let leaf_sk = fresh_key();
    let leaf_node_id = B256::from(*leaf_sk.public().as_bytes());
    let (leaf_ep, _) = local_endpoint(leaf_sk, vec![]).await?;
    let outcome = leaf_paced_pull(
        &leaf_ep,
        s_target,
        leaf_node_id,
        &leaf_eth,
        s_operator,
        leaf_pool_id,
        hash,
        RATE,
        None,
    )
    .await?;
    anyhow::ensure!(
        outcome.completed && outcome.hash_ok && outcome.received == total_bytes,
        "the leaf's paid delivery must complete after the refused leg is asked again"
    );
    anyhow::ensure!(
        cache_s.has(hash).await?,
        "S must promote the blob on a complete delivery"
    );
    anyhow::ensure!(
        counter_value(&s_metrics, "node_pull_backpressure_backoffs_total")? >= 1,
        "the refusal at admission must be waited on as backpressure"
    );
    anyhow::ensure!(
        counter_value(&s_metrics, "node_pull_backpressure_exhausted_total")? == 0,
        "the refusal cleared inside the wait budget"
    );
    anyhow::ensure!(
        !origin_s.is_suppressed(h_id, hash),
        "a refusal at admission must not suppress the holder for the hash"
    );
    shutdown([task_s, task_h], [&leaf_ep, &ep_s, &ep_h]).await?;
    Ok(())
}

/// Spin up an assigned origin O for `payload`: its store starts empty and only
/// its filesystem origin holds the blob, its outboard and its size proof. So O
/// answers a voucher-less discovery open from its origin's size proof and
/// serves a paid open through its own-origin spine, which fills its store from
/// its origin (#1116). Seeds S's lane on `ab_pool_id` keyed by `s_buyer_addr`.
async fn spawn_fs_origin_node(
    payload: &[u8],
    ab_pool_id: B256,
    s_buyer_addr: Address,
) -> Result<(
    iroh::PublicKey,
    std::net::SocketAddr,
    Address,
    iroh::Endpoint,
    tokio::task::JoinHandle<()>,
    Arc<CacheMetrics>,
)> {
    let (cache, _hash, cache_metrics, origin_tmp, cache_tmp) =
        cache_with_fs_origin_only(payload).await?;
    std::mem::forget(origin_tmp);
    std::mem::forget(cache_tmp);
    let sk = fresh_key();
    let id = sk.public();
    let eth = Arc::new(PrivateKeySigner::random());
    let store = Arc::new(MemoryPoolStateStore::new());
    store.record(&LaneState::hydrate(
        ab_pool_id,
        s_buyer_addr,
        eth.address(),
        U256::from(DEPOSIT_MICRO_USDC),
        u64::MAX,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    ))?;
    let metrics = Arc::new(Metrics::new());
    let limiter = permissive_limiter(&metrics);
    let domains = HandlerDomains {
        stream_dom: stream_domain(),
        voucher: voucher_dom(),
        binding: binding_dom(),
    };
    let handler = build_handler_full_configured(
        id,
        &eth,
        &metrics,
        limiter,
        cache,
        store as Arc<dyn PoolStateStore>,
        RATE,
        &domains,
        16,
        |_| {},
    )?;
    let (ep, addr) = local_endpoint(sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let task = spawn_a_server(ep.clone(), handler);
    Ok((id, addr, eth.address(), ep, task, cache_metrics))
}

/// The serve-miss pull leg reaches a directory origin whose store is empty
/// (#1117 on the ranged path): O answers S's voucher-less discovery open from
/// its origin's size proof, S plans every block on it, the leaf's paid delivery
/// completes, and O reads the blob and its outboard from its origin once.
#[tokio::test(flavor = "multi_thread")]
async fn a_serve_miss_pulls_from_a_directory_origin_with_an_empty_store() -> Result<()> {
    let spans = support::capture_spans();
    let payload: Vec<u8> = (0..64 * 1024u32).map(|i| (i % 251) as u8).collect();
    let hash = support::register_payload(&payload);
    let total_bytes = u64::try_from(payload.len())?;
    let ab_pool_id = B256::repeat_byte(0xA7);
    let s_buyer = Arc::new(PrivateKeySigner::random());
    let (o_id, o_addr, _, ep_o, task_o, o_cache_metrics) =
        spawn_fs_origin_node(&payload, ab_pool_id, s_buyer.address()).await?;
    let o_dht = DhtNodeId::from_bytes(*o_id.as_bytes());

    let leaf_eth = Arc::new(PrivateKeySigner::random());
    let leaf_pool_id = B256::repeat_byte(0x7A);
    let (handler_s, s_target, ep_s, _recorded, cache_s, s_operator, _s_metrics, origin_s) =
        build_serving_node(
            ab_pool_id,
            &s_buyer,
            FixtureDiscovery::directory_only(vec![o_dht], U256::ZERO),
            CandidateCache::new(),
            &[(o_id, o_addr)],
            &[(leaf_pool_id, leaf_eth.address())],
            U256::from(DEPOSIT_MICRO_USDC),
        )
        .await?;
    let task_s = spawn_server(ep_s.clone(), handler_s);

    let leaf_sk = fresh_key();
    let leaf_node_id = B256::from(*leaf_sk.public().as_bytes());
    let (leaf_ep, _) = local_endpoint(leaf_sk, vec![]).await?;
    let outcome = leaf_paced_pull(
        &leaf_ep,
        s_target,
        leaf_node_id,
        &leaf_eth,
        s_operator,
        leaf_pool_id,
        hash,
        RATE,
        None,
    )
    .await?;
    anyhow::ensure!(
        outcome.completed && outcome.hash_ok && outcome.received == total_bytes,
        "the leaf's paid delivery must complete through the directory origin"
    );
    anyhow::ensure!(
        cache_s.has(hash).await?,
        "S must promote the blob on a complete delivery"
    );
    anyhow::ensure!(
        o_cache_metrics.pull_through_bytes.get() == support::own_origin_egress(&payload)?,
        "O must read the blob and its outboard from its origin once, got {} bytes",
        o_cache_metrics.pull_through_bytes.get()
    );
    anyhow::ensure!(
        !origin_s.is_suppressed(o_id, hash),
        "a directory origin that serves the blob must not be negative-cached"
    );
    let o = o_id.to_string();
    let discovery = spans
        .matching("discovery_open", "hash", &hash.to_string())
        .into_iter()
        .filter(|s| s.fields.get("peer") == Some(&o))
        .count();
    anyhow::ensure!(discovery == 1, "S asks O once, got {discovery}");
    shutdown([task_s, task_o], [&leaf_ep, &ep_s, &ep_o]).await?;
    Ok(())
}

/// Many concurrent misses for one upstream with a slow chain view: every miss
/// opens on the node's one shared connection to it, and every open waits for
/// its first voucher at once. The upstream bounds unpaid opens only by the
/// connection's stream cap, so it resets none with `RATE_LIMITED`, and every
/// miss fills.
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::too_many_lines)]
async fn many_concurrent_misses_share_one_upstream() -> Result<()> {
    let misses = 14;
    let payloads: Vec<Vec<u8>> = (0..misses)
        .map(|i| vec![u8::try_from(i).unwrap_or(u8::MAX); 64 * 1024])
        .collect();
    let hashes: Vec<Hash> = payloads.iter().map(support::register_payload).collect();
    let refs: Vec<&[u8]> = payloads.iter().map(Vec::as_slice).collect();
    let (cache_a, _tmp_a) = cache_with_blobs(&refs).await?;
    let a_sk = fresh_key();
    let a_id = a_sk.public();
    let a_eth = Arc::new(PrivateKeySigner::random());
    let b_buyer = Arc::new(PrivateKeySigner::random());
    let pool_id = B256::repeat_byte(0xA4);
    let store_a = Arc::new(MemoryPoolStateStore::new());
    store_a.record(&LaneState::hydrate(
        pool_id,
        b_buyer.address(),
        a_eth.address(),
        U256::from(DEPOSIT_MICRO_USDC),
        u64::MAX,
        U256::ZERO,
        None,
        decdn_incentive::LaneChain::NONE,
    ))?;
    let metrics_a = Arc::new(Metrics::new());
    let domains = HandlerDomains {
        stream_dom: stream_domain(),
        voucher: voucher_dom(),
        binding: binding_dom(),
    };
    // A slow chain view: every pool read takes a while, so every concurrent
    // miss's stream waits in admission at once.
    let pool_view = Arc::new(SlowPoolView {
        status: decdn_node::pool_view::PoolStatus {
            owner: b_buyer.address(),
            remaining: U256::from(DEPOSIT_MICRO_USDC),
            lifecycle: decdn_node::pool_view::Lifecycle::Open,
        },
        delay: Duration::from_millis(300),
    }) as Arc<dyn decdn_node::pool_view::PoolView>;
    let handler_a = support::build_handler_full_configured(
        a_id,
        &a_eth,
        &metrics_a,
        permissive_limiter(&metrics_a),
        cache_a,
        store_a as Arc<dyn PoolStateStore>,
        RATE,
        &domains,
        4 * misses,
        |deps| support::set_pool_view(deps, pool_view),
    )?;
    let (ep_a, addr_a) = local_endpoint(a_sk, vec![ALPN_CLIENT.to_vec()]).await?;
    let task_a = spawn_a_server(ep_a.clone(), handler_a);

    let b_sk = fresh_key();
    let b_id = b_sk.public();
    let (ep_b, _addr_b) = local_endpoint(b_sk, vec![]).await?;
    learn_addr(&ep_b, EndpointAddr::new(a_id).with_ip_addr(addr_a)).await?;
    let local_rep = Arc::new(LocalReputation::new(LocalReputationConfig::default())?);
    let b_metrics = Arc::new(Metrics::new());
    let a_dht = DhtNodeId::from_bytes(*a_id.as_bytes());
    let buyer = Arc::new(StubOpener {
        pool_id,
        deposit: U256::from(DEPOSIT_MICRO_USDC),
        signer: Arc::clone(&b_buyer),
        voucher_domain: voucher_dom(),
        recorded: Arc::new(Mutex::new(Vec::new())),
    }) as Arc<dyn PoolOpener>;
    let (origin, engine, _engine_tmp) = build_origin_multi_hash(
        &ep_b,
        DhtNodeId::from_bytes(*b_id.as_bytes()),
        &hashes,
        buyer,
        &local_rep,
        &b_metrics,
        &[a_dht],
        DEFAULT_TEST_PULL_DEADLINES.0,
        DEFAULT_TEST_PULL_DEADLINES.1,
    )
    .await;

    let fetched = tokio::time::timeout(
        Duration::from_mins(1),
        futures_util::future::join_all(hashes.iter().map(|&hash| pull(&origin, hash))),
    )
    .await
    .map_err(|_| anyhow::anyhow!("the concurrent misses hung"))?;
    for (i, got) in fetched.into_iter().enumerate() {
        let got = got.map_err(|e| anyhow::anyhow!("miss {i} failed: {e}"))?;
        anyhow::ensure!(matches!(got, Pulled::Filled), "miss {i} returned {got:?}");
    }
    for (hash, payload) in hashes.iter().zip(&payloads) {
        anyhow::ensure!(support::fetch_blob(&engine, *hash).await?.as_ref() == payload.as_slice());
    }
    anyhow::ensure!(
        counter_value(&metrics_a, "serve_stream_rejected_stream_cap_full_total")? == 0,
        "the upstream reset no open with RATE_LIMITED"
    );

    shutdown([task_a], [&ep_b, &ep_a]).await?;
    Ok(())
}

/// A relay forwards its upstream's attestation in the signed answer of an open,
/// and writes it to disk only once the client pays and the first verified bytes
/// land (ADR 022 § Origin Attestation).
#[tokio::test(flavor = "multi_thread")]
async fn a_relay_persists_an_attestation_only_once_paid_bytes_land() -> Result<()> {
    use decdn_node::attestations::{ATTESTATIONS_DIR, Attestations};

    let payload = vec![0x6Eu8; usize::try_from(4 * CHUNK_BYTES)?];
    let hash = support::register_payload(&payload);
    let data_dir = tempfile::tempdir()?;
    let relay = Arc::new(Attestations::open(
        test_support::verifier(),
        data_dir.path(),
        None,
    ));
    let files = || -> Result<usize> {
        Ok(std::fs::read_dir(data_dir.path().join(ATTESTATIONS_DIR))?.count())
    };

    let as_pool_id = B256::repeat_byte(0xC1);
    let s_buyer = Arc::new(PrivateKeySigner::random());
    let (a_id, a_addr, _, ep_a, task_a) =
        spawn_node_a(&payload, as_pool_id, s_buyer.address()).await?;
    let leaf_eth = Arc::new(PrivateKeySigner::random());
    let leaf_pool_id = B256::repeat_byte(0xC2);
    let discovery = FixtureDiscovery {
        attestations: Some(Arc::clone(&relay)),
        ..FixtureDiscovery::directory_only(
            vec![DhtNodeId::from_bytes(*a_id.as_bytes())],
            U256::ZERO,
        )
    };
    let (handler_s, s_target, ep_s, _recorded, _cache, s_operator, _metrics, _origin) =
        build_serving_node(
            as_pool_id,
            &s_buyer,
            discovery,
            CandidateCache::new(),
            &[(a_id, a_addr)],
            &[(leaf_pool_id, leaf_eth.address())],
            U256::from(DEPOSIT_MICRO_USDC),
        )
        .await?;
    let task_s = spawn_server(ep_s.clone(), handler_s);

    let leaf_sk = fresh_key();
    let leaf_node_id = B256::from(*leaf_sk.public().as_bytes());
    let (leaf_ep, _) = local_endpoint(leaf_sk, vec![]).await?;
    let mut leaf = leaf_opens_paid_stream(
        &leaf_ep,
        s_target,
        leaf_node_id,
        &leaf_eth,
        leaf_pool_id,
        hash,
    )
    .await?;
    let any = decdn_cache::ANY_NAMESPACE;
    anyhow::ensure!(
        relay.live(hash.as_bytes(), any).is_some(),
        "the open answered under the upstream's attestation"
    );
    relay.flush();
    anyhow::ensure!(files()? == 0, "nobody paid, so no file");

    leaf_sends_voucher(
        &mut leaf.send,
        &leaf_eth,
        s_operator,
        leaf_pool_id,
        CHUNK_BYTES,
        min_payment(CHUNK_BYTES, RATE),
    )
    .await?;
    while leaf.delivered < CHUNK_BYTES {
        match read_client(&mut leaf.recv).await? {
            ClientMessage::ChunkData(chunk) => leaf.delivered += chunk.bytes().len() as u64,
            other => anyhow::bail!("unexpected message mid-delivery: {other:?}"),
        }
    }
    relay.flush();
    anyhow::ensure!(files()? == 1, "the paid bytes landed");

    leaf.conn.close(0u32.into(), b"done");
    shutdown([task_a, task_s], [&leaf_ep, &ep_s, &ep_a]).await?;
    let restarted = Attestations::open(test_support::verifier(), data_dir.path(), None);
    anyhow::ensure!(restarted.live(hash.as_bytes(), any).is_some());
    Ok(())
}

/// A paid pull whose bytes fail verification leaves the upstream's attestation
/// in memory: only verified bytes write it to disk (ADR 022 § Origin
/// Attestation).
#[tokio::test(flavor = "multi_thread")]
async fn a_pull_that_lands_no_verified_byte_persists_no_attestation() -> Result<()> {
    use decdn_node::attestations::{ATTESTATIONS_DIR, Attestations};

    let hash = support::register_payload([0x71u8; 4096]);
    let data_dir = tempfile::tempdir()?;
    let relay = Arc::new(Attestations::open(
        test_support::verifier(),
        data_dir.path(),
        None,
    ));
    let as_pool_id = B256::repeat_byte(0xC3);
    let s_buyer = Arc::new(PrivateKeySigner::random());
    let (a_id, a_addr, _, ep_a, task_a) = spawn_lying_node_a(vec![0x72u8; 4096]).await?;
    let leaf_eth = Arc::new(PrivateKeySigner::random());
    let leaf_pool_id = B256::repeat_byte(0xC4);
    let discovery = FixtureDiscovery {
        attestations: Some(Arc::clone(&relay)),
        ..FixtureDiscovery::directory_only(
            vec![DhtNodeId::from_bytes(*a_id.as_bytes())],
            U256::ZERO,
        )
    };
    let (handler_s, s_target, ep_s, _recorded, _cache, s_operator, metrics, _origin) =
        build_serving_node(
            as_pool_id,
            &s_buyer,
            discovery,
            CandidateCache::new(),
            &[(a_id, a_addr)],
            &[(leaf_pool_id, leaf_eth.address())],
            U256::from(DEPOSIT_MICRO_USDC),
        )
        .await?;
    let task_s = spawn_server(ep_s.clone(), handler_s);

    let leaf_sk = fresh_key();
    let leaf_node_id = B256::from(*leaf_sk.public().as_bytes());
    let (leaf_ep, _) = local_endpoint(leaf_sk, vec![]).await?;
    let outcome = leaf_paced_pull(
        &leaf_ep,
        s_target,
        leaf_node_id,
        &leaf_eth,
        s_operator,
        leaf_pool_id,
        hash,
        RATE,
        None,
    )
    .await;
    anyhow::ensure!(!outcome.is_ok_and(|o| o.hash_ok));
    assert_counter(
        &metrics,
        "node_pull_through_upstream_verify_failed_total",
        1,
    )?;
    let any = decdn_cache::ANY_NAMESPACE;
    anyhow::ensure!(relay.live(hash.as_bytes(), any).is_some(), "still offered");
    relay.flush();
    let files = std::fs::read_dir(data_dir.path().join(ATTESTATIONS_DIR))?.count();
    anyhow::ensure!(files == 0, "no verified byte landed, so no file");

    shutdown([task_a, task_s], [&leaf_ep, &ep_s, &ep_a]).await?;
    Ok(())
}
