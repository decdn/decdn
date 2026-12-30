//! Node runtime: owns the iroh endpoint, metrics server, and protocol router.

mod addr_publish;
mod low_disk;
mod reachability;
pub mod reload;
mod store_failure;

pub(crate) use reload::emit_config_notices;
pub use reload::{LogLevelApply, LogLevelSetter, ReloadSnapshot, RuntimeReloadState};

use crate::chain_events::boot_retry::{BOOT_CHAIN_RETRY_BUDGET, BootRetry};

use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use decdn_cache::{
    CacheEngine, FilesystemOrigin, HttpOrigin, Origin, OriginRoot, S3Credentials, S3Origin,
    S3OriginConfig,
};
use decdn_client::Connections;
use decdn_common::config::{
    ResolvedDiscovery, ResolvedNetwork, ResolvedOrigin, ResolvedOriginEntry, ResolvedS3Credentials,
};
use iroh::address_lookup::{DnsAddressLookup, MemoryLookup, PkarrPublisher};
use iroh::endpoint::{BindOpts, IdleTimeout, QuicTransportConfig, VarInt, presets};
use iroh::{Endpoint, EndpointAddr, PublicKey, RelayMap, RelayMode, RelayUrl, SecretKey};

use addr_publish::node_publish_filter;
use noq_proto::congestion::Bbr3Config;
use store_failure::StoreFailure;
use tokio::sync::oneshot;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::admin;
use crate::dht::{DhtRateLimiter, ParticipatingSet};
use crate::dispatch::ConnectionLimiter;
use crate::handlers::client::{ClientHandler, ClientProtocol, MAX_CLIENT_STREAMS};
use crate::handlers::dht::DhtHandler;
use crate::metrics;
use crate::payment_settlement::PoolSettlementService;
use crate::pool_store::PersistentPoolStateStore;
use crate::router::{HandshakeLimits, Router};
use crate::stop_handle::StopHandle;
use alloy::network::EthereumWallet;
use alloy::primitives::{Address, U256};
use alloy::providers::{Provider, ProviderBuilder};
use alloy::signers::local::PrivateKeySigner;
use decdn_common::address::parse_nonzero_address;
use decdn_common::config::ResolvedConfig;
use decdn_common::redact::{
    redact_userinfo, sanitize_err_chain, sanitize_error_sources, sanitize_rpc_display,
};
use decdn_incentive::PoolStateStore;
use decdn_incentive::eth_identity;

/// Ceiling on each bounded shutdown stage: the router close ([`close_router`]),
/// the final redeem sweep, and the drain of spawned tasks after the endpoint and
/// metrics server have been signalled to stop. Sized comfortably larger than the
/// sum of the DHT handler's accept + read + close timeouts (see
/// `handlers::dht::FIRST_STREAM_TIMEOUT` + `READ_TIMEOUT` + `CLOSE_TIMEOUT`)
/// so in-flight handlers finish naturally, and than an endpoint close's
/// `3 * PTO` wait; each stage's give-up branch only fires as a
/// safety net. Once a store is dead it also bounds the stages that wait on one
/// ([`StoreFailure::bound`]).
const SHUTDOWN_DEADLINE: Duration = Duration::from_secs(15);

/// Period between DHT record-store GC sweeps. 60s is well below the 1-hour
/// record TTL, so an expired record frees its publisher's quota promptly.
const RECORD_STORE_GC_INTERVAL: Duration = Duration::from_mins(1);

/// Period between free-disk probes of the cache volume. The probe has its own
/// timer, so neither `cache.eviction_tick_secs` nor a slow sweep delays the stop
/// of a running fill.
const LOW_DISK_PROBE_INTERVAL: Duration = Duration::from_secs(1);

/// Sampling period for the load-shed controller's egress-bytes EWMA. One
/// second keeps the `ResourcePressure` policy's egress-budget check
/// responsive to short bursts, without sampling so often that the EWMA
/// mostly reflects request-arrival jitter.
const EGRESS_EWMA_INTERVAL: Duration = Duration::from_secs(1);

/// Interval between periodic GC sweeps of the DHT rate-limiter's per-peer
/// keyed map (#645). 60s is comfortably larger than the longest realistic
/// bucket refill window, so the sweep is essentially free when the keyspace
/// is empty.
const DHT_RATE_LIMIT_GC_INTERVAL: Duration = Duration::from_mins(1);

/// Interval between periodic GC sweeps of the serve rate-limiter's per-peer
/// keyed map (#645). Matches `DHT_RATE_LIMIT_GC_INTERVAL` — the keyed
/// limiters share the same keyspace-cleanup mental model.
/// Separate constant so a future tune to one limiter doesn't drag the other.
const SERVE_RATE_LIMIT_GC_INTERVAL: Duration = Duration::from_mins(1);

/// Period between periodic sweeps of the local per-peer reputation store
/// (ADR 008 §Local Score Calculation). `LocalReputation::evict` drops
/// entries for peers that have been idle long enough that their EWMA is
/// no longer a useful ranking signal, so the store does not grow
/// unbounded with every peer ever observed. 1h matches the DHT
/// bucket-refresh cadence — reputation and routing-table hygiene share
/// the same operator mental model for peer-state cleanup.
const REPUTATION_EVICT_INTERVAL: Duration = Duration::from_hours(1);

/// QUIC-level idle timeout: the transport closes a connection if no
/// packets arrive for this long. Set to match ADR 005's 30s
/// connection-lifetime ceiling.
///
/// Because [`QUIC_KEEP_ALIVE_INTERVAL`] (10s) is shorter than this
/// timeout, healthy peers keep refreshing it via PING ACKs and the QUIC
/// idle reaper rarely fires on its own — that is the spec's intent (see
/// ADR 005: "below the idle timeout to prevent NAT middleboxes from
/// dropping the mapping"). The QUIC timer is a defense-in-depth floor
/// for genuinely silent paths (e.g. peer crash / network partition); the
/// "close 30s after last stream and no unacked vouchers" rule is
/// application-layer and lives in the cdn/client/v1 handler's serve loop
/// (`handlers::client::APP_IDLE_TIMEOUT`), which reaps keep-alive'd-but-
/// streamless connections the transport timer cannot.
pub(crate) const QUIC_MAX_IDLE_TIMEOUT: Duration = Duration::from_secs(30);

/// Interval between QUIC PING keep-alive frames. Per ADR 005 §Connection
/// lifetime, endpoints SHOULD send PINGs at 10s intervals — strictly
/// less than [`QUIC_MAX_IDLE_TIMEOUT`] so a single dropped PING doesn't
/// trip the idle reaper, and well below the typical NAT mapping timeout
/// so middleboxes don't drop the path under quiet load. Quinn applies
/// this on every connection regardless of role, so this endpoint emits
/// keep-alives on both client- and server-initiated connections.
const QUIC_KEEP_ALIVE_INTERVAL: Duration = Duration::from_secs(10);

/// Maximum number of concurrent bidirectional streams a peer may open on
/// a single connection. Sized for `cdn/client/v1` (the largest cap in
/// ADR 005 §Concurrent stream limits: client=100, dht=1).
/// `QuicTransportConfig` is per-endpoint, not per-ALPN, so the QUIC
/// layer can only enforce the union of these caps; tighter per-ALPN
/// limits are enforced inside each handler.
const QUIC_MAX_CONCURRENT_BIDI_STREAMS: u32 = 100;

/// Per-stream QUIC receive window on the endpoint: the most unread data a peer
/// may send on one stream of a connection it opened to this node (ADR 005
/// § Frame ceilings).
///
/// No peer sends bulk data to a node on a connection the peer opened: the
/// largest frame a node reads there is one [`decdn_protocol::MAX_DHT_FRAME`]. So the endpoint's
/// windows are sized to the frames, and they bound what a stalled peer can park
/// in the transport buffers below the frame reader. A peer can send a stream's
/// later bytes and hold back its first, and the transport keeps the
/// out-of-order data until the read times out.
const QUIC_INBOUND_STREAM_RECEIVE_WINDOW: u32 = 128 * 1024;

/// Connection-level QUIC receive window on the endpoint: the most unread data a
/// peer may send across every stream of a connection it opened to this node,
/// on every ALPN. It holds 100 concurrent
/// [`decdn_protocol::MAX_CLIENT_CONTROL_FRAME`] requests
/// with room to spare.
const QUIC_INBOUND_RECEIVE_WINDOW: u32 = 1024 * 1024;

/// Per-stream QUIC receive window on a connection this node dials to pull from
/// an upstream ([`quic_pull_transport_config`]). One pull leg rides one stream,
/// so this bounds one leg at about 160 MB/s at a 100 ms round trip.
const QUIC_PULL_STREAM_RECEIVE_WINDOW: u32 = 16 * 1024 * 1024;

/// Connection-level QUIC receive window on a connection this node dials to pull
/// from an upstream. Every leg to one upstream shares this connection, so this
/// bounds them together at about 640 MB/s at a 100 ms round trip. The node
/// chooses the upstream, and a leg that stalls ends its stream, which frees
/// what the upstream parked on it.
const QUIC_PULL_RECEIVE_WINDOW: u32 = 64 * 1024 * 1024;

/// The most data this node keeps sent and not yet acknowledged on one
/// connection, across all its streams. It bounds what the node serves to one
/// downstream client or node in one round trip. The congestion window holds the
/// bytes actually in flight to the path's measured capacity, so the memory
/// spent tracks delivered throughput. It matches the client's 64 MiB stream
/// window, so a lone client stream can fill its window.
const QUIC_SEND_WINDOW: u64 = 64 * 1024 * 1024;

// Every inbound frame fits in one stream's window, a stream's window fits in
// its connection's, and every pull window is at least its inbound counterpart.
const _: () = assert!(QUIC_INBOUND_STREAM_RECEIVE_WINDOW >= decdn_protocol::MAX_DHT_FRAME);
const _: () =
    assert!(QUIC_INBOUND_STREAM_RECEIVE_WINDOW >= decdn_protocol::MAX_CLIENT_CONTROL_FRAME);
const _: () = assert!(QUIC_INBOUND_STREAM_RECEIVE_WINDOW <= QUIC_INBOUND_RECEIVE_WINDOW);
const _: () = assert!(QUIC_PULL_STREAM_RECEIVE_WINDOW <= QUIC_PULL_RECEIVE_WINDOW);
const _: () = assert!(QUIC_PULL_RECEIVE_WINDOW >= QUIC_INBOUND_RECEIVE_WINDOW);

/// The startup fallback for the operator fee-share seed (ADR 041) when
/// `PaymentPool.operatorBps()` cannot be read: a conservative UNDER-estimate of
/// the reference deployment's 6000 bps, which only makes the `margin`
/// serve-economics policy's buy ceiling more conservative (it assumes MORE
/// future serve revenue is skimmed by fees than the pool actually takes),
/// never a griefing surface.
const OPERATOR_BPS_FLOOR: u16 = 4000;

/// The most of the boot deadline the best-effort fee-share reads may spend on
/// retries. It covers a short provider blip; a longer outage falls back to the
/// floor share and leaves the rest of the deadline to the fail-closed reads.
const FEE_SHARE_BOOT_BUDGET: Duration = Duration::from_mins(1);

/// Apply an explicit client poll interval to a freshly built provider,
/// overriding alloy's localhost-detected 250 ms default (#1011).
///
/// The one consumer is `PendingTransactionBuilder::get_receipt`'s heartbeat
/// (alloy-provider `heart.rs`), which the node awaits in `payment_settlement`
/// and `buyer_pool` — so this bounds how fast a node awaiting a mined
/// settlement / pool tx re-polls for its receipt, and alloy's 250 ms localhost
/// default would otherwise hammer a dev anvil for the life of every pending tx.
///
/// `set_poll_interval` uses interior mutability, so this applies to the
/// already-constructed provider and returns it unchanged in type —
/// wallet/nonce-filler providers route through it too, because `client()` is a
/// default `Provider` trait method available on every provider. The interval
/// comes from `blockchain.receipt_poll_interval_ms`.
fn with_poll_interval<P: Provider>(provider: P, interval: Duration) -> P {
    provider.client().set_poll_interval(interval);
    provider
}

/// Keep every iroh ALPN listener closed until the blacklist sync reports one
/// clean boot snapshot + operator-scope enforcement pass. The closure is the explicit seam
/// that makes it impossible to construct the `Router` on either pending or
/// failed readiness.
async fn gate_listener_on_blacklist_sync<T>(
    readiness: oneshot::Receiver<crate::blacklist_watcher::InitialSyncResult>,
    start_listener: impl FnOnce() -> T,
) -> anyhow::Result<T> {
    readiness
        .await
        .context("blacklist sync exited before initial sync completed")?
        .map_err(anyhow::Error::msg)
        .context("initial ContentBlacklist sync unavailable")?;
    Ok(start_listener())
}

type HttpUrl = alloy::transports::http::reqwest::Url;

/// Construct the HTTP-provider roles owned by the node runtime (#1252).
///
/// Keeping these constructors together makes the pending-transaction poll
/// interval and wallet nonce policy single-sourced while preserving separate
/// provider instances for every consumer.
///
/// Every provider sends through [`crate::rpc_metrics::metered_http_client`],
/// so each JSON-RPC request the node makes counts on
/// `decdn_rpc_requests_total`.
///
/// One factory serves one chain: the governance chain, or one payment chain.
/// Its wallet providers bind the signer to that chain's id, so a transaction
/// built for one chain cannot be signed for another.
#[derive(Clone)]
struct ProviderFactory {
    url: HttpUrl,
    chain_id: u64,
    metrics: Arc<metrics::Metrics>,
}

impl ProviderFactory {
    const fn new(url: HttpUrl, chain_id: u64, metrics: Arc<metrics::Metrics>) -> Self {
        Self {
            url,
            chain_id,
            metrics,
        }
    }

    fn client(&self) -> alloy::rpc::client::RpcClient {
        crate::rpc_metrics::metered_http_client(self.url.clone(), &self.metrics)
    }

    fn read_only(&self, interval: Duration) -> impl Provider + Clone + use<> {
        with_poll_interval(
            ProviderBuilder::new().connect_client(self.client()),
            interval,
        )
    }

    fn seller_wallet(
        &self,
        signer: PrivateKeySigner,
        interval: Duration,
    ) -> impl Provider + Clone + use<> {
        self.wallet(signer, interval)
    }

    fn buyer_wallet(
        &self,
        signer: PrivateKeySigner,
        interval: Duration,
    ) -> impl Provider + Clone + use<> {
        self.wallet(signer, interval)
    }

    fn wallet(
        &self,
        signer: PrivateKeySigner,
        interval: Duration,
    ) -> impl Provider + Clone + use<> {
        use alloy::signers::Signer as _;
        let signer = signer.with_chain_id(Some(self.chain_id));
        // The send-leg marker lets the buyer's `openPool` / `topUp` / `approve`,
        // the reclaim sweep and the seller's `redeemMany` tell a send request
        // that failed in transport from a chain read that failed before it. The
        // gas filler sends an estimate with headroom on top, so a call whose
        // path costs more in the block it mines in still fits (#2730).
        with_poll_interval(
            ProviderBuilder::new()
                .disable_recommended_fillers()
                .layer(decdn_incentive::tx::SendLegLayer)
                .filler(decdn_incentive::tx::GasHeadroomFiller::default())
                .with_simple_nonce_management()
                .fetch_chain_id()
                .wallet(EthereumWallet::from(signer))
                .connect_client(self.client()),
            interval,
        )
    }
}

/// The endpoint's [`QuicTransportConfig`]: every connection a peer opens to
/// this node, and every connection the node dials outside its pull map. Its
/// receive windows are the inbound ones. Tests build their own config via the
/// same builder when they need to shorten the idle timeout to keep the test
/// runtime under a second.
fn quic_transport_config() -> anyhow::Result<QuicTransportConfig> {
    transport_config(
        QUIC_INBOUND_STREAM_RECEIVE_WINDOW,
        QUIC_INBOUND_RECEIVE_WINDOW,
    )
}

/// The [`QuicTransportConfig`] of each `cdn/client/v1` connection this node
/// dials to pull from an upstream: the endpoint's config with receive windows
/// sized for bulk data.
fn quic_pull_transport_config() -> anyhow::Result<QuicTransportConfig> {
    transport_config(QUIC_PULL_STREAM_RECEIVE_WINDOW, QUIC_PULL_RECEIVE_WINDOW)
}

/// The node's [`QuicTransportConfig`] with the given receive windows.
fn transport_config(
    stream_receive_window: u32,
    receive_window: u32,
) -> anyhow::Result<QuicTransportConfig> {
    let idle_timeout: IdleTimeout = QUIC_MAX_IDLE_TIMEOUT.try_into().map_err(|e| {
        anyhow::anyhow!(
            "BUG: QUIC_MAX_IDLE_TIMEOUT={QUIC_MAX_IDLE_TIMEOUT:?} not representable as IdleTimeout: {e}"
        )
    })?;
    Ok(QuicTransportConfig::builder()
        .max_idle_timeout(Some(idle_timeout))
        .keep_alive_interval(QUIC_KEEP_ALIVE_INTERVAL)
        .max_concurrent_bidi_streams(VarInt::from_u32(QUIC_MAX_CONCURRENT_BIDI_STREAMS))
        // No ALPN reads a unidirectional stream, so a peer may open none and
        // parks no unread data on one.
        .max_concurrent_uni_streams(VarInt::from_u32(0))
        .stream_receive_window(VarInt::from_u32(stream_receive_window))
        .receive_window(VarInt::from_u32(receive_window))
        .send_window(QUIC_SEND_WINDOW)
        // BBR3 over the default Cubic. Congestion control lives at the sender, so
        // this governs the bytes the node serves to a downstream client or node.
        // BBR paces to the path's measured bandwidth and round trip instead of
        // treating loss as the sole congestion signal, so a high-latency,
        // lossy long-haul link — where a single Cubic flow backs off hard — keeps
        // the pipe full without needing many parallel flows to compensate.
        .congestion_controller_factory(Arc::new(Bbr3Config::default()))
        .build())
}

/// Spawn a periodic task onto `tasks`: burn the first tick, then run `tick`
/// every `interval` until the returned stop signal is sent (or its sender is
/// dropped). Every tick body here is synchronous, so `tick` is a plain
/// `FnMut()` run to completion inside the task.
///
/// The `biased; stop-before-tick` select keeps shutdown prompt: the stop arm is
/// polled first, so a signalled stop returns without waiting out the current
/// `interval`. A stop arm that failed to return would instead stall shutdown by
/// up to one full `interval`, which the runtime's normal path would mask as a
/// "task slow to drain" rather than a bug. `spawn_periodic_exits_promptly_on_shutdown`
/// pins that a signalled stop returns promptly and that the first tick is
/// burned; `spawn_periodic_fires_the_tick_body` pins that ticks otherwise run.
///
/// The first tick is burned so the first pass lands one interval after startup
/// rather than on the same tick as bring-up. `name` labels the shutdown log.
fn spawn_periodic<F>(
    tasks: &mut JoinSet<()>,
    name: &'static str,
    interval: Duration,
    mut tick: F,
) -> oneshot::Sender<()>
where
    F: FnMut() + Send + 'static,
{
    let (stop_tx, mut stop_rx) = oneshot::channel::<()>();
    tasks.spawn(async move {
        let mut ticker = tokio::time::interval(interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        ticker.tick().await;
        loop {
            tokio::select! {
                biased;
                _ = &mut stop_rx => {
                    tracing::debug!(task = name, "periodic task shutdown signal received");
                    return;
                }
                _ = ticker.tick() => tick(),
            }
        }
    });
    stop_tx
}

/// One run of the load sampler: fold the last interval's egress into the shed
/// controller, publish the load gauges, and while the free disk is low end one
/// stalled stream.
fn sample_load(
    shed: &crate::load_shed::LoadShedController,
    warming: &crate::warming_allowance::WarmingAllowance,
    metrics: &metrics::Metrics,
    cache: &CacheEngine,
) {
    let bps = shed.sample_egress(EGRESS_EWMA_INTERVAL.as_secs());
    metrics.load_shed_egress_bps(i64::try_from(bps).unwrap_or(i64::MAX));
    metrics.load_shed_pressure_active(shed.pressure_active());
    // Live concurrency against the shed high-water mark (#load-shed
    // telemetry), and how many upstream sources warming has cut off
    // (ADR 041), sampled on the same interval as the egress EWMA.
    metrics.load_shed_streams_in_flight(shed.node_in_flight());
    metrics.warming_sources_blocked(warming.blocked_source_count());
    low_disk::relieve(cache, shed);
}

/// Warn when the pin set cannot fit under the cache ceiling (#1130).
///
/// Pinned hashes are LRU-exempt (`eviction_candidates` filters them out), so a
/// pin set larger than `cache.cache_size_mb` makes the eviction driver's
/// high-water mark permanently unreachable: it will starve every tick while the
/// disk keeps growing. The hazard applies to every node however the pinned
/// content arrived, so this runs unconditionally at startup and on reload.
///
/// Warn rather than fail or truncate. The operator's pin set is a deliberate
/// statement about what this node must serve, and silently warming only part of
/// it would be worse than warming all of it noisily. Sizes come from the
/// origin-held index, so a hash the index cannot size contributes nothing and
/// the total is a **lower bound**. That matters: an origin that blocks `HEAD`
/// leaves the index empty and this check silently never fires. It is a cheap
/// early hint, not the authoritative signal — that is
/// `decdn_cache_evictions_starved_total` with `decdn_cache_bytes` at
/// `decdn_cache_size_limit_bytes`.
fn warn_if_pins_exceed_cache(cache: &decdn_cache::CacheEngine, cache_size_mb: u64) {
    let pinned = cache.pinned_snapshot();
    let pinned_bytes: u64 = pinned
        .iter()
        .filter_map(|h| cache.origin_held_size(decdn_cache::Hash::from_bytes(*h.as_bytes())))
        .fold(0u64, u64::saturating_add);
    let limit_bytes = cache_size_mb.saturating_mul(1024 * 1024);
    if pinned_bytes > limit_bytes {
        tracing::warn!(
            pinned_count = pinned.len(),
            pinned_bytes,
            cache_size_mb,
            limit_bytes,
            "cache.pinned_hashes is larger than cache.cache_size_mb; pinned blobs are \
             LRU-exempt, so the eviction driver can never reach its high-water target and \
             disk use will exceed the configured ceiling. Raise cache_size_mb or trim the \
             pin set (#1130)"
        );
    }
}

/// Emit one `debug` line for a per-peer rate-limiter GC sweep that pruned
/// buckets. Shared by the DHT and serve rate-limiter GC ticks.
fn log_keyspace_gc(kind: &'static str, sweep: Option<(usize, usize)>) {
    if let Some((before, after)) = sweep {
        tracing::debug!(
            before,
            after,
            dropped = before.saturating_sub(after),
            "{kind} rate-limit GC sweep complete"
        );
    }
}

/// Runtime infrastructure built during the front bring-up phase of [`run`].
///
/// A plain by-value bundle of the long-lived handles the rest of `run` (and the
/// shutdown sequence) consumes. `run` destructures it immediately so every
/// downstream call site keeps referring to the same-named locals.
struct Infra {
    node_metrics: Arc<metrics::Metrics>,
    secret_key: SecretKey,
    eth_signer: Arc<PrivateKeySigner>,
    /// The node's one set of store files: every pool's seller view, the
    /// settlement ledger and the buyer tables share it.
    store_files: Arc<crate::pool_store::PoolStoreFiles>,
    /// Every accepted pool, in configuration order: its deployment, its
    /// payment chain's providers and its seller store view. The voucher EIP-712
    /// domain derives from the same deployment the store keys rows by, so the
    /// two can never disagree.
    pools: Vec<PoolInfra>,
    /// The settlement ledger (#2598): the store files, through the ledger
    /// trait. Written by every pool's settlement service, read by
    /// `admin_v1_earnings`.
    settlement_ledger: Arc<dyn decdn_incentive::SettlementLedger>,
    /// Periodic lane-store flush timer (ADR 003 §Off-chain voucher state
    /// persistence). Aborted after one final durable flush on shutdown.
    lane_flush_task: tokio::task::JoinHandle<()>,
    /// Set once a store is dead, by the lane flush timer or by the eviction
    /// driver. It ends [`serve_until_shutdown`].
    store_failure: StoreFailure,
    node_origin: Option<crate::node_origin::NodeOrigin>,
    pull_through_origin: Option<Arc<crate::node_origin::NodeOrigin>>,
    cache: CacheEngine,
    /// Cache eviction policy selected by `cache.eviction_policy` (ADR 040).
    /// Injected into the eviction driver at spawn time
    /// ([`spawn_background_tasks`]); the engine itself never chooses a policy.
    eviction_policy: Arc<dyn decdn_cache::EvictionPolicy>,
    /// Shared ADR 040 frequency estimator, when built (`cache.eviction_policy`
    /// / `cache.admission_policy` == `"tinylfu"`, or `cache.serve_economics.policy`
    /// == `"margin"`). `None` when no consumer needs it. Threaded into
    /// [`crate::node_origin::NodeOriginConfig`] at spawn time
    /// ([`spawn_background_tasks`]) as the ADR 041 `margin` policy's heat input.
    frequency_estimator: Option<Arc<dyn decdn_cache::FrequencyEstimator>>,
    ep: Endpoint,
    /// One pooled `cdn/dht/v1` connection per peer, shared by every outbound
    /// DHT call (bootstrap, bucket refresh, republish, lookups). Every dial
    /// and connection driver runs on the main runtime.
    dht_conns: Connections,
    /// One pooled `cdn/client/v1` connection per upstream, shared by every
    /// pull leg. Each connection takes [`quic_pull_transport_config`], and
    /// every dial and connection driver runs on the main runtime.
    pull_conns: Connections,
    limiter: Arc<ConnectionLimiter>,
}

/// One accepted payment pool's bring-up state.
struct PoolInfra {
    /// The pool: payment chain id and contract address.
    deployment: crate::pool_store::Deployment,
    /// Providers on the pool's payment chain. Every pool read and every pool
    /// transaction goes through them, never through the governance chain's.
    providers: ProviderFactory,
    /// The pool's seller view over the shared store files.
    store: Arc<PersistentPoolStateStore>,
}

impl PoolInfra {
    /// The seller lane store, through the trait the handler and settlement use.
    fn lane_store(&self) -> Arc<dyn PoolStateStore> {
        Arc::clone(&self.store) as Arc<dyn PoolStateStore>
    }
}

/// Front bring-up phase: RPC preflight, eth keystore load, voucher-state
/// and receipt stores, cache + origin chain, iroh endpoint, and the
/// connection limiter. The two `reload_state` attach side effects run inline,
/// at their points in the bring-up order, so a SIGHUP delivered mid-bring-up
/// still finds a target.
#[allow(clippy::cognitive_complexity, clippy::too_many_lines)]
async fn build_infra(
    cfg: &ResolvedConfig,
    secret_key: SecretKey,
    reload_state: &RuntimeReloadState,
    node_metrics: Arc<metrics::Metrics>,
) -> anyhow::Result<Infra> {
    // Preflight: verify the RPC endpoint is reachable before the iroh endpoint
    // and the admin listener bind. The metrics listener is already up, so a
    // node that retries here answers scrapes with `decdn_node_boot_ready 0`;
    // the preflight's own retries show only in its `WARN` lines. Each attempt
    // has a 5 s timeout, and a transient failure that persists aborts after
    // `RPC_PREFLIGHT_MAX_ATTEMPTS`, so typos and dead endpoints still fail early.
    check_rpc_reachability(&cfg.blockchain.rpc_url).await?;
    // The preflight just reached the endpoint. Seed `decdn_rpc_healthy` to `1`
    // here, not after the boot chain reads: `/metrics` already serves, and a
    // registered gauge defaults to `0`, which the RPC alert reads as an outage
    // for the whole boot. The watchdog spawned in `spawn_background_tasks`
    // owns the gauge from then on.
    node_metrics.rpc_healthy(true);

    // Issue #406: load the Ethereum keystore into a live `PrivateKeySigner`
    // before the rest of startup so any password-source error (env unset,
    // missing file, prompt aborted) fails fast with a clear message rather
    // than after the cache + endpoint have been built. `decrypt_keystore`
    // runs scrypt/argon2 (hundreds of milliseconds to multi-second under
    // hardened KDF params), so it must run on a blocking thread to avoid
    // stalling the tokio runtime.
    let eth_signer = Arc::new(load_eth_signer(cfg).await?);
    tracing::info!(address = %eth_signer.address(), "loaded eth keystore");

    // Every accepted pool, with its payment chain's providers. Each pool's
    // identity probe runs against its own chain BEFORE the store opens, so a
    // typo'd chain id or contract address aborts bring-up before any row is
    // written under a deployment that does not exist.
    let pool_chains = accepted_pools(cfg, &node_metrics)?;
    for (deployment, providers) in &pool_chains {
        check_rpc_reachability(providers.url.as_str())
            .await
            .with_context(|| format!("payment chain of pool {}", deployment.pool_account()))?;
        check_deployment_preflight(
            providers.read_only(Duration::from_millis(
                cfg.blockchain.receipt_poll_interval_ms,
            )),
            *deployment,
            &BootRetry::new(DEPLOYMENT_PREFLIGHT_BUDGET, Arc::clone(&node_metrics)),
        )
        .await?;
    }

    // Open the off-chain voucher-state store (issue #527, ADR 003
    // §Off-chain voucher state persistence) before any handler that could
    // accept a voucher comes online, and take one seller view per pool over
    // it. The open performs disk I/O (file create + mode tighten + redb header
    // read) and each view hydrates its pool's lanes, so run both on a blocking
    // thread to avoid stalling the tokio runtime. Failure here MUST abort
    // startup: continuing with a fresh in-memory map silently reopens the
    // replay window the store exists to close. redb forbids a second
    // `Database` handle to one file, so the files open once and back every
    // view, the settlement ledger and the buyer tables.
    let pool_store_data_dir = cfg.identity.data_dir.clone();
    let deployments: Vec<crate::pool_store::Deployment> = pool_chains
        .iter()
        .map(|(deployment, _)| *deployment)
        .collect();
    let (store_files, views) = tokio::task::spawn_blocking(move || {
        let files = crate::pool_store::PoolStoreFiles::open(&pool_store_data_dir)?;
        let views = deployments
            .into_iter()
            .map(|deployment| files.seller_view(deployment).map(Arc::new))
            .collect::<Result<Vec<_>, _>>()?;
        Ok::<_, decdn_incentive::StoreError>((files, views))
    })
    .await
    .context("pool state store open task panicked")?
    .context("failed to open pool state store (issue #527 voucher replay guard)")?;
    let settlement_ledger: Arc<dyn decdn_incentive::SettlementLedger> =
        Arc::clone(&store_files) as Arc<dyn decdn_incentive::SettlementLedger>;
    let pools: Vec<PoolInfra> = pool_chains
        .into_iter()
        .zip(views)
        .map(|((deployment, providers), store)| PoolInfra {
            deployment,
            providers,
            store,
        })
        .collect();
    // Boot-time smoke test: read every persisted record so startup fails
    // fast on corruption / forward-incompatible schema, well before the
    // `cdn/client/v1` handler is constructed further down the bring-up.
    // That handler calls `load_all` again to bootstrap its in-memory lane
    // map — the duplicate read is by design. Infra bring-up hands the handler
    // the *store*, not a snapshot: a pre-built map threaded through
    // `ClientHandlerDeps` would couple this stage to the handler's internal
    // lane representation. Cost: one extra `load_all` on startup.
    for pool in &pools {
        let persisted_count = tokio::task::spawn_blocking({
            let store = pool.lane_store();
            move || store.load_all()
        })
        .await
        .context("pool state store load task panicked")?
        .context("failed to hydrate persisted lane state")?
        .len();
        tracing::info!(
            pool = %pool.deployment.pool_account(),
            lanes = persisted_count,
            "pool state store ready (issue #527 replay guard active)",
        );
    }

    // Background lane-store flush (ADR 003 §Off-chain voucher state persistence):
    // mirror the in-memory voucher watermark to disk every
    // `payment.voucher_commit_interval_ms`.
    let store_failure = StoreFailure::default();
    let lane_flush_task = tokio::spawn(flush_lanes(
        pools.iter().map(PoolInfra::lane_store).collect(),
        Duration::from_millis(cfg.payment.voucher_commit_interval_ms.max(1)),
        Arc::clone(&node_metrics),
        store_failure.clone(),
    ));
    // Node-to-node pull-through (#831, #856, ADR 037). Constructed empty up
    // front; its dependencies (DHT, buyer pool, reputation handles) don't exist
    // yet and are injected via `provision` once bring-up completes (below).
    // When the feature is off it is never created. `NodeOrigin` is `Clone`
    // over an `Arc<OnceLock<deps>>`, so the client handler's copy sees the
    // dependencies `provision`ed on this one and drives the window-paced pull
    // leg on a serve miss.
    let node_origin = cfg
        .cache
        .node_to_node_pull_through_enabled
        .then(crate::node_origin::NodeOrigin::new);
    let pull_through_origin = node_origin.clone().map(Arc::new);
    let origins = build_origins(cfg).await?;
    let cache = open_cache(cfg, Arc::clone(&node_metrics), &origins).await?;
    // Attach the cache and its origins to the reload state so SIGHUP
    // handlers can swap the pinned-hashes set (#276) and the origin list
    // (#3039) in place. Done immediately after the engine opens so a SIGHUP
    // delivered during the rest of startup will still find a target.
    reload_state.attach_cache(Some(cache.clone()));
    reload_state.attach_origins(origins);

    // Admission/eviction policy selection (ADR 040) plus the ADR 041 estimator
    // decoupling (see `wire_cache_policies`).
    let (eviction_policy, estimator) = wire_cache_policies(&cfg.cache, &cache);

    let retry = cfg.cache.origin_retry;
    tracing::info!(
        cache_dir = %cfg.cache.cache_dir.display(),
        has_origin = !cfg.cache.origins.is_empty(),
        origin_count = cfg.cache.origins.len(),
        origin_kinds = %origin_kinds_label(&cfg.cache.origins),
        pinned_hashes = cfg.cache.pinned_hashes.len(),
        // Origin retry policy (#285). Logged once at startup so operators
        // can audit the active resilience budget without hitting an RPC.
        retry_max_retries = retry.max_retries,
        retry_initial_backoff_ms = retry.initial_backoff_ms,
        retry_max_backoff_ms = retry.max_backoff_ms,
        retry_jitter_ratio = retry.jitter_ratio,
        "cache engine ready",
    );

    let transport_config =
        quic_transport_config().context("failed to build QUIC transport config")?;
    let ep = build_endpoint(&secret_key, &cfg.network, transport_config)
        .await
        .context("failed to build iroh endpoint")?;

    node_metrics
        .register_iroh_endpoint(&ep)
        .context("failed to register iroh metrics")?;
    let dht_conns = Connections::with_options(
        ep.clone(),
        decdn_protocol::ALPN_DHT,
        Some(tokio::runtime::Handle::current()),
        None,
    );
    let pull_conns = Connections::with_options(
        ep.clone(),
        decdn_protocol::ALPN_CLIENT,
        Some(tokio::runtime::Handle::current()),
        Some(quic_pull_transport_config().context("failed to build QUIC pull transport config")?),
    );

    let limiter = Arc::new(ConnectionLimiter::new(
        &cfg.security,
        Arc::clone(&node_metrics),
    ));
    limiter.set_geo_filter(
        crate::geo_filter::GeoFilter::from_security(&cfg.security)
            .context("failed to load the region deny list")?,
    );
    // Attach the limiter to the reload state so SIGHUP / admin reloads
    // can forward `[security]` changes via `ConnectionLimiter::reload`
    // (#235). Done immediately after construction so a SIGHUP delivered
    // during the rest of startup still finds a target.
    reload_state.attach_limiter(Some(Arc::clone(&limiter)));
    reload_state.attach_metrics(Arc::clone(&node_metrics));

    Ok(Infra {
        node_metrics,
        secret_key,
        eth_signer,
        store_files,
        pools,
        settlement_ledger,
        lane_flush_task,
        store_failure,
        node_origin,
        pull_through_origin,
        cache,
        eviction_policy,
        frequency_estimator: estimator,
        ep,
        dht_conns,
        pull_conns,
        limiter,
    })
}

/// By-value bundle of the endpoint, handlers, limiter, and blacklist
/// readiness receiver consumed when [`serve_until_shutdown`] builds the router.
/// Every field is moved into the router builder (or its gate), so none is
/// referenced by [`run`] after the serve call returns.
struct ServeInputs {
    ep: Endpoint,
    client_handler: Arc<ClientHandler>,
    dht_handler: Arc<DhtHandler>,
    blacklist_ready_rx: oneshot::Receiver<crate::blacklist_watcher::InitialSyncResult>,
    metrics: Arc<metrics::Metrics>,
}

/// Serve phase of [`run`] (#1253): build the paid-delivery router behind the
/// fail-closed blacklist gate, install the signal + SIGHUP streams, and run the
/// select loop until a shutdown signal arrives or a store is dead. Returns the
/// live [`Router`] and the observed [`ShutdownSignal`] so [`run`] can drive the
/// teardown sequence.
/// `drain_trigger` is borrowed, not consumed, because [`run`] still passes it to
/// [`shutdown`] afterwards.
#[allow(clippy::cognitive_complexity)]
async fn serve_until_shutdown(
    reload_state: &RuntimeReloadState,
    config_path: Option<&Path>,
    drain_trigger: &Arc<admin::DrainTrigger>,
    store_failure: &StoreFailure,
    serve_in: ServeInputs,
) -> anyhow::Result<(Router, ShutdownSignal)> {
    let ServeInputs {
        ep,
        client_handler,
        dht_handler,
        blacklist_ready_rx,
        metrics,
    } = serve_in;

    // No Client or DHT ALPN is registered before the mandatory first
    // global + operator-region blacklist enumeration and enforcement pass
    // succeeds. That pass runs inline in `build_chain_and_handlers`, before the
    // admin listener binds, and has always resolved by the time control
    // reaches this gate; a boot that retries it answers only `/metrics`. The
    // gate is the structural seam: the `Router` cannot be built on a
    // pending or failed sync. A *failed* initial sync is fail-closed the hard
    // way: the gate returns `Err`, `run` propagates it, and the process exits
    // rather than ever serving un-vetted content.
    let router = gate_listener_on_blacklist_sync(blacklist_ready_rx, || {
        Router::spawn(
            ep,
            vec![
                (
                    ClientProtocol::ALPN,
                    Box::new(ClientProtocol::new(client_handler)),
                ),
                (DhtHandler::ALPN, Box::new(dht_handler)),
            ],
            HandshakeLimits::default(),
            metrics,
        )
    })
    .await?;

    let signal = wait_for_shutdown(reload_state, config_path, drain_trigger, store_failure).await;
    tracing::info!(signal = %signal, "shutdown signal received; closing router");

    Ok((router, signal))
}

/// Reload the config on each SIGHUP until the node must stop, and say why.
async fn wait_for_shutdown(
    reload_state: &RuntimeReloadState,
    config_path: Option<&Path>,
    drain_trigger: &admin::DrainTrigger,
    store_failure: &StoreFailure,
) -> ShutdownSignal {
    // Install signal streams once, before entering the select loop.
    // tokio docs are explicit that `Signal::recv` is the supported way
    // to await repeated signals, and re-creating the stream per signal
    // is not — see `tokio::signal::unix::signal` for the reasoning.
    let mut shutdown_streams = ShutdownStreams::install();
    let mut hup_stream = HupStream::install();

    loop {
        tokio::select! {
            sig = shutdown_streams.recv() => break sig,
            () = hup_stream.recv() => {
                match config_path {
                    Some(path) => {
                        if let Err(err) = reload_state.reload(path).await {
                            tracing::warn!(error = %err, "config reload error");
                        }
                    }
                    None => {
                        tracing::warn!(
                            "SIGHUP received but no config file path is in use; ignoring"
                        );
                    }
                }
            }
            () = drain_trigger.wait() => {
                tracing::info!("admin_v1_drain received; initiating graceful shutdown");
                break ShutdownSignal::AdminDrain;
            }
            () = store_failure.reported() => break ShutdownSignal::StoreFailed,
        }
    }
}

/// Chain providers, chain-state refresh loops, and paid-delivery handlers built
/// during the middle phase of [`run`] (#1253). A by-value bundle of the
/// long-lived handles the background-task, serve, and shutdown phases consume,
/// mirroring [`Infra`]. Generic over the seller-wallet provider `P` (an opaque
/// `impl Provider` threaded through [`PoolSettlementService`]); [`run`] infers
/// `P` at the call site and hands it to [`ShutdownHandles`].
struct ChainHandlers<P: Provider + Clone + 'static> {
    receipt_poll_interval: Duration,
    stream_domain: alloy::dyn_abi::Eip712Domain,
    bind_domain: alloy::dyn_abi::Eip712Domain,
    participating_set: Arc<dyn ParticipatingSet>,
    /// Stops the governance chain's refresh loops: registry, origin seats and
    /// blacklist. Cancelled once, late in shutdown (after
    /// `router.shutdown`), because the registry's participating set gates DHT
    /// admission through drain.
    chain_sync_stop: CancellationToken,
    /// The refresh loop tasks.
    chain_sync_tasks: Vec<tokio::task::JoinHandle<()>>,
    serve_rate_limiter: Arc<crate::handlers::serve_rate_limit::ServeRateLimiter>,
    dht_rate_limiter: Arc<DhtRateLimiter>,
    origin_directory: Arc<dyn crate::dht::origin::OriginDirectory>,
    /// The origin attestations this node holds (ADR 022 § Origin
    /// Attestation), shared by the republisher, the serve path and the pull
    /// legs.
    attestations: Arc<crate::attestations::Attestations>,
    dht_handler: Arc<DhtHandler>,
    dht_routing: Arc<std::sync::Mutex<crate::dht::RoutingTable>>,
    /// The DHT bootstrap outcome. The join-lookup task starts from it: from
    /// whether the self-lookup ran, which it does only while this node
    /// participates, and whether it reached a peer.
    dht_bootstrap: crate::dht::bootstrap::BootstrapOutcome,
    /// The `OperatorRegistry`'s `operator address → regionHint` projection
    /// (ADR 001 § Node Region Metadata), threaded to the node-origin pull path for candidate regions.
    registry_regions: Arc<std::sync::RwLock<std::collections::HashMap<Address, String>>>,
    client_handler: Arc<ClientHandler>,
    /// Shared with the reload state (`attach_load_shed`) and the egress-EWMA
    /// sampling tick spawned in [`spawn_background_tasks`], so all three see
    /// the same live policy.
    shed_controller: Arc<crate::load_shed::LoadShedController>,
    /// One settlement service per accepted pool, in configuration order.
    payment_services: Vec<PoolSettlementService<P>>,
    /// Per pool, its lane store and the lookup that names each lane's pool
    /// owner for `admin_v1_lanes`: the held `getPool` reads, then an owner
    /// cache, then its own `getPool` reads (never the serve path's
    /// negative-caching resolver).
    admin_pools: Vec<admin::AdminPool>,
    /// Per pool, the reader of the operator's pending protocol share for
    /// `admin_v1_earnings`.
    earnings_pools: Vec<admin::EarningsPool>,
    blacklist_ready_rx: oneshot::Receiver<crate::blacklist_watcher::InitialSyncResult>,
    /// Bring-up node-id binding self-check (#1034), carried through to
    /// `AdminState` so `admin_v1_health` can report it. A plain value, not a
    /// handle: the binding only moves by an explicit operator transaction, so
    /// there is nothing live to keep.
    binding_report: crate::binding_check::BindingReport,
    /// ADR 041 buy-side profitability gate policy, selected from
    /// `cache.serve_economics.policy`.
    serve_economics: Arc<dyn crate::serve_economics::ServeEconomicsPolicy>,
    /// The operator share (basis points) the buy-side serve-economics gate
    /// prices future serve revenue at: the lowest `operatorBps()` of the
    /// accepted pools, the conservative choice when a serve may be paid on any
    /// of them.
    operator_shares: crate::fee_shares::OperatorShares,
    /// ADR 041 per-source warming allowance. The SAME `Arc` the eviction path
    /// holds (to forget a dropped hash's tag) and the warming-credit aggregator
    /// applies serve credits to, threaded to
    /// [`crate::node_origin::NodeOriginConfig`] for the buy-side debit. The
    /// client handler reaches it only through a
    /// [`crate::warming_allowance::WarmingCreditSink`], never directly.
    warming: Arc<crate::warming_allowance::WarmingAllowance>,
    /// Stop handle for the ADR 041 warming-credit aggregator. Cancelled after
    /// the router drains on shutdown so the aggregator flushes the credits
    /// already queued by in-flight serves, then awaited — held rather than
    /// detached so a task that died shows up as a join error instead of as
    /// credits that quietly stop landing.
    warming_creditor: StopHandle,
}

/// One accepted pool's settlement inputs, built beside its serve route and
/// consumed by its [`PoolSettlementService::bootstrap`].
struct SettlementWiring<P: Provider + Clone> {
    /// Wallet-filled provider on the pool's payment chain.
    wallet_provider: P,
    /// The admit-path pool view the serve path reads; the settlement service
    /// refreshes its live pools.
    view: Arc<crate::payment_settlement::ResolvingPoolView<P>>,
    /// Redeem-hint sender; a clone rides the pool's serve route.
    redeem_tx: tokio::sync::mpsc::Sender<decdn_incentive::LaneKey>,
    /// Redeem-hint receiver the redeemer loop drains.
    redeem_rx: tokio::sync::mpsc::Receiver<decdn_incentive::LaneKey>,
    /// The pool's `operatorBps()`, for the ledger's gross figure.
    operator_bps: u16,
}

/// Middle phase of [`run`] (#1253): parse the chain contract addresses and
/// EIP-712 domains, take the `OperatorRegistry` / origin-seat /
/// blacklist boot snapshots with their refresh loops, and construct the client
/// and DHT handlers plus the seller-side [`PoolSettlementService`]. Borrows [`Infra`]; the buyer-side
/// provider/store construction and the background tasks belong to
/// `spawn_background_tasks`. Returns [`ChainHandlers`], whose seller-wallet provider `P` [`run`]
/// infers and threads into [`ShutdownHandles`].
#[allow(clippy::cognitive_complexity, clippy::too_many_lines)]
async fn build_chain_and_handlers(
    cfg: &ResolvedConfig,
    reload_state: &RuntimeReloadState,
    infra: &Infra,
) -> anyhow::Result<ChainHandlers<impl Provider + Clone + 'static>> {
    // Chain-backed participating set. Bootstrap failure is fatal on a
    // deterministic fault or once its retries are exhausted (see the boot
    // budget below): an
    // empty set silently rejects every inbound record, and once the
    // iterative `FindValue` lookup filter exists it would drop every
    // responder. The DHT handler below shares the same `Arc`.
    let rpc_url: HttpUrl = cfg.blockchain.rpc_url.parse().with_context(|| {
        format!(
            "blockchain.rpc_url {:?} is not a valid URL",
            cfg.blockchain.rpc_url
        )
    })?;
    let operator_registry_addr = parse_nonzero_address(
        &cfg.blockchain.operator_registry_address,
        "blockchain.operator_registry_address",
    )?;
    // The `OperatorRegistry` EIP-712 domain the stream `operator_sig` and the origin
    // attestations sign under (ADR 005 § Signer binding). Parsed through the
    // shared zero-address guard (#1219); `resolve_blockchain` already rejects
    // a zero or malformed `operator_registry_address` at config load, so here the
    // guard is defense-in-depth rather than the sole check.
    let stream_domain =
        decdn_incentive::operator_registry_domain(cfg.blockchain.chain_id, operator_registry_addr);
    // Mandatory for paid delivery. Config resolution rejects absence; this
    // runtime guard preserves fail-closed behavior for directly constructed
    // `ResolvedConfig` values as well.
    let content_blacklist_addr = parse_nonzero_address(
        cfg.blockchain
            .content_blacklist_address
            .as_deref()
            .context("missing mandatory blockchain.content_blacklist_address")?,
        "blockchain.content_blacklist_address",
    )?;
    // Governance-chain providers: the operator-registry, blacklist and
    // origin-seat reads. Every pool read and transaction uses its own payment
    // chain's providers ([`PoolInfra::providers`]).
    let providers = ProviderFactory::new(
        rpc_url,
        cfg.blockchain.chain_id,
        Arc::clone(&infra.node_metrics),
    );
    // The pending-tx receipt heartbeat (`with_poll_interval`), overriding
    // alloy's 250 ms localhost default that would hammer a dev anvil.
    let receipt_poll_interval = Duration::from_millis(cfg.blockchain.receipt_poll_interval_ms);
    // Every governance-chain snapshot reads by `eth_call` on its own refresh
    // loop; one token stops them all late in shutdown.
    let chain_sync_stop = CancellationToken::new();
    let mut chain_sync_tasks: Vec<crate::dht::operator_registry::RefreshTask> = Vec::new();

    // One boot deadline for the four fail-closed chain bootstraps below (three
    // when no `origin_assignment_address` is set) — the origin-seat
    // snapshot, the registry snapshot, the `usdc()` self-check and blacklist reads (#2159). Each
    // retries its reads on transient provider errors and fails only on a
    // deterministic fault or once the shared deadline passes. The best-effort
    // fee-share reads retry on a capped sub-budget of it and fall back to the
    // floor share instead of failing boot; the binding check does not use it.
    // Startup stays fail-closed: a retry delays readiness, and the ALPN router
    // waits on the blacklist enumeration and enforcement.
    let boot = BootRetry::new(BOOT_CHAIN_RETRY_BUDGET, Arc::clone(&infra.node_metrics));

    // The seated-origin set every DHT record's attestation is checked against
    // (ADR 022 § Origin Attestation). The `OriginAssignment` snapshot fills it
    // at boot and keeps it current. Without that address it stays empty, and no
    // record is valid here: the check fails closed. It boots before the
    // registry snapshot, which reads each seated origin's registration by
    // address, and whose own-operator check reads it too: a seated origin has
    // no run by design.
    let seated_origins = Arc::new(crate::dht::SeatedOriginSet::new());
    let origin_assignment_addr = cfg
        .blockchain
        .origin_assignment_address
        .as_deref()
        .map(|addr| parse_nonzero_address(addr, "blockchain.origin_assignment_address"))
        .transpose()?;
    if let Some(origin_assignment_addr) = origin_assignment_addr {
        let seat_refresh = crate::origin_seat_watcher::bootstrap(
            providers.read_only(receipt_poll_interval),
            origin_assignment_addr,
            Arc::clone(&seated_origins),
            Arc::clone(&infra.node_metrics),
            &boot,
            chain_sync_stop.clone(),
        )
        .await
        .context("bootstrap the origin seat snapshot")?;
        chain_sync_tasks.push(seat_refresh);
    } else {
        tracing::warn!(
            "blockchain.origin_assignment_address is not set: no origin seat is known, \
             so this node accepts and follows no DHT record"
        );
    }

    // One OperatorRegistry snapshot feeding every registry projection (#1110).
    // Each read also checks this node's own operator deposit.
    let registry = crate::dht::operator_registry::bootstrap(
        providers.read_only(receipt_poll_interval),
        operator_registry_addr,
        Arc::clone(&seated_origins),
        Some(crate::dht::operator_registry::OwnOperator {
            address: infra.eth_signer.address(),
            warn_epochs: cfg.blockchain.deposit_warn_epochs,
            seats: Arc::clone(&seated_origins) as Arc<dyn crate::dht::SeatedOrigins>,
        }),
        Arc::clone(&infra.node_metrics),
        &boot,
        chain_sync_stop.clone(),
    )
    .await
    .with_context(|| format!("OperatorRegistry bootstrap at {operator_registry_addr}"))?;
    let participating_set: Arc<dyn ParticipatingSet> = registry.participating_set;
    let registry_regions = Arc::clone(&registry.regions);
    // The shared `operator address → NodeId` reverse projection (#1110), kept
    // current by the same registry snapshot. The `ChainOriginDirectory` resolves
    // against it directly.
    let operator_to_node = Arc::clone(&registry.operator_to_node);
    // The registrations the origin directory and the attestation check share:
    // every operator with a run, plus the seated origins (they need no
    // run to register).
    let registered_operators =
        crate::dht::attestation::RegisteredOperators::new(Arc::clone(&operator_to_node));
    // Registry multiaddrs as an endpoint address lookup
    // (ADR 001 § Node Discovery (Registry)): every bare-`NodeId` dial resolves the node's registry
    // addresses alongside its pkarr record, so a peer stays directly dialable
    // when the pkarr server is unreachable or its record is not yet published.
    // The same registry snapshot keeps the lookup current.
    infra
        .ep
        .address_lookup()
        .map_err(|e| anyhow::anyhow!("endpoint address lookup unavailable: {e}"))?
        .add(registry.dial_addrs.lookup());
    let own_id = crate::dht::routing::NodeId::from_bytes(*infra.ep.id().as_bytes());
    reachability::report(
        &infra.node_metrics,
        &cfg.network,
        &registry.dial_addrs.get(&own_id).unwrap_or_default(),
    );
    // The registry refresh MUST stay live through drain (its participating set gates
    // DHT admission), which forces the shared stop to the LATE point in
    // shutdown.
    chain_sync_tasks.push(registry.refresh);

    // `cdn/client/v1` per-request limiter, from `[serve.rate_limit]` (ADR 005
    // §Request rate limiting). Checked once per stream before the request is
    // read, in addition to the `ConnectionLimiter` and the stream cap.
    let serve_rate_limiter = Arc::new(
        crate::handlers::serve_rate_limit::ServeRateLimiter::from_resolved(
            &cfg.serve,
            Arc::clone(&infra.node_metrics),
        ),
    );

    // Chain-read liveness (ADR 011 §Serving while chain-stale). One handle,
    // stamped by the blacklist sync (boot snapshot + every successful ledger
    // poll) and read by the serve path, which refuses once the node
    // has been unable to reach the chain for longer than the grace window. This
    // runtime path always wires the blacklist sync — `content_blacklist_address`
    // is mandatory at node config resolution — so the gate is always live here;
    // the `Option` the handlers hold exists for the test paths that build a
    // handler with no chain.
    let chain_freshness = crate::chain_freshness::ChainFreshness::new(Duration::from_secs(
        cfg.blockchain.chain_staleness_grace_sec,
    ));

    // `cdn/dht/v1` handler (ADR 022 / #320): serves FindNode, FindValue, and
    // Store. Bootstrap, bucket refresh, and the republish scheduler run as
    // background tasks below. The rate limiter operates at the full ADR 022
    // spec.
    let dht_rate_limiter = Arc::new(DhtRateLimiter::from_resolved(
        &cfg.dht,
        Arc::clone(&infra.node_metrics),
    ));
    // Origin directory for the node-origin FIND_VALUE reads — the last-resort
    // fallback when the DHT returns no providers, and the supplement when a ranged
    // pull's discovered holders do not span the blob (ADR 022 §FIND_VALUE Flow; #912,
    // #2195) — and for the reactive pull-through gate. With an OriginAssignment
    // address it is the `ChainOriginDirectory`, resolving namespace → seated
    // operators (from the seat snapshot) → registered NodeId, against the
    // already-bootstrapped `operator_to_node` reverse projection. Without that
    // address it is an `EmptyOriginDirectory`: the FIND_VALUE fallback
    // resolves nothing.
    let origin_directory: Arc<dyn crate::dht::origin::OriginDirectory> =
        if origin_assignment_addr.is_some() {
            Arc::new(crate::dht::ChainOriginDirectory::new(
                Arc::clone(&seated_origins) as Arc<dyn crate::dht::SeatedOrigins>,
                registered_operators.clone(),
            ))
        } else {
            Arc::new(crate::dht::origin::EmptyOriginDirectory)
        };
    let attestation_verifier = crate::dht::AttestationVerifier::new(
        Arc::clone(&seated_origins) as Arc<dyn crate::dht::SeatedOrigins>,
        registered_operators,
        stream_domain.clone(),
    );
    let attestations = Arc::new(crate::attestations::Attestations::open(
        attestation_verifier.clone(),
        &cfg.identity.data_dir,
        Some(crate::attestations::SelfOrigin {
            signer: Arc::clone(&infra.eth_signer),
            ttl_sec: cfg.cache.attestation_ttl_sec,
        }),
    ));
    let dht_handler = Arc::new(DhtHandler::new(
        infra.secret_key.public(),
        Arc::clone(&dht_rate_limiter),
        Arc::clone(&infra.limiter),
        Arc::clone(&infra.node_metrics),
        Arc::clone(&participating_set),
        attestation_verifier,
    ));

    // The DHT handler builds its own routing table internally; grab a
    // shared handle so the bootstrap path + republish + bucket-refresh
    // tasks can all operate on the same instance.
    let dht_routing = dht_handler.routing_table();

    // Operator fee-share seed per pool (ADR 041): the immutable
    // `PaymentPool.operatorBps()`, read on the pool's own payment chain. Unlike
    // the fail-closed reads, it is not fatal to boot: a failure falls back to
    // `OPERATOR_BPS_FLOOR` and the node still comes up. The reads retry on a
    // `FEE_SHARE_BOOT_BUDGET` sub-budget of the boot deadline, so a flapping
    // provider cannot spend the time the later `usdc()` and blacklist reads
    // need.
    let fee_share_boot = boot.capped(FEE_SHARE_BOOT_BUDGET);
    let mut pool_shares = Vec::with_capacity(infra.pools.len());
    for pool in &infra.pools {
        let bps = crate::fee_shares::seed_from_chain(
            pool.providers.read_only(receipt_poll_interval),
            pool.deployment.payment_pool,
            OPERATOR_BPS_FLOOR,
            &fee_share_boot,
        )
        .await;
        tracing::info!(
            pool = %pool.deployment.pool_account(),
            bps,
            "seeded the pool's operator fee share for serve-economics"
        );
        pool_shares.push(crate::fee_shares::OperatorShares::new(bps));
    }
    let operator_shares = crate::fee_shares::OperatorShares::new(
        pool_shares
            .iter()
            .map(crate::fee_shares::OperatorShares::bps)
            .min()
            .unwrap_or(OPERATOR_BPS_FLOOR),
    );

    // ADR 041 buy-side profitability gate for cache-miss relay legs. Node-local,
    // config-selectable; `off` disables the economic ceiling entirely.
    let serve_economics = crate::serve_economics::select_policy(&cfg.cache.serve_economics);

    // ADR 041 per-source warming allowance, bounding the loss from speculative
    // above-floor buys per upstream source. Built once and shared by the buy loop
    // (debit), the serve path (credit realized margin), and the eviction path
    // (forget a dropped hash's tag).
    let warming = Arc::new(crate::warming_allowance::WarmingAllowance::new(
        cfg.cache.serve_economics.warming_budget,
        cfg.cache.serve_economics.warming_refill,
    ));

    // Bring-up self-check: is the key we are about to serve under the one bound
    // to this operator on-chain? A node that answers "no" is UNROUTABLE (peers
    // and clients resolve its operator through the binding), and nothing else
    // in the runtime would notice — so the check is here rather than left to an
    // operator to think of. Advisory: it never blocks startup, because a daemon
    // that refused to boot on a transient RPC failure could not be used to run
    // the rotation that repairs the binding. See `crate::binding_check`.
    let binding_report = crate::binding_check::check(
        providers.read_only(receipt_poll_interval),
        operator_registry_addr,
        infra.eth_signer.address(),
        *infra.secret_key.public().as_bytes(),
    )
    .await;

    // Client bindings sign under the same `OperatorRegistry` domain.
    let bind_domain = stream_domain.clone();

    // Node→node pull-through deps (#831/#856/#821), all gated on
    // `node_to_node_pull_through_enabled`. Computed as `Option`s here so the handler's
    // wiring is one construction-time literal; the gates (and their nesting) are
    // preserved exactly.
    let mut pull_through = None;
    let mut pull_through_origin = None;
    if cfg.cache.node_to_node_pull_through_enabled {
        // The outer deadline bounds how long the pull leg's open holds a miss's
        // answer. It is *derived* from the per-candidate budget
        // (`node_pull_timeout_sec`) rather than equal to it: one deadline covers
        // the whole `discover → open → rank` walk, so a deadline equal to the
        // per-candidate timeout would cancel the walk the instant candidate #1
        // stalls, before it reaches candidates #2..N (#859). `outer_pull_deadline`
        // budgets all three of each candidate's sequential stages (pool open,
        // stream open, and one silent-streaming window) plus one-time discovery
        // slack. An unprovisioned `NodeOrigin` finds no candidate, so its open is
        // a fast miss.
        let per_candidate = Duration::from_secs(cfg.cache.node_pull_timeout_sec);
        let stall = Duration::from_secs(cfg.cache.node_pull_stall_window_sec);
        let outer_deadline = crate::selection::outer_pull_deadline(per_candidate, stall);
        pull_through = Some(outer_deadline);
        // Credit-paced pull-through (#856, ADR 037): the `NodeOrigin` serves a
        // cache miss by fusing the upstream pull with downstream delivery, paced
        // by the downstream lane's credit (ADR 003 § Credit Window).
        if let Some(origin) = &infra.pull_through_origin {
            pull_through_origin = Some(Arc::clone(origin));
        }
    }

    // Overload-protection gate (load-shed): sheds new serves under resource
    // pressure so in-flight streams stay fast. Bound to a named local, not
    // inlined into the deps literal, so the reload section (`[load_shed]`,
    // hot-reloadable via `RuntimeReloadState::attach_load_shed`) and the
    // egress-EWMA sampling tick spawned in `spawn_background_tasks` both
    // reach the SAME controller.
    let shed_controller = crate::load_shed::LoadShedController::from_config(&cfg.load_shed);
    reload_state.attach_load_shed(Some(Arc::clone(&shed_controller)));
    // Coarse wall clock (issue #1792 item 4): a background task refreshes an
    // atomic every 500 ms so the voucher-accept path's two under-lock reads — the
    // capability-expiry gate and the `last_voucher_at` liveness stamp — cost a
    // relaxed atomic load instead of a `SystemTime::now()` syscall inside the
    // per-lane critical section. The refresher holds only a `Weak`, so it
    // self-terminates when the handler (the clock's last owner) drops at
    // shutdown and needs no stop handle.
    let coarse_clock = Arc::new(crate::coarse_clock::CoarseClock::new());
    crate::coarse_clock::CoarseClock::spawn_refresher(
        &coarse_clock,
        std::time::Duration::from_millis(500),
    );
    // Per accepted pool: the serve path's route, the settlement wiring and the
    // admin owner lookup. Every pool read and transaction goes through the
    // pool's own payment chain providers.
    let mut routes = Vec::with_capacity(infra.pools.len());
    let mut settlement_wiring = Vec::with_capacity(infra.pools.len());
    let mut admin_pools = Vec::with_capacity(infra.pools.len());
    let mut earnings_pools = Vec::with_capacity(infra.pools.len());
    for (pool, shares) in infra.pools.iter().zip(pool_shares) {
        // Redeem-hint channel (#327), created outside
        // `PoolSettlementService::bootstrap` so the sender rides the pool's
        // route while the service takes the receiver.
        let (redeem_tx, redeem_rx) =
            tokio::sync::mpsc::channel(crate::payment_settlement::REDEEM_HINT_CAPACITY);
        // Held `getPool` reads (owner + remaining) for the floor-`M` solvency
        // gate and the ADR 011 funder gate, so a serve request reads
        // `{owner, remaining}` in-memory. The settlement service refreshes the
        // pools with live lanes.
        let projection = crate::pool_view::PoolProjection::new();
        // Wallet-filled provider on the pool's payment chain, its signer bound
        // to that chain's id. The handler's pool view reads `getPool` at
        // admission through it, and the settlement service signs its
        // `redeemMany` with it.
        let wallet_provider = pool
            .providers
            .seller_wallet((*infra.eth_signer).clone(), receipt_poll_interval);
        // Admit-path pool-view: answers from a read younger than the refresh
        // interval and otherwise does ONE `getPool` to confirm the pool is live
        // and solvent before a serve is admitted, refusing an
        // absent/closed/errored one. The mid-stream pool re-check reads the held
        // read only.
        let resolving_pool_view = Arc::new(crate::payment_settlement::ResolvingPoolView::new(
            decdn_incentive::payment_pool::PaymentPool::new(
                pool.deployment.payment_pool,
                wallet_provider.clone(),
            ),
            projection.clone(),
            Arc::clone(&infra.node_metrics),
        ));
        // Lane owner lookup for `admin_v1_lanes`. Its own binding and reads,
        // so an operator's `node lanes` never negative-caches a pool the serve
        // path reads.
        admin_pools.push(admin::AdminPool {
            deployment: pool.deployment,
            store: pool.lane_store(),
            owners: admin::pool_owners::PoolOwners::new(
                projection.clone(),
                Some(Arc::new(admin::pool_owners::ChainPoolOwners::new(
                    decdn_incentive::payment_pool::PaymentPool::new(
                        pool.deployment.payment_pool,
                        wallet_provider.clone(),
                    ),
                ))),
            ),
        });
        earnings_pools.push(admin::EarningsPool {
            deployment: pool.deployment,
            share: Some(Arc::new(admin::protocol_share::ChainProtocolShare::new(
                decdn_incentive::payment_pool::PaymentPool::new(
                    pool.deployment.payment_pool,
                    wallet_provider.clone(),
                ),
            ))),
        });
        let mut route = crate::handlers::client::PoolRoute::new(pool.deployment, pool.lane_store());
        route.pool_view =
            Some(Arc::clone(&resolving_pool_view) as Arc<dyn crate::pool_view::PoolView>);
        // Hint the settlement service on each accepted voucher so a lane's
        // accrued claim is planned into a chunk promptly rather than waiting
        // the self-tick.
        route.redeem_hint = Some(redeem_tx.clone());
        route.operator_shares = shares.clone();
        routes.push(route);
        settlement_wiring.push(SettlementWiring {
            wallet_provider,
            view: resolving_pool_view,
            redeem_tx,
            redeem_rx,
            operator_bps: shares.bps(),
        });
    }
    // ADR 041 serve-credit inputs: a non-blocking sink in front of the SAME warming
    // allowance the buy loop debits and the eviction path forgets, plus the live
    // operator fee-share cell. The background aggregator behind the sink is what
    // keeps a serve's final step off the bucket lock the buy loop takes. Eviction
    // shares the allowance but not that lock — `forget` touches the tag map only.
    let (warming_credit, warming_creditor) = crate::warming_allowance::spawn_warming_creditor(
        Arc::clone(&warming),
        Arc::clone(&infra.node_metrics),
    );
    // One exhaustive literal, never a setter chain (#1254). Every field is named
    // here, so adding one to `ClientHandlerDeps` fails this call site rather than
    // defaulting silently, and deleting a wiring line is a missing-field error
    // instead of a live node that quietly runs the inert default. That matters
    // most for the economic hooks: a dropped `warming_credit` degrades to
    // `NoopWarmingCreditSink` and a dropped `operator_shares` to a zero share,
    // and both lose money on a real node while every test stays green.
    let client_deps = crate::handlers::client::ClientHandlerDeps {
        node_id: infra.secret_key.public(),
        metrics: Arc::clone(&infra.node_metrics),
        limiter: Arc::clone(&infra.limiter),
        shed: Arc::clone(&shed_controller),
        cache: infra.cache.clone(),
        eth_signer: Arc::clone(&infra.eth_signer),
        stream_domain: stream_domain.clone(),
        bind_domain: bind_domain.clone(),
        pools: routes,
        request_limiter: Some(Arc::clone(&serve_rate_limiter)),
        pool_min_remaining_deposit: U256::from(
            cfg.blockchain.pool_min_remaining_deposit_micro_usdc,
        ),
        rate_per_mb: cfg.payment.rate_per_mb,
        free_peers: reload_state.free_peers(),
        max_concurrent_streams: MAX_CLIENT_STREAMS,
        chain_freshness: Some(chain_freshness.clone()),
        attestations: Some(Arc::clone(&attestations)),
        pull_through,
        pull_through_origin,
        frame_target_bytes: cfg.payment.frame_target_bytes,
        idle_timeout: None,
        pool_recheck_interval: None,
        warming_credit,
        // Origin-only policy (#1759): backend-authoritative own/foreign decision.
        relay_foreign_namespaces: cfg.cache.relay_foreign_namespaces,
        coarse_clock: Some(coarse_clock),
        // The capability-expiry margin covers one sweep of the redeemer below.
        redeem_interval_secs: cfg.blockchain.redeem_interval_secs,
    };
    let client_handler = Arc::new(ClientHandler::new(client_deps)?);

    // On-chain seller-settlement service (#327). A wallet-filled provider
    // (the participating-set provider above is read-only) signs the `redeemMany`
    // transactions with the same eth keystore signer. The bootstrap
    // self-checks the contract via `usdc()`; the service re-reads every pool
    // with a live lane so the serve path reads pool solvency in-memory, and
    // forgets a closed pool's lanes. Redemption is purely periodic: a self-tick
    // flushes the lane store then sweeps every above-threshold lane.
    // Simple (re-fetch-each-send) nonce management, not alloy's default cached
    // manager (#904). The cached manager advances its in-memory nonce when it
    // *prepares* a tx; if that send then fails (e.g. its `eth_estimateGas`
    // reverts on an always-reverting settlement under contention), the tx never
    // lands but the cached nonce stays advanced, so every subsequent tx from
    // this wallet carries a gapped nonce, sits unmined, and wedges the lane
    // until restart. `SimpleNonceManager` stores nothing — each send re-reads
    // the pending nonce — so a failed send can't gap the lane. The buyer
    // provider below relies on this same property for the retried `reclaim`.
    // Each pool's `wallet_provider` was built above (the handler's admit-path
    // pool-view shares it); it moves into the pool's service here. Every pool
    // read and transaction rides the pool's own payment chain.
    let mut payment_services = Vec::with_capacity(infra.pools.len());
    for (pool, wiring) in infra.pools.iter().zip(settlement_wiring) {
        let payment_service = PoolSettlementService::bootstrap(
            wiring.wallet_provider,
            pool.deployment,
            infra.eth_signer.address(),
            pool.lane_store(),
            Arc::clone(&infra.settlement_ledger),
            Arc::clone(&client_handler),
            redeem_floors(cfg, pool.deployment.chain_id),
            usize::try_from(cfg.blockchain.redeem_max_vouchers_per_tx).unwrap_or(usize::MAX),
            Duration::from_secs(cfg.blockchain.redeem_interval_secs),
            Arc::clone(&infra.node_metrics),
            &boot,
            wiring.view,
            wiring.redeem_tx,
            wiring.redeem_rx,
            wiring.operator_bps,
        )
        .await
        .with_context(|| {
            format!(
                "PaymentPool settlement service bootstrap for pool {}",
                pool.deployment.pool_account()
            )
        })?;
        payment_services.push(payment_service);
    }

    // Regional notice-list sync (ADR 011 § Node behavior). Its boot pass pages
    // the tag sets of the regions this node follows at the `safe` block, then
    // follows the `ContentBlacklist` mutation ledger by `eth_call`. It publishes
    // the tags to the cache, whose `refuses` gate covers serve, DHT announce and
    // fill, and evicts every held blob whose tag is listed.
    // `blacklist_ready_rx` gates the ALPN router below on that first snapshot.
    let (blacklist_ready_tx, blacklist_ready_rx) = oneshot::channel();
    let blacklist_sync = crate::blacklist_watcher::bootstrap(
        providers.read_only(receipt_poll_interval),
        crate::blacklist_watcher::SyncTarget {
            content_blacklist: content_blacklist_addr,
            operator_registry: operator_registry_addr,
            operator: infra.eth_signer.address(),
            extra_regions: cfg.content.regions.clone(),
        },
        infra.cache.clone(),
        Arc::clone(&warming),
        Arc::clone(&attestations),
        blacklist_ready_tx,
        &infra.node_metrics,
        chain_freshness,
        &boot,
    )
    .await
    .context("blacklist sync boot snapshot")?;
    let blacklist_poll = Duration::from_secs(cfg.blockchain.content_blacklist_poll_interval_sec);
    let blacklist_stop = chain_sync_stop.clone();
    chain_sync_tasks.push(Box::pin(crate::blacklist_watcher::run(
        blacklist_sync,
        blacklist_poll,
        blacklist_stop,
    )));
    // One gas read for each payment chain, whatever number of its pools the node
    // accepts.
    let gas_chains: std::collections::BTreeMap<u64, _> = infra
        .pools
        .iter()
        .map(|pool| {
            (
                pool.deployment.chain_id,
                pool.providers.read_only(receipt_poll_interval),
            )
        })
        .collect();
    chain_sync_tasks.push(Box::pin(crate::gas_wallet::run(
        gas_chains.into_iter().collect(),
        infra.eth_signer.address(),
        Arc::clone(&infra.node_metrics),
        chain_sync_stop.clone(),
    )));
    let chain_sync_tasks: Vec<tokio::task::JoinHandle<()>> =
        chain_sync_tasks.into_iter().map(tokio::spawn).collect();

    // Bootstrap (ADR 022 §Bootstrap): seed the routing table from the
    // participating set + parallel `FindNode(self.node_id)` against a
    // fan-out of seeds, the latter only while this node participates.
    // Best-effort — failures here log but don't abort startup.
    let bootstrap_outcome = crate::dht::bootstrap::bootstrap(
        &infra.dht_conns,
        infra.secret_key.public(),
        &dht_routing,
        &participating_set,
    )
    .await;
    tracing::info!(
        seeds = bootstrap_outcome.seeds_seen,
        inserted = bootstrap_outcome.seeds_inserted,
        self_lookup = bootstrap_outcome.self_lookup_ran,
        find_node_ok = bootstrap_outcome.find_node_ok,
        find_node_err = bootstrap_outcome.find_node_err,
        closer_added = bootstrap_outcome.closer_peers_inserted,
        "dht bootstrap complete"
    );
    if bootstrap_outcome.invalid_entries > 0 {
        tracing::warn!(
            invalid_entries = bootstrap_outcome.invalid_entries,
            "dht bootstrap: participating set holds entries that are not valid Ed25519 \
             public keys; the self-lookup skips them"
        );
    }
    if !bootstrap_outcome.self_lookup_ran {
        // Expected for an origin with no deposit (ADR 042 § Origins); a
        // surprise otherwise, for example when the registered NodeId is not
        // this node's key.
        tracing::warn!(
            node_id = %infra.secret_key.public(),
            "dht: this node's NodeId does not participate; it sends no BatchStore, self-lookup or \
             bucket refresh until it does"
        );
    }
    infra.node_metrics.dht_bootstrap_find_node_failures(
        u64::try_from(bootstrap_outcome.find_node_err).unwrap_or(u64::MAX),
    );
    infra
        .node_metrics
        .dht_routing_table_size(crate::dht::chain_projection::with_lock(
            &dht_routing,
            "dht routing table",
            |table| table.len(),
        ));

    Ok(ChainHandlers {
        receipt_poll_interval,
        stream_domain,
        bind_domain,
        participating_set,
        chain_sync_stop,
        chain_sync_tasks,
        serve_rate_limiter,
        dht_rate_limiter,
        origin_directory,
        attestations,
        dht_handler,
        dht_routing,
        dht_bootstrap: bootstrap_outcome,
        registry_regions,
        client_handler,
        shed_controller,
        payment_services,
        admin_pools,
        earnings_pools,
        blacklist_ready_rx,
        binding_report,
        serve_economics,
        operator_shares,
        warming,
        warming_creditor,
    })
}

/// Owned handle bundle produced by [`spawn_background_tasks`]: every local born
/// in the background region that [`run`] still needs after it returns — the
/// stop signals, task handles, and drain trigger that flow into
/// [`serve_until_shutdown`] and [`ShutdownHandles`]. Non-generic: the buyer
/// provider is consumed inside the region and the settlement indexer stores a
/// concrete watcher handle, so no opaque provider type escapes. The metrics
/// server's stop signal is not here: [`run`] binds the server before bring-up
/// and keeps that signal. The server's task is in `tasks`, which [`run`]
/// creates and this region extends.
struct Background {
    egress_ewma_stop_tx: oneshot::Sender<()>,
    low_disk_stop_tx: oneshot::Sender<()>,
    /// Origin-held-index periodic rescan (#1130). `None` when
    /// `cache.fs_rescan_interval_sec == 0` disables it.
    origin_rescan_stop_tx: Option<oneshot::Sender<()>>,
    record_store_gc_stop_tx: oneshot::Sender<()>,
    eviction_stop_tx: oneshot::Sender<()>,
    dht_rate_limit_gc_stop_tx: oneshot::Sender<()>,
    serve_rate_limit_gc_stop_tx: oneshot::Sender<()>,
    reputation_evict_stop_tx: oneshot::Sender<()>,
    republish_stop: CancellationToken,
    bucket_refresh_stop_tx: oneshot::Sender<()>,
    buyer_bootstrap_stop_tx: oneshot::Sender<()>,
    rpc_watchdog: Option<(oneshot::Sender<()>, tokio::task::JoinHandle<()>)>,
    admin_stop_tx: Option<oneshot::Sender<()>>,
    drain_trigger: Arc<admin::DrainTrigger>,
    tasks: JoinSet<()>,
}

/// Background-tasks phase of [`run`] (#1253): construct the buyer-side
/// provider/stores, spawn every periodic GC / DHT / admin task into `tasks`,
/// mark boot ready on `decdn_node_boot_ready`, and emit the startup banner.
/// `tasks` already holds the metrics server that [`run`] started before
/// bring-up. Borrows [`Infra`] and [`ChainHandlers`]; the buyer provider is
/// built from the first accepted pool's payment chain providers, and the
/// EIP-712 domains are cloned out of
/// the shared `ch` reference, and each clone is consumed exactly once. Returns
/// the [`Background`] handles [`run`] threads into the serve call and
/// [`ShutdownHandles`].
#[allow(clippy::cognitive_complexity, clippy::too_many_lines)]
async fn spawn_background_tasks<P: Provider + Clone + 'static>(
    cfg: &ResolvedConfig,
    config_path: Option<&PathBuf>,
    reload_state: &Arc<RuntimeReloadState>,
    infra: &Infra,
    ch: &ChainHandlers<P>,
    started_at: std::time::Instant,
    mut tasks: JoinSet<()>,
) -> anyhow::Result<Background> {
    // On-chain buyer-side service (#744). When this node pulls content from an
    // upstream provider on a cache miss it pays via the same pool mechanism,
    // acting as the client: a separate wallet-filled provider signs `approve` /
    // `openPool` / `topUp` / `closePool` / `reclaim`. It shares the persistent
    // store (a distinct `buyer_pool_state_v2` table in `buyer.redb`) and re-derives
    // the voucher domain the handler consumed above. The cache-miss hook that
    // *calls* `open_or_reuse_pool` is the `NodeOrigin` provisioned below (#831), gated
    // on `cache.node_to_node_pull_through_enabled`; the service is also held for
    // the process lifetime so its reclaim sweep keeps running even when
    // pull-through is off. The backgrounded bootstrap task (#1109, below) owns
    // that binding via its `let _service` hold — and thus keeps the service's
    // `AbortOnDropHandle` reclaim task alive to shutdown.
    //
    // Unlike the seller service, a buyer-bootstrap failure is NON-fatal: buying
    // is opportunistic cost-recovery, so a failed startup `approve` tx (e.g.
    // insufficient gas) must not block the node's core seller function. Log and
    // continue with the buyer path disabled (and thus pull-through disabled).
    // Simple nonce management, for the reason given on the seller
    // `wallet_provider` above (#904). It matters most here: `reclaim` can revert —
    // the sweep submits it optimistically when its chain-head read fails, and
    // `reclaim` is permissionless, so another caller can land first — and the next
    // sweep re-evaluates the pool, so a reverting send must not leak a cached nonce
    // and wedge the buyer lane. This provider is shared across
    // `approve`/`openPool`/`topUp`/`reclaim` and the reclaim sweep runs
    // concurrently with opens, so correctness relies on `SimpleNonceManager`
    // re-reading the pending nonce each send, not on the sends being strictly
    // serialized. A `reclaim` that loses a nonce race reads a fresh nonce on
    // the next sweep; an `openPool` or `topUp` that loses one is held at its
    // nonce and settled against the chain (`OpenUnconfirmed` /
    // `TopUpUnconfirmed`).
    //
    // The node buys through one of its accepted pools, through that pool's
    // payment chain's providers: the first of the route over the accepted
    // pools that prefers a pool the buyer store already holds the node's pool
    // in (ADR 005 § Payment pool routing). An upstream is paid only when the
    // same route sends it to this pool.
    let buyer_pool_store: Arc<dyn decdn_incentive::BuyerPoolStore> = Arc::new(
        crate::pool_store::BuyerPoolStoreHandle::new(Arc::clone(&infra.store_files)),
    );
    let buyer_owner = infra.eth_signer.address();
    let accepted: Vec<_> = infra.pools.iter().map(|pool| pool.deployment).collect();
    let buyer_route = crate::node_origin::BuyerPool::choose(&accepted, |deployment| {
        matches!(
            buyer_pool_store.get_by_owner(deployment, buyer_owner),
            Ok(Some(_))
        )
    })
    .context("no accepted payment pool for the buyer leg")?;
    let buyer_pool = infra
        .pools
        .iter()
        .find(|pool| pool.deployment == buyer_route.deployment())
        .context("no accepted payment pool for the buyer leg")?;
    let buyer_wallet_provider = buyer_pool
        .providers
        .buyer_wallet((*infra.eth_signer).clone(), ch.receipt_poll_interval);
    // `admin_v1_pools` reads the SAME store the bootstrap below writes adoptions
    // and top-ups into. It has to be the same handle, not a second open of
    // `buyer.redb`: redb holds a process-exclusive lock on that file for the
    // daemon's lifetime, which is why no CLI can read it from disk (#2078).
    let buyer_pool_store_for_admin = Arc::clone(&buyer_pool_store);
    // The buyer-side PaymentPool bootstrap (whose on-chain round-trips —
    // notably the one-time USDC `approve` receipt — can block for up to
    // `decdn_incentive::tx::RECEIPT_TIMEOUT` (3 min) on a stuck tx) and
    // the node-origin pull-through provisioning it feeds are BOTH deferred to a
    // background task spawned below (#1109), so the admin listener and the
    // "node runtime ready" banner come up independent of any buyer-side chain
    // round-trip. The provider/store/pending handles built just above are moved
    // into that task.

    // The free-disk watch of the cache volume. The first probe runs here, before
    // the router exists, so the node serves nothing with the flag unknown.
    let low_disk_stop_tx = {
        let cache_dir = cfg.cache.cache_dir.clone();
        low_disk::start(
            &mut tasks,
            LOW_DISK_PROBE_INTERVAL,
            infra.cache.clone(),
            Arc::clone(&infra.node_metrics),
            move || decdn_common::disk::statvfs_target(&cache_dir).map(|space| space.avail),
        )
    };

    // Periodic load-shed egress-EWMA sample: folds the last interval's served
    // bytes into the controller's smoothed rate and republishes it as the
    // gauges the `ResourcePressure` policy's egress-budget check reads live
    // from `LoadShedController::check`, and that operators watch via metrics.
    // While the free disk is low it also ends one stalled stream per run.
    let egress_ewma_stop_tx = {
        let shed = Arc::clone(&ch.shed_controller);
        let warming = Arc::clone(&ch.warming);
        let metrics = Arc::clone(&infra.node_metrics);
        let cache = infra.cache.clone();
        spawn_periodic(&mut tasks, "egress_ewma", EGRESS_EWMA_INTERVAL, move || {
            sample_load(&shed, &warming, &metrics, &cache);
        })
    };

    // Periodic DHT record-store GC (ADR 022 §Content Records and TTL).
    // `RecordStore::providers_at` lazily scrubs expired records for the hash it
    // is queried about, but a hash nobody queries again keeps its expired
    // entries — they keep counting against the publisher's per-publisher quota
    // and against the global cap until this sweep fires. Without it a publisher
    // of many one-shot blobs can fill its quota with expired records, and each
    // new record of it is rejected. The sweep is `O(expired × log N)` over the global
    // LRU (front-walk in `RecordStore::gc`); default 60s is well below the
    // 1-hour record TTL.
    let record_store_gc_stop_tx = {
        let records = ch.dht_handler.record_store();
        spawn_periodic(
            &mut tasks,
            "record_store_gc",
            RECORD_STORE_GC_INTERVAL,
            move || {
                let now_us = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(0, |d| u64::try_from(d.as_micros()).unwrap_or(u64::MAX));
                let removed = if let Ok(mut store) = records.lock() {
                    store.gc(now_us)
                } else {
                    tracing::error!("dht record-store mutex poisoned; skipping GC sweep this tick");
                    0
                };
                if removed > 0 {
                    tracing::debug!(removed, "dht record-store GC sweep complete");
                }
            },
        )
    };

    // Cache-eviction driver (#1173, ADR 040). Async
    // (the sweep does `total_bytes()`/`release_for_eviction().await`), so it
    // cannot ride `spawn_periodic`'s sync `FnMut`; it spawns directly into the
    // JoinSet with its own oneshot stop, mirroring the metrics server. Enforces
    // the `cache.cache_size_mb` ceiling the write path leaves unbounded.
    let eviction_stop_tx = {
        // The driver's actuator is `release_for_eviction`, which only drops GC
        // protection — the iroh-blobs GC sweep is what actually reclaims disk.
        // With the sweep disabled the ceiling is unenforceable, and the symptom
        // (a cache pinned at 100% while the driver reports work) points at
        // pinning or in-use holds rather than at the real cause. Say so at boot.
        if cfg.cache.gc_interval_sec == 0 {
            tracing::warn!(
                cache_size_mb = cfg.cache.cache_size_mb,
                "eviction driver is running but cache.gc_interval_sec = 0: released blobs are \
                 never reclaimed, so cache.cache_size_mb cannot be enforced. Set a nonzero \
                 gc_interval_sec (default 300) to make eviction reclaim disk."
            );
        }
        let (eviction_stop_tx, eviction_stop_rx) = oneshot::channel::<()>();
        let params = decdn_cache::EvictionParams {
            cache_size_mb: cfg.cache.cache_size_mb,
            disk_headroom_mb: cfg.cache.disk_headroom_mb,
            high_water_pct: cfg.cache.eviction_high_water_pct,
            target_pct: cfg.cache.eviction_target_pct,
            per_sweep_budget: cfg.cache.eviction_per_sweep_budget,
            tick: Duration::from_secs(cfg.cache.eviction_tick_secs),
        };
        let cache_dir = cfg.cache.cache_dir.clone();
        // ADR 041: the SAME warming allowance the buy loop debits and the serve
        // path credits. The driver forgets an evicted hash's tag, so a later
        // reuse of the slot never credits a stale source's allowance.
        let evicted = on_capacity_eviction(
            infra.cache.clone(),
            Arc::clone(&ch.warming),
            Arc::clone(&ch.attestations),
        );
        let driver = decdn_cache::eviction_driver::run(
            infra.cache.clone(),
            infra.node_metrics.cache_metrics(),
            params,
            infra.eviction_policy.clone(),
            move || decdn_common::disk::statvfs_target(&cache_dir).map(|space| space.avail),
            evicted,
            eviction_stop_rx,
        );
        let store_failure = infra.store_failure.clone();
        tasks.spawn(report_dead_cache(driver, store_failure));
        eviction_stop_tx
    };

    // Periodic DHT rate-limiter GC (#645). The acquire path opportunistically
    // prunes when the per-peer keyed map exceeds `cap + cap/10`, but a node
    // whose DHT traffic falls below that threshold can carry millions of stale
    // buckets indefinitely. `gc_per_peer` shares the lazy prune's single-flight
    // flag, so a sweep here never runs beside a lazy prune from `check`.
    //
    // Panic contract: a panic inside `retain_recent` (governor arithmetic bug,
    // allocator OOM during the walk) unwinds out of the sweep and kills this
    // task. `PruneGuard`'s Drop still releases the single-flight flag, so the
    // lazy-prune path in `check` keeps working — but the periodic sweep is dead
    // until restart, surfacing only via `JoinSet::join_next` at shutdown.
    // Operators wanting earlier notice should alert on the
    // `decdn_dht_rate_limit_tracked_per_peer` gauge failing to drop on
    // a quiet node (there the periodic sweep is their only writer). A map already
    // empty when the sweep died sits at `0` legitimately — indistinguishable
    // from a healthy sweep over an empty map.
    let dht_rate_limit_gc_stop_tx = {
        let limiter = Arc::clone(&ch.dht_rate_limiter);
        spawn_periodic(
            &mut tasks,
            "dht_rate_limit_gc",
            DHT_RATE_LIMIT_GC_INTERVAL,
            move || {
                log_keyspace_gc("dht", limiter.gc_per_peer());
            },
        )
    };

    // `cdn/client/v1` request-limiter keyspace GC, same shape as the DHT GC
    // above, for the serve per-peer keyed map.
    let serve_rate_limit_gc_stop_tx = {
        let limiter = Arc::clone(&ch.serve_rate_limiter);
        spawn_periodic(
            &mut tasks,
            "serve_rate_limit_gc",
            SERVE_RATE_LIMIT_GC_INTERVAL,
            move || {
                log_keyspace_gc("serve", limiter.gc_per_peer());
            },
        )
    };

    // DHT republish scheduler (ADR 022 §STORE Flow). The subscribe
    // handle is taken before the cold-start seed so an announcement racing
    // with seed-time lands in the channel backlog rather than the
    // gap between the snapshot and the spawn.
    let republish_scheduler = Arc::new(crate::dht::RepublishScheduler::new());
    // A token rather than a `oneshot`: the republisher's detached lag sweep
    // selects against the same signal, and shutdown must cancel it *before*
    // `cache.shutdown()` flushes the store. A signal the republisher forwards
    // only once it is next polled cannot give that ordering.
    let republish_stop = CancellationToken::new();
    let cache_inserts_rx = infra.cache.subscribe_inserts();
    // Walk the on-disk store (NOT `access_times_snapshot`, which is
    // eviction-recency state rather than the on-disk set) so every held (complete or
    // partial), non-evicted blob gets a `uniform(0, 40 min)` republish entry
    // per ADR 022 § Bootstrap. On a transient list-error we degrade: the
    // steady-state `subscribe_inserts` path catches only blobs newly fetched
    // or blocks newly completed post-boot — blobs already on disk that get
    // cache-HIT requests are NOT re-scheduled until the next lag sweep or
    // successful restart.
    // Populate the origin-held index before seeding announces (#1130) so cold
    // origin content (fs directory entries + present pins) is advertised from
    // the first republish, not only after a warm pulls it into the store.
    infra.cache.rescan_origins().await;

    // Union stored blobs (complete or partial) with origin-held content — the
    // same snapshot the republisher's lag sweep re-seeds from, so the two
    // cannot drift apart.
    // The union coalesces a hash that is both stored and origin-held into one
    // jitter draw, and on a store list-error the origin-held half still seeds:
    // announce degrades only for the store half. See `holder_snapshot` for why
    // the store half is skipped under the origin-only policy.
    let snapshot =
        crate::dht::publish::holder_snapshot(&infra.cache, cfg.cache.relay_foreign_namespaces)
            .await;
    // Same counters and lines as the lag sweep's degradation: both are this one
    // derivation coming up short, and the boot case is the worse of the two —
    // it lasts the whole process lifetime rather than until the next lag
    // (ADR 022 § Bootstrap).
    snapshot.report_degradation(&infra.node_metrics, "cold start");
    let cold_start_count = republish_scheduler.seed_cold_start(
        snapshot
            .hashes
            .into_iter()
            .map(|h| decdn_protocol::ContentHash::from_bytes(*h.as_bytes())),
    );
    tracing::info!(
        cold_start_count,
        "republish scheduler seeded from existing cache + origin-held index (ADR 022 §Bootstrap cold-start, #1130)"
    );
    tasks.spawn(crate::dht::publish::run_republish(
        infra.dht_conns.clone(),
        infra.secret_key.public(),
        Arc::clone(&ch.dht_routing),
        Arc::clone(&ch.participating_set),
        Arc::clone(&republish_scheduler),
        infra.cache.clone(),
        Arc::clone(&ch.attestations),
        cfg.cache.relay_foreign_namespaces,
        Arc::clone(&infra.node_metrics),
        cache_inserts_rx,
        republish_stop.clone(),
    ));

    // A node that does not participate skips the bootstrap self-lookup
    // (ADR 022 §Bootstrap). This task runs it when the node joins, and
    // again while no self-lookup has reached a peer.
    tasks.spawn(crate::dht::bootstrap::run_join_lookup(
        infra.dht_conns.clone(),
        infra.secret_key.public(),
        Arc::clone(&ch.dht_routing),
        Arc::clone(&ch.participating_set),
        crate::dht::bootstrap::JOIN_POLL_INTERVAL,
        ch.dht_bootstrap,
        republish_stop.clone(),
    ));

    // Origin attestation refresh (ADR 022 § Origin Attestation): a held hash
    // with no valid attestation, or with one past half its lifetime, gets a
    // fresher one from this node's own seat, the DHT, or a seated origin, so
    // the node keeps serving and publishing what it holds. The DHT and origin
    // sources need the node-to-node pull dependencies, provisioned once the
    // buyer pool is up.
    tasks.spawn(crate::node_origin::attestation_refresh::run(
        crate::node_origin::attestation_refresh::Refresher {
            attestations: Arc::clone(&ch.attestations),
            cache: infra.cache.clone(),
            metrics: Arc::clone(&infra.node_metrics),
            pull: infra
                .node_origin
                .as_ref()
                .map(crate::node_origin::NodeOrigin::deps_arc),
        },
        republish_stop.clone(),
    ));

    // Periodic origin rescan (#1130): re-walk the fs origin + re-check pins so a
    // file added after boot becomes discoverable within one interval, then push
    // newly-found hashes into the republish scheduler — origin content never
    // generates a store-insert event, so this is its only steady-state announce
    // trigger. `fs_rescan_interval_sec == 0` disables it (startup + reload still
    // rescan). The tick body offloads the async rescan to a detached task
    // (`spawn_periodic` bodies are synchronous); scheduling is idempotent, so an
    // already-announced hash coalesces rather than double-drawing jitter.
    let origin_rescan_stop_tx = if cfg.cache.fs_rescan_interval_sec > 0 {
        let cache = infra.cache.clone();
        let scheduler = Arc::clone(&republish_scheduler);
        Some(spawn_periodic(
            &mut tasks,
            "origin_rescan",
            Duration::from_secs(cfg.cache.fs_rescan_interval_sec),
            move || {
                let cache = cache.clone();
                let scheduler = Arc::clone(&scheduler);
                tokio::spawn(async move {
                    cache.rescan_origins().await;
                    let report = cache.origin_held_snapshot();
                    // The steady-state announce trigger reports a short set the
                    // same way the boot seed and the lag sweep do. It runs far
                    // more often than either, so leaving it silent would make the
                    // most common truncation the least visible one.
                    if report.probe_faults > 0 || report.enumerate_failures > 0 {
                        tracing::warn!(
                            faults = report.probe_faults,
                            enumerate_failures = report.enumerate_failures,
                            "origin rescan could not resolve every candidate; the announce set omits anything it could not confirm and no earlier pass had indexed"
                        );
                    }
                    scheduler.seed_cold_start(
                        report
                            .hashes
                            .into_iter()
                            .map(|h| decdn_protocol::ContentHash::from_bytes(*h.as_bytes())),
                    );
                });
            },
        ))
    } else {
        None
    };

    // Oversized pin set starves the eviction driver on EVERY node, because
    // pinned blobs are LRU-exempt however they arrived. Runs unconditionally at
    // startup (and again on reload).
    warn_if_pins_exceed_cache(&infra.cache, cfg.cache.cache_size_mb);

    // DHT bucket-refresh (ADR 022 §Routing Table). Once per hour
    // picks the bucket with the oldest last-refresh timestamp and
    // runs `FindNode(random_id_in_bucket)` against the bucket's
    // freshest peer to repopulate it. Best-effort hygiene — a failed
    // refresh is silently retried on the next tick.
    let (bucket_refresh_stop_tx, bucket_refresh_stop_rx) = oneshot::channel::<()>();
    // Shared "last bucket-refresh completed at" clock (wall-clock µs, 0 =
    // never). The refresh task stamps it each pass; `admin_v1_status`
    // reads it for the routing-table health view (issue #741).
    let bucket_refresh_clock = Arc::new(std::sync::atomic::AtomicU64::new(0));
    tasks.spawn(crate::dht::bucket_refresh::run_bucket_refresh(
        infra.dht_conns.clone(),
        infra.secret_key.public(),
        Arc::clone(&ch.dht_routing),
        Arc::clone(&ch.participating_set),
        bucket_refresh_stop_rx,
        crate::dht::bucket_refresh::BUCKET_REFRESH_TICK,
        Arc::clone(&bucket_refresh_clock),
        Arc::clone(&infra.node_metrics),
    ));

    // RPC connectivity watchdog (issue #283). Updates `decdn_rpc_healthy`
    // each tick; a sustained transition fires an alert. `interval == 0`
    // disables the watchdog entirely (operators can opt out for offline
    // dev). Spawned outside the `JoinSet` because we drive it via its own
    // `oneshot` and an explicit `await` during drain, since `JoinSet::abort_all`
    // cancels eagerly and we'd rather let the watchdog observe its `shutdown`
    // arm. `build_infra` seeds the gauge to `1` once the startup preflight
    // passes, so with `interval == 0` it keeps that value.
    let rpc_watchdog = if cfg.blockchain.rpc_watchdog_interval_sec > 0 {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .build()
            .context("failed to build HTTP client for RPC watchdog")?;
        let interval = Duration::from_secs(cfg.blockchain.rpc_watchdog_interval_sec);
        let (tx, rx) = oneshot::channel::<()>();
        let handle = spawn_rpc_watchdog(
            client,
            cfg.blockchain.rpc_url.clone(),
            interval,
            Arc::clone(&infra.node_metrics),
            rx,
        );
        Some((tx, handle))
    } else {
        tracing::info!("RPC watchdog disabled (blockchain.rpc_watchdog_interval_sec = 0)");
        None
    };

    // Admin HTTP surface (`appendix-binaries.md` § Admin surface). Bind here so startup fails fast on a port
    // collision rather than after side-effectful subscriptions have
    // registered. The `serve` task itself is spawned later, once the rest of
    // the runtime state it reads is wired.
    let admin_listener = if let Some(admin_port) = cfg.observability.admin_port {
        let admin_addr = std::net::SocketAddr::from(([127, 0, 0, 1], admin_port));
        Some(admin::bind(admin_addr).context("failed to bind admin listener")?)
    } else {
        tracing::info!("admin server disabled (observability.admin_port = 0)");
        None
    };

    // Local EWMA reputation score store keyed by operator address (ADR 008
    // §Local Score Calculation). Reputation is local-only: a node ranks
    // operators solely from its own delivery observations — there is no
    // cross-node aggregation. The
    // store feeds node selection via the `NodeOrigin` pull path (provisioned
    // below).
    // Opt into ADR 008 §Score Clamping's ±0.05 per-report clamp (the library
    // default is a no-op cap) so one bad interaction cannot over-penalize an
    // otherwise good peer (#1176).
    let local_reputation = Arc::new(
        decdn_reputation::LocalReputation::<Address>::new(
            decdn_reputation::LocalReputationConfig::default()
                .with_max_delta_per_update(decdn_reputation::LOCAL_SCORE_MAX_DELTA_PER_REPORT),
        )
        .context("local reputation config invalid")?,
    );

    // Periodic local-reputation eviction (ADR 008 §Local Score Calculation).
    // The store is written by the node-origin pull path; without this sweep
    // it would retain an entry for every peer ever ranked. `evict` is
    // synchronous and cheap (a bounded walk of idle entries), so it rides
    // `spawn_periodic`'s sync `FnMut` like the other GC sweeps.
    let reputation_evict_stop_tx = {
        let rep = Arc::clone(&local_reputation);
        spawn_periodic(
            &mut tasks,
            "reputation_evict",
            REPUTATION_EVICT_INTERVAL,
            move || {
                rep.evict();
            },
        )
    };

    // Buyer-side PaymentPool bootstrap + node-to-node pull-through
    // provisioning (#831), fully backgrounded off the startup critical path
    // (#1109). The USDC `approve` receipt that `bootstrap` awaits can block for
    // up to `decdn_incentive::tx::RECEIPT_TIMEOUT` (3 min) on a stuck tx;
    // running it inline would delay the admin server, `decdn_node_boot_ready`
    // and the "node runtime ready" banner below. The origin shares its `OnceLock` with
    // the clone already in the cache's origin chain, so a later `provision` from
    // this task arms pull-through; reads before it land as clean misses (no
    // spend, no panic). Bootstrap failure stays NON-fatal — buying is
    // opportunistic cost-recovery.
    //
    // Precompute every cfg/secret-derived value the task needs: the closure is
    // `'static` so it can't borrow `cfg`/`secret_key`, and those are used later.
    let (buyer_bootstrap_stop_tx, buyer_bootstrap_stop_rx) = oneshot::channel::<()>();
    let buyer_working_deposit = U256::from(cfg.blockchain.buyer_working_deposit_micro_usdc);
    let buyer_ensure_max_approval = cfg.blockchain.buyer_max_approve;
    let buyer_signer_address = infra.eth_signer.address();
    let pull_through_enabled = cfg.cache.node_to_node_pull_through_enabled;
    let buyer_wallet = Arc::new(crate::buyer_pool::BuyerWallet::new(pull_through_enabled));
    let buyer_wallet_for_buyer = Arc::clone(&buyer_wallet);
    let node_origin_self_id = crate::dht::NodeId::from_bytes(*infra.secret_key.public().as_bytes());
    let node_origin_stream_domain = ch.stream_domain.clone();
    // #1117: the `OperatorRegistry` bind domain this node signs its node→node client
    // identity binding under — reuses the serving-side `bind_domain` constructed
    // once above so an upstream verifies against an identical domain.
    let node_origin_bind_domain = ch.bind_domain.clone();
    let node_origin_config = node_origin_config(
        cfg,
        ch.serve_economics.clone(),
        ch.operator_shares.clone(),
        infra.frequency_estimator.clone(),
        Arc::clone(&ch.warming),
    );
    // Arc/handle clones for the task — the originals are used later in `run()`.
    let ep_for_buyer = infra.ep.clone();
    let eth_signer_for_buyer = Arc::clone(&infra.eth_signer);
    let node_origin_opt = infra.node_origin.clone();
    let dht_routing_c = Arc::clone(&ch.dht_routing);
    let dht_records_c = ch.dht_handler.record_store();
    let dht_conns_c = infra.dht_conns.clone();
    let pull_conns_c = infra.pull_conns.clone();
    let participating_set_c = Arc::clone(&ch.participating_set);
    let attestations_c = Arc::clone(&ch.attestations);
    let origin_directory_c = Arc::clone(&ch.origin_directory);
    let local_reputation_c = Arc::clone(&local_reputation);
    let registry_regions_c = Arc::clone(&ch.registry_regions);
    let node_metrics_for_buyer = Arc::clone(&infra.node_metrics);
    let node_metrics_for_origin = Arc::clone(&infra.node_metrics);
    let node_origin_engine = infra.cache.clone();
    let mut buyer_bootstrap_stop_rx = buyer_bootstrap_stop_rx;
    let buyer_deployment = buyer_pool.deployment;
    let payment_pool_addr_for_buyer = buyer_deployment.payment_pool;
    tasks.spawn(async move {
        let service = tokio::select! {
            biased;
            // A shutdown that races a slow bootstrap unwinds cleanly here.
            _ = &mut buyer_bootstrap_stop_rx => return,
            res = crate::buyer_pool::BuyerPoolService::bootstrap(
                buyer_wallet_provider,
                buyer_deployment,
                buyer_signer_address,
                buyer_pool_store,
                eth_signer_for_buyer,
                buyer_working_deposit,
                buyer_ensure_max_approval,
                node_metrics_for_buyer,
                buyer_wallet_for_buyer,
            ) => match res {
                Ok(service) => Arc::new(service),
                Err(err) => {
                    tracing::warn!(
                        error = %sanitize_err_chain(&err),
                        payment_pool_addr = %payment_pool_addr_for_buyer,
                        "buyer-side PaymentPool bootstrap failed; node→node paid cache-miss \
                         pulls are DISABLED for this process (seller settlement is unaffected). \
                         This condition is sticky — restart the node to retry. Check: (1) \
                         the buyer pool (payment_pool_addr) is correct, (2) its RPC endpoint is \
                         reachable, (3) the wallet holds gas for the one-time USDC approve."
                    );
                    if pull_through_enabled {
                        tracing::warn!(
                            "cache.node_to_node_pull_through_enabled is set, but the buyer service \
                             failed to bootstrap; pull-through stays DISABLED this process \
                             (restart to retry)"
                        );
                    }
                    return;
                }
            }
        };

        // Provision the node-to-node pull origin now that the buyer service is
        // up (#831). `node_origin_opt` is `Some` iff the feature is on, and
        // the buyer is always present at this point. The origin's `OnceLock`
        // is shared with the cache chain's clone, so this set is what actually
        // arms pull-through.
        if let Some(origin) = node_origin_opt.as_ref() {
            origin.provision(crate::node_origin::NodeOriginDeps {
                endpoint: ep_for_buyer.clone(),
                connections: pull_conns_c,
                dht_connections: dht_conns_c,
                routing_table: dht_routing_c,
                record_store: dht_records_c,
                participating_set: participating_set_c,
                attestations: attestations_c,
                // FIND_VALUE directory reads: the last-resort fallback when
                // the DHT returns no providers, and the supplement when a
                // ranged pull's discovered holders do not span the blob (ADR 022
                // §FIND_VALUE Flow; #912, #2195). Shares the single origin
                // directory built above with the reactive pull-through gate,
                // so a configured `ChainOriginDirectory` backs both reads for
                // every node. Absent chain addresses it is empty, and both
                // reads find no origin.
                origin_directory: origin_directory_c,
                buyer: Arc::clone(&service) as Arc<dyn crate::buyer_pool::PoolOpener>,
                buyer_pool: buyer_route,
                self_id: node_origin_self_id,
                stream_domain: node_origin_stream_domain,
                bind_domain: node_origin_bind_domain,
                local_rep: local_reputation_c,
                negative_cache: crate::dht::NegativeCandidateCache::new(),
                candidate_cache: crate::dht::CandidateCache::new(),
                metrics: node_metrics_for_origin,
                registry_regions: registry_regions_c,
                config: node_origin_config,
                // One voucher ledger per provider lane, shared by every concurrent
                // pull on it (#1145 review). Built here, at the single place the pull
                // paths' deps are assembled, so both paths necessarily share it —
                // which is the point: a per-pull ledger makes concurrent pulls collide
                // on the same cumulative amount. See `buyer_ledgers::BuyerLedgers`.
                ledgers: Arc::new(crate::buyer_ledgers::BuyerLedgers::default()),
                // Providers suppressed after a lane-terminal voucher rejection, skipped in
                // ranking for a fixed window (#1145 review). In-memory, like the negative
                // cache beside it.
                wedged_providers: Arc::new(std::sync::Mutex::new(std::collections::HashMap::new())),
                engine: node_origin_engine.clone(),
            });
            tracing::info!("node-to-node cache-miss pull-through provisioned and enabled (#831)");
        }

        // Hold the service (and thus its `AbortOnDropHandle` reclaim sweep)
        // alive until shutdown — reclaim must keep running even when
        // pull-through is off (`node_origin_opt` is `None`).
        let _service = service;
        let _ = buyer_bootstrap_stop_rx.await;
    });

    // Drain trigger for `admin_v1_drain` (issue #244). Constructed
    // unconditionally so the admin handler always has a live target —
    // there is no "drain disabled" state analogous to "no region" or
    // "no config path". The `Arc` is shared with the admin state (via
    // `Arc::clone`) and the select loop arm below.
    let drain_trigger = Arc::new(admin::DrainTrigger::new());

    // Spawn the admin serve task with the full state. Bind happened
    // earlier (see `admin_listener` above) so a port collision would
    // have failed startup before any side-effectful subscribes ran.
    let admin_stop_tx = if let Some(listener) = admin_listener {
        let (tx, rx) = oneshot::channel::<()>();
        // Build the reload hook only when a config file path was passed
        // (CLI-only invocation has nothing on disk to re-read). The
        // hook hands `admin_v1_reload` the same `RuntimeReloadState` and
        // file path the SIGHUP arm uses, so both paths converge on a
        // single mutex-serialised reload — see `admin::AdminRpcImpl::reload`
        // and the SIGHUP arm of the select loop below.
        let reload_hook = config_path.map(|path| admin::ReloadHook {
            reload_state: Arc::clone(reload_state),
            config_path: path.clone(),
        });
        let state = admin::AdminState::new(
            *infra.secret_key.public().as_bytes(),
            started_at,
            infra.cache.clone(),
            reload_hook,
            Arc::clone(&drain_trigger),
            Arc::clone(&infra.node_metrics),
        )
        // DHT introspection for `admin_v1_status` (issue #741). All handles
        // are clones of state the DHT tasks already share — read-only here.
        .with_dht(admin::DhtStatusHandles {
            routing: Arc::clone(&ch.dht_routing),
            participating_set: Arc::clone(&ch.participating_set),
            record_store: ch.dht_handler.record_store(),
            republish: Arc::clone(&republish_scheduler),
            refresh_clock: Arc::clone(&bucket_refresh_clock),
            refresh_interval: crate::dht::bucket_refresh::BUCKET_REFRESH_TICK,
        })
        // Lane introspection for `admin_v1_lanes` (issue #749). Shares the
        // same persistent lane-state store the client handler and settlement
        // service use, plus a read handle over the handler's live lane
        // registry for the last-voucher clock (issue #1733) and the resolver
        // that names each lane's pool owner — read-only here.
        .with_lanes(admin::LaneStatusHandles {
            pools: ch.admin_pools.clone(),
            lane_activity: ch.client_handler.lane_activity_clock(),
            redeem_threshold_micro_usdc: cfg.blockchain.redeem_threshold_micro_usdc,
        })
        // Earnings for `admin_v1_earnings` (#2598): the settlement ledger every
        // pool's settlement service writes, the lane stores for the pending
        // total, and each redeemer's published schedule — read-only here.
        .with_earnings(admin::EarningsHandles {
            ledger: Arc::clone(&infra.settlement_ledger),
            pool_stores: infra.pools.iter().map(PoolInfra::lane_store).collect(),
            schedules: ch
                .payment_services
                .iter()
                .map(PoolSettlementService::redeem_schedule)
                .collect(),
            ledger_started_at_unix: infra.store_files.ledger_started_at_unix(),
            pools: ch.earnings_pools.clone(),
        })
        // Buyer-pool introspection for `admin_v1_pools` (#2078). The SAME store
        // handle `BuyerPoolService` records into, so the admin surface reports
        // what the daemon believes — the only read path to `buyer.redb` while
        // this process holds redb's exclusive lock on it.
        .with_buyer_pools(Arc::clone(&buyer_pool_store_for_admin))
        // Pull-through and the buyer wallet for `admin_v1_status` (#2603): the
        // SAME handle the buyer pool service records each balance read into.
        .with_buyer_wallet(Arc::clone(&buyer_wallet))
        // Bring-up node-id binding check (#1034), already logged during
        // `build_chain_and_handlers`. Surfacing it here too is what lets an
        // operator (or the G-NODE-07 journey) detect the unroutable state
        // without scraping the daemon's log for a WARN line.
        .with_binding(ch.binding_report)
        // Operator eth address for `admin_v1_status` (#1906). The loaded eth
        // signer's address — the same value the binding check above derives —
        // so an operator can read the wallet the node runs under without
        // grepping the bring-up log.
        .with_operator_address(infra.eth_signer.address())
        // ADR 041: the SAME warming allowance the buy loop debits, the serve
        // path credits, and the eviction driver forgets from, so
        // `admin_v1_evict` can also drop a hash's provenance tag on removal.
        .with_warming(Arc::clone(&ch.warming))
        // The same attestations the serve gate reads, so `admin_v1_evict` drops
        // the evicted hash's.
        .with_attestations(Arc::clone(&ch.attestations))
        // Live ADR 019 §Phase 4 registry state (#1030). The same `Arc` the serve
        // gate reads, so `decdn node health` cannot report a node as servable
        // while `serve_stream` is refusing it — and an operator who has just run
        // `decdn setup` sees `registry_active` flip without a restart.
        .with_participating_set(Arc::clone(&ch.participating_set));
        tasks.spawn(async move {
            if let Err(err) = admin::serve(listener, state, rx).await {
                tracing::error!(error = %err, "admin server exited with error");
            }
        });
        Some(tx)
    } else {
        None
    };

    // Bring-up is done: the fail-closed boot reads succeeded (the best-effort
    // fee-share reads may have fallen back to the floor share), and the iroh
    // endpoint and, when configured, the admin listener are bound. The ALPN
    // router registers next, behind the blacklist gate, which has already
    // resolved; the buyer bootstrap runs in its background task.
    // `decdn_node_boot_ready` reads `0` until this point. Keep this call after
    // the last boot read: the boot-stuck alert relies on it.
    infra.node_metrics.node_boot_ready();

    // Startup banner (#274). One structured INFO event per restart lets
    // operators correlate log streams across a fleet and across restarts
    // without stitching multiple lines together. Field names are stable —
    // log aggregators key on them.
    tracing::info!(
        event = "startup_banner",
        node_id = %infra.secret_key.public(),
        version = env!("CARGO_PKG_VERSION"),
        region = cfg.identity.region.as_deref().unwrap_or(""),
        bind_port = cfg.network.bind_port,
        metrics_addr = %SocketAddr::new(
            cfg.observability.metrics_bind,
            cfg.observability.metrics_port,
        ),
        admin_port = ?cfg.observability.admin_port,
        rate_per_mb = cfg.payment.rate_per_mb,
        cache_dir = %cfg.cache.cache_dir.display(),
        has_origin = !cfg.cache.origins.is_empty(),
        origin_count = cfg.cache.origins.len(),
        origin_kinds = %origin_kinds_label(&cfg.cache.origins),
        "node runtime ready"
    );

    Ok(Background {
        egress_ewma_stop_tx,
        low_disk_stop_tx,
        origin_rescan_stop_tx,
        record_store_gc_stop_tx,
        eviction_stop_tx,
        dht_rate_limit_gc_stop_tx,
        serve_rate_limit_gc_stop_tx,
        reputation_evict_stop_tx,
        republish_stop,
        bucket_refresh_stop_tx,
        buyer_bootstrap_stop_tx,
        rpc_watchdog,
        admin_stop_tx,
        drain_trigger,
        tasks,
    })
}

/// Serve `/metrics`, build the endpoint, register handlers on a `Router`,
/// spawn the background tasks, and run until a shutdown signal is received.
///
/// The metrics listener binds first, before the RPC preflight and the boot
/// chain reads, so a node that retries them still answers scrapes:
/// `decdn_node_boot_ready` reads `0`, and `decdn_chain_boot_read_retries_total`
/// counts the boot chain read retries (the preflight's retries show only in
/// its `WARN` lines). A bring-up error drops the metrics stop sender, which
/// ends the accept loop and closes the listening socket.
///
/// SIGHUP triggers a hot-reload of mutable config fields via
/// [`RuntimeReloadState`] (see issue #236). Other signals
/// (SIGINT/SIGTERM) trigger graceful shutdown.
///
/// A dead cache store or lane store triggers the same shutdown, and `run` then
/// returns an error.
///
/// The signal streams (SIGHUP, SIGTERM) are registered **once** before
/// the select loop and reused on every iteration. Re-creating
/// `tokio::signal::unix::Signal` each iteration would race with signal
/// delivery: a SIGHUP that arrives while [`RuntimeReloadState::reload`] is
/// running would have nowhere to land if the future holding the
/// `Signal` had already been dropped, and would be silently lost. The
/// persistent stream queues the signal until the next `recv()` call
/// (kernel-managed, with coalescing) so concurrent or rapidly-repeated
/// signals are observed deterministically.
///
/// `node_metrics` is the registry `/metrics` serves. The caller builds it
/// so that pre-runtime components (the OTLP exporter) count into the same
/// registry.
///
/// `secret_key` is the node's iroh identity. The caller loads it, so that the
/// daemon entry point can build its JSON log formatter, which writes
/// `node_id` on every event, before bring-up starts.
pub async fn run(
    cfg: ResolvedConfig,
    secret_key: SecretKey,
    config_path: Option<PathBuf>,
    reload_state: Arc<RuntimeReloadState>,
    node_metrics: Arc<metrics::Metrics>,
) -> anyhow::Result<()> {
    // Captured at the very top of `run()`, before any `await` or I/O,
    // so `admin_v1_health.uptime_s` covers the whole runtime — including
    // the RPC reachability preflight and the boot chain reads below, which can
    // retry for minutes on a flaky provider. Only `commands::run`'s config resolution,
    // node key load and tracing bring-up come before it. Operators reasoning
    // about "how long has this node been up?" want every second since
    // `decdn-node run` started, not just everything after the admin server
    // bound.
    let started_at = std::time::Instant::now();
    // Before the RPC preflight's reqwest client; `main` installs it too, but a
    // test or embedder may call `run` directly.
    decdn_common::tls::install_crypto_provider();

    let metrics_addr = SocketAddr::new(
        cfg.observability.metrics_bind,
        cfg.observability.metrics_port,
    );
    let metrics_listener =
        metrics::bind(metrics_addr).context("failed to bind metrics listener")?;
    let (metrics_stop_tx, metrics_stop_rx) = oneshot::channel::<()>();
    let metrics_handle = Arc::clone(&node_metrics);
    // When bring-up fails, `run` returns and drops `metrics_stop_tx`; `serve`
    // reads a dropped sender as a stop, so the accept loop ends and the
    // listening socket closes. The task sits in the runtime's `JoinSet` like
    // every other background task, so dropping the set aborts it too.
    let mut tasks = JoinSet::new();
    tasks.spawn(async move {
        if let Err(err) = metrics::serve(metrics_listener, metrics_handle, metrics_stop_rx).await {
            tracing::error!(error = %err, "metrics server exited with error");
        }
    });

    let infra = build_infra(&cfg, secret_key, &reload_state, node_metrics).await?;

    let ch = build_chain_and_handlers(&cfg, &reload_state, &infra).await?;

    let bg = spawn_background_tasks(
        &cfg,
        config_path.as_ref(),
        &reload_state,
        &infra,
        &ch,
        started_at,
        tasks,
    )
    .await?;

    let (router, signal) = serve_until_shutdown(
        &reload_state,
        config_path.as_deref(),
        &bg.drain_trigger,
        &infra.store_failure,
        ServeInputs {
            ep: infra.ep,
            client_handler: ch.client_handler,
            dht_handler: ch.dht_handler,
            blacklist_ready_rx: ch.blacklist_ready_rx,
            metrics: Arc::clone(&infra.node_metrics),
        },
    )
    .await?;

    let handles = ShutdownHandles {
        metrics_stop_tx,
        egress_ewma_stop_tx: bg.egress_ewma_stop_tx,
        low_disk_stop_tx: bg.low_disk_stop_tx,
        buyer_bootstrap_stop_tx: bg.buyer_bootstrap_stop_tx,
        origin_rescan_stop_tx: bg.origin_rescan_stop_tx,
        record_store_gc_stop_tx: bg.record_store_gc_stop_tx,
        eviction_stop_tx: bg.eviction_stop_tx,
        dht_rate_limit_gc_stop_tx: bg.dht_rate_limit_gc_stop_tx,
        serve_rate_limit_gc_stop_tx: bg.serve_rate_limit_gc_stop_tx,
        reputation_evict_stop_tx: bg.reputation_evict_stop_tx,
        republish_stop: bg.republish_stop,
        bucket_refresh_stop_tx: bg.bucket_refresh_stop_tx,
        admin_stop_tx: bg.admin_stop_tx,
        rpc_watchdog: bg.rpc_watchdog,
        chain_sync_stop: ch.chain_sync_stop,
        chain_sync_tasks: ch.chain_sync_tasks,
        payment_services: ch.payment_services,
        warming_creditor: ch.warming_creditor,
        lane_flush_task: infra.lane_flush_task,
        store_failure: infra.store_failure,
        deadline: SHUTDOWN_DEADLINE,
        pool_state_stores: infra.pools.iter().map(PoolInfra::lane_store).collect(),
        attestations: ch.attestations,
        node_metrics: infra.node_metrics,
        tasks: bg.tasks,
    };
    shutdown(handles, router, signal, &bg.drain_trigger, infra.cache).await
}

/// Owned teardown state handed from [`run`] to [`shutdown`]. Every field is a
/// stop signal, watcher handle, or task handle that the graceful-shutdown
/// sequence consumes exactly once; the exhaustive destructure at the top of
/// [`shutdown`] (no `..` rest) is a deliberate safety net — a field left
/// unconsumed raises an `unused_variables` warning, which CI and the pre-commit
/// hook make fatal, proving no stop signal was dropped on the floor.
struct ShutdownHandles<P: Provider + Clone + 'static> {
    metrics_stop_tx: oneshot::Sender<()>,
    egress_ewma_stop_tx: oneshot::Sender<()>,
    low_disk_stop_tx: oneshot::Sender<()>,
    buyer_bootstrap_stop_tx: oneshot::Sender<()>,
    /// Origin-held-index periodic rescan (#1130). `None` when
    /// `cache.fs_rescan_interval_sec == 0` disables it.
    origin_rescan_stop_tx: Option<oneshot::Sender<()>>,
    record_store_gc_stop_tx: oneshot::Sender<()>,
    eviction_stop_tx: oneshot::Sender<()>,
    dht_rate_limit_gc_stop_tx: oneshot::Sender<()>,
    serve_rate_limit_gc_stop_tx: oneshot::Sender<()>,
    reputation_evict_stop_tx: oneshot::Sender<()>,
    republish_stop: CancellationToken,
    bucket_refresh_stop_tx: oneshot::Sender<()>,
    admin_stop_tx: Option<oneshot::Sender<()>>,
    rpc_watchdog: Option<(oneshot::Sender<()>, tokio::task::JoinHandle<()>)>,
    /// Stops the governance-chain refresh loops (registry, origin seats,
    /// blacklist). Cancelled once, late (after `router.shutdown`), because the
    /// registry's participating set gates DHT admission through drain — see the cancel
    /// site in [`shutdown`].
    chain_sync_stop: CancellationToken,
    /// The refresh loop tasks, awaited after [`Self::chain_sync_stop`] fires.
    chain_sync_tasks: Vec<tokio::task::JoinHandle<()>>,
    /// One settlement service per accepted pool.
    payment_services: Vec<PoolSettlementService<P>>,
    /// The ADR 041 warming-credit aggregator, cancelled once the router has
    /// drained and awaited in the drain phase so the serve credits already
    /// queued land in the ledger before the runtime returns.
    warming_creditor: StopHandle,
    /// Periodic lane-store flush timer, aborted below after one final durable
    /// flush of every pool's lane store.
    lane_flush_task: tokio::task::JoinHandle<()>,
    /// Whether a store is dead. It bounds the steps that wait on a store, and
    /// the shutdown then ends with an error.
    store_failure: StoreFailure,
    /// How long each bounded step of the shutdown may take.
    deadline: Duration,
    pool_state_stores: Vec<Arc<dyn PoolStateStore>>,
    /// The origin attestations, whose queued file changes the shutdown writes
    /// out.
    attestations: Arc<crate::attestations::Attestations>,
    node_metrics: Arc<metrics::Metrics>,
    tasks: JoinSet<()>,
}

/// What the eviction driver calls for each blob it evicts to make room. It
/// drops the blob's warming tag (ADR 041), and moves its origin attestations
/// out of the persistent store (ADR 022): the node serves the blob only until
/// garbage collection. Content its own origin holds stays, since the node
/// serves that from there.
fn on_capacity_eviction(
    cache: CacheEngine,
    warming: Arc<crate::warming_allowance::WarmingAllowance>,
    attestations: Arc<crate::attestations::Attestations>,
) -> impl Fn(decdn_cache::Hash) + Send + Sync + 'static {
    move |hash| {
        warming.forget(hash);
        if cache.origin_held_size(hash).is_none() {
            attestations.release(hash.as_bytes());
        }
    }
}

/// Shut `router` down, giving up after `deadline`. Returns whether the router
/// task ran to completion.
///
/// The router's shutdown cancels its handlers, then calls
/// [`iroh::Endpoint::close`], which waits for every open connection to reach
/// QUIC's draining state. A connection whose QUIC driver died with the runtime
/// that dialled it never does, and the close then waits forever. The teardown
/// after this call redeems lanes, flushes the lane store and the receipt tail,
/// and closes the cache, so a stuck close must not cost that settlement state.
///
/// Past `deadline` this drops the shutdown future, which aborts the router's
/// task, and logs an error: every upstream dial runs on the main runtime, so a
/// close that does not finish is a defect, not load. The handlers are already
/// cancelled by then, so no serve outlives the give-up. The endpoint is left
/// closing rather than closed, so nothing after this call may wait on
/// [`iroh::Endpoint::closed`]. A router task that panicked also counts as not
/// finished: its endpoint close may never have run.
async fn close_router(router: Router, deadline: Duration) -> bool {
    match tokio::time::timeout(deadline, router.shutdown()).await {
        Ok(Ok(())) => true,
        Ok(Err(err)) => {
            tracing::error!(
                error = %err,
                "router shutdown task failed; the endpoint may not have closed"
            );
            false
        }
        Err(_) => {
            tracing::error!(
                ?deadline,
                "router shutdown did not finish within the deadline, most likely because the \
                 endpoint close waits on a connection whose QUIC driver is gone; continuing \
                 with redeem and flush"
            );
            false
        }
    }
}

/// Graceful teardown of [`run`] (#1253). Consumes every field of
/// [`ShutdownHandles`] via an exhaustive destructure — see that type's docs for
/// why the `..`-free binding is load-bearing. The teardown ordering here is
/// itself load-bearing (metrics accept-loop stop first; the chain refresh loops
/// stop after `router.shutdown`) and must not be reordered.
#[allow(clippy::cognitive_complexity, clippy::too_many_lines)]
async fn shutdown<P: Provider + Clone + 'static>(
    handles: ShutdownHandles<P>,
    router: Router,
    signal: ShutdownSignal,
    drain_trigger: &Arc<admin::DrainTrigger>,
    cache: CacheEngine,
) -> anyhow::Result<()> {
    let ShutdownHandles {
        metrics_stop_tx,
        egress_ewma_stop_tx,
        low_disk_stop_tx,
        buyer_bootstrap_stop_tx,
        origin_rescan_stop_tx,
        record_store_gc_stop_tx,
        eviction_stop_tx,
        dht_rate_limit_gc_stop_tx,
        serve_rate_limit_gc_stop_tx,
        reputation_evict_stop_tx,
        republish_stop,
        bucket_refresh_stop_tx,
        mut admin_stop_tx,
        rpc_watchdog,
        chain_sync_stop,
        chain_sync_tasks,
        payment_services,
        warming_creditor,
        lane_flush_task,
        store_failure,
        deadline,
        pool_state_stores,
        attestations,
        node_metrics,
        mut tasks,
    } = handles;

    // Signal the HTTP accept loops to stop *before* closing the router.
    // The router close can take up to `SHUTDOWN_DEADLINE`, and while it runs
    // the metrics/admin servers would otherwise keep accepting fresh loopback
    // connections — wasting that budget and emitting misleading
    // "still serving" signals. The accept loops are cheap to unwind, so
    // stopping them first is strictly cleaner.
    if metrics_stop_tx.send(()).is_err() {
        // Receiver dropped → the metrics server task already exited on
        // its own. The spawn closure logs its own error on abnormal exit
        // (see `metrics server exited with error` above), so this branch
        // is purely informational: under a healthy shutdown we'd have
        // been the ones signaling it.
        tracing::warn!("metrics server exited before shutdown signal was sent");
    }
    // Best-effort: silently ignore the stop send failure. The egress EWMA
    // tick only exits early on a panic, and its panic surfaces through
    // `JoinSet::join_next` during the drain phase below — no
    // operator-actionable signal to log at this seam.
    let _ = egress_ewma_stop_tx.send(());
    let _ = low_disk_stop_tx.send(());
    // Cancel a still-running buyer bootstrap and release the task's
    // process-lifetime hold on the service (#1109). Best-effort: on the
    // bootstrap-failed path the task already returned and dropped the receiver,
    // so this send errors harmlessly.
    let _ = buyer_bootstrap_stop_tx.send(());
    // origin-held-index periodic rescan (#1130)
    if let Some(tx) = origin_rescan_stop_tx {
        let _ = tx.send(());
    }
    let _ = record_store_gc_stop_tx.send(());
    // Eviction driver (#1173): best-effort stop, same shape as the GC sweeps.
    // The task also drains via `JoinSet::join_next` below.
    let _ = eviction_stop_tx.send(());
    let _ = dht_rate_limit_gc_stop_tx.send(());
    let _ = serve_rate_limit_gc_stop_tx.send(());
    // Best-effort, same rationale as the GC sweeps above: the reputation
    // evict tick exits on this stop signal (or a panic, which surfaces
    // through `JoinSet::join_next` during the drain phase below).
    let _ = reputation_evict_stop_tx.send(());
    // Cancels the republisher AND any lag sweep it left detached. The cancel is
    // ordered strictly before the `cache.shutdown()` flush below, which is what
    // the sweep needs: its `select!` is `biased` on this token, so a worker
    // polled any time after the flush takes the cancel arm instead of observing
    // the store it was walking disappear and reporting that as a store-walk
    // failure. The sweeps are detached and not joined, so one may outlive the
    // flush by a poll — it just cannot report anything once cancelled.
    republish_stop.cancel();
    let _ = bucket_refresh_stop_tx.send(());
    // The governance-chain refresh loops share one shutdown token and stop
    // together at the LATE point below (after `router.shutdown`).
    // Admin server shutdown is ordered per `admin_stop_order`:
    //
    //   - `Early` (the default, including SIGTERM/SIGINT and plain
    //     `admin_v1_drain`): stop admin *before* `router.shutdown` so
    //     admin doesn't keep accepting fresh loopback connections
    //     during drain.
    //   - `AfterRouter` (only when an `admin_v1_drain` call carried
    //     `wait_admin: true`, i.e. `decdn node drain --wait`): keep
    //     admin alive *through* `router.shutdown` so a polling client
    //     can observe `admin_v1_health.in_flight_streams` reach 0. The
    //     admin stop signal fires below, after `router.shutdown`
    //     returns.
    //
    // `wait_admin` is sampled once into a local; the two `if` blocks
    // below are mutually exclusive, so the single `Option<Sender>` is
    // consumed by exactly one branch. The signal-gating on
    // `AdminDrain` means a sticky `wait_admin=true` from an in-flight
    // RPC that was racing a SIGTERM does *not* flip the runtime onto
    // the AfterRouter path when SIGTERM actually won the select (the
    // operator's stated intent wins; the RPC's request becomes a
    // no-op since drain is already in progress).
    let stop_order = admin_stop_order(signal, drain_trigger);
    if matches!(stop_order, AdminStopOrder::Early)
        && let Some(tx) = admin_stop_tx.take()
        && tx.send(()).is_err()
    {
        tracing::warn!("admin server exited before shutdown signal was sent");
    }
    let rpc_watchdog_handle = if let Some((tx, handle)) = rpc_watchdog {
        if tx.send(()).is_err() {
            tracing::warn!("RPC watchdog exited before shutdown signal was sent");
        }
        Some(handle)
    } else {
        None
    };

    // Router::shutdown cancels the handlers, then closes the endpoint.
    // Bounded, so every step below still runs.
    close_router(router, deadline).await;
    // The governance-chain refresh loops stop here, once, after
    // `router.shutdown` deliberately: the registry's cached participating set
    // gates DHT `BatchStore` admission, so freezing it before the drain would miss
    // a membership change for exactly the requests still in flight. The loops
    // end at their next await once cancelled.
    chain_sync_stop.cancel();
    let chain_sync = async {
        for task in chain_sync_tasks {
            if let Err(err) = task.await
                && err.is_panic()
            {
                tracing::error!(error = %err, "a chain refresh loop panicked");
            }
        }
    };
    store_failure
        .bound("chain refresh stop", deadline, chain_sync)
        .await;
    // The router has drained, so no further serves complete and the ADR 041
    // warming-credit aggregator receives no further credits. Let it apply what
    // is already queued and exit; it is awaited in the drain phase below so a
    // completed serve's credit is not lost to shutdown timing. The early cancel
    // overlaps that tail with the settlement and store teardown between here
    // and the drain; the `shutdown().await` there cancels again as a no-op.
    warming_creditor.cancel();

    // Redeem on shutdown (#327): now that the router has drained, no further
    // vouchers arrive and the persisted lane state is final. A pool is
    // owner-closed only, so there is nothing to close here. Each service stops
    // its pool refresh, quiesces the redeemer and runs one final best-effort
    // redeem sweep so an above-threshold lane is not left un-redeemed. Bounded by
    // the deadline
    // so a slow RPC cannot hang shutdown. The pools redeem concurrently, each
    // on its own chain, under the one deadline.
    futures_util::future::join_all(
        payment_services
            .iter()
            .map(|service| service.shutdown(deadline)),
    )
    .await;

    // Final durable flush before stop, so the last interval of frontier lands.
    // The router has drained and the redeem sweep above already ran, so the
    // in-memory lane state is final; this is the last write before the
    // background flush task is aborted below.
    let final_flush = tokio::task::spawn_blocking(move || flush_all(&pool_state_stores));
    let flush_result = match store_failure
        .bound("final lane store flush", deadline, final_flush)
        .await
    {
        Some(Ok(result)) => result,
        Some(Err(join_err)) => Err(decdn_incentive::StoreError::Backend(format!(
            "flush join: {join_err}"
        ))),
        None => Err(decdn_incentive::StoreError::Backend(
            "flush did not end within the shutdown deadline".into(),
        )),
    };
    if let Err(err) = flush_result {
        node_metrics.lane_flush_failure();
        if err.is_storage_fault() {
            // The newest vouchers are in memory alone, so the exit is no success.
            store_failure.report("lane store", &err);
        } else {
            tracing::warn!(error = %err, "final lane store flush on shutdown failed");
        }
    }
    lane_flush_task.abort();

    // Write out the attestation file changes still queued, so the next start
    // holds what this process did.
    let write_attestations = tokio::task::spawn_blocking(move || attestations.flush());
    if let Some(Err(err)) = store_failure
        .bound("origin attestation flush", deadline, write_attestations)
        .await
    {
        tracing::error!(error = %err, "origin attestation flush failed");
    }

    // Late admin stop (issue #604 `AfterRouter` path). The polling
    // client (`decdn node drain --wait`) needed admin to stay open
    // while `router.shutdown` awaited the last in-flight client
    // streams; now that it's returned, tear admin down so the polling
    // client either sees `in_flight_streams == 0` on its next tick or
    // observes ECONNREFUSED — both of which it treats as "drain
    // complete".
    //
    // If the receiver has already dropped (i.e. the admin task
    // crashed/panicked between the Early skip and this point), that's
    // a violated invariant — `decdn node drain --wait` clients may
    // have misread the ECONNREFUSED as drain completion while
    // in-flight streams were still draining. Log at `error!`
    // accordingly so post-mortems surface it.
    //
    // A router close that gave up at its deadline still reaches here: its
    // handlers were cancelled first, so no stream is in flight, and
    // `close_router` has already logged the stuck endpoint close.
    if matches!(stop_order, AdminStopOrder::AfterRouter)
        && let Some(tx) = admin_stop_tx.take()
        && tx.send(()).is_err()
    {
        tracing::error!(
            "admin server exited while runtime was awaiting router.shutdown; \
             `decdn node drain --wait` clients may have observed ECONNREFUSED \
             before in-flight streams completed (false drain-complete)"
        );
    }

    // Flush the cache store before the drain deadline so in-flight writes
    // hit disk. On failure we still
    // finish the task drain cleanly (so metrics/dispatch don't leak) and
    // then bubble the error out of `run()` — supervisors need a non-zero
    // exit to know the store may be inconsistent.
    let cache_shutdown_err = close_cache(&store_failure, deadline, cache.shutdown()).await;

    // Last-resort abort handle for the RPC watchdog, which lives *outside* the
    // `JoinSet`. On the normal path the watchdog oneshot drains it cleanly;
    // this is fired only if `drain` overruns `SHUTDOWN_DEADLINE`, because
    // dropping the timed-out `drain` future would otherwise merely *detach*
    // a wedged task (a dropped `JoinHandle` keeps running), not stop it.
    // `tasks.abort_all()` covers the `JoinSet` (reaped + logged per task
    // below); this covers the watchdog as a fire-and-forget abort — we do NOT
    // await it past the deadline, since `abort()` only lands at a poll point
    // and a truly non-yielding loop would re-hang the shutdown the timeout
    // escaped.
    let watchdog_abort = rpc_watchdog_handle
        .as_ref()
        .map(tokio::task::JoinHandle::abort_handle);
    // The warming-credit aggregator also lives outside `tasks`: cancelled
    // above, awaited in the drain, aborted if the drain overruns.
    let warming_creditor_abort = warming_creditor.abort_handle();

    let drain = async {
        while let Some(result) = tasks.join_next().await {
            log_join_result(result, "shutdown");
        }
        // Stop-and-await the aggregator so the runtime doesn't return while it
        // is still applying its tail, and so that a task that died earlier in
        // the run surfaces here as a join error rather than as credits that
        // silently stopped landing. `StopHandle::shutdown` cancels before it
        // joins (a no-op after the early cancel above), so the join cannot hang
        // on the sinks the client handler holds; a panic surfaces at `warn` and
        // a cancellation at `debug`, matching how every other drained task is
        // logged.
        log_join_result(
            warming_creditor.shutdown().await,
            "warming-creditor-shutdown",
        );
        // Await the RPC watchdog. We signalled it via oneshot above, so
        // a healthy run resolves cleanly here. A panic surfaces as a
        // warning; cancellation is silent (same as the aggregator).
        if let Some(handle) = rpc_watchdog_handle
            && let Err(err) = handle.await
            && !err.is_cancelled()
        {
            tracing::warn!(error = %err, "RPC watchdog task panicked during shutdown");
        }
    };
    if tokio::time::timeout(deadline, drain).await.is_ok() {
        tracing::info!("graceful shutdown complete");
    } else {
        tracing::warn!(
            ?deadline,
            out_of_joinset_aborts = usize::from(watchdog_abort.is_some()) + 1,
            "graceful shutdown timed out; aborting remaining tasks",
        );
        tasks.abort_all();
        // The RPC watchdog lives outside `tasks`; dropping the timed-out
        // `drain` only detached it, so abort explicitly. Unlike the
        // `JoinSet`, it is not reaped/awaited afterwards (see the rationale
        // where the abort handle is collected) — the count above is its
        // only per-shutdown record.
        if let Some(abort) = &watchdog_abort {
            abort.abort();
        }
        // Aborting the aggregator mid-drain discards the still-queued warming
        // credits. Conservative in the same direction as a `Full` drop — the
        // affected sources stay more negative than reality until the time refill
        // catches up — and the allowance is in-memory bookkeeping a restart
        // rebuilds anyway.
        tracing::warn!(
            event = "warming_creditor_aborted",
            "warming-credit aggregator aborted at shutdown deadline; \
             queued serve credits are lost"
        );
        warming_creditor_abort.abort();
        let reap = async {
            while let Some(result) = tasks.join_next().await {
                log_join_result(result, "abort");
            }
        };
        // An aborted task ends at its next await. One that is stuck in a system
        // call has none, so the wait has a limit.
        if tokio::time::timeout(deadline, reap).await.is_err() {
            tracing::error!("an aborted task does not end; leaving it behind");
        }
    }

    tracing::info!("node stopped");
    if let Some(cause) = store_failure.cause() {
        anyhow::bail!("{cause}");
    }
    match cache_shutdown_err {
        None => Ok(()),
        Some(err) => Err(anyhow::Error::from(err).context("cache shutdown failed")),
    }
}

/// Build an iroh `Endpoint` from `network` (the resolved `[network]` section),
/// bound to `network.bind_port` on both address families: `0.0.0.0:bind_port`
/// and `[::]:bind_port`. ALPNs are set by the `Router` when it spawns. The
/// bind addresses are included in the error message so a port collision
/// surfaces as a config-level diagnostic (matching `metrics::bind` and
/// `admin::bind`), rather than an opaque "endpoint bind failed".
///
/// The IPv6 bind replaces iroh's default `[::]:0` socket, so a dual-stack node
/// listens on one stable port per family and an operator can register an
/// `/ip6/<addr>/udp/<bind_port>/quic-v1` multiaddr. The two sockets do not
/// collide: netwatch sets `IPV6_V6ONLY` on every IPv6 socket. The IPv4 bind is
/// required. The IPv6 bind is not: a host without IPv6 (disabled by sysctl, or
/// a container without a v6 stack) or with `[::]:bind_port` taken still starts
/// on IPv4 only, and [`warn_if_no_ipv6_socket`] logs the degraded state.
///
/// Each of `network.external_addrs` (a forwarded or load-balancer address)
/// goes to iroh as a configured external address. iroh advertises it together
/// with the addresses it discovers and uses it in NAT traversal. When a pkarr publisher runs (the n0 default, or
/// `network.discovery.pkarr_url`), the record carries it too: resolution admits
/// only public addresses, so `node_publish_filter` keeps each one.
///
/// No transient pre-bind probe: it would introduce a TOCTOU window
/// between the probe and the real bind, and iroh's
/// `Endpoint::builder().bind_addr(...).bind()` owns its UDP socket
/// internally — there is nothing to hand off. Single-bind matches the
/// existing TCP listeners.
async fn build_endpoint(
    secret_key: &SecretKey,
    network: &ResolvedNetwork,
    transport_config: QuicTransportConfig,
) -> anyhow::Result<Endpoint> {
    let ResolvedNetwork {
        bind_port,
        relay_urls,
        external_addrs,
        discovery,
    } = network;
    let bind_port = *bind_port;
    let bind_v4 = SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, bind_port);
    let bind_v6 = SocketAddrV6::new(Ipv6Addr::UNSPECIFIED, bind_port, 0, 0);

    // Discovery provider selection (#818). Both branches start from
    // `presets::Minimal` (crypto provider only) and compose the lookup legs
    // explicitly, so the node's own pkarr publisher carries
    // `node_publish_filter` (relay URL plus public IPs) rather than iroh's
    // relay-only default (ADR 001 § Node Discovery). With no `network.discovery`
    // keys the legs are the n0-hosted pkarr publisher and DNS lookup that
    // `presets::N0` wires; with operator discovery configured they are exactly
    // the configured legs. Discovery and relay are independent legs: `Minimal`
    // sets NO relay mode, so the n0 relay default is restored here, and a custom
    // `network.relay_urls` map (if any) replaces it below.
    let mut builder = if discovery.is_empty() {
        Endpoint::builder(presets::Minimal)
            .address_lookup(PkarrPublisher::n0_dns().addr_filter(node_publish_filter()))
            .address_lookup(DnsAddressLookup::n0_dns())
    } else {
        add_discovery_lookups(Endpoint::builder(presets::Minimal), discovery)?
    };
    builder = builder.relay_mode(RelayMode::Default);

    builder = builder
        .secret_key(secret_key.clone())
        .transport_config(transport_config);
    for addr in external_addrs {
        builder = builder.external_addr(*addr);
    }

    // A configured `network.relay_urls` list swaps the n0 default relay map for
    // the operator's self-hosted relays (`RelayMode::Custom`). The relay leg is
    // independent of the discovery leg selected above: a custom relay map routes
    // connectivity through the operator's relays while NodeId→address discovery
    // uses whichever provider the base-preset branch wired (n0 pkarr/DNS, or the
    // operator's `network.discovery` providers). Multiple entries give
    // redundancy/failover.
    if !relay_urls.is_empty() {
        let relays = parse_relay_urls(relay_urls)?;
        builder = builder.relay_mode(RelayMode::Custom(RelayMap::from_iter(relays)));
    }

    let ep = builder
        .bind_addr(bind_v4)
        .map_err(|e| anyhow::anyhow!("invalid bind addr {bind_v4}: {e}"))?
        .bind_addr_with_opts(bind_v6, BindOpts::default().set_is_required(false))
        .map_err(|e| anyhow::anyhow!("invalid bind addr {bind_v6}: {e}"))?
        .bind()
        .await
        .map_err(|e| anyhow::anyhow!("endpoint bind {bind_v4} + {bind_v6} failed: {e}"))?;
    warn_if_no_ipv6_socket(&ep.bound_sockets(), bind_v6);
    // A relay sits on the NAT-traversal critical path, so bring-up reports
    // whether one connected. The check is advisory and runs in the background:
    // a transient relay outage during a rolling restart must not delay or
    // wedge startup, and iroh keeps retrying the relay on its own.
    tokio::spawn(report_home_relay(ep.home_relay_status(), HOME_RELAY_GRACE));
    Ok(ep)
}

/// How long after bind the node waits for a home relay connection before
/// [`report_home_relay`] warns.
const HOME_RELAY_GRACE: Duration = Duration::from_secs(15);

/// Wait up to `grace` for any home relay to connect, and warn with each
/// relay's last connection error when none does. Returns whether a relay
/// connected in time.
///
/// The status comes from iroh's relay client, so it reflects relay-protocol
/// health end to end: a fronting load balancer that accepts TCP while the
/// relay behind it is down reports as not connected. A relay that denies this
/// node's authentication is called out separately, since iroh's retries
/// present the same credentials and never recover from it. Relay URLs and
/// error chains are logged without credentials.
async fn report_home_relay(
    mut status: impl iroh::Watcher<Value = Vec<iroh::endpoint::RelayStatus>>,
    grace: Duration,
) -> bool {
    let deadline = tokio::time::sleep(grace);
    tokio::pin!(deadline);
    let mut relays = status.get();
    loop {
        if let Some(up) = relays.iter().find(|relay| relay.is_connected()) {
            tracing::info!(
                relay = %redact_userinfo(up.url().as_str()),
                "home relay connected"
            );
            return true;
        }
        tokio::select! {
            () = &mut deadline => break,
            next = status.updated() => match next {
                Ok(value) => relays = value,
                // The last endpoint handle is gone; nothing left to report on.
                Err(_) => return false,
            },
        }
    }
    warn_no_home_relay(&relays, grace);
    false
}

/// The warning half of [`report_home_relay`]: one line per home relay with
/// its last error, or one line when iroh has not selected a relay at all.
fn warn_no_home_relay(relays: &[iroh::endpoint::RelayStatus], grace: Duration) {
    if relays.is_empty() {
        tracing::warn!(
            ?grace,
            "no home relay selected after bring-up; relay-assisted connectivity is down \
             while iroh keeps retrying. Check network.relay_urls and outbound HTTPS"
        );
    }
    for relay in relays {
        let url = redact_userinfo(relay.url().as_str());
        if let Some(reason) = relay.auth_denied_reason() {
            tracing::warn!(
                relay = %url,
                reason = %sanitize_rpc_display(reason),
                "home relay denied this node's authentication; retries will not recover \
                 until the relay's access policy changes"
            );
        } else {
            tracing::warn!(
                relay = %url,
                ?grace,
                error = relay.last_error().map(|e| sanitize_error_sources(e)),
                "home relay not connected after bring-up; iroh keeps retrying in the \
                 background. Check the relay URL and that the relay is up"
            );
        }
    }
}

/// Log a warning when the endpoint holds no IPv6 socket. `build_endpoint`
/// binds `[::]:bind_port` as optional, so iroh drops a failed IPv6 bind with
/// only an info-level note. This warning tells the operator that the node is
/// IPv4-only and that an `/ip6/...` multiaddr does not reach it. Returns
/// whether an IPv6 socket is bound.
fn warn_if_no_ipv6_socket(bound: &[SocketAddr], bind_v6: SocketAddrV6) -> bool {
    let has_v6 = bound.iter().any(SocketAddr::is_ipv6);
    if !has_v6 {
        tracing::warn!(
            %bind_v6,
            "IPv6 bind failed; the node listens on IPv4 only — an /ip6/ multiaddr does not \
             reach it. Enable IPv6 on the host or free the port, or register /ip4/ \
             multiaddrs only"
        );
    }
    has_v6
}

/// Compose the operator-configured `network.discovery` address-lookup legs onto
/// `builder` (#818 scope 1) — the `node`-side half of the discovery-provider
/// seam: config resolution holds plain shape-validated Strings, and this is
/// where they become iroh providers.
///
/// - `pkarr_url` + `dns_origin` wire a `PkarrPublisher` (this node publishes its
///   signed address record, filtered by `node_publish_filter`) and a
///   `DnsAddressLookup` (it resolves peers via DNS TXT). The endpoint builder pulls this node's secret key and TLS config into
///   the publisher automatically, so we do not pass the key here.
/// - `peers` seed a `MemoryLookup` static address book.
///
/// The `pkarr_url` (parsed as `url::Url`) and peer `node_id` (parsed as
/// `iroh::PublicKey`) are re-parsed here with the exact parsers config
/// resolution used, so a failure on those legs is an internal invariant break.
/// A peer `relay_url` is parsed as the stricter `iroh::RelayUrl` here while
/// resolution only checked it as a generic `url::Url` (mirroring the top-level
/// `network.relay_urls` path, where bring-up's `RelayUrl` parse is the
/// authoritative relay-shape gate) — so that leg can legitimately fail here on a
/// relay-specific shape issue. Every failure is surfaced as a bring-up error
/// (never a panic), and any echoed URL is `redact_userinfo`'d, upholding the
/// same no-credentials-in-errors invariant as the relay path.
fn add_discovery_lookups(
    mut builder: iroh::endpoint::Builder,
    discovery: &ResolvedDiscovery,
) -> anyhow::Result<iroh::endpoint::Builder> {
    if let Some(pkarr) = &discovery.pkarr_url {
        let url = pkarr.parse::<url::Url>().map_err(|e| {
            anyhow::anyhow!(
                "invalid network.discovery.pkarr_url {:?}: {e}",
                redact_userinfo(pkarr)
            )
        })?;
        builder =
            builder.address_lookup(PkarrPublisher::builder(url).addr_filter(node_publish_filter()));
    }
    if let Some(origin) = &discovery.dns_origin {
        builder = builder.address_lookup(DnsAddressLookup::builder(origin.clone()));
    }
    if !discovery.peers.is_empty() {
        let mut infos = Vec::with_capacity(discovery.peers.len());
        for peer in &discovery.peers {
            let id = peer.node_id.parse::<PublicKey>().map_err(|e| {
                anyhow::anyhow!("invalid network.discovery peer id {}: {e}", peer.node_id)
            })?;
            let mut addr = EndpointAddr::new(id);
            if let Some(relay) = &peer.relay_url {
                let relay_url = relay.parse::<RelayUrl>().map_err(|e| {
                    anyhow::anyhow!(
                        "invalid relay_url {:?} for network.discovery peer {}: {e}",
                        redact_userinfo(relay),
                        peer.node_id
                    )
                })?;
                addr = addr.with_relay_url(relay_url);
            }
            for a in &peer.addrs {
                let sock = a.parse::<std::net::SocketAddr>().map_err(|e| {
                    anyhow::anyhow!(
                        "invalid addr {a:?} for network.discovery peer {}: {e}",
                        peer.node_id
                    )
                })?;
                addr = addr.with_ip_addr(sock);
            }
            infos.push(addr);
        }
        builder = builder.address_lookup(MemoryLookup::from_endpoint_info(infos));
    }
    Ok(builder)
}

/// Parse the configured relay URL strings into `RelayUrl`s, surfacing the
/// offending entry on a parse failure. The entry is `redact_userinfo`'d first:
/// a malformed URL can still carry `user:pass@` credentials, and this node
/// never lets relay userinfo reach the logs (same invariant
/// [`report_home_relay`] upholds).
fn parse_relay_urls(urls: &[String]) -> anyhow::Result<Vec<RelayUrl>> {
    urls.iter()
        .map(|u| {
            u.parse::<RelayUrl>().map_err(|e| {
                anyhow::anyhow!(
                    "invalid network.relay_urls entry {:?}: {e}",
                    redact_userinfo(u)
                )
            })
        })
        .collect()
}

/// Resolve the keystore password, then decrypt the keystore JSON via alloy's
/// KDF on a blocking thread.
///
/// Sources in precedence order: the `DECDN_KEYSTORE_PASSWORD` env var, then
/// `blockchain.keystore_password_file`, then an interactive prompt on a TTY.
/// Presence decides at each step (see [`eth_identity::read_password`]): a
/// variable that is set and a file that exists each supply their value, the
/// empty string included, so a headless host reaches one of the first two or
/// the startup fails. The list comes from
/// [`eth_identity::standard_sources`], the single builder every binary shares.
///
/// The governance chain id (`blockchain.chain_id`) is bound on the returned
/// signer; each payment chain's wallet provider binds its clone to that
/// chain's id.
async fn load_eth_signer(cfg: &ResolvedConfig) -> anyhow::Result<PrivateKeySigner> {
    use alloy::signers::Signer;

    let sources = eth_identity::standard_sources(
        cfg.blockchain.keystore_password_file.clone(),
        eth_identity::PasswordUse::Unlock,
    );
    let resolved = eth_identity::read_password(&sources, "eth keystore password")?;
    // Surface a configured-but-unused password source (a typo'd or shadowed
    // password file). The daemon has a `tracing` subscriber, so unlike the CLI
    // it logs rather than printing.
    for warning in resolved.warnings() {
        tracing::warn!(%warning, "keystore password source ignored");
    }
    let password = resolved.into_secret();

    let path = cfg.blockchain.eth_keystore.clone();
    // `spawn_blocking` because alloy's `decrypt_keystore` runs scrypt /
    // argon2 (synchronous, CPU-bound). Calling it on the runtime's worker
    // thread would stall every other task for the duration of the KDF.
    let signer = tokio::task::spawn_blocking(move || eth_identity::load_signer(&path, &password))
        .await
        .map_err(|e| anyhow::anyhow!("keystore decrypt task panicked: {e}"))??;
    // Bind the signer to the governance chain id, the chain id of the
    // `OperatorRegistry` EIP-712 domain (see the `stream_domain` build). Raw EIP-712
    // `sign_hash_sync` does not consult the bound chain id. Every wallet
    // provider rebinds its clone to its own chain's id
    // (`ProviderFactory::wallet`), so a payment-chain transaction is signed
    // for the payment chain.
    Ok(signer.with_chain_id(Some(cfg.blockchain.chain_id)))
}

/// Log a `JoinError` from a shutdown-drained task with a phase label.
fn log_join_result(result: Result<(), tokio::task::JoinError>, phase: &'static str) {
    if let Err(err) = result {
        if err.is_cancelled() {
            tracing::debug!(phase, "task cancelled during shutdown");
        } else {
            tracing::warn!(phase, error = %err, "task failed during shutdown");
        }
    }
}

/// Admission/eviction policy selection (ADR 040) plus the ADR 041 estimator
/// decoupling. One shared frequency estimator feeds both the engine's
/// hit-signal sink and whichever policy objects need it; the engine itself
/// owns no policy knowledge beyond the estimator handle. The ADR 041 `margin`
/// serve-economics policy also consumes the estimator's heat signal (as its
/// buy-ceiling `n_hat` input), independent of which cache eviction/admission
/// policy is selected — so a node running plain `lru`/`always` cache policy
/// with `margin` serve economics still needs the estimator built and wired
/// into the cache. Returns the selected eviction policy and the estimator
/// itself (`None` when no consumer requested one) — callers thread the latter
/// on to `Infra::frequency_estimator` for the ADR 041 buy-side gate.
fn wire_cache_policies(
    cache_cfg: &decdn_common::config::resolved::ResolvedCache,
    cache: &CacheEngine,
) -> (
    Arc<dyn decdn_cache::EvictionPolicy>,
    Option<Arc<dyn decdn_cache::FrequencyEstimator>>,
) {
    let want_estimator = cache_cfg.eviction_policy == "tinylfu"
        || cache_cfg.admission_policy == "tinylfu"
        || cache_cfg.serve_economics.policy == "margin";
    let estimator: Option<Arc<dyn decdn_cache::FrequencyEstimator>> = want_estimator.then(|| {
        Arc::new(decdn_cache::policy::tinylfu::TinyLfuEstimator::new(
            cache_cfg.tinylfu.sketch_bytes,
        )) as Arc<dyn decdn_cache::FrequencyEstimator>
    });
    if let Some(est) = &estimator {
        cache.set_frequency_estimator(est.clone());
    }
    if cache_cfg.admission_policy == "tinylfu"
        && let Some(est) = &estimator
    {
        cache.set_admission_policy(Arc::new(decdn_cache::policy::tinylfu::ProbationAdmission {
            freq: est.clone(),
            promotion_threshold: cache_cfg.tinylfu.promotion_threshold,
        }));
    }
    // promotion_threshold + probation_target_pct live entirely on the policy
    // object, not on the engine or the eviction driver's `EvictionParams`.
    let eviction_policy: Arc<dyn decdn_cache::EvictionPolicy> =
        match cache_cfg.eviction_policy.as_str() {
            "tinylfu" => match &estimator {
                Some(est) => Arc::new(decdn_cache::policy::tinylfu::TinyLfuEviction::new(
                    est.clone(),
                    cache_cfg.tinylfu.promotion_threshold,
                    cache_cfg.tinylfu.probation_target_pct,
                )),
                // Unreachable: `want_estimator` is true whenever eviction_policy
                // == "tinylfu", so `estimator` is always `Some` here.
                None => Arc::new(decdn_cache::policy::LruEviction),
            },
            _ => Arc::new(decdn_cache::policy::LruEviction),
        };

    // `tinylfu` admission only does useful work paired with `tinylfu` eviction:
    // promotion out of probation and the probation cap both live in
    // `TinyLfuEviction::plan`. With `lru` eviction the probation labels are set
    // but never promoted or capped, and the estimator pays a per-serve cost for
    // no effect. Warn rather than silently no-op (the resolver already rejects
    // typos; this valid-but-inert combination deserves a heads-up).
    if cache_cfg.admission_policy == "tinylfu" && cache_cfg.eviction_policy != "tinylfu" {
        tracing::warn!(
            admission_policy = %cache_cfg.admission_policy,
            eviction_policy = %cache_cfg.eviction_policy,
            "cache.admission_policy = \"tinylfu\" is inert unless cache.eviction_policy is \
             also \"tinylfu\": probation admission relies on the tinylfu eviction policy to \
             promote and cap probation members; under lru eviction the labels do nothing and \
             the frequency estimator runs for no effect",
        );
    }

    (eviction_policy, estimator)
}

/// One resolved origin entry and the backend built for it. The config reload
/// keeps the running list of these, so an entry equal to a running one
/// reuses its backend.
#[derive(Debug, Clone)]
pub(crate) struct BuiltOrigin {
    /// The resolved entry: backend config and namespaces.
    pub(crate) entry: ResolvedOriginEntry,
    /// The backend built from `entry.backend`.
    pub(crate) backend: Arc<dyn Origin>,
}

impl BuiltOrigin {
    /// The engine's form of this entry: the backend and its namespaces as
    /// big-endian 32-byte ids.
    pub(crate) fn root(&self) -> OriginRoot {
        OriginRoot {
            origin: Arc::clone(&self.backend),
            namespaces: self
                .entry
                .namespaces
                .iter()
                .map(alloy::primitives::U256::to_be_bytes::<32>)
                .collect(),
        }
    }
}

/// Build the backend of one resolved origin (HTTP, filesystem or S3; #437,
/// #284). HTTP requests carry `user_agent`.
///
/// HTTP and S3 origins capture the runtime they are built on and run every
/// request send there, so their pooled connections outlive the pull-leg
/// runtimes that call them. Callers run this on the node's main runtime.
pub(crate) async fn build_origin(
    resolved: &ResolvedOrigin,
    user_agent: &str,
) -> anyhow::Result<Arc<dyn Origin>> {
    Ok(match resolved {
        ResolvedOrigin::Http { url } => Arc::new(
            HttpOrigin::new_with_user_agent(url.clone(), user_agent)
                .context("failed to build HTTP origin client")?,
        ),
        ResolvedOrigin::Fs { path } => Arc::new(
            FilesystemOrigin::new(path.clone())
                .await
                .context("failed to open filesystem origin")?,
        ),
        // S3-compatible origin (#437). Conversion from the resolved-config
        // form to the cache-crate's runtime form happens here because
        // `decdn-cache` deliberately doesn't depend on `decdn-common` (#578);
        // `node` is the crate that sees both.
        ResolvedOrigin::S3(s3_cfg) => Arc::new(
            S3Origin::new(&s3_origin_config_from_resolved(s3_cfg))
                .await
                .context("failed to construct S3 origin client")?,
        ),
    })
}

/// Build the backend of every `[cache.origins]` entry, in order. The
/// singular `[cache.origin]` TOML form is collapsed by the resolver into a
/// single-element vec, so this sees one canonical representation. An empty
/// vec means no origin is configured; the engine then serves only
/// already-cached content.
///
/// Init failure is fail-fast: if origin #i can't be constructed (bad
/// path, S3 auth failure, etc.) the node refuses to start and the
/// context chain identifies which entry. Skip-and-warn would let a
/// misconfigured fallback rot silently until the primary fails — the
/// opposite of operator intent.
async fn build_origins(cfg: &ResolvedConfig) -> anyhow::Result<Vec<BuiltOrigin>> {
    let mut built = Vec::with_capacity(cfg.cache.origins.len());
    for (idx, entry) in cfg.cache.origins.iter().enumerate() {
        let backend = build_origin(&entry.backend, &cfg.cache.user_agent)
            .await
            .with_context(|| format!("cache.origins[{idx}]"))?;
        built.push(BuiltOrigin {
            entry: entry.clone(),
            backend,
        });
    }
    Ok(built)
}

/// The settings of the node-to-node pull, from resolved config and the ADR 041
/// objects the node's other components share.
fn node_origin_config(
    cfg: &ResolvedConfig,
    serve_economics: Arc<dyn crate::serve_economics::ServeEconomicsPolicy>,
    operator_shares: crate::fee_shares::OperatorShares,
    frequency_estimator: Option<Arc<dyn decdn_cache::FrequencyEstimator>>,
    warming: Arc<crate::warming_allowance::WarmingAllowance>,
) -> crate::node_origin::NodeOriginConfig {
    crate::node_origin::NodeOriginConfig {
        open_fanout: cfg.cache.node_pull_open_fanout,
        pull_timeout: Duration::from_secs(cfg.cache.node_pull_timeout_sec),
        stall_window: Duration::from_secs(cfg.cache.node_pull_stall_window_sec),
        min_throughput_bps: cfg.cache.node_pull_min_throughput_bps,
        max_blob_size_bytes: cfg
            .cache
            .max_blob_size_mb
            .saturating_mul(decdn_protocol::MB_BYTES),
        max_rate_per_mb: cfg.cache.max_rate_per_mb,
        // An upstream re-reads a live pool at this cadence, so a top-up shows
        // there within it.
        upstream_pool_refresh: crate::pool_view::POOL_REFRESH_INTERVAL,
        lookup: crate::dht::LookupConfig::default(),
        // ADR 041 buy-side profitability gate + its inputs: the policy object
        // itself, the live operator fee-share cell, the shared ADR 040
        // frequency estimator (when built), and this node's configured sell rate
        // `P_sell` (`payment.rate_per_mb`).
        serve_economics,
        operator_shares,
        frequency_estimator,
        sell_rate_base: cfg.payment.rate_per_mb,
        warming,
    }
}

/// Construct the cache engine from resolved config, with the backend of
/// every `[cache.origins]` entry built by [`build_origins`].
#[cfg(test)]
async fn build_cache(
    cfg: &ResolvedConfig,
    node_metrics: Arc<metrics::Metrics>,
) -> anyhow::Result<CacheEngine> {
    let origins = build_origins(cfg).await?;
    open_cache(cfg, node_metrics, &origins).await
}

/// Open the cache engine from resolved config over `origins`, each root
/// serving the namespaces its entry lists, keyed as big-endian 32-byte ids.
///
/// `node_metrics` provides the shared `Arc<CacheMetrics>` that the
/// engine bumps on origin reads and retry exhaustions (#285).
async fn open_cache(
    cfg: &ResolvedConfig,
    node_metrics: Arc<metrics::Metrics>,
    origins: &[BuiltOrigin],
) -> anyhow::Result<CacheEngine> {
    let engine = CacheEngine::open_full(
        &cfg.cache.cache_dir,
        origins.iter().map(BuiltOrigin::root).collect(),
        cfg.cache.max_blob_size_mb,
        cfg.cache.pinned_hashes.clone(),
        cfg.cache.origin_retry,
        cfg.cache.circuit_breaker,
        Some(node_metrics.cache_metrics()),
        std::time::Duration::from_secs(cfg.cache.gc_interval_sec),
    )
    .await
    .context("failed to open cache engine")?;
    // The read budget and the probe policy are restart-required, so the
    // settings below apply once here. One origin read on the range-pull path (an outboard fetch or one data
    // window) gets the streaming stage's throughput floor: the stall window as a
    // head start, plus the read size at the minimum throughput. The budget
    // scales with the read, so it never caps the blob size, and a stuck origin
    // ends the fill rather than parking it until the client gives up (ADR 037).
    engine.set_origin_read_budget(
        std::time::Duration::from_secs(cfg.cache.node_pull_stall_window_sec),
        cfg.cache.node_pull_min_throughput_bps,
    );
    // Live-origin probe memo (#1130 pt3) — restart-configured once.
    engine.set_origin_probe_config(decdn_cache::origin_probe::OriginProbePolicy {
        positive_ttl: std::time::Duration::from_secs(cfg.cache.origin_probe_ttl_sec),
        negative_ttl: std::time::Duration::from_secs(cfg.cache.origin_probe_negative_ttl_sec),
        fault_ttl: std::time::Duration::from_secs(cfg.cache.origin_probe_fault_ttl_sec),
        timeout: std::time::Duration::from_millis(cfg.cache.origin_probe_timeout_ms),
        capacity: usize::try_from(cfg.cache.origin_probe_memo_capacity).unwrap_or(usize::MAX),
    });
    Ok(engine)
}

/// Translate the `decdn-common` resolved-config S3 form into the
/// `decdn-cache` runtime form. The two types carry the same data —
/// they exist as separate types only because `decdn-cache` deliberately
/// doesn't pull `decdn-common` (the dep direction is `common -> cache`).
///
/// Credential redaction (`SecretString::expose`) happens here, at the
/// crate boundary: the SDK call site gets plain `String`s, and the
/// `Debug`-redacted wrapper stays inside the config layer where it
/// guards against incidental log leaks.
fn s3_origin_config_from_resolved(cfg: &decdn_common::config::ResolvedS3Config) -> S3OriginConfig {
    let credentials = cfg.credentials.as_ref().map(|c| match c {
        ResolvedS3Credentials::Static {
            access_key_id,
            secret_access_key,
            session_token,
        } => S3Credentials::Static {
            access_key_id: access_key_id.expose().to_string(),
            secret_access_key: secret_access_key.expose().to_string(),
            session_token: session_token.as_ref().map(|t| t.expose().to_string()),
        },
        ResolvedS3Credentials::DefaultChain { profile } => S3Credentials::DefaultChain {
            profile: profile.clone(),
        },
    });
    S3OriginConfig {
        bucket: cfg.bucket.clone(),
        region: cfg.region.clone(),
        endpoint_url: cfg.endpoint_url.clone(),
        path_style: cfg.path_style,
        prefix: cfg.prefix.clone(),
        credentials,
    }
}

/// Stable comma-separated label for the resolved-origin chain, used
/// in startup logs so operators can grep for `origin_kinds=http,s3`
/// without parsing the structured fields back out. Returns `"none"`
/// when the chain is empty (rather than emitting an empty string) so
/// the field is always present and machine-parseable.
fn origin_kinds_label(origins: &[ResolvedOriginEntry]) -> String {
    if origins.is_empty() {
        return "none".to_string();
    }
    origins
        .iter()
        .map(|o| match &o.backend {
            ResolvedOrigin::Http { .. } => "http",
            ResolvedOrigin::Fs { .. } => "fs",
            ResolvedOrigin::S3(_) => "s3",
        })
        .collect::<Vec<_>>()
        .join(",")
}

/// What triggered shutdown: an OS signal, an admin RPC call, or a dead store.
/// Returned by [`ShutdownStreams::recv`] or synthesised by the other arms of
/// [`wait_for_shutdown`] so the "shutdown signal received" log line records the
/// cause (SIGINT, SIGTERM, admin drain, or store failure) — operators grep that
/// field for post-incident analysis. `Sigterm` is unreachable on non-unix targets.
#[derive(Debug, Clone, Copy)]
enum ShutdownSignal {
    Sigint,
    #[cfg(unix)]
    Sigterm,
    /// Graceful shutdown requested via `admin_v1_drain` (issue #244).
    AdminDrain,
    /// A store is dead ([`StoreFailure`]).
    StoreFailed,
}

impl std::fmt::Display for ShutdownSignal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Sigint => f.write_str("SIGINT"),
            #[cfg(unix)]
            Self::Sigterm => f.write_str("SIGTERM"),
            Self::AdminDrain => f.write_str("admin-drain"),
            Self::StoreFailed => f.write_str("store-failed"),
        }
    }
}

/// Whether the admin server's stop signal fires before or after
/// `router.shutdown()` for this drain (issue #604). `Early` is the
/// SIGTERM-equivalent default; `AfterRouter` opts in to keeping the
/// admin port alive so `decdn node drain --wait` can poll
/// `admin_v1_health.in_flight_streams` until it reaches 0.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AdminStopOrder {
    Early,
    AfterRouter,
}

/// Decide the admin shutdown ordering for a drain.
///
/// `AfterRouter` is selected **only** when the drain originated from
/// the admin RPC (`AdminDrain`) *and* the in-flight RPC asked for
/// `wait_admin: true`. Signal-driven shutdowns (SIGINT/SIGTERM)
/// always pick `Early` — even if an `admin_v1_drain { wait_admin:
/// true }` call was in-flight when the signal landed, the operator's
/// stated intent wins. This prevents a "sticky `wait_admin`" race
/// where an RPC stored the flag, SIGTERM won the select, and the
/// runtime would otherwise take the `AfterRouter` path against the
/// operator's signal (issue #604 review).
fn admin_stop_order(signal: ShutdownSignal, drain_trigger: &admin::DrainTrigger) -> AdminStopOrder {
    if matches!(signal, ShutdownSignal::AdminDrain) && drain_trigger.wait_admin() {
        AdminStopOrder::AfterRouter
    } else {
        AdminStopOrder::Early
    }
}

/// Persistent SIGHUP stream, installed once at startup. The
/// `Signal` instance lives on `self` for the lifetime of the runtime
/// so successive SIGHUPs delivered while a reload is in progress are
/// queued by tokio (kernel-coalesced) rather than dropped. Re-creating
/// the `Signal` per iteration of the select loop would race signal
/// delivery — that's the bug this struct exists to prevent.
///
/// On non-Unix targets `recv` returns a `pending` future since SIGHUP
/// doesn't exist there.
struct HupStream {
    #[cfg(unix)]
    hup: Option<tokio::signal::unix::Signal>,
}

impl HupStream {
    fn install() -> Self {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{SignalKind, signal};
            let hup = match signal(SignalKind::hangup()) {
                Ok(s) => Some(s),
                Err(err) => {
                    tracing::warn!(error = %err, "failed to install SIGHUP handler; hot-reload disabled");
                    None
                }
            };
            Self { hup }
        }
        #[cfg(not(unix))]
        {
            Self {}
        }
    }

    /// Wait for the next SIGHUP on the persistent stream. If
    /// installation failed (`None`) or the platform isn't Unix, this
    /// future never resolves.
    ///
    /// `Signal::recv` resolves to `Option<()>`. `None` indicates the
    /// underlying stream has been closed (the driver dropped, signal
    /// handler torn down) — once that happens the future would resolve
    /// *immediately, forever*, and the runtime select-loop would
    /// hot-spin. Park on `pending` in that branch instead so hot-reload
    /// is silently disabled rather than turning into a spin-loop.
    async fn recv(&mut self) {
        #[cfg(unix)]
        {
            // Three cases:
            //   1. install succeeded + stream yielded a real signal →
            //      return so the caller runs the reload arm.
            //   2. install succeeded but the stream is now closed →
            //      `recv()` returns `None`, which would otherwise
            //      resolve *immediately, forever* and hot-spin the
            //      runtime's select. Take ownership, log once, and park
            //      on `pending` for the rest of the process.
            //   3. install failed at startup (`self.hup` is `None`) →
            //      already logged a warning at install time; just park
            //      on `pending`.
            if let Some(stream) = self.hup.as_mut() {
                if stream.recv().await.is_some() {
                    return;
                }
                self.hup = None;
                tracing::warn!("SIGHUP stream closed; hot-reload disabled for this process");
            }
            std::future::pending::<()>().await;
        }
        #[cfg(not(unix))]
        {
            std::future::pending::<()>().await
        }
    }
}

/// Persistent SIGINT/SIGTERM streams. Installed once at startup so
/// rapid-fire shutdown signals (e.g. operator pressing Ctrl-C twice)
/// are coalesced by the kernel rather than potentially lost between
/// re-registrations of `Signal`.
struct ShutdownStreams {
    /// `tokio::signal::ctrl_c` is itself a one-shot future that
    /// re-registers internally — but `tokio::signal::unix::signal`
    /// (used for SIGTERM) is not. We park `ctrl_c()` inside `recv`
    /// directly and rely on tokio's own implementation for SIGINT.
    #[cfg(unix)]
    term: Option<tokio::signal::unix::Signal>,
}

impl ShutdownStreams {
    fn install() -> Self {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{SignalKind, signal};
            let term = match signal(SignalKind::terminate()) {
                Ok(s) => Some(s),
                Err(err) => {
                    tracing::warn!(
                        error = %err,
                        "failed to install SIGTERM handler; falling back to SIGINT only",
                    );
                    None
                }
            };
            Self { term }
        }
        #[cfg(not(unix))]
        {
            Self {}
        }
    }

    /// Wait for the next SIGINT or (on Unix) SIGTERM and report which
    /// one fired. The persistent SIGTERM stream lives on `self`, so
    /// successive calls observe successive signals — there's no
    /// race window between iterations of the runtime's select loop.
    ///
    /// `Signal::recv` resolves to `Option<()>`. A `None` from the
    /// SIGTERM arm would otherwise resolve immediately forever and
    /// short-circuit the select to a spurious shutdown; demote that
    /// branch to a `pending` future so we wait for a real SIGINT
    /// instead. (`tokio::signal::ctrl_c` re-registers internally and
    /// is safe to await directly.)
    async fn recv(&mut self) -> ShutdownSignal {
        #[cfg(unix)]
        {
            if let Some(term) = self.term.as_mut() {
                let race = tokio::select! {
                    _ = tokio::signal::ctrl_c() => Some(ShutdownSignal::Sigint),
                    res = term.recv() => res.map(|()| ShutdownSignal::Sigterm),
                };
                if let Some(sig) = race {
                    return sig;
                }
                // SIGTERM arm closed (`None`). Drop the stream so we
                // don't keep racing a future that resolves immediately
                // forever, then wait for a real SIGINT.
                tracing::warn!("SIGTERM stream closed; falling back to SIGINT only");
                self.term = None;
            }
            let _ = tokio::signal::ctrl_c().await;
            ShutdownSignal::Sigint
        }
        #[cfg(not(unix))]
        {
            let _ = tokio::signal::ctrl_c().await;
            ShutdownSignal::Sigint
        }
    }
}

/// Classification of an RPC preflight/watchdog probe (#1106/#1108). A
/// rate-limited (`429`) or server-side (`5xx`) response — and any
/// timeout/connection error — is [`Transient`](RpcProbe::Transient): the startup
/// preflight retries it with backoff rather than aborting the process, so a
/// commodity endpoint that throttles the startup burst does not crash-loop the
/// node. Any other non-2xx (a `4xx` such as a bad path/auth) is
/// [`Fatal`](RpcProbe::Fatal) — retrying will not help.
enum RpcProbe {
    Healthy,
    Transient(String),
    Fatal(String),
}

/// The redemption floors of a pool on payment chain `chain_id`: the node-wide
/// threshold and the chain's idle floor. Every accepted pool's chain is
/// configured, so the default idle floor only stands in for a chain config
/// resolution never produces.
fn redeem_floors(cfg: &ResolvedConfig, chain_id: u64) -> crate::payment_settlement::RedeemFloors {
    let idle = cfg
        .blockchain
        .payment_chains
        .iter()
        .find(|chain| chain.chain_id == chain_id)
        .map_or(
            decdn_common::config::DEFAULT_REDEEM_IDLE_FLOOR_MICRO_USDC,
            |chain| chain.redeem_idle_floor_micro_usdc,
        );
    crate::payment_settlement::RedeemFloors::new(
        U256::from(cfg.blockchain.redeem_threshold_micro_usdc),
        U256::from(idle),
    )
}

/// Every accepted payment pool, in configuration order, with providers on its
/// payment chain. One [`ProviderFactory`] serves every pool of one chain.
///
/// # Errors
///
/// No pool is configured, a pool is the zero address, or a payment chain's
/// `rpc_url` does not parse. The URL is not echoed on a parse failure: it can
/// embed a provider API key.
fn accepted_pools(
    cfg: &ResolvedConfig,
    node_metrics: &Arc<metrics::Metrics>,
) -> anyhow::Result<Vec<(crate::pool_store::Deployment, ProviderFactory)>> {
    let mut pools = Vec::new();
    for chain in &cfg.blockchain.payment_chains {
        let url: HttpUrl = chain.rpc_url.parse().with_context(|| {
            format!(
                "blockchain.payment_chains rpc_url of chain {} is not a valid URL (value \
                 redacted; check the config)",
                chain.chain_id
            )
        })?;
        let providers = ProviderFactory::new(url, chain.chain_id, Arc::clone(node_metrics));
        for &payment_pool in &chain.payment_pools {
            anyhow::ensure!(
                !payment_pool.is_zero(),
                "blockchain.payment_chains names the zero address as a payment pool on chain {}",
                chain.chain_id
            );
            pools.push((
                crate::pool_store::Deployment {
                    chain_id: chain.chain_id,
                    payment_pool,
                },
                providers.clone(),
            ));
        }
    }
    anyhow::ensure!(
        !pools.is_empty(),
        "blockchain.payment_chains names no payment pool"
    );
    Ok(pools)
}

/// Run the eviction `driver`, and report the cache store dead when that is what
/// ends it.
async fn report_dead_cache(
    driver: impl Future<Output = decdn_cache::CacheResult<()>>,
    store_failure: StoreFailure,
) {
    if let Err(err) = driver.await {
        store_failure.report("cache store", &err.display_chain());
    }
}

/// Wait for `close`, the shutdown of the cache store, and return its error.
/// Intentionally *not* gated by `deadline` while the stores work: a slow flush is
/// preferable to a lost write. Once a store is dead the deadline applies.
async fn close_cache(
    store_failure: &StoreFailure,
    deadline: Duration,
    close: impl Future<Output = decdn_cache::CacheResult<()>>,
) -> Option<decdn_cache::CacheError> {
    let err = store_failure
        .bound("cache store shutdown", deadline, close)
        .await?
        .err()?;
    tracing::error!(error = %err.display_chain(), "cache shutdown failed; store state may be inconsistent");
    Some(err)
}

/// Flush the lane stores every `interval`. A failed flush keeps its lanes for
/// the next one and never blocks delivery. A flush that fails in the storage
/// ends the timer and reports the lane store dead: its database refuses every
/// later write, and each voucher the node accepts then is in memory alone.
async fn flush_lanes(
    stores: Vec<Arc<dyn PoolStateStore>>,
    interval: Duration,
    metrics: Arc<metrics::Metrics>,
    store_failure: StoreFailure,
) {
    let mut ticker = tokio::time::interval(interval);
    ticker.tick().await; // skip the immediate first tick
    loop {
        ticker.tick().await;
        let stores = stores.clone();
        match tokio::task::spawn_blocking(move || flush_all(&stores)).await {
            Ok(Ok(())) => {}
            Ok(Err(err)) if err.is_storage_fault() => {
                metrics.lane_flush_failure();
                store_failure.report("lane store", &err);
                return;
            }
            Ok(Err(err)) => {
                metrics.lane_flush_failure();
                tracing::warn!(error = %err, "lane store background flush failed; retrying next tick");
            }
            Err(join_err) => {
                metrics.lane_flush_failure();
                tracing::error!(%join_err, "lane store flush panicked; retrying next tick");
            }
        }
    }
}

/// Flush every pool's lane store, each attempted even after one fails. The
/// first error is returned, but a storage fault goes before any other.
fn flush_all(stores: &[Arc<dyn PoolStateStore>]) -> Result<(), decdn_incentive::StoreError> {
    let mut kept: Option<decdn_incentive::StoreError> = None;
    for store in stores {
        if let Err(err) = store.flush()
            && kept
                .as_ref()
                .is_none_or(|kept| err.is_storage_fault() && !kept.is_storage_fault())
        {
            kept = Some(err);
        }
    }
    kept.map_or(Ok(()), Err)
}

/// Retry budget for [`check_deployment_preflight`]'s chain reads. Its own
/// [`BootRetry`] budget, independent of the shared boot deadline the chain
/// bootstraps below share: the RPC endpoint has just passed
/// [`check_rpc_reachability`], so a transient hiccup clears fast, and a real
/// outage should not hold the lane store hostage for long.
const DEPLOYMENT_PREFLIGHT_BUDGET: Duration = Duration::from_mins(1);

/// Verify a configured `PaymentPool` deployment against the live chain: the
/// RPC's `eth_chainId` must equal the payment chain's `chain_id`, the
/// configured address must have code, and that code must answer
/// `PaymentPool.operatorBps()` and `PaymentPool.sweepDomain()` — a
/// code-presence check alone would pass a sibling contract pasted from a
/// deploy manifest (`OperatorRegistry`, `FeeRouter`, `CctpSweepReceiver`, the USDC
/// token), and that is the likeliest wrong-address typo. The two views are the
/// probe because only a `PaymentPool` declares them. The
/// `deployment_preflight_guard` e2e boots against every contract in the deploy
/// manifest to catch a collision. Runs BEFORE the lane store opens, so a typo
/// aborts bring-up before any row is written under a deployment that does not
/// exist. The reads retry transient RPC errors on `retry`; the mismatch
/// verdicts are deterministic and fail at once, and a non-`PaymentPool` target
/// surfaces from the probe as a permanent contract error, not a retry spin.
async fn check_deployment_preflight<P: Provider + Clone>(
    provider: P,
    deployment: crate::pool_store::Deployment,
    retry: &BootRetry,
) -> anyhow::Result<()> {
    let (rpc_chain_id, code_len) = retry
        .run(
            "deployment preflight (eth_chainId + PaymentPool code)",
            || {
                let provider = provider.clone();
                async move {
                    let chain_id = provider.get_chain_id().await.context("eth_chainId")?;
                    let code = provider
                        .get_code_at(deployment.payment_pool)
                        .await
                        .context("eth_getCode(payment_pool)")?;
                    Ok((chain_id, code.len()))
                }
            },
        )
        .await?;
    anyhow::ensure!(
        rpc_chain_id == deployment.chain_id,
        "payment pool {}: blockchain.payment_chains entry chain_id is {} but its rpc_url \
         serves chain {rpc_chain_id} — fix the payment chain's chain_id or rpc_url",
        deployment.pool_account(),
        deployment.chain_id,
    );
    anyhow::ensure!(
        code_len > 0,
        "payment pool {} has no code on chain {rpc_chain_id} — fix \
         blockchain.payment_chains payment_pools",
        deployment.payment_pool,
    );
    // Contract-identity probe: `operatorBps()` and `sweepDomain()` are cheap
    // views every `PaymentPool` answers and no sibling contract declares. A
    // contract without them reverts (or, with no code path at all, returns no
    // data), and either answer is a permanent contract error that aborts at
    // once.
    let contract =
        decdn_incentive::payment_pool::PaymentPool::new(deployment.payment_pool, provider);
    retry
        .run(
            "deployment preflight (PaymentPool.operatorBps() + sweepDomain())",
            || async {
                let not_a_pool = || {
                    format!(
                        "payment pool {} does not answer PaymentPool.operatorBps() and \
                         sweepDomain() on chain {rpc_chain_id}; the address hosts some other \
                         contract — fix blockchain.payment_chains payment_pools",
                        deployment.payment_pool,
                    )
                };
                contract
                    .operatorBps()
                    .call()
                    .await
                    .with_context(not_a_pool)?;
                contract.sweepDomain().call().await.with_context(not_a_pool)
            },
        )
        .await?;
    Ok(())
}

/// Number of preflight attempts before a persistent transient failure is treated
/// as fatal (a real outage still aborts bring-up). Backoff caps at 8s, so the
/// worst-case wait is bounded (~5×5s request timeouts + 1+2+4+8s backoff).
const RPC_PREFLIGHT_MAX_ATTEMPTS: u32 = 5;

/// Verify that the JSON-RPC endpoint is reachable by sending a lightweight
/// `net_version` request with a short timeout, retrying a transient (429/5xx/
/// timeout) response with bounded backoff (#1108) — a rate-limited endpoint must
/// not crash-loop the node at startup. A fatal (other 4xx) response, or an
/// exhausted retry budget, aborts bring-up so operators still catch typos and
/// dead endpoints before the node binds ports and starts serving.
async fn check_rpc_reachability(rpc_url: &str) -> anyhow::Result<()> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .context("failed to build HTTP client for RPC check")?;
    preflight_retry(&client, rpc_url, Duration::from_secs(1)).await
}

/// Retry loop behind [`check_rpc_reachability`], split out so the retry/classify
/// policy is testable with a small `initial_backoff` (the production caller
/// passes 1s). Retries a [`RpcProbe::Transient`] with doubling backoff (capped at
/// 8s) up to [`RPC_PREFLIGHT_MAX_ATTEMPTS`]; a [`RpcProbe::Fatal`] bails at once.
async fn preflight_retry(
    client: &reqwest::Client,
    rpc_url: &str,
    initial_backoff: Duration,
) -> anyhow::Result<()> {
    let mut backoff = initial_backoff;
    for attempt in 1..=RPC_PREFLIGHT_MAX_ATTEMPTS {
        match probe_rpc_classified(client, rpc_url).await {
            RpcProbe::Healthy => {
                tracing::info!("RPC endpoint reachable");
                return Ok(());
            }
            RpcProbe::Fatal(msg) => anyhow::bail!("blockchain.rpc_url {msg}"),
            RpcProbe::Transient(msg) if attempt == RPC_PREFLIGHT_MAX_ATTEMPTS => {
                anyhow::bail!(
                    "blockchain.rpc_url {msg}; still failing after {RPC_PREFLIGHT_MAX_ATTEMPTS} attempts"
                );
            }
            RpcProbe::Transient(msg) => {
                tracing::warn!(
                    attempt,
                    backoff_secs = backoff.as_secs(),
                    "RPC preflight transient failure ({msg}); retrying after backoff"
                );
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_secs(8));
            }
        }
    }
    // The loop returns or bails on every path; this is unreachable but keeps the
    // signature total without an `unwrap`/`unreachable!` (anti-panic policy).
    anyhow::bail!("blockchain.rpc_url preflight exhausted retries")
}

/// Issue a single `net_version` JSON-RPC probe and classify the outcome (see
/// [`RpcProbe`]). Shared by the startup preflight and the watchdog so their
/// health verdict can never diverge.
async fn probe_rpc_classified(client: &reqwest::Client, rpc_url: &str) -> RpcProbe {
    let body = serde_json::json!({
        "jsonrpc": "2.0",
        "method": "net_version",
        "params": [],
        "id": 1
    });

    let resp = match client.post(rpc_url).json(&body).send().await {
        Ok(resp) => resp,
        // A timeout or connection error is transient — the endpoint may be
        // momentarily overloaded (the #1108 startup-burst 429 arrives here as a
        // reset on some gateways) rather than misconfigured.
        Err(err) => {
            return RpcProbe::Transient(format!(
                "is not reachable (timeout or connection error): {}",
                sanitize_error_sources(&err)
            ));
        }
    };

    let status = resp.status();
    if status.is_success() {
        RpcProbe::Healthy
    } else if status.as_u16() == 429 || status.is_server_error() {
        RpcProbe::Transient(format!(
            "returned status {status} (rate-limited or server error)"
        ))
    } else {
        RpcProbe::Fatal(format!(
            "returned unexpected status {status}; verify the endpoint is a valid JSON-RPC server"
        ))
    }
}

/// Issue a single `net_version` JSON-RPC probe against `rpc_url`. Returns
/// `Ok(())` on a healthy (2xx) response, an error otherwise — a thin adapter over
/// [`probe_rpc_classified`] preserving the watchdog's original pass/fail
/// semantics (it treats any non-2xx as unhealthy for the gauge, transient or not).
pub(crate) async fn probe_rpc(client: &reqwest::Client, rpc_url: &str) -> anyhow::Result<()> {
    match probe_rpc_classified(client, rpc_url).await {
        RpcProbe::Healthy => Ok(()),
        RpcProbe::Transient(msg) | RpcProbe::Fatal(msg) => {
            anyhow::bail!("blockchain.rpc_url {msg}")
        }
    }
}

/// Spawn the RPC connectivity watchdog. On each tick of `interval`, calls
/// [`probe_rpc`] and updates `metrics.rpc_healthy(...)`. Logs a `warn`
/// when health transitions down and an `info` when it transitions back
/// up; steady-state ticks are silent. Stops when `shutdown` resolves.
///
/// The caller is responsible for seeding the gauge before this is
/// spawned — `run()` does so right after the successful
/// `check_rpc_reachability` startup probe. The watchdog only writes the
/// gauge on tick boundaries. The previous-state tracking starts
/// assuming the endpoint is healthy for the same reason, which prevents
/// a spurious "recovered" log on the first tick.
fn spawn_rpc_watchdog(
    client: reqwest::Client,
    rpc_url: String,
    interval: Duration,
    metrics: Arc<metrics::Metrics>,
    mut shutdown: oneshot::Receiver<()>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        // Caller seeded the gauge from the startup probe; see fn docs.
        let mut prev_healthy = true;
        loop {
            tokio::select! {
                biased;
                _ = &mut shutdown => {
                    tracing::debug!("RPC watchdog shutdown signal received");
                    return;
                }
                () = tokio::time::sleep(interval) => {}
            }

            let now_healthy = match probe_rpc(&client, &rpc_url).await {
                Ok(()) => {
                    if !prev_healthy {
                        // Deliberately omit the URL: the node configures one
                        // RPC endpoint, and it may carry basic-auth credentials
                        // in the userinfo component.
                        tracing::info!("RPC endpoint healthy");
                    }
                    true
                }
                Err(err) => {
                    if prev_healthy {
                        // `probe_rpc_classified` already strips the URL from the
                        // transport error before `probe_rpc` wraps it. Strip again
                        // here as a backstop: an `rpc_url` can hold an API key in
                        // its path or query, not only in userinfo.
                        tracing::warn!(error = %sanitize_err_chain(&err), "RPC endpoint unhealthy");
                    }
                    false
                }
            };
            metrics.rpc_healthy(now_healthy);
            prev_healthy = now_healthy;
        }
    })
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]
mod tests;
