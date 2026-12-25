//! OpenMetrics/Prometheus metrics and a minimal `/metrics` HTTP server.
//!
//! Metrics live in an [`iroh_metrics::Registry`] so we can surface both our
//! `decdn_*` counters and iroh's own transport metrics through a single
//! endpoint. Output is `OpenMetrics` text, which Prometheus scrapers accept.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, MutexGuard, RwLock};
use std::time::{Duration, Instant};

use alloy::primitives::U256;
use bytes::Bytes;
use decdn_cache::CacheMetrics;
use decdn_incentive::{Deployment, PoolOpenFailureReason};
use decdn_protocol::Region;
use http_body_util::Full;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::{TokioIo, TokioTimer};
use iroh::Endpoint;
use iroh::metrics::EndpointMetrics;
use iroh_metrics::{
    Counter, EncodeLabelSet, EncodeLabelValue, Family, Gauge, Histogram, MetricsGroup,
    MetricsSource, Registry,
};
use serde::{Deserialize, Serialize};
use tokio::net::TcpListener;
use tokio::sync::{Semaphore, oneshot};

use crate::load_shed::RequestClass;

/// Bucket upper bounds of `decdn_open_collection_latency_seconds`. One open has a 2 s
/// ceiling (`selection::OPEN_CEILING`), and a round that reaches it lands a
/// little past it. So a 5 s bucket sits above the ceiling, and a round at
/// the ceiling does not fall into `+Inf`.
const OPEN_COLLECTION_BUCKETS: [f64; 9] = [0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0];

/// Bucket upper bounds shared by the time-to-first-byte histograms. A cache hit
/// resolves in the low buckets. A serve miss includes discovery and an upstream
/// fill, and a pull leg includes its open and a stall window, so the top bucket
/// reaches past the outer pull deadline at
/// the default timeouts (`selection::outer_pull_deadline`). A value in `+Inf`
/// alone pins `histogram_quantile` at the top finite bound.
const FIRST_BYTE_BUCKETS: [f64; 15] = [
    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 120.0, 300.0,
];

/// Bucket upper bounds of `decdn_rpc_request_duration_seconds`. The top finite
/// bucket is the node's per-call RPC deadline
/// ([`crate::chain_events::DEFAULT_RPC_CALL_TIMEOUT`]): a request that reaches
/// the deadline is dropped and counts as `timeout` without a duration sample.
const RPC_REQUEST_BUCKETS: [f64; 10] = [0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0];

/// Cap concurrent `/metrics` connections. Prevents a trivial `DoS` where a
/// peer opens many sockets to the operational-data endpoint and exhausts
/// tasks.
const MAX_METRICS_CONNECTIONS: usize = 32;

/// How long a `/metrics` client has to send a request's headers. A peer that
/// sends nothing, or trickles a header, loses its connection and its permit.
const METRICS_HEADER_READ_TIMEOUT: Duration = Duration::from_secs(10);

/// The longest one `/metrics` connection lives, keep-alive included. A scrape
/// takes milliseconds and a scraper reconnects on its next interval, so the
/// bound only frees the permit of a peer that holds a connection open by
/// reading a response slowly or trickling requests.
const METRICS_CONNECTION_LIFETIME: Duration = Duration::from_secs(60);

/// Every counter that names why an inbound `cdn/client/v1` stream failed. Each
/// failed inbound stream counts on exactly one of them, so
/// `decdn_streams_failed_total{direction="inbound"}` minus their sum is zero. The
/// serve handler counts every end in one place, so a scrape never sees a failure
/// before its reason. The "Unattributed stream failures" panels of the reference
/// dashboards in `decdn/devops` subtract this list by hand, so a new reason here
/// needs the same edit there.
pub const INBOUND_FAILURE_REASONS: &[&str] = &[
    "decdn_serve_stream_rejected_bad_binding_total",
    "decdn_serve_stream_rejected_blob_too_large_total",
    "decdn_serve_stream_rejected_cache_miss_total",
    "decdn_serve_stream_rejected_capability_expired_total",
    "decdn_serve_stream_rejected_chain_hash_denied_total",
    "decdn_serve_stream_rejected_chain_stale_total",
    "decdn_serve_stream_rejected_withdrawn_total",
    "decdn_serve_stream_rejected_foreign_declined_total",
    "decdn_serve_stream_rejected_hash_denied_total",
    "decdn_serve_stream_rejected_insufficient_deposit_total",
    "decdn_serve_stream_rejected_internal_error_total",
    "decdn_serve_stream_rejected_load_shed_hit_total",
    "decdn_serve_stream_rejected_load_shed_miss_total",
    "decdn_serve_stream_rejected_owner_mismatch_total",
    "decdn_serve_stream_rejected_pool_closing_total",
    "decdn_serve_stream_rejected_pool_unconfirmed_total",
    "decdn_serve_stream_rejected_range_not_satisfiable_total",
    "decdn_serve_stream_rejected_region_denied_total",
    "decdn_serve_stream_rejected_signer_cap_exhausted_total",
    "decdn_serve_stream_rejected_signer_unregistered_total",
    "decdn_serve_stream_rejected_stream_cap_full_total",
    "decdn_serve_stream_rejected_timestamp_skew_total",
    "decdn_serve_stream_rejected_unaccepted_pool_total",
    "decdn_serve_stream_rejected_unattested_total",
    "decdn_serve_stream_rejected_unknown_lane_total",
    "decdn_serve_stream_request_unreadable_total",
    "decdn_serve_stream_midstream_pool_exhausted_total",
    "decdn_serve_stream_midstream_pool_closed_total",
    "decdn_serve_stream_midstream_signer_cap_exhausted_total",
    "decdn_serve_stream_midstream_lane_dropped_total",
    "decdn_serve_stream_midstream_blob_too_large_total",
    "decdn_serve_stream_midstream_stalled_total",
    "decdn_serve_stream_low_disk_stalled_total",
    "decdn_serve_stream_midstream_low_disk_total",
    "decdn_serve_stream_terminated_takedown_total",
    "decdn_serve_stream_terminated_unattested_total",
    "decdn_serve_stream_voucher_rejected_total",
    "decdn_serve_stream_proof_budget_exhausted_total",
    "decdn_serve_stream_client_declined_total",
    "decdn_serve_stream_client_abandoned_total",
    "decdn_serve_stream_unclaimed_total",
    "decdn_serve_stream_node_fault_total",
    "decdn_serve_rate_limit_rejected_per_peer_total",
];

#[derive(
    Debug,
    Clone,
    Copy,
    Hash,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Serialize,
    Deserialize,
    EncodeLabelValue,
)]
enum StreamDirection {
    Inbound,
    Outbound,
}

#[derive(
    Debug, Clone, Copy, Hash, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize, EncodeLabelSet,
)]
struct StreamLabels {
    direction: StreamDirection,
}

/// Why capability intake dropped an owner-signed capability or failed to
/// register its lane, as the `reason` label on
/// `decdn_capability_intake_dropped_total`. A dropped capability registers no
/// lane, so a client with no lane hears the same unknown-lane refusal as an
/// ordinary miss, and one that holds a lane is refused only while its signer is
/// unregistered; each drop site also logs its cause, and this label is the
/// operator's only aggregate view of it. The derive renders variants in
/// `snake_case`.
#[derive(
    Debug,
    Clone,
    Copy,
    Hash,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Serialize,
    Deserialize,
    EncodeLabelValue,
)]
pub enum CapabilityIntakeDropReason {
    /// The capability's `expiry` is `0`, which the contract reads as already
    /// expired, so the grant can never redeem.
    ExpiryZero,
    /// The owner signature is not 65 bytes long, so it is not an EOA signature
    /// the node can recover off-chain (for example a contract-wallet signature).
    NotEoaSignature,
    /// The 65-byte owner signature does not parse, for example an invalid
    /// recovery byte. A client-side signing bug.
    MalformedSignature,
    /// The signature recovers to neither the pool owner nor an active issuer of
    /// the pool: a key the owner never named, or a revoked issuer. One of the
    /// two drops the node logs at `warn`.
    WrongOwner,
    /// The signature recovers to a key other than the pool owner, and the
    /// issuer read for that key faulted or found no read round in time, so the
    /// node cannot confirm the key as an issuer. A rising value points at the
    /// chain endpoint or at admission-read load (see
    /// `decdn_serve_admit_read_slot_timeouts_total`), not at a client signing
    /// bug.
    IssuerUnconfirmed,
    /// The owner signature recovers to no address, for example a high-`s`
    /// signature outside the contract's verifiable set.
    InvalidSignature,
    /// The owner signature verifies, but the node's lane store refuses to
    /// record the lane: a new one does not register, and a held one keeps its
    /// earlier terms. The other drop the node logs at
    /// `warn`. A rising value points at the node's lane store, not the client.
    StoreFailed,
}

impl CapabilityIntakeDropReason {
    /// Every variant. [`Metrics::new`] materializes one child per entry, so
    /// each `reason` series exports at zero from startup.
    const ALL: [Self; 7] = [
        Self::ExpiryZero,
        Self::NotEoaSignature,
        Self::MalformedSignature,
        Self::WrongOwner,
        Self::IssuerUnconfirmed,
        Self::InvalidSignature,
        Self::StoreFailed,
    ];
}

#[derive(
    Debug, Clone, Copy, Hash, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize, EncodeLabelSet,
)]
struct CapabilityIntakeDropLabels {
    reason: CapabilityIntakeDropReason,
}

/// The `node_region` label on `decdn_participating_set_by_region`.
///
/// The label is `node_region`, not `region`: every reference dashboard scopes
/// its selectors on a scrape-side `region` target label. Under the default
/// `honor_labels: false`, Prometheus renames a clashing metric label to
/// `exported_region`, so the metric's own label would be lost.
#[derive(
    Debug, Clone, Hash, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize, EncodeLabelSet,
)]
struct NodeRegionLabels {
    node_region: String,
}

/// The `method` label on `decdn_rpc_requests_total` and
/// `decdn_rpc_request_duration_seconds`: the JSON-RPC method of one request
/// the node's alloy providers sent.
///
/// A closed set keeps the label's cardinality fixed. The variants are the
/// methods the node's reads, fillers and settlement path call; any other
/// method name counts as [`Self::Other`], so a request never mints a series
/// from a string it did not choose. Values render as the JSON-RPC method name
/// (`eth_getCode`), not in `snake_case`.
#[derive(Debug, Clone, Copy, Hash, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum RpcMethod {
    EthBlockNumber,
    EthCall,
    EthChainId,
    EthEstimateGas,
    EthFeeHistory,
    EthGasPrice,
    EthGetBalance,
    EthGetBlockByNumber,
    EthGetCode,
    EthGetTransactionByHash,
    EthGetTransactionCount,
    EthGetTransactionReceipt,
    EthMaxPriorityFeePerGas,
    EthSendRawTransaction,
    Other,
}

impl RpcMethod {
    /// Every variant. [`Metrics::new`] materializes one child per entry, so
    /// each series exports at zero from startup.
    pub(crate) const ALL: [Self; 15] = [
        Self::EthBlockNumber,
        Self::EthCall,
        Self::EthChainId,
        Self::EthEstimateGas,
        Self::EthFeeHistory,
        Self::EthGasPrice,
        Self::EthGetBalance,
        Self::EthGetBlockByNumber,
        Self::EthGetCode,
        Self::EthGetTransactionByHash,
        Self::EthGetTransactionCount,
        Self::EthGetTransactionReceipt,
        Self::EthMaxPriorityFeePerGas,
        Self::EthSendRawTransaction,
        Self::Other,
    ];

    /// The label value: the JSON-RPC method name, or `other`.
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::EthBlockNumber => "eth_blockNumber",
            Self::EthCall => "eth_call",
            Self::EthChainId => "eth_chainId",
            Self::EthEstimateGas => "eth_estimateGas",
            Self::EthFeeHistory => "eth_feeHistory",
            Self::EthGasPrice => "eth_gasPrice",
            Self::EthGetBalance => "eth_getBalance",
            Self::EthGetBlockByNumber => "eth_getBlockByNumber",
            Self::EthGetCode => "eth_getCode",
            Self::EthGetTransactionByHash => "eth_getTransactionByHash",
            Self::EthGetTransactionCount => "eth_getTransactionCount",
            Self::EthGetTransactionReceipt => "eth_getTransactionReceipt",
            Self::EthMaxPriorityFeePerGas => "eth_maxPriorityFeePerGas",
            Self::EthSendRawTransaction => "eth_sendRawTransaction",
            Self::Other => "other",
        }
    }

    /// Map a request's method name onto the closed set. An unlisted name,
    /// including the literal `other`, is [`Self::Other`].
    pub(crate) fn from_name(name: &str) -> Self {
        Self::ALL
            .into_iter()
            .find(|method| *method != Self::Other && method.as_str() == name)
            .unwrap_or(Self::Other)
    }
}

impl EncodeLabelValue for RpcMethod {
    fn encode_label_value(&self) -> iroh_metrics::LabelValue<'_> {
        iroh_metrics::LabelValue::Str(std::borrow::Cow::Borrowed(self.as_str()))
    }
}

/// The `outcome` label on `decdn_rpc_requests_total`: how one JSON-RPC
/// request ended. Each request counts under exactly one value. The derive
/// renders the variants in `snake_case`.
#[derive(Debug, Clone, Copy, Hash, PartialEq, Eq, PartialOrd, Ord, EncodeLabelValue)]
pub(crate) enum RpcOutcome {
    /// The provider answered with a result.
    Ok,
    /// The provider answered with a revert: JSON-RPC error code `3`, or a
    /// message that names a revert. The provider worked; the call itself
    /// failed, so this is not a provider fault.
    Reverted,
    /// The provider answered with any other JSON-RPC error response, such as
    /// invalid params, an unsupported block tag, or a provider-side
    /// internal error.
    RpcError,
    /// The provider throttled the request: HTTP 429, an HTTP error with a
    /// `Retry-After` delay, or a JSON-RPC error with code 429 or rate-limit
    /// wording.
    RateLimited,
    /// No usable JSON-RPC reply arrived: a refused or reset connection, an HTTP
    /// error without a JSON-RPC body, an unreadable body, or a batch reply
    /// that left this request out.
    TransportError,
    /// The request did not resolve in time: the HTTP client timed out, or the
    /// caller dropped the request before a reply arrived. In this node the
    /// caller drops a request when its per-call deadline fires.
    Timeout,
}

impl RpcOutcome {
    /// Every variant. [`Metrics::new`] materializes one child per
    /// `(method, outcome)` pair, so each series exports at zero from startup.
    pub(crate) const ALL: [Self; 6] = [
        Self::Ok,
        Self::Reverted,
        Self::RpcError,
        Self::RateLimited,
        Self::TransportError,
        Self::Timeout,
    ];
}

#[derive(Debug, Clone, Copy, Hash, PartialEq, Eq, PartialOrd, Ord, EncodeLabelSet)]
struct RpcRequestLabels {
    method: RpcMethod,
    outcome: RpcOutcome,
}

#[derive(Debug, Clone, Copy, Hash, PartialEq, Eq, PartialOrd, Ord, EncodeLabelSet)]
struct RpcMethodLabels {
    method: RpcMethod,
}

/// Which buy-ceiling regime an ADR 041 serve-economics refusal was decided
/// under, dispatched to the matching sibling counter by
/// [`Metrics::serve_economics_refused`].
///
/// Not a metric label: per `adr/appendix-observability.md` § Reason splits the
/// convention is sibling counters, and the two regimes have distinct operator
/// remedies. `Warming` means the source still had allowance, so the ceiling was
/// the market price `max(sell, amortized)` and the market itself is above it —
/// the market is too hot to relay into. `Amortized` means the source's warming
/// allowance is spent (or warming is off), so the ceiling had already dropped
/// to the grief-proof floor — the node's own sell rate or margin config is too
/// tight. The regime is also emitted as a structured `debug!` field at the
/// refusal site so a single event carries the candidate rate and ceiling.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServeEconomicsRegime {
    /// The source had warming allowance: the ceiling was the market price and
    /// the market is above it.
    Warming,
    /// The source's warming allowance is spent (or warming is off): the ceiling
    /// was the amortized floor and this node's serve economics are too tight.
    Amortized,
}

/// deCDN-specific counters and gauges surfaced at `/metrics`.
///
/// The group name becomes the metric-name prefix, so fields appear as
/// e.g. `decdn_active_connections`.
#[derive(Debug, Serialize, Deserialize, MetricsGroup)]
#[metrics(default, name = "decdn")]
pub struct DecdnMetrics {
    /// Currently open QUIC connections.
    pub active_connections: Gauge,
    /// Currently open paid delivery streams, split by node direction.
    streams_active: Family<StreamLabels, Gauge>,
    /// Currently open inbound serve lanes (distinct `(pool, signer, provider)` keys).
    pub lanes_open: Gauge,
    /// Raw USDC still recoverable from the pools currently paying this node:
    /// `Σ (deposit − totalRedeemed)` over the distinct pools the redeemers
    /// planned lanes against. Summed over the accepted `PaymentPool` deployments
    /// whose last sweep (each self-tick and each idle wake) planned a lane, and
    /// refreshed beside [`Self::unredeemed_usdc`]. While no deployment has a
    /// planned lane, the gauge keeps its last value. Already-redeemed funds have
    /// left the pool, so this is the ceiling those pools can still pay — not
    /// their lifetime deposits. Operator-visible name: `decdn_pool_deposit_usdc`.
    pub pool_deposit_usdc: Gauge,
    /// Raw USDC in this node's own buyer wallet — what it can still escrow as a
    /// deposit when it opens a payment pool on its cache-miss leg.
    ///
    /// The buyer leg is the one part of the node that spends rather than earns,
    /// and nothing else reports on it: an operator who never funds this wallet
    /// sees a node that serves perfectly and silently buys nothing, because
    /// every `openPool` reverts on the ERC-20 transfer.
    ///
    /// Read at bootstrap and once per reclaim sweep (`RECLAIM_SWEEP_INTERVAL`),
    /// so it lags a spend — or an operator top-up, which is the reading that
    /// matters — by up to that long.
    ///
    /// Zero is meaningful only on a node with
    /// `cache.node_to_node_pull_through_enabled` on, the default for a node
    /// with no origin backend; a node with it off never opens a pool and has
    /// no reason to hold USDC. A node with pull-through on logs a `warn!` at
    /// each read of an empty wallet, and `decdn node status` shows the last
    /// read on its `pull_through=` line.
    pub buyer_wallet_usdc: Gauge,
    /// `decdn_operator_gas_gwei`: the operator key's gas balance in gwei, the
    /// lowest over the payment chains this node accepts.
    ///
    /// The key pays the gas of every redemption, so at zero the node still
    /// serves and collects nothing. Read at start and every five minutes. A
    /// failed read keeps the last balance of its chain and counts on
    /// `decdn_operator_gas_read_failures_total`. The gauge reads zero until every
    /// chain has answered once.
    pub operator_gas_gwei: Gauge,
    /// `decdn_operator_gas_read_failures_total`: failed reads of the operator
    /// key's gas balance, one per payment chain and five-minute round. While it
    /// rises, `decdn_operator_gas_gwei` can be old. A `warn!` names the chain.
    pub operator_gas_read_failures: Counter,
    /// `decdn_buyer_lane_seed_failures_total`: this node could not establish a
    /// lane's already-paid watermark, so it refused the pull rather than
    /// resuming the lane from zero.
    ///
    /// A lane resumed from zero is stranded permanently, not for one pull: the
    /// pull persists its own progress on every exit path, which gives the lane a
    /// local row and stops the reseed ever running for that provider again. The
    /// node refuses instead, and this counts how often. A sustained rate means
    /// the chain lane or the buyer store is unhealthy and this node is buying
    /// nothing from the affected providers.
    ///
    /// Each refusal also moves `decdn_node_pull_pool_open_failures_total` once:
    /// this counter is the lane-seed share of that total. A buyer-store read
    /// fault under the seed lock counts here too.
    pub buyer_lane_seed_failures: Counter,
    /// `decdn_buyer_pool_adoption_failures_total`: bootstrap could not tell
    /// whether this node already owns a payment pool on chain, so it left the
    /// first cache miss to open one.
    ///
    /// Every increment is a chance that the node escrows a second deposit beside
    /// one it already holds. Adoption runs once per process, so this cannot
    /// self-correct before the next restart. Pair with
    /// `decdn_buyer_wallet_usdc`: the two together are what distinguishes "no
    /// pool to adopt" from "could not look".
    pub buyer_pool_adoption_failures: Counter,
    /// `decdn_buyer_pool_open_unresolved`: 1 while this node holds its buyer
    /// pool open for an `openPool` whose outcome the chain has not resolved.
    ///
    /// The submit or the receipt read of that `openPool` failed, and the
    /// transaction may still mine, so the node opens no second pool until the
    /// chain shows the outcome. Every cache miss that needs a pool meanwhile is
    /// refused as a local fault. A value that stays at 1 means the chain lane
    /// cannot answer, a pending transaction holds the open's nonce or an
    /// earlier one, or every
    /// re-send at that nonce fails: the wallet cannot fund the deposit or the
    /// gas, or the contract refuses the open. A submit gets no tx hash when the
    /// transport fails, or when the RPC node already holds the transaction,
    /// counts its nonce as spent, or holds another transaction of this key at
    /// that nonce. The repeating `warn!` names the last failure in its `last`
    /// field.
    pub buyer_pool_open_unresolved: Gauge,
    /// `decdn_buyer_topup_unresolved`: 1 while this node holds its top-up slot
    /// for a `topUp` whose outcome the chain has not resolved.
    ///
    /// The submit or the receipt read of that `topUp` failed, and the
    /// transaction may still mine, so the node sends no other `topUp` until the
    /// chain shows the outcome. A low-water refill meanwhile does nothing, and a
    /// funding recovery step that arrives meanwhile fails at once as a local
    /// fault. A value that stays at 1 means the RPC cannot answer, a pending
    /// transaction holds the `topUp`'s nonce or an earlier one, or every re-send
    /// at that nonce fails: the wallet cannot fund the `topUp` amount or the
    /// gas. A re-send that shows the pool closed also ends the wait. The
    /// repeating `warn!` names the last failure in its `last` field.
    pub buyer_topup_unresolved: Gauge,
    /// Total raw USDC this node holds in accepted vouchers that it has not yet
    /// redeemed on-chain — the sum of `owed − paid` across every inbound lane
    /// the redeemers plan to collect, over every accepted `PaymentPool`
    /// deployment. Each deployment's share is refreshed once per sweep of that
    /// deployment (each self-tick of `redeem_interval_secs` and each idle wake),
    /// not on every voucher, so the gauge lags live accrual by up to one
    /// interval. Operator-visible name: `decdn_unredeemed_usdc`.
    pub unredeemed_usdc: Gauge,
    /// `cdn/client/v1` connections closed by the application-layer idle reaper
    /// (ADR 005 §Connection lifetime): no stream for `APP_IDLE_TIMEOUT` after the
    /// last one closed, or for `UNPAID_IDLE_TIMEOUT` on a connection with no
    /// payment proof that credited the lane (ADR 005 § Unpaid streams). A paid connection
    /// that the full dispatch idle pool refused closes with `idle-full` and
    /// does not count here: `decdn_dispatch_park_refused_total` covers it. A sustained rate flags
    /// peers parking streamless keep-alive'd connections, or opening streams
    /// they never pay for, invisible in `active_connections` alone.
    /// Operator-visible name: `decdn_client_idle_close_total`.
    pub client_idle_close: Counter,
    /// OTLP span-export batches whose export call failed (connect error,
    /// non-OK gRPC status, or timeout), counted at the batch exporter. Spans
    /// the batch queue drops when full, and spans a collector rejects inside
    /// an OK partial-success reply, are not counted: `0` does not mean no
    /// traces were lost: the SDK logs queue drops as
    /// `BatchSpanProcessor.SpanDroppingStarted` and
    /// `BatchSpanProcessor.SpansDropped` under the `opentelemetry_sdk` target.
    /// Stays `0` when `observability.otlp_endpoint` is unset
    /// or the node emits no spans. Operator-visible name:
    /// `decdn_otlp_export_failures_total`.
    pub otlp_export_failures: Counter,
    /// Seconds since node start. Mirrors `admin_v1_health`'s `uptime_s`; a
    /// drop marks a restart.
    pub node_uptime_seconds: Gauge,
    /// `0` from process start until bring-up finishes, then `1`. The metrics
    /// listener serves before bring-up, so a node that stays at `0` is still in
    /// bring-up (most often retrying a boot chain read) or is about to exit on
    /// a failed step. Set once, just before the `node runtime ready` banner;
    /// it stays `1` through drain and shutdown. A node that is down exports no
    /// series at all; find it with `up == 0`. Operator-visible name:
    /// `decdn_node_boot_ready`.
    pub node_boot_ready: Gauge,
    /// JSON-RPC endpoint reachability per the watchdog task. `1` =
    /// reachable, `0` = unreachable. `adr/appendix-observability.md` names operational gauges in
    /// the `decdn_*` family; this is the per-tick mirror of the startup
    /// `check_rpc_reachability` probe so dashboards/alerts can fire on
    /// a sustained outage rather than relying on a one-shot startup line.
    ///
    /// The probe is a `net_version` request on the watchdog's own HTTP client,
    /// so it does not count in `decdn_rpc_requests_total`. A provider can pass
    /// the probe and still fail many real reads; the error ratio of
    /// `decdn_rpc_requests_total` shows that case.
    pub rpc_healthy: Gauge,
    /// New connections rejected because the dispatch work pool was
    /// exhausted. Field has no `_total` suffix because the `OpenMetrics`
    /// encoder appends it automatically; the operator-visible name is
    /// `decdn_dispatch_rejected_global_total`. The node closes each such
    /// connection with `global-full`. A sustained rate means new connections,
    /// paying clients and DHT peers alike, are refused: raise
    /// `security.max_concurrent_handlers` or add capacity.
    pub dispatch_rejected_global: Counter,
    /// QUIC connections holding a dispatch work slot: a first-stream window, a
    /// stream in service, or the short idle before a close (an unpaid
    /// `cdn/client/v1` connection, or one the idle pool refused). The cap is
    /// `security.max_concurrent_handlers`. A connection parked between streams
    /// is not counted here; see `dispatch_parked`. `admin_v1_health` reports
    /// this value as `in_flight_streams`.
    pub dispatch_in_flight: Gauge,
    /// QUIC connections a handler keeps open between streams, parked in the
    /// dispatch idle pool with no work slot (#2541). The idle pool's cap is
    /// also `security.max_concurrent_handlers`. A value near the cap means warm
    /// connections close after each request, so peers dial again more often.
    pub dispatch_parked: Gauge,
    /// Parks the dispatch idle pool refused. One connection can count more
    /// than once: a `cdn/client/v1` connection keeps its work slot for the
    /// unpaid idle and tries again after any stream that arrives meanwhile.
    /// On `cdn/dht/v1` the node then closes the connection with `idle-full`; on
    /// `cdn/client/v1` it closes with `idle-full` when no stream arrives within
    /// the unpaid idle (3 s). These closes do not count in
    /// `decdn_client_idle_close_total`. A sustained rate means warm connections
    /// close after each request: raise `security.max_concurrent_handlers` if
    /// memory allows. Operator-visible name: `decdn_dispatch_park_refused_total`.
    pub dispatch_park_refused: Counter,
    /// Parked connections whose next stream found the dispatch work pool
    /// exhausted; the handler closes the connection with `global-full`. A new
    /// connection refused at that moment counts in
    /// `decdn_dispatch_rejected_global_total` instead.
    /// Operator-visible name: `decdn_dispatch_wake_refused_total`.
    pub dispatch_wake_refused: Counter,
    /// Work slots a new or waking connection took over from an unshielded
    /// connection past the 3 s grace, the one longest without protection: it is
    /// not served free, and its paid streams have all ended or stalled. The node
    /// closes that connection with `preempted` (ADR 005 § Connection
    /// Management). A sustained rate means unpaid or stalled connections fill
    /// the work pool: a flood, or more honest load than
    /// `security.max_concurrent_handlers` holds.
    /// Operator-visible name: `decdn_dispatch_preempted_total`.
    pub dispatch_preempted: Counter,
    /// Inbound connection attempts answered with a QUIC `Retry`, because the cap
    /// on open handshakes from unproven addresses is full (ADR 005 § Connection
    /// lifetime). Each is stateless; an honest dialer comes back with the token.
    /// One dial can count twice, once for each datagram of its first flight. A
    /// sustained rate means a flood of handshakes that do not complete.
    /// Operator-visible name: `decdn_dispatch_address_validation_retries_total`.
    pub dispatch_address_validation_retries: Counter,
    /// Inbound handshakes closed because they did not complete within 10 s
    /// (ADR 005 § Connection lifetime). Senders with no proven address cause at
    /// most 300 a second; a higher rate means senders that proved their address
    /// or use a relay, and leave their handshakes open.
    /// Operator-visible name: `decdn_dispatch_handshake_timeouts_total`.
    pub dispatch_handshake_timeouts: Counter,
    /// Inbound connections (all ALPNs) that arrived with a direct IP path.
    /// Operator-visible name: `decdn_inbound_connections_direct_total`.
    pub inbound_connections_direct: Counter,
    /// Inbound connections (all ALPNs) that arrived over the relay only, with
    /// no direct IP path at accept time. Expected on a node behind NAT; on a
    /// node with a public address it means dialers did not find or reach that
    /// address: check the registry `multiaddrs` and the firewall. On a node
    /// with `network.external_addrs` set, also check that the port forward or
    /// load balancer delivers UDP to this host; the node does not probe a
    /// configured address. Operator-visible name:
    /// `decdn_inbound_connections_relayed_total`.
    pub inbound_connections_relayed: Counter,
    /// `1` when `network.external_addrs` configures an address, or else when
    /// the host's default route has a public source address
    /// (ADR 001 § Node Discovery (Registry)); `0` when the node is behind NAT. Sampled at bring-up.
    /// Operator-visible name: `decdn_node_public_address`.
    pub node_public_address: Gauge,
    /// `cdn/dht/v1` requests rejected by the per-peer (`NodeId`) token
    /// bucket (ADR 022 §DHT Rate Limiting). Operator-visible name:
    /// `decdn_dht_rate_limit_rejected_per_peer_total`.
    pub dht_rate_limit_rejected_per_peer: Counter,
    /// `retain_recent` sweeps of the per-peer (`NodeId`) DHT keyed-limiter
    /// map that actually ran (single-flight CAS won, limiter enabled). Bumped
    /// from both the lazy-prune path in `DhtRateLimiter::check` and the
    /// periodic `gc_per_peer` GC task. Persistent growth without a matching
    /// drop in `decdn_dht_rate_limit_tracked_per_peer` means the limiter is
    /// observing churn faster than `retain_recent` can release entries —
    /// investigate cap saturation. Operator-visible name:
    /// `decdn_dht_rate_limit_prune_sweeps_per_peer_total` (#645).
    pub dht_rate_limit_prune_sweeps_per_peer: Counter,
    /// Current size of the per-peer DHT keyed-limiter map after the most
    /// recent prune (lazy or periodic). Pair with
    /// `decdn_dht_rate_limit_prune_sweeps_per_peer_total` to detect cap
    /// saturation. Updated post-prune so the value is at most one
    /// `DHT_RATE_LIMIT_GC_INTERVAL` stale on quiet nodes; reads `0`
    /// until the first successful prune (lazy or periodic) after
    /// startup. Operator-visible name:
    /// `decdn_dht_rate_limit_tracked_per_peer` (#645).
    pub dht_rate_limit_tracked_per_peer: Gauge,
    /// Inbound `cdn/client/v1` streams refused by the per-peer (`NodeId`) token
    /// bucket before the request was read (ADR 005 §Request rate limiting).
    /// Each bump ends exactly one inbound stream as failed. Operator-visible
    /// name:
    /// `decdn_serve_rate_limit_rejected_per_peer_total`.
    pub serve_rate_limit_rejected_per_peer: Counter,
    /// `retain_recent` sweeps of the per-peer serve keyed-limiter map that
    /// ran. Operator-visible name:
    /// `decdn_serve_rate_limit_prune_sweeps_per_peer_total`.
    pub serve_rate_limit_prune_sweeps_per_peer: Counter,
    /// Current size of the per-peer serve keyed-limiter map after the most
    /// recent prune. Unbounded growth against a flat sweep rate is a
    /// memory-exhaustion signal. Operator-visible name:
    /// `decdn_serve_rate_limit_tracked_per_peer`.
    pub serve_rate_limit_tracked_per_peer: Gauge,
    /// `cdn/dht/v1` request handling failed after the request was admitted
    /// by the rate limiter — frame decode error, response write error,
    /// read timeout, etc. Tracked separately from the rate-limit
    /// rejections so an operator running with default `RUST_LOG=info` can
    /// see the rate of "I accepted this request and then it broke"
    /// failures without scraping debug-level logs. Operator-visible name:
    /// `decdn_dht_requests_failed_total`.
    pub dht_requests_failed: Counter,
    /// `Store` rejected because `holder != authenticated NodeId` (ADR
    /// 022 §STORE Flow line 140). This is the lying-`holder` attack
    /// signal — a non-zero value means at least one peer is trying to
    /// publish records on behalf of someone else's `NodeId`. Operator-
    /// visible name: `decdn_dht_store_rejected_holder_mismatch_total`.
    pub dht_store_rejected_holder_mismatch: Counter,
    /// `Store` rejected because the holder is not in the participating
    /// set (ADR 022 §STORE Flow line 140). Sustained growth from many
    /// distinct holders without matching `decdn_dht_store_accepted`
    /// growth is a Sybil-attempt indicator. Operator-visible name:
    /// `decdn_dht_store_rejected_non_participating_total`.
    pub dht_store_rejected_non_participating: Counter,
    /// `Store` rejected because its origin attestation does not recover to a
    /// seated origin (ADR 022 § Origin Attestation): a holder advertising
    /// content no vetted origin served, or a record whose origin lost its
    /// seat. An attestation that is not live or carries a TTL out of bounds
    /// also counts here. A steady rate from one holder names a node advertising
    /// content no vetted origin attests. Operator-visible name:
    /// `decdn_dht_store_rejected_unattested_total`.
    pub dht_store_rejected_unattested: Counter,
    /// DHT providers a lookup dropped because their origin attestation was
    /// not valid (lookup-integrity invariant 4, ADR 022 § `FIND_VALUE` Flow
    /// (Cache Miss → DHT Lookup)). A rate that rises
    /// with every lookup says the receivers this node asks store records they
    /// should have rejected. Operator-visible
    /// name: `decdn_dht_lookup_provider_unattested_total`.
    pub dht_lookup_provider_unattested: Counter,
    /// Operators that hold at least one origin seat, as this node's
    /// seated-origin set reads it (ADR 022 § Origin Attestation). `0` means
    /// no DHT record is valid here: the `OriginAssignment` address is unset,
    /// or the boot read found no seat. Operator-visible name:
    /// `decdn_seated_origins`.
    pub seated_origins: Gauge,
    /// Origin-seat re-reads that could not read chain state and kept the set
    /// the node already had. A read that pages fewer namespaces than the
    /// `assignedNamespaceCount` it read also fails. A persistently failing
    /// re-read leaves the set
    /// stale, so an unseated origin's records stay valid and a newly seated
    /// origin's records stay invalid. Pairs with the `warn!` in
    /// [`crate::origin_seat_watcher`] and with
    /// [`Self::origin_seat_last_reseed_timestamp_seconds`]: a flat counter
    /// with a stale timestamp means the refresh loop stopped. Operator-visible
    /// name: `decdn_origin_seat_reseed_failures_total`.
    pub origin_seat_reseed_failures: Counter,
    /// `Store` rejected because the publisher is at the per-publisher
    /// quota (ADR 022 §Content Records and TTL — 200-record hard cap).
    /// Normal load shouldn't trip this. Operator-visible name:
    /// `decdn_dht_store_rejected_quota_total`.
    pub dht_store_rejected_quota: Counter,
    /// `Store` admitted to the record store (newly inserted OR
    /// refreshed). Pair with the three `dht_store_rejected_*` counters
    /// to compute admission rate. Operator-visible name:
    /// `decdn_dht_store_accepted_total`.
    pub dht_store_accepted: Counter,
    /// `BatchStore` requests that passed stage-1 rate limiting and the
    /// batch-level `holder == authenticated NodeId` check, i.e. reached
    /// per-hash admission (ADR 022 §STORE Flow Batched STORE, #648). The
    /// per-hash outcomes still land in the shared `dht_store_*` counters
    /// above, so this counts batches, not hashes — pair the two to see
    /// average admitted batch size and batch adoption. Operator-visible
    /// name: `decdn_dht_batch_store_received_total`.
    pub dht_batch_store_received: Counter,
    /// Hashes in a `BatchStore` acked `false` purely because the
    /// two-stage rate-limit budget was exhausted before reaching them
    /// (the `n - k` tail, ADR 022 § DHT Rate Limiting) — NOT
    /// counted as a per-hash `Store` rejection because they were never
    /// processed. Sustained growth means publishers are sending batches
    /// larger than the per-peer burst allows in one window; the publisher
    /// retries the tail. Operator-visible name:
    /// `decdn_dht_batch_store_hashes_deferred_rate_limit_total`.
    pub dht_batch_store_hashes_deferred_rate_limit: Counter,
    /// Times the republisher lost its cache-commit event window — the
    /// `subscribe_inserts` broadcast channel overflowed and reported
    /// `Lagged`. Counts lag *events*, not distinct store walks: a lag
    /// arriving while a sweep runs is folded into that sweep's next pass,
    /// so this can outrun the number of walks performed. The cache does not
    /// retain the missed hashes, so without a sweep a blob committed inside
    /// the window stays undiscoverable until the node restarts (ADR 022
    /// §Bootstrap). A nonzero rate means commits are outrunning the
    /// scheduler; discovery still converges, but up to one cold-start
    /// window late. Operator-visible name:
    /// `decdn_dht_republish_lag_sweeps_total`.
    pub dht_republish_lag_sweeps: Counter,

    /// Lag events folded into a sweep that was already running or already
    /// queued, rather than starting a walk of their own. The sibling that splits
    /// `decdn_dht_republish_lag_sweeps_total` into the lags that claimed an idle
    /// slot and the lags that did not.
    ///
    /// **Not** a walk count, and the difference is not one either: the slot has
    /// a single queued position, so any number of lags arriving behind a running
    /// worker all count here and collapse into one further pass. The ratio is
    /// what reads: coalesced climbing at the lag rate, with the difference flat,
    /// means the slot is never released. Operator-visible name:
    /// `decdn_dht_republish_lag_sweeps_coalesced_total`.
    pub dht_republish_lag_sweeps_coalesced: Counter,

    /// Lag-sweep walks that died in a panic instead of completing. The walk
    /// runs in its own task, so a panic releases the slot through the normal
    /// path and a queued request still runs — but the dead pass seeded only
    /// what it reached before it died. A rate here with
    /// `decdn_dht_republish_sweep_reseeded_total` flat means every sweep dies
    /// before repairing anything, which nothing else surfaces.
    /// Operator-visible name:
    /// `decdn_dht_republish_lag_sweep_panics_total`.
    pub dht_republish_lag_sweep_panics: Counter,
    /// Hashes a lag sweep newly scheduled for republish. Seeding is
    /// idempotent, so this counts the repair, not the walk: a sweep that
    /// finds every held hash already scheduled adds zero. Operator-visible
    /// name: `decdn_dht_republish_sweep_reseeded_total`.
    pub dht_republish_sweep_reseeded: Counter,
    /// Bulk republish seeds that could not walk the local blob store and
    /// covered only the origin-held half — both the boot-time cold start
    /// and the lag sweep, which share one derivation. The seed degrades
    /// rather than failing, so nothing else surfaces this: blobs held only
    /// in the store stay un-republished until a later sweep re-walks the
    /// store successfully, or until a restart. A boot-path failure is not
    /// permanent — the next lag sweep recovers it — but nothing schedules
    /// one, so a node with no further lag stays degraded for its lifetime.
    /// Operator-visible name:
    /// `decdn_dht_republish_seed_store_walk_failures_total`.
    pub dht_republish_seed_store_walk_failures: Counter,

    /// Stored hashes a bulk republish seed could not put to its origin — the
    /// ownership test an origin-only node applies to every blob in its store,
    /// answered by neither "yours" nor "not yours".
    ///
    /// The origin-side twin of
    /// `decdn_dht_republish_seed_store_walk_failures_total`, and it degrades the
    /// same way: a hash that cannot be confirmed is left out of the announce set
    /// rather than advertised, because announcing on a transport blip risks
    /// offering content the serve gate then refuses. So an unreachable remote
    /// origin quietly shrinks the announce set of a node that holds the content.
    /// Distinct from `decdn_cache_origin_probe_failures_total`, which counts the
    /// rescan's probes rather than the seed's. Operator-visible name:
    /// `decdn_dht_republish_seed_origin_probe_failures_total`.
    pub dht_republish_seed_origin_probe_failures: Counter,
    /// Redeem hints the voucher-accept path could not enqueue because the
    /// bounded advisory channel was full (`try_send` → `Full`), counted once
    /// per dropped hint (#751). A hint is advisory — the next voucher re-hints
    /// and the redeemer self-tick / shutdown close still redeem — so a few drops
    /// are benign, but a sustained non-zero rate means the redeemer is not
    /// keeping up with lane fan-out and threshold redemption is leaning on
    /// the slow self-tick. Operator-visible name:
    /// `decdn_redeem_hints_dropped_total`.
    pub redeem_hints_dropped: Counter,
    /// Redeem hints the redeemer dropped because their lane is parked (#2340).
    /// A lane parks when its hint-path redemption hits a chain fault — a
    /// failed pre-redeem watermark read or a `redeemMany` that did not land,
    /// an RPC fault or a revert alike. Each sweep (self-tick or idle wake)
    /// retries the parked lanes with every other lane, and only a sweep that
    /// finishes without a chain fault releases them. So an RPC outage costs one
    /// failed attempt per lane per interval: the sweep's batched retry. Hints
    /// for a parked lane stay dropped until a sweep finishes without a chain
    /// fault. A non-zero rate tracks chain faults on the settlement path; read
    /// it beside `decdn_onchain_tx_send_failed_total`,
    /// `decdn_onchain_tx_maybe_broadcast_total` and
    /// `decdn_redemption_reconcile_failures_total`. Operator-visible name:
    /// `decdn_redeem_hints_parked_total`.
    pub redeem_hints_parked: Counter,
    /// ADR 041 warming serve credits dropped before they reached the ledger,
    /// counted once per dropped credit. Either the bounded aggregator queue was
    /// full (`try_send` → `Full`) or the aggregator was gone (`Closed`). A drop
    /// is conservative — it leaves the source's ledger lower than reality,
    /// never higher — so it can only block speculative warming,
    /// never over-fund it. But a sustained non-zero rate means warming is being
    /// throttled by lost bookkeeping rather than by real losses, and a rate that
    /// tracks the serve rate exactly means the aggregator task is gone and every
    /// source will drift to blocked. Operator-visible name:
    /// `decdn_warming_credits_dropped_total`.
    pub warming_credits_dropped: Counter,
    /// ADR 041 warming serve credits the aggregator applied to a source ledger.
    /// The success sibling of `warming_credits_dropped`, and the reason a zero
    /// drop count means something: zero drops beside zero applies is a node
    /// whose serve path never reached the ledger at all — an unwired
    /// [`crate::warming_allowance::WarmingCreditSink`] leaves the inert
    /// `NoopWarmingCreditSink` in place, which drops nothing because it enqueues
    /// nothing. A node serving tagged blobs must show this climbing.
    /// Operator-visible name: `decdn_warming_credits_applied_total`.
    pub warming_credits_applied: Counter,
    /// Redemption steps that failed: a `redeemMany` chunk that reverted
    /// on-chain or that the RPC refused at `send`, a lane whose plan failed,
    /// or a hint-path lane that could not be read from the lane store. An
    /// oversize multi-lane chunk the redeemer halves does not count here;
    /// each half counts its own outcome. A chunk whose receipt stays unconfirmed after the by-hash
    /// fetch does not count here either; it counts into
    /// `decdn_onchain_tx_receipt_failed_total` or
    /// `decdn_onchain_tx_timeout_total`. Nor does a chunk whose send may have
    /// broadcast; it counts into `decdn_onchain_tx_maybe_broadcast_total`,
    /// unless it is oversize and the redeemer cannot halve it further. A claim
    /// the pool rejects inside a landed `redeemMany` counts into
    /// `decdn_redemption_claims_rejected_total`. The claims of a failed step
    /// stay and retry on the next sweep.
    /// Each failure is otherwise only a single `warn!`; a sustained rate means
    /// accrued earnings are not being redeemed and warrants investigating the
    /// RPC / wallet. Operator-visible name: `decdn_redemption_failures_total`.
    pub redemption_failures: Counter,
    /// Lanes the redeemer held or dropped for the pool's chain-observed
    /// solvency (`pool_is_redeemable`, ADR 003): a drained `Open` pool is held
    /// for a top-up, and a drained `Closing` pool, or one whose close deadline
    /// falls within the redeemer's landing slack, is dropped. A lane that a
    /// redemption would pay nothing (`cap_to_payable`) is left out of the pass
    /// and stays in `unredeemed_usdc`: its signer has no cap room left, or the
    /// pool's larger claims take the whole balance.
    /// Counted once per skipped lane per planning pass. A sustained non-zero
    /// rate means real unredeemed value is stuck behind pools this node can no
    /// longer collect from. Operator-visible name:
    /// `decdn_redemption_skipped_insolvent_total`.
    pub redemption_skipped_insolvent: Counter,
    /// Claims `PaymentPool` rejected as caller error in a `redeemMany` this
    /// node landed, read from the receipt's `ClaimsRejected`: a bad capability
    /// or voucher signature, a malformed chain, or a closed pool's group. The
    /// pool skips a rejected claim and pays the rest of the batch, so the
    /// transaction still counts as landed. Each rejection logs a `warn!` with
    /// its lane and reason. Any increase points at a node bug or a payer that
    /// signs bad claims. Operator-visible name:
    /// `decdn_redemption_claims_rejected_total`.
    pub redemption_claims_rejected: Counter,
    /// Lanes the redeemer kept out of a submit because the pool already
    /// rejected their claim (`decdn_redemption_claims_rejected_total`). A lane
    /// redeems again once a later voucher raises its claim. The held-out set
    /// lives in memory, so a restart sends each rejected claim once more.
    /// Counted once per skipped lane per cycle. Operator-visible name:
    /// `decdn_redemption_skipped_rejected_total`.
    pub redemption_skipped_rejected: Counter,
    /// Lanes the redeemer kept out of a submit because their pool stayed
    /// unknown after its pre-submit read: the read faulted, a fault ended
    /// the reads before this pool's, or the chain shows the pool absent or
    /// `Closed`. A fault clears on a later cycle; an absent or `Closed` pool
    /// logs a `warn!` naming it and stays out. Counted once per skipped lane per
    /// cycle. Operator-visible name:
    /// `decdn_redemption_skipped_pool_unresolved_total`.
    pub redemption_skipped_pool_unresolved: Counter,
    /// Admission chain reads (pool, signer or issuer) that no round took within
    /// the slot wait, so the node sent no read (#2706). A pool or signer timeout
    /// refuses the request `NotFound` and counts on
    /// `decdn_serve_stream_rejected_pool_unconfirmed_total`. An issuer timeout
    /// drops the capability and counts on the `issuer_unconfirmed` reason of
    /// `decdn_capability_intake_dropped_total`. Next to timeouts on
    /// `decdn_rpc_requests_total` it says the endpoint is slow; next to `ok`
    /// there, that more reads are queued than the rounds carry.
    /// Operator-visible name: `decdn_serve_admit_read_slot_timeouts_total`.
    pub serve_admit_read_slot_timeouts: Counter,
    /// Lanes dropped because they had paid nothing two pool-refresh intervals
    /// after they were registered, or at the first refresh after a restart
    /// (#2770): they carried no voucher, or only vouchers that opened a chain at
    /// zero. Such a lane holds no claim worth redeeming, so dropping it loses
    /// nothing. A steady rate shows capabilities that register lanes and never
    /// pay. Operator-visible name: `decdn_lanes_dropped_unpaid_total`.
    pub lanes_dropped_unpaid: Counter,
    /// Lanes dropped because the node held more dust lanes than it keeps
    /// (#3277): idle lanes that owe more than zero and less than the idle floor,
    /// with no recorded redemption. Claims the node cannot collect go first, then
    /// the lowest, and the node gives them up. A steady rate shows many signers
    /// that each pay very little: a pool owner that spreads dust, or a large
    /// publisher with small clients.
    /// Operator-visible name: `decdn_lanes_dropped_dust_total`.
    pub lanes_dropped_dust: Counter,
    /// Lanes dropped because the pool will not register their capability: a
    /// `redeemMany` that carried it landed, and the pool still holds no
    /// registration for the signer. The usual cause is an issuer past its
    /// revocation deadline. The node gives up the whole claim, whatever its
    /// size; a `warn!` names each lane and what it owed.
    /// Operator-visible name: `decdn_lanes_dropped_dead_total`.
    pub lanes_dropped_dead: Counter,
    /// Lanes with value owed that the redeemer skipped because the signer's
    /// capability has expired, or expires within the redeemer's landing slack
    /// (ADR 003 §Revocation). The contract pays 0 for an expired capability, so
    /// the redemption would only spend gas. Counted once per skipped lane per
    /// planning pass. A lane with nothing owed is not counted. The serve path
    /// stops accepting vouchers one redeem interval plus that slack before
    /// expiry, so a sustained rate means a lane earned near its capability's
    /// expiry and no sweep redeemed it in time: check for failed or
    /// floor-deferred redemptions. Operator-visible name:
    /// `decdn_redemption_skipped_expired_total`.
    pub redemption_skipped_expired: Counter,
    /// Lanes dropped from a redeem batch by the pre-submit on-chain watermark
    /// reconciliation because the chain already shows them settled to their
    /// claim value — a `redeemMany` the contract would silently no-op, caught
    /// before it costs gas. Counted once per dropped lane. A sustained non-zero
    /// rate means the event-fed paid cache is lagging the chain (or a second
    /// actor is redeeming the same lanes); a burst right after a restart is the
    /// expected catch-up. Operator-visible name:
    /// `decdn_redemption_reconciled_skip_total`.
    pub redemption_reconciled_skip: Counter,
    /// Pre-submit on-chain watermark batches that landed and were reconciled
    /// against the chain. Counted once per `getWatermarks` batch that decoded,
    /// so a redeem sweep over more lanes than the read batch caps contributes
    /// one per batch. This is the *attempt* signal
    /// `redemption_reconciled_skip` cannot give: that counter is legitimately
    /// zero on a healthy sweep with nothing to drop, so zero alone cannot
    /// separate "the reconciliation ran and found nothing" from "the
    /// reconciliation never ran". Read the two together — a redeemer planning
    /// lanes with this flat at zero is not reconciling at all. Operator-visible
    /// name: `decdn_redemption_reconcile_ok_total`.
    pub redemption_reconcile_ok: Counter,
    /// Pre-submit on-chain watermark batches that did not land — an RPC error,
    /// a `timed` timeout, or a return whose length did not match the batch.
    /// Counted once per failed batch. The read is fail-open (the contract's own
    /// `claimed <= w.amount` guard is the backstop), so a sustained rate costs
    /// gas rather than correctness: the seller submits `redeemMany` batches it
    /// never checked against the chain. A sustained non-zero rate means the
    /// chain RPC is rejecting or timing out the batch read — check the
    /// endpoint's `eth_call` response-size and gas ceilings against the read
    /// batch size. Operator-visible name:
    /// `decdn_redemption_reconcile_failures_total`.
    pub redemption_reconcile_failures: Counter,
    /// Buyer-side reclaim-sweep passes (`reclaim_once`) that failed — a failed
    /// buyer store read, a failed `getPool`/`reclaim` RPC (a `reclaim` send
    /// whose fate is unknown included, which may have mined), a receipt wait, an
    /// on-chain revert, or a failed store write when clearing the local record
    /// after a reclaim (#906). Each is otherwise only a single `warn!` per hourly
    /// sweep; a sustained rate means a closed pool's residual is not being
    /// recovered past its dispute deadline (check the gas wallet / RPC).
    /// Operator-visible name:
    /// `decdn_buyer_reclaim_failures_total`.
    pub buyer_reclaim_failures: Counter,
    /// Buyer-pool rows omitted from a successful store hydration because
    /// their persisted values could not be decoded. Counted once per skipped
    /// row per load attempt, so a persistent malformed row keeps the alert
    /// active while healthy rows continue through buyer maintenance. Operator-
    /// visible name:
    /// `decdn_buyer_pool_store_skipped_undecodable_records_total`.
    pub buyer_pool_store_skipped_undecodable_records: Counter,
    /// Background low-water top-ups (#1146) that landed: the node's buyer pool,
    /// whose remaining deposit had fallen below its 20% low-water mark, was
    /// re-funded to the working deposit, so sustained miss pulls to every provider
    /// keep flowing instead of silently stranding on a spent-down pool. The
    /// healthy signal of the auto-refill path. Operator-visible name:
    /// `decdn_buyer_topup_ok_total`.
    pub buyer_topup_ok: Counter,
    /// Background low-water top-ups (#1146) that did NOT cleanly land: the standing
    /// allowance re-approval failed, the `topUp` submission/receipt errored or
    /// reverted, OR the `topUp` landed on-chain but the local pool row vanished
    /// or rotated during the RPC, or the credit itself faulted (escrowed-but-untracked
    /// — `fund_pool` logs the tx at error! for reconcile). Folding the untracked case in here — rather than
    /// counting it as `buyer_topup_ok` — means an operator alerting on this metric
    /// sees stranded deposits. The refill is best-effort (the pool is simply left
    /// un-topped), but a sustained rate means the node's pool is not being refilled
    /// and pull-through to every provider degrades as its deposit drains (check the
    /// gas wallet / RPC / USDC balance). Operator-
    /// visible name: `decdn_buyer_topup_failure_total`.
    pub buyer_topup_failure: Counter,
    /// Funding `topUp`s whose nonce was spent with nothing escrowed, which the
    /// funding task answers with a fresh `topUp` (#2721). The node's seller
    /// redeemer signs `redeemMany` with the same key, so a redemption sent at
    /// the same moment takes the `topUp`'s nonce. No copy of the lost `topUp`
    /// can mine, so the task sends a fresh one at a later nonce, at most twice
    /// per funding call, and keeps the top-up slot meanwhile. Each retry ticks
    /// this once;
    /// a funding call that runs out of retries also ticks
    /// `decdn_buyer_topup_failure_total`. A sustained rate means the redeemer
    /// and the buyer contend for the key's nonces. Operator-visible name:
    /// `decdn_buyer_topup_nonce_lost_total`.
    pub buyer_topup_nonce_lost: Counter,
    /// Lane-store flushes that failed, on the timer, before a redemption or at
    /// shutdown. A record that does not encode stays in memory for the next
    /// flush. A storage fault on the timer stops the node, which exits with an
    /// error. Operator-visible name: `decdn_lane_flush_failures_total`.
    pub lane_flush_failures: Counter,
    /// Settlement ledger rows (#2598) that decoded from a landed `redeemMany`
    /// but could not be written to `settle.redb`. The redemption stands; the
    /// row is what `decdn node earnings` reads, so a non-zero rate means the
    /// earnings table silently trails the chain (disk full, store locked).
    /// Operator-visible name: `decdn_settlement_ledger_write_failures_total`.
    pub settlement_ledger_write_failures: Counter,
    /// Landed redemptions that produced no settlement ledger row (#2598) for a
    /// reason other than paying nothing: a receipt that does not decode or
    /// names no log index, or a recovered receipt whose block time the RPC
    /// could not supply.
    /// Each is also a `warn!`. Operator-visible name:
    /// `decdn_settlement_ledger_skipped_rows_total`.
    pub settlement_ledger_skipped_rows: Counter,
    /// `decdn_operator_registry_resync_failures_total`: registry re-reads
    /// (`getParticipatingNodes` and the by-address rows) that could not read chain state and kept the
    /// projections they already had. The participating set gates DHT `Store`
    /// admission, so a persistently failing re-read leaves it stale. Pairs
    /// with the liveness gauge below. Field has no `_total` suffix because the
    /// `OpenMetrics` encoder appends it.
    pub operator_registry_resync_failures: Counter,
    /// `decdn_participating_set_count` (#783): current cached participating
    /// set size, set on every registry read. A count holding flat while
    /// `decdn_operator_registry_last_resync_timestamp_seconds` stops
    /// moving means the cache is frozen, not that the network lost operators.
    pub participating_set_count: Gauge,
    /// `decdn_participating_set_by_region{node_region}`: participating
    /// operators per operator-declared region (ADR 001 § Node Region Metadata), the source of the
    /// reference network map. Each node's registry holds the whole network, so
    /// one scrape maps every active operator; aggregate across nodes with `max`,
    /// not `sum`. A region that drops to zero loses its series rather than
    /// exporting `0`, and the name is absent while no active operator has a
    /// valid region. Label values pass [`Region::parse`], so the ISO
    /// allowlist bounds cardinality and an unparsable on-chain `regionHint`
    /// never reaches a label. Like `streams_active{direction}`, this labels a
    /// dimension, not a reason split, so the sibling-counter convention does
    /// not apply.
    participating_set_by_region: Family<NodeRegionLabels, Gauge>,
    /// `decdn_participating_set_unknown_region`: participating operators whose
    /// `regionHint` is empty or not an accepted region code. With the
    /// per-region family it sums to the number of active operators after each
    /// registry read, which is `decdn_participating_set_count` when no two
    /// active operators claim one `NodeId`.
    pub participating_set_unknown_region: Gauge,
    /// `decdn_node_pull_attempts_total` (#831): node-to-node cache-miss pull
    /// orchestrations that found ≥1 candidate provider to try. Denominator for
    /// the success/corruption/unreachable rates below.
    pub node_pull_attempts: Counter,
    /// `decdn_node_pull_first_byte_seconds`: time to first byte of one paid
    /// node-to-node pull leg, from the start of its open (a dial included, when
    /// the node holds no warm connection to the peer) to the first bao bytes
    /// read off the upstream stream. One observation per leg. An adopted header
    /// handshake keeps the start of the handshake open, so its window includes
    /// the handshake. A leg that reads no bytes records nothing.
    #[default(Histogram::new(FIRST_BYTE_BUCKETS.to_vec()))]
    pub node_pull_first_byte_seconds: Histogram,
    /// `decdn_node_pull_success_total` (#831): pulls that delivered verified
    /// bytes from an upstream node.
    pub node_pull_success: Counter,
    /// `decdn_node_pull_no_providers_total` (#831): misses where discovery
    /// (DHT plus the origin-directory fallback) surfaced no provider — the blob
    /// is unavailable on the network, not a pull failure.
    pub node_pull_no_providers: Counter,
    /// `decdn_candidate_cache_hits_total` (#1165): cache-miss pulls whose
    /// candidate walk STARTED from a live ADR 001 §Candidate cache entry with
    /// at least one still-selectable provider. The DHT lookup and the discovery
    /// fan-out are skipped — unless every cached provider fails, in which case
    /// the same fetch either falls through to a fresh lookup and discovery (if
    /// attempt budget remains) or returns a clean miss (if the cached providers
    /// exhausted the budget first, the common case since an entry holds up to
    /// 10 providers but the budget is 3) — either way it stays counted here
    /// (the hit is "the cache had something worth trying", not "the cache
    /// delivered"). Field has no `_total` suffix because the `OpenMetrics`
    /// encoder appends it. With `candidate_cache_misses` this is the hit ratio
    /// the 30 s TTL (`DISCOVERY_ANSWER_TTL`) exists to buy; a ratio near zero means the TTL is shorter than
    /// the request inter-arrival time for hot blobs and the cache is pure
    /// overhead.
    pub candidate_cache_hits: Counter,
    /// `decdn_candidate_cache_misses_total` (#1165): cache-miss pulls that had
    /// to run a fresh DHT lookup and discovery. Counts an entry that was
    /// absent, expired, OR fully suppressed (every cached provider
    /// negative-cached, wedged, no longer participating, or otherwise
    /// unselectable), and on the ranged pull leg an entry whose providers do
    /// not cover every block of the blob (#2195) — all cost the same network
    /// work, which is what this measures.
    pub candidate_cache_misses: Counter,
    /// `decdn_open_collection_latency_seconds` (ADR 001 §Open response
    /// collection): the time from the start of the concurrent discovery opens,
    /// dials included, to the end of collection — the early stop once enough
    /// holders answer, or the drain of the open set, which `OPEN_CEILING`
    /// bounds per open. A round that sends no open records nothing. Each open
    /// round records one sample, so a ranged miss whose holders do not span the
    /// blob, and that then opens origin-directory candidates, records two
    /// (#2195).
    #[default(Histogram::new(OPEN_COLLECTION_BUCKETS.to_vec()))]
    pub open_collection_latency_seconds: Histogram,
    /// `decdn_dht_lookup_round_ceiling_total` (#1145 review): a `find_providers` lookup was
    /// TRUNCATED at `MAX_LOOKUP_ROUNDS` while still finding closer nodes.
    ///
    /// Not an error — the providers already found are usable and the pull proceeds with them
    /// — but not nothing either, and a bare `debug!` would be invisible at the
    /// project's default `RUST_LOG=info`, so it is a counter. The ceiling exists because
    /// discovery's worst case
    /// has to be FINITE for `PULL_THROUGH_OUTER_SLACK` to budget for it at all; the cost is
    /// that a lookup which needs more rounds silently returns a smaller candidate set.
    ///
    /// So a sustained rate means this node's round ceiling is too low for its network size:
    /// every lookup is cut short, and `MAX_PROVIDER_ATTEMPTS` is choosing from a worse set of
    /// providers than the DHT could have offered. Kademlia converges in `O(log n)` rounds, so
    /// this is the metric that says "your network outgrew the constant".
    pub dht_lookup_round_ceiling: Counter,
    /// `decdn_node_pull_corruption_total` (#831): an upstream served
    /// hash-mismatched bytes for a paid pull (Byzantine / buggy provider). A
    /// sustained nonzero rate means a peer is taking payment for wrong content;
    /// the cache engine rejects the bytes, but the USDC was still spent.
    pub node_pull_corruption: Counter,
    /// `decdn_node_pull_unreachable_total` (#831): a discovery open or pull to a
    /// candidate failed at the transport (scored [`Outcome::Unreachable`]).
    ///
    /// [`Outcome::Unreachable`]: decdn_reputation::Outcome::Unreachable
    pub node_pull_unreachable: Counter,
    /// `decdn_node_pull_pool_open_failures_total` (#831): a buyer
    /// `open_or_reuse_pool` failed before a pull could start. This is the
    /// node's own payment-side fault (gas, RPC, buyer store), NOT the
    /// provider's — a sustained rate means node→node buying is wedged. This is
    /// the *unlabeled total* across all causes; the
    /// `pool_open_failures_*_total` family below (#966) breaks the
    /// `openPool`-tx failures out by cause so an operator can tell a
    /// misconfiguration (`insufficient_deposit`) from infrastructure
    /// (`rpc_error`). It also covers store, open-task, capability-signing and
    /// lane-seed causes the by-reason family does not, so the two are not
    /// expected to sum equal. `decdn_buyer_lane_seed_failures_total` breaks the
    /// lane-seed refusals out.
    ///
    /// **One failure moves this counter once.** A site increments it if and only
    /// if it marks the error `OpenReported`, which is what stops the classifier
    /// in `node_origin` from restating a failure the open task already counted.
    /// Against `node_pull_attempts_total` this reads above 1.0 legitimately: a
    /// pull orchestration meters one attempt and may open a lane per candidate
    /// and per assembled run. A clean 2× ratio is the signature of a leg that
    /// meters without marking (#2072).
    pub node_pull_pool_open_failures: Counter,
    /// `decdn_pool_open_failures_insufficient_deposit_total` (#966): a buyer
    /// `openPool` tx reverted because the node's USDC balance/allowance could
    /// not cover the deposit, or the deposit was zero — either as requested, or
    /// as the balance delta actually received under a fee-on-transfer token.
    /// Both zero cases revert the same argument-less `ZeroAmount`, so this
    /// counter cannot separate them; the wallet balance is what distinguishes a
    /// misconfigured deposit from a token that shaved it. A token that reverts
    /// in the older `Error(string)` style lands here too, matched on its message
    /// rather than a custom-error selector. A *misconfiguration*
    /// signal either way — the fix is operator-side (fund the wallet, raise the
    /// configured deposit), not infrastructure. A plain counter
    /// field carries no label dimension (a labeled series would need a `Family`),
    /// so the issue's `{reason=…}` split is realized as
    /// three sibling counters (mirroring `dispatch_rejected_*`); the
    /// `reason` value is the field-name token. The `OpenMetrics` encoder appends
    /// the `_total` suffix.
    pub pool_open_failures_insufficient_deposit: Counter,
    /// `decdn_pool_open_failures_contract_revert_total` (#966): a buyer
    /// `openPool` tx reverted on-chain for a reason other than insufficient
    /// deposit (provider not active, a paused contract, a mined revert whose
    /// reason is not recoverable from the receipt). The deposit was not
    /// escrowed; the cause is on-chain state, not this node's wallet or RPC.
    pub pool_open_failures_contract_revert: Counter,
    /// `decdn_pool_open_failures_rpc_error_total` (#966): a buyer
    /// `openPool` submit or receipt wait failed at the transport layer (no
    /// revert data) — connectivity, a timed-out receipt, a nonce blip. A
    /// *transient infrastructure* signal; retrying typically clears it. Pair
    /// with the two reverting counters above to tell "operator under-funded the
    /// wallet" from "the RPC endpoint is flaky".
    pub pool_open_failures_rpc_error: Counter,
    /// `decdn_node_pull_too_large_total` (#840): a pull from a selected upstream
    /// ended at this node's `max_blob_size` cap on bytes held for one blob (#1895).
    /// The upstream's `total_bytes` claim plays no part.
    /// Like a pool-open failure this is a buyer-side policy decision, NOT
    /// necessarily provider misbehavior (the provider may legitimately serve
    /// larger blobs to nodes with a higher ceiling), so it does not tar the
    /// provider's reputation. A sustained rate
    /// means this node's ceiling is below the content it is trying to warm.
    pub node_pull_too_large: Counter,
    /// `decdn_node_pull_rate_above_ceiling_total` (#1375): an upstream signed a
    /// `StreamResponse` quoting a per-MB rate above this node's effective buyer
    /// ceiling (the configured `cache.max_rate_per_mb`, lowered by the
    /// serve-economics buy cap when one applies), so the buyer refused before
    /// paying any voucher. Sibling of [`Self::node_pull_too_large`]: a buyer-side
    /// policy decision that does NOT tar the provider, because the ceiling is this
    /// node's own policy. A sustained rate is the operator's signal that the
    /// upstreams it finds quote above what it is configured to pay.
    pub node_pull_rate_above_ceiling: Counter,
    /// `decdn_serve_economics_refused_total` (ADR 041): candidates existed for a
    /// cache-miss buy but every one quoted above this node's serve-economics buy
    /// ceiling, so the buyer declined an unprofitable relay rather than paying for
    /// bytes it cannot resell for a margin. Sibling of
    /// [`Self::node_pull_rate_above_ceiling`]: a buyer-side policy decision, so it
    /// does not tar the provider's reputation. The node still signs the client a
    /// `NotFound` for this — the pricing floor never reaches the wire — so a
    /// sustained rate is visible only here, and means this node's serve economics
    /// (or the market it is buying into) are too tight to relay profitably.
    ///
    /// The aggregate over both regime siblings below, mirroring the
    /// `pool_open_failures_*` shape: bumped on every refusal beside the regime
    /// counter, so a dashboard can rate the total and drill into the split.
    pub serve_economics_refused: Counter,
    /// `decdn_serve_economics_refused_warming_total` (ADR 041): the subset of
    /// [`Self::serve_economics_refused`] where the source still had warming
    /// allowance, so the ceiling was the market price `max(sell, amortized)` and
    /// the market itself is above it. Remedy: the market is too hot to relay
    /// into — there is no local config fix, so it is dashboard-only. See
    /// [`ServeEconomicsRegime`].
    pub serve_economics_refused_warming: Counter,
    /// `decdn_serve_economics_refused_amortized_total` (ADR 041): the subset of
    /// [`Self::serve_economics_refused`] where the source's warming allowance was
    /// spent (or warming is off), so the ceiling was already the amortized floor.
    /// Remedy: this node's own sell rate or margin config is too tight. A rising
    /// split toward this regime is the operator-actionable one, and the one the
    /// reference `DecdnServeEconomicsTooTight` alert fires on. See
    /// [`ServeEconomicsRegime`].
    pub serve_economics_refused_amortized: Counter,
    /// `decdn_node_pull_timeout_total` (#857): a buyer→upstream pull hit one of this node's
    /// own deadlines. Like a pool-open failure this is a buyer-side condition (a possibly
    /// mis-sized local budget), NOT evidence the provider is unreachable, so it does NOT tar
    /// the provider's local reputation. Distinct from `node_pull_through_timeouts` (the
    /// delivery handler's own serving deadline).
    ///
    /// It fires on **two** budgets, and they have different remedies (#1145 review):
    ///
    /// - the STREAM-OPEN stage exceeding `node_pull_timeout_sec`; and
    /// - a pull that has received no first byte within `node_pull_stall_window_sec`. Before
    ///   the first chunk, the throughput floor is measuring the server's time-to-FIRST-byte,
    ///   which scales with blob size (the serve path materialises the whole bao encoding
    ///   before it can emit chunk #1) — so it is our deadline, not the peer's fault, and it
    ///   lands here rather than on `node_pull_stalled_total`.
    ///
    /// A sustained rate therefore means one of those two is too tight for the upstreams this
    /// node selects — and for the large-blob case it is `node_pull_stall_window_sec`, not
    /// `node_pull_timeout_sec`, that wants raising.
    ///
    /// The peer is not scored, but it IS suppressed briefly: see `REFUSAL_SUPPRESSION_TTL`.
    /// Exonerating a peer and ignoring it are different things, and a peer that accepts a
    /// stream and then says nothing lands here.
    pub node_pull_timeout: Counter,
    /// `decdn_node_pull_voucher_rejected_total` (#857): an upstream rejected a
    /// voucher this node presented mid-pull (an amount or bytes regression, a
    /// spent capability cap, or a voucher addressed to the wrong pool or
    /// provider). This is the node's own payment-side fault, NOT the provider's,
    /// so it does NOT tar the provider's reputation. A sustained rate means this
    /// node's buyer lanes are drifting out of sync with what upstreams accept.
    pub node_pull_voucher_rejected: Counter,
    /// `decdn_node_pull_pool_wedged_total` (#1145 review): an upstream rejected our
    /// voucher on terms this lane cannot recover from, while the pool's deposit is STILL
    /// ESCROWED — an amount or bytes regression, a spent capability cap, an expired
    /// capability, or a voucher addressed to the wrong pool or provider.
    ///
    /// The pool row is KEPT (it is the only thing that can still reclaim the deposit) and
    /// the PROVIDER is suppressed for a fixed one-hour window. The deposit is not
    /// stranded: it is shared across every lane, so it stays available to every other
    /// provider throughout, and the pool has no expiry of its own to wait on.
    ///
    /// **A sustained rate is a provider this node keeps failing to pay.** A spike means
    /// buyer watermarks are drifting out of sync with what upstreams have committed — the
    /// desync tracked in #1122 — and the deposit sizing and pool count should be reviewed
    /// alongside it. One tick costs an hour of that provider's capacity, not the deposit.
    pub node_pull_pool_wedged: Counter,
    /// `decdn_node_pull_refused_total` (#1144): a selected upstream refused
    /// delivery, in its `StreamResponse` or in a later `StreamError`. Counts every
    /// wire class, and none of them tars the provider's reputation. It is not
    /// split by class (a labeled series would need a `Family`). Most refusals
    /// are honest and benign: a `NotFound` is simply a healthy-but-empty node, so
    /// a sustained rate here usually means content discovery is steering this node
    /// at upstreams that do not hold the blob — not that the upstreams are bad.
    pub node_pull_refused: Counter,
    /// `decdn_node_pull_refused_unattributable_total` (#1520): the subset of
    /// [`Self::node_pull_refused`] whose wire code this node cannot pin on the
    /// upstream — `NotFound` and `Unfunded`, i.e.
    /// `decdn_client::Cause::Refused(RefusalCause::Transient)`.
    /// Those briefly suppress the `(peer, hash)` pair without touching reputation,
    /// except a `NotFound` on a node-origin leg, at the open or mid-stream, which is
    /// backpressure and suppresses nothing unless it outlasts the wait budget (#2178).
    ///
    /// Split out because it is the shape a *buyer-side* misconfiguration takes:
    /// `Unfunded` is what a seller signs when it refuses OUR pool for its
    /// deposit, and `NotFound` when our signer sits at its floor cap, so a node
    /// whose own deposit is too small to buy anything sees 100% of its pulls
    /// refused here.
    ///
    /// Read it with one caveat: `NotFound` also carries the PEER's load shed,
    /// which the code respects rather than punishes. So a network-wide load event
    /// drives this ratio to ~1 for a reason no local change fixes. A rate
    /// approaching `node_pull_refused` therefore means "nobody is serving me",
    /// which is *usually* local (deposit, binding) but is worth confirming against
    /// peer health first; a small fraction is the healthy "that peer did not
    /// have it".
    pub node_pull_refused_unattributable: Counter,
    /// `decdn_node_upstream_rate_limited_total` (#1986): a discovery open or pull
    /// to a candidate was shed at the transport with `APP_ERR_RATE_LIMITED`
    /// (`0x10`, ADR 005 § Application error codes) — the upstream's connection
    /// limiter, request limiter, or per-connection stream cap refused the work, or
    /// the upstream ended a stalled stream or connection, under load or on a low
    /// disk (ADR 005 § Stalled streams). The transport-level twin of a load-shed `NotFound`
    /// refusal, treated the same way: NO reputation outcome is recorded, and the
    /// `(peer, hash)` pair is suppressed for the short refusal TTL except on a
    /// node-origin leg, where the shed is backpressure (#2178). So this is the
    /// only trace the event leaves at the default `RUST_LOG=info`.
    ///
    /// A sustained rate is peer-side load, not a local fault — but a rate that
    /// tracks `node_pull_unreachable` is worth a look: a `global-full` shed skips
    /// the upstream's close ack-wait and can still arrive as a bare drop, which
    /// lands in the unreachable counter instead of here.
    pub node_upstream_rate_limited: Counter,
    /// `decdn_node_upstream_timestamp_rejected_total`: a discovery open or pull to a
    /// candidate was refused at the transport with `APP_ERR_TIMESTAMP_SKEW`
    /// (`0x04`, ADR 005 § Application error codes): the upstream found this
    /// node's request `timestamp_us` more than 30 seconds from its own clock.
    /// NO reputation outcome is recorded, and the `(peer, hash)` pair is
    /// suppressed for the short refusal TTL, as for a rate-limit shed. A
    /// value that rises with every upstream pull means this node's clock is
    /// wrong. A value that one upstream alone causes means that upstream's
    /// clock is wrong. The matching `warn!` line is throttled.
    pub node_upstream_timestamp_rejected: Counter,
    /// `decdn_node_pull_backpressure_backoffs_total` (#2178): a pull lane's
    /// upstream refused a stream, or ended it, for backpressure (`NotFound` or a
    /// transport rate-limit), and the pull held the upstream off for one
    /// backoff wait to ask it again instead of dropping it. The common cause is
    /// a load shed at the upstream: the refusal clears as its load drains.
    ///
    /// Each tick is one wait, and each follows one refusal already counted
    /// in `node_pull_refused_unattributable` or `node_upstream_rate_limited`. A
    /// sustained rate most often means an upstream too loaded for the
    /// concurrency this node's clients drive through it.
    pub node_pull_backpressure_backoffs: Counter,
    /// `decdn_node_pull_backpressure_exhausted_total` (#2178): a pull's holder
    /// kept refusing for backpressure through the whole wait budget, so the
    /// pull dropped it. When no other holder covers its range, the pull ends
    /// short and every serve stream attached to it is truncated. The holder is
    /// suppressed for the hash for the short refusal TTL, and a `warn!` names
    /// it.
    ///
    /// Zero is the expected value. A non-zero rate means a refusal that waiting
    /// does not clear: a holder whose overload never drains, or one of the
    /// refusals the seller collapses onto `NotFound` that is not backpressure
    /// at all.
    pub node_pull_backpressure_exhausted: Counter,
    /// `decdn_node_pull_leg_no_progress_total` (#2194): a pull leg streamed and
    /// finished cleanly, yet moved neither the gap's paid frontier nor the store's
    /// delivered frontier. The drive ends the gap rather than re-open and re-pay the
    /// same range. An upstream leg is not scored: its `(peer, hash)` pair is
    /// suppressed briefly and the run re-plans onto another source. A `warn!` names
    /// the range, both frontiers and the lane's paid wire since the leg opened.
    ///
    /// Zero is the expected value. A tick means this node's store did not keep a
    /// leg's bytes, its ledger did not record the leg's payment, or the upstream
    /// ended the stream without taking the leg's final proof.
    pub node_pull_leg_no_progress: Counter,
    /// `decdn_node_pull_stalled_total` (#1797): an upstream's throughput fell below the
    /// floor mid-stream — the bytes across `node_pull_stall_window_sec` dropped under
    /// `node_pull_min_throughput_bps` — so the pull was abandoned after at least one byte had
    /// arrived. Split from `node_pull_timeout` (the same abort before the first byte) only as
    /// a metric: BOTH are requester-local policy and neither tars the provider's reputation,
    /// because a sub-floor stream may be slow for reasons the peer cannot be blamed for and a
    /// throughput signal is spoofable. A sustained rate points at flaky upstreams or a
    /// `node_pull_min_throughput_bps` too high (or `node_pull_stall_window_sec` too tight)
    /// for the network.
    pub node_pull_stalled: Counter,
    /// `decdn_node_pull_local_fault_total` (#1145 review): a pull failed for a reason
    /// that is OURS — a broken signer, an encode fault, a bad range computation, an
    /// unusable deadline config, a buyer pool open this node's own state defeated
    /// (an unreadable or unwritable buyer pool store, a poisoned open lock, a panicked open
    /// task, a wallet that cannot fund a deposit; #1560), or a cache store that cannot
    /// take the pulled bytes (a full or read-only disk, a cache code bug; #2286) — and
    /// the upstream was exonerated.
    ///
    /// The only counter here that says nothing about the network. Any sustained rate is
    /// an emergency: a node that cannot sign a voucher or store a byte cannot complete a
    /// pull, so every pull it attempts will fail. These failures land here, not on the
    /// honest providers the node tries: scored against them, they would show as a node
    /// steadily blaming a healthy network in its own reputation scores.
    ///
    /// Counted PER CANDIDATE, not per request: one node-wide fault moves this by up to
    /// `MAX_PROVIDER_ATTEMPTS` for a single client request, because the walk tries each
    /// candidate and fails identically on all of them. Read the rate, not the absolute,
    /// and do not infer the number of affected requests from it.
    pub node_pull_local_fault: Counter,
    /// `decdn_node_pull_pool_open_pending_total` (#1143): a buyer pool open
    /// was still in flight when the per-candidate budget expired, so the pull moved
    /// to the next candidate while the open continued in the background.
    ///
    /// NOT a failure — kept separate from `node_pull_pool_open_failures` because
    /// the diagnosis is different: a failure says the tx reverted or the wallet is
    /// under-funded, whereas this says the open is simply *not done yet*. It scores no
    /// reputation: a wedged open is our lane, not evidence about the peer.
    ///
    /// # Two distinct causes, one counter
    ///
    /// 1. the node's own chain lane (a slow L2, a stuck nonce) is slower than
    ///    `POOL_OPEN_CALLER_BUDGET` — the interesting one; and
    /// 2. a boot or idle **reconcile** holds the provider's open slot.
    ///
    /// The verdict is the same for both — try the next candidate, score nothing — which
    /// is why they share a counter. But the *diagnosis* is not: reconcile runs at every
    /// boot, so a restart produces a burst here that means nothing is wrong. Read a
    /// sustained rate as a chain-lane signal only once it outlives a restart.
    pub node_pull_pool_open_pending: Counter,
    /// `decdn_node_pull_progress_persist_failures_total` (#852): a pull paid ≥1
    /// voucher but persisting the buyer lane's resume watermark
    /// (`record_progress`) failed. The bytes were delivered, but the lane's
    /// stored `bytes`/`amount` now lags what the upstream accepted. The next
    /// reuse of this lane signs from that stale anchor; the upstream rejects it
    /// with its watermark bundle and the ledger reseeds from that, so each reuse
    /// costs one rejected voucher. A sustained rate means the buyer store is
    /// failing writes.
    pub node_pull_progress_persist_failures: Counter,
    /// `decdn_node_pull_progress_dropped_total` (#1145 review): a pull paid ≥1
    /// voucher, but by the time the watermark was written the node's pool had
    /// been replaced by a newer open — so the write was skipped rather than clobber
    /// the replacement, and that voucher's progress is gone.
    ///
    /// Sibling of `node_pull_progress_persist_failures_total`, which only counts the
    /// `Err` path; this is the `Ok`-but-dropped path, which is otherwise invisible.
    /// The rare benign case is a pool replaced mid-pull. A *sustained* rate means
    /// a `pool_id`-plumbing bug, and every tick is real USDC whose watermark was
    /// discarded — so this is the counter to alert on, not just to look at.
    pub node_pull_progress_dropped: Counter,
    /// `decdn_node_pull_progress_superseded_total` (#1145 review): a pull's watermark write was
    /// REGRESSED because a CONCURRENT pull on the same shared lane ledger had already
    /// persisted a higher (correct) watermark. Benign and EXPECTED under the shared
    /// `BuyerLedgers` — concurrent pulls on one lane are routine — because the monotonic
    /// store keeps the winner's higher value, so no voucher is lost. Split from
    /// `node_pull_progress_persist_failures_total` (a real store-write failure that leaves the
    /// watermark lagging) so ordinary settle races do not drown out a genuine persist fault.
    pub node_pull_progress_superseded: Counter,
    /// `decdn_node_pull_recovery_step_total` (#1530): a node→node miss fill ran a
    /// funding recovery step (ADR 003 § Funding recovery) that funds the next
    /// pass: every candidate refused this node's funding, so the step topped the
    /// buyer pool up, opened a new pool in place of one that accepts no more
    /// funds, or settled a pool that already holds its working deposit while the
    /// upstreams catch up.
    ///
    /// Expected to be RARE once `buyer_working_deposit_micro_usdc` is sized for the
    /// blobs this node pulls: the low-water refill should refill a
    /// pool long before a fill runs it dry. A sustained rate means the working
    /// deposit is too small for the blob sizes in play, and every tick is a
    /// transaction plus a settlement wait a client sat through.
    ///
    /// Distinct from `decdn_buyer_topup_ok_total`, which counts on-chain top-ups from
    /// BOTH legs: this one isolates the recovery step, so the low-water refill's
    /// routine traffic cannot hide it.
    pub node_pull_recovery_step: Counter,
    /// `decdn_node_pull_recovery_step_refused_total` (#1530): a fill's funding
    /// recovery step had no way to fund the next pass: the working deposit is
    /// zero (funding off), the top-up landed nothing, the funding
    /// transaction failed (allowance, revert, RPC, or a mined `topUp` the local
    /// pool row could not credit), or the top-up slot is held for an
    /// unconfirmed `topUp` (`decdn_buyer_topup_unresolved` reads 1, and no
    /// transaction is sent), or the top-up slot holds a `topUp` for another
    /// pool (no transaction is sent).
    ///
    /// A failed funding transaction also ticks `decdn_buyer_topup_failure_total`.
    pub node_pull_recovery_step_refused: Counter,
    /// `decdn_node_pull_through_timeouts_total` (#831): cache-miss pull-through
    /// attempts the delivery handler abandoned at its deadline. Distinguishes a
    /// slow/wedged upstream from a genuine miss (both otherwise return
    /// `NotFound`) on the buffered node→node pull.
    pub node_pull_through_timeouts: Counter,
    /// `decdn_node_pull_through_errors_total` (#831): faults of the node's own
    /// origin (not clean misses) hit while it opens a missed blob. Covers an
    /// own-origin presence fault at open, and a memoised presence whose size
    /// proof cannot be read back. A fault ends
    /// the open as `InternalError` (wire `Declined`) unless a later tier
    /// serves the request. A ranged own-origin read that faults after the
    /// open counts on `decdn_cache_origin_range_faults_total` instead.
    pub node_pull_through_errors: Counter,
    /// `decdn_node_pull_through_window_paused_total` (#856): times the
    /// credit-paced serve loop paused the upstream pull because the pull
    /// frontier reached the downstream lane's paid frontier plus
    /// `PULL_AHEAD_BYTES` (ADR 003 § Credit Window) and it waited for the
    /// downstream proof to clear. A fill of an own-origin blob larger than
    /// `max_blob_size` also pauses 8 MiB past delivery, whatever the client paid,
    /// until the client reads. A high rate is benign (the pacer is doing its job
    /// bounding unpaid pull and pass-through memory); a flat zero under real
    /// pull-through traffic means the bound never binds.
    pub node_pull_through_window_paused: Counter,
    /// `decdn_node_pull_through_min_draw_waits_total` (#2061): times the
    /// credit-paced serve loop paused the upstream pull because the lane's
    /// credit opened room, but less than the minimum draw of half a chunk
    /// (`MIN_CREDIT_DRAW`), and
    /// no serve leg was parked at the pull's frontier. Each draw opens a new
    /// upstream request, so the pause batches the room into fewer, larger draws.
    /// A high rate is benign; it grows with the number of vouchers per draw.
    pub node_pull_through_min_draw_waits: Counter,
    /// `decdn_node_pull_through_wait_seconds`: how long one window-paced pause
    /// (window full or minimum draw) held the upstream pull before a downstream
    /// payment, delivery progress or a parked serve leg released it, or its leg
    /// cancelled it. One observation per pause.
    /// Most pauses end within a voucher round trip; a tail near the top bucket
    /// means a client that stops paying or reads slowly, or a pacing regression
    /// that parks the pull with no serve leg left to wake it. A pause past
    /// `PULL_WAIT_WARN_AFTER` (45 s) also logs a warning, or a debug line for a
    /// fill that waits for its client to read.
    #[default(Histogram::new(FIRST_BYTE_BUCKETS.to_vec()))]
    pub node_pull_through_wait_seconds: Histogram,
    /// `decdn_node_pull_through_client_abandoned_total` (#856): credit-paced
    /// serves the requesting client dropped or underpaid mid-pull, so the node
    /// aborted the upstream pull and abandoned the partial fill. The per-request
    /// loss is bounded to `PULL_AHEAD_BYTES` of unpaid pull; a sustained rate
    /// flags a leech.
    /// A node-side fault on the serve leg is not an abandon: it counts on
    /// `decdn_serve_stream_node_fault_total` only. Nor is an owed chunk that passes
    /// its proof-wait ceiling while its connection still sends: a slow path or a
    /// busy sibling stream can cause that, and the stream ends on the declined or
    /// abandoned serve reason counter only. Every abandon here also ends the
    /// inbound stream on one serve reason counter: a spent per-chunk proof budget
    /// on `decdn_serve_stream_proof_budget_exhausted_total`, a rejected voucher on
    /// `decdn_serve_stream_voucher_rejected_total`, and a client that drops on
    /// `decdn_serve_stream_client_declined_total` before it pays or
    /// `decdn_serve_stream_client_abandoned_total` after.
    pub node_pull_through_client_abandoned: Counter,
    /// `decdn_node_pull_through_upstream_verify_failed_total` (#856/#915): a
    /// serve-miss pull ingested upstream bytes that failed bao verification against
    /// the content root (ADR 038) — a chunk group rejected mid-stream (the
    /// bait-and-switch case), a whole-blob root mismatch, or an over-delivery past
    /// the promised wire. The partial fill is never promoted, the
    /// upstream is scored `Corruption`, and the
    /// client's own bao decoder rejects the forwarded bytes. Distinct from
    /// `node_pull_corruption` (the buffered orchestration's own check). A sustained
    /// rate means clients are being served
    /// corrupt-upstream bytes through this node. Field has no `_total` suffix
    /// because the `OpenMetrics` encoder appends it.
    pub node_pull_through_upstream_verify_failed: Counter,
    /// `decdn_local_outboard_serves_total` (#1130): times the node served a
    /// cache miss by streaming straight from its own configured origin
    /// (http/s3/fs) into the paying client while filling the local cache store
    /// beside it — the stream-while-store path, entered when the origin
    /// publishes a `.meta` that verifies. Incremented once per entry
    /// into `serve_via_backend_origin`, before any admission guard, so it also
    /// counts requests this tier later rejects (deposit/leech/size) — it marks
    /// which SERVE TIER fired, not whether the fill ultimately succeeded. Every
    /// request shape enters it: a whole blob, a bounded range, a resumed tail.
    /// A fill that faults counts on `decdn_cache_origin_range_faults_total`.
    pub local_outboard_serves: Counter,
    /// `decdn_serve_cache_hit_total`: paid serves the blob-availability gate
    /// classified as servable from a COMPLETE locally-held blob, before any fill
    /// tier runs. One bump per request the gate classifies, in
    /// `handlers::client::dispatch`.
    ///
    /// Counted BEFORE the load-shed admission call, so a shed refusal still
    /// records the availability decision it refused. That keeps the hit rate a
    /// property of the store rather than of the node's current pressure — a
    /// node shedding hard would otherwise report a hit rate that collapses
    /// exactly when an operator most needs to read it.
    ///
    /// This family is the node's cache hit rate: the cache engine serves every
    /// blob by range through `export_bao_range_stream` and keeps no hit counter
    /// of its own, so the serve path classifies availability here.
    ///
    /// Sibling of `serve_cache_partial_hit` and `serve_cache_miss`. At most one
    /// of the three is bumped per request, and two requests that reach
    /// `serve_audit` bump none: a withdrawn hash (operator evict or corruption
    /// quarantine) is refused for `withdrawn`, and a `serve_audit` store
    /// fault is refused for `internal_error`. Neither is an availability class — one
    /// is a refusal, the other is the store failing to answer — so the ratio's
    /// denominator deliberately excludes both. Field has no `_total` suffix
    /// because the `OpenMetrics` encoder appends it.
    pub serve_cache_hit: Counter,
    /// `decdn_serve_cache_partial_hit_total`: paid serves admitted from a blob
    /// that is not `Complete` but whose held chunk groups already cover the
    /// requested span (#1506). Counted apart from `serve_cache_hit` because the
    /// two answer different questions — this one is the payoff of the
    /// range-keyed partial-holder advertisement a node makes in its open
    /// answers and the DHT, and folding it into the plain hit would hide
    /// whether that mechanism carries any traffic. Both are hits for hit-rate
    /// purposes.
    pub serve_cache_partial_hit: Counter,
    /// `decdn_serve_cache_miss_total`: paid serves the gate could not satisfy
    /// from locally-held bytes. Counts the ADMISSION decision and nothing
    /// downstream of it — a fill tier may never run at all, because the bump
    /// precedes the participating-requester rule and admission (the load-shed gate, the funding
    /// gates and the deposit gate) that every fill is gated on. A participating
    /// requester, a shed refusal, a deposit refusal and an unbound request
    /// therefore all count here having filled nothing. Where a tier does run and satisfies the
    /// blob, the request still counts here; the refusal siblings
    /// (`serve_stream_rejected_*`) say whether it ended in a refusal.
    ///
    /// Also absorbs one non-absence: `partial_hit_size` resolves the local
    /// bitfield with `.ok()?`, so a store fault while answering "do my held
    /// ranges cover this span?" reads as "they do not" and lands here. That is
    /// the conflation the `serve_audit` `Err` arm exists to avoid one branch
    /// earlier, and it bounds how clean a reading of this counter can be.
    pub serve_cache_miss: Counter,
    /// `decdn_serve_first_byte_hit_seconds`: time to first byte of a paid serve
    /// the availability gate classed as a hit (complete or partial), from the
    /// decoded request to the first `ChunkData` frame written. It measures this
    /// node's latency only. A hit answers before funding admission and waits
    /// for the payer's first proof; the clock leaves that wait out
    /// (`FirstByteClock`). The admission after the proof stays in: the
    /// load-shed admit and the `getPool` and `getAuthorization` chain reads on a
    /// view miss. A stream that ends before any frame records nothing: a
    /// refusal, a reset, or an empty blob. The value does not depend on blob
    /// size, so a latency SLO can use it. Sibling of
    /// `serve_first_byte_miss_seconds` on the cache-class axis, because a slow
    /// hit and a slow miss have different remedies.
    #[default(Histogram::new(FIRST_BYTE_BUCKETS.to_vec()))]
    pub serve_first_byte_hit_seconds: Histogram,
    /// `decdn_serve_first_byte_miss_seconds`: time to first byte of a paid serve
    /// the availability gate classed as a miss — the same window as
    /// `serve_first_byte_hit_seconds`, which here also covers the upstream or
    /// origin fill that produces the first frame. A pull-through miss runs
    /// discovery and the upstream handshake before it answers. Every miss
    /// admits at the payer's first proof, as a hit does, and the clock leaves
    /// its wait for that proof out. The availability
    /// gate sets the class, not the serve loop: a buffered fill serves through
    /// the cache-hit delivery loop and still records here. The window-paced
    /// fill streams its first frame early. A buffered fill completes the whole
    /// blob before its first frame, so on that tier the value grows with blob
    /// size.
    #[default(Histogram::new(FIRST_BYTE_BUCKETS.to_vec()))]
    pub serve_first_byte_miss_seconds: Histogram,
    /// `decdn_serve_admission_seconds`: the first phase of a paid serve's time
    /// to first byte, from the decoded request to the tier pick that classes the
    /// serve a hit or a miss. It covers the timestamp and binding checks, the
    /// chain-staleness and deny gates, and the availability audit. It holds no
    /// funding admission and no chain read: every serve admits at the payer's
    /// first proof, in the first-frame phase. The class is unknown until the tier pick, so
    /// this phase has no hit/miss siblings. Records only for a stream that
    /// writes its first frame, so the three phase histograms and the total
    /// share one population.
    #[default(Histogram::new(FIRST_BYTE_BUCKETS.to_vec()))]
    pub serve_admission_seconds: Histogram,
    /// `decdn_serve_signer_auth_cached_total`: admit-path signer confirms the
    /// signer-auth cache answered, with no `getAuthorization`. A held read of
    /// either kind, `Registered` or `Unregistered`, answers while it is younger
    /// than `POOL_REFRESH_INTERVAL` (30 s). With its two siblings
    /// (`first_read`, `reread`) it sums to every admit-path signer confirm.
    pub serve_signer_auth_cached: Counter,
    /// `decdn_serve_signer_auth_first_read_total`: admit-path signer confirms for
    /// a `(pool, signer)` the node holds no read of: a new signer, or one
    /// evicted from the bounded cache. Each waits on a batched
    /// `getAuthorizations` read; concurrent confirms for one pair in one batch
    /// share one read.
    pub serve_signer_auth_first_read: Counter,
    /// `decdn_serve_signer_auth_reread_total`: admit-path signer confirms that
    /// re-read a `(pool, signer)` whose held read is older than
    /// `POOL_REFRESH_INTERVAL`. Each waits on a batched `getAuthorizations`
    /// read.
    pub serve_signer_auth_reread: Counter,
    /// `decdn_serve_response_hit_seconds`: the response phase of a paid hit,
    /// from the tier pick to the signed `StreamResponse` written. It covers the
    /// size proof, the coverage and the signature. A hit admits at the payer's
    /// first proof, so this phase holds no load-shed admit and no chain read.
    #[default(Histogram::new(FIRST_BYTE_BUCKETS.to_vec()))]
    pub serve_response_hit_seconds: Histogram,
    /// `decdn_serve_response_miss_seconds`: the response phase of a paid miss,
    /// from the tier pick to the signed `StreamResponse` written. It covers the
    /// own-origin size and range probes. On a pull-through miss it also covers
    /// the load-shed admit, the funding gates with their chain reads and the
    /// pre-spend deposit gate. On a node-to-node fill it also covers the
    /// upstream discovery, pool open and handshake. A buffered fill imports the
    /// whole blob in this phase. Sibling of `serve_response_hit_seconds`.
    #[default(Histogram::new(FIRST_BYTE_BUCKETS.to_vec()))]
    pub serve_response_miss_seconds: Histogram,
    /// `decdn_serve_first_frame_hit_seconds`: the first-frame phase of a paid
    /// hit, from the `StreamResponse` written to the first `ChunkData` frame
    /// written, less the wait for the payer's first proof, which is the
    /// payer's time. It covers funding admission at that proof (the load-shed
    /// admit, and the chain reads on a view miss) and the read and encode of
    /// the whole first frame.
    #[default(Histogram::new(FIRST_BYTE_BUCKETS.to_vec()))]
    pub serve_first_frame_hit_seconds: Histogram,
    /// `decdn_serve_first_frame_miss_seconds`: the first-frame phase of a paid
    /// miss, from the `StreamResponse` written to the first `ChunkData` frame
    /// written. An own-origin serve runs funding admission at the payer's first
    /// proof, and the phase leaves out its wait for that proof. A pull-through
    /// miss is admitted before it answers. On a window-paced fill the phase
    /// covers the pull leg filling the whole first frame from upstream or
    /// origin.
    #[default(Histogram::new(FIRST_BYTE_BUCKETS.to_vec()))]
    pub serve_first_frame_miss_seconds: Histogram,
    /// Paid-delivery (`serve_stream`) requests refused because the node
    /// withdrew the blob: an operator evict or a corruption quarantine with no
    /// blacklist entry behind it (#279). One `Counter` per
    /// reason — like the `dispatch_rejected_*` convention — because a plain counter
    /// field carries no label dimension, and the wire `StreamError` deliberately
    /// conflates the three `NotFound` reasons (`cache_miss`, `unknown_lane`,
    /// `owner_mismatch`) (#876). Signed as `Declined`. Not a compliance risk: a
    /// sustained rate means frequent operator evicts or corrupt stored bytes.
    /// Visible name: `decdn_serve_stream_rejected_withdrawn_total`.
    pub serve_stream_rejected_withdrawn: Counter,
    /// `serve_stream` requests refused because the blob is absent and
    /// pull-through was unavailable or failed to fill it, or because the own-origin
    /// range probe after a deferred admission finds the range unusable. A miss on a request
    /// with no lane in the pool counts here too: the node does not pull for it.
    /// So does a miss for a participating operator, for which pull-through does
    /// not run, and a pull-through fill that finds no upstream or cannot run.
    /// Wire class `NotFound` (ADR 005 § Open-time refusal classes). Visible name:
    /// `decdn_serve_stream_rejected_cache_miss_total`.
    /// A deferred admission (ADR 005 § Admission) sends the refusal as a
    /// `StreamError` after the signed answer, not as a signed `ok: false`.
    pub serve_stream_rejected_cache_miss: Counter,
    /// `serve_stream` requests refused because their `payment_pool` names a
    /// pool this node does not accept (ADR 005 § Payment pool routing). Signed
    /// `Declined` with the accepted pools listed, at admission, before any pool
    /// read. A requester that follows that `payment_pools` hint adds none.
    /// Visible name:
    /// `decdn_serve_stream_rejected_unaccepted_pool_total`.
    pub serve_stream_rejected_unaccepted_pool: Counter,
    /// `serve_stream` requests refused by a local store fault (`has`/`inspect`
    /// error, a present blob reporting no size, or a faulted own-origin range
    /// probe after a deferred admission), or by a fill that faults on this
    /// node's own side. Wire class `Declined`, never an absence. A sustained
    /// rate points to a local store or backend problem. Visible name:
    /// `decdn_serve_stream_rejected_internal_error_total`.
    /// A deferred admission (ADR 005 § Admission) sends the refusal as a
    /// `StreamError` after the signed answer, not as a signed `ok: false`.
    pub serve_stream_rejected_internal_error: Counter,
    /// `serve_stream` requests refused on an unknown / never-opened lane, for a
    /// blob the node holds or a fill lands. A request with no lane for an absent
    /// blob counts on `cache_miss`. Wire-indistinguishable from
    /// `cache_miss`/`owner_mismatch` (all `NotFound` on the wire to avoid leaking
    /// lane existence), so this server-side counter is the only place the
    /// distinction lives. Visible name:
    /// `decdn_serve_stream_rejected_unknown_lane_total`.
    /// A deferred admission (ADR 005 § Admission) sends the refusal as a
    /// `StreamError` after the signed answer, not as a signed `ok: false`.
    pub serve_stream_rejected_unknown_lane: Counter,
    /// `serve_stream` requests refused because they carry no verified client
    /// binding, so they cannot name a lane (#327). A binding for a signer with no
    /// lane counts as `unknown_lane` when the node holds the blob, and as
    /// `cache_miss` when it does not. Wire class `NotFound`, so a client cannot
    /// learn which lanes exist. Visible name:
    /// `decdn_serve_stream_rejected_owner_mismatch_total`.
    /// A deferred admission (ADR 005 § Admission) sends the refusal as a
    /// `StreamError` after the signed answer, not as a signed `ok: false`.
    pub serve_stream_rejected_owner_mismatch: Counter,
    /// `serve_stream` requests reset because the client binding failed to
    /// verify: the signature is invalid, or it recovers a different address
    /// than the one claimed. No signed response is sent. Any peer can cause
    /// these, so the matching `warn!` is throttled; this counter records every
    /// event. Visible name:
    /// `decdn_serve_stream_rejected_bad_binding_total`.
    pub serve_stream_rejected_bad_binding: Counter,
    /// `serve_stream` requests reset because the request's `timestamp_us`
    /// differs from this node's clock by more than
    /// [`crate::handlers::timestamp_skew::MAX_REQUEST_TIMESTAMP_SKEW_US`].
    /// The reset code is `TIMESTAMP_SKEW`. No signed response is sent, because
    /// every signed body echoes that timestamp. The throttled `warn!` names the
    /// peer: if one peer causes most refusals, that peer's clock is wrong; if
    /// the counter rises with every inbound request, this node's clock is
    /// wrong. Visible name:
    /// `decdn_serve_stream_rejected_timestamp_skew_total`.
    pub serve_stream_rejected_timestamp_skew: Counter,
    /// `serve_stream` requests refused before any bytes are served because the
    /// requesting pool's remaining deposit could not cover what the node
    /// would front at its rate. **Four** gates bump
    /// this, and each asks whether the pool's `remaining − M` covers the
    /// request's aligned span, capped at one chunk: the pre-fill gate before any
    /// fill tier, the pull-through tier's gate before it fronts origin egress or
    /// upstream USDC, the direct-serve admission gate, and the post-fill gate on
    /// the landed blob's size. Neither this series nor the shared log line names
    /// the gate.
    /// Wire class `Unfunded`: every guard runs past the lane-ownership proof, so
    /// its audience is the proven requester (ADR 005 §Open-time refusal classes).
    /// Visible name: `decdn_serve_stream_rejected_insufficient_deposit_total`.
    /// A deferred admission (ADR 005 § Admission) sends the refusal as a
    /// `StreamError` after the signed answer, not as a signed `ok: false`.
    pub serve_stream_rejected_insufficient_deposit: Counter,
    /// Delivery refused at admission because a wired `PoolView` could not confirm
    /// the pool on-chain — the pool has no on-chain record, is closed/reclaimed, or
    /// the admit-path pool read faulted — or could not confirm the voucher signer:
    /// the admit-path signer read faulted and the node holds no cached
    /// registered read of the signer, or the signer is unregistered and the read
    /// of its capability's issuer faulted, also on a lane this node holds. Each read also refuses when no round
    /// takes it in time, which `serve_admit_read_slot_timeouts` counts
    /// apart. Wire class `NotFound`, like a cache miss,
    /// so this counter is the only place the reason lives;
    /// kept distinct from `insufficient_deposit` so a real drained-pool refusal is
    /// not conflated with an unconfirmed or unreachable pool. Visible name:
    /// `decdn_serve_stream_rejected_pool_unconfirmed_total`.
    /// A deferred admission (ADR 005 § Admission) sends the refusal as a
    /// `StreamError` after the signed answer, not as a signed `ok: false`.
    pub serve_stream_rejected_pool_unconfirmed: Counter,
    /// Delivery refused at admission because the request's pool is `Closing`
    /// on-chain: it takes no top-up, and its redemption ends when the grace
    /// window closes (ADR 003 § Redemption and Close). Wire class `Unfunded` for a requester
    /// that holds a lane on the pool, so its owner opens a new pool, and as
    /// `NotFound` for anyone else. Visible name:
    /// `decdn_serve_stream_rejected_pool_closing_total`.
    /// A deferred admission (ADR 005 § Admission) sends the refusal as a
    /// `StreamError` after the signed answer, not as a signed `ok: false`.
    pub serve_stream_rejected_pool_closing: Counter,
    /// Delivery refused at admission because the request's voucher signer
    /// cannot pay: its live on-chain registration has `cap − spent` below a
    /// serve floor (a "spent" capability the node could never cash). A
    /// `getAuthorization` fault never counts here (see `pool_unconfirmed`), and
    /// an expired registration counts on `capability_expired`. Wire class
    /// `Unfunded`: the requester holds a verified binding for a registered
    /// signer, so it is proven (ADR 005 §Open-time refusal classes). An
    /// unregistered signer counts on `signer_unregistered`. The
    /// `serve_stream` span `reason` is `signer_cap_exhausted`. A rising
    /// value flags capabilities presented whose signer has drained its shared
    /// `cap` at other nodes; the owner raises the signer's cap or delegates a
    /// fresh capability. Visible name:
    /// `decdn_serve_stream_rejected_signer_cap_exhausted_total`.
    /// A deferred admission (ADR 005 § Admission) sends the refusal as a
    /// `StreamError` after the signed answer, not as a signed `ok: false`.
    pub serve_stream_rejected_signer_cap_exhausted: Counter,
    /// `decdn_serve_stream_rejected_signer_unregistered_total`: delivery
    /// refused at admission on a lane this node holds, because the pool holds no
    /// registration for the voucher signer and no capability can register it:
    /// the request presents none this node can register, or the lane keeps one
    /// whose issuer is no longer active (ADR 003 § Pool solvency and the
    /// refundable floor `M`). Wire class `Unfunded`. The `serve_stream` span
    /// `reason` is `signer_unregistered`. A rise after an issuer revocation is
    /// expected; the client needs a capability from the pool owner or an active
    /// issuer.
    pub serve_stream_rejected_signer_unregistered: Counter,
    /// Delivery refused at admission because the request's voucher signer holds
    /// an on-chain registration at or past its expiry, or its lane's capability
    /// is inside the node's expiry margin (ADR 003 §Revocation). Wire class
    /// `Unfunded`, like `signer_cap_exhausted`, so off the wire the split lives
    /// in this counter and in the `serve_stream` span's `reason`. The remedy
    /// differs: a larger cap does not help, and the owner delegates a fresh
    /// capability with a later expiry. Visible name:
    /// `decdn_serve_stream_rejected_capability_expired_total`.
    /// A deferred admission (ADR 005 § Admission) sends the refusal as a
    /// `StreamError` after the signed answer, not as a signed `ok: false`.
    pub serve_stream_rejected_capability_expired: Counter,
    /// `decdn_capability_intake_dropped_total{reason}`: owner-signed
    /// capabilities that intake dropped or failed to register as a lane. A
    /// client with no lane then hears an unknown-lane refusal, the same as an
    /// ordinary miss, so this counter is the operator's only aggregate view of intake drops.
    /// See [`CapabilityIntakeDropReason`] for each value. Every child exports at
    /// zero from startup.
    ///
    /// A labelled reason split, a documented exception to the sibling-counter
    /// convention (#1475): `dispatch_rejected_*` and
    /// `pool_open_failures_*` fan out to sibling unlabeled counters, and
    /// that stays the default for a new split. The label is earned because the
    /// values share one aggregate: an operator asks "does intake drop
    /// capabilities?" first and "why?" second.
    capability_intake_dropped: Family<CapabilityIntakeDropLabels, Counter>,
    /// A live serve was stopped MID-STREAM because the request's voucher signer
    /// drained its shared on-chain `cap` at other nodes AFTER admission — the
    /// event-fed projection's `signer_spent` rose until the `cap − spent` headroom
    /// the node holds on the lane no longer covers a serve floor
    /// (ADR 003 § Pool solvency and the refundable floor `M`). The mid-stream twin of `serve_stream_rejected_signer_cap_exhausted`
    /// (which is the admit-time refusal), kept distinct so a running value flags
    /// cross-node cap drain on long streams — the large-blob over-delivery this
    /// re-check bounds — rather than an open-time refusal. The stream stops in-band
    /// with a `VoucherRejected { SignerCapExhausted }`, which the requester treats
    /// as `Unfunded` from this node. `signer_spent` folds the signer's
    /// redemptions at every node, this one included, and can run high, so the
    /// node can stop a stream before the signer really spends its `cap`; it
    /// never over-delivers. The `serve_stream` span ends `stopped` with reason
    /// `signer_cap_exhausted`, and a `warn!` names each stopped stream. The
    /// owner raises the signer's cap or delegates a fresh capability. Visible name:
    /// `decdn_serve_stream_midstream_signer_cap_exhausted_total`.
    pub serve_stream_midstream_signer_cap_exhausted: Counter,
    /// `decdn_serve_stream_midstream_lane_dropped_total`: paying streams this
    /// node stopped mid-delivery because it had dropped their lane, on which no
    /// voucher can redeem: the pool will not register the lane's capability
    /// (ADR 003 § Off-chain voucher state persistence). The wire reason is
    /// `SignerCapExhausted`; this counter separates the dropped lane from a
    /// spent cap (`serve_stream_midstream_signer_cap_exhausted`). A stream whose
    /// pool closed counts on `serve_stream_midstream_pool_closed` instead. The
    /// client needs a capability from the pool's owner or an active issuer. A
    /// `warn!` names each stopped stream.
    pub serve_stream_midstream_lane_dropped: Counter,
    /// A pull-through serve stopped MID-STREAM because its fill ended at this
    /// node's cap on bytes held for one blob (`max_blob_size`, ADR 005
    /// § Error Handling and Retry Semantics): the node served the bytes that landed and
    /// refuses the rest with a mid-stream `Declined`, so the requester asks
    /// another node. The mid-stream twin of `serve_stream_rejected_blob_too_large`
    /// (the open-time refusal of a node that already holds the cap's worth). A
    /// rising value means clients ask this node for more of a blob than its cap
    /// lets it hold. Visible name: `decdn_serve_stream_midstream_blob_too_large_total`.
    pub serve_stream_midstream_blob_too_large: Counter,
    /// `decdn_serve_stream_midstream_stalled_total`: paid streams this node
    /// ended under load because their client had stopped paying or reading (ADR
    /// 005 § Stalled streams). The node ends one on a pressured node for a stream
    /// that had just paid, or a free one, and all those of a connection that
    /// lost its work slot (`decdn_dispatch_preempted_total`) before their
    /// `StreamEnd`. A high rate means many clients hold streams they do not use:
    /// a slot-holding attack, or clients on paths slower than one chunk per
    /// [`STALL_GRACE`](crate::load_shed::STALL_GRACE). Raise
    /// `load_shed.max_concurrent_serves_high`, or
    /// `security.max_concurrent_handlers` for lost work slots, if the node has
    /// room for them.
    pub serve_stream_midstream_stalled: Counter,
    /// `decdn_serve_stream_low_disk_stalled_total`: paid streams this node
    /// ended because its free disk was low ([`Self::disk_low`]) and their client
    /// had stopped paying or reading (ADR 005 § Stalled streams). The node ends
    /// at most one each second, so that eviction can take the blob it pinned.
    /// Each of these ends counts here and not on
    /// `serve_stream_midstream_stalled`. Remedy: free disk on the cache volume.
    pub serve_stream_low_disk_stalled: Counter,
    /// `decdn_serve_stream_midstream_low_disk_total`: pull-through serves this
    /// node ended after the first chunk because free disk got low
    /// ([`Self::disk_low`]) and the fill stored no more: the node served the
    /// bytes that landed and refuses the rest with a mid-stream `NotFound`, so
    /// the requester asks another node (ADR 040 § Low disk). A serve whose fill
    /// ended before its first chunk counts on
    /// `serve_stream_rejected_load_shed_miss` instead. Remedy: free disk on the
    /// cache volume.
    pub serve_stream_midstream_low_disk: Counter,
    /// `decdn_serve_origin_passthrough_streams_total`: own-origin serves that
    /// passed at least one leaf through from the origin without storing it,
    /// because this node holds its cap on bytes of the blob (`max_blob_size`,
    /// ADR 005 § Error Handling and Retry Semantics). Pass-through bytes are verified
    /// against `H` like stored ones. A rising value means clients fetch more of
    /// this node's own-origin blobs than its cap lets it keep, and each such
    /// stream costs origin egress. Not a refusal and not a fault; an `info!`
    /// line names each such stream with the blob size and the bytes passed.
    pub serve_origin_passthrough_streams: Counter,
    /// `decdn_serve_origin_passthrough_bytes_total`: the leaf bytes those serves
    /// passed through. The origin egress itself is in
    /// `decdn_cache_pull_through_bytes_total`.
    pub serve_origin_passthrough_bytes: Counter,
    /// Delivery refused because the requested bounded range starts at or past
    /// the blob's proven size (ADR 005 §Bounded byte ranges). Signed as
    /// `Declined`. A rising value flags clients issuing ranges past the end.
    /// Visible name:
    /// `decdn_serve_stream_rejected_range_not_satisfiable_total`.
    pub serve_stream_rejected_range_not_satisfiable: Counter,
    /// Delivery refused because a pull-through request needs a byte this node
    /// lacks while it already holds its `max_blob_size` cap's worth of the blob
    /// (ADR 005 § Error Handling and Retry Semantics). The node refuses before it
    /// commits to the stream, so no byte is bought upstream. Signed as
    /// `Declined`. A rising value means clients ask this node for more of a
    /// blob than its cap lets it hold. An own-origin stream is never refused
    /// for this: it passes the range through from origin
    /// (`decdn_serve_origin_passthrough_streams_total`). Visible name:
    /// `decdn_serve_stream_rejected_blob_too_large_total`.
    pub serve_stream_rejected_blob_too_large: Counter,
    /// Delivery refused because the blob is on this operator's local denylist
    /// (ADR 011 §Local Denylist). Signed as `Declined`. Deliberately
    /// counts ONLY the local list; the regional notice lists have their own
    /// counter, [`Self::serve_stream_rejected_chain_hash_denied`]. Splitting
    /// them here is safe where the wire code must not: this is the operator's
    /// own gauge of their own denylist, not something a client can probe. A
    /// rising value after a takedown is the confirmation the order is being
    /// discharged. Visible name:
    /// `decdn_serve_stream_rejected_hash_denied_total`.
    pub serve_stream_rejected_hash_denied: Counter,
    /// Delivery refused because the client's direct IP maps to a country or
    /// subdivision on this operator's `security.deny_regions` list. Signed as
    /// `Declined`.
    /// A relayed client shows no address and is not counted here. Visible
    /// name: `decdn_serve_stream_rejected_region_denied_total`.
    pub serve_stream_rejected_region_denied: Counter,
    /// Delivery refused because the blob's deny tag is on a regional notice
    /// list this node follows (ADR 011 § Enforcement). Also signed as
    /// `Declined` — identically
    /// to the local list, which is the ADR's requirement — so this counter is
    /// the only place the two are distinguishable, and it is readable by the
    /// operator alone. Visible name:
    /// `decdn_serve_stream_rejected_chain_hash_denied_total`.
    ///
    /// Not to be confused with `serve_stream_rejected_withdrawn`,
    /// which sees only evictions with no list entry behind them (corruption
    /// recovery, a manual `decdn node evict`).
    pub serve_stream_rejected_chain_hash_denied: Counter,
    /// Delivery declined by the origin-only policy (#1759,
    /// `cache.relay_foreign_namespaces = false`): this node's own backend does
    /// not hold the hash, by a memoized live probe or, past a root's
    /// presence-read budget, by the root's shard listing. Signed as
    /// `Declined`: this node will not relay the hash, and another node may
    /// (ADR 005 §Open-time refusal classes). Distinct from a backend FAULT
    /// during that same probe, which is never counted here: a fault is not an
    /// absence and lands in
    /// [`Self::serve_stream_rejected_internal_error`] instead. Visible name:
    /// `decdn_serve_stream_rejected_foreign_declined_total`.
    pub serve_stream_rejected_foreign_declined: Counter,
    /// Delivery declined because the node holds the blob but no live, valid
    /// origin attestation for it, and cannot sign its own (ADR 022 § Origin
    /// Attestation). Signed as `Declined`. A rise after a takedown is the
    /// withdrawn hash leaving this node. A rise with
    /// `decdn_attestation_expired_total` and no takedown says the namespace's
    /// origins were offline longer than their TTL. Visible name:
    /// `decdn_serve_stream_rejected_unattested_total`.
    pub serve_stream_rejected_unattested: Counter,
    /// Held origin attestations refreshed from a fresher one in the DHT
    /// records for the hash (ADR 022 § Origin Attestation, refresh source 2).
    /// On a cache node this is the usual source. Visible name:
    /// `decdn_attestation_refreshed_dht_total`.
    pub attestation_refreshed_dht: Counter,
    /// Held origin attestations refreshed from a voucher-less stream open to
    /// a seated origin of the attested namespace (refresh source 3). A high
    /// share against the DHT source says the DHT records lag the origin.
    /// Visible name: `decdn_attestation_refreshed_origin_total`.
    pub attestation_refreshed_origin: Counter,
    /// Held origin attestations this node re-signed as the seated origin of
    /// the content, whose own backend holds the hash (refresh source 1).
    /// Visible name: `decdn_attestation_refreshed_self_total`.
    pub attestation_refreshed_self: Counter,
    /// Attestation refreshes that found nothing fresher; the node retries
    /// after `REFRESH_RETRY_US` (10 minutes). A sustained rate says the seated
    /// origins of a namespace do not answer. Visible name:
    /// `decdn_attestation_refresh_failed_total`.
    pub attestation_refresh_failed: Counter,
    /// Held origin attestations that expired with no fresher one found,
    /// counted once per expiry: the node stops serving and publishing the
    /// hash. It keeps retrying while it holds the blob, and drops the
    /// attestation once it no longer holds the blob. A rise after a takedown
    /// is the withdrawn hash leaving this node; a rise with no takedown says a
    /// namespace's origins were offline longer than their TTL. Visible name:
    /// `decdn_attestation_expired_total`.
    pub attestation_expired: Counter,
    /// A serve refused because the node has been unable to reach the chain for
    /// longer than `blockchain.chain_staleness_grace_sec` (ADR 011 § Serving
    /// while chain-stale): its deny-set, pool-solvency, and signer-cap guards
    /// are all reading stale state, so it refuses rather than sign a serve it
    /// cannot vouch for. Signed as `NotFound`, identically to
    /// [`Self::serve_stream_rejected_cache_miss`] — the client should re-route
    /// to a peer whose chain reads are live — so this counter is the only place
    /// an operator sees the staleness refusals. Visible name:
    /// `decdn_serve_stream_rejected_chain_stale_total`.
    pub serve_stream_rejected_chain_stale: Counter,
    /// An ALREADY-RUNNING delivery reset before its next frame because the blob
    /// became refused after the stream opened (ADR 011 § Enforcement): the blob
    /// is on the local denylist, its tag is on a followed regional notice list,
    /// or the node evicted or quarantined it. The node checks before every
    /// frame. A client that resumes gets the signed refusal from the open-time
    /// gate. Visible name:
    /// `decdn_serve_stream_terminated_takedown_total`.
    ///
    /// Distinct from the `rejected_*` family above, which counts refusals at
    /// stream open. During a takedown, this one is the operator's evidence that
    /// the compliance window held for traffic already in flight — the case that
    /// would otherwise keep a multi-GB blob flowing for minutes after the order
    /// took effect.
    pub serve_stream_terminated_takedown: Counter,
    /// An already-running delivery cut off at a frame boundary because the
    /// node no longer holds a live origin attestation for the hash: it expired
    /// with no fresher one kept, or its signer lost its seat or landed on the
    /// origin deny-set (ADR 005 § Serving rule). Visible name:
    /// `decdn_serve_stream_terminated_unattested_total`.
    ///
    /// The in-flight sibling of [`Self::serve_stream_rejected_unattested`],
    /// which counts the refusals at stream open.
    pub serve_stream_terminated_unattested: Counter,
    /// `decdn_serve_stream_rejected_load_shed_hit_total`: cache-hit serves, and
    /// own-origin serves of a node seated in the request's namespace, shed
    /// under node overload: egress saturation, or per-client fairness while
    /// the node is pressured. Concurrency pressure alone never sheds a hit.
    /// This is the cache-class split of a shed; the reason split is the
    /// `decdn_load_shed_refused_*` siblings.
    pub serve_stream_rejected_load_shed_hit: Counter,
    /// `decdn_serve_stream_rejected_load_shed_miss_total`: cache-miss serves shed
    /// under node overload, for any of the four shed reasons (concurrency
    /// pressure, egress saturation, per-client fairness, or a low disk), or on an
    /// origin-only node whose presence-read budget for the hash is spent
    /// (`decdn_cache_origin_presence_budget_refusals_total`,
    /// `decdn_cache_origin_presence_known_budget_refusals_total`). Sibling of
    /// `serve_stream_rejected_load_shed_hit` on the cache-class axis.
    pub serve_stream_rejected_load_shed_miss: Counter,
    /// `decdn_serve_frame_accounting_fault_total`: a serve leg refused to cut or
    /// frame a `ChunkData` because its own byte accounting did not add up — a zero
    /// frame target, a `queued`/`queue` desync, a payload whose chunks disagree with
    /// the length the header would declare, or a header the encoder rejected.
    ///
    /// Every one of those is a node-side bug, never peer behaviour, and each aborts
    /// the delivery without `StreamEnd` so the client neither receives a mislabelled
    /// frame nor pays the closing voucher. The refusals are correct; this counter
    /// exists because they are otherwise invisible — the stream simply ends, which
    /// reads to an operator as a client that hung up. Any nonzero value is a
    /// **latent-bug report, not a degradation**: alert on `> 0` and file it rather
    /// than tuning anything.
    pub serve_frame_accounting_fault: Counter,
    /// `decdn_serve_stream_node_fault_total`: a `cdn/client/v1` delivery ended on a
    /// fault this node caused — an encode fault, an alignment error, a store fault,
    /// a framing fault, a fill that failed after the first chunk — rather than on a
    /// peer hang-up or a client payment fault. A fill that ends on a low disk is
    /// not one (`serve_stream_midstream_low_disk`).
    ///
    /// The client sees only a short stream, so without this counter the whole class
    /// is visible solely in the `error!` log line beside it. Any nonzero value is a
    /// **latent-bug report, not a degradation**: alert on `> 0` and file it. It is a
    /// superset of `decdn_serve_frame_accounting_fault_total`, which meters one of
    /// the four classes on its own.
    pub serve_stream_node_fault: Counter,
    /// `decdn_serve_stream_proof_budget_exhausted_total`: a `cdn/client/v1`
    /// delivery ended because the payer sent `MAX_PROOFS_PER_CHUNK` (8) proofs for one
    /// chunk and none of them settled it. Counted for both the cache-hit and the
    /// miss serve loop; on the miss loop the same exit also counts on
    /// `decdn_node_pull_through_client_abandoned_total`.
    ///
    /// Each such proof credits part of the chunk or nothing, so a payer that
    /// answers one chunk with zero-credit vouchers or partial payments ends here.
    /// This budget is what stops such a payer from holding a stream open (#2132).
    /// It is the payer's fault, not a node fault, so the serve loop logs it only
    /// at `debug!` and ends the stream as a stop; this counter is what makes the
    /// rate visible at the default log level. Each bump ends exactly one inbound
    /// stream as failed.
    pub serve_stream_proof_budget_exhausted: Counter,
    /// `decdn_serve_stream_rejected_stream_cap_full_total`: `cdn/client/v1`
    /// streams reset with `RATE_LIMITED` because the connection already had
    /// `max_concurrent_streams` streams in flight. The node reads no request and
    /// sends no signed response. A client that opens more concurrent streams
    /// than the cap drives it.
    pub serve_stream_rejected_stream_cap_full: Counter,
    /// `decdn_serve_stream_request_unreadable_total`: `cdn/client/v1` streams
    /// reset because the node could not read the first request: the read timed
    /// out, the peer reset the stream or dropped the connection, the length
    /// prefix was above `MAX_CLIENT_CONTROL_FRAME`, or the frame or its
    /// extensions failed to decode. Peer-side, logged at `debug!`.
    pub serve_stream_request_unreadable: Counter,
    /// `decdn_serve_stream_voucher_rejected_total`: paying `cdn/client/v1`
    /// streams the node stopped because it rejected a voucher or a chunk
    /// preimage: for example a wrong pool or signer, a bad signature, an
    /// underpayment, a regression, an expired capability, or a voucher that fails
    /// the rate check. Counted for both the cache-hit and the miss serve loop; on
    /// the miss loop the same exit also counts on
    /// `decdn_node_pull_through_client_abandoned_total`. A rejection counts here
    /// even when the peer leaves before it reads the reject frame.
    pub serve_stream_voucher_rejected: Counter,
    /// `decdn_serve_stream_client_declined_total`: `cdn/client/v1` streams the
    /// requester left after it sent a frame past its request and before any
    /// voucher credited a byte: a malformed proof, or proofs that credited
    /// nothing. The reference requester closes every stream with code `0`, and
    /// the node does not read the code, so it sees only that the peer left, not
    /// why. Peer-side, logged at `debug!`.
    pub serve_stream_client_declined: Counter,
    /// `decdn_serve_stream_unclaimed_total`: `cdn/client/v1` streams the
    /// requester left before it sent anything after its request. The routine
    /// shapes are an open whose answer the requester reads and does not take
    /// (a discovery open, a quote it declines, a header handshake a downstream
    /// node's miss pull does not adopt), and an open it cancels or lets time
    /// out while the node waits for its first proof. Peer-side, logged at
    /// `debug!`. A discovery round leaves one unclaimed stream on each
    /// candidate it does not pay, so this counter tracks discovery traffic,
    /// not faults.
    pub serve_stream_unclaimed: Counter,
    /// `decdn_serve_stream_client_abandoned_total`: paying `cdn/client/v1`
    /// streams the requester left or broke the protocol on after at least one
    /// voucher credited bytes: it stopped reading, reset the stream, dropped the
    /// connection, stopped sending proofs, or sent a malformed proof. A fully paid
    /// stream whose `StreamEnd` write fails counts here too. Peer-side, logged at `debug!`. A sustained rise against
    /// `decdn_streams_completed_total{direction="inbound"}` flags clients that
    /// give up mid-delivery.
    pub serve_stream_client_abandoned: Counter,
    /// `decdn_load_shed_egress_bps`: current measured egress EWMA, bytes/sec:
    /// the live value the `ResourcePressure` policy checks against
    /// `egress_budget_mbps`.
    pub load_shed_egress_bps: Gauge,
    /// `decdn_load_shed_pressure_active`: 1 while the load-shed policy considers
    /// the node pressured, else 0.
    pub load_shed_pressure_active: Gauge,
    /// `decdn_load_shed_streams_in_flight`: node-wide serves in flight, sampled
    /// from the shed controller's live counter beside the egress EWMA. Read it
    /// against the high-water mark `max_concurrent_serves_high` to see how
    /// close the node is to
    /// shedding on concurrency — the `pressure_active` gauge only says whether
    /// the mark is crossed, not the headroom.
    pub load_shed_streams_in_flight: Gauge,
    /// `decdn_load_shed_refused_node_at_capacity_total`: new serves shed because
    /// the node was pressured and no stream was stalled. The
    /// [`crate::load_shed::ShedReason::NodeAtCapacity`] sibling — per
    /// `adr/appendix-observability.md` § Reason splits each shed reason is a
    /// sibling counter, because the remedy differs: this one says add capacity or
    /// raise `max_concurrent_serves_high`. Orthogonal to the hit/miss split in
    /// `serve_stream_rejected_load_shed_{hit,miss}`, which counts the same
    /// refusals by cache class.
    pub load_shed_refused_node_at_capacity: Counter,
    /// `decdn_load_shed_refused_egress_saturated_total`: new serves shed because
    /// measured egress reached the configured budget
    /// ([`crate::load_shed::ShedReason::EgressSaturated`]). Remedy: raise
    /// `egress_budget_mbps` or add bandwidth. See
    /// [`Self::load_shed_refused_node_at_capacity`].
    pub load_shed_refused_egress_saturated: Counter,
    /// `decdn_load_shed_refused_client_at_capacity_total`: new serves shed
    /// because one client already held its fair share while the node was
    /// pressured ([`crate::load_shed::ShedReason::ClientAtCapacity`]). This is
    /// fairness working as designed, not node distress — remedy is usually none,
    /// so it is dashboard- and log-only and carries no alert.
    /// See [`Self::load_shed_refused_node_at_capacity`].
    pub load_shed_refused_client_at_capacity: Counter,
    /// `decdn_load_shed_refused_low_disk_total`: cache misses refused because
    /// the free disk of the cache volume was low ([`Self::disk_low`]). A miss
    /// that the node's own origin could fill is refused too.
    /// `serve_stream_rejected_load_shed_miss` counts the same refusals.
    /// Remedy: free disk on the cache volume, or give the cache its own volume.
    /// See [`Self::load_shed_refused_node_at_capacity`].
    pub load_shed_refused_low_disk: Counter,
    /// `decdn_disk_low`: 1 while the free disk of the cache volume is below
    /// [`decdn_cache::LOW_DISK_FLOOR_BYTES`], else 0. While it is 1 the node
    /// stores no more bytes, refuses cache misses and keeps serving hits. A
    /// probe that fails counts as not low.
    pub disk_low: Gauge,
    /// `decdn_warming_speculative_blocked_total` (ADR 041): times an above-floor
    /// (speculative) warming buy was downgraded to the amortized floor because
    /// the upstream source's per-source allowance was spent. Counted only when
    /// warming is enabled (`warming_budget > 0`), so a node with warming off does
    /// not report every source as blocked. A sustained rate means one or more
    /// sources are being griefed down — pair it with
    /// [`Self::warming_sources_blocked`] for how many.
    pub warming_speculative_blocked: Counter,
    /// `decdn_warming_sources_blocked` (ADR 041): how many upstream sources
    /// currently hold no warming allowance (spent ledger, refill projected
    /// forward), sampled beside the egress EWMA. A rising gauge with a rising
    /// [`Self::warming_speculative_blocked`] is warming being throttled by real
    /// per-source losses; either at zero means warming is unconstrained.
    pub warming_sources_blocked: Gauge,

    // ---- Chain-state refresh liveness ----
    /// `decdn_operator_registry_last_resync_timestamp_seconds`: Unix time
    /// of the operator registry's last successful snapshot
    /// (`getParticipatingNodes` and the by-address rows), boot included. Reads `0` until
    /// bootstrap completes. A dead or failing
    /// refresh loop stops advancing it; alert when it trails `time()` by more
    /// than a few refresh intervals (5 min each).
    pub operator_registry_last_resync_timestamp_seconds: Gauge,
    /// `decdn_operator_deposit_epochs_remaining`: whole epochs the node's own
    /// operator deposit pays at the current rate and capacity
    /// (`projectedDeposit / (effectiveMbps × currentRate)`), set on each
    /// registry read. `i64::MAX` when an epoch burns nothing, and for a
    /// seated origin with no run, which pays no burn. Reads `0` until the
    /// first read of a registered operator. Below
    /// `blockchain.deposit_warn_epochs` (default 4) the node also logs a
    /// `warn!` (ADR 042 § The burn).
    pub operator_deposit_epochs_remaining: Gauge,
    /// `decdn_operator_participating`: `1` while the node's own operator
    /// participates in the current epoch, else `0`. Set on each registry read.
    /// A registered operator at `0` with no origin seat has no run: it lapsed,
    /// left, or never funded a deposit. Peers then do not admit it to the DHT,
    /// and the node logs a `warn!`.
    pub operator_participating: Gauge,
    /// `decdn_origin_seat_last_reseed_timestamp_seconds`: Unix time of the
    /// origin-seat set's last successful read, the boot read included. Reads
    /// `0` until the boot read lands, and stays `0` on a node with no
    /// `blockchain.origin_assignment_address`. A dead, wedged or failing
    /// refresh loop stops advancing it; alert when it trails `time()` by more
    /// than a few refresh intervals (10 min each).
    pub origin_seat_last_reseed_timestamp_seconds: Gauge,
    /// `decdn_blacklist_watcher_last_tick_timestamp_seconds` (#1316, #1320): Unix
    /// time of the blacklist sync's last successful ledger poll, the boot
    /// snapshot included. Reads `0` until bootstrap completes. It is the signal
    /// that tells a live blacklist loop from a dead one — a dead loop keeps
    /// serving content blacklisted after the failure.
    pub blacklist_watcher_last_tick_timestamp_seconds: Gauge,
    /// `decdn_chain_boot_read_retries_total` (#2159): retries of a boot-time
    /// chain read (the `PaymentPool` deployment preflight, the registry,
    /// origin-seat snapshot (when `origin_assignment_address` is set),
    /// `usdc()` self-check and blacklist bootstraps, and the best-effort
    /// fee-share reads) after a transient error; one read can retry many
    /// times. The metrics listener serves before these reads, so the value
    /// rises while they retry. A rise after a restart points at the RPC
    /// provider.
    pub chain_boot_read_retries: Counter,
    /// `decdn_chain_snapshot_head_fallbacks_total` (#3073): registry and
    /// origin-seat snapshot reads that pin at the head because the code read
    /// at the lagged snapshot block fails with an error response and the code
    /// read at the head succeeds. Each boot attempt and each refresh counts.
    /// The usual cause is an RPC provider that keeps no state at the lagged
    /// block; a single count can also come from a passing provider error. A
    /// head-pinned read has no upstream-lag protection (#2164). A lagged block
    /// with no contract code (a contract deployed inside the margin) also pins
    /// at the head, and does not count. Pairs with the `warn!` in
    /// `chain_events::snapshot`.
    pub chain_snapshot_head_fallbacks: Counter,

    /// `decdn_blacklist_enforcement_failures_total` (#1319): distinct hashes an
    /// enforcement pass could NOT evict (a disk error). They stay refused
    /// through the tag refusal, but the bytes stay on disk until a later pass
    /// evicts them. This can rise while
    /// `decdn_blacklist_watcher_last_tick_timestamp_seconds` is fresh: the two
    /// answer different questions (tag set enforced, chain readable). Each
    /// failed evict also logs a `warn!` naming the hash. A boot whose
    /// pass fails also adds to it; the node serves only after a clean pass, so
    /// that increase does not mean a served blob.
    pub blacklist_enforcement_failures: Counter,
    /// `decdn_blacklist_ledger_poll_failures_total`: blacklist ledger polls that
    /// could not read the chain and kept the deny index they already had. The
    /// next poll retries from the same cursor, so no record is lost. A
    /// rising count with a stale `decdn_blacklist_watcher_last_tick_timestamp_seconds`
    /// is an RPC outage; past `chain_staleness_grace_sec` the node stops
    /// serving. Pairs with the `warn!` in `blacklist_watcher`.
    pub blacklist_ledger_poll_failures: Counter,

    // ---- Stream outcomes and volume ----
    /// `decdn_streams_completed_total{direction}`: paid streams that delivered
    /// the whole request. `inbound` counts streams this node served. `outbound`
    /// counts node-to-node pulls this node made: one per upstream candidate it
    /// opened a stream to on the buffered miss path, one per assembled range on
    /// the streaming miss path. Every ended stream counts once, in this family
    /// or in `streams_failed`; a stream cancelled by shutdown counts in
    /// neither. The reason split lives in the sibling counters
    /// (`serve_stream_rejected_*`, `node_pull_*`).
    streams_completed: Family<StreamLabels, Counter>,
    /// `decdn_streams_failed_total{direction}`: paid streams that ended without
    /// delivering the whole request — refused, stopped mid-stream, reset,
    /// panicked, or ended on an error. Routine outcomes count here too: a cache
    /// miss refusal, a requester that declines the quote — including the header
    /// handshake a downstream node's miss pull opens and does not adopt — and a
    /// client that leaves mid-stream. So read the reason siblings, not a raw
    /// ratio, for health. See `streams_completed`.
    ///
    /// Every `inbound` failure counts on exactly one sibling in
    /// [`INBOUND_FAILURE_REASONS`], so `inbound` minus their sum is zero. A
    /// positive residual is a failure no reason claims, which is a bug.
    streams_failed: Family<StreamLabels, Counter>,
    /// `decdn_bytes_served_total`: bao wire bytes this node wrote to clients and
    /// downstream nodes on `cdn/client/v1` (content plus interleaved proof
    /// nodes, over chunk-group-aligned ranges), the unit payment meters (ADR
    /// 038 § Payment metering). Counted per frame when the send stream accepts
    /// it, so it includes frames written past the requester's last payment,
    /// such as when it stops the stream. On a whole-blob pull it runs about
    /// 0.4% above the content bytes: one 64-byte proof pair per 16 KiB chunk
    /// group.
    pub bytes_served: Counter,
    /// `decdn_bytes_received_total`: payload bytes this node admitted from
    /// upstream nodes in paid node-to-node pulls, counted per verified range
    /// (chunk-group aligned, so it can exceed the requested bytes).
    pub bytes_received: Counter,

    // ---- Settlement and on-chain transactions ----
    /// `decdn_pool_redemptions_total`: lane claims this node redeemed on-chain in
    /// a landed `redeemMany` — one cumulative voucher per lane, however many
    /// vouchers the lane accepted.
    pub pool_redemptions: Counter,
    /// `decdn_vouchers_received_total`: signed vouchers this node accepted as
    /// the payee on an inbound stream. `PayWord` preimage reveals are not
    /// vouchers and do not count; a `PayWord` stream counts its anchor voucher.
    pub vouchers_received: Counter,
    /// `decdn_preimage_reveals_received_total`: `PayWord` hash-chain preimage
    /// reveals this node accepted as the payee on an inbound stream, counted
    /// when a reveal advances the lane's chain frontier. Each one also hints the
    /// redeemer, so this rate bounds the redeemer's hint rate beside
    /// `decdn_vouchers_received_total`.
    pub preimage_reveals_received: Counter,
    /// `decdn_onchain_tx_landed_total`: settlement transactions (`redeemMany`)
    /// mined and succeeded. The outcome family — `landed`, `reverted`,
    /// `send_failed`, `maybe_broadcast`, `receipt_failed`, `timeout` — counts
    /// every transaction sent through `send_and_await_receipt` exactly once;
    /// `onchain_tx_receipt_recovered` sits beside it and is not an outcome.
    /// Buyer-side pool transactions (`openPool` / `topUp` through
    /// `decdn-client`, and the reclaim sweep's `reclaim`) are not counted here.
    pub onchain_tx_landed: Counter,
    /// `decdn_onchain_tx_reverted_total`: node transactions mined and reverted.
    pub onchain_tx_reverted: Counter,
    /// `decdn_onchain_tx_send_failed_total`: node transactions the RPC refused at
    /// `send`, whose send request never reached it, or whose chain reads before
    /// the send failed — none was issued.
    /// An oversize `redeemMany` the redeemer then halves and retries counts
    /// here once too. So does a `redeemMany` whose gas estimate reverts; that
    /// revert is batch-wide, so the redeemer leaves the claims for the next
    /// sweep.
    pub onchain_tx_send_failed: Counter,
    /// `decdn_onchain_tx_maybe_broadcast_total`: settlement transactions
    /// (`redeemMany`) whose send request failed with no answer (a timeout, a
    /// reset, an HTTP 5xx), or whose answer is `already known`, `nonce too
    /// low` or `replacement transaction underpriced`, which can each follow an
    /// earlier copy that reached a mempool. No hash is known; the transaction
    /// may have mined or may still mine. A collision with this node's buyer
    /// service at the same nonce gives the same answers, and then nothing was
    /// broadcast. The claims stay: if the transaction mined, the next sweep
    /// finds the lanes paid and does not send them again. An oversize
    /// `redeemMany` counts here once when its send fails with a 5xx that names
    /// the oversize cause, before the redeemer halves it. A steady rate shows
    /// an RPC that loses send responses, a lagging backend that hands out a
    /// stale nonce, or seller/buyer nonce collisions.
    pub onchain_tx_maybe_broadcast: Counter,
    /// `decdn_onchain_tx_receipt_failed_total`: issued node transactions whose
    /// receipt wait failed and whose receipt none of the three by-hash fetches
    /// found. The transaction is unconfirmed and may still mine; its hash is
    /// in the `warn!` line.
    pub onchain_tx_receipt_failed: Counter,
    /// `decdn_onchain_tx_timeout_total`: issued node transactions whose receipt
    /// did not arrive inside the caller's bound and whose receipt none of the
    /// three by-hash fetches found. The transaction is unconfirmed and may
    /// still mine; its hash is in the `warn!` line.
    pub onchain_tx_timeout: Counter,
    /// `decdn_onchain_tx_receipt_recovered_total`: node transactions whose
    /// receipt wait failed or timed out but whose receipt a by-hash fetch then
    /// found. Each one also counts once as landed or reverted, so this sits
    /// beside the outcome family, not inside it. A steady rate points at a
    /// lagging or load-balanced RPC provider.
    pub onchain_tx_receipt_recovered: Counter,

    // ---- DHT ----
    /// `decdn_dht_findvalue_queries_total`: `FIND_VALUE` lookups this node ran
    /// to discover providers.
    pub dht_findvalue_queries: Counter,
    /// `decdn_dht_lookup_round_timeouts_total`: lookup rounds that hit the round
    /// timeout and aborted their in-flight RPCs.
    pub dht_lookup_round_timeouts: Counter,
    /// `decdn_dht_lookup_dial_timeouts_total`: lookup `FIND_VALUE` RPCs whose
    /// QUIC dial did not complete within `DHT_DIAL_TIMEOUT` (#2532). A steady
    /// rate names a participating peer that is offline. The lookup skips such a peer
    /// for `DIAL_FAILURE_COOLDOWN`, so while it stays down the rate is about one
    /// per node per cooldown, not one per lookup.
    pub dht_lookup_dial_timeouts: Counter,
    /// `decdn_dht_store_published_total`: DHT `STORE` records a peer accepted
    /// from this node. A batched `STORE` adds one per accepted hash.
    pub dht_store_published: Counter,
    /// `decdn_dht_routing_table_size`: distinct entries in the local Kademlia
    /// routing table, set after bootstrap and on every bucket-refresh tick.
    pub dht_routing_table_size: Gauge,
    /// `decdn_dht_bucket_refresh_failures_total`: bucket refreshes that failed:
    /// a `FIND_NODE` RPC error, a routing-table peer that is not a valid public
    /// key, or a panicked refresh task.
    pub dht_bucket_refresh_failures: Counter,
    /// `decdn_dht_bootstrap_find_node_failures_total`: bootstrap `FIND_NODE`
    /// RPCs against a seed that failed.
    pub dht_bootstrap_find_node_failures: Counter,

    // ---- Operator-path failures ----
    /// `decdn_config_reload_failures_total`: SIGHUP or admin config reloads that
    /// failed. Sections committed before the failure stay applied; the rest keep
    /// their previous values.
    pub config_reload_failures: Counter,
    /// `decdn_serve_stream_midstream_pool_exhausted_total`: paying streams this
    /// node stopped mid-delivery because the pool's remaining deposit, minus
    /// the refundable floor `M`, can no longer fund the next chunk. The
    /// pool-level sibling of
    /// `serve_stream_midstream_signer_cap_exhausted`. The owner must top up. A
    /// stream on a closed pool also gets `PoolExhausted` on the wire, but
    /// counts in `serve_stream_midstream_pool_closed`.
    pub serve_stream_midstream_pool_exhausted: Counter,
    /// `decdn_serve_stream_midstream_pool_closed_total`: paying streams stopped
    /// mid-delivery because their pool is `Closing` or closed: the node holds
    /// the admission rule for the whole stream. A pool the view no longer
    /// holds counts here too: the view keeps each admitted stream's pool until
    /// a refresh read finds it closed or absent. The wire reason is
    /// `PoolExhausted`; this counter separates the close from a drained pool
    /// (`serve_stream_midstream_pool_exhausted`). A nonzero rate means owners
    /// call `closePool` under live streams instead of draining the pool
    /// first; the owner opens a new pool. A `warn!` names each stopped stream.
    pub serve_stream_midstream_pool_closed: Counter,
    /// `decdn_serve_pool_recheck_stale_total`: mid-stream pool-solvency
    /// re-checks that read the wired pool view while the node's chain reads
    /// are stale (ADR 011 § Serving while chain-stale). The node cannot reach
    /// the chain, so the projection may be frozen and a drain or close that
    /// landed on-chain since does not show. The staleness itself stops no
    /// stream; the re-check's usual verdict on the frozen data applies. Counted
    /// per re-check, so one affected stream adds about one count per re-check
    /// interval, and a slow batch re-checked between its proofs adds more. The
    /// admit gate refuses a new stream while the node is stale, so only streams
    /// admitted before the outage count. A throttled `warn!` names the stream.
    pub serve_pool_recheck_stale: Counter,
}

/// Per-request JSON-RPC metrics for the node's chain provider, registered under
/// the same `decdn` prefix as [`DecdnMetrics`].
///
/// A group of its own because a labelled histogram cannot deserialize, and
/// [`DecdnMetrics`] derives `Deserialize`. The `crate::rpc_metrics` transport
/// layer records into it for every request of every provider the runtime
/// builds, so these are the denominator the provider's error ratio needs.
#[derive(Debug, MetricsGroup)]
#[metrics(default, name = "decdn")]
struct RpcMetrics {
    /// `decdn_rpc_requests_total{method,outcome}`: JSON-RPC requests the node's
    /// providers sent, by method and by how each ended. Each request of a batch
    /// counts once. Every `(method, outcome)` pair exports at zero from
    /// startup.
    ///
    /// Labelled rather than split into sibling counters because every outcome
    /// shares one aggregate: the error ratio is a sum over `outcome` divided by
    /// the total. The provider error ratio is the rate of every outcome except
    /// `ok` and `reverted`, divided by the rate of all outcomes. See
    /// [`RpcOutcome`] for each value.
    rpc_requests: Family<RpcRequestLabels, Counter>,
    /// `decdn_rpc_request_duration_seconds{method}`: time from sending one
    /// JSON-RPC request to its reply or transport error. A request the caller
    /// drops records no sample. Buckets: [`RPC_REQUEST_BUCKETS`].
    #[default(Family::with_constructor(|| Histogram::new(RPC_REQUEST_BUCKETS.to_vec())))]
    rpc_request_duration_seconds: Family<RpcMethodLabels, Histogram>,
}

/// One accepted `PaymentPool` deployment's share of the settlement gauges, as
/// of its last sweep.
#[derive(Debug, Default)]
struct PoolMoney {
    /// Its share of `decdn_unredeemed_usdc`.
    unredeemed: U256,
    /// Its share of `decdn_pool_deposit_usdc`. `None` while it has no planned
    /// lane.
    deposit: Option<U256>,
}

/// Aggregated deCDN node metrics.
#[derive(Debug)]
pub struct Metrics {
    registry: Arc<RwLock<Registry>>,
    decdn: Arc<DecdnMetrics>,
    rpc: Arc<RpcMetrics>,
    cache: Arc<CacheMetrics>,
    inbound_streams: Arc<Gauge>,
    outbound_streams: Arc<Gauge>,
    inbound_completed: Arc<Counter>,
    inbound_failed: Arc<Counter>,
    outbound_completed: Arc<Counter>,
    outbound_failed: Arc<Counter>,
    /// Regions that currently have a `participating_set_by_region` child.
    /// `Family` cannot enumerate its children, so this is what tells
    /// [`Self::participating_set_by_region`] which ones to remove.
    published_regions: Mutex<BTreeSet<Region>>,
    /// The latest settlement figures of each accepted deployment. Every
    /// deployment has its own sweep, and the gauges publish the sum.
    pool_money: Mutex<BTreeMap<Deployment, PoolMoney>>,
    started_at: Instant,
}

impl Default for Metrics {
    fn default() -> Self {
        Self::new()
    }
}

/// Saturating `usize` → `i64` for gauge values: a count too large to fit an
/// `i64` reports `i64::MAX` rather than wrapping. Saturation is the
/// conservative direction for the sizes and counts these gauges carry, and it
/// keeps the workspace `unwrap_used` deny satisfied without pushing a
/// `Result` onto every recorder signature.
fn sat(n: usize) -> i64 {
    i64::try_from(n).unwrap_or(i64::MAX)
}

fn sat_u256(n: U256) -> i64 {
    u64::try_from(n)
        .ok()
        .and_then(|raw| i64::try_from(raw).ok())
        .unwrap_or(i64::MAX)
}

/// Current wall-clock time as whole seconds since the Unix epoch, saturating.
///
/// This is deliberately `SystemTime` (wall clock), not the monotonic `Instant`
/// every other timer here uses: it backs the `*_last_tick_timestamp_seconds`
/// liveness gauges, whose alerting expression compares them against Prometheus's
/// `time()` (also wall clock). A pre-epoch clock (`Err`) reads `0` — i.e.
/// "never ticked", the alerting direction. Anti-panic: no `unwrap`/`expect`.
fn unix_now_secs() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX))
}

impl Metrics {
    /// Create the registry and register deCDN's metric group plus the
    /// cache crate's `decdn_cache_*` group. The cache handle is shared
    /// with the engine via [`Self::cache_metrics`] so engine-side bumps
    /// land in the same encoder output.
    pub fn new() -> Self {
        let decdn = Arc::new(DecdnMetrics::default());
        let inbound_streams = decdn.streams_active.get_or_create(&StreamLabels {
            direction: StreamDirection::Inbound,
        });
        let outbound_streams = decdn.streams_active.get_or_create(&StreamLabels {
            direction: StreamDirection::Outbound,
        });
        // Both directions of both outcome families export at zero from a fresh
        // registry, so a rate over them never starts absent.
        let inbound = StreamLabels {
            direction: StreamDirection::Inbound,
        };
        let outbound = StreamLabels {
            direction: StreamDirection::Outbound,
        };
        let inbound_completed = decdn.streams_completed.get_or_create(&inbound);
        let inbound_failed = decdn.streams_failed.get_or_create(&inbound);
        let outbound_completed = decdn.streams_completed.get_or_create(&outbound);
        let outbound_failed = decdn.streams_failed.get_or_create(&outbound);
        for reason in CapabilityIntakeDropReason::ALL {
            decdn
                .capability_intake_dropped
                .get_or_create(&CapabilityIntakeDropLabels { reason });
        }
        // Materialize every RPC child so each `(method, outcome)` series and
        // each per-method histogram exports at zero from a fresh registry.
        let rpc = Arc::new(RpcMetrics::default());
        for method in RpcMethod::ALL {
            for outcome in RpcOutcome::ALL {
                rpc.rpc_requests
                    .get_or_create(&RpcRequestLabels { method, outcome });
            }
            rpc.rpc_request_duration_seconds
                .get_or_create(&RpcMethodLabels { method });
        }
        let cache = Arc::new(CacheMetrics::default());
        let mut registry = Registry::default();
        registry.register(decdn.clone() as Arc<dyn MetricsGroup>);
        registry.register(rpc.clone() as Arc<dyn MetricsGroup>);
        // Cache metrics live under the `decdn_cache` prefix so they
        // share the `decdn_*` family the rest of the metrics use.
        registry
            .sub_registry_with_prefix("decdn")
            .register(cache.clone() as Arc<dyn MetricsGroup>);
        Self {
            registry: Arc::new(RwLock::new(registry)),
            decdn,
            rpc,
            cache,
            inbound_streams,
            outbound_streams,
            inbound_completed,
            inbound_failed,
            outbound_completed,
            outbound_failed,
            published_regions: Mutex::new(BTreeSet::new()),
            pool_money: Mutex::new(BTreeMap::new()),
            started_at: Instant::now(),
        }
    }

    /// Shared `Arc<CacheMetrics>` for wiring into [`decdn_cache::CacheEngine`].
    pub fn cache_metrics(&self) -> Arc<CacheMetrics> {
        Arc::clone(&self.cache)
    }

    /// Publish the count of inbound lanes the node holds open.
    ///
    /// Lane-scoped on purpose: the pool deposit behind those lanes is a
    /// pool-level on-chain quantity that no lane carries, so it is published
    /// separately by [`Self::set_pool_deposit_usdc`] on the redeemer's tick.
    /// A lane carries no pool deposit, so a lane-scoped caller could only ever
    /// pass zero for one (#2072).
    pub(crate) fn set_lanes_open(&self, open: usize) {
        self.decdn.lanes_open.set(sat(open));
    }

    /// Record the on-chain value still recoverable from the payer pools that
    /// `deployment`'s redeemer planned lanes against, `Σ (deposit −
    /// totalRedeemed)`, and publish the sum over the accepted deployments.
    /// `None` means that the sweep planned no lane: the deployment leaves the
    /// sum, so its old figure cannot hide a shortfall on another one. Once no
    /// deployment has a figure, the gauge keeps its last value.
    ///
    /// Called once per redeemer sweep, beside [`Self::set_unredeemed_usdc`], so
    /// the two money gauges can be read against each other: `unredeemed` is what
    /// the node has earned and not yet cashed, and this is the ceiling the pools
    /// that owe it can still pay.
    pub(crate) fn set_pool_deposit_usdc(&self, deployment: Deployment, remaining: Option<U256>) {
        // Held until the gauge is set, so two sweeps cannot publish out of order.
        let mut money = self.lock_pool_money();
        money.entry(deployment).or_default().deposit = remaining;
        let sum = money
            .values()
            .filter_map(|m| m.deposit)
            .reduce(U256::saturating_add);
        if let Some(sum) = sum {
            self.decdn.pool_deposit_usdc.set(sat_u256(sum));
        }
    }

    /// Record the raw USDC held in accepted-but-unredeemed vouchers on
    /// `deployment`, and publish the sum over every accepted deployment, each as
    /// of its own last sweep. Called once per redeemer sweep.
    pub(crate) fn set_unredeemed_usdc(&self, deployment: Deployment, total: U256) {
        // Held until the gauge is set, so two sweeps cannot publish out of order.
        let mut money = self.lock_pool_money();
        money.entry(deployment).or_default().unredeemed = total;
        let sum = money
            .values()
            .fold(U256::ZERO, |acc, m| acc.saturating_add(m.unredeemed));
        self.decdn.unredeemed_usdc.set(sat_u256(sum));
    }

    /// Lock the per-deployment settlement figures. A poisoned lock still holds
    /// whole figures, since each one is replaced in a single assignment.
    fn lock_pool_money(&self) -> MutexGuard<'_, BTreeMap<Deployment, PoolMoney>> {
        match self.pool_money.lock() {
            Ok(guard) => guard,
            Err(poisoned) => {
                tracing::warn!("pool-money Mutex poisoned; recovering inner state");
                self.pool_money.clear_poison();
                poisoned.into_inner()
            }
        }
    }

    /// Publish the USDC balance of this node's own buyer wallet.
    pub(crate) fn set_buyer_wallet_usdc(&self, balance: U256) {
        self.decdn.buyer_wallet_usdc.set(sat_u256(balance));
    }

    /// Publish the operator key's lowest gas balance over the payment chains.
    pub(crate) fn set_operator_gas_gwei(&self, gwei: U256) {
        self.decdn.operator_gas_gwei.set(sat_u256(gwei));
    }

    /// Count a failed read of the operator key's gas balance on one chain.
    pub(crate) fn operator_gas_read_failure(&self) {
        self.decdn.operator_gas_read_failures.inc();
    }

    /// Count a refused pull whose lane watermark could not be established.
    pub(crate) fn buyer_lane_seed_failure(&self) {
        self.decdn.buyer_lane_seed_failures.inc();
    }

    /// Count a bootstrap that could not determine whether this node already owns
    /// a payment pool.
    pub(crate) fn buyer_pool_adoption_failure(&self) {
        self.decdn.buyer_pool_adoption_failures.inc();
    }

    /// Publish whether the buyer pool open is held for an unconfirmed
    /// `openPool`.
    pub(crate) fn set_buyer_pool_open_unresolved(&self, held: bool) {
        self.decdn.buyer_pool_open_unresolved.set(i64::from(held));
    }

    /// Publish whether the top-up slot is held for an unconfirmed `topUp`.
    pub(crate) fn set_buyer_topup_unresolved(&self, held: bool) {
        self.decdn.buyer_topup_unresolved.set(i64::from(held));
    }

    /// Register iroh's transport metrics under the `decdn_iroh_` prefix so
    /// `socket_*`, `net_report_*`, etc. come out as
    /// `decdn_iroh_socket_*`, matching `adr/appendix-observability.md`'s naming convention.
    ///
    /// # Errors
    ///
    /// Returns an error if the registry lock is poisoned.
    pub fn register_iroh_endpoint(&self, ep: &Endpoint) -> anyhow::Result<()> {
        self.register_iroh_metrics(ep.metrics())
    }

    /// Register an [`EndpointMetrics`] set under the `decdn_iroh_` prefix.
    ///
    /// Split out from [`Self::register_iroh_endpoint`] so
    /// `iroh_metrics_export_under_the_decdn_iroh_prefix` can register
    /// the same group from an `EndpointMetrics::default()` and pin the
    /// `decdn_iroh_*` names without standing up a socket. Without an endpoint
    /// those series are absent from `Metrics::new().encode()`.
    ///
    /// # Errors
    ///
    /// Returns an error if the registry lock is poisoned.
    fn register_iroh_metrics(&self, metrics: &EndpointMetrics) -> anyhow::Result<()> {
        let mut reg = self
            .registry
            .write()
            .map_err(|_| anyhow::anyhow!("metrics registry lock poisoned"))?;
        reg.sub_registry_with_prefix("decdn_iroh")
            .register_all(metrics);
        Ok(())
    }

    /// Record a buyer `openPool`-tx failure broken out by cause (#966): bumps
    /// the `decdn_pool_open_failures_{reason}_total` sibling counter for
    /// `reason`. Pairs with the structured `reason` field on the `warn!`/`debug!`
    /// in [`crate::node_origin`]. Distinct from
    /// [`Self::node_pull_pool_open_failure`], the unlabeled total (which also
    /// counts store, open-task, capability-signing and lane-seed causes that never
    /// reach the `openPool` tx).
    pub fn pool_open_failure_by_reason(&self, reason: PoolOpenFailureReason) {
        match reason {
            PoolOpenFailureReason::InsufficientDeposit => {
                self.decdn.pool_open_failures_insufficient_deposit.inc();
            }
            PoolOpenFailureReason::ContractRevert => {
                self.decdn.pool_open_failures_contract_revert.inc();
            }
            PoolOpenFailureReason::RpcError => {
                self.decdn.pool_open_failures_rpc_error.inc();
            }
        }
    }

    /// Record an ADR 041 serve-economics refusal: bumps the
    /// `decdn_serve_economics_refused_total` aggregate and the matching regime
    /// sibling. Enum-dispatch shape of [`Self::pool_open_failure_by_reason`];
    /// both counters are plain siblings on `self.decdn`, so they export at zero
    /// from a fresh registry without pre-materialization. Pairs with the
    /// structured `debug!` at the refusal site in [`crate::node_origin`].
    pub fn serve_economics_refused(&self, regime: ServeEconomicsRegime) {
        self.decdn.serve_economics_refused.inc();
        match regime {
            ServeEconomicsRegime::Warming => self.decdn.serve_economics_refused_warming.inc(),
            ServeEconomicsRegime::Amortized => self.decdn.serve_economics_refused_amortized.inc(),
        };
    }

    /// Record a load-shed refusal broken out by cause into its sibling counter
    /// (`decdn_load_shed_refused_*_total`). Per `adr/appendix-observability.md`
    /// § Reason splits each shed reason is a sibling, not a label, because the
    /// remedies differ. The exhaustive `match` is the gate: a new
    /// [`crate::load_shed::ShedReason`] variant fails to compile until it is
    /// given a counter here. Pairs with the structured `debug!` at each shed
    /// site in [`crate::handlers::client`].
    pub fn load_shed_refused(&self, reason: crate::load_shed::ShedReason) {
        use crate::load_shed::ShedReason;
        match reason {
            ShedReason::NodeAtCapacity => self.decdn.load_shed_refused_node_at_capacity.inc(),
            ShedReason::EgressSaturated => self.decdn.load_shed_refused_egress_saturated.inc(),
            ShedReason::ClientAtCapacity => self.decdn.load_shed_refused_client_at_capacity.inc(),
        };
    }

    /// Record one capability that intake dropped, on the `reason` label of
    /// `decdn_capability_intake_dropped_total`. [`Self::new`] materializes
    /// every child, so this finds an existing series. Pairs with the log line
    /// at each drop in [`crate::handlers::client`].
    pub fn capability_intake_dropped(&self, reason: CapabilityIntakeDropReason) {
        self.decdn
            .capability_intake_dropped
            .get_or_create(&CapabilityIntakeDropLabels { reason })
            .inc();
    }

    /// Record one JSON-RPC request on `decdn_rpc_requests_total{method,outcome}`
    /// and, when it resolved, its round trip on
    /// `decdn_rpc_request_duration_seconds{method}`. `elapsed` is `None` for a
    /// request the caller dropped. The `crate::rpc_metrics` transport layer is
    /// the one caller.
    pub(crate) fn rpc_request(
        &self,
        method: RpcMethod,
        outcome: RpcOutcome,
        elapsed: Option<Duration>,
    ) {
        self.rpc
            .rpc_requests
            .get_or_create(&RpcRequestLabels { method, outcome })
            .inc();
        if let Some(elapsed) = elapsed {
            self.rpc
                .rpc_request_duration_seconds
                .get_or_create(&RpcMethodLabels { method })
                .observe(elapsed.as_secs_f64());
        }
    }

    /// Publish the participating set size per region: one
    /// `decdn_participating_set_by_region` child per entry in `counts`, plus
    /// `unknown` on `decdn_participating_set_unknown_region`. A region absent
    /// from `counts` has its child removed, so the map shows no stale country.
    /// Stale children are removed after the live ones are set, so a concurrent
    /// scrape never sees the family emptied part-way through an update. It can
    /// still see some regions at their new value and others at the old one.
    pub fn participating_set_by_region(&self, counts: &BTreeMap<Region, usize>, unknown: usize) {
        // Held for the whole update so two publishers cannot interleave their
        // set and remove passes. A poisoned lock still holds a whole set, since
        // it is only ever replaced in one assignment; at worst it misses a
        // child the panicking call created.
        let mut published = match self.published_regions.lock() {
            Ok(guard) => guard,
            Err(poisoned) => {
                tracing::warn!("published-regions Mutex poisoned; recovering inner state");
                self.published_regions.clear_poison();
                poisoned.into_inner()
            }
        };
        let family = &self.decdn.participating_set_by_region;
        for (region, count) in counts {
            family
                .get_or_create(&NodeRegionLabels {
                    node_region: region.as_str().to_owned(),
                })
                .set(sat(*count));
        }
        for stale in published.iter().filter(|r| !counts.contains_key(r)) {
            family.remove(&NodeRegionLabels {
                node_region: stale.as_str().to_owned(),
            });
        }
        *published = counts.keys().copied().collect();
        self.decdn
            .participating_set_unknown_region
            .set(sat(unknown));
    }

    /// Current value of the `dispatch_in_flight` gauge as a `u64`. Read
    /// by `admin_v1_health.in_flight_streams` (issue #604) so the
    /// `decdn node drain --wait` client can observe working connections
    /// reach 0 during a graceful drain. A connection parked between streams
    /// carries no stream, so the drain does not wait on it.
    ///
    /// A negative gauge reading is forbidden by the `Permit` pairing: each
    /// move onto a work slot (`acquire`, `Permit::wake`) increments the gauge
    /// once, and each move off it (`Permit::park`, or `Drop` while working)
    /// decrements it once. If the conversion fails the pairing has been
    /// broken — we both `debug_assert!` (loud failure in tests/dev),
    /// log `tracing::error!` (visible in production), and return 0
    /// rather than wrapping to a huge `u64`. **Returning 0 here would
    /// be read by `decdn node drain --wait` as "drain complete" while
    /// real streams are still in flight**, so the loud log is the
    /// operator-actionable signal that something broke upstream.
    #[must_use]
    pub fn dispatch_in_flight_value(&self) -> u64 {
        let raw = self.decdn.dispatch_in_flight.get();
        if let Ok(v) = u64::try_from(raw) {
            return v;
        }
        debug_assert!(false, "dispatch_in_flight gauge went negative: {raw}");
        tracing::error!(
            raw,
            "dispatch_in_flight gauge is negative; the Permit \
             acquire/release pair is unbalanced. Reporting 0 to \
             avoid wraparound — `decdn node drain --wait` clients \
             may see a premature 'complete' signal until the \
             underlying accounting bug is fixed."
        );
        0
    }

    /// Current value of the `dispatch_parked` gauge, clamped at 0.
    #[must_use]
    pub fn dispatch_parked_value(&self) -> u64 {
        u64::try_from(self.decdn.dispatch_parked.get()).unwrap_or(0)
    }

    /// Read the current value of the `rpc_healthy` gauge. Test-only —
    /// non-test callers should rely on the `OpenMetrics` endpoint rather
    /// than reaching into individual gauges.
    #[cfg(test)]
    pub(crate) fn rpc_healthy_value(&self) -> i64 {
        self.decdn.rpc_healthy.get()
    }

    /// RAII guard that increments `active_connections` on construction and
    /// decrements it on drop, so the gauge stays correct even if the handler
    /// future is cancelled between open and close.
    pub fn connection_guard(&self) -> ConnectionGuard<'_> {
        ConnectionGuard::new(self)
    }

    /// Count one inbound paid-delivery stream until the returned guard drops.
    pub(crate) fn inbound_stream_guard(&self) -> StreamGuard {
        StreamGuard::new(Arc::clone(&self.inbound_streams))
    }

    /// Count one outbound paid-delivery stream until the returned guard drops.
    pub(crate) fn outbound_stream_guard(&self) -> StreamGuard {
        StreamGuard::new(Arc::clone(&self.outbound_streams))
    }

    /// An inbound serve stream ended: `completed` when it delivered the whole
    /// request, otherwise failed (`decdn_streams_{completed,failed}_total`).
    pub(crate) fn inbound_stream_ended(&self, completed: bool) {
        if completed {
            self.inbound_completed.inc();
        } else {
            self.inbound_failed.inc();
        }
    }

    /// An outbound node-to-node pull from one candidate ended: `completed` when
    /// it filled the blob, otherwise failed.
    pub(crate) fn outbound_stream_ended(&self, completed: bool) {
        if completed {
            self.outbound_completed.inc();
        } else {
            self.outbound_failed.inc();
        }
    }

    /// Render the registry as `OpenMetrics` text — exactly the body the
    /// public `/metrics` HTTP endpoint serves. `pub` (not `pub(crate)`)
    /// so integration tests in sibling crates can assert on the exported
    /// series without scraping over TCP; it exposes no data the
    /// unauthenticated `/metrics` endpoint doesn't already.
    pub fn encode(&self) -> anyhow::Result<String> {
        let uptime = i64::try_from(self.started_at.elapsed().as_secs()).unwrap_or(i64::MAX);
        self.decdn.node_uptime_seconds.set(uptime);

        let reg = self
            .registry
            .read()
            .map_err(|_| anyhow::anyhow!("metrics registry lock poisoned"))?;
        reg.encode_openmetrics_to_string()
            .map_err(|e| anyhow::anyhow!("openmetrics encode failed: {e}"))
    }
}

/// Generate the trivial forwarding recorders on [`Metrics`].
///
/// Each entry spells out both names — `method => field.op(value)` — because the
/// two diverge for many of them: the method reads as a singular event while the
/// field is plural (`dht_rate_limit_prune_sweep_per_peer` vs
/// `dht_rate_limit_prune_sweeps_per_peer`), or the field is a
/// semantic rename of the action (`connection_opened` bumps
/// `active_connections`). Deriving one name from the
/// other would bind the wrong series, so neither is ever synthesized. (Field
/// names also carry their own encoder convention — most omit the `_total`
/// suffix the `OpenMetrics` encoder appends, though a few spell it out — but
/// that governs the exported name, not the method-to-field mapping here.)
///
/// Docs pass through as `$meta`, so multi-line rationale stays byte-identical
/// and keeps its call-site span for `clippy` and `rustdoc`.
///
/// What belongs here is a body that is a single `self.decdn.field.op(expr)` —
/// including a one-expression transform of the argument (`sat(n)`,
/// `i64::from(flag)`), which several entries do. Recorders whose body needs
/// more than that — branching, multiple statements, or touching `Metrics`'s own
/// `Mutex` state — do not fit this shape and stay hand-written in the `impl`
/// block above. There is no `Counter`/`Gauge` token to pick because the op is
/// written explicitly per entry; the one dangerous confusion, calling `dec()`
/// on a `Counter`, does not compile because `Counter` has no `dec()` (a wrong
/// `set`/`inc` on the right kind still would, so the entries are the source of
/// truth).
///
/// Note that `rustfmt` does not format macro-invocation bodies, so the entry
/// table below is hand-maintained: keep it at one entry per line, within the
/// 100-column limit, and `cargo fmt` will neither help nor complain.
macro_rules! recorders {
    ($(
        $(#[$meta:meta])*
        $method:ident $(($arg:ident: $ty:ty))? => $field:ident . $op:ident ( $($val:expr)? ) ;
    )*) => {
        impl Metrics {
            $(
                $(#[$meta])*
                pub fn $method(&self $(, $arg: $ty)?) {
                    self.decdn.$field.$op($($val)?);
                }
            )*
        }
    };
}

recorders! {
    /// A redeem hint was dropped because the bounded advisory channel was full
    /// (`try_send` → `Full`, #751). Advisory, so a few drops are benign; a
    /// sustained rate means the redeemer is not keeping up with fan-out.
    redeem_hint_dropped => redeem_hints_dropped.inc();

    /// A redeem hint was dropped because its lane is parked after a chain
    /// fault on the hint path (#2340). The next sweep retries the lane.
    redeem_hint_parked => redeem_hints_parked.inc();

    /// An ADR 041 warming serve credit was dropped before it reached the ledger
    /// — the bounded aggregator queue was full, or the aggregator was gone. The
    /// drop is conservative (the source ledger stays lower than reality), but a
    /// sustained rate throttles speculative warming.
    warming_credit_dropped => warming_credits_dropped.inc();

    /// An ADR 041 warming serve credit reached the ledger. Paired with
    /// `warming_credit_dropped` so an operator can tell "no credits dropped"
    /// from "no credits at all".
    warming_credit_applied => warming_credits_applied.inc();

    /// A redemption step failed: a `redeemMany` chunk reverted or was refused
    /// at `send`, or a lane could not be planned or loaded. Pairs with the
    /// `warn!` at each site.
    redemption_failure => redemption_failures.inc();

    /// A lane was held or dropped by `pool_is_redeemable` because its pool's
    /// chain-observed solvency ruled it out this pass (ADR 003).
    redemption_skipped_insolvent => redemption_skipped_insolvent.inc();

    /// A lane with value owed was skipped this pass because its signer's
    /// capability has expired, or expires within the redeemer's landing slack
    /// (ADR 003 §Revocation).
    redemption_skipped_expired => redemption_skipped_expired.inc();

    /// `n` lanes were held or dropped by `pool_is_redeemable` or
    /// `cap_to_payable` in one planning pass (ADR 003); the batched form of `redemption_skipped_insolvent`.
    redemption_skipped_insolvent_by(n: u64) => redemption_skipped_insolvent.inc_by(n);

    /// A landed `redeemMany`'s `ClaimsRejected` named `n` claims.
    redemption_claims_rejected_by(n: u64) => redemption_claims_rejected.inc_by(n);

    /// `n` lanes were kept out of a submit because the pool already rejected
    /// their claim.
    redemption_skipped_rejected_by(n: u64) => redemption_skipped_rejected.inc_by(n);

    /// `n` lanes were kept out of a submit because their pool stayed unknown
    /// after the pre-submit pool read (`resolve_unknown_pools`).
    redemption_skipped_pool_unresolved_by(n: u64) => redemption_skipped_pool_unresolved.inc_by(n);

    /// No admit round took an admission chain read within its wait.
    serve_admit_read_slot_timeout => serve_admit_read_slot_timeouts.inc();

    /// `n` old lanes were dropped because they had paid nothing.
    lanes_dropped_unpaid_by(n: u64) => lanes_dropped_unpaid.inc_by(n);

    /// `n` lanes were dropped because the node held more dust lanes than it
    /// keeps.
    lanes_dropped_dust_by(n: u64) => lanes_dropped_dust.inc_by(n);

    /// A lane was dropped because the pool will not register its capability.
    lane_dropped_dead => lanes_dropped_dead.inc();

    /// `n` lanes were dropped from a redeem batch by the pre-submit on-chain
    /// watermark reconciliation because the chain already shows them settled to
    /// their claim value (the `redeemMany` no-op guard, avoided before it costs
    /// gas).
    redemption_reconciled_skip_by(n: u64) => redemption_reconciled_skip.inc_by(n);

    /// A pre-submit on-chain watermark batch landed and was reconciled against
    /// the chain — the attempt signal that makes a zero
    /// `redemption_reconciled_skip` readable.
    redemption_reconcile_ok => redemption_reconcile_ok.inc();

    /// A pre-submit on-chain watermark batch did not land (RPC error, timeout,
    /// or a mismatched return length). Fail-open: the lanes it could not read
    /// are submitted unchanged.
    redemption_reconcile_failure => redemption_reconcile_failures.inc();

    /// A buyer-side reclaim-sweep pass (`reclaim_once`) failed — a store read, an
    /// RPC/receipt error, an on-chain revert, or a failed store write when
    /// clearing the local record (#906). Pairs with the per-pass `warn!` in
    /// `reclaim_once`.
    buyer_reclaim_failure => buyer_reclaim_failures.inc();

    /// Buyer-pool rows skipped as undecodable during one successful store
    /// hydration (#1271). Counted once per skipped row per load attempt (each of
    /// the startup, reconcile, and reclaim loads bumps it), so a persistent
    /// malformed row keeps the escrowed-but-untracked alert active. The
    /// `usize` count is saturated into the `u64` counter.
    buyer_pool_store_skipped_undecodable_records(count: usize)
        => buyer_pool_store_skipped_undecodable_records.inc_by(u64::try_from(count).unwrap_or(u64::MAX));

    /// A background low-water top-up (#1146) landed: a reused buyer pool below
    /// its 20% low-water mark was re-funded to the working deposit. Pairs with the
    /// `info!` in `spawn_refill_if_low`.
    buyer_topup_ok => buyer_topup_ok.inc();

    /// A background low-water top-up (#1146) did not cleanly land — the allowance
    /// re-approval or the `topUp` submit/receipt errored or reverted, OR the `topUp`
    /// landed on-chain but the local row vanished/rotated during the RPC
    /// (`DepositOutcome::UnknownPool` / `PoolMismatch`, i.e. escrowed-but-
    /// untracked). Folding the untracked case in here keeps stranded deposits
    /// visible on this counter. Best-effort, so the pool is left un-topped; pairs
    /// with the `warn!` (or `top_up`'s own error!/warn!) around the call in
    /// `spawn_refill_if_low`.
    buyer_topup_failure => buyer_topup_failure.inc();

    /// A funding `topUp`'s nonce was spent with nothing escrowed, and the
    /// funding task sends a fresh `topUp`. Pairs with the `warn!` in
    /// `fund_pool`.
    buyer_topup_nonce_lost => buyer_topup_nonce_lost.inc();

    /// A lane-store flush failed: on the timer, before a redemption or at
    /// shutdown. Pairs with the `warn!`s in the flush timer and the shutdown
    /// flush in `runtime/mod.rs`, and in `payment_settlement.rs`; a storage
    /// fault on the timer reports the store dead instead.
    lane_flush_failure => lane_flush_failures.inc();

    /// A settlement ledger row decoded from a landed `redeemMany` could not be
    /// written (`settlement_ledger.rs`). Pairs with the `warn!` "settlement
    /// ledger write failed".
    settlement_ledger_write_failure => settlement_ledger_write_failures.inc();

    /// A landed redemption yielded no settlement ledger row for a reason other
    /// than paying nothing (`settlement_ledger.rs`). Pairs with a per-site
    /// `warn!`.
    settlement_ledger_skipped_row => settlement_ledger_skipped_rows.inc();

    /// Publish the current cached participating set size (#783). Sampled on
    /// every membership change the watcher applies, so the gauge tracks the
    /// cached view — which under a watcher outage is exactly the (possibly
    /// stale) set that admission decisions read.
    participating_set_count(count: usize) => participating_set_count.set(sat(count));

    /// A node-to-node pull orchestration found ≥1 candidate and is attempting a
    /// fill (#831).
    node_pull_attempt => node_pull_attempts.inc();

    /// A node-to-node pull delivered verified bytes (#831).
    node_pull_success => node_pull_success.inc();

    /// A cache miss surfaced no provider from discovery (#831).
    node_pull_no_providers => node_pull_no_providers.inc();

    /// A cache-miss pull was served from the ADR 001 candidate cache: no DHT
    /// lookup, no discovery fan-out (#1165).
    candidate_cache_hit => candidate_cache_hits.inc();

    /// A cache-miss pull found no usable candidate-cache entry and ran a fresh
    /// lookup and discovery (#1165).
    candidate_cache_miss => candidate_cache_misses.inc();

    /// One discovery round's collection window ended (ADR 001 §Open response
    /// collection): `elapsed` runs from the start of the concurrent opens to
    /// the end of collection.
    open_collection_latency(elapsed: Duration) =>
        open_collection_latency_seconds.observe(elapsed.as_secs_f64());

    /// One node-to-node pull leg read its first bao bytes `elapsed` after its
    /// open started.
    node_pull_first_byte(elapsed: Duration) =>
        node_pull_first_byte_seconds.observe(elapsed.as_secs_f64());

    /// A DHT lookup was truncated at `MAX_LOOKUP_ROUNDS` while still finding closer nodes
    /// (#1145 review). A sustained rate means the ceiling is too low for the network size.
    dht_lookup_round_ceiling => dht_lookup_round_ceiling.inc();

    /// An upstream served hash-mismatched bytes for a paid pull (#831).
    node_pull_corruption => node_pull_corruption.inc();

    /// A discovery open or pull to a candidate failed at the transport (#831).
    node_pull_unreachable => node_pull_unreachable.inc();

    /// A buyer pool open/reuse failed before a pull could start (#831).
    node_pull_pool_open_failure => node_pull_pool_open_failures.inc();

    /// A pull from a selected upstream ended at this node's `max_blob_size` cap
    /// on bytes held for one blob (#840). A buyer-side policy decision, so it
    /// does not score the provider.
    node_pull_too_large => node_pull_too_large.inc();

    /// A selected upstream quoted a per-MB rate above this node's effective buyer
    /// ceiling and the buyer refused before paying (#1375). A buyer-side policy
    /// decision, so it does not score the provider.
    node_pull_rate_above_ceiling => node_pull_rate_above_ceiling.inc();

    /// Record a paid-delivery (`serve_stream`) request refused because the
    /// node withdrew the blob (#876).
    serve_stream_rejected_withdrawn => serve_stream_rejected_withdrawn.inc();

    /// Record a `serve_stream` request refused on a cache miss that
    /// pull-through could not fill (#876).
    serve_stream_rejected_cache_miss => serve_stream_rejected_cache_miss.inc();

    /// Record a `serve_stream` request refused for naming a payment pool this
    /// node does not accept.
    serve_stream_rejected_unaccepted_pool => serve_stream_rejected_unaccepted_pool.inc();

    /// Record a `serve_stream` request refused by a local store fault,
    /// signed as `Declined` (#876).
    serve_stream_rejected_internal_error => serve_stream_rejected_internal_error.inc();

    /// Record a `serve_stream` request refused on an unknown lane (#876).
    serve_stream_rejected_unknown_lane => serve_stream_rejected_unknown_lane.inc();

    /// Record a `serve_stream` request refused because it carries no verified
    /// client binding, so it cannot name a lane (#876).
    serve_stream_rejected_owner_mismatch => serve_stream_rejected_owner_mismatch.inc();
    /// A client binding failed to verify and the stream was reset.
    serve_stream_rejected_bad_binding => serve_stream_rejected_bad_binding.inc();
    /// A `serve_stream` request's timestamp exceeded the clock-skew bound and
    /// the stream was reset.
    serve_stream_rejected_timestamp_skew => serve_stream_rejected_timestamp_skew.inc();

    /// Record a `serve_stream` cache-miss refused by the pre-flight deposit guard
    /// (#856): the requesting pool could not cover the worst-case blob cost,
    /// so no upstream pull was started.
    serve_stream_rejected_insufficient_deposit => serve_stream_rejected_insufficient_deposit.inc();

    /// Record a `serve_stream` admission refused because a wired `PoolView` could
    /// not confirm the pool on-chain (absent, closed, or the admit `getPool`
    /// faulted), or a `getAuthorization` fault left the signer with no cached
    /// registered read — kept distinct from a real deposit-exhaustion refusal.
    serve_stream_rejected_pool_unconfirmed => serve_stream_rejected_pool_unconfirmed.inc();

    /// Record a `serve_stream` admission refused because its pool is `Closing`.
    serve_stream_rejected_pool_closing => serve_stream_rejected_pool_closing.inc();

    /// Record an admit signer confirm the signer-auth cache answered.
    serve_signer_auth_cached => serve_signer_auth_cached.inc();

    /// Record an admit signer confirm for a `(pool, signer)` with no held read.
    serve_signer_auth_first_read => serve_signer_auth_first_read.inc();

    /// Record an admit signer confirm that re-reads an `Unregistered` signer.
    serve_signer_auth_reread => serve_signer_auth_reread.inc();

    /// Record a `serve_stream` admission refused because the request's voucher
    /// signer has drained its shared on-chain `cap` (`cap − spent` below the serve
    /// floor) — a capability this node could never cash.
    serve_stream_rejected_signer_cap_exhausted => serve_stream_rejected_signer_cap_exhausted.inc();

    /// Record a `serve_stream` admission refused because the pool holds no
    /// registration for the voucher signer and no capability can register it.
    serve_stream_rejected_signer_unregistered => serve_stream_rejected_signer_unregistered.inc();

    /// Record a `serve_stream` admission refused because the request's voucher
    /// signer's registration has expired, or its lane's capability is inside the
    /// node's expiry margin.
    serve_stream_rejected_capability_expired => serve_stream_rejected_capability_expired.inc();

    /// Record a live serve stopped mid-stream because its voucher signer drained
    /// its shared on-chain `cap` at other nodes after admission, so the headroom the
    /// node holds on the lane no longer covers a serve floor.
    serve_stream_midstream_signer_cap_exhausted => serve_stream_midstream_signer_cap_exhausted.inc();

    /// A live serve stopped mid-stream because the node dropped its lane.
    serve_stream_midstream_lane_dropped => serve_stream_midstream_lane_dropped.inc();

    /// Record a pull-through serve stopped mid-stream with `Declined` because its
    /// fill ended at this node's cap on bytes held for the blob.
    serve_stream_midstream_blob_too_large => serve_stream_midstream_blob_too_large.inc();

    /// Record a paid stream ended because it had stalled and a new stream took
    /// its place.
    serve_stream_midstream_stalled => serve_stream_midstream_stalled.inc();

    /// Record a paid stream ended because it had stalled while the free disk was
    /// low.
    serve_stream_low_disk_stalled => serve_stream_low_disk_stalled.inc();

    /// Record a pull-through serve stopped mid-stream because its fill ended on a
    /// low disk.
    serve_stream_midstream_low_disk => serve_stream_midstream_low_disk.inc();

    /// Record an own-origin serve that passed at least one leaf through from the
    /// origin without storing it.
    serve_origin_passthrough_stream => serve_origin_passthrough_streams.inc();

    /// Record `n` leaf bytes an own-origin serve passed through from the origin.
    serve_origin_passthrough_bytes_by(n: u64) => serve_origin_passthrough_bytes.inc_by(n);

    /// Record a `serve_stream` delivery refused because the requested bounded
    /// range is out of bounds for the blob (ADR 005 §Bounded byte ranges).
    serve_stream_rejected_range_not_satisfiable
        => serve_stream_rejected_range_not_satisfiable.inc();

    /// Record a `serve_stream` pull-through refused because the node already
    /// holds its `max_blob_size` cap's worth of the blob (ADR 005
    /// § Error Handling and Retry Semantics).
    serve_stream_rejected_blob_too_large => serve_stream_rejected_blob_too_large.inc();

    /// Record a `serve_stream` delivery refused because the blob is on the
    /// operator's local denylist (ADR 011 §Local Denylist).
    serve_stream_rejected_hash_denied => serve_stream_rejected_hash_denied.inc();

    /// Record a `serve_stream` delivery refused because the client's region is
    /// on the operator's `security.deny_regions` list.
    serve_stream_rejected_region_denied => serve_stream_rejected_region_denied.inc();

    /// Record a `serve_stream` delivery refused because the blob is on a
    /// regional notice list this node follows (ADR 011 § Enforcement).
    serve_stream_rejected_chain_hash_denied => serve_stream_rejected_chain_hash_denied.inc();

    /// Record a `serve_stream` delivery declined by the origin-only policy
    /// (#1759, #1766): this node's own backend does not hold the hash, by a live
    /// probe or by the root's shard listing.
    serve_stream_rejected_foreign_declined => serve_stream_rejected_foreign_declined.inc();

    /// Record a `serve_stream` delivery declined because the node holds no
    /// live origin attestation for the hash.
    serve_stream_rejected_unattested => serve_stream_rejected_unattested.inc();

    /// Record a held attestation refreshed from the DHT.
    attestation_refreshed_dht => attestation_refreshed_dht.inc();

    /// Record a held attestation refreshed from a seated origin.
    attestation_refreshed_origin => attestation_refreshed_origin.inc();

    /// Record a held attestation re-signed by this node as the origin.
    attestation_refreshed_self => attestation_refreshed_self.inc();

    /// Record an attestation refresh that found nothing fresher.
    attestation_refresh_failed => attestation_refresh_failed.inc();

    /// Record a held attestation that expired with no fresher one found.
    attestation_expired => attestation_expired.inc();

    /// Record a `serve_stream` request refused because the node's chain reads
    /// are stale past `blockchain.chain_staleness_grace_sec` (ADR 011 § Serving
    /// while chain-stale).
    serve_stream_rejected_chain_stale => serve_stream_rejected_chain_stale.inc();

    /// Record an in-flight delivery cut off at a chunk boundary because a
    /// takedown landed after the stream opened (ADR 011 § Enforcement).
    serve_stream_terminated_takedown => serve_stream_terminated_takedown.inc();

    /// Record an in-flight delivery cut off at a frame boundary because the
    /// node no longer holds a live origin attestation for the hash.
    serve_stream_terminated_unattested => serve_stream_terminated_unattested.inc();

    /// Record a `serve_stream` cache-hit request refused by the load-shed policy
    /// (egress saturation).
    serve_stream_rejected_load_shed_hit => serve_stream_rejected_load_shed_hit.inc();

    /// Record a `serve_stream` cache-miss request refused by the load-shed policy
    /// (concurrency pressure or per-client fairness).
    serve_stream_rejected_load_shed_miss => serve_stream_rejected_load_shed_miss.inc();

    /// Record a serve leg refusing to cut or frame a `ChunkData` because its own
    /// byte accounting did not add up. Node-side bug, never peer behaviour.
    serve_frame_accounting_fault => serve_frame_accounting_fault.inc();

    /// Record a `cdn/client/v1` delivery that ended on a node-side fault rather than
    /// on a peer hang-up or a client payment fault. Node-side bug, never peer
    /// behaviour.
    serve_stream_node_fault => serve_stream_node_fault.inc();

    /// Record a `cdn/client/v1` delivery that ended because the payer spent its
    /// per-chunk proof budget without settling the chunk. The payer's fault, not a
    /// node fault.
    serve_stream_proof_budget_exhausted => serve_stream_proof_budget_exhausted.inc();

    /// Record a `cdn/client/v1` stream reset because the connection's stream cap
    /// was full.
    serve_stream_rejected_stream_cap_full => serve_stream_rejected_stream_cap_full.inc();

    /// Record a `cdn/client/v1` stream reset because its first request could not
    /// be read. Peer-side.
    serve_stream_request_unreadable => serve_stream_request_unreadable.inc();

    /// Record a paying `cdn/client/v1` stream stopped on a rejected voucher.
    serve_stream_voucher_rejected => serve_stream_voucher_rejected.inc();

    /// Record a `cdn/client/v1` stream the requester left after a frame followed
    /// its request and before any voucher credited a byte. Peer-side.
    serve_stream_client_declined => serve_stream_client_declined.inc();

    /// Record a `cdn/client/v1` stream the requester left before it sent
    /// anything after its request. Peer-side.
    serve_stream_unclaimed => serve_stream_unclaimed.inc();

    /// Record a paying `cdn/client/v1` stream the requester left after a voucher
    /// credited bytes. Peer-side.
    serve_stream_client_abandoned => serve_stream_client_abandoned.inc();

    /// Record the current measured egress EWMA, bytes/sec.
    load_shed_egress_bps(bps: i64) => load_shed_egress_bps.set(bps);

    /// Record whether the load-shed policy considers the node pressured (1 for yes, 0 for no).
    load_shed_pressure_active(active: bool) => load_shed_pressure_active.set(i64::from(active));

    /// Record a cache miss refused because the free disk was low.
    load_shed_refused_low_disk => load_shed_refused_low_disk.inc();

    /// Record whether the free disk of the cache volume is low (1 for yes, 0 for no).
    disk_low(low: bool) => disk_low.set(i64::from(low));

    /// Publish node-wide serves in flight, sampled from the shed controller
    /// beside the egress EWMA. `u32 -> i64` is lossless.
    load_shed_streams_in_flight(n: u32) => load_shed_streams_in_flight.set(i64::from(n));

    /// Record an above-floor warming buy downgraded to the amortized floor
    /// because the source's per-source allowance was spent (ADR 041).
    warming_speculative_blocked => warming_speculative_blocked.inc();

    /// Publish how many upstream sources currently hold no warming allowance
    /// (ADR 041), sampled beside the egress EWMA.
    warming_sources_blocked(n: usize) => warming_sources_blocked.set(sat(n));

    /// The credit-paced serve loop paused the upstream pull at the lane's
    /// credit frontier (plus `PULL_AHEAD_BYTES`) to wait for the downstream
    /// proof to clear (#856).
    node_pull_through_window_paused => node_pull_through_window_paused.inc();

    /// The credit-paced serve loop paused the upstream pull until the lane's
    /// credit opened the minimum draw (`MIN_CREDIT_DRAW`, #2061).
    node_pull_through_min_draw_waits => node_pull_through_min_draw_waits.inc();

    /// A credit-paced pause of the upstream pull ended after `elapsed`.
    node_pull_through_wait(elapsed: Duration) =>
        node_pull_through_wait_seconds.observe(elapsed.as_secs_f64());

    /// A window-paced serve was abandoned because the requesting client dropped
    /// or underpaid mid-pull (#856).
    node_pull_through_client_abandoned => node_pull_through_client_abandoned.inc();

    /// A serve-miss pull ingested upstream bytes that failed bao verification
    /// against the content root (#856/#915).
    node_pull_through_upstream_verify_failed => node_pull_through_upstream_verify_failed.inc();

    /// The node entered `serve_via_backend_origin` — the stream-while-store
    /// serve tier fired for this request (#1130). Counted at entry, before any
    /// admission guard, regardless of this request's eventual outcome.
    local_outboard_serve => local_outboard_serves.inc();

    /// The blob-availability gate classified a paid serve as servable from a
    /// complete local blob. Bumped before the shed gate and before any fill
    /// tier can run.
    serve_cache_hit => serve_cache_hit.inc();
    /// The gate classified a paid serve as servable from a partial blob whose
    /// held chunk groups cover the requested span (#1506).
    serve_cache_partial_hit => serve_cache_partial_hit.inc();
    /// The gate could not satisfy a paid serve locally, so a fill tier runs.
    serve_cache_miss => serve_cache_miss.inc();

    /// A buyer→upstream pull hit this node's own `pull_timeout` deadline (#857).
    /// A buyer-side condition, so it does not score the provider's reputation.
    node_pull_timeout => node_pull_timeout.inc();

    /// An upstream rejected a voucher this node presented mid-pull (#857) — a
    /// buyer payment-side fault, so it does not score the provider's reputation.
    node_pull_voucher_rejected => node_pull_voucher_rejected.inc();

    /// A lane can no longer pay but the pool's deposit is still escrowed, so the row was
    /// KEPT for the reclaim sweep and the provider suppressed instead (#1145 review).
    /// Money at rest — see the counter's docs.
    node_pull_pool_wedged => node_pull_pool_wedged.inc();

    /// A selected upstream refused delivery up front (#1144). Counts every wire
    /// class; none scores the provider's reputation.
    node_pull_refused => node_pull_refused.inc();

    /// A refusal this node cannot attribute to the upstream (#1520) — `NotFound`
    /// or `Unfunded`. A rate approaching `node_pull_refused` means nobody will
    /// serve us, which is usually our own deposit or binding, not their fault.
    node_pull_refused_unattributable => node_pull_refused_unattributable.inc();

    /// An upstream shed a discovery open or pull at the transport with
    /// `APP_ERR_RATE_LIMITED`
    /// (#1986). Suppressed briefly, never scored — see the counter's docs.
    node_upstream_rate_limited => node_upstream_rate_limited.inc();

    /// An upstream refused a discovery open or pull's request timestamp with
    /// `APP_ERR_TIMESTAMP_SKEW`. Never scored — see the counter's docs.
    node_upstream_timestamp_rejected => node_upstream_timestamp_rejected.inc();

    /// A pull held an upstream off for one wait on its backpressure refusal
    /// instead of dropping it (#2178) — see the counter's docs.
    node_pull_backpressure_backoffs => node_pull_backpressure_backoffs.inc();

    /// A pull's holder outlasted the backpressure wait budget and the pull
    /// dropped it (#2178) — see the counter's docs.
    node_pull_backpressure_exhausted => node_pull_backpressure_exhausted.inc();

    /// A clean upstream leg moved neither frontier and the run dropped its source
    /// (#2194) — see the counter's docs.
    node_pull_leg_no_progress => node_pull_leg_no_progress.inc();

    /// An upstream went silent mid-stream (#1134); the pull was abandoned and the
    /// provider scored `Unreachable`.
    node_pull_stalled => node_pull_stalled.inc();

    /// A pull failed for a LOCAL reason (#1145 review) — signer, encode, range, or
    /// this node's own cache store — so the upstream was exonerated. Says nothing
    /// about the network; any sustained rate means this node cannot complete a pull.
    node_pull_local_fault => node_pull_local_fault.inc();

    /// A buyer pool open outlived the per-candidate budget (#1143). The open
    /// continues in the background; the pull moves on. No reputation effect.
    node_pull_pool_open_pending => node_pull_pool_open_pending.inc();

    /// A pull paid ≥1 voucher but persisting the buyer lane resume watermark
    /// failed (#852); the lane's stored progress now lags the upstream.
    node_pull_progress_persist_failure => node_pull_progress_persist_failures.inc();

    /// A paid voucher's watermark was DROPPED because the node's pool had been
    /// replaced by a newer open before the write landed (#1145 review).
    node_pull_progress_dropped => node_pull_progress_dropped.inc();

    /// A concurrent settle on the shared lane ledger persisted a higher watermark first, so
    /// this write was superseded (benign under `BuyerLedgers`; #1145 review).
    node_pull_progress_superseded => node_pull_progress_superseded.inc();

    /// A miss fill's funding recovery step funded the next pass (#1530).
    node_pull_recovery_step => node_pull_recovery_step.inc();

    /// A miss fill's funding recovery step had no way to fund the next pass,
    /// or its funding tx failed (#1530).
    node_pull_recovery_step_refused => node_pull_recovery_step_refused.inc();

    /// The delivery handler abandoned a pull-through at its deadline (#831).
    node_pull_through_timeout => node_pull_through_timeouts.inc();

    /// A cache-engine error (not a clean miss) was hit filling a miss (#831).
    node_pull_through_error => node_pull_through_errors.inc();

    /// A connection was accepted and handed to a handler.
    connection_opened => active_connections.inc();
    /// A connection closed. Pairs with `connection_opened`.
    connection_closed => active_connections.dec();

    /// A `cdn/client/v1` connection was reaped by the application-layer idle
    /// closer (ADR 005 §Connection lifetime).
    client_idle_close => client_idle_close.inc();

    /// An OTLP span-export batch failed (`commands::otlp`'s counting exporter).
    otlp_export_failure => otlp_export_failures.inc();

    /// Set the RPC health gauge. `true` -> 1 (reachable), `false` -> 0
    /// (unreachable). Driven by the watchdog task spawned in
    /// `runtime::run`.
    rpc_healthy(ok: bool) => rpc_healthy.set(i64::from(ok));

    /// Bring-up finished: set `decdn_node_boot_ready` to `1`. Called once by
    /// `runtime::run`, just before the startup banner.
    node_boot_ready => node_boot_ready.set(1);

    /// Record a new connection rejected by the dispatch work pool.
    dispatch_rejected_global => dispatch_rejected_global.inc();

    /// Increment the working-connection gauge.
    dispatch_permit_acquired => dispatch_in_flight.inc();

    /// Decrement the working-connection gauge.
    dispatch_permit_released => dispatch_in_flight.dec();

    /// Increment the parked-connection gauge.
    dispatch_parked_inc => dispatch_parked.inc();

    /// Decrement the parked-connection gauge.
    dispatch_parked_dec => dispatch_parked.dec();

    /// Record a park refused by a full idle pool.
    dispatch_park_refused => dispatch_park_refused.inc();

    /// Record a wake refused by a full work pool.
    dispatch_wake_refused => dispatch_wake_refused.inc();

    /// Record a work slot preempted from an unshielded connection.
    dispatch_preempted => dispatch_preempted.inc();

    /// Record an inbound attempt answered with a QUIC `Retry`.
    dispatch_address_validation_retry => dispatch_address_validation_retries.inc();

    /// Record an inbound handshake closed at its deadline.
    dispatch_handshake_timeout => dispatch_handshake_timeouts.inc();

    /// Record an inbound connection that arrived with a direct IP path.
    inbound_connection_direct => inbound_connections_direct.inc();

    /// Record an inbound connection that arrived over the relay only.
    inbound_connection_relayed => inbound_connections_relayed.inc();

    /// Set whether the node has a public address: a configured
    /// `network.external_addrs` address, or one on the host's default route.
    node_public_address(public: bool) => node_public_address.set(i64::from(public));

    /// Record a `cdn/dht/v1` request rejected by the per-peer rate limiter.
    dht_rate_limit_rejected_per_peer => dht_rate_limit_rejected_per_peer.inc();

    /// Record a `retain_recent` sweep of the per-peer DHT keyed-limiter
    /// map (#645).
    dht_rate_limit_prune_sweep_per_peer => dht_rate_limit_prune_sweeps_per_peer.inc();

    /// Set the per-peer DHT keyed-limiter tracked-size gauge (#645).
    dht_rate_limit_tracked_per_peer_set(n: usize) => dht_rate_limit_tracked_per_peer.set(sat(n));

    /// Record an inbound `cdn/client/v1` stream refused by the per-peer rate limiter.
    serve_rate_limit_rejected_per_peer => serve_rate_limit_rejected_per_peer.inc();

    /// Record a `retain_recent` sweep of the per-peer serve keyed-limiter map.
    serve_rate_limit_prune_sweep_per_peer => serve_rate_limit_prune_sweeps_per_peer.inc();

    /// Set the per-peer serve keyed-limiter tracked-size gauge.
    serve_rate_limit_tracked_per_peer_set(n: usize)
        => serve_rate_limit_tracked_per_peer.set(sat(n));

    /// Record a `cdn/dht/v1` request that was admitted by the rate
    /// limiter but failed after that (frame decode, write, encode,
    /// timeout, etc).
    dht_request_failed => dht_requests_failed.inc();

    /// Record a `Store` rejected by the `holder != authenticated NodeId`
    /// check (ADR 022 §STORE Flow line 140 — lying-holder attack).
    dht_store_rejected_holder_mismatch => dht_store_rejected_holder_mismatch.inc();

    /// Record a `Store` rejected by the participating-set filter (ADR 022
    /// §STORE Flow line 140 — non-participating publisher).
    dht_store_rejected_non_participating => dht_store_rejected_non_participating.inc();

    /// Record a `Store` whose origin attestation is not valid (ADR 022
    /// § Origin Attestation).
    dht_store_rejected_unattested => dht_store_rejected_unattested.inc();

    /// Record a lookup provider dropped for an invalid origin attestation.
    dht_lookup_provider_unattested => dht_lookup_provider_unattested.inc();

    /// Publish how many operators hold an origin seat.
    seated_origins(n: usize) => seated_origins.set(sat(n));

    /// An origin-seat re-read failed and the current set was kept. Pairs with
    /// the `warn!` in [`crate::origin_seat_watcher`].
    origin_seat_reseed_failure => origin_seat_reseed_failures.inc();

    /// Record a `Store` rejected by the per-publisher quota (ADR 022
    /// §Content Records and TTL — 200-record hard cap).
    dht_store_rejected_quota => dht_store_rejected_quota.inc();

    /// Record a `Store` admitted to the record store (newly inserted or
    /// refreshed).
    dht_store_accepted => dht_store_accepted.inc();

    /// Record a `BatchStore` that reached per-hash admission (passed
    /// stage-1 rate limiting + the batch-level holder check, #648).
    dht_batch_store_received => dht_batch_store_received.inc();

    /// Record `count` `BatchStore` hashes deferred (acked `false`)
    /// because the two-stage rate-limit budget ran out before reaching
    /// them (ADR 022 § DHT Rate Limiting, #648).
    dht_batch_store_hashes_deferred_rate_limit(count: u64)
        => dht_batch_store_hashes_deferred_rate_limit.inc_by(count);

    /// Record a republish lag sweep starting (the cache-commit broadcast
    /// channel reported `Lagged`).
    dht_republish_lag_sweep => dht_republish_lag_sweeps.inc();
    /// Record a lag folded into an already-running or already-queued sweep
    /// rather than starting a walk of its own.
    dht_republish_lag_sweep_coalesced => dht_republish_lag_sweeps_coalesced.inc();
    /// Record a lag-sweep walk that died in a panic instead of completing.
    dht_republish_lag_sweep_panicked => dht_republish_lag_sweep_panics.inc();
    /// Record `count` hashes a lag sweep newly scheduled for republish.
    dht_republish_sweep_reseeded(count: u64) => dht_republish_sweep_reseeded.inc_by(count);
    /// Record a bulk republish seed (boot cold start or lag sweep) that could
    /// not walk the store and covered only the origin-held half.
    dht_republish_seed_store_walk_failure => dht_republish_seed_store_walk_failures.inc();
    /// Record `count` stored hashes a bulk republish seed could not put to its
    /// origin, leaving them out of the announce set.
    dht_republish_seed_origin_probe_failures(count: u64) =>
        dht_republish_seed_origin_probe_failures.inc_by(count);

    /// Count one boot-time chain read retried after a transient error.
    chain_boot_read_retried => chain_boot_read_retries.inc();

    /// A snapshot read pins at the head because the code read at the lagged
    /// block fails with an error response and the read at the head succeeds.
    /// Pairs with the `warn!` in [`crate::chain_events::snapshot`].
    chain_snapshot_head_fallback => chain_snapshot_head_fallbacks.inc();
    /// A operator registry re-read failed and the previous projections
    /// were kept. Bumps `operator_registry_resync_failures_total`. Pairs
    /// with the `warn!` in [`crate::dht::operator_registry`].
    operator_registry_resync_failure => operator_registry_resync_failures.inc();
    /// Stamp the operator registry's liveness gauge on a successful read.
    /// Reads `0` until the boot snapshot lands, so any alert on it needs a
    /// `> 0` guard.
    operator_registry_resync =>
        operator_registry_last_resync_timestamp_seconds.set(unix_now_secs());
    /// Publish whether the node's own operator participates in the current
    /// epoch.
    operator_participating(participating: bool) =>
        operator_participating.set(i64::from(participating));
    /// Publish the epochs the node's own operator deposit pays; `None` (an
    /// epoch burns nothing) reads `i64::MAX`.
    operator_deposit_epochs_remaining(epochs: Option<u64>) =>
        operator_deposit_epochs_remaining
            .set(epochs.map_or(i64::MAX, |e| i64::try_from(e).unwrap_or(i64::MAX)));
    /// Stamp the origin-seat liveness gauge on a successful seat read, the
    /// boot read included. Reads `0` until the boot read lands, so any alert
    /// on it needs a `> 0` guard.
    origin_seat_reseed => origin_seat_last_reseed_timestamp_seconds.set(unix_now_secs());
    /// Stamp the blacklist sync's liveness gauge (#1316, #1320) on a successful
    /// ledger poll or boot snapshot.
    blacklist_watcher_tick => blacklist_watcher_last_tick_timestamp_seconds.set(unix_now_secs());

    /// Record `count` hashes a blacklist enforcement pass could not evict
    /// (#1319). One aggregated bump per pass, not per hash.
    blacklist_enforcement_failure(count: u64) => blacklist_enforcement_failures.inc_by(count);
    /// A blacklist ledger poll failed and the current deny index was kept.
    /// Bumps `blacklist_ledger_poll_failures_total`.
    blacklist_ledger_poll_failure => blacklist_ledger_poll_failures.inc();

    /// Count `bytes` of payload written to a client on `cdn/client/v1`.
    bytes_served(bytes: u64) => bytes_served.inc_by(bytes);
    /// Count `bytes` of payload admitted from an upstream node in a paid pull.
    bytes_received(bytes: u64) => bytes_received.inc_by(bytes);

    /// A landed `redeemMany` redeemed `vouchers` vouchers on-chain.
    pool_redemptions(vouchers: u64) => pool_redemptions.inc_by(vouchers);
    /// An inbound stream accepted a voucher as the payee.
    voucher_received => vouchers_received.inc();
    /// An inbound stream accepted a `PayWord` preimage reveal that advanced its
    /// lane's chain frontier.
    preimage_reveal_received => preimage_reveals_received.inc();
    /// A node transaction mined and succeeded.
    onchain_tx_landed => onchain_tx_landed.inc();
    /// A node transaction mined and reverted.
    onchain_tx_reverted => onchain_tx_reverted.inc();
    /// The RPC refused a node transaction at `send`.
    onchain_tx_send_failed => onchain_tx_send_failed.inc();
    /// A node transaction's send request failed, but it may have broadcast.
    onchain_tx_maybe_broadcast => onchain_tx_maybe_broadcast.inc();
    /// An issued node transaction's receipt wait failed and no by-hash fetch
    /// found the receipt.
    onchain_tx_receipt_failed => onchain_tx_receipt_failed.inc();
    /// An issued node transaction's receipt did not arrive in time and no
    /// by-hash fetch found it.
    onchain_tx_timeout => onchain_tx_timeout.inc();
    /// A failed or lapsed receipt wait was resolved by fetching the receipt by hash.
    onchain_tx_receipt_recovered => onchain_tx_receipt_recovered.inc();

    /// A `FIND_VALUE` provider lookup started.
    dht_findvalue_query => dht_findvalue_queries.inc();
    /// A lookup round hit its timeout and aborted its in-flight RPCs.
    dht_lookup_round_timeout => dht_lookup_round_timeouts.inc();
    /// A lookup `FIND_VALUE` RPC's dial did not complete within the dial budget.
    dht_lookup_dial_timeout => dht_lookup_dial_timeouts.inc();
    /// `count` peers accepted a `STORE` record from this node.
    dht_store_published(count: u64) => dht_store_published.inc_by(count);
    /// Publish the routing table's entry count.
    dht_routing_table_size(entries: usize) => dht_routing_table_size.set(sat(entries));
    /// A bucket refresh failed.
    dht_bucket_refresh_failure => dht_bucket_refresh_failures.inc();
    /// `count` bootstrap `FIND_NODE` RPCs against seeds failed.
    dht_bootstrap_find_node_failures(count: u64) => dht_bootstrap_find_node_failures.inc_by(count);

    /// A config reload failed and kept the previous values.
    config_reload_failure => config_reload_failures.inc();
    /// A paying stream stopped mid-delivery on `PoolExhausted`.
    serve_stream_midstream_pool_exhausted => serve_stream_midstream_pool_exhausted.inc();
    /// A paying stream stopped mid-delivery because its pool is `Closing` or
    /// closed.
    serve_stream_midstream_pool_closed => serve_stream_midstream_pool_closed.inc();
    /// A mid-stream pool-solvency re-check read a projection while the chain
    /// reads are stale.
    serve_pool_recheck_stale => serve_pool_recheck_stale.inc();
}

/// Bind the `/metrics` HTTP listener synchronously so startup can fail fast
/// if the port is unavailable. The returned listener is consumed by [`serve`].
///
/// Emits a `WARN` if `addr` is non-loopback (#579). The `OpenMetrics`
/// surface exposes pull-through byte volumes and GC/connection stats —
/// useful reconnaissance for anyone who can reach it. The default config
/// binds loopback (the observability export contract in
/// `adr/appendix-observability.md` keeps it off public interfaces), but `observability.metrics_bind` is operator-
/// settable to `0.0.0.0` for containerised deployments
/// (`crates/common/src/config/types.rs` — `ObservabilityConfig::metrics_bind`).
/// We warn but do not reject so that documented container workflows
/// keep working.
///
/// # Errors
///
/// Returns an error if the underlying `crate::net::bind_reuseaddr` fails —
/// socket creation, `bind` (port in use, permissions), or `listen`.
pub fn bind(addr: SocketAddr) -> anyhow::Result<TcpListener> {
    // `SO_REUSEADDR` so a restart rebinds this fixed port immediately instead of
    // racing a `TIME_WAIT` remnant from the prior process (see `crate::net`).
    let listener = crate::net::bind_reuseaddr(addr)
        .map_err(|e| anyhow::anyhow!("metrics bind {addr} failed: {e}"))?;
    // `to_canonical()` unwraps IPv4-mapped IPv6 (e.g.
    // `::ffff:127.0.0.1`) so an operator binding the dual-stack
    // form of loopback doesn't get a false "non-loopback" warning.
    // `Ipv6Addr::is_loopback()` only matches `::1`.
    let ip = addr.ip().to_canonical();
    if !ip.is_loopback() {
        // `is_unspecified()` (`0.0.0.0` / `::`) is the common
        // containerised case; we call it out by name so an operator
        // grepping startup logs sees the intent. A public IP falls
        // through to the generic non-loopback message.
        if ip.is_unspecified() {
            tracing::warn!(
                %addr,
                "metrics server is binding all interfaces (non-loopback); the OpenMetrics \
                 endpoint exposes pull-through byte volumes and GC/connection stats — gate \
                 it behind a private network or reverse proxy if reachable from outside the \
                 host"
            );
        } else {
            tracing::warn!(
                %addr,
                "metrics server is binding a non-loopback address; the OpenMetrics \
                 endpoint exposes pull-through byte volumes and GC/connection stats — \
                 restrict reachability to trusted scrapers"
            );
        }
    }
    tracing::info!(%addr, "metrics server listening");
    Ok(listener)
}

/// Serve `/metrics` over HTTP on the pre-bound `listener` until `shutdown`
/// fires. The shutdown receiver is consumed; send `()` to stop the accept
/// loop.
///
/// Per-connection tasks are spawned with `tokio::spawn` and **detached** —
/// they are not tracked or awaited during shutdown. In practice scrapes
/// complete in milliseconds, and dropping an in-flight `/metrics` response
/// is harmless (the scraper will retry on its next interval). This is a
/// deliberate choice: tracking an unbounded `JoinSet` alongside the accept
/// loop would add complexity without a consumer that cares about the
/// guarantee.
#[allow(clippy::cognitive_complexity)] // Accept+permit+spawn reads linearly.
pub async fn serve(
    listener: TcpListener,
    metrics: Arc<Metrics>,
    mut shutdown: oneshot::Receiver<()>,
) -> anyhow::Result<()> {
    let limiter = Arc::new(Semaphore::new(MAX_METRICS_CONNECTIONS));

    loop {
        let (stream, peer) = tokio::select! {
            biased;
            _ = &mut shutdown => {
                tracing::debug!("metrics server shutdown signal received");
                return Ok(());
            }
            res = listener.accept() => match res {
                Ok(pair) => pair,
                Err(err) => {
                    tracing::warn!(error = %err, "metrics accept failed");
                    continue;
                }
            },
        };

        let Ok(permit) = Arc::clone(&limiter).try_acquire_owned() else {
            tracing::warn!(
                %peer,
                limit = MAX_METRICS_CONNECTIONS,
                "metrics connection rejected: at capacity",
            );
            drop(stream);
            continue;
        };

        let metrics = Arc::clone(&metrics);
        tokio::spawn(async move {
            let _permit = permit; // released when task finishes
            let io = TokioIo::new(stream);
            let svc = service_fn(move |req| {
                let metrics = Arc::clone(&metrics);
                async move { handle(req, metrics) }
            });
            let conn = hyper::server::conn::http1::Builder::new()
                .timer(TokioTimer::new())
                .header_read_timeout(METRICS_HEADER_READ_TIMEOUT)
                .serve_connection(io, svc);
            match tokio::time::timeout(METRICS_CONNECTION_LIFETIME, conn).await {
                Ok(Ok(())) => {}
                Ok(Err(err)) => tracing::debug!(error = %err, "metrics connection ended"),
                Err(_) => tracing::debug!(%peer, "metrics connection reached its lifetime"),
            }
        });
    }
}

#[allow(clippy::unnecessary_wraps, clippy::needless_pass_by_value)] // hyper service_fn signature requires Result and owned req.
fn handle(
    req: Request<hyper::body::Incoming>,
    metrics: Arc<Metrics>,
) -> Result<Response<Full<Bytes>>, hyper::Error> {
    if req.uri().path() != "/metrics" {
        return Ok(Response::builder()
            .status(StatusCode::NOT_FOUND)
            .body(Full::new(Bytes::from_static(b"not found\n")))
            .unwrap_or_else(|_| Response::new(Full::new(Bytes::new()))));
    }

    match metrics.encode() {
        Ok(body) => Ok(Response::builder()
            .status(StatusCode::OK)
            .header(
                "content-type",
                "application/openmetrics-text; version=1.0.0; charset=utf-8",
            )
            .body(Full::new(Bytes::from(body)))
            .unwrap_or_else(|_| Response::new(Full::new(Bytes::new())))),
        Err(err) => {
            tracing::warn!(error = %err, "metrics encode error");
            Ok(Response::builder()
                .status(StatusCode::INTERNAL_SERVER_ERROR)
                .body(Full::new(Bytes::from_static(b"encode error\n")))
                .unwrap_or_else(|_| Response::new(Full::new(Bytes::new()))))
        }
    }
}

/// RAII guard for the `active_connections` gauge.
///
/// Increments the gauge on construction, decrements on drop — so the count
/// stays correct even if the handler future is cancelled (e.g. during
/// shutdown) between open and close.
#[derive(Debug)]
pub struct ConnectionGuard<'a> {
    metrics: &'a Metrics,
}

impl<'a> ConnectionGuard<'a> {
    fn new(metrics: &'a Metrics) -> Self {
        metrics.connection_opened();
        Self { metrics }
    }
}

impl Drop for ConnectionGuard<'_> {
    fn drop(&mut self) {
        self.metrics.connection_closed();
    }
}

/// One-shot time-to-first-byte clock for one inbound paid serve.
///
/// The clock starts when the request is decoded and records into the
/// `decdn_serve_first_byte_{hit,miss}_seconds` sibling that matches the
/// [`RequestClass`] the availability gate admitted the serve under. A partial
/// hit is a [`RequestClass::CacheHit`]. [`Self::record`] consumes the clock, so a stream
/// records at most once. A stream that ends before its first frame drops the
/// clock and records nothing.
///
/// The clock also splits the total into three phases: admission (decoded to
/// the tier pick that sets the class), response (tier pick to the signed
/// `StreamResponse` written) and first frame (response written to the first
/// frame written). Funding admission falls in the first-frame phase, at the
/// payer's first proof. Each phase records into its own histogram, and a
/// `debug` event carries all three.
///
/// The clock measures this node's latency only. An open that answers before
/// admission waits for the payer's first proof, and that wait is the payer's:
/// a round trip at least, and for a discovery open the requester's choice
/// among its candidates. [`Self::mark_first_proof_at`] takes the span from the
/// response written to the proof out of the first-frame phase and the total.
#[derive(Debug)]
pub(crate) struct FirstByteClock {
    started: Instant,
    admitted: Instant,
    responded: Option<Instant>,
    /// The payer's wait for an open that answers before admission: from the
    /// response written to the payer's first proof. Zero for any other serve.
    payer_wait: Duration,
    class: RequestClass,
}

impl FirstByteClock {
    /// A clock that started at `started` and picked its serve tier at
    /// `admitted`, for a serve of class `class`.
    pub(crate) const fn new(started: Instant, admitted: Instant, class: RequestClass) -> Self {
        Self {
            started,
            admitted,
            responded: None,
            payer_wait: Duration::ZERO,
            class,
        }
    }

    /// Mark the signed `StreamResponse` written.
    pub(crate) fn mark_responded(&mut self) {
        self.mark_responded_at(Instant::now());
    }

    /// Mark the signed `StreamResponse` written at `at`.
    pub(crate) const fn mark_responded_at(&mut self, at: Instant) {
        self.responded = Some(at);
    }

    /// Mark the payer's first proof arrived, for an open that answered before
    /// admission. See [`Self::mark_first_proof_at`].
    pub(crate) fn mark_first_proof(&mut self) {
        self.mark_first_proof_at(Instant::now());
    }

    /// Mark the payer's first proof arrived at `at`, for an open that answered
    /// before admission. The span from the response written to `at` is the
    /// payer's, so the clock leaves it out of the first-frame phase and the
    /// total. The deferred admission that runs after the proof stays in. Without
    /// a response mark, there is no wait to leave out.
    pub(crate) fn mark_first_proof_at(&mut self, at: Instant) {
        if let Some(responded) = self.responded {
            self.payer_wait = at.saturating_duration_since(responded);
        }
    }

    /// Record the time since the clock started and each phase: the first frame
    /// is written. Without a response mark, only the admission phase and the
    /// total record.
    pub(crate) fn record(self, metrics: &Metrics) {
        self.record_at(metrics, Instant::now());
    }

    /// [`Self::record`] with the first frame written at `now`.
    fn record_at(self, metrics: &Metrics, now: Instant) {
        let total = now
            .saturating_duration_since(self.started)
            .saturating_sub(self.payer_wait);
        let admission = self.admitted.saturating_duration_since(self.started);
        let m = &metrics.decdn;
        m.serve_admission_seconds.observe(admission.as_secs_f64());
        let phases = self.responded.map(|responded| {
            (
                responded.saturating_duration_since(self.admitted),
                now.saturating_duration_since(responded)
                    .saturating_sub(self.payer_wait),
            )
        });
        let (first_byte, response, first_frame) = match self.class {
            RequestClass::CacheHit => (
                &m.serve_first_byte_hit_seconds,
                &m.serve_response_hit_seconds,
                &m.serve_first_frame_hit_seconds,
            ),
            RequestClass::CacheMiss => (
                &m.serve_first_byte_miss_seconds,
                &m.serve_response_miss_seconds,
                &m.serve_first_frame_miss_seconds,
            ),
        };
        first_byte.observe(total.as_secs_f64());
        if let Some((resp, frame)) = phases {
            response.observe(resp.as_secs_f64());
            first_frame.observe(frame.as_secs_f64());
        }
        tracing::debug!(
            class = ?self.class,
            total_ms = total.as_millis(),
            admission_ms = admission.as_millis(),
            response_ms = phases.map(|(r, _)| r.as_millis()),
            first_frame_ms = phases.map(|(_, f)| f.as_millis()),
            "serve first byte"
        );
    }
}

/// Drop-safe accounting for a paid delivery stream in one direction.
#[derive(Debug)]
pub(crate) struct StreamGuard {
    gauge: Arc<Gauge>,
}

impl StreamGuard {
    fn new(gauge: Arc<Gauge>) -> Self {
        gauge.inc();
        Self { gauge }
    }
}

impl Drop for StreamGuard {
    fn drop(&mut self) {
        self.gauge.dec();
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests;
