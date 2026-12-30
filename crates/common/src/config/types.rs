//! TOML-deserializable configuration file types.
//!
//! All fields are `Option` so that missing keys in the TOML file are
//! accepted. The merge logic in [`super::resolve_config`] fills in defaults.

use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use super::secret::SecretString;
use crate::cli::common::{LogFormat, LogLevel};

/// Top-level TOML configuration file structure.
#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileConfig {
    /// Identity settings.
    pub identity: Option<IdentityConfig>,
    /// Network settings.
    pub network: Option<NetworkConfig>,
    /// Blockchain settings.
    pub blockchain: Option<BlockchainConfig>,
    /// Cache settings.
    pub cache: Option<CacheConfig>,
    /// Payment settings.
    pub payment: Option<PaymentConfig>,
    /// Observability settings.
    pub observability: Option<ObservabilityConfig>,
    /// Connection rate-limiting settings.
    pub security: Option<SecurityConfig>,
    /// Node-local load-shedding thresholds (overload protection). Absent
    /// => the resolved defaults.
    pub load_shed: Option<LoadShedConfig>,
    /// `cdn/dht/v1` Kademlia DHT settings (ADR 022). Absent => defaults
    /// from the ADR 022 §DHT Rate Limiting table.
    pub dht: Option<DhtConfig>,
    /// `cdn/client/v1` serve-path settings (ADR 005). Absent => defaults from
    /// the ADR 005 §Request rate limiting table.
    pub serve: Option<ServeConfig>,
    /// Local content denylist (ADR 011 §Local Denylist). Absent => both lists
    /// empty; nothing is denied locally.
    pub content: Option<ContentConfig>,
    /// Client-scoped discovery settings. Absent => no region filter;
    /// discovery/probing considers every registered node.
    pub client: Option<ClientConfig>,
    /// `decdn` self-update settings. Absent => the CLI checks once a day for
    /// a newer signed release. CLI-only: the daemon ignores it.
    pub self_update: Option<SelfUpdateConfig>,
}

/// Identity section of the config file.
#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IdentityConfig {
    /// Node data directory.
    pub data_dir: Option<PathBuf>,
    /// ISO 3166-1 alpha-2 region code.
    pub region: Option<String>,
}

/// Client-scoped section of the config file. Independent of the
/// node-scoped `[network.discovery]` (address discovery) — this narrows which
/// peers a client discovers and opens, never ranks them.
#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClientConfig {
    /// Regions to restrict discovery to; empty/absent = no filter.
    ///
    /// This is a DISCOVERY-TIME filter only: it narrows the pool the client
    /// opens/rediscovers, for a single fetch and for every entry's candidate
    /// sample in a bundle pull alike. It does NOT apply to the open-less
    /// peer-store fast path, where measured latency ranking already governs
    /// which peers are near, so a warm store selects by latency without
    /// consulting this list.
    pub region_allowlist: Option<Vec<String>>,
}

/// `decdn` self-update section of the config file. The `decdn` CLI reads it
/// raw from the file on every run that may print the update notice; it is
/// not resolved into [`super::ResolvedConfig`] and `decdn config validate`
/// does not report it.
#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SelfUpdateConfig {
    /// Whether a `decdn` command checks once a day for a newer signed release
    /// and prints a one-line notice on stderr. `DECDN_SELF_UPDATE_CHECK`
    /// overrides it. Absent => `true`.
    pub check: Option<bool>,
}

/// Network section of the config file.
#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NetworkConfig {
    /// QUIC bind port. The node binds it on IPv4 and, when the host has IPv6,
    /// on IPv6 too.
    pub bind_port: Option<u16>,
    /// iroh relay URLs for NAT traversal. Multiple entries give relay
    /// redundancy/failover. Relay connectivity is logged after bring-up but
    /// never fatal: when no relay connects the node warns with each relay's
    /// last error and proceeds (iroh retries in the background).
    pub relay_urls: Option<Vec<String>>,
    /// Public addresses where remote peers reach this node, for a node behind
    /// a port forward or a load balancer. Each entry is `IP:port`, with an
    /// IPv6 address in brackets (`"[2606:4700::1111]:4433"`). A hostname or
    /// port 0 is refused, and the IP must be public. The port is the one peers dial,
    /// which can differ from [`Self::bind_port`]. iroh advertises each address
    /// to peers, and a running pkarr publisher (the n0 default, or
    /// [`DiscoveryConfig::pkarr_url`]) puts it in the address record beside
    /// the host's own addresses. The reachability check counts the configured
    /// addresses as public in place of the host's own. When the list
    /// holds any address, `decdn setup` and `decdn node register` register
    /// these addresses if no `--multiaddr` is given; an empty list counts as
    /// unset. The daemon and the CLI expand `${VAR}` in an entry. A change
    /// takes effect on restart.
    pub external_addrs: Option<Vec<String>>,
    /// Operator-configurable address discovery (#818 scope 1). Absent => the
    /// node uses the n0-hosted pkarr/DNS discovery (`presets::N0`, unchanged).
    /// Present => the node drops the n0 discovery leg and composes only the
    /// providers configured here (the wiring layer builds on `presets::Minimal`).
    /// Relay selection ([`Self::relay_urls`]) is an independent, orthogonal knob.
    pub discovery: Option<DiscoveryConfig>,
}

/// Operator-configurable address-discovery providers (#818 scope 1).
///
/// Two mechanisms, selectable by which keys are present and combinable:
/// - **Custom pkarr + DNS** ([`Self::pkarr_url`] + [`Self::dns_origin`]) —
///   publish this node's signed address record to an operator-run pkarr relay
///   and resolve peers via an operator-run DNS server. Closest to n0's model;
///   supports dynamic addresses.
/// - **Static peer map** ([`Self::peers`]) — a `MemoryLookup` address book
///   supplied directly in config. Fully offline/isolated; addresses must be
///   known ahead of time.
#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DiscoveryConfig {
    /// pkarr relay URL this node PUBLISHES its signed address record to. Must
    /// be paired with [`Self::dns_origin`] (a resolver for the same namespace):
    /// publishing to a relay nothing resolves from is rejected at config
    /// validation. Parse-checked as a URL at resolution.
    pub pkarr_url: Option<String>,
    /// DNS origin domain this node RESOLVES peer addresses from (TXT queries
    /// `_iroh.<z32-id>.<dns_origin>`). Valid on its own (a resolve-only node
    /// that does not publish). Checked non-empty at resolution.
    pub dns_origin: Option<String>,
    /// Static peer address book seeded into a `MemoryLookup`, keyed by peer
    /// `NodeId` (the canonical 64-char lowercase-hex form iroh emits; validated
    /// with the same parser the node uses at bring-up). Composes alongside the
    /// pkarr/DNS leg when both are set.
    pub peers: Option<std::collections::HashMap<String, DiscoveryPeer>>,
}

/// A single static peer entry for [`DiscoveryConfig::peers`]. To be useful at
/// least one of [`Self::relay_url`] / [`Self::addrs`] should be set — an
/// id-only entry yields a peer with no transport addresses to dial.
#[derive(Debug, Default, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DiscoveryPeer {
    /// This peer's home relay URL (becomes a relay transport address).
    pub relay_url: Option<String>,
    /// Direct socket addresses for this peer (`host:port`, each becomes a
    /// direct transport address). Each entry is parsed as a `SocketAddr` at
    /// resolution.
    #[serde(default)]
    pub addrs: Vec<String>,
}

/// Blockchain section of the config file.
///
/// The section's own fields name the **governance chain**: the chain that runs
/// `OperatorRegistry`, `ContentBlacklist` and the other protocol contracts, whose
/// chain id binds every stream, attestation, bind-node and pointer
/// signature. Payments run on one or more **payment
/// chains**, each a `[[blockchain.payment_chains]]` entry naming its own RPC
/// endpoint, chain id and the `PaymentPool` contracts this node accepts there
/// ([`PaymentChainConfig`]).
#[derive(Debug, Default, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BlockchainConfig {
    /// Governance-chain JSON-RPC endpoint URL.
    pub rpc_url: Option<String>,
    /// Ethereum keystore file path.
    pub eth_keystore: Option<PathBuf>,
    /// The payment chains and the `PaymentPool` contracts on each. At least
    /// one entry, each with at least one pool; no pool appears twice.
    #[serde(default)]
    pub payment_chains: Vec<PaymentChainConfig>,
    /// `CctpSweepReceiver` contract address on the governance chain: where a
    /// payment pool's CCTP sweep lands. Optional; read only by the CLI command
    /// that submits attested sweeps.
    pub cctp_sweep_receiver_address: Option<String>,
    /// Base URL of Circle's CCTP attestation service (Iris), such as
    /// `https://iris-api.circle.com`. Optional; read only by the CLI command
    /// that submits attested sweeps, which defaults to the known target's.
    pub cctp_iris_url: Option<String>,
    /// `OperatorRegistry` contract address. Also the EIP-712 `verifyingContract`
    /// for `StreamResponse` `operator_sig` signatures and origin attestations
    /// (ADR 005 § Signer binding). Required: a wrong address silently produces
    /// signatures no verifier accepts.
    pub operator_registry_address: Option<String>,
    /// `OriginAssignment` contract address. Optional: when set, the node runs the
    /// chain-backed origin directory for node-to-node routing, resolving a
    /// request's namespace to its seated origins (`getOrigins`, ADR 022) for
    /// the `FIND_VALUE` fallback. Unset => the origin directory is empty, so that
    /// fallback resolves nothing.
    pub origin_assignment_address: Option<String>,
    /// `PublisherRegistry` contract address. Independent of the origin directory:
    /// it is the publish CLI's `namespace create` target and is not consumed by
    /// the node runtime.
    pub publisher_registry_address: Option<String>,
    /// `ContentBlacklist` contract address. Required at node config resolution;
    /// startup completes the initial global + operator-scope replay before any
    /// ALPN accepts connections (ADR 011/019/031).
    pub content_blacklist_address: Option<String>,
    /// Seconds between two blacklist mutation-ledger polls (ADR 011 § Following
    /// the mutation ledger), 1 to 300. Absent =>
    /// [`super::DEFAULT_CONTENT_BLACKLIST_POLL_INTERVAL_SEC`] (300s). Only
    /// consulted when `content_blacklist_address` is set.
    pub content_blacklist_poll_interval_sec: Option<u64>,
    /// Seconds the node may go without a successful chain read before it stops
    /// serving (ADR 011 § Serving while chain-stale). While the blacklist
    /// sync cannot reach the RPC, every chain-derived serve guard — the
    /// deny-set, pool solvency, per-signer caps — answers from stale state, so a
    /// takedown that lands during the outage would go unenforced past the
    /// compliance window. Past this window the serve path refuses rather than
    /// sign responses the node can no longer vouch for. Always evaluated (there is no on/off flag); set it large to
    /// opt out. Absent => [`super::DEFAULT_CHAIN_STALENESS_GRACE_SEC`] (1800s /
    /// 30 min). Must not be `0` (that would refuse every serve). Only consulted
    /// when `content_blacklist_address` is set.
    pub chain_staleness_grace_sec: Option<u64>,
    /// Governance-chain EIP-712 `chainId`, bound into every stream response,
    /// attestation, bind-node and pointer domain separator. Absent =>
    /// [`super::DEFAULT_CHAIN_ID`] (Arbitrum Sepolia, the initial network
    /// target — matches the chain id bound on the runtime signer).
    pub chain_id: Option<u64>,
    /// Seconds between RPC connectivity watchdog probes. `0` disables the
    /// watchdog entirely; absent => default (30s). Non-zero values below
    /// `MIN_RPC_WATCHDOG_INTERVAL_SEC` are rejected at config resolution.
    pub rpc_watchdog_interval_sec: Option<u64>,
    /// Milliseconds between alloy's pending-transaction receipt polls (#1011;
    /// see `ResolvedBlockchain::receipt_poll_interval_ms`). This overrides
    /// alloy's own default, which is 250 ms for a localhost RPC (it auto-detects
    /// `127.0.0.1`/`localhost`) and 7000 ms otherwise — the 250 ms local
    /// default hammers a dev anvil. Absent => default
    /// (`DEFAULT_RECEIPT_POLL_INTERVAL_MS`, 7000 ms). Values below
    /// `MIN_RECEIPT_POLL_INTERVAL_MS` are rejected at config resolution.
    pub receipt_poll_interval_ms: Option<u64>,
    /// Maximum block span of one `eth_getLogs` request of the CLI's chain scans
    /// (`decdn receipt settle`, `decdn node earnings --address`). Set it to the
    /// RPC provider's `eth_getLogs` range limit; a scan also halves its window
    /// when the provider rejects a range. Absent =>
    /// [`super::DEFAULT_GET_LOGS_MAX_BLOCK_SPAN`] (10 000). Must not be `0`.
    /// The node reads no event log and ignores it.
    pub get_logs_max_block_span: Option<u64>,
    /// Per-chunk redemption floor (base units, `µUSDC`, ADR 003 § Pool
    /// solvency and the refundable floor `M`). The node submits an on-chain redemption
    /// transaction for a chunk of lanes only once the aggregate un-redeemed
    /// value across that chunk's lanes reaches this floor; every lane in a
    /// submitted chunk settles, so a small (dust) lane rides alongside the
    /// larger lanes that cleared the floor. Larger values amortize gas
    /// across more delivery; smaller values bound unsettled exposure.
    /// Absent => default (0.05 USDC = `50_000` `µUSDC`).
    pub redeem_threshold_micro_usdc: Option<u64>,
    /// Maximum vouchers packed into one `redeemMany` transaction. The redeemer
    /// splits a sweep across this many vouchers per transaction so a high-fan-out
    /// node stays under the block gas limit; a chunk that still fails to send
    /// oversized is halved and retried. Absent => default (`300`). Must not be
    /// `0`; rejected at config resolution.
    pub redeem_max_vouchers_per_tx: Option<u64>,
    /// Seconds between the redeemer's self-tick sweeps (#327, #751): the
    /// low-frequency backstop that sweeps every lane and redeems the chunks
    /// that clear the redemption floor, independent of the advisory per-voucher
    /// hints, so a dropped hint can never strand an accrued balance. Smaller values withdraw earnings sooner
    /// at the cost of more pool-state reads; larger values lean harder on the
    /// hints. Absent => default (300s / 5 min). Must not be `0`; rejected at
    /// config resolution.
    pub redeem_interval_secs: Option<u64>,
    /// Deposit (base units, `µUSDC`) the buyer path escrows when it **opens** a
    /// payment pool, and the target every top-up refills the pool balance
    /// toward once it is reused or runs short mid-transfer. The shared pool is
    /// fully withdrawable, so the buyer opens at this amount directly rather
    /// than escrowing a smaller first-contact lock. Both refill legs target
    /// it: the low-water refill, which both binaries run on pool reuse, and
    /// the funding recovery step, which every fetch path (`decdn get` and the
    /// daemon's node-to-node cache-miss pull) runs once no node serves at the
    /// current deposit (#1530). Larger values amortize gas across more delivery
    /// at the cost of more capital locked. Absent => default (10 USDC =
    /// `10_000_000`). Must be nonzero (the pool's `openPool` reverts on a zero
    /// deposit).
    ///
    /// Size a client's to at least 1.25 times what a node needs to serve, which
    /// is the sum of its refundable floor `M` and the price of one chunk: a
    /// client's recovery step tops up only a shortfall of at least a fifth of
    /// this deposit (ADR 003 § Deposit Economics). The daemon's step tops up
    /// any shortfall.
    pub buyer_working_deposit_micro_usdc: Option<u64>,
    /// Whether to issue an unlimited (max) USDC approval for the
    /// `PaymentPool` contract so the buyer path can join a pool (#744).
    /// The absent-default is **profile-dependent**: the node daemon defaults to
    /// `true` (a long-lived operator amortizes one unlimited approval across many
    /// node-to-node miss pulls), while `decdn get` defaults to `false`, i.e. an
    /// **exact deposit-sized** approval scoped to what each pool escrows. Set
    /// `true` on the client to opt a power user back into the unlimited
    /// allowance.
    pub buyer_max_approve: Option<bool>,
    /// The node's refundable floor `M` (base units, `µUSDC`): the minimum
    /// remaining on-chain pool balance the node insists on keeping in reserve
    /// (ADR 003 § Pool solvency and the refundable floor `M`: `M = k·ρ·B·Δ`, a
    /// function of the safety factor `k`, the price per bandwidth-time `ρ`, the
    /// aggregate bandwidth `B` the pool is defended against, and the detection
    /// delay `Δ`). The node stops serving a pool once its remaining on-chain
    /// balance minus `M` can no longer cover the next credit window, so the
    /// reserve still pays the claims it has not redeemed. `M` reserves pool
    /// balance only, not a signer's cap room, which every provider shares. Absent => default (1 USDC =
    /// `1_000_000` `µUSDC`), a conservative static value at the redeem-threshold
    /// scale; sizing this precisely per ADR 003 is governance/ops policy, not a
    /// build-time constant.
    pub pool_min_remaining_deposit_micro_usdc: Option<u64>,
    /// The node warns when its operator's `OperatorRegistry` deposit pays
    /// fewer than this many 7-day epochs at the current rate and capacity.
    /// Absent => [`super::DEFAULT_DEPOSIT_WARN_EPOCHS`] (4). `0` turns the
    /// low-deposit warning off.
    pub deposit_warn_epochs: Option<u64>,
}

/// One `[[blockchain.payment_chains]]` entry: a payment chain and the
/// `PaymentPool` contracts this node accepts payment through on it. The
/// settlement token is each pool's own `usdc()`.
#[derive(Debug, Default, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PaymentChainConfig {
    /// The payment chain's JSON-RPC endpoint URL.
    pub rpc_url: Option<String>,
    /// The payment chain's EIP-155 chain id, bound into the voucher and
    /// capability EIP-712 domains of its pools.
    pub chain_id: Option<u64>,
    /// The `PaymentPool` contract addresses on this chain, EIP-55 checksummed.
    /// At least one.
    #[serde(default)]
    pub payment_pools: Vec<String>,
    /// The idle-lane redemption floor on this chain, in `µUSDC`: a lane that
    /// accepted no voucher for half a redeem interval redeems once its
    /// unredeemed value reaches this, even when its chunk stays below
    /// `blockchain.redeem_threshold_micro_usdc`. Size it above the chain's gas
    /// for one lane plus one transaction. Above a fixed count of idle lanes below
    /// this floor, the node gives up the lowest claims that were never redeemed.
    /// Default
    /// [`crate::config::DEFAULT_REDEEM_IDLE_FLOOR_MICRO_USDC`]; must be > 0.
    pub redeem_idle_floor_micro_usdc: Option<u64>,
}

/// Cache section of the config file.
///
/// `deny_unknown_fields` is set so that a misplaced origin field (a flat
/// `origin_url` / `origin_path` directly under `[cache]`)
/// gets a clear "unknown field" error at config load instead of a silent
/// "no origin configured" surprise at the first cache miss. Origin
/// settings live under the tagged `[cache.origin]` table — see
/// [`OriginConfig`].
#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CacheConfig {
    /// Blob cache directory.
    pub cache_dir: Option<PathBuf>,
    /// Maximum cache size in megabytes. An *upper* bound on the cache ceiling,
    /// not the ceiling itself: the eviction driver clamps it down each tick so
    /// the cache never grows into the last [`Self::disk_headroom_mb`] of free
    /// space on the `cache_dir` volume (#1930). Set it deliberately large to let
    /// the disk-headroom clamp size the cache to whatever the volume offers.
    pub cache_size_mb: Option<u64>,
    /// Free disk in megabytes the eviction driver keeps unused on the
    /// `cache_dir` volume, defended against *any* process, not just this cache
    /// (#1930). Absent => [`crate::config::DEFAULT_DISK_HEADROOM_MB`] (8192, 8
    /// GiB). Each tick the effective ceiling is
    /// `footprint + max(0, free_disk - headroom)`, capped by
    /// [`Self::cache_size_mb`]; below the headroom the driver evicts to claw disk
    /// back. A value below 2 GiB, `0` included, keeps 2 GiB: below that much free
    /// disk the node stores nothing and refuses cache misses. A slow
    /// soft-evict/GC cycle means the margin is defended reactively, so keep it
    /// comfortably above one GC interval's worth of writes.
    pub disk_headroom_mb: Option<u64>,
    /// Cap on the bytes of one blob the node holds, in megabytes. The node
    /// serves a blob of any size from its own origin: past the cap it streams
    /// the rest from the origin without storing it. A pull-through serves a
    /// range at any offset of a larger blob while the bytes held for it fit.
    pub max_blob_size_mb: Option<u64>,
    /// Buyer-side ABSOLUTE per-MB rate ceiling for paid pulls (#1375), in the same
    /// per-MB units as the wire `StreamResponse.rate_per_mb`. Absent / `0` =
    /// unlimited. Bounds what this node, as a BUYER on a cache-miss pull, will
    /// accept a provider to quote — on top of the always-applied bound to the
    /// rate the chosen candidate quoted at discovery. This is a buyer-side
    /// ceiling; the node never bounds its own sell rate.
    pub max_rate_per_mb: Option<u64>,
    /// Single origin backend for cache pull-through (#437). Absent =>
    /// no origin (unless [`Self::origins`] is set); the node serves only
    /// cached content. The variant (`http`, `fs`, or `s3`) is
    /// selected by the `kind` field on the inner `[cache.origin]`
    /// table. Mutually exclusive with [`Self::origins`] — operators
    /// who need an ordered fallback list use the `[[cache.origins]]`
    /// array-of-tables form instead. Setting both at once is rejected
    /// at config resolution. Hot-reloadable, as [`Self::origins`] is.
    pub origin: Option<OriginConfig>,
    /// Ordered list of origin backends with automatic fallback (#284).
    /// On a cache miss the engine tries each entry in order; the next
    /// entry is consulted when the current one returns `NotFound`,
    /// returns a permanent error, or exhausts its per-origin transient
    /// retry budget. Deterministic per-origin failures (hash mismatch,
    /// blob-too-large) do **not** trigger fallback — they indicate a
    /// misbehaving or misconfigured backend that must surface, not be
    /// masked. Mutually exclusive with [`Self::origin`]; an empty
    /// array is rejected (omit the key for "no pull-through" rather
    /// than configuring zero origins). Duplicate entries are
    /// permitted but logged as a warning: operators may legitimately
    /// want two entries with the same target for connection-pool
    /// sharding. Hot-reloadable (`decdn node reload` or SIGHUP): the new
    /// list applies to misses that start after the reload, and an entry
    /// equal to a running one keeps its backend and circuit breakers. A
    /// filesystem root whose path is a symlink re-pointed elsewhere is
    /// therefore read through its old target until the entry's path changes
    /// or the node restarts.
    ///
    /// Worst-case *backoff* latency for an all-failing chain is
    /// `len(origins) × sum_of_backoffs(origin_retry)` plus per-attempt
    /// origin RTT/timeout. With default [`decdn_config_types::RetryPolicy`]
    /// (3 retries, sleeps `100 + 200 + 400 ms` ± jitter — see
    /// `RetryPolicy::default`) that's ~700 ms backoff per origin
    /// (~2.1 s for three origins) — *not* `max_retries × backoff_cap`,
    /// because the default schedule never saturates the 10 s cap. The
    /// `max_backoff_ms` cap only dominates if `initial_backoff_ms` is
    /// raised enough to saturate it; for the worst-case-cap regime use
    /// `max_retries × max_backoff_ms` and multiply by chain length.
    /// Plan operator timeouts accordingly — RTT/timeout per attempt
    /// usually dominates the backoff term.
    pub origins: Option<Vec<OriginConfig>>,
    /// Hex-encoded BLAKE3 hashes that must stay cached regardless of LRU
    /// pressure (#276). Each entry is 64 lowercase hex chars (BLAKE3
    /// digest size). Invalid hex or wrong-length entries cause config
    /// resolution to fail — fail-fast at load time beats a silent
    /// "entry was ignored" surprise hours later when the operator
    /// discovers the blob got evicted anyway.
    pub pinned_hashes: Option<Vec<String>>,
    /// Origin retry policy (#285). Controls exponential backoff for
    /// transient origin errors on the node-to-node `pull_through` fetch and
    /// on each outboard and range-window read, each retried on its own.
    /// The `.meta` header presence read runs once (the presence memo is its
    /// retry), and a rescan's `enumerate` is not retried.
    /// Absent => defaults from
    /// [`decdn_config_types::RetryPolicy::default`] (3 retries, 100ms
    /// initial backoff doubling to 10s cap, 10% jitter).
    /// `max_retries = 0` opts out and makes one attempt with no retry.
    /// Set once at startup; changes require a restart.
    ///
    /// `decdn_config_types::RetryPolicy` carries `#[serde(default)]` so
    /// partial sections (e.g. just `max_retries = 5`) get the rest of
    /// the fields filled from defaults.
    pub origin_retry: Option<decdn_config_types::RetryPolicy>,
    /// Per-origin circuit-breaker policy (#963). Each origin has two breakers
    /// under it: one fronts the `.meta` header, outboard and range-window
    /// reads of a fill, the other the presence and rescan reads that answer
    /// whether the origin holds a hash (neither fronts `enumerate` or a shard
    /// listing). After `failure_threshold` consecutive origin-unavailable
    /// failures (transient errors that exhausted the retry budget — NOT
    /// 404s or other permanent per-object errors) the breaker trips OPEN
    /// and fast-fails its reads of that origin for `cooldown_ms`
    /// without incurring any retry/backoff, then admits
    /// `half_open_max_calls` trial pulls to probe recovery. Absent =>
    /// defaults from [`decdn_config_types::CircuitBreakerPolicy::default`]
    /// (enabled, trip after 5 failures, 30s cooldown, 1 half-open trial).
    /// Set `enabled = false` (or `failure_threshold = 0`) to opt out and
    /// run every miss through the full retry loop regardless of origin
    /// health. Set once at startup; changes require a restart.
    ///
    /// `CircuitBreakerPolicy` carries `#[serde(default)]` so partial
    /// sections (e.g. just `cooldown_ms = 60000`) get the rest of the
    /// fields filled from defaults.
    pub circuit_breaker: Option<decdn_config_types::CircuitBreakerPolicy>,
    /// Optional `User-Agent` override sent on every HTTP origin
    /// pull-through request (#435). Absent => the workspace default
    /// (`decdn-node/<version>`); set to attribute CDN traffic in origin
    /// access logs or to apply origin-side rate limits and routing
    /// policy that distinguish CDN pulls from end-user clients. Empty
    /// string is rejected at resolution.
    pub user_agent: Option<String>,
    /// Interval between iroh-blobs GC sweeps in seconds (#518). Absent =>
    /// [`crate::config::DEFAULT_GC_INTERVAL_SEC`]. Set to `0` to disable
    /// the periodic sweep — operators with external disk-reclaim
    /// scheduling can opt out, accepting that bytes orphaned by
    /// hash-mismatch / mid-stream-error pull-through paths leak until
    /// they manually reset state. Tighter intervals shrink the
    /// hostile-origin amplification window at the cost of more
    /// list+sweep CPU per minute.
    pub gc_interval_sec: Option<u64>,
    /// Interval between origin-held-index rescans in seconds (#1130). Absent =>
    /// [`crate::config::DEFAULT_FS_RESCAN_INTERVAL_SEC`]. The node re-walks its
    /// `fs` origin directory (and re-checks present pins) at this cadence so a
    /// file dropped into the origin becomes discoverable — open answers +
    /// DHT announce — within one interval, without a restart or reload. `0`
    /// disables the periodic rescan (startup + `decdn node reload` still run
    /// it). Shorter intervals pick up new files faster at the cost of more
    /// directory-walk + `size()` I/O per minute.
    pub fs_rescan_interval_sec: Option<u64>,
    /// TTL, in seconds, for a memoised positive live-origin probe answer (#1130
    /// pt3). Absent => [`crate::config::DEFAULT_ORIGIN_PROBE_TTL_SEC`] (15). A
    /// request for a hash absent from the `fs`-enumeration ∪ pins index falls
    /// back to a live `.meta` header read against the http/s3 origin; a
    /// present-with-size answer is cached for this long so a non-pinned bucket
    /// object is discoverable without an origin round-trip on every request.
    /// Shorter TTLs track origin deletions faster at the cost of more
    /// `.meta` reads. See `origin_probe_negative_ttl_sec` for the absent-answer TTL.
    pub origin_probe_ttl_sec: Option<u64>,
    /// TTL, in seconds, for a memoised negative (absent) live-origin probe
    /// answer (#1130 pt3). Absent =>
    /// [`crate::config::DEFAULT_ORIGIN_PROBE_NEGATIVE_TTL_SEC`] (2). Caching the
    /// negative answer blunts repeated requests for one absent hash; the
    /// presence-read budget bounds a flood of distinct ones. Keeping this TTL
    /// short bounds how long a stale `Absent` read can hide newly-available own
    /// content from a request. While a remote root's budget is spent, its
    /// listing hides new content for one minute per 1000 blobs of the shard
    /// instead (ADR 005 § Request rate limiting).
    pub origin_probe_negative_ttl_sec: Option<u64>,
    /// TTL, in seconds, for a memoised fault live-origin probe answer (#1130
    /// pt3). Absent => [`crate::config::DEFAULT_ORIGIN_PROBE_FAULT_TTL_SEC`]
    /// (5). Longer than `origin_probe_negative_ttl_sec` because the memo is
    /// keyed per hash and a client retrying one hash against a failing origin
    /// is the common shape; shorter than `origin_probe_ttl_sec` because a
    /// memoised fault refuses paying clients for as long as it stands.
    /// Rejected unless `origin_probe_negative_ttl_sec <=
    /// origin_probe_fault_ttl_sec <= origin_probe_ttl_sec`.
    pub origin_probe_fault_ttl_sec: Option<u64>,
    /// Ceiling, in milliseconds, on one live `.meta` walk of the origin
    /// roots (#1130 pt3): one budget for every origin in turn, not per
    /// origin. Absent => [`crate::config::DEFAULT_ORIGIN_PROBE_TIMEOUT_MS`]
    /// (2000). A slow origin must never stall the serve hot path; on overrun
    /// the node does not advertise the blob and memoises the fault for one
    /// fault TTL, and the first origin's overrun counts against its presence
    /// circuit breaker. A walk that waited for a shard listing does neither:
    /// its overrun is a refusal the client may retry.
    pub origin_probe_timeout_ms: Option<u64>,
    /// Maximum distinct keys held per answer class in the live-origin probe
    /// memo (#1130 pt3): this many `Present` answers, and as many `Absent`
    /// and `Fault` answers besides, so a negative answer never evicts a
    /// positive one. Absent =>
    /// [`crate::config::DEFAULT_ORIGIN_PROBE_MEMO_CAPACITY`] (4096). Bounds
    /// memo memory under a random-hash request flood; the cache is
    /// best-effort, so a full class drops one arbitrary entry of its own to
    /// admit a new answer (expired entries reclaimed first).
    pub origin_probe_memo_capacity: Option<u64>,
    /// Cache eviction driver: percent of [`Self::cache_size_mb`] above which
    /// the driver actively evicts (#1173, ADR 040). Absent =>
    /// [`crate::config::DEFAULT_EVICTION_HIGH_WATER_PCT`] (90). Hard bounds
    /// `[60, 95]`; below 95% for write headroom between sweeps.
    pub eviction_high_water_pct: Option<u64>,
    /// LRU eviction driver: percent of [`Self::cache_size_mb`] the driver
    /// evicts down to before returning to idle (#1173). Absent =>
    /// [`crate::config::DEFAULT_EVICTION_TARGET_PCT`] (80). Hard bounds
    /// `[40, 90]`, and MUST be `<= eviction_high_water_pct - 5` — the 5-point
    /// hysteresis gap is structural (prevents thrash on writes hovering near
    /// the trigger), not a tunable nicety.
    pub eviction_target_pct: Option<u64>,
    /// LRU eviction driver: maximum candidates removed per tick before the
    /// driver yields (#1173). Absent =>
    /// [`crate::config::DEFAULT_EVICTION_PER_SWEEP_BUDGET`] (16). Hard bounds
    /// `[1, 256]`. Bounds worst-case driver-induced latency on the cache hot
    /// path (~1 ms filesystem-unlink per entry); the driver continues across
    /// consecutive ticks until below target or candidates are exhausted.
    pub eviction_per_sweep_budget: Option<u64>,
    /// LRU eviction driver: seconds between driver wakeups (#1173). Absent =>
    /// [`crate::config::DEFAULT_EVICTION_TICK_SECS`] (1). Hard bounds
    /// `[1, 60]`.
    ///
    /// **Cost note:** every tick measures the on-disk footprint, which walks the
    /// blob list and issues one `status()` per blob, plus an O(n) clone of the
    /// pinned set — latched or not. An idle tick is not free: the driver keeps
    /// no cached footprint, so it re-measures on every tick (ADR 040). On a
    /// cache holding many blobs,
    /// raise this to trade eviction latency for steady-state store load.
    pub eviction_tick_secs: Option<u64>,
    /// Enable node-to-node paid cache-miss pull-through (#831, ADR 001/022).
    /// When on *and* the buyer pool service bootstrapped, a miss triggers DHT
    /// provider discovery → discovery open → ranked paid pull from an upstream node,
    /// which populates the cache and is then served. When off, a cache miss
    /// serves `NotFound`. Absent resolves to a role-derived default: on when no
    /// origin backend is configured (a cache node exists to fill misses), off
    /// when one is (an origin node serves its own content). Set this explicitly
    /// to override either default. A node with it on fronts USDC egress to fill
    /// misses at the upstream's per-MB rate. It escrows
    /// `blockchain.buyer_working_deposit_micro_usdc` in a pool and refills the
    /// pool toward it at low water, so its spend is bounded by the buyer
    /// wallet's USDC. The serving path triggers a pull only behind a valid,
    /// pool-bound client, so an unpaid request cannot drive egress.
    pub node_to_node_pull_through_enabled: Option<bool>,
    /// When `false`, the node serves and seeds only content its own backend
    /// holds; a foreign hash is declined like a miss. Absent resolves to a
    /// role-derived default: `false` (origin-only) when an origin backend is
    /// configured, `true` (relay) when none is. Set this explicitly to
    /// override either default. Node-local; `cache.*` is restart-required.
    pub relay_foreign_namespaces: Option<bool>,
    /// The lifetime, in seconds, this node signs into the origin attestations
    /// it issues for content its own backend holds (ADR 022 § Origin
    /// Attestation). It takes effect only when the operator holds an origin
    /// seat. It is
    /// the takedown latency of a hash this origin stops attesting, and the
    /// time its content outlives the origin going offline. Must lie in
    /// `[3600, 86400]`. Absent =>
    /// [`decdn_protocol::DEFAULT_ATTESTATION_TTL_SEC`] (43200, 12 h).
    pub attestation_ttl_sec: Option<u32>,
    /// Number of discovered providers a node-to-node pull opens a
    /// voucher-less discovery stream on before ranking (#831). Absent =>
    /// [`crate::config::DEFAULT_NODE_PULL_OPEN_FANOUT`] (5). Higher widens
    /// provider choice at the cost of more discovery opens per miss; `0`
    /// opens none, so no pull can succeed (a way to disable the pull while
    /// keeping the feature flag on).
    pub node_pull_open_fanout: Option<usize>,
    /// Wall-clock timeout in seconds for the STREAM-OPEN stage of a single upstream pull
    /// on a node-to-node miss (#831) — connect, handshake, and the
    /// signed `StreamResponse`. It does NOT bound the buyer pool open, which precedes
    /// it on its own 5 s budget. Absent =>
    /// [`crate::config::DEFAULT_NODE_PULL_TIMEOUT_SEC`] (20). Bounds how long a
    /// miss blocks the serving path on one upstream before falling through to
    /// the next ranked candidate (or `NotFound`). This is the *per-upstream*
    /// budget; the overall pull-through deadline is derived as roughly
    /// `MAX_PROVIDER_ATTEMPTS × (pool open + it + stall)` plus a fixed discovery
    /// allowance, so the fallback loop reaches every ranked candidate (#859).
    ///
    /// It does NOT bound the streaming stage (#1134) — that is
    /// [`Self::node_pull_stall_window_sec`]. A wall clock over the bytes would
    /// cap the blob size a node can pull through at roughly
    /// `this × link speed`.
    pub node_pull_timeout_sec: Option<u64>,
    /// Throughput-floor window in seconds for the STREAMING stage of an upstream pull
    /// (#1797). Absent => [`crate::config::DEFAULT_NODE_PULL_STALL_WINDOW_SEC`] (20). Bytes
    /// read off the QUIC stream are counted sub-frame, and the pull aborts when the bytes
    /// across the trailing window fall below [`Self::node_pull_min_throughput_bps`] — so the
    /// signal is frame-size-independent and indifferent to blob size. It is what makes a pull
    /// of any size safe to leave uncapped.
    ///
    /// Tune it against upstream responsiveness, not content size: too short and a brief
    /// network hiccup abandons a healthy transfer; too long and a dead upstream is held onto
    /// for longer than necessary before the fallback loop moves on. The abort is
    /// requester-local policy and does NOT score the upstream's reputation (#1797).
    ///
    /// "Longer" is multiplied, not added. A silent candidate costs one full window of this,
    /// and the derived outer deadline budgets that for EVERY candidate, so a second here is
    /// ~3 seconds of worst-case client wait on a total miss (169 s at defaults).
    ///
    /// It also sets the head start of the time budget for each own-origin range-pull read
    /// (ADR 037): one outboard fetch or one data window of at most 4 MiB. That budget is
    /// this window plus the read size at [`Self::node_pull_min_throughput_bps`], so it
    /// scales with the read and never caps the blob size.
    pub node_pull_stall_window_sec: Option<u64>,
    /// Minimum sustained upstream throughput in bytes per second over
    /// [`Self::node_pull_stall_window_sec`] (#1797). Absent =>
    /// [`crate::config::DEFAULT_NODE_PULL_MIN_THROUGHPUT_BPS`] (65536). A stream whose
    /// throughput stays below this floor for a full window is abandoned — catching both a
    /// wedged upstream (throughput to zero) and a slow drip (a trickle that never trips a
    /// bare idle timeout). With no other source, the pull ends, the requester's stream ends
    /// early, and the node does not ask that upstream for the hash again for 30 s. `0`
    /// disables the throughput test and leaves pure idle detection: at least one byte per
    /// window.
    ///
    /// It also sets the average throughput each own-origin range-pull read must sustain
    /// after the [`Self::node_pull_stall_window_sec`] head start (ADR 037). A read past that
    /// budget fails as an origin fault and bumps `decdn_cache_origin_range_timeouts_total`.
    /// Such a read returns the whole body at once, so it has no idle form: `0` leaves
    /// those reads unbounded.
    pub node_pull_min_throughput_bps: Option<u64>,
    /// Cache eviction policy selector (ADR 040). Absent =>
    /// [`crate::config::DEFAULT_EVICTION_POLICY`] (`"lru"`). Must be `"lru"` or
    /// `"tinylfu"`; an unrecognized name is rejected at config load rather than
    /// silently falling back.
    pub eviction_policy: Option<String>,
    /// Cache admission policy selector (ADR 040). Absent =>
    /// [`crate::config::DEFAULT_ADMISSION_POLICY`] (`"always"`). Must be
    /// `"always"` or `"tinylfu"`; an unrecognized name is rejected at config
    /// load rather than silently falling back.
    pub admission_policy: Option<String>,
    /// W-TinyLFU tuning knobs (ADR 040). Consulted whenever
    /// [`Self::eviction_policy`] or [`Self::admission_policy`] is `"tinylfu"`;
    /// otherwise unused. Absent => every field defaults.
    pub tinylfu: Option<TinyLfuConfig>,
    /// Refuse-to-serve economics tuning (ADR 041): the margin policy, its
    /// discount, and per-source speculative-warming allowance. Absent =>
    /// every field defaults.
    pub serve_economics: Option<ServeEconomicsConfig>,
}

/// W-TinyLFU tuning knobs (ADR 040). See [`CacheConfig::tinylfu`].
#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TinyLfuConfig {
    /// Count-min sketch size in bytes, shared by admission and eviction.
    /// Absent => [`crate::config::DEFAULT_TINYLFU_SKETCH_BYTES`] (262144).
    /// Larger sketches reduce frequency-estimate collisions at the cost of
    /// more resident memory.
    pub sketch_bytes: Option<usize>,
    /// Prior sightings a probation member needs before promotion to the main
    /// segment. Absent => [`crate::config::DEFAULT_TINYLFU_PROMOTION_THRESHOLD`]
    /// (2).
    pub promotion_threshold: Option<u32>,
    /// Percent of `cache.cache_size_mb` the probation segment is capped to.
    /// Absent => [`crate::config::DEFAULT_TINYLFU_PROBATION_TARGET_PCT`] (10).
    /// Hard bounds `[1, 50]`.
    pub probation_target_pct: Option<u64>,
    /// Reserved: half-life in seconds for aging the frequency sketch. Absent
    /// => [`crate::config::DEFAULT_TINYLFU_AGING_HALFLIFE_SEC`] (600).
    /// Currently resolved and stored but not consulted — the shipped sketch
    /// ages on a fixed observation-count window rather than a wall-clock
    /// half-life.
    pub aging_halflife_sec: Option<u64>,
}

/// Refuse-to-serve economics tuning knobs (ADR 041). See
/// [`CacheConfig::serve_economics`].
#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServeEconomicsConfig {
    /// Refuse-to-serve policy selector. `"off"` or `"margin"`. Absent =>
    /// [`crate::config::DEFAULT_SERVE_ECONOMICS_POLICY`] (`"margin"`). An
    /// unrecognized name is rejected at config load rather than silently
    /// falling back.
    pub policy: Option<String>,
    /// Discount applied to the sell price when deciding whether a
    /// speculative pull clears its margin gate. Within `(0.0, 1.0]`. Absent
    /// => [`crate::config::DEFAULT_SERVE_ECONOMICS_DISCOUNT_BPS`] (5000,
    /// i.e. `0.5`).
    pub discount: Option<f64>,
    /// Maximum number of concurrent speculative-warming sources. `>= 1`.
    /// Absent => [`crate::config::DEFAULT_SERVE_ECONOMICS_N_MAX`] (64).
    pub n_max: Option<u32>,
    /// Per-source speculative-warming allowance, in payment base units.
    /// `> 0`. Absent =>
    /// [`crate::config::DEFAULT_SERVE_ECONOMICS_WARMING_BUDGET`]
    /// (5,000,000).
    pub warming_budget: Option<u64>,
    /// Per-source allowance refill rate, in payment base units per second.
    /// `>= 0`; `0` disables time-based refill (allowance only resets on
    /// restart or via the serve-vindicated upgrade). Absent =>
    /// [`crate::config::DEFAULT_SERVE_ECONOMICS_WARMING_REFILL`] (58).
    pub warming_refill: Option<u64>,
}

/// Origin backend selection (#437). Tagged on the inner `kind` field.
///
/// `deny_unknown_fields` is set on the enum and on each variant's
/// payload so that an operator typo (`pth = "..."` on the Fs variant, for
/// instance) fails at config load instead of silently no-opping.
///
/// Every origin root holds the publisher's own files and, for each blob, a
/// `.decdn/{hh}/{hex}.meta` that names the files holding its bytes, as
/// `decdn origin index` writes it.
///
/// ```toml
/// [cache.origin]
/// kind = "http"
/// url = "https://origin.example/"
/// namespaces = [1]
///
/// # — or —
/// [cache.origin]
/// kind = "fs"
/// path = "/var/lib/decdn/origin"
/// namespaces = [1]
///
/// # — or —
/// [cache.origin]
/// kind = "s3"
/// bucket = "decdn-blobs"
/// region = "us-east-1"
/// namespaces = [1]
/// # endpoint_url = "https://<accountid>.r2.cloudflarestorage.com"  # for R2/B2/MinIO
/// # path_style = true                                               # for MinIO
/// # prefix = "blobs/"
/// # [cache.origin.credentials] source = "static" / "default-chain"
/// ```
///
/// For multi-origin fallback (#284) use the plural `[[cache.origins]]`
/// array-of-tables form (mutually exclusive with `[cache.origin]`):
///
/// ```toml
/// [[cache.origins]]
/// kind = "http"
/// url = "https://primary.example/"
/// namespaces = [1]
///
/// [[cache.origins]]
/// kind = "s3"
/// bucket = "mirror-blobs"
/// region = "us-east-1"
/// namespaces = [1, 2]
///
/// [[cache.origins]]
/// kind = "fs"
/// path = "/var/lib/decdn/archive"
/// namespaces = [2]
/// ```
///
/// Every entry carries `namespaces`, the non-empty list of positive
/// namespace ids the origin root serves. A miss in namespace `0` tries every
/// root; a miss in another namespace tries only the roots listing it.
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase", deny_unknown_fields)]
pub enum OriginConfig {
    /// HTTP(S) origin: every object is a `GET` of `{url}/{key}`.
    Http {
        /// Base URL; must be `http`/`https` and is path-normalized to end
        /// with `/`. Each `/`-separated key segment is appended to it.
        url: String,
        /// Namespaces this origin root serves: a non-empty list of positive
        /// integers. Absent in the file => rejected at resolution.
        #[serde(default)]
        namespaces: Vec<u64>,
    },
    /// Local filesystem origin rooted at `path`; every object is the file at
    /// `{path}/{key}`. A reload keeps an unchanged entry's backend, so a
    /// `path` that is a symlink re-pointed elsewhere is read through its old
    /// target until the entry's `path` changes or the node restarts.
    Fs {
        /// Filesystem root.
        path: PathBuf,
        /// Namespaces this origin root serves: a non-empty list of positive
        /// integers. Absent in the file => rejected at resolution.
        #[serde(default)]
        namespaces: Vec<u64>,
    },
    /// S3-compatible object storage (#437): AWS S3, Cloudflare R2,
    /// Backblaze B2, `MinIO`, etc. Every object is the S3 key
    /// `{prefix?}{key}`: the same keys as the paths under a filesystem
    /// root, so operators can copy a tree between backends without
    /// rewriting tooling.
    S3(S3OriginConfig),
}

/// S3-compatible origin configuration (#437) — wire form.
///
/// Validation runs at config-resolution time via the (private)
/// `resolve_s3_origin` helper, which produces the runtime form
/// [`super::resolved::ResolvedS3Config`]. Unvalidated instances of
/// this type cannot reach the cache wiring layer because
/// [`super::resolved::ResolvedOrigin::S3`] holds the resolved form,
/// not this one.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct S3OriginConfig {
    /// Bucket name. Validated DNS-safe at config resolution
    /// (lowercase `[a-z0-9.-]`, 3–63 chars; see
    /// `validate_s3_bucket_name`).
    pub bucket: String,
    /// AWS region (e.g. `"us-east-1"`). Required because the S3 SDK
    /// uses it for `SigV4` signing even when a custom `endpoint_url`
    /// is set. Validated non-empty at config resolution.
    pub region: String,
    /// Custom endpoint URL for non-AWS S3-compatible providers (R2,
    /// B2, `MinIO`). Omit for AWS S3. Validated as `http`/`https` at
    /// config resolution.
    pub endpoint_url: Option<String>,
    /// Use path-style addressing (`https://endpoint/bucket/key`)
    /// instead of virtual-hosted-style (`https://bucket.endpoint/key`).
    /// Required `true` for `MinIO` and many self-hosted providers;
    /// AWS S3 and Cloudflare R2 use virtual-hosted-style by default.
    /// Absent => fall back to the SDK default (virtual-hosted-style).
    pub path_style: Option<bool>,
    /// Optional key prefix prepended to every fetched object. Final
    /// key is `{prefix}{key}`, where `key` is the `/`-separated object key
    /// (a `.meta` key or a source path). Validation rejects
    /// `prefix` starting with `/`, containing `..`, containing
    /// backslash, or containing ASCII control / whitespace
    /// characters; auto-appends a trailing `/` if the prefix is
    /// non-empty and missing one (mirrors `parse_origin_url`'s
    /// trailing-slash normalization).
    pub prefix: Option<String>,
    /// Credential source. Absent => use the AWS default credential
    /// chain (env vars, `~/.aws/credentials`, IAM role / instance
    /// profile).
    pub credentials: Option<S3Credentials>,
    /// Namespaces this origin root serves: a non-empty list of positive
    /// integers. Absent in the file => rejected at resolution.
    #[serde(default)]
    pub namespaces: Vec<u64>,
}

/// S3 credential source (#437). Tagged on the inner `source` field.
///
/// Static credential fields use [`SecretString`] so an incidental
/// `tracing::debug!(?cfg)` or panic backtrace cannot leak the
/// material — the wrapper redacts itself in `Debug` output, and
/// its `Serialize` impl emits a non-reversible hashed placeholder
/// rather than the cleartext, so any incidental serialization of the
/// config is redacted too (see [`SecretString`] for the full
/// contract). The codebase already redacts HTTP-origin URL credentials
/// (see `decdn_config_types::redact_for_log`); this is the same pattern
/// for TOML-borne secrets.
///
/// ```toml
/// [cache.origin.credentials]
/// source = "static"
/// access_key_id = "AKIA..."
/// secret_access_key = "..."
/// # session_token = "..."        # optional
///
/// # — or —
/// [cache.origin.credentials]
/// source = "default-chain"
/// # profile = "my-profile"       # optional, override default profile
/// ```
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "source", rename_all = "kebab-case", deny_unknown_fields)]
pub enum S3Credentials {
    /// Static IAM credentials embedded in the config file. Common
    /// for R2/B2/MinIO operator deployments where simple key-pair
    /// audit is preferred; for AWS S3, prefer the default credential
    /// chain so credentials live outside the TOML.
    Static {
        /// AWS access key ID. Stored in [`SecretString`] so it
        /// redacts in `Debug` output alongside the secret key.
        access_key_id: SecretString,
        /// AWS secret access key. Redacted in `Debug` output.
        secret_access_key: SecretString,
        /// Optional STS session token (for assume-role / SSO flows
        /// where a static key isn't enough on its own). Redacted.
        session_token: Option<SecretString>,
    },
    /// Use the standard AWS credential chain: `AWS_ACCESS_KEY_ID` /
    /// `AWS_SECRET_ACCESS_KEY` env vars, then `~/.aws/credentials`
    /// profile, then IAM role / instance profile.
    DefaultChain {
        /// Override the default profile name when reading
        /// `~/.aws/credentials`. Threaded through to the SDK as the
        /// equivalent of the `AWS_PROFILE` env var.
        profile: Option<String>,
    },
}

/// Payment section of the config file.
#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PaymentConfig {
    /// Rate per MB in USDC base units.
    pub rate_per_mb: Option<u64>,
    /// Peers this node serves free: each `NodeId` (the canonical 64-char
    /// lowercase-hex form) gets a zero quote and pays nothing (ADR 005 § Quote
    /// rules). The operator lists its own nodes and gateways. Absent or empty
    /// quotes `rate_per_mb` to every peer.
    pub free_peers: Option<Vec<String>>,
    /// Target wire-frame size for the serve path, in bytes (ADR 005
    /// §`cdn/client/v1`). Absent => [`crate::config::DEFAULT_FRAME_TARGET_BYTES`]
    /// (1 MiB). Must be > 0.
    ///
    /// Node-local policy that is never negotiated: no message carries it, the payer
    /// accepts any non-empty frame, and both bao verification and the payment meter
    /// are defined over byte counts rather than frame boundaries. Raising it lowers
    /// per-frame CPU per byte served, up to one `CHUNK_BYTES` payment interval
    /// (1 MiB) — a frame never crosses a payment-chunk boundary, so a larger value
    /// is rejected rather than silently ignored. The serve loop also clamps each
    /// frame to the credit window's remaining room, so a large value does not widen
    /// credit exposure.
    pub frame_target_bytes: Option<decdn_config_types::Bytes>,
    /// Background flush period for the lane store, in ms. See
    /// [`crate::config::DEFAULT_VOUCHER_COMMIT_INTERVAL_MS`] (5 s). Must be > 0.
    pub voucher_commit_interval_ms: Option<u64>,
}

/// Connection-concurrency section of the config file.
///
/// All fields are optional; defaults produce a safe configuration out of
/// the box.
///
/// **All fields are hot-reloadable** on SIGHUP and via `admin_v1_reload`.
/// When `max_concurrent_handlers` changes, the live `ConnectionLimiter` swaps
/// in fresh work and idle pools of the new capacity; every held
/// `OwnedSemaphorePermit` keeps draining into the semaphore it was acquired
/// from. A reload that keeps the value keeps the pools.
///
/// The node keys no limit on the source address: a relay-routed connection
/// carries no client address, so such a key binds no attacker, while honest
/// peers behind one NAT share it (#2505).
#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SecurityConfig {
    /// Size of each of the two dispatch pools, across all deCDN-authored
    /// ALPNs. The work pool caps connections that have work: a new
    /// connection beyond it is closed immediately with
    /// `APP_ERR_RATE_LIMITED`. The idle pool caps warm connections that a
    /// handler keeps open between streams; with it full, such a connection
    /// closes soon after its last answer. So at most twice this many
    /// connections are live (ADR 005 § Frame ceilings). A reload that changes
    /// the value builds new pools; a connection from before it holds its old
    /// slot, uncounted by the new pools, until it closes or next moves between
    /// pools. Default: 256.
    /// `0` disables both caps (no concurrency limit).
    pub max_concurrent_handlers: Option<u32>,
    /// Regions this node refuses to serve. An entry is an ISO 3166-1 alpha-2
    /// country code (`"KP"`) or an ISO 3166-2 subdivision code (`"UA-43"`).
    /// A request from a client whose direct IP maps to a listed country, or
    /// to a listed subdivision, gets the `Declined` refusal. Compliance with
    /// sanctions law is the operator's duty; this list is the operator's tool
    /// for it. A client that arrives through a relay shows no address, and
    /// the node serves it. Needs `geoip_database`, and a subdivision entry
    /// needs a database that carries subdivisions (a City database).
    /// Default: empty (no filtering).
    pub deny_regions: Option<Vec<String>>,
    /// Path of a `MaxMind`-format database (`GeoLite2`, DB-IP Lite, or any `.mmdb`
    /// with `country.iso_code` and, for subdivision entries,
    /// `subdivisions[].iso_code`) that maps client IPs to regions. The
    /// operator supplies the file. The node reads it at startup and again on
    /// every config reload, so replacing the file and reloading updates the
    /// data. An address the database does not list is served. Default: unset.
    pub geoip_database: Option<PathBuf>,
}

/// `[load_shed]` section — node-local load-shedding thresholds (overload
/// protection). All fields optional; unset falls back to the resolved
/// defaults.
#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LoadShedConfig {
    /// `resource-pressure` (default) or `always-admit`.
    pub policy: Option<String>,
    /// Serving egress budget in Mbps; `0` disables the egress ceiling.
    pub egress_budget_mbps: Option<u64>,
    /// Concurrency high-water mark (at/above it, shed misses, or end a
    /// stalled stream to make room).
    pub max_concurrent_serves_high: Option<u32>,
    /// Concurrency low-water mark (resume at/below).
    pub max_concurrent_serves_low: Option<u32>,
    /// Per-client concurrent-serve cap, enforced only under pressure; `0` off.
    pub per_client_serve_cap: Option<u32>,
}

/// `[dht]` section — `cdn/dht/v1` settings (ADR 022).
///
/// The Kademlia routing-table parameters (k, α, bucket count, refresh
/// interval) are pinned by the protocol and not exposed here. The
/// rate-limit knobs nest under `[dht.rate_limit]` to match ADR 022 §DHT
/// Rate Limiting and to leave room for other future `dht.*` top-level knobs (e.g.
/// bootstrap peers, republish overrides) without breaking the operator
/// key path.
#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DhtConfig {
    /// Rate-limiter settings (ADR 022 §DHT Rate Limiting). Absent =>
    /// the defaults from the ADR (20 req/s with a burst of 40).
    pub rate_limit: Option<DhtRateLimitConfig>,
}

/// `[dht.rate_limit]` — per-peer token-bucket settings (ADR 022 §DHT
/// Rate Limiting).
///
/// Defaults match the ADR's conservative ceilings on adversarial load;
/// they are NOT steady-state operating targets — the ADR's bandwidth
/// analysis (§DHT Bandwidth Analysis "Headroom against rate limits")
/// shows realistic node traffic is two orders of magnitude below the
/// per-peer cap.
///
/// Setting the rate to `0.0` disables the limiter (operator opt-out),
/// whatever the burst. A nonzero rate needs a nonzero burst: the
/// resolver rejects `rate > 0, burst == 0` as a deny-all.
#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DhtRateLimitConfig {
    /// Per-peer (source `NodeId`) sustained rate. Absent => 20 req/s
    /// (ADR 022 §DHT Rate Limiting). `0.0` disables the limiter.
    pub per_peer_rate_per_sec: Option<f64>,
    /// Per-peer burst capacity. Absent => 40. Required `> 0` when
    /// `per_peer_rate_per_sec > 0`.
    pub per_peer_burst: Option<u32>,
    /// Hard cap on the per-peer (`NodeId`) keyed-limiter map. Absent =>
    /// 4096. `0` makes the map unbounded (#645).
    pub max_tracked_per_peer: Option<usize>,
}

/// `[serve]` section — inbound `cdn/client/v1` settings (ADR 005).
///
/// The rate-limit knobs nest under `[serve.rate_limit]`, like
/// `[dht.rate_limit]`. `[client]` names the `decdn`
/// requester's own settings, so the serving side is `[serve]`.
#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServeConfig {
    /// Rate-limiter settings (ADR 005 §Request rate limiting). Absent =>
    /// the defaults from the ADR (100 req/s with a burst of 400).
    pub rate_limit: Option<ServeRateLimitConfig>,
}

/// `[serve.rate_limit]` — per-peer token-bucket settings for inbound
/// `cdn/client/v1` requests (ADR 005 §Request rate limiting).
///
/// Mirrors `[dht.rate_limit]` in shape; only the defaults differ. One
/// request is one stream, and an honest client opens many of them (one per
/// pull leg, up to 100 at once on one connection), so the cap sits well above
/// the DHT one. Setting the rate to `0.0` disables the limiter,
/// whatever the burst. A nonzero rate needs a nonzero burst: the resolver
/// rejects `rate > 0, burst == 0` as a deny-all.
#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServeRateLimitConfig {
    /// Per-peer (source `NodeId`) sustained rate. Absent => 100 req/s
    /// (ADR 005 §Request rate limiting). `0.0` disables the limiter.
    pub per_peer_rate_per_sec: Option<f64>,
    /// Per-peer burst capacity. Absent => 400. Required `> 0` when
    /// `per_peer_rate_per_sec > 0`.
    pub per_peer_burst: Option<u32>,
    /// Hard cap on the per-peer (`NodeId`) keyed-limiter map. Absent =>
    /// 4096. `0` makes the map unbounded (#645).
    pub max_tracked_per_peer: Option<usize>,
}

/// Observability section of the config file.
#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObservabilityConfig {
    /// Log verbosity level.
    pub log_level: Option<LogLevel>,
    /// Log output format.
    pub log_format: Option<LogFormat>,
    /// Prometheus metrics HTTP port.
    pub metrics_port: Option<u16>,
    /// IP address to bind the metrics HTTP server on. Defaults to
    /// `127.0.0.1`. Set to `0.0.0.0` for containerised deployments.
    pub metrics_bind: Option<std::net::IpAddr>,
    /// Loopback admin HTTP port (`appendix-binaries.md` § Admin surface). Explicit `0` disables the
    /// admin server; if the key is absent, resolution defaults to
    /// `9191`. Any positive value binds on `127.0.0.1:<port>`.
    pub admin_port: Option<u16>,
    /// OTLP collector endpoint URL.
    pub otlp_endpoint: Option<String>,
}

/// Local content-denylist section of the config file (ADR 011 §Local Denylist).
///
/// The operator's own removal lever, independent of governance: entries take
/// effect on the next reload and bind only this node. ADR 011 §One-hour
/// removal orders makes this the only mechanism sized to a sub-day statutory
/// deadline (the EU TCO one-hour clock), because it is the only one entirely
/// within the order recipient's control.
#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ContentConfig {
    /// Blob hashes this node refuses to serve. Bare 64-character lowercase hex,
    /// the same spelling as `cache.pinned_hashes`. An invalid entry fails
    /// resolution rather than being skipped, so a typo in a takedown cannot
    /// silently leave content served. Duplicates are de-duplicated, not
    /// rejected — a repeated deny is still a deny.
    pub denied_hashes: Option<Vec<String>>,
    /// Regions whose `ContentBlacklist` notice lists this node follows beyond
    /// the region of its own on-chain `regionHint` (ADR 011 § Regional notice
    /// lists), for an operator with obligations in several jurisdictions.
    /// ISO 3166-1 alpha-2 codes, case-insensitive. An invalid code fails
    /// resolution. Applied at restart.
    pub regions: Option<Vec<String>>,
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // tests
mod tests;
