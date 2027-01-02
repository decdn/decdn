//! The retrieval flags of `decdn get`: the client-side paid pull over
//! `cdn/client/v1` (issues #391, #940, #2449).
//!
//! A one-shot client pull that dials a node by explicit
//! `--node-id`/`--addr`/`--relay-url` (or auto-discovers one, #936) and pays
//! per-MB from the caller's own `PaymentPool` deposit. The pool is
//! **auto-opened and reused**: the pull looks up the caller's live pool in its
//! persistent buyer-pool store, resuming its per-`(signer, provider)` lane
//! watermark for the chosen provider; if none exists it opens (and funds) one
//! on-chain and records it. One pool fans out
//! to every provider the caller pays (ADR 003) — there is no per-provider open.
//!
//! The on-chain coordinates (RPC, contract addresses, chain id, keystore, data
//! dir) resolve **flag > `[blockchain]`/`[identity]` config > default**, so a
//! configured client runs `decdn get decdn:<hash> -o …` with no chain flags.
//! Fields are kept as `String`/`Option`; the `cli` binary parses addresses and
//! merges the config.

use std::net::SocketAddr;
use std::num::NonZeroU64;
use std::path::PathBuf;
use std::time::Duration;

use clap::Args;

use crate::config::{DEFAULT_MAX_RATE_PER_MB, check_max_rate_per_mb};

/// The `--max-blob-mb` a fetch runs with when the flag is unset: 1 TiB.
pub const DEFAULT_MAX_BLOB_MB: u64 = 1_048_576;

/// Validate `--region` at parse time, returning the NORMALIZED code so the
/// value that reaches discovery is already canonical.
///
/// Only the flag goes through this — a `[identity] region` from the config file
/// does not, so `select_candidates` still parses defensively. Rejecting there
/// too would turn a stale config key into a hard failure of every fetch, which
/// is a bigger behavior change than this fix is for.
///
/// The error names the accepted set rather than echoing the input back, matching
/// `decdn_protocol::InvalidRegion` (a region code reaches log fields and metric
/// labels).
fn parse_region_flag(raw: &str) -> Result<String, String> {
    decdn_protocol::Region::parse(raw)
        .map(|r| r.to_string())
        .ok_or_else(|| decdn_protocol::InvalidRegion.to_string())
}

/// Parse `--max-rate-per-mb` ([`check_max_rate_per_mb`]).
fn parse_max_rate_per_mb(raw: &str) -> Result<u64, String> {
    check_max_rate_per_mb(raw.parse::<u64>().map_err(|e| e.to_string())?)
}

/// The network, chain, target, and per-blob-limit flags of `decdn get`, for a
/// blob and a bundle alike. Flattened into [`super::GetArgs`] so the
/// resolution (`flag > config > default`) and node-selection logic have one
/// definition.
///
/// Reachability and the required chain coordinates are validated at runtime
/// rather than by clap, because the relay (`network.relay_urls`, #935) and the
/// chain coordinates (`[blockchain]`) can come from config, which clap cannot
/// see. `--addr` requires `--node-id` at the clap layer.
#[derive(Debug, Clone, Args)]
pub struct ClientFetchArgs {
    /// Target node id (iroh `EndpointId`, z-base32). Omit it to auto-discover:
    /// the active node set is read from `OperatorRegistry`, the region-nearest
    /// candidates opened, and one that holds the blob picked (#936). Either
    /// way, a node's lane pays the operator its signed answer recovers to.
    #[arg(long, value_name = "ID")]
    pub node_id: Option<String>,

    /// Ignore the persisted peer store for selection this run and discover
    /// afresh; the store is still updated from what this fetch learns.
    #[arg(long, action = clap::ArgAction::SetTrue)]
    pub rediscover: bool,

    /// Direct socket address of the target node (e.g. `127.0.0.1:4433`). Only
    /// meaningful with an explicit `--node-id`; auto-discovery resolves the
    /// address itself, so this requires `--node-id`.
    #[arg(long, value_name = "HOST:PORT", requires = "node_id")]
    pub addr: Option<SocketAddr>,

    /// iroh relay URL to use for discovery-based resolution. Overrides
    /// `network.relay_urls` from config when set (#935).
    #[arg(long, value_name = "URL")]
    pub relay_url: Option<String>,

    /// The governance chain: its RPC endpoint (registry reads) and chain id
    /// (the stream signature domain).
    #[command(flatten)]
    pub governance: super::common::GovernanceChainArgs,

    /// The `PaymentPool` the fetch pays through. Without `--pool` the fetch
    /// may pay through every configured pool, one node at a time.
    #[command(flatten)]
    pub payment: super::common::PoolSelectArgs,

    /// `OperatorRegistry` contract address (0x hex) — the `operator_sig` EIP-712
    /// `verifyingContract`, and the active-node registry read when
    /// auto-discovering (no `--node-id`). Overrides
    /// `blockchain.operator_registry_address`.
    #[arg(long, value_name = "0xADDR")]
    pub operator_registry_address: Option<String>,

    /// Client region used to prefer same-region nodes when auto-discovering
    /// (#936). Matched against each node's on-chain self-attested region
    /// (`OperatorRegistry` `regionHint`, ISO 3166-1 alpha-2 per ADR 001 § Node Region Metadata, e.g. `US`,
    /// `DE`); case and surrounding whitespace are normalized away, so any
    /// spelling of a valid code works. Overrides `identity.region`; when unset
    /// (and no config region), discovery skips the region-first ordering.
    /// `decdn gateway` also follows this region's `ContentBlacklist` notice
    /// list (ADR 011 § Gateways).
    ///
    /// Rejected at parse time if it is not an accepted code, so a request for
    /// locality never silently degrades to round-robin selection with the flag
    /// discarded.
    #[arg(long, value_name = "REGION", value_parser = parse_region_flag)]
    pub region: Option<String>,

    /// Latency-driven proxy warming (#1174, ADR 037): on a cache miss whose only
    /// holders are distant, route the paid request through a nearer registered
    /// non-holder so it caches the blob and becomes the first regional copy.
    /// Engages only when it strictly helps (see `--proxy-warming-rtt-threshold-ms`
    /// / `--proxy-warming-margin-ms`); otherwise routes direct.
    ///
    /// **Defaults on (ADR 037 § Client selection policy: latency-driven proxy
    /// preference).** A chosen proxy that declines or
    /// stalls is not a regression: it cools, and the fetch carries on from the
    /// other candidates and the direct holder over the SAME shared pool (each
    /// provider is its own lane, so no new on-chain deposit is escrowed),
    /// resuming the partial it already has. The only client-observable cost is a bounded
    /// one-request latency premium the first time a locale warms a given blob.
    /// Pass `--proxy-warming false` to route direct and never warm.
    #[arg(long, value_name = "BOOL", default_value_t = true, action = clap::ArgAction::Set)]
    pub proxy_warming: bool,

    /// Proxy warming engages only when the best holder's RTT exceeds this many
    /// milliseconds (the holders are all distant). Below it, route direct.
    #[arg(long, value_name = "MS", default_value_t = 150)]
    pub proxy_warming_rtt_threshold_ms: u64,

    /// A candidate proxy must beat the best holder's RTT by at least this many
    /// milliseconds to be chosen — proxy warming is never a gamble.
    #[arg(long, value_name = "MS", default_value_t = 30)]
    pub proxy_warming_margin_ms: u64,

    /// Cap on concurrently-used holders (ADR 039): a fetch stripes a blob
    /// across at most this many holders at once. Enough to saturate typical
    /// downlinks without paying for marginal lanes.
    #[arg(long, value_name = "N", default_value_t = 4)]
    pub max_sources: usize,

    /// The slowest node to stay with, in bytes of content per second. When only
    /// one node still delivers, its last 30 seconds were below this, and another
    /// one can take over, the rest of the blob moves to that one. A standby
    /// node or an origin takes over only once the slow node was alone for 30
    /// seconds. Each node gives way at most once per attempt at a blob, and with
    /// no other node the fetch goes on. In a bundle this applies only while the
    /// whole pull is below the value. A gateway judges each pull alone. By
    /// default a slow node that is alone keeps the fetch. A node far slower than
    /// another one in the same fetch gives way without this.
    #[arg(long, value_name = "BYTES_PER_SEC")]
    pub min_throughput_bps: Option<NonZeroU64>,

    /// Stop after this many seconds with no verified progress. Without it, a
    /// terminal waits until Ctrl-C and a script stops after 10 minutes. The
    /// gateway defaults it to 120, and also ends a pull whose response reads
    /// nothing for this long.
    #[arg(long, value_name = "SECS", value_parser = clap::value_parser!(u64).range(1..))]
    pub give_up_after_secs: Option<u64>,

    /// Path to the buyer's Ethereum keystore. On the buyer's own pool this key
    /// owns the pool and signs its transactions, and the vouchers sign under a
    /// key derived from it and the data dir, so each data dir pays on its own
    /// lanes. Under `--capability` it is the delegate key, which signs the
    /// vouchers itself. Overrides `blockchain.eth_keystore`; when unset defaults
    /// to `keystore.json` under the (client-scoped) data dir. Password from
    /// `$DECDN_KEYSTORE_PASSWORD`, else `--keystore-password-file`, else a TTY
    /// prompt.
    #[arg(long, value_name = "PATH")]
    pub keystore: Option<PathBuf>,

    /// File whose contents are the keystore password. Consulted after the
    /// `DECDN_KEYSTORE_PASSWORD` env var and before an interactive prompt on a
    /// TTY. A single trailing newline is stripped; a file that is empty after
    /// that strip is a deliberate empty password, not an absent source. A path
    /// that does not exist falls through; one that exists but cannot be read is
    /// an error.
    #[arg(long, value_name = "PATH", env = "DECDN_KEYSTORE_PASSWORD_FILE")]
    pub keystore_password_file: Option<PathBuf>,

    /// Data dir holding the persistent buyer pool store (and the default
    /// keystore). Overrides `identity.data_dir`; when unset defaults to the
    /// client-scoped `~/.decdn/client` (not the node-shaped `~/.decdn`).
    #[arg(long, value_name = "PATH")]
    pub data_dir: Option<PathBuf>,

    /// Deposit (`µUSDC`) to escrow when OPENING a pool, and the target each
    /// top-up refills the pool toward once it has served verified bytes.
    /// Overrides `blockchain.buyer_working_deposit_micro_usdc`; default
    /// 10 USDC. Keep it at least 1.25 times the sum of a node's refundable
    /// floor (1 USDC by default) and the price of one MiB: a refused fetch tops
    /// the pool up only once a fifth of this deposit is spent. Must be nonzero
    /// (openPool reverts on a zero deposit).
    #[arg(long, value_name = "MICRO_USDC")]
    pub working_deposit_micro_usdc: Option<u64>,

    /// Client-side cap on the bytes of one blob this fetch holds, in MiB. A
    /// range anywhere in a larger blob is fetched while the bytes held fit; a
    /// fetch that would hold more ends with `BlobTooLarge`. Defaults to 1 TiB
    /// (1,048,576 MiB) — far above any real blob, so `decdn get` downloads
    /// normal content by its hash without tuning, yet low enough to bound what a
    /// provider's over-claimed `total_bytes` can cost locally. A public
    /// gateway (`--public-url`) defaults it to 10, since an anonymous client
    /// asks and its capabilities pay. Lower it as a tighter budget guard, or
    /// set `0` to disable the cap entirely. For a bundle this is the
    /// per-entry cap.
    ///
    /// The cost it bounds is on disk, not memory: the streaming pull buffers only
    /// received bytes in RAM, so RAM stays bounded whatever the claim, and a
    /// provider that over-claims `total_bytes` fails bao verification against the
    /// requested hash regardless of this value. But the ranged store pre-sizes a
    /// sparse bao outboard sidecar (~0.4% of `total_bytes`) via `set_len` at
    /// creation, so without a ceiling an absurd claim could surface a local disk
    /// or quota error before verification rejects it. This gate caps that pre-size
    /// (1 TiB → ~4 GiB) by clamping the claim to the furthest requested offset
    /// plus this cap first.
    #[arg(long, value_name = "MB")]
    pub max_blob_mb: Option<u64>,

    /// The most to pay a node per MB, in USDC base units, from 1 to 1000. The
    /// default is about $0.019 per GB, twice the default node rate; 1000 accepts
    /// any price. Every answer carries the node's signed price, so the fetch
    /// sees it **before** it pays (#1375) and never pays a node that asks for
    /// more. When every source asks for more, the fetch ends and names the
    /// lowest price it saw. For a bundle this applies per entry.
    #[arg(
        long,
        value_name = "UNITS",
        default_value_t = DEFAULT_MAX_RATE_PER_MB,
        value_parser = parse_max_rate_per_mb
    )]
    pub max_rate_per_mb: u64,

    /// The most USDC (base units) this payer holds as credit at one node, across
    /// every signer (ADR 003 § Credit Window). A node sends only what a stream has
    /// paid for, so this is the most a node that keeps the credit can take. It is
    /// converted to bytes at the rate the node quotes. Default 640: 64 MiB at
    /// the default node rate. Payer policy: nodes never see it.
    #[arg(long, value_name = "UNITS", default_value_t = 640)]
    pub pay_ahead_cap: u64,

    /// The payer's window toward a node is its verified bytes divided by this,
    /// once that exceeds one chunk plus one chunk group, up to
    /// `--pay-ahead-cap`. A node the payer has not used starts at the floor.
    #[arg(long, value_name = "N", default_value_t = 2, value_parser = clap::value_parser!(u64).range(1..))]
    pub pay_ahead_divisor: u64,

    /// How many verified bytes one written-off byte cancels when the payer sizes
    /// a node's window. A node that takes credit and does not deliver loses the
    /// window it had earned — new verified bytes must outgrow the loss — so a
    /// higher value forgives less.
    #[arg(long, value_name = "N", default_value_t = 20)]
    pub loss_weight: u64,

    /// Hard cap on the total wall-clock time of the `OperatorRegistry` read
    /// (discovery), in milliseconds. Defaults to 1 hour.
    ///
    /// It does NOT bound the blob fetch: a progressing pull carries no overall wall-clock
    /// cap, so a healthy transfer of any size completes as long as the upstream keeps
    /// feeding it bytes (#1134). `--give-up-after-secs` bounds a fetch that stops making
    /// progress.
    ///
    /// Exceeding this budget on the registry read (including its retry schedule) is treated
    /// as a read failure, so a cached peer list is still used if one is present. It does NOT
    /// bound the discovery opens that rank candidates either — each open is bounded per node
    /// by its own timeout, not by this flag.
    #[arg(long, value_name = "MS", default_value_t = 3_600_000, value_parser = clap::value_parser!(u64).range(1..))]
    pub timeout_ms: u64,

    /// Adopt a delegated pool + capability instead of opening/reusing the
    /// caller's OWN pool. Pass the `dcap1:` token printed by `decdn pool assign`:
    /// it names the pool and authorizes THIS client's loaded key to spend against
    /// it up to the owner-set cap. The loaded keystore MUST be the delegate signer
    /// the token authorizes (a mismatch aborts). The delegate does not own the
    /// pool, so its funding recovery step cannot top up: an exhausted cap or a
    /// drained pool needs the owner to top up or issue a capability for a new
    /// signer key.
    /// Mutually exclusive with `--capability-file`.
    #[arg(long, value_name = "TOKEN", conflicts_with = "capability_file")]
    pub capability: Option<String>,

    /// Read the `dcap1:` capability token from a file (its whole trimmed
    /// contents) rather than the command line, keeping it out of shell history
    /// and the process table. Mutually exclusive with `--capability`.
    #[arg(long, value_name = "PATH", conflicts_with = "capability")]
    pub capability_file: Option<PathBuf>,
}

impl ClientFetchArgs {
    /// Wall-clock cap on the `OperatorRegistry` read, including its ADR 012 retry
    /// schedule (#1349): the `--timeout-ms` value.
    ///
    /// A separate budget, not a shared one: sharing would make a bundle's per-entry
    /// fetch depend on how long the read took.
    ///
    /// # What this does NOT bound
    ///
    /// The discovery opens. A blob fetch opens `SELECT_K` candidates after the read,
    /// and a bundle pull opens them per entry; neither is inside this budget. Named here
    /// because the obvious reading of "discovery" includes the opens, and it does not.
    #[must_use]
    pub const fn discovery_cap(&self) -> Duration {
        Duration::from_millis(self.timeout_ms)
    }

    /// The `--give-up-after-secs` override of the no-progress limit, or `None`
    /// for the default (a terminal waits, a script stops after 10 minutes).
    #[must_use]
    pub const fn give_up_after(&self) -> Option<Duration> {
        match self.give_up_after_secs {
            Some(secs) => Some(Duration::from_secs(secs)),
            None => None,
        }
    }

    /// The `--max-blob-mb` cap, or [`DEFAULT_MAX_BLOB_MB`] when the flag is
    /// unset. `0` is no cap.
    #[must_use]
    pub fn max_blob_mb(&self) -> u64 {
        self.max_blob_mb.unwrap_or(DEFAULT_MAX_BLOB_MB)
    }

    /// The `dcap1:` capability token this fetch adopts, if any: the inline
    /// `--capability` value, or the trimmed contents of `--capability-file`.
    /// `None` selects the self-owned pool path (unchanged). Clap's
    /// `conflicts_with` guarantees at most one of the two is set.
    ///
    /// # Errors
    ///
    /// When `--capability-file` is set but the file cannot be read.
    pub fn resolve_capability_token(&self) -> anyhow::Result<Option<String>> {
        if let Some(token) = &self.capability {
            return Ok(Some(token.clone()));
        }
        match &self.capability_file {
            Some(path) => {
                let raw = std::fs::read_to_string(path).map_err(|e| {
                    anyhow::anyhow!("read --capability-file {}: {e}", path.display())
                })?;
                Ok(Some(raw.trim().to_string()))
            }
            None => Ok(None),
        }
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic
)]
mod tests;
