//! `decdn pool` — client-side payment-pool lifecycle commands.
//!
//! Sibling of [`super::fetch`]: where `decdn get` opens/reuses the caller's own
//! `PaymentPool` deposit and pays for delivery from it, the `pool` subcommands
//! manage that deposit directly. `list` is a read-only dump of the
//! tracked buyer pools and their per-lane voucher watermark; `open` escrows a
//! fresh deposit (`openPool`); `top-up` adds funds once to a pool the caller
//! owns or, with `--watch`, whenever the balance of a pool the caller owns or
//! is an issuer of runs low;
//! `close` starts the on-chain grace-window close (`closePool`); `reclaim`
//! refunds the residual once that window has elapsed (`reclaim`, callable by
//! anyone); `assign` issues an owner-signed spending capability delegating a
//! bounded spend on the pool to a delegate signer key, printing the `dcap1:`
//! token to hand off, or registering it on a gateway. Each of `top-up`/`close`/`reclaim`/`assign` names its
//! target pool explicitly via `--pool-id` — there is no implicit per-provider
//! lookup, because one pool fans out to every provider the owner pays
//! (ADR 003). `close` and `reclaim` also accept `--all`, which enumerates every
//! pool this keystore owns on-chain (`getPools`) and acts on each eligible one.
//! `list --all` enumerates the same set read-only, which is the only way to see
//! a pool the local store has lost.
//!
//! These commands own the **client's** buyer store, `buyer-pools.redb`. A
//! `decdn-node` daemon keeps its own buyer pools in `buyer.redb` in its data
//! dir; the two files share a table format and nothing else. A data dir holding
//! any of the daemon's stores — not just `buyer.redb`, which is the file a
//! reset loses — is a node's. Pointed at one, `list` reports the node's pools
//! over the admin RPC while the daemon runs, because redb's lock leaves no disk
//! path to that file; with the daemon stopped the lock is gone, so `list` reads
//! the same `buyer.redb` directly and labels the listing as a disk read.
//! The commands that would escrow into a store the node never reads —
//! `open`, `top-up`, and the chain-enumerating `close --all` / `reclaim --all` —
//! refuse. `close --pool-id` and `reclaim --pool-id` still run, and say plainly that
//! the daemon's own record was left untouched.

use std::path::PathBuf;

use clap::{Args, Subcommand};
use url::Url;

/// `decdn pool <subcommand>`.
#[derive(Args, Debug)]
pub struct PoolArgs {
    /// Pool lifecycle subcommand.
    #[command(subcommand)]
    pub command: PoolCommand,
}

/// Client-side payment-pool lifecycle operations.
#[derive(Subcommand, Debug)]
pub enum PoolCommand {
    /// List the tracked buyer pools and their per-lane voucher watermark.
    ///
    /// Read-only. The store-backed listings name the store they read — on the
    /// `store=` line, or the `store` field under `--json` — and `--all` names
    /// the chain instead, carrying no `store` field at all.
    ///
    /// Four `source` values, and they do not emit the same `--json` pool
    /// objects, so read `source` first:
    ///
    /// - `client_store` — the CLI's own `buyer-pools.redb`, read directly.
    /// - `daemon` — a running `decdn-node`, over the admin RPC, because it
    ///   holds its `buyer.redb` exclusively while it runs.
    /// - `node_store_offline` — a stopped node's `buyer.redb`, read off disk: a
    ///   post-mortem after a crash, or a host down for maintenance.
    /// - `chain` — `--all`, which reads no local store to build its list.
    ///
    /// The two stores are separate: a client listing says nothing about a node,
    /// and vice versa.
    List(PoolListArgs),
    /// Open a fresh `PaymentPool` deposit, escrowing `--deposit-micro-usdc`
    /// USDC (`openPool`). The pool fans out to every provider paid from it
    /// (ADR 003) — there is no per-provider open.
    Open(PoolOpenArgs),
    /// Add funds to a pool the caller owns (`topUp`); with `--watch`, keep
    /// running and top up a pool the caller owns or is an issuer of whenever
    /// its balance runs low.
    TopUp(PoolTopUpArgs),
    /// Name a key that may sign capabilities for a pool the caller owns
    /// (`setIssuer`). An issuer signs capabilities and nothing else: closing,
    /// reclaiming and refunds stay with the owner. Also re-activates a revoked
    /// issuer.
    SetIssuer(PoolIssuerArgs),
    /// Revoke an issuer of a pool the caller owns (`revokeIssuer`). Capabilities
    /// it signed stay registrable for the pool's dispute window, so nodes that
    /// served against them can still redeem. To rotate a key, `set-issuer` the
    /// new one first, then `revoke-issuer` the old one.
    RevokeIssuer(PoolIssuerArgs),
    /// Start the grace-window close on a pool the caller owns (`closePool`).
    /// Redemptions stay valid until the dispute deadline; run `pool reclaim`
    /// after it elapses to recover the residual deposit.
    Close(PoolCloseArgs),
    /// Refund the residual deposit of a pool once its grace window has
    /// elapsed (`reclaim`; callable by anyone, but only the owner receives
    /// funds).
    Reclaim(PoolReclaimArgs),
    /// Sign a spending capability that delegates a bounded spend on a pool to
    /// a delegate `--signer` key, and print the `dcap1:` token to hand to that
    /// delegated client (ADR 003 §Capability delegation). With `--gateway`,
    /// sign it for a `decdn gateway`'s pending key and register it there, once
    /// or, with `--watch`, whenever the gateway needs another. The keystore must
    /// own the pool or be one of its issuers. Offline-capable: only that
    /// keystore is required to sign. A check that cannot reach the chain warns
    /// and issues the token anyway. A check that reaches the chain and finds
    /// another owner, with this keystore not an issuer, or no such pool, fails
    /// the command, because that token would be rejected at redemption.
    Assign(PoolAssignArgs),
}

/// `decdn pool assign` flags.
///
/// The `pays_for` group is what a gateway registration must state: `--host` or
/// `--any-host`.
#[derive(Args, Debug)]
#[command(group(
    clap::ArgGroup::new("pays_for").multiple(true).args(["hosts", "any_host"])
))]
pub struct PoolAssignArgs {
    /// The pool to delegate spend on (0x-prefixed 32-byte `poolId`). The
    /// keystore that signs the capability must own the pool or be one of its
    /// issuers.
    #[arg(long, value_name = "0xHASH")]
    pub pool_id: String,

    /// The delegate's Ethereum address (0x-prefixed) — the voucher-signing key
    /// authorized to spend against the pool under this capability. Exactly one
    /// of `--signer` and `--gateway` is required.
    #[arg(
        long,
        value_name = "0xADDR",
        required_unless_present = "gateway",
        conflicts_with = "gateway"
    )]
    pub signer: Option<String>,

    /// Fund the `decdn gateway` at this origin, such as
    /// `https://gw1.example.com`: read its pending key, sign the capability
    /// for that key, and register it there. The gateway's certificate is
    /// verified, and a redirect is refused. Plain `http` is accepted for a
    /// loopback IP address only, such as `http://127.0.0.1:8484`. Needs
    /// `--host` or `--any-host`.
    #[arg(long, value_name = "URL", requires = "pays_for")]
    pub gateway: Option<Url>,

    /// The delegate's cumulative spend ceiling, in micro-USDC (USDC base units).
    #[arg(long, value_name = "MICRO_USDC")]
    pub cap_micro_usdc: u64,

    /// Capability lifetime in seconds from now — the absolute Unix expiry is
    /// `now + this`. `now` is the chain head's time, or the local clock under
    /// `--offline` or when the RPC cannot be read. Mutually exclusive with
    /// `--expiry-at`; exactly one is required.
    #[arg(long, value_name = "SECS", conflicts_with = "expiry_at")]
    pub expiry_secs: Option<u64>,

    /// Absolute Unix-seconds expiry. Mutually exclusive with `--expiry-secs`;
    /// exactly one is required.
    #[arg(long, value_name = "UNIX_TS", conflicts_with = "expiry_secs")]
    pub expiry_at: Option<u64>,

    /// Limit the capability, on a public `decdn gateway`, to requests on
    /// this host (repeatable): a custom host, or `<ns>.<gateway host>`, as a
    /// lowercase DNS name. The command then also signs these terms with the
    /// same keystore and prints the `PUT /_capability` body that registers
    /// the capability with them.
    #[arg(long = "host", value_name = "NAME")]
    pub hosts: Vec<String>,

    /// Let the capability, on a `decdn gateway`, pay for any content, and
    /// print the `PUT /_capability` body that registers it so. Anyone who
    /// reaches the gateway can then spend its cap on any content.
    #[arg(long, conflicts_with = "hosts")]
    pub any_host: bool,

    /// The largest object the capability pays for on a `decdn gateway`, in
    /// MiB. Goes into the registration, so it needs `--host` or `--any-host`.
    #[arg(
        long,
        value_name = "MIB",
        requires = "pays_for",
        value_parser = clap::value_parser!(u64).range(1..)
    )]
    pub max_blob_mb: Option<u64>,

    /// The size in MiB above which the capability pays, on a public `decdn
    /// gateway`, only for a client that solved the gateway's challenge; 0
    /// asks for a challenge at every cache miss. Without it, the gateway's
    /// own threshold applies. Goes into the registration, so it needs
    /// `--host` or `--any-host`.
    #[arg(long, value_name = "MIB", requires = "pays_for")]
    pub challenge_above_mb: Option<u64>,

    /// With `--gateway`: keep running, and register a new capability, under
    /// the same terms, when the gateway holds none that this command
    /// registered (as after a restart), when less than
    /// `--low-water-micro-usdc` is left under the caps, or when the current
    /// one nears its expiry. Stops on Ctrl-C or SIGTERM.
    ///
    /// A compromised gateway can take the WHOLE POOL, not one cap: it can
    /// spend a capability, report that it holds none, and get the next one.
    /// Use a separate pool for each gateway, holding only what you are
    /// willing to lose there, and alert on the registration rate that
    /// `--metrics-listen` serves.
    // `signer` is named too: clap waives `requires = "gateway"` when an
    // argument that conflicts with `gateway` is present.
    #[arg(
        long,
        requires_all = ["gateway", "low_water_micro_usdc"],
        conflicts_with_all = ["expiry_at", "signer"]
    )]
    pub watch: bool,

    /// With `--watch`: register a new capability once less than this is left
    /// under the caps of those the gateway holds from this command, in
    /// micro-USDC. Below `--cap-micro-usdc`.
    #[arg(
        long,
        value_name = "MICRO_USDC",
        requires = "watch",
        value_parser = clap::value_parser!(u64).range(1..)
    )]
    pub low_water_micro_usdc: Option<u64>,

    /// With `--watch`: how often the gateway is checked, in seconds. A
    /// restarted gateway pays for nothing until the next check.
    #[arg(
        long,
        value_name = "SECS",
        requires = "watch",
        default_value_t = 60,
        value_parser = clap::value_parser!(u64).range(1..)
    )]
    pub interval_secs: u64,

    /// With `--watch`: serve Prometheus metrics at `/metrics` on this
    /// address, with a count of registrations by reason. Keep it on loopback
    /// or a private network.
    #[arg(long, value_name = "ADDR", requires = "watch")]
    pub metrics_listen: Option<std::net::SocketAddr>,

    /// Sign without reading the chain: no check that the keystore owns the
    /// pool or is an active issuer of it, and the local clock for `now`. The
    /// node is then the only check, at redemption. Use it with no network,
    /// or to sign with a key whose `set-issuer` has not landed yet.
    #[arg(long)]
    pub offline: bool,

    /// Shared chain + store coordinates.
    #[command(flatten)]
    pub chain: PoolChainArgs,
}

/// `decdn pool open` flags.
#[derive(Debug, clap::Args)]
pub struct PoolOpenArgs {
    /// Deposit to escrow, in micro-USDC (USDC base units).
    #[arg(long, value_name = "MICRO_USDC")]
    pub deposit_micro_usdc: u64,
    /// Chain coordinates and the payment-pool address.
    #[command(flatten)]
    pub chain: PoolChainArgs,
}

/// `decdn pool top-up` flags.
#[derive(Args, Debug)]
pub struct PoolTopUpArgs {
    /// The pool to fund (0x-prefixed 32-byte `poolId`, from `pool open`'s output
    /// or `pool list`).
    #[arg(long, value_name = "0xHASH")]
    pub pool_id: String,

    /// Amount to add, in micro-USDC (USDC base units). With `--watch`, the
    /// amount each top-up adds.
    #[arg(
        long,
        value_name = "MICRO_USDC",
        value_parser = clap::value_parser!(u64).range(1..)
    )]
    pub amount_micro_usdc: u64,

    /// Keep running, and top the pool up by `--amount-micro-usdc` whenever
    /// its remaining balance is below `--low-water-micro-usdc`. The keystore
    /// must own the pool or be one of its issuers. Stops on Ctrl-C or
    /// SIGTERM.
    #[arg(long, requires = "low_water_micro_usdc")]
    pub watch: bool,

    /// With `--watch`: top up once the pool's remaining balance drops below
    /// this, in micro-USDC.
    #[arg(
        long,
        value_name = "MICRO_USDC",
        requires = "watch",
        value_parser = clap::value_parser!(u64).range(1..)
    )]
    pub low_water_micro_usdc: Option<u64>,

    /// With `--watch`: how often the pool's balance is checked, in seconds.
    #[arg(
        long,
        value_name = "SECS",
        requires = "watch",
        default_value_t = 3600,
        value_parser = clap::value_parser!(u64).range(1..)
    )]
    pub interval_secs: u64,

    /// With `--watch`: serve Prometheus metrics at `/metrics` on this
    /// address. Keep it on loopback or a private network.
    #[arg(long, value_name = "ADDR", requires = "watch")]
    pub metrics_listen: Option<std::net::SocketAddr>,

    /// Shared chain + store coordinates.
    #[command(flatten)]
    pub chain: PoolChainArgs,
}

/// `decdn pool set-issuer` and `decdn pool revoke-issuer` flags.
#[derive(Args, Debug)]
pub struct PoolIssuerArgs {
    /// The pool (0x-prefixed 32-byte `poolId`).
    #[arg(long, value_name = "0xHASH")]
    pub pool_id: String,

    /// The issuer key's Ethereum address (0x-prefixed, 20 bytes).
    #[arg(long, value_name = "0xADDRESS")]
    pub issuer: String,

    /// Shared chain + store coordinates.
    #[command(flatten)]
    pub chain: PoolChainArgs,
}

/// `decdn pool close` flags.
///
/// Targets exactly one of a single `--pool-id` or `--all`. `--all` enumerates
/// every pool this keystore owns from chain (`getPools`) and closes the ones
/// that are still `Open`.
#[derive(Args, Debug)]
#[command(group(clap::ArgGroup::new("close_target").required(true).args(["pool_id", "all"])))]
pub struct PoolCloseArgs {
    /// The pool to close (0x-prefixed 32-byte `poolId`). Mutually exclusive
    /// with `--all`.
    #[arg(long, value_name = "0xHASH")]
    pub pool_id: Option<String>,

    /// Close every pool this keystore owns that is currently `Open`, discovered
    /// on-chain via `getPools`. Pools already closing or closed are skipped;
    /// one pool's failure does not abort the rest. Mutually exclusive with
    /// `--pool-id`.
    #[arg(long)]
    pub all: bool,

    /// Shared chain + store coordinates.
    #[command(flatten)]
    pub chain: PoolChainArgs,
}

/// `decdn pool reclaim` flags.
///
/// Targets exactly one of a single `--pool-id` or `--all`. `--all` enumerates
/// every pool this keystore owns from chain (`getPools`) and reclaims the ones
/// whose dispute window has elapsed.
#[derive(Args, Debug)]
#[command(group(clap::ArgGroup::new("reclaim_target").required(true).args(["pool_id", "all"])))]
pub struct PoolReclaimArgs {
    /// The pool to reclaim (0x-prefixed 32-byte `poolId`). Its status and
    /// dispute deadline are checked on-chain before the keystore is unlocked;
    /// a pool that is not reclaimable is refused with its cause. Mutually
    /// exclusive with `--all`.
    #[arg(long, value_name = "0xHASH")]
    pub pool_id: Option<String>,

    /// Reclaim every pool this keystore owns whose grace window has elapsed,
    /// discovered on-chain via `getPools`. Pools still `Open`, still inside
    /// their dispute window, or already reclaimed are skipped; one pool's
    /// failure does not abort the rest. Mutually exclusive with `--pool-id`.
    #[arg(long)]
    pub all: bool,

    /// Shared chain + store coordinates.
    #[command(flatten)]
    pub chain: PoolChainArgs,
}

/// Shared chain + store coordinates for `decdn pool` subcommands.
///
/// The chain coordinates resolve flag > `[blockchain]` config; the keystore and
/// data dir resolve flag > `[blockchain]`/`[identity]` config > default, exactly
/// as `decdn get` does. Flattened into each subcommand's flags so every
/// `pool` command shares one precedence path.
#[derive(Args, Debug)]
pub struct PoolChainArgs {
    /// The `PaymentPool` contract the command acts on: the on-chain call
    /// target and the EIP-712 `verifyingContract`. Without `--pool`, the first
    /// pool of the first `[[blockchain.payment_chains]]` entry; `list` without
    /// `--all` lists the stored pools of every contract.
    #[command(flatten)]
    pub payment: super::common::PoolSelectArgs,

    /// Ethereum keystore path (else `blockchain.eth_keystore` > under the data
    /// dir). Password from `$DECDN_KEYSTORE_PASSWORD`, else
    /// `--keystore-password-file`, else a TTY prompt.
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

    /// Data dir holding the buyer-pool store (else `identity.data_dir` >
    /// default).
    #[arg(long, value_name = "PATH")]
    pub data_dir: Option<PathBuf>,
}

/// `decdn pool list` flags.
///
/// Read-only. The default listing needs no chain coordinates and no keystore:
/// it reads the data dir's client buyer store — unless that data dir belongs to
/// a `decdn-node` daemon, in which case it asks the daemon over the admin RPC
/// while that daemon runs and reads its store off disk when it does not, and
/// the admin flags below apply. `--all` is the other view, and it does need the
/// chain flags and the keystore.
#[derive(Args, Debug)]
pub struct PoolListArgs {
    /// List every pool this keystore owns ON CHAIN (`getPools`), in every
    /// lifecycle state, marking which ones the local store tracks.
    ///
    /// The view that survives a reset `identity.data_dir`, because it reads no
    /// local file to build its list. When the two views disagree, believe the
    /// chain: the disagreement is itself the diagnostic.
    ///
    /// Sends no transaction and writes no pool record, so unlike `close --all`
    /// / `reclaim --all` it is NOT refused on a node's data dir. Reads every
    /// configured `PaymentPool` contract, or only `--pool`, and needs the
    /// keystore whose address it enumerates by.
    #[arg(long)]
    pub all: bool,

    /// Emit the pools as JSON instead of the aligned table.
    #[arg(long)]
    pub json: bool,

    /// Base URL of the daemon's admin HTTP surface, used only when the data
    /// dir turns out to be a node's. Also read from `DECDN_ADMIN_URL`; if
    /// unset, the port is derived from `observability.admin_port` in the
    /// config file, then the built-in default. The admin token comes from the
    /// data dir, or from `DECDN_ADMIN_TOKEN` when set.
    #[arg(long, value_name = "URL", env = "DECDN_ADMIN_URL")]
    pub admin_url: Option<String>,

    /// Roundtrip timeout in milliseconds for that admin call. Must be > 0 —
    /// jsonrpsee reads a zero duration as "never" rather than "immediately".
    /// Under `--all` a zero skips the daemon lookup and leaves `TRACKED`
    /// unknown instead of failing.
    #[arg(long, value_name = "MS", default_value_t = 5_000)]
    pub timeout_ms: u64,

    /// Chain + store coordinates. Only `--data-dir` matters to the default
    /// listing; the rest are what `--all` enumerates with.
    #[command(flatten)]
    pub chain: PoolChainArgs,
}
