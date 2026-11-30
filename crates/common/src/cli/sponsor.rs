//! Arguments for the `decdn sponsor` subcommand.

use std::net::SocketAddr;
use std::path::PathBuf;

use clap::Args;

use super::PoolChainArgs;

/// Sign capabilities on a pool this keystore owns, over HTTP, for callers
/// holding its bearer token.
#[derive(Args, Debug)]
pub struct SponsorArgs {
    /// Address the HTTP API listens on. Keep it on loopback or a private
    /// network: anything that reaches it with the token spends the pool.
    #[arg(long, value_name = "ADDR", default_value = "127.0.0.1:8090")]
    pub listen: SocketAddr,

    /// File holding the bearer token callers present (64 hex characters).
    /// Created with a random token, owner-only, when it does not exist.
    /// Defaults to `<data-dir>/sponsor/token`.
    #[arg(long, value_name = "PATH", env = "DECDN_SPONSOR_TOKEN_FILE")]
    pub token_file: Option<PathBuf>,

    /// The pool the capabilities spend from (0x-prefixed 32-byte `poolId`).
    /// The keystore must own it.
    #[arg(long, value_name = "0xHASH", env = "DECDN_SPONSOR_POOL_ID")]
    pub pool_id: String,

    /// Top the pool up from the keystore's wallet whenever its remaining
    /// balance drops below this, in micro-USDC. Without it, nothing tops
    /// the pool up.
    #[arg(
        long,
        value_name = "MICRO_USDC",
        requires = "refill_micro_usdc",
        value_parser = clap::value_parser!(u64).range(1..)
    )]
    pub low_water_micro_usdc: Option<u64>,

    /// Amount each top-up adds, in micro-USDC.
    #[arg(
        long,
        value_name = "MICRO_USDC",
        requires = "low_water_micro_usdc",
        value_parser = clap::value_parser!(u64).range(1..)
    )]
    pub refill_micro_usdc: Option<u64>,

    /// How often the pool balance is checked for a top-up, in seconds.
    #[arg(
        long,
        value_name = "SECS",
        default_value_t = 3600,
        value_parser = clap::value_parser!(u64).range(1..)
    )]
    pub watch_interval_secs: u64,

    /// Chain coordinates, the `PaymentPool` contract and the pool owner's
    /// keystore.
    #[command(flatten)]
    pub chain: PoolChainArgs,
}
