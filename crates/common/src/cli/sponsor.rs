//! Arguments for the `decdn sponsor` subcommand.

use std::net::SocketAddr;
use std::path::PathBuf;

use clap::Args;

use super::PoolChainArgs;

/// Sign capabilities on a pool this keystore owns or is an issuer of, over
/// HTTP, for callers holding its bearer token.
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
    /// The keystore must own it or be one of its issuers.
    #[arg(long, value_name = "0xHASH", env = "DECDN_SPONSOR_POOL_ID")]
    pub pool_id: String,

    /// Chain coordinates, the `PaymentPool` contract and the keystore that
    /// owns the pool or is one of its issuers.
    #[command(flatten)]
    pub chain: PoolChainArgs,
}
