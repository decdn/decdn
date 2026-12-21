//! Arguments for the `decdn gateway` subcommand.

use std::net::SocketAddr;

use clap::Args;
use url::Url;

use super::ClientFetchArgs;

/// Serve `decdn:` URIs over HTTP: to a browser from a loopback gateway, or to
/// anyone from a public one.
#[derive(Args, Debug, Clone)]
pub struct GatewayArgs {
    /// Address to listen on: a loopback address, or any address with
    /// `--public-url`. `GET /<hash>[/<path>][?ns=<id>]` serves
    /// `decdn:<hash>[/<path>][?ns=<id>]`.
    #[arg(long, value_name = "ADDR", default_value = "127.0.0.1:8484")]
    pub listen: SocketAddr,

    /// The public gateway's origin; unset for a loopback gateway.
    #[command(flatten)]
    pub public: PublicArgs,

    /// Also serve the gateway's metrics (Prometheus text, `GET /metrics`)
    /// and its state (`GET /_status`, which `decdn dashboard --gateway`
    /// shows) on this loopback address, for the operator, with no token.
    /// Without it no such listener runs; the gateway still serves
    /// `/_status` on its own host.
    #[arg(long, value_name = "ADDR", value_parser = parse_loopback_addr)]
    pub metrics_listen: Option<SocketAddr>,

    /// MiB the gateway keeps of what it pulled, under `<data-dir>/cache`, to
    /// serve a later request for the same bytes without a pull. A request
    /// the cache answers whole costs no capability. It shrinks below this to
    /// keep 8 GiB of the volume free; `0` turns the cache off.
    #[arg(long, value_name = "MIB", default_value_t = 10240)]
    pub cache_mb: u64,

    /// `ContentBlacklist` address whose regional notice lists the gateway
    /// follows for its `--region` and `[content] regions`. Defaults to
    /// `blockchain.content_blacklist_address` in the config file, else the
    /// built-in testnet's.
    #[arg(long, value_name = "ADDR")]
    pub content_blacklist_address: Option<String>,

    /// Discovery and chain flags, as `decdn get` takes them. The gateway
    /// holds its own delegate keys and pays only with the capabilities
    /// registered to them (`PUT /_capability`), so the keystore and
    /// capability flags are refused. Chain coordinates that neither a flag
    /// nor the config file sets default to the built-in testnet, and
    /// `--data-dir` (where the cache, and a public gateway's namespace
    /// pointers, live) defaults to `~/.decdn/gateway`.
    #[command(flatten)]
    pub common: ClientFetchArgs,
}

/// A public gateway: the origin it serves.
#[derive(Args, Debug, Clone)]
pub struct PublicArgs {
    /// Serve the public internet at this origin, `https://decdn.link`: any
    /// `--listen` address, no token. Every request pays with the capabilities
    /// registered on the bare host. A bundle is a site at
    /// `[<ns>-]<hash32>.<host>`; register the host on the Public Suffix List
    /// so the sites' cookies stay apart.
    #[arg(long, value_name = "URL")]
    pub public_url: Option<Url>,

    /// `PublisherRegistry` address the gateway verifies namespace pointers
    /// against (`PUT /_pointer`). Defaults to `blockchain.publisher_registry_address`
    /// in the config file, else the built-in testnet's on that chain.
    #[arg(long, value_name = "ADDR", requires = "public_url")]
    pub publisher_registry_address: Option<String>,

    /// Serve this namespace on the bare host of `--public-url`, for a
    /// publisher's gateway on its own hostname: every path outside the
    /// gateway API (`/_delegate`, `/_capability`, `/_pointer`, `/_status`)
    /// is the bundle the namespace's pointer names, as on `<ns>.<host>`. The
    /// bare host then serves no `/<hash>`.
    #[arg(
        long,
        value_name = "ID",
        requires = "public_url",
        value_parser = clap::value_parser!(u64).range(1..)
    )]
    pub namespace: Option<u64>,

    /// MiB above which a cache miss needs a clearance, for a capability
    /// registered with no `challenge_above_mb` of its own. A browser earns a
    /// clearance by solving a proof of work on an interstitial page, and any
    /// other client gets a 403 that names the `decdn:` URI. `0` makes every
    /// cache miss need one.
    #[arg(
        long,
        value_name = "MIB",
        requires = "public_url",
        default_value_t = DEFAULT_CHALLENGE_ABOVE_MB
    )]
    pub challenge_above_mb: u64,

    /// PBKDF2/SHA-256 iterations of one attempt at the proof of work. The
    /// expected attempts are 16 to the power of `--challenge-difficulty`.
    #[arg(
        long,
        value_name = "ITERATIONS",
        requires = "public_url",
        default_value_t = DEFAULT_CHALLENGE_COST,
        value_parser = clap::value_parser!(u32).range(1..=1_000_000)
    )]
    pub challenge_cost: u32,

    /// Leading hex zeros the proof of work needs: each one multiplies the
    /// expected attempts by 16.
    #[arg(
        long,
        value_name = "DIGITS",
        requires = "public_url",
        default_value_t = DEFAULT_CHALLENGE_DIFFICULTY,
        value_parser = clap::value_parser!(u8).range(1..=6)
    )]
    pub challenge_difficulty: u8,
}

/// The default `--challenge-above-mb`: a request with no clearance then
/// costs a capability at most 1 MiB, so 100,000 requests for different
/// hashes cost about 100 GB of transfer.
pub const DEFAULT_CHALLENGE_ABOVE_MB: u64 = 1;

/// The default `--challenge-cost`. With [`DEFAULT_CHALLENGE_DIFFICULTY`] a
/// browser with eight workers on a recent laptop solves in about 0.35 s on
/// average, and the gateway checks a solution in about 0.3 ms.
pub const DEFAULT_CHALLENGE_COST: u32 = 1_000;

/// The default `--challenge-difficulty`.
pub const DEFAULT_CHALLENGE_DIFFICULTY: u8 = 3;

/// Parse a socket address on a loopback interface: what `--metrics-listen`
/// serves is the operator's, never the public's.
pub(crate) fn parse_loopback_addr(s: &str) -> Result<SocketAddr, String> {
    let addr: SocketAddr = s.parse().map_err(|e| format!("{s:?}: {e}"))?;
    if addr.ip().is_loopback() {
        Ok(addr)
    } else {
        Err(format!(
            "{addr} is not a loopback address: the listener serves the operator, not the public"
        ))
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::panic)]
mod tests;
