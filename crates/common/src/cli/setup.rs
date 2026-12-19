//! Arguments for the `decdn setup` onboarding wizard (ADR 019 Phases 1–2).
//!
//! `setup` is thin orchestration over the existing primitives (`key-gen`,
//! `node declare`, `node deposit fund`, `node register`), gated by pre-flight
//! checks that catch the mis-ordered-step / under-funded-wallet failure class
//! ADR 019 § Context calls out, *before* any transaction is submitted. It
//! introduces no new on-chain logic of its own (#933).

use clap::Args;

use super::node::{ChainArgs, MAX_DECLARED_MBPS};

/// `decdn setup --mbps <N> --region <CC>` — run the operator through Phase 1
/// pre-flight checks and Phase 2 on-chain setup, then print a go/no-go
/// readiness summary. The flattened [`ChainArgs`] supplies the same
/// `--rpc-url` / `--operator-registry-address` / `--keystore` / `--dry-run` /
/// `--json` flags as `node deposit fund` / `node register`.
#[derive(Args, Debug)]
pub struct SetupArgs {
    /// Declared serving capacity in Mbps, at most 1,000,000 (the registry's
    /// `MAX_DECLARED_MBPS`). The operator pays for `max(MBPS, floor)` each
    /// epoch; setup funds the first deposit with 26 epochs of that burn at
    /// the current rate, read on chain.
    #[arg(long, value_name = "MBPS", value_parser = clap::value_parser!(u64).range(..=MAX_DECLARED_MBPS))]
    pub mbps: u64,

    /// ISO 3166-1 alpha-2 country code submitted as the on-chain `regionHint`
    /// (ADR 001 § Node Region Metadata) at registration — e.g. `US`, `DE`. Self-reported.
    #[arg(long, value_name = "CODE")]
    pub region: String,

    /// QUIC multiaddr to register, e.g. `/ip4/203.0.113.10/udp/4433/quic-v1`.
    /// Repeatable. The node listens on the same port over IPv4 and IPv6, so a
    /// dual-stack host also registers `/ip6/2001:db8::10/udp/4433/quic-v1`.
    /// Omitted, it defaults to each `network.external_addrs` address when the
    /// list holds any, else to the host's public address on
    /// `network.bind_port` when the default route has one. With neither, a host
    /// behind NAT registers none, and peers reach it through the relay; set the forwarded
    /// address in `network.external_addrs` or pass it here if UDP
    /// `network.bind_port` is forwarded. Without this flag, when setup
    /// registers the node, a bad `network.external_addrs` entry stops it
    /// before any key generation or transaction; the error names every such
    /// entry.
    #[arg(long = "multiaddr", value_name = "MA")]
    pub multiaddrs: Vec<String>,

    /// Skip the interactive confirmation of the deposit amount and submit without
    /// prompting (for non-interactive / CI use). The keystore password still
    /// comes from `DECDN_KEYSTORE_PASSWORD` / `--keystore-password-file`.
    #[arg(long)]
    pub yes: bool,

    /// Accept the network's current operator terms non-interactively (ADR 016
    /// § Operator-terms acceptance). Separate from `--yes` (which only skips the deposit
    /// confirmation): terms acceptance is always its own explicit act. On a
    /// terminal the terms are shown and confirmed interactively instead.
    #[arg(long = "accept-terms")]
    pub accept_terms: bool,

    /// Chain coordinates: RPC endpoint, contract addresses, and keystore.
    #[command(flatten)]
    pub chain: ChainArgs,
}
