//! CLI argument parsing for `decdn publish` — the origin-publisher control
//! plane (issues #1029 / #1491, ADR 002 / ADR 011). Four write commands:
//! `namespace create` (`PublisherRegistry.createNamespace`), `vet`
//! (`ManualVettingPolicy.claimVetting`), and then `assign` / `revoke`
//! (`OriginAssignment.addOrigin` / `removeOrigin`), which a vetted publisher
//! self-serves with no waiting. A `VETTER_ROLE` holder on the installed vetting
//! policy (an operator, a sign-up service, a multisig, or governance) decides
//! off-chain whether to vet a wallet; `vet` submits the signed approval it
//! gives the publisher. `assign` submits one
//! `addOrigin` per operator, so it is N transactions rather than one. Content is
//! bound to a namespace off-chain at fetch time, so there is no per-hash
//! on-chain claim. `point` leaves the chain alone: it signs a namespace
//! pointer with the publisher's keystore and hands it to a public gateway.

use clap::{Args, Subcommand};
use url::Url;

use super::common::CommonChainArgs;

/// Parse a namespace id, rejecting the reserved `0`. Namespace ids start at 1
/// (`PublisherRegistry` pre-increments from 0, and id 0 is reserved for content
/// published without a namespace), so `0` can never be owned by a publisher —
/// failing fast here saves the gas of a guaranteed-revert `addOrigin`
/// transaction, matching the client-side duplicate-operator guard.
fn parse_namespace_id(s: &str) -> Result<u64, String> {
    let id: u64 = s
        .parse()
        .map_err(|_| format!("invalid namespace id {s:?}: expected a non-negative integer"))?;
    if id == 0 {
        return Err("namespace id must be >= 1 (0 is reserved)".to_string());
    }
    Ok(id)
}

/// `decdn publish <subcommand>`.
#[derive(Args, Debug)]
pub struct PublishArgs {
    /// Publisher control-plane subcommand.
    #[command(subcommand)]
    pub command: PublishCommand,
}

/// Publisher control-plane operations.
#[derive(Subcommand, Debug)]
pub enum PublishCommand {
    /// Create a new namespace owned by the signer (`createNamespace`).
    Namespace(NamespaceArgs),
    /// Vet the signer as a publisher with a signed approval from a vetter
    /// (`claimVetting` on the installed vetting policy). The signer pays the
    /// gas; effective immediately.
    Vet(VetArgs),
    /// Seat authorized origins for a namespace (`addOrigin` per operator).
    /// Requires a signer the installed vetting policy has vetted (see `vet`);
    /// effective immediately.
    Assign(AssignArgs),
    /// Unseat one origin from a namespace (`removeOrigin`): the named
    /// operator, or the first later address on its `migratedTo` chain that
    /// holds a seat.
    Revoke(RevokeArgs),
    /// Point a namespace's host on a public gateway, `<ns>.<host>`, at a
    /// bundle: sign a pointer with the namespace owner's keystore and `PUT`
    /// it to the gateway. Nothing goes on-chain.
    Point(PointArgs),
}

/// `decdn publish namespace <subcommand>` (nested to match the issue's
/// `namespace create` phrasing and leave room for future `namespace transfer`).
#[derive(Args, Debug)]
pub struct NamespaceArgs {
    /// Namespace lifecycle subcommand.
    #[command(subcommand)]
    pub command: NamespaceCommand,
}

/// Namespace lifecycle operations.
#[derive(Subcommand, Debug)]
pub enum NamespaceCommand {
    /// Mint a fresh namespace; prints its id.
    Create(NamespaceCreateArgs),
}

/// `decdn publish namespace create` flags.
#[derive(Args, Debug)]
pub struct NamespaceCreateArgs {
    /// Chain coordinates and the publisher contract addresses.
    #[command(flatten)]
    pub chain: PublishChainArgs,
}

/// `decdn publish vet --signature <hex>` flags.
#[derive(Args, Debug)]
pub struct VetArgs {
    /// The 65-byte EIP-712 `Vetting` signature a vetter issued for the
    /// signer's address, as `0x`-prefixed hex.
    #[arg(long, value_name = "HEX")]
    pub signature: String,

    /// Chain coordinates and the `OriginAssignment` address, which names the
    /// installed vetting policy.
    #[command(flatten)]
    pub chain: PublishChainArgs,
}

/// `decdn publish assign <namespace> <ops…>` flags.
#[derive(Args, Debug)]
pub struct AssignArgs {
    /// Namespace id whose authorized-origin set is being extended.
    #[arg(value_name = "NAMESPACE", value_parser = parse_namespace_id)]
    pub namespace: u64,

    /// Operator Ethereum addresses to authorize. Each must be a registered
    /// node and is seated by its own transaction, in the order given.
    /// At least one; no duplicates.
    #[arg(value_name = "OPERATORS", required = true, num_args = 1..)]
    pub operators: Vec<String>,

    /// Chain coordinates and the publisher contract addresses.
    #[command(flatten)]
    pub chain: PublishChainArgs,
}

/// `decdn publish revoke <namespace> <operator>` flags.
#[derive(Args, Debug)]
pub struct RevokeArgs {
    /// Namespace id to unseat the origin from.
    #[arg(value_name = "NAMESPACE", value_parser = parse_namespace_id)]
    pub namespace: u64,

    /// Operator Ethereum address to unseat. The operator, or an address on
    /// its `migratedTo` chain, must currently hold a seat. The call unseats
    /// the first such address and reports it as `unseated_operator`.
    #[arg(value_name = "OPERATOR")]
    pub operator: String,

    /// Chain coordinates and the publisher contract addresses.
    #[command(flatten)]
    pub chain: PublishChainArgs,
}

/// `decdn publish point <namespace> <uri> --gateway <url>` flags.
#[derive(Args, Debug)]
pub struct PointArgs {
    /// Namespace id whose host the pointer serves.
    #[arg(value_name = "NAMESPACE", value_parser = parse_namespace_id)]
    pub namespace: u64,

    /// The bundle to serve, as `decdn:<hash>/` (the manifest hash, with the
    /// trailing slash).
    #[arg(value_name = "URI")]
    pub uri: String,

    /// The public gateway's origin, `https://decdn.link`.
    #[arg(long, value_name = "URL")]
    pub gateway: Url,

    /// The pointer's place in the namespace's sequence. The gateway takes a
    /// pointer only above the one it holds. Defaults to the current Unix
    /// time, so each publish advances it.
    #[arg(long, value_name = "SEQ")]
    pub seq: Option<u64>,

    /// Chain coordinates (the chain id and the `PublisherRegistry` address
    /// bind the signature to one deployment) and the keystore. No RPC call
    /// is made.
    #[command(flatten)]
    pub chain: PublishChainArgs,
}

/// Chain coordinates shared by the publish subcommands. Mirrors `ChainArgs`
/// but targets the publisher contracts (`PublisherRegistry`,
/// `OriginAssignment`) instead of `OperatorRegistry`. The common coordinates live
/// in [`CommonChainArgs`]; this struct adds the two publisher-contract address
/// flags.
#[derive(Args, Debug)]
pub struct PublishChainArgs {
    /// RPC endpoint, chain id, keystore, and data-dir flags shared by every
    /// chain-touching command.
    #[command(flatten)]
    pub common: CommonChainArgs,

    /// `PublisherRegistry` address (namespace lifecycle). Overrides
    /// `blockchain.publisher_registry_address`.
    #[arg(long, value_name = "ADDR")]
    pub publisher_registry_address: Option<String>,

    /// `OriginAssignment` address (assign). Overrides
    /// `blockchain.origin_assignment_address`.
    #[arg(long, value_name = "ADDR")]
    pub origin_assignment_address: Option<String>,
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::panic)]
mod tests;
