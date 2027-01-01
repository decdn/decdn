//! Shared config and chain plumbing for the CLI commands.
//!
//! `load_config` reads the TOML config through
//! [`decdn_common::config::load_file_config`] and records which file it read.
//! The `resolve_*` field resolvers give every command one flag > config >
//! default precedence for the data dir, keystore, chain id and payment pools.
//! [`resolve`] and [`resolve_publish`] build the operator and publisher
//! coordinates from them, and `operator_session` runs that setup for the
//! operator commands and builds a wallet-filled provider with
//! [`decdn_client::provider::build_provider`], over which
//! [`OperatorSession::operator_registry`] reaches the `OperatorRegistry`.

use std::path::{Path, PathBuf};

use alloy::primitives::Address;
use alloy::providers::Provider;
use alloy::signers::local::PrivateKeySigner;
use anyhow::Context;
use decdn_client::session::PaymentPoolChain;
use decdn_common::cli;
use decdn_common::cli::common::expand_tilde;
use decdn_common::config::types::PaymentChainConfig;
use decdn_common::config::{DEFAULT_CHAIN_ID, FileConfig, load_file_config};
use decdn_incentive::eth_identity::{self, PasswordSource, PasswordUse, ResolvedPassword};
use decdn_incentive::operator_registry::OperatorRegistry;

use super::buyer_store::DataDirSource;

/// Where a [`LoadedConfig`] came from, so a command can name the file it read
/// or say that it found none.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) enum ConfigSource {
    /// No file was looked for: no `--config` and no default config path.
    #[default]
    NoPath,
    /// The config was read from this file.
    Read(PathBuf),
    /// No `--config` was given and the default config path holds no file.
    Missing(PathBuf),
}

/// A parsed config file and the file it came from.
#[derive(Debug, Default)]
pub(crate) struct LoadedConfig {
    /// The parsed, `${VAR}`-expanded config; empty when no file was read.
    pub(crate) file: FileConfig,
    /// The file `file` was read from, or why none was read.
    pub(crate) source: ConfigSource,
}

/// Load the config from `config_path` (the `--config` flag, tilde-expanded),
/// else from the default path, through
/// [`decdn_common::config::load_file_config`]. An explicit path that is
/// missing or unreadable is an error; a missing default path yields an empty
/// config, since every field can also come from a flag. A default path whose
/// existence cannot be checked (a directory the caller cannot read) is an
/// error, not a missing file.
///
/// # Errors
///
/// The file cannot be read, does not parse, or names an unset `${VAR}`, or
/// the default path cannot be checked.
pub(crate) fn load_config(config_path: Option<&Path>) -> anyhow::Result<LoadedConfig> {
    let source = find_config(config_path)?;
    let file = match &source {
        ConfigSource::Read(path) => load_file_config(Some(path))?,
        ConfigSource::NoPath | ConfigSource::Missing(_) => FileConfig::default(),
    };
    Ok(LoadedConfig { file, source })
}

/// The config file [`load_config`] reads, without reading it.
fn find_config(config_path: Option<&Path>) -> anyhow::Result<ConfigSource> {
    if let Some(p) = config_path {
        return Ok(ConfigSource::Read(expand_tilde(p)));
    }
    let Some(p) = cli::common::default_config_path() else {
        return Ok(ConfigSource::NoPath);
    };
    match p.try_exists() {
        Ok(true) => Ok(ConfigSource::Read(p)),
        Ok(false) => Ok(ConfigSource::Missing(p)),
        Err(e) => {
            Err(anyhow::Error::new(e).context(format!("check for config file {}", p.display())))
        }
    }
}

/// `identity.data_dir` of the config file [`load_config`] reads, tilde-expanded.
/// Only that field is read ([`decdn_common::config::load_data_dir`]), so a
/// `${VAR}` that only the daemon's environment sets does not hide it. `None`
/// when there is no file or the file does not set it.
///
/// # Errors
///
/// The file cannot be read or is not TOML, the field names an unset `${VAR}`,
/// or the default path cannot be checked.
pub(crate) fn load_data_dir(config_path: Option<&Path>) -> anyhow::Result<Option<PathBuf>> {
    match find_config(config_path)? {
        ConfigSource::Read(path) => decdn_common::config::load_data_dir(&path),
        ConfigSource::NoPath | ConfigSource::Missing(_) => Ok(None),
    }
}

/// The daemon's QUIC bind port, resolved as the daemon resolves it (see
/// [`decdn_common::config::configured_bind_port`]).
pub(crate) fn bind_port(file: &FileConfig) -> u16 {
    decdn_common::config::configured_bind_port(file.network.as_ref().and_then(|n| n.bind_port))
}

/// `network.external_addrs`, validated by the daemon's rule (see
/// [`decdn_common::config::configured_external_addrs`]): public `IP:port`
/// addresses in configured order, each kept once. Empty when unset.
///
/// # Errors
///
/// Returns one error that names every bad entry, each under
/// `network.external_addrs[i]`.
pub(crate) fn external_addrs(file: &FileConfig) -> anyhow::Result<Vec<std::net::SocketAddr>> {
    decdn_common::config::configured_external_addrs(
        file.network
            .as_ref()
            .and_then(|n| n.external_addrs.as_deref())
            .unwrap_or_default(),
    )
}

/// `blockchain.buyer_working_deposit_micro_usdc`, or its default: what the
/// node escrows when it opens the pool its cache-miss pulls pay from.
pub(crate) fn buyer_working_deposit_micro_usdc(file: &FileConfig) -> u64 {
    file.blockchain
        .as_ref()
        .and_then(|b| b.buyer_working_deposit_micro_usdc)
        .unwrap_or(decdn_common::config::DEFAULT_BUYER_WORKING_DEPOSIT_MICRO_USDC)
}

/// Whether `cache.node_to_node_pull_through_enabled` resolves on, by the
/// daemon's rule ([`decdn_common::config::role_derived_pull_through`]): the
/// explicit value, else on exactly when an origin backend is set.
pub(crate) fn pull_through(file: &FileConfig) -> bool {
    let cache = file.cache.as_ref();
    decdn_common::config::role_derived_pull_through(
        cache.and_then(|c| c.node_to_node_pull_through_enabled),
        cache.is_some_and(|c| c.origin.is_some() || c.origins.is_some()),
    )
}

/// The `[[blockchain.payment_chains]]` entries, in configured order.
pub(crate) fn payment_chains(file: &FileConfig) -> &[PaymentChainConfig] {
    file.blockchain
        .as_ref()
        .map_or(&[], |b| b.payment_chains.as_slice())
}

/// The governance chain id: `flag`, else `blockchain.chain_id`, else the
/// initial network's.
pub(crate) fn resolve_chain_id(flag: Option<u64>, file: &FileConfig) -> u64 {
    flag.or_else(|| file.blockchain.as_ref().and_then(|b| b.chain_id))
        .unwrap_or(DEFAULT_CHAIN_ID)
}

/// The data directory: `flag`, else `identity.data_dir`, tilde-expanded, else
/// `default` (`cli::default_data_dir` for a node command,
/// `cli::default_client_data_dir` for a client one). Returns which step won.
///
/// # Errors
///
/// Neither is set and `default` has no home directory to build on.
pub(crate) fn resolve_data_dir(
    flag: Option<&Path>,
    file: &FileConfig,
    default: fn() -> Option<PathBuf>,
) -> anyhow::Result<(PathBuf, DataDirSource)> {
    flag.map(|p| (p.to_path_buf(), DataDirSource::Flag))
        .or_else(|| {
            file.identity
                .as_ref()
                .and_then(|i| i.data_dir.clone())
                .map(|p| (p, DataDirSource::Config))
        })
        .map(|(p, source)| (expand_tilde(&p), source))
        .or_else(|| default().map(|p| (p, DataDirSource::Default)))
        .ok_or_else(|| {
            anyhow::anyhow!("data_dir not set and no default available (pass --data-dir)")
        })
}

/// The Ethereum keystore: `flag`, else `blockchain.eth_keystore`,
/// tilde-expanded, else `keystore.json` under `data_dir`.
pub(crate) fn resolve_keystore(flag: Option<&Path>, file: &FileConfig, data_dir: &Path) -> PathBuf {
    flag.map(Path::to_path_buf)
        .or_else(|| {
            file.blockchain
                .as_ref()
                .and_then(|b| b.eth_keystore.clone())
        })
        .map_or_else(
            || eth_identity::keystore_path(data_dir),
            |p| expand_tilde(&p),
        )
}

/// Every pool a command may act on: `--pool`, else every configured pool (see
/// [`super::pool_select::resolve_pools`]). An entry with no chain id is on
/// `governance_chain_id`.
///
/// # Errors
///
/// A malformed `--pool` or configured address; a pool with no RPC endpoint;
/// no pool at all.
pub(crate) fn resolve_payment_pools(
    select: &cli::PoolSelectArgs,
    file: &FileConfig,
    governance_chain_id: u64,
) -> anyhow::Result<Vec<PaymentPoolChain>> {
    super::pool_select::resolve_pools(select, payment_chains(file), governance_chain_id)
}

/// Coordinates resolved from flags > config file > defaults.
#[derive(Debug)]
pub struct Resolved {
    /// JSON-RPC endpoint the command talks to.
    pub rpc_url: String,
    /// EVM chain id, checked against what the endpoint reports.
    pub chain_id: u64,
    /// Operator registry address the on-chain `node` commands act on.
    pub operator_registry_address: Address,
    /// Path to the operator's Ethereum keystore file.
    pub keystore: PathBuf,
    /// Node data directory; the keystore and node key default to paths
    /// under it.
    pub data_dir: PathBuf,
}

/// Resolve the `rpc_url` / `chain_id` / `data_dir` / `keystore` fields shared by
/// every operator and publisher command with the same flag > config > default
/// precedence. The data dir defaults to the node's.
fn resolve_common(
    chain: &cli::CommonChainArgs,
    file: &FileConfig,
) -> anyhow::Result<(String, u64, PathBuf, PathBuf)> {
    let rpc_url = chain
        .rpc_url
        .clone()
        .or_else(|| file.blockchain.as_ref().and_then(|b| b.rpc_url.clone()))
        .ok_or_else(|| {
            anyhow::anyhow!("rpc_url not set (pass --rpc-url or set blockchain.rpc_url)")
        })?;
    let chain_id = resolve_chain_id(chain.chain_id, file);
    let (data_dir, _) = resolve_data_dir(chain.data_dir.as_deref(), file, cli::default_data_dir)?;
    let keystore = resolve_keystore(chain.keystore.as_deref(), file, &data_dir);
    Ok((rpc_url, chain_id, data_dir, keystore))
}

/// Resolve the chain coordinates with flag > config > default precedence.
/// Pure so the precedence is unit-testable.
pub fn resolve(chain: &cli::ChainArgs, file: &FileConfig) -> anyhow::Result<Resolved> {
    // `resolve_common` first so `rpc_url` is the first missing field reported.
    let (rpc_url, chain_id, data_dir, keystore) = resolve_common(&chain.common, file)?;
    let operator_registry_raw = chain
        .operator_registry_address
        .clone()
        .or_else(|| {
            file.blockchain
                .as_ref()
                .and_then(|b| b.operator_registry_address.clone())
        })
        .ok_or_else(|| {
            anyhow::anyhow!(
                "operator_registry_address not set (pass --operator-registry-address or set \
                 blockchain.operator_registry_address)"
            )
        })?;
    let operator_registry_address =
        parse_nonzero_address(&operator_registry_raw, "operator_registry_address")?;
    Ok(Resolved {
        rpc_url,
        chain_id,
        operator_registry_address,
        keystore,
        data_dir,
    })
}

// Address parsing lives in `decdn-common` so the zero-address guard is shared,
// not duplicated, across the daemon, this CLI, and `decdn-incentive` (#1219).
// Re-exported here so the `chain_ctx::parse_address` / `chain_ctx::parse_nonzero_address`
// call sites across the CLI resolve to it.
pub use decdn_common::address::{parse_address, parse_nonzero_address};

/// Load the operator's Ethereum keystore signer, sourcing the password per
/// `password_sources` — the same precedence the daemon uses.
///
/// `load_signer` runs the keystore's scrypt KDF, which is CPU-heavy
/// (hundreds of ms); it is offloaded to `spawn_blocking` so it doesn't stall
/// the async executor, matching `decdn-node`'s runtime keystore load.
pub async fn load_operator_signer(
    chain: &cli::CommonChainArgs,
    keystore: &Path,
) -> anyhow::Result<PrivateKeySigner> {
    load_signer_with_password_file(chain.keystore_password_file.as_deref(), keystore).await
}

/// An operator command's chain context: the resolved coordinates, the
/// unlocked operator signer, and a provider that signs as it.
#[derive(Debug)]
pub struct OperatorSession<P> {
    /// Coordinates resolved from flags, the config file and defaults.
    pub resolved: Resolved,
    /// The operator's keystore signer.
    pub signer: PrivateKeySigner,
    /// The operator's address (`signer.address()`).
    pub operator: Address,
    /// Wallet-filled provider for `resolved.rpc_url`, signing as `signer`.
    pub provider: P,
}

impl<P: Provider + Clone> OperatorSession<P> {
    /// The `OperatorRegistry` contract at
    /// `resolved.operator_registry_address`, over this session's provider.
    pub const fn operator_registry(&self) -> OperatorRegistry::OperatorRegistryInstance<&P> {
        OperatorRegistry::new(self.resolved.operator_registry_address, &self.provider)
    }
}

/// Set up an operator command (`register`, `declare`, `deposit fund`,
/// `deposit withdraw`, `deregister`, `update-multiaddrs`, `update-region`):
/// load the config (`--config`, else `global_config`, else the default path)
/// with [`load_config`], resolve the chain coordinates, run `prepare`, then
/// unlock the operator keystore and build its provider.
///
/// `prepare` holds the command's local checks, so a bad argument fails before
/// the keystore password prompt. Its value comes back beside the session.
pub(crate) async fn operator_session<T>(
    chain: &cli::ChainArgs,
    global_config: Option<&Path>,
    prepare: impl FnOnce(&LoadedConfig) -> anyhow::Result<T>,
) -> anyhow::Result<(OperatorSession<impl Provider + Clone>, T)> {
    let config_path = chain.common.config.as_deref().or(global_config);
    let loaded = load_config(config_path)?;
    let resolved = resolve(chain, &loaded.file)?;
    let prepared = prepare(&loaded)?;
    let signer = load_operator_signer(&chain.common, &resolved.keystore).await?;
    let operator = signer.address();
    let provider =
        decdn_client::provider::build_provider(&resolved.rpc_url, resolved.chain_id, &signer)?;
    let session = OperatorSession {
        resolved,
        signer,
        operator,
        provider,
    };
    Ok((session, prepared))
}

/// CLI-boundary wrapper over [`decdn_incentive::eth_identity::standard_sources`],
/// the shared keystore password source list. Precedence, presence semantics,
/// and `usage` are documented there; the `decdn-node` daemon reaches the same
/// builder directly.
///
/// The delta this wrapper adds is tilde expansion, so callers passing the raw
/// clap value (`key-gen`, the operator commands) need not do it themselves.
/// `fetch` and `pool` expand at their own `resolve_chain`, and `expand_tilde`
/// leaves an already-expanded path alone, so the second pass costs them
/// nothing. Expansion rewrites a leading `~` and nothing else: a relative path
/// stays relative and resolves against the working directory when read.
pub(crate) fn password_sources(
    password_file: Option<&Path>,
    usage: PasswordUse,
) -> Vec<PasswordSource> {
    eth_identity::standard_sources(password_file.map(expand_tilde), usage)
}

/// Resolve the keystore password and print any source warnings to stderr. The
/// shared CLI entry point to [`eth_identity::read_password`]: `decdn-incentive`
/// denies `print_stderr`, so it returns the warnings for a caller to surface,
/// and the CLI is where a mistyped `--keystore-password-file` is typed.
///
/// Returns the full [`ResolvedPassword`] so a caller that must inspect the
/// winning source — `key-gen`'s empty-password guard — still can; callers that
/// only need the secret take [`ResolvedPassword::into_secret`].
pub(crate) fn read_keystore_password(
    sources: &[PasswordSource],
    prompt_label: &str,
) -> anyhow::Result<ResolvedPassword> {
    let resolved = eth_identity::read_password(sources, prompt_label)?;
    for warning in resolved.warnings() {
        eprintln!("warning: {warning}");
    }
    Ok(resolved)
}

/// Load an Ethereum keystore signer, sourcing the password per
/// `password_sources`. The scrypt KDF is offloaded to `spawn_blocking` so it
/// doesn't stall the async executor.
///
/// `password_file` is the raw `--keystore-password-file` value; expansion is
/// `password_sources`' job. Most callers arrive through
/// [`load_operator_signer`], which pulls that path off the shared
/// [`cli::CommonChainArgs`].
pub async fn load_signer_with_password_file(
    password_file: Option<&Path>,
    keystore: &Path,
) -> anyhow::Result<PrivateKeySigner> {
    let password = read_keystore_password(
        &password_sources(password_file, PasswordUse::Unlock),
        "eth keystore password",
    )?
    .into_secret();
    let keystore = keystore.to_path_buf();
    let display = keystore.display().to_string();
    tokio::task::spawn_blocking(move || eth_identity::load_signer(&keystore, &password))
        .await
        .context("keystore decryption task panicked")?
        .with_context(|| format!("failed to load keystore at {display}"))
}

/// Publisher-command coordinates resolved from flags > config > defaults.
/// The two contract addresses are optional here; each subcommand requires
/// only the one it targets and errors with a specific message if it is unset.
#[derive(Debug)]
pub struct ResolvedPublish {
    /// JSON-RPC endpoint the command talks to.
    pub rpc_url: String,
    /// EVM chain id, checked against what the endpoint reports.
    pub chain_id: u64,
    /// `PublisherRegistry` address. `None` when neither
    /// `--publisher-registry-address` nor `blockchain.publisher_registry_address`
    /// is set; a subcommand that needs it then errors naming the missing key.
    pub publisher_registry_address: Option<Address>,
    /// `OriginAssignment` address, optional on the same terms.
    pub origin_assignment_address: Option<Address>,
    /// Path to the operator's Ethereum keystore file.
    pub keystore: PathBuf,
    /// Node data directory; the keystore and node key default to paths
    /// under it.
    pub data_dir: PathBuf,
}

/// Resolve publisher-command coordinates. Pure so precedence is unit-testable.
pub fn resolve_publish(
    args: &cli::PublishChainArgs,
    file: &FileConfig,
) -> anyhow::Result<ResolvedPublish> {
    let bc = file.blockchain.as_ref();
    // Shared with `resolve` so the rpc_url/chain_id/data_dir/keystore
    // precedence is one rule for the `node` and `publish` commands. Only the
    // two contract addresses are publish-specific.
    let (rpc_url, chain_id, data_dir, keystore) = resolve_common(&args.common, file)?;
    let publisher_registry_address = args
        .publisher_registry_address
        .clone()
        .or_else(|| bc.and_then(|b| b.publisher_registry_address.clone()))
        .map(|raw| parse_nonzero_address(&raw, "publisher_registry_address"))
        .transpose()?;
    let origin_assignment_address = args
        .origin_assignment_address
        .clone()
        .or_else(|| bc.and_then(|b| b.origin_assignment_address.clone()))
        .map(|raw| parse_nonzero_address(&raw, "origin_assignment_address"))
        .transpose()?;
    Ok(ResolvedPublish {
        rpc_url,
        chain_id,
        publisher_registry_address,
        origin_assignment_address,
        keystore,
        data_dir,
    })
}

/// The shared transaction submitter, re-exported so the on-chain `node`
/// subcommands keep their `chain_ctx::send(..)` call shape. It lives in
/// `decdn-incentive` so every on-chain write in that crate shares it (#1355). See
/// [`decdn_incentive::tx::send`] for the `landed` contract, which callers must
/// read carefully: an `Err` does **not** imply nothing landed.
pub(crate) use decdn_incentive::tx::send;

/// Head block timestamp: the clock a contract compares `block.timestamp`
/// against. A pre-check that reads it, rather than the local clock, agrees
/// with the contract even when this machine's clock drifts.
///
/// # Errors
///
/// Errors when the latest block cannot be read.
pub(crate) async fn head_timestamp<P: Provider>(provider: &P) -> anyhow::Result<u64> {
    let block = provider
        .get_block(alloy::eips::BlockId::latest())
        .await
        .context("failed to read the latest block")?
        .ok_or_else(|| anyhow::anyhow!("no latest block"))?;
    Ok(block.header.timestamp)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests;
