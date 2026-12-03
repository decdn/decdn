//! The operator's seat in the registry (ADR 042): the TOKEN deposit, the
//! per-epoch capacity burn it pays, and whether the operator participates.
//!
//! `decdn node status`, `decdn dashboard` and `decdn doctor` show the seat,
//! and `decdn node deposit rejoin` checks it before it sends. The burn per
//! epoch is `effectiveMbps × currentRate` TOKEN, and the deposit lasts
//! `projectedDeposit / burn` more epochs. An epoch is seven days, so the `7d`
//! USDC earnings figure beside the seat spans one epoch: the two together say
//! whether the seat pays.

use std::path::Path;
use std::time::Duration;

use alloy::eips::BlockId;
use alloy::primitives::{Address, U256};
use alloy::providers::Provider;
use anyhow::Context;
use decdn_common::config::FileConfig;
use decdn_incentive::operator_registry::OperatorRegistry;
use serde::Serialize;

use crate::commands::chain_ctx;
use crate::commands::deposit::TOKEN_DECIMALS;

/// A deposit that lasts fewer epochs than this is low.
pub(crate) const LOW_DEPOSIT_EPOCHS: u64 = 4;

/// Where an operator stands in the registry this epoch.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Participation {
    /// The operator holds no registered node.
    Unregistered,
    /// The operator participates in the current epoch.
    Participating,
    /// The operator's run starts at the next epoch.
    Joining,
    /// The operator is registered and holds no run: its deposit fell short of
    /// an epoch's burn, or never covered one.
    Lapsed,
}

impl Participation {
    /// The `key=value` label.
    pub(crate) const fn label(self) -> &'static str {
        match self {
            Self::Unregistered => "unregistered",
            Self::Participating => "participating",
            Self::Joining => "joining",
            Self::Lapsed => "lapsed",
        }
    }
}

/// The registry's view of one operator's seat.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Seat {
    /// The operator.
    pub(crate) operator: Address,
    /// `isRegistered`: the operator holds a registered node.
    pub(crate) registered: bool,
    /// `isActive`: the operator participates in the current epoch.
    pub(crate) participating: bool,
    /// `participatingSince`: the first epoch of the current run, `0` with no
    /// run. A run that starts at the next epoch already counts.
    pub(crate) participating_since: u64,
    /// `projectedDeposit`: the deposit after the charges due through the
    /// current epoch, in base units.
    pub(crate) deposit: U256,
    /// `currentRate`: the burn per Mbps for the current epoch, in base units.
    pub(crate) rate: U256,
    /// `effectiveMbps`: the capacity the operator pays for each epoch.
    pub(crate) effective_mbps: U256,
    /// `declaredMbps`: the capacity the operator declared.
    pub(crate) declared_mbps: U256,
    /// The floor of the current run (`floorMbps`), or the floor a join takes
    /// (`minDeclaredMbps`) with no run.
    pub(crate) floor_mbps: U256,
}

impl Seat {
    /// Where the operator stands this epoch.
    pub(crate) const fn participation(&self) -> Participation {
        if !self.registered {
            Participation::Unregistered
        } else if self.participating {
            Participation::Participating
        } else if self.participating_since != 0 {
            Participation::Joining
        } else {
            Participation::Lapsed
        }
    }

    /// The burn of one epoch at the current rate, `effectiveMbps ×
    /// currentRate`, in base units. Saturates: no real rate reaches it.
    pub(crate) const fn burn_per_epoch(&self) -> U256 {
        self.effective_mbps.saturating_mul(self.rate)
    }

    /// Whole epochs the deposit pays for at the current rate, or `None` when
    /// an epoch burns nothing.
    pub(crate) fn epochs_left(&self) -> Option<u64> {
        let burn = self.burn_per_epoch();
        (!burn.is_zero()).then(|| (self.deposit / burn).saturating_to())
    }

    /// Whether the deposit pays for one epoch at the rate the registry stores
    /// for the current epoch. An estimate: a join checks the deposit against
    /// the live rate (`k × totalSupply`), which moves with the TOKEN supply
    /// inside an epoch.
    pub(crate) fn covers_one_epoch(&self) -> bool {
        self.deposit >= self.burn_per_epoch()
    }

    /// A seat that runs, or joins, on a deposit of fewer than
    /// [`LOW_DEPOSIT_EPOCHS`] epochs.
    pub(crate) fn low_deposit(&self) -> bool {
        matches!(
            self.participation(),
            Participation::Participating | Participation::Joining
        ) && self
            .epochs_left()
            .is_some_and(|left| left < LOW_DEPOSIT_EPOCHS)
    }

    /// The serializable view `--json` and the dashboard carry.
    pub(crate) fn view(&self) -> SeatView {
        let participation = self.participation();
        SeatView {
            operator: format!("{:#x}", self.operator),
            registered: self.registered,
            participation,
            participating: self.participating,
            lapsed: participation == Participation::Lapsed,
            participating_since: (self.participating_since != 0)
                .then_some(self.participating_since),
            deposit_base: self.deposit.to_string(),
            rate_base: self.rate.to_string(),
            burn_per_epoch_base: self.burn_per_epoch().to_string(),
            epochs_left: self.epochs_left(),
            low_deposit: self.low_deposit(),
            effective_mbps: self.effective_mbps.saturating_to(),
            declared_mbps: self.declared_mbps.saturating_to(),
            floor_mbps: self.floor_mbps.saturating_to(),
        }
    }
}

/// A [`Seat`] as JSON. TOKEN amounts are base-unit decimal strings, since
/// 1e18-scaled values overflow a JSON number; capacities are Mbps, which the
/// registry stores as `uint32`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "flat flags a script or the page reads without decoding `participation`"
)]
pub(crate) struct SeatView {
    /// The operator, `0x`-prefixed lowercase hex.
    pub(crate) operator: String,
    /// The operator holds a registered node.
    pub(crate) registered: bool,
    /// Where the operator stands this epoch.
    pub(crate) participation: Participation,
    /// The operator participates in the current epoch.
    pub(crate) participating: bool,
    /// The operator is registered and holds no run.
    pub(crate) lapsed: bool,
    /// The first epoch of the current run; `None` with no run.
    pub(crate) participating_since: Option<u64>,
    /// The projected deposit, in base units.
    pub(crate) deposit_base: String,
    /// The burn per Mbps for the current epoch, in base units.
    pub(crate) rate_base: String,
    /// The burn of one epoch at the current rate, in base units.
    pub(crate) burn_per_epoch_base: String,
    /// Whole epochs the deposit pays for; `None` when an epoch burns nothing.
    pub(crate) epochs_left: Option<u64>,
    /// The seat runs on fewer than [`LOW_DEPOSIT_EPOCHS`] epochs of deposit.
    pub(crate) low_deposit: bool,
    /// The capacity the operator pays for each epoch (Mbps).
    pub(crate) effective_mbps: u64,
    /// The capacity the operator declared (Mbps).
    pub(crate) declared_mbps: u64,
    /// The floor of the current run, or the one a join takes (Mbps).
    pub(crate) floor_mbps: u64,
}

/// Read `operator`'s [`Seat`] from `registry`. Every read pins the head
/// block read first, so the fields agree with each other.
///
/// # Errors
///
/// The head read or any registry read fails.
pub(crate) async fn read<P: Provider>(
    registry: &OperatorRegistry::OperatorRegistryInstance<P>,
    operator: Address,
) -> anyhow::Result<Seat> {
    let at = *registry.address();
    let head = registry
        .provider()
        .get_block_number()
        .await
        .context("failed to read the head block number")?;
    let block = BlockId::number(head);
    let registered = registry.isRegistered(operator).block(block);
    let participating = registry.isActive(operator).block(block);
    let since = registry.participatingSince(operator).block(block);
    let deposit = registry.projectedDeposit(operator).block(block);
    let rate = registry.currentRate().block(block);
    let effective = registry.effectiveMbps(operator).block(block);
    let declared = registry.declaredMbps(operator).block(block);
    let (registered, participating, since, deposit, rate, effective, declared) = tokio::try_join!(
        registered.call(),
        participating.call(),
        since.call(),
        deposit.call(),
        rate.call(),
        effective.call(),
        declared.call(),
    )
    .with_context(|| {
        format!("failed to read the operator's seat from the registry at {at}, block {head}")
    })?;
    let floor = if since == 0 {
        registry.minDeclaredMbps().block(block).call().await
    } else {
        registry.floorMbps(operator).block(block).call().await
    }
    .with_context(|| format!("failed to read the floor from the registry at {at}, block {head}"))?;
    Ok(Seat {
        operator,
        registered,
        participating,
        participating_since: since,
        deposit,
        rate,
        effective_mbps: effective,
        declared_mbps: declared,
        floor_mbps: floor,
    })
}

/// The environment variable that sets `blockchain.rpc_url` for the node.
pub(crate) const RPC_URL_ENV: &str = "DECDN_RPC_URL";

/// The environment variable that sets `blockchain.operator_registry_address`
/// for the node.
pub(crate) const OPERATOR_REGISTRY_ENV: &str = "DECDN_OPERATOR_REGISTRY_ADDRESS";

/// The governance chain a read-only seat read goes to:
/// `blockchain.rpc_url` and `blockchain.operator_registry_address` from the
/// config file, else from the [`RPC_URL_ENV`] and [`OPERATOR_REGISTRY_ENV`]
/// variables that configure the node.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ChainTarget {
    /// The governance chain's JSON-RPC endpoint.
    pub(crate) rpc_url: String,
    /// The operator registry.
    pub(crate) registry: Address,
}

impl ChainTarget {
    /// The target `file` names, with the process environment filling a value
    /// the file leaves unset.
    ///
    /// # Errors
    ///
    /// See [`Self::from_sources`].
    pub(crate) fn from_config(file: &FileConfig) -> anyhow::Result<Self> {
        Self::from_sources(file, |key| std::env::var(key).ok())
    }

    /// The target `file` names. `env` looks up [`RPC_URL_ENV`] and
    /// [`OPERATOR_REGISTRY_ENV`] for a value the file leaves unset; the file
    /// wins where it sets one, and an empty variable counts as unset.
    ///
    /// # Errors
    ///
    /// Neither the file nor the environment sets the RPC endpoint or the
    /// registry, or the registry is not an address.
    pub(crate) fn from_sources(
        file: &FileConfig,
        env: impl Fn(&str) -> Option<String>,
    ) -> anyhow::Result<Self> {
        let blockchain = file.blockchain.as_ref();
        let env = |key: &str| env(key).filter(|v| !v.trim().is_empty());
        let rpc_url = blockchain
            .and_then(|b| b.rpc_url.clone())
            .or_else(|| env(RPC_URL_ENV))
            .with_context(|| {
                format!("neither the config's blockchain.rpc_url nor {RPC_URL_ENV} is set")
            })?;
        let raw = blockchain
            .and_then(|b| b.operator_registry_address.clone())
            .or_else(|| env(OPERATOR_REGISTRY_ENV))
            .with_context(|| {
                format!(
                    "neither the config's blockchain.operator_registry_address nor \
                     {OPERATOR_REGISTRY_ENV} is set"
                )
            })?;
        let registry = chain_ctx::parse_nonzero_address(&raw, "operator_registry_address")?;
        Ok(Self { rpc_url, registry })
    }

    /// Read `operator`'s seat, within `timeout`.
    ///
    /// # Errors
    ///
    /// The endpoint does not parse, a read fails, or the reads take longer
    /// than `timeout`.
    pub(crate) async fn read(&self, operator: Address, timeout: Duration) -> anyhow::Result<Seat> {
        let provider = decdn_client::provider::build_read_provider(&self.rpc_url)?;
        let registry = OperatorRegistry::new(self.registry, &provider);
        tokio::time::timeout(timeout, read(&registry, operator))
            .await
            .map_err(|_| {
                anyhow::anyhow!(
                    "the registry at {} gave no answer within {} ms",
                    self.registry,
                    timeout.as_millis()
                )
            })?
    }
}

/// Read the seat of the operator a running node reports, on the chain the
/// config file at `config_path` names ([`ChainTarget::from_config`]), within
/// `timeout`. `operator` is the
/// node's `operator_address`, `None` when it reports none. The error is one
/// line, ready for a `reason=` token or a page.
pub(crate) async fn read_reported(
    config_path: Option<&Path>,
    operator: Option<&str>,
    timeout: Duration,
) -> Result<Seat, String> {
    let operator = operator.ok_or_else(|| "the node reports no operator address".to_owned())?;
    let read = async {
        let operator = chain_ctx::parse_nonzero_address(operator, "operator_address")?;
        let loaded = chain_ctx::load_config(config_path)?;
        ChainTarget::from_config(&loaded.file)?
            .read(operator, timeout)
            .await
    };
    read.await.map_err(|e| one_line(&e))
}

/// `err` with its causes, on one line, with any RPC credentials stripped
/// ([`decdn_common::redact::sanitize_err_chain`]).
pub(crate) fn one_line(err: &anyhow::Error) -> String {
    decdn_common::redact::sanitize_err_chain(err)
        .lines()
        .collect::<Vec<_>>()
        .join(" ")
}

/// `amount` base units as whole TOKEN, with the fraction's trailing zeros
/// cut: `2600.5`, `0.000000000000000001`, `0`.
pub(crate) fn format_token(amount: U256) -> String {
    let unit = U256::from(10u64).pow(U256::from(TOKEN_DECIMALS));
    let whole = amount / unit;
    let frac = amount % unit;
    if frac.is_zero() {
        return whole.to_string();
    }
    let digits = format!("{frac:0>TOKEN_DECIMALS$}");
    format!("{whole}.{}", digits.trim_end_matches('0'))
}

/// What a command has to say about the seat: the seat, or why there is none.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub(crate) enum SeatRead {
    /// The registry answered.
    Ok(SeatView),
    /// It did not, or the command could not ask it; the reason says which.
    Unavailable {
        /// The first line of the cause.
        reason: String,
    },
}

/// The `seat=` line of `decdn node status`, as `key=value` tokens. TOKEN
/// amounts are whole TOKEN: `deposit_token`, `burn_per_epoch_token`, and
/// `rate_token_per_mbps`.
pub(crate) fn seat_line(seat: &Result<Seat, String>) -> String {
    let s = match seat {
        Ok(s) => s,
        Err(reason) if reason.is_empty() => return "seat=unavailable".to_owned(),
        Err(reason) => return format!("seat=unavailable reason={reason:?}"),
    };
    let since = match s.participating_since {
        0 => "none".to_owned(),
        epoch => epoch.to_string(),
    };
    let left = s
        .epochs_left()
        .map_or_else(|| "unbounded".to_owned(), |n| n.to_string());
    let mut line = format!(
        "seat={} since_epoch={since} deposit_token={} epochs_left={left} \
         burn_per_epoch_token={} rate_token_per_mbps={} effective_mbps={} declared_mbps={} \
         floor_mbps={}",
        s.participation().label(),
        format_token(s.deposit),
        format_token(s.burn_per_epoch()),
        format_token(s.rate),
        s.effective_mbps,
        s.declared_mbps,
        s.floor_mbps,
    );
    if s.low_deposit() {
        line.push_str(" low_deposit=true");
    }
    line
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]
mod tests;
