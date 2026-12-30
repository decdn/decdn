//! The operator's seat in the registry (ADR 042): the TOKEN deposit, the
//! per-epoch capacity burn it pays, and whether the operator participates.
//!
//! `decdn node status`, `decdn dashboard` and `decdn doctor` show the seat,
//! and `decdn node deposit rejoin` checks it before it sends. The burn per
//! epoch is `effectiveMbps × currentRate` TOKEN, and the deposit lasts
//! `projectedDeposit / burn` more epochs. An epoch is seven days, so the `7d`
//! USDC earnings figure beside the seat spans one epoch: the two together say
//! whether the seat pays.
//!
//! Participation is optional for an origin. The seat therefore carries two
//! more facts beside the registry reads: the namespaces the node config gives
//! an origin backend for (backed), and the namespaces whose
//! `OriginAssignment` set holds the operator (seated). A registered operator
//! with no run that is backed or seated somewhere is an origin, not a lapsed
//! operator.
//!
//! The two contracts are read apart: when only the seated namespaces cannot be
//! read, the seat still carries every registry fact and says why the
//! namespaces are missing ([`SeatsUnread`]).

use std::collections::BTreeSet;
use std::path::Path;
use std::time::Duration;

use alloy::eips::BlockId;
use alloy::primitives::{Address, U256};
use alloy::providers::Provider;
use anyhow::Context;
use decdn_common::config::types::OriginConfig;
use decdn_common::config::{FileConfig, ResolvedConfig};
use decdn_incentive::operator_registry::OperatorRegistry;
use decdn_incentive::origin_assignment::{ASSIGNED_ORIGINS_PAGE, OriginAssignment};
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
    /// The operator is registered, holds no run, and is an origin: backed or
    /// seated in at least one namespace. Participation is optional for an
    /// origin, so this state needs no deposit.
    Origin,
    /// The operator is registered, holds no run, and is no origin: its
    /// deposit fell short of an epoch's burn, or never covered one.
    Lapsed,
    /// The operator is registered and holds no run, the config backs no
    /// namespace, and the namespaces that seat it could not be read: it is
    /// lapsed, or an origin that needs no run.
    NoRun,
}

impl Participation {
    /// The `key=value` label.
    pub(crate) const fn label(self) -> &'static str {
        match self {
            Self::Unregistered => "unregistered",
            Self::Participating => "participating",
            Self::Joining => "joining",
            Self::Origin => "origin",
            Self::Lapsed => "lapsed",
            Self::NoRun => "no_run",
        }
    }
}

/// A contract that has no `function`, which this CLI calls: the two are from
/// different versions. It sits in an error's context, so a caller finds it
/// with `downcast_ref` and gives advice that a retry cannot replace.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct VersionMismatch {
    /// The contract that was called.
    pub(crate) contract: Address,
    /// The function it does not have.
    pub(crate) function: &'static str,
}

impl std::fmt::Display for VersionMismatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "the contract at {} and this CLI are from different versions: the contract has no \
             `{}`",
            self.contract, self.function
        )
    }
}

/// Whether `err` says that the called contract does not have the function: the
/// call reverted with no reason, or returned no data. An RPC or network fault
/// is neither, and nor is a revert that carries a reason.
fn lacks_function(err: &alloy::contract::Error) -> bool {
    match err {
        alloy::contract::Error::ZeroData(..) => true,
        alloy::contract::Error::TransportError(e) => e.as_error_resp().is_some_and(|resp| {
            (resp.code == 3 || resp.message.to_ascii_lowercase().contains("revert"))
                && resp.as_revert_data().map_or_else(
                    || !resp.message.contains("reverted:"),
                    |data| data.is_empty(),
                )
        }),
        _ => false,
    }
}

/// The error of a read of `function` from `contract`, called with `args`: a
/// [`VersionMismatch`] when the contract does not have the function.
fn read_fault(
    err: alloy::contract::Error,
    contract: Address,
    function: &'static str,
    args: &str,
) -> anyhow::Error {
    let lacking = lacks_function(&err);
    let err = anyhow::Error::new(err);
    if lacking {
        err.context(VersionMismatch { contract, function })
    } else {
        err.context(format!("failed to read {function}{args} from {contract}"))
    }
}

/// Why the namespaces that seat an operator are missing from its [`Seat`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SeatsUnread {
    /// The cause, on one line, with any RPC credentials stripped.
    pub(crate) reason: String,
    /// The `OriginAssignment` contract and this CLI are from different
    /// versions, so a retry reads nothing either.
    pub(crate) version_mismatch: bool,
}

impl SeatsUnread {
    /// `err` as the reason of an unread seat list.
    fn new(err: &anyhow::Error) -> Self {
        Self {
            reason: one_line(err),
            version_mismatch: err.downcast_ref::<VersionMismatch>().is_some(),
        }
    }
}

/// The namespaces an operator is an origin for, from two independent
/// sources. Both lists are ascending, with no repeats and no `0`. They name
/// the same namespaces on a well-configured origin.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct OriginNamespaces {
    /// The namespaces the node config gives an origin backend for.
    pub(crate) backed: Vec<u64>,
    /// The namespaces whose `OriginAssignment.getOrigins` set holds the
    /// operator, or why they could not be read.
    pub(crate) seated: Result<Vec<u64>, SeatsUnread>,
}

impl Default for OriginNamespaces {
    /// Backed and seated in no namespace.
    fn default() -> Self {
        Self {
            backed: Vec::new(),
            seated: Ok(Vec::new()),
        }
    }
}

impl OriginNamespaces {
    /// The operator is known to be backed or seated in at least one
    /// namespace.
    pub(crate) fn is_origin(&self) -> bool {
        !self.backed.is_empty() || self.seated.as_ref().is_ok_and(|seated| !seated.is_empty())
    }

    /// Backed namespaces that do not seat the operator: the node holds a
    /// backend there that no peer accepts attestations from. Empty while the
    /// seats are unread.
    pub(crate) fn unseated(&self) -> Vec<u64> {
        self.seated
            .as_ref()
            .map_or_else(|_| Vec::new(), |seated| difference(&self.backed, seated))
    }

    /// Seated namespaces with no backend: peers route there to an origin that
    /// cannot serve. Empty while the seats are unread.
    pub(crate) fn unbacked(&self) -> Vec<u64> {
        self.seated
            .as_ref()
            .map_or_else(|_| Vec::new(), |seated| difference(seated, &self.backed))
    }

    /// The seated namespaces as [`format_namespaces`] gives them, or
    /// `unread`.
    pub(crate) fn format_seated(&self) -> String {
        self.seated
            .as_ref()
            .map_or_else(|_| "unread".to_owned(), |seated| format_namespaces(seated))
    }
}

/// The ids in `a` and not in `b`, in `a`'s order.
fn difference(a: &[u64], b: &[u64]) -> Vec<u64> {
    a.iter().copied().filter(|ns| !b.contains(ns)).collect()
}

/// `namespaces` as `1,3,7`, or `none` when empty.
pub(crate) fn format_namespaces(namespaces: &[u64]) -> String {
    if namespaces.is_empty() {
        return "none".to_owned();
    }
    namespaces
        .iter()
        .map(u64::to_string)
        .collect::<Vec<_>>()
        .join(",")
}

/// The namespaces `file` gives an origin backend for: every `namespaces`
/// entry of `[cache.origin]` and `[[cache.origins]]`, ascending.
pub(crate) fn backed_in_file(file: &FileConfig) -> Vec<u64> {
    let Some(cache) = file.cache.as_ref() else {
        return Vec::new();
    };
    let namespaces = cache
        .origin
        .iter()
        .chain(cache.origins.iter().flatten())
        .flat_map(|origin| match origin {
            OriginConfig::Http { namespaces, .. } | OriginConfig::Fs { namespaces, .. } => {
                namespaces.as_slice()
            }
            OriginConfig::S3(s3) => s3.namespaces.as_slice(),
        });
    ascending(namespaces.copied())
}

/// The namespaces the resolved config gives an origin backend for,
/// ascending.
pub(crate) fn backed_in_resolved(cfg: &ResolvedConfig) -> Vec<u64> {
    // The resolver reads each id from a `u64`, so none saturates.
    ascending(
        cfg.cache
            .origins
            .iter()
            .flat_map(|origin| origin.namespaces.iter())
            .map(U256::saturating_to::<u64>),
    )
}

/// `ids` ascending, with repeats and `0` removed.
fn ascending(ids: impl Iterator<Item = u64>) -> Vec<u64> {
    ids.filter(|ns| *ns != 0)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

/// The registry's view of one operator's seat, with the origin facts that
/// decide what a missing run means.
#[derive(Clone, Debug, PartialEq, Eq)]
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
    /// The namespaces the operator is an origin for.
    pub(crate) origin: OriginNamespaces,
}

impl Seat {
    /// Where the operator stands this epoch.
    pub(crate) fn participation(&self) -> Participation {
        if !self.registered {
            Participation::Unregistered
        } else if self.participating {
            Participation::Participating
        } else if self.participating_since != 0 {
            Participation::Joining
        } else if self.origin.is_origin() {
            Participation::Origin
        } else if self.origin.seated.is_err() {
            Participation::NoRun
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

    /// The deposit pays for at least one epoch at the current rate: what
    /// `rejoin` and a join take.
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
            origin: self.origin.is_origin(),
            backed_namespaces: self.origin.backed.clone(),
            seated_namespaces: self.origin.seated.clone().ok(),
            seats_unread_reason: self.origin.seated.clone().err().map(|unread| unread.reason),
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
    /// The operator is registered, holds no run, and is no origin. `false`
    /// while `participation` is `no_run`.
    pub(crate) lapsed: bool,
    /// The operator is known to be backed or seated in at least one namespace,
    /// whether or not it also participates.
    pub(crate) origin: bool,
    /// The namespaces the node config gives an origin backend for, ascending.
    pub(crate) backed_namespaces: Vec<u64>,
    /// The namespaces that seat the operator on-chain, ascending; `None` when
    /// they could not be read.
    pub(crate) seated_namespaces: Option<Vec<u64>>,
    /// Why `seated_namespaces` is missing.
    pub(crate) seats_unread_reason: Option<String>,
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

/// Read `operator`'s [`Seat`] from `registry`, with no origin facts:
/// [`ChainTarget::read`] adds them.
///
/// # Errors
///
/// Any registry read fails.
pub(crate) async fn read<P: Provider>(
    registry: &OperatorRegistry::OperatorRegistryInstance<P>,
    operator: Address,
) -> anyhow::Result<Seat> {
    let at = *registry.address();
    let (registered, participating, since, deposit, rate, effective, declared) = tokio::try_join!(
        async { registry.isRegistered(operator).call().await },
        async { registry.isActive(operator).call().await },
        async { registry.participatingSince(operator).call().await },
        async { registry.projectedDeposit(operator).call().await },
        async { registry.currentRate().call().await },
        async { registry.effectiveMbps(operator).call().await },
        async { registry.declaredMbps(operator).call().await },
    )
    .with_context(|| format!("failed to read the operator's seat from the registry at {at}"))?;
    let floor = if since == 0 {
        registry.minDeclaredMbps().call().await
    } else {
        registry.floorMbps(operator).call().await
    }
    .with_context(|| format!("failed to read the floor from the registry at {at}"))?;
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
        origin: OriginNamespaces::default(),
    })
}

/// The namespaces whose `OriginAssignment` set holds `operator`, ascending.
/// Every page reads at one block, since a seat change reorders the namespace
/// list.
///
/// # Errors
///
/// Any read fails, a page ends the list below the count, or a page does not
/// answer one origin list for each namespace. A contract that does not have
/// one of the two reads fails with a [`VersionMismatch`] in the error's
/// context.
pub(crate) async fn read_seated<P: Provider>(
    assignment: &OriginAssignment::OriginAssignmentInstance<P>,
    operator: Address,
) -> anyhow::Result<Vec<u64>> {
    let at = *assignment.address();
    let block = BlockId::number(
        assignment
            .provider()
            .get_block_number()
            .await
            .context("failed to read the block number for the origin seat read")?,
    );
    let count = assignment
        .assignedNamespaceCount()
        .block(block)
        .call()
        .await
        .map_err(|e| read_fault(e, at, "assignedNamespaceCount", ""))?;
    let count: u64 = count.saturating_to();
    let mut seated = Vec::new();
    let mut offset = 0u64;
    while offset < count {
        let page = assignment
            .assignedOrigins(U256::from(offset), U256::from(ASSIGNED_ORIGINS_PAGE))
            .block(block)
            .call()
            .await
            .map_err(|e| read_fault(e, at, "assignedOrigins", &format!("(offset={offset})")))?;
        let len = page.namespaceIds.len();
        anyhow::ensure!(
            page.origins.len() == len,
            "assignedOrigins(offset={offset}) at {at} returned {len} namespaces with {} origin \
             lists",
            page.origins.len()
        );
        anyhow::ensure!(
            len != 0,
            "assignedOrigins(offset={offset}) at {at} ended below the count {count}"
        );
        offset = offset.saturating_add(len as u64);
        for (namespace, origins) in page.namespaceIds.iter().zip(&page.origins) {
            if origins.contains(&operator) {
                // `createNamespace` mints `uint64` ids.
                seated.push(namespace.saturating_to::<u64>());
            }
        }
    }
    Ok(ascending(seated.into_iter()))
}

/// What a read-only seat read needs: the governance chain the config names
/// (`blockchain.rpc_url`, `blockchain.operator_registry_address` and the
/// optional `blockchain.origin_assignment_address`) and the namespaces the
/// config gives an origin backend for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ChainTarget {
    /// The governance chain's JSON-RPC endpoint.
    pub(crate) rpc_url: String,
    /// The operator registry.
    pub(crate) registry: Address,
    /// The origin assignment contract; with none, the operator holds no seat
    /// the node can see.
    pub(crate) origin_assignment: Option<Address>,
    /// The namespaces the node config gives an origin backend for, ascending.
    pub(crate) backed: Vec<u64>,
}

impl ChainTarget {
    /// The target `file` names.
    ///
    /// # Errors
    ///
    /// The file sets no RPC endpoint or no registry, or the registry or the
    /// origin assignment contract is not an address.
    pub(crate) fn from_config(file: &FileConfig) -> anyhow::Result<Self> {
        let blockchain = file.blockchain.as_ref();
        let rpc_url = blockchain
            .and_then(|b| b.rpc_url.clone())
            .context("the config sets no blockchain.rpc_url")?;
        let raw = blockchain
            .and_then(|b| b.operator_registry_address.as_deref())
            .context("the config sets no blockchain.operator_registry_address")?;
        let registry = chain_ctx::parse_nonzero_address(raw, "operator_registry_address")?;
        let origin_assignment = blockchain
            .and_then(|b| b.origin_assignment_address.as_deref())
            .map(|raw| chain_ctx::parse_nonzero_address(raw, "origin_assignment_address"))
            .transpose()?;
        Ok(Self {
            rpc_url,
            registry,
            origin_assignment,
            backed: backed_in_file(file),
        })
    }

    /// Read `operator`'s seat and the namespaces that seat it, within
    /// `timeout`. The namespaces fail apart: the seat then carries the
    /// registry facts and a [`SeatsUnread`].
    ///
    /// # Errors
    ///
    /// The endpoint does not parse, a registry read fails, or the registry
    /// reads take longer than `timeout`.
    pub(crate) async fn read(&self, operator: Address, timeout: Duration) -> anyhow::Result<Seat> {
        let provider = decdn_client::provider::build_read_provider(&self.rpc_url)?;
        let registry = OperatorRegistry::new(self.registry, &provider);
        let facts = answer_within(
            timeout,
            "registry",
            self.registry,
            read(&registry, operator),
        );
        let seated = async {
            let Some(at) = self.origin_assignment else {
                return Ok(Vec::new());
            };
            let assignment = OriginAssignment::new(at, &provider);
            answer_within(
                timeout,
                "origin assignment contract",
                at,
                read_seated(&assignment, operator),
            )
            .await
            .map_err(|e| SeatsUnread::new(&e))
        };
        // A registry failure ends the read at once; an origin-seat failure is
        // a value beside the registry facts. Boxed: the provider and the
        // joined reads make a large future.
        let (seat, seated) =
            Box::pin(async { tokio::try_join!(facts, async { anyhow::Ok(seated.await) }) }).await?;
        Ok(Seat {
            origin: OriginNamespaces {
                backed: self.backed.clone(),
                seated,
            },
            ..seat
        })
    }
}

/// `read`, or an error that names `contract` at `at` when it takes longer than
/// `timeout`.
async fn answer_within<T>(
    timeout: Duration,
    contract: &str,
    at: Address,
    read: impl Future<Output = anyhow::Result<T>>,
) -> anyhow::Result<T> {
    tokio::time::timeout(timeout, read).await.map_err(|_| {
        anyhow::anyhow!(
            "the {contract} at {at} gave no answer within {} ms",
            timeout.as_millis()
        )
    })?
}

/// Read the seat of the operator a running node reports, on the chain the
/// config file at `config_path` names, within `timeout`. `operator` is the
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
    Ok(Box<SeatView>),
    /// It did not, or the command could not ask it; the reason says which.
    Unavailable {
        /// The first line of the cause.
        reason: String,
    },
}

/// The `seat=` line of `decdn node status`, as `key=value` tokens. TOKEN
/// amounts are whole TOKEN: `deposit_token`, `burn_per_epoch_token`, and
/// `rate_token_per_mbps`. An origin's line ends with `backed_namespaces=` and
/// `seated_namespaces=`. When the seated namespaces could not be read, every
/// line ends with both, `seated_namespaces=unread` and a
/// `seats_unread_reason=`.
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
    let unread = s.origin.seated.as_ref().err();
    if s.origin.is_origin() || unread.is_some() {
        line.push_str(" backed_namespaces=");
        line.push_str(&format_namespaces(&s.origin.backed));
        line.push_str(" seated_namespaces=");
        line.push_str(&s.origin.format_seated());
    }
    if let Some(unread) = unread {
        line = format!("{line} seats_unread_reason={:?}", unread.reason);
    }
    line
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]
mod tests;
