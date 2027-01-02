//! The origins of a namespace, the last sources a fetch asks (ADR 012 §
//! Origin fallback).
//!
//! `OriginAssignment.getOrigins` names the operators seated for a namespace,
//! and the `OperatorRegistry` row of each one names its node. An origin
//! registers with no deposit and need not participate, so participation plays
//! no part here. The origins are opened, verified and paid as any node is.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use alloy::primitives::{Address, U256};
use alloy::providers::Provider;
use decdn_common::redact::{sanitize_err_chain, sanitize_error_sources};
use decdn_incentive::operator_registry::OperatorRegistry;
use decdn_incentive::operator_registry_domain;
use decdn_incentive::origin_assignment::OriginAssignment;
use iroh::RelayUrl;
use tokio::sync::OnceCell;
use tokio::time::Instant;

use crate::discovery::{NodeCandidate, candidate_from};
use crate::provider::{build_read_provider, is_permanent_contract_error};
use crate::session::{ChainConfig, GovernanceChain, ProxyWarmingParams};
use crate::targets::{NoServeTarget, OpenSpec, OverLimit, ResolvedTargets, open_round};

/// How long a namespace's origins are kept: the interval a node reads the
/// registry on.
const ORIGINS_TTL: Duration = Duration::from_mins(5);

/// How many namespaces' origins are kept. A gateway's callers choose the
/// namespace, so the count is bounded.
const ORIGINS_KEPT: usize = 256;

/// The bound on one try of a namespace's origin read.
const READ_TIMEOUT: Duration = Duration::from_secs(10);

/// The wait before the one retry of a failed origin read.
const READ_RETRY: Duration = Duration::from_secs(1);

/// How long a failed read is kept. The fetches that ask together share one
/// failure, and the next one reads again.
const FAILURE_TTL: Duration = Duration::from_secs(5);

/// One namespace's origins or the failed read, once for the fetches that ask
/// together.
type Row = Arc<OnceCell<Result<Arc<[NodeCandidate]>, FailedRead>>>;

/// A read of a namespace's origins that failed.
#[derive(Debug, Clone)]
struct FailedRead {
    /// The cause, free of any URL.
    cause: Arc<str>,
    /// A retry cannot mend it ([`is_permanent_contract_error`]).
    permanent: bool,
    at: Instant,
}

/// The origins read lately, by namespace, shared by every clone of one
/// [`ChainConfig`]. It plays no part in equality.
#[derive(Debug, Clone, Default)]
pub(crate) struct OriginLookup(Arc<Mutex<HashMap<U256, (Instant, Row)>>>);

impl PartialEq for OriginLookup {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

impl Eq for OriginLookup {}

impl OriginLookup {
    /// Keep `origins` as `namespace`'s, as if just read.
    #[cfg(test)]
    pub(crate) async fn keep(
        &self,
        namespace: U256,
        origins: Vec<NodeCandidate>,
    ) -> anyhow::Result<()> {
        let kept = self.get(namespace, || async { Ok(origins) }).await;
        kept.map(drop)
            .map_err(|failed| anyhow::anyhow!("{}", failed.cause))
    }

    /// Keep a failed read as `namespace`'s, as if it just failed.
    #[cfg(test)]
    pub(crate) async fn keep_failure(&self, namespace: U256, permanent: bool) {
        let fault = ReadFault {
            err: anyhow::anyhow!("rpc down"),
            permanent,
        };
        let _ = self.get(namespace, || async { Err(fault) }).await;
    }

    /// `namespace`'s row, a fresh one when the kept one is older than
    /// [`ORIGINS_TTL`], or than [`FAILURE_TTL`] for a failed read.
    fn row(&self, namespace: U256) -> Row {
        let now = Instant::now();
        let fresh = |(since, row): &(Instant, Row)| match row.get() {
            Some(Err(failed)) => now.saturating_duration_since(failed.at) < FAILURE_TTL,
            _ => now.saturating_duration_since(*since) < ORIGINS_TTL,
        };
        let mut rows = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(kept) = rows.get(&namespace)
            && fresh(kept)
        {
            return Arc::clone(&kept.1);
        }
        if rows.len() >= ORIGINS_KEPT {
            rows.retain(|_, kept| fresh(kept));
        }
        if rows.len() >= ORIGINS_KEPT {
            rows.clear();
        }
        let row = Row::default();
        rows.insert(namespace, (now, Arc::clone(&row)));
        row
    }

    /// `namespace`'s origins: the kept ones, or what `read` returns.
    ///
    /// # Errors
    ///
    /// The failure of `read`, or of the read another fetch made just before.
    async fn get<F, Fut>(
        &self,
        namespace: U256,
        read: F,
    ) -> Result<Arc<[NodeCandidate]>, FailedRead>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<Vec<NodeCandidate>, ReadFault>>,
    {
        self.row(namespace)
            .get_or_init(|| async {
                read().await.map(Arc::from).map_err(|fault| FailedRead {
                    cause: sanitize_err_chain(&fault.err).into(),
                    permanent: fault.permanent,
                    at: Instant::now(),
                })
            })
            .await
            .clone()
    }
}

/// What a failed fetch says about its namespace's origins. The fetch's final
/// error carries it as context, so a caller finds it with
/// [`anyhow::Error::downcast_ref`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OriginsNote {
    /// The origins were not asked:
    /// [`GovernanceChain::origin_assignment`](crate::session::GovernanceChain)
    /// is not set.
    NotConfigured,
    /// What the last origin round found: what the origins answered, or why
    /// they were not asked.
    Round(String),
}

impl std::fmt::Display for OriginsNote {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::NotConfigured => {
                "the namespace's origins were not tried: no OriginAssignment address is set"
            }
            Self::Round(said) => said,
        })
    }
}

/// Whether a fetch of `namespace_id` may ask origins at all: it names a
/// namespace, since namespace 0 has no origins, and pins no node.
pub(crate) fn wanted(namespace_id: [u8; 32], pinned: bool) -> bool {
    !pinned && namespace_id != decdn_protocol::client::NO_NAMESPACE
}

/// Read `namespace`'s registered origins over `provider`, on the governance
/// chain: the operators `getOrigins` names, then their registry rows in one
/// `getNodesByAddress` call. The contract seats at most ten.
///
/// # Errors
///
/// A chain read fails, or the registry answers with another number of rows.
async fn read_origins<P: Provider>(
    provider: &P,
    governance: &GovernanceChain,
    origin_assignment: Address,
    namespace: U256,
) -> Result<Vec<NodeCandidate>, ReadFault> {
    let operators = OriginAssignment::new(origin_assignment, provider)
        .getOrigins(namespace)
        .call()
        .await
        .map_err(|e| ReadFault::of(&e, "OriginAssignment.getOrigins"))?;
    if operators.is_empty() {
        return Ok(Vec::new());
    }
    let asked = operators.len();
    let rows = OperatorRegistry::new(governance.operator_registry, provider)
        .getNodesByAddress(operators)
        .call()
        .await
        .map_err(|e| ReadFault::of(&e, "OperatorRegistry.getNodesByAddress"))?
        .nodes;
    if rows.len() != asked {
        return Err(ReadFault::permanent(anyhow::anyhow!(
            "OperatorRegistry.getNodesByAddress returned {} rows for {asked} operators",
            rows.len()
        )));
    }
    // `NodeInfo.active` is the registration flag, not participation.
    Ok(rows
        .iter()
        .filter_map(|info| candidate_from(info, info.active))
        .collect())
}

/// A failed origin read, and whether a retry can help.
struct ReadFault {
    err: anyhow::Error,
    permanent: bool,
}

impl ReadFault {
    const fn permanent(err: anyhow::Error) -> Self {
        Self {
            err,
            permanent: true,
        }
    }

    /// The fault of the contract call `what`. The text carries no URL, which
    /// can hold an API key.
    fn of(e: &alloy::contract::Error, what: &str) -> Self {
        Self {
            err: anyhow::anyhow!("{what}: {}", sanitize_error_sources(e)),
            permanent: is_permanent_contract_error(e),
        }
    }
}

/// What `read` returns, tried once more after a fault a retry can mend. Each
/// try ends after [`READ_TIMEOUT`].
///
/// # Errors
///
/// Both tries fail, or the first fails in a way a retry cannot mend.
async fn read_twice<T, Fut>(read: impl Fn() -> Fut) -> Result<T, ReadFault>
where
    Fut: Future<Output = Result<T, ReadFault>>,
{
    let timed = || async {
        tokio::time::timeout(READ_TIMEOUT, read())
            .await
            .unwrap_or_else(|_| {
                Err(ReadFault {
                    err: anyhow::anyhow!("no answer within {}s", READ_TIMEOUT.as_secs()),
                    permanent: false,
                })
            })
    };
    match timed().await {
        Err(fault) if !fault.permanent => {
            tracing::debug!(error = %sanitize_err_chain(&fault.err), "origin read failed; retrying");
            tokio::time::sleep(READ_RETRY).await;
            timed().await
        }
        done => done,
    }
}

/// `namespace`'s registered origins, from the lookup `chain` keeps or the
/// chain ([`read_twice`]), which is first checked to be the configured one
/// ([`ChainConfig::verify`]).
///
/// # Errors
///
/// The read fails.
async fn origins_of(
    chain: &ChainConfig,
    origin_assignment: Address,
    namespace: U256,
) -> Result<Arc<[NodeCandidate]>, FailedRead> {
    let read = || async {
        // The fetch's discovery meets the same check, and keeps looking.
        chain.verify().await.map_err(|err| ReadFault {
            err,
            permanent: false,
        })?;
        let provider =
            build_read_provider(&chain.governance.rpc_url).map_err(ReadFault::permanent)?;
        read_origins(&provider, &chain.governance, origin_assignment, namespace).await
    };
    chain.origins.get(namespace, || read_twice(read)).await
}

/// One round of opens on a namespace's origins.
pub(crate) struct OriginRound {
    pub(crate) outcome: OriginOutcome,
    /// The origins above the price limit, when no origin answered as a source
    /// ([`OriginOutcome::NoneCan`]).
    pub(crate) over_limit: Vec<OverLimit>,
    /// Those origins are all that answered, and each says that it lacks the
    /// blob ([`NoServeTarget::is_miss`]).
    pub(crate) holds_none: bool,
    /// The round leaves open whether an origin sells within the limit
    /// ([`crate::SourceProvider::unheard`]): one gave no answer or shed the
    /// request, or the round ended with a configuration fault, as it does when an
    /// answer does not verify and no origin is above the limit. Beside an origin
    /// above the limit, an answer that does not verify leaves nothing open.
    pub(crate) unheard: bool,
    /// What the fetch's final error says of the round.
    pub(crate) note: String,
}

/// How an origin round ended.
pub(crate) enum OriginOutcome {
    /// The origins that answered as a source: holders, or only origins that
    /// lack the blob ([`ResolvedTargets::holds_none`]).
    Targets(Box<ResolvedTargets>),
    /// No origin will serve the blob: the namespace seats none, or each one
    /// declined it.
    NoneWill,
    /// No origin can serve now, and one may hold the blob: it did not answer,
    /// its answer did not verify, or it costs too much.
    NoneCan,
    /// The origins could not be read from the chain, so none was asked.
    Unread {
        /// A later read cannot succeed either.
        permanent: bool,
    },
}

/// Open `hash` on every registered origin of the request's namespace, as a
/// discovery round opens it on nodes ([`crate::targets::open_and_order`]). The
/// caller asks only once no participating node serves the blob.
pub(crate) async fn ask_origins(
    chain: &ChainConfig,
    origin_assignment: Address,
    relay_hint: Option<&RelayUrl>,
    hash: [u8; 32],
    spec: OpenSpec<'_>,
) -> OriginRound {
    let namespace = U256::from_be_bytes(spec.namespace_id);
    let origins = match origins_of(chain, origin_assignment, namespace).await {
        Ok(origins) => origins,
        Err(FailedRead {
            cause, permanent, ..
        }) => {
            tracing::warn!(%namespace, error = %cause, "could not read the namespace's origins");
            return OriginRound {
                outcome: OriginOutcome::Unread { permanent },
                over_limit: Vec::new(),
                holds_none: false,
                unheard: false,
                note: format!("the origins of namespace {namespace} could not be read: {cause}"),
            };
        }
    };
    if origins.is_empty() {
        return OriginRound {
            outcome: OriginOutcome::NoneWill,
            over_limit: Vec::new(),
            holds_none: false,
            unheard: false,
            note: format!("namespace {namespace} seats no registered origin to ask"),
        };
    }
    tracing::info!(
        %namespace,
        origins = origins.len(),
        "no participating node serves the blob; asking the namespace's origins"
    );
    let stream_dom = operator_registry_domain(
        chain.governance.chain_id,
        chain.governance.operator_registry,
    );
    let warming = ProxyWarmingParams {
        enabled: false,
        ..ProxyWarmingParams::default()
    };
    let asked = format!(
        "{} origin(s) of namespace {namespace} were asked too",
        origins.len()
    );
    let (answers, opened) =
        open_round(&origins, relay_hint, hash, spec, warming, &stream_dom).await;
    match opened {
        Ok(targets) => OriginRound {
            holds_none: targets.holds_none,
            unheard: targets.dropouts.unheard(),
            outcome: OriginOutcome::Targets(Box::new(targets.into_last_resort())),
            over_limit: Vec::new(),
            note: format!("{asked} ({answers})"),
        },
        Err(err) => OriginRound {
            outcome: if answers.all_declined() {
                OriginOutcome::NoneWill
            } else {
                OriginOutcome::NoneCan
            },
            over_limit: NoServeTarget::over_limit_of(&err),
            holds_none: NoServeTarget::is_miss(&err),
            unheard: err
                .downcast_ref::<NoServeTarget>()
                .is_none_or(|round| round.dropouts.unheard()),
            note: format!("{asked}: {}", sanitize_err_chain(&err)),
        },
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // tests
mod tests;
