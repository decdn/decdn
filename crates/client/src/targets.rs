//! Where a fetch finds a blob's holders (#936, #1174, ADR 037): the pinned
//! node, the peer store's fast path, or a round of voucher-less opens over a
//! registry sample, ordered for failover with proxy-warming candidates first.
//!
//! A discovery open is a `cdn/client/v1` stream that stops after its signed
//! answer ([`crate::discovery_open`]): it carries the node's quote, its proven
//! size of the blob, and its coverage, and costs the node nothing before the
//! first voucher. Every answer is verified before it counts (ADR 005 § Signer
//! binding), and the client decides each answer as it arrives. A round
//! returns at the first verified holder that serves the span and keeps its
//! pending opens as a tail, so a holder that answers later joins the running
//! fetch (`LateOpens`). The served holders' streams stay open in
//! [`ResolvedTargets`], so the fetch pays on the winner's stream with no second
//! round trip and cancels the rest. The fetch files each answer's path RTT in
//! the peer store once its lanes have run (`ResolvedTargets::answers`).

use std::collections::HashMap;
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use alloy::primitives::{Address, Bytes};
use decdn_incentive::operator_registry_domain;
use iroh::{EndpointAddr, PublicKey, RelayUrl};
use tokio_util::task::AbortOnDropHandle;

use crate::discovery::{self, NodeCandidate};
use crate::origins::OriginOutcome;
use crate::session::{
    ChainConfig, DiscoveryOptions, FetchMarks, PinnedNode, ProxyWarmingParams, PullSite,
};
use crate::{
    Connections, OpenedStream, PoolContext, UnverifiedAnswer, UpstreamRateLimited,
    UpstreamTimestampRejected,
};

/// Per-candidate bound on a discovery open: the dial and the exchange. The K
/// opens run concurrently, so this bounds selection latency rather than the
/// fetch; a dead candidate falls out of selection after this.
const SELECT_OPEN_TIMEOUT_MS: u64 = 5_000;

/// Current unix time in microseconds (the requester-echoed `timestamp_us`).
pub(crate) fn micros_now() -> u64 {
    u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_micros()),
    )
    .unwrap_or(u64::MAX)
}

/// How each asked node of a round dropped out, for [`no_serve_target_error`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Dropouts {
    /// Nodes asked.
    pub(crate) asked: usize,
    /// Nodes that never answered.
    pub(crate) unreachable: usize,
    /// Nodes that shed the request with `APP_ERR_RATE_LIMITED`.
    pub(crate) rate_limited: usize,
    /// Nodes whose answer did not verify.
    pub(crate) unverifiable: usize,
    /// Nodes that refused this machine's request timestamp.
    pub(crate) clock_skewed: usize,
    /// Nodes that declined the blob for this fetch.
    pub(crate) declined: usize,
    /// Nodes that quoted above the fetch's price limit.
    pub(crate) over_ceiling: usize,
    /// Registry rows whose node answered for another operator than the row
    /// claims.
    pub(crate) refuted: usize,
}

impl Dropouts {
    /// Whether a node did not answer, or shed the request: it may hold the blob
    /// within the price limit.
    pub(crate) const fn unheard(&self) -> bool {
        self.unreachable > 0 || self.rate_limited > 0
    }

    /// Count one asked node's `outcome`, when it dropped out.
    pub(crate) const fn count(&mut self, outcome: &OpenOutcome) {
        let kind = match outcome {
            OpenOutcome::Unreachable => &mut self.unreachable,
            OpenOutcome::RateLimited => &mut self.rate_limited,
            OpenOutcome::ClockSkewed => &mut self.clock_skewed,
            OpenOutcome::Unverifiable => &mut self.unverifiable,
            OpenOutcome::Refuted(_) => &mut self.refuted,
            OpenOutcome::Declined => &mut self.declined,
            OpenOutcome::OverCeiling(_) => &mut self.over_ceiling,
            OpenOutcome::Holder(..)
            | OpenOutcome::NonHolder(..)
            | OpenOutcome::Unfunded(..)
            | OpenOutcome::Unusable => return,
        };
        *kind += 1;
    }

    /// Each way to drop out but silence, with its count.
    const fn named(&self) -> [(usize, &'static str); 6] {
        [
            (self.rate_limited, "rate-limited this client's requests"),
            (
                self.clock_skewed,
                "refused this machine's request timestamp",
            ),
            (self.declined, "declined the blob"),
            (self.over_ceiling, "quoted above max_rate_per_mb"),
            (self.unverifiable, "gave an answer that did not verify"),
            (
                self.refuted,
                "answered for another operator than their registry row claims",
            ),
        ]
    }

    /// What a price error says of the nodes that gave neither a price nor a
    /// miss. `None` when every asked node gave one.
    pub(crate) fn note(&self) -> Option<String> {
        let gaps = Self {
            over_ceiling: 0,
            ..*self
        };
        let silent = (self.unreachable, "did not answer");
        let said: Vec<String> = std::iter::once(silent)
            .chain(gaps.named())
            .filter(|&(n, _)| n > 0)
            .map(|(n, what)| format!("{n} {what}"))
            .collect();
        (!said.is_empty()).then(|| format!("of {} asked node(s), {}", self.asked, said.join(", ")))
    }
}

/// The terminal "nothing can serve this blob" error for [`open_and_order`],
/// naming the failure that actually happened (#1911). A candidate leaves the
/// selection loop eight ways: it never answered (unreachable), it shed the
/// request with `APP_ERR_RATE_LIMITED` (rate-limited — reachable, but refusing
/// this client's request rate), it refused the request's timestamp with
/// `APP_ERR_TIMESTAMP_SKEW` (clock-skewed), it answered but its answer did not
/// verify (unverifiable), its node answered for another operator than its
/// registry row claims (refuted), it declined the blob, it quoted above the
/// fetch's `max_rate_per_mb` (over the limit), or it answered but was
/// unusable.
///
/// When at least [`CLOCK_SKEW_FATAL_MIN`] asked nodes, and most of them,
/// refused the timestamp, the cause is this machine's clock, so that case is a
/// [`ResolveConfigFault`] that names the clock and ends the command. Fewer
/// refusals do not end the command that way: any node can send the unsigned
/// code at will, and a refusing node's own clock may be the wrong one. They
/// still put the clock hint in the ordinary error's text. When any answer was
/// unverifiable the cause is almost always local configuration or a release
/// that signs under a different EIP-712 domain, rather than missing content, so
/// that case gets its own message too, unless a quote above the limit verified,
/// which shows that the configuration is right. Otherwise the parenthetical
/// accounts for each of the other counts separately, in a [`NoServeTarget`].
/// Reached
/// only when there is neither a cache holder nor a reachable non-holder to
/// pull through — a `NotFound` answer is a serve target, not a failure, so it
/// never lands here.
pub(crate) fn no_serve_target_error(d: Dropouts) -> anyhow::Error {
    let Dropouts {
        asked,
        unreachable,
        rate_limited,
        unverifiable,
        clock_skewed,
        declined,
        over_ceiling,
        refuted,
    } = d;
    if clock_skewed >= CLOCK_SKEW_FATAL_MIN && clock_skewed.saturating_mul(2) > asked {
        return anyhow::Error::new(ResolveConfigFault(format!(
            "{clock_skewed} of {asked} asked node(s) refused this machine's request \
             timestamp as more than 30 seconds from their clocks. Check this machine's \
             clock: set it from a time server (NTP)"
        )));
    }
    if unverifiable > 0 && over_ceiling == 0 {
        return anyhow::Error::new(ResolveConfigFault(format!(
            "{unverifiable} of {asked} asked node(s) answered, but their answers did not \
             verify: their signatures did not recover to the operator address each is \
             registered under, or their coverage disagreed with the signed answer. That is \
             usually local configuration rather than missing content: check that \
             blockchain.operator_registry_address and blockchain.chain_id match the deployment \
             these nodes registered against. Version skew is the other cause: the nodes may \
             run a decdn release that signs under a different EIP-712 domain than this one \
             verifies, so check that this client and the nodes run compatible releases"
        )));
    }
    // Every candidate that neither stayed silent nor shed the request nor was
    // dropped for a named reason answered but was unusable — name each count so
    // the message never implies a silent, wholly-unreachable set when some
    // replied.
    let unusable = asked
        .saturating_sub(unreachable)
        .saturating_sub(rate_limited)
        .saturating_sub(clock_skewed)
        .saturating_sub(declined)
        .saturating_sub(over_ceiling)
        .saturating_sub(unverifiable)
        .saturating_sub(refuted);
    let named = d.named().into_iter().filter(|&(n, _)| n > 0).fold(
        String::new(),
        |mut named, (n, what)| {
            use std::fmt::Write as _;
            let _ = write!(named, ", {n} {what}");
            named
        },
    );
    let hint = if clock_skewed > 0 {
        ". If this machine's clock is more than 30 seconds off, set it from a time server \
         (NTP); if only one node refuses, that node's clock is wrong"
    } else {
        ""
    };
    anyhow::Error::new(NoServeTarget {
        said: format!(
            "none of the {asked} asked node(s) could serve the blob \
             ({unreachable} did not answer{named}, {unusable} answered but were unusable)\
             {hint}"
        ),
        dropouts: d,
        holds_none: false,
        over_limit: Vec::new(),
    })
}

/// A round that asked nodes and found none that can serve the blob
/// ([`no_serve_target_error`]).
#[derive(Debug, thiserror::Error)]
#[error("{said}")]
pub(crate) struct NoServeTarget {
    /// How many nodes dropped out, and how.
    said: String,
    /// The same, as counts.
    pub(crate) dropouts: Dropouts,
    /// Every verified answer was a signed `NotFound` that names no held block
    /// ([`ResolvedTargets::holds_none`]), one above the price limit included.
    pub(crate) holds_none: bool,
    /// The nodes above the price limit.
    pub(crate) over_limit: Vec<OverLimit>,
}

impl NoServeTarget {
    /// The error of a round that ended with `err` and found only the nodes of
    /// `over_limit`: with a [`crate::PriceAboveLimit`] as its context when one
    /// of them may have the blob. An `err` that names another fault stays as it
    /// is.
    pub(crate) fn with_over_limit(err: anyhow::Error, over_limit: Vec<OverLimit>) -> anyhow::Error {
        let round = match err.downcast::<Self>() {
            Ok(round) => round,
            Err(err) => return err,
        };
        let lowest = lowest_price(&over_limit);
        let err = anyhow::Error::new(Self {
            over_limit,
            ..round
        });
        match lowest {
            Some(lowest) => err.context(lowest),
            None => err,
        }
    }

    /// `err` as the error of a round for which [`Self::holds_none`] is
    /// `holds_none`. An `err` that names another fault stays as it is.
    fn with_holds_none(err: anyhow::Error, holds_none: bool) -> anyhow::Error {
        match err.downcast::<Self>() {
            Ok(round) => anyhow::Error::new(Self {
                holds_none,
                ..round
            }),
            Err(err) => err,
        }
    }

    /// The nodes above the price limit that a round which ended with `err`
    /// found.
    pub(crate) fn over_limit_of(err: &anyhow::Error) -> Vec<OverLimit> {
        err.downcast_ref::<Self>()
            .map_or_else(Vec::new, |round| round.over_limit.clone())
    }

    /// Whether `err` is a round in which every verified answer was a miss
    /// ([`Self::holds_none`]).
    pub(crate) fn is_miss(err: &anyhow::Error) -> bool {
        err.downcast_ref::<Self>()
            .is_some_and(|round| round.holds_none)
    }
}

/// A node whose verified answer signs a price above the payer's limit: it
/// serves the blob or a part of it, lacks it, or asks for funds. The fetch knows
/// it as a source it never pays ([`crate::Holder::over_limit`]).
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct OverLimit {
    pub(crate) node_id: PublicKey,
    /// The operator the answer recovered to.
    pub(crate) operator: Address,
    pub(crate) rtt_ms: f64,
    /// Its quote, and the limit.
    pub(crate) price: crate::PriceAboveLimit,
    /// Its answer is a signed `NotFound` that names no held block.
    pub(crate) lacks: bool,
}

impl OverLimit {
    /// The source the fetch knows and never pays. One that lacks the blob is no
    /// discovered holder, a node that the user pinned included: a pinned node
    /// counts as a holder otherwise, but no price gets the blob from this one.
    pub(crate) const fn holder(&self) -> crate::Holder {
        crate::Holder {
            provider: self.operator,
            coverage: None,
            rank: self.rtt_ms,
            discovered_holder: !self.lacks,
            role: crate::SourceRole::Node,
            over_limit: Some(self.price),
        }
    }
}

/// The lowest price of those `nodes` that may have the blob.
fn lowest_price(nodes: &[OverLimit]) -> Option<crate::PriceAboveLimit> {
    nodes
        .iter()
        .filter(|node| !node.lacks)
        .map(|node| node.price)
        .reduce(crate::PriceAboveLimit::lower)
}

/// The fewest distinct asked nodes whose `TIMESTAMP_SKEW` refusals, when they
/// are also a majority of the asked nodes, make [`no_serve_target_error`] a
/// [`ResolveConfigFault`] that ends the command. Any node can send the
/// unsigned code, so one or two hostile candidates must not be able to end it.
pub(crate) const CLOCK_SKEW_FATAL_MIN: usize = 3;

/// Whether a failed request was the node shedding it with
/// `APP_ERR_RATE_LIMITED`.
fn is_shed(err: &anyhow::Error) -> bool {
    err.downcast_ref::<UpstreamRateLimited>().is_some()
}

/// Whether a failed request was the node refusing its timestamp with
/// `APP_ERR_TIMESTAMP_SKEW`.
fn is_timestamp_rejected(err: &anyhow::Error) -> bool {
    err.downcast_ref::<UpstreamTimestampRejected>().is_some()
}

/// Set once this process has warned about a `TIMESTAMP_SKEW` refusal.
static CLOCK_SKEW_WARNED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Log a `TIMESTAMP_SKEW` refusal: at `warn` the first time in this process,
/// and at `debug` after that. When this machine's clock is wrong, every node
/// refuses every request, and a bundle asks each node once per entry, so a
/// line per refusal would repeat thousands of times. The count reaches the
/// terminal error ([`no_serve_target_error`]) instead.
fn log_timestamp_rejected(cand: &NodeCandidate, err: &anyhow::Error) {
    if CLOCK_SKEW_WARNED.swap(true, std::sync::atomic::Ordering::Relaxed) {
        tracing::debug!(
            node = %cand.node_id,
            error = %format_args!("{err:#}"),
            "request refused for clock skew"
        );
    } else {
        tracing::warn!(
            "a request to {} failed: the node refused this machine's request timestamp as \
             more than 30 seconds from its clock. Check this machine's clock. If only one \
             node refuses, that node's clock is wrong. Later refusals in this run log at debug",
            cand.node_id
        );
    }
}

/// Run `opens` concurrently until the first outcome `is_lane` accepts: an
/// answer the fetch pays on at once. Returns every outcome ready by then, in
/// answer order, the opens that finished at the same instant included, and
/// the opens still pending. With no such outcome, every open runs to its end
/// and the tail is empty.
async fn until_first_lane<T, F>(
    opens: impl IntoIterator<Item = F>,
    is_lane: impl Fn(&T) -> bool,
) -> (Vec<T>, futures_util::stream::FuturesUnordered<F>)
where
    F: std::future::Future<Output = T>,
{
    use futures_util::FutureExt as _;
    use futures_util::StreamExt as _;
    let mut pending: futures_util::stream::FuturesUnordered<F> = opens.into_iter().collect();
    let mut answered = Vec::with_capacity(pending.len());
    while let Some(outcome) = pending.next().await {
        let lane = is_lane(&outcome);
        answered.push(outcome);
        if lane {
            while let Some(Some(outcome)) = pending.next().now_or_never() {
                answered.push(outcome);
            }
            break;
        }
    }
    if !pending.is_empty() {
        tracing::debug!(
            pending = pending.len(),
            "discovery round has its first lane; the rest continue as its tail"
        );
    }
    (answered, pending)
}

/// Log one discovery open's raw result at `debug`, with the time since the
/// round started.
fn log_open_result(
    cand: &NodeCandidate,
    res: &anyhow::Result<OpenedStream>,
    started: std::time::Instant,
) {
    match res {
        Ok(opened) => tracing::debug!(
            node = %cand.node_id,
            elapsed_ms = started.elapsed().as_millis(),
            rtt_ms = opened.rtt().map(|(ms, _)| ms),
            rtt_direct = opened.rtt().is_some_and(|(_, direct)| direct),
            ok = opened.served(),
            rate_per_mb = opened.rate_per_mb(),
            "discovery open answered"
        ),
        Err(error) => tracing::debug!(
            node = %cand.node_id,
            elapsed_ms = started.elapsed().as_millis(),
            error = %format_args!("{error:#}"),
            "discovery open failed"
        ),
    }
}

/// A peer-store sample: `(node_id, rtt_ms, rate_per_mb, operator)` of one
/// verified answer, `operator` the address its `operator_sig` recovered to.
pub(crate) type Sample = (PublicKey, f64, u64, Address);

/// One asked candidate, verified and classified ([`classify_open`]).
pub(crate) enum OpenOutcome {
    /// A verified answer that serves the span, or a signed `NotFound` with
    /// the blocks a partial holder holds, with its peer-store sample.
    Holder(discovery::DiscoveredHolder, Sample),
    /// A verified answer that does not hold the blob (a signed `NotFound`),
    /// with its peer-store sample: a proxy-warming or pull-through candidate.
    NonHolder(discovery::WarmingCandidate, Sample),
    /// A verified `Unfunded`, with its peer-store sample: it speaks of the
    /// payer's funding, not the blob, so the node is a serve target as a
    /// [`Self::NonHolder`] is, and its lane meets the refusal again with a
    /// funding recovery behind it.
    Unfunded(discovery::WarmingCandidate, Sample),
    /// No answer.
    Unreachable,
    /// The candidate shed the request.
    RateLimited,
    /// The candidate refused the request's timestamp
    /// (`APP_ERR_TIMESTAMP_SKEW`): its clock and this machine's differ by more
    /// than 30 seconds.
    ClockSkewed,
    /// The answer did not verify: its `operator_sig` did not recover, an
    /// echoed field or its size proof was wrong, or its coverage disagreed
    /// with its signed `ok`.
    Unverifiable,
    /// The answer verified, but its `operator_sig` recovered to another
    /// operator than the one the candidate's registry row claims: the row is
    /// refuted. Carries the row's operator, which the fetch records a failure
    /// against in the peer store.
    Refuted(Address),
    /// The answer was verified but unusable: a size with no valid proof, or a
    /// refusal class discovery cannot act on.
    Unusable,
    /// The candidate declined the blob for this fetch (a signed `Declined`).
    Declined,
    /// The candidate's signed quote is above the fetch's `max_rate_per_mb`, in
    /// any answer but a `Declined` one.
    OverCeiling(OverLimit),
}

impl OpenOutcome {
    /// The peer-store sample of a verified answer.
    pub(crate) const fn sample(&self) -> Option<Sample> {
        match self {
            Self::Holder(_, sample) | Self::NonHolder(_, sample) | Self::Unfunded(_, sample) => {
                Some(*sample)
            }
            Self::Unreachable
            | Self::RateLimited
            | Self::ClockSkewed
            | Self::Unverifiable
            | Self::Refuted(_)
            | Self::Unusable
            | Self::Declined
            | Self::OverCeiling(_) => None,
        }
    }

    /// Whether the node gave no answer, or shed the request, as
    /// [`Dropouts::unheard`] counts a round's.
    pub(crate) const fn unheard(&self) -> bool {
        matches!(self, Self::Unreachable | Self::RateLimited)
    }

    /// The operator of the registry row the answer refuted.
    pub(crate) const fn refuted(&self) -> Option<Address> {
        match self {
            Self::Refuted(operator) => Some(*operator),
            _ => None,
        }
    }
}

/// One verified answer's peer-store sample and the connection it came on. The
/// fetch reads the connection's path RTT again once its lanes have run, and
/// files that RTT in the peer store ([`ResolvedTargets::answers`]).
pub(crate) type Answer = (Sample, Option<iroh::endpoint::Connection>);

/// The opens a round left pending, with what deciding a late answer needs.
/// The fetch decides each late answer as it arrives: a late answer keeps its
/// verified facts (coverage, quote, size), and its stream is cancelled at
/// once. A discovery stream asks for the fetch's first leg, which the winner
/// already serves, so a late holder's lane opens the range the fetch gives it.
pub(crate) struct LateOpens {
    /// The pending opens, each yielding its classified outcome and the
    /// connection it answered on.
    pub(crate) tail: std::pin::Pin<
        Box<
            dyn futures_util::Stream<Item = (OpenOutcome, Option<iroh::endpoint::Connection>)>
                + Send,
        >,
    >,
    /// The lowest RTT among the holders the round returned.
    pub(crate) best_holder_rtt_ms: f64,
    /// The fetch's proxy-warming knobs.
    pub(crate) warming: ProxyWarmingParams,
    /// The opens are an origin round's: each late holder is a last resort
    /// ([`crate::SourceRole::Origin`]).
    pub(crate) last_resort: bool,
}

/// What a discovery open sends: the connections it opens on, the payer, the
/// span, and the rate ceiling it holds each quote to.
///
/// The request carries `ctx`'s pool, binding and capability like any open. The
/// node defers funding admission to the first voucher, so the pool may be one
/// the payer has yet to open ([`crate::funding::discovery_ctx`]).
#[derive(Clone, Copy)]
pub struct OpenSpec<'a> {
    /// The command's connection per node: a discovery open and the lane that
    /// adopts its stream share one connection.
    pub conns: &'a Connections,
    /// The payer's context: pool, signer, binding and capability.
    pub ctx: &'a PoolContext,
    /// The namespace routing hint (ADR 005 § Namespace routing).
    pub namespace_id: [u8; 32],
    /// The span every open asks for, `(byte_offset, byte_len)`: the fetch's
    /// first leg, so the winner's stream is that leg.
    pub span: (u64, u64),
    /// The most the fetch pays per MiB, the payer's price limit: `0` takes only
    /// a zero quote. A node that quotes above it is never paid.
    pub max_rate_per_mb: u64,
}

impl std::fmt::Debug for OpenSpec<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OpenSpec")
            .field("pool_id", &self.ctx.pool_id)
            .field("span", &self.span)
            .field("max_rate_per_mb", &self.max_rate_per_mb)
            .finish_non_exhaustive()
    }
}

/// How a resolve discovers: where it records its marks, the blob size the
/// caller already knows, and what each open sends.
#[derive(Clone, Copy)]
pub struct OpenOpts<'a> {
    /// Where the round reports its start; `None` reports nothing.
    pub marks: Option<&'a dyn FetchMarks>,
    /// A size of the blob an earlier fetch proved or verified: the fetch's
    /// first size when no answer proves one. A pinned node is not opened for
    /// it. A declared size (a bundle manifest's) is never one.
    pub known_size: Option<crate::ProvenSize>,
    /// What each discovery open sends.
    pub spec: OpenSpec<'a>,
}

impl std::fmt::Debug for OpenOpts<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OpenOpts")
            .field("marks", &self.marks.is_some())
            .field("known_size", &self.known_size)
            .field("spec", &self.spec)
            .finish()
    }
}

/// A round's [`LateOpens`], taken once by whoever adopts them.
#[derive(Default)]
pub(crate) struct LateSlot(std::sync::Mutex<Option<LateOpens>>);

impl LateSlot {
    /// A slot holding `late`.
    pub(crate) const fn new(late: LateOpens) -> Self {
        Self(std::sync::Mutex::new(Some(late)))
    }

    /// Take the late opens, leaving the slot empty.
    pub(crate) fn take(&self) -> Option<LateOpens> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
    }
}

/// The holders' streams a round left open, keyed by node, taken once by
/// whoever adopts them. A stream still here when the slot drops is cancelled.
#[derive(Default)]
pub(crate) struct OpenedSlot(std::sync::Mutex<HashMap<PublicKey, OpenedStream>>);

impl OpenedSlot {
    /// A slot holding `opened`.
    pub(crate) const fn new(opened: HashMap<PublicKey, OpenedStream>) -> Self {
        Self(std::sync::Mutex::new(opened))
    }

    /// Take every stream, leaving the slot empty.
    pub(crate) fn take(&self) -> HashMap<PublicKey, OpenedStream> {
        std::mem::take(&mut *self.lock())
    }

    /// How many streams the slot holds.
    pub(crate) fn len(&self) -> usize {
        self.lock().len()
    }

    /// Take `node`'s stream.
    pub(crate) fn remove(&self, node: &PublicKey) -> Option<OpenedStream> {
        self.lock().remove(node)
    }

    /// Hold `opened` in place of the streams held now, which are cancelled.
    pub(crate) fn replace(&self, opened: HashMap<PublicKey, OpenedStream>) {
        let replaced = std::mem::replace(&mut *self.lock(), opened);
        cancel_all(replaced);
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<PublicKey, OpenedStream>> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

impl Drop for OpenedSlot {
    fn drop(&mut self) {
        cancel_all(self.take());
    }
}

/// Cancel every stream in `opened` ([`OpenedStream::cancel`]).
pub(crate) fn cancel_all(opened: HashMap<PublicKey, OpenedStream>) {
    for stream in opened.into_values() {
        stream.cancel();
    }
}

/// A round's outcomes, split by what [`open_and_order`] does with each.
struct OpenTally {
    /// The verified holders.
    holders: Vec<discovery::DiscoveredHolder>,
    /// Asked nodes that answered a signed `NotFound` — reachable, with
    /// a measured RTT, but not holding the blob in their cache store. They
    /// serve two roles: the proxy-warming candidate pool (ADR 037 § Client
    /// selection policy: latency-driven proxy preference) when a holder exists but is distant, and — when NO holder answers
    /// — the pull-through serve targets a cold blob's first fetch bootstraps
    /// from (#1911), since a cache miss does not mean the node cannot serve
    /// via its own origin. Always collected, because the second role does not
    /// depend on warming being on.
    non_holders: Vec<discovery::WarmingCandidate>,
    /// How many of `non_holders` answered `Unfunded` rather than `NotFound`.
    unfunded: usize,
    /// How many verified answers were unusable ([`OpenOutcome::Unusable`]).
    unusable: usize,
    /// One sample for each verified responder, with the connection it
    /// answered on: the fetch files it in the peer store once its lanes have
    /// run.
    answers: Vec<Answer>,
    /// The ways a candidate drops out, counted separately: the terminal error
    /// has to name the one that actually happened. A wrong
    /// `operator_registry_address` or `chain_id` makes EVERY honest node fail
    /// verification, and reporting that as "nobody holds the blob" sends the
    /// operator hunting for missing content instead of a local
    /// misconfiguration; a node shedding this client's request rate is
    /// reachable, and reporting it as silent points at the network instead.
    /// A node refusing this machine's timestamp is reachable too, and the
    /// remedy is this machine's clock.
    dropouts: Dropouts,
    /// The nodes above the price limit.
    over_limit: Vec<OverLimit>,
    /// The operators of the registry rows the round's answers refuted.
    refuted: Vec<Address>,
}

impl OpenTally {
    fn of(asked: usize, outcomes: Vec<(OpenOutcome, Option<iroh::endpoint::Connection>)>) -> Self {
        let mut tally = Self {
            holders: Vec::new(),
            non_holders: Vec::new(),
            unfunded: 0,
            unusable: 0,
            answers: Vec::new(),
            dropouts: Dropouts {
                asked,
                ..Dropouts::default()
            },
            over_limit: Vec::new(),
            refuted: Vec::new(),
        };
        for (outcome, conn) in outcomes {
            tally.dropouts.count(&outcome);
            match outcome {
                OpenOutcome::Holder(holder, sample) => {
                    tally.answers.push((sample, conn));
                    tally.holders.push(holder);
                }
                OpenOutcome::NonHolder(candidate, sample) => {
                    tally.answers.push((sample, conn));
                    tally.non_holders.push(candidate);
                }
                OpenOutcome::Unfunded(candidate, sample) => {
                    tally.answers.push((sample, conn));
                    tally.non_holders.push(candidate);
                    tally.unfunded += 1;
                }
                OpenOutcome::Refuted(operator) => tally.refuted.push(operator),
                OpenOutcome::OverCeiling(node) => tally.over_limit.push(node),
                OpenOutcome::Unusable => tally.unusable += 1,
                OpenOutcome::Unreachable
                | OpenOutcome::RateLimited
                | OpenOutcome::ClockSkewed
                | OpenOutcome::Unverifiable
                | OpenOutcome::Declined => {}
            }
        }
        tally
    }

    /// Whether at least one node answered, and every verified answer was a
    /// signed `NotFound` that names no held block: a miss whose own upstream
    /// lookup found no provider (ADR 005 § Pull-through). Answers that
    /// never arrived or did not verify say nothing of the blob and do not
    /// count. A miss above the price limit is a miss.
    fn only_not_found(&self) -> bool {
        self.holders.is_empty()
            && !(self.non_holders.is_empty() && self.over_limit.is_empty())
            && self.unfunded == 0
            && self.unusable == 0
            && self.dropouts.declined == 0
            && self.over_limit.iter().all(|node| node.lacks)
    }
}

/// What the candidates of one round answered, counted. It displays as the
/// counts that are not zero.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RoundAnswers {
    asked: usize,
    /// Verified holders, of the blob or a part of it.
    holders: usize,
    /// Signed `NotFound` answers that name no held block.
    lack: usize,
    unfunded: usize,
    declined: usize,
    /// Opens with no answer when the round returned.
    pending: usize,
}

impl RoundAnswers {
    const fn of(tally: &OpenTally, pending: usize) -> Self {
        Self {
            asked: tally.dropouts.asked,
            holders: tally.holders.len(),
            lack: tally.non_holders.len().saturating_sub(tally.unfunded),
            unfunded: tally.unfunded,
            declined: tally.dropouts.declined,
            pending,
        }
    }

    /// Whether every candidate declined the blob.
    pub(crate) const fn all_declined(&self) -> bool {
        self.asked > 0 && self.declined == self.asked
    }
}

impl std::fmt::Display for RoundAnswers {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let named = [
            (self.holders, "hold the blob"),
            (self.lack, "do not hold it"),
            (self.unfunded, "refused the payment pool's funds"),
            (self.declined, "declined it"),
            (self.pending, "had not answered yet"),
        ];
        let other = named
            .iter()
            .fold(self.asked, |left, (n, _)| left.saturating_sub(*n));
        let named = named.into_iter().chain([(other, "gave no usable answer")]);
        let mut between = "";
        for (n, what) in named.filter(|&(n, _)| n > 0) {
            write!(f, "{between}{n} {what}")?;
            between = ", ";
        }
        Ok(())
    }
}

/// `cand` as a proxy-warming or pull-through candidate at `rtt_ms`, with the
/// `payment_pools` hint of its answer.
fn warming_candidate(
    cand: &NodeCandidate,
    rtt_ms: f64,
    payment_pools: Option<Vec<decdn_protocol::PoolAccount>>,
) -> discovery::WarmingCandidate {
    discovery::WarmingCandidate {
        node_id: cand.node_id,
        operator: cand.operator,
        rtt_ms,
        multiaddrs: cand.multiaddrs.clone(),
        payment_pools,
    }
}

/// Open `hash` on `cand` for discovery ([`crate::discovery_open`]) as `spec`
/// says. A span the node
/// cannot serve as asked (one that starts past the blob's end, which a node
/// refuses `Declined` with no size, or that the answer proves past the end)
/// is opened once more for the whole blob: the answer still proves the size
/// and names the node a holder, and a range error then comes from that size.
pub(crate) async fn open_candidate(
    cand: &NodeCandidate,
    relay: Option<RelayUrl>,
    spec: OpenSpec<'_>,
    stream_domain: &alloy::sol_types::Eip712Domain,
    hash: [u8; 32],
) -> anyhow::Result<OpenedStream> {
    let target = candidate_target(cand, relay);
    open_at(&target, spec, stream_domain, hash).await
}

/// [`open_candidate`] at a dial `target` the caller built, such as a pinned
/// node's with its `--addr`.
pub(crate) async fn open_at(
    target: &EndpointAddr,
    spec: OpenSpec<'_>,
    stream_domain: &alloy::sol_types::Eip712Domain,
    hash: [u8; 32],
) -> anyhow::Result<OpenedStream> {
    let open = |span| {
        crate::discovery_open(
            spec.conns,
            target,
            spec.ctx,
            stream_domain,
            hash,
            spec.namespace_id,
            span,
            Duration::from_millis(SELECT_OPEN_TIMEOUT_MS),
        )
    };
    let first = open(spec.span).await;
    let ask_whole = spec.span != (0, 0)
        && match &first {
            Ok(opened) => {
                !opened.served()
                    && opened.ext().error() == Some(&decdn_protocol::client::StreamError::Declined)
            }
            Err(e) => crate::is_range_past_end(e),
        };
    if !ask_whole {
        return first;
    }
    if let Ok(opened) = first {
        opened.cancel();
    }
    open((0, 0)).await
}

/// Whether an answer that recovered to `answered` refutes the registry row
/// `cand`: the row names an operator, and it is another one. Logs the
/// refutation.
fn refutes(cand: &NodeCandidate, answered: Address) -> bool {
    if cand.operator.is_zero() || answered == cand.operator {
        return false;
    }
    tracing::info!(
        node = %cand.node_id,
        row = %cand.operator,
        answered = %answered,
        "the node answered for another operator than its registry row claims; dropping the row"
    );
    true
}

/// `cand` as a node above the price limit, when `opened`'s signed answer quotes
/// more than `max_rate_per_mb` and serves, lacks the blob or asks for funds.
fn over_limit_answer(
    cand: &NodeCandidate,
    rtt_ms: f64,
    opened: &OpenedStream,
    max_rate_per_mb: u64,
) -> Option<OverLimit> {
    use decdn_protocol::client::StreamError;
    let rate_per_mb = opened.rate_per_mb();
    let error = opened.ext().error();
    let would_be_paid = matches!(
        error,
        None | Some(StreamError::NotFound | StreamError::Unfunded)
    );
    (rate_per_mb > max_rate_per_mb && would_be_paid).then(|| OverLimit {
        node_id: cand.node_id,
        operator: cand.operator,
        rtt_ms,
        price: crate::PriceAboveLimit {
            lowest_quote: rate_per_mb,
            limit: max_rate_per_mb,
        },
        lacks: matches!(error, Some(StreamError::NotFound)) && opened.coverage().is_empty(),
    })
}

/// Classify `cand`'s discovery open result `res`. The answer was verified
/// before `res` holds it (ADR 005 § Signer binding). A candidate from a
/// registry row names the operator the row claims: an answer that recovers to
/// it confirms the row, and one that recovers to another operator refutes it
/// ([`OpenOutcome::Refuted`]), with its stream cancelled and no sample. A
/// candidate that names no operator (a pinned node with no row) takes the
/// operator its answer recovers to. Either way the candidate an outcome
/// carries holds the operator the answer recovered to
/// ([`NodeCandidate::operator`]): the provider its lane pays. A verification
/// fault is
/// [`OpenOutcome::Unverifiable`], requester-local policy with no reputation
/// effect, because an answer that does not verify attributes nothing to
/// anyone. A signed `NotFound` with a non-empty coverage is a partial holder
/// of those blocks, with no stream; with an empty one, a non-holder. A quote
/// above `max_rate_per_mb` makes the node an [`OpenOutcome::OverCeiling`],
/// whether it serves, lacks the blob or asks for funds: the fetch would pay it,
/// or fund a pool for it, only to refuse its price. A node that declines the
/// blob leaves the fetch whatever its price. Returns the outcome
/// and, for a holder that serves the span, its stream, still open; every other
/// stream is cancelled here.
pub(crate) fn classify_open(
    cand: &NodeCandidate,
    res: anyhow::Result<OpenedStream>,
    max_rate_per_mb: u64,
) -> (OpenOutcome, Option<OpenedStream>) {
    let opened = match res {
        Ok(opened) => opened,
        Err(e) if is_shed(&e) => return (OpenOutcome::RateLimited, None),
        Err(e) if is_timestamp_rejected(&e) => {
            log_timestamp_rejected(cand, &e);
            return (OpenOutcome::ClockSkewed, None);
        }
        Err(e) if e.downcast_ref::<UnverifiedAnswer>().is_some() => {
            // The answer counts as none: discovery drops the candidate from
            // selection, and a pinned node gives no size. The operator needs
            // told why, so log it at `warn`.
            tracing::warn!(
                "ignoring an unverifiable answer from {}: {e:#}",
                cand.node_id
            );
            return (OpenOutcome::Unverifiable, None);
        }
        Err(_) => return (OpenOutcome::Unreachable, None),
    };
    // The node's operator is whoever signed the answer. A row that claims
    // the node for another operator is refuted.
    let answered = opened.operator();
    if refutes(cand, answered) {
        opened.cancel();
        return (OpenOutcome::Refuted(cand.operator), None);
    }
    // An open with no RTT has no open path: the connection closed under it,
    // so its stream is gone too.
    let Some((rtt_ms, _)) = opened.rtt() else {
        opened.cancel();
        return (OpenOutcome::Unreachable, None);
    };
    let cand = &NodeCandidate {
        operator: answered,
        ..cand.clone()
    };
    let rate_per_mb = opened.rate_per_mb();
    let sample = (cand.node_id, rtt_ms, rate_per_mb, cand.operator);
    if let Some(node) = over_limit_answer(cand, rtt_ms, &opened, max_rate_per_mb) {
        tracing::info!(
            node = %cand.node_id,
            rate_per_mb,
            max_rate_per_mb,
            "leaving out a node that quoted above max_rate_per_mb"
        );
        opened.cancel();
        return (OpenOutcome::OverCeiling(node), None);
    }
    let payment_pools = opened.ext().payment_pools.clone();
    if !opened.served() {
        let error = opened.ext().error().cloned();
        let coverage = opened.coverage().clone();
        opened.cancel();
        return match error {
            // A partial holder that does not cover the span refuses it with
            // the blocks it holds: a holder of those blocks, with no stream.
            // Its lane opens its own ranges.
            Some(decdn_protocol::client::StreamError::NotFound) if !coverage.is_empty() => {
                let holder = discovery::DiscoveredHolder {
                    candidate: cand.clone(),
                    rtt_ms,
                    rate_per_mb,
                    total_bytes: None,
                    coverage,
                    payment_pools,
                };
                (OpenOutcome::Holder(holder, sample), None)
            }
            Some(decdn_protocol::client::StreamError::NotFound) => (
                OpenOutcome::NonHolder(warming_candidate(cand, rtt_ms, payment_pools), sample),
                None,
            ),
            Some(decdn_protocol::client::StreamError::Unfunded) => (
                OpenOutcome::Unfunded(warming_candidate(cand, rtt_ms, payment_pools), sample),
                None,
            ),
            Some(decdn_protocol::client::StreamError::Declined) => (OpenOutcome::Declined, None),
            Some(decdn_protocol::client::StreamError::VoucherRejected { .. }) | None => {
                (OpenOutcome::Unusable, None)
            }
        };
    }
    let holder = discovery::DiscoveredHolder {
        candidate: cand.clone(),
        rtt_ms,
        rate_per_mb,
        total_bytes: opened.proven_size(),
        coverage: opened.coverage().clone(),
        payment_pools,
    };
    (OpenOutcome::Holder(holder, sample), Some(opened))
}

/// Open `hash` on every one of `candidates` and return the ordered
/// provider-failover list (#1174, ADR 037 § Client selection policy:
/// latency-driven proxy preference): the sequence `fetch`
/// tries in turn, each entry a fallback for the one before it, until one
/// delivers the blob. Errors only when no asked candidate is reachable to
/// serve at all — a cache holder OR a non-holder that can pull through
/// (#1911).
///
/// Every open is voucher-less (`open_candidate`):
/// a holder answers its signed quote, its proven size and its coverage, and a
/// node that misses answers with its upstream's proven size, or a signed
/// `NotFound` when it finds none. Every answer is
/// verified before it can influence the order: value invariants, echoed-field
/// correlation, `operator_sig` recovery to the node's operator address, which
/// the lane then pays (ADR 005 § Signer binding), and the coverage against the
/// signed `ok`. A
/// candidate whose answer fails is dropped, exactly as for a timeout; it is
/// requester-local policy and never scored against the peer. A node that
/// quotes above `spec.max_rate_per_mb` is no target either; when nothing else
/// can serve, the error carries a [`crate::PriceAboveLimit`].
///
/// Every candidate is asked on equal footing: opening cost is
/// provider-independent, because the caller has ONE pool that fans out to
/// every provider (ADR 003), so there is no per-provider "already funded"
/// distinction to prefer.
///
/// The client decides each answer as it arrives. The round returns at the
/// first verified holder that serves the span: the fetch pays on that
/// holder's stream at once. The answers ready by then come with it, and the
/// opens still pending become the round's tail (`LateOpens`), whose answers
/// join the running fetch as they arrive. With no holder that serves the span,
/// every open runs to its end. The returned holders' streams stay open in
/// [`ResolvedTargets`]; a late answer's stream is cancelled as it arrives.
///
/// The order is `failover_order`'s: proxy-warming candidates first when
/// warming engages, then the holders in answer order; or, when no candidate
/// holds the blob, the reachable non-holders nearest RTT first as
/// pull-through serve targets. Beside a holder, the non-holders that warming
/// does not pick are kept apart as standbys.
#[allow(clippy::too_many_arguments)]
pub async fn open_and_order(
    candidates: &[NodeCandidate],
    relay_hint: Option<&RelayUrl>,
    hash: [u8; 32],
    spec: OpenSpec<'_>,
    warming: ProxyWarmingParams,
    stream_domain: &alloy::sol_types::Eip712Domain,
) -> anyhow::Result<ResolvedTargets> {
    open_round(candidates, relay_hint, hash, spec, warming, stream_domain)
        .await
        .1
}

/// [`open_and_order`], with the count of what the candidates answered.
pub(crate) async fn open_round(
    candidates: &[NodeCandidate],
    relay_hint: Option<&RelayUrl>,
    hash: [u8; 32],
    spec: OpenSpec<'_>,
    warming: ProxyWarmingParams,
    stream_domain: &alloy::sol_types::Eip712Domain,
) -> (RoundAnswers, anyhow::Result<ResolvedTargets>) {
    // Open concurrently in one task. Each open is bounded by its own timeout
    // and stamps its own timestamp, verifies and classifies its own answer.
    // Each open owns its inputs, so the round's pending opens outlive this
    // call.
    let started = std::time::Instant::now();
    let opens = candidates.iter().cloned().map(|cand| {
        let relay = relay_hint.cloned();
        let stream_domain = stream_domain.clone();
        let conns = spec.conns.clone();
        let ctx = spec.ctx.clone();
        let (namespace_id, span, max_rate_per_mb) =
            (spec.namespace_id, spec.span, spec.max_rate_per_mb);
        async move {
            let spec = OpenSpec {
                conns: &conns,
                ctx: &ctx,
                namespace_id,
                span,
                max_rate_per_mb,
            };
            let res = open_candidate(&cand, relay, spec, &stream_domain, hash).await;
            log_open_result(&cand, &res, started);
            let conn = res.as_ref().ok().map(OpenedStream::connection);
            let (outcome, opened) = classify_open(&cand, res, max_rate_per_mb);
            (cand.node_id, outcome, opened, conn)
        }
    });
    // The round's first lane is a holder that serves the span: the fetch
    // pays on its stream. A partial holder that does not cover the span is a
    // holder with no stream, and a non-holder holds nothing, so neither ends
    // the round.
    let (answers, tail) = until_first_lane(opens, |(_, _, stream, _)| stream.is_some()).await;

    let mut opened = HashMap::new();
    let outcomes: Vec<_> = answers
        .into_iter()
        .map(|(node_id, outcome, stream, conn)| {
            if let Some(stream) = stream {
                opened.insert(node_id, stream);
            }
            (outcome, conn)
        })
        .collect();
    let tally = OpenTally::of(candidates.len(), outcomes);
    let holds_none = tally.only_not_found();
    let counts = RoundAnswers::of(&tally, tail.len());
    let OpenTally {
        holders,
        non_holders,
        answers,
        dropouts,
        over_limit,
        refuted,
        ..
    } = tally;

    // Terminal only when NOTHING can serve — no holder AND no reachable
    // non-holder to pull through. An empty holder set alone is not terminal: a
    // cold blob is origin-only with zero cache holders, the normal first-fetch
    // state (#1911), so as long as one node answered it is a serve target.
    if holders.is_empty() && non_holders.is_empty() {
        let err = NoServeTarget::with_holds_none(no_serve_target_error(dropouts), holds_none);
        return (counts, Err(NoServeTarget::with_over_limit(err, over_limit)));
    }

    if holders.is_empty() {
        // No cache holder, but reachable non-holders can serve via pull-through.
        // Log why the fetch is talking to nodes that answered `NotFound`.
        tracing::info!(
            "no asked node holds the blob in cache; starting on {} reachable \
             non-holder(s) as pull-through serve targets: a node serves an authorized miss \
             from its own origin (#1911)",
            non_holders.len()
        );
    }

    let size_hint = nearest_size_hint(&holders);
    let pool_hints = holders
        .iter()
        .map(|h| (h.candidate.node_id, h.payment_pools.as_ref()))
        .chain(
            non_holders
                .iter()
                .map(|c| (c.node_id, c.payment_pools.as_ref())),
        )
        .filter_map(|(node_id, hint)| hint.map(|hint| (node_id, hint.clone())))
        .collect();
    let late = late_slot(tail, &holders, warming);
    let samples = answers.iter().map(|(sample, _)| *sample).collect();
    let ordered = failover_order(&holders, &non_holders, warming);
    if let Some((node_id, proxy_rtt, best_holder_rtt)) = ordered.warming_lead {
        tracing::info!(
            "proxy-warming: routing through nearer non-holder {node_id} ({proxy_rtt:.1}ms) \
             instead of the best holder ({best_holder_rtt:.1}ms) to seed a regional copy, \
             falling back to the holder if it declines (ADR 037)",
        );
    }
    let targets = ResolvedTargets {
        candidates: ordered.order,
        standbys: ordered.standbys,
        coverage_by_node: ordered.coverage_by_node,
        samples,
        answers,
        pinned: false,
        size_hint,
        late,
        opened: OpenedSlot::new(opened),
        pool_hints,
        refuted,
        over_limit,
        dropouts,
        holds_none,
        last_resort: false,
    };
    (counts, Ok(targets))
}

/// A round's pending opens as its [`LateSlot`], with the best RTT among the
/// `holders` it returned. Empty for an empty tail. A late answer's stream is
/// cancelled as it arrives, and its outcome keeps the verified facts.
fn late_slot<F>(
    tail: futures_util::stream::FuturesUnordered<F>,
    holders: &[discovery::DiscoveredHolder],
    warming: ProxyWarmingParams,
) -> LateSlot
where
    F: std::future::Future<
            Output = (
                PublicKey,
                OpenOutcome,
                Option<OpenedStream>,
                Option<iroh::endpoint::Connection>,
            ),
        > + Send
        + 'static,
{
    use futures_util::StreamExt as _;
    let empty = tail.is_empty();
    let outcomes = tail.map(|(_, outcome, stream, conn)| {
        if let Some(stream) = stream {
            stream.cancel();
        }
        (outcome, conn)
    });
    late_stream_slot(empty, outcomes, holders, warming)
}

/// The [`LateSlot`] of a round's pending `tail`; `empty` says the tail holds
/// nothing.
///
/// A task drives the tail from here on, so its requests keep running and
/// timing while the fetch builds its lanes before anything reads it. Their
/// answers wait in a channel. The task stops when the tail stream is dropped,
/// so no request outlives the fetch that adopted it.
fn late_stream_slot<S>(
    empty: bool,
    tail: S,
    holders: &[discovery::DiscoveredHolder],
    warming: ProxyWarmingParams,
) -> LateSlot
where
    S: futures_util::Stream<Item = (OpenOutcome, Option<iroh::endpoint::Connection>)>
        + Send
        + 'static,
{
    use futures_util::StreamExt as _;
    if empty {
        return LateSlot::default();
    }
    let best_holder_rtt_ms = holders
        .iter()
        .map(|h| h.rtt_ms)
        .fold(f64::INFINITY, f64::min);
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    let task = AbortOnDropHandle::new(tokio::spawn(tail.for_each(move |outcome| {
        // A send fails only once the tail stream is gone, which aborts this
        // task too.
        let _ = tx.send(outcome);
        std::future::ready(())
    })));
    let answers = futures_util::stream::unfold((rx, task), |(mut rx, task)| async move {
        rx.recv().await.map(|outcome| (outcome, (rx, task)))
    });
    LateSlot::new(LateOpens {
        tail: Box::pin(answers),
        best_holder_rtt_ms,
        warming,
        last_resort: false,
    })
}

/// The proven size of the nearest holder that gave one: the fetch's first
/// size ([`ResolvedTargets::size_hint`]).
fn nearest_size_hint(holders: &[discovery::DiscoveredHolder]) -> Option<crate::ProvenSize> {
    holders
        .iter()
        .filter(|h| h.total_bytes.is_some())
        .min_by(|a, b| a.rtt_ms.total_cmp(&b.rtt_ms))
        .and_then(|h| h.total_bytes)
}

/// The ordered provider-failover list plus, when a proxy leads it, that proxy's
/// identity for the operator log line. Split from [`open_and_order`] as a pure
/// function so the ordering is unit-tested without live opens.
pub(crate) struct FailoverOrder {
    /// The candidates to try in turn: proxy-warming non-holders first (nearest
    /// RTT first) when warming engages, then the holders in answer order, or,
    /// when no holder answered, the reachable non-holders nearest RTT first as
    /// pull-through serve targets (#1911).
    pub(crate) order: Vec<NodeCandidate>,
    /// The non-holders that `order` leaves out, nearest RTT first: each stands
    /// by to serve by pull-through once no holder can. Empty when no holder
    /// answered, since `order` then has every non-holder.
    pub(crate) standbys: Vec<NodeCandidate>,
    /// `Some((proxy_node_id, proxy_rtt_ms, best_holder_rtt_ms))` when a warming
    /// proxy is prepended; `None` when the list is just the holders.
    warming_lead: Option<(PublicKey, f64, f64)>,
    /// Each holder's [`decdn_protocol::Coverage`] (#1506), keyed by `node_id`.
    /// Proxy-warming candidates never appear here — they are non-holders by
    /// definition, so a lookup miss on them (and on any node this map
    /// otherwise has no entry for) means "no measured coverage", which the
    /// multi-source lane builder treats as a full holder rather than as a gap
    /// in the data.
    coverage_by_node: HashMap<PublicKey, decdn_protocol::Coverage>,
}

/// A non-holder's node, to pull the blob through. Its region hint is left out:
/// ADR 037 § Client selection policy: latency-driven proxy preference ranks by
/// measured RTT only, so a spoofed region never rides along. Its registry
/// addresses are kept, so its lane dials directly (ADR 001 § Node Discovery).
pub(crate) fn pull_through_node(c: &discovery::WarmingCandidate) -> NodeCandidate {
    NodeCandidate {
        node_id: c.node_id,
        operator: c.operator,
        region_hint: None,
        multiaddrs: c.multiaddrs.clone(),
    }
}

/// Assemble the failover order (#1174, ADR 037 § Client selection policy) from
/// the verified `holders` and the `non_holders` — asked nodes that
/// answered a signed `NotFound`.
///
/// The holders form the backbone, in the order they answered, and, absent
/// proxy warming, the whole list. Nothing ranks them here: the acquire loop
/// gives a free lane to the nearest waiting holder, and a holder that answers
/// first is already the nearer one in most cases. When
/// warming is enabled and the best holder is distant, the non-holders that
/// beat it by the margin are PREPENDED nearest first, so the request routes
/// through the nearest one (it serves via window-paced pull-through and
/// becomes the first regional copy) and falls over through the remaining
/// proxies to the direct holder. Proxies rank on RTT only; never a gamble (an
/// empty proxy order leaves the list as just the holders).
///
/// When `holders` is empty the blob is cache-cold — its normal first-fetch
/// state, since every object is born origin-only with zero cache holders
/// (#1911). The order is then the `non_holders`, nearest RTT first, as real
/// pull-through serve targets: a node serves an authorized miss from its own
/// origin (or node-to-node) even when its cache store misses. This fallback is
/// independent of proxy warming — it is how a caching network bootstraps cold
/// content, not a latency optimization — so it applies whether warming is on
/// or off. `warming_lead` and `coverage_by_node` are both empty here, since no
/// holder answered.
///
/// Beside a holder, each non-holder that warming does not pick goes to
/// [`FailoverOrder::standbys`], apart from the order: the fetch pays one only
/// when no holder can serve.
pub(crate) fn failover_order(
    holders: &[discovery::DiscoveredHolder],
    non_holders: &[discovery::WarmingCandidate],
    warming: ProxyWarmingParams,
) -> FailoverOrder {
    let mut nearest = non_holders.iter().collect::<Vec<_>>();
    nearest.sort_by(|a, b| a.rtt_ms.total_cmp(&b.rtt_ms));
    if holders.is_empty() {
        return FailoverOrder {
            order: nearest.into_iter().map(pull_through_node).collect(),
            standbys: Vec::new(),
            warming_lead: None,
            coverage_by_node: HashMap::new(),
        };
    }
    // Each holder's coverage, for the multi-source lane builder (#1506).
    let coverage_by_node: HashMap<PublicKey, decdn_protocol::Coverage> = holders
        .iter()
        .map(|h| (h.candidate.node_id, h.coverage.clone()))
        .collect();
    let best_holder_rtt = holders
        .iter()
        .map(|h| h.rtt_ms)
        .fold(f64::INFINITY, f64::min);
    let proxy_order = if warming.enabled {
        discovery::proxy_warming_order(
            best_holder_rtt,
            warming.rtt_threshold_ms,
            warming.margin_ms,
            non_holders,
        )
    } else {
        Vec::new()
    };
    let warming_lead = proxy_order
        .first()
        .map(|nearest| (nearest.node_id, nearest.rtt_ms, best_holder_rtt));
    let proxies: Vec<NodeCandidate> = proxy_order.iter().copied().map(pull_through_node).collect();
    let standbys = nearest
        .into_iter()
        .filter(|c| proxies.iter().all(|proxy| proxy.node_id != c.node_id))
        .map(pull_through_node)
        .collect();
    let order = proxies
        .into_iter()
        .chain(holders.iter().map(|h| h.candidate.clone()))
        .collect();
    FailoverOrder {
        order,
        standbys,
        warming_lead,
        coverage_by_node,
    }
}

/// Auto-discover the failover order to fetch `hash` from (#936): read the
/// active set from `OperatorRegistry`, take a random, region-first sample of
/// [`discovery::SELECT_K`] candidates, and [`open_and_order`] them. Returns the
/// ordered candidate list `fetch` tries in turn (#1174).
async fn discover_provider(
    (chain, site): (&ChainConfig, &PullSite),
    relay_hint: Option<&RelayUrl>,
    hash: [u8; 32],
    opts: &DiscoveryOptions,
    open: OpenOpts<'_>,
) -> anyhow::Result<ResolvedTargets> {
    let mark_round_start = || {
        if let Some(marks) = open.marks {
            marks.discovery_started();
        }
    };
    // Open-less fast path: when the store already holds enough fresh,
    // unsuppressed candidates, skip the discovery round entirely and rank
    // by the store's own EWMA latency. Each lane then opens with
    // pull-through. Falls through to the bootstrap + open path whenever the
    // store can't back a full candidate set — never a new failure mode, only
    // a possible extra round.
    let peer_store = crate::PeerStore::open(&site.data_dir);
    let store_cfg = crate::StoreConfig::default();
    if !opts.rediscover
        && let Some(targets) = store_fast_path(
            &peer_store,
            &store_cfg,
            opts.max_sources,
            open.spec.max_rate_per_mb,
            now_secs(),
        )
    {
        return Ok(targets);
    }
    // Registry read-skip (identity-fresh, latency-stale): when the store still
    // holds enough recently-confirmed identities, build the candidate set from
    // them and open each for a fresh RTT, issuing NO `getParticipatingNodes`.
    // This decouples "skip the registry read" (bounded by the 24h identity
    // horizon) from "skip the round" (bounded by the 10-min latency TTL, the
    // fast path above). Falls through to the registry read when too few
    // identities are fresh. `--rediscover` forces the read (checked above
    // alongside the fast path).
    if !opts.rediscover {
        let cached = Registry::new(
            identity_fresh_candidates(&peer_store, &store_cfg, now_secs()),
            Provenance::IdentityFresh,
        );
        let selected = cached.allowed(site, discovery::SELECT_K);
        if selected.len() >= store_cfg.min_fresh_candidates {
            let stream_dom = operator_registry_domain(
                chain.governance.chain_id,
                chain.governance.operator_registry,
            );
            mark_round_start();
            // The fetch files the answers' stats once its lanes have run
            // ([`ResolvedTargets::answers`]). It never files identity, which
            // refreshes only on a real registry read: an `upsert_identity` here
            // would "confirm" identity against the store itself, reset
            // `identity_seen_at_secs`, and keep the 24h refresh horizon from
            // ever expiring.
            return open_and_order(
                &selected,
                relay_hint,
                hash,
                open.spec,
                opts.proxy_warming,
                &stream_dom,
            )
            .await;
        }
    }
    let selected = read_registry(chain, site, opts.registry_timeout)
        .await?
        .allowed(site, discovery::SELECT_K);
    let stream_dom = operator_registry_domain(
        chain.governance.chain_id,
        chain.governance.operator_registry,
    );
    mark_round_start();
    // Identity is harvested ONLY against a live registry read, and
    // `resolve_bootstrap` already does that: on a `Bootstrap::Live` read it
    // upserts+prunes identity for every returned node. So the fetch files the
    // answers' stats only, once its lanes have run
    // ([`ResolvedTargets::answers`]), and never identity. Two reasons:
    //   - On the `Bootstrap::Cached` outage path the returned peer set (`all`) IS
    //     the store's own surviving identities; re-`upsert_identity`-ing them would
    //     "confirm" identity against the store itself and reset
    //     `identity_seen_at_secs` — contradicting its meaning ("last confirmed
    //     against the registry") and keeping a departed node from ever becoming
    //     `identity_prunable` while outages recur.
    //   - On the live path it would be a redundant second identity write over
    //     what `resolve_bootstrap` already wrote.
    open_and_order(
        &selected,
        relay_hint,
        hash,
        open.spec,
        opts.proxy_warming,
        &stream_dom,
    )
    .await
}

/// Build an open-less [`ResolvedTargets`] straight from the peer store: rank
/// every [`crate::PeerRecord::selectable`] record whose stored price is within
/// `max_rate_per_mb` by its EWMA `latency_ms` (ascending, `None` sorts last),
/// project each back to a [`NodeCandidate`], and admit per-operator via
/// [`discovery::admit_sources`]. Returns `None` when fewer than
/// `cfg.min_fresh_candidates` records are selectable, or when admission still
/// leaves the set below that floor — either way the caller falls back to a
/// discovery round. Takes no connection, so it structurally opens nothing:
/// each lane opens its own stream.
fn store_fast_path(
    store: &crate::PeerStore,
    cfg: &crate::StoreConfig,
    max_sources: usize,
    max_rate_per_mb: u64,
    now_secs: u64,
) -> Option<ResolvedTargets> {
    // Require BOTH a fresh, unsuppressed latency sample AND a non-prunable
    // identity — symmetric with `resolve_bootstrap`'s outage-fallback filter. A
    // stats-only placeholder that `record_sample` created for an unknown peer
    // carries `identity_seen_at_secs == 0`, so it is always
    // `identity_prunable`. A latency sample lands only under the operator a
    // verified answer recovered to, so a row that claims another operator's
    // node never qualifies here; each lane still pays only the operator its
    // stream's answer recovers to.
    let mut fresh: Vec<_> = store
        .load_all()
        .into_iter()
        .filter(|r| r.selectable(now_secs, cfg) && !r.identity_prunable(now_secs, cfg))
        .filter(|r| r.rate_per_mb.is_none_or(|rate| rate <= max_rate_per_mb))
        .collect();
    if fresh.len() < cfg.min_fresh_candidates {
        return None;
    }
    fresh.sort_by(|a, b| {
        a.latency_ms
            .unwrap_or(f64::MAX)
            .total_cmp(&b.latency_ms.unwrap_or(f64::MAX))
    });
    let ordered: Vec<NodeCandidate> = fresh.iter().map(crate::PeerRecord::as_candidate).collect();
    let candidates = discovery::admit_sources(ordered, max_sources);
    if candidates.len() < cfg.min_fresh_candidates {
        return None;
    }
    Some(ResolvedTargets {
        candidates,
        ..ResolvedTargets::none()
    })
}

/// Gather the cached peers whose identity is fresh enough to build a candidate
/// set from without re-reading the registry: identity confirmed within
/// [`crate::StoreConfig::identity_refresh_secs`], not
/// failure-suppressed, and not past the prune horizon. Latency freshness is NOT
/// required — this is exactly the identity-fresh/latency-stale case that
/// `store_fast_path` rejects; the caller opens on these records for a fresh
/// RTT. Returns them projected to [`NodeCandidate`], unranked (the round orders
/// them); empty when none qualify, letting the caller fall through to the
/// registry read. A bundle pull reads its run-wide candidate list from the same
/// set.
pub fn identity_fresh_candidates(
    store: &crate::PeerStore,
    cfg: &crate::StoreConfig,
    now_secs: u64,
) -> Vec<NodeCandidate> {
    store
        .load_all()
        .into_iter()
        .filter(|r| {
            r.identity_fresh(now_secs, cfg)
                && !r.identity_prunable(now_secs, cfg)
                && !r.failure_suppressed(now_secs, cfg)
        })
        .map(|r| r.as_candidate())
        .collect()
}

/// Where a [`Registry`] list came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Provenance {
    /// A live read of the `OperatorRegistry`.
    Live,
    /// The peer store's identity-fresh records, which stand in for a live
    /// read. The list can be empty.
    IdentityFresh,
    /// The registry-outage fallback ([`discovery::Bootstrap::Cached`]), which
    /// the region allowlist leaves alone: the client is already down to what
    /// the peer store kept, and narrowing that further by region risks
    /// starving the fetch.
    OutageFallback,
}

/// A discovery's candidate list, and where it came from.
#[derive(Debug, Clone)]
pub(crate) struct Registry {
    /// The candidate nodes.
    nodes: Vec<NodeCandidate>,
    /// Where `nodes` came from.
    provenance: Provenance,
}

impl Registry {
    /// The list `nodes`, which came from `provenance`.
    pub(crate) const fn new(nodes: Vec<NodeCandidate>, provenance: Provenance) -> Self {
        Self { nodes, provenance }
    }

    /// The candidate nodes.
    #[cfg(test)]
    pub(crate) fn nodes(&self) -> &[NodeCandidate] {
        &self.nodes
    }

    /// Whether the list is the registry-outage fallback
    /// ([`Provenance::OutageFallback`]).
    pub(crate) fn is_outage_fallback(&self) -> bool {
        self.provenance == Provenance::OutageFallback
    }

    /// At most `k` of the list, same-region nodes first, kept to
    /// `site.region_allowlist` with the widening rule ([`select_up_to`]); a
    /// cached-outage list ignores the allowlist.
    pub(crate) fn allowed(&self, site: &PullSite, k: usize) -> Vec<NodeCandidate> {
        let allow: &[decdn_protocol::Region] = if self.is_outage_fallback() {
            &[]
        } else {
            site.region_allowlist.as_slice()
        };
        select_up_to(
            self.nodes.clone(),
            site.region.as_deref(),
            allow,
            &crate::StoreConfig::default(),
            k,
        )
    }
}

/// Read the `OperatorRegistry` of `chain` once, bounded by `timeout`,
/// falling back to the peer store's surviving identities on an outage
/// ([`discovery::bootstrap_nodes`]). A degraded read is logged at `warn`: the
/// client returns the provenance rather than logging it, and a silently stale
/// peer list is exactly what the operator needs told.
///
/// # Errors
///
/// The registry read fails with no usable peer store, or the registry lists
/// no node.
pub(crate) async fn read_registry(
    chain: &ChainConfig,
    site: &PullSite,
    timeout: Duration,
) -> anyhow::Result<Registry> {
    let operator_registry = chain.governance.operator_registry;
    let bootstrap = discovery::bootstrap_nodes(
        &chain.governance.rpc_url,
        operator_registry,
        &site.data_dir,
        timeout,
    )
    .await?;
    if let Some(warning) = bootstrap.warning() {
        tracing::warn!("{warning}");
    }
    let provenance = if matches!(bootstrap, discovery::Bootstrap::Cached { .. }) {
        Provenance::OutageFallback
    } else {
        Provenance::Live
    };
    let nodes = bootstrap.into_peers();
    if nodes.is_empty() {
        anyhow::bail!("no active nodes in the OperatorRegistry at {operator_registry}");
    }
    Ok(Registry::new(nodes, provenance))
}

/// Region-filter a candidate set to at most `k`, then progressively widen: a
/// too-thin region allowlist must never starve the fetch, so re-run unfiltered
/// over the same set when the filtered pool falls below the store's freshness
/// floor. Shared by every [`Registry::allowed`] (a single fetch, a bundle
/// pull's per-entry sample and its rate hints, and a price census, the last
/// two with `usize::MAX`), so every caller ranks identically.
pub(crate) fn select_up_to(
    candidates: Vec<NodeCandidate>,
    region: Option<&str>,
    allow: &[decdn_protocol::Region],
    cfg: &crate::StoreConfig,
    k: usize,
) -> Vec<NodeCandidate> {
    // Only a non-empty allowlist can trigger the widening re-run, so keep the
    // unfiltered copy only in that case — the common empty-allowlist path (no
    // filtering, no widening possible) does no extra allocation.
    let widen_fallback = (!allow.is_empty()).then(|| candidates.clone());
    let selected = discovery::select_candidates_filtered(candidates, region, k, allow);
    if let Some(widened) = widen_fallback
        && selected.len() < cfg.min_fresh_candidates
    {
        return discovery::select_candidates_filtered(widened, region, k, &[]);
    }
    selected
}

/// Persist a discovery session's identity + answer stats off the fetch's
/// critical path: `upsert_identity` for every registry candidate (whether or
/// not it was asked), `record_sample` for each answer's [`Sample`] under the
/// operator the answer recovered to, `record_failure` for each `refuted`
/// row's operator, then `prune_and_cap` to bound store growth. Never awaited
/// on the fetch path — the returned handle exists so tests can await it for
/// determinism.
pub(crate) fn spawn_harvest(
    data_dir: &Path,
    registry: Vec<NodeCandidate>,
    samples: Vec<Sample>,
    refuted: Vec<Address>,
) -> tokio::task::JoinHandle<()> {
    let dir = data_dir.to_path_buf();
    tokio::spawn(async move {
        let store = crate::PeerStore::open(&dir);
        let cfg = crate::StoreConfig::default();
        let now = now_secs();
        harvest(&store, &registry, samples, now, &cfg);
        for operator in refuted {
            if let Err(e) = store.record_failure(&operator, now) {
                tracing::debug!(%operator, "could not record a refuted row in the peer store: {e:#}");
            }
        }
    })
}

/// How many per-peer record writes one [`harvest`] made, and how many failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct HarvestTally {
    /// Identity and sample writes attempted.
    writes: usize,
    /// Of those, the writes the store refused.
    failed: usize,
}

/// The body of [`spawn_harvest`]. Answer samples are the only input to the
/// peer store's latency ranking, so a refused write is logged, not dropped:
/// each one at `debug` with its peer, and once at `warn` when the store
/// refuses every record write, because the ranking then stays frozen.
fn harvest(
    store: &crate::PeerStore,
    registry: &[NodeCandidate],
    samples: Vec<Sample>,
    now: u64,
    cfg: &crate::StoreConfig,
) -> HarvestTally {
    let mut tally = HarvestTally {
        writes: 0,
        failed: 0,
    };
    let mut file = |operator: &Address, what: &str, written: anyhow::Result<()>| {
        tally.writes = tally.writes.saturating_add(1);
        if let Err(e) = written {
            tally.failed = tally.failed.saturating_add(1);
            tracing::debug!(%operator, "could not record {what} in the peer store: {e:#}");
        }
    };
    for cand in registry {
        file(
            &cand.operator,
            "an identity",
            store.upsert_identity(cand, now),
        );
    }
    for (node_id, rtt_ms, rate, operator) in samples {
        let written = store.record_sample(operator, &node_id, rtt_ms, rate, now, cfg);
        file(&operator, "an answer sample", written);
    }
    if let Err(e) = store.prune_and_cap(now, cfg) {
        tracing::debug!("could not prune the peer store: {e:#}");
    }
    if tally.writes > 0 && tally.failed == tally.writes {
        tracing::warn!(
            writes = tally.writes,
            "the peer store refused every write of this discovery round; \
             its latency ranking stays at its last state"
        );
    }
    tally
}

/// Seconds since the Unix epoch, saturating to 0 on a clock before the epoch
/// (never on this platform in practice) rather than panicking.
pub fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// A holder resolution that only the user's configuration can fix: a missing
/// `operator_registry_address`, a malformed `--node-id`, or answers whose
/// signatures do not recover.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct ResolveConfigFault(pub String);

/// The holders a command starts from. A resolution the configuration breaks
/// ([`ResolveConfigFault`]) ends the command, unless the fetch
/// `asks_origins` ([`ChainConfig::asks_origins`]): one node can cause the
/// fault, so the fetch then starts with no holder, and ends with the fault
/// only if its discovery meets it too and the origins do not serve either. Any
/// other failure, such as a sole holder that is down at start, starts with no
/// holder: the acquire loop then discovers with backoff under the stop policy. A
/// round that found only nodes above the price limit starts with those. Once its
/// own discovery finds no other source, the fetch ends with
/// [`crate::PriceAboveLimit`], or with [`crate::NoSourceHasBlob`] when each of
/// them lacks the blob.
///
/// # Errors
///
/// A [`ResolveConfigFault`] of a fetch that asks no origins.
pub fn holders_or_none(
    resolved: anyhow::Result<ResolvedTargets>,
    asks_origins: bool,
) -> anyhow::Result<ResolvedTargets> {
    let err = match resolved {
        Ok(targets) => return Ok(targets),
        Err(err) => err,
    };
    if err.downcast_ref::<ResolveConfigFault>().is_some() && !asks_origins {
        return Err(err);
    }
    tracing::warn!(
        error = %decdn_common::redact::sanitize_err_chain(&err),
        "no holder resolved yet; the fetch keeps looking"
    );
    Ok(ResolvedTargets {
        over_limit: NoServeTarget::over_limit_of(&err),
        ..ResolvedTargets::none()
    })
}

/// The holders a command starts from, for a caller that ends at once when
/// no node holds the blob: a public gateway, whose request holds a pull slot
/// for as long as its fetch looks. A round in which every node that answered
/// refused with a signed `NotFound` ends with [`crate::NoSourceHasBlob`]:
/// each such node also asked its own upstream and found no provider (ADR 005
/// § Pull-through), whatever its price. Any failure of the resolution ends the
/// command with that failure: so does a round in which no node within the price
/// limit is a source, because each one declined or gave no usable answer. It is
/// [`crate::PriceAboveLimit`] when a node above the limit may have the blob, and
/// no second round runs. A round with a holder, a partial holder or an
/// `Unfunded` answer within the limit starts the fetch, and so does a `NotFound`
/// within it beside an answer that is no miss.
///
/// # Errors
///
/// [`crate::NoSourceHasBlob`] when every answer was a signed `NotFound`, or
/// the resolution's own error.
pub fn holders_or_end(
    resolved: anyhow::Result<ResolvedTargets>,
) -> anyhow::Result<ResolvedTargets> {
    match resolved {
        Ok(targets) if !targets.holds_none => Ok(targets),
        Err(err) if !NoServeTarget::is_miss(&err) => Err(err),
        Ok(_) | Err(_) => Err(anyhow::Error::new(crate::NoSourceHasBlob)),
    }
}

/// [`resolve_target_node`] for a caller that ends at once when no node holds
/// the blob ([`holders_or_end`]). Before it ends, a fetch that names a
/// namespace asks the namespace's origins (ADR 012 § Origin fallback).
///
/// # Errors
///
/// As [`holders_or_end`], once the origins do not serve either. The error
/// says what the origins answered ([`crate::OriginsNote`]). It is
/// [`crate::NoSourceHasBlob`] only when no origin has the blob or will serve
/// it: origins that could not be read, or that may hold it and cannot serve
/// now, leave open whether the blob exists. Beside an origin that lacks the
/// blob, an answer that never came or did not verify counts as none. It is
/// [`crate::PriceAboveLimit`] when a node or an origin above the price limit
/// does not say that it lacks the blob. What else kept the nodes from serving is
/// then its cause.
pub async fn resolve_or_end(
    opts: &DiscoveryOptions,
    (chain, site): (&ChainConfig, &PullSite),
    relays: &[RelayUrl],
    hash: [u8; 32],
    open: OpenOpts<'_>,
) -> anyhow::Result<ResolvedTargets> {
    let resolved = resolve_target_node(opts, (chain, site), relays, hash, open).await;
    let err = match holders_or_end(resolved) {
        Ok(targets) => return Ok(targets),
        Err(err) => err,
    };
    if !crate::origins::wanted(open.spec.namespace_id, opts.pinned.is_some()) {
        return Err(err);
    }
    let Some(origin_assignment) = chain.governance.origin_assignment else {
        return Err(err.context(crate::OriginsNote::NotConfigured));
    };
    let missing = err.downcast_ref::<crate::NoSourceHasBlob>().is_some();
    let nodes_said = decdn_common::redact::sanitize_err_chain(&err);
    if missing {
        tracing::debug!(error = %nodes_said, "no node holds the blob");
    } else {
        tracing::warn!(error = %nodes_said, "no node resolved");
    }
    let round =
        crate::origins::ask_origins(chain, origin_assignment, relays.first(), hash, open.spec)
            .await;
    let note = crate::OriginsNote::Round(round.note);
    match round.outcome {
        OriginOutcome::Targets(mut targets) if !targets.holds_none => {
            if targets.size_hint.is_none() {
                targets.size_hint = open.known_size;
            }
            Ok(*targets)
        }
        OriginOutcome::NoneCan if !round.over_limit.is_empty() && !round.holds_none => {
            // The nodes may have quoted above the limit too. Their price leaves
            // the cause: the lowest of all is the error's.
            let nodes = NoServeTarget::over_limit_of(&err);
            let lowest = lowest_price(&[nodes, round.over_limit].concat());
            let cause = NoServeTarget::with_over_limit(err, Vec::new());
            Err(match lowest {
                Some(lowest) if missing => anyhow::Error::new(lowest).context(note),
                Some(lowest) => cause.context(lowest).context(note),
                None => cause.context(note),
            })
        }
        OriginOutcome::NoneCan | OriginOutcome::Unread { .. } if missing && !round.holds_none => {
            Err(anyhow::anyhow!("no asked node holds the blob").context(note))
        }
        _ => Err(err.context(note)),
    }
}

/// The ordered holder list plus what discovery learned about each holder.
pub struct ResolvedTargets {
    /// The candidates, in failover order (#1174).
    pub(crate) candidates: Vec<NodeCandidate>,
    /// The nodes that stand by, nearest first ([`FailoverOrder::standbys`]).
    /// The candidates alone decide a price estimate and the payment pool of a
    /// pass.
    pub(crate) standbys: Vec<NodeCandidate>,
    /// Each holder's [`decdn_protocol::Coverage`] (#1506), keyed by `node_id` —
    /// what a holder's lane is planned against instead of assuming every
    /// candidate is a full holder. Empty on the pinned `--node-id` path: a
    /// pinned node is a full holder whatever it answers, and a lookup miss
    /// there (as everywhere else) reads as "no measured coverage", a full
    /// holder. This map, `samples`, `opened` and `pool_hints` are keyed by
    /// node: several registry rows may claim one node, but only the row whose
    /// operator the node's answer recovers to yields a holder, a sample or a
    /// stream, so each node key names one confirmed operator.
    pub(crate) coverage_by_node: HashMap<PublicKey, decdn_protocol::Coverage>,
    /// `(node_id, rtt_ms, rate_per_mb, operator)` for each node whose answer
    /// verified in this round, the RTT read as the answer arrived.
    pub(crate) samples: Vec<Sample>,
    /// Each verified answer's sample with the connection it came on. The
    /// fetch reads each connection's path RTT again once its lanes have run,
    /// and files that RTT in the peer store, so a lane's traffic has had time
    /// to select the direct path (`LaneSources::file_answers`).
    pub(crate) answers: Vec<Answer>,
    /// The one candidate is the `--node-id` the user pinned. It counts as a
    /// holder, as a node that answers `ok` does.
    pub(crate) pinned: bool,
    /// The blob size the nearest holder proved
    /// ([`discovery::DiscoveredHolder::total_bytes`]), or else a size an earlier fetch
    /// proved or verified ([`OpenOpts::known_size`]). `None` when nothing was
    /// asked and no size is known (the peer-store fast path, a pinned
    /// rediscovery), when no holder stated it, or when a pinned `--node-id`'s
    /// open failed or was refused.
    pub(crate) size_hint: Option<crate::ProvenSize>,
    /// The opens a discovery round left pending. Empty on every other path.
    pub(crate) late: LateSlot,
    /// The streams of the holders that served the span, keyed by node: the
    /// fetch pays on the winner's and cancels the rest. Empty when no holder
    /// served the span, and on the fast path.
    pub(crate) opened: OpenedSlot,
    /// Each answering node's `payment_pools` hint, keyed by `node_id`: the
    /// `PaymentPool` contracts it accepts. A node with no entry gave no hint,
    /// or was not opened ([`crate::pool_route::PoolRoute::choose`]).
    pub(crate) pool_hints: HashMap<PublicKey, Vec<decdn_protocol::PoolAccount>>,
    /// The operators of the registry rows this round's answers refuted
    /// ([`OpenOutcome::Refuted`]): the fetch records a failure against each in
    /// the peer store.
    pub(crate) refuted: Vec<Address>,
    /// The nodes above the payer's price limit: sources the fetch knows and
    /// never pays ([`crate::Holder::over_limit`]).
    pub(crate) over_limit: Vec<OverLimit>,
    /// How the asked nodes that answered as no source dropped out of the round,
    /// before it returned. All zero on every path that asked no node.
    pub(crate) dropouts: Dropouts,
    /// Every node that answered this round refused with a signed `NotFound`
    /// that names no held block ([`holders_or_end`]). `false` on every path
    /// that asked no node.
    pub(crate) holds_none: bool,
    /// The candidates are the namespace's origins, asked because no
    /// participating node serves the blob: each is a last resort
    /// ([`crate::SourceRole::Origin`]), and none enters the peer store.
    pub(crate) last_resort: bool,
}

impl std::fmt::Debug for ResolvedTargets {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResolvedTargets")
            .field("candidates", &self.candidates.len())
            .field("standbys", &self.standbys.len())
            .field("pinned", &self.pinned)
            .field("size_hint", &self.size_hint)
            .field("opened", &self.opened.len())
            .finish_non_exhaustive()
    }
}

impl ResolvedTargets {
    /// No candidate, and nothing learned.
    pub(crate) fn none() -> Self {
        Self {
            candidates: Vec::new(),
            standbys: Vec::new(),
            coverage_by_node: HashMap::new(),
            samples: Vec::new(),
            answers: Vec::new(),
            pinned: false,
            size_hint: None,
            late: LateSlot::default(),
            opened: OpenedSlot::default(),
            pool_hints: HashMap::new(),
            refuted: Vec::new(),
            over_limit: Vec::new(),
            dropouts: Dropouts::default(),
            holds_none: false,
            last_resort: false,
        }
    }

    /// These targets as an origin round's, its late answers included
    /// ([`Self::last_resort`]). An origin that lacks the blob beside one that
    /// holds it is left out: a standby is a node, which comes before every
    /// origin. The round's answers are dropped, so none reaches the peer store,
    /// whose fast path would pick the origin before any node.
    pub(crate) fn into_last_resort(mut self) -> Self {
        self.standbys.clear();
        self.answers.clear();
        if let Some(late) = self.late.take() {
            self.late = LateSlot::new(LateOpens {
                last_resort: true,
                ..late
            });
        }
        self.last_resort = true;
        self
    }

    /// The blob size the resolve proved, or `None` when nothing proved one
    /// (see the `size_hint` field).
    #[doc(hidden)]
    #[must_use]
    pub const fn size_hint(&self) -> Option<crate::ProvenSize> {
        self.size_hint
    }

    /// The payment pool of a fetch's first pass over these holders: the
    /// first pool of `passes`' route that one of them is routed to
    /// ([`crate::pool_route::PoolPasses::first`]).
    #[must_use]
    pub fn first_pass(
        &self,
        passes: &crate::pool_route::PoolPasses,
    ) -> decdn_incentive::Deployment {
        passes.first(
            self.candidates
                .iter()
                .map(|c| self.pool_hints.get(&c.node_id).map(Vec::as_slice)),
        )
    }

    /// Each candidate's signed per-MiB rate and operator, in failover order:
    /// the ones its answer in this resolve signed, else the ones the peer
    /// store last recorded for it ([`crate::quote::store_rate`]). A candidate
    /// with neither is left out. `decdn get` prints its estimate from these
    /// before the pull starts (#2600).
    #[doc(hidden)]
    #[must_use]
    pub fn rate_hints(&self, store: &crate::PeerStore) -> Vec<crate::quote::RateHint> {
        self.candidates
            .iter()
            .filter_map(|c| {
                let (rate_per_mb, provider) = self
                    .samples
                    .iter()
                    .find(|(node_id, _, _, _)| *node_id == c.node_id)
                    .map(|&(_, _, rate, operator)| (rate, operator))
                    .or_else(|| {
                        crate::quote::store_rate(store, c, now_secs())
                            .map(|(_, rate, operator)| (rate, operator))
                    })?;
                Some(crate::quote::RateHint {
                    provider,
                    rate_per_mb,
                })
            })
            .collect()
    }
}

/// The one candidate of a pinned `--node-id` whose answer recovered to
/// `operator` (`Address::ZERO` when no answer has verified, which makes no
/// holder), with no size. [`open_pinned`] fills in the size its open proves.
pub(crate) fn pinned_targets(node_id: PublicKey, operator: Address) -> ResolvedTargets {
    ResolvedTargets {
        candidates: vec![NodeCandidate {
            node_id,
            operator,
            region_hint: None,
            // A `--node-id`-pinned target takes its direct address from
            // `--addr` at the dial site, not from the registry.
            multiaddrs: Bytes::new(),
        }],
        // A pinned node is a full holder whatever it answers, so it has no
        // coverage here. A pinned fetch harvests no peer-store sample, and the
        // node is asked again on a refusal.
        pinned: true,
        ..ResolvedTargets::none()
    }
}

/// Resolve the holders to fetch from (#1174): the pinned node as the one
/// holder, with the size its open proves as the fetch's size, or
/// auto-discovery (#936) when nothing is pinned, in failover order. Each
/// holder's provider is the operator its node's answer recovered to. The acquire loop stripes
/// across them; a set that goes stale is refreshed by a later discovery with
/// [`DiscoveryOptions::rediscover`] forced, which reads the registry rather
/// than the peer store. `open` says where the round's start is recorded and
/// what each open sends.
///
/// # Errors
///
/// A [`ResolveConfigFault`] when every answer fails its verification; any
/// other error when no asked node can serve the blob.
pub async fn resolve_target_node(
    opts: &DiscoveryOptions,
    (chain, site): (&ChainConfig, &PullSite),
    relays: &[RelayUrl],
    hash: [u8; 32],
    open: OpenOpts<'_>,
) -> anyhow::Result<ResolvedTargets> {
    // The pinned open names the operator the node's lane pays and reads a
    // proven size; it is no reachability pre-check: a failed open ends
    // nothing, and a rediscovery asks the node again. The endpoint is
    // discovery-enabled, so a node id resolves through its discovery and
    // default relays even with no direct address or configured relay. A
    // pinned node is its own only holder: a fault cools it and the fetch
    // waits for it to return.
    if let Some(pinned) = opts.pinned {
        let known = open.known_size;
        let mut targets = open_pinned(
            chain,
            relays.first().cloned(),
            pinned,
            Address::ZERO,
            hash,
            open,
        )
        .await;
        if targets.size_hint.is_none() {
            targets.size_hint = known;
        }
        return Ok(targets);
    }

    chain.verify().await?;
    // `--timeout-ms` bounds the registry read (#1349): its retry schedule alone
    // can burn 36 s, far past a `decdn get --timeout-ms 5000` cap.
    //
    // The bound is applied INSIDE `bootstrap_nodes` (around the read alone)
    // rather than wrapped around discovery from out here. Wrapping from out
    // here also cancels the peer-store fallback of ADR 012 § Bootstrap
    // Procedure, step 4,
    // so a client with a usable peer store would be handed a hard failure
    // instead of the degraded-but-working fetch the store exists to provide.
    let mut order = discover_provider((chain, site), relays.first(), hash, opts, open).await?;
    if order.size_hint.is_none() {
        order.size_hint = open.known_size;
    }
    if !order.candidates.is_empty() {
        // A header event, then one event per candidate — the log-side shape of
        // the previous per-line stderr listing.
        tracing::info!("discovered {} node(s):", order.candidates.len());
        for c in &order.candidates {
            tracing::info!(
                "  * {} / {} / {}",
                c.region_hint.as_ref().map_or("??", |r| r.as_str()),
                node_id_tail(&c.node_id),
                short_address(&c.operator),
            );
        }
    }
    Ok(order)
}

/// Last 4 hex characters of a node id, for a compact operator-facing listing.
///
/// The full 64-hex id is unwieldy in a per-line summary; the tail is enough to
/// tell candidates apart at a glance. Falls back to the full string only if it
/// is somehow shorter than 4 characters (it never is for a `PublicKey`).
fn node_id_tail(node_id: &PublicKey) -> String {
    let s = node_id.to_string();
    s.get(s.len().saturating_sub(4)..).unwrap_or(&s).to_owned()
}

/// Shorten an Ethereum address to `0x` + first 4 + `...` + last 4 hex
/// characters (e.g. `0xa43d...fdCe`), preserving the checksummed casing.
///
/// Returns the full string unchanged if it is unexpectedly short.
fn short_address(addr: &Address) -> String {
    let s = addr.to_string();
    match (s.get(..6), s.get(s.len().saturating_sub(4)..)) {
        (Some(head), Some(tail)) if s.len() > 10 => format!("{head}...{tail}"),
        _ => s,
    }
}

/// The pinned node as a candidate and its dial target, with its `--addr` as
/// a direct address when given.
pub(crate) fn pinned_target(
    pinned: PinnedNode,
    relay: Option<RelayUrl>,
) -> (NodeCandidate, EndpointAddr) {
    let cand = NodeCandidate {
        node_id: pinned.node_id,
        operator: Address::ZERO,
        region_hint: None,
        multiaddrs: Bytes::new(),
    };
    let mut target = candidate_target(&cand, relay);
    if let Some(addr) = pinned.addr {
        target = target.with_ip_addr(addr);
    }
    (cand, target)
}

/// The pinned node as its own only holder, opened for the fetch's first leg
/// (`open.spec.span`): the operator its answer recovers to is the provider
/// its lane pays, the size its answer proves is the fetch's size, and its
/// stream is the first leg's, which the fetch adopts. An answer the node
/// refuses still names the operator, and the lane asks the node again. An
/// open that fails or does not verify (a timeout, an unreachable node, a
/// clock refusal) names no operator, and neither does a quote above the price
/// limit, which makes the node a source the fetch never pays
/// ([`ResolvedTargets::over_limit`]) in place of a holder. After a failed open
/// the node keeps `known`, the operator an earlier verified answer named, and stays the
/// holder. With `known` zero (no earlier answer) it makes no holder, and the
/// fetch's next rediscovery opens the node again. Only a new answer that
/// recovers to another operator replaces `known`.
pub(crate) async fn open_pinned(
    chain: &ChainConfig,
    relay: Option<RelayUrl>,
    pinned: PinnedNode,
    known: Address,
    hash: [u8; 32],
    open: OpenOpts<'_>,
) -> ResolvedTargets {
    let (cand, target) = pinned_target(pinned, relay);
    if let Some(marks) = open.marks {
        marks.discovery_started();
    }
    let started = std::time::Instant::now();
    let stream_dom = operator_registry_domain(
        chain.governance.chain_id,
        chain.governance.operator_registry,
    );
    let res = crate::discovery_open(
        open.spec.conns,
        &target,
        open.spec.ctx,
        &stream_dom,
        hash,
        open.spec.namespace_id,
        open.spec.span,
        Duration::from_millis(SELECT_OPEN_TIMEOUT_MS),
    )
    .await;
    log_open_result(&cand, &res, started);
    let (outcome, opened) = classify_open(&cand, res, open.spec.max_rate_per_mb);
    if matches!(
        outcome,
        OpenOutcome::NonHolder(..) | OpenOutcome::Unfunded(..)
    ) {
        tracing::info!(
            node = %pinned.node_id,
            "the pinned node did not serve this blob at its open; the lane asks it again"
        );
    }
    let operator = match &outcome {
        OpenOutcome::Holder(holder, _) => holder.candidate.operator,
        OpenOutcome::NonHolder(candidate, _) | OpenOutcome::Unfunded(candidate, _) => {
            candidate.operator
        }
        OpenOutcome::OverCeiling(_) => Address::ZERO,
        _ => known,
    };
    let mut targets = pinned_targets(pinned.node_id, operator);
    targets.size_hint = answered_size_hint(&outcome);
    targets.dropouts.asked = 1;
    targets.dropouts.count(&outcome);
    if let OpenOutcome::OverCeiling(node) = &outcome {
        targets.over_limit.push(*node);
    }
    if let Some(opened) = opened {
        targets.opened = OpenedSlot::new(HashMap::from([(pinned.node_id, opened)]));
    }
    let hint = match outcome {
        OpenOutcome::Holder(holder, _) => holder.payment_pools,
        OpenOutcome::NonHolder(candidate, _) | OpenOutcome::Unfunded(candidate, _) => {
            candidate.payment_pools
        }
        _ => None,
    };
    if let Some(hint) = hint {
        targets.pool_hints.insert(pinned.node_id, hint);
    }
    targets
}

/// The size an outcome offers as the fetch's size: the size a holder proves
/// in an answer that verifies, else none.
const fn answered_size_hint(outcome: &OpenOutcome) -> Option<crate::ProvenSize> {
    match outcome {
        OpenOutcome::Holder(holder, _) => holder.total_bytes,
        _ => None,
    }
}

/// Build a dial target for a discovered candidate: its `node_id`, an optional
/// relay hint, and its registry multiaddrs as direct-address hints (ADR 001 §
/// Node Discovery). See [`crate::lanes::lane_target`] for why both ride the first packet.
pub(crate) fn candidate_target(cand: &NodeCandidate, relay: Option<RelayUrl>) -> EndpointAddr {
    let mut target = EndpointAddr::new(cand.node_id);
    if let Some(url) = relay {
        target = target.with_relay_url(url);
    }
    discovery::with_dial_addrs(target, cand)
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic
)]
mod tests;

/// Discovery fixtures shared by the target and source tests.
#[cfg(test)]
pub(crate) mod tests_support;
