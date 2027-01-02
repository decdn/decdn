//! The sources of one blob (ADR 039 § Source set and selection).
//!
//! A `SourceSet` holds every provider known to hold the blob, the lane built
//! for each, and when each may be tried again. It never drops a source: a
//! delivery fault cools it (in the command-wide [`PeerHealth`]), a price
//! refusal parks it until the deposit rises, and a lane-build or discovery
//! error backs off and retries. A partial holder that keeps refusing ranges
//! outside its coverage is barred from pull-through and serves only the
//! blocks it covers. A source that declines this fetch is excluded for this
//! blob. A refusal never ends a fetch on its own (ADR 039 §Failure handling):
//! the fetch ends when every known source declined it, or on a unanimous
//! verdict after a fresh discovery found nothing new: every known source is
//! priced out (funding needed), or every one says it does not hold the blob,
//! declined it, or is barred from the only work left (not-found). When no known
//! source can serve and one above the payer's price limit may have the blob, the
//! fetch ends with its price ([`crate::PriceAboveLimit`]) instead, after at most
//! two looks.
//!
//! A node that answered discovery with `NotFound` or `Unfunded` while another
//! node within the price limit holds the blob is a standby ([`SourceRole::Standby`]): a source that
//! starts only when no holder can. An origin of the blob's namespace
//! ([`SourceRole::Origin`]) starts only when no node can, and a fetch that can
//! ask origins does not end before it asked them.
//!
//! The state is synchronous. The acquire loop runs the `connect` and `discover`
//! futures itself, so lanes keep streaming while a lane builds or discovery
//! runs.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use alloy::primitives::{Address, U256};
use decdn_protocol::client::{StreamError, VoucherRejectReason};
use decdn_protocol::{Coverage, byte_range_blocks};
use tokio::time::{Duration, Instant};
use tokio_util::sync::CancellationToken;

use crate::UpstreamRefused;
use crate::fault::{Fault, LaneBuildFault, classify};
use crate::health::PeerHealth;
use crate::refused_blocks::RefusedBlocks;
use crate::source::{BlobSource, SourceFuture, SourceStream};
use crate::streamer::StreamCandidate;

/// The first wait before a failed lane build is retried.
pub(crate) const BUILD_RETRY_BASE: Duration = Duration::from_secs(1);
/// The longest wait before a failed lane build is retried.
pub(crate) const BUILD_RETRY_CAP: Duration = Duration::from_secs(30);
/// The failed lane builds in a row at which the retry wait reaches
/// [`BUILD_RETRY_CAP`]. From this count on, a build failure logs at warn.
pub(crate) const BUILD_RETRY_WARN_AT: u32 = 6;
/// The first wait between discoveries.
pub(crate) const DISCOVERY_BASE: Duration = Duration::from_secs(5);
/// The longest wait between discoveries.
pub(crate) const DISCOVERY_CAP: Duration = Duration::from_mins(5);

/// One provider that holds (part of) the blob.
#[derive(Debug, Clone)]
pub struct Holder {
    /// The provider's on-chain address: the payment lane's payee and the key
    /// of its health.
    pub provider: Address,
    /// The blocks it serves: its advertised coverage less any block dropped
    /// after repeated refusals inside it, or
    /// `None` for the whole blob.
    pub coverage: Option<Coverage>,
    /// The holder's place in the start order: lower starts first, among the
    /// ordinary sources and among the standbys ([`SourceRole::Standby`]). The caller
    /// ranks: the CLI passes the measured round-trip time in milliseconds,
    /// raised where needed so the holders start in failover order, and the
    /// node passes its admission order: the handshake's holder first, then
    /// selection-score order, then each holder a rediscovery found.
    pub rank: f64,
    /// Whether a discovery answer reported that this provider holds the blob. A discovered
    /// holder is never marked absent: on the wire a `NotFound` also means load
    /// shed, a per-signer cap, or a pool the node cannot confirm yet. To a
    /// whole holder it is a delivery fault only. A partial holder's counts
    /// toward dropping the refused blocks from its coverage (inside it) or
    /// barring it from pull-through (outside it), each for a while. A provider discovery did not report as a holder (a
    /// pull-through or proxy-warming target) counts as absent after
    /// [`ABSENT_AFTER_NOT_FOUND`] such answers with no verified byte between
    /// them. On a provider above the payer's price limit ([`Self::over_limit`]),
    /// `false` says that its answer names no block of the blob, so its price
    /// gets the payer nothing.
    pub discovered_holder: bool,
    /// What the provider is to the fetch, which says when it may start.
    pub role: SourceRole,
    /// The price a discovery answer of this provider signed, when it is above
    /// the payer's limit: a source the fetch knows and never pays. It starts
    /// only after a later discovery answer within the limit. Once every source
    /// has left, the fetch names the lowest such price of those that may have
    /// the blob ([`crate::PriceAboveLimit`]).
    pub over_limit: Option<crate::PriceAboveLimit>,
}

/// What a source is to the fetch: the order in which the set starts it (ADR
/// 039 § Failure handling, ADR 012 § Origin fallback).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SourceRole {
    /// An ordinary node: it starts first.
    Node,
    /// A node whose answer names no block of the blob (`NotFound`, or
    /// `Unfunded`, which does not say), known beside a node that holds it. It
    /// serves by pull-through, which makes one more copy, so it starts only
    /// when no other node runs, builds, can start, or waits for a stream
    /// permit or a build retry, one standby at a time. A node that waits for
    /// funds holds it back too, once the fetch can add them. Once started it
    /// is paid as any source is. A later answer that makes the provider a
    /// [`Self::Node`] replaces this record, and a standby record never
    /// replaces another one.
    Standby,
    /// An origin of the blob's namespace, asked because no participating node
    /// serves the blob. It starts only while no node can take the work, a
    /// standby included. An operator the fetch already knows as a node stays
    /// one.
    Origin,
}

/// The range a lane held when it faulted ([`SourceSet::record_fault`]).
///
/// A lane picks a range, and a peer's steal can then trim its end to the
/// split. `offset` and `len` are the range the lane held when it faulted,
/// after any trim: the stolen tail belongs to the stealer, and the lane
/// never fetches it. `picked_offset` and `picked_len` are the range as the
/// lane picked it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[doc(hidden)]
pub struct LaneRange {
    /// The held range's first byte.
    pub offset: u64,
    /// The held range's length in bytes, after any steal trimmed its end.
    pub len: u64,
    /// The first byte of the range as the lane picked it.
    pub picked_offset: u64,
    /// The length in bytes of the range as the lane picked it. A steal
    /// leaves it longer than `len`.
    pub picked_len: u64,
    /// The bytes of the held range that the lane made present before the
    /// fault, each byte once: a byte a leg delivered again, after a heal or
    /// in an owed span, counts once, and a byte the store held at the pick
    /// does not count. A verified span the lane did not pay for counts: the
    /// store holds it, and the lane bills it when it runs again.
    pub landed: u64,
    /// The verified bytes the lane's legs reported, a byte delivered again
    /// counted each time. Not zero means the provider sent the lane verified
    /// bytes, even when they were all bytes the store held.
    pub verified: u64,
    /// The missing bytes of the held range that the fault put back in the
    /// queue: what the other lanes still fetch. For a range the store held
    /// no byte of at the pick, `landed` and `requeued` add up to `len`.
    pub requeued: u64,
    /// The piece that faulted starts at or past the blob's proven end. A
    /// `NotFound` for such a piece is an overshoot refusal: it cools the
    /// provider and never counts toward marking it absent
    /// ([`ABSENT_AFTER_NOT_FOUND`]).
    pub past_end: bool,
    /// The range as the lane picked it holds a chunk outside the coverage of
    /// the lane: the lane took it for its node to serve that part by
    /// pull-through, as a pending chunk no running lane covers or as what a
    /// slow source had left. A `NotFound` for such a range from a discovered
    /// partial holder counts toward barring that holder from pull-through
    /// ([`SourceSet::no_pull_through`]).
    ///
    /// Only a lane built with measured coverage can hold an uncovered range.
    /// A lane built without it (a pinned holder, or a provider discovery did
    /// not report as a holder) covers the whole blob, so this is always
    /// `false` there, and `false` never says that the node holds the range.
    pub uncovered: bool,
}

/// How many `NotFound` answers in a row, with no verified byte between them,
/// mark a provider that is not a discovered holder as absent. The same count of
/// `NotFound` answers for ranges outside a discovered partial holder's coverage
/// bars it from pull-through ([`SourceSet::no_pull_through`]), and for one
/// block inside it drops that block from its coverage for a while.
pub const ABSENT_AFTER_NOT_FOUND: u32 = 3;

/// How long a bar from pull-through set by `NotFound` answers lasts. A node
/// also answers `NotFound` when it sheds miss load or its chain view is stale,
/// so the bar ends after the longest cooldown and the holder takes one
/// uncovered range again as a trial. It is also how long a block dropped from
/// a partial holder's coverage stays out, and the quiet time after which a
/// block's count of covered refusals starts again.
pub(crate) const PULL_THROUGH_BAR: Duration = crate::health::COOL_CAP;

impl Holder {
    /// Whether the provider is above the payer's price limit and lacks the blob:
    /// no price gets the blob from it.
    pub(crate) const fn misses_above_limit(&self) -> bool {
        self.over_limit.is_some() && !self.discovered_holder
    }
}

/// Where a [`SourceSet`] finds holders and builds their lanes.
#[doc(hidden)]
pub trait SourceProvider: Send + Sync {
    /// The paid source a built lane fetches from.
    type Source: BlobSource;

    /// Find the current holders of `hash` and open them.
    fn discover(&self, hash: [u8; 32]) -> SourceFuture<'_, Vec<Holder>>;

    /// Whether the set may ask the origins of the blob's namespace once no
    /// other source can serve it ([`Self::discover_origins`]). `false`, the
    /// default, is a provider with no such fallback.
    fn has_origins(&self) -> bool {
        false
    }

    /// Find the origins of the blob's namespace and open them. The set takes
    /// each returned holder as a [`SourceRole::Origin`]. Origins that were
    /// asked and do not serve are an empty list. An error says that they could
    /// not be asked: the set asks again after its next discovery.
    fn discover_origins(&self, _hash: [u8; 32]) -> SourceFuture<'_, Vec<Holder>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    /// What a failed fetch says about the origins: what the last origin round
    /// found, or why none ran. `None` adds nothing.
    fn origins_note(&self) -> Option<crate::OriginsNote> {
        None
    }

    /// Whether a node, or an origin, that the last completed round asked gave no
    /// answer: a round of [`Self::discover`] or [`Self::discover_origins`] that
    /// returned `Ok`. A round that returns before every asked node answered
    /// leaves the rest to [`Self::arrivals`], and this says what those did once
    /// that stream ends. Such a node may hold the blob at a price within the
    /// payer's limit, so a fetch whose known sources are all above the limit
    /// looks once more before it ends. `false`, the default, is a provider that
    /// hears from every node it asks.
    fn unheard(&self) -> bool {
        false
    }

    /// What a price error says of the nodes that the last round of
    /// [`Self::discover`] asked and that gave neither a price nor a miss, late
    /// ones included. `None`, the default, adds nothing.
    fn round_note(&self) -> Option<String> {
        None
    }

    /// Whether a source this provider found is paid through another payment
    /// pool, in a pass of the fetch still to come. A set that no source can
    /// serve then ends, so that pass starts. `false`, the default, is a
    /// provider with one pass.
    fn routed_elsewhere(&self) -> bool {
        false
    }

    /// Holders found after the set started, pushed as they are found. The
    /// stream ends when no more will come. The first open and the acquire loop
    /// each take it when they start and after each discovery. While it is
    /// open, they ask for no discovery and end no fetch as exhausted. A
    /// stream dropped before its end leaves the holders still to come for the
    /// next call. `None`, the default, is a provider with nothing to push.
    fn arrivals(&self) -> Option<SourceStream<'_, Holder>> {
        None
    }

    /// Build the paid lane to `holder`. An error here is chain-side: the set
    /// retries it later and never blames the holder.
    ///
    /// `ended` fires once the fetch the build serves has ended: the lane
    /// would never run. A build that reaches its `openPool` or `topUp` after
    /// it fires sends none, and one queued on the open or `topUp` lock ends
    /// at once. One already inside a send (its nonce read, its submit) or
    /// past it runs to its receipt.
    fn connect<'a>(
        &'a self,
        holder: &'a Holder,
        ended: &'a CancellationToken,
    ) -> SourceFuture<'a, StreamCandidate<Self::Source>>;

    /// The lane to `provider` that this provider built before the set, for
    /// the next start of `provider` to take with no
    /// [`connect`](Self::connect). The acquire loop starts such a lane in the
    /// pass that starts its provider, before it polls any build, so its first
    /// plan is made for that lane alone: the lane that answered a fetch's size
    /// open takes the first leg its pull is primed for. `None`, the default,
    /// is a provider that holds no such lane.
    fn built(&self, _provider: Address) -> Option<StreamCandidate<Self::Source>> {
        None
    }

    /// Called once for each lane outcome of `holder`'s: each worker that
    /// verified bytes and ended without a fault, and each lane fault the set
    /// records, with its [`crate::Verdict`]. A caller that scores its sources
    /// reads who is at fault from the verdict's cause
    /// ([`crate::Cause::blames_source`]). The set reads the returned action
    /// only for a fault of the [`crate::Fault::Source`] class that is not a
    /// decline: [`OutcomeAction::Hold`] holds the source off for a time the
    /// provider sets, and [`OutcomeAction::Drop`] takes it out of this fetch.
    fn on_outcome(&self, _holder: &Holder, _outcome: LaneOutcome<'_>) -> OutcomeAction {
        OutcomeAction::Keep
    }
}

/// What a [`SourceProvider::on_outcome`] asks of the set after a source
/// fault that is not a decline. A decline (a clock refusal, a quote above the
/// rate ceiling, a rejection of this side's voucher) always takes the set's
/// own handling, so a fetch that every source declines ends naming why
/// ([`NoNodeWillServe`]).
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutcomeAction {
    /// The set's own handling: a faulted source cools, and is asked again.
    Keep,
    /// The source stays in this fetch, and no start reaches it for this
    /// long. The set counts no fault against it: its cooldown streak stays,
    /// and its `NotFound` answers count toward no absence and no coverage
    /// drop.
    Hold(Duration),
    /// A source fault takes the source out of this fetch. The set looks for
    /// other sources, and ends with [`NoSourceHasBlob`] once a discovery
    /// finds none.
    Drop,
}

/// One lane outcome, reported to [`SourceProvider::on_outcome`].
#[doc(hidden)]
#[derive(Debug, Clone, Copy)]
pub enum LaneOutcome<'a> {
    /// A lane worker verified `bytes` (a byte delivered again counted each
    /// time) over `elapsed`.
    Delivered {
        /// The verified bytes.
        bytes: u64,
        /// The worker's run time.
        elapsed: Duration,
    },
    /// A lane faulted with `err`, judged as `verdict`.
    Failed {
        /// The lane's error.
        err: &'a anyhow::Error,
        /// The one judgement of it.
        verdict: crate::Verdict,
    },
}

impl<P: SourceProvider> SourceProvider for &P {
    type Source = P::Source;

    fn discover(&self, hash: [u8; 32]) -> SourceFuture<'_, Vec<Holder>> {
        (**self).discover(hash)
    }

    fn has_origins(&self) -> bool {
        (**self).has_origins()
    }

    fn discover_origins(&self, hash: [u8; 32]) -> SourceFuture<'_, Vec<Holder>> {
        (**self).discover_origins(hash)
    }

    fn origins_note(&self) -> Option<crate::OriginsNote> {
        (**self).origins_note()
    }

    fn unheard(&self) -> bool {
        (**self).unheard()
    }

    fn round_note(&self) -> Option<String> {
        (**self).round_note()
    }

    fn routed_elsewhere(&self) -> bool {
        (**self).routed_elsewhere()
    }

    fn arrivals(&self) -> Option<SourceStream<'_, Holder>> {
        (**self).arrivals()
    }

    fn connect<'a>(
        &'a self,
        holder: &'a Holder,
        ended: &'a CancellationToken,
    ) -> SourceFuture<'a, StreamCandidate<Self::Source>> {
        (**self).connect(holder, ended)
    }

    fn built(&self, provider: Address) -> Option<StreamCandidate<Self::Source>> {
        (**self).built(provider)
    }

    fn on_outcome(&self, holder: &Holder, outcome: LaneOutcome<'_>) -> OutcomeAction {
        (**self).on_outcome(holder, outcome)
    }
}

/// Funding needed: no known source serves at the pool's current funding, a
/// fresh discovery found no other source, and no funding recovery step could
/// raise the deposit (ADR 003 § Funding recovery).
#[derive(Debug, thiserror::Error)]
#[error("funding needed: no provider serves at the pool's deposit of {deposit} (micro-USDC)")]
pub struct NoAffordableSource {
    /// The pool deposit every source refused at.
    pub deposit: U256,
}

/// Every known source says it does not hold the blob, and a fresh discovery
/// found no other holder. The acquire loop raises it as context on the last
/// refusal that marked a source absent, so the error chain also holds that
/// [`UpstreamRefused`].
#[derive(Debug, thiserror::Error)]
#[error("no provider holds this blob; check the hash")]
#[cfg_attr(not(feature = "test-util"), non_exhaustive)]
pub struct NoSourceHasBlob;

/// Why one source declined this fetch (ADR 005 §Open-time refusal classes).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeclineReason {
    /// The node refused the stream `Declined`.
    Refused,
    /// The node rejected this client's voucher mid-stream for a reason no
    /// watermark bundle heals, and that is not a funding reason.
    Voucher(VoucherRejectReason),
    /// The node refused this client's request timestamp
    /// (`APP_ERR_TIMESTAMP_SKEW`): its clock and this machine's differ by more
    /// than 30 seconds.
    ClockSkew,
    /// The node asks for more than the payer's price limit. The client refused
    /// it unpaid, and a higher `max_rate_per_mb` admits it.
    AboveLimit {
        /// The price per MB the node signed.
        quoted: u64,
        /// The payer's price limit.
        limit: u64,
    },
    /// The node quoted a stream above its first verified quote in this fetch,
    /// though within the payer's price limit ([`crate::RateCeiling`]). The
    /// client refused the stream unpaid. A new fetch takes the new price.
    AboveFirstQuote {
        /// The price per MB the node signed.
        quoted: u64,
        /// The node's first quote in the fetch.
        first_quote: u64,
    },
}

impl DeclineReason {
    /// Why the client refused a stream with `refused`.
    const fn of_rate(refused: &crate::RateAboveCeiling) -> Self {
        let quoted = refused.quoted_rate_per_mb();
        if refused.is_above_limit() {
            Self::AboveLimit {
                quoted,
                limit: refused.ceiling_rate_per_mb(),
            }
        } else {
            Self::AboveFirstQuote {
                quoted,
                first_quote: refused.ceiling_rate_per_mb(),
            }
        }
    }

    /// The price of a node above the payer's limit.
    const fn above_limit(self) -> Option<crate::PriceAboveLimit> {
        match self {
            Self::AboveLimit { quoted, limit } => Some(crate::PriceAboveLimit {
                lowest_quote: quoted,
                limit,
            }),
            Self::Refused | Self::Voucher(_) | Self::ClockSkew | Self::AboveFirstQuote { .. } => {
                None
            }
        }
    }
}

/// Every known source declined this fetch (ADR 039 §Failure handling), the
/// standbys and origins that lack the blob left out ([`SourceRole`]). With no
/// such source and no origin to ask, the fetch ends at once, without a fresh
/// discovery, unless a source asks for more than the payer's price limit
/// ([`crate::PriceAboveLimit`], which the error then carries as context).
/// `reasons` are the reasons the client collected, each once, in the order it first saw them.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[cfg_attr(not(feature = "test-util"), non_exhaustive)]
pub struct NoNodeWillServe {
    /// The reasons the sources declined, each once.
    pub reasons: Vec<DeclineReason>,
}

/// Context on a [`crate::GaveUp`]: why sources declined the fetch before it
/// stopped. The sources left made no progress, and the reasons can be what the
/// caller has to fix.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[cfg_attr(not(feature = "test-util"), non_exhaustive)]
pub struct SourcesDeclined {
    /// The reasons sources declined, each once.
    pub reasons: Vec<DeclineReason>,
}

impl std::fmt::Display for SourcesDeclined {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("nodes left this fetch: ")?;
        for (i, reason) in self.reasons.iter().enumerate() {
            if i > 0 {
                f.write_str("; ")?;
            }
            match reason {
                DeclineReason::Voucher(reason) => {
                    write!(f, "one rejected this client's vouchers ({reason:?})")?;
                }
                DeclineReason::Refused => f.write_str("one declined the blob")?,
                DeclineReason::ClockSkew => f.write_str(
                    "one refused this machine's request timestamp; check this machine's clock",
                )?,
                DeclineReason::AboveLimit { quoted, limit } => write!(
                    f,
                    "one asks for {quoted} micro-USDC per MB, above max_rate_per_mb of {limit}"
                )?,
                DeclineReason::AboveFirstQuote {
                    quoted,
                    first_quote,
                } => write!(
                    f,
                    "one raised its price from {first_quote} to {quoted} micro-USDC per MB \
                     during the fetch"
                )?,
            }
        }
        Ok(())
    }
}

impl std::fmt::Display for NoNodeWillServe {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let vouchers: Vec<String> = self
            .reasons
            .iter()
            .filter_map(|r| match r {
                DeclineReason::Voucher(reason) => Some(format!("{reason:?}")),
                DeclineReason::Refused
                | DeclineReason::ClockSkew
                | DeclineReason::AboveLimit { .. }
                | DeclineReason::AboveFirstQuote { .. } => None,
            })
            .collect();
        let refused = self.reasons.contains(&DeclineReason::Refused);
        let clock = self.reasons.contains(&DeclineReason::ClockSkew);
        let over_limit = self.reasons.iter().any(|r| r.above_limit().is_some());
        let repriced = self
            .reasons
            .iter()
            .any(|r| matches!(r, DeclineReason::AboveFirstQuote { .. }));
        let only_price = !clock && !refused && vouchers.is_empty();
        if only_price && repriced && !over_limit {
            return f.write_str(
                "no node will serve this at the price it first quoted: every node raised its \
                 price during the fetch; fetch again to take the new prices",
            );
        }
        if only_price && over_limit {
            return f.write_str(if repriced {
                "no node will serve this: every node asks for more than max_rate_per_mb, or \
                 raised its price during the fetch"
            } else {
                "no node will serve this: every node asks for more than max_rate_per_mb"
            });
        }
        if clock && !refused && !over_limit && !repriced && vouchers.is_empty() {
            return f.write_str(
                "no node will serve this: every node refused this machine's request timestamp \
                 as more than 30 seconds from its clock; check this machine's clock",
            );
        }
        match (refused, vouchers.is_empty()) {
            (_, true) => {
                f.write_str("no node will serve this: every node declined this blob for this fetch")
            }
            (false, false) => write!(
                f,
                "no node will serve this: every node rejected this client's vouchers ({})",
                vouchers.join(", ")
            ),
            (true, false) => write!(
                f,
                "no node will serve this: every node declined this blob or rejected this \
                 client's vouchers ({})",
                vouchers.join(", ")
            ),
        }?;
        if clock {
            f.write_str(
                "; some refused this machine's request timestamp, so check this machine's clock",
            )?;
        }
        if over_limit {
            f.write_str("; some ask for more than max_rate_per_mb")?;
        }
        if repriced {
            f.write_str("; some raised their price during the fetch")?;
        }
        Ok(())
    }
}

/// A backoff that doubles from `base` to `cap`.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Backoff {
    /// When the next try may run.
    pub(crate) next_at: Instant,
    /// The failures in a row so far.
    pub(crate) attempts: u32,
}

impl Backoff {
    /// No failure yet: the next try may run at `now`.
    pub(crate) const fn new(now: Instant) -> Self {
        Self {
            next_at: now,
            attempts: 0,
        }
    }

    /// One more failure at `now`: wait `base`, doubled for each earlier
    /// failure in a row, at most `cap`.
    pub(crate) fn fail(self, now: Instant, base: Duration, cap: Duration) -> Self {
        let attempts = self.attempts.saturating_add(1);
        let wait = base
            .saturating_mul(2u32.saturating_pow(attempts.saturating_sub(1)))
            .min(cap);
        Self {
            next_at: now + wait,
            attempts,
        }
    }
}

/// Whether the last discovery leaves the origins to ask.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OriginTurn {
    /// No discovery ended since the last origin round, or a source served
    /// since.
    Waits,
    /// A discovery ended, and no origin round ran since.
    Due,
    /// The last origin round could not ask the origins. They wait for the next
    /// discovery.
    Unread,
}

/// The sources of one blob.
#[doc(hidden)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "each flag is an independent fact of the last looks"
)]
pub struct SourceSet<'p, P: SourceProvider> {
    provider: &'p P,
    hash: [u8; 32],
    health: Arc<PeerHealth>,
    holders: Vec<Holder>,
    lanes: HashMap<Address, Arc<StreamCandidate<P::Source>>>,
    build_retry: HashMap<Address, Backoff>,
    /// When each built lane that found no free stream may start again
    /// ([`Self::start_refused`]).
    start_retry: HashMap<Address, Instant>,
    absent: HashSet<Address>,
    /// Sources the provider dropped from this fetch after a fault
    /// ([`OutcomeAction::Drop`]). None starts again; once a discovery finds no
    /// other source, the fetch ends as if each lacked the blob.
    dropped: HashSet<Address>,
    /// Each non-holder's `NotFound` answers since its last verified byte.
    not_found: HashMap<Address, u32>,
    /// Each discovered partial holder's `NotFound` answers for ranges outside its
    /// coverage since it last served such a range.
    pull_through_not_found: HashMap<Address, u32>,
    /// When each discovered partial holder last said `NotFound` to a range
    /// outside its coverage. A verified byte outside its coverage clears its
    /// count and bar only when it lands after this, so a worker that ends
    /// late cannot lift a bar set after its byte.
    pull_through_refused_at: HashMap<Address, Instant>,
    /// When each discovered partial holder last served a verified byte outside its
    /// coverage. A `NotFound` for such a range that came before this is stale
    /// and does not count, so the order in which the loop takes worker ends
    /// cannot change the bar. A tie goes to the refusal.
    pull_through_served_at: HashMap<Address, Instant>,
    /// Discovered partial holders that said `NotFound` to
    /// [`ABSENT_AFTER_NOT_FOUND`] ranges outside their coverage, each with
    /// the time its bar ends ([`PULL_THROUGH_BAR`] after the refusal that set
    /// it). Each one serves only the blocks it covers until then.
    no_pull_through: HashMap<Address, Instant>,
    /// Each discovered partial holder's `NotFound` answers for ranges inside its
    /// coverage, counted for every discovery block the refused part of a range
    /// touches ([`RefusedBlocks::refuse`]). A verified byte in the block clears
    /// its count ([`SourceSet::record_covered_served`]), so transient refusals
    /// (load shed, a stale chain view) do not add up. A block refused
    /// [`ABSENT_AFTER_NOT_FOUND`] times is dropped for [`PULL_THROUGH_BAR`]:
    /// the coverage claim for it is likely stale (evicted, or a record wider
    /// than its store), so it leaves the holder's coverage until then,
    /// rediscovery included.
    refused_blocks: HashMap<Address, RefusedBlocks>,
    /// The coverage each holder with a dropped block last advertised: what
    /// its coverage returns to as each drop ends.
    advertised: HashMap<Address, Coverage>,
    /// How many discovery blocks the blob has, by its proven size; `u64::MAX`
    /// before a size is proven. Every coverage in the set ends at it
    /// ([`Self::clip_coverage`]).
    blocks: u64,
    /// How many times in a row each discovered partial holder has been barred
    /// from pull-through. A first bar can come from transient refusals that
    /// also read as `NotFound` (load shed, a stale chain view), so only a
    /// holder barred again after its trial counts as one that cannot serve
    /// the work left.
    pull_through_bars: HashMap<Address, u32>,
    /// Discovered partial holders that refused a range outside their coverage
    /// `Declined` (ADR 005 §Open-time refusal classes), most often for their
    /// cap on bytes held for the blob, which a node applies only to a
    /// pull-through: it holds that much already, so it lands no more. Neither a
    /// verified byte nor a rediscovery lifts this bar for the fetch. Each one
    /// serves only the blocks it covers.
    declined_pull_through: HashSet<Address>,
    /// Every partial holder serves only the blocks it covers
    /// ([`Self::covered_only`]).
    covered_only: bool,
    /// Providers that declined this fetch: other than a partial holder's
    /// pull-through refusal, a `Declined` refusal, or a mid-stream voucher
    /// rejection that no bundle heals and that names no funding reason. None
    /// of them starts again for this blob in this fetch, and a rediscovery
    /// does not lift it (ADR 039 §Failure handling).
    declined: HashSet<Address>,
    /// The reasons the declining providers gave, each once: what the
    /// [`NoNodeWillServe`] stop names.
    decline_reasons: Vec<DeclineReason>,
    /// The refusal that last marked a source absent, barred it from
    /// pull-through or declined the fetch: the cause the
    /// [`NoSourceHasBlob`] stop carries.
    last_absent: Option<UpstreamRefused>,
    discovery: Option<Backoff>,
    /// Bumped each time a source newly joins `absent`, `no_pull_through`,
    /// `declined_pull_through` or `declined`.
    mark_epoch: u64,
    /// The deposit and mark epoch of the last successful discovery. A
    /// unanimous stop needs a discovery at the current pair.
    discovered_at: Option<(U256, u64)>,
    /// The deposit and mark epoch of the last discovery attempt, success or
    /// failure. Gates the unanimous-stop bypass in [`Self::wants_discovery`]
    /// so a failing discovery still backs off instead of spinning.
    looked_at: Option<(U256, u64)>,
    /// A discovery ended and nothing ran since: if it left the set with no
    /// source that can serve, the origins are asked next
    /// ([`Self::wants_origins`]).
    origin_turn: OriginTurn,
    /// An origin round has asked the origins.
    origins_asked: bool,
    /// The configuration fault the last discovery ended with
    /// ([`crate::targets::ResolveConfigFault`]). It ends a set with no holder
    /// once the origins were asked and do not serve either: one node can cause
    /// the fault.
    config_fault: Option<String>,
    /// Why the last discovery failed, when it was neither a round that no node
    /// can serve nor a configuration fault: it asked no node. It is the cause of
    /// a price that ends the fetch.
    failed_look: Option<String>,
    /// The last look left open whether a source sells within the price limit: a
    /// node or an origin gave no answer, or the discovery or the origin round
    /// failed. A look is a discovery, its late answers and the origin round
    /// after it.
    look_open: bool,
    /// The last look is the one more that the set takes, a backoff later, after
    /// a look left that open with a price above the limit known. Whatever it
    /// finds, the price can end the fetch. The two looks are at one mark epoch,
    /// with no verified byte between them.
    second_look: bool,
    /// A source served a verified byte since the last look.
    served_since_look: bool,
}

impl<P: SourceProvider> std::fmt::Debug for SourceSet<'_, P> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SourceSet")
            .field("holders", &self.holders.len())
            .field("lanes", &self.lanes.len())
            .finish_non_exhaustive()
    }
}

impl<'p, P: SourceProvider> SourceSet<'p, P> {
    /// A set over the `holders` the command already resolved for `hash`.
    #[must_use]
    pub fn new(
        provider: &'p P,
        hash: [u8; 32],
        health: Arc<PeerHealth>,
        holders: Vec<Holder>,
    ) -> Self {
        let mut set = Self {
            provider,
            hash,
            health,
            holders: Vec::new(),
            lanes: HashMap::new(),
            build_retry: HashMap::new(),
            start_retry: HashMap::new(),
            absent: HashSet::new(),
            dropped: HashSet::new(),
            not_found: HashMap::new(),
            pull_through_not_found: HashMap::new(),
            pull_through_refused_at: HashMap::new(),
            pull_through_served_at: HashMap::new(),
            no_pull_through: HashMap::new(),
            refused_blocks: HashMap::new(),
            advertised: HashMap::new(),
            blocks: u64::MAX,
            pull_through_bars: HashMap::new(),
            declined_pull_through: HashSet::new(),
            covered_only: false,
            declined: HashSet::new(),
            decline_reasons: Vec::new(),
            last_absent: None,
            discovery: None,
            mark_epoch: 0,
            discovered_at: None,
            looked_at: None,
            origin_turn: OriginTurn::Waits,
            origins_asked: false,
            config_fault: None,
            failed_look: None,
            look_open: false,
            second_look: false,
            served_since_look: false,
        };
        set.merge(holders);
        set
    }

    /// Bar every partial holder from pull-through: each serves only the
    /// blocks it covers, and a range no holder covers waits for a discovery
    /// that finds one. A node's miss pull runs so: a partial holder asked
    /// for a block it lacks runs a miss pull of its own, and two partial
    /// holders could then pull the blob from each other.
    #[must_use]
    pub const fn covered_only(mut self) -> Self {
        self.covered_only = true;
        self
    }

    /// Cut every coverage in the set, and each one that joins later, to the
    /// blob's `blocks` discovery blocks. An answer's coverage is unsigned, and a
    /// refusal proves no size, so it may name blocks past the blob's end.
    pub(crate) fn clip_coverage(&mut self, blocks: u64) {
        self.blocks = blocks;
        let blob = Coverage::full(blocks);
        let held = self.holders.iter_mut().filter_map(|h| h.coverage.as_mut());
        for coverage in held.chain(self.advertised.values_mut()) {
            *coverage = coverage.intersection(&blob);
        }
    }

    /// The provider seam, borrowed for as long as the set's provider lives, so
    /// the acquire loop can run its futures while it mutates the set.
    #[must_use]
    pub const fn provider(&self) -> &'p P {
        self.provider
    }

    /// The blob these sources hold.
    #[must_use]
    pub const fn hash(&self) -> [u8; 32] {
        self.hash
    }

    /// The command-wide health the set records into.
    #[must_use]
    pub const fn health(&self) -> &Arc<PeerHealth> {
        &self.health
    }

    /// Every known holder: the starting ones and those discovery added.
    #[must_use]
    pub fn holders(&self) -> &[Holder] {
        &self.holders
    }

    /// The known holder for `provider`.
    #[must_use]
    pub fn holder(&self, provider: Address) -> Option<&Holder> {
        self.holders.iter().find(|h| h.provider == provider)
    }

    /// The nearest source that may start now and is not already `running`,
    /// every node before any origin of last resort, and standbys left out
    /// ([`Self::next_standby`]). A caller that gets an origin starts it only
    /// when no standby can start. A source that declined this fetch never
    /// starts again.
    #[must_use]
    pub fn next_to_start(
        &self,
        now: Instant,
        deposit: U256,
        running: &HashSet<Address>,
    ) -> Option<Holder> {
        self.nearest(false, now, deposit, running)
    }

    /// The nearest standby ([`SourceRole::Standby`]) that may start now and is not
    /// in `held_off`, or `None` while another node comes before every
    /// standby: one that has work (`has_work`), did not leave the fetch, and
    /// does not cool after a fault. So a node that waits to build or start
    /// its lane again comes first, and so does one that waits for the node to
    /// see a new deposit. One that waits for a higher deposit comes first too,
    /// unless no funding recovery step can come: the step comes only once
    /// every such source is priced out ([`Self::top_up_first`]) and the
    /// origins were asked, so the standby would wait for nothing. An origin
    /// of last resort never comes before a standby, nor does a source in
    /// `resting`, which gave its work away below the speed target. That one can
    /// serve, so no funding recovery step comes while it rests. The caller
    /// asks only while no source runs or builds.
    pub(crate) fn next_standby(
        &self,
        now: Instant,
        deposit: U256,
        held_off: &HashSet<Address>,
        resting: &HashSet<Address>,
        has_work: impl Fn(&Holder) -> bool,
    ) -> Option<Holder> {
        let ordinary = || {
            self.holders.iter().filter(|h| {
                h.role != SourceRole::Standby && !self.left_fetch(h.provider) && has_work(h)
            })
        };
        let cools = |h: &Holder| self.health.cools(h.provider, now);
        let priced_out = |h: &Holder| self.is_unaffordable(h.provider, deposit);
        let rests = |h: &Holder| resting.contains(&h.provider);
        let no_step = (self.provider.has_origins() && !self.origins_asked)
            || ordinary().any(|h| match h.role {
                SourceRole::Origin => !cools(h) && !priced_out(h),
                SourceRole::Node | SourceRole::Standby => cools(h) || rests(h),
            });
        let comes_first = |h: &Holder| {
            !(h.role == SourceRole::Origin || rests(h) || cools(h) || no_step && priced_out(h))
        };
        if ordinary().any(comes_first) {
            return None;
        }
        self.nearest(true, now, deposit, held_off)
    }

    /// The nearest source that may start now and is not `busy`: a standby
    /// when `standby`, else an ordinary source.
    fn nearest(
        &self,
        standby: bool,
        now: Instant,
        deposit: U256,
        busy: &HashSet<Address>,
    ) -> Option<Holder> {
        self.startable(now, deposit, busy)
            .filter(|h| (h.role == SourceRole::Standby) == standby)
            .min_by(|a, b| {
                let is_origin = |h: &Holder| h.role == SourceRole::Origin;
                is_origin(a)
                    .cmp(&is_origin(b))
                    .then(a.rank.total_cmp(&b.rank))
            })
            .cloned()
    }

    /// Every source that may start now and is not `busy`.
    pub(crate) fn startable(
        &self,
        now: Instant,
        deposit: U256,
        busy: &HashSet<Address>,
    ) -> impl Iterator<Item = &Holder> {
        self.holders
            .iter()
            .filter(|h| !busy.contains(&h.provider))
            .filter(|h| h.over_limit.is_none())
            .filter(|h| !self.declined.contains(&h.provider))
            .filter(|h| !self.dropped.contains(&h.provider))
            .filter(move |h| {
                self.build_retry
                    .get(&h.provider)
                    .is_none_or(|b| now >= b.next_at)
            })
            .filter(move |h| {
                self.start_retry
                    .get(&h.provider)
                    .is_none_or(|at| now >= *at)
            })
            .filter(move |h| self.health.usable(h.provider, now, deposit))
    }

    /// Whether `provider` is an origin of last resort.
    #[must_use]
    pub fn is_last_resort(&self, provider: Address) -> bool {
        self.holder(provider)
            .is_some_and(|h| h.role == SourceRole::Origin)
    }

    /// Whether some node may still take any work, so an origin waits: it is
    /// `active`, or it is usable and waits only on this side (a lane build to
    /// retry, a stream permit). A standby counts as any node does. A node
    /// barred from pull-through does not count: it may be unable to take the
    /// work left.
    #[must_use]
    pub fn nodes_in_play(&self, now: Instant, deposit: U256, active: &HashSet<Address>) -> bool {
        self.holders.iter().any(|h| {
            h.role != SourceRole::Origin
                && !self.no_pull_through(h.provider)
                && (active.contains(&h.provider)
                    || (self.retries_start(h.provider)
                        && self.can_serve_now(h.provider, now, deposit)))
        })
    }

    /// Whether `provider` is still in this fetch and neither cooling nor
    /// priced out.
    fn can_serve_now(&self, provider: Address, now: Instant, deposit: U256) -> bool {
        !self.left_fetch(provider) && self.health.usable(provider, now, deposit)
    }

    /// Whether to ask the origins now (ADR 012 § Origin fallback). The caller
    /// asks this only while no lane runs or builds and no discovery answer is
    /// pending. It holds when no known source, standbys included, can serve
    /// the work left, whatever each one's reason (it refused,
    /// it cools after a fault or a stall, it is priced out), and a discovery
    /// has just ended without changing that. A source that waits only on this
    /// side can serve, and one in `no_work` cannot: none of the work left is
    /// work it may take.
    #[must_use]
    pub fn wants_origins(
        &mut self,
        now: Instant,
        deposit: U256,
        only_uncovered_left: bool,
        no_work: &HashSet<Address>,
    ) -> bool {
        if !self.provider.has_origins() {
            return false;
        }
        let one_can_serve = self.holders.iter().any(|h| {
            self.can_serve_now(h.provider, now, deposit) && !no_work.contains(&h.provider)
        });
        if one_can_serve {
            self.origins_not_due();
            return false;
        }
        // A price refusal waits for the discovery backoff at a deposit and mark
        // epoch that already had a discovery.
        self.origin_turn == OriginTurn::Due
            || (!self.origins_asked
                && self.origin_turn == OriginTurn::Waits
                && self.discovered_at == Some((deposit, self.mark_epoch))
                && (self.all_excluded(deposit, only_uncovered_left)
                    || self.all_item_marked(only_uncovered_left)))
    }

    /// A lane runs or builds, so the last discovery no longer speaks for the
    /// set: the origins wait for the next one.
    pub const fn origins_not_due(&mut self) {
        if matches!(self.origin_turn, OriginTurn::Due) {
            self.origin_turn = OriginTurn::Waits;
        }
    }

    /// Record an origin round's result. Its holders join as origins. An error
    /// is a round that could not ask them, so they still wait to be asked
    /// after the next discovery.
    pub fn origins_done(&mut self, found: anyhow::Result<Vec<Holder>>) {
        self.origin_turn = OriginTurn::Waits;
        match found {
            Ok(mut holders) => {
                self.origins_asked = true;
                for holder in &mut holders {
                    holder.role = SourceRole::Origin;
                }
                self.merge(holders);
                self.look_open |= self.provider.unheard();
            }
            Err(err) => {
                self.look_open = true;
                tracing::debug!(
                    error = %decdn_common::redact::sanitize_err_chain(&err),
                    "could not ask the origins; the fetch asks again after its next discovery"
                );
                self.origin_turn = OriginTurn::Unread;
            }
        }
    }

    /// Whether `provider` cools after a fault, or cooled and did not run since.
    fn is_cooling(&self, provider: Address) -> bool {
        matches!(
            self.health.health(provider),
            crate::health::Health::Cooling { .. }
        )
    }

    /// Whether this pass ends for the pass of another payment pool
    /// ([`SourceProvider::routed_elsewhere`]): a discovery found no holder this
    /// pool pays, or only ones above the price limit, or the origins were asked
    /// and every known source left the fetch or cools. A priced-out source keeps
    /// the pass, whose funding recovery step can bring it back.
    fn moves_on(&self) -> bool {
        let none_serves = if self.holders.iter().all(|h| h.over_limit.is_some()) {
            self.looked_at.is_some()
        } else {
            self.origins_asked
                && self
                    .holders
                    .iter()
                    .all(|h| self.left_fetch(h.provider) || self.is_cooling(h.provider))
        };
        none_serves && self.provider.routed_elsewhere()
    }

    /// `err`, a fetch's final error, with what its provider says about the
    /// origins ([`SourceProvider::origins_note`]) as its outermost context
    /// ([`crate::OriginsNote`]).
    #[must_use]
    pub fn with_origins_note(&self, err: anyhow::Error) -> anyhow::Error {
        match self.provider.origins_note() {
            Some(note) => err.context(note),
            None => err,
        }
    }

    /// The lane already built for `provider`.
    #[must_use]
    pub fn cached_lane(&self, provider: Address) -> Option<Arc<StreamCandidate<P::Source>>> {
        self.lanes.get(&provider).cloned()
    }

    /// Take the lane the provider built for `provider` before the set
    /// ([`SourceProvider::built`]) into the set, as a build that just
    /// succeeded. `None` when the provider holds no such lane.
    pub(crate) fn take_built(
        &mut self,
        provider: Address,
    ) -> Option<Arc<StreamCandidate<P::Source>>> {
        let lane = Arc::new(self.provider.built(provider)?);
        self.build_retry.remove(&provider);
        self.lanes.insert(provider, Arc::clone(&lane));
        Some(lane)
    }

    /// Drop every built lane `stale` names, so the next start of its provider
    /// builds a new one. A swapped credential retires the lanes on the old key
    /// this way.
    pub(crate) fn drop_lanes(&mut self, stale: impl Fn(&StreamCandidate<P::Source>) -> bool) {
        self.lanes.retain(|_, lane| !stale(lane));
    }

    /// Take every built lane out of the set, keyed by provider. A caller that
    /// ran [`crate::first_open()`] on this set hands the lanes on to the set its
    /// fetch builds, so the fetch reuses them instead of building them again.
    pub fn take_lanes(&mut self) -> Vec<(Address, Arc<StreamCandidate<P::Source>>)> {
        self.lanes.drain().collect()
    }

    /// Record the result of `connect` for `provider`. A failure schedules a
    /// retry, logs its fault, and comes back as a [`LaneBuildFault`].
    ///
    /// # Errors
    ///
    /// The build error, wrapped in [`LaneBuildFault`].
    pub fn lane_built(
        &mut self,
        provider: Address,
        built: anyhow::Result<StreamCandidate<P::Source>>,
        now: Instant,
    ) -> anyhow::Result<Arc<StreamCandidate<P::Source>>> {
        match built {
            Ok(lane) => {
                self.build_retry.remove(&provider);
                let lane = Arc::new(lane);
                self.lanes.insert(provider, Arc::clone(&lane));
                Ok(lane)
            }
            Err(err) => {
                let prior = self
                    .build_retry
                    .get(&provider)
                    .copied()
                    .unwrap_or(Backoff::new(now));
                let retry = prior.fail(now, BUILD_RETRY_BASE, BUILD_RETRY_CAP);
                self.build_retry.insert(provider, retry);
                let err = anyhow::Error::new(LaneBuildFault(err));
                let failures = retry.attempts;
                let error = decdn_common::redact::sanitize_err_chain(&err);
                // A build fault is chain-side, so one failure logs at debug.
                // At the backoff cap the fault persists, so it logs at warn;
                // the cap holds this line to one per 30 s per provider.
                if failures >= BUILD_RETRY_WARN_AT {
                    tracing::warn!(%provider, failures, %error, "lane build failed");
                } else {
                    tracing::debug!(%provider, failures, %error, "lane build failed");
                }
                Err(err)
            }
        }
    }

    /// Hold `provider`'s built lane back until `until`: it found no free
    /// stream to start again on ([`crate::LaneWiden`]). Unlike a failed
    /// build, the wait does not grow, so the lane starts again soon after a
    /// stream frees. Returns `true` for the first refusal since the lane last
    /// started.
    pub(crate) fn start_refused(&mut self, provider: Address, until: Instant) -> bool {
        self.start_retry.insert(provider, until).is_none()
    }

    /// Clear `provider`'s start hold: its built lane took a stream.
    pub(crate) fn start_taken(&mut self, provider: Address) {
        self.start_retry.remove(&provider);
    }

    /// Whether `provider`'s last lane build or start failed, so nothing says
    /// that its next one works.
    pub(crate) fn retries_start(&self, provider: Address) -> bool {
        self.build_retry.contains_key(&provider) || self.start_retry.contains_key(&provider)
    }

    /// Record a refusal on an extra stream of `provider`'s lane
    /// ([`crate::LaneWiden`]) for `range`, given at `at`, while the lane's own
    /// worker runs or the node is already charged for this outage. The node
    /// does not cool for it. A `NotFound` for a range outside the coverage of
    /// a discovered partial holder counts toward barring it from pull-through,
    /// and a `Declined` refusal or an unhealed voucher rejection declines it
    /// at once, as on its own stream. The scheduler passes only uncovered
    /// ranges here: an extra stream's covered `NotFound` is most often a
    /// load shed.
    pub(crate) fn record_extra_refusal(
        &mut self,
        provider: Address,
        err: &anyhow::Error,
        range: LaneRange,
        at: Instant,
    ) {
        if let Some(reason) = crate::fault::declining_rejection(err) {
            self.record_declined(provider, DeclineReason::Voucher(reason), None);
            return;
        }
        let Some(refused) = err.downcast_ref::<UpstreamRefused>() else {
            return;
        };
        if crate::fault::says_absent(err) && !range.past_end {
            self.record_not_found(provider, refused, Some(&range), at);
        }
        if matches!(refused.error(), StreamError::Declined) {
            self.record_declined(provider, DeclineReason::Refused, Some(refused));
        }
    }

    /// Record the fault `provider`'s lane ended with, and return its class.
    ///
    /// Each fault is logged where it is recorded, at warn for a fault an
    /// operator watches for ([`Fault::Source`], [`Fault::Fatal`]) and at info
    /// for a deposit wait or a chain-side retry (see `Fault::warns`). A source
    /// that gave its work away below the speed target
    /// ([`crate::Cause::BelowTarget`]) is not at fault: its end is logged at
    /// debug without the range, and it is held for the base cooldown. The line
    /// of a fault carries the provider, the blob, the lane's `range` when it held one
    /// (the held range after any steal, the bytes of it that landed and the
    /// bytes it re-queued, and the range as the lane picked it), the error,
    /// and the provider's record in the set when the fault is logged: `discovered_holder` and its
    /// `coverage` as block runs (`whole blob` with none measured, `unknown`
    /// for a provider the set has no record of). A rediscovery can change the record after the lane
    /// started. A fetch that recovers reports no lane fault, so this line is
    /// the record of it.
    pub fn record_fault(
        &mut self,
        provider: Address,
        err: &anyhow::Error,
        range: Option<LaneRange>,
        now: Instant,
        deposit: U256,
    ) -> Fault {
        let mut verdict = crate::fault::verdict(err);
        // A node sends `TIMESTAMP_SKEW` only at admission. One after verified
        // bytes of the range is a node forging the code to dodge attribution.
        if verdict.cause == crate::Cause::TimestampRejected && range.is_some_and(|r| r.verified > 0)
        {
            verdict.cause = crate::Cause::Unreachable;
        }
        let fault = verdict.fault;
        let action = self.holder(provider).map_or(OutcomeAction::Keep, |holder| {
            self.provider
                .on_outcome(holder, LaneOutcome::Failed { err, verdict })
        });
        let below_target = verdict.cause == crate::Cause::BelowTarget;
        if below_target {
            // The loop logged the handover as the work moved.
            tracing::debug!(
                %provider,
                hash = %blake3::Hash::from_bytes(self.hash).to_hex(),
                error = %decdn_common::redact::sanitize_err_chain(err),
                "a source stopped after it gave its work away"
            );
        } else {
            self.log_fault(provider, err, range, fault);
        }
        let left_the_hash = match fault {
            // This client's voucher, not the node's delivery: the node declines
            // this fetch, and its peer-store record keeps no failure stamp.
            // A clock refusal is no fault of the node's delivery either: the
            // usual cause is this machine's clock, which makes every node refuse
            // alike. The node leaves this hash, and its peer-store record keeps
            // no failure stamp. A node sends the code only at admission, before
            // it sends anything, so a refusal after verified bytes landed is a
            // peer forging the code to dodge attribution: `verdict.cause` is
            // then an ordinary source fault. A decline takes this handling
            // whatever the provider asked, so a fetch that every node declines
            // ends naming why.
            Fault::Source if verdict.cause == crate::Cause::TimestampRejected => {
                self.record_declined(provider, DeclineReason::ClockSkew, None)
            }
            // A stream quoted above the node's rate ceiling was refused unpaid.
            // The node leaves this hash for the fetch, and the other sources
            // take its ranges. Its quote is its policy, not a delivery fault,
            // so its peer-store record keeps no failure stamp.
            Fault::Source
                if let Some(above) = err.downcast_ref::<crate::RateAboveCeiling>()
                    && verdict.cause == crate::Cause::RateCeiling =>
            {
                self.record_declined(provider, DeclineReason::of_rate(above), None)
            }
            Fault::Source => match (crate::fault::declining_rejection(err), action) {
                (Some(reason), _) => {
                    self.record_declined(provider, DeclineReason::Voucher(reason), None)
                }
                // The provider dropped the source for this fetch: it leaves the
                // hash, and a fresh discovery looks for other sources.
                (None, OutcomeAction::Drop) => {
                    if self.dropped.insert(provider) {
                        self.mark_epoch = self.mark_epoch.saturating_add(1);
                    }
                    true
                }
                // The provider holds the source off for its own wait, in place
                // of the cooldown a fault earns.
                (None, OutcomeAction::Hold(wait)) => {
                    self.health.hold(provider, now + wait);
                    true
                }
                (None, OutcomeAction::Keep) => {
                    self.record_source_fault(provider, err, range.as_ref(), now)
                }
            },
            Fault::Fatal(_) | Fault::Unaffordable | Fault::Transient => false,
        };
        // A decline scopes to this hash (ADR 005 §Open-time refusal classes).
        // The health is shared across a bundle's entries, so a node that left
        // this hash does not cool for the others. A held source keeps the
        // hold its provider set.
        if !left_the_hash {
            if below_target {
                // No fault of the source: it can serve, so it must not read as
                // one that cools, and its streak stays.
                self.health.hold(provider, now + crate::health::COOL_BASE);
            } else {
                self.health.record(provider, fault, now, deposit);
            }
        }
        fault
    }

    /// Log `fault`, which ended `provider`'s lane or its build
    /// ([`Self::record_fault`]).
    fn log_fault(
        &self,
        provider: Address,
        err: &anyhow::Error,
        range: Option<LaneRange>,
        fault: Fault,
    ) {
        let hash = blake3::Hash::from_bytes(self.hash).to_hex();
        let (discovered_holder, coverage) = self.holder(provider).map_or_else(
            || (false, "unknown".to_owned()),
            |holder| {
                (
                    holder.discovered_holder,
                    holder
                        .coverage
                        .as_ref()
                        .map_or_else(|| "whole blob".to_owned(), crate::scheduler::block_runs),
                )
            },
        );
        if let Some(LaneRange {
            offset,
            len,
            picked_offset,
            picked_len,
            landed,
            verified: _,
            requeued,
            past_end,
            uncovered,
        }) = range
        {
            crate::fault::warn_or_info!(
                fault.warns(),
                %provider,
                %hash,
                offset,
                len,
                landed,
                requeued,
                picked_offset,
                picked_len,
                past_end,
                uncovered,
                discovered_holder,
                %coverage,
                ?fault,
                error = %decdn_common::redact::sanitize_err_chain(err),
                "a lane faulted; its remainder goes to the other lanes"
            );
        } else {
            crate::fault::warn_or_info!(
                fault.warns(),
                %provider,
                %hash,
                discovered_holder,
                %coverage,
                ?fault,
                error = %decdn_common::redact::sanitize_err_chain(err),
                "a source faulted"
            );
        }
    }

    /// Hold `provider` off briefly instead of pricing it out, when `err` is a
    /// funding refusal that arrives while a funding recovery step's top-up
    /// settles ([`crate::RecoveryGate::settling`]): the node's chain watcher
    /// may not have seen the new deposit yet. Returns whether it held the
    /// source; any other fault is the caller's to record.
    pub fn hold_while_settling(
        &mut self,
        provider: Address,
        err: &anyhow::Error,
        now: Instant,
    ) -> bool {
        if classify(err) != Fault::Unaffordable {
            return false;
        }
        tracing::info!(
            %provider,
            hash = %blake3::Hash::from_bytes(self.hash).to_hex(),
            error = %format_args!("{err:#}"),
            "a source refused the pool's funding while a funding recovery step settles; \
             asking it again"
        );
        self.health
            .hold(provider, now + crate::recovery::SETTLE_STEP);
        true
    }

    /// The pool spend the built lanes committed, summed.
    #[must_use]
    pub(crate) fn lanes_spent(&self) -> U256 {
        self.lanes
            .values()
            .map(|lane| lane.ledger.committed().amount)
            .fold(U256::ZERO, U256::saturating_add)
    }

    /// The highest deposit any built lane's pool context holds now. A lane
    /// shares its context with sibling entries through the run's lane
    /// registry, so a sibling's funding recovery step shows here.
    #[must_use]
    pub(crate) fn lanes_deposit(&self) -> U256 {
        self.lanes
            .values()
            .filter_map(|lane| lane.ctx.lock().ok().map(|ctx| ctx.deposit))
            .fold(U256::ZERO, U256::max)
    }

    /// The deposit this set is exhausted at: `deposit`, or the highest deposit
    /// a known source is priced out at when that is higher. Bundle entries
    /// share their sources' health, so a sibling entry's lane can price a
    /// source out at a deposit above the one this set's own lanes report, and
    /// before this set builds a lane at all.
    #[must_use]
    pub(crate) fn priced_out_at(&self, deposit: U256) -> U256 {
        self.holders
            .iter()
            .filter_map(|h| match self.health.health(h.provider) {
                crate::health::Health::Unaffordable { at_deposit } => Some(at_deposit),
                crate::health::Health::Healthy { .. }
                | crate::health::Health::Cooling { .. }
                | crate::health::Health::Held { .. } => None,
            })
            .fold(deposit, U256::max)
    }

    /// Every built lane.
    #[must_use]
    pub(crate) fn built_lanes(&self) -> Vec<Arc<StreamCandidate<P::Source>>> {
        self.lanes.values().cloned().collect()
    }

    /// Raise every built lane's pool context to at least `deposit`, after a
    /// funding recovery step.
    pub(crate) fn credit_lanes(&self, deposit: U256) {
        for lane in self.lanes.values() {
            let mut ctx = lane
                .ctx
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            ctx.deposit = ctx.deposit.max(deposit);
        }
    }

    /// Record a delivery fault of `provider`'s: a `NotFound` toward marking it
    /// absent and a `Declined` refusal as a bar. A `Declined` refusal that
    /// removes the provider from this hash ([`Self::record_declined`]) returns
    /// `true`.
    fn record_source_fault(
        &mut self,
        provider: Address,
        err: &anyhow::Error,
        range: Option<&LaneRange>,
        now: Instant,
    ) -> bool {
        if crate::fault::says_absent(err)
            && !range.is_some_and(|r| r.past_end)
            && let Some(refused) = err.downcast_ref::<UpstreamRefused>()
        {
            self.record_not_found(provider, refused, range, now);
        }
        if let Some(refused) = err.downcast_ref::<UpstreamRefused>()
            && matches!(refused.error(), StreamError::Declined)
            && self.record_declined(provider, DeclineReason::Refused, Some(refused))
        {
            return true;
        }
        false
    }

    /// Report a lane worker of `provider`'s that verified `bytes` over
    /// `elapsed` ([`LaneOutcome::Delivered`]).
    pub(crate) fn record_delivered(&self, provider: Address, bytes: u64, elapsed: Duration) {
        if let Some(holder) = self.holder(provider) {
            let _ = self
                .provider
                .on_outcome(holder, LaneOutcome::Delivered { bytes, elapsed });
        }
    }

    /// Count a `NotFound` from `provider` for a piece below the end the fetch
    /// knows ([`LaneRange::past_end`]). A provider that is not a discovered
    /// holder is marked absent once its count reaches
    /// [`ABSENT_AFTER_NOT_FOUND`]. A discovered holder is never marked absent.
    /// For a partial holder, an answer for a range that holds a chunk outside
    /// its coverage ([`LaneRange::uncovered`]) counts toward barring it from
    /// pull-through, and one for a range wholly inside it counts toward
    /// dropping each block the refused part of the range touches from its
    /// coverage. To a whole holder the answer is a delivery fault only.
    fn record_not_found(
        &mut self,
        provider: Address,
        refused: &UpstreamRefused,
        range: Option<&LaneRange>,
        now: Instant,
    ) {
        let Some(holder) = self.holder(provider) else {
            return;
        };
        if holder.discovered_holder {
            if holder.coverage.is_some() {
                match range {
                    Some(range) if range.uncovered => {
                        self.record_pull_through_refusal(provider, refused, now);
                    }
                    Some(range) => self.record_covered_refusal(provider, refused, range, now),
                    None => {}
                }
            }
            return;
        }
        let count = self.not_found.entry(provider).or_insert(0);
        *count = count.saturating_add(1);
        if *count < ABSENT_AFTER_NOT_FOUND {
            return;
        }
        let newly = self.absent.insert(provider);
        self.marked(newly, refused);
    }

    /// Record that `provider` declined this fetch for `reason`. A partial
    /// holder's `Declined` refusal is most often its cap on bytes held for the
    /// blob, which a node applies only when it pulls the blob through, so a
    /// partial holder
    /// is barred from pull-through only and keeps the blocks it covers. Any
    /// other source, and any source that rejected this client's voucher,
    /// never starts again for this blob in this fetch. Returns whether the
    /// provider left this blob: `false` for a partial holder's pull-through
    /// bar.
    fn record_declined(
        &mut self,
        provider: Address,
        reason: DeclineReason,
        refused: Option<&UpstreamRefused>,
    ) -> bool {
        let partial = self
            .holder(provider)
            .is_some_and(|holder| holder.coverage.is_some());
        let left = !(partial && reason == DeclineReason::Refused);
        let newly = if left {
            self.declined.insert(provider)
        } else {
            self.declined_pull_through.insert(provider)
        };
        if !self.decline_reasons.contains(&reason) {
            self.decline_reasons.push(reason);
        }
        if newly {
            self.mark_epoch = self.mark_epoch.saturating_add(1);
        }
        if let Some(refused) = refused {
            self.last_absent = Some(refused.clone());
        }
        left
    }

    /// Count a `NotFound` from discovered partial holder `provider` for `range`,
    /// which its coverage claims, given at `at`. The node refuses the whole
    /// range at its first chunk it does not hold, and the refusal does not say
    /// which chunk that is, so the count goes to every block `range` touches.
    /// A block that reaches [`ABSENT_AFTER_NOT_FOUND`] answers leaves the
    /// holder's coverage for [`PULL_THROUGH_BAR`]: its ranges go to the other
    /// sources, and the holder keeps the blocks it was not refused. A
    /// `NotFound` can also be a transient refusal, so the drop ends, and the
    /// block's count starts again ([`Self::expire_pull_through_bars`]).
    fn record_covered_refusal(
        &mut self,
        provider: Address,
        refused: &UpstreamRefused,
        range: &LaneRange,
        at: Instant,
    ) {
        // The bytes before `verified` verified: only the part after them is
        // refused. The count goes to the held range: a steal's tail is the
        // stealer's, and a refusal of it counts on the stealer's lane.
        let refused_from = range.offset.saturating_add(range.verified);
        let refused_end = range.offset.saturating_add(range.len);
        let dropped = self
            .refused_blocks
            .entry(provider)
            .or_default()
            .refuse(&byte_range_blocks(refused_from, refused_end), at);
        if dropped.is_empty() {
            return;
        }
        let hash = blake3::Hash::from_bytes(self.hash).to_hex();
        tracing::info!(
            %provider,
            %hash,
            blocks = %crate::scheduler::block_runs(&dropped),
            "a partial holder keeps refusing blocks its coverage claims; dropping them from \
             its coverage for a while"
        );
        if let Some(coverage) = self.holder(provider).and_then(|h| h.coverage.clone()) {
            self.advertised.entry(provider).or_insert(coverage);
        }
        self.narrow(provider);
        self.marked(true, refused);
    }

    /// Record bytes `provider` verified in `ranges` (`(offset, len)`) of its
    /// own coverage: it holds those blocks after all, so their counts of
    /// covered refusals clear.
    pub(crate) fn record_covered_served(&mut self, provider: Address, ranges: &[(u64, u64)]) {
        let Some(refused) = self.refused_blocks.get_mut(&provider) else {
            return;
        };
        for &(offset, len) in ranges {
            refused.served(&byte_range_blocks(offset, offset.saturating_add(len)));
        }
    }

    /// Set `provider`'s coverage to what it last advertised, less the blocks
    /// dropped from it now. A holder whose coverage is the whole blob keeps it.
    fn narrow(&mut self, provider: Address) {
        let Some(advertised) = self.advertised.get(&provider) else {
            return;
        };
        if self.holder(provider).is_some_and(|h| h.coverage.is_none()) {
            return;
        }
        let narrowed = match self.refused_blocks.get(&provider) {
            Some(refused) => advertised.difference(&refused.dropped()),
            None => advertised.clone(),
        };
        if let Some(holder) = self.holders.iter_mut().find(|h| h.provider == provider) {
            holder.coverage = Some(narrowed);
        }
    }

    /// Count a `NotFound` from discovered partial holder `provider` for a range
    /// outside its coverage, given at `at`. At [`ABSENT_AFTER_NOT_FOUND`]
    /// answers the holder is barred from pull-through. An answer older than
    /// the holder's last verified byte outside its coverage is stale and does
    /// not count.
    fn record_pull_through_refusal(
        &mut self,
        provider: Address,
        refused: &UpstreamRefused,
        at: Instant,
    ) {
        if self
            .pull_through_served_at
            .get(&provider)
            .is_some_and(|served_at| *served_at > at)
        {
            return;
        }
        let refused_at = self.pull_through_refused_at.entry(provider).or_insert(at);
        *refused_at = (*refused_at).max(at);
        let count = self.pull_through_not_found.entry(provider).or_insert(0);
        *count = count.saturating_add(1);
        if *count < ABSENT_AFTER_NOT_FOUND {
            return;
        }
        let until = at.checked_add(PULL_THROUGH_BAR).unwrap_or(at);
        let newly = self.no_pull_through.insert(provider, until).is_none();
        if newly {
            let bars = self.pull_through_bars.entry(provider).or_insert(0);
            *bars = bars.saturating_add(1);
        }
        self.marked(newly, refused);
    }

    /// Lift each `NotFound` bar from pull-through whose time ended by `now`,
    /// and restart its holder's count of refusals. The holder takes one
    /// uncovered range again as a trial; [`ABSENT_AFTER_NOT_FOUND`] more
    /// refusals bar it again. A held-bytes cap bar does not end. Each block
    /// dropped from a holder's coverage whose time ended returns to it the
    /// same way, with its count restarted.
    pub fn expire_pull_through_bars(&mut self, now: Instant) {
        let ended: Vec<Address> = self
            .no_pull_through
            .iter()
            .filter(|&(_, until)| *until <= now)
            .map(|(provider, _)| *provider)
            .collect();
        for provider in ended {
            self.no_pull_through.remove(&provider);
            self.pull_through_not_found.remove(&provider);
        }
        let restored: Vec<Address> = self
            .refused_blocks
            .iter_mut()
            .filter_map(|(&provider, refused)| refused.expire(now).then_some(provider))
            .collect();
        for provider in restored {
            self.narrow(provider);
            if self
                .refused_blocks
                .get(&provider)
                .is_none_or(|refused| refused.dropped().is_empty())
            {
                self.advertised.remove(&provider);
            }
        }
    }

    /// Record `refused` as the cause of a mark that excludes a source, and
    /// bump the mark epoch when the mark is `newly` set.
    fn marked(&mut self, newly: bool, refused: &UpstreamRefused) {
        self.last_absent = Some(refused.clone());
        if newly {
            self.mark_epoch = self.mark_epoch.saturating_add(1);
        }
    }

    /// Record a verified byte from `provider`: it holds the blob after all.
    /// A bar from pull-through stays: a partial holder serves the blocks it
    /// covers whether or not it serves the others.
    pub fn record_progress(&mut self, provider: Address) {
        self.record_holds(provider);
        self.health.record_progress(provider);
    }

    /// As [`Self::record_progress`], for a source that gave its work away for
    /// its speed: its health stays, so the byte ends no cooldown.
    pub(crate) fn record_holds(&mut self, provider: Address) {
        self.absent.remove(&provider);
        self.not_found.remove(&provider);
        self.served_since_look = true;
    }

    /// Record a byte from `provider` verified at `at` on a range outside its
    /// coverage: it serves such ranges by pull-through after all, so its
    /// count of `NotFound` answers for them clears, and so does the bar they
    /// set. A byte verified no later than its last such answer changes
    /// nothing. A bar from a `Declined` refusal stays.
    pub fn record_pull_through(&mut self, provider: Address, at: Instant) {
        let served_at = self.pull_through_served_at.entry(provider).or_insert(at);
        *served_at = (*served_at).max(at);
        if self
            .pull_through_refused_at
            .get(&provider)
            .is_some_and(|refused_at| *refused_at >= at)
        {
            return;
        }
        self.pull_through_not_found.remove(&provider);
        self.pull_through_refused_at.remove(&provider);
        self.no_pull_through.remove(&provider);
        self.pull_through_bars.remove(&provider);
    }

    /// Whether `provider` is barred from pull-through: a discovered partial
    /// holder that said `NotFound` to [`ABSENT_AFTER_NOT_FOUND`] ranges
    /// outside its coverage, with no such range served since and its bar not
    /// yet ended ([`Self::expire_pull_through_bars`]), or that refused such a
    /// range `Declined`. In a covered-only set ([`Self::covered_only`]) every
    /// provider is barred. It still serves the blocks it covers and takes no
    /// range outside them. A discovery that reports wider coverage for it
    /// clears a `NotFound` bar; a `Declined` bar stays for the fetch.
    #[must_use]
    pub fn no_pull_through(&self, provider: Address) -> bool {
        self.covered_only
            || self.no_pull_through.contains_key(&provider)
            || self.declined_pull_through.contains(&provider)
    }

    /// Whether a discovery should run now.
    ///
    /// A unanimous set (every known source excluded or item-marked) is driven
    /// by the deposit/mark-epoch pair it last looked at and the discovery
    /// backoff alone, regardless of `running`/`uncovered`: a source that becomes startable
    /// again only because its delivery cooldown expired must not stop a
    /// unanimously-stuck set from looking for a better one. A deposit and mark
    /// epoch the set has not looked at yet skips the backoff once, so a
    /// unanimous set always gets one fresh look before it stops; once looked
    /// at, the normal backoff applies. Otherwise (not unanimous), a discovery
    /// runs when no source is running and none can start, or a missing range
    /// has no usable holder, and the backoff allows it. A standby that can
    /// start is a source that can start. With no source running, a set whose
    /// ordinary sources all wait on the deposit is unanimous too: the funding
    /// recovery step comes before any standby.
    #[must_use]
    pub fn wants_discovery(
        &self,
        now: Instant,
        deposit: U256,
        running: usize,
        uncovered: bool,
    ) -> bool {
        let unanimous = self.all_excluded(deposit, false)
            || self.all_item_marked(false)
            || (running == 0 && self.top_up_first(deposit, false));
        if unanimous {
            if self.looked_at != Some((deposit, self.mark_epoch)) {
                return true;
            }
            return self.discovery.is_none_or(|b| now >= b.next_at);
        }
        let none = HashSet::new();
        let starved = running == 0
            && self.next_to_start(now, deposit, &none).is_none()
            && self
                .next_standby(now, deposit, &none, &none, |_| true)
                .is_none();
        if !(starved || uncovered) {
            return false;
        }
        self.discovery.is_none_or(|b| now >= b.next_at)
    }

    /// Record a discovery's result. New holders join; known ones update their
    /// coverage and RTT. An error keeps every known holder and backs off.
    /// Bringing in at least one genuinely new ordinary source within the price
    /// limit resets the backoff, so the set looks again soon rather than waiting out the doubled
    /// wait; any other outcome (an error, or a discovery that found nothing new
    /// but standbys) doubles it as usual.
    ///
    /// A discovery in which no asked node can serve is an error that names the
    /// nodes above the price limit, and they join. Once the set knows a source
    /// above the limit, such a discovery counts for [`Self::exhausted`] when
    /// every asked node answered, or when it is the second look. Every
    /// discovery, a failed one too, counts as a look for the price that ends the
    /// fetch ([`Self::price_settled`]).
    pub fn discovery_done(
        &mut self,
        found: anyhow::Result<Vec<Holder>>,
        now: Instant,
        deposit: U256,
    ) {
        self.config_fault = found.as_ref().err().and_then(|err| {
            err.downcast_ref::<crate::targets::ResolveConfigFault>()
                .map(|fault| fault.0.clone())
        });
        self.failed_look = None;
        self.second_look = self.look_open
            && !self.served_since_look
            && self.looked_at.is_some_and(|(_, at)| at == self.mark_epoch)
            && self.knows_over_limit();
        self.served_since_look = false;
        match found {
            Ok(holders) => {
                self.look_open = self.provider.unheard();
                let brought_new = holders.iter().any(|h| {
                    h.role != SourceRole::Standby
                        && h.over_limit.is_none()
                        && self
                            .holder(h.provider)
                            .is_none_or(|known| known.role != SourceRole::Node)
                });
                self.merge(holders);
                self.discovered_at = Some((deposit, self.mark_epoch));
                self.discovery = if brought_new {
                    None
                } else {
                    Some(self.next_discovery_backoff(now))
                };
            }
            Err(err) => {
                tracing::debug!(error = %decdn_common::redact::sanitize_err_chain(&err), "discovery failed");
                if let Some(round) = err.downcast_ref::<crate::targets::NoServeTarget>() {
                    self.merge(
                        round
                            .over_limit
                            .iter()
                            .map(crate::targets::OverLimit::holder)
                            .collect(),
                    );
                    self.look_open = round.dropouts.unheard();
                    if self.knows_over_limit() && (!self.look_open || self.second_look) {
                        self.discovered_at = Some((deposit, self.mark_epoch));
                    }
                } else {
                    self.look_open = true;
                    if self.config_fault.is_none() {
                        self.failed_look = Some(decdn_common::redact::sanitize_err_chain(&err));
                    }
                }
                self.discovery = Some(self.next_discovery_backoff(now));
            }
        }
        self.looked_at = Some((deposit, self.mark_epoch));
        self.origin_turn = OriginTurn::Due;
    }

    /// Merge holders the provider pushed ([`SourceProvider::arrivals`]). New
    /// holders join and known ones update their coverage and RTT, as in
    /// [`Self::discovery_done`]. A pushed holder is not a discovery attempt,
    /// so the discovery backoff is unchanged.
    pub fn holders_arrived(&mut self, holders: Vec<Holder>) {
        self.merge(holders);
    }

    /// The stream of late answers ended ([`SourceProvider::arrivals`]), so each
    /// node of the last round answered or gave no answer
    /// ([`SourceProvider::unheard`]). The next discovery forgets the answers that
    /// were pending before the first one: they belong to no look of this set.
    pub(crate) fn arrivals_ended(&mut self) {
        self.look_open |= self.provider.unheard();
    }

    /// The next discovery backoff after an attempt at `now`.
    fn next_discovery_backoff(&self, now: Instant) -> Backoff {
        let prior = self.discovery.unwrap_or(Backoff {
            next_at: now,
            attempts: 0,
        });
        prior.fail(now, DISCOVERY_BASE, DISCOVERY_CAP)
    }

    /// The next instant a source may start or a retry may run.
    #[must_use]
    pub fn next_wake(&self, now: Instant) -> Option<Instant> {
        let cooling = self
            .holders
            .iter()
            .filter_map(|h| self.health.cooling_until(h.provider, now));
        let builds = self
            .build_retry
            .values()
            .map(|b| b.next_at)
            .chain(self.start_retry.values().copied())
            .filter(|t| *t > now);
        let discovery = self.discovery.map(|b| b.next_at).filter(|t| *t > now);
        let bars = self.no_pull_through.values().copied().filter(|t| *t > now);
        cooling.chain(builds).chain(discovery).chain(bars).min()
    }

    /// The stop for an exhausted candidate set (ADR 039 §Failure handling), by
    /// the first rule that applies:
    ///
    /// 1. Every known source declined this fetch, and none for its price above
    ///    the limit: [`NoNodeWillServe`], at once when the provider has no
    ///    origins, with no fresh discovery.
    /// 2. After a discovery at this deposit and mark epoch, every known source
    ///    is priced out or can serve none of the work left, with at least one
    ///    priced out: [`NoAffordableSource`]. Standbys do not count while the
    ///    other sources are so ([`Self::top_up_first`]). The caller runs its
    ///    funding recovery step ([`crate::RecoveryGate::step`]) before it ends
    ///    the fetch "funding needed".
    /// 3. After such a discovery, every known source can serve none of the
    ///    work left: [`NoSourceHasBlob`], not-found, or [`NoNodeWillServe`]
    ///    when every ordinary node declined. A standby or an origin that lacks
    ///    the blob says nothing of why the nodes did not serve it, and neither
    ///    does a node above the price limit that lacks it.
    ///
    /// With a source above the price limit that may have the blob among sources
    /// that can serve none of the work left, no rule applies. The set ends with
    /// [`crate::PriceAboveLimit`] once it has looked enough
    /// ([`Self::price_settled`]), whatever the others said: a higher limit can
    /// get the blob. One that lacks the blob counts under rule 3 as a standby
    /// that lacks it does. A set that knows only such ones has no price to end
    /// with, so while its looks fail it looks on, as one with no holder does.
    ///
    /// No rule applies before the origins were asked, when the provider has
    /// any ([`SourceProvider::has_origins`]): rule 1 needs one origin round,
    /// and rules 2 and 3 need one after the last discovery. A set with no
    /// holder, or only ones above the limit that lack the blob, ends with the
    /// configuration fault of its last discovery, once the
    /// origins were asked. Before every rule, a set no source of this payment
    /// pool can serve ends for the pass of another pool
    /// ([`SourceProvider::routed_elsewhere`]).
    ///
    /// A source can serve none of the work left when it says the blob is
    /// absent, when it declined this fetch, or when it is barred from
    /// pull-through ([`Self::no_pull_through`]) and `only_uncovered_left` says
    /// no work left lies inside the coverage of a barred holder.
    #[must_use]
    pub fn exhausted(&self, deposit: U256, only_uncovered_left: bool) -> Option<anyhow::Error> {
        self.verdict(deposit, only_uncovered_left)
            .map(|err| self.with_origins_note(err))
    }

    /// [`Self::exhausted`] before the origins' note is added.
    fn verdict(&self, deposit: U256, only_uncovered_left: bool) -> Option<anyhow::Error> {
        if self.moves_on() {
            return Some(anyhow::anyhow!(
                "every source that can serve the blob takes payment through another pool; that \
                 pool's pass fetches it"
            ));
        }
        let over_limit = self.lowest_over_limit();
        if let Some(price) = over_limit
            && self.all_item_marked(only_uncovered_left)
        {
            return self.price_settled(deposit).then(|| self.price_error(price));
        }
        if self.provider.has_origins() && !self.origins_asked {
            return None;
        }
        if self.holders.iter().all(Holder::misses_above_limit)
            && let Some(fault) = &self.config_fault
            && self.origins_asked
            && self.origin_turn == OriginTurn::Waits
        {
            return Some(anyhow::Error::new(crate::targets::ResolveConfigFault(
                fault.clone(),
            )));
        }
        if self.holders.is_empty() {
            return None;
        }
        let no_node_will_serve = || {
            anyhow::Error::new(NoNodeWillServe {
                reasons: self.decline_reasons.clone(),
            })
        };
        if over_limit.is_none() && self.all_declined(self.holders.iter(), only_uncovered_left) {
            return Some(no_node_will_serve());
        }
        if self.discovered_at != Some((deposit, self.mark_epoch))
            || (self.provider.has_origins() && self.origin_turn != OriginTurn::Waits)
        {
            return None;
        }
        if self.top_up_first(deposit, only_uncovered_left)
            || self.all_excluded(deposit, only_uncovered_left)
        {
            return Some(anyhow::Error::new(NoAffordableSource { deposit }));
        }
        if self.all_item_marked(only_uncovered_left) {
            let nodes = self
                .holders
                .iter()
                .filter(|h| h.role == SourceRole::Node && !h.misses_above_limit());
            if self.all_declined(nodes, only_uncovered_left) {
                return Some(no_node_will_serve());
            }
            return Some(match &self.last_absent {
                Some(refused) => anyhow::Error::new(refused.clone()).context(NoSourceHasBlob),
                None => anyhow::Error::new(NoSourceHasBlob),
            });
        }
        None
    }

    /// Whether the set has looked enough for a price above the limit to end it,
    /// when no known source can serve: it looked at this deposit and mark epoch,
    /// with the origins asked last when the provider has any, and that look left
    /// nothing open ([`Self::look_open`]) or was the second one. So a discovery
    /// or an origin read that always fails ends the fetch too.
    fn price_settled(&self, deposit: U256) -> bool {
        let origins_had_their_turn = !self.provider.has_origins()
            || match self.origin_turn {
                OriginTurn::Waits => self.origins_asked,
                OriginTurn::Due => false,
                OriginTurn::Unread => true,
            };
        self.looked_at == Some((deposit, self.mark_epoch))
            && origins_had_their_turn
            && (!self.look_open || self.second_look)
    }

    /// The error of a set that `price` ends. Its causes are what else stands
    /// between the user and the blob: why other sources declined, what became of
    /// the other nodes that discovery asked ([`SourceProvider::round_note`]), and
    /// the fault that kept the last discovery from finding any.
    fn price_error(&self, price: crate::PriceAboveLimit) -> anyhow::Error {
        let fault = match (&self.config_fault, &self.failed_look) {
            (Some(fault), _) => Some(anyhow::Error::new(crate::targets::ResolveConfigFault(
                fault.clone(),
            ))),
            (None, Some(said)) => Some(anyhow::anyhow!("the last discovery failed: {said}")),
            (None, None) => None,
        };
        let declined = self
            .decline_reasons
            .iter()
            .any(|r| r.above_limit().is_none())
            .then(|| NoNodeWillServe {
                reasons: self.decline_reasons.clone(),
            });
        let cause = match (fault, self.provider.round_note()) {
            (Some(fault), Some(note)) => Some(fault.context(note)),
            (None, Some(note)) => Some(anyhow::Error::msg(note)),
            (fault, None) => fault,
        };
        match (cause, declined) {
            (Some(cause), Some(declined)) => cause.context(declined).context(price),
            (Some(cause), None) => cause.context(price),
            (None, Some(declined)) => anyhow::Error::new(declined).context(price),
            (None, None) => anyhow::Error::new(price),
        }
    }

    /// Whether the set knows a source above the payer's limit, one that lacks
    /// the blob included.
    fn knows_over_limit(&self) -> bool {
        self.holders.iter().any(|h| h.over_limit.is_some()) || self.lowest_over_limit().is_some()
    }

    /// The lowest price of a source above the payer's limit that may have the
    /// blob, in a discovery answer or on a stream.
    fn lowest_over_limit(&self) -> Option<crate::PriceAboveLimit> {
        self.holders
            .iter()
            .filter(|h| !h.misses_above_limit())
            .filter_map(|h| h.over_limit)
            .chain(self.decline_reasons.iter().filter_map(|r| r.above_limit()))
            .reduce(crate::PriceAboveLimit::lower)
    }

    /// Whether `sources` has a source and each one declined this fetch: a
    /// `Declined` refusal or an unhealed voucher rejection, or, with
    /// `only_uncovered_left`, a partial holder's `Declined` pull-through
    /// refusal.
    fn all_declined<'h>(
        &self,
        sources: impl Iterator<Item = &'h Holder>,
        only_uncovered_left: bool,
    ) -> bool {
        let mut sources = sources.peekable();
        sources.peek().is_some()
            && sources.all(|h| {
                self.declined.contains(&h.provider)
                    || (only_uncovered_left && self.declined_pull_through.contains(&h.provider))
            })
    }

    /// The error of a fetch the stop policy ended: `gave_up`, with the reasons
    /// sources declined the fetch for, if any did ([`SourcesDeclined`]), and
    /// what the origins did ([`Self::with_origins_note`]).
    pub(crate) fn gave_up(&self, gave_up: crate::GaveUp) -> anyhow::Error {
        let mut err = anyhow::Error::new(gave_up);
        let mut reasons = self.decline_reasons.clone();
        let may_have_it = self.holders.iter().filter(|h| !h.misses_above_limit());
        for price in may_have_it.filter_map(|h| h.over_limit) {
            let reason = DeclineReason::AboveLimit {
                quoted: price.lowest_quote,
                limit: price.limit,
            };
            if !reasons.contains(&reason) {
                reasons.push(reason);
            }
        }
        if !reasons.is_empty() {
            err = err.context(SourcesDeclined { reasons });
        }
        self.with_origins_note(err)
    }

    /// Log that `standby` starts ([`Self::next_standby`]).
    pub(crate) fn log_standby(&self, standby: &Holder) {
        tracing::info!(
            provider = %standby.provider,
            hash = %blake3::Hash::from_bytes(self.hash).to_hex(),
            rtt_ms = standby.rank,
            "no holder takes the work now; a standby starts"
        );
    }

    /// Whether every known source can serve none of the work left
    /// ([`Self::cannot_serve`]).
    fn all_item_marked(&self, only_uncovered_left: bool) -> bool {
        !self.holders.is_empty()
            && self
                .holders
                .iter()
                .all(|h| self.cannot_serve(h.provider, only_uncovered_left))
    }

    /// Whether every known source is priced out at `deposit` or can serve
    /// none of the work left, with at least one priced out that could serve
    /// the work at a higher deposit: a top-up cannot help a source that
    /// declined this blob or holds none of the work left. A set
    /// that is unanimous only on the latter is handled by
    /// [`Self::all_item_marked`] instead, so this is the affordability verdict
    /// even when it is mixed with absence marks.
    fn all_excluded(&self, deposit: U256, only_uncovered_left: bool) -> bool {
        self.excluded(self.holders.iter(), deposit, only_uncovered_left)
    }

    /// [`Self::all_excluded`] over the ordinary sources alone: a higher deposit
    /// brings one back, so the funding recovery step comes before any standby
    /// ([`SourceRole::Standby`]).
    fn top_up_first(&self, deposit: U256, only_uncovered_left: bool) -> bool {
        let ordinary = self
            .holders
            .iter()
            .filter(|h| h.role != SourceRole::Standby);
        self.excluded(ordinary, deposit, only_uncovered_left)
    }

    /// Whether each of `sources` is priced out at `deposit` or can serve none
    /// of the work left, with at least one priced out that could serve it. An
    /// origin that cools after it was asked counts as one that can serve
    /// nothing: it must not hold back the step that brings the nodes back.
    fn excluded<'h>(
        &self,
        mut sources: impl Iterator<Item = &'h Holder> + Clone,
        deposit: U256,
        only_uncovered_left: bool,
    ) -> bool {
        let useless = |h: &Holder| {
            self.cannot_serve(h.provider, only_uncovered_left)
                || (self.origins_asked
                    && h.role == SourceRole::Origin
                    && self.is_cooling(h.provider))
        };
        let priced_out = |h: &Holder| self.is_unaffordable(h.provider, deposit);
        sources.clone().any(|h| priced_out(h) && !useless(h))
            && sources.all(|h| useless(h) || priced_out(h))
    }

    /// Whether `provider` left this fetch whatever work is left: it says the
    /// blob is absent, its provider dropped it ([`OutcomeAction::Drop`]),
    /// it declined this fetch, or its last answer asks for more than the
    /// payer's price limit ([`Holder::over_limit`]).
    pub(crate) fn left_fetch(&self, provider: Address) -> bool {
        self.absent.contains(&provider)
            || self.dropped.contains(&provider)
            || self.declined.contains(&provider)
            || self.is_over_limit(provider)
    }

    /// Whether `provider`'s last discovery answer asks for more than the
    /// payer's price limit.
    fn is_over_limit(&self, provider: Address) -> bool {
        self.holder(provider)
            .is_some_and(|h| h.over_limit.is_some())
    }

    /// Whether `provider` can serve none of the work left: it says the blob is
    /// absent, its provider dropped it ([`OutcomeAction::Drop`]), it declined
    /// this fetch, or `only_uncovered_left` says no work left lies inside the
    /// coverage of a barred holder and the holder is barred for good: by a
    /// covered-only set, by a `Declined` refusal, or by `NotFound` again after
    /// the trial that followed its first bar.
    fn cannot_serve(&self, provider: Address, only_uncovered_left: bool) -> bool {
        // A covered-only set never pulls through, so its holders are barred
        // from the uncovered work for the whole fetch.
        let barred_for_good = self.covered_only
            || self.declined_pull_through.contains(&provider)
            || (self.no_pull_through.contains_key(&provider)
                && self
                    .pull_through_bars
                    .get(&provider)
                    .is_some_and(|bars| *bars >= 2));
        self.left_fetch(provider) || (only_uncovered_left && barred_for_good)
    }

    /// Whether `provider`'s health says it is priced out at `deposit`.
    fn is_unaffordable(&self, provider: Address, deposit: U256) -> bool {
        matches!(
            self.health.health(provider),
            crate::health::Health::Unaffordable { at_deposit } if deposit <= at_deposit
        )
    }

    /// Add new holders and update known ones. A provider a discovery answer now reports
    /// as a holder loses its absent mark and its `NotFound` count. A discovery
    /// answer that reports a block the holder did not cover before also clears its
    /// pull-through count and bar: the block it refused may be one it now
    /// holds.
    ///
    /// A block a holder's coverage claimed but it refused
    /// ([`Self::record_covered_refusal`]) stays out of the coverage a discovery answer
    /// reports again until its drop ends: the record that claimed it is the
    /// likely stale one.
    ///
    /// A discovery answer that reports a holder as whole replaces its partial record, so
    /// it also ends every block drop and count of covered refusals it had.
    ///
    /// A standby ([`SourceRole::Standby`]) never replaces an ordinary source. An
    /// origin round's answer from a known node leaves it a node, and a standby
    /// that still does not hold the blob stays a standby.
    ///
    /// An answer above the price limit ([`Holder::over_limit`]) takes a known
    /// source out of the fetch. It can report the source as a holder, and a
    /// miss does not take that back ([`Holder::discovered_holder`]). It changes
    /// nothing else of the record. A later answer within the limit brings the
    /// source back, unless it left on a stream.
    fn merge(&mut self, holders: Vec<Holder>) {
        let blob = Coverage::full(self.blocks);
        for mut holder in holders {
            if let Some(price) = holder.over_limit {
                let known = self
                    .holders
                    .iter_mut()
                    .find(|h| h.provider == holder.provider);
                // A usable source that leaves calls for a fresh look; one that
                // joins above the limit changes nothing the last look found.
                match known {
                    Some(known) => {
                        known.discovered_holder |= holder.discovered_holder;
                        if known.over_limit.replace(price).is_none() {
                            self.mark_epoch = self.mark_epoch.saturating_add(1);
                        }
                    }
                    None => self.holders.push(holder),
                }
                continue;
            }
            let known = self.holder(holder.provider);
            if holder.role == SourceRole::Standby
                && known.is_some_and(|known| {
                    known.role != SourceRole::Standby && known.over_limit.is_none()
                })
            {
                continue;
            }
            holder.coverage = holder.coverage.map(|c| c.intersection(&blob));
            if holder.coverage.is_none() {
                let provider = holder.provider;
                self.refused_blocks.remove(&provider);
                self.advertised.remove(&provider);
            }
            let dropped = self
                .refused_blocks
                .get(&holder.provider)
                .map(RefusedBlocks::dropped)
                .filter(|dropped| !dropped.is_empty());
            if let (Some(coverage), Some(dropped)) = (holder.coverage.as_ref(), dropped) {
                let narrowed = coverage.difference(&dropped);
                self.advertised.insert(holder.provider, coverage.clone());
                holder.coverage = Some(narrowed);
            }
            if holder.discovered_holder {
                self.absent.remove(&holder.provider);
                self.not_found.remove(&holder.provider);
                let wider = self.holder(holder.provider).is_some_and(|known| {
                    covers_more(holder.coverage.as_ref(), known.coverage.as_ref())
                });
                if wider {
                    self.pull_through_not_found.remove(&holder.provider);
                    self.pull_through_refused_at.remove(&holder.provider);
                    self.no_pull_through.remove(&holder.provider);
                    self.pull_through_bars.remove(&holder.provider);
                }
            }
            match self
                .holders
                .iter_mut()
                .find(|h| h.provider == holder.provider)
            {
                Some(known) => {
                    holder.role = match (known.role, holder.role) {
                        (SourceRole::Node, SourceRole::Origin) => SourceRole::Node,
                        (SourceRole::Standby, SourceRole::Origin) if holder.discovered_holder => {
                            SourceRole::Node
                        }
                        (SourceRole::Standby, SourceRole::Origin) => SourceRole::Standby,
                        (_, role) => role,
                    };
                    *known = holder;
                }
                None => self.holders.push(holder),
            }
        }
    }
}

/// Whether coverage `new` holds a block `old` does not. `None` is the whole
/// blob.
fn covers_more(new: Option<&Coverage>, old: Option<&Coverage>) -> bool {
    match (new, old) {
        (_, None) => false,
        (None, Some(_)) => true,
        (Some(new), Some(old)) => !new.difference(old).is_empty(),
    }
}

/// A [`SourceProvider`] over a fixed set of prebuilt lanes: for SDK callers
/// that dial their own providers, and for tests. Discovery returns the same
/// set; each lane is handed out once. So a static set serves one blob's
/// [`SourceSet`]: a [`crate::Downloader`] over it fetches one target, and a
/// second target finds no lane to build.
pub struct StaticSources<S> {
    holders: Vec<Holder>,
    lanes: std::sync::Mutex<HashMap<Address, StreamCandidate<S>>>,
}

impl<S> std::fmt::Debug for StaticSources<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StaticSources")
            .field("holders", &self.holders.len())
            .finish_non_exhaustive()
    }
}

impl<S> StaticSources<S> {
    /// Wrap `candidates`, keyed by each one's on-chain provider. Each one is
    /// a discovered holder ([`Holder::discovered_holder`]).
    ///
    /// # Errors
    ///
    /// No candidate at all (its discovery could never find one), or two
    /// candidates naming the same provider.
    pub fn new(candidates: Vec<StreamCandidate<S>>) -> anyhow::Result<Self> {
        anyhow::ensure!(
            !candidates.is_empty(),
            "static sources need at least one candidate to fetch from"
        );
        let mut holders = Vec::with_capacity(candidates.len());
        let mut lanes = HashMap::with_capacity(candidates.len());
        for (rank, candidate) in candidates.into_iter().enumerate() {
            let provider = candidate
                .ctx
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .provider;
            holders.push(Holder {
                provider,
                coverage: candidate.coverage.clone(),
                rank: f64::from(u32::try_from(rank).unwrap_or(u32::MAX)),
                discovered_holder: true,
                role: SourceRole::Node,
                over_limit: None,
            });
            anyhow::ensure!(
                lanes.insert(provider, candidate).is_none(),
                "two candidates name provider {provider}"
            );
        }
        Ok(Self {
            holders,
            lanes: std::sync::Mutex::new(lanes),
        })
    }

    /// The holders, in the order the candidates were given.
    #[must_use]
    pub fn holders(&self) -> Vec<Holder> {
        self.holders.clone()
    }

    /// The same sources, with no discovery answer reporting any of them as a holder:
    /// pull-through targets.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn undiscovered(mut self) -> Self {
        for holder in &mut self.holders {
            holder.discovered_holder = false;
        }
        self
    }
}

impl<S: BlobSource> SourceProvider for StaticSources<S> {
    type Source = S;

    fn discover(&self, _hash: [u8; 32]) -> SourceFuture<'_, Vec<Holder>> {
        let holders = self.holders.clone();
        Box::pin(async move { Ok(holders) })
    }

    fn connect<'a>(
        &'a self,
        holder: &'a Holder,
        _ended: &'a CancellationToken,
    ) -> SourceFuture<'a, StreamCandidate<S>> {
        let taken = self
            .lanes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&holder.provider)
            .ok_or_else(|| anyhow::anyhow!("no static lane for {}", holder.provider));
        Box::pin(async move { taken })
    }
}

#[cfg(test)]
mod tests;
