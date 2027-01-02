//! What a failed lane means for the acquire loop (ADR 039 § Failure handling:
//! reassign-only tail).
//!
//! A fault belongs to the command (only the human can fix it), to one item, to
//! one source's delivery, to one source's price against the pool, or to the
//! chain side of building a lane. The acquire loop acts on the class; it never
//! inspects the error further.

use decdn_protocol::client::{StreamError, VoucherRejectReason};

use crate::buyer_pool::{EscrowUntracked, OpenUnconfirmed, TopUpUnconfirmed, WalletShortfall};
use crate::driver::PoolExhausted;
use crate::funding::RefusedAfterUntracked;
use crate::source::PoolReplaced;
use crate::{BlobTooLarge, LocalPullFault, UpstreamRefused, UpstreamVoucherRejected};

/// What a failed lane, lane build, or discovery means for the acquire loop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fault {
    /// Only the human can fix it. The scope says what stops.
    Fatal(FatalScope),
    /// A property of this source's delivery. The source cools and its ranges
    /// move to other sources.
    Source,
    /// This source's next voucher does not fit the pool's current deposit, or
    /// it refused the pool's funding. The source waits for the deposit to rise
    /// (ADR 003 § Funding recovery).
    Unaffordable,
    /// A chain or RPC fault outside any source's delivery. The loop retries
    /// with backoff and the source keeps its health.
    Transient,
}

impl Fault {
    /// Whether the fault is one an operator watches for, so a lane-fault line
    /// whose level follows the class is at warn: a source failing its
    /// delivery, or a fault only the human can fix. A deposit wait
    /// ([`Fault::Unaffordable`]) and a chain-side retry ([`Fault::Transient`])
    /// are neither, so they log at info.
    #[must_use]
    pub(crate) const fn warns(self) -> bool {
        matches!(self, Self::Source | Self::Fatal(_))
    }
}

/// Emit one `tracing` event at warn when `$warn` holds and at info otherwise.
/// A `tracing` level must be a constant, so the choice is two calls that
/// share one field list.
macro_rules! warn_or_info {
    ($warn:expr, $($event:tt)+) => {
        if $warn {
            tracing::warn!($($event)+);
        } else {
            tracing::info!($($event)+);
        }
    };
}
pub(crate) use warn_or_info;

/// What a [`Fault::Fatal`] stops.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FatalScope {
    /// Every item of the command.
    Command,
    /// This item only. Other bundle entries continue.
    Item,
}

/// An error raised while building a source's lane (pool open or reuse, client
/// binding signature). It is chain-side, so it never blames the source.
#[derive(Debug, thiserror::Error)]
#[error("building the payment lane failed: {0:#}")]
pub struct LaneBuildFault(pub anyhow::Error);

/// A voucher rejection whose watermark healed the lane ledger after the lane
/// spent its resume budget ([`crate::MAX_RESUME_ATTEMPTS`]). The ledger and
/// this source agree again, but the source kept rejecting after each heal, so
/// the source cools and its range moves to another source.
///
/// It is a marker on the rejection, so it composes:
/// `.context(HealExhausted)` keeps the [`UpstreamVoucherRejected`] in the
/// chain. A bare rejection, which no heal took, acts as `Unfunded` or
/// `Declined` from its source ([`classify`]).
#[derive(Debug, thiserror::Error)]
#[error("the lane ledger healed, but this source spent its resume budget")]
pub struct HealExhausted;

/// A voucher rejection that the node gave no proof for, when this side could not
/// read from the chain what settles it ([`crate::PaidReader`]). The source may be
/// right, so nothing is held against it ([`Cause::ChainRead`]): it cools, its
/// range moves to another source, and its next leg reads the chain again.
///
/// It is a marker on the rejection, as [`HealExhausted`] is.
#[derive(Debug, thiserror::Error)]
#[error("could not read from the chain what this lane was paid, to check the node's claim")]
pub(crate) struct ChainReadFailed;

/// The refusal of an `openPool` under [`PoolOpen::Refused`]: the buy has no
/// open pool to reuse or adopt, and may not open one. Nothing is sent: no
/// allowance and no `openPool`. It is fatal to the command
/// ([`FatalScope::Command`]), since every later lane build would refuse the
/// same way.
///
/// [`PoolOpen::Refused`]: crate::session::PoolOpen::Refused
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error(
    "refusing an openPool: this command may not open a pool, which would escrow {deposit} \
     micro-USDC"
)]
#[cfg_attr(not(feature = "test-util"), non_exhaustive)]
pub struct PoolOpenRefused {
    /// The working deposit the refused `openPool` would have escrowed, in
    /// micro-USDC.
    pub deposit: alloy::primitives::U256,
}

impl PoolOpenRefused {
    /// The refusal `err` carries, directly or as the error a
    /// [`LaneBuildFault`] holds: that wrapper hides it from a downcast.
    #[must_use]
    pub fn find(err: &anyhow::Error) -> Option<&Self> {
        err.downcast_ref::<Self>().or_else(|| {
            err.downcast_ref::<LaneBuildFault>()
                .and_then(|LaneBuildFault(inner)| Self::find(inner))
        })
    }
}

/// Whether `err` reports a `topUp` or `openPool` that may have escrowed USDC
/// no local record credits ([`EscrowUntracked`], [`TopUpUnconfirmed`],
/// [`OpenUnconfirmed`]). A retry escrows again, so it is fatal to the command.
pub(crate) fn escrow_untracked(err: &anyhow::Error) -> bool {
    err.downcast_ref::<EscrowUntracked>().is_some()
        || err.downcast_ref::<TopUpUnconfirmed>().is_some()
        || err.downcast_ref::<OpenUnconfirmed>().is_some()
}

/// Whether `err` reports a `topUp` or `openPool` that may have escrowed USDC
/// no local record credits ([`escrow_untracked`]), directly or as the error a
/// [`LaneBuildFault`] holds: that wrapper hides it from a downcast.
pub(crate) fn carries_untracked_escrow(err: &anyhow::Error) -> bool {
    escrow_untracked(err)
        || err
            .downcast_ref::<LaneBuildFault>()
            .is_some_and(|LaneBuildFault(inner)| escrow_untracked(inner))
}

/// Fold `err`, one more possible untracked escrow ([`carries_untracked_escrow`]),
/// into `late`, the escrows found so far: the first stays the error a caller
/// downcasts, and each later one is added to it as text context after `also`,
/// so every tx is named.
pub(crate) fn fold_escrow(
    late: Option<anyhow::Error>,
    err: anyhow::Error,
    also: &str,
) -> anyhow::Error {
    match late {
        None => err,
        Some(first) => first.context(format!(
            "{also}: {}",
            decdn_common::redact::sanitize_err_chain(&err)
        )),
    }
}

/// Whether a mid-stream voucher rejection for `reason` acts as `Unfunded`
/// from its source: the pool's deposit or the signer's capability no longer
/// covers the stream (ADR 005 §`VoucherRejected` semantics).
const fn is_funding_reason(reason: VoucherRejectReason) -> bool {
    matches!(
        reason,
        VoucherRejectReason::PoolExhausted
            | VoucherRejectReason::SpendingCapExhausted
            | VoucherRejectReason::SignerCapExhausted
            | VoucherRejectReason::CapabilityExpired
    )
}

/// The reason of the mid-stream voucher rejection `err` carries, when no
/// watermark heal took it ([`HealExhausted`] marks one that did) and the source
/// has to answer for it ([`ChainReadFailed`] marks one it does not).
fn unhealed_rejection(err: &anyhow::Error) -> Option<VoucherRejectReason> {
    if err.downcast_ref::<HealExhausted>().is_some()
        || err.downcast_ref::<ChainReadFailed>().is_some()
    {
        return None;
    }
    if let Some(rejected) = err.downcast_ref::<UpstreamVoucherRejected>() {
        return Some(rejected.reason);
    }
    match err.downcast_ref::<UpstreamRefused>()?.error() {
        StreamError::VoucherRejected { reason, .. } => Some(*reason),
        StreamError::NotFound | StreamError::Declined | StreamError::Unfunded => None,
    }
}

/// The reason of an unhealed mid-stream voucher rejection in `err` that acts
/// as `Declined` from its source: one no bundle heals and that names no
/// funding reason. A dishonest node can send any reason, so it declines only
/// that node for this fetch (ADR 005 §`VoucherRejected` semantics).
#[must_use]
pub(crate) fn declining_rejection(err: &anyhow::Error) -> Option<VoucherRejectReason> {
    unhealed_rejection(err).filter(|reason| !is_funding_reason(*reason))
}

/// Whether `err` is a node's unhealed refusal of the signer's capability
/// itself: its cap is spent or it expired, as the node sees it.
#[must_use]
pub(crate) fn refuses_capability(err: &anyhow::Error) -> bool {
    unhealed_rejection(err).is_some_and(|reason| {
        matches!(
            reason,
            VoucherRejectReason::SpendingCapExhausted
                | VoucherRejectReason::SignerCapExhausted
                | VoucherRejectReason::CapabilityExpired
        )
    })
}

/// Why a source's work moved to another source while it still delivered: it
/// was too slow (ADR 039 § Slow sources).
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub(crate) enum SourceTooSlow {
    /// It ran at a small fraction of another source's speed in the same fetch.
    #[error("the source delivers {rate} bytes/s beside one that delivers {faster} bytes/s")]
    BesideFaster {
        /// Its speed, in bytes per second.
        rate: u64,
        /// The faster source's speed, in bytes per second.
        faster: u64,
    },
    /// It ran alone below the caller's speed target. This side's own link may
    /// be the slow part, so this says nothing about the source.
    #[error("the source delivers {rate} bytes/s, below the target of {target} bytes/s")]
    BelowTarget {
        /// Its speed, in bytes per second.
        rate: u64,
        /// The target, in bytes per second.
        target: u64,
    },
}

/// The cause of a source that went silent or ran too slow, or `None` for any
/// other error.
fn slow_cause(err: &anyhow::Error) -> Option<Cause> {
    if err.downcast_ref::<crate::PullStalled>().is_some() {
        return Some(Cause::Stalled);
    }
    Some(match err.downcast_ref::<SourceTooSlow>()? {
        SourceTooSlow::BesideFaster { .. } => Cause::Stalled,
        SourceTooSlow::BelowTarget { .. } => Cause::BelowTarget,
    })
}

/// The caller's own policy refused what a source offered, such as an origin
/// attestation the caller does not accept. The source answered; it is not at
/// fault, and another source may offer what the policy accepts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OfferRefused(pub &'static str);

impl std::fmt::Display for OfferRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "refused the source's offer: {}", self.0)
    }
}

impl std::error::Error for OfferRefused {}

/// What a failed lane says about who is at fault, beside what the acquire loop
/// does about it ([`Verdict::fault`]).
///
/// Only [`Cause::Corruption`], [`Cause::Unreachable`] and [`Cause::Stalled`]
/// are statements about the source ([`Cause::blames_source`]). Every other
/// cause is this side's own policy, budget or fault, a refusal the source may
/// send for load, or a stop of the whole fetch, and a caller that keeps a
/// score of its sources records nothing against the source for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Cause {
    /// The fetch stopped as a whole: an escrow no record credits, a pool that
    /// cannot pay and cannot be funded, a replaced pool, or the unanimous
    /// verdict of the sources.
    Stopped,
    /// Building the lane failed on the chain side: no source was talked to.
    LaneBuild,
    /// The source rejected a voucher with no proof, and this side's chain read
    /// that checks the claim failed. The lane can pay again once a read answers.
    ChainRead,
    /// The blob needs more bytes than this side's cap on bytes held.
    Oversize,
    /// The source quoted a rate above this side's ceiling.
    RateCeiling,
    /// This side's own policy refused the source's offer ([`OfferRefused`]).
    OfferRefused,
    /// This side's open deadline fired ([`crate::PullTimeout`]).
    OurDeadline,
    /// The source went silent mid-stream ([`crate::PullStalled`]), or ran far
    /// slower than another source of the same fetch.
    Stalled,
    /// The source delivered below this side's speed target. This side's own
    /// link may be the slow part.
    BelowTarget,
    /// The source shed the stream at the transport (`APP_ERR_RATE_LIMITED`).
    RateLimited,
    /// The source refused this side's request timestamp. The usual cause is
    /// this side's clock.
    TimestampRejected,
    /// The source rejected a voucher, and this lane to it cannot pay again;
    /// the pool's deposit is untouched.
    DeadLane(VoucherRejectReason),
    /// The source rejected a voucher because this side's pool cannot cover it,
    /// or asked for a re-anchor; a top-up or a resend heals it.
    VoucherRetryable(VoucherRejectReason),
    /// The source refused delivery.
    Refused(RefusalCause),
    /// A fault on this side: a broken signer, a store failure, an offset this
    /// side computed past the blob's end.
    OurFault,
    /// The source served bytes that do not verify, or more bytes than it
    /// promised.
    Corruption,
    /// A leg ended cleanly but moved neither the paid nor the delivered
    /// frontier ([`crate::LegNoProgress`]).
    LegNoProgress,
    /// Everything else: a failed dial, a dropped connection, a bad stream
    /// signature, an unexpected frame.
    Unreachable,
}

/// What a source's refusal of delivery says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefusalCause {
    /// `Declined`: the source will not serve this blob.
    DurableMiss,
    /// `NotFound` or `Unfunded`: on the wire these also mean load shed, a
    /// per-signer cap, or a pool the source cannot confirm yet.
    Transient,
}

impl Cause {
    /// Whether the cause is a statement about the source's delivery, so a
    /// caller that scores or remembers its sources counts it against this one.
    #[must_use]
    pub const fn blames_source(self) -> bool {
        matches!(self, Self::Corruption | Self::Unreachable | Self::Stalled)
    }

    /// A short label for logs and metrics.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Stopped => "stopped",
            Self::LaneBuild => "lane_build",
            Self::ChainRead => "chain_read",
            Self::Oversize => "oversize",
            Self::RateCeiling => "rate_ceiling",
            Self::OfferRefused => "offer_refused",
            Self::OurDeadline => "our_deadline",
            Self::Stalled => "stalled",
            Self::BelowTarget => "below_target",
            Self::RateLimited => "rate_limited",
            Self::TimestampRejected => "timestamp_rejected",
            Self::DeadLane(_) => "dead_lane",
            Self::VoucherRetryable(_) => "voucher_retryable",
            Self::Refused(RefusalCause::DurableMiss) => "declined",
            Self::Refused(RefusalCause::Transient) => "refused",
            Self::OurFault => "local_fault",
            Self::Corruption => "corruption",
            Self::LegNoProgress => "no_progress",
            Self::Unreachable => "unreachable",
        }
    }
}

/// One failure, judged once: what the acquire loop does about it and who is
/// at fault.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Verdict {
    /// What the acquire loop does.
    pub fault: Fault,
    /// Who is at fault.
    pub cause: Cause,
}

impl Verdict {
    const fn new(fault: Fault, cause: Cause) -> Self {
        Self { fault, cause }
    }
}

/// What a voucher rejection says about who is at fault.
///
/// A rejection of a signature this side produced (`BadSignature`,
/// `WrongSigner`, `BadPreimage`, `ChainIndexZero`, `ChunkPriceMismatch`), or an
/// `Underpaid` with no watermark (no voucher was accepted yet, so this side's
/// own pricing is below the quote), is this side's fault: every source refuses
/// it alike. `PoolExhausted` and `UnanchoredPreimage` heal with a top-up or a
/// resend. Every other reason ends this lane to the source while the pool's
/// deposit stays.
const fn voucher_cause(reason: VoucherRejectReason, has_bundle: bool) -> Cause {
    match reason {
        VoucherRejectReason::Underpaid if !has_bundle => Cause::OurFault,
        VoucherRejectReason::BadSignature
        | VoucherRejectReason::WrongSigner
        | VoucherRejectReason::BadPreimage
        | VoucherRejectReason::ChainIndexZero
        | VoucherRejectReason::ChunkPriceMismatch => Cause::OurFault,
        VoucherRejectReason::PoolExhausted | VoucherRejectReason::UnanchoredPreimage => {
            Cause::VoucherRetryable(reason)
        }
        VoucherRejectReason::WrongPool
        | VoucherRejectReason::WrongProvider
        | VoucherRejectReason::AmountRegression
        | VoucherRejectReason::UnderFold
        | VoucherRejectReason::Underpaid
        | VoucherRejectReason::SpendingCapExhausted
        | VoucherRejectReason::SignerCapExhausted
        | VoucherRejectReason::CapabilityExpired => Cause::DeadLane(reason),
    }
}

/// The voucher rejection `err` carries, with whether it carried a watermark
/// bundle, wherever it landed: in reply to a voucher, or as a mid-stream
/// refusal.
fn rejection(err: &anyhow::Error) -> Option<(VoucherRejectReason, bool)> {
    if let Some(rejected) = err.downcast_ref::<UpstreamVoucherRejected>() {
        return Some((rejected.reason, rejected.bundle.is_some()));
    }
    match err.downcast_ref::<UpstreamRefused>()?.error() {
        StreamError::VoucherRejected { reason, bundle } => Some((*reason, bundle.is_some())),
        StreamError::NotFound | StreamError::Declined | StreamError::Unfunded => None,
    }
}

/// Whether `err` carries a failure of the local store
/// ([`decdn_bao_range::StoreFault`]).
fn is_store_fault(err: &anyhow::Error) -> bool {
    err.downcast_ref::<decdn_bao_range::StoreFault>().is_some()
}

/// Judge `err` once, for the acquire loop and for the caller's view of the
/// source. A node's refusal never ends the fetch on its own (ADR 039 §Failure
/// handling): only a local fault, or a stop the candidate set reached, is
/// fatal.
///
/// The ladder is ordered, and the order is load-bearing: the fetch-wide stops
/// and this side's own faults come before every arm that blames the source,
/// and the residual blames it.
#[must_use]
pub fn verdict(err: &anyhow::Error) -> Verdict {
    use Fault::{Fatal, Source, Transient, Unaffordable};
    if escrow_untracked(err) {
        return Verdict::new(Fatal(FatalScope::Command), Cause::Stopped);
    }
    if err
        .downcast_ref::<crate::source_set::NoAffordableSource>()
        .is_some()
        || err.downcast_ref::<PoolReplaced>().is_some()
        || err
            .downcast_ref::<crate::credential::FundingNeeded>()
            .is_some()
        || err.downcast_ref::<RefusedAfterUntracked>().is_some()
        || err.downcast_ref::<PoolOpenRefused>().is_some()
    {
        return Verdict::new(Fatal(FatalScope::Command), Cause::Stopped);
    }
    if err
        .downcast_ref::<crate::source_set::NoSourceHasBlob>()
        .is_some()
        || err
            .downcast_ref::<crate::source_set::NoNodeWillServe>()
            .is_some()
        || err.downcast_ref::<crate::PriceAboveLimit>().is_some()
    {
        return Verdict::new(Fatal(FatalScope::Item), Cause::Stopped);
    }
    if err.downcast_ref::<HealExhausted>().is_some() {
        let cause = rejection(err).map_or(Cause::Unreachable, |(reason, bundle)| {
            voucher_cause(reason, bundle)
        });
        return Verdict::new(Source, cause);
    }
    if let Some(scope) = local_fault_scope(err) {
        return Verdict::new(Fatal(scope), Cause::OurFault);
    }
    if err.downcast_ref::<BlobTooLarge>().is_some() {
        return Verdict::new(Fatal(FatalScope::Item), Cause::Oversize);
    }
    // Nothing says whether the source's rejection is right. It cools like a
    // failed delivery, so a fetch uses its other sources meanwhile, and a chain
    // that stays unreadable is asked at the cooldown's pace.
    if err.downcast_ref::<ChainReadFailed>().is_some() {
        return Verdict::new(Source, Cause::ChainRead);
    }
    // An unhealed voucher rejection acts as `Unfunded` from its source when it
    // names a funding reason, and as `Declined` otherwise.
    if let Some((reason, bundle)) = rejection(err) {
        let fault = if is_funding_reason(reason) {
            Unaffordable
        } else {
            Source
        };
        return Verdict::new(fault, voucher_cause(reason, bundle));
    }
    if err.downcast_ref::<PoolExhausted>().is_some()
        || err.downcast_ref::<WalletShortfall>().is_some()
    {
        return Verdict::new(
            Unaffordable,
            Cause::VoucherRetryable(VoucherRejectReason::PoolExhausted),
        );
    }
    // A lane build is chain-side: it never blames the source, and it retries
    // unless what failed it is fatal on its own (an escrow no record credits, a
    // pool that cannot pay and cannot be funded, a full disk).
    if let Some(LaneBuildFault(inner)) = err.downcast_ref::<LaneBuildFault>() {
        let inner = verdict(inner);
        return match inner.fault {
            Fatal(_) => inner,
            Source | Unaffordable | Transient => Verdict::new(Transient, Cause::LaneBuild),
        };
    }
    if let Some(refused) = err.downcast_ref::<UpstreamRefused>() {
        return match refused.error() {
            StreamError::Unfunded => {
                Verdict::new(Unaffordable, Cause::Refused(RefusalCause::Transient))
            }
            StreamError::Declined => {
                Verdict::new(Source, Cause::Refused(RefusalCause::DurableMiss))
            }
            StreamError::NotFound | StreamError::VoucherRejected { .. } => {
                Verdict::new(Source, Cause::Refused(RefusalCause::Transient))
            }
        };
    }
    // The rest is the source's to the loop: it cools and its ranges move. A
    // node refusing this client's timestamp ([`refuses_timestamp`]) is not
    // fatal: one node can send the code at will, and its own clock may be the
    // wrong one. `SourceSet::record_fault` counts it as a decline when it
    // arrives before any verified byte of the range, and a fetch that every
    // node refuses this way ends naming the clock (`NoNodeWillServe`).
    Verdict::new(Source, source_cause(err))
}

/// The [`Cause`] of an error that no earlier arm of [`verdict`] took.
fn source_cause(err: &anyhow::Error) -> Cause {
    if err.downcast_ref::<crate::RateAboveCeiling>().is_some() {
        Cause::RateCeiling
    } else if err.downcast_ref::<OfferRefused>().is_some() {
        Cause::OfferRefused
    } else if err.downcast_ref::<crate::OperatorMismatch>().is_some() {
        // The node answered, under another operator than the lane pays: this
        // side refuses the stream, an unscored refusal, and the set rediscovers.
        Cause::OfferRefused
    } else if err.downcast_ref::<crate::ResumeOffsetPastEnd>().is_some() {
        Cause::OurFault
    } else if err.downcast_ref::<crate::LegNoProgress>().is_some() {
        Cause::LegNoProgress
    } else if err.downcast_ref::<crate::PullTimeout>().is_some() {
        Cause::OurDeadline
    } else if let Some(cause) = slow_cause(err) {
        cause
    } else if err.downcast_ref::<crate::UpstreamRateLimited>().is_some() {
        Cause::RateLimited
    } else if refuses_timestamp(err) {
        Cause::TimestampRejected
    } else if err.downcast_ref::<crate::HashMismatch>().is_some()
        || err.downcast_ref::<crate::OverDelivered>().is_some()
    {
        Cause::Corruption
    } else {
        Cause::Unreachable
    }
}

/// Classify `err` for the acquire loop: [`verdict`]'s [`Verdict::fault`].
#[must_use]
pub fn classify(err: &anyhow::Error) -> Fault {
    verdict(err).fault
}

/// Whether `err` is a node refusing this client's request timestamp with
/// `APP_ERR_TIMESTAMP_SKEW` ([`crate::UpstreamTimestampRejected`]).
#[must_use]
pub(crate) fn refuses_timestamp(err: &anyhow::Error) -> bool {
    err.downcast_ref::<crate::UpstreamTimestampRejected>()
        .is_some()
}

/// Whether `err` is a source saying it does not hold the blob. On the wire the
/// same `NotFound` also means load shed or a pool the node cannot confirm yet,
/// so a [`crate::SourceSet`] counts it against a pull-through target only
/// ([`crate::Holder::discovered_holder`]).
#[must_use]
pub fn says_absent(err: &anyhow::Error) -> bool {
    err.downcast_ref::<UpstreamRefused>()
        .is_some_and(|refused| matches!(refused.error(), StreamError::NotFound))
}

/// The kinds of the I/O errors in `err`'s chain.
fn io_kinds(err: &anyhow::Error) -> impl Iterator<Item = std::io::ErrorKind> + '_ {
    err.chain()
        .filter_map(|cause| cause.downcast_ref::<std::io::Error>())
        .map(std::io::Error::kind)
}

/// Whether `err`'s chain holds an I/O error only this machine can fix.
fn is_local_disk_fault(err: &anyhow::Error) -> bool {
    use std::io::ErrorKind;
    io_kinds(err).any(|kind| {
        matches!(
            kind,
            ErrorKind::PermissionDenied
                | ErrorKind::StorageFull
                | ErrorKind::ReadOnlyFilesystem
                | ErrorKind::NotADirectory
                | ErrorKind::IsADirectory
                | ErrorKind::FileTooLarge
        )
    })
}

/// What a fault of this machine stops, or `None` when `err` is not one. A
/// failure to write one entry's export destination ends that entry
/// ([`is_export_file_fault`]); every other local fault meets every entry.
fn local_fault_scope(err: &anyhow::Error) -> Option<FatalScope> {
    if is_export_file_fault(err) {
        return Some(FatalScope::Item);
    }
    (err.downcast_ref::<LocalPullFault>().is_some()
        || is_local_disk_fault(err)
        || is_store_fault(err))
    .then_some(FatalScope::Command)
}

/// Whether `err` is a failure to write one entry's export destination that
/// belongs to that file alone: a permission, a path of the wrong kind, or a
/// file larger than the destination file system allows. A full or read-only
/// disk meets every entry and is not one.
fn is_export_file_fault(err: &anyhow::Error) -> bool {
    use std::io::ErrorKind;
    err.chain()
        .any(<dyn std::error::Error>::is::<crate::ranged_store::ExportFault>)
        && !io_kinds(err)
            .any(|kind| matches!(kind, ErrorKind::StorageFull | ErrorKind::ReadOnlyFilesystem))
        && io_kinds(err).any(|kind| {
            matches!(
                kind,
                ErrorKind::PermissionDenied
                    | ErrorKind::NotADirectory
                    | ErrorKind::IsADirectory
                    | ErrorKind::FileTooLarge
            )
        })
}

#[cfg(test)]
mod tests;
