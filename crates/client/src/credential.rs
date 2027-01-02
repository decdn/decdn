//! The delegate's voucher credential and its funding signal (ADR 039 § Client
//! SDK funding signal, ADR 003 § Funding recovery).
//!
//! A delegated client pays from a pool it does not own, under a capability the
//! pool owner signed for its voucher key. It cannot top the pool up. When the
//! capability runs low, the application gets a new one from the owner, for the
//! same key or a new one, and pushes it into the fetch's [`CredentialSlot`].
//! The fetch then ends every stream on the old capability at a voucher boundary
//! and goes on under the new one, from the delivered frontier. Nothing is
//! fetched or paid twice.
//!
//! The fetch computes the signal itself, with no chain read: the capability's
//! headroom against every voucher signed under its key (earlier fetches'
//! recorded spend at any provider, plus this fetch's lanes), the money the
//! remaining work needs at the highest rate a node quoted, and the time to the
//! capability's expiry ([`FundingEvent::RunningLow`]).

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use alloy::primitives::{Address, B256, U256};
use alloy::signers::local::PrivateKeySigner;
use decdn_incentive::SignedCapability;

use crate::PoolContext;
use crate::pace::RunSpeed;

/// How long a delegated fetch, at the exhausted candidate set, waits for the
/// application to swap in a new credential before it ends with
/// [`FundingNeeded::NewCapability`]. One minute is time for an application to
/// ask the pool owner's backend for a fresh capability; a fetch with no one to
/// ask sets a zero wait ([`CredentialSlot::with_swap_wait`]).
pub const CREDENTIAL_SWAP_WAIT: Duration = Duration::from_mins(1);

/// The node's capability-expiry margin at the default redeem interval: inside
/// it a node accepts no voucher for the capability (ADR 003 § Revocation).
pub(crate) const NODE_EXPIRY_MARGIN_SECS: u64 = decdn_common::config::capability_expiry_margin_secs(
    decdn_common::config::DEFAULT_REDEEM_INTERVAL_SECS,
);

/// One voucher credential: the key that signs vouchers and the capability the
/// pool owner signed for it.
#[derive(Clone, Debug)]
pub struct Credential {
    /// The voucher-signing key the capability names.
    pub signer: Arc<PrivateKeySigner>,
    /// The owner-signed capability (the `dcap1` grant) that lets `signer`
    /// spend from the pool.
    pub capability: SignedCapability,
}

/// A voucher key that is not the signer its capability names. Every voucher
/// it signed would be refused, so a slot never holds it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("voucher key {key} is not the signer {capability_signer} its capability names")]
pub struct CredentialMismatch {
    /// The voucher-signing key.
    pub key: Address,
    /// The signer the capability names.
    pub capability_signer: Address,
}

impl Credential {
    /// `signer` with `capability`, when the capability names `signer`.
    fn checked(
        signer: Arc<PrivateKeySigner>,
        capability: SignedCapability,
    ) -> Result<Self, CredentialMismatch> {
        let (key, capability_signer) = (signer.address(), capability.capability.signer);
        if key != capability_signer {
            return Err(CredentialMismatch {
                key,
                capability_signer,
            });
        }
        Ok(Self { signer, capability })
    }

    /// Whether a lane on `ctx` can pay under this credential: the same key, on
    /// the pool the capability draws from.
    fn fits(&self, ctx: &PoolContext) -> bool {
        ctx.client_signer.address() == self.signer.address()
            && ctx.pool_id == self.capability.capability.pool_id
    }
}

/// The current credential and how many swaps produced it.
#[derive(Clone, Debug)]
struct Current {
    generation: u64,
    credential: Credential,
}

#[derive(Debug)]
struct SlotInner {
    current: tokio::sync::watch::Sender<Current>,
    events: tokio::sync::watch::Sender<Option<FundingEvent>>,
    swap_wait: std::sync::Mutex<Duration>,
    /// What earlier fetches signed under a key, from the application's local
    /// lane records ([`CredentialSlot::record_spend`]).
    recorded: std::sync::Mutex<Option<(Address, U256)>>,
}

/// A delegated fetch's voucher credential, which the application can swap at
/// any time. Clones share one slot.
///
/// A source provider reads [`Self::current`] when it builds a lane, and puts
/// its key and capability in the lane's [`PoolContext`]. After a
/// [`Self::swap`], the fetch ends every live stream at its next chunk-group
/// boundary, where its pay-ahead stops, and opens new ones under the new
/// credential.
///
/// The new capability names the same signer key or a new one. A capability for
/// the same key must lower neither the cap nor the expiry of the one before it:
/// a node that holds the earlier one keeps it otherwise, and refuses the key
/// once its terms run out. What the key has spent counts against the new cap.
#[derive(Clone, Debug)]
pub struct CredentialSlot {
    inner: Arc<SlotInner>,
}

impl CredentialSlot {
    /// A slot that holds `capability` for `signer`, with the
    /// [`CREDENTIAL_SWAP_WAIT`] wait.
    ///
    /// # Errors
    ///
    /// [`CredentialMismatch`] when the capability names another signer.
    pub fn new(
        signer: Arc<PrivateKeySigner>,
        capability: SignedCapability,
    ) -> Result<Self, CredentialMismatch> {
        let (current, _) = tokio::sync::watch::channel(Current {
            generation: 0,
            credential: Credential::checked(signer, capability)?,
        });
        let (events, _) = tokio::sync::watch::channel(None);
        Ok(Self {
            inner: Arc::new(SlotInner {
                current,
                events,
                swap_wait: std::sync::Mutex::new(CREDENTIAL_SWAP_WAIT),
                recorded: std::sync::Mutex::new(None),
            }),
        })
    }

    /// Wait `wait` for a swap at the exhausted candidate set. The slot and
    /// every clone of it share the wait.
    #[must_use]
    pub fn with_swap_wait(self, wait: Duration) -> Self {
        *self
            .inner
            .swap_wait
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = wait;
        self
    }

    fn recorded_lock(&self) -> std::sync::MutexGuard<'_, Option<(Address, U256)>> {
        self.inner
            .recorded
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Record that earlier fetches signed `spent` micro-USDC of vouchers under
    /// `signer`, across every lane the application's local records hold for
    /// it, at any provider. The fetch counts it toward the capability's spend
    /// for the running-low signal and the [`FundingNeeded`] cause, on top of
    /// what its own lanes sign past their recorded priors. One key's record
    /// is held at a time; a key with no record counts from zero.
    pub fn record_spend(&self, signer: Address, spent: U256) {
        *self.recorded_lock() = Some((signer, spent));
    }

    /// What earlier fetches signed under `signer` ([`Self::record_spend`]).
    pub(crate) fn recorded_spend(&self, signer: Address) -> U256 {
        self.recorded_lock()
            .filter(|(recorded, _)| *recorded == signer)
            .map_or(U256::ZERO, |(_, spent)| spent)
    }

    /// Put `capability` for `signer` in the slot. Every fetch that holds the
    /// slot ends its streams on the old credential and goes on under this one:
    /// on the same lanes for the same key, and on new lanes for a new one.
    ///
    /// # Errors
    ///
    /// [`CredentialMismatch`] when the capability names another signer. The
    /// slot keeps its credential.
    pub fn swap(
        &self,
        signer: Arc<PrivateKeySigner>,
        capability: SignedCapability,
    ) -> Result<(), CredentialMismatch> {
        let credential = Credential::checked(signer, capability)?;
        self.inner.current.send_modify(|current| {
            current.generation = current.generation.saturating_add(1);
            current.credential = credential;
        });
        // The signal is of the credential before this one.
        self.report(None);
        Ok(())
    }

    /// The credential a new lane signs under.
    #[must_use]
    pub fn current(&self) -> Credential {
        self.inner.current.borrow().credential.clone()
    }

    /// How many swaps the slot has taken.
    #[must_use]
    pub fn generation(&self) -> u64 {
        self.inner.current.borrow().generation
    }

    /// The pool the current capability draws from.
    #[must_use]
    pub fn pool_id(&self) -> B256 {
        self.inner
            .current
            .borrow()
            .credential
            .capability
            .capability
            .pool_id
    }

    /// How long a fetch at the exhausted candidate set waits for a swap.
    #[must_use]
    pub fn swap_wait(&self) -> Duration {
        *self
            .inner
            .swap_wait
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// The fetch's funding signal: the latest [`FundingEvent`], or `None`
    /// while the credential covers the work. The value changes when the
    /// signal changes.
    #[must_use]
    pub fn funding_events(&self) -> tokio::sync::watch::Receiver<Option<FundingEvent>> {
        self.inner.events.subscribe()
    }

    /// Publish `event` when it differs from the last one.
    pub(crate) fn report(&self, event: Option<FundingEvent>) {
        self.inner.events.send_if_modified(|last| {
            let changed = *last != event;
            if changed {
                *last = event;
            }
            changed
        });
    }

    /// Wait until the slot takes a swap past `generation`.
    pub(crate) async fn swapped_since(&self, generation: u64) {
        let mut rx = self.inner.current.subscribe();
        // The sender lives as long as the slot, so the wait ends only on a swap.
        let _ = rx.wait_for(|current| current.generation > generation).await;
    }

    /// Whether `ctx` cannot sign under the current credential: it is on another
    /// key, or on another pool.
    pub(crate) fn is_stale(&self, ctx: &std::sync::Mutex<PoolContext>) -> bool {
        let current = self.current();
        ctx.lock().map_or(true, |ctx| !current.fits(&ctx))
    }

    /// Put the current capability in `ctx`, when `ctx` is on its key and pool,
    /// so the lane's next open presents it. The lane keeps its voucher totals.
    pub(crate) fn renew(&self, ctx: &std::sync::Mutex<PoolContext>) {
        let current = self.current();
        if let Ok(mut ctx) = ctx.lock()
            && current.fits(&ctx)
        {
            ctx.capability = Some(current.capability);
        }
    }
}

/// A delegated fetch's funding signal ([`CredentialSlot::funding_events`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum FundingEvent {
    /// The capability is about to stop paying: its headroom is short of the
    /// remaining work plus one credit window, its expiry is inside the node's
    /// expiry margin, or the nodes refuse it. The application swaps in a new
    /// credential.
    RunningLow {
        /// The capability's spending cap less every voucher signed under its
        /// key: earlier fetches' recorded spend and this fetch's, in
        /// micro-USDC.
        headroom: U256,
        /// The remaining work's bytes at the highest rate a node quoted, in
        /// micro-USDC.
        projected_need: U256,
        /// The capability's expiry, in Unix seconds.
        expires_at: u64,
    },
}

/// Why a delegated fetch needs a new capability.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum CapabilityCause {
    /// The vouchers signed under it reached its spending cap.
    CapSpent,
    /// It expires inside the node's expiry margin.
    Expired,
    /// Nodes refuse it although its cap and expiry still cover the work, as
    /// when its registered on-chain terms are spent at other nodes.
    Refused,
}

impl std::fmt::Display for CapabilityCause {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::CapSpent => "has spent its cap",
            Self::Expired => "has expired",
            Self::Refused => "was refused by nodes",
        })
    }
}

/// The typed end of a delegated fetch that no node serves at its funding.
/// It is fatal to the command ([`crate::classify`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum FundingNeeded {
    /// The capability no longer pays, and no swap that nodes accept came within
    /// the slot's wait. The pool owner issues a new capability, for the same
    /// signer key with larger terms or for a new one.
    #[error(
        "funding needed: the capability for pool {pool} {cause}, and no new credential that \
         nodes accept came"
    )]
    NewCapability {
        /// The pool the capability draws from.
        pool: B256,
        /// Why the capability no longer pays.
        cause: CapabilityCause,
    },
    /// The capability still covers the work, but nodes refuse the funding
    /// `Unfunded`. Only the pool owner can fix it: by a top-up, or, when other
    /// clients of the signer key have spent its cap (a node refuses that the
    /// same way), by a new capability: one for a new key, or one for the same
    /// key with a higher cap and no earlier expiry.
    #[error(
        "funding needed: the capability covers the work, but the nodes refuse the funding of \
         pool {pool}; its owner must top it up"
    )]
    PublisherPool {
        /// The pool that cannot pay.
        pool: B256,
    },
}

/// What a run of several fetches still needs, shared by every fetch of the
/// run, so a delegated credential's running-low signal prices the run as one:
/// the content bytes the run still plans, and the highest quote any lane of
/// the run got. Without it, each fetch prices only its own work at its own
/// lanes' quotes, and the fetches of one run publish differing signals to
/// the one slot.
#[derive(Debug, Default)]
#[doc(hidden)]
pub struct RunDemand {
    /// The content bytes the run still plans to fetch.
    pub(crate) outstanding: AtomicU64,
    /// The highest rate and voucher interval any lane of the run was quoted.
    pub(crate) quotes: QuoteMax,
    /// How fast the run's fetches verify bytes together.
    pub(crate) speed: RunSpeed,
}

impl RunDemand {
    /// Set the run's planned work to `bytes`.
    pub fn plan(&self, bytes: u64) {
        self.outstanding.store(bytes, Ordering::Relaxed);
    }

    /// Take `bytes` that landed or that no fetch needs any more off the
    /// run's planned work.
    pub fn done(&self, bytes: u64) {
        self.outstanding
            .update(Ordering::Relaxed, Ordering::Relaxed, |left| {
                left.saturating_sub(bytes)
            });
    }

    /// The content bytes the run still plans to fetch.
    pub fn outstanding(&self) -> u64 {
        self.outstanding.load(Ordering::Relaxed)
    }
}

/// The highest rate and voucher interval any lane of one fetch was quoted.
#[derive(Debug, Default)]
#[doc(hidden)]
pub struct QuoteMax {
    rate_per_mb: AtomicU64,
    interval_bytes: AtomicU64,
}

impl QuoteMax {
    /// Fold one lane's quote in.
    pub(crate) fn observe(&self, rate_per_mb: u64, interval_bytes: u64) {
        self.rate_per_mb.fetch_max(rate_per_mb, Ordering::Relaxed);
        self.interval_bytes
            .fetch_max(interval_bytes, Ordering::Relaxed);
    }

    /// The highest rate quoted, in micro-USDC per MB.
    pub(crate) fn rate_per_mb(&self) -> u64 {
        self.rate_per_mb.load(Ordering::Relaxed)
    }

    /// The longest voucher interval quoted, in bytes.
    pub(crate) fn interval_bytes(&self) -> u64 {
        self.interval_bytes.load(Ordering::Relaxed)
    }
}

/// The cost of `bytes` at `rate_per_mb`, rounded up.
fn cost(bytes: u64, rate_per_mb: u64) -> U256 {
    U256::from(bytes)
        .saturating_mul(U256::from(rate_per_mb))
        .div_ceil(U256::from(decdn_protocol::MB_BYTES))
}

/// The local view of one capability against the work left.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct CredentialView {
    /// The capability's spending cap less everything signed under its key.
    pub(crate) headroom: U256,
    /// The remaining work at the highest quoted rate.
    pub(crate) projected_need: U256,
    /// The credit the payer holds ahead of delivery at one node, at its cap
    /// (ADR 003 § Credit Window): payment signed under the capability that no
    /// delivered byte covers yet. The payer pays this far ahead of the work it
    /// has received, so the capability must cover it beyond the remaining work.
    pub(crate) window: U256,
    /// The capability's expiry, in Unix seconds.
    pub(crate) expires_at: u64,
    /// Whether `now` lies inside the node's expiry margin.
    pub(crate) expiring: bool,
}

impl CredentialView {
    /// The view of `credential` after `signed` micro-USDC of vouchers under
    /// it, with `remaining_bytes` of work left at `quotes`, at Unix second
    /// `now`.
    pub(crate) fn of(
        credential: &Credential,
        signed: U256,
        remaining_bytes: u64,
        quotes: &QuoteMax,
        now: u64,
    ) -> Self {
        let capability = &credential.capability.capability;
        let rate = quotes.rate_per_mb();
        Self {
            headroom: U256::from(capability.spending_cap).saturating_sub(signed),
            projected_need: cost(remaining_bytes, rate),
            window: U256::from(
                crate::payer_window::PayerWindows::process()
                    .policy()
                    .cap_micro_usdc,
            )
            .max(cost(quotes.interval_bytes(), rate)),
            expires_at: capability.expiry,
            expiring: decdn_common::config::inside_capability_expiry_margin(
                capability.expiry,
                NODE_EXPIRY_MARGIN_SECS,
                now,
            ),
        }
    }

    /// Whether the headroom falls short of the remaining work plus one
    /// credit window.
    pub(crate) fn short(&self) -> bool {
        self.headroom < self.projected_need.saturating_add(self.window)
    }

    /// The running-low signal, or `None` while the capability covers the
    /// work.
    pub(crate) fn event(&self) -> Option<FundingEvent> {
        (self.short() || self.expiring).then(|| self.running_low())
    }

    /// The signal of a fetch at its exhausted set, which waits for a new
    /// capability when [`Self::funding_cause`] names a `cause`: the wait asks
    /// for one, also when nodes refuse a capability that covers the work.
    pub(crate) fn wait_event(&self, cause: Option<CapabilityCause>) -> Option<FundingEvent> {
        self.event().or(cause.map(|_| self.running_low()))
    }

    const fn running_low(&self) -> FundingEvent {
        FundingEvent::RunningLow {
            headroom: self.headroom,
            projected_need: self.projected_need,
            expires_at: self.expires_at,
        }
    }

    /// Why the capability no longer pays, from the local view: expiry first,
    /// then a spent cap. `None` when both still cover the work.
    pub(crate) fn cause(&self) -> Option<CapabilityCause> {
        if self.expiring {
            Some(CapabilityCause::Expired)
        } else if self.short() {
            Some(CapabilityCause::CapSpent)
        } else {
            None
        }
    }

    /// Why a delegated fetch needs a new capability at its exhausted set, or
    /// `None` when the capability still covers the work and only the pool
    /// owner can help. The local [`Self::cause`] comes first. A cap with
    /// nothing left is spent even when no work is priced yet. A capability
    /// nodes refused (`capability_refused`) while it still covers the work
    /// reads as refused.
    pub(crate) fn funding_cause(&self, capability_refused: bool) -> Option<CapabilityCause> {
        self.cause()
            .or(self.headroom.is_zero().then_some(CapabilityCause::CapSpent))
            .or(capability_refused.then_some(CapabilityCause::Refused))
    }
}

/// What a lane signed past the prior its context was built with: its
/// committed amount less the recorded amount it resumed from.
pub(crate) fn signed_past_prior(
    ctx: &std::sync::Mutex<PoolContext>,
    ledger: &crate::PoolLedger,
) -> U256 {
    let prior = ctx.lock().map_or(U256::ZERO, |ctx| ctx.prior_amount);
    ledger.committed().amount.saturating_sub(prior)
}

/// The current Unix second, or `0` when the clock reads before the epoch.
pub(crate) fn unix_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // tests
mod tests;
