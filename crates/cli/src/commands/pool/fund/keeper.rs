//! The gateway keeper: every tick, read what the gateway holds and spent, and
//! register a new capability when one is due ([`Reason`]).
//!
//! The keeper counts only the capabilities it registered itself, and it keeps
//! that list in memory: it registers a new one on its own first check. It
//! lists a key before it sends the capability, so a registration whose answer
//! is lost is found on the gateway at the next check instead of repeated. It
//! knows its own by their terms and expiry as well as their key
//! ([`Funding::holds`]).
//!
//! A capability's age is its signed expiry against the wall clock, which is
//! how the gateway drops it: a machine that sleeps wakes to the right age.
//!
//! Every answer comes from the gateway, so a compromised one can ask for as
//! many capabilities as it likes, one per check. The count of capabilities
//! sent, by reason, is what shows it ([`KeeperStatus`]). A capability counts
//! once it is sent, whatever the gateway answers: the gateway can spend one it
//! claims to refuse.

use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use alloy::primitives::Address;
use alloy::signers::local::PrivateKeySigner;
use anyhow::Context as _;
use decdn_common::cli::PoolAssignArgs;
use decdn_common::redact::sanitize_err_chain;
use decdn_incentive::Deployment;
use hyper::StatusCode;
use tokio::time::MissedTickBehavior;

use super::super::super::gateway::EXPIRY_MARGIN_SECS;
use super::super::terms::Terms;
use super::super::{HEAD_READ_TIMEOUT, issuance_now, resolve_expiry, unix_now};
use super::api::{Funding, GatewayApi, Refusal};
use super::sent_to;

/// Why a capability is due.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Reason {
    /// The gateway holds none this keeper registered.
    Missing,
    /// Less than the low-water mark is left under their caps.
    LowWater,
    /// Each one it holds nears its expiry.
    Expiry,
}

impl Reason {
    /// Every reason, in the order the metrics list them.
    const ALL: [Self; 3] = [Self::Missing, Self::LowWater, Self::Expiry];

    /// The reason as the metrics and the log name it.
    const fn label(self) -> &'static str {
        match self {
            Self::Missing => "missing",
            Self::LowWater => "low_water",
            Self::Expiry => "expiry",
        }
    }
}

/// When a new capability is due.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct KeeperConfig {
    /// Register once less than this is left under the caps, in micro-USDC.
    low_water: u64,
    /// How long each capability lives, in seconds.
    lifetime: u64,
    /// How long before its expiry a capability nears it, in seconds.
    lead: u64,
    /// How often the gateway is checked.
    pub(super) interval: Duration,
}

impl KeeperConfig {
    /// The keeper's part of `args`. A capability is renewed two checks before
    /// the gateway drops it, which it does [`EXPIRY_MARGIN_SECS`] before the
    /// expiry, so one failed check leaves no gap.
    ///
    /// # Errors
    ///
    /// The low-water mark is not below the cap, or the lifetime leaves no time
    /// before the renewal: either way each check would register another.
    pub(super) fn from_args(args: &PoolAssignArgs) -> anyhow::Result<Self> {
        let low_water = args
            .low_water_micro_usdc
            .context("--watch needs --low-water-micro-usdc")?;
        let lifetime = args.expiry_secs.context("--watch needs --expiry-secs")?;
        anyhow::ensure!(
            low_water < args.cap_micro_usdc,
            "--low-water-micro-usdc {low_water} must be below --cap-micro-usdc {}: a new \
             capability would be due at every check",
            args.cap_micro_usdc
        );
        let lead = args
            .interval_secs
            .saturating_mul(2)
            .saturating_add(EXPIRY_MARGIN_SECS);
        anyhow::ensure!(
            lifetime > lead,
            "--expiry-secs {lifetime} is too short for --interval-secs {}: a capability is \
             renewed {lead}s before it expires, so give it a longer life than that",
            args.interval_secs
        );
        Ok(Self {
            low_water,
            lifetime,
            lead,
            interval: Duration::from_secs(args.interval_secs),
        })
    }

    /// Whether a capability valid until `expiry` nears it at `now`.
    const fn nears(&self, expiry: u64, now: u64) -> bool {
        now.saturating_add(self.lead) >= expiry
    }
}

/// What the keeper did, updated as it runs.
#[derive(Debug, Default)]
pub(super) struct KeeperStatus {
    missing: AtomicU64,
    low_water: AtomicU64,
    expiry: AtomicU64,
    failures: AtomicU64,
    last_check_unix: AtomicU64,
}

impl KeeperStatus {
    const fn sent(&self, reason: Reason) -> &AtomicU64 {
        match reason {
            Reason::Missing => &self.missing,
            Reason::LowWater => &self.low_water,
            Reason::Expiry => &self.expiry,
        }
    }

    /// The Prometheus text exposition.
    pub(super) fn render(&self) -> String {
        use std::fmt::Write as _;

        let mut out = String::from(
            "# HELP decdn_gateway_keeper_registrations_total Capabilities sent to the gateway, \
             by why one was due.\n# TYPE decdn_gateway_keeper_registrations_total counter\n",
        );
        for reason in Reason::ALL {
            let _ = writeln!(
                out,
                "decdn_gateway_keeper_registrations_total{{reason=\"{}\"}} {}",
                reason.label(),
                self.sent(reason).load(Ordering::Relaxed)
            );
        }
        for (name, kind, help, value) in [
            (
                "decdn_gateway_keeper_failures_total",
                "counter",
                "Checks that could not read the gateway or register a capability.",
                &self.failures,
            ),
            (
                "decdn_gateway_keeper_last_check_unix",
                "gauge",
                "Unix time of the last check that succeeded (0: never).",
                &self.last_check_unix,
            ),
        ] {
            let _ = writeln!(
                out,
                "# HELP {name} {help}\n# TYPE {name} {kind}\n{name} {}",
                value.load(Ordering::Relaxed)
            );
        }
        out
    }
}

/// Keeps one gateway funded under one set of terms.
pub(super) struct Keeper {
    pub(super) api: GatewayApi,
    pub(super) terms: Terms,
    pub(super) keystore: PrivateKeySigner,
    pub(super) deployment: Deployment,
    /// The RPC whose chain head, when it is ahead of the local clock, gives
    /// the time a capability's life starts; `None` for the local clock alone.
    pub(super) rpc_url: Option<String>,
    pub(super) cfg: KeeperConfig,
    pub(super) status: Arc<KeeperStatus>,
    /// The keys this keeper sent a capability for, each with the expiry it
    /// signed.
    pub(super) sent: HashMap<Address, u64>,
}

impl Keeper {
    /// Check the gateway now and then at every interval. A failed check is
    /// logged, counted, and retried at the next one.
    pub(super) async fn run(mut self) -> Infallible {
        let mut tick = tokio::time::interval(self.cfg.interval);
        tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            self.tick().await;
        }
    }

    /// One check, with its outcome recorded.
    pub(super) async fn tick(&mut self) {
        match self.check().await {
            Ok(()) => {
                let now = unix_now().unwrap_or_default();
                self.status.last_check_unix.store(now, Ordering::Relaxed);
            }
            Err(e) => {
                self.status.failures.fetch_add(1, Ordering::Relaxed);
                let gateway = self.api.origin();
                let error = sanitize_err_chain(&e);
                // The gateway answers so when the pool holds too little or the
                // key may not sign for it. Its text is in the error.
                let refused = e
                    .downcast_ref::<Refusal>()
                    .is_some_and(|r| r.status == StatusCode::UNPROCESSABLE_ENTITY);
                if refused {
                    tracing::error!(
                        %gateway,
                        pool = %self.terms.pool_id,
                        error,
                        "the gateway refused the capability; check that the pool is open, \
                         that it has 1 USDC left and 0.10 USDC more for each capability the \
                         gateway holds from it, this one included, and that the signing key \
                         is its owner or an issuer, then top the pool up or restart with \
                         another pool or key; trying again at the next check"
                    );
                } else {
                    tracing::warn!(
                        %gateway,
                        error,
                        "the check failed; trying again at the next one"
                    );
                }
            }
        }
    }

    /// Read the gateway, and register a capability when one is due.
    async fn check(&mut self) -> anyhow::Result<()> {
        let funding = self.api.funding().await?;
        match self.due(&funding, unix_now()?)? {
            Some(reason) => self.register(reason).await,
            None => Ok(()),
        }
    }

    /// Why a new capability is due at the Unix second `now`, or `None` when
    /// none is. Forgets each one the gateway does not hold.
    ///
    /// # Errors
    ///
    /// The gateway holds one that is not near its expiry, and could not read
    /// what it spent.
    fn due(&mut self, funding: &Funding, now: u64) -> anyhow::Result<Option<Reason>> {
        let (cfg, terms) = (self.cfg, &self.terms);
        // The gateway drops an expired one, so once each nears its expiry a
        // missing one is due for that.
        let expired =
            !self.sent.is_empty() && self.sent.values().all(|expiry| cfg.nears(*expiry, now));
        self.sent
            .retain(|key, expiry| funding.holds(terms, *key, *expiry));
        if self.sent.is_empty() && !expired {
            return Ok(Some(Reason::Missing));
        }
        let mut lasting = self
            .sent
            .iter()
            .filter(|(_, expiry)| !cfg.nears(**expiry, now))
            .map(|(key, _)| *key)
            .peekable();
        if lasting.peek().is_none() {
            return Ok(Some(Reason::Expiry));
        }
        let mut left = 0u64;
        for key in lasting {
            let spent = funding.spent(key, self.terms.pool_id)?;
            left = left.saturating_add(self.terms.cap.saturating_sub(spent));
        }
        Ok((left < self.cfg.low_water).then_some(Reason::LowWater))
    }

    /// Sign a capability for the gateway's pending key and send it.
    async fn register(&mut self, reason: Reason) -> anyhow::Result<()> {
        let delegate = self.api.pending().await?;
        // The later of the two clocks: from a chain head that lags, a new
        // capability could be near its expiry already, and due again at every
        // check.
        let now = match &self.rpc_url {
            Some(rpc_url) => issuance_now(rpc_url, HEAD_READ_TIMEOUT)
                .await?
                .max(unix_now()?),
            None => unix_now()?,
        };
        let expiry = resolve_expiry(now, Some(self.cfg.lifetime), None)?;
        let registration = self
            .terms
            .issue(&self.keystore, self.deployment, delegate, expiry)?
            .registration
            .context("--gateway needs --host or --any-host")?;
        self.sent.insert(delegate, expiry);
        self.status.sent(reason).fetch_add(1, Ordering::Relaxed);
        self.api
            .register(&registration)
            .await
            .with_context(|| sent_to(delegate, self.terms.cap, expiry))?;
        tracing::info!(
            gateway = %self.api.origin(),
            reason = reason.label(),
            signer = %delegate,
            cap_micro_usdc = self.terms.cap,
            expiry,
            "registered a capability"
        );
        Ok(())
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests;
