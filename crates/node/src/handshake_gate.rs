//! Address validation for inbound QUIC handshakes under a flood.
//!
//! # Problem
//!
//! iroh's `Router` accepts each inbound connection attempt at once. An attempt
//! then costs the node about 80 KB of connection state until the handshake
//! completes or times out ([`crate::runtime`]'s 30 s idle timeout), and one TLS
//! signature. The sender pays one or two datagrams and needs no real source
//! address, so it can send them faster than the node sheds them. The
//! [`crate::dispatch::ConnectionLimiter`] sees only finished handshakes.
//!
//! # Solution
//!
//! [`HandshakeGate`] accepts [`UNVALIDATED_PER_SEC`] unvalidated direct attempts
//! in each second. Past that it answers each one with a QUIC `Retry`, which
//! keeps no state. An honest dialer sends the token back, which proves its
//! address, and connects one round trip later. A sender that forged its source
//! address never sees the token.
//!
//! The gate never refuses an attempt, so a flood that spends the budget costs
//! honest dialers a round trip and not the node. It does not stop a sender that
//! answers the `Retry` from its own address.
//!
//! A relayed attempt passes uncounted: the relay authenticates its sender, so
//! there is no address to validate.
//!
//! The gate counts attempts per second, not open handshakes, because the
//! `Router` does not report a handshake that fails.

use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use iroh::endpoint::{Incoming, IncomingAddr};
use iroh::protocol::{IncomingFilter, IncomingFilterOutcome};

use crate::metrics::Metrics;

/// The unvalidated direct attempts the node accepts in one window. With the
/// 30 s handshake timeout it holds at most about 3000 unfinished handshakes,
/// about 240 MB. A full work pool of the default 256 slots turns over about 85
/// connections a second ([`crate::dispatch::PREEMPT_GRACE`]), so the node could
/// not serve a steady rate above this one.
pub(crate) const UNVALIDATED_PER_SEC: u32 = 100;

/// The window [`UNVALIDATED_PER_SEC`] counts over.
const WINDOW: Duration = Duration::from_secs(1);

/// Decides which inbound connection attempts must prove their source address
/// before the node spends a handshake on them.
#[derive(Debug)]
pub(crate) struct HandshakeGate {
    /// The unvalidated direct attempts one window accepts.
    limit: u32,
    /// The current window.
    window: Mutex<Window>,
    /// Counts each `Retry`.
    metrics: Arc<Metrics>,
}

/// One counting window.
#[derive(Debug)]
struct Window {
    /// When the window opened.
    opened: Instant,
    /// The unvalidated direct attempts accepted since.
    accepted: u32,
}

impl HandshakeGate {
    /// A gate that accepts `limit` unvalidated direct attempts in each second.
    pub(crate) fn new(limit: u32, metrics: Arc<Metrics>) -> Self {
        Self {
            limit,
            window: Mutex::new(Window {
                opened: Instant::now(),
                accepted: 0,
            }),
            metrics,
        }
    }

    /// The gate as the filter the `Router` asks about each attempt.
    pub(crate) fn into_filter(self) -> IncomingFilter {
        Arc::new(move |incoming: &Incoming| {
            self.judge(
                matches!(incoming.remote_addr(), IncomingAddr::Ip(_)),
                incoming.remote_addr_validated(),
                Instant::now(),
            )
        })
    }

    /// The verdict on an attempt that arrives at `now`: `direct` when it comes
    /// from an IP address, `validated` when it carries a token that proves it.
    fn judge(&self, direct: bool, validated: bool, now: Instant) -> IncomingFilterOutcome {
        if validated || !direct || self.admit_unvalidated(now) {
            return IncomingFilterOutcome::Accept;
        }
        self.metrics.dispatch_address_validation_retry();
        IncomingFilterOutcome::Retry
    }

    /// Take one place in the window that `now` falls in, or `false` when it has
    /// none left.
    fn admit_unvalidated(&self, now: Instant) -> bool {
        let mut window = self.window.lock().unwrap_or_else(PoisonError::into_inner);
        if now.saturating_duration_since(window.opened) >= WINDOW {
            *window = Window {
                opened: now,
                accepted: 0,
            };
        }
        if window.accepted >= self.limit {
            return false;
        }
        window.accepted += 1;
        true
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]
mod tests;
