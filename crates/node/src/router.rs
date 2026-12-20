//! The accept loop of the node's endpoint: it completes each inbound QUIC
//! handshake and hands the connection to the handler of its ALPN.
//!
//! The node runs this loop and not iroh's own `Router`, because that one puts
//! no deadline on a handshake and does not report one that fails.
//!
//! # Unfinished handshakes
//!
//! [`crate::dispatch::ConnectionLimiter`] sees only finished handshakes. An
//! unfinished one costs the node one TLS signature and, measured on loopback,
//! about 80 KB of connection state. Its sender pays one or two datagrams and
//! can forge the source address. Two rules bound it (ADR 005 § Connection
//! lifetime):
//!
//! - **A deadline.** A handshake that does not complete within
//!   [`HANDSHAKE_DEADLINE`] is closed. The QUIC idle timeout cannot do this:
//!   each packet of the sender starts it again, and the sender can write valid
//!   first-flight packets without an answer from the node.
//! - **A cap on unproven senders.** At most [`MAX_UNPROVEN_HANDSHAKES`]
//!   handshakes are open whose source address nothing proves. The node answers
//!   each further one with a QUIC `Retry`, which keeps no state. An honest
//!   dialer returns the token, which proves its address, and is accepted.
//!
//! The loop refuses no sender for the cap, so a flood that fills it does not
//! lock honest dialers out. One kind of dial can still fail while it is full: a
//! dial to two direct addresses at once gets a token for each, and iroh's QUIC
//! library can return a token from the wrong address.
//!
//! Attempts with a proven address and attempts through a relay, which
//! authenticates its sender, are outside the cap. Only the deadline bounds
//! them.

use std::sync::Arc;
use std::time::Duration;

use anyhow::Context as _;
use iroh::Endpoint;
use iroh::endpoint::{Connection, Incoming, IncomingAddr};
use iroh::protocol::DynProtocolHandler;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::{JoinError, JoinSet};
use tokio_util::sync::CancellationToken;
use tokio_util::task::AbortOnDropHandle;
use tracing::Instrument as _;

use crate::metrics::Metrics;

/// How long an inbound handshake can take, from its first packet to the end.
/// An honest one needs two round trips, so this leaves room to send lost
/// packets again on a slow path.
const HANDSHAKE_DEADLINE: Duration = Duration::from_secs(10);

/// The open handshakes from unproven addresses the node holds before it asks
/// for proof. To keep the cap full, a sender must start 300 handshakes a second.
/// Measured on loopback, that holds 270 MB of connection state, and up to 500 MB
/// while handshakes that timed out together still close: QUIC keeps a closed
/// connection for a few seconds. With what the allocator does not give back,
/// the process grows to about 800 MB.
const MAX_UNPROVEN_HANDSHAKES: usize = 3000;

/// The handler of each ALPN, in the order the node prefers them.
pub(crate) type Handlers = Vec<(&'static [u8], Box<dyn DynProtocolHandler>)>;

/// The bounds on unfinished handshakes. [`Default`] is what the node runs.
#[derive(Debug, Clone, Copy)]
pub(crate) struct HandshakeLimits {
    /// See [`MAX_UNPROVEN_HANDSHAKES`].
    unproven: usize,
    /// See [`HANDSHAKE_DEADLINE`].
    deadline: Duration,
}

impl Default for HandshakeLimits {
    fn default() -> Self {
        Self {
            unproven: MAX_UNPROVEN_HANDSHAKES,
            deadline: HANDSHAKE_DEADLINE,
        }
    }
}

/// The running accept loop. Dropping it aborts the loop and every connection;
/// [`Router::shutdown`] also closes the endpoint.
#[derive(Debug)]
pub(crate) struct Router {
    stop: CancellationToken,
    task: AbortOnDropHandle<()>,
}

impl Router {
    /// Register the ALPNs of `handlers` on `endpoint` and start to accept.
    pub(crate) fn spawn(
        endpoint: Endpoint,
        handlers: Handlers,
        limits: HandshakeLimits,
        metrics: Arc<Metrics>,
    ) -> Self {
        endpoint.set_alpns(handlers.iter().map(|(alpn, _)| alpn.to_vec()).collect());
        let stop = CancellationToken::new();
        let acceptor = Arc::new(Acceptor {
            handlers,
            unproven: Arc::new(Semaphore::new(limits.unproven)),
            deadline: limits.deadline,
            metrics,
        });
        let accept_loop = accept_loop(endpoint, acceptor, stop.clone());
        Self {
            stop,
            task: AbortOnDropHandle::new(tokio::spawn(accept_loop.in_current_span())),
        }
    }

    /// Stop accepting, cancel every handler, and close the endpoint.
    pub(crate) async fn shutdown(self) -> Result<(), JoinError> {
        self.stop.cancel();
        self.task.await
    }
}

/// Accept connections until `stop` fires or the endpoint closes, then cancel
/// the handlers and close the endpoint.
async fn accept_loop(endpoint: Endpoint, acceptor: Arc<Acceptor>, stop: CancellationToken) {
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            biased;
            () = stop.cancelled() => break,
            Some(ended) = connections.join_next() => {
                if let Err(err) = ended {
                    tracing::error!(error = %err, "connection task panicked");
                }
            }
            incoming = endpoint.accept() => {
                let Some(incoming) = incoming else { break };
                let Some((incoming, slot)) = acceptor.admit(incoming) else { continue };
                let span = tracing::info_span!(
                    "router.accept",
                    me = %endpoint.id().fmt_short(),
                    remote = tracing::field::Empty,
                    alpn = tracing::field::Empty,
                );
                connections.spawn(Arc::clone(&acceptor).serve(incoming, slot).instrument(span));
            }
        }
    }
    connections.shutdown().await;
    endpoint.close().await;
}

/// What every connection task shares.
struct Acceptor {
    handlers: Handlers,
    /// The free places for open handshakes from unproven addresses.
    unproven: Arc<Semaphore>,
    /// See [`HANDSHAKE_DEADLINE`].
    deadline: Duration,
    metrics: Arc<Metrics>,
}

impl Acceptor {
    /// Let an attempt start its handshake, with its place under the cap when it
    /// needs one. With the cap full, answer it with a `Retry` instead.
    fn admit(&self, incoming: Incoming) -> Option<(Incoming, Option<OwnedSemaphorePermit>)> {
        if !needs_proof(&incoming.remote_addr(), incoming.remote_addr_validated()) {
            return Some((incoming, None));
        }
        if let Ok(slot) = Arc::clone(&self.unproven).try_acquire_owned() {
            return Some((incoming, Some(slot)));
        }
        self.metrics.dispatch_address_validation_retry();
        tracing::trace!(remote = ?incoming.remote_addr(), "asked for proof of address");
        if let Err(err) = incoming.retry() {
            err.into_incoming().refuse();
        }
        None
    }

    /// Complete one handshake within the deadline, then run its handler. `slot`
    /// is free again once the handshake ends.
    #[allow(clippy::cognitive_complexity)] // the log macros, not the branches
    async fn serve(self: Arc<Self>, incoming: Incoming, slot: Option<OwnedSemaphorePermit>) {
        let remote = incoming.remote_addr();
        let proven = slot.is_none();
        let handshake = handshake(incoming, &self.handlers);
        let outcome = tokio::time::timeout(self.deadline, handshake).await;
        drop(slot);
        match outcome {
            Ok(Ok((handler, connection))) => {
                if let Err(err) = handler.accept(connection).await {
                    tracing::warn!(error = %err, "connection handler failed");
                }
            }
            Ok(Err(err)) => {
                let error = format!("{err:#}");
                tracing::debug!(?remote, proven, error, "handshake failed");
            }
            Err(_) => {
                self.metrics.dispatch_handshake_timeout();
                tracing::debug!(?remote, proven, "handshake timed out");
            }
        }
    }
}

/// Whether nothing proves that the sender at `from` receives what the node
/// sends there. `validated` means that the attempt carries a token from that
/// address.
const fn needs_proof(from: &IncomingAddr, validated: bool) -> bool {
    !validated && !matches!(from, IncomingAddr::Relay { .. })
}

/// Complete the handshake of `incoming` and find the handler of its ALPN.
async fn handshake(
    incoming: Incoming,
    handlers: &Handlers,
) -> anyhow::Result<(&dyn DynProtocolHandler, Connection)> {
    let mut accepting = incoming.accept()?;
    let alpn = accepting.alpn().await?;
    let (_, handler) = handlers
        .iter()
        .find(|(own, _)| *own == alpn)
        .context("no handler for the ALPN")?;
    let connection = accepting.await?;
    tracing::Span::current()
        .record(
            "alpn",
            tracing::field::display(String::from_utf8_lossy(&alpn)),
        )
        .record(
            "remote",
            tracing::field::display(connection.remote_id().fmt_short()),
        );
    Ok((&**handler, connection))
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]
mod tests;
