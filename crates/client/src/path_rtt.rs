//! The QUIC path RTT of a connection: what discovery and the peer store read
//! as a node's distance.
//!
//! A first exchange on a new connection rides the relay until hole punching
//! selects a direct path, and the relay path says little about the direct
//! path the paid stream then uses. An answer counts at once with the selected
//! path's estimate, marked direct or not. The fetch records each node's path
//! RTT into the peer store again once its lanes have run, when the paid
//! traffic has had time to select the direct path.
//!
//! The RTT is the transport's own estimate, never the time from a request to
//! its answer: a node can do work before it answers (an origin read on a
//! miss), and that work says nothing about how far away the node is.

use std::time::Duration;

use iroh::endpoint::Connection;

/// A path RTT and whether it is the direct path's.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PathRtt {
    /// The RTT estimate.
    pub(crate) rtt: Duration,
    /// Whether a direct path reported the estimate. When `false`, the
    /// estimate is the relay path's, and says little about how far away the
    /// peer is.
    pub(crate) direct: bool,
}

impl PathRtt {
    /// The RTT in milliseconds.
    pub(crate) fn ms(self) -> f64 {
        self.rtt.as_secs_f64() * 1000.0
    }
}

/// `conn`'s path RTT now: the estimate of the path it sends on, direct or
/// relayed. `None` only when the connection has no open path, which a closed
/// connection reports. It waits for nothing.
pub(crate) fn path_rtt(conn: &Connection) -> Option<PathRtt> {
    conn.paths()
        .iter()
        .find(iroh::endpoint::Path::is_selected)
        .map(|path| PathRtt {
            rtt: path.rtt(),
            direct: path.is_ip(),
        })
}
