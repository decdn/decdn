use iroh::endpoint::{ConnectionError, StoppedError, VarInt};

use super::{
    PASS_THROUGH_STEP_BYTES, PASS_THROUGH_WINDOW_BYTES, client_left_error, pass_through_frontier,
};
use crate::handlers::client::wire::{PeerFault, is_peer_attributable};

/// Only the client leaving is an abandon. A local close is attributed like the
/// write path attributes it, and a stream this node already closed is a node
/// fault.
#[test]
fn only_the_client_leaving_is_an_abandon() {
    let (stop, abandoned) = client_left_error(Ok(Some(VarInt::from_u32(7))));
    assert!(abandoned && stop.is::<PeerFault>());

    let (lost, abandoned) =
        client_left_error(Err(StoppedError::ConnectionLost(ConnectionError::TimedOut)));
    assert!(abandoned && lost.is::<PeerFault>());
    assert!(
        format!("{lost:#}").contains("timed out"),
        "the connection error stays in the chain: {lost:#}"
    );

    let (local, abandoned) = client_left_error(Err(StoppedError::ConnectionLost(
        ConnectionError::LocallyClosed,
    )));
    assert!(!abandoned && local.is::<PeerFault>());

    let (closed, abandoned) = client_left_error(Ok(None));
    assert!(!abandoned && !is_peer_attributable(&closed));

    let (zero_rtt, abandoned) = client_left_error(Err(StoppedError::ZeroRttRejected));
    assert!(!abandoned && !is_peer_attributable(&zero_rtt));
}

/// The pass-through frontier covers what the stream paid for while that is
/// near, stays within one window of delivery when it is not, and never moves
/// back or closer than the serve leg needs for its next frame.
#[test]
fn the_pass_through_frontier_follows_delivery_in_whole_reads() {
    const STEP: u64 = PASS_THROUGH_STEP_BYTES;
    const WINDOW: u64 = PASS_THROUGH_WINDOW_BYTES;
    assert_eq!(pass_through_frontier(0, 1000), 1000, "a small credit");
    assert_eq!(pass_through_frontier(0, u64::MAX), WINDOW);
    assert_eq!(pass_through_frontier(STEP - 1, u64::MAX), WINDOW);
    assert_eq!(pass_through_frontier(STEP, u64::MAX), STEP + WINDOW);

    let mut last = 0;
    for delivered in (0..5 * WINDOW).step_by(333_333) {
        let frontier = pass_through_frontier(delivered, u64::MAX);
        assert!(frontier >= last, "it moved back at {delivered}");
        assert!(
            frontier <= delivered + WINDOW,
            "past the window at {delivered}"
        );
        assert!(
            frontier > delivered + WINDOW - STEP,
            "too close to delivery at {delivered}"
        );
        last = frontier;
    }
}
