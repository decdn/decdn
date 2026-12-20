use super::DEFAULT_RPC_CALL_TIMEOUT;
use alloy::providers::{Provider, ProviderBuilder};
use alloy::rpc::client::RpcClient;
use alloy::transports::{TransportError, TransportErrorKind, TransportFut};
use alloy_json_rpc::{RequestPacket, ResponsePacket};
use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

/// Dispatches every request into a future that never completes, counting
/// each dispatch.
#[derive(Clone, Debug, Default)]
struct HangingTransport {
    /// Requests dispatched so far.
    calls: Arc<AtomicUsize>,
}

impl tower::Service<RequestPacket> for HangingTransport {
    type Response = ResponsePacket;
    type Error = TransportError;
    type Future = TransportFut<'static>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, _req: RequestPacket) -> Self::Future {
        self.calls.fetch_add(1, Ordering::Relaxed);
        Box::pin(std::future::pending())
    }
}

/// A `Provider` on which every RPC hangs forever. Pair with
/// `#[tokio::test(start_paused = true)]` so the deadline fires instantly.
pub(crate) fn hanging_provider() -> impl Provider + Clone {
    counting_hanging_provider().0
}

/// A [`hanging_provider`] plus a count of the requests dispatched to it.
pub(crate) fn counting_hanging_provider() -> (impl Provider + Clone, Arc<AtomicUsize>) {
    let transport = HangingTransport::default();
    let calls = Arc::clone(&transport.calls);
    // `is_local = false`: the local flag only relaxes alloy's own polling
    // cadences, and nothing here should imply this endpoint is fast.
    let provider = ProviderBuilder::new().connect_client(RpcClient::new(transport, false));
    (provider, calls)
}

/// One request a [`SlowFailingTransport`] took: when, and its JSON text.
pub(crate) type RecordedRequest = (tokio::time::Instant, String);

/// Records every request, then fails it after the delay of its place in the
/// call order. The last delay serves every later call too.
#[derive(Clone, Debug)]
struct SlowFailingTransport {
    delays: Arc<[Duration]>,
    log: Arc<Mutex<Vec<RecordedRequest>>>,
}

impl tower::Service<RequestPacket> for SlowFailingTransport {
    type Response = ResponsePacket;
    type Error = TransportError;
    type Future = TransportFut<'static>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: RequestPacket) -> Self::Future {
        let text = serde_json::to_string(&req).unwrap_or_default();
        let mut log = self
            .log
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let delay = self
            .delays
            .get(log.len())
            .or(self.delays.last())
            .copied()
            .unwrap_or_default();
        log.push((tokio::time::Instant::now(), text));
        drop(log);
        Box::pin(async move {
            tokio::time::sleep(delay).await;
            Err(TransportErrorKind::custom_str("slow failing transport"))
        })
    }
}

/// A `Provider` on which call `i` fails after `delays[i]`, and every later call
/// after the last of them, plus the log of the requests it took. Pair with `#[tokio::test(start_paused = true)]`.
pub(crate) fn slow_failing_provider(
    delays: &[Duration],
) -> (impl Provider + Clone, Arc<Mutex<Vec<RecordedRequest>>>) {
    let log = Arc::new(Mutex::new(Vec::new()));
    let transport = SlowFailingTransport {
        delays: delays.into(),
        log: Arc::clone(&log),
    };
    let provider = ProviderBuilder::new().connect_client(RpcClient::new(transport, false));
    (provider, log)
}

/// Backstop deadline for [`bounded`]: strictly longer than any production
/// `timed` bound (the longest is [`DEFAULT_RPC_CALL_TIMEOUT`]), so a working
/// bound always fires first and this can never mask a real result.
const GUARD: Duration = DEFAULT_RPC_CALL_TIMEOUT.saturating_mul(6);

/// Run `fut` (a read against [`hanging_provider`]) under a backstop deadline.
///
/// Failure legibility, not correctness: if a `timed` wrap is ever dropped
/// from the site under test, the read hangs forever and the test hangs with
/// it. The only other bound is the nextest backstop in
/// `.config/nextest.toml`, which terminates a `decdn-node` test after 180s
/// of wall-clock (`terminate-after = 3` at a 60s period) and retries it
/// twice, so the regression costs minutes of CI and reports only a
/// timeout. Wrapping here turns it into a millisecond failure that names
/// the site. Both deadlines are virtual under `start_paused`, so this costs
/// no wall-clock in the passing case.
pub(crate) async fn bounded<T>(what: &str, fut: impl Future<Output = T>) -> T {
    // `unwrap_or_else` rather than a `match` with an `Err(_)` arm: the only
    // error here is `Elapsed`, and matching it as a wildcard trips
    // `clippy::match_wild_err_arm` (fatal under CI's `CARGO_BUILD_WARNINGS=deny`), whose
    // suggested `.expect(msg)` is itself denied by the anti-panic policy.
    tokio::time::timeout(GUARD, fut)
        .await
        .unwrap_or_else(|_elapsed| {
            panic!(
                "{what} did not complete within {GUARD:?} of virtual time — its \
                 `chain_events::timed` bound is missing, so a stalled provider \
                 wedges the watcher tick forever"
            )
        })
}
