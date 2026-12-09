use hyper::{Method, StatusCode};

use super::keeper::KeeperSnapshot;
use super::*;
use tokio::task::JoinHandle;

async fn body(response: hyper::Response<Body>) -> String {
    use http_body_util::BodyExt as _;
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    String::from_utf8(bytes.to_vec()).unwrap()
}

/// `GET /metrics` renders every keeper series with its value, each under a
/// `# TYPE` line.
#[tokio::test]
async fn metrics_render_the_keeper_series() {
    let status = KeeperStatus::default();
    let response = metrics_route(&Method::GET, "/metrics", &status);
    assert_eq!(response.status(), StatusCode::OK);
    let text = body(response).await;
    for name in [
        "decdn_pool_keeper_remaining_micro_usdc",
        "decdn_pool_keeper_last_check_unix",
        "decdn_pool_keeper_last_topup_unix",
        "decdn_pool_keeper_topups_total",
        "decdn_pool_keeper_failures_total",
        "decdn_pool_keeper_topup_unconfirmed_since_unix",
    ] {
        assert!(text.contains(&format!("\n{name} 0\n")), "{name}: {text}");
        assert!(text.contains(&format!("# TYPE {name} ")), "{name}: {text}");
    }
}

/// The exposition carries each snapshot value under its own name.
#[test]
fn metrics_render_each_value_under_its_name() {
    let text = metrics::render(&KeeperSnapshot {
        remaining: MicroUsdc(11),
        last_check_unix: 12,
        last_topup_unix: 13,
        topups: 14,
        failures: 15,
        topup_unconfirmed_since_unix: 16,
    });
    for line in [
        "decdn_pool_keeper_remaining_micro_usdc 11",
        "decdn_pool_keeper_last_check_unix 12",
        "decdn_pool_keeper_last_topup_unix 13",
        "decdn_pool_keeper_topups_total 14",
        "decdn_pool_keeper_failures_total 15",
        "decdn_pool_keeper_topup_unconfirmed_since_unix 16",
    ] {
        assert!(text.lines().any(|l| l == line), "{line}: {text}");
    }
}

/// Any other route, or another method on `/metrics`, is 404.
#[tokio::test]
async fn other_routes_are_404() {
    let status = KeeperStatus::default();
    for (method, path) in [
        (Method::GET, "/"),
        (Method::GET, "/healthz"),
        (Method::POST, "/metrics"),
    ] {
        let response = metrics_route(&method, path, &status);
        assert_eq!(response.status(), StatusCode::NOT_FOUND, "{method} {path}");
    }
}

/// A keeper that stops when `shutdown` is cancelled, after `delay`, with
/// `held`.
fn keeper_stopping_with(
    shutdown: &CancellationToken,
    delay: Duration,
    held: Option<&'static str>,
) -> JoinHandle<Option<&'static str>> {
    let shutdown = shutdown.clone();
    tokio::spawn(async move {
        shutdown.cancelled().await;
        tokio::time::sleep(delay).await;
        held
    })
}

/// A stop request with nothing held ends the command cleanly.
#[tokio::test(start_paused = true)]
async fn a_stop_with_nothing_held_is_clean() {
    let shutdown = CancellationToken::new();
    let keeper = keeper_stopping_with(&shutdown, Duration::ZERO, None);
    supervise(keeper, shutdown, async {}, std::future::pending())
        .await
        .unwrap();
}

/// A keeper still finishing a top-up is waited for, past the quiet period.
#[tokio::test(start_paused = true)]
async fn a_stop_waits_for_a_top_up_in_flight() {
    let shutdown = CancellationToken::new();
    let keeper = keeper_stopping_with(&shutdown, QUIET_STOP * 30, None);
    supervise(keeper, shutdown, async {}, std::future::pending())
        .await
        .unwrap();
}

/// A keeper that stops with a top-up held fails the command, naming it: a
/// restart would forget the hold.
#[tokio::test(start_paused = true)]
async fn a_stop_with_a_held_top_up_names_it() {
    let shutdown = CancellationToken::new();
    let keeper = keeper_stopping_with(&shutdown, Duration::ZERO, Some("topUp at nonce 3"));
    let err = supervise(keeper, shutdown, async {}, std::future::pending())
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("topUp at nonce 3"), "{err}");
    assert!(err.contains("may still mine"), "{err}");
}

/// A second stop request abandons the wait for a top-up in flight, and says
/// it may still mine.
#[tokio::test(start_paused = true)]
async fn a_second_stop_abandons_the_wait() {
    let shutdown = CancellationToken::new();
    let keeper = keeper_stopping_with(&shutdown, Duration::MAX, None);
    let err = supervise(
        keeper,
        shutdown,
        async {},
        tokio::time::sleep(QUIET_STOP * 5),
    )
    .await
    .unwrap_err()
    .to_string();
    assert!(err.contains("in flight"), "{err}");
}

/// A keeper that panics ends the command instead of leaving it serving
/// stale metrics.
#[tokio::test(start_paused = true)]
#[allow(clippy::panic)]
async fn a_keeper_that_panics_ends_the_command() {
    let keeper: JoinHandle<Option<&'static str>> = tokio::spawn(async { panic!("keeper bug") });
    let err = supervise(
        keeper,
        CancellationToken::new(),
        std::future::pending(),
        std::future::pending(),
    )
    .await
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("the pool keeper failed"),
        "{err:#}"
    );
}

/// A keeper that returns before any stop request ends the command too: it
/// never ends on its own.
#[tokio::test(start_paused = true)]
async fn a_keeper_that_returns_early_ends_the_command() {
    let keeper: JoinHandle<Option<&'static str>> = tokio::spawn(async { None });
    let err = supervise(
        keeper,
        CancellationToken::new(),
        std::future::pending(),
        std::future::pending(),
    )
    .await
    .unwrap_err()
    .to_string();
    assert!(err.contains("stopped on its own"), "{err}");
}
