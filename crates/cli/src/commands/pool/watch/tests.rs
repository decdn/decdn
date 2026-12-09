use hyper::{Method, StatusCode};

use super::keeper::KeeperSnapshot;
use super::*;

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
