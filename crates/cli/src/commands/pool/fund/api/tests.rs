use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use super::super::super::super::gateway::scope::Scope;
use super::*;

fn api(origin: &str) -> anyhow::Result<GatewayApi> {
    decdn_common::tls::install_crypto_provider();
    GatewayApi::new(&origin.parse().unwrap())
}

fn registration() -> RegisterRequest {
    RegisterRequest {
        capability: "dcap1:x".to_owned(),
        scope: Scope::Any,
        max_blob_mb: Some(10),
        challenge_above_mb: None,
    }
}

/// Plain `http` is refused for every host but a loopback IP address, so the
/// pending key always comes from the host the operator named. A name is
/// refused even when it usually resolves to loopback.
#[test]
fn plain_http_is_for_a_loopback_address_only() {
    for refused in [
        "http://gw1.example.com",
        "http://localhost:8484",
        "http://10.0.0.7:8484",
        "http://0.0.0.0:8484",
        "http://[::ffff:10.0.0.7]:8484",
    ] {
        let err = api(refused).unwrap_err().to_string();
        assert!(err.contains("loopback IP address only"), "{refused}: {err}");
    }
    for accepted in [
        "https://gw1.example.com",
        "https://gw1.example.com:8443",
        "http://127.0.0.1:8484",
        "http://[::1]:8484",
    ] {
        api(accepted).unwrap();
    }
}

/// `--gateway` is an origin: anything more would be dropped or sent where the
/// gateway does not answer.
#[test]
fn a_gateway_is_a_bare_origin() {
    for refused in [
        "https://gw1.example.com/path",
        "https://gw1.example.com/?a=b",
        "https://gw1.example.com/#a",
        "https://user:pass@gw1.example.com",
        "ftp://gw1.example.com",
    ] {
        let err = api(refused).unwrap_err().to_string();
        assert!(err.contains("origin with no path"), "{refused}: {err}");
    }
}

/// A redirect is refused on every route, and its target is never asked.
#[tokio::test]
async fn a_redirect_is_refused_and_never_followed() {
    let target = MockServer::start().await;
    Mock::given(wiremock::matchers::any())
        .respond_with(ResponseTemplate::new(200))
        .expect(0)
        .mount(&target)
        .await;
    for status in [301, 302, 303, 307, 308] {
        let gateway = MockServer::start().await;
        Mock::given(wiremock::matchers::any())
            .respond_with(
                ResponseTemplate::new(status).insert_header("location", target.uri().as_str()),
            )
            .mount(&gateway)
            .await;
        let api = api(&gateway.uri()).unwrap();
        for err in [
            api.pending().await.unwrap_err(),
            api.register(&registration()).await.unwrap_err(),
            api.funding().await.unwrap_err(),
        ] {
            let err = err.to_string();
            assert!(err.contains("a redirect is refused"), "{status}: {err}");
            assert!(err.contains(&target.uri()), "{status}: {err}");
        }
    }
}

/// The registration body is the gateway's own request type, with an unset
/// limit left out.
#[tokio::test]
async fn a_registration_is_the_gateways_request() {
    let gateway = MockServer::start().await;
    Mock::given(method("PUT"))
        .and(path("/_capability"))
        .and(wiremock::matchers::body_json(serde_json::json!({
            "capability": "dcap1:x",
            "scope": "any",
            "max_blob_mb": 10,
        })))
        .respond_with(ResponseTemplate::new(201))
        .expect(1)
        .mount(&gateway)
        .await;
    let api = api(&gateway.uri()).unwrap();
    api.register(&registration()).await.unwrap();
}

/// A refusal carries the gateway's reason, with nothing in it that drives a
/// terminal.
#[tokio::test]
async fn a_refusal_names_its_reason_in_plain_text() {
    let gateway = MockServer::start().await;
    Mock::given(method("PUT"))
        .respond_with(ResponseTemplate::new(422).set_body_string("no \u{1b}[31mowner\n"))
        .mount(&gateway)
        .await;
    let api = api(&gateway.uri()).unwrap();
    let err = api.register(&registration()).await.unwrap_err().to_string();
    assert!(err.contains("422"), "{err}");
    assert!(err.contains("no  [31mowner"), "{err}");
    assert!(!err.contains('\u{1b}'), "{err}");
}

/// A gateway that cannot read its store reports `pools` as `null`: what a key
/// spent is then unknown, not zero.
#[test]
fn an_unread_store_is_no_zero_spend() {
    let (pool, signer) = (PoolId::repeat_byte(1), Address::repeat_byte(2));
    let funding: Funding = serde_json::from_value(serde_json::json!({
        "capabilities": [{ "pool": pool, "signer": signer, "cap": 5 }],
        "pools": null,
        "pool_error": "locked",
    }))
    .unwrap();
    assert!(funding.holds(signer, pool));
    assert!(!funding.holds(signer, PoolId::repeat_byte(9)));
    let err = funding.spent(signer, pool).unwrap_err().to_string();
    assert!(err.contains("locked"), "{err}");
}
