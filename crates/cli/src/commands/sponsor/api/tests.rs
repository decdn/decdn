use std::sync::Arc;

use alloy::primitives::{Address, B256};
use alloy::signers::local::PrivateKeySigner;
use decdn_incentive::{CapabilityGrant, voucher_domain};
use http_body_util::Full;
use hyper::body::Bytes;
use hyper::{Request, StatusCode};
use serde_json::{Value, json};

use super::*;
use crate::commands::sponsor::clock::FixedClock;

const TOKEN: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const SIGNER: &str = "0x00000000000000000000000000000000000000aa";
const CHAIN_ID: u64 = 421_614;
const PAYMENT_POOL: Address = Address::repeat_byte(0x22);
const POOL_ID: B256 = B256::repeat_byte(0x11);
const NOW: u64 = 1_800_000_000;

fn sponsor() -> (Sponsor, Address) {
    let owner = PrivateKeySigner::random();
    let address = owner.address();
    let sponsor = Sponsor::new(
        owner,
        voucher_domain(CHAIN_ID, PAYMENT_POOL),
        POOL_ID,
        CHAIN_ID,
        PAYMENT_POOL,
        TOKEN.to_owned(),
    )
    .with_clock(Arc::new(FixedClock::new(NOW)));
    (sponsor, address)
}

async fn send(sponsor: &Sponsor, req: Request<Full<Bytes>>) -> (StatusCode, Value) {
    let resp = sponsor.handle(req).await;
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let v = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, v)
}

fn get(path: &str, auth: Option<&str>) -> Request<Full<Bytes>> {
    let mut b = Request::get(path);
    if let Some(a) = auth {
        b = b.header("authorization", a);
    }
    b.body(Full::new(Bytes::new())).unwrap()
}

fn issue_req(auth: Option<&str>, body: &str) -> Request<Full<Bytes>> {
    let mut b = Request::post("/v1/capabilities").header("content-type", "application/json");
    if let Some(a) = auth {
        b = b.header("authorization", a);
    }
    b.body(Full::new(Bytes::from(body.to_owned()))).unwrap()
}

fn bearer() -> String {
    format!("Bearer {TOKEN}")
}

#[tokio::test]
async fn healthz_needs_no_token() {
    let (sponsor, _) = sponsor();
    let (status, body) = send(&sponsor, get("/healthz", None)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, json!({ "ok": true }));
}

#[tokio::test]
async fn missing_or_wrong_token_is_401() {
    let (sponsor, _) = sponsor();
    for auth in [None, Some("Bearer nope"), Some(TOKEN)] {
        let (status, body) = send(&sponsor, get("/v1/info", auth)).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{auth:?}");
        assert_eq!(body, json!({ "error": "unauthorized" }));
        let req = issue_req(auth, &json!({ "signer": SIGNER }).to_string());
        let (status, _) = send(&sponsor, req).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{auth:?}");
    }
}

#[tokio::test]
async fn bearer_scheme_is_case_insensitive() {
    let (sponsor, _) = sponsor();
    let auth = format!("bEaReR {TOKEN}");
    let (status, _) = send(&sponsor, get("/v1/info", Some(&auth))).await;
    assert_eq!(status, StatusCode::OK);
}

#[tokio::test]
async fn info_reports_chain_and_contract() {
    let (sponsor, _) = sponsor();
    let (status, body) = send(&sponsor, get("/v1/info", Some(&bearer()))).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        body,
        json!({ "chain_id": CHAIN_ID, "payment_pool": PAYMENT_POOL })
    );
}

#[tokio::test]
async fn issue_signs_the_requested_terms_as_the_owner() {
    let (sponsor, owner) = sponsor();
    let body = json!({ "signer": SIGNER, "spending_cap": 1_000_000, "ttl_secs": 3600 });
    let (status, v) = send(&sponsor, issue_req(Some(&bearer()), &body.to_string())).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(v["spending_cap"], 1_000_000);
    assert_eq!(v["expiry"], NOW + 3600);

    let grant = CapabilityGrant::from_token(v["token"].as_str().unwrap()).unwrap();
    let domain = voucher_domain(CHAIN_ID, PAYMENT_POOL);
    assert_eq!(grant.owner(&domain).unwrap(), owner);
    assert_eq!(grant.signer, SIGNER.parse::<Address>().unwrap());
    assert_eq!(grant.spending_cap, 1_000_000);
    assert_eq!(grant.pool_id, POOL_ID);
    assert_eq!(grant.expiry, NOW + 3600);
}

#[tokio::test]
async fn zero_terms_are_400_zero() {
    let (sponsor, _) = sponsor();
    for body in [
        json!({ "signer": SIGNER, "spending_cap": 0, "ttl_secs": 3600 }),
        json!({ "signer": SIGNER, "spending_cap": 1, "ttl_secs": 0 }),
    ] {
        let (status, v) = send(&sponsor, issue_req(Some(&bearer()), &body.to_string())).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert_eq!(v, json!({ "error": "zero" }));
    }
}

#[tokio::test]
async fn malformed_requests_are_400_bad_request() {
    let (sponsor, _) = sponsor();
    let zero_signer = json!({
        "signer": Address::ZERO,
        "spending_cap": 1,
        "ttl_secs": 1,
    })
    .to_string();
    let too_big = "x".repeat(MAX_BODY + 1);
    for body in [
        "not json",
        r#"{"signer":"0x1234","spending_cap":1,"ttl_secs":1}"#,
        r#"{"signer":"0x00000000000000000000000000000000000000aa"}"#,
        r#"{"signer":"0x00000000000000000000000000000000000000aa","spending_cap":-1,"ttl_secs":1}"#,
        zero_signer.as_str(),
        too_big.as_str(),
    ] {
        let (status, v) = send(&sponsor, issue_req(Some(&bearer()), body)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body:.80}");
        assert_eq!(v, json!({ "error": "bad_request" }));
    }
}

#[tokio::test]
async fn unknown_routes_are_404() {
    let (sponsor, _) = sponsor();
    let (status, v) = send(&sponsor, get("/v1/capabilities", Some(&bearer()))).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(v, json!({ "error": "not_found" }));
}

#[tokio::test]
async fn metrics_count_issues_and_errors_without_a_token() {
    let (sponsor, _) = sponsor();
    let ok = json!({ "signer": SIGNER, "spending_cap": 1, "ttl_secs": 1 }).to_string();
    send(&sponsor, issue_req(Some(&bearer()), &ok)).await;
    send(&sponsor, issue_req(None, &ok)).await;
    let resp = sponsor.handle(get("/metrics", None)).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let text = String::from_utf8(
        resp.into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(
        text.contains("decdn_sponsor_capabilities_issued_total 1"),
        "{text}"
    );
    assert!(
        text.contains("decdn_sponsor_request_errors_total{code=\"unauthorized\"} 1"),
        "{text}"
    );
    assert!(
        text.contains("decdn_sponsor_pool_remaining_micro_usdc 0"),
        "{text}"
    );
}
