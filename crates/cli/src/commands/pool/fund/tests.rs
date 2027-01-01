use clap::Parser as _;
use decdn_common::cli::{Cli, Command, PoolArgs, PoolCommand};
use decdn_common::redact::sanitize_err_chain;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use super::*;

/// A one-shot registration with no 201 names the capability it sent and where
/// to look for it, because the gateway may hold it and a second run signs
/// another full cap.
#[tokio::test]
async fn an_unconfirmed_registration_names_what_was_sent() {
    decdn_common::tls::install_crypto_provider();
    let gateway = MockServer::start().await;
    let key = Address::repeat_byte(7);
    Mock::given(method("GET"))
        .and(path("/_delegate"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(serde_json::json!({ "address": key })),
        )
        .mount(&gateway)
        .await;
    Mock::given(method("PUT"))
        .and(path("/_capability"))
        .respond_with(ResponseTemplate::new(504))
        .expect(1)
        .mount(&gateway)
        .await;
    let pool = format!("0x{}", "11".repeat(32));
    let uri = gateway.uri();
    let mut argv = vec!["decdn", "pool", "assign", "--pool-id", &pool];
    argv.extend(["--gateway", &uri, "--any-host"]);
    argv.extend(["--cap-micro-usdc", "1000", "--expiry-secs", "3600"]);
    let Command::Pool(PoolArgs {
        command: PoolCommand::Assign(assign),
    }) = Cli::try_parse_from(argv).unwrap().command
    else {
        unreachable!("not an assign");
    };
    let fund = Fund::new(assign.gateway.as_ref().unwrap(), &assign).unwrap();
    let deployment = Deployment {
        chain_id: 421_614,
        payment_pool: Address::repeat_byte(1),
    };
    let err = fund
        .once(
            &Terms::from_args(&assign).unwrap(),
            &PrivateKeySigner::random(),
            deployment,
            1_900_000_000,
        )
        .await
        .unwrap_err();
    let err = sanitize_err_chain(&err);
    for part in [
        key.to_string(),
        "cap 1000 µUSDC".to_owned(),
        "expiry 1900000000".to_owned(),
        "GET /_capability".to_owned(),
        "504".to_owned(),
    ] {
        assert!(err.contains(&part), "{part}: {err}");
    }
}
