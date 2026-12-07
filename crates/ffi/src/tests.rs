use decdn_client::bundle::EntryFailure;
use decdn_client::{CapabilityCause, FundingNeeded};
use decdn_incentive::test_rpc::GasStub;

use super::*;

const URI: &str = "decdn:1111111111111111111111111111111111111111111111111111111111111111";

struct NoToken;

#[async_trait::async_trait]
impl TokenSource for NoToken {
    async fn token(&self, address: String) -> Result<String, TokenError> {
        Err(TokenError::Failed {
            reason: format!("no token for {address}"),
        })
    }
}

fn config(dir: &tempfile::TempDir) -> ClientConfig {
    ClientConfig {
        data_dir: dir.path().join("client").display().to_string(),
        // For a test that reaches no chain.
        governance_rpc_url: "http://127.0.0.1:1".to_owned(),
        governance_chain_id: 1,
        operator_registry: "0x1111111111111111111111111111111111111111".to_owned(),
        payment_rpc_url: "http://127.0.0.1:2".to_owned(),
        payment_chain_id: 2,
        payment_pool: "0x2222222222222222222222222222222222222222".to_owned(),
        relay_urls: vec!["https://relay.example".to_owned()],
    }
}

/// [`config`] with both chains at `rpc`, which serves chain 1.
fn config_at(rpc: &GasStub, dir: &tempfile::TempDir) -> ClientConfig {
    ClientConfig {
        governance_rpc_url: rpc.url().to_owned(),
        payment_rpc_url: rpc.url().to_owned(),
        payment_chain_id: 1,
        ..config(dir)
    }
}

/// The two chains are alike, so a swap would show only as a failed payment.
#[test]
fn each_setting_reaches_its_own_chain() {
    let dir = tempfile::tempdir().unwrap();
    let parsed = sponsored::SponsoredConfig::try_from(config(&dir)).unwrap();
    assert_eq!(parsed.data_dir, dir.path().join("client"));
    let (governance, pool) = (parsed.governance, parsed.pool);
    assert_eq!(governance.rpc_url, "http://127.0.0.1:1");
    assert_eq!(governance.chain_id, 1);
    assert_eq!(
        governance.operator_registry,
        alloy::primitives::Address::repeat_byte(0x11)
    );
    assert_eq!(pool.rpc_url, "http://127.0.0.1:2");
    assert_eq!(pool.deployment.chain_id, 2);
    assert_eq!(
        pool.deployment.payment_pool,
        alloy::primitives::Address::repeat_byte(0x22)
    );
    assert_eq!(parsed.relays.len(), 1);
}

#[test]
fn a_malformed_setting_is_named() {
    let dir = tempfile::tempdir().unwrap();
    let bad = || "nonsense".to_owned();
    let cases = [
        (
            "operator_registry",
            ClientConfig {
                operator_registry: bad(),
                ..config(&dir)
            },
        ),
        (
            "payment_pool",
            ClientConfig {
                payment_pool: bad(),
                ..config(&dir)
            },
        ),
        (
            "relay_urls",
            ClientConfig {
                relay_urls: vec![bad()],
                ..config(&dir)
            },
        ),
    ];
    for (setting, config) in cases {
        let err = sponsored::SponsoredConfig::try_from(config).unwrap_err();
        assert!(err.to_string().contains(setting), "{setting}: {err}");
    }
}

#[tokio::test]
async fn a_pull_asks_the_application_and_reports_what_it_said() {
    let dir = tempfile::tempdir().unwrap();
    let rpc = GasStub::spawn(21_000).await.unwrap();
    let client = SponsoredClient::open(config_at(&rpc, &dir), Arc::new(NoToken))
        .await
        .unwrap();
    let out = dir.path().join("out").display().to_string();
    let pull = Arc::clone(&client).pull(URI, out, None).unwrap();
    let err = pull.wait().await.unwrap_err();
    let ClientError::Token { reason } = err else {
        panic!("{err:?}")
    };
    // The address in the checksummed form a backend can compare as text.
    let address = reason.strip_prefix("no token for ").expect(&reason);
    let parsed = alloy::primitives::Address::parse_checksummed(address, None);
    parsed.expect(address);
    assert_eq!(pull.progress().phase, Phase::Done);
    client.shutdown().await;
    SponsoredClient::open(config(&dir), Arc::new(NoToken))
        .await
        .unwrap();
}

/// A garbage collector releases a client nothing names any more, also while
/// the application awaits its pull.
#[tokio::test]
async fn a_pull_outlives_the_applications_reference_to_its_client() {
    let dir = tempfile::tempdir().unwrap();
    let rpc = GasStub::spawn(21_000).await.unwrap();
    let client = SponsoredClient::open(config_at(&rpc, &dir), Arc::new(NoToken))
        .await
        .unwrap();
    let out = dir.path().join("out").display().to_string();
    let pull = client.pull(URI, out, None).unwrap();
    let err = pull.wait().await.unwrap_err();
    assert!(matches!(err, ClientError::Token { .. }), "{err:?}");
}

#[tokio::test]
async fn a_file_name_reaches_the_pull() {
    let dir = tempfile::tempdir().unwrap();
    let client = SponsoredClient::open(config(&dir), Arc::new(NoToken))
        .await
        .unwrap();
    let pull = client
        .pull(URI, String::new(), Some("a/b".to_owned()))
        .unwrap();
    let err = pull.wait().await.unwrap_err();
    assert!(err.to_string().contains("a/b"), "{err}");
}

#[tokio::test]
async fn a_malformed_uri_is_refused_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let client = SponsoredClient::open(config(&dir), Arc::new(NoToken))
        .await
        .unwrap();
    let refused = client.pull("https://example.com", String::new(), None);
    assert!(matches!(refused, Err(ClientError::Other { .. })));
}

#[test]
fn an_application_can_tell_the_errors_apart() {
    use sponsored::SponsoredError as E;
    let pool = alloy::primitives::B256::ZERO;
    let spent = FundingNeeded::NewCapability {
        pool,
        cause: CapabilityCause::CapSpent,
    };
    assert_eq!(ClientError::from(E::Cancelled), ClientError::Cancelled);
    assert_eq!(ClientError::from(E::Busy), ClientError::Busy);
    let reason = || "why".to_owned();
    assert_eq!(
        ClientError::from(E::BadToken(reason())),
        ClientError::BadToken { reason: reason() }
    );
    assert_eq!(
        ClientError::from(E::Other(reason())),
        ClientError::Other { reason: reason() }
    );
    assert_eq!(
        ClientError::from(E::Funding(spent)),
        ClientError::Funding {
            reason: spent.to_string()
        }
    );
    let mut failure = EntryFailure::default();
    failure.path = "a.bin".to_owned();
    failure.error = reason();
    assert_eq!(
        ClientError::from(E::Entries(vec![failure])),
        ClientError::Files {
            files: vec![FileFailure {
                path: "a.bin".to_owned(),
                reason: reason()
            }]
        }
    );
}
