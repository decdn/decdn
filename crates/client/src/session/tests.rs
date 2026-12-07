use alloy::primitives::Address;
use decdn_incentive::Deployment;
use decdn_incentive::test_rpc::GasStub;

use super::{ChainConfig, DiscoveryOptions, GovernanceChain, PaymentPoolChain, PullSite};

/// A config whose governance chain is on `governance_url` and whose one
/// payment pool, on chain `pool_chain_id`, is on `pool_url`. The governance
/// chain is chain 1, which [`GasStub`] serves.
fn config(governance_url: &str, pool_url: &str, pool_chain_id: u64) -> ChainConfig {
    ChainConfig::new(
        GovernanceChain {
            rpc_url: governance_url.to_owned(),
            chain_id: 1,
            operator_registry: Address::repeat_byte(0x44),
        },
        vec![PaymentPoolChain {
            rpc_url: pool_url.to_owned(),
            deployment: Deployment {
                chain_id: pool_chain_id,
                payment_pool: Address::repeat_byte(0x33),
            },
        }],
    )
    .unwrap()
}

/// Each RPC serves its configured chain: the check passes.
#[tokio::test]
async fn verify_passes_when_every_rpc_serves_its_chain() {
    let stub = GasStub::spawn(21_000).await.unwrap();
    config(stub.url(), stub.url(), 1).verify().await.unwrap();
}

/// A payment pool's RPC serves another chain: the check names the pool,
/// the configured chain id and the served one.
#[tokio::test]
async fn verify_names_a_pool_whose_rpc_serves_another_chain() {
    let stub = GasStub::spawn(21_000).await.unwrap();
    let err = config(stub.url(), stub.url(), 421_614)
        .verify()
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("payment pool"), "{err}");
    assert!(err.contains("chain_id is 421614"), "{err}");
    assert!(err.contains("serves chain 1"), "{err}");
}

/// The governance chain's RPC serves another chain: the check names it.
#[tokio::test]
async fn verify_names_a_governance_rpc_on_another_chain() {
    let stub = GasStub::spawn(21_000).await.unwrap();
    let mut chain = config(stub.url(), stub.url(), 1);
    chain.governance.chain_id = 8_453;
    let err = chain.verify().await.unwrap_err().to_string();
    assert!(err.contains("governance chain"), "{err}");
    assert!(err.contains("chain_id is 8453"), "{err}");
    assert!(err.contains("serves chain 1"), "{err}");
}

/// A config names two RPCs, and the error says which one is down without
/// echoing its URL.
#[tokio::test]
async fn verify_names_the_rpc_that_is_down() {
    let stub = GasStub::spawn(21_000).await.unwrap();
    let down = "http://127.0.0.1:1";
    let error = async |governance: &str, pool: &str| {
        let err = config(governance, pool, 1).verify().await.unwrap_err();
        format!("{err:#}")
    };
    let governance = error(down, stub.url()).await;
    assert!(governance.starts_with("governance chain"), "{governance}");
    let pool = error(stub.url(), down).await;
    assert!(pool.starts_with("payment pool"), "{pool}");
    assert!(!pool.contains(down), "{pool}");
}

/// A passed check holds for every clone: a clone verifies with its RPC gone.
#[tokio::test]
async fn a_passed_check_holds_for_every_clone() {
    let stub = GasStub::spawn(21_000).await.unwrap();
    let chain = config(stub.url(), stub.url(), 1);
    chain.verify().await.unwrap();
    drop(stub);
    chain.clone().verify().await.unwrap();
}

/// The SDK's node selection fails on a mismatched RPC before it reads the
/// registry: the error is the chain id check's, not a registry read's.
#[tokio::test]
async fn select_nodes_fails_on_a_mismatched_rpc() {
    let stub = GasStub::spawn(21_000).await.unwrap();
    let chain = config(stub.url(), stub.url(), 421_614);
    let dir = tempfile::tempdir().unwrap();
    let site = PullSite {
        data_dir: dir.path().to_path_buf(),
        region: None,
        region_allowlist: Vec::new(),
    };
    let err = crate::bundle::select_nodes(&chain, &site, &DiscoveryOptions::default())
        .await
        .unwrap_err();
    let err = format!("{err:#}");
    assert!(err.contains("chain_id is 421614"), "{err}");
    assert!(err.contains("serves chain 1"), "{err}");
}
