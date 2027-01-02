use std::net::SocketAddr;
use std::time::Duration;

use super::*;

fn pinned(b: u8) -> PinnedNode {
    PinnedNode {
        node_id: iroh::SecretKey::from_bytes(&[b; 32]).public(),
        addr: Some(SocketAddr::from(([127, 0, 0, b], 4000))),
    }
}

/// Discovery options with every field but `pinned` off its default, so a
/// test sees any field `applied_to` drops.
fn tuned(pinned: Option<PinnedNode>) -> DiscoveryOptions {
    DiscoveryOptions {
        pinned,
        rediscover: true,
        max_sources: 7,
        registry_timeout: Duration::from_secs(9),
        ..DiscoveryOptions::default()
    }
}

/// A pinned selection pins the run's discovery to the same node, dial address
/// included, whatever `discovery.pinned` held.
#[test]
fn a_pinned_selection_replaces_the_discovery_pinned_node() {
    let nodes = NodeSelection {
        selection: Selection::Pinned(pinned(1)),
    };
    assert_eq!(nodes.applied_to(tuned(None)), tuned(Some(pinned(1))));
    assert_eq!(
        nodes.applied_to(tuned(Some(pinned(2)))),
        tuned(Some(pinned(1)))
    );
}

/// A registry selection unpins the run's discovery, so its rediscovery reads
/// the registry and no lane dials a stray pinned address.
#[test]
fn a_registry_selection_clears_the_discovery_pinned_node() {
    let nodes = NodeSelection {
        selection: Selection::Registry(crate::targets::Registry::new(
            Vec::new(),
            crate::targets::Provenance::Live,
        )),
    };
    assert_eq!(nodes.applied_to(tuned(Some(pinned(2)))), tuned(None));
}

/// A pull has a price limit by default, and a limit no node can meet or that no
/// node can pass ends the build before any chain call.
#[tokio::test]
async fn a_pull_refuses_a_price_limit_that_is_none() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let endpoint = iroh::Endpoint::builder(iroh::endpoint::presets::Minimal)
        .relay_mode(iroh::RelayMode::Disabled)
        .bind()
        .await?;
    let store =
        decdn_incentive::buyer_pool_redb::RedbBuyerPoolStore::open(&dir.path().join("data"))?;
    let store: Arc<dyn BuyerPoolStore> = Arc::new(store);
    let builder = || {
        let address = alloy::primitives::Address::repeat_byte(1);
        BundlePuller::builder(
            crate::session::test_support::one_chain(
                "http://127.0.0.1:1".to_owned(),
                1,
                address,
                address,
            ),
            PullSite {
                data_dir: dir.path().to_path_buf(),
                region: None,
                region_allowlist: Vec::new(),
            },
            endpoint.clone(),
            Arc::clone(&store),
            Funding::SelfOwned {
                owner: Arc::new(alloy::signers::local::PrivateKeySigner::random()),
                deposit: DepositPolicy {
                    working_deposit: U256::from(1),
                    max_approve: false,
                    adoption: ChainAdoption::Refused,
                    open: PoolOpen::Refused,
                },
            },
            tuned(None),
            NodeSelection {
                selection: Selection::Pinned(pinned(1)),
            },
        )
    };
    assert_eq!(builder().max_rate_per_mb, 20);
    for limit in [0, 1001] {
        let refused = builder().max_rate_per_mb(limit).build().await.err();
        let said = refused.map_or_default(|e| e.to_string());
        assert!(
            said.starts_with(&format!(
                "max_rate_per_mb: {limit} is not a price limit: use 1 to 1000"
            )),
            "{said}"
        );
    }
    endpoint.close().await;
    Ok(())
}
