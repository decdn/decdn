use std::future::Future;
use std::pin::Pin;
use std::sync::Mutex;

use alloy::signers::local::PrivateKeySigner;
use bytes::Bytes;
use decdn_cache::{Origin, OriginKind, OriginPullError, OriginRangeFetch, OriginRangeRequest};
use decdn_protocol::MIN_ATTESTATION_TTL_SEC;

use super::*;
use crate::attestations::{REFRESH_RETRY_US, SelfOrigin};
use crate::dht::NodeId as DhtNodeId;
use crate::dht::attestation::test_support::{NAMESPACE, ORIGIN, attest_at, verifier};

const HOUR_US: u64 = 3_600_000_000;

/// An age past three quarters of the default 12 h lifetime, so the refresh is
/// due whatever its jitter, while the attestation is still live.
const AGED_US: u64 = 10 * HOUR_US;

/// The one blob a [`Holds`] backend holds.
const BLOB: &[u8] = &[7; 1_024];

/// The content address of [`BLOB`].
fn blob_hash() -> [u8; 32] {
    *Hash::new(BLOB).as_bytes()
}

/// An origin backend that holds exactly its payload: it enumerates its hash and
/// serves its verifying `.meta`.
#[derive(Debug)]
struct Holds(&'static [u8]);

impl Origin for Holds {
    fn read_prefix(
        &self,
        key: &str,
        max: u64,
    ) -> Pin<Box<dyn Future<Output = Result<Option<Bytes>, OriginPullError>> + Send + '_>> {
        let meta = decdn_cache::test_util::meta_object(self.0, &["blob"]).unwrap();
        let object =
            (key == meta.key).then(|| decdn_cache::test_util::object_prefix(&meta.bytes, max));
        Box::pin(async move { Ok(object) })
    }

    fn read_range(
        &self,
        _key: &str,
        _req: OriginRangeRequest,
    ) -> Pin<Box<dyn Future<Output = Result<OriginRangeFetch, OriginPullError>> + Send + '_>> {
        Box::pin(async { Ok(OriginRangeFetch::NotFound) })
    }

    fn enumerate(
        &self,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<Hash>, OriginPullError>> + Send + '_>> {
        let held = Hash::new(self.0);
        Box::pin(async move { Ok(vec![held]) })
    }

    fn kind(&self) -> OriginKind {
        OriginKind::Filesystem
    }
}

/// The fixture origin's namespace, as the store keys it. The test backends'
/// roots serve it.
fn ns1() -> decdn_cache::NamespaceId {
    NAMESPACE.to_be_bytes()
}

async fn refresher(
    origin: Option<SelfOrigin>,
    backend: Vec<Arc<dyn Origin>>,
) -> (Refresher, tempfile::TempDir) {
    refresher_with(verifier(), origin, backend).await
}

async fn refresher_with(
    verifier: crate::dht::AttestationVerifier,
    origin: Option<SelfOrigin>,
    backend: Vec<Arc<dyn Origin>>,
) -> (Refresher, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let cache =
        decdn_cache::CacheEngine::open(dir.path(), decdn_cache::test_util::roots(backend), 1)
            .await
            .unwrap();
    (
        Refresher {
            attestations: Arc::new(Attestations::in_memory(verifier, origin)),
            cache,
            metrics: Arc::new(Metrics::new()),
            pull: None,
        },
        dir,
    )
}

fn seated() -> SelfOrigin {
    SelfOrigin {
        signer: Arc::new(ORIGIN.clone()),
        ttl_sec: decdn_protocol::DEFAULT_ATTESTATION_TTL_SEC,
    }
}

#[tokio::test]
async fn a_seated_origin_re_signs_its_own_content() {
    let hash = blob_hash();
    let backend: Arc<dyn Origin> = Arc::new(Holds(BLOB));
    let (r, _dir) = refresher(Some(seated()), vec![backend]).await;
    r.cache.rescan_origins().await;
    let aged = attest_at(hash, now_us() - AGED_US);
    assert!(r.attestations.keep(hash, aged.clone()));
    r.refresh_due().await;
    let held = r.attestations.held(&hash, ns1()).unwrap();
    assert!(held.timestamp_us > aged.timestamp_us, "re-signed");
    assert!(r.attestations.refresh_due(now_us()).is_empty());
}

/// A seated origin re-signs each held attestation in its own namespace, and
/// only where a root listing that namespace holds the hash: an attestation
/// in a namespace no root lists is not re-signed, so it expires.
#[tokio::test]
async fn a_seated_origin_re_signs_only_namespaces_its_roots_list() {
    use crate::dht::attestation::test_support::{domain, registered};
    use crate::dht::seated_origins::SeatedOriginSet;

    let ns7 = alloy::primitives::U256::from(7);
    let v = crate::dht::AttestationVerifier::new(
        Arc::new(SeatedOriginSet::from_seats([
            (NAMESPACE, ORIGIN.address()),
            (ns7, ORIGIN.address()),
        ])),
        registered([ORIGIN.address()]),
        domain(),
    );
    let hash = blob_hash();
    let backend: Arc<dyn Origin> = Arc::new(Holds(BLOB));
    let (r, _dir) = refresher_with(v, Some(seated()), vec![backend]).await;
    r.cache.rescan_origins().await;
    let aged1 = attest_at(hash, now_us() - AGED_US);
    let aged7 = crate::dht::attestation::sign_attestation(
        &*ORIGIN,
        &domain(),
        hash,
        ns7,
        now_us() - AGED_US,
        decdn_protocol::DEFAULT_ATTESTATION_TTL_SEC,
    )
    .unwrap();
    assert!(r.attestations.keep(hash, aged1.clone()));
    assert!(r.attestations.keep(hash, aged7.clone()));
    r.refresh_due().await;
    let fresh1 = r.attestations.held(&hash, ns1()).unwrap();
    assert!(fresh1.timestamp_us > aged1.timestamp_us, "re-signed in 1");
    assert_eq!(
        r.attestations.held(&hash, ns7.to_be_bytes()),
        Some(aged7),
        "no root lists 7"
    );
}

/// A verifier that admits [`ORIGIN`] in namespaces 7 and 9.
fn seated_in_7_and_9() -> crate::dht::AttestationVerifier {
    use crate::dht::attestation::test_support::registered;
    use crate::dht::seated_origins::SeatedOriginSet;

    crate::dht::AttestationVerifier::new(
        Arc::new(SeatedOriginSet::from_seats([
            (alloy::primitives::U256::from(7), ORIGIN.address()),
            (alloy::primitives::U256::from(9), ORIGIN.address()),
        ])),
        registered([ORIGIN.address()]),
        crate::dht::attestation::test_support::domain(),
    )
}

/// [`ORIGIN`]'s attestation for `hash` in namespace `n`, stamped `at`.
fn attest_in(hash: [u8; 32], n: u64, at: u64) -> decdn_protocol::OriginAttestation {
    crate::dht::attestation::sign_attestation(
        &*ORIGIN,
        &crate::dht::attestation::test_support::domain(),
        hash,
        alloy::primitives::U256::from(n),
        at,
        decdn_protocol::DEFAULT_ATTESTATION_TTL_SEC,
    )
    .unwrap()
}

/// A self refresh signs in every namespace whose roots hold the hash, so a
/// namespace listed after the first attestation is signed at the next due
/// refresh.
#[tokio::test]
async fn a_self_refresh_signs_every_listed_namespace() {
    let hash = blob_hash();
    let backend: Arc<dyn Origin> = Arc::new(Holds(BLOB));
    let root = decdn_cache::OriginRoot {
        origin: backend,
        namespaces: vec![
            decdn_cache::test_util::namespace(7),
            decdn_cache::test_util::namespace(9),
        ],
    };
    let dir = tempfile::tempdir().unwrap();
    let cache = decdn_cache::CacheEngine::open(dir.path(), vec![root], 1)
        .await
        .unwrap();
    let r = Refresher {
        attestations: Arc::new(Attestations::in_memory(seated_in_7_and_9(), Some(seated()))),
        cache,
        metrics: Arc::new(Metrics::new()),
        pull: None,
    };
    r.cache.rescan_origins().await;
    let ns = decdn_cache::test_util::namespace;
    assert!(
        r.attestations
            .keep(hash, attest_in(hash, 9, now_us() - AGED_US))
    );
    r.refresh_due().await;
    assert!(r.attestations.held(&hash, ns(9)).is_some());
    assert!(
        r.attestations.held(&hash, ns(7)).is_some(),
        "signed in 7 too"
    );
}

/// A relay refreshing its ns 7 entry adopts the DHT's fresher ns 9
/// attestation and drops the ns 7 entry, so it opens no origin.
#[test]
fn a_dht_attestation_in_another_namespace_collapses_the_relay() {
    let hash = [8; 32];
    let store = Attestations::in_memory(seated_in_7_and_9(), None);
    let ns = decdn_cache::test_util::namespace;
    let now = now_us();
    let in7 = attest_in(hash, 7, now - AGED_US);
    let in9 = attest_in(hash, 9, now - AGED_US - HOUR_US);
    assert!(store.keep(hash, in7.clone()));
    assert!(store.keep(hash, in9));
    let due = RefreshDue {
        hash,
        namespace: ns(7),
        attestation: in7,
    };
    let fresher9 = attest_in(hash, 9, now);
    assert!(
        adopt_from_dht(&store, &due, Some(fresher9.clone())),
        "counts as refreshed: no origin open follows"
    );
    assert_eq!(store.held(&hash, ns(7)), None, "ns 7 forgotten");
    assert_eq!(store.held(&hash, ns(9)), Some(fresher9));

    // One no fresher than the due entry is not adopted.
    let stale = attest_in([9; 32], 9, now - 2 * AGED_US);
    let due9 = RefreshDue {
        hash: [9; 32],
        namespace: ns(7),
        attestation: attest_in([9; 32], 7, now - AGED_US),
    };
    assert!(!adopt_from_dht(&store, &due9, Some(stale)));
    assert!(!adopt_from_dht(&store, &due9, None));
}

#[tokio::test]
async fn a_seated_origin_does_not_attest_what_its_backend_lacks() {
    let hash = [5; 32];
    let backend: Arc<dyn Origin> = Arc::new(Holds(BLOB));
    let (r, _dir) = refresher(Some(seated()), vec![backend]).await;
    r.cache.rescan_origins().await;
    let aged = attest_at(hash, now_us() - AGED_US);
    assert!(r.attestations.keep(hash, aged.clone()));
    r.refresh_due().await;
    assert_eq!(
        r.attestations.held(&hash, ns1()),
        None,
        "dropped, never re-signed"
    );
}

#[tokio::test]
async fn a_refresh_with_no_source_retries_later() {
    let hash = blob_hash();
    let backend: Arc<dyn Origin> = Arc::new(Holds(BLOB));
    let (r, _dir) = refresher(None, vec![backend]).await;
    r.cache.rescan_origins().await;
    let aged = attest_at(hash, now_us() - AGED_US);
    assert!(r.attestations.keep(hash, aged.clone()));
    r.refresh_due().await;
    assert_eq!(r.attestations.held(&hash, ns1()), Some(aged));
    assert!(r.attestations.refresh_due(now_us()).is_empty(), "deferred");
    assert_eq!(
        r.attestations
            .refresh_due(now_us() + REFRESH_RETRY_US)
            .len(),
        1
    );
}

/// The value of `decdn_attestation_expired_total`.
fn expired_count(metrics: &Metrics) -> usize {
    let text = metrics.encode().unwrap();
    text.lines()
        .filter_map(|l| l.strip_prefix("decdn_attestation_expired_total "))
        .map(|v| v.parse().unwrap())
        .next()
        .unwrap()
}

/// A minimum-lifetime attestation for `hash` that expires two seconds from
/// now.
fn expiring_soon(hash: [u8; 32]) -> decdn_protocol::OriginAttestation {
    crate::dht::attestation::sign_attestation(
        &*ORIGIN,
        &crate::dht::attestation::test_support::domain(),
        hash,
        crate::dht::attestation::test_support::NAMESPACE,
        now_us() - HOUR_US + 2_000_000,
        MIN_ATTESTATION_TTL_SEC,
    )
    .unwrap()
}

/// An attestation for a blob the node does not hold is dropped when its
/// refresh comes due, live or expired, rather than refreshed: a pull that
/// kept it never landed, or the blob was evicted.
#[tokio::test]
async fn an_attestation_of_a_blob_the_node_lacks_is_dropped_not_refreshed() {
    let (r, _dir) = refresher(Some(seated()), Vec::new()).await;
    let live = [5; 32];
    let expired = [6; 32];
    assert!(
        r.attestations
            .keep(live, attest_at(live, now_us() - AGED_US))
    );
    assert!(r.attestations.keep(expired, expiring_soon(expired)));
    tokio::time::sleep(Duration::from_secs(3)).await;
    r.refresh_due().await;
    assert_eq!(r.attestations.held(&live, ns1()), None);
    assert_eq!(r.attestations.held(&expired, ns1()), None);
    assert_eq!(expired_count(&r.metrics), 0, "no refresh ran");
}

/// A wanted hash the node no longer holds stops being wanted. One it holds
/// stays wanted while no DHT is wired to look it up.
#[tokio::test]
async fn a_wanted_hash_is_dropped_once_the_blob_is_gone() {
    let held = blob_hash();
    let backend: Arc<dyn Origin> = Arc::new(Holds(BLOB));
    let (r, _dir) = refresher(None, vec![backend]).await;
    r.cache.rescan_origins().await;
    r.attestations.want(held);
    r.attestations.want([6; 32]);
    r.refresh_due().await;
    let retry = now_us() + REFRESH_RETRY_US;
    assert_eq!(r.attestations.wanted_due(retry, 8), vec![held]);
}

/// The node keeps the expired attestation of a blob it still holds, serves
/// nothing under it, and keeps retrying, so the hash serves again once an
/// origin returns. The lapse counts once.
#[tokio::test]
async fn an_expired_attestation_of_a_held_blob_stays_due_for_refresh() {
    let hash = blob_hash();
    let backend: Arc<dyn Origin> = Arc::new(Holds(BLOB));
    let (r, _dir) = refresher(None, vec![backend]).await;
    r.cache.rescan_origins().await;
    assert!(r.cache.origin_held_size(Hash::from_bytes(hash)).is_some());
    let short = expiring_soon(hash);
    assert!(r.attestations.keep(hash, short.clone()));
    tokio::time::sleep(Duration::from_secs(3)).await;
    r.refresh_due().await;
    assert_eq!(r.attestations.held(&hash, ns1()), Some(short));
    assert_eq!(r.attestations.live(&hash, decdn_cache::ANY_NAMESPACE), None);
    let retry = now_us() + REFRESH_RETRY_US;
    assert_eq!(r.attestations.refresh_due(retry).len(), 1, "retried later");
    assert_eq!(
        r.attestations.refresh_failed(hash, ns1(), retry),
        RefreshFailed::Lapsed { first: false }
    );
    assert_eq!(expired_count(&r.metrics), 1);
}

#[tokio::test]
async fn an_unseated_node_never_self_signs_on_refresh() {
    let hash = blob_hash();
    let backend: Arc<dyn Origin> = Arc::new(Holds(BLOB));
    let stranger = SelfOrigin {
        signer: Arc::new(PrivateKeySigner::random()),
        ttl_sec: MIN_ATTESTATION_TTL_SEC,
    };
    let (r, _dir) = refresher(Some(stranger), vec![backend]).await;
    r.cache.rescan_origins().await;
    let aged = attest_at(hash, now_us() - AGED_US);
    assert!(r.attestations.keep(hash, aged.clone()));
    r.refresh_due().await;
    assert_eq!(r.attestations.held(&hash, ns1()), Some(aged));
}

/// A buyer pool no refresh reaches: a DHT lookup pays nothing.
#[derive(Debug)]
struct NoBuyer;

#[async_trait::async_trait]
impl crate::buyer_pool::PoolOpener for NoBuyer {
    async fn open_or_reuse_pool(
        &self,
        _provider_addr: alloy::primitives::Address,
        _budget: Duration,
    ) -> anyhow::Result<decdn_client::PoolContext> {
        anyhow::bail!("no buyer pool")
    }

    fn record_progress(
        &self,
        _provider_addr: alloy::primitives::Address,
        _pool_id: decdn_incentive::PoolId,
        _write: decdn_client::buyer_pool::ProgressWrite,
    ) -> anyhow::Result<()> {
        anyhow::bail!("no buyer pool")
    }
}

/// Wire `r` to a pull leg that knows no peer and whose own record store holds
/// `attestation` for `hash` from one participating holder. Returns the
/// endpoint to close.
async fn wire_own_record(
    r: &mut Refresher,
    hash: [u8; 32],
    attestation: decdn_protocol::OriginAttestation,
) -> iroh::Endpoint {
    use alloy::primitives::Address;

    use crate::dht::participating_set::AllParticipating;
    use crate::dht::{AttestedBy, RecordStore, RecordStoreConfig};

    let deployment = decdn_incentive::Deployment {
        chain_id: 1,
        payment_pool: Address::repeat_byte(0x34),
    };
    let domain = crate::dht::attestation::test_support::domain();
    let mut records = RecordStore::new(RecordStoreConfig::default());
    let inserted = records.insert_at(
        DhtNodeId::from_bytes([1; 32]),
        DhtHash::from_bytes(hash),
        decdn_protocol::Coverage::full(1),
        AttestedBy {
            attestation,
            signer: ORIGIN.address(),
        },
        now_us(),
        |_, _| true,
    );
    assert_eq!(inserted, crate::dht::InsertOutcome::Inserted);

    let ep = iroh::Endpoint::builder(iroh::endpoint::presets::Minimal)
        .bind()
        .await
        .unwrap();
    let self_id = DhtNodeId::from_bytes(*ep.id().as_bytes());
    let connections = |alpn: &'static [u8]| {
        decdn_client::Connections::with_options(
            ep.clone(),
            alpn,
            Some(tokio::runtime::Handle::current()),
            None,
        )
    };
    let deps = NodeOriginDeps {
        endpoint: ep.clone(),
        connections: connections(decdn_protocol::ALPN_CLIENT),
        dht_connections: connections(decdn_protocol::ALPN_DHT),
        routing_table: Arc::new(Mutex::new(crate::dht::RoutingTable::new(self_id))),
        record_store: Arc::new(Mutex::new(records)),
        participating_set: Arc::new(AllParticipating),
        attestations: Arc::clone(&r.attestations),
        origin_directory: Arc::new(crate::dht::EmptyOriginDirectory),
        buyer: Arc::new(NoBuyer),
        buyer_pool: super::super::BuyerPool::choose(&[deployment], |_| false).unwrap(),
        self_id,
        stream_domain: domain.clone(),
        bind_domain: domain,
        local_rep: Arc::new(
            decdn_reputation::LocalReputation::new(
                decdn_reputation::LocalReputationConfig::default(),
            )
            .unwrap(),
        ),
        negative_cache: crate::dht::NegativeCandidateCache::new(),
        candidate_cache: crate::dht::CandidateCache::new(),
        metrics: Arc::clone(&r.metrics),
        registry_regions: Arc::default(),
        config: super::super::NodeOriginConfig {
            open_fanout: 1,
            pull_timeout: Duration::from_secs(1),
            stall_window: Duration::from_secs(1),
            min_throughput_bps: 0,
            max_blob_size_bytes: 0,
            max_rate_per_mb: 0,
            upstream_pool_refresh: Duration::from_secs(1),
            lookup: crate::dht::LookupConfig::default(),
            serve_economics: Arc::new(crate::serve_economics::OffPolicy),
            operator_shares: crate::fee_shares::OperatorShares::new(6_000),
            frequency_estimator: None,
            sell_rate_base: 0,
            warming: Arc::new(crate::warming_allowance::WarmingAllowance::new(0, 0)),
        },
        ledgers: Arc::default(),
        wedged_providers: Arc::default(),
        engine: r.cache.clone(),
    };
    r.pull = Some(Arc::new(OnceLock::from(deps)));
    ep
}

/// The value of `decdn_attestation_refreshed_dht_total`.
fn refreshed_from_dht(metrics: &Metrics) -> bool {
    let text = metrics.encode().unwrap();
    text.lines()
        .any(|l| l == "decdn_attestation_refreshed_dht_total 1")
}

/// A held blob with no attestation gets the one a DHT record carries, here a
/// record in the node's own store, with no peer to ask.
#[tokio::test]
async fn a_wanted_hash_takes_the_attestation_a_dht_record_carries() {
    let hash = blob_hash();
    let backend: Arc<dyn Origin> = Arc::new(Holds(BLOB));
    let (mut r, _dir) = refresher(None, vec![backend]).await;
    r.cache.rescan_origins().await;
    let recorded = attest_at(hash, now_us());
    let ep = wire_own_record(&mut r, hash, recorded.clone()).await;
    r.attestations.want(hash);
    r.refresh_due().await;
    assert_eq!(r.attestations.held(&hash, ns1()), Some(recorded));
    assert!(refreshed_from_dht(&r.metrics));
    ep.close().await;
}

/// A due attestation is refreshed from a DHT record that carries a fresher
/// one, before any origin is asked.
#[tokio::test]
async fn a_due_attestation_takes_the_fresher_one_a_dht_record_carries() {
    let hash = blob_hash();
    let backend: Arc<dyn Origin> = Arc::new(Holds(BLOB));
    let (mut r, _dir) = refresher(None, vec![backend]).await;
    r.cache.rescan_origins().await;
    let recorded = attest_at(hash, now_us());
    let ep = wire_own_record(&mut r, hash, recorded.clone()).await;
    let aged = attest_at(hash, now_us() - AGED_US);
    assert!(r.attestations.keep(hash, aged));
    r.refresh_due().await;
    assert_eq!(r.attestations.held(&hash, ns1()), Some(recorded));
    assert!(refreshed_from_dht(&r.metrics));
    ep.close().await;
}
