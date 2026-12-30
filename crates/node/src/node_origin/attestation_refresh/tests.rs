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

/// A relay takes the DHT's fresher attestation in another namespace and keeps
/// the ones it held.
#[test]
fn a_dht_attestation_in_another_namespace_joins_the_held_one() {
    let hash = [8; 32];
    let store = Attestations::in_memory(seated_in_7_and_9(), None);
    let ns = decdn_cache::test_util::namespace;
    let now = now_us();
    let in7 = attest_in(hash, 7, now - AGED_US);
    assert!(store.keep(hash, in7.clone()));
    let due = store.claim(&hash, now).unwrap();
    let aged9 = attest_in(hash, 9, now - 7 * HOUR_US);
    assert!(
        !adopt_from_dht(&store, &due, Some(aged9.clone())),
        "past its own half-life"
    );
    let fresher9 = attest_in(hash, 9, now);
    assert!(adopt_from_dht(&store, &due, Some(fresher9.clone())));
    assert_eq!(store.held(&hash, ns(7)), Some(in7), "7 stays");
    assert_eq!(store.held(&hash, ns(9)), Some(fresher9));
    assert!(!adopt_from_dht(&store, &due, None));

    // One no fresher than the best held is not adopted.
    let stale = attest_in(hash, 9, now - AGED_US - 1);
    assert!(!adopt_from_dht(&store, &due, Some(stale)));

    // With nothing valid held, one past its half-life is enough.
    let due = RefreshDue { best: None, ..due };
    assert!(adopt_from_dht(&store, &due, Some(aged9)));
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
        Some(aged),
        "never re-signed"
    );
    assert!(
        r.attestations
            .refresh_due(now_us() + REFRESH_RETRY_US)
            .is_empty(),
        "out of the persistent store"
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

/// The refresh of a blob the node holds no byte of takes the hash out of the
/// persistent store and refreshes nothing, live or expired: a pull that kept
/// the attestation never landed, or the blob was evicted.
#[tokio::test]
async fn an_attestation_of_a_blob_the_node_lacks_leaves_the_store() {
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
    let retry = now_us() + REFRESH_RETRY_US;
    assert!(r.attestations.refresh_due(retry).is_empty());
    assert_eq!(expired_count(&r.metrics), 0, "no refresh ran");
}

/// The refresh of a hash the node refuses drops its attestation.
#[tokio::test]
async fn a_refused_hash_loses_its_attestation() {
    let (r, _dir) = refresher(None, Vec::new()).await;
    let blob = r.cache.insert_blob(BLOB.to_vec()).await.unwrap();
    let hash = *blob.as_bytes();
    r.cache.evict(blob).await.unwrap();
    assert!(
        r.attestations
            .keep(hash, attest_at(hash, now_us() - AGED_US))
    );
    r.refresh_due().await;
    assert_eq!(r.attestations.held(&hash, ns1()), None);
}

/// A store that cannot be read says nothing about the blob, so the attestation
/// stays in the persistent store.
#[tokio::test]
async fn a_store_fault_keeps_the_attestation() {
    let (r, _dir) = refresher(None, Vec::new()).await;
    let hash = *r.cache.insert_blob(BLOB.to_vec()).await.unwrap().as_bytes();
    assert!(
        r.attestations
            .keep(hash, attest_at(hash, now_us() - AGED_US))
    );
    r.cache.shutdown().await.unwrap();
    r.refresh_due().await;
    let retry = now_us() + REFRESH_RETRY_US;
    assert_eq!(r.attestations.refresh_due(retry), vec![hash]);
}

/// A requested hash the node holds no byte of is tracked no more. One it holds
/// retries while no source is wired.
#[tokio::test]
async fn a_requested_hash_is_dropped_once_the_blob_is_gone() {
    let held = blob_hash();
    let backend: Arc<dyn Origin> = Arc::new(Holds(BLOB));
    let (r, _dir) = refresher(None, vec![backend]).await;
    r.cache.rescan_origins().await;
    r.attestations.want(held, ns1());
    r.attestations.want([6; 32], ns1());
    r.refresh_due().await;
    let retry = now_us() + REFRESH_RETRY_US;
    assert_eq!(r.attestations.refresh_due(retry), vec![held]);
    assert_eq!(expired_count(&r.metrics), 0, "it held none that expired");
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
        r.attestations.refresh_failed(&hash, retry),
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

/// A buyer pool with nothing in it: a refresh pays nothing, and its open to an
/// origin only names the pool.
#[derive(Debug)]
struct NoBuyer;

#[async_trait::async_trait]
impl crate::buyer_pool::PoolOpener for NoBuyer {
    async fn open_or_reuse_pool(
        &self,
        _provider_addr: alloy::primitives::Address,
        _budget: Duration,
    ) -> anyhow::Result<decdn_client::PoolContext> {
        Ok(decdn_client::PoolContext::new(
            alloy::primitives::B256::ZERO,
            U256::ZERO,
            Arc::new(ORIGIN.clone()),
            crate::dht::attestation::test_support::domain(),
        ))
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
    use crate::dht::{AttestedBy, RecordStore, RecordStoreConfig};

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
    wire(r, records, Arc::new(crate::dht::EmptyOriginDirectory)).await
}

/// Wire `r` to a pull leg that knows no peer, with `records` as its own DHT
/// records and `origin_directory`. Returns the endpoint to close.
async fn wire(
    r: &mut Refresher,
    records: crate::dht::RecordStore,
    origin_directory: Arc<dyn crate::dht::OriginDirectory>,
) -> iroh::Endpoint {
    use crate::dht::participating_set::AllParticipating;

    let deployment = decdn_incentive::Deployment {
        chain_id: 1,
        payment_pool: Address::repeat_byte(0x34),
    };
    let domain = crate::dht::attestation::test_support::domain();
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
        origin_directory,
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
async fn a_requested_hash_takes_the_attestation_a_dht_record_carries() {
    let hash = blob_hash();
    let backend: Arc<dyn Origin> = Arc::new(Holds(BLOB));
    let (mut r, _dir) = refresher(None, vec![backend]).await;
    r.cache.rescan_origins().await;
    let recorded = attest_at(hash, now_us());
    let ep = wire_own_record(&mut r, hash, recorded.clone()).await;
    r.attestations.want(hash, ns1());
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

/// One drain runs every due hash, however many wait.
#[tokio::test]
async fn a_backlog_of_hundreds_drains_without_a_second_tick() {
    let (r, _dir) = refresher(None, Vec::new()).await;
    let aged = now_us() - AGED_US;
    for i in 0..600u16 {
        let mut hash = [0; 32];
        hash[..2].copy_from_slice(&i.to_le_bytes());
        assert!(r.attestations.keep(hash, attest_at(hash, aged)));
    }
    assert_eq!(r.attestations.refresh_due(now_us()).len(), 600);
    r.refresh_due().await;
    assert!(r.attestations.refresh_due(now_us()).is_empty());
}

/// A partial blob that covers no whole discovery block is held: its due
/// attestation stays and retries.
#[tokio::test]
async fn a_small_partial_keeps_its_attestation() {
    let (r, _dir) = refresher(None, Vec::new()).await;
    let group = decdn_bao_range::CHUNK_GROUP_BYTES;
    let total = 4 * group;
    let plaintext = vec![0x5a; usize::try_from(total).unwrap()];
    let outboard = bao_tree::io::outboard::PreOrderMemOutboard::create(
        &plaintext,
        decdn_bao_range::IROH_BLOCK_SIZE,
    );
    let hash = *outboard.root.as_bytes();
    let first = decdn_bao_range::align_range(0, group, total).unwrap();
    let bao = decdn_bao_range::encode_verified_range(
        hash,
        &first,
        plaintext
            .get(..usize::try_from(first.fetch_end()).unwrap())
            .unwrap(),
        outboard.data.into(),
    )
    .unwrap();
    r.cache
        .admit_bao(Hash::from_bytes(hash), first.chunk_ranges().clone(), bao)
        .await
        .unwrap();
    let aged = attest_at(hash, now_us() - AGED_US);
    assert!(r.attestations.keep(hash, aged.clone()));
    r.refresh_due().await;
    assert_eq!(r.attestations.held(&hash, ns1()), Some(aged));
    let retry = now_us() + REFRESH_RETRY_US;
    assert_eq!(
        r.attestations.refresh_due(retry),
        vec![hash],
        "still in the persistent store"
    );
}

/// Unseating the signer of the held attestation makes the hash due at once,
/// and a valid attestation in another namespace restores it, though it
/// expires earlier than the dead one.
#[tokio::test]
async fn an_unseated_signer_is_replaced_from_another_namespace() {
    use crate::dht::attestation::test_support::{domain, registered};
    use crate::dht::seated_origins::SeatedOriginSet;

    let hash = blob_hash();
    let other = PrivateKeySigner::random();
    let ns7 = alloy::primitives::U256::from(7);
    let seats = Arc::new(SeatedOriginSet::from_seats([
        (NAMESPACE, ORIGIN.address()),
        (ns7, other.address()),
    ]));
    let v = crate::dht::AttestationVerifier::new(
        Arc::clone(&seats) as Arc<dyn crate::dht::seated_origins::SeatedOrigins>,
        registered([ORIGIN.address(), other.address()]),
        domain(),
    );
    let backend: Arc<dyn Origin> = Arc::new(Holds(BLOB));
    let (mut r, _dir) = refresher_with(v, None, vec![backend]).await;
    r.cache.rescan_origins().await;
    let recorded = attest_at(hash, now_us() - 8 * HOUR_US);
    let ep = wire_own_record(&mut r, hash, recorded.clone()).await;
    let dead = crate::dht::attestation::sign_attestation(
        &other,
        &domain(),
        hash,
        ns7,
        now_us(),
        decdn_protocol::DEFAULT_ATTESTATION_TTL_SEC,
    )
    .unwrap();
    assert!(r.attestations.keep(hash, dead));
    seats.unseat(ns7, other.address());
    assert_eq!(r.attestations.live(&hash, decdn_cache::ANY_NAMESPACE), None);
    r.refresh_due().await;
    assert_eq!(
        r.attestations.live(&hash, decdn_cache::ANY_NAMESPACE),
        Some(recorded)
    );
    ep.close().await;
}

/// A backend that holds nothing and never answers for the hashes in `stuck`,
/// so a refresh that asks it holds its lane.
#[derive(Debug)]
struct Stuck(Vec<String>);

impl Origin for Stuck {
    fn read_prefix(
        &self,
        key: &str,
        _max: u64,
    ) -> Pin<Box<dyn Future<Output = Result<Option<Bytes>, OriginPullError>> + Send + '_>> {
        let stuck = self.0.iter().any(|k| k == key);
        Box::pin(async move {
            if stuck {
                std::future::pending::<()>().await;
            }
            Ok(None)
        })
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
        Box::pin(async { Ok(Vec::new()) })
    }

    fn kind(&self) -> OriginKind {
        OriginKind::Filesystem
    }
}

/// A refresher that holds the blobs `[i]` for each `i` below `n`, whose own
/// backend never answers for the first `stuck` of them. It sources nothing.
async fn stuck_refresher(n: u8, stuck: u8) -> (Refresher, Vec<[u8; 32]>, tempfile::TempDir) {
    let keys = (0..stuck)
        .map(|i| {
            decdn_cache::test_util::meta_object(&[i], &["blob"])
                .unwrap()
                .key
        })
        .collect();
    let backend: Arc<dyn Origin> = Arc::new(Stuck(keys));
    let (r, dir) = refresher(Some(seated()), vec![backend]).await;
    let mut hashes = Vec::new();
    for i in 0..n {
        hashes.push(*r.cache.insert_blob(vec![i]).await.unwrap().as_bytes());
    }
    (r, hashes, dir)
}

/// The value of `decdn_attestation_refresh_backlog`.
fn backlog(metrics: &Metrics) -> usize {
    let text = metrics.encode().unwrap();
    text.lines()
        .filter_map(|l| l.strip_prefix("decdn_attestation_refresh_backlog "))
        .map(|v| v.parse().unwrap())
        .next()
        .unwrap()
}

/// A refresh that never ends holds one lane. The others drain the backlog.
#[tokio::test]
async fn a_slow_refresh_holds_one_lane() {
    let (r, hashes, _dir) = stuck_refresher(20, 1).await;
    for (i, hash) in (0u64..).zip(&hashes) {
        let at = now_us() - AGED_US + i * 1_000_000;
        assert!(r.attestations.keep(*hash, attest_at(*hash, at)));
    }
    let mut queue = Queue::new(&r);
    queue.scan();
    queue.fill();
    assert_eq!(queue.lanes.len(), REFRESH_CONCURRENCY);
    assert_eq!(backlog(&r.metrics), 20 - REFRESH_CONCURRENCY);
    for _ in 0..19 {
        queue.finished().await.unwrap();
        queue.fill();
    }
    assert_eq!(queue.lanes.len(), 1, "the slow one");
    assert_eq!(backlog(&r.metrics), 0);
    queue.scan();
    assert!(queue.backlog.is_empty(), "a running refresh is not due");
}

/// A requested hash starts before the hashes that wait, and requested hashes
/// take at most half the lanes while others wait.
#[tokio::test]
async fn a_requested_hash_goes_ahead_of_the_backlog() {
    let (r, hashes, _dir) = stuck_refresher(30, 30).await;
    let (due, requested) = hashes.split_at(20);
    for hash in due {
        assert!(
            r.attestations
                .keep(*hash, attest_at(*hash, now_us() - AGED_US))
        );
    }
    for hash in requested {
        r.attestations.want(*hash, ns1());
    }
    let mut queue = Queue::new(&r);
    queue.scan();
    let (first, by_request) = queue.next_due().unwrap();
    assert_eq!((Some(&first.hash), by_request), (requested.first(), true));
    queue.fill();
    assert_eq!(queue.lanes.len(), REFRESH_CONCURRENCY);
    assert_eq!(queue.requested_lanes, REQUESTED_LANES);
    assert_eq!(r.attestations.requests_waiting(), 9 - REQUESTED_LANES);
}

/// With nothing else due, requested hashes take every lane.
#[tokio::test]
async fn requested_hashes_take_every_free_lane() {
    let (r, hashes, _dir) = stuck_refresher(12, 12).await;
    for hash in &hashes {
        r.attestations.want(*hash, ns1());
    }
    let mut queue = Queue::new(&r);
    queue.fill();
    assert_eq!(queue.lanes.len(), REFRESH_CONCURRENCY);
    assert_eq!(backlog(&r.metrics), 12 - REFRESH_CONCURRENCY);
}

/// The running task starts a requested hash when the request arrives, with no
/// tick in between.
#[tokio::test]
async fn a_request_wakes_the_task() {
    let hash = blob_hash();
    let backend: Arc<dyn Origin> = Arc::new(Holds(BLOB));
    let (r, _dir) = refresher(Some(seated()), vec![backend]).await;
    r.cache.rescan_origins().await;
    let attestations = Arc::clone(&r.attestations);
    let stop = CancellationToken::new();
    let task = tokio::spawn(run(r, stop.clone()));
    // Let the first tick pass before the request.
    tokio::time::sleep(Duration::from_millis(200)).await;
    attestations.want(hash, ns1());
    let signed = tokio::time::timeout(REFRESH_TICK / 2, async {
        while attestations.held(&hash, ns1()).is_none() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(signed.is_ok(), "refreshed before the next tick");
    stop.cancel();
    task.await.unwrap();
}

/// The running task starts the next due hash when a refresh ends, with no tick
/// in between.
#[tokio::test]
async fn the_task_drains_the_backlog_between_ticks() {
    let (r, _dir) = refresher(None, Vec::new()).await;
    let count = u8::try_from(3 * REFRESH_CONCURRENCY).unwrap();
    for i in 0..count {
        let hash = [i; 32];
        assert!(
            r.attestations
                .keep(hash, attest_at(hash, now_us() - AGED_US))
        );
    }
    let attestations = Arc::clone(&r.attestations);
    let stop = CancellationToken::new();
    let task = tokio::spawn(run(r, stop.clone()));
    let drained = tokio::time::timeout(REFRESH_TICK / 2, async {
        while !attestations.refresh_due(now_us()).is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(drained.is_ok(), "drained before the next tick");
    stop.cancel();
    task.await.unwrap();
}

/// Serve discovery opens for [`BLOB`] as the origin of `namespace`: an open in
/// it is answered with an attestation signed now, any other is dropped. Returns
/// the endpoint, its loopback address and the task that serves it.
async fn origin_of(
    namespace: U256,
) -> (
    iroh::Endpoint,
    std::net::SocketAddr,
    tokio::task::JoinHandle<()>,
) {
    let ep = iroh::Endpoint::builder(iroh::endpoint::presets::Minimal)
        .alpns(vec![decdn_protocol::ALPN_CLIENT.to_vec()])
        .bind()
        .await
        .unwrap();
    let port = ep
        .bound_sockets()
        .into_iter()
        .find(std::net::SocketAddr::is_ipv4)
        .unwrap()
        .port();
    let task = tokio::spawn({
        let ep = ep.clone();
        async move {
            while let Some(incoming) = ep.accept().await {
                let Ok(conn) = incoming.await else { continue };
                tokio::spawn(async move {
                    while let Ok((mut send, mut recv)) = conn.accept_bi().await {
                        answer_open(&mut send, &mut recv, namespace).await;
                    }
                });
            }
        }
    });
    (ep, ([127, 0, 0, 1], port).into(), task)
}

/// Answer one open of [`BLOB`] as [`origin_of`] says.
async fn answer_open(
    send: &mut iroh::endpoint::SendStream,
    recv: &mut iroh::endpoint::RecvStream,
    namespace: U256,
) {
    use decdn_protocol::client::{StreamResponse, StreamResponseBody, StreamResponseExt};

    let frame = decdn_protocol::read_frame(recv, decdn_protocol::MAX_CHUNK_FRAME)
        .await
        .unwrap();
    let (message, _) =
        decdn_protocol::decode_message::<decdn_protocol::ClientMessage>(&frame).unwrap();
    let decdn_protocol::ClientMessage::StreamRequest(req) = message else {
        panic!("expected a StreamRequest");
    };
    if U256::from_be_bytes(req.namespace_id) != namespace {
        return;
    }
    let body = StreamResponseBody {
        hash: req.hash,
        ok: true,
        rate_per_mb: 1,
        timestamp_us: req.timestamp_us,
    };
    let operator_sig = decdn_incentive::StreamSigData::from_response_body(&body)
        .sign(&*ORIGIN, &crate::dht::attestation::test_support::domain())
        .unwrap()
        .as_bytes()
        .to_vec();
    let size = u64::try_from(BLOB.len()).unwrap();
    let proof = decdn_bao_range::encode_outboard(BLOB, size)
        .unwrap()
        .size_proof;
    let ext = StreamResponseExt::served(
        decdn_protocol::SizeProof::new(size, proof.to_vec()).unwrap(),
        Some(attest_at(req.hash, now_us())),
        decdn_protocol::Coverage::full(1),
    );
    let response =
        decdn_protocol::encode_stream_response(&StreamResponse { body, operator_sig }, Some(&ext))
            .unwrap();
    decdn_protocol::write_frame(send, &response).await.unwrap();
}

/// A refresher that holds [`BLOB`] under `verifier` and whose directory names
/// one node, an origin of [`NAMESPACE`] that answers opens there. Returns the
/// endpoints to close too.
async fn beside_an_origin(
    verifier: crate::dht::AttestationVerifier,
) -> (Refresher, tempfile::TempDir, [iroh::Endpoint; 2]) {
    let backend: Arc<dyn Origin> = Arc::new(Holds(BLOB));
    let (mut r, dir) = refresher_with(verifier, None, vec![backend]).await;
    r.cache.rescan_origins().await;
    let (origin, addr, _task) = origin_of(NAMESPACE).await;
    let directory = crate::dht::StaticOriginDirectory::new(std::collections::HashMap::from([(
        NAMESPACE,
        vec![DhtNodeId::from_bytes(*origin.id().as_bytes())],
    )]));
    let records = crate::dht::RecordStore::new(crate::dht::RecordStoreConfig::default());
    let ep = wire(&mut r, records, Arc::new(directory)).await;
    // The refresh dials by node id, so teach the endpoint the address first.
    ep.connect(
        iroh::EndpointAddr::new(origin.id()).with_ip_addr(addr),
        decdn_protocol::ALPN_CLIENT,
    )
    .await
    .unwrap()
    .close(0u32.into(), b"address learned");
    (r, dir, [ep, origin])
}

/// The value of `decdn_attestation_refreshed_origin_total`.
fn refreshed_from_origin(metrics: &Metrics) -> bool {
    let text = metrics.encode().unwrap();
    text.lines()
        .any(|l| l == "decdn_attestation_refreshed_origin_total 1")
}

/// Governance unseats the signer of each attestation a hash holds. The refresh
/// asks the origins of every namespace held, and the one namespace with an
/// origin left restores the hash.
#[tokio::test]
async fn an_origin_of_another_held_namespace_restores_the_hash() {
    use crate::dht::attestation::test_support::{domain, registered};
    use crate::dht::seated_origins::SeatedOriginSet;

    let hash = blob_hash();
    let (gone1, gone7) = (PrivateKeySigner::random(), PrivateKeySigner::random());
    let ns7 = U256::from(7);
    let seats = Arc::new(SeatedOriginSet::from_seats([
        (NAMESPACE, ORIGIN.address()),
        (NAMESPACE, gone1.address()),
        (ns7, gone7.address()),
    ]));
    let v = crate::dht::AttestationVerifier::new(
        Arc::clone(&seats) as Arc<dyn crate::dht::seated_origins::SeatedOrigins>,
        registered([ORIGIN.address(), gone1.address(), gone7.address()]),
        domain(),
    );
    let (r, _dir, eps) = beside_an_origin(v).await;
    // The attestation in 7 expires last, so 7 is asked first.
    for (signer, ns, age) in [(&gone1, NAMESPACE, HOUR_US), (&gone7, ns7, 0)] {
        let signed = crate::dht::attestation::sign_attestation(
            signer,
            &domain(),
            hash,
            ns,
            now_us() - age,
            decdn_protocol::DEFAULT_ATTESTATION_TTL_SEC,
        )
        .unwrap();
        assert!(r.attestations.keep(hash, signed));
    }
    assert!(r.attestations.refresh_due(now_us()).is_empty());
    seats.unseat(NAMESPACE, gone1.address());
    seats.unseat(ns7, gone7.address());
    r.refresh_due().await;
    let live = r
        .attestations
        .live(&hash, decdn_cache::ANY_NAMESPACE)
        .unwrap();
    assert_eq!(live.namespace_id, ns1());
    assert!(refreshed_from_origin(&r.metrics));
    assert!(
        r.attestations.held(&hash, ns7.to_be_bytes()).is_some(),
        "7 stays"
    );
    for ep in eps {
        ep.close().await;
    }
}

/// A held blob with no attestation gets one from the origins of the namespace
/// the request names.
#[tokio::test]
async fn an_origin_of_the_requested_namespace_attests_the_hash() {
    let hash = blob_hash();
    let (r, _dir, eps) = beside_an_origin(verifier()).await;
    r.attestations.want(hash, ns1());
    r.refresh_due().await;
    assert!(r.attestations.held(&hash, ns1()).is_some());
    assert!(refreshed_from_origin(&r.metrics));
    for ep in eps {
        ep.close().await;
    }
}
