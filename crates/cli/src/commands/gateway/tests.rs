use super::super::capability_pool::test_chain::Chain;
use super::terms::Hosts;
use super::*;
use crate::commands::fetch::{MALFORMED_MANIFEST, MAX_MANIFEST_MB};
use alloy::signers::local::PrivateKeySigner;
use base64::Engine as _;
use decdn_cache::flights::PRUNE_FLOOR;
use decdn_client::bundle::format_hash;
use http_body_util::Full;

fn manifest() -> Arc<BundleManifest> {
    Arc::new(BundleManifest::new([0; 32], Vec::new()))
}

fn hash(n: u8) -> [u8; 32] {
    [n; 32]
}

#[test]
fn manifest_cache_evicts_the_least_recently_used_past_the_count() {
    let mut cache = ManifestCache::default();
    for n in 0..u8::try_from(MAX_CACHED_MANIFESTS).unwrap() {
        cache.insert(hash(n), manifest(), 1);
    }
    // Reading the oldest makes it the newest, so the next insert evicts 1.
    assert!(cache.get(&hash(0)).is_some());
    cache.insert(hash(200), manifest(), 1);
    assert_eq!(cache.entries.len(), MAX_CACHED_MANIFESTS);
    assert!(cache.get(&hash(0)).is_some());
    assert!(cache.get(&hash(1)).is_none());
    assert!(cache.get(&hash(200)).is_some());
}

#[test]
fn manifest_cache_evicts_past_the_byte_budget() {
    let mut cache = ManifestCache::default();
    cache.insert(hash(1), manifest(), MANIFEST_CACHE_BYTES / 2);
    cache.insert(hash(2), manifest(), MANIFEST_CACHE_BYTES / 2);
    assert_eq!(cache.bytes, MANIFEST_CACHE_BYTES);
    cache.insert(hash(3), manifest(), 1);
    assert!(cache.get(&hash(1)).is_none());
    assert!(cache.get(&hash(2)).is_some());
    assert!(cache.get(&hash(3)).is_some());
    assert_eq!(cache.bytes, MANIFEST_CACHE_BYTES / 2 + 1);
}

#[test]
fn manifest_cache_keeps_the_newest_entry_even_over_budget() {
    let mut cache = ManifestCache::default();
    cache.insert(hash(1), manifest(), 1);
    cache.insert(hash(2), manifest(), MANIFEST_CACHE_BYTES + 1);
    assert_eq!(cache.entries.len(), 1);
    assert!(cache.get(&hash(2)).is_some());
}

#[test]
fn manifest_cache_reinsert_replaces_without_double_counting() {
    let mut cache = ManifestCache::default();
    cache.insert(hash(1), manifest(), 10);
    cache.insert(hash(1), manifest(), 30);
    assert_eq!(cache.entries.len(), 1);
    assert_eq!(cache.bytes, 30);
}

#[test]
fn not_manifests_evict_the_least_recently_used_past_the_count() {
    let verdict = || NotManifest::Plain("no".into());
    let mut known = NotManifests::default();
    for n in 0..MAX_NOT_MANIFESTS {
        let mut h = [0u8; 32];
        h[..8].copy_from_slice(&n.to_le_bytes());
        known.insert(h, verdict());
    }
    // Reading the oldest makes it the newest, so the next insert evicts 1.
    assert!(known.get(&[0; 32]).is_some());
    known.insert(hash(0xff), verdict());
    assert_eq!(known.entries.len(), MAX_NOT_MANIFESTS);
    assert!(known.get(&[0; 32]).is_some());
    let mut one = [0u8; 32];
    one[0] = 1;
    assert!(known.get(&one).is_none());
    // A repeat insert replaces, not duplicates.
    known.insert(hash(0xff), verdict());
    assert_eq!(known.entries.len(), MAX_NOT_MANIFESTS);
}

#[test]
fn verdict_text_is_clipped_on_a_character_boundary() {
    assert_eq!(clip("short".to_owned()), "short");
    let exact = "x".repeat(MAX_VERDICT_TEXT);
    assert_eq!(clip(exact.clone()), exact);
    // A multi-byte character straddles the cut.
    let long = format!("{}é{}", "x".repeat(MAX_VERDICT_TEXT - 4), "y".repeat(100));
    let clipped = clip(long);
    assert!(clipped.len() <= MAX_VERDICT_TEXT, "{}", clipped.len());
    assert!(clipped.ends_with('…'));
}

/// A capability from pool `pool` (every byte `pool`) to `signer`, with a cap
/// of one and `expiry`.
fn grant(signer: Address, pool: u8, expiry: u64) -> CapabilityGrant {
    CapabilityGrant {
        pool_id: alloy::primitives::B256::repeat_byte(pool),
        signer,
        spending_cap: 1,
        expiry,
        owner_signature: alloy::primitives::Signature::new(
            alloy::primitives::U256::ZERO,
            alloy::primitives::U256::ZERO,
            false,
        ),
    }
}

/// Register a capability from pool `pool` to the gateway's pending key, as a
/// `PUT /_capability` the chain accepts does, and return the key.
fn hold_capability(gateway: &Gateway, pool: u8) -> Address {
    hold_limited(gateway, pool, Limits::default())
}

/// [`hold_capability`] with the size limits `limits`.
fn hold_limited(gateway: &Gateway, pool: u8, limits: Limits) -> Address {
    let mut delegates = gateway.delegates();
    let signer = delegates.pending();
    delegates
        .register(grant(signer, pool, u64::MAX), RICH_POOL, None, limits)
        .unwrap();
    signer
}

/// The one `PaymentPool` contract a test gateway is configured with.
const TEST_POOL: Deployment = Deployment {
    chain_id: 421_614,
    payment_pool: Address::repeat_byte(1),
};

/// A pool on [`TEST_POOL`] whose balance covers every capability.
const RICH_POOL: MatchedPool = MatchedPool {
    deployment: TEST_POOL,
    remaining: u64::MAX,
};

/// A pull backend for gateways whose requests all stop before a pull.
struct NoPulls;

impl worker::Backend for NoPulls {
    type Host = ();
    type Payer = ();

    async fn open(&self) -> anyhow::Result<()> {
        Ok(())
    }

    fn payer(&self, _credential: Credential) -> anyhow::Result<()> {
        Ok(())
    }

    async fn pull(
        &self,
        (): &(),
        (): &(),
        _blob: &BlobFetch,
        _sink: &mut super::super::fetch::Sink,
    ) -> anyhow::Result<()> {
        anyhow::bail!("these tests start no pull")
    }

    async fn close(&self, (): ()) {}
}

async fn test_gateway() -> Arc<Gateway> {
    test_gateway_with(NoPulls, flags(&[])).await
}

async fn test_gateway_with(
    backend: impl worker::Backend,
    common: cli::ClientFetchArgs,
) -> Arc<Gateway> {
    test_gateway_slots(backend, common, 1).await
}

/// [`test_gateway_with`] whose worker runs `worker_slots` pulls at once, for
/// tests where a held pull must not take the only slot. A held pull keeps its
/// worker slot even after its request is dropped.
async fn test_gateway_slots(
    backend: impl worker::Backend,
    common: cli::ClientFetchArgs,
    worker_slots: usize,
) -> Arc<Gateway> {
    let sites = SiteDomain::Loopback {
        listen: "127.0.0.1:8484".parse().unwrap(),
    };
    test_gateway_in(backend, common, sites, None, worker_slots).await
}

/// The registry address a test's public gateway verifies pointers against.
const REGISTRY: Address = Address::repeat_byte(3);

/// What a test's public gateway holds: no pointers yet, in `pointers_dir`.
fn public_with(pointers_dir: &Path) -> Public {
    Public {
        pointers: Pointers::load(pointers_dir, 421_614, REGISTRY).unwrap(),
        registry: REGISTRY,
        namespace: None,
        lookups: std::sync::Mutex::new(Budgets::default()),
        pointer_writes: Mutex::new(()),
        challenge: challenge::Gate::new(1, 1, true),
        // Every capability pays for any client, as most tests pull with none.
        challenge_above_mb: u64::MAX,
        custom_hosts: custom_host::CustomHosts::new(Names::of(&[])),
        routes: routes::Routes::new(RouteTable::of(&[])),
    }
}

/// [`custom_host::Lookup`] over fixed records: `ns=<id>` at `_decdn.<host>`
/// for each `(host, id)`, counting its lookups. A name it does not hold has
/// no records.
#[derive(Debug)]
struct Names {
    records: HashMap<String, String>,
    lookups: std::sync::atomic::AtomicUsize,
}

impl Names {
    fn of(entries: &[(&str, u64)]) -> Arc<Self> {
        let records: Vec<(&str, String)> = entries
            .iter()
            .map(|&(host, ns)| (host, format!("ns={ns}")))
            .collect();
        Self::records(&records)
    }

    /// The `record` at `_decdn.<host>` for each `(host, record)`.
    fn records(entries: &[(&str, String)]) -> Arc<Self> {
        Arc::new(Self {
            records: entries
                .iter()
                .map(|(host, record)| (format!("_decdn.{host}"), record.clone()))
                .collect(),
            lookups: std::sync::atomic::AtomicUsize::new(0),
        })
    }
}

impl custom_host::Lookup for Names {
    fn txt(&self, name: String) -> custom_host::TxtFuture {
        self.lookups
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let found = self.records.get(&name).cloned().into_iter().collect();
        Box::pin(async move { Ok(found) })
    }
}

/// [`routes::Fetch`] over fixed route objects, by URL. A URL it does not
/// hold answers 404.
#[derive(Debug)]
struct RouteTable(HashMap<String, routes::Read>);

impl RouteTable {
    fn of(entries: &[(&str, routes::Read)]) -> Arc<Self> {
        Arc::new(Self(
            entries
                .iter()
                .map(|(url, read)| ((*url).to_owned(), read.clone()))
                .collect(),
        ))
    }
}

/// A route object that names `hash`, with the `Cache-Control` `value`.
fn route_to(hash: [u8; 32], value: Option<&str>) -> routes::Read {
    routes::Read::Route(routes::Route {
        hash,
        cache_control: value.map(|v| v.parse().unwrap()),
    })
}

impl routes::Fetch for RouteTable {
    fn get(&self, url: String) -> routes::ReadFuture {
        let read = self.0.get(&url).cloned().unwrap_or(routes::Read::Missing);
        Box::pin(async move { read })
    }

    fn purge(&self, _url: String) -> routes::PurgeFuture {
        Box::pin(async { Some(routes::Purge::Absent) })
    }
}

/// A gateway on `backend` whose sites live under `sites`: a loopback gateway
/// with no `public`, or a public one with its `public`.
async fn test_gateway_in(
    backend: impl worker::Backend,
    common: cli::ClientFetchArgs,
    sites: SiteDomain,
    public: Option<Public>,
    worker_slots: usize,
) -> Arc<Gateway> {
    test_gateway_cached(backend, common, sites, public, slots(worker_slots), None).await
}

/// Worker bounds of `n` slots and the gateway's queue.
const fn slots(n: usize) -> Bounds {
    Bounds {
        pulls: n,
        queued: MAX_QUEUED_PULLS,
    }
}

/// A loopback gateway on `backend` whose worker holds `bounds`.
async fn test_gateway_bounded(backend: impl worker::Backend, bounds: Bounds) -> Arc<Gateway> {
    let sites = SiteDomain::Loopback {
        listen: "127.0.0.1:8484".parse().unwrap(),
    };
    test_gateway_cached(backend, flags(&[]), sites, None, bounds, None).await
}

/// [`test_gateway_in`] serving repeat requests out of `cache`.
async fn test_gateway_cached(
    backend: impl worker::Backend,
    common: cli::ClientFetchArgs,
    sites: SiteDomain,
    public: Option<Public>,
    bounds: Bounds,
    cache: Option<CacheEngine>,
) -> Arc<Gateway> {
    // Nothing listens there: a request that reads the chain fails.
    let rpc_url = "http://127.0.0.1:1";
    test_gateway_on(rpc_url, backend, common, sites, public, bounds, cache).await
}

/// [`test_gateway_cached`] whose payment chain answers at `rpc_url`.
async fn test_gateway_on(
    rpc_url: &str,
    backend: impl worker::Backend,
    common: cli::ClientFetchArgs,
    sites: SiteDomain,
    public: Option<Public>,
    bounds: Bounds,
    cache: Option<CacheEngine>,
) -> Arc<Gateway> {
    assert_eq!(matches!(sites, SiteDomain::Public { .. }), public.is_some());
    let chain = ChainConfig::new(
        decdn_client::session::GovernanceChain {
            rpc_url: "http://127.0.0.1:1".to_owned(),
            chain_id: 421_614,
            operator_registry: Address::repeat_byte(2),
            origin_assignment: None,
        },
        vec![decdn_client::session::PaymentPoolChain {
            rpc_url: rpc_url.to_owned(),
            deployment: TEST_POOL,
        }],
    )
    .unwrap();
    Arc::new(Gateway {
        common,
        chain,
        delegates: std::sync::Mutex::default(),
        pulls: PullWorker::start(backend, bounds, Duration::from_secs(GIVE_UP_AFTER_SECS))
            .await
            .unwrap(),
        cache,
        manifests: std::sync::Mutex::new(ManifestCache::default()),
        not_manifests: std::sync::Mutex::new(NotManifests::default()),
        missing: std::sync::Mutex::default(),
        listed: Arc::default(),
        manifest_fills: decdn_cache::Flights::default(),
        manifest_buffer: Semaphore::new(MANIFEST_BUFFER_BYTES),
        hosts: allowed_hosts("127.0.0.1:8484".parse().unwrap()),
        sites,
        metrics: Metrics::default(),
        active: std::sync::Mutex::new(HashMap::new()),
        next_pull: AtomicU64::new(0),
        started: Instant::now(),
        started_unix: now_secs(),
        listen: "127.0.0.1:8484".parse().unwrap(),
        public,
    })
}

async fn call(
    gateway: &Arc<Gateway>,
    method: Method,
    path: &str,
    headers: &[(&str, &str)],
    body: &str,
) -> StatusCode {
    let mut req = Request::builder()
        .method(method)
        .uri(path)
        .header(header::HOST, "127.0.0.1:8484");
    for (name, value) in headers {
        req = req.header(*name, *value);
    }
    let req = req.body(Full::new(Bytes::from(body.to_owned()))).unwrap();
    Arc::clone(gateway).handle(req).await.status()
}

#[tokio::test]
async fn head_never_starts_a_pull() {
    let gateway = test_gateway().await;
    let status = call(
        &gateway,
        Method::HEAD,
        &format!("/{}", "ab".repeat(32)),
        &[],
        "",
    )
    .await;
    assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED);
}

/// `method path` with `headers` and `body`: the response's status, headers
/// and body as text.
async fn exchange(
    gateway: &Arc<Gateway>,
    method: Method,
    path: &str,
    headers: &[(&str, &str)],
    body: &str,
) -> (StatusCode, HeaderMap, String) {
    let mut req = Request::builder()
        .method(method)
        .uri(path)
        .header(header::HOST, "127.0.0.1:8484");
    for (name, value) in headers {
        req = req.header(*name, *value);
    }
    let req = req.body(Full::new(Bytes::from(body.to_owned()))).unwrap();
    let response = Arc::clone(gateway).handle(req).await;
    let (parts, body) = response.into_parts();
    let body = body.collect().await.unwrap().to_bytes();
    (
        parts.status,
        parts.headers,
        String::from_utf8(body.to_vec()).unwrap(),
    )
}

/// The address `GET /_delegate` returns, asked with no browser headers.
async fn pending_address(gateway: &Arc<Gateway>) -> Address {
    let (status, _, body) = exchange(gateway, Method::GET, "/_delegate", &[], "").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let body: serde_json::Value = serde_json::from_str(&body).unwrap();
    body["address"].as_str().unwrap().parse().unwrap()
}

#[tokio::test]
async fn the_pending_key_answers_anyone_until_a_capability_claims_it() {
    let gateway = test_gateway().await;
    let pending = pending_address(&gateway).await;
    assert_eq!(pending_address(&gateway).await, pending, "one pending key");
    gateway
        .delegates()
        .register(
            grant(pending, 1, u64::MAX),
            RICH_POOL,
            None,
            Limits::default(),
        )
        .unwrap();
    let next = pending_address(&gateway).await;
    assert_ne!(next, pending, "a claimed key is no longer pending");
    assert_eq!(pending_address(&gateway).await, next);
}

/// The signing hash of the capability `grant` carries, which its terms name.
fn hash_of(grant: &CapabilityGrant) -> alloy::primitives::B256 {
    let capability = grant.to_signed_capability().capability;
    capability.signing_hash(&TEST_POOL.voucher_domain())
}

/// Terms that pay for any request, with a well-formed signature that no key
/// of the tests made.
fn any_terms() -> serde_json::Value {
    let signer = PrivateKeySigner::random();
    let domain = terms_domain(TEST_POOL.chain_id, TEST_POOL.payment_pool);
    let (zero, limits) = (alloy::primitives::B256::ZERO, Limits::default());
    let terms = SignedTerms::sign(&signer, zero, Hosts::Any, limits, &domain);
    serde_json::to_value(terms.unwrap()).unwrap()
}

/// `PUT /_capability` with `grant` for any request: the status and the body.
async fn put_capability(gateway: &Arc<Gateway>, grant: &CapabilityGrant) -> (StatusCode, String) {
    put_terms(gateway, grant, any_terms()).await
}

#[tokio::test]
async fn a_capability_that_cannot_register_is_refused_before_the_chain_is_read() {
    // The gateway's RPC is unreachable, so every answer here comes before a
    // chain read.
    let gateway = test_gateway().await;
    let far = now_secs() + 86_400;
    let pending = pending_address(&gateway).await;

    let token = grant(pending, 1, far).to_token();
    for (body, why) in [
        (
            serde_json::json!({ "capability": token }),
            "missing field `terms`",
        ),
        (
            serde_json::json!({ "capability": token, "terms": "any" }),
            "expected struct SignedTerms",
        ),
        (
            serde_json::json!({ "capability": token, "terms": { "hosts": "any" } }),
            "missing field `signature`",
        ),
        (
            serde_json::json!({
                "capability": token, "terms": { "hosts": "all", "signature": "0x00" }
            }),
            "\"hosts\" is \"any\" or a list of host names",
        ),
        (
            serde_json::json!({
                "capability": token,
                "terms": { "hosts": "any", "max_blob_mb": 0, "signature": "0x00" },
            }),
            "max_blob_mb is 1 or more",
        ),
        (
            serde_json::json!({
                "capability": token,
                "terms": { "hosts": "any", "max_blob_mb": -1, "signature": "0x00" },
            }),
            "invalid value: integer `-1`",
        ),
        (
            serde_json::json!({
                "capability": token,
                "terms": { "hosts": "any", "max_mb": 1, "signature": "0x00" },
            }),
            "unknown field `max_mb`",
        ),
        (
            serde_json::json!({ "capability": token, "terms": any_terms(), "max_blob_mb": 1 }),
            "unknown field `max_blob_mb`",
        ),
    ] {
        let (status, _, answer) = exchange(
            &gateway,
            Method::PUT,
            "/_capability",
            &[],
            &body.to_string(),
        )
        .await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}: {answer}");
        assert!(answer.contains(why), "{body}: {answer}");
    }

    let mut zero = grant(pending, 1, far);
    zero.spending_cap = 0;
    let (status, body) = put_capability(&gateway, &zero).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert!(body.contains("cap is zero"), "{body}");

    let expiring = grant(pending, 1, now_secs() + EXPIRY_MARGIN_SECS);
    let (status, body) = put_capability(&gateway, &expiring).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert!(body.contains("inside the margin"), "{body}");

    let stranger = alloy::primitives::Address::repeat_byte(9);
    let (status, body) = put_capability(&gateway, &grant(stranger, 1, far)).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");

    let held = hold_capability(&gateway, 1);
    let (status, body) = put_capability(&gateway, &grant(held, 1, far)).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(body.contains("from this pool"), "{body}");
    // Another pool passes the key checks and stops at the owner signature,
    // which this grant does not carry.
    let (status, body) = put_capability(&gateway, &grant(held, 2, far)).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
}

#[tokio::test]
async fn a_loopback_gateway_answers_nothing_cross_origin() {
    let gateway = test_gateway().await;
    let page = [(header::ORIGIN.as_str(), "https://decdn.org")];
    for path in ["/_delegate", "/_capability", "/_status"] {
        let (status, _, _) = exchange(&gateway, Method::OPTIONS, path, &page, "").await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{path}");
    }
    let (status, headers, body) = exchange(&gateway, Method::GET, "/_delegate", &page, "").await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert!(headers.get(header::ACCESS_CONTROL_ALLOW_ORIGIN).is_none());
}

#[tokio::test]
async fn a_client_outside_a_browser_lists_the_capabilities_and_the_status() {
    let gateway = test_gateway().await;
    let first = hold_capability(&gateway, 1);
    let second = hold_capability(&gateway, 2);
    let (status, _, body) = exchange(&gateway, Method::GET, "/_capability", &[], "").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let listed: Vec<serde_json::Value> = serde_json::from_str(&body).unwrap();
    let signers: Vec<_> = listed
        .iter()
        .map(|c| c["signer"].as_str().unwrap())
        .collect();
    assert_eq!(
        signers,
        [first.to_string(), second.to_string()],
        "registration order"
    );
    let (status, _, body) = exchange(&gateway, Method::GET, "/_status", &[], "").await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

/// What [`Recording`] answers a pull of one blob with.
#[derive(Clone)]
enum Reply {
    /// The pull ends at its cap before any byte, as a blob that the store
    /// already shows to be past the cap does.
    TooLarge,
    /// The pull stops for funding before any byte.
    Funding,
    /// The pull writes nothing and never ends.
    Hold,
    /// The pull writes these bytes, then never ends.
    BytesThenHold(Vec<u8>),
    /// The pull waits for this notice, then fails as a blob no node holds.
    FailOn(Arc<tokio::sync::Notify>),
    /// The size proof never ends, nor does the pull.
    HoldProof,
    /// The pull writes these bytes, then ends at its cap, as a blob larger
    /// than the cap does once the cap's worth has landed.
    BytesThenTooLarge(Vec<u8>),
    /// The pull writes these bytes and succeeds.
    Bytes(Vec<u8>),
    /// The size proof and the pull end as a discovery whose every answer was
    /// a signed `NotFound` ends them.
    Missing,
}

/// A shared, appended log of what the pulls carried.
type Log<T> = Arc<std::sync::Mutex<Vec<T>>>;

/// A pull backend that answers each blob by its hash and records the
/// `--max-blob-mb` each pull runs with, the size cap it carries and its
/// byte window. The sizes in `sizes` are the ones earlier pulls verified. A
/// size proof is logged in `proofs` apart from the pulls. A blob with no
/// reply fails its proof with "no holder", and a `Funding` reply with a
/// funding stop, as its pull would; otherwise the proof records the size
/// `proves` holds for it, if any, as verified.
struct Recording {
    caps: Log<u64>,
    size_caps: Log<Option<u64>>,
    ranges: Log<Option<(u64, u64)>>,
    proofs: Log<[u8; 32]>,
    replies: HashMap<[u8; 32], Reply>,
    sizes: std::sync::Mutex<HashMap<[u8; 32], u64>>,
    proves: HashMap<[u8; 32], u64>,
}

impl Recording {
    /// A backend that answers each blob in `replies` and proves no size.
    fn replying(replies: HashMap<[u8; 32], Reply>) -> Self {
        Self {
            caps: Arc::default(),
            size_caps: Arc::default(),
            ranges: Arc::default(),
            proofs: Arc::default(),
            replies,
            sizes: std::sync::Mutex::default(),
            proves: HashMap::new(),
        }
    }
}

impl worker::Backend for Recording {
    type Host = ();
    type Payer = ();

    async fn open(&self) -> anyhow::Result<()> {
        Ok(())
    }

    fn payer(&self, _credential: Credential) -> anyhow::Result<()> {
        Ok(())
    }

    fn size(&self, (): &(), hash: [u8; 32]) -> Option<u64> {
        self.sizes.lock().unwrap().get(&hash).copied()
    }

    async fn pull(
        &self,
        (): &(),
        (): &(),
        blob: &BlobFetch,
        sink: &mut super::super::fetch::Sink,
    ) -> anyhow::Result<()> {
        if blob.size_only {
            self.proofs.lock().unwrap().push(blob.hash);
            match self.replies.get(&blob.hash) {
                None => anyhow::bail!("no node holds the blob"),
                Some(Reply::Funding) => {
                    return Err(anyhow::Error::new(
                        decdn_client::FundingNeeded::PublisherPool {
                            pool: alloy::primitives::B256::ZERO,
                        },
                    ));
                }
                Some(Reply::HoldProof) => std::future::pending().await,
                Some(Reply::Missing) => return Err(decdn_client::NoSourceHasBlob.into()),
                Some(_) => {}
            }
            if let Some(&size) = self.proves.get(&blob.hash) {
                self.sizes.lock().unwrap().insert(blob.hash, size);
            }
            return Ok(());
        }
        self.caps.lock().unwrap().push(blob.common.max_blob_mb());
        self.size_caps.lock().unwrap().push(blob.size_cap);
        self.ranges.lock().unwrap().push(blob.range);
        let too_large = || {
            anyhow::Error::new(decdn_client::BlobTooLarge {
                reached: (blob.common.max_blob_mb() << 20) + 1,
                ceiling: blob.common.max_blob_mb() << 20,
            })
        };
        let super::super::fetch::Sink::Writer(writer) = sink else {
            anyhow::bail!("the gateway pulls into a writer");
        };
        match self.replies.get(&blob.hash) {
            None => anyhow::bail!("no node holds the blob"),
            Some(Reply::TooLarge) => Err(too_large()),
            Some(Reply::Funding) => Err(anyhow::Error::new(
                decdn_client::FundingNeeded::PublisherPool {
                    pool: alloy::primitives::B256::ZERO,
                },
            )),
            Some(Reply::Hold | Reply::HoldProof) => std::future::pending().await,
            Some(Reply::BytesThenHold(bytes)) => {
                tokio::io::AsyncWriteExt::write_all(writer, bytes).await?;
                std::future::pending().await
            }
            Some(Reply::FailOn(notice)) => {
                notice.notified().await;
                anyhow::bail!("no node holds the blob")
            }
            Some(Reply::BytesThenTooLarge(bytes)) => {
                tokio::io::AsyncWriteExt::write_all(writer, bytes).await?;
                Err(too_large())
            }
            Some(Reply::Missing) => Err(decdn_client::NoSourceHasBlob.into()),
            Some(Reply::Bytes(bytes)) => {
                // A pull of a window writes the window, as the client does.
                let window = match blob.range {
                    Some((offset, len)) => {
                        let start = usize::try_from(offset)?.min(bytes.len());
                        let end = usize::try_from(offset + len)?.min(bytes.len());
                        &bytes[start..end]
                    }
                    None => bytes.as_slice(),
                };
                tokio::io::AsyncWriteExt::write_all(writer, window).await?;
                Ok(())
            }
        }
    }

    async fn close(&self, (): ()) {}
}

/// The blob the single-reply gateways serve.
const BLOB: [u8; 32] = [0xab; 32];

/// A gateway on [`Recording`] that answers [`BLOB`] with `reply`, holding a
/// capability that pays for every host, and the caps its pulls record.
async fn recording_gateway(
    reply: Reply,
    args: &[&str],
) -> (Arc<Gateway>, Arc<std::sync::Mutex<Vec<u64>>>) {
    recording_gateway_of(HashMap::from([(BLOB, reply)]), args).await
}

/// A gateway on [`Recording`] that answers each blob in `replies`.
async fn recording_gateway_of(
    replies: HashMap<[u8; 32], Reply>,
    args: &[&str],
) -> (Arc<Gateway>, Arc<std::sync::Mutex<Vec<u64>>>) {
    recording_gateway_slots(replies, args, 1).await
}

/// [`recording_gateway_of`] whose worker runs `worker_slots` pulls at once.
async fn recording_gateway_slots(
    replies: HashMap<[u8; 32], Reply>,
    args: &[&str],
    worker_slots: usize,
) -> (Arc<Gateway>, Arc<std::sync::Mutex<Vec<u64>>>) {
    let (gateway, caps, _) =
        recording_gateway_proving(replies, HashMap::new(), args, worker_slots).await;
    (gateway, caps)
}

/// [`recording_gateway_of`] whose size proofs prove the sizes in `proves`,
/// and the blobs its proofs ran for.
async fn recording_gateway_proving(
    replies: HashMap<[u8; 32], Reply>,
    proves: HashMap<[u8; 32], u64>,
    args: &[&str],
    worker_slots: usize,
) -> (Arc<Gateway>, Log<u64>, Log<[u8; 32]>) {
    let (caps, proofs) = (Arc::default(), Log::default());
    let backend = Recording {
        caps: Arc::clone(&caps),
        proofs: Arc::clone(&proofs),
        proves,
        ..Recording::replying(replies)
    };
    let gateway = test_gateway_slots(backend, flags(args), worker_slots).await;
    hold_capability(&gateway, 0);
    (gateway, caps, proofs)
}

/// A paid `GET path`: the status and the body as text.
async fn get(gateway: &Arc<Gateway>, path: &str) -> (StatusCode, String) {
    let req = Request::builder()
        .method(Method::GET)
        .uri(path)
        .header(header::HOST, "127.0.0.1:8484")
        .body(Full::new(Bytes::new()))
        .unwrap();
    let response = Arc::clone(gateway).handle(req).await;
    let status = response.status();
    let body = response.into_body().collect().await.unwrap().to_bytes();
    (status, String::from_utf8(body.to_vec()).unwrap())
}

#[tokio::test]
async fn a_manifest_pull_is_capped_and_an_oversize_blob_is_not_found() {
    let blob = alloy::hex::encode(BLOB);
    let (gateway, caps) = recording_gateway(Reply::TooLarge, &[]).await;
    let (status, body) = get(&gateway, &format!("/{blob}/?ns=7")).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert!(
        body.contains(&format!("fetch `/{blob}?ns=7` for the raw blob")),
        "the gateway serves the raw blob past the manifest cap: {body}"
    );
    // The verdict is remembered: the next request pulls nothing, and its
    // hint names its own namespace.
    let (status, body) = get(&gateway, &format!("/{blob}/a.bin?ns=9")).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert!(
        body.contains(&format!("fetch `/{blob}?ns=9` for the raw blob")),
        "{body}"
    );
    assert_eq!(*caps.lock().unwrap(), [MAX_MANIFEST_MB]);

    let (gateway, caps) = recording_gateway(Reply::TooLarge, &["--max-blob-mb", "10"]).await;
    let (status, body) = get(&gateway, &format!("/{blob}/")).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert!(
        !body.contains("raw blob"),
        "the raw blob takes the same cap, so no hint names it: {body}"
    );
    assert_eq!(*caps.lock().unwrap(), [10], "a lower gateway cap stays");
}

/// The client ends a pull at its cap only after the cap's worth of bytes
/// has landed, so the stop arrives after the manifest bytes start.
#[tokio::test]
async fn a_cap_stop_after_the_first_bytes_is_not_found() {
    let reply = Reply::BytesThenTooLarge(b"{\"version\": 1, ".to_vec());
    let (gateway, caps) = recording_gateway(reply, &["--max-blob-mb", "10"]).await;
    let path = format!("/{}/", alloy::hex::encode(BLOB));
    let (status, body) = get(&gateway, &path).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    let (status, again) = get(&gateway, &path).await;
    assert_eq!(
        (status, again.as_str()),
        (StatusCode::NOT_FOUND, body.as_str())
    );
    assert_eq!(*caps.lock().unwrap(), [10], "the cap stop is remembered");
}

/// A blob no node holds answers 404 as soon as its pull's discovery finds no
/// holder, and a repeat request inside [`MISSING_FOR`] starts no pull. A
/// bundle URI under it, whose manifest is that blob, is missing too.
#[tokio::test]
async fn a_blob_no_node_holds_is_not_found_and_remembered() {
    let (gateway, caps, proofs) = recording_gateway_proving(
        HashMap::from([(BLOB, Reply::Missing)]),
        HashMap::new(),
        &[],
        1,
    )
    .await;
    let blob = alloy::hex::encode(BLOB);
    for _ in 0..2 {
        let (status, body) = get(&gateway, &format!("/{blob}")).await;
        assert_eq!((status, body.as_str()), (StatusCode::NOT_FOUND, MISSING));
    }
    assert_eq!(proofs.lock().unwrap().len(), 1, "the repeat starts no pull");
    let (status, body) = get(&gateway, &format!("/{blob}/")).await;
    assert_eq!((status, body.as_str()), (StatusCode::NOT_FOUND, MISSING));
    assert!(caps.lock().unwrap().is_empty(), "no manifest pull either");
    // Another namespace routes another pull.
    let (status, _) = get(&gateway, &format!("/{blob}?ns=9")).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(proofs.lock().unwrap().len(), 2);
}

/// A missing blob lapses [`MISSING_FOR`] after its pull, and the oldest
/// entry leaves first once [`MAX_MISSING`] are held.
#[test]
fn a_missing_blob_lapses() {
    let now = Instant::now();
    let mut missing = Missing::default();
    missing.insert((BLOB, None), now);
    assert!(missing.contains(&(BLOB, None), now));
    assert!(!missing.contains(&(BLOB, Some(9)), now));
    let just_before = (now + MISSING_FOR)
        .checked_sub(Duration::from_millis(1))
        .unwrap();
    assert!(missing.contains(&(BLOB, None), just_before));
    assert!(!missing.contains(&(BLOB, None), now + MISSING_FOR));
    for i in 0..=MAX_MISSING {
        missing.insert(([0; 32], Some(u64::try_from(i).unwrap())), now);
    }
    assert_eq!(missing.entries.len(), MAX_MISSING);
    assert!(!missing.contains(&([0; 32], Some(0)), now));
}

#[tokio::test]
async fn a_raw_blob_pull_keeps_the_gateway_cap() {
    let (gateway, caps) = recording_gateway(Reply::Bytes(b"raw".to_vec()), &[]).await;
    let (status, _) = get(&gateway, &format!("/{}", alloy::hex::encode(BLOB))).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(*caps.lock().unwrap(), [flags(&[]).max_blob_mb()]);
    assert_ne!(flags(&[]).max_blob_mb(), MAX_MANIFEST_MB);
}

#[tokio::test]
async fn a_blob_that_is_not_a_manifest_is_not_found() {
    let (gateway, caps) = recording_gateway(Reply::Bytes(b"not json".to_vec()), &[]).await;
    let blob = alloy::hex::encode(BLOB);
    let (status, first) = get(&gateway, &format!("/{blob}/")).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert!(
        first.contains(&format!("fetch `/{blob}` for the raw blob")),
        "{first}"
    );
    // The repeat request pays for no second pull, and its hint names its
    // own namespace.
    let (status, again) = get(&gateway, &format!("/{blob}/?ns=9")).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(
        again,
        first.replace(&format!("`/{blob}`"), &format!("`/{blob}?ns=9`"))
    );
    assert_eq!(*caps.lock().unwrap(), [MAX_MANIFEST_MB]);
}

/// A pull that failed upstream says nothing of the blob, so the next request
/// pulls again.
#[tokio::test]
async fn a_failed_manifest_pull_is_not_remembered() {
    let (gateway, caps) = recording_gateway_of(HashMap::new(), &[]).await;
    let blob = alloy::hex::encode(BLOB);
    for _ in 0..2 {
        let (status, body) = get(&gateway, &format!("/{blob}/")).await;
        assert_eq!(status, StatusCode::BAD_GATEWAY, "{body}");
    }
    assert_eq!(*caps.lock().unwrap(), [MAX_MANIFEST_MB; 2]);
}

/// A bundle reads its manifest under the manifest cap, once, and serves its
/// entries under the gateway's own cap.
#[tokio::test]
async fn a_bundle_serves_its_index_and_entries() {
    let entry = [0xe0; 32];
    let manifest = format!(
        r#"{{"version": 1, "entries": [{{"path": "a.bin", "hash": "{}", "size": 3}}]}}"#,
        format_hash(entry)
    );
    let replies = HashMap::from([
        (BLOB, Reply::Bytes(manifest.into_bytes())),
        (entry, Reply::Bytes(b"abc".to_vec())),
    ]);
    let (gateway, caps) = recording_gateway_of(replies, &[]).await;
    let blob = alloy::hex::encode(BLOB);
    let (status, body) = get(&gateway, &format!("/{blob}/a.bin")).await;
    assert_eq!((status, body.as_str()), (StatusCode::OK, "abc"));
    let (status, body) = get(&gateway, &format!("/{blob}/")).await;
    assert_eq!(status, StatusCode::OK);
    assert!(body.contains("a.bin"), "{body}");
    assert_eq!(
        *caps.lock().unwrap(),
        [MAX_MANIFEST_MB, flags(&[]).max_blob_mb()],
        "the index reads the cached manifest"
    );
}

/// A manifest with an entry hash that does not parse is malformed: its index
/// and every entry, a valid sibling too, answer 404 naming the bad entry with
/// no raw-blob hint, the index links nothing, and no pull for an entry starts.
#[tokio::test]
async fn a_malformed_entry_hash_makes_the_bundle_not_found() {
    let manifest = serde_json::json!({"version": 1, "entries": [
        {"path": "ok.bin", "hash": format_hash([0xe0; 32]), "size": 3},
        {"path": "a.bin", "hash": "zz", "size": 3},
    ]});
    let (gateway, caps) =
        recording_gateway(Reply::Bytes(manifest.to_string().into_bytes()), &[]).await;
    let blob = alloy::hex::encode(BLOB);
    let paths = [
        format!("/{blob}/a.bin"),
        format!("/{blob}/ok.bin"),
        format!("/{blob}/"),
    ];
    for path in &paths {
        let (status, body) = get(&gateway, path).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{path}: {body}");
        assert!(
            body.contains(r#"bundle entry "a.bin" has a malformed hash"#),
            "{path}: {body}"
        );
        assert!(body.contains(MALFORMED_MANIFEST), "{path}: {body}");
        assert!(!body.contains("raw blob"), "{path}: {body}");
        assert!(!body.contains("href"), "{path}: {body}");
    }
    assert_eq!(
        *caps.lock().unwrap(),
        [MAX_MANIFEST_MB],
        "the first request pulls only the manifest, and the rest none"
    );
}

/// A malformed manifest quotes its publisher's path and hash string, so the
/// remembered verdict, and the 404 that carries it, keep only the first
/// [`MAX_VERDICT_TEXT`] bytes.
#[tokio::test]
async fn a_malformed_manifest_with_huge_fields_is_remembered_clipped() {
    let path = "p".repeat(100 << 10);
    let manifest = serde_json::json!({"version": 1, "entries": [
        {"path": path, "hash": "z".repeat(100 << 10), "size": 3},
    ]});
    let (gateway, caps) =
        recording_gateway(Reply::Bytes(manifest.to_string().into_bytes()), &[]).await;
    let blob = alloy::hex::encode(BLOB);
    for _ in 0..2 {
        let (status, body) = get(&gateway, &format!("/{blob}/")).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert!(body.starts_with(MALFORMED_MANIFEST), "{}", &body[..80]);
        assert!(body.len() <= MAX_VERDICT_TEXT + 1, "{}", body.len());
    }
    assert_eq!(*caps.lock().unwrap(), [MAX_MANIFEST_MB]);
    let kept = gateway.not_manifests.lock().unwrap();
    let NotManifest::Plain(text) = &kept.entries[0].1 else {
        panic!("a malformed manifest is a plain verdict");
    };
    assert!(text.len() <= MAX_VERDICT_TEXT);
}

/// A response's status, headers and body as text.
struct Answer {
    status: StatusCode,
    headers: HeaderMap,
    body: String,
}

impl Answer {
    fn header(&self, name: header::HeaderName) -> Option<&str> {
        self.headers.get(name).and_then(|v| v.to_str().ok())
    }
}

/// `GET path` with `Host: host` and `headers`.
async fn request(
    gateway: &Arc<Gateway>,
    host: &str,
    path: &str,
    headers: &[(&str, &str)],
) -> Answer {
    send(gateway, Method::GET, host, path, headers).await
}

/// `method path` with `Host: host` and `headers`, and an empty body.
async fn send(
    gateway: &Arc<Gateway>,
    method: Method,
    host: &str,
    path: &str,
    headers: &[(&str, &str)],
) -> Answer {
    let mut req = Request::builder()
        .method(method)
        .uri(path)
        .header(header::HOST, host);
    for (name, value) in headers {
        req = req.header(*name, *value);
    }
    let response = Arc::clone(gateway)
        .handle(req.body(Full::new(Bytes::new())).unwrap())
        .await;
    let status = response.status();
    let headers = response.headers().clone();
    let body = response.into_body().collect().await.unwrap().to_bytes();
    Answer {
        status,
        headers,
        body: String::from_utf8(body.to_vec()).unwrap(),
    }
}

/// The browser headers of the site's own subresource request.
const SAME_ORIGIN: &[(&str, &str)] = &[
    ("sec-fetch-site", "same-origin"),
    ("sec-fetch-mode", "no-cors"),
    ("sec-fetch-dest", "style"),
];

/// The browser headers of a typed URL.
const TYPED: &[(&str, &str)] = &[
    ("sec-fetch-site", "none"),
    ("sec-fetch-mode", "navigate"),
    ("sec-fetch-dest", "document"),
];

/// A link click on the site's own page.
const CLICK: &[(&str, &str)] = &[
    ("sec-fetch-site", "same-origin"),
    ("sec-fetch-mode", "navigate"),
    ("sec-fetch-dest", "document"),
];

const PAGE: [u8; 32] = [0xe1; 32];
const STYLE: [u8; 32] = [0xe2; 32];
const DOCS: [u8; 32] = [0xe3; 32];
const FEED: [u8; 32] = [0xec; 32];
const EMPTY_FEED: [u8; 32] = [0xed; 32];
const OTHER: [u8; 32] = [0xcd; 32];

/// An RSS document that runs a script if a browser renders it as XML.
const RSS: &str = "<rss version=\"2.0\"><script xmlns=\"http://www.w3.org/1999/xhtml\">\
                   alert(1)</script></rss>";

/// A gateway serving [`BLOB`] as a site bundle with `index.html`,
/// `css/site.css`, `docs/index.html`, `feed.rss` and the empty `empty.rss`,
/// the blob [`OTHER`], and the host of that site.
async fn site_gateway() -> (Arc<Gateway>, String) {
    let (gateway, host, _) = site_gateway_logged().await;
    (gateway, host)
}

/// [`site_gateway`], and the cap of every pull it starts.
async fn site_gateway_logged() -> (Arc<Gateway>, String, Arc<std::sync::Mutex<Vec<u64>>>) {
    let other = alloy::hex::encode(OTHER);
    let manifest = serde_json::json!({"version": 1, "entries": [
        {"path": "index.html", "hash": format_hash(PAGE)},
        {"path": "css/site.css", "hash": format_hash(STYLE)},
        {"path": "docs/index.html", "hash": format_hash(DOCS)},
        {"path": "feed.rss", "hash": format_hash(FEED)},
        {"path": "empty.rss", "hash": format_hash(EMPTY_FEED), "size": 0},
    ]});
    let page = format!(
        "<!doctype html><link rel=stylesheet href=\"css/site.css\">\
         <img src=\"decdn:{other}\"><a href=\"decdn:{other}/\">other</a>"
    );
    let replies = HashMap::from([
        (BLOB, Reply::Bytes(manifest.to_string().into_bytes())),
        (PAGE, Reply::Bytes(page.into_bytes())),
        (
            STYLE,
            Reply::Bytes(format!("a {{ background: url(decdn:{other}) }}").into_bytes()),
        ),
        (DOCS, Reply::Bytes(b"<p>docs</p>".to_vec())),
        (FEED, Reply::Bytes(RSS.as_bytes().to_vec())),
        (OTHER, Reply::Bytes(b"other bytes".to_vec())),
    ]);
    let (gateway, caps) = recording_gateway_of(replies, &[]).await;
    let host = gateway.sites.site_host(&Site {
        hash: BLOB,
        namespace: None,
    });
    (gateway, host, caps)
}

#[tokio::test]
async fn a_site_serves_its_index_as_html_with_uris_rewritten() {
    let (gateway, host) = site_gateway().await;
    let other = alloy::hex::encode(OTHER);
    let page = request(&gateway, &host, "/", TYPED).await;
    assert_eq!(page.status, StatusCode::OK, "{}", page.body);
    assert_eq!(
        page.header(header::CONTENT_TYPE),
        Some("text/html; charset=utf-8")
    );
    assert!(
        page.body.contains(&format!("src=\"/_decdn/{other}\"")),
        "{}",
        page.body
    );
    assert!(
        page.body.contains(&format!("href=\"/_decdn/{other}/\"")),
        "{}",
        page.body
    );
    assert!(!page.body.contains("decdn:"), "{}", page.body);
    assert!(!page.body.contains("8484"), "{}", page.body);
    assert_eq!(page.header(header::CONTENT_LENGTH), None);
    // A site page loads what it names, as on any web host.
    assert_eq!(page.header(header::CONTENT_SECURITY_POLICY), None);

    let style = request(&gateway, &host, "/css/site.css", SAME_ORIGIN).await;
    assert_eq!(style.status, StatusCode::OK);
    assert_eq!(
        style.header(header::CONTENT_TYPE),
        Some("text/css; charset=utf-8")
    );
    assert_eq!(
        style.body,
        format!("a {{ background: url(/_decdn/{other}) }}")
    );
}

#[tokio::test]
async fn a_site_directory_serves_its_index() {
    let (gateway, host) = site_gateway().await;
    let docs = request(&gateway, &host, "/docs/", CLICK).await;
    assert_eq!(
        (docs.status, docs.body.as_str()),
        (StatusCode::OK, "<p>docs</p>")
    );
    let bare = request(&gateway, &host, "/docs", CLICK).await;
    assert_eq!(bare.status, StatusCode::FOUND);
    assert_eq!(bare.header(header::LOCATION), Some("docs/"));
    // The query belongs to the page, and the redirect keeps it.
    let queried = request(&gateway, &host, "/docs?tab=2", CLICK).await;
    assert_eq!(queried.status, StatusCode::FOUND);
    assert_eq!(queried.header(header::LOCATION), Some("docs/?tab=2"));
    let missing = request(&gateway, &host, "/nope.html", CLICK).await;
    assert_eq!(missing.status, StatusCode::NOT_FOUND);
}

/// A directory in a bundle under `/_decdn/` serves its `index.html`, as a
/// site's own directory does, and its redirect keeps the request's `ns=`.
#[tokio::test]
async fn a_directory_under_decdn_serves_its_index() {
    let (gateway, host) = site_gateway().await;
    let hex = alloy::hex::encode(BLOB);
    let bare = request(&gateway, &host, &format!("/_decdn/{hex}/docs"), SAME_ORIGIN).await;
    assert_eq!(bare.status, StatusCode::FOUND, "{}", bare.body);
    assert_eq!(bare.header(header::LOCATION), Some("docs/"));
    let docs = request(
        &gateway,
        &host,
        &format!("/_decdn/{hex}/docs/"),
        SAME_ORIGIN,
    )
    .await;
    assert_eq!(
        (docs.status, docs.body.as_str()),
        (StatusCode::OK, "<p>docs</p>")
    );
    let hinted = request(
        &gateway,
        &host,
        &format!("/_decdn/{hex}/docs?ns=7"),
        SAME_ORIGIN,
    )
    .await;
    assert_eq!(hinted.status, StatusCode::FOUND, "{}", hinted.body);
    assert_eq!(hinted.header(header::LOCATION), Some("docs/?ns=7"));
    let hinted_docs = request(
        &gateway,
        &host,
        &format!("/_decdn/{hex}/docs/?ns=7"),
        SAME_ORIGIN,
    )
    .await;
    assert_eq!(
        (hinted_docs.status, hinted_docs.body.as_str()),
        (StatusCode::OK, "<p>docs</p>")
    );
    // A navigation opens the directory itself on the bundle's site.
    let opened = request(&gateway, &host, &format!("/_decdn/{hex}/docs/"), CLICK).await;
    assert_eq!(opened.status, StatusCode::FOUND, "{}", opened.body);
    let docs_url = format!("{}/docs/", gateway.sites.origin(&host));
    assert_eq!(opened.header(header::LOCATION), Some(docs_url.as_str()));
    // A namespace hint rides in the site's one label, up to 10 digits; a
    // longer one fits no DNS label.
    let max = site::MAX_HINT;
    let longest = request(
        &gateway,
        &host,
        &format!("/_decdn/{hex}/docs/?ns={max}"),
        CLICK,
    )
    .await;
    let hinted_site = gateway.sites.site_host(&Site {
        hash: BLOB,
        namespace: Some(max),
    });
    assert!(hinted_site.starts_with(&format!("{max}-")), "{hinted_site}");
    let hinted_url = format!("{}/docs/", gateway.sites.origin(&hinted_site));
    assert_eq!(longest.header(header::LOCATION), Some(hinted_url.as_str()));
    let too_long = request(
        &gateway,
        &host,
        &format!("/_decdn/{hex}/docs/?ns={}", max + 1),
        CLICK,
    )
    .await;
    assert_eq!(
        (too_long.status, too_long.body.as_str()),
        (StatusCode::BAD_REQUEST, HINT_TOO_LONG)
    );
    // A directory without an `index.html` has nothing to serve.
    let bare_dir = request(&gateway, &host, &format!("/_decdn/{hex}/css/"), SAME_ORIGIN).await;
    assert_eq!(bare_dir.status, StatusCode::NOT_FOUND, "{}", bare_dir.body);
}

/// A directory under `/_decdn/` names its `index.html`; the bundle root, a
/// file and the query stay as they are.
#[test]
fn directory_index_names_a_bundle_directorys_index() {
    let h = alloy::hex::encode(BLOB);
    for (rest, named) in [
        (format!("{h}/docs/"), format!("{h}/docs/index.html")),
        (
            format!("{h}/docs/?ns=7"),
            format!("{h}/docs/index.html?ns=7"),
        ),
        (format!("{h}/a/b/"), format!("{h}/a/b/index.html")),
        // An empty segment stays one, for the URI parser to refuse.
        (format!("{h}//"), format!("{h}//index.html")),
    ] {
        assert_eq!(directory_index(&rest), (named, Named::Directory), "{rest}");
    }
    for same in [
        format!("{h}/"),
        h.clone(),
        format!("{h}/a.txt?ns=7"),
        format!("{h}/?ns=7"),
    ] {
        assert_eq!(directory_index(&same), (same.clone(), Named::AsIs));
    }
}

#[tokio::test]
async fn decdn_paths_serve_a_pages_requests_and_redirect_its_navigation() {
    let (gateway, host) = site_gateway().await;
    let other = alloy::hex::encode(OTHER);
    let image = request(&gateway, &host, &format!("/_decdn/{other}"), SAME_ORIGIN).await;
    assert_eq!(
        (image.status, image.body.as_str()),
        (StatusCode::OK, "other bytes")
    );

    let other_site = gateway.sites.site_host(&Site {
        hash: OTHER,
        namespace: Some(7),
    });
    let link = request(
        &gateway,
        &host,
        &format!("/_decdn/{other}/a%20b.html?ns=7"),
        CLICK,
    )
    .await;
    assert_eq!(link.status, StatusCode::FOUND);
    assert_eq!(
        link.header(header::LOCATION),
        Some(format!("http://{other_site}/a%20b.html").as_str())
    );

    let download = request(&gateway, &host, &format!("/_decdn/{other}"), CLICK).await;
    assert_eq!(download.status, StatusCode::OK);
    assert!(
        download
            .header(header::CONTENT_DISPOSITION)
            .unwrap()
            .starts_with("attachment"),
    );
}

#[tokio::test]
async fn other_pages_cannot_make_a_site_spend() {
    let (gateway, host) = site_gateway().await;
    let image = [
        ("sec-fetch-site", "cross-site"),
        ("sec-fetch-mode", "no-cors"),
        ("sec-fetch-dest", "image"),
    ];
    let frame = [
        ("sec-fetch-site", "cross-site"),
        ("sec-fetch-mode", "navigate"),
        ("sec-fetch-dest", "iframe"),
    ];
    let sibling = [
        ("sec-fetch-site", "same-site"),
        ("sec-fetch-mode", "cors"),
        ("sec-fetch-dest", "empty"),
    ];
    for headers in [&image[..], &frame[..], &sibling[..]] {
        let answer = request(&gateway, &host, "/", headers).await;
        assert_eq!(answer.status, StatusCode::FORBIDDEN, "{headers:?}");
    }
    let link = [
        ("sec-fetch-site", "same-site"),
        ("sec-fetch-mode", "navigate"),
        ("sec-fetch-dest", "document"),
    ];
    let deep = request(&gateway, &host, "/docs/", &link).await;
    assert_eq!(deep.status, StatusCode::OK);
    assert!(deep.body.contains("Open this decdn site?"), "{}", deep.body);
}

/// A link on another site, and one on a sibling site.
const LINKED: &[&[(&str, &str)]] = &[
    &[
        ("sec-fetch-site", "cross-site"),
        ("sec-fetch-mode", "navigate"),
        ("sec-fetch-dest", "document"),
    ],
    &[
        ("sec-fetch-site", "same-site"),
        ("sec-fetch-mode", "navigate"),
        ("sec-fetch-dest", "document"),
    ],
];

/// A link on another site opens a site's interstitial, which names the site,
/// links Continue to its own URL, may not be framed, and pays for nothing:
/// the site serves no entry for that navigation, and each link asks again.
#[tokio::test]
async fn a_cross_site_navigation_gets_the_interstitial_and_no_pull_starts() {
    for linked in LINKED {
        let (gateway, host, caps) = site_gateway_logged().await;
        let page = request(&gateway, &host, "/docs/?tab=2", linked).await;
        assert_eq!(page.status, StatusCode::OK, "{linked:?}");
        assert!(page.body.contains(&host), "{}", page.body);
        assert!(
            page.body.contains(&alloy::hex::encode(BLOB)),
            "{}",
            page.body
        );
        assert!(!page.body.contains("<p>docs</p>"), "{}", page.body);
        assert!(page.body.contains("<a class=\"go\" href=\"\">Continue</a>"));
        let policy = page.header(header::CONTENT_SECURITY_POLICY).unwrap();
        assert_eq!(policy, consent::POLICY);
        assert_eq!(page.header(header::X_FRAME_OPTIONS), Some("DENY"));
        assert_eq!(page.header(header::CACHE_CONTROL), Some("no-store"));
        assert!(caps.lock().unwrap().is_empty(), "{linked:?}");
        // A second link still asks.
        let again = request(&gateway, &host, "/", linked).await;
        assert!(again.body.contains("Open this decdn site?"));
    }
}

/// Continue on the interstitial navigates to the same URL from the site's
/// own origin (`same-origin`), and the site serves it and spends. The next
/// link from another site asks again.
#[tokio::test]
async fn a_same_origin_navigation_to_the_same_url_serves_and_spends() {
    let (gateway, host, caps) = site_gateway_logged().await;
    let page = request(&gateway, &host, "/docs/?tab=2", LINKED[0]).await;
    assert!(page.body.contains("Open this decdn site?"), "{}", page.body);
    assert!(caps.lock().unwrap().is_empty());
    let docs = request(&gateway, &host, "/docs/?tab=2", CLICK).await;
    assert_eq!(
        (docs.status, docs.body.as_str()),
        (StatusCode::OK, "<p>docs</p>")
    );
    assert!(!caps.lock().unwrap().is_empty());
    let again = request(&gateway, &host, "/docs/?tab=2", LINKED[0]).await;
    assert!(
        again.body.contains("Open this decdn site?"),
        "{}",
        again.body
    );
}

/// A typed URL, a bookmark and the site's own navigation open a site with
/// no interstitial.
#[tokio::test]
async fn typed_and_own_navigation_open_a_site_directly() {
    let (gateway, host) = site_gateway().await;
    for headers in [TYPED, CLICK] {
        let docs = request(&gateway, &host, "/docs/", headers).await;
        assert_eq!(
            (docs.status, docs.body.as_str()),
            (StatusCode::OK, "<p>docs</p>"),
            "{headers:?}"
        );
    }
}

/// A client outside a browser sends no `Sec-Fetch-Site`, and a site spends
/// for it.
#[tokio::test]
async fn a_client_outside_a_browser_reads_a_site() {
    let (gateway, host) = site_gateway().await;
    for headers in [&[][..], &[("user-agent", "curl/8.0")][..]] {
        let answer = request(&gateway, &host, "/docs/", headers).await;
        assert_eq!(
            (answer.status, answer.body.as_str()),
            (StatusCode::OK, "<p>docs</p>"),
            "{headers:?}"
        );
    }
}

#[tokio::test]
async fn a_site_answers_no_gateway_api_and_a_bad_site_host_is_refused() {
    let (gateway, host) = site_gateway().await;
    for path in ["/_delegate", "/_capability"] {
        let answer = request(&gateway, &host, path, TYPED).await;
        assert_eq!(answer.status, StatusCode::NOT_FOUND, "{path}");
    }
    let answer = request(&gateway, "127.0.0.1:8484", "/_delegate", &[]).await;
    assert_eq!(answer.status, StatusCode::OK, "the bare origin answers it");
    for bad in [
        format!("1{}", &host[1..]),
        host.replace("8484", "8485"),
        "evil.example:8484".to_owned(),
    ] {
        let answer = request(&gateway, &bad, "/", TYPED).await;
        assert_eq!(answer.status, StatusCode::FORBIDDEN, "{bad}");
    }
}

#[tokio::test]
async fn a_site_without_an_index_lists_its_entries_relatively() {
    let manifest = serde_json::json!({"version": 1, "entries": [
        {"path": "a b.txt", "hash": format_hash([0xe0; 32])},
    ]});
    let (gateway, _) =
        recording_gateway(Reply::Bytes(manifest.to_string().into_bytes()), &[]).await;
    let host = gateway.sites.site_host(&Site {
        hash: BLOB,
        namespace: None,
    });
    let list = request(&gateway, &host, "/", TYPED).await;
    assert_eq!(list.status, StatusCode::OK);
    assert!(list.body.contains("href=\"./a%20b.txt\""), "{}", list.body);
}

#[tokio::test]
async fn a_navigation_on_the_bare_origin_opens_a_bundle_as_its_site() {
    let gateway = test_gateway().await;
    let blob = alloy::hex::encode(BLOB);
    let site = gateway.sites.site_host(&Site {
        hash: BLOB,
        namespace: Some(3),
    });
    let answer = request(&gateway, "127.0.0.1:8484", &format!("/{blob}/?ns=3"), TYPED).await;
    assert_eq!(answer.status, StatusCode::FOUND);
    assert_eq!(
        answer.header(header::LOCATION),
        Some(format!("http://{site}/").as_str())
    );
    let answer = request(&gateway, "127.0.0.1:8484", &format!("/{blob}"), TYPED).await;
    assert_eq!(
        answer.status,
        StatusCode::PAYMENT_REQUIRED,
        "a blob has no site"
    );
    // A hint that fits no site label has no site to open.
    let path = format!("/{blob}/?ns={}", site::MAX_HINT + 1);
    let answer = request(&gateway, "127.0.0.1:8484", &path, TYPED).await;
    assert_eq!(
        (answer.status, answer.body.as_str()),
        (StatusCode::BAD_REQUEST, HINT_TOO_LONG)
    );
}

/// The answer to a redirect whose namespace hint fits no site label.
const HINT_TOO_LONG: &str = "a site host carries a namespace hint of at most 10 digits\n";

/// A public gateway sends every bundle request to its site, so a hint that
/// fits no site label answers 400 there, to a client outside a browser too.
#[tokio::test]
async fn a_public_bundle_request_with_a_hint_no_label_holds_is_refused() {
    let (gateway, _logs, _) =
        public_gateway_serving(HashMap::new(), HashMap::new(), flags(&[]), None).await;
    let blob = alloy::hex::encode(BLOB);
    for path in [
        format!("/{blob}/?ns={}", site::MAX_HINT + 1),
        format!("/{blob}/a.txt?ns={}", u64::MAX),
    ] {
        let answer = request(&gateway, "decdn.test", &path, &[]).await;
        assert_eq!(
            (answer.status, answer.body.as_str()),
            (StatusCode::BAD_REQUEST, HINT_TOO_LONG),
            "{path}"
        );
    }
}

/// A bundle request that is no navigation is served at the bare origin, as
/// a listing of the bundle.
#[tokio::test]
async fn a_bundle_request_that_is_no_navigation_stays_on_the_bare_origin() {
    let (gateway, _) = site_gateway().await;
    let blob = alloy::hex::encode(BLOB);
    let cors = [
        ("sec-fetch-site", "same-origin"),
        ("sec-fetch-mode", "cors"),
        ("sec-fetch-dest", "empty"),
    ];
    for headers in [&[][..], &cors[..]] {
        let answer = request(&gateway, "127.0.0.1:8484", &format!("/{blob}/"), headers).await;
        assert_eq!(
            answer.status,
            StatusCode::OK,
            "{headers:?}: {}",
            answer.body
        );
        assert!(answer.body.contains("index.html"), "{}", answer.body);
        assert_eq!(answer.header(header::LOCATION), None);
    }
}

#[tokio::test]
async fn the_bare_origin_still_serves_markup_as_text() {
    let (gateway, _) = site_gateway().await;
    let req = Request::builder()
        .method(Method::GET)
        .uri(format!("/{}/index.html", alloy::hex::encode(BLOB)))
        .header(header::HOST, "127.0.0.1:8484")
        .body(Full::new(Bytes::new()))
        .unwrap();
    let response = Arc::clone(&gateway).handle(req).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()[header::CONTENT_TYPE],
        "text/plain; charset=utf-8"
    );
    assert_eq!(
        response.headers()[header::CONTENT_SECURITY_POLICY],
        "sandbox"
    );
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert!(
        String::from_utf8_lossy(&body).contains("decdn:"),
        "not rewritten"
    );
}

/// An `.rss` entry on the bare origin is neutralised to plain text and
/// sandboxed, streamed or empty: a browser renders any `+xml` type as an XML
/// document, so an XHTML-namespaced script inside one would otherwise run on
/// the gateway's origin.
#[tokio::test]
async fn the_bare_origin_neutralises_and_sandboxes_an_rss_entry() {
    let (gateway, _) = site_gateway().await;
    let blob = alloy::hex::encode(BLOB);
    for (path, body) in [("feed.rss", RSS), ("empty.rss", "")] {
        let answer = request(&gateway, "127.0.0.1:8484", &format!("/{blob}/{path}"), &[]).await;
        assert_eq!(answer.status, StatusCode::OK, "{path}");
        assert_eq!(
            answer.header(header::CONTENT_TYPE),
            Some("text/plain; charset=utf-8"),
            "{path}"
        );
        assert_eq!(
            answer.header(header::CONTENT_SECURITY_POLICY),
            Some("sandbox"),
            "{path}"
        );
        assert_eq!(answer.body, body, "{path} not rewritten");
    }
}

#[test]
fn is_active_type_matches_the_xml_suffix_only() {
    for active in [
        "application/xml",
        "application/rss+xml",
        "image/svg+xml",
        "application/javascript",
    ] {
        assert!(is_active_type(active), "{active}");
    }
    for passive in [
        "application/epub+zip",
        "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        "application/pdf",
        "image/png",
    ] {
        assert!(!is_active_type(passive), "{passive}");
    }
}

#[test]
fn only_a_cap_stop_marks_a_manifest_pull_not_a_manifest() {
    let too_large = || {
        anyhow::Error::new(decdn_client::BlobTooLarge {
            reached: 2,
            ceiling: 1,
        })
    };
    assert!(matches!(
        over_manifest_cap(PullError::Other(too_large()).into()),
        ManifestStop::Not(NotManifest::OverCap(_))
    ));
    assert!(matches!(
        over_manifest_cap(PullError::Other(anyhow::anyhow!("no node")).into()),
        ManifestStop::Pull(PullError::Other(_))
    ));
    assert!(matches!(
        over_manifest_cap(PullError::Funding(too_large()).into()),
        ManifestStop::Pull(PullError::Funding(_))
    ));
}

#[derive(clap::Parser)]
struct Flags {
    #[command(flatten)]
    common: cli::ClientFetchArgs,
}

fn flags(args: &[&str]) -> cli::ClientFetchArgs {
    <Flags as clap::Parser>::try_parse_from(std::iter::once("gateway").chain(args.iter().copied()))
        .unwrap()
        .common
}

#[test]
fn a_public_gateway_caps_blobs_at_ten_mib_unless_the_flag_says_otherwise() {
    let filled = |args: &[&str], public: bool| {
        let mut common = flags(args);
        fill_blob_cap(&mut common, public);
        common.max_blob_mb
    };
    assert_eq!(filled(&[], true), Some(PUBLIC_MAX_BLOB_MB));
    assert_eq!(filled(&[], false), Some(DEFAULT_MAX_BLOB_MB));
    assert_eq!(filled(&["--max-blob-mb", "2048"], true), Some(2048));
    assert_eq!(filled(&["--max-blob-mb", "0"], true), Some(0));
}

#[test]
fn the_gateway_drops_the_password_file_and_refuses_key_flags() {
    let common = fetch_flags(&flags(&["--keystore-password-file", "/pw"])).unwrap();
    assert!(common.keystore_password_file.is_none());
    for flag in [
        ["--keystore", "/ks"],
        ["--capability", "dcap1:x"],
        ["--capability-file", "/cap"],
    ] {
        assert!(fetch_flags(&flags(&flag)).is_err(), "{flag:?}");
    }
}

#[test]
fn classify_finds_funding_attached_as_context() {
    let funding = decdn_client::FundingNeeded::PublisherPool {
        pool: alloy::primitives::B256::ZERO,
    };
    let e = anyhow::anyhow!("refused").context(funding).context("outer");
    assert!(matches!(classify(e), PullError::Funding(_)));
    assert!(matches!(
        classify(anyhow::anyhow!("no node")),
        PullError::Other(_)
    ));
}

#[tokio::test]
async fn a_pull_that_fails_before_any_byte_is_an_error() {
    let (writer, mut reader) = tokio::io::duplex(64);
    let (done_tx, done_rx) = oneshot::channel();
    drop(writer);
    done_tx.send(Err(anyhow::anyhow!("not found"))).unwrap();
    let Err(PullError::Other(e)) = first_chunk(&mut reader, done_rx).await else {
        panic!("expected the pull's error");
    };
    assert_eq!(e.to_string(), "not found");
}

#[tokio::test]
async fn an_empty_successful_pull_is_an_empty_body() {
    let (writer, mut reader) = tokio::io::duplex(64);
    let (done_tx, done_rx) = oneshot::channel();
    drop(writer);
    done_tx.send(Ok(Ended { paid: false })).unwrap();
    let Ok((first, done)) = first_chunk(&mut reader, done_rx).await else {
        panic!("expected an empty body");
    };
    assert!(first.is_empty());
    assert!(finished(done).await.is_ok());
}

#[tokio::test]
async fn the_first_bytes_come_back_before_the_pull_ends() {
    let (mut writer, mut reader) = tokio::io::duplex(64);
    let (_done_tx, done_rx) = oneshot::channel::<anyhow::Result<Ended>>();
    tokio::io::AsyncWriteExt::write_all(&mut writer, b"abc")
        .await
        .unwrap();
    let Ok((first, _)) = first_chunk(&mut reader, done_rx).await else {
        panic!("expected the first bytes");
    };
    assert_eq!(&first[..], b"abc");
}

#[test]
fn content_type_by_extension_and_markup_as_text() {
    assert_eq!(content_type("Sintel.2010.4k.MKV"), "video/x-matroska");
    assert_eq!(content_type("clip.mp4"), "video/mp4");
    assert_eq!(
        content_type("weights.safetensors"),
        "application/octet-stream"
    );
    assert_eq!(content_type("image.PNG"), "image/png");
    assert_eq!(content_type("no-extension"), "application/octet-stream");
    for active in [
        "page.html",
        "page.htm",
        "page.xhtml",
        "logo.svg",
        "feed.xml",
        "feed.rss",
        "a.atom",
        "m.rdf",
        "m.mathml",
        "g.kml",
        "app.js",
        "app.mjs",
        "notes.txt",
        "style.css",
    ] {
        assert_eq!(
            content_type(active),
            "text/plain; charset=utf-8",
            "{active}"
        );
    }
}

#[test]
fn write_escaped_covers_markup_and_quotes() {
    let mut out = String::new();
    write_escaped(&mut out, r#"<a href="x">'&'</a>"#).unwrap();
    assert_eq!(out, "&lt;a href=&quot;x&quot;&gt;&#39;&amp;&#39;&lt;/a&gt;");
}

/// The listing's markup, pinned whole for one small bundle: the heading, the
/// row shape, and the empty size cell of an entry without a size.
#[test]
fn a_listing_renders_its_rows_and_an_empty_size_cell() {
    let hash = [0x11; 32];
    let manifest = BundleManifest::new(
        hash,
        vec![
            decdn_client::bundle::ManifestEntry::new("a.txt", [0xe0; 32], Some(3)),
            decdn_client::bundle::ManifestEntry::new("c.bin", [0xe1; 32], None),
        ],
    );
    let uri = DecdnUri::new(hash, UriTarget::Bundle, None);
    let a = DecdnUri::new(hash, UriTarget::BundleEntry("a.txt".to_owned()), None);
    let c = DecdnUri::new(hash, UriTarget::BundleEntry("c.bin".to_owned()), None);
    let mut page = String::new();
    write_listing(&mut page, &manifest, hash, None, Present::Bare, &uri).unwrap();
    assert_eq!(
        page,
        format!(
            "<h1>Bundle</h1><p><code>{uri}</code></p><table>\
             <tr><td><a rel=\"nofollow\" href=\"{a}\">a.txt</a></td><td>3 B</td></tr>\
             <tr><td><a rel=\"nofollow\" href=\"{c}\">c.bin</a></td><td></td></tr></table>"
        )
    );
}

/// A streamed link is the link the gateway gives elsewhere: on a site, `./`
/// and [`entry_link`]; otherwise the entry's `decdn:` URI, namespace and all.
#[test]
fn a_streamed_link_matches_the_entry_link() {
    let hash = [0x22; 32];
    for path in [
        "a.txt",
        "dir/a b.txt",
        "it's & \"that\".bin",
        "ünïcødé/文件 ?#.bin",
    ] {
        for namespace in [None, Some(9)] {
            let mut site = String::new();
            write_link(&mut site, hash, path, namespace, Present::Site).unwrap();
            assert_eq!(site, format!("./{}", entry_link(hash, path)), "{path}");
            let mut bare = String::new();
            write_link(&mut bare, hash, path, namespace, Present::Bare).unwrap();
            let uri = DecdnUri::new(hash, UriTarget::BundleEntry(path.to_owned()), namespace);
            assert_eq!(bare, uri.to_string(), "{path} ns={namespace:?}");
        }
    }
}

/// The entry blob of the public gateway's bundle.
const ENTRY: [u8; 32] = [0xe4; 32];

/// What one public gateway's pulls carried, in order.
struct Logs {
    /// The `--max-blob-mb` of each pull.
    caps: Log<u64>,
    /// The size cap of each pull.
    size_caps: Log<Option<u64>>,
    /// The byte window of each pull.
    ranges: Log<Option<(u64, u64)>>,
    /// The blob of each size proof.
    proofs: Log<[u8; 32]>,
    /// Where the gateway keeps its pointers, for as long as the test runs.
    pointers_dir: tempfile::TempDir,
}

/// The blob whose pull stops for funding on the public gateway.
const UNFUNDED: [u8; 32] = [0xe5; 32];

/// A blob of several response frames on the public gateway.
const BIG: [u8; 32] = [0xe6; 32];

/// A blob whose pull writes a few bytes and then ends at its cap.
const PARTIAL: [u8; 32] = [0xe7; 32];

/// A blob of [`HUGE_LEN`] bytes on the public gateway: past 2 MiB.
const HUGE: [u8; 32] = [0xf3; 32];

/// The length of [`HUGE`].
const HUGE_LEN: usize = (2 << 20) + 1;

/// A bundle with no `index.html`, whose one entry has a space in its name.
const NOINDEX: [u8; 32] = [0xe9; 32];

/// A blob whose pull never writes a byte, and never ends.
const HELD: [u8; 32] = [0xea; 32];

/// A blob whose size proof never ends.
const HELD_PROOF: [u8; 32] = [0xeb; 32];

/// The [`NOINDEX`] bundle's manifest.
fn noindex_manifest() -> Vec<u8> {
    serde_json::json!({"version": 1, "entries": [
        {"path": "a b.txt", "hash": format_hash(ENTRY), "size": 3},
    ]})
    .to_string()
    .into_bytes()
}

/// The length of [`BIG`].
const BIG_LEN: usize = 600 * 1024;

/// The empty entry of the public gateway's bundle.
const EMPTY: [u8; 32] = [0xe8; 32];

/// The public gateway's bundle manifest.
fn public_manifest() -> Vec<u8> {
    serde_json::json!({"version": 1, "entries": [
        {"path": "a.txt", "hash": format_hash(ENTRY), "size": 3},
        {"path": "index.html", "hash": format_hash(PAGE)},
        {"path": "empty.txt", "hash": format_hash(EMPTY), "size": 0},
        {"path": "big.bin", "hash": format_hash(BIG), "size": BIG_LEN},
    ]})
    .to_string()
    .into_bytes()
}

/// A gateway on [`Recording`] serving the public origin `https://decdn.test`,
/// with [`BLOB`] a bundle of `a.txt` (3 bytes) and `index.html`, the blob
/// [`OTHER`], and the caps its pulls record, plus the bundle's site host.
async fn public_gateway() -> (Arc<Gateway>, Logs, String) {
    public_gateway_sized(HashMap::new()).await
}

/// [`public_gateway`] whose earlier pulls verified the sizes in `found`.
async fn public_gateway_sized(found: HashMap<[u8; 32], u64>) -> (Arc<Gateway>, Logs, String) {
    public_gateway_proving(found, HashMap::new()).await
}

/// [`public_gateway_sized`] whose size proofs prove the sizes in `proves`.
async fn public_gateway_proving(
    found: HashMap<[u8; 32], u64>,
    proves: HashMap<[u8; 32], u64>,
) -> (Arc<Gateway>, Logs, String) {
    public_gateway_flagged(found, proves, flags(&[])).await
}

/// [`public_gateway_proving`] run with the fetch flags `common`, holding one
/// capability that pays.
async fn public_gateway_flagged(
    found: HashMap<[u8; 32], u64>,
    proves: HashMap<[u8; 32], u64>,
    common: cli::ClientFetchArgs,
) -> (Arc<Gateway>, Logs, String) {
    let (gateway, logs, host) = public_gateway_unpaid(found, proves, common).await;
    hold_capability(&gateway, 0);
    (gateway, logs, host)
}

/// [`public_gateway_flagged`] holding no capability.
async fn public_gateway_unpaid(
    found: HashMap<[u8; 32], u64>,
    proves: HashMap<[u8; 32], u64>,
    common: cli::ClientFetchArgs,
) -> (Arc<Gateway>, Logs, String) {
    public_gateway_serving(found, proves, common, None).await
}

/// [`public_gateway_unpaid`] whose bare host serves `namespace`
/// (`--namespace`).
async fn public_gateway_serving(
    found: HashMap<[u8; 32], u64>,
    proves: HashMap<[u8; 32], u64>,
    common: cli::ClientFetchArgs,
    namespace: Option<u64>,
) -> (Arc<Gateway>, Logs, String) {
    public_gateway_tuned(found, proves, common, |public| Public {
        namespace,
        ..public
    })
    .await
}

/// [`public_gateway`] whose cache misses need the proof of work of an easy
/// `challenge` gate.
async fn public_gateway_challenging() -> (Arc<Gateway>, Logs, String) {
    let (gateway, logs, host) =
        public_gateway_tuned(HashMap::new(), HashMap::new(), flags(&[]), |public| {
            Public {
                challenge_above_mb: 0,
                ..public
            }
        })
        .await;
    hold_capability(&gateway, 0);
    (gateway, logs, host)
}

/// [`public_gateway_unpaid`] whose DNS names a namespace for each
/// `(host, namespace)` of `names` ([`Names`]).
async fn public_gateway_naming(names: Arc<Names>) -> (Arc<Gateway>, Logs, String) {
    public_gateway_tuned(HashMap::new(), HashMap::new(), flags(&[]), |public| {
        Public {
            custom_hosts: custom_host::CustomHosts::new(names),
            ..public
        }
    })
    .await
}

/// [`public_gateway_unpaid`] with its [`Public`] changed by `tune`.
async fn public_gateway_tuned(
    found: HashMap<[u8; 32], u64>,
    proves: HashMap<[u8; 32], u64>,
    common: cli::ClientFetchArgs,
    tune: impl FnOnce(Public) -> Public,
) -> (Arc<Gateway>, Logs, String) {
    let replies = HashMap::from([
        (BLOB, Reply::Bytes(public_manifest())),
        (ENTRY, Reply::Bytes(b"abc".to_vec())),
        (PAGE, Reply::Bytes(b"<p>hi</p>".to_vec())),
        (OTHER, Reply::Bytes(b"other bytes".to_vec())),
        (UNFUNDED, Reply::Funding),
        (BIG, Reply::Bytes(vec![0x42; BIG_LEN])),
        (HUGE, Reply::Bytes(vec![0x42; HUGE_LEN])),
        (PARTIAL, Reply::BytesThenTooLarge(b"partial".to_vec())),
        (NOINDEX, Reply::Bytes(noindex_manifest())),
        (HELD, Reply::Hold),
        (HELD_PROOF, Reply::HoldProof),
    ]);
    public_gateway_answering(replies, found, proves, common, tune).await
}

/// A gateway on [`Recording`] serving the public origin `https://decdn.test`
/// and holding no capability, whose pulls answer with `replies`, with its
/// [`Public`] changed by `tune`, plus the site host of the bundle [`BLOB`].
async fn public_gateway_answering(
    replies: HashMap<[u8; 32], Reply>,
    found: HashMap<[u8; 32], u64>,
    proves: HashMap<[u8; 32], u64>,
    common: cli::ClientFetchArgs,
    tune: impl FnOnce(Public) -> Public,
) -> (Arc<Gateway>, Logs, String) {
    let logs = Logs {
        caps: Arc::default(),
        size_caps: Arc::default(),
        ranges: Arc::default(),
        proofs: Arc::default(),
        pointers_dir: tempfile::tempdir().unwrap(),
    };
    let backend = Recording {
        caps: Arc::clone(&logs.caps),
        size_caps: Arc::clone(&logs.size_caps),
        ranges: Arc::clone(&logs.ranges),
        proofs: Arc::clone(&logs.proofs),
        replies,
        sizes: std::sync::Mutex::new(found),
        proves,
    };
    let sites = SiteDomain::Public {
        origin: "https://decdn.test".parse().unwrap(),
    };
    let public = tune(public_with(logs.pointers_dir.path()));
    let gateway = test_gateway_in(backend, common, sites, Some(public), 1).await;
    let host = gateway.sites.site_host(&Site {
        hash: BLOB,
        namespace: None,
    });
    (gateway, logs, host)
}

/// `method path` with `Host: host` and `body`.
async fn send_body(
    gateway: &Arc<Gateway>,
    method: Method,
    host: &str,
    path: &str,
    body: &str,
) -> Answer {
    let req = Request::builder()
        .method(method)
        .uri(path)
        .header(header::HOST, host)
        .body(Full::new(Bytes::from(body.to_owned())))
        .unwrap();
    let response = Arc::clone(gateway).handle(req).await;
    let status = response.status();
    let headers = response.headers().clone();
    let body = response.into_body().collect().await.unwrap().to_bytes();
    Answer {
        status,
        headers,
        body: String::from_utf8(body.to_vec()).unwrap(),
    }
}

/// A pointer from namespace `namespace` to the bundle `root`, with no real
/// signature: stored straight into the gateway, past `PUT /_pointer`.
fn unsigned_pointer(namespace: u64, root: [u8; 32], seq: u64) -> SignedPointer {
    SignedPointer {
        namespace,
        root: alloy::primitives::B256::from(root),
        seq,
        signature: alloy::primitives::Bytes::from(vec![0u8; 65]),
    }
}

fn pointers(gateway: &Gateway) -> &Pointers {
    &gateway.public.as_ref().unwrap().pointers
}

/// Store `pointer` as signed by `signer`, past `PUT /_pointer`.
fn hold(gateway: &Gateway, pointer: SignedPointer, signer: Address) {
    pointers(gateway).set(pointer, signer).unwrap();
}

/// A signer the gateway stored a pointer from before draws on a lookup
/// budget of its own per namespace, still read on-chain, so a flood of
/// strangers on the shared budget does not keep a publisher from updating.
/// That budget is per namespace, so one publisher's updates cannot spend
/// another's either.
#[tokio::test]
async fn a_known_signer_has_its_own_lookup_budget_per_namespace() {
    let (gateway, _logs, _) = public_gateway().await;
    let domain = pointer_domain(gateway.chain.governance.chain_id, REGISTRY);
    let owner = PrivateKeySigner::random();
    let public = gateway.public.as_ref().unwrap();
    hold(&gateway, unsigned_pointer(7, BLOB, 1), owner.address());
    hold(&gateway, unsigned_pointer(8, BLOB, 1), owner.address());
    let put = |ns: u64, seq: u64| {
        let pointer = SignedPointer::sign(&owner, ns, OTHER, seq, &domain).unwrap();
        let body = serde_json::to_string(&pointer).unwrap();
        let gateway = Arc::clone(&gateway);
        async move { send_body(&gateway, Method::PUT, "decdn.test", "/_pointer", &body).await }
    };
    let (shared_spent, known_spent) = loop {
        let now = now_secs();
        while public.take_lookup(None, now).is_ok() {}
        let shared_spent = put(7, 2).await;
        let mut seq = 3;
        while public.take_lookup(Some((7, owner.address())), now).is_ok() {
            seq += 1;
        }
        let known_spent = put(7, seq).await;
        if now_secs() / 60 == now / 60 {
            break (shared_spent, known_spent);
        }
    };
    // The holder's update reached the chain past the spent shared budget.
    assert_eq!(
        shared_spent.status,
        StatusCode::BAD_GATEWAY,
        "{}",
        shared_spent.body
    );
    // Its own budget runs out too, per namespace.
    assert_eq!(
        known_spent.status,
        StatusCode::TOO_MANY_REQUESTS,
        "{}",
        known_spent.body
    );
    let other_namespace = put(8, 2).await;
    assert_eq!(
        other_namespace.status,
        StatusCode::BAD_GATEWAY,
        "{}",
        other_namespace.body
    );
}

/// The known-signer budget is per (namespace, signer): a former owner whose
/// key the gateway still holds a `seq` for spends only its own budget, so it
/// cannot keep the current owner's `PUT /_pointer` at 429 (#2851).
#[tokio::test]
async fn a_former_owner_cannot_spend_the_current_owners_lookup_budget() {
    let (gateway, _logs, _) = public_gateway().await;
    let domain = pointer_domain(gateway.chain.governance.chain_id, REGISTRY);
    let former = PrivateKeySigner::random();
    let current = PrivateKeySigner::random();
    let public = gateway.public.as_ref().unwrap();
    hold(&gateway, unsigned_pointer(7, BLOB, 1), former.address());
    hold(&gateway, unsigned_pointer(7, BLOB, 1), current.address());
    let put = |signer: &PrivateKeySigner, seq: u64| {
        let pointer = SignedPointer::sign(signer, 7, OTHER, seq, &domain).unwrap();
        let body = serde_json::to_string(&pointer).unwrap();
        let gateway = Arc::clone(&gateway);
        async move { send_body(&gateway, Method::PUT, "decdn.test", "/_pointer", &body).await }
    };
    let (former_spent, current_answer) = loop {
        let now = now_secs();
        while public.take_lookup(None, now).is_ok() {}
        while public.take_lookup(Some((7, former.address())), now).is_ok() {}
        let former_spent = put(&former, 2).await;
        let current_answer = put(&current, 2).await;
        if now_secs() / 60 == now / 60 {
            break (former_spent, current_answer);
        }
    };
    assert_eq!(
        former_spent.status,
        StatusCode::TOO_MANY_REQUESTS,
        "{}",
        former_spent.body
    );
    // The current owner's update reached the chain.
    assert_eq!(
        current_answer.status,
        StatusCode::BAD_GATEWAY,
        "{}",
        current_answer.body
    );
}

/// `PUT /_pointer` answers on the public bare host only: a loopback gateway
/// holds no pointers, and a site host has no API.
#[tokio::test]
async fn put_pointer_answers_on_the_public_bare_host_only() {
    let loopback = test_gateway().await;
    let answer = send_body(&loopback, Method::PUT, "127.0.0.1:8484", "/_pointer", "{}").await;
    assert_eq!(answer.status, StatusCode::NOT_FOUND);
    let (gateway, _logs, host) = public_gateway().await;
    let answer = send_body(&gateway, Method::PUT, &host, "/_pointer", "{}").await;
    assert_eq!(answer.status, StatusCode::NOT_FOUND);
    let answer = send_body(&gateway, Method::PUT, "7.decdn.test", "/_pointer", "{}").await;
    assert_eq!(answer.status, StatusCode::NOT_FOUND);
}

/// A body that is too large, not the record, or carries no signature is
/// refused before anything is read on-chain.
#[tokio::test]
async fn put_pointer_refuses_a_bad_body_before_the_chain() {
    let (gateway, _logs, _) = public_gateway().await;
    let big = "x".repeat(MAX_BODY_BYTES + 1);
    let answer = send_body(&gateway, Method::PUT, "decdn.test", "/_pointer", &big).await;
    assert_eq!(answer.status, StatusCode::PAYLOAD_TOO_LARGE);
    let answer = send_body(&gateway, Method::PUT, "decdn.test", "/_pointer", "{").await;
    assert_eq!(answer.status, StatusCode::UNPROCESSABLE_ENTITY);
    assert!(answer.body.contains("\"signature\""), "{}", answer.body);
    let short = serde_json::to_string(&SignedPointer {
        signature: alloy::primitives::Bytes::from(vec![0u8; 64]),
        ..unsigned_pointer(7, BLOB, 1)
    })
    .unwrap();
    let answer = send_body(&gateway, Method::PUT, "decdn.test", "/_pointer", &short).await;
    assert_eq!(answer.status, StatusCode::UNPROCESSABLE_ENTITY);
    assert!(answer.body.contains("signature"), "{}", answer.body);
}

/// A pointer from the signer whose pointer is held, at a `seq` not above
/// it, is refused with the held `seq` before the chain is read. One from
/// another signer is not a replay: it goes to the chain, where only the
/// current owner passes, so a namespace that changed hands is not held by
/// its former owner's `seq`.
#[tokio::test]
async fn put_pointer_refuses_a_stale_seq_from_the_same_signer_before_the_chain() {
    let (gateway, _logs, _) = public_gateway().await;
    let owner = PrivateKeySigner::random();
    let domain = pointer_domain(gateway.chain.governance.chain_id, REGISTRY);
    hold(&gateway, unsigned_pointer(7, BLOB, 5), owner.address());
    for seq in [5, 4] {
        let pointer = SignedPointer::sign(&owner, 7, OTHER, seq, &domain).unwrap();
        let body = serde_json::to_string(&pointer).unwrap();
        let answer = send_body(&gateway, Method::PUT, "decdn.test", "/_pointer", &body).await;
        assert_eq!(answer.status, StatusCode::CONFLICT, "seq {seq}");
        let json: serde_json::Value = serde_json::from_str(&answer.body).unwrap();
        assert_eq!(json["seq"], 5);
    }
    let stranger = PrivateKeySigner::random();
    let pointer = SignedPointer::sign(&stranger, 7, OTHER, 1, &domain).unwrap();
    let body = serde_json::to_string(&pointer).unwrap();
    let answer = send_body(&gateway, Method::PUT, "decdn.test", "/_pointer", &body).await;
    assert_eq!(answer.status, StatusCode::BAD_GATEWAY, "{}", answer.body);
    assert_eq!(pointers(&gateway).root(7), Some(BLOB));
}

/// Each on-chain owner lookup a `PUT /_pointer` costs comes out of a budget
/// per minute, so an anonymous flood of well-formed pointers cannot turn the
/// gateway into an RPC amplifier: past it the answer is 429 with
/// `Retry-After`, and nothing is read.
#[tokio::test]
async fn put_pointer_owner_lookups_are_budgeted() {
    let (gateway, _logs, _) = public_gateway().await;
    let domain = pointer_domain(gateway.chain.governance.chain_id, REGISTRY);
    let signer = PrivateKeySigner::random();
    let public = gateway.public.as_ref().unwrap();
    // One lookup reaches the chain; the rest of the minute's budget is
    // spent directly, so the test does not straddle a minute boundary.
    let pointer = SignedPointer::sign(&signer, 1, BLOB, 1, &domain).unwrap();
    let body = serde_json::to_string(&pointer).unwrap();
    let answer = send_body(&gateway, Method::PUT, "decdn.test", "/_pointer", &body).await;
    assert_eq!(answer.status, StatusCode::BAD_GATEWAY, "{}", answer.body);
    let answer = loop {
        let now = now_secs();
        while public.take_lookup(None, now).is_ok() {}
        let pointer = SignedPointer::sign(&signer, 1_000, BLOB, 1, &domain).unwrap();
        let body = serde_json::to_string(&pointer).unwrap();
        let answer = send_body(&gateway, Method::PUT, "decdn.test", "/_pointer", &body).await;
        // The minute turned under the request: the budget is fresh again.
        if now_secs() / 60 == now / 60 {
            break answer;
        }
    };
    assert_eq!(
        answer.status,
        StatusCode::TOO_MANY_REQUESTS,
        "{}",
        answer.body
    );
    assert!(answer.header(header::RETRY_AFTER).is_some());
    // A replay still costs nothing and is still a replay.
    hold(&gateway, unsigned_pointer(7, BLOB, 5), signer.address());
    let replay = SignedPointer::sign(&signer, 7, OTHER, 5, &domain).unwrap();
    let body = serde_json::to_string(&replay).unwrap();
    let answer = send_body(&gateway, Method::PUT, "decdn.test", "/_pointer", &body).await;
    assert_eq!(answer.status, StatusCode::CONFLICT);
}

/// A well-formed pointer with a fresh `seq` is checked against the
/// namespace's owner on-chain: with no chain to ask, the answer is 502 and
/// nothing is stored.
#[tokio::test]
async fn put_pointer_with_a_valid_signature_asks_the_chain() {
    let (gateway, _logs, _) = public_gateway().await;
    let owner = PrivateKeySigner::random();
    let domain = pointer_domain(gateway.chain.governance.chain_id, REGISTRY);
    let pointer = SignedPointer::sign(&owner, 7, BLOB, 1, &domain).unwrap();
    let body = serde_json::to_string(&pointer).unwrap();
    // On the bare host, and on the gateway's own listen address.
    for host in ["decdn.test", "127.0.0.1:8484"] {
        let answer = send_body(&gateway, Method::PUT, host, "/_pointer", &body).await;
        assert_eq!(
            answer.status,
            StatusCode::BAD_GATEWAY,
            "{host}: {}",
            answer.body
        );
    }
    assert_eq!(pointers(&gateway).root(7), None);
}

/// A public site serves its entries to anyone: with no browser headers,
/// the capability the gateway holds pays.
#[tokio::test]
async fn a_public_site_serves_to_anyone() {
    let (gateway, _logs, host) = public_gateway().await;
    let answer = request(&gateway, &host, "/a.txt", &[]).await;
    assert_eq!(
        (answer.status, answer.body.as_str()),
        (StatusCode::OK, "abc")
    );
    let page = request(&gateway, &host, "/", &[]).await;
    assert_eq!(page.status, StatusCode::OK);
    assert!(page.body.contains("<p>hi</p>"), "{}", page.body);
    assert_eq!(
        page.header(header::CONTENT_TYPE),
        Some("text/html; charset=utf-8")
    );
    assert_eq!(page.header(header::CONTENT_SECURITY_POLICY), None);
}

/// The deny tags a notice list carries for `hashes`.
fn listing(hashes: &[[u8; 32]]) -> std::collections::HashSet<[u8; 32]> {
    hashes.iter().map(decdn_protocol::deny_tag).collect()
}

/// A listed blob answers 451 before any pull or size lookup.
#[tokio::test]
async fn a_listed_blob_is_unavailable_for_legal_reasons() {
    let (gateway, caps, proofs) = recording_gateway_proving(
        HashMap::from([(BLOB, Reply::Bytes(b"raw".to_vec()))]),
        HashMap::new(),
        &[],
        1,
    )
    .await;
    gateway.listed.set(listing(&[BLOB]));
    let (status, body) = get(&gateway, &format!("/{}", alloy::hex::encode(BLOB))).await;
    assert_eq!(
        (status, body.as_str()),
        (
            StatusCode::UNAVAILABLE_FOR_LEGAL_REASONS,
            "a regional notice list names this blob\n"
        )
    );
    assert!(caps.lock().unwrap().is_empty(), "no pull");
    assert!(proofs.lock().unwrap().is_empty(), "no size lookup");
}

/// A listed entry of a site answers 451, the rest of the site is served, and
/// a listed manifest takes the whole site.
#[tokio::test]
async fn a_listed_entry_or_manifest_is_unavailable_for_legal_reasons() {
    let (gateway, _logs, host) = public_gateway().await;
    gateway.listed.set(listing(&[ENTRY]));
    let entry = request(&gateway, &host, "/a.txt", &[]).await;
    assert_eq!(entry.status, StatusCode::UNAVAILABLE_FOR_LEGAL_REASONS);
    let page = request(&gateway, &host, "/", &[]).await;
    assert_eq!(page.status, StatusCode::OK);

    gateway.listed.set(listing(&[BLOB]));
    let page = request(&gateway, &host, "/", &[]).await;
    assert_eq!(page.status, StatusCode::UNAVAILABLE_FOR_LEGAL_REASONS);
    // A tag that leaves the list lifts the refusal.
    gateway.listed.set(listing(&[]));
    let entry = request(&gateway, &host, "/a.txt", &[]).await;
    assert_eq!((entry.status, entry.body.as_str()), (StatusCode::OK, "abc"));
}

/// A listed entry the cache holds whole answers 451, not a cache hit.
#[tokio::test]
async fn a_listed_entry_the_cache_holds_is_not_served() {
    let (gateway, _logs, host) = public_gateway().await;
    let first = request(&gateway, &host, "/a.txt", &[]).await;
    assert_eq!(first.status, StatusCode::OK);
    gateway.listed.set(listing(&[ENTRY]));
    let again = request(&gateway, &host, "/a.txt", &[]).await;
    assert_eq!(again.status, StatusCode::UNAVAILABLE_FOR_LEGAL_REASONS);
}

/// [`ListFlags`] of a loopback gateway in `region`, with no address flag.
const fn loopback_in(region: Option<&str>) -> ListFlags<'_> {
    ListFlags {
        region,
        content_blacklist: None,
        public: false,
    }
}

/// A gateway follows its own region and `[content] regions`, each once, from
/// the configured `ContentBlacklist`. A loopback gateway with no region
/// follows none; a public one refuses to start.
#[test]
fn a_gateway_follows_its_region_and_the_configured_ones() {
    let chain = ChainConfig::new(
        decdn_client::session::GovernanceChain {
            rpc_url: "http://127.0.0.1:1".to_owned(),
            chain_id: 421_614,
            operator_registry: Address::repeat_byte(2),
            origin_assignment: None,
        },
        vec![decdn_client::session::PaymentPoolChain {
            rpc_url: "http://127.0.0.1:1".to_owned(),
            deployment: TEST_POOL,
        }],
    )
    .unwrap();
    let file: FileConfig = toml::from_str(
        "[blockchain]\ncontent_blacklist_address = \"0x00000000000000000000000000000000000000cc\"\n\
         content_blacklist_poll_interval_sec = 60\n[content]\nregions = [\"fr\", \"DE\"]\n",
    )
    .unwrap();
    let follow = follow_lists(loopback_in(Some("DE")), &file, &chain)
        .unwrap()
        .unwrap();
    let codes: Vec<String> = follow.regions.iter().map(ToString::to_string).collect();
    assert_eq!(codes, ["DE", "FR"]);
    assert_eq!(follow.content_blacklist, Address::with_last_byte(0xcc));
    assert_eq!(follow.poll, Duration::from_secs(60));
    assert_eq!(follow.rpc_url, "http://127.0.0.1:1");

    // The flag wins over the config file.
    let flagged = ListFlags {
        content_blacklist: Some("0x00000000000000000000000000000000000000dd"),
        ..loopback_in(Some("DE"))
    };
    let follow = follow_lists(flagged, &file, &chain).unwrap().unwrap();
    assert_eq!(follow.content_blacklist, Address::with_last_byte(0xdd));

    assert!(
        follow_lists(loopback_in(None), &FileConfig::default(), &chain)
            .unwrap()
            .is_none()
    );
    let public = ListFlags {
        public: true,
        ..loopback_in(None)
    };
    let refused = follow_lists(public, &FileConfig::default(), &chain).unwrap_err();
    assert!(
        format!("{refused:#}").contains("set --region"),
        "{refused:#}"
    );
    let bad: FileConfig = toml::from_str("[content]\nregions = [\"XX1\"]\n").unwrap();
    assert!(follow_lists(loopback_in(None), &bad, &chain).is_err());
    let slow: FileConfig = toml::from_str(
        "[blockchain]\ncontent_blacklist_address = \"0x00000000000000000000000000000000000000cc\"\n\
         content_blacklist_poll_interval_sec = 301\n",
    )
    .unwrap();
    assert!(follow_lists(loopback_in(Some("DE")), &slow, &chain).is_err());
}

/// A public gateway answers its capability API on its bare host, to any
/// origin, and on no site host.
#[tokio::test]
async fn the_public_gateway_api_answers_on_the_bare_host_only() {
    let (gateway, logs, host) = public_gateway().await;
    for (method, path, bare) in [
        (Method::GET, "/_delegate", StatusCode::OK),
        (
            Method::PUT,
            "/_capability",
            StatusCode::UNPROCESSABLE_ENTITY,
        ),
        (Method::GET, "/_capability", StatusCode::OK),
        (Method::OPTIONS, "/_delegate", StatusCode::NO_CONTENT),
        (Method::OPTIONS, "/_capability", StatusCode::NO_CONTENT),
    ] {
        let answer = send(&gateway, method.clone(), "decdn.test", path, &[]).await;
        assert_eq!(answer.status, bare, "{method} {path} on the bare host");
        assert!(readable_anywhere(&answer), "{method} {path}");
        let answer = send(&gateway, method.clone(), &host, path, &[]).await;
        assert_eq!(
            answer.status,
            StatusCode::NOT_FOUND,
            "{method} {path} on {host}"
        );
    }
    let landing = request(&gateway, "decdn.test", "/", &[]).await;
    assert_eq!(landing.status, StatusCode::OK);
    assert!(logs.caps.lock().unwrap().is_empty(), "nothing was pulled");
}

/// A public gateway pays with the capabilities it holds alone: with none it
/// answers 503, and with one it serves. A funding stop that the chain does
/// not confirm (no chain answers here) fails that request with 503 and keeps
/// the capability: a node's word alone drops none.
#[tokio::test]
async fn a_public_gateway_pays_with_capabilities() {
    let (gateway, _logs, _) =
        public_gateway_unpaid(HashMap::new(), HashMap::new(), flags(&[])).await;
    let other = format!("/{}", alloy::hex::encode(OTHER));
    let refused = request(&gateway, "decdn.test", &other, &[]).await;
    assert_eq!(
        refused.status,
        StatusCode::SERVICE_UNAVAILABLE,
        "{}",
        refused.body
    );
    assert!(refused.body.contains("cannot pay"), "{}", refused.body);
    assert_eq!(refused.header(header::RETRY_AFTER), Some("60"));

    hold_capability(&gateway, 1);
    let served = request(&gateway, "decdn.test", &other, &[]).await;
    assert_eq!(served.status, StatusCode::OK, "{}", served.body);
    assert_eq!(served.body, "other bytes");

    let unfunded = format!("/{}", alloy::hex::encode(UNFUNDED));
    let stopped = request(&gateway, "decdn.test", &unfunded, &[]).await;
    assert_eq!(
        stopped.status,
        StatusCode::SERVICE_UNAVAILABLE,
        "{}",
        stopped.body
    );
    assert_eq!(gateway.capabilities().len(), 1, "the capability stays");
    let after = request(&gateway, "decdn.test", &other, &[]).await;
    assert_eq!(after.status, StatusCode::OK, "{}", after.body);
}

/// On the public bare host a bundle or an entry redirects to its site over
/// the public scheme, and a blob streams.
#[tokio::test]
async fn the_public_bare_host_redirects_bundles_and_streams_blobs() {
    let (gateway, _logs, host) = public_gateway().await;
    let blob = alloy::hex::encode(BLOB);
    let bundle = request(&gateway, "decdn.test", &format!("/{blob}/"), &[]).await;
    assert_eq!(bundle.status, StatusCode::FOUND);
    assert_eq!(
        bundle.header(header::LOCATION),
        Some(format!("https://{host}/").as_str())
    );
    let entry = request(&gateway, "decdn.test", &format!("/{blob}/a.txt"), &[]).await;
    assert_eq!(
        entry.header(header::LOCATION),
        Some(format!("https://{host}/a.txt").as_str())
    );
    let other = alloy::hex::encode(OTHER);
    let raw = request(&gateway, "decdn.test", &format!("/{other}"), &[]).await;
    assert_eq!(
        (raw.status, raw.body.as_str()),
        (StatusCode::OK, "other bytes")
    );
    assert_eq!(raw.header(header::CONTENT_SECURITY_POLICY), Some("sandbox"));
}

/// A public gateway answers `HEAD` from the bundle manifest: the entry's
/// length and hash, with no pull of the entry itself. A raw blob's `HEAD`
/// pays only for its size proof, and has no length when the proof proves
/// nothing.
#[tokio::test]
async fn a_public_head_is_answered_from_the_manifest() {
    let (gateway, logs, host) = public_gateway().await;
    let head = send(&gateway, Method::HEAD, &host, "/a.txt", &[]).await;
    assert_eq!(head.status, StatusCode::OK);
    assert_eq!(head.header(header::CONTENT_LENGTH), Some("3"));
    assert_eq!(
        head.header(header::ETAG),
        Some(format!("\"{}\"", alloy::hex::encode(ENTRY)).as_str())
    );
    assert_eq!(
        head.header(header::CONTENT_TYPE),
        Some("text/plain; charset=utf-8")
    );
    assert_eq!(head.header(header::ACCEPT_RANGES), Some("bytes"));
    assert!(head.body.is_empty());
    assert_eq!(
        *logs.caps.lock().unwrap(),
        [MAX_MANIFEST_MB],
        "only the manifest is pulled"
    );

    let page = send(&gateway, Method::HEAD, &host, "/", &[]).await;
    assert_eq!(page.status, StatusCode::OK);
    assert_eq!(
        page.header(header::CONTENT_TYPE),
        Some("text/html; charset=utf-8")
    );
    assert_eq!(
        page.header(header::CONTENT_LENGTH),
        None,
        "no size, and HTML is rewritten"
    );

    let other = alloy::hex::encode(OTHER);
    let raw = send(
        &gateway,
        Method::HEAD,
        "decdn.test",
        &format!("/{other}"),
        &[],
    )
    .await;
    assert_eq!(raw.status, StatusCode::OK);
    assert_eq!(
        raw.header(header::CONTENT_LENGTH),
        None,
        "a size no proof proved gives no length"
    );
    assert_eq!(raw.header(header::CONTENT_SECURITY_POLICY), Some("sandbox"));
    assert_eq!(*logs.proofs.lock().unwrap(), [OTHER]);
    assert_eq!(
        logs.caps.lock().unwrap().len(),
        1,
        "a raw blob's HEAD pulls nothing but its size proof"
    );

    let missing = send(&gateway, Method::HEAD, &host, "/nope.txt", &[]).await;
    assert_eq!(missing.status, StatusCode::NOT_FOUND);
}

/// A public gateway answers its domain, its sites and its own listen
/// address, and refuses every other `Host`.
#[tokio::test]
async fn a_public_gateway_refuses_unknown_hosts() {
    let (gateway, _logs, _) = public_gateway().await;
    for host in [
        "evil.test",
        "decdn.test.evil.test",
        "localhost:9999",
        "decdn.test:443",
    ] {
        let answer = request(&gateway, host, "/", &[]).await;
        assert_eq!(answer.status, StatusCode::FORBIDDEN, "{host}");
    }
    // Its own loopback names still reach the bare host, for a health check.
    for host in ["127.0.0.1:8484", "localhost:8484"] {
        let health = request(&gateway, host, "/", &[]).await;
        assert_eq!(health.status, StatusCode::OK, "{host}");
    }
}

/// A namespace host with no pointer on this gateway is not found.
#[tokio::test]
async fn a_public_namespace_without_a_pointer_is_not_found() {
    let (gateway, _logs, _) = public_gateway().await;
    let answer = request(&gateway, "7.decdn.test", "/a.txt", &[]).await;
    assert_eq!(answer.status, StatusCode::NOT_FOUND);
    assert!(answer.body.contains("namespace 7"), "{}", answer.body);
}

/// When the capability the gateway holds cannot pay, the client did nothing
/// wrong: 503 with the URI and a retry hint, never 402.
#[tokio::test]
async fn a_capability_that_cannot_pay_answers_503() {
    let (gateway, _logs, _) = public_gateway().await;
    let unfunded = alloy::hex::encode(UNFUNDED);
    let answer = request(&gateway, "decdn.test", &format!("/{unfunded}"), &[]).await;
    assert_eq!(answer.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(answer.header(header::RETRY_AFTER), Some("60"));
    assert_eq!(
        answer.header(header::LINK),
        Some(format!("<decdn:{unfunded}>; rel=\"alternate\"").as_str())
    );
    let body: serde_json::Value = serde_json::from_str(&answer.body).unwrap();
    assert_eq!(body["uri"], format!("decdn:{unfunded}"));
}

/// A manifest pull no capability can pay for says nothing of the blob, so the
/// next request pulls again: with the first capability, which no chain read
/// confirms as spent here, then with the fresh one.
#[tokio::test]
async fn a_manifest_pull_stopped_for_funding_is_not_remembered() {
    let (gateway, logs, _) = public_gateway().await;
    let host = gateway.sites.site_host(&Site {
        hash: UNFUNDED,
        namespace: None,
    });
    for round in 0..2 {
        if round > 0 {
            hold_capability(&gateway, round);
        }
        let answer = request(&gateway, &host, "/", &[]).await;
        assert_eq!(
            answer.status,
            StatusCode::SERVICE_UNAVAILABLE,
            "{}",
            answer.body
        );
    }
    assert_eq!(*logs.caps.lock().unwrap(), [MAX_MANIFEST_MB; 3]);
}

/// An entry's pull is capped at the size its manifest declares, so a
/// manifest that understates an entry cannot make the gateway pay for the
/// rest; a manifest pull and a raw blob, whose sizes nothing declares, run
/// under the gateway's cap alone.
#[tokio::test]
async fn an_entry_pull_is_capped_at_its_declared_size() {
    let (gateway, logs, host) = public_gateway().await;
    let before = logs.size_caps.lock().unwrap().len();
    let answer = request(&gateway, &host, "/a.txt", &[]).await;
    assert_eq!(
        (answer.status, answer.body.as_str()),
        (StatusCode::OK, "abc")
    );
    let other = alloy::hex::encode(OTHER);
    let raw = request(&gateway, "decdn.test", &format!("/{other}"), &[]).await;
    assert_eq!(raw.status, StatusCode::OK);
    let caps = logs.size_caps.lock().unwrap();
    assert_eq!(
        &caps[before..],
        [None, Some(3), None],
        "the manifest, then the entry at its size, then the raw blob"
    );
}

/// An entry the manifest declares empty is answered empty, with no pull: a
/// declared size of zero buys no uncapped pull, and nothing to deliver.
#[tokio::test]
async fn an_empty_entry_is_served_without_a_pull() {
    let (gateway, logs, host) = public_gateway().await;
    let answer = request(&gateway, &host, "/empty.txt", &[]).await;
    assert_eq!((answer.status, answer.body.as_str()), (StatusCode::OK, ""));
    assert_eq!(answer.header(header::CONTENT_LENGTH), Some("0"));
    assert_eq!(
        answer.header(header::CONTENT_TYPE),
        Some("text/plain; charset=utf-8")
    );
    let head = send(&gateway, Method::HEAD, &host, "/empty.txt", &[]).await;
    assert_eq!(head.status, StatusCode::OK);
    assert_eq!(head.header(header::CONTENT_LENGTH), Some("0"));
    assert_eq!(
        *logs.caps.lock().unwrap(),
        [MAX_MANIFEST_MB],
        "only the manifest was pulled"
    );
}

/// On a public site, a `/_decdn/` request with no `Sec-Fetch-*` headers comes
/// from outside a browser, or from one that sends none, and is taken as a
/// navigation: another bundle's pages never run on this origin, and a blob
/// is a download. The site's own subresource requests are served as before.
#[tokio::test]
async fn a_headerless_request_for_another_bundle_is_a_navigation() {
    let (gateway, _logs, host) = public_gateway().await;
    let blob = alloy::hex::encode(BLOB);
    let page = request(&gateway, &host, &format!("/_decdn/{blob}/a.txt"), &[]).await;
    assert_eq!(page.status, StatusCode::FOUND);
    assert_eq!(
        page.header(header::LOCATION),
        Some(format!("https://{host}/a.txt").as_str())
    );
    let other = alloy::hex::encode(OTHER);
    let download = request(&gateway, &host, &format!("/_decdn/{other}"), &[]).await;
    assert_eq!(download.status, StatusCode::OK);
    assert!(
        download
            .header(header::CONTENT_DISPOSITION)
            .unwrap()
            .starts_with("attachment")
    );
    let sub = request(
        &gateway,
        &host,
        &format!("/_decdn/{blob}/a.txt"),
        SAME_ORIGIN,
    )
    .await;
    assert_eq!((sub.status, sub.body.as_str()), (StatusCode::OK, "abc"));
}

/// `HEAD` resolves a path as `GET` does: percent-encoded names decode, and
/// the root of a bundle without an `index.html` is its listing, a page with
/// no fixed length.
#[tokio::test]
async fn a_public_head_decodes_its_path_and_knows_a_bundle_without_an_index() {
    let (gateway, _logs, _) = public_gateway().await;
    let host = gateway.sites.site_host(&Site {
        hash: NOINDEX,
        namespace: None,
    });
    let entry = send(&gateway, Method::HEAD, &host, "/a%20b.txt", &[]).await;
    assert_eq!(entry.status, StatusCode::OK);
    assert_eq!(entry.header(header::CONTENT_LENGTH), Some("3"));
    let root = send(&gateway, Method::HEAD, &host, "/", &[]).await;
    assert_eq!(root.status, StatusCode::OK);
    assert_eq!(
        root.header(header::CONTENT_TYPE),
        Some("text/html; charset=utf-8")
    );
    assert_eq!(root.header(header::CONTENT_LENGTH), None);
}

/// `Range` → the byte window of a `size`-byte entry: one satisfiable range
/// is served, an unsatisfiable one is refused, and anything else (several
/// ranges, another unit, a malformed or inverted range) is ignored.
#[test]
fn a_range_header_names_one_window_or_none() {
    let window = |header: &str, size: u64| byte_window(header, size);
    assert_eq!(window("bytes=0-99", 1000), Ok(Some((0, 100))));
    assert_eq!(window("bytes=100-", 1000), Ok(Some((100, 900))));
    assert_eq!(window("bytes=-100", 1000), Ok(Some((900, 100))));
    assert_eq!(window("bytes=-5000", 1000), Ok(Some((0, 1000))));
    assert_eq!(window("bytes=0-1999", 1000), Ok(Some((0, 1000))));
    assert_eq!(window("bytes=999-999", 1000), Ok(Some((999, 1))));
    assert_eq!(window(" bytes = 0 - 9 ", 1000), Ok(Some((0, 10))));
    for unsatisfiable in ["bytes=1000-", "bytes=1000-2000", "bytes=-0"] {
        assert_eq!(window(unsatisfiable, 1000), Err(()), "{unsatisfiable}");
    }
    for ignored in [
        "bytes=5-2",
        "bytes=0-0,2-2",
        "bits=0-1",
        "bytes=",
        "bytes=a-b",
        "0-1",
    ] {
        assert_eq!(window(ignored, 1000), Ok(None), "{ignored}");
    }
}

/// A range on a sized entry is served as 206 over exactly that window: the
/// pull carries the window, the response its length and position, and the
/// entry's size still caps the pull.
#[tokio::test]
async fn a_range_on_an_entry_answers_206_with_the_window() {
    let (gateway, logs, host) = public_gateway().await;
    let before = logs.ranges.lock().unwrap().len();
    let answer = request(&gateway, &host, "/a.txt", &[("range", "bytes=1-2")]).await;
    assert_eq!(answer.status, StatusCode::PARTIAL_CONTENT);
    assert_eq!(answer.header(header::CONTENT_RANGE), Some("bytes 1-2/3"));
    assert_eq!(answer.header(header::CONTENT_LENGTH), Some("2"));
    assert_eq!(answer.header(header::ACCEPT_RANGES), Some("bytes"));
    let ranges = logs.ranges.lock().unwrap();
    assert_eq!(
        &ranges[before..],
        [None, Some((1, 2))],
        "the manifest, then the window"
    );
    let caps = logs.size_caps.lock().unwrap();
    assert_eq!(
        caps.last().copied().flatten(),
        Some(3),
        "the entry's size still caps the pull"
    );
}

/// A range past the end is refused with the entry's size and no pull.
#[tokio::test]
async fn an_unsatisfiable_range_answers_416() {
    let (gateway, logs, host) = public_gateway().await;
    let answer = request(&gateway, &host, "/a.txt", &[("range", "bytes=3-")]).await;
    assert_eq!(answer.status, StatusCode::RANGE_NOT_SATISFIABLE);
    assert_eq!(answer.header(header::CONTENT_RANGE), Some("bytes */3"));
    assert_eq!(
        *logs.caps.lock().unwrap(),
        [MAX_MANIFEST_MB],
        "only the manifest was pulled"
    );
}

/// A range the gateway cannot honour is ignored, as HTTP allows: a malformed
/// or multi-part range, a response that is rewritten (its length changes),
/// and a blob whose size no proof proved all get the whole body as 200.
#[tokio::test]
async fn a_range_is_ignored_where_it_cannot_be_served() {
    let (gateway, logs, host) = public_gateway().await;
    let before = logs.ranges.lock().unwrap().len();
    for bad in ["bytes=x", "bytes=0-0,2-2"] {
        let answer = request(&gateway, &host, "/a.txt", &[("range", bad)]).await;
        assert_eq!(
            (answer.status, answer.body.as_str()),
            (StatusCode::OK, "abc"),
            "{bad}"
        );
    }
    let page = request(&gateway, &host, "/", &[("range", "bytes=0-1")]).await;
    assert_eq!(
        page.status,
        StatusCode::OK,
        "a rewritten page has no fixed length"
    );
    assert_eq!(page.header(header::ACCEPT_RANGES), None);
    let other = alloy::hex::encode(OTHER);
    let raw = request(
        &gateway,
        "decdn.test",
        &format!("/{other}"),
        &[("range", "bytes=0-1")],
    )
    .await;
    assert_eq!(
        (raw.status, raw.body.as_str()),
        (StatusCode::OK, "other bytes")
    );
    assert_eq!(raw.header(header::ACCEPT_RANGES), None);
    let ranges = logs.ranges.lock().unwrap();
    assert!(
        ranges[before..].iter().all(Option::is_none),
        "{:?}",
        &ranges[before..]
    );
}

/// A sized entry advertises ranges on `GET` and `HEAD`; a response without a
/// fixed length does not, so a resuming client never sends a range the
/// gateway would answer whole.
#[tokio::test]
async fn accept_ranges_is_advertised_for_a_sized_entry_only() {
    let (gateway, _logs, host) = public_gateway().await;
    let whole = request(&gateway, &host, "/a.txt", &[]).await;
    assert_eq!(whole.header(header::ACCEPT_RANGES), Some("bytes"));
    let head = send(&gateway, Method::HEAD, &host, "/a.txt", &[]).await;
    assert_eq!(head.header(header::ACCEPT_RANGES), Some("bytes"));
    let page = send(&gateway, Method::HEAD, &host, "/", &[]).await;
    assert_eq!(page.header(header::ACCEPT_RANGES), None);
}

/// [`public_gateway_sized`] whose earlier pulls verified [`OTHER`] and
/// [`BIG`] at their lengths.
async fn sized_gateway() -> (Arc<Gateway>, Logs, String) {
    let sizes = HashMap::from([(OTHER, 11), (BIG, u64::try_from(BIG_LEN).unwrap())]);
    public_gateway_sized(sizes).await
}

/// A raw blob whose size a pull verified answers with its length, on `HEAD`
/// with no pull and on `GET` with the pull capped at that size.
#[tokio::test]
async fn a_raw_blob_of_known_size_answers_with_its_length() {
    let (gateway, logs, _) = sized_gateway().await;
    let other = alloy::hex::encode(OTHER);
    let head = send(
        &gateway,
        Method::HEAD,
        "decdn.test",
        &format!("/{other}"),
        &[],
    )
    .await;
    assert_eq!(head.status, StatusCode::OK);
    assert_eq!(head.header(header::CONTENT_LENGTH), Some("11"));
    assert_eq!(head.header(header::ACCEPT_RANGES), Some("bytes"));
    assert_eq!(
        head.header(header::ETAG),
        Some(format!("\"{other}\"").as_str())
    );
    assert!(logs.caps.lock().unwrap().is_empty(), "HEAD pulls nothing");

    let whole = request(&gateway, "decdn.test", &format!("/{other}"), &[]).await;
    assert_eq!(
        (whole.status, whole.body.as_str()),
        (StatusCode::OK, "other bytes")
    );
    assert_eq!(whole.header(header::CONTENT_LENGTH), Some("11"));
    assert_eq!(whole.header(header::ACCEPT_RANGES), Some("bytes"));
    assert_eq!(*logs.size_caps.lock().unwrap(), [Some(11)]);
    assert!(
        logs.proofs.lock().unwrap().is_empty(),
        "a verified size needs no proof"
    );
}

/// A raw blob whose proven size passes `--max-blob-mb` answers 413 before
/// any pull.
#[tokio::test]
async fn a_raw_blob_past_the_blob_cap_answers_413_with_no_pull() {
    let (gateway, logs, _) = public_gateway_flagged(
        HashMap::from([(OTHER, 3 << 20)]),
        HashMap::new(),
        flags(&["--max-blob-mb", "2"]),
    )
    .await;
    let path = format!("/{}", alloy::hex::encode(OTHER));
    let answer = request(&gateway, "decdn.test", &path, &[]).await;
    assert_eq!(answer.status, StatusCode::PAYLOAD_TOO_LARGE);
    assert!(logs.caps.lock().unwrap().is_empty(), "no pull runs");
    // A `Range` inside the cap pulls only its span, so it is served.
    let window = request(&gateway, "decdn.test", &path, &[("range", "bytes=0-3")]).await;
    assert_ne!(window.status, StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(*logs.ranges.lock().unwrap(), [Some((0, 4))]);
}

/// A bundle entry whose declared size passes `--max-blob-mb` answers 413 as a
/// raw blob does: the manifest pulls, the entry does not.
#[tokio::test]
async fn an_entry_past_the_blob_cap_answers_413_with_no_entry_pull() {
    let manifest = serde_json::json!({"version": 1, "entries": [
        {"path": "huge.bin", "hash": format_hash(ENTRY), "size": 3 << 20},
    ]})
    .to_string()
    .into_bytes();
    let (gateway, caps) = recording_gateway(Reply::Bytes(manifest), &["--max-blob-mb", "2"]).await;
    let (status, body) = get(&gateway, &format!("/{}/huge.bin", alloy::hex::encode(BLOB))).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE, "{body}");
    assert_eq!(caps.lock().unwrap().len(), 1, "only the manifest pulls");
}

/// A raw blob of verified size takes one `Range`, as a sized entry does: 206
/// over the window, and 416 with the size for a window past the end, with
/// no pull.
#[tokio::test]
async fn a_range_on_a_raw_blob_of_known_size_answers_206() {
    let (gateway, logs, _) = sized_gateway().await;
    let other = alloy::hex::encode(OTHER);
    let window = request(
        &gateway,
        "decdn.test",
        &format!("/{other}"),
        &[("range", "bytes=6-9")],
    )
    .await;
    assert_eq!(
        (window.status, window.body.as_str()),
        (StatusCode::PARTIAL_CONTENT, "byte")
    );
    assert_eq!(window.header(header::CONTENT_RANGE), Some("bytes 6-9/11"));
    assert_eq!(window.header(header::CONTENT_LENGTH), Some("4"));
    assert_eq!(*logs.ranges.lock().unwrap(), [Some((6, 4))]);

    let past = request(
        &gateway,
        "decdn.test",
        &format!("/{other}"),
        &[("range", "bytes=11-")],
    )
    .await;
    assert_eq!(past.status, StatusCode::RANGE_NOT_SATISFIABLE);
    assert_eq!(past.header(header::CONTENT_RANGE), Some("bytes */11"));
    assert_eq!(logs.ranges.lock().unwrap().len(), 1, "a 416 pulls nothing");
}

/// `HEAD` under a site's `/_decdn/` answers for a raw blob as the bare host
/// does, and redirects a bundle entry to its site, instead of reading the
/// path as one of the site's own entries.
#[tokio::test]
async fn a_site_answers_head_under_decdn() {
    let (gateway, logs, host) = sized_gateway().await;
    let other = alloy::hex::encode(OTHER);
    let raw = send(
        &gateway,
        Method::HEAD,
        &host,
        &format!("/_decdn/{other}"),
        &[],
    )
    .await;
    assert_eq!(raw.status, StatusCode::OK);
    assert_eq!(raw.header(header::CONTENT_LENGTH), Some("11"));
    let blob = alloy::hex::encode(BLOB);
    let bundle = send(
        &gateway,
        Method::HEAD,
        &host,
        &format!("/_decdn/{blob}/a.txt"),
        &[],
    )
    .await;
    assert!(bundle.status.is_redirection(), "{:?}", bundle.status);
    assert!(logs.caps.lock().unwrap().is_empty(), "HEAD pulls nothing");
}

/// `HEAD` of a directory under a site's `/_decdn/` redirects to the
/// directory on the bundle's site, at no pull.
#[tokio::test]
async fn a_site_answers_head_for_a_directory_under_decdn() {
    let (gateway, logs, host) = public_gateway().await;
    let blob = alloy::hex::encode(BLOB);
    let docs = send(
        &gateway,
        Method::HEAD,
        &host,
        &format!("/_decdn/{blob}/docs/"),
        &[],
    )
    .await;
    assert_eq!(docs.status, StatusCode::FOUND, "{}", docs.body);
    assert_eq!(
        docs.header(header::LOCATION),
        Some(format!("https://{host}/docs/").as_str())
    );
    assert!(logs.caps.lock().unwrap().is_empty(), "HEAD pulls nothing");
}

/// The empty root is empty, with no pull, on `GET` and `HEAD`.
#[tokio::test]
async fn the_empty_root_is_empty_with_no_pull() {
    let (gateway, logs, _) = public_gateway().await;
    let empty = alloy::hex::encode(decdn_protocol::EMPTY_ROOT);
    let answer = request(&gateway, "decdn.test", &format!("/{empty}"), &[]).await;
    assert_eq!((answer.status, answer.body.as_str()), (StatusCode::OK, ""));
    assert_eq!(answer.header(header::CONTENT_LENGTH), Some("0"));
    let head = send(
        &gateway,
        Method::HEAD,
        "decdn.test",
        &format!("/{empty}"),
        &[],
    )
    .await;
    assert_eq!(head.status, StatusCode::OK);
    assert_eq!(head.header(header::CONTENT_LENGTH), Some("0"));
    assert!(logs.caps.lock().unwrap().is_empty(), "nothing was pulled");
    assert!(logs.proofs.lock().unwrap().is_empty(), "nothing was proved");
}

/// [`public_gateway_proving`] whose size proofs prove [`OTHER`] and [`BIG`]
/// at their lengths.
async fn proving_gateway() -> (Arc<Gateway>, Logs, String) {
    let proves = HashMap::from([(OTHER, 11), (BIG, u64::try_from(BIG_LEN).unwrap())]);
    public_gateway_proving(HashMap::new(), proves).await
}

/// The first request for a raw blob proves its size before it answers, and
/// answers with that length: one proof, then one pull capped at the size. A
/// repeat request finds the size and proves nothing.
#[tokio::test]
async fn a_cold_raw_blob_answers_with_its_proven_length() {
    let (gateway, logs, _) = proving_gateway().await;
    let other = alloy::hex::encode(OTHER);
    for _ in 0..2 {
        let whole = request(&gateway, "decdn.test", &format!("/{other}"), &[]).await;
        assert_eq!(
            (whole.status, whole.body.as_str()),
            (StatusCode::OK, "other bytes")
        );
        assert_eq!(whole.header(header::CONTENT_LENGTH), Some("11"));
        assert_eq!(whole.header(header::ACCEPT_RANGES), Some("bytes"));
    }
    assert_eq!(*logs.proofs.lock().unwrap(), [OTHER]);
    assert_eq!(*logs.size_caps.lock().unwrap(), [Some(11), Some(11)]);
}

/// A `Range` on a raw blob no pull verified is served once a proof proves
/// its size: 206 over the window, and 416 for a window past the proven end,
/// with no pull.
#[tokio::test]
async fn a_range_on_a_cold_raw_blob_answers_206() {
    let (gateway, logs, _) = proving_gateway().await;
    let other = alloy::hex::encode(OTHER);
    let window = request(
        &gateway,
        "decdn.test",
        &format!("/{other}"),
        &[("range", "bytes=6-9")],
    )
    .await;
    assert_eq!(
        (window.status, window.body.as_str()),
        (StatusCode::PARTIAL_CONTENT, "byte")
    );
    assert_eq!(window.header(header::CONTENT_RANGE), Some("bytes 6-9/11"));
    assert_eq!(*logs.ranges.lock().unwrap(), [Some((6, 4))]);

    let (gateway, logs, _) = proving_gateway().await;
    let past = request(
        &gateway,
        "decdn.test",
        &format!("/{other}"),
        &[("range", "bytes=11-")],
    )
    .await;
    assert_eq!(past.status, StatusCode::RANGE_NOT_SATISFIABLE);
    assert_eq!(past.header(header::CONTENT_RANGE), Some("bytes */11"));
    assert_eq!(*logs.proofs.lock().unwrap(), [OTHER]);
    assert!(logs.caps.lock().unwrap().is_empty(), "a 416 pulls nothing");
}

/// `HEAD` of a raw blob no pull verified learns its size from a proof alone,
/// and answers with that length and no pull. A site answers the same under
/// `/_decdn/`.
#[tokio::test]
async fn a_cold_head_learns_its_size_from_a_proof() {
    let (gateway, logs, host) = proving_gateway().await;
    let other = alloy::hex::encode(OTHER);
    let head = send(
        &gateway,
        Method::HEAD,
        "decdn.test",
        &format!("/{other}"),
        &[],
    )
    .await;
    assert_eq!(head.status, StatusCode::OK);
    assert_eq!(head.header(header::CONTENT_LENGTH), Some("11"));
    assert_eq!(head.header(header::ACCEPT_RANGES), Some("bytes"));
    assert_eq!(*logs.proofs.lock().unwrap(), [OTHER]);
    assert!(logs.caps.lock().unwrap().is_empty(), "HEAD pulls nothing");

    let big = alloy::hex::encode(BIG);
    let site = send(
        &gateway,
        Method::HEAD,
        &host,
        &format!("/_decdn/{big}"),
        &[],
    )
    .await;
    assert_eq!(site.status, StatusCode::OK);
    assert_eq!(
        site.header(header::CONTENT_LENGTH),
        Some(BIG_LEN.to_string().as_str())
    );
}

/// A blob no node holds answers as its pull would, after a proof that found
/// no holder: no second attempt.
#[tokio::test]
async fn a_blob_no_node_holds_is_not_pulled_after_its_proof() {
    let (gateway, logs, _) = proving_gateway().await;
    let missing = alloy::hex::encode([0x99; 32]);
    let answer = request(&gateway, "decdn.test", &format!("/{missing}"), &[]).await;
    assert_eq!(answer.status, StatusCode::BAD_GATEWAY);
    assert_eq!(*logs.proofs.lock().unwrap(), [[0x99; 32]]);
    assert!(
        logs.caps.lock().unwrap().is_empty(),
        "no pull after the proof"
    );
}

/// A blob whose pull stops for funding stops at its proof, as its pull
/// would: 503, and nothing pulled.
#[tokio::test]
async fn a_proof_that_cannot_be_paid_answers_503() {
    let (gateway, logs, _) = proving_gateway().await;
    let unfunded = alloy::hex::encode(UNFUNDED);
    let answer = request(&gateway, "decdn.test", &format!("/{unfunded}"), &[]).await;
    assert_eq!(answer.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(*logs.proofs.lock().unwrap(), [UNFUNDED]);
    assert!(logs.caps.lock().unwrap().is_empty(), "nothing was pulled");
}

/// The metrics of the gateway under test.
fn metrics(gateway: &Gateway) -> String {
    gateway.metrics.render()
}

/// A loopback gateway counts its requests too: `/_status` reads the same
/// counters on every gateway. A content request with no capability that can
/// pay counts as payment required.
#[tokio::test]
async fn a_loopback_gateway_counts_its_requests() {
    let gateway = test_gateway().await;
    call(&gateway, Method::GET, "/nope", &[], "").await;
    call(&gateway, Method::DELETE, "/", &[], "").await;
    let (status, body) = get(&gateway, &format!("/{}", alloy::hex::encode(BLOB))).await;
    assert_eq!(status, StatusCode::PAYMENT_REQUIRED, "{body}");
    assert!(body.contains("PUT /_capability"), "{body}");
    let c = gateway.metrics.snapshot();
    let answered = c.requests_ok
        + c.requests_not_found
        + c.requests_refused
        + c.requests_payment_required
        + c.pull_failures_funding
        + c.pull_failures_other;
    assert_eq!(answered, 3, "{c:?}");
    assert_eq!(c.requests_payment_required, 1, "{c:?}");
}

/// Every answer counts under the sibling its outcome names, and the bytes a
/// response delivers count as they go out.
#[tokio::test]
async fn requests_are_counted_by_outcome() {
    let (gateway, _, host) = public_gateway().await;
    // The miss first: it reads the manifest, which the entry then finds
    // cached, so the entry's bytes are the only ones served.
    let missing = request(&gateway, &host, "/nope.txt", &[]).await;
    assert_eq!(missing.status, StatusCode::NOT_FOUND);
    let ok = request(&gateway, &host, "/a.txt", &[]).await;
    assert_eq!(ok.status, StatusCode::OK);
    let refused = request(&gateway, "evil.test", "/", &[]).await;
    assert_eq!(refused.status, StatusCode::FORBIDDEN);
    let text = metrics(&gateway);
    for line in [
        "decdn_gateway_requests_ok_total 1",
        "decdn_gateway_requests_not_found_total 1",
        "decdn_gateway_requests_payment_required_total 0",
        "decdn_gateway_requests_refused_total 1",
        "decdn_gateway_pulls_active 0",
    ] {
        assert!(text.contains(&format!("\n{line}\n")), "{line}: {text}");
    }
    let served = text
        .lines()
        .find_map(|l| l.strip_prefix("decdn_gateway_bytes_served_total "))
        .and_then(|n| n.parse::<u64>().ok())
        .unwrap();
    assert_eq!(
        served, 3,
        "the entry's bytes; the manifest is not a response"
    );
}

/// A capability that cannot pay and an upstream fault count as pull failures.
#[tokio::test]
async fn pull_failures_are_counted_by_cause() {
    let (gateway, _logs, _) = public_gateway().await;
    // The upstream fault first: the funding stop retires the one capability.
    let unknown = alloy::hex::encode([0x11; 32]);
    let answer = request(&gateway, "decdn.test", &format!("/{unknown}"), &[]).await;
    assert_eq!(answer.status, StatusCode::BAD_GATEWAY);
    let unfunded = alloy::hex::encode(UNFUNDED);
    let answer = request(&gateway, "decdn.test", &format!("/{unfunded}"), &[]).await;
    assert_eq!(answer.status, StatusCode::SERVICE_UNAVAILABLE);
    let text = metrics(&gateway);
    assert!(
        text.contains("\ndecdn_gateway_pull_failures_funding_total 1\n"),
        "{text}"
    );
    assert!(
        text.contains("\ndecdn_gateway_pull_failures_other_total 1\n"),
        "{text}"
    );
}

/// A listener whose every accept fails, with an error that is not one
/// connection's own.
#[cfg(target_os = "linux")]
fn broken_listener() -> tokio::net::TcpListener {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let same = std::os::fd::OwnedFd::from(listener.try_clone().unwrap());
    std::net::TcpStream::from(same)
        .shutdown(std::net::Shutdown::Both)
        .unwrap();
    tokio::net::TcpListener::from_std(listener).unwrap()
}

/// An accept error does not end the gateway: it keeps its delegate keys and
/// capabilities, which it holds in memory only.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn an_accept_error_does_not_end_the_gateway() {
    let (gateway, _logs, _) = public_gateway().await;
    let listener = broken_listener();
    let accepted = listener.accept().await;
    assert!(accepted.is_err(), "{accepted:?}");
    let served = tokio::time::timeout(
        Duration::from_millis(300),
        serve(&gateway, &listener, std::future::pending()),
    )
    .await;
    assert!(served.is_err(), "the gateway stopped serving: {served:?}");
}

/// A dead cache store ends the eviction loop, which stops the gateway, and the
/// gateway ends with the store as its error. A store that works does neither.
#[tokio::test]
async fn a_dead_cache_store_stops_the_gateway_with_an_error() {
    // The loop's tick is 1 s.
    for (dies, serving) in [(true, 30), (false, 3)] {
        let root = tempfile::tempdir().unwrap();
        let (engine, metrics) = open_cache(root.path(), 1024, 16).await.unwrap().unwrap();
        if dies {
            engine.shutdown().await.unwrap();
        }
        let eviction = start_eviction(&engine, &metrics, 1024, root.path());
        let (gateway, _logs, _) = public_gateway().await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();

        let ended = tokio::time::timeout(
            Duration::from_secs(serving),
            serve_until_stopped(&gateway, &listener, None, Some(eviction), Some(&engine)),
        )
        .await;
        assert_eq!(ended.is_ok(), dies, "the gateway stops for a dead store");
        if let Ok(ended) = ended {
            let e = ended.unwrap_err();
            assert!(e.to_string().contains("cache store is dead"), "{e:#}");
        }
    }
}

/// An eviction loop that ends as `ends` once it is polled.
fn eviction_that(
    ends: impl Future<Output = decdn_cache::CacheResult<()>> + Send + 'static,
) -> Eviction {
    let (stop, stopped) = oneshot::channel();
    let sweeping = tokio::spawn(async move {
        let _held: oneshot::Receiver<()> = stopped;
        ends.await
    });
    Eviction { stop, sweeping }
}

/// A panic of the eviction loop stops the gateway with an error too, and with
/// it the refresh of the lists: nothing would keep the cache under its limit.
#[tokio::test]
async fn a_panic_of_the_eviction_loop_stops_the_gateway_with_an_error() {
    let (gateway, _logs, _) = public_gateway().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let eviction = eviction_that(async { panic!("a sweep panics") });
    let lists = tokio::spawn(std::future::pending());
    let refresh = lists.abort_handle();
    let ended = tokio::time::timeout(
        Duration::from_secs(30),
        serve_until_stopped(&gateway, &listener, Some(lists), Some(eviction), None),
    )
    .await
    .expect("the gateway serves on without eviction");
    let e = ended.unwrap_err();
    assert!(e.to_string().contains("eviction loop"), "{e:#}");
    tokio::time::timeout(Duration::from_secs(30), async {
        while !refresh.is_finished() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the refresh of the lists goes on");
}

/// A gateway with no cache has no eviction loop, so only Ctrl-C stops it.
#[tokio::test(start_paused = true)]
async fn a_gateway_with_no_cache_serves_on() {
    let wait = tokio::time::timeout(Duration::from_hours(1), until_stopped(None)).await;
    assert!(wait.is_err());
}

/// A step of the shutdown takes as long as it needs while the eviction loop
/// runs, and `limit` once the loop ended by itself.
#[tokio::test(start_paused = true)]
async fn an_ended_eviction_loop_bounds_each_step_of_the_shutdown() {
    let limit = Duration::from_secs(1);
    let mut runs = eviction_that(std::future::pending());
    let slow = tokio::time::sleep(limit * 10);
    assert!(bound(Some(&mut runs), limit, slow).await.is_some());

    let dead =
        || eviction_that(async { Err(decdn_cache::CacheError::Store(anyhow::anyhow!("gone"))) });
    let hangs = std::future::pending::<()>();
    let step = tokio::time::timeout(limit * 2, bound(Some(&mut dead()), limit, hangs)).await;
    assert_eq!(step, Ok(None));

    let hangs = Some(std::future::pending());
    let closed = tokio::time::timeout(limit * 2, close_cache(Some(dead()), hangs, limit)).await;
    let e = closed.expect("the close hangs").unwrap_err();
    assert!(format!("{e:#}").contains("cache store is dead"), "{e:#}");
}

/// The metrics listener answers `GET /metrics` with the exposition and
/// nothing else.
#[tokio::test]
async fn the_metrics_listener_serves_the_exposition() {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let (gateway, _logs, _) = public_gateway().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(serve_metrics(Arc::clone(&gateway), listener));
    let fetch_as = |host: String, path: &'static str| async move {
        let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        stream
            .write_all(
                format!("GET {path} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n")
                    .as_bytes(),
            )
            .await
            .unwrap();
        let mut out = String::new();
        stream.read_to_string(&mut out).await.unwrap();
        out
    };
    let fetch = |path: &'static str| fetch_as(addr.to_string(), path);
    let exposition = fetch("/metrics").await;
    assert!(exposition.starts_with("HTTP/1.1 200"), "{exposition}");
    assert!(
        exposition.contains("text/plain; version=0.0.4"),
        "{exposition}"
    );
    assert!(
        exposition.contains("decdn_gateway_bytes_served_total 0"),
        "{exposition}"
    );
    // The state answers here; no page does.
    for path in ["/", "/_dashboard/app.js"] {
        let page = fetch(path).await;
        assert!(page.starts_with("HTTP/1.1 404"), "{path}: {page}");
    }
    let status = fetch("/_status").await;
    assert!(status.starts_with("HTTP/1.1 200"), "{status}");
    let body = status.split_once("\r\n\r\n").map_or("", |(_, body)| body);
    let status: serde_json::Value = serde_json::from_str(body).unwrap();
    assert_eq!(status["mode"], "public");
    assert!(status["pointers"].is_array(), "{status}");
    let other = fetch("/nope").await;
    assert!(other.starts_with("HTTP/1.1 404"), "{other}");
    // A page whose name was rebound to the listener's address reads nothing.
    for path in ["/_status", "/metrics", "/"] {
        let rebound = fetch_as(format!("evil.example:{}", addr.port()), path).await;
        assert!(rebound.starts_with("HTTP/1.1 403"), "{path}: {rebound}");
    }
    let named = fetch_as(format!("localhost:{}", addr.port()), "/metrics").await;
    assert!(named.starts_with("HTTP/1.1 200"), "{named}");
    // A page the operator visits reaches this address with its own Host, so
    // only the missing CORS grant keeps it from reading the state.
    for path in ["/_status", "/metrics"] {
        let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        stream
            .write_all(
                format!(
                    "GET {path} HTTP/1.1\r\nHost: {addr}\r\nOrigin: https://evil.example\r\n\
                     Connection: close\r\n\r\n"
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        let mut out = String::new();
        stream.read_to_string(&mut out).await.unwrap();
        assert!(out.starts_with("HTTP/1.1 200"), "{path}: {out}");
        assert!(
            !out.to_ascii_lowercase()
                .contains("access-control-allow-origin"),
            "{path} is readable cross-origin: {out}"
        );
    }
    // The operator's own requests are not what the gateway served.
    assert_eq!(gateway.metrics.snapshot(), metrics::Counters::default());
}

/// The headers a cross-origin page may read from a public gateway.
const READABLE: &str = "Content-Length, Content-Encoding, Content-Range, Accept-Ranges, \
                        Content-Type, Content-Disposition, ETag, Retry-After, Link";

/// Whether `answer` is readable by any origin.
fn readable_anywhere(answer: &Answer) -> bool {
    answer.header(header::ACCESS_CONTROL_ALLOW_ORIGIN) == Some("*")
        && answer.header(header::ACCESS_CONTROL_EXPOSE_HEADERS) == Some(READABLE)
}

/// A public gateway answers a content preflight on every content host: a
/// page on any origin may `GET` or `HEAD` with a `Range`.
#[tokio::test]
async fn a_public_preflight_admits_ranged_reads_from_any_origin() {
    let (gateway, logs, host) = public_gateway().await;
    let preflight = [
        ("origin", "https://app.example"),
        ("access-control-request-method", "GET"),
        ("access-control-request-headers", "range"),
    ];
    let other = format!("/{}", alloy::hex::encode(OTHER));
    for (on, path) in [
        ("decdn.test", other.as_str()),
        (host.as_str(), "/a.txt"),
        ("7.decdn.test", "/a.txt"),
    ] {
        let answer = send(&gateway, Method::OPTIONS, on, path, &preflight).await;
        assert_eq!(answer.status, StatusCode::NO_CONTENT, "{on}{path}");
        assert!(readable_anywhere(&answer), "{on}{path}");
        assert_eq!(
            answer.header(header::ACCESS_CONTROL_ALLOW_METHODS),
            Some("GET, HEAD")
        );
        assert_eq!(
            answer.header(header::ACCESS_CONTROL_ALLOW_HEADERS),
            Some("range")
        );
        assert_eq!(answer.header(header::ACCESS_CONTROL_MAX_AGE), Some("600"));
    }
    let unknown = send(&gateway, Method::OPTIONS, "evil.test", "/", &preflight).await;
    assert_eq!(unknown.status, StatusCode::FORBIDDEN);
    assert!(
        logs.caps.lock().unwrap().is_empty(),
        "a preflight pulls nothing"
    );
}

/// A browser publisher may `PUT /_pointer` with a JSON body from any origin,
/// on the bare host, where the gateway takes it. A site or namespace host
/// answers the `PUT` with 404, and so its preflight too.
#[tokio::test]
async fn a_public_pointer_preflight_admits_a_json_put_on_the_bare_host() {
    let (gateway, _logs, host) = public_gateway().await;
    let answer = send(&gateway, Method::OPTIONS, "decdn.test", "/_pointer", &[]).await;
    assert_eq!(answer.status, StatusCode::NO_CONTENT);
    assert!(readable_anywhere(&answer));
    assert_eq!(
        answer.header(header::ACCESS_CONTROL_ALLOW_METHODS),
        Some("PUT")
    );
    assert_eq!(
        answer.header(header::ACCESS_CONTROL_ALLOW_HEADERS),
        Some("content-type")
    );
    assert_eq!(answer.header(header::ACCESS_CONTROL_MAX_AGE), Some("600"));
    for off in [host.as_str(), "7.decdn.test"] {
        let answer = send(&gateway, Method::OPTIONS, off, "/_pointer", &[]).await;
        assert_eq!(answer.status, StatusCode::NOT_FOUND, "{off}");
        assert!(readable_anywhere(&answer), "{off}");
    }
    let refused = send_body(&gateway, Method::PUT, "decdn.test", "/_pointer", "{}").await;
    assert!(refused.status.is_client_error(), "{}", refused.status);
    assert!(readable_anywhere(&refused), "a refused PUT is readable too");
}

/// Every answer of a public gateway is readable cross-origin: content on the
/// bare, site and namespace hosts, a window, `HEAD`, a redirect, and the
/// 416, 404 and 503 refusals.
#[tokio::test]
async fn every_public_answer_is_readable_by_any_origin() {
    let (gateway, _logs, host) = public_gateway().await;
    hold(&gateway, unsigned_pointer(7, BLOB, 1), Address::ZERO);
    let origin = [("origin", "https://app.example")];
    let unfunded = format!("/{}", alloy::hex::encode(UNFUNDED));
    let blob = format!("/{}", alloy::hex::encode(OTHER));
    let bundle = format!("/{}/", alloy::hex::encode(BLOB));
    let window = [("origin", "https://app.example"), ("range", "bytes=1-2")];
    let past = [("origin", "https://app.example"), ("range", "bytes=3-")];
    // The funding stop comes last: it retires the one capability.
    let answers = [
        request(&gateway, &host, "/a.txt", &origin).await,
        request(&gateway, &host, "/a.txt", &window).await,
        request(&gateway, &host, "/a.txt", &past).await,
        request(&gateway, &host, "/missing.txt", &origin).await,
        send(&gateway, Method::HEAD, &host, "/a.txt", &origin).await,
        send(&gateway, Method::HEAD, "decdn.test", &blob, &origin).await,
        request(&gateway, "decdn.test", &bundle, &origin).await,
        request(&gateway, "7.decdn.test", "/a.txt", &origin).await,
        request(&gateway, "8.decdn.test", "/a.txt", &origin).await,
        request(&gateway, "decdn.test", &unfunded, &origin).await,
    ];
    let statuses: Vec<_> = answers.iter().map(|a| a.status).collect();
    assert_eq!(
        statuses,
        [
            StatusCode::OK,
            StatusCode::PARTIAL_CONTENT,
            StatusCode::RANGE_NOT_SATISFIABLE,
            StatusCode::NOT_FOUND,
            StatusCode::OK,
            StatusCode::OK,
            StatusCode::FOUND,
            StatusCode::OK,
            StatusCode::NOT_FOUND,
            StatusCode::SERVICE_UNAVAILABLE,
        ]
    );
    for answer in &answers {
        assert!(readable_anywhere(answer), "{}", answer.status);
        assert_eq!(answer.header(header::VARY), None, "`*` needs no Vary");
    }
}

/// A loopback gateway keeps content same-origin: a request from a page on
/// another origin is refused, with no CORS header and no preflight.
#[tokio::test]
async fn a_loopback_gateway_answers_content_to_no_other_origin() {
    let (gateway, host) = site_gateway().await;
    let mut headers = SAME_ORIGIN.to_vec();
    headers.push(("origin", "https://app.example"));
    let site = request(&gateway, &host, "/css/site.css", &headers).await;
    assert_eq!(site.status, StatusCode::FORBIDDEN);
    assert_eq!(site.header(header::ACCESS_CONTROL_ALLOW_ORIGIN), None);
    let preflight = [
        ("origin", "https://app.example"),
        ("access-control-request-headers", "range"),
    ];
    let other = format!("/{}", alloy::hex::encode(OTHER));
    let bare = send(
        &gateway,
        Method::OPTIONS,
        "127.0.0.1:8484",
        &other,
        &preflight,
    )
    .await;
    assert_eq!(bare.status, StatusCode::FORBIDDEN);
    assert_eq!(bare.header(header::ACCESS_CONTROL_ALLOW_ORIGIN), None);
}

/// Each request a loopback gateway refuses from a browser, with its answer.
const BROWSER_REFUSALS: &[(&[(&str, &str)], &str)] = &[
    (
        &[
            ("sec-fetch-site", "cross-site"),
            ("sec-fetch-mode", "no-cors"),
        ],
        "a page on another site may not use the gateway\n",
    ),
    (
        &[
            ("sec-fetch-site", "same-site"),
            ("origin", "http://evil.example"),
        ],
        "a page on another origin may not use the gateway\n",
    ),
    (
        &[("user-agent", "Mozilla/5.0 (X11; Linux x86_64)")],
        "a browser that sends no Sec-Fetch-Site may not use the gateway\n",
    ),
    (
        &[("origin", "http://127.0.0.1:8484")],
        "a browser that sends no Sec-Fetch-Site may not use the gateway\n",
    ),
];

/// A page on another site or origin, and a browser that sends no
/// `Sec-Fetch-Site`, reach neither content on the bare host nor the API.
#[tokio::test]
async fn the_browser_gate_refuses_other_pages_on_content_and_the_api() {
    let (gateway, _) = site_gateway().await;
    let content = format!("/{}", alloy::hex::encode(OTHER));
    for path in [content.as_str(), "/_capability"] {
        for (headers, why) in BROWSER_REFUSALS {
            let answer = request(&gateway, "127.0.0.1:8484", path, headers).await;
            assert_eq!(
                (answer.status, answer.body.as_str()),
                (StatusCode::FORBIDDEN, *why),
                "{path} {headers:?}"
            );
        }
    }
}

/// A page on the gateway's own origin, the bare host or a site host, uses
/// the gateway, and so does a client outside a browser.
#[tokio::test]
async fn the_browser_gate_passes_own_origins_and_clients_outside_a_browser() {
    let (gateway, host) = site_gateway().await;
    let site_origin = format!("http://{host}");
    let browser = "Mozilla/5.0 (X11; Linux x86_64)";
    let content = format!("/{}", alloy::hex::encode(OTHER));
    for headers in [
        vec![
            ("sec-fetch-site", "same-origin"),
            ("sec-fetch-mode", "cors"),
            ("origin", "http://127.0.0.1:8484"),
            ("user-agent", browser),
        ],
        vec![
            ("sec-fetch-site", "same-site"),
            ("sec-fetch-mode", "cors"),
            ("origin", site_origin.as_str()),
            ("user-agent", browser),
        ],
        vec![],
        vec![("user-agent", "curl/8.0")],
    ] {
        let answer = request(&gateway, "127.0.0.1:8484", &content, &headers).await;
        assert_eq!(
            (answer.status, answer.body.as_str()),
            (StatusCode::OK, "other bytes"),
            "{headers:?}"
        );
        let answer = request(&gateway, "127.0.0.1:8484", "/_capability", &headers).await;
        assert_eq!(
            answer.status,
            StatusCode::OK,
            "{headers:?}: {}",
            answer.body
        );
    }
}

/// `GET /_capability` answers this exact body for one registered capability:
/// the SDKs read it, so its keys and spelling are the contract.
#[tokio::test]
async fn the_capability_list_keeps_its_shape() {
    let gateway = test_gateway().await;
    let signer = {
        let mut delegates = gateway.delegates();
        let signer = delegates.pending();
        let mut held = grant(signer, 0x01, 1_900_000_000);
        held.spending_cap = 5_000;
        delegates
            .register(held, RICH_POOL, None, Limits::default())
            .unwrap();
        signer
    };
    let limited = {
        let mut delegates = gateway.delegates();
        let signer = delegates.pending();
        let mut held = grant(signer, 0x02, 1_900_000_000);
        held.spending_cap = 5_000;
        let limits = Limits {
            max_blob_mb: Some(512),
            challenge_above_mb: Some(0),
        };
        delegates.register(held, RICH_POOL, None, limits).unwrap();
        signer
    };
    let answer = send(&gateway, Method::GET, "127.0.0.1:8484", "/_capability", &[]).await;
    assert_eq!(answer.status, StatusCode::OK);
    assert_eq!(
        answer.body,
        format!(
            "[{{\"cap\":5000,\"expiry\":1900000000,\"pool\":\"0x{}\",\"signer\":\"{signer}\",\
             \"spent\":false}},\
             {{\"cap\":5000,\"challenge_above_mb\":0,\"expiry\":1900000000,\
             \"max_blob_mb\":512,\"pool\":\"0x{}\",\"signer\":\"{limited}\",\"spent\":false}}]",
            "01".repeat(32),
            "02".repeat(32),
        )
    );
}

/// A pull in flight is listed with its hash and payer until the worker's pull
/// ends, which is when its slot frees. A dropped request ends its pull, which
/// then leaves the list.
#[tokio::test]
async fn an_active_pull_is_listed_until_the_worker_ends_it() {
    let notice = Arc::new(tokio::sync::Notify::new());
    let replies = HashMap::from([(HELD, Reply::FailOn(notice))]);
    let (gateway, _caps, _pointers) = public_gateway_replying(replies).await;
    assert!(gateway.active_pulls().is_empty());
    let held = alloy::hex::encode(HELD);
    let req = Request::builder()
        .method(Method::GET)
        .uri(format!("/{held}"))
        .header(header::HOST, "decdn.test")
        .body(Full::new(Bytes::new()))
        .unwrap();
    let pending = tokio::spawn(Arc::clone(&gateway).handle(req));
    let listed = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let active = gateway.active_pulls();
            if !active.is_empty() {
                return active;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the pull is listed while it runs");
    assert_eq!(listed.len(), 1);
    let pull = &listed[0];
    assert_eq!(pull.hash, held);
    assert_eq!(pull.namespace, None);
    assert_eq!(pull.range, None);
    assert_eq!(
        pull.payer.pool,
        alloy::primitives::B256::repeat_byte(0),
        "{:?}",
        pull.payer
    );
    assert_eq!(pull.delivered_bytes, 0);
    pending.abort();
    let _ = pending.await;
    // The held pull never ends on its own: only the cancel ends it.
    tokio::time::timeout(Duration::from_secs(10), async {
        while !gateway.active_pulls().is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the dropped request's pull ends and leaves the list");
    assert_eq!(gateway.metrics.snapshot().pulls_active, 0);
}

/// A gateway on [`Recording`] that answers each blob in `replies`, knows the
/// verified `sizes`, and whose worker holds `bounds`, holding a capability
/// that pays.
async fn bounded_gateway(
    replies: HashMap<[u8; 32], Reply>,
    sizes: HashMap<[u8; 32], u64>,
    bounds: Bounds,
) -> Arc<Gateway> {
    let backend = Recording {
        caps: Arc::default(),
        size_caps: Arc::default(),
        ranges: Arc::default(),
        proofs: Arc::default(),
        replies,
        sizes: std::sync::Mutex::new(sizes),
        proves: HashMap::new(),
    };
    let gateway = test_gateway_bounded(backend, bounds).await;
    hold_capability(&gateway, 0);
    gateway
}

/// Wait until `n` pulls are listed as in flight.
async fn await_listed(gateway: &Arc<Gateway>, n: usize) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while gateway.active_pulls().len() < n {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the held pulls are listed");
}

/// A request the gateway refuses as busy answers 429 with a retry hint, at
/// once.
async fn assert_busy(gateway: &Arc<Gateway>, path: &str) {
    let answer = tokio::time::timeout(Duration::from_secs(5), loopback_get(gateway, path))
        .await
        .expect("a refusal answers at once");
    assert_eq!(
        answer.status,
        StatusCode::TOO_MANY_REQUESTS,
        "{}",
        answer.body
    );
    assert_eq!(answer.body, BUSY);
    let retry = BUSY_RETRY_SECS.to_string();
    assert_eq!(answer.header(header::RETRY_AFTER), Some(retry.as_str()));
}

/// With every slot held and the queue at its bound, a further request for
/// another blob is refused at once and starts no pull.
#[tokio::test]
async fn a_request_past_the_queue_is_refused_at_once() {
    let (running, queued, refused) = ([0xc1; 32], [0xc2; 32], [0xc3; 32]);
    let replies = HashMap::from([
        (running, Reply::Hold),
        (queued, Reply::Hold),
        (refused, Reply::Bytes(b"late".to_vec())),
    ]);
    let bounds = Bounds {
        pulls: 1,
        queued: 1,
    };
    // Known sizes, so each request streams with no size lookup first.
    let sizes = HashMap::from([(running, 4), (queued, 4), (refused, 4)]);
    let gateway = bounded_gateway(replies, sizes, bounds).await;
    let mut pending = Vec::new();
    for hash in [running, queued] {
        let gateway = Arc::clone(&gateway);
        let path = format!("/{}", alloy::hex::encode(hash));
        pending.push(tokio::spawn(
            async move { loopback_get(&gateway, &path).await },
        ));
    }
    await_listed(&gateway, 2).await;
    assert_busy(&gateway, &format!("/{}", alloy::hex::encode(refused))).await;
    assert_eq!(
        gateway.active_pulls().len(),
        2,
        "the refused request lists no pull"
    );
    assert_eq!(gateway.metrics.snapshot().requests_refused, 1);
    for task in pending {
        task.abort();
    }
}

/// `GET path` on the loopback host, with no browser headers.
async fn loopback_get(gateway: &Arc<Gateway>, path: &str) -> Answer {
    send(gateway, Method::GET, "127.0.0.1:8484", path, &[]).await
}

/// `/_status` on a loopback gateway lists the capabilities `/_capability`
/// lists. A loopback gateway holds no pointers, so they are null.
#[tokio::test]
async fn status_on_loopback_lists_the_capabilities() {
    let gateway = test_gateway().await;
    hold_capability(&gateway, 0);
    let answer = loopback_get(&gateway, "/_status").await;
    assert_eq!(answer.status, StatusCode::OK);
    assert_eq!(
        answer.header(header::CONTENT_TYPE),
        Some("application/json")
    );
    let status: serde_json::Value = serde_json::from_str(&answer.body).unwrap();
    assert_eq!(status["mode"], "loopback");
    assert_eq!(status["version"], env!("CARGO_PKG_VERSION"));
    assert!(status.get("dashboard_built").is_none(), "{status}");
    assert_eq!(status["listen"], "127.0.0.1:8484");
    assert_eq!(status["chain_id"], 421_614);
    assert!(status["pointers"].is_null(), "{status}");
    assert!(status["pool_error"].is_null(), "{status}");
    assert!(status["pools"].is_object(), "{status}");
    let listed = loopback_get(&gateway, "/_capability").await;
    let listed: serde_json::Value = serde_json::from_str(&listed.body).unwrap();
    assert_eq!(status["capabilities"], listed);
    assert_eq!(listed.as_array().map(Vec::len), Some(1), "{listed}");
    // A page cannot read it cross-origin: no preflight passes.
    let preflight = send(
        &gateway,
        Method::OPTIONS,
        "127.0.0.1:8484",
        "/_status",
        &[(header::ORIGIN.as_str(), "https://evil.example")],
    )
    .await;
    assert_eq!(preflight.status, StatusCode::FORBIDDEN);
}

/// A loopback gateway serves no page: its `/` is the stub that names
/// `decdn dashboard`, and the dashboard's asset paths are no route.
#[tokio::test]
async fn a_loopback_gateway_serves_no_dashboard() {
    let gateway = test_gateway().await;
    let root = loopback_get(&gateway, "/").await;
    assert_eq!(root.status, StatusCode::OK);
    assert!(root.body.contains("decdn dashboard"), "{}", root.body);
    assert!(root.header(header::CONTENT_SECURITY_POLICY).is_none());
    for path in ["/_dashboard/app.js", "/_dashboard/app.css"] {
        let asset = loopback_get(&gateway, path).await;
        assert_ne!(asset.status, StatusCode::OK, "{path}");
    }
}

/// A public gateway answers its state on its bare host, readable by any
/// origin, and on no site host. `/` keeps its stub.
#[tokio::test]
async fn status_answers_on_a_public_bare_host_only() {
    let (gateway, _logs, host) = public_gateway().await;
    let answer = request(&gateway, "decdn.test", "/_status", &[]).await;
    assert_eq!(answer.status, StatusCode::OK, "{}", answer.body);
    let status: serde_json::Value = serde_json::from_str(&answer.body).unwrap();
    assert_eq!(status["mode"], "public");
    let preflight = send(&gateway, Method::OPTIONS, "decdn.test", "/_status", &[]).await;
    assert_eq!(preflight.status, StatusCode::NO_CONTENT);
    let site = request(&gateway, &host, "/_status", &[]).await;
    assert_eq!(site.status, StatusCode::NOT_FOUND);
    let root = request(&gateway, "decdn.test", "/", &[]).await;
    assert_eq!(root.status, StatusCode::OK);
    assert!(
        !root.body.contains("decdn-dashboard-fallback"),
        "{}",
        root.body
    );
    assert!(root.header(header::CONTENT_SECURITY_POLICY).is_none());
}

/// A public gateway's status lists each pointer it holds.
#[tokio::test]
async fn status_lists_a_stored_pointer() {
    let (gateway, _logs, _) = public_gateway().await;
    let owner = Address::repeat_byte(0x77);
    hold(&gateway, unsigned_pointer(7, BLOB, 3), owner);
    let status = serde_json::to_value(gateway.status().await).unwrap();
    assert_eq!(status["mode"], "public");
    let pointers = status["pointers"].as_array().unwrap();
    assert_eq!(pointers.len(), 1);
    assert_eq!(pointers[0]["namespace"], 7);
    assert_eq!(pointers[0]["seq"], 3);
    assert_eq!(pointers[0]["root"], alloy::hex::encode(BLOB));
    assert_eq!(pointers[0]["signer"], owner.to_string());
}

/// A backend whose pools query answers one pool, or fails.
struct Pools {
    fail: bool,
}

impl worker::Backend for Pools {
    type Host = ();
    type Payer = ();

    async fn open(&self) -> anyhow::Result<()> {
        Ok(())
    }

    fn payer(&self, _credential: Credential) -> anyhow::Result<()> {
        Ok(())
    }

    async fn pull(
        &self,
        (): &(),
        (): &(),
        _blob: &BlobFetch,
        _sink: &mut super::super::fetch::Sink,
    ) -> anyhow::Result<()> {
        anyhow::bail!("these tests start no pull")
    }

    async fn pools(
        &self,
        (): &(),
        _delegates: &[worker::DelegateKey],
    ) -> anyhow::Result<worker::PoolSnapshot> {
        anyhow::ensure!(
            !self.fail,
            "the store at http://user:secret@host is unreadable"
        );
        let mut snapshot = worker::PoolSnapshot::default();
        snapshot.pools.skipped.push("0x44".to_owned());
        Ok(snapshot)
    }

    async fn close(&self, (): ()) {}
}

/// The status carries what the worker read from its store.
#[tokio::test]
async fn status_reports_the_pool_snapshot_from_the_worker() {
    let gateway = test_gateway_with(Pools { fail: false }, flags(&[])).await;
    let status = serde_json::to_value(gateway.status().await).unwrap();
    assert_eq!(status["pools"]["pools"]["skipped"][0], "0x44");
    assert!(status["pool_error"].is_null(), "{status}");
}

/// A store that cannot be read leaves `pools` null and says why, with the
/// error's secrets stripped.
#[tokio::test]
async fn status_reports_a_pool_snapshot_failure() {
    let gateway = test_gateway_with(Pools { fail: true }, flags(&[])).await;
    let status = serde_json::to_value(gateway.status().await).unwrap();
    assert!(status["pools"].is_null(), "{status}");
    let error = status["pool_error"].as_str().unwrap();
    assert!(error.contains("unreadable"), "{error}");
    assert!(!error.contains("secret"), "{error}");
}

/// A loopback gateway's metrics listener answers `/_status` and `/metrics`,
/// as the gateway's own host answers `/_status`.
#[tokio::test]
async fn a_loopback_metrics_listener_answers_status() {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let gateway = test_gateway().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(serve_metrics(Arc::clone(&gateway), listener));
    let fetch = |path: &'static str| async move {
        let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        stream
            .write_all(
                format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n")
                    .as_bytes(),
            )
            .await
            .unwrap();
        let mut out = String::new();
        stream.read_to_string(&mut out).await.unwrap();
        out
    };
    let status = fetch("/_status").await;
    assert!(status.starts_with("HTTP/1.1 200"), "{status}");
    let metrics = fetch("/metrics").await;
    assert!(metrics.starts_with("HTTP/1.1 200"), "{metrics}");
}

/// A dashboard's polls are not what the gateway served: each poll of
/// `/_status` leaves the counters alone.
#[tokio::test]
async fn the_dashboard_does_not_count_itself() {
    let gateway = test_gateway().await;
    for _ in 0..3 {
        loopback_get(&gateway, "/_status").await;
    }
    assert_eq!(gateway.metrics.snapshot(), metrics::Counters::default());
}

/// One spelling per kind of value in `/_status`: an address is EIP-55, as
/// `GET /_capability` and the pool rows write it, and a content hash is bare
/// hex, as a gateway URL carries it.
#[tokio::test]
async fn status_spells_addresses_eip55_and_hashes_bare() {
    let mixed = Address::repeat_byte(0xab);
    assert_ne!(
        mixed.to_string(),
        format!("{mixed:#x}"),
        "a mixed-case address"
    );
    let pool = alloy::primitives::B256::repeat_byte(0x01);
    let payer = serde_json::to_value(PayerLabel {
        signer: mixed,
        pool,
    })
    .unwrap();
    assert_eq!(payer["signer"], mixed.to_string());
    assert_eq!(payer["pool"], format!("{pool:#x}"));
    let lanes = serde_json::to_value(worker::DelegateLanes::new(mixed, pool, Vec::new())).unwrap();
    assert_eq!(lanes["signer"], mixed.to_string());
    assert_eq!(lanes["pool_id"], format!("{pool:#x}"));
    let (gateway, _logs, _) = public_gateway().await;
    hold(&gateway, unsigned_pointer(7, BLOB, 3), mixed);
    let status = serde_json::to_value(gateway.status().await).unwrap();
    assert_eq!(status["pointers"][0]["signer"], mixed.to_string());
    assert_eq!(status["pointers"][0]["root"], alloy::hex::encode(BLOB));
    assert_eq!(
        status["payment_pool"],
        gateway
            .chain
            .first_pool()
            .unwrap()
            .deployment
            .payment_pool
            .to_string()
    );
}

/// A raw blob of known size whose pull stops for funding answers 503, as an
/// entry's does: no proof, and the pull reached.
#[tokio::test]
async fn a_sized_raw_blob_whose_pull_cannot_be_paid_answers_503() {
    let found = HashMap::from([(UNFUNDED, 5)]);
    let (gateway, logs, _) = public_gateway_sized(found).await;
    let unfunded = alloy::hex::encode(UNFUNDED);
    let answer = request(&gateway, "decdn.test", &format!("/{unfunded}"), &[]).await;
    assert_eq!(answer.status, StatusCode::SERVICE_UNAVAILABLE);
    assert!(
        logs.proofs.lock().unwrap().is_empty(),
        "a known size needs no proof"
    );
    assert_eq!(*logs.size_caps.lock().unwrap(), [Some(5)]);
}

/// A loopback gateway proves a raw blob's size too, on the capability that
/// pays for the request, and answers with its length.
#[tokio::test]
async fn a_loopback_raw_blob_answers_with_its_proven_length() {
    let replies = HashMap::from([(BLOB, Reply::Bytes(b"raw".to_vec()))]);
    let (gateway, caps, proofs) =
        recording_gateway_proving(replies, HashMap::from([(BLOB, 3)]), &[], 1).await;
    let req = Request::builder()
        .method(Method::GET)
        .uri(format!("/{}", alloy::hex::encode(BLOB)))
        .header(header::HOST, "127.0.0.1:8484")
        .body(Full::new(Bytes::new()))
        .unwrap();
    let response = Arc::clone(&gateway).handle(req).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get(header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok()),
        Some("3")
    );
    assert_eq!(*proofs.lock().unwrap(), [BLOB]);
    assert_eq!(caps.lock().unwrap().len(), 1);
}

/// A capability that runs out at a size proof is retired, as at a pull, and
/// the request moves on: with no other capability, 402 and no pull.
#[tokio::test]
async fn a_capability_that_runs_out_at_a_proof_is_retired() {
    let replies = HashMap::from([(BLOB, Reply::Funding)]);
    let (gateway, caps, proofs) = recording_gateway_proving(replies, HashMap::new(), &[], 1).await;
    let (status, body) = get(&gateway, &format!("/{}", alloy::hex::encode(BLOB))).await;
    assert_eq!(status, StatusCode::PAYMENT_REQUIRED, "{body}");
    assert!(body.contains("no capability that can pay"), "{body}");
    assert_eq!(*proofs.lock().unwrap(), [BLOB]);
    assert!(caps.lock().unwrap().is_empty(), "nothing was pulled");
}

/// `GET /{hash}/` as its own task, so the test can run other requests while
/// this one's pull holds.
fn spawn_get(
    gateway: &Arc<Gateway>,
    hash: [u8; 32],
) -> tokio::task::JoinHandle<(StatusCode, String)> {
    let gateway = Arc::clone(gateway);
    tokio::spawn(async move { get(&gateway, &format!("/{}/", alloy::hex::encode(hash))).await })
}

/// Wait until the pulls in `caps` reach `count`.
async fn pulls_reach(caps: &Log<u64>, count: usize) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while caps.lock().unwrap().len() < count {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the pull starts");
}

/// Wait until `count` requests hold the fill lock of `key` or wait on it.
async fn fill_holders_reach(gateway: &Gateway, key: FlightKey, count: usize) {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let holders = gateway.manifest_fills.holders(&key);
            if holders >= count {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the requests reach the fill lock");
}

/// Abort `task` and check it was still running: a request held by its pull.
async fn abort_held<T: std::fmt::Debug>(task: tokio::task::JoinHandle<T>) {
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
}

/// A stalled manifest pull of one hash delays no other hash: the fill lock is
/// per hash.
#[tokio::test]
async fn a_stalled_manifest_pull_does_not_block_another_hash() {
    let replies = HashMap::from([
        (HELD, Reply::Hold),
        (BLOB, Reply::Bytes(noindex_manifest())),
    ]);
    let (gateway, caps) = recording_gateway_slots(replies, &[], 2).await;
    let stalled = spawn_get(&gateway, HELD);
    // The held pull is in flight, with its hash's fill lock held.
    pulls_reach(&caps, 1).await;
    let blob = alloy::hex::encode(BLOB);
    let (status, body) = tokio::time::timeout(Duration::from_secs(10), async {
        get(&gateway, &format!("/{blob}/")).await
    })
    .await
    .expect("a request for another hash does not wait on the stalled fill");
    assert_eq!(status, StatusCode::OK, "{body}");
    abort_held(stalled).await;
}

/// Concurrent requests for one missing manifest pull once: the second waits
/// on the hash's fill lock. A dropped puller frees the lock, and the waiter
/// pulls itself.
#[tokio::test]
async fn concurrent_requests_for_one_manifest_pull_once() {
    let replies = HashMap::from([(HELD, Reply::Hold)]);
    let (gateway, caps) = recording_gateway_slots(replies, &[], 2).await;
    let first = spawn_get(&gateway, HELD);
    pulls_reach(&caps, 1).await;
    let second = spawn_get(&gateway, HELD);
    fill_holders_reach(&gateway, (HELD, None), 2).await;
    assert_eq!(
        caps.lock().unwrap().len(),
        1,
        "the second request waits on the fill lock instead of pulling"
    );
    abort_held(first).await;
    // The dropped request's lock frees: the waiter re-checks the cache,
    // misses, and runs its own pull.
    pulls_reach(&caps, 2).await;
    abort_held(second).await;
}

/// `count` distinct blobs for the fill-bound tests.
fn slot_blobs(count: usize) -> Vec<[u8; 32]> {
    (0xd0..).take(count).map(|n| [n; 32]).collect()
}

/// More stalled fills than the old fill slots.
const STALLED_FILLS: usize = 5;

/// A pull that has found no holder yet buffers nothing: stalled discoveries
/// leave the next manifest free to fill.
#[tokio::test]
async fn stalled_discoveries_buffer_nothing() {
    let held = slot_blobs(STALLED_FILLS);
    let mut replies: HashMap<_, _> = held.iter().map(|&h| (h, Reply::Hold)).collect();
    replies.insert(BLOB, Reply::Bytes(noindex_manifest()));
    let (gateway, caps) = recording_gateway_slots(replies, &[], STALLED_FILLS + 1).await;
    let stalled: Vec<_> = held.iter().map(|&h| spawn_get(&gateway, h)).collect();
    pulls_reach(&caps, STALLED_FILLS).await;
    assert_eq!(
        gateway.manifest_buffer.available_permits(),
        MANIFEST_BUFFER_BYTES
    );
    let blob = alloy::hex::encode(BLOB);
    let (status, body) = tokio::time::timeout(Duration::from_secs(10), async {
        get(&gateway, &format!("/{blob}/")).await
    })
    .await
    .expect("stalled discoveries block no other manifest");
    assert_eq!(status, StatusCode::OK, "{body}");
    for task in stalled {
        abort_held(task).await;
    }
}

/// Fills whose bytes trickle in hold only the bytes they buffered, so they
/// block no other manifest.
#[tokio::test]
async fn trickling_fills_block_no_other_manifest() {
    let held = slot_blobs(STALLED_FILLS);
    let mut replies: HashMap<_, _> = held
        .iter()
        .map(|&h| (h, Reply::BytesThenHold(b"{".to_vec())))
        .collect();
    replies.insert(BLOB, Reply::Bytes(noindex_manifest()));
    let (gateway, _) = recording_gateway_slots(replies, &[], STALLED_FILLS + 1).await;
    let filling: Vec<_> = held.iter().map(|&h| spawn_get(&gateway, h)).collect();
    tokio::time::timeout(Duration::from_secs(10), async {
        while gateway.manifest_buffer.available_permits() > MANIFEST_BUFFER_BYTES - STALLED_FILLS {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("each fill buffers its byte");
    let blob = alloy::hex::encode(BLOB);
    let (status, body) = tokio::time::timeout(Duration::from_secs(10), async {
        get(&gateway, &format!("/{blob}/")).await
    })
    .await
    .expect("trickling fills block no other manifest");
    assert_eq!(status, StatusCode::OK, "{body}");
    for task in filling {
        abort_held(task).await;
    }
}

/// A fill that would pass the buffer budget is refused as busy at once
/// instead of waiting, and the next fill runs once the budget frees.
#[tokio::test]
async fn a_spent_buffer_budget_fails_a_fill_fast() {
    let replies = HashMap::from([(BLOB, Reply::Bytes(noindex_manifest()))]);
    let (gateway, _) = recording_gateway_of(replies, &[]).await;
    let spent = u32::try_from(MANIFEST_BUFFER_BYTES - 1).unwrap();
    let taken = gateway.manifest_buffer.try_acquire_many(spent).unwrap();
    let blob = alloy::hex::encode(BLOB);
    assert_busy(&gateway, &format!("/{blob}/")).await;
    drop(taken);
    let (status, body) = get(&gateway, &format!("/{blob}/")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        gateway.manifest_buffer.available_permits(),
        MANIFEST_BUFFER_BYTES,
        "the fill gave its budget back"
    );
}

/// The flight map prunes the locks of finished fills as it grows, so it does
/// not keep one entry per hash ever filled.
#[tokio::test]
async fn the_fill_map_prunes_finished_fills() {
    let blobs = slot_blobs(PRUNE_FLOOR + 4);
    let replies = blobs
        .iter()
        .map(|&h| (h, Reply::Bytes(noindex_manifest())))
        .collect();
    let (gateway, _) = recording_gateway_of(replies, &[]).await;
    for &h in &blobs {
        let (status, body) = get(&gateway, &format!("/{}/", alloy::hex::encode(h))).await;
        assert_eq!(status, StatusCode::OK, "{body}");
    }
    let len = gateway.manifest_fills.len();
    assert!(len <= PRUNE_FLOOR, "{len}");
}

/// A public gateway on [`Recording`] that answers each blob in `replies`,
/// the caps its pulls record, and the directory its pointers live in.
async fn public_gateway_replying(
    replies: HashMap<[u8; 32], Reply>,
) -> (Arc<Gateway>, Log<u64>, tempfile::TempDir) {
    let caps = Log::default();
    let backend = Recording {
        caps: Arc::clone(&caps),
        size_caps: Arc::default(),
        ranges: Arc::default(),
        proofs: Arc::default(),
        replies,
        sizes: std::sync::Mutex::default(),
        proves: HashMap::new(),
    };
    let pointers_dir = tempfile::tempdir().unwrap();
    let public = public_with(pointers_dir.path());
    let sites = SiteDomain::Public {
        origin: "https://decdn.test".parse().unwrap(),
    };
    let gateway = test_gateway_in(backend, flags(&[]), sites, Some(public), 2).await;
    hold_capability(&gateway, 0);
    (gateway, caps, pointers_dir)
}

/// Requests that wait on a fill which fails upstream answer with its failure
/// instead of each pulling again in turn.
#[tokio::test]
async fn waiters_share_a_failed_fill() {
    let notice = Arc::new(tokio::sync::Notify::new());
    let replies = HashMap::from([(HELD, Reply::FailOn(Arc::clone(&notice)))]);
    let (gateway, caps, _pointers) = public_gateway_replying(replies).await;
    let host = gateway.sites.site_host(&Site {
        hash: HELD,
        namespace: None,
    });
    let requests: Vec<_> = (0..3)
        .map(|_| {
            let (gateway, host) = (Arc::clone(&gateway), host.clone());
            tokio::spawn(async move { send(&gateway, Method::GET, &host, "/", &[]).await.status })
        })
        .collect();
    pulls_reach(&caps, 1).await;
    fill_holders_reach(&gateway, (HELD, None), 3).await;
    notice.notify_one();
    for request in requests {
        let status = tokio::time::timeout(Duration::from_secs(10), request)
            .await
            .expect("every waiter answers")
            .unwrap();
        assert_eq!(status, StatusCode::BAD_GATEWAY);
    }
    assert_eq!(caps.lock().unwrap().len(), 1, "the waiters pulled nothing");
}

/// A request that comes after a fill failed pulls again, even while the
/// fill's lock lives on.
#[tokio::test]
async fn a_failure_is_not_shared_with_later_requests() {
    let (gateway, caps, _pointers) = public_gateway_replying(HashMap::new()).await;
    let host = gateway.sites.site_host(&Site {
        hash: HELD,
        namespace: None,
    });
    // Holds the entry alive, as an overlapping request would.
    let _lock = gateway.manifest_flight((HELD, None));
    for pulls in 1..=2 {
        let status = send(&gateway, Method::GET, &host, "/", &[]).await.status;
        assert_eq!(status, StatusCode::BAD_GATEWAY);
        assert_eq!(caps.lock().unwrap().len(), pulls, "each request pulls");
    }
}

/// A request routed through another namespace does not wait on a fill of the
/// same hash: the fill lock is per hash and namespace.
#[tokio::test]
async fn another_namespace_does_not_wait_on_a_fill() {
    let replies = HashMap::from([(HELD, Reply::Hold)]);
    let (gateway, caps, _pointers) = public_gateway_replying(replies).await;
    let spawn_in = |namespace| {
        let gateway = Arc::clone(&gateway);
        let host = gateway.sites.site_host(&Site {
            hash: HELD,
            namespace: Some(namespace),
        });
        tokio::spawn(async move { send(&gateway, Method::GET, &host, "/", &[]).await.status })
    };
    let first = spawn_in(7);
    pulls_reach(&caps, 1).await;
    let second = spawn_in(9);
    pulls_reach(&caps, 2).await;
    abort_held(first).await;
    abort_held(second).await;
}

/// The bytes the cache tests serve: text, so a response body reads as a
/// string, and longer than one chunk group.
fn cached_text() -> String {
    "cached bytes ".repeat(3_000)
}

/// A cache under `dir` holding `range` of `data` (`(0, len)` for all of it),
/// and the blob's hash.
async fn cache_holding(dir: &Path, data: &[u8], range: (u64, u64)) -> (CacheEngine, [u8; 32]) {
    let engine = CacheEngine::open(dir, Vec::new(), 0).await.unwrap();
    let root = admit(&engine, data, range).await;
    (engine, root)
}

/// Admit `range` of `data` (`(0, len)` for all of it) into `engine`, and
/// return the blob's hash.
async fn admit(engine: &CacheEngine, data: &[u8], range: (u64, u64)) -> [u8; 32] {
    let outboard =
        bao_tree::io::outboard::PreOrderMemOutboard::create(data, decdn_bao_range::IROH_BLOCK_SIZE);
    let root = *outboard.root.as_bytes();
    let total = u64::try_from(data.len()).unwrap();
    let aligned = decdn_bao_range::align_range(range.0, range.1, total).unwrap();
    let start = usize::try_from(aligned.fetch_start()).unwrap();
    let end = usize::try_from(aligned.fetch_end()).unwrap();
    let wire = decdn_bao_range::encode_verified_range(
        root,
        &aligned,
        &data[start..end],
        Bytes::from(outboard.data),
    )
    .unwrap();
    engine
        .admit_bao_stream(
            decdn_cache::Hash::from_bytes(root),
            aligned.chunk_ranges().clone(),
            total,
            wire.slice(8..),
            None,
        )
        .await
        .map_err(|(_, e)| e)
        .unwrap();
    root
}

/// A public gateway that can start no pull and holds no capability, serving
/// out of `cache`.
async fn cached_public_gateway(cache: CacheEngine, pointers_dir: &Path) -> Arc<Gateway> {
    let sites = SiteDomain::Public {
        origin: "https://decdn.test".parse().unwrap(),
    };
    let public = public_with(pointers_dir);
    test_gateway_cached(
        NoPulls,
        flags(&[]),
        sites,
        Some(public),
        slots(1),
        Some(cache),
    )
    .await
}

/// A blob the cache holds whole is served from it with its length, and with
/// no pull.
#[tokio::test]
async fn a_cached_blob_is_served_with_no_pull() {
    let dir = tempfile::tempdir().unwrap();
    let text = cached_text();
    let len = u64::try_from(text.len()).unwrap();
    let (cache, hash) = cache_holding(&dir.path().join("cache"), text.as_bytes(), (0, len)).await;
    let gateway = cached_public_gateway(cache, dir.path()).await;

    let path = format!("/{}", alloy::hex::encode(hash));
    let answer = request(&gateway, "decdn.test", &path, &[]).await;
    assert_eq!(answer.status, StatusCode::OK, "{}", answer.body);
    assert_eq!(answer.body, text);
    assert_eq!(
        answer.header(header::CONTENT_LENGTH),
        Some(len.to_string().as_str())
    );
    let counters = gateway.metrics.snapshot();
    assert_eq!(counters.cache_hits, 1);
    assert_eq!(counters.bytes_served, len);
}

/// A `Range` the cache holds is served from it as a 206, with its
/// `Content-Range`.
#[tokio::test]
async fn a_cached_range_is_served_from_the_cache() {
    let dir = tempfile::tempdir().unwrap();
    let text = cached_text();
    let len = u64::try_from(text.len()).unwrap();
    let (cache, hash) = cache_holding(&dir.path().join("cache"), text.as_bytes(), (0, len)).await;
    let gateway = cached_public_gateway(cache, dir.path()).await;

    let path = format!("/{}", alloy::hex::encode(hash));
    let range = [(header::RANGE.as_str(), "bytes=100-199")];
    let answer = request(&gateway, "decdn.test", &path, &range).await;
    assert_eq!(
        answer.status,
        StatusCode::PARTIAL_CONTENT,
        "{}",
        answer.body
    );
    assert_eq!(answer.body, text[100..200]);
    assert_eq!(
        answer.header(header::CONTENT_RANGE),
        Some(format!("bytes 100-199/{len}").as_str())
    );
    assert_eq!(gateway.metrics.snapshot().cache_hits, 1);
}

/// A cache entry that does not hold the bytes a request asks for is no hit:
/// the request goes to a pull.
#[tokio::test]
async fn a_partial_entry_that_misses_the_request_is_no_hit() {
    let dir = tempfile::tempdir().unwrap();
    let text = cached_text();
    let group = decdn_bao_range::CHUNK_GROUP_BYTES;
    let (cache, hash) = cache_holding(&dir.path().join("cache"), text.as_bytes(), (0, group)).await;
    let gateway = cached_public_gateway(cache, dir.path()).await;
    hold_capability(&gateway, 0);

    let path = format!("/{}", alloy::hex::encode(hash));
    let answer = request(&gateway, "decdn.test", &path, &[]).await;
    assert_eq!(answer.status, StatusCode::BAD_GATEWAY, "{}", answer.body);
    assert_eq!(gateway.metrics.snapshot().cache_hits, 0);
}

/// A public gateway with no capability that can pay still serves what the
/// cache holds whole; a blob the cache lacks gets the 503.
#[tokio::test]
async fn a_public_gateway_with_no_capability_serves_a_cached_blob() {
    let dir = tempfile::tempdir().unwrap();
    let text = cached_text();
    let len = u64::try_from(text.len()).unwrap();
    let (cache, hash) = cache_holding(&dir.path().join("cache"), text.as_bytes(), (0, len)).await;
    let gateway = cached_public_gateway(cache, dir.path()).await;

    let cached = format!("/{}", alloy::hex::encode(hash));
    let answer = request(&gateway, "decdn.test", &cached, &[]).await;
    assert_eq!(answer.status, StatusCode::OK, "{}", answer.body);
    assert_eq!(answer.body, text);

    let missing = format!("/{}", alloy::hex::encode(OTHER));
    let refused = request(&gateway, "decdn.test", &missing, &[]).await;
    assert_eq!(
        refused.status,
        StatusCode::SERVICE_UNAVAILABLE,
        "{}",
        refused.body
    );
    assert_eq!(gateway.metrics.snapshot().cache_hits, 1);
}

/// With no capability that can pay, a site's entry and its `/` come out of
/// the cache, manifest included: the manifest is read from the cache too, so
/// nothing pulls.
#[tokio::test]
async fn a_public_gateway_with_no_capability_serves_a_cached_site() {
    let dir = tempfile::tempdir().unwrap();
    let engine = CacheEngine::open(&dir.path().join("cache"), Vec::new(), 0)
        .await
        .unwrap();
    let text = cached_text();
    let page = b"<p>cached page</p>".to_vec();
    let text_hash = admit(&engine, text.as_bytes(), (0, text.len() as u64)).await;
    let page_hash = admit(&engine, &page, (0, page.len() as u64)).await;
    let manifest = serde_json::json!({"version": 1, "entries": [
        {"path": "a.txt", "hash": format_hash(text_hash), "size": text.len()},
        {"path": "index.html", "hash": format_hash(page_hash), "size": page.len()},
    ]})
    .to_string()
    .into_bytes();
    let bundle = admit(&engine, &manifest, (0, manifest.len() as u64)).await;
    let gateway = cached_public_gateway(engine, dir.path()).await;
    let host = gateway.sites.site_host(&Site {
        hash: bundle,
        namespace: None,
    });

    let entry = send(&gateway, Method::GET, &host, "/a.txt", &[]).await;
    assert_eq!(entry.status, StatusCode::OK, "{}", entry.body);
    assert_eq!(entry.body, text);
    let root = send(&gateway, Method::GET, &host, "/", &[]).await;
    assert_eq!(root.status, StatusCode::OK, "{}", root.body);
    assert_eq!(root.body.as_bytes(), page.as_slice());
    assert_eq!(gateway.metrics.snapshot().cache_hits, 2);
}

/// A loopback gateway that holds no capability still serves a blob the cache
/// holds whole, at no cost; a blob it lacks gets the 402.
#[tokio::test]
async fn a_gateway_with_no_capability_serves_a_cached_blob() {
    let dir = tempfile::tempdir().unwrap();
    let text = cached_text();
    let len = u64::try_from(text.len()).unwrap();
    let (cache, hash) = cache_holding(&dir.path().join("cache"), text.as_bytes(), (0, len)).await;
    let sites = SiteDomain::Loopback {
        listen: "127.0.0.1:8484".parse().unwrap(),
    };
    let gateway =
        test_gateway_cached(NoPulls, flags(&[]), sites, None, slots(1), Some(cache)).await;

    let (status, body) = get(&gateway, &format!("/{}", alloy::hex::encode(hash))).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body, text);
    assert_eq!(gateway.metrics.snapshot().cache_hits, 1);

    let (status, body) = get(&gateway, &format!("/{}", alloy::hex::encode(OTHER))).await;
    assert_eq!(status, StatusCode::PAYMENT_REQUIRED, "{body}");
    assert!(body.contains("no capability that can pay"), "{body}");
}

/// The hosts of a scope, as owned strings.
fn hosts(names: &[&str]) -> Option<Vec<String>> {
    (!names.is_empty()).then(|| names.iter().map(|&name| name.to_owned()).collect())
}

/// A capability scoped to a host pays for the requests that the pointer
/// serves there, and for nothing else: not the same bundle on its own site
/// host, not other content on the scoped host, not a blob on the bare host.
#[tokio::test]
async fn a_scoped_capability_pays_only_on_its_host() {
    let (gateway, _logs, site_host) =
        public_gateway_unpaid(HashMap::new(), HashMap::new(), flags(&[])).await;
    hold(
        &gateway,
        unsigned_pointer(7, BLOB, 1),
        Address::repeat_byte(7),
    );
    {
        let mut delegates = gateway.delegates();
        let signer = delegates.pending();
        delegates
            .register(
                grant(signer, 1, u64::MAX),
                RICH_POOL,
                hosts(&["7.decdn.test"]),
                Limits::default(),
            )
            .unwrap();
    }
    let served = request(&gateway, "7.decdn.test", "/a.txt", &[]).await;
    assert_eq!(served.status, StatusCode::OK, "{}", served.body);
    assert_eq!(served.body, "abc");
    let other = format!("/{}", alloy::hex::encode(OTHER));
    for (host, path) in [
        (site_host.as_str(), "/a.txt"),
        ("7.decdn.test", &*format!("/_decdn{other}")),
        ("decdn.test", other.as_str()),
    ] {
        let refused = request(&gateway, host, path, &[]).await;
        assert_eq!(
            refused.status,
            StatusCode::SERVICE_UNAVAILABLE,
            "{host}{path}: {}",
            refused.body
        );
    }
}

/// A custom host whose DNS record names namespace 7 serves 7's bundle as
/// `7.<host>` does, as a site, and a capability scoped to the custom host
/// pays for it. The API stays on the bare host: on a custom host its paths
/// are paths in the bundle.
#[tokio::test]
async fn a_custom_host_serves_the_namespace_its_dns_names() {
    let names = Names::of(&[("www.example.com", 7)]);
    let (gateway, _logs, _) = public_gateway_naming(Arc::clone(&names)).await;
    hold(
        &gateway,
        unsigned_pointer(7, BLOB, 1),
        Address::repeat_byte(7),
    );
    {
        let mut delegates = gateway.delegates();
        let signer = delegates.pending();
        delegates
            .register(
                grant(signer, 1, u64::MAX),
                RICH_POOL,
                hosts(&["www.example.com"]),
                Limits::default(),
            )
            .unwrap();
    }
    for host in ["www.example.com", "WWW.example.com:443"] {
        let entry = request(&gateway, host, "/a.txt", &[]).await;
        assert_eq!(entry.status, StatusCode::OK, "{host}: {}", entry.body);
        assert_eq!(entry.body, "abc");
        assert_eq!(entry.header(header::CONTENT_SECURITY_POLICY), None);
    }
    let index = request(&gateway, "www.example.com", "/", &[]).await;
    assert_eq!(index.body, "<p>hi</p>");
    let status = request(&gateway, "www.example.com", "/_status", &[]).await;
    assert_eq!(status.status, StatusCode::NOT_FOUND, "{}", status.body);
    assert_eq!(
        names.lookups.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "the answer is cached"
    );
}

/// A host outside the gateway's domain whose DNS names no namespace is
/// refused as an unknown host, and a namespace with no pointer answers 404
/// there as on `<ns>.<host>`.
#[tokio::test]
async fn a_custom_host_without_a_namespace_or_pointer_serves_nothing() {
    let (gateway, _logs, _) = public_gateway_naming(Names::of(&[("bare.example.com", 9)])).await;
    for host in ["other.example.com", "10.0.0.1", "localhost"] {
        let refused = request(&gateway, host, "/a.txt", &[]).await;
        assert_eq!(refused.status, StatusCode::FORBIDDEN, "{host}");
        assert_eq!(refused.body, "unknown Host\n");
    }
    let unpointed = request(&gateway, "bare.example.com", "/a.txt", &[]).await;
    assert_eq!(unpointed.status, StatusCode::NOT_FOUND);
    assert!(unpointed.body.contains("namespace 9"), "{}", unpointed.body);
}

/// `GET /_host?domain=` tells a TLS proxy which hosts to request a
/// certificate for: a custom host that names a namespace, on the bare host
/// only.
#[tokio::test]
async fn the_host_check_answers_for_custom_hosts_only() {
    let (gateway, _logs, site_host) =
        public_gateway_naming(Names::of(&[("www.example.com", 7)])).await;
    let named = request(&gateway, "decdn.test", "/_host?domain=WWW.example.com", &[]).await;
    assert_eq!(named.status, StatusCode::OK, "{}", named.body);
    let body: serde_json::Value = serde_json::from_str(&named.body).unwrap();
    assert_eq!(
        body,
        serde_json::json!({"host": "www.example.com", "namespace": 7})
    );
    for domain in [
        "other.example.com",
        "decdn.test",
        "7.decdn.test",
        &site_host,
    ] {
        let answer = request(
            &gateway,
            "decdn.test",
            &format!("/_host?domain={domain}"),
            &[],
        )
        .await;
        assert_eq!(answer.status, StatusCode::NOT_FOUND, "{domain}");
    }
    let unnamed = request(&gateway, "decdn.test", "/_host", &[]).await;
    assert_eq!(unnamed.status, StatusCode::BAD_REQUEST);
    let elsewhere = request(
        &gateway,
        "7.decdn.test",
        "/_host?domain=www.example.com",
        &[],
    )
    .await;
    assert_ne!(
        elsewhere.status,
        StatusCode::OK,
        "the check is the bare host's"
    );
}

/// Once strangers spend the custom host lookups, an unknown name gets 429 with
/// `Retry-After`, as a `Host` and in `/_host`, and a known host still serves.
#[tokio::test]
async fn an_unknown_host_past_the_lookup_budget_gets_429() {
    let (gateway, _logs, _site_host) =
        public_gateway_naming(Names::of(&[("www.example.com", 7)])).await;
    let known = "/_host?domain=www.example.com";
    let named = request(&gateway, "decdn.test", known, &[]).await;
    assert_eq!(named.status, StatusCode::OK, "{}", named.body);
    // The minute can turn once in the loop, so two budgets and one more
    // lookup are sure to pass one minute's budget.
    let tries = 2 * custom_host::LOOKUPS_PER_MINUTE + 1;
    for by_host in [true, false] {
        let mut spent = None;
        for n in 0..tries {
            let name = format!("h{n}-{by_host}.example.com");
            let answer = if by_host {
                request(&gateway, &name, "/", &[]).await
            } else {
                request(
                    &gateway,
                    "decdn.test",
                    &format!("/_host?domain={name}"),
                    &[],
                )
                .await
            };
            if answer.status == StatusCode::TOO_MANY_REQUESTS {
                spent = Some(answer);
                break;
            }
        }
        let spent = spent.unwrap();
        let retry: u64 = spent.header(header::RETRY_AFTER).unwrap().parse().unwrap();
        assert!((1..=60).contains(&retry), "{by_host}: {retry}");
    }
    let named = request(&gateway, "decdn.test", known, &[]).await;
    assert_eq!(named.status, StatusCode::OK, "{}", named.body);
}

/// With `--namespace 7`, the bare host serves namespace 7's bundle as
/// `7.<host>` does, as a site, and a capability scoped to both hosts pays
/// for it on each. A raw `/<hash>` there is a path inside the bundle, so it pulls no
/// other blob. The API keeps its `/_` paths, and the other hosts are
/// unchanged.
#[tokio::test]
async fn a_bare_host_namespace_serves_its_pointer_on_the_bare_host() {
    let (gateway, _logs, site_host) =
        public_gateway_serving(HashMap::new(), HashMap::new(), flags(&[]), Some(7)).await;
    hold(
        &gateway,
        unsigned_pointer(7, BLOB, 1),
        Address::repeat_byte(7),
    );
    {
        let mut delegates = gateway.delegates();
        let signer = delegates.pending();
        delegates
            .register(
                grant(signer, 1, u64::MAX),
                RICH_POOL,
                hosts(&["decdn.test", "7.decdn.test"]),
                Limits::default(),
            )
            .unwrap();
    }
    let entry = request(&gateway, "decdn.test", "/a.txt", &[]).await;
    assert_eq!(entry.status, StatusCode::OK, "{}", entry.body);
    assert_eq!(entry.body, "abc");
    // A site entry, not the bare host's sandboxed raw content.
    assert_eq!(entry.header(header::CONTENT_SECURITY_POLICY), None);
    let index = request(&gateway, "decdn.test", "/", &[]).await;
    assert_eq!(index.status, StatusCode::OK, "{}", index.body);
    assert_eq!(index.body, "<p>hi</p>");
    let head = send(&gateway, Method::HEAD, "decdn.test", "/a.txt", &[]).await;
    assert_eq!(head.status, StatusCode::OK);
    assert_eq!(head.header(header::CONTENT_LENGTH), Some("3"));
    let ranged = request(&gateway, "decdn.test", "/a.txt", &[("range", "bytes=1-")]).await;
    assert_eq!(
        ranged.status,
        StatusCode::PARTIAL_CONTENT,
        "{}",
        ranged.body
    );
    assert_eq!(ranged.body, "bc");

    let raw = request(
        &gateway,
        "decdn.test",
        &format!("/{}", alloy::hex::encode(OTHER)),
        &[],
    )
    .await;
    assert_eq!(raw.status, StatusCode::NOT_FOUND, "{}", raw.body);

    let status = request(&gateway, "decdn.test", "/_status", &[]).await;
    assert_eq!(status.status, StatusCode::OK, "{}", status.body);
    let pointer = send_body(&gateway, Method::PUT, "decdn.test", "/_pointer", "{}").await;
    assert_eq!(pointer.status, StatusCode::UNPROCESSABLE_ENTITY);

    let on_ns_host = request(&gateway, "7.decdn.test", "/a.txt", &[]).await;
    assert_eq!(on_ns_host.body, "abc");
    let on_site_host = request(&gateway, &site_host, "/a.txt", &[]).await;
    assert_eq!(
        on_site_host.status,
        StatusCode::SERVICE_UNAVAILABLE,
        "the scope pays on its hosts only"
    );
}

/// A routed custom host answers a path from its route: the routed blob,
/// typed by the path and paid by the capability scoped to the host. A path
/// with no route falls through to the pointer's bundle, and a routes root
/// that cannot be read answers 502.
#[tokio::test]
async fn a_routed_custom_host_serves_a_path_by_its_route() {
    let names = Names::records(&[(
        "www.example.com",
        "ns=7 routes=https://routes.example.net/www/".to_owned(),
    )]);
    let table = RouteTable::of(&[
        (
            "https://routes.example.net/www/media/note%201.txt",
            route_to(OTHER, None),
        ),
        (
            "https://routes.example.net/www/broken.txt",
            routes::Read::Fault,
        ),
    ]);
    let (gateway, _logs, _) =
        public_gateway_tuned(HashMap::new(), HashMap::new(), flags(&[]), |public| {
            Public {
                custom_hosts: custom_host::CustomHosts::new(names),
                routes: routes::Routes::new(table),
                ..public
            }
        })
        .await;
    hold(
        &gateway,
        unsigned_pointer(7, BLOB, 1),
        Address::repeat_byte(7),
    );
    {
        let mut delegates = gateway.delegates();
        let signer = delegates.pending();
        delegates
            .register(
                grant(signer, 1, u64::MAX),
                RICH_POOL,
                hosts(&["www.example.com"]),
                Limits::default(),
            )
            .unwrap();
    }
    let routed = request(&gateway, "www.example.com", "/media/note%201.txt", &[]).await;
    assert_eq!(routed.status, StatusCode::OK, "{}", routed.body);
    assert_eq!(routed.body, "other bytes");
    assert!(
        routed
            .header(header::CONTENT_TYPE)
            .is_some_and(|t| t.starts_with("text/plain")),
        "{:?}",
        routed.header(header::CONTENT_TYPE)
    );
    let head = send(
        &gateway,
        Method::HEAD,
        "www.example.com",
        "/media/note%201.txt",
        &[],
    )
    .await;
    assert_eq!(head.status, StatusCode::OK);
    let unrouted = request(&gateway, "www.example.com", "/a.txt", &[]).await;
    assert_eq!(unrouted.body, "abc", "a path with no route is the bundle's");
    let broken = request(&gateway, "www.example.com", "/broken.txt", &[]).await;
    assert_eq!(broken.status, StatusCode::BAD_GATEWAY, "{}", broken.body);
}

/// The `Cache-Control` of an answer.
fn cache_control_of(answer: &Answer) -> Option<&str> {
    answer.header(header::CACHE_CONTROL)
}

/// The header of a hash that fixes the answer.
const FOR_GOOD: Option<&str> = Some("public, max-age=31536000, immutable");

/// The header of an answer that nothing may keep.
const NOT_KEPT: Option<&str> = Some("no-store");

/// A routed path returns its route's `Cache-Control` unchanged for `GET`,
/// `HEAD` and a range, and none when the route has none. An error answer and
/// a path that the pointer serves carry none.
#[tokio::test]
async fn a_routed_path_returns_its_routes_cache_control() {
    const VALUE: &str = "public,  max-age=86400, s-maxage=60, x=\"y\"";
    let host = "www.example.com";
    let names = Names::records(&[(
        host,
        "ns=7 routes=https://routes.example.net/www".to_owned(),
    )]);
    let url = |path: &str| format!("https://routes.example.net/www/{path}");
    let (set, plain, gone, broken) = (
        url("set.txt"),
        url("plain.txt"),
        url("gone.txt"),
        url("broken.txt"),
    );
    let table = RouteTable::of(&[
        (&set, route_to(OTHER, Some(VALUE))),
        (&plain, route_to(OTHER, None)),
        (&gone, route_to([0x77; 32], Some(VALUE))),
        (&broken, routes::Read::Fault),
    ]);
    let sizes = HashMap::from([(OTHER, 11)]);
    let (gateway, _logs, _) =
        public_gateway_tuned(sizes, HashMap::new(), flags(&[]), |public| Public {
            custom_hosts: custom_host::CustomHosts::new(names),
            routes: routes::Routes::new(table),
            ..public
        })
        .await;
    hold(
        &gateway,
        unsigned_pointer(7, BLOB, 1),
        Address::repeat_byte(7),
    );
    hold_capability(&gateway, 0);

    let get = request(&gateway, host, "/set.txt", &[]).await;
    assert_eq!(
        (get.status, get.body.as_str()),
        (StatusCode::OK, "other bytes")
    );
    assert_eq!(cache_control_of(&get), Some(VALUE));
    let head = send(&gateway, Method::HEAD, host, "/set.txt", &[]).await;
    assert_eq!(head.status, StatusCode::OK);
    assert_eq!(cache_control_of(&head), Some(VALUE));
    let ranged = request(&gateway, host, "/set.txt", &[("range", "bytes=1-3")]).await;
    assert_eq!(
        ranged.status,
        StatusCode::PARTIAL_CONTENT,
        "{}",
        ranged.body
    );
    assert_eq!(cache_control_of(&ranged), Some(VALUE));

    for (path, range, status) in [
        ("/plain.txt", "", StatusCode::OK),
        ("/a.txt", "", StatusCode::OK),
        ("/set.txt", "bytes=99-", StatusCode::RANGE_NOT_SATISFIABLE),
        ("/broken.txt", "", StatusCode::BAD_GATEWAY),
        ("/none.txt", "", StatusCode::NOT_FOUND),
    ] {
        let answer = request(&gateway, host, path, &[("range", range)]).await;
        assert_eq!(answer.status, status, "{path}: {}", answer.body);
        assert_eq!(cache_control_of(&answer), None, "{path}");
    }
    let gone = request(&gateway, host, "/gone.txt", &[]).await;
    assert!(!gone.status.is_success(), "{}", gone.status);
    assert_eq!(cache_control_of(&gone), None);
}

/// A raw blob on every host, and a file that a public site host serves as it
/// is, are fixed by their hash. A pointer path is not. No error answer is.
#[tokio::test]
async fn an_answer_that_a_hash_fixes_is_immutable() {
    let sizes = HashMap::from([(OTHER, 11)]);
    let (gateway, _logs, site_host) = public_gateway_sized(sizes).await;
    hold(
        &gateway,
        unsigned_pointer(7, BLOB, 1),
        Address::repeat_byte(7),
    );
    let blob = alloy::hex::encode(OTHER);
    let raw = format!("/{blob}");
    let inner = format!("/_decdn/{blob}");
    let hinted = format!("/{blob}?ns=7");
    for (host, path) in [
        ("decdn.test", raw.as_str()),
        ("decdn.test", &hinted),
        (&site_host, &inner),
        ("7.decdn.test", &inner),
        (&site_host, "/a.txt"),
        (&site_host, "/empty.txt"),
    ] {
        let get = request(&gateway, host, path, &[]).await;
        assert_eq!(get.status, StatusCode::OK, "{host}{path}: {}", get.body);
        assert_eq!(cache_control_of(&get), FOR_GOOD, "{host}{path}");
        let head = send(&gateway, Method::HEAD, host, path, &[]).await;
        assert_eq!(head.status, StatusCode::OK, "HEAD {host}{path}");
        assert_eq!(cache_control_of(&head), FOR_GOOD, "HEAD {host}{path}");
    }
    let ranged = request(&gateway, "decdn.test", &raw, &[("range", "bytes=1-3")]).await;
    assert_eq!(ranged.status, StatusCode::PARTIAL_CONTENT);
    assert_eq!(cache_control_of(&ranged), FOR_GOOD);

    let absent = format!("/{}", alloy::hex::encode([0x77; 32]));
    for (host, path, headers) in [
        ("7.decdn.test", "/a.txt", &[][..]),
        ("7.decdn.test", "/", &[]),
        (&site_host, "/none.txt", &[]),
        (&site_host, "/a.txt", &[("range", "bytes=99-")]),
        ("decdn.test", &absent, &[]),
        ("decdn.test", "/nonsense", &[]),
        ("decdn.test", "/", &[]),
    ] {
        let answer = request(&gateway, host, path, headers).await;
        assert_eq!(cache_control_of(&answer), None, "{host}{path}");
    }
}

/// A URL that names a bundle or an entry by a hash path answers by who asks,
/// so nothing on the way may keep any answer it gives: the bytes, the
/// redirect, the bundle's own 404 page or a refusal.
#[tokio::test]
async fn no_cache_may_keep_an_answer_under_a_bundles_hash_path() {
    let manifest = serde_json::json!({"version": 1, "entries": [
        {"path": "404.html", "hash": format_hash(PAGE)},
        {"path": "a.txt", "hash": format_hash(ENTRY), "size": 3},
    ]});
    let replies = HashMap::from([
        (BLOB, Reply::Bytes(noindex_manifest())),
        (NOINDEX, Reply::Bytes(manifest.to_string().into_bytes())),
        (PAGE, Reply::Bytes(b"<p>gone</p>".to_vec())),
        (ENTRY, Reply::Bytes(b"abc".to_vec())),
    ]);
    let (gateway, _logs, site_host) = public_gateway_answering(
        replies,
        HashMap::new(),
        HashMap::new(),
        flags(&[]),
        |public| public,
    )
    .await;
    hold_capability(&gateway, 0);
    hold(
        &gateway,
        unsigned_pointer(7, BLOB, 1),
        Address::repeat_byte(7),
    );
    let other = alloy::hex::encode(NOINDEX);
    let ranged = [SAME_ORIGIN, &[("range", "bytes=1-")]].concat();
    for host in [site_host.as_str(), "7.decdn.test"] {
        for (path, headers, status) in [
            ("", SAME_ORIGIN, StatusCode::OK),
            ("a.txt", SAME_ORIGIN, StatusCode::OK),
            ("a.txt", &ranged, StatusCode::PARTIAL_CONTENT),
            ("none", SAME_ORIGIN, StatusCode::NOT_FOUND),
            ("", CLICK, StatusCode::FOUND),
            ("a.txt", CLICK, StatusCode::FOUND),
        ] {
            let path = format!("/_decdn/{other}/{path}");
            let answer = request(&gateway, host, &path, headers).await;
            assert_eq!(answer.status, status, "{host}{path}: {}", answer.body);
            assert_eq!(cache_control_of(&answer), NOT_KEPT, "{host}{path}");
        }
    }
    for host in [site_host.as_str(), "7.decdn.test", "decdn.test"] {
        let under = if host == "decdn.test" { "" } else { "/_decdn" };
        let path = format!("{under}/{other}/a.txt");
        let head = send(&gateway, Method::HEAD, host, &path, &[]).await;
        assert_eq!(head.status, StatusCode::FOUND, "HEAD {host}{path}");
        assert_eq!(cache_control_of(&head), NOT_KEPT, "HEAD {host}{path}");
    }
    let bare = request(&gateway, "decdn.test", &format!("/{other}/a.txt"), &[]).await;
    assert_eq!(bare.status, StatusCode::FOUND);
    assert_eq!(cache_control_of(&bare), NOT_KEPT);
}

/// The gateway writes part of a site's HTML and CSS, and all of a listing. The
/// hash in the host does not fix that output, so none of it is immutable.
#[tokio::test]
async fn site_content_the_gateway_writes_is_not_immutable() {
    let manifest = serde_json::json!({"version": 1, "entries": [
        {"path": "index.html", "hash": format_hash(PAGE)},
        {"path": "site.css", "hash": format_hash(STYLE)},
        {"path": "a.txt", "hash": format_hash(ENTRY), "size": 3},
    ]});
    let replies = HashMap::from([
        (BLOB, Reply::Bytes(manifest.to_string().into_bytes())),
        (PAGE, Reply::Bytes(b"<p>hi</p>".to_vec())),
        (STYLE, Reply::Bytes(b"p { color: red }".to_vec())),
        (ENTRY, Reply::Bytes(b"abc".to_vec())),
        (NOINDEX, Reply::Bytes(noindex_manifest())),
    ]);
    let (gateway, _logs, site_host) = public_gateway_answering(
        replies,
        HashMap::new(),
        HashMap::new(),
        flags(&[]),
        |public| public,
    )
    .await;
    hold_capability(&gateway, 0);
    let listed = gateway.sites.site_host(&Site {
        hash: NOINDEX,
        namespace: None,
    });
    for (host, path, kept) in [
        (&site_host, "/", None),
        (&site_host, "/index.html", None),
        (&site_host, "/site.css", None),
        (&listed, "/", None),
        (&site_host, "/a.txt", FOR_GOOD),
        (&listed, "/a%20b.txt", FOR_GOOD),
    ] {
        for method in [Method::GET, Method::HEAD] {
            let answer = send(&gateway, method.clone(), host, path, &[]).await;
            assert_eq!(answer.status, StatusCode::OK, "{method} {host}{path}");
            assert_eq!(cache_control_of(&answer), kept, "{method} {host}{path}");
        }
    }
}

/// A loopback site host asks before a page on another site opens it, so its
/// answers depend on who asks: a browser that kept a file would open it
/// without the question. A raw blob there runs nothing, and is kept.
#[tokio::test]
async fn a_loopback_site_page_is_not_immutable() {
    let (gateway, host) = site_gateway().await;
    for path in ["/", "/feed.rss"] {
        let page = request(&gateway, &host, path, TYPED).await;
        assert_eq!(page.status, StatusCode::OK, "{path}: {}", page.body);
        assert_eq!(cache_control_of(&page), None, "{path}");
    }
    let inner = format!("/_decdn/{}", alloy::hex::encode(OTHER));
    let blob = request(&gateway, &host, &inner, SAME_ORIGIN).await;
    assert_eq!(blob.status, StatusCode::OK, "{}", blob.body);
    assert_eq!(cache_control_of(&blob), FOR_GOOD);
}

/// A route pays only with a capability scoped to its host or unscoped: one
/// scoped to another host does not pay for it.
#[tokio::test]
async fn a_route_is_not_paid_by_another_hosts_scope() {
    let names = Names::records(&[(
        "www.example.com",
        "ns=7 routes=https://routes.example.net/www".to_owned(),
    )]);
    let table = RouteTable::of(&[(
        "https://routes.example.net/www/x.txt",
        route_to(OTHER, None),
    )]);
    let (gateway, _logs, _) =
        public_gateway_tuned(HashMap::new(), HashMap::new(), flags(&[]), |public| {
            Public {
                custom_hosts: custom_host::CustomHosts::new(names),
                routes: routes::Routes::new(table),
                ..public
            }
        })
        .await;
    {
        let mut delegates = gateway.delegates();
        let signer = delegates.pending();
        delegates
            .register(
                grant(signer, 1, u64::MAX),
                RICH_POOL,
                hosts(&["other.example.com"]),
                Limits::default(),
            )
            .unwrap();
    }
    let refused = request(&gateway, "www.example.com", "/x.txt", &[]).await;
    assert_eq!(
        refused.status,
        StatusCode::SERVICE_UNAVAILABLE,
        "{}",
        refused.body
    );
}

/// A bare host whose namespace has no pointer answers 404 on content paths,
/// and its preflight admits a ranged read there and a JSON `PUT /_pointer`.
#[tokio::test]
async fn a_bare_host_namespace_without_a_pointer_is_not_found() {
    let (gateway, _logs, _) =
        public_gateway_serving(HashMap::new(), HashMap::new(), flags(&[]), Some(7)).await;
    for path in ["/", "/a.txt"] {
        let answer = request(&gateway, "decdn.test", path, &[]).await;
        assert_eq!(answer.status, StatusCode::NOT_FOUND, "{path}");
        assert!(answer.body.contains("namespace 7"), "{}", answer.body);
    }
    let content = send(&gateway, Method::OPTIONS, "decdn.test", "/a.txt", &[]).await;
    assert_eq!(
        content.header(header::ACCESS_CONTROL_ALLOW_METHODS),
        Some("GET, HEAD")
    );
    let api = send(&gateway, Method::OPTIONS, "decdn.test", "/_pointer", &[]).await;
    assert_eq!(
        api.header(header::ACCESS_CONTROL_ALLOW_METHODS),
        Some("PUT")
    );
}

/// A stored pointer names the URL its namespace serves at: the bare origin
/// for the gateway's `--namespace`, `<ns>.<host>` for any other.
#[tokio::test]
async fn a_pointer_url_names_the_bare_origin_for_the_bare_host_namespace() {
    let (gateway, _logs, _) =
        public_gateway_serving(HashMap::new(), HashMap::new(), flags(&[]), Some(7)).await;
    let public = gateway.public.as_ref().unwrap();
    assert_eq!(gateway.namespace_url(public, 7), "https://decdn.test/");
    assert_eq!(gateway.namespace_url(public, 8), "https://8.decdn.test/");
}

/// A loopback gateway answers only its user's own clients, who hold its
/// capabilities, so it ignores scopes: a capability scoped to any host pays
/// for a raw blob, with or without `?ns=`, and for a site's entries.
#[tokio::test]
async fn a_loopback_gateway_pays_with_a_scoped_capability_for_anything() {
    let (gateway, host) = site_gateway().await;
    {
        let mut delegates = gateway.delegates();
        for key in delegates.lanes() {
            delegates.retire(&key);
        }
        let signer = delegates.pending();
        delegates
            .register(
                grant(signer, 1, u64::MAX),
                RICH_POOL,
                hosts(&["www.example.com"]),
                Limits::default(),
            )
            .unwrap();
    }
    let other = alloy::hex::encode(OTHER);
    for path in [format!("/{other}?ns=7"), format!("/{other}")] {
        let served = request(&gateway, "127.0.0.1:8484", &path, &[]).await;
        assert_eq!(
            (served.status, served.body.as_str()),
            (StatusCode::OK, "other bytes"),
            "{path}"
        );
    }
    for site in [format!("7-{host}"), host.clone()] {
        let served = request(&gateway, &site, "/css/site.css", SAME_ORIGIN).await;
        assert_eq!(served.status, StatusCode::OK, "{site}: {}", served.body);
    }
}

/// A link on another site opens content on a loopback gateway: a top-level
/// navigation passes the browser gate from anywhere.
#[tokio::test]
async fn a_link_on_another_site_opens_loopback_content() {
    let (gateway, _) = site_gateway().await;
    let other = alloy::hex::encode(OTHER);
    let navigation = [
        ("sec-fetch-site", "cross-site"),
        ("sec-fetch-mode", "navigate"),
        ("sec-fetch-dest", "document"),
        ("user-agent", "Mozilla/5.0 (X11; Linux x86_64)"),
    ];
    let opened = request(
        &gateway,
        "127.0.0.1:8484",
        &format!("/{other}"),
        &navigation,
    )
    .await;
    assert_eq!(
        (opened.status, opened.body.as_str()),
        (StatusCode::OK, "other bytes")
    );
}

/// A capability signed by a pool owner, issued to the gateway's pending key.
async fn signed_grant(gateway: &Arc<Gateway>, owner: &PrivateKeySigner) -> CapabilityGrant {
    let key = pending_address(gateway).await;
    let capability = decdn_incentive::Capability {
        signer: key,
        spending_cap: 1_000,
        pool_id: alloy::primitives::B256::repeat_byte(1),
        expiry: now_secs() + 86_400,
    };
    let signed = capability.sign(owner, &TEST_POOL.voucher_domain()).unwrap();
    CapabilityGrant::from_signed_capability(&signed)
}

/// `PUT /_capability` with `grant` and the JSON `terms`: the status and body.
async fn put_terms(
    gateway: &Arc<Gateway>,
    grant: &CapabilityGrant,
    terms: serde_json::Value,
) -> (StatusCode, String) {
    let body = serde_json::json!({ "capability": grant.to_token(), "terms": terms }).to_string();
    let (status, _, body) = exchange(gateway, Method::PUT, "/_capability", &[], &body).await;
    (status, body)
}

/// The terms name any request or at least one host, each a lowercase DNS
/// name, and are signed by the key that signed the capability; all are
/// checked before the chain is read. Terms that pass reach the chain read,
/// which this gateway cannot make.
#[tokio::test]
async fn the_terms_are_checked_before_the_chain_is_read() {
    let gateway = test_gateway().await;
    let owner = PrivateKeySigner::random();
    let grant = signed_grant(&gateway, &owner).await;
    let domain = terms_domain(TEST_POOL.chain_id, TEST_POOL.payment_pool);
    let limits = Limits {
        max_blob_mb: Some(64),
        challenge_above_mb: None,
    };
    let sign = |by: &PrivateKeySigner, hosts: Hosts| {
        SignedTerms::sign(by, hash_of(&grant), hosts, limits, &domain).unwrap()
    };
    let www = || Hosts::Named(vec!["www.example.com".to_owned()]);

    let empty = serde_json::json!({ "hosts": [], "signature": "0x00" });
    let (status, body) = put_terms(&gateway, &grant, empty).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert!(body.contains("at least one host"), "{body}");

    for bad in ["WWW.example.com", "www.example.com:443", "10.0.0.1"] {
        let terms = serde_json::json!({ "hosts": [bad], "signature": "0x00" });
        let (status, body) = put_terms(&gateway, &grant, terms).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{bad}: {body}");
        assert!(body.contains("lowercase DNS name"), "{body}");
    }

    // Terms the capability's own key signed, with one of them changed since,
    // or for another capability of the same key and pool, are refused as
    // another key's are.
    let mut earlier = grant.clone();
    earlier.expiry -= 1;
    let earlier =
        SignedTerms::sign(&owner, hash_of(&earlier), Hosts::Any, limits, &domain).unwrap();
    let mut widened = sign(&owner, www());
    widened.hosts = Hosts::Any;
    let mut raised = sign(&owner, www());
    raised.max_blob_mb = None;
    let foreign = sign(&PrivateKeySigner::random(), Hosts::Any);
    for terms in [foreign, widened, raised, earlier] {
        let (status, body) = put_terms(&gateway, &grant, serde_json::json!(terms)).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
        assert!(
            body.contains("not signed by the key that signed the capability"),
            "{body}"
        );
    }

    for hosts in [www(), Hosts::Any] {
        let terms = serde_json::json!(sign(&owner, hosts));
        let (status, body) = put_terms(&gateway, &grant, terms).await;
        assert_eq!(status, StatusCode::BAD_GATEWAY, "{body}");
    }
}

/// A loopback gateway on `backend` whose payment chain answers at `rpc_url`.
async fn gateway_on_chain(rpc_url: &str, backend: impl worker::Backend) -> Arc<Gateway> {
    let sites = SiteDomain::Loopback {
        listen: "127.0.0.1:8484".parse().unwrap(),
    };
    test_gateway_on(rpc_url, backend, flags(&[]), sites, None, slots(1), None).await
}

/// A capability from pool `pool` (every byte `pool`) to `signer` that `owner`
/// signed, and terms it signed for any request.
fn signed_any(
    owner: &PrivateKeySigner,
    signer: Address,
    pool: u8,
) -> (CapabilityGrant, serde_json::Value) {
    let pool_id = alloy::primitives::B256::repeat_byte(pool);
    let capability = decdn_incentive::Capability {
        signer,
        spending_cap: 1_000,
        pool_id,
        expiry: now_secs() + 86_400,
    };
    let token = capability.sign(owner, &TEST_POOL.voucher_domain()).unwrap();
    let grant = CapabilityGrant::from_signed_capability(&token);
    let domain = terms_domain(TEST_POOL.chain_id, TEST_POOL.payment_pool);
    let limits = Limits::default();
    let terms = SignedTerms::sign(owner, hash_of(&grant), Hosts::Any, limits, &domain).unwrap();
    (grant, serde_json::to_value(terms).unwrap())
}

/// A pool registers a capability only when its balance covers the
/// capability's share above the reserve, on a loopback gateway too, and the
/// refusal names what is missing.
#[tokio::test]
async fn a_pool_registers_no_capability_its_balance_does_not_cover() {
    let owner = PrivateKeySigner::random();
    let id = alloy::primitives::B256::repeat_byte;
    let pools = [(id(1), 1_099_999), (id(2), 1_100_000), (id(3), 0)];
    let chain = Chain::holding(owner.address(), &pools).serve().await;
    let gateway = gateway_on_chain(&chain.uri(), NoPulls).await;
    let key = pending_address(&gateway).await;
    let (short, terms) = signed_any(&owner, key, 1);
    let (status, body) = put_terms(&gateway, &short, terms).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    for part in ["1.099999 USDC left", "needs 1.100000", "add 0.000001 USDC"] {
        assert!(body.contains(part), "{body}");
    }
    let (spent, terms) = signed_any(&owner, key, 3);
    let (status, body) = put_terms(&gateway, &spent, terms).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert!(body.contains("cannot pay"), "{body}");
    assert_eq!(pending_address(&gateway).await, key, "no key was claimed");
    let (enough, terms) = signed_any(&owner, key, 2);
    let (status, body) = put_terms(&gateway, &enough, terms).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
}

/// Two registrations that read a pool with one place left at the same time
/// take it once.
#[tokio::test]
async fn concurrent_registrations_take_a_pools_last_place_once() {
    let owner = PrivateKeySigner::random();
    let id = alloy::primitives::B256::repeat_byte(1);
    let mut chain = Chain::holding(owner.address(), &[(id, 1_100_000)]);
    chain.delay = Duration::from_millis(200);
    let chain = chain.serve().await;
    let gateway = gateway_on_chain(&chain.uri(), NoPulls).await;
    // Each key holds a capability from a pool of its own.
    let keys = [8, 9].map(|pool| hold_capability(&gateway, pool));
    let [a, b] = keys.map(|key| {
        let gateway = Arc::clone(&gateway);
        let (grant, terms) = signed_any(&owner, key, 1);
        async move { put_terms(&gateway, &grant, terms).await }
    });
    let (a, b) = tokio::join!(a, b);
    let mut statuses = [a.0, b.0];
    statuses.sort();
    assert_eq!(
        statuses,
        [StatusCode::CREATED, StatusCode::UNPROCESSABLE_ENTITY],
        "{a:?} {b:?}"
    );
}

/// A failed pull that finds its pool short on-chain drops every capability of
/// that pool, and no other pool's.
#[tokio::test]
async fn a_short_pool_loses_every_capability_at_one_failed_pull() {
    let owner = PrivateKeySigner::random();
    let id = alloy::primitives::B256::repeat_byte;
    let pools = [(id(1), 1_050_000), (id(2), 2_000_000)];
    let chain = Chain::holding(owner.address(), &pools).serve().await;
    let backend = Recording::replying(HashMap::from([(BLOB, Reply::Funding)]));
    let gateway = gateway_on_chain(&chain.uri(), backend).await;
    let mut held = Vec::new();
    for pool in [1, 1, 2] {
        let mut delegates = gateway.delegates();
        let signer = delegates.pending();
        let (grant, _) = signed_any(&owner, signer, pool);
        delegates
            .register(grant, RICH_POOL, None, Limits::default())
            .unwrap();
        held.push((TEST_POOL, id(pool), signer));
    }
    let (status, _) = get(&gateway, &format!("/{}", alloy::hex::encode(BLOB))).await;
    assert_eq!(status, StatusCode::PAYMENT_REQUIRED);
    assert_eq!(gateway.delegates().lanes(), [held[2]]);
    let reads = chain.received_requests().await.unwrap().len();
    assert_eq!(
        reads, 3,
        "the pool of each payer once, and one registration"
    );
}

/// Register a capability that `owner` signed from `pool` to the pending key,
/// and return its key.
fn hold_signed(gateway: &Gateway, owner: &PrivateKeySigner, pool: u8) -> DelegateKey {
    let mut delegates = gateway.delegates();
    let signer = delegates.pending();
    let (grant, _) = signed_any(owner, signer, pool);
    let key = (TEST_POOL, grant.pool_id, signer);
    delegates
        .register(grant, RICH_POOL, None, Limits::default())
        .unwrap();
    key
}

/// The capabilities `gateway` holds, in key order.
fn held_now(gateway: &Gateway) -> Vec<DelegateKey> {
    let mut lanes = gateway.delegates().lanes();
    lanes.sort();
    lanes
}

/// While the gateway serves, it reads each pool it holds a capability from
/// once per interval, and drops the capabilities of those that are short or
/// closed, with no request. A pool that still covers one capability keeps all
/// it has, and one the chain does not know keeps its own. The reads end with
/// the gateway.
#[tokio::test]
async fn a_serving_gateway_drops_the_capabilities_of_short_pools() {
    use decdn_incentive::payment_pool::PaymentPool::Status;
    let owner = PrivateKeySigner::random();
    let id = alloy::primitives::B256::repeat_byte;
    let pools = [(id(1), 1_099_999), (id(2), 1_100_000), (id(3), 9_000_000)];
    let mut chain = Chain::holding(owner.address(), &pools);
    chain.pools.get_mut(&id(3)).unwrap().status = Status::Closing;
    let chain = chain.serve().await;
    let gateway = gateway_on_chain(&chain.uri(), NoPulls).await;
    let held: Vec<_> = [1, 1, 2, 2, 3, 4]
        .into_iter()
        .map(|pool| hold_signed(&gateway, &owner, pool))
        .collect();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let serving = {
        let gateway = Arc::clone(&gateway);
        tokio::spawn(async move {
            serve(&gateway, &listener, async {
                let _ = stopped.await;
            })
            .await;
        })
    };
    // Let the gateway start its wait, then end it.
    let pass = || async {
        tokio::time::sleep(Duration::from_millis(50)).await;
        tokio::time::pause();
        tokio::time::advance(POOL_CHECK_INTERVAL).await;
        tokio::time::resume();
    };
    let reads = || async { chain.received_requests().await.unwrap().len() };
    assert_eq!(reads().await, 0);
    pass().await;
    let mut kept = vec![held[2], held[3], held[5]];
    kept.sort();
    tokio::time::timeout(Duration::from_secs(10), async {
        while held_now(&gateway) != kept {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(reads().await, 4, "one read for each pool");
    pass().await;
    tokio::time::timeout(Duration::from_secs(10), async {
        while reads().await < 6 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    stop.send(()).unwrap();
    serving.await.unwrap();
    assert_eq!(Arc::strong_count(&gateway), 1, "no check is left");
    assert_eq!(reads().await, 6);
    assert_eq!(held_now(&gateway), kept);
}

/// A capability that registers while its pool is read stays, in a pass over
/// the pools and after a failed pull: the read does not show its balance.
#[tokio::test]
async fn a_capability_registered_during_the_read_of_its_pool_stays() {
    let owner = PrivateKeySigner::random();
    let id = alloy::primitives::B256::repeat_byte(1);
    for failed_pull in [false, true] {
        let chain = Chain::holding(owner.address(), &[(id, 1_000_000)])
            .serve_held()
            .await;
        let gateway = gateway_on_chain(&chain.url, NoPulls).await;
        let first = hold_signed(&gateway, &owner, 1);
        let (paying, _) = gateway.delegates().paying(Select::Every, &[]).unwrap();
        let read = async {
            if failed_pull {
                let mut tried = Vec::new();
                assert!(gateway.next_pays(&paying, None, false, &mut tried).await);
            } else {
                gateway.check_pools(&gateway.chain.payment_pools[0]).await;
            }
        };
        let ((), later) = tokio::join!(read, async {
            chain.arrived(1).await;
            assert_eq!(gateway.delegates().lanes(), [first]);
            let later = hold_signed(&gateway, &owner, 1);
            chain.answer();
            later
        });
        assert_eq!(gateway.delegates().lanes(), [later], "{failed_pull}");
    }
}

/// A short pool loses its capabilities when its own read answers, while the
/// read of another pool on the contract still hangs.
#[tokio::test]
async fn a_short_pool_waits_for_no_other_read() {
    let owner = PrivateKeySigner::random();
    let id = alloy::primitives::B256::repeat_byte;
    let pools = [(id(1), 1_000_000), (id(2), 1_000_000)];
    let chain = Chain::holding(owner.address(), &pools).serve_held().await;
    let gateway = gateway_on_chain(&chain.url, NoPulls).await;
    for pool in [1, 2] {
        hold_signed(&gateway, &owner, pool);
    }
    tokio::join!(
        gateway.check_pools(&gateway.chain.payment_pools[0]),
        async {
            chain.arrived(2).await;
            chain.answer_one();
            tokio::time::timeout(Duration::from_secs(10), async {
                while held_now(&gateway).len() > 1 {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("the answered read waits for the other");
            chain.answer();
        }
    );
    assert_eq!(held_now(&gateway), []);
}

/// A contract whose reads time out delays no check of another: each contract
/// waits its own interval.
#[tokio::test]
async fn a_slow_contract_delays_no_check_of_another() {
    let owner = PrivateKeySigner::random();
    let id = alloy::primitives::B256::repeat_byte(1);
    let slow = Chain::holding(owner.address(), &[(id, 2_000_000)])
        .serve_held()
        .await;
    let well = Chain::holding(owner.address(), &[(id, 2_000_000)])
        .serve()
        .await;
    let mut gateway = gateway_on_chain(&slow.url, NoPulls).await;
    let other = Deployment {
        chain_id: TEST_POOL.chain_id + 1,
        payment_pool: Address::repeat_byte(0x77),
    };
    let pools = &mut Arc::get_mut(&mut gateway).unwrap().chain.payment_pools;
    pools.push(decdn_client::session::PaymentPoolChain {
        rpc_url: well.uri(),
        deployment: other,
    });
    hold_signed(&gateway, &owner, 1);
    {
        let mut delegates = gateway.delegates();
        let signer = delegates.pending();
        let matched = MatchedPool {
            deployment: other,
            ..RICH_POOL
        };
        let held = grant(signer, 1, u64::MAX);
        delegates
            .register(held, matched, None, Limits::default())
            .unwrap();
    }
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let serving = {
        let gateway = Arc::clone(&gateway);
        tokio::spawn(async move {
            serve(&gateway, &listener, async {
                let _ = stopped.await;
            })
            .await;
        })
    };
    for pass in 1..=2 {
        // Let the waits start, then end them. The second end is also past the
        // time the slow contract's read has.
        tokio::time::sleep(Duration::from_millis(50)).await;
        tokio::time::pause();
        tokio::time::advance(POOL_CHECK_INTERVAL).await;
        tokio::time::resume();
        slow.arrived(1).await;
        tokio::time::timeout(Duration::from_secs(10), async {
            while well.received_requests().await.unwrap().len() < pass {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the slow contract's reads delay the other contract's check");
    }
    stop.send(()).unwrap();
    serving.await.unwrap();
}

/// A pass reads each pool on its own contract, one pool id on two contracts
/// included.
#[tokio::test]
async fn a_pass_checks_each_contract_by_itself() {
    let owner = PrivateKeySigner::random();
    let id = alloy::primitives::B256::repeat_byte;
    let short_first = [(id(1), 1_000_000), (id(2), 2_000_000)];
    let here = Chain::holding(owner.address(), &short_first)
        .serve_held()
        .await;
    let short_second = [(id(1), 2_000_000), (id(2), 1_000_000)];
    let there = Chain::holding(owner.address(), &short_second).serve().await;
    let other = Deployment {
        chain_id: TEST_POOL.chain_id + 1,
        payment_pool: Address::repeat_byte(0x77),
    };
    let mut gateway = gateway_on_chain(&here.url, NoPulls).await;
    let pools = &mut Arc::get_mut(&mut gateway).unwrap().chain.payment_pools;
    pools.push(decdn_client::session::PaymentPoolChain {
        rpc_url: there.uri(),
        deployment: other,
    });
    let register = |deployment, pool| {
        let mut delegates = gateway.delegates();
        let signer = delegates.pending();
        let matched = MatchedPool {
            deployment,
            ..RICH_POOL
        };
        delegates
            .register(
                grant(signer, pool, u64::MAX),
                matched,
                None,
                Limits::default(),
            )
            .unwrap();
        (deployment, id(pool), signer)
    };
    let held = [
        register(TEST_POOL, 1),
        register(TEST_POOL, 2),
        register(other, 1),
        register(other, 2),
    ];
    let sorted = |mut keys: Vec<DelegateKey>| {
        keys.sort();
        keys
    };
    let [first, second] = &gateway.chain.payment_pools[..] else {
        panic!("the gateway has two contracts");
    };
    gateway.check_pools(second).await;
    assert_eq!(held_now(&gateway), sorted(held[..3].to_vec()));
    assert_eq!(here.reads(), 0);
    here.answer();
    gateway.check_pools(first).await;
    assert_eq!(held_now(&gateway), sorted(held[1..3].to_vec()));
    assert_eq!(here.reads(), 2);
    assert_eq!(there.received_requests().await.unwrap().len(), 2);
}

/// A failed pull whose read does not know the pool drops nothing: the
/// backend lags. The next capability takes over only a funding stop.
#[tokio::test]
async fn a_pool_the_chain_does_not_know_keeps_its_capabilities() {
    let owner = PrivateKeySigner::random();
    let chain = Chain::holding(owner.address(), &[]).serve().await;
    for funding in [false, true] {
        let gateway = gateway_on_chain(&chain.uri(), NoPulls).await;
        let mut held = [1, 1].map(|pool| hold_signed(&gateway, &owner, pool));
        held.sort();
        let (paying, _) = gateway.delegates().paying(Select::Every, &[]).unwrap();
        let mut tried = Vec::new();
        let next = gateway.next_pays(&paying, None, funding, &mut tried).await;
        assert_eq!(next, funding);
        assert_eq!(held_now(&gateway), held);
    }
    let reads = chain.received_requests().await.unwrap().len();
    assert_eq!(reads, 2, "each failed pull reads the pool");
}

/// A loopback gateway shows its user why a pull failed, without the RPC URL
/// of a failed chain read, which can hold an API key.
#[tokio::test]
async fn a_failed_pull_hides_the_rpc_url() {
    let uri = DecdnUri::new([1; 32], UriTarget::Blob, None);
    let cause =
        || anyhow::anyhow!("error sending request for url (https://rpc.example/v2/SECRETKEY)");
    let answer = pull_failed(
        PullError::Other(cause().context("read the node directory")),
        &uri,
        false,
    );
    assert_eq!(answer.status(), StatusCode::BAD_GATEWAY);
    let body = answer.into_body().collect().await.unwrap().to_bytes();
    let body = String::from_utf8(body.to_vec()).unwrap();
    assert!(body.contains("read the node directory"), "{body}");
    assert!(!body.contains("SECRETKEY"), "{body}");
    for e in [
        PullError::Funding(cause()),
        PullError::Missing(cause()),
        PullError::Other(cause()),
    ] {
        let text = pull_error_text(&e);
        assert!(!text.contains("SECRETKEY"), "{text}");
    }
}

/// A blob whose every source asks for more than the gateway's price limit is
/// not missing. A public gateway tells its visitor nothing of the price, which
/// only its operator can accept; a loopback gateway tells its own user.
#[tokio::test]
async fn a_price_above_the_limit_is_an_upstream_failure() {
    let uri = DecdnUri::new([1; 32], UriTarget::Blob, None);
    for (public, named) in [(true, false), (false, true)] {
        let price = decdn_client::PriceAboveLimit {
            lowest_quote: 21,
            limit: 20,
        };
        let e = classify(anyhow::anyhow!("nobody").context(price));
        assert!(matches!(e, PullError::Other(_)));
        let answer = pull_failed(e, &uri, public);
        assert_eq!(answer.status(), StatusCode::BAD_GATEWAY);
        let body = answer.into_body().collect().await.unwrap().to_bytes();
        let body = String::from_utf8(body.to_vec()).unwrap();
        assert_eq!(body.contains("21 micro-USDC per MB"), named, "{body}");
        assert_eq!(body == "the upstream pull failed\n", public, "{body}");
    }
}

/// A token that does not decode is the caller's fault, and the answer names it.
#[tokio::test]
async fn a_malformed_token_is_refused_with_its_fault() {
    let gateway = test_gateway().await;
    let body = serde_json::json!({ "capability": "dcap1:AAAA", "terms": any_terms() });
    let body = body.to_string();
    let (status, _, body) = exchange(&gateway, Method::PUT, "/_capability", &[], &body).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert!(body.contains("3 bytes, not 133"), "{body}");
}

/// Solve a challenge from `host`'s `/_challenge` and post it back: the
/// answer to the post.
async fn solve_on(gateway: &Arc<Gateway>, host: &str) -> Answer {
    let issued = request(gateway, host, "/_challenge", &[]).await;
    assert_eq!(issued.status, StatusCode::OK, "{}", issued.body);
    assert_eq!(issued.header(header::CACHE_CONTROL), Some("no-store"));
    let challenge: altcha::Challenge = serde_json::from_str(&issued.body).unwrap();
    let solution = altcha::solve_challenge(altcha::SolveChallengeOptions::new(&challenge))
        .unwrap()
        .unwrap();
    let payload = serde_json::to_vec(&altcha::Payload {
        challenge,
        solution,
    })
    .unwrap();
    let body = base64::engine::general_purpose::STANDARD.encode(payload);
    send_body(gateway, Method::POST, host, "/_challenge", &body).await
}

/// The `Cookie` header that sends back the clearance `answer` set.
fn clearance_of(answer: &Answer) -> String {
    let set = answer.header(header::SET_COOKIE).unwrap();
    set.split(';').next().unwrap().to_owned()
}

/// A cache miss with no clearance starts no pull: a browser's navigation
/// gets the interstitial, anything else a 403 that names the URI.
#[tokio::test]
async fn a_miss_with_no_clearance_starts_no_pull() {
    let (gateway, logs, host) = public_gateway_challenging().await;
    let other = request(&gateway, &host, "/a.txt", SAME_ORIGIN).await;
    assert_eq!(other.status, StatusCode::FORBIDDEN, "{}", other.body);
    let uri = format!("decdn:{}/a.txt", alloy::hex::encode(BLOB));
    assert_eq!(
        other.header(header::LINK),
        Some(format!("<{uri}>; rel=\"alternate\"").as_str())
    );
    let body: serde_json::Value = serde_json::from_str(&other.body).unwrap();
    assert_eq!(body["uri"], uri.as_str());
    assert_eq!(other.header(header::CACHE_CONTROL), Some("no-store"));

    let page = request(&gateway, &host, "/a.txt", TYPED).await;
    assert_eq!(page.status, StatusCode::FORBIDDEN);
    assert_eq!(
        page.header(header::CONTENT_TYPE),
        Some("text/html; charset=utf-8")
    );
    assert!(page.body.contains("<altcha-widget"), "{}", page.body);
    assert!(
        page.body.contains("src=\"/_challenge/altcha.js\""),
        "{}",
        page.body
    );
    assert!(!page.body.contains("https://"), "no third-party request");

    let head = send(&gateway, Method::HEAD, &host, "/a.txt", &[]).await;
    assert_eq!(head.status, StatusCode::FORBIDDEN);
    let bare = format!("/{}", alloy::hex::encode(ENTRY));
    let blob = request(&gateway, "decdn.test", &bare, &[]).await;
    assert_eq!(blob.status, StatusCode::FORBIDDEN);
    assert!(logs.caps.lock().unwrap().is_empty(), "no pull");
    assert!(logs.proofs.lock().unwrap().is_empty(), "no size lookup");
}

/// A solved challenge sets a clearance for its host, which starts pulls; a
/// second post of the same solution earns nothing.
#[tokio::test]
async fn a_solved_challenge_clears_its_host_for_pulls() {
    let (gateway, logs, host) = public_gateway_challenging().await;
    let solved = solve_on(&gateway, &host).await;
    assert_eq!(solved.status, StatusCode::NO_CONTENT, "{}", solved.body);
    let cookie = clearance_of(&solved);

    let answer = request(&gateway, &host, "/a.txt", &[("cookie", &cookie)]).await;
    assert_eq!(
        (answer.status, answer.body.as_str()),
        (StatusCode::OK, "abc")
    );
    assert!(
        !logs.caps.lock().unwrap().is_empty(),
        "the cleared miss pulls"
    );

    // The clearance is the site's own: the bare host asks again.
    let bare = format!("/{}", alloy::hex::encode(OTHER));
    let elsewhere = request(&gateway, "decdn.test", &bare, &[("cookie", &cookie)]).await;
    assert_eq!(elsewhere.status, StatusCode::FORBIDDEN);
}

/// One solution earns one clearance, and a solution from another gateway
/// earns none.
#[tokio::test]
async fn a_solution_is_redeemed_once() {
    let (gateway, _logs, host) = public_gateway_challenging().await;
    let issued = request(&gateway, &host, "/_challenge", &[]).await;
    let challenge: altcha::Challenge = serde_json::from_str(&issued.body).unwrap();
    let solution = altcha::solve_challenge(altcha::SolveChallengeOptions::new(&challenge))
        .unwrap()
        .unwrap();
    let body = base64::engine::general_purpose::STANDARD.encode(
        serde_json::to_vec(&altcha::Payload {
            challenge,
            solution,
        })
        .unwrap(),
    );
    let first = send_body(&gateway, Method::POST, &host, "/_challenge", &body).await;
    assert_eq!(first.status, StatusCode::NO_CONTENT);
    let again = send_body(&gateway, Method::POST, &host, "/_challenge", &body).await;
    assert_eq!(again.status, StatusCode::FORBIDDEN, "{}", again.body);
    assert!(again.header(header::SET_COOKIE).is_none());

    let (stranger, _logs, _) = public_gateway_challenging().await;
    let foreign = send_body(&stranger, Method::POST, &host, "/_challenge", &body).await;
    assert_eq!(foreign.status, StatusCode::FORBIDDEN);
    let junk = send_body(&gateway, Method::POST, &host, "/_challenge", "junk!").await;
    assert_eq!(junk.status, StatusCode::BAD_REQUEST);
}

/// The challenge routes answer on the bare host and on every site host, and
/// serve the vendored widget.
#[tokio::test]
async fn the_challenge_routes_answer_on_every_host() {
    let (gateway, _logs, host) = public_gateway_challenging().await;
    for on in [host.as_str(), "decdn.test"] {
        let issued = request(&gateway, on, "/_challenge", &[]).await;
        assert_eq!(issued.status, StatusCode::OK, "{on}: {}", issued.body);
        let widget = request(&gateway, on, "/_challenge/altcha.js", &[]).await;
        assert_eq!(widget.status, StatusCode::OK);
        assert_eq!(
            widget.header(header::CONTENT_TYPE),
            Some("text/javascript; charset=utf-8")
        );
        assert!(widget.body.contains("altcha-widget"));
        let other = request(&gateway, on, "/_challenge/other", &[]).await;
        assert_eq!(other.status, StatusCode::NOT_FOUND);
    }
}

/// [`public_gateway_unpaid`] with `--challenge-above-mb 1`, whose earlier
/// pulls verified the sizes of [`HUGE`], [`OTHER`] and the bundle manifest
/// [`BLOB`], which a client with no clearance pulls only once its size is
/// known.
async fn public_gateway_limited() -> (Arc<Gateway>, Logs, String) {
    let manifest = u64::try_from(public_manifest().len()).unwrap();
    let found = HashMap::from([
        (HUGE, u64::try_from(HUGE_LEN).unwrap()),
        (OTHER, 11),
        (BLOB, manifest),
    ]);
    public_gateway_tuned(found, HashMap::new(), flags(&[]), |public| Public {
        challenge_above_mb: 1,
        ..public
    })
    .await
}

/// The path of [`HUGE`] on the bare host.
fn huge_path() -> String {
    format!("/{}", alloy::hex::encode(HUGE))
}

/// Under the threshold, a client with no clearance makes the capability pay:
/// a blob, and a site's entry.
#[tokio::test]
async fn a_small_miss_needs_no_clearance() {
    let (gateway, _logs, host) = public_gateway_limited().await;
    hold_capability(&gateway, 0);
    let other = format!("/{}", alloy::hex::encode(OTHER));
    let blob = request(&gateway, "decdn.test", &other, &[]).await;
    assert_eq!(
        (blob.status, blob.body.as_str()),
        (StatusCode::OK, "other bytes")
    );
    let entry = request(&gateway, &host, "/a.txt", SAME_ORIGIN).await;
    assert_eq!((entry.status, entry.body.as_str()), (StatusCode::OK, "abc"));
}

/// Above the threshold, a client with no clearance gets the challenge, and
/// a `Range` that asks for a few bytes does not change the size that counts.
/// No pull starts.
#[tokio::test]
async fn a_large_miss_needs_a_clearance_whatever_its_range() {
    let (gateway, logs, _host) = public_gateway_limited().await;
    hold_capability(&gateway, 0);
    for headers in [&[][..], &[("range", "bytes=0-9")][..], TYPED] {
        let answer = request(&gateway, "decdn.test", &huge_path(), headers).await;
        assert_eq!(answer.status, StatusCode::FORBIDDEN, "{headers:?}");
    }
    assert!(logs.caps.lock().unwrap().is_empty(), "no pull starts");
}

/// A capability's own threshold overrides `--challenge-above-mb`.
#[tokio::test]
async fn a_capability_with_a_higher_threshold_pays_a_large_miss() {
    let (gateway, _logs, _host) = public_gateway_limited().await;
    let limits = Limits {
        max_blob_mb: None,
        challenge_above_mb: Some(4),
    };
    hold_limited(&gateway, 0, limits);
    let answer = request(&gateway, "decdn.test", &huge_path(), &[]).await;
    assert_eq!(answer.status, StatusCode::OK);
    assert_eq!(answer.body.len(), HUGE_LEN);
}

/// A capability pays for no object past its `max_blob_mb`: the next
/// capability takes the request, and with none left it is 413.
#[tokio::test]
async fn max_blob_mb_hands_a_large_object_to_the_next_capability() {
    let (gateway, _logs, _host) = public_gateway_limited().await;
    let capped = Limits {
        max_blob_mb: Some(1),
        challenge_above_mb: Some(64),
    };
    hold_limited(&gateway, 0, capped);
    let refused = request(&gateway, "decdn.test", &huge_path(), &[]).await;
    assert_eq!(
        refused.status,
        StatusCode::PAYLOAD_TOO_LARGE,
        "{}",
        refused.body
    );
    let open = Limits {
        max_blob_mb: None,
        challenge_above_mb: Some(64),
    };
    hold_limited(&gateway, 1, open);
    let paid = request(&gateway, "decdn.test", &huge_path(), &[]).await;
    assert_eq!(paid.status, StatusCode::OK);
    assert_eq!(paid.body.len(), HUGE_LEN);
}

/// When one capability's `max_blob_mb` refuses and another's threshold
/// does, the client gets the challenge: a clearance lets that one pay.
#[tokio::test]
async fn a_clearance_that_would_help_outranks_413() {
    let (gateway, _logs, _host) = public_gateway_limited().await;
    let capped = Limits {
        max_blob_mb: Some(1),
        challenge_above_mb: Some(64),
    };
    hold_limited(&gateway, 0, capped);
    hold_capability(&gateway, 1);
    let answer = request(&gateway, "decdn.test", &huge_path(), &[]).await;
    assert_eq!(answer.status, StatusCode::FORBIDDEN, "{}", answer.body);
}

/// A capability bounds the whole object: absent bounds admit any size, a
/// known size passes at its bound, and an unknown size passes no bound.
#[test]
fn an_allowance_bounds_the_whole_object() {
    let open = Allowance {
        most: None,
        uncleared: None,
    };
    assert_eq!(open.least(), None);
    assert_eq!(open.admits(None), Ok(()));
    assert_eq!(open.admits(Some(u64::MAX)), Ok(()));
    let bounded = Allowance {
        most: Some(10),
        uncleared: Some(4),
    };
    assert_eq!(bounded.least(), Some(4));
    assert_eq!(bounded.admits(Some(4)), Ok(()));
    assert_eq!(bounded.admits(Some(5)), Err(Withheld::Uncleared));
    assert_eq!(bounded.admits(Some(11)), Err(Withheld::TooLarge));
    assert_eq!(bounded.admits(None), Err(Withheld::TooLarge));
    assert!(Withheld::Uncleared > Withheld::TooLarge);
}

/// What the cache holds whole needs no clearance.
#[tokio::test]
async fn a_cache_hit_needs_no_clearance() {
    let dir = tempfile::tempdir().unwrap();
    let text = cached_text();
    let len = u64::try_from(text.len()).unwrap();
    let (cache, hash) = cache_holding(&dir.path().join("cache"), text.as_bytes(), (0, len)).await;
    let sites = SiteDomain::Public {
        origin: "https://decdn.test".parse().unwrap(),
    };
    let public = Public {
        challenge_above_mb: 0,
        ..public_with(dir.path())
    };
    let gateway = test_gateway_cached(
        NoPulls,
        flags(&[]),
        sites,
        Some(public),
        slots(1),
        Some(cache),
    )
    .await;
    hold_capability(&gateway, 0);

    let held = request(
        &gateway,
        "decdn.test",
        &format!("/{}", alloy::hex::encode(hash)),
        &[],
    )
    .await;
    assert_eq!(
        (held.status, held.body.as_str()),
        (StatusCode::OK, text.as_str())
    );
    let missed = format!("/{}", alloy::hex::encode(OTHER));
    let answer = request(&gateway, "decdn.test", &missed, &[]).await;
    assert_eq!(answer.status, StatusCode::FORBIDDEN);
}

/// The flat page `about.html` of a pages bundle.
const ABOUT: [u8; 32] = [0xa1; 32];

/// The page `about/index.html` of a pages bundle.
const ABOUT_INDEX: [u8; 32] = [0xa2; 32];

/// The root `404.html` of a pages bundle.
const NOT_FOUND: [u8; 32] = [0xa3; 32];

/// A page in a folder of a pages bundle.
const NESTED: [u8; 32] = [0xa4; 32];

/// The page `a.b.html` of a pages bundle.
const DOTTED: [u8; 32] = [0xa5; 32];

/// The bytes of the page at `path` in a pages bundle.
fn page_of(path: &str) -> String {
    format!("<p>{path}</p>")
}

/// The manifest of a pages bundle, and the reply of each of its blobs: every
/// `(path, hash)` of `pages` is the entry `path`, whose bytes are
/// [`page_of`] it, declared `declared` bytes long, or as long as it is.
fn pages_replies(pages: &[(&str, [u8; 32])], declared: Option<u64>) -> HashMap<[u8; 32], Reply> {
    let entries: Vec<serde_json::Value> = pages
        .iter()
        .map(|(path, hash)| {
            let size = declared.unwrap_or(page_of(path).len() as u64);
            serde_json::json!({"path": path, "hash": format_hash(*hash), "size": size})
        })
        .collect();
    let manifest = serde_json::json!({"version": 1, "entries": entries});
    let mut replies = HashMap::from([(BLOB, Reply::Bytes(manifest.to_string().into_bytes()))]);
    for (path, hash) in pages {
        replies.insert(*hash, Reply::Bytes(page_of(path).into_bytes()));
    }
    replies
}

/// A public gateway that holds one capability and serves [`BLOB`] as the
/// pages bundle of `pages` ([`pages_replies`]), plus the bundle's site host.
async fn pages_gateway(pages: &[(&str, [u8; 32])]) -> (Arc<Gateway>, Logs, String) {
    let (gateway, logs, host) = public_gateway_answering(
        pages_replies(pages, None),
        HashMap::new(),
        HashMap::new(),
        flags(&[]),
        |public| public,
    )
    .await;
    hold_capability(&gateway, 0);
    (gateway, logs, host)
}

/// The entity tag a response carries for the blob `hash`.
fn etag_of(hash: [u8; 32]) -> String {
    format!("\"{}\"", alloy::hex::encode(hash))
}

/// A site serves `<path>.html` at `/<path>` with status 200 and no redirect,
/// in a folder too, and `HEAD` answers for the same entry. A path whose last
/// segment has a `.`, and a path that ends in `/`, read no such page.
#[tokio::test]
async fn a_site_serves_a_flat_page_at_its_bare_path() {
    let (gateway, _logs, host) = pages_gateway(&[
        ("about.html", ABOUT),
        ("docs/guide.html", NESTED),
        ("a.b.html", DOTTED),
    ])
    .await;
    for path in ["/about", "/about.html", "/about?tab=2"] {
        let page = request(&gateway, &host, path, &[]).await;
        assert_eq!(
            (page.status, page.body.as_str()),
            (StatusCode::OK, "<p>about.html</p>"),
            "{path}"
        );
        assert_eq!(
            page.header(header::CONTENT_TYPE),
            Some("text/html; charset=utf-8"),
            "{path}"
        );
        assert_eq!(page.header(header::LOCATION), None, "{path}");
    }
    let bare = send(&gateway, Method::HEAD, &host, "/about", &[]).await;
    let literal = send(&gateway, Method::HEAD, &host, "/about.html", &[]).await;
    assert_eq!(bare.status, StatusCode::OK);
    assert_eq!(bare.header(header::ETAG), Some(etag_of(ABOUT).as_str()));
    assert_eq!(bare.header(header::ETAG), literal.header(header::ETAG));
    assert_eq!(
        bare.header(header::CONTENT_TYPE),
        literal.header(header::CONTENT_TYPE)
    );

    let nested = request(&gateway, &host, "/docs/guide", &[]).await;
    assert_eq!(
        (nested.status, nested.body.as_str()),
        (StatusCode::OK, "<p>docs/guide.html</p>")
    );

    // `/a.b` names a file by its extension: `a.b.html` is not read for it.
    let dotted = request(&gateway, &host, "/a.b", &[]).await;
    assert_eq!(
        (dotted.status, dotted.body.as_str()),
        (StatusCode::NOT_FOUND, "the bundle has no entry \"a.b\"\n")
    );
    let dotted_head = send(&gateway, Method::HEAD, &host, "/a.b", &[]).await;
    assert_eq!(dotted_head.status, StatusCode::NOT_FOUND);
    assert_eq!(dotted_head.header(header::ETAG), None);
    // A directory path names its `index.html` alone.
    let directory = request(&gateway, &host, "/about/", &[]).await;
    assert_eq!(
        directory.status,
        StatusCode::NOT_FOUND,
        "{}",
        directory.body
    );
}

/// A bundle with `about/index.html` and `about.html` answers `/about` with
/// the redirect to the directory, on `GET` and `HEAD`: the directory rule
/// runs first.
#[tokio::test]
async fn a_directory_wins_over_a_flat_page() {
    let (gateway, _logs, host) =
        pages_gateway(&[("about.html", ABOUT), ("about/index.html", ABOUT_INDEX)]).await;
    for method in [Method::GET, Method::HEAD] {
        let answer = send(&gateway, method.clone(), &host, "/about", &[]).await;
        assert_eq!(answer.status, StatusCode::FOUND, "{method}");
        assert_eq!(answer.header(header::LOCATION), Some("about/"), "{method}");
    }
    let directory = request(&gateway, &host, "/about/", &[]).await;
    assert_eq!(
        (directory.status, directory.body.as_str()),
        (StatusCode::OK, "<p>about/index.html</p>")
    );
    let flat = request(&gateway, &host, "/about.html", &[]).await;
    assert_eq!(
        (flat.status, flat.body.as_str()),
        (StatusCode::OK, "<p>about.html</p>")
    );
}

/// A bundle with a root `404.html` answers a path that names nothing with
/// status 404 and that page, as HTML, whole whatever `Range` the request
/// has; `HEAD` answers 404 with the page's headers. Only the root page is
/// read: `docs/404.html` is an ordinary page.
#[tokio::test]
async fn a_site_answers_a_missing_path_with_its_404_page() {
    let (gateway, _logs, host) = pages_gateway(&[
        ("index.html", PAGE),
        ("404.html", NOT_FOUND),
        ("docs/404.html", NESTED),
    ])
    .await;
    for (path, headers) in [
        ("/nope", &[][..]),
        ("/nope.txt", &[]),
        ("/docs/nope", &[]),
        ("/nope/", &[]),
        ("/nope", &[("range", "bytes=0-3")]),
    ] {
        let missing = request(&gateway, &host, path, headers).await;
        assert_eq!(
            (missing.status, missing.body.as_str()),
            (StatusCode::NOT_FOUND, "<p>404.html</p>"),
            "{path}"
        );
        assert_eq!(
            missing.header(header::CONTENT_TYPE),
            Some("text/html; charset=utf-8"),
            "{path}"
        );
        assert_eq!(missing.header(header::CONTENT_RANGE), None, "{path}");
    }
    let head = send(&gateway, Method::HEAD, &host, "/nope", &[]).await;
    assert_eq!(head.status, StatusCode::NOT_FOUND);
    assert_eq!(
        head.header(header::CONTENT_TYPE),
        Some("text/html; charset=utf-8")
    );
    assert_eq!(head.header(header::ETAG), Some(etag_of(NOT_FOUND).as_str()));
    assert!(head.body.is_empty());

    // The page itself, and a nested page of the same name, are entries.
    let own = request(&gateway, &host, "/404.html", &[]).await;
    assert_eq!(
        (own.status, own.body.as_str()),
        (StatusCode::OK, "<p>404.html</p>")
    );
    let nested = request(&gateway, &host, "/docs/404.html", &[]).await;
    assert_eq!(
        (nested.status, nested.body.as_str()),
        (StatusCode::OK, "<p>docs/404.html</p>")
    );
}

/// A bundle without a root `404.html` answers a path that names nothing with
/// the line of text, on `GET` and `HEAD`: a nested `404.html` is not read.
#[tokio::test]
async fn a_site_without_a_404_page_answers_a_missing_path_as_text() {
    let (gateway, _logs, host) =
        pages_gateway(&[("index.html", PAGE), ("docs/404.html", NESTED)]).await;
    for path in ["/nope", "/docs/nope"] {
        let missing = request(&gateway, &host, path, &[]).await;
        assert_eq!(missing.status, StatusCode::NOT_FOUND, "{path}");
        assert_eq!(
            missing.body,
            format!("the bundle has no entry {:?}\n", &path[1..]),
            "{path}"
        );
        assert_eq!(
            missing.header(header::CONTENT_TYPE),
            Some("text/plain; charset=utf-8"),
            "{path}"
        );
        let head = send(&gateway, Method::HEAD, &host, path, &[]).await;
        assert_eq!(head.status, StatusCode::NOT_FOUND, "{path}");
        assert_eq!(head.header(header::ETAG), None, "{path}");
    }
}

/// The site rules are website behavior: a raw entry request on the bare host
/// reads the literal path alone, whatever pages the bundle has. A loopback
/// gateway answers it there, and a public one redirects it to the site.
#[tokio::test]
async fn the_bare_host_reads_a_literal_entry_path() {
    let pages = [("about.html", ABOUT), ("404.html", NOT_FOUND)];
    let blob = alloy::hex::encode(BLOB);
    let (loopback, _) = recording_gateway_of(pages_replies(&pages, None), &[]).await;
    let (status, body) = get(&loopback, &format!("/{blob}/about")).await;
    assert_eq!(
        (status, body.as_str()),
        (StatusCode::NOT_FOUND, "the bundle has no entry \"about\"\n")
    );
    let (status, body) = get(&loopback, &format!("/{blob}/about.html")).await;
    assert_eq!(
        (status, body.as_str()),
        (StatusCode::OK, "<p>about.html</p>")
    );

    let (public, _logs, host) = pages_gateway(&pages).await;
    let redirected = request(&public, "decdn.test", &format!("/{blob}/about"), &[]).await;
    assert_eq!(redirected.status, StatusCode::FOUND);
    assert_eq!(
        redirected.header(header::LOCATION),
        Some(format!("https://{host}/about").as_str())
    );
}

/// A page's own request under `/_decdn/` reads a bundle as its site does.
#[tokio::test]
async fn a_request_under_decdn_resolves_as_the_site_does() {
    let (gateway, _logs, host) =
        pages_gateway(&[("about.html", ABOUT), ("404.html", NOT_FOUND)]).await;
    let blob = alloy::hex::encode(BLOB);
    let page = request(
        &gateway,
        &host,
        &format!("/_decdn/{blob}/about"),
        SAME_ORIGIN,
    )
    .await;
    assert_eq!(
        (page.status, page.body.as_str()),
        (StatusCode::OK, "<p>about.html</p>")
    );
    let missing = request(
        &gateway,
        &host,
        &format!("/_decdn/{blob}/nope"),
        SAME_ORIGIN,
    )
    .await;
    assert_eq!(
        (missing.status, missing.body.as_str()),
        (StatusCode::NOT_FOUND, "<p>404.html</p>")
    );
}

/// The blob cap applies to the entry a site rule resolves to: a flat page and
/// a `404.html` whose declared size passes `--max-blob-mb` answer 413, and
/// only the manifest pulls.
#[tokio::test]
async fn the_blob_cap_applies_to_the_entry_a_site_rule_resolves_to() {
    let pages = [("about.html", ABOUT), ("404.html", NOT_FOUND)];
    let (gateway, logs, host) = public_gateway_answering(
        pages_replies(&pages, Some(3 << 20)),
        HashMap::new(),
        HashMap::new(),
        flags(&["--max-blob-mb", "2"]),
        |public| public,
    )
    .await;
    hold_capability(&gateway, 0);
    for path in ["/about", "/nope"] {
        let answer = request(&gateway, &host, path, &[]).await;
        assert_eq!(
            answer.status,
            StatusCode::PAYLOAD_TOO_LARGE,
            "{path}: {}",
            answer.body
        );
    }
    assert_eq!(
        logs.caps.lock().unwrap().len(),
        1,
        "only the manifest pulls"
    );
}

/// The challenge applies to the entry a site rule resolves to: with no
/// clearance a flat page and a `404.html` the cache lacks start no pull, and
/// a clearance serves both.
#[tokio::test]
async fn the_challenge_applies_to_the_entry_a_site_rule_resolves_to() {
    let pages = [("about.html", ABOUT), ("404.html", NOT_FOUND)];
    let (gateway, logs, host) = public_gateway_answering(
        pages_replies(&pages, None),
        HashMap::new(),
        HashMap::new(),
        flags(&[]),
        |public| Public {
            challenge_above_mb: 0,
            ..public
        },
    )
    .await;
    hold_capability(&gateway, 0);
    for path in ["/about", "/nope"] {
        let answer = request(&gateway, &host, path, SAME_ORIGIN).await;
        assert_eq!(answer.status, StatusCode::FORBIDDEN, "{path}");
    }
    assert!(logs.caps.lock().unwrap().is_empty(), "no pull");

    let cookie = clearance_of(&solve_on(&gateway, &host).await);
    let page = request(&gateway, &host, "/about", &[("cookie", &cookie)]).await;
    assert_eq!(
        (page.status, page.body.as_str()),
        (StatusCode::OK, "<p>about.html</p>")
    );
    let missing = request(&gateway, &host, "/nope", &[("cookie", &cookie)]).await;
    assert_eq!(
        (missing.status, missing.body.as_str()),
        (StatusCode::NOT_FOUND, "<p>404.html</p>")
    );
}

/// The entries a site rule resolves to come out of the gateway cache as any
/// entry does: with no capability that can pay, a flat page and the
/// `404.html` of a missing path are served from it, and nothing pulls.
#[tokio::test]
async fn a_flat_page_and_a_404_page_are_served_from_the_cache() {
    let dir = tempfile::tempdir().unwrap();
    let engine = CacheEngine::open(&dir.path().join("cache"), Vec::new(), 0)
        .await
        .unwrap();
    let about = page_of("about.html").into_bytes();
    let not_found = page_of("404.html").into_bytes();
    let about_hash = admit(&engine, &about, (0, about.len() as u64)).await;
    let not_found_hash = admit(&engine, &not_found, (0, not_found.len() as u64)).await;
    let manifest = serde_json::json!({"version": 1, "entries": [
        {"path": "about.html", "hash": format_hash(about_hash), "size": about.len()},
        {"path": "404.html", "hash": format_hash(not_found_hash), "size": not_found.len()},
    ]})
    .to_string()
    .into_bytes();
    let bundle = admit(&engine, &manifest, (0, manifest.len() as u64)).await;
    let gateway = cached_public_gateway(engine, dir.path()).await;
    let host = gateway.sites.site_host(&Site {
        hash: bundle,
        namespace: None,
    });

    let page = request(&gateway, &host, "/about", &[]).await;
    assert_eq!(
        (page.status, page.body.as_bytes()),
        (StatusCode::OK, about.as_slice())
    );
    for _ in 0..2 {
        let missing = request(&gateway, &host, "/nope", &[("range", "bytes=0-3")]).await;
        assert_eq!(
            (missing.status, missing.body.as_bytes()),
            (StatusCode::NOT_FOUND, not_found.as_slice())
        );
    }
    assert_eq!(gateway.metrics.snapshot().cache_hits, 3);
    let head = send(&gateway, Method::HEAD, &host, "/nope", &[]).await;
    assert_eq!(head.status, StatusCode::NOT_FOUND);
    assert_eq!(
        head.header(header::ETAG),
        Some(etag_of(not_found_hash).as_str())
    );
}

/// A page the HTML rewrite cannot hold ends its response with an error, out
/// of a pull and out of the cache alike: a body that ended cleanly there
/// would pass for the whole page.
#[tokio::test]
async fn a_page_past_the_rewrite_limit_fails_its_response() {
    let page = format!("<p>start</p><a{}>x</a>", " a".repeat(1_000_000)).into_bytes();
    let dir = tempfile::tempdir().unwrap();
    let engine = CacheEngine::open(&dir.path().join("cache"), Vec::new(), 0)
        .await
        .unwrap();
    let page_hash = admit(&engine, &page, (0, page.len() as u64)).await;
    let manifest = serde_json::json!({"version": 1, "entries": [
        {"path": "index.html", "hash": format_hash(page_hash), "size": page.len()},
    ]})
    .to_string()
    .into_bytes();
    let bundle = admit(&engine, &manifest, (0, manifest.len() as u64)).await;
    let cached = cached_public_gateway(engine, dir.path()).await;
    let replies = HashMap::from([
        (bundle, Reply::Bytes(manifest)),
        (page_hash, Reply::Bytes(page)),
    ]);
    let (pulled, _logs, _) = public_gateway_answering(
        replies,
        HashMap::new(),
        HashMap::new(),
        flags(&[]),
        |public| public,
    )
    .await;
    hold_capability(&pulled, 0);

    for (from, gateway) in [("cache", cached), ("pull", pulled)] {
        let host = gateway.sites.site_host(&Site {
            hash: bundle,
            namespace: None,
        });
        let req = Request::builder()
            .uri("/")
            .header(header::HOST, &host)
            .body(Full::new(Bytes::new()))
            .unwrap();
        let response = Arc::clone(&gateway).handle(req).await;
        assert_eq!(response.status(), StatusCode::OK, "{from}");
        assert!(
            response.headers().get(header::CONTENT_LENGTH).is_none(),
            "{from}"
        );
        let body = tokio::time::timeout(Duration::from_secs(30), response.into_body().collect())
            .await
            .unwrap();
        assert!(body.is_err(), "{from}: the page ended as if whole");
    }
}

/// What a capability's pulls do on [`Purses`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Purse {
    /// They write the blob and pay for it.
    Pays,
    /// They write the blob, and no node charges for it.
    Free,
    /// They stop for funding before any byte.
    Empty,
    /// They pay for one byte, write it, and stop for funding.
    RunsOut,
    /// They pay for one byte, write it, wait for [`Purses::resume`], and then
    /// pay for the rest and write it.
    Waits,
    /// They wait for [`Purses::resume`] before any byte, and then pay for the
    /// blob and write it.
    Late,
}

/// A pull backend that serves each blob of `blobs` as the paying
/// capability's [`Purse`] says ([`Purse::Pays`] by default), and logs who
/// paid each pull.
#[derive(Clone, Default)]
struct Purses {
    blobs: HashMap<[u8; 32], Vec<u8>>,
    /// The blobs whose size only a size lookup tells.
    unsized_blobs: Arc<std::sync::Mutex<Vec<[u8; 32]>>>,
    acts: Arc<std::sync::Mutex<HashMap<Address, Purse>>>,
    pulls: Log<Address>,
    /// Ends the wait of one [`Purse::Waits`] pull.
    resume: Arc<tokio::sync::Notify>,
}

impl Purses {
    /// The blobs of the public gateway's bundle [`BLOB`], and [`OTHER`].
    fn site() -> Self {
        let blobs = HashMap::from([
            (BLOB, public_manifest()),
            (ENTRY, b"abc".to_vec()),
            (PAGE, b"<p>hi</p>".to_vec()),
            (OTHER, b"other bytes".to_vec()),
        ]);
        Self {
            blobs,
            ..Self::default()
        }
    }

    /// Make `signer`'s pulls do as `purse` says.
    fn set(&self, signer: Address, purse: Purse) {
        self.acts.lock().unwrap().insert(signer, purse);
    }

    /// Who paid each pull since the last call, in order.
    fn take(&self) -> Vec<Address> {
        std::mem::take(&mut self.pulls.lock().unwrap())
    }
}

impl worker::Backend for Purses {
    type Host = ();
    /// The signer, and the bytes its pulls paid for.
    type Payer = (Address, std::cell::Cell<u64>);

    async fn open(&self) -> anyhow::Result<()> {
        Ok(())
    }

    fn payer(&self, credential: Credential) -> anyhow::Result<Self::Payer> {
        Ok((credential.signer.address(), std::cell::Cell::new(0)))
    }

    fn size(&self, (): &(), hash: [u8; 32]) -> Option<u64> {
        if self.unsized_blobs.lock().unwrap().contains(&hash) {
            return None;
        }
        let len = self.blobs.get(&hash)?.len();
        u64::try_from(len).ok()
    }

    async fn pull(
        &self,
        (): &(),
        (signer, paid): &Self::Payer,
        blob: &BlobFetch,
        sink: &mut super::super::fetch::Sink,
    ) -> anyhow::Result<()> {
        if blob.size_only {
            let mut unknown = self.unsized_blobs.lock().unwrap();
            unknown.retain(|hash| *hash != blob.hash);
            return Ok(());
        }
        // Read before the pull is logged: a test that saw the pull can set the
        // next one's purse.
        let purse = self.acts.lock().unwrap().get(signer).copied();
        let purse = purse.unwrap_or(Purse::Pays);
        self.pulls.lock().unwrap().push(*signer);
        let super::super::fetch::Sink::Writer(writer) = sink else {
            anyhow::bail!("the gateway pulls into a writer");
        };
        if purse == Purse::Late {
            self.resume.notified().await;
        }
        let bytes = &self.blobs[&blob.hash];
        let written = match purse {
            Purse::Pays | Purse::Free | Purse::Late => bytes.as_slice(),
            Purse::Empty => &[],
            Purse::RunsOut | Purse::Waits => &bytes[..1],
        };
        if purse != Purse::Free {
            paid.set(paid.get() + u64::try_from(written.len())?);
        }
        tokio::io::AsyncWriteExt::write_all(writer, written).await?;
        if written.len() == bytes.len() {
            return Ok(());
        }
        if purse == Purse::Waits {
            self.resume.notified().await;
            paid.set(paid.get() + u64::try_from(bytes.len() - 1)?);
            tokio::io::AsyncWriteExt::write_all(writer, &bytes[1..]).await?;
            return Ok(());
        }
        let pool = alloy::primitives::B256::ZERO;
        Err(decdn_client::FundingNeeded::PublisherPool { pool }.into())
    }

    fn paid_bytes(&self, (_, paid): &Self::Payer) -> U256 {
        U256::from(paid.get())
    }

    async fn close(&self, (): ()) {}
}

/// A public gateway on `purses` whose namespaces 7 and 8 both point at
/// [`BLOB`], the directory of its pointers, and [`BLOB`]'s own site host.
async fn purse_gateway(purses: &Purses) -> (Arc<Gateway>, tempfile::TempDir, String) {
    let dir = tempfile::tempdir().unwrap();
    let sites = SiteDomain::Public {
        origin: "https://decdn.test".parse().unwrap(),
    };
    let public = public_with(dir.path());
    let gateway = test_gateway_in(purses.clone(), flags(&[]), sites, Some(public), 2).await;
    for namespace in [7, 8] {
        let pointer = unsigned_pointer(namespace, BLOB, 1);
        hold(&gateway, pointer, Address::repeat_byte(7));
    }
    let site = Site {
        hash: BLOB,
        namespace: None,
    };
    let host = gateway.sites.site_host(&site);
    (gateway, dir, host)
}

/// Register a capability from `pool` scoped to `names`, or unscoped with
/// none, and return its key.
fn hold_on(gateway: &Gateway, pool: u8, names: &[&str]) -> Address {
    let mut delegates = gateway.delegates();
    let signer = delegates.pending();
    let held = grant(signer, pool, u64::MAX);
    delegates
        .register(held, RICH_POOL, hosts(names), Limits::default())
        .unwrap();
    signer
}

/// The body of `GET path` on `host`, which succeeds.
async fn served(gateway: &Arc<Gateway>, host: &str, path: &str) -> String {
    let answer = request(gateway, host, path, &[]).await;
    assert_eq!(answer.status, StatusCode::OK, "{}", answer.body);
    answer.body
}

/// Whether the capability `signer` holds from `pool` pays last on `host`.
fn pays_last(gateway: &Gateway, pool: u8, signer: Address, host: Option<&str>) -> bool {
    let id = alloy::primitives::B256::repeat_byte(pool);
    gateway.delegates().demoted(&(TEST_POOL, id, signer), host)
}

/// Wait until nothing but the test holds `gateway`: every pull has ended, and
/// so has every task that waited for one.
async fn settled(gateway: &Arc<Gateway>) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while Arc::strong_count(gateway) > 1 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
}

/// A scoped capability whose pull stops for funding costs one failed pull: the
/// next requests on the host start with the unscoped one. It pays first again
/// only after the other one fails and a pull it pays for ends whole.
#[tokio::test]
async fn a_capability_that_stops_for_funding_pays_last_until_it_pays() {
    let purses = Purses::site();
    let (gateway, _dir, _) = purse_gateway(&purses).await;
    let scoped = hold_on(&gateway, 1, &["7.decdn.test"]);
    let any = hold_on(&gateway, 2, &[]);
    purses.set(scoped, Purse::Empty);
    assert_eq!(served(&gateway, "7.decdn.test", "/a.txt").await, "abc");
    assert_eq!(purses.take(), [scoped, any, any], "the manifest, the entry");
    served(&gateway, "7.decdn.test", "/a.txt").await;
    assert_eq!(purses.take(), [any], "the next request starts with it");
    purses.set(scoped, Purse::Pays);
    served(&gateway, "7.decdn.test", "/a.txt").await;
    assert_eq!(purses.take(), [any], "it is not tried while another pays");
    purses.set(any, Purse::Empty);
    served(&gateway, "7.decdn.test", "/a.txt").await;
    assert_eq!(purses.take(), [any, scoped]);
    served(&gateway, "7.decdn.test", "/a.txt").await;
    assert_eq!(purses.take(), [scoped], "it pays in its place again");
}

/// A payment on one host leaves the order of another as it is.
#[tokio::test]
async fn a_payment_on_one_host_restores_nothing_on_another() {
    let purses = Purses::site();
    let (gateway, _dir, _) = purse_gateway(&purses).await;
    let both = hold_on(&gateway, 1, &["7.decdn.test", "8.decdn.test"]);
    let any = hold_on(&gateway, 2, &[]);
    purses.set(both, Purse::Empty);
    served(&gateway, "7.decdn.test", "/a.txt").await;
    served(&gateway, "8.decdn.test", "/a.txt").await;
    purses.set(both, Purse::Pays);
    purses.set(any, Purse::Empty);
    served(&gateway, "8.decdn.test", "/a.txt").await;
    purses.set(any, Purse::Pays);
    purses.take();
    served(&gateway, "8.decdn.test", "/a.txt").await;
    assert_eq!(purses.take(), [both]);
    served(&gateway, "7.decdn.test", "/a.txt").await;
    assert_eq!(purses.take(), [any]);
}

/// The bare host's raw content and a bundle's own site host share one order,
/// apart from that of a scoped host.
#[tokio::test]
async fn requests_on_no_scoped_host_share_one_order() {
    let purses = Purses::site();
    let (gateway, _dir, site_host) = purse_gateway(&purses).await;
    let first = hold_on(&gateway, 1, &[]);
    let second = hold_on(&gateway, 2, &[]);
    purses.set(first, Purse::Empty);
    let raw = format!("/{}", alloy::hex::encode(OTHER));
    served(&gateway, "decdn.test", &raw).await;
    assert_eq!(purses.take(), [first, second]);
    served(&gateway, &site_host, "/a.txt").await;
    assert_eq!(purses.take(), [second, second], "the manifest, the entry");
    served(&gateway, "7.decdn.test", "/a.txt").await;
    assert_eq!(purses.take(), [first, second]);
}

/// A loopback gateway tries a capability that stopped for funding last too.
#[tokio::test]
async fn a_loopback_gateway_tries_a_stopped_capability_last() {
    let purses = Purses::site();
    let gateway = test_gateway_with(purses.clone(), flags(&[])).await;
    let scoped = hold_on(&gateway, 1, &["a.example"]);
    let any = hold_on(&gateway, 2, &[]);
    purses.set(scoped, Purse::Empty);
    let raw = format!("/{}", alloy::hex::encode(OTHER));
    for want in [vec![scoped, any], vec![any]] {
        let (status, body) = get(&gateway, &raw).await;
        assert_eq!((status, body.as_str()), (StatusCode::OK, "other bytes"));
        assert_eq!(purses.take(), want);
    }
}

/// A funding stop after the first byte ends the body, and the next request
/// starts with another capability.
#[tokio::test]
async fn a_funding_stop_mid_body_puts_the_capability_last() {
    let purses = Purses::site();
    let (gateway, _dir, _) = purse_gateway(&purses).await;
    let first = hold_on(&gateway, 1, &[]);
    let second = hold_on(&gateway, 2, &[]);
    purses.set(first, Purse::RunsOut);
    let raw = format!("/{}", alloy::hex::encode(OTHER));
    let req = Request::builder()
        .uri(&raw)
        .header(header::HOST, "decdn.test")
        .body(Full::new(Bytes::new()))
        .unwrap();
    let response = Arc::clone(&gateway).handle(req).await;
    assert_eq!(response.status(), StatusCode::OK);
    response.into_body().collect().await.unwrap_err();
    assert!(
        pays_last(&gateway, 1, first, None),
        "it is last once the client hears of the stop"
    );
    purses.take();
    served(&gateway, "decdn.test", &raw).await;
    assert_eq!(purses.take(), [second]);
}

/// Only a payment gives a capability its place back: a pull that costs
/// nothing, a size lookup and a body out of the cache do not.
#[tokio::test]
async fn an_unpaid_answer_restores_no_capability() {
    let purses = Purses::site();
    let (gateway, _dir, _) = purse_gateway(&purses).await;
    let only = hold_on(&gateway, 1, &[]);
    purses.set(only, Purse::Empty);
    let raw = format!("/{}", alloy::hex::encode(OTHER));
    let refused = request(&gateway, "decdn.test", &raw, &[]).await;
    assert_eq!(refused.status, StatusCode::SERVICE_UNAVAILABLE);
    assert!(pays_last(&gateway, 1, only, None));
    purses.set(only, Purse::Free);
    served(&gateway, "decdn.test", &raw).await;
    assert_eq!(purses.take(), [only, only]);
    assert!(
        pays_last(&gateway, 1, only, None),
        "a pull that cost nothing"
    );
    purses.set(only, Purse::Pays);
    purses.unsized_blobs.lock().unwrap().push(OTHER);
    let head = send(&gateway, Method::HEAD, "decdn.test", &raw, &[]).await;
    assert_eq!(head.header(header::CONTENT_LENGTH), Some("11"));
    assert!(pays_last(&gateway, 1, only, None), "a size lookup");
    served(&gateway, "decdn.test", &raw).await;
    assert!(!pays_last(&gateway, 1, only, None), "a paid pull");
}

/// The response to `GET path` on `host`, its body not read.
async fn opened(gateway: &Arc<Gateway>, host: &str, path: &str) -> Response<Body> {
    let req = Request::builder()
        .uri(path)
        .header(header::HOST, host)
        .body(Full::new(Bytes::new()))
        .unwrap();
    Arc::clone(gateway).handle(req).await
}

/// A body whose pull was running when the capability stopped for funding
/// leaves it last; the next paid one gives it its place back.
#[tokio::test]
async fn a_body_older_than_the_stop_restores_no_capability() {
    let purses = Purses::site();
    let (gateway, _dir, _) = purse_gateway(&purses).await;
    let only = hold_on(&gateway, 1, &[]);
    let raw = format!("/{}", alloy::hex::encode(OTHER));
    purses.set(only, Purse::Waits);
    let running = opened(&gateway, "decdn.test", &raw).await;
    assert_eq!(running.status(), StatusCode::OK);
    purses.set(only, Purse::Empty);
    let refused = request(&gateway, "decdn.test", &raw, &[]).await;
    assert_eq!(refused.status, StatusCode::SERVICE_UNAVAILABLE);
    purses.resume.notify_one();
    let body = running.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(body, "other bytes");
    assert!(pays_last(&gateway, 1, only, None), "the older pull");
    purses.set(only, Purse::Pays);
    served(&gateway, "decdn.test", &raw).await;
    assert!(!pays_last(&gateway, 1, only, None), "a later pull");
}

/// A pull starts when the gateway hands it to the worker: a stop before its
/// first byte is later than it.
#[tokio::test]
async fn a_pull_with_no_byte_yet_is_older_than_the_stop() {
    let purses = Purses::site();
    let (gateway, _dir, _) = purse_gateway(&purses).await;
    let only = hold_on(&gateway, 1, &[]);
    let raw = format!("/{}", alloy::hex::encode(OTHER));
    purses.set(only, Purse::Late);
    let (body, ()) = tokio::join!(served(&gateway, "decdn.test", &raw), async {
        while purses.pulls.lock().unwrap().is_empty() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        purses.set(only, Purse::Empty);
        let refused = request(&gateway, "decdn.test", &raw, &[]).await;
        assert_eq!(refused.status, StatusCode::SERVICE_UNAVAILABLE);
        purses.resume.notify_one();
    });
    assert_eq!(body, "other bytes");
    assert!(pays_last(&gateway, 1, only, None));
}

/// A stop counts from when the pull stopped, not from when the chain read that
/// follows it ends: a pull that starts during the read and is paid gives the
/// capability its place back, whether it ends before the read or after it.
#[tokio::test]
async fn a_pull_paid_during_the_read_after_a_stop_restores_the_capability() {
    let owner = PrivateKeySigner::random();
    let id = alloy::primitives::B256::repeat_byte(1);
    let raw = format!("/{}", alloy::hex::encode(OTHER));
    for pull_ends_first in [true, false] {
        let chain = Chain::holding(owner.address(), &[(id, 2_000_000)])
            .serve_held()
            .await;
        let purses = Purses::site();
        let gateway = gateway_on_chain(&chain.url, purses.clone()).await;
        let (_, _, only) = hold_signed(&gateway, &owner, 1);
        purses.set(only, Purse::Empty);
        let (read_ended, when_read_ended) = oneshot::channel::<()>();
        let stop = async {
            let (status, _) = get(&gateway, &raw).await;
            assert_eq!(status, StatusCode::PAYMENT_REQUIRED);
            let _ = read_ended.send(());
        };
        let later = async {
            chain.arrived(1).await;
            purses.set(only, Purse::Waits);
            let running = opened(&gateway, "127.0.0.1:8484", &raw).await;
            assert_eq!(running.status(), StatusCode::OK);
            if !pull_ends_first {
                chain.answer();
                when_read_ended.await.unwrap();
            }
            purses.resume.notify_one();
            let body = running.into_body().collect().await.unwrap().to_bytes();
            assert_eq!(body, "other bytes");
            chain.answer();
        };
        tokio::join!(stop, later);
        assert!(
            !pays_last(&gateway, 1, only, None),
            "the pull ends first: {pull_ends_first}"
        );
    }
}

/// A stop that the chain explains drops the capability with its turn.
#[tokio::test]
async fn a_stop_the_chain_explains_leaves_no_turn() {
    let owner = PrivateKeySigner::random();
    let id = alloy::primitives::B256::repeat_byte(1);
    let raw = format!("/{}", alloy::hex::encode(OTHER));
    for (remaining, spent) in [(2_000_000, 500), (1_000_000, 0)] {
        let mut chain = Chain::holding(owner.address(), &[(id, remaining)]);
        chain.auth = decdn_incentive::payment_pool::PaymentPool::Authorization {
            cap: 500,
            expiry: u64::MAX,
            spent,
        };
        let chain = chain.serve().await;
        let purses = Purses::site();
        let gateway = gateway_on_chain(&chain.uri(), purses.clone()).await;
        let (_, _, only) = hold_signed(&gateway, &owner, 1);
        purses.set(only, Purse::Empty);
        get(&gateway, &raw).await;
        assert_eq!(purses.take(), [only]);
        assert_eq!(held_now(&gateway), []);
        assert_eq!(gateway.delegates().turns_held(), 0);
    }
}

/// As [`a_body_older_than_the_stop_restores_no_capability`], for a body the
/// server drops at its declared length.
#[tokio::test]
async fn a_dropped_body_older_than_the_stop_restores_no_capability() {
    let purses = Purses::site();
    let (gateway, _dir, _) = purse_gateway(&purses).await;
    let only = hold_on(&gateway, 1, &[]);
    let raw = format!("/{}", alloy::hex::encode(OTHER));
    for older in [true, false] {
        purses.set(only, Purse::Waits);
        let mut running = None;
        if older {
            running = Some(opened(&gateway, "decdn.test", &raw).await);
        }
        purses.set(only, Purse::Empty);
        let refused = request(&gateway, "decdn.test", &raw, &[]).await;
        assert_eq!(refused.status, StatusCode::SERVICE_UNAVAILABLE);
        purses.set(only, Purse::Waits);
        let running = match running {
            Some(running) => running,
            None => opened(&gateway, "decdn.test", &raw).await,
        };
        purses.resume.notify_one();
        let mut body = running.into_body();
        let mut read = 0;
        while read < "other bytes".len() {
            let frame = body.frame().await.unwrap().unwrap();
            read += frame.into_data().unwrap().len();
        }
        drop(body);
        settled(&gateway).await;
        assert_eq!(pays_last(&gateway, 1, only, None), older);
    }
}

/// As [`a_body_older_than_the_stop_restores_no_capability`], for a bundle's
/// manifest.
#[tokio::test]
async fn a_manifest_older_than_the_stop_restores_no_capability() {
    for older in [true, false] {
        let purses = Purses::site();
        let (gateway, _dir, site_host) = purse_gateway(&purses).await;
        let only = hold_on(&gateway, 1, &[]);
        let raw = format!("/{}", alloy::hex::encode(OTHER));
        let stop = async {
            purses.set(only, Purse::Empty);
            let refused = request(&gateway, "decdn.test", &raw, &[]).await;
            assert_eq!(refused.status, StatusCode::SERVICE_UNAVAILABLE);
        };
        let mut stop = Some(stop);
        if !older {
            stop.take().unwrap().await;
            purses.take();
        }
        purses.set(only, Purse::Waits);
        let (page, ()) = tokio::join!(request(&gateway, &site_host, "/a.txt", &[]), async {
            while purses.pulls.lock().unwrap().is_empty() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            if let Some(stop) = stop {
                stop.await;
            }
            // The entry's own pull pays nothing, so it restores nothing.
            purses.set(only, Purse::Free);
            purses.resume.notify_one();
        });
        assert_eq!(page.body, "abc");
        assert_eq!(pays_last(&gateway, 1, only, None), older);
    }
}

/// A body the cache serves gives no capability its place back.
#[tokio::test]
async fn a_cache_hit_restores_no_capability() {
    let dir = tempfile::tempdir().unwrap();
    let text = cached_text();
    let len = u64::try_from(text.len()).unwrap();
    let (cache, hash) = cache_holding(&dir.path().join("cache"), text.as_bytes(), (0, len)).await;
    let gateway = cached_public_gateway(cache, dir.path()).await;
    let only = hold_on(&gateway, 1, &[]);
    let id = alloy::primitives::B256::repeat_byte(1);
    gateway.delegates().demote(&(TEST_POOL, id, only), None);
    let cached = format!("/{}", alloy::hex::encode(hash));
    assert_eq!(served(&gateway, "decdn.test", &cached).await, text);
    assert_eq!(gateway.metrics.snapshot().cache_hits, 1);
    assert!(pays_last(&gateway, 1, only, None));
}

/// The server drops a body once it has read the declared length, before the
/// pull reports: the paid pull still gives its capability its place back. A
/// body dropped before that length does not.
#[tokio::test]
async fn a_body_dropped_at_its_length_counts_as_paid() {
    let purses = Purses::site();
    let (gateway, _dir, _) = purse_gateway(&purses).await;
    let only = hold_on(&gateway, 1, &[]);
    let id = alloy::primitives::B256::repeat_byte(1);
    gateway.delegates().demote(&(TEST_POOL, id, only), None);
    let raw = format!("/{}", alloy::hex::encode(OTHER));
    for (read, last) in [(false, true), (true, false)] {
        let req = Request::builder()
            .uri(&raw)
            .header(header::HOST, "decdn.test")
            .body(Full::new(Bytes::new()))
            .unwrap();
        let response = Arc::clone(&gateway).handle(req).await;
        assert_eq!(response.headers()[header::CONTENT_LENGTH], "11");
        let mut body = response.into_body();
        if read {
            let frame = body.frame().await.unwrap().unwrap();
            assert_eq!(frame.into_data().unwrap(), "other bytes");
        }
        drop(body);
        settled(&gateway).await;
        assert_eq!(pays_last(&gateway, 1, only, None), last);
    }
}

/// With every DNS lookup of the minute spent, a custom host that a held
/// capability names still resolves, as a `Host` and in `/_host`. One with a
/// DNS record alone waits, and so does one that an unscoped capability could
/// pay for, and one that only a capability about to expire names.
#[tokio::test]
async fn a_host_a_capability_names_resolves_with_the_lookups_spent() {
    let names = Names::of(&[
        ("www.example.com", 7),
        ("check.example.com", 7),
        ("stranger0.example.com", 7),
        ("stranger1.example.com", 7),
        ("stranger2.example.com", 7),
        ("brief.example.com", 7),
    ]);
    let (gateway, _logs, _) = public_gateway_naming(names).await;
    hold(
        &gateway,
        unsigned_pointer(7, BLOB, 1),
        Address::repeat_byte(7),
    );
    hold_on(&gateway, 1, &["www.example.com", "check.example.com"]);
    hold_on(&gateway, 2, &[]);
    {
        let mut delegates = gateway.delegates();
        let signer = delegates.pending();
        let expiry = now_secs() + EXPIRY_MARGIN_SECS + custom_host::UNNAMED_SECS;
        let brief = grant(signer, 3, expiry);
        delegates
            .register(
                brief,
                RICH_POOL,
                hosts(&["brief.example.com"]),
                Limits::default(),
            )
            .unwrap();
    }
    // A round counts only when no minute turned in it.
    let mut n = 0;
    for stranger in ["stranger0", "stranger1", "stranger2"] {
        let spent = loop {
            n += 1;
            let name = format!("h{n}.example.com");
            let answer = request(&gateway, &name, "/", &[]).await;
            if answer.status == StatusCode::TOO_MANY_REQUESTS {
                break now_secs() / 60;
            }
        };
        let paid = request(&gateway, "WWW.example.com:443", "/a.txt", &[]).await;
        assert_eq!((paid.status, paid.body.as_str()), (StatusCode::OK, "abc"));
        let check = "/_host?domain=check.example.com";
        let checked = request(&gateway, "decdn.test", check, &[]).await;
        assert_eq!(checked.status, StatusCode::OK, "{}", checked.body);
        let stranger = request(&gateway, &format!("{stranger}.example.com"), "/", &[]).await;
        let brief = request(&gateway, "brief.example.com", "/", &[]).await;
        if now_secs() / 60 == spent {
            assert_eq!(stranger.status, StatusCode::TOO_MANY_REQUESTS);
            assert_eq!(brief.status, StatusCode::TOO_MANY_REQUESTS);
            return;
        }
    }
    unreachable!("the minute turned in every round");
}
