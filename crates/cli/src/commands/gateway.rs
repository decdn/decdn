//! `decdn gateway`: serve `decdn:` URIs (#2449) to a browser over loopback
//! HTTP.
//!
//! **Content.** `GET /<hash>[/<path>][?ns=<id>]` serves
//! `decdn:<hash>[/<path>][?ns=<id>]`. A blob or a bundle entry streams its
//! verified bytes in order as they arrive; a whole bundle (`/<hash>/`) gets an
//! HTML index of its entries. The gateway pays for it with the capabilities
//! it holds (**Capabilities**). `HEAD` gets 405, since answering it would
//! cost a paid pull. A browser's navigation to a bundle or an entry
//! redirects to the bundle's site, at no cost.
//!
//! **Sites.** Every bundle is also a website on its own browser origin,
//! `http://[<ns>-]<hash32>.localhost:<port>/` (`site`), so its pages run
//! isolated from every other bundle and from the gateway, with no extension.
//! `/` serves the bundle's `index.html` (or a file list), `/<path>` the entry
//! at `<path>`, and a directory path its `index.html`. A path with no entry
//! and no directory serves the entry `<path>.html`, when its last segment
//! has no `.`; a path that names nothing answers 404 with the bundle's root
//! `404.html`, or with a line of text. `GET` and `HEAD` resolve a path in
//! that one order (`site::lookup`). HTML, SVG and scripts
//! are served as themselves, with no `Content-Security-Policy`, as a web
//! host serves a site: a page calls the APIs and loads the assets it names,
//! and a publisher who wants a policy ships it in the page as a `<meta
//! http-equiv>`. A site's `decdn:` URIs are rewritten as the page streams
//! (`rewrite`) to `/_decdn/<hash>…` on the site's own origin, which serves
//! that content (and, for a directory, its `index.html`) to the page's own
//! requests and redirects a navigation to the other bundle's site. The
//! browser's `Sec-Fetch-*` headers decide what may spend on a site origin
//! (`site::may_spend`), and a site pays with the capabilities the gateway
//! holds, as a content request does. On a loopback gateway, a top-level
//! navigation to a site from a page on another site gets an interstitial
//! that names the site, and the site serves nothing for that navigation.
//! The interstitial's Continue links to its own URL, a same-origin
//! navigation, which the site serves; a typed URL, a bookmark and the
//! site's own links open it directly (`consent`). The API paths answer on the gateway origin only.
//!
//! **Capabilities.** A capability (ADR 003 § Capability delegation) lets a
//! delegate key the gateway holds spend from a pool, so a pool owner funds a
//! gateway with no funded wallet on its machine. The gateway holds at most one
//! pending key, which no capability claims yet: `GET /_delegate` returns its
//! address and creates it when there is none, so repeated calls get the same
//! address until a capability claims the key. `PUT /_capability` takes a
//! `dcap1:` capability issued to a key the gateway holds, and its owner
//! signature must recover the on-chain owner of its pool on one of the
//! configured `PaymentPool` contracts, which every pull it pays for then
//! pays through (`capability_pool`). It also takes the capability's terms,
//! which the same key signs: whether it pays for any request or only for the
//! chosen content of the hosts it names, and its size limits (`terms`). A key
//! holds at most one capability per pool, a pool id on one contract: a key
//! the gateway does not hold, or a second capability from one pool, answers
//! 409.
//! A zero cap, or an expiry already inside the expiry margin nodes apply
//! ([`EXPIRY_MARGIN_SECS`]), is refused before the chain is read.
//! `GET /_capability` lists the capabilities in the order they were
//! registered, which is the order the gateway pays with them (`delegates`): a
//! pull goes to the first one, and when a pull fails the gateway
//! reads the chain for whether that capability can still pay. One that
//! cannot (its issuer is revoked, or its registration is spent or expired) is
//! dropped, every capability of a pool that is not open or holds too little
//! for one is dropped with it, and the next one takes the request. The gateway
//! also reads every such pool at an interval, and drops the same ones. One inside the expiry
//! margin is dropped too. A capability whose pull stops for funding that the
//! chain does not explain stays, and pays last on that host until a pull that
//! starts later ends whole and is paid with it there. The gateway holds several at once, so an
//! operator registers the next capability before the current one runs low. It
//! holds as many from one pool as the pool's balance covers
//! (`capability_pool`), and answers 422 to one more. These routes take no
//! credential: nothing they do spends money without a pool owner's signature,
//! and an operator who wants authentication puts a proxy in front. Keys and
//! capabilities live in memory only: a restart drops every one, and the
//! operator provisions them again.
//!
//! **Boundaries.** A loopback gateway takes no token. Every request passes
//! a browser-header check instead (`site::browser_gate`). A top-level `GET`
//! navigation passes from anywhere, so a link on any page opens content.
//! Every other request from a page on another site (`Sec-Fetch-Site:
//! cross-site`), from a page whose `Origin` is none of the gateway's own
//! origins, or from a browser that sends no `Sec-Fetch-Site` (one with an
//! `Origin`, or a `User-Agent` that starts `Mozilla/`) gets 403. A client
//! outside a browser sends none of these and passes. So another page can
//! make the gateway pay only for content the browser opens as a whole page.
//! A link on another site opens a site's pages, which spend on what they
//! load, only once the user continues past its interstitial, and each link
//! from another site asks again (`consent`).
//! It answers nothing cross-origin, so a page reads no response. The gateway
//! listens on loopback only and checks `Host` against DNS rebinding: it
//! answers its own loopback names and well-formed site names on its port,
//! nothing else.
//!
//! **Public.** With `--public-url <origin>` the gateway serves anyone at that
//! origin, behind a proxy that terminates TLS: `<origin>/<hash>[/<path>]`,
//! every bundle as a site at `<scheme>://[<ns>-]<hash32>.<host>/`, and a
//! namespace at `<scheme>://<ns>.<host>/` once it has a pointer here. There
//! is no token. It pays with the capabilities it holds, as a loopback gateway
//! does, and with nothing else: a gateway holds no keystore and no pool of
//! its own, so an operator funds it from outside and replaces its machine with
//! nothing to tear down. The capabilities' caps bound what it spends. A
//! request nothing can pay for answers `503` with the canonical `decdn:` URI
//! in a `Link` header and a JSON body, so a paying client continues on its
//! own.
//! An entry's pull is capped at the size its manifest declares, so a manifest
//! cannot make the gateway pay for more than it says, and a declared size is
//! what `Content-Length` counts on. A raw blob's size is
//! one a holder proves: every node that states a size sends a size proof,
//! which the fetch verifies against the hash before it uses the size (ADR
//! 005 § Bounded byte ranges). Before the response, the gateway
//! resolves the holders of a raw blob of unknown size and takes the first
//! size one proves, paying for one chunk group at most. A loopback gateway
//! does the same, on the capability that pays. A sized response takes one
//! `Range`: the response is `206` over exactly that window, the pull pays
//! only for the chunk-group-aligned span around it (ADR 038), and a window
//! past the end is `416`; a range the gateway cannot honour (several, a
//! rewritten page, a raw blob of unknown size) is ignored, as HTTP
//! allows, so a `curl -r`, a resumed download and a BEP 19 webseed all work.
//! `HEAD` on an entry is answered from the bundle manifest, at no pull of the
//! entry, and on a raw blob from its verified size, at no pull at all; a
//! raw blob of unknown size first learns its size, as its `GET` would. The
//! API paths answer on the bare host alone and `404` on every other,
//! and a site's `Sec-Fetch-*` headers decide nothing: the gateway pays.
//! Every answer is readable by every origin (`readable_anywhere`), and
//! `OPTIONS` is a preflight (`public_preflight`). A pull runs a small
//! read-ahead (`PUBLIC_READ_AHEAD_BYTES`), so a client that connects and
//! drops leaves little paid and undelivered. An upstream failure answers a
//! bare `502`, with the detail in the log.
//!
//! Every gateway keeps its buyer store in a directory that ends with the
//! process, as the in-memory keys whose lanes it records do.
//!
//! **State.** Every gateway counts what it served, refused and failed
//! (`metrics`). `GET /_status` returns that, the pulls in flight, the
//! capabilities, a public gateway's pointers, and what the
//! buyer-pool store holds, with each capability key's spend, as one JSON
//! document (`status`), which `decdn dashboard` polls and an operator's
//! controller reads to see what is left of each capability. Every gateway
//! answers it on its bare host, with no token. `--metrics-listen` serves
//! `GET /metrics` (Prometheus text) and `/_status` on a loopback address, for
//! the operator. The dashboard's own polls are not counted.
//!
//! **Pointers.** `PUT /_pointer` on the bare host takes a namespace pointer
//! (`pointer`): an EIP-712 record, signed by the namespace's owner on the
//! `PublisherRegistry` the gateway runs against, that names the bundle
//! `<ns>.<host>` serves. The gateway recovers the signer, reads the owner
//! on-chain, and stores the pointer under `<data-dir>/pointers/<ns>.json`
//! when its `seq` is above every one stored from that signer. The owner
//! lookups come out of a budget per minute (`POINTER_LOOKUPS_PER_MINUTE`),
//! so an anonymous flood of pointers costs the operator's RPC no more than
//! that; a signer the gateway stored a pointer from before draws on a budget
//! of its own per namespace (`KNOWN_SIGNER_LOOKUPS_PER_MINUTE`), which neither
//! a stranger's keys nor a former owner's can spend, so the flood does not
//! keep a publisher from updating. A first pointer, or a new owner's, waits for the shared budget;
//! limits per client belong on the proxy, which knows the client. Pointer
//! writes run one at a time, lookup included, so a stale owner read never
//! overtakes a fresher one. `decdn publish point` signs and sends one.
//! Sites are separate browser origins; they are separate sites, with their
//! own cookies and site-scoped state, only when the public host is a public
//! suffix: the operator registers it on the Public Suffix List, as
//! `github.io` is.
//!
//! **Pulls.** Every pull runs the blob fetch of `decdn get` with its bytes
//! going to the HTTP response, on one long-lived worker thread: the endpoint,
//! the buyer-pool store and the connections to nodes are built once per
//! gateway run, and up to 16 pulls stream at once, so a response whose reader
//! stops holds only its own pull.
//!
//! **Cache.** Every pull streams into a [`CacheEngine`] under
//! `<data-dir>/cache` (`fetch::CacheStores`), which keeps each chunk group
//! verified against the blob's hash. A request whose bytes the cache holds,
//! the whole blob or its one `Range`, at the size a holder proved, is served
//! out of the cache (`Gateway::cache_hit`): no pull and no capability spent,
//! so a gateway that holds nothing that can pay still serves it
//! (`Gateway::cached_only`). A manifest the cache holds whole is
//! read from it with no pull. A blob the cache holds whole answers `HEAD` and gives
//! its length with no size lookup. A request the cache holds only part of
//! streams as a pull, which fetches only what the cache lacks. A hit counts as a use for eviction, and no entry a pull is
//! filling or a hit is reading is released. The eviction loop holds the cache under `--cache-mb`, and
//! under what keeps the node's default free-disk margin on the volume;
//! `--cache-mb 0` turns the cache off and each pull fills a scratch directory
//! that ends with it.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use alloy::primitives::{Address, B256, U256};
use anyhow::Context as _;
use bytes::Bytes;
use decdn_client::bundle::{BundleManifest, MalformedManifest};
use decdn_client::session::ChainConfig;
use decdn_client::uri::{DecdnUri, UriTarget};
use decdn_common::address::parse_nonzero_address;
use decdn_common::cli::fetch::DEFAULT_MAX_BLOB_MB;
use decdn_common::cli::{self, ClientFetchArgs, GatewayArgs};
use decdn_common::config::{FileConfig, inside_capability_expiry_margin, load_file_config};
use decdn_common::redact::{sanitize_err_chain, sanitize_error_sources};
use decdn_incentive::publisher_registry::PublisherRegistry;
use decdn_incentive::{CapabilityGrant, Deployment, PoolId};
use http_body_util::{BodyExt as _, Limited, StreamBody};
use hyper::body::{Body as HttpBody, Frame};
use hyper::{HeaderMap, Method, Request, Response, StatusCode, header};
use tokio::io::{AsyncReadExt as _, DuplexStream};
use tokio::net::TcpListener;
use tokio::sync::{Mutex, Semaphore, SemaphorePermit, mpsc, oneshot};

use decdn_cache::{CacheEngine, CacheMetrics, Flights};

use super::capability_pool::{
    CapabilityPoolError, MatchedPool, Standing, capability_pool, read_pool_signer, short_pools,
    standing,
};
use super::fetch::{
    BlobFetch, CacheStores, Credential, MALFORMED_MANIFEST, MAX_MANIFEST_BYTES, manifest_cap_mb,
    resolve_chain,
};
use super::local_http::{
    self, Body, allowed_hosts, full, host_header, json, private_dir, text, typed,
};
use crate::known_chains;

mod blacklist;
mod challenge;
mod consent;
mod custom_host;
mod delegates;
mod metrics;
pub(crate) mod pointer;
mod rewrite;
mod routes;
mod served;
mod site;
mod status;
pub(crate) mod terms;
mod worker;

use delegates::{Capability, Delegates, Select};
use metrics::Metrics;
use pointer::{Pointers, SetError, SignedPointer, pointer_domain};
use rewrite::Rewrite;
use site::{Route, Site, SiteDomain};
use terms::{Limits, SignedTerms, terms_domain};
use worker::{Bounds, DelegateKey, Ended, FetchBackend, Job, PullWorker, Refused};

/// The capability expiry margin nodes apply at the default redeem interval
/// (ADR 003 § Revocation): inside it a node accepts no voucher under the
/// capability, so the gateway pays with it no more and refuses to register
/// one already inside it.
pub const EXPIRY_MARGIN_SECS: u64 = decdn_common::config::capability_expiry_margin_secs(
    decdn_common::config::DEFAULT_REDEEM_INTERVAL_SECS,
);

/// The largest `PUT /_capability` or `PUT /_pointer` body.
const MAX_BODY_BYTES: usize = 64 * 1024;

/// The most on-chain owner lookups `PUT /_pointer` makes per minute. A
/// publisher points a namespace a few times a day; past the budget the
/// answer is 429 until the minute turns, and the operator's RPC is not an
/// anonymous caller's to spend.
const POINTER_LOOKUPS_PER_MINUTE: u32 = 60;

/// The owner lookups per minute a signer the gateway stored a pointer from
/// before gets on that namespace, apart from the shared budget. Such a
/// signer was the owner once, so a stranger's keys cannot spend this; a
/// publisher updates a few times a day.
const KNOWN_SIGNER_LOOKUPS_PER_MINUTE: u32 = 10;

/// How long an owner lookup may take. The lookup runs under the pointer
/// write lock, so a hung RPC would otherwise hold every pointer write.
const OWNER_LOOKUP_TIMEOUT: Duration = Duration::from_secs(15);

/// The least time between two chain reads of whether one capability can pay
/// ([`Gateway::standing`]).
const CAPABILITY_CHECK_INTERVAL: Duration = Duration::from_secs(30);

/// The time between two passes of [`Gateway::check_pools`]. A closed pool pays
/// its USDC back to its owner only after the contract's grace window, which a
/// deployment sets above 24 hours (`MIN_DISPUTE_WINDOW` in
/// `DeployPaymentPool.s.sol`). So more than a hundred passes see a closed
/// pool, and drop its capabilities, before its USDC can fund another one.
/// USDC that a node redeems leaves the pool with no such window, and the next
/// pass sees it gone. A pass costs the operator's RPC one read for each pool.
const POOL_CHECK_INTERVAL: Duration = Duration::from_mins(10);

/// A gateway pull that makes no verified progress for this long gives up, so
/// a stuck request does not hold its pull slot. It is the gateway's default
/// for `--give-up-after-secs`. The same limit bounds how long a pull's write
/// waits on a response that does not read, so a client that stops reading
/// frees its slot.
const GIVE_UP_AFTER_SECS: u64 = 120;

/// A public gateway's default for `--max-blob-mb`: an anonymous client asks
/// and the gateway's capabilities pay, so a response that would pull more
/// than this answers 413 unless the operator raises the flag. A loopback
/// gateway keeps [`DEFAULT_MAX_BLOB_MB`]: its user is the one who pays.
const PUBLIC_MAX_BLOB_MB: u64 = 10;

/// The most pulls that run at once; a request past it waits for a slot, up to
/// [`MAX_QUEUED_PULLS`]. Each pull stripes across up to `--max-sources`
/// holders, so this also bounds the streams the gateway opens on one node's
/// connection. A public gateway sees its proxy, not the client, so a
/// per-client limit belongs on the proxy. A pull has no overall deadline, and
/// no speed ends it: a large blob from slow holders is a legitimate pull.
/// `--min-throughput-bps` only moves it to another holder.
const MAX_PULLS: usize = 16;

/// The most pulls that wait for a slot while every slot runs one. A request
/// past it is refused at once ([`busy`]). A request whose client goes away
/// gives up its place.
const MAX_QUEUED_PULLS: usize = 4 * MAX_PULLS;

/// The seconds a client waits before it retries a request the gateway
/// refused as busy: about the time a slot takes to turn over.
const BUSY_RETRY_SECS: u64 = 2;

/// The most parsed manifests the gateway keeps.
const MAX_CACHED_MANIFESTS: usize = 16;

/// The manifest bytes the cache keeps across all its entries. The newest
/// entry stays even when it alone exceeds this.
const MANIFEST_CACHE_BYTES: usize = 64 << 20;

/// The most hashes the gateway remembers as no bundle manifest. A blob that
/// is no manifest never becomes one, since its hash fixes its bytes, so a
/// repeat bundle request for a kept hash answers `404` with no pull. Only a
/// verdict on verified bytes or a proven size is kept: a pull that fails
/// upstream or on funding leaves no entry.
const MAX_NOT_MANIFESTS: usize = 1024;

/// How long the gateway remembers a blob no node holds ([`Missing`]): a
/// repeat request inside it answers 404 and starts no pull. Short, since a
/// `NotFound` also means "not now" (a node that sheds load says it too).
const MISSING_FOR: Duration = Duration::from_secs(30);

/// The most blobs the gateway remembers as missing.
const MAX_MISSING: usize = 1024;

/// The manifest bytes the gateway buffers at once over every fill in flight:
/// four buffers at the manifest cap ([`MAX_MANIFEST_BYTES`]). A fill takes
/// budget for its buffer as the buffer grows, so a pull still looking for a
/// holder, or one whose bytes trickle in, holds only what it has buffered. A
/// fill that would pass the budget fails at once instead of waiting: a fill
/// that waited would keep its pull's worker slot idle, and two fills that
/// each hold part of the budget would wait on each other. The budget counts
/// manifest buffers only: a fill's worker slot and its first-chunk read
/// buffer fall outside it. The refusal is the busy `429` ([`busy`]), and it
/// comes after the pull has started and read its first frame.
const MANIFEST_BUFFER_BYTES: usize = 4 * MAX_MANIFEST_BYTES;

/// The most bytes of text a not-manifest verdict keeps. A parse error quotes
/// the publisher's paths and hash strings, which a manifest under the cap can
/// make megabytes long.
const MAX_VERDICT_TEXT: usize = 1024;

/// The duplex buffer between a pull and its HTTP response.
const PIPE_BYTES: usize = 1 << 20;

/// The pull worker's bounds.
const PULL_BOUNDS: Bounds = Bounds {
    pulls: MAX_PULLS,
    queued: MAX_QUEUED_PULLS,
};

/// The read size for response chunks: one frame. Each running or waiting
/// pull holds one such buffer for its first frame, so the pulls hold at most
/// `(MAX_PULLS + MAX_QUEUED_PULLS) * CHUNK_BYTES` (20 MiB) of them. A
/// response keeps its pull while it reads each frame within the stall limit
/// ([`GIVE_UP_AFTER_SECS`] by default), so a response that reads slower than
/// about 2 KiB/s loses its slot; clients that each read a little faster can
/// still hold every slot, and a per-client limit belongs on the proxy.
const CHUNK_BYTES: usize = 256 * 1024;

/// The read-ahead window of a public gateway's pulls: how far a pull runs,
/// and pays, ahead of what its response has taken. Small, so a dropped
/// response leaves little paid and undelivered; the client raises it to its
/// pull-window floor when this is below it.
const PUBLIC_READ_AHEAD_BYTES: u64 = 2 << 20;

/// Run the gateway until Ctrl-C, or until its cache store is dead.
///
/// # Errors
///
/// When `--listen` is not a loopback address and `--public-url` is not set,
/// when the gateway is given keystore or capability flags, when
/// `--public-url` is not an `http(s)` origin, when the data dir or listener
/// cannot be set up, when the chain coordinates or a public
/// gateway's `PublisherRegistry` cannot be resolved, when a stored pointer is
/// damaged, or when the cache store dies while the gateway runs: only a new
/// process opens it again.
pub async fn gateway(args: &GatewayArgs, config_path: Option<&Path>) -> anyhow::Result<()> {
    let public_url = args.public.public_url.clone();
    if let Some(url) = &public_url {
        anyhow::ensure!(
            matches!(url.scheme(), "http" | "https")
                && url.host_str().is_some()
                && url.path() == "/"
                && url.query().is_none()
                && url.fragment().is_none(),
            "--public-url must be an http(s) origin with no path, such as https://decdn.link"
        );
    } else {
        anyhow::ensure!(
            args.listen.ip().is_loopback(),
            "--listen must be a loopback address unless --public-url is set"
        );
    }
    let mut common = fetch_flags(&args.common)?;
    let file = load_file_config(config_path)?;
    fill_chain_defaults(&mut common, &file)?;
    let resolved = resolve_chain(&common, &file)?;
    let flags = ListFlags {
        region: resolved.site.region.as_deref(),
        content_blacklist: args.content_blacklist_address.as_deref(),
        public: public_url.is_some(),
    };
    let follow = follow_lists(flags, &file, &resolved.config)?;
    let chain = resolved.config;
    // A gateway on the wrong chain fails at startup, not on its first pull.
    chain.verify().await?;
    let stall = Duration::from_secs(*common.give_up_after_secs.get_or_insert(GIVE_UP_AFTER_SECS));
    fill_blob_cap(&mut common, public_url.is_some());
    let root = common
        .data_dir
        .clone()
        .unwrap_or_else(|| cli::common::expand_tilde(Path::new("~/.decdn/gateway")));
    private_dir(&root)?;
    let temp_store = store_dir(&root)?;
    common.data_dir = Some(temp_store.path().to_path_buf());
    let (sites, public) = mode(args, &root, chain.governance.chain_id, &file)?;

    let listener = TcpListener::bind(args.listen)
        .await
        .with_context(|| format!("listen on {}", args.listen))?;
    let cache = open_cache(&root, args.cache_mb, common.max_blob_mb()).await?;
    let eviction = cache
        .as_ref()
        .map(|(engine, metrics)| start_eviction(engine, metrics, args.cache_mb, &root));
    let cache = cache.map(|(engine, _)| engine);
    let listed = Arc::new(blacklist::Listed::default());
    let lists = start_lists(follow, &listed, cache.as_ref()).await?;
    let pulls = PullWorker::start(
        FetchBackend {
            common: common.clone(),
            config_path: config_path.map(Path::to_path_buf),
            cache: cache.clone().map(CacheStores::new),
        },
        PULL_BOUNDS,
        stall,
    )
    .await
    .context("start the gateway's pull worker")?;
    let gateway = Arc::new(Gateway {
        common,
        chain,
        delegates: std::sync::Mutex::default(),
        pulls,
        cache: cache.clone(),
        manifests: std::sync::Mutex::new(ManifestCache::default()),
        not_manifests: std::sync::Mutex::new(NotManifests::default()),
        missing: std::sync::Mutex::default(),
        listed,
        manifest_fills: Flights::default(),
        manifest_buffer: Semaphore::new(MANIFEST_BUFFER_BYTES),
        hosts: allowed_hosts(args.listen),
        sites,
        metrics: Metrics::default(),
        active: std::sync::Mutex::new(HashMap::new()),
        next_pull: AtomicU64::new(0),
        started: Instant::now(),
        started_unix: now_secs(),
        listen: args.listen,
        public,
    });

    if let Some(metrics) = args.metrics_listen {
        let listener = TcpListener::bind(metrics)
            .await
            .with_context(|| format!("listen for metrics on {metrics}"))?;
        tokio::spawn(serve_metrics(Arc::clone(&gateway), listener));
    }
    announce(&gateway);
    let ended = serve_until_stopped(&gateway, &listener, lists, eviction, cache.as_ref()).await;
    drop(temp_store);
    ended
}

/// Serve until Ctrl-C or until the eviction loop ends, then stop the refresh of
/// the takedown `lists` and the pull worker, and close `cache`. The lists stop
/// first, because an enforcement over a closed store fails. The worker's queued
/// lane writes land before this returns, unless they hang on a dead cache store.
///
/// # Errors
///
/// The eviction loop ended by itself ([`close_cache`]).
async fn serve_until_stopped(
    gateway: &Arc<Gateway>,
    listener: &TcpListener,
    lists: Option<tokio::task::JoinHandle<()>>,
    mut eviction: Option<Eviction>,
    cache: Option<&CacheEngine>,
) -> anyhow::Result<()> {
    serve(gateway, listener, until_stopped(eviction.as_mut())).await;
    if let Some(lists) = lists {
        lists.abort();
    }
    let limit = DEAD_STORE_CLOSE;
    if bound(eviction.as_mut(), limit, gateway.pulls.stop())
        .await
        .is_none()
    {
        tracing::error!("the gateway's pull worker does not stop; leaving it behind");
    }
    close_cache(eviction, cache.map(CacheEngine::shutdown), limit).await
}

/// The cache's running eviction loop, from [`start_eviction`].
struct Eviction {
    /// Ends the loop at its next tick once it fires or drops. The loop holds the
    /// other half, so this closes when the loop ends.
    stop: oneshot::Sender<()>,
    /// The loop. Its error is why the store is dead.
    sweeping: tokio::task::JoinHandle<decdn_cache::CacheResult<()>>,
}

/// Resolve once the eviction loop ended by itself: the cache store is dead, or
/// the loop panicked. A gateway with no cache has no loop, so this never
/// resolves.
async fn loop_ended(eviction: Option<&mut Eviction>) {
    match eviction {
        Some(eviction) => eviction.stop.closed().await,
        None => std::future::pending().await,
    }
}

/// Resolve on Ctrl-C, or once the eviction loop ended by itself: a gateway that
/// serves on without it fills the disk.
async fn until_stopped(eviction: Option<&mut Eviction>) {
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        () = loop_ended(eviction) => {}
    }
}

/// Run `step`, a part of the shutdown that can wait on the cache store. Once the
/// eviction loop ended by itself, `step` has `limit` left; `None` says that it
/// did not end in that time.
async fn bound<T>(
    eviction: Option<&mut Eviction>,
    limit: Duration,
    step: impl Future<Output = T>,
) -> Option<T> {
    let expired = async {
        loop_ended(eviction).await;
        tokio::time::sleep(limit).await;
    };
    tokio::select! {
        biased;
        done = step => Some(done),
        () = expired => None,
    }
}

/// How long each step of the shutdown may take over a dead cache store. A call
/// into one can wait forever.
const DEAD_STORE_CLOSE: Duration = Duration::from_secs(15);

/// Stop the eviction loop, wait for its sweep to end, then run `close`, the
/// cache's shutdown, so no release races the cache's last writes and those writes
/// reach its database before the process exits.
///
/// # Errors
///
/// The eviction loop ended by itself: the cache store is dead, or the loop
/// panicked. The store is shut down first, for at most `limit`.
async fn close_cache(
    eviction: Option<Eviction>,
    close: Option<impl Future<Output = decdn_cache::CacheResult<()>>>,
    limit: Duration,
) -> anyhow::Result<()> {
    let mut swept = Ok(());
    if let Some(Eviction { stop, sweeping }) = eviction {
        let _ = stop.send(());
        swept = match sweeping.await {
            Ok(ended) => {
                ended.context("the gateway's cache store is dead; start the gateway again")
            }
            Err(e) => Err(anyhow::Error::from(e).context(
                "the gateway cache's eviction loop did not end cleanly; start the gateway again",
            )),
        };
    }
    if let Some(close) = close {
        let closed = if swept.is_ok() {
            close.await.map_err(anyhow::Error::from)
        } else {
            tokio::time::timeout(limit, close)
                .await
                .map_err(anyhow::Error::from)
                .and_then(|closed| closed.map_err(anyhow::Error::from))
        };
        if let Err(e) = closed {
            tracing::warn!(
                error = %format_args!("{e:#}"),
                "the gateway cache did not shut down cleanly"
            );
        }
    }
    swept
}

/// The cache directory under the gateway's data dir.
const CACHE_DIR: &str = "cache";

/// Open the gateway's cache under `root`, or `None` when `cache_mb` is `0`.
/// It has no origin: only the gateway's own pulls fill it.
///
/// # Errors
///
/// The directory cannot be created, or the store cannot open: another
/// gateway on the same data dir holds it.
async fn open_cache(
    root: &Path,
    cache_mb: u64,
    max_blob_mb: u64,
) -> anyhow::Result<Option<(CacheEngine, Arc<CacheMetrics>)>> {
    if cache_mb == 0 {
        return Ok(None);
    }
    let dir = root.join(CACHE_DIR);
    private_dir(&dir)?;
    let metrics = Arc::new(CacheMetrics::default());
    let engine = CacheEngine::open_full(
        &dir,
        Vec::new(),
        max_blob_mb,
        decdn_cache::PinnedHashes::empty(),
        decdn_cache::RetryPolicy::default(),
        decdn_cache::CircuitBreakerPolicy::default(),
        Some(Arc::clone(&metrics)),
        Duration::from_secs(decdn_common::config::DEFAULT_GC_INTERVAL_SEC),
    )
    .await
    .with_context(|| format!("open the gateway cache at {}", dir.display()))?;
    Ok(Some((engine, metrics)))
}

/// Run the cache's eviction loop (#1173, ADR 040) under `cache_mb`, with the
/// node's default marks, sweep budget, tick and free-disk margin. The loop
/// releases the least recently used blobs first, and a hit counts as a use.
/// It releases no blob that a pull is filling or a hit is reading: a release
/// lets GC remove the blob, and GC that removes a blob under a fill loses the
/// writes that follow. Concurrent pulls of one blob fill one cache entry, and
/// each fetches the chunk groups missing when it plans its range, so two of
/// them can each pay for the same chunk group. A cache store that is dead ends
/// the loop, and the gateway with it ([`until_stopped`]).
fn start_eviction(
    engine: &CacheEngine,
    metrics: &Arc<CacheMetrics>,
    cache_mb: u64,
    root: &Path,
) -> Eviction {
    use decdn_common::config as defaults;
    let (stop, stopped) = oneshot::channel();
    let params = decdn_cache::EvictionParams {
        cache_size_mb: cache_mb,
        disk_headroom_mb: defaults::DEFAULT_DISK_HEADROOM_MB,
        high_water_pct: defaults::DEFAULT_EVICTION_HIGH_WATER_PCT,
        target_pct: defaults::DEFAULT_EVICTION_TARGET_PCT,
        per_sweep_budget: defaults::DEFAULT_EVICTION_PER_SWEEP_BUDGET,
        tick: Duration::from_secs(defaults::DEFAULT_EVICTION_TICK_SECS),
    };
    let dir = root.join(CACHE_DIR);
    let driver = decdn_cache::eviction_driver::run(
        engine.clone(),
        Arc::clone(metrics),
        params,
        Arc::new(decdn_cache::LruEviction),
        move || decdn_common::disk::statvfs_target(&dir).map(|space| space.avail),
        |_| {},
        stopped,
    );
    let sweeping = tokio::spawn(async move {
        let ended = driver.await;
        if let Err(e) = &ended {
            tracing::error!(error = %e.display_chain(), "the gateway's cache store is dead; stopping");
        }
        ended
    });
    Eviction { stop, sweeping }
}

/// Print where the gateway serves, and on loopback the command that shows
/// its state.
fn announce(gateway: &Gateway) {
    match &gateway.sites {
        SiteDomain::Public { origin } => {
            let serves = gateway
                .public
                .as_ref()
                .and_then(|p| p.namespace)
                .map_or_default(|ns| format!(" (namespace {ns} on the bare host)"));
            println!(
                "decdn gateway serving {origin}{serves} on {} (Ctrl-C to stop)",
                gateway.listen
            );
        }
        SiteDomain::Loopback { .. } => println!(
            "decdn gateway on http://{}/ (Ctrl-C to stop)\nsee it with: decdn dashboard",
            gateway.listen,
        ),
    }
}

/// The buyer store's directory, created owner-only under `root` and removed
/// when the returned guard drops. The delegate keys die with the process, so
/// their lane records do too.
fn store_dir(root: &Path) -> anyhow::Result<tempfile::TempDir> {
    let dir = tempfile::Builder::new()
        .prefix("store-")
        .tempdir_in(root)
        .context("create the gateway's buyer store dir")?;
    private_dir(dir.path())?;
    Ok(dir)
}

/// Where `args` put the sites, and what a public gateway holds: its pointers
/// under `<root>/pointers`, and the registry on `chain_id` it verifies them
/// against.
///
/// # Errors
///
/// A public gateway's registry cannot be resolved, or its pointer store
/// cannot be read.
fn mode(
    args: &GatewayArgs,
    root: &Path,
    chain_id: u64,
    file: &FileConfig,
) -> anyhow::Result<(SiteDomain, Option<Public>)> {
    let Some(origin) = args.public.public_url.clone() else {
        return Ok((
            SiteDomain::Loopback {
                listen: args.listen,
            },
            None,
        ));
    };
    let registry = registry_address(
        args.public.publisher_registry_address.as_deref(),
        file,
        chain_id,
    )?;
    let pointers = Pointers::load(&root.join("pointers"), chain_id, registry)?;
    let challenge = challenge::Gate::new(
        args.public.challenge_cost,
        args.public.challenge_difficulty,
        origin.scheme() == "https",
    );
    Ok((
        SiteDomain::Public { origin },
        Some(Public {
            pointers,
            registry,
            namespace: args.public.namespace,
            lookups: std::sync::Mutex::new(Budgets::default()),
            pointer_writes: Mutex::new(()),
            challenge,
            challenge_above_mb: args.public.challenge_above_mb,
            custom_hosts: custom_host::CustomHosts::new(Arc::new(custom_host::Dns(
                iroh::dns::DnsResolver::new(),
            ))),
            routes: routes::Routes::new(Arc::new(
                routes::Http::new().context("build the routes client")?,
            )),
        }),
    ))
}

/// The `PublisherRegistry` a public gateway verifies pointers against: the
/// `--publisher-registry-address` flag, else
/// `blockchain.publisher_registry_address` in the config file, else the
/// built-in testnet's when the gateway runs on that chain. On another chain
/// nothing is assumed: the operator names it.
fn registry_address(
    flag: Option<&str>,
    file: &FileConfig,
    chain_id: u64,
) -> anyhow::Result<Address> {
    let from_file = file
        .blockchain
        .as_ref()
        .and_then(|b| b.publisher_registry_address.as_deref());
    if let Some(given) = flag.or(from_file) {
        return parse_nonzero_address(given, "publisher_registry_address");
    }
    if let Some(known) = known_chains::resolve(None)?
        && known.chain_id == chain_id
    {
        return parse_nonzero_address(
            &known.addresses()?.publisher_registry,
            "publisher_registry_address",
        );
    }
    anyhow::bail!(
        "a public gateway verifies namespace pointers against the PublisherRegistry, and none \
         is known for chain {chain_id}: pass --publisher-registry-address or set \
         blockchain.publisher_registry_address"
    )
}

/// Serve the operator's routes on `listener`, a loopback address, for as
/// long as the gateway runs: `GET /metrics` answers Prometheus text, and
/// `/_status` answers as on the gateway's bare host. A `Host` other than the
/// listener's own loopback names is refused, so a page whose name was
/// rebound to this address reads nothing.
async fn serve_metrics(gateway: Arc<Gateway>, listener: TcpListener) {
    let hosts = Arc::new(listener.local_addr().map_or_default(allowed_hosts));
    let answer = move |req: Request<hyper::body::Incoming>| {
        let gateway = Arc::clone(&gateway);
        let known = hosts
            .iter()
            .any(|allowed| allowed == host_header(req.headers()));
        async move {
            if !known {
                return text(StatusCode::FORBIDDEN, "unknown Host\n");
            }
            match (req.method(), req.uri().path()) {
                (&Method::GET, "/metrics") => typed(
                    StatusCode::OK,
                    gateway.metrics.render(),
                    "text/plain; version=0.0.4; charset=utf-8",
                ),
                (&Method::GET, "/_status") => json(StatusCode::OK, &gateway.status().await),
                _ => text(StatusCode::NOT_FOUND, "GET /_status, /metrics\n"),
            }
        }
    };
    local_http::serve(&listener, answer, std::future::pending()).await;
}

/// Answer requests on `listener` until `stop` resolves, and check the held
/// pools on-chain meanwhile ([`Gateway::check_pools`]).
async fn serve(gateway: &Arc<Gateway>, listener: &TcpListener, stop: impl Future<Output = ()>) {
    let served = Arc::clone(gateway);
    let answer = move |req| {
        let gateway = Arc::clone(&served);
        async move { gateway.handle(req).await }
    };
    // Each contract has its own interval, so one whose RPC is slow delays no
    // other's checks.
    let checks = async {
        let each = gateway.chain.payment_pools.iter().map(|pool| async move {
            loop {
                tokio::time::sleep(POOL_CHECK_INTERVAL).await;
                gateway.check_pools(pool).await;
            }
        });
        futures_util::future::join_all(each).await;
        std::future::pending::<()>().await;
    };
    tokio::select! {
        () = local_http::serve(listener, answer, stop) => {}
        () = checks => {}
    }
}

/// The fetch flags the gateway pulls with. The gateway holds its own delegate
/// keys and pays with nothing else, so its key and capability flags are
/// refused, and a keystore password file (often
/// `DECDN_KEYSTORE_PASSWORD_FILE` in the environment) is dropped unread.
fn fetch_flags(common: &ClientFetchArgs) -> anyhow::Result<ClientFetchArgs> {
    anyhow::ensure!(
        common.keystore.is_none()
            && common.capability.is_none()
            && common.capability_file.is_none(),
        "the gateway holds its own delegate keys: register capabilities through \
         `PUT /_capability` instead of --keystore / --capability / --capability-file"
    );
    let mut common = common.clone();
    common.keystore_password_file = None;
    Ok(common)
}

/// An unset `--max-blob-mb` takes the gateway's default: [`PUBLIC_MAX_BLOB_MB`]
/// on a `public` gateway, [`DEFAULT_MAX_BLOB_MB`] on a loopback one.
fn fill_blob_cap(common: &mut ClientFetchArgs, public: bool) {
    common.max_blob_mb.get_or_insert(if public {
        PUBLIC_MAX_BLOB_MB
    } else {
        DEFAULT_MAX_BLOB_MB
    });
}

/// Where the gateway's notice lists come from, as its flags give them.
#[derive(Debug, Clone, Copy)]
struct ListFlags<'a> {
    /// `--region` or `identity.region`: the gateway's own region.
    region: Option<&'a str>,
    /// `--content-blacklist-address`.
    content_blacklist: Option<&'a str>,
    /// Whether the gateway is public (`--public-url`).
    public: bool,
}

/// The regional notice lists the gateway follows: those of its own region
/// and of every region in `[content] regions`, read from the
/// `ContentBlacklist` that `--content-blacklist-address`,
/// `blockchain.content_blacklist_address` or the known chain names, every
/// `blockchain.content_blacklist_poll_interval_sec`. `None` when a loopback
/// gateway follows no region.
///
/// # Errors
///
/// A public gateway follows no region, a region code is invalid, the poll
/// interval is outside 1 to 300 seconds, or a region is followed with no
/// `ContentBlacklist` address.
fn follow_lists(
    flags: ListFlags<'_>,
    file: &FileConfig,
    chain: &ChainConfig,
) -> anyhow::Result<Option<blacklist::Follow>> {
    let region = flags.region;
    let mut regions = Vec::new();
    for code in region.into_iter().map(str::to_owned).chain(
        file.content
            .as_ref()
            .and_then(|c| c.regions.clone())
            .into_iter()
            .flatten(),
    ) {
        let parsed = decdn_protocol::Region::parse(&code)
            .with_context(|| format!("{code:?} is not an ISO 3166-1 alpha-2 region"))?;
        if !regions.contains(&parsed) {
            regions.push(parsed);
        }
    }
    if regions.is_empty() {
        // A public gateway serves anyone's content under its own hostname,
        // so it answers to the lists of where it runs.
        anyhow::ensure!(
            !flags.public,
            "a public gateway follows the regional notice lists of where it runs: set --region \
             (or identity.region) or [content] regions"
        );
        return Ok(None);
    }
    let bc = file.blockchain.as_ref();
    let configured = flags
        .content_blacklist
        .map(str::to_owned)
        .or_else(|| bc.and_then(|b| b.content_blacklist_address.clone()));
    let address = match configured {
        Some(address) => address,
        None => known_chains::resolve(None)?
            .map(|known| known.addresses().map(|a| a.content_blacklist))
            .transpose()?
            .context(
                "the gateway follows a regional notice list but no ContentBlacklist is known: \
                 set --content-blacklist-address or blockchain.content_blacklist_address",
            )?,
    };
    let content_blacklist = parse_nonzero_address(&address, "content_blacklist_address")?;
    let poll = bc
        .and_then(|b| b.content_blacklist_poll_interval_sec)
        .unwrap_or(decdn_common::config::DEFAULT_CONTENT_BLACKLIST_POLL_INTERVAL_SEC);
    anyhow::ensure!(
        (1..=decdn_common::config::DEFAULT_CONTENT_BLACKLIST_POLL_INTERVAL_SEC).contains(&poll),
        "blockchain.content_blacklist_poll_interval_sec must be between 1 and 300 seconds"
    );
    Ok(Some(blacklist::Follow {
        content_blacklist,
        rpc_url: chain.governance.rpc_url.clone(),
        regions,
        poll: Duration::from_secs(poll),
    }))
}

/// Follow the notice lists `follow` names into `listed` and `cache`
/// ([`blacklist::follow`]); `None` when it names none.
///
/// # Errors
///
/// The first snapshot of the lists cannot be read.
async fn start_lists(
    follow: Option<blacklist::Follow>,
    listed: &Arc<blacklist::Listed>,
    cache: Option<&CacheEngine>,
) -> anyhow::Result<Option<tokio::task::JoinHandle<()>>> {
    let Some(follow) = follow else {
        return Ok(None);
    };
    Ok(Some(
        blacklist::follow(follow, Arc::clone(listed), cache.cloned()).await?,
    ))
}

/// Chain coordinates neither a flag nor the config file sets come from the
/// built-in testnet, so `decdn gateway` runs with no config.
fn fill_chain_defaults(common: &mut ClientFetchArgs, file: &FileConfig) -> anyhow::Result<()> {
    let bc = file.blockchain.as_ref();
    let Some(chain) = known_chains::resolve(None)? else {
        return Ok(());
    };
    let addresses = chain.addresses()?;
    if common.governance.governance_rpc_url.is_none()
        && bc.and_then(|b| b.rpc_url.as_ref()).is_none()
    {
        common.governance.governance_rpc_url = Some(chain.public_rpc.to_owned());
    }
    if common.governance.governance_chain_id.is_none() && bc.and_then(|b| b.chain_id).is_none() {
        common.governance.governance_chain_id = Some(chain.chain_id);
    }
    // With no configured payment chain and no `--pool`, the gateway pays
    // through the known target's first pool; a config file that names any
    // payment chain supplies its own pools.
    let configured_payment = bc.is_some_and(|b| !b.payment_chains.is_empty());
    if let Some(payment) = chain.payment_chains()?.into_iter().next()
        && !configured_payment
        && common.payment.pool.is_none()
        && let Some(pool) = payment.payment_pools.first()
    {
        let pool = parse_nonzero_address(pool, "payment_pools")?;
        common.payment.pool = Some(
            Deployment {
                chain_id: payment.chain_id,
                payment_pool: pool,
            }
            .pool_account()
            .to_string(),
        );
        common.payment.pool_rpc_url = Some(payment.public_rpc.to_owned());
    }
    if common.operator_registry_address.is_none()
        && bc
            .and_then(|b| b.operator_registry_address.as_ref())
            .is_none()
    {
        common.operator_registry_address = Some(addresses.operator_registry);
    }
    Ok(())
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// The body of `PUT /_capability`, which `decdn pool assign` writes.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RegisterRequest {
    /// The `dcap1:` capability.
    pub(crate) capability: String,
    /// What the capability pays for, signed by the key that signed it.
    pub(crate) terms: SignedTerms,
}

/// The body of a `201` to `PUT /_capability`, in sorted key order. The hosts
/// appear only when the terms name them, and each size limit only when the
/// terms set it.
#[derive(serde::Serialize)]
struct Registration {
    /// The MiB above which the capability pays only for a client with a
    /// clearance.
    #[serde(skip_serializing_if = "Option::is_none")]
    challenge_above_mb: Option<u64>,
    /// The capability's expiry, Unix seconds.
    expiry: u64,
    /// The hosts a scoped capability pays for.
    #[serde(skip_serializing_if = "Option::is_none")]
    hosts: Option<Vec<String>>,
    /// The MiB of the largest object the capability pays for.
    #[serde(skip_serializing_if = "Option::is_none")]
    max_blob_mb: Option<u64>,
    /// The pool it spends, `0x` hex.
    pool: String,
    /// The delegate key, EIP-55 hex.
    signer: String,
}

struct Gateway {
    common: ClientFetchArgs,
    /// The chains a registered capability's pool must live on: one of the
    /// configured payment pools. Registry reads use its governance chain.
    chain: ChainConfig,
    /// The delegate keys and the capabilities registered to them.
    delegates: std::sync::Mutex<Delegates>,
    /// Runs every pull, on one endpoint and one buyer-pool store.
    pulls: PullWorker,
    /// What the pulls filled, for a later request to read with no pull;
    /// `None` with `--cache-mb 0`.
    cache: Option<CacheEngine>,
    manifests: std::sync::Mutex<ManifestCache>,
    /// Hashes a pull found to be no manifest, so a repeat request pays for
    /// no second pull.
    not_manifests: std::sync::Mutex<NotManifests>,
    /// Blobs a pull found no node to hold, so a repeat request inside
    /// [`MISSING_FOR`] answers 404 and starts no pull.
    missing: std::sync::Mutex<Missing>,
    /// The deny tags of the regional notice lists the gateway follows: a
    /// request for a hash they name answers 451 ([`blacklist`]).
    listed: Arc<blacklist::Listed>,
    /// The fill locks of the manifests being pulled, one per hash and routing
    /// namespace: held while that missing manifest is pulled, so concurrent
    /// requests for it pull and pay once, and a stalled pull delays no other
    /// hash or namespace. Cache hits never wait on a fill.
    manifest_fills: Flights<FlightKey, Flight>,
    /// The manifest bytes left to buffer, out of [`MANIFEST_BUFFER_BYTES`]:
    /// one permit per byte of a fill buffer's capacity.
    manifest_buffer: Semaphore,
    hosts: Vec<String>,
    /// Where site origins live, and what a `Host` names.
    sites: SiteDomain,
    /// What it served, refused and failed, for `/_status` and
    /// `--metrics-listen`.
    metrics: Metrics,
    /// The pulls in flight, by the id their guard took from `next_pull`.
    active: std::sync::Mutex<HashMap<u64, ActivePull>>,
    next_pull: AtomicU64,
    /// When the gateway started, for its uptime.
    started: Instant,
    /// When the gateway started, Unix seconds.
    started_unix: u64,
    /// The address its main listener is bound to.
    listen: SocketAddr,
    /// What a public gateway holds beyond a loopback one; `None` on loopback.
    public: Option<Public>,
}

/// What a public gateway holds beyond a loopback one.
struct Public {
    /// The namespace pointers it serves `<ns>.<host>` from.
    pointers: Pointers,
    /// The `PublisherRegistry` a pointer's signer must own its namespace on.
    registry: Address,
    /// The namespace the bare host serves (`--namespace`): every path outside
    /// the [API](API_PATHS) there is its pointer's bundle, as on `<ns>.<host>`.
    namespace: Option<u64>,
    /// The owner lookups made this minute: the shared budget against
    /// [`POINTER_LOOKUPS_PER_MINUTE`], and each namespace's budget for its
    /// known signers against [`KNOWN_SIGNER_LOOKUPS_PER_MINUTE`], one per
    /// (namespace, signer).
    lookups: std::sync::Mutex<Budgets>,
    /// Held from a pointer's owner lookup through its store, so two pointers
    /// for one namespace resolve in the order their owners were read, and a
    /// read from before a transfer cannot overtake one from after it.
    pointer_writes: Mutex<()>,
    /// The proof of work that earns a clearance ([`challenge`]).
    challenge: challenge::Gate,
    /// The MiB above which a capability with no `challenge_above_mb` pays
    /// only for a client with a clearance (`--challenge-above-mb`).
    challenge_above_mb: u64,
    /// The hostnames outside its own domain that name a namespace in DNS
    /// ([`custom_host`]).
    custom_hosts: custom_host::CustomHosts,
    /// The routes it has read for routed custom hosts ([`routes`]).
    routes: routes::Routes,
}

/// The lookups one budget made in one minute.
#[derive(Debug, Default)]
struct Lookups {
    minute: u64,
    used: u32,
}

impl Lookups {
    /// Take one lookup of `per_minute` in the minute of `now_secs`, or the
    /// seconds until the minute turns and one is free again.
    const fn take(&mut self, per_minute: u32, now_secs: u64) -> Result<(), u64> {
        let minute = now_secs / 60;
        if self.minute != minute {
            *self = Self { minute, used: 0 };
        }
        if self.used >= per_minute {
            return Err(60 - now_secs % 60);
        }
        self.used += 1;
        Ok(())
    }
}

/// The lookup budgets: one shared by every stranger, one per (namespace,
/// signer) for the signers the gateway stored a pointer from before.
#[derive(Debug, Default)]
struct Budgets {
    shared: Lookups,
    /// The minute `known` counts.
    minute: u64,
    /// Each known signer's lookups this minute, keyed by namespace and
    /// signer, so a former owner's key spends only its own budget, never the
    /// current owner's. A signer enters it only once the gateway holds a
    /// pointer from it, and the map clears when the minute turns, so it
    /// holds at most the signers that wrote this minute.
    known: HashMap<(u64, Address), Lookups>,
}

impl Public {
    /// Take one owner lookup from this minute's budget: the signer's own on
    /// the namespace when `known` names the (namespace, signer) it is known
    /// on, else the shared one. `Err` is the seconds until the minute turns
    /// and one is free again.
    fn take_lookup(&self, known: Option<(u64, Address)>, now_secs: u64) -> Result<(), u64> {
        let mut budgets = self
            .lookups
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let minute = now_secs / 60;
        if budgets.minute != minute {
            budgets.minute = minute;
            budgets.known.clear();
        }
        match known {
            Some(key) => budgets
                .known
                .entry(key)
                .or_default()
                .take(KNOWN_SIGNER_LOOKUPS_PER_MINUTE, now_secs),
            None => budgets.shared.take(POINTER_LOOKUPS_PER_MINUTE, now_secs),
        }
    }

    /// [`Self::take_lookup`], with the 429 to answer when the budget is
    /// spent.
    fn take_lookup_or_refuse(
        &self,
        known: Option<(u64, Address)>,
        now_secs: u64,
    ) -> Result<(), Box<Response<Body>>> {
        self.take_lookup(known, now_secs).map_err(|retry_after| {
            let mut response = text(
                StatusCode::TOO_MANY_REQUESTS,
                "the gateway's pointer lookups for this minute are spent\n",
            );
            if let Ok(retry) = header::HeaderValue::from_str(&retry_after.to_string()) {
                response.headers_mut().insert(header::RETRY_AFTER, retry);
            }
            Box::new(response)
        })
    }
}

/// Parsed bundle manifests by hash, least recently used first out, within
/// [`MAX_CACHED_MANIFESTS`] entries and [`MANIFEST_CACHE_BYTES`].
#[derive(Default)]
struct ManifestCache {
    /// Oldest first: each entry is the hash, the manifest and its JSON size.
    entries: std::collections::VecDeque<([u8; 32], Arc<BundleManifest>, usize)>,
    bytes: usize,
}

impl ManifestCache {
    fn get(&mut self, hash: &[u8; 32]) -> Option<Arc<BundleManifest>> {
        let at = self.entries.iter().position(|(h, _, _)| h == hash)?;
        let entry = self.entries.remove(at)?;
        let manifest = Arc::clone(&entry.1);
        self.entries.push_back(entry);
        Some(manifest)
    }

    fn insert(&mut self, hash: [u8; 32], manifest: Arc<BundleManifest>, size: usize) {
        if let Some(at) = self.entries.iter().position(|(h, _, _)| *h == hash)
            && let Some((_, _, old)) = self.entries.remove(at)
        {
            self.bytes = self.bytes.saturating_sub(old);
        }
        self.entries.push_back((hash, manifest, size));
        self.bytes = self.bytes.saturating_add(size);
        while self.entries.len() > 1
            && (self.entries.len() > MAX_CACHED_MANIFESTS || self.bytes > MANIFEST_CACHE_BYTES)
        {
            if let Some((_, _, evicted)) = self.entries.pop_front() {
                self.bytes = self.bytes.saturating_sub(evicted);
            }
        }
    }
}

/// Why a blob is no bundle manifest. The hash fixes the bytes, and a cap
/// stop comes from verified bytes or a proven size (a size with no valid
/// proof never reaches the cap), so the verdict holds for the hash while the
/// manifest cap stays the same: the whole run. It holds no request's raw-blob
/// hint: [`Self::error`] adds the asker's.
#[derive(Clone, Debug)]
enum NotManifest {
    /// The manifest cap ended the pull: the cap stop's text.
    OverCap(String),
    /// The bytes do not parse as a manifest: the parse error's text.
    Unparsed(String),
    /// The whole text, which names no raw blob.
    Plain(String),
}

impl NotManifest {
    /// The verdict on bytes whose parse failed with `err`. A malformed
    /// manifest's error names its publisher and no raw blob: the raw blob is
    /// the same manifest bytes.
    fn unparsed(err: anyhow::Error) -> Self {
        if err.is::<MalformedManifest>() {
            Self::Plain(clip(format!("{:#}", err.context(MALFORMED_MANIFEST))))
        } else {
            Self::Unparsed(clip(format!("{err:#}")))
        }
    }

    /// The error a request gets for the verdict. `raw` is the request's hint
    /// to fetch the raw blob; a cap stop names it only when `raw_past_cap`,
    /// as the raw blob pulls under the gateway's own cap.
    fn error(&self, cap_mb: u64, raw: &str, raw_past_cap: bool) -> anyhow::Error {
        match self {
            Self::OverCap(cause) => {
                let hint = if raw_past_cap {
                    format!("; {raw}")
                } else {
                    String::new()
                };
                anyhow::Error::msg(cause.clone()).context(format!(
                    "the blob is larger than {cap_mb} MiB, the most this gateway reads as a \
                     bundle manifest{hint}"
                ))
            }
            Self::Unparsed(cause) => {
                anyhow::Error::msg(cause.clone()).context(format!("not a bundle manifest; {raw}"))
            }
            Self::Plain(text) => anyhow::Error::msg(text.clone()),
        }
    }
}

/// `text` cut to at most [`MAX_VERDICT_TEXT`] bytes, on a character
/// boundary, with `…` where it was cut.
fn clip(mut text: String) -> String {
    const MARK: &str = "…";
    if text.len() > MAX_VERDICT_TEXT {
        text.truncate(text.floor_char_boundary(MAX_VERDICT_TEXT - MARK.len()));
        text.push_str(MARK);
    }
    text
}

/// A manifest's hash and the namespace its pull routes through.
type FlightKey = ([u8; 32], Option<u64>);

/// The fill lock of a manifest, by [`FlightKey`]. On a public gateway,
/// requests that waited on a fill which failed upstream share its failure:
/// one pool pays them all, so their pulls would end the same. A request that
/// comes after the failure pulls again.
#[derive(Default)]
struct Flight {
    /// How many fills under this lock have ended, bumped under the lock as
    /// each ends. A request reads it before it waits, so it tells a fill
    /// that ended while it waited from one that ended before it came.
    ended: AtomicU64,
    /// The lock a fill holds while it pulls, with the upstream failure of the
    /// fill that ended last, when that failure is shared.
    failed: Mutex<Option<String>>,
}

/// Blobs a pull found no node to hold, by hash and the namespace the pull
/// routed through, each until [`MISSING_FOR`] after its pull ended, within
/// [`MAX_MISSING`] entries, oldest first out. A cache hit is served before
/// this is read, so it never hides a blob the gateway holds.
#[derive(Default)]
struct Missing {
    /// When each entry lapses, oldest first.
    entries: std::collections::VecDeque<(FlightKey, Instant)>,
}

impl Missing {
    /// Whether `key` is missing at `now`. Lapsed entries leave first.
    fn contains(&mut self, key: &FlightKey, now: Instant) -> bool {
        while self.entries.front().is_some_and(|(_, until)| *until <= now) {
            self.entries.pop_front();
        }
        self.entries.iter().any(|(k, _)| k == key)
    }

    /// Remember `key` as missing from `now` for [`MISSING_FOR`].
    fn insert(&mut self, key: FlightKey, now: Instant) {
        self.entries.retain(|(k, _)| *k != key);
        if self.entries.len() >= MAX_MISSING {
            self.entries.pop_front();
        }
        self.entries.push_back((key, now + MISSING_FOR));
    }
}

/// Hashes found to be no bundle manifest, with their verdicts, least recently
/// used first out, within [`MAX_NOT_MANIFESTS`] entries.
#[derive(Default)]
struct NotManifests {
    /// Oldest first.
    entries: std::collections::VecDeque<([u8; 32], NotManifest)>,
}

impl NotManifests {
    fn get(&mut self, hash: &[u8; 32]) -> Option<NotManifest> {
        let at = self.entries.iter().position(|(h, _)| h == hash)?;
        let entry = self.entries.remove(at)?;
        let verdict = entry.1.clone();
        self.entries.push_back(entry);
        Some(verdict)
    }

    fn insert(&mut self, hash: [u8; 32], verdict: NotManifest) {
        self.entries.retain(|(h, _)| *h != hash);
        self.entries.push_back((hash, verdict));
        while self.entries.len() > MAX_NOT_MANIFESTS {
            self.entries.pop_front();
        }
    }
}

/// How a manifest pull ends short of a manifest.
enum ManifestStop {
    /// The blob is no manifest, for good.
    Not(NotManifest),
    /// The pull ended for a reason that says nothing of the blob (upstream,
    /// funding); a later request pulls again.
    Pull(PullError),
}

impl From<PullError> for ManifestStop {
    fn from(e: PullError) -> Self {
        Self::Pull(e)
    }
}

/// What a pull that ended badly means for the gateway.
enum PullError {
    /// The capability cannot pay for the rest.
    Funding(anyhow::Error),
    /// The blob cannot be read as a bundle manifest: it is over the manifest
    /// cap, or its bytes do not parse as one. Nothing upstream failed.
    NotManifest(anyhow::Error),
    /// The gateway holds as many pulls as it runs and queues, or as many
    /// manifest bytes as it buffers. A retry can succeed.
    Busy,
    /// No node holds the blob: every node that answered the pull's discovery
    /// refused with a signed `NotFound`, and no origin of its namespace has it
    /// or will serve it ([`decdn_client::NoSourceHasBlob`]),
    /// now or within [`MISSING_FOR`] ([`Missing`]).
    Missing(anyhow::Error),
    /// The paying capability's size limits refuse the object: the next
    /// capability can take it ([`Allowance`]).
    Withheld(Withheld),
    Other(anyhow::Error),
}

/// Why a capability's size limits refuse an object.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Withheld {
    /// The object passes the capability's `max_blob_mb`: no clearance helps.
    TooLarge,
    /// The object passes the capability's challenge threshold, and the
    /// client has no clearance. A clearance lets the capability pay, so it
    /// outranks [`Self::TooLarge`] in the answer.
    Uncleared,
}

/// What the capability paying a request lets it pull, in bytes of the whole
/// object: the capability's `max_blob_mb`, and for a client with no
/// clearance its challenge threshold. `None` bounds nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Allowance {
    /// The largest object the capability pays for.
    most: Option<u64>,
    /// The largest object it pays for this client, which has no clearance;
    /// `None` for a client with one.
    uncleared: Option<u64>,
}

impl Allowance {
    /// The smallest bound, or `None` when nothing bounds.
    fn least(self) -> Option<u64> {
        match (self.most, self.uncleared) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        }
    }

    /// Whether an object of `size` passes. A size not known passes only
    /// when nothing bounds it.
    fn admits(self, size: Option<u64>) -> Result<(), Withheld> {
        let over = |bound: Option<u64>| bound.is_some_and(|b| size.is_none_or(|s| s > b));
        if over(self.most) {
            return Err(Withheld::TooLarge);
        }
        if over(self.uncleared) {
            return Err(Withheld::Uncleared);
        }
        Ok(())
    }
}

/// The capability that pays a request's pulls, and the objects it lets the
/// request pull.
#[derive(Clone, Copy)]
struct Pays<'a> {
    paying: &'a Credential,
    allowance: Allowance,
    /// The host whose order of payment the request follows
    /// ([`Select::host`]).
    host: Option<&'a str>,
}

/// `mb` MiB in bytes.
const fn mib(mb: u64) -> u64 {
    mb.saturating_mul(1024 * 1024)
}

/// The `(contract, pool, signer)` that names the capability `paying`.
fn delegate_key(paying: &Credential) -> DelegateKey {
    (paying.pool, paying.grant.pool_id, paying.signer.address())
}

impl From<Refused> for PullError {
    fn from(refused: Refused) -> Self {
        match refused {
            Refused::Busy => Self::Busy,
            Refused::Stopped => Self::Other(anyhow::anyhow!("the gateway is shutting down")),
        }
    }
}

/// How a response presents what it serves.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Present {
    /// On the gateway origin: active types as plain text, a bundle as a list
    /// of `decdn:` links. A blob response carries
    /// `Content-Security-Policy: sandbox`: a type
    /// [`is_active_type`] misses still cannot run on the gateway's origin.
    Bare,
    /// On a site origin: each type as itself, `decdn:` URIs in HTML and CSS
    /// rewritten, a bundle as its `index.html` or a list of relative links.
    Site,
    /// As a file to save.
    Download,
}

impl Gateway {
    /// Whether this is a public gateway: no token, and its content readable
    /// by every origin.
    const fn public(&self) -> bool {
        self.public.is_some()
    }

    /// Answer `req` and count the answer, unless it is a dashboard's poll
    /// ([`Self::operator_request`]). A paid request logs one line when its
    /// body ends ([`served::logged`]). On a public gateway, make it readable
    /// by every origin ([`readable_anywhere`]).
    async fn handle<B>(self: Arc<Self>, req: Request<B>) -> Response<Body>
    where
        B: HttpBody<Data = Bytes>,
        B::Error: std::error::Error + Send + Sync + 'static,
    {
        let public = self.public.is_some();
        let counted = !self.operator_request(&req);
        let host = host_header(req.headers()).to_owned();
        let gateway = Arc::clone(&self);
        let response = served::logged(self.answer(req).await, &host);
        if counted {
            gateway.metrics.request(response.status());
        }
        if public {
            return readable_anywhere(response);
        }
        response
    }

    /// A 413 when `span`, the bytes a response pulls (the whole blob, or the
    /// span of its one `Range`), passes `--max-blob-mb` (`0` for no cap): the
    /// pull would end at the cap, so the gateway pays for no byte of it.
    fn over_blob_cap(&self, span: Option<u64>) -> Option<Response<Body>> {
        let cap_mb = self.common.max_blob_mb();
        let cap = cap_mb.saturating_mul(1024 * 1024);
        let span = span?;
        (cap != 0 && span > cap).then(|| {
            text(
                StatusCode::PAYLOAD_TOO_LARGE,
                &format!("the response pulls {span} bytes, past this gateway's {cap_mb} MiB cap\n"),
            )
        })
    }

    async fn answer<B>(self: Arc<Self>, req: Request<B>) -> Response<Body>
    where
        B: HttpBody<Data = Bytes>,
        B::Error: std::error::Error + Send + Sync + 'static,
    {
        let host = host_header(req.headers());
        let mut route = self.sites.route(host);
        // A routed custom host's routes root.
        let mut routes_root = None;
        if route.is_none() && !self.hosts.iter().any(|allowed| allowed == host) {
            // A public gateway serves a custom host as the namespace its DNS
            // record names.
            let Some(public) = self.public.as_ref() else {
                return text(StatusCode::FORBIDDEN, "unknown Host\n");
            };
            match self.custom_host(public, host).await {
                custom_host::Resolved::Named(_, record) => {
                    route = Some(Route::Namespace(record.namespace));
                    routes_root = record.routes;
                }
                custom_host::Resolved::Unnamed => {
                    return text(StatusCode::FORBIDDEN, "unknown Host\n");
                }
                custom_host::Resolved::Busy(retry) => return host_lookups_spent(retry),
            }
        }
        // The challenge answers on every host, so a site solves on its own
        // origin, before a namespace's bundle takes the bare host's paths.
        let gate = self.public.as_ref().map(|p| &p.challenge);
        let path = req.uri().path();
        if let Some(gate) = gate
            && (path == challenge::PATH || path.starts_with(challenge::ASSETS))
        {
            let host = host.to_owned();
            return challenge_route(gate, req, &host).await;
        }
        let visitor = gate.map_or(challenge::Visitor::Cleared, |gate| {
            gate.visitor(host, req.headers(), now_secs())
        });
        // A bare host with `--namespace` serves that namespace's bundle on
        // every path but the API's.
        let route = match (route, self.public.as_ref().and_then(|p| p.namespace)) {
            (Some(Route::Bare) | None, Some(ns)) if !API_PATHS.contains(&req.uri().path()) => {
                Some(Route::Namespace(ns))
            }
            (route, _) => route,
        };
        if !self.public()
            && let Err((status, why)) = site::browser_gate(req.method(), req.headers(), |origin| {
                self.hosts.iter().any(|own| own == origin) || self.sites.route(origin).is_some()
            })
        {
            return text(status, why);
        }
        if self.public() && req.method() == Method::OPTIONS {
            return public_preflight(
                req.uri().path(),
                !matches!(route, Some(Route::Site(_) | Route::Namespace(_))),
            );
        }
        match route {
            Some(Route::Site(site)) => return self.site_host(req, site, visitor).await,
            Some(Route::Namespace(ns)) => {
                return self
                    .namespace(req, ns, routes_root.as_deref(), visitor)
                    .await;
            }
            Some(Route::Bare) | None => {}
        }
        let path = req.uri().path().to_owned();
        let method = req.method().clone();
        let target = req
            .uri()
            .path_and_query()
            .map_or("/", |pq| pq.as_str())
            .to_owned();
        let req = match self.public_bare(req, &path, &target, visitor).await {
            Ok(response) => return response,
            Err(req) => *req,
        };
        match (method, path.as_str()) {
            (Method::OPTIONS, _) => text(StatusCode::FORBIDDEN, "no cross-origin access\n"),
            (Method::GET, "/") => html(
                StatusCode::OK,
                "<h1>decdn gateway</h1><p>Running. Open a bundle as a website at \
                 <code>/&lt;hash&gt;/</code>. Run <code>decdn dashboard</code> to see what \
                 the gateway holds and did.</p>",
            ),
            (Method::GET, "/favicon.ico") => text(StatusCode::NOT_FOUND, ""),
            (Method::GET, "/_delegate") => self.pending(),
            (Method::PUT, "/_capability") => self.register(req).await,
            (Method::GET, "/_capability") => self.list(),
            (Method::GET, "/_status") => json(StatusCode::OK, &self.status().await),
            (Method::GET, "/_host") => self.host_check(req.uri().query()).await,
            (Method::PUT, "/_pointer") => text(
                StatusCode::NOT_FOUND,
                "a loopback gateway holds no namespace pointers\n",
            ),
            (Method::HEAD, _) => head_refused(),
            (Method::GET, _) => {
                self.content(req.headers(), target.trim_start_matches('/'), visitor)
                    .await
            }
            _ => text(StatusCode::METHOD_NOT_ALLOWED, "method not allowed\n"),
        }
    }

    /// What a public gateway answers on its bare host before the routes it
    /// shares with a loopback one: `PUT /_pointer`, and `HEAD` of content.
    /// `Err(req)` when the request is not one of those, and on a loopback
    /// gateway. `visitor` says whether a `HEAD` may start a pull.
    async fn public_bare<B>(
        self: &Arc<Self>,
        req: Request<B>,
        path: &str,
        target: &str,
        visitor: challenge::Visitor,
    ) -> Result<Response<Body>, Box<Request<B>>>
    where
        B: HttpBody<Data = Bytes>,
        B::Error: std::error::Error + Send + Sync + 'static,
    {
        if !self.public() {
            return Err(Box::new(req));
        }
        Ok(match (req.method(), path) {
            (&Method::PUT, "/_pointer") => self.put_pointer(req).await,
            (&Method::HEAD, "/" | "/favicon.ico") => text(StatusCode::OK, ""),
            (&Method::HEAD, _) => {
                self.head_blob(
                    target.trim_start_matches('/'),
                    Present::Bare,
                    None,
                    Named::AsIs,
                    visitor,
                )
                .await
            }
            _ => return Err(Box::new(req)),
        })
    }

    /// Whether `req` is for `/_status` on a loopback gateway's own host: the
    /// dashboard's polls, which the counters it shows leave out.
    fn operator_request<B>(&self, req: &Request<B>) -> bool {
        let host = host_header(req.headers());
        let path = req.uri().path();
        !self.public()
            && req.method() == Method::GET
            && self.hosts.iter().any(|allowed| allowed == host)
            && path == "/_status"
    }

    /// A request on the host that names `site` by its hash. The hash fixes
    /// the bytes of each file of the site, so a public gateway marks a file
    /// it serves as it is ([`served_as_is`]) [`IMMUTABLE`]; [`cached_as`]
    /// decides for a `/_decdn/` path. A loopback site first asks a visitor
    /// from another site ([`consent`]), and a file that the browser kept
    /// would open without the question.
    async fn site_host<B>(
        self: Arc<Self>,
        req: Request<B>,
        site: Site,
        visitor: challenge::Visitor,
    ) -> Response<Body> {
        let fixed = self.public() && !req.uri().path().starts_with("/_decdn/");
        let answer = self.site(req, site, None, visitor).await;
        if fixed && served_as_is(&answer) {
            with_cache_control(answer, IMMUTABLE)
        } else {
            answer
        }
    }

    /// A request on a site origin: the site's own entries, and `/_decdn/` for
    /// any `decdn:` content, the site's own bundle included. `scope` is the
    /// host, when a namespace's pointer named the site: a capability scoped
    /// to that host pays for the site's own bundle, and for no other content
    /// on it. `visitor` says whether the request may start a pull.
    async fn site<B>(
        self: Arc<Self>,
        req: Request<B>,
        site: Site,
        scope: Option<&str>,
        visitor: challenge::Visitor,
    ) -> Response<Body> {
        let path = req.uri().path();
        if API_PATHS.contains(&path) {
            return text(
                StatusCode::NOT_FOUND,
                "the gateway API answers on the gateway origin only\n",
            );
        }
        let head = match *req.method() {
            Method::GET => false,
            Method::HEAD if self.public() => true,
            Method::HEAD => return head_refused(),
            _ => return text(StatusCode::METHOD_NOT_ALLOWED, "method not allowed\n"),
        };
        let headers = req.headers();
        // A public gateway serves anyone: the browser's headers decide
        // nothing there, and `curl` sends none.
        if !self.public() {
            if consent::asks(headers) {
                return consent::page(&site, &self.sites.site_host(&site));
            }
            if let Err((status, why)) = site::may_spend(headers) {
                return text(status, why);
            }
        }
        let target = req.uri().path_and_query().map_or(path, |pq| pq.as_str());
        // The pointer's own bundle, which a capability scoped to the host
        // pays for.
        let scoped_bundle = scope.map(|host| (host, site.hash));
        let decdn = target.strip_prefix("/_decdn/").map(directory_index);
        let query = req.uri().query();
        if head {
            return match decdn {
                Some((rest, named)) => {
                    self.head_blob(&rest, Present::Site, scoped_bundle, named, visitor)
                        .await
                }
                None => self.head_site(&site, path, query, scope, visitor).await,
            };
        }
        let range = range_header(headers);
        if let Some((rest, named)) = decdn {
            let uri: DecdnUri = match format!("decdn:{rest}").parse() {
                Ok(uri) => uri,
                Err(e) => return text(StatusCode::BAD_REQUEST, &format!("{e}\n")),
            };
            let scope = scope.filter(|_| uri.hash == site.hash);
            let get = Ask::Get { range, query };
            if !site::is_navigation(headers) {
                let answer = self
                    .paid(scope, &uri, Present::Site, get, visitor, None)
                    .await;
                return cached_as(&uri.target, answer);
            }
            // Another bundle's pages run on their own origin; a blob has none.
            let answer = match uri.target {
                UriTarget::Blob => {
                    self.paid(scope, &uri, Present::Download, get, visitor, None)
                        .await
                }
                _ => self.to_site(&uri, named),
            };
            return cached_as(&uri.target, answer);
        }
        // The query belongs to the page's scripts: the gateway reads none of
        // it, and a directory's redirect keeps it. A directory serves its
        // `index.html`.
        let entry = if path.len() > 1 && path.ends_with('/') {
            format!("{path}index.html")
        } else {
            path.to_owned()
        };
        let hex = alloy::hex::encode(site.hash);
        let uri = match format!("decdn:{hex}{entry}").parse::<DecdnUri>() {
            Ok(uri) => DecdnUri::new(uri.hash, uri.target, site.namespace),
            Err(e) => return text(StatusCode::NOT_FOUND, &format!("{e}\n")),
        };
        self.paid(
            scope,
            &uri,
            Present::Site,
            Ask::Get { range, query },
            visitor,
            None,
        )
        .await
    }

    /// A request on a host that serves namespace `ns`: a custom host, or a
    /// gateway host its pointer serves. Its content is chosen by one party,
    /// so the host's DNS name selects the capabilities scoped to it. A routed
    /// host answers from its routes root first ([`Self::routed`]); the
    /// namespace's pointer answers the rest.
    async fn namespace<B>(
        self: Arc<Self>,
        req: Request<B>,
        ns: u64,
        routes_root: Option<&str>,
        visitor: challenge::Visitor,
    ) -> Response<Body>
    where
        B: HttpBody<Data = Bytes>,
        B::Error: std::error::Error + Send + Sync + 'static,
    {
        let scope = custom_host::dns_name(host_header(req.headers()));
        if let Some(routes_root) = routes_root
            && let Some(answer) = self
                .routed(&req, routes_root, scope.as_deref(), ns, visitor)
                .await
        {
            return answer;
        }
        let Some(root) = self.public.as_ref().and_then(|p| p.pointers.root(ns)) else {
            return text(
                StatusCode::NOT_FOUND,
                &format!("namespace {ns} has no pointer on this gateway\n"),
            );
        };
        let site = Site {
            hash: root,
            namespace: Some(ns),
        };
        self.site(req, site, scope.as_deref(), visitor).await
    }

    /// A request on a routed custom host, answered from the route of its
    /// path ([`routes`]): the blob of the route's hash, served as a site
    /// entry named by the path, in `namespace`, paid for by the capabilities
    /// scoped to `scope` first. `None` when the request is not for a route,
    /// or its path has no route, so the namespace's pointer answers it. A
    /// routes root that cannot be read answers 502, and a spent read budget
    /// 429, when no route under its maximum age is held. The file carries the
    /// route's `Cache-Control`, and an error answer does not
    /// ([`with_cache_control`]).
    async fn routed<B>(
        self: &Arc<Self>,
        req: &Request<B>,
        routes_root: &str,
        scope: Option<&str>,
        namespace: u64,
        visitor: challenge::Visitor,
    ) -> Option<Response<Body>> {
        let public = self.public.as_ref()?;
        let ask = match *req.method() {
            Method::GET => Ask::Get {
                range: range_header(req.headers()),
                query: None,
            },
            Method::HEAD => Ask::Head,
            _ => return None,
        };
        let raw = req.uri().path();
        if raw.starts_with("/_decdn/") {
            return None;
        }
        let path = routes::route_path(raw)?;
        let host = scope?;
        let route = match public
            .routes
            .lookup(routes_root, host, &path, now_secs())
            .await
        {
            routes::Found::Route(route) => route,
            routes::Found::Missing => return None,
            routes::Found::Fault => {
                return Some(text(
                    StatusCode::BAD_GATEWAY,
                    "the host's routes root could not be read\n",
                ));
            }
            routes::Found::Busy(retry) => return Some(route_reads_spent(retry)),
        };
        let uri = DecdnUri::new(route.hash, UriTarget::Blob, Some(namespace));
        let name = Some(path.as_str());
        let answer = self
            .paid(Some(host), &uri, Present::Site, ask, visitor, name)
            .await;
        Some(match route.cache_control {
            Some(value) => with_cache_control(answer, value),
            None => answer,
        })
    }

    /// `PUT /_pointer`: store a namespace pointer signed by the namespace's
    /// owner on this deployment's `PublisherRegistry`, when its `seq` is
    /// above every one stored from that signer. A replay is refused on that
    /// high water before the chain is read, and the lookups that do reach
    /// the chain come out of a budget per minute, so no anonymous caller
    /// makes the gateway spend its RPC.
    async fn put_pointer<B>(&self, req: Request<B>) -> Response<Body>
    where
        B: HttpBody<Data = Bytes>,
        B::Error: std::error::Error + Send + Sync + 'static,
    {
        let Some(public) = &self.public else {
            return text(
                StatusCode::NOT_FOUND,
                "a loopback gateway holds no namespace pointers\n",
            );
        };
        let body = match Limited::new(req.into_body(), MAX_BODY_BYTES)
            .collect()
            .await
        {
            Ok(body) => body.to_bytes(),
            Err(_) => return text(StatusCode::PAYLOAD_TOO_LARGE, "body too large\n"),
        };
        let pointer: SignedPointer = match serde_json::from_slice(&body) {
            Ok(pointer) => pointer,
            Err(e) => {
                return text(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    &format!("expected {{\"namespace\",\"root\",\"seq\",\"signature\"}}: {e}\n"),
                );
            }
        };
        let ns = pointer.namespace;
        let domain = pointer_domain(self.chain.governance.chain_id, public.registry);
        let signer = match pointer.signer(&domain) {
            Ok(signer) => signer,
            Err(e) => return text(StatusCode::UNPROCESSABLE_ENTITY, &format!("{e}\n")),
        };
        // From any signer, only a `seq` above what it had stored is new: a
        // replay, and an old pointer of an owner the namespace came back to,
        // cost no lookup.
        let high_water = public.pointers.high_water(ns, signer);
        if let Some(current) = high_water
            && pointer.seq <= current
        {
            return stale_pointer(current);
        }
        // A signer stored before was the owner once: it has a budget of its
        // own on the namespace, which no other signer spends. The budget is
        // taken before the lock, so a caller past it waits on nothing. One
        // pointer at a time from here: the owner read and the store are one
        // step, so a read from before a transfer cannot land after one from
        // after it.
        let known = high_water.map(|_| (ns, signer));
        if let Err(response) = public.take_lookup_or_refuse(known, now_secs()) {
            return *response;
        }
        let _writes = public.pointer_writes.lock().await;
        let owner = match self.namespace_owner(public, ns).await {
            Ok(owner) => owner,
            Err(response) => return *response,
        };
        if owner != signer {
            return text(
                StatusCode::FORBIDDEN,
                &format!("the pointer is signed by {signer}; namespace {ns} is owned by {owner}\n"),
            );
        }
        let (root, seq) = (pointer.root, pointer.seq);
        match public.pointers.set(pointer, signer) {
            Ok(()) => {}
            Err(SetError::Stale { current }) => return stale_pointer(current),
            Err(SetError::Io(e)) => {
                tracing::error!(
                    error = format!("{e:#}"),
                    namespace = ns,
                    "a pointer was not stored"
                );
                return text(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "the pointer could not be stored\n",
                );
            }
        }
        self.metrics.pointer_updated();
        tracing::info!(namespace = ns, root = %root, seq, "a namespace pointer was stored");
        json(
            StatusCode::CREATED,
            &serde_json::json!({
                "namespace": ns,
                "root": alloy::hex::encode(root),
                "seq": seq,
                "url": self.namespace_url(public, ns),
            }),
        )
    }

    /// The URL namespace `ns` serves at: the bare origin when it is the
    /// gateway's `--namespace`, else `<ns>.<host>`.
    fn namespace_url(&self, public: &Public, ns: u64) -> String {
        match &self.sites {
            SiteDomain::Public { origin } if public.namespace == Some(ns) => origin.to_string(),
            sites => format!("{}/", sites.origin(&sites.namespace_host(ns))),
        }
    }

    /// A redirect to the site that serves bundle `uri`, at its entry path.
    /// A request that `named` a directory, whose `index.html` `uri` names,
    /// goes to the directory itself. A namespace hint above
    /// [`site::MAX_HINT`] fits no site label and answers 400.
    fn to_site(&self, uri: &DecdnUri, named: Named) -> Response<Body> {
        if uri.namespace.is_some_and(|ns| ns > site::MAX_HINT) {
            return text(
                StatusCode::BAD_REQUEST,
                "a site host carries a namespace hint of at most 10 digits\n",
            );
        }
        let site = Site {
            hash: uri.hash,
            namespace: uri.namespace,
        };
        let path = match &uri.target {
            UriTarget::Bundle => String::new(),
            UriTarget::BundleEntry(path) => {
                let link = entry_link(uri.hash, path);
                match link.strip_suffix("index.html") {
                    Some(dir) if named == Named::Directory => dir.to_owned(),
                    _ => link,
                }
            }
            _ => return text(StatusCode::BAD_REQUEST, "a blob has no site\n"),
        };
        redirect(&format!(
            "{}/{path}",
            self.sites.origin(&self.sites.site_host(&site))
        ))
    }

    /// The delegate keys, with every capability inside the expiry margin by
    /// now dropped. No caller holds the lock across an await.
    fn delegates(&self) -> std::sync::MutexGuard<'_, Delegates> {
        let mut delegates = self
            .delegates
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        delegates.prune(now_secs(), EXPIRY_MARGIN_SECS);
        delegates
    }

    /// `GET /_host?domain=<name>`: whether the gateway serves `<name>` as a
    /// custom host, for a TLS proxy that asks before it requests a
    /// certificate. 200 with `{"host", "namespace"}` when the name's DNS
    /// record names a namespace; 404 when it names none, for a name in the
    /// gateway's own domain, and on a loopback gateway; 429 when the name is
    /// not a known host and the lookups for such names are spent for this
    /// minute.
    async fn host_check(&self, query: Option<&str>) -> Response<Body> {
        let Some(public) = self.public.as_ref() else {
            return text(
                StatusCode::NOT_FOUND,
                "a loopback gateway serves no custom hosts\n",
            );
        };
        let Some(domain) = query.and_then(|q| {
            url::form_urlencoded::parse(q.as_bytes())
                .find(|(key, _)| key == "domain")
                .map(|(_, value)| value.into_owned())
        }) else {
            return text(
                StatusCode::BAD_REQUEST,
                "name the host: /_host?domain=<name>\n",
            );
        };
        if self.sites.route(&domain).is_some() || self.hosts.contains(&domain) {
            return text(
                StatusCode::NOT_FOUND,
                "the host is in the gateway's own domain\n",
            );
        }
        match self.custom_host(public, &domain).await {
            custom_host::Resolved::Named(host, record) => json(
                StatusCode::OK,
                &serde_json::json!({
                    "host": host,
                    "namespace": record.namespace,
                }),
            ),
            custom_host::Resolved::Unnamed => {
                text(StatusCode::NOT_FOUND, "the host names no namespace\n")
            }
            custom_host::Resolved::Busy(retry) => host_lookups_spent(retry),
        }
    }

    /// What `host`, outside the gateway's own domain, names in DNS
    /// ([`custom_host::CustomHosts::resolve`]). A host that the terms of a
    /// held capability name takes from no lookup budget, while the gateway
    /// holds the capability for [`custom_host::UNNAMED_SECS`] more: a place
    /// that an expiring capability frees thus names new hosts once in that
    /// time at most.
    async fn custom_host(&self, public: &Public, host: &str) -> custom_host::Resolved {
        let now = now_secs();
        let held_for = EXPIRY_MARGIN_SECS.saturating_add(custom_host::UNNAMED_SECS);
        let backed = |name: &str| self.delegates().names_host(name, now, held_for);
        public.custom_hosts.resolve(host, now, backed).await
    }

    /// `GET /_delegate`: the pending key's address.
    fn pending(&self) -> Response<Body> {
        let address = self.delegates().pending();
        json(
            StatusCode::OK,
            &serde_json::json!({ "address": address.to_string() }),
        )
    }

    /// `PUT /_capability`: register a capability to a key the gateway holds.
    /// Every check that needs no chain read runs first, so a capability that
    /// cannot register costs the operator's RPC nothing. A key that already
    /// holds a capability from its pool id on every configured contract is
    /// refused here; otherwise the read names the pool's contract, and the
    /// registration checks the key on that contract.
    async fn register<B>(&self, req: Request<B>) -> Response<Body>
    where
        B: HttpBody<Data = Bytes>,
        B::Error: std::error::Error + Send + Sync + 'static,
    {
        let body = match Limited::new(req.into_body(), MAX_BODY_BYTES)
            .collect()
            .await
        {
            Ok(body) => body.to_bytes(),
            Err(_) => return text(StatusCode::PAYLOAD_TOO_LARGE, "body too large\n"),
        };
        let request: RegisterRequest = match serde_json::from_slice(&body) {
            Ok(request) => request,
            Err(e) => {
                return text(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    &format!("expected {{\"capability\", \"terms\"}}: {e}\n"),
                );
            }
        };
        let terms = request.terms;
        if let Err(e) = terms.check() {
            return text(StatusCode::UNPROCESSABLE_ENTITY, &format!("{e}\n"));
        }
        let grant = match CapabilityGrant::from_token(request.capability.trim()) {
            Ok(grant) => grant,
            Err(e) => return text(StatusCode::UNPROCESSABLE_ENTITY, &format!("{e}\n")),
        };
        if grant.spending_cap == 0 {
            return text(
                StatusCode::UNPROCESSABLE_ENTITY,
                "the capability's cap is zero\n",
            );
        }
        if inside_capability_expiry_margin(grant.expiry, EXPIRY_MARGIN_SECS, now_secs()) {
            return text(
                StatusCode::UNPROCESSABLE_ENTITY,
                &format!(
                    "the capability expires within {EXPIRY_MARGIN_SECS} s, inside the margin \
                     nodes stop accepting it\n"
                ),
            );
        }
        let contracts: Vec<Deployment> = self
            .chain
            .payment_pools
            .iter()
            .map(|pool| pool.deployment)
            .collect();
        if let Err(refusal) = self.delegates().admits(&grant, &contracts) {
            return text(refusal.status(), &refusal.text());
        }
        let matched = match self.verify_owner(&grant, &terms).await {
            Ok(matched) => matched,
            Err((status, e)) => return text(status, &e),
        };
        let limits = terms.limits();
        let hosts = terms.hosts.into_names();
        let response = Registration {
            challenge_above_mb: limits.challenge_above_mb,
            expiry: grant.expiry,
            hosts: hosts.clone(),
            max_blob_mb: limits.max_blob_mb,
            pool: grant.pool_id.to_string(),
            signer: grant.signer.to_string(),
        };
        let (signer, pool_id) = (grant.signer, grant.pool_id);
        if let Err(refusal) = self.delegates().register(grant, matched, hosts, limits) {
            return text(refusal.status(), &refusal.text());
        }
        let pool = matched.deployment;
        tracing::info!(
            %signer,
            pool = %pool_id,
            chain_id = pool.chain_id,
            payment_pool = %pool.payment_pool,
            "a capability was registered"
        );
        json(StatusCode::CREATED, &response)
    }

    /// The configured `PaymentPool` contract on which `grant`'s pool owner or
    /// one of its issuers signed it, with the same key signing its `terms`
    /// ([`capability_pool`]), or the status and text to answer with: 422 for a
    /// malformed signature, terms the capability's key did not sign, or no
    /// matching pool; 502 when no pool matches and a read failed. The terms
    /// are checked against each pool's domains before any chain read. A pool
    /// that cannot pay (closing, closed, or its deposit spent) matches none.
    async fn verify_owner(
        &self,
        grant: &CapabilityGrant,
        terms: &SignedTerms,
    ) -> Result<MatchedPool, (StatusCode, String)> {
        let unprocessable = |e: String| (StatusCode::UNPROCESSABLE_ENTITY, e);
        let mut candidates = Vec::new();
        for pool in &self.chain.payment_pools {
            let deployment = pool.deployment;
            let voucher_domain = deployment.voucher_domain();
            let signed_by = grant
                .owner(&voucher_domain)
                .map_err(|e| unprocessable(format!("{e}\n")))?;
            let domain = terms_domain(deployment.chain_id, deployment.payment_pool);
            let capability = grant
                .to_signed_capability()
                .capability
                .signing_hash(&voucher_domain);
            let agreed_by = terms
                .owner(capability, &domain)
                .map_err(|_| unprocessable("the terms signature is malformed\n".to_owned()))?;
            if agreed_by == signed_by {
                candidates.push(pool.clone());
            }
        }
        if candidates.is_empty() {
            return Err(unprocessable(
                "the terms are not signed by the key that signed the capability\n".to_owned(),
            ));
        }
        capability_pool(grant, &candidates, |pool, pool_id, key| {
            let pool = pool.clone();
            async move {
                read_pool_signer(&pool, pool_id, key)
                    .await
                    .map_err(|e| sanitize_err_chain(&e))
            }
        })
        .await
        .map_err(|e| match e {
            CapabilityPoolError::Malformed(text) | CapabilityPoolError::NoMatch(text) => {
                unprocessable(text)
            }
            CapabilityPoolError::Unread(text) => (StatusCode::BAD_GATEWAY, text),
        })
    }

    /// `GET /_capability`: every capability not yet expired, in the order
    /// the gateway pays with them.
    fn list(&self) -> Response<Body> {
        json(StatusCode::OK, &self.capabilities())
    }

    /// Every capability registered and not yet expired, in registration
    /// order.
    fn capabilities(&self) -> Vec<Capability> {
        self.delegates().list()
    }

    /// The owner of namespace `ns` on this deployment's registry, read
    /// on-chain within [`OWNER_LOOKUP_TIMEOUT`].
    ///
    /// # Errors
    ///
    /// The answer to send instead: 502 when the chain cannot be read in
    /// time, 404 when the namespace does not exist.
    async fn namespace_owner(
        &self,
        public: &Public,
        ns: u64,
    ) -> Result<Address, Box<Response<Body>>> {
        let unreachable = |e: String| {
            Box::new(text(
                StatusCode::BAD_GATEWAY,
                &format!("could not read the namespace's owner on-chain: {e}\n"),
            ))
        };
        let rpc = decdn_client::provider::build_read_provider(&self.chain.governance.rpc_url)
            .map_err(|e| unreachable(sanitize_err_chain(&e)))?;
        let registry = PublisherRegistry::new(public.registry, rpc);
        let lookup = registry.ownerOf(U256::from(ns));
        let owner = tokio::time::timeout(OWNER_LOOKUP_TIMEOUT, lookup.call())
            .await
            .map_err(|_| unreachable("the lookup timed out".to_owned()))?
            .map_err(|e| unreachable(sanitize_error_sources(&e)))?;
        if owner.is_zero() {
            return Err(Box::new(text(
                StatusCode::NOT_FOUND,
                &format!("namespace {ns} does not exist on this deployment\n"),
            )));
        }
        Ok(owner)
    }

    /// The capability the next pull pays with, for a request on the scoped
    /// host `scope` or, with `None`, for any other request: the first one the
    /// gateway holds that this request has not `tried`
    /// ([`Delegates::paying`]), with what it lets a request from `visitor`
    /// pull ([`Self::allowance`]), or `None`. A loopback gateway ignores
    /// scopes and pays with every capability: its user holds them.
    fn paying(
        &self,
        scope: Option<&str>,
        tried: &[DelegateKey],
        visitor: challenge::Visitor,
    ) -> Option<(Credential, Allowance)> {
        let select = self.select(scope);
        let (paying, limits) = self.delegates().paying(select, tried)?;
        Some((paying, self.allowance(limits, visitor)))
    }

    /// How a request on the scoped host `scope` or, with `None`, any other
    /// request selects the capabilities that pay for it.
    const fn select<'a>(&self, scope: Option<&'a str>) -> Select<'a> {
        match scope {
            _ if !self.public() => Select::Every,
            Some(host) => Select::Host(host),
            None => Select::Unscoped,
        }
    }

    /// Record that a pull for a request in `host`'s order of payment
    /// ([`Select::host`]), started at turn `started` ([`Pulling::started`]),
    /// ended whole with `paying` as its payer: if it paid, the capability
    /// takes its place there again ([`Delegates::restore`]).
    fn pulled_whole(&self, paying: &Credential, host: Option<&str>, started: u64, ended: Ended) {
        if ended.paid {
            self.delegates()
                .restore(&delegate_key(paying), host, started);
        }
    }

    /// What a capability with `limits` lets a request from `visitor` pull:
    /// its `max_blob_mb`, and for a visitor with no clearance its challenge
    /// threshold, else `--challenge-above-mb`. A loopback gateway's visitor
    /// always has a clearance. A bound that no size can pass (`u64::MAX`
    /// bytes) bounds nothing, so it costs no size lookup.
    fn allowance(&self, limits: Limits, visitor: challenge::Visitor) -> Allowance {
        let threshold = self.public.as_ref().map_or(0, |p| p.challenge_above_mb);
        let bound = |mb: u64| Some(mib(mb)).filter(|&bytes| bytes < u64::MAX);
        Allowance {
            most: limits.max_blob_mb.and_then(bound),
            uncleared: (visitor != challenge::Visitor::Cleared)
                .then(|| bound(limits.challenge_above_mb.unwrap_or(threshold)))
                .flatten(),
        }
    }

    /// Whether the next capability takes over a pull that failed on
    /// `paying`, with a funding stop when `funding`, for a request in
    /// `host`'s order of payment ([`Select::host`]).
    ///
    /// A funding stop makes the capability pay last on `host`
    /// ([`Delegates::demote`]) at once, so the next request does not start
    /// with it. The turn it takes is the stop's, not that of the chain read
    /// below: a pull that starts during the read is later than the stop, and
    /// can give the capability its place back.
    ///
    /// A node's refusal is not proof, so the chain decides whether the
    /// capability is dropped ([`Self::standing`]): one the chain shows
    /// unable to pay is, with every other capability of its pool when the
    /// pool holds too little for any, and the next takes the pull. A funding
    /// stop the chain does not confirm (nodes count vouchers the chain has
    /// not redeemed yet) leaves the capability held and adds it to `tried`, so
    /// this request moves to the next. Any other failure the chain does not
    /// explain is the pull's own.
    async fn next_pays(
        &self,
        paying: &Credential,
        host: Option<&str>,
        funding: bool,
        tried: &mut Vec<DelegateKey>,
    ) -> bool {
        let before = self.stopped(paying, host, funding);
        if self.drop_unpayable(paying, before).await {
            return true;
        }
        if funding {
            tried.push(delegate_key(paying));
        }
        funding
    }

    /// Make `paying` pay last on `host` when its pull there stopped for
    /// `funding` ([`Delegates::demote`]), and return the place a chain read
    /// that starts now speaks for ([`Delegates::next_place`]).
    fn stopped(&self, paying: &Credential, host: Option<&str>, funding: bool) -> u64 {
        let mut delegates = self.delegates();
        if funding {
            delegates.demote(&delegate_key(paying), host);
        }
        delegates.next_place()
    }

    /// Drop `paying` when the chain shows it cannot pay ([`Self::standing`]),
    /// and every capability of its pool that registered before the place
    /// `before` when the pool holds too little for any. Whether it dropped
    /// any.
    async fn drop_unpayable(&self, paying: &Credential, before: u64) -> bool {
        let key = delegate_key(paying);
        match self.standing(paying, &key).await {
            Standing::Pays => false,
            Standing::Spent => {
                tracing::info!(
                    signer = %paying.signer.address(),
                    pool = %paying.grant.pool_id,
                    "a capability cannot pay on-chain; dropping it"
                );
                self.delegates().retire(&key);
                true
            }
            Standing::PoolShort => {
                self.retire_pool(paying.pool, paying.grant.pool_id, before);
                true
            }
        }
    }

    /// Drop the capabilities of pool `id` on contract `pool` that registered
    /// before the place `before` ([`Delegates::retire_pool`]).
    fn retire_pool(&self, pool: Deployment, id: PoolId, before: u64) {
        let dropped = self.delegates().retire_pool(pool, id, before);
        tracing::info!(
            pool = %id,
            dropped,
            "a pool is not open or holds too little on-chain; dropping its capabilities"
        );
    }

    /// Read each pool on the contract `pool` that the gateway holds a
    /// capability from once, and drop the capabilities of each that is not
    /// open or covers none, as its read answers ([`short_pools`]). A pool that
    /// paid part of its balance and still covers one keeps them all. A
    /// capability that registers during the pass stays: its registration read
    /// the balance, and the next pass reads it again.
    async fn check_pools(&self, pool: &decdn_client::session::PaymentPoolChain) {
        let (before, held) = {
            let delegates = self.delegates();
            (delegates.next_place(), delegates.pools())
        };
        let ids: Vec<PoolId> = held
            .into_iter()
            .filter(|(deployment, _)| *deployment == pool.deployment)
            .map(|(_, id)| id)
            .collect();
        if !ids.is_empty() {
            short_pools(pool, ids, |id| {
                self.retire_pool(pool.deployment, id, before);
            })
            .await;
        }
    }

    /// What the chain shows about whether `paying` can pay ([`standing`]). A
    /// capability is read at most once per [`CAPABILITY_CHECK_INTERVAL`], so
    /// failed pulls cost the operator's RPC a bounded rate of reads; between
    /// reads, and when a read fails, the answer is [`Standing::Pays`].
    async fn standing(&self, paying: &Credential, key: &DelegateKey) -> Standing {
        let due = self
            .delegates()
            .check_due(key, Instant::now(), CAPABILITY_CHECK_INTERVAL);
        let pool = self
            .chain
            .payment_pools
            .iter()
            .find(|pool| pool.deployment == paying.pool);
        let (true, Some(pool)) = (due, pool) else {
            return Standing::Pays;
        };
        standing(pool, &paying.grant, now_secs())
            .await
            .unwrap_or_else(|e| {
                tracing::debug!(error = %sanitize_err_chain(&e), "could not read whether a capability can pay");
                Standing::Pays
            })
    }

    /// Content on the bare host. A bundle or an entry opens as its site for
    /// a browser's navigation, and on a public gateway for every request; a
    /// loopback gateway serves anything else (a client outside a browser) at
    /// the bare host. A blob streams from the bare host as bytes.
    async fn content(
        self: &Arc<Self>,
        headers: &HeaderMap,
        rest: &str,
        visitor: challenge::Visitor,
    ) -> Response<Body> {
        let uri: DecdnUri = match format!("decdn:{rest}").parse() {
            Ok(uri) => uri,
            Err(e) => return text(StatusCode::BAD_REQUEST, &format!("{e}\n")),
        };
        let navigation = headers
            .get("sec-fetch-mode")
            .is_some_and(|mode| mode == "navigate");
        if matches!(uri.target, UriTarget::Bundle | UriTarget::BundleEntry(_))
            && (navigation || self.public())
        {
            return cached_as(&uri.target, self.to_site(&uri, Named::AsIs));
        }
        let get = Ask::Get {
            range: range_header(headers),
            query: None,
        };
        let answer = self
            .paid(None, &uri, Present::Bare, get, visitor, None)
            .await;
        cached_as(&uri.target, answer)
    }

    /// Serve `uri` as `present` says, paid by [`Self::paying`]. On a public
    /// gateway, a capability scoped to a host pays only for a request on
    /// `scope`, a host whose content one party chose (`None` for any other
    /// request). `name` names a blob for its type, as a route's path does;
    /// without it the blob is named by its hash. Each capability pays only
    /// for the objects its size limits let a request from `visitor` pull
    /// ([`Allowance`]). When the limits of every capability refuse the
    /// request, `visitor` gets what the cache holds, and otherwise the
    /// [challenge](challenge::challenged) when a clearance lets a capability
    /// pay, else 413.
    async fn paid(
        self: &Arc<Self>,
        scope: Option<&str>,
        uri: &DecdnUri,
        present: Present,
        ask: Ask<'_>,
        visitor: challenge::Visitor,
        name: Option<&str>,
    ) -> Response<Body> {
        // A capability that cannot pay hands the request to the next one
        // ([`Self::next_pays`]), so it costs a retry, never a failed load.
        // Each pass drops one or adds one to `tried`, so the loop ends. With
        // nothing left that can pay, a response the cache holds whole is
        // still served.
        let mut tried = Vec::new();
        // Each answer is tagged with the request and its payer, for its log
        // line ([`served::logged`]).
        let asked = |response: Response<Body>, payer: Option<&Credential>| {
            let mut response = response;
            response.extensions_mut().insert(served::Asked {
                uri: uri.to_string(),
                payer: payer.map(PayerLabel::of),
            });
            response
        };
        if self.listed.names(&uri.hash) {
            return asked(listed(uri.hash), None);
        }
        // The strongest refusal a capability's limits gave, for the answer
        // when nothing pays.
        let mut withheld = None;
        let host = self.select(scope).host();
        loop {
            let Some((paying, allowance)) = self.paying(scope, &tried, visitor) else {
                if let Some(response) = self.cached_only(uri, present, ask, name).await {
                    return asked(response, None);
                }
                return match withheld {
                    Some(Withheld::Uncleared) => asked(challenge::challenged(visitor, uri), None),
                    Some(Withheld::TooLarge) => asked(too_large(uri), None),
                    None => self.nothing_pays(uri),
                };
            };
            // A capability that pays for no miss of this visitor refuses at
            // once, with no size lookup.
            if allowance.uncleared == Some(0) {
                tried.push(delegate_key(&paying));
                withheld = withheld.max(Some(Withheld::Uncleared));
                continue;
            }
            let pays = Pays {
                paying: &paying,
                allowance,
                host,
            };
            match self.serve(uri, pays, present, ask, name).await {
                Ok(response) => return asked(response, Some(&paying)),
                Err(PullError::Withheld(why)) => {
                    tried.push(delegate_key(&paying));
                    withheld = withheld.max(Some(why));
                }
                Err(e @ (PullError::Funding(_) | PullError::Other(_)))
                    if self
                        .next_pays(
                            &paying,
                            host,
                            matches!(e, PullError::Funding(_)),
                            &mut tried,
                        )
                        .await => {}
                Err(e) => return asked(pull_failed(e, uri, self.public()), Some(&paying)),
            }
        }
    }

    /// The answer for `uri` when nothing the gateway holds can pay: a
    /// loopback gateway's user registers a capability; a public gateway's
    /// client retries, or fetches the URI with a paying client of its own.
    fn nothing_pays(&self, uri: &DecdnUri) -> Response<Body> {
        if self.public() {
            tracing::warn!(%uri, "nothing the gateway holds can pay");
            return cannot_pay(uri);
        }
        text(
            StatusCode::PAYMENT_REQUIRED,
            "the gateway holds no capability that can pay: register one with PUT /_capability\n",
        )
    }

    /// `uri` answered out of the cache alone, at no pull: a blob, a bundle
    /// entry (on a site, the entry [`site::lookup`] resolves the path to,
    /// its `404.html` included), or a site's `index.html`, whose response
    /// bytes the cache holds
    /// ([`Self::cache_hit`]), at a size the gateway knows with no pull. The
    /// manifest comes from what the gateway already holds
    /// ([`Self::known_manifest`]). An empty blob and an unsatisfiable range
    /// are answered too, as they cost nothing. `None` for anything else: a
    /// `HEAD`, a listing, a manifest or a byte the cache lacks. `name` names
    /// a blob for its type, as in [`Self::blob`].
    async fn cached_only(
        self: &Arc<Self>,
        uri: &DecdnUri,
        present: Present,
        ask: Ask<'_>,
        name: Option<&str>,
    ) -> Option<Response<Body>> {
        let Ask::Get { range, .. } = ask else {
            return None;
        };
        let manifest;
        // Whether the entry is the site's `404.html`, the body of a 404.
        let mut names_nothing = false;
        let (hash, path, size) = if matches!(uri.target, UriTarget::Blob) {
            (uri.hash, name, Some(self.blob_size(uri.hash).await?))
        } else {
            let cap_mb = manifest_cap_mb(self.common.max_blob_mb());
            manifest = self.known_manifest(uri.hash, cap_mb).await?.ok()?;
            let exact = |wanted: &str| manifest.entries.iter().find(|e| e.path == wanted);
            let entry = match &uri.target {
                UriTarget::BundleEntry(path) if present == Present::Site => {
                    match site::lookup(&manifest, path) {
                        site::Lookup::Entry(entry) => entry,
                        site::Lookup::NotFound(Some(page)) => {
                            names_nothing = true;
                            page
                        }
                        site::Lookup::Directory | site::Lookup::NotFound(None) => return None,
                    }
                }
                UriTarget::BundleEntry(path) => exact(path)?,
                UriTarget::Bundle if present == Present::Site => exact("index.html")?,
                _ => return None,
            };
            (entry.hash, Some(entry.path.as_str()), entry.size)
        };
        let range = range.filter(|_| !names_nothing);
        let status = |response| {
            if names_nothing {
                not_found_page(response)
            } else {
                response
            }
        };
        let name = served_name(hash, path);
        let extent = match Extent::of(size, range, rewrites(present, path.unwrap_or(&name))) {
            Ok(extent) => extent,
            Err(size) => return Some(not_satisfiable(size)),
        };
        if size == Some(0) {
            return Some(status(empty_entry(&name, hash, present)));
        }
        let engine = self.cache_hit(hash, &extent).await?;
        self.from_cache(engine, hash, path, &extent, present)
            .ok()
            .map(status)
    }

    /// Serve what `uri` names, as `present` says, paid by `pays`, to `ask`: a
    /// `GET` and its `Range` header, honoured on a blob or entry of known
    /// size, or a blob's `HEAD`. `name` names a blob for its type
    /// ([`Self::blob`]).
    async fn serve(
        self: &Arc<Self>,
        uri: &DecdnUri,
        pays: Pays<'_>,
        present: Present,
        ask: Ask<'_>,
        name: Option<&str>,
    ) -> Result<Response<Body>, PullError> {
        let range = match ask {
            Ask::Get { range, .. } => range,
            Ask::Head => None,
        };
        match &uri.target {
            UriTarget::Blob => self.blob(uri, pays, present, ask, name).await,
            UriTarget::BundleEntry(path) => {
                self.entry(uri.hash, uri.namespace, path, pays, present, ask)
                    .await
            }
            UriTarget::Bundle => {
                self.index(uri.hash, uri.namespace, pays, present, range)
                    .await
            }
            _ => Ok(text(StatusCode::BAD_REQUEST, "unsupported URI target\n")),
        }
    }

    /// A blob by its hash. Its verified size ([`Self::blob_size`], else
    /// [`Self::learn_size`]) gives the response its length, caps the pull and
    /// lets one `Range` through, as an entry's declared size does. A response
    /// whose pull
    /// (the whole blob, or the span of its `Range`) passes `--max-blob-mb`
    /// answers 413 before any pull, and a blob the allowance refuses ends in
    /// [`PullError::Withheld`]. A blob the gateway rewrites streams whole,
    /// with no length; its size is learned only for an allowance that bounds
    /// it. A `HEAD` answers with the headers once the size is known. `name`
    /// gives the blob its type, as a route's path does; without it the blob
    /// is named by its hash.
    async fn blob(
        self: &Arc<Self>,
        uri: &DecdnUri,
        pays: Pays<'_>,
        present: Present,
        ask: Ask<'_>,
        path: Option<&str>,
    ) -> Result<Response<Body>, PullError> {
        let Pays {
            paying, allowance, ..
        } = pays;
        let name = path.map_or_else(|| alloy::hex::encode(uri.hash), str::to_owned);
        let rewritten = rewrites(present, &name);
        let mut size = self.blob_size(uri.hash).await;
        if size.is_none() && (!rewritten || allowance.least().is_some()) {
            size = self.learn_size(uri, paying).await?;
        }
        let range = match ask {
            Ask::Get { range, .. } => range,
            Ask::Head => {
                return Ok(head_response(
                    &blob_type(present, &name),
                    size,
                    uri.hash,
                    present,
                ));
            }
        };
        let extent = match Extent::of(size, range, rewritten) {
            Ok(extent) => extent,
            Err(size) => return Ok(not_satisfiable(size)),
        };
        if size != Some(0)
            && let Some(engine) = self.cache_hit(uri.hash, &extent).await
        {
            return self.from_cache(engine, uri.hash, path, &extent, present);
        }
        if let Some(refused) = self.over_blob_cap(extent.billable()) {
            return Ok(refused);
        }
        allowance.admits(size).map_err(PullError::Withheld)?;
        if size == Some(0) {
            return Ok(empty_entry(&name, uri.hash, present));
        }
        self.stream(uri.hash, uri.namespace, pays, path, extent, present)
            .await
    }

    /// A bundle's `entry`, presented as `present` says: from the cache when
    /// it holds the bytes, else pulled by `pays`. An entry whose pull, by its
    /// declared size, passes `--max-blob-mb` answers 413 before any pull, as
    /// a raw blob does ([`Self::over_blob_cap`]), and one the allowance
    /// refuses ends in [`PullError::Withheld`]. An entry whose manifest
    /// declares no size has its proven size learned first, as a raw blob
    /// does, when the allowance bounds it.
    async fn sized_entry(
        self: &Arc<Self>,
        entry: &decdn_client::bundle::ManifestEntry,
        namespace: Option<u64>,
        pays: Pays<'_>,
        present: Present,
        range: Option<&str>,
    ) -> Result<Response<Body>, PullError> {
        let path = entry.path.as_str();
        let extent = match Extent::of(entry.size, range, rewrites(present, path)) {
            Ok(extent) => extent,
            Err(size) => return Ok(not_satisfiable(size)),
        };
        if entry.size != Some(0)
            && let Some(engine) = self.cache_hit(entry.hash, &extent).await
        {
            return self.from_cache(engine, entry.hash, Some(path), &extent, present);
        }
        if let Some(refused) = self.over_blob_cap(extent.billable()) {
            return Ok(refused);
        }
        let mut size = entry.size;
        if size.is_none() && pays.allowance.least().is_some() {
            size = self.blob_size(entry.hash).await;
            if size.is_none() {
                let blob = DecdnUri::new(entry.hash, UriTarget::Blob, namespace);
                size = self.learn_size(&blob, pays.paying).await?;
            }
        }
        pays.allowance.admits(size).map_err(PullError::Withheld)?;
        if entry.size == Some(0) {
            return Ok(empty_entry(path, entry.hash, present));
        }
        self.stream(entry.hash, namespace, pays, Some(path), extent, present)
            .await
    }

    /// The verified size of the blob `hash` that a fetch here learned
    /// ([`PullWorker::size`]), or that of a blob the cache holds whole
    /// ([`Self::cached_size`]); the empty root's is zero. Every size a node
    /// states arrives with its size proof, which the fetch verified (ADR 005 §
    /// Bounded byte ranges), so the server can stop reading a body at
    /// its length.
    async fn blob_size(&self, hash: [u8; 32]) -> Option<u64> {
        if hash == decdn_protocol::EMPTY_ROOT {
            return Some(0);
        }
        if let Some(size) = self.pulls.size(hash).await {
            return Some(size);
        }
        self.cached_size(hash).await
    }

    /// The size of `hash` when the cache holds the whole blob: its last chunk
    /// verified, so the size is the blob's own.
    async fn cached_size(&self, hash: [u8; 32]) -> Option<u64> {
        let present = self
            .cache
            .as_ref()?
            .present_ranges(decdn_cache::Hash::from_bytes(hash))
            .await
            .ok()?;
        present.is_complete().then(|| present.size())
    }

    /// Learn the verified size of the blob `uri` names before its response,
    /// on `paying`'s lanes: the worker runs a fetch that resolves the holders
    /// with discovery opens that name `paying`'s pool, takes the size the
    /// winning holder's answer proves, cancels every open, and writes no
    /// byte. The size joins the verified sizes ([`PullWorker::size`]). When
    /// no answer proves the size, it opens the blob's first byte, which pays
    /// for one chunk group at most.
    ///
    /// # Errors
    ///
    /// What ends the request as it ends a pull: a funding stop, or a fault
    /// before any holder states a size (such as no holder).
    async fn learn_size(
        self: &Arc<Self>,
        uri: &DecdnUri,
        paying: &Credential,
    ) -> Result<Option<u64>, PullError> {
        self.not_missing(uri.hash, uri.namespace)?;
        // The lookup writes nothing; the reader is held to its end, so the
        // pipe never reads as closed.
        let (writer, _reader) = tokio::io::duplex(1);
        let (done, ended) = oneshot::channel();
        self.pulls.pull(Job {
            blob: BlobFetch {
                estimate: false,
                progress: None,
                unseal: None,
                hash: uri.hash,
                output: PathBuf::from("-"),
                namespace: uri.namespace,
                common: self.common.clone(),
                read_ahead: None,
                size_cap: None,
                range: None,
                size_only: true,
                end_without_holder: true,
            },
            paying: paying.clone(),
            writer,
            done,
            // A size lookup is not a pull in flight.
            listing: Box::new(()),
        })?;
        let looked = match ended.await {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(e)) => Err(classify(e)),
            Err(_) => Err(PullError::Other(anyhow::anyhow!(
                "the size lookup ended without a result"
            ))),
        };
        self.note_missing(uri.hash, uri.namespace, looked)?;
        Ok(self.pulls.size(uri.hash).await)
    }

    /// One bundle entry, by its literal manifest path. A path the manifest
    /// lacks answers 404, and so does a blob that is not a manifest or a
    /// malformed one ([`Self::manifest`]). A site resolves the path as
    /// [`site::lookup`] orders it: a path that names a directory with an
    /// `index.html` redirects to the directory, with the request's query
    /// kept ([`to_directory`]); a path with no entry serves the page
    /// `<path>.html`; and a path that names nothing answers 404 with the
    /// bundle's root `404.html`, when it has one ([`not_found_page`]). The
    /// entry is served as [`Self::sized_entry`] serves it.
    async fn entry(
        self: &Arc<Self>,
        manifest_hash: [u8; 32],
        namespace: Option<u64>,
        path: &str,
        pays: Pays<'_>,
        present: Present,
        ask: Ask<'_>,
    ) -> Result<Response<Body>, PullError> {
        let (range, query) = match ask {
            Ask::Get { range, query } => (range, query),
            Ask::Head => (None, None),
        };
        let manifest = self.manifest(manifest_hash, namespace, pays).await?;
        let found = if present == Present::Site {
            site::lookup(&manifest, path)
        } else {
            manifest
                .entries
                .iter()
                .find(|e| e.path == path)
                .map_or(site::Lookup::NotFound(None), site::Lookup::Entry)
        };
        match found {
            site::Lookup::Entry(entry) => {
                self.sized_entry(entry, namespace, pays, present, range)
                    .await
            }
            site::Lookup::Directory => Ok(to_directory(manifest_hash, path, query)),
            // The page is the body of a 404, whole: it takes no range.
            site::Lookup::NotFound(Some(page)) => self
                .sized_entry(page, namespace, pays, present, None)
                .await
                .map(not_found_page),
            site::Lookup::NotFound(None) => Ok(no_entry(path)),
        }
    }

    /// A bundle as a whole: on a site, its `index.html` when it has one;
    /// otherwise an HTML index of its entries, each linking to its URL.
    async fn index(
        self: &Arc<Self>,
        manifest_hash: [u8; 32],
        namespace: Option<u64>,
        pays: Pays<'_>,
        present: Present,
        range: Option<&str>,
    ) -> Result<Response<Body>, PullError> {
        let manifest = self.manifest(manifest_hash, namespace, pays).await?;
        if present == Present::Site
            && let Some(entry) = manifest.entries.iter().find(|e| e.path == "index.html")
        {
            return self
                .sized_entry(entry, namespace, pays, present, range)
                .await;
        }
        let uri = DecdnUri::new(manifest_hash, UriTarget::Bundle, namespace);
        let mut page = String::new();
        let _ = write_listing(
            &mut page,
            &manifest,
            manifest_hash,
            namespace,
            present,
            &uri,
        );
        Ok(html(StatusCode::OK, &page))
    }

    /// What the gateway knows of `hash` as a manifest: the parsed manifest,
    /// or why it is none.
    /// What the gateway knows of `hash` as a manifest with no pull: a parsed
    /// manifest or a verdict it kept ([`Self::cached_manifest`]), else the
    /// blob the cache holds whole ([`Self::manifest_from_cache`]).
    async fn known_manifest(
        &self,
        hash: [u8; 32],
        cap_mb: u64,
    ) -> Option<Result<Arc<BundleManifest>, NotManifest>> {
        match self.cached_manifest(&hash) {
            Some(known) => Some(known),
            None => self.manifest_from_cache(hash, cap_mb).await,
        }
    }

    /// The manifest `hash` read out of the cache, when the cache holds the
    /// blob whole and it fits the manifest cap `cap_mb`: parsed with no pull,
    /// and kept as a pulled manifest or verdict is. A blob past the cap is
    /// left to a pull, whose cap stop names the raw blob.
    async fn manifest_from_cache(
        &self,
        hash: [u8; 32],
        cap_mb: u64,
    ) -> Option<Result<Arc<BundleManifest>, NotManifest>> {
        let engine = self.cache.as_ref()?;
        let size = self.cached_size(hash).await?;
        if size == 0 || size > cap_mb.saturating_mul(1024 * 1024) {
            return None;
        }
        let bytes = engine
            .export_range(decdn_cache::Hash::from_bytes(hash), 0, size)
            .await
            .ok()?;
        let verdict = BundleManifest::parse(&bytes)
            .map(Arc::new)
            .map_err(NotManifest::unparsed);
        match &verdict {
            Ok(manifest) => self
                .manifests
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .insert(hash, Arc::clone(manifest), bytes.len()),
            Err(not) => self
                .not_manifests
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .insert(hash, not.clone()),
        }
        Some(verdict)
    }

    fn cached_manifest(&self, hash: &[u8; 32]) -> Option<Result<Arc<BundleManifest>, NotManifest>> {
        let manifest = self
            .manifests
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(hash);
        if let Some(manifest) = manifest {
            return Some(Ok(manifest));
        }
        self.not_manifests
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(hash)
            .map(Err)
    }

    /// The bundle manifest `hash`, from the cache or pulled. The pull requests,
    /// and so pays for, at most the manifest cap. A blob that is no manifest
    /// is remembered as such (up to [`MAX_NOT_MANIFESTS`] hashes), so a repeat
    /// request answers without a pull. A pull that ends for any other reason
    /// is not, and a later request pulls again. On a public gateway, the
    /// requests that waited on a fill which failed upstream share its failure
    /// ([`Flight`]).
    ///
    /// A pull of a manifest that the allowance may refuse learns the
    /// manifest's size first ([`Self::learn_size`]), and one that the
    /// allowance refuses ends in [`PullError::Withheld`] with no pull.
    async fn manifest(
        self: &Arc<Self>,
        hash: [u8; 32],
        namespace: Option<u64>,
        pays: Pays<'_>,
    ) -> Result<Arc<BundleManifest>, PullError> {
        let Pays {
            paying, allowance, ..
        } = pays;
        let blob_cap_mb = self.common.max_blob_mb();
        let cap_mb = manifest_cap_mb(blob_cap_mb);
        let raw = raw_blob_hint(hash, namespace);
        // The raw blob pulls under the gateway's own cap, so it is a way past
        // the manifest cap only when that cap is higher.
        let raw_past_cap = blob_cap_mb == 0 || cap_mb < blob_cap_mb;
        let not_manifest = |verdict: &NotManifest| {
            PullError::NotManifest(verdict.error(cap_mb, &raw, raw_past_cap))
        };
        if let Some(known) = self.known_manifest(hash, cap_mb).await {
            return known.map_err(|verdict| not_manifest(&verdict));
        }
        // The manifest cap bounds the pull, so only a tighter allowance needs
        // the size.
        if allowance.least().is_some_and(|least| least < mib(cap_mb)) {
            let mut size = self.blob_size(hash).await;
            if size.is_none() {
                let uri = DecdnUri::new(hash, UriTarget::Blob, namespace);
                size = self.learn_size(&uri, paying).await?;
            }
            allowance.admits(size).map_err(PullError::Withheld)?;
        }
        let flight = self.manifest_flight((hash, namespace));
        let seen = flight.ended.load(Ordering::Relaxed);
        let mut failed = flight.failed.lock().await;
        // A request that waited on the fill lock finds what the one before it
        // pulled.
        if let Some(known) = self.known_manifest(hash, cap_mb).await {
            return known.map_err(|verdict| not_manifest(&verdict));
        }
        if flight.ended.load(Ordering::Relaxed) > seen
            && let Some(cause) = failed.as_deref()
        {
            return Err(PullError::Other(anyhow::anyhow!("{cause}")));
        }
        let pulled = self.pull_manifest(hash, namespace, pays, cap_mb).await;
        *failed = match &pulled {
            Err(ManifestStop::Pull(PullError::Other(cause))) if self.public() => {
                Some(format!("{cause:#}"))
            }
            _ => None,
        };
        flight.ended.fetch_add(1, Ordering::Relaxed);
        match pulled {
            Ok((manifest, size)) => {
                self.manifests
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .insert(hash, Arc::clone(&manifest), size);
                Ok(manifest)
            }
            Err(ManifestStop::Not(verdict)) => {
                let error = not_manifest(&verdict);
                self.not_manifests
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .insert(hash, verdict);
                Err(error)
            }
            Err(ManifestStop::Pull(e)) => Err(e),
        }
    }

    /// The fill lock that serializes fills of the manifest `key`
    /// ([`Gateway::manifest_fills`]). The caller locks it, re-checks the
    /// cache, and only then pulls.
    fn manifest_flight(&self, key: FlightKey) -> Arc<Flight> {
        self.manifest_fills.get(key)
    }

    /// `n` bytes of the manifest buffer budget ([`MANIFEST_BUFFER_BYTES`]),
    /// or [`PullError::Busy`] at once when the budget is spent.
    fn manifest_buffer_bytes(&self, n: usize) -> Result<SemaphorePermit<'_>, PullError> {
        u32::try_from(n)
            .ok()
            .and_then(|n| self.manifest_buffer.try_acquire_many(n).ok())
            .ok_or(PullError::Busy)
    }

    /// Pull `hash` under the manifest cap of `cap_mb` and parse it. Returns
    /// the manifest and its JSON length, the weight the manifest cache counts.
    async fn pull_manifest(
        self: &Arc<Self>,
        hash: [u8; 32],
        namespace: Option<u64>,
        pays: Pays<'_>,
        cap_mb: u64,
    ) -> Result<(Arc<BundleManifest>, usize), ManifestStop> {
        let Pulling {
            first,
            mut reader,
            done,
            started,
            ..
        } = self
            .start_pull(hash, namespace, pays.paying, cap_mb, None, None)
            .await
            .map_err(|e| over_manifest_cap(e.into()))?;
        // The buffer's capacity, held against the budget until the fill ends.
        let mut held = self.manifest_buffer_bytes(first.len())?;
        let mut bytes = first.to_vec();
        let read = async {
            let mut buf = vec![0u8; CHUNK_BYTES];
            loop {
                let n = reader
                    .read(&mut buf)
                    .await
                    .map_err(|e| PullError::Other(e.into()))?;
                if n == 0 {
                    break;
                }
                // A backstop: the manifest cap ends the pull before this.
                let len = bytes.len().saturating_add(n);
                if len > MAX_MANIFEST_BYTES {
                    return Err(ManifestStop::Not(NotManifest::Plain(format!(
                        "the blob is larger than {MAX_MANIFEST_BYTES} bytes, the most this \
                         gateway reads as a bundle manifest"
                    ))));
                }
                // Grown by hand so the buffer's capacity stays within the cap.
                if len > bytes.capacity() {
                    let grown = bytes
                        .capacity()
                        .saturating_mul(2)
                        .max(len)
                        .min(MAX_MANIFEST_BYTES);
                    held.merge(self.manifest_buffer_bytes(grown.saturating_sub(bytes.capacity()))?);
                    bytes.reserve_exact(grown.saturating_sub(bytes.len()));
                }
                bytes.extend_from_slice(buf.get(..n).unwrap_or_default());
            }
            finished(done).await.map_err(ManifestStop::from)
        }
        .await;
        let ended = read.map_err(over_manifest_cap)?;
        self.pulled_whole(pays.paying, pays.host, started, ended);
        // The blob fits under the manifest cap, so it fits under the gateway's.
        let manifest = BundleManifest::parse(&bytes)
            .map_err(|e| ManifestStop::Not(NotManifest::unparsed(e)))?;
        Ok((Arc::new(manifest), bytes.len()))
    }

    /// A response streaming `hash`'s verified bytes, presented as `present`
    /// says. Errors that come before the first byte become the error status;
    /// a later one aborts the body.
    async fn stream(
        self: &Arc<Self>,
        hash: [u8; 32],
        namespace: Option<u64>,
        pays: Pays<'_>,
        path: Option<&str>,
        extent: Extent,
        present: Present,
    ) -> Result<Response<Body>, PullError> {
        if self.listed.names(&hash) {
            return Ok(listed(hash));
        }
        let name = served_name(hash, path);
        let (content_type, rewrite) = presentation(present, &name);
        // The pull holds no more than the size the manifest declares or a
        // pull verified, and takes only the window a range asked for.
        let Pulling {
            first,
            reader,
            done,
            delivered: delivered_at,
            started,
        } = self
            .start_pull(
                hash,
                namespace,
                pays.paying,
                self.common.max_blob_mb(),
                extent.size,
                extent.window,
            )
            .await?;
        let state = Streaming {
            first: Some(first),
            reader,
            done: Some(done),
            rewrite,
            length: extent.length(),
            delivered: 0,
            delivered_at,
            paying: pays.paying.clone(),
            host: pays.host.map(str::to_owned),
            started,
            gateway: Arc::clone(self),
        };
        let body = futures_util::stream::unfold(state, next_frame);
        let mut response = streamed_response(&name, &content_type, present, &extent, body)?;
        response.extensions_mut().insert(served::Answered::Pull {
            span: extent.billable(),
        });
        Ok(response)
    }

    /// The cache entry of `hash` when it holds every byte `extent` streams,
    /// at the size `extent` names; `None` with no cache, or an extent of
    /// unknown size. The entry's size is the size its fill opened with, which
    /// a holder proved, so a declared size that differs is no hit.
    async fn cache_hit(&self, hash: [u8; 32], extent: &Extent) -> Option<CacheEngine> {
        let engine = self.cache.as_ref()?;
        let size = extent.size?;
        let present = engine
            .present_ranges(decdn_cache::Hash::from_bytes(hash))
            .await
            .ok()?;
        if present.size() != size {
            return None;
        }
        let (offset, len) = extent.window.unwrap_or((0, size));
        let end = offset.saturating_add(len);
        let needed = bao_tree::ChunkRanges::from(
            bao_tree::ChunkNum(offset / BAO_CHUNK_BYTES)
                ..bao_tree::ChunkNum(end.div_ceil(BAO_CHUNK_BYTES)),
        );
        needed
            .is_subset(present.chunk_ranges())
            .then(|| engine.clone())
    }

    /// A response streaming `hash`'s bytes straight out of `engine`, which
    /// holds every one of them ([`Self::cache_hit`]): no pull. A read that
    /// fails mid-body (the entry evicted under it) ends the body with an
    /// error.
    fn from_cache(
        self: &Arc<Self>,
        engine: CacheEngine,
        hash: [u8; 32],
        path: Option<&str>,
        extent: &Extent,
        present: Present,
    ) -> Result<Response<Body>, PullError> {
        if self.listed.names(&hash) {
            return Ok(listed(hash));
        }
        let name = served_name(hash, path);
        let (content_type, rewrite) = presentation(present, &name);
        let size = extent.size.unwrap_or_default();
        let (offset, len) = extent.window.unwrap_or((0, size));
        self.metrics.cache_hit();
        let state = CachedBody {
            chunks: read_cached(
                engine,
                decdn_cache::Hash::from_bytes(hash),
                offset,
                offset.saturating_add(len),
            ),
            rewrite,
            gateway: Arc::clone(self),
            ended: false,
        };
        let body = futures_util::stream::unfold(state, next_cached_frame);
        let mut response = streamed_response(&name, &content_type, present, extent, body)?;
        response.extensions_mut().insert(served::Answered::Cache);
        Ok(response)
    }

    /// `HEAD` on the public bare host, or under a site's `/_decdn/`: a blob's
    /// headers, with its length when a pull here verified it
    /// ([`Self::blob_size`]), at no pull; a blob of unknown size learns its
    /// size as its `GET` would ([`Self::learn_size`]), paid as [`Self::paid`]
    /// pays. A bundle or an entry redirects to its site, at no pull, where
    /// `GET` under `/_decdn/` would serve a page's request for it inline; a
    /// request that `named` a directory (`rest` names its `index.html`)
    /// redirects to the directory on the site.
    ///
    /// `scoped_bundle` is a host a pointer serves and the bundle the pointer
    /// names: a capability scoped to the host pays for the size lookup of
    /// that bundle's own hash.
    async fn head_blob(
        self: &Arc<Self>,
        rest: &str,
        present: Present,
        scoped_bundle: Option<(&str, [u8; 32])>,
        named: Named,
        visitor: challenge::Visitor,
    ) -> Response<Body> {
        let uri: DecdnUri = match format!("decdn:{rest}").parse() {
            Ok(uri) => uri,
            Err(e) => return text(StatusCode::BAD_REQUEST, &format!("{e}\n")),
        };
        let scope = scoped_bundle
            .filter(|(_, bundle)| *bundle == uri.hash)
            .map(|(host, _)| host);
        let answer = match uri.target {
            UriTarget::Blob => match self.blob_size(uri.hash).await {
                Some(size) => {
                    let name = alloy::hex::encode(uri.hash);
                    head_response(&blob_type(present, &name), Some(size), uri.hash, present)
                }
                None => {
                    self.paid(scope, &uri, present, Ask::Head, visitor, None)
                        .await
                }
            },
            UriTarget::Bundle | UriTarget::BundleEntry(_) => self.to_site(&uri, named),
            _ => text(StatusCode::BAD_REQUEST, "unsupported URI target\n"),
        };
        cached_as(&uri.target, answer)
    }

    /// `HEAD` on a public site: the entry's headers from the bundle manifest,
    /// which the gateway pulls once and caches, so the request costs no pull
    /// of the entry. A directory answers for its `index.html`, and the root
    /// for the bundle's; a response the gateway would rewrite has no length.
    /// A path resolves as `GET` resolves it ([`site::lookup`]): one that
    /// names a directory redirects to it with `query` kept, one with no
    /// entry answers for the page `<path>.html`, and one that names nothing
    /// answers 404, with the headers of the bundle's root `404.html` when it
    /// has one. `scope` is the host, when a namespace's pointer named the
    /// site. A `visitor` with no clearance gets only a manifest the gateway
    /// holds.
    async fn head_site(
        self: &Arc<Self>,
        site: &Site,
        path: &str,
        query: Option<&str>,
        scope: Option<&str>,
        visitor: challenge::Visitor,
    ) -> Response<Body> {
        // The same resolution as `GET`: a directory is its `index.html`, and
        // the path decodes as a `decdn:` URI's does.
        let entry = if path.len() > 1 && path.ends_with('/') {
            format!("{path}index.html")
        } else {
            path.to_owned()
        };
        let hex = alloy::hex::encode(site.hash);
        let uri = match format!("decdn:{hex}{entry}").parse::<DecdnUri>() {
            Ok(uri) => DecdnUri::new(uri.hash, uri.target, site.namespace),
            Err(e) => return text(StatusCode::NOT_FOUND, &format!("{e}\n")),
        };
        // The manifest is a paid pull, unless the gateway holds it. As in
        // `paid`: a capability that cannot pay hands the pull to the next.
        let cap_mb = manifest_cap_mb(self.common.max_blob_mb());
        let mut tried = Vec::new();
        let mut withheld = None;
        let host = self.select(scope).host();
        let manifest = loop {
            let Some((paying, allowance)) = self.paying(scope, &tried, visitor) else {
                if let Some(Ok(manifest)) = self.known_manifest(site.hash, cap_mb).await {
                    break manifest;
                }
                return match withheld {
                    Some(Withheld::Uncleared) => challenge::challenged(visitor, &uri),
                    Some(Withheld::TooLarge) => too_large(&uri),
                    None => self.nothing_pays(&uri),
                };
            };
            if allowance.uncleared == Some(0) {
                tried.push(delegate_key(&paying));
                withheld = withheld.max(Some(Withheld::Uncleared));
                continue;
            }
            let pays = Pays {
                paying: &paying,
                allowance,
                host,
            };
            match self.manifest(site.hash, site.namespace, pays).await {
                Ok(manifest) => break manifest,
                Err(PullError::Withheld(why)) => {
                    tried.push(delegate_key(&paying));
                    withheld = withheld.max(Some(why));
                }
                Err(e @ (PullError::Funding(_) | PullError::Other(_)))
                    if self
                        .next_pays(
                            &paying,
                            host,
                            matches!(e, PullError::Funding(_)),
                            &mut tried,
                        )
                        .await => {}
                Err(e) => return pull_failed(e, &uri, true),
            }
        };
        match &uri.target {
            // The root is the bundle's `index.html`, else its listing: a page
            // with no fixed length.
            UriTarget::Bundle => match manifest.entries.iter().find(|e| e.path == "index.html") {
                Some(index) => site_head(index),
                None => head_response("text/html; charset=utf-8", None, site.hash, Present::Site),
            },
            UriTarget::BundleEntry(path) => match site::lookup(&manifest, path) {
                site::Lookup::Entry(entry) => site_head(entry),
                site::Lookup::Directory => to_directory(site.hash, path, query),
                site::Lookup::NotFound(Some(page)) => not_found_page(site_head(page)),
                site::Lookup::NotFound(None) => no_entry(path),
            },
            _ => text(StatusCode::BAD_REQUEST, "unsupported URI target\n"),
        }
    }

    /// Hand the pull of `hash` to the worker, capped at `max_blob_mb` and at
    /// `size_cap` bytes when the blob's size is known, over the byte window
    /// `range` or the whole blob, and wait for its first verified bytes. The
    /// pull writes into a pipe the response reads from. It is listed as in
    /// flight until the worker's pull ends.
    ///
    /// # Errors
    ///
    /// [`PullError::Busy`] at once when the worker refuses the pull, or what
    /// ends the pull before its first byte.
    async fn start_pull(
        self: &Arc<Self>,
        hash: [u8; 32],
        namespace: Option<u64>,
        paying: &Credential,
        max_blob_mb: u64,
        size_cap: Option<u64>,
        range: Option<(u64, u64)>,
    ) -> Result<Pulling, PullError> {
        self.not_missing(hash, namespace)?;
        let started = self.delegates().turn();
        let (writer, mut reader) = tokio::io::duplex(PIPE_BYTES);
        let (done_tx, done_rx) = oneshot::channel();
        let mut common = self.common.clone();
        common.max_blob_mb = Some(max_blob_mb);
        // Listed before the worker has the job, so a pull waiting for its
        // slot shows as in flight.
        let guard = PullGuard::new(Arc::clone(self), paying, hash, namespace, range);
        let delivered = Arc::clone(&guard.delivered);
        self.pulls.pull(Job {
            blob: BlobFetch {
                estimate: false,
                progress: None,
                unseal: None,
                hash,
                output: PathBuf::from("-"),
                namespace,
                common,
                read_ahead: self.public().then_some(PUBLIC_READ_AHEAD_BYTES),
                size_cap,
                range,
                size_only: false,
                end_without_holder: true,
            },
            paying: paying.clone(),
            writer,
            done: done_tx,
            listing: Box::new(guard),
        })?;
        let first = first_chunk(&mut reader, done_rx).await;
        let (first, done) = self.note_missing(hash, namespace, first)?;
        Ok(Pulling {
            first,
            reader,
            done,
            delivered,
            started,
        })
    }

    /// `Err(`[`PullError::Missing`]`)` when a pull of `hash` through
    /// `namespace` found no node to hold it within [`MISSING_FOR`], so the
    /// request starts no pull.
    fn not_missing(&self, hash: [u8; 32], namespace: Option<u64>) -> Result<(), PullError> {
        let missing = self
            .missing
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains(&(hash, namespace), Instant::now());
        if missing {
            return Err(PullError::Missing(anyhow::anyhow!(
                "a pull within the last {}s found no node to hold this blob",
                MISSING_FOR.as_secs()
            )));
        }
        Ok(())
    }

    /// `pulled`, the result of a pull of `hash` through `namespace`, after
    /// remembering the blob as missing when no node holds it.
    fn note_missing<T>(
        &self,
        hash: [u8; 32],
        namespace: Option<u64>,
        pulled: Result<T, PullError>,
    ) -> Result<T, PullError> {
        if let Err(PullError::Missing(_)) = &pulled {
            self.missing
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .insert((hash, namespace), Instant::now());
        }
        pulled
    }
}

/// The next frame of a streaming body, or `None` at its end: the pull's first
/// bytes, then each chunk off the pipe, passed through the rewrite. A pull
/// error after the first byte ends the body with an error, so a browser never
/// takes a verified prefix for the whole file; a funding stop makes the paying
/// capability pay last before that frame is out, and then checks it on-chain
/// ([`Gateway::drop_unpayable`]).
async fn next_frame(mut s: Streaming) -> Option<(Result<Frame<Bytes>, std::io::Error>, Streaming)> {
    let gateway = Arc::clone(&s.gateway);
    let chunk = if let Some(first) = s.first.take() {
        first
    } else {
        let mut buf = vec![0u8; CHUNK_BYTES];
        match s.reader.read(&mut buf).await {
            Ok(0) => {
                match finished(s.done.take()?).await {
                    Ok(ended) => {
                        gateway.pulled_whole(&s.paying, s.host.as_deref(), s.started, ended);
                    }
                    Err(e) => {
                        if let PullError::Funding(_) = &e {
                            let before = gateway.stopped(&s.paying, s.host.as_deref(), true);
                            // Off the body's path: the chain read must not hold
                            // the error frame back.
                            let paying = s.paying.clone();
                            tokio::spawn(async move {
                                gateway.drop_unpayable(&paying, before).await;
                            });
                        }
                        s.rewrite = None;
                        let e = std::io::Error::other(pull_error_text(&e));
                        return Some((Err(e), s));
                    }
                }
                // The pull is whole: the rewrite lets out its tail.
                let tail = s.rewrite.take()?.finish().map(Frame::data);
                return Some((tail, s));
            }
            Ok(n) => {
                buf.truncate(n);
                Bytes::from(buf)
            }
            Err(e) => {
                s.done = None;
                return Some((Err(e), s));
            }
        }
    };
    s.delivered = s
        .delivered
        .saturating_add(u64::try_from(chunk.len()).unwrap_or(u64::MAX));
    s.delivered_at.store(s.delivered, Ordering::Relaxed);
    gateway.metrics.bytes(chunk.len());
    let out = match s.rewrite.as_mut() {
        Some(rewrite) => rewrite.feed(&chunk),
        None => Ok(chunk),
    };
    if out.is_err() {
        s.done = None;
    }
    Some((out.map(Frame::data), s))
}

/// One bao chunk, the unit the cache records presence in.
const BAO_CHUNK_BYTES: u64 = 1024;

/// The name a response for `hash` carries: the last segment of its bundle
/// `path`, or the hash in hex.
fn served_name(hash: [u8; 32], path: Option<&str>) -> String {
    path.and_then(|p| p.rsplit('/').next())
        .map_or_else(|| alloy::hex::encode(hash), str::to_owned)
}

/// The content type a response named `name` carries, presented as
/// `present` says, and the rewrite its bytes pass through on a site.
fn presentation(present: Present, name: &str) -> (String, Option<Rewrite>) {
    match present {
        Present::Bare | Present::Download => (content_type(name), None),
        Present::Site => {
            let content_type = site::content_type(name);
            let essence = content_type.split(';').next().unwrap_or_default();
            let rewrite = Rewrite::for_type(essence);
            (content_type, rewrite)
        }
    }
}

/// The response that streams `body`, a blob named `name` presented as
/// `present` says, over `extent`.
fn streamed_response<S>(
    name: &str,
    content_type: &str,
    present: Present,
    extent: &Extent,
    body: S,
) -> Result<Response<Body>, PullError>
where
    S: futures_util::Stream<Item = Result<Frame<Bytes>, std::io::Error>> + Send + Sync + 'static,
{
    let disposition = if present == Present::Download {
        "attachment"
    } else {
        "inline"
    };
    let status = if extent.window.is_some() {
        StatusCode::PARTIAL_CONTENT
    } else {
        StatusCode::OK
    };
    let mut response = Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, content_type)
        .header(
            header::CONTENT_DISPOSITION,
            format!(
                "{disposition}; filename=\"{}\"",
                name.replace(['"', '\\'], "_")
            ),
        )
        .header(header::X_CONTENT_TYPE_OPTIONS, "nosniff");
    if present == Present::Bare {
        response = response.header(header::CONTENT_SECURITY_POLICY, "sandbox");
    }
    if let Some(size) = extent.length() {
        response = response.header(header::CONTENT_LENGTH, size);
    }
    if extent.fixed {
        response = response.header(header::ACCEPT_RANGES, "bytes");
    }
    if let (Some((offset, len)), Some(total)) = (extent.window, extent.size) {
        response = response.header(
            header::CONTENT_RANGE,
            format!(
                "bytes {offset}-{}/{total}",
                offset.saturating_add(len).saturating_sub(1)
            ),
        );
    }
    response
        .body(StreamBody::new(body).boxed())
        .map_err(|e| PullError::Other(e.into()))
}

/// Read `[offset, end)` of `hash` out of `engine` on a task of its own, one
/// [`CHUNK_BYTES`] read at a time, into the channel it returns. A failed or
/// short read sends its error and ends the channel; a dropped receiver stops
/// the reads. The hit counts as a use of the entry for eviction, and the
/// task holds the entry against eviction until its reads end.
fn read_cached(
    engine: CacheEngine,
    hash: decdn_cache::Hash,
    offset: u64,
    end: u64,
) -> mpsc::Receiver<std::io::Result<Bytes>> {
    let (tx, rx) = mpsc::channel(2);
    engine.observe_hit(hash);
    let held = engine.hold_in_use(hash);
    tokio::spawn(async move {
        let _held = held;
        let chunk = u64::try_from(CHUNK_BYTES).unwrap_or(u64::MAX);
        let mut next = offset;
        while next < end {
            let len = (end - next).min(chunk);
            let read = match engine.export_range(hash, next, len).await {
                Ok(bytes) => bytes,
                Err(e) => {
                    let e = std::io::Error::other(format!("read the gateway cache: {e}"));
                    let _ = tx.send(Err(e)).await;
                    return;
                }
            };
            if read.is_empty() {
                let e = std::io::Error::other("the cache entry ended short");
                let _ = tx.send(Err(e)).await;
                return;
            }
            next = next.saturating_add(u64::try_from(read.len()).unwrap_or(u64::MAX));
            if tx.send(Ok(read)).await.is_err() {
                return;
            }
        }
    });
    rx
}

/// A response body read out of the cache: the chunks [`read_cached`] sends,
/// passed through the rewrite.
struct CachedBody {
    chunks: mpsc::Receiver<std::io::Result<Bytes>>,
    rewrite: Option<Rewrite>,
    gateway: Arc<Gateway>,
    /// Set once the body sent its last frame.
    ended: bool,
}

/// The next frame of a body read out of the cache, or `None` at its end.
async fn next_cached_frame(
    mut s: CachedBody,
) -> Option<(Result<Frame<Bytes>, std::io::Error>, CachedBody)> {
    if s.ended {
        return None;
    }
    let out = match s.chunks.recv().await {
        Some(Ok(chunk)) => {
            s.gateway.metrics.bytes(chunk.len());
            match s.rewrite.as_mut() {
                Some(rewrite) => rewrite.feed(&chunk),
                None => Ok(chunk),
            }
        }
        Some(Err(e)) => Err(e),
        // Every byte is out: the rewrite lets out its tail.
        None => {
            s.ended = true;
            return s
                .rewrite
                .take()
                .map(|rewrite| (rewrite.finish().map(Frame::data), s));
        }
    };
    s.ended = out.is_err();
    Some((out.map(Frame::data), s))
}

/// A pull the worker runs, with its first verified bytes
/// ([`Gateway::start_pull`]).
struct Pulling {
    /// Its first bytes; empty for an empty blob.
    first: Bytes,
    /// The pipe the rest arrives on.
    reader: DuplexStream,
    /// Its result.
    done: oneshot::Receiver<anyhow::Result<Ended>>,
    /// Its listing's count of delivered bytes.
    delivered: Arc<AtomicU64>,
    /// The turn it started at ([`Delegates::turn`]).
    started: u64,
}

/// A response body in flight: the pull's first bytes until they go out, the
/// pipe the rest arrives on, the pull's result until it is read, and the
/// rewrite the bytes pass through, if any.
struct Streaming {
    first: Option<Bytes>,
    reader: DuplexStream,
    done: Option<oneshot::Receiver<anyhow::Result<Ended>>>,
    rewrite: Option<Rewrite>,
    /// The length the response declares, when it has one.
    length: Option<u64>,
    /// Content bytes handed to the response so far.
    delivered: u64,
    /// The pull's listing's count of delivered bytes, which `/_status` reads
    /// while the worker runs the pull.
    delivered_at: Arc<AtomicU64>,
    /// The capability that pays for the pull.
    paying: Credential,
    /// The host whose order of payment the request follows
    /// ([`Select::host`]).
    host: Option<String>,
    /// The turn the pull started at ([`Pulling::started`]).
    started: u64,
    gateway: Arc<Gateway>,
}

/// The server stops reading a body at the length its response declares, and
/// drops it before the pull reports. If the capability pays last there, a
/// task of its own waits for the report, which can give the capability its
/// place again ([`Gateway::pulled_whole`]). Any other drop ends the pull.
impl Drop for Streaming {
    fn drop(&mut self) {
        let whole = self.length.is_some_and(|length| self.delivered >= length);
        let Some(done) = self.done.take().filter(|_| whole) else {
            return;
        };
        let key = delegate_key(&self.paying);
        if !self.gateway.delegates().demoted(&key, self.host.as_deref()) {
            return;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let (paying, host) = (self.paying.clone(), self.host.take());
        let started = self.started;
        let gateway = Arc::clone(&self.gateway);
        runtime.spawn(async move {
            if let Ok(ended) = finished(done).await {
                gateway.pulled_whole(&paying, host.as_deref(), started, ended);
            }
        });
    }
}

/// Serialize `address` EIP-55 checksummed: every address in `/_status` and
/// `GET /_capability` has this one spelling.
fn eip55<S: serde::Serializer>(address: &Address, s: S) -> Result<S::Ok, S::Error> {
    s.collect_str(address)
}

/// Serialize a content hash as bare lowercase hex, the spelling a gateway URL
/// and a `decdn:` URI carry.
fn bare_hex<S: serde::Serializer>(hash: &B256, s: S) -> Result<S::Ok, S::Error> {
    s.serialize_str(&alloy::hex::encode(hash))
}

/// The capability that pays for a pull, as `/_status` lists it.
#[derive(Debug, Clone, Copy, serde::Serialize)]
struct PayerLabel {
    /// The delegate key.
    #[serde(serialize_with = "eip55")]
    signer: Address,
    /// The pool the capability spends, `0x` hex.
    pool: PoolId,
}

impl PayerLabel {
    fn of(paying: &Credential) -> Self {
        Self {
            signer: paying.signer.address(),
            pool: paying.grant.pool_id,
        }
    }
}

/// A pull in flight, held by its [`PullGuard`].
struct ActivePull {
    hash: [u8; 32],
    namespace: Option<u64>,
    range: Option<(u64, u64)>,
    payer: PayerLabel,
    since: Instant,
    /// Content bytes its response delivered so far.
    delivered: Arc<AtomicU64>,
}

/// One pull in flight as `/_status` lists it.
#[derive(Debug, serde::Serialize)]
struct ActivePullView {
    /// The blob, hex.
    hash: String,
    /// The namespace the request named, if any.
    namespace: Option<u64>,
    /// The byte window, `[offset, length]`, of a ranged pull.
    range: Option<(u64, u64)>,
    payer: PayerLabel,
    /// Seconds since the pull started.
    since_secs: u64,
    /// Content bytes its response delivered so far.
    delivered_bytes: u64,
}

impl Gateway {
    /// The pulls in flight, oldest first.
    fn active_pulls(&self) -> Vec<ActivePullView> {
        let active = self
            .active
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut pulls: Vec<_> = active.iter().collect();
        pulls.sort_by_key(|(id, pull)| (pull.since, **id));
        pulls
            .into_iter()
            .map(|(_, pull)| ActivePullView {
                hash: alloy::hex::encode(pull.hash),
                namespace: pull.namespace,
                range: pull.range,
                payer: pull.payer,
                since_secs: pull.since.elapsed().as_secs(),
                delivered_bytes: pull.delivered.load(Ordering::Relaxed),
            })
            .collect()
    }
}

/// A pull in flight, counted among the gateway's pulls and listed in
/// [`Gateway::active`] from before the job reaches the worker until the
/// worker's pull ends: the job carries the guard, and the worker drops it.
/// A response the client stops reading thus leaves the count when its pull
/// gives up, though its connection may stay open.
struct PullGuard {
    gateway: Arc<Gateway>,
    /// The pull's entry in [`Gateway::active`].
    id: u64,
    /// Content bytes its response delivered so far, shared with that entry.
    delivered: Arc<AtomicU64>,
}

impl PullGuard {
    /// A guard for a pull `gateway` is about to start, paid by `paying`.
    fn new(
        gateway: Arc<Gateway>,
        paying: &Credential,
        hash: [u8; 32],
        namespace: Option<u64>,
        range: Option<(u64, u64)>,
    ) -> Self {
        gateway.metrics.pull_started();
        let id = gateway.next_pull.fetch_add(1, Ordering::Relaxed);
        let delivered = Arc::new(AtomicU64::new(0));
        gateway
            .active
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(
                id,
                ActivePull {
                    hash,
                    namespace,
                    range,
                    payer: PayerLabel::of(paying),
                    since: Instant::now(),
                    delivered: Arc::clone(&delivered),
                },
            );
        Self {
            gateway,
            id,
            delivered,
        }
    }
}

impl Drop for PullGuard {
    fn drop(&mut self) {
        self.gateway.metrics.pull_ended();
        self.gateway
            .active
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&self.id);
    }
}

/// The pull's first verified bytes, or the error it ended with before any.
///
/// The pull closes the pipe before it reports its result, so an end of
/// stream with no bytes waits for that result: a failed pull is an error
/// here, and a successful one is an empty body.
async fn first_chunk(
    reader: &mut DuplexStream,
    done_rx: oneshot::Receiver<anyhow::Result<Ended>>,
) -> Result<(Bytes, oneshot::Receiver<anyhow::Result<Ended>>), PullError> {
    let mut first = vec![0u8; CHUNK_BYTES];
    let n = reader
        .read(&mut first)
        .await
        .map_err(|e| PullError::Other(e.into()))?;
    if n > 0 {
        first.truncate(n);
        return Ok((Bytes::from(first), done_rx));
    }
    let ended = finished(done_rx).await?;
    // The body's end-of-stream check then finds the pull already done.
    let (spent_tx, spent_rx) = oneshot::channel();
    let _ = spent_tx.send(Ok(ended));
    Ok((Bytes::new(), spent_rx))
}

/// The pull's own result once its bytes are drained.
async fn finished(done: oneshot::Receiver<anyhow::Result<Ended>>) -> Result<Ended, PullError> {
    match done.await {
        Ok(Ok(ended)) => Ok(ended),
        Ok(Err(e)) => Err(classify(e)),
        // The pull thread ended without a result: it panicked, so the bytes
        // it wrote may be short.
        Err(_) => Err(PullError::Other(anyhow::anyhow!(
            "the pull ended without a result"
        ))),
    }
}

/// A pull error is a funding stop when [`decdn_client::FundingNeeded`] is
/// attached anywhere on it, as context or as the error itself, and a missing
/// blob when [`decdn_client::NoSourceHasBlob`] is.
fn classify(e: anyhow::Error) -> PullError {
    if e.downcast_ref::<decdn_client::FundingNeeded>().is_some() {
        PullError::Funding(e)
    } else if e.downcast_ref::<decdn_client::NoSourceHasBlob>().is_some() {
        PullError::Missing(e)
    } else {
        PullError::Other(e)
    }
}

/// Mark a manifest pull that the manifest cap ended as
/// [`NotManifest::OverCap`]: the gateway reads no larger blob as a manifest.
/// Only [`PullError::Other`] carrying [`decdn_client::BlobTooLarge`] is one;
/// a funding stop that carries it stays a funding stop.
fn over_manifest_cap(stop: ManifestStop) -> ManifestStop {
    match stop {
        ManifestStop::Pull(PullError::Other(e))
            if e.downcast_ref::<decdn_client::BlobTooLarge>().is_some() =>
        {
            ManifestStop::Not(NotManifest::OverCap(clip(format!("{e:#}"))))
        }
        stop => stop,
    }
}

/// Entry `path` of bundle `hash` as a relative URL path, each segment
/// percent-encoded as in its `decdn:` URI.
fn entry_link(hash: [u8; 32], path: &str) -> String {
    let uri = DecdnUri::new(hash, UriTarget::BundleEntry(path.to_owned()), None).to_string();
    uri.get(ENTRY_PATH_OFFSET..).unwrap_or_default().to_owned()
}

/// What a request's path names, where a redirect to a site keeps its form.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Named {
    /// A directory (`<dir>/`), which the gateway reads as its `index.html`.
    Directory,
    /// What the path spells out.
    AsIs,
}

/// A site's `/_decdn/<rest>` as the rest of a `decdn:` URI, and what it
/// names: a directory in a bundle (`<hash>/<dir>/`) names its `index.html`,
/// as a site's own directory paths do. The bundle root (`<hash>/`) and the
/// query stay as they are.
fn directory_index(rest: &str) -> (String, Named) {
    let (path, query) = match rest.split_once('?') {
        Some((path, query)) => (path, Some(query)),
        None => (rest, None),
    };
    let directory = path
        .split_once('/')
        .is_some_and(|(_, entry)| !entry.is_empty() && entry.ends_with('/'));
    let index = if directory { "index.html" } else { "" };
    let rest = match query {
        Some(query) => format!("{path}{index}?{query}"),
        None => format!("{path}{index}"),
    };
    let named = if directory {
        Named::Directory
    } else {
        Named::AsIs
    };
    (rest, named)
}

/// A redirect from entry `path` of bundle `hash` to the directory it names,
/// with the request's `query` kept. The location is relative to the request,
/// so it holds on a site's own path and under `/_decdn/` alike.
fn to_directory(hash: [u8; 32], path: &str, query: Option<&str>) -> Response<Body> {
    let link = entry_link(hash, path);
    let last = link.rsplit('/').next().unwrap_or(&link);
    redirect(&match query {
        Some(query) => format!("{last}/?{query}"),
        None => format!("{last}/"),
    })
}

/// Where an entry's path starts in its `decdn:` URI: past `decdn:<hash>/`.
const ENTRY_PATH_OFFSET: usize = decdn_client::uri::SCHEME.len() + 65;

/// The hint to fetch blob `hash` raw, at its gateway path.
fn raw_blob_hint(hash: [u8; 32], namespace: Option<u64>) -> String {
    let uri = DecdnUri::new(hash, UriTarget::Blob, namespace).to_string();
    let path = uri.strip_prefix(decdn_client::uri::SCHEME).unwrap_or(&uri);
    format!("fetch `/{path}` for the raw blob")
}

fn pull_error_text(e: &PullError) -> String {
    match e {
        PullError::Funding(e)
        | PullError::NotManifest(e)
        | PullError::Missing(e)
        | PullError::Other(e) => sanitize_err_chain(e),
        PullError::Busy => BUSY.trim_end().to_owned(),
        PullError::Withheld(why) => format!("a capability's size limits refuse it: {why:?}"),
    }
}

/// The answer for `uri` when the `max_blob_mb` of every capability that
/// could pay refuses the object.
fn too_large(uri: &DecdnUri) -> Response<Body> {
    text(
        StatusCode::PAYLOAD_TOO_LARGE,
        &format!("{uri} is larger than any capability of this gateway pays for\n"),
    )
}

/// The response headers a page on another origin may read from a public
/// gateway: the body's length and type, the hash (`ETag`), the window
/// (`Content-Range`, `Accept-Ranges`), on a 429 or 503 when to retry
/// (`Retry-After`), and on a 503 where to fetch instead (`Link`).
/// `Content-Encoding` tells the
/// page that a proxy in front encoded the body, so `Content-Length` counts the
/// encoded bytes rather than the decoded body.
const PUBLIC_EXPOSED: header::HeaderValue = header::HeaderValue::from_static(
    "Content-Length, Content-Encoding, Content-Range, Accept-Ranges, Content-Type, \
     Content-Disposition, ETag, Retry-After, Link",
);

/// The gateway API's paths. They answer on the bare host only, with or
/// without `--namespace`.
const API_PATHS: [&str; 5] = [
    "/_delegate",
    "/_capability",
    "/_pointer",
    "/_status",
    "/_host",
];

/// The origins that may read a public gateway's answers: all of them.
const ANY_ORIGIN: header::HeaderValue = header::HeaderValue::from_static("*");

/// The preflight answer of a public gateway for `path`, `bare` when on its
/// own host rather than a site or namespace host. The gateway asks for no
/// credentials and holds no token, so any origin may read its content, with a
/// `Range`, and call the API on the bare host: `PUT /_pointer` and
/// `PUT /_capability` with a JSON body, `GET /_delegate`, `GET /_capability`
/// and `GET /_status`. The API paths answer 404 on every other host. It sets
/// no `Access-Control-Allow-Origin`: [`readable_anywhere`] does, in
/// [`Gateway::handle`].
fn public_preflight(path: &str, bare: bool) -> Response<Body> {
    let (methods, headers) = match path {
        api if !bare && API_PATHS.contains(&api) => {
            return text(
                StatusCode::NOT_FOUND,
                "the gateway API answers on the gateway origin only\n",
            );
        }
        "/_delegate" | "/_status" => ("GET", "content-type"),
        "/_capability" => ("GET, PUT", "content-type"),
        "/_pointer" => ("PUT", "content-type"),
        _ => ("GET, HEAD", "range"),
    };
    let mut response = text(StatusCode::NO_CONTENT, "");
    let fields = response.headers_mut();
    fields.insert(
        header::ACCESS_CONTROL_ALLOW_METHODS,
        header::HeaderValue::from_static(methods),
    );
    fields.insert(
        header::ACCESS_CONTROL_ALLOW_HEADERS,
        header::HeaderValue::from_static(headers),
    );
    fields.insert(
        header::ACCESS_CONTROL_MAX_AGE,
        header::HeaderValue::from_static("600"),
    );
    response
}

/// `response` of a public gateway, readable by every origin.
fn readable_anywhere(mut response: Response<Body>) -> Response<Body> {
    let headers = response.headers_mut();
    headers.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, ANY_ORIGIN);
    headers.insert(header::ACCESS_CONTROL_EXPOSE_HEADERS, PUBLIC_EXPOSED);
    response
}

/// The types with no `+xml` suffix that a browser runs or renders as a
/// document. [`is_active_type`] checks them along with every `+xml` type.
const ACTIVE_TYPES: &[&str] = &[
    "application/xml",
    "application/javascript",
    "application/ecmascript",
];

/// Whether a browser runs or renders `essence` as a document: a type in
/// [`ACTIVE_TYPES`], or any `+xml` type. A browser renders every XML type as
/// an XML document, which can embed and run an XHTML-namespaced `<script>`.
/// The gateway serves an active type as plain text, so fetched content never
/// runs on the gateway's origin.
fn is_active_type(essence: &str) -> bool {
    ACTIVE_TYPES.contains(&essence) || essence.ends_with("+xml")
}

/// The `Content-Type` for an entry, guessed from its file name. Every `text/*`
/// type and every active type ([`is_active_type`]) is served as plain text; a
/// name with no known extension is served as bytes.
fn content_type(name: &str) -> String {
    let guess = mime_guess::from_path(name).first_or_octet_stream();
    if guess.type_() == mime_guess::mime::TEXT || is_active_type(guess.essence_str()) {
        "text/plain; charset=utf-8".to_owned()
    } else {
        guess.essence_str().to_owned()
    }
}

/// An entry its manifest declares empty, or the empty root: its headers and
/// an empty body, with no pull. There is nothing to deliver, and a declared
/// size of zero must not become an uncapped pull of whatever the hash really
/// names.
fn empty_entry(path: &str, hash: [u8; 32], present: Present) -> Response<Body> {
    let name = path.rsplit('/').next().unwrap_or(path);
    let content_type = match present {
        Present::Bare | Present::Download => content_type(name),
        Present::Site => site::content_type(name),
    };
    head_response(&content_type, Some(0), hash, present)
}

/// What a response delivers of a blob: its size, when the manifest declares
/// it or a pull verified it, the byte window a `Range`
/// asked for within it, and whether the response has a fixed length at all
/// (a rewritten page does not).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Extent {
    /// The blob's size, as the manifest declares it or a pull verified it.
    size: Option<u64>,
    /// The `(offset, len)` window served, or the whole blob.
    window: Option<(u64, u64)>,
    /// Whether the response's length is the window's or the size: a rewrite
    /// changes the length, so a rewritten response has none, and takes no
    /// range.
    fixed: bool,
}

impl Extent {
    /// The extent of a blob of `size` for a request with the `Range` header
    /// `range`, `rewritten` as it streams. A range on a sized blob that is
    /// not rewritten is honoured; one past the end is refused with the size;
    /// any other is ignored.
    ///
    /// # Errors
    ///
    /// The blob's size, when the range is unsatisfiable.
    fn of(size: Option<u64>, range: Option<&str>, rewritten: bool) -> Result<Self, u64> {
        let Some(declared) = size.filter(|_| !rewritten) else {
            return Ok(Self {
                size,
                window: None,
                fixed: false,
            });
        };
        let window = match range {
            Some(range) => byte_window(range, declared).map_err(|()| declared)?,
            None => None,
        };
        Ok(Self {
            size,
            window,
            fixed: true,
        })
    }

    /// The length the response declares, when it has one.
    fn length(&self) -> Option<u64> {
        if !self.fixed {
            return None;
        }
        self.window.map_or(self.size, |(_, len)| Some(len))
    }

    /// The bytes the pull pays for, as far as anything knows: the window
    /// widened to whole chunk groups (ADR 038), clipped to the entry; the
    /// declared size for the whole. What `--max-blob-mb` caps.
    fn billable(&self) -> Option<u64> {
        let size = self.size?;
        let Some((offset, len)) = self.window else {
            return Some(size);
        };
        let group = decdn_bao_range::CHUNK_GROUP_BYTES;
        let start = offset - offset % group;
        let end = offset
            .saturating_add(len)
            .div_ceil(group)
            .saturating_mul(group)
            .min(size);
        Some(end.saturating_sub(start))
    }
}

/// Whether a response for entry `path` presented as `present` is rewritten
/// as it streams, so its length is not the entry's.
fn rewrites(present: Present, path: &str) -> bool {
    if present != Present::Site {
        return false;
    }
    let name = path.rsplit('/').next().unwrap_or(path);
    let content_type = site::content_type(name);
    let essence = content_type.split(';').next().unwrap_or_default();
    Rewrite::for_type(essence).is_some()
}

/// The request's `Range` header, when it has one the gateway can read.
fn range_header(headers: &HeaderMap) -> Option<&str> {
    headers.get(header::RANGE).and_then(|v| v.to_str().ok())
}

/// The byte window `(offset, len)` of a `size`-byte entry that the `Range`
/// header `range` asks for: `bytes=a-b`, `bytes=a-` or `bytes=-n`, with the
/// end clipped to the entry. `Ok(None)` is a range the gateway ignores, as
/// HTTP allows: several ranges, another unit, a malformed or inverted one.
///
/// # Errors
///
/// A range that starts at or past the end, or a suffix of nothing: the
/// request is not satisfiable.
fn byte_window(range: &str, size: u64) -> Result<Option<(u64, u64)>, ()> {
    let Some(spec) = range.trim().strip_prefix("bytes") else {
        return Ok(None);
    };
    let Some(spec) = spec.trim_start().strip_prefix('=') else {
        return Ok(None);
    };
    if spec.contains(',') {
        return Ok(None);
    }
    let Some((start, end)) = spec.split_once('-') else {
        return Ok(None);
    };
    let (start, end) = (start.trim(), end.trim());
    let number = |s: &str| s.parse::<u64>().ok();
    if start.is_empty() {
        let Some(suffix) = number(end) else {
            return Ok(None);
        };
        if suffix == 0 || size == 0 {
            return Err(());
        }
        let len = suffix.min(size);
        return Ok(Some((size - len, len)));
    }
    let Some(first) = number(start) else {
        return Ok(None);
    };
    if first >= size {
        return Err(());
    }
    let last = if end.is_empty() {
        size - 1
    } else {
        let Some(last) = number(end) else {
            return Ok(None);
        };
        if last < first {
            return Ok(None);
        }
        last.min(size - 1)
    };
    Ok(Some((first, last - first + 1)))
}

/// The answer to a range no `size`-byte entry can satisfy.
fn not_satisfiable(size: u64) -> Response<Body> {
    let mut response = text(StatusCode::RANGE_NOT_SATISFIABLE, "");
    if let Ok(value) = header::HeaderValue::from_str(&format!("bytes */{size}")) {
        response.headers_mut().insert(header::CONTENT_RANGE, value);
    }
    response.headers_mut().insert(
        header::ACCEPT_RANGES,
        header::HeaderValue::from_static("bytes"),
    );
    response
}

/// What a request asks of the content it names.
#[derive(Clone, Copy)]
enum Ask<'a> {
    /// A `GET`.
    Get {
        /// Its `Range` header.
        range: Option<&'a str>,
        /// Its query, which a directory's redirect keeps.
        query: Option<&'a str>,
    },
    /// A `HEAD` of a blob: its headers alone.
    Head,
}

/// The type a raw blob named `name` is served as, where `present` shows it.
fn blob_type(present: Present, name: &str) -> String {
    match present {
        Present::Bare | Present::Download => content_type(name),
        Present::Site => site::content_type(name),
    }
}

/// A `HEAD` answer: the type, the length when known (and with it that ranges
/// are taken), and the blob's hash as the entity tag, with no body. A bare
/// response carries the `sandbox` policy its `GET` does ([`Present::Bare`]).
fn head_response(
    content_type: &str,
    size: Option<u64>,
    hash: [u8; 32],
    present: Present,
) -> Response<Body> {
    let mut response = Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, content_type)
        .header(header::ETAG, format!("\"{}\"", alloy::hex::encode(hash)))
        .header(header::X_CONTENT_TYPE_OPTIONS, "nosniff");
    if present == Present::Bare {
        response = response.header(header::CONTENT_SECURITY_POLICY, "sandbox");
    }
    if let Some(size) = size {
        response = response
            .header(header::CONTENT_LENGTH, size)
            .header(header::ACCEPT_RANGES, "bytes");
    }
    response
        .body(full(String::new()))
        .unwrap_or_else(|_| text(StatusCode::INTERNAL_SERVER_ERROR, "bad head response\n"))
}

/// The `HEAD` answer for `entry` on a site: the type its name gives, its hash
/// as the entity tag, and its declared size as the length, unless the gateway
/// rewrites the type as it streams.
fn site_head(entry: &decdn_client::bundle::ManifestEntry) -> Response<Body> {
    let path = entry.path.as_str();
    let name = path.rsplit('/').next().unwrap_or(path);
    let content_type = site::content_type(name);
    let essence = content_type.split(';').next().unwrap_or_default();
    let length = entry.size.filter(|_| Rewrite::for_type(essence).is_none());
    head_response(&content_type, length, entry.hash, Present::Site)
}

/// The plain 404 for an entry `path` that a bundle lacks.
fn no_entry(path: &str) -> Response<Body> {
    text(
        StatusCode::NOT_FOUND,
        &format!("the bundle has no entry {path:?}\n"),
    )
}

/// `response`, the answer that serves a site's root `404.html`, as the answer
/// to a path that names nothing: the page's headers and body with status 404.
/// An answer that does not serve the page (a refusal by size, a notice list)
/// keeps its own status.
fn not_found_page(mut response: Response<Body>) -> Response<Body> {
    if response.status() == StatusCode::OK {
        *response.status_mut() = StatusCode::NOT_FOUND;
    }
    response
}

/// The answer to a request for `uri` whose pull ended with `e`: a blob that
/// is no manifest, or that no node holds, is not found, a capability that
/// cannot pay asks the client to pay elsewhere, and anything else failed
/// upstream. A `public` gateway keeps the upstream detail (node ids,
/// addresses, chain errors) in its log and answers a bare 502; a loopback
/// gateway shows its own user the detail. Neither names an RPC URL, which can
/// hold an API key.
fn pull_failed(e: PullError, uri: &DecdnUri, public: bool) -> Response<Body> {
    match e {
        PullError::NotManifest(e) => {
            let error = format!("{e:#}");
            tracing::info!(%error, %uri, "a bundle URI names no manifest");
            text(StatusCode::NOT_FOUND, &format!("{error}\n"))
        }
        PullError::Missing(e) => missing(&e, uri),
        PullError::Funding(e) => {
            tracing::warn!(error = %sanitize_err_chain(&e), "the gateway's capability cannot pay");
            cannot_pay(uri)
        }
        PullError::Busy => busy(),
        PullError::Withheld(Withheld::TooLarge) => too_large(uri),
        PullError::Withheld(Withheld::Uncleared) => text(
            StatusCode::FORBIDDEN,
            "the object is past what the gateway pays for with no clearance\n",
        ),
        PullError::Other(e) if public => {
            tracing::warn!(error = %sanitize_err_chain(&e), %uri, "an upstream pull failed");
            text(StatusCode::BAD_GATEWAY, "the upstream pull failed\n")
        }
        PullError::Other(e) => text(
            StatusCode::BAD_GATEWAY,
            &format!("{}\n", sanitize_err_chain(&e)),
        ),
    }
}

/// The answer to a pointer whose `seq` is not above `current`, the one held:
/// the client signs a fresh one above it.
fn stale_pointer(current: u64) -> Response<Body> {
    json(
        StatusCode::CONFLICT,
        &serde_json::json!({
            "error": "the gateway holds a pointer at or above this seq",
            "seq": current,
        }),
    )
}

/// The body of a 404 for a blob no node holds ([`PullError::Missing`]).
const MISSING: &str = "no node holds this blob\n";

/// The 451 for `hash`, which a regional notice list the gateway follows
/// names ([`blacklist`]).
fn listed(hash: [u8; 32]) -> Response<Body> {
    tracing::info!(
        hash = alloy::hex::encode(hash),
        "refused a blob a regional notice list names"
    );
    text(
        StatusCode::UNAVAILABLE_FOR_LEGAL_REASONS,
        "a regional notice list names this blob\n",
    )
}

/// The challenge routes on `host` ([`challenge`]): `GET /_challenge` issues
/// a challenge, `POST /_challenge` takes a solution and sets the clearance,
/// and `GET /_challenge/altcha.js` is the widget.
async fn challenge_route<B>(gate: &challenge::Gate, req: Request<B>, host: &str) -> Response<Body>
where
    B: HttpBody<Data = Bytes>,
    B::Error: std::error::Error + Send + Sync + 'static,
{
    match (req.method(), req.uri().path()) {
        (&Method::GET, challenge::PATH) => match gate.issue(now_secs()) {
            Ok(issued) => {
                let mut response = json(StatusCode::OK, &issued);
                response.headers_mut().insert(
                    header::CACHE_CONTROL,
                    header::HeaderValue::from_static("no-store"),
                );
                response
            }
            Err(e) => {
                tracing::warn!(error = %e, "could not make a challenge");
                text(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "could not make a challenge\n",
                )
            }
        },
        (&Method::POST, challenge::PATH) => {
            let body = match Limited::new(req.into_body(), MAX_BODY_BYTES)
                .collect()
                .await
            {
                Ok(body) => body.to_bytes(),
                Err(_) => return text(StatusCode::PAYLOAD_TOO_LARGE, "body too large\n"),
            };
            match gate.redeem(host, &body, now_secs()) {
                Ok(cookie) => challenge::cleared(&cookie),
                Err(refusal) => challenge::refusal(refusal),
            }
        }
        (&Method::GET, challenge::WIDGET_PATH) => challenge::widget(),
        _ => text(StatusCode::NOT_FOUND, "not a challenge route\n"),
    }
}

/// The 404 for `uri`, whose pull found no node to hold it (`e`).
fn missing(e: &anyhow::Error, uri: &DecdnUri) -> Response<Body> {
    tracing::info!(error = %sanitize_err_chain(e), %uri, "no node holds the blob");
    text(StatusCode::NOT_FOUND, MISSING)
}

/// The body of [`busy`].
const BUSY: &str = "the gateway is busy; retry the request\n";

/// The `429` for [`PullError::Busy`]: a retry after [`BUSY_RETRY_SECS`] finds
/// room as pulls end.
fn busy() -> Response<Body> {
    let mut response = text(StatusCode::TOO_MANY_REQUESTS, BUSY);
    response.headers_mut().insert(
        header::RETRY_AFTER,
        header::HeaderValue::from(BUSY_RETRY_SECS),
    );
    response
}

/// The seconds a client waits before it retries a request the gateway
/// cannot pay for: time for an operator to register a capability.
const CANNOT_PAY_RETRY_SECS: u64 = 60;

/// The `503` when the gateway cannot pay for `uri` right now: the client did
/// nothing wrong, so it retries after [`CANNOT_PAY_RETRY_SECS`], or fetches
/// the canonical URI with a paying client of its own; the `Link` header and
/// the JSON body carry it.
fn cannot_pay(uri: &DecdnUri) -> Response<Body> {
    let retry_after_secs = CANNOT_PAY_RETRY_SECS;
    let mut response = json(
        StatusCode::SERVICE_UNAVAILABLE,
        &serde_json::json!({
            "error": "the gateway cannot pay right now",
            "uri": uri.to_string(),
            "retry_after_secs": retry_after_secs,
        }),
    );
    let headers = response.headers_mut();
    if let Ok(retry) = header::HeaderValue::from_str(&retry_after_secs.to_string()) {
        headers.insert(header::RETRY_AFTER, retry);
    }
    if let Ok(link) = header::HeaderValue::from_str(&format!("<{uri}>; rel=\"alternate\"")) {
        headers.insert(header::LINK, link);
    }
    response
}

/// The 429 for a name that is not a known custom host once the minute's DNS
/// lookups for such names are spent, with `Retry-After: retry`.
fn host_lookups_spent(retry: u64) -> Response<Body> {
    too_many(
        "the gateway's custom host lookups for this minute are spent\n",
        retry,
    )
}

/// The answer to a path with no route held under its maximum age when the
/// host's budget for the read is spent: 429, retry once the minute turns.
fn route_reads_spent(retry: u64) -> Response<Body> {
    too_many("this host's route reads for this minute are spent\n", retry)
}

/// 429 with `why`, and `Retry-After` of `retry` seconds.
fn too_many(why: &str, retry: u64) -> Response<Body> {
    let mut response = text(StatusCode::TOO_MANY_REQUESTS, why);
    if let Ok(retry) = header::HeaderValue::from_str(&retry.to_string()) {
        response.headers_mut().insert(header::RETRY_AFTER, retry);
    }
    response
}

/// The answer to `HEAD`, which would cost a paid pull and then drop its bytes.
fn head_refused() -> Response<Body> {
    let mut response = text(StatusCode::METHOD_NOT_ALLOWED, "");
    response
        .headers_mut()
        .insert(header::ALLOW, header::HeaderValue::from_static("GET"));
    response
}

fn redirect(location: &str) -> Response<Body> {
    let mut response = text(StatusCode::FOUND, "");
    if let Ok(location) = header::HeaderValue::from_str(location) {
        response.headers_mut().insert(header::LOCATION, location);
    }
    response
}

/// The `Cache-Control` of an answer that a hash in its URL fixes.
const IMMUTABLE: header::HeaderValue =
    header::HeaderValue::from_static("public, max-age=31536000, immutable");

/// `response` with the `Cache-Control` `value` when it delivers content (200
/// or 206); any other answer as it is. A header the answer already has stays.
fn with_cache_control(mut response: Response<Body>, value: header::HeaderValue) -> Response<Body> {
    if matches!(
        response.status(),
        StatusCode::OK | StatusCode::PARTIAL_CONTENT
    ) {
        response
            .headers_mut()
            .entry(header::CACHE_CONTROL)
            .or_insert(value);
    }
    response
}

/// Whether `response`, content of a site, is a file's own bytes. HTML and CSS
/// pass through a [`Rewrite`], and a bundle's listing is HTML: the gateway's
/// code decides part of that output, and a hash does not fix it.
fn served_as_is(response: &Response<Body>) -> bool {
    let essence = response
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .unwrap_or_default();
    Rewrite::for_type(essence).is_none()
}

/// `response` to a URL whose hash names `target`, with the `Cache-Control`
/// of that URL form. A raw blob's content is [`IMMUTABLE`]. A URL that names
/// a bundle or an entry by a hash path answers a page's own request with the
/// bytes and a navigation with a redirect to the bundle's site. A browser or
/// a proxy that kept the bytes would answer the navigation with them, on the
/// origin of the page that loaded them, so no answer of that form may be
/// kept: an error neither, since a bundle's own 404 page is one.
fn cached_as(target: &UriTarget, mut response: Response<Body>) -> Response<Body> {
    if matches!(target, UriTarget::Blob) {
        return with_cache_control(response, IMMUTABLE);
    }
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static("no-store"),
    );
    response
}

fn html(status: StatusCode, body: &str) -> Response<Body> {
    let page = format!(
        "<!doctype html><html><head><meta charset=\"utf-8\"><meta name=\"viewport\" \
         content=\"width=device-width\"><title>decdn gateway</title><style>body{{font-family:\
         system-ui,sans-serif;max-width:48rem;margin:3rem auto;padding:0 1rem}}td{{padding:\
         .2rem 1rem .2rem 0}}</style></head><body>{body}</body></html>"
    );
    typed(status, page, "text/html; charset=utf-8")
}

/// Writes `s` into `out` HTML-escaped: `&`, `<`, `>`, `"` and `'` become
/// entities, every other character passes through.
fn write_escaped(out: &mut impl std::fmt::Write, s: &str) -> std::fmt::Result {
    for c in s.chars() {
        match c {
            '&' => out.write_str("&amp;")?,
            '<' => out.write_str("&lt;")?,
            '>' => out.write_str("&gt;")?,
            '"' => out.write_str("&quot;")?,
            '\'' => out.write_str("&#39;")?,
            other => out.write_char(other)?,
        }
    }
    Ok(())
}

/// Writes the link to bundle entry `path` into `out`: on a site, `./` and
/// the path relative to the bundle root (as [`entry_link`] gives it);
/// otherwise the entry's `decdn:` URI. The URI streams out of its `Display`
/// as it encodes, so a sink that stops early stops the encoding too, and no
/// encoded copy of the path is held whole.
fn write_link(
    out: &mut impl std::fmt::Write,
    manifest_hash: [u8; 32],
    path: &str,
    namespace: Option<u64>,
    present: Present,
) -> std::fmt::Result {
    if present == Present::Site {
        out.write_str("./")?;
        let uri = DecdnUri::new(manifest_hash, UriTarget::BundleEntry(path.to_owned()), None);
        let mut rest = Skipping {
            out,
            skip: ENTRY_PATH_OFFSET,
        };
        write!(rest, "{uri}")
    } else {
        let uri = DecdnUri::new(
            manifest_hash,
            UriTarget::BundleEntry(path.to_owned()),
            namespace,
        );
        write!(out, "{uri}")
    }
}

/// A [`std::fmt::Write`] adapter that HTML-escapes ([`write_escaped`]) all
/// it is given into the sink it wraps.
struct Escaping<'a, W>(&'a mut W);

impl<W: std::fmt::Write> std::fmt::Write for Escaping<'_, W> {
    fn write_str(&mut self, s: &str) -> std::fmt::Result {
        write_escaped(self.0, s)
    }
}

/// A [`std::fmt::Write`] adapter that drops the first `skip` bytes it is
/// given and passes the rest to `out`. A skip that ends inside a character
/// fails the write.
struct Skipping<'a, W> {
    /// The sink the bytes past the skip go to.
    out: &'a mut W,
    /// Bytes still to drop.
    skip: usize,
}

impl<W: std::fmt::Write> std::fmt::Write for Skipping<'_, W> {
    fn write_str(&mut self, s: &str) -> std::fmt::Result {
        if let Some(left) = self.skip.checked_sub(s.len()) {
            self.skip = left;
            return Ok(());
        }
        let rest = s.get(self.skip..).ok_or(std::fmt::Error)?;
        self.skip = 0;
        self.out.write_str(rest)
    }
}

/// Writes the HTML listing of a bundle's entries into `out` — the bundle URI,
/// then one row per entry linking to its URL — which [`Gateway::index`]
/// answers when it does not serve the bundle's `index.html`. The listing
/// asks crawlers not to follow its links: each one leads to a paid pull.
fn write_listing(
    out: &mut impl std::fmt::Write,
    manifest: &BundleManifest,
    manifest_hash: [u8; 32],
    namespace: Option<u64>,
    present: Present,
    uri: &DecdnUri,
) -> std::fmt::Result {
    out.write_str("<h1>Bundle</h1><p><code>")?;
    write!(Escaping(&mut *out), "{uri}")?;
    out.write_str("</code></p><table>")?;
    for entry in &manifest.entries {
        out.write_str("<tr><td><a rel=\"nofollow\" href=\"")?;
        write_link(
            &mut Escaping(&mut *out),
            manifest_hash,
            &entry.path,
            namespace,
            present,
        )?;
        out.write_str("\">")?;
        write_escaped(out, &entry.path)?;
        out.write_str("</a></td><td>")?;
        if let Some(size) = entry.size {
            out.write_str(&indicatif::HumanBytes(size).to_string())?;
        }
        out.write_str("</td></tr>")?;
    }
    out.write_str("</table>")
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic
)]
mod tests;
