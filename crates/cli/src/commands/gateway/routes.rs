//! Routes: the path → hash map of a routed custom host, read from the routes
//! root that the host's DNS record names ([`super::custom_host`]).
//!
//! The object at `<routes>/<path>` holds the 32-byte BLAKE3 hash of the file
//! at `path`. A read is one `GET` by key: 200 with 32 bytes, or 404 or 403
//! when the path has no route. The domain's owner controls the routes root,
//! and the capabilities scoped to the host pay for the hashes its routes
//! name.
//!
//! The route object's own `Cache-Control` is the publisher's setting for the
//! file. It is held with the route and returned with the file, unchanged.
//!
//! The gateway keeps each answer by host and path, so a routes root that moves
//! to another URL keeps its held routes. A route is read again after the
//! shared-cache lifetime its `Cache-Control` states, held between
//! [`MIN_RECHECK_SECS`] and [`RECHECK_SECS`], and after [`RECHECK_SECS`] when
//! it states none. So a long lifetime for browsers delays no removal. A
//! missing path is read again when it is [`MISSING_SECS`] old. A read that
//! fails keeps a held route and retries after [`RETRY_SECS`]. At most
//! [`MAX_ROUTES`] routes and [`MAX_MISSING`] missing paths are kept, each
//! dropped oldest first, so made-up paths never push a route out.
//!
//! The object at `<routes>/.decdn/purge` ([`Purge`]) lets the publisher make
//! every held route of the host due at once. While the host gets requests, the
//! gateway reads it every [`PURGE_SECS`], in the background, so no request
//! waits for it. The first answer, and each one that differs from the last, is
//! a purge. It starts a new epoch of the host, and a route read under a lower
//! epoch is due. The last answer is kept by host, so a routes root that moves
//! without its purge object is purged. A purge drops nothing, so the budgets
//! and the maximum age below hold for a purged route too. At most
//! [`MAX_WATCHED`] hosts are watched.
//!
//! Each host has two budgets a minute: [`READS_PER_HOST_PER_MINUTE`] reads
//! of paths with no held route, and [`RECHECKS_PER_HOST_PER_MINUTE`]
//! rechecks of held routes. So a flood of made-up paths on one host sends
//! its routes root a bounded load, and delays neither the host's rechecks
//! nor another host's reads.
//!
//! A held route whose recheck is past the budget or fails is served until it
//! is [`MAX_AGE_SECS`] old, counted from the last answer of the routes root.
//! Then the lookup answers [`Found::Busy`] or [`Found::Fault`] until a read
//! succeeds. So a change or a removal takes effect at the recheck, and
//! within [`MAX_AGE_SECS`] at the latest.
//!
//! The reads resolve the routes root's host themselves and connect only to
//! a global address: never a loopback, private, link-local or other
//! special-purpose one.

use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::future::Future;
use std::hash::Hash;
use std::net::{IpAddr, SocketAddr};
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use decdn_bao_range::SourcePath;
use decdn_client::uri::{DecdnUri, UriTarget};
use hyper::header::{CACHE_CONTROL, HeaderValue};
use tokio::task::AbortHandle;

use crate::commands::cache_control;

/// The most seconds a route is served before a request reads it again, and
/// the seconds for a route whose `Cache-Control` states no lifetime.
pub(super) const RECHECK_SECS: u64 = 300;
/// The shortest recheck time a route's `Cache-Control` can set. A purge makes
/// the route due sooner.
const MIN_RECHECK_SECS: u64 = 30;
/// The seconds a path with no route answers 404 before it is read again.
pub(super) const MISSING_SECS: u64 = 60;
/// The seconds a held route is served after a failed read, before the next
/// read, unless a purge comes first.
pub(super) const RETRY_SECS: u64 = 60;
/// The most routes kept.
const MAX_ROUTES: usize = 100_000;
/// The most missing paths kept.
pub(super) const MAX_MISSING: usize = 4096;
/// The seconds a held route is served for after the routes root last answered
/// for its path.
const MAX_AGE_SECS: u64 = 3600;
/// The reads of paths with no held route that one minute allows a host. A
/// restart drops every held route, so a busy host's paths all spend it then.
const READS_PER_HOST_PER_MINUTE: u32 = 6000;
/// The rechecks of held routes that one minute allows a host.
const RECHECKS_PER_HOST_PER_MINUTE: u32 = 6000;
/// How long one read may take.
const READ_TIMEOUT: Duration = Duration::from_secs(3);
/// The length of a route object: one BLAKE3 hash.
pub(super) const ROUTE_BYTES: usize = 32;
/// The purge object's key in the routes root.
const PURGE_KEY: &str = ".decdn/purge";
/// The seconds between two reads of a host's purge object.
const PURGE_SECS: u64 = 30;
/// The longest purge object: a longer one is a read fault.
const MAX_PURGE_BYTES: usize = 256;
/// The most hosts whose purge object is watched. The lookup budget of
/// [`super::custom_host`] keeps the hosts in use far below this.
const MAX_WATCHED: usize = 4096;

/// What a route object says.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Route {
    /// The hash of the file at the route's path: the object's body.
    pub(super) hash: [u8; 32],
    /// The object's `Cache-Control`, when it has one the gateway holds
    /// ([`cache_control::accept`]).
    pub(super) cache_control: Option<HeaderValue>,
}

impl Route {
    /// The seconds the route is served before a request reads it again.
    fn recheck_secs(&self) -> u64 {
        self.cache_control
            .as_ref()
            .and_then(cache_control::shared_max_age)
            .map_or(RECHECK_SECS, |secs| {
                secs.clamp(MIN_RECHECK_SECS, RECHECK_SECS)
            })
    }
}

/// What one read of a route object found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Read {
    /// 200 with a 32-byte hash.
    Route(Route),
    /// 404 or 403: the path has no route. S3 answers 403 for a missing
    /// object when the reader may not list the bucket.
    Missing,
    /// Any other answer, a body of another length, or no answer.
    Fault,
}

/// A read in flight.
pub(super) type ReadFuture = Pin<Box<dyn Future<Output = Read> + Send>>;

/// What the purge object of a routes root says.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Purge {
    /// 200: the object's body, at most [`MAX_PURGE_BYTES`] long.
    Value(Vec<u8>),
    /// 404 or 403: the routes root has no purge object.
    Absent,
}

/// A read of a purge object in flight: `None` on a read fault, which is any
/// other answer, a longer body, or no answer.
pub(super) type PurgeFuture = Pin<Box<dyn Future<Output = Option<Purge>> + Send>>;

/// Reads the objects of a routes root by URL.
pub(super) trait Fetch: fmt::Debug + Send + Sync {
    /// The route object at `url`.
    fn get(&self, url: String) -> ReadFuture;

    /// The purge object at `url`.
    fn purge(&self, url: String) -> PurgeFuture;
}

/// [`Fetch`] over HTTPS, following no redirect.
#[derive(Debug, Clone)]
pub(super) struct Http(reqwest::Client);

impl Http {
    /// A client that reads the objects of routes roots.
    ///
    /// # Errors
    ///
    /// The HTTP client cannot be built.
    pub(super) fn new() -> anyhow::Result<Self> {
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(READ_TIMEOUT)
            .https_only(true)
            .no_proxy()
            .dns_resolver(GlobalOnly)
            .build()?;
        Ok(Self(client))
    }
}

/// A resolver that answers only with global addresses, so a routes root
/// whose name resolves into the gateway's own network is never reached.
#[derive(Debug, Clone, Copy)]
struct GlobalOnly;

impl reqwest::dns::Resolve for GlobalOnly {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let host = name.as_str().to_owned();
        Box::pin(async move {
            let found: Vec<SocketAddr> = tokio::net::lookup_host((host.as_str(), 0))
                .await?
                .filter(|addr| is_global(addr.ip()))
                .collect();
            if found.is_empty() {
                return Err(format!("{host} resolves to no global address").into());
            }
            let addrs: reqwest::dns::Addrs = Box::new(found.into_iter());
            Ok(addrs)
        })
    }
}

/// Whether `ip` is a global unicast address: not unspecified, loopback,
/// private, shared (100.64/10), link-local, unique-local, multicast,
/// broadcast, documentation or benchmarking space. An IPv4-mapped IPv6
/// address counts as its IPv4 address.
pub(super) fn is_global(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            let [a, b, c, _] = v4.octets();
            !(v4.is_unspecified()
                || v4.is_loopback()
                || v4.is_private()
                || v4.is_link_local()
                || v4.is_multicast()
                || v4.is_broadcast()
                || v4.is_documentation()
                || a == 0
                || (a == 100 && (64..128).contains(&b))
                || (a == 192 && b == 0 && c == 0)
                || (a == 198 && (b == 18 || b == 19))
                || a >= 240)
        }
        IpAddr::V6(v6) => {
            if let Some(v4) = v6.to_ipv4_mapped() {
                return is_global(IpAddr::V4(v4));
            }
            let first = v6.segments().first().copied().unwrap_or(0);
            !(v6.is_unspecified()
                || v6.is_loopback()
                || v6.is_multicast()
                || (first & 0xfe00) == 0xfc00
                || (first & 0xffc0) == 0xfe80
                || first == 0x2001 && v6.segments().get(1) == Some(&0x0db8))
        }
    }
}

impl Fetch for Http {
    fn get(&self, url: String) -> ReadFuture {
        let client = self.0.clone();
        Box::pin(async move {
            let response = match client.get(&url).send().await {
                Ok(response) => response,
                Err(e) => {
                    tracing::debug!(%url, error = %e, "route read failed");
                    return Read::Fault;
                }
            };
            match response.status() {
                reqwest::StatusCode::NOT_FOUND => Read::Missing,
                reqwest::StatusCode::FORBIDDEN => {
                    tracing::debug!(
                        %url,
                        "route read answered 403; reading it as no route. If the route exists, \
                         check the bucket's permissions"
                    );
                    Read::Missing
                }
                reqwest::StatusCode::OK => read_route(response).await,
                status => {
                    tracing::debug!(%url, %status, "route read answered none of 200, 403 and 404");
                    Read::Fault
                }
            }
        })
    }

    fn purge(&self, url: String) -> PurgeFuture {
        let client = self.0.clone();
        Box::pin(async move {
            match client.get(&url).send().await {
                Ok(response) => read_purge(response).await,
                Err(e) => {
                    tracing::debug!(%url, error = %e, "purge read failed");
                    None
                }
            }
        })
    }
}

/// The purge object in `response`, or `None` on a read fault. A 403 is an
/// absent object, as it is an absent route ([`Read::Missing`]).
async fn read_purge(response: reqwest::Response) -> Option<Purge> {
    match response.status() {
        reqwest::StatusCode::NOT_FOUND => Some(Purge::Absent),
        reqwest::StatusCode::FORBIDDEN => {
            tracing::debug!(
                url = %response.url(),
                "purge read answered 403; reading it as no purge object. If the object exists, \
                 check the bucket's permissions"
            );
            Some(Purge::Absent)
        }
        reqwest::StatusCode::OK => read_body(response, MAX_PURGE_BYTES).await.map(Purge::Value),
        status => {
            tracing::debug!(
                url = %response.url(),
                %status,
                "purge read answered none of 200, 403 and 404"
            );
            None
        }
    }
}

/// The body of `response`, or `None` when it is longer than `max` bytes or
/// breaks off. The read ends at the first chunk that passes `max`.
async fn read_body(mut response: reqwest::Response, max: usize) -> Option<Vec<u8>> {
    let mut body = Vec::new();
    loop {
        match response.chunk().await {
            Ok(Some(chunk)) if body.len().saturating_add(chunk.len()) > max => {
                tracing::debug!(url = %response.url(), max, "the object is too long");
                return None;
            }
            Ok(Some(chunk)) => body.extend_from_slice(&chunk),
            Ok(None) => return Some(body),
            Err(e) => {
                tracing::debug!(url = %response.url(), error = %e, "the object's body broke off");
                return None;
            }
        }
    }
}

/// The route in `response`: its 32-byte body and its `Cache-Control`.
/// Several fields are one list, as HTTP joins them.
async fn read_route(response: reqwest::Response) -> Read {
    let fields: Vec<&[u8]> = response
        .headers()
        .get_all(CACHE_CONTROL)
        .iter()
        .map(HeaderValue::as_bytes)
        .collect();
    let cache_control = cache_control::accept(&fields.join(&b", "[..]));
    read_body(response, ROUTE_BYTES)
        .await
        .and_then(|body| <[u8; ROUTE_BYTES]>::try_from(body).ok())
        .map_or(Read::Fault, |hash| {
            Read::Route(Route {
                hash,
                cache_control,
            })
        })
}

/// What a lookup answers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Found {
    /// The route of the path.
    Route(Route),
    /// The path has no route.
    Missing,
    /// The routes root could not be read, and no route younger than
    /// [`MAX_AGE_SECS`] is held.
    Fault,
    /// The host's budget for this read is spent, and no route younger than
    /// [`MAX_AGE_SECS`] is held: the seconds until the minute turns.
    Busy(u64),
}

/// One held route.
#[derive(Debug, Clone)]
struct Held {
    route: Route,
    /// When the routes root last answered for the path.
    read_at: u64,
    /// When the route is due for its next read, if no purge makes it due
    /// sooner: [`Route::recheck_secs`] after an answer, and [`RETRY_SECS`]
    /// after a failed read.
    due_at: u64,
    /// The host's [`Watch::epoch`] when the read that found the route started.
    epoch: u64,
    /// The host's epoch when the last read started. It is above
    /// [`Self::epoch`] when a read after a purge failed.
    tried: u64,
}

impl Held {
    /// Whether the route is under its maximum age at `now`.
    const fn servable(&self, now: u64) -> bool {
        now < self.read_at.saturating_add(MAX_AGE_SECS)
    }

    /// Whether the route is served at `now` without a read, when the host's
    /// epoch is `epoch`.
    const fn fresh(&self, epoch: u64, now: u64) -> bool {
        self.tried >= epoch && now < self.due_at && self.servable(now)
    }
}

/// One path held as missing.
#[derive(Debug, Clone, Copy)]
struct Gone {
    /// When the routes root answered that the path has no route.
    read_at: u64,
    /// The host's [`Watch::epoch`] when that read started.
    epoch: u64,
}

/// The key of a held answer: the host and the path.
type Key = (String, String);

/// Answers by key, at most `cap` of them, the oldest dropped first.
#[derive(Debug)]
struct Fifo<K, V> {
    /// Each answer, with the number of the insert that made its key held.
    map: HashMap<K, (V, u64)>,
    /// The keys in the order they were inserted, with that number: an entry
    /// whose number no longer matches the map's is stale.
    order: VecDeque<(K, u64)>,
    inserts: u64,
    cap: usize,
}

impl<K: Clone + Eq + Hash, V: Clone> Fifo<K, V> {
    fn new(cap: usize) -> Self {
        Self {
            map: HashMap::new(),
            order: VecDeque::new(),
            inserts: 0,
            cap,
        }
    }

    fn get(&self, key: &K) -> Option<V> {
        self.map.get(key).map(|(value, _)| value.clone())
    }

    fn remove(&mut self, key: &K) {
        self.map.remove(key);
    }

    /// Hold `value` under `key`. A full cache drops its oldest key first.
    fn put(&mut self, key: K, value: V) {
        if let Some((slot, _)) = self.map.get_mut(&key) {
            *slot = value;
            return;
        }
        while self.map.len() >= self.cap {
            let Some((oldest, insert)) = self.order.pop_front() else {
                break;
            };
            if self
                .map
                .get(&oldest)
                .is_some_and(|&(_, held)| held == insert)
            {
                self.map.remove(&oldest);
            }
        }
        // Stale entries from removed keys would grow the queue for good.
        if self.order.len() >= self.cap.saturating_mul(2) {
            let map = &self.map;
            self.order
                .retain(|(key, insert)| map.get(key).is_some_and(|&(_, held)| held == *insert));
        }
        self.inserts = self.inserts.saturating_add(1);
        self.order.push_back((key.clone(), self.inserts));
        self.map.insert(key, (value, self.inserts));
    }
}

/// The watch on one host's purge object.
#[derive(Debug, Clone)]
struct Watch {
    /// The last answer that was not a fault.
    seen: Option<Purge>,
    /// The host's epoch: a new, higher one starts at each purge. A route read
    /// under a lower epoch is due for a recheck. Epochs order reads and
    /// purges inside one second, which the clock does not.
    epoch: u64,
    /// When the last read started.
    checked_at: u64,
    /// The task of the last read.
    reading: AbortHandle,
}

/// Each host's reads in one minute, at most `limit` of them.
#[derive(Debug)]
struct Budget {
    limit: u32,
    minute: u64,
    reads: HashMap<String, u32>,
}

impl Budget {
    fn new(limit: u32) -> Self {
        Self {
            limit,
            minute: 0,
            reads: HashMap::new(),
        }
    }

    /// Take one read for `host` in the minute of `now`, or the seconds until
    /// the minute turns.
    fn take(&mut self, host: &str, now: u64) -> Result<(), u64> {
        let minute = now / 60;
        if self.minute != minute {
            self.minute = minute;
            self.reads.clear();
        }
        let reads = self.reads.entry(host.to_owned()).or_default();
        if *reads >= self.limit {
            return Err(60 - now % 60);
        }
        *reads += 1;
        Ok(())
    }
}

#[derive(Debug)]
struct Inner {
    routes: Fifo<Key, Held>,
    /// The paths the routes root has no route for.
    missing: Fifo<Key, Gone>,
    /// The watch on each host's purge object. A purge read puts its host last
    /// in line, so a full list drops the host whose last one is the oldest.
    watches: Fifo<String, Watch>,
    /// The last epoch given to a watch.
    epochs: u64,
    /// The reads of paths with no held route.
    reads: Budget,
    /// The rechecks of held routes.
    rechecks: Budget,
}

impl Inner {
    /// An epoch above every one given before.
    const fn next_epoch(&mut self) -> u64 {
        self.epochs = self.epochs.saturating_add(1);
        self.epochs
    }

    /// Take `purge` as the last answer for the purge object of `host`. An
    /// answer that differs from the one before starts a new epoch. So does
    /// the first one: the value can be newer than the routes read before it.
    fn saw_purge(&mut self, host: String, purge: Purge) {
        let Some(mut watch) = self.watches.get(&host) else {
            return;
        };
        if watch.seen.as_ref() == Some(&purge) {
            return;
        }
        tracing::debug!(
            %host,
            absent = purge == Purge::Absent,
            "new purge answer: every held route of the host is due"
        );
        watch.epoch = self.next_epoch();
        watch.seen = Some(purge);
        self.watches.put(host, watch);
    }
}

/// `inner`, whatever a panic left of it.
fn lock(inner: &Mutex<Inner>) -> MutexGuard<'_, Inner> {
    inner.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The routes a public gateway has read.
pub(super) struct Routes {
    fetch: Arc<dyn Fetch>,
    /// Shared with the purge reads in the background.
    inner: Arc<Mutex<Inner>>,
}

impl fmt::Debug for Routes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Routes")
            .field("fetch", &self.fetch)
            .finish_non_exhaustive()
    }
}

impl Routes {
    pub(super) fn new(fetch: Arc<dyn Fetch>) -> Self {
        Self::with_caps(fetch, MAX_ROUTES, MAX_MISSING, MAX_WATCHED)
    }

    /// [`Self::new`] holding at most `routes` routes and `missing` missing
    /// paths, and watching the purge object of at most `watched` hosts.
    fn with_caps(fetch: Arc<dyn Fetch>, routes: usize, missing: usize, watched: usize) -> Self {
        Self {
            fetch,
            inner: Arc::new(Mutex::new(Inner {
                routes: Fifo::new(routes),
                missing: Fifo::new(missing),
                watches: Fifo::new(watched),
                epochs: 0,
                reads: Budget::new(READS_PER_HOST_PER_MINUTE),
                rechecks: Budget::new(RECHECKS_PER_HOST_PER_MINUTE),
            })),
        }
    }

    fn inner(&self) -> MutexGuard<'_, Inner> {
        lock(&self.inner)
    }

    /// The epoch of `host`, whose routes root is `routes`, at `now`. Starts a
    /// read of its purge object in the background when none is in flight and
    /// the last one started [`PURGE_SECS`] ago. A host with no watch gets one
    /// under a new epoch, so a route held from before is due: a purge seen or
    /// missed since then is not lost.
    fn watch(&self, inner: &mut Inner, routes: &str, host: &String, now: u64) -> u64 {
        let watch = inner.watches.get(host);
        if let Some(watch) = &watch
            && (now < watch.checked_at.saturating_add(PURGE_SECS) || !watch.reading.is_finished())
        {
            return watch.epoch;
        }
        let read = self.fetch.purge(format!("{routes}/{PURGE_KEY}"));
        let (shared, name) = (Arc::clone(&self.inner), host.clone());
        let reading = tokio::spawn(async move {
            if let Some(purge) = read.await {
                lock(&shared).saw_purge(name, purge);
            }
        })
        .abort_handle();
        let (seen, epoch) = match watch {
            Some(watch) => (watch.seen, watch.epoch),
            None => (None, inner.next_epoch()),
        };
        // Out and in again, so the host is last in line to be dropped.
        inner.watches.remove(host);
        inner.watches.put(
            host.clone(),
            Watch {
                seen,
                epoch,
                checked_at: now,
                reading,
            },
        );
        epoch
    }

    /// The route of `path` on `host`, whose routes root is `routes`, at
    /// `now` (unix seconds): held, else read within the host's budgets.
    pub(super) async fn lookup(
        &self,
        routes: &str,
        host: &str,
        path: &SourcePath,
        now: u64,
    ) -> Found {
        let key = (host.to_owned(), path.as_str().to_owned());
        // Taken before the read starts, so a purge seen during the read leaves
        // its answer due.
        let epoch;
        {
            let mut inner = self.inner();
            epoch = self.watch(&mut inner, routes, &key.0, now);
            let held = inner.routes.get(&key);
            if let Some(held) = held.as_ref().filter(|h| h.fresh(epoch, now)) {
                return Found::Route(held.route.clone());
            }
            if held.is_none()
                && inner
                    .missing
                    .get(&key)
                    .is_some_and(|gone| now < gone.read_at.saturating_add(MISSING_SECS))
            {
                return Found::Missing;
            }
            let budget = if held.is_some() {
                &mut inner.rechecks
            } else {
                &mut inner.reads
            };
            if let Err(retry) = budget.take(host, now) {
                return held
                    .filter(|h| h.servable(now))
                    .map_or(Found::Busy(retry), |held| Found::Route(held.route));
            }
        }
        let url = format!("{routes}/{}", encode_path(path.as_str()));
        let read = self.fetch.get(url).await;
        let mut inner = self.inner();
        let held = inner.routes.get(&key).filter(|h| h.servable(now));
        // Another request read the path after a purge that this read began
        // before: its answer is the newer one.
        if let Some(newer) = held.as_ref().filter(|h| h.epoch > epoch) {
            return Found::Route(newer.route.clone());
        }
        if inner.missing.get(&key).is_some_and(|g| g.epoch > epoch) {
            return Found::Missing;
        }
        match read {
            Read::Route(route) => {
                inner.missing.remove(&key);
                let held = Held {
                    due_at: now.saturating_add(route.recheck_secs()),
                    route: route.clone(),
                    read_at: now,
                    epoch,
                    tried: epoch,
                };
                inner.routes.put(key, held);
                Found::Route(route)
            }
            Read::Missing => {
                inner.routes.remove(&key);
                inner.missing.put(
                    key,
                    Gone {
                        read_at: now,
                        epoch,
                    },
                );
                Found::Missing
            }
            // The route as another request's read left it, so a failed read
            // neither brings back a removed route nor ages a newer one.
            Read::Fault => match held {
                Some(held) => {
                    let route = held.route.clone();
                    if !held.fresh(epoch, now) {
                        let retry = Held {
                            due_at: now.saturating_add(RETRY_SECS),
                            tried: epoch,
                            ..held
                        };
                        inner.routes.put(key, retry);
                    }
                    Found::Route(route)
                }
                None => Found::Fault,
            },
        }
    }
}

/// The route path of `raw`, a request's URL path: each segment
/// percent-decoded, held to the origin index's path rules. `None` for the
/// root, a directory (a trailing `/`), or a path no route can name.
pub(super) fn route_path(raw: &str) -> Option<SourcePath> {
    let rest = raw.strip_prefix('/').filter(|rest| !rest.is_empty())?;
    let probe = format!("decdn:{}/{rest}", "0".repeat(64));
    let uri: DecdnUri = probe.parse().ok()?;
    let UriTarget::BundleEntry(path) = uri.target else {
        return None;
    };
    SourcePath::new(&path).ok()
}

/// `path` with every byte but the `/` separators and the RFC 3986
/// unreserved characters percent-encoded. S3 reads a bare `+` in an object
/// path as a space, so no sub-delimiter is left as it is.
pub(crate) fn encode_path(path: &str) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(path.len());
    for b in path.bytes() {
        let plain = b.is_ascii_alphanumeric() || matches!(b, b'/' | b'-' | b'.' | b'_' | b'~');
        if plain {
            out.push(char::from(b));
        } else {
            // Writing to a `String` cannot fail.
            let _ = write!(out, "%{b:02X}");
        }
    }
    out
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests;
