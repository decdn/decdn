//! Routes: the path → hash map of a routed custom host, read from the routes
//! root that the host's DNS record names ([`super::custom_host`]).
//!
//! The object at `<routes>/<path>` holds the 32-byte BLAKE3 hash of the file
//! at `path`. A read is one `GET` by key: 200 with 32 bytes, or 404 when the
//! path has no route. The domain's owner controls the routes root, and the
//! capabilities scoped to the host pay for the hashes its routes name.
//!
//! The gateway keeps each answer by host and path, so a routes root that
//! moves to another URL costs nothing. A route is read again when it is
//! [`RECHECK_SECS`] old, and a missing path when it is [`MISSING_SECS`] old,
//! so a change or a removal reaches every gateway within that time. A read
//! that fails keeps a held route and retries after [`RETRY_SECS`]. At most
//! [`MAX_ROUTES`] answers are kept, the oldest dropped first.

use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use decdn_bao_range::SourcePath;
use decdn_client::uri::{DecdnUri, UriTarget};

/// The seconds a route is served before it is read again.
pub(super) const RECHECK_SECS: u64 = 300;
/// The seconds a path with no route answers 404 before it is read again.
pub(super) const MISSING_SECS: u64 = 60;
/// The seconds a held route is served after a failed read, before the next
/// read.
pub(super) const RETRY_SECS: u64 = 60;
/// The most answers kept.
const MAX_ROUTES: usize = 100_000;
/// How long one read may take.
const READ_TIMEOUT: Duration = Duration::from_secs(3);
/// The length of a route object: one BLAKE3 hash.
pub(super) const ROUTE_BYTES: usize = 32;

/// What one read of a route object found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Read {
    /// 200 with a 32-byte hash.
    Hash([u8; 32]),
    /// 404: the path has no route.
    Missing,
    /// Any other answer, a body of another length, or no answer.
    Fault,
}

/// A read in flight.
pub(super) type ReadFuture = Pin<Box<dyn Future<Output = Read> + Send>>;

/// Reads one route object by its URL.
pub(super) trait Fetch: fmt::Debug + Send + Sync {
    /// The object at `url`.
    fn get(&self, url: String) -> ReadFuture;
}

/// [`Fetch`] over HTTPS, following no redirect.
#[derive(Debug, Clone)]
pub(super) struct Http(reqwest::Client);

impl Http {
    /// A client that reads route objects.
    ///
    /// # Errors
    ///
    /// The HTTP client cannot be built.
    pub(super) fn new() -> anyhow::Result<Self> {
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(READ_TIMEOUT)
            .https_only(true)
            .build()?;
        Ok(Self(client))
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
                reqwest::StatusCode::OK => read_hash(response).await,
                status => {
                    tracing::debug!(%url, %status, "route read answered neither 200 nor 404");
                    Read::Fault
                }
            }
        })
    }
}

/// The 32-byte body of `response`, reading no more than one byte past it.
async fn read_hash(mut response: reqwest::Response) -> Read {
    let mut body = Vec::with_capacity(ROUTE_BYTES);
    loop {
        match response.chunk().await {
            Ok(Some(chunk)) => {
                body.extend_from_slice(&chunk);
                if body.len() > ROUTE_BYTES {
                    return Read::Fault;
                }
            }
            Ok(None) => break,
            Err(_) => return Read::Fault,
        }
    }
    <[u8; 32]>::try_from(body.as_slice()).map_or(Read::Fault, Read::Hash)
}

/// What a lookup answers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Found {
    /// The path routes to this hash.
    Hash([u8; 32]),
    /// The path has no route.
    Missing,
    /// The routes root could not be read, and no route is held.
    Fault,
}

/// One held answer.
#[derive(Debug, Clone, Copy)]
struct Held {
    /// The hash, or `None` for a path with no route.
    hash: Option<[u8; 32]>,
    /// When the routes root last answered for the path.
    read_at: u64,
    /// Until when a failed read keeps the held route without a new read.
    retry_at: u64,
}

impl Held {
    /// Whether the answer is served at `now` without a read.
    const fn fresh(&self, now: u64) -> bool {
        let lasts = if self.hash.is_some() {
            RECHECK_SECS
        } else {
            MISSING_SECS
        };
        now < self.read_at.saturating_add(lasts) || now < self.retry_at
    }

    const fn found(&self) -> Found {
        match self.hash {
            Some(hash) => Found::Hash(hash),
            None => Found::Missing,
        }
    }
}

/// The key of a held answer: the host and the path.
type Key = (String, String);

#[derive(Default)]
struct Inner {
    held: HashMap<Key, Held>,
    /// The keys in the order they were first held, oldest first.
    order: VecDeque<Key>,
}

/// The routes a public gateway has read.
pub(super) struct Routes {
    fetch: Arc<dyn Fetch>,
    inner: Mutex<Inner>,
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
        Self {
            fetch,
            inner: Mutex::new(Inner::default()),
        }
    }

    /// The route of `path` on `host`, whose routes root is `routes`, at
    /// `now` (unix seconds): held, else read.
    pub(super) async fn lookup(
        &self,
        routes: &str,
        host: &str,
        path: &SourcePath,
        now: u64,
    ) -> Found {
        let key = (host.to_owned(), path.as_str().to_owned());
        let held = self.held(&key);
        if let Some(held) = held.filter(|h| h.fresh(now)) {
            return held.found();
        }
        let url = format!("{routes}/{}", encode_path(path.as_str()));
        let read = self.fetch.get(url).await;
        let kept = match read {
            Read::Hash(hash) => Held {
                hash: Some(hash),
                read_at: now,
                retry_at: 0,
            },
            Read::Missing => Held {
                hash: None,
                read_at: now,
                retry_at: 0,
            },
            Read::Fault => match held {
                Some(held @ Held { hash: Some(_), .. }) => Held {
                    retry_at: now.saturating_add(RETRY_SECS),
                    ..held
                },
                _ => return Found::Fault,
            },
        };
        self.keep(key, kept);
        kept.found()
    }

    fn held(&self, key: &Key) -> Option<Held> {
        let inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        inner.held.get(key).copied()
    }

    /// Hold `held` under `key`. A full cache drops its oldest answer first.
    fn keep(&self, key: Key, held: Held) {
        let mut inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(slot) = inner.held.get_mut(&key) {
            *slot = held;
            return;
        }
        while inner.held.len() >= MAX_ROUTES {
            let Some(oldest) = inner.order.pop_front() else {
                break;
            };
            inner.held.remove(&oldest);
        }
        inner.order.push_back(key.clone());
        inner.held.insert(key, held);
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

/// `path` with each segment percent-encoded as an RFC 3986 `pchar`.
pub(crate) fn encode_path(path: &str) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(path.len());
    for b in path.bytes() {
        let plain = b.is_ascii_alphanumeric()
            || matches!(
                b,
                b'/' | b'-'
                    | b'.'
                    | b'_'
                    | b'~'
                    | b'!'
                    | b'$'
                    | b'&'
                    | b'\''
                    | b'('
                    | b')'
                    | b'*'
                    | b'+'
                    | b','
                    | b';'
                    | b'='
                    | b':'
                    | b'@'
            );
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
