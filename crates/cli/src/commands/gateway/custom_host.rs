//! Custom hosts: a hostname outside a public gateway's own domain that names
//! its namespace, and optionally its routes root, in DNS.
//!
//! ```text
//! www.example.com         CNAME  gateway.example.net
//! _decdn.www.example.com  TXT    "ns=54 routes=https://routes.example.net/www"
//! ```
//!
//! The gateway serves namespace 54 on `www.example.com` as it serves it on
//! `54.<host>`: the bundle its pointer names, at the root. A record that
//! names a routes root makes the host a routed host: a path's route answers
//! it first ([`super::routes`]). The domain's owner states the namespace and
//! the routes root, in DNS; the namespace's owner states the bundle, with the
//! pointer. Neither needs the operator.
//!
//! Each answer is kept for [`NAMED_SECS`] when the record names a namespace
//! and [`UNNAMED_SECS`] when it does not or the lookup fails.
//!
//! A known host is one whose answer names a namespace and expired less than
//! [`STALE_SECS`] ago. Its refresh comes out of a budget per minute of its own
//! ([`REFRESHES_PER_MINUTE`]); a lookup of any other name comes out of
//! [`LOOKUPS_PER_MINUTE`]. So a flood of made-up `Host` values costs the
//! resolver a bounded load, and takes no refresh from a host that works. A
//! known host serves its expired answer while its refresh runs, or while the
//! refreshes are spent. A changed or removed record thus takes effect within
//! [`NAMED_SECS`], or within [`STALE_SECS`] more when the refreshes are spent.

use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use super::Lookups;

/// The label above a custom host that holds its namespace record.
const RECORD_LABEL: &str = "_decdn";
/// The key of the namespace in the record: `ns=<id>`.
const NAMESPACE_KEY: &str = "ns=";
/// The key of the routes root in the record: `routes=<https URL>`.
const ROUTES_KEY: &str = "routes=";
/// The seconds an answer that names a namespace is fresh.
pub(super) const NAMED_SECS: u64 = 300;
/// The seconds an answer that names no namespace, or a failed lookup, is
/// kept.
pub(super) const UNNAMED_SECS: u64 = 60;
/// The seconds past its expiry that an answer that names a namespace can
/// still serve, while its refresh runs or has no budget.
pub(super) const STALE_SECS: u64 = 300;
/// The DNS lookups the gateway makes per minute for names that are not known
/// hosts.
pub(super) const LOOKUPS_PER_MINUTE: u32 = 60;
/// The DNS lookups the gateway makes per minute to refresh its known hosts.
pub(super) const REFRESHES_PER_MINUTE: u32 = 60;
/// The seconds one refresh of a known host holds off others for the same
/// host. Longer than [`LOOKUP_TIMEOUT`], so it outlasts the lookup.
const REFRESH_LEASE_SECS: u64 = 5;
/// The most hosts the cache keeps. The budget and the lifetimes keep it far
/// below this; the cap holds it if they change.
const MAX_HOSTS: usize = 4096;
/// How long one lookup may take.
const LOOKUP_TIMEOUT: Duration = Duration::from_secs(3);
/// The longest DNS name, in bytes.
const MAX_NAME_BYTES: usize = 253;
/// The longest DNS label, in bytes.
const MAX_LABEL_BYTES: usize = 63;

/// The text of each TXT record at a name, each record's strings joined.
pub(super) type TxtFuture = Pin<Box<dyn Future<Output = anyhow::Result<Vec<String>>> + Send>>;

/// Reads the TXT records at a name.
pub(super) trait Lookup: fmt::Debug + Send + Sync {
    /// The TXT records at `name`.
    fn txt(&self, name: String) -> TxtFuture;
}

/// [`Lookup`] through the system's DNS configuration.
#[derive(Debug, Clone)]
pub(super) struct Dns(pub(super) iroh::dns::DnsResolver);

impl Lookup for Dns {
    fn txt(&self, name: String) -> TxtFuture {
        let resolver = self.0.clone();
        Box::pin(async move {
            let records = resolver.lookup_txt(name, LOOKUP_TIMEOUT).await?;
            Ok(records
                .map(|record| record.iter().map(String::from_utf8_lossy).collect())
                .collect())
        })
    }
}

/// What a custom host's record names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct HostRecord {
    /// The namespace it serves.
    pub(super) namespace: u64,
    /// Its routes root, `https://…` with no trailing `/`, when it names one.
    pub(super) routes: Option<Arc<str>>,
}

/// What a custom host resolves to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Resolved {
    /// Its record names a namespace, and the host is this DNS name.
    Named(String, HostRecord),
    /// It is not a DNS name, it has no record, its record names no single
    /// namespace, or the lookup failed.
    Unnamed,
    /// It is not a known host, and the lookups for such names are spent for
    /// this minute. A retry after these seconds can succeed.
    Busy(u64),
}

/// One cached answer.
#[derive(Debug, Clone)]
struct Known {
    record: Option<HostRecord>,
    /// When it expires.
    until: u64,
    /// Until when a refresh that started holds off others. 0 before the
    /// first one.
    lease_until: u64,
}

impl Known {
    /// When it can no longer serve: a named answer outlasts its expiry by
    /// [`STALE_SECS`], for when its refresh has to wait.
    const fn serves_until(&self) -> u64 {
        if self.record.is_some() {
            self.until.saturating_add(STALE_SECS)
        } else {
            self.until
        }
    }
}

/// The cached answers, by DNS name.
type Cache = Mutex<HashMap<String, Known>>;

/// What to do for a name, from its cached answer.
enum Next {
    /// Answer with this record.
    Serve(Option<HostRecord>),
    /// Look the known host up. Its refresh is paid for and holds the lease.
    Refresh,
    /// Look the name up, out of the budget for names that are not known hosts.
    LookUp,
}

/// The custom hosts a public gateway has looked up, and its lookup budgets:
/// `refreshes` for the known hosts, `budget` for every other name.
pub(super) struct CustomHosts {
    lookup: Arc<dyn Lookup>,
    known: Arc<Cache>,
    budget: Mutex<Lookups>,
    refreshes: Mutex<Lookups>,
}

impl fmt::Debug for CustomHosts {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CustomHosts")
            .field("lookup", &self.lookup)
            .finish_non_exhaustive()
    }
}

impl CustomHosts {
    pub(super) fn new(lookup: Arc<dyn Lookup>) -> Self {
        Self {
            lookup,
            known: Arc::default(),
            budget: Mutex::new(Lookups::default()),
            refreshes: Mutex::new(Lookups::default()),
        }
    }

    /// What `host` (a `Host` header) names in DNS at `now` (unix seconds):
    /// from the cache, else from one lookup of `_decdn.<host>`. A known host
    /// is never [`Resolved::Busy`].
    pub(super) async fn resolve(&self, host: &str, now: u64) -> Resolved {
        let Some(name) = dns_name(host) else {
            return Resolved::Unnamed;
        };
        let refresh = match self.next(&name, now) {
            Next::Serve(record) => {
                return record.map_or(Resolved::Unnamed, |record| Resolved::Named(name, record));
            }
            Next::Refresh => true,
            Next::LookUp => {
                if let Err(retry) = self
                    .budget
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .take(LOOKUPS_PER_MINUTE, now)
                {
                    return Resolved::Busy(retry);
                }
                false
            }
        };
        let txt = self.lookup.txt(format!("{RECORD_LABEL}.{name}"));
        let answer = look_up(txt, Arc::clone(&self.known), name.clone(), now);
        let record = if refresh {
            // On a task of its own, so a client that disconnects cannot drop
            // the refresh and let the host's stale time run out.
            tokio::spawn(answer).await.unwrap_or_else(|e| {
                tracing::debug!(host = %name, error = %e, "custom host refresh failed");
                None
            })
        } else {
            answer.await
        };
        record.map_or(Resolved::Unnamed, |record| Resolved::Named(name, record))
    }

    /// What to do for `name` at `now`. A [`Next::Refresh`] takes the host's
    /// lease under the same lock hold that finds it free, so one refresh of a
    /// host runs at a time.
    fn next(&self, name: &str, now: u64) -> Next {
        let mut hosts = self.known.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(known) = hosts.get_mut(name).filter(|k| now < k.serves_until()) else {
            return Next::LookUp;
        };
        let refresh = now >= known.until
            && now >= known.lease_until
            && self
                .refreshes
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take(REFRESHES_PER_MINUTE, now)
                .is_ok();
        if !refresh {
            return Next::Serve(known.record.clone());
        }
        known.lease_until = now.saturating_add(REFRESH_LEASE_SECS);
        Next::Refresh
    }
}

/// What `txt`, the lookup of `name`'s record, names. Keeps the answer in
/// `known` from `now`. A lookup that fails or passes [`LOOKUP_TIMEOUT`] names
/// none.
async fn look_up(txt: TxtFuture, known: Arc<Cache>, name: String, now: u64) -> Option<HostRecord> {
    // The resolver starts its own timeout again when the network changes.
    let records = tokio::time::timeout(LOOKUP_TIMEOUT, txt)
        .await
        .map_err(anyhow::Error::from)
        .flatten();
    let record = match records {
        Ok(records) => named(&records),
        Err(e) => {
            tracing::debug!(host = %name, error = %e, "custom host lookup failed");
            None
        }
    };
    remember(&known, name, record.clone(), now);
    record
}

/// Keep the answer for `name` from `now`, in place of any it has. A full
/// cache first drops the answers that can no longer serve, and keeps
/// nothing new when there are none.
fn remember(known: &Cache, name: String, record: Option<HostRecord>, now: u64) {
    let lasts = if record.is_some() {
        NAMED_SECS
    } else {
        UNNAMED_SECS
    };
    let mut known = known.lock().unwrap_or_else(PoisonError::into_inner);
    if known.len() >= MAX_HOSTS && !known.contains_key(&name) {
        known.retain(|_, k| now < k.serves_until());
        if known.len() >= MAX_HOSTS {
            return;
        }
    }
    known.insert(
        name,
        Known {
            record,
            until: now.saturating_add(lasts),
            lease_until: 0,
        },
    );
}

/// `host`, a `Host` header, as a DNS name to look up: lower case, without
/// its port and trailing dot. `None` for an IP address or anything that is
/// not a name of two labels or more.
pub(super) fn dns_name(host: &str) -> Option<String> {
    if host.starts_with('[') {
        return None;
    }
    let name = match host.rsplit_once(':') {
        Some((name, port)) if !port.is_empty() && port.bytes().all(|b| b.is_ascii_digit()) => name,
        Some(_) => return None,
        None => host,
    };
    let name = name.strip_suffix('.').unwrap_or(name).to_ascii_lowercase();
    if name.len() > MAX_NAME_BYTES {
        return None;
    }
    let labels: Vec<&str> = name.split('.').collect();
    let well_formed = labels.iter().all(|label| {
        !label.is_empty()
            && label.len() <= MAX_LABEL_BYTES
            && !label.starts_with('-')
            && !label.ends_with('-')
            && label
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-')
    });
    let top = labels.last()?;
    let numeric_top = top.bytes().all(|b| b.is_ascii_digit());
    (labels.len() >= 2 && well_formed && !numeric_top).then_some(name)
}

/// The one host record `records` name. A record that starts with
/// `ns=<id>` counts; after the id it can name `routes=<https URL>`, and its
/// other fields are ignored. Every counted record must name the same
/// canonical decimal id and the same routes root, and at least one must
/// count. A counted record with a malformed id or routes root names none.
/// Other records are ignored.
pub(super) fn named(records: &[String]) -> Option<HostRecord> {
    let mut found: Option<HostRecord> = None;
    for record in records {
        let mut fields = record.split_whitespace();
        let Some(id) = fields.next().and_then(|f| f.strip_prefix(NAMESPACE_KEY)) else {
            continue;
        };
        let namespace = super::site::parse_namespace(id)?;
        let mut routes = None;
        for field in fields {
            if let Some(url) = field.strip_prefix(ROUTES_KEY) {
                if routes.is_some() {
                    return None;
                }
                routes = Some(routes_root(url)?);
            }
        }
        let this = HostRecord { namespace, routes };
        if found.as_ref().is_some_and(|seen| *seen != this) {
            return None;
        }
        found = Some(this);
    }
    found
}

/// `raw` as a routes root: an `https` URL whose host is a DNS name, on the
/// default port, with no user, query or fragment, without its trailing `/`.
/// `None` for anything else, so a record names no address or port. The
/// routes reader connects only to a global address of the name
/// ([`super::routes::is_global`]).
pub(super) fn routes_root(raw: &str) -> Option<Arc<str>> {
    let url = url::Url::parse(raw).ok()?;
    let host_is_name = matches!(url.host(), Some(url::Host::Domain(host)) if dns_name(host).as_deref() == Some(host));
    let plain = url.scheme() == "https"
        && host_is_name
        && url.port().is_none()
        && url.username().is_empty()
        && url.password().is_none()
        && url.query().is_none()
        && url.fragment().is_none();
    plain.then(|| Arc::from(url.as_str().trim_end_matches('/')))
}

#[cfg(test)]
mod tests;
