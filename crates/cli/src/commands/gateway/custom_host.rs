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
//! and [`UNNAMED_SECS`] when it does not or the lookup fails, so a changed or
//! removed record takes effect within that time. A lookup the cache does not
//! answer comes out of a budget per minute ([`LOOKUPS_PER_MINUTE`]), so a
//! flood of made-up `Host` values costs the resolver a bounded load.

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
/// The seconds an answer that names a namespace is kept.
pub(super) const NAMED_SECS: u64 = 300;
/// The seconds an answer that names no namespace, or a failed lookup, is
/// kept.
pub(super) const UNNAMED_SECS: u64 = 60;
/// The DNS lookups the gateway makes per minute for hosts its cache does not
/// answer.
pub(super) const LOOKUPS_PER_MINUTE: u32 = 120;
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
    /// The lookups for this minute are spent. A retry after these seconds can
    /// succeed.
    Busy(u64),
}

/// One cached answer.
#[derive(Debug, Clone)]
struct Known {
    record: Option<HostRecord>,
    until: u64,
}

/// The custom hosts a public gateway has looked up, and its lookup budget.
pub(super) struct CustomHosts {
    lookup: Arc<dyn Lookup>,
    known: Mutex<HashMap<String, Known>>,
    budget: Mutex<Lookups>,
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
            known: Mutex::new(HashMap::new()),
            budget: Mutex::new(Lookups::default()),
        }
    }

    /// What `host` (a `Host` header) names in DNS at `now` (unix seconds):
    /// from the cache, else from one lookup of `_decdn.<host>`.
    pub(super) async fn resolve(&self, host: &str, now: u64) -> Resolved {
        let Some(name) = dns_name(host) else {
            return Resolved::Unnamed;
        };
        if let Some(known) = self.cached(&name, now) {
            return known
                .record
                .map_or(Resolved::Unnamed, |record| Resolved::Named(name, record));
        }
        if let Err(retry) = self
            .budget
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take(LOOKUPS_PER_MINUTE, now)
        {
            return Resolved::Busy(retry);
        }
        let record = match self.lookup.txt(format!("{RECORD_LABEL}.{name}")).await {
            Ok(records) => named(&records),
            Err(e) => {
                tracing::debug!(host = %name, error = %e, "custom host lookup failed");
                None
            }
        };
        self.remember(name.clone(), record.clone(), now);
        record.map_or(Resolved::Unnamed, |record| Resolved::Named(name, record))
    }

    /// The cached answer for `name` at `now`, while it lasts.
    fn cached(&self, name: &str, now: u64) -> Option<Known> {
        let known = self.known.lock().unwrap_or_else(PoisonError::into_inner);
        known.get(name).filter(|k| now < k.until).cloned()
    }

    /// Keep the answer for `name` from `now`. A full cache drops its expired
    /// answers first, and keeps nothing new when none expired.
    fn remember(&self, name: String, record: Option<HostRecord>, now: u64) {
        let lasts = if record.is_some() {
            NAMED_SECS
        } else {
            UNNAMED_SECS
        };
        let mut known = self.known.lock().unwrap_or_else(PoisonError::into_inner);
        if known.len() >= MAX_HOSTS && !known.contains_key(&name) {
            known.retain(|_, k| now < k.until);
            if known.len() >= MAX_HOSTS {
                return;
            }
        }
        known.insert(
            name,
            Known {
                record,
                until: now.saturating_add(lasts),
            },
        );
    }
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
