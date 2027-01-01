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
//! and [`UNNAMED_SECS`] when it does not.
//!
//! A known host is one whose answer names a namespace, and is fresh or expired
//! less than [`STALE_SECS`] ago. The first request after the expiry refreshes
//! the answer and waits for it; others get the expired answer meanwhile. A
//! refresh comes out of a budget per minute of its own
//! ([`REFRESHES_PER_MINUTE`]); a lookup of any other name comes out of
//! [`LOOKUPS_PER_MINUTE`]. So a flood of made-up `Host` values costs the
//! resolver a bounded load, and takes no refresh from a host that works.
//!
//! A host that the terms of a held capability name takes from neither budget,
//! while the gateway holds that capability for [`UNNAMED_SECS`] more: a name
//! joins these only with money behind it. A capability registers only
//! when its pool has 0.10 USDC left for it and for each one the gateway holds
//! from the pool, above the nodes' reserve, and it names at most
//! [`super::terms::MAX_HOSTS`] hosts. After that, its pool only has to be open
//! and cover one capability, or the gateway drops it ([`super::delegates`]).
//! One lookup of such a name runs at a time, and its answer is kept as any
//! other is, so a name costs at most one lookup per [`UNNAMED_SECS`]. An
//! expiring capability that frees its place for the next one held it for as
//! long after the last lookup it exempted, so short-lived capabilities name no
//! more hosts in a minute than lasting ones. Strangers therefore cannot keep a
//! paid host from its first lookup. A host that only unscoped capabilities pay for
//! shares the budgets: nothing signed tells its name from a made-up one.
//!
//! A changed or removed record takes effect at the first refresh after the
//! expiry that reads it. DNS resolvers, this gateway's own included, can
//! answer with the old record until its TTL ends. While refreshes fail, or
//! their budget is spent, the expired answer serves for up to [`STALE_SECS`].

use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use decdn_cache::Flights;
use decdn_common::redact::sanitize_err_chain;
use iroh::dns::DnsError;

use super::Lookups;

/// The label above a custom host that holds its namespace record.
const RECORD_LABEL: &str = "_decdn";
/// The key of the namespace in the record: `ns=<id>`.
const NAMESPACE_KEY: &str = "ns=";
/// The key of the routes root in the record: `routes=<https URL>`.
const ROUTES_KEY: &str = "routes=";
/// The seconds an answer that names a namespace is fresh.
pub(super) const NAMED_SECS: u64 = 300;
/// The seconds an answer that names no namespace is kept. A failed lookup
/// counts as one when the name has no earlier answer that can still serve.
pub(super) const UNNAMED_SECS: u64 = 60;
/// The seconds past its expiry that an answer that names a namespace can
/// still serve, while its refresh runs, fails or has no budget.
pub(super) const STALE_SECS: u64 = 300;
/// The DNS lookups the gateway makes per minute for names that are not known
/// hosts.
pub(super) const LOOKUPS_PER_MINUTE: u32 = 60;
/// The DNS lookups the gateway makes per minute to refresh its known hosts.
pub(super) const REFRESHES_PER_MINUTE: u32 = 60;
/// The seconds one refresh of a known host holds off others for the same
/// host. Longer than [`LOOKUP_TIMEOUT`], so it outlasts the lookup.
const REFRESH_LEASE_SECS: u64 = 5;
const _: () = assert!(REFRESH_LEASE_SECS > LOOKUP_TIMEOUT.as_secs());
/// The seconds a known host's failed refresh holds off the next one. Longer
/// than the lease, so a few names whose DNS does not answer cannot spend the
/// refreshes.
const REFRESH_RETRY_SECS: u64 = 60;
/// The most answers the cache keeps for hosts that no held capability names,
/// expired ones included. A full cache drops those that can no longer serve;
/// the budgets and the lifetimes keep the rest far below this.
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
    /// The TXT records at `name`: none when DNS says there are none, and an
    /// error when it gives no answer.
    fn txt(&self, name: String) -> TxtFuture;
}

/// [`Lookup`] through the system's DNS configuration.
#[derive(Debug, Clone)]
pub(super) struct Dns(pub(super) iroh::dns::DnsResolver);

impl Lookup for Dns {
    fn txt(&self, name: String) -> TxtFuture {
        let resolver = self.0.clone();
        Box::pin(async move {
            // The trailing dot keeps the system's search domains out, whose
            // "no such name" would hide a fault at this name.
            match resolver
                .lookup_txt(format!("{name}."), LOOKUP_TIMEOUT)
                .await
            {
                Ok(records) => Ok(records
                    .map(|record| record.iter().map(String::from_utf8_lossy).collect())
                    .collect()),
                Err(DnsError::NxDomain { .. }) => Ok(Vec::new()),
                Err(e) => Err(e.into()),
            }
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
    /// namespace, or the lookup failed and no answer can still serve.
    Unnamed,
    /// It is not a known host, and the lookups for such names are spent for
    /// this minute. A retry after these seconds can succeed.
    Busy(u64),
}

/// One cached answer.
#[derive(Debug)]
struct Known {
    record: Option<HostRecord>,
    /// When it expires.
    until: u64,
    /// When the next refresh may start: the expiry, then the end of the lease
    /// of one that runs, or of the wait after one that failed or had no
    /// budget.
    refresh_at: u64,
    /// Whether a held capability named the host at its lookup: such an
    /// answer does not count toward [`MAX_HOSTS`].
    backed: bool,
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

/// The cached answers.
#[derive(Debug, Default)]
struct Answers {
    /// By DNS name.
    by_name: HashMap<String, Known>,
    /// When those that can no longer serve were last dropped.
    swept: u64,
}

type Cache = Mutex<Answers>;

/// What to do for a name, from its cached answer.
enum Next {
    /// Answer with this record.
    Serve(Option<HostRecord>),
    /// Look the known host up. Its refresh is within the budget, or exempt
    /// from it, and holds the lease.
    /// This record, the expired answer's, serves only if the refresh task
    /// itself fails: a failed lookup falls back in [`fail`], and one that
    /// finds no namespace unnames the host.
    Refresh(Option<HostRecord>),
    /// Look the name up: it is not a known host.
    LookUp,
}

/// The custom hosts a public gateway has looked up, and its lookup budgets
/// for the hosts no held capability names: `refreshes` for the known ones,
/// `budget` for every other name.
pub(super) struct CustomHosts {
    lookup: Arc<dyn Lookup>,
    known: Arc<Cache>,
    budget: Budget,
    refreshes: Budget,
    /// The lookups of names that a held capability names, refreshes
    /// included: whoever holds a name's lock looks it up.
    turns: Flights<String, tokio::sync::Mutex<()>>,
}

/// DNS lookups per minute, with one warning in each minute that spends them.
struct Budget {
    per_minute: u32,
    lookups: Mutex<Lookups>,
    /// The minute of the last warning.
    warned: AtomicU64,
    /// The warning.
    spent: &'static str,
}

impl Budget {
    fn new(per_minute: u32, spent: &'static str) -> Self {
        Self {
            per_minute,
            lookups: Mutex::default(),
            warned: AtomicU64::new(0),
            spent,
        }
    }

    /// Take one lookup at `now`, or the seconds until one is free again.
    fn take(&self, now: u64) -> Result<(), u64> {
        let taken = self
            .lookups
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take(self.per_minute, now);
        let minute = now / 60;
        if taken.is_err() && self.warned.swap(minute, Ordering::Relaxed) != minute {
            tracing::warn!(per_minute = self.per_minute, "{}", self.spent);
        }
        taken
    }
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
            budget: Budget::new(
                LOOKUPS_PER_MINUTE,
                "lookups of unknown hosts for this minute are spent; answering them 429",
            ),
            refreshes: Budget::new(
                REFRESHES_PER_MINUTE,
                "custom host refreshes for this minute are spent; serving expired answers",
            ),
            turns: Flights::default(),
        }
    }

    /// What `host` (a `Host` header) names in DNS at `now` (unix seconds):
    /// from the cache, else from one lookup of `_decdn.<host>`. `backed` says
    /// whether a held capability names a DNS name: such a host takes from no
    /// budget. Neither a known host nor a backed one is ever
    /// [`Resolved::Busy`].
    pub(super) async fn resolve(
        &self,
        host: &str,
        now: u64,
        backed: impl FnOnce(&str) -> bool,
    ) -> Resolved {
        let Some(name) = dns_name(host) else {
            return Resolved::Unnamed;
        };
        let backed = backed(&name);
        // A request that held the lock before this one kept its answer, so
        // what to do is read under the lock.
        let turn = if backed && !self.serves(&name, now) {
            Some(self.turns.get(name.clone()).lock_owned().await)
        } else {
            None
        };
        let record = match self.next(&name, now, backed) {
            Next::Serve(record) => record,
            Next::Refresh(expired) => self.detached(&name, now, backed, expired, turn).await,
            Next::LookUp if backed => self.detached(&name, now, backed, None, turn).await,
            Next::LookUp => {
                if let Err(retry) = self.budget.take(now) {
                    return Resolved::Busy(retry);
                }
                self.answer(&name, now, backed).await
            }
        };
        record.map_or(Resolved::Unnamed, |record| Resolved::Named(name, record))
    }

    /// One lookup of `name`, whose answer is kept.
    fn answer(
        &self,
        name: &str,
        now: u64,
        backed: bool,
    ) -> impl Future<Output = Option<HostRecord>> + Send + use<> {
        let txt = self.lookup.txt(format!("{RECORD_LABEL}.{name}"));
        look_up(txt, Arc::clone(&self.known), name.to_owned(), now, backed)
    }

    /// [`Self::answer`] on a task of its own, which holds `turn` to its end:
    /// a client that disconnects cannot drop the lookup, which would let a
    /// known host's stale time run out, or let another lookup of the name
    /// start beside it. `fallback` answers if the task itself fails.
    async fn detached(
        &self,
        name: &str,
        now: u64,
        backed: bool,
        fallback: Option<HostRecord>,
        turn: Option<tokio::sync::OwnedMutexGuard<()>>,
    ) -> Option<HostRecord> {
        let answer = self.answer(name, now, backed);
        let lookup = tokio::spawn(async move {
            let _turn = turn;
            answer.await
        });
        lookup.await.unwrap_or_else(|e| {
            tracing::error!(host = %name, error = %e, "custom host lookup task failed");
            fallback
        })
    }

    /// Whether the cached answer for `name` serves at `now` with no lookup.
    fn serves(&self, name: &str, now: u64) -> bool {
        let answers = self.known.lock().unwrap_or_else(PoisonError::into_inner);
        answers
            .by_name
            .get(name)
            .is_some_and(|k| now < k.serves_until() && now < k.refresh_at)
    }

    /// What to do for `name` at `now`. A [`Next::Refresh`] takes the host's
    /// lease under the same lock hold that finds it free, so one refresh of a
    /// host runs at a time.
    fn next(&self, name: &str, now: u64, backed: bool) -> Next {
        let mut answers = self.known.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(known) = answers
            .by_name
            .get_mut(name)
            .filter(|k| now < k.serves_until())
        else {
            return Next::LookUp;
        };
        let record = known.record.clone();
        if now < known.refresh_at {
            return Next::Serve(record);
        }
        if !backed && let Err(retry) = self.refreshes.take(now) {
            known.refresh_at = now.saturating_add(retry);
            return Next::Serve(record);
        }
        known.refresh_at = now.saturating_add(REFRESH_LEASE_SECS);
        Next::Refresh(record)
    }
}

/// Whether the last answer kept for `name` names a namespace, however old.
fn was_named(answers: &Answers, name: &str) -> bool {
    answers
        .by_name
        .get(name)
        .is_some_and(|k| k.record.is_some())
}

/// What `txt`, the lookup of `name`'s record, names. Keeps the answer in
/// `known` from `now`. A lookup that fails or passes [`LOOKUP_TIMEOUT`]
/// answers as [`fail`] does.
async fn look_up(
    txt: TxtFuture,
    known: Arc<Cache>,
    name: String,
    now: u64,
    backed: bool,
) -> Option<HostRecord> {
    // The resolver starts its own timeout again when the network changes.
    let records = tokio::time::timeout(LOOKUP_TIMEOUT, txt)
        .await
        .map_err(anyhow::Error::from)
        .flatten();
    match records {
        Ok(records) => {
            let record = named(&records);
            let mut answers = known.lock().unwrap_or_else(PoisonError::into_inner);
            if record.is_none() && was_named(&answers, &name) {
                // The count tells a deleted record from one with a mistake.
                tracing::info!(
                    host = %name,
                    records = records.len(),
                    "custom host no longer names a namespace in DNS; refusing it"
                );
            }
            remember(&mut answers, name, record.clone(), now, backed);
            record
        }
        Err(e) => fail(&known, name, &e, now, backed),
    }
}

/// The answer for `name` when its lookup at `now` failed with `error`: the
/// named answer that can still serve, whose next refresh then waits
/// [`REFRESH_RETRY_SECS`], else none, which is kept.
fn fail(
    known: &Cache,
    name: String,
    error: &anyhow::Error,
    now: u64,
    backed: bool,
) -> Option<HostRecord> {
    let error = sanitize_err_chain(error);
    // One hold of the lock, so an answer another request stores meanwhile is
    // seen here or replaces this one.
    let mut answers = known.lock().unwrap_or_else(PoisonError::into_inner);
    let held = answers
        .by_name
        .get_mut(&name)
        .filter(|k| now < k.serves_until())
        .and_then(|k| {
            k.refresh_at = k.refresh_at.max(now.saturating_add(REFRESH_RETRY_SECS));
            k.record.clone()
        });
    if held.is_some() {
        tracing::warn!(host = %name, %error, "custom host lookup failed; serving its last answer");
    } else {
        if was_named(&answers, &name) {
            tracing::warn!(
                host = %name,
                %error,
                "custom host lookup failed and its last answer is too old to serve; refusing it"
            );
        } else {
            tracing::debug!(host = %name, %error, "custom host lookup failed");
        }
        remember(&mut answers, name, None, now, backed);
    }
    held
}

/// Keep the answer for `name` from `now`, in place of any it has. A full
/// cache first drops the answers that can no longer serve. If it stays full,
/// it keeps a new answer only for a `backed` host, one a held capability
/// names. A walk over the cache follows each new name that is not backed,
/// which the lookup budget bounds, and for backed ones runs once per
/// [`UNNAMED_SECS`].
fn remember(
    answers: &mut Answers,
    name: String,
    record: Option<HostRecord>,
    now: u64,
    backed: bool,
) {
    let lasts = if record.is_some() {
        NAMED_SECS
    } else {
        UNNAMED_SECS
    };
    let hosts = &mut answers.by_name;
    if hosts.len() >= MAX_HOSTS && !hosts.contains_key(&name) {
        if !backed || now >= answers.swept.saturating_add(UNNAMED_SECS) {
            hosts.retain(|_, k| now < k.serves_until());
            answers.swept = now;
        }
        if !backed && hosts.values().filter(|k| !k.backed).count() >= MAX_HOSTS {
            return;
        }
    }
    let until = now.saturating_add(lasts);
    hosts.insert(
        name,
        Known {
            record,
            until,
            refresh_at: until,
            backed,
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
