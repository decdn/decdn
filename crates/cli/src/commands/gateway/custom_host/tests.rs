#![allow(clippy::unwrap_used, clippy::indexing_slicing)]

use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;

/// A minute boundary, so a test's lookups share one budget minute.
const NOW: u64 = 4_000_000_020;
const _: () = assert!(NOW.is_multiple_of(60));

/// [`Lookup`] over fixed records, counting its lookups. A name it does not
/// hold fails, as a lookup of a name with no record does.
#[derive(Debug, Default)]
struct Names {
    records: HashMap<String, Vec<String>>,
    lookups: AtomicUsize,
}

impl Names {
    /// Records `txt` at `_decdn.<host>` for each `(host, txt)`.
    fn of(entries: &[(&str, &[&str])]) -> Arc<Self> {
        Arc::new(Self {
            records: entries
                .iter()
                .map(|(host, txt)| {
                    (
                        format!("_decdn.{host}"),
                        txt.iter().map(|&t| t.to_owned()).collect(),
                    )
                })
                .collect(),
            lookups: AtomicUsize::new(0),
        })
    }
}

impl Lookup for Names {
    fn txt(&self, name: String) -> TxtFuture {
        self.lookups.fetch_add(1, Ordering::SeqCst);
        let found = self.records.get(&name).cloned();
        Box::pin(async move { found.ok_or_else(|| anyhow::anyhow!("no record at {name}")) })
    }
}

#[test]
fn a_host_header_becomes_its_dns_name() {
    for (host, name) in [
        ("www.example.com", Some("www.example.com")),
        ("WWW.Example.COM:443", Some("www.example.com")),
        ("example.com.", Some("example.com")),
        ("a-b.example.io", Some("a-b.example.io")),
        ("localhost", None),
        ("127.0.0.1", None),
        ("127.0.0.1:8080", None),
        ("[::1]:443", None),
        ("example.com:", None),
        ("example.com:x", None),
        ("-a.example.com", None),
        ("a..example.com", None),
        ("a_b.example.com", None),
        ("", None),
    ] {
        assert_eq!(dns_name(host).as_deref(), name, "{host:?}");
    }
    let long = format!("{}.com", "a".repeat(64));
    assert_eq!(dns_name(&long), None);
}

/// The record of namespace `ns` with no routes root.
const fn ns(namespace: u64) -> HostRecord {
    HostRecord {
        namespace,
        routes: None,
    }
}

/// `www.example.com` resolved to namespace `namespace`.
fn www(namespace: u64) -> Resolved {
    Resolved::Named("www.example.com".to_owned(), ns(namespace))
}

#[test]
fn a_record_names_one_namespace() {
    let of = |records: &[&str]| named(&records.iter().map(|&r| r.to_owned()).collect::<Vec<_>>());
    assert_eq!(of(&["ns=54"]), Some(ns(54)));
    assert_eq!(of(&[" ns=54 ", "v=spf1 -all"]), Some(ns(54)));
    assert_eq!(of(&["ns=54", "ns=54"]), Some(ns(54)));
    assert_eq!(of(&["ns=54", "ns=55"]), None, "two namespaces name none");
    assert_eq!(of(&["ns=054"]), None, "not canonical");
    assert_eq!(of(&["ns=0"]), None);
    assert_eq!(of(&["ns=abc"]), None);
    assert_eq!(of(&["v=spf1 -all"]), None);
    assert_eq!(of(&[]), None);
}

#[test]
fn a_record_can_name_a_routes_root() {
    let of = |records: &[&str]| named(&records.iter().map(|&r| r.to_owned()).collect::<Vec<_>>());
    let routed = |url: &str| {
        Some(HostRecord {
            namespace: 54,
            routes: Some(Arc::from(url)),
        })
    };
    assert_eq!(
        of(&["ns=54 routes=https://routes.example.net/www/"]),
        routed("https://routes.example.net/www")
    );
    assert_eq!(
        of(&["ns=54 v=1 routes=https://routes.example.net"]),
        routed("https://routes.example.net")
    );
    assert_eq!(
        of(&[
            "ns=54 routes=https://a.example",
            "ns=54 routes=https://b.example"
        ]),
        None,
        "two routes roots name none"
    );
    assert_eq!(
        of(&["ns=54 routes=https://a.example", "ns=54"]),
        None,
        "a record with a routes root and one without name none"
    );
    for bad in [
        "http://routes.example.net",
        "https://10.0.0.1/r",
        "https://[::1]/r",
        "https://routes.example.net:8443/r",
        "https://user@routes.example.net/r",
        "https://routes.example.net/r?x=1",
        "https://localhost/r",
        "not a url",
    ] {
        assert_eq!(of(&[&format!("ns=54 routes={bad}")]), None, "{bad}");
    }
}

#[tokio::test]
async fn an_answer_is_kept_for_its_lifetime() {
    let names = Names::of(&[("www.example.com", &["ns=54"])]);
    let hosts = CustomHosts::new(names.clone());
    assert_eq!(hosts.resolve("www.example.com", NOW).await, www(54));
    assert_eq!(
        hosts
            .resolve("WWW.example.com:443", NOW + NAMED_SECS - 1)
            .await,
        www(54)
    );
    assert_eq!(names.lookups.load(Ordering::SeqCst), 1);
    assert_eq!(
        hosts.resolve("www.example.com", NOW + NAMED_SECS).await,
        www(54)
    );
    assert_eq!(names.lookups.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn a_host_with_no_record_is_kept_unnamed_for_less_time() {
    let names = Names::of(&[("other.example.com", &["v=spf1 -all"])]);
    let hosts = CustomHosts::new(names.clone());
    for host in ["missing.example.com", "other.example.com"] {
        assert_eq!(hosts.resolve(host, NOW).await, Resolved::Unnamed, "{host}");
        assert_eq!(
            hosts.resolve(host, NOW + UNNAMED_SECS - 1).await,
            Resolved::Unnamed
        );
    }
    assert_eq!(names.lookups.load(Ordering::SeqCst), 2);
    hosts
        .resolve("missing.example.com", NOW + UNNAMED_SECS)
        .await;
    assert_eq!(names.lookups.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn a_name_that_cannot_be_looked_up_costs_no_lookup() {
    let names = Names::of(&[]);
    let hosts = CustomHosts::new(names.clone());
    for host in ["localhost", "10.0.0.1", "[::1]"] {
        assert_eq!(hosts.resolve(host, NOW).await, Resolved::Unnamed, "{host}");
    }
    assert_eq!(names.lookups.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn lookups_past_the_budget_wait_for_the_next_minute() {
    let names = Names::of(&[("www.example.com", &["ns=54"])]);
    let hosts = CustomHosts::new(names.clone());
    for n in 0..LOOKUPS_PER_MINUTE {
        assert_eq!(
            hosts.resolve(&format!("h{n}.example.com"), NOW).await,
            Resolved::Unnamed
        );
    }
    assert_eq!(
        hosts.resolve("www.example.com", NOW + 15).await,
        Resolved::Busy(45)
    );
    // A cached answer needs no budget.
    assert_eq!(
        hosts.resolve("h0.example.com", NOW + 15).await,
        Resolved::Unnamed
    );
    assert_eq!(hosts.resolve("www.example.com", NOW + 60).await, www(54));
}

#[tokio::test]
async fn a_full_cache_drops_expired_answers_first() {
    let hosts = CustomHosts::new(Names::of(&[]));
    for n in 0..MAX_HOSTS {
        hosts.remember(format!("h{n}.example.com"), None, NOW);
    }
    hosts.remember("new.example.com".into(), Some(ns(7)), NOW);
    assert!(
        hosts.cached("new.example.com", NOW).is_none(),
        "nothing expired"
    );
    hosts.remember("new.example.com".into(), Some(ns(7)), NOW + UNNAMED_SECS);
    assert_eq!(
        hosts
            .cached("new.example.com", NOW + UNNAMED_SECS)
            .and_then(|k| k.record),
        Some(ns(7))
    );
    assert_eq!(hosts.known.lock().unwrap().len(), 1);
}
