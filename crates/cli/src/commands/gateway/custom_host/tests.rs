#![allow(clippy::unwrap_used, clippy::indexing_slicing)]

use std::sync::atomic::{AtomicUsize, Ordering};

use iroh::dns::NameserverConfig;

use super::*;

/// A minute boundary, so a test's lookups share one budget minute.
const NOW: u64 = 4_000_000_020;
const _: () = assert!(NOW.is_multiple_of(60));

/// [`Lookup`] over fixed records, counting its lookups. A name it does not
/// hold has no records.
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
        let found = self.records.get(&name).cloned().unwrap_or_default();
        Box::pin(async move { Ok(found) })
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

/// [`Lookup`] whose `n`th lookup, from 0, is `answer(n)`.
#[derive(Debug)]
struct Turns {
    answer: fn(usize) -> TxtFuture,
    lookups: AtomicUsize,
}

impl Turns {
    fn of(answer: fn(usize) -> TxtFuture) -> Arc<Self> {
        Arc::new(Self {
            answer,
            lookups: AtomicUsize::new(0),
        })
    }
}

impl Lookup for Turns {
    fn txt(&self, _name: String) -> TxtFuture {
        (self.answer)(self.lookups.fetch_add(1, Ordering::SeqCst))
    }
}

/// Spend `budget`'s `per_minute` lookups for the minute of `now`.
fn spend(budget: &Mutex<Lookups>, per_minute: u32, now: u64) {
    while take(budget, per_minute, now).is_ok() {}
}

#[tokio::test]
async fn strangers_cannot_spend_a_known_hosts_refresh() {
    let names = Names::of(&[("www.example.com", &["ns=54"])]);
    let hosts = CustomHosts::new(names.clone());
    assert_eq!(hosts.resolve("www.example.com", NOW).await, www(54));
    let expired = NOW + NAMED_SECS;
    for n in 0..LOOKUPS_PER_MINUTE {
        assert_eq!(
            hosts.resolve(&format!("h{n}.example.com"), expired).await,
            Resolved::Unnamed
        );
    }
    assert_eq!(
        hosts.resolve("one-more.example.com", expired).await,
        Resolved::Busy(60)
    );
    let before = names.lookups.load(Ordering::SeqCst);
    assert_eq!(hosts.resolve("www.example.com", expired).await, www(54));
    assert_eq!(names.lookups.load(Ordering::SeqCst), before + 1);
}

#[tokio::test]
async fn a_known_host_serves_its_expired_answer_when_refreshes_are_spent() {
    let names = Names::of(&[("www.example.com", &["ns=54"])]);
    let hosts = CustomHosts::new(names.clone());
    assert_eq!(hosts.resolve("www.example.com", NOW).await, www(54));
    let expired = NOW + NAMED_SECS;
    for now in [expired, expired + STALE_SECS - 1] {
        spend(&hosts.refreshes, REFRESHES_PER_MINUTE, now);
        assert_eq!(hosts.resolve("www.example.com", now).await, www(54));
        assert_eq!(names.lookups.load(Ordering::SeqCst), 1, "no lookup");
    }
    // Past its stale time it is unknown: the refreshes, whole again in this
    // minute, are not for it.
    let gone = expired + STALE_SECS;
    spend(&hosts.budget, LOOKUPS_PER_MINUTE, gone);
    assert_eq!(
        hosts.resolve("www.example.com", gone).await,
        Resolved::Busy(60)
    );
    assert_eq!(hosts.resolve("www.example.com", gone + 60).await, www(54));
    assert_eq!(names.lookups.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn one_refresh_runs_at_a_time_for_a_host() {
    // The second lookup never answers.
    let names = Turns::of(|n| {
        Box::pin(async move {
            if n == 1 {
                std::future::pending::<()>().await;
            }
            Ok(vec![if n == 0 { "ns=54" } else { "ns=55" }.to_owned()])
        })
    });
    let hosts = CustomHosts::new(names.clone());
    assert_eq!(hosts.resolve("www.example.com", NOW).await, www(54));
    let expired = NOW + NAMED_SECS;
    let mut refresh = Box::pin(hosts.resolve("www.example.com", expired));
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(refresh.as_mut().poll(&mut cx).is_pending());
    assert_eq!(names.lookups.load(Ordering::SeqCst), 2);

    let leased = expired + REFRESH_LEASE_SECS - 1;
    assert_eq!(hosts.resolve("www.example.com", leased).await, www(54));
    assert_eq!(names.lookups.load(Ordering::SeqCst), 2, "no second refresh");

    // A refresh that never answers holds the host only for its lease.
    drop(refresh);
    assert_eq!(hosts.resolve("www.example.com", leased + 1).await, www(55));
    assert_eq!(names.lookups.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn a_refresh_outlives_the_request_that_started_it() {
    // The second lookup answers on its second poll.
    let names = Turns::of(|n| {
        Box::pin(async move {
            if n == 1 {
                tokio::task::yield_now().await;
            }
            Ok(vec![if n == 0 { "ns=54" } else { "ns=55" }.to_owned()])
        })
    });
    let hosts = CustomHosts::new(names.clone());
    assert_eq!(hosts.resolve("www.example.com", NOW).await, www(54));
    let expired = NOW + NAMED_SECS;
    let mut refresh = Box::pin(hosts.resolve("www.example.com", expired));
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(refresh.as_mut().poll(&mut cx).is_pending());
    // The client disconnects.
    drop(refresh);
    for _ in 0..5 {
        tokio::task::yield_now().await;
    }
    assert_eq!(hosts.resolve("www.example.com", expired).await, www(55));
    assert_eq!(names.lookups.load(Ordering::SeqCst), 2);
}

#[tokio::test(start_paused = true)]
async fn a_lookup_ends_before_a_refresh_lease_does() {
    let hosts = CustomHosts::new(Turns::of(|_| Box::pin(std::future::pending())));
    let lease = Duration::from_secs(REFRESH_LEASE_SECS);
    let answer = tokio::time::timeout(lease, hosts.resolve("www.example.com", NOW)).await;
    assert_eq!(answer.unwrap(), Resolved::Unnamed);
}

#[tokio::test]
async fn a_host_refreshes_once_the_budget_is_whole_again() {
    let names = Names::of(&[("www.example.com", &["ns=54"])]);
    let hosts = CustomHosts::new(names.clone());
    assert_eq!(hosts.resolve("www.example.com", NOW).await, www(54));
    let expired = NOW + NAMED_SECS;
    spend(&hosts.refreshes, REFRESHES_PER_MINUTE, expired);
    assert_eq!(
        hosts.resolve("www.example.com", expired + 15).await,
        www(54)
    );
    assert_eq!(names.lookups.load(Ordering::SeqCst), 1);
    assert_eq!(
        hosts.resolve("www.example.com", expired + 60).await,
        www(54)
    );
    assert_eq!(names.lookups.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn an_answer_from_the_cache_spends_no_refresh() {
    // The third lookup never answers.
    let names = Turns::of(|n| {
        Box::pin(async move {
            if n == 2 {
                std::future::pending::<()>().await;
            }
            Ok(vec!["ns=54".to_owned()])
        })
    });
    let hosts = CustomHosts::new(names.clone());
    let expired = NOW + NAMED_SECS;
    hosts.resolve("other.example.com", NOW).await;
    hosts.resolve("fresh.example.com", expired).await;
    remember(
        &mut hosts.known.lock().unwrap(),
        "www.example.com".into(),
        Some(ns(54)),
        NOW,
    );
    let mut refresh = Box::pin(hosts.resolve("www.example.com", expired));
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(refresh.as_mut().poll(&mut cx).is_pending());
    // One host is fresh, and the other's refresh runs.
    for _ in 0..=REFRESHES_PER_MINUTE {
        hosts.resolve("fresh.example.com", expired).await;
        assert_eq!(hosts.resolve("www.example.com", expired).await, www(54));
    }
    let before = names.lookups.load(Ordering::SeqCst);
    hosts.resolve("other.example.com", expired).await;
    assert_eq!(names.lookups.load(Ordering::SeqCst), before + 1);
}

#[tokio::test]
async fn an_expired_unnamed_answer_takes_no_refresh() {
    let hosts = CustomHosts::new(Names::of(&[]));
    let unnamed = hosts.resolve("missing.example.com", NOW).await;
    assert_eq!(unnamed, Resolved::Unnamed);
    let expired = NOW + UNNAMED_SECS;
    spend(&hosts.budget, LOOKUPS_PER_MINUTE, expired);
    assert_eq!(
        hosts.resolve("missing.example.com", expired).await,
        Resolved::Busy(60)
    );
}

#[tokio::test]
async fn a_refresh_that_finds_no_record_unnames_the_host() {
    let names = Turns::of(|n| {
        Box::pin(async move {
            Ok(if n == 0 {
                vec!["ns=54".to_owned()]
            } else {
                Vec::new()
            })
        })
    });
    let hosts = CustomHosts::new(names.clone());
    assert_eq!(hosts.resolve("www.example.com", NOW).await, www(54));
    let expired = NOW + NAMED_SECS;
    for now in [expired, expired + 1, expired + UNNAMED_SECS] {
        assert_eq!(
            hosts.resolve("www.example.com", now).await,
            Resolved::Unnamed
        );
    }
    assert_eq!(names.lookups.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn a_failed_refresh_keeps_the_answer_and_waits_to_retry() {
    let names = Turns::of(|n| {
        Box::pin(async move {
            anyhow::ensure!(n == 0, "the nameserver does not answer");
            Ok(vec!["ns=54".to_owned()])
        })
    });
    let hosts = CustomHosts::new(names.clone());
    assert_eq!(hosts.resolve("www.example.com", NOW).await, www(54));
    let expired = NOW + NAMED_SECS;
    for (now, lookups) in [
        (expired, 2),
        (expired + REFRESH_RETRY_SECS - 1, 2),
        (expired + REFRESH_RETRY_SECS, 3),
    ] {
        assert_eq!(hosts.resolve("www.example.com", now).await, www(54));
        assert_eq!(names.lookups.load(Ordering::SeqCst), lookups);
    }
    assert_eq!(
        hosts.resolve("www.example.com", expired + STALE_SECS).await,
        Resolved::Unnamed,
        "a failure does not extend the stale time"
    );
}

#[tokio::test]
async fn a_refresh_that_panics_serves_the_expired_answer() {
    let hosts = CustomHosts::new(Turns::of(|n| {
        Box::pin(async move { Ok(vec![(n == 0).then(|| "ns=54".to_owned()).unwrap()]) })
    }));
    assert_eq!(hosts.resolve("www.example.com", NOW).await, www(54));
    assert_eq!(
        hosts.resolve("www.example.com", NOW + NAMED_SECS).await,
        www(54)
    );
}

#[tokio::test(start_paused = true)]
async fn a_failed_lookup_does_not_replace_another_requests_answer() {
    // The first lookup never answers.
    let hosts = CustomHosts::new(Turns::of(|n| {
        Box::pin(async move {
            if n == 0 {
                std::future::pending::<()>().await;
            }
            Ok(vec!["ns=54".to_owned()])
        })
    }));
    let answers = tokio::join!(
        hosts.resolve("www.example.com", NOW),
        hosts.resolve("www.example.com", NOW)
    );
    assert_eq!(answers, (www(54), www(54)));
    assert_eq!(hosts.resolve("www.example.com", NOW + 4).await, www(54));
}

/// A nameserver that answers every query with `rcode` and no records.
async fn nameserver(rcode: u8) -> std::net::SocketAddr {
    let socket = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let addr = socket.local_addr().unwrap();
    tokio::spawn(async move {
        let mut buf = [0u8; 1500];
        while let Ok((len, from)) = socket.recv_from(&mut buf).await {
            // The 12-byte header, then the one question: its name, up to the
            // zero label, and 4 bytes of type and class.
            let name = buf[12..len].iter().position(|&b| b == 0).unwrap();
            let mut answer = buf[..12 + name + 1 + 4].to_vec();
            answer[2] |= 0x80;
            answer[3] = 0x80 | rcode;
            // One question and no records of any kind.
            answer[4..12].copy_from_slice(&[0, 1, 0, 0, 0, 0, 0, 0]);
            socket.send_to(&answer, from).await.unwrap();
        }
    });
    addr
}

#[tokio::test]
async fn dns_tells_a_missing_record_from_a_fault() {
    const NO_ERROR: u8 = 0;
    const SERVER_FAILURE: u8 = 2;
    const NAME_ERROR: u8 = 3;
    let txt = async |rcode| {
        let addr = nameserver(rcode).await;
        let server = NameserverConfig::udp(addr.ip()).with_port(addr.port());
        // Without this, a server failure goes on to public resolvers.
        let resolver = iroh::dns::DnsResolver::builder()
            .add_nameserver_config(server)
            .disable_fallback()
            .build();
        Dns(resolver).txt("_decdn.www.example.com".to_owned()).await
    };
    assert_eq!(txt(NO_ERROR).await.unwrap(), Vec::<String>::new());
    assert_eq!(txt(NAME_ERROR).await.unwrap(), Vec::<String>::new());
    assert!(txt(SERVER_FAILURE).await.is_err());
}

#[tokio::test]
async fn a_full_cache_drops_answers_that_cannot_serve_first() {
    let hosts = CustomHosts::new(Names::of(&[]));
    let kept = |name: &str| hosts.known.lock().unwrap().contains_key(name);
    let later = NOW + UNNAMED_SECS;
    // At `later`, one named answer is in the last second of its stale time
    // and one is just past it.
    let stale = later - NAMED_SECS - STALE_SECS + 1;
    remember(
        &mut hosts.known.lock().unwrap(),
        "stale.example.com".into(),
        Some(ns(5)),
        stale,
    );
    remember(
        &mut hosts.known.lock().unwrap(),
        "gone.example.com".into(),
        Some(ns(6)),
        stale - 1,
    );
    for n in 2..MAX_HOSTS {
        remember(
            &mut hosts.known.lock().unwrap(),
            format!("h{n}.example.com"),
            None,
            NOW,
        );
    }
    remember(
        &mut hosts.known.lock().unwrap(),
        "new.example.com".into(),
        Some(ns(7)),
        NOW,
    );
    assert!(!kept("new.example.com"), "every answer can still serve");
    remember(
        &mut hosts.known.lock().unwrap(),
        "new.example.com".into(),
        Some(ns(7)),
        later,
    );
    assert!(kept("new.example.com"));
    assert!(kept("stale.example.com"), "it can still serve");
    assert!(!kept("gone.example.com"));
    assert_eq!(hosts.known.lock().unwrap().len(), 2);
}
