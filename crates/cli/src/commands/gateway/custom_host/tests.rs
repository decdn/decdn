#![allow(clippy::unwrap_used, clippy::indexing_slicing)]

use std::sync::atomic::{AtomicUsize, Ordering};

use iroh::dns::NameserverConfig;

use super::*;
use crate::logging::test_support::CapturedLog;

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

/// What `host`, which no held capability names, resolves to at `now`.
async fn find(hosts: &CustomHosts, host: &str, now: u64) -> Resolved {
    hosts.resolve(host, now, |_| false).await
}

/// What `host`, which a held capability names, resolves to at `now`.
async fn find_backed(hosts: &CustomHosts, host: &str, now: u64) -> Resolved {
    hosts.resolve(host, now, |_| true).await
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
    assert_eq!(find(&hosts, "www.example.com", NOW).await, www(54));
    assert_eq!(
        find(&hosts, "WWW.example.com:443", NOW + NAMED_SECS - 1).await,
        www(54)
    );
    assert_eq!(names.lookups.load(Ordering::SeqCst), 1);
    assert_eq!(
        find(&hosts, "www.example.com", NOW + NAMED_SECS).await,
        www(54)
    );
    assert_eq!(names.lookups.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn a_host_with_no_record_is_kept_unnamed_for_less_time() {
    let names = Names::of(&[("other.example.com", &["v=spf1 -all"])]);
    let hosts = CustomHosts::new(names.clone());
    for host in ["missing.example.com", "other.example.com"] {
        assert_eq!(find(&hosts, host, NOW).await, Resolved::Unnamed, "{host}");
        assert_eq!(
            find(&hosts, host, NOW + UNNAMED_SECS - 1).await,
            Resolved::Unnamed
        );
    }
    assert_eq!(names.lookups.load(Ordering::SeqCst), 2);
    find(&hosts, "missing.example.com", NOW + UNNAMED_SECS).await;
    assert_eq!(names.lookups.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn a_failed_lookup_is_kept_as_unnamed() {
    let names =
        Turns::of(|_| Box::pin(async { Err(anyhow::anyhow!("the nameserver does not answer")) }));
    let hosts = CustomHosts::new(names.clone());
    for (now, lookups) in [
        (NOW, 1),
        (NOW + UNNAMED_SECS - 1, 1),
        (NOW + UNNAMED_SECS, 2),
    ] {
        assert_eq!(
            find(&hosts, "www.example.com", now).await,
            Resolved::Unnamed
        );
        assert_eq!(names.lookups.load(Ordering::SeqCst), lookups);
    }
}

#[tokio::test]
async fn a_name_that_cannot_be_looked_up_costs_no_lookup() {
    let names = Names::of(&[]);
    let hosts = CustomHosts::new(names.clone());
    for host in ["localhost", "10.0.0.1", "[::1]"] {
        assert_eq!(find(&hosts, host, NOW).await, Resolved::Unnamed, "{host}");
    }
    assert_eq!(names.lookups.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn lookups_past_the_budget_wait_for_the_next_minute() {
    let names = Names::of(&[("www.example.com", &["ns=54"])]);
    let hosts = CustomHosts::new(names.clone());
    for n in 0..LOOKUPS_PER_MINUTE {
        assert_eq!(
            find(&hosts, &format!("h{n}.example.com"), NOW).await,
            Resolved::Unnamed
        );
    }
    assert_eq!(
        find(&hosts, "www.example.com", NOW + 15).await,
        Resolved::Busy(45)
    );
    // A cached answer needs no budget.
    assert_eq!(
        find(&hosts, "h0.example.com", NOW + 15).await,
        Resolved::Unnamed
    );
    assert_eq!(find(&hosts, "www.example.com", NOW + 60).await, www(54));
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

/// Poll `request` once: it starts its lookup, and has no answer yet.
fn start(request: Pin<&mut impl Future<Output = Resolved>>) {
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(request.poll(&mut cx).is_pending());
}

/// Spend `budget`'s lookups for the minute of `now`.
fn spend(budget: &Budget, now: u64) {
    while budget.take(now).is_ok() {}
}

#[tokio::test]
async fn strangers_cannot_spend_a_known_hosts_refresh() {
    let names = Names::of(&[("www.example.com", &["ns=54"])]);
    let hosts = CustomHosts::new(names.clone());
    assert_eq!(find(&hosts, "www.example.com", NOW).await, www(54));
    let expired = NOW + NAMED_SECS;
    for n in 0..LOOKUPS_PER_MINUTE {
        assert_eq!(
            find(&hosts, &format!("h{n}.example.com"), expired).await,
            Resolved::Unnamed
        );
    }
    assert_eq!(
        find(&hosts, "one-more.example.com", expired).await,
        Resolved::Busy(60)
    );
    let before = names.lookups.load(Ordering::SeqCst);
    assert_eq!(find(&hosts, "www.example.com", expired).await, www(54));
    assert_eq!(names.lookups.load(Ordering::SeqCst), before + 1);
}

#[tokio::test]
async fn a_known_host_serves_its_expired_answer_when_refreshes_are_spent() {
    let names = Names::of(&[("www.example.com", &["ns=54"])]);
    let hosts = CustomHosts::new(names.clone());
    assert_eq!(find(&hosts, "www.example.com", NOW).await, www(54));
    let expired = NOW + NAMED_SECS;
    for now in [expired, expired + STALE_SECS - 1] {
        spend(&hosts.refreshes, now);
        assert_eq!(find(&hosts, "www.example.com", now).await, www(54));
        assert_eq!(names.lookups.load(Ordering::SeqCst), 1, "no lookup");
    }
    // Past its stale time it is unknown: the refreshes, whole again in this
    // minute, are not for it.
    let gone = expired + STALE_SECS;
    spend(&hosts.budget, gone);
    assert_eq!(
        find(&hosts, "www.example.com", gone).await,
        Resolved::Busy(60)
    );
    assert_eq!(find(&hosts, "www.example.com", gone + 60).await, www(54));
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
    assert_eq!(find(&hosts, "www.example.com", NOW).await, www(54));
    let expired = NOW + NAMED_SECS;
    let mut refresh = Box::pin(find(&hosts, "www.example.com", expired));
    start(refresh.as_mut());
    assert_eq!(names.lookups.load(Ordering::SeqCst), 2);

    let leased = expired + REFRESH_LEASE_SECS - 1;
    assert_eq!(find(&hosts, "www.example.com", leased).await, www(54));
    assert_eq!(names.lookups.load(Ordering::SeqCst), 2, "no second refresh");

    // A refresh with no result yet holds the host only for its lease.
    drop(refresh);
    assert_eq!(find(&hosts, "www.example.com", leased + 1).await, www(55));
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
    assert_eq!(find(&hosts, "www.example.com", NOW).await, www(54));
    let expired = NOW + NAMED_SECS;
    let mut refresh = Box::pin(find(&hosts, "www.example.com", expired));
    start(refresh.as_mut());
    // The client disconnects.
    drop(refresh);
    for _ in 0..5 {
        tokio::task::yield_now().await;
    }
    assert_eq!(find(&hosts, "www.example.com", expired).await, www(55));
    assert_eq!(names.lookups.load(Ordering::SeqCst), 2);
}

#[tokio::test(start_paused = true)]
async fn a_lookup_ends_before_a_refresh_lease_does() {
    let hosts = CustomHosts::new(Turns::of(|_| Box::pin(std::future::pending())));
    let lease = Duration::from_secs(REFRESH_LEASE_SECS);
    let answer = tokio::time::timeout(lease, find(&hosts, "www.example.com", NOW)).await;
    assert_eq!(answer.unwrap(), Resolved::Unnamed);
}

#[tokio::test]
async fn a_host_refreshes_once_the_budget_is_whole_again() {
    let names = Names::of(&[("www.example.com", &["ns=54"])]);
    let hosts = CustomHosts::new(names.clone());
    assert_eq!(find(&hosts, "www.example.com", NOW).await, www(54));
    let expired = NOW + NAMED_SECS;
    spend(&hosts.refreshes, expired);
    assert_eq!(find(&hosts, "www.example.com", expired + 15).await, www(54));
    assert_eq!(names.lookups.load(Ordering::SeqCst), 1);
    assert_eq!(find(&hosts, "www.example.com", expired + 60).await, www(54));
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
    find(&hosts, "other.example.com", NOW).await;
    find(&hosts, "fresh.example.com", expired).await;
    remember(
        &mut hosts.known.lock().unwrap(),
        "www.example.com".into(),
        Some(ns(54)),
        NOW,
        false,
    );
    let mut refresh = Box::pin(find(&hosts, "www.example.com", expired));
    start(refresh.as_mut());
    // One host is fresh, and the other's refresh runs.
    for _ in 0..=REFRESHES_PER_MINUTE {
        find(&hosts, "fresh.example.com", expired).await;
        assert_eq!(find(&hosts, "www.example.com", expired).await, www(54));
    }
    let before = names.lookups.load(Ordering::SeqCst);
    find(&hosts, "other.example.com", expired).await;
    assert_eq!(names.lookups.load(Ordering::SeqCst), before + 1);
}

#[tokio::test]
async fn an_expired_unnamed_answer_takes_no_refresh() {
    let hosts = CustomHosts::new(Names::of(&[]));
    let unnamed = find(&hosts, "missing.example.com", NOW).await;
    assert_eq!(unnamed, Resolved::Unnamed);
    let expired = NOW + UNNAMED_SECS;
    spend(&hosts.budget, expired);
    assert_eq!(
        find(&hosts, "missing.example.com", expired).await,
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
    assert_eq!(find(&hosts, "www.example.com", NOW).await, www(54));
    let expired = NOW + NAMED_SECS;
    for now in [expired, expired + 1, expired + UNNAMED_SECS] {
        assert_eq!(
            find(&hosts, "www.example.com", now).await,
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
    assert_eq!(find(&hosts, "www.example.com", NOW).await, www(54));
    let expired = NOW + NAMED_SECS;
    for (now, lookups) in [
        (expired, 2),
        (expired + REFRESH_RETRY_SECS - 1, 2),
        (expired + REFRESH_RETRY_SECS, 3),
    ] {
        assert_eq!(find(&hosts, "www.example.com", now).await, www(54));
        assert_eq!(names.lookups.load(Ordering::SeqCst), lookups);
    }
    assert_eq!(
        find(&hosts, "www.example.com", expired + STALE_SECS).await,
        Resolved::Unnamed,
        "a failure does not extend the stale time"
    );
}

#[tokio::test]
async fn a_refresh_that_panics_serves_the_expired_answer() {
    let hosts = CustomHosts::new(Turns::of(|n| {
        Box::pin(async move { Ok(vec![(n == 0).then(|| "ns=54".to_owned()).unwrap()]) })
    }));
    assert_eq!(find(&hosts, "www.example.com", NOW).await, www(54));
    assert_eq!(
        find(&hosts, "www.example.com", NOW + NAMED_SECS).await,
        www(54)
    );
}

#[tokio::test(start_paused = true)]
async fn a_failed_lookup_does_not_replace_another_requests_answer() {
    // The first lookup never answers.
    let names = Turns::of(|n| {
        Box::pin(async move {
            if n == 0 {
                std::future::pending::<()>().await;
            }
            Ok(vec!["ns=54".to_owned()])
        })
    });
    let hosts = CustomHosts::new(names.clone());
    let answers = tokio::join!(
        find(&hosts, "www.example.com", NOW),
        find(&hosts, "www.example.com", NOW)
    );
    assert_eq!(answers, (www(54), www(54)));
    let fresh = NOW + NAMED_SECS - 1;
    assert_eq!(find(&hosts, "www.example.com", fresh).await, www(54));
    assert_eq!(names.lookups.load(Ordering::SeqCst), 2, "still fresh");
}

/// The lines of `log` that hold `text`.
fn lines(log: &CapturedLog, text: &str) -> Vec<String> {
    let held = log.text();
    let found = held.lines().filter(|line| line.contains(text));
    found.map(str::to_owned).collect()
}

#[tokio::test]
async fn a_warning_tells_when_a_failing_host_stops_serving() {
    let log = CapturedLog::default();
    let _guard = log.install();
    let hosts = CustomHosts::new(Turns::of(|n| {
        Box::pin(async move {
            anyhow::ensure!(n == 0, "the nameserver does not answer");
            Ok(vec!["ns=54".to_owned()])
        })
    }));
    let gone = NOW + NAMED_SECS + STALE_SECS;
    for now in [NOW, gone, gone + UNNAMED_SECS] {
        find(&hosts, "www.example.com", now).await;
    }
    find(&hosts, "stranger.example.com", NOW).await;
    let stopped = lines(&log, "too old to serve");
    assert_eq!(stopped.len(), 1, "once for each outage: {stopped:?}");
    assert!(stopped[0].contains(" WARN "), "{stopped:?}");
    assert!(stopped[0].contains("www.example.com"), "{stopped:?}");
}

#[tokio::test]
async fn a_log_line_tells_when_a_host_loses_its_record() {
    let log = CapturedLog::default();
    let _guard = log.install();
    let hosts = CustomHosts::new(Turns::of(|n| {
        Box::pin(async move { Ok(vec![if n == 0 { "ns=54" } else { "ns=x" }.to_owned()]) })
    }));
    for now in [NOW, NOW + NAMED_SECS, NOW + NAMED_SECS + UNNAMED_SECS] {
        find(&hosts, "www.example.com", now).await;
    }
    find(&hosts, "stranger.example.com", NOW).await;
    let lost = lines(&log, "no longer names a namespace");
    assert_eq!(lost.len(), 1, "{lost:?}");
    assert!(lost[0].contains(" INFO "), "{lost:?}");
    assert!(lost[0].contains("www.example.com"), "{lost:?}");
    assert!(lost[0].contains("records=1"), "{lost:?}");
}

#[tokio::test]
async fn a_spent_budget_warns_once_a_minute() {
    let log = CapturedLog::default();
    let _guard = log.install();
    let hosts = CustomHosts::new(Names::of(&[
        ("a.example.com", &["ns=1"]),
        ("b.example.com", &["ns=2"]),
    ]));
    find(&hosts, "a.example.com", NOW).await;
    find(&hosts, "b.example.com", NOW).await;
    for now in [NOW + NAMED_SECS, NOW + NAMED_SECS + 60] {
        spend(&hosts.budget, now);
        spend(&hosts.refreshes, now);
        for host in ["a", "b", "c", "d"] {
            find(&hosts, &format!("{host}.example.com"), now).await;
        }
    }
    for text in ["custom host refreshes", "lookups of unknown hosts"] {
        let spent = lines(&log, text);
        assert_eq!(spent.len(), 2, "one for each minute: {spent:?}");
        assert!(spent[0].contains(" WARN "), "{spent:?}");
    }
}

/// A nameserver that answers every query with `rcode`, and one TXT record
/// made of `strings` when there are any.
async fn nameserver(rcode: u8, strings: &'static [&'static str]) -> std::net::SocketAddr {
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
            // One question, and no records of any kind yet.
            answer[4..12].copy_from_slice(&[0, 1, 0, 0, 0, 0, 0, 0]);
            if !strings.is_empty() {
                answer[7] = 1;
                let data: Vec<u8> = strings
                    .iter()
                    .flat_map(|s| std::iter::once(u8::try_from(s.len()).unwrap()).chain(s.bytes()))
                    .collect();
                // The question's name, type TXT, class IN, a TTL of 60 seconds.
                answer.extend([0xc0, 12, 0, 16, 0, 1, 0, 0, 0, 60]);
                answer.extend(u16::try_from(data.len()).unwrap().to_be_bytes());
                answer.extend(data);
            }
            socket.send_to(&answer, from).await.unwrap();
        }
    });
    addr
}

#[tokio::test]
async fn dns_tells_a_record_from_none_and_from_a_fault() {
    const NO_ERROR: u8 = 0;
    const SERVER_FAILURE: u8 = 2;
    const NAME_ERROR: u8 = 3;
    let txt = async |rcode, strings| {
        let addr = nameserver(rcode, strings).await;
        let server = NameserverConfig::udp(addr.ip()).with_port(addr.port());
        // Without this, a server failure goes on to public resolvers.
        let resolver = iroh::dns::DnsResolver::builder()
            .add_nameserver_config(server)
            .disable_fallback()
            .build();
        Dns(resolver).txt("_decdn.www.example.com".to_owned()).await
    };
    assert_eq!(
        txt(NO_ERROR, &["ns=54 routes=", "https://routes.example.net"])
            .await
            .unwrap(),
        ["ns=54 routes=https://routes.example.net"],
        "a record's strings are joined"
    );
    assert_eq!(txt(NO_ERROR, &[]).await.unwrap(), Vec::<String>::new());
    assert_eq!(txt(NAME_ERROR, &[]).await.unwrap(), Vec::<String>::new());
    assert!(txt(SERVER_FAILURE, &[]).await.is_err());
}

#[tokio::test]
async fn a_full_cache_drops_answers_that_cannot_serve_first() {
    let hosts = CustomHosts::new(Names::of(&[]));
    let kept = |name: &str| {
        let known = &hosts.known.lock().unwrap().by_name;
        known.get(name).map(|k| k.record.clone())
    };
    let keep = |name: &str, record, now| {
        remember(
            &mut hosts.known.lock().unwrap(),
            name.to_owned(),
            record,
            now,
            false,
        );
    };
    let later = NOW + UNNAMED_SECS;
    // At `later`, one named answer is in the last second of its stale time
    // and one is just past it.
    let stale = later - NAMED_SECS - STALE_SECS + 1;
    keep("stale.example.com", Some(ns(5)), stale);
    keep("gone.example.com", Some(ns(6)), stale - 1);
    for n in 2..MAX_HOSTS {
        keep(&format!("h{n}.example.com"), None, NOW);
    }
    keep("new.example.com", Some(ns(7)), NOW);
    assert_eq!(
        kept("new.example.com"),
        None,
        "every answer can still serve"
    );
    keep("stale.example.com", Some(ns(8)), stale);
    assert_eq!(
        kept("stale.example.com"),
        Some(Some(ns(8))),
        "a full cache replaces a held name's answer"
    );
    keep("new.example.com", Some(ns(7)), later);
    assert_eq!(kept("new.example.com"), Some(Some(ns(7))));
    assert!(kept("stale.example.com").is_some(), "it can still serve");
    assert_eq!(kept("gone.example.com"), None);
    assert_eq!(hosts.known.lock().unwrap().by_name.len(), 2);
}

/// A host that a held capability names resolves and refreshes with both
/// budgets spent, and takes nothing from either.
#[tokio::test]
async fn a_backed_host_takes_from_no_budget() {
    let names = Names::of(&[("www.example.com", &["ns=54"])]);
    let hosts = CustomHosts::new(names.clone());
    let asked = |now| hosts.resolve("WWW.example.com:443", now, |name| name == "www.example.com");
    spend(&hosts.budget, NOW);
    assert_eq!(
        find(&hosts, "www.example.com", NOW).await,
        Resolved::Busy(60)
    );
    assert_eq!(asked(NOW).await, www(54));
    let expired = NOW + NAMED_SECS;
    spend(&hosts.refreshes, expired);
    assert_eq!(asked(expired).await, www(54));
    assert_eq!(names.lookups.load(Ordering::SeqCst), 2, "a refresh");
    let gone = expired + NAMED_SECS + STALE_SECS;
    assert_eq!(asked(gone).await, www(54));
    for budget in [&hosts.budget, &hosts.refreshes] {
        for _ in 0..budget.per_minute {
            assert_eq!(budget.take(gone), Ok(()));
        }
    }
}

/// Requests for a backed host that arrive together share one lookup, and a
/// client that disconnects leaves it running for the others.
#[tokio::test]
async fn one_first_lookup_runs_at_a_time_for_a_backed_host() {
    // Every lookup answers on its third poll.
    let names = Turns::of(|_| {
        Box::pin(async {
            tokio::task::yield_now().await;
            tokio::task::yield_now().await;
            Ok(vec!["ns=54".to_owned()])
        })
    });
    let hosts = CustomHosts::new(names.clone());
    let mut gone = Box::pin(find_backed(&hosts, "www.example.com", NOW));
    start(gone.as_mut());
    drop(gone);
    let answers = tokio::join!(
        find_backed(&hosts, "www.example.com", NOW),
        find_backed(&hosts, "www.example.com", NOW)
    );
    assert_eq!(answers, (www(54), www(54)));
    assert_eq!(names.lookups.load(Ordering::SeqCst), 1);
}

/// A backed host whose lookup fails waits as long as any other before the
/// next one.
#[tokio::test]
async fn a_failed_lookup_of_a_backed_host_is_kept() {
    let names =
        Turns::of(|_| Box::pin(async { Err(anyhow::anyhow!("the nameserver does not answer")) }));
    let hosts = CustomHosts::new(names.clone());
    for (now, lookups) in [
        (NOW, 1),
        (NOW + UNNAMED_SECS - 1, 1),
        (NOW + UNNAMED_SECS, 2),
    ] {
        assert_eq!(
            find_backed(&hosts, "www.example.com", now).await,
            Resolved::Unnamed
        );
        assert_eq!(names.lookups.load(Ordering::SeqCst), lookups);
    }
}

/// A cache full of other hosts' answers still keeps a backed host's, and a
/// backed host's answer takes no other host's place.
#[tokio::test]
async fn a_full_cache_still_keeps_a_backed_hosts_answer() {
    let names = Names::of(&[("www.example.com", &["ns=54"])]);
    let hosts = CustomHosts::new(names.clone());
    let keep = |name: String| {
        let mut known = hosts.known.lock().unwrap();
        remember(&mut known, name, None, NOW, false);
    };
    for n in 1..MAX_HOSTS {
        keep(format!("h{n}.example.com"));
    }
    for _ in 0..2 {
        assert_eq!(find_backed(&hosts, "www.example.com", NOW).await, www(54));
    }
    assert_eq!(names.lookups.load(Ordering::SeqCst), 1);
    keep("last.example.com".to_owned());
    keep("past.example.com".to_owned());
    for n in 0..2 {
        find_backed(&hosts, &format!("b{n}.example.com"), NOW).await;
    }
    let known = &hosts.known.lock().unwrap().by_name;
    assert!(known.contains_key("last.example.com"), "one place was left");
    assert!(!known.contains_key("past.example.com"), "none was left");
    assert!(known.contains_key("b0.example.com"));
    assert!(known.contains_key("b1.example.com"));
}

/// A backed host's refresh that is still out when its stale time ends is the
/// one lookup of the name: a request that comes then waits for it.
#[tokio::test]
async fn a_backed_hosts_refresh_and_first_lookup_take_turns() {
    // Every lookup but the first answers on its third poll.
    let names = Turns::of(|n| {
        Box::pin(async move {
            if n > 0 {
                tokio::task::yield_now().await;
                tokio::task::yield_now().await;
            }
            Ok(vec![if n == 0 { "ns=54" } else { "ns=55" }.to_owned()])
        })
    });
    let hosts = CustomHosts::new(names.clone());
    assert_eq!(find_backed(&hosts, "www.example.com", NOW).await, www(54));
    let gone = NOW + NAMED_SECS + STALE_SECS;
    let mut refresh = Box::pin(find_backed(&hosts, "www.example.com", gone - 1));
    start(refresh.as_mut());
    let answers = tokio::join!(refresh, find_backed(&hosts, "www.example.com", gone));
    assert_eq!(answers, (www(55), www(55)));
    assert_eq!(names.lookups.load(Ordering::SeqCst), 2);
}

/// Backed answers past the cache's size walk it once per interval, and those
/// that can no longer serve are gone after the next walk.
#[test]
fn backed_answers_walk_a_full_cache_once_per_interval() {
    let mut answers = Answers::default();
    let mut keep = |name: String, now| {
        remember(&mut answers, name, None, now, true);
        (answers.swept, answers.by_name.len())
    };
    for n in 0..MAX_HOSTS {
        assert_eq!(keep(format!("h{n}.example.com"), NOW), (0, n + 1));
    }
    assert_eq!(
        keep("a.example.com".to_owned(), NOW + 1),
        (NOW + 1, MAX_HOSTS + 1)
    );
    // The first answers expire here, and the walk is not due yet.
    let expired = NOW + UNNAMED_SECS;
    assert_eq!(
        keep("b.example.com".to_owned(), expired),
        (NOW + 1, MAX_HOSTS + 2)
    );
    assert_eq!(
        keep("c.example.com".to_owned(), expired + 1),
        (expired + 1, 2)
    );
}
