use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;

const NOW: u64 = 4_000_000_000;
const ROOT: &str = "https://routes.example.net/www";
const HOST: &str = "www.example.com";

/// [`Fetch`] that answers each URL from a table it can change, counting
/// its reads. A URL it does not hold answers 404.
#[derive(Debug, Default)]
struct Table {
    answers: Mutex<HashMap<String, Read>>,
    reads: AtomicUsize,
}

impl Table {
    fn set(&self, url: &str, read: Read) {
        self.answers.lock().unwrap().insert(url.to_owned(), read);
    }

    fn reads(&self) -> usize {
        self.reads.load(Ordering::SeqCst)
    }
}

impl Fetch for Arc<Table> {
    fn get(&self, url: String) -> ReadFuture {
        self.reads.fetch_add(1, Ordering::SeqCst);
        let read = self
            .answers
            .lock()
            .unwrap()
            .get(&url)
            .cloned()
            .unwrap_or(Read::Missing);
        Box::pin(async move { read })
    }
}

/// The route of `hash` with the `Cache-Control` `value`.
fn route(hash: [u8; 32], value: Option<&str>) -> Route {
    Route {
        hash,
        cache_control: value.map(|v| v.parse().unwrap()),
    }
}

/// A read that found `hash`, with no `Cache-Control`.
fn read(hash: [u8; 32]) -> Read {
    Read::Route(route(hash, None))
}

/// A lookup that answers `hash`, with no `Cache-Control`.
fn found(hash: [u8; 32]) -> Found {
    Found::Route(route(hash, None))
}

fn routes() -> (Arc<Table>, Routes) {
    let table = Arc::new(Table::default());
    (Arc::clone(&table), Routes::new(Arc::new(table)))
}

fn path(raw: &str) -> SourcePath {
    SourcePath::new(raw).unwrap()
}

#[tokio::test]
async fn the_header_sets_the_recheck_between_its_bounds() {
    for (value, recheck) in [
        (None, 300),
        (Some("public"), 300),
        (Some("no-cache"), 30),
        (Some("no-store, max-age=86400"), 30),
        (Some("max-age=soon"), 300),
        (Some("max-age=120"), 120),
        (Some("max-age=86400, s-maxage=60"), 60),
        (Some("s-maxage=86400, max-age=60"), 300),
        (Some("max-age=0"), 30),
        (Some("max-age=31536000, immutable"), 300),
    ] {
        let (table, routes) = routes();
        let p = path("a");
        let answer = route([1; 32], value);
        table.set(&format!("{ROOT}/a"), Read::Route(answer.clone()));
        for (at, reads) in [(0, 1), (recheck - 1, 1), (recheck, 2)] {
            assert_eq!(
                routes.lookup(ROOT, HOST, &p, NOW + at).await,
                Found::Route(answer.clone()),
                "{value:?} at {at}"
            );
            assert_eq!(table.reads(), reads, "{value:?} at {at}");
        }
    }
}

#[tokio::test]
async fn a_recheck_replaces_the_held_header() {
    let (table, routes) = routes();
    let url = format!("{ROOT}/a");
    let p = path("a");
    table.set(&url, Read::Route(route([1; 32], Some("max-age=60"))));
    routes.lookup(ROOT, HOST, &p, NOW).await;
    let changed = route([1; 32], Some("no-cache"));
    table.set(&url, Read::Route(changed.clone()));
    assert_eq!(
        routes.lookup(ROOT, HOST, &p, NOW + 60).await,
        Found::Route(changed)
    );
    table.set(&url, read([1; 32]));
    assert_eq!(
        routes.lookup(ROOT, HOST, &p, NOW + 360).await,
        found([1; 32])
    );
}

/// The read of a 200 answer with `headers` and a 32-byte body.
async fn read_of(headers: &[(&str, &[u8])]) -> Read {
    let mut answer = hyper::Response::builder();
    for (name, value) in headers {
        answer = answer.header(*name, *value);
    }
    let answer = answer.body(vec![7u8; 32]).unwrap();
    read_route(reqwest::Response::from(answer)).await
}

#[tokio::test]
async fn a_read_holds_a_usable_header_and_drops_any_other() {
    let long = "x".repeat(257);
    for (value, held) in [
        ("public, max-age=60".as_bytes(), Some("public, max-age=60")),
        (b"max-age=nonsense", Some("max-age=nonsense")),
        (long.as_bytes(), None),
        ("max-age=60, caf\u{e9}".as_bytes(), None),
    ] {
        assert_eq!(
            read_of(&[("cache-control", value)]).await,
            Read::Route(route([7; 32], held)),
            "the route is served whatever its header"
        );
    }
    assert_eq!(read_of(&[]).await, read([7; 32]));
    assert_eq!(
        read_of(&[("cache-control", b"public"), ("cache-control", b"no-cache")]).await,
        Read::Route(route([7; 32], Some("public, no-cache"))),
        "two fields are one list"
    );
}

#[tokio::test]
async fn a_route_is_read_once_until_its_recheck() {
    let (table, routes) = routes();
    table.set(&format!("{ROOT}/media/a.png"), read([1; 32]));
    let p = path("media/a.png");
    assert_eq!(routes.lookup(ROOT, HOST, &p, NOW).await, found([1; 32]));
    assert_eq!(
        routes.lookup(ROOT, HOST, &p, NOW + RECHECK_SECS - 1).await,
        found([1; 32])
    );
    assert_eq!(table.reads(), 1);
    // A changed route takes effect at the recheck.
    table.set(&format!("{ROOT}/media/a.png"), read([2; 32]));
    assert_eq!(
        routes.lookup(ROOT, HOST, &p, NOW + RECHECK_SECS).await,
        found([2; 32])
    );
    assert_eq!(table.reads(), 2);
}

#[tokio::test]
async fn a_removed_route_answers_missing_at_its_recheck() {
    let (table, routes) = routes();
    let url = format!("{ROOT}/a");
    table.set(&url, read([1; 32]));
    let p = path("a");
    routes.lookup(ROOT, HOST, &p, NOW).await;
    table.set(&url, Read::Missing);
    assert_eq!(
        routes.lookup(ROOT, HOST, &p, NOW + RECHECK_SECS).await,
        Found::Missing
    );
    assert_eq!(
        routes
            .lookup(ROOT, HOST, &p, NOW + RECHECK_SECS + MISSING_SECS - 1)
            .await,
        Found::Missing
    );
    assert_eq!(table.reads(), 2);
}

#[tokio::test]
async fn a_failed_read_keeps_a_held_route_and_retries_later() {
    let (table, routes) = routes();
    let url = format!("{ROOT}/a");
    table.set(&url, read([1; 32]));
    let p = path("a");
    routes.lookup(ROOT, HOST, &p, NOW).await;
    table.set(&url, Read::Fault);
    let later = NOW + RECHECK_SECS;
    assert_eq!(routes.lookup(ROOT, HOST, &p, later).await, found([1; 32]));
    assert_eq!(
        routes.lookup(ROOT, HOST, &p, later + RETRY_SECS - 1).await,
        found([1; 32])
    );
    assert_eq!(table.reads(), 2, "no read until the retry");
    routes.lookup(ROOT, HOST, &p, later + RETRY_SECS).await;
    assert_eq!(table.reads(), 3);
}

#[tokio::test]
async fn a_failed_read_with_no_held_route_is_a_fault() {
    let (table, routes) = routes();
    table.set(&format!("{ROOT}/a"), Read::Fault);
    assert_eq!(
        routes.lookup(ROOT, HOST, &path("a"), NOW).await,
        Found::Fault
    );
}

#[tokio::test]
async fn routes_are_held_by_host_and_path_not_by_url() {
    let (table, routes) = routes();
    table.set(&format!("{ROOT}/a"), read([1; 32]));
    let p = path("a");
    routes.lookup(ROOT, HOST, &p, NOW).await;
    // The routes root moved: the held route serves until its recheck.
    assert_eq!(
        routes
            .lookup("https://moved.example.net", HOST, &p, NOW + 1)
            .await,
        found([1; 32])
    );
    assert_eq!(table.reads(), 1);
    // Another host reads its own.
    assert_eq!(
        routes.lookup(ROOT, "other.example.com", &p, NOW).await,
        found([1; 32])
    );
    assert_eq!(table.reads(), 2);
}

#[test]
fn a_request_path_becomes_a_route_path() {
    for (raw, want) in [
        ("/media/a.png", Some("media/a.png")),
        ("/media/a%20b.png", Some("media/a b.png")),
        ("/caf%C3%A9.txt", Some("café.txt")),
        ("/", None),
        ("/dir/", None),
        ("/a//b", None),
        ("/a/../b", None),
        ("/.decdn/aa/x.meta", None),
        ("/a%2Fb", None),
    ] {
        assert_eq!(
            route_path(raw).as_ref().map(SourcePath::as_str),
            want,
            "{raw}"
        );
    }
}

#[test]
fn a_route_path_encodes_each_segment() {
    assert_eq!(encode_path("media/a b.png"), "media/a%20b.png");
    assert_eq!(encode_path("café.txt"), "caf%C3%A9.txt");
    assert_eq!(encode_path("a-b_c.d~e/f"), "a-b_c.d~e/f");
    assert_eq!(
        encode_path("photo+1.jpg"),
        "photo%2B1.jpg",
        "S3 reads + as a space"
    );
    assert_eq!(encode_path("a/b@c:d=e"), "a/b%40c%3Ad%3De");
    assert_eq!(encode_path("q?#%"), "q%3F%23%25");
}

#[tokio::test]
async fn missing_paths_never_push_a_route_out() {
    let table = Arc::new(Table::default());
    let routes = Routes::with_caps(Arc::new(Arc::clone(&table)), 2, 2);
    table.set(&format!("{ROOT}/a"), read([1; 32]));
    routes.lookup(ROOT, HOST, &path("a"), NOW).await;
    for i in 0..10 {
        let found = routes
            .lookup(ROOT, HOST, &path(&format!("made-up-{i}")), NOW)
            .await;
        assert_eq!(found, Found::Missing);
    }
    let reads = table.reads();
    assert_eq!(
        routes.lookup(ROOT, HOST, &path("a"), NOW + 1).await,
        found([1; 32])
    );
    assert_eq!(table.reads(), reads, "the route is still held");
}

#[tokio::test]
async fn a_full_route_cache_drops_its_oldest_route() {
    let table = Arc::new(Table::default());
    let routes = Routes::with_caps(Arc::new(Arc::clone(&table)), 2, 2);
    for name in ["a", "b", "c"] {
        table.set(&format!("{ROOT}/{name}"), read([1; 32]));
        routes.lookup(ROOT, HOST, &path(name), NOW).await;
    }
    let reads = table.reads();
    routes.lookup(ROOT, HOST, &path("c"), NOW).await;
    assert_eq!(table.reads(), reads, "the newest is held");
    routes.lookup(ROOT, HOST, &path("a"), NOW).await;
    assert_eq!(table.reads(), reads + 1, "the oldest was dropped");
}

/// The start of a minute, so a test can place reads inside one budget.
const MINUTE: u64 = NOW - NOW % 60;

/// Spend every recheck that `host` has in the minute at [`MINUTE`]: a route
/// past its maximum age whose reads fail is read on every request.
async fn spend_rechecks(table: &Table, routes: &Routes, host: &str) {
    let url = format!("{ROOT}/spender");
    let p = path("spender");
    table.set(&url, read([9; 32]));
    routes.lookup(ROOT, host, &p, MINUTE - MAX_AGE_SECS).await;
    table.set(&url, Read::Fault);
    let before = table.reads();
    for _ in 0..RECHECKS_PER_HOST_PER_MINUTE {
        assert_eq!(routes.lookup(ROOT, host, &p, MINUTE).await, Found::Fault);
    }
    let spent = u32::try_from(table.reads() - before).unwrap();
    assert_eq!(spent, RECHECKS_PER_HOST_PER_MINUTE);
}

#[tokio::test]
async fn made_up_paths_do_not_delay_a_removal() {
    let (table, routes) = routes();
    let url = format!("{ROOT}/held");
    let held = path("held");
    table.set(&url, read([1; 32]));
    routes
        .lookup(ROOT, HOST, &held, MINUTE - RECHECK_SECS)
        .await;
    table.set(&url, Read::Missing);
    for i in 0..READS_PER_HOST_PER_MINUTE {
        routes
            .lookup(ROOT, HOST, &path(&format!("p{i}")), MINUTE)
            .await;
    }
    assert_eq!(
        routes.lookup(ROOT, HOST, &path("one-more"), MINUTE).await,
        Found::Busy(60),
        "the first reads are spent"
    );
    assert_eq!(
        routes.lookup(ROOT, HOST, &held, MINUTE).await,
        Found::Missing
    );
}

#[tokio::test]
async fn rechecks_leave_the_first_reads_whole() {
    let (table, routes) = routes();
    spend_rechecks(&table, &routes, HOST).await;
    assert_eq!(
        routes.lookup(ROOT, HOST, &path("new"), MINUTE).await,
        Found::Missing
    );
}

#[tokio::test]
async fn a_spent_recheck_budget_serves_a_held_route_up_to_its_maximum_age() {
    let (table, routes) = routes();
    let (young, old) = (path("young"), path("old"));
    table.set(&format!("{ROOT}/young"), read([1; 32]));
    table.set(&format!("{ROOT}/old"), read([2; 32]));
    routes
        .lookup(ROOT, HOST, &young, MINUTE + 21 - MAX_AGE_SECS)
        .await;
    routes
        .lookup(ROOT, HOST, &old, MINUTE + 20 - MAX_AGE_SECS)
        .await;
    spend_rechecks(&table, &routes, HOST).await;
    let reads = table.reads();
    assert_eq!(
        routes.lookup(ROOT, HOST, &young, MINUTE + 20).await,
        found([1; 32])
    );
    assert_eq!(
        routes.lookup(ROOT, HOST, &old, MINUTE + 20).await,
        Found::Busy(40)
    );
    assert_eq!(table.reads(), reads, "neither is read");
    assert_eq!(
        routes.lookup(ROOT, HOST, &old, MINUTE + 60).await,
        found([2; 32]),
        "a new minute reads it again"
    );
}

#[tokio::test]
async fn a_failing_routes_root_serves_a_held_route_up_to_its_maximum_age() {
    let (table, routes) = routes();
    let url = format!("{ROOT}/a");
    let p = path("a");
    table.set(&url, read([1; 32]));
    routes.lookup(ROOT, HOST, &p, NOW).await;
    table.set(&url, Read::Fault);
    // This failed read's retry window runs past the maximum age.
    assert_eq!(
        routes.lookup(ROOT, HOST, &p, NOW + MAX_AGE_SECS - 1).await,
        found([1; 32])
    );
    assert_eq!(
        routes.lookup(ROOT, HOST, &p, NOW + MAX_AGE_SECS).await,
        Found::Fault
    );
    // The routes root answers again.
    table.set(&url, read([2; 32]));
    assert_eq!(
        routes.lookup(ROOT, HOST, &p, NOW + MAX_AGE_SECS + 1).await,
        found([2; 32])
    );
}

#[tokio::test]
async fn one_hosts_rechecks_leave_another_hosts_whole() {
    let (table, routes) = routes();
    let other = "other.example.com";
    let url = format!("{ROOT}/held");
    let held = path("held");
    table.set(&url, read([1; 32]));
    routes
        .lookup(ROOT, other, &held, MINUTE - RECHECK_SECS)
        .await;
    table.set(&url, Read::Missing);
    spend_rechecks(&table, &routes, HOST).await;
    assert_eq!(
        routes.lookup(ROOT, other, &held, MINUTE).await,
        Found::Missing
    );
}

/// [`Fetch`] whose reads each wait for the test to answer them, in the
/// order they were made.
#[derive(Debug, Default)]
struct Manual(Mutex<VecDeque<tokio::sync::oneshot::Sender<Read>>>);

impl Manual {
    /// Answer the oldest read still waiting.
    fn answer(&self, read: Read) {
        let waiting = self.0.lock().unwrap().pop_front().unwrap();
        waiting.send(read).unwrap();
    }
}

impl Fetch for Arc<Manual> {
    fn get(&self, _url: String) -> ReadFuture {
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.0.lock().unwrap().push_back(tx);
        Box::pin(async move { rx.await.unwrap() })
    }
}

#[tokio::test]
async fn a_failed_read_does_not_bring_back_a_route_removed_meanwhile() {
    let manual = Arc::new(Manual::default());
    let routes = Routes::new(Arc::new(Arc::clone(&manual)));
    let p = path("a");
    let (answer, ()) = tokio::join!(routes.lookup(ROOT, HOST, &p, NOW), async {
        manual.answer(read([1; 32]));
    });
    assert_eq!(answer, found([1; 32]));
    // Two rechecks overlap: one finds the route gone, then the other fails.
    let due = NOW + RECHECK_SECS;
    let (removed, failed, ()) = tokio::join!(
        biased;
        routes.lookup(ROOT, HOST, &p, due),
        routes.lookup(ROOT, HOST, &p, due),
        async {
            manual.answer(Read::Missing);
            tokio::task::yield_now().await;
            manual.answer(Read::Fault);
        }
    );
    assert_eq!(removed, Found::Missing);
    assert_eq!(failed, Found::Fault);
    assert_eq!(
        routes.lookup(ROOT, HOST, &p, due + 1).await,
        Found::Missing,
        "the route stays removed"
    );
}

#[tokio::test]
async fn each_host_reads_within_its_own_budget() {
    let (_table, routes) = routes();
    let minute = MINUTE;
    for i in 0..READS_PER_HOST_PER_MINUTE {
        routes
            .lookup(ROOT, HOST, &path(&format!("p{i}")), minute)
            .await;
    }
    assert_eq!(
        routes
            .lookup(ROOT, HOST, &path("one-more"), minute + 20)
            .await,
        Found::Busy(40)
    );
    assert_eq!(
        routes
            .lookup(ROOT, "other.example.com", &path("x"), minute + 20)
            .await,
        Found::Missing,
        "another host keeps its budget"
    );
    assert_eq!(
        routes
            .lookup(ROOT, HOST, &path("one-more"), minute + 60)
            .await,
        Found::Missing,
        "a new minute brings a new budget"
    );
}

#[tokio::test]
async fn a_status_reads_as_a_route_a_missing_path_or_a_fault() {
    decdn_common::tls::install_crypto_provider();
    let server = wiremock::MockServer::start().await;
    // [`Http::new`] reaches only HTTPS on a global address, so the test
    // reads the loopback server through a plain client.
    let http = Http(reqwest::Client::builder().no_proxy().build().unwrap());
    for (status, want) in [
        (200, Read::Route(route([7; 32], None))),
        (403, Read::Missing),
        (404, Read::Missing),
        (400, Read::Fault),
        (401, Read::Fault),
        (410, Read::Fault),
        (429, Read::Fault),
        (500, Read::Fault),
        (503, Read::Fault),
    ] {
        wiremock::Mock::given(wiremock::matchers::path(format!("/{status}")))
            .respond_with(wiremock::ResponseTemplate::new(status).set_body_bytes([7; 32]))
            .mount(&server)
            .await;
        let read = http.get(format!("{}/{status}", server.uri())).await;
        assert_eq!(read, want, "{status}");
    }
}

#[test]
fn only_global_addresses_are_reached() {
    for local in [
        "0.0.0.0",
        "127.0.0.1",
        "10.1.2.3",
        "172.16.0.1",
        "192.168.1.1",
        "169.254.169.254",
        "100.64.0.1",
        "192.0.0.8",
        "198.18.0.1",
        "203.0.113.5",
        "224.0.0.1",
        "255.255.255.255",
        "::",
        "::1",
        "fc00::1",
        "fe80::1",
        "ff02::1",
        "2001:db8::1",
        "::ffff:127.0.0.1",
    ] {
        assert!(!is_global(local.parse().unwrap()), "{local}");
    }
    for global in [
        "1.1.1.1",
        "93.184.216.34",
        "2606:4700::1111",
        "::ffff:1.1.1.1",
    ] {
        assert!(is_global(global.parse().unwrap()), "{global}");
    }
}
