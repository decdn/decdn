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
            .copied()
            .unwrap_or(Read::Missing);
        Box::pin(async move { read })
    }
}

fn routes() -> (Arc<Table>, Routes) {
    let table = Arc::new(Table::default());
    (Arc::clone(&table), Routes::new(Arc::new(table)))
}

fn path(raw: &str) -> SourcePath {
    SourcePath::new(raw).unwrap()
}

#[tokio::test]
async fn a_route_is_read_once_until_its_recheck() {
    let (table, routes) = routes();
    table.set(&format!("{ROOT}/media/a.png"), Read::Hash([1; 32]));
    let p = path("media/a.png");
    assert_eq!(
        routes.lookup(ROOT, HOST, &p, NOW).await,
        Found::Hash([1; 32])
    );
    assert_eq!(
        routes.lookup(ROOT, HOST, &p, NOW + RECHECK_SECS - 1).await,
        Found::Hash([1; 32])
    );
    assert_eq!(table.reads(), 1);
    // A changed route takes effect at the recheck.
    table.set(&format!("{ROOT}/media/a.png"), Read::Hash([2; 32]));
    assert_eq!(
        routes.lookup(ROOT, HOST, &p, NOW + RECHECK_SECS).await,
        Found::Hash([2; 32])
    );
    assert_eq!(table.reads(), 2);
}

#[tokio::test]
async fn a_removed_route_answers_missing_at_its_recheck() {
    let (table, routes) = routes();
    let url = format!("{ROOT}/a");
    table.set(&url, Read::Hash([1; 32]));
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
    table.set(&url, Read::Hash([1; 32]));
    let p = path("a");
    routes.lookup(ROOT, HOST, &p, NOW).await;
    table.set(&url, Read::Fault);
    let later = NOW + RECHECK_SECS;
    assert_eq!(
        routes.lookup(ROOT, HOST, &p, later).await,
        Found::Hash([1; 32])
    );
    assert_eq!(
        routes.lookup(ROOT, HOST, &p, later + RETRY_SECS - 1).await,
        Found::Hash([1; 32])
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
    table.set(&format!("{ROOT}/a"), Read::Hash([1; 32]));
    let p = path("a");
    routes.lookup(ROOT, HOST, &p, NOW).await;
    // The routes root moved: the held route serves until its recheck.
    assert_eq!(
        routes
            .lookup("https://moved.example.net", HOST, &p, NOW + 1)
            .await,
        Found::Hash([1; 32])
    );
    assert_eq!(table.reads(), 1);
    // Another host reads its own.
    assert_eq!(
        routes.lookup(ROOT, "other.example.com", &p, NOW).await,
        Found::Hash([1; 32])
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
    table.set(&format!("{ROOT}/a"), Read::Hash([1; 32]));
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
        Found::Hash([1; 32])
    );
    assert_eq!(table.reads(), reads, "the route is still held");
}

#[tokio::test]
async fn a_full_route_cache_drops_its_oldest_route() {
    let table = Arc::new(Table::default());
    let routes = Routes::with_caps(Arc::new(Arc::clone(&table)), 2, 2);
    for name in ["a", "b", "c"] {
        table.set(&format!("{ROOT}/{name}"), Read::Hash([1; 32]));
        routes.lookup(ROOT, HOST, &path(name), NOW).await;
    }
    let reads = table.reads();
    routes.lookup(ROOT, HOST, &path("c"), NOW).await;
    assert_eq!(table.reads(), reads, "the newest is held");
    routes.lookup(ROOT, HOST, &path("a"), NOW).await;
    assert_eq!(table.reads(), reads + 1, "the oldest was dropped");
}

#[tokio::test]
async fn each_host_reads_within_its_own_budget() {
    let (table, routes) = routes();
    let minute = NOW - NOW % 60;
    table.set(&format!("{ROOT}/held"), Read::Hash([1; 32]));
    routes
        .lookup(ROOT, HOST, &path("held"), minute - RECHECK_SECS)
        .await;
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
    // A held route due a recheck is served as it stands.
    let reads = table.reads();
    assert_eq!(
        routes.lookup(ROOT, HOST, &path("held"), minute + 20).await,
        Found::Hash([1; 32])
    );
    assert_eq!(table.reads(), reads);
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
