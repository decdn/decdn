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
    assert_eq!(encode_path("a/b@c:d"), "a/b@c:d");
    assert_eq!(encode_path("q?#%"), "q%3F%23%25");
}
