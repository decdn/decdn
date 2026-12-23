use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;

const NOW: u64 = 4_000_000_000;
const ROOT: &str = "https://routes.example.net/www";
const HOST: &str = "www.example.com";

/// [`Fetch`] that answers each URL from a table it can change, counting
/// its reads. A URL it does not hold answers 404. Purge objects have a table
/// and a count of their own.
#[derive(Debug, Default)]
struct Table {
    answers: Mutex<HashMap<String, Read>>,
    reads: AtomicUsize,
    purges: Mutex<HashMap<String, Option<Purge>>>,
    purge_reads: AtomicUsize,
}

impl Table {
    fn set(&self, url: &str, read: Read) {
        self.answers.lock().unwrap().insert(url.to_owned(), read);
    }

    fn reads(&self) -> usize {
        self.reads.load(Ordering::SeqCst)
    }

    /// Answer the reads of the purge object under `root` with `purge`.
    fn set_purge(&self, root: &str, purge: Option<Purge>) {
        let url = format!("{root}/.decdn/purge");
        self.purges.lock().unwrap().insert(url, purge);
    }

    fn purge_reads(&self) -> usize {
        self.purge_reads.load(Ordering::SeqCst)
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

    fn purge(&self, url: String) -> PurgeFuture {
        self.purge_reads.fetch_add(1, Ordering::SeqCst);
        let purge = self
            .purges
            .lock()
            .unwrap()
            .get(&url)
            .cloned()
            .unwrap_or(Some(Purge::Absent));
        Box::pin(async move { purge })
    }
}

/// A read that found a purge object with `value`.
#[expect(
    clippy::unnecessary_wraps,
    reason = "the shape of a purge read, whose fault is `None`"
)]
fn value(value: &str) -> Option<Purge> {
    Some(Purge::Value(value.as_bytes().to_vec()))
}

/// Let the background reads that are ready finish.
async fn settle() {
    for _ in 0..8 {
        tokio::task::yield_now().await;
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
    let routes = Routes::with_caps(Arc::new(Arc::clone(&table)), 2, 2, 2);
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
    let routes = Routes::with_caps(Arc::new(Arc::clone(&table)), 2, 2, 2);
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

/// Reads that wait for the test to answer them, in the order they were made.
type Waiting<T> = Mutex<VecDeque<tokio::sync::oneshot::Sender<T>>>;

/// [`Fetch`] whose reads each wait for the test to answer them.
#[derive(Debug, Default)]
struct Manual {
    reads: Waiting<Read>,
    purges: Waiting<Option<Purge>>,
}

impl Manual {
    /// Answer the oldest route read still waiting.
    fn answer(&self, read: Read) {
        let waiting = self.reads.lock().unwrap().pop_front().unwrap();
        waiting.send(read).unwrap();
    }

    /// Answer the oldest purge read still waiting, and let it take effect.
    async fn answer_purge(&self, purge: Option<Purge>) {
        settle().await;
        let waiting = self.purges.lock().unwrap().pop_front().unwrap();
        waiting.send(purge).unwrap();
        settle().await;
    }

    fn purges_waiting(&self) -> usize {
        self.purges.lock().unwrap().len()
    }
}

impl Fetch for Arc<Manual> {
    fn get(&self, _url: String) -> ReadFuture {
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.reads.lock().unwrap().push_back(tx);
        Box::pin(async move { rx.await.unwrap() })
    }

    fn purge(&self, _url: String) -> PurgeFuture {
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.purges.lock().unwrap().push_back(tx);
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

/// A gateway that has read `purge` as the first purge read for [`HOST`], and
/// then holds the route `[1; 32]` of `a`, read at [`NOW`]. The route's object
/// then changes to `[2; 32]`.
async fn held_under(purge: Option<Purge>) -> (Arc<Table>, Routes) {
    let (table, routes) = routes();
    table.set_purge(ROOT, purge);
    table.set(&format!("{ROOT}/a"), read([1; 32]));
    // The first answer for the purge object makes the first read due.
    for _ in 0..2 {
        assert_eq!(ask(&routes, NOW).await, found([1; 32]));
    }
    table.set(&format!("{ROOT}/a"), read([2; 32]));
    (table, routes)
}

/// The answer for `a` on [`HOST`] at `now`. A purge read that the request
/// starts takes effect before this returns, and so on the next request.
async fn ask(routes: &Routes, now: u64) -> Found {
    let answer = routes.lookup(ROOT, HOST, &path("a"), now).await;
    settle().await;
    answer
}

#[tokio::test]
async fn a_changed_purge_value_makes_a_held_route_recheck() {
    let (table, routes) = held_under(value("1")).await;
    table.set_purge(ROOT, value("2"));
    let seen = NOW + PURGE_SECS;
    assert_eq!(ask(&routes, seen).await, found([1; 32]), "not seen yet");
    // The next request is in the same second as the purge read.
    assert_eq!(ask(&routes, seen).await, found([2; 32]));
    let reads = table.reads();
    assert_eq!(ask(&routes, seen + PURGE_SECS).await, found([2; 32]));
    assert_eq!(ask(&routes, seen + PURGE_SECS).await, found([2; 32]));
    assert_eq!(table.reads(), reads, "one purge is one recheck");
}

#[tokio::test]
async fn a_purge_takes_down_a_path_whose_route_is_gone() {
    let (table, routes) = held_under(value("1")).await;
    table.set(&format!("{ROOT}/a"), Read::Missing);
    table.set_purge(ROOT, value("2"));
    let seen = NOW + PURGE_SECS;
    assert_eq!(ask(&routes, seen).await, found([1; 32]), "not seen yet");
    for at in [0, 1] {
        assert_eq!(ask(&routes, seen + at).await, Found::Missing);
    }
}

#[tokio::test]
async fn an_unchanged_purge_value_leaves_a_held_route() {
    let (table, routes) = held_under(value("1")).await;
    let reads = table.reads();
    for at in 1..10 {
        assert_eq!(
            ask(&routes, NOW + at * PURGE_SECS - 1).await,
            found([1; 32])
        );
    }
    assert_eq!(table.reads(), reads);
    assert!(table.purge_reads() > 1);
}

#[tokio::test]
async fn the_first_purge_answer_makes_earlier_routes_due_once() {
    for first in [Some(Purge::Absent), value("1")] {
        let (table, routes) = routes();
        table.set_purge(ROOT, first.clone());
        table.set(&format!("{ROOT}/a"), read([1; 32]));
        for reads in [1, 2, 2] {
            ask(&routes, NOW).await;
            assert_eq!(table.reads(), reads, "{first:?}");
        }
    }
}

#[tokio::test]
async fn a_first_purge_value_after_faults_makes_held_routes_due() {
    let (table, routes) = held_under(None).await;
    assert_eq!(ask(&routes, NOW + PURGE_SECS).await, found([1; 32]));
    assert_eq!(table.reads(), 1, "a fault makes nothing due");
    table.set_purge(ROOT, value("1"));
    let seen = NOW + 2 * PURGE_SECS;
    assert_eq!(ask(&routes, seen).await, found([1; 32]), "not seen yet");
    assert_eq!(ask(&routes, seen).await, found([2; 32]));
}

/// A bucket that lists nothing to its readers answers 403 for an object that
/// is not there, so the publisher's first purge follows 403s.
#[tokio::test]
async fn a_value_after_a_403_is_a_purge() {
    let (table, routes) = held_under(purge_of(403, 243).await).await;
    let reads = table.reads();
    assert_eq!(ask(&routes, NOW + PURGE_SECS).await, found([1; 32]));
    assert_eq!(table.reads(), reads, "repeated 403s make nothing due");
    table.set_purge(ROOT, value("1"));
    let seen = NOW + 2 * PURGE_SECS;
    ask(&routes, seen).await;
    assert_eq!(ask(&routes, seen).await, found([2; 32]));
}

#[tokio::test]
async fn a_purge_object_that_appears_or_goes_is_a_purge() {
    for (before, after) in [
        (Some(Purge::Absent), value("1")),
        (value("1"), Some(Purge::Absent)),
        (Some(Purge::Absent), value("")),
    ] {
        let (table, routes) = held_under(before.clone()).await;
        table.set_purge(ROOT, after.clone());
        ask(&routes, NOW + PURGE_SECS).await;
        assert_eq!(
            ask(&routes, NOW + PURGE_SECS).await,
            found([2; 32]),
            "{before:?} to {after:?}"
        );
    }
}

#[tokio::test]
async fn a_purge_read_fault_is_no_purge_and_keeps_the_last_value() {
    let (table, routes) = held_under(value("1")).await;
    table.set_purge(ROOT, None);
    ask(&routes, NOW + PURGE_SECS).await;
    table.set_purge(ROOT, value("1"));
    ask(&routes, NOW + 2 * PURGE_SECS).await;
    assert_eq!(
        ask(&routes, NOW + 2 * PURGE_SECS).await,
        found([1; 32]),
        "the same value after a fault"
    );
    table.set_purge(ROOT, None);
    ask(&routes, NOW + 3 * PURGE_SECS).await;
    table.set_purge(ROOT, value("2"));
    ask(&routes, NOW + 4 * PURGE_SECS).await;
    assert_eq!(
        ask(&routes, NOW + 4 * PURGE_SECS).await,
        found([2; 32]),
        "a value that changed across a fault"
    );
}

/// The purge read of an answer with `status` and a body of `len` bytes.
async fn purge_of(status: u16, len: usize) -> Option<Purge> {
    let answer = hyper::Response::builder().status(status);
    let answer = answer.body(vec![b'x'; len]).unwrap();
    read_purge(reqwest::Response::from(answer)).await
}

#[tokio::test]
async fn a_purge_read_takes_any_short_body_a_404_and_a_403() {
    for len in [0, 1, MAX_PURGE_BYTES] {
        assert_eq!(
            purge_of(200, len).await,
            Some(Purge::Value(vec![b'x'; len]))
        );
    }
    for status in [403, 404] {
        let long = MAX_PURGE_BYTES + 1;
        assert_eq!(purge_of(status, long).await, Some(Purge::Absent));
    }
    assert_eq!(purge_of(200, MAX_PURGE_BYTES + 1).await, None, "oversized");
    for status in [204, 302, 401, 500] {
        assert_eq!(purge_of(status, 0).await, None, "{status}");
    }
}

#[tokio::test]
async fn a_purge_covers_every_host_of_its_routes_root_and_no_other() {
    const OTHER_ROOT: &str = "https://routes.example.net/other";
    let (table, routes) = routes();
    let p = path("a");
    let hosts = [
        (ROOT, HOST),
        (ROOT, "alias.example.com"),
        (OTHER_ROOT, "other.example.com"),
    ];
    // Twice, so each route is read after the first answer for its host.
    for (root, host) in hosts.into_iter().chain(hosts) {
        table.set(&format!("{root}/a"), read([1; 32]));
        routes.lookup(root, host, &p, NOW).await;
        settle().await;
    }
    table.set_purge(ROOT, value("1"));
    for (root, host) in hosts {
        table.set(&format!("{root}/a"), read([2; 32]));
        routes.lookup(root, host, &p, NOW + PURGE_SECS).await;
    }
    settle().await;
    for ((root, host), hash) in hosts.into_iter().zip([[2; 32], [2; 32], [1; 32]]) {
        assert_eq!(
            routes.lookup(root, host, &p, NOW + PURGE_SECS).await,
            found(hash),
            "{host}"
        );
    }
}

#[tokio::test]
async fn a_host_reads_its_purge_object_once_every_30_seconds() {
    let (table, routes) = routes();
    for at in 0..PURGE_SECS {
        for i in 0..20 {
            routes
                .lookup(ROOT, HOST, &path(&format!("p{i}")), NOW + at)
                .await;
            settle().await;
        }
    }
    assert_eq!(table.purge_reads(), 1);
    ask(&routes, NOW + PURGE_SECS).await;
    ask(&routes, NOW + PURGE_SECS).await;
    assert_eq!(table.purge_reads(), 2);
}

#[tokio::test]
async fn a_purged_route_past_the_recheck_budget_is_served_up_to_its_maximum_age() {
    let (table, routes) = routes();
    let (young, old) = (path("young"), path("old"));
    for (name, p, at) in [
        ("old", &old, MINUTE + 21 - MAX_AGE_SECS),
        ("young", &young, MINUTE - 100),
    ] {
        table.set(&format!("{ROOT}/{name}"), read([1; 32]));
        routes.lookup(ROOT, HOST, p, at).await;
        settle().await;
        table.set(&format!("{ROOT}/{name}"), read([2; 32]));
    }
    table.set_purge(ROOT, value("1"));
    routes.lookup(ROOT, HOST, &path("b"), MINUTE - 1).await;
    settle().await;
    spend_rechecks(&table, &routes, HOST).await;
    let reads = table.reads();
    for p in [&young, &old] {
        assert_eq!(
            routes.lookup(ROOT, HOST, p, MINUTE + 20).await,
            found([1; 32])
        );
    }
    assert_eq!(
        routes.lookup(ROOT, HOST, &old, MINUTE + 21).await,
        Found::Busy(39),
        "the age counts from the last read, not from the purge"
    );
    assert_eq!(table.reads(), reads, "no route is read past the budget");
    assert_eq!(
        routes.lookup(ROOT, HOST, &young, MINUTE + 60).await,
        found([2; 32]),
        "the purge holds until the budget allows the recheck"
    );
}

#[tokio::test]
async fn a_purged_route_whose_recheck_fails_is_served_and_retried_later() {
    let (table, routes) = held_under(value("1")).await;
    let url = format!("{ROOT}/a");
    table.set(&url, Read::Fault);
    table.set_purge(ROOT, value("2"));
    let reads = table.reads();
    let seen = NOW + PURGE_SECS;
    ask(&routes, seen).await;
    for at in [0, 0, RETRY_SECS - 1] {
        assert_eq!(ask(&routes, seen + at).await, found([1; 32]));
    }
    assert_eq!(table.reads(), reads + 1, "one recheck until the retry");
    table.set(&url, read([2; 32]));
    assert_eq!(ask(&routes, seen + RETRY_SECS).await, found([2; 32]));
}

#[tokio::test]
async fn a_purge_ends_the_wait_after_a_failed_recheck() {
    let (table, routes) = held_under(value("1")).await;
    let url = format!("{ROOT}/a");
    table.set(&url, Read::Fault);
    let due = NOW + RECHECK_SECS;
    ask(&routes, due).await;
    table.set(&url, read([2; 32]));
    table.set_purge(ROOT, value("2"));
    assert_eq!(ask(&routes, due + PURGE_SECS).await, found([1; 32]));
    assert_eq!(ask(&routes, due + PURGE_SECS).await, found([2; 32]));
}

#[tokio::test]
async fn a_slow_purge_read_delays_no_request_and_is_the_only_one() {
    let manual = Arc::new(Manual::default());
    let routes = Routes::new(Arc::new(Arc::clone(&manual)));
    let (answer, ()) = tokio::join!(ask(&routes, NOW), async {
        manual.answer(read([1; 32]));
    });
    assert_eq!(answer, found([1; 32]));
    // The purge read never answers, and the held route does.
    for at in [1, PURGE_SECS, 3 * PURGE_SECS, 5 * PURGE_SECS] {
        assert_eq!(ask(&routes, NOW + at).await, found([1; 32]));
    }
    assert_eq!(manual.purges_waiting(), 1);
    manual.answer_purge(value("1")).await;
    tokio::join!(biased; ask(&routes, NOW + 5 * PURGE_SECS), async {
        manual.answer(read([1; 32]));
    });
    assert_eq!(manual.purges_waiting(), 1, "the next read starts");
}

/// A gateway that has seen the purge value `1` for [`HOST`] at [`NOW`],
/// through a request for another path than `a`.
async fn watched() -> (Arc<Manual>, Routes) {
    let manual = Arc::new(Manual::default());
    let routes = Routes::new(Arc::new(Arc::clone(&manual)));
    let other = path("b");
    tokio::join!(routes.lookup(ROOT, HOST, &other, NOW), async {
        manual.answer(Read::Missing);
    });
    manual.answer_purge(value("1")).await;
    (manual, routes)
}

#[tokio::test]
async fn a_route_read_before_a_purge_was_seen_is_not_fresh_after_it() {
    let (manual, routes) = watched().await;
    let p = path("a");
    let seen = NOW + PURGE_SECS;
    // The route read starts, the purge is seen, then the read finishes, all
    // in one second.
    let (before, ()) = tokio::join!(biased; routes.lookup(ROOT, HOST, &p, seen), async {
        manual.answer_purge(value("2")).await;
        manual.answer(read([1; 32]));
    });
    assert_eq!(before, found([1; 32]));
    let (after, ()) = tokio::join!(biased; routes.lookup(ROOT, HOST, &p, seen), async {
        manual.answer(read([2; 32]));
    });
    assert_eq!(after, found([2; 32]));
}

/// Two overlapping requests for `a` at `at`. The first one's read starts, the
/// purge value `2` is seen, the second one reads and finds `newer`, and then
/// the first one's read finds `late`. Returns the two answers in that order.
async fn across_a_purge(
    manual: &Manual,
    routes: &Routes,
    at: u64,
    newer: Read,
    late: Read,
) -> (Found, Found) {
    let p = path("a");
    tokio::join!(biased; routes.lookup(ROOT, HOST, &p, at), async {
        manual.answer_purge(value("2")).await;
        let waiting = manual.reads.lock().unwrap().pop_front().unwrap();
        let (second, ()) = tokio::join!(biased; routes.lookup(ROOT, HOST, &p, at), async {
            manual.answer(newer);
        });
        waiting.send(late).unwrap();
        second
    })
}

#[tokio::test]
async fn a_read_from_before_a_purge_does_not_replace_a_route_from_after_it() {
    for (late, name) in [
        (read([1; 32]), "an old route"),
        (Read::Missing, "an old 404"),
        (Read::Fault, "a fault"),
    ] {
        let (manual, routes) = watched().await;
        let seen = NOW + PURGE_SECS;
        let (old, new) = across_a_purge(&manual, &routes, seen, read([2; 32]), late).await;
        assert_eq!(new, found([2; 32]));
        assert_eq!(old, found([2; 32]), "{name}");
        assert_eq!(
            routes.lookup(ROOT, HOST, &path("a"), seen + 1).await,
            found([2; 32]),
            "{name}"
        );
    }
}

#[tokio::test]
async fn a_read_from_before_a_purge_does_not_replace_a_404_from_after_it() {
    for (late, name) in [(read([1; 32]), "an old route"), (Read::Fault, "a fault")] {
        let (manual, routes) = watched().await;
        let seen = NOW + PURGE_SECS;
        let (old, new) = across_a_purge(&manual, &routes, seen, Read::Missing, late).await;
        assert_eq!(new, Found::Missing);
        assert_eq!(old, Found::Missing, "{name}");
        assert!(routes.inner().routes.map.is_empty(), "{name}");
        assert_eq!(
            routes.lookup(ROOT, HOST, &path("a"), seen + 1).await,
            Found::Missing,
            "{name}"
        );
    }
}

#[tokio::test]
async fn a_failed_read_after_a_purge_does_not_discard_an_answer_from_before_it() {
    for (late, want) in [
        (read([2; 32]), found([2; 32])),
        (Read::Missing, Found::Missing),
    ] {
        let (manual, routes) = watched().await;
        let p = path("a");
        tokio::join!(biased; routes.lookup(ROOT, HOST, &p, NOW), async {
            manual.answer(read([1; 32]));
        });
        let due = NOW + RECHECK_SECS;
        let (old, new) = across_a_purge(&manual, &routes, due, Read::Fault, late).await;
        assert_eq!(new, found([1; 32]), "the failed read keeps the held route");
        assert_eq!(old, want);
        let held = routes
            .inner()
            .routes
            .get(&(HOST.to_owned(), "a".to_owned()));
        assert_eq!(held.map_or(Found::Missing, |h| Found::Route(h.route)), want);
    }
}

#[tokio::test]
async fn a_path_held_as_missing_keeps_its_time_through_a_purge() {
    let (table, routes) = held_under(value("1")).await;
    let (gone, url) = (path("gone"), format!("{ROOT}/gone"));
    let lookup = |at| routes.lookup(ROOT, HOST, &gone, NOW + at);
    assert_eq!(lookup(0).await, Found::Missing);
    table.set(&url, read([3; 32]));
    table.set_purge(ROOT, value("2"));
    ask(&routes, NOW + PURGE_SECS).await;
    // The purge was seen: the held route is read again.
    assert_eq!(ask(&routes, NOW + PURGE_SECS).await, found([2; 32]));
    let reads = table.reads();
    assert_eq!(lookup(MISSING_SECS - 1).await, Found::Missing);
    assert_eq!(table.reads(), reads);
    assert_eq!(lookup(MISSING_SECS).await, found([3; 32]));
}

#[tokio::test]
async fn a_host_dropped_from_the_watch_list_loses_no_purge() {
    let table = Arc::new(Table::default());
    let routes = Routes::with_caps(Arc::new(Arc::clone(&table)), 10, 10, 2);
    table.set_purge(ROOT, value("1"));
    table.set(&format!("{ROOT}/a"), read([1; 32]));
    // Twice, so the route is read after the first answer for the host.
    for _ in 0..2 {
        assert_eq!(ask(&routes, NOW).await, found([1; 32]));
    }
    for host in ["b.example.com", "c.example.com"] {
        routes.lookup(ROOT, host, &path("x"), NOW + 1).await;
    }
    settle().await;
    assert_eq!(routes.inner().watches.map.len(), 2);
    // The purge falls between the last read for the host and its next one.
    table.set_purge(ROOT, value("2"));
    table.set(&format!("{ROOT}/a"), read([2; 32]));
    assert_eq!(ask(&routes, NOW + 2).await, found([2; 32]));
}

#[tokio::test]
async fn a_full_watch_list_drops_the_host_idle_for_longest() {
    let table = Arc::new(Table::default());
    let routes = Routes::with_caps(Arc::new(Arc::clone(&table)), 10, 10, 2);
    table.set(&format!("{ROOT}/a"), read([1; 32]));
    ask(&routes, NOW).await;
    let other = |host: &'static str, at| {
        let routes = &routes;
        async move { routes.lookup(ROOT, host, &path("x"), NOW + at).await }
    };
    other("idle.example.com", 1).await;
    ask(&routes, NOW + PURGE_SECS).await;
    other("new.example.com", PURGE_SECS + 1).await;
    let reads = table.reads();
    ask(&routes, NOW + PURGE_SECS + 2).await;
    assert_eq!(table.reads(), reads, "the busy host is still watched");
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

#[tokio::test]
async fn a_route_body_of_another_length_is_a_fault() {
    for len in [0, ROUTE_BYTES - 1, ROUTE_BYTES + 1] {
        let answer = hyper::Response::new(vec![7; len]);
        let read = read_route(reqwest::Response::from(answer)).await;
        assert_eq!(read, Read::Fault, "{len}");
    }
}

/// The URL of a server that sends `answer` to each request and then closes
/// the connection.
async fn cut_off(answer: &'static [u8]) -> String {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/purge", listener.local_addr().unwrap());
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let mut request = [0; 1024];
            let _read = stream.read(&mut request).await;
            let _sent = stream.write_all(answer).await;
        }
    });
    url
}

#[tokio::test]
async fn a_purge_read_over_http_takes_an_answer_and_no_broken_one() {
    decdn_common::tls::install_crypto_provider();
    let server = wiremock::MockServer::start().await;
    let http = Http(reqwest::Client::builder().no_proxy().build().unwrap());
    for (status, want) in [
        (200, value("v1")),
        (403, Some(Purge::Absent)),
        (404, Some(Purge::Absent)),
        (500, None),
    ] {
        wiremock::Mock::given(wiremock::matchers::path(format!("/{status}")))
            .respond_with(wiremock::ResponseTemplate::new(status).set_body_bytes(b"v1"))
            .mount(&server)
            .await;
        let purge = http.purge(format!("{}/{status}", server.uri())).await;
        assert_eq!(purge, want, "{status}");
    }
    for (answer, name) in [
        (&b""[..], "no answer"),
        (
            b"HTTP/1.1 200 OK\r\ncontent-length: 10\r\n\r\nv1",
            "a body that breaks off",
        ),
    ] {
        assert_eq!(http.purge(cut_off(answer).await).await, None, "{name}");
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
