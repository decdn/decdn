use std::path::Path;
use std::sync::{Arc, Mutex};

use super::*;
use crate::commands::origin::index::run_index;
use crate::commands::origin::s3_stub::{
    CacheControls, Objects, Seen, metadata_handler, s3_store, serve,
};
use crate::commands::origin::store::FsStore;

fn fs_store(dir: &Path) -> OriginStore {
    OriginStore::Fs(FsStore::new(dir.to_path_buf()))
}

fn write(root: &Path, rel: &str, data: &[u8]) {
    let path = root.join(rel);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, data).unwrap();
}

fn route(root: &Path, rel: &str) -> Option<Vec<u8>> {
    std::fs::read(root.join(rel)).ok()
}

fn hash(data: &[u8]) -> [u8; 32] {
    *blake3::hash(data).as_bytes()
}

fn path(raw: &str) -> SourcePath {
    SourcePath::new(raw).unwrap()
}

/// A sync that names no `Cache-Control`.
const KEEP: CacheControl = CacheControl::Keep;

/// A sync that sets `value` on every route.
fn set(value: &str) -> CacheControl {
    CacheControl::Set(cache_control::accept(value.as_bytes()))
}

/// An indexed S3 origin under `files/` and a routes root under `routes/`, in
/// one stub bucket.
struct Bucket {
    objects: Objects,
    cache_controls: CacheControls,
    log: Arc<Mutex<Vec<Seen>>>,
    origin: OriginStore,
    routes: OriginStore,
}

impl Bucket {
    /// A bucket whose origin holds each `(path, bytes, Cache-Control)`.
    async fn of(files: &[(&str, &[u8], Option<&str>)]) -> Self {
        let (objects, cache_controls) = (Objects::default(), CacheControls::default());
        let handler = metadata_handler(Arc::clone(&objects), Arc::clone(&cache_controls));
        let (endpoint, log) = serve(handler).await;
        let bucket = Self {
            objects,
            cache_controls,
            log,
            origin: s3_store(endpoint.clone(), "files/", None),
            routes: s3_store(endpoint, "routes/", None),
        };
        for (path, data, header) in files {
            bucket.upload(path, data, *header);
        }
        run_index(&bucket.origin, false).await.unwrap();
        bucket
    }

    /// Put `data` at `path` of the origin, as an uploader outside the CLI.
    fn upload(&self, path: &str, data: &[u8], header: Option<&str>) {
        let key = format!("files/{path}");
        let etag = blake3::hash(data).to_hex().to_string();
        self.objects
            .lock()
            .unwrap()
            .insert(key.clone(), (etag, data.to_vec()));
        let mut held = self.cache_controls.lock().unwrap();
        held.remove(&key);
        if let Some(header) = header {
            held.insert(key, header.to_owned());
        }
    }

    async fn sync(&self, source: &CacheControl) -> RoutesReport {
        self.log.lock().unwrap().clear();
        run_sync(&self.origin, &self.routes, source, false)
            .await
            .unwrap()
    }

    /// The requests the last sync sent with `method` for one object.
    fn sent(&self, method: &str) -> usize {
        let log = self.log.lock().unwrap();
        log.iter()
            .filter(|seen| seen.method == method && !seen.query.contains("list-type=2"))
            .count()
    }

    /// The body and `Cache-Control` of the route object at `path`.
    fn route(&self, path: &str) -> (Vec<u8>, Option<String>) {
        let key = format!("routes/{path}");
        let body = self.objects.lock().unwrap().get(&key).unwrap().1.clone();
        (body, self.cache_controls.lock().unwrap().get(&key).cloned())
    }
}

#[tokio::test]
async fn a_sync_sets_the_header_on_new_and_existing_routes() {
    let bucket = Bucket::of(&[("a.txt", b"one", None), ("b.txt", b"two", None)]).await;
    bucket.sync(&KEEP).await;
    assert_eq!(bucket.route("a.txt"), (hash(b"one").to_vec(), None));

    let report = bucket.sync(&set("max-age=60")).await;
    assert_eq!(report.written.len(), 2, "{report:?}");
    assert_eq!(
        bucket.route("a.txt"),
        (hash(b"one").to_vec(), Some("max-age=60".to_owned())),
        "the body stays the 32-byte hash"
    );

    let again = bucket.sync(&set("max-age=60")).await;
    assert_eq!((again.written.len(), again.unchanged), (0, 2));
    assert_eq!(bucket.sent("PUT"), 0);

    let changed = bucket.sync(&set("max-age=90")).await;
    assert_eq!(changed.written.len(), 2, "{changed:?}");
    assert_eq!(bucket.route("b.txt").1.as_deref(), Some("max-age=90"));

    bucket.sync(&set("")).await;
    assert_eq!(bucket.route("b.txt"), (hash(b"two").to_vec(), None));
}

#[tokio::test]
async fn an_empty_header_removes_one_no_gateway_holds() {
    let bucket = Bucket::of(&[("a.txt", b"one", None)]).await;
    bucket.sync(&KEEP).await;
    let long = "x".repeat(cache_control::MAX_BYTES + 1);
    bucket
        .cache_controls
        .lock()
        .unwrap()
        .insert("routes/a.txt".to_owned(), long);
    assert_eq!(bucket.sync(&KEEP).await.unchanged, 1, "left as it is");
    assert_eq!(bucket.sync(&set("")).await.written.len(), 1);
    assert_eq!(bucket.route("a.txt").1, None);
}

#[tokio::test]
async fn setting_the_header_reads_no_more_than_a_sync_without_it() {
    let bucket = Bucket::of(&[("a.txt", b"one", None), ("b.txt", b"two", None)]).await;
    bucket.sync(&KEEP).await;
    bucket.sync(&KEEP).await;
    let plain = bucket.sent("GET");
    bucket.sync(&set("max-age=60")).await;
    assert_eq!((bucket.sent("GET"), bucket.sent("HEAD")), (plain, 0));
}

#[tokio::test]
async fn a_sync_with_no_header_keeps_the_one_a_route_has() {
    let bucket = Bucket::of(&[("a.txt", b"one", None)]).await;
    bucket.sync(&set("max-age=60")).await;
    assert_eq!(bucket.sync(&KEEP).await.unchanged, 1);

    bucket.upload("a.txt", b"changed", None);
    run_index(&bucket.origin, false).await.unwrap();
    assert_eq!(bucket.sync(&KEEP).await.written.len(), 1);
    assert_eq!(
        bucket.route("a.txt"),
        (hash(b"changed").to_vec(), Some("max-age=60".to_owned()))
    );
}

#[tokio::test]
async fn a_copy_gives_each_route_its_files_header() {
    let long = "x".repeat(cache_control::MAX_BYTES + 1);
    let bucket = Bucket::of(&[
        ("a.txt", b"one", Some("max-age=60")),
        ("b.txt", b"two", None),
        ("c.txt", b"three", Some(&long)),
    ])
    .await;
    let report = bucket.sync(&CacheControl::Copy).await;
    assert_eq!(bucket.sent("HEAD"), 3, "one per file");
    assert_eq!(bucket.route("a.txt").1.as_deref(), Some("max-age=60"));
    assert_eq!(bucket.route("b.txt").1, None);
    assert_eq!(bucket.route("c.txt").1, None);
    assert_eq!(report.warnings.len(), 1, "{:?}", report.warnings);
    assert!(
        report.warnings.iter().all(|line| line.contains("c.txt")),
        "{:?}",
        report.warnings
    );

    // The file's header changes while its bytes, and so its hash, stay.
    bucket.upload("a.txt", b"one", Some("no-cache"));
    let report = bucket.sync(&CacheControl::Copy).await;
    assert_eq!(report.written, [(path("a.txt"), hash(b"one"))]);
    assert_eq!(bucket.route("a.txt").1.as_deref(), Some("no-cache"));
}

#[tokio::test]
async fn pairs_write_the_header_and_read_nothing() {
    let bucket = Bucket::of(&[]).await;
    bucket.log.lock().unwrap().clear();
    let header = cache_control::accept(b"max-age=60");
    let pairs = vec![(path("a.txt"), hash(b"one"))];
    run_pairs(&bucket.routes, pairs, header.as_ref(), false)
        .await
        .unwrap();
    assert_eq!(
        bucket.route("a.txt"),
        (hash(b"one").to_vec(), Some("max-age=60".to_owned()))
    );
    assert_eq!((bucket.sent("GET"), bucket.sent("HEAD")), (0, 0));
}

/// `decdn origin routes` with `args`.
async fn command(args: &[&str]) -> anyhow::Result<()> {
    #[derive(clap::Parser)]
    struct Wrap {
        #[command(flatten)]
        args: OriginRoutesArgs,
    }
    let args = std::iter::once(&"x").chain(args);
    origin_routes(&<Wrap as clap::Parser>::try_parse_from(args)?.args).await
}

#[tokio::test]
async fn a_header_needs_a_usable_value_and_a_bucket() {
    let (origin, routes) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (origin, root) = (
        origin.path().to_str().unwrap(),
        routes.path().to_str().unwrap(),
    );
    let pair = format!("a.txt={}", blake3::hash(b"x").to_hex());
    for (args, why) in [
        (
            vec![root, &pair, "--cache-control", "max-age=60"],
            "directory",
        ),
        (
            vec![root, &pair, "--cache-control", "caf\u{e9}"],
            "visible ASCII",
        ),
        (
            vec![root, "--from", origin, "--copy-cache-control"],
            "directory",
        ),
    ] {
        let error = format!("{:#}", command(&args).await.unwrap_err());
        assert!(error.contains(why), "{args:?}: {error}");
    }
    assert_eq!(route(routes.path(), "a.txt"), None, "nothing is written");
}

#[tokio::test]
async fn a_sync_writes_one_route_per_indexed_file() {
    let (origin, routes) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    write(origin.path(), "media/a.png", b"alpha");
    write(origin.path(), "b.txt", b"beta");
    run_index(&fs_store(origin.path()), false).await.unwrap();

    let report = run_sync(
        &fs_store(origin.path()),
        &fs_store(routes.path()),
        &KEEP,
        false,
    )
    .await
    .unwrap();
    assert_eq!(
        report.written,
        [
            (path("b.txt"), hash(b"beta")),
            (path("media/a.png"), hash(b"alpha")),
        ]
    );
    assert_eq!(
        route(routes.path(), "media/a.png"),
        Some(hash(b"alpha").to_vec())
    );
    assert!(
        route(routes.path(), ".decdn").is_none(),
        "the index is no route"
    );

    let again = run_sync(
        &fs_store(origin.path()),
        &fs_store(routes.path()),
        &KEEP,
        false,
    )
    .await
    .unwrap();
    assert!(again.written.is_empty(), "{again:?}");
    assert_eq!(again.unchanged, 2);
}

/// A sync writes and deletes routes and leaves the purge object of the routes
/// root as the publisher wrote it, in a directory and in a bucket.
#[tokio::test]
async fn a_sync_leaves_the_purge_object_alone() {
    const PURGE: &str = ".decdn/purge";
    let (origin, routes) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    write(origin.path(), "a.txt", b"one");
    run_index(&fs_store(origin.path()), false).await.unwrap();
    write(routes.path(), PURGE, b"v1");
    write(routes.path(), "gone.txt", &hash(b"gone"));
    let report = run_sync(
        &fs_store(origin.path()),
        &fs_store(routes.path()),
        &KEEP,
        false,
    )
    .await
    .unwrap();
    assert_eq!(report.deleted, [path("gone.txt")]);
    assert_eq!(report.warnings, Vec::<String>::new());
    assert_eq!(route(routes.path(), PURGE), Some(b"v1".to_vec()));

    let bucket = Bucket::of(&[("a.txt", b"one", None)]).await;
    for (key, data) in [(PURGE, b"v1".to_vec()), ("gone.txt", vec![7; 32])] {
        let object = ("etag".to_owned(), data);
        let key = format!("routes/{key}");
        bucket.objects.lock().unwrap().insert(key, object);
    }
    let report = bucket.sync(&set("max-age=60")).await;
    assert_eq!(report.deleted, [path("gone.txt")]);
    assert_eq!(report.warnings, Vec::<String>::new());
    assert_eq!(bucket.route(PURGE), (b"v1".to_vec(), None));
    let log = bucket.log.lock().unwrap();
    assert!(
        log.iter()
            .all(|seen| seen.method == "GET" || !seen.path.contains(PURGE)),
        "{log:?}"
    );
}

#[tokio::test]
async fn a_sync_follows_changes_and_deletions_once_indexed() {
    let (origin, routes) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    write(origin.path(), "a.txt", b"one");
    write(origin.path(), "gone.txt", b"bye");
    run_index(&fs_store(origin.path()), false).await.unwrap();
    run_sync(
        &fs_store(origin.path()),
        &fs_store(routes.path()),
        &KEEP,
        false,
    )
    .await
    .unwrap();

    std::fs::remove_file(origin.path().join("gone.txt")).unwrap();
    // A different length, so the change shows whatever the mtime resolution.
    write(origin.path(), "a.txt", b"two, longer");
    let before_index = run_sync(
        &fs_store(origin.path()),
        &fs_store(routes.path()),
        &KEEP,
        false,
    )
    .await
    .unwrap();
    assert_eq!(before_index.deleted, [path("gone.txt")]);
    assert!(before_index.written.is_empty());
    assert_eq!(before_index.unchanged, 1, "a changed file keeps its route");
    assert!(
        before_index.warnings.iter().any(|w| w.contains("a.txt")),
        "{:?}",
        before_index.warnings
    );
    assert_eq!(route(routes.path(), "a.txt"), Some(hash(b"one").to_vec()));
    assert_eq!(route(routes.path(), "gone.txt"), None);

    run_index(&fs_store(origin.path()), false).await.unwrap();
    let after_index = run_sync(
        &fs_store(origin.path()),
        &fs_store(routes.path()),
        &KEEP,
        false,
    )
    .await
    .unwrap();
    assert_eq!(after_index.written, [(path("a.txt"), hash(b"two, longer"))]);
    assert_eq!(
        route(routes.path(), "a.txt"),
        Some(hash(b"two, longer").to_vec())
    );
}

#[tokio::test]
async fn a_scoped_index_moves_the_route_whatever_the_old_hash() {
    let (origin, routes) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let old = b"one".to_vec();
    write(origin.path(), "a.txt", &old);
    run_index(&fs_store(origin.path()), false).await.unwrap();
    run_sync(
        &fs_store(origin.path()),
        &fs_store(routes.path()),
        &KEEP,
        false,
    )
    .await
    .unwrap();

    // The old `.meta` still lists a.txt, and its hash sorts first.
    let new = (0..1000)
        .map(|i| format!("changed, version {i}").into_bytes())
        .find(|new| hash(new) > hash(&old))
        .unwrap();
    write(origin.path(), "a.txt", &new);
    super::super::index::run_scoped(&fs_store(origin.path()), &[path("a.txt")], false)
        .await
        .unwrap();
    let report = run_sync(
        &fs_store(origin.path()),
        &fs_store(routes.path()),
        &KEEP,
        false,
    )
    .await
    .unwrap();
    assert_eq!(report.written, [(path("a.txt"), hash(&new))], "{report:?}");
    assert_eq!(route(routes.path(), "a.txt"), Some(hash(&new).to_vec()));
}

#[tokio::test]
async fn a_dry_run_changes_nothing() {
    let (origin, routes) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    write(origin.path(), "a.txt", b"one");
    write(routes.path(), "stale.txt", &hash(b"old"));
    run_index(&fs_store(origin.path()), false).await.unwrap();

    let report = run_sync(
        &fs_store(origin.path()),
        &fs_store(routes.path()),
        &KEEP,
        true,
    )
    .await
    .unwrap();
    assert_eq!(report.written, [(path("a.txt"), hash(b"one"))]);
    assert_eq!(report.deleted, [path("stale.txt")]);
    assert_eq!(route(routes.path(), "a.txt"), None);
    assert!(route(routes.path(), "stale.txt").is_some());
}

#[tokio::test]
async fn pairs_write_their_routes_and_touch_no_other() {
    let routes = tempfile::tempdir().unwrap();
    write(routes.path(), "kept.txt", &hash(b"kept"));
    let pairs = vec![
        parse_pair(&format!(
            "media/new file.png={}",
            blake3::hash(b"new").to_hex()
        ))
        .unwrap(),
        parse_pair(&format!("b.txt=decdn:{}", blake3::hash(b"b").to_hex())).unwrap(),
    ];
    let report = run_pairs(&fs_store(routes.path()), pairs, None, false)
        .await
        .unwrap();
    assert_eq!(report.written.len(), 2);
    assert_eq!(
        route(routes.path(), "media/new file.png"),
        Some(hash(b"new").to_vec())
    );
    assert_eq!(route(routes.path(), "b.txt"), Some(hash(b"b").to_vec()));
    assert_eq!(
        route(routes.path(), "kept.txt"),
        Some(hash(b"kept").to_vec())
    );
}

#[test]
fn a_pair_needs_a_path_and_a_hash() {
    let hex = blake3::hash(b"x").to_hex();
    for bad in [
        "no-equals".to_owned(),
        format!("={hex}"),
        format!("/abs.txt={hex}"),
        format!("a/../b={hex}"),
        format!(".decdn/x={hex}"),
        "a.txt=abc".to_owned(),
        "a.txt=decdn:".to_owned(),
    ] {
        assert!(parse_pair(&bad).is_err(), "{bad}");
    }
    assert_eq!(
        parse_pair(&format!("a=b.txt={hex}")).unwrap(),
        (path("a=b.txt"), hash(b"x")),
        "the hash follows the last ="
    );
}
