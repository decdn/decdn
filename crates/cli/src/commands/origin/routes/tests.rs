use std::path::Path;

use super::*;
use crate::commands::origin::index::run_index;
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

#[tokio::test]
async fn a_sync_writes_one_route_per_indexed_file() {
    let (origin, routes) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    write(origin.path(), "media/a.png", b"alpha");
    write(origin.path(), "b.txt", b"beta");
    run_index(&fs_store(origin.path()), false).await.unwrap();

    let report = run_sync(&fs_store(origin.path()), &fs_store(routes.path()), false)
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

    let again = run_sync(&fs_store(origin.path()), &fs_store(routes.path()), false)
        .await
        .unwrap();
    assert!(again.written.is_empty(), "{again:?}");
    assert_eq!(again.unchanged, 2);
}

#[tokio::test]
async fn a_sync_follows_changes_and_deletions_once_indexed() {
    let (origin, routes) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    write(origin.path(), "a.txt", b"one");
    write(origin.path(), "gone.txt", b"bye");
    run_index(&fs_store(origin.path()), false).await.unwrap();
    run_sync(&fs_store(origin.path()), &fs_store(routes.path()), false)
        .await
        .unwrap();

    std::fs::remove_file(origin.path().join("gone.txt")).unwrap();
    // A different length, so the change shows whatever the mtime resolution.
    write(origin.path(), "a.txt", b"two, longer");
    let before_index = run_sync(&fs_store(origin.path()), &fs_store(routes.path()), false)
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
    let after_index = run_sync(&fs_store(origin.path()), &fs_store(routes.path()), false)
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
    run_sync(&fs_store(origin.path()), &fs_store(routes.path()), false)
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
    let report = run_sync(&fs_store(origin.path()), &fs_store(routes.path()), false)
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

    let report = run_sync(&fs_store(origin.path()), &fs_store(routes.path()), true)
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
    let report = run_pairs(&fs_store(routes.path()), pairs, false)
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
