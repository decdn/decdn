use std::path::Path;
use std::sync::Arc;

use decdn_bao_range::meta_key;
use decdn_client::bundle::BundleManifest;

use super::*;
use crate::commands::origin::index::run_index;
use crate::commands::origin::s3_stub::{Objects, bucket_handler, s3_store, serve};
use crate::commands::origin::store::FsStore;

fn fs_store(dir: &Path) -> OriginStore {
    OriginStore::Fs(FsStore::new(dir.to_path_buf()))
}

fn write(root: &Path, rel: &str, data: &[u8]) {
    let path = root.join(rel);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, data).unwrap();
}

fn hex_of(data: &[u8]) -> String {
    blake3::hash(data).to_hex().to_string()
}

fn manifest_at(root: &Path, rel: &str) -> (Vec<u8>, BundleManifest) {
    let bytes = std::fs::read(root.join(rel)).unwrap();
    let manifest = BundleManifest::parse(&bytes).unwrap();
    (bytes, manifest)
}

#[tokio::test]
async fn bundle_lists_folder_relative_paths() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    write(root, "rel/a.txt", b"alpha");
    write(root, "rel/sub/b.txt", b"beta");
    write(root, "other/c.txt", b"gamma");

    let outcome = run_bundle(&fs_store(root), "rel/").await.unwrap();
    assert_eq!(outcome.folder, "rel");
    assert_eq!(outcome.entries, 2);

    let (bytes, manifest) = manifest_at(root, "rel/.decdn-bundle");
    let listed: Vec<(&str, [u8; 32], Option<u64>)> = manifest
        .entries
        .iter()
        .map(|e| (e.path.as_str(), e.hash, e.size))
        .collect();
    assert_eq!(
        listed,
        [
            ("a.txt", *blake3::hash(b"alpha").as_bytes(), Some(5)),
            ("sub/b.txt", *blake3::hash(b"beta").as_bytes(), Some(4)),
        ]
    );
    assert_eq!(outcome.uri, format!("decdn:{}", hex_of(&bytes)));
}

#[tokio::test]
async fn bundle_excludes_nested_bundle_files() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    write(root, "releases/a.bin", b"one");
    write(root, "releases/v2/b.bin", b"two");
    write(root, "releases/v2/.decdn-bundle", b"not a manifest");
    let store = fs_store(root);

    let first = run_bundle(&store, "releases").await.unwrap();
    let (_, manifest) = manifest_at(root, "releases/.decdn-bundle");
    let paths: Vec<&str> = manifest.entries.iter().map(|e| e.path.as_str()).collect();
    assert_eq!(paths, ["a.bin", "v2/b.bin"]);

    // A rerun ignores its own earlier output, and the inner file stays as it was.
    let again = run_bundle(&store, "releases").await.unwrap();
    assert_eq!(first, again);
    assert_eq!(
        std::fs::read(root.join("releases/v2/.decdn-bundle")).unwrap(),
        b"not a manifest"
    );
}

#[tokio::test]
async fn bundle_uses_meta_hash_when_fingerprint_matches() {
    let objects: Objects = Arc::default();
    {
        let mut map = objects.lock().unwrap();
        for (key, data) in [("pre/rel/a.bin", &b"alpha"[..]), ("pre/rel/b.bin", b"beta")] {
            map.insert(key.into(), (format!("seed-{key}"), data.to_vec()));
        }
    }
    let (endpoint, log) = serve(bucket_handler(Arc::clone(&objects))).await;
    let store = s3_store(endpoint, "pre/", None);
    run_index(&store, false).await.unwrap();

    let before = log.lock().unwrap().len();
    let outcome = run_bundle(&store, "rel").await.unwrap();
    assert_eq!(outcome.entries, 2);
    let source_reads: Vec<String> = log
        .lock()
        .unwrap()
        .iter()
        .skip(before)
        .filter(|s| s.method == "GET" && s.path.contains("/rel/"))
        .map(|s| s.path.clone())
        .collect();
    assert!(source_reads.is_empty(), "{source_reads:?}");

    // The manifest still carries the right hashes.
    let manifest_bytes = objects
        .lock()
        .unwrap()
        .get("pre/rel/.decdn-bundle")
        .unwrap()
        .1
        .clone();
    let manifest = BundleManifest::parse(&manifest_bytes).unwrap();
    let hashes: Vec<[u8; 32]> = manifest.entries.iter().map(|e| e.hash).collect();
    assert_eq!(
        hashes,
        [
            *blake3::hash(b"alpha").as_bytes(),
            *blake3::hash(b"beta").as_bytes()
        ]
    );
}

#[tokio::test]
async fn bundle_hashes_files_the_index_does_not_list() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    write(root, "rel/a.bin", b"alpha");
    let store = fs_store(root);
    run_index(&store, false).await.unwrap();
    write(root, "rel/new.bin", b"fresh");

    run_bundle(&store, "rel").await.unwrap();
    let (_, manifest) = manifest_at(root, "rel/.decdn-bundle");
    let hashes: Vec<[u8; 32]> = manifest.entries.iter().map(|e| e.hash).collect();
    assert_eq!(
        hashes,
        [
            *blake3::hash(b"alpha").as_bytes(),
            *blake3::hash(b"fresh").as_bytes()
        ]
    );
}

#[tokio::test]
async fn bundle_then_index_indexes_manifest() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    write(root, "rel/a.bin", b"alpha");
    let store = fs_store(root);

    let outcome = run_bundle(&store, "rel").await.unwrap();
    let report = run_index(&store, false).await.unwrap();
    assert!(
        report
            .added
            .iter()
            .any(|e| e.path.as_str() == "rel/.decdn-bundle" && e.uri == outcome.uri),
        "{report:?}"
    );
    let hex = outcome.uri.strip_prefix("decdn:").unwrap();
    assert!(root.join(meta_key(hex)).exists());
}

#[tokio::test]
async fn bundle_empty_folder_errors() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    write(root, "other/c.txt", b"gamma");
    write(root, "rel/.decdn-bundle", b"stale");
    let store = fs_store(root);

    let err = run_bundle(&store, "rel").await.unwrap_err();
    assert!(format!("{err:#}").contains("no file"), "{err:#}");
    let err = run_bundle(&store, "missing").await.unwrap_err();
    assert!(format!("{err:#}").contains("no file"), "{err:#}");
    assert_eq!(
        std::fs::read(root.join("rel/.decdn-bundle")).unwrap(),
        b"stale"
    );
}

#[tokio::test]
async fn bundle_rejects_a_folder_outside_the_root() {
    let dir = tempfile::tempdir().unwrap();
    let store = fs_store(dir.path());
    for folder in ["../x", "/abs", ""] {
        assert!(run_bundle(&store, folder).await.is_err(), "{folder:?}");
    }
}

#[tokio::test]
async fn bundle_accepts_a_trailing_slash_and_rejects_a_dot_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    write(root, "releases/a.bin", b"one");
    let store = fs_store(root);

    let outcome = run_bundle(&store, "releases/").await.unwrap();
    assert_eq!(outcome.folder, "releases");
    assert!(root.join("releases/.decdn-bundle").exists());
    assert!(run_bundle(&store, "./releases").await.is_err());
}

#[tokio::test]
async fn bundle_rehashes_a_file_whose_fingerprint_changed() {
    let objects: Objects = Arc::default();
    objects
        .lock()
        .unwrap()
        .insert("pre/rel/a.bin".into(), ("etag-1".into(), b"alpha".to_vec()));
    let (endpoint, log) = serve(bucket_handler(Arc::clone(&objects))).await;
    let store = s3_store(endpoint, "pre/", None);
    run_index(&store, false).await.unwrap();
    objects.lock().unwrap().insert(
        "pre/rel/a.bin".into(),
        ("etag-2".into(), b"changed".to_vec()),
    );

    let before = log.lock().unwrap().len();
    run_bundle(&store, "rel").await.unwrap();
    let opens = log
        .lock()
        .unwrap()
        .iter()
        .skip(before)
        .filter(|s| s.method == "GET" && s.path.ends_with("/rel/a.bin"))
        .count();
    assert_eq!(opens, 1);
    let manifest_bytes = objects
        .lock()
        .unwrap()
        .get("pre/rel/.decdn-bundle")
        .unwrap()
        .1
        .clone();
    let manifest = BundleManifest::parse(&manifest_bytes).unwrap();
    assert_eq!(
        manifest.entries.first().unwrap().hash,
        *blake3::hash(b"changed").as_bytes()
    );
}

#[cfg(unix)]
#[tokio::test]
async fn bundle_errors_when_a_subdirectory_cannot_be_read() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    write(root, "rel/a.bin", b"one");
    write(root, "rel/locked/b.bin", b"two");
    write(root, "sibling/c.bin", b"three");
    let store = fs_store(root);
    let locked = root.join("rel/locked");
    let _restore = crate::commands::origin::test_support::RestoreMode::lock(&locked);
    let unreadable = std::fs::read_dir(&locked).is_err();
    let results = if unreadable {
        Some((
            run_bundle(&store, "rel").await,
            run_bundle(&store, "sibling").await,
        ))
    } else {
        None
    };

    let Some((blocked, sibling)) = results else {
        return; // permissions are not enforced (running as root)
    };
    let err = blocked.unwrap_err();
    assert!(format!("{err:#}").contains("rel/locked"), "{err:#}");
    assert!(!root.join("rel/.decdn-bundle").exists());
    assert_eq!(sibling.unwrap().entries, 1);
}

#[test]
fn serve_hint_names_the_index_command_for_the_root() {
    assert_eq!(
        serve_hint("s3://bkt/site"),
        "run `decdn origin index s3://bkt/site` to serve it"
    );
}
