use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use decdn_bao_range::{MetaHeader, encode_outboard, meta_key};

use super::*;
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

/// Rewrites `rel` and moves its mtime forward, so the fingerprint changes even
/// on a coarse clock.
fn rewrite(root: &Path, rel: &str, data: &[u8]) {
    write(root, rel, data);
    let f = std::fs::OpenOptions::new()
        .write(true)
        .open(root.join(rel))
        .unwrap();
    f.set_modified(SystemTime::now() + Duration::from_secs(60))
        .unwrap();
}

fn hex_of(data: &[u8]) -> String {
    blake3::hash(data).to_hex().to_string()
}

fn uri_of(data: &[u8]) -> String {
    format!("decdn:{}", hex_of(data))
}

/// Every `.meta` file under `root`, sorted.
fn meta_files(root: &Path) -> Vec<PathBuf> {
    let dir = root.join(".decdn");
    if !dir.exists() {
        return Vec::new();
    }
    let mut out: Vec<PathBuf> = walkdir::WalkDir::new(dir)
        .into_iter()
        .map(Result::unwrap)
        .filter(|e| e.file_type().is_file())
        .map(walkdir::DirEntry::into_path)
        .collect();
    out.sort();
    out
}

/// The parsed header of `data`'s `.meta` and the bytes behind it.
fn read_meta(root: &Path, data: &[u8]) -> (MetaHeader, Vec<u8>) {
    let bytes = std::fs::read(root.join(meta_key(&hex_of(data)))).unwrap();
    let (header, len) = MetaHeader::parse(&bytes).unwrap();
    (header, bytes.get(len..).unwrap().to_vec())
}

fn source_paths(header: &MetaHeader) -> Vec<&str> {
    header.sources.iter().map(|s| s.path.as_str()).collect()
}

fn outboard_of(data: &[u8]) -> Vec<u8> {
    encode_outboard(data, data.len() as u64).unwrap().outboard
}

fn paths(entries: &[Indexed]) -> Vec<&str> {
    entries.iter().map(|e| e.path.as_str()).collect()
}

#[tokio::test]
async fn index_writes_meta_for_each_file() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    write(root, "a.bin", b"alpha");
    write(root, "sub/b.bin", b"beta");

    let report = run_index(&fs_store(root), false).await.unwrap();
    assert_eq!(paths(&report.added), ["a.bin", "sub/b.bin"]);
    assert_eq!(report.added.first().unwrap().uri, uri_of(b"alpha"));
    assert_eq!(meta_files(root).len(), 2);

    for (rel, data) in [("a.bin", &b"alpha"[..]), ("sub/b.bin", &b"beta"[..])] {
        let (header, outboard) = read_meta(root, data);
        assert_eq!(source_paths(&header), [rel]);
        assert_eq!(header.size, data.len() as u64);
        assert_eq!(outboard, outboard_of(data));
        assert!(decdn_bao_range::verify_size_proof(
            *blake3::hash(data).as_bytes(),
            header.size,
            &header.size_proof
        ));
    }
}

#[tokio::test]
async fn duplicates_share_one_meta() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    write(root, "a/x", b"same bytes");
    write(root, "b/x", b"same bytes");

    let report = run_index(&fs_store(root), false).await.unwrap();
    assert_eq!(paths(&report.added), ["a/x", "b/x"]);
    assert_eq!(meta_files(root).len(), 1);
    let (header, _) = read_meta(root, b"same bytes");
    assert_eq!(source_paths(&header), ["a/x", "b/x"]);
}

#[tokio::test]
async fn rerun_writes_nothing_on_fs() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    write(root, "a.bin", b"alpha");
    write(root, "b/x", b"dup");
    write(root, "c/x", b"dup");
    let store = fs_store(root);
    run_index(&store, false).await.unwrap();

    // Push every `.meta` mtime into the past: any rewrite moves it to now.
    let past = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000);
    let metas = meta_files(root);
    for m in &metas {
        let f = std::fs::OpenOptions::new().write(true).open(m).unwrap();
        f.set_modified(past).unwrap();
    }

    let report = run_index(&store, false).await.unwrap();
    assert!(report.added.is_empty(), "{:?}", report.added);
    assert!(report.modified.is_empty());
    assert!(report.removed.is_empty());
    assert_eq!(report.unchanged, 3);
    assert_eq!(meta_files(root), metas);
    for m in &metas {
        assert_eq!(std::fs::metadata(m).unwrap().modified().unwrap(), past);
    }
}

#[tokio::test]
async fn rerun_writes_nothing_on_s3() {
    let objects: Objects = Arc::default();
    {
        let mut map = objects.lock().unwrap();
        for (key, data) in [
            ("pre/a.bin", &b"alpha"[..]),
            ("pre/d/x", b"dup"),
            ("pre/e/x", b"dup"),
        ] {
            map.insert(key.into(), (format!("seed-{key}"), data.to_vec()));
        }
    }
    let (endpoint, log) = serve(bucket_handler(Arc::clone(&objects))).await;
    let store = s3_store(endpoint, "pre/", None);

    let first = run_index(&store, false).await.unwrap();
    assert_eq!(paths(&first.added), ["a.bin", "d/x", "e/x"]);
    let metas: Vec<String> = objects
        .lock()
        .unwrap()
        .keys()
        .filter(|k| k.starts_with("pre/.decdn/"))
        .cloned()
        .collect();
    assert_eq!(metas.len(), 2);

    let before = log.lock().unwrap().len();
    let second = run_index(&store, false).await.unwrap();
    assert_eq!(second.unchanged, 3);
    assert!(second.added.is_empty() && second.modified.is_empty() && second.removed.is_empty());
    let writes: Vec<String> = log
        .lock()
        .unwrap()
        .iter()
        .skip(before)
        .filter(|s| s.method == "PUT" || s.method == "DELETE")
        .map(|s| format!("{} {}", s.method, s.path))
        .collect();
    assert!(writes.is_empty(), "{writes:?}");
}

#[tokio::test]
async fn modified_moves_source() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    write(root, "a/x", b"old bytes");
    write(root, "b/y", b"other");
    let store = fs_store(root);
    run_index(&store, false).await.unwrap();

    rewrite(root, "a/x", b"new bytes");
    let report = run_index(&store, false).await.unwrap();
    assert!(report.added.is_empty());
    assert_eq!(paths(&report.modified), ["a/x"]);
    assert_eq!(report.modified.first().unwrap().uri, uri_of(b"new bytes"));
    assert_eq!(report.unchanged, 1);

    let (header, outboard) = read_meta(root, b"new bytes");
    assert_eq!(source_paths(&header), ["a/x"]);
    assert_eq!(outboard, outboard_of(b"new bytes"));
    assert!(!root.join(meta_key(&hex_of(b"old bytes"))).exists());
    assert_eq!(meta_files(root).len(), 2);
}

#[tokio::test]
async fn touched_file_keeps_its_meta_with_a_new_fingerprint() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    write(root, "a.bin", b"stable");
    let store = fs_store(root);
    run_index(&store, false).await.unwrap();
    let (before, _) = read_meta(root, b"stable");

    rewrite(root, "a.bin", b"stable");
    let report = run_index(&store, false).await.unwrap();
    assert_eq!(paths(&report.modified), ["a.bin"]);
    let (after, outboard) = read_meta(root, b"stable");
    assert_eq!(source_paths(&after), ["a.bin"]);
    assert_ne!(before.sources, after.sources);
    assert_eq!(outboard, outboard_of(b"stable"));
}

#[tokio::test]
async fn removed_drops_meta_when_empty() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    write(root, "a.bin", b"alpha");
    write(root, "b.bin", b"beta");
    let store = fs_store(root);
    run_index(&store, false).await.unwrap();

    std::fs::remove_file(root.join("a.bin")).unwrap();
    let report = run_index(&store, false).await.unwrap();
    assert_eq!(report.removed, [SourcePath::new("a.bin").unwrap()]);
    assert_eq!(report.unchanged, 1);
    assert!(!root.join(meta_key(&hex_of(b"alpha"))).exists());
    assert_eq!(meta_files(root).len(), 1);
}

#[tokio::test]
async fn removed_keeps_meta_with_other_sources() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let data = vec![7u8; 40_000];
    write(root, "a/x", &data);
    write(root, "b/x", &data);
    let store = fs_store(root);
    run_index(&store, false).await.unwrap();

    std::fs::remove_file(root.join("b/x")).unwrap();
    let report = run_index(&store, false).await.unwrap();
    assert_eq!(report.removed, [SourcePath::new("b/x").unwrap()]);
    let (header, outboard) = read_meta(root, &data);
    assert_eq!(source_paths(&header), ["a/x"]);
    assert_eq!(outboard, outboard_of(&data));
}

#[tokio::test]
async fn dry_run_writes_nothing_and_prints_uris() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    write(root, "a.bin", b"alpha");
    write(root, "sub/b.bin", b"beta");

    let report = run_index(&fs_store(root), true).await.unwrap();
    assert!(!root.join(".decdn").exists());
    let text = render_human(&report, true);
    assert!(
        text.contains(&format!("{}  a.bin", uri_of(b"alpha"))),
        "{text}"
    );
    assert!(
        text.contains(&format!("{}  sub/b.bin", uri_of(b"beta"))),
        "{text}"
    );
    assert!(text.contains("added 2"), "{text}");

    // A dry run over an indexed tree deletes nothing either.
    run_index(&fs_store(root), false).await.unwrap();
    std::fs::remove_file(root.join("a.bin")).unwrap();
    let report = run_index(&fs_store(root), true).await.unwrap();
    assert_eq!(report.removed.len(), 1);
    assert!(root.join(meta_key(&hex_of(b"alpha"))).exists());
}

#[tokio::test]
async fn json_report_shape() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    write(root, "keep.bin", b"keep");
    write(root, "mod.bin", b"v1");
    write(root, "gone.bin", b"gone");
    let store = fs_store(root);
    run_index(&store, false).await.unwrap();

    rewrite(root, "mod.bin", b"v2");
    std::fs::remove_file(root.join("gone.bin")).unwrap();
    write(root, "new.bin", b"new");
    let report = run_index(&store, false).await.unwrap();
    let json = render_json("ROOT", &report);

    let obj = json.as_object().unwrap();
    let mut keys: Vec<&str> = obj.keys().map(String::as_str).collect();
    keys.sort_unstable();
    assert_eq!(
        keys,
        [
            "added",
            "failed",
            "modified",
            "removed",
            "root",
            "unchanged",
            "warnings"
        ]
    );
    assert_eq!(json["warnings"], serde_json::json!([]));
    assert_eq!(json["failed"], serde_json::json!([]));
    assert_eq!(json["root"], "ROOT");
    assert_eq!(
        json["added"],
        serde_json::json!([{"path": "new.bin", "uri": uri_of(b"new")}])
    );
    assert_eq!(
        json["modified"],
        serde_json::json!([{"path": "mod.bin", "uri": uri_of(b"v2")}])
    );
    assert_eq!(json["removed"], serde_json::json!(["gone.bin"]));
    assert_eq!(json["unchanged"], 1);
}

#[tokio::test]
async fn unparseable_meta_is_rewritten_or_deleted() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    write(root, "a.bin", b"alpha");
    // A broken `.meta` for a file that exists, and one for content that does not.
    write(root, &meta_key(&hex_of(b"alpha")), b"garbage");
    write(root, &meta_key(&hex_of(b"orphan")), b"garbage");

    let report = run_index(&fs_store(root), false).await.unwrap();
    assert_eq!(paths(&report.added), ["a.bin"]);
    assert_eq!(report.warnings.len(), 2, "{:?}", report.warnings);
    let (header, _) = read_meta(root, b"alpha");
    assert_eq!(source_paths(&header), ["a.bin"]);
    assert!(!root.join(meta_key(&hex_of(b"orphan"))).exists());
}

#[tokio::test]
async fn sources_beyond_sixteen_are_left_out_with_a_warning() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    for i in 0..17 {
        write(root, &format!("copy{i:02}.bin"), b"popular");
    }
    let store = fs_store(root);
    let report = run_index(&store, false).await.unwrap();
    let (header, _) = read_meta(root, b"popular");
    assert_eq!(header.sources.len(), 16);
    assert!(!source_paths(&header).contains(&"copy16.bin"));
    assert!(
        report.warnings.iter().any(|w| w.contains("copy16.bin")),
        "{:?}",
        report.warnings
    );

    let meta = root.join(meta_key(&hex_of(b"popular")));
    let past = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000);
    std::fs::OpenOptions::new()
        .write(true)
        .open(&meta)
        .unwrap()
        .set_modified(past)
        .unwrap();
    run_index(&store, false).await.unwrap();
    assert_eq!(std::fs::metadata(&meta).unwrap().modified().unwrap(), past);
}

#[tokio::test]
async fn a_path_pushed_past_the_cap_counts_as_removed() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    for i in 1..=16 {
        write(root, &format!("copy{i:02}.bin"), b"popular");
    }
    let store = fs_store(root);
    run_index(&store, false).await.unwrap();

    // `copy00.bin` sorts first, so `copy16.bin` leaves the full header.
    write(root, "copy00.bin", b"popular");
    let report = run_index(&store, false).await.unwrap();
    assert_eq!(paths(&report.added), ["copy00.bin"]);
    assert_eq!(report.removed, [SourcePath::new("copy16.bin").unwrap()]);
    assert_eq!(report.unchanged, 15);
    assert!(
        report.warnings.iter().any(|w| w.contains("copy16.bin")),
        "{:?}",
        report.warnings
    );
    let json = render_json("r", &report);
    assert_eq!(json["removed"], serde_json::json!(["copy16.bin"]));
    let (header, _) = read_meta(root, b"popular");
    assert!(source_paths(&header).contains(&"copy00.bin"));
    assert!(!source_paths(&header).contains(&"copy16.bin"));
}

#[tokio::test]
async fn a_path_two_metas_list_heals_to_one() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    write(root, "a.bin", b"current");
    let store = fs_store(root);
    run_index(&store, false).await.unwrap();
    let current_fp = store
        .list_objects()
        .await
        .unwrap()
        .objects
        .into_iter()
        .next()
        .unwrap()
        .fingerprint;

    // A stale `.meta` for other content also lists `a.bin`.
    let stale = b"stale content";
    let encoded = encode_outboard(&stale[..], stale.len() as u64).unwrap();
    let header = MetaHeader {
        size: encoded.size,
        size_proof: encoded.size_proof,
        sources: vec![Source {
            path: SourcePath::new("a.bin").unwrap(),
            fingerprint: Fingerprint {
                size: stale.len() as u64,
                version: decdn_bao_range::Version::MtimeNs(1),
            },
        }],
    };
    write(
        root,
        &meta_key(&encoded.hash_hex),
        &encode_meta(&header, &encoded.outboard).unwrap(),
    );

    let report = run_index(&store, false).await.unwrap();
    assert!(report.added.is_empty(), "{:?}", report.added);
    let listing: Vec<(PathBuf, MetaHeader)> = meta_files(root)
        .into_iter()
        .map(|p| {
            let bytes = std::fs::read(&p).unwrap();
            (p, MetaHeader::parse(&bytes).unwrap().0)
        })
        .collect();
    let listing_a: Vec<&MetaHeader> = listing
        .iter()
        .map(|(_, h)| h)
        .filter(|h| source_paths(h).contains(&"a.bin"))
        .collect();
    assert_eq!(listing_a.len(), 1, "{listing:?}");
    let source = listing_a.first().unwrap().sources.first().unwrap();
    assert_eq!(source.fingerprint, current_fp);
    let (header, _) = read_meta(root, b"current");
    assert_eq!(source_paths(&header), ["a.bin"]);
    assert!(!root.join(meta_key(&encoded.hash_hex)).exists());

    let past = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000);
    let metas = meta_files(root);
    for m in &metas {
        let f = std::fs::OpenOptions::new().write(true).open(m).unwrap();
        f.set_modified(past).unwrap();
    }
    let again = run_index(&store, false).await.unwrap();
    assert_eq!(again.unchanged, 1);
    assert!(again.added.is_empty() && again.modified.is_empty() && again.removed.is_empty());
    assert_eq!(meta_files(root), metas);
    for m in &metas {
        assert_eq!(std::fs::metadata(m).unwrap().modified().unwrap(), past);
    }
}

#[tokio::test]
async fn scan_meta_maps_each_source_to_its_hash() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    write(root, "a/x", b"dup");
    write(root, "b/x", b"dup");
    write(root, "c.bin", b"single");
    let store = fs_store(root);
    run_index(&store, false).await.unwrap();

    let listed = store.list_objects().await.unwrap().objects;
    let map = scan_meta(&store).await.unwrap();
    assert_eq!(map.len(), 3);
    for object in listed {
        let (hash, fp) = map.get(&object.path).unwrap();
        let data = std::fs::read(root.join(object.path.as_str())).unwrap();
        assert_eq!(hash, blake3::hash(&data).as_bytes());
        assert_eq!(*fp, object.fingerprint);
    }
}

#[test]
fn json_report_lists_warnings_and_failed_paths() {
    let report = IndexReport {
        warnings: vec!["cannot hash a.bin: denied".into()],
        failed: vec![(SourcePath::new("a.bin").unwrap(), "denied".into())],
        ..IndexReport::default()
    };
    let json = render_json("r", &report);
    assert_eq!(
        json["warnings"],
        serde_json::json!(["cannot hash a.bin: denied"])
    );
    assert_eq!(
        json["failed"],
        serde_json::json!([{"path": "a.bin", "error": "denied"}])
    );
}

#[test]
fn human_report_ends_with_a_summary() {
    let report = IndexReport {
        added: vec![Indexed {
            path: SourcePath::new("a.bin").unwrap(),
            uri: "decdn:00".into(),
        }],
        removed: vec![SourcePath::new("gone").unwrap()],
        unchanged: 4,
        ..IndexReport::default()
    };
    let text = render_human(&report, false);
    assert_eq!(
        text,
        "decdn:00  a.bin\nadded 1, modified 0, removed 1, unchanged 4\n"
    );
}

/// A `.meta` whose outboard is cut short is written again from its source.
#[tokio::test]
async fn truncated_outboard_heals_on_the_next_run() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let data = vec![3u8; 40_000];
    write(root, "a.bin", &data);
    let store = fs_store(root);
    run_index(&store, false).await.unwrap();

    let meta = root.join(meta_key(&hex_of(&data)));
    let bytes = std::fs::read(&meta).unwrap();
    std::fs::write(&meta, &bytes[..bytes.len() - 5]).unwrap();

    let report = run_index(&store, false).await.unwrap();
    assert!(
        report.warnings.iter().any(|w| w.contains(".meta")),
        "{:?}",
        report.warnings
    );
    assert_eq!(std::fs::read(&meta).unwrap(), bytes);
}

/// A `.meta` whose size proof does not verify is written again from its source.
#[tokio::test]
async fn corrupted_size_proof_heals_on_the_next_run() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let data = vec![4u8; 40_000];
    write(root, "a.bin", &data);
    let store = fs_store(root);
    run_index(&store, false).await.unwrap();

    let meta = root.join(meta_key(&hex_of(&data)));
    let healthy = std::fs::read(&meta).unwrap();
    let (mut header, outboard) = read_meta(root, &data);
    let mut proof = header.size_proof.to_vec();
    proof[0] ^= 1;
    header.size_proof = Bytes::from(proof);
    std::fs::write(&meta, encode_meta(&header, &outboard).unwrap()).unwrap();

    let report = run_index(&store, false).await.unwrap();
    assert!(
        report.warnings.iter().any(|w| w.contains(".meta")),
        "{:?}",
        report.warnings
    );
    assert_eq!(std::fs::read(&meta).unwrap(), healthy);
}

/// One unreadable directory does not stop the run: the other files are
/// indexed, the stored sources under it are kept, and a warning names it.
#[cfg(unix)]
#[tokio::test]
async fn index_keeps_sources_under_an_unreadable_subdirectory() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    write(root, "a.bin", b"alpha");
    write(root, "locked/b.bin", b"beta");
    let store = fs_store(root);
    run_index(&store, false).await.unwrap();
    let beta_meta = std::fs::read(root.join(meta_key(&hex_of(b"beta")))).unwrap();

    write(root, "c.bin", b"gamma");
    let locked = root.join("locked");
    let _restore = crate::commands::origin::test_support::RestoreMode::lock(&locked);
    if std::fs::read_dir(&locked).is_ok() {
        return; // permissions are not enforced (running as root)
    }
    let report = run_index(&store, false).await.unwrap();

    assert_eq!(paths(&report.added), ["c.bin"]);
    assert!(report.removed.is_empty(), "{:?}", report.removed);
    assert_eq!(report.unchanged, 2);
    assert!(
        report.warnings.iter().any(|w| w.contains("locked")),
        "{:?}",
        report.warnings
    );
    assert_eq!(
        std::fs::read(root.join(meta_key(&hex_of(b"beta")))).unwrap(),
        beta_meta
    );
    let (header, _) = read_meta(root, b"gamma");
    assert_eq!(source_paths(&header), ["c.bin"]);
}

/// An unreadable root stops the run before it writes anything.
#[cfg(unix)]
#[tokio::test]
async fn index_writes_nothing_when_the_root_cannot_be_read() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("root");
    write(&root, "a.bin", b"alpha");
    let store = fs_store(&root);
    run_index(&store, false).await.unwrap();
    std::fs::remove_file(root.join("a.bin")).unwrap();
    let before = meta_files(&root);

    let restore = crate::commands::origin::test_support::RestoreMode::lock(&root);
    if std::fs::read_dir(&root).is_ok() {
        return; // permissions are not enforced (running as root)
    }
    let real = run_index(&store, false).await;
    let dry = run_index(&store, true).await;
    drop(restore);

    for result in [real, dry] {
        assert!(result.is_err(), "an unreadable root must stop the run");
    }
    assert_eq!(meta_files(&root), before);
}

fn scopes(raw: &[&str]) -> Vec<SourcePath> {
    parse_scopes(&raw.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>()).unwrap()
}

/// Pushes every `.meta` mtime into the past, so a rewrite shows as a fresh
/// mtime. Returns the files and that time.
fn age_metas(root: &Path) -> (Vec<PathBuf>, SystemTime) {
    let past = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000);
    let metas = meta_files(root);
    for m in &metas {
        let f = std::fs::OpenOptions::new().write(true).open(m).unwrap();
        f.set_modified(past).unwrap();
    }
    (metas, past)
}

#[test]
fn scopes_trim_a_trailing_slash_and_drop_nested_paths() {
    let got = scopes(&["b/", "a/x", "a", "a/y/z.bin", "ab"]);
    let names: Vec<&str> = got.iter().map(SourcePath::as_str).collect();
    assert_eq!(names, ["a", "ab", "b"]);
    for bad in ["../x", "/abs", ".decdn/00", ""] {
        assert!(
            parse_scopes(&[bad.to_owned()]).is_err(),
            "{bad:?} must be refused"
        );
    }
}

#[tokio::test]
async fn scoped_run_indexes_only_its_paths() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    write(root, "new/a.bin", b"alpha");
    write(root, "new/sub/b.bin", b"beta");
    write(root, "newer.bin", b"not in scope");
    write(root, "old/c.bin", b"gamma");

    let report = run_scoped(&fs_store(root), &scopes(&["new"]), false)
        .await
        .unwrap();
    assert_eq!(paths(&report.added), ["new/a.bin", "new/sub/b.bin"]);
    assert_eq!(report.added.first().unwrap().uri, uri_of(b"alpha"));
    assert_eq!(meta_files(root).len(), 2);
    let (header, outboard) = read_meta(root, b"alpha");
    assert_eq!(source_paths(&header), ["new/a.bin"]);
    assert_eq!(outboard, outboard_of(b"alpha"));
    assert!(!root.join(meta_key(&hex_of(b"gamma"))).exists());
    assert!(!root.join(meta_key(&hex_of(b"not in scope"))).exists());
}

#[tokio::test]
async fn scoped_run_adds_a_source_and_leaves_every_other_meta() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    write(root, "v1/model.bin", b"weights");
    write(root, "v1/config.json", b"config v1");
    let store = fs_store(root);
    run_index(&store, false).await.unwrap();
    let config_meta = root.join(meta_key(&hex_of(b"config v1")));
    let (_, past) = age_metas(root);

    // A new revision: one file shares the old weights, one file is new.
    write(root, "v2/model.bin", b"weights");
    write(root, "v2/config.json", b"config v2");
    let report = run_scoped(&store, &scopes(&["v2"]), false).await.unwrap();

    assert_eq!(paths(&report.added), ["v2/config.json", "v2/model.bin"]);
    let (header, outboard) = read_meta(root, b"weights");
    assert_eq!(source_paths(&header), ["v1/model.bin", "v2/model.bin"]);
    assert_eq!(outboard, outboard_of(b"weights"));
    let (header, _) = read_meta(root, b"config v2");
    assert_eq!(source_paths(&header), ["v2/config.json"]);
    assert_eq!(
        std::fs::metadata(&config_meta).unwrap().modified().unwrap(),
        past,
        "a `.meta` no scoped file hashes to is not touched"
    );
}

#[tokio::test]
async fn scoped_rerun_writes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    write(root, "up/a.bin", b"alpha");
    write(root, "up/b.bin", b"beta");
    let store = fs_store(root);
    run_scoped(&store, &scopes(&["up"]), false).await.unwrap();
    let (metas, past) = age_metas(root);

    let report = run_scoped(&store, &scopes(&["up"]), false).await.unwrap();
    assert!(report.added.is_empty() && report.modified.is_empty());
    assert_eq!(report.unchanged, 2);
    for m in &metas {
        assert_eq!(std::fs::metadata(m).unwrap().modified().unwrap(), past);
    }
}

/// A modified file serves its new content at once; its old hash keeps the
/// path as a stale source until a run over the whole root drops it.
#[tokio::test]
async fn scoped_run_adds_new_content_now_and_a_full_run_drops_the_old() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    write(root, "track.mp3", b"take one");
    let store = fs_store(root);
    run_index(&store, false).await.unwrap();

    rewrite(root, "track.mp3", b"take two");
    let report = run_scoped(&store, &scopes(&["track.mp3"]), false)
        .await
        .unwrap();
    assert_eq!(paths(&report.added), ["track.mp3"]);
    assert_eq!(report.added.first().unwrap().uri, uri_of(b"take two"));
    let (header, _) = read_meta(root, b"take two");
    assert_eq!(source_paths(&header), ["track.mp3"]);
    let (stale, _) = read_meta(root, b"take one");
    assert_eq!(source_paths(&stale), ["track.mp3"], "the old hash is stale");

    let full = run_index(&store, false).await.unwrap();
    assert_eq!(full.unchanged, 1);
    assert!(!root.join(meta_key(&hex_of(b"take one"))).exists());
}

#[tokio::test]
async fn scoped_run_updates_a_touched_file_in_place() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    write(root, "a.bin", b"alpha");
    let store = fs_store(root);
    run_index(&store, false).await.unwrap();

    rewrite(root, "a.bin", b"alpha");
    let report = run_scoped(&store, &scopes(&["a.bin"]), false)
        .await
        .unwrap();
    assert_eq!(paths(&report.modified), ["a.bin"]);
    let rerun = run_index(&store, false).await.unwrap();
    assert_eq!(rerun.unchanged, 1, "the new fingerprint is stored");
}

#[tokio::test]
async fn scoped_run_warns_on_a_missing_path_and_writes_nothing_on_a_dry_run() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    write(root, "a.bin", b"alpha");
    let store = fs_store(root);

    let report = run_scoped(&store, &scopes(&["gone", "a.bin"]), true)
        .await
        .unwrap();
    assert_eq!(paths(&report.added), ["a.bin"]);
    assert!(
        report
            .warnings
            .iter()
            .any(|w| w.contains("gone holds no file")),
        "{:?}",
        report.warnings
    );
    assert!(meta_files(root).is_empty(), "a dry run writes nothing");
}

#[tokio::test]
async fn scoped_run_leaves_a_full_meta_as_it_is() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    for i in 0..MAX_SOURCES {
        write(root, &format!("copies/{i:02}"), b"common");
    }
    let store = fs_store(root);
    run_index(&store, false).await.unwrap();
    let (_, past) = age_metas(root);

    write(root, "late/copy", b"common");
    let report = run_scoped(&store, &scopes(&["late"]), false).await.unwrap();
    assert!(report.added.is_empty());
    assert!(
        report
            .warnings
            .iter()
            .any(|w| w.contains("left out: late/copy")),
        "{:?}",
        report.warnings
    );
    let meta = root.join(meta_key(&hex_of(b"common")));
    assert_eq!(std::fs::metadata(meta).unwrap().modified().unwrap(), past);
}

/// On a bucket, a scoped run lists only its prefix and reads and writes only
/// the `.meta` of the hashes it finds: its requests do not grow with the
/// bucket.
#[tokio::test]
async fn scoped_run_on_s3_touches_only_its_prefix_and_hashes() {
    let objects: Objects = Arc::default();
    {
        let mut map = objects.lock().unwrap();
        for i in 0..50 {
            map.insert(
                format!("pre/old/{i}.bin"),
                (format!("seed-{i}"), format!("old {i}").into_bytes()),
            );
        }
        map.insert("pre/new/a.bin".into(), ("seed-a".into(), b"alpha".to_vec()));
        map.insert("pre/new/b.bin".into(), ("seed-b".into(), b"alpha".to_vec()));
        map.insert("pre/newer.bin".into(), ("seed-n".into(), b"other".to_vec()));
    }
    let (endpoint, log) = serve(bucket_handler(Arc::clone(&objects))).await;
    let store = s3_store(endpoint, "pre/", None);

    let report = run_scoped(&store, &scopes(&["new"]), false).await.unwrap();
    assert_eq!(paths(&report.added), ["new/a.bin", "new/b.bin"]);

    let seen = log.lock().unwrap().clone();
    let lists: Vec<&str> = seen
        .iter()
        .filter(|s| s.query.contains("list-type=2"))
        .map(|s| s.query.as_str())
        .collect();
    assert_eq!(lists.len(), 1, "{lists:?}");
    assert!(
        lists.iter().all(|q| q.contains("prefix=pre%2Fnew")),
        "{lists:?}"
    );
    let meta = format!("/bkt/pre/{}", meta_key(&hex_of(b"alpha")));
    let touched: Vec<String> = seen
        .iter()
        .filter(|s| s.path.contains(".decdn"))
        .map(|s| format!("{} {}", s.method, s.path))
        .collect();
    // Two files share the hash: its `.meta` is read once, then written as
    // each file joins it.
    assert_eq!(
        touched,
        [
            format!("GET {meta}"),
            format!("PUT {meta}"),
            format!("PUT {meta}")
        ]
    );
    let metas = objects
        .lock()
        .unwrap()
        .keys()
        .filter(|k| k.starts_with("pre/.decdn/"))
        .count();
    assert_eq!(metas, 1);
}
