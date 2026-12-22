use super::*;
use std::path::PathBuf;

#[test]
fn validate_relpath_rejects_parent_dir() {
    let rel = PathBuf::from("foo/../bar");
    let err = validate_relpath(&rel).unwrap_err();
    let msg = format!("{err:#}");
    assert!(msg.contains("parent-dir"), "msg was: {msg}");
    assert!(msg.contains(".."), "msg was: {msg}");
}

#[cfg(unix)]
#[test]
fn validate_relpath_rejects_absolute_unix() {
    let rel = PathBuf::from("/etc/passwd");
    let err = validate_relpath(&rel).unwrap_err();
    let msg = format!("{err:#}");
    assert!(msg.contains("root-dir"), "msg was: {msg}");
}

#[test]
fn validate_relpath_rejects_current_dir() {
    let rel = PathBuf::from("./a/b");
    let err = validate_relpath(&rel).unwrap_err();
    let msg = format!("{err:#}");
    assert!(msg.contains("current-dir"), "msg was: {msg}");
}

#[test]
fn validate_relpath_rejects_empty() {
    let err = validate_relpath(Path::new("")).unwrap_err();
    assert!(format!("{err:#}").contains("empty"));
}

#[test]
fn validate_relpath_rejects_an_unportable_component() {
    for (rel, bad) in [
        ("dir/README.", "README."),
        // After a plain component: at the front, Windows parses `a:` as a drive.
        ("dir/a:b/c", "a:b"),
        ("x/\u{1b}[2J", "\u{1b}[2J"),
        ("NUL", "NUL"),
    ] {
        let err = validate_relpath(Path::new(rel)).unwrap_err();
        let msg = format!("{err:#}");
        assert!(
            msg.contains(&format!("rejected component {bad:?}")),
            "{rel:?}: {msg}"
        );
        assert!(!msg.chars().any(char::is_control), "{msg:?}");
    }
}

#[test]
fn validate_relpath_joins_with_posix_slash() {
    let p = PathBuf::from("a").join("b").join("c.txt");
    let s = validate_relpath(&p).unwrap();
    assert_eq!(s, "a/b/c.txt");
}

#[test]
fn build_glob_set_compiles_pattern() {
    let g = build_glob_set(&["*.log".to_string()], "--exclude").unwrap();
    assert!(g.is_match("file.log"));
    assert!(!g.is_match("file.txt"));
}

#[test]
fn build_glob_set_combines_multiple_patterns() {
    let g = build_glob_set(&["*.log".to_string(), "tmp/*".to_string()], "--exclude").unwrap();
    assert!(g.is_match("a.log"));
    assert!(g.is_match("tmp/x"));
    assert!(!g.is_match("src/main.rs"));
}

#[test]
fn build_glob_set_rejects_invalid_pattern() {
    let err = build_glob_set(&["[".to_string()], "--exclude").unwrap_err();
    let msg = format!("{err:#}");
    assert!(msg.contains("invalid --exclude pattern"), "msg was: {msg}");
}

#[test]
fn b3_hex_str_format_matches_documented_shape() {
    let h = blake3::hash(b"");
    let s = b3_hex_str(h);
    assert_eq!(s.len(), 64);
    assert!(s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')));
}

#[test]
fn serialize_canonical_emits_struct_field_order_no_newline() {
    let entries = vec![BundleEntry {
        path: "a.txt".into(),
        hash: "abc".into(),
        size: 12,
    }];
    let bytes = serialize_canonical(&entries).unwrap();
    let s = std::str::from_utf8(&bytes).unwrap();
    assert_eq!(
        s,
        "{\"version\":1,\"entries\":[{\"path\":\"a.txt\",\"hash\":\"abc\",\"size\":12}]}"
    );
    assert!(!s.ends_with('\n'));
}

#[test]
fn serialize_canonical_empty_entries() {
    let bytes = serialize_canonical(&[]).unwrap();
    assert_eq!(
        std::str::from_utf8(&bytes).unwrap(),
        "{\"version\":1,\"entries\":[]}"
    );
}

/// A manifest this writer emits parses as one, with every hash and size it
/// wrote: the writer's hash form is the form the reader accepts.
#[test]
fn serialize_canonical_output_parses_as_a_manifest() {
    let whole = blake3::hash(b"whole");
    let entries = vec![BundleEntry {
        path: "model.safetensors".into(),
        hash: b3_hex_str(whole),
        size: 100,
    }];
    let bytes = serialize_canonical(&entries).unwrap();
    let manifest = decdn_client::bundle::BundleManifest::parse(&bytes).unwrap();
    let [entry] = manifest.entries.as_slice() else {
        panic!("one entry: {:?}", manifest.entries);
    };
    assert_eq!(entry.path, "model.safetensors");
    assert_eq!(entry.hash, *whole.as_bytes());
    assert_eq!(entry.size, Some(100));
}
