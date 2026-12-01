//! End to end for `decdn origin index` (issue #3038): the binary indexes a
//! directory in place, and a cache engine over that directory as a
//! filesystem origin serves each blob from its own path.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic
)]

use std::path::Path;
use std::process::Command;
use std::sync::Arc;

use bytes::Bytes;
use decdn_cache::range_pull::align_range;
use decdn_cache::{
    ANY_NAMESPACE, CHUNK_GROUP_BYTES, CacheEngine, FilesystemOrigin, Hash, Origin, OriginRoot,
};

fn decdn(args: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_decdn"))
        .args(args)
        .output()
        .expect("run decdn")
}

fn payload(len: u64, seed: u8) -> Vec<u8> {
    (0..len)
        .map(|i| u8::try_from(i % 251).unwrap().wrapping_add(seed))
        .collect()
}

/// Pulls the whole blob from the origin and reads it back from the cache.
async fn serve_whole(engine: &CacheEngine, data: &[u8]) -> Bytes {
    let hash = Hash::from_bytes(*blake3::hash(data).as_bytes());
    let size = data.len() as u64;
    let aligned = align_range(0, 0, size).unwrap();
    let mut wire = engine
        .origin_range_wire(hash, ANY_NAMESPACE, &aligned)
        .await
        .unwrap();
    let mut bytes = Vec::new();
    while let Some(chunk) = wire.next_chunk().await {
        bytes.extend_from_slice(&chunk.unwrap());
    }
    engine
        .admit_bao_stream(
            hash,
            aligned.chunk_ranges().clone(),
            size,
            Bytes::from(bytes),
            None,
        )
        .await
        .map_err(|(_, e)| e)
        .unwrap();
    engine.export_range(hash, 0, size).await.unwrap()
}

fn write(root: &Path, rel: &str, data: &[u8]) {
    let path = root.join(rel);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, data).unwrap();
}

#[tokio::test]
async fn indexed_tree_serves_from_its_own_paths() {
    let tree = tempfile::tempdir().unwrap();
    let root = tree.path();
    let big = payload(5 * CHUNK_GROUP_BYTES + 123, 0);
    let small = payload(1000, 7);
    write(root, "releases/v2/app.iso", &big);
    write(root, "releases/latest/app.iso", &big);
    write(root, "notes.txt", &small);

    let out = decdn(&["origin", "index", "--json", root.to_str().unwrap()]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let report: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(report["added"].as_array().unwrap().len(), 3);
    let big_uri = format!("decdn:{}", blake3::hash(&big).to_hex());
    assert!(
        report["added"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e["path"] == "releases/v2/app.iso" && e["uri"] == big_uri.as_str()),
        "{report}"
    );

    // The publisher's files stay where they are.
    assert_eq!(
        std::fs::read(root.join("releases/v2/app.iso")).unwrap(),
        big
    );

    let origin = Arc::new(FilesystemOrigin::new(root).await.unwrap()) as Arc<dyn Origin>;
    let cache = tempfile::tempdir().unwrap();
    let engine = CacheEngine::open(
        cache.path(),
        vec![OriginRoot {
            origin,
            namespaces: vec![[1; 32]],
        }],
        64,
    )
    .await
    .unwrap();
    assert_eq!(serve_whole(&engine, &big).await.as_ref(), big.as_slice());
    assert_eq!(
        serve_whole(&engine, &small).await.as_ref(),
        small.as_slice()
    );

    // A rerun over the unchanged tree reports every file unchanged.
    let out = decdn(&["origin", "index", root.to_str().unwrap()]);
    assert!(out.status.success());
    let text = String::from_utf8(out.stdout).unwrap();
    assert_eq!(text, "added 0, modified 0, removed 0, unchanged 3\n");
}
