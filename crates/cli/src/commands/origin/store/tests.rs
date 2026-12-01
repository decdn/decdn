use std::collections::HashMap;
use std::convert::Infallible;
use std::fmt::Write as _;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use decdn_bao_range::{Version, meta_key};
use http_body_util::{BodyExt as _, Full};
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use rusty_s3::Credentials;

use super::*;

const HASH_HEX: &str = "ab00000000000000000000000000000000000000000000000000000000000001";

fn fs_store(dir: &std::path::Path) -> OriginStore {
    OriginStore::Fs(FsStore::new(dir.to_path_buf()))
}

fn paths(listing: &ObjectListing) -> Vec<&str> {
    listing.objects.iter().map(|o| o.path.as_str()).collect()
}

#[tokio::test]
async fn open_rejects_http_root() {
    let opts = S3Opts::default();
    for root in ["http://example.com/origin", "https://example.com/origin"] {
        let err = OriginStore::open(root, &opts).await.unwrap_err();
        let text = format!("{err:#}");
        assert!(text.contains("read-only"), "{text}");
        assert!(text.contains("index the directory or bucket"), "{text}");
    }
}

#[tokio::test]
async fn open_path_is_fs_and_missing_dir_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let store = OriginStore::open(dir.path().to_str().unwrap(), &S3Opts::default())
        .await
        .unwrap();
    assert!(matches!(store, OriginStore::Fs(_)));
    let missing = dir.path().join("absent");
    assert!(
        OriginStore::open(missing.to_str().unwrap(), &S3Opts::default())
            .await
            .is_err()
    );
}

#[test]
fn s3_root_parses_bucket_and_prefix() {
    assert_eq!(
        parse_s3_root("s3://b").unwrap(),
        ("b".into(), String::new())
    );
    assert_eq!(
        parse_s3_root("s3://b/").unwrap(),
        ("b".into(), String::new())
    );
    assert_eq!(
        parse_s3_root("s3://b/x/y").unwrap(),
        ("b".into(), "x/y/".into())
    );
    assert_eq!(
        parse_s3_root("s3://b/x/y/").unwrap(),
        ("b".into(), "x/y/".into())
    );
    assert!(parse_s3_root("s3:///x").is_err());
}

#[test]
fn missing_credentials_name_the_variables() {
    let err = credentials_from(|_| None).unwrap_err();
    let text = format!("{err:#}");
    assert!(text.contains("AWS_ACCESS_KEY_ID"), "{text}");
    assert!(text.contains("AWS_SECRET_ACCESS_KEY"), "{text}");
}

#[tokio::test]
async fn fs_list_skips_decdn_and_symlinks() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    std::fs::write(root.join("a.bin"), b"aaaa").unwrap();
    std::fs::create_dir_all(root.join("sub")).unwrap();
    std::fs::write(root.join("sub/b.bin"), b"bb").unwrap();
    std::fs::create_dir_all(root.join(".decdn/ab")).unwrap();
    std::fs::write(root.join(".decdn/ab/x.meta"), b"meta").unwrap();
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(root.join("a.bin"), root.join("link.bin")).unwrap();
        std::os::unix::fs::symlink(root.join("sub"), root.join("linkdir")).unwrap();
    }

    let listing = fs_store(root).list_objects().await.unwrap();
    assert_eq!(paths(&listing), ["a.bin", "sub/b.bin"]);
    assert!(listing.skipped.is_empty());
    let a = listing.objects.first().unwrap();
    assert_eq!(a.fingerprint.size, 4);
    assert!(matches!(a.fingerprint.version, Version::MtimeNs(n) if n > 0));
}

#[cfg(unix)]
#[tokio::test]
async fn fs_list_reports_paths_that_cannot_be_sources() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("ok.bin"), b"x").unwrap();
    std::fs::write(dir.path().join("back\\slash"), b"x").unwrap();

    let listing = fs_store(dir.path()).list_objects().await.unwrap();
    assert_eq!(paths(&listing), ["ok.bin"]);
    assert_eq!(listing.skipped.len(), 1);
    let (name, reason) = listing.skipped.first().unwrap();
    assert_eq!(name, "back\\slash");
    assert!(reason.contains("backslash"), "{reason}");
}

#[tokio::test]
async fn fs_put_then_read_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let store = fs_store(dir.path());
    let key = meta_key(HASH_HEX);
    let body: Vec<u8> = (0..100u8).collect();
    store.put(&key, body.clone()).await.unwrap();

    let head = store.read_prefix(&key, 10).await.unwrap().unwrap();
    assert_eq!(head.as_ref(), body.get(..10).unwrap());
    let all = store.read_prefix(&key, 1000).await.unwrap().unwrap();
    assert_eq!(all.as_ref(), body.as_slice());
    let tail = store.read_from(&key, 90).await.unwrap();
    assert_eq!(tail.as_ref(), body.get(90..).unwrap());
    assert!(store.read_from(&key, 100).await.unwrap().is_empty());
    assert!(
        store
            .read_prefix(&meta_key(&"cd".repeat(32)), 10)
            .await
            .unwrap()
            .is_none()
    );

    let metas = store.list_meta().await.unwrap();
    assert_eq!(metas.len(), 1);
    assert_eq!(metas.first().unwrap().first(), Some(&0xab));

    // A put overwrites and leaves no temp file behind.
    store.put(&key, b"new".to_vec()).await.unwrap();
    let all = store.read_prefix(&key, 1000).await.unwrap().unwrap();
    assert_eq!(all.as_ref(), b"new");
    let shard = dir.path().join(".decdn/ab");
    assert_eq!(std::fs::read_dir(shard).unwrap().count(), 1);

    store.delete(&key).await.unwrap();
    assert!(store.read_prefix(&key, 10).await.unwrap().is_none());
    store.delete(&key).await.unwrap();
    assert!(store.list_meta().await.unwrap().is_empty());
}

#[tokio::test]
async fn fs_rejects_keys_that_leave_the_root() {
    let dir = tempfile::tempdir().unwrap();
    let store = fs_store(dir.path());
    for key in ["../x", "/abs", "a/../b", "a//b", ""] {
        assert!(store.put(key, vec![1]).await.is_err(), "{key}");
        assert!(store.read_prefix(key, 1).await.is_err(), "{key}");
    }
}

#[tokio::test]
async fn fs_fingerprint_changes_on_rewrite() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("a.bin");
    std::fs::write(&file, b"1234").unwrap();
    let store = fs_store(dir.path());
    let before = store.list_objects().await.unwrap();

    std::fs::write(&file, b"12345").unwrap();
    let grown = store.list_objects().await.unwrap();
    assert_ne!(
        before.objects.first().unwrap().fingerprint,
        grown.objects.first().unwrap().fingerprint
    );

    // Same size, later mtime.
    let f = std::fs::OpenOptions::new().write(true).open(&file).unwrap();
    let later = std::time::SystemTime::now() + std::time::Duration::from_secs(5);
    f.set_modified(later).unwrap();
    let touched = store.list_objects().await.unwrap();
    let (g, t) = (
        &grown.objects.first().unwrap().fingerprint,
        &touched.objects.first().unwrap().fingerprint,
    );
    assert_eq!(g.size, t.size);
    assert_ne!(g.version, t.version);
}

#[tokio::test]
async fn fs_reader_streams_the_file() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join("d")).unwrap();
    std::fs::write(dir.path().join("d/f.bin"), b"hello").unwrap();
    let store = fs_store(dir.path());
    let path = SourcePath::new("d/f.bin").unwrap();
    let mut reader = store.reader(&path).await.unwrap();
    let out = tokio::task::spawn_blocking(move || {
        let mut out = Vec::new();
        reader.read_to_end(&mut out).map(|_| out)
    })
    .await
    .unwrap()
    .unwrap();
    assert_eq!(out, b"hello");
}

/// One request the stub server saw.
#[derive(Debug, Clone)]
struct Seen {
    method: String,
    path: String,
    query: String,
    range: Option<String>,
    body: Vec<u8>,
}

type Handler = Arc<dyn Fn(&Seen) -> Response<Full<Bytes>> + Send + Sync>;

/// Serve `handler` on a loopback port. Returns the endpoint and the requests seen.
async fn serve(handler: Handler) -> (url::Url, Arc<Mutex<Vec<Seen>>>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let log: Arc<Mutex<Vec<Seen>>> = Arc::default();
    let seen_log = Arc::clone(&log);
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            let handler = Arc::clone(&handler);
            let log = Arc::clone(&seen_log);
            tokio::spawn(async move {
                let service = service_fn(move |req: Request<hyper::body::Incoming>| {
                    let handler = Arc::clone(&handler);
                    let log = Arc::clone(&log);
                    async move {
                        let (parts, body) = req.into_parts();
                        let body = body
                            .collect()
                            .await
                            .map(http_body_util::Collected::to_bytes)
                            .unwrap_or_default();
                        let seen = Seen {
                            method: parts.method.to_string(),
                            path: parts.uri.path().to_owned(),
                            query: parts.uri.query().unwrap_or_default().to_owned(),
                            range: parts
                                .headers
                                .get("range")
                                .and_then(|v| v.to_str().ok())
                                .map(str::to_owned),
                            body: body.to_vec(),
                        };
                        let response = handler(&seen);
                        log.lock().unwrap().push(seen);
                        Ok::<_, Infallible>(response)
                    }
                });
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    });
    (url::Url::parse(&format!("http://{addr}")).unwrap(), log)
}

fn respond(status: u16, body: impl Into<Bytes>) -> Response<Full<Bytes>> {
    Response::builder()
        .status(StatusCode::from_u16(status).unwrap())
        .body(Full::new(body.into()))
        .unwrap()
}

fn s3_store(endpoint: url::Url, prefix: &str, token: Option<&str>) -> OriginStore {
    let opts = S3Opts {
        region: "us-east-1".into(),
        endpoint: Some(endpoint),
        path_style: true,
    };
    let creds = match token {
        Some(t) => Credentials::new_with_token("test-key", "test-secret", t),
        None => Credentials::new("test-key", "test-secret"),
    };
    OriginStore::S3(S3Store::new("bkt", prefix, &opts, creds).unwrap())
}

fn list_xml(token: Option<&str>, entries: &[(&str, &str, u64)]) -> String {
    let mut xml = String::from(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
         <ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
         <Name>bkt</Name><Prefix>pre/</Prefix><KeyCount>1</KeyCount><MaxKeys>1000</MaxKeys>",
    );
    xml.push_str(if token.is_some() {
        "<IsTruncated>true</IsTruncated>"
    } else {
        "<IsTruncated>false</IsTruncated>"
    });
    if let Some(t) = token {
        write!(xml, "<NextContinuationToken>{t}</NextContinuationToken>").unwrap();
    }
    for (key, etag, size) in entries {
        write!(
            xml,
            "<Contents><Key>{key}</Key><LastModified>2026-01-01T00:00:00.000Z</LastModified>\
             <ETag>{etag}</ETag><Size>{size}</Size><StorageClass>STANDARD</StorageClass></Contents>"
        )
        .unwrap();
    }
    xml.push_str("</ListBucketResult>");
    xml
}

#[tokio::test]
async fn s3_list_pages_and_strips_etag_quotes() {
    let handler: Handler = Arc::new(|seen| {
        if seen.query.contains("continuation-token=tok") {
            respond(
                200,
                list_xml(
                    None,
                    &[
                        ("pre/b/c.bin", "&quot;def&quot;", 7),
                        ("pre/back\\slash", "&quot;zzz&quot;", 1),
                    ],
                ),
            )
        } else {
            respond(
                200,
                list_xml(
                    Some("tok"),
                    &[
                        ("pre/a.bin", "&quot;abc&quot;", 5),
                        ("pre/.decdn/ab/x.meta", "&quot;m&quot;", 3),
                        ("pre/dir/", "&quot;d&quot;", 0),
                    ],
                ),
            )
        }
    });
    let (endpoint, log) = serve(handler).await;
    let store = s3_store(endpoint, "pre/", None);

    let listing = store.list_objects().await.unwrap();
    assert_eq!(paths(&listing), ["a.bin", "b/c.bin"]);
    let versions: Vec<_> = listing
        .objects
        .iter()
        .map(|o| (o.fingerprint.size, o.fingerprint.version.clone()))
        .collect();
    assert_eq!(
        versions,
        [
            (5, Version::ETag("abc".into())),
            (7, Version::ETag("def".into()))
        ]
    );
    assert_eq!(listing.skipped.len(), 1);
    assert_eq!(listing.skipped.first().unwrap().0, "back\\slash");

    let seen = log.lock().unwrap().clone();
    assert_eq!(seen.len(), 2);
    for s in &seen {
        assert_eq!(s.method, "GET");
        assert_eq!(s.path, "/bkt/");
        assert!(s.query.contains("list-type=2"), "{}", s.query);
        assert!(s.query.contains("prefix=pre%2F"), "{}", s.query);
        assert!(s.query.contains("X-Amz-Signature="), "{}", s.query);
    }
}

#[tokio::test]
async fn s3_list_meta_reads_hashes_under_the_meta_dir() {
    let handler: Handler = Arc::new(|seen| {
        assert!(
            seen.query.contains("prefix=pre%2F.decdn%2F"),
            "{}",
            seen.query
        );
        respond(
            200,
            list_xml(
                None,
                &[
                    (&format!("pre/{}", meta_key(HASH_HEX)), "&quot;m&quot;", 3),
                    ("pre/.decdn/ab/not-a-meta.txt", "&quot;m&quot;", 3),
                ],
            ),
        )
    });
    let (endpoint, _) = serve(handler).await;
    let metas = s3_store(endpoint, "pre/", None).list_meta().await.unwrap();
    assert_eq!(metas.len(), 1);
    assert_eq!(metas.first().unwrap().first(), Some(&0xab));
}

#[tokio::test]
async fn s3_put_get_delete_signed() {
    let objects: Arc<Mutex<HashMap<String, Vec<u8>>>> = Arc::default();
    let store_objects = Arc::clone(&objects);
    let handler: Handler = Arc::new(move |seen| {
        let mut map = store_objects.lock().unwrap();
        match seen.method.as_str() {
            "PUT" => {
                map.insert(seen.path.clone(), seen.body.clone());
                respond(200, "")
            }
            "DELETE" => {
                map.remove(&seen.path);
                respond(204, "")
            }
            _ => match map.get(&seen.path) {
                None => respond(404, "<Error><Code>NoSuchKey</Code></Error>"),
                Some(data) => match seen.range.as_deref() {
                    Some("bytes=0-3") => respond(206, data.get(..4).unwrap().to_vec()),
                    Some("bytes=2-") => respond(206, data.get(2..).unwrap().to_vec()),
                    Some(other) => panic!("unexpected range {other}"),
                    None => respond(200, data.clone()),
                },
            },
        }
    });
    let (endpoint, log) = serve(handler).await;
    let store = s3_store(endpoint, "pre/", Some("test-token"));

    let key = meta_key(HASH_HEX);
    store.put(&key, b"0123456789".to_vec()).await.unwrap();
    let head = store.read_prefix(&key, 4).await.unwrap().unwrap();
    assert_eq!(head.as_ref(), b"0123");
    let tail = store.read_from(&key, 2).await.unwrap();
    assert_eq!(tail.as_ref(), b"23456789");

    let path = SourcePath::new("d/src.bin").unwrap();
    store.put("d/src.bin", b"streamed".to_vec()).await.unwrap();
    let mut reader = store.reader(&path).await.unwrap();
    let out = tokio::task::spawn_blocking(move || {
        let mut out = Vec::new();
        reader.read_to_end(&mut out).map(|_| out)
    })
    .await
    .unwrap()
    .unwrap();
    assert_eq!(out, b"streamed");

    store.delete(&key).await.unwrap();
    assert!(store.read_prefix(&key, 4).await.unwrap().is_none());
    store.delete(&key).await.unwrap();

    let seen = log.lock().unwrap().clone();
    let methods: Vec<_> = seen.iter().map(|s| s.method.as_str()).collect();
    assert_eq!(
        methods,
        ["PUT", "GET", "GET", "PUT", "GET", "DELETE", "GET", "DELETE"]
    );
    for s in &seen {
        assert!(s.query.contains("X-Amz-Signature="), "{}", s.query);
        assert!(
            s.query.contains("X-Amz-Security-Token=test-token"),
            "{}",
            s.query
        );
        assert!(s.path.starts_with("/bkt/pre/"), "{}", s.path);
    }
    assert_eq!(seen.first().unwrap().body, b"0123456789");
    assert_eq!(seen.get(1).unwrap().range.as_deref(), Some("bytes=0-3"));
}

#[tokio::test]
async fn s3_errors_never_carry_the_signed_url() {
    let handler: Handler = Arc::new(|_| respond(403, "denied"));
    let (endpoint, _) = serve(handler).await;
    let store = s3_store(endpoint, "", None);
    let err = store.put("k", vec![1]).await.unwrap_err();
    let text = format!("{err:#}");
    assert!(text.contains("403"), "{text}");
    assert!(!text.contains("X-Amz"), "{text}");
    assert!(!text.contains("test-key"), "{text}");
}

#[cfg(unix)]
#[tokio::test]
async fn fs_put_writes_world_readable_files() {
    use std::os::unix::fs::PermissionsExt as _;
    let dir = tempfile::tempdir().unwrap();
    let store = fs_store(dir.path());
    store.put("d/x.bin", b"x".to_vec()).await.unwrap();
    let mode = std::fs::metadata(dir.path().join("d/x.bin"))
        .unwrap()
        .permissions()
        .mode();
    assert_eq!(mode & 0o777, 0o644);
}

fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while let Some(&b) = bytes.get(i) {
        if b == b'%' {
            let hex = std::str::from_utf8(bytes.get(i + 1..i + 3).unwrap()).unwrap();
            out.push(u8::from_str_radix(hex, 16).unwrap());
            i += 3;
        } else {
            out.push(b);
            i += 1;
        }
    }
    String::from_utf8(out).unwrap()
}

#[tokio::test]
async fn s3_keys_with_special_characters_round_trip_in_the_path() {
    for (prefix, expect) in [("pre/", "/bkt/pre/a b#c.bin"), ("", "/bkt/a b#c.bin")] {
        let objects: Arc<Mutex<HashMap<String, Vec<u8>>>> = Arc::default();
        let shared = Arc::clone(&objects);
        let handler: Handler = Arc::new(move |seen| {
            let mut map = shared.lock().unwrap();
            if seen.method == "PUT" {
                map.insert(seen.path.clone(), seen.body.clone());
                return respond(200, "");
            }
            match map.get(&seen.path) {
                Some(data) => respond(206, data.clone()),
                None => respond(404, ""),
            }
        });
        let (endpoint, log) = serve(handler).await;
        let store = s3_store(endpoint, prefix, None);
        store.put("a b#c.bin", b"data".to_vec()).await.unwrap();
        let got = store.read_prefix("a b#c.bin", 4).await.unwrap().unwrap();
        assert_eq!(got.as_ref(), b"data");
        for seen in log.lock().unwrap().iter() {
            assert_eq!(percent_decode(&seen.path), expect);
        }
    }
}
