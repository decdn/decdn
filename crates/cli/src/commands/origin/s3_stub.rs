//! A loopback S3 stub for the origin store and index tests: a raw request
//! handler, and an in-memory bucket that answers list, ranged get, put and
//! delete.

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::fmt::Write as _;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use http_body_util::{BodyExt as _, Full};
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use rusty_s3::Credentials;

use super::store::{OriginStore, S3Opts, S3Store};

/// One request the stub server saw.
#[derive(Debug, Clone)]
pub(crate) struct Seen {
    pub method: String,
    pub path: String,
    pub query: String,
    pub range: Option<String>,
    pub cache_control: Option<String>,
    pub body: Vec<u8>,
}

pub(crate) type Handler = Arc<dyn Fn(&Seen) -> Response<Full<Bytes>> + Send + Sync>;

/// Serve `handler` on a loopback port. Returns the endpoint and the requests seen.
pub(crate) async fn serve(handler: Handler) -> (url::Url, Arc<Mutex<Vec<Seen>>>) {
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
                            .map_or_default(http_body_util::Collected::to_bytes);
                        let header = |name: &str| {
                            parts
                                .headers
                                .get(name)
                                .and_then(|v| v.to_str().ok())
                                .map(str::to_owned)
                        };
                        let seen = Seen {
                            method: parts.method.to_string(),
                            path: parts.uri.path().to_owned(),
                            query: parts.uri.query().unwrap_or_default().to_owned(),
                            range: header("range"),
                            cache_control: header("cache-control"),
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

pub(crate) fn respond(status: u16, body: impl Into<Bytes>) -> Response<Full<Bytes>> {
    Response::builder()
        .status(StatusCode::from_u16(status).unwrap())
        .body(Full::new(body.into()))
        .unwrap()
}

/// A path-style store over bucket `bkt` at `endpoint`.
pub(crate) fn s3_store(endpoint: url::Url, prefix: &str, token: Option<&str>) -> OriginStore {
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

/// A `ListObjectsV2` response body; `token` marks it truncated.
pub(crate) fn list_xml(token: Option<&str>, entries: &[(&str, &str, u64)]) -> String {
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

pub(crate) fn percent_decode(s: &str) -> String {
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

/// The objects of an in-memory bucket: key (without the bucket) to `(etag, bytes)`.
pub(crate) type Objects = Arc<Mutex<BTreeMap<String, (String, Vec<u8>)>>>;

/// The `Cache-Control` of each object that has one, by its key.
pub(crate) type CacheControls = Arc<Mutex<BTreeMap<String, String>>>;

/// [`bucket_handler`] that also keeps each object's `Cache-Control` in
/// `cache_controls`, and returns it with the object. A put with no header
/// leaves the object with none, as S3 does.
pub(crate) fn metadata_handler(objects: Objects, cache_controls: CacheControls) -> Handler {
    let bucket = bucket_handler(objects);
    Arc::new(move |seen| {
        let mut response = bucket(seen);
        let key = percent_decode(seen.path.strip_prefix("/bkt/").unwrap_or_default());
        let mut held = cache_controls.lock().unwrap();
        match seen.method.as_str() {
            "PUT" => {
                held.remove(&key);
                if let Some(value) = &seen.cache_control {
                    held.insert(key, value.clone());
                }
            }
            "DELETE" => {
                held.remove(&key);
            }
            _ => {
                if response.status().is_success()
                    && let Some(value) = held.get(&key)
                {
                    response
                        .headers_mut()
                        .insert("cache-control", value.parse().unwrap());
                }
            }
        }
        response
    })
}

/// A handler that keeps bucket `bkt` in `objects`. Each put sets a fresh `ETag`.
pub(crate) fn bucket_handler(objects: Objects) -> Handler {
    let next_etag = Arc::new(Mutex::new(0u64));
    Arc::new(move |seen| {
        let mut map = objects.lock().unwrap();
        let key = percent_decode(seen.path.strip_prefix("/bkt/").unwrap_or_default());
        match seen.method.as_str() {
            "PUT" => {
                let mut n = next_etag.lock().unwrap();
                *n += 1;
                map.insert(key, (format!("etag{n}"), seen.body.clone()));
                respond(200, "")
            }
            "DELETE" => {
                map.remove(&key);
                respond(204, "")
            }
            _ if seen.query.contains("list-type=2") => {
                let prefix = seen
                    .query
                    .split('&')
                    .find_map(|kv| kv.strip_prefix("prefix="))
                    .map_or_default(percent_decode);
                let entries: Vec<(String, String, u64)> = map
                    .iter()
                    .filter(|(k, _)| k.starts_with(&prefix))
                    .map(|(k, (etag, data))| {
                        (k.clone(), format!("&quot;{etag}&quot;"), data.len() as u64)
                    })
                    .collect();
                let refs: Vec<(&str, &str, u64)> = entries
                    .iter()
                    .map(|(k, e, s)| (k.as_str(), e.as_str(), *s))
                    .collect();
                respond(200, list_xml(None, &refs))
            }
            _ => {
                let Some((_, data)) = map.get(&key) else {
                    return respond(404, "<Error><Code>NoSuchKey</Code></Error>");
                };
                let Some(range) = seen.range.as_deref() else {
                    return respond(200, data.clone());
                };
                let spec = range.strip_prefix("bytes=").unwrap();
                let (start, end) = spec.split_once('-').unwrap();
                let start: usize = start.parse().unwrap();
                if start >= data.len() {
                    return respond(416, "");
                }
                let end = if end.is_empty() {
                    data.len()
                } else {
                    (end.parse::<usize>().unwrap() + 1).min(data.len())
                };
                respond(206, data.get(start..end).unwrap().to_vec())
            }
        }
    })
}
