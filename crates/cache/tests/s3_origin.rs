//! Integration tests for [`decdn_cache::S3Origin`] using `aws-smithy-mocks`.
//!
//! The mocks crate hands us a fully-wired `aws_sdk_s3::Client` whose request
//! dispatcher returns canned responses while every other layer (signing,
//! body framing, modeled-error parsing) runs end-to-end. The SDK's
//! internal retry layer is **disabled** in every test via
//! [`mock_s3_client`] / [`mock_s3_client_match_any`], matching what
//! `S3Origin::new` configures (`RetryConfig::disabled()`). This keeps
//! the cache engine as the single source of retry budget and makes
//! per-test dispatch counts deterministic.
//!
//! An S3 origin serves each blob's `.decdn/{hh}/{H}.meta` and the source keys
//! it names. The status classification is shared by every read; the tests
//! below pin it on the `.meta` prefix read, which is the origin's presence
//! answer.
#![cfg(feature = "s3")]

use std::sync::Arc;

use aws_sdk_s3::Client;
use aws_sdk_s3::operation::get_object::{GetObjectError, GetObjectOutput};
use aws_sdk_s3::operation::list_objects_v2::ListObjectsV2Output;
use aws_sdk_s3::types::Object;
use aws_sdk_s3::types::error::NoSuchKey;
use aws_smithy_mocks::{Rule, RuleMode, mock, mock_client};
use aws_smithy_types::byte_stream::ByteStream;
use aws_smithy_types::retry::RetryConfig;
use decdn_cache::test_util::{meta_object, root};
use decdn_cache::{
    ANY_NAMESPACE, CacheEngine, Hash, MAX_META_SHARD_PAGES, Origin, OriginPresence,
    OriginPullError, OriginRangeFetch, OriginRangeRequest, S3Origin,
};

/// Bucket used across tests. Matching constants on every rule keep the test
/// setup terse and the failure messages easy to read.
const BUCKET: &str = "decdn-blobs";

/// A `.meta` key the status tests read.
const META: &str = ".decdn/ab/x.meta";

/// A source key the range tests read.
const SOURCE: &str = "media/blob.bin";

/// Build a mock-backed S3 client with the SDK's internal retry layer
/// **disabled**, matching what `S3Origin::new` configures (via
/// `aws_config::ConfigLoader::retry_config(RetryConfig::disabled())`).
/// Without this, `mock_client!`'s default would re-enable SDK retries and
/// every `Transient` test would silently observe extra dispatches.
///
/// The integration suite uses `S3Origin::from_parts` to inject the mock
/// client, which skips `S3Origin::new`'s SDK config wiring, so the
/// retry-disable has to be re-applied here on the mock side.
fn mock_s3_client(rules: &[&Rule]) -> Client {
    mock_client!(aws_sdk_s3, RuleMode::Sequential, rules, |conf| {
        conf.retry_config(RetryConfig::disabled())
    })
}

/// Same as [`mock_s3_client`] but with `RuleMode::MatchAny` for tests
/// that key dispatch on `match_requests` predicates rather than rule
/// ordering.
fn mock_s3_client_match_any(rules: &[&Rule]) -> Client {
    mock_client!(aws_sdk_s3, RuleMode::MatchAny, rules, |conf| {
        conf.retry_config(RetryConfig::disabled())
    })
}

/// Build an `S3Origin` over a mock-backed client. The bucket is fixed to
/// [`BUCKET`]; the prefix can vary so we can exercise prefix application.
fn s3_origin(client: Client, prefix: &str) -> anyhow::Result<S3Origin> {
    S3Origin::from_parts(client, BUCKET, prefix)
}

/// A prefix read returns the object's bytes from `{key}`.
#[tokio::test]
async fn read_prefix_returns_the_object() -> anyhow::Result<()> {
    let rule = mock!(Client::get_object)
        .match_requests(|req| req.bucket() == Some(BUCKET) && req.key() == Some(META))
        .then_output(|| {
            GetObjectOutput::builder()
                .body(ByteStream::from_static(b"meta"))
                .build()
        });
    let client = mock_s3_client(&[&rule]);
    let origin = s3_origin(client, "")?;

    let got = origin.read_prefix(META, 64).await?;
    anyhow::ensure!(got.as_deref() == Some(&b"meta"[..]), "got: {got:?}");
    anyhow::ensure!(
        rule.num_calls() == 1,
        "a single read must hit the rule once"
    );
    Ok(())
}

/// `NoSuchKey` (the modeled S3 not-found error) is a missing object: no
/// `.meta`, so the origin does not hold the blob.
#[tokio::test]
async fn no_such_key_is_missing() -> anyhow::Result<()> {
    let rule = mock!(Client::get_object)
        .then_error(|| GetObjectError::NoSuchKey(NoSuchKey::builder().build()));
    let client = mock_s3_client(&[&rule]);
    let origin = s3_origin(client, "")?;

    anyhow::ensure!(
        origin.read_prefix(META, 64).await?.is_none(),
        "NoSuchKey must be a missing object"
    );
    Ok(())
}

/// A bare HTTP 404 with no AWS error code is also a missing object. Some
/// non-AWS S3 endpoints emit a 404 without the modeled `NoSuchKey` XML body,
/// so the status-only fallback is load-bearing on those backends. The
/// fallback is **gated on an empty / `NoSuchKey` error code**: a 404 with
/// `NoSuchBucket` or `AccessDenied` (covered below) is `Permanent`.
#[tokio::test]
async fn bare_http_404_is_missing() -> anyhow::Result<()> {
    let rule = mock!(Client::get_object)
        .sequence()
        .http_status(404, None)
        .build();
    let client = mock_s3_client(&[&rule]);
    let origin = s3_origin(client, "")?;

    anyhow::ensure!(
        origin.read_prefix(META, 64).await?.is_none(),
        "a bare 404 must be a missing object"
    );
    Ok(())
}

/// Require a `Permanent` error whose message carries `needle`.
fn ensure_permanent(err: Option<OriginPullError>, needle: &str) -> anyhow::Result<()> {
    let err = err.ok_or_else(|| anyhow::anyhow!("expected an error"))?;
    anyhow::ensure!(
        matches!(err, OriginPullError::Permanent(_)),
        "expected Permanent, got: {err:?}"
    );
    let msg = format!("{err:#}");
    anyhow::ensure!(msg.contains(needle), "error lacked {needle:?}: {msg}");
    Ok(())
}

/// A 404 with `<Code>NoSuchBucket</Code>` in the AWS error body is a
/// **misconfigured-bucket** failure, not an absent object. It must surface
/// as `Permanent`, otherwise an operator with a typo'd `bucket = "..."`
/// would see every blob reported missing with no diagnostic.
#[tokio::test]
async fn http_404_with_no_such_bucket_is_permanent_not_missing() -> anyhow::Result<()> {
    // The SDK parses `<Code>NoSuchBucket</Code>` into
    // `ProvideErrorMetadata::code() == Some("NoSuchBucket")` even though
    // `NoSuchBucket` is not a modeled variant on `GetObjectError`: the
    // masking case the classifier guards against.
    let body = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
<Error><Code>NoSuchBucket</Code><Message>The specified bucket does not exist</Message>\
<BucketName>typo-bucket</BucketName></Error>"
        .to_string();
    let rule = mock!(Client::get_object)
        .sequence()
        .http_status(404, Some(body))
        .build();
    let client = mock_s3_client(&[&rule]);
    let origin = s3_origin(client, "")?;

    ensure_permanent(origin.read_prefix(META, 64).await.err(), "NoSuchBucket")
}

/// A 404 with `<Code>AccessDenied</Code>` is what AWS S3 returns when the
/// principal lacks `s3:ListBucket` and the object is missing. It must NOT
/// read as a missing object, or every lookup against a misconfigured IAM
/// role would silently report "missing blob".
#[tokio::test]
async fn http_404_with_access_denied_is_permanent_not_missing() -> anyhow::Result<()> {
    let body = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
<Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>"
        .to_string();
    let rule = mock!(Client::get_object)
        .sequence()
        .http_status(404, Some(body))
        .build();
    let client = mock_s3_client(&[&rule]);
    let origin = s3_origin(client, "")?;

    ensure_permanent(origin.read_prefix(META, 64).await.err(), "AccessDenied")
}

/// 5xx errors are transient and surface after **a single dispatch**:
/// `S3Origin::new` configures the SDK with `RetryConfig::disabled()` so the
/// SDK does not retry internally. Pinning `num_calls() == 1` catches a
/// regression where a future SDK upgrade or feature-flag edit re-enables
/// internal retry.
#[tokio::test]
async fn http_5xx_is_transient_with_no_internal_retry() -> anyhow::Result<()> {
    let rule = mock!(Client::get_object)
        .sequence()
        .http_status(503, None)
        .build();
    let client = mock_s3_client(&[&rule]);
    let origin = s3_origin(client, "")?;

    let err = origin
        .read_prefix(META, 64)
        .await
        .err()
        .ok_or_else(|| anyhow::anyhow!("503 should produce a Transient error"))?;
    anyhow::ensure!(
        matches!(err, OriginPullError::Transient(_)),
        "expected Transient for 5xx, got: {err:?}"
    );
    anyhow::ensure!(
        rule.num_calls() == 1,
        "SDK internal retry must be disabled; expected 1 dispatch, got {}",
        rule.num_calls()
    );
    Ok(())
}

/// 4xx errors (other than 404) are permanent and the SDK does not retry
/// them.
#[tokio::test]
async fn http_4xx_is_permanent_and_does_not_retry() -> anyhow::Result<()> {
    let rule = mock!(Client::get_object)
        .sequence()
        .http_status(403, None)
        .build();
    let client = mock_s3_client(&[&rule]);
    let origin = s3_origin(client, "")?;

    let err = origin
        .read_prefix(META, 64)
        .await
        .err()
        .ok_or_else(|| anyhow::anyhow!("4xx should produce an error"))?;
    anyhow::ensure!(
        matches!(err, OriginPullError::Permanent(_)),
        "expected Permanent for 4xx, got: {err:?}"
    );
    anyhow::ensure!(
        rule.num_calls() == 1,
        "permanent 4xx must not be retried by the SDK; got {} calls",
        rule.num_calls()
    );
    Ok(())
}

/// End-to-end through the cache engine: the S3 origin's `.meta` header
/// proves the blob's presence and size, and a second presence answer comes
/// from the memo with no further origin read.
#[tokio::test]
async fn cache_engine_presence_reads_the_s3_meta_once() -> anyhow::Result<()> {
    let blob = make_blob(40 * 1024);
    let meta = meta_object(&blob, &[SOURCE])?;
    let (hash, size) = (meta.hash, meta.size);
    let key = meta.key.clone();
    let object = meta.bytes.to_vec();
    let rule = mock!(Client::get_object)
        .match_requests(move |req| req.key() == Some(&key))
        .then_output(move || {
            GetObjectOutput::builder()
                .body(ByteStream::from(object.clone()))
                .build()
        });
    let client = mock_s3_client_match_any(&[&rule]);
    let origin: Arc<dyn Origin> = Arc::new(s3_origin(client, "")?);

    let tmp = tempfile::tempdir()?;
    let engine = CacheEngine::open(tmp.path(), vec![root(origin)], 16).await?;

    anyhow::ensure!(
        engine.origin_presence(hash, ANY_NAMESPACE).await == OriginPresence::Present(size),
        "a verifying `.meta` must answer Present(size)"
    );
    anyhow::ensure!(
        engine.origin_presence(hash, ANY_NAMESPACE).await == OriginPresence::Present(size),
        "the memoised answer must stand"
    );
    anyhow::ensure!(
        engine.size_proof(hash, size).await.is_some(),
        "the presence walk keeps the proof"
    );
    anyhow::ensure!(
        rule.num_calls() == 1,
        "presence and size proof must read the origin once; got {} dispatches",
        rule.num_calls()
    );
    Ok(())
}

/// End-to-end absence: a `NoSuchKey` `.meta` is `Absent`, not a fault. This
/// is the contract the serve gate depends on to distinguish "object doesn't
/// exist" from "origin is broken".
#[tokio::test]
async fn cache_engine_presence_is_absent_for_no_such_key() -> anyhow::Result<()> {
    let rule = mock!(Client::get_object)
        .then_error(|| GetObjectError::NoSuchKey(NoSuchKey::builder().build()));
    let client = mock_s3_client(&[&rule]);
    let origin: Arc<dyn Origin> = Arc::new(s3_origin(client, "")?);

    let tmp = tempfile::tempdir()?;
    let engine = CacheEngine::open(tmp.path(), vec![root(origin)], 16).await?;

    anyhow::ensure!(
        engine
            .origin_presence(Hash::new(b"missing"), ANY_NAMESPACE)
            .await
            == OriginPresence::Absent,
        "NoSuchKey must answer Absent"
    );
    Ok(())
}

// ----------------------------------------------------------------------------
// Origin range pull-through (#962, ADR 037 §Origin-tier pull-through).
//
// `S3Origin::read_range` issues one ranged GET of a key. The mock dispatcher
// keys on the requested key and on the presence of a `Range`.
// ----------------------------------------------------------------------------

fn make_blob(len: usize) -> Vec<u8> {
    let mut v = vec![0u8; len];
    let mut x: u32 = 0x9e37_79b9;
    for b in &mut v {
        x ^= x << 13;
        x ^= x >> 17;
        x ^= x << 5;
        *b = x.to_le_bytes().first().copied().unwrap_or(0);
    }
    v
}

#[tokio::test]
async fn read_range_returns_span() -> anyhow::Result<()> {
    let blob = make_blob(200 * 1024);

    // Aligned span [16 KiB, 48 KiB).
    let (start, end) = (16 * 1024usize, 48 * 1024usize);
    let span = blob.get(start..end).unwrap_or_default().to_vec();

    let data_rule = mock!(Client::get_object)
        .match_requests(move |req| req.key() == Some(SOURCE) && req.range().is_some())
        .then_output(move || {
            GetObjectOutput::builder()
                .body(ByteStream::from(span.clone()))
                .build()
        });
    let client = mock_s3_client_match_any(&[&data_rule]);
    let origin = s3_origin(client, "")?;

    let req = OriginRangeRequest {
        fetch_start: start as u64,
        fetch_end: end as u64,
    };
    match origin.read_range(SOURCE, req).await? {
        OriginRangeFetch::Ranged { data } => {
            anyhow::ensure!(
                data.as_ref() == blob.get(start..end).unwrap_or_default(),
                "span mismatch",
            );
        }
        OriginRangeFetch::NotFound => anyhow::bail!("expected Ranged, got NotFound"),
    }
    anyhow::ensure!(data_rule.num_calls() == 1, "one ranged GET");
    Ok(())
}

#[tokio::test]
async fn read_range_of_a_compressed_object_is_permanent() -> anyhow::Result<()> {
    // A ranged GET of a stored-compressed object returns encoded bytes, which
    // break the offset→byte mapping the bao proof anchors on.
    let data_rule = mock!(Client::get_object).then_output(|| {
        GetObjectOutput::builder()
            .body(ByteStream::from(vec![0u8; 16 * 1024]))
            .content_encoding("gzip")
            .build()
    });
    let client = mock_s3_client_match_any(&[&data_rule]);
    let origin = s3_origin(client, "")?;

    let req = OriginRangeRequest {
        fetch_start: 0,
        fetch_end: 16 * 1024,
    };
    ensure_permanent(
        origin.read_range(SOURCE, req).await.err(),
        "Content-Encoding",
    )
}

/// Both keyed reads address `{prefix}{key}` verbatim: the key is the
/// publisher's own path, with no shard or hash layout applied.
#[tokio::test]
async fn s3_key_carries_prefix() -> anyhow::Result<()> {
    let prefix_rule = mock!(Client::get_object)
        .match_requests(|req| {
            req.bucket() == Some(BUCKET)
                && req.key() == Some("blobs/dir/a b.iso")
                && req.range() == Some("bytes=0-3")
        })
        .then_output(|| {
            GetObjectOutput::builder()
                .body(ByteStream::from_static(b"abcd"))
                .build()
        });
    let range_rule = mock!(Client::get_object)
        .match_requests(|req| {
            req.key() == Some("blobs/.decdn/ab/x.meta") && req.range() == Some("bytes=2-5")
        })
        .then_output(|| {
            GetObjectOutput::builder()
                .body(ByteStream::from_static(b"cdef"))
                .build()
        });
    let client = mock_s3_client_match_any(&[&prefix_rule, &range_rule]);
    let origin = s3_origin(client, "blobs/")?;

    let got = origin.read_prefix("dir/a b.iso", 4).await?;
    anyhow::ensure!(got.as_deref() == Some(&b"abcd"[..]), "got: {got:?}");
    let req = OriginRangeRequest {
        fetch_start: 2,
        fetch_end: 6,
    };
    match origin.read_range(".decdn/ab/x.meta", req).await? {
        OriginRangeFetch::Ranged { data } => anyhow::ensure!(data.as_ref() == b"cdef"),
        OriginRangeFetch::NotFound => anyhow::bail!("expected Ranged, got NotFound"),
    }
    anyhow::ensure!(prefix_rule.num_calls() == 1 && range_rule.num_calls() == 1);
    Ok(())
}

/// A prefix read of an object shorter than `max` returns it whole; a missing
/// key is `None`; the `416` S3 answers a range over an empty object is an
/// empty prefix.
#[tokio::test]
async fn s3_read_prefix_short_missing_and_empty() -> anyhow::Result<()> {
    let short = mock!(Client::get_object)
        .match_requests(|req| req.key() == Some("short"))
        .then_output(|| {
            GetObjectOutput::builder()
                .body(ByteStream::from_static(b"hi"))
                .build()
        });
    let missing = mock!(Client::get_object)
        .match_requests(|req| req.key() == Some("missing"))
        .then_error(|| GetObjectError::NoSuchKey(NoSuchKey::builder().build()));
    let empty = mock!(Client::get_object)
        .match_requests(|req| req.key() == Some("empty"))
        .sequence()
        .http_status(416, None)
        .build();
    let client = mock_s3_client_match_any(&[&short, &missing, &empty]);
    let origin = s3_origin(client, "")?;

    let got = origin.read_prefix("short", 1024).await?;
    anyhow::ensure!(got.as_deref() == Some(&b"hi"[..]), "got: {got:?}");
    anyhow::ensure!(origin.read_prefix("missing", 8).await?.is_none());
    let got = origin.read_prefix("empty", 8).await?;
    anyhow::ensure!(got.as_deref() == Some(&b""[..]), "got: {got:?}");
    Ok(())
}

/// A keyed range read of a missing key is `NotFound`; an answer that is not
/// the requested span is a permanent fault.
#[tokio::test]
async fn s3_read_range_missing_and_short() -> anyhow::Result<()> {
    let missing = mock!(Client::get_object)
        .match_requests(|req| req.key() == Some("missing"))
        .then_error(|| GetObjectError::NoSuchKey(NoSuchKey::builder().build()));
    let short = mock!(Client::get_object)
        .match_requests(|req| req.key() == Some("short"))
        .then_output(|| {
            GetObjectOutput::builder()
                .body(ByteStream::from_static(b"ab"))
                .build()
        });
    let client = mock_s3_client_match_any(&[&missing, &short]);
    let origin = s3_origin(client, "")?;
    let req = OriginRangeRequest {
        fetch_start: 0,
        fetch_end: 8,
    };

    anyhow::ensure!(matches!(
        origin.read_range("missing", req).await?,
        OriginRangeFetch::NotFound
    ));
    ensure_permanent(
        origin.read_range("short", req).await.err(),
        "answered 2 bytes for a 8-byte range",
    )
}

/// The shard the listing tests read.
const SHARD: u8 = 0xab;

/// The `n`th hash of [`SHARD`].
const fn shard_hash(n: u8) -> Hash {
    let mut bytes = [n; 32];
    bytes[0] = SHARD;
    Hash::from_bytes(bytes)
}

/// One list page that holds `keys`, with a continuation token when `next`.
fn list_page(keys: &[String], next: Option<&str>) -> ListObjectsV2Output {
    ListObjectsV2Output::builder()
        .set_contents(Some(
            keys.iter()
                .map(|key| Object::builder().key(key).build())
                .collect(),
        ))
        .is_truncated(next.is_some())
        .set_next_continuation_token(next.map(str::to_owned))
        .build()
}

/// A shard listing asks for the shard under the configured prefix, follows
/// the continuation token, and keeps only `.meta` names of the shard.
#[tokio::test]
async fn list_meta_shard_reads_every_page_of_the_shard() -> anyhow::Result<()> {
    let dir = "pub/.decdn/ab/";
    let key = move |n| format!("{dir}{}.meta", shard_hash(n).to_hex());
    let first = mock!(Client::list_objects_v2)
        .match_requests(move |req| {
            req.bucket() == Some(BUCKET)
                && req.prefix() == Some(dir)
                && req.continuation_token().is_none()
        })
        .then_output(move || {
            let strays = [
                format!("{dir}notes.txt"),
                format!("{dir}{}.meta", Hash::from_bytes([1; 32]).to_hex()),
                format!("{dir}deeper/{}.meta", shard_hash(9).to_hex()),
            ];
            list_page(&[vec![key(1)], strays.to_vec()].concat(), Some("t1"))
        });
    let second = mock!(Client::list_objects_v2)
        .match_requests(|req| req.continuation_token() == Some("t1"))
        .then_output(move || list_page(&[key(2)], None));
    let origin = s3_origin(mock_s3_client(&[&first, &second]), "pub/")?;

    let shard = origin
        .list_meta_shard(SHARD)
        .await?
        .ok_or_else(|| anyhow::anyhow!("S3 lists"))?;
    anyhow::ensure!(shard.pages == 2, "{shard:?}");
    anyhow::ensure!(shard.hashes == [shard_hash(1), shard_hash(2)], "{shard:?}");
    Ok(())
}

/// An empty shard is an answer, not "cannot list".
#[tokio::test]
async fn an_empty_shard_lists_no_hash() -> anyhow::Result<()> {
    let rule = mock!(Client::list_objects_v2).then_output(|| list_page(&[], None));
    let origin = s3_origin(mock_s3_client(&[&rule]), "")?;
    let shard = origin.list_meta_shard(SHARD).await?;
    anyhow::ensure!(
        shard
            .as_ref()
            .is_some_and(|s| s.hashes.is_empty() && s.pages == 1),
        "{shard:?}"
    );
    Ok(())
}

/// A shard longer than the page cap has no answer, and the listing stops at
/// the cap.
#[tokio::test]
async fn a_shard_past_the_page_cap_has_no_listing() -> anyhow::Result<()> {
    let token = std::sync::atomic::AtomicU32::new(0);
    let rule = mock!(Client::list_objects_v2).then_output(move || {
        let n = token.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        list_page(&[], Some(&format!("t{n}")))
    });
    let origin = s3_origin(mock_s3_client_match_any(&[&rule]), "")?;
    anyhow::ensure!(origin.list_meta_shard(SHARD).await?.is_none());
    anyhow::ensure!(
        rule.num_calls() == usize::try_from(MAX_META_SHARD_PAGES)?,
        "{} pages",
        rule.num_calls()
    );
    Ok(())
}

/// A page that says more follow but does not say how to ask for them is an
/// error. Taken as the whole shard, it would hide every hash past it.
#[tokio::test]
async fn a_truncated_page_with_no_token_is_an_error() -> anyhow::Result<()> {
    let rule = mock!(Client::list_objects_v2).then_output(|| {
        let key = format!(".decdn/ab/{}.meta", shard_hash(1).to_hex());
        ListObjectsV2Output::builder()
            .contents(Object::builder().key(key).build())
            .is_truncated(true)
            .build()
    });
    let origin = s3_origin(mock_s3_client(&[&rule]), "")?;
    let listed = origin.list_meta_shard(SHARD).await;
    anyhow::ensure!(
        listed.as_ref().is_err_and(|e| !e.is_transient()),
        "{listed:?}"
    );
    Ok(())
}

/// A refused listing is permanent and a throttled one transient; neither is
/// an empty shard.
#[tokio::test]
async fn a_failed_shard_listing_is_an_error() -> anyhow::Result<()> {
    for (status, transient) in [(403, false), (503, true)] {
        let rule = mock!(Client::list_objects_v2)
            .sequence()
            .http_status(status, None)
            .build();
        let origin = s3_origin(mock_s3_client(&[&rule]), "")?;
        let err = origin.list_meta_shard(SHARD).await.err();
        anyhow::ensure!(
            err.as_ref().is_some_and(|e| e.is_transient() == transient),
            "{status}: {err:?}"
        );
        anyhow::ensure!(rule.num_calls() == 1);
    }
    Ok(())
}
