//! Origin store client: one interface over a local directory and an S3 bucket.
//!
//! An origin root holds the publisher's own files plus the `.decdn/` index
//! directory (one `.meta` per blob). `decdn origin index` and `decdn origin
//! bundle` list the files, read and write `.meta` objects, and stream sources
//! through this client, so neither command knows which backend it talks to.
//!
//! A directory root is read and written through `std::fs`. An `s3://bucket[/prefix]`
//! root is read and written through presigned `rusty-s3` URLs sent with the
//! CLI's `reqwest` client, which keeps the AWS SDK out of the CLI. An
//! `http(s)://` root is a read-only static host and is refused.
//!
//! Keys are `/`-separated paths relative to the root. Errors never carry a
//! presigned URL or a credential value.

use std::io::{Read, Seek as _, SeekFrom, Write as _};
use std::path::{Path, PathBuf};
use std::time::{Duration, UNIX_EPOCH};

use anyhow::{Context as _, anyhow, bail};
use bytes::{Bytes, BytesMut};
use decdn_bao_range::{
    Fingerprint, MAX_ETAG_BYTES, META_DIR, SourcePath, Version, hash_from_meta_name,
};
use futures_util::TryStreamExt as _;
use reqwest::StatusCode;
use reqwest::header::{CACHE_CONTROL, HeaderValue};
use rusty_s3::actions::{DeleteObject, GetObject, HeadObject, ListObjectsV2, PutObject};
use rusty_s3::{Bucket, Credentials, S3Action as _, UrlStyle};
use tokio_util::io::{StreamReader, SyncIoBridge};
use url::Url;
use walkdir::WalkDir;

/// How long a presigned S3 URL stays valid.
const PRESIGN_TTL: Duration = Duration::from_secs(3600);
/// Region used when `AWS_REGION` is unset.
const DEFAULT_REGION: &str = "us-east-1";

/// How the S3 backend reaches a bucket. Credentials come from the environment.
#[derive(Debug, Clone)]
pub(crate) struct S3Opts {
    /// The signing region (`AWS_REGION`, default `us-east-1`).
    pub region: String,
    /// A custom endpoint (`AWS_ENDPOINT_URL`); `None` is AWS itself.
    pub endpoint: Option<Url>,
    /// Address the bucket in the URL path (`--s3-path-style`) instead of the host.
    pub path_style: bool,
}

impl Default for S3Opts {
    fn default() -> Self {
        Self {
            region: DEFAULT_REGION.to_owned(),
            endpoint: None,
            path_style: false,
        }
    }
}

impl S3Opts {
    /// Reads `AWS_REGION` and `AWS_ENDPOINT_URL`; `path_style` is the `--s3-path-style` flag.
    pub(crate) fn from_env(path_style: bool) -> anyhow::Result<Self> {
        let region = env_nonempty("AWS_REGION").unwrap_or_else(|| DEFAULT_REGION.to_owned());
        let endpoint = env_nonempty("AWS_ENDPOINT_URL")
            .map(|raw| Url::parse(&raw).context("AWS_ENDPOINT_URL is not a valid URL"))
            .transpose()?;
        Ok(Self {
            region,
            endpoint,
            path_style,
        })
    }
}

fn env_nonempty(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.is_empty())
}

/// One regular file or object under an origin root.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ObjectInfo {
    /// The path relative to the root.
    pub path: SourcePath,
    /// Size plus modification marker: the mtime of a file, the `ETag` of an object.
    pub fingerprint: Fingerprint,
}

/// One `.meta` object under `.decdn/`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct MetaInfo {
    /// The hash its file name holds.
    pub hash: [u8; 32],
    /// The object length in bytes; `None` when the listing does not state it.
    pub len: Option<u64>,
}

/// What [`OriginStore::list_objects`] found.
#[derive(Debug, Default)]
pub(crate) struct ObjectListing {
    /// Every listed object that can be a source, ordered by path.
    pub objects: Vec<ObjectInfo>,
    /// Objects that cannot be indexed, as `(name, reason)`: a path that breaks a
    /// [`SourcePath`] rule, an object with no size or `ETag`, an `ETag` longer
    /// than the fingerprint holds, or an unreadable file. The caller prints these
    /// as warnings.
    pub skipped: Vec<(String, String)>,
    /// Places the listing could not read, as `(path, reason)` with the path
    /// relative to the root (`.` for the root itself): an unreadable directory.
    /// Files under such a place are unknown, so a caller that acts on absence
    /// stops instead of treating them as gone.
    pub errors: Vec<(String, String)>,
}

impl ObjectListing {
    /// A message naming every unreadable place under `folder` (the whole root
    /// when `folder` is `None`), or `None` when there is none. A place counts
    /// when it is the root, `folder` itself, below it, or one of its parents.
    pub(crate) fn error_summary(&self, folder: Option<&str>) -> Option<String> {
        let hits: Vec<String> = self
            .errors
            .iter()
            .filter(|(path, _)| match folder {
                None => true,
                Some(folder) => {
                    path == "."
                        || path == folder
                        || path.starts_with(&format!("{folder}/"))
                        || folder.starts_with(&format!("{path}/"))
                }
            })
            .map(|(path, reason)| format!("{path} ({reason})"))
            .collect();
        (!hits.is_empty()).then(|| hits.join(", "))
    }
}

/// An origin root: a local directory or an S3 bucket prefix.
#[derive(Debug)]
#[allow(
    clippy::large_enum_variant,
    reason = "one store lives for the length of a command"
)]
pub(crate) enum OriginStore {
    /// A local directory.
    Fs(FsStore),
    /// An S3 bucket, optionally under a key prefix.
    S3(S3Store),
}

impl OriginStore {
    /// Opens `root`: a path is a directory, `s3://bucket[/prefix]` a bucket.
    ///
    /// # Errors
    ///
    /// An `http(s)://` root (read-only), a directory that does not exist, a
    /// malformed `s3://` root, or S3 credentials missing from the environment.
    pub(crate) async fn open(root: &str, opts: &S3Opts) -> anyhow::Result<Self> {
        if root.starts_with("http://") || root.starts_with("https://") {
            bail!(
                "{root} is an HTTP origin, which is read-only: index the directory or \
                 bucket behind it instead"
            );
        }
        if root.starts_with("s3://") {
            let (bucket, prefix) = parse_s3_root(root)?;
            let creds = credentials_from(env_nonempty)?;
            return Ok(Self::S3(S3Store::new(&bucket, &prefix, opts, creds)?));
        }
        let meta = tokio::fs::metadata(root)
            .await
            .with_context(|| format!("cannot open origin root {root}"))?;
        if !meta.is_dir() {
            bail!("origin root {root} is not a directory");
        }
        Ok(Self::Fs(FsStore::new(PathBuf::from(root))))
    }

    /// Lists every regular file or object outside `.decdn/`.
    ///
    /// # Errors
    ///
    /// The listing request or walk fails as a whole.
    pub(crate) async fn list_objects(&self) -> anyhow::Result<ObjectListing> {
        match self {
            Self::Fs(s) => s.list_objects(None).await,
            Self::S3(s) => s.list_objects(None).await,
        }
    }

    /// Lists the regular file or object at `scope` and every one below it, as
    /// [`Self::list_objects`] does for the whole root. Nothing outside `scope`
    /// is read: an S3 root lists only keys under the scope's prefix.
    ///
    /// # Errors
    ///
    /// The listing request or walk fails as a whole.
    pub(crate) async fn list_objects_under(
        &self,
        scope: &SourcePath,
    ) -> anyhow::Result<ObjectListing> {
        match self {
            Self::Fs(s) => s.list_objects(Some(scope)).await,
            Self::S3(s) => s.list_objects(Some(scope)).await,
        }
    }

    /// Every `.meta` under `.decdn/`, with its length, ordered by hash.
    ///
    /// # Errors
    ///
    /// The listing request or walk fails.
    pub(crate) async fn list_meta(&self) -> anyhow::Result<Vec<MetaInfo>> {
        match self {
            Self::Fs(s) => s.list_meta().await,
            Self::S3(s) => s.list_meta().await,
        }
    }

    /// The first `max` bytes of `key` (fewer when the object is shorter), or `None`
    /// when it does not exist. `max` is positive.
    ///
    /// # Errors
    ///
    /// `max` is zero, the key leaves the root, or the read fails.
    pub(crate) async fn read_prefix(&self, key: &str, max: u64) -> anyhow::Result<Option<Bytes>> {
        let read = self.read_prefix_with_cache_control(key, max).await?;
        Ok(read.map(|(bytes, _)| bytes))
    }

    /// [`Self::read_prefix`], with the raw `Cache-Control` of the object from
    /// the same request. A file has none.
    ///
    /// # Errors
    ///
    /// As [`Self::read_prefix`].
    pub(crate) async fn read_prefix_with_cache_control(
        &self,
        key: &str,
        max: u64,
    ) -> anyhow::Result<Option<(Bytes, Option<HeaderValue>)>> {
        if max == 0 {
            bail!("read_prefix needs a positive length");
        }
        match self {
            Self::Fs(s) => Ok(s.read_prefix(key, max).await?.map(|bytes| (bytes, None))),
            Self::S3(s) => s.read_prefix(key, max).await,
        }
    }

    /// The raw `Cache-Control` of the object at `key`, from one `HEAD`
    /// request. `None` when the object has none or does not exist, and for a
    /// file.
    ///
    /// # Errors
    ///
    /// The request fails.
    pub(crate) async fn cache_control(&self, key: &str) -> anyhow::Result<Option<HeaderValue>> {
        match self {
            Self::Fs(_) => Ok(None),
            Self::S3(s) => s.cache_control(key).await,
        }
    }

    /// The bytes of `key` from offset `start` to the end; empty when `start` is at
    /// or past the end.
    ///
    /// # Errors
    ///
    /// The object does not exist, the key leaves the root, or the read fails.
    pub(crate) async fn read_from(&self, key: &str, start: u64) -> anyhow::Result<Bytes> {
        match self {
            Self::Fs(s) => s.read_from(key, start).await,
            Self::S3(s) => s.read_from(key, start).await,
        }
    }

    /// A blocking reader over a source. An S3 reader streams the response body, so
    /// the caller consumes it inside `spawn_blocking`.
    ///
    /// # Errors
    ///
    /// The source cannot be opened.
    pub(crate) async fn reader(&self, path: &SourcePath) -> anyhow::Result<Box<dyn Read + Send>> {
        match self {
            Self::Fs(s) => s.reader(path),
            Self::S3(s) => s.reader(path).await,
        }
    }

    /// Writes `bytes` at `key`, replacing any object there. A directory root writes
    /// a temp file and renames it into place, creating parent directories.
    ///
    /// # Errors
    ///
    /// The key leaves the root or the write fails.
    pub(crate) async fn put(&self, key: &str, bytes: Vec<u8>) -> anyhow::Result<()> {
        self.put_with_cache_control(key, bytes, None).await
    }

    /// [`Self::put`], with `cache_control` as the object's `Cache-Control`.
    ///
    /// # Errors
    ///
    /// As [`Self::put`], and for a header on a directory root: a file holds
    /// no headers.
    pub(crate) async fn put_with_cache_control(
        &self,
        key: &str,
        bytes: Vec<u8>,
        cache_control: Option<&HeaderValue>,
    ) -> anyhow::Result<()> {
        match self {
            Self::Fs(_) if cache_control.is_some() => {
                bail!("a file in a directory root holds no Cache-Control")
            }
            Self::Fs(s) => s.put(key, bytes).await,
            Self::S3(s) => s.put(key, bytes, cache_control).await,
        }
    }

    /// Removes `key`; an absent key is not an error.
    ///
    /// # Errors
    ///
    /// The key leaves the root or the removal fails.
    pub(crate) async fn delete(&self, key: &str) -> anyhow::Result<()> {
        match self {
            Self::Fs(s) => s.delete(key).await,
            Self::S3(s) => s.delete(key).await,
        }
    }
}

// ---------------------------------------------------------------------------
// Filesystem
// ---------------------------------------------------------------------------

/// A local directory origin root.
#[derive(Debug, Clone)]
pub(crate) struct FsStore {
    root: PathBuf,
}

impl FsStore {
    /// A store rooted at `root`.
    pub(crate) const fn new(root: PathBuf) -> Self {
        Self { root }
    }

    /// The path of `key` under the root; a key with an empty, `.` or `..`
    /// segment, a leading slash, a backslash or a NUL cannot leave the root.
    fn resolve(&self, key: &str) -> anyhow::Result<PathBuf> {
        let clean = !key.is_empty()
            && !key.starts_with('/')
            && !key.contains(['\\', '\0'])
            && !key.split('/').any(|seg| matches!(seg, "" | "." | ".."));
        if !clean {
            bail!("key {key:?} is not a relative path inside the origin root");
        }
        Ok(self.root.join(key))
    }

    /// Walks the whole root, or only `scope` under it. A scope that does not
    /// exist lists nothing, as a bucket prefix with no key does.
    async fn list_objects(&self, scope: Option<&SourcePath>) -> anyhow::Result<ObjectListing> {
        let root = self.root.clone();
        let start = scope.map_or_else(|| root.clone(), |s| root.join(s.as_str()));
        if scope.is_some()
            && let Err(e) = std::fs::symlink_metadata(&start)
            && e.kind() == std::io::ErrorKind::NotFound
        {
            return Ok(ObjectListing::default());
        }
        tokio::task::spawn_blocking(move || walk_objects(&root, &start))
            .await
            .context("directory walk panicked")
    }

    async fn list_meta(&self) -> anyhow::Result<Vec<MetaInfo>> {
        let dir = self.root.join(META_DIR);
        tokio::task::spawn_blocking(move || walk_meta(&dir))
            .await
            .context("directory walk panicked")?
    }

    async fn read_prefix(&self, key: &str, max: u64) -> anyhow::Result<Option<Bytes>> {
        let path = self.resolve(key)?;
        tokio::task::spawn_blocking(move || {
            let file = match std::fs::File::open(&path) {
                Ok(f) => f,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
                Err(e) => return Err(anyhow::Error::new(e).context(open_ctx(&path))),
            };
            let mut out = Vec::new();
            file.take(max)
                .read_to_end(&mut out)
                .with_context(|| format!("read {}", path.display()))?;
            Ok(Some(Bytes::from(out)))
        })
        .await
        .context("read panicked")?
    }

    async fn read_from(&self, key: &str, start: u64) -> anyhow::Result<Bytes> {
        let path = self.resolve(key)?;
        tokio::task::spawn_blocking(move || {
            let mut file = std::fs::File::open(&path).with_context(|| open_ctx(&path))?;
            file.seek(SeekFrom::Start(start))
                .with_context(|| format!("seek {}", path.display()))?;
            let mut out = Vec::new();
            file.read_to_end(&mut out)
                .with_context(|| format!("read {}", path.display()))?;
            Ok(Bytes::from(out))
        })
        .await
        .context("read panicked")?
    }

    fn reader(&self, path: &SourcePath) -> anyhow::Result<Box<dyn Read + Send>> {
        let full = self.resolve(path.as_str())?;
        let file = std::fs::File::open(&full).with_context(|| open_ctx(&full))?;
        Ok(Box::new(file))
    }

    async fn put(&self, key: &str, bytes: Vec<u8>) -> anyhow::Result<()> {
        let dest = self.resolve(key)?;
        tokio::task::spawn_blocking(move || {
            let parent = dest
                .parent()
                .ok_or_else(|| anyhow!("{} has no parent directory", dest.display()))?;
            std::fs::create_dir_all(parent)
                .with_context(|| format!("create {}", parent.display()))?;
            let mut tmp = tempfile::NamedTempFile::new_in(parent)
                .with_context(|| format!("create a temp file in {}", parent.display()))?;
            tmp.write_all(&bytes)
                .with_context(|| format!("write {}", dest.display()))?;
            tmp.as_file()
                .sync_all()
                .with_context(|| format!("sync {}", dest.display()))?;
            // A temp file is 0600; the node daemon may run as another user.
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt as _;
                tmp.as_file()
                    .set_permissions(std::fs::Permissions::from_mode(0o644))
                    .with_context(|| format!("set permissions on {}", dest.display()))?;
            }
            tmp.persist(&dest)
                .map_err(|e| e.error)
                .with_context(|| format!("rename into {}", dest.display()))?;
            Ok(())
        })
        .await
        .context("write panicked")?
    }

    async fn delete(&self, key: &str) -> anyhow::Result<()> {
        let path = self.resolve(key)?;
        match tokio::fs::remove_file(&path).await {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(anyhow::Error::new(e).context(format!("remove {}", path.display()))),
        }
    }
}

fn open_ctx(path: &Path) -> String {
    format!("open {}", path.display())
}

/// Walks `start`, a directory or file at or under `root`, without following
/// symlinks, skipping the root's `.decdn/` and everything that is not a
/// regular file. Names are relative to `root`.
fn walk_objects(root: &Path, start: &Path) -> ObjectListing {
    let mut listing = ObjectListing::default();
    let meta_dir = root.join(META_DIR);
    let walker = WalkDir::new(start)
        .follow_links(false)
        .sort_by_file_name()
        .into_iter()
        .filter_entry(|e| e.path() != meta_dir);
    for entry in walker {
        let entry = match entry {
            Ok(e) => e,
            Err(e) => {
                let name = e
                    .path()
                    .and_then(|p| p.strip_prefix(root).ok())
                    .and_then(rel_name)
                    .filter(|n| !n.is_empty())
                    .unwrap_or_else(|| ".".to_owned());
                listing.errors.push((name, e.to_string()));
                continue;
            }
        };
        if !entry.file_type().is_file() {
            continue;
        }
        let Ok(rel) = entry.path().strip_prefix(root) else {
            continue;
        };
        let Some(name) = rel_name(rel) else {
            listing.skipped.push((
                rel.to_string_lossy().into_owned(),
                "path is not valid UTF-8".to_owned(),
            ));
            continue;
        };
        let path = match SourcePath::new(&name) {
            Ok(p) => p,
            Err(e) => {
                listing.skipped.push((name, e.to_string()));
                continue;
            }
        };
        match fs_fingerprint(&entry) {
            Ok(fingerprint) => listing.objects.push(ObjectInfo { path, fingerprint }),
            Err(e) => listing.skipped.push((name, format!("{e:#}"))),
        }
    }
    listing
}

/// Whether the `/`-separated `path` is `scope` itself or lies below it.
pub(crate) fn is_at_or_under(path: &str, scope: &str) -> bool {
    path.strip_prefix(scope)
        .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
}

/// `rel` as a `/`-separated string; `None` when a component is not UTF-8.
fn rel_name(rel: &Path) -> Option<String> {
    let parts: Option<Vec<&str>> = rel.components().map(|c| c.as_os_str().to_str()).collect();
    Some(parts?.join("/"))
}

fn fs_fingerprint(entry: &walkdir::DirEntry) -> anyhow::Result<Fingerprint> {
    let meta = entry.metadata().context("read metadata")?;
    let since_epoch = meta
        .modified()
        .context("read modification time")?
        .duration_since(UNIX_EPOCH)
        .context("modification time is before the Unix epoch")?;
    let mtime_ns = u64::try_from(since_epoch.as_nanos())
        .context("modification time does not fit in 64 bits of nanoseconds")?;
    Ok(Fingerprint {
        size: meta.len(),
        version: Version::MtimeNs(mtime_ns),
    })
}

fn walk_meta(dir: &Path) -> anyhow::Result<Vec<MetaInfo>> {
    if !dir.is_dir() {
        return Ok(Vec::new());
    }
    let mut metas = Vec::new();
    for entry in WalkDir::new(dir).follow_links(false).sort_by_file_name() {
        let entry = entry.with_context(|| format!("walk {}", dir.display()))?;
        if !entry.file_type().is_file() {
            continue;
        }
        if let Some(hash) = entry.file_name().to_str().and_then(hash_from_meta_name) {
            let len = entry.metadata().ok().map(|m| m.len());
            metas.push(MetaInfo { hash, len });
        }
    }
    metas.sort_unstable_by_key(|m| m.hash);
    Ok(metas)
}

// ---------------------------------------------------------------------------
// S3
// ---------------------------------------------------------------------------

/// An S3 bucket origin root, optionally under a key prefix.
pub(crate) struct S3Store {
    bucket: Bucket,
    creds: Credentials,
    /// Empty, or ends with `/`.
    prefix: String,
    client: reqwest::Client,
}

impl std::fmt::Debug for S3Store {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3Store")
            .field("bucket", &self.bucket.name())
            .field("prefix", &self.prefix)
            .finish_non_exhaustive()
    }
}

/// Splits `s3://bucket[/prefix]` into the bucket and a prefix that is empty or
/// ends with `/`.
fn parse_s3_root(root: &str) -> anyhow::Result<(String, String)> {
    let rest = root
        .strip_prefix("s3://")
        .ok_or_else(|| anyhow!("{root} is not an s3:// root"))?;
    let (bucket, path) = rest.split_once('/').unwrap_or((rest, ""));
    if bucket.is_empty() {
        bail!("{root} names no bucket: expected s3://bucket[/prefix]");
    }
    let path = path.trim_matches('/');
    let prefix = if path.is_empty() {
        String::new()
    } else {
        format!("{path}/")
    };
    Ok((bucket.to_owned(), prefix))
}

/// Builds credentials from `get` (the environment in production).
fn credentials_from(get: impl Fn(&str) -> Option<String>) -> anyhow::Result<Credentials> {
    let (key, secret) = match (get("AWS_ACCESS_KEY_ID"), get("AWS_SECRET_ACCESS_KEY")) {
        (Some(key), Some(secret)) => (key, secret),
        (key, secret) => {
            let mut missing = Vec::new();
            if key.is_none() {
                missing.push("AWS_ACCESS_KEY_ID");
            }
            if secret.is_none() {
                missing.push("AWS_SECRET_ACCESS_KEY");
            }
            bail!(
                "S3 credentials are missing: set {} (and optionally AWS_SESSION_TOKEN)",
                missing.join(" and ")
            );
        }
    };
    Ok(match get("AWS_SESSION_TOKEN") {
        Some(token) => Credentials::new_with_token(key, secret, token),
        None => Credentials::new(key, secret),
    })
}

impl S3Store {
    /// A store over `bucket`, with keys under `prefix` (empty, or ending in `/`).
    ///
    /// # Errors
    ///
    /// The endpoint or bucket name cannot form a bucket URL, or the HTTP client
    /// cannot be built.
    pub(crate) fn new(
        bucket: &str,
        prefix: &str,
        opts: &S3Opts,
        creds: Credentials,
    ) -> anyhow::Result<Self> {
        let endpoint = match &opts.endpoint {
            Some(url) => url.clone(),
            None => Url::parse(&format!("https://s3.{}.amazonaws.com", opts.region))
                .context("AWS_REGION does not form an S3 endpoint")?,
        };
        let style = if opts.path_style {
            UrlStyle::Path
        } else {
            UrlStyle::VirtualHost
        };
        let bucket = Bucket::new(endpoint, style, bucket.to_owned(), opts.region.clone())
            .map_err(|e| anyhow!("cannot address bucket {bucket}: {e} (try --s3-path-style)"))?;
        decdn_common::tls::install_crypto_provider();
        let client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(30))
            .read_timeout(Duration::from_secs(120))
            .build()
            .context("build the S3 HTTP client")?;
        Ok(Self {
            bucket,
            creds,
            prefix: prefix.to_owned(),
            client,
        })
    }

    fn full_key(&self, key: &str) -> String {
        format!("{}{key}", self.prefix)
    }

    /// Sends a request. A transport error drops the URL, which carries the signature.
    async fn send(
        what: &str,
        request: reqwest::RequestBuilder,
    ) -> anyhow::Result<reqwest::Response> {
        request
            .send()
            .await
            .map_err(|e| anyhow::Error::new(e.without_url()).context(format!("S3 {what}")))
    }

    /// Lists every object whose key starts with `prefix`, following continuation tokens.
    async fn list_keys(
        &self,
        prefix: &str,
    ) -> anyhow::Result<Vec<rusty_s3::actions::list_objects_v2::ListObjectsContent>> {
        let mut out = Vec::new();
        let mut token: Option<String> = None;
        loop {
            let mut action = ListObjectsV2::new(&self.bucket, Some(&self.creds));
            action.with_prefix(prefix.to_owned());
            if let Some(t) = &token {
                action.with_continuation_token(t.clone());
            }
            let url = action.sign(PRESIGN_TTL);
            let resp = Self::send("list", self.client.get(url)).await?;
            let body = checked(resp, "list").await?.text().await.map_err(|e| {
                anyhow::Error::new(e.without_url()).context("S3 list: read the response")
            })?;
            let parsed = ListObjectsV2::parse_response(&body)
                .map_err(|e| anyhow!("S3 list: cannot parse the response: {e}"))?;
            out.extend(parsed.contents);
            match parsed.next_continuation_token {
                Some(next) if token.as_deref() != Some(next.as_str()) => token = Some(next),
                Some(_) => bail!("S3 list: the continuation token did not advance"),
                None => return Ok(out),
            }
        }
    }

    /// Lists every object under the root, or only those at or below `scope`.
    async fn list_objects(&self, scope: Option<&SourcePath>) -> anyhow::Result<ObjectListing> {
        let key_prefix = scope.map_or_else(
            || self.prefix.clone(),
            |s| format!("{}{}", self.prefix, s.as_str()),
        );
        let contents = self.list_keys(&key_prefix).await?;
        let mut listing = ObjectListing::default();
        let meta_dir = format!("{META_DIR}/");
        for item in contents {
            let Some(rel) = item.key.strip_prefix(self.prefix.as_str()) else {
                continue;
            };
            if rel.is_empty() || rel.ends_with('/') || rel.starts_with(&meta_dir) {
                continue;
            }
            // The key prefix also matches siblings such as `{scope}x`.
            if scope.is_some_and(|s| !is_at_or_under(rel, s.as_str())) {
                continue;
            }
            let (Some(size), Some(etag)) = (item.size, item.etag.as_deref()) else {
                listing
                    .skipped
                    .push((rel.to_owned(), "the listing has no size or ETag".to_owned()));
                continue;
            };
            let etag = etag.trim_matches('"');
            if etag.len() > MAX_ETAG_BYTES {
                listing.skipped.push((
                    rel.to_owned(),
                    format!("ETag is longer than {MAX_ETAG_BYTES} bytes"),
                ));
                continue;
            }
            match SourcePath::new(rel) {
                Ok(path) => listing.objects.push(ObjectInfo {
                    path,
                    fingerprint: Fingerprint {
                        size,
                        version: Version::ETag(etag.to_owned()),
                    },
                }),
                Err(e) => listing.skipped.push((rel.to_owned(), e.to_string())),
            }
        }
        listing.objects.sort_by(|a, b| a.path.cmp(&b.path));
        Ok(listing)
    }

    async fn list_meta(&self) -> anyhow::Result<Vec<MetaInfo>> {
        let dir = format!("{}{META_DIR}/", self.prefix);
        let contents = self.list_keys(&dir).await?;
        let mut metas: Vec<MetaInfo> = contents
            .iter()
            .filter_map(|c| {
                let hash = c.key.rsplit('/').next().and_then(hash_from_meta_name)?;
                Some(MetaInfo { hash, len: c.size })
            })
            .collect();
        metas.sort_unstable_by_key(|m| m.hash);
        metas.dedup_by_key(|m| m.hash);
        Ok(metas)
    }

    /// A ranged GET of `key`. `None` on a missing object.
    async fn get_range(
        &self,
        key: &str,
        range: String,
    ) -> anyhow::Result<Option<reqwest::Response>> {
        let full = self.full_key(key);
        let mut action = GetObject::new(&self.bucket, Some(&self.creds), &full);
        action.headers_mut().insert("range", range.clone());
        let url = action.sign(PRESIGN_TTL);
        let resp = Self::send("get", self.client.get(url).header("range", range)).await?;
        match resp.status() {
            StatusCode::NOT_FOUND => Ok(None),
            StatusCode::RANGE_NOT_SATISFIABLE => Ok(Some(resp)),
            _ => Ok(Some(checked(resp, "get").await?)),
        }
    }

    /// The first `max` bytes of `key` and its `Cache-Control`. The `416` that
    /// answers for an empty object carries no object header.
    async fn read_prefix(
        &self,
        key: &str,
        max: u64,
    ) -> anyhow::Result<Option<(Bytes, Option<HeaderValue>)>> {
        let range = format!("bytes=0-{}", max.saturating_sub(1));
        let Some(mut resp) = self.get_range(key, range).await? else {
            return Ok(None);
        };
        if resp.status() == StatusCode::RANGE_NOT_SATISFIABLE {
            return Ok(Some((Bytes::new(), None)));
        }
        let cache_control = resp.headers().get(CACHE_CONTROL).cloned();
        let cap = usize::try_from(max).unwrap_or(usize::MAX);
        let mut out = BytesMut::new();
        while out.len() < cap {
            let chunk = resp.chunk().await.map_err(|e| {
                anyhow::Error::new(e.without_url()).context("S3 get: read the response")
            })?;
            let Some(chunk) = chunk else { break };
            out.extend_from_slice(&chunk);
        }
        out.truncate(cap);
        Ok(Some((out.freeze(), cache_control)))
    }

    async fn cache_control(&self, key: &str) -> anyhow::Result<Option<HeaderValue>> {
        let full = self.full_key(key);
        let url = HeadObject::new(&self.bucket, Some(&self.creds), &full).sign(PRESIGN_TTL);
        let resp = Self::send("head", self.client.head(url)).await?;
        if resp.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        let resp = checked(resp, "head").await?;
        Ok(resp.headers().get(CACHE_CONTROL).cloned())
    }

    async fn read_from(&self, key: &str, start: u64) -> anyhow::Result<Bytes> {
        let resp = self
            .get_range(key, format!("bytes={start}-"))
            .await?
            .ok_or_else(|| anyhow!("S3 object {} does not exist", self.full_key(key)))?;
        if resp.status() == StatusCode::RANGE_NOT_SATISFIABLE {
            return Ok(Bytes::new());
        }
        let ranged = resp.status() == StatusCode::PARTIAL_CONTENT;
        let body = resp.bytes().await.map_err(|e| {
            anyhow::Error::new(e.without_url()).context("S3 get: read the response")
        })?;
        // A server that ignores `Range` answers 200 with the whole object.
        if ranged || start == 0 {
            return Ok(body);
        }
        let skip = usize::try_from(start).unwrap_or(usize::MAX).min(body.len());
        Ok(body.slice(skip..))
    }

    async fn reader(&self, path: &SourcePath) -> anyhow::Result<Box<dyn Read + Send>> {
        let full = self.full_key(path.as_str());
        let url = GetObject::new(&self.bucket, Some(&self.creds), &full).sign(PRESIGN_TTL);
        let resp = Self::send("get", self.client.get(url)).await?;
        let resp = checked(resp, "get").await?;
        let stream = resp
            .bytes_stream()
            .map_err(|e| std::io::Error::other(e.without_url()));
        Ok(Box::new(SyncIoBridge::new(StreamReader::new(stream))))
    }

    async fn put(
        &self,
        key: &str,
        bytes: Vec<u8>,
        cache_control: Option<&HeaderValue>,
    ) -> anyhow::Result<()> {
        let full = self.full_key(key);
        let mut action = PutObject::new(&self.bucket, Some(&self.creds), &full);
        if let Some(value) = cache_control {
            let value = value.to_str().context("the Cache-Control is not ASCII")?;
            action.headers_mut().insert(CACHE_CONTROL.as_str(), value);
        }
        let url = action.sign(PRESIGN_TTL);
        let mut request = self.client.put(url).body(bytes);
        if let Some(value) = cache_control {
            request = request.header(CACHE_CONTROL, value);
        }
        let resp = Self::send("put", request).await?;
        checked(resp, "put").await?;
        Ok(())
    }

    async fn delete(&self, key: &str) -> anyhow::Result<()> {
        let full = self.full_key(key);
        let url = DeleteObject::new(&self.bucket, Some(&self.creds), &full).sign(PRESIGN_TTL);
        let resp = Self::send("delete", self.client.delete(url)).await?;
        if resp.status() == StatusCode::NOT_FOUND {
            return Ok(());
        }
        checked(resp, "delete").await?;
        Ok(())
    }
}

/// Passes a success response through. A failure becomes an error naming the
/// status and, when the body is S3 error XML, its `<Code>`; the body itself
/// is dropped because it can echo request details.
async fn checked(resp: reqwest::Response, what: &str) -> anyhow::Result<reqwest::Response> {
    let status = resp.status();
    if status.is_success() {
        return Ok(resp);
    }
    let body = resp.text().await.unwrap_or_default();
    match error_code(&body) {
        Some(code) => bail!("S3 {what} failed with HTTP {status} ({code})"),
        None => bail!("S3 {what} failed with HTTP {status}"),
    }
}

/// The `<Code>` of an S3 error body, when it is a short alphanumeric word.
fn error_code(body: &str) -> Option<&str> {
    let start = body.find("<Code>")? + "<Code>".len();
    let rest = body.get(start..)?;
    let code = rest.get(..rest.find("</Code>")?)?;
    (!code.is_empty() && code.len() <= 64 && code.chars().all(|c| c.is_ascii_alphanumeric()))
        .then_some(code)
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic
)]
mod tests;
