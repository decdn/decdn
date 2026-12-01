//! Filesystem origin backend.
//!
//! Reads the files under a local root directory: each blob's
//! `{base}/.decdn/{hh}/{H}.meta` and the publisher's own source paths it
//! names. Useful for local dev, pre-seeded caches, and operators who serve
//! a directory tree without standing up an HTTP server.

use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;

use anyhow::Context;
use bytes::Bytes;
use iroh_blobs::Hash;
use tokio::io::{AsyncReadExt, AsyncSeekExt};

use super::{Origin, OriginKind, OriginRangeFetch, OriginRangeRequest};
use crate::error::OriginPullError;

/// Origin backed by a local filesystem directory. Every read names a
/// `/`-separated key under `base`; the engine is responsible for BLAKE3
/// verification after the bytes come back (same contract as every other
/// [`Origin`] impl).
#[derive(Debug, Clone)]
pub struct FilesystemOrigin {
    /// Canonicalized at construction so the per-read containment check
    /// compares two resolved paths — see [`Self::new`] and
    /// [`Self::resolve_regular`].
    base: PathBuf,
}

impl FilesystemOrigin {
    /// Construct an origin rooted at `base`. Fails fast if `base` doesn't
    /// exist or isn't a directory — a typo in the config shouldn't surface
    /// as a per-request miss.
    ///
    /// `base` is canonicalized so the per-read containment check can
    /// compare a resolved blob path against a resolved root. Without this,
    /// an operator who configured the origin via a symlinked path would
    /// have every read look "outside" itself.
    pub async fn new(base: impl Into<PathBuf>) -> anyhow::Result<Self> {
        let base = base.into();
        let meta = tokio::fs::metadata(&base)
            .await
            .with_context(|| format!("cache.origin.path {} is not accessible", base.display()))?;
        if !meta.is_dir() {
            anyhow::bail!("cache.origin.path {} is not a directory", base.display());
        }
        let base = tokio::fs::canonicalize(&base).await.with_context(|| {
            format!(
                "cache.origin.path {} could not be canonicalized",
                base.display()
            )
        })?;
        Ok(Self { base })
    }

    /// Expose the configured base for diagnostics / logging.
    pub fn base(&self) -> &Path {
        &self.base
    }

    /// The path of the `/`-separated `key` under the base. Each segment is
    /// pushed on its own, so a leading slash cannot replace the base; empty
    /// and `.` segments are dropped. A `..` segment or a symlink that leaves
    /// the base is caught by [`Self::resolve_regular`].
    fn path_for_key(&self, key: &str) -> PathBuf {
        key.split('/')
            .filter(|seg| !seg.is_empty() && *seg != ".")
            .fold(self.base.clone(), |path, seg| path.join(seg))
    }

    /// Read exactly `[req.fetch_start, req.fetch_end)` of the regular file at
    /// `path`. `NotFound` when nothing exists there; an object shorter than
    /// the span is a permanent fault.
    async fn read_span(
        &self,
        path: &Path,
        req: OriginRangeRequest,
    ) -> Result<OriginRangeFetch, OriginPullError> {
        let Some((canonical, _)) = self.resolve_regular(path).await? else {
            return Ok(OriginRangeFetch::NotFound);
        };

        let mut file = match tokio::fs::File::open(&canonical).await {
            Ok(f) => f,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                return Ok(OriginRangeFetch::NotFound);
            }
            Err(err) => {
                let msg = format!("cache.origin.path open failed for {}", canonical.display());
                return Err(classify_io_error(err).map_inner(|e| e.context(msg)));
            }
        };

        // Empty span only arises for a zero-length blob; nothing to read.
        if req.is_empty() {
            return Ok(OriginRangeFetch::Ranged { data: Bytes::new() });
        }

        // Seek to the start and read exactly `req.len()` bytes. A short read
        // (the on-disk object is smaller than the span the engine derived
        // from the proven blob size) means the origin copy is stale or
        // truncated: a permanent fault.
        if let Err(err) = file.seek(std::io::SeekFrom::Start(req.fetch_start)).await {
            let msg = format!("cache.origin.path seek failed for {}", canonical.display());
            return Err(classify_io_error(err).map_inner(|e| e.context(msg)));
        }
        let want = usize::try_from(req.len()).unwrap_or(usize::MAX);
        let mut data = vec![0u8; want];
        if let Err(err) = file.read_exact(&mut data).await {
            if err.kind() == std::io::ErrorKind::UnexpectedEof {
                return Err(OriginPullError::Permanent(anyhow::anyhow!(
                    "cache.origin.path entry {} is shorter than the range [{}, {})",
                    canonical.display(),
                    req.fetch_start,
                    req.fetch_end
                )));
            }
            let msg = format!(
                "cache.origin.path range read failed for {}",
                canonical.display()
            );
            return Err(classify_io_error(err).map_inner(|e| e.context(msg)));
        }

        Ok(OriginRangeFetch::Ranged {
            data: Bytes::from(data),
        })
    }

    /// Resolve `path` to a regular file inside `base`, before anything
    /// opens it. [`Origin::read_prefix`] and [`Origin::read_range`] both go
    /// through here.
    ///
    /// A `..` key segment, or a symlink dropped into the tree by an operator
    /// mistake or compromised tooling, could otherwise turn a read into an
    /// arbitrary-file read of anything the process can see, and the
    /// engine's BLAKE3 check happens *after* the bytes already left the
    /// disk, so it is not a defense for what got read in the first place.
    /// The path is canonicalized and the result must sit under the
    /// (already-canonical) base; an escape is a permanent failure.
    ///
    /// The resolved path is then stat'ed and must be a regular file. A
    /// FIFO blocks `open` until a writer appears, and a device reports a
    /// zero length but may never end when read. This check keeps out a
    /// FIFO or device inside the base; a symlink out to `/dev` already
    /// fails containment. The stat never opens the file, so it cannot
    /// block.
    ///
    /// A path swapped between this stat and the caller's open is not
    /// covered here.
    ///
    /// `Ok(None)` means nothing exists at the path: no leaf, or no parent
    /// directory. Each caller maps that to its own "absent" answer. A
    /// dangling symlink (a leaf or its parent directory whose target does
    /// not exist) is not an absence: it is an operator mistake, for example
    /// an origin tree bind-mounted into a container with absolute links, so
    /// it is a permanent failure. As an absence, the `.meta` read would
    /// report it as an authoritative `Ok(None)` with no log at any level.
    async fn resolve_regular(
        &self,
        path: &Path,
    ) -> Result<Option<(PathBuf, std::fs::Metadata)>, OriginPullError> {
        let canonical = match tokio::fs::canonicalize(path).await {
            Ok(p) => p,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                return match dangling_link(path).await {
                    Some(link) => Err(OriginPullError::Permanent(anyhow::anyhow!(
                        "cache.origin.path entry {} is a symlink whose target does not exist",
                        link.display()
                    ))),
                    None => self.absent_unless_base_gone().await,
                };
            }
            Err(err) => {
                let msg = format!(
                    "cache.origin.path canonicalize failed for {}",
                    path.display()
                );
                return Err(classify_io_error(err).map_inner(|e| e.context(msg)));
            }
        };
        if !canonical.starts_with(&self.base) {
            return Err(OriginPullError::Permanent(anyhow::anyhow!(
                "cache.origin.path entry {} resolves to {} which is outside base {}",
                path.display(),
                canonical.display(),
                self.base.display()
            )));
        }
        let meta = match tokio::fs::metadata(&canonical).await {
            Ok(m) => m,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(err) => {
                let msg = format!("cache.origin.path stat failed for {}", canonical.display());
                return Err(classify_io_error(err).map_inner(|e| e.context(msg)));
            }
        };
        if !meta.is_file() {
            return Err(OriginPullError::Permanent(anyhow::anyhow!(
                "cache.origin.path entry {} is not a regular file",
                canonical.display()
            )));
        }
        Ok(Some((canonical, meta)))
    }

    /// The answer for a path that does not resolve and is no dangling link:
    /// an absence while the base still exists, else a permanent failure. The
    /// base is checked once at construction, so a base directory that is
    /// deleted later, or that sits below a mount point and goes with the
    /// unmount, would otherwise read as every hash being absent. A base that
    /// is itself the mount point still exists as an empty directory after an
    /// unmount and keeps the absence, as does a stat error other than
    /// `NotFound`.
    async fn absent_unless_base_gone<T>(&self) -> Result<Option<T>, OriginPullError> {
        match tokio::fs::metadata(&self.base).await {
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                Err(OriginPullError::Permanent(anyhow::anyhow!(
                    "cache.origin.path base {} no longer exists",
                    self.base.display()
                )))
            }
            _ => Ok(None),
        }
    }
}

/// The dangling symlink that makes `path` fail to resolve, if one does: the
/// leaf `path` itself, or its parent directory. `None` when neither is a
/// symlink whose target is missing, so the path is genuinely absent.
///
/// A component counts only when `symlink_metadata` sees a link and
/// `metadata` cannot follow it. Thus a valid symlinked directory with no
/// leaf under it stays an absence. An error from either
/// call reads as "not dangling" — the caller then keeps the absent answer it
/// would have given before this probe ran — and logs at debug, so a probe
/// failure (an ESTALE or a permission flip mid-check) leaves a trace.
async fn dangling_link(path: &Path) -> Option<&Path> {
    for candidate in [Some(path), path.parent()].into_iter().flatten() {
        let is_link = match tokio::fs::symlink_metadata(candidate).await {
            Ok(m) => m.file_type().is_symlink(),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => false,
            Err(err) => {
                tracing::debug!(
                    path = %candidate.display(),
                    error = %err,
                    "dangling-link probe lstat failed; keeping the absent answer",
                );
                false
            }
        };
        if !is_link {
            continue;
        }
        match tokio::fs::metadata(candidate).await {
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Some(candidate),
            Ok(_) => {}
            Err(err) => {
                tracing::debug!(
                    path = %candidate.display(),
                    error = %err,
                    "dangling-link probe stat failed; keeping the absent answer",
                );
            }
        }
    }
    None
}

/// Classify a filesystem `io::Error` as transient or permanent. Most FS
/// failures (`PermissionDenied`, "not a directory", read errors on a
/// closed file handle) are deterministic — retry won't change the
/// answer. The handful of error kinds the kernel uses for "the syscall
/// got interrupted, try again" are retriable, and so is `ESTALE`
/// (`StaleNetworkFileHandle`): on an NFS-backed base it usually clears on
/// the next path lookup, which `canonicalize` does on every read.
///
/// `NotFound` is intentionally not handled here: a `NotFound` path lookup
/// is `Ok(None)` from [`FilesystemOrigin::resolve_regular`], and each read
/// maps that, and a `NotFound` open, to its own absent answer. A symlink
/// escape, a dangling symlink and a non-regular file are not `io::Error`s
/// either: `resolve_regular` emits `OriginPullError::Permanent` directly.
fn classify_io_error(err: std::io::Error) -> OriginPullError {
    use std::io::ErrorKind;
    match err.kind() {
        ErrorKind::Interrupted
        | ErrorKind::TimedOut
        | ErrorKind::ResourceBusy
        | ErrorKind::WouldBlock
        | ErrorKind::StaleNetworkFileHandle => OriginPullError::Transient(err.into()),
        _ => OriginPullError::Permanent(err.into()),
    }
}

impl Origin for FilesystemOrigin {
    fn kind(&self) -> OriginKind {
        OriginKind::Filesystem
    }

    fn read_prefix(
        &self,
        key: &str,
        max: u64,
    ) -> Pin<Box<dyn Future<Output = Result<Option<Bytes>, OriginPullError>> + Send + '_>> {
        let path = self.path_for_key(key);
        Box::pin(async move {
            let Some((canonical, meta)) = self.resolve_regular(&path).await? else {
                return Ok(None);
            };
            let file = match tokio::fs::File::open(&canonical).await {
                Ok(f) => f,
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
                Err(err) => {
                    let msg = format!("cache.origin.path open failed for {}", canonical.display());
                    return Err(classify_io_error(err).map_inner(|e| e.context(msg)));
                }
            };
            let want = meta.len().min(max);
            // `take(max)` bounds the read even when the file grew after the stat.
            let mut buf = Vec::new();
            buf.try_reserve_exact(usize::try_from(want).unwrap_or(usize::MAX))
                .map_err(|err| {
                    classify_io_error(std::io::Error::new(std::io::ErrorKind::OutOfMemory, err))
                })?;
            file.take(max).read_to_end(&mut buf).await.map_err(|err| {
                let msg = format!(
                    "cache.origin.path prefix read failed for {}",
                    canonical.display()
                );
                classify_io_error(err).map_inner(|e| e.context(msg))
            })?;
            Ok(Some(Bytes::from(buf)))
        })
    }

    fn read_range(
        &self,
        key: &str,
        req: OriginRangeRequest,
    ) -> Pin<Box<dyn Future<Output = Result<OriginRangeFetch, OriginPullError>> + Send + '_>> {
        let path = self.path_for_key(key);
        Box::pin(async move { self.read_span(&path, req).await })
    }

    fn enumerate(
        &self,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<Hash>, OriginPullError>> + Send + '_>> {
        Box::pin(async move {
            // Presence-only walk of `{base}/.decdn/{hh}/{H}.meta`: the file
            // name is the hash, so no content is read. A name that is not
            // `{64 hex}.meta` under its own shard is ignored.
            let meta_dir = self.base.join(decdn_bao_range::META_DIR);
            let mut shards = match tokio::fs::read_dir(&meta_dir).await {
                Ok(rd) => rd,
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                    return Ok(Vec::new());
                }
                Err(err) => {
                    let msg = format!(
                        "cache.origin.path read_dir failed for {}",
                        meta_dir.display()
                    );
                    return Err(classify_io_error(err).map_inner(|e| e.context(msg)));
                }
            };
            let mut out = Vec::new();
            while let Some(shard) = shards.next_entry().await.map_err(|err| {
                classify_io_error(err)
                    .map_inner(|e| e.context("cache.origin.path shard read failed".to_string()))
            })? {
                let shard_name = shard.file_name();
                let Some(shard_str) = shard_name.to_str().filter(|s| s.len() == 2) else {
                    continue;
                };
                match shard.file_type().await {
                    Ok(ft) if ft.is_dir() => {}
                    _ => continue,
                }
                // A shard that vanished mid-walk is not fatal to the rest.
                let Ok(mut entries) = tokio::fs::read_dir(shard.path()).await else {
                    continue;
                };
                while let Some(entry) = entries.next_entry().await.map_err(|err| {
                    classify_io_error(err)
                        .map_inner(|e| e.context("cache.origin.path entry read failed".to_string()))
                })? {
                    let name = entry.file_name();
                    let Some(bytes) = name.to_str().and_then(decdn_bao_range::hash_from_meta_name)
                    else {
                        continue;
                    };
                    let hash = Hash::from_bytes(bytes);
                    if hash.to_hex().get(..2) == Some(shard_str) {
                        out.push(hash);
                    }
                }
            }
            Ok(out)
        })
    }
}

#[cfg(test)]
mod tests;
