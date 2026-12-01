//! The origin `.meta` object: one per blob hash, at `.decdn/{hh}/{H}.meta`.
//!
//! An origin serves a blob from the publisher's own paths. The `.meta` object
//! names those paths (the sources), fingerprints each one, and carries the
//! blob's size proof and its pre-order bao outboard. A reader reads the header
//! with one bounded prefix read, then ranges into the outboard that follows it.
//! Nothing here verifies a hash: the size proof and every range verify against
//! the blob root at their point of use.
//!
//! # Wire encoding
//!
//! All integers are little-endian.
//!
//! ```text
//! size u64 | proof_len u16 | proof | count u8 | source * count | outboard
//! source = path_len u16 | path (UTF-8) | fp_size u64 | tag u8 | version
//! version = tag 0: etag_len u16 | etag bytes
//!         | tag 1: mtime u64 (nanoseconds since the Unix epoch)
//! ```
//!
//! [`MetaHeader::encode`] sorts sources by path, so equal content and equal
//! sources give equal bytes.

use std::fmt;

use bytes::Bytes;

use crate::origin_seed::shard_prefix;
use crate::size_proof::MAX_SIZE_PROOF_BYTES;

/// Directory at an origin root that holds the `.meta` objects.
pub const META_DIR: &str = ".decdn";
/// File-name suffix of a `.meta` object.
pub const META_SUFFIX: &str = ".meta";
/// Most sources one `.meta` lists.
pub const MAX_SOURCES: usize = 16;
/// Longest source path, in UTF-8 bytes.
pub const MAX_SOURCE_PATH_BYTES: usize = 1024;
/// Longest `ETag` a fingerprint holds, in bytes.
pub const MAX_ETAG_BYTES: usize = 128;
/// Longest encoded header: a reader that reads this many bytes of a `.meta`
/// holds the whole header.
pub const MAX_META_HEADER_BYTES: usize = 8
    + 2
    + MAX_SIZE_PROOF_BYTES
    + 1
    + MAX_SOURCES * (2 + MAX_SOURCE_PATH_BYTES + 8 + 1 + 2 + MAX_ETAG_BYTES);

const TAG_ETAG: u8 = 0;
const TAG_MTIME: u8 = 1;

/// Errors from building, encoding or parsing a `.meta` header.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum MetaError {
    /// The header lists no source.
    #[error("meta lists no source")]
    NoSources,
    /// The header lists more than [`MAX_SOURCES`] sources.
    #[error("meta lists more than {MAX_SOURCES} sources")]
    TooManySources,
    /// The size proof is longer than [`MAX_SIZE_PROOF_BYTES`].
    #[error("size proof is longer than {MAX_SIZE_PROOF_BYTES} bytes")]
    ProofTooLong,
    /// A source path is longer than [`MAX_SOURCE_PATH_BYTES`].
    #[error("source path is longer than {MAX_SOURCE_PATH_BYTES} bytes")]
    PathTooLong,
    /// A source path breaks a path rule; the text names the rule.
    #[error("bad source path: {0}")]
    BadPath(&'static str),
    /// An `ETag` is longer than [`MAX_ETAG_BYTES`].
    #[error("etag is longer than {MAX_ETAG_BYTES} bytes")]
    ETagTooLong,
    /// A version tag is neither `0` (`ETag`) nor `1` (mtime).
    #[error("unknown version tag {0}")]
    BadVersionTag(u8),
    /// An `ETag` is not valid UTF-8.
    #[error("etag is not valid UTF-8")]
    BadETag,
    /// Two sources name the same path.
    #[error("two sources name the same path")]
    DuplicatePath,
    /// The input ends before the header does.
    #[error("meta header is truncated")]
    Truncated,
}

/// `.decdn/{hh}/{hex}.meta`, the key of the `.meta` for the hash `hash_hex`
/// (64 lowercase hex characters).
#[must_use]
pub fn meta_key(hash_hex: &str) -> String {
    format!(
        "{META_DIR}/{}/{hash_hex}{META_SUFFIX}",
        shard_prefix(hash_hex)
    )
}

/// The hash a `.meta` file name encodes. Accepts only `{64 lowercase hex}.meta`.
#[must_use]
pub fn hash_from_meta_name(file_name: &str) -> Option<[u8; 32]> {
    let hex = file_name.strip_suffix(META_SUFFIX)?;
    if hex.len() != 64 {
        return None;
    }
    let mut out = [0u8; 32];
    for (slot, pair) in out.iter_mut().zip(hex.as_bytes().chunks(2)) {
        let &[hi, lo] = pair else {
            return None;
        };
        *slot = (nibble(hi)? << 4) | nibble(lo)?;
    }
    Some(out)
}

const fn nibble(c: u8) -> Option<u8> {
    match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        _ => None,
    }
}

/// A path under an origin root that names one source of a blob.
///
/// The path is relative, `/`-separated and free of `.`, `..` and empty
/// segments, so joining it to a root cannot leave the root. Its first segment
/// holds no `:` (a URL scheme or a drive letter) and is not [`META_DIR`], so a
/// source never names the index itself.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SourcePath(String);

impl SourcePath {
    /// Checks `s` against the path rules.
    ///
    /// # Errors
    ///
    /// [`MetaError::PathTooLong`] or [`MetaError::BadPath`] naming the rule `s` breaks.
    pub fn new(s: &str) -> Result<Self, MetaError> {
        if s.is_empty() {
            return Err(MetaError::BadPath("empty"));
        }
        if s.len() > MAX_SOURCE_PATH_BYTES {
            return Err(MetaError::PathTooLong);
        }
        if s.starts_with('/') {
            return Err(MetaError::BadPath("leading slash"));
        }
        if s.contains(['\\', '\0']) {
            return Err(MetaError::BadPath("backslash or NUL"));
        }
        let mut segments = s.split('/');
        let first = segments.next().unwrap_or_default();
        if first.contains(':') {
            return Err(MetaError::BadPath("colon in first segment"));
        }
        if first == META_DIR {
            return Err(MetaError::BadPath("inside the index directory"));
        }
        if s.split('/').any(|seg| matches!(seg, "" | "." | "..")) {
            return Err(MetaError::BadPath("empty, `.` or `..` segment"));
        }
        Ok(Self(s.to_owned()))
    }

    /// The path text.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for SourcePath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// How a fingerprint tells that a source changed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Version {
    /// The `ETag` an object store reports.
    ETag(String),
    /// A modification time, in nanoseconds since the Unix epoch.
    MtimeNs(u64),
}

/// What a source looked like when it was indexed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Fingerprint {
    /// Source length in bytes.
    pub size: u64,
    /// Source version marker.
    pub version: Version,
}

/// One path that holds the blob's bytes, with its fingerprint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Source {
    /// Where the bytes live under the origin root.
    pub path: SourcePath,
    /// The source as indexed.
    pub fingerprint: Fingerprint,
}

/// The decoded front of a `.meta` object: everything before the outboard.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetaHeader {
    /// Blob size in bytes.
    pub size: u64,
    /// The blob's size proof ([`crate::verify_size_proof`] checks it).
    pub size_proof: Bytes,
    /// The paths that hold the blob, one to [`MAX_SOURCES`].
    pub sources: Vec<Source>,
}

impl MetaHeader {
    /// Encodes the header, with sources sorted by path.
    ///
    /// # Errors
    ///
    /// [`MetaError::NoSources`], [`MetaError::TooManySources`],
    /// [`MetaError::ProofTooLong`] or [`MetaError::ETagTooLong`] when a limit is exceeded.
    pub fn encode(&self) -> Result<Vec<u8>, MetaError> {
        if self.sources.is_empty() {
            return Err(MetaError::NoSources);
        }
        if self.sources.len() > MAX_SOURCES {
            return Err(MetaError::TooManySources);
        }
        let proof_len =
            u16::try_from(self.size_proof.len()).map_err(|_| MetaError::ProofTooLong)?;
        if self.size_proof.len() > MAX_SIZE_PROOF_BYTES {
            return Err(MetaError::ProofTooLong);
        }
        let count = u8::try_from(self.sources.len()).map_err(|_| MetaError::TooManySources)?;
        let mut sources: Vec<&Source> = self.sources.iter().collect();
        sources.sort_by(|a, b| a.path.cmp(&b.path));
        if sources.windows(2).any(|w| match w {
            [a, b] => a.path == b.path,
            _ => false,
        }) {
            return Err(MetaError::DuplicatePath);
        }

        let mut out = Vec::new();
        out.extend_from_slice(&self.size.to_le_bytes());
        out.extend_from_slice(&proof_len.to_le_bytes());
        out.extend_from_slice(&self.size_proof);
        out.push(count);
        for s in sources {
            let path = s.path.as_str().as_bytes();
            let path_len = u16::try_from(path.len()).map_err(|_| MetaError::PathTooLong)?;
            out.extend_from_slice(&path_len.to_le_bytes());
            out.extend_from_slice(path);
            out.extend_from_slice(&s.fingerprint.size.to_le_bytes());
            match &s.fingerprint.version {
                Version::ETag(e) => {
                    if e.len() > MAX_ETAG_BYTES {
                        return Err(MetaError::ETagTooLong);
                    }
                    let len = u16::try_from(e.len()).map_err(|_| MetaError::ETagTooLong)?;
                    out.push(TAG_ETAG);
                    out.extend_from_slice(&len.to_le_bytes());
                    out.extend_from_slice(e.as_bytes());
                }
                Version::MtimeNs(ns) => {
                    out.push(TAG_MTIME);
                    out.extend_from_slice(&ns.to_le_bytes());
                }
            }
        }
        Ok(out)
    }

    /// Decodes a header from the front of `prefix` and returns it with its
    /// encoded length, which is where the outboard starts. `prefix` may run
    /// past the header. Nothing is verified against a hash.
    ///
    /// # Errors
    ///
    /// [`MetaError::Truncated`] when `prefix` ends inside the header, and the
    /// limit and path errors when a field breaks a rule.
    pub fn parse(prefix: &[u8]) -> Result<(Self, usize), MetaError> {
        let mut r = Reader { rest: prefix };
        let size = r.u64()?;
        let proof_len = usize::from(r.u16()?);
        if proof_len > MAX_SIZE_PROOF_BYTES {
            return Err(MetaError::ProofTooLong);
        }
        let size_proof = Bytes::copy_from_slice(r.take(proof_len)?);
        let count = usize::from(r.u8()?);
        if count == 0 {
            return Err(MetaError::NoSources);
        }
        if count > MAX_SOURCES {
            return Err(MetaError::TooManySources);
        }
        let mut sources = Vec::with_capacity(count);
        for _ in 0..count {
            let path_len = usize::from(r.u16()?);
            if path_len > MAX_SOURCE_PATH_BYTES {
                return Err(MetaError::PathTooLong);
            }
            let path = std::str::from_utf8(r.take(path_len)?)
                .map_err(|_| MetaError::BadPath("not UTF-8"))?;
            let path = SourcePath::new(path)?;
            let fp_size = r.u64()?;
            let version = match r.u8()? {
                TAG_ETAG => {
                    let len = usize::from(r.u16()?);
                    if len > MAX_ETAG_BYTES {
                        return Err(MetaError::ETagTooLong);
                    }
                    let etag =
                        String::from_utf8(r.take(len)?.to_vec()).map_err(|_| MetaError::BadETag)?;
                    Version::ETag(etag)
                }
                TAG_MTIME => Version::MtimeNs(r.u64()?),
                other => return Err(MetaError::BadVersionTag(other)),
            };
            if sources.iter().any(|s: &Source| s.path == path) {
                return Err(MetaError::DuplicatePath);
            }
            sources.push(Source {
                path,
                fingerprint: Fingerprint {
                    size: fp_size,
                    version,
                },
            });
        }
        let used = prefix.len().saturating_sub(r.rest.len());
        Ok((
            Self {
                size,
                size_proof,
                sources,
            },
            used,
        ))
    }
}

/// The `.meta` object bytes: the encoded header followed by `outboard`.
///
/// # Errors
///
/// Any error [`MetaHeader::encode`] returns.
pub fn encode_meta(header: &MetaHeader, outboard: &[u8]) -> Result<Vec<u8>, MetaError> {
    let mut out = header.encode()?;
    out.extend_from_slice(outboard);
    Ok(out)
}

/// A forward cursor over a header prefix.
struct Reader<'a> {
    rest: &'a [u8],
}

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8], MetaError> {
        let head = self.rest.get(..n).ok_or(MetaError::Truncated)?;
        self.rest = self.rest.get(n..).ok_or(MetaError::Truncated)?;
        Ok(head)
    }

    fn u8(&mut self) -> Result<u8, MetaError> {
        self.take(1)?.first().copied().ok_or(MetaError::Truncated)
    }

    fn u16(&mut self) -> Result<u16, MetaError> {
        let b: [u8; 2] = self.take(2)?.try_into().map_err(|_| MetaError::Truncated)?;
        Ok(u16::from_le_bytes(b))
    }

    fn u64(&mut self) -> Result<u64, MetaError> {
        let b: [u8; 8] = self.take(8)?.try_into().map_err(|_| MetaError::Truncated)?;
        Ok(u64::from_le_bytes(b))
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // tests
mod tests;
