//! Test helpers for origin stubs: build a blob's `.meta` object and answer
//! the [`crate::Origin`] reads of it from memory.
//!
//! Built only for tests and under the `test-util` feature.

use std::sync::Arc;

use bytes::Bytes;
use decdn_bao_range::{Fingerprint, MetaHeader, Source, SourcePath, Version};

use crate::error::OriginPullError;
use crate::origin::{Origin, OriginRangeFetch, OriginRangeRequest, OriginRoot};
use crate::{Hash, NamespaceId};

/// A blob's `.meta` object, as `decdn origin index` writes it.
#[derive(Debug, Clone)]
pub struct MetaObject {
    /// The blob's root hash.
    pub hash: Hash,
    /// The blob size in bytes.
    pub size: u64,
    /// The object's key, `.decdn/{hh}/{H}.meta`.
    pub key: String,
    /// The whole object: the encoded header, then the outboard.
    pub bytes: Bytes,
    /// The encoded header's length: where the outboard starts.
    pub header_len: usize,
    /// The pre-order outboard that follows the header.
    pub outboard: Bytes,
}

impl MetaObject {
    /// The object cut to its first `len` bytes.
    #[must_use]
    pub fn cut(&self, len: usize) -> Bytes {
        self.bytes.slice(..len.min(self.bytes.len()))
    }
}

/// The `.meta` object of `data` that names `sources`, each fingerprinted with
/// the blob size and a zero mtime.
///
/// # Errors
///
/// A source path that breaks a path rule, or more sources than a `.meta` holds.
pub fn meta_object(data: &[u8], sources: &[&str]) -> anyhow::Result<MetaObject> {
    let size = u64::try_from(data.len())?;
    let encoded = decdn_bao_range::encode_outboard(data, size)?;
    let sources = sources
        .iter()
        .map(|path| {
            Ok(Source {
                path: SourcePath::new(path)?,
                fingerprint: Fingerprint {
                    size,
                    version: Version::MtimeNs(0),
                },
            })
        })
        .collect::<Result<Vec<_>, decdn_bao_range::MetaError>>()?;
    let header = MetaHeader {
        size,
        size_proof: encoded.size_proof.clone(),
        sources,
    };
    let header_len = header.encode()?.len();
    let bytes = Bytes::from(decdn_bao_range::encode_meta(&header, &encoded.outboard)?);
    Ok(MetaObject {
        hash: Hash::new(data),
        size,
        key: decdn_bao_range::meta_key(&encoded.hash_hex),
        bytes,
        header_len,
        outboard: Bytes::from(encoded.outboard),
    })
}

/// What [`crate::Origin::read_prefix`] answers for `object`: its first `max`
/// bytes.
#[must_use]
pub fn object_prefix(object: &Bytes, max: u64) -> Bytes {
    let max = usize::try_from(max).unwrap_or(usize::MAX);
    object.slice(..max.min(object.len()))
}

/// What [`crate::Origin::read_range`] answers for `object`: exactly the
/// span, or a permanent fault for an object shorter than the span.
///
/// # Errors
///
/// [`OriginPullError::Permanent`] when the span runs past the object.
pub fn object_range(
    object: &Bytes,
    req: OriginRangeRequest,
) -> Result<OriginRangeFetch, OriginPullError> {
    let start = usize::try_from(req.fetch_start).unwrap_or(usize::MAX);
    let end = usize::try_from(req.fetch_end).unwrap_or(usize::MAX);
    if end > object.len() || start > end {
        return Err(OriginPullError::Permanent(anyhow::anyhow!(
            "object of {} bytes is shorter than the range [{start}, {end})",
            object.len()
        )));
    }
    Ok(OriginRangeFetch::Ranged {
        data: object.slice(start..end),
    })
}

/// An origin root over `origin` that serves namespace `1`. A miss in
/// [`crate::ANY_NAMESPACE`] reaches it too.
#[must_use]
pub fn root(origin: Arc<dyn Origin>) -> OriginRoot {
    OriginRoot {
        origin,
        namespaces: vec![namespace(1)],
    }
}

/// [`root`] for each of `origins`, in order.
#[must_use]
pub fn roots(origins: impl IntoIterator<Item = Arc<dyn Origin>>) -> Vec<OriginRoot> {
    origins.into_iter().map(root).collect()
}

/// The namespace id of the positive integer `n` (big-endian `uint256`).
#[must_use]
pub fn namespace(n: u64) -> NamespaceId {
    let mut id = [0u8; 32];
    for (slot, byte) in id.iter_mut().rev().zip(n.to_le_bytes()) {
        *slot = byte;
    }
    id
}
