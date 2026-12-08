//! The blob header, the size constants and the length layout.

use crate::error::SealError;
use crate::key::ContentId;

/// Plaintext bytes in every chunk but the last.
pub const CHUNK_PLAINTEXT: usize = 65536;
/// The Poly1305 tag length appended to every chunk.
pub const TAG_LEN: usize = 16;
/// The header length: magic (6), `epoch_chunks` (4), content id (16).
pub const HEADER_LEN: usize = 26;

const MAGIC: &[u8; 6] = b"DSEAL1";
const CHUNK_PLAINTEXT_U64: u64 = 65536;
const TAG_LEN_U64: u64 = 16;
const HEADER_LEN_U64: u64 = 26;
/// A full ciphertext chunk: plaintext plus tag.
const CHUNK_CIPHERTEXT_U64: u64 = CHUNK_PLAINTEXT_U64 + TAG_LEN_U64;

/// The 26-byte header of a sealed blob: the ASCII magic `DSEAL1`,
/// `epoch_chunks` (u32 LE) and the content id. The header is also the AAD of
/// every chunk.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Header {
    /// Chunks per epoch. `0` puts the whole blob in epoch 0.
    pub epoch_chunks: u32,
    /// The object's public random name.
    pub content_id: ContentId,
}

impl Header {
    /// The header bytes.
    #[must_use]
    pub const fn encode(&self) -> [u8; HEADER_LEN] {
        let mut out = [0u8; HEADER_LEN];
        let (magic, rest) = out.split_at_mut(MAGIC.len());
        magic.copy_from_slice(MAGIC);
        let (chunks, id) = rest.split_at_mut(4);
        chunks.copy_from_slice(&self.epoch_chunks.to_le_bytes());
        id.copy_from_slice(&self.content_id.0);
        out
    }

    /// Parses the first [`HEADER_LEN`] bytes of `bytes`.
    ///
    /// # Errors
    ///
    /// Returns [`SealError::BadHeader`] when `bytes` is shorter than the header
    /// or the magic differs.
    pub fn decode(bytes: &[u8]) -> Result<Self, SealError> {
        let head = bytes.get(..HEADER_LEN).ok_or(SealError::BadHeader)?;
        let (magic, rest) = head.split_at(MAGIC.len());
        if magic != MAGIC {
            return Err(SealError::BadHeader);
        }
        let (chunks, id) = rest.split_at(4);
        let epoch_chunks = u32::from_le_bytes(chunks.try_into().map_err(|_| SealError::BadHeader)?);
        let content_id = ContentId(id.try_into().map_err(|_| SealError::BadHeader)?);
        Ok(Self {
            epoch_chunks,
            content_id,
        })
    }

    /// The epoch that chunk `chunk` belongs to.
    #[must_use]
    pub fn epoch_of(&self, chunk: u64) -> u64 {
        match self.epoch_chunks {
            0 => 0,
            n => chunk / u64::from(n),
        }
    }
}

/// The 12-byte chunk nonce: the chunk index (u64 LE), three zero bytes, then
/// `1` for the final chunk and `0` otherwise.
pub(crate) fn chunk_nonce(index: u64, is_final: bool) -> [u8; 12] {
    let mut nonce = [0u8; 12];
    let (counter, flag) = nonce.split_at_mut(8);
    counter.copy_from_slice(&index.to_le_bytes());
    if let Some(last) = flag.last_mut() {
        *last = u8::from(is_final);
    }
    nonce
}

/// The shape of a sealed blob: its plaintext length and chunk count. The
/// ciphertext length fixes both, so a proven blob size names the final chunk
/// without reading the tail.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Layout {
    /// Plaintext bytes in the blob.
    pub plaintext_len: u64,
    /// Chunks in the blob: `max(1, ceil(plaintext_len / 65536))`.
    pub chunks: u64,
}

impl Layout {
    /// The layout of a blob sealed from `plaintext_len` bytes.
    #[must_use]
    pub fn from_plaintext_len(plaintext_len: u64) -> Self {
        Self {
            plaintext_len,
            chunks: plaintext_len.div_ceil(CHUNK_PLAINTEXT_U64).max(1),
        }
    }

    /// The layout of a sealed blob of `ciphertext_len` bytes (header included).
    ///
    /// # Errors
    ///
    /// Returns [`SealError::BadLength`] when no plaintext length yields that size.
    pub fn from_ciphertext_len(ciphertext_len: u64) -> Result<Self, SealError> {
        let body = ciphertext_len
            .checked_sub(HEADER_LEN_U64)
            .ok_or(SealError::BadLength)?;
        let chunks = body.div_ceil(CHUNK_CIPHERTEXT_U64);
        // Every chunk but the last is full, so the last holds the remainder.
        let full = chunks.checked_sub(1).ok_or(SealError::BadLength)?;
        let last = body
            .checked_sub(
                full.checked_mul(CHUNK_CIPHERTEXT_U64)
                    .ok_or(SealError::BadLength)?,
            )
            .ok_or(SealError::BadLength)?;
        // A final chunk holds 1..=65536 plaintext bytes; only an empty blob has an empty one.
        let empty_blob = chunks == 1 && last == TAG_LEN_U64;
        if last <= TAG_LEN_U64 && !empty_blob {
            return Err(SealError::BadLength);
        }
        let plaintext_len = body
            .checked_sub(
                chunks
                    .checked_mul(TAG_LEN_U64)
                    .ok_or(SealError::BadLength)?,
            )
            .ok_or(SealError::BadLength)?;
        Ok(Self {
            plaintext_len,
            chunks,
        })
    }

    /// The blob length: `26 + plaintext_len + 16 * chunks`. Saturates at
    /// `u64::MAX` for a plaintext no blob store holds.
    #[must_use]
    pub const fn ciphertext_len(&self) -> u64 {
        self.chunks
            .saturating_mul(TAG_LEN_U64)
            .saturating_add(self.plaintext_len)
            .saturating_add(HEADER_LEN_U64)
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // tests
mod tests;
