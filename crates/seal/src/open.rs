//! Opening: a sealed blob, or one chunk of it, back to plaintext.

use chacha20poly1305::aead::{Aead, KeyInit, Payload};
use chacha20poly1305::{ChaCha20Poly1305, Key, Nonce};

use crate::error::SealError;
use crate::format::{CHUNK_PLAINTEXT, HEADER_LEN, Header, Layout, TAG_LEN, chunk_nonce};
use crate::key::EpochKey;

/// Opens the chunks of one sealed blob. It derives every chunk's size, epoch
/// and final flag from the header and the blob's ciphertext length, so a caller
/// can fetch and open chunk by chunk and never trusts an unchecked length.
#[derive(Debug, Clone)]
pub struct Opener {
    header: Header,
    header_bytes: [u8; HEADER_LEN],
    layout: Layout,
}

impl Opener {
    /// An opener for a blob of `ciphertext_len` bytes (header included) under `header`.
    ///
    /// # Errors
    ///
    /// Returns [`SealError::BadLength`] when no plaintext length yields `ciphertext_len`.
    pub fn new(header: &Header, ciphertext_len: u64) -> Result<Self, SealError> {
        Ok(Self {
            header: *header,
            header_bytes: header.encode(),
            layout: Layout::from_ciphertext_len(ciphertext_len)?,
        })
    }

    /// The blob's plaintext length and chunk count.
    #[must_use]
    pub const fn layout(&self) -> Layout {
        self.layout
    }

    /// The ciphertext length of chunk `index` (plaintext plus tag), or `0` for
    /// an index past the last chunk.
    #[must_use]
    pub fn chunk_ciphertext_len(&self, index: u64) -> usize {
        let Some(last) = self.layout.chunks.checked_sub(1) else {
            return 0;
        };
        if index > last {
            return 0;
        }
        if index < last {
            return CHUNK_PLAINTEXT + TAG_LEN;
        }
        let full = last.saturating_mul(CHUNK_PLAINTEXT as u64);
        let plaintext = self.layout.plaintext_len.saturating_sub(full);
        usize::try_from(plaintext).map_or(0, |len| len + TAG_LEN)
    }

    /// Opens chunk `index` from its ciphertext. The final flag is
    /// `index == layout.chunks - 1`.
    ///
    /// # Errors
    ///
    /// - [`SealError::BadLength`] when `index` is past the last chunk or `chunk`
    ///   is not exactly [`chunk_ciphertext_len`](Self::chunk_ciphertext_len) bytes.
    /// - [`SealError::Authentication`] when `key` is not the key of the chunk's
    ///   epoch or the tag fails.
    pub fn open_chunk(
        &self,
        index: u64,
        key: &EpochKey,
        chunk: &[u8],
    ) -> Result<Vec<u8>, SealError> {
        if index >= self.layout.chunks || chunk.len() != self.chunk_ciphertext_len(index) {
            return Err(SealError::BadLength);
        }
        let epoch = self.header.epoch_of(index);
        let failure = SealError::Authentication {
            chunk: index,
            epoch,
        };
        if key.epoch() != epoch {
            return Err(failure);
        }
        let is_final = index + 1 == self.layout.chunks;
        let cipher = ChaCha20Poly1305::new(&Key::from(*key.as_bytes()));
        let nonce = Nonce::from(chunk_nonce(index, is_final));
        cipher
            .decrypt(
                &nonce,
                Payload {
                    msg: chunk,
                    aad: &self.header_bytes,
                },
            )
            .map_err(|_| failure)
    }
}

/// Opens a whole sealed blob with the epoch keys in `keys`.
///
/// # Errors
///
/// - [`SealError::BadHeader`] or [`SealError::BadLength`] when the header or the
///   blob size is malformed.
/// - [`SealError::MissingEpochKey`] when a chunk's epoch has no key in `keys`.
/// - [`SealError::Authentication`] when any chunk fails to open, which includes
///   a blob cut short or extended.
pub fn open(keys: &[EpochKey], sealed: &[u8]) -> Result<Vec<u8>, SealError> {
    let header = Header::decode(sealed)?;
    let len = u64::try_from(sealed.len()).map_err(|_| SealError::BadLength)?;
    let opener = Opener::new(&header, len)?;
    let layout = opener.layout();
    let mut out = Vec::with_capacity(usize::try_from(layout.plaintext_len).unwrap_or(0));
    let mut offset = HEADER_LEN;
    for index in 0..layout.chunks {
        let epoch = header.epoch_of(index);
        let key = keys
            .iter()
            .find(|key| key.epoch() == epoch)
            .ok_or(SealError::MissingEpochKey { epoch })?;
        let end = offset + opener.chunk_ciphertext_len(index);
        let chunk = sealed.get(offset..end).ok_or(SealError::Truncated)?;
        out.extend_from_slice(&opener.open_chunk(index, key, chunk)?);
        offset = end;
    }
    Ok(out)
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // tests
mod tests;
