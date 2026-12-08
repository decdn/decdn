//! Opening: a sealed blob, a stream of one, or one chunk of it, back to
//! plaintext.

use std::fmt;
use std::io::{self, Read};

use chacha20poly1305::aead::{Aead, KeyInit, Payload};
use chacha20poly1305::{ChaCha20Poly1305, Key, Nonce};

use crate::error::SealError;
use crate::format::{CHUNK_PLAINTEXT, HEADER_LEN, Header, Layout, TAG_LEN, chunk_nonce};
use crate::key::{EpochKey, KeySet};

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

/// Opens a whole sealed blob held in memory with the keys in `keys`. For a
/// blob too large to hold, [`OpenReader`] opens it as a stream.
///
/// # Errors
///
/// - [`SealError::BadHeader`] or [`SealError::BadLength`] when the header or the
///   blob size is malformed.
/// - [`SealError::MissingEpochKey`] when a chunk's epoch has no key in `keys`.
/// - [`SealError::Authentication`] when any chunk fails to open, which includes
///   a blob cut short or extended.
pub fn open(keys: &KeySet, sealed: &[u8]) -> Result<Vec<u8>, SealError> {
    let header = Header::decode(sealed)?;
    let len = u64::try_from(sealed.len()).map_err(|_| SealError::BadLength)?;
    let opener = Opener::new(&header, len)?;
    let layout = opener.layout();
    let mut out = Vec::with_capacity(usize::try_from(layout.plaintext_len).unwrap_or(0));
    let mut offset = HEADER_LEN;
    let mut key: Option<EpochKey> = None;
    for index in 0..layout.chunks {
        let epoch = header.epoch_of(index);
        let key = match key.take() {
            Some(held) if held.epoch() == epoch => key.insert(held),
            _ => key.insert(keys.epoch_key(&header.content_id, epoch)?),
        };
        let end = offset + opener.chunk_ciphertext_len(index);
        let chunk = sealed.get(offset..end).ok_or(SealError::Truncated)?;
        out.extend_from_slice(&opener.open_chunk(index, key, chunk)?);
        offset = end;
    }
    Ok(out)
}

/// A [`Read`] of a sealed blob's plaintext over a reader of its ciphertext.
///
/// `ciphertext_len` is the blob's length, header included, such as a file's
/// length or a size proven by its hash. It fixes every chunk length and which
/// chunk is final, so a source cut short fails rather than ending cleanly. The
/// reader takes the header on the first read, then reads one ciphertext chunk
/// at a time, opens it under its epoch's key and hands its plaintext out
/// before it reads the next chunk. No byte that failed authentication reaches
/// the caller. It reads exactly `ciphertext_len` bytes from `source`.
///
/// A malformed header or length, a missing key, or a chunk that fails
/// authentication is an [`io::Error`] of kind [`io::ErrorKind::InvalidData`]
/// that wraps the [`SealError`]. A source that ends early is
/// [`io::ErrorKind::UnexpectedEof`]. After an error every read fails.
pub struct OpenReader<R> {
    source: R,
    keys: KeySet,
    ciphertext_len: u64,
    opener: Option<Opener>,
    key: Option<EpochKey>,
    next_chunk: u64,
    chunk: Vec<u8>,
    plaintext: Vec<u8>,
    drained: usize,
    failed: Option<io::ErrorKind>,
}

impl<R: Read> OpenReader<R> {
    /// A reader of the plaintext of the sealed blob `source` yields, opened
    /// with `keys`. `ciphertext_len` is the blob's length, header included.
    pub const fn new(source: R, ciphertext_len: u64, keys: KeySet) -> Self {
        Self {
            source,
            keys,
            ciphertext_len,
            opener: None,
            key: None,
            next_chunk: 0,
            chunk: Vec::new(),
            plaintext: Vec::new(),
            drained: 0,
            failed: None,
        }
    }

    /// The blob's plaintext length, once the first read has taken the header.
    #[must_use]
    pub fn plaintext_len(&self) -> Option<u64> {
        self.opener
            .as_ref()
            .map(|opener| opener.layout().plaintext_len)
    }

    /// Reads and checks the header, then builds the opener.
    fn read_header(&mut self) -> io::Result<()> {
        let mut bytes = [0u8; HEADER_LEN];
        self.source.read_exact(&mut bytes)?;
        let header = Header::decode(&bytes).map_err(invalid_data)?;
        self.opener = Some(Opener::new(&header, self.ciphertext_len).map_err(invalid_data)?);
        Ok(())
    }

    /// Reads and opens the next chunk into the plaintext buffer, or returns
    /// `false` when every chunk is delivered.
    fn next_plaintext(&mut self) -> io::Result<bool> {
        if self.opener.is_none() {
            self.read_header()?;
        }
        let Some(opener) = &self.opener else {
            return Ok(false);
        };
        let index = self.next_chunk;
        if index >= opener.layout().chunks {
            return Ok(false);
        }
        let epoch = opener.header.epoch_of(index);
        if self.key.as_ref().is_none_or(|key| key.epoch() != epoch) {
            let key = self
                .keys
                .epoch_key(&opener.header.content_id, epoch)
                .map_err(invalid_data)?;
            self.key = Some(key);
        }
        self.chunk.resize(opener.chunk_ciphertext_len(index), 0);
        self.source.read_exact(&mut self.chunk)?;
        let Some(key) = &self.key else {
            return Ok(false);
        };
        self.plaintext = opener
            .open_chunk(index, key, &self.chunk)
            .map_err(invalid_data)?;
        self.drained = 0;
        self.next_chunk = index.saturating_add(1);
        Ok(true)
    }

    /// [`Read::read`] before the failure latch.
    fn read_plaintext(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        loop {
            let pending = self.plaintext.get(self.drained..).unwrap_or_default();
            if !pending.is_empty() {
                let n = pending.len().min(buf.len());
                if let (Some(to), Some(from)) = (buf.get_mut(..n), pending.get(..n)) {
                    to.copy_from_slice(from);
                }
                self.drained = self.drained.saturating_add(n);
                return Ok(n);
            }
            if !self.next_plaintext()? {
                return Ok(0);
            }
        }
    }
}

impl<R: Read> Read for OpenReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if let Some(kind) = self.failed {
            return Err(io::Error::new(
                kind,
                "an earlier read of the sealed blob failed",
            ));
        }
        self.read_plaintext(buf).inspect_err(|err| {
            self.failed = Some(err.kind());
        })
    }
}

impl<R> fmt::Debug for OpenReader<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OpenReader")
            .field("ciphertext_len", &self.ciphertext_len)
            .field("next_chunk", &self.next_chunk)
            .field("keys", &self.keys)
            .finish_non_exhaustive()
    }
}

/// `err` as an [`io::Error`] of kind [`io::ErrorKind::InvalidData`].
fn invalid_data(err: SealError) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, err)
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // tests
mod tests;
