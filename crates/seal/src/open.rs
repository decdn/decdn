//! Opening: a sealed blob, a stream of one, or one chunk of it, back to
//! plaintext.

use std::fmt;
use std::io::{self, Read};

use chacha20poly1305::aead::{Aead, KeyInit, Payload};
use chacha20poly1305::{ChaCha20Poly1305, Nonce};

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
    ///   object and epoch, or the tag fails.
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
        if key.epoch() != epoch || key.content_id() != self.header.content_id {
            return Err(failure);
        }
        let is_final = index + 1 == self.layout.chunks;
        let cipher = ChaCha20Poly1305::new(key.as_bytes().into());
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

/// Opens a sealed blob's chunks in order, with no I/O of its own: the caller
/// reads each chunk's ciphertext and supplies each epoch's key. [`OpenReader`]
/// drives one over a blocking reader.
///
/// Feed it until [`next_len`](Self::next_len) is `None`:
///
/// 1. read the [`HEADER_LEN`] header bytes and build it with [`new`](Self::new);
/// 2. when [`wanted_epoch`](Self::wanted_epoch) names an epoch, give its key to
///    [`set_key`](Self::set_key);
/// 3. read `next_len` bytes and pass them to [`open_next`](Self::open_next).
#[derive(Debug, Clone)]
pub struct ChunkCursor {
    opener: Opener,
    key: Option<EpochKey>,
    next: u64,
}

impl ChunkCursor {
    /// A cursor at the first chunk of a blob of `ciphertext_len` bytes (header
    /// included) that starts with the bytes `header`.
    ///
    /// # Errors
    ///
    /// Returns [`SealError::BadHeader`] or [`SealError::BadLength`] when the
    /// header or the length is malformed.
    pub fn new(header: &[u8], ciphertext_len: u64) -> Result<Self, SealError> {
        Ok(Self {
            opener: Opener::new(&Header::decode(header)?, ciphertext_len)?,
            key: None,
            next: 0,
        })
    }

    /// The blob's header.
    #[must_use]
    pub const fn header(&self) -> Header {
        self.opener.header
    }

    /// The blob's plaintext length and chunk count.
    #[must_use]
    pub const fn layout(&self) -> Layout {
        self.opener.layout
    }

    /// The ciphertext length of the next chunk, or `None` when every chunk is
    /// open.
    #[must_use]
    pub fn next_len(&self) -> Option<usize> {
        (self.next < self.opener.layout.chunks).then(|| self.opener.chunk_ciphertext_len(self.next))
    }

    /// The epoch of the next chunk, when the cursor does not hold its key.
    #[must_use]
    pub fn wanted_epoch(&self) -> Option<u64> {
        self.next_len()?;
        let epoch = self.opener.header.epoch_of(self.next);
        self.key
            .as_ref()
            .is_none_or(|key| key.epoch() != epoch)
            .then_some(epoch)
    }

    /// Gives the cursor the key of the next chunk's epoch.
    pub fn set_key(&mut self, key: EpochKey) {
        self.key = Some(key);
    }

    /// Opens the next chunk from its ciphertext and moves past it.
    ///
    /// # Errors
    ///
    /// - [`SealError::MissingEpochKey`] when the cursor holds no key.
    /// - As [`Opener::open_chunk`] otherwise. The cursor does not move.
    pub fn open_next(&mut self, chunk: &[u8]) -> Result<Vec<u8>, SealError> {
        let Some(key) = &self.key else {
            return Err(SealError::MissingEpochKey {
                content_id: self.opener.header.content_id,
                epoch: self.opener.header.epoch_of(self.next),
            });
        };
        let plaintext = self.opener.open_chunk(self.next, key, chunk)?;
        self.next += 1;
        Ok(plaintext)
    }

    /// Takes the key of the next chunk's epoch from `keys`, unless the cursor
    /// holds it.
    fn key_from(&mut self, keys: &KeySet) -> Result<(), SealError> {
        if let Some(epoch) = self.wanted_epoch() {
            self.key = Some(keys.epoch_key(&self.opener.header.content_id, epoch)?);
        }
        Ok(())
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
/// - [`SealError::Authentication`] when any chunk fails to open.
///
/// A blob cut short or extended is [`SealError::BadLength`] or
/// [`SealError::Authentication`].
pub fn open(keys: &KeySet, sealed: &[u8]) -> Result<Vec<u8>, SealError> {
    let len = u64::try_from(sealed.len()).map_err(|_| SealError::BadLength)?;
    let mut cursor = ChunkCursor::new(sealed, len)?;
    let mut out = Vec::with_capacity(usize::try_from(cursor.layout().plaintext_len).unwrap_or(0));
    let mut rest = sealed.get(HEADER_LEN..).ok_or(SealError::BadHeader)?;
    while let Some(len) = cursor.next_len() {
        cursor.key_from(keys)?;
        let (chunk, tail) = rest.split_at_checked(len).ok_or(SealError::BadLength)?;
        out.extend_from_slice(&cursor.open_next(chunk)?);
        rest = tail;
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
    cursor: Option<ChunkCursor>,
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
            cursor: None,
            chunk: Vec::new(),
            plaintext: Vec::new(),
            drained: 0,
            failed: None,
        }
    }

    /// The blob's plaintext length, once the first read has taken the header.
    #[must_use]
    pub fn plaintext_len(&self) -> Option<u64> {
        self.cursor
            .as_ref()
            .map(|cursor| cursor.layout().plaintext_len)
    }

    /// Reads and opens the next chunk into the plaintext buffer, or returns
    /// `false` when every chunk is delivered.
    fn next_plaintext(&mut self) -> io::Result<bool> {
        let cursor = match &mut self.cursor {
            Some(cursor) => cursor,
            none => {
                // A length no sealed blob has fails before the source is read.
                Layout::from_ciphertext_len(self.ciphertext_len)?;
                let mut header = [0u8; HEADER_LEN];
                self.source.read_exact(&mut header)?;
                none.insert(ChunkCursor::new(&header, self.ciphertext_len)?)
            }
        };
        let Some(len) = cursor.next_len() else {
            return Ok(false);
        };
        cursor.key_from(&self.keys)?;
        self.chunk.resize(len, 0);
        self.source.read_exact(&mut self.chunk)?;
        self.plaintext = cursor.open_next(&self.chunk)?;
        self.drained = 0;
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
            .field("keys", &self.keys)
            .finish_non_exhaustive()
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
