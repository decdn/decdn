//! Sealing: plaintext in, a sealed blob out.

use std::io::{self, Write};

use chacha20poly1305::aead::{Aead, KeyInit, Payload};
use chacha20poly1305::{ChaCha20Poly1305, Key, Nonce};

use crate::error::SealError;
use crate::format::{CHUNK_PLAINTEXT, Header, Layout, chunk_nonce};
use crate::key::{ContentId, EpochKey, MasterKey};

/// Seals `plaintext` into a blob with a fresh content id. `epoch_chunks` is the
/// number of chunks per epoch; `0` puts the whole blob in epoch 0.
///
/// # Errors
///
/// Returns [`SealError::Io`] when the operating system's random source fails.
pub fn seal(master: &MasterKey, epoch_chunks: u32, plaintext: &[u8]) -> Result<Vec<u8>, SealError> {
    let capacity = u64::try_from(plaintext.len())
        .ok()
        .map(|len| Layout::from_plaintext_len(len).ciphertext_len())
        .and_then(|len| usize::try_from(len).ok())
        .unwrap_or(0);
    let mut writer = SealWriter::new(Vec::with_capacity(capacity), master, epoch_chunks)?;
    writer.write_all(plaintext)?;
    writer.finish()
}

/// A streaming sealer. It writes the header on creation, encrypts each full
/// chunk as plaintext arrives and holds the last chunk back until
/// [`finish`](Self::finish) or until more input arrives, so the final-chunk
/// flag is right for a plaintext that is an exact multiple of the chunk size.
/// It buffers at most one chunk of plaintext.
///
/// A writer that returns an error holds an unknown part of the blob in
/// `inner`. Discard the writer and its output after any error, and start a
/// new blob with a new writer.
pub struct SealWriter<W: Write> {
    inner: W,
    master: MasterKey,
    header: Header,
    header_bytes: [u8; crate::format::HEADER_LEN],
    key: EpochKey,
    pending: Vec<u8>,
    chunk: u64,
}

impl<W: Write> SealWriter<W> {
    /// Starts a sealed blob on `inner` with a fresh content id and writes the
    /// header. `epoch_chunks` is the number of chunks per epoch; `0` puts the
    /// whole blob in epoch 0.
    ///
    /// # Errors
    ///
    /// Returns [`SealError::Io`] when the random source or `inner` fails.
    pub fn new(mut inner: W, master: &MasterKey, epoch_chunks: u32) -> Result<Self, SealError> {
        let header = Header {
            epoch_chunks,
            content_id: ContentId::generate()?,
        };
        let header_bytes = header.encode();
        inner.write_all(&header_bytes)?;
        Ok(Self {
            inner,
            master: master.clone(),
            key: master.epoch_key(&header.content_id, header.epoch_of(0)),
            header,
            header_bytes,
            pending: Vec::with_capacity(CHUNK_PLAINTEXT),
            chunk: 0,
        })
    }

    /// The content id written in the header.
    #[must_use]
    pub const fn content_id(&self) -> ContentId {
        self.header.content_id
    }

    /// Encrypts the held plaintext as the next chunk and writes it.
    fn emit(&mut self, is_final: bool) -> Result<(), SealError> {
        let epoch = self.header.epoch_of(self.chunk);
        if self.key.epoch() != epoch {
            self.key = self.master.epoch_key(&self.header.content_id, epoch);
        }
        let cipher = ChaCha20Poly1305::new(&Key::from(*self.key.as_bytes()));
        let nonce = Nonce::from(chunk_nonce(self.chunk, is_final));
        let sealed = cipher
            .encrypt(
                &nonce,
                Payload {
                    msg: &self.pending,
                    aad: &self.header_bytes,
                },
            )
            .map_err(|_| io::Error::other("chunk encryption failed"))?;
        self.inner.write_all(&sealed)?;
        self.pending.clear();
        self.chunk += 1;
        Ok(())
    }

    /// Encrypts the held last chunk as the final chunk and returns the inner
    /// writer. An empty plaintext yields one empty final chunk.
    ///
    /// # Errors
    ///
    /// Returns [`SealError::Io`] when writing fails.
    pub fn finish(mut self) -> Result<W, SealError> {
        self.emit(true)?;
        self.inner.flush()?;
        Ok(self.inner)
    }
}

impl<W: Write> std::fmt::Debug for SealWriter<W> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SealWriter")
            .field("content_id", &self.header.content_id)
            .field("chunk", &self.chunk)
            .finish_non_exhaustive()
    }
}

impl<W: Write> Write for SealWriter<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let mut rest = buf;
        while !rest.is_empty() {
            // A full held chunk is not the last once more input arrives.
            if self.pending.len() == CHUNK_PLAINTEXT {
                self.emit(false).map_err(into_io)?;
            }
            let (head, tail) = rest.split_at(rest.len().min(CHUNK_PLAINTEXT - self.pending.len()));
            self.pending.extend_from_slice(head);
            rest = tail;
        }
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

fn into_io(error: SealError) -> io::Error {
    match error {
        SealError::Io(error) => error,
        other => io::Error::other(other),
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
