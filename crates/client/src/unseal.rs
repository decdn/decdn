//! Opening a sealed blob as it streams.
//!
//! A sealed blob (`decdn-seal`) is a header and a run of ChaCha20-Poly1305
//! chunks. [`UnsealReader`] wraps a reader of the blob's verified ciphertext,
//! such as a [`VerifiedReader`](crate::VerifiedReader), and yields plaintext.
//! It holds one ciphertext chunk at a time and releases that chunk's plaintext
//! only after its tag verifies, so no unauthenticated byte reaches the
//! consumer. The blob's proven size fixes every chunk length and the final
//! chunk, so a source cut short fails and never ends cleanly.
//!
//! [`EpochKeys`] supplies the key of each epoch the first time the reader
//! reaches it. [`KeySet`] is the in-memory source: held epoch keys, a master
//! key, or both. `decdn-seal`'s `OpenReader` is the blocking counterpart of
//! [`UnsealReader`].

use std::fmt;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

use decdn_seal::{ChunkCursor, HEADER_LEN, Layout};
use tokio::io::{AsyncRead, ReadBuf};

/// The `decdn-seal` key and header types this module's API takes and returns:
/// a [`KeySet`] holds [`EpochKey`]s and a [`MasterKey`], an [`EpochKeys`]
/// source answers for a [`Header`] (whose [`ContentId`] names the object), and
/// a failed open is a [`SealError`].
pub use decdn_seal::{ContentId, EpochKey, Header, KeySet, MasterKey, SealError};

/// The in-flight answer of an [`EpochKeys`] source.
type EpochKeyFuture = Pin<Box<dyn Future<Output = Result<EpochKey, SealError>> + Send + 'static>>;

/// A source of epoch keys for sealed blobs.
pub trait EpochKeys: Send {
    /// The key of `epoch` of the blob under `header`.
    ///
    /// The future owns everything it needs, so the reader holds it while it
    /// waits. It resolves to [`SealError::MissingEpochKey`] when the source has
    /// no key for that epoch, and to [`SealError::Io`] when asking for it fails.
    fn key(
        &self,
        header: Header,
        epoch: u64,
    ) -> Pin<Box<dyn Future<Output = Result<EpochKey, SealError>> + Send + 'static>>;
}

impl EpochKeys for KeySet {
    fn key(&self, header: Header, epoch: u64) -> EpochKeyFuture {
        Box::pin(std::future::ready(
            self.epoch_key(&header.content_id, epoch),
        ))
    }
}

/// Where the reader is in the blob.
enum State {
    /// Filling the header buffer.
    ReadingHeader,
    /// Waiting for the key of the next chunk's epoch.
    AwaitingKey(EpochKeyFuture),
    /// Filling the buffer of the next chunk.
    ReadingChunk,
    /// Handing out the plaintext of the last opened chunk.
    Draining,
    /// Every chunk is delivered.
    Done,
    /// A read failed; every later read fails with this kind.
    Failed(io::ErrorKind),
}

/// An [`AsyncRead`] of a sealed blob's plaintext over a reader of its
/// ciphertext.
///
/// The first read checks `ciphertext_len` is a sealed size, then takes the
/// header and checks `ciphertext_len` against it. The reader then fills one
/// ciphertext chunk, opens it under its epoch's key and hands its plaintext
/// out before it reads the next chunk, so it reads at most one chunk ahead of
/// its consumer. It reads exactly `ciphertext_len` bytes and never polls the
/// source past them. It asks `keys` for an epoch's key once, at the first
/// chunk of that epoch.
///
/// A malformed header or size, a missing key, or a chunk that fails
/// authentication is an [`io::Error`] of kind [`io::ErrorKind::InvalidData`]
/// that wraps the [`SealError`]. A source that ends before the last chunk is
/// [`io::ErrorKind::UnexpectedEof`]. A key source's [`SealError::Io`] is its
/// own [`io::Error`]. After an error every read fails.
pub struct UnsealReader<R, K> {
    source: R,
    keys: K,
    ciphertext_len: u64,
    state: State,
    /// The header, then one ciphertext chunk.
    ciphertext: Vec<u8>,
    filled: usize,
    plaintext: Vec<u8>,
    drained: usize,
    /// Set once the header is read.
    cursor: Option<ChunkCursor>,
}

impl<R, K> UnsealReader<R, K>
where
    R: AsyncRead + Unpin,
    K: EpochKeys,
{
    /// A reader of the plaintext of the sealed blob `ciphertext` yields.
    /// `ciphertext_len` is the blob's proven size, header included.
    pub fn new(ciphertext: R, ciphertext_len: u64, keys: K) -> Self {
        Self {
            source: ciphertext,
            keys,
            ciphertext_len,
            state: State::ReadingHeader,
            ciphertext: vec![0; HEADER_LEN],
            filled: 0,
            plaintext: Vec::new(),
            drained: 0,
            cursor: None,
        }
    }
}

impl<R, K> UnsealReader<R, K> {
    /// The blob's plaintext length, once the header is read.
    pub fn plaintext_len(&self) -> Option<u64> {
        self.cursor
            .as_ref()
            .map(|cursor| cursor.layout().plaintext_len)
    }
}

impl<R, K> UnsealReader<R, K>
where
    R: AsyncRead + Unpin,
    K: EpochKeys,
{
    /// Fills `self.ciphertext` from the source. `Ready(Ok)` once it is full.
    fn poll_fill(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        while self.filled < self.ciphertext.len() {
            let Some(rest) = self.ciphertext.get_mut(self.filled..) else {
                return Poll::Ready(Err(io::ErrorKind::InvalidData.into()));
            };
            let mut buf = ReadBuf::new(rest);
            match Pin::new(&mut self.source).poll_read(cx, &mut buf) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(err)) => return Poll::Ready(Err(err)),
                Poll::Ready(Ok(())) => {
                    let read = buf.filled().len();
                    if read == 0 {
                        return Poll::Ready(Err(io::Error::new(
                            io::ErrorKind::UnexpectedEof,
                            "sealed blob ends before its last chunk",
                        )));
                    }
                    self.filled += read;
                }
            }
        }
        Poll::Ready(Ok(()))
    }

    /// The state that follows a drained chunk: done, the next chunk, or the
    /// key of the next chunk's epoch.
    fn next_state(&mut self) -> io::Result<State> {
        let cursor = self.cursor.as_ref().ok_or(SealError::BadHeader)?;
        let Some(len) = cursor.next_len() else {
            return Ok(State::Done);
        };
        self.ciphertext.resize(len, 0);
        self.filled = 0;
        Ok(match cursor.wanted_epoch() {
            Some(epoch) => State::AwaitingKey(self.keys.key(cursor.header(), epoch)),
            None => State::ReadingChunk,
        })
    }

    /// Advances until plaintext is ready to hand out, the blob ends, the
    /// source pends, or a step fails.
    fn poll_advance(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        loop {
            match &mut self.state {
                State::Draining if self.drained < self.plaintext.len() => {
                    return Poll::Ready(Ok(()));
                }
                State::Done => return Poll::Ready(Ok(())),
                State::Failed(kind) => {
                    return Poll::Ready(Err(io::Error::new(*kind, "unsealing already failed")));
                }
                State::Draining => {
                    self.state = self.next_state()?;
                }
                State::ReadingHeader => {
                    // A size no sealed blob has fails before the source is read.
                    Layout::from_ciphertext_len(self.ciphertext_len).map_err(io::Error::from)?;
                    std::task::ready!(self.poll_fill(cx))?;
                    let cursor = ChunkCursor::new(&self.ciphertext, self.ciphertext_len)
                        .map_err(io::Error::from)?;
                    self.cursor = Some(cursor);
                    self.state = self.next_state()?;
                }
                State::AwaitingKey(pending) => {
                    let key =
                        std::task::ready!(pending.as_mut().poll(cx)).map_err(io::Error::from)?;
                    if let Some(cursor) = &mut self.cursor {
                        cursor.set_key(key);
                    }
                    self.state = State::ReadingChunk;
                }
                State::ReadingChunk => {
                    std::task::ready!(self.poll_fill(cx))?;
                    self.plaintext = self
                        .cursor
                        .as_mut()
                        .ok_or(SealError::BadHeader)
                        .and_then(|cursor| cursor.open_next(&self.ciphertext))
                        .map_err(io::Error::from)?;
                    self.drained = 0;
                    self.state = State::Draining;
                }
            }
        }
    }
}

impl<R, K> AsyncRead for UnsealReader<R, K>
where
    R: AsyncRead + Unpin,
    K: EpochKeys,
{
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        if let Err(err) = std::task::ready!(this.poll_advance(cx)) {
            if !matches!(this.state, State::Failed(_)) {
                this.state = State::Failed(err.kind());
            }
            return Poll::Ready(Err(err));
        }
        let ready = this.plaintext.get(this.drained..).unwrap_or_default();
        let take = ready.len().min(buf.remaining());
        if let Some(out) = ready.get(..take) {
            buf.put_slice(out);
        }
        this.drained += take;
        Poll::Ready(Ok(()))
    }
}

// Nothing in the reader is pinned in place: the source is `Unpin` and the key
// future is boxed.
impl<R: Unpin, K> Unpin for UnsealReader<R, K> {}

impl<R, K> fmt::Debug for UnsealReader<R, K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UnsealReader")
            .field("ciphertext_len", &self.ciphertext_len)
            .field("plaintext_len", &self.plaintext_len())
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic
)]
mod tests;
