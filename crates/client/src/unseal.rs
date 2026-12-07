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
//! key, or both.

use std::fmt;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

use decdn_seal::{HEADER_LEN, Layout, Opener};
use tokio::io::{AsyncRead, ReadBuf};

/// The `decdn-seal` key and header types this module's API takes and returns:
/// a [`KeySet`] holds [`EpochKey`]s and a [`MasterKey`], an [`EpochKeys`]
/// source answers for a [`Header`] (whose [`ContentId`] names the object), and
/// a failed open is a [`SealError`].
pub use decdn_seal::{ContentId, EpochKey, Header, MasterKey, SealError};

/// The in-flight answer of an [`EpochKeys`] source.
type EpochKeyFuture = Pin<Box<dyn Future<Output = Result<EpochKey, SealError>> + Send + 'static>>;

/// A source of epoch keys for sealed blobs.
pub trait EpochKeys: Send {
    /// The key of `epoch` of the blob under `header`.
    ///
    /// The future owns everything it needs, so the reader holds it while it
    /// waits. It resolves to [`SealError::MissingEpochKey`] when the source has
    /// no key for that epoch.
    fn key(
        &self,
        header: Header,
        epoch: u64,
    ) -> Pin<Box<dyn Future<Output = Result<EpochKey, SealError>> + Send + 'static>>;
}

/// Epoch keys held in memory. A held key for the epoch wins; otherwise the
/// master key derives it; otherwise the epoch has no key.
#[derive(Clone, Default)]
pub struct KeySet {
    epoch_keys: Vec<EpochKey>,
    master: Option<MasterKey>,
}

impl KeySet {
    /// An empty set, which holds no key for any epoch.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds `key`, which opens its own epoch.
    #[must_use]
    pub fn with_epoch_key(mut self, key: EpochKey) -> Self {
        self.epoch_keys.push(key);
        self
    }

    /// Sets the master key, which derives the key of every epoch.
    #[must_use]
    pub fn with_master(mut self, master: MasterKey) -> Self {
        self.master = Some(master);
        self
    }

    fn resolve(&self, header: &Header, epoch: u64) -> Result<EpochKey, SealError> {
        if let Some(key) = self.epoch_keys.iter().find(|key| key.epoch() == epoch) {
            return Ok(key.clone());
        }
        self.master
            .as_ref()
            .map(|master| master.epoch_key(&header.content_id, epoch))
            .ok_or(SealError::MissingEpochKey { epoch })
    }
}

impl EpochKeys for KeySet {
    fn key(&self, header: Header, epoch: u64) -> EpochKeyFuture {
        Box::pin(std::future::ready(self.resolve(&header, epoch)))
    }
}

impl fmt::Debug for KeySet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KeySet")
            .field("epoch_keys", &self.epoch_keys)
            .field("master", &self.master.is_some())
            .finish()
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
/// [`io::ErrorKind::UnexpectedEof`]. After an error every read fails.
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
    header: Option<Header>,
    opener: Option<Opener>,
    key: Option<EpochKey>,
    next_chunk: u64,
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
            header: None,
            opener: None,
            key: None,
            next_chunk: 0,
        }
    }
}

impl<R, K> UnsealReader<R, K> {
    /// The blob's plaintext length, once the header is read.
    pub fn plaintext_len(&self) -> Option<u64> {
        self.opener
            .as_ref()
            .map(|opener| opener.layout().plaintext_len)
    }
}

/// An [`io::ErrorKind::InvalidData`] error wrapping `err`.
fn invalid(err: SealError) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, err)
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
        let (Some(header), Some(opener)) = (self.header, self.opener.as_ref()) else {
            return Err(invalid(SealError::BadHeader));
        };
        if self.next_chunk >= opener.layout().chunks {
            return Ok(State::Done);
        }
        self.ciphertext.clear();
        self.ciphertext
            .resize(opener.chunk_ciphertext_len(self.next_chunk), 0);
        self.filled = 0;
        let epoch = header.epoch_of(self.next_chunk);
        if self.key.as_ref().is_some_and(|key| key.epoch() == epoch) {
            return Ok(State::ReadingChunk);
        }
        self.key = None;
        Ok(State::AwaitingKey(self.keys.key(header, epoch)))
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
                    Layout::from_ciphertext_len(self.ciphertext_len).map_err(invalid)?;
                    std::task::ready!(self.poll_fill(cx))?;
                    let header = Header::decode(&self.ciphertext).map_err(invalid)?;
                    let opener = Opener::new(&header, self.ciphertext_len).map_err(invalid)?;
                    self.header = Some(header);
                    self.opener = Some(opener);
                    self.state = self.next_state()?;
                }
                State::AwaitingKey(pending) => {
                    let key = std::task::ready!(pending.as_mut().poll(cx)).map_err(invalid)?;
                    self.key = Some(key);
                    self.state = State::ReadingChunk;
                }
                State::ReadingChunk => {
                    std::task::ready!(self.poll_fill(cx))?;
                    let (Some(opener), Some(key)) = (self.opener.as_ref(), self.key.as_ref())
                    else {
                        return Poll::Ready(Err(invalid(SealError::BadHeader)));
                    };
                    self.plaintext = opener
                        .open_chunk(self.next_chunk, key, &self.ciphertext)
                        .map_err(invalid)?;
                    self.drained = 0;
                    self.next_chunk += 1;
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
            .field("next_chunk", &self.next_chunk)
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
