use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use decdn_seal::{
    CHUNK_PLAINTEXT, ContentId, Entitlement, EntitlementError, EpochKey, GrantRequest, HEADER_LEN,
    Header, KeyServer, MasterKey, RecipientKey, RecipientSecret, SealError, ServerKey,
    ServerVerifyingKey, TAG_LEN,
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt, ReadBuf};

use super::{EpochKeys, KeySet, UnsealReader};

/// A full ciphertext chunk: plaintext plus tag.
const CHUNK_CT: u64 = (CHUNK_PLAINTEXT + TAG_LEN) as u64;
const HEADER: u64 = HEADER_LEN as u64;

fn plaintext(len: usize) -> Vec<u8> {
    (0..len).map(|i| u8::try_from(i % 251).unwrap()).collect()
}

fn sealed(master: &MasterKey, epoch_chunks: u32, plain: &[u8]) -> Vec<u8> {
    decdn_seal::seal(master, epoch_chunks, plain).unwrap()
}

fn len_of(bytes: &[u8]) -> u64 {
    bytes.len() as u64
}

fn header_of(sealed: &[u8]) -> Header {
    Header::decode(sealed).unwrap()
}

/// Reads until the reader errors, returning the plaintext delivered first.
async fn read_until_error<R: AsyncRead + Unpin>(mut reader: R) -> (Vec<u8>, io::Error) {
    let mut out = Vec::new();
    let mut buf = vec![0u8; 8192];
    loop {
        match reader.read(&mut buf).await {
            Ok(0) => panic!("reader ended cleanly after {} bytes", out.len()),
            Ok(n) => out.extend_from_slice(&buf[..n]),
            Err(err) => return (out, err),
        }
    }
}

fn seal_error(err: &io::Error) -> &SealError {
    err.get_ref()
        .and_then(|inner| inner.downcast_ref::<SealError>())
        .unwrap()
}

/// Counts the bytes the reader has pulled from its source.
struct CountingSource<R> {
    inner: R,
    pulled: Arc<AtomicU64>,
}

impl<R: AsyncRead + Unpin> AsyncRead for CountingSource<R> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        let poll = Pin::new(&mut self.inner).poll_read(cx, buf);
        let added = (buf.filled().len() - before) as u64;
        self.pulled.fetch_add(added, Ordering::SeqCst);
        poll
    }
}

/// Records every epoch it is asked for and derives the key from a master.
struct RecordingKeys {
    master: MasterKey,
    asked: Arc<Mutex<Vec<u64>>>,
}

impl EpochKeys for RecordingKeys {
    fn key(
        &self,
        header: Header,
        epoch: u64,
    ) -> Pin<Box<dyn Future<Output = Result<EpochKey, SealError>> + Send + 'static>> {
        self.asked.lock().unwrap().push(epoch);
        let key = self.master.epoch_key(&header.content_id, epoch);
        Box::pin(async move { Ok(key) })
    }
}

#[tokio::test]
async fn unseals_to_the_plaintext_for_0_1_65536_65537_and_300000_bytes() {
    let master = MasterKey::generate().unwrap();
    for len in [0, 1, 65536, 65537, 300_000] {
        let plain = plaintext(len);
        let blob = sealed(&master, 0, &plain);
        let mut reader = UnsealReader::new(
            io::Cursor::new(blob.clone()),
            len_of(&blob),
            KeySet::new().with_master(master.clone()),
        );
        assert_eq!(reader.plaintext_len(), None);
        let mut out = Vec::new();
        reader.read_to_end(&mut out).await.unwrap();
        assert_eq!(out, plain, "plaintext of {len} bytes");
        assert_eq!(reader.plaintext_len(), Some(len as u64));
    }
}

#[tokio::test]
async fn multi_epoch_blob_unseals_with_a_master_and_with_one_key_per_epoch() {
    let master = MasterKey::generate().unwrap();
    // Two chunks per epoch over five chunks: epochs 0, 0, 1, 1, 2.
    let plain = plaintext(4 * CHUNK_PLAINTEXT + 10);
    let blob = sealed(&master, 2, &plain);
    let header = header_of(&blob);

    let mut out = Vec::new();
    UnsealReader::new(
        io::Cursor::new(blob.clone()),
        len_of(&blob),
        KeySet::new().with_master(master.clone()),
    )
    .read_to_end(&mut out)
    .await
    .unwrap();
    assert_eq!(out, plain);

    let keys = (0..3).fold(KeySet::new(), |set, epoch| {
        set.with_epoch_key(master.epoch_key(&header.content_id, epoch))
    });
    let mut out = Vec::new();
    UnsealReader::new(io::Cursor::new(blob.clone()), len_of(&blob), keys)
        .read_to_end(&mut out)
        .await
        .unwrap();
    assert_eq!(out, plain);
}

#[tokio::test]
async fn releases_plaintext_before_the_whole_ciphertext_arrives() {
    let master = MasterKey::generate().unwrap();
    let plain = plaintext(3 * CHUNK_PLAINTEXT);
    let blob = sealed(&master, 0, &plain);
    let (source, mut sink) = tokio::io::duplex(4 * CHUNK_PLAINTEXT);
    // Only the header and chunk 0 arrive; the writer stays open, so the
    // source pends after them.
    let first = usize::try_from(HEADER + CHUNK_CT).unwrap();
    sink.write_all(&blob[..first]).await.unwrap();

    let mut reader = UnsealReader::new(source, len_of(&blob), KeySet::new().with_master(master));
    let mut chunk0 = vec![0u8; CHUNK_PLAINTEXT];
    tokio::time::timeout(Duration::from_secs(5), reader.read_exact(&mut chunk0))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(chunk0, plain[..CHUNK_PLAINTEXT]);

    // The next byte waits on chunk 1, which has not arrived.
    let mut next = [0u8; 1];
    let pending =
        tokio::time::timeout(Duration::from_millis(50), reader.read_exact(&mut next)).await;
    assert!(pending.is_err(), "chunk 1 has not arrived");
    drop(sink);
}

#[tokio::test]
async fn reads_at_most_one_chunk_ahead_of_the_consumer() {
    let master = MasterKey::generate().unwrap();
    let plain = plaintext(3 * CHUNK_PLAINTEXT);
    let blob = sealed(&master, 0, &plain);
    let pulled = Arc::new(AtomicU64::new(0));
    let source = CountingSource {
        inner: io::Cursor::new(blob.clone()),
        pulled: Arc::clone(&pulled),
    };
    let mut reader = UnsealReader::new(source, len_of(&blob), KeySet::new().with_master(master));

    let mut one = [0u8; 1];
    reader.read_exact(&mut one).await.unwrap();
    assert_eq!(pulled.load(Ordering::SeqCst), HEADER + CHUNK_CT);

    // Draining the rest of chunk 0 pulls nothing more.
    let mut rest = vec![0u8; CHUNK_PLAINTEXT - 1];
    reader.read_exact(&mut rest).await.unwrap();
    assert_eq!(pulled.load(Ordering::SeqCst), HEADER + CHUNK_CT);

    reader.read_exact(&mut one).await.unwrap();
    assert_eq!(pulled.load(Ordering::SeqCst), HEADER + 2 * CHUNK_CT);
}

#[tokio::test]
async fn bad_chunk_after_good_chunks_errors_after_emitting_the_good_ones() {
    let master = MasterKey::generate().unwrap();
    let plain = plaintext(2 * CHUNK_PLAINTEXT + 100);
    let mut blob = sealed(&master, 0, &plain);
    let bad = usize::try_from(HEADER + 2 * CHUNK_CT).unwrap() + 5;
    blob[bad] ^= 0x01;

    let reader = UnsealReader::new(
        io::Cursor::new(blob.clone()),
        len_of(&blob),
        KeySet::new().with_master(master),
    );
    let (out, err) = read_until_error(reader).await;
    assert_eq!(out, plain[..2 * CHUNK_PLAINTEXT]);
    assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    assert!(matches!(
        seal_error(&err),
        SealError::Authentication { chunk: 2, epoch: 0 }
    ));
}

#[tokio::test]
async fn missing_key_for_a_later_epoch_errors_after_earlier_epochs_are_delivered() {
    let master = MasterKey::generate().unwrap();
    // One chunk per epoch: three chunks in epochs 0, 1, 2.
    let plain = plaintext(2 * CHUNK_PLAINTEXT + 7);
    let blob = sealed(&master, 1, &plain);
    let header = header_of(&blob);
    let keys = KeySet::new()
        .with_epoch_key(master.epoch_key(&header.content_id, 0))
        .with_epoch_key(master.epoch_key(&header.content_id, 1));

    let reader = UnsealReader::new(io::Cursor::new(blob.clone()), len_of(&blob), keys);
    let (out, err) = read_until_error(reader).await;
    assert_eq!(out, plain[..2 * CHUNK_PLAINTEXT]);
    assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    assert!(matches!(
        seal_error(&err),
        SealError::MissingEpochKey { epoch: 2, .. }
    ));
}

#[tokio::test]
async fn epoch_key_is_asked_once_per_epoch() {
    let master = MasterKey::generate().unwrap();
    // Two chunks per epoch over five chunks: epochs 0, 0, 1, 1, 2.
    let plain = plaintext(4 * CHUNK_PLAINTEXT + 1);
    let blob = sealed(&master, 2, &plain);
    let asked = Arc::new(Mutex::new(Vec::new()));
    let keys = RecordingKeys {
        master,
        asked: Arc::clone(&asked),
    };

    let mut out = Vec::new();
    // Small reads poll the reader many times per chunk.
    let mut reader = UnsealReader::new(io::Cursor::new(blob.clone()), len_of(&blob), keys);
    let mut buf = [0u8; 1000];
    loop {
        let n = reader.read(&mut buf).await.unwrap();
        if n == 0 {
            break;
        }
        out.extend_from_slice(&buf[..n]);
    }
    assert_eq!(out, plain);
    assert_eq!(*asked.lock().unwrap(), vec![0, 1, 2]);
}

#[tokio::test]
async fn short_source_is_unexpected_eof() {
    let master = MasterKey::generate().unwrap();
    let plain = plaintext(2 * CHUNK_PLAINTEXT + 100);
    let blob = sealed(&master, 0, &plain);
    let full = len_of(&blob);
    let at_boundary = usize::try_from(HEADER + 2 * CHUNK_CT).unwrap();
    // Cut inside the last chunk, at a chunk boundary, and inside the header.
    for cut in [blob.len() - 1, at_boundary, HEADER_LEN - 1] {
        let reader = UnsealReader::new(
            io::Cursor::new(blob[..cut].to_vec()),
            full,
            KeySet::new().with_master(master.clone()),
        );
        let (out, err) = read_until_error(reader).await;
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof, "cut at {cut}");
        assert_eq!(out, plain[..out.len()], "cut at {cut}");
    }
}

#[tokio::test]
async fn wrong_key_errors_before_any_plaintext() {
    let master = MasterKey::generate().unwrap();
    let other = MasterKey::generate().unwrap();
    let plain = plaintext(CHUNK_PLAINTEXT + 1);
    let blob = sealed(&master, 0, &plain);

    let reader = UnsealReader::new(
        io::Cursor::new(blob.clone()),
        len_of(&blob),
        KeySet::new().with_master(other),
    );
    let (out, err) = read_until_error(reader).await;
    assert!(out.is_empty());
    assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    assert!(matches!(
        seal_error(&err),
        SealError::Authentication { chunk: 0, epoch: 0 }
    ));
}

/// Answers the first epoch it is asked for with the key a test sends later.
struct LateKeys(Mutex<Option<tokio::sync::oneshot::Receiver<EpochKey>>>);

impl EpochKeys for LateKeys {
    fn key(
        &self,
        header: Header,
        epoch: u64,
    ) -> Pin<Box<dyn Future<Output = Result<EpochKey, SealError>> + Send + 'static>> {
        let rx = self.0.lock().unwrap().take();
        let missing = move || SealError::MissingEpochKey {
            content_id: header.content_id,
            epoch,
        };
        Box::pin(async move {
            match rx {
                Some(rx) => rx.await.map_err(|_| missing()),
                None => Err(missing()),
            }
        })
    }
}

#[tokio::test]
async fn a_key_that_arrives_late_pends_the_read_then_unseals() {
    let master = MasterKey::generate().unwrap();
    let plain = plaintext(CHUNK_PLAINTEXT + 3);
    let blob = sealed(&master, 0, &plain);
    let key = master.epoch_key(&header_of(&blob).content_id, 0);
    let (tx, rx) = tokio::sync::oneshot::channel();
    let mut reader = UnsealReader::new(
        io::Cursor::new(blob.clone()),
        len_of(&blob),
        LateKeys(Mutex::new(Some(rx))),
    );
    let mut out = Vec::new();
    let read = reader.read_to_end(&mut out);
    tokio::pin!(read);

    let first = std::future::poll_fn(|cx| Poll::Ready(read.as_mut().poll(cx))).await;
    assert!(first.is_pending(), "the read waits on the epoch key");

    tokio::spawn(async move {
        tokio::task::yield_now().await;
        tx.send(key).unwrap();
    });
    tokio::time::timeout(Duration::from_secs(5), read)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(out, plain);
}

#[tokio::test]
async fn a_size_shorter_than_the_header_fails_before_reading_the_source() {
    let master = MasterKey::generate().unwrap();
    let blob = sealed(&master, 0, &plaintext(10));
    let pulled = Arc::new(AtomicU64::new(0));
    let source = CountingSource {
        inner: io::Cursor::new(blob),
        pulled: Arc::clone(&pulled),
    };
    let mut reader = UnsealReader::new(source, HEADER - 1, KeySet::new().with_master(master));
    let mut buf = [0u8; 16];
    let err = reader.read(&mut buf).await.unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    assert!(matches!(seal_error(&err), SealError::BadLength));
    assert_eq!(pulled.load(Ordering::SeqCst), 0, "no source byte is read");
}

#[tokio::test]
async fn a_failed_reader_keeps_failing() {
    let master = MasterKey::generate().unwrap();
    let other = MasterKey::generate().unwrap();
    let blob = sealed(&master, 0, &plaintext(10));
    let mut reader = UnsealReader::new(
        io::Cursor::new(blob.clone()),
        len_of(&blob),
        KeySet::new().with_master(other),
    );
    let mut buf = [0u8; 16];
    assert!(reader.read(&mut buf).await.is_err());
    let again = reader.read(&mut buf).await.unwrap_err();
    assert_eq!(again.kind(), io::ErrorKind::InvalidData);
    assert!(again.to_string().contains("already failed"), "{again}");
}

/// Entitles the listed epochs to every participant.
struct Epochs(Vec<u64>);

impl Entitlement for Epochs {
    fn allows(
        &self,
        _: &RecipientKey,
        _: &ContentId,
        epoch: u64,
    ) -> Result<bool, EntitlementError> {
        Ok(self.0.contains(&epoch))
    }
}

/// Asks a key server for a grant per epoch and opens it as the participant.
struct GrantedKeys {
    server: KeyServer<Epochs>,
    server_key: ServerVerifyingKey,
    me: RecipientSecret,
    asked: Arc<Mutex<Vec<u64>>>,
}

impl EpochKeys for GrantedKeys {
    fn key(
        &self,
        header: Header,
        epoch: u64,
    ) -> Pin<Box<dyn Future<Output = Result<EpochKey, SealError>> + Send + 'static>> {
        self.asked.lock().unwrap().push(epoch);
        let request = GrantRequest {
            participant: self.me.public(),
            content_id: header.content_id,
            epoch,
        };
        let key = self
            .server
            .grant(&request)
            .and_then(|grant| grant.open(&self.me, &self.server_key, &header.content_id))
            .map_err(|_| SealError::MissingEpochKey {
                content_id: header.content_id,
                epoch,
            });
        Box::pin(std::future::ready(key))
    }
}

#[tokio::test]
async fn content_spanning_an_epoch_boundary_unseals_with_grants_for_both_epochs() {
    let master = MasterKey::generate().unwrap();
    // Two chunks per epoch over four chunks: epochs 0, 0, 1, 1.
    let plain = plaintext(3 * CHUNK_PLAINTEXT + 10);
    let blob = sealed(&master, 2, &plain);
    let signer = || ServerKey::from_seed(&[9; 32]);
    let asked = Arc::new(Mutex::new(Vec::new()));
    let keys = |entitled: Vec<u64>| GrantedKeys {
        server: KeyServer::new(master.clone(), signer(), Epochs(entitled)),
        server_key: signer().verifying_key(),
        me: RecipientSecret::from_bytes(&[1; 32]),
        asked: Arc::clone(&asked),
    };

    let mut out = Vec::new();
    UnsealReader::new(
        io::Cursor::new(blob.clone()),
        len_of(&blob),
        keys(vec![0, 1]),
    )
    .read_to_end(&mut out)
    .await
    .unwrap();
    assert_eq!(out, plain);
    assert_eq!(*asked.lock().unwrap(), [0, 1]);

    // Entitled to epoch 0 only: epoch 0 unseals, the read stops at the boundary.
    let reader = UnsealReader::new(io::Cursor::new(blob.clone()), len_of(&blob), keys(vec![0]));
    let (delivered, err) = read_until_error(reader).await;
    assert_eq!(delivered, plain[..2 * CHUNK_PLAINTEXT]);
    assert!(matches!(
        seal_error(&err),
        SealError::MissingEpochKey { epoch: 1, .. }
    ));
}

/// A key source whose lookup fails.
struct UnreachableKeys;

impl EpochKeys for UnreachableKeys {
    fn key(
        &self,
        _: Header,
        _: u64,
    ) -> Pin<Box<dyn Future<Output = Result<EpochKey, SealError>> + Send + 'static>> {
        let err = io::Error::new(io::ErrorKind::TimedOut, "key server timed out");
        Box::pin(std::future::ready(Err(err.into())))
    }
}

/// A key lookup that fails is its own I/O error, so a caller can tell a key
/// server that timed out from a blob that does not open.
#[tokio::test]
async fn a_failed_key_lookup_keeps_its_own_error_kind() {
    let master = MasterKey::generate().unwrap();
    let blob = sealed(&master, 0, &plaintext(10));
    let len = len_of(&blob);
    let mut reader = UnsealReader::new(io::Cursor::new(blob), len, UnreachableKeys);
    let err = reader.read(&mut [0u8; 16]).await.unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::TimedOut);
    assert_eq!(err.to_string(), "key server timed out");
    // A later read does not poll the finished lookup again.
    let again = reader.read(&mut [0u8; 16]).await.unwrap_err();
    assert!(again.to_string().contains("already failed"), "{again}");
}
