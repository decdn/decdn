use std::time::Duration;

use decdn_bao_range::align_range;
use decdn_client::{PrimedSource, ScriptedSource};
use iroh_io::AsyncStreamReader as _;

use super::*;

const PULL_TTFB: &str = "decdn_node_pull_first_byte_seconds";

fn has_line(metrics: &Metrics, line: &str) -> bool {
    metrics.encode().unwrap().lines().any(|l| l == line)
}

fn count_is(metrics: &Metrics, n: u64) -> bool {
    has_line(metrics, &format!("{PULL_TTFB}_count {n}"))
}

/// Read `reader` to its end.
async fn drain(reader: &mut impl iroh_io::AsyncStreamReader) {
    while !reader.read_bytes(16 * 1024).await.unwrap().is_empty() {}
}

#[tokio::test]
async fn a_leg_records_once_on_its_first_bytes() {
    let metrics = Arc::new(Metrics::new());
    let inner = ScriptedSource::new(vec![7u8; 40 * 1024]).unwrap();
    let root = inner.root();
    let range = align_range(0, 0, 40 * 1024).unwrap();
    let source = TimedSource::new(inner, Arc::clone(&metrics), None);

    let (_, mut reader) = source.open(root, range.clone()).await.unwrap();
    assert!(count_is(&metrics, 0), "the open alone records nothing");
    drain(&mut reader).await;
    assert!(count_is(&metrics, 1), "many reads, one leg, one record");
    source.finish(reader).await.unwrap();

    // A second leg is a second request, so it records again.
    let (_, mut reader) = source.open(root, range).await.unwrap();
    drain(&mut reader).await;
    assert!(count_is(&metrics, 2));
}

#[tokio::test]
async fn a_leg_that_reads_nothing_records_nothing() {
    let metrics = Arc::new(Metrics::new());
    let inner = ScriptedSource::new(vec![7u8; 4 * 1024]).unwrap();
    let root = inner.root();
    let range = align_range(0, 0, 4 * 1024).unwrap();
    let source = TimedSource::new(inner, Arc::clone(&metrics), None);

    let (_, reader) = source.open(root, range).await.unwrap();
    drop(reader);
    assert!(count_is(&metrics, 0));
}

/// The fixed-size read the bao decoder also uses records the first bytes.
#[tokio::test]
async fn a_fixed_size_read_records_the_first_bytes() {
    let metrics = Arc::new(Metrics::new());
    let inner = ScriptedSource::new(vec![7u8; 4 * 1024]).unwrap();
    let root = inner.root();
    let range = align_range(0, 0, 4 * 1024).unwrap();
    let source = TimedSource::new(inner, Arc::clone(&metrics), None);

    let (_, mut reader) = source.open(root, range).await.unwrap();
    reader.read::<8>().await.unwrap();
    assert!(count_is(&metrics, 1));
}

/// A source whose upstream offers `attestation` on every leg, and records the
/// last end a caller capped a leg at ([`BlobSource::stop_at`]).
struct Offering<S> {
    inner: S,
    attestation: decdn_protocol::OriginAttestation,
    capped_at: std::sync::Mutex<Option<Arc<AtomicU64>>>,
}

impl<S: BlobSource> BlobSource for Offering<S> {
    type Reader = S::Reader;

    fn open(
        &self,
        hash: [u8; 32],
        range: AlignedRange,
    ) -> SourceFuture<'_, (UpstreamPullHeader, Self::Reader)> {
        Box::pin(async move {
            let (mut header, reader) = self.inner.open(hash, range).await?;
            header.origin_attestation = Some(self.attestation.clone());
            Ok((header, reader))
        })
    }

    fn finish(&self, reader: Self::Reader) -> SourceFuture<'_, VoucherProgress> {
        self.inner.finish(reader)
    }

    fn stop(&self, reader: Self::Reader) -> SourceFuture<'_, VoucherProgress> {
        self.inner.stop(reader)
    }

    fn max_blob_size_bytes(&self) -> u64 {
        self.inner.max_blob_size_bytes()
    }

    fn stop_at(
        &self,
        reader: &mut Self::Reader,
        end: std::sync::Arc<std::sync::atomic::AtomicU64>,
        range: &AlignedRange,
        total_bytes: u64,
    ) {
        *self.capped_at.lock().unwrap() = Some(Arc::clone(&end));
        self.inner.stop_at(reader, end, range, total_bytes);
    }
}

/// A timed leg hands the end a steal lowers to the source it wraps, so a paid
/// pull under it caps its pay-ahead there.
#[tokio::test]
async fn a_timed_leg_forwards_its_lowered_end() {
    let inner = ScriptedSource::new(vec![7u8; 4 * 1024]).unwrap();
    let root = inner.root();
    let range = align_range(0, 0, 4 * 1024).unwrap();
    let source = TimedSource::new(
        Offering {
            inner,
            attestation: crate::dht::attestation::test_support::attest(root),
            capped_at: std::sync::Mutex::new(None),
        },
        Arc::new(Metrics::new()),
        None,
    );
    let (header, mut reader) = source.open(root, range.clone()).await.unwrap();
    let end = Arc::new(AtomicU64::new(0));
    source.stop_at(&mut reader, Arc::clone(&end), &range, header.total_bytes);
    let capped = source.inner.capped_at.lock().unwrap().clone();
    assert!(capped.is_some_and(|capped| Arc::ptr_eq(&capped, &end)));
}

/// A leg keeps the attestation its upstream offers once it verifies, and
/// refuses an upstream whose attestation is invalid.
#[tokio::test]
async fn a_leg_keeps_the_attestation_its_upstream_offers() {
    use crate::dht::attestation::test_support::{attest, verifier};

    let inner = ScriptedSource::new(vec![7u8; 4 * 1024]).unwrap();
    let root = inner.root();
    let range = align_range(0, 0, 4 * 1024).unwrap();
    let attestations = Arc::new(Attestations::in_memory(verifier(), None));
    let offered = attest(root);
    let source = TimedSource::new(
        Offering {
            inner,
            attestation: offered.clone(),
            capped_at: std::sync::Mutex::new(None),
        },
        Arc::new(Metrics::new()),
        Some(Arc::clone(&attestations)),
    );
    let (_, reader) = source.open(root, range.clone()).await.unwrap();
    drop(reader);
    assert_eq!(
        attestations.held(&root, offered.namespace_id),
        Some(offered.clone())
    );

    let stale = Arc::new(Attestations::in_memory(verifier(), None));
    let inner = ScriptedSource::new(vec![7u8; 4 * 1024]).unwrap();
    let source = TimedSource::new(
        Offering {
            inner,
            attestation: attest([9; 32]),
            capped_at: std::sync::Mutex::new(None),
        },
        Arc::new(Metrics::new()),
        Some(Arc::clone(&stale)),
    );
    assert!(
        source.open(root, range).await.is_err(),
        "an upstream that offers no valid attestation is refused"
    );
    assert_eq!(
        stale.live(&root, decdn_cache::ANY_NAMESPACE),
        None,
        "signed for another hash"
    );
}

/// An adopted handshake pull keeps the start of its handshake open: the
/// adopting `open` returns at once, and the window must not restart there.
#[tokio::test]
async fn an_adopted_pull_keeps_its_handshake_open_time() {
    let metrics = Arc::new(Metrics::new());
    let inner = ScriptedSource::new(vec![7u8; 4 * 1024]).unwrap();
    let root = inner.root();
    let range = align_range(0, 0, 4 * 1024).unwrap();

    // A handshake that takes 300 ms before its header arrives.
    let slow_handshake = async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        inner.open(root, range.clone()).await
    };
    let (header, handshake) = timed_open(slow_handshake, Arc::clone(&metrics))
        .await
        .unwrap();

    let source = PrimedSource::new(TimedSource::new(inner, Arc::clone(&metrics), None));
    source.prime(
        root,
        range.clone(),
        header,
        handshake,
        tokio::time::Instant::now(),
    );
    let (_, mut reader) = source.open(root, range).await.unwrap();
    drain(&mut reader).await;

    assert!(count_is(&metrics, 1));
    assert!(
        has_line(&metrics, &format!("{PULL_TTFB}_bucket{{le=\"0.25\"}} 0")),
        "the adopted leg timed from its adoption, not from its handshake"
    );
}
